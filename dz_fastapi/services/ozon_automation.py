import logging
from datetime import datetime, timedelta, timezone
from time import monotonic

from sqlalchemy import and_, exists, or_, select, update
from sqlalchemy.exc import SQLAlchemyError

from dz_fastapi.core.config import settings
from dz_fastapi.models.inventory import ShipmentPackage
from dz_fastapi.models.ozon import OzonFulfillment, OzonRecord, OzonReturnLink
from dz_fastapi.models.partner import CustomerOrder
from dz_fastapi.services.ozon_auto_stock import publish_ozon_stock
from dz_fastapi.services.ozon_fulfillment import (
    AWAITING_STATUSES,
    HANDOFF_STATUSES,
    create_return,
    get_record,
    import_posting,
    make_draft,
)
from dz_fastapi.services.ozon_operations import (
    assemble_fbs,
    close_cancelled_fbs,
    confirm_fbs,
    refresh_split_fbs,
)
from dz_fastapi.services.ozon_seller import Dataset, OzonError, compact_record
from dz_fastapi.services.ozon_sync import configured, open_seller

logger = logging.getLogger("dz_fastapi")

BATCH_SIZE = 25
ACTIVE_IMPORT_AGE = timedelta(days=7)


def auto_fbs_ready() -> bool:
    return all(
        (
            configured(),
            settings.ozon_auto_fbs,
            settings.ozon_auto_sync,
            settings.ozon_fbs_customer_id,
            settings.ozon_fbs_warehouse_id,
            settings.ozon_remote_warehouse_id,
        )
    )


async def advance_fbs(session, account: str, number: str) -> None:
    record = await get_record(session, account, Dataset.FBS, number, locked=True)
    link = await session.scalar(
        select(OzonFulfillment).where(OzonFulfillment.record_id == record.id)
    )
    if link and link.assembly_state in {"handoff", "cancelled"}:
        return
    if link and link.warehouse_id != settings.ozon_fbs_warehouse_id:
        raise ValueError("Заказ связан с другим складом DragonZap")

    if link:
        customer_id = await session.scalar(
            select(CustomerOrder.customer_id).where(CustomerOrder.id == link.order_id)
        )
        if customer_id != settings.ozon_fbs_customer_id:
            raise ValueError("Заказ связан с другим контрагентом DragonZap")

    if link and link.split_numbers:
        if link.split_numbers["warehouse_id"] != str(settings.ozon_remote_warehouse_id):
            raise ValueError("Отправление относится к другому складу Ozon")
        status = await refresh_split_fbs(session, account, record, link)
        if status in HANDOFF_STATUSES:
            await confirm_fbs(session, account, number)
        return

    async with open_seller(account) as client:
        remote = await client.posting_detail(number)
    warehouse = (remote.get("delivery_method") or {}).get("warehouse_id")
    if str(warehouse) != str(settings.ozon_remote_warehouse_id):
        raise ValueError("Отправление относится к другому складу Ozon")
    if remote.get("tpl_integration_type") != "ozon":
        raise ValueError("Автоматизация настроена для доставки Ozon")

    _, record.status, record.payload = compact_record(Dataset.FBS, remote)
    if link is None:
        if record.status in AWAITING_STATUSES:
            await import_posting(
                session,
                record,
                settings.ozon_fbs_customer_id,
                settings.ozon_fbs_warehouse_id,
            )
    elif record.status == "cancelled":
        await close_cancelled_fbs(session, account, number, remote=remote)
    elif record.status in HANDOFF_STATUSES:
        await confirm_fbs(session, account, number, remote=remote)
    elif record.status in AWAITING_STATUSES:
        if link.assembly_state == "pending" and remote.get("substatus") == "ship_failed":
            raise ValueError("Ozon отклонил сборку. Откройте черновик после ошибки")
        if link.shipment_id is None:
            await make_draft(session, record, link)
        elif (
            record.status == "awaiting_packaging"
            and settings.ozon_allow_fbs_assembly
            and link.assembly_state in {"new", "marks_pending"}
        ):
            has_closed_box = await session.scalar(
                select(
                    exists().where(
                        ShipmentPackage.document_id == link.shipment_id,
                        ShipmentPackage.sealed_at.is_not(None),
                    )
                )
            )
            if has_closed_box:
                await assemble_fbs(session, account, number, remote=remote)


async def advance_return(session, account: str, number: str) -> None:
    record = await get_record(session, account, Dataset.RETURNS, number, locked=True)
    await create_return(
        session,
        record,
        user_id=None,
        warehouse_id=settings.ozon_fbs_warehouse_id,
    )


async def _candidates(session, account: str, dataset: Dataset, now: datetime):
    fresh = OzonRecord.synced_at >= now - ACTIVE_IMPORT_AGE
    stmt = select(OzonRecord.id, OzonRecord.external_id).where(
        OzonRecord.account_id == account,
        OzonRecord.dataset == dataset,
    )
    if dataset == Dataset.FBS:
        stmt = stmt.outerjoin(OzonFulfillment, OzonFulfillment.record_id == OzonRecord.id).where(
            or_(
                and_(
                    OzonFulfillment.id.is_(None),
                    OzonRecord.status.in_(AWAITING_STATUSES),
                    fresh,
                ),
                and_(
                    OzonFulfillment.id.is_not(None),
                    OzonFulfillment.assembly_state.not_in(("handoff", "cancelled")),
                ),
            ),
        )
    else:
        stmt = stmt.where(
            fresh,
            OzonRecord.payload["schema"].as_string().ilike("fbs"),
            ~exists().where(OzonReturnLink.record_id == OzonRecord.id),
        )
    return (
        await session.execute(
            stmt.order_by(
                OzonRecord.workflow_checked_at.asc().nulls_first(),
                OzonRecord.id,
            ).limit(BATCH_SIZE)
        )
    ).all()


async def run_ozon_fbs_task(app) -> None:
    if not auto_fbs_ready():
        return
    account = settings.ozon_client_id.strip()
    factory = app.state.session_factory
    deadline = monotonic() + 40
    for dataset, advance in ((Dataset.FBS, advance_fbs), (Dataset.RETURNS, advance_return)):
        async with factory() as session:
            rows = await _candidates(session, account, dataset, datetime.now(timezone.utc))
        for row_id, number in rows:
            if monotonic() >= deadline:
                break
            async with factory() as session:
                error = None
                try:
                    await advance(session, account, number)
                    await session.commit()
                except (ValueError, OzonError, TimeoutError, SQLAlchemyError) as exc:
                    await session.rollback()
                    error = (
                        str(exc)
                        if isinstance(exc, (ValueError, OzonError))
                        else "Автообработка прервана. Проверьте соединение и журнал DragonZap."
                    )
                    if isinstance(exc, SQLAlchemyError):
                        logger.warning(
                            "Ozon %s automation DB failure (%s)", dataset, type(exc).__name__
                        )
                await session.execute(
                    update(OzonRecord)
                    .where(OzonRecord.id == row_id)
                    .values(
                        workflow_checked_at=datetime.now(timezone.utc),
                        workflow_error=error[:500] if error else None,
                    )
                )
                await session.commit()


async def run_ozon_stock_task(app) -> None:
    if auto_fbs_ready():
        await publish_ozon_stock(app, settings.ozon_client_id.strip())

import logging
from datetime import datetime, time, timedelta, timezone

from sqlalchemy import func, or_, select, update

from dz_fastapi.core.config import settings
from dz_fastapi.models.ozon import OzonFulfillment, OzonPackagePosting, OzonRecord
from dz_fastapi.models.partner import CustomerOrder
from dz_fastapi.services.ozon_automation import auto_fbs_ready
from dz_fastapi.services.ozon_seller import MOSCOW, Dataset, OzonError
from dz_fastapi.services.ozon_sync import OzonBusy, lock, open_seller, scope

logger = logging.getLogger("dz_fastapi")
MAX_POSTINGS = 100


async def check_postings(client, postings, method_id, remote_warehouse):
    for number in postings:
        detail = await client.posting_detail(number)
        delivery = detail.get("delivery_method") or {}
        if (
            detail.get("status") != "awaiting_deliver"
            or detail.get("tpl_integration_type") != "ozon"
            or str(delivery.get("id")) != str(method_id)
            or str(delivery.get("warehouse_id")) != str(remote_warehouse)
        ):
            raise ValueError("Состав перевозки изменился. Дождитесь следующей загрузки")


async def process_carriage(session, account: str, now: datetime):
    method_id = settings.ozon_carriage_method_id
    warehouse_id = settings.ozon_fbs_warehouse_id
    remote_warehouse = settings.ozon_remote_warehouse_id
    await lock(session, account, Dataset.CARRIAGES)
    key = f"{now.date()}:{method_id}"
    row = await session.scalar(
        select(OzonRecord).where(
            *scope(account, Dataset.CARRIAGES),
            OzonRecord.external_id == key,
        )
    )
    if row and row.status in {"creating", "approving", "submitted"}:
        # A POST might have succeeded even if its answer was lost.
        # A second create/approve would operate on a real shipment again.
        return

    if row is None:
        previous = (
            await session.scalars(
                select(OzonRecord.payload).where(
                    *scope(account, Dataset.CARRIAGES),
                    OzonRecord.payload["delivery_method_id"].as_string() == str(method_id),
                    OzonRecord.synced_at >= now - timedelta(days=30),
                )
            )
        ).all()
        already_planned = {number for draft in previous for number in draft.get("postings", [])}
        posting_number = func.coalesce(OzonPackagePosting.posting_number, OzonRecord.external_id)
        postings = (
            await session.scalars(
                select(posting_number)
                .select_from(OzonRecord)
                .join(OzonFulfillment, OzonFulfillment.record_id == OzonRecord.id)
                .join(CustomerOrder, CustomerOrder.id == OzonFulfillment.order_id)
                .outerjoin(
                    OzonPackagePosting, OzonPackagePosting.fulfillment_id == OzonFulfillment.id
                )
                .where(
                    *scope(account, Dataset.FBS),
                    OzonRecord.status == "awaiting_deliver",
                    posting_number.not_in(already_planned),
                    or_(
                        OzonFulfillment.split_numbers["warehouse_id"].as_string().is_(None),
                        OzonPackagePosting.id.is_not(None),
                    ),
                    OzonRecord.payload["delivery_method_id"].as_string() == str(method_id),
                    OzonRecord.synced_at >= now - timedelta(minutes=25),
                    OzonFulfillment.warehouse_id == warehouse_id,
                    OzonFulfillment.assembly_state == "pending",
                    OzonFulfillment.shipment_id.is_not(None),
                    CustomerOrder.customer_id == settings.ozon_fbs_customer_id,
                    CustomerOrder.deleted_at.is_(None),
                )
                .order_by(posting_number)
                .limit(MAX_POSTINGS + 1)
            )
        ).all()
        if not postings:
            return
        if len(postings) > MAX_POSTINGS:
            raise ValueError("Разделите отгрузку в кабинете Ozon")
        async with open_seller(account) as client:
            await check_postings(client, postings, method_id, remote_warehouse)
        row = OzonRecord(
            account_id=account,
            dataset=Dataset.CARRIAGES,
            external_id=key,
            status="creating",
            payload={"postings": postings, "delivery_method_id": str(method_id)},
            synced_at=datetime.now(timezone.utc),
        )
        session.add(row)
        await session.commit()
        async with open_seller(account) as client:
            carriage_id = await client.create_carriage(method_id)
        row.payload = {**row.payload, "carriage_id": str(carriage_id)}
        row.status = "created"
        await session.commit()

    await lock(session, account, Dataset.CARRIAGES)
    # Lock again after persisting the remote id. The draft can be resumed safely.
    await session.refresh(row, with_for_update=True)
    if row.status != "created":
        return
    carriage_id = int(row.payload["carriage_id"])
    postings = row.payload["postings"]
    async with open_seller(account) as client:
        await check_postings(client, postings, method_id, remote_warehouse)
        info = await client.check_carriage(carriage_id, method_id)
        if info.get("status") != "new":
            raise ValueError("Перевозка изменена в Ozon. Проверьте её в кабинете")
        actual = await client.carriage_postings(carriage_id)
        if sorted(actual) != sorted(postings):
            if "can_edit_posting_list" not in (info.get("available_actions") or []):
                raise ValueError("Ozon не разрешает изменить состав этой перевозки")
            await client.set_carriage_postings(carriage_id, postings)
            actual = await client.carriage_postings(carriage_id)
        if sorted(actual) != sorted(postings):
            raise ValueError("Ozon ещё не подтвердил точный состав перевозки")
    row.status = "approving"
    row.synced_at = datetime.now(timezone.utc)
    await session.commit()
    async with open_seller(account) as client:
        await client.approve_carriage(carriage_id)
    row.status = "submitted"
    row.workflow_error = None
    await session.commit()


async def run_ozon_carriage_task(app) -> None:
    if (
        not auto_fbs_ready()
        or not settings.ozon_allow_fbs_assembly
        or not settings.ozon_carriage_time
        or not settings.ozon_carriage_method_id
    ):
        return
    now = datetime.now(MOSCOW)
    hour, minute = map(int, settings.ozon_carriage_time.split(":"))
    if now.time() < time(hour, minute):
        return
    try:
        async with app.state.session_factory() as session:
            await process_carriage(session, settings.ozon_client_id.strip(), now)
    except OzonBusy:
        return
    except (ValueError, OzonError, TimeoutError) as exc:
        error = str(exc) or "Ozon не ответил вовремя. Проверьте результат в кабинете."
        logger.warning("Ozon carriage automation: %s", error)
        account = settings.ozon_client_id.strip()
        key = f"{now.date()}:{settings.ozon_carriage_method_id}"
        async with app.state.session_factory() as session:
            await session.execute(
                update(OzonRecord)
                .where(
                    *scope(account, Dataset.CARRIAGES),
                    OzonRecord.external_id == key,
                )
                .values(workflow_error=error[:500], workflow_checked_at=datetime.now(timezone.utc))
            )
            await session.commit()

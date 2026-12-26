"""Счета-фактуры в УНФ по проведённым реализациям и поступлениям.

Всё содержимое агент берёт из самого документа в УНФ: от нас нужна только
ссылка на него и что с ним случилось.
"""

from datetime import date, datetime, time, timedelta
from uuid import NAMESPACE_URL, uuid5

from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.one_c import OneCEnterpriseConfig, OneCExchangeEvent, OneCVatInvoice

_JOB_LIMIT = 10
_RETRY_AFTER = timedelta(minutes=10)
_BASIS = {
    "shipment": "Document_РасходнаяНакладная",
    "supplier_receipt": "Document_ПриходнаяНакладная",
}


async def vat_invoice_jobs(session: AsyncSession) -> list[dict]:
    config = await session.get(OneCEnterpriseConfig, 1)
    if config is None or config.vat_invoices_since is None:
        return []
    since = datetime.combine(config.vat_invoices_since, time.min, now_moscow().tzinfo)
    latest = (
        select(func.max(OneCExchangeEvent.id))
        .where(OneCExchangeEvent.entity_type.in_(_BASIS))
        .group_by(OneCExchangeEvent.entity_type, OneCExchangeEvent.entity_id)
    )
    posted = and_(
        OneCExchangeEvent.event_type == "posted",
        OneCExchangeEvent.ed_unf_posted.is_(True),
        OneCExchangeEvent.ed_unf_date >= since,
    )
    removed = and_(
        OneCExchangeEvent.event_type != "posted",
        OneCVatInvoice.status == "done",
    )
    rows = await session.execute(
        select(OneCExchangeEvent, OneCVatInvoice)
        .outerjoin(OneCVatInvoice, and_(
            OneCVatInvoice.kind == OneCExchangeEvent.entity_type,
            OneCVatInvoice.source_id == OneCExchangeEvent.entity_id,
        ))
        .where(
            OneCExchangeEvent.id.in_(latest),
            OneCExchangeEvent.ed_unf_ref.is_not(None),
            or_(posted, removed),
            or_(
                OneCVatInvoice.id.is_(None),
                OneCVatInvoice.event_id != OneCExchangeEvent.id,
                and_(OneCVatInvoice.status == "error",
                     OneCVatInvoice.checked_at < now_moscow() - _RETRY_AFTER),
            ),
        )
        # новые документы раньше повторов неудачных
        .order_by(OneCVatInvoice.checked_at.asc().nulls_first(), OneCExchangeEvent.id)
        .limit(_JOB_LIMIT)
    )
    return [{
        "kind": event.entity_type,
        "source_id": event.entity_id,
        "event_id": event.id,
        "remove": event.event_type != "posted",
        "basis_collection": _BASIS[event.entity_type],
        "basis_ref": event.ed_unf_ref,
        "ref": str(uuid5(NAMESPACE_URL, f"dragonzap:vat-invoice:{event.ed_unf_ref}")),
    } for event, _ in rows.all()]


async def apply_vat_invoice_result(session: AsyncSession, result: dict) -> None:
    record = await session.scalar(select(OneCVatInvoice).where(
        OneCVatInvoice.kind == result["kind"],
        OneCVatInvoice.source_id == result["source_id"],
    ))
    if record is None:
        record = OneCVatInvoice(kind=result["kind"], source_id=result["source_id"])
        session.add(record)
    record.event_id = result["event_id"]
    record.status = result["status"]
    record.number = result.get("number")
    record.date = result.get("date")
    error = result.get("error")
    record.error = None if error is None else str(error)[:500]
    record.checked_at = now_moscow()
    await session.flush()


async def vat_invoice_states(session: AsyncSession, kind: str, ids) -> dict[int, dict]:
    rows = await session.scalars(select(OneCVatInvoice).where(
        OneCVatInvoice.kind == kind, OneCVatInvoice.source_id.in_(list(ids)),
    ))
    return {
        row.source_id: {"status": row.status, "number": row.number, "error": row.error}
        for row in rows.all()
    }


async def vat_invoice_overview(session: AsyncSession) -> dict:
    config = await session.get(OneCEnterpriseConfig, 1)
    since = None if config is None else config.vat_invoices_since
    counts = dict((await session.execute(
        select(OneCVatInvoice.status, func.count()).group_by(OneCVatInvoice.status)
    )).all())
    errors = (await session.scalars(
        select(OneCVatInvoice).where(OneCVatInvoice.status == "error")
        .order_by(OneCVatInvoice.checked_at.desc()).limit(20)
    )).all()
    return {
        "since": None if since is None else since.isoformat(),
        "counts": counts,
        "errors": [
            {"kind": row.kind, "source_id": row.source_id, "error": row.error}
            for row in errors
        ],
    }


async def set_vat_invoices_since(session: AsyncSession, since: date | None) -> None:
    config = await session.get(OneCEnterpriseConfig, 1)
    if config is None:
        raise ValueError("Сначала настройте обмен с 1С")
    config.vat_invoices_since = since
    await session.flush()

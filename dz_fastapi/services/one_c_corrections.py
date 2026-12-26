"""Корректировки реализаций и поступлений в УНФ, номер документа даёт 1С.

Агент строит корректировку из исходного документа в УНФ: от нас нужны только
изменившиеся строки «было → стало».
"""

from datetime import timedelta
from uuid import NAMESPACE_URL, uuid5

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.one_c import OneCCorrection, OneCEnterpriseConfig, OneCExchangeEvent
from dz_fastapi.models.partner import SupplierReceiptCorrection
from dz_fastapi.models.shipment_correction import ShipmentCorrection
from dz_fastapi.services.one_c_enterprise_data_export import event_document_ref

_JOB_LIMIT = 3
_RETRY_AFTER = timedelta(minutes=2)
DRAFT_NUMBER = "б/н"
# вид -> документ-основание, документ корректировки
_COLLECTIONS = {
    "shipment": ("Document_РасходнаяНакладная", "Document_КорректировкаРеализации"),
    "receipt": ("Document_ПриходнаяНакладная", "Document_КорректировкаПоступления"),
}
_SOURCE_ENTITY = {"shipment": "shipment", "receipt": "supplier_receipt"}


async def corrections_go_to_one_c(session: AsyncSession) -> bool:
    from dz_fastapi.services.one_c_odata_write import write_all_enabled

    config = await session.get(OneCEnterpriseConfig, 1)
    return write_all_enabled() and config is not None and bool(config.enabled)


async def correction_state(session: AsyncSession, kind: str, ids) -> dict:
    """Что ответила 1С по корректировкам, по их идентификаторам."""
    rows = (await session.scalars(select(OneCCorrection).where(
        OneCCorrection.kind == kind, OneCCorrection.correction_id.in_(list(ids)),
    ))).all()
    return {
        row.correction_id: {
            "one_c_status": row.status, "one_c_number": row.number,
            "one_c_error": row.error,
        }
        for row in rows
    }


async def request_correction(session: AsyncSession, kind: str, correction_id: int) -> None:
    if not await corrections_go_to_one_c(session):
        return
    session.add(OneCCorrection(
        kind=kind, correction_id=correction_id, status="pending",
        ref=str(uuid5(NAMESPACE_URL, f"dragonzap:correction:{kind}:{correction_id}")),
    ))
    await session.flush()


async def _correction(session: AsyncSession, kind: str, correction_id: int):
    model = ShipmentCorrection if kind == "shipment" else SupplierReceiptCorrection
    return await session.scalar(
        select(model).options(selectinload(model.items)).where(model.id == correction_id)
    )


async def _product_refs(session: AsyncSession, event: OneCExchangeEvent) -> dict:
    """Строка нашего документа -> карточка номенклатуры в УНФ."""
    from dz_fastapi.services.one_c_odata_write import _missing_cards, _product, _resolved_payload

    payload = await _resolved_payload(session, event)
    _missing_cards(payload, None)
    return {
        item.get("item_id"): _product(item).get("_odata_ref")
        for item in payload.get("items") or []
    }


def _lines(kind: str, correction, products: dict) -> list[dict]:
    lines = []
    for row in correction.items:
        item_id = row.shipment_item_id if kind == "shipment" else row.receipt_item_id
        price_before, price_after = row.price_before, row.price_after
        if row.quantity_before == row.quantity_after and price_before == price_after:
            continue
        if not products.get(item_id):
            raise ValueError("Для строки корректировки нет карточки номенклатуры в 1С")
        lines.append({
            "product": products[item_id],
            "quantity_before": row.quantity_before,
            "quantity_after": row.quantity_after,
            "price_before": None if price_before is None else float(price_before),
            "price_after": None if price_after is None else float(price_after),
        })
    return lines


async def _build_job(session: AsyncSession, record: OneCCorrection) -> dict:
    correction = await _correction(session, record.kind, record.correction_id)
    if correction is None:
        raise ValueError("Корректировка не найдена")
    source_id = correction.shipment_id if record.kind == "shipment" else correction.receipt_id
    entity = _SOURCE_ENTITY[record.kind]
    event = await session.scalar(select(OneCExchangeEvent).where(
        OneCExchangeEvent.entity_type == entity,
        OneCExchangeEvent.entity_id == source_id,
        OneCExchangeEvent.event_type == "posted",
    ).order_by(OneCExchangeEvent.id.desc()).limit(1))
    if event is None:
        raise ValueError("Исходный документ не передавался в 1С")
    basis_collection, collection = _COLLECTIONS[record.kind]
    job = {
        "id": record.id,
        "kind": record.kind,
        "ref": record.ref,
        "collection": collection,
        "basis_collection": basis_collection,
        "basis_ref": event.ed_unf_ref or event_document_ref(
            entity, (event.payload or {}).get("document_id"), event.payload
        ),
        "date": str(correction.posted_at.isoformat())[:19],
        "lines": _lines(record.kind, correction, await _product_refs(session, event)),
        "number": None,
        "supplier_number": "",
        "supplier_date": None,
    }
    if record.kind == "shipment":
        if correction.doc_number != DRAFT_NUMBER:
            job["number"] = correction.doc_number
        job["comment"] = f"DragonZap: корректировка {correction.id}. {correction.reason}"
    else:
        job["supplier_number"] = correction.document_number or ""
        if correction.document_date:
            job["supplier_date"] = correction.document_date.isoformat()
        job["comment"] = f"DragonZap: КСФ {correction.id}. {correction.comment or ''}".strip()
    if not job["lines"]:
        raise ValueError("В корректировке нет изменённых строк")
    return job


async def correction_jobs(session: AsyncSession) -> list[dict]:
    records = (await session.scalars(
        select(OneCCorrection).where(or_(
            OneCCorrection.status == "pending",
            (OneCCorrection.status == "error")
            & (OneCCorrection.requested_at < now_moscow() - _RETRY_AFTER),
        )).order_by(OneCCorrection.requested_at).limit(_JOB_LIMIT)
    )).all()
    jobs = []
    for record in records:
        try:
            jobs.append(await _build_job(session, record))
        except (KeyError, TypeError, ValueError) as exc:
            record.status = "error"
            record.error = str(exc)[:500]
            record.requested_at = now_moscow()
    await session.flush()
    return jobs


async def apply_correction_result(session: AsyncSession, result: dict) -> None:
    record = await session.get(OneCCorrection, result["id"])
    if record is None or record.status == "done":
        return
    number = str(result.get("number") or "").strip()
    error = result.get("error")
    if error or not number:
        record.status = "error"
        record.error = (error or "1С не вернула номер корректировки")[:500]
        record.requested_at = now_moscow()
        await session.flush()
        return
    record.status, record.error = "done", None
    record.number, record.date = number, result.get("date")
    if record.kind == "shipment":
        correction = await session.get(ShipmentCorrection, record.correction_id)
        if correction is not None:
            if correction.doc_number == DRAFT_NUMBER:
                taken = await session.scalar(select(ShipmentCorrection.id).where(
                    ShipmentCorrection.doc_number == number,
                    ShipmentCorrection.id != correction.id,
                ).limit(1))
                # 1С начинает нумерацию заново каждый год.
                correction.doc_number = f"{number}/{str(record.date)[:4]}" if taken else number
            correction.external_id = record.ref
            correction.sync_status = "synced"
    await session.flush()

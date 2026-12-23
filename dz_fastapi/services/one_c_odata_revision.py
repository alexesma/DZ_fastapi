"""Deliver changes and cancellations of documents that UNF already has.

UNF ignores a repeated EnterpriseData object, so once a document reached UNF
its later states go through OData: the agent unposts it, replaces the lines and
posts it again, or only unposts it for a cancellation.
"""

import os
from decimal import Decimal

from sqlalchemy import and_, exists, false, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.one_c import OneCExchangeEvent
from dz_fastapi.services.one_c_enterprise_data_apply import _apply_source_result, _parse_date
from dz_fastapi.services.one_c_enterprise_data_export import (
    event_body_objects,
    event_document_ref,
    item_price,
)
from dz_fastapi.services.one_c_mapping_check import check_payload, format_errors
from dz_fastapi.services.one_c_odata_reconcile import (
    expected_from_objects,
    resolve_payload_catalogs,
)

# UNF represents returns as incoming/outgoing invoices with a return operation.
DOCUMENT_COLLECTIONS = {
    "shipment": "Document_РасходнаяНакладная",
    "supplier_receipt": "Document_ПриходнаяНакладная",
    "customer_return": "Document_ПриходнаяНакладная",
    "supplier_return": "Document_РасходнаяНакладная",
    "customer_order": "Document_ЗаказПокупателя",
    "supplier_order": "Document_ЗаказПоставщику",
}
_STOCK_COLLECTIONS = {
    "manual_receipt": "Document_ОприходованиеЗапасов",
    "manual_writeoff": "Document_СписаниеЗапасов",
}
_ENTITY_TYPES = (*DOCUMENT_COLLECTIONS, "stock_document")
_EVENT_TYPES = ("posted", "cancelled")
# Marks errors reported by UNF: they are retried by the operator, not automatically.
UNF_ERROR_PREFIX = "1С не применила изменение: "
_JOB_LIMIT = 3


def revisions_enabled() -> bool:
    """Off until the agent that understands revision jobs is deployed."""
    return os.getenv("ONE_C_ODATA_REVISIONS", "").strip().lower() in {"1", "true", "yes", "on"}


def document_collection(entity_type: str, payload: dict | None) -> str | None:
    if entity_type == "stock_document":
        return _STOCK_COLLECTIONS.get((payload or {}).get("document_type"))
    return DOCUMENT_COLLECTIONS.get(entity_type)


def revision_filter():
    """Events whose document is already in UNF: EnterpriseData cannot change it."""
    if not revisions_enabled():
        return false()
    event = OneCExchangeEvent
    prior = aliased(OneCExchangeEvent)
    already_in_unf = exists(select(prior.id).where(
        prior.entity_type == event.entity_type,
        prior.entity_id == event.entity_id,
        prior.id < event.id,
        or_(prior.ed_message_no.is_not(None), prior.ed_unf_ref.is_not(None)),
    ).correlate(event))
    return and_(
        event.entity_type.in_(_ENTITY_TYPES),
        event.event_type.in_(_EVENT_TYPES),
        ~func.coalesce(event.payload["unf_origin"].as_boolean(), false()),
        or_(func.coalesce(event.payload["unf_revision"].as_boolean(), false()), already_in_unf),
    )


def _pending_query():
    event = OneCExchangeEvent
    unread = aliased(OneCExchangeEvent)
    latest = (
        select(func.max(event.id))
        .where(event.event_type.in_(_EVENT_TYPES))
        .group_by(event.entity_type, event.entity_id)
    )
    # A file that UNF has not read yet could overwrite or recreate the document later.
    unread_file = exists(select(unread.id).where(
        unread.entity_type == event.entity_type,
        unread.entity_id == event.entity_id,
        unread.id < event.id,
        unread.ed_message_no > 0,
        unread.ed_transport_confirmed_at.is_(None),
    ).correlate(event))
    return select(event).where(
        revision_filter(),
        event.id.in_(latest),
        ~unread_file,
        event.ed_message_no.is_(None),
        event.ed_last_error.is_(None),
        event.ed_excluded_at.is_(None),
    )


async def queue_revision(session: AsyncSession, event: OneCExchangeEvent) -> None:
    """Deliver an already sent event again, this time by changing the UNF document."""
    if document_collection(event.entity_type, event.payload) is None:
        raise ValueError("Изменение этого типа документа через OData не поддерживается")
    if (event.payload or {}).get("unf_origin"):
        raise ValueError("Документ создан в УНФ и меняется только там")
    newer = await session.scalar(select(OneCExchangeEvent.id).where(
        OneCExchangeEvent.entity_type == event.entity_type,
        OneCExchangeEvent.entity_id == event.entity_id,
        OneCExchangeEvent.event_type.in_(_EVENT_TYPES),
        OneCExchangeEvent.id > event.id,
    ).order_by(OneCExchangeEvent.id.desc()).limit(1))
    if newer is not None:
        raise ValueError(f"Есть более новое событие №{newer}; откройте его")
    event.payload = {**(event.payload or {}), "unf_revision": True}
    event.ed_message_no = None
    event.ed_sent_at = None
    event.ed_transport_confirmed_at = None
    event.ed_last_error = None
    event.ed_excluded_at = None
    event.ed_exclusion_reason = None
    event.ed_odata_audit = None
    event.ed_odata_checked_at = None
    await session.flush()


async def _document_ref(session: AsyncSession, event: OneCExchangeEvent) -> str:
    # UNF may keep the document under its own GUID, reported for any earlier state.
    known = await session.scalar(select(OneCExchangeEvent.ed_unf_ref).where(
        OneCExchangeEvent.entity_type == event.entity_type,
        OneCExchangeEvent.entity_id == event.entity_id,
        OneCExchangeEvent.id <= event.id,
        OneCExchangeEvent.ed_unf_ref.is_not(None),
    ).order_by(OneCExchangeEvent.id.desc()).limit(1))
    return known or event_document_ref(
        event.entity_type, (event.payload or {}).get("document_id"), event.payload
    )


def _line(entity_type: str, item: dict, vat_payer: bool) -> dict:
    product = item.get("physical") or item.get("autopart") or item
    if not product.get("_odata_ref"):
        raise ValueError(
            f"OData: в УНФ нет карточки номенклатуры {product.get('oem') or ''}".strip()
        )
    if item.get("marking_required") or item.get("marking_codes"):
        raise ValueError("OData: изменение маркируемого товара выполните в УНФ вручную")
    quantity = item.get("quantity")
    if quantity is None:
        quantity = item.get("requested_qty")
    quantity = Decimal(str(quantity or 0))
    if entity_type == "stock_document":
        price = Decimal(str(item.get("cost_price") or 0))
        total = rate = None
    else:
        price = item_price(item) or Decimal("0")
        total = item.get("total_price_with_vat")
        rate = item.get("vat_rate", "22") if vat_payer else None
    if quantity <= 0 or (entity_type != "stock_document" and price <= 0):
        raise ValueError("OData: в строке нет количества или цены")
    amount = Decimal(str(total)) if total is not None else quantity * price
    no_vat = rate is None or str(rate).strip().lower() in {"none", "no_vat", "без ндс"}
    return {
        "product": product["_odata_ref"],
        "quantity": float(quantity),
        "price": float(round(price, 2)),
        "amount": float(round(amount, 2)),
        "vat_rate": None if no_vat else float(Decimal(str(rate))),
    }


async def _build_job(session: AsyncSession, event: OneCExchangeEvent) -> dict:
    from dz_fastapi.services.one_c_enterprise_dispatch import (
        FullyRejectedOrder,
        _company,
        _current_payload,
        event_company_id,
    )

    collection = document_collection(event.entity_type, event.payload)
    if collection is None:
        raise ValueError("Изменение этого типа документа через OData не поддерживается")
    job = {
        "event_id": event.id,
        "collection": collection,
        "ref": await _document_ref(session, event),
    }
    if event.event_type == "cancelled":
        event.ed_odata_expected = None
        return {**job, "kind": "cancel"}
    company_id = await event_company_id(session, event)
    company = await (
        _company(session) if company_id is None else _company(session, company_id)
    )
    try:
        payload = await _current_payload(session, event, repair_receipt=False)
    except FullyRejectedOrder:
        # Nothing is accepted any more: the UNF order must stop being posted.
        event.ed_odata_expected = None
        return {**job, "kind": "cancel"}
    payload = await resolve_payload_catalogs(session, payload, company)
    blocking = format_errors(check_payload(event.entity_type, event.event_type, payload, company))
    if blocking:
        raise ValueError(blocking)
    vat_payer = company.get("vat_payer") is not False or event.entity_type not in {
        "customer_order", "shipment", "customer_return",
    }
    lines = [
        _line(event.entity_type, item, vat_payer) for item in payload.get("items") or []
    ]
    if not lines:
        raise ValueError("OData: в документе не осталось строк")
    # Keep the exact new content for the later read-only reconciliation.
    event.ed_odata_expected = expected_from_objects(
        event_body_objects(event.entity_type, event.event_type, payload, company)
    )
    return {**job, "kind": "update", "lines": lines}


async def revision_jobs(session: AsyncSession) -> list[dict]:
    if not revisions_enabled():
        return []
    events = (await session.scalars(
        _pending_query().order_by(OneCExchangeEvent.id).limit(_JOB_LIMIT)
        .with_for_update(of=OneCExchangeEvent, skip_locked=True)
    )).all()
    jobs = []
    for event in events:
        try:
            jobs.append(await _build_job(session, event))
        except (KeyError, TypeError, ValueError) as exc:
            event.ed_last_error = str(exc)
    return jobs


async def apply_revision_result(
    session: AsyncSession, *, event_id: int, ref: str | None, number: str | None,
    date: str | None, posted: bool, done: bool, error: str | None,
) -> bool:
    event = await session.scalar(
        _pending_query().where(OneCExchangeEvent.id == event_id)
        .with_for_update(of=OneCExchangeEvent)
    )
    if event is None:
        return False
    if ref and ref != await _document_ref(session, event):
        return False
    now = now_moscow()
    if ref and number:
        event.ed_unf_ref = ref
        event.ed_unf_number = number
        event.ed_unf_date = _parse_date(date) if date else None
        event.ed_unf_posted = posted
        event.ed_unf_received_at = now
    if not done:
        event.ed_last_error = (UNF_ERROR_PREFIX + (error or "нет подтверждения"))[:2000]
        return True
    # Message 0 marks a document delivered directly, outside the FTP message queue.
    event.ed_message_no = 0
    event.ed_sent_at = now
    event.ed_transport_confirmed_at = now
    event.ed_unf_received_at = now
    await _apply_source_result(
        session, event, {"ref": ref, "number": number, "date": date, "posted": posted}, now
    )
    return True

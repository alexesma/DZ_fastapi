"""Create UNF documents through OData so that UNF numbers them within seconds.

Only shipments whose event asks for a native UNF number take this path; every
other document still goes to UNF through EnterpriseData.
"""

import xml.etree.ElementTree as ET
from decimal import Decimal

from sqlalchemy import and_, false, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.one_c import OneCExchangeEvent, OneCODataCatalogEntry, OneCODataCatalogState
from dz_fastapi.services.one_c_enterprise_data_apply import _apply_source_result, _parse_date
from dz_fastapi.services.one_c_enterprise_data_export import DATA_NS, _warehouse, event_document_ref
from dz_fastapi.services.one_c_mapping_check import check_payload, format_errors
from dz_fastapi.services.one_c_odata_reconcile import resolve_payload_catalogs
from dz_fastapi.services.one_c_odata_revision import revision_filter

_JOB_LIMIT = 3


def odata_write_filter():
    """Events that must never be sent through EnterpriseData."""
    return and_(
        OneCExchangeEvent.entity_type == "shipment",
        OneCExchangeEvent.event_type == "posted",
        func.coalesce(OneCExchangeEvent.payload["unf_numbering"].as_boolean(), false()),
    )


def _latest_shipment_events():
    return (
        select(func.max(OneCExchangeEvent.id))
        .where(OneCExchangeEvent.entity_type == "shipment",
               OneCExchangeEvent.event_type.in_(("posted", "cancelled")))
        .group_by(OneCExchangeEvent.entity_id)
    )


def _pending_query():
    return select(OneCExchangeEvent).where(
        odata_write_filter(),
        ~revision_filter(),
        OneCExchangeEvent.id.in_(_latest_shipment_events()),
        OneCExchangeEvent.ed_message_no.is_(None),
        OneCExchangeEvent.ed_last_error.is_(None),
        OneCExchangeEvent.ed_excluded_at.is_(None),
    )


async def _warehouse_ref(session: AsyncSession, warehouse: dict | None) -> str:
    node = ET.Element("root")
    _warehouse(node, warehouse)
    guid = node.findtext(f"{{{DATA_NS}}}Склад/{{{DATA_NS}}}Ссылка")
    name = node.findtext(f"{{{DATA_NS}}}Склад/{{{DATA_NS}}}Наименование")
    entries = (await session.scalars(select(OneCODataCatalogEntry).join(
        OneCODataCatalogState,
        (OneCODataCatalogEntry.kind == OneCODataCatalogState.kind)
        & (OneCODataCatalogEntry.scan == OneCODataCatalogState.active_scan),
    ).where(OneCODataCatalogEntry.kind == "warehouse"))).all()
    active = [e for e in entries if not e.data.get("deleted") and not e.data.get("folder")]
    matches = [e.ref for e in active if e.ref == guid] or [
        e.ref for e in active
        if str(e.data.get("name") or "").strip().casefold() == str(name).strip().casefold()
    ]
    if len(matches) != 1:
        raise ValueError(f"OData: склад «{name}» не найден в УНФ однозначно")
    return matches[0]


async def _build_job(session: AsyncSession, event: OneCExchangeEvent) -> dict:
    from dz_fastapi.services.one_c_enterprise_dispatch import (
        _company,
        _current_payload,
        event_company_id,
    )

    company_id = await event_company_id(session, event)
    company = await (
        _company(session) if company_id is None else _company(session, company_id)
    )
    payload = await _current_payload(session, event, repair_receipt=False)
    payload = await resolve_payload_catalogs(session, payload, company)
    blocking = format_errors(check_payload(event.entity_type, event.event_type, payload, company))
    if blocking:
        raise ValueError(blocking)
    customer = payload.get("customer") or {}
    contract = (customer.get("one_c_contract") or {}).get("guid")
    refs = {
        "организация": payload.get("_odata_organization_ref"),
        "покупатель": customer.get("_odata_ref"),
        "договор": contract,
    }
    missing = [name for name, ref in refs.items() if not ref]
    if missing:
        raise ValueError("OData: в УНФ не найдены: " + ", ".join(missing))
    lines = []
    for item in payload.get("items") or []:
        product = item.get("physical") or item.get("autopart") or item
        if not product.get("_odata_ref"):
            raise ValueError(
                f"OData: в УНФ нет карточки номенклатуры {product.get('oem') or ''}".strip()
            )
        if item.get("marking_required") or item.get("marking_codes"):
            raise ValueError("OData: маркируемый товар пока передаётся только через обмен")
        quantity = Decimal(str(item.get("quantity") or 0))
        price = Decimal(str(item.get("price") or 0))
        if quantity <= 0 or price <= 0:
            raise ValueError("OData: в строке нет количества или цены")
        rate = item.get("vat_rate", "22")
        no_vat = rate is None or str(rate).strip().lower() in {"none", "no_vat", "без ндс"}
        lines.append({
            "product": product["_odata_ref"],
            "quantity": float(quantity),
            "price": float(price),
            "amount": float(round(quantity * price, 2)),
            "vat_rate": None if no_vat else float(Decimal(str(rate))),
        })
    if not lines:
        raise ValueError("OData: в реализации нет строк")
    date = str(payload.get("document_date") or "")[:19]
    if len(date) == 10:
        date += "T12:00:00"
    return {
        "event_id": event.id,
        "ref": event_document_ref(event.entity_type, payload["document_id"], payload),
        "date": date,
        "organization": refs["организация"],
        "counterparty": refs["покупатель"],
        "contract": contract,
        "warehouse": await _warehouse_ref(session, payload.get("warehouse")),
        "comment": "; ".join(filter(None, [
            f"DragonZap: {payload.get('document_number') or event.entity_id}",
            payload.get("barter_marker"),
        ])),
        "lines": lines,
    }


async def write_jobs(session: AsyncSession) -> list[dict]:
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


async def apply_write_result(
    session: AsyncSession, *, event_id: int, ref: str | None, number: str | None,
    date: str | None, posted: bool, error: str | None,
) -> bool:
    event = await session.scalar(
        _pending_query().where(OneCExchangeEvent.id == event_id)
        .with_for_update(of=OneCExchangeEvent)
    )
    if event is None:
        return False
    if ref and ref != event_document_ref(
        event.entity_type, (event.payload or {}).get("document_id"), event.payload
    ):
        return False
    now = now_moscow()
    if ref:
        event.ed_unf_ref = ref
        event.ed_unf_number = number
        event.ed_unf_date = _parse_date(date) if date else None
        event.ed_unf_posted = posted
        event.ed_unf_received_at = now
    if not posted or not number:
        created = f"1С создала накладную № {number}, но не провела. " if number else ""
        event.ed_last_error = (created + (error or "1С не подтвердила создание"))[:2000]
        return True
    # Message 0 marks a document delivered directly, outside the FTP message queue.
    event.ed_message_no = 0
    event.ed_sent_at = now
    event.ed_transport_confirmed_at = now
    await _apply_source_result(
        session, event, {"ref": ref, "number": number, "date": date, "posted": True}, now
    )
    return True

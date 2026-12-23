"""Create UNF documents through OData so that UNF numbers them within seconds.

Shipments whose event asks for a native UNF number take this path, together with
the receipts they cannot be posted without. Everything else still goes to UNF
through EnterpriseData.
"""

import xml.etree.ElementTree as ET
from datetime import timedelta
from decimal import Decimal

from sqlalchemy import and_, false, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.inventory import ShipmentDocument
from dz_fastapi.models.one_c import OneCExchangeEvent, OneCODataCatalogEntry, OneCODataCatalogState
from dz_fastapi.services.one_c_enterprise_data_apply import _apply_source_result, _parse_date
from dz_fastapi.services.one_c_enterprise_data_export import (
    DATA_NS,
    _guid,
    _warehouse,
    event_document_number,
    event_document_ref,
)
from dz_fastapi.services.one_c_mapping_check import check_payload, format_errors
from dz_fastapi.services.one_c_odata_reconcile import _party_request, resolve_payload_catalogs
from dz_fastapi.services.one_c_odata_revision import revision_filter

_JOB_LIMIT = 3
_DEPENDENCY_LIMIT = 20
# A created but unposted invoice usually waits for stock: try again shortly.
_RETRY_AFTER = timedelta(minutes=2)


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
        OneCExchangeEvent.ed_excluded_at.is_(None),
    )


def _ready():
    """New invoices, and created ones that UNF has not managed to post yet."""
    return or_(
        OneCExchangeEvent.ed_last_error.is_(None),
        and_(
            OneCExchangeEvent.ed_unf_ref.is_not(None),
            OneCExchangeEvent.ed_unf_received_at < now_moscow() - _RETRY_AFTER,
        ),
    )


def _is_dependency(event: OneCExchangeEvent) -> bool:
    payload = event.payload or {}
    if payload.get("unf_origin") or payload.get("unf_revision") or payload.get("unf_numbering"):
        return False
    return event.entity_type == "supplier_receipt" or (
        event.entity_type == "stock_document"
        and str(payload.get("document_type") or "") == "manual_receipt"
    )


def _dependency_query():
    """Receipts UNF has not reported yet, whether or not they are on their way."""
    return select(OneCExchangeEvent).where(
        OneCExchangeEvent.entity_type.in_(("supplier_receipt", "stock_document")),
        OneCExchangeEvent.event_type == "posted",
        OneCExchangeEvent.ed_unf_received_at.is_(None),
        OneCExchangeEvent.ed_last_error.is_(None),
        OneCExchangeEvent.ed_excluded_at.is_(None),
        ~revision_filter(),
    )


def _product(item: dict) -> dict:
    return item.get("physical") or item.get("autopart") or item


def _product_ids(payload: dict) -> set:
    return {_product(item).get("autopart_id") for item in payload.get("items") or []} - {None}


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


async def _resolved_payload(session: AsyncSession, event: OneCExchangeEvent) -> dict:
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
    return payload


def _missing_cards(payload: dict, role: str | None) -> list[dict]:
    """Catalogue entries UNF must have before the document; refs go into payload.

    The GUIDs are the ones the file exchange uses, so neither way duplicates them.
    """
    cards = []
    for item in payload.get("items") or []:
        product = _product(item)
        part_id = product.get("autopart_id")
        article = product.get("oem") or item.get("oem")
        # Packaging measured in centimetres needs its own unit: left to the exchange.
        if product.get("_odata_ref") or not part_id or article == "DZPACKAGE":
            continue
        product["_odata_ref"] = _guid("autopart", part_id)
        name = " ".join(str(value).strip() for value in (
            product.get("brand") or item.get("brand"), article,
            product.get("name") or item.get("name"),
        ) if value)
        cards.append({"kind": "product", "ref": product["_odata_ref"],
                      "code": f"DZ-{part_id}", "article": article or "", "name": name})
    if role is None:
        return cards
    party = payload.get(role) or {}
    name = party.get("legal_name") or party.get("name")
    generated = _party_request(party, role)[0]
    ref = party.get("_odata_ref") or generated
    if not ref or not name:
        return cards
    if ref == generated:
        party["_odata_ref"] = ref
        cards.append({"kind": "counterparty", "ref": ref, "name": name, "role": role,
                      "inn": party.get("inn") or "", "kpp": party.get("kpp") or ""})
    contract = party.get("one_c_contract")
    organization = payload.get("_odata_organization_ref")
    if not contract or not party.get("id") or not organization:
        return cards
    if role == "customer":
        own = _guid("customer-contract", party["id"])
    elif contract.get("id"):
        own = _guid("supplier-document-contract", contract["id"])
    else:
        own = _guid("supplier-contract", party["id"])
    title = contract.get("name") or contract.get("number")
    if (contract.get("guid") or own) == own and title:
        contract["guid"] = own
        cards.append({"kind": "contract", "ref": own, "name": title, "role": role,
                      "owner": ref, "organization": organization,
                      "number": contract.get("number") or "",
                      "date": str(contract.get("date") or "")[:10]})
    return cards


def _job_lines(payload: dict, *, price_key: str = "price", zero_price: bool = False) -> list:
    lines = []
    for item in payload.get("items") or []:
        product = _product(item)
        if not product.get("_odata_ref"):
            raise ValueError(
                f"OData: в УНФ нет карточки номенклатуры {product.get('oem') or ''}".strip()
            )
        if item.get("marking_required") or item.get("marking_codes"):
            raise ValueError("OData: маркируемый товар пока передаётся только через обмен")
        quantity = Decimal(str(item.get("quantity") or 0))
        price = Decimal(str(item.get(price_key) or 0))
        if quantity <= 0 or price < 0 or (price == 0 and not zero_price):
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
        raise ValueError("OData: в документе нет строк")
    return lines


def _job_date(payload: dict) -> str:
    date = str(payload.get("document_date") or "")[:19]
    return date + "T12:00:00" if len(date) == 10 else date


def _party_refs(payload: dict, role: str, title: str) -> dict:
    party = payload.get(role) or {}
    refs = {
        "организация": payload.get("_odata_organization_ref"),
        title: party.get("_odata_ref"),
        "договор": (party.get("one_c_contract") or {}).get("guid"),
    }
    missing = [name for name, ref in refs.items() if not ref]
    if missing:
        raise ValueError("OData: в УНФ не найдены: " + ", ".join(missing))
    return {"organization": refs["организация"], "counterparty": refs[title],
            "contract": refs["договор"]}


async def _build_job(session: AsyncSession, event: OneCExchangeEvent, payload: dict) -> dict:
    cards = _missing_cards(payload, "customer")
    return {
        "cards": cards,
        "event_id": event.id,
        "kind": "shipment",
        "ref": event_document_ref(event.entity_type, payload["document_id"], payload),
        "date": _job_date(payload),
        **_party_refs(payload, "customer", "покупатель"),
        "warehouse": await _warehouse_ref(session, payload.get("warehouse")),
        "comment": "; ".join(filter(None, [
            f"DragonZap: {payload.get('document_number') or event.entity_id}",
            payload.get("barter_marker"),
        ])),
        "lines": _job_lines(payload),
    }


async def _build_dependency_job(session: AsyncSession, event: OneCExchangeEvent) -> dict:
    payload = await _resolved_payload(session, event)
    receipt = event.entity_type == "supplier_receipt"
    cards = _missing_cards(payload, "provider" if receipt else None)
    if receipt:
        refs = _party_refs(payload, "provider", "поставщик")
    else:
        if not payload.get("_odata_organization_ref"):
            raise ValueError("OData: в УНФ не найдена организация")
        refs = {"organization": payload["_odata_organization_ref"]}
    return {
        "cards": cards,
        "event_id": event.id,
        "kind": "receipt" if receipt else "surplus",
        "ref": event_document_ref(event.entity_type, payload["document_id"], payload),
        # The same number the file exchange gives: both ways lead to one document.
        "number": event_document_number(event.entity_id),
        "date": _job_date(payload),
        **refs,
        "warehouse": await _warehouse_ref(session, payload.get("warehouse")),
        "supplier_number": str(payload.get("document_number") or "") if receipt else "",
        "comment": f"DragonZap: {payload.get('document_number') or event.entity_id}",
        "lines": _job_lines(
            payload, price_key="price" if receipt else "cost_price", zero_price=not receipt
        ),
    }


async def _dependency_jobs(session: AsyncSession, products: set) -> list[dict]:
    latest = (
        select(func.max(OneCExchangeEvent.id))
        .where(OneCExchangeEvent.entity_type.in_(("supplier_receipt", "stock_document")),
               OneCExchangeEvent.event_type.in_(("posted", "cancelled")))
        .group_by(OneCExchangeEvent.entity_type, OneCExchangeEvent.entity_id)
    )
    events = (await session.scalars(
        _dependency_query().where(OneCExchangeEvent.id.in_(latest))
        .order_by(OneCExchangeEvent.id.desc())
    )).all()
    jobs = []
    for event in events:
        if len(jobs) >= _DEPENDENCY_LIMIT:
            break
        if not _is_dependency(event) or not products & _product_ids(event.payload or {}):
            continue
        try:
            jobs.append(await _build_dependency_job(session, event))
        except (KeyError, TypeError, ValueError):
            # The file exchange still carries it and reports what is wrong.
            continue
    return jobs


async def write_jobs(session: AsyncSession) -> list[dict]:
    events = (await session.scalars(
        _pending_query().where(_ready()).order_by(OneCExchangeEvent.id).limit(_JOB_LIMIT)
        .with_for_update(of=OneCExchangeEvent, skip_locked=True)
    )).all()
    jobs, products = [], set()
    for event in events:
        try:
            payload = await _resolved_payload(session, event)
            jobs.append(await _build_job(session, event, payload))
            products |= _product_ids(payload)
        except (KeyError, TypeError, ValueError) as exc:
            event.ed_last_error = str(exc)
    if not jobs:
        return []
    return await _dependency_jobs(session, products) + jobs


async def apply_write_result(
    session: AsyncSession, *, event_id: int, ref: str | None, number: str | None,
    date: str | None, posted: bool, error: str | None,
) -> bool:
    event = await session.scalar(
        _pending_query().where(OneCExchangeEvent.id == event_id)
        .with_for_update(of=OneCExchangeEvent)
    )
    dependency = event is None
    if dependency:
        event = await session.scalar(
            _dependency_query().where(OneCExchangeEvent.id == event_id)
            .with_for_update(of=OneCExchangeEvent)
        )
        if event is None or not _is_dependency(event):
            return False
    if ref and ref != event_document_ref(
        event.entity_type, (event.payload or {}).get("document_id"), event.payload
    ):
        return False
    # A receipt that was not even created stays with the file exchange.
    if dependency and not ref:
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
        if number and not dependency:
            await _assign_number(session, event, ref, number)
        return True
    # Message 0 marks a document delivered directly, outside the FTP message queue.
    event.ed_message_no = 0
    event.ed_sent_at = now
    event.ed_transport_confirmed_at = now
    event.ed_last_error = None
    await _apply_source_result(
        session, event, {"ref": ref, "number": number, "date": date, "posted": True}, now
    )
    return True


async def _assign_number(
    session: AsyncSession, event: OneCExchangeEvent, ref: str, number: str
) -> None:
    """The user needs the UNF number at once, even while posting is still pending."""
    shipment = await session.get(ShipmentDocument, event.entity_id)
    if shipment is None or shipment.number_assigned_at is not None or shipment.doc_number:
        return
    shipment.external_id = ref
    shipment.doc_number = number.strip()
    shipment.number_assigned_at = now_moscow()

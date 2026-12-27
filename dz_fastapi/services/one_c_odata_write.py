"""Create UNF documents through OData, without the file exchange.

With ONE_C_ODATA_WRITE_ALL every document takes this path; without it only the
shipments that ask for a native UNF number, with the receipts they depend on.
Marked goods stay with EnterpriseData: UNF publishes no marking objects. Only
sales are numbered by UNF, everything else keeps the DragonZap number.
"""

import os
import xml.etree.ElementTree as ET
from datetime import timedelta
from decimal import Decimal

from sqlalchemy import and_, case, false, func, or_, select, true
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.inventory import ShipmentDocument
from dz_fastapi.models.one_c import (
    OneCEnterpriseConfig,
    OneCExchangeEvent,
    OneCODataCatalogEntry,
    OneCODataCatalogState,
)
from dz_fastapi.services.one_c_enterprise_data_apply import _apply_source_result, _parse_date
from dz_fastapi.services.one_c_enterprise_data_export import (
    DATA_NS,
    _guid,
    _warehouse,
    event_document_number,
    event_document_ref,
    item_price,
)
from dz_fastapi.services.one_c_mapping_check import check_payload, format_errors
from dz_fastapi.services.one_c_odata_reconcile import _party_request, resolve_payload_catalogs
from dz_fastapi.services.one_c_odata_revision import revision_filter

_JOB_LIMIT = 10
_DEPENDENCY_LIMIT = 20
# A created but unposted invoice usually waits for stock: try again shortly.
_RETRY_AFTER = timedelta(minutes=2)


# Order matters: goods must arrive before they are sold or returned.
_KINDS = {
    "supplier_receipt": "receipt",
    "stock_document": None,
    "supplier_order": "supplier_order",
    "customer_order": "customer_order",
    "shipment": "shipment",
    "customer_return": "customer_return",
    "supplier_return": "supplier_return",
}
_STOCK_KINDS = {"manual_receipt": "surplus", "manual_writeoff": "writeoff"}
_ROLES = {
    "receipt": "provider", "supplier_order": "provider", "supplier_return": "provider",
    "shipment": "customer", "customer_order": "customer", "customer_return": "customer",
}
# Returns share a UNF journal with sales and receipts, whose numbers come from
# other tables: without a prefix of their own the numbers collide.
_NUMBER_PREFIXES = {"customer_return": "DZV", "supplier_return": "DZP"}
# A company that pays no VAT sells without it, exactly as the file exchange does.
_SALES = ("customer_order", "shipment", "customer_return")


def write_all_enabled() -> bool:
    return os.getenv("ONE_C_ODATA_WRITE_ALL", "").lower() in {"1", "true", "yes"}


def _flag(key: str):
    return func.coalesce(OneCExchangeEvent.payload[key].as_boolean(), false())


def odata_write_filter():
    """Events that must never be sent through EnterpriseData."""
    numbered = and_(OneCExchangeEvent.entity_type == "shipment", _flag("unf_numbering"))
    if write_all_enabled():
        stock = func.coalesce(OneCExchangeEvent.payload["document_type"].as_string(), "")
        numbered = or_(
            numbered,
            and_(
                OneCExchangeEvent.entity_type.in_(tuple(_KINDS)),
                or_(OneCExchangeEvent.entity_type != "stock_document",
                    stock.in_(tuple(_STOCK_KINDS))),
                ~_flag("unf_origin"),
            ),
        )
    return and_(OneCExchangeEvent.event_type == "posted", ~_flag("odata_skip"), numbered)


def _latest_events():
    return (
        select(func.max(OneCExchangeEvent.id))
        .where(OneCExchangeEvent.entity_type.in_(tuple(_KINDS)),
               OneCExchangeEvent.event_type.in_(("posted", "cancelled")))
        .group_by(OneCExchangeEvent.entity_type, OneCExchangeEvent.entity_id)
    )


def _pending_query():
    return select(OneCExchangeEvent).where(
        odata_write_filter(),
        ~revision_filter(),
        OneCExchangeEvent.id.in_(_latest_events()),
        OneCExchangeEvent.ed_message_no.is_(None),
        OneCExchangeEvent.ed_excluded_at.is_(None),
    )


def _ready():
    """New documents, and created ones that UNF has not managed to post yet."""
    return or_(
        OneCExchangeEvent.ed_last_error.is_(None),
        and_(
            OneCExchangeEvent.ed_unf_ref.is_not(None),
            OneCExchangeEvent.ed_unf_received_at < now_moscow() - _RETRY_AFTER,
        ),
    )


def _is_dependency(event: OneCExchangeEvent) -> bool:
    payload = event.payload or {}
    if any(payload.get(key) for key in (
        "unf_origin", "unf_revision", "unf_numbering", "odata_skip"
    )):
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


def _kind(event: OneCExchangeEvent) -> str | None:
    if event.entity_type == "stock_document":
        return _STOCK_KINDS.get(str((event.payload or {}).get("document_type") or ""))
    return _KINDS.get(event.entity_type)


def _product(item: dict) -> dict:
    return item.get("physical") or item.get("autopart") or item


def _product_ids(payload: dict) -> set:
    return {_product(item).get("autopart_id") for item in payload.get("items") or []} - {None}


def _needs_exchange(payload: dict) -> bool:
    """Marking codes and goods measured in centimetres only the exchange can carry."""
    return any(
        item.get("marking_required") or item.get("marking_codes")
        or (_product(item).get("oem") or item.get("oem")) == "DZPACKAGE"
        for item in payload.get("items") or []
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
    if company_id is not None:
        company["second_organization"] = True
    payload = await _current_payload(session, event, repair_receipt=False)
    payload = await resolve_payload_catalogs(session, payload, company)
    blocking = format_errors(check_payload(event.entity_type, event.event_type, payload, company))
    if blocking:
        raise ValueError(blocking)
    if company.get("vat_payer") is False and _kind(event) in _SALES:
        payload["items"] = [{**item, "vat_rate": "none"} for item in payload.get("items") or []]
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
    seed = contract.get("seed") or ""
    if role == "customer":
        own = _guid("customer-contract", f"{party['id']}{seed}")
    elif contract.get("id"):
        own = _guid("supplier-document-contract", f"{contract['id']}{seed}")
    else:
        own = _guid("supplier-contract", f"{party['id']}{seed}")
    title = contract.get("name") or contract.get("number")
    if (contract.get("guid") or own) == own and title:
        contract["guid"] = own
        cards.append({"kind": "contract", "ref": own, "name": title, "role": role,
                      "owner": ref, "organization": organization,
                      "number": contract.get("number") or "",
                      "date": str(contract.get("date") or "")[:10]})
    return cards


def _job_lines(payload: dict, kind: str) -> list:
    stock = kind in ("surplus", "writeoff")
    lines = []
    for item in payload.get("items") or []:
        product = _product(item)
        if not product.get("_odata_ref"):
            raise ValueError(
                f"OData: в УНФ нет карточки номенклатуры {product.get('oem') or ''}".strip()
            )
        quantity = item.get("quantity")
        quantity = Decimal(str(
            (item.get("requested_qty") if quantity is None else quantity) or 0
        ))
        price = Decimal(str(item.get("cost_price") or 0)) if stock else item_price(item)
        if quantity <= 0 or price is None or price < 0 or (price == 0 and not stock):
            raise ValueError("OData: в строке нет количества или цены")
        total = None if stock else item.get("total_price_with_vat")
        rate = item.get("vat_rate", "22")
        no_vat = rate is None or str(rate).strip().lower() in {"none", "no_vat", "без ндс"}
        lines.append({
            "product": product["_odata_ref"],
            "quantity": float(quantity),
            "price": float(price),
            "amount": float(round(quantity * price if total is None else Decimal(str(total)), 2)),
            "vat_rate": None if no_vat else float(Decimal(str(rate))),
        })
    if not lines:
        raise ValueError("OData: в документе нет строк")
    return lines


def _job_date(payload: dict) -> str:
    date = str(payload.get("document_date") or "")[:19]
    return date + "T12:00:00" if len(date) == 10 else date


def _document_number(kind: str, entity_id: int) -> str:
    prefix = _NUMBER_PREFIXES.get(kind)
    return f"{prefix}{entity_id:08d}" if prefix else event_document_number(entity_id)


async def _build_job(session: AsyncSession, event: OneCExchangeEvent, payload: dict) -> dict:
    kind = _kind(event)
    role = _ROLES.get(kind)
    cards = _missing_cards(payload, role)
    party = payload.get(role) or {} if role else {}
    refs = {"организация": payload.get("_odata_organization_ref")}
    if role:
        refs["контрагент"] = party.get("_odata_ref")
    contract = (party.get("one_c_contract") or {}).get("guid")
    # Orders and customer returns travel without a contract when there is none.
    if kind in ("shipment", "receipt", "supplier_return"):
        refs["договор"] = contract
    missing = [name for name, ref in refs.items() if not ref]
    if missing:
        raise ValueError("OData: в УНФ не найдены: " + ", ".join(missing))
    numbered_by_unf = kind == "shipment" and (event.payload or {}).get("unf_numbering")
    number = payload.get("document_number")
    return {
        "event_id": event.id,
        "kind": kind,
        "cards": cards,
        "ref": event_document_ref(event.entity_type, payload["document_id"], payload),
        "number": None if numbered_by_unf else _document_number(kind, event.entity_id),
        "date": _job_date(payload),
        "organization": refs["организация"],
        "counterparty": refs.get("контрагент"),
        "contract": contract,
        "warehouse": await _warehouse_ref(session, payload.get("warehouse")),
        "supplier_number": str(number or "") if kind == "receipt" else "",
        "comment": "; ".join(filter(None, [
            f"DragonZap: {number or event.entity_id}", payload.get("barter_marker"),
        ])),
        "lines": _job_lines(payload, kind),
    }


async def _prepare_job(session: AsyncSession, event: OneCExchangeEvent) -> tuple:
    """A job and its resolved payload, or nothing when the event leaves the queue."""
    from dz_fastapi.services.one_c_enterprise_dispatch import FullyRejectedOrder

    try:
        payload = await _resolved_payload(session, event)
        if _needs_exchange(payload):
            event.payload = {**(event.payload or {}), "odata_skip": True}
            event.ed_last_error = None
            return None, None
        return await _build_job(session, event, payload), payload
    except FullyRejectedOrder as exc:
        event.ed_excluded_at = now_moscow()
        event.ed_exclusion_reason = str(exc)
        event.ed_last_error = None
    except (KeyError, TypeError, ValueError) as exc:
        event.ed_last_error = str(exc)
    return None, None


async def _dependency_jobs(session: AsyncSession, products: set, taken: set) -> list[dict]:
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
        if event.id in taken or not _is_dependency(event) \
                or not products & _product_ids(event.payload or {}):
            continue
        try:
            payload = await _resolved_payload(session, event)
            if not _needs_exchange(payload):
                jobs.append(await _build_job(session, event, payload))
        except (KeyError, TypeError, ValueError):
            # The file exchange still carries it and reports what is wrong.
            continue
    return jobs


async def write_jobs(session: AsyncSession) -> list[dict]:
    from dz_fastapi.services.one_c_enterprise_dispatch import (
        enabled_enterprise_entities,
        outstanding_production_dependencies,
    )

    waiting = outstanding_production_dependencies()
    query = _pending_query().where(
        _ready(),
        ~select(1).where(
            waiting.c.entity_type == OneCExchangeEvent.entity_type,
            waiting.c.entity_id == OneCExchangeEvent.entity_id,
        ).exists(),
    )
    config = await session.get(OneCEnterpriseConfig, 1)
    if write_all_enabled():
        if config is None or not config.enabled:
            return []
        query = query.where(
            OneCExchangeEvent.entity_type.in_(enabled_enterprise_entities(config)),
            OneCExchangeEvent.id >= (config.first_event_id or 1),
        )
    priority = case(
        {name: index for index, name in enumerate(_KINDS)}, value=OneCExchangeEvent.entity_type
    )
    events = (await session.scalars(
        # New documents first, so that retries never hold them back.
        query.order_by(
            case((OneCExchangeEvent.ed_last_error.is_(None), true()), else_=false()).desc(),
            priority, OneCExchangeEvent.id,
        ).limit(_JOB_LIMIT).with_for_update(of=OneCExchangeEvent, skip_locked=True)
    )).all()
    jobs, products = [], set()
    for event in events:
        job, payload = await _prepare_job(session, event)
        if job:
            jobs.append(job)
            if job["kind"] == "shipment":
                products |= _product_ids(payload)
    if not products:
        return jobs
    return await _dependency_jobs(session, products, {job["event_id"] for job in jobs}) + jobs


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
        created = f"1С создала документ № {number}, но не провела. " if number else ""
        event.ed_last_error = (created + (error or "1С не подтвердила создание"))[:2000]
        if number and event.entity_type == "shipment" \
                and (event.payload or {}).get("unf_numbering"):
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

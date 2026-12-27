"""Read-only catalogue matching and accounting document reconciliation."""

from collections import defaultdict
from copy import deepcopy
from datetime import timedelta
from decimal import Decimal, InvalidOperation
from typing import Any
from uuid import UUID, uuid4
from xml.etree import ElementTree as ET

from sqlalchemy import delete, func, or_, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.one_c import OneCODataCatalogEntry, OneCODataCatalogState
from dz_fastapi.services.one_c_enterprise_data_export import DATA_NS, _guid, event_body_objects

CATALOGS = {
    "organization": "Catalog_Организации",
    "counterparty": "Catalog_Контрагенты",
    "contract": "Catalog_ДоговорыКонтрагентов",
    "product": "Catalog_Номенклатура",
    "warehouse": "Catalog_СтруктурныеЕдиницы",
}
CATALOG_PAGE_SIZE = 300
ZERO_GUID = str(UUID(int=0))


def _text(value: Any) -> str:
    return str(value or "").strip()


def _article(value: Any) -> str:
    return "".join(c for c in _text(value).upper() if c.isalnum())


def _party_key(inn: Any, kpp: Any) -> str | None:
    inn, kpp = _text(inn), _text(kpp)
    if inn.isdigit() and (len(inn) == 12 or (len(inn) == 10 and kpp.isdigit() and len(kpp) == 9)):
        return f"inn:{inn}:kpp:{kpp if len(inn) == 10 else ''}"
    return None


def _contract_key(owner: Any, role: Any, number: Any, date: Any, organization: Any) -> str | None:
    date = _text(date)[:10]
    if (owner and owner != ZERO_GUID and organization and organization != ZERO_GUID
            and role and _text(number) and date and date != "0001-01-01"):
        return f"{organization}:{owner}:{role}:{_text(number)}:{date}"
    return None


def catalog_match_key(kind: str, data: dict) -> str | None:
    if data.get("deleted") or data.get("folder"):
        return None
    if kind in {"counterparty", "organization"}:
        return _party_key(data.get("inn"), data.get("kpp"))
    if kind == "contract":
        return _contract_key(
            data.get("owner"), data.get("role"), data.get("number"), data.get("date"),
            data.get("organization")
        )
    if kind == "product":
        code = _text(data.get("code")).upper()
        article = _article(data.get("article"))
        if code.startswith("DZ-") and code[3:].isdigit() and article:
            return f"{code}:{article}"
    return None


async def catalog_jobs(session: AsyncSession) -> list[dict]:
    states = {row.kind: row for row in await session.scalars(select(OneCODataCatalogState))}
    result = []
    for kind, collection in CATALOGS.items():
        state = states.get(kind)
        if (state and not state.pending_scan and state.completed_at
                and state.completed_at > now_moscow() - timedelta(
                    minutes=360 if kind == "product" else 30
                )):
            continue
        result.append({
            "kind": kind, "collection": collection,
            "scan": state.pending_scan if state else None,
            "offset": state.next_offset if state else 0,
            "limit": CATALOG_PAGE_SIZE,
        })
    return result


async def store_catalog_page(
    session: AsyncSession, kind: str, scan: str, offset: int, rows: list[dict],
    *, page_size: int = CATALOG_PAGE_SIZE,
) -> dict:
    # The caller serializes access with the existing exchange advisory lock.
    state = await session.scalar(select(OneCODataCatalogState).where(
        OneCODataCatalogState.kind == kind
    ).with_for_update())
    if state is None:
        state = OneCODataCatalogState(kind=kind, next_offset=0)
        session.add(state)
    if state.active_scan == scan:
        return {"complete": True, "next_offset": 0}
    if state.pending_scan is None and offset == 0:
        state.pending_scan = scan
    if state.pending_scan != scan or offset != state.next_offset:
        raise ValueError("Catalogue cursor changed; retrieve catalog-jobs again")
    if rows:
        # An unstable/paged response can contain duplicate refs. Reject it instead of
        # marking a possibly incomplete scan authoritative.
        refs = {row["ref"] for row in rows}
        if len(refs) != len(rows):
            raise ValueError("Duplicate catalogue GUID in page")
        previous = await session.scalar(select(func.count(OneCODataCatalogEntry.id)).where(
            OneCODataCatalogEntry.kind == kind, OneCODataCatalogEntry.scan == scan,
            OneCODataCatalogEntry.ref.in_(refs),
        ))
        if previous:
            # Restart this scan on duplicate across pages (concurrent changes in UNF).
            await session.execute(delete(OneCODataCatalogEntry).where(
                OneCODataCatalogEntry.kind == kind, OneCODataCatalogEntry.scan == scan,
            ))
            state.pending_scan = None
            state.next_offset = 0
            return {"complete": False, "next_offset": 0, "restart": True}
        await session.execute(insert(OneCODataCatalogEntry).values([
            {"kind": kind, "scan": scan, "ref": row["ref"],
             "match_key": catalog_match_key(kind, row), "data": row}
            for row in rows
        ]))
    state.next_offset += len(rows)
    if len(rows) < page_size:
        state.active_scan = scan
        state.pending_scan = None
        state.next_offset = 0
        state.completed_at = now_moscow()
        await session.execute(delete(OneCODataCatalogEntry).where(
            OneCODataCatalogEntry.kind == kind, OneCODataCatalogEntry.scan != scan,
        ))
    await session.flush()
    return {"complete": state.active_scan == scan, "next_offset": state.next_offset}


async def catalog_status(session: AsyncSession) -> list[dict]:
    states = {row.kind: row for row in await session.scalars(select(OneCODataCatalogState))}
    counts = dict((await session.execute(select(
        OneCODataCatalogEntry.kind, func.count(OneCODataCatalogEntry.id),
    ).join(OneCODataCatalogState, (OneCODataCatalogEntry.kind == OneCODataCatalogState.kind)
           & (OneCODataCatalogEntry.scan == OneCODataCatalogState.active_scan))
        .where(OneCODataCatalogEntry.kind.in_(CATALOGS))
        .group_by(OneCODataCatalogEntry.kind))).all())
    return [{"kind": kind, "count": counts.get(kind, 0),
             "completed_at": states[kind].completed_at if kind in states else None,
             "scanning": bool(kind in states and states[kind].pending_scan)} for kind in CATALOGS]


class AmbiguousCatalogMatch(ValueError):
    """Several active UNF references share a natural key."""


async def _catalog_lookup(session: AsyncSession, kind: str, requests: set[tuple]) -> dict:
    """One query per catalogue, check full scan and only unambiguous exact keys."""
    requests = {(ref, key) for ref, key in requests if ref or key}
    if not requests:
        return {}
    refs = {ref for ref, key in requests if ref}
    keys = {key for ref, key in requests if key}
    conditions = or_(
        OneCODataCatalogEntry.ref.in_(refs), OneCODataCatalogEntry.match_key.in_(keys),
    )
    if kind == "organization":
        # UNF may leave the organization's KPP blank. Inspect the complete
        # organization catalogue so an INN-only fallback cannot hide duplicates.
        inns = {key.split(":")[1] for key in keys if key.startswith("inn:")}
        conditions = or_(conditions, OneCODataCatalogEntry.data["inn"].as_string().in_(inns))
    entries = (await session.scalars(select(OneCODataCatalogEntry).join(
        OneCODataCatalogState, (OneCODataCatalogEntry.kind == OneCODataCatalogState.kind)
        & (OneCODataCatalogEntry.scan == OneCODataCatalogState.active_scan),
    ).where(OneCODataCatalogEntry.kind == kind, conditions))).all()
    by_ref = {entry.ref: entry for entry in entries if not entry.data.get("deleted")
              and not entry.data.get("folder")}
    by_key = defaultdict(list)
    for entry in by_ref.values():
        if entry.match_key:
            by_key[entry.match_key].append(entry)
    resolved = {}
    for ref, key in requests:
        if ref in by_ref:
            entry = by_ref[ref]
            # Exact deterministic ref is reliable unless known natural data contradicts it.
            if key and entry.match_key and entry.match_key != key:
                raise ValueError(f"OData: GUID {ref} соответствует другой карточке {kind}")
            resolved[(ref, key)] = entry.ref
        elif key and len(by_key[key]) == 1:
            resolved[(ref, key)] = by_key[key][0].ref
        elif key and len(by_key[key]) > 1:
            raise AmbiguousCatalogMatch(
                f"OData: неоднозначное сопоставление справочника {kind}: {key}"
            )
        elif kind == "organization" and key and key.startswith("inn:"):
            inn = key.split(":")[1]
            candidates = [entry for entry in by_ref.values() if _text(entry.data.get("inn")) == inn]
            if len(candidates) == 1 and not _text(candidates[0].data.get("kpp")):
                resolved[(ref, key)] = candidates[0].ref
    return resolved


def _product(item: dict) -> dict:
    return item.get("physical") or item.get("autopart") or item


def _product_request(item: dict) -> tuple:
    product = _product(item)
    id_ = product.get("autopart_id") or product.get("id")
    article = _article(product.get("oem") or product.get("oem_number") or item.get("oem"))
    return (_guid("autopart", id_) if id_ else None,
            f"DZ-{id_}:{article}" if id_ and article else None)


def _party_request(party: dict, role: str) -> tuple:
    inn, kpp = _text(party.get("inn")), _text(party.get("kpp"))
    identity = (
        f"inn:{inn}:kpp:{kpp}" if inn else (f"{role}:{party['id']}" if party.get("id") else None)
    )
    return _guid("counterparty", identity) if identity else None, _party_key(inn, kpp)


async def existing_customer_contract(session: AsyncSession, party: dict, company: dict) -> dict:
    """Use an existing contract only when its owner, organization and role are exact."""
    request = _party_request(party, "customer")
    organization_request = (None, _party_key(company.get("inn"), company.get("kpp")))
    organization = (await _catalog_lookup(session, "organization", {organization_request})).get(
        organization_request
    )
    owner = (await _catalog_lookup(session, "counterparty", {request})).get(request)
    if not owner or not organization:
        return {}
    entries = (await session.scalars(select(OneCODataCatalogEntry).join(
        OneCODataCatalogState, (OneCODataCatalogEntry.kind == OneCODataCatalogState.kind)
        & (OneCODataCatalogEntry.scan == OneCODataCatalogState.active_scan),
    ).where(
        OneCODataCatalogEntry.kind == "contract",
        OneCODataCatalogEntry.data["owner"].as_string() == owner,
        OneCODataCatalogEntry.data["organization"].as_string() == organization,
        OneCODataCatalogEntry.data["role"].as_string() == "СПокупателем",
    ))).all()
    active = [entry for entry in entries if not entry.data.get("deleted")
              and not entry.data.get("folder")]
    if len(active) != 1:
        return {}
    entry = active[0]
    name = _text(entry.data.get("name"))
    if not name or name.upper().startswith("ТЕСТОВЫЙ"):
        return {}
    date = _text(entry.data.get("date"))[:10]
    return {"guid": entry.ref, "name": name, "number": entry.data.get("number"),
            "date": date if date and date != "0001-01-01" else None}


async def _party_via_contract(session, key, contract, role, organization):
    """A configured contract may identify the correct owner among duplicate tax keys."""
    if not key or not organization or not contract:
        return None
    guid = contract.get("guid")
    number, date = _text(contract.get("number")), _text(contract.get("date"))[:10]
    if not guid and (not number or not date or date == "0001-01-01"):
        return None
    if _text(contract.get("name")).upper().startswith("ТЕСТОВЫЙ"):
        return None
    entries = (await session.scalars(select(OneCODataCatalogEntry).join(
        OneCODataCatalogState, (OneCODataCatalogEntry.kind == OneCODataCatalogState.kind)
        & (OneCODataCatalogEntry.scan == OneCODataCatalogState.active_scan),
    ).where(or_(
        (OneCODataCatalogEntry.kind == "counterparty")
        & (OneCODataCatalogEntry.match_key == key),
        (OneCODataCatalogEntry.kind == "contract")
        & (OneCODataCatalogEntry.data["organization"].as_string() == organization)
        & (OneCODataCatalogEntry.data["role"].as_string() == role),
    )))).all()
    active = [entry for entry in entries if not entry.data.get("deleted")
              and not entry.data.get("folder")]
    owners = {entry.ref for entry in active if entry.kind == "counterparty"}
    matches = [entry for entry in active if entry.kind == "contract"
               and entry.data.get("owner") in owners
               and ((entry.ref == guid) if guid else (
                   _text(entry.data.get("number")) == number
                   and _text(entry.data.get("date"))[:10] == date
               ))]
    if len(matches) == 1:
        return matches[0].data["owner"], matches[0].ref
    return None


async def resolve_payload_catalogs(
    session: AsyncSession, payload: dict, company: dict | None = None,
) -> dict:
    """Reuse actual UNF object GUIDs before export, preserving explicit contract GUIDs."""
    result = deepcopy(payload)
    company = company or {}
    organization_request = (None, _party_key(company.get("inn"), company.get("kpp")))
    organization = (await _catalog_lookup(session, "organization", {organization_request})).get(
        organization_request
    )
    if organization:
        result["_odata_organization_ref"] = organization
    for role in ("customer", "provider"):
        party = result.get(role)
        if not party:
            continue
        request = _party_request(party, role)
        contract = party.get("one_c_contract") or {}
        if contract and company.get("second_organization") and organization:
            # Договор в УНФ принадлежит одной организации: у ИП он свой.
            contract.pop("guid", None)
            contract["seed"] = f":{organization}"
        try:
            ref = (await _catalog_lookup(session, "counterparty", {request})).get(request)
        except AmbiguousCatalogMatch:
            match = await _party_via_contract(
                session, request[1], contract,
                "СПокупателем" if role == "customer" else "СПоставщиком", organization,
            )
            if match is None:
                raise
            ref, contract["guid"] = match
        if ref:
            party["_odata_ref"] = ref
        if contract and not contract.get("guid") and party.get("id") and organization:
            key = _contract_key(ref or request[0],
                                "СПокупателем" if role == "customer" else "СПоставщиком",
                                contract.get("number"), contract.get("date"), organization)
            kind = "customer-contract" if role == "customer" else "supplier-contract"
            seed = contract.get("seed") or ""
            generated = _guid(kind, f"{party['id']}{seed}")
            if role == "provider" and contract.get("id"):
                generated = _guid("supplier-document-contract", f"{contract['id']}{seed}")
            query = (generated, key)
            match = (await _catalog_lookup(session, "contract", {query})).get(query)
            if match:
                contract["guid"] = match
                if not contract.get("name"):
                    contract["name"] = contract.get("number")
    items = result.get("items") or []
    matches = await _catalog_lookup(session, "product", {_product_request(item) for item in items})
    for item in items:
        ref = matches.get(_product_request(item))
        if ref:
            _product(item)["_odata_ref"] = ref
    return result


def _find(node: ET.Element, path: str) -> str | None:
    return node.findtext(path, namespaces={"": DATA_NS})


def expected_from_objects(objects: list[ET.Element]) -> dict | None:
    document = next((
        node for node in objects if node.tag.rsplit("}", 1)[-1].startswith("Документ.")
    ), None)
    if document is None:
        return None
    party_ref = (_find(document, "Контрагент/Ссылка")
                 or _find(document, "КлючевыеСвойства/Контрагент/Ссылка"))
    contract_ref = _find(document, "ДанныеВзаиморасчетов/Договор/Ссылка")
    # Supplier settlements may use a different section; locate the exact emitted contract.
    if contract_ref is None:
        contract_ref = _find(document, ".//Договор/Ссылка")
    return {
        "ref": _find(document, "КлючевыеСвойства/Ссылка"),
        "number": _find(document, "КлючевыеСвойства/Номер"),
        "date": _find(document, "КлючевыеСвойства/Дата"),
        "posted": _find(document, "Проведен") == "true",
        "party_ref": party_ref, "contract_ref": contract_ref,
        "organization_ref": _find(document, "КлючевыеСвойства/Организация/Ссылка"),
        "organization_key": _party_key(
            _find(document, "КлючевыеСвойства/Организация/ИНН"),
            _find(document, "КлючевыеСвойства/Организация/КПП"),
        ),
        "total": _find(document, "Сумма"),
        "lines": [{
            "ref": _find(row, "ДанныеНоменклатуры/Номенклатура/Ссылка"),
            "quantity": _find(row, "Количество"), "price": _find(row, "Цена"),
            "amount": _find(row, "Сумма"),
        } for row in document.findall("Товары/Строка", namespaces={"": DATA_NS})],
    }


def _without_contracts(payload: dict) -> dict:
    """Stand-in contracts so the composition can be compared without the real one."""
    result = dict(payload)
    for role in ("customer", "provider"):
        if result.get(role):
            result[role] = {**result[role], "one_c_contract": {
                "guid": str(uuid4()), "name": "-", "number": "-", "date": "2000-01-01",
            }}
    return result


async def _expected_from_payload(session, event, payload: dict, company: dict) -> dict | None:
    resolved = await resolve_payload_catalogs(session, payload, company)
    return expected_from_objects(event_body_objects(
        event.entity_type, event.event_type, resolved, company,
    ))


async def expected_for_event(session: AsyncSession, event) -> tuple[dict | None, str]:
    if event.ed_odata_expected is not None:
        expected = deepcopy(event.ed_odata_expected)
        if not expected.get("organization_ref") and expected.get("organization_key"):
            request = (None, expected["organization_key"])
            try:
                expected["organization_ref"] = (await _catalog_lookup(
                    session, "organization", {request}
                )).get(request)
            except ValueError:
                pass
        return expected, "sent_xml"
    try:
        from dz_fastapi.services.one_c_enterprise_dispatch import _company, event_company_id

        company_id = await event_company_id(session, event)
        try:
            company = await _company(session, company_id)
        except ValueError:
            company = {"short_name": "Исторический документ"}
        payload = event.payload or {}
        if event.entity_type == "customer_order" and event.event_type == "posted":
            # Older events stored the customer's requested quantities, while the
            # EnterpriseData exporter sent only accepted lines. Reconstruct the
            # accepted composition for historical reconciliation, never replace
            # an exact saved XML snapshot with current order data.
            from dz_fastapi.services.one_c_outbox import (
                build_customer_order_snapshot,
                resolve_snapshot_nomenclature,
            )

            accepted = await build_customer_order_snapshot(
                session, event.entity_id, accepted_only=True,
            )
            accepted = await resolve_snapshot_nomenclature(session, accepted)
            if not accepted.get("items"):
                return None, "fully_rejected"
            payload = {**payload, "items": accepted["items"]}
        try:
            expected = await _expected_from_payload(session, event, payload, company)
        except ValueError:
            # A contract that is missing or was changed in UNF must not hide
            # differences in goods, quantities and prices.
            expected = await _expected_from_payload(
                session, event, _without_contracts(payload), company
            )
            if expected:
                expected["contract_ref"] = None
        return expected, "historical_snapshot"
    except (ValueError, LookupError, TypeError, InvalidOperation):
        return None, "historical_snapshot"


def _decimal(value: Any) -> Decimal:
    if value is None or value == "":
        raise ValueError("missing numeric field")
    result = Decimal(str(value))
    if not result.is_finite():
        raise ValueError("invalid numeric field")
    return result


def _groups(rows: list[dict]) -> dict:
    grouped = defaultdict(lambda: [Decimal(0), Decimal(0)])
    for row in rows:
        ref = str(UUID(row["ref"]))
        if ref == ZERO_GUID:
            raise ValueError("missing nomenclature")
        quantity = _decimal(row["quantity"])
        price = _decimal(row["price"])
        amount = _decimal(row["amount"])
        key = (ref, price.quantize(Decimal("0.01")))
        grouped[key][0] += quantity
        grouped[key][1] += amount
    return grouped


def reconcile_document(expected: dict | None, actual: dict, source: str) -> dict:
    """Compare a multiset of products/price groups, preserving split equal-price lines."""
    issues = []
    incomplete = []
    if expected is None:
        message = (
            "Все строки заказа у нас отказаны, а в 1С этот заказ есть"
            if source == "fully_rejected" else "Нет точного исходного состава"
        )
        return {"status": "incomplete", "source": source,
                "issues": [{"field": "document", "message": message}]}

    def compare(field: str, wanted: Any, found: Any):
        if found is None:
            incomplete.append(field)
        elif str(wanted) != str(found):
            issues.append({"field": field, "expected": str(wanted), "actual": str(found)})

    if expected.get("number"):
        compare("number", expected["number"], actual.get("number"))
    if expected.get("date"):
        compare("date", expected["date"][:19], _text(actual.get("date"))[:19] or None)
    compare("posted", expected["posted"], actual.get("posted"))
    if actual.get("deleted"):
        issues.append({"field": "deleted", "expected": "false", "actual": "true"})
    for field in ("party_ref", "contract_ref", "organization_ref", "basis_ref"):
        if expected.get(field):
            compare(field, expected[field], actual.get(field))
    if expected.get("organization_key") and not expected.get("organization_ref"):
        incomplete.append("organization_ref")
    if expected.get("basis_required") and not expected.get("basis_ref"):
        incomplete.append("basis_ref")
    try:
        if abs(_decimal(expected.get("total")) - _decimal(actual.get("total"))) > Decimal("0.01"):
            issues.append({"field": "total", "expected": str(expected["total"]),
                           "actual": str(actual["total"])})
    except (ValueError, InvalidOperation):
        incomplete.append("total")
    try:
        if actual.get("lines") is None or not expected.get("lines"):
            raise ValueError("missing lines")
        left, right = _groups(expected["lines"]), _groups(actual["lines"])
        for ref, price in sorted(set(left) | set(right)):
            wanted, found = left.get((ref, price), [0, 0]), right.get((ref, price), [0, 0])
            if wanted[0] != found[0] or abs(wanted[1] - found[1]) > Decimal("0.01"):
                issues.append({"field": "lines", "ref": ref, "price": str(price),
                               "expected_qty": str(wanted[0]), "actual_qty": str(found[0]),
                               "expected_amount": str(wanted[1]), "actual_amount": str(found[1])})
    except (ValueError, KeyError, TypeError, InvalidOperation):
        incomplete.append("lines")
    return {"status": "different" if issues else "incomplete" if incomplete else "matched",
            "source": source, "issues": issues, "incomplete_fields": incomplete}


async def resolve_sent_reference_aliases(session: AsyncSession, event, expected: dict) -> dict:
    """UNF may map a newly sent deterministic GUID to an existing catalogue card.

    Compare against a different GUID only after independent exact catalogue matching.
    Quantities, prices, dates and document numbers still come from the original XML.
    """
    from dz_fastapi.services.one_c_enterprise_dispatch import _company, event_company_id

    original = event.payload or {}
    result = deepcopy(expected)
    try:
        company = await _company(session, await event_company_id(session, event))
        mapped = await resolve_payload_catalogs(session, original, company)
    except (ValueError, KeyError, TypeError):
        return result
    for role in ("customer", "provider"):
        party = original.get(role)
        if not party:
            continue
        remote_party = mapped[role]
        if (result.get("party_ref") == _party_request(party, role)[0]
                and remote_party.get("_odata_ref")):
            result["party_ref"] = remote_party["_odata_ref"]
        contract = party.get("one_c_contract") or {}
        mapped_contract = remote_party.get("one_c_contract") or {}
        if not contract.get("guid") and party.get("id") and mapped_contract.get("guid"):
            kind = "customer-contract" if role == "customer" else "supplier-contract"
            source_ref = _guid(kind, party["id"])
            if role == "provider" and contract.get("id"):
                source_ref = _guid("supplier-document-contract", contract["id"])
            if result.get("contract_ref") == source_ref:
                result["contract_ref"] = mapped_contract["guid"]
    aliases = {_product_request(item)[0]: _product(item).get("_odata_ref")
               for item in mapped.get("items") or [] if _product(item).get("_odata_ref")}
    for row in result.get("lines") or []:
        row["ref"] = aliases.get(row.get("ref"), row.get("ref"))
    return result

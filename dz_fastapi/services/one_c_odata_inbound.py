"""Receive complete UNF document snapshots, independently of outgoing exchange."""

from datetime import timedelta

from sqlalchemy import func, or_, select

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.inventory import ReturnFromCustomer, ReturnToSupplier
from dz_fastapi.models.one_c import OneCExchangeEvent, OneCODataCatalogEntry, OneCODataCatalogState
from dz_fastapi.services.one_c_odata_reconcile import store_catalog_page

INBOUND_COLLECTIONS = {
    "inbound_sales": "Document_РасходнаяНакладная",
    "inbound_receipts": "Document_ПриходнаяНакладная",
    "inbound_customer_order": "Document_ЗаказПокупателя",
    "inbound_supplier_order": "Document_ЗаказПоставщику",
    "inbound_stock_receipt": "Document_ОприходованиеЗапасов",
    "inbound_stock_writeoff": "Document_СписаниеЗапасов",
}
INBOUND_PAGE_SIZE = 50


async def inbound_jobs(session):
    states = {row.kind: row for row in await session.scalars(
        select(OneCODataCatalogState).where(OneCODataCatalogState.kind.in_(INBOUND_COLLECTIONS))
    )}
    jobs = []
    for kind, collection in INBOUND_COLLECTIONS.items():
        state = states.get(kind)
        if (state and not state.pending_scan and state.completed_at
                and state.completed_at > now_moscow() - timedelta(minutes=15)):
            continue
        jobs.append({"kind": kind, "collection": collection,
                     "scan": state.pending_scan if state else None,
                     "offset": state.next_offset if state else 0, "limit": INBOUND_PAGE_SIZE})
    return jobs


async def store_inbound_page(session, kind, scan, offset, rows):
    from dz_fastapi.services.one_c_inbound_identity import source_fingerprint

    if rows:
        entry = OneCODataCatalogEntry
        previous = (await session.scalars(select(entry).join(
            OneCODataCatalogState, (entry.kind == OneCODataCatalogState.kind)
            & (entry.scan == OneCODataCatalogState.active_scan),
        ).where(entry.kind == kind, entry.ref.in_({row["ref"] for row in rows})))).all()
        checked = {row.ref: row.data for row in previous
                   if row.data.get("import_attempted") and not row.data.get("import_error")}
        for row in rows:
            old = checked.get(row["ref"])
            if old and source_fingerprint(old) == source_fingerprint(row):
                row["import_attempted"] = True
    return await store_catalog_page(session, kind, scan, offset, rows, page_size=INBOUND_PAGE_SIZE)


async def inbound_report(session, kind, offset, limit):
    state = await session.scalar(select(OneCODataCatalogState).where(
        OneCODataCatalogState.kind == kind
    ))
    if not state or not state.active_scan:
        return {"items": [], "total": 0, "completed_at": None}
    entry = OneCODataCatalogEntry
    scope = (entry.kind == kind, entry.scan == state.active_scan)
    total = await session.scalar(select(func.count(entry.id)).where(*scope))
    rows = (await session.scalars(select(entry).where(*scope)
                                  .order_by(entry.data["date"].as_string().desc(), entry.id.desc())
                                  .offset(offset).limit(limit))).all()
    # Only an exact observed GUID is treated as a linked document.
    refs = {row.ref for row in rows}
    linked = {}
    events = (await session.execute(select(
        OneCExchangeEvent.id, OneCExchangeEvent.entity_type, OneCExchangeEvent.entity_id,
        OneCExchangeEvent.ed_unf_ref, OneCExchangeEvent.ed_odata_expected["ref"].as_string(),
    ).where(or_(OneCExchangeEvent.ed_unf_ref.in_(refs),
                OneCExchangeEvent.ed_odata_expected["ref"].as_string().in_(refs))).order_by(
        OneCExchangeEvent.id.desc()
    ))).all()
    for event_id, entity_type, entity_id, observed_ref, expected_ref in events:
        for ref in {observed_ref, expected_ref} & refs:
            linked.setdefault(ref, {"event_id": event_id, "entity_type": entity_type,
                                    "entity_id": entity_id})
    for model, entity_type in ((ReturnFromCustomer, "customer_return"),
                               (ReturnToSupplier, "supplier_return")):
        returns = (await session.execute(select(model.id, model.external_id).where(
            model.source_one_c.is_(True), model.external_id.in_(refs)
        ))).all()
        for return_id, ref in returns:
            linked.setdefault(ref, {"entity_type": entity_type, "entity_id": return_id})
    return {"items": [{key: value for key, value in row.data.items() if key != "data"}
                      | {"linked": linked.get(row.ref)} for row in rows],
            "total": total, "completed_at": state.completed_at,
            "scanning": bool(state.pending_scan), "next_offset": offset + len(rows)}


async def inbound_document(session, kind, ref):
    entry = OneCODataCatalogEntry
    return await session.scalar(select(entry).join(
        OneCODataCatalogState, (entry.kind == OneCODataCatalogState.kind)
        & (entry.scan == OneCODataCatalogState.active_scan)
    ).where(entry.kind == kind, entry.ref == ref))


async def inbound_directory(session, raw: dict):
    """Resolve labels from the last complete catalogues without guessing by name."""
    refs = {raw.get("Контрагент_Key"), raw.get("Организация_Key"),
            raw.get("СтруктурнаяЕдиница_Key"), raw.get("Склад_Key"), raw.get("Договор_Key")}
    for row in raw.get("Запасы") or raw.get("Товары") or []:
        refs.add(row.get("Номенклатура_Key") or row.get("Номенклатура"))
    refs = {ref for ref in refs if isinstance(ref, str)}
    if not refs:
        return {}
    entry = OneCODataCatalogEntry
    rows = (await session.scalars(select(entry).join(
        OneCODataCatalogState, (entry.kind == OneCODataCatalogState.kind)
        & (entry.scan == OneCODataCatalogState.active_scan),
    ).where(entry.kind.in_(("product", "organization", "counterparty", "warehouse", "contract")),
            entry.ref.in_(refs)))).all()
    return {row.ref: {"name": row.data.get("name"), "article": row.data.get("article")}
            for row in rows if not row.data.get("deleted") and not row.data.get("folder")}

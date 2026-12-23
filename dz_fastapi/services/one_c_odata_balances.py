"""Complete read-only snapshots of UNF inventory and accounting balances."""

from datetime import timedelta
from decimal import Decimal
from uuid import NAMESPACE_URL, uuid4, uuid5

from sqlalchemy import func, select

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.one_c import OneCODataCatalogEntry, OneCODataCatalogState
from dz_fastapi.services.one_c_odata_reconcile import (
    CATALOG_PAGE_SIZE,
    _article,
    store_catalog_page,
)

BALANCES = ("warehouse_balance", "accounting_balance")


async def balance_jobs(session):
    jobs = []
    for kind in BALANCES:
        state = await session.scalar(select(OneCODataCatalogState).where(
            OneCODataCatalogState.kind == kind
        ).with_for_update())
        if state is None:
            state = OneCODataCatalogState(kind=kind, next_offset=0)
            session.add(state)
        if state.completed_at and not state.pending_scan:
            if state.completed_at > now_moscow() - timedelta(minutes=30):
                continue
        if not state.pending_scan:
            state.pending_scan = str(uuid4())
            state.pending_snapshot_at = now_moscow().replace(microsecond=0)
        jobs.append({
            "kind": kind, "scan": state.pending_scan,
            "period": state.pending_snapshot_at.strftime("%Y-%m-%dT%H:%M:%S"),
            "offset": state.next_offset, "limit": CATALOG_PAGE_SIZE,
        })
    await session.flush()
    return jobs


async def store_balance_page(session, kind, scan, offset, rows):
    state = await session.scalar(select(OneCODataCatalogState).where(
        OneCODataCatalogState.kind == kind
    ).with_for_update())
    if state is None or scan not in (state.pending_scan, state.active_scan):
        raise ValueError("Unknown balance scan")
    if state.active_scan == scan:
        return {"complete": True, "next_offset": 0}
    prepared = []
    for row in rows:
        identity = ":".join([kind, row["product"], row["organization"],
                             row["warehouse"], row["warehouse_type"]])
        prepared.append({**row, "ref": str(uuid5(NAMESPACE_URL, identity))})
    result = await store_catalog_page(session, kind, scan, offset, prepared)
    if result.get("complete"):
        state.snapshot_at = state.pending_snapshot_at
    if result.get("complete") or result.get("restart"):
        state.pending_snapshot_at = None
    return result


async def balance_report(session, kind, offset, limit):
    state = await session.scalar(select(OneCODataCatalogState).where(
        OneCODataCatalogState.kind == kind
    ))
    if not state or not state.active_scan:
        return {"items": [], "total": 0, "snapshot_at": None,
                "scanning": bool(state and state.pending_scan)}
    entry = OneCODataCatalogEntry
    scope = (entry.kind == kind, entry.scan == state.active_scan)
    total = await session.scalar(select(func.count(entry.id)).where(*scope))
    rows = (await session.scalars(select(entry).where(*scope)
                                  .order_by(entry.id).offset(offset).limit(limit))).all()
    product_refs = {row.data["product"] for row in rows}
    warehouse_refs = {row.data["warehouse"] for row in rows}
    organization_refs = {row.data["organization"] for row in rows}
    catalogs = (await session.scalars(select(entry).join(
        OneCODataCatalogState, (entry.kind == OneCODataCatalogState.kind)
        & (entry.scan == OneCODataCatalogState.active_scan),
    ).where(entry.kind.in_(("product", "warehouse", "organization")),
            entry.ref.in_(product_refs | warehouse_refs | organization_refs)))).all()
    lookup = {(row.kind, row.ref): row.data for row in catalogs
              if not row.data.get("deleted") and not row.data.get("folder")}
    candidates = {}
    for ref in product_refs:
        product = lookup.get(("product", ref), {})
        code = str(product.get("code") or "")
        if (code.startswith("DZ-") and code[3:].isdigit() and len(code) <= 13
                and int(code[3:]) <= 2147483647):
            candidates[ref] = int(code[3:])
    parts = dict((await session.execute(select(AutoPart.id, AutoPart.oem_number)
                                        .where(AutoPart.id.in_(candidates.values())))).all())
    items = []
    for row in rows:
        data = row.data
        product = lookup.get(("product", data["product"]), {})
        article = _article(product.get("article"))
        part_id = candidates.get(data["product"])
        matched = bool(part_id in parts and article and article == _article(parts[part_id]))
        items.append({
            **data, "autopart_id": part_id if matched else None,
            "unit_cost": str(Decimal(data["amount"]) / Decimal(data["quantity"]))
            if data.get("amount") is not None and Decimal(data["quantity"]) else None,
            "article": product.get("article"), "name": product.get("name"),
            "warehouse_name": lookup.get(("warehouse", data["warehouse"]), {}).get("name"),
            "organization_name": lookup.get(("organization", data["organization"]), {}).get("name"),
        })
    return {"items": items, "total": total, "snapshot_at": state.snapshot_at,
            "scanning": bool(state.pending_scan), "next_offset": offset + len(rows)}


async def posting_stock_diagnostics(session, event):
    """Current stock evidence for failed sales; historical stock is unknown."""
    if event.entity_type != "shipment" or event.ed_unf_posted is not False:
        return {"available": False, "items": []}
    expected = event.ed_odata_expected or {}
    required = {}
    for line in expected.get("lines") or []:
        ref = line.get("ref")
        quantity = line.get("quantity")
        if ref and quantity is not None:
            required[ref] = required.get(ref, Decimal(0)) + Decimal(str(quantity))
    state = await session.scalar(select(OneCODataCatalogState).where(
        OneCODataCatalogState.kind == "warehouse_balance"
    ))
    if not required or not state or not state.active_scan or not state.snapshot_at:
        return {"available": False, "items": []}
    entry = OneCODataCatalogEntry
    query = select(entry).where(
        entry.kind == "warehouse_balance", entry.scan == state.active_scan,
        entry.data["product"].as_string().in_(required),
    )
    organization = expected.get("organization_ref")
    if organization:
        query = query.where(entry.data["organization"].as_string() == organization)
    stocks = {}
    for row in await session.scalars(query):
        ref = row.data["product"]
        stocks[ref] = stocks.get(ref, Decimal(0)) + Decimal(str(row.data["quantity"]))
    products = (await session.scalars(select(entry).join(
        OneCODataCatalogState, (entry.kind == OneCODataCatalogState.kind)
        & (entry.scan == OneCODataCatalogState.active_scan),
    ).where(entry.kind == "product", entry.ref.in_(required)))).all()
    names = {row.ref: row.data for row in products}
    return {
        "available": True, "snapshot_at": state.snapshot_at,
        "organization_scoped": bool(organization),
        "items": [
            {"ref": ref, "article": names.get(ref, {}).get("article"),
             "name": names.get(ref, {}).get("name"), "required": str(quantity),
             "available": str(stocks.get(ref, Decimal(0)))}
            for ref, quantity in required.items() if stocks.get(ref, Decimal(0)) < quantity
        ],
    }

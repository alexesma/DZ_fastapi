"""Customer-order assembly, own-stock labels and partial realization drafts."""

from collections import defaultdict
from datetime import date, datetime, time
from decimal import Decimal
from hashlib import sha256
from json import dumps
from uuid import uuid4

from sqlalchemy import String, cast, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import joinedload, selectinload

from dz_fastapi.core.time import MOSCOW_TZ, now_moscow
from dz_fastapi.models.autopart import StorageLocation
from dz_fastapi.models.inventory import (
    CrossDockingLabel,
    CustomerOrderPickLabel,
    InventoryItem,
    InventoryScopeType,
    InventorySession,
    InventoryStatus,
    ReserveStatus,
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
    ShipmentPackage,
    ShipmentPackageItem,
    StockByLocation,
    StockLot,
    StockReserve,
    Warehouse,
)
from dz_fastapi.models.partner import (
    CUSTOMER_ORDER_ITEM_STATUS,
    CUSTOMER_ORDER_STATUS,
    STOCK_ORDER_STATUS,
    TYPE_PRICES,
    Client,
    Customer,
    CustomerOrder,
    CustomerOrderItem,
    StockOrder,
    StockOrderItem,
    SupplierOrder,
    SupplierOrderItem,
    SupplierReceipt,
    SupplierReceiptItem,
)
from dz_fastapi.services.company_profile import load_company_requisites
from dz_fastapi.services.dispatch_calendar import dispatch_plan
from dz_fastapi.services.inventory_stock import ensure_default_warehouse
from dz_fastapi.services.partssoft_reconciliation import PARTS_SOFT_SOURCE, format_address

ASSEMBLY_ACTION_PRIORITY = (
    "check_source", "confirm_own_pick", "create_realization", "accept_receipt",
    "print_own_labels", "print_supplier_labels", "await_stock", "await_supplier",
)


def _open_customer_order_condition():
    """Orders with an uncommitted shippable quantity, including old orders."""
    committed = (
        select(func.coalesce(func.sum(ShipmentDocumentItem.quantity), 0))
        .join(ShipmentDocument)
        .where(
            ShipmentDocumentItem.customer_order_item_id == CustomerOrderItem.id,
            ShipmentDocument.status != ShipmentDocumentStatus.CANCELLED,
        )
        .correlate(CustomerOrderItem)
        .scalar_subquery()
    )
    return CustomerOrder.items.any(
        func.coalesce(CustomerOrderItem.ship_qty, 0) > committed
    )


def _received_day(received_at: datetime | None) -> date | None:
    if received_at is None:
        return None
    local = received_at.astimezone(MOSCOW_TZ) if received_at.tzinfo else received_at
    return local.date()


MARKETPLACE_SOURCES = ("ozon", "yandex", "wildberries")


async def list_assembly_page(
    session: AsyncSession, *, customer_id: int | None = None,
    customer_group: str | None = None, date_from: date | None = None,
    date_to: date | None = None, search: str | None = None,
    dispatch_day: date | None = None,
    include_unscheduled: bool = False,
    grouped: bool = False, open_only: bool = True, page: int = 1, page_size: int = 50,
):
    stmt = select(CustomerOrder.id).where(CustomerOrder.deleted_at.is_(None))
    if customer_id is not None:
        stmt = stmt.where(CustomerOrder.customer_id == customer_id)
    if customer_group == "wholesale":
        stmt = stmt.where(CustomerOrder.customer.has(
            Customer.type_prices == TYPE_PRICES.WHOLESALE
        ))
    elif customer_group == "retail":
        stmt = stmt.where(CustomerOrder.customer.has(
            Customer.type_prices.in_((TYPE_PRICES.RETAIL, TYPE_PRICES.CASH))
        ))
    if open_only:
        stmt = stmt.where(_open_customer_order_condition())
    else:
        if date_from is not None:
            stmt = stmt.where(CustomerOrder.received_at >= datetime.combine(date_from, time.min))
        if date_to is not None:
            stmt = stmt.where(CustomerOrder.received_at <= datetime.combine(date_to, time.max))
    if search:
        pattern = f"%{search.strip()[:100]}%"
        stmt = stmt.where(or_(
            cast(CustomerOrder.id, String).ilike(pattern),
            CustomerOrder.order_number.ilike(pattern),
            CustomerOrder.items.any(or_(
                CustomerOrderItem.oem.ilike(pattern),
                CustomerOrderItem.brand.ilike(pattern),
                CustomerOrderItem.name.ilike(pattern),
            )),
        ))
    if grouped:
        # Paginate complete departures, fetching expensive stock data only for this page.
        meta = await session.execute(
            stmt.add_columns(
                CustomerOrder.customer_id, CustomerOrder.received_at,
                CustomerOrder.dispatch_override, Customer.dispatch_calendar,
            ).outerjoin(Customer, Customer.id == CustomerOrder.customer_id)
            .order_by(CustomerOrder.received_at, CustomerOrder.id)
        )
        groups = defaultdict(list)
        for oid, cid, received, override, calendar in meta:
            plan = dispatch_plan(calendar, received, override)
            received_day = _received_day(received)
            if plan:
                if dispatch_day and plan["day"] != dispatch_day:
                    continue
                slot = (0, plan["day"].toordinal(), plan["ready"].isoformat())
            else:
                if dispatch_day and (not include_unscheduled or received_day != dispatch_day):
                    continue
                slot = (1, -received_day.toordinal() if received_day else 0, "")
            key = (slot, cid or 0, 0 if cid else oid)
            groups[key].append(oid)
        start = (page - 1) * page_size
        keys = sorted(groups)[start:start + page_size]
        ids = [oid for key in keys for oid in groups[key]]
        rows = await list_assembly(session, order_ids=ids, limit=len(ids)) if ids else []
        by_id = {row["id"]: row for row in rows}
        return {
            "items": [by_id[oid] for oid in ids if oid in by_id],
            "total": len(groups), "page": page, "page_size": page_size,
        }
    total = int(await session.scalar(select(func.count()).select_from(stmt.subquery())) or 0)
    ids = (await session.execute(
        stmt.order_by(CustomerOrder.received_at.desc(), CustomerOrder.id.desc())
        .offset((page - 1) * page_size).limit(page_size)
    )).scalars().all()
    if not ids:
        return {"items": [], "total": total, "page": page, "page_size": page_size}
    rows = await list_assembly(session, order_ids=list(ids), limit=len(ids))
    by_id = {row["id"]: row for row in rows}
    return {
        "items": [by_id[order_id] for order_id in ids],
        "total": total, "page": page, "page_size": page_size,
    }


def _money(value):
    return float(value or 0)


async def _assembly_data(session: AsyncSession, order_ids: list[int] | None = None, *,
                         customer_id: int | None = None,
                         customer_group: str | None = None,
                         date_from: date | None = None,
                         date_to: date | None = None,
                         search: str | None = None,
                         limit: int = 200):
    stmt = select(CustomerOrder).options(
        joinedload(CustomerOrder.customer), selectinload(CustomerOrder.items),
    ).where(CustomerOrder.deleted_at.is_(None))
    if order_ids is not None:
        stmt = stmt.where(CustomerOrder.id.in_(order_ids))
    if customer_id is not None:
        stmt = stmt.where(CustomerOrder.customer_id == customer_id)
    if customer_group == "wholesale":
        stmt = stmt.where(
            CustomerOrder.customer.has(Customer.type_prices == TYPE_PRICES.WHOLESALE)
        )
    elif customer_group == "retail":
        stmt = stmt.where(CustomerOrder.customer.has(
            Customer.type_prices.in_((TYPE_PRICES.RETAIL, TYPE_PRICES.CASH))
        ))
    if date_from is not None:
        stmt = stmt.where(CustomerOrder.received_at >= datetime.combine(date_from, time.min))
    if date_to is not None:
        stmt = stmt.where(CustomerOrder.received_at <= datetime.combine(date_to, time.max))
    if search:
        pattern = f"%{search.strip()[:100]}%"
        stmt = stmt.where(or_(
            cast(CustomerOrder.id, String).ilike(pattern),
            CustomerOrder.order_number.ilike(pattern),
            CustomerOrder.items.any(or_(
                CustomerOrderItem.oem.ilike(pattern),
                CustomerOrderItem.brand.ilike(pattern),
                CustomerOrderItem.name.ilike(pattern),
            )),
        ))
    orders = (await session.execute(
        stmt.order_by(CustomerOrder.received_at.desc(), CustomerOrder.id.desc()).limit(limit)
    )).scalars().unique().all()
    item_ids = [item.id for order in orders for item in order.items]
    if not item_ids:
        return orders, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}

    own_rows = (await session.execute(
        select(StockOrderItem).join(
            CustomerOrderItem,
            CustomerOrderItem.id == StockOrderItem.customer_order_item_id,
        ).where(
            StockOrderItem.customer_order_item_id.in_(item_ids),
            StockOrderItem.supplier_receipt_item_id.is_(None),
            CustomerOrderItem.status == CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK,
        )
    )).scalars().all()
    own_by_item = defaultdict(list)
    for row in own_rows:
        own_by_item[row.customer_order_item_id].append(row)
    own_ids = [row.id for row in own_rows]
    labels = (await session.execute(
        select(CustomerOrderPickLabel)
        .options(joinedload(CustomerOrderPickLabel.storage_location))
        .where(CustomerOrderPickLabel.stock_order_item_id.in_(own_ids))
    )).scalars().all() if own_ids else []
    own_labels = defaultdict(list)
    for label in labels:
        if label.cancelled_at is None:
            own_labels[label.stock_order_item_id].append(label)
    reserve_ids = {label.reserve_id for label in labels if label.reserve_id is not None}
    active_reserves = (await session.execute(
        select(StockReserve).where(
            StockReserve.id.in_(reserve_ids),
            StockReserve.status == ReserveStatus.ACTIVE,
        )
    )).scalars().all() if reserve_ids else []
    reserves_by_id = {reserve.id: reserve for reserve in active_reserves}

    own_part_ids = {row.autopart_id for row in own_rows if row.autopart_id is not None}
    location_choices = defaultdict(list)
    if own_part_ids:
        balances = (await session.execute(
            select(StockByLocation, StorageLocation)
            .join(StorageLocation, StorageLocation.id == StockByLocation.storage_location_id)
            .where(StockByLocation.autopart_id.in_(own_part_ids),
                   StockByLocation.quantity > 0)
            .order_by(StorageLocation.name, StorageLocation.id)
        )).all()
        reserves = (await session.execute(
            select(StockReserve.autopart_id, StockReserve.storage_location_id,
                   func.sum(StockReserve.quantity))
            .where(StockReserve.autopart_id.in_(own_part_ids),
                   StockReserve.status == ReserveStatus.ACTIVE)
            .group_by(StockReserve.autopart_id, StockReserve.storage_location_id)
        )).all()
        reserved = {(part_id, location_id): int(qty)
                    for part_id, location_id, qty in reserves}
        cross_lots = (await session.execute(
            select(StockLot.autopart_id, StockLot.storage_location_id,
                   func.sum(StockLot.remaining_quantity))
            .join(SupplierReceiptItem,
                  SupplierReceiptItem.id == StockLot.source_receipt_item_id)
            .where(StockLot.autopart_id.in_(own_part_ids),
                   StockLot.remaining_quantity > 0,
                   SupplierReceiptItem.customer_order_item_id.is_not(None))
            .group_by(StockLot.autopart_id, StockLot.storage_location_id)
        )).all()
        cross_stock = {(part_id, location_id): int(qty)
                       for part_id, location_id, qty in cross_lots}
        for balance, location in balances:
            part_id = balance.autopart_id
            capacity = max(0, int(balance.quantity)
                           - reserved.get((part_id, location.id), 0)
                           - reserved.get((part_id, None), 0)
                           - cross_stock.get((part_id, location.id), 0))
            if capacity:
                location_choices[part_id].append((location.id, location.name, capacity))

    receipts = (await session.execute(
        select(SupplierReceiptItem).join(SupplierReceipt)
        .where(SupplierReceiptItem.customer_order_item_id.in_(item_ids),
               SupplierReceipt.posted_at.is_not(None))
    )).scalars().all()
    receipt_by_item = defaultdict(list)
    for row in receipts:
        receipt_by_item[row.customer_order_item_id].append(row)
    receipt_ids = [row.id for row in receipts]
    cross_stock_rows = (await session.execute(
        select(StockOrderItem).where(
            StockOrderItem.supplier_receipt_item_id.in_(receipt_ids))
    )).scalars().all() if receipt_ids else []
    cross_stock_by_receipt = {
        row.supplier_receipt_item_id: row for row in cross_stock_rows
    }
    cross_labels = (await session.execute(
        select(CrossDockingLabel).where(
            CrossDockingLabel.supplier_receipt_item_id.in_(receipt_ids))
    )).scalars().all() if receipt_ids else []
    cross_by_receipt = {label.supplier_receipt_item_id: label for label in cross_labels}
    lots = (await session.execute(
        select(StockLot).where(StockLot.source_receipt_item_id.in_(receipt_ids))
    )).scalars().all() if receipt_ids else []
    lots_by_receipt = defaultdict(list)
    for lot in lots:
        lots_by_receipt[lot.source_receipt_item_id].append(lot)

    shipment_rows = (await session.execute(
        select(ShipmentDocumentItem, ShipmentDocument.status)
        .join(ShipmentDocument)
        .where(ShipmentDocumentItem.customer_order_item_id.in_(item_ids),
               ShipmentDocument.status != ShipmentDocumentStatus.CANCELLED)
    )).all()
    committed = defaultdict(int)
    source_used = defaultdict(int)
    draft_lot_used = defaultdict(int)
    for row, status in shipment_rows:
        committed[row.customer_order_item_id] += int(row.quantity or 0)
        if row.assembly_pick_label_id:
            source_used[("own", row.assembly_pick_label_id)] += int(row.quantity or 0)
        if row.cross_docking_label_id:
            source_used[("cross", row.cross_docking_label_id)] += int(row.quantity or 0)
        if status == ShipmentDocumentStatus.DRAFT and row.preferred_lot_id:
            draft_lot_used[row.preferred_lot_id] += int(row.quantity or 0)
    return (orders, own_by_item, own_labels, receipt_by_item,
            cross_by_receipt, lots_by_receipt, committed, source_used,
            location_choices, cross_stock_by_receipt, reserves_by_id,
            draft_lot_used)


def _sources(item, own_rows, own_labels, receipts, cross_by_receipt,
             lots_by_receipt, source_used, reserves_by_id, draft_lot_used):
    result = []
    for stock_row in own_rows.get(item.id, []):
        for label in own_labels.get(stock_row.id, []):
            if label.picked_at is None:
                continue
            used = source_used[("own", label.id)]
            reserve = reserves_by_id.get(label.reserve_id)
            result.append({
                "type": "own", "id": label.id, "stock_item_id": stock_row.id,
                "autopart_id": stock_row.autopart_id,
                "quantity": label.quantity,
                "free": max(
                    0,
                    min(label.quantity - used, reserve.quantity if reserve else 0),
                ),
                "location_id": label.storage_location_id,
                "location_name": label.storage_location.name,
                "reserve_id": label.reserve_id,
                "lot_id": None,
            })
    for receipt in receipts.get(item.id, []):
        label = cross_by_receipt.get(receipt.id)
        if label is None or int(label.print_count or 0) <= 0:
            continue
        remaining_label = max(
            0, min(int(label.quantity), int(receipt.received_quantity or 0))
            - source_used[("cross", label.id)],
        )
        for lot in sorted(lots_by_receipt.get(receipt.id, []), key=lambda row: row.id):
            free = min(
                remaining_label,
                max(0, int(lot.remaining_quantity or 0) - draft_lot_used[lot.id]),
            )
            if free <= 0:
                continue
            result.append({
                "type": "cross", "id": label.id, "stock_item_id": None,
                "autopart_id": lot.autopart_id,
                "quantity": free, "free": free,
                "location_id": lot.storage_location_id, "location_name": None,
                "reserve_id": None, "lot_id": lot.id,
            })
            remaining_label -= free
            if remaining_label <= 0:
                break
    return result


async def list_assembly(session: AsyncSession, *, customer_id: int | None = None,
                        customer_group: str | None = None,
                        order_ids: list[int] | None = None,
                        date_from: date | None = None,
                        date_to: date | None = None,
                        search: str | None = None,
                        limit: int = 200):
    (orders, own_rows, own_labels, receipts, cross_by_receipt,
     lots_by_receipt, committed, source_used, location_choices,
     cross_stock_by_receipt, reserves_by_id, draft_lot_used) = await _assembly_data(
         session, order_ids, customer_id=customer_id,
         customer_group=customer_group,
         date_from=date_from, date_to=date_to, search=search, limit=limit)
    # Названия поставщиков позиций: назначенный при обработке заказа и тот,
    # от кого фактически пришло поступление (может отличаться).
    receipt_row_ids = {
        row.receipt_id for rows in receipts.values() for row in rows
        if getattr(row, "receipt_id", None)
    }
    provider_by_receipt = {}
    if receipt_row_ids:
        provider_by_receipt = dict((await session.execute(
            select(SupplierReceipt.id, SupplierReceipt.provider_id)
            .where(SupplierReceipt.id.in_(receipt_row_ids))
        )).all())
    supplier_ids = {
        int(item.supplier_id) for order in orders for item in order.items
        if item.supplier_id
    } | {int(value) for value in provider_by_receipt.values() if value}
    supplier_names = {}
    if supplier_ids:
        supplier_names = dict((await session.execute(
            select(Client.id, Client.name).where(Client.id.in_(supplier_ids))
        )).all())

    supplier_lines = defaultdict(list)
    item_ids = [item.id for order in orders for item in order.items]
    if item_ids:
        lines = await session.scalars(
            select(SupplierOrderItem).join(
                SupplierOrder, SupplierOrder.id == SupplierOrderItem.supplier_order_id
            ).where(
                SupplierOrderItem.customer_order_item_id.in_(item_ids),
                SupplierOrder.status != "REMOVED",
            )
        )
        for line in lines:
            supplier_lines[line.customer_order_item_id].append(line)

    result = []
    for order in orders:
        items = []
        totals = defaultdict(float)
        counts = defaultdict(int)
        actions = set()
        for item in order.items:
            ordered = max(int(item.ship_qty or 0), 0)
            own_ordered = sum(max(int(row.quantity or 0), 0) for row in own_rows.get(item.id, []))
            received = sum(
                max(int(row.received_quantity or 0), 0)
                for row in receipts.get(item.id, [])
            )
            cross_labeled = sum(
                min(int(cross_by_receipt[row.id].quantity or 0),
                    int(row.received_quantity or 0))
                for row in receipts.get(item.id, [])
                if row.id in cross_by_receipt and int(cross_by_receipt[row.id].print_count or 0) > 0
            )
            own_labeled = sum(
                int(label.quantity or 0) for row in own_rows.get(item.id, [])
                for label in own_labels.get(row.id, [])
            )
            stock_items = []
            for row in own_rows.get(item.id, []):
                printed = sum(label.quantity for label in own_labels.get(row.id, []))
                pending = [
                    {"id": label.id, "quantity": label.quantity,
                     "location_id": label.storage_location_id,
                     "location": label.storage_location.name}
                    for label in own_labels.get(row.id, []) if label.picked_at is None
                ]
                if pending:
                    actions.add("confirm_own_pick")
                missing = max(0, int(row.quantity or 0) - printed)
                choices = location_choices.get(row.autopart_id, [])
                fit = next((choice for choice in choices if choice[2] >= missing), None)
                printed_locations = [
                    {"id": label.storage_location_id,
                     "name": label.storage_location.name}
                    for label in own_labels.get(row.id, [])
                ]
                stock_items.append({
                    "id": row.id, "quantity": int(row.quantity or 0),
                    "pending_labels": pending,
                    "picked": printed - sum(label["quantity"] for label in pending),
                    "labeled": printed, "remaining": missing,
                    "location": fit[1] if fit else (
                        ", ".join(name for _, name, _ in choices) if choices else None
                    ),
                    "location_split": bool(choices and fit is None),
                    "location_choices": [
                        {"id": location_id, "name": name, "available": capacity}
                        for location_id, name, capacity in choices
                    ],
                    "printed_locations": printed_locations,
                })
            cross_stock_items = [
                {"id": cross_stock_by_receipt[receipt.id].id,
                 "quantity": cross_stock_by_receipt[receipt.id].quantity,
                 "picked_quantity": cross_stock_by_receipt[receipt.id].picked_quantity}
                for receipt in receipts.get(item.id, [])
                if receipt.id in cross_stock_by_receipt
            ]
            sources = _sources(item, own_rows, own_labels, receipts,
                               cross_by_receipt, lots_by_receipt, source_used,
                               reserves_by_id, draft_lot_used)
            available = max(0, min(ordered - committed[item.id],
                                   sum(source["free"] for source in sources)))
            price = _money(item.requested_price)
            totals["order"] += price * int(item.requested_qty or 0)
            totals["own"] += price * own_ordered
            totals["cross"] += price * max(0, ordered - own_ordered)
            counts["ordered"] += ordered
            counts["lines"] += 1
            counts["received"] += received
            counts["rejected"] += max(int(item.reject_qty or 0), 0)
            counts["cross_labeled"] += cross_labeled
            picked = sum(row["picked"] for row in stock_items)
            counts["own_picked"] += picked
            counts["own_labeled"] += own_labeled
            counts["ready"] += available
            counts["committed"] += committed[item.id]
            if item.status == CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER:
                counts["awaiting_receipt"] += max(0, ordered - received)
            counts["awaiting_labels"] += max(0, own_ordered - own_labeled)
            counts["awaiting_labels"] += max(0, received - cross_labeled)
            accepted = sum(int(row.get("picked_quantity") or 0)
                           for row in cross_stock_items)
            counts["awaiting_acceptance"] += max(0, received - accepted)
            source_payload = item.source_payload or {}
            pending_switch = source_payload.get("receipt_stock_source_suggestion")
            source_switch = (
                pending_switch if pending_switch and pending_switch.get("status") == "blocked"
                else source_payload.get("receipt_stock_source_switch")
            )
            if source_switch and source_switch.get("status") == "blocked":
                actions.add("check_source")
            if cross_stock_items and received > accepted:
                actions.add("accept_receipt")
            if any(row["remaining"] > 0 and row["location"] for row in stock_items):
                actions.add("print_own_labels")
            if any(row["remaining"] > 0 and not row["location"] for row in stock_items):
                actions.add("await_stock")
            if received > cross_labeled:
                actions.add("print_supplier_labels")
            if available > 0:
                actions.add("create_realization")
            if (item.status == CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER
                    and ordered > received):
                actions.add("await_supplier")
            if (item.status == CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK
                    and ordered > own_ordered):
                actions.add("await_stock")
            history = source_payload.get("approved_reorders") or {}
            refusals = []
            for line in supplier_lines[item.id]:
                if line.confirmed_quantity is None or str(line.id) in history:
                    continue
                shortage = line.quantity - max(line.confirmed_quantity, line.received_quantity or 0)
                if shortage > 0:
                    refusals.append({"order_id": line.supplier_order_id, "quantity": shortage})
            refused = sum(r["quantity"] for r in refusals)
            counts["supplier_refused"] += refused
            if item.status == CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER:
                counts["supplier_waiting"] += max(0, ordered - received - refused)
            counts["reordered"] += sum(r["quantity"] for r in history.values())
            counts["own_ordered"] += own_ordered
            counts["outstanding"] += max(0, ordered - committed[item.id])
            items.append({
                "id": item.id, "order_id": order.id,
                "customer_id": order.customer_id,
                "brand": item.brand, "oem": item.oem, "name": item.name,
                "actual_brand": item.actual_brand,
                "actual_oem": item.actual_oem,
                "source_switch": source_switch,
                "refusals": refusals,
                "replacements": list(history.values()),
                "rejected": int(item.reject_qty or 0),
                "supplier_names": list(dict.fromkeys(
                    name for name in (
                        [supplier_names.get(int(item.supplier_id))
                         if item.supplier_id else None]
                        + [supplier_names.get(provider_by_receipt.get(row.receipt_id))
                           for row in receipts.get(item.id, [])]
                    ) if name
                )),
                "price": price, "ordered": ordered, "own_ordered": own_ordered,
                "requested": int(item.requested_qty or 0),
                "received": received, "cross_labeled": cross_labeled,
                "own_picked": picked, "own_labeled": own_labeled, "committed": committed[item.id],
                "ready": available,
                "stock_item_ids": [row.id for row in own_rows.get(item.id, [])],
                "stock_items": stock_items,
                "cross_stock_items": cross_stock_items,
                "sources": sources,
            })
        result.append({
            "id": order.id, "number": order.order_number or str(order.id),
            "received_at": order.received_at,
            "received_day": _received_day(order.received_at),
            "reply_mode": getattr(order.customer, "order_reply_mode", None) or "standard",
            "reply_state": (
                "sent" if order.status == CUSTOMER_ORDER_STATUS.SENT else order.reply_state
                or ("waiting" if order.order_config_id else "unconfigured")
            ),
            "dispatch": dispatch_plan(
                getattr(order.customer, "dispatch_calendar", None),
                order.received_at, order.dispatch_override,
            ),
            "customer_id": order.customer_id,
            "customer_name": (
                getattr(order.customer, "document_name", None)
                or getattr(order.customer, "name", None)
                or "—"
            ),
            "customer_label_name": (
                (getattr(order.customer, "label_name", None) or "").strip()
                or getattr(order.customer, "document_name", None)
                or getattr(order.customer, "name", None)
                or "—"
            ),
            "amounts": dict(totals), "counts": dict(counts),
            "actions": [action for action in ASSEMBLY_ACTION_PRIORITY if action in actions],
            "items": items,
        })
    return result


async def update_cross_picks_bulk(
    session: AsyncSession, quantities: dict[int, int], *, user_id: int,
):
    """Validate every receipt row before committing any pick changes."""
    if not quantities or len(quantities) > 200:
        raise ValueError("Выберите от 1 до 200 позиций поступления")
    rows = (await session.execute(
        select(StockOrderItem)
        .where(StockOrderItem.id.in_(quantities))
        .order_by(StockOrderItem.id)
        .with_for_update()
    )).scalars().all()
    if len(rows) != len(quantities):
        raise ValueError("Часть позиций поступления не найдена")
    from dz_fastapi.services.stock_order_packages import get_allocated_stock_order_item_quantity

    for row in rows:
        target = quantities[row.id]
        if row.supplier_receipt_item_id is None:
            raise ValueError("Позиция не относится к поступлению поставщика")
        if target < 0 or target > int(row.quantity or 0):
            raise ValueError(f"Количество позиции #{row.id} вне допустимого диапазона")
        if target < int(row.picked_quantity or 0):
            allocated = await get_allocated_stock_order_item_quantity(
                session, stock_order_item_id=row.id,
            )
            if target < allocated:
                raise ValueError(
                    f"Позиция #{row.id} уже распределена по коробкам: {allocated} шт."
                )
    now = now_moscow()
    order_ids = {row.stock_order_id for row in rows}
    customer_item_ids = {row.customer_order_item_id for row in rows
                         if row.customer_order_item_id is not None}
    for row in rows:
        target = quantities[row.id]
        row.picked_quantity = target
        row.picked_at = now if target else None
        row.picked_by_user_id = user_id if target else None
    await session.flush()
    stock_orders = (await session.execute(
        select(StockOrder).options(selectinload(StockOrder.items))
        .where(StockOrder.id.in_(order_ids)).with_for_update()
    )).scalars().all()
    for stock_order in stock_orders:
        stock_order.status = (
            STOCK_ORDER_STATUS.COMPLETED
            if all(int(item.picked_quantity or 0) >= int(item.quantity or 0)
                   for item in stock_order.items)
            else STOCK_ORDER_STATUS.NEW
        )
    await session.commit()
    if customer_item_ids:
        from dz_fastapi.services.customer_orders import try_finalize_customer_order_response

        customer_order_ids = (await session.execute(
            select(CustomerOrderItem.order_id)
            .where(CustomerOrderItem.id.in_(customer_item_ids))
            .distinct()
        )).scalars().all()
        for customer_order_id in customer_order_ids:
            try:
                await try_finalize_customer_order_response(
                    session, order_id=int(customer_order_id),
                )
            except Exception:
                pass
    return [{"id": row.id, "picked_quantity": quantities[row.id]} for row in rows]


async def _own_location_capacity(session: AsyncSession, autopart_id: int,
                                 location_id: int) -> int:
    physical = (await session.execute(
        select(func.coalesce(func.sum(StockByLocation.quantity), 0)).where(
            StockByLocation.autopart_id == autopart_id,
            StockByLocation.storage_location_id == location_id,
        )
    )).scalar_one()
    reserved = (await session.execute(
        select(func.coalesce(func.sum(StockReserve.quantity), 0)).where(
            StockReserve.autopart_id == autopart_id,
            StockReserve.status == ReserveStatus.ACTIVE,
            (StockReserve.storage_location_id == location_id)
            | StockReserve.storage_location_id.is_(None),
        )
    )).scalar_one()
    cross_lots = (await session.execute(
        select(func.coalesce(func.sum(StockLot.remaining_quantity), 0))
        .join(SupplierReceiptItem,
              SupplierReceiptItem.id == StockLot.source_receipt_item_id)
        .where(StockLot.autopart_id == autopart_id,
               StockLot.storage_location_id == location_id,
               StockLot.remaining_quantity > 0,
               SupplierReceiptItem.customer_order_item_id.is_not(None))
    )).scalar_one()
    return max(0, int(physical) - int(reserved) - int(cross_lots))


async def print_own_labels(session: AsyncSession, stock_item_ids: list[int],
                           user_id: int,
                           storage_location_id: int | None = None, per_unit: bool = False):
    if not stock_item_ids or len(stock_item_ids) > 200:
        raise ValueError("Выберите от 1 до 200 складских позиций")
    rows = (await session.execute(
        select(StockOrderItem).where(StockOrderItem.id.in_(set(stock_item_ids)))
        .order_by(StockOrderItem.id)
        .with_for_update()
    )).scalars().all()
    if len(rows) != len(set(stock_item_ids)):
        raise ValueError("Часть складских позиций не найдена")
    # Lock in a stable order before distributing the selected batch oldest first.
    priority = (await session.execute(
        select(CustomerOrderItem.id, CustomerOrder.received_at, CustomerOrder.id)
        .join(CustomerOrder, CustomerOrder.id == CustomerOrderItem.order_id)
        .where(CustomerOrderItem.id.in_([row.customer_order_item_id for row in rows]))
        .order_by(CustomerOrder.id).with_for_update(of=CustomerOrder)
    )).all()
    ranks = {entry[0]: rank for rank, entry in enumerate(sorted(
        priority, key=lambda x: (x[1] is None, x[1], x[2])
    ))}
    rows.sort(key=lambda row: ranks.get(row.customer_order_item_id, len(ranks)))
    await session.execute(
        select(StockByLocation.id)
        .where(StockByLocation.autopart_id.in_([row.autopart_id for row in rows]))
        .order_by(StockByLocation.id).with_for_update()
    )
    results = []
    for row in rows:
        if row.supplier_receipt_item_id is not None or row.customer_order_item_id is None:
            raise ValueError("Этикетки этого раздела доступны только для нашего склада")
        customer_item = await session.get(CustomerOrderItem, row.customer_order_item_id)
        if customer_item is None or customer_item.status != CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK:
            raise ValueError("Позиция не относится к нашему складу")
        order = await session.get(CustomerOrder, customer_item.order_id)
        if order.deleted_at is not None or row.autopart_id is None:
            raise ValueError("Позиция заказа неактивна")
        await session.execute(
            select(CustomerOrder.id).where(CustomerOrder.id == order.id)
            .with_for_update()
        )
        ozon_warehouse_id = None
        if order.external_source == "yandex":
            from dz_fastapi.models.yandex import YandexSettings

            ozon_warehouse_id = await session.scalar(
                select(YandexSettings.warehouse_id).limit(1)
            )
        if order.external_source == "wildberries":
            from dz_fastapi.models.wb import WbSettings

            ozon_warehouse_id = await session.scalar(select(WbSettings.warehouse_id).limit(1))
        if order.external_source == "ozon":
            from dz_fastapi.models.ozon import OzonFulfillment

            ozon_warehouse_id = await session.scalar(
                select(OzonFulfillment.warehouse_id).where(OzonFulfillment.order_id == order.id)
            )
            if ozon_warehouse_id is None:
                raise ValueError("У заказа Ozon не указан склад")
        existing = (await session.execute(
            select(func.coalesce(func.sum(CustomerOrderPickLabel.quantity), 0)).where(
                CustomerOrderPickLabel.stock_order_item_id == row.id,
                CustomerOrderPickLabel.cancelled_at.is_(None),
            )
        )).scalar_one()
        labeled_total = (await session.execute(
            select(func.coalesce(func.sum(CustomerOrderPickLabel.quantity), 0))
            .join(StockOrderItem,
                  StockOrderItem.id == CustomerOrderPickLabel.stock_order_item_id)
            .where(StockOrderItem.customer_order_item_id == customer_item.id,
                   CustomerOrderPickLabel.cancelled_at.is_(None))
        )).scalar_one()
        unlabelled_committed = (await session.execute(
            select(func.coalesce(func.sum(ShipmentDocumentItem.quantity), 0))
            .join(ShipmentDocument)
            .where(ShipmentDocumentItem.customer_order_item_id == customer_item.id,
                   ShipmentDocumentItem.assembly_pick_label_id.is_(None),
                   ShipmentDocument.status != ShipmentDocumentStatus.CANCELLED)
        )).scalar_one()
        needed = max(
            0,
            min(
                int(row.quantity or 0) - int(existing),
                int(customer_item.ship_qty or 0)
                - int(labeled_total) - int(unlabelled_committed),
            ),
        )
        if not needed:
            continue
        location_rows = (await session.execute(
            select(StockByLocation, StorageLocation)
            .join(StorageLocation, StorageLocation.id == StockByLocation.storage_location_id)
            .where(StockByLocation.autopart_id == row.autopart_id,
                   StockByLocation.quantity > 0)
            .order_by(StorageLocation.name, StorageLocation.id)
            .with_for_update(of=StockByLocation)
        )).all()
        capacities = []
        for _, location in location_rows:
            if ozon_warehouse_id is not None and location.warehouse_id != ozon_warehouse_id:
                continue
            if storage_location_id is not None and location.id != storage_location_id:
                continue
            capacity = await _own_location_capacity(session, row.autopart_id, location.id)
            if capacity > 0:
                capacities.append((location, capacity))
        first_fit = next((pair for pair in capacities if pair[1] >= needed), None)
        chosen = [first_fit] if first_fit else capacities
        customer = await session.get(Customer, order.customer_id)
        for location, capacity in (
            (place, 1 if per_unit else available)
            for place, available in chosen
            for _ in range(min(needed, available) if per_unit else 1)
        ):
            if len(results) >= 1000:
                raise ValueError("За один раз можно напечатать до 1000 этикеток")
            qty = min(needed, capacity)
            if qty <= 0:
                continue
            reserve = StockReserve(
                autopart_id=row.autopart_id, storage_location_id=location.id,
                quantity=qty, status=ReserveStatus.ACTIVE,
                customer_order_item_id=customer_item.id,
                stock_order_item_id=row.id,
                notes="Этикетка отбора заказа клиента",
            )
            session.add(reserve)
            await session.flush()
            label = CustomerOrderPickLabel(
                stock_order_item_id=row.id, storage_location_id=location.id,
                reserve_id=reserve.id, quantity=qty, barcode=uuid4().hex,
                printed_by_user_id=user_id,
            )
            session.add(label)
            await session.flush()
            label.barcode = f"DZ-OWN-{label.id:010d}"
            results.append({
                "id": label.id, "barcode": label.barcode,
                "quantity": qty, "location": location.name,
                "brand": customer_item.brand, "oem": customer_item.oem,
                "name": customer_item.name,
                "order_number": order.order_number or str(order.id),
                "customer_name": (
                    (customer.label_name or "").strip() or customer.document_name
                    if customer else ""
                ),
            })
            needed -= qty
            if needed == 0:
                break
    await session.flush()
    return results


async def realization_preview(session: AsyncSession, orders, assembly):
    customer = await session.get(Customer, orders[0].customer_id, populate_existing=True)
    seller = await load_company_requisites(session, customer.company_profile_id)
    contract = {
        "name": customer.one_c_contract_name,
        "number": customer.one_c_contract_number,
        "date": customer.one_c_contract_date,
        "guid": customer.one_c_contract_guid,
    }
    destination = customer.postal_address or customer.legal_address
    requisites = {
        "organization": seller["full_name"], "organization_inn": seller["inn"],
        "organization_kpp": seller["kpp"],
        "contract": contract, "delivery_address": destination,
    }
    warnings = []
    if not seller["full_name"] or not seller["inn"]:
        warnings.append("Проверьте название и ИНН в профиле нашей организации")
    if not (contract["guid"] or contract["name"] or contract["number"]):
        warnings.append("В карточке клиента не указан основной договор для 1С")
    if not destination:
        warnings.append("В карточке клиента не указан адрес доставки")

    conflicts = []
    for order in orders:
        if order.external_source != PARTS_SOFT_SOURCE:
            continue
        payload = order.external_payload or {}
        address = format_address(
            payload.get("delivery_address") or payload.get("delivery_address_attributes")
        )
        if address and _normalized_address(address) != _normalized_address(destination):
            conflicts.append(
                f"Заказ {order.order_number or order.id}. "
                f"Адрес заказа «{address}» расходится с адресом в карточке клиента "
                f"«{destination or 'не задан'}»"
            )

    lines = []
    for order in assembly:
        for item in order["items"]:
            shippable = item["ordered"]
            ready = item["ready"]
            committed = item["committed"]
            rejected = max(item["rejected"], 0)
            if not shippable and not rejected:
                continue
            lines.append({
                "order_id": order["id"], "item_id": item["id"],
                "order_number": order["number"], "brand": item["brand"], "oem": item["oem"],
                "ordered": item["requested"], "rejected": rejected,
                "price": item["price"],
                "committed": committed, "ready": ready,
                "remaining_after_draft": max(0, shippable - committed - ready),
            })
    signature = dumps(
        [
            sorted(order.id for order in orders), requisites,
            sorted(lines, key=lambda row: row["item_id"]),
        ],
        sort_keys=True, default=str, ensure_ascii=False,
    )
    return {
        "customer_name": customer.document_name, "orders": len(orders), "lines": lines,
        "ready_total": sum(row["ready"] for row in lines),
        "remaining_total": sum(row["remaining_after_draft"] for row in lines),
        "rejected_total": sum(row["rejected"] for row in lines),
        "requisites": requisites, "warnings": warnings, "conflicts": conflicts,
        "preview_token": sha256(signature.encode()).hexdigest(),
    }


def _normalized_address(value):
    return " ".join((value or "").casefold().replace(",", " ").split())


async def create_realization_draft(
    session: AsyncSession, order_ids: list[int], *,
    warehouse_id: int | None = None, vat_by_item: dict[int, Decimal] | None = None,
    preview_token: str | None = None,
):
    if not order_ids or len(order_ids) > 100:
        raise ValueError("Выберите от 1 до 100 заказов клиента")
    selected_ids = sorted(set(order_ids))
    locked = (await session.execute(
        select(CustomerOrder).where(CustomerOrder.id.in_(selected_ids))
        .order_by(CustomerOrder.id).with_for_update()
    )).scalars().all()
    if len(locked) != len(selected_ids) or any(row.deleted_at is not None for row in locked):
        raise ValueError("Один из заказов не найден")
    marketplace = any(row.external_source in MARKETPLACE_SOURCES for row in locked)
    if marketplace and (len(locked) != 1 or warehouse_id is None or vat_by_item is None):
        raise ValueError("Создайте реализацию по этому отправлению в сборке маркетплейса")
    customers = {row.customer_id for row in locked}
    if len(customers) != 1:
        raise ValueError("В один документ можно объединить только заказы одного клиента")
    data = await list_assembly(session, order_ids=selected_ids, limit=len(selected_ids))
    if not marketplace:
        preview = await realization_preview(session, locked, data)
        if preview["conflicts"]:
            raise ValueError(preview["conflicts"][0])
        if preview_token and preview_token != preview["preview_token"]:
            raise ValueError("Реквизиты или количества изменились. Откройте предпросмотр заново")
    warehouses = (await session.execute(
        select(Warehouse).where(Warehouse.is_active.is_(True)).order_by(Warehouse.id)
    )).scalars().all()
    if warehouse_id is None:
        warehouse = (
            warehouses[0] if len(warehouses) == 1 else await ensure_default_warehouse(session)
        )
    else:
        warehouse = next((row for row in warehouses if row.id == warehouse_id), None)
        if warehouse is None:
            raise ValueError("Выбранный склад недоступен")
    location_ids = {location.id for location in warehouse.locations} if warehouse_id else set()
    doc = ShipmentDocument(
        customer_id=next(iter(customers)),
        customer_order_id=selected_ids[0] if len(selected_ids) == 1 else None,
        warehouse_id=warehouse.id, assembly_managed=True,
        reason="Комплектация заказов клиентов",
        notes="Заказы клиентов: " + ", ".join(map(str, selected_ids)),
    )
    session.add(doc)
    await session.flush()
    doc.doc_number = f"SHP-CO-{doc.id:06d}"
    total = 0
    draft_items = []
    for order in data:
        for item in order["items"]:
            remaining = int(item["ready"])
            for source in item["sources"]:
                if warehouse_id is not None and source["location_id"] not in location_ids:
                    continue
                qty = min(remaining, int(source["free"]))
                if qty <= 0:
                    continue
                draft_item = ShipmentDocumentItem(
                    document_id=doc.id,
                    autopart_id=source["autopart_id"],
                    customer_order_item_id=item["id"],
                    customer_oem=item["oem"], customer_brand=item["brand"],
                    customer_name=item["name"], quantity=qty,
                    price=Decimal(str(item["price"])),
                    vat_rate=vat_by_item[item["id"]] if vat_by_item else Decimal("22.00"),
                    storage_location_id=source["location_id"],
                    reserve_id=source["reserve_id"],
                    preferred_lot_id=source["lot_id"],
                    assembly_pick_label_id=source["id"] if source["type"] == "own" else None,
                    cross_docking_label_id=source["id"] if source["type"] == "cross" else None,
                )
                session.add(draft_item)
                draft_items.append(draft_item)
                remaining -= qty
                total += qty
                if remaining == 0:
                    break
    if total == 0:
        raise ValueError("В выбранных заказах пока нет готового количества")
    await session.flush()
    for draft_item in draft_items:
        await validate_assembly_quantity(session, draft_item, int(draft_item.quantity))
    return doc


async def validate_assembly_quantity(session: AsyncSession,
                                     item: ShipmentDocumentItem,
                                     quantity: int) -> None:
    """Bound draft edits by printed sources and the unsent order remainder."""
    if quantity <= 0 or item.customer_order_item_id is None:
        raise ValueError("Количество должно быть больше нуля")
    customer_item = await session.get(CustomerOrderItem, item.customer_order_item_id)
    if customer_item is None:
        raise ValueError("Строка заказа клиента не найдена")
    await session.execute(
        select(CustomerOrder.id).where(CustomerOrder.id == customer_item.order_id)
        .with_for_update()
    )
    other_rows = (await session.execute(
        select(ShipmentDocumentItem).join(ShipmentDocument).where(
            ShipmentDocumentItem.customer_order_item_id == item.customer_order_item_id,
            ShipmentDocumentItem.id != item.id,
            ShipmentDocument.status != ShipmentDocumentStatus.CANCELLED,
        )
    )).scalars().all()
    other_order_qty = sum(int(row.quantity or 0) for row in other_rows)
    if quantity + other_order_qty > int(customer_item.ship_qty or 0):
        raise ValueError("Количество превышает остаток заказа клиента")
    if item.assembly_pick_label_id is not None:
        label = await session.get(CustomerOrderPickLabel, item.assembly_pick_label_id)
        if label is None or label.cancelled_at is not None:
            raise ValueError("Этикетка отбора отменена")
        if label.picked_at is None:
            raise ValueError("Сначала подтвердите сборку товара")
        used = sum(int(row.quantity or 0) for row in other_rows
                   if row.assembly_pick_label_id == label.id)
        if quantity + used > int(label.quantity or 0):
            raise ValueError("Количество превышает напечатанные этикетки")
        reserve = await session.get(StockReserve, label.reserve_id)
        if reserve is None or reserve.status != ReserveStatus.ACTIVE:
            raise ValueError("Резерв по этикетке отбора отсутствует")
        if quantity > int(reserve.quantity or 0):
            raise ValueError("Количество превышает остаток резерва")
    elif item.cross_docking_label_id is not None:
        label = await session.get(CrossDockingLabel, item.cross_docking_label_id)
        if label is None or int(label.print_count or 0) <= 0:
            raise ValueError("Этикетка поступления ещё не напечатана")
        receipt_item = await session.get(SupplierReceiptItem, label.supplier_receipt_item_id)
        receipt = (await session.get(SupplierReceipt, receipt_item.receipt_id)
                   if receipt_item else None)
        if receipt is None or receipt.posted_at is None:
            raise ValueError("Поступление поставщика не проведено")
        used = sum(int(row.quantity or 0) for row in other_rows
                   if row.cross_docking_label_id == label.id)
        if quantity + used > min(int(label.quantity or 0),
                                 int(receipt_item.received_quantity or 0)):
            raise ValueError("Количество превышает этикетку поступления")
        if item.preferred_lot_id is None:
            raise ValueError("Партия поступления не найдена")
        lot = await session.get(StockLot, item.preferred_lot_id)
        if lot is None:
            raise ValueError("Партия поступления не найдена")
        # Posted rows have already reduced lot.remaining_quantity; only drafts
        # need to be subtracted from the physical remainder.
        draft_rows = (await session.execute(
            select(ShipmentDocumentItem.quantity)
            .join(ShipmentDocument)
            .where(ShipmentDocumentItem.preferred_lot_id == lot.id,
                   ShipmentDocumentItem.id != item.id,
                   ShipmentDocument.status == ShipmentDocumentStatus.DRAFT)
        )).scalars().all()
        other_draft = sum(int(value or 0) for value in draft_rows)
        if quantity + other_draft > int(lot.remaining_quantity or 0):
            raise ValueError("Количество превышает остаток партии поступления")
    else:
        raise ValueError("У строки черновика нет источника комплектации")
    boxed = (await session.execute(
        select(func.coalesce(func.sum(ShipmentPackageItem.quantity), 0))
        .where(ShipmentPackageItem.shipment_item_id == item.id)
    )).scalar_one()
    if quantity < int(boxed):
        raise ValueError("Сначала уменьшите количество в коробках")


async def validate_assembly_packing(session: AsyncSession,
                                    doc: ShipmentDocument) -> None:
    if not doc.assembly_managed:
        return
    items = (await session.execute(
        select(ShipmentDocumentItem).where(ShipmentDocumentItem.document_id == doc.id)
    )).scalars().all()
    if not items:
        raise ValueError("В черновике нет позиций")
    customer_items = (await session.execute(
        select(CustomerOrderItem.id, CustomerOrderItem.order_id)
        .where(CustomerOrderItem.id.in_({item.customer_order_item_id for item in items}))
    )).all()
    order_ids = sorted({order_id for _, order_id in customer_items})
    await session.execute(
        select(CustomerOrder.id).where(CustomerOrder.id.in_(order_ids))
        .order_by(CustomerOrder.id).with_for_update()
    )
    packages = (await session.execute(
        select(ShipmentPackage).where(ShipmentPackage.document_id == doc.id)
    )).scalars().all()
    if not packages or any(package.sealed_at is None for package in packages):
        raise ValueError("Распределите товар по коробкам и закройте каждую коробку")
    item_ids = [item.id for item in items]
    allocations = (await session.execute(
        select(ShipmentPackageItem.shipment_item_id,
               func.sum(ShipmentPackageItem.quantity))
        .where(ShipmentPackageItem.shipment_item_id.in_(item_ids))
        .group_by(ShipmentPackageItem.shipment_item_id)
    )).all()
    boxed = {item_id: int(qty) for item_id, qty in allocations}
    for item in items:
        await validate_assembly_quantity(session, item, int(item.quantity))
        if boxed.get(item.id, 0) != int(item.quantity):
            raise ValueError("Количество в коробках не совпадает с черновиком")


async def report_own_stock_shortage(
    session: AsyncSession,
    *,
    stock_item_id: int,
    found_quantity: int,
    pending_label_ids: list[int] | None = None,
    storage_location_id: int | None,
    comment: str | None,
    user_id: int,
) -> dict:
    """Недостача при сборке с нашего склада.

    На месте нашли меньше, чем по системе: найденное остаётся в заказе,
    недостающее уходит клиенту в отказ, а по месту создаётся (или
    дополняется) сеанс инвентаризации.
    """
    row = (await session.execute(
        select(StockOrderItem).where(StockOrderItem.id == stock_item_id)
        .with_for_update()
    )).scalar_one_or_none()
    if (row is None or row.supplier_receipt_item_id is not None
            or row.customer_order_item_id is None or row.autopart_id is None):
        raise ValueError("Позиция склада не найдена")
    customer_item = await session.get(CustomerOrderItem, row.customer_order_item_id)
    if (customer_item is None
            or customer_item.status != CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK):
        raise ValueError("Позиция не относится к нашему складу")
    order = await session.get(CustomerOrder, customer_item.order_id)
    if order is None or order.deleted_at is not None:
        raise ValueError("Заказ клиента неактивен")
    await session.execute(
        select(CustomerOrder.id).where(CustomerOrder.id == order.id).with_for_update()
    )

    pending = []
    if pending_label_ids:
        pending = (await session.scalars(
            select(CustomerOrderPickLabel).where(
                CustomerOrderPickLabel.stock_order_item_id == row.id,
                CustomerOrderPickLabel.id.in_(pending_label_ids),
                CustomerOrderPickLabel.cancelled_at.is_(None),
                CustomerOrderPickLabel.picked_at.is_(None),
                CustomerOrderPickLabel.storage_location_id == storage_location_id,
            ).order_by(CustomerOrderPickLabel.id).with_for_update()
        )).all()
        if len(pending) != len(set(pending_label_ids)):
            raise ValueError("Этикетки изменились. Обновите список сборки")
        for label in pending:
            reserve = await session.get(
                StockReserve, label.reserve_id, with_for_update={"of": StockReserve}
            )
            if (not reserve or reserve.status != ReserveStatus.ACTIVE
                    or reserve.stock_order_item_id != row.id or reserve.quantity != label.quantity):
                raise ValueError("Резерв на товар изменился")
            label.cancelled_at = reserve.released_at = now_moscow()
            reserve.status = ReserveStatus.RELEASED
        await session.flush()

    labeled_row = int((await session.execute(
        select(func.coalesce(func.sum(CustomerOrderPickLabel.quantity), 0)).where(
            CustomerOrderPickLabel.stock_order_item_id == row.id,
            CustomerOrderPickLabel.cancelled_at.is_(None),
        )
    )).scalar_one())
    remaining = (sum(label.quantity for label in pending) if pending_label_ids
                 else int(row.quantity or 0) - labeled_row)
    found = int(found_quantity)
    if found < 0 or found > remaining:
        raise ValueError(f"Найдено должно быть от 0 до {remaining}")
    shortage = remaining - found
    if shortage <= 0:
        raise ValueError("Недостачи нет: найдено всё количество")

    labeled_total = int((await session.execute(
        select(func.coalesce(func.sum(CustomerOrderPickLabel.quantity), 0))
        .join(StockOrderItem,
              StockOrderItem.id == CustomerOrderPickLabel.stock_order_item_id)
        .where(StockOrderItem.customer_order_item_id == customer_item.id,
               CustomerOrderPickLabel.cancelled_at.is_(None))
    )).scalar_one())
    committed = int((await session.execute(
        select(func.coalesce(func.sum(ShipmentDocumentItem.quantity), 0))
        .join(ShipmentDocument)
        .where(ShipmentDocumentItem.customer_order_item_id == customer_item.id,
               ShipmentDocumentItem.assembly_pick_label_id.is_(None),
               ShipmentDocument.status != ShipmentDocumentStatus.CANCELLED)
    )).scalar_one())
    if shortage > int(customer_item.ship_qty or 0) - labeled_total - committed:
        raise ValueError(
            "Часть этого количества уже в черновике реализации: "
            "сначала уберите её из документа"
        )

    location = None
    if storage_location_id is not None:
        location = await session.get(StorageLocation, storage_location_id)
    if location is None:
        location = (await session.execute(
            select(StorageLocation)
            .join(StockByLocation,
                  StockByLocation.storage_location_id == StorageLocation.id)
            .where(StockByLocation.autopart_id == row.autopart_id,
                   StockByLocation.quantity > 0)
            .order_by(StorageLocation.name, StorageLocation.id).limit(1)
        )).scalar_one_or_none()
    if location is None:
        raise ValueError("Не найдено место хранения для инвентаризации")

    # отказ: найденное остаётся, недостающее — отдельной строкой «отказ»
    row.quantity = int(row.quantity or 0) - shortage
    row.picked_quantity = min(int(row.picked_quantity or 0), int(row.quantity))
    customer_item.ship_qty = int(customer_item.ship_qty or 0) - shortage
    customer_item.requested_qty = max(0, int(customer_item.requested_qty or 0) - shortage)
    reason = f"Недостача при сборке: на месте {location.name} не нашли {shortage} шт."
    if comment:
        reason = f"{reason} {comment.strip()}"[:500]
    session.add(CustomerOrderItem(
        order_id=order.id, row_index=customer_item.row_index,
        oem=customer_item.oem, brand=customer_item.brand, name=customer_item.name,
        requested_qty=shortage, requested_price=customer_item.requested_price,
        ship_qty=0, reject_qty=shortage,
        status=CUSTOMER_ORDER_ITEM_STATUS.REJECTED,
        autopart_id=customer_item.autopart_id,
        actual_oem=customer_item.actual_oem, actual_brand=customer_item.actual_brand,
        actual_name=customer_item.actual_name, match_type=customer_item.match_type,
        reject_reason_code="OWN_STOCK_SHORTAGE", reject_reason_text=reason,
        source_payload={"shortage": {
            "stock_order_item_id": row.id, "location_id": location.id,
            "found": found, "shortage": shortage, "user_id": user_id,
            "at": now_moscow().isoformat(),
        }},
    ))

    system_qty = int((await session.execute(
        select(func.coalesce(func.sum(StockByLocation.quantity), 0)).where(
            StockByLocation.autopart_id == row.autopart_id,
            StockByLocation.storage_location_id == location.id,
        )
    )).scalar_one())
    inventory = (await session.execute(
        select(InventorySession).where(
            InventorySession.status == InventoryStatus.ACTIVE,
            InventorySession.scope_type == InventoryScopeType.LOCATION,
            InventorySession.scope_value == location.name,
        ).order_by(InventorySession.id.desc()).limit(1)
    )).scalars().first()
    if inventory is None:
        inventory = InventorySession(
            name=f"Недостача при сборке · {location.name}",
            scope_type=InventoryScopeType.LOCATION, scope_value=location.name,
            notes="",
        )
        session.add(inventory)
        await session.flush()
        for sbl in (await session.execute(
            select(StockByLocation).where(
                StockByLocation.storage_location_id == location.id,
                StockByLocation.quantity != 0,
            )
        )).scalars().all():
            session.add(InventoryItem(
                session_id=inventory.id, autopart_id=sbl.autopart_id,
                storage_location_id=location.id, expected_qty=sbl.quantity,
            ))
    elif not (await session.execute(
        select(InventoryItem.id).where(
            InventoryItem.session_id == inventory.id,
            InventoryItem.autopart_id == row.autopart_id,
            InventoryItem.storage_location_id == location.id,
        ).limit(1)
    )).scalar_one_or_none():
        session.add(InventoryItem(
            session_id=inventory.id, autopart_id=row.autopart_id,
            storage_location_id=location.id, expected_qty=system_qty,
        ))
    # Keep the units physically found reserved while replacing invalid barcodes.
    if pending and found:
        replacement = StockReserve(
            autopart_id=row.autopart_id, storage_location_id=location.id,
            quantity=found, status=ReserveStatus.ACTIVE,
            customer_order_item_id=customer_item.id, stock_order_item_id=row.id,
            notes="Остаток после недостачи при сборке",
        )
        session.add(replacement)
        await session.flush()
        new_label = CustomerOrderPickLabel(
            stock_order_item_id=row.id, storage_location_id=location.id,
            reserve_id=replacement.id, quantity=found, barcode=uuid4().hex, print_count=0,
        )
        session.add(new_label)
        await session.flush()
        new_label.barcode = f"DZ-OWN-{new_label.id:010d}"
    note = (f"Заказ {order.order_number or order.id}: {customer_item.brand} "
            f"{customer_item.oem} — по системе {system_qty}, не хватило {shortage} шт.")
    inventory.notes = f"{inventory.notes}\n{note}".strip() if inventory.notes else note
    await session.flush()
    return {
        "order_id": order.id, "order_number": order.order_number or str(order.id),
        "brand": customer_item.brand, "oem": customer_item.oem,
        "location": location.name, "system_quantity": system_qty,
        "found": found, "rejected_quantity": shortage,
        "inventory_session_id": inventory.id,
        "response_already_sent": order.status == CUSTOMER_ORDER_STATUS.SENT,
    }


async def accept_receipts_for_printed_labels(
    session: AsyncSession,
    *,
    labels,
    user_id: int,
) -> int:
    """Печать клиентской этикетки поставщика = приёмка этого количества.

    Принятое количество только растёт: если приёмка уже отмечена вручную на
    большее число, оно не уменьшается. Возвращает число обновлённых позиций.
    """
    targets: dict[int, int] = {}
    for label in labels:
        if int(label.print_count or 0) <= 0:
            continue
        rows = (await session.execute(
            select(StockOrderItem).where(
                StockOrderItem.supplier_receipt_item_id
                == label.supplier_receipt_item_id
            )
        )).scalars().all()
        for stock_row in rows:
            target = min(int(stock_row.quantity or 0), int(label.quantity or 0))
            if target > int(stock_row.picked_quantity or 0):
                targets[stock_row.id] = max(targets.get(stock_row.id, 0), target)
    if not targets:
        return 0
    await update_cross_picks_bulk(session, targets, user_id=user_id)
    return len(targets)


async def confirm_own_pick(session: AsyncSession, label_ids: list[int], user_id: int):
    ids = sorted(set(label_ids))
    if not ids or len(ids) > 1000:
        raise ValueError("Выберите от 1 до 1000 этикеток")
    stock_ids = select(CustomerOrderPickLabel.stock_order_item_id).where(
        CustomerOrderPickLabel.id.in_(ids)
    )
    rows = (await session.scalars(
        select(StockOrderItem).where(StockOrderItem.id.in_(stock_ids))
        .order_by(StockOrderItem.id).with_for_update().execution_options(populate_existing=True)
    )).all()
    stock = {row.id: row for row in rows}
    items = (await session.execute(
        select(CustomerOrderItem, CustomerOrder)
        .join(CustomerOrder, CustomerOrder.id == CustomerOrderItem.order_id)
        .where(CustomerOrderItem.id.in_([row.customer_order_item_id for row in rows]))
        .order_by(CustomerOrder.id).with_for_update(of=CustomerOrder)
    )).all()
    orders = {item.id: order.id for item, order in items
              if order.deleted_at is None and item.status == CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK}
    labels = (await session.scalars(
        select(CustomerOrderPickLabel).where(CustomerOrderPickLabel.id.in_(ids))
        .order_by(CustomerOrderPickLabel.id).with_for_update()
    )).all()
    if len(labels) != len(ids):
        raise ValueError("Список этикеток изменился. Обновите страницу")
    reserves = {reserve.id: reserve for reserve in (await session.scalars(
        select(StockReserve)
        .where(StockReserve.id.in_([label.reserve_id for label in labels if not label.picked_at]))
        .order_by(StockReserve.id).with_for_update(of=StockReserve)
        .execution_options(populate_existing=True)
    )).all()}
    changed = set()
    total = 0
    stamp = now_moscow()
    for label in labels:
        row = stock.get(label.stock_order_item_id)
        if (label.cancelled_at or not row or row.customer_order_item_id not in orders
                or row.supplier_receipt_item_id is not None):
            raise ValueError("Заказ или этикетка больше не активны")
        if label.picked_at:
            continue
        if not label.print_count:
            raise ValueError("Сначала напечатайте новую этикетку после недостачи")
        reserve = reserves.get(label.reserve_id)
        if (not reserve or reserve.status != ReserveStatus.ACTIVE
                or reserve.stock_order_item_id != row.id or reserve.autopart_id != row.autopart_id
                or reserve.storage_location_id != label.storage_location_id
                or reserve.quantity != label.quantity):
            raise ValueError("Проверьте резерв по этикетке " + label.barcode)
        if row.picked_quantity + label.quantity > row.quantity:
            raise ValueError("Количество сборки превышает заказ")
        label.picked_at = row.picked_at = stamp
        label.picked_by_user_id = row.picked_by_user_id = user_id
        row.picked_quantity += label.quantity
        total += label.quantity
        changed.add(orders[row.customer_order_item_id])
    await session.flush()
    if changed:
        await refresh_pick_status(session, {row.stock_order_id for row in rows})
    return total, sorted(changed)


async def refresh_pick_status(session: AsyncSession, order_ids):
    await session.flush()
    orders = (await session.scalars(
        select(StockOrder).where(StockOrder.id.in_(order_ids))
        .order_by(StockOrder.id).with_for_update().execution_options(populate_existing=True)
    )).all()
    incomplete = set((await session.scalars(
        select(StockOrderItem.stock_order_id).where(
            StockOrderItem.stock_order_id.in_(order_ids),
            StockOrderItem.picked_quantity < StockOrderItem.quantity,
        )
    )).all())
    for order in orders:
        if order.status in (STOCK_ORDER_STATUS.NEW, STOCK_ORDER_STATUS.COMPLETED):
            order.status = (STOCK_ORDER_STATUS.NEW if order.id in incomplete
                            else STOCK_ORDER_STATUS.COMPLETED)

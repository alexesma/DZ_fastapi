"""Сводный отбор по отправлениям Ozon.

Склад берёт одинаковые детали одним заходом, а потом сканирует каждую: система
сама находит самое срочное отправление, отмечает отбор и, когда оно собрано
целиком, создаёт реализацию с закрытой коробкой.
"""

from sqlalchemy import select

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.autopart import AutoPart, StorageLocation
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.inventory import (
    CustomerOrderPickLabel,
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentPackage,
    ShipmentPackageItem,
    StockByLocation,
)
from dz_fastapi.models.ozon import OzonFulfillment, OzonRecord
from dz_fastapi.models.partner import CustomerOrder, CustomerOrderItem, StockOrderItem
from dz_fastapi.services.customer_assembly import confirm_own_pick, print_own_labels
from dz_fastapi.services.ozon_fulfillment import (
    AWAITING_STATUSES,
    get_fulfillment,
    get_record,
    make_draft,
    packing_snapshot,
)
from dz_fastapi.services.ozon_seller import Dataset
from dz_fastapi.services.scan_codes import find_autoparts


def _open_lines(account: str):
    """Складские строки отправлений, по которым ещё нет реализации."""
    return (
        select(StockOrderItem, OzonRecord)
        .join(CustomerOrderItem, CustomerOrderItem.id == StockOrderItem.customer_order_item_id)
        .join(CustomerOrder, CustomerOrder.id == CustomerOrderItem.order_id)
        .join(OzonFulfillment, OzonFulfillment.order_id == CustomerOrder.id)
        .join(OzonRecord, OzonRecord.id == OzonFulfillment.record_id)
        .where(
            OzonRecord.account_id == account,
            OzonRecord.status.in_(AWAITING_STATUSES),
            OzonFulfillment.assembly_state == "new",
            OzonFulfillment.shipment_id.is_(None),
            CustomerOrder.deleted_at.is_(None),
            StockOrderItem.supplier_receipt_item_id.is_(None),
        )
        .order_by(OzonRecord.payload["shipment_date"].as_string(), OzonRecord.id,
                  StockOrderItem.id)
    )


def pick_place(cells: list[tuple[str, int]], needed: int) -> str:
    """Одна ячейка, где хватает; если нигде не хватает — все с остатками."""
    enough = [name for name, quantity in cells if quantity >= needed]
    if enough:
        return enough[0]
    return ", ".join(f"{name} ({quantity})" for name, quantity in cells)


def sheet_rows(lines, parts: dict, cells: dict) -> tuple[list[dict], list[dict]]:
    """Строки листа сборки (по местам и артикулам) и этикетки на товары Ozon."""
    rows, labels = {}, {}
    for item, record, offer_id, warehouse_id in lines:
        left = item.quantity - int(item.picked_quantity or 0)
        if left <= 0:
            continue
        product = next((
            value for value in record.payload.get("products") or []
            if str(value.get("offer_id"))[:128] == offer_id
        ), {})
        part = parts[item.autopart_id]
        key = (record.external_id, offer_id, item.autopart_id)
        row = rows.setdefault(key, {
            "posting_number": record.external_id,
            "assembled": record.status == "awaiting_deliver",
            "image": next(iter(product.get("images") or []), None),
            "name": product.get("name") or part.name,
            "offer_id": offer_id,
            "article": f"{part.brand} {part.oem_number}",
            "quantity": 0,
            "warehouse_id": warehouse_id,
            "autopart_id": part.id,
        })
        row["quantity"] += left
        labels.setdefault((record.external_id, offer_id), {
            "posting_number": record.external_id,
            "offer_id": offer_id,
            "name": row["name"],
            "quantity": product.get("quantity") or left,
        })
    for row in rows.values():
        row["place"] = pick_place(
            cells.get((row.pop("warehouse_id"), row.pop("autopart_id")), []), row["quantity"],
        )
    ordered = sorted(rows.values(), key=lambda row: (
        row["place"] or "яяя", row["article"], row["posting_number"],
    ))
    order = {row["posting_number"]: index for index, row in reversed(list(enumerate(ordered)))}
    return ordered, sorted(labels.values(), key=lambda value: order[value["posting_number"]])


async def batch_list(session, account: str) -> dict:
    found = (await session.execute(
        _open_lines(account).add_columns(
            CustomerOrderItem.external_offer_id, OzonFulfillment.warehouse_id,
        )
    )).all()
    lines = [(row[0], row[1]) for row in found]
    ids = {item.autopart_id for item, _ in lines}
    parts = {
        row.id: row
        for row in (await session.execute(
            select(AutoPart.id, AutoPart.oem_number, AutoPart.name, Brand.name.label("brand"))
            .join(Brand, Brand.id == AutoPart.brand_id)
            .where(AutoPart.id.in_(ids))
        )).all()
    }
    places, cells = {}, {}
    for autopart_id, name, quantity, warehouse_id in (await session.execute(
        select(StockByLocation.autopart_id, StorageLocation.name, StockByLocation.quantity,
               StorageLocation.warehouse_id)
        .join(StorageLocation, StorageLocation.id == StockByLocation.storage_location_id)
        .where(StockByLocation.autopart_id.in_(ids), StockByLocation.quantity > 0)
        .order_by(StorageLocation.name)
    )).all():
        places.setdefault(autopart_id, []).append(f"{name} ({quantity})")
        cells.setdefault((warehouse_id, autopart_id), []).append((name, quantity))
    groups = {}
    for item, record in lines:
        part = parts[item.autopart_id]
        group = groups.setdefault(item.autopart_id, {
            "autopart_id": part.id, "oem_number": part.oem_number, "brand": part.brand,
            "name": part.name, "places": ", ".join(places.get(part.id, [])),
            "total": 0, "picked": 0, "postings": [],
        })
        picked = int(item.picked_quantity or 0)
        group["total"] += item.quantity
        group["picked"] += picked
        group["postings"].append({
            "number": record.external_id, "quantity": item.quantity, "picked": picked,
        })
    without_order = (await session.scalars(
        select(OzonRecord.external_id)
        .outerjoin(OzonFulfillment, OzonFulfillment.record_id == OzonRecord.id)
        .where(
            OzonRecord.account_id == account,
            OzonRecord.dataset == Dataset.FBS,
            OzonRecord.status.in_(AWAITING_STATUSES),
            OzonFulfillment.id.is_(None),
        )
    )).all()
    sheet, labels = sheet_rows(found, parts, cells)
    return {
        "sheet": sheet,
        "labels": labels,
        # по ячейкам, чтобы пройти склад один раз
        "items": sorted(groups.values(), key=lambda row: (row["places"] or "яяя", row["name"])),
        "without_order": list(without_order),
    }


async def batch_scan(
    session, account: str, user_id: int, *, code: str = None, autopart_id: int = None,
) -> dict:
    """Один скан (или «Собрано») — одна штука в самое срочное отправление."""
    ids = [autopart_id] if autopart_id else [
        part.id for part in await find_autoparts(session, code)
    ]
    if not ids:
        raise ValueError("Код не распознан. Введите артикул вручную")
    wanted = _open_lines(account).where(
        StockOrderItem.autopart_id.in_(ids),
        StockOrderItem.picked_quantity < StockOrderItem.quantity,
    )
    found = (await session.execute(wanted.limit(1))).first()
    if found is None:
        raise ValueError("Эта деталь не нужна ни в одном открытом отправлении Ozon")
    number = found[1].external_id
    record = await get_record(session, account, Dataset.FBS, number, locked=True)
    link = await get_fulfillment(session, record)
    row = (await session.execute(
        wanted.where(OzonRecord.id == record.id).limit(1)
        .with_for_update(of=StockOrderItem)
    )).first()
    if row is None:
        raise ValueError("Отправление только что изменилось. Отсканируйте ещё раз")
    item = row[0]
    label_id = await session.scalar(
        select(CustomerOrderPickLabel.id).where(
            CustomerOrderPickLabel.stock_order_item_id == item.id,
            CustomerOrderPickLabel.picked_at.is_(None),
            CustomerOrderPickLabel.cancelled_at.is_(None),
            CustomerOrderPickLabel.quantity == 1,
        ).order_by(CustomerOrderPickLabel.id).limit(1)
    )
    if label_id is None:
        printed = await print_own_labels(session, [item.id], user_id, per_unit=True)
        if not printed:
            raise ValueError(
                "Нет свободного остатка на складе Ozon или напечатаны этикетки партией: "
                "отметьте отбор в «Наш склад»"
            )
        label_id = printed[0]["id"]
    await confirm_own_pick(session, [label_id], user_id)
    left = await session.scalar(
        select(StockOrderItem.id)
        .join(CustomerOrderItem, CustomerOrderItem.id == StockOrderItem.customer_order_item_id)
        .where(
            CustomerOrderItem.order_id == link.order_id,
            StockOrderItem.picked_quantity < StockOrderItem.quantity,
        ).limit(1)
    )
    result = {"posting_number": number, "complete": left is None, "packed": False,
              "warning": None}
    if left is None:
        try:
            # Отбор остаётся, даже если реализацию собрать не удалось.
            async with session.begin_nested():
                await _pack(session, record, link)
            result["packed"] = True
        except ValueError as error:
            result["warning"] = str(error)
    return result


async def _pack(session, record, link) -> None:
    """Реализация с одной закрытой коробкой на всё отправление."""
    shipment_id = await make_draft(session, record, link)
    box = ShipmentPackage(document_id=shipment_id, number=1, sealed_at=now_moscow())
    session.add(box)
    await session.flush()
    for line in (await session.scalars(
        select(ShipmentDocumentItem).where(ShipmentDocumentItem.document_id == shipment_id)
    )).all():
        session.add(ShipmentPackageItem(
            package_id=box.id, shipment_item_id=line.id, quantity=int(line.quantity),
        ))
    await session.flush()
    await packing_snapshot(session, await session.get(ShipmentDocument, shipment_id), link)

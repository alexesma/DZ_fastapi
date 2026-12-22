"""Сводный отбор по отправлениям Ozon.

Склад берёт одинаковые детали одним заходом, а потом сканирует каждую: система
сама находит самое срочное отправление, отмечает отбор и, когда оно собрано
целиком, создаёт реализацию с закрытой коробкой.
"""

from datetime import datetime, timezone

from fastapi import HTTPException
from sqlalchemy import delete, exists, func, select, update

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.autopart import AutoPart, StorageLocation
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.inventory import (
    CustomerOrderPickLabel,
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
    ShipmentPackage,
    ShipmentPackageItem,
    StockByLocation,
)
from dz_fastapi.models.ozon import OzonFulfillment, OzonRecord
from dz_fastapi.models.partner import CustomerOrder, CustomerOrderItem, StockOrder, StockOrderItem
from dz_fastapi.services.customer_assembly import confirm_own_pick, print_own_labels
from dz_fastapi.services.ozon_auto_stock import stock_donor
from dz_fastapi.services.ozon_fulfillment import (
    AWAITING_STATUSES,
    cancel_fulfillment,
    get_fulfillment,
    get_record,
    make_draft,
    packing_snapshot,
)
from dz_fastapi.services.ozon_operations import assemble_fbs
from dz_fastapi.services.ozon_seller import Dataset, OzonError
from dz_fastapi.services.ozon_sync import open_seller
from dz_fastapi.services.scan_codes import find_autoparts

BATCH_REASON = "Сборка Ozon"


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
    """Строки листа сборки (по местам и артикулам) и этикетки на товары Ozon.

    lines: (отправление, артикул Ozon, id собираемой детали, штук, ключ мест).
    """
    rows, labels = {}, {}
    for record, offer_id, autopart_id, left, cell_key in lines:
        if left <= 0:
            continue
        product = next((
            value for value in record.payload.get("products") or []
            if str(value.get("offer_id"))[:128] == offer_id
        ), {})
        part = parts[autopart_id]
        row = rows.setdefault((record.external_id, offer_id, autopart_id, cell_key), {
            "posting_number": record.external_id,
            "assembled": record.status == "awaiting_deliver",
            "image": next(iter(product.get("images") or []), None),
            "name": product.get("name") or part.name,
            "offer_id": offer_id,
            "article": f"{part.brand} {part.oem_number}",
            "quantity": 0,
            "cell": (cell_key, autopart_id),
        })
        row["quantity"] += left
        labels.setdefault((record.external_id, offer_id), {
            "posting_number": record.external_id,
            "offer_id": offer_id,
            "brand": part.brand,
            "oem_number": part.oem_number,
            "name": row["name"],
            "quantity": product.get("quantity") or left,
        })
    for row in rows.values():
        row["place"] = pick_place(cells.get(row.pop("cell"), []), row["quantity"])
    ordered = sorted(rows.values(), key=lambda row: (
        row["place"] or "яяя", row["article"], row["posting_number"],
    ))
    order = {row["posting_number"]: index for index, row in reversed(list(enumerate(ordered)))}
    return ordered, sorted(labels.values(), key=lambda value: order[value["posting_number"]])


async def add_images(account: str, sheet: list[dict]) -> None:
    """Дозапросить фото: обновление статуса отправления их не сохраняет."""
    missing = sorted({row["offer_id"] for row in sheet if not row["image"]})
    if not missing:
        return
    products = [{"offer_id": offer_id} for offer_id in missing]
    try:
        async with open_seller(account) as client:
            await client.attach_images([{"products": products}])
    except (OzonError, TimeoutError):
        return
    images = {row["offer_id"]: row["images"][0] for row in products if row.get("images")}
    for row in sheet:
        row["image"] = row["image"] or images.get(row["offer_id"])


async def _parts(session, ids) -> dict:
    return {
        row.id: row
        for row in (await session.execute(
            select(AutoPart.id, AutoPart.oem_number, AutoPart.name, Brand.name.label("brand"))
            .join(Brand, Brand.id == AutoPart.brand_id)
            .where(AutoPart.id.in_(ids))
        )).all()
    }


async def repick_missing(session, account: str) -> None:
    """Сменить деталь в ещё не собранных строках, если её нет на складе.

    Деталь выбирается при загрузке отправления. С тех пор мог прийти товар
    или появиться кросс: берём тот, что лежит на полке.
    """
    rows = (await session.execute(
        _open_lines(account)
        .add_columns(OzonFulfillment.warehouse_id)
        .where(
            StockOrderItem.picked_quantity == 0,
            ~exists().where(
                CustomerOrderPickLabel.stock_order_item_id == StockOrderItem.id,
                CustomerOrderPickLabel.cancelled_at.is_(None),
            ),
        )
        .with_for_update(of=StockOrderItem)
    )).all()
    changed = False
    for item, _, warehouse_id in rows:
        on_shelf = await session.scalar(
            select(func.sum(StockByLocation.quantity))
            .join(StorageLocation, StorageLocation.id == StockByLocation.storage_location_id)
            .where(StockByLocation.autopart_id == item.autopart_id,
                   StorageLocation.warehouse_id == warehouse_id)
        )
        if on_shelf and on_shelf > 0:
            continue
        donor_id, free = await stock_donor(session, item.autopart_id, warehouse_id)
        if donor_id == item.autopart_id or not free or free < item.quantity:
            continue
        part = (await _parts(session, [donor_id]))[donor_id]
        customer_item = await session.get(CustomerOrderItem, item.customer_order_item_id)
        item.autopart_id = customer_item.autopart_id = donor_id
        customer_item.actual_oem = part.oem_number
        customer_item.actual_brand = part.brand
        customer_item.actual_name = part.name
        await session.flush()
        changed = True
    if changed:
        await session.commit()


async def batch_list(session, account: str) -> dict:
    await repick_missing(session, account)
    found = (await session.execute(
        _open_lines(account).add_columns(
            CustomerOrderItem.external_offer_id, OzonFulfillment.warehouse_id,
        )
    )).all()
    lines = [(row[0], row[1]) for row in found]
    ids = {item.autopart_id for item, _ in lines}
    parts = await _parts(session, ids)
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
    sheet, labels = sheet_rows([
        (record, offer_id, item.autopart_id,
         item.quantity - int(item.picked_quantity or 0), warehouse_id)
        for item, record, offer_id, warehouse_id in found
    ], parts, cells)
    await add_images(account, sheet)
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


async def _pick_posting(session, order_id: int, user_id: int) -> None:
    """Отметить отбор всех деталей отправления."""
    items = (await session.scalars(
        select(StockOrderItem)
        .join(CustomerOrderItem, CustomerOrderItem.id == StockOrderItem.customer_order_item_id)
        .where(CustomerOrderItem.order_id == order_id,
               StockOrderItem.picked_quantity < StockOrderItem.quantity)
        .order_by(StockOrderItem.id)
    )).all()
    for item in items:
        pending = select(CustomerOrderPickLabel.id).where(
            CustomerOrderPickLabel.stock_order_item_id == item.id,
            CustomerOrderPickLabel.picked_at.is_(None),
            CustomerOrderPickLabel.cancelled_at.is_(None),
            CustomerOrderPickLabel.print_count > 0,
        )
        labels = list((await session.scalars(pending)).all())
        if not labels:
            await print_own_labels(session, [item.id], user_id, per_unit=True)
            labels = list((await session.scalars(pending)).all())
        if labels:
            await confirm_own_pick(session, labels, user_id)
        await session.refresh(item)
        if item.picked_quantity < item.quantity:
            raise ValueError("Не хватает свободного остатка на складе Ozon")


async def _has_marked_goods(session, order_id: int) -> bool:
    parts = (await session.scalars(
        select(AutoPart)
        .join(StockOrderItem, StockOrderItem.autopart_id == AutoPart.id)
        .join(CustomerOrderItem, CustomerOrderItem.id == StockOrderItem.customer_order_item_id)
        .where(CustomerOrderItem.order_id == order_id)
    )).all()
    return any(part.honest_sign_category or part.honest_sign_categories for part in parts)


async def _join_batch(session, link, batch_id: int) -> None:
    """Перенести реализацию отправления в общую реализацию запуска."""
    own_id = link.shipment_id
    number = await session.scalar(
        select(func.coalesce(func.max(ShipmentPackage.number), 0))
        .where(ShipmentPackage.document_id == batch_id)
    )
    for box_id in (await session.scalars(
        select(ShipmentPackage.id).where(ShipmentPackage.document_id == own_id)
    )).all():
        number += 1
        await session.execute(
            update(ShipmentPackage).where(ShipmentPackage.id == box_id)
            .values(document_id=batch_id, number=number)
        )
    await session.execute(
        update(ShipmentDocumentItem).where(ShipmentDocumentItem.document_id == own_id)
        .values(document_id=batch_id)
    )
    await session.execute(
        # Связь складского заказа с реализацией уникальна: остальные заказы
        # находятся по строкам общей реализации.
        update(StockOrder).where(StockOrder.shipment_document_id == own_id)
        .values(shipment_document_id=None)
    )
    link.shipment_id = batch_id
    await session.flush()
    await session.execute(delete(ShipmentDocument).where(ShipmentDocument.id == own_id))


async def print_run(session, account: str, user_id: int, *, assemble: bool) -> dict:
    """Собрать все новые отправления в одну непроведённую реализацию.

    Отправления, которые собрать нельзя, не мешают остальным. После сохранения
    каждое подтверждается в Ozon, чтобы появились этикетки.
    """
    await repick_missing(session, account)
    numbers = list(dict.fromkeys(
        record.external_id for _, record in (await session.execute(_open_lines(account))).all()
    ))
    if not numbers:
        raise ValueError("Новых отправлений нет")
    batch, ready, problems = None, [], []
    for number in numbers:
        try:
            async with session.begin_nested():
                record = await get_record(session, account, Dataset.FBS, number, locked=True)
                link = await get_fulfillment(session, record)
                if link.assembly_state != "new" or link.shipment_id:
                    continue
                if await _has_marked_goods(session, link.order_id):
                    raise ValueError("Маркированный товар: соберите сканером по отдельности")
                await _pick_posting(session, link.order_id, user_id)
                await _pack(session, record, link)
                if batch is None:
                    batch = await session.get(ShipmentDocument, link.shipment_id)
                    batch.customer_order_id = None
                    batch.reason = BATCH_REASON
                    batch.notes = "Отправления Ozon, собранные одним запуском"
                else:
                    await _join_batch(session, link, batch.id)
            ready.append((number, record.status))
        except ValueError as error:
            problems.append({"posting_number": number, "reason": str(error)})
    document_id = batch.id if ready else None
    await session.commit()
    for number, status in ready:
        if not assemble or status != "awaiting_packaging":
            continue
        try:
            await assemble_fbs(session, account, number)
        except (ValueError, OzonError, HTTPException) as error:
            await session.rollback()
            problems.append({
                "posting_number": number,
                "reason": f"В реализации, но Ozon не принял сборку: {error}",
            })
    return {"document_id": document_id, "count": len(ready), "problems": problems}


async def list_runs(session) -> list[dict]:
    rows = (await session.scalars(
        select(ShipmentDocument)
        .where(ShipmentDocument.reason == BATCH_REASON,
               ShipmentDocument.status != ShipmentDocumentStatus.CANCELLED)
        .order_by(ShipmentDocument.id.desc()).limit(10)
    )).all()
    return [{
        "document_id": row.id, "doc_number": row.doc_number,
        "created_at": row.created_at, "status": row.status,
    } for row in rows]


async def run_sheet(session, account: str, document_id: int) -> dict:
    found = (await session.execute(
        select(ShipmentDocumentItem, CustomerOrderItem.external_offer_id, OzonRecord,
               StorageLocation.name)
        .join(ShipmentDocument, ShipmentDocument.id == ShipmentDocumentItem.document_id)
        .join(CustomerOrderItem,
              CustomerOrderItem.id == ShipmentDocumentItem.customer_order_item_id)
        .join(OzonFulfillment, OzonFulfillment.order_id == CustomerOrderItem.order_id)
        .join(OzonRecord, OzonRecord.id == OzonFulfillment.record_id)
        .outerjoin(StorageLocation,
                   StorageLocation.id == ShipmentDocumentItem.storage_location_id)
        .where(ShipmentDocument.id == document_id,
               ShipmentDocument.reason == BATCH_REASON,
               OzonRecord.account_id == account)
        .order_by(ShipmentDocumentItem.id)
    )).all()
    cells = {
        (item.storage_location_id, item.autopart_id): [(place, 10 ** 9)]
        for item, _, _, place in found if place
    }
    sheet, labels = sheet_rows(
        [(record, offer_id, item.autopart_id, int(item.quantity), item.storage_location_id)
         for item, offer_id, record, _ in found],
        await _parts(session, {row[0].autopart_id for row in found}), cells,
    )
    await add_images(account, sheet)
    return {"document_id": document_id, "sheet": sheet, "labels": labels}


async def report_not_found(
    session, account: str, number: str, reason_id: int, message: str,
) -> None:
    """Деталь не нашли: отменить отправление в Ozon и убрать его из реализации."""
    record = await get_record(session, account, Dataset.FBS, number, locked=True)
    link = await get_fulfillment(session, record)
    if link.assembly_state in {"handoff", "cancelled"}:
        raise ValueError("Отправление уже передано или отменено")
    if record.status not in AWAITING_STATUSES:
        raise ValueError("В этом статусе отправление нельзя отменить")
    async with open_seller(account) as client:
        await client.cancel_posting(number, reason_id, message)
    await cancel_fulfillment(session, link)
    link.package_snapshot = {"not_found": datetime.now(timezone.utc).isoformat()}
    record.status = "cancelled"
    record.payload = {**record.payload, "status": "cancelled"}
    await session.commit()

"""Сборка заказов Яндекс Маркета — так же, как отправлений Ozon.

Сводный отбор, сканер, «напечатать новые» с одной общей реализацией и отмена
ненайденного. Реализация проводится, когда Маркет принял все её заказы.
"""

import logging

from sqlalchemy import delete, exists, func, select, update

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.autopart import StorageLocation
from dz_fastapi.models.inventory import (
    CustomerOrderPickLabel,
    ReserveStatus,
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
    ShipmentPackage,
    ShipmentPackageItem,
    StockByLocation,
    StockReserve,
)
from dz_fastapi.models.partner import (
    STOCK_ORDER_STATUS,
    CustomerOrder,
    CustomerOrderItem,
    StockOrder,
    StockOrderItem,
)
from dz_fastapi.models.yandex import YandexOffer, YandexOrder, YandexSettings
from dz_fastapi.services import yandex_market
from dz_fastapi.services.customer_assembly import (
    confirm_own_pick,
    create_realization_draft,
    print_own_labels,
)
from dz_fastapi.services.ozon_auto_stock import stock_donor
from dz_fastapi.services.ozon_batch import _has_marked_goods, _parts, _pick_posting, pick_place
from dz_fastapi.services.ozon_price_receipt import cover_from_pricelist, use_part
from dz_fastapi.services.scan_codes import find_autoparts

logger = logging.getLogger("dz_fastapi")

BATCH_REASON = "Сборка Яндекс"
OUR_STOCK_MODELS = ("FBS", "EXPRESS", "DBS")
HANDED_OVER = ("DELIVERY", "PICKUP", "DELIVERED")
# Заказ не берём в сборку, пока его позиции уже стоят в реализации.
_in_shipment = exists().where(
    ShipmentDocumentItem.customer_order_item_id == CustomerOrderItem.id,
    ShipmentDocument.id == ShipmentDocumentItem.document_id,
    ShipmentDocument.status != ShipmentDocumentStatus.CANCELLED,
)


def _open_lines():
    """Складские строки заказов, по которым ещё нет реализации."""
    return (
        select(StockOrderItem, YandexOrder)
        .join(CustomerOrderItem, CustomerOrderItem.id == StockOrderItem.customer_order_item_id)
        .join(CustomerOrder, CustomerOrder.id == CustomerOrderItem.order_id)
        .join(YandexOrder, YandexOrder.customer_order_id == CustomerOrder.id)
        .where(
            YandexOrder.status == "PROCESSING",
            CustomerOrder.deleted_at.is_(None),
            StockOrderItem.supplier_receipt_item_id.is_(None),
            ~_in_shipment,
        )
        .order_by(
            YandexOrder.payload["delivery"]["shipment"]["shipmentDate"].as_string(),
            YandexOrder.order_id, StockOrderItem.id,
        )
    )


async def _warehouse_id(session) -> int | None:
    return await session.scalar(select(YandexSettings.warehouse_id).limit(1))


async def repick_missing(session) -> None:
    """Сменить деталь в ещё не собранных строках, если её нет на складе."""
    warehouse_id = await _warehouse_id(session)
    if not warehouse_id:
        return
    rows = (await session.execute(
        _open_lines().where(
            StockOrderItem.picked_quantity == 0,
            ~exists().where(
                CustomerOrderPickLabel.stock_order_item_id == StockOrderItem.id,
                CustomerOrderPickLabel.cancelled_at.is_(None),
            ),
        ).with_for_update(of=StockOrderItem)
    )).all()
    changed = False
    for item, _ in rows:
        on_shelf = await session.scalar(
            select(func.sum(StockByLocation.quantity))
            .join(StorageLocation, StorageLocation.id == StockByLocation.storage_location_id)
            .where(StockByLocation.autopart_id == item.autopart_id,
                   StorageLocation.warehouse_id == warehouse_id)
        )
        if not on_shelf or on_shelf < 0:
            donor_id, free = await stock_donor(session, item.autopart_id, warehouse_id)
            if donor_id != item.autopart_id and free and free >= item.quantity:
                await use_part(session, item, donor_id)
                changed = True
        if await cover_from_pricelist(session, item, warehouse_id):
            changed = True
    if changed:
        await session.commit()


def sheet_rows(lines, parts: dict, cells: dict, images: dict) -> tuple[list, list]:
    """lines: (заказ, артикул Маркета, id детали, штук, ключ мест)."""
    rows, labels = {}, {}
    for order, offer_id, autopart_id, left, cell_key in lines:
        if left <= 0:
            continue
        product = next((
            value for value in order.payload.get("items") or []
            if str(value.get("offerId"))[:128] == offer_id
        ), {})
        part = parts[autopart_id]
        number = str(order.order_id)
        row = rows.setdefault((number, offer_id, autopart_id, cell_key), {
            "posting_number": number,
            "assembled": order.substatus == "READY_TO_SHIP",
            "image": images.get(offer_id),
            "name": product.get("offerName") or part.name,
            "offer_id": offer_id,
            "article": f"{part.brand} {part.oem_number}",
            "quantity": 0,
            "cell": (cell_key, autopart_id),
        })
        row["quantity"] += left
        labels.setdefault((number, offer_id), {
            "posting_number": number,
            "offer_id": offer_id,
            "brand": part.brand,
            "oem_number": part.oem_number,
            "name": row["name"],
            "quantity": product.get("count") or left,
        })
    for row in rows.values():
        row["place"] = pick_place(cells.get(row.pop("cell"), []), row["quantity"])
    ordered = sorted(rows.values(), key=lambda row: (
        row["place"] or "яяя", row["article"], row["posting_number"],
    ))
    order_of = {row["posting_number"]: index for index, row in reversed(list(enumerate(ordered)))}
    return ordered, sorted(labels.values(), key=lambda value: order_of[value["posting_number"]])


async def _images(session) -> dict:
    return dict((await session.execute(
        select(YandexOffer.offer_id, YandexOffer.image).where(YandexOffer.image.is_not(None))
    )).all())


async def batch_list(session) -> dict:
    await repick_missing(session)
    found = (await session.execute(
        _open_lines().add_columns(CustomerOrderItem.external_offer_id)
    )).all()
    ids = {item.autopart_id for item, _, _ in found}
    parts = await _parts(session, ids)
    warehouse_id = await _warehouse_id(session)
    places, cells = {}, {}
    for autopart_id, name, quantity in (await session.execute(
        select(StockByLocation.autopart_id, StorageLocation.name, StockByLocation.quantity)
        .join(StorageLocation, StorageLocation.id == StockByLocation.storage_location_id)
        .where(StockByLocation.autopart_id.in_(ids), StockByLocation.quantity > 0,
               StorageLocation.warehouse_id == warehouse_id)
        .order_by(StorageLocation.name)
    )).all():
        places.setdefault(autopart_id, []).append(f"{name} ({quantity})")
        cells.setdefault((warehouse_id, autopart_id), []).append((name, quantity))
    groups = {}
    for item, order, _ in found:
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
            "number": str(order.order_id), "quantity": item.quantity, "picked": picked,
        })
    without_order = (await session.scalars(select(YandexOrder).where(
        YandexOrder.status == "PROCESSING",
        YandexOrder.customer_order_id.is_(None),
        YandexOrder.program_type.in_(OUR_STOCK_MODELS),
    ))).all()
    sheet, labels = sheet_rows([
        (order, offer_id, item.autopart_id,
         item.quantity - int(item.picked_quantity or 0), warehouse_id)
        for item, order, offer_id in found
    ], parts, cells, await _images(session))
    return {
        "sheet": sheet,
        "labels": labels,
        "items": sorted(groups.values(), key=lambda row: (row["places"] or "яяя", row["name"])),
        "without_order": [
            str(row.order_id) for row in without_order if not row.payload.get("fake")
        ],
    }


async def _order(session, order_id: int) -> YandexOrder:
    record = await session.scalar(
        select(YandexOrder).where(YandexOrder.order_id == order_id)
        .with_for_update().execution_options(populate_existing=True)
    )
    if record is None or not record.customer_order_id:
        raise ValueError("Заказ не найден")
    return record


async def _lines_of(session, customer_order_id: int) -> list[StockOrderItem]:
    return list((await session.scalars(
        select(StockOrderItem)
        .join(CustomerOrderItem, CustomerOrderItem.id == StockOrderItem.customer_order_item_id)
        .where(CustomerOrderItem.order_id == customer_order_id)
        .order_by(StockOrderItem.id)
    )).all())


async def _pack(session, record: YandexOrder) -> int:
    """Реализация с одной закрытой коробкой на весь заказ."""
    items = (await session.scalars(select(CustomerOrderItem).where(
        CustomerOrderItem.order_id == record.customer_order_id
    ))).all()
    draft = await create_realization_draft(
        session, [record.customer_order_id],
        warehouse_id=await _warehouse_id(session),
        vat_by_item={item.id: 0 for item in items},
    )
    quantities = dict((await session.execute(
        select(ShipmentDocumentItem.customer_order_item_id,
               func.sum(ShipmentDocumentItem.quantity))
        .where(ShipmentDocumentItem.document_id == draft.id)
        .group_by(ShipmentDocumentItem.customer_order_item_id)
    )).all())
    if quantities != {item.id: item.requested_qty for item in items}:
        raise ValueError("Соберите все позиции заказа на складе Маркета")
    lines = await _lines_of(session, record.customer_order_id)
    stock_order = await session.get(StockOrder, lines[0].stock_order_id)
    stock_order.shipment_document_id = draft.id
    box = ShipmentPackage(document_id=draft.id, number=1, sealed_at=now_moscow())
    session.add(box)
    await session.flush()
    for line in (await session.scalars(
        select(ShipmentDocumentItem).where(ShipmentDocumentItem.document_id == draft.id)
    )).all():
        session.add(ShipmentPackageItem(
            package_id=box.id, shipment_item_id=line.id, quantity=int(line.quantity),
        ))
    await session.flush()
    return draft.id


async def confirm_assembled(session, record: YandexOrder) -> None:
    """Передать Маркету, что заказ собран: после этого появятся ярлыки."""
    if record.substatus == "READY_TO_SHIP" or record.program_type == "DBS":
        return
    key = yandex_market.load_key(await yandex_market.get_settings(session))
    await yandex_market.set_boxes(
        key, record.campaign_id, record.order_id, record.payload.get("items") or [],
    )
    await yandex_market.set_status(
        key, record.campaign_id, record.order_id, "PROCESSING", "READY_TO_SHIP",
    )
    record.substatus = "READY_TO_SHIP"


async def batch_scan(session, user_id: int, *, code: str = None, autopart_id: int = None) -> dict:
    """Один скан (или «Собрано») — одна штука в самый срочный заказ."""
    ids = [autopart_id] if autopart_id else [
        part.id for part in await find_autoparts(session, code)
    ]
    if not ids:
        raise ValueError("Код не распознан. Введите артикул вручную")
    wanted = _open_lines().where(
        StockOrderItem.autopart_id.in_(ids),
        StockOrderItem.picked_quantity < StockOrderItem.quantity,
    )
    found = (await session.execute(wanted.limit(1))).first()
    if found is None:
        raise ValueError("Эта деталь не нужна ни в одном открытом заказе Маркета")
    record = await _order(session, found[1].order_id)
    row = (await session.execute(
        wanted.where(YandexOrder.id == record.id).limit(1).with_for_update(of=StockOrderItem)
    )).first()
    if row is None:
        raise ValueError("Заказ только что изменился. Отсканируйте ещё раз")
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
            raise ValueError("Нет свободного остатка на складе Маркета")
        label_id = printed[0]["id"]
    await confirm_own_pick(session, [label_id], user_id)
    left = any(
        (line.picked_quantity or 0) < line.quantity
        for line in await _lines_of(session, record.customer_order_id)
    )
    result = {"posting_number": str(record.order_id), "complete": not left, "packed": False,
              "warning": None}
    if not left:
        try:
            # Отбор остаётся, даже если реализацию собрать не удалось.
            async with session.begin_nested():
                await _pack(session, record)
            result["packed"] = True
        except ValueError as error:
            result["warning"] = str(error)
        if result["packed"]:
            try:
                await confirm_assembled(session, record)
            except yandex_market.YandexError as error:
                result["warning"] = f"В реализации, но Маркет не принял сборку: {error}"
    return result


async def _join_batch(session, own_id: int, batch_id: int) -> None:
    """Перенести реализацию заказа в общую реализацию запуска."""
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
        update(StockOrder).where(StockOrder.shipment_document_id == own_id)
        .values(shipment_document_id=None)
    )
    await session.flush()
    await session.execute(delete(ShipmentDocument).where(ShipmentDocument.id == own_id))


async def print_run(session, user_id: int, *, assemble: bool = True) -> dict:
    """Собрать все новые заказы в одну непроведённую реализацию."""
    await repick_missing(session)
    numbers = list(dict.fromkeys(
        order.order_id for _, order in (await session.execute(_open_lines())).all()
    ))
    if not numbers:
        raise ValueError("Новых заказов нет")
    batch, ready, problems = None, [], []
    for number in numbers:
        try:
            async with session.begin_nested():
                record = await _order(session, number)
                if await _has_marked_goods(session, record.customer_order_id):
                    raise ValueError("Маркированный товар: соберите сканером по отдельности")
                await _pick_posting(session, record.customer_order_id, user_id)
                own_id = await _pack(session, record)
                if batch is None:
                    batch = await session.get(ShipmentDocument, own_id)
                    batch.customer_order_id = None
                    batch.reason = BATCH_REASON
                    batch.notes = "Заказы Яндекс Маркета, собранные одним запуском"
                else:
                    await _join_batch(session, own_id, batch.id)
            ready.append(number)
        except ValueError as error:
            problems.append({"posting_number": str(number), "reason": str(error)})
    document_id = batch.id if ready else None
    await session.commit()
    for number in ready if assemble else []:
        try:
            await confirm_assembled(session, await _order(session, number))
            await session.commit()
        except (ValueError, yandex_market.YandexError) as error:
            await session.rollback()
            problems.append({
                "posting_number": str(number),
                "reason": f"В реализации, но Маркет не принял сборку: {error}",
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


async def run_sheet(session, document_id: int) -> dict:
    found = (await session.execute(
        select(ShipmentDocumentItem, CustomerOrderItem.external_offer_id, YandexOrder,
               StorageLocation.name)
        .join(ShipmentDocument, ShipmentDocument.id == ShipmentDocumentItem.document_id)
        .join(CustomerOrderItem,
              CustomerOrderItem.id == ShipmentDocumentItem.customer_order_item_id)
        .join(YandexOrder, YandexOrder.customer_order_id == CustomerOrderItem.order_id)
        .outerjoin(StorageLocation,
                   StorageLocation.id == ShipmentDocumentItem.storage_location_id)
        .where(ShipmentDocument.id == document_id, ShipmentDocument.reason == BATCH_REASON)
        .order_by(ShipmentDocumentItem.id)
    )).all()
    cells = {
        (item.storage_location_id, item.autopart_id): [(place, 10 ** 9)]
        for item, _, _, place in found if place
    }
    sheet, labels = sheet_rows(
        [(order, offer_id, item.autopart_id, int(item.quantity), item.storage_location_id)
         for item, offer_id, order, _ in found],
        await _parts(session, {row[0].autopart_id for row in found}), cells,
        await _images(session),
    )
    return {"document_id": document_id, "sheet": sheet, "labels": labels}


async def _remove_from_shipment(session, lines: list[StockOrderItem]) -> bool:
    """Убрать заказ из непроведённой реализации. False — реализация уже проведена."""
    item_ids = [line.customer_order_item_id for line in lines]
    rows = (await session.execute(
        select(ShipmentDocumentItem.id, ShipmentDocumentItem.document_id,
               ShipmentDocument.status)
        .join(ShipmentDocument, ShipmentDocument.id == ShipmentDocumentItem.document_id)
        .where(ShipmentDocumentItem.customer_order_item_id.in_(item_ids),
               ShipmentDocument.status != ShipmentDocumentStatus.CANCELLED)
    )).all()
    if any(status != ShipmentDocumentStatus.DRAFT for _, _, status in rows):
        return False
    line_ids = [row[0] for row in rows]
    boxes = (await session.scalars(
        select(ShipmentPackageItem.package_id)
        .where(ShipmentPackageItem.shipment_item_id.in_(line_ids))
    )).all()
    await session.execute(
        delete(ShipmentPackageItem).where(ShipmentPackageItem.shipment_item_id.in_(line_ids))
    )
    await session.execute(delete(ShipmentPackage).where(
        ShipmentPackage.id.in_(boxes),
        ~exists().where(ShipmentPackageItem.package_id == ShipmentPackage.id),
    ))
    await session.execute(
        delete(ShipmentDocumentItem).where(ShipmentDocumentItem.id.in_(line_ids))
    )
    for document_id in {row[1] for row in rows}:
        if not await session.scalar(select(ShipmentDocumentItem.id).where(
            ShipmentDocumentItem.document_id == document_id
        ).limit(1)):
            document = await session.get(ShipmentDocument, document_id)
            document.status = ShipmentDocumentStatus.CANCELLED
    return True


async def cancel_order(session, record: YandexOrder) -> bool:
    """Убрать отменённый заказ из сборки и реализации и снять его резерв."""
    order = await session.get(CustomerOrder, record.customer_order_id)
    if order is None or order.deleted_at is not None:
        return True
    lines = await _lines_of(session, order.id)
    if not await _remove_from_shipment(session, lines):
        return False
    now = now_moscow()
    for label in (await session.scalars(
        select(CustomerOrderPickLabel).where(
            CustomerOrderPickLabel.stock_order_item_id.in_([line.id for line in lines]),
            CustomerOrderPickLabel.cancelled_at.is_(None),
        ).with_for_update()
    )).all():
        label.cancelled_at = now
        reserve = await session.get(StockReserve, label.reserve_id) if label.reserve_id else None
        if reserve is not None and reserve.status == ReserveStatus.ACTIVE:
            reserve.status = ReserveStatus.RELEASED
            reserve.released_at = now
    for stock_order_id in {line.stock_order_id for line in lines}:
        stock_order = await session.get(StockOrder, stock_order_id)
        stock_order.status = STOCK_ORDER_STATUS.ERROR
        stock_order.shipment_document_id = None
    order.deleted_at = now
    return True


async def report_not_found(session, number: int) -> None:
    """Деталь не нашли: отменить заказ на Маркете и убрать из реализации."""
    record = await _order(session, number)
    if record.status != "PROCESSING":
        raise ValueError("В этом статусе заказ нельзя отменить")
    key = yandex_market.load_key(await yandex_market.get_settings(session))
    await yandex_market.set_status(
        key, record.campaign_id, record.order_id, "CANCELLED", "SHOP_FAILED",
    )
    record.status, record.substatus = "CANCELLED", "SHOP_FAILED"
    if not await cancel_order(session, record):
        record.error = "Реализация уже проведена: оформите возврат вручную"
    await session.commit()


async def post_accepted(session) -> int:
    """Провести реализации, все заказы которых Маркет уже принял в доставку."""
    from dz_fastapi.services.inventory_stock import post_shipment_document

    rows = (await session.execute(
        select(ShipmentDocumentItem.document_id, YandexOrder.status)
        .join(ShipmentDocument, ShipmentDocument.id == ShipmentDocumentItem.document_id)
        .join(CustomerOrderItem,
              CustomerOrderItem.id == ShipmentDocumentItem.customer_order_item_id)
        .join(YandexOrder, YandexOrder.customer_order_id == CustomerOrderItem.order_id)
        .where(ShipmentDocument.status == ShipmentDocumentStatus.DRAFT)
    )).all()
    documents: dict[int, set] = {}
    for document_id, status in rows:
        documents.setdefault(document_id, set()).add(status)
    posted = 0
    for document_id, statuses in documents.items():
        if not statuses <= set(HANDED_OVER):
            continue
        try:
            async with session.begin_nested():
                await post_shipment_document(session, document_id)
            posted += 1
        except ValueError:
            logger.exception("Реализация Яндекс Маркета %s не проведена", document_id)
    return posted

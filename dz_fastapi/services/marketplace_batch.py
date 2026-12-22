"""Сборка заказов маркетплейса (Яндекс Маркет, Wildberries) — как у Ozon.

Сводный отбор, сканер, «напечатать новые» с одной общей реализацией и отмена
ненайденного. Реализация проводится, когда площадка приняла все её заказы.
Маркированный товар: после отбора сканируются коды Честного знака, и только
с ними сборка передаётся на площадку.
"""

import logging
from collections.abc import Callable
from dataclasses import dataclass

from sqlalchemy import delete, exists, func, select, update
from sqlalchemy.orm import selectinload

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.autopart import AutoPart, StorageLocation
from dz_fastapi.models.inventory import (
    CustomerOrderPickLabel,
    ProductMarkingCode,
    ReserveStatus,
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
    ShipmentMarkingScan,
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
from dz_fastapi.services.customer_assembly import (
    confirm_own_pick,
    create_realization_draft,
    print_own_labels,
)
from dz_fastapi.services.marking_code_parse import parse_marking_code
from dz_fastapi.services.ozon_auto_stock import stock_donor
from dz_fastapi.services.ozon_batch import _parts, _pick_posting, pick_place
from dz_fastapi.services.ozon_fulfillment import full_mark
from dz_fastapi.services.ozon_price_receipt import cover_from_pricelist, use_part
from dz_fastapi.services.scan_codes import find_autoparts
from dz_fastapi.services.shipment_marking_scan import record_shipment_marking_scan

logger = logging.getLogger("dz_fastapi")

# Заказ не берём в сборку, пока его позиции уже стоят в реализации.
_in_shipment = exists().where(
    ShipmentDocumentItem.customer_order_item_id == CustomerOrderItem.id,
    ShipmentDocument.id == ShipmentDocumentItem.document_id,
    ShipmentDocument.status != ShipmentDocumentStatus.CANCELLED,
)


@dataclass(frozen=True)
class Market:
    """Чем площадки отличаются друг от друга."""

    title: str  # «Маркета» в текстах ошибок
    reason: str  # пометка общей реализации
    notes: str
    model: type  # заказ площадки: order_id, customer_order_id, payload
    status: object  # колонка статуса заказа
    open_statuses: tuple
    handed_over: tuple
    error: type  # ошибка API площадки
    sort_by: Callable  # () -> выражения сортировки открытых заказов
    warehouse_id: Callable  # async (session)
    images: Callable  # async (session) -> {артикул: ссылка}
    product: Callable  # (заказ, артикул) -> (название, штук)
    assembled: Callable  # (заказ) -> передана ли сборка
    requires_code: Callable  # (заказ) -> площадка требует код у всех штук
    confirm: Callable  # async (session, заказ, {id строки заказа: [коды]})
    without_order: Callable  # async (session) -> номера заказов без складского
    waits: Callable  # (заказ) -> нужно ли передавать сборку площадке


def _open_lines(market: Market):
    """Складские строки заказов, по которым ещё нет реализации."""
    model = market.model
    return (
        select(StockOrderItem, model)
        .join(CustomerOrderItem, CustomerOrderItem.id == StockOrderItem.customer_order_item_id)
        .join(CustomerOrder, CustomerOrder.id == CustomerOrderItem.order_id)
        .join(model, model.customer_order_id == CustomerOrder.id)
        .where(
            market.status.in_(market.open_statuses),
            CustomerOrder.deleted_at.is_(None),
            StockOrderItem.supplier_receipt_item_id.is_(None),
            ~_in_shipment,
        )
        .order_by(*market.sort_by(), model.order_id, StockOrderItem.id)
    )


async def repick_missing(session, market: Market) -> None:
    """Сменить деталь в ещё не собранных строках, если её нет на складе."""
    warehouse_id = await market.warehouse_id(session)
    if not warehouse_id:
        return
    rows = (await session.execute(
        _open_lines(market).where(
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


def sheet_rows(market: Market, lines, parts: dict, cells: dict, images: dict) -> tuple[list, list]:
    """lines: (заказ, артикул Маркета, id детали, штук, ключ мест)."""
    rows, labels = {}, {}
    for order, offer_id, autopart_id, left, cell_key in lines:
        if left <= 0:
            continue
        name, count = market.product(order, offer_id)
        part = parts[autopart_id]
        number = str(order.order_id)
        row = rows.setdefault((number, offer_id, autopart_id, cell_key), {
            "posting_number": number,
            "assembled": market.assembled(order),
            "image": images.get(offer_id),
            "name": name or part.name,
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
            "quantity": count or left,
        })
    for row in rows.values():
        row["place"] = pick_place(cells.get(row.pop("cell"), []), row["quantity"])
    ordered = sorted(rows.values(), key=lambda row: (
        row["place"] or "яяя", row["article"], row["posting_number"],
    ))
    order_of = {row["posting_number"]: index for index, row in reversed(list(enumerate(ordered)))}
    return ordered, sorted(labels.values(), key=lambda value: order_of[value["posting_number"]])


async def batch_list(session, market: Market) -> dict:
    await repick_missing(session, market)
    found = (await session.execute(
        _open_lines(market).add_columns(CustomerOrderItem.external_offer_id)
    )).all()
    ids = {item.autopart_id for item, _, _ in found}
    parts = await _parts(session, ids)
    warehouse_id = await market.warehouse_id(session)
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
    sheet, labels = sheet_rows(market, [
        (order, offer_id, item.autopart_id,
         item.quantity - int(item.picked_quantity or 0), warehouse_id)
        for item, order, offer_id in found
    ], parts, cells, await market.images(session))
    return {
        "sheet": sheet,
        "labels": labels,
        "items": sorted(groups.values(), key=lambda row: (row["places"] or "яяя", row["name"])),
        "without_order": await market.without_order(session),
        "awaiting": await awaiting(session, market),
    }


async def _order(session, market: Market, order_id: int):
    model = market.model
    record = await session.scalar(
        select(model).where(model.order_id == order_id)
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


async def marks_state(session, market: Market, record) -> tuple[int, int]:
    """Сколько кодов маркировки нужно заказу и сколько уже отсканировано."""
    lines = await _lines_of(session, record.customer_order_id)
    parts = {
        part.id: part for part in (await session.scalars(
            select(AutoPart).where(AutoPart.id.in_([line.autopart_id for line in lines]))
            .options(selectinload(AutoPart.honest_sign_categories))
            .execution_options(populate_existing=True)
        )).all()
    }
    need = sum(
        line.quantity for line in lines
        if market.requires_code(record)
        or parts[line.autopart_id].honest_sign_category
        or parts[line.autopart_id].honest_sign_categories
    )
    have = await session.scalar(
        select(func.count(ShipmentMarkingScan.id))
        .join(ShipmentDocumentItem,
              ShipmentDocumentItem.id == ShipmentMarkingScan.shipment_document_item_id)
        .join(CustomerOrderItem,
              CustomerOrderItem.id == ShipmentDocumentItem.customer_order_item_id)
        .where(CustomerOrderItem.order_id == record.customer_order_id)
    )
    return need, have


async def _codes(session, record) -> dict[int, list[str]]:
    rows = (await session.execute(
        select(ShipmentDocumentItem.customer_order_item_id, ProductMarkingCode)
        .join(ShipmentMarkingScan,
              ShipmentMarkingScan.shipment_document_item_id == ShipmentDocumentItem.id)
        .join(ProductMarkingCode, ProductMarkingCode.id == ShipmentMarkingScan.marking_code_id)
        .join(CustomerOrderItem,
              CustomerOrderItem.id == ShipmentDocumentItem.customer_order_item_id)
        .where(CustomerOrderItem.order_id == record.customer_order_id)
        .order_by(ProductMarkingCode.id)
    )).all()
    codes: dict[int, list[str]] = {}
    for item_id, mark in rows:
        code, _ = full_mark((mark.raw_payload or {}).get("full_code"))
        codes.setdefault(item_id, []).append(code)
    return codes


async def confirm_assembled(session, market: Market, record) -> None:
    """Передать площадке, что заказ собран; маркированный — только с кодами."""
    if market.assembled(record):
        return
    need, have = await marks_state(session, market, record)
    if have < need:
        raise ValueError(f"Отсканируйте коды маркировки: {have} из {need}")
    await market.confirm(session, record, await _codes(session, record))


async def awaiting(session, market: Market) -> list[dict]:
    """Упакованные, но не переданные площадке: ждут кодов или повторной передачи."""
    model = market.model
    records = (await session.scalars(
        select(model)
        .where(market.status.in_(market.open_statuses), exists().where(
            CustomerOrderItem.order_id == model.customer_order_id, _in_shipment,
        ))
        .order_by(model.order_id)
    )).all()
    waiting = []
    for record in records:
        if market.assembled(record) or not market.waits(record):
            continue
        need, have = await marks_state(session, market, record)
        document_id = await session.scalar(
            select(ShipmentDocumentItem.document_id)
            .join(ShipmentDocument,
                  ShipmentDocument.id == ShipmentDocumentItem.document_id)
            .join(CustomerOrderItem,
                  CustomerOrderItem.id == ShipmentDocumentItem.customer_order_item_id)
            .where(CustomerOrderItem.order_id == record.customer_order_id,
                   ShipmentDocument.status != ShipmentDocumentStatus.CANCELLED)
            .limit(1)
        )
        waiting.append({
            "posting_number": str(record.order_id), "need": need, "have": have,
            "document_id": document_id,
        })
    return waiting


async def _record_mark(session, document_id: int, raw: str, user_id: int) -> None:
    text, _ = full_mark(raw)
    document = await session.scalar(
        select(ShipmentDocument).where(ShipmentDocument.id == document_id)
        .options(selectinload(ShipmentDocument.items))
        .execution_options(populate_existing=True)
    )
    result = await record_shipment_marking_scan(session, document, text, user_id=user_id)
    if result["duplicate"]:
        raise ValueError("Этот код уже отсканирован")


async def _finish(session, market: Market, record, result: dict) -> None:
    try:
        await confirm_assembled(session, market, record)
    except ValueError as error:
        result["warning"] = str(error)
    except market.error as error:
        result["warning"] = f"В реализации, но площадка не приняла сборку: {error}"


async def _scan_mark_for_packed(
    session, market: Market, user_id: int, raw: str, autopart_id: int
) -> dict | None:
    """Код для уже упакованного заказа, который его ждёт."""
    for waiting in await awaiting(session, market):
        record = await _order(session, market, int(waiting["posting_number"]))
        fits = await session.scalar(
            select(ShipmentDocumentItem.id)
            .join(CustomerOrderItem,
                  CustomerOrderItem.id == ShipmentDocumentItem.customer_order_item_id)
            .where(CustomerOrderItem.order_id == record.customer_order_id,
                   ShipmentDocumentItem.document_id == waiting["document_id"],
                   ShipmentDocumentItem.autopart_id == autopart_id)
            .limit(1)
        )
        if not fits or waiting["have"] >= waiting["need"]:
            continue
        await _record_mark(session, waiting["document_id"], raw, user_id)
        result = {"posting_number": waiting["posting_number"], "complete": True,
                  "packed": True, "warning": None}
        await _finish(session, market, record, result)
        return result
    return None


async def _pack(session, market: Market, record) -> int:
    """Реализация с одной закрытой коробкой на весь заказ."""
    items = (await session.scalars(select(CustomerOrderItem).where(
        CustomerOrderItem.order_id == record.customer_order_id
    ))).all()
    draft = await create_realization_draft(
        session, [record.customer_order_id],
        warehouse_id=await market.warehouse_id(session),
        vat_by_item={item.id: 0 for item in items},
    )
    quantities = dict((await session.execute(
        select(ShipmentDocumentItem.customer_order_item_id,
               func.sum(ShipmentDocumentItem.quantity))
        .where(ShipmentDocumentItem.document_id == draft.id)
        .group_by(ShipmentDocumentItem.customer_order_item_id)
    )).all())
    if quantities != {item.id: item.requested_qty for item in items}:
        raise ValueError(f"Соберите все позиции заказа на складе {market.title}")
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


async def batch_scan(
    session, market: Market, user_id: int, *, code: str = None, autopart_id: int = None
) -> dict:
    """Один скан (или «Собрано») — одна штука в самый срочный заказ."""
    mark = parse_marking_code(code) if code else None
    if mark is not None:
        autopart_id = await session.scalar(
            select(ProductMarkingCode.autopart_id).where(ProductMarkingCode.code == mark.ki)
        )
        if autopart_id is None:
            raise ValueError("Код маркировки не числится в нашем учёте")
        done = await _scan_mark_for_packed(session, market, user_id, code, autopart_id)
        if done is not None:
            return done
    ids = [autopart_id] if autopart_id else [
        part.id for part in await find_autoparts(session, code)
    ]
    if not ids:
        raise ValueError("Код не распознан. Введите артикул вручную")
    wanted = _open_lines(market).where(
        StockOrderItem.autopart_id.in_(ids),
        StockOrderItem.picked_quantity < StockOrderItem.quantity,
    )
    found = (await session.execute(wanted.limit(1))).first()
    if found is None:
        raise ValueError(f"Эта деталь не нужна ни в одном открытом заказе {market.title}")
    record = await _order(session, market, found[1].order_id)
    row = (await session.execute(
        wanted.where(market.model.id == record.id).limit(1).with_for_update(of=StockOrderItem)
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
            raise ValueError(f"Нет свободного остатка на складе {market.title}")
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
                document_id = await _pack(session, market, record)
            result["packed"] = True
        except ValueError as error:
            result["warning"] = str(error)
        if result["packed"]:
            if mark is not None:
                try:
                    async with session.begin_nested():
                        await _record_mark(session, document_id, code, user_id)
                except ValueError as error:
                    result["warning"] = str(error)
                    return result
            await _finish(session, market, record, result)
    elif mark is not None:
        result["warning"] = "Деталь учтена. Код отсканируйте ещё раз, когда заказ соберётся"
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


async def print_run(
    session, market: Market, user_id: int, *, assemble: bool = True
) -> dict:
    """Собрать все новые заказы в одну непроведённую реализацию."""
    await repick_missing(session, market)
    numbers = list(dict.fromkeys(
        order.order_id for _, order in (await session.execute(_open_lines(market))).all()
    ))
    if not numbers:
        raise ValueError("Новых заказов нет")
    batch, ready, problems = None, [], []
    for number in numbers:
        try:
            async with session.begin_nested():
                record = await _order(session, market, number)
                if (await marks_state(session, market, record))[0]:
                    raise ValueError("Маркированный товар: соберите сканером по отдельности")
                await _pick_posting(session, record.customer_order_id, user_id)
                own_id = await _pack(session, market, record)
                if batch is None:
                    batch = await session.get(ShipmentDocument, own_id)
                    batch.customer_order_id = None
                    batch.reason = market.reason
                    batch.notes = market.notes
                else:
                    await _join_batch(session, own_id, batch.id)
            ready.append(number)
        except ValueError as error:
            problems.append({"posting_number": str(number), "reason": str(error)})
    document_id = batch.id if ready else None
    await session.commit()
    for number in ready if assemble else []:
        try:
            await confirm_assembled(session, market, await _order(session, market, number))
            await session.commit()
        except (ValueError, market.error) as error:
            # то, что площадка уже приняла (поставка), не теряем
            await session.commit()
            problems.append({
                "posting_number": str(number),
                "reason": f"В реализации, но площадка не приняла сборку: {error}",
            })
    return {"document_id": document_id, "count": len(ready), "problems": problems}


async def list_runs(session, market: Market) -> list[dict]:
    rows = (await session.scalars(
        select(ShipmentDocument)
        .where(ShipmentDocument.reason == market.reason,
               ShipmentDocument.status != ShipmentDocumentStatus.CANCELLED)
        .order_by(ShipmentDocument.id.desc()).limit(10)
    )).all()
    return [{
        "document_id": row.id, "doc_number": row.doc_number,
        "created_at": row.created_at, "status": row.status,
    } for row in rows]


async def run_sheet(session, market: Market, document_id: int) -> dict:
    found = (await session.execute(
        select(ShipmentDocumentItem, CustomerOrderItem.external_offer_id, market.model,
               StorageLocation.name)
        .join(ShipmentDocument, ShipmentDocument.id == ShipmentDocumentItem.document_id)
        .join(CustomerOrderItem,
              CustomerOrderItem.id == ShipmentDocumentItem.customer_order_item_id)
        .join(market.model, market.model.customer_order_id == CustomerOrderItem.order_id)
        .outerjoin(StorageLocation,
                   StorageLocation.id == ShipmentDocumentItem.storage_location_id)
        .where(ShipmentDocument.id == document_id, ShipmentDocument.reason == market.reason)
        .order_by(ShipmentDocumentItem.id)
    )).all()
    cells = {
        (item.storage_location_id, item.autopart_id): [(place, 10 ** 9)]
        for item, _, _, place in found if place
    }
    sheet, labels = sheet_rows(
        market,
        [(order, offer_id, item.autopart_id, int(item.quantity), item.storage_location_id)
         for item, offer_id, order, _ in found],
        await _parts(session, {row[0].autopart_id for row in found}), cells,
        await market.images(session),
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
    await session.execute(delete(ShipmentMarkingScan).where(
        ShipmentMarkingScan.shipment_document_item_id.in_(line_ids)
    ))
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


async def cancel_order(session, record) -> bool:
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


async def post_accepted(session, market: Market) -> int:
    """Провести реализации, все заказы которых площадка уже приняла в доставку."""
    from dz_fastapi.services.inventory_stock import post_shipment_document

    rows = (await session.execute(
        select(ShipmentDocumentItem.document_id, market.status)
        .join(ShipmentDocument, ShipmentDocument.id == ShipmentDocumentItem.document_id)
        .join(CustomerOrderItem,
              CustomerOrderItem.id == ShipmentDocumentItem.customer_order_item_id)
        .join(market.model, market.model.customer_order_id == CustomerOrderItem.order_id)
        .where(ShipmentDocument.status == ShipmentDocumentStatus.DRAFT)
    )).all()
    documents: dict[int, set] = {}
    for document_id, status in rows:
        documents.setdefault(document_id, set()).add(status)
    posted = 0
    for document_id, statuses in documents.items():
        if not statuses <= set(market.handed_over):
            continue
        try:
            async with session.begin_nested():
                await post_shipment_document(session, document_id)
            posted += 1
        except ValueError:
            logger.exception("Реализация %s %s не проведена", market.title, document_id)
    return posted


async def retry_confirm(session, market: Market, order_id: int) -> None:
    """Повторить передачу сборки площадке."""
    record = await _order(session, market, order_id)
    try:
        await confirm_assembled(session, market, record)
    finally:
        await session.commit()

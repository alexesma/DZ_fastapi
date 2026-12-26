"""Заказ отправили прямо в кабинете маркетплейса — списываем его и у нас.

Когда площадка сообщает, что заказ уже в доставке, а реализации нет, программа
сама собирает одну общую реализацию по всем таким заказам и проводит её.
"""

import logging

from sqlalchemy import func, select
from sqlalchemy.exc import SQLAlchemyError

from dz_fastapi.crud.brand import brand_crud
from dz_fastapi.models.autopart import AutoPart, StorageLocation
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.inventory import (
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
    ShipmentPackage,
    ShipmentPackageItem,
    StockByLocation,
)
from dz_fastapi.models.ozon import OzonFulfillment, OzonRecord
from dz_fastapi.models.partner import CustomerOrder, CustomerOrderItem, StockOrderItem
from dz_fastapi.models.wb import WbOrder
from dz_fastapi.models.yandex import YandexOrder

logger = logging.getLogger("dz_fastapi")

OZON_SHIPPED = ("delivering", "driver_pickup", "delivered")
OZON_CANCELLED = ("cancelled",)
YANDEX_SHIPPED = ("DELIVERY", "PICKUP", "DELIVERED")
WB_SHIPPED = ("complete",)

_in_shipment = (
    select(ShipmentDocumentItem.id)
    .join(ShipmentDocument, ShipmentDocument.id == ShipmentDocumentItem.document_id)
    .join(CustomerOrderItem, CustomerOrderItem.id == ShipmentDocumentItem.customer_order_item_id)
    .where(ShipmentDocument.status != ShipmentDocumentStatus.CANCELLED)
)


async def _shipment_of(session, order_id: int):
    """(id, статус) реализации, в которой уже стоит заказ."""
    return (await session.execute(
        _in_shipment.with_only_columns(ShipmentDocument.id, ShipmentDocument.status)
        .where(CustomerOrderItem.order_id == order_id).limit(1)
    )).first()


async def _own_donor(session, autopart_id: int, warehouse_id: int, quantity: int) -> int | None:
    """Наша же деталь под другой карточкой: DZ-двойник или кросс нашего бренда."""
    from dz_fastapi.services.ozon_auto_stock import cross_group

    # Товар уже уехал: смотрим то, что лежит на полке. Открытые складские
    # заказы списанию не помеха, хотя «свободный» остаток они и занимают.
    async def on_shelf(part_id):
        return await session.scalar(
            select(func.coalesce(func.sum(StockByLocation.quantity), 0))
            .join(StorageLocation, StorageLocation.id == StockByLocation.storage_location_id)
            .where(StockByLocation.autopart_id == part_id,
                   StorageLocation.warehouse_id == warehouse_id)
        )

    if await on_shelf(autopart_id) >= quantity:
        return None
    brand = await session.scalar(select(Brand).where(Brand.name == "DRAGONZAP"))
    if brand is None:
        return None
    ours = {row.id for row in await brand_crud.get_all_synonyms_bi_directional(brand, session)}
    ours.add(brand.id)
    group = await cross_group(session, autopart_id)
    parts = dict((await session.execute(
        select(AutoPart.id, AutoPart.brand_id).where(AutoPart.id.in_(group))
    )).all())
    # Чужой бренд отгружаем строго тем же, что заказали.
    if parts.get(autopart_id) not in ours:
        return None
    best_id, best = None, quantity - 1
    for part_id in group:
        if part_id == autopart_id or parts.get(part_id) not in ours:
            continue
        found = await on_shelf(part_id)
        if found > best:
            best_id, best = part_id, found
    return best_id


async def _use_own_analogues(session, order_id: int, warehouse_id: int) -> None:
    from dz_fastapi.services.ozon_price_receipt import use_part

    items = (await session.scalars(
        select(StockOrderItem)
        .join(CustomerOrderItem, CustomerOrderItem.id == StockOrderItem.customer_order_item_id)
        .where(CustomerOrderItem.order_id == order_id, StockOrderItem.picked_quantity == 0)
    )).all()
    for item in items:
        donor = await _own_donor(session, item.autopart_id, warehouse_id, item.quantity)
        if donor:
            await use_part(session, item, donor)


async def _boxed_draft(session, order_id: int, warehouse_id: int) -> int:
    """Отобрать заказ и положить его в непроведённую реализацию с одной коробкой."""
    from dz_fastapi.core.time import now_moscow
    from dz_fastapi.services.customer_assembly import create_realization_draft
    from dz_fastapi.services.ozon_batch import _has_marked_goods, _pick_posting

    if await _has_marked_goods(session, order_id):
        raise ValueError("Маркированный товар: отсканируйте коды и соберите вручную")
    await _use_own_analogues(session, order_id, warehouse_id)
    await _pick_posting(session, order_id, None)
    items = (await session.scalars(
        select(CustomerOrderItem).where(CustomerOrderItem.order_id == order_id)
    )).all()
    draft = await create_realization_draft(
        session, [order_id], warehouse_id=warehouse_id,
        vat_by_item={item.id: (item.source_payload or {}).get("vat") or 0 for item in items},
    )
    lines = (await session.scalars(
        select(ShipmentDocumentItem).where(ShipmentDocumentItem.document_id == draft.id)
    )).all()
    if sum(int(line.quantity) for line in lines) != sum(item.requested_qty for item in items):
        raise ValueError("Не хватает свободного остатка")
    box = ShipmentPackage(document_id=draft.id, number=1, sealed_at=now_moscow())
    session.add(box)
    await session.flush()
    for line in lines:
        session.add(ShipmentPackageItem(
            package_id=box.id, shipment_item_id=line.id, quantity=int(line.quantity),
        ))
    await session.flush()
    return draft.id


async def _post(session, document_id: int) -> bool:
    from dz_fastapi.services.inventory_stock import post_shipment_document

    try:
        async with session.begin_nested():
            await post_shipment_document(session, document_id)
        return True
    except (ValueError, LookupError, SQLAlchemyError):
        logger.exception("Реализация %s по отправленным заказам не проведена", document_id)
        return False


async def _collect(session, orders: list, notes: str) -> tuple[int | None, list]:
    """orders: (номер, id заказа, id склада). Общая реализация по тем, что собрались."""
    from dz_fastapi.services.marketplace_batch import _join_batch

    batch, ready = None, []
    for number, order_id, warehouse_id in orders:
        try:
            async with session.begin_nested():
                own_id = await _boxed_draft(session, order_id, warehouse_id)
                if batch is None:
                    batch = await session.get(ShipmentDocument, own_id)
                    batch.customer_order_id = None
                    batch.reason = "Отправлено из кабинета маркетплейса"
                    batch.notes = notes
                else:
                    await _join_batch(session, own_id, batch.id)
            ready.append(order_id)
        except (ValueError, LookupError, SQLAlchemyError) as error:
            logger.info("Отправленный заказ %s не списан: %s", number, error)
    await session.flush()
    return (batch.id if ready else None), ready


async def _ozon(session) -> int:
    rows = (await session.execute(
        select(OzonFulfillment, OzonRecord.status, OzonRecord.external_id)
        .join(OzonRecord, OzonRecord.id == OzonFulfillment.record_id)
        .join(CustomerOrder, CustomerOrder.id == OzonFulfillment.order_id)
        .where(OzonRecord.status.in_(OZON_SHIPPED), CustomerOrder.deleted_at.is_(None))
        .order_by(OzonFulfillment.id)
    )).all()
    new, drafts, numbers = [], {}, []
    for link, _, number in rows:
        found = await _shipment_of(session, link.order_id)
        if found is None:
            new.append((number, link.order_id, link.warehouse_id))
        elif found[1] == ShipmentDocumentStatus.DRAFT and link.shipment_id == found[0]:
            drafts.setdefault(found[0], []).append(link)
    posted = 0
    # Начатые сборки: проводим, когда отправлены все заказы реализации.
    for document_id, links in drafts.items():
        waiting = await session.scalar(
            select(OzonFulfillment.id)
            .where(OzonFulfillment.shipment_id == document_id,
                   OzonFulfillment.assembly_state != "cancelled",
                   OzonFulfillment.id.notin_([link.id for link in links]))
            .limit(1)
        )
        if waiting:
            continue
        previous = [link.assembly_state for link in links]
        for link in links:
            link.assembly_state = "handoff"
        await session.flush()
        if await _post(session, document_id):
            posted += len(links)
        else:
            for link, state in zip(links, previous, strict=True):
                link.assembly_state = state
    if new:
        savepoint = await session.begin_nested()
        document_id, ready = await _collect(session, new, "Заказы Ozon FBS")
        if document_id is None:
            await savepoint.rollback()
        else:
            numbers = (await session.scalars(
                select(OzonFulfillment).where(OzonFulfillment.order_id.in_(ready))
            )).all()
            for link in numbers:
                link.shipment_id, link.assembly_state = document_id, "handoff"
            await session.flush()
            if await _post(session, document_id):
                await savepoint.commit()
                posted += len(ready)
            else:
                await savepoint.rollback()
    return posted


async def _market(session, market, settings_model, shipped: tuple, title: str) -> int:
    warehouse_id = await session.scalar(select(settings_model.warehouse_id).limit(1))
    if not warehouse_id:
        return 0
    model = market.model
    records = (await session.execute(
        select(model.order_id, model.customer_order_id)
        .join(CustomerOrder, CustomerOrder.id == model.customer_order_id)
        .where(market.status.in_(shipped), CustomerOrder.deleted_at.is_(None))
        .order_by(model.order_id)
    )).all()
    new = [
        (number, order_id, warehouse_id) for number, order_id in records
        if await _shipment_of(session, order_id) is None
    ]
    if not new:
        return 0
    savepoint = await session.begin_nested()
    document_id, ready = await _collect(session, new, title)
    if document_id is None or not await _post(session, document_id):
        await savepoint.rollback()
        return 0
    await savepoint.commit()
    return len(ready)


async def ship_ozon(session) -> int:
    posted = await _ozon(session)
    await session.commit()
    return posted


async def ship_yandex(session) -> int:
    from dz_fastapi.models.yandex import YandexSettings
    from dz_fastapi.services.yandex_batch import MARKET

    return await _market(session, MARKET, YandexSettings, YANDEX_SHIPPED, "Заказы Яндекс Маркета")


async def ship_wb(session) -> int:
    from dz_fastapi.models.wb import WbSettings
    from dz_fastapi.services.wb_batch import MARKET

    return await _market(session, MARKET, WbSettings, WB_SHIPPED, "Заказы Wildberries")


_STATES = {
    "waiting": ("Ждёт отгрузки", "blue"),
    "shipped": ("Отправлен", "green"),
    "delivered": ("Доставлен", "green"),
    "cancelled": ("Отменён", "default"),
}


def _state(key: str, posted: bool) -> dict:
    label, color = _STATES[key]
    if key in ("shipped", "delivered") and not posted:
        return {"label": f"{label} · не списан", "color": "red"}
    return {"label": label, "color": color}


async def marketplace_states(session, order_ids: list[int]) -> dict[int, dict]:
    """Что с заказом на площадке, для списка «Заказы клиентов»."""
    if not order_ids:
        return {}
    posted = set((await session.scalars(
        _in_shipment.with_only_columns(CustomerOrderItem.order_id).where(
            CustomerOrderItem.order_id.in_(order_ids),
            ShipmentDocument.status == ShipmentDocumentStatus.POSTED,
        )
    )).all())
    found: dict[int, str] = {}
    rows = await session.execute(
        select(OzonFulfillment.order_id, OzonRecord.status)
        .join(OzonRecord, OzonRecord.id == OzonFulfillment.record_id)
        .where(OzonFulfillment.order_id.in_(order_ids))
    )
    for order_id, status in rows:
        found[order_id] = (
            "delivered" if status == "delivered" else
            "shipped" if status in OZON_SHIPPED else
            "cancelled" if status in OZON_CANCELLED else "waiting"
        )
    rows = await session.execute(
        select(YandexOrder.customer_order_id, YandexOrder.status)
        .where(YandexOrder.customer_order_id.in_(order_ids))
    )
    for order_id, status in rows:
        found[order_id] = (
            "delivered" if status == "DELIVERED" else
            "shipped" if status in YANDEX_SHIPPED else
            "cancelled" if status == "CANCELLED" else "waiting"
        )
    rows = await session.execute(
        select(WbOrder.customer_order_id, WbOrder.supplier_status)
        .where(WbOrder.customer_order_id.in_(order_ids))
    )
    for order_id, status in rows:
        found[order_id] = (
            "shipped" if status in WB_SHIPPED else
            "cancelled" if status == "cancel" else "waiting"
        )
    return {order_id: _state(key, order_id in posted) for order_id, key in found.items()}

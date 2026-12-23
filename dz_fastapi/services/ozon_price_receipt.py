"""Приход по прайсу под заказы Ozon.

Пока остатки берутся из прайса старой базы, в ячейках части деталей нет и
собрать заказ не из чего. При получении заказа недостающее количество
приходуется в ячейку «PRICE» — дальше отбор и реализация идут как обычно.
Когда перейдём на остатки системы, выключается OZON_RECEIPT_FROM_PRICELIST.
"""

from sqlalchemy import func, select
from sqlalchemy.orm import selectinload

from dz_fastapi.core.config import settings
from dz_fastapi.models.autopart import AutoPart, StorageLocation
from dz_fastapi.models.inventory import (
    ReserveStatus,
    StockByLocation,
    StockDocument,
    StockDocumentItem,
    StockDocumentType,
    StockReserve,
    SyncStatus,
)
from dz_fastapi.models.ozon import OzonFulfillment, OzonRecord
from dz_fastapi.models.partner import (
    CustomerOrder,
    CustomerOrderItem,
    PriceList,
    PriceListAutoPartAssociation,
    Provider,
    StockOrderItem,
)
from dz_fastapi.models.yandex import YandexOrder
from dz_fastapi.services.inventory_stock import post_stock_document
from dz_fastapi.services.marking_codes import autoparts_marked_by_category
from dz_fastapi.services.ozon_auto_stock import cross_group
from dz_fastapi.services.ozon_fulfillment import AWAITING_STATUSES

LOCATION_CODE = "PRICE_STOCK"
REASON = "Приход по прайсу для маркетплейсов"


def _own_pricelists():
    """Последний действующий прайс каждой нашей конфигурации."""
    return (
        select(
            PriceList.id.label("pricelist_id"),
            func.row_number().over(
                partition_by=func.coalesce(PriceList.provider_config_id, PriceList.provider_id),
                order_by=(PriceList.date.desc(), PriceList.id.desc()),
            ).label("rank"),
        )
        .join(Provider, Provider.id == PriceList.provider_id)
        .where(PriceList.is_active.is_(True), Provider.is_own_price.is_(True))
        .subquery()
    )


async def own_price(session, autopart_id: int):
    """Цена детали в самом свежем нашем прайсе, если она там есть."""
    latest = _own_pricelists()
    association = PriceListAutoPartAssociation
    return await session.scalar(
        select(association.price)
        .join(latest, latest.c.pricelist_id == association.pricelist_id)
        .where(latest.c.rank == 1, association.autopart_id == autopart_id,
               association.price > 0)
        .order_by(association.pricelist_id.desc())
        .limit(1)
    )


async def price_quantity(session, autopart_id: int) -> int:
    """Сколько детали в наших действующих прайсах."""
    latest = _own_pricelists()
    association = PriceListAutoPartAssociation
    return int(await session.scalar(
        select(func.max(association.quantity))
        .join(latest, latest.c.pricelist_id == association.pricelist_id)
        .where(latest.c.rank == 1, association.autopart_id == autopart_id)
    ) or 0)


async def _on_hand(session, autopart_id: int, warehouse_id: int) -> int:
    """Что лежит в ячейках и никому не зарезервировано.

    part_available не подходит: он уже вычел открытые заказы, в том числе этот.
    """
    place = StorageLocation.warehouse_id == warehouse_id
    physical = await session.scalar(
        select(func.sum(StockByLocation.quantity))
        .join(StorageLocation, StorageLocation.id == StockByLocation.storage_location_id)
        .where(StockByLocation.autopart_id == autopart_id, place)
    )
    reserved = await session.scalar(
        select(func.sum(StockReserve.quantity))
        .join(StorageLocation, StorageLocation.id == StockReserve.storage_location_id)
        .where(StockReserve.autopart_id == autopart_id,
               StockReserve.status == ReserveStatus.ACTIVE, place)
    )
    return int(physical or 0) - int(reserved or 0)


async def _demand(session, autopart_id: int, warehouse_id: int) -> int:
    """Сколько этой детали ещё не отобрано по открытым заказам Ozon и Яндекса."""
    left = func.sum(StockOrderItem.quantity - func.coalesce(StockOrderItem.picked_quantity, 0))
    lines = (
        select(left)
        .join(CustomerOrderItem, CustomerOrderItem.id == StockOrderItem.customer_order_item_id)
        .join(CustomerOrder, CustomerOrder.id == CustomerOrderItem.order_id)
        .where(
            StockOrderItem.autopart_id == autopart_id,
            StockOrderItem.supplier_receipt_item_id.is_(None),
            CustomerOrder.deleted_at.is_(None),
        )
    )
    ozon = await session.scalar(
        lines.join(OzonFulfillment, OzonFulfillment.order_id == CustomerOrder.id)
        .join(OzonRecord, OzonRecord.id == OzonFulfillment.record_id)
        .where(
            OzonFulfillment.warehouse_id == warehouse_id,
            OzonFulfillment.assembly_state == "new",
            OzonFulfillment.shipment_id.is_(None),
            OzonRecord.status.in_(AWAITING_STATUSES),
        )
    )
    yandex = await session.scalar(
        lines.join(YandexOrder, YandexOrder.customer_order_id == CustomerOrder.id)
        .where(YandexOrder.status == "PROCESSING")
    )
    return int(ozon or 0) + int(yandex or 0)


async def _price_location(session, warehouse_id: int) -> StorageLocation:
    location = await session.scalar(select(StorageLocation).where(
        StorageLocation.warehouse_id == warehouse_id,
        StorageLocation.system_code == LOCATION_CODE,
    ))
    if location is None:
        taken = await session.scalar(
            select(StorageLocation.id).where(StorageLocation.name == "PRICE")
        )
        location = StorageLocation(
            name=f"PRICE {warehouse_id}" if taken else "PRICE",
            warehouse_id=warehouse_id, system_code=LOCATION_CODE,
        )
        session.add(location)
        await session.flush()
    return location


async def _receive(session, warehouse_id: int, autopart_id: int, quantity: int) -> None:
    location = await _price_location(session, warehouse_id)
    document = StockDocument(
        doc_type=StockDocumentType.MANUAL_RECEIPT, warehouse_id=warehouse_id, reason=REASON,
    )
    document.items = [StockDocumentItem(
        autopart_id=autopart_id, storage_location_id=location.id, quantity=quantity,
    )]
    session.add(document)
    await session.flush()
    document.document_number = f"OZ-PRICE-{document.id}"
    # В 1С не выгружаем: это не настоящий приход, там остаток уже есть.
    await post_stock_document(session, document_id=document.id, export=False)
    document.sync_status = SyncStatus.SYNCED
    await session.flush()


async def cover_from_pricelist(session, item: StockOrderItem, warehouse_id: int) -> bool:
    """Если в ячейках не хватает, взять деталь по прайсу и оприходовать нехватку."""
    if not settings.ozon_receipt_from_pricelist or item.autopart_id is None:
        return False
    free = await _on_hand(session, item.autopart_id, warehouse_id)
    if free >= await _demand(session, item.autopart_id, warehouse_id):
        return False
    donor_id, listed = item.autopart_id, await price_quantity(session, item.autopart_id)
    if listed < item.quantity:
        for part_id in await cross_group(session, item.autopart_id):
            quantity = await price_quantity(session, part_id)
            if quantity > listed:
                donor_id, listed = part_id, quantity
    if not listed or await autoparts_marked_by_category(session, [donor_id]):
        return False
    changed = donor_id != item.autopart_id
    if changed:
        await use_part(session, item, donor_id)
        free = await _on_hand(session, donor_id, warehouse_id)
    shortage = min(await _demand(session, donor_id, warehouse_id), listed) - free
    if shortage > 0:
        await _receive(session, warehouse_id, donor_id, shortage)
        changed = True
    return changed


async def use_part(session, item: StockOrderItem, autopart_id: int) -> None:
    """Отгружать по этой строке другую деталь (DZ-двойник или кросс)."""
    part = await session.scalar(
        select(AutoPart).options(selectinload(AutoPart.brand)).where(AutoPart.id == autopart_id)
    )
    customer_item = await session.get(CustomerOrderItem, item.customer_order_item_id)
    item.autopart_id = customer_item.autopart_id = autopart_id
    customer_item.actual_oem = part.oem_number
    customer_item.actual_brand = part.brand.name
    customer_item.actual_name = part.name
    await session.flush()

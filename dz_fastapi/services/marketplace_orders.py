"""Складской заказ DragonZap по заказу маркетплейса (Яндекс Маркет, Wildberries)."""

from decimal import Decimal
from hashlib import sha256

from sqlalchemy import select
from sqlalchemy.orm import selectinload

from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.partner import (
    CUSTOMER_ORDER_ITEM_STATUS,
    CUSTOMER_ORDER_STATUS,
    STOCK_ORDER_STATUS,
    CustomerOrder,
    CustomerOrderItem,
    StockOrder,
    StockOrderItem,
)
from dz_fastapi.services.ozon_auto_stock import allocate_stock
from dz_fastapi.services.ozon_kits import kit_components
from dz_fastapi.services.ozon_price_receipt import cover_from_pricelist


async def build_stock_order(
    session, *, customer_id: int, warehouse_id: int, source: str, origin: str,
    account: str, number, link, lines: list[dict],
) -> int:
    """lines: offer, count, price (за штуку артикула), payload. Возвращает id заказа."""
    if not lines:
        raise ValueError("В заказе нет товаров")
    order = CustomerOrder(
        customer_id=customer_id,
        external_source=source,
        import_origin=origin,
        external_order_id=sha256(f"{account}:{number}".encode()).hexdigest(),
        order_number=str(number),
        processing_owner="LOCAL",
        status=CUSTOMER_ORDER_STATUS.PROCESSED,
    )
    stock_order = StockOrder(customer_id=customer_id, status=STOCK_ORDER_STATUS.NEW)
    for line in lines:
        offer, count = line["offer"], line["count"]
        found = await link(offer)
        if found is None:
            raise ValueError(f"Сопоставьте артикул «{offer}» с номенклатурой")
        if count <= 0:
            raise ValueError("В заказе нулевое количество")
        kit = await kit_components(session, found.autopart_id)
        units = sum(per_kit for _, per_kit in kit) if kit else 1
        for part_id, per_kit in kit or [(found.autopart_id, 1)]:
            quantity = count * per_kit
            allocation = (
                [(part_id, quantity)] if kit
                else await allocate_stock(session, part_id, quantity, warehouse_id)
            )
            for donor_id, ship_quantity in allocation:
                part, shipped = [
                    await session.scalar(
                        select(AutoPart).options(selectinload(AutoPart.brand))
                        .where(AutoPart.id == wanted)
                    )
                    for wanted in (part_id, donor_id)
                ]
                order_item = CustomerOrderItem(
                    order=order,
                    row_index=len(order.items) + 1,
                    external_order_item_id=str(len(order.items) + 1),
                    external_offer_id=offer[:128],
                    autopart_id=shipped.id,
                    oem=part.oem_number,
                    brand=part.brand.name,
                    name=part.name,
                    actual_oem=shipped.oem_number,
                    actual_brand=shipped.brand.name,
                    actual_name=shipped.name,
                    requested_qty=ship_quantity,
                    ship_qty=ship_quantity,
                    reject_qty=0,
                    requested_price=(line["price"] / units).quantize(Decimal("0.01")),
                    status=CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK,
                    source_payload={**line["payload"], "offer_id": offer},
                )
                stock_order.items.append(StockOrderItem(
                    customer_order_item=order_item, autopart_id=shipped.id,
                    quantity=ship_quantity,
                ))
    session.add_all([order, stock_order])
    await session.flush()
    for item in stock_order.items:
        await cover_from_pricelist(session, item, warehouse_id)
    return order.id

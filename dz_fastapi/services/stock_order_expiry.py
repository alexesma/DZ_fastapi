"""Просроченные складские заказы не должны держать товар.

Заказ со склада ждёт отгрузки до 21:00 следующего рабочего дня. Дальше
отгруженные строки помечаются отгруженными, остальные снимаются с комплектации
и резерва. Клиенту ничего не отправляется: реализации не всегда привязаны к
заказу, и отказ мог бы прийти на уже уехавший товар.
"""

from collections import defaultdict

from sqlalchemy import select, update

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.inventory import (
    CustomerOrderPickLabel,
    ReserveStatus,
    ShipmentDocumentStatus,
    StockReserve,
)
from dz_fastapi.models.ozon import OzonFulfillment, OzonRecord
from dz_fastapi.models.partner import (
    STOCK_ORDER_STATUS,
    CustomerOrder,
    CustomerOrderItem,
    StockOrder,
    StockOrderItem,
)
from dz_fastapi.models.wb import WbOrder
from dz_fastapi.models.yandex import YandexOrder
from dz_fastapi.models.zzap import ZzapOrder
from dz_fastapi.services.customer_order_closing import (
    _REAL_SHIPMENT,
    _shipped_by_item,
    closing_deadline,
)
from dz_fastapi.services.wb_orders import CANCELLED_BY_WB

KEEP, SHIPPED, EXPIRED = "keep", "shipped", "expired"


async def _open_marketplace_orders(session) -> set[int]:
    """Заказы площадок, которые там не отменены: их ведёт статус площадки."""
    ozon = await session.scalars(
        select(OzonFulfillment.order_id)
        .join(OzonRecord, OzonRecord.id == OzonFulfillment.record_id)
        .where(OzonRecord.status != "cancelled")
    )
    yandex = await session.scalars(
        select(YandexOrder.customer_order_id).where(YandexOrder.status != "CANCELLED")
    )
    wb = await session.scalars(
        select(WbOrder.customer_order_id).where(
            WbOrder.supplier_status != "cancel",
            WbOrder.wb_status.is_(None) | WbOrder.wb_status.not_in(CANCELLED_BY_WB),
        )
    )
    # розницу ZZap держим, пока пользователь сам не снял её с комплектации
    zzap = await session.scalars(
        select(ZzapOrder.customer_order_id).where(ZzapOrder.released.is_(False))
    )
    return {*ozon.all(), *yandex.all(), *wb.all(), *zzap.all()} - {None}


async def close_expired_stock_orders(session, *, now=None) -> dict:
    now = now or now_moscow()
    stats = {"orders": 0, "shipped_lines": 0, "expired_lines": 0, "expired_quantity": 0}
    rows = (await session.execute(
        select(StockOrderItem, StockOrder, CustomerOrder)
        .join(StockOrder, StockOrder.id == StockOrderItem.stock_order_id)
        .outerjoin(
            CustomerOrderItem, CustomerOrderItem.id == StockOrderItem.customer_order_item_id
        )
        .outerjoin(CustomerOrder, CustomerOrder.id == CustomerOrderItem.order_id)
        .where(
            StockOrder.status.in_((STOCK_ORDER_STATUS.NEW, STOCK_ORDER_STATUS.COMPLETED)),
            StockOrder.shipment_document_id.is_(None),
        )
        .with_for_update(of=StockOrder)
    )).all()
    item_ids = sorted({
        item.customer_order_item_id for item, _, _ in rows if item.customer_order_item_id
    })
    shipped, drafted = {}, {}
    for start in range(0, len(item_ids), 5000):
        chunk = item_ids[start:start + 5000]
        shipped.update(await _shipped_by_item(session, chunk, _REAL_SHIPMENT))
        drafted.update(await _shipped_by_item(session, chunk, (ShipmentDocumentStatus.DRAFT,)))
    marketplace = await _open_marketplace_orders(session)

    orders: dict = {}
    groups = defaultdict(lambda: defaultdict(list))
    for item, stock_order, order in rows:
        orders[stock_order.id] = stock_order
        received = (order.received_at if order else None) or stock_order.created_at
        item_id = item.customer_order_item_id
        if item.supplier_receipt_item_id is not None or drafted.get(item_id):
            kind = KEEP
        elif item_id and shipped.get(item_id, 0) >= item.quantity:
            kind = SHIPPED
        elif (order and order.id in marketplace) or now < closing_deadline(received):
            kind = KEEP
        else:
            kind = EXPIRED
        groups[stock_order.id][kind].append(item)

    released: list[int] = []
    statuses = {SHIPPED: STOCK_ORDER_STATUS.DISPATCHED, EXPIRED: STOCK_ORDER_STATUS.CANCELLED}
    for stock_order_id, kinds in groups.items():
        if set(kinds) == {KEEP}:
            continue
        stock_order = orders[stock_order_id]
        stats["orders"] += 1
        stay = KEEP in kinds
        for kind in (SHIPPED, EXPIRED):
            items = kinds.get(kind)
            if not items:
                continue
            if stay:
                # Остальные строки живут дальше — эти уносим в отдельный заказ.
                part = StockOrder(
                    customer_id=stock_order.customer_id,
                    status=statuses[kind],
                    created_at=stock_order.created_at,
                )
                session.add(part)
                await session.flush()
                for item in items:
                    item.stock_order_id = part.id
            else:
                stock_order.status = statuses[kind]
                stay = True
            stats[f"{kind}_lines"] += len(items)
            released += [item.id for item in items]
            if kind == EXPIRED:
                stats["expired_quantity"] += sum(item.quantity for item in items)
    await session.flush()

    for start in range(0, len(released), 5000):
        chunk = released[start:start + 5000]
        await session.execute(
            update(StockReserve).where(
                StockReserve.stock_order_item_id.in_(chunk),
                StockReserve.status == ReserveStatus.ACTIVE,
            ).values(status=ReserveStatus.RELEASED, released_at=now)
        )
        await session.execute(
            update(CustomerOrderPickLabel).where(
                CustomerOrderPickLabel.stock_order_item_id.in_(chunk),
                CustomerOrderPickLabel.cancelled_at.is_(None),
                CustomerOrderPickLabel.picked_at.is_(None),
            ).values(cancelled_at=now)
        )
    await session.commit()
    return stats

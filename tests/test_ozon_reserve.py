from datetime import datetime, timedelta

from dz_fastapi.core.time import MOSCOW_TZ
from dz_fastapi.models.partner import (
    STOCK_ORDER_STATUS,
    CustomerOrder,
    CustomerOrderItem,
    StockOrder,
    StockOrderItem,
)
from dz_fastapi.services.ozon_auto_stock import business_days_since, unshipped_quantity


async def test_reserve_lasts_until_the_refusal_deadline(
    test_session, created_autopart, created_customers,
):
    async def order(received_at, quantity):
        customer_order = CustomerOrder(
            customer_id=created_customers[0].id, received_at=received_at,
        )
        item = CustomerOrderItem(
            order=customer_order, oem="A", brand="B", requested_qty=quantity, ship_qty=quantity,
        )
        stock_order = StockOrder(
            customer_id=created_customers[0].id, status=STOCK_ORDER_STATUS.NEW,
        )
        test_session.add_all([customer_order, item, stock_order])
        await test_session.flush()
        test_session.add(StockOrderItem(
            stock_order_id=stock_order.id, customer_order_item_id=item.id,
            autopart_id=created_autopart.id, quantity=quantity,
        ))
        await test_session.commit()

    friday = datetime(2026, 12, 18, 16, 0, tzinfo=MOSCOW_TZ)
    await order(friday - timedelta(days=30), 100)  # старый, давно отгружен
    await order(friday, 3)
    await order(friday + timedelta(days=1), 2)  # суббота

    async def reserved(moment):
        return await unshipped_quantity(test_session, created_autopart.id, now=moment)

    monday = friday + timedelta(days=3)
    assert await reserved(monday.replace(hour=20)) == 5
    assert await reserved(monday.replace(hour=21)) == 0


def test_holidays_do_not_age_the_source_pricelist():
    new_year = datetime(2026, 12, 31).date()
    assert business_days_since(new_year, datetime(2027, 1, 11).date()) == 1

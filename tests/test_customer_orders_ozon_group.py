"""Заказы Ozon — отдельная вкладка, среди оптовых и розничных их нет."""

from dz_fastapi.crud.customer_order import crud_customer_order
from dz_fastapi.models.partner import TYPE_PRICES, CustomerOrder


async def test_ozon_orders_are_their_own_group(test_session, created_customers):
    customer = created_customers[0]
    customer.type_prices = TYPE_PRICES.WHOLESALE
    test_session.add_all([
        CustomerOrder(customer_id=customer.id, order_number="OPT"),
        CustomerOrder(customer_id=customer.id, order_number="OZ", external_source="ozon"),
    ])
    await test_session.commit()

    async def numbers(group):
        rows = await crud_customer_order.list_orders(session=test_session, customer_group=group)
        return sorted(row.order_number for row in rows)

    assert await numbers("wholesale") == ["OPT"]
    assert await numbers("ozon") == ["OZ"]
    assert await numbers("retail") == []
    assert await numbers(None) == ["OPT", "OZ"]

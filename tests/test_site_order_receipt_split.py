import pytest

from dz_fastapi.models.partner import (
    ORDER_TRACKING_SOURCE,
    TYPE_ORDER_ITEM_STATUS,
    TYPE_STATUS_ORDER,
    Customer,
    Order,
    OrderItem,
    Provider,
)
from dz_fastapi.services.supplier_workflow import _match_site_order_item_for_receipt


@pytest.mark.asyncio
async def test_receipt_split_in_two_lines_matches_same_site_order(
    test_session,
):
    provider = Provider(
        name="Eurodetal",
        email_contact="e@example.com",
        email_incoming_price="e-prices@example.com",
        type_prices="Wholesale",
    )
    customer = Customer(
        name="Cust",
        email_contact="c@example.com",
        email_outgoing_price="c-out@example.com",
        type_prices="Wholesale",
    )
    test_session.add_all([provider, customer])
    await test_session.flush()
    order = Order(
        provider_id=provider.id,
        customer_id=customer.id,
        source_type=ORDER_TRACKING_SOURCE.DRAGONZAP_SEARCH.value,
        status=TYPE_STATUS_ORDER.PROCESSING,
    )
    test_session.add(order)
    await test_session.flush()
    item = OrderItem(
        order_id=order.id,
        oem_number="412505",
        brand_name="FA1",
        quantity=10,
        received_quantity=0,
        status=TYPE_ORDER_ITEM_STATUS.SENT,
    )
    test_session.add(item)
    await test_session.flush()

    reserved: dict[int, int] = {}
    first = await _match_site_order_item_for_receipt(
        test_session,
        provider_id=provider.id,
        oem_number="412505",
        brand_name="FA1",
        received_quantity=4,
        reserved_quantities=reserved,
    )
    assert first is not None and first.id == item.id
    reserved[first.id] = 4

    second = await _match_site_order_item_for_receipt(
        test_session,
        provider_id=provider.id,
        oem_number="412505",
        brand_name="FA1",
        received_quantity=6,
        reserved_quantities=reserved,
    )
    assert second is not None and second.id == item.id
    reserved[second.id] = 10

    third = await _match_site_order_item_for_receipt(
        test_session,
        provider_id=provider.id,
        oem_number="412505",
        brand_name="FA1",
        received_quantity=1,
        reserved_quantities=reserved,
    )
    assert third is None

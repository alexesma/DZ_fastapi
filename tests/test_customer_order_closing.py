from datetime import date, datetime

import pytest
from sqlalchemy import select

from dz_fastapi.core.time import MOSCOW_TZ
from dz_fastapi.models.inventory import (
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
)
from dz_fastapi.models.partner import (
    CUSTOMER_ORDER_ITEM_STATUS,
    SUPPLIER_ORDER_STATUS,
    CustomerOrder,
    CustomerOrderItem,
    SupplierOrder,
    SupplierOrderItem,
    SupplierReceipt,
    SupplierReceiptItem,
)
from dz_fastapi.services.customer_order_closing import (
    close_unfulfilled_wholesale_items,
    closing_deadline,
    next_working_day,
)


def _msk(year, month, day, hour=12):
    return datetime(year, month, day, hour, 0, tzinfo=MOSCOW_TZ)


# 2026-11-16 — понедельник
@pytest.mark.parametrize(
    "received, expected",
    [
        (_msk(2026, 11, 16), date(2026, 11, 17)),  # пн → вт
        (datetime.fromisoformat("2026-11-16T22:00:00+00:00"), date(2026, 11, 18)),
        (_msk(2026, 11, 20), date(2026, 11, 23)),  # пт → пн
        (_msk(2026, 11, 21), date(2026, 11, 23)),  # сб → пн
    ],
)
def test_closing_deadline_is_next_working_day_at_21(received, expected):
    deadline = closing_deadline(received)
    assert deadline.date() == expected
    assert deadline.hour == 21 and deadline.minute == 0


def test_next_working_day_skips_weekend():
    assert next_working_day(date(2026, 11, 20)) == date(2026, 11, 23)


async def _order(session, customer, *, received_at, ship_qty=5, item_status=None):
    order = CustomerOrder(customer_id=customer.id, received_at=received_at)
    session.add(order)
    await session.flush()
    item = CustomerOrderItem(
        order_id=order.id,
        row_index=1,
        oem="ABC1",
        brand="BR",
        requested_qty=ship_qty,
        ship_qty=ship_qty,
        status=item_status or CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER,
    )
    session.add(item)
    await session.flush()
    return order, item


async def _supplier_row(session, provider, item, *, quantity, received=0):
    supplier_order = SupplierOrder(provider_id=provider.id, status=SUPPLIER_ORDER_STATUS.SENT)
    session.add(supplier_order)
    await session.flush()
    row = SupplierOrderItem(
        supplier_order_id=supplier_order.id,
        customer_order_item_id=item.id,
        oem_number="ABC1",
        brand_name="BR",
        quantity=quantity,
        confirmed_quantity=quantity,
        received_quantity=received,
    )
    session.add(row)
    await session.flush()
    return row


async def _shipment(session, customer, item, quantity, status, autopart_id):
    doc = ShipmentDocument(
        doc_date=_msk(2026, 11, 17, 15), status=status, customer_id=customer.id
    )
    session.add(doc)
    await session.flush()
    session.add(
        ShipmentDocumentItem(
            document_id=doc.id,
            customer_order_item_id=item.id,
            quantity=quantity,
            autopart_id=autopart_id,
        )
    )
    await session.flush()


@pytest.mark.asyncio
async def test_expired_order_rejects_unreceived_and_keeps_received(
    test_session, created_customers, created_providers
):
    customer = created_customers[0]  # оптовый
    order, item = await _order(test_session, customer, received_at=_msk(2026, 11, 16))
    row = await _supplier_row(test_session, created_providers[0], item, quantity=5, received=2)
    await test_session.commit()

    stats = await close_unfulfilled_wholesale_items(test_session, now=_msk(2026, 11, 17, 21))
    await test_session.refresh(item)
    await test_session.refresh(row)

    assert stats["items_rejected"] == 1
    assert item.ship_qty == 2
    assert item.reject_qty == 3
    assert item.status == CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER
    assert item.reject_reason_code == "SUPPLIER_NOT_RECEIVED"
    assert row.confirmed_quantity == 2


@pytest.mark.asyncio
async def test_not_expired_without_shipment_is_untouched(
    test_session, created_customers, created_providers
):
    order, item = await _order(
        test_session, created_customers[0], received_at=_msk(2026, 11, 20)
    )
    await _supplier_row(test_session, created_providers[0], item, quantity=5)
    await test_session.commit()

    # пятничный заказ в пятницу вечером и в субботу не закрываем
    stats = await close_unfulfilled_wholesale_items(test_session, now=_msk(2026, 11, 20, 21))
    await test_session.refresh(item)

    assert stats["items_rejected"] == 0
    assert item.ship_qty == 5
    assert item.status == CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER


@pytest.mark.asyncio
async def test_shipment_exists_rejects_other_items_same_evening(
    test_session, created_customers, created_providers, created_autopart
):
    customer = created_customers[0]
    order, shipped_item = await _order(
        test_session, customer, received_at=_msk(2026, 11, 17, 10)
    )
    other = CustomerOrderItem(
        order_id=order.id, row_index=2, oem="XYZ", brand="BR",
        requested_qty=4, ship_qty=4, status=CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER,
    )
    test_session.add(other)
    await test_session.flush()
    await _supplier_row(test_session, created_providers[0], shipped_item, quantity=5, received=5)
    await _supplier_row(test_session, created_providers[0], other, quantity=4)
    await _shipment(test_session, customer, shipped_item, 5,
                    ShipmentDocumentStatus.IMPORTED, created_autopart.id)
    await test_session.commit()

    stats = await close_unfulfilled_wholesale_items(test_session, now=_msk(2026, 11, 17, 21))
    state = await test_session.scalar(
        select(CustomerOrder.fulfillment_state).where(CustomerOrder.id == order.id)
    )
    other_row = (await test_session.execute(
        select(CustomerOrderItem.status, CustomerOrderItem.ship_qty, CustomerOrderItem.reject_qty)
        .where(CustomerOrderItem.order_id == order.id, CustomerOrderItem.row_index == 2)
    )).one()

    assert stats["items_rejected"] == 1
    assert tuple(other_row) == (CUSTOMER_ORDER_ITEM_STATUS.REJECTED, 0, 4)
    assert state == "shipped"


@pytest.mark.asyncio
async def test_unlinked_shipment_today_postpones_closing(
    test_session, created_customers, created_providers, created_autopart
):
    customer = created_customers[0]
    order, item = await _order(test_session, customer, received_at=_msk(2026, 11, 17, 10))
    other = CustomerOrderItem(
        order_id=order.id, row_index=2, oem="XYZ", brand="BR",
        requested_qty=4, ship_qty=4, status=CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER,
    )
    test_session.add(other)
    await test_session.flush()
    await _shipment(test_session, customer, item, 5,
                    ShipmentDocumentStatus.IMPORTED, created_autopart.id)
    # реализация без привязки к строкам заказа
    test_session.add(ShipmentDocument(
        doc_date=_msk(2026, 11, 17, 16),
        status=ShipmentDocumentStatus.IMPORTED,
        customer_id=customer.id,
    ))
    await test_session.commit()

    stats = await close_unfulfilled_wholesale_items(test_session, now=_msk(2026, 11, 17, 21))
    await test_session.refresh(other)

    assert stats["skipped_for_review"] == [order.id]
    assert other.status == CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER


@pytest.mark.asyncio
async def test_retail_customer_is_closed_and_weekend_is_skipped(
    test_session, created_customers, created_providers
):
    order, item = await _order(
        test_session, created_customers[1], received_at=_msk(2026, 11, 10)
    )
    await _supplier_row(test_session, created_providers[0], item, quantity=5)
    wholesale_order, wholesale_item = await _order(
        test_session, created_customers[0], received_at=_msk(2026, 11, 10)
    )
    await test_session.commit()

    stats = await close_unfulfilled_wholesale_items(test_session, now=_msk(2026, 11, 17, 21))
    await test_session.refresh(item)
    assert item.status == CUSTOMER_ORDER_ITEM_STATUS.REJECTED
    assert set(stats["changed_order_ids"]) == {order.id, wholesale_order.id}

    weekend = await close_unfulfilled_wholesale_items(test_session, now=_msk(2026, 11, 21, 21))
    assert weekend["skipped"] == "non_working_day"


@pytest.mark.asyncio
async def test_closing_removes_unposted_receipt_lines(
    test_session, created_customers, created_providers
):
    provider = created_providers[0]
    order, item = await _order(test_session, created_customers[0], received_at=_msk(2026, 11, 16))
    row = await _supplier_row(test_session, provider, item, quantity=5)
    receipt = SupplierReceipt(provider_id=provider.id)
    test_session.add(receipt)
    await test_session.flush()
    test_session.add(SupplierReceiptItem(
        receipt_id=receipt.id,
        supplier_order_item_id=row.id,
        oem_number="ABC1",
        brand_name="BR",
        received_quantity=5,
    ))
    await test_session.commit()

    await close_unfulfilled_wholesale_items(test_session, now=_msk(2026, 11, 17, 21))

    left = (await test_session.execute(
        select(SupplierReceiptItem).where(SupplierReceiptItem.receipt_id == receipt.id)
    )).scalars().all()
    await test_session.refresh(item)
    assert left == []
    assert item.status == CUSTOMER_ORDER_ITEM_STATUS.REJECTED


@pytest.mark.asyncio
async def test_refresh_marks_shipped_and_partial(
    test_session, created_customers, created_autopart
):
    from dz_fastapi.core.time import now_moscow
    from dz_fastapi.services.customer_order_closing import refresh_open_fulfillment_states

    customer = created_customers[0]
    full, full_item = await _order(test_session, customer, received_at=now_moscow())
    part, part_item = await _order(test_session, customer, received_at=now_moscow())
    await _shipment(test_session, customer, full_item, 5,
                    ShipmentDocumentStatus.IMPORTED, created_autopart.id)
    await _shipment(test_session, customer, part_item, 2,
                    ShipmentDocumentStatus.POSTED, created_autopart.id)
    await test_session.commit()

    changed = await refresh_open_fulfillment_states(test_session)
    states = dict((await test_session.execute(
        select(CustomerOrder.id, CustomerOrder.fulfillment_state)
    )).all())

    assert changed == 2
    assert states[full.id] == "shipped"
    assert states[part.id] == "partial"


@pytest.mark.asyncio
async def test_evening_closing_answers_emex_with_reduced_quantity(
    test_session, created_customers, created_providers, monkeypatch
):
    import json

    import httpx

    from dz_fastapi.models.partner import CustomerPriceListConfig
    from dz_fastapi.services import customer_order_closing, emex, emex_orders

    customer = created_customers[0]
    price_config = CustomerPriceListConfig(
        customer_id=customer.id, name="Emex", emex_price_list_code="ABCD"
    )
    test_session.add(price_config)
    await test_session.flush()
    order, item = await _order(test_session, customer, received_at=_msk(2026, 11, 16))
    order.external_source = "emex"
    order.external_order_id = "t-1"
    order.external_payload = {
        "config_id": price_config.id,
        "remote": {
            "priceListCode": "ABCD", "orderDetailSubId": 1001, "status": "new",
            "orderedQuantity": 5, "confirmedQuantity": None,
        },
    }
    await _supplier_row(test_session, created_providers[0], item, quantity=5, received=2)
    await test_session.commit()

    sent = []

    def mock(req):
        sent.append(json.loads(req.content))
        return httpx.Response(200, json={"items": [
            {"orderDetailSubId": 1001, "confirmedQuantity": 2, "status": "confirmed"}
        ]})

    monkeypatch.setattr(
        emex_orders, "emex_client",
        lambda config_id: httpx.AsyncClient(
            base_url=emex.EMEX_URL, transport=httpx.MockTransport(mock)
        ),
    )
    monkeypatch.setenv("CUSTOMER_ORDER_AUTO_REPLY_ENABLED", "1")
    monkeypatch.setenv("CUSTOMER_ORDER_REPLY_OVERRIDE_EMAIL", "")

    await close_unfulfilled_wholesale_items(test_session, now=_msk(2026, 11, 17, 21))
    answered = await customer_order_closing.answer_emex_orders(test_session, [order.id])

    assert answered == [order.id]
    assert sent == [{"items": [{"orderDetailSubId": 1001, "quantity": 2}]}]


@pytest.mark.asyncio
async def test_emex_is_not_answered_in_test_reply_mode(
    test_session, monkeypatch
):
    from dz_fastapi.services import customer_order_closing

    monkeypatch.setenv("CUSTOMER_ORDER_AUTO_REPLY_ENABLED", "1")
    monkeypatch.setenv("CUSTOMER_ORDER_REPLY_OVERRIDE_EMAIL", "info@dragonzap.ru")
    assert await customer_order_closing.answer_emex_orders(test_session, [1]) == []

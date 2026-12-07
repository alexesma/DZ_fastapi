from datetime import date, datetime

import pytest
from pydantic import ValidationError

from dz_fastapi.services.dispatch_calendar import dispatch_plan

SLOT = dict(cutoff="13:00", ready="15:00", pickup="15:30")
RAW = {"week": {str(i): SLOT for i in range(1, 6)}}


@pytest.mark.parametrize("stamp, expected", [
    ("2026-12-07T09:59:59+00:00", "2026-12-07"),
    ("2026-12-07T10:00:00+00:00", "2026-12-08"),
    ("2026-12-11T19:00", "2026-12-14"),
    ("2026-12-12T10:00", "2026-12-14"),
])
def test_calendar(stamp, expected):
    result = dispatch_plan(RAW, datetime.fromisoformat(stamp))
    assert result["ready"].isoformat() == expected + "T15:00:00+03:00"


def test_exceptions_and_override():
    raw = dict(RAW, exceptions={"2026-12-07": None, "2026-12-12": SLOT})
    now = datetime(2026, 12, 7, 9)
    assert dispatch_plan(raw, now)["day"].day == 8
    assert dispatch_plan(raw, now, date(2026, 12, 12))["day"].day == 12
    assert dispatch_plan(None, now) is None


@pytest.mark.parametrize("week", [{}, {"8": SLOT}, {"1": dict(SLOT, ready="16:00")},
                                  {"1": dict(SLOT, ready="24:10")}])
def test_invalid_calendar(week):
    with pytest.raises(ValidationError):
        dispatch_plan({"week": week}, datetime(2026, 12, 7))


@pytest.mark.asyncio
async def test_customer_preferences_and_reschedule(
    async_client, test_session, created_customers, created_providers, created_autopart,
):
    from dz_fastapi.models.partner import (
        CustomerOrder,
        CustomerOrderItem,
        StockOrder,
        StockOrderItem,
        SupplierOrder,
        SupplierOrderItem,
        SupplierReceipt,
        SupplierReceiptItem,
    )
    from dz_fastapi.services.customer_orders import _is_customer_order_ready_for_response

    customer = created_customers[0]
    url = f"/customers/{customer.id}/"
    result = await async_client.patch(url, json={
        "name": customer.name, "dispatch_calendar": RAW, "order_reply_mode": "received",
    })
    assert result.status_code == 200, result.text
    saved = (await async_client.get(url)).json()
    assert saved["dispatch_calendar"]["week"] == RAW["week"]
    assert saved["order_reply_mode"] == "received"
    order = CustomerOrder(
        customer_id=customer.id, status="PROCESSED", order_number="CAL-01",
        received_at=datetime.fromisoformat("2026-12-07T09:00:00+03:00"),
        items=[CustomerOrderItem(
            brand="TEST", oem="123", requested_qty=4, ship_qty=4,
            status="SUPPLIER", autopart_id=created_autopart.id,
        )],
    )
    supplier = SupplierOrder(provider_id=created_providers[0].id)
    test_session.add_all([order, supplier])
    await test_session.flush()
    line = SupplierOrderItem(
        supplier_order_id=supplier.id, customer_order_item_id=order.items[0].id,
        quantity=4, confirmed_quantity=4, received_quantity=2,
    )
    test_session.add(line)
    await test_session.commit()
    check = _is_customer_order_ready_for_response
    assert not await check(test_session, order)
    line.received_quantity = 4
    receipt = SupplierReceipt(provider_id=created_providers[0].id)
    stock = StockOrder(customer_id=customer.id)
    test_session.add_all([receipt, stock])
    await test_session.flush()
    received = SupplierReceiptItem(
        receipt_id=receipt.id, customer_order_item_id=order.items[0].id,
        autopart_id=created_autopart.id, received_quantity=4,
    )
    test_session.add(received)
    await test_session.flush()
    pick = StockOrderItem(
        stock_order_id=stock.id, supplier_receipt_item_id=received.id,
        autopart_id=created_autopart.id, quantity=4, picked_quantity=2,
    )
    test_session.add(pick)
    await test_session.flush()
    assert not await check(test_session, order)
    receipt.posted_at = order.received_at
    await test_session.flush()
    assert not await check(test_session, order)
    pick.picked_quantity = 4
    await test_session.flush()
    assert await check(test_session, order)
    customer.order_reply_mode = "manual"
    await test_session.commit()
    assert not await check(test_session, order)
    endpoint = f"/customer-orders/assembly/dispatch/{order.id}"
    body = {"current_day": "2026-12-07", "action": "next"}
    moved = await async_client.post(endpoint, json=body)
    assert moved.status_code == 200, moved.text
    assert moved.json()["manual"]
    assert (await async_client.post(endpoint, json=body)).status_code == 409
    reset = await async_client.post(endpoint, json={
        "current_day": moved.json()["day"], "action": "reset",
    })
    assert reset.json()["day"] == "2026-12-07"


@pytest.mark.asyncio
@pytest.mark.parametrize("override", ["", "test@example.org", "failure@example.org"])
async def test_reply_once_from_actual_quantities(
    test_session, created_customers, created_providers, monkeypatch, tmp_path, override,
):
    import asyncio
    from unittest.mock import AsyncMock

    from sqlalchemy.ext.asyncio import AsyncSession

    from dz_fastapi.models.partner import (
        CustomerOrder,
        CustomerOrderConfig,
        CustomerOrderItem,
        SupplierOrder,
        SupplierOrderItem,
    )
    from dz_fastapi.services import customer_orders as service

    db = test_session
    customer = created_customers[0]
    config = CustomerOrderConfig(customer_id=customer.id, oem_col=0, brand_col=1, qty_col=2)
    db.add(config)
    await db.flush()
    order = CustomerOrder(
        customer_id=customer.id, order_config_id=config.id, status="PROCESSED",
        source_filename="order.csv", source_email="buyer@example.org",
        items=[CustomerOrderItem(
            brand="TEST", oem="A", requested_qty=4, ship_qty=4, row_index=0, status="SUPPLIER",
        )],
    )
    supplier = SupplierOrder(provider_id=created_providers[0].id, status="SENT")
    db.add_all([order, supplier])
    await db.flush()
    db.add(SupplierOrderItem(
        supplier_order_id=supplier.id, customer_order_item_id=order.items[0].id,
        quantity=4, confirmed_quantity=2, received_quantity=0,
    ))
    await db.commit()
    monkeypatch.setenv("CUSTOMER_ORDER_REPLY_OVERRIDE_EMAIL", override)
    monkeypatch.setenv("CUSTOMER_ORDER_AUTO_REPLY_ENABLED", "true")
    monkeypatch.setattr(service, "ORDERS_RESPONSE_DIR", str(tmp_path))
    monkeypatch.setattr(service, "_load_order_source_file", AsyncMock(return_value=b"A,TEST,4\n"))
    fail = override == "failure@example.org"
    send = AsyncMock(side_effect=TimeoutError("mail timeout") if fail else None)
    monkeypatch.setattr(service, "_send_email_attachment_async", send)
    monkeypatch.setattr(service, "_get_out_account", AsyncMock(return_value=None))

    async def finalize():
        async with AsyncSession(db.bind, expire_on_commit=False) as other:
            return await service.try_finalize_customer_order_response(other, order_id=order.id)

    results = await asyncio.gather(finalize(), finalize())
    assert sum(results) == (0 if fail else 1)
    assert not await service.try_finalize_customer_order_response(db, order_id=order.id)
    send.assert_awaited_once()
    assert send.await_args.args[3].strip() == b"A,TEST,2"
    assert order.items[0].ship_qty == 4
    assert order.reply_state == ("failed" if fail else "test" if override else "sent")

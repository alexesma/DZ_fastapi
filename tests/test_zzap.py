"""ZZap: загрузка розничных заказов, комплектация и статус."""

from datetime import timedelta

from sqlalchemy import select

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.inventory import StockByLocation, Warehouse
from dz_fastapi.models.partner import TYPE_PRICES, CustomerOrder, StockOrder
from dz_fastapi.services import zzap
from dz_fastapi.services.stock_order_expiry import close_expired_stock_orders


async def test_retail_order_is_taken_to_assembly(
    async_client, monkeypatch, test_session, created_customers, created_autopart,
    created_storage, created_brand,
):
    calls = []
    order = {
        "code_order": 1234567176, "partnumber": created_autopart.oem_number,
        "class_man": created_brand.name, "qty_order": "2", "price_orig": 3100,
        "code_track": 1, "class_track": "В обработке", "client_name": "Buyer",
        "create_date": "2026-12-28T00:05:25Z",
    }

    async def request(key, method, path, *, params=None, body=None):
        calls.append((method, path, body))
        if path == "/orders/status":
            return {"result": {"data": [
                {"code_track": 1, "class_track": "В обработке", "sort_order": 1},
                {"code_track": 5, "class_track": "Готов", "sort_order": 2},
            ]}}
        if path == "/orders/seller":
            return {"result": {"data": [order]}}
        return {"success": True}

    monkeypatch.setattr(zzap, "request", request)
    warehouse = Warehouse(name="ZZap")
    test_session.add(warehouse)
    await test_session.flush()
    created_storage.warehouse_id = warehouse.id
    test_session.add(StockByLocation(
        autopart_id=created_autopart.id, storage_location_id=created_storage.id, quantity=5,
    ))
    customer = created_customers[0]
    customer.type_prices = TYPE_PRICES.WHOLESALE
    await test_session.commit()
    customer_id, warehouse_id = customer.id, warehouse.id

    assert (await async_client.put("/zzap/key", json={"key": "zzap-secret-key"})).json() == {
        "saved": True
    }
    settings = {"customer_id": customer_id, "warehouse_id": warehouse_id}
    # оптового контрагента не принимаем
    assert (await async_client.put("/zzap/settings", json=settings)).status_code == 422
    customer.type_prices = TYPE_PRICES.RETAIL
    await test_session.commit()
    assert (await async_client.put("/zzap/settings", json=settings)).status_code == 200

    assert (await async_client.post("/zzap/sync")).json() == {
        "loaded": 1, "new": 1, "taken": 1
    }
    assert (await async_client.post("/zzap/sync")).json() == {
        "loaded": 1, "new": 0, "taken": 0
    }
    assert (await async_client.post("/zzap/orders/1234567176/take")).status_code == 409
    created = (await test_session.scalars(select(CustomerOrder))).one()
    assert (created.external_source, created.order_number) == ("zzap", "1234567176")
    assert (await test_session.scalars(select(StockOrder))).one().customer_id == customer_id

    response = await async_client.post(
        "/zzap/orders/1234567176/status", json={"code_track": 5, "comment": "Ждём"}
    )
    assert response.json() == {"status": "Готов"}, response.text
    assert ("POST", "/orders/1234567176/status",
            {"code_track": 5, "response": "Ждём"}) in calls
    # резерв живёт до конца следующего рабочего дня, как у остальных
    assert (await close_expired_stock_orders(test_session))["orders"] == 0
    later = now_moscow() + timedelta(days=30)
    assert (await close_expired_stock_orders(test_session, now=later))["expired_quantity"] == 2

    # выполненный на ZZap заказ в комплектацию не попадает
    order.update(code_order=1234567177, code_track=11)
    assert (await async_client.post("/zzap/sync")).json()["taken"] == 0

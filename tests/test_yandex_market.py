"""Яндекс Маркет: токен, загрузка заказа в сборку и статусы."""

import pytest
from sqlalchemy import select

from dz_fastapi.models.inventory import StockByLocation, Warehouse
from dz_fastapi.models.ozon import OzonOfferLink
from dz_fastapi.models.partner import STOCK_ORDER_STATUS, CustomerOrder, StockOrder, StockOrderItem
from dz_fastapi.services import yandex_market

ORDER = {
    "orderId": 555, "campaignId": 10, "programType": "FBS", "status": "PROCESSING",
    "substatus": "STARTED", "creationDate": "2026-12-22T10:00:00+03:00",
    "items": [{
        "id": 7, "offerId": "YA-1", "offerName": "Деталь", "count": 2,
        "prices": {"payment": {"value": 500}, "subsidy": {"value": 100}},
    }],
    "delivery": {"shipment": {"id": 3, "shipmentDate": "2026-12-23"}},
}


@pytest.fixture
def market(monkeypatch):
    calls, orders = [], [dict(ORDER)]

    async def request(key, method, path, *, params=None, body=None):
        calls.append((method, path, body))
        if path == "v2/campaigns":
            return {"campaigns": [{
                "id": 10, "domain": "shop", "placementType": "FBS", "business": {"id": 1},
            }]}
        if path == "v1/businesses/1/orders":
            return {"orders": orders}
        return {"status": "OK"}

    monkeypatch.setattr(yandex_market, "request", request)
    return calls, orders


async def test_order_goes_to_assembly_and_is_confirmed(
    async_client, market, test_session, created_customers, created_autopart, created_storage,
):
    calls, orders = market
    warehouse = Warehouse(name="Yandex")
    test_session.add(warehouse)
    await test_session.flush()
    created_storage.warehouse_id = warehouse.id
    test_session.add(StockByLocation(
        autopart_id=created_autopart.id, storage_location_id=created_storage.id, quantity=5,
    ))
    await test_session.commit()
    part_id, customer_id, warehouse_id = created_autopart.id, created_customers[0].id, warehouse.id

    response = await async_client.put("/yandex/key", json={"key": "ACMA:secret-token"})
    assert response.status_code == 200, response.text
    assert (await async_client.put("/yandex/settings", json={
        "customer_id": customer_id, "warehouse_id": warehouse_id,
    })).status_code == 200

    # незнакомый артикул не создаёт заказ, пока его не сопоставят
    assert (await async_client.post("/yandex/sync")).json() == {
        "loaded": 1, "created": 0, "failed": 1,
    }
    assert "YA-1" in (await async_client.get("/yandex/orders")).json()["items"][0]["error"]
    assert (await async_client.put(
        "/yandex/offers", json={"offer_id": "YA-1", "autopart_id": part_id},
    )).status_code == 200
    assert (await async_client.post("/yandex/sync")).json()["created"] == 1
    assert (await async_client.post("/yandex/sync")).json()["created"] == 0

    order = (await test_session.scalars(select(CustomerOrder))).one()
    assert (order.external_source, order.order_number) == ("yandex", "555")
    line = (await test_session.scalars(select(StockOrderItem))).one()
    assert (line.autopart_id, line.quantity) == (part_id, 2)
    assert (await test_session.scalars(select(OzonOfferLink))).one().account_id == "yandex:1"
    row = (await async_client.get("/yandex/orders")).json()["items"][0]
    assert (row["items"][0]["price"], row["picked"], row["error"]) == (300.0, False, None)

    response = await async_client.post("/yandex/orders/555/ready")
    assert response.status_code == 200, response.text
    assert calls[-2][2] == {"boxes": [{"items": [{"id": 7, "fullCount": 2}]}]}
    assert calls[-1][2] == {"order": {"status": "PROCESSING", "substatus": "READY_TO_SHIP"}}
    assert (await async_client.post("/yandex/orders/555/delivered")).status_code == 409

    orders[0] = {**ORDER, "status": "CANCELLED", "substatus": "USER_CHANGED_MIND"}
    await async_client.post("/yandex/sync")
    await test_session.refresh(order)
    assert order.deleted_at is not None
    stock_order = (await test_session.scalars(select(StockOrder))).one()
    await test_session.refresh(stock_order)
    assert stock_order.status == STOCK_ORDER_STATUS.ERROR

"""Яндекс Маркет: токен, загрузка заказа в сборку и статусы."""

import pytest
from sqlalchemy import select

from dz_fastapi.models.inventory import (
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
    StockByLocation,
    Warehouse,
)
from dz_fastapi.models.ozon import OzonOfferLink
from dz_fastapi.models.partner import STOCK_ORDER_STATUS, CustomerOrder, StockOrder, StockOrderItem
from dz_fastapi.models.user import User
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


async def test_offers_stock_and_prices(
    async_client, market, test_session, created_autopart, created_storage, monkeypatch,
):
    calls, _ = market
    sent = []
    base = yandex_market.request

    async def request(key, method, path, *, params=None, body=None):
        if path == "v2/businesses/1/offer-mappings":
            return {"result": {"offerMappings": [
                {"offer": {"offerId": "YA-1", "name": "Деталь", "basicPrice": {"value": 900}}},
                {"offer": {"offerId": "YA-2", "name": "Чужая"}},
            ]}}
        if path == "v3/businesses/1/warehouses":
            return {"result": {"warehouses": [{"id": 77, "campaignId": 10}]}}
        if path.endswith(("stocks/update", "offer-prices/update")):
            sent.append((path, body))
            return {"status": "OK", "result": {}}
        return await base(key, method, path, params=params, body=body)

    monkeypatch.setattr(yandex_market, "request", request)
    warehouse = Warehouse(name="Yandex")
    test_session.add(warehouse)
    await test_session.flush()
    created_storage.warehouse_id = warehouse.id
    test_session.add(StockByLocation(
        autopart_id=created_autopart.id, storage_location_id=created_storage.id, quantity=5,
    ))
    created_autopart.wholesale_price = 250
    await test_session.commit()
    part_id, warehouse_id = created_autopart.id, warehouse.id

    await async_client.put("/yandex/key", json={"key": "ACMA:secret-token"})
    assert (await async_client.post("/yandex/offers/load")).json() == {"loaded": 2, "linked": 0}
    await async_client.put("/yandex/offers", json={"offer_id": "YA-1", "autopart_id": part_id})
    # без выбранного источника ничего не отправляем
    assert (await async_client.post("/yandex/stocks/send")).status_code == 502
    settings_row = await yandex_market.get_settings(test_session)
    settings_row.warehouse_id = warehouse_id
    await test_session.commit()
    assert (await async_client.put(
        "/yandex/stock-settings", json={"mode": "warehouse"}
    )).status_code == 200

    rows = (await async_client.get("/yandex/offers")).json()["items"]
    assert (rows[0]["stock"], rows[0]["our_price"], rows[0]["market_price"]) == (5, 250.0, 900.0)
    assert rows[1]["part"] is None and rows[1]["stock"] is None

    result = (await async_client.post("/yandex/stocks/send")).json()
    assert (result["sent"], result["rejected"]) == (1, 0)
    assert sent[-1][1] == {"offers": [{"offerId": "YA-1", "count": 5, "partnerWarehouseId": 77}]}

    response = await async_client.post(
        "/yandex/prices", json={"items": [{"offer_id": "YA-1", "price": 990}]}
    )
    assert response.json() == {"sent": 1, "rejected": 0}
    assert sent[-1][1] == {"offers": [
        {"offerId": "YA-1", "price": {"value": 990, "currencyId": "RUR"}},
    ]}
    assert calls


async def test_money_returns_and_reports(async_client, market, monkeypatch):
    base = yandex_market.request

    async def request(key, method, path, *, params=None, body=None):
        if path == "v2/campaigns/10/stats/orders":
            return {"result": {"orders": [
                {
                    "id": 1, "creationDate": "2026-12-01", "status": "DELIVERED",
                    "items": [{"shopSku": "YA-1", "count": 1, "prices": [
                        {"type": "BUYER", "total": 900}, {"type": "MARKETPLACE", "total": 100},
                    ]}],
                    "commissions": [{"type": "FEE", "actual": 150}],
                    "payments": [{"type": "PAYMENT", "total": 850}],
                },
                {
                    "id": 2, "creationDate": "2026-12-02", "status": "CANCELLED_IN_DELIVERY",
                    "items": [{"shopSku": "YA-1", "count": 1, "prices": [{"total": 500}]}],
                    "commissions": [{"type": "SORTING", "actual": 45}],
                },
            ]}}
        if path == "v2/campaigns/10/returns":
            return {"result": {"returns": [{
                "id": 5, "orderId": 2, "returnType": "UNREDEEMED", "items": [
                    {"shopSku": "YA-1", "count": 1},
                ],
                "logisticPickupPoint": {"name": "Пункт", "address": {"city": "Москва"}},
            }]}}
        if path == "v2/reports/united-netting/generate":
            return {"result": {"reportId": "r-1"}}
        if path == "v3/businesses/1/reports/info":
            return {"result": {"reports": [
                {"reportId": "r-1", "report": {"status": "DONE", "file": "https://x/r.zip"}},
            ]}}
        return await base(key, method, path, params=params, body=body)

    monkeypatch.setattr(yandex_market, "request", request)
    await async_client.put("/yandex/key", json={"key": "ACMA:secret-token"})
    period = {"date_from": "2026-12-01", "date_to": "2026-12-22"}

    rows = (await async_client.get("/yandex/money", params=period)).json()["items"]
    assert [(row["order_id"], row["state"], row["net"]) for row in rows] == [
        (2, "debt", -45.0), (1, "accrued", 850.0),
    ]
    assert rows[1]["paid"] == 850.0 and rows[1]["fees"][0]["name"] == "Размещение товара"
    returned = (await async_client.get("/yandex/returns", params=period)).json()["items"]
    assert (returned[0]["order_id"], returned[0]["point"]) == (2, "Пункт, Москва")
    report = await async_client.post("/yandex/reports", json={"kind": "united-netting", **period})
    assert report.json() == {"report_id": "r-1"}
    assert (await async_client.get("/yandex/reports/r-1")).json()["file"] == "https://x/r.zip"


async def test_batch_print_posts_realization_and_not_found(
    async_client, market, test_session, created_customers, created_autopart, created_storage,
):
    calls, orders = market
    test_session.add(User(id=1, email="yandex@example.com", password_hash="test"))
    warehouse = Warehouse(name="Yandex")
    test_session.add(warehouse)
    await test_session.flush()
    created_storage.warehouse_id = warehouse.id
    test_session.add(StockByLocation(
        autopart_id=created_autopart.id, storage_location_id=created_storage.id, quantity=10,
    ))
    created_autopart.wholesale_price = 100
    await test_session.commit()
    part_id, customer_id, warehouse_id = created_autopart.id, created_customers[0].id, warehouse.id
    orders.append({**ORDER, "orderId": 556})
    await async_client.put("/yandex/key", json={"key": "ACMA:secret-token"})
    await async_client.put("/yandex/settings", json={
        "customer_id": customer_id, "warehouse_id": warehouse_id,
    })
    await async_client.put("/yandex/offers", json={"offer_id": "YA-1", "autopart_id": part_id})
    assert (await async_client.post("/yandex/sync")).json()["created"] == 2

    batch = (await async_client.get("/yandex/batch")).json()
    assert [(row["total"], row["picked"]) for row in batch["items"]] == [(4, 0)]
    assert len(batch["sheet"]) == 2
    listed = (await async_client.get(
        "/customer-orders/", params={"customer_group": "ozon"}
    )).json()
    assert "555" in str(listed) and "556" in str(listed)

    result = (await async_client.post("/yandex/batch/print")).json()
    assert (result["count"], result["problems"]) == (2, []), result
    run = (await async_client.get(f"/yandex/batch/runs/{result['document_id']}")).json()
    assert {row["posting_number"] for row in run["sheet"]} == {"555", "556"}
    assert run["sheet"][0]["assembled"] is True
    assert [call for call in calls if call[1].endswith("/status")]
    assert (await async_client.get("/yandex/batch")).json()["items"] == []

    response = await async_client.post("/yandex/batch/orders/556/not-found")
    assert response.status_code == 200, response.text
    lines = (await test_session.scalars(
        select(ShipmentDocumentItem)
        .where(ShipmentDocumentItem.document_id == result["document_id"])
    )).all()
    assert sum(line.quantity for line in lines) == 2

    orders[:] = [{**ORDER, "status": "DELIVERY", "substatus": None}]
    await async_client.post("/yandex/sync")
    document = await test_session.get(ShipmentDocument, result["document_id"])
    await test_session.refresh(document)
    assert document.status == ShipmentDocumentStatus.POSTED


async def test_order_shipped_from_market_cabinet_is_written_off(
    async_client, market, test_session, created_customers, created_autopart, created_storage,
):
    _, orders = market
    warehouse = Warehouse(name="Yandex")
    test_session.add(warehouse)
    await test_session.flush()
    created_storage.warehouse_id = warehouse.id
    test_session.add(StockByLocation(
        autopart_id=created_autopart.id, storage_location_id=created_storage.id, quantity=3,
    ))
    await test_session.commit()
    part_id, customer_id, warehouse_id = created_autopart.id, created_customers[0].id, warehouse.id
    orders.append({**ORDER, "orderId": 556})
    await async_client.put("/yandex/key", json={"key": "ACMA:secret-token"})
    await async_client.put("/yandex/settings", json={
        "customer_id": customer_id, "warehouse_id": warehouse_id,
    })
    await async_client.put("/yandex/offers", json={"offer_id": "YA-1", "autopart_id": part_id})
    assert (await async_client.post("/yandex/sync")).json()["created"] == 2

    # оба отправлены из кабинета, а остатка хватает только на один
    orders[:] = [
        {**order, "status": "DELIVERY", "substatus": None} for order in orders
    ]
    for _ in range(2):
        assert (await async_client.post("/yandex/sync")).status_code == 200
        test_session.expire_all()
        document = (await test_session.scalars(select(ShipmentDocument))).one()
        assert document.status == ShipmentDocumentStatus.POSTED
        stock = (await test_session.scalars(select(StockByLocation.quantity))).all()
        assert sum(stock) == 1

    page = (await async_client.get(
        "/customer-orders/summary-page", params={"customer_group": "ozon"}
    )).json()
    labels = {row["order_number"]: row["marketplace_state"]["label"] for row in page["items"]}
    assert labels == {"555": "Отправлен", "556": "Отправлен · не списан"}

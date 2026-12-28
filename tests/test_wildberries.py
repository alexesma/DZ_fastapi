"""Wildberries FBS: загрузка, сборка сканером, поставка и код маркировки."""

from types import SimpleNamespace

import pytest
from sqlalchemy import select

from dz_fastapi.models.inventory import (
    MarkingCodeStatus,
    ProductMarkingCode,
    ShipmentDocument,
    ShipmentDocumentStatus,
    StockByLocation,
    Warehouse,
)
from dz_fastapi.models.partner import CustomerOrder
from dz_fastapi.models.user import User
from dz_fastapi.services import wb_market

ORDER = {
    "id": 901, "article": "HAVALWBTEST1", "nmId": 11, "createdAt": "2026-12-22T08:00:00Z",
    "convertedPrice": 150000, "warehouseId": 5, "cargoType": 1, "requiredMeta": [],
}


@pytest.fixture
def wildberries(monkeypatch):
    """Подменяет WB: состояние заданий и поставки хранится здесь."""
    state = SimpleNamespace(calls=[], status={}, orders=[ORDER], supply_done=False)

    async def request(key, method, url, *, params=None, body=None):
        path = url.split(".ru", 1)[1]
        state.calls.append((method, path, body))
        if path == "/api/v1/seller-info":
            return {"name": "ООО Тест", "sid": "abc"}
        if path == "/api/v3/orders/new":
            return {"orders": [o for o in state.orders if o["id"] not in state.status]}
        if path == "/api/v3/orders":
            return {"orders": state.orders, "next": 0}
        if path == "/api/v3/orders/status":
            return {"orders": [{
                "id": wanted, "supplierStatus": state.status.get(wanted, "new"),
                "wbStatus": "waiting",
            } for wanted in body["orders"]]}
        if path == "/content/v2/get/cards/list":
            return {"cards": [], "cursor": {}}
        if path == "/api/v3/supplies":
            return {"id": "WB-GI-1"}
        if path == "/api/v3/supplies/WB-GI-1":
            return {"id": "WB-GI-1", "name": "DZ", "done": state.supply_done}
        if path.endswith("/WB-GI-1/orders"):
            for wanted in body["orders"]:
                state.status[wanted] = "confirm"
            return {}
        if path == "/api/v3/orders/stickers":
            return {"stickers": [
                {"orderId": wanted, "partA": "231648", "partB": "9753", "file": "cGln"}
                for wanted in body["orders"]
            ]}
        return {}

    monkeypatch.setattr(wb_market, "request", request)
    return state


async def prepare(client, session, customer, autopart, storage) -> int:
    session.add(User(id=1, email="wb@example.com", password_hash="test"))
    warehouse = Warehouse(name="WB")
    session.add(warehouse)
    await session.flush()
    storage.warehouse_id = warehouse.id
    session.add(StockByLocation(
        autopart_id=autopart.id, storage_location_id=storage.id, quantity=5,
    ))
    autopart.wholesale_price = 100
    await session.commit()
    part_id, customer_id, warehouse_id = autopart.id, customer.id, warehouse.id
    response = await client.put("/wb/key", json={"key": "wb-secret-token"})
    assert response.json() == {"seller_name": "ООО Тест"}, response.text
    await client.put("/wb/settings", json={
        "customer_id": customer_id, "warehouse_id": warehouse_id,
    })
    await client.put("/wb/offers", json={"article": "HAVALWBTEST1", "autopart_id": part_id})
    response = await client.post("/wb/sync")
    assert response.json() == {"loaded": 1, "created": 1, "failed": 0}, response.text
    return warehouse_id


async def test_scan_supply_and_delivery(
    async_client, wildberries, test_session, created_customers, created_autopart, created_storage,
):
    await prepare(async_client, test_session, created_customers[0], created_autopart,
                  created_storage)
    part_id = created_autopart.id
    order = (await test_session.scalars(select(CustomerOrder))).one()
    assert (order.external_source, order.order_number) == ("wildberries", "901")

    result = (await async_client.post("/wb/batch/scan", json={"autopart_id": part_id})).json()
    assert (result["packed"], result["warning"]) == (True, None), result
    assert wildberries.status == {901: "confirm"}
    row = (await async_client.get("/wb/orders")).json()["items"][0]
    assert (row["supply_id"], row["sticker"], row["price"]) == ("WB-GI-1", "231648 9753", 1500.0)
    assert (await async_client.get("/wb/batch")).json()["awaiting"] == []

    assert (await async_client.get("/wb/supplies")).json()[0]["done"] is False
    response = await async_client.put(
        "/wb/supplies/WB-GI-1/shipping", json={"point_id": 7, "date": "2026-12-23"}
    )
    assert response.status_code == 200, response.text
    assert (await async_client.post("/wb/supplies/WB-GI-1/deliver")).status_code == 200
    document = (await test_session.scalars(select(ShipmentDocument))).one()
    await test_session.refresh(document)
    assert document.status == ShipmentDocumentStatus.POSTED


async def test_marked_goods_wait_for_the_code(
    async_client, wildberries, test_session, created_customers, created_autopart, created_storage,
):
    wildberries.orders[:] = [{**ORDER, "requiredMeta": ["sgtin"]}]
    warehouse_id = await prepare(
        async_client, test_session, created_customers[0], created_autopart, created_storage,
    )
    part_id = created_autopart.id
    ki = "010460000000000121ABCDEF1234567"
    test_session.add(ProductMarkingCode(
        code=ki, status=MarkingCodeStatus.IN_STOCK, autopart_id=part_id,
        warehouse_id=warehouse_id,
    ))
    await test_session.commit()

    # без кода в общий запуск и на площадку не уходит
    printed = (await async_client.post("/wb/batch/print")).json()
    assert printed["count"] == 0 and "сканером" in printed["problems"][0]["reason"]
    result = (await async_client.post("/wb/batch/scan", json={"autopart_id": part_id})).json()
    assert result["packed"] and "0 из 1" in result["warning"], result
    assert wildberries.status == {}
    waiting = (await async_client.get("/wb/batch")).json()["awaiting"]
    assert [(row["posting_number"], row["need"], row["have"]) for row in waiting] == [("901", 1, 0)]

    full = f"{ki}\x1d91EE12\x1d92" + "a" * 44
    response = await async_client.post("/wb/batch/scan", json={"code": full})
    assert response.json()["warning"] is None, response.text
    sent = [body for _, path, body in wildberries.calls if path.endswith("/meta/sgtin")]
    assert sent == [{"sgtins": [full]}]
    assert (await async_client.get("/wb/batch")).json()["awaiting"] == []


async def test_offers_stocks_and_prices(
    async_client, wildberries, monkeypatch, test_session, created_customers, created_autopart,
    created_storage,
):
    base = wb_market.request

    async def request(key, method, url, *, params=None, body=None):
        path = url.split(".ru", 1)[1]
        if path == "/content/v2/get/cards/list":
            return {"cursor": {}, "cards": [{
                "nmID": 11, "vendorCode": "HAVALWBTEST1", "title": "Фильтр",
                "sizes": [{"chrtID": 111, "techSize": "0", "skus": ["2000000001"]}],
            }]}
        if path == "/api/v2/list/goods/filter":
            return {"data": {"listGoods": [{
                "nmID": 11, "discount": 10, "sizes": [{"sizeID": 111, "price": 2000}],
            }]}}
        result = await base(key, method, url, params=params, body=body)
        if path == "/api/v2/upload/task":
            return {"data": {"id": 55}}
        return result

    monkeypatch.setattr(wb_market, "request", request)
    await prepare(async_client, test_session, created_customers[0], created_autopart,
                  created_storage)
    response = await async_client.post("/wb/offers/load")
    assert response.json() == {"loaded": 1, "linked": 1, "warning": None}, response.text
    # склад WB ещё не выбран
    assert (await async_client.post("/wb/stocks/send")).status_code == 502
    response = await async_client.put(
        "/wb/stock-settings", json={"warehouse_id": 77, "mode": "warehouse"}
    )
    assert response.status_code == 200, response.text
    row = (await async_client.get("/wb/offers")).json()["items"][0]
    assert (row["price"], row["discount"], row["sent_stock"]) == (2000.0, 10, None), row
    result = (await async_client.post("/wb/stocks/send")).json()
    assert result["sent"] == 1, result
    sent = [body for _, path, body in wildberries.calls if path == "/api/v3/stocks/77"]
    row = (await async_client.get("/wb/offers")).json()["items"][0]
    assert sent == [{"stocks": [{"chrtId": 111, "amount": row["sent_stock"]}]}]

    response = await async_client.post("/wb/prices", json={"items": [{"nm_id": 11, "price": 990}]})
    assert response.json() == {"task_id": 55, "sent": 1}, response.text
    assert (await async_client.post(
        "/wb/prices", json={"items": [{"nm_id": 12, "price": 990}]}
    )).status_code == 409


async def test_returns_reviews_and_money(async_client, wildberries, monkeypatch):
    base = wb_market.request

    async def request(key, method, url, *, params=None, body=None):
        path = url.split(".ru", 1)[1]
        result = await base(key, method, url, params=params, body=body)
        if path == "/api/v1/claims":
            return {"claims": [{"id": "c-1", "actions": ["approve1", "rejectcustom"]}]}
        if path == "/api/v1/feedbacks":
            return {"data": {"feedbacks": [{"id": "f-1", "text": "Ок", "pros": "Цена"}]}}
        if path.endswith("/sales-reports/detailed"):
            return [
                {"docTypeName": "Продажа", "sellerOperName": "Продажа", "forPay": "900",
                 "retailAmount": "1000"},
                {"docTypeName": "Возврат", "sellerOperName": "Возврат", "forPay": "90",
                 "retailAmount": "100"},
                {"sellerOperName": "Логистика", "deliveryService": "50"},
            ]
        return result

    monkeypatch.setattr(wb_market, "request", request)
    await async_client.put("/wb/key", json={"key": "wb-secret-token"})

    assert (await async_client.get("/wb/returns")).json()[0]["actions"][0] == "approve1"
    assert (await async_client.post(
        "/wb/returns/answer", json={"id": "c-1", "action": "rejectcustom", "comment": "нет"}
    )).status_code == 422
    assert (await async_client.post(
        "/wb/returns/answer", json={"id": "c-1", "action": "approve1"}
    )).status_code == 200
    assert (await async_client.get("/wb/reviews")).json()[0]["text"] == "Ок\nПлюсы: Цена"
    assert (await async_client.post(
        "/wb/reviews/answer", json={"kind": "questions", "id": "q-1", "text": "Да"}
    )).status_code == 200
    assert ("PATCH", "/api/v1/questions",
            {"id": "q-1", "answer": {"text": "Да"}, "state": "wbRu"}) in wildberries.calls
    total = (await async_client.get(
        "/wb/money", params={"date_from": "2026-12-01", "date_to": "2026-12-20"}
    )).json()["total"]
    assert (total["for_pay"], total["logistics"], total["result"]) == (810.0, 50.0, 760.0)

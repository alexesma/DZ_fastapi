import httpx
import pytest
from sqlalchemy import select

from dz_fastapi.models.partner import SupplierOrder, SupplierOrderItem
from dz_fastapi.models.settings import ApiServiceSetting
from dz_fastapi.services import tiss, tiss_orders
from dz_fastapi.services.customer_orders import send_supplier_orders


@pytest.fixture
def tiss_reply(monkeypatch):
    original = httpx.AsyncClient

    def configure(status, body):
        def send(request):
            assert request.url.host == "api.tiss.ru"
            assert request.headers["X-External-Api-Key"] == "test-key-1234"
            return httpx.Response(status, json=body)

        monkeypatch.setattr(
            httpx, "AsyncClient",
            lambda **kwargs: original(transport=httpx.MockTransport(send), **kwargs),
        )

    return configure


async def test_business_errors_are_readable(tiss_reply):
    tiss_reply(200, {"isSuccess": False, "errors": [{
        "code": "VALIDATION_ERROR",
        "message": "ValidationExceptions--product-price-does-not-match-with-product-offers",
    }]})
    with pytest.raises(tiss.TissError, match="Цена изменилась"):
        await tiss.create_order("test-key-1234", {})


async def test_empty_order_period_is_an_empty_list(tiss_reply):
    tiss_reply(200, {"isSuccess": False, "errors": [{"code": "ORDERS_NOT_FOUND"}]})
    assert await tiss.orders("test-key-1234", 30) == []


async def test_missing_key_is_reported():
    with pytest.raises(tiss.TissError, match="Не задан ключ"):
        await tiss.products("", "BP-1234")


async def test_key_is_stored_encrypted_only_when_accepted(tiss_reply, test_session):
    tiss_reply(401, None)
    with pytest.raises(tiss.TissError, match="не принял"):
        await tiss.save_key(test_session, "test-key-1234")
    assert await tiss.load_key(test_session) is None

    tiss_reply(200, {"isSuccess": True, "data": {"items": []}})
    await tiss.save_key(test_session, "test-key-1234")
    await tiss.save_key(test_session, "test-key-1234")
    assert await tiss.load_key(test_session) == "test-key-1234"
    stored = (await test_session.scalars(select(ApiServiceSetting.secret))).all()
    assert len(stored) == 1 and "test-key" not in stored[0]


async def test_supplier_order_goes_to_tiss_and_statuses_come_back(
    test_session, created_providers, monkeypatch,
):
    provider = created_providers[0]
    test_session.add(ApiServiceSetting(
        service="tiss", secret=tiss._cipher().encrypt(b"test-key-1234").decode(),
        contract_id="c", outlet_id="o", phone="+70000000000", provider_id=provider.id,
    ))
    order = SupplierOrder(provider_id=provider.id, source_type="SEARCH_OFFERS")
    order.items = [SupplierOrderItem(
        oem_number="BP-1234", brand_name="Brembo", quantity=3, price=100, max_delivery_day=3,
    )]
    test_session.add(order)
    await test_session.commit()
    sent = []

    async def offers(key, contract, outlet, code):
        return [{
            "searchId": "s", "offerId": "a", "oem_number": "BP1234", "brand_name": "BREMBO",
            "quantity": 5, "multiplicity": 1, "price": 90, "delivery_days": 2,
        }, {
            # дешевле, но дольше заказанного срока — не берём
            "searchId": "s", "offerId": "slow", "oem_number": "BP1234", "brand_name": "BREMBO",
            "quantity": 5, "multiplicity": 1, "price": 40, "delivery_days": 9,
        }]

    async def create(key, body):
        sent.append(body)
        return {"id": "request-1"}

    monkeypatch.setattr(tiss, "search_rows", offers)
    monkeypatch.setattr(tiss, "create_order", create)
    result = await send_supplier_orders(test_session, [order.id])
    assert result == {"sent": 1, "failed": 0}, order.last_send_error
    assert sent[0]["items"] == [{"searchId": "s", "offerId": "a", "quantity": 3, "price": 90}]

    async def records(key, method, path, **kwargs):
        line = {"productCode": "BP1234", "quantity": 2, "price": 90, "status": "Shipped"}
        return {"items": [
            {"id": "real", "status": "Shipped", "products": [line]},
            {"id": tiss_orders.ZERO_ID, "status": "Cancelled", "products": []},
        ]}

    monkeypatch.setattr(tiss, "call", records)
    assert await tiss_orders.sync_statuses(test_session) == {"checked": 1, "errors": 0}
    item = await test_session.scalar(
        select(SupplierOrderItem).where(SupplierOrderItem.supplier_order_id == order.id)
        .execution_options(populate_existing=True)
    )
    assert (item.confirmed_quantity, item.response_status_raw) == (2, "TISS: отгружен")
    # отгруженный заказ больше не опрашивается
    assert (await tiss_orders.sync_statuses(test_session))["checked"] == 0


async def test_search_keeps_provider_vat(
    async_client, test_session, created_providers, monkeypatch,
):
    provider = created_providers[0]
    provider.is_vat_payer, provider.vat_rate = True, 22
    test_session.add(ApiServiceSetting(
        service="tiss", secret=tiss._cipher().encrypt(b"test-key-1234").decode(),
        contract_id="c", outlet_id="o", provider_id=provider.id,
    ))
    await test_session.commit()

    async def offers(*args):
        return []

    monkeypatch.setattr(tiss, "search_rows", offers)
    response = await async_client.get("/services/tiss/search", params={"oem": "BP1234"})
    assert response.json()["provider_vat_rate"] == 22

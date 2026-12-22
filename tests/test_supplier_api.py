import re

import httpx
import pytest

from dz_fastapi.models.partner import SupplierOrder, SupplierOrderItem
from dz_fastapi.services import all4car, forum_auto, froza, supplier_api
from dz_fastapi.services.customer_orders import send_supplier_orders
from dz_fastapi.services.supplier_soap import SupplierApiError

CREDS = {"login": "u", "password": "p<&"}


def envelope(method: str, inner: str) -> str:
    return (
        '<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"><s:Body>'
        f'<{method}Response xmlns="http://tempuri.org/"><{method}Result>{inner}'
        f'</{method}Result></{method}Response></s:Body></s:Envelope>'
    )


@pytest.fixture
def soap(monkeypatch):
    original = httpx.AsyncClient
    answers, requests = {}, []

    def send(request):
        method = request.headers["SOAPAction"].strip('"').rsplit("/", 1)[-1]
        body = request.content.decode()
        requests.append((method, body))
        answer = answers[method]
        return httpx.Response(
            200, text=envelope(method, answer(body) if callable(answer) else answer),
        )

    monkeypatch.setattr(
        httpx, "AsyncClient",
        lambda **kwargs: original(transport=httpx.MockTransport(send), **kwargs),
    )
    return answers, requests


FROZA_OFFER = (
    "<FindByDetail><make_name>TOYOTA</make_name><detail_num>12371</detail_num>"
    "<price>100.50</price><quantity>12</quantity><quantity_lot>1</quantity_lot>"
    "<supplier_code>MSC_28</supplier_code><delivery_time>2</delivery_time></FindByDetail>"
)


async def test_froza_password_is_checked_by_a_search(soap, test_session):
    answers, requests = soap
    answers["getFindByDetail"] = answers["getClientOrderDetails"] = ""
    answers["getClientBasketList"] = ""
    with pytest.raises(SupplierApiError, match="пустым списком"):
        await supplier_api.save_credentials(test_session, "froza", "u", "p<&")
    assert await supplier_api.load_credentials(test_session, "froza") is None
    assert "p&lt;&amp;" in requests[0][1]

    answers["getFindByDetail"] = FROZA_OFFER
    await supplier_api.save_credentials(test_session, "froza", "u", "p<&")
    assert await supplier_api.load_credentials(test_session, "froza") == CREDS
    stored = (await supplier_api.get_setting(test_session, "froza")).secret
    assert "p<&" not in stored


async def test_froza_basket_is_cleared_when_a_line_is_rejected(soap):
    answers, requests = soap
    answers["addToBasket"] = (
        "<FromBasket><global_id>7</global_id><reference>DZ1</reference></FromBasket>"
        "<FromBasket><global_id>0</global_id><reference>DZ2</reference>"
        "<comment>нет поставщика</comment></FromBasket>"
    )
    answers["delByGlobalID"] = "<delStatusByGlobalID><ok>1</ok></delStatusByGlobalID>"
    item = SupplierOrderItem(oem_number="12371", quantity=1)
    offer = {"oem_number": "12371", "ref": {"make": "TOYOTA", "supplier": "MSC_28"}}
    with pytest.raises(SupplierApiError, match="нет поставщика"):
        await froza.place(CREDS, [("DZ1", item, offer), ("DZ2", item, offer)])
    assert [method for method, _ in requests] == ["addToBasket", "delByGlobalID"]


async def test_order_goes_to_froza_and_statuses_come_back(
    soap, test_session, created_providers,
):
    answers, requests = soap
    provider = created_providers[0]
    answers["getFindByDetail"] = FROZA_OFFER
    await supplier_api.save_credentials(test_session, "froza", "u", "p")
    (await supplier_api.get_setting(test_session, "froza")).provider_id = provider.id
    order = SupplierOrder(provider_id=provider.id, source_type="SEARCH_OFFERS")
    order.items = [SupplierOrderItem(
        oem_number="12371", brand_name="Toyota", quantity=2, price=101,
    )]
    test_session.add(order)
    await test_session.commit()
    reference = f"DZ{order.items[0].id}"
    answers["addToBasket"] = (
        f"<FromBasket><global_id>7</global_id><reference>{reference}</reference></FromBasket>"
    )
    answers["changeStatusByGlobalID"] = "<StatusByGlobalID><ok>1</ok></StatusByGlobalID>"

    assert (await send_supplier_orders(test_session, [order.id]))["sent"] == 1
    assert order.external_request_id == f"DZ{order.id}"

    answers["getClientOrderDetails"] = (
        f"<ClientOrderDetails><reference>{reference}</reference><status_id>7</status_id>"
        "<status_name>Выдано</status_name><quant_order>2</quant_order>"
        "<quant_cancel>1</quant_cancel><price_client_final>100.5</price_client_final>"
        "</ClientOrderDetails>"
    )
    assert await supplier_api.sync_statuses(test_session) == {"checked": 1, "errors": 0}
    assert order.items[0].confirmed_quantity == 1
    assert order.response_status_raw == "Froza: выполнен"
    assert await supplier_api.sync_statuses(test_session) == {"checked": 0, "errors": 0}


def a4c_part(reference: str, price: str, checked: str = "") -> str:
    return (
        f'<part id="1" {checked}><code>12371</code><price>{price}</price>'
        f"<make>TOYOTA</make><clientNo>{reference}</clientNo></part>"
    )


async def test_all4car_orders_only_our_basket_lines(soap):
    answers, requests = soap
    answers["SearchResultOneCurrencyXml"] = (
        '<searchResult xmlns=""><main><part id="5"><code>12371</code>'
        '<price curr="RUR" plogo="PL">100</price><descr>Опора</descr>'
        '<supplier sId="53" make="TOYOTA" Delivery="msc" info="возврата нет">A</supplier>'
        "<srok>3</srok><amount>6</amount></part></main></searchResult>"
    )
    rows = await all4car.search_rows(CREDS, "12371")
    assert (rows[0]["price"], rows[0]["quantity"], rows[0]["returnable"]) == (100, 6, False)

    basket = a4c_part("чужая", "1") + a4c_part("DZ1", "100")
    answers["AppendToBasket2026"] = f'<orderBasket xmlns="">{basket}</orderBasket>'
    answers["BasketToOrder"] = '<orderBasket xmlns=""/>'
    item = SupplierOrderItem(oem_number="12371", quantity=1, price=100)
    assert await all4car.place(CREDS, [("DZ1", item, rows[0])]) == ({}, [])
    sent = requests[-1][1]
    assert "DZ1" in sent and "чужая" not in sent and re.search(r'checked="ok"', sent)

    answers["AppendToBasket2026"] = f'<orderBasket xmlns="">{a4c_part("DZ1", "130")}</orderBasket>'
    with pytest.raises(SupplierApiError, match="подорожала"):
        await all4car.place(CREDS, [("DZ1", item, rows[0])])
    assert requests[-1][0] == "AppendToBasket2026"


async def test_all4car_errors_are_readable(soap):
    answers, _ = soap
    answers["SearchResultOneCurrencyXml"] = '<errors xmlns=""><error>Login error!</error></errors>'
    with pytest.raises(SupplierApiError, match="Login error"):
        await all4car.search_rows(CREDS, "12371")


async def test_froza_access_is_confirmed_by_own_orders(soap):
    answers, _ = soap
    answers["getFindByDetail"] = ""
    answers["getClientOrderDetails"] = (
        "<ClientOrderDetails><global_id>1</global_id></ClientOrderDetails>"
    )
    await froza.check(CREDS)


async def test_all4car_order_history_is_read(soap):
    answers, _ = soap
    # поля, как в живом ответе All4car
    answers["SearchOrders"] = (
        '<ordersResult records="2" xmlns=""><order><dt>2026-12-22T00:00:00</dt>'
        "<partCode>90109W0006</partCode><amount>8</amount><currency>RUR</currency>"
        '<price plogo="">150</price><stateName>Новый заказ</stateName><state>0</state>'
        "<ordrNo>1699225</ordrNo><make>TOYOTA</make></order>"
        '<order><amount only="true">20</amount><stateName>Нет в наличии</stateName>'
        "<state>6</state></order></ordersResult>"
    )
    first, second = await all4car.orders(CREDS, 30)
    assert (first["oem"], first["quantity"], first["number"], first["status"]) == (
        "90109W0006", 8, "1699225", "Новый заказ",
    )
    assert first["confirmed"] is None and not first["final"]
    assert second["confirmed"] == 0 and second["final"]


async def test_refused_access_is_not_read_as_empty_answer(monkeypatch):
    original = httpx.AsyncClient
    page = '<!DOCTYPE html><html><body><h1>Forbidden</h1></body></html>'
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: original(
        transport=httpx.MockTransport(lambda request: httpx.Response(403, text=page)), **kwargs,
    ))
    with pytest.raises(SupplierApiError, match="403"):
        await froza.check(CREDS)


@pytest.fixture
def forum(monkeypatch):
    original = httpx.AsyncClient
    answers, requests = {}, []

    def send(request):
        method = request.url.path.rsplit("/", 1)[-1]
        params = dict(request.url.params)
        requests.append((method, params))
        answer = answers[method]
        return httpx.Response(200, json=answer(params) if callable(answer) else answer)

    monkeypatch.setattr(
        httpx, "AsyncClient",
        lambda **kwargs: original(transport=httpx.MockTransport(send), **kwargs),
    )
    return answers, requests


async def test_forum_auto_errors_are_readable_and_password_is_not_logged(forum, caplog):
    answers, _ = forum
    answers["clientInfo"] = {"errors": {"FaultCode": 10, "FaultString": "Неверный пароль"}}
    with caplog.at_level("DEBUG"):
        with pytest.raises(SupplierApiError, match="Неверный пароль"):
            await forum_auto.check({"login": "u", "password": "secret-pass"})
    assert "secret-pass" not in caplog.text
    answers["listGoods"] = {"errors": {"FaultCode": 27, "FaultString": "Товары не найдены"}}
    assert await forum_auto.search_rows(CREDS, "OC47") == []


async def test_order_goes_to_forum_auto_and_issued_order_is_found(
    forum, test_session, created_providers,
):
    answers, requests = forum
    provider = created_providers[0]
    answers["clientInfo"] = []
    await supplier_api.save_credentials(test_session, "forum_auto", "u", "p")
    (await supplier_api.get_setting(test_session, "forum_auto")).provider_id = provider.id
    order = SupplierOrder(provider_id=provider.id, source_type="SEARCH_OFFERS")
    order.items = [SupplierOrderItem(oem_number="OC47", brand_name="Knecht", quantity=2, price=200)]
    test_session.add(order)
    await test_session.commit()
    item_id = order.items[0].id
    answers["listGoods"] = [{
        "gid": "143431W20", "brand": "KNECHT", "art": "OC47", "price": "194.04",
        "num": 30, "kr": 1, "d_deliv": 1, "whse": "MSK",
    }]
    answers["addGoodsToOrder"] = {"did": 7078605, "statusId": 10, "arTovs": []}

    assert (await send_supplier_orders(test_session, [order.id]))["sent"] == 1
    assert order.external_request_id == f"DZ{order.id}:7078605"
    added = [params for method, params in requests if method == "addGoodsToOrder"]
    assert [(row["tid"], row["num"], row["eid"]) for row in added] == [
        ("143431W20", "2", str(item_id)),
    ]

    issued = [{
        "did": 7078605, "statusId": 100, "status": "Выдан",
        "arTovs": [{"eid": item_id, "k1": 2, "k3": 2, "price": 194.04}],
    }]
    answers["listOrders"] = lambda params: issued if params["did"] == "7078605" else []
    assert await supplier_api.sync_statuses(test_session) == {"checked": 1, "errors": 0}
    assert order.items[0].confirmed_quantity == 2
    assert order.response_status_raw == "Forum-Auto: выполнен"

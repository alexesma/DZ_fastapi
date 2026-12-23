"""Клиент API Иверс-Авто: поиск, заказ через корзину и статусы.

Документация: https://order.ivers.ru/doc/api/
Все запросы — POST с JSON {"id", "params"}; вход по логину и паролю
кабинета, дальше токен сессии в Cookie.
"""

from datetime import date, timedelta

import httpx

from dz_fastapi.core.time import now_moscow
from dz_fastapi.services.supplier_soap import TIMEOUT, SupplierApiError, number, whole
from dz_fastapi.services.tiss_orders import clean

TITLE = "Ivers"
BASE_URL = "https://order.ivers.ru/api/v1/"
CART = "base"
# срочные и розничные способы требуют адреса и выбора: их не используем
DELIVERIES = ("by_obtaining", "delivery_ia", "by_obtaining_express_nsk_krk",
              "delivery_ia_express_nsk_krk")
# все разделы поиска: склад Иверса, Иномаркет, под заказ и партнёры
SECTIONS = ["ivers-assortment", "inomarket", "ivers-no-assortment", "alternative"]
CONFIRMING = ("выкуплен", "насборке", "обработан", "выполнен")
REFUSED, DONE = "отказ", "выполнен"

_tokens: dict[tuple, str] = {}


class _Denied(SupplierApiError):
    pass


async def _post(path: str, params: dict, token: str | None = None) -> dict:
    """Полезная часть ответа (result.params). Ошибки — SupplierApiError."""
    headers = {"Cookie": token} if token else {}
    try:
        async with httpx.AsyncClient(base_url=BASE_URL, timeout=TIMEOUT) as client:
            response = await client.post(
                path, json={"id": "1", "params": params}, headers=headers,
            )
        payload = response.json()
    except httpx.HTTPError:
        raise SupplierApiError("Ivers не отвечает. Повторите позже") from None
    except ValueError:
        raise SupplierApiError(f"Ivers вернул ошибку {response.status_code}") from None
    errors = payload.get("errors")
    if errors:
        text = errors.get("message") if isinstance(errors, dict) else "; ".join(map(str, errors))
        denied = isinstance(errors, dict) and str(errors.get("status")) == "403"
        raise (_Denied if denied else SupplierApiError)(f"Ivers: {text}")
    result = payload.get("result") or {}
    data = result.get("params") if isinstance(result, dict) else None
    data = data or payload.get("params") or result or {}
    if data.get("success") is False:
        text = "; ".join(map(str, data.get("errors") or [])) or data.get("message")
        raise SupplierApiError(f"Ivers: {text or 'запрос не выполнен'}")
    return data


async def _login(creds: dict) -> str:
    data = await _post("login", {"login": creds["login"], "password": creds["password"]})
    if not data.get("token"):
        raise SupplierApiError("Ivers не выдал токен. Проверьте логин и пароль")
    _tokens[creds["login"], creds["password"]] = data["token"]
    return data["token"]


async def _call(creds: dict, path: str, params: dict) -> dict:
    # вход ограничен по числу в сутки, поэтому токен помним
    token = _tokens.get((creds["login"], creds["password"]))
    if token:
        try:
            return await _post(path, params, token)
        except _Denied:
            _tokens.pop((creds["login"], creds["password"]), None)
    return await _post(path, params, await _login(creds))


async def check(creds: dict) -> None:
    await _login(creds)


def _delivery(row: dict) -> str | None:
    for cart in row.get("cartTypes") or []:
        if cart.get("type") != CART:
            continue
        offered = [item.get("type") for item in cart.get("deliveryTypes") or []]
        return next((value for value in DELIVERIES if value in offered), None)
    return None


async def search_rows(creds: dict, oem: str) -> list:
    data = await _call(creds, "product/search", {
        "text": oem, "typesOriginal": SECTIONS, "limitNonAssortmentTradeOffers": 10,
    })
    objects = data.get("objects") or {}
    rows = []
    for index, row in enumerate(objects.get("original") or []):
        price = number(row.get("priceCurrent"))
        delivery = _delivery(row)
        if (not price or not delivery or not row.get("isAvaibleToOrder")
                or row.get("isDefect") or clean(row.get("baseNumber")) != clean(oem)):
            continue
        minimum = whole(row.get("minQuantity")) or 1
        rows.append({
            "offerId": f"ivers:{index}:{row.get('id')}:{price}",
            "oem_number": row.get("baseNumber"),
            "brand_name": row.get("brand"),
            "name": row.get("name"),
            "warehouse": ", ".join(
                str(item.get("name")) for item in row.get("warehouses") or []
            ) or str(row.get("status") or ""),
            "returnable": True,
            "price": price,
            "quantity": whole(row.get("quantity")),
            "multiplicity": max(whole(row.get("quantityStep")) or 1, minimum),
            "delivery_days": whole(row.get("deliveryMax")),
            "ref": {"id": row.get("id"), "delivery": delivery, "minimum": minimum},
        })
    return rows


async def _put_in_cart(creds: dict, reference: str, item, offer: dict) -> int:
    """id строки корзины. Чужие строки корзины сайта не трогаем."""
    data = await _call(creds, "basket/add-item", {
        "cart_type": CART, "delivery_type": offer["ref"]["delivery"],
        "product_id": str(offer["ref"]["id"]), "quantity": item.quantity,
        "comment": reference,
    })
    cart = data.get("cartItem") or {}
    if not cart.get("id"):
        raise SupplierApiError("Ivers не добавил позицию в корзину")
    total = whole(cart.get("quantity"))
    if total != item.quantity:
        # позиция уже лежала в корзине: возвращаем прежнее количество
        await _call(creds, "basket/change-item", {
            "cart_item_id": cart["id"], "quantity": total - item.quantity,
        })
        raise SupplierApiError("эта позиция уже лежит в корзине на сайте Ivers")
    price = number(cart.get("price"))
    if price and price > offer["price"]:
        await _remove(creds, [cart["id"]])
        raise SupplierApiError(f"подорожало до {price}")
    return cart["id"]


async def _remove(creds: dict, ids: list) -> None:
    await _call(creds, "basket/remove-items", {"cart_items_ids": ids})


async def place(creds: dict, lines: list) -> tuple[dict, list]:
    """Положить строки в корзину и оформить только их одним заказом."""
    failed, added = {}, {}
    for reference, item, offer in lines:
        if item.quantity < offer["ref"]["minimum"]:
            failed[reference] = f"минимальный заказ {offer['ref']['minimum']} шт."
            continue
        try:
            added[reference] = await _put_in_cart(creds, reference, item, offer)
        except SupplierApiError as error:
            failed[reference] = str(error)
    if not added:
        return failed, []
    try:
        data = await _call(creds, "order/make-order-non-interactive", {
            "cart_type": CART, "cart_items_ids": list(added.values()),
        })
    except SupplierApiError as error:
        try:
            await _remove(creds, list(added.values()))
            text = str(error)
        except SupplierApiError:
            text = f"{error}. Проверьте корзину и заказы на сайте Ivers"
        failed.update({reference: text for reference in added})
        return failed, []
    return failed, [str(data.get("orderUuid") or "")]


def _rows(products: list) -> list:
    rows = []
    for product in products:
        quantity = whole(product.get("quantity")) or 0
        states = product.get("statuses") or []
        amounts: dict[str, int] = {}
        for state in states:
            name = str(state.get("name") or "").lower().replace(" ", "")
            amounts[name] = amounts.get(name, 0) + (whole(state.get("quantity")) or 0)
        refused = min(amounts.get(REFUSED, 0), quantity)
        confirmed = None
        if refused or any(name in amounts for name in CONFIRMING):
            confirmed = quantity - refused
        order = str(product.get("orderUuid") or "")
        rows.append({
            # своего номера строки Ivers не хранит: сверяем по заказу и детали
            "reference": "",
            "number": order[:8],
            "did": order,
            "date": str(states[0].get("date") or "")[:10] if states else "",
            "brand": product.get("brand"),
            "oem": product.get("baseNumber"),
            "quantity": quantity,
            "price": number(product.get("price")),
            "status": str(states[-1].get("name")) if states else "нет статуса",
            "final": bool(quantity) and refused + amounts.get(DONE, 0) >= quantity,
            "confirmed": confirmed,
        })
    return rows


async def orders(creds: dict, days: int) -> list:
    since = (now_moscow() - timedelta(days=days)).strftime("%d-%m-%Y")
    products, page, pages = [], 1, 1
    while page <= min(pages, 10):
        data = await _call(creds, "history-order/search-products", {
            "start_date": since, "numberPage": page,
        })
        products += data.get("historyProducts") or []
        if page == 1:
            pages = whole(data.get("countPages")) or 1
        page += 1
    return _rows(products)


async def tracked_rows(creds: dict, references: list, numbers: list, date_from: date) -> list:
    found = []
    for start in range(0, len(numbers), 50):
        data = await _call(creds, "history-order/get-products", {
            "uuids_orders": numbers[start:start + 50],
        })
        found += data.get("historyProducts") or []
    return _rows(found)

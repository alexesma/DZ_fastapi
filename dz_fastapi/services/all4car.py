"""Клиент SOAP API All4car: проценка, корзина, заказ, статусы.

Документация: http://pr.all4car.ru/PartnersWS_35/ и http://pr.all4car.ru/a4c/WS/
Сервис работает только по http.
"""

import asyncio
from datetime import date, timedelta
from xml.etree import ElementTree

from dz_fastapi.services.supplier_soap import SupplierApiError, call, number, whole

TITLE = "All4car"
SEARCH_URL = "http://pr.all4car.ru/partnersWS_35/service.asmx"
BASKET_URL = "http://pr.all4car.ru/a4c/WS/Basket2017.asmx"
# коды состояний: 2 куплено, 3 на складе, 4 готово, 5 выдано, 6 нет в наличии, 7 снято
CONFIRMED = (2, 3, 4, 5)
REFUSED = (6, 7)
FINAL = (5, 6, 7)


def _raise_errors(result) -> None:
    error = result.findtext(".//error") or result.findtext("error")
    if error:
        raise SupplierApiError(f"All4car: {error.strip()[:300]}")


async def _call(url: str, method: str, fields: list):
    result = await call(TITLE, url, method, fields)
    _raise_errors(result)
    return result


async def check(creds: dict) -> None:
    result = await _call(SEARCH_URL, "CheckLogin", [
        ("sAuthCode", creds["password"]), ("sLogin", creds["login"]),
    ])
    if (result.text or "").strip().lower() != "true":
        raise SupplierApiError("All4car не принял логин и код доступа")


async def search_rows(creds: dict, oem: str) -> list:
    result = await _call(SEARCH_URL, "SearchResultOneCurrencyXml", [
        ("sPartCode", oem), ("sAuthCode", creds["password"]),
        ("iReplaces", 0), ("sCurrency", "RUR"),
    ])
    rows = []
    for index, part in enumerate(result.iter("part")):
        price = part.find("price")
        supplier = part.find("supplier")
        value = number(price.text) if price is not None else None
        if not value or supplier is None:
            continue
        info = (supplier.get("info") or "").strip()
        amount = part.find("amount")
        lot = whole(amount.get("min")) if amount is not None else None
        rows.append({
            "offerId": f"all4car:{index}:{supplier.get('sId')}:{value}:{oem}",
            "oem_number": (part.findtext("code") or oem).strip(),
            "brand_name": supplier.get("make") or part.findtext("make"),
            "name": part.findtext("descr"),
            "warehouse": " · ".join(filter(None, [
                part.findtext("region"), (supplier.text or "").strip(), info,
            ])),
            "returnable": "возврата нет" not in info.lower(),
            "price": value,
            "quantity": whole(amount.text) if amount is not None else None,
            "multiplicity": max(lot or 1, 1),
            "delivery_days": whole(part.findtext("srok")),
            "ref": {
                "supplier": supplier.get("sId"),
                "make": supplier.get("make") or part.findtext("make"),
                "delivery": supplier.get("Delivery") or supplier.get("delivery"),
                "supplier_logo": supplier.get("dlogo") or "",
                "price_logo": price.get("plogo") or "",
            },
        })
    return rows


async def place(creds: dict, lines: list) -> tuple[dict, list]:
    """Добавить строки в корзину и оформить в заказ только их.

    Корзина на сайте общая: чужие позиции в ней не трогаем и не заказываем.
    """
    auth = [("sAuthCode", creds["password"]), ("sLogin", creds["login"])]
    basket = None
    for reference, item, offer in lines:
        ref = offer["ref"]
        basket = await _call(BASKET_URL, "AppendToBasket2026", auth + [
            ("sClientNo", reference), ("sCode", offer["oem_number"]), ("sMake", ref["make"]),
            ("sQty", item.quantity), ("flgQty", False), ("sSupplierId", ref["supplier"]),
            ("sDelivery", ref["delivery"]), ("sPartInfo", ""), ("flgNoReplaces", True),
            ("sSupplierLogo", ref["supplier_logo"]), ("sPricelistLogo", ref["price_logo"]),
            ("flgAutoReorder", False),
        ])
    # после повторной отправки одна позиция может лежать дважды: берём последнюю
    parts = {part.findtext("clientNo"): part for part in basket.iter("part")}
    order = ElementTree.Element("orderBasket")
    failed = {}
    for reference, item, offer in lines:
        part = parts.get(reference)
        if part is None:
            failed[reference] = "не добавилась в корзину All4car"
            continue
        price = number(part.findtext("price"))
        if item.price is not None and price and price > float(item.price) + 0.005:
            failed[reference] = f"подорожала до {price}, осталась в корзине All4car"
            continue
        part.set("checked", "ok")
        order.append(part)
    if failed:
        # частями не заказываем: остаток придётся разбирать вручную
        raise SupplierApiError("All4car: " + "; ".join(failed.values()))
    try:
        result = await _call(BASKET_URL, "BasketToOrder", auth + [
            ("sXmlBasket", ElementTree.tostring(order, encoding="unicode")),
        ])
    except SupplierApiError as error:
        raise SupplierApiError(
            f"{error}. Перед повтором проверьте заказы и корзину на сайте All4car"
        ) from None
    references = {reference for reference, _, _ in lines}
    for part in result.iter("part"):
        reference = part.findtext("clientNo")
        reason = (part.get("checked") or "").strip()
        if reference in references and reason.lower() != "ok":
            failed[reference] = f"не прошла в заказ: {reason or 'осталась в корзине'}"
    return failed, []


def _order_row(order, reference: str | None) -> dict:
    # имена полей — из живого ответа сервиса, описание на сайте от них отличается
    state = whole(order.findtext("state"))
    quantity = whole(order.findtext("amount")) or 0
    confirmed = None
    if state in CONFIRMED:
        confirmed = quantity
    elif state in REFUSED:
        confirmed = 0
    currency = order.findtext("currency")
    return {
        "reference": reference,
        "number": order.findtext("ordrNo"),
        "date": (order.findtext("dt") or "")[:10],
        "brand": order.findtext("make"),
        "oem": order.findtext("partCode"),
        "quantity": quantity,
        "price": number(order.findtext("price")) if currency in (None, "RUR", "RURB") else None,
        "status": (order.findtext("stateName") or "").strip(),
        "final": state in FINAL,
        "confirmed": confirmed,
    }


async def orders(creds: dict, days: int) -> list:
    result = await _call(SEARCH_URL, "SearchOrders", [
        ("sAuthCode", creds["password"]),
        ("dtFrom", f"{date.today() - timedelta(days=days)}T00:00:00"),
        ("dtTo", f"{date.today()}T23:59:59"),
        ("sLogin", creds["login"]), ("sStatus", ""), ("iPageNo", 1),
    ])
    return [_order_row(order, None) for order in result.iter("order")]


async def tracked_rows(creds: dict, references: list, numbers: list, date_from: date) -> list:
    rows = []
    for reference in references:
        result = await _call(SEARCH_URL, "SearchOrdersByRef", [
            ("sAuthCode", creds["password"]), ("sClientRef", reference),
            ("dtFrom", f"{date_from}T00:00:00"), ("dtTo", f"{date.today()}T23:59:59"),
            ("iPageNo", 1),
        ])
        rows.extend(_order_row(order, reference) for order in result.iter("order"))
        # не чаще двух обращений в секунду
        await asyncio.sleep(0.5)
    return rows

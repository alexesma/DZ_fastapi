"""Клиент SOAP API Froza: поиск, корзина, заказ, движение заказов.

Документация: https://www.froza.ru/doc/search2.pdf, basket.pdf, run.pdf
"""

from datetime import date, timedelta

from dz_fastapi.services.supplier_soap import SupplierApiError, call, number, whole

TITLE = "Froza"
ROOT = "https://www.froza.ru/webservice/"
# номера из примеров в документации Froza
CHECK_NUMBERS = ("mr455003", "1237174330")


def _auth(creds: dict) -> list:
    return [("login", creds["login"]), ("password", creds["password"])]


async def _call(service: str, method: str, creds: dict, fields: list):
    return await call(TITLE, f"{ROOT}{service}.php", method, _auth(creds) + fields)


def _records(result, tag: str) -> list:
    return [{child.tag: (child.text or "").strip() for child in row} for row in result.iter(tag)]


async def search_rows(creds: dict, oem: str) -> list:
    result = await _call("search2", "getFindByDetail", creds, [
        ("detail_num", oem), ("find_subs", "0"),
    ])
    rows = []
    for index, row in enumerate(_records(result, "FindByDetail")):
        price = number(row.get("price"))
        if not price:
            continue
        returnable = row.get("no_refunds") != "1"
        rows.append({
            "offerId": f"froza:{index}:{row.get('supplier_code')}:{price}:{oem}",
            "oem_number": row.get("detail_num") or oem,
            "brand_name": row.get("make_name"),
            "name": row.get("description_rus") or row.get("description"),
            "warehouse": " ".join(filter(None, [row.get("direction"), row.get("supplier_code")])),
            "returnable": returnable,
            "price": price,
            "quantity": whole(row.get("quantity")),
            "multiplicity": max(whole(row.get("quantity_lot")) or 1, 1),
            "delivery_days": whole(row.get("delivery_time")),
            "ref": {"supplier": row.get("supplier_code"), "make": row.get("make_name")},
        })
    return rows


async def place(creds: dict, lines: list) -> tuple[dict, list]:
    """Положить в корзину все строки и отправить в заказ.

    lines: [(наш reference, строка заказа, предложение)].
    Возвращает {reference: текст ошибки} по строкам, не попавшим в заказ,
    и номера заказов поставщика (Froza их здесь не сообщает).
    """
    positions = [("ToBasket", [
        ("make_logo", offer["ref"]["make"]),
        ("detail_num", offer["oem_number"]),
        ("descr", (item.autopart_name or "")[:200]),
        ("supplier", offer["ref"]["supplier"]),
        ("quant", item.quantity),
        ("delivery_type", "AFL"),
        ("reference", reference),
    ]) for reference, item, offer in lines]
    result = await _call("basket", "addToBasket", creds, [("posList", positions)])
    added, problems = {}, {}
    for row in _records(result, "FromBasket"):
        if row.get("global_id") and row.get("global_id") != "0" and not row.get("comment"):
            added[row.get("reference")] = row["global_id"]
        else:
            problems[row.get("reference")] = row.get("comment") or "не принята в корзину"
    missing = [reference for reference, _, _ in lines if reference not in added]
    if missing:
        # в корзине не должно остаться половины заказа
        for global_id in added.values():
            await _call("basket", "delByGlobalID", creds, [("global_id", global_id)])
        text = "; ".join(problems.get(reference, "не принята в корзину") for reference in missing)
        raise SupplierApiError(f"Froza: {text}")

    failed = {}
    for reference, global_id in added.items():
        try:
            answer = await _call(
                "basket", "changeStatusByGlobalID", creds, [("global_id", global_id)],
            )
        except SupplierApiError:
            failed[reference] = "нет ответа, проверьте на сайте Froza"
            continue
        ok = (answer.findtext(".//ok") or "").strip().lower()
        if ok in ("", "0", "false"):
            failed[reference] = "осталась в корзине Froza, в заказ не ушла"
    return failed, []


async def order_rows(creds: dict, date_from: date) -> list:
    result = await _call("orders", "getClientOrderDetails", creds, [
        ("date_start", date_from.strftime("%d.%m.%Y")),
        ("date_end", date.today().strftime("%d.%m.%Y")),
    ])
    rows = []
    for row in _records(result, "ClientOrderDetails"):
        status_id = whole(row.get("status_id"))
        ordered = whole(row.get("quant_order")) or 0
        confirmed = None
        if status_id == 8:
            confirmed = 0
        elif status_id in (3, 4, 5, 6, 7):
            confirmed = max(ordered - (whole(row.get("quant_cancel")) or 0), 0)
        rows.append({
            "reference": row.get("reference"),
            "number": row.get("number_order") or row.get("global_id"),
            "date": row.get("date_order"),
            "brand": row.get("make_name"),
            "oem": row.get("detail_num"),
            "quantity": ordered,
            "price": number(row.get("price_client_final")),
            "status": row.get("status_name") or f"статус {status_id}",
            "final": status_id in (7, 8),
            "confirmed": confirmed,
        })
    return rows


async def orders(creds: dict, days: int) -> list:
    return await order_rows(creds, date.today() - timedelta(days=days))


async def tracked_rows(creds: dict, references: list, numbers: list, date_from: date) -> list:
    return await order_rows(creds, date_from)


async def check(creds: dict) -> None:
    """Неверный пароль Froza не называет ошибкой, а отвечает пустым списком.

    Поэтому доступы считаются верными, если хоть один запрос вернул данные.
    """
    for code in CHECK_NUMBERS:
        result = await _call("search2", "getFindByDetail", creds, [
            ("detail_num", code), ("find_subs", "1"),
        ])
        if _records(result, "FindByDetail"):
            return
    if await orders(creds, 90):
        return
    basket = await _call("basket", "getClientBasketList", creds, [])
    if _records(basket, "ClientBasketList"):
        return
    raise SupplierApiError(
        "Froza на все проверочные запросы ответил пустым списком. Так бывает при неверном "
        "логине или пароле либо если доступ к API не включён: проверьте вход на froza.ru "
        "и спросите у менеджера Froza про веб-сервис"
    )

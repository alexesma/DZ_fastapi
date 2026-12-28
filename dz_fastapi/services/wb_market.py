"""Запросы к API продавца Wildberries.

Категории токена: «Маркетплейс», «Контент», «Цены и скидки», «Возвраты
покупателями», «Вопросы и отзывы», «Финансы».
"""

import httpx
from cryptography.fernet import InvalidToken
from sqlalchemy import select

from dz_fastapi.models.wb import WbSettings
from dz_fastapi.services.tiss import _cipher

MARKET = "https://marketplace-api.wildberries.ru"
CONTENT = "https://content-api.wildberries.ru"
COMMON = "https://common-api.wildberries.ru"
PRICES = "https://discounts-prices-api.wildberries.ru"
RETURNS = "https://returns-api.wildberries.ru"
FEEDBACKS = "https://feedbacks-api.wildberries.ru"
FINANCE = "https://finance-api.wildberries.ru"
TIMEOUT = 60


class WbError(Exception):
    pass


async def get_settings(session) -> WbSettings | None:
    return await session.scalar(select(WbSettings).limit(1))


def load_key(row: WbSettings | None) -> str:
    if row is None:
        return ""
    try:
        return _cipher().decrypt(row.secret.encode()).decode()
    except InvalidToken:
        return ""


def encrypt_key(key: str) -> str:
    return _cipher().encrypt(key.encode()).decode()


async def request(key: str, method: str, url: str, *, params=None, body=None) -> dict:
    """JSON-ответ WB. Ошибки — WbError по-русски."""
    if not key:
        raise WbError("Не задан токен Wildberries")
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT) as client:
            response = await client.request(
                method, url, params=params, json=body, headers={"Authorization": key},
            )
    except httpx.HTTPError as error:
        raise WbError(f"Wildberries не отвечает ({type(error).__name__})") from None
    if response.status_code >= 400:
        try:
            data = response.json()
            detail = data.get("message") or data.get("detail") or data.get("title") or ""
        except (ValueError, AttributeError):
            detail = ""
        if response.status_code == 401:
            detail = "токен не подходит или просрочен"
        elif response.status_code == 403:
            detail = detail or "у токена нет доступа к этому разделу"
        elif response.status_code == 429:
            detail = "слишком много запросов, повторите через минуту"
        raise WbError(f"Wildberries: {detail or response.status_code}")
    if response.status_code == 204 or not response.content:
        return {}
    return response.json()


async def seller(key: str) -> dict:
    return await request(key, "GET", f"{COMMON}/api/v1/seller-info")


async def new_orders(key: str) -> list[dict]:
    return (await request(key, "GET", f"{MARKET}/api/v3/orders/new")).get("orders") or []


async def orders_since(key: str, date_from: int) -> list[dict]:
    rows, cursor = [], 0
    while True:
        data = await request(key, "GET", f"{MARKET}/api/v3/orders", params={
            "limit": 1000, "next": cursor, "dateFrom": date_from,
        })
        batch = data.get("orders") or []
        rows += batch
        cursor = data.get("next") or 0
        if len(batch) < 1000 or not cursor:
            return rows


async def statuses(key: str, ids: list[int]) -> dict[int, dict]:
    found = {}
    for start in range(0, len(ids), 1000):
        data = await request(
            key, "POST", f"{MARKET}/api/v3/orders/status",
            body={"orders": ids[start:start + 1000]},
        )
        found.update({row["id"]: row for row in data.get("orders") or []})
    return found


async def cancel(key: str, order_id: int):
    await request(key, "PATCH", f"{MARKET}/api/v3/orders/{order_id}/cancel")


async def create_supply(key: str, name: str) -> str:
    return (await request(key, "POST", f"{MARKET}/api/v3/supplies", body={"name": name}))["id"]


async def supply(key: str, supply_id: str) -> dict:
    return await request(key, "GET", f"{MARKET}/api/v3/supplies/{supply_id}")


async def add_to_supply(key: str, supply_id: str, order_ids: list[int]):
    await request(
        key, "PATCH", f"{MARKET}/api/marketplace/v3/supplies/{supply_id}/orders",
        body={"orders": order_ids},
    )


async def set_marks(key: str, order_id: int, codes: list[str]):
    await request(
        key, "PUT", f"{MARKET}/api/v3/orders/{order_id}/meta/sgtin", body={"sgtins": codes},
    )


async def stickers(key: str, order_ids: list[int]) -> list[dict]:
    rows = []
    for start in range(0, len(order_ids), 100):
        data = await request(
            key, "POST", f"{MARKET}/api/v3/orders/stickers",
            params={"type": "png", "width": 58, "height": 40},
            body={"orders": order_ids[start:start + 100]},
        )
        rows += data.get("stickers") or []
    return rows


async def shipping_points(key: str, supply_id: str, city: str, date: str | None) -> list[dict]:
    data = await request(
        key, "GET", f"{MARKET}/api/marketplace/v3/fbs/supplies/{supply_id}/shipping-points",
        params={"city": city, "officeType": "sc,sw,pp,pfc,gpp",
                **({"shippingDt": date} if date else {})},
    )
    return data.get("shippingPoints") or []


async def set_shipping(
    key: str, supply_id: str, point_id: int, shipping_type: str, date: str | None
):
    data = await request(
        key, "PATCH", f"{MARKET}/api/marketplace/v3/fbs/supplies/shipping-method",
        body={"data": [{
            "supplyId": supply_id, "shippingPointId": point_id, "shippingType": shipping_type,
            **({"shippingDt": date} if date else {}),
        }]},
    )
    for row in data.get("results") or []:
        if row.get("error"):
            raise WbError(f"Wildberries: {row['error']}")


async def deliver(key: str, supply_id: str):
    await request(key, "PATCH", f"{MARKET}/api/v3/supplies/{supply_id}/deliver")


async def supply_barcode(key: str, supply_id: str) -> dict:
    return await request(
        key, "GET", f"{MARKET}/api/v3/supplies/{supply_id}/barcode", params={"type": "png"},
    )


async def cards(key: str) -> list[dict]:
    rows, cursor = [], {"limit": 100}
    while True:
        data = await request(
            key, "POST", f"{CONTENT}/content/v2/get/cards/list",
            body={"settings": {"cursor": cursor, "filter": {"withPhoto": -1}}},
        )
        batch = data.get("cards") or []
        rows += batch
        found = data.get("cursor") or {}
        if len(batch) < 100 or not found.get("nmID"):
            return rows
        cursor = {"limit": 100, "updatedAt": found.get("updatedAt"), "nmID": found["nmID"]}


async def seller_warehouses(key: str) -> list[dict]:
    return await request(key, "GET", f"{MARKET}/api/v3/warehouses") or []


async def send_stocks(key: str, warehouse_id: int, stocks: list[dict]):
    """stocks: [{"chrtId": …, "amount": …}], не больше тысячи."""
    await request(key, "PUT", f"{MARKET}/api/v3/stocks/{warehouse_id}", body={"stocks": stocks})


async def goods(key: str) -> list[dict]:
    """Все товары с ценами и скидками."""
    rows, offset = [], 0
    while True:
        data = await request(
            key, "GET", f"{PRICES}/api/v2/list/goods/filter",
            params={"limit": 1000, "offset": offset},
        )
        batch = (data.get("data") or {}).get("listGoods") or []
        rows += batch
        if len(batch) < 1000:
            return rows
        offset += len(batch)


async def upload_prices(key: str, items: list[dict]) -> dict:
    data = await request(key, "POST", f"{PRICES}/api/v2/upload/task", body={"data": items})
    return data.get("data") or {}


async def price_task(key: str, task_id: int) -> dict:
    data = await request(
        key, "GET", f"{PRICES}/api/v2/history/tasks", params={"uploadID": task_id}
    )
    return data.get("data") or {}


async def claims(key: str, archive: bool) -> list[dict]:
    data = await request(
        key, "GET", f"{RETURNS}/api/v1/claims",
        params={"is_archive": "true" if archive else "false", "limit": 200},
    )
    return data.get("claims") or []


async def answer_claim(key: str, claim_id: str, action: str, comment: str | None):
    await request(
        key, "PATCH", f"{RETURNS}/api/v1/claim",
        body={"id": claim_id, "action": action, **({"comment": comment} if comment else {})},
    )


async def reviews(key: str, kind: str, answered: bool) -> list[dict]:
    """kind: feedbacks (отзывы) или questions (вопросы)."""
    data = await request(
        key, "GET", f"{FEEDBACKS}/api/v1/{kind}",
        params={
            "isAnswered": "true" if answered else "false",
            "take": 100, "skip": 0, "order": "dateDesc",
        },
    )
    return (data.get("data") or {}).get(kind) or []


async def answer_feedback(key: str, feedback_id: str, text: str):
    await request(
        key, "POST", f"{FEEDBACKS}/api/v1/feedbacks/answer",
        body={"id": feedback_id, "text": text},
    )


async def answer_question(key: str, question_id: str, text: str):
    await request(
        key, "PATCH", f"{FEEDBACKS}/api/v1/questions",
        body={"id": question_id, "answer": {"text": text}, "state": "wbRu"},
    )


async def balance(key: str) -> dict:
    return await request(key, "GET", f"{FINANCE}/api/v1/account/balance")


async def sales_report(key: str, date_from: str, date_to: str) -> list[dict]:
    """Строки отчёта реализации. WB разрешает один такой запрос в минуту."""
    data = await request(
        key, "POST", f"{FINANCE}/api/finance/v1/sales-reports/detailed",
        body={"dateFrom": date_from, "dateTo": date_to, "limit": 100000, "rrdId": 0},
    )
    # 204 без данных приходит пустым словарём
    return data if isinstance(data, list) else []

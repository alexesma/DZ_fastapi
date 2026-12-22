"""Запросы к API Яндекс Маркета для продавцов (Api-Key)."""

import httpx
from cryptography.fernet import InvalidToken
from sqlalchemy import select

from dz_fastapi.models.yandex import YandexSettings
from dz_fastapi.services.tiss import _cipher

BASE_URL = "https://api.partner.market.yandex.ru/"
TIMEOUT = 60


class YandexError(Exception):
    pass


async def get_settings(session) -> YandexSettings | None:
    return await session.scalar(select(YandexSettings).limit(1))


def load_key(row: YandexSettings | None) -> str:
    if row is None:
        return ""
    try:
        return _cipher().decrypt(row.secret.encode()).decode()
    except InvalidToken:
        return ""


def encrypt_key(key: str) -> str:
    return _cipher().encrypt(key.encode()).decode()


async def request(key: str, method: str, path: str, *, params=None, body=None):
    """Ответ Маркета: JSON или байты файла. Ошибки — YandexError по-русски."""
    if not key:
        raise YandexError("Не задан токен Яндекс Маркета")
    try:
        async with httpx.AsyncClient(base_url=BASE_URL, timeout=TIMEOUT) as client:
            response = await client.request(
                method, path, params=params, json=body, headers={"Api-Key": key},
            )
    except httpx.HTTPError as error:
        raise YandexError(f"Яндекс Маркет не отвечает ({type(error).__name__})") from None
    if response.status_code >= 400:
        try:
            errors = response.json().get("errors") or []
            detail = "; ".join(str(item.get("message") or item.get("code")) for item in errors)
        except ValueError:
            detail = ""
        if response.status_code in (401, 403):
            detail = detail or "токен не подходит или у него нет нужных доступов"
        raise YandexError(f"Яндекс Маркет: {detail or response.status_code}")
    if "json" in response.headers.get("content-type", ""):
        return response.json()
    return response.content


async def campaigns(key: str) -> list[dict]:
    rows, token = [], None
    while True:
        params = {"limit": 100, **({"pageToken": token} if token else {})}
        data = await request(key, "GET", "v2/campaigns", params=params)
        rows += data.get("campaigns") or []
        token = (data.get("paging") or {}).get("nextPageToken")
        if not token:
            return rows


async def business_orders(key: str, business_id: int, body: dict) -> list[dict]:
    rows, token = [], None
    for _ in range(200):
        params = {"limit": 50, **({"pageToken": token} if token else {})}
        data = await request(
            key, "POST", f"v1/businesses/{business_id}/orders", params=params, body=body,
        )
        rows += data.get("orders") or []
        token = (data.get("paging") or {}).get("nextPageToken")
        if not token:
            break
    return rows


async def set_boxes(key: str, campaign_id: int, order_id: int, items: list[dict]):
    """Все товары заказа в одной коробке."""
    await request(
        key, "PUT", f"v2/campaigns/{campaign_id}/orders/{order_id}/boxes",
        body={"boxes": [{"items": [
            {"id": item["id"], "fullCount": item["count"]} for item in items
        ]}]},
    )


async def set_status(key: str, campaign_id: int, order_id: int, status: str, substatus=None):
    order = {"status": status, **({"substatus": substatus} if substatus else {})}
    await request(
        key, "PUT", f"v2/campaigns/{campaign_id}/orders/{order_id}/status",
        body={"order": order},
    )


async def labels(key: str, campaign_id: int, order_id: int) -> bytes:
    return await request(
        key, "GET", f"v2/campaigns/{campaign_id}/orders/{order_id}/delivery/labels",
        params={"format": "A7"},
    )


async def shipments(key: str, campaign_id: int, date_from: str, date_to: str) -> list[dict]:
    data = await request(
        key, "PUT", f"v2/campaigns/{campaign_id}/first-mile/shipments",
        params={"limit": 30},
        body={"dateFrom": date_from, "dateTo": date_to, "cancelledOrders": False},
    )
    return (data.get("result") or {}).get("shipments") or []


async def confirm_shipment(key: str, campaign_id: int, shipment_id: int):
    await request(
        key, "POST",
        f"v2/campaigns/{campaign_id}/first-mile/shipments/{shipment_id}/confirm", body={},
    )


async def shipment_act(key: str, campaign_id: int, shipment_id: int) -> bytes:
    return await request(
        key, "GET", f"v2/campaigns/{campaign_id}/first-mile/shipments/{shipment_id}/act",
    )

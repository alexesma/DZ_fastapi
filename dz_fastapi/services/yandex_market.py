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


async def set_boxes(
    key: str, campaign_id: int, order_id: int, items: list[dict], marks: dict | None = None
):
    """Все товары заказа в одной коробке; marks: коды маркировки по id товара."""
    lines = []
    for item in items:
        line = {"id": item["id"], "fullCount": item["count"]}
        if (marks or {}).get(item["id"]):
            line["instances"] = [{"cis": code} for code in marks[item["id"]]]
        lines.append(line)
    await request(
        key, "PUT", f"v2/campaigns/{campaign_id}/orders/{order_id}/boxes",
        body={"boxes": [{"items": lines}]},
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


async def offer_mappings(key: str, business_id: int) -> list[dict]:
    rows, token = [], None
    for _ in range(500):
        params = {"limit": 100, **({"pageToken": token} if token else {})}
        data = await request(
            key, "POST", f"v2/businesses/{business_id}/offer-mappings", params=params, body={},
        )
        result = data.get("result") or {}
        rows += result.get("offerMappings") or []
        token = (result.get("paging") or {}).get("nextPageToken")
        if not token:
            break
    return rows


async def warehouse_target(key: str, business_id: int, campaign_id: int) -> dict:
    """Куда передавать остаток: наш склад, а у группы складов — магазин."""
    data = await request(
        key, "POST", f"v3/businesses/{business_id}/warehouses",
        body={"campaignIds": [campaign_id]},
    )
    for item in (data.get("result") or {}).get("warehouses") or []:
        if item.get("campaignId") == campaign_id:
            if item.get("groupInfo"):
                return {"campaignId": campaign_id}
            return {"partnerWarehouseId": item["id"]}
    raise YandexError("В кабинете Маркета не найден склад магазина")


def _rejected(data) -> dict[str, str]:
    return {
        item.get("offerId"): "; ".join(
            str(error.get("message") or error.get("code")) for error in item.get("errors") or []
        ) or "Маркет не принял изменение"
        for item in (data.get("result") or {}).get("rejectedOffers") or []
    }


async def send_stocks(key: str, business_id: int, offers: list[dict]) -> dict[str, str]:
    """Возвращает отклонённые артикулы с причиной."""
    return _rejected(await request(
        key, "POST", f"v4/businesses/{business_id}/offers/stocks/update",
        body={"offers": offers},
    ))


async def send_prices(key: str, business_id: int, prices: dict[str, int]) -> dict[str, str]:
    return _rejected(await request(
        key, "POST", f"v3/businesses/{business_id}/offer-prices/update",
        body={"offers": [
            {"offerId": offer, "price": {"value": value, "currencyId": "RUR"}}
            for offer, value in prices.items()
        ]},
    ))


async def order_stats(key: str, campaign_id: int, date_from: str, date_to: str) -> list[dict]:
    """Продажи, комиссии и выплаты по заказам за период оформления."""
    rows, token = [], None
    for _ in range(200):
        params = {"limit": 200, **({"pageToken": token} if token else {})}
        data = await request(
            key, "POST", f"v2/campaigns/{campaign_id}/stats/orders", params=params,
            body={"dateFrom": date_from, "dateTo": date_to},
        )
        result = data.get("result") or {}
        rows += result.get("orders") or []
        token = (result.get("paging") or {}).get("nextPageToken")
        if not token:
            break
    return rows


async def returns(key: str, campaign_id: int, date_from: str, date_to: str) -> list[dict]:
    rows, token = [], None
    for _ in range(200):
        params = {
            "limit": 100, "fromDate": date_from, "toDate": date_to,
            **({"pageToken": token} if token else {}),
        }
        data = await request(key, "GET", f"v2/campaigns/{campaign_id}/returns", params=params)
        result = data.get("result") or {}
        rows += result.get("returns") or []
        token = (result.get("paging") or {}).get("nextPageToken")
        if not token:
            break
    return rows


async def generate_report(key: str, kind: str, body: dict) -> str:
    data = await request(key, "POST", f"v2/reports/{kind}/generate", body=body)
    return str((data.get("result") or {}).get("reportId") or "")


async def report_info(key: str, business_id: int, report_id: str) -> dict:
    data = await request(
        key, "POST", f"v3/businesses/{business_id}/reports/info",
        body={"reportIds": [report_id]},
    )
    found = ((data.get("result") or {}).get("reports") or [{}])[0]
    if found.get("error"):
        raise YandexError(f"Яндекс Маркет: {found['error'].get('message') or 'отчёт не найден'}")
    return found.get("report") or {}

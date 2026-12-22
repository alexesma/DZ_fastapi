"""Клиент TISS API v2: поиск предложений, заказы и их статусы.

Документация: https://wiki.tiss.ru/ru/api-v2-specification
"""

from base64 import urlsafe_b64encode
from datetime import date, timedelta
from hashlib import sha256
from uuid import uuid4

import httpx
from cryptography.fernet import Fernet, InvalidToken
from sqlalchemy import select

from dz_fastapi.core.config import settings
from dz_fastapi.models.settings import ApiServiceSetting

BASE_URL = "https://api.tiss.ru/v2/"
# Ответы из учётной системы TISS идут несколько секунд.
TIMEOUT = 90


class TissError(Exception):
    def __init__(self, message: str, codes: tuple = ()):
        super().__init__(message)
        self.codes = codes


# Часть сообщений TISS приходит техническими ключами.
MESSAGES = {
    "ValidationExceptions--product-not-found-in-stock": "Товара уже нет в остатках",
    "ValidationExceptions--order-quantity-exceeds-stock-availability":
        "Количество больше остатка",
    "ValidationExceptions--product-price-does-not-match-with-product-offers":
        "Цена изменилась. Повторите поиск",
    "ValidationExceptions--delivery-is-not-allowed": "Доставка с этого склада запрещена",
    "OFFER_NOT_FOUND": "Предложение устарело. Повторите поиск",
}


def _cipher() -> Fernet:
    return Fernet(urlsafe_b64encode(sha256(settings.jwt_secret.encode()).digest()))


async def get_setting(session):
    return await session.scalar(
        select(ApiServiceSetting).where(ApiServiceSetting.service == "tiss")
    )


async def load_key(session) -> str | None:
    row = await get_setting(session)
    if row is None:
        return None
    try:
        return _cipher().decrypt(row.secret.encode()).decode()
    except InvalidToken:
        # сменился секрет приложения: ключ нужно ввести заново
        return None


async def save_key(session, key: str) -> None:
    """Сохраняет только ключ, который TISS принял."""
    await call(key, "GET", "contract/list")
    row = await get_setting(session)
    if row is None:
        row = ApiServiceSetting(service="tiss")
        session.add(row)
    row.secret = _cipher().encrypt(key.encode()).decode()
    await session.commit()


async def call(key: str, method: str, path: str, *, params=None, body=None):
    """Запрос к TISS. Возвращает data; ошибки превращает в TissError."""
    if not key:
        raise TissError("Не задан ключ API TISS")
    headers = {
        "X-External-Api-Key": key,
        "Accept": "application/json",
    }
    try:
        async with httpx.AsyncClient(base_url=BASE_URL, timeout=TIMEOUT) as client:
            response = await client.request(
                method, path, params=params, json=body, headers=headers,
            )
    except httpx.HTTPError:
        raise TissError("TISS не отвечает. Повторите позже") from None
    if response.status_code == 401:
        raise TissError("TISS не принял ключ API")
    if response.status_code == 429:
        raise TissError("Превышен лимит запросов TISS. Подождите минуту")
    try:
        payload = response.json()
    except ValueError:
        raise TissError(f"TISS вернул ошибку {response.status_code}") from None
    if payload.get("isSuccess") is True:
        return payload.get("data")
    errors = payload.get("errors") or []
    codes = tuple(str(row.get("code")) for row in errors)
    text = "; ".join(
        MESSAGES.get(row.get("message")) or MESSAGES.get(row.get("code"))
        or str(row.get("message") or row.get("code"))
        for row in errors
    )
    raise TissError(text or f"TISS вернул ошибку {response.status_code}", codes)


async def references(key: str) -> dict:
    """Действующие договоры и торговые точки партнёра."""
    contracts = (await call(key, "GET", "contract/list"))["items"]
    outlets = (await call(key, "GET", "outlet/list", params={"includeContracts": "true"}))["items"]
    active = [row for row in contracts if not (row.get("blockInfo") or {}).get("isBlocked")]
    return {"contracts": active, "outlets": outlets}


async def products(key: str, code: str) -> list:
    return (await call(key, "GET", "product/search", params={"productCode": code}))["items"]


async def offers(key: str, code: str, brand: str, contract_id: str, outlet_id: str) -> dict:
    # Новый userKey обходит трёхчасовой кэш TISS: цены и остатки всегда свежие.
    return await call(key, "POST", "product/offers/search", body={
        "products": [{"productCode": code, "brandName": brand, "userKey": uuid4().hex}],
        "contractId": contract_id,
        "outletId": outlet_id,
        "maxOffersPerBlock": 20,
        "page": 1,
        "size": 100,
    })


async def search_rows(key: str, contract_id: str, outlet_id: str, code: str) -> list:
    """Предложения по артикулу всех брендов — строками для поиска позиций."""
    brands = list(dict.fromkeys(row["brandName"] for row in await products(key, code)))[:10]
    if not brands:
        return []
    stamp = uuid4().hex
    data = await call(key, "POST", "product/offers/search", body={
        "products": [
            {"productCode": code, "brandName": brand, "userKey": stamp} for brand in brands
        ],
        "contractId": contract_id,
        "outletId": outlet_id,
        "includeAnalogs": False,
        "maxOffersPerBlock": 20,
        "page": 1,
        "size": 100,
    })
    catalog = {row["id"]: row for row in data["products"]}
    rows = []
    for offer in data["items"]:
        part = catalog.get(offer["productId"]) or {}
        delivery = offer.get("deliveryInfo") or {}
        rows.append({
            "searchId": data["searchId"],
            "offerId": offer["offerId"],
            "oem_number": part.get("code") or code,
            "brand_name": (part.get("brand") or {}).get("name"),
            "name": part.get("name"),
            "warehouse": (offer.get("warehouse") or {}).get("name"),
            "own": offer.get("isOwnProduct"),
            "returnable": offer.get("isReturnable"),
            "price": offer["price"],
            "quantity": offer["amount"],
            "multiplicity": offer.get("minPackSize") or 1,
            "delivery_days": delivery.get("workDays"),
            "delivery_date": delivery.get("date"),
        })
    return rows


async def create_order(key: str, order: dict) -> dict:
    """Не повторяется автоматически: каждый вызов создаёт новый заказ."""
    return await call(key, "POST", "order-request/create", body=order)


async def orders(key: str, days: int) -> list:
    today = date.today()
    try:
        data = await call(key, "GET", "orders/list", params={
            "dateFrom": str(today - timedelta(days=days)),
            "dateTo": str(today),
            "includeItems": "true",
            "page": 1,
            # постраничная выдача TISS работает неверно, берём одной страницей
            "size": 100,
        })
    except TissError as error:
        # пустой период TISS отдаёт как ошибку
        if "ORDERS_NOT_FOUND" in error.codes:
            return []
        raise
    return list(reversed(data["items"]))

"""ZZap: заказы покупателей из API продавца (https://b52-api.zzap.pro).

Документация: wiki.zzap.ru/category/api-new. ZZap просит не чаще одного
запроса в 3 секунды. Все заказы ZZap — розничные. Прайс на ZZap уходит
письмом из «Прайсов клиентов», здесь его не дублируем.
"""

import asyncio
import logging
import time
from datetime import timedelta
from decimal import Decimal

import httpx
from cryptography.fernet import InvalidToken
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.autopart import AutoPart, preprocess_oem_number
from dz_fastapi.models.ozon import OzonOfferLink
from dz_fastapi.models.zzap import ZzapOrder, ZzapSettings
from dz_fastapi.services.diadoc_shipment_import import _brand_key, load_brand_index
from dz_fastapi.services.marketplace_orders import build_stock_order
from dz_fastapi.services.tiss import _cipher

logger = logging.getLogger("dz_fastapi")

BASE = "https://b52-api.zzap.pro/api/client/v1"
INTERVAL = 3.0
ACCOUNT = "zzap"
# выполнен, получен, архив, отменён покупателем или продавцом
CLOSED_TRACKS = {11, 153, 169, 10, 142}

_lock = asyncio.Lock()
_last_request = 0.0


class ZzapError(Exception):
    pass


async def get_settings(session) -> ZzapSettings | None:
    return await session.scalar(select(ZzapSettings).limit(1))


def load_key(row: ZzapSettings | None) -> str:
    if row is None:
        return ""
    try:
        return _cipher().decrypt(row.secret.encode()).decode()
    except InvalidToken:
        return ""


def encrypt_key(key: str) -> str:
    return _cipher().encrypt(key.encode()).decode()


async def request(key: str, method: str, path: str, *, params=None, body=None) -> dict:
    global _last_request
    if not key:
        raise ZzapError("Не задан ключ ZZap")
    async with _lock:
        wait = INTERVAL - (time.monotonic() - _last_request)
        if wait > 0:
            await asyncio.sleep(wait)
        try:
            async with httpx.AsyncClient(timeout=60) as client:
                response = await client.request(
                    method, f"{BASE}{path}", params=params, json=body,
                    headers={"zzap-api-key": key},
                )
        except httpx.HTTPError as error:
            raise ZzapError(f"ZZap не отвечает ({type(error).__name__})") from None
        finally:
            _last_request = time.monotonic()
    try:
        data = response.json()
    except ValueError:
        data = {}
    if not isinstance(data, dict):
        data = {}
    if response.status_code >= 400 or data.get("success") is False:
        errors = data.get("errors") or {}
        detail = "; ".join(str(value) for value in errors.values()) if errors else ""
        if response.status_code == 401:
            detail = detail or "ключ не подходит"
        raise ZzapError(f"ZZap: {detail or response.status_code}")
    return data


def _rows(data: dict) -> list[dict]:
    return (data.get("result") or {}).get("data") or []


async def statuses(key: str) -> list[dict]:
    data = await request(key, "GET", "/orders/status", params={"page_size": 100})
    return sorted(_rows(data), key=lambda row: row.get("sort_order") or 0)


async def seller_orders(key: str, date_from: str) -> list[dict]:
    rows, page = [], 1
    while True:
        data = await request(key, "GET", "/orders/seller", params={
            "date_from": date_from, "page": page, "page_size": 100,
        })
        batch = _rows(data)
        rows += batch
        # ZZap отдаёт не больше тысячи строк
        if len(batch) < 100 or page >= 10:
            return rows
        page += 1


async def change_status(key: str, code_order: int, code_track: int, comment: str | None):
    await request(
        key, "POST", f"/orders/{code_order}/status",
        body={"code_track": code_track, **({"response": comment} if comment else {})},
    )


def _quantity(value) -> int:
    digits = "".join(char for char in str(value or "").split(".")[0] if char.isdigit())
    return int(digits or 0)


async def sync_orders(session, days: int = 14) -> dict:
    row = await get_settings(session)
    key = load_key(row)
    if not key:
        raise ZzapError("Сначала сохраните ключ ZZap")
    since = (now_moscow() - timedelta(days=days)).strftime("%Y-%m-%dT00:00:00")
    found = await seller_orders(key, since)
    known = {
        order.code_order: order for order in (await session.scalars(select(ZzapOrder).where(
            ZzapOrder.code_order.in_([int(item["code_order"]) for item in found])
        ))).all()
    }
    new = 0
    for data in found:
        code = int(data["code_order"])
        order = known.get(code)
        if order is None:
            order = known[code] = ZzapOrder(code_order=code)
            session.add(order)
            new += 1
        order.partnumber = str(data.get("partnumber") or "")[:255]
        order.brand = str(data.get("class_man") or "")[:255]
        order.quantity = _quantity(data.get("qty_order"))
        order.price = Decimal(str(data.get("price_orig") or data.get("price_v2") or 0))
        order.code_track = data.get("code_track")
        order.status_name = str(data.get("class_track") or "")[:255] or None
        order.ordered_at = str(data.get("create_date") or "")[:32] or None
        order.payload = data
    taken = await _take_open(session, row, list(known.values()))
    row.synced_at, row.sync_error = now_moscow(), None
    await session.commit()
    return {"loaded": len(found), "new": new, "taken": taken}


async def _take_open(session, row: ZzapSettings, orders: list[ZzapOrder]) -> int:
    """Действующие заказы сразу в комплектацию. Резерв снимается по общему сроку."""
    if not row.customer_id or not row.warehouse_id:
        return 0
    await session.flush()
    waiting = [
        order.code_order for order in orders
        if order.code_track not in CLOSED_TRACKS and not order.customer_order_id
    ]
    taken = 0
    for code in waiting:
        try:
            async with session.begin_nested():
                await take(session, code)
            taken += 1
        except ValueError as error:
            order = await session.scalar(
                select(ZzapOrder).where(ZzapOrder.code_order == code)
            )
            order.error = str(error)[:500]
    return taken


def offer_id(order: ZzapOrder) -> str:
    return f"{order.brand}|{order.partnumber}"[:255]


async def offer_link(session, order: ZzapOrder) -> OzonOfferLink | None:
    """Ручная привязка или деталь того же артикула и бренда (с синонимами)."""
    link = await session.scalar(select(OzonOfferLink).where(
        OzonOfferLink.account_id == ACCOUNT, OzonOfferLink.offer_id == offer_id(order),
    ))
    if link is not None:
        return link
    brands = await load_brand_index(session)
    brand_id = brands.id_by_key.get(_brand_key(order.brand))
    number = preprocess_oem_number(order.partnumber)
    if brand_id is None or not number:
        return None
    parts = [
        part_id for part_id, part_brand in (await session.execute(
            select(AutoPart.id, AutoPart.brand_id).where(AutoPart.oem_number == number)
        )).all() if brands.canonical(part_brand) == brand_id
    ]
    if len(parts) != 1:
        return None
    link = OzonOfferLink(
        account_id=ACCOUNT, offer_id=offer_id(order), autopart_id=parts[0],
        vat_rate=Decimal("0.00"),
    )
    session.add(link)
    await session.flush()
    return link


async def take(session, code_order: int) -> int:
    """Розничный складской заказ по заказу ZZap: появляется в комплектации."""
    row = await get_settings(session)
    if not row or not row.customer_id or not row.warehouse_id:
        raise ValueError("Выберите контрагента и склад в настройках ZZap")
    order = await session.scalar(
        select(ZzapOrder).where(ZzapOrder.code_order == code_order).with_for_update()
    )
    if order is None:
        raise ValueError("Заказ не найден")
    if order.customer_order_id:
        raise ValueError("Заказ уже в комплектации")
    order.customer_order_id = await build_stock_order(
        session, customer_id=row.customer_id, warehouse_id=row.warehouse_id,
        source="zzap", origin="zzap", account=ACCOUNT, number=order.code_order,
        link=lambda _: offer_link(session, order),
        lines=[{
            "offer": order.partnumber, "count": order.quantity, "price": order.price,
            "payload": {"zzap_code_order": order.code_order},
        }],
    )
    order.error = None
    return order.customer_order_id


async def run_zzap_orders_task(app) -> None:
    async with app.state.session_factory() as session:
        if not load_key(await get_settings(session)):
            return
        try:
            await sync_orders(session, days=3)
        except (ZzapError, SQLAlchemyError) as error:
            logger.warning("ZZap orders sync failed: %s", error)
            await session.rollback()
            row = await get_settings(session)
            row.sync_error = str(error)[:500]
            await session.commit()

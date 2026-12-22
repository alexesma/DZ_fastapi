"""Клиент REST API Форум-Авто: поиск, заказ и статусы.

Документация: https://api.forum-auto.ru/docs/index.php
Корзины нет: addGoodsToOrder сразу создаёт настоящий заказ.
"""

import logging
from datetime import date

import httpx

from dz_fastapi.services.supplier_soap import TIMEOUT, SupplierApiError, number, whole

TITLE = "Forum-Auto"
BASE_URL = "https://api.forum-auto.ru/v2/"
# коды состояний: 30 подтверждён, 50 на комплектации, 90 можно забрать
RESERVED = (30, 50, 90)
CANCELLED, ISSUED = 0, 100
ORDER_NOT_FOUND = (21, 26)


class _HidePassword(logging.Filter):
    # логин и пароль Форум-Авто принимает в адресе, а httpx пишет адрес в лог
    def filter(self, record):
        return "api.forum-auto.ru" not in record.getMessage()


logging.getLogger("httpx").addFilter(_HidePassword())


class ForumError(SupplierApiError):
    def __init__(self, message: str, code: int | None = None):
        super().__init__(message)
        self.code = code


async def _call(method: str, creds: dict, **params):
    query = {"login": creds["login"], "pass": creds["password"], **params}
    try:
        async with httpx.AsyncClient(base_url=BASE_URL, timeout=TIMEOUT) as client:
            response = await client.get(method, params=query)
    except httpx.HTTPError:
        raise ForumError("Forum-Auto не отвечает. Повторите позже") from None
    try:
        payload = response.json()
    except ValueError:
        raise ForumError(f"Forum-Auto вернул ошибку {response.status_code}") from None
    error = payload.get("errors") if isinstance(payload, dict) else None
    if error:
        code = whole(error.get("FaultCode"))
        raise ForumError(f"Forum-Auto: {error.get('FaultString')}", code)
    if response.status_code != 200:
        raise ForumError(f"Forum-Auto вернул ошибку {response.status_code}")
    return payload


def _list(payload) -> list:
    if isinstance(payload, dict):
        # один заказ или словарь с порядковыми ключами
        payload = [payload] if "did" in payload else list(payload.values())
    return [row for row in payload or [] if isinstance(row, dict)]


async def check(creds: dict) -> None:
    await _call("clientInfo", creds)


async def search_rows(creds: dict, oem: str) -> list:
    try:
        payload = await _call("listGoods", creds, art=oem, cross=0)
    except ForumError as error:
        if error.code in (20, 27):
            return []
        raise
    rows = []
    for index, row in enumerate(_list(payload)):
        price = number(row.get("price"))
        if not price or not row.get("gid"):
            continue
        rows.append({
            "offerId": f"forum:{index}:{row['gid']}:{row.get('whse')}:{price}",
            "oem_number": row.get("art") or oem,
            "brand_name": row.get("brand"),
            "name": row.get("name"),
            "warehouse": row.get("whse") or "",
            "returnable": whole(row.get("is_returnable")) != 0,
            "price": price,
            "quantity": whole(row.get("num")),
            "multiplicity": max(whole(row.get("kr")) or 1, 1),
            "delivery_days": whole(row.get("d_deliv")),
            "ref": {"gid": row["gid"]},
        })
    return rows


async def place(creds: dict, lines: list) -> tuple[dict, list]:
    """Заказать строки по одной. Возвращает ошибки по строкам и номера заказов.

    eid — номер нашей строки: повтор не задваивает, а меняет количество.
    """
    failed, numbers = {}, []
    for reference, item, offer in lines:
        try:
            payload = await _call(
                "addGoodsToOrder", creds, tid=offer["ref"]["gid"], num=item.quantity,
                eid=item.id, eoid=item.supplier_order_id,
            )
        except ForumError as error:
            failed[reference] = (
                str(error) if error.code is not None
                else "нет ответа, проверьте на сайте Forum-Auto"
            )
            continue
        for order in _list(payload):
            did = str(order.get("did") or "")
            if did and did not in numbers:
                numbers.append(did)
    return failed, numbers


def _rows(orders: list) -> list:
    rows = []
    for order in orders:
        state = whole(order.get("statusId"))
        for line in _list(order.get("arTovs")):
            confirmed = None
            if state == CANCELLED:
                confirmed = 0
            elif state == ISSUED:
                confirmed = whole(line.get("k3")) or 0
            elif state in RESERVED:
                confirmed = whole(line.get("k2"))
            rows.append({
                "reference": f"DZ{line.get('eid')}",
                "number": order.get("nr") or order.get("did"),
                "did": str(order.get("did")),
                "date": str(order.get("dtc") or "")[:10],
                "brand": line.get("brand"),
                "oem": line.get("nr"),
                "quantity": whole(line.get("k1")) or 0,
                "price": number(line.get("price")),
                "status": order.get("status") or f"статус {state}",
                "final": state in (CANCELLED, ISSUED),
                "confirmed": confirmed,
            })
    return rows


async def _orders(creds: dict, did: str | int = 0) -> list:
    try:
        return _list(await _call("listOrders", creds, did=did))
    except ForumError as error:
        if error.code in ORDER_NOT_FOUND:
            return []
        raise


async def orders(creds: dict, days: int) -> list:
    """Только действующие: выданные и отменённые Форум-Авто в списке не отдаёт."""
    return _rows(await _orders(creds))


async def tracked_rows(creds: dict, references: list, numbers: list, date_from: date) -> list:
    active = await _orders(creds)
    seen = {str(order.get("did")) for order in active}
    for did in numbers:
        # выданный или отменённый заказ виден только по своему номеру
        if did not in seen:
            active += await _orders(creds, did)
    return _rows(active)

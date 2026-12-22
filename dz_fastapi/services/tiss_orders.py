"""Заказы поставщику TISS по API: отправка и отслеживание наравне с прочими."""

import logging
from datetime import timedelta

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.partner import SUPPLIER_ORDER_STATUS, SupplierOrder
from dz_fastapi.services import tiss
from dz_fastapi.services.order_status_mapping import normalize_external_status_text
from dz_fastapi.services.supplier_order_state import set_supplier_item_decision

logger = logging.getLogger("dz_fastapi")

STATUSES = {
    "Draft": "не обработан", "Processing": "в работе", "Ready": "готов к выдаче",
    "Shipped": "отгружен", "Cancelled": "отменён", "Error": "ошибка",
}
FINAL = ("Shipped", "Cancelled")
ZERO_ID = "00000000-0000-0000-0000-000000000000"
TRACKING_PERIOD = timedelta(days=60)


def label(status: str) -> str:
    return f"TISS: {STATUSES.get(status, status)}"


def clean(value) -> str:
    return "".join(char for char in str(value or "").upper() if char.isalnum())


async def handles(session: AsyncSession, provider_id: int) -> bool:
    """Заказы этому поставщику уходят по API TISS."""
    row = await tiss.get_setting(session)
    return bool(row and row.provider_id == provider_id)


def choose_offer(rows: list, item, error=tiss.TissError) -> dict:
    """Предложение на ровно эту деталь: хватает остатка и не дороже заказанного."""
    brand = item.brand_name or ""
    title = f"{brand} {item.oem_number}"
    found = [
        row for row in rows
        if clean(row["oem_number"]) == clean(item.oem_number)
        and clean(row["brand_name"]) == clean(brand)
    ]
    if not found:
        raise error(f"{title}: нет предложений")
    found = [
        row for row in found
        # остаток None — поставщик его не передаёт
        if (row["quantity"] is None or row["quantity"] >= item.quantity)
        and item.quantity % row["multiplicity"] == 0
    ]
    if not found:
        raise error(f"{title}: не хватает остатка или не та кратность")
    if item.max_delivery_day is not None:
        # заказывали конкретный срок: дешёвое, но более долгое предложение не берём
        found = [
            row for row in found
            if row["delivery_days"] is None or row["delivery_days"] <= item.max_delivery_day
        ]
        if not found:
            raise error(f"{title}: срок поставки увеличился")
    if item.price is not None:
        cheap = [row for row in found if row["price"] <= float(item.price)]
        if not cheap:
            price = min(row["price"] for row in found)
            raise error(f"{title}: подорожало до {price}")
        found = cheap
    return min(found, key=lambda row: (row["price"], row["delivery_days"] or 0))


async def _pick_offer(key: str, setting, item) -> dict:
    rows = await tiss.search_rows(key, setting.contract_id, setting.outlet_id, item.oem_number)
    return choose_offer(rows, item)


async def send_order(session: AsyncSession, order: SupplierOrder) -> None:
    """Весь заказ целиком или ничего: иначе непонятно, что осталось заказать."""
    setting = await tiss.get_setting(session)
    key = await tiss.load_key(session)
    if not (key and setting.contract_id and setting.outlet_id and setting.phone):
        raise tiss.TissError("Заполните ключ, договор, торговую точку и телефон TISS")
    lines = []
    for item in order.items:
        offer = await _pick_offer(key, setting, item)
        lines.append({
            "searchId": offer["searchId"], "offerId": offer["offerId"],
            "quantity": item.quantity, "price": offer["price"],
        })
    result = await tiss.create_order(key, {
        "contractId": setting.contract_id,
        "outletId": setting.outlet_id,
        "phoneNumber": setting.phone,
        "comment": f"Заказ DZ {order.id}",
        "excludeOnPriceIncrease": True,
        "items": lines,
    })
    order.external_request_id = result["id"]


def apply_statuses(order: SupplierOrder, records: list) -> None:
    """Перенести ответ TISS в заказ поставщику."""
    real = [row for row in records if row["id"] != ZERO_ID]
    # нулевой id со статусом не «отменён» — запрос ещё не обработан
    pending = any(
        row["id"] == ZERO_ID and row["status"] in ("Draft", "Processing") for row in records
    )
    statuses = [row["status"] for row in real] or [row["status"] for row in records]
    if not statuses:
        return
    status = next((value for value in statuses if value not in FINAL), statuses[0])
    if "Shipped" in statuses and all(value in FINAL for value in statuses):
        status = "Shipped"
    now = now_moscow()
    order.response_status_raw = label(status)
    order.response_status_normalized = normalize_external_status_text(label(status))
    order.response_status_synced_at = now
    if pending or status == "Error":
        return

    confirmed, prices = {}, {}
    for record in real:
        for line in record.get("products") or []:
            if line.get("status") == "Cancelled":
                continue
            code = clean(line.get("productCode"))
            confirmed[code] = confirmed.get(code, 0) + int(line.get("quantity") or 0)
            prices[code] = line.get("price")
    for item in order.items:
        code = clean(item.oem_number)
        # одна деталь может стоять в заказе несколькими строками
        quantity = min(confirmed.get(code, 0), item.quantity)
        confirmed[code] = confirmed.get(code, 0) - quantity
        if item.confirmed_quantity != quantity:
            set_supplier_item_decision(item, confirmed_quantity=quantity, source="supplier")
        if prices.get(code) is not None:
            item.response_price = prices[code]
        item.response_status_raw = order.response_status_raw
        item.response_status_normalized = order.response_status_normalized
        item.response_status_synced_at = now


async def sync_statuses(session: AsyncSession) -> dict:
    key = await tiss.load_key(session)
    if not key:
        return {"checked": 0, "errors": 0}
    finished = [normalize_external_status_text(label(value)) for value in FINAL]
    orders = (await session.scalars(
        select(SupplierOrder)
        .where(
            SupplierOrder.external_request_id.is_not(None),
            SupplierOrder.status == SUPPLIER_ORDER_STATUS.SENT,
            SupplierOrder.sent_at >= now_moscow() - TRACKING_PERIOD,
            or_(
                SupplierOrder.response_status_normalized.is_(None),
                SupplierOrder.response_status_normalized.not_in(finished),
            ),
        )
        .options(selectinload(SupplierOrder.items))
    )).all()
    errors = 0
    for order in orders:
        try:
            data = await tiss.call(key, "GET", "orders/by-request/get", params={
                "requestId": order.external_request_id, "includeItems": "true",
            })
            apply_statuses(order, data["items"])
        except tiss.TissError as error:
            errors += 1
            logger.warning("TISS status of supplier order %s: %s", order.id, error)
    await session.commit()
    return {"checked": len(orders), "errors": errors}

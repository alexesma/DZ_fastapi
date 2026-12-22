"""Деньги по заказам Яндекс Маркета: сколько получим или должны."""

from decimal import Decimal

from dz_fastapi.services.yandex_stock import links_of, our_price

FEE_NAMES = {
    "FEE": "Размещение товара",
    "LOYALTY_PARTICIPATION_FEE": "Программа лояльности и отзывы за баллы",
    "AUCTION_PROMOTION": "Буст продаж",
    "DELIVERY_TO_CUSTOMER": "Доставка покупателю",
    "DELIVERY_TO_BUSINESS_CUSTOMER": "Доставка юрлицу",
    "EXPRESS_DELIVERY_TO_CUSTOMER": "Экспресс-доставка",
    "AGENCY": "Приём платежа покупателя",
    "AGENCY_COMMISSION_3PL": "Услуги перевозки",
    "PAYMENT_TRANSFER": "Перевод платежа",
    "RETURNED_ORDERS_STORAGE": "Хранение возвратов",
    "SORTING": "Обработка заказа",
    "INTAKE_SORTING": "Организация забора заказа",
    "RETURN_PROCESSING": "Обработка возвратов",
}


def _sum(values) -> Decimal:
    return sum((Decimal(str(value or 0)) for value in values), Decimal("0"))


def order_money(order: dict) -> dict:
    status = str(order.get("status") or "")
    cancelled = status.startswith("CANCELLED") or status in ("RETURNED", "LOST")
    items = order.get("items") or []
    sale = Decimal("0") if cancelled else _sum(
        price.get("total") for item in items for price in item.get("prices") or []
    )
    fees = [
        (FEE_NAMES.get(fee.get("type"), str(fee.get("type"))), _sum([fee.get("actual")]))
        for fee in order.get("commissions") or []
    ]
    net = sale - sum((amount for _, amount in fees), Decimal("0"))
    paid = sum((
        _sum([payment.get("total")]) * (-1 if payment.get("type") == "REFUND" else 1)
        for payment in order.get("payments") or []
    ), Decimal("0"))
    if cancelled:
        state = "debt" if net < 0 else "cancelled"
    elif status in ("DELIVERED", "PARTIALLY_DELIVERED", "PARTIALLY_RETURNED"):
        state = "accrued"
    else:
        state = "waiting"
    return {
        "order_id": order.get("id"),
        "date": order.get("creationDate"),
        "state": state,
        "items": [{
            "offer_id": item.get("shopSku"), "name": item.get("offerName"),
            "count": item.get("count"),
        } for item in items],
        "sale": float(sale),
        "fees": [{"name": name, "amount": float(amount)} for name, amount in fees if amount],
        "net": float(net),
        "paid": float(paid),
    }


async def add_costs(session, settings_row, rows: list[dict]) -> None:
    """Наша оптовая за заказ и что остаётся после неё."""
    offers = {item["offer_id"] for row in rows for item in row["items"]}
    links = await links_of(session, settings_row, offers)
    prices = {}
    for row in rows:
        cost = Decimal("0")
        for item in row["items"]:
            part_id = links.get(item["offer_id"])
            if part_id not in prices:
                prices[part_id] = (
                    await our_price(session, settings_row, part_id) if part_id else None
                )
            if prices[part_id] is None:
                cost = None
                break
            cost += prices[part_id] * int(item["count"] or 0)
        sold = row["state"] in ("accrued", "waiting")
        row["cost"] = float(cost) if cost is not None and sold else None
        row["profit"] = (
            float(Decimal(str(row["net"])) - cost) if cost is not None and sold else None
        )

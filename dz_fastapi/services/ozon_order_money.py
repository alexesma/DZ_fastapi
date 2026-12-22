"""Сколько Ozon начислил по каждой позиции каждого отправления."""

from datetime import date, datetime, timedelta
from decimal import Decimal

from dz_fastapi.services.ozon_seller import MOSCOW, _amount

# Три строки Ozon про саму продажу: вместе это цена минус комиссия
SALE = ("Стоимость товара", "Баллы за скидки Ozon", "Комиссия за продажу")
# То же, что в тарифе Ozon: последняя и первая миля, магистраль
LOGISTICS = (
    "Логистика", "Доставка до места выдачи", "Доставка до места выдачи силами Ozon",
    "Обработка отправления Drop-off партнёрами", "Доставка отправления до СЦ партнёрами",
)


def _day(value) -> date | None:
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(MOSCOW).date()
    except ValueError:
        return None


def order_money(postings, days, start: date, end: date, today: date) -> list[dict]:
    """postings — [(номер, payload)], days — [(дата, операции)] начислений."""
    by_number = {}
    for day, entries in days:
        for entry in entries:
            number, sku = entry.get("posting_number"), entry.get("sku")
            if number and sku:
                by_number.setdefault((str(number), str(sku)), []).append({**entry, "date": day})
    rows = []
    for number, payload in sorted(
        postings, key=lambda row: str(row[1].get("in_process_at") or ""), reverse=True
    ):
        created = _day(payload.get("in_process_at") or payload.get("created_at"))
        if created is None or not start <= created <= end:
            continue
        for product in payload.get("products") or []:
            sku = str(product.get("sku"))
            # плату за товар (эквайринг) Ozon пишет на номер заказа, без хвоста отправления
            order_number = payload.get("order_number") or number.rsplit("-", 1)[0]
            found = by_number.pop((number, sku), []) + by_number.pop((order_number, sku), [])
            total = sum((_amount(row["amount"]) for row in found), Decimal(0))
            quantity = int(product.get("quantity") or 0)
            price = _amount(product.get("price")) * quantity
            proceeds, costs = Decimal(0), {}
            for row in found:
                if row["label"] in SALE:
                    proceeds += _amount(row["amount"])
                else:
                    costs[row["label"]] = costs.get(row["label"], 0) + _amount(row["amount"])
            sold = proceeds >= Decimal("0.01")
            # пока товар в пути, доставку уже списали, а продажу ещё не начислили
            finished = payload.get("status") in ("cancelled", "delivered")
            if total < 0 and (sold or finished):
                state = "debt"
            elif sold:
                state = "accrued"
            elif payload.get("status") == "cancelled" or created < today - timedelta(days=45):
                state = "none"
            else:
                state = "waiting"
            lines = [("Продали за", price), ("Комиссия Ozon", proceeds - price)] if sold else []
            # возврат денег покупателю сворачивается в ноль и в расклад не идёт
            if not sold and proceeds:
                lines.append(("Возврат продажи", proceeds))
            lines += sorted(costs.items(), key=lambda row: row[1])
            rows.append({
                "key": f"{number}:{sku}",
                "posting_number": number,
                "date": str(created),
                "offer_id": product.get("offer_id"),
                "name": product.get("name"),
                "quantity": quantity,
                "order_amount": float(price),
                "status": payload.get("status"),
                "state": state,
                "total": float(total) if found else None,
                "lines": [
                    {"label": label, "amount": float(amount)}
                    for label, amount in lines if amount
                ],
            })
    return rows


def typical_logistics(rows, offer_id) -> dict:
    """Сколько обычно стоила доставка этого товара: средняя половина продаж за штуку."""
    costs = sorted(
        -sum(line["amount"] for line in row["lines"] if line["label"] in LOGISTICS)
        / row["quantity"]
        for row in rows
        if row["offer_id"] == offer_id and row["state"] == "accrued" and row["quantity"]
    )
    costs = [cost for cost in costs if cost > 0]
    if not costs:
        return {"usual_count": 0, "usual_min": None, "usual_max": None}
    edge = len(costs) // 4
    return {
        "usual_count": len(costs),
        "usual_min": round(costs[edge], 2),
        "usual_max": round(costs[-1 - edge], 2),
    }

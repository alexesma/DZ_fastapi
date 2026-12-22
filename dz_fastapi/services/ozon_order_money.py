"""Сколько Ozon начислил по каждой позиции каждого отправления."""

from datetime import date, datetime, timedelta
from decimal import Decimal

from dz_fastapi.services.ozon_seller import MOSCOW, _amount

SALE = "Стоимость товара"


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
            if any(row["label"] == SALE for row in found):
                state = "debt" if total < 0 else "accrued"
            # пока товар в пути, доставку уже списали, а продажу ещё не начислили
            elif total < 0 and payload.get("status") in ("cancelled", "delivered"):
                state = "debt"
            elif payload.get("status") == "cancelled" or created < today - timedelta(days=45):
                state = "none"
            else:
                state = "waiting"
            quantity = int(product.get("quantity") or 0)
            price = _amount(product.get("price"))
            rows.append({
                "key": f"{number}:{sku}",
                "posting_number": number,
                "date": str(created),
                "offer_id": product.get("offer_id"),
                "name": product.get("name"),
                "quantity": quantity,
                "order_amount": float(price * quantity),
                "status": payload.get("status"),
                "state": state,
                "total": float(total) if found else None,
                "lines": [
                    {"date": row["date"], "label": row["label"],
                     "amount": float(_amount(row["amount"]))}
                    for row in sorted(found, key=lambda row: (row["date"], row["label"]))
                ],
            })
    return rows

"""Свод отчёта реализации Wildberries по основаниям оплаты."""

from decimal import Decimal

# поле строки WB -> наше имя
AMOUNTS = {
    "retailAmount": "sales",
    "forPay": "for_pay",
    "deliveryService": "logistics",
    "paidStorage": "storage",
    "paidAcceptance": "acceptance",
    "penalty": "penalty",
    "deduction": "deduction",
    "additionalPayment": "adjustment",
}
# эти суммы WB удерживает из выплаты
CHARGES = ("logistics", "storage", "acceptance", "penalty", "deduction")


def summarize(rows: list[dict]) -> dict:
    groups: dict[str, dict] = {}
    total = {name: Decimal("0") for name in AMOUNTS.values()}
    for row in rows:
        title = row.get("sellerOperName") or row.get("docTypeName") or "Прочее"
        group = groups.setdefault(
            title, {"count": 0, **{name: Decimal("0") for name in AMOUNTS.values()}}
        )
        group["count"] += 1
        # суммы возвратов приходят положительными
        sign = -1 if row.get("docTypeName") == "Возврат" else 1
        for field, name in AMOUNTS.items():
            value = Decimal(str(row.get(field) or 0))
            if name in ("sales", "for_pay"):
                value *= sign
            group[name] += value
            total[name] += value
    total["result"] = total["for_pay"] - sum(total[name] for name in CHARGES)
    return {
        "rows": len(rows),
        "total": {name: float(value) for name, value in total.items()},
        "items": [
            {"title": title, "count": group["count"],
             **{name: float(group[name]) for name in AMOUNTS.values()}}
            for title, group in sorted(groups.items())
        ],
    }

"""Заказы, которые требуют внимания менеджера.

Собирает в одном месте то, что раньше приходилось искать по разным
страницам: заказы поставщикам с ошибкой отправки или без ответа, письма
клиентам, которые не ушли, и поставщики, которым заказы уходят на заглушку.
Ничего не меняет в данных.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.partner import (
    SUPPLIER_ORDER_STATUS,
    CustomerOrder,
    CustomerOrderItem,
    Provider,
    SupplierOrder,
    SupplierOrderItem,
    SupplierReceipt,
    SupplierReceiptItem,
)

UNSENT_AFTER_HOURS = 24
NO_RESPONSE_AFTER_HOURS = 24
LOOKBACK_DAYS = 14
LIST_LIMIT = 20
PRICE_CHANGE_PCT = 2.0


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value else None


def _age_hours(value: datetime | None, now: datetime) -> int | None:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=now.tzinfo)
    return max(int((now - value).total_seconds() // 3600), 0)


async def collect_order_attention(
    session: AsyncSession,
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    now = now or now_moscow()
    since = now - timedelta(days=LOOKBACK_DAYS)

    failed_rows = (
        await session.execute(
            select(SupplierOrder, Provider.name)
            .join(Provider, Provider.id == SupplierOrder.provider_id)
            .where(
                SupplierOrder.status == SUPPLIER_ORDER_STATUS.ERROR,
            )
            .order_by(SupplierOrder.created_at.desc())
        )
    ).all()

    unsent_rows = (
        await session.execute(
            select(SupplierOrder, Provider.name)
            .join(Provider, Provider.id == SupplierOrder.provider_id)
            .where(
                SupplierOrder.status.in_(
                    (SUPPLIER_ORDER_STATUS.NEW, SUPPLIER_ORDER_STATUS.SCHEDULED)
                ),
                SupplierOrder.created_at <= now - timedelta(hours=UNSENT_AFTER_HOURS),
            )
            .order_by(SupplierOrder.created_at.asc())
        )
    ).all()

    waiting_item = (
        select(SupplierOrderItem.id)
        .where(
            SupplierOrderItem.supplier_order_id == SupplierOrder.id,
            SupplierOrderItem.confirmed_quantity.is_(None),
            func.coalesce(SupplierOrderItem.received_quantity, 0) < SupplierOrderItem.quantity,
            SupplierOrderItem.auto_refused_at.is_(None),
        )
        .exists()
    )
    no_response_rows = (
        await session.execute(
            select(SupplierOrder, Provider.name)
            .join(Provider, Provider.id == SupplierOrder.provider_id)
            .where(
                SupplierOrder.status == SUPPLIER_ORDER_STATUS.SENT,
                SupplierOrder.sent_to_stub.is_(False),
                SupplierOrder.sent_at <= now - timedelta(hours=NO_RESPONSE_AFTER_HOURS),
                SupplierOrder.sent_at >= since,
                waiting_item,
            )
            .order_by(SupplierOrder.sent_at.asc())
        )
    ).all()

    stub_rows = (
        await session.execute(
            select(Provider.id, Provider.name, func.count(SupplierOrder.id))
            .join(SupplierOrder, SupplierOrder.provider_id == Provider.id)
            .where(
                SupplierOrder.sent_to_stub.is_(True),
                SupplierOrder.sent_at >= since,
            )
            .group_by(Provider.id, Provider.name)
            .order_by(func.count(SupplierOrder.id).desc())
        )
    ).all()

    reply_rows = (
        await session.execute(
            select(CustomerOrder.id, CustomerOrder.order_number, CustomerOrder.error_details)
            .where(
                CustomerOrder.reply_state == "failed",
                CustomerOrder.deleted_at.is_(None),
                CustomerOrder.received_at >= since,
            )
            .order_by(CustomerOrder.received_at.desc())
        )
    ).all()

    # Formal receipts carry the total including VAT. Historical imports could
    # store the XML unit price before VAT, so compare on the same gross basis.
    gross_receipt_price = (
        select(func.sum(SupplierReceiptItem.total_price_with_vat)
               / func.nullif(func.sum(SupplierReceiptItem.received_quantity), 0))
        .join(SupplierReceipt, SupplierReceipt.id == SupplierReceiptItem.receipt_id)
        .where(
            SupplierReceiptItem.supplier_order_item_id == SupplierOrderItem.id,
            SupplierReceiptItem.received_quantity > 0,
            SupplierReceipt.posted_at.is_not(None),
            SupplierReceipt.is_technical.is_(False),
            SupplierReceipt.replaced_at.is_(None),
        )
        .having(func.count(SupplierReceiptItem.id) == func.count(
            SupplierReceiptItem.total_price_with_vat
        ))
        .correlate(SupplierOrderItem)
        .scalar_subquery()
    )
    comparable_price = func.coalesce(gross_receipt_price, SupplierOrderItem.response_price)
    price_rows = (
        await session.execute(
            select(
                SupplierOrderItem,
                SupplierOrder.id,
                Provider.name,
                CustomerOrderItem.requested_price,
                comparable_price.label("comparable_price"),
            )
            .join(SupplierOrder, SupplierOrder.id == SupplierOrderItem.supplier_order_id)
            .join(Provider, Provider.id == SupplierOrder.provider_id)
            .outerjoin(
                CustomerOrderItem,
                CustomerOrderItem.id == SupplierOrderItem.customer_order_item_id,
            )
            .where(
                SupplierOrder.created_at >= since,
                comparable_price.is_not(None),
                SupplierOrderItem.price > 0,
                func.abs(comparable_price - SupplierOrderItem.price) * 100
                > SupplierOrderItem.price * PRICE_CHANGE_PCT,
            )
            .order_by(SupplierOrder.created_at.desc())
        )
    ).all()
    price_entries = []
    for item, order_id, provider_name, customer_price, comparable in price_rows:
        ordered = float(item.price)
        answered = float(comparable)
        price_entries.append({
            "supplier_order_id": order_id,
            "provider_name": provider_name,
            "oem": item.oem_number,
            "brand": item.brand_name,
            "ordered_price": ordered,
            "response_price": answered,
            "change_pct": round((answered - ordered) / ordered * 100, 1),
            "above_customer_price": bool(
                customer_price is not None and answered > float(customer_price)
            ),
        })
    # Снижение цены — информация, превышение закупочной цены — задача менеджера.
    price_increases = [
        entry for entry in price_entries if entry["response_price"] > entry["ordered_price"]
    ]
    price_decreases = [
        entry for entry in price_entries if entry["response_price"] < entry["ordered_price"]
    ]
    price_increases.sort(key=lambda e: (not e["above_customer_price"], -abs(e["change_pct"])))
    price_decreases.sort(key=lambda e: -abs(e["change_pct"]))

    def supplier_entry(order: SupplierOrder, name: str, moment: datetime | None) -> dict:
        return {
            "id": order.id,
            "provider_id": order.provider_id,
            "provider_name": name,
            "age_hours": _age_hours(moment, now),
            "attempts": int(order.send_attempts or 0),
            "error": (order.last_send_error or "")[:300] or None,
        }

    return {
        "generated_at": _iso(now),
        "thresholds": {
            "unsent_after_hours": UNSENT_AFTER_HOURS,
            "no_response_after_hours": NO_RESPONSE_AFTER_HOURS,
            "lookback_days": LOOKBACK_DAYS,
        },
        "supplier_orders_failed": {
            "count": len(failed_rows),
            "items": [
                supplier_entry(order, name, order.created_at)
                for order, name in failed_rows[:LIST_LIMIT]
            ],
        },
        "supplier_orders_unsent": {
            "count": len(unsent_rows),
            "items": [
                supplier_entry(order, name, order.created_at)
                for order, name in unsent_rows[:LIST_LIMIT]
            ],
        },
        "supplier_orders_no_response": {
            "count": len(no_response_rows),
            "items": [
                supplier_entry(order, name, order.sent_at)
                for order, name in no_response_rows[:LIST_LIMIT]
            ],
        },
        "supplier_price_changed": {
            "count": len(price_increases),
            "above_customer_price": sum(e["above_customer_price"] for e in price_increases),
            "items": price_increases[:LIST_LIMIT],
        },
        "supplier_price_decreased": {
            "count": len(price_decreases),
            "items": price_decreases[:LIST_LIMIT],
        },
        "providers_on_stub": {
            "count": len(stub_rows),
            "items": [
                {"provider_id": pid, "provider_name": name, "orders": int(total)}
                for pid, name, total in stub_rows[:LIST_LIMIT]
            ],
        },
        "customer_replies_failed": {
            "count": len(reply_rows),
            "items": [
                {
                    "id": order_id,
                    "order_number": number,
                    "error": (error or "")[:300] or None,
                }
                for order_id, number, error in reply_rows[:LIST_LIMIT]
            ],
        },
    }

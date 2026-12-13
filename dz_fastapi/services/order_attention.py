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
    Provider,
    SupplierOrder,
    SupplierOrderItem,
)

UNSENT_AFTER_HOURS = 24
NO_RESPONSE_AFTER_HOURS = 24
LOOKBACK_DAYS = 14
LIST_LIMIT = 20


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
                SupplierOrder.created_at >= since,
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
                Provider.order_stub_enabled.is_(True),
                SupplierOrder.created_at >= since,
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

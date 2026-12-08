"""Вечернее закрытие заказов оптовых клиентов.

В 21:00 рабочего дня позиции, по которым поставщик так и не дал приход,
уходят клиенту в отказ:

* по заказу клиента уже есть реализация — остальные позиции в отказ;
* или срок вышел: следующий рабочий день после получения заказа, 21:00
  (пятница и суббота → понедельник, понедельник → вторник).

Полученное, но ещё не отгруженное количество не трогаем, позиции «со склада»
тоже. Статус заказа «отгружено / частично» пересчитывается здесь же.
"""

from __future__ import annotations

import logging
import os
from datetime import date, datetime, time, timedelta
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from dz_fastapi.core.time import MOSCOW_TZ, now_moscow
from dz_fastapi.models.inventory import (
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
)
from dz_fastapi.models.partner import (
    CUSTOMER_ORDER_ITEM_STATUS,
    TYPE_PRICES,
    Customer,
    CustomerOrder,
    CustomerOrderItem,
    SupplierOrderItem,
    SupplierReceipt,
    SupplierReceiptItem,
)
from dz_fastapi.services.diadoc_shipment_import import _is_non_working_day
from dz_fastapi.services.supplier_order_state import set_supplier_item_decision

logger = logging.getLogger(__name__)

CLOSING_HOUR = 21
REJECT_CODE_NOT_RECEIVED = "SUPPLIER_NOT_RECEIVED"
DECISION_SOURCE = "order_closing"

FULFILLMENT_SHIPPED = "shipped"
FULFILLMENT_PARTIAL = "partial"
FULFILLMENT_CLOSED = "closed"

_REAL_SHIPMENT = (ShipmentDocumentStatus.POSTED, ShipmentDocumentStatus.IMPORTED)


def is_working_day(day: date) -> bool:
    return not _is_non_working_day(day)


def next_working_day(day: date) -> date:
    current = day + timedelta(days=1)
    for _ in range(14):
        if is_working_day(current):
            return current
        current += timedelta(days=1)
    return day + timedelta(days=1)


def closing_deadline(received_at: datetime) -> datetime:
    """Момент, после которого непоступившие позиции заказа уходят в отказ."""
    local = received_at.astimezone(MOSCOW_TZ) if received_at.tzinfo else received_at
    return datetime.combine(
        next_working_day(local.date()), time(CLOSING_HOUR, 0), tzinfo=MOSCOW_TZ,
    )


async def _shipped_by_item(
    session: AsyncSession, item_ids: list[int], statuses: tuple
) -> dict[int, int]:
    if not item_ids:
        return {}
    rows = await session.execute(
        select(ShipmentDocumentItem.customer_order_item_id, func.sum(ShipmentDocumentItem.quantity))
        .join(ShipmentDocument, ShipmentDocument.id == ShipmentDocumentItem.document_id)
        .where(
            ShipmentDocumentItem.customer_order_item_id.in_(item_ids),
            ShipmentDocument.status.in_(statuses),
        )
        .group_by(ShipmentDocumentItem.customer_order_item_id)
    )
    return {int(key): int(total or 0) for key, total in rows.all()}


async def _unlinked_shipments_today(
    session: AsyncSession, customer_id: int, today: date
) -> bool:
    """Реализации клиента за день, не привязанные ни к одному заказу."""
    count = await session.scalar(
        select(func.count(ShipmentDocument.id)).where(
            ShipmentDocument.customer_id == customer_id,
            ShipmentDocument.status.in_(_REAL_SHIPMENT),
            func.date(ShipmentDocument.doc_date) == today,
            ~select(ShipmentDocumentItem.id)
            .where(
                ShipmentDocumentItem.document_id == ShipmentDocument.id,
                ShipmentDocumentItem.customer_order_item_id.is_not(None),
            )
            .exists(),
        )
    )
    return bool(count)


async def refresh_fulfillment_state(
    session: AsyncSession, order: CustomerOrder, *, now: datetime | None = None
) -> str | None:
    """Пересчитать «отгружено / частично / закрыт» по строкам и реализациям."""
    items = list(order.items or [])
    shipped = await _shipped_by_item(session, [i.id for i in items], _REAL_SHIPMENT)
    shipped_total = sum(shipped.values())
    target_total = sum(
        int(i.ship_qty or 0)
        for i in items
        if i.status != CUSTOMER_ORDER_ITEM_STATUS.REJECTED
    )
    if shipped_total == 0:
        state = FULFILLMENT_CLOSED if items and target_total == 0 else None
    elif shipped_total >= target_total:
        state = FULFILLMENT_SHIPPED
    else:
        state = FULFILLMENT_PARTIAL
    if state != order.fulfillment_state:
        order.fulfillment_state = state
        order.fulfillment_closed_at = (
            (now or now_moscow()) if state in (FULFILLMENT_SHIPPED, FULFILLMENT_CLOSED) else None
        )
        session.add(order)
    return state


async def _reject_remainder(
    session: AsyncSession,
    item: CustomerOrderItem,
    *,
    keep: int,
    reason: str,
) -> int:
    remainder = int(item.ship_qty or 0) - keep
    item.ship_qty = keep
    item.reject_qty = int(item.reject_qty or 0) + remainder
    item.reject_reason_code = REJECT_CODE_NOT_RECEIVED
    item.reject_reason_text = reason[:500]
    if keep == 0:
        item.status = CUSTOMER_ORDER_ITEM_STATUS.REJECTED
    supplier_rows = (
        await session.scalars(
            select(SupplierOrderItem).where(SupplierOrderItem.customer_order_item_id == item.id)
        )
    ).all()
    for row in supplier_rows:
        received = int(row.received_quantity or 0)
        if row.confirmed_quantity is None or int(row.confirmed_quantity) > received:
            set_supplier_item_decision(row, confirmed_quantity=received, source=DECISION_SOURCE)
        session.add(row)
    if supplier_rows:
        # строки непроведённого черновика прихода по этим позициям больше не нужны
        draft_rows = (
            await session.scalars(
                select(SupplierReceiptItem)
                .join(SupplierReceipt, SupplierReceipt.id == SupplierReceiptItem.receipt_id)
                .where(
                    SupplierReceiptItem.supplier_order_item_id.in_([r.id for r in supplier_rows]),
                    SupplierReceipt.posted_at.is_(None),
                )
            )
        ).all()
        for draft_row in draft_rows:
            await session.delete(draft_row)
    session.add(item)
    return remainder


async def close_unfulfilled_wholesale_items(
    session: AsyncSession, *, now: datetime | None = None
) -> dict[str, Any]:
    """Отказать непоступившим позициям оптовых заказов (вызывается в 21:00)."""
    now = now or now_moscow()
    stats: dict[str, Any] = {
        "orders_checked": 0,
        "orders_closed": 0,
        "items_rejected": 0,
        "quantity_rejected": 0,
        "skipped_for_review": [],
        "changed_order_ids": [],
    }
    if not is_working_day(now.date()):
        stats["skipped"] = "non_working_day"
        return stats

    orders = (
        await session.scalars(
            select(CustomerOrder)
            .join(Customer, Customer.id == CustomerOrder.customer_id)
            .options(selectinload(CustomerOrder.items))
            .where(
                CustomerOrder.deleted_at.is_(None),
                Customer.type_prices == TYPE_PRICES.WHOLESALE,
                CustomerOrder.items.any(
                    CustomerOrderItem.status == CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER
                ),
            )
        )
    ).all()
    for order in orders:
        stats["orders_checked"] += 1
        items = [i for i in order.items if i.status == CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER]
        all_ids = [i.id for i in order.items]
        real = await _shipped_by_item(session, all_ids, _REAL_SHIPMENT)
        committed = await _shipped_by_item(
            session, all_ids,
            (ShipmentDocumentStatus.DRAFT, *_REAL_SHIPMENT),
        )
        has_shipment = bool(real)
        received_at = order.received_at or now
        expired = now >= closing_deadline(received_at)
        if not (has_shipment or expired):
            continue
        if (
            has_shipment
            and not expired
            and await _unlinked_shipments_today(session, order.customer_id, now.date())
        ):
            # реализация могла быть по этому заказу, но ещё не привязана
            stats["skipped_for_review"].append(order.id)
            continue
        reason = (
            "Поставщик не поставил: остальные позиции заказа уже отгружены"
            if has_shipment
            else "Поставщик не поставил в срок"
        )
        rejected_here = 0
        for item in items:
            ship_qty = int(item.ship_qty or 0)
            if ship_qty <= 0:
                continue
            received = int(
                await session.scalar(
                    select(func.coalesce(func.sum(SupplierOrderItem.received_quantity), 0))
                    .where(SupplierOrderItem.customer_order_item_id == item.id)
                )
                or 0
            )
            keep = min(ship_qty, max(committed.get(item.id, 0), received))
            if keep >= ship_qty:
                continue
            rejected = await _reject_remainder(session, item, keep=keep, reason=reason)
            rejected_here += rejected
            stats["items_rejected"] += 1
            stats["quantity_rejected"] += rejected
        if rejected_here:
            stats["orders_closed"] += 1
            stats["changed_order_ids"].append(order.id)
        await refresh_fulfillment_state(session, order, now=now)
    await session.commit()
    return stats


async def run_evening_closing(session: AsyncSession) -> dict[str, Any]:
    """Закрыть позиции и пересобрать ответы клиентам по изменённым заказам."""
    from dz_fastapi.services.customer_orders import (
        refresh_order_response_file,
        try_finalize_customer_order_response,
    )

    stats = await close_unfulfilled_wholesale_items(session)
    for order_id in stats["changed_order_ids"]:
        try:
            await refresh_order_response_file(session, order_id=order_id)
            await try_finalize_customer_order_response(session, order_id=order_id)
        except Exception:  # noqa: BLE001
            await session.rollback()
            logger.exception("Не удалось обновить ответ клиенту: order_id=%s", order_id)
    stats["emex_answered"] = await answer_emex_orders(session, stats["changed_order_ids"])
    return stats


async def answer_emex_orders(session: AsyncSession, order_ids: list[int]) -> list[int]:
    """Сообщить Emex новое количество по заказам, которые закрыл вечерний отказ.

    Заказы Emex отвечаются через API, а не файлом, поэтому без этого шага Emex
    так и ждал бы прежнее количество. Отвечаем только в боевом режиме автоответа
    (флаг включён, подмена адреса снята); иначе заказ остаётся для кнопки
    «Ответить» на вкладке Emex.
    """
    from dz_fastapi.services.customer_orders import _customer_order_reply_override_email
    from dz_fastapi.services.emex import EmexError
    from dz_fastapi.services.emex_orders import SOURCE, respond_orders

    # Только боевой режим: флаг включён и тестовая подмена адреса ответов снята.
    # Подмена по умолчанию info@dragonzap.ru: в тестовом режиме Emex не отвечаем.
    live = os.getenv("CUSTOMER_ORDER_AUTO_REPLY_ENABLED", "0").strip().lower() in {
        "1", "true", "yes", "on",
    }
    if not order_ids or not live or _customer_order_reply_override_email():
        return []
    orders = (
        await session.scalars(
            select(CustomerOrder)
            .options(selectinload(CustomerOrder.items))
            .where(CustomerOrder.id.in_(order_ids), CustomerOrder.external_source == SOURCE)
        )
    ).all()
    answered: list[int] = []
    for order in orders:
        config_id = (order.external_payload or {}).get("config_id")
        if not config_id:
            continue
        quantity = sum(int(item.ship_qty or 0) for item in order.items)
        try:
            await respond_orders(session, int(config_id), {order.id: quantity})
            answered.append(order.id)
        except (EmexError, KeyError):
            await session.rollback()
            logger.warning(
                "Emex: ответ после вечернего отказа не отправлен, order_id=%s", order.id,
                exc_info=True,
            )
    return answered


async def refresh_open_fulfillment_states(
    session: AsyncSession, *, since_days: int = 45
) -> int:
    """Пересчитать статус «отгружено / частично» по заказам с новыми реализациями.

    Реализации приходят из Диадока и проводятся вручную, поэтому статус
    подтягиваем фоново, не вмешиваясь в код проведения и привязки.
    """
    since = now_moscow() - timedelta(days=since_days)
    order_ids = (
        await session.scalars(
            select(CustomerOrder.id)
            .where(
                CustomerOrder.deleted_at.is_(None),
                CustomerOrder.received_at >= since,
                CustomerOrder.fulfillment_state.is_distinct_from(FULFILLMENT_SHIPPED),
                CustomerOrder.items.any(
                    CustomerOrderItem.id.in_(
                        select(ShipmentDocumentItem.customer_order_item_id)
                        .join(
                            ShipmentDocument,
                            ShipmentDocument.id == ShipmentDocumentItem.document_id,
                        )
                        .where(ShipmentDocument.status.in_(_REAL_SHIPMENT))
                    )
                ),
            )
        )
    ).all()
    changed = 0
    for order_id in order_ids:
        order = (
            await session.scalars(
                select(CustomerOrder)
                .options(selectinload(CustomerOrder.items))
                .where(CustomerOrder.id == order_id)
            )
        ).one()
        before = order.fulfillment_state
        if await refresh_fulfillment_state(session, order) != before:
            changed += 1
    await session.commit()
    return changed

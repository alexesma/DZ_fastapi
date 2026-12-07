"""Привязка строк поступления к позициям заказов клиентов из Parts-Soft.

Заказ поставщику у таких заказов ведёт сам Parts-Soft, поэтому УПД поставщика
не находит у нас заказа поставщику. Зато у позиций заказа клиента известен
поставщик (по прайсу Parts-Soft), артикул, бренд и количество: по ним строка
поступления привязывается к позиции клиента, как при cross-docking. После
проведения поступления клиент получает строку в сборке и этикетку.
"""

from __future__ import annotations

import logging
from datetime import timedelta
from typing import Any

from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import joinedload, selectinload

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.partner import (
    CUSTOMER_ORDER_ITEM_STATUS,
    CustomerOrder,
    CustomerOrderItem,
    SupplierReceipt,
    SupplierReceiptItem,
)
from dz_fastapi.services.customer_orders import _load_brand_alias_map, _normalize_key
from dz_fastapi.services.partssoft_reconciliation import PARTS_SOFT_SOURCE

logger = logging.getLogger("dz_fastapi")

AUTO_LINK_RECEIPT_DAYS = 30


def _expected_qty(item: CustomerOrderItem) -> int:
    if item.ship_qty is not None:
        return int(item.ship_qty)
    return int(item.requested_qty or 0)


async def _linked_quantities(
    session: AsyncSession,
    customer_item_ids: list[int],
    *,
    exclude_receipt_item_ids: set[int],
) -> dict[int, int]:
    if not customer_item_ids:
        return {}
    stmt = (
        select(
            SupplierReceiptItem.customer_order_item_id,
            func.coalesce(func.sum(SupplierReceiptItem.received_quantity), 0),
        )
        .where(SupplierReceiptItem.customer_order_item_id.in_(customer_item_ids))
        .group_by(SupplierReceiptItem.customer_order_item_id)
    )
    if exclude_receipt_item_ids:
        stmt = stmt.where(SupplierReceiptItem.id.not_in(exclude_receipt_item_ids))
    return {int(key): int(total) for key, total in (await session.execute(stmt)).all()}


async def _load_receipt(session: AsyncSession, receipt_id: int) -> SupplierReceipt:
    receipt = (
        await session.execute(
            select(SupplierReceipt)
            .options(selectinload(SupplierReceipt.items))
            .where(SupplierReceipt.id == receipt_id)
        )
    ).scalar_one_or_none()
    if receipt is None:
        raise LookupError("Документ поступления не найден")
    return receipt


async def find_partssoft_candidates(
    session: AsyncSession, receipt: SupplierReceipt
) -> dict[int, list[dict[str, Any]]]:
    """Для каждой непривязанной строки поступления — подходящие позиции клиентов."""
    unlinked = [
        item
        for item in receipt.items or []
        if item.customer_order_item_id is None
        and item.supplier_order_item_id is None
        and int(item.received_quantity or 0) > 0
    ]
    if not unlinked:
        return {}
    customer_items = (
        (
            await session.execute(
                select(CustomerOrderItem)
                .join(CustomerOrder, CustomerOrder.id == CustomerOrderItem.order_id)
                .options(
                    joinedload(CustomerOrderItem.order).joinedload(CustomerOrder.customer)
                )
                .where(
                    CustomerOrder.external_source == PARTS_SOFT_SOURCE,
                    CustomerOrder.deleted_at.is_(None),
                    or_(
                        CustomerOrder.processing_owner.is_(None),
                        CustomerOrder.processing_owner != "LOCAL",
                    ),
                    CustomerOrderItem.source_resolution_status.is_distinct_from("local_workflow"),
                    CustomerOrderItem.supplier_id == receipt.provider_id,
                    CustomerOrderItem.status == CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER,
                )
                .order_by(CustomerOrder.received_at, CustomerOrderItem.id)
            )
        )
        .unique()
        .scalars()
        .all()
    )
    if not customer_items:
        return {}
    aliases = await _load_brand_alias_map(session)
    linked = await _linked_quantities(
        session,
        [int(item.id) for item in customer_items],
        exclude_receipt_item_ids={int(item.id) for item in unlinked},
    )
    result: dict[int, list[dict[str, Any]]] = {}
    for receipt_item in unlinked:
        oem_key, brand_key = _normalize_key(
            receipt_item.oem_number, receipt_item.brand_name, aliases
        )
        if not oem_key:
            continue
        matches = []
        for customer_item in customer_items:
            item_oem, item_brand = _normalize_key(
                customer_item.oem, customer_item.brand, aliases
            )
            if item_oem != oem_key:
                continue
            if brand_key and item_brand and brand_key != item_brand:
                continue
            remaining = _expected_qty(customer_item) - linked.get(int(customer_item.id), 0)
            if remaining <= 0:
                continue
            order = customer_item.order
            matches.append(
                {
                    "customer_order_item_id": int(customer_item.id),
                    "customer_order_id": int(order.id),
                    "external_order_id": order.external_order_id,
                    "customer_name": order.customer.name if order.customer else None,
                    "oem": customer_item.oem,
                    "brand": customer_item.brand,
                    "remaining": remaining,
                    "fits": remaining >= int(receipt_item.received_quantity or 0),
                    "received_at": order.received_at.isoformat() if order.received_at else None,
                }
            )
        if matches:
            result[int(receipt_item.id)] = matches
    return result


async def get_partssoft_candidates(session: AsyncSession, receipt_id: int) -> dict[str, Any]:
    receipt = await _load_receipt(session, receipt_id)
    candidates = await find_partssoft_candidates(session, receipt)
    return {
        "receipt_id": int(receipt.id),
        "items": [
            {"receipt_item_id": item_id, "candidates": rows}
            for item_id, rows in candidates.items()
        ],
    }


async def link_receipt_item_to_customer_item(
    session: AsyncSession,
    *,
    receipt_id: int,
    receipt_item_id: int,
    customer_order_item_id: int | None,
) -> SupplierReceiptItem:
    receipt = await _load_receipt(session, receipt_id)
    if receipt.posted_at is not None:
        raise ValueError("Привязывать можно только строки непроведённого документа")
    item = next((row for row in receipt.items or [] if int(row.id) == receipt_item_id), None)
    if item is None:
        raise LookupError("Строка документа не найдена")
    if customer_order_item_id is not None:
        customer_item = await session.get(CustomerOrderItem, customer_order_item_id)
        if customer_item is None:
            raise LookupError("Позиция заказа клиента не найдена")
    item.customer_order_item_id = customer_order_item_id
    session.add(item)
    await session.commit()
    return item


async def auto_link_receipt(session: AsyncSession, receipt: SupplierReceipt) -> int:
    """Привязывает строки, у которых ровно один подходящий вариант с нужным остатком."""
    if receipt.posted_at is not None:
        return 0
    candidates = await find_partssoft_candidates(session, receipt)
    by_id = {int(item.id): item for item in receipt.items or []}
    taken: dict[int, int] = {}
    linked = 0
    for item_id, rows in candidates.items():
        fitting = [row for row in rows if row["fits"]]
        if len(rows) != 1 or len(fitting) != 1:
            continue
        row = fitting[0]
        key = row["customer_order_item_id"]
        item = by_id[item_id]
        qty = int(item.received_quantity or 0)
        if taken.get(key, 0) + qty > row["remaining"]:
            continue
        item.customer_order_item_id = key
        taken[key] = taken.get(key, 0) + qty
        session.add(item)
        linked += 1
    if linked:
        await session.commit()
    return linked


async def auto_link_recent_receipts(session: AsyncSession) -> dict[str, int]:
    """Проход по свежим черновикам поступлений: привязать однозначные строки."""
    since = now_moscow() - timedelta(days=AUTO_LINK_RECEIPT_DAYS)
    receipts = (
        (
            await session.execute(
                select(SupplierReceipt)
                .options(selectinload(SupplierReceipt.items))
                .where(
                    SupplierReceipt.posted_at.is_(None),
                    SupplierReceipt.is_technical.is_(False),
                    SupplierReceipt.created_at >= since,
                )
            )
        )
        .unique()
        .scalars()
        .all()
    )
    total = 0
    for receipt in receipts:
        try:
            total += await auto_link_receipt(session, receipt)
        except Exception:
            await session.rollback()
            logger.exception("Parts-Soft receipt auto-link failed: receipt_id=%s", receipt.id)
    return {"receipts_checked": len(receipts), "items_linked": total}

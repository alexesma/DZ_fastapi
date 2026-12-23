"""Технические приходы в УНФ как оприходование запасов.

Без остатка УНФ не проводит реализацию, а настоящего поступления по такому
товару ещё (или вообще) нет. Технический приход уходит оприходованием, без
поставщика и долга перед ним. Когда он меняется или замещается настоящим
поступлением, документ в УНФ меняется или отменяется.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.inventory import StockDocument
from dz_fastapi.models.one_c import OneCExchangeEvent
from dz_fastapi.models.partner import SupplierReceipt, SupplierReceiptItem
from dz_fastapi.services.one_c_opening_balance import OPENING_REASON
from dz_fastapi.services.one_c_outbox import (
    ENTITY_STOCK_DOCUMENT,
    EVENT_CANCELLED,
    EVENT_POSTED,
    _item_autopart_payload,
    _value,
    enqueue_one_c_event,
    event_can_be_rebuilt,
)

# Событие идёт как складской документ, но номера не должны пересекаться с
# настоящими StockDocument; номер УНФ вмещает 9 цифр.
TECHNICAL_ID_BASE = 900_000_000


def technical_receipt_id(entity_type: str, entity_id: int) -> int | None:
    if entity_type == ENTITY_STOCK_DOCUMENT and entity_id >= TECHNICAL_ID_BASE:
        return entity_id - TECHNICAL_ID_BASE
    return None


def _query():
    return select(SupplierReceipt).options(
        selectinload(SupplierReceipt.provider),
        selectinload(SupplierReceipt.warehouse),
        selectinload(SupplierReceipt.items)
        .selectinload(SupplierReceiptItem.autopart)
        .selectinload(AutoPart.brand),
    ).execution_options(populate_existing=True)


def _is_active(receipt: SupplierReceipt | None) -> bool:
    return bool(
        receipt is not None
        and receipt.is_technical
        and receipt.replaced_at is None
        and any(int(item.received_quantity or 0) > 0 for item in receipt.items)
    )


def _snapshot(receipt: SupplierReceipt) -> dict[str, Any]:
    provider = getattr(receipt.provider, "name", None) or "поставщик не указан"
    return {
        "document_id": TECHNICAL_ID_BASE + receipt.id,
        # Попадает в комментарий документа УНФ: по нему его отбирает бухгалтер.
        "document_number": f"{receipt.document_number} без документов: {provider}",
        "document_date": _value(receipt.document_date),
        "document_type": "manual_receipt",
        "status": "posted",
        "reason": f"Без документов: {provider}",
        "warehouse": {
            "id": getattr(receipt.warehouse, "id", None),
            "name": getattr(receipt.warehouse, "name", None),
        },
        "items": [
            {
                "item_id": item.id,
                "autopart": _item_autopart_payload(item.autopart),
                "quantity": int(item.received_quantity or 0),
                "cost_price": _value(item.price),
                "gtd_number": item.gtd_code,
                "country_code": item.country_code,
                "country_name": item.country_name,
            }
            for item in sorted(receipt.items, key=lambda line: line.id)
            if int(item.received_quantity or 0) > 0
        ],
    }


def _content(payload: dict) -> list[tuple]:
    """Что видно в УНФ; пересоздание строк при повторном проведении не в счёт."""
    return sorted(
        (
            str((item.get("autopart") or {}).get("oem")),
            str((item.get("autopart") or {}).get("brand")),
            int(item.get("quantity") or 0),
            float(item.get("cost_price") or 0),
        )
        for item in payload.get("items") or []
    )


async def current_technical_payload(
    session: AsyncSession, event: OneCExchangeEvent, receipt_id: int
) -> dict:
    if event.event_type != EVENT_POSTED:
        return event.payload
    receipt = await session.scalar(_query().where(SupplierReceipt.id == receipt_id))
    if not _is_active(receipt):
        raise ValueError("Технический приход уже замещён или удалён")
    return _snapshot(receipt)


async def sync_technical_receipts(session: AsyncSession) -> list[int]:
    """Ставит в очередь новые, изменённые и замещённые технические приходы."""
    from dz_fastapi.services.one_c_odata_revision import queue_revision, revisions_enabled

    # Всё, что было до документа начальных остатков, уже учтено в нём.
    cutoff = await session.scalar(
        select(func.min(StockDocument.document_date)).where(
            StockDocument.reason == OPENING_REASON
        )
    )
    query = _query().where(
        SupplierReceipt.is_technical.is_(True), SupplierReceipt.replaced_at.is_(None)
    )
    if cutoff is not None:
        day = cutoff.date() if isinstance(cutoff, datetime) else cutoff
        query = query.where(SupplierReceipt.document_date >= day)
    active = {
        TECHNICAL_ID_BASE + receipt.id: receipt
        for receipt in (await session.scalars(query)).all()
        if _is_active(receipt)
    }
    latest_ids = (
        select(func.max(OneCExchangeEvent.id))
        .where(
            OneCExchangeEvent.entity_type == ENTITY_STOCK_DOCUMENT,
            OneCExchangeEvent.entity_id >= TECHNICAL_ID_BASE,
        )
        .group_by(OneCExchangeEvent.entity_id)
    )
    latest = {
        event.entity_id: event
        for event in (
            await session.scalars(
                select(OneCExchangeEvent).where(OneCExchangeEvent.id.in_(latest_ids))
            )
        ).all()
    }
    changed: list[int] = []
    for entity_id, receipt in active.items():
        payload = _snapshot(receipt)
        event = latest.get(entity_id)
        if event is None or event.event_type == EVENT_CANCELLED:
            event = await enqueue_one_c_event(
                session, entity_type=ENTITY_STOCK_DOCUMENT, entity_id=entity_id,
                event_type=EVENT_POSTED, payload=payload, ed_only=True,
            )
        elif event.ed_excluded_at is not None or _content(event.payload) == _content(payload):
            continue
        elif event_can_be_rebuilt(event):
            revision = (event.payload or {}).get("unf_revision")
            event.payload = {**payload, **({"unf_revision": True} if revision else {})}
            event.ed_last_error = None
        elif revisions_enabled() and (
            event.ed_message_no == 0 or event.ed_transport_confirmed_at is not None
        ):
            event.payload = payload
            await queue_revision(session, event)
        else:
            continue
        changed.append(event.id)
    for entity_id, event in latest.items():
        if (entity_id in active or event.event_type != EVENT_POSTED
                or event.ed_excluded_at is not None):
            continue
        sent_before = await session.scalar(
            select(func.count(OneCExchangeEvent.id)).where(
                OneCExchangeEvent.entity_type == ENTITY_STOCK_DOCUMENT,
                OneCExchangeEvent.entity_id == entity_id,
                OneCExchangeEvent.ed_message_no.is_not(None),
            )
        )
        if not sent_before and event_can_be_rebuilt(event) and not event.ed_unf_ref:
            event.ed_excluded_at = now_moscow()
            event.ed_exclusion_reason = "Технический приход замещён до отправки в УНФ"
            continue
        cancelled = await enqueue_one_c_event(
            session, entity_type=ENTITY_STOCK_DOCUMENT, entity_id=entity_id,
            event_type=EVENT_CANCELLED,
            payload={k: v for k, v in event.payload.items() if k != "unf_revision"},
            ed_only=True,
        )
        changed.append(cancelled.id)
    return changed

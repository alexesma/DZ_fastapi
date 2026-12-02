"""Проведение импортных реализаций (из исходящих УПД Диадока) по нашим остаткам.

УПД оформляется в прежней 1С и уходит клиенту через Диадок, поэтому наша
реализация не отправляется в ЭДО (статус остаётся IMPORTED, конвейер УПД её не
видит). Но товар реально ушёл, так что остатки списываются как у собственной
реализации: резерв снимается, партии расходуются FIFO, считается себестоимость.
Нехватку остатка не прячем и в минус не уходим: списываем сколько есть, а
недостачу записываем в строку (``shortage_quantity``) и показываем в списке.
В УНФ реализация уходит обычным обменом (там продаж из прежней 1С нет).
"""

from __future__ import annotations

import logging
from datetime import date
from decimal import Decimal
from typing import Any, Optional

from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.inventory import (
    ReserveStatus,
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
    StockByLocation,
    StockLot,
    StockReserve,
    SyncStatus,
)
from dz_fastapi.models.partner import SupplierReceiptItem
from dz_fastapi.models.settings import DiadocIntegrationSettings

logger = logging.getLogger("dz_fastapi")


def exchangeable_shipment():
    """Реализации, которые уходят в УНФ: проведённые и импортные со списанными остатками.

    В ЭДО и в письма клиентам импортные реализации не попадают (статус не POSTED).
    """
    return or_(
        ShipmentDocument.status == ShipmentDocumentStatus.POSTED,
        and_(
            ShipmentDocument.status == ShipmentDocumentStatus.IMPORTED,
            ShipmentDocument.stock_applied_at.is_not(None),
        ),
    )


def is_exchangeable_shipment(shipment: ShipmentDocument) -> bool:
    return shipment.status == ShipmentDocumentStatus.POSTED or (
        shipment.status == ShipmentDocumentStatus.IMPORTED
        and shipment.stock_applied_at is not None
    )


async def stock_start_date(session: AsyncSession, environment: Optional[str]) -> Optional[date]:
    """С какой даты УПД импортные реализации списывают остатки (None — выключено)."""
    query = select(DiadocIntegrationSettings.shipment_stock_from)
    if environment:
        query = query.where(DiadocIntegrationSettings.environment == environment)
    return (await session.execute(query.limit(1))).scalar_one_or_none()


async def _linked_lot_quantity(session: AsyncSession, autopart_id: int) -> int:
    """Остаток в партиях, пришедших под заказы клиентов (чужим клиентам не отдаём)."""
    return int(
        (
            await session.execute(
                select(func.coalesce(func.sum(StockLot.remaining_quantity), 0))
                .join(
                    SupplierReceiptItem,
                    SupplierReceiptItem.id == StockLot.source_receipt_item_id,
                )
                .where(
                    StockLot.autopart_id == autopart_id,
                    StockLot.remaining_quantity > 0,
                    SupplierReceiptItem.customer_order_item_id.is_not(None),
                )
            )
        ).scalar_one()
        or 0
    )


async def free_quantity(session: AsyncSession, autopart_id: int) -> int:
    """Свободный остаток номенклатуры без партий, привязанных к заказам клиентов."""
    total = int(
        (
            await session.execute(
                select(func.coalesce(func.sum(StockByLocation.quantity), 0)).where(
                    StockByLocation.autopart_id == autopart_id
                )
            )
        ).scalar_one()
        or 0
    )
    return max(0, total - await _linked_lot_quantity(session, autopart_id))


async def _own_order_lot(
    session: AsyncSession, order_item_id: Optional[int], autopart_id: int, quantity: int
) -> Optional[int]:
    """Партия, пришедшая именно под эту строку заказа и достаточная для списания."""
    if not order_item_id or quantity <= 0:
        return None
    return (
        await session.execute(
            select(StockLot.id)
            .join(
                SupplierReceiptItem,
                SupplierReceiptItem.id == StockLot.source_receipt_item_id,
            )
            .where(
                StockLot.autopart_id == autopart_id,
                StockLot.remaining_quantity >= quantity,
                SupplierReceiptItem.customer_order_item_id == order_item_id,
            )
            .order_by(StockLot.received_at, StockLot.id)
            .limit(1)
        )
    ).scalar_one_or_none()


async def _link_reserve(session: AsyncSession, item: ShipmentDocumentItem) -> None:
    """Резерв этой строки заказа (если есть) снимется вместе со списанием."""
    if item.reserve_id or not item.customer_order_item_id:
        return
    reserve_id = (
        await session.execute(
            select(StockReserve.id)
            .where(
                StockReserve.customer_order_item_id == item.customer_order_item_id,
                StockReserve.autopart_id == item.autopart_id,
                StockReserve.status == ReserveStatus.ACTIVE,
            )
            .order_by(StockReserve.id)
            .limit(1)
        )
    ).scalar_one_or_none()
    if reserve_id:
        item.reserve_id = reserve_id


async def _consume_item(
    session: AsyncSession,
    doc: ShipmentDocument,
    item: ShipmentDocumentItem,
    *,
    wanted: int,
    auto_fifo_codes: bool,
) -> int:
    """Списывает по строке до ``wanted`` штук, возвращает фактически списанное."""
    from dz_fastapi.services.inventory_stock import _consume_shipment_item

    if wanted <= 0 or not item.autopart_id:
        return 0
    await _link_reserve(session, item)
    own_lot = await _own_order_lot(session, item.customer_order_item_id, item.autopart_id, wanted)
    take = wanted if own_lot else min(wanted, await free_quantity(session, item.autopart_id))
    if take <= 0:
        return 0
    if own_lot and item.preferred_lot_id is None:
        item.preferred_lot_id = own_lot
    try:
        async with session.begin_nested():
            await _consume_shipment_item(
                session, doc, item, auto_fifo_codes=auto_fifo_codes, consume_quantity=take
            )
    except ValueError as exc:
        logger.warning("Imported shipment %s item %s not consumed: %s", doc.id, item.id, exc)
        item.preferred_lot_id = None
        return 0
    return take


async def _load(session: AsyncSession, shipment_id: int) -> Optional[ShipmentDocument]:
    return (
        await session.execute(
            select(ShipmentDocument)
            .where(ShipmentDocument.id == shipment_id)
            .options(
                selectinload(ShipmentDocument.items).selectinload(ShipmentDocumentItem.allocations)
            )
            .with_for_update(of=ShipmentDocument)
            .execution_options(populate_existing=True)
        )
    ).scalar_one_or_none()


async def _refresh_notes(session: AsyncSession, doc: ShipmentDocument) -> None:
    """Строка про недостачу в примечании накладной (считается по строкам в базе)."""
    await session.flush()
    positions, shortage = (
        await session.execute(
            select(
                func.count(ShipmentDocumentItem.id),
                func.coalesce(func.sum(ShipmentDocumentItem.shortage_quantity), 0),
            ).where(
                ShipmentDocumentItem.document_id == doc.id,
                ShipmentDocumentItem.shortage_quantity > 0,
            )
        )
    ).one()
    lines = [
        row
        for row in (doc.notes or "").split("\n")
        if row and not row.startswith("Недостача при списании")
    ]
    if shortage:
        lines.append(f"Недостача при списании: {int(positions)} поз., {int(shortage)} шт.")
    doc.notes = "\n".join(lines) or None


async def _consume_more(
    session: AsyncSession,
    doc: ShipmentDocument,
    item: ShipmentDocumentItem,
    take: int,
    *,
    already: int,
    auto_fifo_codes: bool,
    lot_id: Optional[int] = None,
) -> bool:
    """Списывает ещё ``take`` по строке, суммируя себестоимость с уже списанным."""
    from dz_fastapi.services.inventory_stock import _consume_shipment_item

    previous_total = Decimal(str(item.cost_total or 0))
    previous_preferred = item.preferred_lot_id
    if lot_id is not None:
        item.preferred_lot_id = lot_id
    try:
        async with session.begin_nested():
            await _consume_shipment_item(
                session, doc, item, auto_fifo_codes=auto_fifo_codes, consume_quantity=take
            )
    except ValueError as exc:
        logger.warning(
            "Imported shipment %s item %s extra consume failed: %s", doc.id, item.id, exc
        )
        item.preferred_lot_id = previous_preferred
        return False
    item.preferred_lot_id = previous_preferred
    costed = already + take
    item.cost_total = previous_total + Decimal(str(item.cost_total or 0))
    item.cost_price = (
        (item.cost_total / Decimal(costed)).quantize(Decimal("0.0001"))
        if costed == int(item.quantity or 0) and costed > 0
        else None
    )
    return True


async def _produce_finished(
    session: AsyncSession,
    doc: ShipmentDocument,
    item: ShipmentDocumentItem,
    shortage: int,
    *,
    already: int,
    auto_fifo_codes: bool,
) -> int:
    """Нехватку готового товара DRAGONZAP выпускает сама (сырьё, пакет, этикетка)."""
    from dz_fastapi.services.production_backflush import backflush_finished

    if shortage <= 0 or not item.autopart_id:
        return 0
    produced = 0
    try:
        async with session.begin_nested():
            result = await backflush_finished(
                session,
                finished_autopart_id=int(item.autopart_id),
                quantity=shortage,
                reference=f"УПД {doc.doc_number or doc.id} (реализация #{doc.id})",
                document_date=doc.doc_date,
            )
            for lot_id, quantity in result["lots"]:
                ok = await _consume_more(
                    session,
                    doc,
                    item,
                    quantity,
                    already=already + produced,
                    auto_fifo_codes=auto_fifo_codes,
                    lot_id=lot_id,
                )
                if not ok:
                    raise ValueError("не удалось списать выпущенное")
                produced += quantity
    except Exception:  # noqa: BLE001 - дальше сработает технический приход
        logger.exception("Backflush failed for shipment %s item %s", doc.id, item.id)
        return 0
    return produced


async def _cover_with_technical_receipt(
    session: AsyncSession,
    doc: ShipmentDocument,
    item: ShipmentDocumentItem,
    shortage: int,
    *,
    already: int,
    auto_fifo_codes: bool,
) -> int:
    """Недостающее оприходуется техническими приходами дня (по поставщикам) и списывается."""
    from dz_fastapi.services.technical_receipts import add_technical_receipt_lines

    if shortage <= 0 or not item.autopart_id or doc.doc_date is None:
        return 0
    covered = 0
    try:
        async with session.begin_nested():
            for _receipt, lot_id, quantity in await add_technical_receipt_lines(
                session, item, shortage, doc.doc_date.date()
            ):
                ok = await _consume_more(
                    session,
                    doc,
                    item,
                    quantity,
                    already=already + covered,
                    auto_fifo_codes=auto_fifo_codes,
                    lot_id=lot_id,
                )
                if not ok:
                    raise ValueError("не удалось списать из технического прихода")
                covered += quantity
    except Exception:  # noqa: BLE001 - остаётся запись о недостаче
        logger.exception("Technical receipt failed for shipment %s item %s", doc.id, item.id)
        return 0
    return covered


async def apply_imported_shipment_stock(
    session: AsyncSession, shipment_id: int, *, enqueue: bool = True
) -> dict[str, Any]:
    """Списывает остатки по импортной реализации и ставит её в очередь обмена с УНФ.

    Чего на складе не хватило, оприходуется техническим приходом дня и тоже
    списывается; недостача остаётся только если технический приход создать не вышло.
    """
    from dz_fastapi.services.one_c_outbox import enqueue_shipment_event
    from dz_fastapi.services.shipment_marking_scan import shipment_codes_auto_fifo

    doc = await _load(session, shipment_id)
    if doc is None or doc.source_diadoc_document_id is None:
        return {"applied": False, "reason": "not_imported"}
    if doc.status != ShipmentDocumentStatus.IMPORTED:
        return {"applied": False, "reason": "not_imported"}
    if doc.stock_applied_at is not None:
        return {"applied": False, "reason": "already_applied"}

    auto_fifo_codes = await shipment_codes_auto_fifo(session)
    written = 0
    covered = 0
    shortage = 0
    for item in doc.items:
        wanted = int(item.quantity or 0)
        done = await _consume_item(
            session, doc, item, wanted=wanted, auto_fifo_codes=auto_fifo_codes
        )
        missing = wanted - done
        produced = await _produce_finished(
            session, doc, item, missing, already=done, auto_fifo_codes=auto_fifo_codes
        )
        missing -= produced
        extra = 0
        if missing > 0:
            extra = await _cover_with_technical_receipt(
                session,
                doc,
                item,
                missing,
                already=done + produced,
                auto_fifo_codes=auto_fifo_codes,
            )
        item.shortage_quantity = missing - extra
        written += done + produced
        covered += extra
        shortage += missing - extra
    doc.stock_applied_at = now_moscow()
    doc.sync_status = SyncStatus.PENDING
    await _refresh_notes(session, doc)
    await session.flush()
    if enqueue:
        await enqueue_shipment_event(session, doc.id)
    return {"applied": True, "written": written, "covered": covered, "shortage": shortage}


async def unapply_imported_shipment_stock(
    session: AsyncSession, shipment: ShipmentDocument
) -> None:
    """Возвращает на склад списанное по импортной реализации (для перепроведения)."""
    from dz_fastapi.services.inventory_stock import _restore_shipment_item_stock

    for item in shipment.items:
        consumed = int(item.quantity or 0) - int(item.shortage_quantity or 0)
        await _restore_shipment_item_stock(
            session,
            shipment,
            item,
            reference_type="shipment_document_reapply",
            note=f"Перепроведение реализации #{shipment.id}",
            consumed_quantity=consumed,
        )
        item.lot_id = None
        item.preferred_lot_id = None
        item.cost_price = None
        item.cost_total = None
        item.shortage_quantity = 0
    shipment.stock_applied_at = None
    await session.flush()


async def reapply_imported_shipments(
    session: AsyncSession,
    *,
    date_from: date,
    date_to: date,
) -> dict[str, Any]:
    """Перепроводит импортные реализации за период по текущим правилам.

    Сначала возвращает остатки по всем документам периода, затем списывает заново
    по порядку дат: выпуск по факту, технические приходы по поставщикам и события
    для УНФ собираются заново. Документы, уже ушедшие в УНФ, не трогаем.
    """
    from sqlalchemy import func

    rows = (
        (
            await session.execute(
                select(ShipmentDocument.id)
                .where(
                    ShipmentDocument.status == ShipmentDocumentStatus.IMPORTED,
                    ShipmentDocument.source_diadoc_document_id.is_not(None),
                    ShipmentDocument.stock_applied_at.is_not(None),
                    func.date(ShipmentDocument.doc_date) >= date_from,
                    func.date(ShipmentDocument.doc_date) <= date_to,
                )
                .order_by(ShipmentDocument.doc_date, ShipmentDocument.id)
            )
        )
        .scalars()
        .all()
    )
    result: dict[str, Any] = {
        "documents": [],
        "skipped": [],
        "written": 0,
        "covered": 0,
        "shortage": 0,
    }
    todo: list[int] = []
    for shipment_id in rows:
        shipment = await _load(session, shipment_id)
        if shipment is None or shipment.sync_status == SyncStatus.SYNCED:
            result["skipped"].append(shipment_id)
            continue
        await unapply_imported_shipment_stock(session, shipment)
        todo.append(shipment_id)
    for shipment_id in todo:
        applied = await apply_imported_shipment_stock(session, shipment_id)
        result["documents"].append(shipment_id)
        for key in ("written", "covered", "shortage"):
            result[key] += int(applied.get(key, 0))
    return result


async def apply_item_stock(
    session: AsyncSession, shipment: ShipmentDocument, item: ShipmentDocumentItem
) -> int:
    """Списывает строку, добавленную после проведения (ручная привязка позиции)."""
    from dz_fastapi.services.shipment_marking_scan import shipment_codes_auto_fifo

    if shipment.stock_applied_at is None:
        return 0
    wanted = int(item.quantity or 0)
    done = await _consume_item(
        session,
        shipment,
        item,
        wanted=wanted,
        auto_fifo_codes=await shipment_codes_auto_fifo(session),
    )
    missing = wanted - done
    auto_fifo = await shipment_codes_auto_fifo(session)
    produced = await _produce_finished(
        session, shipment, item, missing, already=done, auto_fifo_codes=auto_fifo
    )
    missing -= produced
    done += produced
    extra = 0
    if missing > 0:
        extra = await _cover_with_technical_receipt(
            session, shipment, item, missing, already=done, auto_fifo_codes=auto_fifo
        )
    item.shortage_quantity = missing - extra
    await _refresh_notes(session, shipment)
    await session.flush()
    return done + extra


async def retry_shortages(
    session: AsyncSession, *, shipment_id: Optional[int] = None, limit: int = 500
) -> dict[str, int]:
    """Дописывает списание по строкам с недостачей, если товар уже пришёл."""
    from dz_fastapi.services.shipment_marking_scan import shipment_codes_auto_fifo

    query = (
        select(ShipmentDocumentItem.id)
        .join(ShipmentDocument, ShipmentDocument.id == ShipmentDocumentItem.document_id)
        .where(
            ShipmentDocument.stock_applied_at.is_not(None),
            ShipmentDocumentItem.shortage_quantity > 0,
        )
        .order_by(ShipmentDocument.doc_date, ShipmentDocumentItem.id)
        .limit(limit)
    )
    if shipment_id is not None:
        query = query.where(ShipmentDocumentItem.document_id == shipment_id)
    item_ids = (await session.execute(query)).scalars().all()
    auto_fifo_codes = await shipment_codes_auto_fifo(session)
    items_done = 0
    written = 0
    for item_id in item_ids:
        item = (
            await session.execute(
                select(ShipmentDocumentItem)
                .where(ShipmentDocumentItem.id == item_id)
                .options(selectinload(ShipmentDocumentItem.allocations))
                .with_for_update(of=ShipmentDocumentItem)
            )
        ).scalar_one()
        doc = await _load(session, item.document_id)
        take = min(int(item.shortage_quantity), await free_quantity(session, item.autopart_id))
        if take <= 0:
            continue
        already = int(item.quantity or 0) - int(item.shortage_quantity or 0)
        if not await _consume_more(
            session, doc, item, take, already=already, auto_fifo_codes=auto_fifo_codes
        ):
            continue
        item.shortage_quantity = int(item.shortage_quantity) - take
        await _refresh_notes(session, doc)
        items_done += 1
        written += take
    await session.flush()
    return {"items": items_done, "written": written}

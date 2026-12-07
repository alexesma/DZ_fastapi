"""Выгрузка начальных остатков склада в 1С одним документом оприходования.

Документ создаётся только для обмена: остатки и партии в нашей системе он
не меняет (иначе остатки удвоились бы). Состав берётся из фактических
остатков по ячейкам склада, себестоимость и ГТД — из партий (StockLot).
"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime
from decimal import Decimal
from typing import Any, Optional
from zoneinfo import ZoneInfo

from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload
from sqlalchemy.orm.attributes import flag_modified

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.autopart import AutoPartPriceHistory, StorageLocation
from dz_fastapi.models.inventory import (
    StockByLocation,
    StockDocument,
    StockDocumentItem,
    StockDocumentStatus,
    StockDocumentType,
    StockLot,
    SyncStatus,
    Warehouse,
)
from dz_fastapi.models.one_c import OneCExchangeEvent
from dz_fastapi.models.partner import SupplierReceipt, SupplierReceiptItem
from dz_fastapi.services.one_c_outbox import (
    ENTITY_STOCK_DOCUMENT,
    build_stock_document_snapshot,
    enqueue_stock_document_event,
)

OPENING_REASON = "Начальные остатки (перенос из учётной системы)"
MAIN_WAREHOUSE_NAME = "Основной склад"
MSK = ZoneInfo("Europe/Moscow")


async def _main_warehouse(
    session: AsyncSession, warehouse_id: Optional[int]
) -> Warehouse:
    if warehouse_id is not None:
        warehouse = await session.get(Warehouse, warehouse_id)
    else:
        warehouse = (
            await session.execute(
                select(Warehouse).where(Warehouse.name == MAIN_WAREHOUSE_NAME)
            )
        ).scalar_one_or_none()
    if warehouse is None:
        raise LookupError("Основной склад не найден")
    return warehouse


async def _purchase_price_fallback(
    session: AsyncSession, autopart_ids: list[int]
) -> dict[int, Decimal]:
    """Закупочная цена для позиций без себестоимости в партиях.

    УНФ не проводит оприходование со строкой без цены и суммы. Берём цену
    последнего проведённого поступления, а если его нет — последнюю
    положительную цену из истории прайс-листов поставщиков.
    """
    prices: dict[int, Decimal] = {}
    if not autopart_ids:
        return prices
    receipt_rows = (
        await session.execute(
            select(SupplierReceiptItem.autopart_id, SupplierReceiptItem.price)
            .join(
                SupplierReceipt,
                SupplierReceipt.id == SupplierReceiptItem.receipt_id,
            )
            .where(
                SupplierReceiptItem.autopart_id.in_(autopart_ids),
                SupplierReceipt.posted_at.is_not(None),
                SupplierReceiptItem.price > 0,
            )
            .order_by(SupplierReceipt.posted_at, SupplierReceiptItem.id)
        )
    ).all()
    for autopart_id, price in receipt_rows:  # поздние перезаписывают ранние
        prices[int(autopart_id)] = Decimal(price)
    missing = [a for a in autopart_ids if a not in prices]
    if missing:
        history_rows = (
            await session.execute(
                select(AutoPartPriceHistory.autopart_id, AutoPartPriceHistory.price)
                .where(
                    AutoPartPriceHistory.autopart_id.in_(missing),
                    AutoPartPriceHistory.price > 0,
                )
                .order_by(AutoPartPriceHistory.created_at, AutoPartPriceHistory.id)
            )
        ).all()
        for autopart_id, price in history_rows:
            prices[int(autopart_id)] = Decimal(price)
    return prices


async def build_opening_rows(
    session: AsyncSession, warehouse: Warehouse
) -> dict[str, Any]:
    """Строки документа: по каждой позиции остаток × (себестоимость, ГТД)."""
    stock_rows = (
        await session.execute(
            select(
                StockByLocation.autopart_id,
                func.sum(StockByLocation.quantity),
            )
            .join(
                StorageLocation,
                StorageLocation.id == StockByLocation.storage_location_id,
            )
            .where(
                StorageLocation.warehouse_id == warehouse.id,
                StockByLocation.quantity > 0,
            )
            .group_by(StockByLocation.autopart_id)
        )
    ).all()
    stock = {int(a): int(q) for a, q in stock_rows}

    lot_rows = (
        await session.execute(
            select(
                StockLot.autopart_id,
                StockLot.cost_price,
                StockLot.gtd_number,
                StockLot.country_code,
                StockLot.country_name,
                func.sum(StockLot.remaining_quantity),
            )
            .join(
                StorageLocation,
                StorageLocation.id == StockLot.storage_location_id,
            )
            .where(
                StorageLocation.warehouse_id == warehouse.id,
                StockLot.remaining_quantity > 0,
            )
            .group_by(
                StockLot.autopart_id,
                StockLot.cost_price,
                StockLot.gtd_number,
                StockLot.country_code,
                StockLot.country_name,
            )
            .order_by(StockLot.autopart_id)
        )
    ).all()
    lots: dict[int, list[list[Any]]] = defaultdict(list)
    for autopart_id, cost, gtd, code, cname, qty in lot_rows:
        lots[int(autopart_id)].append([cost, gtd, code, cname, int(qty)])

    no_cost_ids = [
        a
        for a in stock
        if not any(p[0] is not None and p[4] > 0 for p in lots.get(a, []))
    ]
    fallback = await _purchase_price_fallback(session, no_cost_ids)

    rows: list[dict[str, Any]] = []
    without_cost = 0
    with_purchase_price = 0
    lots_short = 0
    lots_over = 0
    for autopart_id, total in sorted(stock.items()):
        parts = lots.get(autopart_id, [])
        lot_total = sum(p[4] for p in parts)
        known = [p for p in parts if p[0] is not None and p[4] > 0]
        avg = None
        if known:
            weight = sum(p[4] for p in known)
            avg = sum(Decimal(p[0]) * p[4] for p in known) / weight
        if lot_total > total:
            lots_over += 1
            surplus = lot_total - total
            for part in reversed(parts):
                cut = min(part[4], surplus)
                part[4] -= cut
                surplus -= cut
                if not surplus:
                    break
        elif lot_total < total:
            lots_short += 1
            parts.append([avg, None, None, None, total - lot_total])
        for cost, gtd, code, cname, qty in parts:
            if qty <= 0:
                continue
            if cost is None:
                cost = avg
            if cost is None and autopart_id in fallback:
                cost = fallback[autopart_id]
                with_purchase_price += qty
            if cost is None:
                without_cost += qty
                cost = Decimal("0")
            rows.append(
                {
                    "autopart_id": autopart_id,
                    "quantity": qty,
                    "cost_price": Decimal(cost).quantize(Decimal("0.0001")),
                    "gtd_number": gtd,
                    "country_code": code,
                    "country_name": cname,
                }
            )
    amount = sum((r["quantity"] * r["cost_price"] for r in rows), Decimal(0))
    return {
        "rows": rows,
        "positions": len(stock),
        "lines": len(rows),
        "quantity": sum(r["quantity"] for r in rows),
        "amount": amount,
        "lines_with_gtd": sum(1 for r in rows if r["gtd_number"]),
        "quantity_without_cost": without_cost,
        "quantity_purchase_price": with_purchase_price,
        "positions_lots_short": lots_short,
        "positions_lots_over": lots_over,
    }


async def _existing_opening(
    session: AsyncSession, warehouse: Warehouse
) -> Optional[StockDocument]:
    return (
        (
            await session.execute(
                select(StockDocument)
                .where(
                    StockDocument.reason == OPENING_REASON,
                    StockDocument.warehouse_id == warehouse.id,
                    StockDocument.status != StockDocumentStatus.CANCELLED,
                )
                .order_by(StockDocument.id.desc())
                .limit(1)
            )
        )
        .scalars()
        .first()
    )


async def preview_opening_balance(
    session: AsyncSession, *, warehouse_id: Optional[int] = None
) -> dict[str, Any]:
    warehouse = await _main_warehouse(session, warehouse_id)
    built = await build_opening_rows(session, warehouse)
    existing = await _existing_opening(session, warehouse)
    return {
        "warehouse": {"id": warehouse.id, "name": warehouse.name},
        "positions": built["positions"],
        "lines": built["lines"],
        "quantity": built["quantity"],
        "amount": str(built["amount"].quantize(Decimal("0.01"))),
        "lines_with_gtd": built["lines_with_gtd"],
        "quantity_without_cost": built["quantity_without_cost"],
        "positions_lots_short": built["positions_lots_short"],
        "positions_lots_over": built["positions_lots_over"],
        "existing_document_id": existing.id if existing else None,
        "existing_document_date": (
            existing.document_date.isoformat() if existing else None
        ),
    }


async def create_opening_balance_event(
    session: AsyncSession,
    *,
    document_date: datetime,
    warehouse_id: Optional[int] = None,
) -> dict[str, Any]:
    """Создаёт документ-основание и ставит его в очередь обмена с 1С."""
    warehouse = await _main_warehouse(session, warehouse_id)
    if await _existing_opening(session, warehouse) is not None:
        raise ValueError(
            "Документ начальных остатков уже создан; повторная выгрузка "
            "удвоила бы остатки в 1С"
        )
    built = await build_opening_rows(session, warehouse)
    if not built["rows"]:
        raise ValueError("Нет остатков для выгрузки")
    if document_date.tzinfo is None:
        document_date = document_date.replace(tzinfo=MSK)
    document = StockDocument(
        doc_type=StockDocumentType.MANUAL_RECEIPT,
        status=StockDocumentStatus.POSTED,
        document_date=document_date,
        warehouse_id=warehouse.id,
        reason=OPENING_REASON,
        notes="Только для выгрузки в 1С. Остатки и партии системы не меняет.",
        sync_status=SyncStatus.PENDING,
        posted_at=now_moscow(),
    )
    session.add(document)
    await session.flush()
    document.document_number = f"DZ-OPEN-{document.id}"
    for row in built["rows"]:
        session.add(
            StockDocumentItem(
                document_id=document.id,
                autopart_id=row["autopart_id"],
                quantity=row["quantity"],
                cost_price=row["cost_price"],
                gtd_number=row["gtd_number"],
                country_code=row["country_code"],
                country_name=row["country_name"],
            )
        )
    await session.flush()
    event = await enqueue_stock_document_event(session, document.id)
    return {
        "document_id": document.id,
        "event_id": event.id,
        "lines": built["lines"],
        "quantity": built["quantity"],
        "amount": str(built["amount"].quantize(Decimal("0.01"))),
    }


async def refill_opening_balance_prices(
    session: AsyncSession,
    *,
    warehouse_id: Optional[int] = None,
    fallback_price: Optional[Decimal] = None,
) -> dict[str, Any]:
    """Дозаполняет нулевые цены уже созданного документа начальных остатков.

    Обновляет строки документа и сохранённый снимок события обмена, чтобы
    повторная отправка выгрузила цены. Остатки и партии не меняются.
    """
    warehouse = await _main_warehouse(session, warehouse_id)
    document = await _existing_opening(session, warehouse)
    if document is None:
        raise LookupError("Документ начальных остатков не создан")
    items = (
        (
            await session.execute(
                select(StockDocumentItem).where(
                    StockDocumentItem.document_id == document.id
                )
            )
        )
        .scalars()
        .all()
    )
    zero = [i for i in items if not i.cost_price or i.cost_price <= 0]
    fallback = await _purchase_price_fallback(
        session, sorted({int(i.autopart_id) for i in zero})
    )
    updated = 0
    for item in zero:
        price = fallback.get(int(item.autopart_id), fallback_price)
        if price is not None:
            item.cost_price = price.quantize(Decimal("0.0001"))
            updated += 1
    await session.flush()
    event = (
        await session.execute(
            select(OneCExchangeEvent)
            .where(
                OneCExchangeEvent.entity_type == ENTITY_STOCK_DOCUMENT,
                OneCExchangeEvent.entity_id == document.id,
            )
            .order_by(OneCExchangeEvent.id.desc())
            .limit(1)
        )
    ).scalar_one_or_none()
    if event is not None:
        event.payload = await build_stock_document_snapshot(session, document.id)
        flag_modified(event, "payload")
    return {
        "document_id": document.id,
        "event_id": event.id if event else None,
        "lines_without_price": len(zero),
        "lines_updated": updated,
        "lines_still_without_price": len(zero) - updated,
    }


_ONE_C_REPORT_NAME_LIMIT = 100  # отчёты УНФ обрезают наименование до 100 символов


def _one_c_item_name(brand: Optional[str], oem: Optional[str], name: Optional[str]) -> str:
    """Название номенклатуры так, как оно уходит в 1С (бренд, артикул, название).

    Обрезается до длины, в которой его показывает отчёт УНФ, чтобы строки
    отчёта и наши позиции сопоставлялись и для длинных названий.
    """
    full = " ".join(str(v).strip() for v in (brand, oem, name) if v)
    return full[:_ONE_C_REPORT_NAME_LIMIT].rstrip()


async def rebase_opening_balance_on_unf(
    session: AsyncSession,
    *,
    unf_stock: dict[str, int],
    warehouse_id: Optional[int] = None,
    apply: bool = False,
) -> dict[str, Any]:
    """Пересобирает документ начальных остатков как разницу с остатками 1С.

    ``unf_stock`` — текущие остатки склада в 1С по названию номенклатуры
    (с учётом самого документа начальных остатков). Остатки «от других
    документов» = остаток 1С минус строки нашего документа. Новый документ =
    наши текущие остатки минус эти остатки. Что у 1С больше, чем у нас,
    оприходованием не исправить — такие позиции возвращаются в отчёте.
    Без ``apply`` ничего не меняется (только расчёт).
    """
    from dz_fastapi.models.autopart import AutoPart

    merged: dict[str, int] = defaultdict(int)
    for raw_name, qty in unf_stock.items():
        merged[raw_name[:_ONE_C_REPORT_NAME_LIMIT].rstrip()] += int(qty)
    unf_stock = dict(merged)

    warehouse = await _main_warehouse(session, warehouse_id)
    document = await _existing_opening(session, warehouse)
    if document is None:
        raise LookupError("Документ начальных остатков не создан")
    document_id = document.id
    built = await build_opening_rows(session, warehouse)
    old_items = (
        (
            await session.execute(
                select(StockDocumentItem).where(
                    StockDocumentItem.document_id == document_id
                )
            )
        )
        .scalars()
        .all()
    )
    ids = {int(r["autopart_id"]) for r in built["rows"]} | {
        int(i.autopart_id) for i in old_items
    }
    parts = (
        (
            await session.execute(
                select(AutoPart)
                .where(AutoPart.id.in_(ids))
                .options(selectinload(AutoPart.brand))
            )
        )
        .scalars()
        .all()
    )
    names = {
        int(p.id): _one_c_item_name(
            getattr(p.brand, "name", None), p.oem_number, p.name
        )
        for p in parts
    }

    old_by_name: dict[str, int] = defaultdict(int)
    for item in old_items:
        old_by_name[names.get(int(item.autopart_id), "")] += int(item.quantity or 0)
    others = {
        name: max(int(qty) - old_by_name.get(name, 0), 0)
        for name, qty in unf_stock.items()
    }
    others = {n: q for n, q in others.items() if q > 0}
    others_total = sum(others.values())

    by_part: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for row in built["rows"]:
        by_part[int(row["autopart_id"])].append(dict(row))

    budget = dict(others)
    new_rows: list[dict[str, Any]] = []
    for autopart_id in sorted(by_part):
        lines = by_part[autopart_id]
        name = names.get(autopart_id, "")
        cut = min(budget.get(name, 0), sum(r["quantity"] for r in lines))
        if cut:
            budget[name] -= cut
            for line in reversed(lines):
                take = min(line["quantity"], cut)
                line["quantity"] -= take
                cut -= take
                if not cut:
                    break
        new_rows.extend(r for r in lines if r["quantity"] > 0)

    our_names = {names.get(a, "") for a in by_part}
    unf_only = {n: q for n, q in others.items() if n not in our_names}
    unf_more = {
        n: left
        for n, left in budget.items()
        if left > 0 and n in our_names
    }
    amount = sum((r["quantity"] * r["cost_price"] for r in new_rows), Decimal(0))
    result: dict[str, Any] = {
        "document_id": document_id,
        "applied": False,
        "old_quantity": sum(old_by_name.values()),
        "unf_quantity_total": sum(int(q) for q in unf_stock.values()),
        "unf_other_quantity": others_total,
        "our_quantity": built["quantity"],
        "new_lines": len(new_rows),
        "new_quantity": sum(r["quantity"] for r in new_rows),
        "new_amount": str(amount.quantize(Decimal("0.01"))),
        "unf_only_positions": len(unf_only),
        "unf_only_quantity": sum(unf_only.values()),
        "unf_more_positions": len(unf_more),
        "unf_more_quantity": sum(unf_more.values()),
        "unf_only_sample": sorted(unf_only.items(), key=lambda x: -x[1])[:15],
        "unf_more_sample": sorted(unf_more.items(), key=lambda x: -x[1])[:15],
    }
    if not apply:
        return result

    await session.execute(
        delete(StockDocumentItem).where(StockDocumentItem.document_id == document_id)
    )
    for row in new_rows:
        session.add(
            StockDocumentItem(
                document_id=document_id,
                autopart_id=row["autopart_id"],
                quantity=row["quantity"],
                cost_price=row["cost_price"],
                gtd_number=row["gtd_number"],
                country_code=row["country_code"],
                country_name=row["country_name"],
            )
        )
    await session.flush()
    event = (
        await session.execute(
            select(OneCExchangeEvent)
            .where(
                OneCExchangeEvent.entity_type == ENTITY_STOCK_DOCUMENT,
                OneCExchangeEvent.entity_id == document_id,
            )
            .order_by(OneCExchangeEvent.id.desc())
            .limit(1)
        )
    ).scalar_one_or_none()
    if event is not None:
        session.expire(document)
        event.payload = await build_stock_document_snapshot(session, document_id)
        flag_modified(event, "payload")
    result["applied"] = True
    result["event_id"] = event.id if event else None
    return result


UNF_EXCESS_REASON = "Списание излишка в УНФ (сверка остатков)"


async def create_unf_excess_writeoff(
    session: AsyncSession,
    *,
    unf_stock: dict[str, int],
    document_date: datetime,
    warehouse_id: Optional[int] = None,
    apply: bool = False,
) -> dict[str, Any]:
    """Списание в УНФ того, что там числится сверх наших остатков склада.

    ``unf_stock`` — остатки склада в УНФ по названию номенклатуры. Документ
    нужен только для обмена: наши остатки и партии он не меняет. Без
    ``apply`` возвращается только расчёт.
    """
    from dz_fastapi.models.autopart import AutoPart

    merged: dict[str, int] = defaultdict(int)
    for raw_name, qty in unf_stock.items():
        merged[raw_name[:_ONE_C_REPORT_NAME_LIMIT].rstrip()] += int(qty)

    warehouse = await _main_warehouse(session, warehouse_id)
    built = await build_opening_rows(session, warehouse)
    our_by_autopart: dict[int, int] = defaultdict(int)
    for row in built["rows"]:
        our_by_autopart[int(row["autopart_id"])] += int(row["quantity"])

    stocked = set(
        (await session.execute(select(StockByLocation.autopart_id).distinct()))
        .scalars()
        .all()
    ) | set((await session.execute(select(StockLot.autopart_id).distinct())).scalars().all())
    # Позиции, которые уже ушли в УНФ поступлениями, могут быть без остатка и партий.
    stocked |= set(
        (await session.execute(select(SupplierReceiptItem.autopart_id).distinct()))
        .scalars()
        .all()
    )
    stocked |= set(our_by_autopart)
    stocked.discard(None)
    parts = (
        (
            await session.execute(
                select(AutoPart)
                .where(AutoPart.id.in_(stocked))
                .options(selectinload(AutoPart.brand))
            )
        )
        .scalars()
        .all()
    )
    id_by_name: dict[str, int] = {}
    for part in parts:
        name = _one_c_item_name(
            getattr(part.brand, "name", None), part.oem_number, part.name
        )
        id_by_name.setdefault(name, int(part.id))

    excess: dict[int, int] = {}
    unresolved: list[tuple[str, int]] = []
    for name, qty in merged.items():
        part_id = id_by_name.get(name)
        if part_id is None:
            if qty > 0:
                unresolved.append((name, qty))
            continue
        surplus = qty - our_by_autopart.get(part_id, 0)
        if surplus > 0:
            excess[part_id] = surplus

    prices = await _purchase_price_fallback(session, list(excess))
    lines = [
        (part_id, qty, prices.get(part_id) or Decimal("1"))
        for part_id, qty in sorted(excess.items())
    ]
    result: dict[str, Any] = {
        "warehouse": {"id": warehouse.id, "name": warehouse.name},
        "lines": len(lines),
        "quantity": sum(qty for _, qty, _ in lines),
        "amount": str(
            sum((qty * price for _, qty, price in lines), Decimal("0")).quantize(
                Decimal("0.01")
            )
        ),
        "unresolved_positions": len(unresolved),
        "unresolved_quantity": sum(qty for _, qty in unresolved),
        "unresolved_sample": unresolved[:15],
        "applied": False,
    }
    if not apply or not lines:
        return result
    if document_date.tzinfo is None:
        document_date = document_date.replace(tzinfo=MSK)
    document = StockDocument(
        doc_type=StockDocumentType.MANUAL_WRITEOFF,
        status=StockDocumentStatus.POSTED,
        document_date=document_date,
        warehouse_id=warehouse.id,
        reason=UNF_EXCESS_REASON,
        notes="Только для выгрузки в 1С. Остатки и партии системы не меняет.",
        sync_status=SyncStatus.PENDING,
        posted_at=now_moscow(),
    )
    session.add(document)
    await session.flush()
    document.document_number = f"DZ-UNFFIX-{document.id}"
    for part_id, qty, price in lines:
        session.add(
            StockDocumentItem(
                document_id=document.id,
                autopart_id=part_id,
                quantity=qty,
                cost_price=price,
            )
        )
    await session.flush()
    event = await enqueue_stock_document_event(session, document.id)
    result["applied"] = True
    result["document_id"] = document.id
    result["event_id"] = event.id
    return result

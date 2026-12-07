"""Выпуск готового товара DragonZap по факту реализации («бэкфлаш»).

Свой товар продаётся в упаковке, и нередко заказ идёт на одну позицию, а
продажа на другую готовую позицию DRAGONZAP, которой нет на складе. Тогда выпуск
оформляется автоматически в момент реализации: на каждую единицу списывается
1 шт. сырья (из подтверждённых кроссов группы, по FIFO), 1 пакет и 1 этикетка,
а готовая продукция оприходуется с себестоимостью сырья и расходников. Дневная
волна производства создаётся и закрывается сама, людям ничего нажимать не нужно.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any, Optional

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.inventory import (
    DragonzapProductionGroup,
    MovementType,
    ProductionWave,
    ProductionWaveItem,
    ProductionWaveSource,
    ProductionWaveStatus,
    StockByLocation,
    StockDocument,
    StockDocumentItem,
    StockDocumentStatus,
    StockDocumentType,
    StockLot,
    SyncStatus,
)
from dz_fastapi.models.settings import ProductionSettings

logger = logging.getLogger("dz_fastapi")

OWN_BRAND_NAME = "DRAGONZAP"
PACKAGE_OEM = "DZPACKAGE"
LABEL_OEM = "DZLABEL"
CONSUMABLES = (
    ("package_autopart_id", PACKAGE_OEM, "Пакет DRAGONZAP (рулон, учёт в см)"),
    ("label_autopart_id", LABEL_OEM, "Этикетка DRAGONZAP"),
)


async def get_production_settings(session: AsyncSession) -> ProductionSettings:
    row = (await session.execute(select(ProductionSettings).limit(1))).scalar_one_or_none()
    if row is None:
        row = ProductionSettings()
        session.add(row)
        await session.flush()
    return row


async def ensure_consumables(session: AsyncSession) -> ProductionSettings:
    """Заводит в каталоге служебные позиции «Пакет» и «Этикетка» и запоминает их."""
    settings = await get_production_settings(session)
    brand = (
        await session.execute(select(Brand).where(func.upper(Brand.name) == OWN_BRAND_NAME))
    ).scalar_one_or_none()
    if brand is None:
        brand = Brand(name=OWN_BRAND_NAME)
        session.add(brand)
        await session.flush()
    for attribute, oem, name in CONSUMABLES:
        if getattr(settings, attribute):
            continue
        part = (
            await session.execute(
                select(AutoPart).where(AutoPart.brand_id == brand.id, AutoPart.oem_number == oem)
            )
        ).scalar_one_or_none()
        if part is None:
            part = AutoPart(brand_id=brand.id, oem_number=oem, name=name)
            session.add(part)
            await session.flush()
        setattr(settings, attribute, part.id)
    await session.flush()
    return settings


async def _stock_total(session: AsyncSession, autopart_id: int) -> int:
    return int(
        (
            await session.execute(
                select(func.coalesce(func.sum(StockByLocation.quantity), 0)).where(
                    StockByLocation.autopart_id == autopart_id
                )
            )
        ).scalar_one()
        or 0
    )


async def _consume_consumable(
    session: AsyncSession, autopart_id: Optional[int], wanted: int, wave: ProductionWave
) -> tuple[int, Decimal]:
    """Списывает расходник по FIFO: (списано, стоимость). Нехватку в минус не ведём."""
    from dz_fastapi.services.inventory_stock import _consume_fifo

    if not autopart_id or wanted <= 0:
        return 0, Decimal("0")
    take = min(wanted, await _stock_total(session, autopart_id))
    if take <= 0:
        return 0, Decimal("0")
    movements = await _consume_fifo(
        session,
        autopart_id=autopart_id,
        storage_location_id=None,
        quantity=take,
        movement_type=MovementType.PRODUCTION_CONSUME,
        reference_id=wave.id,
        reference_type="production_wave",
        notes=f"Расходник для выпуска {wave.number}",
    )
    cost = Decimal("0")
    for movement in movements:
        lot = await session.get(StockLot, movement.stock_lot_id) if movement.stock_lot_id else None
        if lot is not None and lot.cost_price is not None:
            cost += Decimal(str(lot.cost_price)) * abs(int(movement.quantity or 0))
    return take, cost


async def _create_exchange_documents(
    session: AsyncSession,
    *,
    wave: ProductionWave,
    item: ProductionWaveItem,
    warehouse_id: int,
    consumables: list[tuple[Optional[int], int, Decimal]],
    document_date: datetime,
) -> list[int]:
    """Документы выпуска для УНФ: «Списание» материалов и «Оприходование» готового.

    Только для обмена: наши остатки они не меняют (выпуск уже проведён партиями).
    Списание датируется на 2 часа раньше реализации, оприходование на 1 час, чтобы
    в УНФ готовый товар появился до продажи.
    """
    from dz_fastapi.services.one_c_outbox import enqueue_stock_document_event

    produced = int(item.planned_quantity or 0)
    packaging_unit = (
        Decimal(str(item.packaging_cost or 0)) / Decimal(produced) if produced else Decimal(0)
    )
    writeoff = StockDocument(
        source_production_wave_id=wave.id,
        doc_type=StockDocumentType.MANUAL_WRITEOFF,
        status=StockDocumentStatus.POSTED,
        document_date=document_date - timedelta(hours=2),
        warehouse_id=warehouse_id,
        reason=f"Выпуск DragonZap: списание материалов ({wave.number})",
        notes="Только для выгрузки в 1С. Остатки и партии системы не меняет.",
        sync_status=SyncStatus.PENDING,
        posted_at=now_moscow(),
    )
    receipt = StockDocument(
        source_production_wave_id=wave.id,
        doc_type=StockDocumentType.MANUAL_RECEIPT,
        status=StockDocumentStatus.POSTED,
        document_date=document_date - timedelta(hours=1),
        warehouse_id=warehouse_id,
        reason=f"Выпуск DragonZap: готовая продукция ({wave.number})",
        notes="Только для выгрузки в 1С. Остатки и партии системы не меняет.",
        sync_status=SyncStatus.PENDING,
        posted_at=now_moscow(),
    )
    session.add_all([writeoff, receipt])
    await session.flush()
    writeoff.document_number = f"DZ-PROD-{wave.id}-S"
    receipt.document_number = f"DZ-PROD-{wave.id}-O"
    zero = Decimal("0")
    for allocation in item.allocations:
        quantity = int(allocation.consumed_quantity or 0)
        if quantity <= 0:
            continue
        material_cost = Decimal(str(allocation.unit_material_cost or 0))
        session.add(
            StockDocumentItem(
                document_id=writeoff.id,
                autopart_id=allocation.material_autopart_id,
                quantity=quantity,
                cost_price=material_cost if material_cost > zero else Decimal("0.01"),
                gtd_number=allocation.gtd_number,
                country_code=allocation.country_code,
                country_name=allocation.country_name,
            )
        )
        finished_cost = material_cost + packaging_unit
        session.add(
            StockDocumentItem(
                document_id=receipt.id,
                autopart_id=item.finished_autopart_id,
                quantity=quantity,
                cost_price=finished_cost.quantize(Decimal("0.0001"))
                if finished_cost > zero
                else Decimal("0.01"),
                gtd_number=allocation.gtd_number,
                country_code=allocation.country_code,
                country_name=allocation.country_name,
            )
        )
    for autopart_id, quantity, unit_cost in consumables:
        if autopart_id and quantity > 0:
            session.add(
                StockDocumentItem(
                    document_id=writeoff.id,
                    autopart_id=autopart_id,
                    quantity=quantity,
                    cost_price=unit_cost if unit_cost > zero else Decimal("0.01"),
                )
            )
    await session.flush()
    ids = []
    for document in (writeoff, receipt):
        await enqueue_stock_document_event(session, document.id)
        ids.append(int(document.id))
    return ids


async def backflush_finished(
    session: AsyncSession,
    *,
    finished_autopart_id: int,
    quantity: int,
    reference: str,
    warehouse_id: Optional[int] = None,
    document_date: Optional[datetime] = None,
    source_shipment_item_id: Optional[int] = None,
) -> dict[str, Any]:
    """Выпускает до ``quantity`` готового товара; возвращает партии готового для списания.

    ``{"produced": N, "shortage": M, "lots": [(id партии, количество)], "wave_id": …}``.
    Если выпуск невозможен (нет активной группы, нет сырья), ``produced`` равно 0.
    """
    from dz_fastapi.services.inventory_stock import ensure_default_warehouse
    from dz_fastapi.services.production_waves import (
        _consume_wave_items,
        _money,
        _plan_item,
        _unit_cost,
        ensure_production_location,
    )

    empty: dict[str, Any] = {"produced": 0, "shortage": int(quantity), "lots": [], "wave_id": None}
    settings = await get_production_settings(session)
    if not settings.auto_backflush or quantity <= 0:
        return empty
    group = (
        await session.execute(
            select(DragonzapProductionGroup).where(
                DragonzapProductionGroup.finished_autopart_id == finished_autopart_id,
                DragonzapProductionGroup.is_active.is_(True),
            )
        )
    ).scalar_one_or_none()
    if group is None:
        return empty
    from dz_fastapi.models.inventory import Warehouse

    if warehouse_id is not None:
        warehouse = await session.get(Warehouse, warehouse_id)
    else:
        warehouse = await ensure_default_warehouse(session)
    wave = ProductionWave(
        source_shipment_item_id=source_shipment_item_id,
        warehouse_id=warehouse.id,
        status=ProductionWaveStatus.IN_PROGRESS,
        source=ProductionWaveSource.SCHEDULED,
        notes=f"Выпуск по факту реализации: {reference}",
        started_at=now_moscow(),
    )
    session.add(wave)
    await session.flush()
    wave.number = f"DZW-{now_moscow():%Y%m%d}-{wave.id:06d}"
    item = ProductionWaveItem(
        wave_id=wave.id,
        production_group_id=group.id,
        finished_autopart_id=finished_autopart_id,
        planned_quantity=int(quantity),
    )
    session.add(item)
    await session.flush()
    await _plan_item(session, wave=wave, item=item)
    produce = int(quantity) - int(item.shortage_quantity or 0)
    if produce <= 0:
        await session.delete(item)
        await session.delete(wave)
        await session.flush()
        return empty
    # Выпускаем ровно то, на что хватило сырья.
    item.planned_quantity = produce
    length_cm = max(1, int(settings.package_length_cm or 30))
    package_wanted = produce * length_cm
    package_taken, package_cost = await _consume_consumable(
        session, settings.package_autopart_id, package_wanted, wave
    )
    label_taken, label_cost = await _consume_consumable(
        session, settings.label_autopart_id, produce, wave
    )
    zero = Decimal("0")
    consumables_cost = package_cost + label_cost
    flat_cost = Decimal(str(group.packaging_cost or 0))
    if flat_cost and (package_taken < package_wanted or label_taken < produce):
        # Расходников не хватило: недостающую долю считаем плоской упаковкой группы.
        covered = (
            Decimal(package_taken) / Decimal(package_wanted) + Decimal(label_taken) / produce
        ) / 2
        consumables_cost += flat_cost * Decimal(produce) * (Decimal(1) - covered)
    item.packaging_cost = _money(consumables_cost)
    item.total_cost = _money(Decimal(str(item.material_cost or 0)) + item.packaging_cost)
    item.unit_cost = _unit_cost(item.total_cost / Decimal(produce))
    item.shortage_quantity = 0
    item.planning_error = None
    location = await ensure_production_location(session, warehouse)
    await session.flush()
    await session.refresh(item, attribute_names=["allocations"])
    timestamp = await _consume_wave_items(session, wave, [item], warehouse, location)
    wave.status = ProductionWaveStatus.COMPLETED
    wave.total_planned_quantity = produce
    wave.total_produced_quantity = produce
    wave.total_material_cost = _money(Decimal(str(item.material_cost or 0)))
    wave.total_packaging_cost = item.packaging_cost
    wave.total_finished_cost = item.total_cost
    wave.completed_at = timestamp
    # В УНФ выпуск по факту пока не уходит отдельным документом.
    wave.sync_status = SyncStatus.SYNCED
    await session.flush()
    consumables_used = [
        (
            settings.package_autopart_id,
            package_taken,
            (package_cost / package_taken).quantize(Decimal("0.0001")) if package_taken else zero,
        ),
        (
            settings.label_autopart_id,
            label_taken,
            (label_cost / label_taken).quantize(Decimal("0.0001")) if label_taken else zero,
        ),
    ]
    exchange_documents = await _create_exchange_documents(
        session,
        wave=wave,
        item=item,
        warehouse_id=warehouse.id,
        consumables=consumables_used,
        document_date=document_date or timestamp,
    )
    lots = [
        (int(a.output_stock_lot_id), int(a.consumed_quantity))
        for a in item.allocations
        if a.output_stock_lot_id
    ]
    return {
        "produced": produce,
        "shortage": int(quantity) - produce,
        "lots": lots,
        "wave_id": int(wave.id),
        "documents": exchange_documents,
        "consumables": {"package_cm": package_taken, "label": label_taken},
    }

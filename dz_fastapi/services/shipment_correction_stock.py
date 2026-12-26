"""Склад по УКД: уменьшенное количество возвращается, увеличенное списывается.

Так же ведёт себя корректировка реализации в 1С, поэтому остатки не расходятся.
"""

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from dz_fastapi.models.inventory import (
    LotSourceType,
    MovementType,
    ReturnDocumentStatus,
    ReturnFromCustomer,
    ReturnItem,
    ShipmentDocumentItem,
    ShipmentDocumentItemLotAllocation,
    StockLotRoleSource,
    Warehouse,
)
from dz_fastapi.models.shipment_correction import (
    ShipmentCorrection,
    ShipmentCorrectionItem,
    ShipmentCorrectionStatus,
)
from dz_fastapi.services.inventory_stock import (
    _apply_stock_delta,
    _consume_fifo,
    _create_stock_lot,
    _resolve_return_warehouse,
    ensure_receiving_location,
)

REFERENCE = "shipment_correction"


async def returned_quantity(session: AsyncSession, shipment_item_id: int) -> int:
    """Сколько по строке реализации уже принято обычными возвратами."""
    return int(await session.scalar(
        select(func.coalesce(func.sum(ReturnItem.quantity), 0))
        .join(ReturnFromCustomer, ReturnFromCustomer.id == ReturnItem.return_from_customer_id)
        .where(
            ReturnItem.shipment_item_id == shipment_item_id,
            ReturnFromCustomer.status == ReturnDocumentStatus.CONFIRMED,
        )
    ) or 0)


async def corrected_quantity(session: AsyncSession, shipment_item_id: int) -> int | None:
    """Количество строки по последней проведённой УКД; None — не корректировали."""
    return await session.scalar(
        select(ShipmentCorrectionItem.quantity_after)
        .join(ShipmentCorrection, ShipmentCorrection.id == ShipmentCorrectionItem.correction_id)
        .where(
            ShipmentCorrectionItem.shipment_item_id == shipment_item_id,
            ShipmentCorrection.status == ShipmentCorrectionStatus.POSTED,
        )
        .order_by(ShipmentCorrection.posted_at.desc(), ShipmentCorrection.id.desc())
        .limit(1)
    )


async def apply_correction_stock(session: AsyncSession, doc: ShipmentCorrection) -> None:
    shipment = doc.shipment
    for row in doc.items:
        delta = int(row.quantity_before) - int(row.quantity_after)
        if not delta:
            continue
        item = await session.scalar(
            select(ShipmentDocumentItem)
            .options(
                selectinload(ShipmentDocumentItem.allocations)
                .selectinload(ShipmentDocumentItemLotAllocation.stock_lot)
            )
            .where(ShipmentDocumentItem.id == row.shipment_item_id)
        )
        if item is None or item.autopart_id is None:
            raise ValueError(f"Строка «{row.product_name}»: товар на складе не определён")
        returned = await returned_quantity(session, item.id)
        if int(row.quantity_after) < returned:
            raise ValueError(
                f"Строка «{row.product_name}»: {returned} шт. уже принято возвратом "
                "от клиента, уменьшить количество ниже этого нельзя"
            )
        lots = [a.stock_lot for a in item.allocations if a.stock_lot is not None]
        source = lots[-1] if lots else None
        warehouse = await _resolve_return_warehouse(
            session,
            explicit_warehouse_id=None,
            fallback_warehouse_id=shipment.warehouse_id,
        )
        note = f"УКД {doc.id} к реализации {shipment.doc_number}"
        if delta < 0:
            await _consume_fifo(
                session,
                autopart_id=item.autopart_id,
                storage_location_id=None,
                quantity=-delta,
                movement_type=MovementType.SHIPMENT,
                warehouse_id=warehouse.id,
                reference_id=doc.id,
                reference_type=REFERENCE,
                notes=note,
            )
            continue
        location_id = (
            source.storage_location_id if source is not None
            else (await ensure_receiving_location(session, await session.get(
                Warehouse, warehouse.id))).id
        )
        lot = await _create_stock_lot(
            session,
            autopart_id=item.autopart_id,
            storage_location_id=location_id,
            quantity=delta,
            source_type=LotSourceType.CUSTOMER_RETURN,
            gtd_number=getattr(source, "gtd_number", None),
            country_code=getattr(source, "country_code", None),
            country_name=getattr(source, "country_name", None),
            cost_price=getattr(source, "cost_price", None),
            inventory_role=getattr(source, "inventory_role", None),
            role_source=StockLotRoleSource.CUSTOMER_RETURN,
            role_change_reason="Возврат по корректировке реализации",
        )
        await _apply_stock_delta(
            session,
            autopart_id=item.autopart_id,
            storage_location_id=location_id,
            quantity_delta=delta,
            movement_type=MovementType.CUSTOMER_RETURN,
            reference_id=doc.id,
            reference_type=REFERENCE,
            notes=note,
            stock_lot_id=lot.id,
        )

"""Hold dependent documents until UNF confirms posting of their prerequisites."""

from sqlalchemy import String, and_, cast, func, literal, or_, select, union
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from dz_fastapi.models.inventory import (
    ProductionWave,
    ProductionWaveAllocation,
    ProductionWaveItem,
    ShipmentDocumentItem,
    ShipmentDocumentItemLotAllocation,
    StockDocument,
    StockDocumentType,
)
from dz_fastapi.models.one_c import OneCExchangeEvent


def _production_document(wave_id, suffix):
    return literal("DZ-PROD-") + cast(wave_id, String) + suffix


def outstanding_production_dependencies():
    """Rows identify the dependent document, wave, and missing posting confirmation."""
    writeoff = StockDocumentType.MANUAL_WRITEOFF
    receipt = StockDocumentType.MANUAL_RECEIPT
    output = aliased(StockDocument)
    wave = ProductionWave
    shipment_item = ShipmentDocumentItem

    shipment_waves = union(
        select(shipment_item.document_id.label("shipment_id"), wave.id.label("wave_id"))
        .join(wave, wave.source_shipment_item_id == shipment_item.id),
        select(shipment_item.document_id, wave.id)
        .join(
            ShipmentDocumentItemLotAllocation,
            ShipmentDocumentItemLotAllocation.shipment_document_item_id == shipment_item.id,
        )
        .join(
            ProductionWaveAllocation,
            ProductionWaveAllocation.output_stock_lot_id
            == ShipmentDocumentItemLotAllocation.stock_lot_id,
        )
        .join(ProductionWaveItem, ProductionWaveItem.id == ProductionWaveAllocation.wave_item_id)
        .join(wave, wave.id == ProductionWaveItem.wave_id)
        .where(
            wave.source_shipment_item_id.is_(None),
            wave.notes.startswith("Выпуск по факту реализации:"),
        ),
    ).subquery()
    required = union(
        select(
            literal("shipment").label("entity_type"),
            shipment_waves.c.shipment_id.label("entity_id"),
            shipment_waves.c.wave_id.label("wave_id"),
            literal(writeoff.value).label("required_type"),
        ),
        select(literal("shipment"), shipment_waves.c.shipment_id,
               shipment_waves.c.wave_id, literal(receipt.value)),
        select(literal("stock_document"), output.id, wave.id, literal(writeoff.value))
        .join(
            wave,
            or_(
                output.source_production_wave_id == wave.id,
                and_(
                    output.source_production_wave_id.is_(None),
                    output.document_number == _production_document(wave.id, "-O"),
                ),
            ),
        )
        .where(output.doc_type == receipt),
    ).subquery()
    prerequisite = aliased(StockDocument)
    confirmation = aliased(OneCExchangeEvent)
    history = aliased(OneCExchangeEvent)
    latest = (
        select(func.max(history.id))
        .where(
            history.entity_type == "stock_document",
            history.entity_id == prerequisite.id,
        )
        .correlate(prerequisite)
        .scalar_subquery()
    )
    confirmed = (
        select(1)
        .select_from(prerequisite)
        .join(confirmation, confirmation.id == latest)
        .where(
            cast(prerequisite.doc_type, String) == required.c.required_type,
            prerequisite.status == "posted",
            or_(
                prerequisite.source_production_wave_id == required.c.wave_id,
                and_(
                    prerequisite.source_production_wave_id.is_(None),
                    prerequisite.document_number.in_((
                        _production_document(required.c.wave_id, "-S"),
                        _production_document(required.c.wave_id, "-O"),
                    )),
                ),
            ),
            confirmation.event_type == "posted",
            confirmation.ed_unf_posted.is_(True),
            confirmation.ed_sent_at.is_not(None),
            confirmation.ed_unf_received_at >= confirmation.ed_sent_at,
            confirmation.ed_last_error.is_(None),
            confirmation.ed_excluded_at.is_(None),
        )
        .correlate(required)
        .exists()
    )
    return select(required).where(~confirmed).subquery()


async def production_wait_reason(session: AsyncSession, event: OneCExchangeEvent) -> str | None:
    if event.event_type != "posted" or event.entity_type not in {"stock_document", "shipment"}:
        return None
    dependencies = outstanding_production_dependencies()
    row = (
        await session.execute(
            select(dependencies.c.wave_id, dependencies.c.required_type)
            .where(
                dependencies.c.entity_type == event.entity_type,
                dependencies.c.entity_id == event.entity_id,
            )
            .order_by(dependencies.c.wave_id, dependencies.c.required_type.desc())
            .limit(1)
        )
    ).first()
    return production_wait_message(*row) if row else None


def production_wait_message(wave_id: int, required_type: str) -> str:
    document = (
        "списания сырья"
        if required_type == StockDocumentType.MANUAL_WRITEOFF.value else "оприходования"
    )
    return f"Выпуск №{wave_id}: ждём подтверждения проведения {document} в УНФ"

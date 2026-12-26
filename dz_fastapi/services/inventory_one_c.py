"""Итоги инвентаризации уходят в 1С оприходованием излишков и списанием недостач.

Остатки у нас уже исправлены самим сеансом: складские документы здесь только
записывают разницу и отправляются обычным обменом.
"""

from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.inventory import (
    InventorySession,
    StockDocument,
    StockDocumentItem,
    StockDocumentStatus,
    StockDocumentType,
)
from dz_fastapi.services.one_c_outbox import enqueue_stock_document_event

REASON_PREFIX = "Инвентаризация #"

_TYPES = {
    StockDocumentType.MANUAL_RECEIPT: "П",
    StockDocumentType.MANUAL_WRITEOFF: "С",
}


async def send_inventory_differences(
    session: AsyncSession,
    inventory: InventorySession,
    differences: list[dict],
) -> list[int]:
    """differences: autopart_id, location_id, warehouse_id, delta, cost."""
    groups: dict[tuple, list[dict]] = {}
    for row in differences:
        doc_type = (
            StockDocumentType.MANUAL_RECEIPT
            if row["delta"] > 0
            else StockDocumentType.MANUAL_WRITEOFF
        )
        groups.setdefault((doc_type, row["warehouse_id"]), []).append(row)

    created = []
    now = now_moscow()
    for (doc_type, warehouse_id), rows in groups.items():
        document = StockDocument(
            doc_type=doc_type,
            status=StockDocumentStatus.POSTED,
            document_number=f"ИНВ-{inventory.id}-{_TYPES[doc_type]}{warehouse_id or ''}",
            document_date=now,
            posted_at=now,
            warehouse_id=warehouse_id,
            reason=f"{REASON_PREFIX}{inventory.id}",
            notes=f"Инвентаризация «{inventory.name}»",
            items=[
                StockDocumentItem(
                    autopart_id=row["autopart_id"],
                    storage_location_id=row["location_id"],
                    quantity=abs(row["delta"]),
                    cost_price=row["cost"] if row["delta"] > 0 else None,
                )
                for row in rows
            ],
        )
        session.add(document)
        await session.flush()
        await enqueue_stock_document_event(session, document.id)
        created.append(document.id)
    return created

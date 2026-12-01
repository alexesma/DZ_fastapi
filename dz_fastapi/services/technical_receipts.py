"""Технические приходы под реализации из УПД Диадока.

Товар, проданный по УПД из прежней 1С, нередко ещё не оприходован: поставщик
привёз его в тот же день. Чтобы реализация списалась полностью, на недостающее
количество создаётся технический приход того же дня (по поставщику из заказа
клиента, иначе на условного поставщика «Неопределённый»). Новые УПД за тот же
день дописываются в этот же приход. Когда приходит настоящее поступление,
технический приход замещается им полностью или частично, а реализации
перепроводятся уже по настоящим партиям с настоящей ценой.

Технический приход двигает остатки, но не проводится как документ
(``posted_at`` пуст), поэтому в УНФ и в списки проведённых поступлений не
попадает, пока не будет заменён.
"""

from __future__ import annotations

import logging
from datetime import date, timedelta
from decimal import Decimal
from typing import Any, Optional

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.inventory import (
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentItemLotAllocation,
    StockLot,
)
from dz_fastapi.models.partner import (
    CustomerOrderItem,
    Provider,
    SupplierReceipt,
    SupplierReceiptItem,
)

logger = logging.getLogger("dz_fastapi")

UNDEFINED_PROVIDER_NAME = "Неопределённый (технический приход)"
MATCH_WINDOW_DAYS = 4


async def get_undefined_provider(session: AsyncSession) -> Provider:
    """Условный поставщик для позиций, у которых поставщик неизвестен."""
    provider = (
        await session.execute(select(Provider).where(Provider.name == UNDEFINED_PROVIDER_NAME))
    ).scalar_one_or_none()
    if provider is None:
        provider = Provider(
            name=UNDEFINED_PROVIDER_NAME,
            comment="Служебный поставщик для технических приходов",
        )
        session.add(provider)
        await session.flush()
    return provider


async def purchase_price(
    session: AsyncSession, item: ShipmentDocumentItem
) -> tuple[Decimal, Optional[int]]:
    """Закупочная цена строки и поставщик: из заказа клиента, иначе по последнему приходу."""
    supplier_id: Optional[int] = None
    if item.customer_order_item_id:
        order_item = await session.get(CustomerOrderItem, item.customer_order_item_id)
        if order_item is not None and getattr(order_item.status, "name", "") == "SUPPLIER":
            supplier_id = order_item.supplier_id
            if order_item.matched_price and Decimal(str(order_item.matched_price)) > 0:
                return Decimal(str(order_item.matched_price)), supplier_id
    last = (
        await session.execute(
            select(SupplierReceiptItem.price)
            .join(SupplierReceipt, SupplierReceipt.id == SupplierReceiptItem.receipt_id)
            .where(
                SupplierReceiptItem.autopart_id == item.autopart_id,
                SupplierReceiptItem.price > 0,
                SupplierReceipt.is_technical.is_(False),
            )
            .order_by(SupplierReceiptItem.id.desc())
            .limit(1)
        )
    ).scalar_one_or_none()
    if last is not None:
        return Decimal(str(last)), supplier_id
    from dz_fastapi.services.one_c_opening_balance import _purchase_price_fallback

    fallback = await _purchase_price_fallback(session, [int(item.autopart_id)])
    return fallback.get(int(item.autopart_id)) or Decimal("1.00"), supplier_id


async def _open_receipt(
    session: AsyncSession, provider_id: int, day: date
) -> Optional[SupplierReceipt]:
    return (
        await session.execute(
            select(SupplierReceipt)
            .where(
                SupplierReceipt.is_technical.is_(True),
                SupplierReceipt.replaced_at.is_(None),
                SupplierReceipt.provider_id == provider_id,
                SupplierReceipt.document_date == day,
            )
            .options(selectinload(SupplierReceipt.items))
            .order_by(SupplierReceipt.id)
            .limit(1)
        )
    ).scalar_one_or_none()


async def add_technical_receipt_line(
    session: AsyncSession, item: ShipmentDocumentItem, quantity: int, day: date
) -> tuple[SupplierReceipt, int]:
    """Дописывает строку в технический приход дня и оприходует её: (приход, id партии)."""
    from dz_fastapi.services.inventory_stock import receive_stock

    price, supplier_id = await purchase_price(session, item)
    provider_id = supplier_id or (await get_undefined_provider(session)).id
    receipt = await _open_receipt(session, provider_id, day)
    if receipt is None:
        receipt = SupplierReceipt(
            provider_id=provider_id,
            document_number=f"ТЕХ-{day:%Y%m%d}-{provider_id}",
            document_date=day,
            comment=(
                "Технический приход под реализации из УПД: товар ещё не оприходован "
                "настоящим поступлением. Заменяется им автоматически."
            ),
            is_technical=True,
            posted_at=None,
            items=[],
        )
        session.add(receipt)
        await session.flush()
    part = await session.get(AutoPart, item.autopart_id)
    line = SupplierReceiptItem(
        receipt_id=receipt.id,
        autopart_id=item.autopart_id,
        customer_order_item_id=None,
        oem_number=getattr(part, "oem_number", None),
        autopart_name=getattr(part, "name", None),
        ordered_quantity=quantity,
        received_quantity=quantity,
        price=price,
        gtd_code=item.import_gtd_number,
        country_code=item.import_country_code,
        country_name=item.import_country_name,
    )
    session.add(line)
    await session.flush()
    receipt.items.append(line)
    await receive_stock(session, receipt=receipt, reverse=False)
    lot_id = (
        await session.execute(
            select(StockLot.id).where(StockLot.source_receipt_item_id == line.id).limit(1)
        )
    ).scalar_one()
    return receipt, int(lot_id)


async def reconcile_technical_receipts(
    session: AsyncSession, real: SupplierReceipt
) -> dict[str, Any]:
    """Настоящее поступление замещает технические приходы (полностью или частично)."""
    from dz_fastapi.services.diadoc_shipment_posting import (
        apply_imported_shipment_stock,
        unapply_imported_shipment_stock,
    )
    from dz_fastapi.services.inventory_stock import receive_stock

    result: dict[str, Any] = {"matched": 0, "receipts": 0, "replaced": 0, "skipped": 0}
    if real.is_technical or real.posted_at is None:
        return result
    day = real.document_date or now_moscow().date()
    undefined_id = (await get_undefined_provider(session)).id
    real_items = (
        (
            await session.execute(
                select(SupplierReceiptItem).where(SupplierReceiptItem.receipt_id == real.id)
            )
        )
        .scalars()
        .all()
    )
    available: dict[int, int] = {}
    for item in real_items:
        if item.autopart_id and int(item.received_quantity or 0) > 0:
            available[int(item.autopart_id)] = available.get(int(item.autopart_id), 0) + int(
                item.received_quantity
            )
    if not available:
        return result
    techs = (
        (
            await session.execute(
                select(SupplierReceipt)
                .where(
                    SupplierReceipt.is_technical.is_(True),
                    SupplierReceipt.replaced_at.is_(None),
                    SupplierReceipt.document_date >= day - timedelta(days=MATCH_WINDOW_DAYS),
                    SupplierReceipt.document_date <= day + timedelta(days=1),
                    or_(
                        SupplierReceipt.provider_id == real.provider_id,
                        SupplierReceipt.provider_id == undefined_id,
                    ),
                )
                .options(selectinload(SupplierReceipt.items))
                .order_by(SupplierReceipt.document_date, SupplierReceipt.id)
            )
        )
        .scalars()
        .all()
    )
    for tech in techs:
        matches: dict[int, int] = {}
        for line in tech.items:
            if not line.autopart_id:
                continue
            take = min(int(line.received_quantity or 0), available.get(int(line.autopart_id), 0))
            if take > 0:
                matches[int(line.id)] = take
                available[int(line.autopart_id)] -= take
        if not matches:
            continue
        lots = (
            (await session.execute(select(StockLot).where(StockLot.source_receipt_id == tech.id)))
            .scalars()
            .all()
        )
        shipment_ids = sorted(
            set(
                (
                    await session.execute(
                        select(ShipmentDocumentItem.document_id)
                        .join(
                            ShipmentDocumentItemLotAllocation,
                            ShipmentDocumentItemLotAllocation.shipment_document_item_id
                            == ShipmentDocumentItem.id,
                        )
                        .where(
                            ShipmentDocumentItemLotAllocation.stock_lot_id.in_(
                                [lot.id for lot in lots] or [0]
                            )
                        )
                    )
                )
                .scalars()
                .all()
            )
        )
        shipments = []
        for shipment_id in shipment_ids:
            shipment = (
                await session.execute(
                    select(ShipmentDocument)
                    .where(ShipmentDocument.id == shipment_id)
                    .options(
                        selectinload(ShipmentDocument.items).selectinload(
                            ShipmentDocumentItem.allocations
                        )
                    )
                    .execution_options(populate_existing=True)
                )
            ).scalar_one()
            shipments.append(shipment)
        if any(s.source_diadoc_document_id is None for s in shipments):
            # Партии разобрали не импортные реализации: перепроводить их мы не вправе.
            result["skipped"] += 1
            continue
        for shipment in shipments:
            await unapply_imported_shipment_stock(session, shipment)
        await session.flush()
        for lot in lots:
            await session.refresh(lot)
        await session.refresh(tech, attribute_names=["items"])
        if any(int(lot.remaining_quantity) != int(lot.initial_quantity) for lot in lots):
            # Часть партии ушла другим документом: безопаснее вернуть всё как было.
            for shipment in shipments:
                await apply_imported_shipment_stock(session, shipment.id, enqueue=False)
            result["skipped"] += 1
            continue
        await receive_stock(session, receipt=tech, reverse=True)
        await session.refresh(tech, attribute_names=["items"])
        for line in list(tech.items):
            matched = matches.get(int(line.id), 0)
            if matched <= 0:
                continue
            if matched >= int(line.received_quantity or 0):
                await session.delete(line)
            else:
                line.received_quantity = int(line.received_quantity) - matched
                line.ordered_quantity = line.received_quantity
        await session.flush()
        result["matched"] += sum(matches.values())
        result["receipts"] += 1
        await session.refresh(tech, attribute_names=["items"])
        if tech.items:
            await receive_stock(session, receipt=tech, reverse=False)
        else:
            tech.replaced_at = now_moscow()
            tech.comment = (
                (tech.comment or "") + f"\nЗаменён поступлением {real.document_number or real.id}."
            ).strip()
            result["replaced"] += 1
        await session.flush()
        for shipment in shipments:
            await apply_imported_shipment_stock(session, shipment.id, enqueue=False)
    return result


__all__ = [
    "MATCH_WINDOW_DAYS",
    "UNDEFINED_PROVIDER_NAME",
    "add_technical_receipt_line",
    "get_undefined_provider",
    "purchase_price",
    "reconcile_technical_receipts",
]

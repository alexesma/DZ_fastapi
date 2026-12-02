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
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import Any, Optional

from sqlalchemy import func, or_, select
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
    SUPPLIER_ORDER_STATUS,
    CustomerOrderItem,
    Provider,
    SupplierOrder,
    SupplierOrderItem,
    SupplierReceipt,
    SupplierReceiptItem,
)

logger = logging.getLogger("dz_fastapi")

UNDEFINED_PROVIDER_NAME = "Неопределённый (технический приход)"
UNRECORDED_PROVIDER_NAME = "Склад: не оприходовано"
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


async def get_unrecorded_provider(session: AsyncSession) -> Provider:
    """Условный поставщик для позиций «Наш склад», которых нет на балансе.

    Деталь физически стоит на складе (так указано в заказе клиента), но в
    системе по ней нет остатка: её не оприходовали. Это вопрос инвентаризации,
    а не поиска поставщика.
    """
    provider = (
        await session.execute(select(Provider).where(Provider.name == UNRECORDED_PROVIDER_NAME))
    ).scalar_one_or_none()
    if provider is None:
        provider = Provider(
            name=UNRECORDED_PROVIDER_NAME,
            comment="Служебный поставщик: товар со склада, не оприходованный в системе",
        )
        session.add(provider)
        await session.flush()
    return provider


async def service_provider_ids(session: AsyncSession) -> set[int]:
    """Служебные поставщики технических приходов."""
    return {
        int(pid)
        for pid in (
            await session.execute(
                select(Provider.id).where(
                    Provider.name.in_([UNDEFINED_PROVIDER_NAME, UNRECORDED_PROVIDER_NAME])
                )
            )
        )
        .scalars()
        .all()
    }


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


async def resolve_supply_sources(
    session: AsyncSession, item: ShipmentDocumentItem, quantity: int, day: date
) -> list[dict[str, Any]]:
    """Кто должен был привезти недостающее: поставщики из наших заказов поставщикам.

    Сначала заказы поставщикам, привязанные к строке заказа клиента, затем свежие
    заказы той же номенклатуры. Количество делится по поставщикам в порядке
    отправки заказов; остаток сверх заказанного остаётся неопределённым. Если
    заказов поставщикам нет, поставщик берётся из строки заказа клиента, иначе
    «Неопределённый».
    """
    tz = now_moscow().tzinfo
    end_of_day = datetime.combine(day + timedelta(days=1), time.min, tzinfo=tz)
    base = (
        select(SupplierOrderItem, SupplierOrder)
        .join(SupplierOrder, SupplierOrder.id == SupplierOrderItem.supplier_order_id)
        .where(
            SupplierOrder.status == SUPPLIER_ORDER_STATUS.SENT,
            SupplierOrderItem.auto_refused_at.is_(None),
            SupplierOrder.sent_at < end_of_day,
        )
        .order_by(SupplierOrder.sent_at, SupplierOrderItem.id)
        .with_for_update(of=SupplierOrderItem)
    )
    rows: list[Any] = []
    if item.customer_order_item_id and item.autopart_id:
        rows = (
            await session.execute(
                base.where(
                    SupplierOrderItem.customer_order_item_id == item.customer_order_item_id,
                    or_(
                        SupplierOrderItem.autopart_id == item.autopart_id,
                        SupplierOrderItem.autopart_id.is_(None),
                    ),
                )
            )
        ).all()
    if not rows and item.autopart_id:
        since = datetime.combine(day, time.min, tzinfo=tz) - timedelta(
            days=MATCH_WINDOW_DAYS
        )
        rows = (
            await session.execute(
                base.where(
                    SupplierOrderItem.autopart_id == item.autopart_id,
                    SupplierOrder.sent_at >= since,
                )
            )
        ).all()
    sources: list[dict[str, Any]] = []
    left = int(quantity)
    attributed = {}
    if rows:
        attribution = await session.execute(
            select(
                SupplierReceiptItem.supplier_order_item_id,
                func.sum(SupplierReceiptItem.received_quantity),
            )
            .join(SupplierReceipt, SupplierReceipt.id == SupplierReceiptItem.receipt_id)
            .where(
                SupplierReceipt.is_technical.is_(True),
                SupplierReceipt.replaced_at.is_(None),
                SupplierReceiptItem.supplier_order_item_id.in_([line.id for line, _ in rows]),
            )
            .group_by(SupplierReceiptItem.supplier_order_item_id)
        )
        attributed = dict(attribution.all())
    for order_item, order in rows:
        confirmed = order_item.confirmed_quantity
        planned = int(order_item.quantity or 0) if confirmed is None else int(confirmed)
        outstanding = (
            planned - int(order_item.received_quantity or 0) - int(attributed.get(order_item.id, 0))
        )
        if outstanding <= 0 or left <= 0:
            continue
        take = min(left, outstanding)
        price = order_item.response_price or order_item.price
        sources.append(
            {
                "provider_id": int(order.provider_id),
                "quantity": take,
                "price": Decimal(str(price)) if price else None,
                "supplier_order_id": int(order.id),
                "supplier_order_item_id": int(order_item.id),
            }
        )
        left -= take
    if left <= 0:
        return sources
    price, supplier_id = await purchase_price(session, item)
    provider_id = None if rows else supplier_id
    if not provider_id:
        order_item = (
            await session.get(CustomerOrderItem, item.customer_order_item_id)
            if item.customer_order_item_id
            else None
        )
        own_stock = order_item is not None and getattr(order_item.status, "name", "") == "OWN_STOCK"
        provider = (
            await get_unrecorded_provider(session)
            if own_stock
            else await get_undefined_provider(session)
        )
        provider_id = provider.id
    sources.append(
        {
            "provider_id": int(provider_id),
            "quantity": left,
            "price": price,
            "supplier_order_id": None,
            "supplier_order_item_id": None,
        }
    )
    return sources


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


async def add_technical_receipt_lines(
    session: AsyncSession, item: ShipmentDocumentItem, quantity: int, day: date
) -> list[tuple[SupplierReceipt, int, int]]:
    """Дописывает строки в технические приходы дня по поставщикам и оприходует их.

    Возвращает список (приход, id партии, количество) по одному на поставщика.
    """
    from dz_fastapi.services.inventory_stock import receive_stock

    fallback_price, _ = await purchase_price(session, item)
    part = await session.get(AutoPart, item.autopart_id)
    result: list[tuple[SupplierReceipt, int, int]] = []
    for source in await resolve_supply_sources(session, item, quantity, day):
        provider_id = source["provider_id"]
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
        line = SupplierReceiptItem(
            receipt_id=receipt.id,
            autopart_id=item.autopart_id,
            supplier_order_id=source["supplier_order_id"],
            supplier_order_item_id=source["supplier_order_item_id"],
            customer_order_item_id=item.customer_order_item_id,
            oem_number=getattr(part, "oem_number", None),
            autopart_name=getattr(part, "name", None),
            ordered_quantity=source["quantity"],
            received_quantity=source["quantity"],
            price=source["price"] or fallback_price,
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
        result.append((receipt, int(lot_id), int(source["quantity"])))
    return result


async def reconcile_technical_receipts(
    session: AsyncSession, real: SupplierReceipt
) -> dict[str, Any]:
    """Настоящее поступление замещает технические приходы (полностью или частично)."""
    from dz_fastapi.services.diadoc_shipment_posting import (
        apply_imported_shipment_stock,
        shipment_reapply_blocker,
        unapply_imported_shipment_stock,
    )
    from dz_fastapi.services.inventory_stock import receive_stock

    result: dict[str, Any] = {"matched": 0, "receipts": 0, "replaced": 0, "skipped": 0}
    if real.is_technical or real.posted_at is None:
        return result
    day = real.document_date or now_moscow().date()
    await get_undefined_provider(session)
    undefined_ids = await service_provider_ids(session)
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
                        SupplierReceipt.provider_id.in_(undefined_ids),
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
        available_after_match = available.copy()
        for line in tech.items:
            if not line.autopart_id:
                continue
            part_id = int(line.autopart_id)
            take = min(int(line.received_quantity or 0), available_after_match.get(part_id, 0))
            if take > 0:
                matches[int(line.id)] = take
                available_after_match[part_id] -= take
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
                    .with_for_update(of=ShipmentDocument)
                    .execution_options(populate_existing=True)
                )
            ).scalar_one()
            shipments.append(shipment)
        blocked = False
        for shipment in shipments:
            if shipment.source_diadoc_document_id is None or await shipment_reapply_blocker(
                session, shipment
            ):
                blocked = True
                break
        if blocked:
            # Ранее переданные документы и связанные выпуски требуют корректировки.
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
                await apply_imported_shipment_stock(session, shipment.id, refresh_pending=True)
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
        available = available_after_match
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
            await apply_imported_shipment_stock(session, shipment.id, refresh_pending=True)
    return result


async def convert_technical_receipt(
    session: AsyncSession,
    *,
    receipt_id: int,
    user: Any,
    provider_id: Optional[int] = None,
    document_number: Optional[str] = None,
    document_date: Optional[date] = None,
) -> SupplierReceipt:
    """Превращает технический приход в настоящее проведённое поступление.

    Остатки по нему уже оприходованы и частично списаны реализациями, поэтому
    повторно они не двигаются: документ получает настоящего поставщика, номер,
    проводится и уходит в УНФ. НДС определяется по поставщику.
    """
    from dz_fastapi.services.supplier_workflow import post_supplier_receipt

    receipt = (
        await session.execute(
            select(SupplierReceipt)
            .where(SupplierReceipt.id == receipt_id)
            .options(selectinload(SupplierReceipt.items))
            .execution_options(populate_existing=True)
        )
    ).scalar_one_or_none()
    if receipt is None:
        raise LookupError("Документ поступления не найден")
    if not receipt.is_technical or receipt.replaced_at is not None:
        raise ValueError("Это не действующий технический приход")
    if not receipt.items:
        raise ValueError("В техническом приходе нет строк")
    service_ids = await service_provider_ids(session)
    target_id = int(provider_id or receipt.provider_id)
    if target_id in service_ids:
        raise ValueError("Выберите настоящего поставщика: служебный не подходит для поступления")
    if provider_id is not None:
        if await session.get(Provider, target_id) is None:
            raise LookupError("Поставщик не найден")
        receipt.provider_id = target_id
    receipt.is_technical = False
    if document_number:
        receipt.document_number = str(document_number).strip()[:128]
    if document_date is not None:
        receipt.document_date = document_date
    receipt.comment = (
        (receipt.comment or "").split("Технический приход под реализации")[0].strip()
        + "\nПреобразован из технического прихода."
    ).strip()
    await session.flush()
    return await post_supplier_receipt(
        session, receipt_id=receipt.id, user=user, from_technical=True
    )


__all__ = [
    "MATCH_WINDOW_DAYS",
    "UNDEFINED_PROVIDER_NAME",
    "UNRECORDED_PROVIDER_NAME",
    "add_technical_receipt_lines",
    "convert_technical_receipt",
    "get_undefined_provider",
    "get_unrecorded_provider",
    "purchase_price",
    "reconcile_technical_receipts",
    "resolve_supply_sources",
    "service_provider_ids",
]

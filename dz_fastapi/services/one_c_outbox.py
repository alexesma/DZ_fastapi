"""Transactional outbox for reliable, idempotent exchange with 1C."""

from __future__ import annotations

import hashlib
import zlib
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Iterable, Optional

from sqlalchemy import func, or_, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.autopart import AutoPart, preprocess_oem_number
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.inventory import (
    ProductionWave,
    ProductionWaveAllocation,
    ProductionWaveItem,
    ReturnFromCustomer,
    ReturnItem,
    ReturnToSupplier,
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentItemLotAllocation,
    StockDocument,
    StockDocumentItem,
    SyncStatus,
)
from dz_fastapi.models.one_c import (
    OneCExchangeBatch,
    OneCExchangeBatchItem,
    OneCExchangeBatchStatus,
    OneCExchangeEvent,
    OneCExchangeEventStatus,
)
from dz_fastapi.models.partner import (
    CUSTOMER_ORDER_ITEM_STATUS,
    CustomerOrder,
    CustomerOrderItem,
    SupplierOrder,
    SupplierOrderItem,
    SupplierReceipt,
    SupplierReceiptItem,
)
from dz_fastapi.models.shipment_correction import ShipmentCorrection
from dz_fastapi.services.diadoc_shipment_posting import exchangeable_shipment

ENTITY_SHIPMENT = "shipment"
ENTITY_SHIPMENT_CORRECTION = "shipment_correction"
ENTITY_RECEIPT = "supplier_receipt"
ENTITY_STOCK_DOCUMENT = "stock_document"
ENTITY_PRODUCTION_WAVE = "production_wave"
ENTITY_CUSTOMER_ORDER = "customer_order"
ENTITY_SUPPLIER_ORDER = "supplier_order"
ENTITY_CUSTOMER_RETURN = "customer_return"
ENTITY_SUPPLIER_RETURN = "supplier_return"

EVENT_POSTED = "posted"
EVENT_CANCELLED = "cancelled"
EVENT_COMPLETED = "completed"

CHANNEL_COMMERCEML = "commerceml"
CHANNEL_JSON = "json"
OUTBOX_LOCK_KEY = 148_271_001


def _value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if hasattr(value, "value"):
        return value.value
    return value


def _item_autopart_payload(autopart: Optional[AutoPart]) -> dict[str, Any]:
    brand = getattr(getattr(autopart, "brand", None), "name", None)
    return {
        "autopart_id": getattr(autopart, "id", None),
        "oem": getattr(autopart, "oem_number", None),
        "brand": brand,
        "name": getattr(autopart, "name", None),
        "barcode": getattr(autopart, "barcode", None),
    }


async def resolve_snapshot_nomenclature(session: AsyncSession, payload: dict) -> dict:
    """Resolve missing catalogue references for export without moving stock."""
    from dz_fastapi.api.validators import normalize_brand_name
    from dz_fastapi.services.customer_orders import _canonicalize_brand_key, _load_brand_alias_map

    missing = [
        item for item in payload.get("items") or []
        if not (item.get("autopart") or {}).get("autopart_id")
        and item.get("oem") and item.get("brand")
    ]
    if not missing:
        return payload
    oems = {preprocess_oem_number(item["oem"]) for item in missing}
    rows = (await session.execute(
        select(
            AutoPart.id, AutoPart.oem_number, AutoPart.name, AutoPart.barcode,
            Brand.name.label("brand"),
        )
        .join(Brand, Brand.id == AutoPart.brand_id)
        .where(AutoPart.oem_number.in_(oems))
    )).all()
    if not rows:
        return payload
    rows_by_oem: dict[str, list[Any]] = {}
    for row in rows:
        rows_by_oem.setdefault(row.oem_number, []).append(row)
    aliases = None
    provider_name = str((payload.get("provider") or {}).get("name") or "").casefold().strip()
    for item in missing:
        oem = preprocess_oem_number(item["oem"])
        brand = normalize_brand_name(item["brand"])
        candidates = rows_by_oem.get(oem, [])
        exact = [row for row in candidates if normalize_brand_name(row.brand) == brand]
        if not exact and candidates and provider_name:
            # Some historical supplier receipts used a description in the brand
            # column or the supplier-specific abbreviation JD. Accept only a
            # verified brand and the same article, never an OEM-only match.
            if provider_name == "tmparts" and brand == "JD":
                brand = "JUST DRIVE"
            elif item["brand"].upper().startswith(f'{item["oem"].upper()} '):
                description = item["brand"][len(item["oem"]):].strip().lower()
                for prefix, canonical_brand in (
                    ("hyundai ", "HYUNDAI-KIA"),
                    ("toyota ", "TOYOTA"),
                    ("land rover ", "LAND ROVER"),
                    ("ford ", "FORD"),
                    ("detazor ", "DETAZOR"),
                ):
                    if description.startswith(prefix):
                        brand = canonical_brand
                        break
            elif provider_name == "ivers" and "\\" in str(item.get("name") or ""):
                # IVERS stores the manufacturer after the last backslash in its descriptions.
                brand = normalize_brand_name(item["name"].rsplit("\\", 1)[-1])
            exact = [row for row in candidates if normalize_brand_name(row.brand) == brand]
            if not exact:
                compact = brand.replace(" ", "").replace("-", "")
                exact = [
                    row for row in candidates
                    if normalize_brand_name(row.brand).replace(" ", "").replace("-", "") == compact
                ]
        if not exact and candidates:
            if aliases is None:
                aliases = await _load_brand_alias_map(session)
            canonical = _canonicalize_brand_key(brand, aliases)
            exact = [
                row for row in candidates
                if _canonicalize_brand_key(row.brand, aliases) == canonical
            ]
        if len(exact) != 1:
            continue
        row = exact[0]
        item["autopart"] = {
            "autopart_id": row.id, "oem": row.oem_number, "brand": row.brand,
            "name": row.name, "barcode": row.barcode,
        }
    return payload


async def build_shipment_snapshot(
    session: AsyncSession,
    shipment_id: int,
) -> dict[str, Any]:
    from dz_fastapi.services.marking_codes import autoparts_marked_by_category

    await session.flush()
    document = (
        await session.execute(
            select(ShipmentDocument)
            .where(ShipmentDocument.id == shipment_id)
            .execution_options(populate_existing=True)
            .options(
                selectinload(ShipmentDocument.items)
                .selectinload(ShipmentDocumentItem.allocations)
                .selectinload(ShipmentDocumentItemLotAllocation.stock_lot),
                selectinload(ShipmentDocument.customer),
                selectinload(ShipmentDocument.warehouse),
            )
        )
    ).scalar_one_or_none()
    if document is None:
        raise LookupError("Реализация не найдена")
    customer = document.customer
    part_ids = {item.autopart_id for item in document.items if item.autopart_id}
    marked = await autoparts_marked_by_category(session, part_ids)
    parts = {
        part.id: _item_autopart_payload(part)
        for part in await session.scalars(
            select(AutoPart).where(AutoPart.id.in_(part_ids)).options(selectinload(AutoPart.brand))
        )
    } if part_ids else {}
    return {
        "document_id": document.id,
        "document_number": document.doc_number or f"DZ-{document.id}",
        # Собственный порядковый номер: он же уходит в УНФ и в УПД.
        "accounting_number": (
            document.doc_number if document.number_assigned_at is not None else None
        ),
        "document_date": _value(document.doc_date),
        "status": _value(document.status),
        "customer_order_id": document.customer_order_id,
        "customer": {
            "id": getattr(customer, "id", None),
            "name": getattr(customer, "name", None),
            "inn": getattr(customer, "inn", None),
            "kpp": getattr(customer, "kpp", None),
            "legal_address": getattr(customer, "legal_address", None),
            "postal_address": getattr(customer, "postal_address", None),
            "email_contact": getattr(customer, "email_contact", None),
            "email_outgoing_price": getattr(customer, "email_outgoing_price", None),
            "description": getattr(customer, "description", None),
            "comment": getattr(customer, "comment", None),
            "type_prices": _value(getattr(customer, "type_prices", None)),
            "credit_limit": _value(getattr(customer, "credit_limit", None)),
            "payment_terms_days": getattr(customer, "payment_terms_days", None),
            "one_c_contract": {
                "name": getattr(customer, "one_c_contract_name", None),
                "number": getattr(customer, "one_c_contract_number", None),
                "date": _value(getattr(customer, "one_c_contract_date", None)),
                "guid": getattr(customer, "one_c_contract_guid", None),
            },
        },
        "warehouse": {
            "id": getattr(document.warehouse, "id", None),
            "name": getattr(document.warehouse, "name", None),
        },
        "notes": document.notes,
        "items": [
            {
                "item_id": item.id,
                "physical": parts.get(item.autopart_id) or _item_autopart_payload(None),
                "customer_oem": item.customer_oem,
                "customer_brand": item.customer_brand,
                "customer_name": item.customer_name,
                "quantity": int(item.quantity or 0),
                "price": _value(item.price),
                "vat_rate": _value(item.vat_rate),
                "cost_price": _value(item.cost_price),
                "cost_total": _value(item.cost_total),
                "marking_required": item.autopart_id in marked,
                "import_marking_codes": list(item.import_marking_codes or []),
                "marking_codes": [
                    code
                    for allocation in item.allocations
                    for code in allocation.marking_codes or []
                ],
                "allocations": [
                    {
                        "stock_lot_id": allocation.stock_lot_id,
                        "provider_id": allocation.provider_id,
                        "quantity": int(allocation.quantity or 0),
                        "unit_cost_price": _value(allocation.unit_cost_price),
                        "total_cost_price": _value(allocation.total_cost_price),
                        "gtd_number": getattr(allocation.stock_lot, "gtd_number", None),
                        "country_code": getattr(allocation.stock_lot, "country_code", None),
                        "country_name": getattr(allocation.stock_lot, "country_name", None),
                        "marking_codes": list(allocation.marking_codes or []),
                    }
                    for allocation in (item.allocations or [])
                ],
            }
            for item in (document.items or [])
        ],
    }


async def build_shipment_correction_snapshot(
    session: AsyncSession,
    correction_id: int,
) -> dict[str, Any]:
    correction = (
        await session.execute(
            select(ShipmentCorrection)
            .where(ShipmentCorrection.id == correction_id)
            .options(
                selectinload(ShipmentCorrection.items),
                selectinload(ShipmentCorrection.shipment).selectinload(ShipmentDocument.customer),
            )
        )
    ).scalar_one_or_none()
    if correction is None:
        raise LookupError("Корректировка реализации не найдена")
    shipment = correction.shipment
    return {
        "document_id": correction.id,
        "document_number": correction.doc_number,
        "document_date": _value(correction.doc_date),
        "status": _value(correction.status),
        "source_shipment_id": shipment.id,
        "source_shipment_number": shipment.doc_number,
        "source_shipment_date": _value(shipment.doc_date),
        "source_shipment_external_id": shipment.external_id,
        "customer_id": shipment.customer_id,
        "customer_name": getattr(shipment.customer, "name", None),
        "basis_number": correction.basis_number,
        "basis_date": _value(correction.basis_date),
        "basis_description": correction.basis_description,
        "reason": correction.reason,
        "document_function": correction.document_function,
        "physical_stock_changed": False,
        "items": [
            {
                "shipment_item_id": item.shipment_item_id,
                "original_number": item.original_number,
                "product_name": item.product_name,
                "vendor_code": item.vendor_code,
                "quantity_before": item.quantity_before,
                "quantity_after": item.quantity_after,
                "price_before": _value(item.price_before),
                "price_after": _value(item.price_after),
                "vat_rate": _value(item.vat_rate),
            }
            for item in correction.items
        ],
    }


async def build_receipt_snapshot(
    session: AsyncSession,
    receipt_id: int,
) -> dict[str, Any]:
    receipt = (
        await session.execute(
            select(SupplierReceipt)
            .where(SupplierReceipt.id == receipt_id)
            .execution_options(populate_existing=True)
            .options(
                selectinload(SupplierReceipt.provider),
                selectinload(SupplierReceipt.warehouse),
                selectinload(SupplierReceipt.items)
                .selectinload(SupplierReceiptItem.autopart)
                .selectinload(AutoPart.brand),
            )
        )
    ).scalar_one_or_none()
    if receipt is None:
        raise LookupError("Поступление не найдено")
    from dz_fastapi.services.supplier_workflow import _provider_is_vat_payer

    # Поставщик без НДС (упрощённая система налогообложения и т.п.): строки
    # поступления уходят в УНФ «без НДС», а не со ставкой 22%.
    receipt_vat_rate = "22" if _provider_is_vat_payer(receipt.provider) else "none"
    return {
        "document_id": receipt.id,
        "document_number": receipt.document_number,
        "document_date": _value(receipt.document_date),
        "posted_at": _value(receipt.posted_at),
        "provider": {
            "id": getattr(receipt.provider, "id", None),
            "name": getattr(receipt.provider, "name", None),
            "inn": getattr(receipt.provider, "inn", None),
            "kpp": getattr(receipt.provider, "kpp", None),
            "one_c_contract": {
                "name": getattr(receipt.provider, "one_c_contract_name", None),
                "number": getattr(receipt.provider, "one_c_contract_number", None),
                "date": _value(getattr(receipt.provider, "one_c_contract_date", None)),
                "guid": getattr(receipt.provider, "one_c_contract_guid", None),
            },
        },
        "warehouse": {
            "id": getattr(receipt.warehouse, "id", None),
            "name": getattr(receipt.warehouse, "name", None),
        },
        "items": [
            {
                "item_id": item.id,
                "autopart": _item_autopart_payload(item.autopart),
                "oem": item.oem_number,
                "brand": item.brand_name,
                "name": item.autopart_name,
                "quantity": int(item.received_quantity or 0),
                "price": _value(item.price),
                "total_price_with_vat": _value(item.total_price_with_vat),
                "vat_rate": receipt_vat_rate,
                "gtd_number": item.gtd_code,
                "country_code": item.country_code,
                "country_name": item.country_name,
                "marking_codes": list(item.marking_codes or []),
                "customer_order_item_id": item.customer_order_item_id,
            }
            for item in (receipt.items or [])
        ],
    }


async def build_customer_order_snapshot(
    session: AsyncSession,
    order_id: int,
    *,
    accepted_only: bool = False,
) -> dict[str, Any]:
    order = (
        await session.execute(
            select(CustomerOrder)
            .where(CustomerOrder.id == order_id)
            .options(
                selectinload(CustomerOrder.customer),
                selectinload(CustomerOrder.items)
                .selectinload(CustomerOrderItem.autopart)
                .selectinload(AutoPart.brand),
            )
        )
    ).scalar_one_or_none()
    if order is None:
        raise LookupError("Заказ клиента не найден")
    customer = order.customer
    items = []
    fully_rejected = any(int(item.requested_qty or 0) > 0 for item in order.items)
    for item in order.items:
        requested = max(int(item.requested_qty or 0), 0)
        accepted = 0
        if item.status in {
            CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK, CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER,
        }:
            accepted = (
                int(item.ship_qty) if item.ship_qty is not None
                else requested - int(item.reject_qty or 0)
            )
            accepted = max(0, min(requested, accepted))
        if requested and item.status != CUSTOMER_ORDER_ITEM_STATUS.REJECTED and (
            accepted or int(item.reject_qty or 0) < requested
        ):
            fully_rejected = False
        quantity = accepted if accepted_only else requested
        if not quantity:
            continue
        items.append({
            "item_id": item.id,
            "autopart": _item_autopart_payload(item.autopart),
            "oem": item.actual_oem or item.oem,
            "brand": item.actual_brand or item.brand,
            "name": item.actual_name or item.name,
            "quantity": quantity,
            "requested_qty": requested,
            "price": _value(item.requested_price),
            "requested_price": _value(item.requested_price),
            "vat_rate": "22",
        })
    return {
        "document_id": order.id,
        "document_number": order.order_number or f"DZ-CO-{order.id}",
        "document_date": _value(order.order_date or order.received_at),
        "status": _value(order.status),
        "customer": {
            "id": getattr(customer, "id", None),
            "name": getattr(customer, "name", None),
            "legal_name": getattr(customer, "legal_name", None),
            "inn": getattr(customer, "inn", None),
            "kpp": getattr(customer, "kpp", None),
        },
        "warehouse": None,
        "items": items,
        **({"fully_rejected": fully_rejected} if accepted_only else {}),
    }


async def build_supplier_order_snapshot(
    session: AsyncSession,
    order_id: int,
) -> dict[str, Any]:
    order = (
        await session.execute(
            select(SupplierOrder)
            .where(SupplierOrder.id == order_id)
            .options(
                selectinload(SupplierOrder.provider),
                selectinload(SupplierOrder.items)
                .selectinload(SupplierOrderItem.autopart)
                .selectinload(AutoPart.brand),
            )
        )
    ).scalar_one_or_none()
    if order is None:
        raise LookupError("Заказ поставщику не найден")
    provider = order.provider
    return {
        "document_id": order.id,
        "document_number": f"DZ-SO-{order.id}",
        "document_date": _value(order.sent_at or order.created_at),
        "status": _value(order.status),
        "provider": {
            "id": getattr(provider, "id", None),
            "name": getattr(provider, "name", None),
            "legal_name": getattr(provider, "legal_name", None),
            "inn": getattr(provider, "inn", None),
            "kpp": getattr(provider, "kpp", None),
            "one_c_contract": {
                "name": getattr(provider, "one_c_contract_name", None),
                "number": getattr(provider, "one_c_contract_number", None),
                "date": _value(getattr(provider, "one_c_contract_date", None)),
                "guid": getattr(provider, "one_c_contract_guid", None),
            },
        },
        "warehouse": None,
        "items": [
            {
                "item_id": item.id,
                "autopart": _item_autopart_payload(item.autopart),
                "oem": item.oem_number,
                "brand": item.brand_name,
                "name": item.autopart_name,
                "quantity": int(item.quantity or 0),
                "price": _value(item.price),
                "vat_rate": "22",
            }
            for item in (order.items or [])
            if int(item.quantity or 0) > 0
        ],
    }


async def build_return_snapshot(
    session: AsyncSession,
    *,
    return_id: int,
    to_supplier: bool,
) -> dict[str, Any]:
    model = ReturnToSupplier if to_supplier else ReturnFromCustomer
    document = (
        await session.execute(
            select(model)
            .where(model.id == return_id)
            .options(
                selectinload(model.items)
                .selectinload(ReturnItem.autopart)
                .selectinload(AutoPart.brand),
                selectinload(model.warehouse),
                selectinload(model.provider if to_supplier else model.customer),
            )
        )
    ).scalar_one_or_none()
    if document is None:
        raise LookupError("Возврат не найден")
    party = document.provider if to_supplier else document.customer
    party_key = "provider" if to_supplier else "customer"
    party_payload = {
        "id": getattr(party, "id", None),
        "name": getattr(party, "name", None),
        "legal_name": getattr(party, "legal_name", None),
        "inn": getattr(party, "inn", None),
        "kpp": getattr(party, "kpp", None),
    }
    if party is not None:
        party_payload["one_c_contract"] = {
            "name": getattr(party, "one_c_contract_name", None),
            "number": getattr(party, "one_c_contract_number", None),
            "date": _value(getattr(party, "one_c_contract_date", None)),
            "guid": getattr(party, "one_c_contract_guid", None),
        }
    return {
        "document_id": document.id,
        "document_number": document.doc_number or f"DZ-RET-{document.id}",
        "basis_entity_type": "supplier_receipt" if to_supplier else "shipment",
        "basis_entity_id": (document.supplier_receipt_id if to_supplier
                            else document.shipment_document_id),
        "document_date": _value(document.doc_date),
        "status": _value(document.status),
        party_key: party_payload,
        "warehouse": {
            "id": getattr(document.warehouse, "id", None),
            "name": getattr(document.warehouse, "name", None),
        },
        "items": [
            {
                "item_id": item.id,
                "autopart": _item_autopart_payload(item.autopart),
                "oem": item.oem_number,
                "brand": item.brand_name,
                "name": item.autopart_name,
                "marking_codes": list(item.marking_codes or []),
                "quantity": int(item.quantity or 0),
                "price": _value(item.price),
                # Ставка 0 у нас означает «без НДС» (юрлицо Ozon), а не ставку 0%.
                "vat_rate": (
                    "none"
                    if item.vat_rate is not None and Decimal(str(item.vat_rate)) == 0
                    else _value(item.vat_rate if item.vat_rate is not None else 22)
                ),
            }
            for item in (document.items or [])
            if int(item.quantity or 0) > 0
        ],
    }


async def build_stock_document_snapshot(
    session: AsyncSession,
    document_id: int,
) -> dict[str, Any]:
    document = (
        await session.execute(
            select(StockDocument)
            .where(StockDocument.id == document_id)
            .options(
                selectinload(StockDocument.items)
                .selectinload(StockDocumentItem.autopart)
                .selectinload(AutoPart.brand),
                selectinload(StockDocument.warehouse),
            )
        )
    ).scalar_one_or_none()
    if document is None:
        raise LookupError("Складской документ не найден")
    from dz_fastapi.services.ozon_price_receipt import REASON, own_price

    # A receipt made from our pricelist has no purchase cost, and UNF does not
    # post a receipt without an amount: the pricelist price stands in.
    prices = {}
    if document.reason == REASON:
        for item in document.items or []:
            if not item.cost_price:
                prices[item.id] = await own_price(session, item.autopart_id)
    return {
        "document_id": document.id,
        "document_number": document.document_number,
        "document_date": _value(document.document_date),
        "document_type": _value(document.doc_type),
        "status": _value(document.status),
        "reason": document.reason,
        "warehouse": {
            "id": getattr(document.warehouse, "id", None),
            "name": getattr(document.warehouse, "name", None),
        },
        "items": [
            {
                "item_id": item.id,
                "autopart": _item_autopart_payload(item.autopart),
                "quantity": int(item.quantity or 0),
                "cost_price": _value(prices.get(item.id) or item.cost_price),
                "gtd_number": item.gtd_number,
                "country_code": item.country_code,
                "country_name": item.country_name,
            }
            for item in (document.items or [])
        ],
    }


async def build_production_wave_snapshot(
    session: AsyncSession,
    wave_id: int,
) -> dict[str, Any]:
    wave = (
        await session.execute(
            select(ProductionWave)
            .where(ProductionWave.id == wave_id)
            .options(
                selectinload(ProductionWave.items)
                .selectinload(ProductionWaveItem.finished_autopart)
                .selectinload(AutoPart.brand),
                selectinload(ProductionWave.items)
                .selectinload(ProductionWaveItem.allocations)
                .selectinload(ProductionWaveAllocation.material_autopart)
                .selectinload(AutoPart.brand),
                selectinload(ProductionWave.warehouse),
            )
        )
    ).scalar_one_or_none()
    if wave is None:
        raise LookupError("Производственная волна не найдена")
    return {
        "document_id": wave.id,
        "number": wave.number or f"DZ-WAVE-{wave.id}",
        "status": _value(wave.status),
        "completed_at": _value(wave.completed_at),
        "warehouse": {
            "id": getattr(wave.warehouse, "id", None),
            "name": getattr(wave.warehouse, "name", None),
        },
        "total_produced_quantity": int(wave.total_produced_quantity or 0),
        "total_material_cost": _value(wave.total_material_cost),
        "total_packaging_cost": _value(wave.total_packaging_cost),
        "total_finished_cost": _value(wave.total_finished_cost),
        "items": [
            {
                "item_id": item.id,
                "finished": _item_autopart_payload(item.finished_autopart),
                "quantity": int(item.produced_quantity or 0),
                "unit_cost": _value(item.unit_cost),
                "total_cost": _value(item.total_cost),
                "materials": [
                    {
                        "allocation_id": allocation.id,
                        "material": _item_autopart_payload(allocation.material_autopart),
                        "stock_lot_id": allocation.stock_lot_id,
                        "output_stock_lot_id": allocation.output_stock_lot_id,
                        "quantity": int(allocation.consumed_quantity or 0),
                        "gtd_number": allocation.gtd_number,
                        "country_code": allocation.country_code,
                        "country_name": allocation.country_name,
                        "marking_codes": list(allocation.marking_codes or []),
                    }
                    for allocation in (item.allocations or [])
                ],
            }
            for item in (wave.items or [])
        ],
    }


async def enqueue_one_c_event(
    session: AsyncSession,
    *,
    entity_type: str,
    entity_id: int,
    event_type: str,
    payload: dict[str, Any],
    ed_only: bool = False,
    refresh_pending: bool = False,
) -> OneCExchangeEvent:
    # A business transition is immutable. Its snapshot may nevertheless gain
    # derived values after first enqueue (for example FIFO allocations after
    # posting). Such changes must not create a second delivery to 1C.
    bind = session.get_bind()
    if bind.dialect.name == "postgresql":
        type_key = zlib.crc32(entity_type.encode("utf-8"))
        if type_key >= 2**31:
            type_key -= 2**32
        await session.execute(
            text("SELECT pg_advisory_xact_lock(:type_key, :entity_id)"),
            {
                "type_key": type_key,
                "entity_id": int(entity_id),
            },
        )

    latest = (
        await session.execute(
            select(OneCExchangeEvent)
            .where(
                OneCExchangeEvent.entity_type == entity_type,
                OneCExchangeEvent.entity_id == entity_id,
            )
            .order_by(OneCExchangeEvent.id.desc())
            .limit(1)
            .with_for_update()
        )
    ).scalar_one_or_none()
    from dz_fastapi.services.barter import operational_marker

    marker = ((latest.payload or {}).get("barter_marker") if latest is not None
              else await operational_marker(session, entity_type, payload))
    if marker:
        payload = {**payload, "barter_marker": marker}
    if latest is not None and (latest.payload or {}).get("unf_origin"):
        # Local physical handling of an imported document must not recreate it in UNF.
        return latest
    if latest is not None and not (latest.payload or {}).get("unf_numbering"):
        payload.pop("unf_numbering", None)
    if latest is not None and (latest.payload or {}).get("unf_numbering"):
        payload = {**payload, "unf_numbering": True}
        if (latest.payload or {}).get("accounting_number"):
            payload["accounting_number"] = latest.payload["accounting_number"]
        if latest.ed_unf_ref:
            payload["_unf_ref"] = latest.ed_unf_ref
    if latest is not None and latest.event_type == event_type:
        if refresh_pending and not event_can_be_rebuilt(latest):
            raise ValueError("Событие уже передавалось в 1С")
        if refresh_pending:
            latest.payload = payload
            latest.ed_last_error = None
        return latest

    transition_no = 1
    if latest is not None:
        transition_no = (
            int(
                await session.scalar(
                    select(func.count(OneCExchangeEvent.id)).where(
                        OneCExchangeEvent.entity_type == entity_type,
                        OneCExchangeEvent.entity_id == entity_id,
                    )
                )
                or 0
            )
            + 1
        )
    base_key = f"{entity_type}:{entity_id}:{event_type}"
    idempotency_key = base_key if transition_no == 1 else f"{base_key}:{transition_no}"
    event = OneCExchangeEvent(
        entity_type=entity_type,
        entity_id=entity_id,
        event_type=event_type,
        payload=payload,
        ed_only=ed_only,
        payload_version=1,
        idempotency_key=idempotency_key,
        status=OneCExchangeEventStatus.PENDING,
    )
    try:
        async with session.begin_nested():
            session.add(event)
            await session.flush()
    except IntegrityError:
        # A concurrent request may insert the same stable key after the lookup
        # above. The savepoint keeps the caller transaction usable.
        existing = (
            await session.execute(
                select(OneCExchangeEvent).where(
                    OneCExchangeEvent.idempotency_key == idempotency_key
                )
            )
        ).scalar_one_or_none()
        if existing is not None:
            return existing
        raise
    return event


def event_can_be_rebuilt(event: OneCExchangeEvent) -> bool:
    return (
        event.status == OneCExchangeEventStatus.PENDING
        and not event.attempt_count
        and event.ed_message_no is None
        and event.ed_sent_at is None
        and event.ed_transport_confirmed_at is None
        and event.ed_unf_received_at is None
    )


async def enqueue_shipment_event(
    session: AsyncSession, shipment_id: int, event_type: str = EVENT_POSTED,
    *, refresh_pending: bool = False, request_unf_number: bool = False,
) -> OneCExchangeEvent:
    payload = await build_shipment_snapshot(session, shipment_id)
    if request_unf_number:
        payload["unf_numbering"] = True
    event = await enqueue_one_c_event(
        session,
        entity_type=ENTITY_SHIPMENT,
        entity_id=shipment_id,
        event_type=event_type,
        payload=payload,
        refresh_pending=refresh_pending,
    )
    shipment = await session.get(ShipmentDocument, shipment_id)
    if (shipment.external_id or "").startswith("partssoft:invoice:"):
        # Бартер с Автеком считается только у нас: в 1С такая реализация не идёт.
        event.ed_excluded_at = event.ed_excluded_at or now_moscow()
        event.ed_exclusion_reason = "Бартер: накладная сайта, в 1С не передаётся"
    return event


async def enqueue_shipment_correction_event(
    session: AsyncSession,
    correction_id: int,
) -> OneCExchangeEvent:
    payload = await build_shipment_correction_snapshot(session, correction_id)
    return await enqueue_one_c_event(
        session,
        entity_type=ENTITY_SHIPMENT_CORRECTION,
        entity_id=correction_id,
        event_type=EVENT_POSTED,
        payload=payload,
    )


async def enqueue_receipt_event(
    session: AsyncSession, receipt_id: int, event_type: str = EVENT_POSTED,
    *, request_unf_number: bool = False,
) -> OneCExchangeEvent:
    payload = await build_receipt_snapshot(session, receipt_id)
    if request_unf_number:
        payload["unf_numbering"] = True
    return await enqueue_one_c_event(
        session,
        entity_type=ENTITY_RECEIPT,
        entity_id=receipt_id,
        event_type=event_type,
        payload=payload,
    )


async def enqueue_stock_document_event(
    session: AsyncSession, document_id: int, event_type: str = EVENT_POSTED,
    *, request_unf_number: bool = False,
) -> OneCExchangeEvent:
    payload = await build_stock_document_snapshot(session, document_id)
    if request_unf_number:
        payload["unf_numbering"] = True
    return await enqueue_one_c_event(
        session,
        entity_type=ENTITY_STOCK_DOCUMENT,
        entity_id=document_id,
        event_type=event_type,
        payload=payload,
    )


async def enqueue_production_wave_event(
    session: AsyncSession, wave_id: int, event_type: str = EVENT_COMPLETED
) -> OneCExchangeEvent:
    payload = await build_production_wave_snapshot(session, wave_id)
    return await enqueue_one_c_event(
        session,
        entity_type=ENTITY_PRODUCTION_WAVE,
        entity_id=wave_id,
        event_type=event_type,
        payload=payload,
    )


async def enqueue_customer_order_event(
    session: AsyncSession, order_id: int, event_type: str = EVENT_POSTED
) -> OneCExchangeEvent:
    return await enqueue_one_c_event(
        session,
        entity_type=ENTITY_CUSTOMER_ORDER,
        entity_id=order_id,
        event_type=event_type,
        payload=await build_customer_order_snapshot(session, order_id),
    )


async def enqueue_supplier_order_event(
    session: AsyncSession, order_id: int, event_type: str = EVENT_POSTED
) -> OneCExchangeEvent:
    return await enqueue_one_c_event(
        session,
        entity_type=ENTITY_SUPPLIER_ORDER,
        entity_id=order_id,
        event_type=event_type,
        payload=await build_supplier_order_snapshot(session, order_id),
    )


async def enqueue_return_event(
    session: AsyncSession,
    *,
    return_id: int,
    to_supplier: bool,
    event_type: str = EVENT_POSTED,
    request_unf_number: bool = False,
) -> OneCExchangeEvent:
    payload = await build_return_snapshot(session, return_id=return_id, to_supplier=to_supplier)
    if request_unf_number:
        payload["unf_numbering"] = True
    return await enqueue_one_c_event(
        session,
        entity_type=(ENTITY_SUPPLIER_RETURN if to_supplier else ENTITY_CUSTOMER_RETURN),
        entity_id=return_id,
        event_type=event_type,
        payload=payload,
        ed_only=True,
    )


async def backfill_pending_shipment_events(session: AsyncSession) -> int:
    ids = (
        (
            await session.execute(
                select(ShipmentDocument.id).where(
                    exchangeable_shipment(),
                    ShipmentDocument.sync_status == SyncStatus.PENDING,
                )
            )
        )
        .scalars()
        .all()
    )
    before = int(
        (
            await session.execute(
                select(func.count(OneCExchangeEvent.id)).where(
                    OneCExchangeEvent.entity_type == ENTITY_SHIPMENT
                )
            )
        ).scalar_one()
    )
    for shipment_id in ids:
        event = await enqueue_shipment_event(session, int(shipment_id))
        if event.status in (
            OneCExchangeEventStatus.SUCCEEDED,
            OneCExchangeEventStatus.ERROR,
        ):
            await retry_one_c_event(session, event.id)
    after = int(
        (
            await session.execute(
                select(func.count(OneCExchangeEvent.id)).where(
                    OneCExchangeEvent.entity_type == ENTITY_SHIPMENT
                )
            )
        ).scalar_one()
    )
    return max(after - before, 0)


async def get_or_create_delivery_batch(
    session: AsyncSession,
    *,
    channel: str,
    entity_types: Iterable[str],
    event_types: Optional[Iterable[str]] = None,
    limit: int = 100,
) -> Optional[OneCExchangeBatch]:
    await session.execute(
        text("SELECT pg_advisory_xact_lock(:key)"),
        {"key": OUTBOX_LOCK_KEY},
    )
    active = (
        await session.execute(
            select(OneCExchangeBatch)
            .where(
                OneCExchangeBatch.channel == channel,
                OneCExchangeBatch.status == OneCExchangeBatchStatus.SENT,
            )
            .options(
                selectinload(OneCExchangeBatch.items).selectinload(OneCExchangeBatchItem.event)
            )
            .order_by(OneCExchangeBatch.id.desc())
            .limit(1)
        )
    ).scalar_one_or_none()
    now = now_moscow()
    if active is not None:
        active.attempt_count += 1
        active.last_sent_at = now
        for item in active.items:
            item.event.attempt_count += 1
            item.event.last_attempt_at = now
        await session.flush()
        return active

    event_stmt = (
        select(OneCExchangeEvent)
        .where(
            OneCExchangeEvent.status == OneCExchangeEventStatus.PENDING,
            OneCExchangeEvent.entity_type.in_(list(entity_types)),
            OneCExchangeEvent.ed_only.is_(False),
            or_(
                OneCExchangeEvent.next_attempt_at.is_(None),
                OneCExchangeEvent.next_attempt_at <= now,
            ),
        )
        .order_by(OneCExchangeEvent.created_at, OneCExchangeEvent.id)
        .limit(limit)
        .with_for_update(skip_locked=True)
    )
    if event_types is not None:
        event_stmt = event_stmt.where(OneCExchangeEvent.event_type.in_(list(event_types)))
    events = list((await session.execute(event_stmt)).scalars().all())
    if not events:
        return None
    content_hash = hashlib.sha256(
        "|".join(event.idempotency_key for event in events).encode("utf-8")
    ).hexdigest()
    batch = OneCExchangeBatch(
        channel=channel,
        status=OneCExchangeBatchStatus.SENT,
        content_hash=content_hash,
        sent_at=now,
        last_sent_at=now,
        attempt_count=1,
    )
    session.add(batch)
    await session.flush()
    for event in events:
        event.status = OneCExchangeEventStatus.IN_FLIGHT
        event.attempt_count += 1
        event.last_attempt_at = now
        session.add(OneCExchangeBatchItem(batch_id=batch.id, event_id=event.id))
    await session.flush()
    return (
        await session.execute(
            select(OneCExchangeBatch)
            .where(OneCExchangeBatch.id == batch.id)
            .options(
                selectinload(OneCExchangeBatch.items).selectinload(OneCExchangeBatchItem.event)
            )
            .execution_options(populate_existing=True)
        )
    ).scalar_one()


async def _set_source_sync_state(
    session: AsyncSession,
    event: OneCExchangeEvent,
    *,
    status: SyncStatus,
    external_id: Optional[str] = None,
) -> None:
    model = {
        ENTITY_SHIPMENT: ShipmentDocument,
        ENTITY_SHIPMENT_CORRECTION: ShipmentCorrection,
        ENTITY_STOCK_DOCUMENT: StockDocument,
        ENTITY_PRODUCTION_WAVE: ProductionWave,
    }.get(event.entity_type)
    if model is None:
        return
    source = await session.get(model, event.entity_id)
    if source is None:
        return
    source.sync_status = status
    if external_id:
        source.external_id = external_id


async def acknowledge_delivery_batch(
    session: AsyncSession,
    *,
    batch_uid: str,
    success: bool,
    error: Optional[str] = None,
    external_ids: Optional[dict[str, str]] = None,
    event_results: Optional[dict[str, dict[str, Any]]] = None,
) -> OneCExchangeBatch:
    batch = (
        await session.execute(
            select(OneCExchangeBatch)
            .where(OneCExchangeBatch.batch_uid == batch_uid)
            .options(
                selectinload(OneCExchangeBatch.items).selectinload(OneCExchangeBatchItem.event)
            )
            .with_for_update()
        )
    ).scalar_one_or_none()
    if batch is None:
        raise LookupError("Пакет обмена с 1С не найден")
    if batch.status == OneCExchangeBatchStatus.SUCCEEDED:
        return batch
    now = now_moscow()
    external_ids = external_ids or {}
    event_results = event_results or {}
    if event_results:
        batch_event_uids = {item.event.event_uid for item in batch.items}
        result_event_uids = set(event_results)
        unknown = result_event_uids - batch_event_uids
        missing = batch_event_uids - result_event_uids
        if unknown:
            raise ValueError("Ответ 1С содержит неизвестные события: " + ", ".join(sorted(unknown)))
        if missing:
            raise ValueError(
                "В ответе 1С нет результатов для событий: " + ", ".join(sorted(missing))
            )

        failed_messages: list[str] = []
        for item in batch.items:
            event = item.event
            result = event_results[event.event_uid]
            event_success = bool(result.get("success"))
            external_id = str(result.get("external_id") or "").strip() or None
            event_error = str(result.get("error") or "").strip() or None
            event.confirmed_at = now
            if event_success:
                event.status = OneCExchangeEventStatus.SUCCEEDED
                event.external_id = external_id
                event.last_error = None
                await _set_source_sync_state(
                    session,
                    event,
                    status=SyncStatus.SYNCED,
                    external_id=external_id,
                )
            else:
                message = event_error or "1С отклонила документ"
                event.status = OneCExchangeEventStatus.ERROR
                event.last_error = message
                failed_messages.append(f"{event.event_uid}: {message}")
                await _set_source_sync_state(session, event, status=SyncStatus.ERROR)

        batch.confirmed_at = now
        if failed_messages:
            batch.status = OneCExchangeBatchStatus.ERROR
            batch.last_error = "; ".join(failed_messages)[:4000]
        else:
            batch.status = OneCExchangeBatchStatus.SUCCEEDED
            batch.last_error = None
    elif success:
        batch.status = OneCExchangeBatchStatus.SUCCEEDED
        batch.confirmed_at = now
        batch.last_error = None
        for item in batch.items:
            event = item.event
            external_id = external_ids.get(event.event_uid)
            event.status = OneCExchangeEventStatus.SUCCEEDED
            event.confirmed_at = now
            event.last_error = None
            if external_id:
                event.external_id = external_id
            await _set_source_sync_state(
                session,
                event,
                status=SyncStatus.SYNCED,
                external_id=external_id,
            )
    else:
        message = str(error or "1С отклонила пакет").strip()
        batch.status = OneCExchangeBatchStatus.ERROR
        batch.last_error = message
        for item in batch.items:
            event = item.event
            event.status = OneCExchangeEventStatus.ERROR
            event.last_error = message
            await _set_source_sync_state(session, event, status=SyncStatus.ERROR)
    await session.flush()
    return batch


async def acknowledge_latest_batch(
    session: AsyncSession,
    *,
    channel: str,
) -> Optional[OneCExchangeBatch]:
    batch_uid = (
        await session.execute(
            select(OneCExchangeBatch.batch_uid)
            .where(
                OneCExchangeBatch.channel == channel,
                OneCExchangeBatch.status == OneCExchangeBatchStatus.SENT,
            )
            .order_by(OneCExchangeBatch.id.desc())
            .limit(1)
        )
    ).scalar_one_or_none()
    if batch_uid is None:
        return None
    return await acknowledge_delivery_batch(session, batch_uid=batch_uid, success=True)


async def retry_one_c_event(
    session: AsyncSession,
    event_id: int,
) -> OneCExchangeEvent:
    event = await session.get(OneCExchangeEvent, event_id)
    if event is None:
        raise LookupError("Событие обмена с 1С не найдено")
    active_batches = (
        (
            await session.execute(
                select(OneCExchangeBatch)
                .join(OneCExchangeBatchItem)
                .where(
                    OneCExchangeBatchItem.event_id == event.id,
                    OneCExchangeBatch.status == OneCExchangeBatchStatus.SENT,
                )
                .options(
                    selectinload(OneCExchangeBatch.items).selectinload(OneCExchangeBatchItem.event)
                )
            )
        )
        .scalars()
        .all()
    )
    for batch in active_batches:
        batch.status = OneCExchangeBatchStatus.ERROR
        batch.last_error = "Пакет отменён администратором для повторной отправки"
        for batch_item in batch.items:
            batch_event = batch_item.event
            batch_event.status = OneCExchangeEventStatus.PENDING
            batch_event.next_attempt_at = None
            batch_event.last_error = None
            await _set_source_sync_state(session, batch_event, status=SyncStatus.PENDING)
    event.status = OneCExchangeEventStatus.PENDING
    event.next_attempt_at = None
    event.last_error = None
    event.confirmed_at = None
    await _set_source_sync_state(session, event, status=SyncStatus.PENDING)
    await session.flush()
    return event


async def get_one_c_outbox_status(session: AsyncSession) -> dict[str, Any]:
    counts = dict(
        (
            await session.execute(
                select(OneCExchangeEvent.status, func.count()).group_by(OneCExchangeEvent.status)
            )
        ).all()
    )
    active_batch = (
        await session.execute(
            select(OneCExchangeBatch)
            .where(OneCExchangeBatch.status == OneCExchangeBatchStatus.SENT)
            .order_by(OneCExchangeBatch.id.desc())
            .limit(1)
        )
    ).scalar_one_or_none()
    return {
        "pending_events": int(counts.get(OneCExchangeEventStatus.PENDING, 0)),
        "in_flight_events": int(counts.get(OneCExchangeEventStatus.IN_FLIGHT, 0)),
        "succeeded_events": int(counts.get(OneCExchangeEventStatus.SUCCEEDED, 0)),
        "error_events": int(counts.get(OneCExchangeEventStatus.ERROR, 0)),
        "active_batch_uid": active_batch.batch_uid if active_batch else None,
        "active_batch_sent_at": active_batch.sent_at if active_batch else None,
    }


def latest_exchange_event():
    """Filter active problems to the latest accounting operation per document."""
    newer = OneCExchangeEvent.__table__.alias("newer_exchange_event")
    return ~select(newer.c.id).where(
        newer.c.entity_type == OneCExchangeEvent.entity_type,
        newer.c.entity_id == OneCExchangeEvent.entity_id,
        newer.c.id > OneCExchangeEvent.id,
    ).exists()


def serialize_one_c_event(
    event: OneCExchangeEvent,
    *,
    include_payload: bool = True,
) -> dict[str, Any]:
    payload = event.payload or {}
    party_role = "customer" if payload.get("customer") else "provider"
    party = payload.get(party_role) or {}
    result = {
        "id": event.id,
        "event_uid": event.event_uid,
        "entity_type": event.entity_type,
        "entity_id": event.entity_id,
        "document_number": payload.get("document_number"),
        "party_role": party_role if party else None,
        "party_id": party.get("id"),
        "party_name": party.get("name"),
        "event_type": event.event_type,
        "payload_version": event.payload_version,
        "idempotency_key": event.idempotency_key,
        "ed_only": event.ed_only,
        "status": _value(event.status),
        "attempt_count": event.attempt_count,
        "last_attempt_at": event.last_attempt_at,
        "confirmed_at": event.confirmed_at,
        "external_id": event.external_id,
        "last_error": event.last_error,
        "ed_message_no": event.ed_message_no,
        "ed_sent_at": event.ed_sent_at,
        "ed_transport_confirmed_at": event.ed_transport_confirmed_at,
        "ed_last_error": event.ed_last_error,
        "ed_excluded_at": event.ed_excluded_at,
        "ed_exclusion_reason": event.ed_exclusion_reason,
        "ed_unf_ref": event.ed_unf_ref,
        "ed_unf_number": event.ed_unf_number,
        "ed_unf_date": event.ed_unf_date,
        "ed_unf_posted": event.ed_unf_posted,
        "ed_unf_received_at": event.ed_unf_received_at,
        "ed_odata_audit": event.ed_odata_audit,
        "ed_odata_checked_at": event.ed_odata_checked_at,
        "created_at": event.created_at,
        "updated_at": event.updated_at,
    }
    if include_payload:
        result["payload"] = event.payload
    return result


def serialize_one_c_batch(batch: OneCExchangeBatch) -> dict[str, Any]:
    return {
        "id": batch.id,
        "batch_uid": batch.batch_uid,
        "channel": batch.channel,
        "status": _value(batch.status),
        "content_hash": batch.content_hash,
        "attempt_count": batch.attempt_count,
        "event_count": len(batch.items or []),
        "event_uids": [item.event.event_uid for item in (batch.items or [])],
        "sent_at": batch.sent_at,
        "last_sent_at": batch.last_sent_at,
        "confirmed_at": batch.confirmed_at,
        "last_error": batch.last_error,
        "created_at": batch.created_at,
    }

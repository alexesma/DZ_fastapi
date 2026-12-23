"""Reconcile actual posted barter movements without changing their stock identity."""

import hashlib
import json
from datetime import date
from decimal import Decimal

from sqlalchemy import case, exists, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.barter import BarterAccount
from dz_fastapi.models.diadoc import DiadocIncomingDocument, DiadocOutgoingDocument
from dz_fastapi.models.finance import CustomerPayment, PaymentMethod, SupplierPayment
from dz_fastapi.models.inventory import (
    ReturnDocumentStatus,
    ReturnFromCustomer,
    ReturnItem,
    ReturnToSupplier,
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentItemLotAllocation,
    ShipmentDocumentStatus,
    StockLot,
)
from dz_fastapi.models.one_c import OneCExchangeEvent
from dz_fastapi.models.partner import (
    SupplierReceipt,
    SupplierReceiptCorrection,
    SupplierReceiptCorrectionItem,
    SupplierReceiptItem,
)
from dz_fastapi.models.shipment_correction import (
    ShipmentCorrection,
    ShipmentCorrectionItem,
    ShipmentCorrectionStatus,
)

ZERO = Decimal("0.00")
MARKER = "DragonZap: оперативный бартер; сверка первичных документов"


def month_end(month: date) -> date:
    return date(month.year + (month.month == 12), month.month % 12 + 1, 1)


def money(value) -> Decimal:
    return Decimal(str(value or 0)).quantize(Decimal("0.01"))


def fingerprint(report: dict) -> str:
    return hashlib.sha256(
        json.dumps(report, sort_keys=True, ensure_ascii=False).encode()
    ).hexdigest()


async def operational_marker(session, entity_type: str, payload: dict) -> str | None:
    """Classify new operational documents by the explicitly paired roles and start date."""
    roles = {
        "shipment": "customer",
        "supplier_receipt": "provider",
        "customer_return": "customer",
        "supplier_return": "provider",
    }
    role = roles.get(entity_type)
    if not role or not (payload.get(role) or {}).get("id"):
        return None
    try:
        day = date.fromisoformat(str(payload.get("document_date") or payload.get("posted_at"))[:10])
    except (ValueError, TypeError):
        return None
    account = await session.scalar(
        select(BarterAccount.id).where(
            getattr(BarterAccount, f"{role}_id") == payload[role]["id"],
            BarterAccount.unf_operational.is_(True),
            BarterAccount.start_date <= day,
        )
    )
    return MARKER if account is not None else None


def operational_shipment_condition():
    """The shipment has been classified as preliminary in its exchange event."""
    return exists(
        select(OneCExchangeEvent.id).where(
            OneCExchangeEvent.entity_type == "shipment",
            OneCExchangeEvent.entity_id == ShipmentDocument.id,
            OneCExchangeEvent.payload["barter_marker"].as_string() == MARKER,
        )
    )


def _local_day(column):
    return func.date(func.timezone("Europe/Moscow", column))


def _line_sum(quantity, price, line_total=None):
    amount = quantity * price
    if line_total is not None:
        amount = func.coalesce(line_total, amount)
    return func.sum(amount), func.count().filter(amount.is_(None), quantity != 0)


async def _movements(session: AsyncSession, account: BarterAccount, end: date) -> list[dict]:
    results = []

    async def collect(
        kind, sign, doc, line, relation, day, number, condition, quantity, price, total=None
    ):
        amount, missing = _line_sum(quantity, price, total)
        rows = (
            await session.execute(
                select(
                    doc.id,
                    day.label("date"),
                    number.label("number"),
                    amount.label("amount"),
                    missing.label("missing"),
                )
                .join(line, relation)
                .where(condition, day >= account.start_date, day < end)
                .group_by(doc.id, day, number)
            )
        ).all()
        for row in rows:
            results.append(
                {
                    "kind": kind,
                    "id": row.id,
                    "date": row.date.isoformat(),
                    "number": row.number or str(row.id),
                    "amount": str(money(row.amount)),
                    "sign": sign,
                    "missing_prices": row.missing,
                }
            )

    receipt, item = SupplierReceipt, SupplierReceiptItem
    await collect(
        "supplier_receipt",
        1,
        receipt,
        item,
        item.receipt_id == receipt.id,
        func.coalesce(receipt.document_date, _local_day(receipt.posted_at)),
        receipt.document_number,
        (receipt.provider_id == account.provider_id)
        & receipt.posted_at.is_not(None)
        & receipt.is_technical.is_(False)
        & receipt.replaced_at.is_(None),
        item.received_quantity,
        item.price,
        case((item.received_quantity == 0, ZERO), else_=item.total_price_with_vat),
    )
    shipment, item = ShipmentDocument, ShipmentDocumentItem
    await collect(
        "shipment",
        -1,
        shipment,
        item,
        item.document_id == shipment.id,
        _local_day(shipment.doc_date),
        shipment.doc_number,
        (shipment.customer_id == account.customer_id)
        & (shipment.status == ShipmentDocumentStatus.POSTED),
        item.quantity,
        item.price,
    )
    ret = ReturnFromCustomer
    await collect(
        "customer_return",
        1,
        ret,
        ReturnItem,
        ReturnItem.return_from_customer_id == ret.id,
        _local_day(ret.doc_date),
        ret.doc_number,
        (ret.customer_id == account.customer_id) & (ret.status == ReturnDocumentStatus.CONFIRMED),
        ReturnItem.quantity,
        ReturnItem.price,
    )
    ret = ReturnToSupplier
    await collect(
        "supplier_return",
        -1,
        ret,
        ReturnItem,
        ReturnItem.return_to_supplier_id == ret.id,
        _local_day(ret.doc_date),
        ret.doc_number,
        (ret.provider_id == account.provider_id)
        & ret.status.in_([ReturnDocumentStatus.SHIPPED, ReturnDocumentStatus.CONFIRMED])
        & ret.supplier_receipt_correction_id.is_(None),
        ReturnItem.quantity,
        ReturnItem.price,
    )
    correction, line = SupplierReceiptCorrection, SupplierReceiptCorrectionItem
    receipt_day = func.coalesce(correction.document_date, _local_day(correction.posted_at))
    correction_rows = (
        await session.execute(
            select(
                correction.id,
                receipt_day.label("date"),
                correction.document_number.label("number"),
                func.sum(line.quantity_delta * SupplierReceiptItem.price).label("amount"),
                func.count().filter(SupplierReceiptItem.price.is_(None)).label("missing"),
            )
            .join(line, line.correction_id == correction.id)
            .join(SupplierReceiptItem, SupplierReceiptItem.id == line.receipt_item_id)
            .where(
                correction.provider_id == account.provider_id,
                correction.posted_at.is_not(None),
                receipt_day >= account.start_date,
                receipt_day < end,
            )
            .group_by(correction.id, receipt_day, correction.document_number)
        )
    ).all()
    results.extend(
        {
            "kind": "supplier_correction",
            "id": row.id,
            "date": row.date.isoformat(),
            "number": row.number or str(row.id),
            "amount": str(money(row.amount)),
            "sign": -1,
            "missing_prices": row.missing,
        }
        for row in correction_rows
    )
    correction, line = ShipmentCorrection, ShipmentCorrectionItem
    await collect(
        "shipment_correction",
        -1,
        correction,
        line,
        line.correction_id == correction.id,
        correction.doc_date,
        correction.doc_number,
        (correction.status == ShipmentCorrectionStatus.POSTED)
        & correction.shipment_id.in_(
            select(ShipmentDocument.id).where(ShipmentDocument.customer_id == account.customer_id)
        ),
        line.quantity_after,
        line.price_after,
        line.quantity_after * line.price_after - line.quantity_before * line.price_before,
    )
    for kind, model, partner, partner_id, sign in (
        ("customer_payment", CustomerPayment, CustomerPayment.customer_id, account.customer_id, 1),
        ("supplier_payment", SupplierPayment, SupplierPayment.provider_id, account.provider_id, -1),
    ):
        rows = (
            await session.execute(
                select(
                    model.id,
                    model.payment_date,
                    model.reference,
                    model.amount,
                    model.payment_method,
                    model.notes,
                ).where(
                    partner == partner_id,
                    model.payment_date >= account.start_date,
                    model.payment_date < end,
                    model.payment_method != PaymentMethod.OFFSET,
                )
            )
        ).all()
        results.extend(
            {
                "kind": kind,
                "id": row.id,
                "date": row.payment_date.isoformat(),
                "number": row.reference or str(row.id),
                "payment_method": row.payment_method.value,
                "notes": row.notes,
                "amount": str(money(row.amount)),
                "sign": sign,
                "missing_prices": 0,
            }
            for row in rows
        )
    return sorted(results, key=lambda row: (row["date"], row["kind"], row["id"]))


async def _annotate_documents(session, account, rows):
    """Show actual UNF confirmations and linked evidence, never infer from a similar article."""
    for kind in ("supplier_receipt", "shipment", "customer_return", "supplier_return"):
        selected = {row["id"]: row for row in rows if row["kind"] == kind}
        if not selected:
            continue
        events = (
            await session.scalars(
                select(OneCExchangeEvent)
                .where(
                    OneCExchangeEvent.entity_type == kind,
                    OneCExchangeEvent.entity_id.in_(selected),
                )
                .order_by(OneCExchangeEvent.id)
            )
        ).all()
        for row in selected.values():
            row.update(unf_number=None, unf_posted=None, operational=False, evidence=[])
        for event in events:
            row = selected[event.entity_id]
            row.update(
                unf_number=event.ed_unf_number,
                unf_posted=event.ed_unf_posted,
                operational=bool((event.payload or {}).get("barter_marker")),
            )
        if kind == "supplier_receipt":
            docs = await session.execute(
                select(
                    SupplierReceipt.id,
                    DiadocIncomingDocument.id.label("evidence_id"),
                    DiadocIncomingDocument.signed_at,
                )
                .join(
                    DiadocIncomingDocument,
                    (DiadocIncomingDocument.provider_id == account.provider_id)
                    & or_(
                        DiadocIncomingDocument.supplier_order_message_id
                        == SupplierReceipt.source_message_id,
                        DiadocIncomingDocument.matched_message_id
                        == SupplierReceipt.source_message_id,
                    ),
                )
                .where(
                    SupplierReceipt.id.in_(selected), DiadocIncomingDocument.rejected_at.is_(None)
                )
            )
            for doc in docs:
                selected[doc.id]["evidence"].append(
                    {"id": doc.evidence_id, "signed": bool(doc.signed_at)}
                )
        elif kind == "shipment":
            docs = await session.execute(
                select(
                    DiadocOutgoingDocument.source_id,
                    DiadocOutgoingDocument.id,
                    DiadocOutgoingDocument.status,
                ).where(
                    DiadocOutgoingDocument.source_type == "shipment_document",
                    DiadocOutgoingDocument.source_id.in_(selected),
                )
            )
            for doc in docs:
                selected[doc.source_id]["evidence"].append({"id": doc.id, "status": doc.status})
        for row in selected.values():
            row["evidence"].sort(key=lambda evidence: evidence["id"])

    shipments = {row["id"]: row for row in rows if row["kind"] == "shipment"}
    if shipments:
        item, allocation = ShipmentDocumentItem, ShipmentDocumentItemLotAllocation
        parts = (
            await session.execute(
                select(
                    item.document_id,
                    item.id,
                    item.autopart_id,
                    AutoPart.oem_number,
                    item.quantity,
                    allocation.quantity.label("allocated"),
                    StockLot.id.label("lot_id"),
                    StockLot.source_receipt_id,
                    SupplierReceipt.document_number,
                    SupplierReceipt.is_technical,
                )
                .join(AutoPart, AutoPart.id == item.autopart_id)
                .outerjoin(allocation, allocation.shipment_document_item_id == item.id)
                .outerjoin(StockLot, StockLot.id == allocation.stock_lot_id)
                .outerjoin(SupplierReceipt, SupplierReceipt.id == StockLot.source_receipt_id)
                .where(item.document_id.in_(shipments))
                .order_by(item.id, allocation.id)
            )
        ).all()
        receipt_ids = {part.source_receipt_id for part in parts if part.source_receipt_id}
        signed_receipts = set()
        if receipt_ids:
            signed_receipts = set(
                (
                    await session.scalars(
                        select(SupplierReceipt.id)
                        .join(
                            DiadocIncomingDocument,
                            (DiadocIncomingDocument.provider_id == SupplierReceipt.provider_id)
                            & or_(
                                DiadocIncomingDocument.supplier_order_message_id
                                == SupplierReceipt.source_message_id,
                                DiadocIncomingDocument.matched_message_id
                                == SupplierReceipt.source_message_id,
                            ),
                        )
                        .where(
                            SupplierReceipt.id.in_(receipt_ids),
                            DiadocIncomingDocument.signed_at.is_not(None),
                            DiadocIncomingDocument.rejected_at.is_(None),
                        )
                    )
                ).all()
            )
        for part in parts:
            shipments[part.document_id].setdefault("allocations", []).append(
                {
                    "item_id": part.id,
                    "autopart_id": part.autopart_id,
                    "article": part.oem_number,
                    "quantity": part.quantity,
                    "allocated": part.allocated,
                    "lot_id": part.lot_id,
                    "receipt_id": part.source_receipt_id,
                    "receipt_number": part.document_number,
                    "technical_receipt": part.is_technical,
                    "linked_signed_document": part.source_receipt_id in signed_receipts,
                }
            )


def summarize(account: BarterAccount, month: date, rows: list[dict]) -> dict:
    opening = money(account.opening_balance)
    before = [row for row in rows if row["date"] < month.isoformat()]
    current = [row for row in rows if row["date"] >= month.isoformat()]
    opening += sum((money(row["amount"]) * row["sign"] for row in before), ZERO)
    totals = {
        kind: sum((money(row["amount"]) for row in current if row["kind"] == kind), ZERO)
        for kind in (
            "supplier_receipt",
            "shipment",
            "customer_return",
            "supplier_return",
            "customer_payment",
            "supplier_payment",
            "supplier_correction",
            "shipment_correction",
        )
    }
    purchases = (
        totals["supplier_receipt"] - totals["supplier_return"] - totals["supplier_correction"]
    )
    sales = totals["shipment"] - totals["customer_return"] + totals["shipment_correction"]
    payable = max(opening, ZERO) + purchases - totals["supplier_payment"]
    receivable = max(-opening, ZERO) + sales - totals["customer_payment"]
    offset = max(ZERO, min(payable, receivable))
    return {
        "month": month.isoformat(),
        "account_id": account.id,
        "opening_balance": str(opening),
        "opening_balance_known": account.opening_balance is not None,
        "totals": {key: str(value) for key, value in totals.items()},
        "automatic_offset": str(offset),
        "closing_balance": str(payable - receivable),
        "missing_prices": sum(row["missing_prices"] for row in rows),
        "documents": current,
    }


async def reconciliation(session: AsyncSession, account: BarterAccount, month: date) -> dict:
    rows = await _movements(session, account, month_end(month))
    report = summarize(account, month, rows)
    await _annotate_documents(session, account, report["documents"])
    return report

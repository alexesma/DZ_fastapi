"""Live discrepancies that still require an operator action."""

from typing import Literal

from sqlalchemy import String, cast, exists, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.models.inventory import ShipmentDocument, ShipmentDocumentItem
from dz_fastapi.models.nomenclature import autopart_honest_sign_association
from dz_fastapi.models.one_c import OneCExchangeEvent
from dz_fastapi.models.partner import Provider, SupplierReceipt, SupplierReceiptItem
from dz_fastapi.services.technical_receipts import UNDEFINED_PROVIDER_NAME

IssueKind = Literal["unmatched", "marking", "supplier"]


def _filled_json(column):
    return cast(column, String).not_in(("null", "[]"))


async def list_operator_issues(
    session: AsyncSession, *, kind: IssueKind, limit: int, before_id: int | None
) -> dict:
    shipment = ShipmentDocument
    item = ShipmentDocumentItem
    receipt = SupplierReceipt
    receipt_item = SupplierReceiptItem
    imported = shipment.source_diadoc_document_id.is_not(None)

    if kind == "unmatched":
        key = shipment.id
        query = select(key, shipment.doc_number, shipment.doc_date, shipment.import_review).where(
            imported, _filled_json(shipment.import_review)
        )
    elif kind == "marking":
        key = item.id
        marked = exists(
            select(1).where(autopart_honest_sign_association.c.autopart_id == item.autopart_id)
        )
        marking_error = exists(select(1).where(
            OneCExchangeEvent.entity_type == "shipment",
            OneCExchangeEvent.entity_id == shipment.id,
            OneCExchangeEvent.ed_message_no.is_(None),
            OneCExchangeEvent.ed_excluded_at.is_(None),
            or_(
                OneCExchangeEvent.ed_last_error.ilike("%число КИ%"),
                OneCExchangeEvent.ed_last_error.ilike("%КИ повторяется%"),
                OneCExchangeEvent.ed_last_error.ilike("%некорректный КИ%"),
                OneCExchangeEvent.ed_last_error.ilike("%отличаются от кодов УПД%"),
                OneCExchangeEvent.ed_last_error.ilike("%поэкземпляр%"),
            ),
        ))
        query = (
            select(
                key, shipment.id, shipment.doc_number, shipment.doc_date,
                item.import_article, item.quantity, item.shortage_quantity,
            )
            .join(shipment, shipment.id == item.document_id)
            .where(
                imported, shipment.stock_applied_at.is_not(None),
                or_(_filled_json(item.import_marking_codes), marked),
                or_(item.shortage_quantity > 0, marking_error),
            )
        )
    else:
        key = receipt.id
        query = (
            select(
                key, receipt.document_number, receipt.document_date,
                func.count(receipt_item.id), func.sum(receipt_item.received_quantity),
            )
            .join(Provider, Provider.id == receipt.provider_id)
            .join(receipt_item, receipt_item.receipt_id == receipt.id)
            .where(
                receipt.is_technical.is_(True),
                receipt.replaced_at.is_(None),
                Provider.name == UNDEFINED_PROVIDER_NAME,
                receipt_item.received_quantity > 0,
            )
            .group_by(receipt.id)
        )

    if before_id is not None:
        query = query.where(key < before_id)
    rows = (await session.execute(query.order_by(key.desc()).limit(limit + 1))).all()
    issues = []
    for row in rows[:limit]:
        if kind == "unmatched":
            issue_id, number, document_date, review = row
            issues.append({
                "id": issue_id, "document_id": issue_id, "number": number, "date": document_date,
                "quantity": len(review),
                "reason": "В УПД остались строки без номенклатуры",
                "action": "Откройте реализацию и сопоставьте строки",
            })
        elif kind == "marking":
            issue_id, document_id, number, document_date, article, quantity, shortage = row
            issues.append({
                "id": issue_id, "document_id": document_id, "number": number, "date": document_date,
                "article": article, "quantity": quantity, "shortage": shortage,
                "reason": "Коды УПД не подтверждены складским списанием",
                "action": "Сверьте коды УПД и партии, затем повторите списание",
            })
        else:
            issue_id, number, document_date, positions, quantity = row
            issues.append({
                "id": issue_id, "document_id": issue_id, "number": number, "date": document_date,
                "quantity": int(quantity), "positions": positions,
                "reason": "Нет подтверждённого поставщика",
                "action": "Найдите исходный заказ и настоящее поступление",
            })
    return {
        "items": issues,
        "next_before_id": issues[-1]["id"] if len(rows) > limit else None,
    }

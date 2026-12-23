"""Review the original shipment allocations and their primary purchase documents."""

from collections import defaultdict
from datetime import date
from decimal import Decimal
from io import BytesIO

from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter
from sqlalchemy import exists, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.barter import BarterAccount, BarterItemReview
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.diadoc import DiadocIncomingDocument
from dz_fastapi.models.inventory import (
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentItemLotAllocation,
    ShipmentDocumentStatus,
    StockLot,
)
from dz_fastapi.models.partner import Client, SupplierReceipt, SupplierReceiptItem
from dz_fastapi.services.barter import fingerprint, month_end


def _decimal(value):
    return str(value) if value is not None else None


async def review_data(
    session: AsyncSession,
    account: BarterAccount,
    month: date,
    *,
    shipment_item_id: int | None = None,
) -> dict:
    """Use recorded lot allocations, including their original receipt and nomenclature IDs."""
    doc, item = ShipmentDocument, ShipmentDocumentItem
    allocation, lot = ShipmentDocumentItemLotAllocation, StockLot
    receipt, receipt_item = SupplierReceipt, SupplierReceiptItem
    provider_scope = exists(
        select(allocation.id)
        .outerjoin(lot, lot.id == allocation.stock_lot_id)
        .outerjoin(receipt, receipt.id == lot.source_receipt_id)
        .where(
            allocation.shipment_document_item_id == item.id,
            func.coalesce(receipt.provider_id, allocation.provider_id) == account.provider_id,
        )
    )
    day = func.date(func.timezone("Europe/Moscow", doc.doc_date))
    sales_scope = [
        or_(doc.customer_id == account.customer_id, provider_scope),
        doc.status == ShipmentDocumentStatus.POSTED,
        day >= max(account.start_date, month),
        day < month_end(month),
    ]
    review_scope = [BarterItemReview.account_id == account.id, BarterItemReview.month == month]
    if shipment_item_id is not None:
        sales_scope.append(item.id == shipment_item_id)
        review_scope.append(BarterItemReview.shipment_item_id == shipment_item_id)
    sales = (
        await session.execute(
            select(
                item.id,
                doc.id.label("shipment_id"),
                doc.doc_number,
                doc.customer_id,
                Client.name.label("customer_name"),
                day.label("date"),
                item.autopart_id,
                AutoPart.oem_number,
                AutoPart.name,
                Brand.name.label("brand"),
                item.quantity,
                item.price,
            )
            .join(doc, doc.id == item.document_id)
            .join(AutoPart, AutoPart.id == item.autopart_id)
            .join(Brand, Brand.id == AutoPart.brand_id)
            .outerjoin(Client, Client.id == doc.customer_id)
            .where(*sales_scope)
            .order_by(day, doc.id, item.id)
        )
    ).all()
    reviews = {
        review.shipment_item_id: review
        for review in (await session.scalars(select(BarterItemReview).where(*review_scope))).all()
    }
    if not sales:
        return {"sales": [], "candidates": {}, "stale_reviews": len(reviews)}
    sales_by_id = {row.id: row for row in sales}
    source_rows = (
        await session.execute(
            select(
                allocation.id,
                allocation.shipment_document_item_id,
                allocation.quantity,
                allocation.provider_id.label("allocation_provider_id"),
                allocation.unit_cost_price,
                allocation.total_cost_price,
                lot.id.label("lot_id"),
                lot.autopart_id.label("lot_part_id"),
                receipt.id.label("receipt_id"),
                receipt.document_number,
                receipt.document_date,
                receipt.posted_at,
                receipt.is_technical,
                receipt.replaced_at,
                receipt.provider_id,
                Client.name.label("provider_name"),
                receipt_item.id.label("receipt_item_id"),
                receipt_item.receipt_id.label("line_receipt_id"),
                receipt_item.autopart_id.label("receipt_part_id"),
                receipt_item.received_quantity,
                receipt_item.price.label("purchase_price"),
                receipt_item.total_price_with_vat,
            )
            .outerjoin(lot, lot.id == allocation.stock_lot_id)
            .outerjoin(receipt, receipt.id == lot.source_receipt_id)
            .outerjoin(receipt_item, receipt_item.id == lot.source_receipt_item_id)
            .outerjoin(Client, Client.id == receipt.provider_id)
            .where(allocation.shipment_document_item_id.in_(sales_by_id))
            .order_by(allocation.shipment_document_item_id, allocation.id)
        )
    ).all()
    receipt_ids = {row.receipt_id for row in source_rows if row.receipt_id}
    signed = defaultdict(list)
    if receipt_ids:
        evidence = (
            await session.execute(
                select(
                    receipt.id.label("receipt_id"), DiadocIncomingDocument.id.label("evidence_id")
                )
                .join(
                    DiadocIncomingDocument,
                    (DiadocIncomingDocument.provider_id == receipt.provider_id)
                    & or_(
                        DiadocIncomingDocument.supplier_order_message_id
                        == receipt.source_message_id,
                        DiadocIncomingDocument.matched_message_id == receipt.source_message_id,
                    ),
                )
                .where(
                    receipt.id.in_(receipt_ids),
                    DiadocIncomingDocument.environment == "prod",
                    DiadocIncomingDocument.document_number == receipt.document_number,
                    DiadocIncomingDocument.document_date == receipt.document_date,
                    DiadocIncomingDocument.signed_at.is_not(None),
                    DiadocIncomingDocument.rejected_at.is_(None),
                    DiadocIncomingDocument.status.notin_(["revoked", "rejected"]),
                    DiadocIncomingDocument.revocation_status.is_distinct_from("RevocationAccepted"),
                )
                .order_by(receipt.id, DiadocIncomingDocument.id)
            )
        ).all()
        for row in evidence:
            signed[row.receipt_id].append(row.evidence_id)
    candidates = defaultdict(list)
    for row in source_rows:
        sale = sales_by_id[row.shipment_document_item_id]
        if (
            sale.customer_id != account.customer_id
            and (row.provider_id or row.allocation_provider_id) != account.provider_id
        ):
            continue
        unit = row.purchase_price
        if row.total_price_with_vat is not None and row.received_quantity:
            unit = (row.total_price_with_vat / row.received_quantity).quantize(Decimal("0.01"))
        eligible = bool(
            row.receipt_id
            and row.receipt_item_id
            and row.posted_at
            and not row.is_technical
            and not row.replaced_at
            and row.lot_part_id == sale.autopart_id == row.receipt_part_id
            and row.line_receipt_id == row.receipt_id
            and row.received_quantity
            and 0 < row.quantity <= row.received_quantity
            and row.document_number
            and row.document_date
            and unit is not None
            and unit >= 0
            and sale.price is not None
        )
        discount = None
        if sale.price and sale.price > 0 and unit is not None:
            discount = (Decimal(100) * (sale.price - unit) / sale.price).quantize(Decimal("0.01"))
        data = {
            "id": row.id,
            "shipment_item_id": sale.id,
            "autopart_id": sale.autopart_id,
            "article": sale.oem_number,
            "brand": sale.brand,
            "name": sale.name,
            "sale_quantity": sale.quantity,
            "sale_document_id": sale.shipment_id,
            "sale_document_date": sale.date.isoformat(),
            "sale_price": _decimal(sale.price),
            "quantity": row.quantity,
            "lot_id": row.lot_id,
            "receipt_id": row.receipt_id,
            "receipt_item_id": row.receipt_item_id,
            "receipt_number": row.document_number,
            "receipt_date": row.document_date.isoformat() if row.document_date else None,
            "provider_id": row.provider_id or row.allocation_provider_id,
            "provider_name": row.provider_name,
            "purchase_price": _decimal(unit),
            "discount_percent": _decimal(discount),
            "unit_cost": _decimal(row.unit_cost_price),
            "total_cost": _decimal(row.total_cost_price),
            "signed_document_ids": signed[row.receipt_id],
            "eligible": eligible,
            "requires_paper_review": not bool(signed[row.receipt_id]),
        }
        data["fingerprint"] = fingerprint(data)
        candidates[sale.id].append(data)
    result = []
    known = set()
    for sale in sales:
        known.add(sale.id)
        stored = reviews.get(sale.id)
        selected = {row["id"]: row["fingerprint"] for row in stored.selections} if stored else {}
        current = [
            row
            for row in candidates[sale.id]
            if row["eligible"] and selected.get(row["id"]) == row["fingerprint"]
        ]
        checked_qty = sum(row["quantity"] for row in current)
        to_avtek = sale.customer_id == account.customer_id
        from_avtek = any(row["provider_id"] == account.provider_id for row in candidates[sale.id])
        review_qty = (
            sale.quantity if to_avtek else sum(row["quantity"] for row in candidates[sale.id])
        )
        stale = (
            len(current) != len(selected) or checked_qty > review_qty or review_qty > sale.quantity
        )
        result.append(
            {
                "id": sale.id,
                "shipment_id": sale.shipment_id,
                "document_number": sale.doc_number,
                "date": sale.date.isoformat(),
                "autopart_id": sale.autopart_id,
                "article": sale.oem_number,
                "brand": sale.brand,
                "name": sale.name,
                "quantity": sale.quantity,
                "review_quantity": review_qty,
                "to_avtek": to_avtek,
                "from_avtek": from_avtek,
                "customer_name": sale.customer_name,
                "price": _decimal(sale.price),
                "checked_quantity": checked_qty if not stale else 0,
                "selected_ids": [row["id"] for row in current] if not stale else [],
                "review_note": stored.review_note if stored else None,
                "reviewed_by": stored.reviewed_by if stored else None,
                "reviewed_at": stored.reviewed_at.isoformat() if stored else None,
                "stale": stale,
            }
        )
    return {
        "sales": result,
        "candidates": dict(candidates),
        "stale_reviews": len(set(reviews) - known) + sum(row["stale"] for row in result),
    }


def export_review(account: BarterAccount, month: date, data: dict) -> BytesIO:
    """Export only verified links to existing documents, with incomplete rows flagged separately."""
    book = Workbook()
    summary = book.active
    summary.title = "Сверка реализаций"
    sources = book.create_sheet("Проверенные партии")
    summary.append(
        [
            "Фирма",
            account.name,
            "Период",
            month.isoformat(),
            "Устаревшие сопоставления",
            data["stale_reviews"],
        ]
    )
    summary.append(
        ["Отчёт о проверке фактических продаж и приходов", "Уточнить непроверенные строки"]
    )
    summary.append(
        [
            "Реализация ID",
            "Номер",
            "Дата",
            "Номенклатура ID",
            "Бренд",
            "Артикул",
            "Наименование",
            "Продано",
            "В сверке",
            "Покупатель",
            "Цена продажи",
            "Сумма в сверке",
            "Проверено",
            "Осталось проверить",
            "Статус",
        ]
    )
    sources.append(
        [
            "Реализация ID",
            "Строка реализации ID",
            "Номер",
            "Дата",
            "Номенклатура ID",
            "Бренд",
            "Артикул",
            "Наименование",
            "Количество",
            "Цена продажи",
            "Партия ID",
            "Приход ID",
            "Строка прихода ID",
            "Номер прихода",
            "Дата прихода",
            "Поставщик",
            "Цена закупки",
            "Сумма закупки",
            "Сумма продажи",
            "Разница",
            "Снижение цены %",
            "Проверенный ЭДО ID",
            "Комментарий проверки",
            "Проверено пользователем ID",
            "Дата проверки",
        ]
    )
    for sale in data["sales"]:
        summary.append(
            [
                sale["shipment_id"],
                sale["document_number"],
                sale["date"],
                sale["autopart_id"],
                sale["brand"],
                sale["article"],
                sale["name"],
                sale["quantity"],
                sale["review_quantity"],
                sale["customer_name"],
                Decimal(sale["price"]) if sale["price"] is not None else None,
                (
                    Decimal(sale["price"]) * sale["review_quantity"]
                    if sale["price"] is not None
                    else None
                ),
                sale["checked_quantity"],
                sale["review_quantity"] - sale["checked_quantity"],
                (
                    "Требует повторной проверки"
                    if sale["stale"]
                    else (
                        "Проверено"
                        if sale["checked_quantity"] == sale["review_quantity"]
                        else "Не завершено"
                    )
                ),
            ]
        )
        for row in data["candidates"].get(sale["id"], []):
            if row["id"] not in sale["selected_ids"]:
                continue
            sources.append(
                [
                    sale["shipment_id"],
                    sale["id"],
                    sale["document_number"],
                    sale["date"],
                    sale["autopart_id"],
                    sale["brand"],
                    sale["article"],
                    sale["name"],
                    row["quantity"],
                    Decimal(sale["price"]),
                    row["lot_id"],
                    row["receipt_id"],
                    row["receipt_item_id"],
                    row["receipt_number"],
                    row["receipt_date"],
                    row["provider_name"],
                    Decimal(row["purchase_price"]),
                    Decimal(row["purchase_price"]) * row["quantity"],
                    Decimal(sale["price"]) * row["quantity"],
                    (Decimal(sale["price"]) - Decimal(row["purchase_price"])) * row["quantity"],
                    (
                        Decimal(row["discount_percent"])
                        if row["discount_percent"] is not None
                        else None
                    ),
                    ", ".join(map(str, row["signed_document_ids"])),
                    sale["review_note"],
                    sale["reviewed_by"],
                    sale["reviewed_at"],
                ]
            )
    for sheet in book:
        for row in sheet.iter_rows():
            for cell in row:
                if isinstance(cell.value, str):
                    cell.data_type = "s"
        header = 3 if sheet is summary else 1
        sheet.freeze_panes = f"A{header + 1}"
        sheet.auto_filter.ref = f"A{header}:{get_column_letter(sheet.max_column)}{sheet.max_row}"
        for cell in sheet[header]:
            cell.fill = PatternFill("solid", fgColor="25465D")
            cell.font = Font(color="FFFFFF", bold=True)
            cell.alignment = Alignment(wrap_text=True, vertical="center")
        sheet.row_dimensions[header].height = 30
        for column in sheet.columns:
            index = column[0].column
            width = max(
                (len(str(cell.value)) for cell in column if cell.value is not None), default=12
            )
            sheet.column_dimensions[get_column_letter(index)].width = min(45, max(12, width + 2))
    stream = BytesIO()
    book.save(stream)
    stream.seek(0)
    return stream

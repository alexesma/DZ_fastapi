"""Расходы на доставку: увеличивают себестоимость партий и уходят в 1С."""

from datetime import timedelta
from decimal import ROUND_HALF_UP, Decimal
from uuid import uuid4

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.inventory import StockLot
from dz_fastapi.models.one_c import OneCExchangeEvent, SupplierReceiptExpense
from dz_fastapi.models.partner import SupplierReceipt
from dz_fastapi.services.one_c_enterprise_data_export import event_document_ref

_JOB_LIMIT = 3
_RETRY_AFTER = timedelta(minutes=10)


def serialize_expense(row: SupplierReceiptExpense) -> dict:
    return {
        "id": row.id, "amount": float(row.amount), "carrier_inn": row.carrier_inn,
        "vat_included": row.vat_included, "status": row.status, "number": row.number,
        "error": row.error,
    }


async def receipt_expenses(session: AsyncSession, receipt_id: int) -> list[dict]:
    rows = (await session.scalars(
        select(SupplierReceiptExpense)
        .where(SupplierReceiptExpense.receipt_id == receipt_id)
        .order_by(SupplierReceiptExpense.id)
    )).all()
    return [serialize_expense(row) for row in rows]


async def add_expense(
    session: AsyncSession, receipt_id: int, *, amount: Decimal, carrier_inn: str,
    vat_included: bool,
) -> SupplierReceiptExpense:
    receipt = await session.scalar(
        select(SupplierReceipt).options(selectinload(SupplierReceipt.items))
        .where(SupplierReceipt.id == receipt_id).with_for_update(of=SupplierReceipt)
    )
    if receipt is None:
        raise LookupError("Поступление не найдено")
    if receipt.posted_at is None:
        raise ValueError("Сначала проведите поступление")
    same = await session.scalar(select(SupplierReceiptExpense.id).where(
        SupplierReceiptExpense.receipt_id == receipt_id,
        SupplierReceiptExpense.amount == amount,
        SupplierReceiptExpense.carrier_inn == carrier_inn,
    ))
    if same is not None:
        raise ValueError("Такой расход по этому поступлению уже добавлен")

    values = {
        item.id: Decimal(str(item.price or 0)) * int(item.received_quantity or 0)
        for item in receipt.items
    }
    total = sum(values.values(), Decimal("0"))
    if total <= 0:
        raise ValueError("В поступлении нет строк с ценой: расход не на что разнести")
    lots = (await session.scalars(
        select(StockLot).where(StockLot.source_receipt_item_id.in_(values))
        .with_for_update(of=StockLot)
    )).all()
    quantities: dict[int, int] = {}
    for lot in lots:
        quantities[lot.source_receipt_item_id] = (
            quantities.get(lot.source_receipt_item_id, 0) + int(lot.initial_quantity or 0)
        )
    for lot in lots:
        quantity = quantities[lot.source_receipt_item_id]
        if quantity <= 0:
            continue
        per_unit = amount * values[lot.source_receipt_item_id] / total / quantity
        lot.cost_price = (Decimal(str(lot.cost_price or 0)) + per_unit).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )

    row = SupplierReceiptExpense(
        receipt_id=receipt_id, amount=amount, carrier_inn=carrier_inn,
        vat_included=vat_included, status="pending", ref=str(uuid4()),
    )
    session.add(row)
    await session.flush()
    return row


async def expense_jobs(session: AsyncSession) -> list[dict]:
    rows = (await session.scalars(
        select(SupplierReceiptExpense).where(or_(
            SupplierReceiptExpense.status == "pending",
            (SupplierReceiptExpense.status == "error")
            & (SupplierReceiptExpense.requested_at < now_moscow() - _RETRY_AFTER),
        )).order_by(SupplierReceiptExpense.requested_at).limit(_JOB_LIMIT)
    )).all()
    jobs = []
    for row in rows:
        event = await session.scalar(select(OneCExchangeEvent).where(
            OneCExchangeEvent.entity_type == "supplier_receipt",
            OneCExchangeEvent.entity_id == row.receipt_id,
            OneCExchangeEvent.event_type == "posted",
        ).order_by(OneCExchangeEvent.id.desc()).limit(1))
        if event is None:
            row.status, row.error = "error", "Поступление не передавалось в 1С"
            row.requested_at = now_moscow()
            continue
        jobs.append({
            "id": row.id, "ref": row.ref, "amount": float(row.amount),
            "carrier_inn": row.carrier_inn, "vat_included": row.vat_included,
            "basis_ref": event.ed_unf_ref or event_document_ref(
                "supplier_receipt", (event.payload or {}).get("document_id"), event.payload
            ),
            "comment": f"DragonZap: расходы к поступлению {row.receipt_id}",
        })
    await session.flush()
    return jobs


async def apply_expense_result(session: AsyncSession, result: dict) -> None:
    row = await session.get(SupplierReceiptExpense, result["id"])
    if row is None or row.status == "done":
        return
    error = result.get("error")
    row.number = result.get("number") or row.number
    row.status = "error" if error or not row.number else "done"
    row.error = (error or "1С не вернула номер")[:500] if row.status == "error" else None
    row.requested_at = now_moscow()
    await session.flush()

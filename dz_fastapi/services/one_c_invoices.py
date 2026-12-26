"""Счета на оплату: менеджер просит из заказа, агент создаёт документ в УНФ.

Строки и цены агент берёт из того же заказа покупателя в УНФ, поэтому счёт
всегда совпадает с заказом.
"""

from datetime import timedelta
from decimal import Decimal
from uuid import NAMESPACE_URL, uuid5

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.one_c import OneCExchangeEvent, OneCInvoice

_JOB_LIMIT = 3
PAYMENT_REFRESH = timedelta(minutes=30)
_PAYMENT_LIMIT = 500


async def _order_event(session: AsyncSession, order_id: int) -> OneCExchangeEvent | None:
    """Заказ в УНФ: последнее его состояние, о котором УНФ уже ответила."""
    return await session.scalar(select(OneCExchangeEvent).where(
        OneCExchangeEvent.entity_type == "customer_order",
        OneCExchangeEvent.entity_id == order_id,
        OneCExchangeEvent.ed_unf_ref.is_not(None),
    ).order_by(OneCExchangeEvent.id.desc()).limit(1))


async def invoice_for(session: AsyncSession, order_id: int) -> OneCInvoice | None:
    return await session.scalar(
        select(OneCInvoice).where(OneCInvoice.customer_order_id == order_id)
    )


def serialize(invoice: OneCInvoice | None) -> dict:
    if invoice is None:
        return {"status": None}
    return {
        "status": invoice.status, "number": invoice.number, "date": invoice.date,
        "amount": None if invoice.amount is None else float(invoice.amount),
        "error": invoice.error,
        "paid": None if invoice.paid is None else float(invoice.paid),
        "paid_checked_at": (
            invoice.paid_checked_at.isoformat() if invoice.paid_checked_at else None
        ),
    }


async def request_invoice(session: AsyncSession, order_id: int) -> OneCInvoice:
    """Новый счёт или обновление уже выставленного по тому же заказу."""
    if await _order_event(session, order_id) is None:
        raise ValueError("Заказ ещё не передан в 1С: повторите через минуту")
    invoice = await invoice_for(session, order_id)
    if invoice is None:
        invoice = OneCInvoice(
            customer_order_id=order_id,
            ref=str(uuid5(NAMESPACE_URL, f"dragonzap:invoice:{order_id}")),
        )
        session.add(invoice)
    invoice.status = "pending"
    invoice.error = None
    invoice.requested_at = now_moscow()
    await session.flush()
    return invoice


async def invoice_jobs(session: AsyncSession) -> list[dict]:
    pending = (await session.scalars(
        select(OneCInvoice).where(OneCInvoice.status == "pending")
        .order_by(OneCInvoice.requested_at).limit(_JOB_LIMIT)
    )).all()
    jobs = []
    for invoice in pending:
        event = await _order_event(session, invoice.customer_order_id)
        if event is None:
            continue
        jobs.append({
            "order_id": invoice.customer_order_id, "ref": invoice.ref,
            "order_ref": event.ed_unf_ref,
            "comment": f"Заказ DragonZap № {invoice.customer_order_id}",
        })
    return jobs


async def apply_invoice_result(session: AsyncSession, result: dict) -> None:
    invoice = await invoice_for(session, result["order_id"])
    if invoice is None or invoice.status != "pending":
        return
    invoice.number = result.get("number") or invoice.number
    invoice.date = result.get("date") or invoice.date
    invoice.amount = result.get("amount") or invoice.amount
    error = result.get("error")
    invoice.status = "error" if error or not invoice.number else "done"
    invoice.error = (error or "1С не вернула номер счёта")[:500] \
        if invoice.status == "error" else None
    await session.flush()


async def payment_jobs(session: AsyncSession) -> list[dict]:
    """Выставленные и ещё не оплаченные счета, которые пора проверить."""
    stale = now_moscow() - PAYMENT_REFRESH
    invoices = (await session.scalars(
        select(OneCInvoice).where(
            OneCInvoice.number.is_not(None),
            or_(OneCInvoice.paid.is_(None), OneCInvoice.paid < OneCInvoice.amount),
            or_(OneCInvoice.paid_checked_at.is_(None), OneCInvoice.paid_checked_at < stale),
        ).order_by(OneCInvoice.paid_checked_at.asc().nulls_first()).limit(_PAYMENT_LIMIT)
    )).all()
    jobs = []
    for invoice in invoices:
        event = await _order_event(session, invoice.customer_order_id)
        # money may be entered against the invoice or against its order
        refs = [invoice.ref] + ([event.ed_unf_ref] if event else [])
        jobs.append({"order_id": invoice.customer_order_id, "refs": refs})
    return jobs


async def apply_payments(session: AsyncSession, rows: list[dict]) -> None:
    for row in rows:
        invoice = await invoice_for(session, row["order_id"])
        if invoice is None:
            continue
        invoice.paid = Decimal(str(row["paid"]))
        invoice.paid_checked_at = now_moscow()
    await session.flush()

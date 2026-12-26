"""Счета на оплату: менеджер просит из заказа, агент создаёт документ в УНФ.

Строки и цены агент берёт из того же заказа покупателя в УНФ, поэтому счёт
всегда совпадает с заказом.
"""

from uuid import NAMESPACE_URL, uuid5

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.one_c import OneCExchangeEvent, OneCInvoice

_JOB_LIMIT = 3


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

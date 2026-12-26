"""Что стало с документом в 1С: для списков поступлений и реализаций."""

from __future__ import annotations

from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.models.one_c import OneCExchangeEvent
from dz_fastapi.services.one_c_outbox import ENTITY_RECEIPT, ENTITY_SHIPMENT, ENTITY_STOCK_DOCUMENT
from dz_fastapi.services.one_c_technical_receipts import TECHNICAL_ID_BASE
from dz_fastapi.services.one_c_vat_invoices import vat_invoice_states


def _state(event: OneCExchangeEvent) -> dict:
    if event.ed_excluded_at is not None:
        state = "excluded"
    elif event.ed_last_error:
        state = "error"
    elif event.ed_message_no is None and not (event.payload or {}).get("unf_origin"):
        state = "queued"
    elif event.event_type == "cancelled":
        state = "cancelled"
    elif event.ed_unf_posted:
        state = "posted"
    elif event.ed_unf_number:
        state = "not_posted"
    else:
        state = "sent"
    return {
        "state": state,
        "number": event.ed_unf_number,
        "error": event.ed_last_error or event.ed_exclusion_reason,
    }


async def receipt_one_c_states(session: AsyncSession, receipts: list) -> dict[int, dict]:
    """Состояние последнего события каждого поступления.

    Технический приход уходит оприходованием под смещённым номером; после
    превращения в настоящий показывается уже событие поступления.
    """
    technical = {receipt.id: bool(receipt.is_technical) for receipt in receipts}
    if not technical:
        return {}
    keys = [
        (ENTITY_STOCK_DOCUMENT, [TECHNICAL_ID_BASE + i for i, flag in technical.items() if flag]),
        (ENTITY_RECEIPT, [i for i, flag in technical.items() if not flag]),
    ]
    latest = (
        select(func.max(OneCExchangeEvent.id))
        .where(or_(*(
            and_(OneCExchangeEvent.entity_type == kind, OneCExchangeEvent.entity_id.in_(ids))
            for kind, ids in keys
        )))
        .group_by(OneCExchangeEvent.entity_type, OneCExchangeEvent.entity_id)
    )
    events = await session.scalars(
        select(OneCExchangeEvent).where(OneCExchangeEvent.id.in_(latest))
    )
    states = {
        (event.entity_id - TECHNICAL_ID_BASE if event.entity_type == ENTITY_STOCK_DOCUMENT
         else event.entity_id): _state(event)
        for event in events.all()
    }
    return await _with_vat_invoices(session, ENTITY_RECEIPT, states)


async def shipment_one_c_states(session: AsyncSession, ids: list[int]) -> dict[int, dict]:
    """Состояние последнего события каждой реализации."""
    if not ids:
        return {}
    latest = (
        select(func.max(OneCExchangeEvent.id))
        .where(
            OneCExchangeEvent.entity_type == ENTITY_SHIPMENT,
            OneCExchangeEvent.entity_id.in_(ids),
        )
        .group_by(OneCExchangeEvent.entity_id)
    )
    events = await session.scalars(
        select(OneCExchangeEvent).where(OneCExchangeEvent.id.in_(latest))
    )
    states = {event.entity_id: _state(event) for event in events.all()}
    return await _with_vat_invoices(session, ENTITY_SHIPMENT, states)


async def _with_vat_invoices(session: AsyncSession, kind: str, states: dict) -> dict:
    for source_id, invoice in (await vat_invoice_states(session, kind, states)).items():
        states[source_id]["vat_invoice"] = invoice
    return states

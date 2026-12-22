"""Read-only UNF observations from a Windows agent inside the Rarus VPN."""

import hmac
import os
from datetime import datetime
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Query
from pydantic import BaseModel, Field, StrictBool
from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.db import get_session
from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.one_c import OneCExchangeEvent
from dz_fastapi.services.one_c_document_map import current_unf_answer
from dz_fastapi.services.one_c_enterprise_data_apply import _apply_source_result, _parse_date
from dz_fastapi.services.one_c_enterprise_data_export import event_document_ref
from dz_fastapi.services.one_c_enterprise_dispatch import lock_enterprise_dispatch
from dz_fastapi.services.relay_health import ODATA_BRIDGE_WORKER, record_relay_heartbeat

router = APIRouter(prefix="/odata-bridge", tags=["1c"])

# UNF represents returns as incoming/outgoing invoices with a return operation.
# The agent locates them solely by GUID, never by potentially colliding numbers.
_DOCUMENT_TYPES = {
    "shipment": "Document_РасходнаяНакладная",
    "supplier_receipt": "Document_ПриходнаяНакладная",
    "customer_return": "Document_ПриходнаяНакладная",
    "supplier_return": "Document_РасходнаяНакладная",
    "customer_order": "Document_ЗаказПокупателя",
    "supplier_order": "Document_ЗаказПоставщику",
}


def require_bridge_token(x_one_c_bridge_token: str = Header(default="")) -> None:
    token = os.getenv("ONE_C_ODATA_BRIDGE_TOKEN", "").strip()
    if len(token) < 32 or not hmac.compare_digest(
        token.encode("utf-8"), x_one_c_bridge_token.encode("utf-8")
    ):
        raise HTTPException(401, "Invalid OData bridge token")


def _latest_events():
    return (
        select(func.max(OneCExchangeEvent.id))
        .where(
            OneCExchangeEvent.entity_type.in_((*_DOCUMENT_TYPES, "stock_document")),
            OneCExchangeEvent.event_type.in_(("posted", "cancelled")),
        )
        .group_by(OneCExchangeEvent.entity_type, OneCExchangeEvent.entity_id)
    )


def _candidate(event: OneCExchangeEvent) -> dict | None:
    payload = event.payload or {}
    collection = _DOCUMENT_TYPES.get(event.entity_type)
    if event.entity_type == "stock_document":
        collection = {
            "manual_receipt": "Document_ОприходованиеЗапасов",
            "manual_writeoff": "Document_СписаниеЗапасов",
        }.get(payload.get("document_type"))
    if not collection or payload.get("document_id") is None:
        return None
    refs = [event_document_ref(event.entity_type, payload["document_id"], payload)]
    if event.ed_unf_ref and event.ed_unf_ref not in refs:
        try:
            refs.append(str(UUID(event.ed_unf_ref)))
        except ValueError:
            pass
    return {
        "event_id": event.id,
        "message_no": event.ed_message_no,
        "sent_at": event.ed_sent_at,
        "previous_received_at": event.ed_unf_received_at,
        "collection": collection,
        "refs": refs,
    }


@router.get("/pending", dependencies=[Depends(require_bridge_token)])
async def pending_observations(
    after_id: int = Query(0, ge=0),
    limit: int = Query(200, ge=1, le=500),
    session: AsyncSession = Depends(get_session),
):
    event = OneCExchangeEvent
    rows = (await session.scalars(
        select(event).where(
            event.id.in_(_latest_events()),
            event.id > after_id,
            event.ed_message_no.is_not(None),
            event.ed_sent_at.is_not(None),
            event.ed_transport_confirmed_at.is_not(None),
            event.ed_excluded_at.is_(None),
            or_(
                ~current_unf_answer(),
                event.ed_unf_posted.is_(None),
                (event.event_type == "posted") & event.ed_unf_posted.is_(False),
                (event.event_type == "cancelled") & event.ed_unf_posted.is_(True),
            ),
        ).order_by(event.id).limit(limit)
    )).all()
    return {
        "items": [item for row in rows if (item := _candidate(row)) is not None],
        "next_after_id": rows[-1].id if len(rows) == limit else 0,
    }


class Observation(BaseModel):
    event_id: int = Field(gt=0)
    message_no: int
    sent_at: datetime
    previous_received_at: datetime | None = None
    ref: UUID
    number: str = Field(max_length=50)
    date: datetime
    posted: StrictBool
    deleted: StrictBool


class Observations(BaseModel):
    items: list[Observation] = Field(max_length=500)


@router.post("/observations", dependencies=[Depends(require_bridge_token)])
async def apply_observations(body: Observations, session: AsyncSession = Depends(get_session)):
    await lock_enterprise_dispatch(session)
    applied = 0
    for observation in body.items:
        event = await session.get(OneCExchangeEvent, observation.event_id, with_for_update=True)
        if (
            event is None
            or event.ed_message_no != observation.message_no
            or event.ed_sent_at != observation.sent_at
            or event.ed_unf_received_at != observation.previous_received_at
            or event.ed_transport_confirmed_at is None
            or event.ed_excluded_at is not None
            or event.event_type not in {"posted", "cancelled"}
        ):
            continue
        latest = await session.scalar(select(func.max(OneCExchangeEvent.id)).where(
            OneCExchangeEvent.entity_type == event.entity_type,
            OneCExchangeEvent.entity_id == event.entity_id,
            OneCExchangeEvent.event_type.in_(("posted", "cancelled")),
        ))
        candidate = _candidate(event)
        if latest != event.id or not candidate or str(observation.ref) not in candidate["refs"]:
            continue
        document = {
            "ref": str(observation.ref),
            "number": observation.number,
            "date": observation.date.isoformat(),
            "posted": observation.posted,
            "deleted": observation.deleted,
        }
        event.ed_unf_ref = document["ref"]
        event.ed_unf_number = document["number"]
        event.ed_unf_date = _parse_date(document["date"])
        event.ed_unf_posted = observation.posted and not observation.deleted
        received_at = now_moscow()
        event.ed_unf_received_at = received_at
        await _apply_source_result(session, event, document, received_at)
        applied += 1
    await record_relay_heartbeat(session, worker=ODATA_BRIDGE_WORKER)
    await session.commit()
    return {"applied": applied, "skipped": len(body.items) - applied}

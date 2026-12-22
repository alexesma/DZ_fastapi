"""Opt-in native UNF numbering for newly posted warehouse documents."""

import os

from sqlalchemy import select

from dz_fastapi.models.one_c import OneCExchangeEvent

WAITING_NUMBER = "Ожидается номер проведённого документа из 1С"


def unf_numbering_enabled() -> bool:
    return os.getenv("ONE_C_ED_UNF_NUMBERING", "").lower() in {"1", "true", "yes"}


async def unf_number_blocker(session, entity_type: str, entity_id: int) -> str | None:
    event = await session.scalar(
        select(OneCExchangeEvent)
        .where(OneCExchangeEvent.entity_type == entity_type,
               OneCExchangeEvent.entity_id == entity_id)
        .order_by(OneCExchangeEvent.id.desc()).limit(1)
    )
    if event is None or not (event.payload or {}).get("unf_numbering"):
        return None
    if (event.ed_unf_posted is not True or not event.ed_unf_number
            or event.ed_last_error or event.event_type != "posted"):
        return WAITING_NUMBER
    return None


async def require_unf_number(session, entity_type: str, entity_id: int) -> None:
    blocker = await unf_number_blocker(session, entity_type, entity_id)
    if blocker:
        raise ValueError(blocker)

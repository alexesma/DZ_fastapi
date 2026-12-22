"""Durable identity and exchange ownership of documents originating in UNF."""

from hashlib import sha256
from json import dumps

from sqlalchemy import or_, select

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.one_c import OneCExchangeEvent, OneCExchangeEventStatus


def source_fingerprint(document: dict) -> str:
    """Track business changes rather than OData navigation metadata."""
    raw = document["data"]
    keys = (
        "Контрагент_Key", "Организация_Key", "Договор_Key", "СтруктурнаяЕдиница_Key",
        "СтруктурнаяЕдиницаПродажи_Key", "СтруктурнаяЕдиницаРезерв_Key",
        "ДокументОснование", "ДокументОснование_Key", "ДокументПоступления_Key",
        "Заказ", "ЗаказПокупателя_Key", "СуммаВключаетНДС",
        "СуммаДокумента", "НомерВходящегоДокумента", "ДатаВходящегоДокумента",
        "Запасы", "Товары", "ОтмененныеЗапасы",
    )
    source = {key: document.get(key)
              for key in ("number", "date", "posted", "deleted", "operation")}
    source.update({key: raw.get(key) for key in keys})
    return sha256(dumps(source, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


async def linked_event(session, ref, entity_type):
    """Match both the reference returned from UNF and the reference sent earlier."""
    from dz_fastapi.services.one_c_enterprise_data_export import event_document_ref

    candidates = (await session.scalars(select(OneCExchangeEvent).where(
        OneCExchangeEvent.entity_type == entity_type,
        or_(OneCExchangeEvent.ed_unf_ref == ref,
            OneCExchangeEvent.ed_odata_expected["ref"].as_string() == ref),
    ).order_by(OneCExchangeEvent.id.desc()))).all()
    # Historical messages before storing the exact XML reference may still
    # have a deterministic DragonZap GUID. Check these only on first import.
    if not candidates:
        historical = (await session.execute(select(
            OneCExchangeEvent.id, OneCExchangeEvent.entity_id, OneCExchangeEvent.payload,
        ).where(
            OneCExchangeEvent.entity_type == entity_type,
            OneCExchangeEvent.ed_message_no.is_not(None),
            OneCExchangeEvent.ed_unf_ref.is_(None),
            OneCExchangeEvent.ed_odata_expected["ref"].as_string().is_(None),
        ).order_by(OneCExchangeEvent.id.desc()))).all()
        ids = [row.id for row in historical
               if event_document_ref(entity_type, row.entity_id, row.payload) == ref]
        if ids:
            candidates = (await session.scalars(select(OneCExchangeEvent).where(
                OneCExchangeEvent.id.in_(ids)
            ).order_by(OneCExchangeEvent.id.desc()))).all()
    if len({event.entity_id for event in candidates}) > 1:
        raise ValueError("GUID УНФ соответствует нескольким документам DragonZap")
    return candidates[0] if candidates else None


async def register_inbound(session, kind, document, entity_type, entity_id, expected):
    """Record the accounting source before any warehouse action or retry."""
    from dz_fastapi.services.one_c_enterprise_data_apply import _parse_date

    ref = document["ref"]
    event = OneCExchangeEvent(
        entity_type=entity_type, entity_id=entity_id, event_type="posted",
        idempotency_key=f"unf-inbound:{kind}:{ref}",
        status=OneCExchangeEventStatus.SUCCEEDED, ed_only=True,
        payload={
            "document_id": entity_id, "document_date": document["date"],
            "document_number": document["number"], "_unf_ref": ref,
            "unf_origin": True, "unf_source_hash": source_fingerprint(document),
            "unf_collection": kind,
        },
        ed_unf_ref=ref, ed_unf_number=document["number"],
        ed_unf_date=_parse_date(document["date"]),
        ed_unf_posted=document["posted"] and not document["deleted"],
        ed_unf_received_at=now_moscow(), confirmed_at=now_moscow(),
        ed_excluded_at=now_moscow(),
        ed_exclusion_reason="Документ создан в УНФ и получен через OData",
        ed_odata_expected=expected,
    )
    session.add(event)
    await session.flush()
    return event


async def require_current_inbound(session, entity_type, entity_id):
    """A local physical action cannot run against a changed UNF source."""
    event = await session.scalar(select(OneCExchangeEvent).where(
        OneCExchangeEvent.entity_type == entity_type,
        OneCExchangeEvent.entity_id == entity_id,
        OneCExchangeEvent.payload["unf_origin"].as_boolean().is_(True),
    ).order_by(OneCExchangeEvent.id.desc()).limit(1))
    if event and (event.ed_unf_posted is not True or event.ed_last_error):
        raise ValueError("Состояние документа в УНФ изменилось; требуется сверка")

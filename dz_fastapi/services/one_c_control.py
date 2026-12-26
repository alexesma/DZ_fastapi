"""One plain-language list of what needs a person in the 1C exchange."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from sqlalchemy import and_, func, not_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.one_c import OneCEnterpriseConfig, OneCExchangeEvent
from dz_fastapi.services.one_c_enterprise_dispatch import enabled_enterprise_entities
from dz_fastapi.services.one_c_exchange_health import enterprise_error_category
from dz_fastapi.services.one_c_outbox import latest_exchange_event, serialize_one_c_event

# A document posted a moment ago is simply still on its way.
CONFIRM_GRACE = timedelta(hours=1)
LIST_LIMIT = 300

# category: (what happened, what to do)
ADVICE = {
    "posting": (
        "1С не провела документ",
        "Откройте документ в 1С и нажмите «Провести»: 1С назовёт причину "
        "(остаток, реквизит). Исправьте её и проведите документ.",
    ),
    "unconfirmed": (
        "Нет ответа о проведении",
        "Проверьте в 1С, есть ли документ и проведён ли он. Если его там нет, "
        "отправьте повторно.",
    ),
    "marking": (
        "Не сходятся коды маркировки",
        "Количество кодов должно совпадать с количеством штук в строке. "
        "Проверьте коды в документе и повторите.",
    ),
    "contract": (
        "Не указан договор",
        "В карточке покупателя или поставщика выберите основной договор для 1С "
        "и повторите.",
    ),
    "nomenclature": (
        "Проблема с товаром",
        "Проверьте артикул и бренд в строке документа, затем повторите.",
    ),
    "quantity": (
        "Проблема с количеством",
        "Проверьте количество в строках документа и повторите.",
    ),
    "price": (
        "Проблема с ценой",
        "Заполните цены в строках документа и повторите.",
    ),
    "party": (
        "Проблема с контрагентом",
        "Проверьте ИНН и КПП в карточке контрагента. Дублей в 1С быть не должно. "
        "Затем повторите.",
    ),
    "other": (
        "Документ не передан",
        "Откройте документ, исправьте то, что названо в сообщении, и повторите.",
    ),
}


def _actions(event: OneCExchangeEvent) -> list[str]:
    """What the existing endpoints accept for this event."""
    if event.ed_message_no is None:
        return ["retry", "exclude"]
    actions = []
    if event.ed_transport_confirmed_at is not None:
        if event.event_type == "posted" and event.ed_unf_posted is False:
            actions.append("resend")
        actions.append("exclude")
    return actions


def _item(event: OneCExchangeEvent, category: str) -> dict[str, Any]:
    data = serialize_one_c_event(event, include_payload=False)
    if event.ed_message_no is None and event.ed_unf_ref and event.ed_last_error:
        category = "posting"
    elif not event.ed_last_error:
        category = "posting" if event.ed_unf_posted is False else "unconfirmed"
    title, advice = ADVICE[category]
    return {
        **data,
        "category": category,
        "title": title,
        "advice": advice,
        "actions": _actions(event),
        # UNF is asked again by itself while the created document is unposted.
        "auto_retry": bool(event.ed_message_no is None and event.ed_unf_ref),
    }


async def control_summary(session: AsyncSession) -> dict[str, Any]:
    config = await session.get(OneCEnterpriseConfig, 1)
    now = now_moscow()
    scope = [
        OneCExchangeEvent.event_type.in_(("posted", "cancelled")),
        latest_exchange_event(),
    ]
    if config:
        scope += [
            OneCExchangeEvent.id >= (config.first_event_id or 1),
            OneCExchangeEvent.entity_type.in_(enabled_enterprise_entities(config)),
        ]
    active = [*scope, OneCExchangeEvent.ed_excluded_at.is_(None)]
    stuck = and_(
        OneCExchangeEvent.event_type == "posted",
        OneCExchangeEvent.ed_message_no.is_not(None),
        OneCExchangeEvent.ed_unf_posted.is_not(True),
        OneCExchangeEvent.ed_sent_at < now - CONFIRM_GRACE,
    )
    problem = and_(*active, or_(OneCExchangeEvent.ed_last_error.is_not(None), stuck))
    # Уже проведённые документы, поставленные в очередь на сверку с нашими:
    # в пути они не находятся.
    rechecking = and_(
        *active,
        OneCExchangeEvent.ed_last_error.is_(None),
        OneCExchangeEvent.ed_message_no.is_(None),
        OneCExchangeEvent.ed_unf_ref.is_not(None),
        OneCExchangeEvent.ed_unf_posted.is_(True),
    )
    waiting = and_(
        *active,
        not_(func.coalesce(rechecking, False)),
        OneCExchangeEvent.ed_last_error.is_(None),
        or_(
            OneCExchangeEvent.ed_message_no.is_(None),
            and_(
                OneCExchangeEvent.event_type == "posted",
                OneCExchangeEvent.ed_unf_posted.is_not(True),
                or_(
                    OneCExchangeEvent.ed_sent_at.is_(None),
                    OneCExchangeEvent.ed_sent_at >= now - CONFIRM_GRACE,
                ),
            ),
        ),
    )

    async def count(*where) -> int:
        return int(await session.scalar(
            select(func.count(OneCExchangeEvent.id)).where(*where)
        ) or 0)

    async def rows(where, order):
        return (await session.execute(
            select(OneCExchangeEvent, enterprise_error_category())
            .where(where).order_by(order).limit(LIST_LIMIT)
        )).all()

    problems = await rows(problem, OneCExchangeEvent.id.desc())
    queued = await rows(waiting, OneCExchangeEvent.id)
    excluded = await rows(
        and_(*scope, OneCExchangeEvent.ed_excluded_at.is_not(None)),
        OneCExchangeEvent.ed_excluded_at.desc(),
    )
    return {
        "enabled": bool(config and config.enabled),
        "counts": {
            "problems": await count(problem),
            "waiting": await count(waiting),
            "rechecking": await count(rechecking),
            # по дате документа у нас: сверка меняет даты отправки у старых
            "done_today": await count(
                *scope,
                OneCExchangeEvent.ed_unf_posted.is_(True),
                OneCExchangeEvent.created_at
                >= now.replace(hour=0, minute=0, second=0, microsecond=0),
            ),
            "excluded": await count(*scope, OneCExchangeEvent.ed_excluded_at.is_not(None)),
        },
        "problems": [_item(event, category) for event, category in problems],
        "waiting": [serialize_one_c_event(event, include_payload=False) for event, _ in queued],
        "excluded": [
            serialize_one_c_event(event, include_payload=False) for event, _ in excluded
        ],
    }

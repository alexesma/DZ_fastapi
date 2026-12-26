"""Контроль простоя обмена с УНФ.

Обмен идёт через FTP: мы кладём сообщение, УНФ читает его по расписанию и
отвечает. Если УНФ перестала читать (выключена, сломан сценарий, недоступен
FTP), документы молча копятся. Здесь определяется, что обмен стоит дольше
порога, и администраторам уходит оповещение.
"""

from __future__ import annotations

import asyncio
import os
from datetime import datetime, timedelta
from typing import Any, Optional

from sqlalchemy import case, false, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.notification import AppNotification, AppNotificationLevel
from dz_fastapi.models.one_c import OneCEnterpriseConfig, OneCExchangeEvent
from dz_fastapi.models.relay import RelayHeartbeat
from dz_fastapi.services.notifications import create_admin_notifications
from dz_fastapi.services.one_c_document_map import current_unf_answer
from dz_fastapi.services.one_c_enterprise_data import get_exchange_status
from dz_fastapi.services.one_c_enterprise_dispatch import enabled_enterprise_entities
from dz_fastapi.services.one_c_outbox import latest_exchange_event
from dz_fastapi.services.one_c_production_dependencies import (
    outstanding_production_dependencies,
    production_wait_message,
)
from dz_fastapi.services.relay_health import ODATA_BRIDGE_WORKER

STALL_TITLE = "Обмен с 1С стоит"
QUALITY_TITLE = "Обмен с 1С: требуется проверка документов"
STALL_LINK = "/documents/1c"
DAILY_TITLE = "1С: проведено у нас, но нет в 1С"
DAILY_HOUR = 9
# A document posted a moment ago is simply still on its way.
DAILY_GRACE = timedelta(hours=1)
_DOCUMENT_TITLES = {
    "supplier_receipt": "поступления",
    "shipment": "реализации",
    "customer_order": "заказы клиентов",
    "supplier_order": "заказы поставщикам",
    "customer_return": "возвраты от клиентов",
    "supplier_return": "возвраты поставщикам",
    "stock_document": "складские документы",
}
EXPECTED_INTERVAL_MINUTES = max(1, int(os.getenv("ONE_C_ED_EXPECTED_INTERVAL_MINUTES", "15")))
STALL_MINUTES = max(
    2 * EXPECTED_INTERVAL_MINUTES,
    int(os.getenv("ONE_C_ED_STALL_MINUTES", str(2 * EXPECTED_INTERVAL_MINUTES))),
)
REMIND_EVERY = timedelta(hours=3)
WORK_HOURS = range(8, 20)
ERROR_CATEGORIES = (
    "posting", "marking", "contract", "nomenclature", "quantity", "price", "party", "other",
)


def enterprise_error_category():
    error = OneCExchangeEvent.ed_last_error
    return case(
        (OneCExchangeEvent.ed_message_no.is_not(None), "posting"),
        (or_(error.ilike("%число ки%"), error.ilike("%коды маркировки%"),
             error.ilike("%поэкземпляр%"), error.ilike("%ки повторяется%")), "marking"),
        (error.ilike("%договор%"), "contract"),
        (error.ilike("%номенклатур%"), "nomenclature"),
        (error.ilike("%количество%"), "quantity"),
        (error.ilike("%цен%"), "price"),
        (or_(error.ilike("%контрагент%"), error.ilike("%counterparty%")), "party"),
        else_="other",
    )


def _parse(value: Any) -> Optional[datetime]:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=now_moscow().tzinfo)


def _minutes(since: Optional[datetime], now: datetime) -> Optional[int]:
    if since is None:
        return None
    return max(0, int((now - since).total_seconds() // 60))


def _duration(minutes: int) -> str:
    days, remainder = divmod(minutes, 24 * 60)
    hours, minutes = divmod(remainder, 60)
    return " ".join(
        part for part in (
            f"{days} д." if days else "",
            f"{hours} ч." if hours else "",
            f"{minutes} мин.",
        ) if part
    )


async def exchange_health(
    session: AsyncSession,
    transport: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    """Состояние обмена: стоит ли он, почему и сколько документов ждёт."""
    if transport is None:
        transport = await asyncio.to_thread(get_exchange_status)
    config = await session.get(OneCEnterpriseConfig, 1)
    enabled = bool(config and config.enabled)
    now = now_moscow()

    scope = (
        OneCExchangeEvent.id >= ((config.first_event_id if config else None) or 1),
        OneCExchangeEvent.entity_type.in_(enabled_enterprise_entities(config) if config else []),
        OneCExchangeEvent.ed_excluded_at.is_(None),
        OneCExchangeEvent.event_type.in_(("posted", "cancelled")),
    )
    waiting_filter = (
        *scope,
        OneCExchangeEvent.ed_message_no.is_(None),
        OneCExchangeEvent.ed_last_error.is_(None),
    )
    waiting = await session.scalar(
        select(func.count(OneCExchangeEvent.id)).where(*waiting_filter)
    )
    # Повторная отправка старого документа (выравнивание, отмена) не делает его
    # ждущим с даты создания.
    oldest_waiting = await session.scalar(
        select(func.min(OneCExchangeEvent.created_at)).where(
            *waiting_filter,
            ~func.coalesce(
                OneCExchangeEvent.payload["unf_revision"].as_boolean(), false()
            ),
        )
    )
    # Прямая доставка через OData не проходит через файлы обмена.
    delivered_directly = await session.scalar(
        select(func.max(OneCExchangeEvent.ed_sent_at)).where(
            OneCExchangeEvent.ed_message_no == 0
        )
    )
    category = enterprise_error_category()
    error_groups = (
        await session.execute(
            select(category.label("category"), func.count(OneCExchangeEvent.id))
            .where(
                *scope,
                OneCExchangeEvent.ed_last_error.is_not(None),
                latest_exchange_event(),
            )
            .group_by(category)
        )
    ).all()
    errors = sum(count for _, count in error_groups)

    pending = transport.get("pending_body") or None
    last_ack = (transport.get("last_confirmed_body") or {}).get("transport_confirmed_at")
    last_peer = transport.get("last_peer_activity_at") or last_ack
    peer_age = _minutes(_parse(last_peer), now)
    ack_age = _minutes(_parse(last_ack), now)
    pending_minutes = _minutes(_parse((pending or {}).get("sent_at")), now)
    incoming_minutes = _minutes(_parse(transport.get("oldest_incoming_modified_at")), now)
    for item in transport.get("incoming_messages") or []:
        age = _minutes(_parse(item.get("modified_at")), now)
        if age is not None:
            incoming_minutes = max(incoming_minutes or 0, age)
    waiting_minutes = _minutes(oldest_waiting, now)
    posting_wait_count, oldest_posting_wait = (
        await session.execute(
            select(
                func.count(OneCExchangeEvent.id),
                func.min(OneCExchangeEvent.ed_transport_confirmed_at),
            ).where(
                *scope,
                OneCExchangeEvent.event_type == "posted",
                OneCExchangeEvent.ed_transport_confirmed_at.is_not(None),
                or_(~current_unf_answer(), OneCExchangeEvent.ed_unf_posted.is_(None)),
            )
        )
    ).one()
    dependencies = outstanding_production_dependencies()
    production_waiting = (
        await session.execute(
            select(OneCExchangeEvent.id, dependencies.c.wave_id, dependencies.c.required_type)
            .join(
                dependencies,
                (dependencies.c.entity_type == OneCExchangeEvent.entity_type)
                & (dependencies.c.entity_id == OneCExchangeEvent.entity_id),
            )
            .where(*waiting_filter, OneCExchangeEvent.event_type == "posted")
            .order_by(OneCExchangeEvent.id, dependencies.c.wave_id, dependencies.c.required_type)
            .limit(30)
        )
    ).all()

    reasons: list[str] = []
    warnings: list[str] = []
    posting_wait_age = _minutes(oldest_posting_wait, now)
    if enabled:
        recent_progress = any(
            age is not None and age < STALL_MINUTES
            for age in (pending_minutes, ack_age, _minutes(delivered_directly, now))
        )
        if pending_minutes is not None and pending_minutes >= STALL_MINUTES:
            reasons.append(
                f"УНФ не читает сообщение {_duration(pending_minutes)} "
                f"№ {pending.get('message_no')} с документами"
            )
        if incoming_minutes is not None and incoming_minutes >= STALL_MINUTES:
            reasons.append(
                f"Входящее сообщение УНФ {_duration(incoming_minutes)} лежит неразобранным"
            )
        if (
            not reasons
            and not recent_progress
            and waiting
            and waiting_minutes is not None
            and waiting_minutes >= STALL_MINUTES
        ):
            reasons.append(
                f"Документы ждут отправки {_duration(waiting_minutes)}, а обмен не движется"
            )
        if (pending or waiting or posting_wait_count) and not recent_progress and (
            peer_age is not None and peer_age >= STALL_MINUTES
        ):
            reasons.append(f"От узла УНФ нет новых сообщений {_duration(peer_age)}")
        if waiting_minutes is not None and waiting_minutes >= STALL_MINUTES:
            warnings.append(
                f"В очереди {waiting} событий. Старейшее ждёт {_duration(waiting_minutes)}"
            )
        if errors:
            warnings.append(f"Ошибки подготовки: {errors} событий.")
        if posting_wait_age is not None and posting_wait_age >= STALL_MINUTES:
            warnings.append(
                f"УНФ прочитала пакеты, но по {posting_wait_count} событиям нет подтверждения "
                f"проведения. Старейшее ожидает {_duration(posting_wait_age)}"
            )
    bridge_enabled = len(os.getenv("ONE_C_ODATA_BRIDGE_TOKEN", "").strip()) >= 32
    bridge_seen = None
    if bridge_enabled:
        bridge_seen = await session.scalar(select(RelayHeartbeat.last_seen_at).where(
            RelayHeartbeat.worker_id == ODATA_BRIDGE_WORKER
        ))
        if bridge_seen is None or bridge_seen < now - timedelta(minutes=15):
            warnings.append("Нет успешной связи с OData более 15 минут")
    return {
        "enabled": enabled,
        "odata_bridge": {
            "enabled": bridge_enabled,
            "last_seen_at": bridge_seen.isoformat() if bridge_seen else None,
            "online": bool(bridge_seen and bridge_seen >= now - timedelta(minutes=15)),
        },
        "stalled": bool(reasons),
        "reasons": reasons,
        "warnings": warnings,
        "stall_minutes": STALL_MINUTES,
        "expected_interval_minutes": EXPECTED_INTERVAL_MINUTES,
        "waiting_events": int(waiting or 0),
        "waiting_minutes": waiting_minutes,
        "error_events": int(errors or 0),
        "error_groups": [
            {"category": category, "count": count}
            for category, count in sorted(error_groups, key=lambda row: -row[1])
        ],
        "pending_message_no": (pending or {}).get("message_no"),
        "pending_minutes": pending_minutes,
        "incoming_minutes": incoming_minutes,
        "last_message_at": transport.get("last_message_at"),
        "last_peer_activity_at": last_peer,
        "last_transport_confirmed_at": last_ack,
        "oldest_package_minutes": max(
            (age for age in (pending_minutes, incoming_minutes) if age is not None), default=None
        ),
        "awaiting_posting_count": int(posting_wait_count or 0),
        "awaiting_posting_minutes": posting_wait_age,
        "production_waiting": [
            {"event_id": event_id, "reason": production_wait_message(wave_id, required_type)}
            for event_id, wave_id, required_type in production_waiting
        ],
    }


async def notify_exchange_stall(
    session: AsyncSession,
    transport: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    """Оповещает администраторов о простое — в рабочее время и не чаще раза в 3 часа."""
    health = await exchange_health(session, transport)
    health["notified"] = False
    now = now_moscow()
    if now.hour not in WORK_HOURS:
        return health
    if health["stalled"]:
        title, level = STALL_TITLE, AppNotificationLevel.ERROR
        details = health["reasons"] + health["warnings"]
    elif health["error_events"] or (
        health["awaiting_posting_minutes"] is not None
        and health["awaiting_posting_minutes"] >= STALL_MINUTES
    ):
        if not health["enabled"]:
            return health
        title, level, details = QUALITY_TITLE, AppNotificationLevel.WARNING, health["warnings"]
    else:
        return health
    recent = await session.scalar(
        select(func.count(AppNotification.id)).where(
            AppNotification.title == title,
            AppNotification.created_at >= now - REMIND_EVERY,
        )
    )
    if recent:
        return health
    await create_admin_notifications(
        session,
        title=title,
        message=" ".join(detail.rstrip(".") + "." for detail in details),
        level=level,
        link=STALL_LINK,
    )
    health["notified"] = True
    return health


async def posting_gaps(session: AsyncSession) -> dict[str, dict[str, int]]:
    """Documents posted in DragonZap that UNF has not confirmed as posted."""
    config = await session.get(OneCEnterpriseConfig, 1)
    if not config or not config.enabled:
        return {}
    state = case(
        (OneCExchangeEvent.ed_last_error.is_not(None), "error"),
        (OneCExchangeEvent.ed_message_no.is_(None), "unsent"),
        else_="unposted",
    )
    rows = (await session.execute(
        select(OneCExchangeEvent.entity_type, state.label("state"),
               func.count(OneCExchangeEvent.id))
        .where(
            OneCExchangeEvent.id >= (config.first_event_id or 1),
            OneCExchangeEvent.entity_type.in_(enabled_enterprise_entities(config)),
            OneCExchangeEvent.event_type == "posted",
            OneCExchangeEvent.ed_excluded_at.is_(None),
            OneCExchangeEvent.ed_unf_posted.is_not(True),
            OneCExchangeEvent.created_at < now_moscow() - DAILY_GRACE,
            latest_exchange_event(),
        )
        .group_by(OneCExchangeEvent.entity_type, "state")
    )).all()
    gaps: dict[str, dict[str, int]] = {}
    for entity_type, name, count in rows:
        gaps.setdefault(entity_type, {})[name] = count
    return gaps


def _gap_line(entity_type: str, states: dict[str, int]) -> str:
    labels = (("error", "с ошибкой"), ("unsent", "не отправлено"), ("unposted", "не проведено"))
    details = ", ".join(f"{label} {states[key]}" for key, label in labels if states.get(key))
    return (f"{_DOCUMENT_TITLES.get(entity_type, entity_type)}: "
            f"{sum(states.values())} ({details})")


async def notify_daily_posting_gaps(session: AsyncSession) -> bool:
    """Once a day in the morning tell administrators what 1C is still missing."""
    now = now_moscow()
    if now.hour < DAILY_HOUR or now.hour not in WORK_HOURS:
        return False
    midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
    if await session.scalar(select(func.count(AppNotification.id)).where(
        AppNotification.title == DAILY_TITLE, AppNotification.created_at >= midnight,
    )):
        return False
    gaps = await posting_gaps(session)
    if not gaps:
        return False
    lines = [_gap_line(key, gaps[key]) for key in _DOCUMENT_TITLES if key in gaps]
    await create_admin_notifications(
        session, title=DAILY_TITLE, message="; ".join(lines) + ".",
        level=AppNotificationLevel.WARNING, link=STALL_LINK,
    )
    return True

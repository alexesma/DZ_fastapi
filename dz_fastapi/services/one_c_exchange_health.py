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

from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.notification import AppNotification, AppNotificationLevel
from dz_fastapi.models.one_c import OneCEnterpriseConfig, OneCExchangeEvent
from dz_fastapi.services.notifications import create_admin_notifications
from dz_fastapi.services.one_c_document_map import current_unf_answer
from dz_fastapi.services.one_c_enterprise_data import get_exchange_status
from dz_fastapi.services.one_c_enterprise_dispatch import enabled_enterprise_entities
from dz_fastapi.services.one_c_production_dependencies import (
    outstanding_production_dependencies,
    production_wait_message,
)

STALL_TITLE = "Обмен с 1С стоит"
STALL_LINK = "/documents/1c"
EXPECTED_INTERVAL_MINUTES = max(1, int(os.getenv("ONE_C_ED_EXPECTED_INTERVAL_MINUTES", "15")))
STALL_MINUTES = max(
    2 * EXPECTED_INTERVAL_MINUTES,
    int(os.getenv("ONE_C_ED_STALL_MINUTES", str(2 * EXPECTED_INTERVAL_MINUTES))),
)
REMIND_EVERY = timedelta(hours=3)
WORK_HOURS = range(8, 20)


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
    waiting, oldest_waiting = (
        await session.execute(
            select(func.count(OneCExchangeEvent.id), func.min(OneCExchangeEvent.created_at)).where(
                *waiting_filter
            )
        )
    ).one()
    errors = await session.scalar(
        select(func.count(OneCExchangeEvent.id)).where(
            *scope,
            OneCExchangeEvent.ed_last_error.is_not(None),
        )
    )

    pending = transport.get("pending_body") or None
    last_ack = (transport.get("last_confirmed_body") or {}).get("transport_confirmed_at")
    last_peer = transport.get("last_peer_activity_at") or last_ack
    peer_age = _minutes(_parse(last_peer), now)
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
    posting_wait_age = _minutes(oldest_posting_wait, now)
    if enabled:
        if pending_minutes is not None and pending_minutes >= STALL_MINUTES:
            reasons.append(
                f"УНФ {pending_minutes} мин. не читает сообщение "
                f"№ {pending.get('message_no')} с документами"
            )
        if incoming_minutes is not None and incoming_minutes >= STALL_MINUTES:
            reasons.append(
                f"Входящее сообщение УНФ {incoming_minutes} мин. лежит неразобранным"
            )
        if (
            not reasons
            and waiting
            and waiting_minutes is not None
            and waiting_minutes >= STALL_MINUTES
        ):
            reasons.append(
                f"Документы ждут отправки {waiting_minutes} мин., а обмен не движется"
            )
        if (pending or waiting or posting_wait_count) and (
            peer_age is not None and peer_age >= STALL_MINUTES
        ):
            reasons.append(f"От узла УНФ нет новых сообщений {peer_age} мин.")
        if posting_wait_age is not None and posting_wait_age >= STALL_MINUTES:
            reasons.append(
                f"УНФ прочитала пакет, проведение не подтверждено {posting_wait_age} мин."
            )
    return {
        "enabled": enabled,
        "stalled": bool(reasons),
        "reasons": reasons,
        "stall_minutes": STALL_MINUTES,
        "expected_interval_minutes": EXPECTED_INTERVAL_MINUTES,
        "waiting_events": int(waiting or 0),
        "waiting_minutes": waiting_minutes,
        "error_events": int(errors or 0),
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
    if not health["stalled"] or now.hour not in WORK_HOURS:
        return health
    recent = await session.scalar(
        select(func.count(AppNotification.id)).where(
            AppNotification.title == STALL_TITLE,
            AppNotification.created_at >= now - REMIND_EVERY,
        )
    )
    if recent:
        return health
    details = "; ".join(health["reasons"])
    extra = []
    if health["waiting_events"]:
        extra.append(f"ждут отправки: {health['waiting_events']}")
    if health["error_events"]:
        extra.append(f"с ошибкой подготовки: {health['error_events']}")
    await create_admin_notifications(
        session,
        title=STALL_TITLE,
        message=details + (". Документов " + ", ".join(extra) if extra else "") + ".",
        level=AppNotificationLevel.ERROR,
        link=STALL_LINK,
    )
    health["notified"] = True
    return health

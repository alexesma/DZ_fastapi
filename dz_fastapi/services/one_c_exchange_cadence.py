"""Каденция обмена с УНФ: когда уходили сообщения и когда их читали.

Автоматический обмен доказывается интервалами между запусками, а не одним
успешным прогоном. Из журнала событий строится список сообщений: когда мы
положили файл, когда УНФ подтвердила чтение и сколько между ними прошло, затем
интервалы между подтверждениями. Если расписание в УНФ настроено на N минут,
интервалы должны группироваться около N, а не около «когда нажали кнопку».
"""

from __future__ import annotations

from datetime import datetime, timedelta
from statistics import median
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.one_c import OneCExchangeEvent
from dz_fastapi.services.one_c_exchange_health import EXPECTED_INTERVAL_MINUTES


def _minutes(delta: timedelta) -> float:
    return round(delta.total_seconds() / 60, 1)


def summarize_cadence(
    messages: list[dict[str, Any]], expected_minutes: int = EXPECTED_INTERVAL_MINUTES
) -> dict[str, Any]:
    """Интервалы между подтверждениями чтения и доля попавших в расписание."""
    confirmed = sorted(m["confirmed_at"] for m in messages if m.get("confirmed_at"))
    gaps = [_minutes(b - a) for a, b in zip(confirmed, confirmed[1:])]
    tolerance = max(2.0, expected_minutes * 0.3)
    on_schedule = [
        g for g in gaps if abs(g - expected_minutes) <= tolerance or g % expected_minutes <= 1
    ]
    return {
        "expected_interval_minutes": expected_minutes,
        "messages": len(messages),
        "confirmed": len(confirmed),
        "unconfirmed": len(messages) - len(confirmed),
        "intervals": len(gaps),
        "median_gap_minutes": median(gaps) if gaps else None,
        "longest_gap_minutes": max(gaps) if gaps else None,
        "on_schedule_share": round(len(on_schedule) / len(gaps), 2) if gaps else None,
    }


async def exchange_cadence(session: AsyncSession, *, days: int = 3) -> dict[str, Any]:
    since: datetime = now_moscow() - timedelta(days=days)
    rows = (
        await session.execute(
            select(
                OneCExchangeEvent.ed_message_no,
                func.min(OneCExchangeEvent.ed_sent_at),
                func.max(OneCExchangeEvent.ed_transport_confirmed_at),
                func.count(),
            )
            .where(
                OneCExchangeEvent.ed_message_no.is_not(None),
                OneCExchangeEvent.ed_sent_at >= since,
            )
            .group_by(OneCExchangeEvent.ed_message_no)
            .order_by(OneCExchangeEvent.ed_message_no)
        )
    ).all()
    messages = []
    for message_no, sent_at, confirmed_at, documents in rows:
        messages.append(
            {
                "message_no": message_no,
                "sent_at": sent_at,
                "confirmed_at": confirmed_at,
                "read_after_minutes": (
                    _minutes(confirmed_at - sent_at) if sent_at and confirmed_at else None
                ),
                "documents": documents,
            }
        )
    return {"since": since, "summary": summarize_cadence(messages), "messages": messages}

"""Расчёты, оплаты и продажи из УНФ: только чтение, снимок раз в час.

Агент внутри VPN сам читает регистры и присылает готовые строки по
контрагентам; здесь они только хранятся и показываются.
"""

from datetime import timedelta

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.one_c import OneCFinanceSnapshot

REFRESH_AFTER = timedelta(hours=1)
_KIND = "counterparties"


async def _snapshot(session: AsyncSession) -> OneCFinanceSnapshot | None:
    return await session.scalar(
        select(OneCFinanceSnapshot).where(OneCFinanceSnapshot.kind == _KIND)
    )


async def finance_jobs(session: AsyncSession) -> list[dict]:
    row = await _snapshot(session)
    if row is not None and row.updated_at > now_moscow() - REFRESH_AFTER:
        return []
    month = now_moscow().replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    return [{"kind": _KIND, "month_start": month.strftime("%Y-%m-%dT%H:%M:%S")}]


async def store_finance(session: AsyncSession, month_start: str, rows: list[dict]) -> None:
    row = await _snapshot(session)
    if row is None:
        row = OneCFinanceSnapshot(kind=_KIND)
        session.add(row)
    row.data = {"month_start": month_start, "rows": rows}
    row.updated_at = now_moscow()
    await session.flush()


async def finance_report(session: AsyncSession) -> dict:
    row = await _snapshot(session)
    if row is None:
        return {"updated_at": None, "month_start": None, "rows": []}
    return {"updated_at": row.updated_at.isoformat(), **row.data}

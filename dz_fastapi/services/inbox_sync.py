"""Coordinate the manual and scheduled collectors for one inbox account."""

import asyncio
from collections import defaultdict
from contextlib import asynccontextmanager
from datetime import timedelta

from sqlalchemy import insert, select, text, update

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.email_account import EmailAccount
from dz_fastapi.models.inbox_email import inbox_sync_status

_local_locks = defaultdict(asyncio.Lock)
_LOCK_NAMESPACE = 18639


@asynccontextmanager
async def mailbox_sync_lock(session, account_id):
    """Hold ownership across the per-message commits of the collector."""
    if session.get_bind().dialect.name != "postgresql":
        lock = _local_locks[account_id]
        if lock.locked():
            yield False
            return
        async with lock:
            yield True
        return

    params = {"namespace": _LOCK_NAMESPACE, "account": account_id}
    async with session.bind.connect() as connection:
        try:
            acquired = await connection.scalar(text(
                "SELECT pg_try_advisory_lock(:namespace, :account)"
            ), params)
        except BaseException:
            await connection.invalidate()
            raise
        try:
            await connection.commit()
            yield acquired
        finally:
            if acquired:
                try:
                    await connection.execute(text(
                        "SELECT pg_advisory_unlock(:namespace, :account)"
                    ), params)
                    await connection.commit()
                except BaseException:
                    await connection.invalidate()
                    raise


async def start_sync(session, account_id):
    now = now_moscow()
    values = dict(started_at=now, finished_at=None, outcome="running", stored_count=0, error=None)
    result = await session.execute(update(inbox_sync_status).where(
        inbox_sync_status.c.account_id == account_id,
    ).values(**values))
    if not result.rowcount:
        await session.execute(insert(inbox_sync_status).values(account_id=account_id, **values))
    await session.commit()


async def finish_sync(session, account_id, *, stored_count, error=None):
    now = now_moscow()
    values = dict(outcome="error" if error else "success", finished_at=now,
                  stored_count=stored_count, error=error)
    if error is None:
        values["last_success_at"] = now
    await session.execute(update(inbox_sync_status).where(
        inbox_sync_status.c.account_id == account_id,
    ).values(**values))
    await session.commit()


def priority_inbox_accounts():
    return select(EmailAccount.id).where(
        EmailAccount.is_active.is_(True), EmailAccount.inbox_priority.is_(True),
        EmailAccount.imap_host.is_not(None), EmailAccount.transport != "resend_api",
    )


async def list_sync_status(session, automatic_account):
    stmt = (
        select(
            EmailAccount.id.label("id"), EmailAccount.name, EmailAccount.purposes,
            EmailAccount.transport, EmailAccount.imap_host.is_not(None).label("has_imap"),
            EmailAccount.inbox_priority,
            inbox_sync_status,
        )
        .outerjoin(inbox_sync_status, inbox_sync_status.c.account_id == EmailAccount.id)
        .where(EmailAccount.is_active.is_(True))
        .order_by(EmailAccount.name)
    )
    now = now_moscow()
    result = []
    for row in (await session.execute(stmt)).mappings():
        if not (row["has_imap"] or row["transport"] == "resend_api"):
            continue
        outcome = row["outcome"] or "never"
        error = row["error"]
        if outcome == "running" and row["started_at"] < now - timedelta(hours=1):
            outcome = "error"
            error = (
                "Проверка не завершилась. Дождитесь следующего запуска или повторите вручную."
            )
        result.append({
            **{name: row[name] for name in (
                "name", "started_at", "finished_at", "last_success_at",
            )},
            "account_id": row["id"], "outcome": outcome, "error": error,
            "automatic": automatic_account(row["purposes"]),
            "priority": row["inbox_priority"],
            "stored_count": row["stored_count"] or 0,
        })
    return result

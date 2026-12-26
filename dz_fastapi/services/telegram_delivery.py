"""Очередь Telegram отправляет сам сервер, без офисного релея.

Очередь остаётся той же: если Telegram не ответил, сообщение ждёт следующего
прохода и не теряется. Вернуть отправку релею: TELEGRAM_SERVER_DELIVERY=0.
"""

import asyncio
import logging
import os
from pathlib import Path

import aiohttp
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.services import telegram
from dz_fastapi.services.telegram_outbox import (
    claim_pending_telegram_outbox,
    mark_telegram_outbox_error,
    mark_telegram_outbox_sent,
)

logger = logging.getLogger("dz_fastapi")

# Telegram разрешает около 20 сообщений в минуту в одну группу.
BATCH_SIZE = 15


def server_delivery_enabled() -> bool:
    value = os.getenv("TELEGRAM_SERVER_DELIVERY", "1").strip().lower()
    return value not in {"0", "false", "no", "off"} and bool(telegram.TELEGRAM_BOT_TOKEN)


async def _send(client: aiohttp.ClientSession, row) -> tuple[int, str]:
    if row.document_path:
        data = aiohttp.FormData()
        data.add_field("chat_id", row.chat_id)
        data.add_field("caption", row.caption or "")
        data.add_field(
            "document",
            await asyncio.to_thread(Path(row.document_path).read_bytes),
            filename=row.document_name or "document.bin",
            content_type=row.document_content_type or "application/octet-stream",
        )
        url = telegram.TELEGRAM_DOC_URL
    else:
        data = {"chat_id": row.chat_id, "text": row.text}
        if row.parse_mode:
            data["parse_mode"] = row.parse_mode
        url = telegram.TELEGRAM_MSG_URL
    async with client.post(url, data=data, proxy=telegram.TELEGRAM_PROXY_URL) as response:
        return response.status, "" if response.status == 200 else await response.text()


async def deliver_telegram_outbox(session: AsyncSession) -> dict[str, int]:
    result = {"sent": 0, "failed": 0}
    rows = await claim_pending_telegram_outbox(session, worker="server", limit=BATCH_SIZE)
    if not rows:
        return result
    async with aiohttp.ClientSession(timeout=telegram.TELEGRAM_REQUEST_TIMEOUT) as client:
        for outbox_id, row in [(row.id, row) for row in rows]:
            await session.refresh(row)
            retry = True
            try:
                status, body = await _send(client, row)
                # Слишком частые отправки и сбой Telegram — ждём, а не теряем.
                if status == 429 or status >= 500:
                    error = f"timed out: Telegram ответил {status}"
                else:
                    error = f"{status}: {body[:500]}" if status != 200 else ""
            except FileNotFoundError:
                error, retry = "Файл Telegram-документа не найден", False
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                # Текст исключения не берём: в нём может быть адрес с токеном.
                error = f"timed out: нет связи с Telegram ({type(exc).__name__})"
            if error:
                await mark_telegram_outbox_error(
                    session, outbox_id=outbox_id, error=error, retry=retry
                )
                result["failed"] += 1
            else:
                await mark_telegram_outbox_sent(session, outbox_id=outbox_id)
                result["sent"] += 1
    return result

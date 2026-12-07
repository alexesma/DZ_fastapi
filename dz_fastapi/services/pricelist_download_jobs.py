"""Загрузка прайса из почты в фоне с понятным статусом.

Скачивание письма и разбор файла на десятки тысяч строк занимают больше
минуты, а nginx обрывает запрос на 60-й секунде. Пользователь видел 504, хотя
сервер спокойно доделывал работу. Теперь работа идёт отдельной задачей, а
запрос ждёт результат ограниченное время и, если не дождался, честно отвечает
«идёт в фоне» (202) вместо ошибки.
"""

from __future__ import annotations

import asyncio
import logging
import os
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Awaitable, Callable, Optional

from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow

logger = logging.getLogger("dz_fastapi")

WAIT_SECONDS = 45


class PricelistDownloadError(Exception):
    def __init__(self, status_code: int, detail: str):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


@dataclass
class DownloadJob:
    provider_id: int
    config_id: int
    status: str = "running"  # running | done | error
    started_at: datetime = field(default_factory=now_moscow)
    finished_at: Optional[datetime] = None
    result: Optional[dict[str, Any]] = None
    error: Optional[str] = None
    error_status: int = 500
    task: Optional[asyncio.Task] = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "started_at": self.started_at.isoformat(),
            "finished_at": self.finished_at.isoformat() if self.finished_at else None,
            "error": self.error,
            "stats": (self.result or {}).get("stats"),
        }


_JOBS: dict[tuple[int, int], DownloadJob] = {}

Runner = Callable[[AsyncSession, int, int], Awaitable[dict[str, Any]]]


def get_job(provider_id: int, config_id: int) -> Optional[DownloadJob]:
    return _JOBS.get((provider_id, config_id))


async def download_and_process(
    session: AsyncSession, provider_id: int, config_id: int
) -> dict[str, Any]:
    """Скачивает письмо с прайсом и обрабатывает файл (как раньше, в одном запросе)."""
    from dz_fastapi.crud.partner import crud_provider, crud_provider_pricelist_config
    from dz_fastapi.services.email import download_price_provider
    from dz_fastapi.services.process import process_provider_pricelist

    config = await crud_provider_pricelist_config.get_by_id(config_id=config_id, session=session)
    provider = await crud_provider.get_by_id(provider_id=provider_id, session=session)
    if config is None or provider is None:
        raise PricelistDownloadError(404, "Поставщик или настройка прайса не найдены")
    filepath = await download_price_provider(
        provider=provider, provider_conf=config, session=session, force=True
    )
    if not filepath:
        raise PricelistDownloadError(
            404,
            "В почте не найдено подходящее письмо с прайсом: проверьте отправителя, "
            "тему и имя файла в настройке (подробности в проблемах приёма прайса).",
        )
    with open(filepath, "rb") as handle:
        content = handle.read()
    _, stats = await process_provider_pricelist(
        provider=provider,
        file_content=content,
        file_extension=filepath.split(".")[-1].lower(),
        provider_list_conf=config,
        use_stored_params=True,
        start_row=None,
        oem_col=None,
        brand_col=None,
        name_col=None,
        multiplicity_col=None,
        qty_col=None,
        price_col=None,
        session=session,
        return_stats=True,
        include_autoparts_response=False,
        enforce_anomaly_guard=False,
        source_filename=os.path.basename(filepath),
    )
    return {
        "detail": f"Прайс загружен и обработан (поставщик {provider_id})",
        "stats": stats,
    }


async def _run(job: DownloadJob, runner: Runner, session_factory) -> None:
    try:
        async with session_factory() as session:
            job.result = await runner(session, job.provider_id, job.config_id)
        job.status = "done"
    except PricelistDownloadError as exc:
        job.status, job.error, job.error_status = "error", exc.detail, exc.status_code
    except Exception as exc:  # noqa: BLE001
        logger.exception(
            "Pricelist download failed provider=%s config=%s", job.provider_id, job.config_id
        )
        job.status = "error"
        job.error = f"Ошибка загрузки прайса: {type(exc).__name__}: {str(exc)[:200]}"
    finally:
        job.finished_at = now_moscow()


def start_job(
    provider_id: int,
    config_id: int,
    *,
    runner: Runner = download_and_process,
    session_factory=None,
) -> tuple[DownloadJob, bool]:
    """Запускает загрузку или возвращает уже идущую. Второй элемент: запущена ли новая."""
    existing = get_job(provider_id, config_id)
    if existing is not None and existing.status == "running":
        return existing, False
    if session_factory is None:
        from dz_fastapi.core.db import get_async_session

        session_factory = get_async_session()
    job = DownloadJob(provider_id=provider_id, config_id=config_id)
    job.task = asyncio.create_task(_run(job, runner, session_factory))
    _JOBS[(provider_id, config_id)] = job
    return job, True

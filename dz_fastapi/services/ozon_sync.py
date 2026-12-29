import asyncio
import logging
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone

import httpx
from fastapi import FastAPI
from sqlalchemy import String, delete, func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.config import settings
from dz_fastapi.models.ozon import OzonRecord
from dz_fastapi.services.ozon_seller import (
    MOSCOW,
    OZON_URL,
    Dataset,
    OzonError,
    OzonSeller,
    compact_record,
)

logger = logging.getLogger("dz_fastapi")


class OzonBusy(OzonError):
    pass


def configured() -> bool:
    return bool((settings.ozon_client_id or "").strip() and settings.ozon_api_key)


@asynccontextmanager
async def open_seller(account: str):
    async with httpx.AsyncClient(
        base_url=OZON_URL,
        headers={"Client-Id": account, "Api-Key": settings.ozon_api_key.get_secret_value()},
        timeout=15,
        trust_env=False,
    ) as http:
        async with asyncio.timeout(50):
            yield OzonSeller(http)


def scope(account: str, dataset: Dataset):
    return OzonRecord.account_id == account, OzonRecord.dataset == dataset.value


async def lock(session: AsyncSession, account: str, dataset: Dataset) -> None:
    key = func.current_schema().cast(String) + f":ozon:{account}:{dataset.value}"
    acquired = await session.scalar(
        select(func.pg_try_advisory_xact_lock(func.hashtextextended(key, 0)))
    )
    if not acquired:
        raise OzonBusy("Операция Ozon уже выполняется.")


async def sync_dataset(
    session: AsyncSession, account: str, dataset: Dataset, start: date, end: date,
) -> dict:
    await lock(session, account, dataset)
    async with open_seller(account) as client:
        fetched = await client.load(dataset, start, end)
        items = dict(
            (key, (status_value, payload))
            for key, status_value, payload in (compact_record(dataset, item) for item in fetched)
        )
    now = datetime.now(timezone.utc)
    if dataset in {Dataset.PRODUCTS, Dataset.WAREHOUSES}:
        # Только пропавшие: у оставшихся сохраняется «Цена для Ozon».
        await session.execute(delete(OzonRecord).where(
            *scope(account, dataset), OzonRecord.external_id.not_in(list(items)),
        ))
    rows = [
        dict(account_id=account, dataset=dataset.value, external_id=key, status=status_value,
             payload=payload, synced_at=now)
        for key, (status_value, payload) in items.items()
    ]
    for offset in range(0, len(rows), 500):
        statement = insert(OzonRecord).values(rows[offset:offset + 500])
        await session.execute(statement.on_conflict_do_update(
            constraint="uq_ozon_record",
            set_={field: getattr(statement.excluded, field)
                  for field in ("status", "payload", "synced_at")},
        ))
    if dataset == Dataset.FBS and end == datetime.now(MOSCOW).date() and (end - start).days >= 6:
        marker = insert(OzonRecord).values(
            account_id=account, dataset="sync-state", external_id=Dataset.FBS,
            status="ok", payload={}, synced_at=now,
        )
        await session.execute(marker.on_conflict_do_update(
            constraint="uq_ozon_record", set_={"synced_at": now},
        ))
    await session.commit()
    return {"count": len(rows), "synced_at": now}


async def sync_ozon_orders_task(app: FastAPI) -> None:
    if not configured():
        return
    account = settings.ozon_client_id.strip()
    today = datetime.now(MOSCOW).date()
    start = today - timedelta(days=6)
    for dataset in (Dataset.FBS, Dataset.FBO, Dataset.RETURNS):
        try:
            async with app.state.session_factory() as session:
                result = await sync_dataset(session, account, dataset, start, today)
                logger.info("Ozon automatic sync %s: %s records", dataset, result["count"])
        except OzonBusy:
            continue
        except (OzonError, TimeoutError, SQLAlchemyError) as exc:
            logger.warning("Ozon automatic sync %s failed (%s)", dataset, type(exc).__name__)
    try:
        from dz_fastapi.services.marketplace_shipped import ship_ozon

        async with app.state.session_factory() as session:
            shipped = await ship_ozon(session)
            if shipped:
                logger.info("Ozon: written off %s orders shipped from the cabinet", shipped)
    except (ValueError, LookupError, SQLAlchemyError):
        logger.exception("Ozon: shipped orders were not written off")


async def sync_ozon_finance_task(app) -> None:
    if not configured():
        return
    account = settings.ozon_client_id.strip()
    today = datetime.now(MOSCOW).date()
    yesterday = today - timedelta(days=1)
    for dataset, first, last in (
        (Dataset.FINANCE, yesterday - timedelta(days=2), yesterday),
        (Dataset.CASH_FLOW, today - timedelta(days=30), today),
    ):
        try:
            async with app.state.session_factory() as session:
                await sync_dataset(session, account, dataset, first, last)
        except (OzonError, TimeoutError, SQLAlchemyError) as exc:
            logger.warning(
                "Ozon automatic finance sync %s failed (%s)", dataset, type(exc).__name__,
            )

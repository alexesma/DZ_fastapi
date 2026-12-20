"""Свежесть прайсов поставщиков для списка поставщиков."""

from sqlalchemy import func, select
from sqlalchemy.orm import raiseload

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.partner import (
    PriceList,
    PriceListAutoPartAssociation,
    Provider,
    ProviderPriceListConfig,
    ProviderPricelistReview,
)
from dz_fastapi.models.settings import ExecutionTrace

PROBLEM_STATUSES = frozenset({"stale", "error", "review", "empty"})


def config_status(*, last_date, today, max_days, override, review, error) -> str:
    if review:
        return "review"
    if error:
        return "error"
    if last_date is None:
        return "empty"
    threshold = 3 if max_days is None else max_days
    if override or threshold <= 0 or (today - last_date).days <= threshold:
        return "fresh"
    return "stale"


async def config_health(session, config_ids=None) -> dict[int, dict]:
    """Состояние конфигураций без подсчёта позиций. None — все активные."""
    query = (
        select(ProviderPriceListConfig, Provider.email_incoming_price)
        .options(raiseload("*"))
        .join(Provider, Provider.id == ProviderPriceListConfig.provider_id)
    )
    if config_ids is None:
        query = query.where(ProviderPriceListConfig.is_active.is_(True))
    else:
        query = query.where(ProviderPriceListConfig.id.in_(config_ids))
    configs = (await session.execute(query)).all()
    ids = [config.id for config, _ in configs]
    if not ids:
        return {}

    ranked = (
        select(
            PriceList.id, PriceList.provider_config_id, PriceList.date, PriceList.created_at,
            func.row_number().over(
                partition_by=PriceList.provider_config_id,
                order_by=(PriceList.date.desc(), PriceList.id.desc()),
            ).label("rank"),
        )
        .where(PriceList.provider_config_id.in_(ids))
        .subquery()
    )
    pricelists = {}
    for row in (await session.execute(select(ranked).where(ranked.c.rank <= 2))).all():
        pricelists.setdefault(row.provider_config_id, {})[row.rank] = row

    reviews = set(await session.scalars(
        select(ProviderPricelistReview.provider_config_id).where(
            ProviderPricelistReview.provider_config_id.in_(ids),
            ProviderPricelistReview.status.in_(("pending", "queued", "processing")),
        )
    ))
    last_trace = (
        select(
            ExecutionTrace.provider_config_id,
            ExecutionTrace.status,
            ExecutionTrace.started_at,
        )
        .where(
            ExecutionTrace.trace_type == "provider_pricelist",
            ExecutionTrace.provider_config_id.in_(ids),
        )
        .distinct(ExecutionTrace.provider_config_id)
        .order_by(ExecutionTrace.provider_config_id, ExecutionTrace.started_at.desc())
    )
    traces = {row.provider_config_id: row for row in (await session.execute(last_trace)).all()}

    now = now_moscow()
    result = {}
    for config, incoming_email in configs:
        latest = pricelists.get(config.id, {}).get(1)
        previous = pricelists.get(config.id, {}).get(2)
        trace = traces.get(config.id)
        # Ошибка старше загруженного прайса (например, ручной загрузки) уже не важна.
        failed = bool(
            trace and trace.status == "error"
            and not (latest and latest.created_at and latest.created_at > trace.started_at)
        )
        last_date = latest.date if latest else None
        if config.file_url:
            source = "link"
        elif incoming_email or config.name_mail or config.incoming_email_account_id:
            source = "mail"
        else:
            source = "manual"
        result[config.id] = {
            "status": config_status(
                last_date=last_date,
                today=now.date(),
                max_days=config.max_days_without_update,
                override=bool(
                    config.stale_override_until and config.stale_override_until > now
                ),
                review=config.id in reviews,
                error=failed,
            ),
            "last_date": last_date,
            "days_ago": (now.date() - last_date).days if last_date else None,
            "pricelist_id": latest.id if latest else None,
            "previous_pricelist_id": previous.id if previous else None,
            "source": source,
            "min_delivery_day": config.min_delivery_day,
            "max_delivery_day": config.max_delivery_day,
        }
    return result


async def add_position_counts(session, health: dict[int, dict]) -> None:
    ids = [
        item[key]
        for item in health.values()
        for key in ("pricelist_id", "previous_pricelist_id")
        if item[key]
    ]
    association = PriceListAutoPartAssociation
    counts = dict((await session.execute(
        select(association.pricelist_id, func.count())
        .where(association.pricelist_id.in_(ids))
        .group_by(association.pricelist_id)
    )).all()) if ids else {}
    for item in health.values():
        latest = item.pop("pricelist_id")
        previous = item.pop("previous_pricelist_id")
        item["positions"] = counts.get(latest, 0) if latest else None
        item["positions_change"] = (
            counts.get(latest, 0) - counts.get(previous, 0) if latest and previous else None
        )


async def problem_provider_ids(session) -> list[int]:
    """Поставщики, у которых хотя бы одна активная конфигурация не в порядке."""
    health = await config_health(session)
    bad = [key for key, item in health.items() if item["status"] in PROBLEM_STATUSES]
    if not bad:
        return []
    return list(await session.scalars(
        select(ProviderPriceListConfig.provider_id)
        .where(ProviderPriceListConfig.id.in_(bad))
        .distinct()
    ))

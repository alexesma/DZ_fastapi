"""Что не так с системой и на сколько хватит места — для окна мониторинга."""

from datetime import timedelta

from sqlalchemy import func, select, text

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.email_send_log import EmailSendLog
from dz_fastapi.models.settings import ExecutionTrace, SchedulerSetting, SystemMetricSnapshot
from dz_fastapi.services.monitoring import get_system_metrics
from dz_fastapi.services.pricelist_health import config_health

TABLE_SIZES_TRACE = "db_table_sizes"
GIB = 1024**3
FORECAST_DAYS = 30


async def table_stats(session) -> list[dict]:
    rows = await session.execute(text(
        "SELECT s.relname AS table_name, pg_total_relation_size(s.relid) AS size_bytes, "
        "s.n_live_tup AS live_rows, s.n_dead_tup AS dead_rows "
        "FROM pg_stat_user_tables s "
        "WHERE s.schemaname = current_schema() "
        "ORDER BY size_bytes DESC LIMIT 20"
    ))
    return [
        {
            "table": row.table_name,
            "size_bytes": int(row.size_bytes),
            "live_rows": int(row.live_rows or 0),
            "dead_rows": int(row.dead_rows or 0),
        }
        for row in rows
    ]


def growth_per_day(points) -> float | None:
    """Средний прирост в сутки между первой и последней точкой (время, значение)."""
    points = sorted((when, value) for when, value in points if value is not None)
    if len(points) < 2:
        return None
    days = (points[-1][0] - points[0][0]).total_seconds() / 86400
    if days < 3:
        return None
    return (points[-1][1] - points[0][1]) / days


async def capacity(session, system: dict) -> dict:
    snapshots = (await session.scalars(
        select(SystemMetricSnapshot)
        .where(SystemMetricSnapshot.created_at >= now_moscow() - timedelta(days=FORECAST_DAYS))
    )).all()
    db_growth = growth_per_day((item.created_at, item.db_size_bytes) for item in snapshots)
    disk_growth = growth_per_day(
        (item.created_at, item.disk_total_bytes - item.disk_free_bytes)
        for item in snapshots
        if item.disk_total_bytes is not None and item.disk_free_bytes is not None
    )
    free = system.get("disk_free_bytes")
    days_left = None
    # Занятое место скачет: обновления то занимают, то освобождают гигабайты.
    # База растёт ровно, поэтому прогноз не должен быть оптимистичнее её роста.
    rate = max(disk_growth or 0, db_growth or 0)
    if free is not None and rate > 0:
        days_left = int(free / rate)
    return {
        "db_growth_per_day": db_growth,
        "disk_growth_per_day": disk_growth,
        "disk_days_left": days_left,
        "rate_per_day": rate or None,
    }


async def tables_with_growth(session) -> tuple[list[dict], int | None]:
    """Крупнейшие таблицы и их прирост относительно замера до недели назад."""
    tables = await table_stats(session)
    now = now_moscow()
    baseline = await session.scalar(
        select(ExecutionTrace)
        .where(
            ExecutionTrace.trace_type == TABLE_SIZES_TRACE,
            ExecutionTrace.started_at >= now - timedelta(days=8),
            ExecutionTrace.started_at <= now - timedelta(hours=20),
        )
        .order_by(ExecutionTrace.started_at)
        .limit(1)
    )
    sizes = (baseline.details or {}).get("tables", {}) if baseline else {}
    for item in tables:
        before = sizes.get(item["table"])
        item["growth_bytes"] = item["size_bytes"] - before if before is not None else None
    days = max(1, round((now - baseline.started_at).total_seconds() / 86400)) if baseline else None
    return tables, days


async def errors_last_day(session) -> list[dict]:
    traces = (await session.scalars(
        select(ExecutionTrace)
        .where(
            ExecutionTrace.status == "error",
            ExecutionTrace.started_at >= now_moscow() - timedelta(hours=24),
        )
        .order_by(ExecutionTrace.started_at.desc())
        .limit(1000)
    )).all()
    groups = {}
    for trace in traces:
        message = str((trace.details or {}).get("error") or "Причина не записана")[:300]
        group = groups.setdefault(
            (trace.job_name, message),
            {"job": trace.job_name, "error": message, "count": 0, "last_at": trace.started_at},
        )
        group["count"] += 1
    return sorted(groups.values(), key=lambda item: -item["count"])


def disk_problem(system: dict, days_left: int | None) -> dict | None:
    free, total = system.get("disk_free_bytes"), system.get("disk_total_bytes")
    if free is None or not total:
        return None
    critical = free < 5 * GIB or (days_left is not None and days_left < 30)
    if not critical and free / total >= 0.2 and (days_left is None or days_left >= 120):
        return None
    forecast = f", при текущем росте хватит примерно на {days_left} дн." if days_left else ""
    return {
        "level": "critical" if critical else "warning",
        "title": "Заканчивается место на диске",
        "detail": f"Свободно {free / GIB:.1f} ГБ из {total / GIB:.0f} ГБ{forecast}",
    }


async def find_problems(session, system: dict, days_left, tables, errors) -> list[dict]:
    problems = []

    def add(level, title, detail, link=None):
        problems.append({"level": level, "title": title, "detail": detail, "link": link})

    if disk := disk_problem(system, days_left):
        problems.append(disk)
    memory, total_memory = system.get("mem_available_bytes"), system.get("mem_total_bytes")
    if memory is not None and total_memory and memory / total_memory < 0.1:
        add("warning", "Мало свободной памяти", f"Доступно {memory / GIB:.1f} ГБ")

    used, limit = (await session.execute(text(
        "SELECT (SELECT count(*) FROM pg_stat_activity), "
        "(SELECT setting::int FROM pg_settings WHERE name = 'max_connections')"
    ))).one()
    if limit and used / limit > 0.8:
        add("critical", "Заканчиваются подключения к базе", f"Занято {used} из {limit}")
    long_queries = await session.scalar(text(
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
        "AND state <> 'idle' AND xact_start < now() - interval '10 minutes'"
    ))
    if long_queries:
        add("warning", "Долгие запросы к базе", f"Идут дольше 10 минут: {long_queries}")

    if errors:
        total = sum(item["count"] for item in errors)
        add(
            "warning", "Ошибки фоновых задач за сутки",
            f"{total} шт., разных причин: {len(errors)}",
        )

    counts = {}
    for item in (await config_health(session)).values():
        counts[item["status"]] = counts.get(item["status"], 0) + 1
    labels = (
        ("error", "Прайсы поставщиков не загрузились"),
        ("review", "Прайсы ждут проверки"),
        ("stale", "Прайсы поставщиков устарели"),
        ("empty", "Активные конфигурации без прайса"),
    )
    for status, title in labels:
        if counts.get(status):
            add("warning", title, f"Конфигураций: {counts[status]}", "/providers")

    emails = dict((await session.execute(
        select(EmailSendLog.status, func.count())
        .where(
            EmailSendLog.created_at >= now_moscow() - timedelta(hours=24),
            EmailSendLog.status != "sent",
        )
        .group_by(EmailSendLog.status)
    )).all())
    if emails.get("failed"):
        add("critical", "Письма не отправились", f"За сутки: {emails['failed']}")
    if emails.get("retry"):
        add("warning", "Письма ждут повторной отправки", f"Штук: {emails['retry']}")

    week_ago = now_moscow() - timedelta(days=8)
    silent = (await session.scalars(
        select(SchedulerSetting.key).where(
            SchedulerSetting.enabled.is_(True),
            SchedulerSetting.last_run_at < week_ago,
        )
    )).all()
    if silent:
        add("warning", "Задачи по расписанию давно не выполнялись", ", ".join(sorted(silent)))

    bloated = [
        item["table"] for item in tables
        if item["dead_rows"] > 100_000 and item["dead_rows"] > item["live_rows"] * 0.2
    ]
    if bloated:
        add("warning", "В таблицах много удалённых строк", ", ".join(bloated))

    problems.sort(key=lambda item: item["level"] != "critical")
    return problems


async def get_health(session, app) -> dict:
    system = get_system_metrics(app)
    forecast = await capacity(session, system)
    tables, growth_days = await tables_with_growth(session)
    errors = await errors_last_day(session)
    return {
        "problems": await find_problems(
            session, system, forecast["disk_days_left"], tables, errors
        ),
        "capacity": forecast,
        "tables": tables,
        "tables_growth_days": growth_days,
        "errors": errors,
    }

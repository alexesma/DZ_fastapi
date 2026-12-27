from __future__ import annotations

import logging
import statistics
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.partner import CustomerOrder, SupplierOrder

logger = logging.getLogger("dz_fastapi")

# History window for computing order arrival patterns
HISTORY_WEEKS = 4

# Window boundaries: mean ± half_window (clamped)
MIN_HALF_WINDOW_MINUTES = 20  # at minimum ±20 min
MAX_HALF_WINDOW_MINUTES = 60  # at most ±60 min

# Minimum gap between two order clusters to treat as separate windows
TWO_WINDOW_MIN_GAP_MINUTES = 150  # 2.5 hours

# Supplier response expected window
RESPONSE_WINDOW_START_MINUTES = 40  # start checking after 40 min
RESPONSE_WINDOW_END_MINUTES = 120  # stop checking after 2 hours

# Outside all windows → reduce polling to this interval (seconds)
OUTSIDE_WINDOW_SLOW_SECONDS = 20 * 60  # 20 minutes

# Контроль заказов оптовых клиентов
WATCH_WEEKS = 8
WATCH_MIN_DAYS = 6  # меньше заказов — не о чем судить
WATCH_SHARE = 0.6  # заказывал в этот день недели не реже 6 раз из 10
WATCH_GRACE_MINUTES = 30
WATCH_SILENT_DAYS = 2  # пропущено ожидаемых дней подряд
MOSCOW = ZoneInfo("Europe/Moscow")

# After window ends: keep intensive polling for this long (seconds)
GRACE_PERIOD_SECONDS = 60 * 60  # 1 hour grace period after missed window


@dataclass
class CustomerWindowInfo:
    customer_id: int
    customer_name: str
    weekday: int  # 0=Mon … 6=Sun
    window_start: time
    window_end: time
    sample_count: int  # historical orders in this sub-window
    expected_order_count: int  # typical orders per day in this window
    window_index: int = 0  # 0 = only/morning, 1 = evening
    split_minute: float | None = None
    # minute-of-day divider for 2-window customers


@dataclass
class MissingResponseAlert:
    provider_id: int
    provider_name: str
    supplier_order_id: int
    sent_at: datetime
    window_ended_at: datetime


def _try_split_two_windows(values: list[float]) -> float | None:
    """
    If the order times show two distinct clusters separated by at least
    TWO_WINDOW_MIN_GAP_MINUTES, return the midpoint minute between them.
    Both clusters must have at least 2 samples. Returns None otherwise.
    """
    if len(values) < 4:
        return None
    sorted_vals = sorted(values)
    max_gap = 0.0
    gap_after_idx = -1
    for i in range(len(sorted_vals) - 1):
        gap = sorted_vals[i + 1] - sorted_vals[i]
        if gap > max_gap:
            max_gap = gap
            gap_after_idx = i
    if max_gap < TWO_WINDOW_MIN_GAP_MINUTES:
        return None
    # Ensure both sides have at least 2 samples
    if gap_after_idx < 1 or gap_after_idx >= len(sorted_vals) - 2:
        return None
    return (sorted_vals[gap_after_idx] + sorted_vals[gap_after_idx + 1]) / 2.0


def _build_window(
    customer_id: int,
    customer_name: str,
    weekday: int,
    entries: list[tuple[float, date]],
    window_index: int,
    split_minute: float | None,
) -> CustomerWindowInfo | None:
    """Build a CustomerWindowInfo from a list of (minutes, date) entries."""
    if len(entries) < 2:
        return None
    values = [m for m, _ in entries]
    distinct_days = len({d for _, d in entries})
    if distinct_days < 2:
        return None

    expected_count = max(1, round(len(values) / distinct_days))
    mean_m = statistics.mean(values)
    try:
        std_m = statistics.stdev(values)
    except statistics.StatisticsError:
        std_m = 30.0

    half = max(min(std_m, MAX_HALF_WINDOW_MINUTES), MIN_HALF_WINDOW_MINUTES)
    start_m = max(0, int(mean_m - half))
    end_m = min(23 * 60 + 59, int(mean_m + half))

    return CustomerWindowInfo(
        customer_id=customer_id,
        customer_name=customer_name,
        weekday=weekday,
        window_start=time(start_m // 60, start_m % 60),
        window_end=time(end_m // 60, end_m % 60),
        sample_count=len(values),
        expected_order_count=expected_count,
        window_index=window_index,
        split_minute=split_minute,
    )


async def compute_customer_order_windows(
    session: AsyncSession,
) -> list[CustomerWindowInfo]:
    """
    Compute expected arrival time windows for customer orders.

    For each (customer_id, weekday) pair:
    - Detects whether the customer has 1 or 2 daily order sessions by looking
      for a gap of ≥ TWO_WINDOW_MIN_GAP_MINUTES between clusters.
    - If 2 clusters: returns two windows (morning + evening), each with
      window_index 0 / 1 and a shared split_minute boundary.
    - If 1 cluster: returns one window (window_index=0, split_minute=None).
    """
    from dz_fastapi.models.partner import Customer

    cutoff = now_moscow() - timedelta(weeks=HISTORY_WEEKS)

    rows = (
        await session.execute(
            select(
                CustomerOrder.customer_id,
                CustomerOrder.received_at,
            ).where(
                CustomerOrder.received_at.is_not(None),
                CustomerOrder.received_at >= cutoff,
                CustomerOrder.customer_id.is_not(None),
            )
        )
    ).all()

    if not rows:
        return []

    customer_ids = {r.customer_id for r in rows}
    customer_names: dict[int, str] = {}
    if customer_ids:
        name_rows = (
            await session.execute(
                select(Customer.id, Customer.name).where(
                    Customer.id.in_(customer_ids)
                )
            )
        ).all()
        customer_names = {r.id: r.name for r in name_rows}

    # Group (customer_id, weekday) → list of (minutes_since_midnight, date)
    entries_by_group: dict[tuple[int, int], list[tuple[float, date]]] = (
        defaultdict(list)
    )
    for r in rows:
        if not r.customer_id or not r.received_at:
            continue
        received = _local(r.received_at)
        key = (r.customer_id, received.weekday())
        entries_by_group[key].append(
            (float(received.hour * 60 + received.minute), received.date())
        )

    windows: list[CustomerWindowInfo] = []
    for (customer_id, weekday), entries in entries_by_group.items():
        values = [m for m, _ in entries]
        name = customer_names.get(customer_id, f"Customer #{customer_id}")

        split_m = _try_split_two_windows(values)

        if split_m is not None:
            # Two-window customer: split entries by the gap midpoint
            morning_entries = [(m, d) for m, d in entries if m <= split_m]
            evening_entries = [(m, d) for m, d in entries if m > split_m]

            w0 = _build_window(
                customer_id, name, weekday, morning_entries, 0, split_m
            )
            w1 = _build_window(
                customer_id, name, weekday, evening_entries, 1, split_m
            )

            # Only use the 2-window split if BOTH clusters qualify
            if w0 is not None and w1 is not None:
                windows.append(w0)
                windows.append(w1)
                continue
            # Fall through to single-window if one cluster is too thin

        # Single window
        w = _build_window(customer_id, name, weekday, entries, 0, None)
        if w is not None:
            windows.append(w)

    return windows


async def _count_orders_in_window(
    session: AsyncSession,
    *,
    customer_id: int,
    window_start_dt: datetime,
    window_end_dt: datetime,
) -> int:
    """Count orders received by a customer within ±1h of the given window."""
    stmt = select(func.count(CustomerOrder.id)).where(
        CustomerOrder.customer_id == customer_id,
        CustomerOrder.received_at >= window_start_dt - timedelta(hours=1),
        CustomerOrder.received_at <= window_end_dt + timedelta(hours=1),
    )
    result = await session.execute(stmt)
    return result.scalar_one() or 0


async def is_in_any_order_window(session: AsyncSession) -> bool:
    """
    Returns True if aggressive polling should be active.
    """
    now = now_moscow()
    weekday = now.weekday()
    current_t = now.time().replace(second=0, microsecond=0)
    today = now.date()
    tz = now.tzinfo

    windows = await compute_customer_order_windows(session)
    for w in windows:
        if w.weekday != weekday:
            continue
        if w.window_start <= current_t <= w.window_end:
            return True
        window_end_dt = datetime.combine(today, w.window_end).replace(
            tzinfo=tz
        )
        if now <= window_end_dt:
            continue
        elapsed = (now - window_end_dt).total_seconds()
        if elapsed > GRACE_PERIOD_SECONDS:
            continue
        window_start_dt = datetime.combine(today, w.window_start).replace(
            tzinfo=tz
        )
        received = await _count_orders_in_window(
            session,
            customer_id=w.customer_id,
            window_start_dt=window_start_dt,
            window_end_dt=window_end_dt,
        )
        if received < w.expected_order_count:
            return True

    return False


def _local(moment: datetime) -> datetime:
    return moment.astimezone(MOSCOW) if moment.tzinfo else moment


def _clock(minute: int) -> str:
    return f"{minute // 60:02d}:{minute % 60:02d}"


def build_order_watch(
    orders: dict[int, list[datetime]],
    names: dict[int, str],
    holiday_set: set[date],
    now: datetime,
) -> list[dict]:
    """Кто из регулярных клиентов должен был прислать заказ и не прислал.

    Клиент ждётся в этот день недели, если заказывал в него не реже чем в
    WATCH_SHARE случаев; праздники не считаются ни ожиданием, ни пропуском.
    Крайний срок — время, к которому он обычно уже присылает первый заказ.
    """
    today = now.date()
    now_minute = now.hour * 60 + now.minute
    result = []
    for customer_id, moments in orders.items():
        first: dict[date, int] = {}
        for moment in sorted(_local(value) for value in moments):
            first.setdefault(moment.date(), moment.hour * 60 + moment.minute)
        past = sorted(day for day in first if day < today)
        if len(past) < WATCH_MIN_DAYS:
            continue
        history = [
            past[0] + timedelta(days=offset)
            for offset in range((today - past[0]).days)
        ]
        working = [day for day in history if day not in holiday_set]
        shares = {}
        for weekday in range(7):
            days = [day for day in working if day.weekday() == weekday][-8:]
            if len(days) >= 3:
                shares[weekday] = sum(day in first for day in days) / len(days)
        usual = {weekday for weekday, share in shares.items() if share >= WATCH_SHARE}
        if not usual:
            continue

        missed = 0  # сколько ожидаемых дней подряд прошло без заказа
        for day in reversed(working):
            if day in first:
                break
            missed += day.weekday() in usual
        expected_today = today.weekday() in usual and today not in holiday_set

        same = [first[day] for day in past if day.weekday() == today.weekday()]
        minutes = sorted(same if len(same) >= 4 else (first[day] for day in past))
        deadline = min(
            minutes[int(0.9 * (len(minutes) - 1))] + WATCH_GRACE_MINUTES, 23 * 60 + 59
        )

        if today in first:
            status = "received"
        elif missed >= WATCH_SILENT_DAYS:
            status = "silent"
        elif not expected_today:
            continue
        elif now_minute <= deadline:
            status = "waiting"
        else:
            status = "late"
        result.append({
            "customer_id": customer_id,
            "customer_name": names.get(customer_id, f"Клиент #{customer_id}"),
            "status": status,
            "usual_time": _clock(minutes[len(minutes) // 2]),
            "deadline": _clock(deadline),
            "share": round(shares.get(today.weekday(), 0) * 100),
            "missed_days": missed,
            "orders_per_week": round(len(past) / max(1, len(history) / 7), 1),
            "received_at": _clock(first[today]) if today in first else None,
            "last_order_date": past[-1].isoformat(),
        })
    order = {"silent": 0, "late": 1, "waiting": 2, "received": 3}
    result.sort(key=lambda row: (
        order[row["status"]], -row["orders_per_week"], row["customer_name"]
    ))
    return result


async def get_order_watch(session: AsyncSession) -> dict:
    """Контроль заказов оптовых клиентов на сегодня.

    Маркетплейсы, розница и бартер не участвуют: их заказы не по расписанию.
    """
    from dz_fastapi.models.barter import BarterAccount
    from dz_fastapi.models.partner import TYPE_PRICES, Customer
    from dz_fastapi.services.holidays import get_effective_holiday_set

    now = _local(now_moscow())
    since = now - timedelta(weeks=WATCH_WEEKS)
    marketplaces = (
        select(CustomerOrder.customer_id)
        .where(func.lower(CustomerOrder.external_source).in_(("ozon", "yandex")))
        .distinct()
    )
    rows = (await session.execute(
        select(CustomerOrder.customer_id, CustomerOrder.received_at, Customer.name)
        .join(Customer, Customer.id == CustomerOrder.customer_id)
        .where(
            CustomerOrder.received_at >= since,
            CustomerOrder.deleted_at.is_(None),
            Customer.type_prices == TYPE_PRICES.WHOLESALE,
            Customer.id.not_in(marketplaces),
            Customer.id.not_in(select(BarterAccount.customer_id)),
        )
    )).all()
    orders: dict[int, list[datetime]] = defaultdict(list)
    names = {}
    for customer_id, received_at, name in rows:
        orders[customer_id].append(received_at)
        names[customer_id] = name
    holiday_set = await get_effective_holiday_set(session, {since.year, now.year})
    today = now.date()
    return {
        "generated_at": now.isoformat(),
        "non_working_day": today.weekday() >= 5 or today in holiday_set,
        "holiday": today in holiday_set,
        "customers": build_order_watch(orders, names, holiday_set, now),
    }


async def get_active_supplier_response_provider_ids(
    session: AsyncSession,
) -> list[int]:
    """
    Returns provider_ids for which we currently expect an email response.
    Criteria: SupplierOrder sent between 40 min and 2 h ago, no response yet.
    """
    now = now_moscow()
    window_start = now - timedelta(minutes=RESPONSE_WINDOW_END_MINUTES)
    window_end = now - timedelta(minutes=RESPONSE_WINDOW_START_MINUTES)

    stmt = (
        select(SupplierOrder.provider_id)
        .where(
            SupplierOrder.sent_at.is_not(None),
            SupplierOrder.sent_at >= window_start,
            SupplierOrder.sent_at <= window_end,
            SupplierOrder.response_status_raw.is_(None),
        )
        .distinct()
    )
    return list((await session.execute(stmt)).scalars().all())


async def get_overdue_supplier_responses(
    session: AsyncSession,
) -> list[MissingResponseAlert]:
    """
    Find SupplierOrders where the 2-hour response window has expired
    without any response being recorded.
    Looks back at most 24 hours to avoid flooding old data.
    """
    from dz_fastapi.models.partner import Provider

    now = now_moscow()
    deadline = now - timedelta(minutes=RESPONSE_WINDOW_END_MINUTES)
    lookback = deadline - timedelta(hours=22)

    stmt = (
        select(SupplierOrder, Provider)
        .join(Provider, Provider.id == SupplierOrder.provider_id)
        .where(
            SupplierOrder.sent_at.is_not(None),
            SupplierOrder.sent_at <= deadline,
            SupplierOrder.sent_at >= lookback,
            SupplierOrder.response_status_raw.is_(None),
        )
    )
    rows = (await session.execute(stmt)).all()
    alerts: list[MissingResponseAlert] = []
    for order, provider in rows:
        alerts.append(
            MissingResponseAlert(
                provider_id=provider.id,
                provider_name=provider.name,
                supplier_order_id=order.id,
                sent_at=order.sent_at,
                window_ended_at=order.sent_at
                + timedelta(minutes=RESPONSE_WINDOW_END_MINUTES),
            )
        )
    return alerts

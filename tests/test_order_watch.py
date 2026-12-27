from datetime import date, datetime, timedelta, timezone

import pytest

from dz_fastapi.services.order_timing import MOSCOW, build_order_watch, get_order_watch


def _daily(start: date, end: date, hour_utc: int = 6, skip=()):
    day, moments = start, []
    while day <= end:
        if day.weekday() < 5 and day not in skip:
            moments.append(datetime(day.year, day.month, day.day, hour_utc,
                                    tzinfo=timezone.utc))
        day += timedelta(days=1)
    return moments


def _watch(moments, now, holidays=frozenset()):
    return build_order_watch({1: moments}, {1: "Клиент"}, set(holidays), now)


def test_late_only_after_the_usual_moscow_time():
    orders = _daily(date(2026, 10, 5), date(2026, 11, 3))
    [row] = _watch(orders, datetime(2026, 11, 4, 9, 15, tzinfo=MOSCOW))
    assert (row["status"], row["usual_time"], row["deadline"]) == ("waiting", "09:00", "09:30")
    [row] = _watch(orders, datetime(2026, 11, 4, 9, 45, tzinfo=MOSCOW))
    assert row["status"] == "late"


def test_weekends_and_holidays_are_not_misses():
    orders = _daily(date(2026, 10, 5), date(2026, 11, 3), skip={date(2026, 11, 4)})
    assert _watch(orders, datetime(2026, 11, 4, 18, 0, tzinfo=MOSCOW),
                  {date(2026, 11, 4)}) == []
    [row] = _watch(orders, datetime(2026, 11, 5, 8, 0, tzinfo=MOSCOW), {date(2026, 11, 4)})
    assert (row["status"], row["missed_days"]) == ("waiting", 0)


def test_silent_customer_is_reported_first():
    orders = _daily(date(2026, 10, 5), date(2026, 10, 30))
    [row] = _watch(orders, datetime(2026, 11, 4, 8, 0, tzinfo=MOSCOW))
    assert row["status"] == "silent" and row["missed_days"] == 2


def test_irregular_customer_is_not_watched():
    orders = _daily(date(2026, 10, 5), date(2026, 10, 9))
    assert _watch(orders, datetime(2026, 11, 4, 18, 0, tzinfo=MOSCOW)) == []


@pytest.mark.asyncio
async def test_watch_reads_wholesale_orders(test_session, created_customers):
    assert (await get_order_watch(test_session))["customers"] == []

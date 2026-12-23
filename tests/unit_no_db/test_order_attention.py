from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from zoneinfo import ZoneInfo

import pytest

from dz_fastapi.services.order_attention import _age_hours, collect_order_attention

MSK = ZoneInfo("Europe/Moscow")


def test_age_hours_handles_naive_and_missing_values():
    now = datetime(2026, 12, 13, 12, 0, tzinfo=MSK)
    assert _age_hours(None, now) is None
    assert _age_hours(datetime(2026, 12, 12, 9, 0), now) == 27


@pytest.mark.asyncio
async def test_collect_attention_groups_each_problem():
    now = datetime(2026, 12, 13, 12, 0, tzinfo=MSK)
    failed = SimpleNamespace(
        id=1, provider_id=5, send_attempts=3, last_send_error="smtp down",
        created_at=datetime(2026, 12, 12, 8, 0, tzinfo=MSK), sent_at=None,
    )
    waiting = SimpleNamespace(
        id=2, provider_id=6, send_attempts=1, last_send_error=None,
        created_at=None, sent_at=datetime(2026, 12, 11, 12, 0, tzinfo=MSK),
    )
    results = [
        [(failed, "AUTO-GA")],
        [],
        [(waiting, "FKT")],
        [(7, "Stub Co", 4)],
        [(10, "A-1", "bounced")],
        [(SimpleNamespace(
            oem_number="X1", brand_name="TOYOTA", price=100, response_price=110,
        ), 2, "FKT", 105, 110), (SimpleNamespace(
            oem_number="Y2", brand_name="TOYOTA", price=100, response_price=70,
        ), 2, "FKT", 105, 70)],
    ]
    session = SimpleNamespace(execute=AsyncMock(side_effect=[
        SimpleNamespace(all=lambda rows=rows: rows) for rows in results
    ]))

    data = await collect_order_attention(session, now=now)

    assert data["supplier_orders_failed"]["count"] == 1
    assert data["supplier_orders_failed"]["items"][0]["error"] == "smtp down"
    assert data["supplier_orders_unsent"]["count"] == 0
    assert data["supplier_orders_no_response"]["items"][0]["age_hours"] == 48
    changed = data["supplier_price_changed"]
    assert changed["count"] == 1
    assert changed["above_customer_price"] == 1
    assert changed["items"][0]["change_pct"] == 10.0
    assert data["supplier_price_decreased"]["count"] == 1
    assert data["providers_on_stub"]["items"][0]["orders"] == 4
    assert data["customer_replies_failed"]["items"][0]["order_number"] == "A-1"

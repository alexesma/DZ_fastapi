from datetime import timedelta

import pytest

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.relay import RelayHeartbeat
from dz_fastapi.services.relay_health import check_email_relay_health


@pytest.mark.asyncio
async def test_silent_relay_is_reported_with_empty_queue(test_session):
    seen_at = now_moscow() - timedelta(hours=1)
    test_session.add(
        RelayHeartbeat(worker_id="office-pc", last_seen_at=seen_at, created_at=seen_at)
    )
    await test_session.commit()

    result = await check_email_relay_health(test_session)

    assert result["status"] == "offline"
    assert result["pending_count"] == 0

from datetime import timedelta

import pytest

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.one_c import OneCEnterpriseConfig, OneCExchangeEvent
from dz_fastapi.services.one_c_control import control_summary
from dz_fastapi.services.one_c_exchange_health import exchange_health


def _event(entity_id, **values):
    return OneCExchangeEvent(
        entity_type="shipment",
        entity_id=entity_id,
        event_type="posted",
        idempotency_key=f"control:{entity_id}:{values.get('payload_version', 1)}",
        payload={"document_number": str(entity_id)},
        **values,
    )


@pytest.mark.asyncio
async def test_control_lists_only_what_needs_a_person(test_session):
    now = now_moscow()
    long_ago = now - timedelta(hours=3)
    sent = dict(ed_message_no=5, ed_sent_at=long_ago, ed_transport_confirmed_at=long_ago)
    test_session.add_all([
        _event(1, ed_last_error="не задан основной договор для УНФ"),
        _event(2, ed_last_error="УНФ не провела", ed_unf_posted=False, **sent),
        _event(3, **sent),
        _event(4),
        _event(5, ed_unf_posted=True, **{**sent, "ed_sent_at": now}),
        # старый документ: перепроверен сегодня, но в сегодняшние не входит
        _event(7, ed_unf_posted=True, ed_unf_received_at=now, created_at=now - timedelta(days=2),
               **{**sent, "ed_sent_at": now - timedelta(days=2)}),
        # уже проведён, ждёт только сверки
        _event(8, ed_unf_posted=True, ed_unf_ref="ref-8", created_at=now - timedelta(days=2)),
        _event(6, ed_excluded_at=now, ed_exclusion_reason="заведён вручную"),
    ])
    await test_session.flush()

    result = await control_summary(test_session)

    problems = {row["entity_id"]: row for row in result["problems"]}
    assert set(problems) == {1, 2, 3}
    assert problems[1]["category"] == "contract"
    assert problems[1]["actions"] == ["retry", "exclude"]
    assert problems[2]["actions"] == ["resend", "exclude"]
    assert problems[3]["category"] == "unconfirmed"
    assert [row["entity_id"] for row in result["waiting"]] == [4]
    assert result["counts"] == {
        "problems": 3, "waiting": 1, "rechecking": 1, "done_today": 1, "excluded": 1,
    }


@pytest.mark.asyncio
async def test_requeued_old_documents_do_not_look_like_a_stall(test_session):
    long_ago = now_moscow() - timedelta(days=21)
    test_session.add(OneCEnterpriseConfig(
        id=1, enabled=True, send_shipments=True, first_event_id=1,
    ))
    requeued = _event(20, created_at=long_ago)
    requeued.payload = {"unf_revision": True}
    test_session.add(requeued)
    await test_session.flush()

    health = await exchange_health(test_session, {})

    assert health["waiting_events"] == 1
    assert health["stalled"] is False

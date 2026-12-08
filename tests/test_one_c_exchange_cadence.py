from datetime import datetime, timedelta, timezone

from dz_fastapi.models.one_c import OneCExchangeEvent, OneCExchangeEventStatus
from dz_fastapi.services.one_c_enterprise_data_export import event_document_ref
from dz_fastapi.services.one_c_exchange_cadence import exchange_cadence, summarize_cadence

BASE = datetime(2026, 12, 7, 9, 0, tzinfo=timezone.utc)


def _messages(*offsets):
    return [{"confirmed_at": BASE + timedelta(minutes=m)} for m in offsets]


def test_regular_schedule_is_recognised():
    summary = summarize_cadence(_messages(0, 15, 30, 45, 60), expected_minutes=15)
    assert summary["median_gap_minutes"] == 15
    assert summary["on_schedule_share"] == 1.0


def test_skipped_intervals_do_not_count_as_on_schedule():
    summary = summarize_cadence(_messages(0, 30, 45, 105), expected_minutes=15)
    assert summary["on_schedule_share"] == 0.33
    assert summary["longest_gap_minutes"] == 60


def test_manual_runs_do_not_look_like_a_schedule():
    summary = summarize_cadence(_messages(0, 4, 47, 51), expected_minutes=15)
    assert summary["on_schedule_share"] < 0.5
    assert summary["longest_gap_minutes"] == 43


def test_missing_confirmation_is_counted():
    messages = _messages(0, 15) + [{"confirmed_at": None}]
    summary = summarize_cadence(messages, expected_minutes=15)
    assert summary["messages"] == 3 and summary["unconfirmed"] == 1


async def test_cadence_groups_documents_by_message(test_session):
    from dz_fastapi.core.time import now_moscow

    now = now_moscow()
    for index in range(3):
        test_session.add(
            OneCExchangeEvent(
                entity_type="supplier_receipt",
                entity_id=index,
                event_type="posted",
                payload={},
                idempotency_key=f"cadence:{index}",
                status=OneCExchangeEventStatus.PENDING,
                ed_message_no=1 if index < 2 else 2,
                ed_sent_at=now - timedelta(minutes=30),
                ed_transport_confirmed_at=now - timedelta(minutes=20) if index < 2 else None,
            )
        )
    await test_session.flush()
    report = await exchange_cadence(test_session, days=1)
    by_no = {m["message_no"]: m for m in report["messages"]}
    assert by_no[1]["documents"] == 2 and by_no[1]["read_after_minutes"] == 10
    assert by_no[2]["confirmed_at"] is None
    assert report["summary"]["unconfirmed"] == 1


def test_retry_after_error_reuses_the_same_unf_document_reference():
    first = event_document_ref("shipment", 77, {})
    again = event_document_ref("shipment", 77, {})
    assert first == again
    assert first != event_document_ref("shipment", 78, {})

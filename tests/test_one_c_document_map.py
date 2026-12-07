from datetime import timedelta

import pytest

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.one_c import OneCExchangeEvent, OneCExchangeEventStatus
from dz_fastapi.services.one_c_document_map import STAGES, build_document_map


def _event(index: int, entity_type: str = "supplier_receipt", **fields) -> OneCExchangeEvent:
    return OneCExchangeEvent(
        entity_type=entity_type,
        entity_id=index,
        event_type="posted",
        payload={},
        idempotency_key=f"map-test:{entity_type}:{index}",
        status=OneCExchangeEventStatus.PENDING,
        **fields,
    )


@pytest.mark.asyncio
async def test_stages_are_counted_separately_and_by_latest_event(test_session):
    now = now_moscow()
    sent = dict(ed_message_no=1, ed_sent_at=now)
    read = dict(sent, ed_transport_confirmed_at=now)
    events = [
        _event(1),
        _event(2, ed_last_error="нет цены"),
        _event(3, ed_excluded_at=now),
        _event(4, **sent),
        _event(5, **read),
        _event(6, **read, ed_unf_number="НФ-1", ed_unf_received_at=now),
        _event(7, **read, ed_unf_number="НФ-2", ed_unf_received_at=now, ed_unf_posted=True),
        _event(8, **read, ed_unf_received_at=now, ed_unf_posted=False),
    ]
    stale = _event(7, **sent)
    stale.event_type = "cancelled"
    stale.idempotency_key = "map-test:receipt:7:old"
    stale.created_at = now - timedelta(days=1)
    # Старое событие вставлено первым: у документа считается последнее по id.
    test_session.add(stale)
    await test_session.flush()
    test_session.add_all(events)
    await test_session.flush()

    result = await build_document_map(test_session)
    receipt = next(item for item in result["items"] if item["key"] == "supplier_receipt")
    assert receipt["stages"]["queued"] == 1
    assert receipt["stages"]["error"] == 1
    assert receipt["stages"]["quarantine"] == 1
    assert receipt["stages"]["sent"] == 1
    assert receipt["stages"]["read"] == 1
    assert receipt["stages"]["created"] == 1
    assert receipt["stages"]["posted"] == 1
    assert receipt["stages"]["unposted"] == 1
    assert set(receipt["stages"]) == set(STAGES)


@pytest.mark.asyncio
async def test_unsupported_documents_are_flagged_not_exportable(test_session):
    result = await build_document_map(test_session)
    by_key = {item["key"]: item for item in result["items"]}
    assert by_key["shipment_correction"]["exportable"] is False
    assert by_key["supplier_receipt_correction"]["exportable"] is False
    assert by_key["shipment"]["exportable"] is True


def test_event_stage_keeps_delivered_created_posted_separate():
    from dz_fastapi.services.one_c_document_map import event_stage

    now = now_moscow()
    read = _event(1, ed_message_no=3, ed_transport_confirmed_at=now)
    stage = event_stage(read)
    assert stage["delivered"] is True
    assert stage["created"] is None and stage["posted"] is None

    answered = _event(2, ed_message_no=3, ed_transport_confirmed_at=now, ed_unf_received_at=now)
    answered.ed_unf_posted = True
    stage = event_stage(answered)
    assert (stage["created"], stage["posted"]) == (True, True)

    unsent = event_stage(_event(3))
    assert (unsent["delivered"], unsent["created"], unsent["posted"]) == (False, False, False)

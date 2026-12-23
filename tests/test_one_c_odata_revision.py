from uuid import uuid4

import pytest

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.inventory import ShipmentDocument, ShipmentDocumentStatus, SyncStatus
from dz_fastapi.models.one_c import OneCExchangeEvent
from dz_fastapi.services import one_c_enterprise_dispatch as dispatch
from dz_fastapi.services import one_c_odata_revision as revision
from dz_fastapi.services.one_c_enterprise_data_export import event_document_ref

TOKEN = "test-token-" * 4
HEADERS = {"X-One-C-Bridge-Token": TOKEN}
PATH = "/1c/odata-bridge"


@pytest.fixture
def enabled(monkeypatch):
    monkeypatch.setenv("ONE_C_ODATA_BRIDGE_TOKEN", TOKEN)
    monkeypatch.setenv("ONE_C_ODATA_REVISIONS", "true")


def sent_event(entity_type, entity_id, event_type="posted", key="1", **values):
    now = now_moscow()
    defaults = {"ed_message_no": 7, "ed_sent_at": now, "ed_transport_confirmed_at": now}
    return OneCExchangeEvent(
        entity_type=entity_type, entity_id=entity_id, event_type=event_type,
        idempotency_key=f"revision:{entity_type}:{entity_id}:{key}",
        payload={"document_id": entity_id}, **{**defaults, **values},
    )


def queued_event(entity_type, entity_id, event_type, key="2"):
    return sent_event(entity_type, entity_id, event_type, key, ed_message_no=None,
                      ed_sent_at=None, ed_transport_confirmed_at=None)


async def jobs(client):
    return (await client.get(f"{PATH}/revision-jobs", headers=HEADERS)).json()["items"]


def stub_payload(monkeypatch, items):
    async def current(session, event, **kwargs):
        return {"document_id": event.entity_id, "items": items}

    async def company(*args):
        return {}

    async def company_id(*args):
        return None

    async def same(session, payload, company):
        return payload

    monkeypatch.setattr(dispatch, "_company", company)
    monkeypatch.setattr(dispatch, "event_company_id", company_id)
    monkeypatch.setattr(dispatch, "_current_payload", current)
    monkeypatch.setattr(revision, "resolve_payload_catalogs", same)
    monkeypatch.setattr(revision, "check_payload", lambda *args: [])
    monkeypatch.setattr(revision, "event_body_objects", lambda *args: [])
    monkeypatch.setattr(revision, "expected_from_objects", lambda objects: {"posted": True})


@pytest.mark.asyncio
async def test_cancellation_of_loaded_document_goes_through_odata(
    async_client, test_session, created_customers, enabled
):
    shipment = ShipmentDocument(
        doc_number="DZ-1", doc_date=now_moscow(), status=ShipmentDocumentStatus.DRAFT,
        customer_id=created_customers[0].id, sync_status=SyncStatus.PENDING,
    )
    test_session.add(shipment)
    await test_session.flush()
    posted = sent_event("shipment", shipment.id)
    test_session.add(posted)
    await test_session.flush()
    cancelled = queued_event("shipment", shipment.id, "cancelled")
    never_sent = queued_event("shipment", shipment.id + 1000, "cancelled", "3")
    test_session.add_all([cancelled, never_sent])
    await test_session.commit()

    # EnterpriseData keeps only documents that UNF does not have yet.
    ordinary = (await test_session.scalars(revision.select(OneCExchangeEvent.id).where(
        OneCExchangeEvent.ed_message_no.is_(None), ~revision.revision_filter(),
    ))).all()
    assert ordinary == [never_sent.id]

    [job] = await jobs(async_client)
    ref = event_document_ref("shipment", shipment.id, cancelled.payload)
    assert job == {"event_id": cancelled.id, "kind": "cancel", "ref": ref,
                   "collection": "Document_РасходнаяНакладная"}
    result = {"event_id": cancelled.id, "ref": ref, "number": "DZ000000001",
              "date": "2026-12-23T12:00:00", "posted": False, "done": True}
    response = await async_client.post(f"{PATH}/revision-result", headers=HEADERS, json=result)
    assert response.json() == {"applied": True}
    await test_session.refresh(cancelled)
    await test_session.refresh(shipment)
    assert cancelled.ed_message_no == 0 and cancelled.ed_unf_posted is False
    assert shipment.sync_status == SyncStatus.SYNCED
    assert await jobs(async_client) == []


@pytest.mark.asyncio
async def test_changed_order_is_resent_as_odata_update(
    async_client, test_session, enabled, monkeypatch
):
    event = sent_event("customer_order", 526)
    test_session.add(event)
    await test_session.commit()
    stub_payload(monkeypatch, [{"autopart": {"_odata_ref": "product"}, "quantity": 3,
                                "price": "61", "vat_rate": "22"}])
    monkeypatch.setattr(dispatch, "get_exchange_status",
                        lambda: {"peer_confirmed_our_no": 7})

    result = await dispatch.resend_unread_event(test_session, event.id, as_new_message=True)
    assert result["revision_event_id"] == event.id
    # The old FTP file that UNF already read must not reclaim the queued event.
    await dispatch.reconcile_transport(test_session, {"last_confirmed_body": None})
    await test_session.commit()

    [job] = await jobs(async_client)
    assert job["kind"] == "update" and job["collection"] == "Document_ЗаказПокупателя"
    assert job["lines"] == [{"product": "product", "quantity": 3.0, "price": 61.0,
                             "amount": 183.0, "vat_rate": 22.0}]
    failure = {"event_id": event.id, "ref": job["ref"], "number": "DZ000000526",
               "date": "2026-12-23T12:00:00", "posted": False, "error": "Период закрыт"}
    response = await async_client.post(f"{PATH}/revision-result", headers=HEADERS, json=failure)
    assert response.json() == {"applied": True}
    await test_session.refresh(event)
    assert event.ed_message_no is None and "Период закрыт" in event.ed_last_error
    assert await jobs(async_client) == []
    rechecked = await dispatch.recheck_enterprise_preparation_errors(
        test_session, apply=True, entity_types=["customer_order"]
    )
    assert rechecked["checked"] == 0


@pytest.mark.asyncio
async def test_revision_waits_until_unf_reads_the_earlier_file(
    async_client, test_session, enabled
):
    posted = sent_event("supplier_order", 5, ed_transport_confirmed_at=None)
    test_session.add(posted)
    await test_session.flush()
    test_session.add(queued_event("supplier_order", 5, "cancelled"))
    await test_session.commit()
    assert await jobs(async_client) == []


@pytest.mark.asyncio
async def test_revisions_are_disabled_by_default(async_client, test_session, monkeypatch):
    monkeypatch.setenv("ONE_C_ODATA_BRIDGE_TOKEN", TOKEN)
    monkeypatch.delenv("ONE_C_ODATA_REVISIONS", raising=False)
    test_session.add(sent_event("customer_order", 8196))
    await test_session.flush()
    cancelled = queued_event("customer_order", 8196, "cancelled")
    test_session.add(cancelled)
    await test_session.commit()
    assert await jobs(async_client) == []
    ordinary = (await test_session.scalars(revision.select(OneCExchangeEvent.id).where(
        OneCExchangeEvent.ed_message_no.is_(None), ~revision.revision_filter(),
    ))).all()
    assert ordinary == [cancelled.id]


def test_marked_goods_are_left_to_the_accountant():
    item = {"autopart": {"_odata_ref": str(uuid4())}, "quantity": 1, "price": 1,
            "marking_codes": ["code"]}
    with pytest.raises(ValueError, match="маркируем"):
        revision._line("shipment", item, True)

import pytest

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.inventory import ShipmentDocument, ShipmentDocumentStatus, SyncStatus
from dz_fastapi.models.one_c import OneCEnterpriseConfig, OneCExchangeEvent
from dz_fastapi.services import one_c_enterprise_dispatch as dispatch
from dz_fastapi.services import one_c_odata_write as writer
from dz_fastapi.services.one_c_enterprise_data_export import event_document_ref

TOKEN = "test-token-" * 4


@pytest.mark.asyncio
async def test_unf_number_from_odata_write_is_assigned_to_shipment(
    async_client, test_session, created_customers, monkeypatch
):
    monkeypatch.setenv("ONE_C_ODATA_BRIDGE_TOKEN", TOKEN)
    shipment = ShipmentDocument(
        doc_number=None, doc_date=now_moscow(), status=ShipmentDocumentStatus.POSTED,
        customer_id=created_customers[0].id, sync_status=SyncStatus.PENDING,
        posted_at=now_moscow(),
    )
    test_session.add(shipment)
    await test_session.flush()
    event = OneCExchangeEvent(
        entity_type="shipment", entity_id=shipment.id, event_type="posted",
        idempotency_key="write:test",
        payload={"document_id": shipment.id, "unf_numbering": True,
                 "document_date": "2026-12-23", "customer": {
                     "_odata_ref": "party", "one_c_contract": {"guid": "contract"}},
                 "_odata_organization_ref": "org", "items": [{
                     "physical": {"_odata_ref": "product"}, "quantity": 2,
                     "price": 61, "vat_rate": 22}]},
    )
    ordinary = OneCExchangeEvent(
        entity_type="shipment", entity_id=shipment.id + 1000, event_type="posted",
        idempotency_key="write:ordinary", payload={"document_id": shipment.id + 1000},
    )
    test_session.add_all([event, ordinary])
    await test_session.commit()

    async def same(session, value, *args, **kwargs):
        return value

    async def current(session, row, **kwargs):
        return dict(row.payload)

    async def company(*args):
        return {}

    async def company_id(*args):
        return None

    async def warehouse(*args):
        return "warehouse"

    monkeypatch.setattr(dispatch, "_company", company)
    monkeypatch.setattr(dispatch, "event_company_id", company_id)
    monkeypatch.setattr(dispatch, "_current_payload", current)
    monkeypatch.setattr(writer, "resolve_payload_catalogs", same)
    monkeypatch.setattr(writer, "check_payload", lambda *args: [])
    monkeypatch.setattr(writer, "_warehouse_ref", warehouse)

    ordinary_ids = (await test_session.scalars(
        writer.select(OneCExchangeEvent.id).where(~writer.odata_write_filter())
    )).all()
    assert ordinary_ids == [ordinary.id]

    headers = {"X-One-C-Bridge-Token": TOKEN}
    path = "/1c/odata-bridge"
    [job] = (await async_client.get(f"{path}/write-jobs", headers=headers)).json()["items"]
    ref = event_document_ref("shipment", shipment.id, event.payload)
    assert job["ref"] == ref and job["lines"][0]["amount"] == 122
    result = {"event_id": event.id, "ref": ref, "number": "НФНФ-000004",
              "date": "2026-12-23T12:00:00", "posted": True}
    response = await async_client.post(f"{path}/write-result", headers=headers, json=result)
    assert response.json() == {"applied": True}
    await test_session.refresh(shipment)
    await test_session.refresh(event)
    assert shipment.doc_number == "НФНФ-000004"
    assert shipment.number_assigned_at is not None
    assert event.ed_message_no == 0 and event.ed_unf_posted is True
    again = await async_client.post(f"{path}/write-result", headers=headers, json=result)
    assert again.json() == {"applied": False}


@pytest.mark.asyncio
async def test_unposted_invoice_keeps_its_number_and_is_retried(
    test_session, created_customers
):
    shipment = ShipmentDocument(
        doc_number=None, doc_date=now_moscow(), status=ShipmentDocumentStatus.POSTED,
        customer_id=created_customers[0].id, sync_status=SyncStatus.PENDING,
        posted_at=now_moscow(),
    )
    test_session.add(shipment)
    await test_session.flush()
    event = OneCExchangeEvent(
        entity_type="shipment", entity_id=shipment.id, event_type="posted",
        idempotency_key="write:retry",
        payload={"document_id": shipment.id, "unf_numbering": True},
    )
    receipt = OneCExchangeEvent(
        entity_type="supplier_receipt", entity_id=77, event_type="posted",
        idempotency_key="write:receipt", payload={"document_id": 77},
    )
    test_session.add_all([event, receipt])
    await test_session.commit()

    applied = await writer.apply_write_result(
        test_session, event_id=event.id, number="НФНФ-000005", posted=False,
        ref=event_document_ref("shipment", shipment.id, event.payload),
        date="2026-12-23T12:00:00", error="Не хватает остатка",
    )
    assert applied is True
    assert shipment.doc_number == "НФНФ-000005" and shipment.number_assigned_at
    assert event.ed_message_no is None and "не провела" in event.ed_last_error

    waiting = writer._pending_query().where(writer._ready())
    assert (await test_session.scalars(waiting)).all() == []
    event.ed_unf_received_at = now_moscow() - writer._RETRY_AFTER * 2
    await test_session.flush()
    assert (await test_session.scalars(waiting)).all() == [event]

    # A receipt UNF refused to create stays with the file exchange.
    assert not await writer.apply_write_result(
        test_session, event_id=receipt.id, ref=None, number=None, date=None,
        posted=False, error="отказ",
    )
    assert await writer.apply_write_result(
        test_session, event_id=receipt.id, number="DZ000000077", posted=True,
        ref=event_document_ref("supplier_receipt", 77, receipt.payload),
        date="2026-12-23T12:00:00", error=None,
    )
    assert receipt.ed_message_no == 0 and receipt.ed_unf_posted is True


@pytest.mark.asyncio
async def test_document_dropped_from_a_replaced_message_is_queued_again(test_session):
    def sent(key, message_no, **extra):
        return OneCExchangeEvent(
            entity_type="supplier_receipt", entity_id=message_no * 100 + len(extra),
            event_type="posted", idempotency_key=key, payload={},
            ed_message_no=message_no, ed_sent_at=now_moscow(), **extra,
        )

    lost = sent("lost", 5)
    read = sent("read", 5, ed_transport_confirmed_at=now_moscow())
    waiting = sent("waiting", 6)
    test_session.add_all([lost, read, waiting])
    await test_session.flush()

    requeued = await dispatch.requeue_lost_events(
        test_session, {"peer_confirmed_our_no": 5, "pending_body": None,
                       "last_confirmed_body": None},
    )

    assert requeued == [lost.id]
    assert lost.ed_message_no is None and lost.ed_sent_at is None
    assert read.ed_message_no == 5 and waiting.ed_message_no == 6


def test_missing_cards_use_the_same_guids_as_the_file_exchange():
    payload = {
        "_odata_organization_ref": "org",
        "customer": {"id": 7, "name": "Клиент", "inn": "7606117666", "kpp": "760601001",
                     "one_c_contract": {"number": "1", "date": "2026-01-01"}},
        "items": [
            {"autopart": {"autopart_id": 5, "oem": "A1", "brand": "VAG", "name": "Кольцо"}},
            {"autopart": {"autopart_id": 6, "_odata_ref": "known"}},
        ],
    }

    cards = writer._missing_cards(payload, "customer")

    assert [card["kind"] for card in cards] == ["product", "counterparty", "contract"]
    assert cards[0]["ref"] == writer._guid("autopart", 5)
    assert cards[0]["code"] == "DZ-5" and cards[0]["name"] == "VAG A1 Кольцо"
    assert payload["items"][0]["autopart"]["_odata_ref"] == cards[0]["ref"]
    assert cards[2]["owner"] == cards[1]["ref"] == payload["customer"]["_odata_ref"]
    assert cards[2]["ref"] == writer._guid("customer-contract", 7)


@pytest.mark.asyncio
async def test_write_all_takes_documents_off_the_file_exchange(test_session, monkeypatch):
    def event(entity, entity_id, **payload):
        return OneCExchangeEvent(
            entity_type=entity, entity_id=entity_id, event_type="posted",
            idempotency_key=f"all:{entity}:{entity_id}", payload=payload,
        )

    taken = [event("customer_order", 1), event("supplier_return", 2),
             event("stock_document", 3, document_type="manual_writeoff")]
    left = [event("customer_order", 4, odata_skip=True), event("supplier_receipt", 5,
            unf_origin=True), event("production_wave", 6)]
    test_session.add_all(taken + left)
    await test_session.commit()

    def query():
        return writer.select(OneCExchangeEvent.id).where(writer.odata_write_filter())

    monkeypatch.delenv("ONE_C_ODATA_WRITE_ALL", raising=False)
    assert (await test_session.scalars(query())).all() == []
    monkeypatch.setenv("ONE_C_ODATA_WRITE_ALL", "true")
    assert sorted((await test_session.scalars(query())).all()) == sorted(e.id for e in taken)


def test_marked_goods_stay_with_the_file_exchange():
    assert writer._needs_exchange({"items": [{"marking_codes": ["x"]}]})
    assert not writer._needs_exchange({"items": [{"autopart": {"oem": "A1"}}]})


@pytest.mark.asyncio
async def test_write_all_queue_puts_new_receipts_before_sales(test_session, monkeypatch):
    monkeypatch.setenv("ONE_C_ODATA_WRITE_ALL", "true")
    test_session.add(OneCEnterpriseConfig(id=1, enabled=True, first_event_id=1))
    for entity, entity_id, error in (
        ("customer_order", 1, None), ("supplier_receipt", 2, None),
        ("customer_order", 3, "ошибка"),
    ):
        test_session.add(OneCExchangeEvent(
            entity_type=entity, entity_id=entity_id, event_type="posted",
            idempotency_key=f"queue:{entity_id}", payload={}, ed_last_error=error,
        ))
    await test_session.commit()
    seen = []

    async def prepare(session, event):
        seen.append(event.entity_id)
        return None, None

    monkeypatch.setattr(writer, "_prepare_job", prepare)
    monkeypatch.setattr(
        dispatch, "enabled_enterprise_entities",
        lambda config: ("customer_order", "supplier_receipt"),
    )

    assert await writer.write_jobs(test_session) == []
    assert seen == [2, 1]


def test_returns_do_not_take_numbers_of_sales_and_receipts():
    assert writer._document_number("receipt", 98) == "DZ000000098"
    assert writer._document_number("customer_return", 98) == "DZV00000098"
    assert writer._document_number("supplier_return", 98) == "DZP00000098"

import base64
from datetime import date
from decimal import Decimal

import pytest
from fastapi import HTTPException
from sqlalchemy import func, select

from dz_fastapi.api.one_c import (
    _payload_for_enterprise_data,
    enterprise_data_prepare_receipt,
    enterprise_data_send,
    list_one_c_events,
)
from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.inventory import (
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
    StockDocument,
    StockDocumentStatus,
    StockDocumentType,
    StockLot,
    SyncStatus,
)
from dz_fastapi.models.one_c import (
    OneCExchangeBatch,
    OneCExchangeBatchStatus,
    OneCExchangeEvent,
    OneCExchangeEventStatus,
)
from dz_fastapi.models.partner import SupplierReceipt, SupplierReceiptItem
from dz_fastapi.services.one_c_outbox import (
    CHANNEL_COMMERCEML,
    CHANNEL_JSON,
    ENTITY_SHIPMENT,
    EVENT_CANCELLED,
    EVENT_POSTED,
    acknowledge_delivery_batch,
    backfill_pending_shipment_events,
    enqueue_shipment_event,
    get_or_create_delivery_batch,
    retry_one_c_event,
)


@pytest.mark.asyncio
async def test_error_journal_paginates_and_excludes_quarantined_events(test_session):
    rows = [
        OneCExchangeEvent(
            entity_type="shipment", entity_id=index, event_type="posted",
            idempotency_key=f"journal-error:{index}", payload={},
            ed_last_error="Нет договора",
            ed_excluded_at=now_moscow() if index == 3 else None,
        )
        for index in range(1, 4)
    ]
    test_session.add_all(rows)
    await test_session.commit()
    result = await list_one_c_events(
        event_status=None, entity_type="shipment", enterprise_error=True,
        enterprise_excluded=False, limit=1, offset=1, error_category="contract",
        session=test_session, _=None,
    )
    assert result["total"] == 2
    assert len(result["items"]) == 1
    assert result["items"][0]["id"] == rows[0].id


@pytest.mark.asyncio
@pytest.mark.parametrize("still_posted", [True, False])
async def test_manual_stock_receipt_send_checks_source_and_tracks_transport(
    test_session, monkeypatch, still_posted,
):
    document = StockDocument(
        doc_type=StockDocumentType.MANUAL_RECEIPT,
        status=StockDocumentStatus.POSTED if still_posted else StockDocumentStatus.CANCELLED,
        document_number="STOCK-PILOT",
    )
    test_session.add(document)
    await test_session.flush()
    event = OneCExchangeEvent(
        entity_type="stock_document", entity_id=document.id, event_type="posted",
        idempotency_key=f"stock-pilot:{document.id}",
        payload={
            "document_id": document.id, "document_number": "STOCK-PILOT",
            "document_date": "2026-11-17", "document_type": "manual_receipt",
            "warehouse": {"name": "Основной склад"},
            "items": [{
                "autopart": {"autopart_id": 86033, "brand": "ROSTECO", "oem": "20668"},
                "quantity": 2, "cost_price": "100.00",
            }],
        },
    )
    test_session.add(event)
    await test_session.commit()
    sent = []

    async def company(_session, _event):
        return {"short_name": "Тест"}

    def transport(objects, **kwargs):
        sent.append(objects)
        return {"message_no": 12}

    monkeypatch.setattr("dz_fastapi.api.one_c._company_for_enterprise_data", company)
    monkeypatch.setattr("dz_fastapi.api.one_c.send_body_message", transport)
    if not still_posted:
        with pytest.raises(HTTPException) as error:
            await enterprise_data_send(event.id, False, test_session, None)
        assert error.value.status_code == 422
        assert not sent
        return

    result = await enterprise_data_send(event.id, False, test_session, None)
    assert result["message_no"] == 12
    assert sent[0][-1].tag.endswith("}Документ.ОприходованиеТоваров")
    assert event.ed_message_no == 12
    assert event.ed_transport_confirmed_at is None
    assert event.ed_unf_received_at is None
    assert event.status == OneCExchangeEventStatus.PENDING
    assert document.sync_status == SyncStatus.PENDING


async def _create_posted_shipment(
    session,
    *,
    autopart_id: int,
    customer_id: int,
    number: str,
) -> ShipmentDocument:
    shipment = ShipmentDocument(
        doc_number=number,
        doc_date=now_moscow(),
        status=ShipmentDocumentStatus.POSTED,
        customer_id=customer_id,
        sync_status=SyncStatus.PENDING,
        posted_at=now_moscow(),
    )
    session.add(shipment)
    await session.flush()
    session.add(
        ShipmentDocumentItem(
            document_id=shipment.id,
            autopart_id=autopart_id,
            customer_oem="DZ-CLIENT-001",
            customer_brand="DRAGONZAP",
            customer_name="Клиентское наименование",
            quantity=2,
            price=Decimal("150.00"),
            vat_rate=Decimal("22.00"),
        )
    )
    await session.commit()
    return shipment


@pytest.mark.asyncio
async def test_prepare_historical_receipt_for_enterprise_data_is_idempotent(
    test_session,
    created_autopart,
    created_providers,
):
    receipt = SupplierReceipt(
        provider_id=created_providers[0].id,
        document_number="TEST-RECEIPT-1",
        document_date=now_moscow().date(),
    )
    test_session.add(receipt)
    await test_session.flush()
    test_session.add(SupplierReceiptItem(
        receipt_id=receipt.id,
        autopart_id=created_autopart.id,
        received_quantity=2,
        price=Decimal("100.00"),
    ))
    await test_session.commit()

    with pytest.raises(HTTPException) as error:
        await enterprise_data_prepare_receipt(receipt.id, test_session, None)
    assert error.value.status_code == 409

    receipt.posted_at = now_moscow()
    await test_session.commit()
    first = await enterprise_data_prepare_receipt(receipt.id, test_session, None)
    second = await enterprise_data_prepare_receipt(receipt.id, test_session, None)
    assert first["id"] == second["id"]
    assert first["entity_type"] == "supplier_receipt"
    assert await test_session.scalar(select(func.count(OneCExchangeEvent.id))) == 1

    # Старое событие создано до заполнения договора, но повторная отправка
    # должна взять актуальную привязку из карточки поставщика.
    created_providers[0].one_c_contract_name = "Договор поставки"
    created_providers[0].one_c_contract_number = "42/26"
    created_providers[0].one_c_contract_date = date(2020, 1, 1)
    await test_session.commit()
    event = await test_session.get(OneCExchangeEvent, first["id"])
    payload = await _payload_for_enterprise_data(event, test_session)
    assert payload["provider"]["one_c_contract"]["name"] == "Договор поставки"
    assert payload["provider"]["one_c_contract"]["number"] == "42/26"


@pytest.mark.asyncio
async def test_manual_enterprise_send_payload_repairs_raw_receipt_once(
    test_session,
    created_providers,
):
    provider = created_providers[0]
    provider.one_c_contract_name = "Тестовый договор"
    provider.one_c_contract_number = "MANUAL-1"
    provider.one_c_contract_date = date(2020, 1, 1)
    receipt = SupplierReceipt(
        provider_id=provider.id,
        document_number="MANUAL-RAW-1",
        document_date=date(2026, 11, 5),
        posted_at=now_moscow(),
    )
    receipt.items = [
        SupplierReceiptItem(
            oem_number="MANUAL126068",
            brand_name="MANUAL-GRASS",
            autopart_name="Строка только из документа",
            received_quantity=1,
            price=Decimal("966.57"),
        )
    ]
    test_session.add(receipt)
    await test_session.commit()

    prepared = await enterprise_data_prepare_receipt(receipt.id, test_session, None)
    event = await test_session.get(OneCExchangeEvent, prepared["id"])
    assert receipt.items[0].autopart_id is None

    preview = await _payload_for_enterprise_data(event, test_session)
    assert preview["items"][0]["autopart"]["autopart_id"] is None

    first = await _payload_for_enterprise_data(
        event,
        test_session,
        repair_receipt=True,
    )
    second = await _payload_for_enterprise_data(
        event,
        test_session,
        repair_receipt=True,
    )

    assert first["items"][0]["autopart"]["autopart_id"] is not None
    assert second["items"][0]["autopart"]["autopart_id"] == (
        first["items"][0]["autopart"]["autopart_id"]
    )
    lots = (
        (
            await test_session.execute(
                select(StockLot).where(
                    StockLot.source_receipt_item_id == receipt.items[0].id
                )
            )
        )
        .scalars()
        .all()
    )
    assert len(lots) == 1


@pytest.mark.asyncio
async def test_manual_enterprise_send_keeps_receipt_repair_when_transport_is_busy(
    test_session,
    created_providers,
    monkeypatch,
):
    provider = created_providers[0]
    provider.one_c_contract_name = "Тестовый договор"
    provider.one_c_contract_number = "MANUAL-BUSY"
    provider.one_c_contract_date = date(2020, 1, 1)
    receipt = SupplierReceipt(
        provider_id=provider.id,
        document_number="MANUAL-BUSY-1",
        document_date=date(2026, 11, 5),
        posted_at=now_moscow(),
        items=[
            SupplierReceiptItem(
                oem_number="MANUALBUSY126068",
                brand_name="MANUAL-BUSY-GRASS",
                autopart_name="Строка для восстановления",
                received_quantity=1,
                price=Decimal("966.57"),
            )
        ],
    )
    test_session.add(receipt)
    await test_session.commit()
    prepared = await enterprise_data_prepare_receipt(receipt.id, test_session, None)

    async def company(_session, _event):
        return {"short_name": "ДЗ"}

    def busy_transport(*_args, **_kwargs):
        raise TimeoutError("Файл обмена занят")

    monkeypatch.setattr("dz_fastapi.api.one_c._company_for_enterprise_data", company)
    monkeypatch.setattr("dz_fastapi.api.one_c.send_body_message", busy_transport)

    with pytest.raises(HTTPException) as error:
        await enterprise_data_send(prepared["id"], False, test_session, None)
    assert error.value.status_code == 503

    await test_session.refresh(receipt.items[0])
    assert receipt.items[0].autopart_id is not None
    assert await test_session.scalar(
        select(func.count(StockLot.id)).where(
            StockLot.source_receipt_item_id == receipt.items[0].id
        )
    ) == 1


@pytest.mark.asyncio
async def test_one_c_outbox_is_idempotent_and_reuses_unconfirmed_batch(
    test_session,
    created_autopart,
    created_customers,
):
    shipment = await _create_posted_shipment(
        test_session,
        autopart_id=created_autopart.id,
        customer_id=created_customers[0].id,
        number="DZ-OUTBOX-1",
    )

    first = await enqueue_shipment_event(test_session, shipment.id)
    assert first.payload["customer"]["email_contact"] == (
        created_customers[0].email_contact
    )
    assert first.payload["customer"]["legal_address"] == (
        created_customers[0].legal_address
    )
    duplicate = await enqueue_shipment_event(test_session, shipment.id)
    assert duplicate.id == first.id
    assert await test_session.scalar(select(func.count(OneCExchangeEvent.id))) == 1

    batch = await get_or_create_delivery_batch(
        test_session,
        channel=CHANNEL_COMMERCEML,
        entity_types=[ENTITY_SHIPMENT],
        event_types=[EVENT_POSTED],
    )
    assert batch is not None
    assert batch.items[0].event.id == first.id
    assert batch.items[0].event.status == OneCExchangeEventStatus.IN_FLIGHT
    assert shipment.sync_status == SyncStatus.PENDING

    repeated = await get_or_create_delivery_batch(
        test_session,
        channel=CHANNEL_COMMERCEML,
        entity_types=[ENTITY_SHIPMENT],
        event_types=[EVENT_POSTED],
    )
    assert repeated.id == batch.id
    assert repeated.attempt_count == 2
    assert await test_session.scalar(select(func.count(OneCExchangeBatch.id))) == 1

    confirmed = await acknowledge_delivery_batch(
        test_session,
        batch_uid=batch.batch_uid,
        success=True,
        external_ids={first.event_uid: "1C-GUID-001"},
    )
    assert confirmed.status == OneCExchangeBatchStatus.SUCCEEDED
    assert first.status == OneCExchangeEventStatus.SUCCEEDED
    assert first.external_id == "1C-GUID-001"
    assert shipment.sync_status == SyncStatus.SYNCED
    assert shipment.external_id == "1C-GUID-001"


@pytest.mark.asyncio
async def test_one_c_backfill_does_not_duplicate_changed_shipment_snapshot(
    test_session,
    created_autopart,
    created_customers,
):
    shipment = await _create_posted_shipment(
        test_session,
        autopart_id=created_autopart.id,
        customer_id=created_customers[0].id,
        number="DZ-OUTBOX-CHANGED",
    )
    first = await enqueue_shipment_event(test_session, shipment.id)

    item = await test_session.scalar(
        select(ShipmentDocumentItem).where(
            ShipmentDocumentItem.document_id == shipment.id
        )
    )
    item.cost_total = Decimal("250.00")
    await test_session.commit()

    assert await backfill_pending_shipment_events(test_session) == 0
    repeated = await enqueue_shipment_event(test_session, shipment.id)
    assert repeated.id == first.id
    assert await test_session.scalar(select(func.count(OneCExchangeEvent.id))) == 1


@pytest.mark.asyncio
async def test_one_c_reposting_after_cancel_creates_new_transition(
    test_session,
    created_autopart,
    created_customers,
):
    shipment = await _create_posted_shipment(
        test_session,
        autopart_id=created_autopart.id,
        customer_id=created_customers[0].id,
        number="DZ-OUTBOX-REPOST",
    )

    first_post = await enqueue_shipment_event(test_session, shipment.id)
    await test_session.commit()
    cancelled = await enqueue_shipment_event(
        test_session,
        shipment.id,
        EVENT_CANCELLED,
    )
    await test_session.commit()
    second_post = await enqueue_shipment_event(test_session, shipment.id)
    await test_session.commit()
    repeated = await enqueue_shipment_event(test_session, shipment.id)

    assert first_post.id != cancelled.id != second_post.id
    assert repeated.id == second_post.id
    assert second_post.idempotency_key.endswith(":3")
    assert await test_session.scalar(select(func.count(OneCExchangeEvent.id))) == 3


@pytest.mark.asyncio
async def test_one_c_error_can_be_returned_to_queue(
    test_session,
    created_autopart,
    created_customers,
):
    shipment = await _create_posted_shipment(
        test_session,
        autopart_id=created_autopart.id,
        customer_id=created_customers[0].id,
        number="DZ-OUTBOX-ERROR",
    )
    event = await enqueue_shipment_event(test_session, shipment.id)
    batch = await get_or_create_delivery_batch(
        test_session,
        channel=CHANNEL_COMMERCEML,
        entity_types=[ENTITY_SHIPMENT],
        event_types=[EVENT_POSTED],
    )

    await acknowledge_delivery_batch(
        test_session,
        batch_uid=batch.batch_uid,
        success=False,
        error="Документ не проведён в 1С",
    )
    assert event.status == OneCExchangeEventStatus.ERROR
    assert shipment.sync_status == SyncStatus.ERROR

    retried = await retry_one_c_event(test_session, event.id)
    assert retried.status == OneCExchangeEventStatus.PENDING
    assert retried.last_error is None
    assert shipment.sync_status == SyncStatus.PENDING
    next_batch = await get_or_create_delivery_batch(
        test_session,
        channel=CHANNEL_COMMERCEML,
        entity_types=[ENTITY_SHIPMENT],
        event_types=[EVENT_POSTED],
    )
    assert next_batch.id != batch.id


@pytest.mark.asyncio
async def test_commerceml_marks_shipment_synced_only_after_success(
    async_client,
    test_session,
    created_autopart,
    created_customers,
    monkeypatch,
):
    monkeypatch.setenv("ONE_C_EXCHANGE_LOGIN", "onec-test")
    monkeypatch.setenv("ONE_C_EXCHANGE_PASSWORD", "secret")
    shipment = await _create_posted_shipment(
        test_session,
        autopart_id=created_autopart.id,
        customer_id=created_customers[0].id,
        number="DZ-PROTOCOL-1",
    )
    token = base64.b64encode(b"onec-test:secret").decode("ascii")
    headers = {"Authorization": f"Basic {token}"}

    first = await async_client.get("/1c/exchange?type=sale&mode=query", headers=headers)
    assert first.status_code == 200, first.text
    batch_uid = first.headers["X-DZ-1C-Batch-ID"]
    assert b"DZ-PROTOCOL-1" in first.content
    await test_session.refresh(shipment)
    assert shipment.sync_status == SyncStatus.PENDING

    repeated = await async_client.get("/1c/exchange?type=sale&mode=query", headers=headers)
    assert repeated.headers["X-DZ-1C-Batch-ID"] == batch_uid
    assert repeated.content == first.content
    await test_session.refresh(shipment)
    assert shipment.sync_status == SyncStatus.PENDING

    success = await async_client.get("/1c/exchange?type=sale&mode=success", headers=headers)
    assert success.status_code == 200
    assert success.text == "success"
    await test_session.refresh(shipment)
    assert shipment.sync_status == SyncStatus.SYNCED


@pytest.mark.asyncio
async def test_json_v1_contract_acknowledges_each_event(
    async_client,
    test_session,
    created_autopart,
    created_customers,
    monkeypatch,
):
    monkeypatch.setenv("ONE_C_EXCHANGE_LOGIN", "onec-test")
    monkeypatch.setenv("ONE_C_EXCHANGE_PASSWORD", "secret")
    shipment = await _create_posted_shipment(
        test_session,
        autopart_id=created_autopart.id,
        customer_id=created_customers[0].id,
        number="DZ-JSON-V1",
    )
    token = base64.b64encode(b"onec-test:secret").decode("ascii")
    headers = {"Authorization": f"Basic {token}"}

    ping = await async_client.get("/1c/outbox/v1/ping", headers=headers)
    assert ping.status_code == 200, ping.text
    assert ping.json()["contract_version"] == "1.0"

    response = await async_client.get("/1c/outbox/v1/query", headers=headers)
    assert response.status_code == 200, response.text
    payload = response.json()
    assert payload["protocol"] == "dz-1c-outbox"
    assert payload["contract_version"] == "1.0"
    assert payload["content_hash"]
    assert payload["formed_at"]
    assert len(payload["events"]) == 1
    event = payload["events"][0]
    assert event["entity_type"] == ENTITY_SHIPMENT
    assert event["payload"]["document_number"] == "DZ-JSON-V1"

    repeated = await async_client.get("/1c/outbox/v1/query", headers=headers)
    assert repeated.json()["batch_uid"] == payload["batch_uid"]
    assert repeated.json()["content_hash"] == payload["content_hash"]

    ack = await async_client.post(
        f"/1c/outbox/v1/{payload['batch_uid']}/ack",
        headers=headers,
        json={
            "contract_version": "1.0",
            "results": [
                {
                    "event_uid": event["event_uid"],
                    "success": True,
                    "external_id": "UT11-SALE-GUID",
                }
            ],
        },
    )
    assert ack.status_code == 200, ack.text
    assert ack.json()["status"] == "succeeded"
    await test_session.refresh(shipment)
    assert shipment.sync_status == SyncStatus.SYNCED
    assert shipment.external_id == "UT11-SALE-GUID"


@pytest.mark.asyncio
async def test_json_v1_rejects_incomplete_event_results(
    async_client,
    test_session,
    created_autopart,
    created_customers,
    monkeypatch,
):
    monkeypatch.setenv("ONE_C_EXCHANGE_LOGIN", "onec-test")
    monkeypatch.setenv("ONE_C_EXCHANGE_PASSWORD", "secret")
    await _create_posted_shipment(
        test_session,
        autopart_id=created_autopart.id,
        customer_id=created_customers[0].id,
        number="DZ-JSON-INCOMPLETE-1",
    )
    await _create_posted_shipment(
        test_session,
        autopart_id=created_autopart.id,
        customer_id=created_customers[0].id,
        number="DZ-JSON-INCOMPLETE-2",
    )
    token = base64.b64encode(b"onec-test:secret").decode("ascii")
    headers = {"Authorization": f"Basic {token}"}
    response = await async_client.get("/1c/outbox/v1/query", headers=headers)
    response_payload = response.json()
    batch_uid = response_payload["batch_uid"]
    first_event_uid = response_payload["events"][0]["event_uid"]

    ack = await async_client.post(
        f"/1c/outbox/v1/{batch_uid}/ack",
        headers=headers,
        json={
            "contract_version": "1.0",
            "results": [
                {
                    "event_uid": first_event_uid,
                    "success": True,
                    "external_id": "UT-GUID-1",
                }
            ],
        },
    )
    assert ack.status_code == 409, ack.text
    assert "нет результатов" in ack.json()["detail"]


@pytest.mark.asyncio
async def test_detailed_ack_rejects_unknown_event(test_session):
    event = OneCExchangeEvent(
        entity_type=ENTITY_SHIPMENT,
        entity_id=100,
        event_type=EVENT_POSTED,
        payload={"document_id": 100},
        idempotency_key="shipment:100:posted:test",
        status=OneCExchangeEventStatus.PENDING,
    )
    test_session.add(event)
    await test_session.flush()
    batch = await get_or_create_delivery_batch(
        test_session,
        channel=CHANNEL_JSON,
        entity_types=[ENTITY_SHIPMENT],
    )

    with pytest.raises(ValueError, match="неизвестные события"):
        await acknowledge_delivery_batch(
            test_session,
            batch_uid=batch.batch_uid,
            success=True,
            event_results={
                "not-in-batch": {
                    "success": True,
                    "external_id": "UT-GUID",
                }
            },
        )


@pytest.mark.asyncio
async def test_detailed_ack_preserves_success_and_error_per_event(test_session):
    events = []
    for entity_id in (201, 202):
        event = OneCExchangeEvent(
            entity_type=ENTITY_SHIPMENT,
            entity_id=entity_id,
            event_type=EVENT_POSTED,
            payload={"document_id": entity_id},
            idempotency_key=f"shipment:{entity_id}:posted:test",
            status=OneCExchangeEventStatus.PENDING,
        )
        test_session.add(event)
        events.append(event)
    await test_session.flush()
    batch = await get_or_create_delivery_batch(
        test_session,
        channel=CHANNEL_JSON,
        entity_types=[ENTITY_SHIPMENT],
    )

    acknowledged = await acknowledge_delivery_batch(
        test_session,
        batch_uid=batch.batch_uid,
        success=True,
        event_results={
            events[0].event_uid: {
                "success": True,
                "external_id": "UT-GUID-201",
            },
            events[1].event_uid: {
                "success": False,
                "error": "Не найден договор контрагента",
            },
        },
    )

    assert acknowledged.status == OneCExchangeBatchStatus.ERROR
    assert events[0].status == OneCExchangeEventStatus.SUCCEEDED
    assert events[0].external_id == "UT-GUID-201"
    assert events[1].status == OneCExchangeEventStatus.ERROR
    assert events[1].last_error == "Не найден договор контрагента"

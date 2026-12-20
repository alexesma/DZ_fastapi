"""EnterpriseData dispatch must not conflate FTP reads with UNF posting."""

from datetime import date
from decimal import Decimal
from xml.etree import ElementTree as ET

import pytest
from sqlalchemy import select

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.inventory import StockLot
from dz_fastapi.models.one_c import OneCEnterpriseConfig, OneCExchangeEvent, OneCExchangeEventStatus
from dz_fastapi.models.partner import (
    CUSTOMER_ORDER_ITEM_STATUS,
    CUSTOMER_ORDER_STATUS,
    ClientContract,
    CustomerOrder,
    CustomerOrderItem,
    Provider,
    SupplierOrder,
    SupplierOrderItem,
    SupplierReceipt,
    SupplierReceiptItem,
)
from dz_fastapi.services import one_c_enterprise_dispatch as dispatch
from dz_fastapi.services.one_c_enterprise_data_export import DATA_NS
from dz_fastapi.services.one_c_outbox import (
    CHANNEL_JSON,
    build_customer_order_snapshot,
    get_or_create_delivery_batch,
    resolve_snapshot_nomenclature,
)


@pytest.fixture(autouse=True)
def skip_mapping_check(request, monkeypatch):
    """Эти тесты подменяют сборку XML урезанным payload: проверка полей — в своих тестах."""
    if "real_mapping_check" in request.keywords:
        return

    async def no_cost_problems(*_args):
        return []

    monkeypatch.setattr(dispatch, "check_payload", lambda *_args: [])
    monkeypatch.setattr(dispatch, "check_purchase_cost", no_cost_problems)


def _event(index: int) -> OneCExchangeEvent:
    return OneCExchangeEvent(
        entity_type="supplier_receipt",
        entity_id=index,
        event_type="posted",
        payload={"document_date": "2026-10-28"},
        idempotency_key=f"enterprise-test:{index}",
        status=OneCExchangeEventStatus.PENDING,
    )


@pytest.mark.asyncio
async def test_customer_order_cancellation_is_queued_once(test_session, created_customers):
    order = CustomerOrder(
        customer_id=created_customers[0].id,
        order_number="cancelled-ed-order",
        deleted_at=now_moscow(),
    )
    test_session.add(order)
    await test_session.flush()
    posted = _event(order.id)
    posted.entity_type = "customer_order"
    posted.payload = {"document_id": order.id}
    test_session.add(posted)
    await test_session.flush()

    config = OneCEnterpriseConfig(
        send_customer_orders=True, send_supplier_orders=True, send_returns=True,
    )
    [cancelled_id] = await dispatch._ensure_configured_events(test_session, config)
    cancelled = await test_session.get(OneCExchangeEvent, cancelled_id)
    assert cancelled.entity_id == order.id
    assert cancelled.event_type == "cancelled"
    assert cancelled.ed_only is True
    assert await dispatch._ensure_configured_events(test_session, config) == []


@pytest.mark.asyncio
async def test_auto_dispatch_waits_for_read_and_does_not_mark_event_succeeded(
    test_session,
    monkeypatch,
):
    event = _event(1)
    test_session.add(event)
    await test_session.flush()
    await dispatch.set_config(
        test_session,
        enabled=True,
        send_receipts=True,
        send_shipments=False,
        include_history=True,
    )
    await test_session.commit()

    transport = {"incoming_files": [], "pending_body": None, "last_confirmed_body": None}
    sent = []

    async def payload(_session, _event, *, repair_receipt):
        return {"document_id": 1}

    async def company(_session):
        return {"short_name": "Test"}

    def send(objects, *, description):
        sent.append((objects, description))
        return {"message_no": 9}

    monkeypatch.setattr(dispatch, "get_exchange_status", lambda: transport)
    monkeypatch.setattr(dispatch, "_current_payload", payload)
    monkeypatch.setattr(dispatch, "_company", company)
    monkeypatch.setattr(dispatch, "event_body_objects", lambda *_: [ET.Element("Document")])
    monkeypatch.setattr(dispatch, "send_body_message", send)

    first = await dispatch.dispatch_next(test_session)
    await test_session.commit()
    assert first["sent_event_id"] == event.id
    assert len(sent) == 1
    assert event.ed_message_no == 9
    assert event.status == OneCExchangeEventStatus.PENDING
    assert event.ed_transport_confirmed_at is None

    body = {
        "message_no": 9,
        "description": f"supplier_receipt:1 event:{event.id}",
        "sent_at": "2026-10-28T12:00:00+03:00",
    }
    transport["pending_body"] = body
    second = await dispatch.dispatch_next(test_session)
    assert second["sent_event_id"] is None
    assert len(sent) == 1

    transport["pending_body"] = None
    transport["last_confirmed_body"] = {
        **body,
        "transport_confirmed_at": "2026-10-28T12:05:00+03:00",
    }
    third = await dispatch.dispatch_next(test_session)
    await test_session.commit()
    assert third["sent_event_id"] is None
    assert event.ed_transport_confirmed_at is not None
    assert event.status == OneCExchangeEventStatus.PENDING


@pytest.mark.asyncio
async def test_production_chain_requires_posting_confirmation_in_order(test_session, monkeypatch):
    from dz_fastapi.models.inventory import StockDocument, StockDocumentType
    from dz_fastapi.models.one_c import OneCEnterpriseConfig
    from dz_fastapi.services.diadoc_shipment_posting import apply_imported_shipment_stock
    from dz_fastapi.services.one_c_production_dependencies import production_wait_reason
    from tests.test_production_backflush import _world

    _, _, _, shipment, _ = await _world(test_session, material_qty=10, wanted=3)
    await apply_imported_shipment_stock(test_session, shipment.id)
    stock_ids = {row.doc_type: row.id for row in await test_session.scalars(select(StockDocument))}
    events = {
        (row.entity_type, row.entity_id): row
        for row in await test_session.scalars(select(OneCExchangeEvent))
    }
    writeoff = events["stock_document", stock_ids[StockDocumentType.MANUAL_WRITEOFF]]
    receipt = events["stock_document", stock_ids[StockDocumentType.MANUAL_RECEIPT]]
    sale = events["shipment", shipment.id]
    test_session.add(OneCEnterpriseConfig(
        enabled=True, send_receipts=False, send_stock_documents=True, send_shipments=True,
        batch_size=10,
    ))
    await test_session.commit()
    transport = {"incoming_files": [], "pending_body": None, "last_confirmed_body": None}

    async def payload(_session, event, *, repair_receipt):
        return event.payload

    async def company(_session):
        return {"short_name": "Test"}

    monkeypatch.setattr(dispatch, "get_exchange_status", lambda: transport)
    monkeypatch.setattr(dispatch, "_current_payload", payload)
    monkeypatch.setattr(dispatch, "_company", company)
    monkeypatch.setattr(dispatch, "event_body_objects", lambda *_: [ET.Element("Document")])
    monkeypatch.setattr(dispatch, "send_body_message", lambda *_a, **_kw: {"message_no": 1})

    first = await dispatch.dispatch_next(test_session)
    assert first["sent_event_ids"] == [writeoff.id]
    assert "списания сырья" in await production_wait_reason(test_session, receipt)
    writeoff.ed_transport_confirmed_at = now_moscow()
    writeoff.ed_unf_received_at = now_moscow()
    writeoff.ed_unf_posted = False
    await test_session.flush()
    second = await dispatch.dispatch_next(test_session)
    assert second["sent_event_ids"] == []
    assert "проведения" in second["note"]

    writeoff.ed_unf_posted = True
    await test_session.flush()
    third = await dispatch.dispatch_next(test_session)
    assert third["sent_event_ids"] == [receipt.id]
    assert "оприходования" in await production_wait_reason(test_session, sale)
    receipt.ed_unf_received_at = now_moscow()
    receipt.ed_unf_posted = True
    await test_session.flush()
    fourth = await dispatch.dispatch_next(test_session)
    assert fourth["sent_event_ids"] == [sale.id]


@pytest.mark.asyncio
async def test_batch_dispatch_deduplicates_references_and_recovers_all_events(
    test_session,
    monkeypatch,
):
    events = [_event(30), _event(31)]
    test_session.add_all(events)
    await test_session.flush()
    await dispatch.set_config(
        test_session,
        enabled=True,
        send_receipts=True,
        send_shipments=False,
        include_history=True,
        batch_size=2,
    )
    await test_session.commit()

    transport = {"incoming_files": [], "pending_body": None, "last_confirmed_body": None}
    sent = []

    async def payload(_session, event, *, repair_receipt):
        assert repair_receipt is False
        return {"document_id": event.entity_id}

    async def company(_session):
        return {"short_name": "Test"}

    def body_objects(_entity_type, _event_type, data, _company):
        reference = ET.Element(f"{{{DATA_NS}}}Справочник.Номенклатура")
        key = ET.SubElement(reference, f"{{{DATA_NS}}}КлючевыеСвойства")
        ET.SubElement(key, f"{{{DATA_NS}}}Ссылка").text = "same-product"
        document = ET.Element(f"{{{DATA_NS}}}Документ.ПоступлениеТоваровУслуг")
        document.set("source", str(data["document_id"]))
        return [reference, document]

    def send(objects, *, description):
        sent.append((objects, description))
        return {"message_no": 12}

    monkeypatch.setattr(dispatch, "get_exchange_status", lambda: transport)
    monkeypatch.setattr(dispatch, "_current_payload", payload)
    monkeypatch.setattr(dispatch, "_company", company)
    monkeypatch.setattr(dispatch, "event_body_objects", body_objects)
    monkeypatch.setattr(dispatch, "send_body_message", send)

    result = await dispatch.dispatch_next(test_session)
    await test_session.commit()
    assert result["sent_event_ids"] == [event.id for event in events]
    assert len(sent) == 1
    assert len(sent[0][0]) == 3  # one product, two documents
    assert sent[0][1] == f"batch events:{events[0].id},{events[1].id}"
    assert all(event.ed_message_no == 12 for event in events)

    transport["last_confirmed_body"] = {
        "message_no": 12,
        "description": sent[0][1],
        "sent_at": "2026-10-29T12:00:00+03:00",
        "transport_confirmed_at": "2026-10-29T12:05:00+03:00",
    }
    confirmed = await dispatch.reconcile_transport(test_session, transport)
    assert confirmed == [event.id for event in events]
    assert all(event.ed_transport_confirmed_at is not None for event in events)
    assert all(event.status == OneCExchangeEventStatus.PENDING for event in events)


@pytest.mark.asyncio
async def test_history_prioritizes_accounting_documents_over_unrelated_orders(
    test_session, monkeypatch, created_customers,
):
    from dz_fastapi.models.inventory import ShipmentDocument, ShipmentDocumentStatus

    customer = created_customers[0]
    linked_order = CustomerOrder(customer_id=customer.id, order_number="linked-sale")
    test_session.add(linked_order)
    await test_session.flush()
    shipment = ShipmentDocument(
        customer_id=customer.id,
        customer_order_id=linked_order.id,
        status=ShipmentDocumentStatus.POSTED,
    )
    test_session.add(shipment)
    await test_session.flush()

    unrelated = _event(501)
    unrelated.entity_type = "supplier_order"
    unrelated.payload = {"document_date": "2026-05-01"}
    receipt = _event(502)
    receipt.payload = {"document_date": "2026-06-01"}
    order_event = _event(503)
    order_event.entity_type = "customer_order"
    order_event.entity_id = linked_order.id
    order_event.payload = {"document_date": "2026-06-02"}
    sale = _event(504)
    sale.entity_type = "shipment"
    sale.entity_id = shipment.id
    sale.payload = {"document_date": "2026-06-03"}
    test_session.add_all([unrelated, receipt, order_event, sale])
    test_session.add(OneCEnterpriseConfig(
        enabled=True, send_receipts=True, send_shipments=True, send_customer_orders=True,
        send_supplier_orders=True, first_event_id=1, batch_size=3,
    ))
    await test_session.commit()

    transport = {"incoming_files": [], "pending_body": None, "last_confirmed_body": None}

    async def payload(_session, event, *, repair_receipt):
        return event.payload

    async def company(_session):
        return {"short_name": "Test"}

    monkeypatch.setattr(dispatch, "get_exchange_status", lambda: transport)
    monkeypatch.setattr(dispatch, "_current_payload", payload)
    monkeypatch.setattr(dispatch, "_company", company)
    monkeypatch.setattr(dispatch, "event_body_objects", lambda *_: [ET.Element("Document")])
    monkeypatch.setattr(dispatch, "send_body_message", lambda *_a, **_kw: {"message_no": 1})

    result = await dispatch.dispatch_next(test_session)
    assert result["sent_event_ids"] == [receipt.id, order_event.id, sale.id]
    assert unrelated.ed_message_no is None


@pytest.mark.asyncio
async def test_invalid_event_is_quarantined_without_blocking_next_document(
    test_session,
    monkeypatch,
):
    events = [_event(40), _event(41)]
    test_session.add_all(events)
    await test_session.flush()
    await dispatch.set_config(
        test_session,
        enabled=True,
        send_receipts=True,
        send_shipments=False,
        include_history=True,
        batch_size=1,
    )
    await test_session.commit()

    transport = {"incoming_files": [], "pending_body": None, "last_confirmed_body": None}

    async def payload(_session, event, *, repair_receipt):
        if event.entity_id == 40:
            raise ValueError("нет цены")
        return {"document_id": event.entity_id}

    async def company(_session):
        return {"short_name": "Test"}

    monkeypatch.setattr(dispatch, "get_exchange_status", lambda: transport)
    monkeypatch.setattr(dispatch, "_current_payload", payload)
    monkeypatch.setattr(dispatch, "_company", company)
    monkeypatch.setattr(dispatch, "event_body_objects", lambda *_: [ET.Element("Document")])
    monkeypatch.setattr(
        dispatch,
        "send_body_message",
        lambda *_args, **_kwargs: {"message_no": 14},
    )

    result = await dispatch.dispatch_next(test_session)

    assert result["blocked_event_ids"] == [events[0].id]
    assert result["sent_event_ids"] == [events[1].id]
    assert events[0].ed_last_error == "нет цены"
    assert events[1].ed_message_no == 14


@pytest.mark.asyncio
async def test_activation_skips_old_events_unless_history_requested(test_session):
    old = _event(10)
    test_session.add(old)
    await test_session.flush()
    config = await dispatch.set_config(
        test_session,
        enabled=True,
        send_receipts=True,
        send_shipments=False,
    )
    assert config.first_event_id == old.id + 1


@pytest.mark.asyncio
async def test_new_activation_resets_an_old_history_boundary(test_session):
    old = _event(11)
    test_session.add(old)
    await test_session.flush()
    config = await dispatch.set_config(
        test_session,
        enabled=False,
        send_receipts=True,
        send_shipments=False,
        activation_mode="history",
    )
    config.first_event_id = 1
    await test_session.flush()

    config = await dispatch.set_config(
        test_session,
        enabled=True,
        send_receipts=True,
        send_shipments=False,
        activation_mode="new",
    )

    assert config.first_event_id == old.id + 1
    assert config.activation_mode == "new"


@pytest.mark.asyncio
async def test_dispatch_skips_quarantined_event(test_session, monkeypatch):
    excluded = _event(42)
    excluded.ed_excluded_at = now_moscow()
    excluded.ed_exclusion_reason = "ошибочная история"
    ready = _event(43)
    test_session.add_all([excluded, ready])
    await test_session.flush()
    await dispatch.set_config(
        test_session,
        enabled=True,
        send_receipts=True,
        send_shipments=False,
        include_history=True,
    )

    monkeypatch.setattr(
        dispatch,
        "get_exchange_status",
        lambda: {"incoming_files": [], "pending_body": None, "last_confirmed_body": None},
    )

    async def payload(*_args, repair_receipt):
        return {"document_id": ready.entity_id}

    monkeypatch.setattr(dispatch, "_current_payload", payload)

    async def company(_session):
        return {"short_name": "Test"}

    monkeypatch.setattr(dispatch, "_company", company)
    monkeypatch.setattr(dispatch, "event_body_objects", lambda *_: [ET.Element("Document")])
    monkeypatch.setattr(
        dispatch,
        "send_body_message",
        lambda *_args, **_kwargs: {"message_no": 15},
    )

    result = await dispatch.dispatch_next(test_session)

    assert result["sent_event_ids"] == [ready.id]
    assert excluded.ed_message_no is None


@pytest.mark.asyncio
async def test_manual_message_is_recovered_from_ftp_confirmation(test_session):
    event = _event(20)
    test_session.add(event)
    await test_session.flush()
    changed = await dispatch.reconcile_transport(
        test_session,
        {
            "last_confirmed_body": {
                "message_no": 6,
                "description": f"supplier_receipt:1880 event {event.id}",
                "sent_at": "2026-10-28T21:09:22+03:00",
                "transport_confirmed_at": "2026-10-28T23:24:27+03:00",
            },
        },
    )
    assert changed == [event.id]
    assert event.ed_message_no == 6
    assert event.ed_transport_confirmed_at is not None
    assert event.status == OneCExchangeEventStatus.PENDING


@pytest.mark.asyncio
async def test_history_audit_returns_empty_counts(test_session):
    audit = await dispatch.history_audit(test_session)
    assert audit["posted_receipts"]["count"] == 0
    assert audit["posted_shipments"]["count"] == 0
    assert audit["providers_missing_contract"] == []
    assert audit["suspicious_auto_receipts"] == []
    assert audit["suspicious_auto_receipt_count"] == 0
    assert audit["missing_price_receipts"] == []
    assert audit["missing_price_receipt_count"] == 0
    assert audit["non_receipt_lots"] == []


@pytest.mark.asyncio
async def test_misparsed_email_receipt_is_blocked_before_transfer(
    test_session,
    created_providers,
):
    order = SupplierOrder(provider_id=created_providers[0].id)
    test_session.add(order)
    await test_session.flush()
    test_session.add(SupplierOrderItem(supplier_order_id=order.id, quantity=2))
    receipt = SupplierReceipt(
        provider_id=created_providers[0].id,
        supplier_order_id=order.id,
        comment="Авто-черновик поступления из ответа поставщика",
        posted_at=now_moscow(),
    )
    test_session.add(receipt)
    await test_session.flush()
    test_session.add(
        SupplierReceiptItem(
            receipt_id=receipt.id,
            received_quantity=36933,
            price=Decimal("0"),
        )
    )
    await test_session.flush()
    event = _event(receipt.id)
    event.payload = {"items": [{"quantity": 36933}]}

    with pytest.raises(ValueError, match="36933 шт. против 2 шт."):
        await dispatch._current_payload(test_session, event)
    audit = await dispatch.history_audit(test_session)
    assert audit["suspicious_auto_receipts"][0]["receipt_id"] == receipt.id
    assert audit["suspicious_auto_receipt_count"] == 1
    assert audit["missing_price_receipts"][0]["receipt_id"] == receipt.id
    assert audit["missing_price_receipt_count"] == 1

    quarantined = await dispatch.quarantine_history_problems(test_session)
    assert quarantined["count"] == 1
    assert quarantined["quarantined_receipt_ids"] == [receipt.id]
    after = await dispatch.history_audit(test_session)
    assert after["suspicious_auto_receipt_count"] == 0
    assert after["missing_price_receipt_count"] == 0
    assert after["quarantined_event_count"] == 1


@pytest.mark.asyncio
async def test_current_receipt_payload_repairs_raw_document_item_once(
    test_session,
    created_providers,
):
    provider = created_providers[0]
    provider.one_c_contract_name = "Тестовый договор"
    provider.one_c_contract_number = "TEST-1"
    provider.one_c_contract_date = date(2020, 1, 1)
    receipt = SupplierReceipt(
        provider_id=provider.id,
        document_number="RAW-UNF-1",
        document_date=date(2026, 11, 5),
        posted_at=now_moscow(),
    )
    receipt.items = [
        SupplierReceiptItem(
            oem_number="126068",
            brand_name="GRASS",
            autopart_name="Позиция только из документа",
            received_quantity=1,
            price=Decimal("966.57"),
        )
    ]
    test_session.add(receipt)
    await test_session.flush()
    event = _event(receipt.id)
    event.payload = {
        "provider": {"id": provider.id},
        "items": [{"quantity": 1, "price": "966.57"}],
    }

    first = await dispatch._current_payload(test_session, event)
    second = await dispatch._current_payload(test_session, event)

    assert first["items"][0]["autopart"]["autopart_id"] is not None
    assert second["items"][0]["autopart"]["autopart_id"] == (
        first["items"][0]["autopart"]["autopart_id"]
    )
    lots = (
        (
            await test_session.execute(
                select(StockLot).where(StockLot.source_receipt_item_id == receipt.items[0].id)
            )
        )
        .scalars()
        .all()
    )
    assert len(lots) == 1
    assert lots[0].remaining_quantity == 1


@pytest.mark.asyncio
async def test_history_backfill_is_idempotent_and_isolated_from_json_queue(
    test_session,
    created_autopart,
    created_providers,
):
    receipt = SupplierReceipt(
        provider_id=created_providers[0].id,
        document_number="HIST-1",
        document_date=now_moscow().date(),
        posted_at=now_moscow(),
    )
    test_session.add(receipt)
    await test_session.flush()
    test_session.add(
        SupplierReceiptItem(
            receipt_id=receipt.id,
            autopart_id=created_autopart.id,
            received_quantity=1,
            price=Decimal("100.00"),
        )
    )
    await test_session.commit()

    before = await dispatch.history_audit(test_session)
    assert before["posted_receipts"]["count"] == 1
    assert before["posted_receipts"]["without_event"] == 1
    first = await dispatch.backfill_history_step(test_session)
    second = await dispatch.backfill_history_step(test_session)
    assert first["count"] == 1
    assert second["count"] == 0
    after = await dispatch.history_audit(test_session)
    assert after["posted_receipts"]["without_event"] == 0
    event = await test_session.get(OneCExchangeEvent, first["created_event_ids"][0])
    assert event.ed_only is True
    batch = await get_or_create_delivery_batch(
        test_session, channel=CHANNEL_JSON, entity_types=["supplier_receipt"]
    )
    assert batch is None


@pytest.mark.asyncio
async def test_order_payload_uses_customer_contract_added_after_enqueue(
    test_session, created_customers
):
    customer = created_customers[0]
    order = CustomerOrder(
        customer_id=customer.id,
        order_number="contract-ed-order",
        status=CUSTOMER_ORDER_STATUS.PROCESSED,
    )
    test_session.add(order)
    await test_session.flush()
    event = _event(order.id)
    event.entity_type = "customer_order"
    event.payload = {"document_id": order.id, "customer": {"id": customer.id}}
    with pytest.raises(ValueError, match="не задан основной договор"):
        await dispatch.current_event_payload(test_session, event)

    customer.one_c_contract_number = "17"
    customer.one_c_contract_date = date(2026, 2, 1)
    payload = await dispatch.current_event_payload(test_session, event)

    assert payload["customer"]["one_c_contract"]["number"] == "17"
    assert "one_c_contract" not in event.payload["customer"]


@pytest.mark.asyncio
async def test_enterprise_customer_order_excludes_refusals_and_uses_main_contract(
    test_session, created_customers, created_autopart,
):
    customer = created_customers[0]
    contract = ClientContract(
        client_id=customer.id, role="customer", number="MAIN", is_main=True, is_active=True,
    )
    order = CustomerOrder(customer_id=customer.id, status=CUSTOMER_ORDER_STATUS.PROCESSED)
    test_session.add_all([contract, order])
    await test_session.flush()
    test_session.add_all([
        CustomerOrderItem(
            order_id=order.id, oem=created_autopart.oem_number, brand="TEST BRAND",
            autopart_id=created_autopart.id, requested_qty=5, ship_qty=2, reject_qty=3,
            requested_price=Decimal("100"), status=CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK,
        ),
        CustomerOrderItem(
            order_id=order.id, oem="UNKNOWN", brand="TEST BRAND", requested_qty=3,
            ship_qty=0, reject_qty=3, status=CUSTOMER_ORDER_ITEM_STATUS.REJECTED,
        ),
    ])
    await test_session.flush()
    event = _event(order.id)
    event.entity_type = "customer_order"
    event.payload = await build_customer_order_snapshot(test_session, order.id)
    payload = await dispatch.current_event_payload(test_session, event)
    assert len(event.payload["items"]) == 2
    assert len(payload["items"]) == 1
    assert payload["items"][0]["quantity"] == 2
    assert payload["items"][0]["requested_qty"] == 5
    assert payload["customer"]["one_c_contract"]["number"] == "MAIN"
    assert customer.one_c_contract_number is None


@pytest.mark.asyncio
async def test_recheck_excludes_fully_rejected_never_sent_order(
    test_session, created_customers, monkeypatch,
):
    order = CustomerOrder(
        customer_id=created_customers[0].id, status=CUSTOMER_ORDER_STATUS.PROCESSED,
    )
    test_session.add(order)
    await test_session.flush()
    test_session.add(CustomerOrderItem(
        order_id=order.id, oem="NOOFFER", brand="TEST BRAND", requested_qty=3,
        reject_qty=3, ship_qty=0, status=CUSTOMER_ORDER_ITEM_STATUS.REJECTED,
    ))
    await test_session.flush()
    event = _event(order.id)
    event.entity_type = "customer_order"
    event.payload = await build_customer_order_snapshot(test_session, order.id)
    event.ed_last_error = "Нет номенклатуры"
    test_session.add(event)
    await test_session.flush()

    async def company(*args):
        return {"short_name": "Company"}

    monkeypatch.setattr(dispatch, "_company", company)
    preview = await dispatch.recheck_enterprise_preparation_errors(test_session)
    assert preview["excluded"] == 1
    assert event.ed_excluded_at is None and event.ed_last_error
    applied = await dispatch.recheck_enterprise_preparation_errors(test_session, apply=True)
    assert applied["excluded"] == 1
    assert event.ed_excluded_at is not None
    assert event.ed_last_error is None
    assert event.ed_exclusion_reason == dispatch.FULLY_REJECTED_ORDER_REASON
    assert len(event.payload["items"]) == 1


@pytest.mark.asyncio
async def test_receipt_nomenclature_can_be_resolved_without_changing_stock(
    test_session, created_autopart, created_brand,
):
    payload = {"items": [
        {"item_id": 1, "oem": created_autopart.oem_number, "brand": created_brand.name,
         "autopart": {"autopart_id": None}, "quantity": 2},
        {"item_id": 2, "oem": created_autopart.oem_number, "brand": "UNRELATED BRAND",
         "autopart": {"autopart_id": None}, "quantity": 1},
    ]}
    resolved = await resolve_snapshot_nomenclature(test_session, payload)
    assert resolved["items"][0]["autopart"]["autopart_id"] == created_autopart.id
    assert resolved["items"][1]["autopart"]["autopart_id"] is None
    assert not (await test_session.scalars(select(StockLot))).all()


@pytest.mark.asyncio
async def test_receipt_supplier_brand_fallback_requires_the_same_oem(
    test_session, created_autopart, created_brand,
):
    created_brand.name = "JUST DRIVE"
    await test_session.flush()
    payload = {"provider": {"name": "TmParts"}, "items": [
        {"oem": created_autopart.oem_number, "brand": "JD"},
        {"oem": "MISSING", "brand": "JD"},
    ]}
    resolved = await resolve_snapshot_nomenclature(test_session, payload)
    assert resolved["items"][0]["autopart"]["autopart_id"] == created_autopart.id
    assert "autopart" not in resolved["items"][1]
    other = {"provider": {"name": "Other"}, "items": [
        {"oem": created_autopart.oem_number, "brand": "JD"},
    ]}
    assert "autopart" not in (await resolve_snapshot_nomenclature(test_session, other))["items"][0]
    ivers = {"provider": {"name": "IVERS"}, "items": [
        {"oem": created_autopart.oem_number, "brand": "Ролик", "name": "Ролик\\JUST DRIVE"},
        {"oem": created_autopart.oem_number, "brand": "JUSTDRIVE"},
    ]}
    resolved = await resolve_snapshot_nomenclature(test_session, ivers)
    assert all(item["autopart"]["autopart_id"] == created_autopart.id for item in resolved["items"])
    created_brand.name = "DETAZOR"
    await test_session.flush()
    aruda = {"provider": {"name": "ARUDA"}, "items": [
        {"oem": created_autopart.oem_number,
         "brand": f"{created_autopart.oem_number} detazor Кольцо"},
    ]}
    assert (await resolve_snapshot_nomenclature(test_session, aruda))["items"][0][
        "autopart"
    ]["autopart_id"] == created_autopart.id


@pytest.mark.asyncio
async def test_receipt_skips_zero_quantity_only_in_enterprise_data(
    test_session, created_providers, created_autopart,
):
    provider = created_providers[0]
    provider.one_c_contract_name = "Договор"
    provider.one_c_contract_number = "1"
    provider.one_c_contract_date = date(2026, 1, 1)
    receipt = SupplierReceipt(provider_id=provider.id, posted_at=now_moscow())
    receipt.items = [
        SupplierReceiptItem(autopart_id=created_autopart.id, received_quantity=quantity,
                            price=Decimal("100"))
        for quantity in (0, 1, -1)
    ]
    test_session.add(receipt)
    await test_session.flush()
    event = _event(receipt.id)
    payload = await dispatch.current_event_payload(test_session, event, repair_receipt=False)
    assert sorted(item["quantity"] for item in payload["items"]) == [-1, 1]
    assert sorted(item.received_quantity for item in receipt.items) == [-1, 0, 1]


@pytest.mark.asyncio
async def test_recheck_uses_cooldown_and_rotates_persistent_errors(test_session, monkeypatch):
    from datetime import timedelta

    cutoff = now_moscow() - timedelta(minutes=15)
    first, second, fresh = [_event(i) for i in (501, 502, 503)]
    for event in (first, second, fresh):
        event.ed_last_error = "old error"
    first.updated_at = cutoff - timedelta(minutes=10)
    second.updated_at = cutoff - timedelta(minutes=5)
    test_session.add_all([first, second, fresh])
    await test_session.flush()

    async def company(*args):
        return {"short_name": "Test"}

    async def payload(_session, event, **kwargs):
        if event.id == first.id:
            raise ValueError("Still blocked")
        return event.payload

    monkeypatch.setattr(dispatch, "_company", company)
    monkeypatch.setattr(dispatch, "current_event_payload", payload)
    monkeypatch.setattr(dispatch, "event_body_objects", lambda *_: [ET.Element("Document")])
    one = await dispatch.recheck_enterprise_preparation_errors(
        test_session, limit=1, apply=True, retry_before=cutoff,
    )
    assert one["still_blocked"] == 1 and one["next_id"] == first.id
    two = await dispatch.recheck_enterprise_preparation_errors(
        test_session, limit=1, apply=True, retry_before=cutoff,
    )
    assert two["requeued"] == 1 and two["next_id"] == second.id
    assert first.ed_last_error == "Still blocked"
    assert fresh.ed_last_error == "old error"


@pytest.mark.asyncio
async def test_receipt_payload_prefers_selected_contract_over_provider_default(
    test_session, created_providers
):
    provider = created_providers[0]
    provider.one_c_contract_name = "Основной договор"
    provider.one_c_contract_number = "1"
    provider.one_c_contract_date = date(2026, 1, 1)
    contract = ClientContract(
        client_id=provider.id, role="supplier", number="2", contract_date=date(2026, 2, 1)
    )
    test_session.add(contract)
    await test_session.flush()
    receipt = SupplierReceipt(
        provider_id=provider.id,
        contract_id=contract.id,
        document_number="CONTRACT-ED-2",
        document_date=date(2026, 11, 5),
        posted_at=now_moscow(),
    )
    test_session.add(receipt)
    await test_session.flush()
    event = _event(receipt.id)
    event.payload = {"provider": {"id": provider.id}}

    payload = await dispatch.current_event_payload(test_session, event, repair_receipt=False)

    selected = payload["provider"]["one_c_contract"]
    assert selected["id"] == contract.id
    assert selected["number"] == "2"
    assert selected["name"] == contract.label


@pytest.mark.asyncio
async def test_sale_payload_takes_the_current_customer_contract(
    test_session, created_customers
):
    from datetime import date

    from dz_fastapi.models.inventory import ShipmentDocument, ShipmentDocumentStatus
    from dz_fastapi.services.one_c_enterprise_dispatch import _shipment_payload

    customer = created_customers[0]
    shipment = ShipmentDocument(
        status=ShipmentDocumentStatus.POSTED, customer_id=customer.id
    )
    test_session.add(shipment)
    await test_session.flush()
    event = OneCExchangeEvent(
        entity_type="shipment",
        entity_id=shipment.id,
        event_type="posted",
        # Снимок сделан до того, как в карточке клиента указали договор.
        payload={"document_id": shipment.id, "customer": {"id": customer.id}},
        idempotency_key=f"contract-test:{shipment.id}",
        status=OneCExchangeEventStatus.PENDING,
    )
    test_session.add(event)
    customer.one_c_contract_name = "Договор продажи"
    customer.one_c_contract_number = "7"
    customer.one_c_contract_date = date(2026, 2, 1)
    await test_session.flush()

    payload = await _shipment_payload(test_session, event, shipment)

    assert payload["customer"]["one_c_contract"]["number"] == "7"
    # Заказ в УНФ не передавался — ссылаться не на что.
    assert "customer_order" not in payload
    assert "one_c_contract" not in event.payload["customer"]


def test_ensure_provider_contract_sets_placeholder_only_when_missing():
    provider = Provider(id=77, name="NEWSUP")

    assert dispatch.ensure_provider_contract(provider) is True
    assert provider.one_c_contract_number == "TEST-DZ-2020-77"
    assert provider.one_c_contract_date == date(2020, 1, 1)
    assert provider.one_c_contract_name.startswith(dispatch.PLACEHOLDER_CONTRACT_PREFIX)

    # Уже есть договор — ничего не меняем.
    assert dispatch.ensure_provider_contract(provider) is False
    real = Provider(
        id=78,
        name="REAL",
        one_c_contract_name="Договор поставки",
        one_c_contract_number="12",
        one_c_contract_date=date(2026, 1, 5),
    )
    assert dispatch.ensure_provider_contract(real) is False
    assert real.one_c_contract_number == "12"


@pytest.mark.asyncio
async def test_history_audit_lists_placeholder_contracts(test_session):
    provider = Provider(name="NEWSUP")
    test_session.add(provider)
    await test_session.flush()
    dispatch.ensure_provider_contract(provider)
    await test_session.commit()

    audit = await dispatch.history_audit(test_session)

    assert [item["name"] for item in audit["providers_placeholder_contract"]] == ["NEWSUP"]
    assert audit["providers_missing_contract"] == []


@pytest.mark.asyncio
async def test_resend_unread_event_rebuilds_file_instead_of_rebinding_old_one(
    test_session,
    monkeypatch,
):
    event = _event(2)
    event.ed_message_no = 9
    event.ed_sent_at = now_moscow()
    test_session.add(event)
    await test_session.flush()
    await dispatch.set_config(
        test_session,
        enabled=True,
        send_receipts=True,
        send_shipments=False,
        include_history=True,
    )
    await test_session.commit()

    transport = {
        "incoming_files": [],
        "peer_confirmed_our_no": 8,
        "pending_body": {
            "message_no": 9,
            "description": f"supplier_receipt:2 event:{event.id}",
            "sent_at": "2026-10-28T12:00:00+03:00",
        },
        "last_confirmed_body": None,
    }
    sent = []

    async def payload(_session, _event, *, repair_receipt):
        return {"document_id": 2}

    async def company(_session):
        return {"short_name": "Test"}

    def send(objects, *, description, replace_unread=False):
        sent.append(replace_unread)
        return {"message_no": 9}

    monkeypatch.setattr(dispatch, "get_exchange_status", lambda: transport)
    monkeypatch.setattr(dispatch, "_current_payload", payload)
    monkeypatch.setattr(dispatch, "_company", company)
    monkeypatch.setattr(dispatch, "event_body_objects", lambda *_: [ET.Element("Document")])
    monkeypatch.setattr(dispatch, "send_body_message", send)

    result = await dispatch.resend_unread_event(test_session, event.id)

    assert result["sent_event_id"] == event.id
    assert sent == [True]


@pytest.mark.asyncio
async def test_confirmed_event_can_be_sent_again_only_as_new_message(
    test_session,
    monkeypatch,
):
    event = _event(3)
    event.ed_message_no = 5
    event.ed_sent_at = now_moscow()
    test_session.add(event)
    await test_session.flush()
    await dispatch.set_config(
        test_session,
        enabled=True,
        send_receipts=True,
        send_shipments=False,
        include_history=True,
    )
    await test_session.commit()

    transport = {
        "incoming_files": [],
        "peer_confirmed_our_no": 5,
        "pending_body": None,
        "last_confirmed_body": {
            "message_no": 5,
            "description": f"supplier_receipt:3 event:{event.id}",
            "sent_at": "2026-10-28T12:00:00+03:00",
        },
    }
    sent = []

    async def payload(_session, _event, *, repair_receipt):
        return {"document_id": 3}

    async def company(_session):
        return {"short_name": "Test"}

    def send(objects, *, description, replace_unread=False):
        sent.append(replace_unread)
        return {"message_no": 6}

    monkeypatch.setattr(dispatch, "get_exchange_status", lambda: transport)
    monkeypatch.setattr(dispatch, "_current_payload", payload)
    monkeypatch.setattr(dispatch, "_company", company)
    monkeypatch.setattr(dispatch, "event_body_objects", lambda *_: [ET.Element("Document")])
    monkeypatch.setattr(dispatch, "send_body_message", send)

    with pytest.raises(ValueError):
        await dispatch.resend_unread_event(test_session, event.id)
    assert sent == []

    result = await dispatch.resend_unread_event(test_session, event.id, as_new_message=True)

    assert result["sent_event_id"] == event.id
    assert sent == [False]


@pytest.mark.asyncio
async def test_ozon_documents_use_the_second_legal_entity_without_vat(
    test_session,
    created_customers,
    created_autopart,
):
    from dz_fastapi.models.inventory import ShipmentDocument, ShipmentDocumentItem, Warehouse
    from dz_fastapi.models.ozon import OzonFulfillment, OzonRecord
    from dz_fastapi.models.partner import CustomerOrder
    from dz_fastapi.models.settings import CompanyProfile
    from dz_fastapi.services.one_c_enterprise_data_export import serialize_object
    from dz_fastapi.services.one_c_outbox import build_shipment_snapshot

    main = CompanyProfile(
        short_name="ООО Главное", inn="7700000000", is_individual_entrepreneur=False
    )
    ozon = CompanyProfile(
        short_name="ИП Озонов",
        inn="770000000001",
        is_individual_entrepreneur=True,
        vat_payer=False,
        ozon_account_id="123",
    )
    test_session.add_all([main, ozon])
    await test_session.flush()
    assert (await dispatch._company(test_session))["short_name"] == "ООО Главное"
    assert (await dispatch._company(test_session, ozon.id))["vat_payer"] is False

    warehouse = Warehouse(name="W")
    test_session.add(warehouse)
    await test_session.flush()
    order = CustomerOrder(customer_id=created_customers[0].id, order_number="P-1")
    shipment = ShipmentDocument(
        customer_id=created_customers[0].id, warehouse_id=warehouse.id, doc_number="S-1"
    )
    other = ShipmentDocument(
        customer_id=created_customers[0].id, warehouse_id=warehouse.id, doc_number="S-2"
    )
    record = OzonRecord(
        account_id="123",
        dataset="fbs",
        external_id="P-1",
        status="awaiting_packaging",
        payload={},
        synced_at=now_moscow(),
    )
    test_session.add_all([order, shipment, other, record])
    await test_session.flush()
    test_session.add(
        OzonFulfillment(
            record_id=record.id,
            order_id=order.id,
            warehouse_id=warehouse.id,
            shipment_id=shipment.id,
        )
    )
    await test_session.flush()

    def event(entity_type, entity_id):
        return OneCExchangeEvent(
            entity_type=entity_type,
            entity_id=entity_id,
            event_type="posted",
            payload={},
            idempotency_key=f"{entity_type}:{entity_id}",
            status=OneCExchangeEventStatus.PENDING,
        )

    assert await dispatch.event_company_id(test_session, event("shipment", shipment.id)) == ozon.id
    assert (
        await dispatch.event_company_id(test_session, event("customer_order", order.id))
        == ozon.id
    )
    assert await dispatch.event_company_id(test_session, event("shipment", other.id)) is None
    assert await dispatch.event_company_id(test_session, event("supplier_receipt", 1)) is None

    test_session.add(
        ShipmentDocumentItem(
            document_id=shipment.id,
            autopart_id=created_autopart.id,
            quantity=1,
            price=Decimal("100"),
            vat_rate=Decimal("22"),
        )
    )
    await test_session.flush()
    snapshot = await build_shipment_snapshot(test_session, shipment.id)
    company = await dispatch._company(test_session, ozon.id)
    xml = ET.tostring(
        serialize_object("Документ.РеализацияТоваровУслуг", snapshot, company), encoding="unicode"
    )
    assert "НеОблагается>true<" in xml
    assert "ИП Озонов" in xml


@pytest.mark.real_mapping_check
@pytest.mark.asyncio
async def test_blocking_mapping_problem_names_the_field_in_the_journal(test_session, monkeypatch):
    event = _event(60)
    test_session.add(event)
    await test_session.flush()
    await dispatch.set_config(
        test_session,
        enabled=True,
        send_receipts=True,
        send_shipments=False,
        include_history=True,
        batch_size=1,
    )
    await test_session.commit()
    transport = {"incoming_files": [], "pending_body": None, "last_confirmed_body": None}

    async def payload(_session, event, *, repair_receipt):
        return {
            "document_id": event.entity_id,
            "document_number": "П-60",
            "provider": {"id": 1, "name": "Поставщик", "inn": "7707083893", "kpp": "770701001"},
            "items": [
                {
                    "item_id": 5,
                    "oem": "A1",
                    "brand": "X",
                    "quantity": 1,
                    "price": 0,
                    "vat_rate": "22",
                }
            ],
        }

    async def company(_session):
        return {"short_name": "Test", "inn": "7701234567"}

    monkeypatch.setattr(dispatch, "get_exchange_status", lambda: transport)
    monkeypatch.setattr(dispatch, "_current_payload", payload)
    monkeypatch.setattr(dispatch, "_company", company)

    result = await dispatch.dispatch_next(test_session)

    assert result["blocked_event_ids"] == [event.id]
    assert "[Договор]" in event.ed_last_error
    assert "[Номенклатура, строка 5]" in event.ed_last_error
    assert "[Цена, строка 5]" in event.ed_last_error

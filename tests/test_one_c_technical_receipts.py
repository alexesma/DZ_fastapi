from datetime import date

from sqlalchemy import select

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.one_c import OneCExchangeEvent
from dz_fastapi.models.partner import SupplierReceipt, SupplierReceiptItem
from dz_fastapi.services import one_c_enterprise_dispatch as dispatch
from dz_fastapi.services import one_c_technical_receipts as technical
from dz_fastapi.services.one_c_enterprise_data_export import preview_outbox_event
from dz_fastapi.services.one_c_receipt_state import receipt_one_c_states, shipment_one_c_states


async def make_receipt(session, provider, part, quantity=2):
    receipt = SupplierReceipt(
        provider_id=provider.id, document_number="ТЕХ-1", document_date=date(2026, 12, 23),
        is_technical=True, posted_at=None,
        items=[SupplierReceiptItem(autopart_id=part.id, received_quantity=quantity,
                                   ordered_quantity=quantity, price=10)],
    )
    session.add(receipt)
    await session.commit()
    return receipt


async def events(session):
    return (await session.scalars(
        select(OneCExchangeEvent).order_by(OneCExchangeEvent.id)
    )).all()


def mark_sent(event):
    now = now_moscow()
    event.ed_message_no, event.ed_sent_at, event.ed_transport_confirmed_at = 5, now, now


async def test_technical_receipt_goes_as_stock_receipt_and_follows_changes(
    test_session, created_providers, created_autopart, monkeypatch
):
    monkeypatch.setenv("ONE_C_ODATA_REVISIONS", "true")
    receipt = await make_receipt(test_session, created_providers[0], created_autopart)

    await technical.sync_technical_receipts(test_session)
    [posted] = await events(test_session)
    assert posted.entity_type == "stock_document"
    assert posted.entity_id == technical.TECHNICAL_ID_BASE + receipt.id
    assert posted.payload["document_type"] == "manual_receipt"
    assert "без документов" in posted.payload["document_number"]
    assert await technical.sync_technical_receipts(test_session) == []

    mark_sent(posted)
    await test_session.refresh(receipt, attribute_names=["items"])
    receipt.items[0].received_quantity = 5
    await test_session.flush()
    assert await technical.sync_technical_receipts(test_session) == [posted.id]
    assert posted.payload["unf_revision"] is True
    assert posted.payload["items"][0]["quantity"] == 5
    assert posted.ed_message_no is None

    posted.ed_message_no = 0
    receipt.replaced_at = now_moscow()
    await test_session.flush()
    await technical.sync_technical_receipts(test_session)
    assert [e.event_type for e in await events(test_session)] == ["posted", "cancelled"]
    assert await technical.sync_technical_receipts(test_session) == []


async def test_replaced_before_sending_is_not_exported(
    test_session, created_providers, created_autopart
):
    receipt = await make_receipt(test_session, created_providers[0], created_autopart)
    await technical.sync_technical_receipts(test_session)
    receipt.replaced_at = now_moscow()
    await test_session.flush()
    await technical.sync_technical_receipts(test_session)
    [event] = await events(test_session)
    assert event.ed_excluded_at is not None


async def test_technical_receipt_is_serialized_as_stock_receipt(
    test_session, created_providers, created_autopart
):
    await make_receipt(test_session, created_providers[0], created_autopart)
    await technical.sync_technical_receipts(test_session)
    [event] = await events(test_session)
    payload = await dispatch._current_payload(test_session, event)
    company = {"short_name": "Тест", "inn": "1234567890", "kpp": "123456789"}
    body = preview_outbox_event(
        "stock_document", "posted", payload, company
    ).decode()
    assert "ОприходованиеТоваров" in body
    assert "без документов" in body


async def test_receipt_list_shows_state_in_one_c(
    test_session, created_providers, created_autopart
):
    receipt = await make_receipt(test_session, created_providers[0], created_autopart)
    assert await receipt_one_c_states(test_session, [receipt]) == {}
    await technical.sync_technical_receipts(test_session)
    states = await receipt_one_c_states(test_session, [receipt])
    assert states[receipt.id]["state"] == "queued"
    [event] = await events(test_session)
    mark_sent(event)
    event.ed_unf_number, event.ed_unf_posted = "DZ900000001", True
    await test_session.flush()
    states = await receipt_one_c_states(test_session, [receipt])
    assert states[receipt.id] == {"state": "posted", "number": "DZ900000001", "error": None}


async def test_shipment_list_shows_state_in_one_c(test_session):
    now = now_moscow()
    test_session.add(OneCExchangeEvent(
        entity_type="shipment", entity_id=5, event_type="posted", idempotency_key="shipment:5",
        payload={}, ed_message_no=3, ed_sent_at=now, ed_unf_number="DZ000000005",
        ed_unf_posted=True,
    ))
    await test_session.flush()
    states = await shipment_one_c_states(test_session, [5, 6])
    assert states == {5: {"state": "posted", "number": "DZ000000005", "error": None}}

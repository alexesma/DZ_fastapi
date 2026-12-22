"""Ответ поставщика доходит до заказа: настройки документов и текст Resend."""

from types import SimpleNamespace

import pytest
from sqlalchemy import select

from dz_fastapi.models.partner import (
    SupplierOrder,
    SupplierOrderItem,
    SupplierOrderMessage,
    SupplierResponseConfig,
)
from dz_fastapi.services import customer_orders
from dz_fastapi.services.supplier_order_responses import process_supplier_response_messages


@pytest.mark.asyncio
async def test_sender_less_document_config_does_not_swallow_reply(
    monkeypatch, test_session, created_providers, created_autopart, tmp_path
):
    provider, other = created_providers[0], created_providers[1]
    order = SupplierOrder(provider_id=provider.id)
    test_session.add(order)
    await test_session.flush()
    item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number="UH7168615",
        brand_name=created_autopart.brand.name,
        quantity=1,
        price=150,
    )
    test_session.add_all(
        [
            item,
            SupplierResponseConfig(
                provider_id=provider.id,
                name="replies",
                sender_emails=["mazda@example.com"],
                response_type="text",
                file_payload_type="response",
                is_active=True,
            ),
            SupplierResponseConfig(
                provider_id=other.id,
                name="documents without senders",
                sender_emails=[],
                file_payload_type="document",
                is_active=True,
            ),
        ]
    )
    await test_session.commit()

    async def fake_fetch(session, **kwargs):
        message = SimpleNamespace(
            from_="mazda@example.com",
            subject="Re: Заказ",
            text=(
                "ОТКАЗ\n\nС уважением, Мазда\n☎ +7(495)940-69-31\n\n"
                f"> Заказ поставщику № {order.id}\n> 1 MAZDA UH7168615 52410 1 150\n"
            ),
            html=None,
            attachments=[],
            received_at=None,
            date=None,
            external_id="reply-1",
            uid=None,
            folder_name="RESEND",
        )
        return [(message, None)]

    base = "dz_fastapi.services.supplier_order_responses."
    monkeypatch.setattr(base + "_fetch_supplier_response_messages", fake_fetch)
    monkeypatch.setattr(base + "SUPPLIER_RESPONSE_DIR", str(tmp_path))

    await process_supplier_response_messages(test_session, file_payload_mode="responses")

    await test_session.refresh(item)
    assert item.confirmed_quantity == 0
    saved = await test_session.execute(
        select(SupplierOrderMessage).where(
            SupplierOrderMessage.source_message_id == "reply-1"
        )
    )
    assert saved.scalar_one().supplier_order_id == order.id


@pytest.mark.asyncio
async def test_unclear_reply_notifies_admins(
    monkeypatch, test_session, created_providers, tmp_path
):
    provider = created_providers[0]
    test_session.add(
        SupplierResponseConfig(
            provider_id=provider.id,
            name="replies",
            sender_emails=["mazda@example.com"],
            response_type="text",
            is_active=True,
        )
    )
    await test_session.commit()
    titles = []

    async def fake_notify(session, *, title, **kwargs):
        titles.append(title)

    async def fake_fetch(session, **kwargs):
        message = SimpleNamespace(
            from_="mazda@example.com",
            subject="Re: Заказ",
            text="один отдать или возврат?",
            html=None,
            attachments=[],
            received_at=None,
            date=None,
            external_id="reply-2",
            uid=None,
            folder_name="RESEND",
        )
        return [(message, None)]

    base = "dz_fastapi.services.supplier_order_responses."
    monkeypatch.setattr(base + "_fetch_supplier_response_messages", fake_fetch)
    monkeypatch.setattr(base + "_notify_admins", fake_notify)
    monkeypatch.setattr(base + "SUPPLIER_RESPONSE_DIR", str(tmp_path))

    await process_supplier_response_messages(test_session, file_payload_mode="responses")

    assert titles == ["Ответ поставщика не разобран — проверьте вручную"]


@pytest.mark.asyncio
async def test_resend_body_is_requested_only_for_supplier_senders(monkeypatch):
    requested = []

    async def fake_list(**kwargs):
        return [
            {"id": "a", "from": "Mazda <mazda@example.com>", "subject": "Re"},
            {"id": "b", "from": "buyer@example.com", "subject": "Order"},
        ]

    async def fake_get(*, email_id, **kwargs):
        requested.append(email_id)
        return {"text": "ОТКАЗ", "html": None}

    monkeypatch.setattr(customer_orders, "fetch_received_emails_for_address", fake_list)
    monkeypatch.setattr(customer_orders, "fetch_received_email_by_id", fake_get)
    account = SimpleNamespace(resend_api_key="k", email="order@example.com")

    messages = await customer_orders._fetch_resend_messages(
        account, None, cursor_attribute=None, body_senders={"mazda@example.com"}
    )

    assert [m.text for m in messages] == ["ОТКАЗ", None]
    assert requested == ["a"]

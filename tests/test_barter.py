from datetime import date, datetime, timezone
from decimal import Decimal

import pytest
from sqlalchemy import select

from dz_fastapi.models.barter import BarterAccount
from dz_fastapi.models.inventory import (
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
)
from dz_fastapi.models.partner import SupplierReceipt, SupplierReceiptItem
from dz_fastapi.services.barter import (
    MARKER,
    fingerprint,
    operational_marker,
    operational_shipment_condition,
    reconciliation,
)
from dz_fastapi.services.one_c_outbox import enqueue_one_c_event


@pytest.mark.asyncio
async def test_barter_operational_reconciliation(
    test_session,
    created_providers,
    created_customers,
    created_autopart,
):
    provider, customer = created_providers[0], created_customers[0]
    account = BarterAccount(
        provider_id=provider.id,
        customer_id=customer.id,
        name="AVTEK test",
        start_date=date(2026, 1, 1),
        opening_balance=Decimal("10"),
        unf_operational=True,
    )
    test_session.add(account)
    day = datetime(2026, 1, 15, 10, tzinfo=timezone.utc)
    receipt = SupplierReceipt(provider_id=provider.id, document_date=day.date(), posted_at=day)
    shipment = ShipmentDocument(
        customer_id=customer.id, doc_date=day, posted_at=day, status=ShipmentDocumentStatus.POSTED
    )
    draft = ShipmentDocument(
        customer_id=customer.id, doc_date=day, status=ShipmentDocumentStatus.DRAFT
    )
    test_session.add_all([receipt, shipment, draft])
    await test_session.flush()
    test_session.add_all(
        [
            SupplierReceiptItem(
                receipt_id=receipt.id,
                autopart_id=created_autopart.id,
                received_quantity=5,
                price=Decimal("100"),
            ),
            ShipmentDocumentItem(
                document_id=shipment.id,
                autopart_id=created_autopart.id,
                quantity=3,
                price=Decimal("100"),
            ),
            ShipmentDocumentItem(
                document_id=draft.id,
                autopart_id=created_autopart.id,
                quantity=10,
                price=Decimal("100"),
            ),
        ]
    )
    await test_session.flush()
    payload = {
        "document_id": shipment.id,
        "document_date": day.isoformat(),
        "customer": {"id": customer.id},
    }
    assert await operational_marker(test_session, "shipment", payload) == MARKER
    event = await enqueue_one_c_event(
        test_session,
        entity_type="shipment",
        entity_id=shipment.id,
        event_type="posted",
        payload=payload,
    )
    assert event.payload["barter_marker"] == MARKER
    operational_ids = (
        await test_session.scalars(
            select(ShipmentDocument.id).where(operational_shipment_condition())
        )
    ).all()
    assert operational_ids == [shipment.id]
    event.ed_unf_posted = True
    event.ed_unf_number = "NF-001"
    await test_session.flush()
    report = await reconciliation(test_session, account, date(2026, 1, 1))
    assert report["opening_balance"] == "10.00"
    assert report["automatic_offset"] == "300.00"
    assert report["closing_balance"] == "210.00"
    assert len(report["documents"]) == 2
    assert report["documents"][0]["unf_number"] == "NF-001"
    assert fingerprint(report) == fingerprint(
        await reconciliation(test_session, account, date(2026, 1, 1))
    )
    next_month = await reconciliation(test_session, account, date(2026, 2, 1))
    assert next_month["opening_balance"] == "210.00"
    assert next_month["automatic_offset"] == "0.00"


@pytest.mark.asyncio
async def test_month_close_is_idempotent_and_requires_current_preview(
    test_session,
    async_client,
    created_providers,
    created_customers,
):
    from dz_fastapi.models.user import User, UserRole, UserStatus

    test_session.add(
        User(
            id=1,
            email="barter-review@example.com",
            password_hash="unused",
            status=UserStatus.ACTIVE,
            role=UserRole.ADMIN,
        )
    )
    await test_session.commit()
    configured = await async_client.put(
        "/barter/accounts",
        json={
            "name": "Barter",
            "provider_id": created_providers[0].id,
            "customer_id": created_customers[0].id,
            "start_date": "2020-01-01",
            "opening_balance": None,
            "unf_operational": True,
        },
    )
    assert configured.status_code == 200, configured.text
    account = configured.json()
    base = f"/barter/accounts/{account['id']}"
    report = await async_client.get(base + "/reconciliation", params={"month": "2020-01-01"})
    assert report.status_code == 200, report.text
    assert report.json()["opening_balance_known"] is False
    assert report.json()["closing_balance"] == "0.00"
    blocked = await async_client.post(
        base + "/close",
        json={
            "month": "2020-01-01",
            "fingerprint": report.json()["fingerprint"],
            "review_note": "Reviewed",
        },
    )
    assert blocked.status_code == 409
    updated = await async_client.put(
        "/barter/accounts", json={**account, "opening_balance": "12.34"}
    )
    assert updated.status_code == 200, updated.text
    report = await async_client.get(base + "/reconciliation", params={"month": "2020-01-01"})
    assert report.json()["closing_balance"] == "12.34"
    assert report.json()["opening_balance_known"] is True
    payload = {"month": "2020-01-01", "fingerprint": "x" * 64, "review_note": "Reviewed"}
    assert (await async_client.post(base + "/close", json=payload)).status_code == 409
    payload["fingerprint"] = report.json()["fingerprint"]
    closed = await async_client.post(base + "/close", json=payload)
    assert closed.status_code == 200, closed.text
    assert (await async_client.post(base + "/close", json=payload)).json() == closed.json()
    history = await async_client.get(base + "/history", params={"month": "2020-01-01"})
    assert len(history.json()) == 1
    assert history.json()[0]["snapshot"]["closing_balance"] == "12.34"

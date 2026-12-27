from datetime import date
from decimal import Decimal

import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import async_sessionmaker

from dz_fastapi.models.autopart import StorageLocation
from dz_fastapi.models.barter import BarterAccount
from dz_fastapi.models.finance import PaymentInvoice
from dz_fastapi.models.inventory import (
    ShipmentDocument,
    ShipmentDocumentStatus,
    StockByLocation,
    StockLot,
    Warehouse,
)
from dz_fastapi.models.one_c import OneCExchangeEvent
from dz_fastapi.models.partner import (
    CustomerExternalReference,
    ProviderExternalReference,
    SupplierReceipt,
    SupplierReceiptItem,
)
from dz_fastapi.models.partssoft import PartsSoftDocumentSnapshot, PartsSoftProductOutbox
from dz_fastapi.services import partssoft_exchange as service
from dz_fastapi.services import partssoft_order_reconciliation as reconciliation
from dz_fastapi.services.partssoft_reconciliation import PARTS_SOFT_SOURCE


@pytest.mark.asyncio
async def test_product_outbox_creates_remote_product_and_marks_sent(
    test_session,
    created_autopart,
    monkeypatch,
):
    row = PartsSoftProductOutbox(
        autopart_id=created_autopart.id,
        operation="upsert",
        status="pending",
    )
    test_session.add(row)
    await test_session.commit()

    async def fake_upsert(autopart):
        assert autopart.id == created_autopart.id
        return 88001, {"product": {"id": 88001}}, []

    monkeypatch.setattr(service, "_send_product_upsert", fake_upsert)
    result = await service.process_product_outbox(test_session)

    assert result == {"processed": 1, "counts": {"upserted": 1}}
    await test_session.refresh(row)
    await test_session.refresh(created_autopart)
    assert row.status == "sent"
    assert row.external_product_id == 88001
    assert created_autopart.partssoft_product_id == 88001


@pytest.mark.asyncio
async def test_product_outbox_supports_sessions_that_expire_on_commit(
    test_session,
    created_autopart,
    monkeypatch,
):
    row = PartsSoftProductOutbox(
        autopart_id=created_autopart.id,
        operation="upsert",
        status="pending",
    )
    test_session.add(row)
    await test_session.commit()
    row_id = row.id

    async def fake_upsert(autopart):
        assert autopart.id == created_autopart.id
        return 88003, {"product": {"id": 88003}}, []

    monkeypatch.setattr(service, "_send_product_upsert", fake_upsert)
    session_factory = async_sessionmaker(
        test_session.bind,
        expire_on_commit=True,
    )
    async with session_factory() as expiring_session:
        result = await service.process_product_outbox(expiring_session)

    assert result == {"processed": 1, "counts": {"upserted": 1}}
    test_session.expire_all()
    saved = await test_session.get(PartsSoftProductOutbox, row_id)
    assert saved.status == "sent"
    assert saved.external_product_id == 88003


@pytest.mark.asyncio
async def test_product_outbox_records_remote_error_after_rollback(
    test_session,
    created_autopart,
    monkeypatch,
):
    row = PartsSoftProductOutbox(
        autopart_id=created_autopart.id,
        operation="upsert",
        status="pending",
    )
    test_session.add(row)
    await test_session.commit()
    row_id = row.id

    async def fake_upsert(_autopart):
        raise RuntimeError("Parts-Soft rejected product")

    monkeypatch.setattr(service, "_send_product_upsert", fake_upsert)
    result = await service.process_product_outbox(test_session)

    assert result == {"processed": 1, "counts": {"errors": 1}}
    failed = await test_session.get(PartsSoftProductOutbox, row_id)
    assert failed.status == "error"
    assert failed.attempts == 1
    assert failed.locked_at is None
    assert failed.last_error == "Parts-Soft rejected product"


@pytest.mark.asyncio
async def test_product_outbox_keeps_newer_change_pending(
    test_session,
    created_autopart,
    monkeypatch,
):
    row = PartsSoftProductOutbox(
        autopart_id=created_autopart.id,
        operation="upsert",
        status="pending",
        change_version=1,
    )
    test_session.add(row)
    await test_session.commit()

    async def fake_upsert(_autopart):
        row.change_version = 2
        row.status = "pending"
        await test_session.flush()
        return 88002, {"product": {"id": 88002}}, []

    monkeypatch.setattr(service, "_send_product_upsert", fake_upsert)
    result = await service.process_product_outbox(test_session)

    assert result == {
        "processed": 1,
        "counts": {"superseded": 1, "upserted": 1},
    }
    await test_session.refresh(row)
    assert row.status == "pending"
    assert row.change_version == 2
    assert row.sent_at is None


@pytest.mark.asyncio
async def test_document_sync_imports_matched_invoices_once(
    test_session,
    created_customers,
    created_providers,
    created_autopart,
    created_brand,
    monkeypatch,
):
    customer = created_customers[0]
    provider = created_providers[0]
    test_session.add_all(
        [
            CustomerExternalReference(
                customer_id=customer.id,
                source_system=PARTS_SOFT_SOURCE,
                external_customer_id=701,
                is_active=True,
                is_verified=True,
            ),
            ProviderExternalReference(
                provider_id=provider.id,
                source_system=PARTS_SOFT_SOURCE,
                external_supplier_id=702,
                is_active=True,
            ),
        ]
    )
    await test_session.commit()

    customer_invoice = {
        "id": 9001,
        "customer_id": 701,
        "no": "РН-1",
        "sum": 1200,
        "nds_percent": 20,
        "status": "created",
        "created_at": "2026-09-12T10:00:00+03:00",
        "invoice_items": [
            {
                "id": 1,
                "oem": created_autopart.oem_number,
                "make_name": created_brand.name,
                "detail_name": created_autopart.name,
                "qnt": 2,
                "price": 600,
                "effective_nds_percent": 20,
            }
        ],
    }
    supplier_invoice = {
        "id": 9002,
        "customer_id": 702,
        "no": "УПД-2",
        "sum": 800,
        "nds_percent": 20,
        "status": "created",
        "created_at": "2026-09-12T11:00:00+03:00",
        "doc_guid": "document-guid",
        "invoice_items": [
            {
                "id": 2,
                "oem": created_autopart.oem_number,
                "make_name": created_brand.name,
                "detail_name": created_autopart.name,
                "qnt": 1,
                "price": 800,
                "source_sum": 800,
                "marking": {"income_codes": ["010123456789012321ABC"]},
            }
        ],
    }

    async def fake_fetch(endpoint, collection_key, *, since):
        del endpoint, since
        return [customer_invoice] if collection_key == "invoices" else [supplier_invoice]

    monkeypatch.setattr(service, "_fetch_documents", fake_fetch)

    first = await service.sync_partssoft_documents(test_session, days=30)
    second = await service.sync_partssoft_documents(test_session, days=30)

    assert first["counts"]["imported"] == 2
    assert second["counts"]["already_imported"] == 2
    assert await test_session.scalar(select(func.count(PaymentInvoice.id))) == 1
    assert await test_session.scalar(select(func.count(SupplierReceipt.id))) == 1
    assert await test_session.scalar(select(func.count(PartsSoftDocumentSnapshot.id))) == 2
    invoice = await test_session.scalar(select(PaymentInvoice))
    assert invoice.total_amount == Decimal("1200")
    receipt_item = await test_session.scalar(select(SupplierReceiptItem))
    assert receipt_item.marking_codes == ["010123456789012321ABC"]

    customer_invoice["sum"] = 1300
    customer_invoice["status"] = "corrected"
    changed = await service.sync_partssoft_documents(test_session, days=30)

    assert changed["counts"]["changed_after_import"] == 1
    await test_session.refresh(invoice)
    assert invoice.total_amount == Decimal("1200")
    changed_snapshot = await test_session.scalar(
        select(PartsSoftDocumentSnapshot).where(
            PartsSoftDocumentSnapshot.document_type == "invoice"
        )
    )
    assert changed_snapshot.import_status == "changed_after_import"
    assert "требуется сверка" in changed_snapshot.import_error


@pytest.mark.asyncio
async def test_unmatched_document_imports_after_customer_is_linked(
    test_session,
    created_customers,
    monkeypatch,
):
    payload = {
        "id": 9101,
        "customer_id": 801,
        "no": "РН-ожидание",
        "sum": 450,
        "nds_percent": 20,
        "created_at": "2026-09-12T12:00:00+03:00",
        "invoice_items": [],
    }

    async def fake_fetch(endpoint, collection_key, *, since):
        del endpoint, since
        return [payload] if collection_key == "invoices" else []

    monkeypatch.setattr(service, "_fetch_documents", fake_fetch)
    reference = CustomerExternalReference(
        customer_id=created_customers[0].id,
        source_system=PARTS_SOFT_SOURCE,
        external_customer_id=801,
        is_active=True,
        is_verified=False,
    )
    test_session.add(reference)
    await test_session.commit()

    first = await service.sync_partssoft_documents(test_session, days=30)
    snapshot = await test_session.scalar(
        select(PartsSoftDocumentSnapshot).where(
            PartsSoftDocumentSnapshot.external_document_id == 9101
        )
    )
    assert first["counts"]["unmatched"] == 1
    assert snapshot.import_status == "unmatched_counterparty"
    assert snapshot.local_payment_invoice_id is None

    reference.is_verified = True
    await test_session.commit()

    second = await service.sync_partssoft_documents(test_session, days=30)
    await test_session.refresh(snapshot)
    assert second["counts"]["imported"] == 1
    assert snapshot.import_status == "imported"
    assert snapshot.local_payment_invoice_id is not None
    assert await test_session.scalar(select(func.count(PaymentInvoice.id))) == 1


@pytest.mark.asyncio
async def test_full_product_sync_queues_remote_deletion_for_recreation(
    test_session,
    created_autopart,
    monkeypatch,
):
    created_autopart.partssoft_product_id = 99001
    await test_session.commit()

    async def fake_fetch_products(*, updated_since):
        assert updated_since is None
        yield []

    monkeypatch.setattr(reconciliation, "_fetch_products", fake_fetch_products)
    result = await reconciliation.sync_partssoft_products(test_session, full=True)

    queued = await test_session.scalar(
        select(PartsSoftProductOutbox).where(
            PartsSoftProductOutbox.autopart_id == created_autopart.id
        )
    )
    assert result["counts"]["remote_missing_queued"] == 1
    assert queued.operation == "upsert"
    assert queued.status == "pending"
    assert queued.external_product_id == 99001


@pytest.mark.asyncio
async def test_full_product_sync_handles_more_than_asyncpg_parameter_limit(
    test_session,
    created_brand,
    monkeypatch,
):
    """Каталог больше 32767 карточек: ``NOT IN (...)`` падал на пределе asyncpg."""
    from sqlalchemy import insert

    from dz_fastapi.models.autopart import AutoPart

    total = 33000
    await test_session.execute(
        insert(AutoPart),
        [
            {
                "brand_id": created_brand.id,
                "oem_number": f"BULK{index}",
                "name": "Массовая",
                "barcode": f"BULK-BARCODE-{index}",
                "partssoft_product_id": 500000 + index,
            }
            for index in range(total)
        ],
    )
    await test_session.commit()

    async def fake_fetch_products(*, updated_since):
        yield []

    monkeypatch.setattr(reconciliation, "_fetch_products", fake_fetch_products)
    result = await reconciliation.sync_partssoft_products(test_session, full=True)

    assert result["counts"]["remote_missing_queued"] == total
    queued = await test_session.scalar(select(func.count(PartsSoftProductOutbox.id)))
    assert queued == total


@pytest.mark.asyncio
async def test_barter_invoice_becomes_a_posted_shipment_outside_1c(
    test_session, created_customers, created_providers, created_autopart, created_brand,
    monkeypatch,
):
    customer, provider = created_customers[0], created_providers[0]
    warehouse = Warehouse(name="Основной склад")
    test_session.add_all([
        warehouse,
        CustomerExternalReference(
            customer_id=customer.id, source_system=PARTS_SOFT_SOURCE,
            external_customer_id=703, is_active=True, is_verified=True,
        ),
        BarterAccount(
            provider_id=provider.id, customer_id=customer.id, name="Бартер",
            start_date=date(2026, 9, 1), unf_operational=True,
        ),
    ])
    await test_session.flush()
    location = StorageLocation(name="A 1", warehouse_id=warehouse.id)
    test_session.add(location)
    await test_session.flush()
    test_session.add_all([
        StockByLocation(
            autopart_id=created_autopart.id, storage_location_id=location.id, quantity=5
        ),
        StockLot(
            autopart_id=created_autopart.id, storage_location_id=location.id,
            initial_quantity=5, remaining_quantity=5,
        ),
    ])
    await test_session.commit()
    item = {
        "oem": created_autopart.oem_number, "make_name": created_brand.name,
        "qnt": 2, "price": 600, "effective_nds_percent": 22,
    }
    rows = [
        {"id": 9100, "customer_id": 703, "no": "9100", "sum": 1200,
         "created_at": "18-09-2026 16:29", "invoice_items": [item]},
        {"id": 9101, "customer_id": 703, "no": "9101", "sum": 1200,
         "created_at": "18-08-2026 16:29", "invoice_items": [item]},
    ]

    async def fake_fetch(endpoint, collection_key, *, since):
        return rows if collection_key == "invoices" else []

    monkeypatch.setattr(service, "_fetch_documents", fake_fetch)
    await service.sync_partssoft_documents(test_session, days=30)
    await service.sync_partssoft_documents(test_session, days=30)

    [shipment] = (await test_session.scalars(select(ShipmentDocument))).all()
    assert shipment.status == ShipmentDocumentStatus.POSTED, shipment.notes
    assert shipment.doc_number == "9100"
    event = await test_session.scalar(select(OneCExchangeEvent))
    assert event.ed_excluded_at is not None
    assert await test_session.scalar(select(func.count(PaymentInvoice.id))) == 0

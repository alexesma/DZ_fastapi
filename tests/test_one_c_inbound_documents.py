import json
from decimal import Decimal
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import func, select

from dz_fastapi.models.inventory import (
    ReturnFromCustomer,
    ReturnToSupplier,
    ShipmentDocument,
    ShipmentDocumentStatus,
    StockDocument,
    StockDocumentStatus,
    StockLot,
    Warehouse,
)
from dz_fastapi.models.one_c import OneCExchangeEvent
from dz_fastapi.models.partner import CustomerOrder, SupplierOrder, SupplierReceipt
from dz_fastapi.models.settings import CompanyProfile
from dz_fastapi.services.inventory_stock import (
    approve_return_from_customer,
    approve_return_to_supplier,
    confirm_return_from_customer,
    confirm_return_to_supplier,
    post_shipment_document,
    post_stock_document,
    ship_return_to_supplier,
)
from dz_fastapi.services.one_c_inbound_documents import import_ready_documents, import_unf_document
from dz_fastapi.services.one_c_odata_inbound import store_inbound_page
from dz_fastapi.services.one_c_odata_reconcile import store_catalog_page
from dz_fastapi.services.supplier_workflow import post_supplier_receipt


@pytest.mark.asyncio
async def test_all_inbound_document_types_and_no_echo(
    test_session, created_autopart, created_customers, created_providers, monkeypatch
):
    """Import every operational type, perform physical movements and verify no duplicate."""
    session = test_session
    monkeypatch.setenv("ONE_C_ED_UNF_NUMBERING", "true")
    company = CompanyProfile(short_name="Тест", inn="7700000001", kpp="770101001")
    warehouse = Warehouse(name="Склад УНФ")
    customer = created_customers[0]
    customer.inn, customer.kpp = "7700000002", "770101002"
    provider = created_providers[0]
    provider.inn, provider.kpp = "7700000003", "770101003"
    session.add_all([company, warehouse])
    await session.flush()
    org, wh, product, customer_ref, provider_ref = (str(uuid4()) for _ in range(5))
    monkeypatch.setenv("ONE_C_WAREHOUSE_GUID_MAP", json.dumps({wh: warehouse.id}))
    for kind, entries in (
        ("organization", [{"ref": org, "inn": company.inn, "kpp": ""}]),
        ("warehouse", [{"ref": wh, "name": warehouse.name},
                       {"ref": str(uuid4()), "name": warehouse.name}]),
        ("product", [{"ref": product, "code": f"DZ-{created_autopart.id}",
                      "article": created_autopart.oem_number}]),
        ("counterparty", [{"ref": customer_ref, "inn": customer.inn, "kpp": customer.kpp},
                          {"ref": provider_ref, "inn": provider.inn, "kpp": provider.kpp}]),
    ):
        await store_catalog_page(session, kind, str(uuid4()), 0, entries)
    snapshots = {}

    async def receive(kind, operation, qty, *, party=None, basis=None):
        ref = str(uuid4())
        number = f"НФ-{len(snapshots) + 1:05d}-{len(snapshots.get(kind, []))}"
        raw = {
            "Ref_Key": ref, "Контрагент_Key": party, "Организация_Key": org,
            "СтруктурнаяЕдиница_Key": wh, "ДокументОснование_Key": basis,
            "СуммаДокумента": qty * 100, "СуммаВключаетНДС": True,
            "Запасы": [{"Номенклатура_Key": product, "Количество": qty,
                        "Цена": 100, "Всего": qty * 100, "СуммаНДС": 0}],
        }
        row = {"ref": ref, "number": number, "date": "2026-12-22T10:00:00",
               "posted": True, "deleted": False, "operation": operation, "data": raw}
        snapshots.setdefault(kind, []).append(row)
        await store_inbound_page(session, kind, str(uuid4()), 0, snapshots[kind])
        result = await import_unf_document(session, kind, ref)
        assert result["created"]
        repeated = await import_unf_document(session, kind, ref)
        assert repeated["id"] == result["id"] and not repeated["created"]
        await session.flush()
        return result["id"], ref

    order_id, _ = await receive("inbound_customer_order", "ЗаказНаПродажу", 2, party=customer_ref)
    supplier_order_id, _ = await receive(
        "inbound_supplier_order", "ЗаказНаЗакупку", 3, party=provider_ref
    )
    stock_id, _ = await receive("inbound_stock_receipt", None, 10)
    shipment_id, shipment_ref = await receive(
        "inbound_sales", "ПродажаПокупателю", 2, party=customer_ref
    )
    receipt_id, receipt_ref = await receive(
        "inbound_receipts", "ПоступлениеОтПоставщика", 3, party=provider_ref
    )
    assert (await session.get(CustomerOrder, order_id)).external_source == "one_c"
    assert (await session.get(SupplierOrder, supplier_order_id)).source_one_c
    assert (await session.get(StockDocument, stock_id)).status == StockDocumentStatus.DRAFT
    assert (await session.get(ShipmentDocument, shipment_id)).status == ShipmentDocumentStatus.DRAFT
    assert (await session.get(SupplierReceipt, receipt_id)).posted_at is None

    await post_stock_document(session, document_id=stock_id)
    await post_shipment_document(session, shipment_id)
    await post_supplier_receipt(session, receipt_id=receipt_id, user=SimpleNamespace(id=None))
    customer_return_id, _ = await receive(
        "inbound_receipts", "ВозвратОтПокупателя", 1, party=customer_ref, basis=shipment_ref
    )
    supplier_return_id, _ = await receive(
        "inbound_sales", "ВозвратПоставщику", 1, party=provider_ref, basis=receipt_ref
    )
    assert (await session.get(ReturnFromCustomer, customer_return_id)).source_one_c
    assert (await session.get(ReturnToSupplier, supplier_return_id)).source_one_c
    await approve_return_from_customer(session, doc_id=customer_return_id)
    await confirm_return_from_customer(session, doc_id=customer_return_id)
    await approve_return_to_supplier(session, doc_id=supplier_return_id)
    await ship_return_to_supplier(session, doc_id=supplier_return_id)
    await confirm_return_to_supplier(session, doc_id=supplier_return_id)
    writeoff_id, _ = await receive("inbound_stock_writeoff", None, 1)
    await post_stock_document(session, document_id=writeoff_id)
    await session.flush()
    quantity = await session.scalar(select(func.sum(StockLot.remaining_quantity)).where(
        StockLot.autopart_id == created_autopart.id
    ))
    assert quantity == Decimal("10")
    events = (await session.scalars(select(OneCExchangeEvent))).all()
    imported = [event for event in events if event.payload.get("unf_origin")]
    assert len(imported) == 8
    for event in imported:
        assert event.ed_unf_ref and event.ed_unf_posted
        assert event.ed_excluded_at and event.ed_message_no is None
    assert not [event for event in events if not event.payload.get("unf_origin")]
    assert (await session.get(ShipmentDocument, shipment_id)).doc_number.startswith("НФ-")
    assert (await import_ready_documents(session, limit=30))["created"] == 0
    changed = snapshots["inbound_sales"]
    changed[0] = {**changed[0], "posted": False}
    await store_inbound_page(session, "inbound_sales", str(uuid4()), 0, changed)
    result = await import_ready_documents(session, limit=30)
    assert result["created"] == 0
    source = next(event for event in imported if event.ed_unf_ref == shipment_ref)
    assert source.ed_last_error and not source.ed_unf_posted
    source_document = await session.get(ShipmentDocument, shipment_id)
    assert source_document.status == ShipmentDocumentStatus.POSTED

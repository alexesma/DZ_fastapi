from uuid import uuid4

import pytest
from sqlalchemy import select

from dz_fastapi.models.one_c import OneCODataCatalogState
from dz_fastapi.services.one_c_enterprise_data_export import event_body_objects
from dz_fastapi.services.one_c_odata_reconcile import (
    catalog_jobs,
    expected_from_objects,
    reconcile_document,
    resolve_payload_catalogs,
    store_catalog_page,
)


@pytest.mark.asyncio
async def test_catalog_match_uses_complete_scan_and_detects_ambiguity(test_session):
    party, contract, product, organization = (str(uuid4()) for _ in range(4))
    company = {"short_name": "DZ", "inn": "7702345678", "kpp": "770201001"}
    customer = {"id": 71, "name": "Тест", "inn": "7701234567", "kpp": "770101001",
                "one_c_contract": {"name": "Договор", "number": "001", "date": "2026-01-15"}}
    payload = {"document_id": 8, "document_number": "8", "document_date": "2026-01-16",
               "customer": customer, "items": [{
                   "autopart": {"id": 90, "oem": "AB-01", "brand": "Brand", "name": "Товар"},
                   "quantity": 2, "price": "12.50",
               }]}
    for kind, row in (
        ("organization", {"ref": organization, "inn": company["inn"], "kpp": company["kpp"]}),
        ("counterparty", {"ref": party, "inn": customer["inn"], "kpp": customer["kpp"]}),
        ("contract", {"ref": contract, "owner": party, "role": "СПокупателем",
                      "number": "001", "date": "2026-01-15T00:00:00",
                      "organization": organization}),
        ("product", {"ref": product, "code": "DZ-90", "article": "AB01"}),
        ("warehouse", {"ref": str(uuid4()), "name": "Основной склад"}),
    ):
        await store_catalog_page(test_session, kind, str(uuid4()), 0, [row])
    matched = await resolve_payload_catalogs(test_session, payload, company)
    assert matched["customer"]["_odata_ref"] == party
    assert matched["customer"]["one_c_contract"]["guid"] == contract
    assert matched["items"][0]["autopart"]["_odata_ref"] == product
    assert not payload["customer"].get("_odata_ref")
    assert await catalog_jobs(test_session) == []
    objects = event_body_objects("customer_order", "posted", matched, company)
    expected = expected_from_objects(objects)
    assert len(objects) == 1  # linked catalogs already exist, send only document
    assert expected["party_ref"] == party
    assert expected["contract_ref"] == contract
    assert expected["lines"][0]["ref"] == product
    state = await test_session.scalar(select(OneCODataCatalogState).where(
        OneCODataCatalogState.kind == "counterparty"
    ))
    state.completed_at = None
    await store_catalog_page(test_session, "counterparty", str(uuid4()), 0, [
        {"ref": party, "inn": customer["inn"], "kpp": customer["kpp"]},
        {"ref": str(uuid4()), "inn": customer["inn"], "kpp": customer["kpp"]},
    ])
    resolved = await resolve_payload_catalogs(test_session, payload, company)
    assert resolved["customer"]["_odata_ref"] == party
    assert resolved["customer"]["one_c_contract"]["guid"] == contract
    payload["customer"]["one_c_contract"]["number"] = "неизвестный"
    with pytest.raises(ValueError, match="неоднозначное"):
        await resolve_payload_catalogs(test_session, payload, company)


@pytest.mark.asyncio
async def test_organization_without_kpp_requires_unique_inn(test_session):
    organization = str(uuid4())
    company = {"inn": "7702345678", "kpp": "770201001"}
    row = {"ref": organization, "inn": company["inn"], "kpp": ""}
    await store_catalog_page(test_session, "organization", str(uuid4()), 0, [row])
    matched = await resolve_payload_catalogs(test_session, {}, company)
    assert matched["_odata_organization_ref"] == organization
    await store_catalog_page(test_session, "organization", str(uuid4()), 0, [
        row, {"ref": str(uuid4()), "inn": company["inn"], "kpp": "770299999"},
    ])
    matched = await resolve_payload_catalogs(test_session, {}, company)
    assert "_odata_organization_ref" not in matched


def test_audit_checks_line_prices_even_when_total_matches():
    ref = str(uuid4())
    expected = {"posted": True, "number": "1", "date": "2026-01-01T00:00:00",
                "total": "20", "lines": [
                    {"ref": ref, "quantity": "2", "price": "10", "amount": "20"},
                ]}
    actual = {**expected, "lines": [
        {"ref": ref, "quantity": "1", "price": "10", "amount": "10"},
        {"ref": ref, "quantity": "1", "price": "10", "amount": "10"},
    ]}
    assert reconcile_document(expected, actual, "sent_xml")["status"] == "matched"
    actual["lines"] = [{"ref": ref, "quantity": "1", "price": "20", "amount": "20"}]
    result = reconcile_document(expected, actual, "sent_xml")
    assert result["status"] == "different"
    assert all(issue["field"] == "lines" for issue in result["issues"])
    incomplete = reconcile_document(expected, {**expected, "lines": None}, "sent_xml")
    assert incomplete["status"] == "incomplete"


@pytest.mark.asyncio
async def test_catalog_page_and_audit_api(async_client, test_session, monkeypatch):
    from datetime import timedelta

    from dz_fastapi.core.time import now_moscow
    from dz_fastapi.models.one_c import OneCExchangeEvent
    from dz_fastapi.services.one_c_enterprise_data_export import event_document_ref

    monkeypatch.setenv("ONE_C_ODATA_BRIDGE_TOKEN", "test-token-" * 4)
    headers = {"X-One-C-Bridge-Token": "test-token-" * 4}
    prefix = "/1c/odata-bridge"
    ref = str(uuid4())
    assert (await async_client.get(f"{prefix}/catalog-jobs", headers=headers)).status_code == 200
    response = await async_client.post(f"{prefix}/catalog-page", headers=headers, json={
        "kind": "product", "scan": str(uuid4()), "offset": 0,
        "rows": [{"ref": ref, "code": "DZ-9", "article": "X", "deleted": False}],
    })
    assert response.status_code == 200
    assert response.json()["complete"] is True
    sent = now_moscow() - timedelta(minutes=5)
    expected = {"number": "DZ000000090", "posted": True, "total": "20",
                "lines": [{"ref": ref, "quantity": "2", "price": "10", "amount": "20"}]}
    event = OneCExchangeEvent(
        entity_type="supplier_receipt", entity_id=90, event_type="posted",
        idempotency_key="odata:audit", payload={"document_id": 90},
        ed_message_no=81, ed_sent_at=sent, ed_transport_confirmed_at=sent,
        ed_unf_received_at=sent, ed_unf_posted=True, ed_odata_expected=expected,
    )
    test_session.add(event)
    await test_session.commit()
    response = await async_client.get(f"{prefix}/pending?include_reconciled=true", headers=headers)
    assert response.status_code == 200
    [job] = response.json()["items"]
    response = await async_client.post(f"{prefix}/observations", headers=headers, json={"items": [{
        "event_id": event.id, "message_no": job["message_no"], "sent_at": job["sent_at"],
        "previous_received_at": job["previous_received_at"],
        "ref": event_document_ref("supplier_receipt", 90), "number": expected["number"],
        "date": sent.isoformat(), "posted": True, "deleted": False,
        "audit": {"total": "20", "lines": [
            {"ref": ref, "quantity": "1", "price": "20", "amount": "20"},
        ]},
    }]})
    assert response.status_code == 200, response.text
    await test_session.refresh(event)
    assert event.ed_odata_audit["status"] == "different"
    assert event.ed_unf_posted is True
    assert event.ed_odata_checked_at is not None
    response = await async_client.get(f"{prefix}/reconciliation?status=different")
    assert response.status_code == 200, response.text
    assert response.json()["counts"] == {"different": 1}
    assert response.json()["unchecked"] == 0
    assert response.json()["items"][0]["event_id"] == event.id


@pytest.mark.asyncio
async def test_balance_snapshot_completes_and_preserves_cost(async_client, monkeypatch):
    monkeypatch.setenv("ONE_C_ODATA_BRIDGE_TOKEN", "test-token-" * 4)
    headers = {"X-One-C-Bridge-Token": "test-token-" * 4}
    prefix = "/1c/odata-bridge"
    response = await async_client.get(f"{prefix}/balance-jobs", headers=headers)
    assert response.status_code == 200, response.text
    job = next(item for item in response.json()["items"] if item["kind"] == "accounting_balance")
    body = {"kind": job["kind"], "scan": job["scan"], "offset": 0, "rows": [{
        "product": str(uuid4()), "organization": str(uuid4()), "warehouse": str(uuid4()),
        "warehouse_type": "StandardODATA.Catalog_СтруктурныеЕдиницы",
        "quantity": "2", "amount": "18.50", "net_amount": "15.00",
    }]}
    response = await async_client.post(f"{prefix}/balance-page", headers=headers, json=body)
    assert response.status_code == 200, response.text
    assert response.json()["complete"]
    response = await async_client.get(f"{prefix}/balances?kind=accounting_balance")
    assert response.status_code == 200, response.text
    data = response.json()
    assert data["snapshot_at"]
    assert data["total"] == 1
    assert data["items"][0]["unit_cost"] == "9.25"
    assert data["items"][0]["autopart_id"] is None


@pytest.mark.asyncio
async def test_inbound_document_full_snapshot(async_client, monkeypatch):
    monkeypatch.setenv("ONE_C_ODATA_BRIDGE_TOKEN", "test-token-" * 4)
    headers = {"X-One-C-Bridge-Token": "test-token-" * 4}
    prefix = "/1c/odata-bridge"
    ref = str(uuid4())
    response = await async_client.get(f"{prefix}/inbound-jobs", headers=headers)
    assert response.status_code == 200
    assert len(response.json()["items"]) == 6
    row = {
        "ref": ref, "number": "НФ-001", "date": "2026-01-15T10:00:00",
        "posted": True, "deleted": False, "operation": "ВозвратОтПокупателя",
        "data": {"Ref_Key": ref, "Запасы": [{"Количество": 1, "Цена": 20}]},
    }
    response = await async_client.post(f"{prefix}/inbound-page", headers=headers, json={
        "kind": "inbound_receipts", "scan": str(uuid4()), "offset": 0, "rows": [row],
    })
    assert response.status_code == 200, response.text
    report = await async_client.get(f"{prefix}/inbound?kind=inbound_receipts")
    assert report.json()["items"][0]["number"] == row["number"]
    assert "data" not in report.json()["items"][0]
    details = await async_client.get(f"{prefix}/inbound/inbound_receipts/{ref}")
    assert details.json()["data"]["Запасы"][0]["Количество"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("from_customer", [True, False])
@pytest.mark.parametrize("historical", [True, False])
async def test_import_return_matches_original_and_prevents_duplicates(
    test_session, created_autopart, created_providers, created_customers,
    from_customer, historical, monkeypatch
):
    from datetime import date
    from decimal import Decimal

    from dz_fastapi.core.time import now_moscow
    from dz_fastapi.models.inventory import (
        ReturnFromCustomer,
        ReturnItem,
        ReturnToSupplier,
        ShipmentDocument,
        ShipmentDocumentItem,
        ShipmentDocumentStatus,
    )
    from dz_fastapi.models.one_c import OneCExchangeEvent
    from dz_fastapi.models.partner import SupplierReceipt, SupplierReceiptItem
    from dz_fastapi.services.one_c_enterprise_data_export import _guid
    from dz_fastapi.services.one_c_inbound_returns import import_ready_returns, import_unf_return
    from dz_fastapi.services.one_c_odata_inbound import store_inbound_page

    product_ref, party_ref, basis_ref, return_ref = (str(uuid4()) for _ in range(4))
    if from_customer:
        basis = ShipmentDocument(customer_id=created_customers[0].id,
                                 status=ShipmentDocumentStatus.POSTED)
        test_session.add(basis)
        await test_session.flush()
        source_item = ShipmentDocumentItem(document_id=basis.id,
                                           autopart_id=created_autopart.id,
                                           quantity=2, price=Decimal("10"))
        kind, operation, entity_type = "inbound_receipts", "ВозвратОтПокупателя", "shipment"
    else:
        basis = SupplierReceipt(provider_id=created_providers[0].id,
                                document_number="SUP-1", document_date=date.today(),
                                posted_at=now_moscow())
        test_session.add(basis)
        await test_session.flush()
        source_item = SupplierReceiptItem(receipt_id=basis.id, autopart_id=created_autopart.id,
                                          received_quantity=2, price=Decimal("10"))
        kind, operation, entity_type = "inbound_sales", "ВозвратПоставщику", "supplier_receipt"
    test_session.add(source_item)
    if historical:
        local_party = created_customers[0] if from_customer else created_providers[0]
        role = "customer" if from_customer else "provider"
        party_ref = _guid("counterparty", f"{role}:{local_party.id}")
        await store_catalog_page(test_session, "counterparty", str(uuid4()), 0, [{
            "ref": party_ref, "name": local_party.name if from_customer else "Поставщик УНФ",
        }])
        source_kind = "inbound_sales" if from_customer else "inbound_receipts"
        await store_inbound_page(test_session, source_kind, str(uuid4()), 0, [{
            "ref": basis_ref, "number": "DZ-001", "date": "2026-01-14T10:00:00",
            "posted": True, "deleted": False,
            "operation": "ПродажаПокупателю" if from_customer else "ПоступлениеОтПоставщика",
            "data": {"Контрагент_Key": party_ref},
        }])
    payload = {"document_id": basis.id}
    if historical and not from_customer:
        payload[role] = {"id": local_party.id, "name": local_party.name}
    event = OneCExchangeEvent(
        entity_type=entity_type, entity_id=basis.id, event_type="posted",
        idempotency_key=f"test-return:{basis_ref}", payload=payload,
        ed_unf_ref=basis_ref, ed_unf_posted=True,
        ed_odata_expected=None if historical else {"party_ref": party_ref},
    )
    test_session.add(event)
    await test_session.flush()
    await store_catalog_page(test_session, "product", str(uuid4()), 0, [{
        "ref": product_ref, "code": f"DZ-{created_autopart.id}",
        "article": created_autopart.oem_number,
    }])
    await store_inbound_page(test_session, kind, str(uuid4()), 0, [{
        "ref": return_ref, "number": "НФ-001", "date": "2026-01-15T10:00:00",
        "posted": True, "deleted": False, "operation": operation,
        "data": {"Контрагент_Key": party_ref, "ДокументОснование_Key": basis_ref,
                 "Запасы": [{"Номенклатура_Key": product_ref, "Количество": 1, "Цена": 10}]},
    }])
    if from_customer:
        monkeypatch.setenv("ONE_C_AUTO_IMPORT_RETURNS", "true")
        assert (await import_ready_returns(test_session))["created"] == 1
        result = await import_unf_return(test_session, kind, return_ref, basis.id, None)
        assert not result["created"]
        assert (await import_ready_returns(test_session))["created"] == 0
    else:
        result = await import_unf_return(test_session, kind, return_ref, basis.id, None)
        assert result["created"] is True
    model = ReturnFromCustomer if from_customer else ReturnToSupplier
    doc = await test_session.get(model, result["id"])
    assert doc.source_one_c and doc.external_id == return_ref
    fk = ReturnItem.return_from_customer_id if from_customer else ReturnItem.return_to_supplier_id
    imported = await test_session.scalar(select(ReturnItem).where(fk == doc.id))
    assert imported.quantity == 1
    assert (await import_unf_return(test_session, kind, return_ref, basis.id, None)) == {
        "id": doc.id, "created": False,
    }


@pytest.mark.asyncio
async def test_existing_customer_contract_requires_unique_owner_and_organization(test_session):
    from dz_fastapi.services.one_c_enterprise_data_export import _guid
    from dz_fastapi.services.one_c_odata_reconcile import existing_customer_contract

    customer = {"id": 71, "name": "Тест"}
    party = _guid("counterparty", "customer:71")
    organization = str(uuid4())
    contract = str(uuid4())
    company = {"inn": "7702345678", "kpp": "770201001"}
    await store_catalog_page(test_session, "organization", str(uuid4()), 0, [
        {"ref": organization, **company},
    ])
    await store_catalog_page(test_session, "counterparty", str(uuid4()), 0, [{"ref": party}])
    row = {"ref": contract, "owner": party, "role": "СПокупателем", "name": "Основной договор",
           "organization": organization}
    await store_catalog_page(test_session, "contract", str(uuid4()), 0, [row])
    assert (await existing_customer_contract(test_session, customer, company))["guid"] == contract
    await store_catalog_page(test_session, "contract", str(uuid4()), 0, [
        row, {**row, "ref": str(uuid4())},
    ])
    assert not await existing_customer_contract(test_session, customer, company)


@pytest.mark.asyncio
async def test_historical_order_reconciliation_excludes_rejected_quantity(
    test_session, created_customers, created_autopart,
):
    from dz_fastapi.models.one_c import OneCExchangeEvent
    from dz_fastapi.models.partner import (
        CUSTOMER_ORDER_ITEM_STATUS,
        CUSTOMER_ORDER_STATUS,
        CustomerOrder,
        CustomerOrderItem,
    )
    from dz_fastapi.services.one_c_odata_reconcile import expected_for_event
    from dz_fastapi.services.one_c_outbox import build_customer_order_snapshot

    order = CustomerOrder(customer_id=created_customers[0].id,
                          status=CUSTOMER_ORDER_STATUS.PROCESSED,
                          items=[CustomerOrderItem(
                              autopart_id=created_autopart.id, oem=created_autopart.oem_number,
                              brand="TEST", requested_qty=5, requested_price=100,
                              ship_qty=2, reject_qty=3, status=CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK,
                          )])
    test_session.add(order)
    await test_session.flush()
    snapshot = await build_customer_order_snapshot(test_session, order.id)
    event = OneCExchangeEvent(entity_type="customer_order", entity_id=order.id,
                              event_type="posted", payload=snapshot, idempotency_key="historical")
    expected, source = await expected_for_event(test_session, event)
    assert source == "historical_snapshot"
    assert expected["lines"][0]["quantity"] == "2"
    assert float(expected["total"]) == 200.0
    assert snapshot["items"][0]["quantity"] == 5


@pytest.mark.asyncio
async def test_unposted_shipment_stock_diagnostics_uses_current_snapshot(test_session):
    from dz_fastapi.core.time import now_moscow
    from dz_fastapi.models.one_c import OneCExchangeEvent
    from dz_fastapi.services.one_c_odata_balances import posting_stock_diagnostics

    product, organization = str(uuid4()), str(uuid4())
    scan = str(uuid4())
    await store_catalog_page(test_session, "warehouse_balance", scan, 0, [
        {"ref": str(uuid4()), "product": product, "organization": organization, "quantity": "2"},
        {"ref": str(uuid4()), "product": product, "organization": str(uuid4()), "quantity": "10"},
    ])
    state = await test_session.scalar(select(OneCODataCatalogState).where(
        OneCODataCatalogState.kind == "warehouse_balance"
    ))
    state.snapshot_at = now_moscow()
    await test_session.flush()
    event = OneCExchangeEvent(entity_type="shipment", entity_id=1, event_type="posted",
                              ed_unf_posted=False, ed_odata_expected={
                                  "organization_ref": organization,
                                  "lines": [{"ref": product, "quantity": "3"}],
                              })
    result = await posting_stock_diagnostics(test_session, event)
    assert result["available"] is True
    assert result["items"][0]["required"] == "3"
    assert result["items"][0]["available"] == "2"


@pytest.mark.asyncio
async def test_missing_contract_does_not_stop_the_comparison(test_session, monkeypatch):
    from dz_fastapi.models.one_c import OneCExchangeEvent
    from dz_fastapi.services import one_c_odata_reconcile as module

    seen = []

    async def build(session, event, payload, company):
        contract = payload["provider"].get("one_c_contract")
        seen.append(contract)
        if not contract:
            raise ValueError("не заполнено поле «договор 1С у поставщика»")
        return {"contract_ref": contract["guid"], "lines": []}

    async def company(*args, **kwargs):
        return {}

    monkeypatch.setattr(module, "_expected_from_payload", build)
    monkeypatch.setattr(
        "dz_fastapi.services.one_c_enterprise_dispatch.event_company_id", company
    )
    monkeypatch.setattr("dz_fastapi.services.one_c_enterprise_dispatch._company", company)
    event = OneCExchangeEvent(entity_type="supplier_receipt", entity_id=1, event_type="posted",
                              payload={"provider": {"id": 1}})

    expected, source = await module.expected_for_event(test_session, event)

    assert source == "historical_snapshot"
    assert expected["contract_ref"] is None
    assert len(seen) == 2

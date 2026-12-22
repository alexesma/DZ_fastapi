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
    with pytest.raises(ValueError, match="неоднозначное"):
        await resolve_payload_catalogs(test_session, payload, company)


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

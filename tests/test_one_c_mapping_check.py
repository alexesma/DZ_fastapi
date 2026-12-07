import pytest

from dz_fastapi.services.one_c_mapping_check import check_payload, format_errors, summarize

COMPANY = {"short_name": "ООО Дракон", "inn": "7701234567", "kpp": "770101001"}


def _receipt(**overrides):
    payload = {
        "document_id": 5,
        "document_number": "П-5",
        "provider": {
            "id": 1,
            "name": "Поставщик",
            "inn": "7707083893",
            "kpp": "770701001",
            "one_c_contract": {"name": "Договор 1", "number": "1", "date": "2026-01-01"},
        },
        "warehouse": {"id": 1, "name": "Основной склад"},
        "items": [
            {
                "item_id": 11,
                "autopart": {"autopart_id": 100, "oem": "412505", "brand": "FA1"},
                "quantity": 4,
                "price": "158.53",
                "vat_rate": "22",
            }
        ],
    }
    payload.update(overrides)
    return payload


def _fields(problems, severity=None):
    return {p["field"] for p in problems if severity in (None, p["severity"])}


def test_correct_receipt_has_no_blocking_problems(monkeypatch):
    monkeypatch.setenv("ONE_C_PHYSICAL_WAREHOUSE_GUID", "00000000-0000-0000-0000-000000000001")
    problems = check_payload("supplier_receipt", "posted", _receipt(), COMPANY)
    assert summarize(problems)["ok"]
    assert problems == []


def test_all_problems_are_collected_with_field_and_line():
    payload = _receipt()
    payload["provider"] = {"id": 1, "name": "Поставщик", "inn": "123"}
    payload["items"] = [
        {"item_id": 11, "oem": "A1", "brand": "X", "quantity": 1.5, "price": 0, "vat_rate": "7"},
    ]
    problems = check_payload("supplier_receipt", "posted", payload, {"inn": "12"})
    errors = _fields(problems, "error")
    assert {"organization", "counterparty", "contract", "nomenclature", "unit", "price", "vat"} <= (
        errors
    )
    text = format_errors(problems)
    assert "[Цена, строка 11]" in text
    assert "[Договор]" in text


def test_placeholder_contract_and_missing_inn_are_warnings_only(monkeypatch):
    monkeypatch.setenv("ONE_C_PHYSICAL_WAREHOUSE_GUID", "g")
    from dz_fastapi.services.one_c_enterprise_dispatch import PLACEHOLDER_CONTRACT_PREFIX

    payload = _receipt()
    payload["provider"] = {
        "id": 1,
        "name": "Поставщик",
        "one_c_contract": {"name": f"{PLACEHOLDER_CONTRACT_PREFIX} 1"},
    }
    problems = check_payload("supplier_receipt", "posted", payload, COMPANY)
    summary = summarize(problems)
    assert summary["ok"] and summary["warnings"] >= 2
    assert format_errors(problems) == ""


def test_customer_shipment_needs_no_supplier_contract_but_warns_without_customer_contract():
    payload = {
        "document_id": 7,
        "document_number": "Р-7",
        "customer": {"id": 2, "name": "Клиент", "inn": "7728168971", "kpp": "772801001"},
        "warehouse": {"name": "Основной склад"},
        "items": [
            {
                "item_id": 1,
                "autopart": {"autopart_id": 5, "oem": "A", "brand": "B"},
                "quantity": 2,
                "price": "10",
                "vat_rate": "none",
            }
        ],
    }
    problems = check_payload("shipment", "posted", payload, COMPANY)
    assert any(p["field"] == "contract" and p["severity"] == "warning" for p in problems)
    assert "contract" not in _fields(problems, "error")


def test_cancelled_event_may_have_no_lines():
    payload = _receipt(items=[])
    assert "nomenclature" not in _fields(
        check_payload("supplier_receipt", "cancelled", payload, COMPANY), "error"
    )
    assert "nomenclature" in _fields(
        check_payload("supplier_receipt", "posted", payload, COMPANY), "error"
    )


@pytest.mark.parametrize("rate", ["0", "10", "20", "22", "none", "22.00"])
def test_known_vat_rates_pass(rate):
    payload = _receipt()
    payload["items"][0]["vat_rate"] = rate
    assert "vat" not in _fields(check_payload("supplier_receipt", "posted", payload, COMPANY))

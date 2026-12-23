"""Pure EnterpriseData serializers: required references and stable identities."""

from xml.etree import ElementTree as ET

import pytest

from dz_fastapi.services.one_c_enterprise_data_export import (
    DATA_NS,
    event_body_objects,
    event_document_ref,
    object_xml,
    preview_outbox_event,
)

COMPANY = {"short_name": "Драгонзап", "inn": "1234567890", "kpp": "123456789"}
PARTY = {"id": 42, "name": "Контрагент", "inn": "1234567890"}
ITEM = {
    "item_id": 77,
    "autopart": {"autopart_id": 5, "brand": "TEST", "oem": "A-123", "name": "Деталь"},
    "quantity": 2,
    "price": "100.00",
    "vat_rate": "22",
}
PROVIDER = {
    **PARTY,
    "one_c_contract": {
        "name": "Договор поставки 42",
        "number": "42/26",
        "date": "2026-01-01",
    },
}
DOCUMENT = {
    "document_id": 123,
    "document_number": "ДЗ-123",
    "document_date": "2026-10-26",
    "items": [ITEM],
    "customer": PARTY,
    "provider": PROVIDER,
    "warehouse": {"name": "Основной склад"},
}


def _value(root: ET.Element, path: str) -> str | None:
    node = root.find("/".join(f"{{{DATA_NS}}}{part}" for part in path.split("/")))
    return node.text if node is not None else None


@pytest.mark.parametrize(
    "kind,party_path",
    [
        ("Документ.ЗаказКлиента", "Контрагент/Наименование"),
        ("Документ.ЗаказПоставщику", "КлючевыеСвойства/Контрагент/Наименование"),
        ("Документ.РеализацияТоваровУслуг", "Контрагент/Наименование"),
        ("Документ.ПоступлениеТоваровУслуг", "КлючевыеСвойства/Контрагент/Наименование"),
    ],
)
def test_document_references_and_stable_guid(kind: str, party_path: str):
    first = ET.fromstring(object_xml(kind, DOCUMENT, COMPANY))
    second = ET.fromstring(object_xml(kind, DOCUMENT, COMPANY))

    assert first.tag == f"{{{DATA_NS}}}{kind}"
    assert _value(first, party_path) == "Контрагент"
    assert _value(first, "КлючевыеСвойства/Дата") == "2026-10-26T00:00:00"
    assert _value(first, "КлючевыеСвойства/Номер") == "DZ000000123"
    assert _value(first, "ОбщиеСвойстваОбъектовФормата/Комментарий") == (
        "Исходный номер DragonZap: ДЗ-123"
    )
    assert _value(first, "КлючевыеСвойства/Ссылка") == _value(second, "КлючевыеСвойства/Ссылка")
    assert _value(first, "Товары/Строка/ДанныеНоменклатуры/Номенклатура/Артикул") == "A-123"
    assert _value(first, "Товары/Строка/Количество") == "2"
    assert _value(first, "Склад/Наименование") == "Основной склад"


def test_order_warehouse_is_mirrored_as_its_own_unf_warehouse(monkeypatch):
    monkeypatch.delenv("ONE_C_WAREHOUSE_GUIDS", raising=False)
    document = {**DOCUMENT, "warehouse": {"id": 2, "name": "Склад Заказа"}}
    first = ET.fromstring(object_xml("Документ.ПоступлениеТоваровУслуг", document, COMPANY))
    second = ET.fromstring(object_xml("Документ.ПоступлениеТоваровУслуг", document, COMPANY))
    assert _value(first, "Склад/Наименование") == "Склад Заказа"
    assert _value(first, "Склад/Ссылка")
    assert _value(first, "Склад/Ссылка") == _value(second, "Склад/Ссылка")

    guid = "11111111-2222-3333-4444-555555555555"
    monkeypatch.setenv("ONE_C_WAREHOUSE_GUIDS", '{"Склад Заказа": "%s"}' % guid)
    root = ET.fromstring(object_xml("Документ.ПоступлениеТоваровУслуг", document, COMPANY))
    assert _value(root, "Склад/Ссылка") == guid


def test_unnumbered_supplier_receipt_keeps_stable_unf_number():
    document = {**DOCUMENT, "document_number": None}
    root = ET.fromstring(object_xml("Документ.ПоступлениеТоваровУслуг", document, COMPANY))
    assert _value(root, "КлючевыеСвойства/Номер") == "DZ000000123"
    assert _value(root, "ОбщиеСвойстваОбъектовФормата/Комментарий") is None


def test_supplier_receipt_with_zero_price_is_rejected_before_transfer():
    document = {**DOCUMENT, "items": [{**ITEM, "price": "0.00"}]}
    with pytest.raises(ValueError, match="не указана положительная цена"):
        object_xml("Документ.ПоступлениеТоваровУслуг", document, COMPANY)


def test_supplier_receipt_price_is_derived_from_total_when_missing():
    item = {**ITEM, "price": None, "total_price_with_vat": "250.00"}
    document = {**DOCUMENT, "items": [item]}
    root = ET.fromstring(object_xml("Документ.ПоступлениеТоваровУслуг", document, COMPANY))
    assert _value(root, "Товары/Строка/Цена") == "125.00"
    assert _value(root, "Товары/Строка/Сумма") == "250.00"

    # Historical UПД may contain a unit price before VAT and the gross total.
    legacy = {**DOCUMENT, "items": [{**item, "price": "100.00"}]}
    root = ET.fromstring(object_xml("Документ.ПоступлениеТоваровУслуг", legacy, COMPANY))
    assert _value(root, "Товары/Строка/Цена") == "125.00"

    nothing = {**DOCUMENT, "items": [{**ITEM, "price": None}]}
    with pytest.raises(ValueError, match="не указана положительная цена"):
        object_xml("Документ.ПоступлениеТоваровУслуг", nothing, COMPANY)


def test_document_with_unresolved_catalogue_item_is_rejected_before_transfer():
    raw_item = {
        **ITEM,
        "autopart": {
            "autopart_id": None,
            "brand": "GRASS",
            "oem": "126068",
            "name": "Позиция из документа поставщика",
        },
    }
    with pytest.raises(ValueError, match="Не определена карточка номенклатуры.*GRASS 126068"):
        object_xml(
            "Документ.ПоступлениеТоваровУслуг",
            {**DOCUMENT, "items": [raw_item]},
            COMPANY,
        )


def test_warehouse_reference_carries_unf_guid_when_configured(monkeypatch):
    guid = "6f1c6a0e-4d5b-4c58-9a0b-1f2e3d4c5b6a"
    monkeypatch.setenv("ONE_C_PHYSICAL_WAREHOUSE_GUID", guid)
    root = ET.fromstring(object_xml("Документ.ПоступлениеТоваровУслуг", DOCUMENT, COMPANY))
    assert _value(root, "Склад/Ссылка") == guid
    assert _value(root, "Склад/Наименование") == "Основной склад"

    monkeypatch.delenv("ONE_C_PHYSICAL_WAREHOUSE_GUID")
    root = ET.fromstring(object_xml("Документ.ПоступлениеТоваровУслуг", DOCUMENT, COMPANY))
    assert _value(root, "Склад/Ссылка") is None


def test_directory_objects_are_stable():
    customer = ET.fromstring(object_xml("Справочник.Контрагенты", PARTY))
    product = ET.fromstring(object_xml("Справочник.Номенклатура", ITEM["autopart"]))

    assert _value(customer, "КлючевыеСвойства/Наименование") == "Контрагент"
    assert _value(customer, "КлючевыеСвойства/Ссылка")
    assert _value(product, "КлючевыеСвойства/Артикул") == "A-123"
    assert _value(product, "КлючевыеСвойства/Ссылка")
    assert _value(product, "ЕдиницаИзмерения/ДанныеКлассификатора/Код") == "796"


def test_counterparty_identity_is_shared_between_customer_and_provider_roles():
    customer = ET.fromstring(object_xml("Справочник.Контрагенты", {**PARTY, "kind": "customer"}))
    provider = ET.fromstring(object_xml("Справочник.Контрагенты", {**PARTY, "kind": "provider"}))
    assert _value(customer, "КлючевыеСвойства/Ссылка") == _value(
        provider, "КлючевыеСвойства/Ссылка"
    )


def test_line_identity_includes_document_identity():
    first = ET.fromstring(object_xml("Документ.РеализацияТоваровУслуг", DOCUMENT, COMPANY))
    second = ET.fromstring(
        object_xml("Документ.РеализацияТоваровУслуг", {**DOCUMENT, "document_id": 124}, COMPANY)
    )
    assert _value(first, "Товары/Строка/ИдентификаторСтроки") != _value(
        second, "Товары/Строка/ИдентификаторСтроки"
    )


def test_unsupported_correction_is_not_serialized_as_incomplete_document():
    with pytest.raises(ValueError, match="не реализован"):
        object_xml("Документ.КорректировкаРеализацииТоваров", DOCUMENT, COMPANY)


def test_outbox_preview_maps_supported_posted_and_cancelled_events():
    shipment = ET.fromstring(preview_outbox_event("shipment", "posted", DOCUMENT, COMPANY))
    receipt = ET.fromstring(preview_outbox_event("supplier_receipt", "posted", DOCUMENT, COMPANY))
    assert shipment.tag == f"{{{DATA_NS}}}Документ.РеализацияТоваровУслуг"
    assert receipt.tag == f"{{{DATA_NS}}}Документ.ПоступлениеТоваровУслуг"
    cancelled = ET.fromstring(preview_outbox_event("shipment", "cancelled", DOCUMENT, COMPANY))
    assert cancelled.find(f"{{{DATA_NS}}}Проведен").text == "false"
    with pytest.raises(ValueError, match="проведение и отмену"):
        preview_outbox_event("shipment", "updated", DOCUMENT, COMPANY)
    with pytest.raises(ValueError, match="пока не реализована"):
        preview_outbox_event("shipment_correction", "posted", DOCUMENT, COMPANY)


@pytest.mark.parametrize(
    "entity_type,object_type",
    [
        ("customer_order", "Документ.ЗаказКлиента"),
        ("supplier_order", "Документ.ЗаказПоставщику"),
        ("customer_return", "Документ.ВозвратТоваровОтПокупателя"),
        ("supplier_return", "Документ.ВозвратТоваровПоставщику"),
    ],
)
def test_extended_document_types_are_serialized(entity_type, object_type):
    root = ET.fromstring(preview_outbox_event(entity_type, "posted", DOCUMENT, COMPANY))
    assert root.tag == f"{{{DATA_NS}}}{object_type}"
    assert _value(root, "Проведен") == "true"


def test_stock_adjustment_reference_matches_serialized_document():
    payload = {
        **DOCUMENT,
        "document_type": "manual_receipt",
        "items": [{**ITEM, "cost_price": "100.00"}],
    }
    root = ET.fromstring(preview_outbox_event("stock_document", "posted", payload, COMPANY))
    assert root.tag == f"{{{DATA_NS}}}Документ.ОприходованиеТоваров"
    assert _value(root, "КлючевыеСвойства/Ссылка") == event_document_ref(
        "stock_document", payload["document_id"], payload
    )


def test_stock_receipt_exports_cost_and_quantity_with_stable_references():
    payload = {
        **DOCUMENT,
        "document_type": "manual_receipt",
        # A stock receipt uses acquisition cost, even if a price is also present.
        "items": [{**ITEM, "price": "999.00", "cost_price": "100.00"}],
    }
    first = event_body_objects("stock_document", "posted", payload, COMPANY)
    second = event_body_objects("stock_document", "posted", payload, COMPANY)
    assert [node.tag.rsplit("}", 1)[-1] for node in first] == [
        "Справочник.Номенклатура", "Документ.ОприходованиеТоваров",
    ]
    document = first[-1]
    assert _value(document, "Товары/Строка/Количество") == "2"
    assert _value(document, "Товары/Строка/Цена") == "100.00"
    assert _value(document, "Товары/Строка/Сумма") == "200.00"
    assert _value(document, "Проведен") == "true"
    assert _value(document, "Товары/Строка/ЕдиницаИзмерения/ДанныеКлассификатора/Код") == "796"
    assert _value(document, "Товары/Строка/ДанныеНоменклатуры/Номенклатура/Ссылка") == (
        _value(first[0], "КлючевыеСвойства/Ссылка")
    )
    assert [ET.tostring(node) for node in first] == [ET.tostring(node) for node in second]


def test_supplier_receipt_sends_contract_before_document():
    objects = event_body_objects("supplier_receipt", "posted", DOCUMENT, COMPANY)
    kinds = [node.tag.rsplit("}", 1)[-1] for node in objects]
    assert kinds == [
        "Справочник.Контрагенты",
        "Справочник.Договоры",
        "Справочник.Номенклатура",
        "Документ.ПоступлениеТоваровУслуг",
    ]
    contract = objects[1]
    receipt = objects[-1]
    assert _value(contract, "КлючевыеСвойства/ВидДоговора") == "СПоставщиком"
    assert _value(contract, "КлючевыеСвойства/Номер") == "42/26"
    assert _value(receipt, "ДанныеВзаиморасчетов/Договор/Ссылка") == _value(
        contract, "КлючевыеСвойства/Ссылка"
    )


def test_existing_one_c_contract_is_referenced_without_rewriting_it():
    provider = {
        **PROVIDER,
        "one_c_contract": {
            **PROVIDER["one_c_contract"],
            "guid": "5bd6a8b9-642b-4b56-94ef-a40cfcc96467",
        },
    }
    objects = event_body_objects(
        "supplier_receipt", "posted", {**DOCUMENT, "provider": provider}, COMPANY
    )
    assert "Справочник.Договоры" not in [node.tag.rsplit("}", 1)[-1] for node in objects]
    assert _value(objects[-1], "ДанныеВзаиморасчетов/Договор/Ссылка") == (
        "5bd6a8b9-642b-4b56-94ef-a40cfcc96467"
    )


def test_supplier_receipt_without_contract_fails_before_send():
    with pytest.raises(ValueError, match="договор 1С"):
        event_body_objects("supplier_receipt", "posted", {**DOCUMENT, "provider": PARTY}, COMPANY)


def test_receipt_carries_the_supplier_document_number_and_date():
    document = {**DOCUMENT, "document_number": "УПД-555/А"}
    root = ET.fromstring(object_xml("Документ.ПоступлениеТоваровУслуг", document, COMPANY))
    key = root.find(f"{{{DATA_NS}}}КлючевыеСвойства")
    # Порядок задан схемой: данные входящего документа стоят перед контрагентом.
    assert [child.tag.rsplit("}", 1)[-1] for child in key][-2:] == [
        "ДанныеВходящегоДокумента",
        "Контрагент",
    ]
    assert _value(
        root, "КлючевыеСвойства/ДанныеВходящегоДокумента/НомерВходящегоДокумента"
    ) == "УПД-555/А"
    assert _value(
        root, "КлючевыеСвойства/ДанныеВходящегоДокумента/ДатаВходящегоДокумента"
    ) == "2026-10-26"

    unnumbered = ET.fromstring(
        object_xml(
            "Документ.ПоступлениеТоваровУслуг",
            {**DOCUMENT, "document_number": None},
            COMPANY,
        )
    )
    assert unnumbered.find(
        f"{{{DATA_NS}}}КлючевыеСвойства/{{{DATA_NS}}}ДанныеВходящегоДокумента"
    ) is None


def test_customer_order_references_contract_without_changing_document_identity():
    customer = {**PARTY, "one_c_contract": {"number": "7", "date": "2026-02-01"}}
    objects = event_body_objects(
        "customer_order", "posted", {**DOCUMENT, "customer": customer}, COMPANY
    )
    contract, order = objects[1], objects[-1]
    assert _value(contract, "КлючевыеСвойства/ВидДоговора") == "СПокупателем"
    assert _value(order, "ДанныеВзаиморасчетов/Договор/Номер") == "7"
    assert _value(order, "ДанныеВзаиморасчетов/Договор/Ссылка") == _value(
        contract, "КлючевыеСвойства/Ссылка"
    )
    assert _value(order, "КлючевыеСвойства/Ссылка") == event_document_ref("customer_order", 123)
    fields = [child.tag.rsplit("}", 1)[-1] for child in order]
    settlements = fields.index("ДанныеВзаиморасчетов")
    assert fields.index("Контрагент") < settlements < fields.index("Товары")


def test_supplier_document_contracts_have_distinct_references():
    references = []
    for contract_id in (1, 2):
        provider = {
            **PROVIDER,
            "one_c_contract": {**PROVIDER["one_c_contract"], "id": contract_id},
        }
        objects = event_body_objects(
            "supplier_receipt", "posted", {**DOCUMENT, "provider": provider}, COMPANY
        )
        contract, receipt = objects[1], objects[-1]
        reference = _value(contract, "КлючевыеСвойства/Ссылка")
        assert reference
        assert _value(receipt, "ДанныеВзаиморасчетов/Договор/Ссылка") == reference
        references.append(reference)
    assert references[0] != references[1]


def test_sale_references_the_customer_contract_and_order():
    customer = {
        **PARTY,
        "one_c_contract": {"name": "Договор продажи", "number": "7", "date": "2026-02-01"},
    }
    document = {
        **DOCUMENT,
        "customer": customer,
        "customer_order": {"document_id": 9, "document_date": "2026-10-20T11:00:00"},
    }
    objects = event_body_objects("shipment", "posted", document, COMPANY)
    kinds = [node.tag.rsplit("}", 1)[-1] for node in objects]
    assert kinds == [
        "Справочник.Контрагенты",
        "Справочник.Договоры",
        "Справочник.Номенклатура",
        "Документ.РеализацияТоваровУслуг",
    ]
    contract, sale = objects[1], objects[-1]
    assert _value(contract, "КлючевыеСвойства/ВидДоговора") == "СПокупателем"
    assert _value(sale, "ДанныеВзаиморасчетов/Договор/Ссылка") == _value(
        contract, "КлючевыеСвойства/Ссылка"
    )
    assert _value(sale, "Заказ/Ссылка") == event_document_ref("customer_order", 9)
    assert _value(sale, "Заказ/Номер") == "DZ000000009"
    # Схема: Контрагент → ДанныеВзаиморасчетов → Заказ → … → Товары.
    order = [child.tag.rsplit("}", 1)[-1] for child in sale]
    assert order.index("ДанныеВзаиморасчетов") < order.index("Заказ") < order.index("Товары")


def test_sale_without_contract_and_order_is_sent_as_before():
    objects = event_body_objects("shipment", "posted", DOCUMENT, COMPANY)
    kinds = [node.tag.rsplit("}", 1)[-1] for node in objects]
    assert "Справочник.Договоры" not in kinds
    sale = objects[-1]
    settlements = sale.find(f"{{{DATA_NS}}}ДанныеВзаиморасчетов")
    assert settlements is not None and len(settlements) == 0
    assert sale.find(f"{{{DATA_NS}}}Заказ") is None


def test_marked_return_carries_each_scanned_unit_in_enterprise_data():
    code_a = "010460123456789021ABCDEFGHIJKLM"
    code_b = "010460123456789021NOPQRSTUVWXYZ"
    document = {
        **DOCUMENT,
        "items": [{**ITEM, "marking_codes": [code_a, code_b]}],
    }

    result = ET.fromstring(
        object_xml("Документ.ВозвратТоваровОтПокупателя", document, COMPANY)
    )
    rows = result.findall(
        f"{{{DATA_NS}}}МаркировкиУпаковок/{{{DATA_NS}}}Строка"
    )

    assert len(rows) == 2
    assert [_value(row, "МаркировкаУпаковки/ДанныеНоменклатуры/Штрихкод") for row in rows] == [
        code_a,
        code_b,
    ]
    assert {_value(row, "НомерСтрокиДокумента") for row in rows} == {"1"}
    assert {
        _value(row, "МаркировкаУпаковки/ТипУпаковки") for row in rows
    } == {"МаркированныйТовар"}
    assert {
        _value(row, "МаркировкаУпаковки/ТипШтрихкода") for row in rows
    } == {"GS1_DataMatrix"}


def test_marked_return_rejects_incomplete_unit_list():
    document = {
        **DOCUMENT,
        "items": [{**ITEM, "marking_codes": ["010460123456789021ABCDEFGHIJKLM"]}],
    }

    with pytest.raises(ValueError, match="Число КИ"):
        object_xml("Документ.ВозвратТоваровПоставщику", document, COMPANY)


def test_writeoff_package_uses_centimeters_in_catalogue_and_document():
    package = {**ITEM["autopart"], "brand": "DRAGONZAP", "oem": "DZPACKAGE"}
    document = {
        **DOCUMENT,
        "document_type": "manual_writeoff",
        "items": [{**ITEM, "autopart": package, "quantity": 60, "cost_price": "0.05"}],
    }

    catalogue, writeoff = event_body_objects("stock_document", "posted", document, COMPANY)
    assert writeoff.tag == f"{{{DATA_NS}}}Документ.СписаниеЗапасов"
    assert _value(writeoff, "КлючевыеСвойства/ВидОперации") == "СписаниеСобственныхТоваров"
    assert _value(writeoff, "Товары/Строка/ТипЗапасов") == "СобственныеТовары"
    unit = "ЕдиницаИзмерения/ДанныеКлассификатора/Код"
    assert _value(catalogue, unit) == "004"
    assert _value(writeoff, f"Товары/Строка/{unit}") == "004"
    assert _value(writeoff, "Товары/Строка/Количество") == "60"


def test_vat_none_is_exported_as_not_taxable():
    from xml.etree import ElementTree as ET

    from dz_fastapi.services.one_c_enterprise_data_export import _vat

    def fields(rate):
        parent = ET.Element("Строка")
        _vat(parent, rate)
        return {node.tag.rsplit("}", 1)[-1]: node.text for node in list(parent)[0]}

    assert fields("none") == {
        "РасчетнаяСтавка": "false",
        "НеОблагается": "true",
        "ВидСтавки": "Общая",
    }
    assert fields("22")["Ставка"] == "22"
    assert fields("22")["НеОблагается"] == "false"

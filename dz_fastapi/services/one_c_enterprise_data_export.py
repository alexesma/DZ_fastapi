"""EnterpriseData 1.22 object serialization for the DragonZap-owned data.

The emitted object order and required fields follow the official 1C XSD.
The caller must still negotiate each object type with the target UNF node
before placing a Body in the FTP exchange.
"""

from __future__ import annotations

import json
from datetime import date, datetime
from decimal import Decimal
from os import getenv
from typing import Any
from uuid import NAMESPACE_URL, uuid5
from xml.etree import ElementTree as ET

from dz_fastapi.services.marking_code_parse import return_unit_codes

DATA_NS = "http://v8.1c.ru/edi/edi_stnd/EnterpriseData/1.22"
SUPPORTED_OBJECTS = frozenset(
    {
        "Справочник.Контрагенты",
        "Справочник.Договоры",
        "Справочник.Номенклатура",
        "Документ.ЗаказКлиента",
        "Документ.ЗаказПоставщику",
        "Документ.РеализацияТоваровУслуг",
        "Документ.ПоступлениеТоваровУслуг",
        "Документ.ВозвратТоваровОтПокупателя",
        "Документ.ВозвратТоваровПоставщику",
        "Документ.ОприходованиеТоваров",
        "Документ.СписаниеЗапасов",
    }
)


def _tag(name: str) -> str:
    return f"{{{DATA_NS}}}{name}"


def _add(parent: ET.Element, name: str, value: Any = None) -> ET.Element:
    node = ET.SubElement(parent, _tag(name))
    if value is not None:
        node.text = str(value)
    return node


def _required(value: Any, label: str) -> str:
    result = str(value or "").strip()
    if not result:
        raise ValueError(f"Для EnterpriseData не заполнено поле «{label}»")
    return result


def _optional(parent: ET.Element, name: str, value: Any) -> None:
    if value is not None and str(value).strip():
        _add(parent, name, value)


def _guid(kind: str, identity: Any) -> str:
    return str(uuid5(NAMESPACE_URL, f"https://dragonzap.online/1c/{kind}/{identity}"))


def _datetime(value: Any) -> str:
    if isinstance(value, datetime):
        return value.replace(tzinfo=None).isoformat(timespec="seconds")
    if isinstance(value, date):
        return datetime.combine(value, datetime.min.time()).isoformat(timespec="seconds")
    raw = _required(value, "дата документа")
    if "T" not in raw:
        return f"{raw}T00:00:00"
    return raw[:19]


def _decimal(value: Any) -> str:
    return format(Decimal(str(value or "0")), "f")


def _amount(items: list[dict[str, Any]]) -> Decimal:
    total = Decimal("0")
    for item in items:
        quantity = Decimal(str(item.get("quantity") or item.get("requested_qty") or 0))
        if item.get("total_price_with_vat") is not None:
            total += Decimal(str(item["total_price_with_vat"]))
        else:
            total += quantity * Decimal(str(item.get("price") or item.get("requested_price") or 0))
    return total


def _organization(parent: ET.Element, company: dict[str, Any]) -> None:
    org = _add(parent, "Организация")
    _optional(org, "Ссылка", company.get("_odata_ref"))
    name = company.get("short_name") or company.get("full_name")
    _add(org, "Наименование", _required(name, "наименование организации"))
    _optional(org, "НаименованиеСокращенное", company.get("short_name"))
    _optional(org, "НаименованиеПолное", company.get("full_name"))
    _optional(org, "ИНН", company.get("inn"))
    _optional(org, "КПП", company.get("kpp"))
    _add(
        org,
        "ЮридическоеФизическоеЛицо",
        "ФизическоеЛицо" if company.get("is_individual_entrepreneur") else "ЮридическоеЛицо",
    )


def _counterparty_key(parent: ET.Element, party: dict[str, Any], kind: str) -> None:
    name = party.get("legal_name") or party.get("name")
    inn = str(party.get("inn") or "").strip()
    kpp = str(party.get("kpp") or "").strip()
    # Один и тот же контрагент может быть клиентом и поставщиком DragonZap.
    # ИНН/КПП объединяют роли; локальный id нужен только без налогового ключа.
    identity = (
        f"inn:{inn}:kpp:{kpp}" if inn else (f"{kind}:{party['id']}" if party.get("id") else None)
    )
    _optional(parent, "Ссылка", party.get("_odata_ref") or (
        _guid("counterparty", identity) if identity else None
    ))
    _add(parent, "Наименование", _required(name, "наименование контрагента"))
    _optional(parent, "НаименованиеПолное", party.get("legal_name"))
    _optional(parent, "ИНН", party.get("inn"))
    _optional(parent, "КПП", party.get("kpp"))
    _add(
        parent,
        "ЮридическоеФизическоеЛицо",
        "ФизическоеЛицо" if len(inn) == 12 else "ЮридическоеЛицо",
    )


def _product_key(parent: ET.Element, item: dict[str, Any]) -> None:
    product = item.get("physical") or item.get("autopart") or item
    product_id = product.get("autopart_id") or product.get("id")
    article = product.get("oem") or product.get("oem_number") or item.get("oem")
    brand = product.get("brand") or item.get("brand")
    title = product.get("name") or item.get("name")
    name = " ".join(str(v).strip() for v in (brand, article, title) if v)
    if not product_id:
        label = " ".join(str(v).strip() for v in (brand, article) if v) or "без реквизитов"
        raise ValueError(f"Не определена карточка номенклатуры для позиции {label}")
    _add(parent, "Ссылка", product.get("_odata_ref") or _guid("autopart", product_id))
    _optional(parent, "НаименованиеПолное", name)
    _optional(parent, "КодВПрограмме", f"DZ-{product_id}" if product_id else None)
    _optional(parent, "Артикул", article)
    _add(parent, "Наименование", _required(name, "наименование номенклатуры"))


def _currency_key(parent: ET.Element) -> None:
    classifier = _add(parent, "ДанныеКлассификатора")
    _add(classifier, "Код", "643")
    _add(classifier, "Наименование", "Российский рубль")


def _currency(parent: ET.Element) -> None:
    _currency_key(_add(parent, "Валюта"))


def _supplier_contract_key(
    parent: ET.Element,
    provider: dict[str, Any],
    company: dict[str, Any],
) -> None:
    contract = provider.get("one_c_contract") or {}
    name = _required(contract.get("name"), "договор 1С у поставщика")
    provider_id = _required(provider.get("id"), "ID поставщика для договора 1С")
    generated_ref = (
        _guid("supplier-document-contract", contract["id"])
        if contract.get("id")
        else _guid("supplier-contract", provider_id)
    )
    _add(parent, "Ссылка", contract.get("guid") or generated_ref)
    _add(parent, "ВидДоговора", "СПоставщиком")
    _organization(parent, company)
    _counterparty_key(_add(parent, "Контрагент"), provider, "provider")
    _currency_key(_add(parent, "ВалютаВзаиморасчетов"))
    _add(parent, "Наименование", name)
    _optional(parent, "Дата", contract.get("date"))
    _optional(parent, "Номер", contract.get("number"))


def _customer_contract(customer: dict[str, Any]) -> dict[str, Any] | None:
    """Договор покупателя, если он задан в карточке клиента."""
    contract = customer.get("one_c_contract") or {}
    if contract.get("guid") or contract.get("name") or contract.get("number"):
        return contract
    return None


def _customer_contract_key(
    parent: ET.Element,
    customer: dict[str, Any],
    company: dict[str, Any],
) -> None:
    contract = customer.get("one_c_contract") or {}
    customer_id = _required(customer.get("id"), "ID клиента для договора 1С")
    name = contract.get("name") or contract.get("number") or "Основной договор"
    _add(parent, "Ссылка", contract.get("guid") or _guid("customer-contract", customer_id))
    _add(parent, "ВидДоговора", "СПокупателем")
    _organization(parent, company)
    _counterparty_key(_add(parent, "Контрагент"), customer, "customer")
    _currency_key(_add(parent, "ВалютаВзаиморасчетов"))
    _add(parent, "Наименование", name)
    _optional(parent, "Дата", contract.get("date"))
    _optional(parent, "Номер", contract.get("number"))


def _customer_settlements(
    parent: ET.Element,
    customer: dict[str, Any],
    company: dict[str, Any],
) -> None:
    data = _add(parent, "ДанныеВзаиморасчетов")
    if _customer_contract(customer) is None:
        return
    _customer_contract_key(_add(data, "Договор"), customer, company)
    _currency_key(_add(data, "ВалютаВзаиморасчетов"))


def _customer_order_key(
    parent: ET.Element,
    order: dict[str, Any],
    company: dict[str, Any],
) -> None:
    """Ссылка на заказ клиента, уже переданный в УНФ."""
    node = _add(parent, "Заказ")
    _add(node, "Ссылка", order.get("_unf_ref") or _guid("customer-order", order["document_id"]))
    _add(node, "Дата", _datetime(order.get("document_date")))
    _add(node, "Номер", order.get("accounting_number") or _one_c_number(order["document_id"]))
    _organization(node, company)


def _incoming_document(key: ET.Element, payload: dict[str, Any]) -> None:
    """Номер и дата документа поставщика: по ним бухгалтерия находит счёт-фактуру."""
    number = str(payload.get("document_number") or "").strip()
    if not number:
        return
    data = _add(key, "ДанныеВходящегоДокумента")
    _add(data, "НомерВходящегоДокумента", number[:256])
    date_value = payload.get("document_date")
    if date_value:
        _add(data, "ДатаВходящегоДокумента", _datetime(date_value)[:10])


def _supplier_settlements(
    parent: ET.Element,
    provider: dict[str, Any],
    company: dict[str, Any],
) -> None:
    data = _add(parent, "ДанныеВзаиморасчетов")
    _supplier_contract_key(_add(data, "Договор"), provider, company)
    _currency_key(_add(data, "ВалютаВзаиморасчетов"))


def _unit(parent: ET.Element, item: dict[str, Any]) -> None:
    product = item.get("physical") or item.get("autopart") or item
    package_in_cm = (
        str(product.get("brand") or "").upper() == "DRAGONZAP"
        and product.get("oem") == "DZPACKAGE"
    )
    unit = _add(parent, "ЕдиницаИзмерения")
    classifier = _add(unit, "ДанныеКлассификатора")
    _add(classifier, "Код", "004" if package_in_cm else "796")
    _add(classifier, "Наименование", "см" if package_in_cm else "шт")


def _vat(parent: ET.Element, rate: Any = "22") -> None:
    if rate is None:
        return
    if str(rate).strip().lower() in {"none", "no_vat", "без ндс"}:
        vat = _add(parent, "СтавкаНДС")
        _add(vat, "РасчетнаяСтавка", "false")
        _add(vat, "НеОблагается", "true")
        _add(vat, "ВидСтавки", "Общая")
        return
    vat = _add(parent, "СтавкаНДС")
    _add(vat, "Ставка", _decimal(rate))
    _add(vat, "РасчетнаяСтавка", "false")
    _add(vat, "НеОблагается", "false")
    _add(vat, "ВидСтавки", "Общая")


def _warehouse_guids() -> dict[str, str]:
    """GUID складов УНФ по названию (JSON в ONE_C_WAREHOUSE_GUIDS)."""
    raw = getenv("ONE_C_WAREHOUSE_GUIDS", "").strip()
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except ValueError as exc:
        raise ValueError("ONE_C_WAREHOUSE_GUIDS должен быть JSON-объектом") from exc
    if not isinstance(parsed, dict):
        raise ValueError("ONE_C_WAREHOUSE_GUIDS должен быть JSON-объектом")
    return {str(name).strip(): str(guid).strip() for name, guid in parsed.items()}


def _warehouse(parent: ET.Element, warehouse: dict[str, Any] | None) -> None:
    # Склады DragonZap («Основной склад», «Склад Заказа») зеркалятся в УНФ
    # одноимёнными складами; места хранения в УНФ не передаются.
    main_name = getenv("ONE_C_PHYSICAL_WAREHOUSE_NAME", "Основной склад").strip()
    if not main_name:
        raise ValueError("Не задан основной склад для обмена с УНФ")
    warehouse = warehouse or {}
    name = str(warehouse.get("name") or "").strip() or main_name
    node = _add(parent, "Склад")
    # Без GUID УНФ заводит по имени новую неполную карточку склада (без типа и
    # вида цен). Для основного склада GUID берём из настроек, для остальных —
    # из ONE_C_WAREHOUSE_GUIDS или стабильный из id склада DragonZap.
    guid = _warehouse_guids().get(name, "")
    if not guid and name == main_name:
        guid = getenv("ONE_C_PHYSICAL_WAREHOUSE_GUID", "").strip()
    if not guid and name != main_name and warehouse.get("id") is not None:
        guid = _guid("warehouse", warehouse["id"])
    if guid:
        _add(node, "Ссылка", guid)
    _add(node, "Наименование", name)


def _one_c_number(document_id: Any) -> str:
    """UNF document number fields hold 11 characters, including the source prefix."""
    number = str(document_id).strip()
    if not number.isdigit() or len(number) > 9:
        raise ValueError("ID документа DragonZap не помещается в номер УНФ")
    return f"DZ{int(number):09d}"


def _source_number(node: ET.Element, original_number: Any, marker: str | None = None) -> None:
    parts = []
    if original_number is not None and str(original_number).strip():
        parts.append(f"Исходный номер DragonZap: {original_number}")
    if marker:
        parts.append(marker)
    if parts:
        properties = _add(node, "ОбщиеСвойстваОбъектовФормата")
        _add(properties, "Комментарий", "; ".join(parts))


def _document_key(
    parent: ET.Element,
    payload: dict[str, Any],
    company: dict[str, Any],
    kind: str,
) -> None:
    key = _add(parent, "КлючевыеСвойства")
    _optional(key, "Ссылка", payload.get("_unf_ref") or _guid(kind, payload["document_id"]))
    _add(key, "Дата", _datetime(payload.get("document_date") or payload.get("created_at")))
    # УНФ хранит номер, который мы передали, и свой не присваивает. Если у
    # документа есть собственный порядковый номер, передаём его; иначе номер
    # строится из стабильного ID DragonZap (у поступлений поставщика своего
    # номера нет).
    own_number = str(payload.get("accounting_number") or "").strip()
    _add(
        key,
        "Номер",
        (own_number if 0 < len(own_number) <= 11 else
         "" if payload.get("unf_numbering") else _one_c_number(payload["document_id"])),
    )
    _organization(key, company)


def item_price(item: dict[str, Any]) -> Decimal | None:
    """Цена с НДС: полная сумма исходного документа имеет приоритет."""
    quantity = (
        item.get("quantity") if item.get("quantity") is not None else item.get("requested_qty")
    )
    amount = item.get("total_price_with_vat")
    if amount is not None and quantity and Decimal(str(quantity)) > 0:
        return (Decimal(str(amount)) / Decimal(str(quantity))).quantize(Decimal("0.01"))
    price = item.get("price") if item.get("price") is not None else item.get("requested_price")
    return Decimal(str(price)) if price is not None else None


def _goods_row(
    parent: ET.Element,
    item: dict[str, Any],
    *,
    require_unit: bool,
    document_identity: str,
) -> None:
    row = _add(parent, "Строка")
    _optional(row, "НомерСтрокиДокумента", item.get("row_index"))
    product = _add(row, "ДанныеНоменклатуры")
    _product_key(_add(product, "Номенклатура"), item)
    if require_unit:
        _unit(row, item)
    quantity = item.get("quantity")
    if quantity is None:
        quantity = item.get("requested_qty")
    if quantity is None:
        raise ValueError("В строке EnterpriseData нет количества")
    _add(row, "Количество", _decimal(quantity))
    amount = item.get("total_price_with_vat")
    price = item_price(item)
    if amount is None and price is not None:
        amount = Decimal(str(quantity)) * Decimal(str(price))
    _optional(row, "Сумма", _decimal(amount) if amount is not None else None)
    _optional(row, "Цена", _decimal(price) if price is not None else None)
    _vat(row, item.get("vat_rate", "22"))
    _optional(
        row,
        "ИдентификаторСтроки",
        _guid("line", f"{document_identity}:{item['item_id']}") if item.get("item_id") else None,
    )


def _marked_goods_rows(node: ET.Element, items: list[dict], document_identity: str) -> None:
    goods = _add(node, "Товары")
    markings = None
    seen = set()
    for number, item in enumerate(items, start=1):
        codes = item.get("marking_codes")
        if codes:
            item = {**item, "row_index": number}
        _goods_row(goods, item, require_unit=True, document_identity=document_identity)
        if not codes and not item.get("marking_required") and not item.get("import_marking_codes"):
            continue
        codes = return_unit_codes(codes or [], item["quantity"])
        if item.get("import_marking_codes") and set(codes) != set(
            return_unit_codes(item["import_marking_codes"], item["quantity"])
        ):
            raise ValueError("Коды складского списания отличаются от кодов УПД")
        if seen.intersection(codes):
            raise ValueError("КИ повторяется в разных строках документа")
        seen.update(codes)
        if markings is None:
            markings = _add(node, "МаркировкиУпаковок")
        for code in codes:
            row = _add(markings, "Строка")
            _add(row, "НомерСтрокиДокумента", number)
            if item.get("item_id"):
                line_id = _guid("line", f"{document_identity}:{item['item_id']}")
                _add(row, "ИдентификаторСтроки", line_id)
            package = _add(row, "МаркировкаУпаковки")
            _add(package, "Ссылка", _guid("marking-code", code))
            product = _add(package, "ДанныеНоменклатуры")
            _product_key(_add(product, "Номенклатура"), item)
            _add(product, "Штрихкод", code)
            _add(package, "ТипУпаковки", "МаркированныйТовар")
            _add(package, "ТипШтрихкода", "GS1_DataMatrix")


def serialize_object(
    object_type: str,
    payload: dict[str, Any],
    company: dict[str, Any] | None = None,
) -> ET.Element:
    """Build one XSD-ordered business object; no FTP side effect."""
    if object_type not in SUPPORTED_OBJECTS:
        raise ValueError(f"Тип EnterpriseData не реализован: {object_type}")
    node = ET.Element(_tag(object_type))
    if object_type == "Справочник.Контрагенты":
        _counterparty_key(_add(node, "КлючевыеСвойства"), payload, payload.get("kind", "customer"))
        return node
    if object_type == "Справочник.Договоры":
        if company is None:
            raise ValueError("Для договора EnterpriseData нужны реквизиты организации")
        if payload.get("kind") == "customer":
            _customer_contract_key(_add(node, "КлючевыеСвойства"), payload, company)
        else:
            _supplier_contract_key(_add(node, "КлючевыеСвойства"), payload, company)
        return node
    if object_type == "Справочник.Номенклатура":
        _product_key(_add(node, "КлючевыеСвойства"), payload)
        _add(node, "ТипНоменклатуры", "Товар")
        _unit(node, payload)
        return node

    if company is None:
        raise ValueError("Для документа EnterpriseData нужны реквизиты организации")
    if company.get("vat_payer") is False and object_type in {
        "Документ.ЗаказКлиента",
        "Документ.РеализацияТоваровУслуг",
        "Документ.ВозвратТоваровОтПокупателя",
    }:
        # Юрлицо без НДС (ИП): все строки документа не облагаются НДС.
        payload = {
            **payload,
            "items": [{**item, "vat_rate": "none"} for item in payload.get("items") or []],
        }
    kind = {
        "Документ.ЗаказКлиента": "customer-order",
        "Документ.ЗаказПоставщику": "supplier-order",
        "Документ.РеализацияТоваровУслуг": "shipment",
        "Документ.ПоступлениеТоваровУслуг": "receipt",
        "Документ.ВозвратТоваровОтПокупателя": "customer-return",
        "Документ.ВозвратТоваровПоставщику": "supplier-return",
        "Документ.ОприходованиеТоваров": "stock-receipt",
        "Документ.СписаниеЗапасов": "stock-writeoff",
    }[object_type]
    document_identity = f"{kind}:{payload['document_id']}"
    _document_key(node, payload, company, kind)
    # Повтор того же объекта с Проведен=false отменяет проведение в УНФ.
    # Ссылка документа остаётся прежней, поэтому новый документ не создаётся.
    _add(node, "Проведен", "false" if payload.get("_cancelled") else "true")

    if object_type == "Документ.ЗаказКлиента":
        _currency(node)
        _add(node, "Сумма", _decimal(_amount(payload.get("items") or [])))
        _warehouse(node, payload.get("warehouse"))
        _counterparty_key(_add(node, "Контрагент"), payload["customer"], "customer")
        if _customer_contract(payload["customer"]) is not None:
            _customer_settlements(node, payload["customer"], company)
        _add(node, "СуммаВключаетНДС", "true")
        rows = _add(node, "Товары")
        for item in payload.get("items") or []:
            _goods_row(rows, item, require_unit=False, document_identity=document_identity)
    elif object_type == "Документ.ЗаказПоставщику":
        key = node.find(_tag("КлючевыеСвойства"))
        _counterparty_key(_add(key, "Контрагент"), payload["provider"], "provider")
        _currency(node)
        _add(node, "Сумма", _decimal(_amount(payload.get("items") or [])))
        _warehouse(node, payload.get("warehouse"))
        _supplier_settlements(node, payload["provider"], company)
        _add(node, "СуммаВключаетНДС", "true")
        rows = _add(node, "Товары")
        for item in payload.get("items") or []:
            _goods_row(rows, item, require_unit=True, document_identity=document_identity)
    elif object_type == "Документ.РеализацияТоваровУслуг":
        _add(node, "ВидОперации", "РеализацияКлиенту")
        _currency(node)
        _add(node, "Сумма", _decimal(_amount(payload.get("items") or [])))
        _add(node, "СуммаВключаетНДС", "true")
        _warehouse(node, payload.get("warehouse"))
        _counterparty_key(_add(node, "Контрагент"), payload["customer"], "customer")
        _customer_settlements(node, payload["customer"], company)
        if payload.get("customer_order"):
            _customer_order_key(node, payload["customer_order"], company)
        _marked_goods_rows(node, payload.get("items") or [], document_identity)
    elif object_type == "Документ.ПоступлениеТоваровУслуг":
        key = node.find(_tag("КлючевыеСвойства"))
        _incoming_document(key, payload)
        _counterparty_key(_add(key, "Контрагент"), payload["provider"], "provider")
        rows = _add(node, "Товары")
        for item in payload.get("items") or []:
            price = item_price(item)
            if price is None or price <= 0:
                raise ValueError(
                    f"Поступление №{payload['document_id']}, строка "
                    f"№{item.get('item_id') or '?'}: не указана положительная цена "
                    "поставщика; УНФ не проведёт документ"
                )
            _goods_row(rows, item, require_unit=True, document_identity=document_identity)
        _currency(node)
        _add(node, "ВидОперации", "ПокупкаУПоставщика")
        _add(node, "Сумма", _decimal(_amount(payload.get("items") or [])))
        _add(node, "СуммаВключаетНДС", "true")
        _warehouse(node, payload.get("warehouse"))
        _supplier_settlements(node, payload["provider"], company)
    elif object_type == "Документ.ВозвратТоваровОтПокупателя":
        _add(node, "ВидОперации", "ВозвратОтПокупателя")
        _currency(node)
        _add(node, "Сумма", _decimal(_amount(payload.get("items") or [])))
        _add(node, "СуммаВключаетНДС", "true")
        _warehouse(node, payload.get("warehouse"))
        _counterparty_key(_add(node, "Контрагент"), payload["customer"], "customer")
        if _customer_contract(payload["customer"]) is not None:
            _customer_settlements(node, payload["customer"], company)
        _marked_goods_rows(node, payload.get("items") or [], document_identity)
    elif object_type == "Документ.ВозвратТоваровПоставщику":
        key = node.find(_tag("КлючевыеСвойства"))
        _counterparty_key(_add(key, "Контрагент"), payload["provider"], "provider")
        _currency(node)
        _add(node, "Сумма", _decimal(_amount(payload.get("items") or [])))
        _add(node, "СуммаВключаетНДС", "true")
        _warehouse(node, payload.get("warehouse"))
        _supplier_settlements(node, payload["provider"], company)
        _marked_goods_rows(node, payload.get("items") or [], document_identity)
    elif object_type in {"Документ.ОприходованиеТоваров", "Документ.СписаниеЗапасов"}:
        is_writeoff = object_type == "Документ.СписаниеЗапасов"
        key = node.find(_tag("КлючевыеСвойства"))
        _add(
            key, "ВидОперации",
            "СписаниеСобственныхТоваров" if is_writeoff else "ОприходованиеСобственныхТоваров",
        )
        _warehouse(node, payload.get("warehouse"))
        if is_writeoff:
            _optional(node, "Основание", payload.get("reason"))
        lines = []
        for item in payload.get("items") or []:
            quantity = Decimal(str(item.get("quantity") or 0))
            price = Decimal(str(item.get("cost_price") or 0)).quantize(Decimal("0.01"))
            lines.append((item, quantity, price, (quantity * price).quantize(Decimal("0.01"))))
        _add(node, "Сумма", _decimal(sum((line[3] for line in lines), Decimal("0"))))
        rows = _add(node, "Товары")
        for item, quantity, price, amount in lines:
            row = _add(rows, "Строка")
            product = _add(row, "ДанныеНоменклатуры")
            _product_key(_add(product, "Номенклатура"), item)
            _unit(row, item)
            _add(row, "Количество", _decimal(quantity))
            _add(row, "Сумма", _decimal(amount))
            _add(row, "Цена", _decimal(price))
            _add(row, "ТипЗапасов", "СобственныеТовары")
    _source_number(node, payload["document_number"], payload.get("barter_marker"))
    return node


def object_xml(
    object_type: str,
    payload: dict[str, Any],
    company: dict[str, Any] | None = None,
) -> bytes:
    """Expose individual objects for schema validation and test imports."""
    # default_namespace, а не register_namespace: глобальная регистрация
    # пустого префикса позже ломала корень <Message> в исходящем сообщении.
    return ET.tostring(
        serialize_object(object_type, payload, company),
        encoding="utf-8",
        xml_declaration=True,
        default_namespace=DATA_NS,
    )


_EVENT_OBJECT_TYPES = {
    "shipment": "Документ.РеализацияТоваровУслуг",
    "supplier_receipt": "Документ.ПоступлениеТоваровУслуг",
    "customer_order": "Документ.ЗаказКлиента",
    "supplier_order": "Документ.ЗаказПоставщику",
    "customer_return": "Документ.ВозвратТоваровОтПокупателя",
    "supplier_return": "Документ.ВозвратТоваровПоставщику",
}


def event_document_ref(
    entity_type: str,
    document_id: Any,
    payload: dict[str, Any] | None = None,
) -> str:
    """Ссылка (GUID), под которой мы отправили документ события в УНФ."""
    kind = {
        "shipment": "shipment",
        "supplier_receipt": "receipt",
        "customer_order": "customer-order",
        "supplier_order": "supplier-order",
        "customer_return": "customer-return",
        "supplier_return": "supplier-return",
        "stock_document": (
            "stock-receipt"
            if str((payload or {}).get("document_type") or "") == "manual_receipt"
            else "stock-writeoff"
        ),
    }[entity_type]
    return (payload or {}).get("_unf_ref") or _guid(kind, document_id)


def event_document_number(document_id: Any) -> str:
    return _one_c_number(document_id)


def _event_object_type(
    entity_type: str, event_type: str, payload: dict[str, Any]
) -> str:
    if event_type not in {"posted", "cancelled"}:
        raise ValueError("EnterpriseData поддерживает проведение и отмену проведения документа")
    object_type = _EVENT_OBJECT_TYPES.get(entity_type)
    if entity_type == "stock_document":
        doc_type = str(payload.get("document_type") or "")
        object_type = (
            "Документ.ОприходованиеТоваров"
            if doc_type == "manual_receipt"
            else "Документ.СписаниеЗапасов" if doc_type == "manual_writeoff" else None
        )
    if object_type is None:
        raise ValueError(f"Выгрузка EnterpriseData для {entity_type} пока не реализована")
    return object_type


def preview_outbox_event(
    entity_type: str,
    event_type: str,
    payload: dict[str, Any],
    company: dict[str, Any],
) -> bytes:
    """Render a posted accounting event for inspection without sending it."""
    return object_xml(
        _event_object_type(entity_type, event_type, payload),
        {**payload, "_cancelled": event_type == "cancelled"},
        company,
    )


def event_body_objects(
    entity_type: str,
    event_type: str,
    payload: dict[str, Any],
    company: dict[str, Any],
) -> list[ET.Element]:
    """Document plus the counterparty and nomenclature it refers to.

    Справочники идут перед документом, чтобы УНФ создала их раньше, чем
    документ сошлётся на них. Повторяющиеся элементы выводятся один раз.
    """
    object_type = _event_object_type(entity_type, event_type, payload)
    payload = {**payload, "_cancelled": event_type == "cancelled"}
    if payload.get("_odata_organization_ref"):
        company = {**company, "_odata_ref": payload["_odata_organization_ref"]}
    customer_types = {
        "Документ.РеализацияТоваровУслуг",
        "Документ.ЗаказКлиента",
        "Документ.ВозвратТоваровОтПокупателя",
    }
    provider_types = {
        "Документ.ПоступлениеТоваровУслуг",
        "Документ.ЗаказПоставщику",
        "Документ.ВозвратТоваровПоставщику",
    }
    party_key = (
        "customer"
        if object_type in customer_types
        else "provider" if object_type in provider_types else None
    )
    party_kind = party_key

    objects: list[ET.Element] = []
    seen: set[tuple[str, str]] = set()

    def add_reference(kind: str, data: dict[str, Any]) -> None:
        node = serialize_object(kind, data, company)
        ref = node.find(f"{_tag('КлючевыеСвойства')}/{_tag('Ссылка')}")
        marker = (kind, ref.text if ref is not None and ref.text else str(len(objects)))
        if marker not in seen:
            seen.add(marker)
            objects.append(node)

    if party_key and not payload[party_key].get("_odata_ref"):
        add_reference(
            "Справочник.Контрагенты",
            {**payload[party_key], "kind": party_kind},
        )
    if party_key == "provider" and not (payload[party_key].get("one_c_contract") or {}).get("guid"):
        add_reference("Справочник.Договоры", payload[party_key])
    if object_type in {"Документ.ЗаказКлиента", "Документ.РеализацияТоваровУслуг"}:
        contract = _customer_contract(payload["customer"])
        # Договор без ссылки УНФ создаём сами — раньше, чем на него сошлётся документ.
        if contract is not None and not contract.get("guid"):
            add_reference("Справочник.Договоры", {**payload["customer"], "kind": "customer"})
    for item in payload.get("items") or []:
        if not (item.get("physical") or item.get("autopart") or item).get("_odata_ref"):
            add_reference("Справочник.Номенклатура", item)
    objects.append(serialize_object(object_type, payload, company))
    return objects

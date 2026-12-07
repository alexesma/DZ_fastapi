"""Предотправочная проверка сопоставления документа с УНФ.

Экспорт EnterpriseData останавливается на первой же ошибке сборки сообщения, и
оператор видит одну причину за раз. Здесь собираются все проблемы документа
сразу: организация, контрагент, договор, склад, номенклатура, единица
измерения, цена, НДС и себестоимость. У каждой проблемы указано поле и, если
она в строке, номер строки.

``error`` блокирует отправку: УНФ не создаст или не проведёт такой документ.
``warning`` не блокирует, но означает, что УНФ создаст неполную карточку или
подставит значение по умолчанию.
"""

from __future__ import annotations

from decimal import Decimal, InvalidOperation
from os import getenv
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

_KNOWN_VAT = {Decimal("0"), Decimal("10"), Decimal("20"), Decimal("22")}
_NO_VAT = {"none", "no_vat", "без ндс"}
_SUPPLIER_DOCS = {"supplier_receipt", "supplier_order", "supplier_return"}
_CUSTOMER_CONTRACT_DOCS = {"shipment", "customer_order"}
_PARTY_KEY = {
    "supplier_receipt": "provider",
    "supplier_order": "provider",
    "supplier_return": "provider",
    "shipment": "customer",
    "customer_order": "customer",
    "customer_return": "customer",
}
FIELD_TITLES = {
    "organization": "Организация",
    "counterparty": "Контрагент",
    "contract": "Договор",
    "warehouse": "Склад",
    "nomenclature": "Номенклатура",
    "unit": "Единица измерения",
    "quantity": "Количество",
    "price": "Цена",
    "vat": "НДС",
    "cost": "Себестоимость",
}
_COST_TOLERANCE = Decimal("0.01")


def _problem(
    severity: str, field: str, message: str, line: Any = None, document: Any = None
) -> dict[str, Any]:
    return {
        "severity": severity,
        "field": field,
        "field_title": FIELD_TITLES.get(field, field),
        "message": message,
        "line": line,
        "document": document,
    }


def _line_label(item: dict[str, Any]) -> str:
    product = item.get("autopart") or item
    brand = product.get("brand") or item.get("brand")
    article = product.get("oem") or item.get("oem")
    label = " ".join(str(v).strip() for v in (brand, article) if v)
    return label or f"строка {item.get('item_id') or '?'}"


def _check_organization(company: dict[str, Any] | None, add) -> None:
    company = company or {}
    if not (company.get("short_name") or company.get("full_name")):
        add("error", "organization", "У организации не заполнено наименование")
    inn = str(company.get("inn") or "").strip()
    if not inn:
        add("warning", "organization", "У организации нет ИНН: УНФ найдёт её по наименованию")
    elif len(inn) not in (10, 12) or not inn.isdigit():
        add("error", "organization", f"ИНН организации «{inn}» не из 10 или 12 цифр")


def _check_party(party: dict[str, Any], title: str, add) -> None:
    if not (party.get("legal_name") or party.get("name")):
        add("error", "counterparty", f"{title}: не заполнено наименование")
    inn = str(party.get("inn") or "").strip()
    kpp = str(party.get("kpp") or "").strip()
    if not inn:
        add(
            "warning",
            "counterparty",
            f"{title}: нет ИНН, ссылка в УНФ зависит от роли и локального ID, "
            "возможен дубль карточки",
        )
        return
    if len(inn) not in (10, 12) or not inn.isdigit():
        add("error", "counterparty", f"{title}: ИНН «{inn}» не из 10 или 12 цифр")
    elif len(inn) == 10 and not kpp:
        add("warning", "counterparty", f"{title}: у юридического лица не указан КПП")
    if kpp and (len(kpp) != 9 or not kpp.isdigit()):
        add("warning", "counterparty", f"{title}: КПП «{kpp}» не из 9 цифр")


def _check_supplier_contract(provider: dict[str, Any], add) -> None:
    from dz_fastapi.services.one_c_enterprise_dispatch import PLACEHOLDER_CONTRACT_PREFIX

    contract = provider.get("one_c_contract") or {}
    name = str(contract.get("name") or "").strip()
    if not contract.get("guid") and not name:
        add("error", "contract", "У поставщика не задан договор 1С (ни ссылка, ни название)")
        return
    if name.startswith(PLACEHOLDER_CONTRACT_PREFIX):
        add("warning", "contract", "Договор поставщика — тестовая заглушка, нужен настоящий")
    if not contract.get("guid") and (not contract.get("number") or not contract.get("date")):
        add("warning", "contract", "В договоре поставщика нет номера или даты")


def _check_customer_contract(customer: dict[str, Any], add) -> None:
    contract = customer.get("one_c_contract") or {}
    if not (contract.get("guid") or contract.get("name") or contract.get("number")):
        add("warning", "contract", "У клиента не задан договор: взаиморасчёты пойдут без договора")


def _check_warehouse(warehouse: dict[str, Any] | None, add) -> None:
    main_name = getenv("ONE_C_PHYSICAL_WAREHOUSE_NAME", "Основной склад").strip()
    if not main_name:
        add("error", "warehouse", "Не задан основной склад для обмена с УНФ")
        return
    name = str((warehouse or {}).get("name") or "").strip() or main_name
    if name == main_name and not getenv("ONE_C_PHYSICAL_WAREHOUSE_GUID", "").strip():
        add(
            "warning",
            "warehouse",
            f"Не задан GUID склада «{main_name}»: УНФ заведёт неполную карточку склада",
        )


def _vat_problem(rate: Any) -> str | None:
    if rate is None:
        return "не указана ставка НДС, УНФ подставит ставку из карточки номенклатуры"
    text = str(rate).strip().lower()
    if text in _NO_VAT:
        return None
    try:
        value = Decimal(text.replace(",", "."))
    except InvalidOperation:
        return f"ставка НДС «{rate}» не распознана"
    if value not in _KNOWN_VAT:
        return f"ставка НДС {value}% не из принятых (0, 10, 20, 22 или без НДС)"
    return None


def _check_item(entity_type: str, item: dict[str, Any], add) -> None:
    line = item.get("item_id")
    label = _line_label(item)
    product = item.get("physical") or item.get("autopart") or item
    if not (product.get("autopart_id") or product.get("id")):
        add("error", "nomenclature", f"{label}: не определена карточка номенклатуры", line)
    quantity = item.get("quantity")
    if quantity is None:
        quantity = item.get("requested_qty")
    if quantity is None or Decimal(str(quantity)) <= 0:
        add("error", "quantity", f"{label}: нет положительного количества", line)
    elif Decimal(str(quantity)) != Decimal(str(quantity)).to_integral_value():
        add("error", "unit", f"{label}: количество {quantity} дробное, единица — шт", line)
    price = item.get("price") if item.get("price") is not None else item.get("cost_price")
    if entity_type == "supplier_receipt":
        if price is None or Decimal(str(price)) <= 0:
            add("error", "price", f"{label}: не указана положительная цена поставщика", line)
    elif entity_type in {"shipment", "customer_order", "customer_return", "supplier_return"}:
        if price is None:
            add("warning", "price", f"{label}: не указана цена", line)
    elif entity_type == "stock_document" and (price is None or Decimal(str(price)) <= 0):
        add("warning", "cost", f"{label}: не указана себестоимость", line)
    if "vat_rate" in item or entity_type != "stock_document":
        problem = _vat_problem(item.get("vat_rate", "22"))
        if problem:
            severity = "warning" if item.get("vat_rate") is None else "error"
            add(severity, "vat", f"{label}: {problem}", line)


def check_payload(
    entity_type: str,
    event_type: str,
    payload: dict[str, Any],
    company: dict[str, Any] | None,
) -> list[dict[str, Any]]:
    """Все проблемы сопоставления документа, без обращения к базе."""
    document = payload.get("document_number") or payload.get("document_id")
    problems: list[dict[str, Any]] = []

    def add(severity: str, field: str, message: str, line: Any = None) -> None:
        problems.append(_problem(severity, field, message, line, document))

    _check_organization(company, add)
    party_key = _PARTY_KEY.get(entity_type)
    if party_key:
        party = payload.get(party_key) or {}
        title = "Поставщик" if party_key == "provider" else "Покупатель"
        if not party:
            add("error", "counterparty", f"{title} в документе не указан")
        else:
            _check_party(party, title, add)
            if entity_type in _SUPPLIER_DOCS:
                _check_supplier_contract(party, add)
            elif entity_type in _CUSTOMER_CONTRACT_DOCS:
                _check_customer_contract(party, add)
    _check_warehouse(payload.get("warehouse"), add)
    items = payload.get("items") or []
    if not items and event_type != "cancelled":
        add("error", "nomenclature", "В документе нет ни одной строки")
    for item in items:
        _check_item(entity_type, item, add)
    return problems


async def check_purchase_cost(
    session: AsyncSession, entity_type: str, payload: dict[str, Any]
) -> list[dict[str, Any]]:
    """Себестоимость возврата поставщику должна совпадать с ценой исходного прихода."""
    if entity_type != "supplier_return":
        return []
    from dz_fastapi.models.inventory import ReturnItem
    from dz_fastapi.models.partner import SupplierReceiptItem

    document = payload.get("document_number") or payload.get("document_id")
    ids = [int(item["item_id"]) for item in payload.get("items") or [] if item.get("item_id")]
    if not ids:
        return []
    rows = (
        await session.execute(
            select(ReturnItem.id, SupplierReceiptItem.price)
            .join(
                SupplierReceiptItem,
                SupplierReceiptItem.id == ReturnItem.supplier_receipt_item_id,
            )
            .where(ReturnItem.id.in_(ids))
        )
    ).all()
    receipt_price = {int(row[0]): row[1] for row in rows}
    problems = []
    for item in payload.get("items") or []:
        source = receipt_price.get(int(item.get("item_id") or 0))
        price = item.get("price")
        if source is None or price is None:
            continue
        if abs(Decimal(str(price)) - Decimal(str(source))) > _COST_TOLERANCE:
            problems.append(
                _problem(
                    "error",
                    "cost",
                    f"{_line_label(item)}: цена возврата {price} не равна цене прихода {source}",
                    item.get("item_id"),
                    document,
                )
            )
    return problems


def summarize(problems: list[dict[str, Any]]) -> dict[str, Any]:
    errors = [p for p in problems if p["severity"] == "error"]
    return {
        "ok": not errors,
        "errors": len(errors),
        "warnings": len(problems) - len(errors),
        "problems": problems,
    }


def format_errors(problems: list[dict[str, Any]]) -> str:
    """Текст для журнала обмена: только блокирующие проблемы, с полем и строкой."""
    parts = []
    for problem in problems:
        if problem["severity"] != "error":
            continue
        where = f", строка {problem['line']}" if problem.get("line") else ""
        parts.append(f"[{problem['field_title']}{where}] {problem['message']}")
    return "; ".join(parts)

"""Create operational drafts and orders from complete UNF snapshots."""

import json
import os
from decimal import Decimal, InvalidOperation

from sqlalchemy import exists, func, or_, select
from sqlalchemy.orm import selectinload

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.inventory import (
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
    StockDocument,
    StockDocumentItem,
    StockDocumentStatus,
    StockDocumentType,
    SyncStatus,
    Warehouse,
)
from dz_fastapi.models.one_c import OneCExchangeEvent, OneCODataCatalogEntry, OneCODataCatalogState
from dz_fastapi.models.partner import (
    CUSTOMER_ORDER_STATUS,
    ORDER_TRACKING_SOURCE,
    SUPPLIER_ORDER_STATUS,
    ClientContract,
    Customer,
    CustomerOrder,
    CustomerOrderItem,
    Provider,
    SupplierOrder,
    SupplierOrderItem,
    SupplierReceipt,
    SupplierReceiptItem,
)
from dz_fastapi.models.settings import CompanyProfile
from dz_fastapi.services.one_c_enterprise_data_apply import _parse_date
from dz_fastapi.services.one_c_enterprise_data_export import _guid
from dz_fastapi.services.one_c_inbound_identity import (
    linked_event,
    register_inbound,
    source_fingerprint,
)
from dz_fastapi.services.one_c_inbound_returns import (
    CUSTOMER_RETURN_OPERATIONS,
    SUPPLIER_RETURN_OPERATIONS,
    import_unf_return,
)
from dz_fastapi.services.one_c_odata_inbound import inbound_document
from dz_fastapi.services.one_c_odata_reconcile import ZERO_GUID, _article, _party_key

DOCUMENT_TYPES = {
    "inbound_sales": "shipment",
    "inbound_receipts": "supplier_receipt",
    "inbound_customer_order": "customer_order",
    "inbound_supplier_order": "supplier_order",
    "inbound_stock_receipt": "stock_document",
    "inbound_stock_writeoff": "stock_document",
}
OPERATIONS = {
    "inbound_sales": {"ПродажаПокупателю", "РеализацияКлиенту"},
    "inbound_receipts": {"ПоступлениеОтПоставщика", "ПокупкаУПоставщика"},
    "inbound_customer_order": {"ЗаказНаПродажу"},
    "inbound_supplier_order": {"ЗаказНаЗакупку"},
}
CENT = Decimal("0.01")


def decimal_value(value, label):
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError):
        raise ValueError(f"В УНФ не заполнено или повреждено поле {label}") from None
    if not result.is_finite():
        raise ValueError(f"Некорректное поле {label}")
    return result


def guid(value):
    return value if isinstance(value, str) and value and value != ZERO_GUID else None


async def catalogue(session, kind, refs):
    refs = {ref for ref in refs if guid(ref)}
    if not refs:
        return {}
    entry = OneCODataCatalogEntry
    rows = (await session.scalars(select(entry).join(
        OneCODataCatalogState, (entry.kind == OneCODataCatalogState.kind)
        & (entry.scan == OneCODataCatalogState.active_scan),
    ).where(entry.kind == kind, entry.ref.in_(refs)))).all()
    return {row.ref: row.data for row in rows
            if not row.data.get("deleted") and not row.data.get("folder")}


async def match_party(session, raw, customer):
    ref = guid(raw.get("Контрагент_Key"))
    data = (await catalogue(session, "counterparty", {ref})).get(ref)
    if not data:
        raise ValueError("Контрагент не найден в полном справочнике УНФ")
    model = Customer if customer else Provider
    key = _party_key(data.get("inn"), data.get("kpp"))
    inn = str(data.get("inn") or "").strip()
    if key or (inn.isdigit() and len(inn) == 10 and not data.get("kpp")):
        candidates = (await session.scalars(select(model).where(model.inn == inn))).all()
        if key:
            candidates = [party for party in candidates if _party_key(party.inn, party.kpp) == key]
        else:
            name = str(data.get("name") or "").strip().casefold()
            candidates = [party for party in candidates if name in {
                str(party.name or "").strip().casefold(),
                str(party.legal_name or "").strip().casefold(),
            }]
    else:
        name = str(data.get("name") or "").strip()
        candidates = (await session.scalars(select(model).where(
            func.lower(model.name) == name.lower()
        ))).all() if name else []
        role = "customer" if customer else "provider"
        candidates = [party for party in candidates if _guid(
            "counterparty", f"{role}:{party.id}"
        ) == ref]
    if not candidates:
        role = "customer" if customer else "provider"
        types = ("shipment", "customer_order", "customer_return") if customer else (
            "supplier_receipt", "supplier_order", "supplier_return"
        )
        events = (await session.execute(select(
            OneCExchangeEvent.payload[role]["id"].as_integer()
        ).where(OneCExchangeEvent.entity_type.in_(types),
                OneCExchangeEvent.ed_message_no.is_not(None),
                OneCExchangeEvent.ed_odata_expected["party_ref"].as_string() == ref)
            .distinct())).scalars().all()
        ids = {value for value in events if value is not None}
        if len(ids) == 1:
            known = await session.get(model, next(iter(ids)))
            if known and (not inn or not known.inn or known.inn == inn):
                candidates = [known]
    if len(candidates) != 1:
        raise ValueError("Не удалось однозначно сопоставить контрагента по ИНН/КПП или GUID")
    return candidates[0]


async def match_organization(session, raw):
    ref = guid(raw.get("Организация_Key"))
    data = (await catalogue(session, "organization", {ref})).get(ref)
    key = _party_key(data.get("inn"), data.get("kpp")) if data else None
    companies = (await session.scalars(select(CompanyProfile))).all()
    inn = str(data.get("inn") or "").strip() if data else ""
    matched = [company for company in companies
               if (key and _party_key(company.inn, company.kpp) == key)
               or (inn.isdigit() and len(inn) == 10 and not data.get("kpp")
                   and company.inn == inn)]
    if len(matched) != 1 or matched[0].ozon_account_id:
        raise ValueError("Организация УНФ не сопоставлена с основным юридическим лицом DragonZap")


async def match_warehouse(session, raw, rows):
    header = guid(raw.get("СтруктурнаяЕдиница_Key"))
    refs = {guid(row.get("СтруктурнаяЕдиница_Key")) or header for row in rows}
    refs.discard(None)
    if len(refs) != 1:
        raise ValueError("Склад отсутствует или документ распределён по нескольким складам")
    ref = next(iter(refs))
    data = (await catalogue(session, "warehouse", {ref})).get(ref)
    if not data:
        raise ValueError("Склад отсутствует в полном справочнике УНФ")
    try:
        mappings = json.loads(os.getenv("ONE_C_WAREHOUSE_GUID_MAP", "{}"))
    except json.JSONDecodeError:
        raise ValueError("Некорректная настройка ONE_C_WAREHOUSE_GUID_MAP") from None
    if not isinstance(mappings, dict):
        raise ValueError("ONE_C_WAREHOUSE_GUID_MAP должен содержать объект GUID → ID")
    if ref in mappings:
        warehouse = await session.get(Warehouse, mappings[ref])
        if warehouse is None or not warehouse.is_active:
            raise ValueError("Сопоставленный склад DragonZap отсутствует или отключён")
        return warehouse
    name = str(data.get("name") or "").strip().lower()
    entry = OneCODataCatalogEntry
    same_name = (await session.scalars(select(entry).join(
        OneCODataCatalogState, (entry.kind == OneCODataCatalogState.kind)
        & (entry.scan == OneCODataCatalogState.active_scan),
    ).where(entry.kind == "warehouse",
            func.lower(entry.data["name"].as_string()) == name))).all()
    if len([row for row in same_name if not row.data.get("deleted")]) != 1:
        raise ValueError("В УНФ несколько складов с этим названием; укажите соответствие GUID")
    warehouses = (await session.scalars(select(Warehouse).where(
        Warehouse.is_active.is_(True), func.lower(Warehouse.name) == name,
    ))).all()
    if len(warehouses) != 1:
        raise ValueError("Не удалось однозначно сопоставить склад УНФ")
    return warehouses[0]


async def match_contract(session, raw, party, role):
    ref = guid(raw.get("Договор_Key"))
    if not ref:
        return None
    data = (await catalogue(session, "contract", {ref})).get(ref)
    if not data:
        raise ValueError("Договор УНФ отсутствует в полном справочнике")
    contracts = (await session.scalars(select(ClientContract).where(
        ClientContract.client_id == party.id, ClientContract.role == role,
        ClientContract.is_active.is_(True),
    ))).all()
    found = [contract for contract in contracts if contract.one_c_guid == ref]
    if not found and data.get("number") and data.get("date"):
        found = [contract for contract in contracts if
                 str(contract.number) == str(data["number"])
                 and str(contract.contract_date) == str(data["date"])[:10]]
    if len(found) > 1:
        raise ValueError("Договор УНФ сопоставлен неоднозначно")
    if found:
        return found[0]
    if getattr(party, "one_c_contract_guid", None) == ref:
        return None
    raise ValueError("Договор УНФ не сопоставлен с договором контрагента")


async def match_rows(session, rows, raw, accounting):
    refs = {guid(row.get("Номенклатура_Key")) or guid(row.get("Номенклатура")) for row in rows}
    if None in refs:
        raise ValueError("В документе есть строки без номенклатуры")
    products = await catalogue(session, "product", refs)
    planned = []
    for row in rows:
        ref = guid(row.get("Номенклатура_Key")) or guid(row.get("Номенклатура"))
        data = products.get(ref, {})
        code = str(data.get("code") or "")
        if not code.startswith("DZ-") or not code[3:].isdigit() or len(code) > 13:
            raise ValueError("У позиции УНФ нет подтверждённого кода DragonZap")
        part_id = int(code[3:])
        if part_id > 2147483647:
            raise ValueError("Код DragonZap вне допустимого диапазона")
        part = await session.scalar(select(AutoPart).where(
            AutoPart.id == part_id
        ).options(selectinload(AutoPart.brand)))
        if part is None or not _article(data.get("article")) or (
                _article(part.oem_number) != _article(data["article"])):
            raise ValueError("Артикул номенклатуры УНФ не совпадает с карточкой DragonZap")
        qty = decimal_value(row.get("Количество"), "Количество")
        price = decimal_value(row.get("Цена"), "Цена")
        if qty <= 0 or qty != qty.to_integral_value() or qty > 2147483647 or price < 0:
            raise ValueError("В документе недопустимое количество или цена")
        vat = Decimal(0)
        if accounting:
            tax = decimal_value(row.get("СуммаНДС", 0), "СуммаНДС")
            amount = decimal_value(row.get("Всего", row.get("Сумма")), "Сумма")
            if amount < 0 or tax < 0 or tax > amount:
                raise ValueError("Некорректная сумма или НДС")
            if tax:
                base = amount - tax
                rates = [Decimal(rate) for rate in (5, 7, 10, 20, 22)
                         if abs(base * Decimal(rate) / 100 - tax) <= CENT]
                if len(rates) != 1:
                    raise ValueError("Не удалось однозначно определить ставку НДС строки")
                vat = rates[0]
            gross_price = (amount / qty).quantize(CENT)
            if abs(gross_price * qty - amount) > CENT:
                raise ValueError("Сумма строки не представима ценой с точностью до копейки")
            price = gross_price
        if price > Decimal("99999999.99"):
            raise ValueError("Цена выходит за допустимый диапазон DragonZap")
        planned.append((part, int(qty), price, vat, ref))
    return planned


def expected_rows(planned, raw):
    return {"party_ref": guid(raw.get("Контрагент_Key")),
            "organization_ref": guid(raw.get("Организация_Key")),
            "contract_ref": guid(raw.get("Договор_Key")),
            "lines": [{"ref": ref, "quantity": str(qty), "price": str(price),
                       "amount": str(qty * price)}
                      for _, qty, price, _, ref in planned]}


async def reject_possible_duplicate(session, model, *filters):
    if await session.scalar(select(model.id).where(*filters).limit(1)) is not None:
        raise ValueError("В DragonZap уже есть документ с теми же реквизитами; нужна сверка GUID")


async def import_unf_document(session, kind, ref, user_id=None, basis_id=None):
    entry = await inbound_document(session, kind, ref)
    if entry is None:
        raise ValueError("Документ отсутствует в полном снимке УНФ")
    document = entry.data
    raw = document["data"]
    operation = document.get("operation")
    entity_type = DOCUMENT_TYPES[kind]
    if kind == "inbound_receipts" and operation in CUSTOMER_RETURN_OPERATIONS:
        entity_type = "customer_return"
    if kind == "inbound_sales" and operation in SUPPLIER_RETURN_OPERATIONS:
        entity_type = "supplier_return"
    existing = await linked_event(session, ref, entity_type)
    if existing is not None:
        if (existing.payload or {}).get("unf_origin"):
            if existing.payload.get("unf_source_hash") != source_fingerprint(document):
                existing.ed_odata_audit = {
                    "status": "different", "issues": [{
                        "field": "document",
                        "message": "Документ изменён в УНФ после импорта; требуется сверка",
                    }],
                }
                existing.ed_odata_checked_at = now_moscow()
                existing.ed_unf_posted = bool(
                    document.get("posted") and not document.get("deleted")
                )
                existing.ed_unf_received_at = now_moscow()
                existing.ed_last_error = "Документ изменён в УНФ после импорта; требуется сверка"
                return {"id": existing.entity_id, "entity_type": entity_type, "created": False,
                        "error": existing.ed_last_error}
            if existing.ed_odata_audit and existing.ed_odata_audit.get("status") == "different":
                existing.ed_unf_posted = bool(
                    document.get("posted") and not document.get("deleted")
                )
                existing.ed_last_error = None
                existing.ed_odata_audit = None
                existing.ed_unf_received_at = now_moscow()
        return {"id": existing.entity_id, "entity_type": entity_type, "created": False}
    if document.get("deleted") or not document.get("posted"):
        raise ValueError("Импортируются проведённые документы УНФ без пометки удаления")
    if str(raw.get("Комментарий") or "").startswith("Исходный номер DragonZap:"):
        raise ValueError(
            "Документ имеет признак исходящего обмена DragonZap; сначала сопоставьте GUID"
        )
    if entity_type in {"customer_return", "supplier_return"}:
        if basis_id is None:
            basis_ref = (guid(raw.get("ДокументОснование_Key"))
                         or guid(raw.get("ДокументОснование"))
                         or guid(raw.get("ДокументПоступления_Key")))
            basis_type = "shipment" if entity_type == "customer_return" else "supplier_receipt"
            basis = await linked_event(session, basis_ref, basis_type) if basis_ref else None
            if not basis:
                raise ValueError("Не удалось определить исходный документ возврата")
            basis_id = basis.entity_id
        result = await import_unf_return(session, kind, ref, basis_id, user_id)
        if result["created"]:
            await register_inbound(session, kind, document, entity_type, result["id"], {
                "party_ref": guid(raw.get("Контрагент_Key")),
                "organization_ref": guid(raw.get("Организация_Key")),
            })
        return {**result, "entity_type": entity_type}
    if kind in OPERATIONS and operation not in OPERATIONS[kind]:
        raise ValueError(f"Не поддерживается хозяйственная операция УНФ: {operation}")
    number = str(document.get("number") or "").strip()
    doc_date = _parse_date(document.get("date"))
    if not number or len(number) > 50 or not doc_date:
        raise ValueError("Не заполнены номер или дата документа УНФ")
    rows = raw.get("Запасы") or raw.get("Товары")
    if not isinstance(rows, list) or not rows:
        raise ValueError("В УНФ нет товарных строк")
    if raw.get("ОтмененныеЗапасы") or raw.get("ДобавленныеНаборы") or raw.get("Предоплата"):
        raise ValueError(
            "Документ содержит отменённые позиции, наборы или предоплату; нужна сверка"
        )
    await match_organization(session, raw)
    planned = await match_rows(session, rows, raw, entity_type != "stock_document")
    if entity_type != "stock_document" and raw.get("СуммаДокумента") is not None:
        total = sum(qty * price for _, qty, price, _, _ in planned)
        expected_total = decimal_value(raw["СуммаДокумента"], "СуммаДокумента")
        if abs(total - expected_total) > CENT:
            raise ValueError("Общая сумма отличается от суммы товарных строк")
    party = None
    contract = None
    if entity_type in {"shipment", "customer_order", "supplier_receipt", "supplier_order"}:
        is_customer = entity_type in {"shipment", "customer_order"}
        party = await match_party(session, raw, is_customer)
        contract = await match_contract(
            session, raw, party, "customer" if is_customer else "supplier"
        )
    warehouse = await match_warehouse(session, raw, rows) if entity_type in {
        "shipment", "supplier_receipt", "stock_document"
    } else None
    if entity_type == "shipment":
        await reject_possible_duplicate(
            session, ShipmentDocument, ShipmentDocument.customer_id == party.id,
            ShipmentDocument.doc_number == number,
        )
        doc = ShipmentDocument(
            customer_id=party.id, warehouse_id=warehouse.id, doc_number=number,
            doc_date=doc_date, external_id=ref, source_one_c=True,
            number_assigned_at=now_moscow(), status=ShipmentDocumentStatus.DRAFT,
            sync_status=SyncStatus.SYNCED, notes="Документ из УНФ",
        )
        doc.items = [ShipmentDocumentItem(autopart_id=part.id, quantity=qty,
                                          price=price, vat_rate=vat)
                     for part, qty, price, vat, _ in planned]
    elif entity_type == "supplier_receipt":
        incoming = str(raw.get("НомерВходящегоДокумента") or "").strip() or None
        incoming_date = _parse_date(raw.get("ДатаВходящегоДокумента"))
        if incoming and incoming_date:
            await reject_possible_duplicate(
                session, SupplierReceipt, SupplierReceipt.provider_id == party.id,
                SupplierReceipt.document_number == incoming,
                SupplierReceipt.document_date == incoming_date.date(),
            )
        vats = {vat for _, _, _, vat, _ in planned}
        if len(vats) != 1:
            raise ValueError("Смешанные ставки НДС в поступлении требуют сверки")
        doc = SupplierReceipt(
            provider_id=party.id, warehouse_id=warehouse.id,
            document_number=incoming, document_date=(
                incoming_date.date() if incoming_date and incoming_date.year > 1
                else doc_date.date()
            ), one_c_number=number, source_one_c=True,
            contract_id=contract.id if contract else None, vat_rate=next(iter(vats)),
            created_by_user_id=user_id, comment="Документ из УНФ",
        )
        doc.items = [SupplierReceiptItem(
            autopart_id=part.id, oem_number=part.oem_number, brand_name=part.brand.name,
            autopart_name=part.name, received_quantity=qty, price=price,
            total_price_with_vat=qty * price,
        ) for part, qty, price, _, _ in planned]
    elif entity_type == "customer_order":
        external = str(raw.get("НомерВходящегоДокумента") or "").strip() or number
        await reject_possible_duplicate(
            session, CustomerOrder, CustomerOrder.customer_id == party.id,
            CustomerOrder.order_number == external, CustomerOrder.deleted_at.is_(None),
        )
        doc = CustomerOrder(
            customer_id=party.id, order_number=external, order_date=doc_date.date(),
            received_at=now_moscow(), status=CUSTOMER_ORDER_STATUS.NEW,
            external_source="one_c", external_order_id=ref, import_origin="one_c_odata",
            processing_owner="REVIEW_REQUIRED", external_payload={"unf_number": number},
        )
        doc.items = [CustomerOrderItem(
            autopart_id=part.id, oem=part.oem_number, brand=part.brand.name,
            name=part.name, requested_qty=qty, requested_price=price, row_index=i,
        ) for i, (part, qty, price, _, _) in enumerate(planned, 1)]
    elif entity_type == "supplier_order":
        await reject_possible_duplicate(
            session, SupplierOrder, SupplierOrder.provider_id == party.id,
            SupplierOrder.one_c_number == number,
        )
        doc = SupplierOrder(
            provider_id=party.id, one_c_number=number, source_one_c=True,
            source_type=ORDER_TRACKING_SOURCE.DRAGONZAP_SEARCH.value,
            status=SUPPLIER_ORDER_STATUS.SENT, sent_at=doc_date,
            created_by_user_id=user_id,
        )
        doc.items = [SupplierOrderItem(
            autopart_id=part.id, oem_number=part.oem_number, brand_name=part.brand.name,
            autopart_name=part.name, quantity=qty, price=price,
        ) for part, qty, price, _, _ in planned]
    else:
        doc_type = (StockDocumentType.MANUAL_RECEIPT if kind == "inbound_stock_receipt"
                    else StockDocumentType.MANUAL_WRITEOFF)
        await reject_possible_duplicate(
            session, StockDocument, StockDocument.doc_type == doc_type,
            StockDocument.document_number == number,
        )
        doc = StockDocument(
            doc_type=doc_type, document_number=number, document_date=doc_date,
            status=StockDocumentStatus.DRAFT, warehouse_id=warehouse.id,
            external_id=ref, source_one_c=True, sync_status=SyncStatus.SYNCED,
            reason="Документ из УНФ",
        )
        doc.items = [StockDocumentItem(autopart_id=part.id, quantity=qty, cost_price=price)
                     for part, qty, price, _, _ in planned]
    session.add(doc)
    await session.flush()
    await register_inbound(session, kind, document, entity_type, doc.id,
                           expected_rows(planned, raw))
    return {"id": doc.id, "entity_type": entity_type, "created": True}


def auto_import_enabled():
    return os.getenv("ONE_C_AUTO_IMPORT_DOCUMENTS", "true").lower() in {"1", "true", "yes"}


async def import_ready_documents(session, limit=15):
    """Bounded automatic import. Each document is independently transactional."""
    if not auto_import_enabled():
        return {"enabled": False, "created": 0}
    entry = OneCODataCatalogEntry
    rows = (await session.scalars(select(entry).join(
        OneCODataCatalogState, (entry.kind == OneCODataCatalogState.kind)
        & (entry.scan == OneCODataCatalogState.active_scan),
    ).where(entry.kind.in_(DOCUMENT_TYPES),
            entry.data["import_attempted"].as_boolean().is_not(True),
            or_(
                entry.data["posted"].as_boolean().is_(True)
                & entry.data["deleted"].as_boolean().is_(False),
                exists(select(OneCExchangeEvent.id).where(
                    OneCExchangeEvent.ed_unf_ref == entry.ref,
                    OneCExchangeEvent.payload["unf_origin"].as_boolean().is_(True),
                )),
            ))
        .order_by(entry.data["date"].as_string(), entry.id).limit(limit))).all()
    created = 0
    for row in rows:
        error = None
        try:
            async with session.begin_nested():
                result = await import_unf_document(session, row.kind, row.ref)
            created += int(result["created"])
            error = result.get("error")
        except ValueError as exc:
            error = str(exc)
        row.data = {**row.data, "import_attempted": True, "import_error": error}
    return {"enabled": True, "created": created, "checked": len(rows)}

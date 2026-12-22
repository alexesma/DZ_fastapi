"""Create warehouse return drafts from posted UNF returns after matching the basis."""

import os
from decimal import Decimal, InvalidOperation

from sqlalchemy import func, select

from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.inventory import (
    ReturnDocumentStatus,
    ReturnFromCustomer,
    ReturnItem,
    ReturnToSupplier,
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
    SyncStatus,
)
from dz_fastapi.models.one_c import OneCExchangeEvent, OneCODataCatalogEntry, OneCODataCatalogState
from dz_fastapi.models.partner import SupplierReceipt, SupplierReceiptItem
from dz_fastapi.services.one_c_enterprise_data_apply import _parse_date
from dz_fastapi.services.one_c_enterprise_data_export import event_document_ref
from dz_fastapi.services.one_c_odata_inbound import inbound_document
from dz_fastapi.services.one_c_odata_reconcile import _article, _catalog_lookup, _party_request

CUSTOMER_RETURN_OPERATIONS = {"ВозвратОтПокупателя", "ВозвратОтКлиента"}
SUPPLIER_RETURN_OPERATIONS = {"ВозвратПоставщику"}


def _decimal(value):
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError):
        raise ValueError("В строке УНФ некорректное количество или цена") from None
    if not result.is_finite():
        raise ValueError("В строке УНФ некорректное количество или цена")
    return result


async def import_unf_return(session, kind, ref, basis_id, user_id):
    """The operation, party, goods and quantities must match the selected original."""
    entry = await inbound_document(session, kind, ref)
    if entry is None:
        raise ValueError("Возврат отсутствует в полном снимке УНФ")
    item = entry.data
    raw = item["data"]
    customer_return = kind == "inbound_receipts" and item["operation"] in CUSTOMER_RETURN_OPERATIONS
    supplier_return = kind == "inbound_sales" and item["operation"] in SUPPLIER_RETURN_OPERATIONS
    if not (customer_return or supplier_return) or not item["posted"] or item["deleted"]:
        raise ValueError("Выбранный документ не является проведённым возвратом")
    model = ReturnFromCustomer if customer_return else ReturnToSupplier
    existing = (await session.scalars(select(model.id).where(model.external_id == ref))).all()
    if existing:
        if len(existing) != 1:
            raise ValueError("GUID возврата уже используется несколькими документами")
        return {"id": existing[0], "created": False}
    return_entity = "customer_return" if customer_return else "supplier_return"
    outgoing = (await session.execute(select(
        OneCExchangeEvent.entity_id, OneCExchangeEvent.ed_unf_ref, OneCExchangeEvent.payload,
    ).where(OneCExchangeEvent.entity_type == return_entity,
            OneCExchangeEvent.ed_message_no.is_not(None)))).all()
    for local_id, known_ref, payload in outgoing:
        if ref in {known_ref, event_document_ref(return_entity, local_id, payload)}:
            return {"id": local_id, "created": False}
    entity_type = "shipment" if customer_return else "supplier_receipt"
    basis_model = ShipmentDocument if customer_return else SupplierReceipt
    basis = await session.get(basis_model, basis_id)
    if basis is None or (customer_return and basis.status != ShipmentDocumentStatus.POSTED):
        raise ValueError("Исходный документ отсутствует или не проведён")
    if supplier_return and basis.posted_at is None:
        raise ValueError("Исходное поступление не проведено")
    sent = await session.scalar(select(OneCExchangeEvent).where(
        OneCExchangeEvent.entity_type == entity_type,
        OneCExchangeEvent.entity_id == basis_id,
        OneCExchangeEvent.ed_unf_posted.is_(True),
        OneCExchangeEvent.ed_unf_ref.is_not(None),
    ).order_by(OneCExchangeEvent.id.desc()).limit(1))
    if sent is None:
        raise ValueError("Сначала сопоставьте исходный документ с УНФ")
    expected = sent.ed_odata_expected or {}
    party = raw.get("Контрагент_Key")
    organization = raw.get("Организация_Key")
    if not party:
        raise ValueError("Контрагент возврата не указан")
    if party != expected.get("party_ref"):
        # Historical documents and existing UNF cards may have no saved XML
        # or use a different counterparty GUID. Verify the actual original and
        # independently match the local customer/provider before importing.
        from dz_fastapi.services.one_c_inbound_documents import catalogue, match_party

        source_kind = "inbound_sales" if customer_return else "inbound_receipts"
        original = await inbound_document(session, source_kind, sent.ed_unf_ref)
        if (original is None or not original.data.get("posted")
                or original.data.get("deleted")):
            raise ValueError("Исходный документ отсутствует в полном снимке УНФ")
        source_raw = original.data["data"]
        if party != source_raw.get("Контрагент_Key"):
            raise ValueError("Контрагент возврата не совпадает с исходным документом")
        basis_party_id = basis.customer_id if customer_return else basis.provider_id
        role = "customer" if customer_return else "provider"
        original_party = (sent.payload or {}).get(role) or {}
        if (original_party.get("id") == basis_party_id
                and _party_request(original_party, role)[0] == party):
            catalogue_party = (await catalogue(session, "counterparty", {party})).get(party)
            if not catalogue_party:
                raise ValueError("Контрагент не найден в полном справочнике УНФ")
            original_inn = str(original_party.get("inn") or "").strip()
            actual_inn = str(catalogue_party.get("inn") or "").strip()
            if original_inn and actual_inn and original_inn != actual_inn:
                raise ValueError("ИНН контрагента возврата не совпадает с исходным документом")
        else:
            local_party = await match_party(session, raw, customer_return)
            if local_party.id != basis_party_id:
                raise ValueError("Контрагент возврата не совпадает с документом DragonZap")
        expected = {**expected, "organization_ref": source_raw.get("Организация_Key")}
    if (organization and expected.get("organization_ref")
            and organization != expected["organization_ref"]):
        raise ValueError("Организация возврата не совпадает с исходным документом")
    indicated_basis = raw.get("ДокументОснование_Key") or raw.get("ДокументОснование")
    if indicated_basis and indicated_basis != "00000000-0000-0000-0000-000000000000":
        if indicated_basis != sent.ed_unf_ref:
            raise ValueError("В УНФ указан другой исходный документ")
    rows = raw.get("Запасы")
    if not rows or not isinstance(rows, list):
        raise ValueError("В возврате нет строк запасов")
    source_model = ShipmentDocumentItem if customer_return else SupplierReceiptItem
    source_column = source_model.document_id if customer_return else source_model.receipt_id
    source_rows = (await session.scalars(select(source_model).where(
        source_column == basis_id
    ).with_for_update(of=source_model))).all()
    refs = {row.get("Номенклатура_Key") or row.get("Номенклатура") for row in rows}
    catalog = await _catalog_lookup(
        session, "product", {(product_ref, None) for product_ref in refs}
    )
    if len(catalog) != len(refs):
        raise ValueError("Не все товары возврата сопоставлены со справочником УНФ")
    # Match the actual reference that was sent for each local source product.
    entries = (await session.scalars(select(OneCODataCatalogEntry).join(
        OneCODataCatalogState,
        (OneCODataCatalogEntry.kind == OneCODataCatalogState.kind)
        & (OneCODataCatalogEntry.scan == OneCODataCatalogState.active_scan),
    ).where(OneCODataCatalogEntry.kind == "product",
            OneCODataCatalogEntry.ref.in_(refs)))).all()
    parts = {row.ref: row.data for row in entries}
    planned = []
    requested = {}
    local_fk = (ReturnItem.shipment_item_id if customer_return
                else ReturnItem.supplier_receipt_item_id)
    return_fk = (ReturnItem.return_from_customer_id if customer_return
                 else ReturnItem.return_to_supplier_id)
    for row in rows:
        product_ref = row.get("Номенклатура_Key") or row.get("Номенклатура")
        product = parts.get(product_ref, {})
        code = str(product.get("code") or "")
        if not code.startswith("DZ-") or not code[3:].isdigit() or len(code) > 13:
            raise ValueError("У номенклатуры УНФ нет подтверждённого кода DragonZap")
        part_id = int(code[3:])
        if part_id > 2147483647:
            raise ValueError("Код DragonZap вне допустимого диапазона")
        part = await session.get(AutoPart, part_id)
        if part is None or _article(part.oem_number) != _article(product.get("article")):
            raise ValueError("Артикул номенклатуры не совпадает")
        candidates = [source for source in source_rows if source.autopart_id == part_id]
        if len(candidates) != 1:
            raise ValueError("Строку исходного документа нельзя определить однозначно")
        source = candidates[0]
        qty = _decimal(row.get("Количество"))
        price = _decimal(row.get("Цена"))
        if qty <= 0 or qty != qty.to_integral_value() or price < 0:
            raise ValueError("Количество должно быть целым положительным, цена неотрицательной")
        used = await session.scalar(select(func.coalesce(func.sum(ReturnItem.quantity), 0)).join(
            model, model.id == return_fk,
        ).where(local_fk == source.id, model.status != ReturnDocumentStatus.REJECTED))
        max_qty = source.quantity if customer_return else source.received_quantity
        requested[source.id] = requested.get(source.id, 0) + int(qty)
        if requested[source.id] + used > int(max_qty or 0):
            raise ValueError("Количество возврата превышает остаток исходной строки")
        planned.append((source, part, int(qty), price))
    doc = model(
        doc_number=item["number"], doc_date=_parse_date(item["date"]),
        external_id=ref, source_one_c=True, sync_status=SyncStatus.SYNCED,
        warehouse_id=basis.warehouse_id, created_by_user_id=user_id,
        status=ReturnDocumentStatus.CREATED, reason="Возврат из УНФ",
    )
    if customer_return:
        doc.customer_id = basis.customer_id
        doc.shipment_document_id = basis.id
        doc.source_kind = "one_c"
    else:
        doc.provider_id = basis.provider_id
        doc.supplier_receipt_id = basis.id
    session.add(doc)
    await session.flush()
    for source, part, qty, price in planned:
        source_vat = getattr(source, "vat_rate", None)
        return_item = ReturnItem(
            autopart_id=part.id, quantity=qty, price=price,
            vat_rate=source_vat if source_vat is not None else Decimal("22"),
            oem_number=part.oem_number,
            price_includes_vat=getattr(source, "price_includes_vat", True),
        )
        if customer_return:
            return_item.return_from_customer_id = doc.id
            return_item.shipment_item_id = source.id
        else:
            return_item.return_to_supplier_id = doc.id
            return_item.supplier_receipt_item_id = source.id
        session.add(return_item)
    await session.flush()
    return {"id": doc.id, "created": True}


async def import_ready_returns(session, limit=10):
    """Import only posted returns whose original document has an exact UNF GUID."""
    if os.getenv("ONE_C_AUTO_IMPORT_RETURNS", "").lower() not in {"1", "true", "yes"}:
        return {"enabled": False, "created": 0}
    entry = OneCODataCatalogEntry
    rows = (await session.scalars(select(entry).join(
        OneCODataCatalogState, (entry.kind == OneCODataCatalogState.kind)
        & (entry.scan == OneCODataCatalogState.active_scan),
    ).where(
        entry.kind.in_(("inbound_receipts", "inbound_sales")),
        entry.data["operation"].as_string().in_(
            CUSTOMER_RETURN_OPERATIONS | SUPPLIER_RETURN_OPERATIONS
        ),
        entry.data["posted"].as_boolean().is_(True),
        entry.data["deleted"].as_boolean().is_(False),
        entry.data["import_attempted"].as_boolean().is_not(True),
    ).order_by(entry.id).limit(limit))).all()
    created = 0
    for row in rows:
        raw = row.data["data"]
        basis_ref = raw.get("ДокументОснование_Key") or raw.get("ДокументОснование")
        entity_type = "shipment" if row.kind == "inbound_receipts" else "supplier_receipt"
        basis = (await session.execute(select(OneCExchangeEvent.entity_id).where(
            OneCExchangeEvent.entity_type == entity_type,
            OneCExchangeEvent.ed_unf_ref == basis_ref,
            OneCExchangeEvent.ed_unf_posted.is_(True),
        ).distinct())).scalars().all() if isinstance(basis_ref, str) and basis_ref else []
        # An absent/ambiguous basis remains in the operator's inbound list.
        error = None
        if len(basis) != 1:
            error = "Не удалось автоматически определить исходный документ"
        else:
            try:
                async with session.begin_nested():
                    from dz_fastapi.services.one_c_inbound_documents import import_unf_document

                    result = await import_unf_document(
                        session, row.kind, row.ref, basis_id=basis[0]
                    )
                created += int(result["created"])
            except ValueError as exc:
                error = str(exc)
        row.data = {**row.data, "import_attempted": True, "import_error": error}
    return {"enabled": True, "created": created, "checked": len(rows)}

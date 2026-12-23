from datetime import date
from types import SimpleNamespace

import pytest
from sqlalchemy import select

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.diadoc import DiadocIncomingDocument
from dz_fastapi.models.partner import (
    SUPPLIER_ORDER_STATUS,
    SupplierOrder,
    SupplierOrderItem,
    SupplierReceipt,
    SupplierReceiptItem,
    SupplierResponseConfig,
)
from dz_fastapi.services.diadoc_documents import process_diadoc_incoming_document
from dz_fastapi.services.supplier_order_responses import (
    _split_overdelivered_payloads,
    process_supplier_response_messages,
)

MASK = r"^(UPD_Dop_\d{4}_.+\.xls|ON_NSCHFDOP.*\.xml)$"


def upd_xml(article: str, number="ТМРНБ-26-190198", qty=2, total="240.00") -> bytes:
    return f"""<?xml version="1.0" encoding="utf-8"?>
<Файл ИдФайл="ON_NSCHFDOPPR_x" ВерсФорм="5.03">
  <Документ КНД="1115131" Функция="СЧФДОП">
    <СвСчФакт НомерДок="{number}" ДатаДок="09.04.2026"/>
    <ТаблСчФакт>
      <СведТов НомСтр="1" НаимТов="Фильтр" КолТов="{qty}" ЦенаТов="100.00"
               СтТовУчНал="{total}">
        <ДопСведТов КодТов="{article}" КрНаимСтрПр="КИТАЙ"/>
        <СвДТ НомерДТ="10702070/120626/0011223"/>
      </СведТов>
      <ВсегоОпл СтТовУчНалВсего="{total}"/>
    </ТаблСчФакт>
  </Документ>
</Файл>""".encode()


async def prepare(session, provider, autopart):
    provider.email_contact = "supplier@example.com"
    order = SupplierOrder(provider_id=provider.id, status=SUPPLIER_ORDER_STATUS.SENT)
    session.add(order)
    await session.flush()
    item = SupplierOrderItem(
        supplier_order_id=order.id, autopart_id=autopart.id,
        oem_number=autopart.oem_number, brand_name=autopart.brand.name,
        autopart_name=autopart.name, quantity=3, price=100.0,
    )
    session.add(item)
    config = SupplierResponseConfig(
        provider_id=provider.id, name="Doc xml", sender_emails=["supplier@example.com"],
        response_type="file", file_payload_type="document",
        shipping_doc_filename_pattern=MASK, process_shipping_docs=True, is_active=True,
    )
    session.add(config)
    await session.commit()
    return order, item, config


async def receipts(session):
    return (await session.execute(select(SupplierReceipt))).scalars().all()


@pytest.mark.asyncio
async def test_email_upd_xml_marked_as_shipping_doc_creates_receipt(
    monkeypatch, test_session, created_providers, created_autopart, tmp_path
):
    provider = created_providers[0]
    order, item, _ = await prepare(test_session, provider, created_autopart)

    async def fake_fetch(session, *, date_from, date_to=None, **kwargs):
        return [(SimpleNamespace(
            from_="supplier@example.com", subject=f"Заказ поставщику #{order.id}: УПД",
            text="", html=None,
            attachments=[SimpleNamespace(
                filename="ON_NSCHFDOPPR_2BM_1.xml",
                payload=upd_xml(created_autopart.oem_number),
            )],
            received_at=None, date=None, external_id="xml-upd-1", uid=None,
            folder_name="INBOX",
        ), None)]

    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses._fetch_supplier_response_messages",
        fake_fetch,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR", str(tmp_path)
    )
    result = await process_supplier_response_messages(test_session)
    assert result["processed_messages"] == 1
    receipt = (await receipts(test_session))[0]
    assert receipt.document_number == "ТМРНБ-26-190198"
    row = (await test_session.execute(select(SupplierReceiptItem))).scalar_one()
    assert row.received_quantity == 2
    assert float(row.total_price_with_vat) == 240.0
    assert float(row.price) == 120.0
    assert row.gtd_code == "10702070/120626/0011223"


@pytest.mark.asyncio
async def test_diadoc_upd_xml_creates_one_receipt_and_is_idempotent(
    test_session, created_providers, created_autopart, tmp_path
):
    provider = created_providers[0]
    order, item, config = await prepare(test_session, provider, created_autopart)
    path = tmp_path / "ON_NSCHFDOPPR_froza.xml"
    path.write_bytes(upd_xml(created_autopart.oem_number))
    doc = DiadocIncomingDocument(
        environment="staging", box_id_guid="box", message_id="m1", entity_id="e1",
        provider_id=provider.id, file_name=path.name, document_number="ТМРНБ-26-190198",
        document_date=date(2026, 4, 9), local_file_path=str(path),
        raw_metadata={"TypeNamedId": "UniversalTransferDocument"},
    )
    test_session.add(doc)
    await test_session.commit()
    result = await process_diadoc_incoming_document(
        test_session, document=doc, provider_id=provider.id,
        response_config_id=config.id, download_content_if_missing=False,
    )
    assert result.get("import_error_details") is None
    assert len(result["receipt_ids"]) == 1
    rows = (await test_session.execute(select(SupplierReceiptItem))).scalars().all()
    assert [r.received_quantity for r in rows] == [2]
    again = await process_diadoc_incoming_document(
        test_session, document=doc, provider_id=provider.id,
        response_config_id=config.id, download_content_if_missing=False,
    )
    assert again.get("already_processed") is True, again
    assert len(await receipts(test_session)) == 1


@pytest.mark.asyncio
async def test_diadoc_upd_xml_without_mask_is_recognised_by_file_name(
    test_session, created_providers, created_autopart, tmp_path
):
    provider = created_providers[0]
    order, item, config = await prepare(test_session, provider, created_autopart)
    config.shipping_doc_filename_pattern = None
    path = tmp_path / "ON_NSCHFDOPPR_nomask.xml"
    path.write_bytes(upd_xml(created_autopart.oem_number))
    doc = DiadocIncomingDocument(
        environment="staging", box_id_guid="box", message_id="m2", entity_id="e2",
        provider_id=provider.id, file_name=path.name, document_number="1",
        document_date=date(2026, 4, 9), local_file_path=str(path),
        raw_metadata={"TypeNamedId": "UniversalTransferDocument"},
    )
    test_session.add(doc)
    await test_session.commit()
    result = await process_diadoc_incoming_document(
        test_session, document=doc, provider_id=provider.id,
        response_config_id=config.id, download_content_if_missing=False,
    )
    assert len(result["receipt_ids"]) == 1


@pytest.mark.asyncio
async def test_diadoc_upd_xml_accepted_by_excel_format_config(
    test_session, created_providers, created_autopart, tmp_path
):
    provider = created_providers[0]
    order, item, config = await prepare(test_session, provider, created_autopart)
    config.file_format = "excel"
    path = tmp_path / "ON_NSCHFDOPPR_excelcfg.xml"
    path.write_bytes(upd_xml(created_autopart.oem_number))
    doc = DiadocIncomingDocument(
        environment="staging", box_id_guid="box", message_id="m3", entity_id="e3",
        provider_id=provider.id, file_name=path.name, document_number="1",
        document_date=date(2026, 4, 9), local_file_path=str(path),
        raw_metadata={"TypeNamedId": "UniversalTransferDocument"},
    )
    test_session.add(doc)
    await test_session.commit()
    result = await process_diadoc_incoming_document(
        test_session, document=doc, provider_id=provider.id,
        response_config_id=config.id, download_content_if_missing=False,
    )
    assert len(result["receipt_ids"]) == 1
    assert "Формат файла" not in str(result.get("import_error_details"))


@pytest.mark.asyncio
async def test_non_upd_xml_does_not_break_processing(
    test_session, created_providers, created_autopart, tmp_path
):
    provider = created_providers[0]
    order, item, config = await prepare(test_session, provider, created_autopart)
    path = tmp_path / "ON_NSCHFDOPPR_broken.xml"
    path.write_bytes(b"<root><nothing/></root>")
    doc = DiadocIncomingDocument(
        environment="staging", box_id_guid="box", message_id="m3", entity_id="e3",
        provider_id=provider.id, file_name=path.name, document_number="2",
        document_date=date(2026, 4, 9), local_file_path=str(path),
        raw_metadata={"TypeNamedId": "UniversalTransferDocument"},
    )
    test_session.add(doc)
    await test_session.commit()
    result = await process_diadoc_incoming_document(
        test_session, document=doc, provider_id=provider.id,
        response_config_id=config.id, download_content_if_missing=False,
    )
    assert result["receipt_ids"] == []
    assert "ни одна товарная строка" in (result.get("import_error_details") or "")
    assert now_moscow()


def upd_with_shipment(article: str, invoice_date="09.04.2026", ship_date=None) -> bytes:
    ship = (
        f'<ДокПодтвОтгр НаимДокОтгр="УПД" НомДокОтгр="1" ДатаДокОтгр="{ship_date}"/>'
        if ship_date
        else ""
    )
    return f"""<?xml version="1.0" encoding="utf-8"?>
<Файл ВерсФорм="5.03"><Документ КНД="1115131">
<СвСчФакт НомерДок="55" ДатаДок="{invoice_date}">{ship}</СвСчФакт>
<ТаблСчФакт><СведТов НомСтр="1" НаимТов="Ф" КолТов="2" ЦенаТов="100.00" СтТовУчНал="240.00">
<ДопСведТов КодТов="{article}"/></СведТов><ВсегоОпл СтТовУчНалВсего="240.00"/></ТаблСчФакт>
</Документ></Файл>""".encode()


def test_shipment_date_preferred_over_invoice_date():
    from dz_fastapi.services.supplier_order_responses import _parse_upd_xml_attachment

    with_ship = _parse_upd_xml_attachment(upd_with_shipment("A1", ship_date="05.04.2026"), "a.xml")
    assert with_ship[0].document_date == date(2026, 4, 5)
    without = _parse_upd_xml_attachment(upd_with_shipment("A1"), "a.xml")
    assert without[0].document_date == date(2026, 4, 9)


@pytest.mark.asyncio
async def test_receipt_date_is_document_date_not_processing_date(
    test_session, created_providers, created_autopart, tmp_path
):
    """Строки без заказа (нет совпадения) раньше теряли дату документа."""
    provider = created_providers[0]
    order, item, config = await prepare(test_session, provider, created_autopart)
    path = tmp_path / "ON_NSCHFDOPPR_unmatched.xml"
    path.write_bytes(upd_with_shipment("NO-SUCH-ARTICLE-1", invoice_date="29.10.2026"))
    doc = DiadocIncomingDocument(
        environment="staging", box_id_guid="box", message_id="m9", entity_id="e9",
        provider_id=provider.id, file_name=path.name, document_number="55",
        document_date=date(2026, 10, 29), local_file_path=str(path),
        raw_metadata={"TypeNamedId": "UniversalTransferDocument"},
    )
    test_session.add(doc)
    await test_session.commit()
    await process_diadoc_incoming_document(
        test_session, document=doc, provider_id=provider.id,
        response_config_id=config.id, download_content_if_missing=False,
    )
    receipt = (await receipts(test_session))[0]
    assert receipt.document_date == date(2026, 10, 29)
    assert receipt.document_number == "55"


@pytest.mark.asyncio
async def test_fix_script_service_corrects_date_and_logs_in_comment(
    test_session, created_providers, tmp_path
):
    from dz_fastapi.models.partner import SupplierOrderAttachment, SupplierOrderMessage
    from dz_fastapi.services.supplier_receipt_fixes import fix_receipt_document_date

    provider = created_providers[0]
    path = tmp_path / "ON_NSCHFDOPPR_x.xml"
    path.write_bytes(upd_with_shipment("A1", invoice_date="29.10.2026"))
    message = SupplierOrderMessage(
        provider_id=provider.id, message_type="SHIPPING_DOC", received_at=now_moscow()
    )
    test_session.add(message)
    await test_session.flush()
    test_session.add(SupplierOrderAttachment(
        message_id=message.id, filename=path.name, file_path=str(path),
    ))
    receipt = SupplierReceipt(
        provider_id=provider.id, source_message_id=message.id,
        document_date=date(2026, 11, 1), posted_at=now_moscow(), comment="Авто",
    )
    test_session.add(receipt)
    await test_session.commit()
    dry = await fix_receipt_document_date(test_session, receipt_id=receipt.id)
    assert dry["status"] == "needs_fix" and dry["xml_date"] == date(2026, 10, 29)
    await test_session.refresh(receipt)
    assert receipt.document_date == date(2026, 11, 1)  # отчёт ничего не меняет
    done = await fix_receipt_document_date(test_session, receipt_id=receipt.id, apply=True)
    assert done["status"] == "fixed"
    await test_session.refresh(receipt)
    assert receipt.document_date == date(2026, 10, 29)
    assert receipt.posted_at is not None
    assert "Дата документа исправлена" in receipt.comment


def test_overdelivery_is_split_into_linked_and_free_rows():
    item = SimpleNamespace(id=5, confirmed_quantity=None, quantity=100, received_quantity=10)
    payloads = [
        {
            "supplier_order_item_id": 5,
            "received_quantity": 409,
            "oem_number": "X",
            "marking_codes": list(map(str, range(409))),
            "total_price_with_vat": 409.01,
        },
        {"supplier_order_item_id": None, "received_quantity": 3, "oem_number": "Y"},
    ]
    result = _split_overdelivered_payloads(payloads, {5: item})
    assert [(r['supplier_order_item_id'], r['received_quantity']) for r in result] == [
        (5, 90),
        (None, 319),
        (None, 3),
    ]
    assert [r['total_price_with_vat'] for r in result[:2]] == [90.0, 319.01]
    assert result[0]['marking_codes'] == payloads[0]['marking_codes'][:90]
    assert result[1]['marking_codes'] == payloads[0]['marking_codes'][90:]
    assert result[1]['is_excess'] is True
    assert 'is_excess' not in result[2]


@pytest.mark.asyncio
async def test_relink_posted_receipt_to_earlier_order(
    test_session, created_providers, created_autopart
):
    from dz_fastapi.services.receipt_relink import relink_receipt_to_orders

    provider = created_providers[0]
    order, item, _ = await prepare(test_session, provider, created_autopart)
    receipt = SupplierReceipt(
        provider_id=provider.id,
        document_number='R-1',
        document_date=date.today(),
        posted_at=now_moscow(),
    )
    test_session.add(receipt)
    await test_session.flush()
    test_session.add(
        SupplierReceiptItem(
            receipt_id=receipt.id,
            autopart_id=created_autopart.id,
            oem_number=created_autopart.oem_number,
            brand_name=created_autopart.brand.name,
            received_quantity=5,
            total_price_with_vat=500,
        )
    )
    await test_session.commit()
    item_id, order_id = item.id, order.id

    preview = await relink_receipt_to_orders(
        test_session, receipt_id=receipt.id
    )
    assert [m['received_quantity'] for m in preview['matches']] == [3]
    assert preview['matches'][0]['excess'] == 2
    assert preview['applied'] is False

    applied = await relink_receipt_to_orders(
        test_session, receipt_id=receipt.id, apply=True
    )
    assert applied['applied'] is True
    test_session.expire_all()
    rows = (
        (
            await test_session.execute(
                select(SupplierReceiptItem).order_by(SupplierReceiptItem.id)
            )
        )
        .scalars()
        .all()
    )
    assert [(r.supplier_order_item_id, r.received_quantity) for r in rows] == [
        (item_id, 3),
        (None, 2),
    ]
    assert rows[0].supplier_order_id == order_id
    refreshed = await test_session.get(SupplierOrderItem, item_id)
    assert refreshed.received_quantity == 3


@pytest.mark.asyncio
async def test_find_receipts_to_relink_only_with_open_orders(
    test_session, created_providers, created_autopart
):
    from datetime import timedelta

    from dz_fastapi.services.receipt_relink import find_receipts_to_relink

    provider = created_providers[0]
    receipt = SupplierReceipt(
        provider_id=provider.id, posted_at=now_moscow()
    )
    test_session.add(receipt)
    await test_session.flush()
    test_session.add(
        SupplierReceiptItem(receipt_id=receipt.id, received_quantity=1)
    )
    await test_session.commit()
    since = now_moscow() - timedelta(days=14)
    assert await find_receipts_to_relink(test_session, since=since) == []
    await prepare(test_session, provider, created_autopart)
    assert await find_receipts_to_relink(test_session, since=since) == [
        receipt.id
    ]


@pytest.mark.asyncio
async def test_reprocess_draft_rebuilds_receipt_with_free_excess(
    test_session, created_providers, created_autopart, tmp_path
):
    provider = created_providers[0]
    order, item, config = await prepare(test_session, provider, created_autopart)
    path = tmp_path / "ON_NSCHFDOPPR_over.xml"
    # заказано 3, в документе 5
    path.write_bytes(upd_xml(created_autopart.oem_number, qty=5, total="500.00"))
    doc = DiadocIncomingDocument(
        environment="staging", box_id_guid="box", message_id="m9", entity_id="e9",
        provider_id=provider.id, file_name=path.name, document_number="9",
        document_date=date.today(), local_file_path=str(path),
        raw_metadata={"TypeNamedId": "UniversalTransferDocument"},
    )
    test_session.add(doc)
    await test_session.commit()
    first = await process_diadoc_incoming_document(
        test_session, document=doc, provider_id=provider.id,
        response_config_id=config.id, download_content_if_missing=False,
    )
    receipt = await test_session.get(SupplierReceipt, first["receipt_ids"][0])
    receipt.posted_at = None  # имитируем старый черновик
    await test_session.commit()
    again = await process_diadoc_incoming_document(
        test_session, document=doc, provider_id=provider.id,
        response_config_id=config.id, download_content_if_missing=False,
        reprocess_draft=True,
    )
    rows = (
        await test_session.execute(
            select(SupplierReceiptItem).where(
                SupplierReceiptItem.receipt_id.in_(again["receipt_ids"])
            )
        )
    ).scalars().all()
    assert sorted(
        (r.supplier_order_item_id is not None, r.received_quantity) for r in rows
    ) == [(False, 2), (True, 3)]


@pytest.mark.asyncio
async def test_diadoc_document_linked_to_email_receipt_by_number_and_date(
    test_session, created_providers, created_autopart, tmp_path
):
    from dz_fastapi.models.partner import SupplierOrderMessage

    provider = created_providers[0]
    order, item, config = await prepare(test_session, provider, created_autopart)
    message = SupplierOrderMessage(
        provider_id=provider.id,
        message_type="SHIPPING_DOC",
        source_uid="uid-1",
        subject="УПД по почте",
        received_at=now_moscow(),
    )
    test_session.add(message)
    await test_session.flush()
    test_session.add(
        SupplierReceipt(
            provider_id=provider.id,
            source_message_id=message.id,
            document_number="ТМРНБ-26-190198",
            document_date=date(2026, 4, 9),
            posted_at=now_moscow(),
        )
    )
    path = tmp_path / "ON_NSCHFDOPPR_dup.xml"
    path.write_bytes(upd_xml(created_autopart.oem_number))
    doc = DiadocIncomingDocument(
        environment="staging", box_id_guid="box", message_id="mdup", entity_id="edup",
        provider_id=provider.id, file_name=path.name, document_number="тмрнб-26-190198",
        document_date=date(2026, 4, 9), local_file_path=str(path),
        raw_metadata={"TypeNamedId": "UniversalTransferDocument"},
    )
    test_session.add(doc)
    await test_session.commit()
    result = await process_diadoc_incoming_document(
        test_session, document=doc, provider_id=provider.id,
        response_config_id=config.id, download_content_if_missing=False,
    )
    assert result.get("dedup_action") == "linked"
    assert len(await receipts(test_session)) == 1


@pytest.mark.asyncio
async def test_merge_diadoc_duplicate_receipt_keeps_email_receipt(
    test_session, created_providers, created_autopart, tmp_path
):
    from dz_fastapi.models.partner import SupplierOrderMessage
    from dz_fastapi.services.supplier_document_dedup import merge_diadoc_duplicate_receipt

    provider = created_providers[0]
    order, item, config = await prepare(test_session, provider, created_autopart)
    path = tmp_path / "ON_NSCHFDOPPR_merge.xml"
    path.write_bytes(upd_xml(created_autopart.oem_number))
    doc = DiadocIncomingDocument(
        environment="staging", box_id_guid="box", message_id="mm", entity_id="em",
        provider_id=provider.id, file_name=path.name, document_number="ТМРНБ-26-190198",
        document_date=date(2026, 4, 9), local_file_path=str(path),
        raw_metadata={"TypeNamedId": "UniversalTransferDocument"},
    )
    test_session.add(doc)
    await test_session.commit()
    first = await process_diadoc_incoming_document(
        test_session, document=doc, provider_id=provider.id,
        response_config_id=config.id, download_content_if_missing=False,
    )
    diadoc_receipt_id = first["receipt_ids"][0]
    message = SupplierOrderMessage(
        provider_id=provider.id,
        message_type="SHIPPING_DOC",
        source_uid="uid-9",
        received_at=now_moscow(),
    )
    test_session.add(message)
    await test_session.flush()
    email_receipt = SupplierReceipt(
        provider_id=provider.id,
        source_message_id=message.id,
        document_number="ТМРНБ-26-190198",
        document_date=date(2026, 4, 9),
        posted_at=now_moscow(),
    )
    test_session.add(email_receipt)
    await test_session.commit()
    email_receipt_id = email_receipt.id

    preview = await merge_diadoc_duplicate_receipt(test_session, document_id=doc.id)
    assert preview["status"] == "duplicate"
    assert preview["kept_receipt_id"] == email_receipt_id
    assert preview["diadoc_receipt_ids"] == [diadoc_receipt_id]
    assert len(await receipts(test_session)) == 2

    merged = await merge_diadoc_duplicate_receipt(
        test_session, document_id=doc.id, apply=True
    )
    assert merged["status"] == "merged", merged
    test_session.expire_all()
    remaining = await receipts(test_session)
    assert [r.id for r in remaining] == [email_receipt_id]


@pytest.mark.asyncio
async def test_merge_posts_kept_draft_when_only_duplicate_was_posted(
    test_session, created_providers, created_autopart, tmp_path
):
    from types import SimpleNamespace

    from sqlalchemy.orm import selectinload

    from dz_fastapi.models.partner import SupplierOrderMessage, SupplierReceiptItem
    from dz_fastapi.services.supplier_document_dedup import merge_diadoc_duplicate_receipt
    from dz_fastapi.services.supplier_workflow import post_supplier_receipt

    provider = created_providers[0]
    order, item, config = await prepare(test_session, provider, created_autopart)
    path = tmp_path / "ON_NSCHFDOPPR_merge2.xml"
    path.write_bytes(upd_xml(created_autopart.oem_number))
    doc = DiadocIncomingDocument(
        environment="staging", box_id_guid="box", message_id="mm2", entity_id="em2",
        provider_id=provider.id, file_name=path.name, document_number="ТМРНБ-26-190198",
        document_date=date(2026, 4, 9), local_file_path=str(path),
        raw_metadata={"TypeNamedId": "UniversalTransferDocument"},
    )
    test_session.add(doc)
    await test_session.commit()
    first = await process_diadoc_incoming_document(
        test_session, document=doc, provider_id=provider.id,
        response_config_id=config.id, download_content_if_missing=False,
    )
    diadoc_receipt_id = first["receipt_ids"][0]
    diadoc_receipt = (
        await test_session.execute(
            select(SupplierReceipt)
            .options(selectinload(SupplierReceipt.items))
            .where(SupplierReceipt.id == diadoc_receipt_id)
        )
    ).scalar_one()
    source_item = diadoc_receipt.items[0]
    warehouse_id = diadoc_receipt.warehouse_id
    item_data = {
        column.name: getattr(source_item, column.name)
        for column in SupplierReceiptItem.__table__.columns
        if column.name not in {"id", "receipt_id", "supplier_order_item_id", "supplier_order_id"}
    }
    if diadoc_receipt.posted_at is None:
        await post_supplier_receipt(
            test_session, receipt_id=diadoc_receipt_id, user=SimpleNamespace(id=None)
        )
    message = SupplierOrderMessage(
        provider_id=provider.id,
        message_type="SHIPPING_DOC",
        source_uid="uid-10",
        received_at=now_moscow(),
    )
    test_session.add(message)
    await test_session.flush()
    email_receipt = SupplierReceipt(
        provider_id=provider.id,
        warehouse_id=warehouse_id,
        source_message_id=message.id,
        document_number="ТМРНБ-26-190198",
        document_date=date(2026, 4, 9),
    )
    test_session.add(email_receipt)
    await test_session.flush()
    test_session.add(SupplierReceiptItem(receipt_id=email_receipt.id, **item_data))
    await test_session.commit()
    email_receipt_id = email_receipt.id

    merged = await merge_diadoc_duplicate_receipt(
        test_session, document_id=doc.id, apply=True
    )
    assert merged["status"] == "merged", merged
    assert merged["kept_posted"] is True
    test_session.expire_all()
    remaining = await receipts(test_session)
    assert [r.id for r in remaining] == [email_receipt_id]
    assert remaining[0].posted_at is not None


@pytest.mark.asyncio
async def test_marked_inbound_upd_is_draft_until_scanned_and_rechecked_after_sms(
    test_session, created_providers, created_autopart, tmp_path
):
    from unittest.mock import AsyncMock

    from sqlalchemy import delete
    from sqlalchemy.orm import selectinload

    from dz_fastapi.models.inventory import ReceiptMarkingScan, StockLot
    from dz_fastapi.models.settings import DiadocIntegrationSettings
    from dz_fastapi.services.diadoc_acceptance import ReceiptAcceptanceBlocked
    from dz_fastapi.services.diadoc_cloud_sign import (
        confirm_cloud_sign_task,
        start_incoming_sign_task,
    )
    from dz_fastapi.services.diadoc_documents import get_diadoc_incoming_document
    from dz_fastapi.services.receipt_marking_scan import record_marking_scan
    from dz_fastapi.services.supplier_workflow import post_supplier_receipt

    provider = created_providers[0]
    _, _, config = await prepare(test_session, provider, created_autopart)
    codes = ["010460000000001721AAAAAAAAAAAAA", "010460000000001721BBBBBBBBBBBBB"]
    units = "".join(f"<КИЗ>{code}</КИЗ>" for code in codes)
    path = tmp_path / "ON_NSCHFDOPPR_marked.xml"
    path.write_text(upd_xml(created_autopart.oem_number).decode().replace(
        "</СведТов>", f"<НомСредИдентТов>{units}</НомСредИдентТов></СведТов>"
    ))
    doc = DiadocIncomingDocument(
        environment="staging",
        box_id_guid="box",
        message_id="marked",
        entity_id="seller",
        provider_id=provider.id,
        file_name=path.name,
        local_file_path=str(path),
        raw_metadata={
            "TypeNamedId": "UniversalTransferDocument",
            "Function": "ДОП",
            "Version": "test",
        },
    )
    test_session.add(doc)
    await test_session.commit()
    doc_id = doc.id
    result = await process_diadoc_incoming_document(
        test_session, document=doc, provider_id=provider.id, response_config_id=config.id,
        download_content_if_missing=False,
    )
    assert not result.get("import_error_details")
    receipt = await test_session.scalar(
        select(SupplierReceipt)
        .where(SupplierReceipt.id == result["receipt_ids"][0])
        .options(selectinload(SupplierReceipt.items))
    )
    assert receipt.posted_at is None
    assert await test_session.scalar(select(StockLot.id)) is None
    for code in codes:
        await record_marking_scan(test_session, receipt, code)
    await post_supplier_receipt(test_session, receipt_id=receipt.id, user=SimpleNamespace(id=None))
    doc = await get_diadoc_incoming_document(test_session, document_id=doc_id)
    client = AsyncMock()
    client.generate_title_xml.return_value = (b"<title/>", "buyer.xml")
    client.cloud_sign.return_value = "token"
    client.cloud_sign_confirm.return_value = ["signature"]
    client.post_message_patch.return_value = {}
    integration = DiadocIntegrationSettings(
        signer_full_name="Иванов Иван", signer_position="Директор"
    )
    signing = dict(client=client, document=doc, integration=integration, include_receipt=False)
    task = await start_incoming_sign_task(test_session, **signing)
    await test_session.execute(
        delete(ReceiptMarkingScan).where(ReceiptMarkingScan.code == codes[1])
    )
    await test_session.commit()
    with pytest.raises(ReceiptAcceptanceBlocked):
        await confirm_cloud_sign_task(
            test_session, client=client, task=task, confirmation_code="123"
        )
    client.post_message_patch.assert_not_awaited()
    assert task.state == "error"
    with pytest.raises(ReceiptAcceptanceBlocked):
        await start_incoming_sign_task(test_session, **signing)
    task = await start_incoming_sign_task(test_session, **signing, total_code="2")
    await confirm_cloud_sign_task(test_session, client=client, task=task, confirmation_code="456")
    assert task.state == "completed"
    client.post_message_patch.assert_awaited_once()

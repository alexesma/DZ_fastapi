from datetime import timedelta
from io import BytesIO
from types import SimpleNamespace

import pandas as pd
import pytest
from openpyxl import Workbook, load_workbook
from sqlalchemy import select

import dz_fastapi.services.supplier_order_responses as response_service
from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.inventory import StockLot
from dz_fastapi.models.order_status_mapping import (
    ExternalStatusMapping,
    ExternalStatusMatchMode,
    ExternalStatusUnmapped,
    SupplierResponseAction,
)
from dz_fastapi.models.partner import (
    CUSTOMER_ORDER_SHIP_MODE,
    ORDER_TRACKING_SOURCE,
    SUPPLIER_ORDER_STATUS,
    TYPE_ORDER_ITEM_STATUS,
    TYPE_STATUS_ORDER,
    CustomerOrder,
    CustomerOrderItem,
    Order,
    OrderItem,
    ProviderPriceListConfig,
    SupplierOrder,
    SupplierOrderAttachment,
    SupplierOrderItem,
    SupplierOrderMessage,
    SupplierReceipt,
    SupplierReceiptItem,
    SupplierResponseConfig,
)
from dz_fastapi.services.customer_orders import (
    _apply_response_updates_csv,
    _apply_response_updates_excel,
    _build_order_reply_recipients,
    _build_supplier_order_recipient,
    _customer_order_auto_reply_enabled,
    _customer_order_reply_override_email,
    _normalize_email_list,
    _parse_excel_order,
    _parse_xls_order,
    _select_order_attachment,
    _supplier_order_override_email,
    send_supplier_orders,
)
from dz_fastapi.services.order_status_mapping import EXTERNAL_STATUS_SOURCE_SUPPLIER_EMAIL
from dz_fastapi.services.supplier_order_responses import (
    _extract_supplier_order_id,
    _get_message_match_context,
    expire_document_missing_items,
    process_supplier_response_messages,
)


def test_supplier_order_recipient_list_accepts_legacy_and_multiple_values():
    assert _normalize_email_list("First@Example.com; second@example.com") == [
        "first@example.com",
        "second@example.com",
    ]
    assert _normalize_email_list(
        ["first@example.com", "FIRST@example.com", "third@example.com"]
    ) == ["first@example.com", "third@example.com"]


@pytest.mark.asyncio
async def test_document_auto_post_checks_combined_quantity_of_duplicate_rows():
    order_item = SimpleNamespace(
        autopart_id=None, quantity=5, confirmed_quantity=None, received_quantity=1
    )
    payload = [
        {"supplier_order_item_id": 42, "received_quantity": 3},
        {"supplier_order_item_id": 42, "received_quantity": 2},
    ]
    assert await response_service._document_receipt_review_reason(
        None, payload, {42: order_item}
    )


def test_document_keeps_multiple_lines_for_same_order_item():
    first = response_service.AppliedSupplierResponseRow(42, 7, 2)
    second = response_service.AppliedSupplierResponseRow(42, 7, 1)
    payload = response_service._build_full_document_items_payload(
        applied_rows_by_order={7: [first, second]},
        all_orders_by_id={},
        unmatched_rows=[],
    )
    assert [row["received_quantity"] for row in payload] == [2, 1]


@pytest.mark.asyncio
async def test_document_auto_post_allows_known_catalog_item_without_supplier_order(
    test_session, created_autopart
):
    independent_row = {
        "supplier_order_item_id": None,
        "received_quantity": 2,
        "oem_number": created_autopart.oem_number,
        "brand_name": created_autopart.brand.name,
    }
    assert not await response_service._document_receipt_review_reason(
        test_session, [independent_row], {}
    )
    matching_order_item = SimpleNamespace(
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
    )
    assert await response_service._document_receipt_review_reason(
        test_session, [independent_row], {42: matching_order_item}
    )


@pytest.mark.asyncio
async def test_document_imports_known_catalog_item_without_supplier_order(
    test_session, created_autopart, created_providers
):
    provider = created_providers[0]
    message = SupplierOrderMessage(
        provider_id=provider.id,
        message_type="SHIPPING_DOC",
        received_at=now_moscow(),
    )
    test_session.add(message)
    await test_session.flush()
    independent_row = {
        "supplier_order_item_id": None,
        "received_quantity": 2,
        "oem_number": created_autopart.oem_number,
        "brand_name": created_autopart.brand.name,
        "autopart_name": created_autopart.name,
    }
    assert not await response_service._document_receipt_review_reason(
        test_session, [independent_row], {}
    )
    receipt, added = await response_service._create_single_document_receipt(
        test_session,
        provider_id=provider.id,
        message_row=message,
        items_payload=[independent_row],
        all_order_items_by_id={},
        post_now=True,
    )
    assert added == 1
    assert receipt is not None and receipt.posted_at is not None
    receipt_item = (
        await test_session.execute(
            select(SupplierReceiptItem).where(SupplierReceiptItem.receipt_id == receipt.id)
        )
    ).scalar_one()
    assert receipt_item.supplier_order_item_id is None
    assert receipt_item.autopart_id == created_autopart.id
    assert receipt_item.received_quantity == 2
    stock_lot = (
        await test_session.execute(
            select(StockLot).where(StockLot.source_receipt_item_id == receipt_item.id)
        )
    ).scalar_one()
    assert stock_lot.initial_quantity == 2


def test_apply_response_updates_excel_writes_ship_price_when_configured():
    wb = Workbook()
    ws = wb.active
    ws.cell(row=2, column=2).value = 5
    ws.cell(row=2, column=4).value = None

    source = BytesIO()
    wb.save(source)
    source.seek(0)

    config = SimpleNamespace(
        qty_col=1,
        ship_qty_col=None,
        ship_price_col=3,
        reject_qty_col=None,
        ship_mode=CUSTOMER_ORDER_SHIP_MODE.REPLACE_QTY,
    )
    item = SimpleNamespace(
        row_index=2,
        ship_qty=3,
        reject_qty=0,
        requested_price=3131.0,
    )

    output = _apply_response_updates_excel(source, config, [item])
    result = load_workbook(output)
    result_ws = result.active

    assert result_ws.cell(row=2, column=2).value == 3
    assert result_ws.cell(row=2, column=4).value == 3131.0


def test_parse_xls_uses_excel_row_number_for_response(monkeypatch):
    frame = pd.DataFrame(
        [
            [None, None, None, None, None, None, None],
            ["Заказ № 27876", None, None, None, None, None, None],
            [None, None, None, None, None, None, None],
            ["Покупатель", None, None, None, None, None, None],
            ["Поставщик", None, None, None, None, None, None],
            [None, None, None, None, None, None, None],
            ["№", "БРЕНД", "АРТИКУЛ", "КОЛИЧ", "НАИМЕНОВАНИЕ", "ЗАКУПКА", "ОТВЕТ"],
            [1, "DRAGONZAP", "DZTEST", 2, "Деталь", 100, None],
        ]
    )
    monkeypatch.setattr(pd, "read_excel", lambda *args, **kwargs: frame)
    config = SimpleNamespace(
        order_start_row=8,
        order_date_column=None,
        order_date_row=None,
        order_number_column=None,
        order_number_row=None,
        oem_col=2,
        brand_col=1,
        name_col=4,
        qty_col=3,
        price_col=5,
        ship_qty_col=6,
        ship_price_col=None,
        reject_qty_col=None,
        ship_mode=CUSTOMER_ORDER_SHIP_MODE.WRITE_SHIP_QTY,
    )

    rows, _, _, workbook = _parse_xls_order(b"xls", config)

    assert len(rows) == 1
    assert rows[0].row_index == 8
    output = _apply_response_updates_excel(
        workbook,
        config,
        [
            SimpleNamespace(
                row_index=rows[0].row_index,
                ship_qty=1,
                reject_qty=1,
                requested_price=100,
            )
        ],
    )
    result = load_workbook(output)
    assert result.active.cell(row=8, column=7).value == 1
    assert result.active.cell(row=7, column=7).value == "ОТВЕТ"


def test_parse_xls_reports_changed_column_layout(monkeypatch):
    frame = pd.DataFrame([[None] * 7])
    monkeypatch.setattr(pd, "read_excel", lambda *args, **kwargs: frame)
    config = SimpleNamespace(
        order_start_row=8,
        order_date_column=None,
        order_date_row=None,
        order_number_column=None,
        order_number_row=None,
        oem_col=6,
        brand_col=3,
        name_col=1,
        qty_col=10,
        price_col=14,
    )

    with pytest.raises(
        ValueError,
        match=r"Формат XLS изменился.*Количество=K.*Цена=O",
    ):
        _parse_xls_order(b"xls", config)


def test_select_order_attachment_ignores_inline_files_and_uses_table():
    config = SimpleNamespace(order_filename_pattern=r"order_.*\.xlsx")
    logo = SimpleNamespace(filename="logo.png", payload=b"image")
    order = SimpleNamespace(filename="unexpected-name.xlsx", payload=b"table")

    selected = _select_order_attachment(config, [logo, order])

    assert selected is order


def test_select_order_attachment_does_not_guess_between_two_tables():
    config = SimpleNamespace(order_filename_pattern=r"customer-a-.*\.xlsx")
    first = SimpleNamespace(filename="customer-b-1.xlsx", payload=b"first")
    second = SimpleNamespace(filename="customer-c-1.xlsx", payload=b"second")

    assert _select_order_attachment(config, [first, second]) is None


def test_parse_xlsx_reports_layout_when_no_rows_recognized():
    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "Заказ"
    sheet.append(["Артикул", "Бренд", "Количество"])
    payload = BytesIO()
    workbook.save(payload)
    config = SimpleNamespace(
        order_start_row=2,
        order_date_column=None,
        order_date_row=None,
        order_number_column=None,
        order_number_row=None,
        oem_col=0,
        brand_col=1,
        name_col=None,
        qty_col=2,
        price_col=None,
    )

    with pytest.raises(
        ValueError,
        match=r"XLSX.*строк 1, колонок 3.*лист «Заказ».*OEM=A.*Бренд=B.*Количество=C",
    ):
        _parse_excel_order(payload.getvalue(), config)


def test_apply_response_updates_csv_leaves_ship_price_blank_for_reject():
    df = pd.DataFrame(
        [
            ["OEM1", 2, "", ""],
            ["OEM2", 1, "", ""],
        ]
    )
    source = BytesIO()
    df.to_csv(source, index=False, header=False)
    source.seek(0)

    config = SimpleNamespace(
        qty_col=1,
        ship_qty_col=2,
        ship_price_col=3,
        reject_qty_col=None,
        ship_mode=CUSTOMER_ORDER_SHIP_MODE.WRITE_SHIP_QTY,
    )
    item = SimpleNamespace(
        row_index=1,
        ship_qty=0,
        reject_qty=1,
        requested_price=2500.0,
    )

    output = _apply_response_updates_csv(source, config, [item])
    result = pd.read_csv(output, header=None, keep_default_na=False)

    assert float(result.iat[1, 2]) == 0.0
    assert result.iat[1, 3] == ""


def test_parse_supplier_response_attachment_skips_nan_oem_rows():
    frame = pd.DataFrame(
        [
            ["E6R201B", 2, 8343.68],
            [float("nan"), 2, 8343.68],
        ]
    )
    buffer = BytesIO()
    frame.to_excel(buffer, index=False, header=False)

    rows = response_service._parse_supplier_response_attachment(
        buffer.getvalue(),
        "uniqom-doc.xlsx",
        file_payload_type="document",
        start_row=1,
        oem_col=1,
        qty_col=2,
        total_price_with_vat_col=3,
    )

    assert len(rows) == 1
    assert rows[0].oem_number == "E6R201B"
    assert rows[0].confirmed_quantity == 2
    assert rows[0].total_price_with_vat == pytest.approx(8343.68)


def test_parse_supplier_response_attachment_skips_column_number_row():
    frame = pd.DataFrame(
        [
            ["1", 3, 9, "11", "10", "10а"],
            ["1", 3, 9, "10702070/081222/3435786", "410", "КОРЕЯ"],
        ]
    )
    buffer = BytesIO()
    frame.to_excel(buffer, index=False, header=False)

    rows = response_service._parse_supplier_response_attachment(
        buffer.getvalue(),
        "uniqom-doc.xlsx",
        file_payload_type="document",
        start_row=1,
        oem_col=1,
        qty_col=2,
        total_price_with_vat_col=3,
        gtd_col=4,
        country_code_col=5,
        country_name_col=6,
    )

    assert [row.gtd_code for row in rows] == ["10702070/081222/3435786"]


def test_extract_shipping_document_number_prefers_number_from_filename():
    assert (
        response_service._extract_shipping_document_number(
            ["Универсальный передаточный документ Юником №28416 .xls"]
        )
        == "28416"
    )


def test_customer_order_auto_reply_enabled_with_default_stub(monkeypatch):
    monkeypatch.delenv("CUSTOMER_ORDER_AUTO_REPLY_ENABLED", raising=False)
    monkeypatch.delenv("CUSTOMER_ORDER_REPLY_OVERRIDE_EMAIL", raising=False)
    assert _customer_order_reply_override_email() == "info@dragonzap.ru"
    assert _customer_order_auto_reply_enabled() is True


def test_customer_order_auto_reply_can_be_fully_disabled(monkeypatch):
    monkeypatch.setenv("CUSTOMER_ORDER_AUTO_REPLY_ENABLED", "0")
    monkeypatch.setenv("CUSTOMER_ORDER_REPLY_OVERRIDE_EMAIL", "")
    assert _customer_order_reply_override_email() is None
    assert _customer_order_auto_reply_enabled() is False


def test_build_order_reply_recipients_uses_stub_override(monkeypatch):
    monkeypatch.setenv(
        "CUSTOMER_ORDER_REPLY_OVERRIDE_EMAIL",
        "info@dragonzap.ru",
    )
    config = SimpleNamespace(order_reply_emails=["client@example.com", "sales@example.com"])
    recipients = _build_order_reply_recipients(
        "sender@example.com",
        config,
    )
    original = _build_order_reply_recipients(
        "sender@example.com",
        config,
        use_override=False,
    )

    assert recipients == "info@dragonzap.ru"
    assert original == "client@example.com,sales@example.com,sender@example.com"


def test_supplier_order_override_email_defaults_to_stub(monkeypatch):
    monkeypatch.delenv("SUPPLIER_ORDER_OVERRIDE_EMAIL", raising=False)

    assert _supplier_order_override_email() == "info@dragonzap.ru"


def test_build_supplier_order_recipient_uses_stub_override(monkeypatch):
    monkeypatch.setenv("SUPPLIER_ORDER_OVERRIDE_EMAIL", "info@dragonzap.ru")
    provider = SimpleNamespace(email_contact="supplier@example.com")

    assert _build_supplier_order_recipient(provider) == "info@dragonzap.ru"
    assert _build_supplier_order_recipient(provider, use_override=False) == "supplier@example.com"


def test_extract_supplier_order_id_ignores_int32_overflow():
    assert _extract_supplier_order_id("Заказ поставщику #5709826577") is None
    assert _extract_supplier_order_id("supplier_order_2147483647.xlsx") == 2147483647


def test_extract_supplier_order_id_from_alnum_code():
    assert _extract_supplier_order_id("МастерА0000002485.xlsx") == 2485


def test_strip_quoted_reply_content_handles_inline_dash_separator():
    body = "90916-02778 ОТКАЗ ---------------- " "Кому: avtek3915@yandex.ru " "90916-02778 36863"

    assert response_service._strip_quoted_reply_content(body) == "90916-02778 ОТКАЗ"


def test_parse_supplier_text_response_keeps_reject_for_duplicate_oem():
    text = "90916-02778 ОТКАЗ " "90916-02778 36863 " "90311-50064 36863"

    parsed = response_service._parse_supplier_text_response(
        text,
        value_after_article_type="both",
        confirm_keywords=["есть", "да"],
        reject_keywords=["нет", "отказ", "0"],
    )
    rows_by_oem = {response_service._normalize_oem_key(row.oem_number): row for row in parsed.rows}
    rejected = rows_by_oem["9091602778"]

    assert rejected.text_decision == "reject"
    assert rejected.confirmed_quantity == 0
    assert rejected.response_status_raw == "ОТКАЗ"


def test_supplier_exception_reply_keeps_partial_quantity_and_rejections():
    parsed = response_service._parse_supplier_text_response(
        "Отказ по позиции ABC123. XYZ456 есть 2 из 5.",
        value_after_article_type="both",
        confirm_keywords=["есть", "да"],
        reject_keywords=["нет", "отказ", "0"],
    )
    rows = {row.oem_number: row for row in parsed.rows}
    assert rows["ABC123"].text_decision == "reject"
    assert rows["XYZ456"].text_decision == "confirm"
    assert rows["XYZ456"].confirmed_quantity == 2

    item = SupplierOrderItem(
        id=100,
        supplier_order_id=200,
        quantity=5,
        price=150,
    )
    response_service._apply_row_to_item(
        row=rows["XYZ456"],
        matched_item=item,
        default_raw_status=None,
        default_normalized_status=None,
    )
    applied = response_service._build_applied_row_payload(
        row=rows["XYZ456"], matched_item=item
    )
    assert item.confirmed_quantity == 2
    assert applied.received_quantity == 2


def test_global_confirmation_preserves_explicit_rejection():
    rejected = SupplierOrderItem(id=1, supplier_order_id=10, quantity=2, confirmed_quantity=0)
    unmentioned = SupplierOrderItem(id=2, supplier_order_id=10, quantity=2)
    order = SupplierOrder(id=10, items=[rejected, unmentioned])
    _, rows = response_service._apply_global_text_decision_to_order(
        order,
        decision="confirm",
        status_label="всё подтверждено",
        excluded_item_ids={1},
    )
    assert rejected.confirmed_quantity == 0
    assert unmentioned.confirmed_quantity == 2
    assert [row.supplier_order_item_id for row in rows] == [2]
    assert response_service._detect_global_text_decision(
        "Отказов нет",
        confirm_keywords=["есть", "отказов нет"],
        reject_keywords=["нет", "отказ"],
    )[0] == "confirm"


@pytest.mark.asyncio
async def test_exception_reply_confirms_only_unmentioned_order_items(
    monkeypatch,
    test_session,
    created_providers,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
        sent_at=now_moscow() - timedelta(minutes=10),
    )
    test_session.add(order)
    await test_session.flush()
    refused = SupplierOrderItem(
        supplier_order_id=order.id, oem_number="ABC123", quantity=2,
    )
    partial = SupplierOrderItem(
        supplier_order_id=order.id, oem_number="XYZ456", quantity=5,
    )
    unmentioned = SupplierOrderItem(
        supplier_order_id=order.id, oem_number="ZZZ789", quantity=4,
    )
    test_session.add_all([refused, partial, unmentioned])
    test_session.add(
        SupplierResponseConfig(
            provider_id=provider.id,
            name="Exceptions only",
            sender_emails=["supplier@example.com"],
            response_type="text",
            confirm_keywords=["есть", "да"],
            reject_keywords=["нет", "отказ", "0"],
            auto_confirm_unmentioned_items=True,
            is_active=True,
        )
    )
    await test_session.commit()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        kwargs["fetch_health"]["healthy"] = True
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject=f"Re: Заказ поставщику #{order.id}",
                    text="Отказ по позиции ABC123. XYZ456 есть 2 из 5.",
                    html=None,
                    attachments=[],
                    received_at=now_moscow(),
                    date=None,
                    external_id="supplier-exceptions-message",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses._fetch_supplier_response_messages",
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    await test_session.refresh(refused)
    await test_session.refresh(partial)
    await test_session.refresh(unmentioned)
    assert result["processed_messages"] == 1
    assert refused.confirmed_quantity == 0
    assert partial.confirmed_quantity == 2
    assert unmentioned.confirmed_quantity == 4
    assert refused.decision_source == "supplier"
    assert partial.decision_source == "supplier"
    assert unmentioned.decision_source == "supplier"


@pytest.mark.asyncio
async def test_get_message_match_context_ignores_out_of_range_order_id(
    monkeypatch,
    test_session,
    created_providers,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    await test_session.commit()

    monkeypatch.setattr(
        response_service,
        "_extract_supplier_order_id",
        lambda *args: 5_709_826_577,
    )

    order, matched_provider = await _get_message_match_context(
        test_session,
        sender_email="supplier@example.com",
        subject="Заказ поставщику #5709826577",
        body_preview=None,
        attachments=[],
    )

    assert order is None
    assert matched_provider is not None
    assert matched_provider.id == provider.id


@pytest.mark.asyncio
async def test_send_supplier_orders_uses_stub_override_email(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.NEW,
    )
    test_session.add(order)
    await test_session.flush()
    test_session.add(
        SupplierOrderItem(
            supplier_order_id=order.id,
            autopart_id=created_autopart.id,
            quantity=2,
            price=150.0,
        )
    )
    await test_session.commit()

    sent_calls = []

    async def fake_send_email_attachment_async(
        to_email,
        subject,
        body,
        attachment,
        filename,
        use_tls,
        **kwargs,
    ):
        sent_calls.append(
            {
                "to_email": to_email,
                "subject": subject,
                "body": body,
                "filename": filename,
                "use_tls": use_tls,
                "attachment": attachment,
            }
        )

    async def fake_get_out_account(session, purpose):
        return None

    monkeypatch.setenv("SUPPLIER_ORDER_OVERRIDE_EMAIL", "info@dragonzap.ru")
    monkeypatch.setattr(
        "dz_fastapi.services.customer_orders._send_email_attachment_async",
        fake_send_email_attachment_async,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.customer_orders._get_out_account",
        fake_get_out_account,
    )

    result = await send_supplier_orders(test_session, [order.id])
    await test_session.refresh(order)

    assert result == {"sent": 1, "failed": 0}
    assert order.status == SUPPLIER_ORDER_STATUS.SENT
    assert order.sent_at is not None
    assert len(sent_calls) == 1
    sent = sent_calls[0]
    assert sent["to_email"] == "info@dragonzap.ru"
    assert sent["subject"] == f"[STUB] Заказ поставщику № {order.id}"
    assert f"Заказ поставщику № {order.id}" in sent["body"]
    assert "Заглушка отправки заказа поставщику." in sent["body"]
    assert "Исходный адресат: supplier@example.com" in sent["body"]
    assert sent["filename"] == f"МастерА{order.id:010d}.xlsx"
    assert sent["use_tls"] is True
    workbook = load_workbook(BytesIO(sent["attachment"]))
    sheet = workbook.active
    assert sheet.title == "TDSheet"
    assert sheet["H1"].value == "Заказ поставщику"
    assert sheet["C3"].value == "Дата"
    assert sheet["C5"].value == order.id
    assert sheet["E5"].value == f"A{order.id:010d}"
    assert sheet["A9"].value == "№"
    assert sheet["C10"].value == created_autopart.oem_number
    assert sheet["G8"].value == 2
    assert float(sheet["I8"].value) == 300.0


@pytest.mark.asyncio
async def test_manual_search_supplier_order_bypasses_stub(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.NEW,
        source_type=ORDER_TRACKING_SOURCE.SEARCH_OFFERS.value,
    )
    test_session.add(order)
    await test_session.flush()
    test_session.add(
        SupplierOrderItem(
            supplier_order_id=order.id,
            autopart_id=created_autopart.id,
            quantity=2,
            price=75.0,
        )
    )
    await test_session.commit()

    sent_calls = []

    async def fake_send_email_attachment_async(
        to_email,
        subject,
        body,
        attachment,
        filename,
        use_tls,
        **kwargs,
    ):
        sent_calls.append({"to_email": to_email, "subject": subject})

    async def fake_get_out_account(session, purpose):
        return None

    monkeypatch.setenv("SUPPLIER_ORDER_OVERRIDE_EMAIL", "stub@example.com")
    monkeypatch.setattr(
        "dz_fastapi.services.customer_orders._send_email_attachment_async",
        fake_send_email_attachment_async,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.customer_orders._get_out_account",
        fake_get_out_account,
    )

    result = await send_supplier_orders(test_session, [order.id])

    assert result == {"sent": 1, "failed": 0}
    assert sent_calls == [
        {
            "to_email": "supplier@example.com",
            "subject": f"Заказ поставщику № {order.id}",
        }
    ]


@pytest.mark.asyncio
async def test_send_supplier_orders_uses_provider_stub_email(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    provider.order_stub_enabled = True
    provider.order_stub_email = "provider-stub@example.com"
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.NEW,
    )
    test_session.add(order)
    await test_session.flush()
    test_session.add(
        SupplierOrderItem(
            supplier_order_id=order.id,
            autopart_id=created_autopart.id,
            quantity=1,
            price=50.0,
        )
    )
    await test_session.commit()

    sent_calls = []

    async def fake_send_email_attachment_async(
        to_email, subject, body, attachment, filename, use_tls, **kwargs
    ):
        sent_calls.append(to_email)

    async def fake_get_out_account(session, purpose):
        return None

    monkeypatch.setattr(
        "dz_fastapi.services.customer_orders._send_email_attachment_async",
        fake_send_email_attachment_async,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.customer_orders._get_out_account",
        fake_get_out_account,
    )

    result = await send_supplier_orders(test_session, [order.id])

    assert result == {"sent": 1, "failed": 0}
    assert sent_calls == ["provider-stub@example.com"]


@pytest.mark.asyncio
async def test_send_supplier_orders_uses_provider_email_when_stub_disabled(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.NEW,
    )
    test_session.add(order)
    await test_session.flush()
    test_session.add(
        SupplierOrderItem(
            supplier_order_id=order.id,
            autopart_id=created_autopart.id,
            quantity=1,
            price=50.0,
        )
    )
    provider.order_stub_enabled = False
    await test_session.commit()

    sent_calls = []

    async def fake_send_email_attachment_async(
        to_email,
        subject,
        body,
        attachment,
        filename,
        use_tls,
        **kwargs,
    ):
        sent_calls.append(
            {
                "to_email": to_email,
                "subject": subject,
                "body": body,
            }
        )

    async def fake_get_out_account(session, purpose):
        return None

    monkeypatch.setattr(
        "dz_fastapi.services.customer_orders._send_email_attachment_async",
        fake_send_email_attachment_async,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.customer_orders._get_out_account",
        fake_get_out_account,
    )

    result = await send_supplier_orders(test_session, [order.id])

    assert result == {"sent": 1, "failed": 0}
    assert len(sent_calls) == 1
    sent = sent_calls[0]
    assert sent["to_email"] == "supplier@example.com"
    assert sent["subject"] == f"Заказ поставщику № {order.id}"
    assert f"Заказ поставщику № {order.id}" in sent["body"]
    assert f"<b>Заказ поставщику № {order.id}</b>" in sent["body"]
    assert "<table" in sent["body"]


@pytest.mark.asyncio
async def test_send_supplier_orders_uses_subject_and_recipient_from_pricelist_config(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
):
    provider = created_providers[0]
    provider.email_contact = "manager@example.com"
    config = ProviderPriceListConfig(
        provider_id=provider.id,
        start_row=1,
        oem_col=1,
        qty_col=3,
        price_col=4,
        name_price="Ixora APR",
        order_email_subject="UAI8184172/APR",
        order_email_to="legacy@example.com",
        order_emails=["robot@example.com", "copy@example.com"],
    )
    test_session.add(config)
    await test_session.flush()
    order = SupplierOrder(
        provider_id=provider.id,
        provider_config_id=config.id,
        status=SUPPLIER_ORDER_STATUS.NEW,
    )
    test_session.add(order)
    await test_session.flush()
    test_session.add(
        SupplierOrderItem(
            supplier_order_id=order.id,
            autopart_id=created_autopart.id,
            quantity=1,
            price=50.0,
        )
    )
    provider.order_stub_enabled = False
    await test_session.commit()

    sent_calls = []

    async def fake_send(to_email, subject, body, attachment, filename, use_tls, **kwargs):
        sent_calls.append({"to_email": to_email, "subject": subject})

    async def fake_get_out_account(session, purpose):
        return None

    monkeypatch.setattr(
        "dz_fastapi.services.customer_orders._send_email_attachment_async",
        fake_send,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.customer_orders._get_out_account",
        fake_get_out_account,
    )

    result = await send_supplier_orders(test_session, [order.id])

    assert result == {"sent": 1, "failed": 0}
    assert sent_calls == [{
        "to_email": "robot@example.com,copy@example.com",
        "subject": "UAI8184172/APR",
    }]


@pytest.mark.asyncio
async def test_send_supplier_orders_uses_config_from_customer_items_when_order_unbound(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
    created_customers,
):
    provider = created_providers[0]
    provider.email_contact = "manager@example.com"
    provider.order_stub_enabled = False
    config = ProviderPriceListConfig(
        provider_id=provider.id,
        start_row=1,
        oem_col=1,
        qty_col=3,
        price_col=4,
        name_price="ZZ",
        order_emails=["robot@example.com"],
    )
    test_session.add(config)
    customer_order = CustomerOrder(
        customer_id=created_customers[0].id,
        order_number="UNBOUND-1",
        status="SENT",
        received_at=now_moscow(),
    )
    test_session.add(customer_order)
    await test_session.flush()
    customer_item = CustomerOrderItem(
        order_id=customer_order.id,
        oem=created_autopart.oem_number,
        brand="TEST",
        name="Item",
        requested_qty=1,
        requested_price=50,
        ship_qty=1,
        status="SUPPLIER",
        provider_config_id=config.id,
    )
    test_session.add(customer_item)
    order = SupplierOrder(
        provider_id=provider.id,
        provider_config_id=None,
        status=SUPPLIER_ORDER_STATUS.NEW,
    )
    test_session.add(order)
    await test_session.flush()
    test_session.add(
        SupplierOrderItem(
            supplier_order_id=order.id,
            customer_order_item_id=customer_item.id,
            autopart_id=created_autopart.id,
            quantity=1,
            price=50.0,
        )
    )
    await test_session.commit()

    sent_calls = []

    async def fake_send(to_email, subject, body, attachment, filename, use_tls, **kwargs):
        sent_calls.append(to_email)

    async def fake_get_out_account(session, purpose):
        return None

    monkeypatch.setattr(
        "dz_fastapi.services.customer_orders._send_email_attachment_async",
        fake_send,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.customer_orders._get_out_account",
        fake_get_out_account,
    )

    result = await send_supplier_orders(test_session, [order.id])

    assert result == {"sent": 1, "failed": 0}
    assert sent_calls == ["robot@example.com"]


@pytest.mark.asyncio
async def test_send_supplier_orders_marks_error_when_transport_returns_false(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
):
    provider = created_providers[0]
    provider.email_contact = "manager@example.com"
    provider.order_stub_enabled = False
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.NEW,
    )
    test_session.add(order)
    await test_session.flush()
    test_session.add(
        SupplierOrderItem(
            supplier_order_id=order.id,
            autopart_id=created_autopart.id,
            quantity=1,
            price=50.0,
        )
    )
    await test_session.commit()

    async def fake_send(*args, **kwargs):
        return False

    async def fake_get_out_account(session, purpose):
        return None

    monkeypatch.setattr(
        "dz_fastapi.services.customer_orders._send_email_attachment_async",
        fake_send,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.customer_orders._get_out_account",
        fake_get_out_account,
    )

    result = await send_supplier_orders(test_session, [order.id])

    await test_session.refresh(order)
    assert result == {"sent": 0, "failed": 1}
    assert order.status == SUPPLIER_ORDER_STATUS.ERROR
    assert order.sent_at is None
    assert "не отправлено" in order.last_send_error


@pytest.mark.asyncio
async def test_process_supplier_response_messages_updates_confirmed_quantities(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
    )
    test_session.add(order)
    await test_session.flush()
    item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=5,
        price=150.0,
    )
    test_session.add(item)
    test_session.add(
        ExternalStatusMapping(
            source_key=EXTERNAL_STATUS_SOURCE_SUPPLIER_EMAIL,
            provider_id=provider.id,
            raw_status="готово",
            normalized_status="готово",
            match_mode=ExternalStatusMatchMode.EXACT,
            supplier_response_action=SupplierResponseAction.FULL_CONFIRM.value,
            priority=10,
            is_active=True,
        )
    )
    await test_session.commit()

    response_frame = pd.DataFrame(
        [
            {
                "OEM": created_autopart.oem_number,
                "Brand": created_autopart.brand.name,
                "Qty": 2,
                "Price": 77.5,
                "Comment": "Частично подтверждено",
            }
        ]
    )
    buffer = BytesIO()
    response_frame.to_excel(buffer, index=False)
    payload = buffer.getvalue()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject=f"Заказ поставщику #{order.id} готово",
                    text="готово",
                    html=None,
                    attachments=[
                        SimpleNamespace(
                            filename=f"supplier_order_{order.id}.xlsx",
                            payload=payload,
                        )
                    ],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-1",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    await test_session.refresh(order)
    await test_session.refresh(item)

    assert result["processed_messages"] == 1
    assert result["parsed_response_files"] == 1
    assert order.response_status_raw == "готово"
    assert item.confirmed_quantity == 2
    assert float(item.response_price) == 77.5
    assert item.response_comment == "Частично подтверждено"


@pytest.mark.asyncio
async def test_process_supplier_response_creates_draft_receipt(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
    )
    test_session.add(order)
    await test_session.flush()
    item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=5,
        price=150.0,
    )
    test_session.add(item)
    await test_session.commit()

    response_frame = pd.DataFrame(
        [
            {
                "OEM": created_autopart.oem_number,
                "Brand": created_autopart.brand.name,
                "Qty": 2,
                "Price": 90.0,
            }
        ]
    )
    buffer = BytesIO()
    response_frame.to_excel(buffer, index=False)
    payload = buffer.getvalue()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject=f"Заказ поставщику #{order.id}",
                    text="",
                    html=None,
                    attachments=[
                        SimpleNamespace(
                            filename=f"supplier_order_{order.id}.xlsx",
                            payload=payload,
                        )
                    ],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-draft-receipt",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    await test_session.refresh(item)

    receipt = (
        await test_session.execute(
            select(SupplierReceipt).where(SupplierReceipt.provider_id == provider.id)
        )
    ).scalar_one()
    receipt_item = (
        await test_session.execute(
            select(SupplierReceiptItem).where(SupplierReceiptItem.receipt_id == receipt.id)
        )
    ).scalar_one()

    assert result["processed_messages"] == 1
    assert result["created_receipts"] == 1
    assert result["draft_receipts"] == 1
    assert result["receipt_items_added"] == 1
    assert receipt.posted_at is None
    assert receipt_item.received_quantity == 2
    assert int(item.received_quantity or 0) == 0


@pytest.mark.asyncio
async def test_process_supplier_response_without_order_id_matches_positions(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
    )
    test_session.add(order)
    await test_session.flush()
    item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=4,
        price=120.0,
    )
    test_session.add(item)
    await test_session.commit()

    response_frame = pd.DataFrame(
        [
            {
                "OEM": created_autopart.oem_number,
                "Brand": created_autopart.brand.name,
                "Qty": 3,
                "Price": 80.0,
            }
        ]
    )
    buffer = BytesIO()
    response_frame.to_excel(buffer, index=False)
    payload = buffer.getvalue()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject="Ответ по заявке без номера",
                    text="",
                    html=None,
                    attachments=[
                        SimpleNamespace(
                            filename="supplier_answer.xlsx",
                            payload=payload,
                        )
                    ],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-no-order-id",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    await test_session.refresh(item)
    message_row = (
        await test_session.execute(
            select(SupplierOrderMessage).where(
                SupplierOrderMessage.source_message_id == "supplier-msg-no-order-id"
            )
        )
    ).scalar_one()

    assert result["processed_messages"] == 1
    assert result["recognized_positions"] == 1
    assert result["created_receipts"] == 1
    assert result["draft_receipts"] == 1
    assert item.confirmed_quantity == 3
    assert float(item.response_price) == 80.0
    assert message_row.supplier_order_id == order.id


@pytest.mark.asyncio
async def test_process_supplier_response_appends_existing_draft_receipt(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    existing_draft = SupplierReceipt(
        provider_id=provider.id,
        document_date=pd.Timestamp.now().date(),
        posted_at=None,
    )
    test_session.add(existing_draft)
    await test_session.flush()
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
    )
    test_session.add(order)
    await test_session.flush()
    item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=4,
        price=120.0,
    )
    test_session.add(item)
    await test_session.commit()

    response_frame = pd.DataFrame(
        [
            {
                "OEM": created_autopart.oem_number,
                "Qty": 3,
            }
        ]
    )
    buffer = BytesIO()
    response_frame.to_excel(buffer, index=False)
    payload = buffer.getvalue()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject=f"Заказ поставщику #{order.id}",
                    text="",
                    html=None,
                    attachments=[
                        SimpleNamespace(
                            filename=f"supplier_order_{order.id}.xlsx",
                            payload=payload,
                        )
                    ],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-append-receipt",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    receipts = (
        (
            await test_session.execute(
                select(SupplierReceipt).where(SupplierReceipt.provider_id == provider.id)
            )
        )
        .scalars()
        .all()
    )
    assert len(receipts) == 1
    assert receipts[0].id == existing_draft.id

    receipt_items = (
        (
            await test_session.execute(
                select(SupplierReceiptItem).where(
                    SupplierReceiptItem.receipt_id == existing_draft.id
                )
            )
        )
        .scalars()
        .all()
    )

    assert result["processed_messages"] == 1
    assert result["created_receipts"] == 0
    assert result["updated_receipts"] == 1
    assert result["receipt_items_added"] == 1
    assert len(receipt_items) == 1
    assert receipt_items[0].received_quantity == 3


@pytest.mark.asyncio
async def test_document_payload_file_posts_receipt_with_doc_fields(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
    )
    test_session.add(order)
    await test_session.flush()
    item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=3,
        price=150.0,
    )
    test_session.add(item)
    test_session.add(
        SupplierResponseConfig(
            provider_id=provider.id,
            name="Doc parser",
            sender_emails=["supplier@example.com"],
            response_type="file",
            file_payload_type="document",
            file_format="excel",
            start_row=1,
            oem_col=1,
            brand_col=2,
            qty_col=3,
            total_price_with_vat_col=4,
            document_number_col=5,
            document_date_col=6,
            gtd_col=7,
            country_code_col=8,
            country_name_col=9,
            process_shipping_docs=True,
            is_active=True,
        )
    )
    await test_session.commit()

    response_frame = pd.DataFrame(
        [
            [
                created_autopart.oem_number,
                created_autopart.brand.name,
                2,
                240.0,
                "UPD-7788",
                "09.04.2026",
                "1234567890",
                "156",
                "Китай",
            ]
        ]
    )
    buffer = BytesIO()
    response_frame.to_excel(buffer, index=False, header=False)
    payload = buffer.getvalue()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject=f"Заказ поставщику #{order.id}: документ поставки",
                    text="",
                    html=None,
                    attachments=[
                        SimpleNamespace(
                            filename="doc_rows.xlsx",
                            payload=payload,
                        )
                    ],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-doc-file",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    await test_session.refresh(item)
    receipt = (
        await test_session.execute(
            select(SupplierReceipt).where(SupplierReceipt.provider_id == provider.id)
        )
    ).scalar_one()
    receipt_item = (
        await test_session.execute(
            select(SupplierReceiptItem).where(SupplierReceiptItem.receipt_id == receipt.id)
        )
    ).scalar_one()

    assert result["processed_messages"] == 1
    assert result["posted_receipts"] == 1
    assert receipt.posted_at is not None
    assert receipt.document_number == "UPD-7788"
    assert str(receipt.document_date) == "2026-04-09"
    expected_price = response_service._resolve_price_without_vat(
        total_price_with_vat=240.0,
        quantity=2,
    )
    assert expected_price is not None
    assert float(receipt_item.price) == pytest.approx(expected_price, abs=0.01)
    assert float(receipt_item.total_price_with_vat) == 240.0
    assert receipt_item.gtd_code == "1234567890"
    assert receipt_item.country_code == "156"
    assert receipt_item.country_name == "Китай"
    assert int(item.received_quantity or 0) == 2


@pytest.mark.asyncio
async def test_document_payload_moves_rows_from_draft_and_keeps_rest(
    monkeypatch,
    test_session,
    created_providers,
    created_customers,
    created_autopart,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    customer_order = CustomerOrder(
        customer_id=created_customers[0].id,
        order_number="DOC-MULTI-1",
        status="SENT",
        received_at=now_moscow(),
    )
    test_session.add(customer_order)
    await test_session.flush()
    customer_items = [
        CustomerOrderItem(
            order_id=customer_order.id,
            oem=oem,
            brand=created_autopart.brand.name,
            name="Document item",
            requested_qty=qty,
            requested_price=120,
            ship_qty=qty,
            status="SUPPLIER",
        )
        for oem, qty in [(created_autopart.oem_number, 5), ("OTHER-002", 4)]
    ]
    test_session.add_all(customer_items)
    await test_session.flush()
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
    )
    test_session.add(order)
    await test_session.flush()
    matched_item = SupplierOrderItem(
        supplier_order_id=order.id,
        customer_order_item_id=customer_items[0].id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=5,
        price=120.0,
    )
    second_item = SupplierOrderItem(
        supplier_order_id=order.id,
        customer_order_item_id=customer_items[1].id,
        autopart_id=created_autopart.id,
        oem_number="OTHER-002",
        brand_name=created_autopart.brand.name,
        autopart_name="Second row",
        quantity=4,
        price=90.0,
    )
    test_session.add_all([matched_item, second_item])
    await test_session.flush()

    draft = SupplierReceipt(
        provider_id=provider.id,
        supplier_order_id=order.id,
        document_date=now_moscow().date(),
        posted_at=None,
    )
    test_session.add(draft)
    await test_session.flush()
    test_session.add_all(
        [
            SupplierReceiptItem(
                receipt_id=draft.id,
                supplier_order_id=order.id,
                supplier_order_item_id=matched_item.id,
                customer_order_item_id=matched_item.customer_order_item_id,
                autopart_id=matched_item.autopart_id,
                oem_number=matched_item.oem_number,
                brand_name=matched_item.brand_name,
                autopart_name=matched_item.autopart_name,
                ordered_quantity=matched_item.quantity,
                confirmed_quantity=matched_item.confirmed_quantity,
                received_quantity=5,
                price=matched_item.price,
            ),
            SupplierReceiptItem(
                receipt_id=draft.id,
                supplier_order_id=order.id,
                supplier_order_item_id=second_item.id,
                customer_order_item_id=second_item.customer_order_item_id,
                autopart_id=second_item.autopart_id,
                oem_number=second_item.oem_number,
                brand_name=second_item.brand_name,
                autopart_name=second_item.autopart_name,
                ordered_quantity=second_item.quantity,
                confirmed_quantity=second_item.confirmed_quantity,
                received_quantity=4,
                price=second_item.price,
            ),
        ]
    )
    test_session.add(
        SupplierResponseConfig(
            provider_id=provider.id,
            name="Doc parser transfer",
            sender_emails=["supplier@example.com"],
            response_type="file",
            file_payload_type="document",
            file_format="excel",
            start_row=1,
            oem_col=1,
            brand_col=2,
            qty_col=3,
            process_shipping_docs=True,
            is_active=True,
        )
    )
    await test_session.commit()

    response_frame = pd.DataFrame([[created_autopart.oem_number, created_autopart.brand.name, 2]])
    buffer = BytesIO()
    response_frame.to_excel(buffer, index=False, header=False)
    payload = buffer.getvalue()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject=f"Заказ поставщику #{order.id}: УПД",
                    text="",
                    html=None,
                    attachments=[
                        SimpleNamespace(
                            filename="doc_partial.xlsx",
                            payload=payload,
                        )
                    ],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-doc-transfer-partial",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    await test_session.refresh(matched_item)
    await test_session.refresh(second_item)
    receipts = (
        (
            await test_session.execute(
                select(SupplierReceipt)
                .where(SupplierReceipt.provider_id == provider.id)
                .order_by(SupplierReceipt.id.asc())
            )
        )
        .scalars()
        .all()
    )
    posted_receipt = next(
        (receipt for receipt in receipts if receipt.posted_at is not None),
        None,
    )
    draft_receipt = next(
        (receipt for receipt in receipts if receipt.posted_at is None),
        None,
    )

    assert result["processed_messages"] == 1
    assert result["posted_receipts"] == 1
    assert result["updated_receipts"] >= 1
    assert posted_receipt is not None
    assert draft_receipt is not None
    assert int(matched_item.received_quantity or 0) == 2
    assert int(second_item.received_quantity or 0) == 0
    assert matched_item.document_missing_since is not None
    assert second_item.document_missing_since is not None
    assert matched_item.confirmed_quantity is None
    assert second_item.confirmed_quantity is None

    posted_items = (
        (
            await test_session.execute(
                select(SupplierReceiptItem).where(
                    SupplierReceiptItem.receipt_id == posted_receipt.id
                )
            )
        )
        .scalars()
        .all()
    )
    assert len(posted_items) == 1
    assert posted_items[0].supplier_order_item_id == matched_item.id
    assert posted_items[0].received_quantity == 2

    draft_items = (
        (
            await test_session.execute(
                select(SupplierReceiptItem)
                .where(SupplierReceiptItem.receipt_id == draft_receipt.id)
                .order_by(SupplierReceiptItem.supplier_order_item_id.asc())
            )
        )
        .scalars()
        .all()
    )
    assert len(draft_items) == 2
    assert draft_items[0].supplier_order_item_id == matched_item.id
    assert draft_items[0].received_quantity == 3
    assert draft_items[1].supplier_order_item_id == second_item.id
    assert draft_items[1].received_quantity == 4


@pytest.mark.asyncio
async def test_document_payload_deletes_fully_consumed_draft(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
    )
    test_session.add(order)
    await test_session.flush()
    item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=3,
        price=120.0,
    )
    test_session.add(item)
    await test_session.flush()

    draft = SupplierReceipt(
        provider_id=provider.id,
        supplier_order_id=order.id,
        document_date=now_moscow().date(),
        posted_at=None,
    )
    test_session.add(draft)
    await test_session.flush()
    test_session.add(
        SupplierReceiptItem(
            receipt_id=draft.id,
            supplier_order_id=order.id,
            supplier_order_item_id=item.id,
            customer_order_item_id=item.customer_order_item_id,
            autopart_id=item.autopart_id,
            oem_number=item.oem_number,
            brand_name=item.brand_name,
            autopart_name=item.autopart_name,
            ordered_quantity=item.quantity,
            confirmed_quantity=item.confirmed_quantity,
            received_quantity=3,
            price=item.price,
        )
    )
    test_session.add(
        SupplierResponseConfig(
            provider_id=provider.id,
            name="Doc parser full transfer",
            sender_emails=["supplier@example.com"],
            response_type="file",
            file_payload_type="document",
            file_format="excel",
            start_row=1,
            oem_col=1,
            brand_col=2,
            qty_col=3,
            process_shipping_docs=True,
            is_active=True,
        )
    )
    await test_session.commit()

    response_frame = pd.DataFrame([[created_autopart.oem_number, created_autopart.brand.name, 3]])
    buffer = BytesIO()
    response_frame.to_excel(buffer, index=False, header=False)
    payload = buffer.getvalue()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject=f"Заказ поставщику #{order.id}: УПД",
                    text="",
                    html=None,
                    attachments=[
                        SimpleNamespace(
                            filename="doc_full.xlsx",
                            payload=payload,
                        )
                    ],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-doc-transfer-full",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    await test_session.refresh(item)
    receipts = (
        (
            await test_session.execute(
                select(SupplierReceipt)
                .where(SupplierReceipt.provider_id == provider.id)
                .order_by(SupplierReceipt.id.asc())
            )
        )
        .scalars()
        .all()
    )

    assert result["processed_messages"] == 1
    assert result["posted_receipts"] == 1
    assert result["updated_receipts"] >= 1
    assert len(receipts) == 1
    assert receipts[0].posted_at is not None
    assert int(item.received_quantity or 0) == 3


@pytest.mark.asyncio
async def test_document_payload_adds_extra_rows_when_moving_from_draft(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
    )
    test_session.add(order)
    await test_session.flush()
    item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=2,
        price=120.0,
    )
    test_session.add(item)
    await test_session.flush()

    draft = SupplierReceipt(
        provider_id=provider.id,
        supplier_order_id=order.id,
        document_date=now_moscow().date(),
        posted_at=None,
    )
    test_session.add(draft)
    await test_session.flush()
    test_session.add(
        SupplierReceiptItem(
            receipt_id=draft.id,
            supplier_order_id=order.id,
            supplier_order_item_id=item.id,
            customer_order_item_id=item.customer_order_item_id,
            autopart_id=item.autopart_id,
            oem_number=item.oem_number,
            brand_name=item.brand_name,
            autopart_name=item.autopart_name,
            ordered_quantity=item.quantity,
            confirmed_quantity=item.confirmed_quantity,
            received_quantity=2,
            price=item.price,
        )
    )
    test_session.add(
        SupplierResponseConfig(
            provider_id=provider.id,
            name="Doc parser with extras transfer",
            sender_emails=["supplier@example.com"],
            response_type="file",
            file_payload_type="document",
            file_format="excel",
            start_row=1,
            oem_col=1,
            brand_col=2,
            qty_col=3,
            process_shipping_docs=True,
            is_active=True,
        )
    )
    await test_session.commit()

    response_frame = pd.DataFrame(
        [
            [created_autopart.oem_number, created_autopart.brand.name, 2],
            ["EXTRA-009", "EXTRA-BRAND", 6],
        ]
    )
    buffer = BytesIO()
    response_frame.to_excel(buffer, index=False, header=False)
    payload = buffer.getvalue()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject=f"Заказ поставщику #{order.id}: УПД",
                    text="",
                    html=None,
                    attachments=[
                        SimpleNamespace(
                            filename="doc_with_extra_transfer.xlsx",
                            payload=payload,
                        )
                    ],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-doc-transfer-extra",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    receipts = (
        (
            await test_session.execute(
                select(SupplierReceipt)
                .where(SupplierReceipt.provider_id == provider.id)
                .order_by(SupplierReceipt.id.asc())
            )
        )
        .scalars()
        .all()
    )
    receipt_items = (
        (
            await test_session.execute(
                select(SupplierReceiptItem).where(
                    SupplierReceiptItem.receipt_id == next(
                        row.id for row in receipts if row.source_message_id is not None
                    )
                )
            )
        )
        .scalars()
        .all()
    )
    linked_items = [row for row in receipt_items if row.supplier_order_item_id == item.id]
    extra_items = [row for row in receipt_items if row.supplier_order_item_id is None]

    assert result["processed_messages"] == 1
    assert result["posted_receipts"] == 0
    assert result["draft_receipts"] == 1
    assert len(receipts) == 2
    assert all(row.posted_at is None for row in receipts)
    assert len(linked_items) == 1
    assert linked_items[0].received_quantity == 2
    assert len(extra_items) == 1
    assert extra_items[0].oem_number == "EXTRA009"
    assert extra_items[0].received_quantity == 6


@pytest.mark.asyncio
async def test_document_payload_links_order_item_missing_in_draft(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
    )
    test_session.add(order)
    await test_session.flush()
    draft_item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=4,
        price=120.0,
    )
    missing_in_draft_item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number="ORDER-ONLY-009",
        brand_name=created_autopart.brand.name,
        autopart_name="Order only item",
        quantity=3,
        price=140.0,
    )
    test_session.add_all([draft_item, missing_in_draft_item])
    await test_session.flush()

    draft = SupplierReceipt(
        provider_id=provider.id,
        supplier_order_id=order.id,
        document_date=now_moscow().date(),
        posted_at=None,
    )
    test_session.add(draft)
    await test_session.flush()
    test_session.add(
        SupplierReceiptItem(
            receipt_id=draft.id,
            supplier_order_id=order.id,
            supplier_order_item_id=draft_item.id,
            customer_order_item_id=draft_item.customer_order_item_id,
            autopart_id=draft_item.autopart_id,
            oem_number=draft_item.oem_number,
            brand_name=draft_item.brand_name,
            autopart_name=draft_item.autopart_name,
            ordered_quantity=draft_item.quantity,
            confirmed_quantity=draft_item.confirmed_quantity,
            received_quantity=4,
            price=draft_item.price,
        )
    )
    test_session.add(
        SupplierResponseConfig(
            provider_id=provider.id,
            name="Doc parser order-link",
            sender_emails=["supplier@example.com"],
            response_type="file",
            file_payload_type="document",
            file_format="excel",
            start_row=1,
            oem_col=1,
            brand_col=2,
            qty_col=3,
            process_shipping_docs=True,
            is_active=True,
        )
    )
    await test_session.commit()

    response_frame = pd.DataFrame([["ORDER-ONLY-009", created_autopart.brand.name, 2]])
    buffer = BytesIO()
    response_frame.to_excel(buffer, index=False, header=False)
    payload = buffer.getvalue()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject=f"Заказ поставщику #{order.id}: УПД",
                    text="",
                    html=None,
                    attachments=[
                        SimpleNamespace(
                            filename="doc_order_only_item.xlsx",
                            payload=payload,
                        )
                    ],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-doc-order-only-item",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    await test_session.refresh(draft_item)
    await test_session.refresh(missing_in_draft_item)
    receipts = (
        (
            await test_session.execute(
                select(SupplierReceipt)
                .where(SupplierReceipt.provider_id == provider.id)
                .order_by(SupplierReceipt.id.asc())
            )
        )
        .scalars()
        .all()
    )
    posted_receipt = next(
        (receipt for receipt in receipts if receipt.posted_at is not None),
        None,
    )
    remaining_draft = next(
        (receipt for receipt in receipts if receipt.posted_at is None),
        None,
    )

    assert result["processed_messages"] == 1
    assert result["posted_receipts"] == 1
    assert posted_receipt is not None
    assert remaining_draft is not None
    assert int(draft_item.received_quantity or 0) == 0
    assert int(missing_in_draft_item.received_quantity or 0) == 2

    posted_items = (
        (
            await test_session.execute(
                select(SupplierReceiptItem).where(
                    SupplierReceiptItem.receipt_id == posted_receipt.id
                )
            )
        )
        .scalars()
        .all()
    )
    assert len(posted_items) == 1
    assert posted_items[0].supplier_order_item_id == missing_in_draft_item.id
    assert posted_items[0].customer_order_item_id == (missing_in_draft_item.customer_order_item_id)
    assert posted_items[0].received_quantity == 2

    draft_items = (
        (
            await test_session.execute(
                select(SupplierReceiptItem).where(
                    SupplierReceiptItem.receipt_id == remaining_draft.id
                )
            )
        )
        .scalars()
        .all()
    )
    assert len(draft_items) == 1
    assert draft_items[0].supplier_order_item_id == draft_item.id
    assert draft_items[0].received_quantity == 4


@pytest.mark.asyncio
async def test_shipping_doc_without_parsed_rows_requires_review(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    provider.supplier_response_allow_text_status = False
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
    )
    test_session.add(order)
    await test_session.flush()
    item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=2,
        price=110.0,
    )
    test_session.add(item)
    await test_session.commit()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject=f"Заказ поставщику #{order.id} документы",
                    text="Во вложении УПД",
                    html=None,
                    attachments=[
                        SimpleNamespace(
                            filename="upd_20260409.pdf",
                            payload=b"%PDF-upd%",
                        )
                    ],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-upd-auto-post",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    await test_session.refresh(item)
    receipts = (
        await test_session.execute(
            select(SupplierReceipt).where(SupplierReceipt.provider_id == provider.id)
        )
    ).scalars().all()
    message = (
        await test_session.execute(
            select(SupplierOrderMessage).where(
                SupplierOrderMessage.source_message_id == "supplier-msg-upd-auto-post"
            )
        )
    ).scalar_one()

    assert result["processed_messages"] == 1
    assert result["created_receipts"] == 0
    assert result["posted_receipts"] == 0
    assert receipts == []
    assert message.message_type == "IMPORT_ERROR"
    assert int(item.received_quantity or 0) == 0


@pytest.mark.asyncio
async def test_process_supplier_response_messages_records_unmapped_status(
    monkeypatch,
    test_session,
    created_providers,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
    )
    test_session.add(order)
    await test_session.commit()

    raw_status = f"zz_unmapped_status_{order.id}_ci"

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject=f"Заказ поставщику #{order.id} {raw_status}",
                    text=raw_status,
                    html=None,
                    attachments=[],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-2",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses._detect_supplier_status",
        lambda _subject, _body_preview: raw_status,
    )
    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_parse_supplier_text_response"),
        lambda *_args, **_kwargs: SimpleNamespace(rows=[], unresolved=[]),
    )
    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_detect_global_text_decision"),
        lambda *_args, **_kwargs: (None, None),
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)

    message_row = (
        await test_session.execute(
            select(SupplierOrderMessage).where(
                SupplierOrderMessage.source_message_id == "supplier-msg-2"
            )
        )
    ).scalar_one()
    rows = (
        (
            await test_session.execute(
                select(ExternalStatusUnmapped).where(
                    ExternalStatusUnmapped.source_key == EXTERNAL_STATUS_SOURCE_SUPPLIER_EMAIL,
                    ExternalStatusUnmapped.provider_id == provider.id,
                )
            )
        )
        .scalars()
        .all()
    )
    row = next(
        (
            candidate
            for candidate in rows
            if (candidate.sample_payload or {}).get("supplier_message_id") == message_row.id
        ),
        None,
    )

    assert result["processed_messages"] == 1
    assert result["unmapped_statuses"] == 1
    assert row is not None
    assert row.sample_payload["supplier_order_id"] == order.id


@pytest.mark.asyncio
async def test_responses_mode_skips_messages_for_document_configs(
    monkeypatch,
    test_session,
    created_providers,
):
    provider = created_providers[0]
    test_session.add(
        SupplierResponseConfig(
            provider_id=provider.id,
            name="Doc config",
            is_active=True,
            sender_emails=["docs@example.com"],
            response_type="file",
            file_payload_type="document",
            subject_pattern=r"(?i)упд",
            filename_pattern=r"(?i)^nk\d+\.xls$",
        )
    )
    await test_session.commit()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="docs@example.com",
                    subject="УПД № 1",
                    text="",
                    html=None,
                    attachments=[
                        SimpleNamespace(
                            filename="nk2026042200068.xls",
                            payload=b"fake",
                        )
                    ],
                    received_at=None,
                    date=None,
                    external_id="doc-msg-1",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )

    result = await process_supplier_response_messages(
        test_session,
        file_payload_mode="responses",
    )
    rows = (await test_session.execute(select(SupplierOrderMessage))).scalars().all()

    assert result["fetched_messages"] == 1
    assert result["processed_messages"] == 0
    assert result["skipped_messages"] == 1
    assert rows == []


@pytest.mark.asyncio
async def test_documents_mode_skips_messages_for_response_configs(
    monkeypatch,
    test_session,
    created_providers,
):
    provider = created_providers[0]
    test_session.add(
        SupplierResponseConfig(
            provider_id=provider.id,
            name="Response config",
            is_active=True,
            sender_emails=["reply@example.com"],
            response_type="file",
            file_payload_type="response",
            subject_pattern=r"(?i)ответ",
        )
    )
    await test_session.commit()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="reply@example.com",
                    subject="Ответ",
                    text="",
                    html=None,
                    attachments=[
                        SimpleNamespace(
                            filename="supplier_order_1.xlsx",
                            payload=b"fake",
                        )
                    ],
                    received_at=None,
                    date=None,
                    external_id="resp-msg-1",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )

    result = await process_supplier_response_messages(
        test_session,
        file_payload_mode="documents",
    )
    rows = (await test_session.execute(select(SupplierOrderMessage))).scalars().all()

    assert result["fetched_messages"] == 1
    assert result["processed_messages"] == 0
    assert result["skipped_messages"] == 1
    assert rows == []


@pytest.mark.asyncio
async def test_supplier_response_skip_text_status_when_disabled(
    monkeypatch,
    test_session,
    created_providers,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    provider.supplier_response_allow_text_status = False
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
    )
    test_session.add(order)
    await test_session.commit()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject=f"Заказ поставщику #{order.id} manual review",
                    text="manual review",
                    html=None,
                    attachments=[],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-text-off",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    await test_session.refresh(order)

    unmapped_rows = (
        (
            await test_session.execute(
                select(ExternalStatusUnmapped).where(
                    ExternalStatusUnmapped.source_key == EXTERNAL_STATUS_SOURCE_SUPPLIER_EMAIL,
                    ExternalStatusUnmapped.provider_id == provider.id,
                )
            )
        )
        .scalars()
        .all()
    )
    message_row = (
        await test_session.execute(
            select(SupplierOrderMessage).where(
                SupplierOrderMessage.source_message_id == "supplier-msg-text-off"
            )
        )
    ).scalar_one()

    assert result["processed_messages"] == 1
    assert result["unmapped_statuses"] == 0
    assert order.response_status_raw is None
    assert message_row.raw_status is None
    assert message_row.message_type == "UNKNOWN"
    assert len(unmapped_rows) == 0


@pytest.mark.asyncio
async def test_skip_response_files_when_disabled(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    provider.supplier_response_allow_response_files = False
    provider.supplier_response_allow_text_status = False
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
    )
    test_session.add(order)
    await test_session.flush()
    item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=5,
        price=150.0,
    )
    test_session.add(item)
    await test_session.commit()

    response_frame = pd.DataFrame(
        [
            {
                "OEM": created_autopart.oem_number,
                "Brand": created_autopart.brand.name,
                "Qty": 2,
                "Price": 77.5,
            }
        ]
    )
    buffer = BytesIO()
    response_frame.to_excel(buffer, index=False)
    payload = buffer.getvalue()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject=f"Заказ поставщику #{order.id}",
                    text="",
                    html=None,
                    attachments=[
                        SimpleNamespace(
                            filename=f"supplier_order_{order.id}.xlsx",
                            payload=payload,
                        )
                    ],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-files-off",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    await test_session.refresh(item)

    assert result["processed_messages"] == 1
    assert result["parsed_response_files"] == 0
    assert item.confirmed_quantity is None
    assert item.response_price is None


@pytest.mark.asyncio
async def test_skip_shipping_docs_when_disabled(
    monkeypatch,
    test_session,
    created_providers,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    provider.supplier_response_allow_shipping_docs = False
    provider.supplier_response_allow_text_status = False
    await test_session.commit()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject="Документы по поставке",
                    text="Во вложении УПД",
                    html=None,
                    attachments=[
                        SimpleNamespace(
                            filename="upd_001.pdf",
                            payload=b"%PDF-test%",
                        )
                    ],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-upd-off",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    message_row = (
        await test_session.execute(
            select(SupplierOrderMessage).where(
                SupplierOrderMessage.source_message_id == "supplier-msg-upd-off"
            )
        )
    ).scalar_one()
    attachment_row = (
        await test_session.execute(
            select(SupplierOrderAttachment).where(
                SupplierOrderAttachment.message_id == message_row.id
            )
        )
    ).scalar_one()

    assert result["processed_messages"] == 1
    assert message_row.message_type == "UNKNOWN"
    assert attachment_row.parsed_kind is None


@pytest.mark.asyncio
async def test_apply_provider_column_layout_for_response_file(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    provider.supplier_response_start_row = 2
    provider.supplier_response_oem_col = 1
    provider.supplier_response_brand_col = 2
    provider.supplier_response_qty_col = 3
    provider.supplier_response_price_col = 4
    provider.supplier_response_comment_col = 5
    provider.supplier_response_status_col = 6
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
    )
    test_session.add(order)
    await test_session.flush()
    item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=5,
        price=150.0,
    )
    test_session.add(item)
    await test_session.commit()

    response_frame = pd.DataFrame(
        [
            ["meta", "meta", "meta", "meta", "meta", "meta"],
            [
                created_autopart.oem_number,
                created_autopart.brand.name,
                3,
                88.5,
                "Подтверждено файлом",
                "готово",
            ],
        ]
    )
    buffer = BytesIO()
    response_frame.to_excel(buffer, index=False, header=False)
    payload = buffer.getvalue()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject=f"Заказ поставщику #{order.id}",
                    text="",
                    html=None,
                    attachments=[
                        SimpleNamespace(
                            filename=f"supplier_order_{order.id}.xlsx",
                            payload=payload,
                        )
                    ],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-layout",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    await test_session.refresh(item)

    assert result["processed_messages"] == 1
    assert result["parsed_response_files"] == 1
    assert item.confirmed_quantity == 3
    assert float(item.response_price) == 88.5
    assert item.response_comment == "Подтверждено файлом"
    assert item.response_status_raw == "готово"


@pytest.mark.asyncio
async def test_use_response_filename_pattern_for_spreadsheets(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    provider.supplier_response_allow_text_status = False
    provider.supplier_response_filename_pattern = r"^answer_\d+\.xlsx$"
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
    )
    test_session.add(order)
    await test_session.flush()
    item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=5,
        price=150.0,
    )
    test_session.add(item)
    await test_session.commit()

    response_frame = pd.DataFrame(
        [
            {
                "OEM": created_autopart.oem_number,
                "Brand": created_autopart.brand.name,
                "Qty": 4,
            }
        ]
    )
    buffer = BytesIO()
    response_frame.to_excel(buffer, index=False)
    payload = buffer.getvalue()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject=f"Заказ поставщику #{order.id}",
                    text="",
                    html=None,
                    attachments=[
                        SimpleNamespace(
                            filename="supplier_order_response.xlsx",
                            payload=payload,
                        )
                    ],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-pattern",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    await test_session.refresh(item)

    assert result["processed_messages"] == 1
    assert result["parsed_response_files"] == 0
    assert item.confirmed_quantity is None


@pytest.mark.asyncio
async def test_use_response_filename_pattern_for_mime_encoded_filename(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = "otvet@aruda.ru"
    provider.supplier_response_allow_text_status = False
    provider.supplier_response_filename_pattern = r"Ответ"
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
    )
    test_session.add(order)
    await test_session.flush()
    item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=5,
        price=150.0,
    )
    test_session.add(item)
    await test_session.commit()

    response_frame = pd.DataFrame(
        [
            {
                "OEM": created_autopart.oem_number,
                "Brand": created_autopart.brand.name,
                "Qty": 2,
            }
        ]
    )
    buffer = BytesIO()
    response_frame.to_excel(buffer, index=False)
    payload = buffer.getvalue()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="otvet@aruda.ru",
                    subject=f"Ответ по заказу {order.id}",
                    text="",
                    html=None,
                    attachments=[
                        SimpleNamespace(
                            filename="=?UTF-8?B?0J7RgtCy0LXRgi5YTFM=?=",
                            payload=payload,
                        )
                    ],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-mime-pattern",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    await test_session.refresh(item)

    assert result["processed_messages"] == 1
    assert result["parsed_response_files"] == 1
    assert item.confirmed_quantity == 2


@pytest.mark.asyncio
async def test_use_shipping_doc_filename_pattern(
    monkeypatch,
    test_session,
    created_providers,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    provider.supplier_response_allow_text_status = False
    provider.supplier_shipping_doc_filename_pattern = r"^doc_\d+\.pdf$"
    await test_session.commit()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject="Документы по поставке",
                    text="",
                    html=None,
                    attachments=[
                        SimpleNamespace(
                            filename="doc_123.pdf",
                            payload=b"%PDF-custom%",
                        )
                    ],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-doc-pattern",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    message_row = (
        await test_session.execute(
            select(SupplierOrderMessage).where(
                SupplierOrderMessage.source_message_id == "supplier-msg-doc-pattern"
            )
        )
    ).scalar_one()
    attachment_row = (
        await test_session.execute(
            select(SupplierOrderAttachment).where(
                SupplierOrderAttachment.message_id == message_row.id
            )
        )
    ).scalar_one()

    assert result["processed_messages"] == 1
    assert message_row.message_type == "IMPORT_ERROR"
    assert "ни одна товарная строка не разобрана" in message_row.import_error_details
    assert attachment_row.parsed_kind == "SHIPPING_DOC"


@pytest.mark.asyncio
async def test_parse_text_response_using_supplier_response_config(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = None
    provider.email_incoming_price = None
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
    )
    test_session.add(order)
    await test_session.flush()
    item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=5,
        price=150.0,
    )
    test_session.add(item)
    test_session.add(
        SupplierResponseConfig(
            provider_id=provider.id,
            name="Text parser config",
            sender_emails=["supplier@example.com"],
            response_type="text",
            confirm_keywords=["да", "есть"],
            reject_keywords=["нет", "0"],
            value_after_article_type="both",
            is_active=True,
        )
    )
    await test_session.commit()

    text_payload = (
        f"{created_autopart.oem_number} 3 " "UNKNOWN999 0 " f"{created_autopart.oem_number} да"
    )

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject=f"Заказ поставщику #{order.id}",
                    text=text_payload,
                    html=None,
                    attachments=[],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-text-config",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    await test_session.refresh(item)
    message_row = (
        await test_session.execute(
            select(SupplierOrderMessage).where(
                SupplierOrderMessage.source_message_id == "supplier-msg-text-config"
            )
        )
    ).scalar_one()

    assert result["processed_messages"] == 1
    assert result["parsed_text_positions"] == 3
    assert result["recognized_positions"] >= 1
    assert result["unresolved_positions"] >= 1
    assert item.confirmed_quantity == 5
    assert message_row.message_type == "TEXT_RESPONSE"


@pytest.mark.asyncio
async def test_auto_confirm_timeout_creates_unposted_draft_receipt(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
):
    provider = created_providers[0]
    provider.email_contact = None
    provider.email_incoming_price = None
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
        sent_at=now_moscow() - timedelta(minutes=45),
    )
    test_session.add(order)
    await test_session.flush()
    item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=3,
        price=150.0,
    )
    test_session.add(item)
    test_session.add(
        SupplierResponseConfig(
            provider_id=provider.id,
            name="Timeout config",
            sender_emails=["timeout@example.com"],
            response_type="text",
            auto_confirm_after_minutes=40,
            is_active=True,
        )
    )
    await test_session.commit()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        kwargs["fetch_health"]["healthy"] = True
        return []

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )

    result = await process_supplier_response_messages(test_session)
    await test_session.refresh(item)

    receipts = (
        await test_session.execute(
            select(SupplierReceipt).where(SupplierReceipt.provider_id == provider.id)
        )
    ).scalars().all()

    assert result["timeout_auto_confirmed_orders"] == 1
    assert result["created_receipts"] == 1
    assert result["draft_receipts"] == 1
    assert item.confirmed_quantity == 3
    assert len(receipts) == 1
    draft = receipts[0]
    assert draft.posted_at is None
    assert draft.source_message_id is None
    lines = (
        await test_session.execute(
            select(SupplierReceiptItem).where(SupplierReceiptItem.receipt_id == draft.id)
        )
    ).scalars().all()
    assert [(row.supplier_order_item_id, row.received_quantity) for row in lines] == [
        (item.id, 3)
    ]
    assert (item.received_quantity or 0) == 0


@pytest.mark.asyncio
async def test_auto_confirm_timeout_waits_for_import_error_review(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
):
    provider = created_providers[0]
    provider.email_contact = None
    provider.email_incoming_price = None
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
        sent_at=now_moscow() - timedelta(minutes=50),
    )
    test_session.add(order)
    await test_session.flush()
    item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=4,
        price=220.0,
    )
    test_session.add(item)
    test_session.add(
        SupplierResponseConfig(
            provider_id=provider.id,
            name="Timeout config",
            sender_emails=["timeout@example.com"],
            response_type="text",
            auto_confirm_after_minutes=40,
            is_active=True,
        )
    )
    test_session.add(
        SupplierOrderMessage(
            supplier_order_id=order.id,
            provider_id=provider.id,
            message_type="IMPORT_ERROR",
            sender_email="timeout@example.com",
            received_at=now_moscow() - timedelta(minutes=20),
            source_uid="1:INBOX:111",
        )
    )
    await test_session.commit()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        kwargs["fetch_health"]["healthy"] = True
        return []

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )

    result = await process_supplier_response_messages(test_session)
    await test_session.refresh(item)

    assert result["timeout_auto_confirmed_orders"] == 0
    assert item.confirmed_quantity is None


@pytest.mark.asyncio
async def test_auto_confirm_waits_through_supplier_grace_period(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
):
    provider = created_providers[0]
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
        sent_at=now_moscow() - timedelta(minutes=35),
    )
    test_session.add(order)
    await test_session.flush()
    item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=5,
    )
    test_session.add(item)
    test_session.add(
        SupplierResponseConfig(
            provider_id=provider.id,
            name="30 minutes plus 15 minutes grace",
            sender_emails=["supplier@example.com"],
            response_type="text",
            auto_confirm_after_minutes=30,
            auto_confirm_grace_minutes=15,
            is_active=True,
        )
    )
    await test_session.commit()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        kwargs["fetch_health"]["healthy"] = True
        return []

    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses._fetch_supplier_response_messages",
        fake_fetch_messages,
    )

    before_grace = await process_supplier_response_messages(test_session)
    await test_session.refresh(item)
    assert before_grace["timeout_auto_confirmed_orders"] == 0
    assert item.confirmed_quantity is None

    order.sent_at = now_moscow() - timedelta(minutes=46)
    await test_session.commit()
    after_grace = await process_supplier_response_messages(test_session)
    await test_session.refresh(item)
    assert after_grace["timeout_auto_confirmed_orders"] == 1
    assert item.confirmed_quantity == 5


@pytest.mark.asyncio
async def test_auto_confirm_requires_successful_mailbox_check(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
):
    provider = created_providers[0]
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
        sent_at=now_moscow() - timedelta(minutes=50),
    )
    test_session.add(order)
    await test_session.flush()
    item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=2,
    )
    test_session.add(item)
    test_session.add(
        SupplierResponseConfig(
            provider_id=provider.id,
            name="Timeout config",
            sender_emails=["supplier@example.com"],
            response_type="text",
            auto_confirm_after_minutes=30,
            auto_confirm_grace_minutes=15,
            is_active=True,
        )
    )
    await test_session.commit()

    async def failed_fetch(session, *, date_from, date_to=None, **kwargs):
        return []

    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses._fetch_supplier_response_messages",
        failed_fetch,
    )

    result = await process_supplier_response_messages(test_session)
    await test_session.refresh(item)
    assert result["timeout_auto_confirmed_orders"] == 0
    assert item.confirmed_quantity is None


@pytest.mark.asyncio
async def test_document_missing_remainder_refused_only_after_24_hours(
    monkeypatch, test_session, created_customers, created_providers
):
    customer_order = CustomerOrder(
        customer_id=created_customers[0].id,
        order_number="DOCUMENT-GRACE",
        status="SENT",
        received_at=now_moscow(),
    )
    test_session.add(customer_order)
    await test_session.flush()
    customer_item = CustomerOrderItem(
        order_id=customer_order.id,
        oem="DOC-GRACE-1",
        brand="TEST",
        name="Document grace item",
        requested_qty=5,
        requested_price=100,
        ship_qty=5,
        status="SUPPLIER",
    )
    test_session.add(customer_item)
    order = SupplierOrder(
        provider_id=created_providers[0].id,
        status=SUPPLIER_ORDER_STATUS.SENT,
        sent_at=now_moscow(),
    )
    test_session.add(order)
    await test_session.flush()
    item = SupplierOrderItem(
        supplier_order=order,
        customer_order_item_id=customer_item.id,
        oem_number="DOC-GRACE-1",
        quantity=5,
        received_quantity=2,
    )
    message = SupplierOrderMessage(
        provider_id=created_providers[0].id,
        supplier_order_id=order.id,
        message_type="SHIPPING_DOC",
        received_at=now_moscow(),
    )
    test_session.add_all([item, message])
    await test_session.flush()
    await test_session.refresh(order, attribute_names=["items"])
    marked_at = now_moscow()
    assert response_service._mark_document_missing_items(
        order, message_id=message.id, marked_at=marked_at
    ) > 0
    await test_session.commit()

    async def fake_finalize(*args, **kwargs):
        return None

    monkeypatch.setattr(response_service, "try_finalize_customer_order_response", fake_finalize)
    assert await expire_document_missing_items(
        test_session, now=marked_at + timedelta(hours=23)
    ) == 0
    await test_session.refresh(item)
    assert item.confirmed_quantity is None
    assert await expire_document_missing_items(
        test_session, now=marked_at + timedelta(hours=25)
    ) == 1
    await test_session.refresh(item)
    assert item.confirmed_quantity == 2
    assert item.decision_source == "document_timeout"
    assert item.document_missing_since is None


@pytest.mark.asyncio
async def test_document_payload_includes_unmatched_rows_and_keeps_missing_pending(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
    )
    test_session.add(order)
    await test_session.flush()
    matched_item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=5,
        price=120.0,
    )
    missing_item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number="MISS-002",
        brand_name=created_autopart.brand.name,
        autopart_name="Missing row item",
        quantity=4,
        price=90.0,
    )
    test_session.add_all([matched_item, missing_item])
    test_session.add(
        SupplierResponseConfig(
            provider_id=provider.id,
            name="Doc parser with extras",
            sender_emails=["supplier@example.com"],
            response_type="file",
            file_payload_type="document",
            file_format="excel",
            start_row=1,
            oem_col=1,
            brand_col=2,
            qty_col=3,
            price_col=4,
            process_shipping_docs=True,
            is_active=True,
        )
    )
    await test_session.commit()

    response_frame = pd.DataFrame(
        [
            [
                created_autopart.oem_number,
                created_autopart.brand.name,
                2,
                101.0,
            ],
            ["EXTRA-999", "EXTRA-BRAND", 7, 333.0],
        ]
    )
    buffer = BytesIO()
    response_frame.to_excel(buffer, index=False, header=False)
    payload = buffer.getvalue()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject=f"Заказ поставщику #{order.id}: документ поставки",
                    text="",
                    html=None,
                    attachments=[
                        SimpleNamespace(
                            filename="doc_with_extra.xlsx",
                            payload=payload,
                        )
                    ],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-doc-extra",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    await test_session.refresh(matched_item)
    await test_session.refresh(missing_item)
    receipt = (
        await test_session.execute(
            select(SupplierReceipt).where(SupplierReceipt.provider_id == provider.id)
        )
    ).scalar_one()
    receipt_items = (
        (
            await test_session.execute(
                select(SupplierReceiptItem).where(SupplierReceiptItem.receipt_id == receipt.id)
            )
        )
        .scalars()
        .all()
    )
    linked_rows = [row for row in receipt_items if row.supplier_order_item_id == matched_item.id]
    unlinked_rows = [row for row in receipt_items if row.supplier_order_item_id is None]

    assert result["processed_messages"] == 1
    assert result["posted_receipts"] == 0
    assert result["draft_receipts"] == 1
    assert len(linked_rows) == 1
    assert linked_rows[0].received_quantity == 2
    assert len(unlinked_rows) == 1
    assert unlinked_rows[0].oem_number == "EXTRA999"
    assert unlinked_rows[0].received_quantity == 7
    assert missing_item.confirmed_quantity is None
    assert missing_item.response_status_raw is None
    assert receipt.posted_at is None
    assert matched_item.received_quantity is None


@pytest.mark.asyncio
async def test_unparsed_shipping_document_does_not_post_order_quantities(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
    tmp_path,
):
    provider = created_providers[0]
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
        sent_at=now_moscow() - timedelta(minutes=10),
    )
    test_session.add(order)
    await test_session.flush()
    item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=3,
    )
    test_session.add(item)
    test_session.add(
        SupplierResponseConfig(
            provider_id=provider.id,
            name="Document config",
            sender_emails=["supplier@example.com"],
            response_type="file",
            file_payload_type="document",
            shipping_doc_filename_pattern=r"empty_doc\.xlsx",
            process_shipping_docs=True,
            is_active=True,
        )
    )
    await test_session.commit()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject=f"Заказ поставщику #{order.id}: накладная",
                    text="",
                    html=None,
                    attachments=[
                        SimpleNamespace(filename="empty_doc.xlsx", payload=b"invalid workbook")
                    ],
                    received_at=now_moscow(),
                    date=None,
                    external_id="empty-document-message",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses._fetch_supplier_response_messages",
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    await test_session.refresh(item)
    receipts = (
        await test_session.execute(
            select(SupplierReceipt).where(SupplierReceipt.provider_id == provider.id)
        )
    ).scalars().all()
    message = (
        await test_session.execute(
            select(SupplierOrderMessage).where(
                SupplierOrderMessage.source_message_id == "empty-document-message"
            )
        )
    ).scalar_one()

    assert result["posted_receipts"] == 0
    assert receipts == []
    assert item.received_quantity is None
    assert message.message_type == "IMPORT_ERROR"


@pytest.mark.asyncio
async def test_text_response_global_keyword_confirm_creates_draft_receipt(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = None
    provider.email_incoming_price = None
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
    )
    test_session.add(order)
    await test_session.flush()
    item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=3,
        price=115.0,
    )
    test_session.add(item)
    test_session.add(
        SupplierResponseConfig(
            provider_id=provider.id,
            name="Text status config",
            sender_emails=["supplier@example.com"],
            response_type="text",
            confirm_keywords=["подтверждаем", "в работе"],
            reject_keywords=["нет", "отказ"],
            is_active=True,
        )
    )
    await test_session.commit()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject=f"Ответ по заказу #{order.id}",
                    text="Подтверждаем заказ, готовим к отгрузке.",
                    html=None,
                    attachments=[],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-text-global",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    await test_session.refresh(item)
    message_row = (
        await test_session.execute(
            select(SupplierOrderMessage).where(
                SupplierOrderMessage.source_message_id == "supplier-msg-text-global"
            )
        )
    ).scalar_one()
    receipt = (
        await test_session.execute(
            select(SupplierReceipt).where(SupplierReceipt.provider_id == provider.id)
        )
    ).scalar_one()
    receipt_item = (
        await test_session.execute(
            select(SupplierReceiptItem).where(SupplierReceiptItem.receipt_id == receipt.id)
        )
    ).scalar_one()

    assert result["processed_messages"] == 1
    assert result["draft_receipts"] == 1
    assert message_row.message_type == "TEXT_RESPONSE"
    assert message_row.import_error_details is None
    assert item.confirmed_quantity == 3
    assert receipt.posted_at is None
    assert receipt_item.received_quantity == 3


@pytest.mark.asyncio
async def test_text_response_parses_numeric_hyphen_oem_with_reserve_keyword(
    monkeypatch,
    test_session,
    created_providers,
    created_autopart,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = None
    provider.email_incoming_price = None
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
    )
    test_session.add(order)
    await test_session.flush()
    item = SupplierOrderItem(
        supplier_order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number="90178-11001",
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=9,
        price=70.0,
    )
    test_session.add(item)
    test_session.add(
        SupplierResponseConfig(
            provider_id=provider.id,
            name="Text reserve config",
            sender_emails=["supplier@example.com"],
            response_type="text",
            confirm_keywords=["в резерве"],
            reject_keywords=["нет", "0"],
            value_after_article_type="text",
            is_active=True,
        )
    )
    await test_session.commit()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject=f"Заказ поставщику #{order.id}",
                    text="90178-11001 В РЕЗЕРВЕ",
                    html=None,
                    attachments=[],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-text-reserve",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    await test_session.refresh(item)
    message_row = (
        await test_session.execute(
            select(SupplierOrderMessage).where(
                SupplierOrderMessage.source_message_id == "supplier-msg-text-reserve"
            )
        )
    ).scalar_one()

    assert result["processed_messages"] == 1
    assert result["recognized_positions"] >= 1
    assert message_row.message_type == "TEXT_RESPONSE"
    assert message_row.import_error_details is None
    assert item.confirmed_quantity == 9


@pytest.mark.asyncio
async def test_subject_pattern_filters_supplier_response_messages(
    monkeypatch,
    test_session,
    created_providers,
    tmp_path,
):
    provider = created_providers[0]
    provider.email_contact = None
    provider.email_incoming_price = None
    test_session.add(
        SupplierResponseConfig(
            provider_id=provider.id,
            name="Subject filter config",
            sender_emails=["supplier@example.com"],
            response_type="text",
            subject_pattern=r"^Ответ по заказу\\s+#?\\d+$",
            is_active=True,
        )
    )
    await test_session.commit()

    async def fake_fetch_messages(session, *, date_from, date_to=None, **kwargs):
        return [
            (
                SimpleNamespace(
                    from_="supplier@example.com",
                    subject="Свободная тема без номера",
                    text="Подтверждаем.",
                    html=None,
                    attachments=[],
                    received_at=None,
                    date=None,
                    external_id="supplier-msg-subject-filter",
                    uid=None,
                    folder_name="INBOX",
                ),
                None,
            )
        ]

    monkeypatch.setattr(
        ("dz_fastapi.services.supplier_order_responses." "_fetch_supplier_response_messages"),
        fake_fetch_messages,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.supplier_order_responses.SUPPLIER_RESPONSE_DIR",
        str(tmp_path),
    )

    result = await process_supplier_response_messages(test_session)
    message_rows = (
        (
            await test_session.execute(
                select(SupplierOrderMessage).where(
                    SupplierOrderMessage.source_message_id == "supplier-msg-subject-filter"
                )
            )
        )
        .scalars()
        .all()
    )

    assert result["processed_messages"] == 0
    assert result["skipped_messages"] == 1
    assert message_rows == []


@pytest.mark.asyncio
async def test_document_receipt_unmatched_row_links_site_order_item(
    test_session,
    created_autopart,
    created_customers,
    created_providers,
):
    order = Order(
        provider_id=created_providers[0].id,
        customer_id=created_customers[0].id,
        source_type=ORDER_TRACKING_SOURCE.DRAGONZAP_SEARCH.value,
        status=TYPE_STATUS_ORDER.ORDERED,
    )
    test_session.add(order)
    await test_session.flush()

    order_item = OrderItem(
        order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name=created_autopart.brand.name,
        autopart_name=created_autopart.name,
        quantity=4,
        price=111,
        tracking_uuid="doc-link-site-order",
        status=TYPE_ORDER_ITEM_STATUS.SENT,
    )
    test_session.add(order_item)

    receipt = SupplierReceipt(
        provider_id=created_providers[0].id,
        created_at=now_moscow(),
    )
    test_session.add(receipt)
    await test_session.flush()

    added = await response_service._append_document_receipt_items(
        test_session,
        receipt=receipt,
        items_payload=[
            {
                "supplier_order_item_id": None,
                "received_quantity": 4,
                "response_price": 111,
                "oem_number": created_autopart.oem_number,
                "brand_name": created_autopart.brand.name,
                "autopart_name": created_autopart.name,
            }
        ],
        all_order_items_by_id={},
        response_config=None,
    )
    assert added == 1

    await test_session.commit()
    await test_session.refresh(order_item)
    await test_session.refresh(order)

    receipt_item = (
        await test_session.execute(
            select(SupplierReceiptItem).where(SupplierReceiptItem.receipt_id == receipt.id)
        )
    ).scalar_one()
    assert receipt_item.order_item_id == order_item.id
    assert order_item.received_quantity == 4
    assert order_item.status == TYPE_ORDER_ITEM_STATUS.DELIVERED
    assert order.status == TYPE_STATUS_ORDER.ARRIVED


def test_config_sender_emails_has_no_duplicates():
    from types import SimpleNamespace

    from dz_fastapi.services.customer_orders import _config_sender_emails

    config = SimpleNamespace(
        order_email="Meh_Order@stparts.ru ",
        order_emails=["meh_order@stparts.ru", "other@stparts.ru"],
    )
    assert _config_sender_emails(config) == ["meh_order@stparts.ru", "other@stparts.ru"]
    assert _config_sender_emails(SimpleNamespace(order_email=None, order_emails=None)) == []


@pytest.mark.asyncio
async def test_send_supplier_orders_never_sends_empty_order(
    monkeypatch, test_session, created_providers
):
    provider = created_providers[0]
    provider.email_contact = "supplier@example.com"
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SCHEDULED,
    )
    test_session.add(order)
    await test_session.commit()
    order_id = order.id

    async def must_not_send(*args, **kwargs):
        raise AssertionError("empty supplier order must not be emailed")

    monkeypatch.setattr(
        "dz_fastapi.services.customer_orders._send_email_attachment_async",
        must_not_send,
    )

    result = await send_supplier_orders(test_session, [order_id])

    assert result == {"sent": 0, "failed": 0, "skipped_empty": 1}
    assert await test_session.get(SupplierOrder, order_id) is None

import base64
import json
from datetime import UTC, date, datetime, timedelta
from io import BytesIO
from types import SimpleNamespace

import httpx
import pytest
from fastapi import HTTPException
from openpyxl import Workbook
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.api.deps import require_email_relay, require_reclamation_access
from dz_fastapi.api.reclamation import _redact_portal_tokens
from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.diadoc import DiadocOutgoingDocument
from dz_fastapi.models.email_account import EmailAccount
from dz_fastapi.models.inventory import (
    LotSourceType,
    ReturnDocumentStatus,
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentItemLotAllocation,
    ShipmentDocumentStatus,
    StockLot,
)
from dz_fastapi.models.notification import AppNotification
from dz_fastapi.models.partner import (
    EMAIL_OUTBOX_STATUS,
    RECLAMATION_ATTACHMENT_KIND,
    RECLAMATION_ITEM_SOURCE,
    RECLAMATION_SOURCE,
    RECLAMATION_STATUS,
    Customer,
    CustomerOrder,
    CustomerOrderItem,
    CustomerReclamationEmail,
    EmailOutbox,
    Provider,
    Reclamation,
    ReclamationAttachment,
    ReclamationEvent,
    ReclamationItem,
    ReclamationMailboxState,
    ReclamationMailMessage,
    SupplierReceipt,
)
from dz_fastapi.models.user import User, UserRole, UserStatus
from dz_fastapi.services.customer_return_ukd import (
    build_customer_return_draft_status,
    create_customer_return_draft_from_reclamation,
    link_customer_return_source,
)
from dz_fastapi.services.email_outbox import (
    _flag_source_email_answered_sync,
    mark_outbox_error,
    mark_outbox_sent,
    serialize_outbox_for_relay,
)
from dz_fastapi.services.reclamation_armtek import (
    ARMTEK_APPROVED_STATUS,
    ArmtekPortalClient,
    ArmtekPortalConfig,
    ArmtekPortalError,
    ArmtekReturnRef,
    build_armtek_snapshot,
    is_armtek_portal_notice,
    parse_armtek_return_url,
    send_armtek_decision,
    sync_armtek_open_returns,
)
from dz_fastapi.services.reclamation_attachment_parser import (
    parse_customer_return_upd_xlsx,
    parse_torg2_sheet,
)
from dz_fastapi.services.reclamation_check import (
    _elapsed_return_days,
    _order_return_start_date,
    run_reclamation_check,
)
from dz_fastapi.services.reclamation_froza import (
    FrozaPortalClient,
    FrozaPortalError,
    build_froza_snapshot,
    parse_froza_question_url,
    send_froza_decision,
)
from dz_fastapi.services.reclamation_replies import (
    apply_and_enqueue_customer_reply,
    build_customer_reply_template,
    enqueue_customer_reply,
    enqueue_supplier_request,
)
from dz_fastapi.services.reclamations import (
    ReclamationInboundAttachment,
    ReclamationInboundEmail,
    _append_thread_message,
    _match_oems_in_text,
    _plain_oem_candidate_text,
    assign_shortage_reviewer,
    classify_attachment_kind,
    classify_reclamation_service_email,
    classify_reclamation_type,
    cleanup_closed_reclamation_files,
    confirm_shortage,
    extract_fields,
    extract_froza_email_item,
    extract_greenlight_return_items,
    extract_html_return_table_items,
    extract_inline_return_items,
    extract_labeled_return_item,
    extract_links,
    extract_sender_email,
    extract_shortage_items,
    ingest_reclamation_email,
    list_reclamations,
    postpone_shortage_review,
    recognize_reclamation_items,
    sync_reclamation_mailbox,
)


def test_extract_sender_email():
    assert (
        extract_sender_email("Иван Петров <Ivan@Client.RU>")
        == "ivan@client.ru"
    )
    assert extract_sender_email("plain@mail.ru") == "plain@mail.ru"
    assert extract_sender_email("нет адреса") == ""


def test_extract_links():
    body = (
        "Смотрите рекламацию тут: https://portal.client.ru/rekl/123 "
        "и дубль http://portal.client.ru/rekl/123, спасибо."
    )
    links = extract_links(body)
    assert links == [
        "https://portal.client.ru/rekl/123",
        "http://portal.client.ru/rekl/123",
    ]


def test_extract_links_decodes_html_entities():
    links = extract_links(
        "https://froza.ru/supplier/one-question/"
        "?token=0123456789abcdef0123456789abcdef&amp;id=824111"
    )

    assert links == [
        "https://froza.ru/supplier/one-question/"
        "?token=0123456789abcdef0123456789abcdef&id=824111"
    ]


def test_extract_froza_email_item_reads_quantity_and_position():
    item = extract_froza_email_item(
        """
        Товар: РЕЗИНКА ГЛУШИТЕЛЯ
        Артикул: DZ1200015K00
        Производитель: DragonZap
        Количество: 4

        Причина возврата: Отказ клиента
        Комментарий: Деталь не устанавливалась.
        """
    )

    assert item == {
        "oem_number": "DZ1200015K00",
        "brand_name": "DragonZap",
        "autopart_name": "РЕЗИНКА ГЛУШИТЕЛЯ",
        "quantity": 4,
        "reason": "Отказ клиента",
        "comment": "Деталь не устанавливалась.",
    }


def test_extract_froza_email_item_reads_mis_sort_reason():
    item = extract_froza_email_item(
        """
        Товар: ПРОКЛАДКА ПРИЕМНОЙ ТРУБЫ
        Артикул: DZF1200250
        Производитель: DragonZap
        Количество: 10

        Причина возврата: Пересорт
        Комментарий: Все 10шт. с внутренним диаметром 51мм. А должны 45-48
        """
    )

    assert item is not None
    assert item["oem_number"] == "DZF1200250"
    assert item["quantity"] == 10
    assert item["reason"] == "Пересорт"
    assert classify_reclamation_type(item["reason"]) == "mis_sort"


def _antanta_return_body() -> str:
    return """
    Добрый день!
    Заявка на возврат товаров:
    Производитель                  --TOYOTA
    Номер товара                   --9098012353
    Наименование                   --КОНТАКТНАЯ ГРУППА, TOYOTA, 9098012353
    Количество                     --1
    Цена                           --454
    Причина возврата               --отказ клиента
    Номер вход.документа           --3456 от 28.07.2026

    С уважением,
    ООО "АНТАНТА"
    8(4822)655550
    8-906-555-04-21
    t-tip_tver@mail.ru
    """


def test_extract_labeled_return_item_ignores_signature_phone():
    assert extract_labeled_return_item(_antanta_return_body()) == {
        "oem_number": "9098012353",
        "brand_name": "TOYOTA",
        "autopart_name": "КОНТАКТНАЯ ГРУППА, TOYOTA, 9098012353",
        "quantity": 1,
        "reason": "отказ клиента",
        "document_number": "3456",
        "document_date": "2026-07-28",
    }


@pytest.mark.asyncio
async def test_ingest_labeled_return_uses_product_number_not_phone(
    test_session: AsyncSession,
):
    brand = Brand(name="ANTANTA RETURN TEST")
    test_session.add(brand)
    await test_session.flush()
    test_session.add_all(
        [
            AutoPart(
                brand_id=brand.id,
                oem_number="9098012353",
                name="Контактная группа",
            ),
            AutoPart(
                brand_id=brand.id,
                oem_number="890655504",
                name="Ложное совпадение с телефоном",
            ),
        ]
    )
    await test_session.commit()

    reclamation = await ingest_reclamation_email(
        test_session,
        ReclamationInboundEmail(
            from_="t-tip_tver@mail.ru",
            subject="Заявка на возврат товаров",
            body_text=_antanta_return_body(),
            message_id="<antanta-return@example.test>",
        ),
    )

    assert reclamation is not None
    assert reclamation.stated_document_number == "3456"
    assert reclamation.stated_document_date == date(2026, 7, 28)
    assert reclamation.stated_reason == "отказ клиента"
    assert reclamation.reclamation_type == "customer_refusal"
    assert len(reclamation.items) == 1
    assert reclamation.items[0].oem_number == "9098012353"
    assert reclamation.items[0].brand_name == "TOYOTA"
    assert reclamation.items[0].quantity == 1


@pytest.mark.asyncio
async def test_recheck_labeled_return_removes_previous_phone_item(
    test_session: AsyncSession,
):
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.RECOGNIZED,
        email_subject="Заявка на возврат товаров",
        email_body=_antanta_return_body(),
        items=[
            ReclamationItem(oem_number="890655504", quantity=21),
        ],
    )
    test_session.add(reclamation)
    await test_session.commit()

    await recognize_reclamation_items(test_session, reclamation)
    await test_session.commit()

    assert [item.oem_number for item in reclamation.items] == ["9098012353"]
    assert reclamation.items[0].quantity == 1
    assert reclamation.stated_document_number == "3456"
    assert reclamation.stated_document_date == date(2026, 7, 28)


def _stparts_labeled_return_body() -> str:
    return """
    Добрый день!
    Просьба принять на возврат деталь.
    Производитель --COFLE
    Номер детали --92BHME045
    Наименование --Шланг тормозной передний
    Количество --2
    Цена --1 334
    Причина --Отказ клиента
    Ид отгрузки поставщика --
    Номер Вашего документа(ов) --3628 от 05.08.2026 0:00:00
    Просьба указать крайнюю дату для передачи товара.
    """


def test_extract_stparts_labeled_return_item():
    assert extract_labeled_return_item(_stparts_labeled_return_body()) == {
        "oem_number": "92BHME045",
        "brand_name": "COFLE",
        "autopart_name": "Шланг тормозной передний",
        "quantity": 2,
        "reason": "Отказ клиента",
        "document_number": "3628",
        "document_date": "2026-08-05",
    }


@pytest.mark.asyncio
async def test_ingest_stparts_return_excludes_document_number(
    test_session: AsyncSession,
):
    brand = Brand(name="STPARTS LABELED RETURN TEST")
    test_session.add(brand)
    await test_session.flush()
    test_session.add_all(
        [
            AutoPart(
                brand_id=brand.id,
                oem_number="92BHME045",
                name="Шланг тормозной передний",
            ),
            AutoPart(
                brand_id=brand.id,
                oem_number="3628",
                name="Ложное совпадение с документом",
            ),
        ]
    )
    await test_session.commit()

    reclamation = await ingest_reclamation_email(
        test_session,
        ReclamationInboundEmail(
            from_="returns@stparts.ru",
            subject="Просьба принять возврат",
            body_text=_stparts_labeled_return_body(),
            message_id="<stparts-labeled-return@example.test>",
        ),
    )

    assert reclamation is not None
    assert reclamation.stated_document_number == "3628"
    assert reclamation.stated_document_date == date(2026, 8, 5)
    assert reclamation.reclamation_type == "customer_refusal"
    assert [item.oem_number for item in reclamation.items] == ["92BHME045"]
    assert reclamation.items[0].quantity == 2
    assert reclamation.items[0].brand_name == "COFLE"


def _liart_numbered_return_body() -> str:
    return """
    Возврат по складу №2

    Необходимо согласовать и сформировать возврат по поступлению
    № ЛА000025091 от 20.07.2026 00:00:00
    Поставщик: Автопартс (9731061118)
    Входящий документ по поступлению (упд, с/ф) №: 3214 от 20.07.2026г.

    Позиции для возврата:

    1) Бренд - HONDA; Артикул - 28600R90004; Количество - 1 шт.;
    Наименование - Датчик давления масла АКПП.

    Причина отказа: Отказ клиента, товарный вид сохранен

    Документ: Формуляр по возвратам поставщикам 00000004810

    NOTICE TO RECIPIENTS: confidential communication.
    """


def test_extract_liart_numbered_return_item_and_document():
    items = extract_inline_return_items(_liart_numbered_return_body())
    fields = extract_fields("", _liart_numbered_return_body())

    assert items == [
        {
            "oem_number": "28600R90004",
            "brand_name": "HONDA",
            "autopart_name": "Датчик давления масла АКПП",
            "quantity": 1,
            "reason": "Отказ клиента, товарный вид сохранен",
        }
    ]
    assert fields["document_number"] == "3214"
    assert fields["document_date"] == "2026-07-20"
    assert fields["reclamation_type"] == "customer_refusal"


@pytest.mark.asyncio
async def test_ingest_liart_return_excludes_incoming_document_number(
    test_session: AsyncSession,
):
    brand = Brand(name="LIART NUMBERED RETURN TEST")
    test_session.add(brand)
    await test_session.flush()
    test_session.add_all(
        [
            AutoPart(
                brand_id=brand.id,
                oem_number="28600R90004",
                name="Датчик давления масла АКПП",
            ),
            AutoPart(
                brand_id=brand.id,
                oem_number="3214",
                name="Ложное совпадение с документом",
            ),
        ]
    )
    await test_session.commit()

    reclamation = await ingest_reclamation_email(
        test_session,
        ReclamationInboundEmail(
            from_="returns@li-art.example",
            subject="Возврат по складу №2",
            body_text=_liart_numbered_return_body(),
            message_id="<liart-numbered-return@example.test>",
        ),
    )

    assert reclamation is not None
    assert reclamation.stated_document_number == "3214"
    assert reclamation.stated_document_date == date(2026, 7, 20)
    assert [item.oem_number for item in reclamation.items] == ["28600R90004"]
    assert reclamation.items[0].brand_name == "HONDA"
    assert reclamation.items[0].quantity == 1


def _greenlight_email_body() -> str:
    return """
    Добрый день! Заявляем о возврате товарных позиций.
    Номер документа поступления
    Дата поступления
    Артикул
    Номенклатура (к возврату)
    Производитель
    Количество
    Сумма
    Причина возврата
    3378 23.07.2026 19501-R6F-G00 Шланг вода верхн. Honda 1 8 064
    Отказ от товара по инициативе клиента
    Основные причины формирования возвратов Поставщику:
    НЕКОМПЛЕКТ (Отмена при приемке)
    НЕКОНДИЦИЯ (Отмена при приемке) - механические повреждения.
    """


def test_extract_greenlight_return_ignores_boilerplate_reasons():
    items = extract_greenlight_return_items(_greenlight_email_body())
    fields = extract_fields("", _greenlight_email_body())

    assert items == [
        {
            "document_number": "3378",
            "document_date": "2026-07-23",
            "oem_number": "19501R6FG00",
            "autopart_name": "Шланг вода верхн.",
            "brand_name": "Honda",
            "quantity": 1,
            "total_amount": 8064.0,
            "reason": "Отказ от товара по инициативе клиента",
        }
    ]
    assert fields["document_number"] == "3378"
    assert fields["reclamation_type"] == "customer_refusal"


def _shortage_email_body() -> str:
    return """
    Приходная накладная №3391 от 24.07.2026 - ООО "АВТОПАРТС"
    Недовоз:
    Втулка уплотнительная клапанной крышки 11139-86500 1113986500
    SUZUKI — 1шт

    ООО «Космопарт»
    """


def test_extract_shortage_item_and_document():
    items = extract_shortage_items(_shortage_email_body())
    fields = extract_fields("", _shortage_email_body())

    assert items == [
        {
            "oem_number": "1113986500",
            "brand_name": "SUZUKI",
            "autopart_name": "Втулка уплотнительная клапанной крышки",
            "quantity": 1,
            "reason": "Недовоз",
        }
    ]
    assert fields["document_number"] == "3391"
    assert fields["document_date"] == "2026-07-24"
    assert fields["reclamation_type"] == "shortage"


def _avtoformula_return_body() -> str:
    return """
    Добрый день!
    Согласно действующим договоренностям между нашими компаниями
    мы хотим вернуть товар надлежащего качества
    по причине отказа конечного покупателя

    19115RGA000 HONDA КРЫШКА БАЧКА ОМЫВАТЕЛЯ ПЛАСТИКОВАЯ
    в количестве 1
    по документу №3091 от 10.07.26
    """


def _quoted_return_body() -> str:
    return """
    <div>Добрый день</div>
    <div>Клиент хочет вернуть. Просьба согласовать возврат</div>
    <div>Тема: 1575A082;</div>
    <blockquote>
      <div>1575A082 - 3</div>
      <div>Накладная от 16.07</div>
      <p style="margin:0cm 0cm 0.0001pt 0cm">
        Причина – конструктивные отличия
      </p>
      <div>С уважением ООО "АвтоПартс" DragonZap</div>
    </blockquote>
    """


def _avtoformula_torg2_body() -> str:
    return """
    <div>Добрый день, заявка Вами ранее согласована.</div>
    <div style="color:#2d81f7" class="127273px">
      По товару AL200271 ALLRING Кольцо уплотнительное MERCEDES
      A0259976648 / A025997664805 обнаружено несоответствие
      в количестве 2 шт.
    </div>
    <div>При приемке по накладной №2964 от 06.07.26</div>
    """


def _unispart_return_body() -> str:
    return """
    Добрый день!
    Прошу принять возврат
    > Арт. 06H905199C — 1 шт.
    > СФ 3254
    > Неверное вложение
    """


def _stimulsoft_return_table_body() -> str:
    return """
    <!DOCTYPE html>
    <html>
      <head>
        <style>
          .s45dcf81a { font: 12pt Arial; }
          .s3cac4f59 { text-align: left; }
          .s42391a67 { text-align: right; }
          .s44f86ec3 { font-weight: bold; }
        </style>
      </head>
      <body>
        <p>Просим принять на возврат следующие позиции.</p>
        <table>
          <tr>
            <th>Дата пр. накладной</th>
            <th>Номер накладной</th>
            <th>Артикул</th>
            <th>Производитель</th>
            <th>Товар</th>
            <th>Цена, руб</th>
            <th>Кол-во</th>
            <th>Сумма (вкл. НДС)</th>
          </tr>
          <tr>
            <td>25.06.2026</td>
            <td>2802</td>
            <td>3541A199</td>
            <td>MITSUBISHI</td>
            <td>Втулка хвостовика переднего редуктора</td>
            <td>1 526,00</td>
            <td>1</td>
            <td>1 526,00</td>
          </tr>
        </table>
      </body>
    </html>
    """


def test_extract_stimulsoft_return_table_uses_explicit_article_column():
    items = extract_html_return_table_items(
        _stimulsoft_return_table_body()
    )

    assert items == [
        {
            "oem_number": "3541A199",
            "brand_name": "MITSUBISHI",
            "autopart_name": "Втулка хвостовика переднего редуктора",
            "quantity": 1,
            "document_number": "2802",
            "document_date": "2026-06-25",
        }
    ]


def test_extract_stimulsoft_return_table_keeps_all_product_rows():
    body = """
    <style>.s11d02722 { text-align: left; }</style>
    <p>Просим принять на возврат следующие позиции.</p>
    <table>
      <tr>
        <th>Дата пр. накладной</th><th>Номер накладной</th>
        <th>Артикул</th><th>Производитель</th><th>Товар</th>
        <th>Цена, руб</th><th>Кол-во</th><th>Сумма</th>
      </tr>
      <tr>
        <td>14.07.2026</td><td>3135</td><td>3412012105</td>
        <td>DRAGONZAP</td><td>Ремень</td><td>50,00</td>
        <td>1</td><td>50,00</td>
      </tr>
      <tr>
        <td>14.07.2026</td><td>3135</td><td>5PK1255</td>
        <td>ContiTech</td><td>Ремень Поликлиновой</td>
        <td>2 831,00</td><td>1</td><td>2 831,00</td>
      </tr>
      <tr>
        <td>14.07.2026</td><td>3135</td><td>N000000006533</td>
        <td>MERCEDES-BENZ</td><td>КРЫШКА ЗАПОРНАЯ</td>
        <td>98,00</td><td>1</td><td>98,00</td>
      </tr>
    </table>
    """

    items = extract_html_return_table_items(body)

    assert [item["oem_number"] for item in items] == [
        "3412012105",
        "5PK1255",
        "N000000006533",
    ]
    assert [item["quantity"] for item in items] == [1, 1, 1]
    assert {item["document_number"] for item in items} == {"3135"}


@pytest.mark.asyncio
async def test_ingest_stimulsoft_return_table_ignores_css_and_brand_tokens(
    test_session: AsyncSession,
):
    brand = Brand(name="STIMULSOFT RETURN TEST")
    test_session.add(brand)
    await test_session.flush()
    test_session.add_all(
        [
            AutoPart(
                brand_id=brand.id,
                oem_number="3541A199",
                name="Втулка хвостовика переднего редуктора",
            ),
            AutoPart(
                brand_id=brand.id,
                oem_number="MITSUBISHI",
                name="MD611150",
            ),
            AutoPart(
                brand_id=brand.id,
                oem_number="S3CAC4F59",
                name="CSS class",
            ),
            AutoPart(
                brand_id=brand.id,
                oem_number="S42391A67",
                name="CSS class",
            ),
            AutoPart(
                brand_id=brand.id,
                oem_number="S44F86EC3",
                name="CSS class",
            ),
            AutoPart(
                brand_id=brand.id,
                oem_number="S45DCF81A",
                name="CSS class",
            ),
        ]
    )
    await test_session.commit()

    reclamation = await ingest_reclamation_email(
        test_session,
        ReclamationInboundEmail(
            from_="return-table@example.test",
            subject='Кор. прихода №КП0011361 от 28.07.2026',
            body_html=_stimulsoft_return_table_body(),
            message_id="<stimulsoft-return@example.test>",
        ),
    )

    assert reclamation is not None
    assert reclamation.stated_document_number == "2802"
    assert reclamation.stated_document_date == date(2026, 6, 25)
    assert reclamation.reclamation_type == "customer_refusal"
    assert [item.oem_number for item in reclamation.items] == ["3541A199"]
    assert reclamation.items[0].brand_name == "MITSUBISHI"
    assert reclamation.items[0].quantity == 1


@pytest.mark.asyncio
async def test_recheck_stimulsoft_table_removes_previous_false_items(
    test_session: AsyncSession,
):
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.RECOGNIZED,
        email_subject='Кор. прихода №КП0011361 от 28.07.2026',
        email_body=_stimulsoft_return_table_body(),
        items=[
            ReclamationItem(oem_number="3541A199", quantity=1),
            ReclamationItem(oem_number="MITSUBISHI", quantity=1),
            ReclamationItem(oem_number="S3CAC4F59", quantity=1),
            ReclamationItem(oem_number="S42391A67", quantity=1),
            ReclamationItem(oem_number="S44F86EC3", quantity=1),
            ReclamationItem(oem_number="S45DCF81A", quantity=1),
        ],
    )
    test_session.add(reclamation)
    await test_session.commit()

    await recognize_reclamation_items(test_session, reclamation)
    await test_session.commit()

    assert [item.oem_number for item in reclamation.items] == ["3541A199"]
    assert reclamation.items[0].brand_name == "MITSUBISHI"
    assert reclamation.items[0].quantity == 1
    assert reclamation.stated_document_number == "2802"
    assert reclamation.stated_document_date == date(2026, 6, 25)


def test_extract_inline_return_items_uses_explicit_quantity():
    avtoformula = extract_inline_return_items(_avtoformula_return_body())
    quoted = extract_inline_return_items(_quoted_return_body())

    assert avtoformula == [
        {
            "oem_number": "19115RGA000",
            "brand_name": "HONDA",
            "autopart_name": "КРЫШКА БАЧКА ОМЫВАТЕЛЯ ПЛАСТИКОВАЯ",
            "quantity": 1,
            "reason": "отказа конечного покупателя",
        }
    ]
    assert quoted == [
        {
            "oem_number": "1575A082",
            "quantity": 3,
            "reason": "конструктивные отличия",
        }
    ]
    assert extract_inline_return_items(_avtoformula_torg2_body()) == [
        {
            "oem_number": "AL200271",
            "brand_name": "ALLRING",
            "quantity": 2,
            "reason": "Несоответствие товара",
        }
    ]
    assert extract_inline_return_items(_unispart_return_body()) == [
        {
            "oem_number": "06H905199C",
            "quantity": 1,
            "reason": "Неверное вложение",
        }
    ]
    assert extract_fields(
        "",
        _unispart_return_body(),
    )["document_number"] == "3254"


def test_oem_candidate_text_ignores_inline_image_content_ids():
    cleaned = _plain_oem_candidate_text(
        "NL344 - 1 шт. [cid:image002.jpg@01DD20D5.43820420]"
    )

    assert "NL344" in cleaned
    assert "IMAGE002JPG" not in cleaned.upper().replace(".", "")
    assert "01DD20D543820420" not in cleaned.upper().replace(".", "")


def test_classify_reclamation_service_email_skips_supplier_notices():
    for sender, subject in (
        ("opt@stparts.ru", "График работы STParts.ru  в период 30.12. - 11.01.2027"),
        ("opt@stparts.ru", "Просрочка поставки АВТОПАРТС для покупателя ООО"),
        ("business@360.yandex.ru", "Есть что отметить в Телемосте"),
    ):
        assert classify_reclamation_service_email(sender=sender, subject=subject, body="")
    for subject in ("Выявлена недопоставка товара", "Регламент возврата по заявке 5"):
        assert classify_reclamation_service_email(
            sender="opt@stparts.ru", subject=subject, body=""
        ) is None


def test_classify_reclamation_service_email_is_conservative():
    assert classify_reclamation_service_email(
        sender="opt@stparts.ru",
        subject=(
            "АВТОПАРТС УПД №3515 от 31.07.2026 успешно загружено "
            "в базу STparts.ru"
        ),
        body="",
    ) == "document_delivery_confirmation"
    assert classify_reclamation_service_email(
        sender="sverka@froza.ru",
        subject="Сверка FROZA за период 01.04.26-30.06.26",
        body="Ответ на отправленный акт сверки ожидается 5 рабочих дней.",
    ) == "reconciliation_statement"
    assert classify_reclamation_service_email(
        sender="vozvrat@artzap.art",
        subject="Согласование возврата",
        body="NL344 - 1 шт. отказ клиента",
    ) is None


@pytest.mark.asyncio
async def test_ingest_torg2_html_ignores_css_and_document_tokens(
    test_session: AsyncSession,
):
    brand = Brand(name="TORG2 HTML TEST")
    test_session.add(brand)
    await test_session.flush()
    test_session.add_all(
        [
            AutoPart(
                brand_id=brand.id,
                oem_number="AL200271",
                name="Уплотнительное кольцо",
            ),
            AutoPart(
                brand_id=brand.id,
                oem_number="127273PX",
                name="CSS class",
            ),
            AutoPart(
                brand_id=brand.id,
                oem_number="2D81F7",
                name="CSS color",
            ),
            AutoPart(
                brand_id=brand.id,
                oem_number="2964",
                name="Номер накладной",
            ),
        ]
    )
    await test_session.commit()

    reclamation = await ingest_reclamation_email(
        test_session,
        ReclamationInboundEmail(
            from_="sulimenko_i@avtoformula.ru",
            subject="Акт ТОРГ-2",
            body_html=_avtoformula_torg2_body(),
            message_id="<torg2-html@example.test>",
        ),
    )

    assert reclamation is not None
    assert [item.oem_number for item in reclamation.items] == ["AL200271"]
    assert reclamation.items[0].quantity == 2
    assert reclamation.items[0].reason == "Несоответствие товара"


@pytest.mark.asyncio
async def test_shared_reclamation_email_resolves_legal_entity_by_order(
    test_session: AsyncSession,
):
    first_customer = Customer(name="UNISPART Москва")
    matched_customer = Customer(name="UNISPART Казань")
    brand = Brand(name="UNISPART RETURN TEST")
    test_session.add_all([first_customer, matched_customer, brand])
    await test_session.flush()
    shared_email = "vozvrat_unispart@mail.ru"
    test_session.add_all(
        [
            CustomerReclamationEmail(
                customer_id=first_customer.id,
                email=shared_email,
            ),
            CustomerReclamationEmail(
                customer_id=matched_customer.id,
                email=shared_email,
            ),
            AutoPart(
                brand_id=brand.id,
                oem_number="06H905199C",
                name="Наконечник свечи",
            ),
            AutoPart(
                brand_id=brand.id,
                oem_number="3254",
                name="Ложное совпадение с СФ",
            ),
            AutoPart(
                brand_id=brand.id,
                oem_number="2026",
                name="Ложное совпадение с годом",
            ),
            CustomerOrder(
                customer_id=matched_customer.id,
                order_number="ORDER-UNISPART",
                order_date=date(2026, 7, 24),
                received_at=datetime(2026, 7, 24, 9, 0, tzinfo=UTC),
                items=[
                    CustomerOrderItem(
                        oem="06H905199C",
                        brand="VAG",
                        requested_qty=1,
                        ship_qty=1,
                    )
                ],
            ),
        ]
    )
    await test_session.commit()

    reclamation = await ingest_reclamation_email(
        test_session,
        ReclamationInboundEmail(
            from_=shared_email,
            subject="Возврат 06H905199C",
            body_text=_unispart_return_body(),
            message_id="<unispart-root@example.test>",
            received_at=datetime(2026, 7, 24, 10, 0, tzinfo=UTC),
        ),
    )

    assert reclamation is not None
    assert reclamation.customer_id == matched_customer.id
    assert reclamation.extracted_data["customer_resolution"] == (
        "matched_by_order"
    )
    assert len(reclamation.extracted_data["customer_candidates"]) == 2
    assert [item.oem_number for item in reclamation.items] == ["06H905199C"]
    assert reclamation.items[0].quantity == 1
    assert reclamation.items[0].reason == "Неверное вложение"
    assert reclamation.reclamation_type == "mis_sort"

    linked = await ingest_reclamation_email(
        test_session,
        ReclamationInboundEmail(
            from_=shared_email,
            subject="Re: Возврат 06H905199C",
            body_text="Добрый день! Коллеги! Ответ ожидаем.",
            message_id="<unispart-reply@example.test>",
            in_reply_to="<our-reply@example.test>",
            references=(
                "<unispart-root@example.test> <our-reply@example.test>"
            ),
            received_at=datetime(2026, 7, 27, 8, 0, tzinfo=UTC),
        ),
    )

    assert linked is None
    reclamations = (
        await test_session.execute(select(Reclamation))
    ).scalars().all()
    assert len(reclamations) == 1
    thread_messages = reclamation.extracted_data["thread_messages"]
    assert len(thread_messages) == 1
    assert thread_messages[0]["message_id"] == (
        "<unispart-reply@example.test>"
    )
    assert "Ответ ожидаем" in thread_messages[0]["body"]


@pytest.mark.asyncio
async def test_followup_without_mail_headers_links_by_sender_and_oem(
    test_session: AsyncSession,
):
    customer = Customer(name="UNISPART THREAD FALLBACK")
    brand = Brand(name="UNISPART THREAD BRAND")
    test_session.add_all([customer, brand])
    await test_session.flush()
    sender = "vozvrat-thread@example.test"
    test_session.add_all(
        [
            CustomerReclamationEmail(
                customer_id=customer.id,
                email=sender,
            ),
            AutoPart(
                brand_id=brand.id,
                oem_number="06H905199C",
                name="Наконечник свечи",
            ),
        ]
    )
    await test_session.commit()

    original = await ingest_reclamation_email(
        test_session,
        ReclamationInboundEmail(
            from_=sender,
            subject="Заявка на возврат",
            body_text=_unispart_return_body(),
            message_id="<thread-fallback-root@example.test>",
            received_at=datetime(2026, 7, 24, 9, 0, tzinfo=UTC),
        ),
    )
    assert original is not None
    assert original.stated_document_number == "3254"

    linked = await ingest_reclamation_email(
        test_session,
        ReclamationInboundEmail(
            from_=sender,
            subject="Напоминание: решение по заявке",
            body_text=(
                "Добрый день! Коллеги! Ответ ожидаем.\n\n"
                + _unispart_return_body()
            ),
            message_id="<thread-fallback-reply@example.test>",
            received_at=datetime(2026, 7, 27, 8, 0, tzinfo=UTC),
        ),
    )

    assert linked is None
    reclamations = (
        await test_session.execute(select(Reclamation))
    ).scalars().all()
    assert len(reclamations) == 1
    assert len(original.extracted_data["thread_messages"]) == 1
    assert (
        original.extracted_data["thread_messages"][0]["message_id"]
        == "<thread-fallback-reply@example.test>"
    )


@pytest.mark.asyncio
async def test_ingest_avtoformula_ignores_document_date_as_position(
    test_session: AsyncSession,
):
    brand = Brand(name="AVTOFORMULA RETURN TEST")
    test_session.add(brand)
    await test_session.flush()
    test_session.add_all(
        [
            AutoPart(
                brand_id=brand.id,
                oem_number="19115RGA000",
                name="Крышка бачка омывателя",
            ),
            AutoPart(
                brand_id=brand.id,
                oem_number="100726",
                name="Ложное совпадение с датой",
            ),
        ]
    )
    await test_session.commit()

    reclamation = await ingest_reclamation_email(
        test_session,
        ReclamationInboundEmail(
            from_="sulimenko_i@avtoformula.ru",
            subject="Возврат товара",
            body_text=_avtoformula_return_body(),
            message_id="<avtoformula-return@example.test>",
        ),
    )

    assert reclamation is not None
    assert reclamation.stated_document_number == "3091"
    assert reclamation.stated_document_date == date(2026, 7, 10)
    assert reclamation.reclamation_type == "customer_refusal"
    assert len(reclamation.items) == 1
    assert reclamation.items[0].oem_number == "19115RGA000"
    assert reclamation.items[0].quantity == 1
    assert reclamation.items[0].brand_name == "HONDA"


@pytest.mark.asyncio
async def test_recheck_quoted_return_removes_html_and_signature_tokens(
    test_session: AsyncSession,
):
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.RECOGNIZED,
        email_body=_quoted_return_body(),
        items=[
            ReclamationItem(oem_number="1575A082", quantity=1),
            ReclamationItem(oem_number="1607", quantity=1),
            ReclamationItem(oem_number="DRAGONZAP", quantity=1),
            ReclamationItem(oem_number="00001PT", quantity=1),
        ],
    )
    test_session.add(reclamation)
    await test_session.commit()

    await recognize_reclamation_items(test_session, reclamation)
    await test_session.commit()

    assert [item.oem_number for item in reclamation.items] == ["1575A082"]
    assert reclamation.items[0].quantity == 3
    assert reclamation.items[0].reason == "конструктивные отличия"


@pytest.mark.asyncio
async def test_ingest_shortage_excludes_document_number_from_items(
    test_session: AsyncSession,
):
    brand = Brand(name="SHORTAGE TEST")
    test_session.add(brand)
    await test_session.flush()
    test_session.add_all(
        [
            AutoPart(
                brand_id=brand.id,
                oem_number="1113986500",
                name="Втулка",
            ),
            AutoPart(
                brand_id=brand.id,
                oem_number="3391",
                name="Случайно совпавший артикул",
            ),
        ]
    )
    await test_session.commit()

    reclamation = await ingest_reclamation_email(
        test_session,
        ReclamationInboundEmail(
            from_="returns@example.com",
            subject="Недовоз",
            body_text=_shortage_email_body(),
            message_id="<shortage@example.test>",
            uid="7788",
            email_account_id=6,
            folder="INBOX",
        ),
    )

    assert reclamation is not None
    assert reclamation.reclamation_type == "shortage"
    assert reclamation.stated_document_number == "3391"
    assert reclamation.stated_document_date == date(2026, 7, 24)
    assert reclamation.stated_reason == "Недовоз"
    assert reclamation.extracted_data["mailbox"] == {
        "email_account_id": 6,
        "folder": "INBOX",
        "uid": "7788",
    }
    assert [item.oem_number for item in reclamation.items] == [
        "1113986500"
    ]
    assert reclamation.items[0].brand_name == "SUZUKI"
    assert reclamation.items[0].quantity == 1


@pytest.mark.asyncio
async def test_recheck_shortage_removes_spurious_document_item(
    test_session: AsyncSession,
):
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.RECOGNIZED,
        stated_document_number="3391",
        email_body=_shortage_email_body(),
        items=[
            ReclamationItem(oem_number="1113986500", quantity=1),
            ReclamationItem(oem_number="3391", quantity=1),
        ],
    )
    test_session.add(reclamation)
    await test_session.commit()

    await recognize_reclamation_items(test_session, reclamation)
    await test_session.commit()

    assert [item.oem_number for item in reclamation.items] == [
        "1113986500"
    ]
    assert reclamation.reclamation_type == "shortage"


@pytest.mark.asyncio
async def test_ingest_greenlight_email_uses_only_return_table_position(
    test_session: AsyncSession,
):
    brand = Brand(name="GREENLIGHT TEST")
    test_session.add(brand)
    await test_session.flush()
    test_session.add_all(
        [
            AutoPart(
                brand_id=brand.id,
                oem_number="19501R6FG00",
                name="Патрубок",
            ),
            AutoPart(
                brand_id=brand.id,
                oem_number="3378",
                name="Кран для канистры",
            ),
        ]
    )
    await test_session.commit()

    reclamation = await ingest_reclamation_email(
        test_session,
        ReclamationInboundEmail(
            from_="returns@greenlight.example",
            subject="Возврат поставщику",
            body_text=_greenlight_email_body(),
            message_id="<greenlight-return@example.test>",
        ),
    )

    assert reclamation is not None
    assert reclamation.stated_document_number == "3378"
    assert reclamation.stated_document_date == date(2026, 7, 23)
    assert reclamation.stated_reason == (
        "Отказ от товара по инициативе клиента"
    )
    assert reclamation.reclamation_type == "customer_refusal"
    assert len(reclamation.items) == 1
    assert reclamation.items[0].oem_number == "19501R6FG00"
    assert reclamation.items[0].quantity == 1


@pytest.mark.asyncio
async def test_recognize_greenlight_email_removes_spurious_document_item(
    test_session: AsyncSession,
):
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.RECOGNIZED,
        email_body=_greenlight_email_body(),
        items=[
            ReclamationItem(
                oem_number="19501R6FG00",
                autopart_name="Патрубок",
                quantity=1,
            ),
            ReclamationItem(
                oem_number="3378",
                autopart_name="Кран для канистры",
                quantity=1,
            ),
        ],
    )
    test_session.add(reclamation)
    await test_session.commit()

    await recognize_reclamation_items(test_session, reclamation)
    await test_session.commit()

    assert [item.oem_number for item in reclamation.items] == [
        "19501R6FG00"
    ]
    assert reclamation.reclamation_type == "customer_refusal"
    assert reclamation.stated_document_number == "3378"
    assert reclamation.stated_reason == (
        "Отказ от товара по инициативе клиента"
    )


@pytest.mark.asyncio
async def test_ingest_froza_email_stores_stated_quantity(
    test_session: AsyncSession,
):
    brand = Brand(name="FROZA DOCUMENT NUMBER TEST")
    test_session.add(brand)
    await test_session.flush()
    test_session.add_all(
        [
            AutoPart(
                brand_id=brand.id,
                oem_number="9030107024",
                name="Кольцо уплотнительное",
            ),
            AutoPart(
                brand_id=brand.id,
                oem_number="3320",
                name="Патрубок",
            ),
        ]
    )
    await test_session.commit()

    reclamation = await ingest_reclamation_email(
        test_session,
        ReclamationInboundEmail(
            from_="postvozvrat@froza.ru",
            subject="Просьба согласовать возврат",
            body_text=(
                "Номер входящего документа: 3320\n"
                "Дата входящего документа: 23.07.2026\n"
                "Товар: КОЛЬЦО\n"
                "Артикул: 9030107024\n"
                "Производитель: TOYOTA\n"
                "Количество: 6\n"
                "Причина возврата: Отказ клиента\n"
                "Комментарий: Отказ клиента\n"
            ),
            body_html=(
                '<a href="https://froza.ru/supplier/one-question/'
                '?token=0123456789abcdef0123456789abcdef&amp;id=827199">'
                "Согласовать</a>"
            ),
            message_id="<froza-quantity@example.test>",
        ),
    )

    assert reclamation is not None
    assert reclamation.stated_document_number == "3320"
    assert reclamation.stated_document_date == date(2026, 7, 23)
    assert reclamation.stated_reason == "Отказ клиента"
    assert reclamation.reclamation_type == "customer_refusal"
    assert len(reclamation.items) == 1
    assert reclamation.items[0].oem_number == "9030107024"
    assert reclamation.items[0].brand_name == "TOYOTA"
    assert reclamation.items[0].autopart_name == "Кольцо уплотнительное"
    assert reclamation.items[0].quantity == 6
    assert reclamation.extracted_data["froza_email_item"]["quantity"] == 6


@pytest.mark.asyncio
async def test_ingest_froza_mis_sort_creates_single_position(
    test_session: AsyncSession,
):
    reclamation = await ingest_reclamation_email(
        test_session,
        ReclamationInboundEmail(
            from_="postvozvrat@froza.ru",
            subject="Просьба согласовать возврат",
            body_text=(
                "Номер входящего документа: 3121\n"
                "Дата входящего документа: 14.07.2026\n"
                "Товар: ПРОКЛАДКА ПРИЕМНОЙ ТРУБЫ\n"
                "Артикул: DZF1200250\n"
                "Производитель: DragonZap\n"
                "Количество: 10\n"
                "Причина возврата: Пересорт\n"
                "Комментарий: Все 10шт. с внутренним диаметром 51мм. "
                "А должны 45-48\n"
            ),
            message_id="<froza-mis-sort@example.test>",
        ),
    )

    assert reclamation is not None
    assert reclamation.stated_document_number == "3121"
    assert reclamation.stated_document_date == date(2026, 7, 14)
    assert reclamation.stated_reason == "Пересорт"
    assert reclamation.reclamation_type == "mis_sort"
    assert len(reclamation.items) == 1
    assert reclamation.items[0].oem_number == "DZF1200250"
    assert reclamation.items[0].quantity == 10
    assert reclamation.extracted_data["froza_email_item"]["comment"] == (
        "Все 10шт. с внутренним диаметром 51мм. А должны 45-48"
    )


@pytest.mark.asyncio
async def test_recheck_froza_removes_spurious_document_item(
    test_session: AsyncSession,
):
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.RECOGNIZED,
        stated_document_number="3320",
        email_body=(
            "Номер входящего документа: 3320\n"
            "Дата входящего документа: 23.07.2026\n"
            "Товар: КОЛЬЦО\n"
            "Артикул: 9030107024\n"
            "Производитель: TOYOTA\n"
            "Количество: 6\n"
            "Причина возврата: Отказ клиента\n"
            "Комментарий: Отказ клиента\n"
        ),
        items=[
            ReclamationItem(
                oem_number="3320",
                autopart_name="Патрубок",
                quantity=1,
                item_source=RECLAMATION_ITEM_SOURCE.UNKNOWN,
            ),
            ReclamationItem(
                oem_number="9030107024",
                autopart_name="Кольцо уплотнительное",
                quantity=6,
                item_source=RECLAMATION_ITEM_SOURCE.UNKNOWN,
            ),
        ],
    )
    test_session.add(reclamation)
    await test_session.commit()

    await recognize_reclamation_items(test_session, reclamation)
    await test_session.commit()

    assert [item.oem_number for item in reclamation.items] == [
        "9030107024"
    ]
    assert reclamation.items[0].quantity == 6
    assert reclamation.items[0].reason == "Отказ клиента"
    assert reclamation.extracted_data["froza_email_item"]["quantity"] == 6


@pytest.mark.asyncio
async def test_existing_reclamation_recovers_froza_link_from_html(
    test_session: AsyncSession,
):
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.APPROVED,
        email_message_id="<froza-173@example.test>",
        sender_email="postvozvrat@froza.ru",
        extracted_data={},
    )
    test_session.add(reclamation)
    await test_session.commit()

    result = await ingest_reclamation_email(
        test_session,
        ReclamationInboundEmail(
            from_="postvozvrat@froza.ru",
            subject="Просьба согласовать возврат",
            body_text="Для подтверждения перейдите по ссылке.",
            body_html=(
                '<a href="https://froza.ru/suppliers">Личный кабинет</a>'
                '<a href="https://froza.ru/supplier/one-question/'
                '?token=secret&amp;id=823408">Подтвердить возврат</a>'
            ),
            message_id="<froza-173@example.test>",
        ),
    )

    assert result is None
    await test_session.refresh(reclamation)
    assert reclamation.source_link == (
        "https://froza.ru/supplier/one-question/"
        "?token=secret&id=823408"
    )
    assert len(reclamation.extracted_data["links"]) == 2


@pytest.mark.asyncio
async def test_list_reclamations_orders_newest_by_effective_date(
    test_session: AsyncSession,
):
    older = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.NEW,
        email_subject="Старая",
        email_received_at=datetime(2026, 7, 20, 10, 0, tzinfo=UTC),
        created_at=datetime(2026, 7, 20, 10, 1, tzinfo=UTC),
    )
    manual = Reclamation(
        source=RECLAMATION_SOURCE.MANUAL,
        status=RECLAMATION_STATUS.NEW,
        email_subject="Ручная",
        email_received_at=None,
        created_at=datetime(2026, 7, 21, 10, 0, tzinfo=UTC),
    )
    newest = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.NEW,
        email_subject="Свежая",
        email_received_at=datetime(2026, 7, 22, 10, 0, tzinfo=UTC),
        created_at=datetime(2026, 7, 22, 10, 1, tzinfo=UTC),
    )
    test_session.add_all([older, manual, newest])
    await test_session.commit()

    rows = await list_reclamations(test_session, order="newest")

    assert [row["email_subject"] for row in rows] == [
        "Свежая",
        "Ручная",
        "Старая",
    ]


def _armtek_payload(*, state="pending", quantity=1, oem="14775PCX000"):
    status = {
        "pending": "Ожидается решение поставщика",
        "approved": "Подтверждено поставщиком",
        "rejected": "Отказ поставщика",
    }[state]
    return {
        "RequestNumber": "823408",
        "RequestPosition": "10",
        "StatusName": status,
        "SupplierMaterial": oem,
        "Brand": "HONDA",
        "MaterialName": "Трубка вентиляции",
        "Quantity": quantity,
        "Price": "479,00",
        "ExternalInvoiceNumber": "3016",
        "InvoiceDate": "2026-07-20T00:00:00+03:00",
        "ReasonReturn": "Отказ клиента",
        "WarehouseName": "Москва",
    }


def test_armtek_notice_and_return_url_are_strict():
    assert is_armtek_portal_notice(
        sender="CROSS@ARMTEK.RU",
        body=(
            "Открытые возвраты: "
            "https://srm.armtek.ru/returns-management/opened"
        ),
    )
    assert not is_armtek_portal_notice(
        sender="attacker@example.com",
        body="https://srm.armtek.ru/returns-management/opened",
    )

    ref = parse_armtek_return_url(
        "https://srm.armtek.ru/returns-management/opened/823408"
        "?RequestPosition=10"
    )
    assert ref == ArmtekReturnRef("823408", "10")
    with pytest.raises(ArmtekPortalError):
        parse_armtek_return_url(
            "https://example.com/returns-management/opened/823408"
            "?RequestPosition=10"
        )


def test_build_armtek_snapshot_normalizes_fields():
    snapshot = build_armtek_snapshot(
        _armtek_payload(),
        supplier_id="SUPPLIER-1",
    )

    assert snapshot["external_id"] == "823408:10"
    assert snapshot["state"] == "pending"
    assert snapshot["oem_number"] == "14775PCX000"
    assert snapshot["quantity"] == 1
    assert snapshot["price"] == 479.0
    assert snapshot["supplier_id"] == "SUPPLIER-1"
    assert "accessToken" not in snapshot


@pytest.mark.asyncio
async def test_armtek_client_uses_login_and_returns_contract():
    requests = []

    def handler(request):
        requests.append(request)
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(
                200,
                json={"data": {"accessToken": "token", "refreshToken": "r"}},
            )
        if request.url.path.endswith("/auth/profile"):
            return httpx.Response(
                200,
                json={"data": {"SupplierData": [{"Supplier": "SUP-1"}]}},
            )
        if request.url.path.endswith("/returns/list"):
            return httpx.Response(
                200,
                json={"data": {"items": [_armtek_payload()]}},
            )
        raise AssertionError(f"unexpected request: {request.url}")

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler),
    ) as http_client:
        client = ArmtekPortalClient(
            config=ArmtekPortalConfig(
                login="user@example.com",
                password="secret",
                auth_token="test-auth-token",
            ),
            client=http_client,
        )
        supplier_id = await client.resolve_supplier_id()
        rows = await client.list_open_returns(supplier_id)

    assert supplier_id == "SUP-1"
    assert len(rows) == 1
    login_request = requests[0]
    assert login_request.headers["x-auth-system"]
    list_request = requests[-1]
    assert list_request.headers["authorization"] == "Bearer token"
    assert json.loads(list_request.read()) == {
        "Supplier": "SUP-1",
        "Opened": True,
        "Status": "awaiting_supplier_decision",
    }


class _FakeArmtekClient:
    def __init__(self, payloads):
        self.payloads = list(payloads)
        self.submissions = []

    async def resolve_supplier_id(self):
        return "SUP-1"

    async def list_open_returns(self, _supplier_id):
        return [_armtek_payload()]

    async def get_return(self, _ref):
        return self.payloads.pop(0)

    async def submit_decision(self, ref, *, decision, comment=None):
        self.submissions.append((ref, decision, comment))
        return {"data": True}


@pytest.mark.asyncio
async def test_sync_armtek_returns_is_idempotent(
    test_session: AsyncSession,
):
    first_client = _FakeArmtekClient([_armtek_payload()])
    first = await sync_armtek_open_returns(
        test_session,
        customer_id=None,
        client=first_client,
    )
    second_client = _FakeArmtekClient([_armtek_payload()])
    second = await sync_armtek_open_returns(
        test_session,
        customer_id=None,
        client=second_client,
    )

    assert first["created"] == 1
    assert second["created"] == 0
    assert second["updated"] == 1
    rows = (
        await test_session.execute(
            select(Reclamation).where(
                Reclamation.source_link.like(
                    "%/returns-management/opened/823408%"
                )
            )
        )
    ).scalars().all()
    assert len(rows) == 1
    assert rows[0].items[0].oem_number == "14775PCX000"
    assert rows[0].extracted_data["armtek"]["external_id"] == "823408:10"


@pytest.mark.asyncio
async def test_send_armtek_decision_verifies_result(
    test_session: AsyncSession,
):
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.LINK,
        status=RECLAMATION_STATUS.APPROVED,
        resolution="approved",
        source_link=(
            "https://srm.armtek.ru/returns-management/opened/823408"
            "?RequestPosition=10"
        ),
        items=[
            ReclamationItem(
                oem_number="14775-PCX-000",
                brand_name="HONDA",
                quantity=1,
            )
        ],
    )
    test_session.add(reclamation)
    await test_session.commit()
    client = _FakeArmtekClient(
        [_armtek_payload(), _armtek_payload(state="approved")]
    )

    _, snapshot, already_sent = await send_armtek_decision(
        test_session,
        reclamation_id=reclamation.id,
        user_id=7,
        client=client,
    )

    assert already_sent is False
    assert snapshot["state"] == "approved"
    assert client.submissions[0][1] == "approved"
    assert client.submissions[0][2] is None
    await test_session.refresh(reclamation)
    assert reclamation.extracted_data["armtek"]["sent_by_user_id"] == 7


@pytest.mark.asyncio
async def test_armtek_client_reject_payload_requires_comment():
    requests = []

    def handler(request):
        requests.append(request)
        return httpx.Response(200, json={"data": True})

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler),
    ) as http_client:
        client = ArmtekPortalClient(
            config=ArmtekPortalConfig(
                login="user@example.com",
                password="secret",
                supplier_id="SUP-1",
            ),
            client=http_client,
        )
        client._access_token = "token"
        with pytest.raises(ArmtekPortalError, match="комментарий"):
            await client.submit_decision(
                ArmtekReturnRef("823408", "10"),
                decision="rejected",
            )
        await client.submit_decision(
            ArmtekReturnRef("823408", "10"),
            decision="approved",
        )

    body = json.loads(requests[0].read())
    assert body["Data"][0]["StatusName"] == ARMTEK_APPROVED_STATUS


def _froza_payload(*, state="pending", quantity=1, oem="14775PCX000"):
    return {
        "id": 824111,
        "order": {
            "quantity": quantity,
            "price": 479,
            "detail": {
                "num": oem,
                "makeName": "HONDA",
                "description": "Трубка вентиляции",
            },
            "invoice": {
                "number": "3230",
                "date": "2026-07-20T00:00:00+03:00",
            },
        },
        "quantity": quantity,
        "waitingResponse": state == "pending",
        "archived": state == "archived",
        "isSupplierAgreedReturn": state == "approved",
        "isSupplierRejectedReturn": state == "rejected",
        "isFullReturnAgree": False,
        "messages": [{"text": "Отказ клиента"}],
    }


def test_parse_froza_question_url_accepts_only_expected_form():
    ref = parse_froza_question_url(
        "https://froza.ru/supplier/one-question/"
        "?token=0123456789abcdef0123456789abcdef&id=824111"
    )

    assert ref.question_id == 824111
    assert ref.token == "0123456789abcdef0123456789abcdef"

    encoded_ref = parse_froza_question_url(
        "https://froza.ru/supplier/one-question/"
        "?token=0123456789abcdef0123456789abcdef&amp;id=824111"
    )
    assert encoded_ref == ref

    with pytest.raises(FrozaPortalError):
        parse_froza_question_url(
            "https://example.com/supplier/one-question/"
            "?token=0123456789abcdef0123456789abcdef&id=824111"
        )


def test_build_froza_snapshot_does_not_include_token():
    snapshot = build_froza_snapshot(_froza_payload())

    assert snapshot["question_id"] == 824111
    assert snapshot["state"] == "pending"
    assert snapshot["oem_number"] == "14775PCX000"
    assert "token" not in snapshot


@pytest.mark.asyncio
async def test_froza_client_uses_expected_accept_contract():
    requests = []

    def handler(request):
        requests.append(request)
        return httpx.Response(200, json={"success": True})

    async with httpx.AsyncClient(
        base_url="https://froza.ru",
        transport=httpx.MockTransport(handler),
    ) as http_client:
        client = FrozaPortalClient(client=http_client)
        ref = parse_froza_question_url(
            "https://froza.ru/supplier/one-question/"
            "?token=0123456789abcdef0123456789abcdef&id=824111"
        )
        await client.submit_decision(ref, decision="approved")

    assert requests[0].method == "POST"
    assert requests[0].url.path.endswith("/824111")
    assert json.loads(requests[0].read()) == {"maxRedirects": 0}


class _FakeFrozaClient:
    def __init__(self, payloads):
        self.payloads = list(payloads)
        self.submissions = []

    async def get_question(self, _ref):
        return self.payloads.pop(0)

    async def submit_decision(self, _ref, *, decision, comment=None):
        self.submissions.append((decision, comment))
        return {"success": True}


@pytest.mark.asyncio
async def test_send_froza_decision_verifies_and_records_result(
    test_session: AsyncSession,
):
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.LINK,
        status=RECLAMATION_STATUS.APPROVED,
        resolution="approved",
        source_link=(
            "https://froza.ru/supplier/one-question/"
            "?token=0123456789abcdef0123456789abcdef&id=824111"
        ),
        items=[
            ReclamationItem(
                oem_number="14775-PCX-000",
                brand_name="HONDA",
                quantity=1,
            )
        ],
    )
    test_session.add(reclamation)
    await test_session.commit()
    fake_client = _FakeFrozaClient(
        [_froza_payload(), _froza_payload(state="approved")]
    )

    _, snapshot, already_sent = await send_froza_decision(
        test_session,
        reclamation_id=reclamation.id,
        user_id=7,
        client=fake_client,
    )

    assert already_sent is False
    assert snapshot["state"] == "approved"
    assert fake_client.submissions == [("approved", None)]
    await test_session.refresh(reclamation)
    assert reclamation.extracted_data["froza"]["state"] == "approved"
    assert reclamation.extracted_data["froza"]["sent_by_user_id"] == 7
    assert "token" not in reclamation.extracted_data["froza"]


@pytest.mark.asyncio
async def test_send_froza_decision_blocks_quantity_mismatch(
    test_session: AsyncSession,
):
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.LINK,
        status=RECLAMATION_STATUS.APPROVED,
        resolution="approved",
        source_link=(
            "https://froza.ru/supplier/one-question/"
            "?token=0123456789abcdef0123456789abcdef&id=824111"
        ),
        items=[
            ReclamationItem(
                oem_number="14775PCX000",
                brand_name="HONDA",
                quantity=1,
            )
        ],
    )
    test_session.add(reclamation)
    await test_session.commit()
    fake_client = _FakeFrozaClient([_froza_payload(quantity=12)])

    with pytest.raises(FrozaPortalError, match="Количество"):
        await send_froza_decision(
            test_session,
            reclamation_id=reclamation.id,
            user_id=7,
            client=fake_client,
        )
    assert fake_client.submissions == []


@pytest.mark.asyncio
async def test_send_froza_decision_repairs_default_quantity_from_email(
    test_session: AsyncSession,
):
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.APPROVED,
        resolution="approved",
        email_body=(
            "Товар: РЕЗИНКА ГЛУШИТЕЛЯ\n"
            "Артикул: DZ1200015K00\n"
            "Производитель: DragonZap\n"
            "Количество: 4\n"
        ),
        source_link=(
            "https://froza.ru/supplier/one-question/"
            "?token=0123456789abcdef0123456789abcdef&id=827199"
        ),
        items=[
            ReclamationItem(
                oem_number="DZ1200015K00",
                brand_name="DragonZap",
                quantity=1,
            )
        ],
    )
    test_session.add(reclamation)
    await test_session.commit()
    fake_client = _FakeFrozaClient(
        [
            _froza_payload(quantity=4, oem="DZ1200015K00"),
            _froza_payload(
                state="approved",
                quantity=4,
                oem="DZ1200015K00",
            ),
        ]
    )

    _, snapshot, already_sent = await send_froza_decision(
        test_session,
        reclamation_id=reclamation.id,
        user_id=7,
        client=fake_client,
    )

    assert already_sent is False
    assert snapshot["state"] == "approved"
    assert fake_client.submissions == [("approved", None)]
    await test_session.refresh(reclamation, attribute_names=["items"])
    assert reclamation.items[0].quantity == 4


@pytest.mark.asyncio
async def test_customer_email_reply_is_blocked_for_froza(
    test_session: AsyncSession,
):
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.LINK,
        status=RECLAMATION_STATUS.CHECKED,
        sender_email="postvozvrat@froza.ru",
        source_link=(
            "https://froza.ru/supplier/one-question/"
            "?token=c88da2a1924bd3661ba4fda977ca0e52&id=823408"
        ),
    )
    test_session.add(reclamation)
    await test_session.commit()

    with pytest.raises(ValueError, match="через портал"):
        await enqueue_customer_reply(
            test_session,
            reclamation_id=reclamation.id,
            body_text="Согласовано",
        )


def test_classify_reclamation_type():
    assert classify_reclamation_type("товар с браком, течёт") == "defect"
    assert (
        classify_reclamation_type("клиент отказался, не подошла деталь")
        == "customer_refusal"
    )
    assert classify_reclamation_type("Причина возврата: Пересорт") == (
        "mis_sort"
    )
    assert classify_reclamation_type("Неверное вложение") == "mis_sort"
    assert classify_reclamation_type("просто вопрос") is None


def test_extract_fields_doc_number_and_date():
    subject = "Возврат по документу УТ-1042"
    body = "Отгрузка № УТ-1042 от 15.06.2026, деталь не подошла клиенту."
    fields = extract_fields(subject, body)
    assert fields["document_number"] == "УТ-1042"
    assert fields["document_date"] == date(2026, 6, 15).isoformat()
    assert fields["reclamation_type"] == "customer_refusal"


def test_extract_fields_defect_type():
    fields = extract_fields("Рекламация", "Насос гудит, явный брак")
    assert fields["reclamation_type"] == "defect"


def test_classify_attachment_kind():
    assert classify_attachment_kind("заказ-наряд снятие.pdf") == (
        "removal_order"
    )
    assert classify_attachment_kind("установка_н123.pdf") == (
        "installation_order"
    )
    assert classify_attachment_kind("Дефектовка.docx") == "defect_report"
    assert classify_attachment_kind("photo_1.jpg") == "photo"
    assert classify_attachment_kind("письмо.txt") == "other"


class _FakeSheet:
    def __init__(self, values):
        self._values = values
        self.nrows = max(row for row, _ in values) + 1
        self.ncols = max(col for _, col in values) + 1

    def cell_value(self, row, col):
        return self._values.get((row, col), "")


def test_parse_torg2_sheet_extracts_document_item_and_reason():
    sheet = _FakeSheet(
        {
            (1, 80): "Унифицированная форма № ТОРГ-2",
            (25, 37): "УПД №2801 от 25.06.26",
            (106, 4): "Товар (наименование)",
            (110, 4): (
                "14775PCX000 HONDA 14775PCX000 HONDA "
                "Седло пружины клапана HONDA"
            ),
            (112, 4): "Фактически оказалось",
            (116, 4): "14775PCX000",
            (116, 17): "8",
            (116, 24): "479.00",
            (116, 32): "3832.00",
            (136, 0): "Подробное описание дефектов",
            (138, 0): "14775PCX000 - Отказ клиента.",
            (140, 0): "Заключение комиссии",
        }
    )

    parsed = parse_torg2_sheet(sheet)

    assert parsed == {
        "parser": "torg2_xls",
        "document_number": "2801",
        "document_date": "2026-06-25",
        "original_document_number": "2801",
        "original_document_date": "2026-06-25",
        "external_document_number": None,
        "external_document_date": None,
        "reason": "Отказ клиента",
        "items": [
            {
                "oem_number": "14775PCX000",
                "reason": "Отказ клиента",
                "quantity": 8,
                "unit_price": 479.0,
                "line_sum": 3832.0,
                "brand_name": "HONDA",
                "autopart_name": "Седло пружины клапана HONDA",
            }
        ],
    }


def test_parse_torg2_sheet_extracts_return_table_and_act_basis():
    sheet = _FakeSheet(
        {
            (0, 80): "Унифицированная форма № ТОРГ-2",
            (3, 8): "А К Т (ТОРГ-2)",
            (3, 29): 866018.0,
            (3, 50): "31.07.2026",
            (11, 1): "Товарная накладная",
            (11, 25): "3441 от 27 июля 2026 г.",
            (19, 1): "Товар (наименование)",
            (19, 17): "Артикул",
            (19, 53): "Возврат",
            (23, 1): "371205X00A NISSAN Болт крепления",
            (23, 17): "371205X00A",
            (23, 25): 1.0,
            (23, 32): 77.0,
            (23, 53): 1.0,
            (23, 60): 77.0,
            (27, 1): "Причина возврата:",
            (27, 17): "Отказ поставщика",
            (28, 1): "Заключение комиссии",
        }
    )

    parsed = parse_torg2_sheet(sheet)

    assert parsed is not None
    assert parsed["document_number"] == "3441"
    assert parsed["document_date"] == "2026-07-27"
    assert parsed["external_document_number"] == "866018"
    assert parsed["external_document_date"] == "2026-07-31"
    assert parsed["reason"] == "Отказ поставщика"
    assert parsed["items"] == [
        {
            "oem_number": "371205X00A",
            "reason": "Отказ поставщика",
            "quantity": 1,
            "unit_price": 77.0,
            "line_sum": 77.0,
            "total_with_vat": "77.00",
            "brand_name": "NISSAN",
            "autopart_name": "Болт крепления",
        }
    ]


def test_parse_customer_return_upd_xlsx_extracts_source_and_vat_22():
    workbook = Workbook()
    sheet = workbook.active
    sheet["A1"] = "Универсальный передаточный документ"
    sheet["A2"] = "Счет-фактура №"
    sheet["B2"] = "КП0011666"
    sheet["C2"] = "от"
    sheet["D2"] = "31 июля 2026"
    sheet["A3"] = "Статус:"
    sheet["B3"] = 2
    sheet["A4"] = "Продавец"
    sheet["B4"] = 'ООО "КОСМОПАРТ"'
    sheet["A5"] = "Покупатель"
    sheet["B5"] = 'ООО "АВТОПАРТС"'
    sheet["A6"] = "Основание передачи"
    sheet["B6"] = "Возврат по счету-фактуре № 3194 от 16.07.2026"
    sheet["A8"] = "№ п/п"
    sheet.cell(11, 1, 1)
    sheet.cell(11, 3, "3800001")
    sheet.cell(11, 9, "Болт крепления | LEMFORDER | 3800001")
    sheet.cell(11, 39, 2)
    sheet.cell(11, 42, 1959.02)
    sheet.cell(11, 46, 3918.03)
    sheet.cell(11, 53, "22%")
    sheet.cell(11, 57, 861.97)
    sheet.cell(11, 60, 4780)
    sheet.cell(11, 64, "156")
    sheet.cell(11, 67, "КИТАЙ")
    sheet.cell(11, 69, "10216170/070120/0002198")
    payload = BytesIO()
    workbook.save(payload)

    parsed = parse_customer_return_upd_xlsx(payload.getvalue())

    assert parsed is not None
    assert parsed["document_number"] == "КП0011666"
    assert parsed["document_date"] == "2026-07-31"
    assert parsed["original_document_number"] == "3194"
    assert parsed["original_document_date"] == "2026-07-16"
    assert parsed["document_status"] == 2
    assert parsed["items"] == [
        {
            "oem_number": "3800001",
            "brand_name": "LEMFORDER",
            "autopart_name": "Болт крепления",
            "quantity": 2,
            "unit_price_without_vat": "1959.02",
            "subtotal_without_vat": "3918.03",
            "vat_rate": "22",
            "vat_amount": "861.97",
            "total_with_vat": "4780.00",
            "country_code": "156",
            "country_name": "КИТАЙ",
            "gtd_number": "10216170/070120/0002198",
            "reason": "Возврат товара по документу клиента",
        }
    ]


@pytest.mark.asyncio
async def test_customer_return_document_creates_safe_deduplicated_ukd_draft(
    test_session: AsyncSession,
    created_customers,
    created_autopart,
):
    customer = created_customers[0]
    customer.inn = "7727444805"
    customer.kpp = "773101001"
    test_session.add(customer)
    shipment = ShipmentDocument(
        doc_number="3194",
        doc_date=datetime(2026, 7, 16, tzinfo=UTC),
        status=ShipmentDocumentStatus.POSTED,
        customer_id=customer.id,
    )
    test_session.add(shipment)
    await test_session.flush()
    shipment_item = ShipmentDocumentItem(
        document_id=shipment.id,
        autopart_id=created_autopart.id,
        quantity=5,
        price=244,
        vat_rate=22,
    )
    test_session.add(shipment_item)
    source_upd = DiadocOutgoingDocument(
        environment="production",
        from_box_id_guid="our-box",
        to_box_id_guid="customer-box",
        customer_id=customer.id,
        source_type="shipment_document",
        source_id=shipment.id,
        type_named_id="UniversalTransferDocument",
        file_name="upd.xml",
        document_number="3194",
        document_date=date(2026, 7, 16),
        local_file_path="uploads/diadoc_outgoing/upd.xml",
        is_draft=False,
        status="sent",
        message_id="message-upd-3194",
        entity_id="entity-upd-3194",
    )
    test_session.add(source_upd)
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.RECOGNIZED,
        customer_id=customer.id,
        sender_email="returns@cosmo.example",
    )
    test_session.add(reclamation)
    await test_session.flush()
    test_session.add(
        ReclamationItem(
            reclamation_id=reclamation.id,
            oem_number=created_autopart.oem_number,
            autopart_id=created_autopart.id,
            quantity=2,
        )
    )
    await test_session.flush()
    extraction = {
        "parser": "customer_return_upd_xlsx",
        "source_sha256": "a" * 64,
        "filename": "Возврат.xlsx",
        "document_number": "КП0011666",
        "document_date": "2026-07-31",
        "original_document_number": "3194",
        "original_document_date": "2026-07-16",
        "seller_inn": customer.inn,
        "seller_kpp": customer.kpp,
        "items": [
            {
                "oem_number": created_autopart.oem_number,
                "brand_name": created_autopart.brand.name,
                "autopart_name": created_autopart.name,
                "quantity": 2,
                "vat_rate": "22.00",
                "total_with_vat": "488.00",
            }
        ],
    }

    draft = await create_customer_return_draft_from_reclamation(
        test_session,
        reclamation=reclamation,
        extraction=extraction,
    )
    assert draft is not None
    assert draft.shipment_document_id == shipment.id
    assert draft.source_diadoc_outgoing_document_id == source_upd.id
    assert draft.status == ReturnDocumentStatus.CREATED
    assert len(draft.items) == 1
    draft.status = ReturnDocumentStatus.CONFIRMED
    test_session.add(draft)
    await test_session.flush()

    status = await build_customer_return_draft_status(
        test_session,
        return_id=draft.id,
    )
    assert status["ready_to_issue"] is True
    assert status["source_basis_verified"] is True
    assert status["items"][0]["quantity_before"] == 5
    assert status["items"][0]["quantity_after"] == 3
    assert status["items"][0]["vat_rate"] == "22.00"

    duplicate_reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.RECOGNIZED,
        customer_id=customer.id,
        sender_email="returns@cosmo.example",
    )
    test_session.add(duplicate_reclamation)
    await test_session.flush()
    duplicate = await create_customer_return_draft_from_reclamation(
        test_session,
        reclamation=duplicate_reclamation,
        extraction=extraction,
    )
    assert duplicate is not None
    assert duplicate.id == draft.id
    assert duplicate_reclamation.return_from_customer_id == draft.id


@pytest.mark.asyncio
async def test_customer_return_source_must_match_transfer_basis_exactly(
    test_session: AsyncSession,
    created_customers,
    created_autopart,
):
    customer = created_customers[0]
    customer.inn = "7727444805"
    customer.kpp = "773101001"
    test_session.add(customer)
    wrong_shipment = ShipmentDocument(
        doc_number="3194",
        doc_date=datetime(2026, 7, 17, tzinfo=UTC),
        status=ShipmentDocumentStatus.POSTED,
        customer_id=customer.id,
    )
    test_session.add(wrong_shipment)
    await test_session.flush()
    test_session.add(
        ShipmentDocumentItem(
            document_id=wrong_shipment.id,
            autopart_id=created_autopart.id,
            quantity=5,
            price=244,
            vat_rate=22,
        )
    )
    wrong_upd = DiadocOutgoingDocument(
        environment="production",
        from_box_id_guid="our-box",
        to_box_id_guid="customer-box",
        customer_id=customer.id,
        source_type="shipment_document",
        source_id=wrong_shipment.id,
        type_named_id="UniversalTransferDocument",
        file_name="wrong-upd.xml",
        document_number="3194",
        document_date=date(2026, 7, 17),
        local_file_path="uploads/diadoc_outgoing/wrong-upd.xml",
        is_draft=False,
        status="sent",
        message_id="message-wrong-upd",
        entity_id="entity-wrong-upd",
    )
    test_session.add(wrong_upd)
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.RECOGNIZED,
        customer_id=customer.id,
        sender_email="returns@cosmo.example",
    )
    test_session.add(reclamation)
    await test_session.flush()

    draft = await create_customer_return_draft_from_reclamation(
        test_session,
        reclamation=reclamation,
        extraction={
            "parser": "customer_return_upd_xlsx",
            "source_sha256": "b" * 64,
            "document_number": "КП0011666",
            "document_date": "2026-07-31",
            "original_document_number": "3194",
            "original_document_date": "2026-07-16",
            "seller_inn": customer.inn,
            "seller_kpp": customer.kpp,
            "items": [
                {
                    "oem_number": created_autopart.oem_number,
                    "quantity": 2,
                    "vat_rate": "22.00",
                    "total_with_vat": "488.00",
                }
            ],
        },
    )

    assert draft is not None
    assert draft.source_document_number == "3194"
    assert draft.source_document_date == date(2026, 7, 16)
    assert draft.shipment_document_id is None
    assert draft.source_diadoc_outgoing_document_id is None
    status = await build_customer_return_draft_status(
        test_session,
        return_id=draft.id,
    )
    assert status["source_basis_verified"] is False
    with pytest.raises(ValueError, match="не совпадает с основанием передачи"):
        await link_customer_return_source(
            test_session,
            return_id=draft.id,
            shipment_document_id=wrong_shipment.id,
            source_diadoc_outgoing_document_id=wrong_upd.id,
        )


@pytest.mark.asyncio
async def test_torg2_creates_safe_customer_return_draft(
    test_session: AsyncSession,
    created_customers,
):
    customer = created_customers[0]
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.RECOGNIZED,
        customer_id=customer.id,
        sender_email="returns@stparts.example",
    )
    test_session.add(reclamation)
    await test_session.flush()

    draft = await create_customer_return_draft_from_reclamation(
        test_session,
        reclamation=reclamation,
        extraction={
            "parser": "torg2_xls",
            "source_sha256": "c" * 64,
            "filename": "return-act.xls",
            "original_document_number": "3441",
            "original_document_date": "2026-07-27",
            "external_document_number": "866018",
            "external_document_date": "2026-07-31",
            "reason": "Отказ поставщика",
            "items": [
                {
                    "oem_number": "371205X00A",
                    "brand_name": "NISSAN",
                    "autopart_name": "Болт крепления",
                    "quantity": 1,
                    "unit_price": 77,
                    "total_with_vat": "77.00",
                }
            ],
        },
    )

    assert draft is not None
    assert draft.source_kind == "torg2_xls"
    assert draft.source_document_number == "3441"
    assert draft.source_document_date == date(2026, 7, 27)
    assert draft.external_document_number == "866018"
    assert draft.external_document_date == date(2026, 7, 31)
    assert draft.shipment_document_id is None
    assert len(draft.items) == 1
    assert draft.items[0].oem_number == "371205X00A"
    assert draft.items[0].price == 77


def test_approved_reply_uses_customer_facing_return_instructions():
    reclamation = SimpleNamespace(
        id=15,
        email_subject="Возврат детали",
        stated_document_number="123984",
        stated_document_date=date(2026, 7, 7),
        resolution_comment="Внутренняя причина не должна попасть клиенту",
        items=[
            SimpleNamespace(
                brand_name="HONDA",
                oem_number="14775PCX000",
                autopart_name="Трубка вентиляции",
                quantity=1,
            )
        ],
    )

    subject, body = build_customer_reply_template(reclamation, "approved")

    assert subject == "Re: Возврат детали"
    assert "Возврат по вашей рекламации по документу 123984" in body
    assert "от 07.07.2026 согласован" in body
    assert "Позиции к возврату:" in body
    assert "HONDA 14775PCX000 — 1 шт." in body
    assert "передать товар нашему водителю" in body
    assert "Комментарий:" not in body
    assert reclamation.resolution_comment not in body


def test_rejected_reply_includes_customer_facing_reason():
    reclamation = SimpleNamespace(
        id=16,
        email_subject="Возврат детали",
        stated_document_number=None,
        stated_document_date=None,
        resolution_comment="Истёк установленный срок возврата",
        items=[
            SimpleNamespace(
                brand_name="TOYOTA",
                oem_number="9031362001",
                autopart_name="Сальник",
                quantity=1,
            )
        ],
    )

    subject, body = build_customer_reply_template(reclamation, "rejected")

    assert subject == "Re: Возврат детали"
    assert "согласовать возврат" in body
    assert "Причина отказа: Истёк установленный срок возврата." in body
    assert "TOYOTA 9031362001 — 1 шт." in body


def test_request_documents_reply_includes_required_service_documents():
    reclamation = SimpleNamespace(
        id=17,
        email_subject="Рекламация по браку",
        stated_document_number="551",
        stated_document_date=date(2026, 7, 20),
        resolution_comment=None,
        check_result={
            "documents": {
                "missing_labels": [
                    "Заказ-наряд на установку",
                    "Дефектовка",
                ]
            }
        },
        items=[
            SimpleNamespace(
                brand_name="TOYOTA",
                oem_number="9031362001",
                autopart_name="Сальник",
                quantity=1,
            )
        ],
    )

    _, body = build_customer_reply_template(
        reclamation,
        "request_documents",
    )

    assert "Заказ-наряд на установку" in body
    assert "Заказ-наряд на снятие" in body
    assert "Акт дефектовки" in body
    assert "После получения документов" in body


def test_shortage_reply_contains_confirmation_and_apology():
    reclamation = SimpleNamespace(
        id=18,
        email_subject="Недовоз",
        stated_document_number="3391",
        stated_document_date=date(2026, 7, 24),
        resolution_comment=None,
        items=[
            SimpleNamespace(
                brand_name="SUZUKI",
                oem_number="1113986500",
                autopart_name="Втулка",
                quantity=1,
            )
        ],
    )

    _, body = build_customer_reply_template(
        reclamation,
        "shortage_confirmed",
    )

    assert "Недовоз по документу 3391 от 24.07.2026 подтверждаем" in body
    assert "SUZUKI 1113986500 — 1 шт." in body
    assert "Приносим извинения" in body


@pytest.mark.asyncio
async def test_shortage_assignment_notifies_and_confirmation_is_audited(
    test_session: AsyncSession,
):
    customer = Customer(name="Клиент недовоза")
    reviewer = User(
        name="Сотрудник склада",
        email="warehouse@example.com",
        password_hash="not-used",
        role=UserRole.MANAGER,
        status=UserStatus.ACTIVE,
    )
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.CHECKED,
        reclamation_type="shortage",
        customer=customer,
        sender_email="customer@example.com",
        stated_document_number="3391",
        items=[
            ReclamationItem(
                oem_number="1113986500",
                brand_name="SUZUKI",
                quantity=1,
            )
        ],
    )
    test_session.add_all([customer, reviewer, reclamation])
    await test_session.commit()

    await assign_shortage_reviewer(
        test_session,
        reclamation_id=reclamation.id,
        user_id=reviewer.id,
    )
    notification = (
        await test_session.execute(
            select(AppNotification).where(
                AppNotification.user_id == reviewer.id
            )
        )
    ).scalar_one()
    assert reclamation.shortage_status == "pending_confirmation"
    assert notification.link == f"/reclamations?openId={reclamation.id}"
    assert notification.payload["notification_type"] == (
        "reclamation_shortage"
    )
    assert notification.payload["customer_name"] == "Клиент недовоза"
    assert notification.payload["items"][0]["oem_number"] == "1113986500"

    await postpone_shortage_review(
        test_session,
        reclamation_id=reclamation.id,
        minutes=15,
        user_id=reviewer.id,
    )
    reminder = (
        await test_session.execute(
            select(AppNotification)
            .where(AppNotification.user_id == reviewer.id)
            .order_by(AppNotification.id.desc())
        )
    ).scalars().first()
    assert reminder.available_at is not None
    assert reminder.payload["reclamation_id"] == reclamation.id
    assert reclamation.shortage_snoozed_until == reminder.available_at

    await confirm_shortage(
        test_session,
        reclamation_id=reclamation.id,
        confirmed=True,
        comment="Позиции не было в коробке",
        user_id=reviewer.id,
    )

    assert reclamation.shortage_status == "confirmed"
    assert reclamation.shortage_confirmed_by_user_id == reviewer.id
    assert reclamation.shortage_comment == "Позиции не было в коробке"
    assert reclamation.resolution == "approved"
    assert reclamation.status == RECLAMATION_STATUS.APPROVED


@pytest.mark.asyncio
async def test_reclamation_check_resolves_supplier_from_customer_order(
    test_session: AsyncSession,
):
    order_day = now_moscow().date() - timedelta(days=5)
    customer = Customer(name="Клиент с транзитным заказом")
    provider = Provider(
        name="Поставщик заказа",
        return_allowed=True,
        return_window_days=30,
    )
    order = CustomerOrder(
        customer=customer,
        order_number="ORD-77",
        order_date=order_day,
        received_at=datetime(
            order_day.year,
            order_day.month,
            order_day.day,
            9,
            0,
            tzinfo=UTC,
        ),
        items=[
            CustomerOrderItem(
                oem="1113986500",
                brand="SUZUKI",
                requested_qty=2,
                ship_qty=1,
                supplier=provider,
            )
        ],
    )
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.RECOGNIZED,
        reclamation_type="customer_refusal",
        customer=customer,
        items=[
            ReclamationItem(
                oem_number="1113986500",
                brand_name="SUZUKI",
                autopart_name="Втулка",
                quantity=1,
            )
        ],
    )
    test_session.add_all([customer, provider, order, reclamation])
    await test_session.commit()

    await run_reclamation_check(
        test_session,
        reclamation_id=reclamation.id,
    )

    item = reclamation.items[0]
    checked_item = reclamation.check_result["items"][0]
    assert checked_item["supplier_id"] == provider.id
    assert checked_item["supplier_name"] == "Поставщик заказа"
    assert checked_item["supplier_source"] == "customer_order"
    assert checked_item["customer_order_date"] == order_day.isoformat()
    assert checked_item["verdict"] == "approve"
    assert checked_item["supplier_action"] == "request_supplier"
    assert reclamation.check_result["recommendation_code"] == "approve"
    assert (
        reclamation.check_result["supplier_action_code"]
        == "request_supplier"
    )
    assert item.source_provider_id == provider.id
    assert str(getattr(item.item_source, "value", item.item_source)) == (
        "supplier_transit"
    )

    provider.return_allowed = False
    reclamation.status = RECLAMATION_STATUS.WAITING_SUPPLIER
    await test_session.commit()
    await run_reclamation_check(
        test_session,
        reclamation_id=reclamation.id,
    )

    assert reclamation.check_result["recommendation_code"] == "approve"
    assert reclamation.check_result["supplier_action_code"] == "unavailable"
    assert reclamation.status == RECLAMATION_STATUS.CHECKED
    assert reclamation.check_result["items"][0]["verdict"] == "approve"
    assert (
        reclamation.check_result["items"][0]["supplier_action"]
        == "unavailable"
    )


@pytest.mark.asyncio
async def test_reclamation_check_exposes_supplier_receipt_document(
    test_session: AsyncSession,
    created_autopart: AutoPart,
):
    customer = Customer(name="Клиент документа поставки")
    provider = Provider(
        name="Поставщик документа",
        return_allowed=True,
        return_window_days=30,
    )
    test_session.add_all([customer, provider])
    await test_session.flush()
    receipt = SupplierReceipt(
        provider_id=provider.id,
        document_number="УПД-777",
        document_date=date(2026, 7, 22),
    )
    test_session.add(receipt)
    await test_session.flush()
    stock_lot = StockLot(
        autopart_id=created_autopart.id,
        source_type=LotSourceType.RECEIPT,
        initial_quantity=1,
        remaining_quantity=0,
        source_receipt_id=receipt.id,
    )
    shipment = ShipmentDocument(
        doc_number="РН-100",
        doc_date=datetime(2026, 7, 24, 12, 0, tzinfo=UTC),
        status=ShipmentDocumentStatus.POSTED,
        customer_id=customer.id,
    )
    test_session.add_all([stock_lot, shipment])
    await test_session.flush()
    shipment_item = ShipmentDocumentItem(
        document_id=shipment.id,
        autopart_id=created_autopart.id,
        quantity=1,
    )
    test_session.add(shipment_item)
    await test_session.flush()
    test_session.add(
        ShipmentDocumentItemLotAllocation(
            shipment_document_item_id=shipment_item.id,
            stock_lot_id=stock_lot.id,
            provider_id=provider.id,
            quantity=1,
        )
    )
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.RECOGNIZED,
        reclamation_type="customer_refusal",
        customer_id=customer.id,
        items=[
            ReclamationItem(
                autopart_id=created_autopart.id,
                oem_number=created_autopart.oem_number,
                brand_name="TEST",
                quantity=1,
                item_source=RECLAMATION_ITEM_SOURCE.SUPPLIER_TRANSIT,
            )
        ],
    )
    test_session.add(reclamation)
    await test_session.commit()

    await run_reclamation_check(
        test_session,
        reclamation_id=reclamation.id,
    )

    checked_item = reclamation.check_result["items"][0]
    assert checked_item["supplier_id"] == provider.id
    assert checked_item["supplier_document_number"] == "УПД-777"
    assert checked_item["supplier_document_date"] == "2026-07-22"


@pytest.mark.asyncio
async def test_supplier_return_request_contains_order_context_and_defect_files(
    test_session: AsyncSession,
    tmp_path,
):
    provider = Provider(
        name="Поставщик возврата",
        return_request_email="returns@supplier.example",
    )
    customer = Customer(name="Клиент возврата")
    evidence_path = tmp_path / "defect.pdf"
    evidence_path.write_bytes(b"defect")
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.CHECKED,
        reclamation_type="defect",
        customer=customer,
        stated_document_number="DOC-15",
        stated_document_date=date(2026, 7, 25),
        stated_reason="Брак: течь детали",
        items=[
            ReclamationItem(
                oem_number="19501R6FG00",
                brand_name="HONDA",
                autopart_name="Патрубок",
                quantity=2,
                reason="Течь детали",
                item_source=RECLAMATION_ITEM_SOURCE.SUPPLIER_TRANSIT,
                source_provider_id=provider.id,
            ),
            ReclamationItem(
                oem_number="1575A082",
                brand_name="MITSUBISHI",
                autopart_name="Прокладка",
                quantity=3,
                item_source=RECLAMATION_ITEM_SOURCE.SUPPLIER_TRANSIT,
                source_provider_id=provider.id,
            ),
        ],
        attachments=[
            ReclamationAttachment(
                kind=RECLAMATION_ATTACHMENT_KIND.DEFECT_REPORT,
                file_name="defect.pdf",
                content_type="application/pdf",
                local_file_path=str(evidence_path),
                size_bytes=6,
            )
        ],
    )
    test_session.add_all([provider, customer])
    await test_session.flush()
    for item in reclamation.items:
        item.source_provider_id = provider.id
    test_session.add(reclamation)
    await test_session.commit()
    reclamation.check_result = {
        "items": [
            {
                "item_id": reclamation.items[0].id,
                "supplier_id": provider.id,
                "supplier_action": "request_supplier",
                "customer_order_number": "ORD-15",
                "customer_order_date": "2026-07-20",
                "supplier_document_number": "УПД-42",
                "supplier_document_date": "2026-07-18",
            },
            {
                "item_id": reclamation.items[1].id,
                "supplier_id": provider.id,
                "supplier_action": "request_supplier",
                "customer_order_number": "ORD-16",
                "customer_order_date": "2026-07-21",
                "supplier_document_number": None,
                "supplier_document_date": None,
            },
        ]
    }
    await test_session.commit()

    rows = await enqueue_supplier_request(
        test_session,
        reclamation_id=reclamation.id,
    )

    assert len(rows) == 1
    await test_session.refresh(reclamation)
    assert reclamation.status == RECLAMATION_STATUS.WAITING_SUPPLIER
    assert rows[0].to_email == "returns@supplier.example"
    assert "HONDA 19501R6FG00 — Патрубок; 2 шт." in rows[0].body_text
    assert (
        "документ поставки № УПД-42 от 18.07.2026"
        in rows[0].body_text
    )
    assert (
        "MITSUBISHI 1575A082 — Прокладка; 3 шт.; "
        "дата заказа 21.07.2026"
    ) in rows[0].body_text
    assert "Причина возврата: Течь детали." in rows[0].body_text
    assert "Клиент возврата" not in rows[0].body_text
    assert "Документ клиента" not in rows[0].body_text
    assert "DOC-15" not in rows[0].body_text
    assert "ORD-15" not in rows[0].body_text
    assert "ORD-16" not in rows[0].body_text
    assert (
        "Просим подтвердить возможность возврата."
        in rows[0].body_text
    )
    assert "условия передачи товара" not in rows[0].body_text
    assert rows[0].attachments[0]["file_name"] == "defect.pdf"

    for item in reclamation.items:
        item.reason = None
        test_session.add(item)
    reclamation.stated_reason = None
    test_session.add(reclamation)
    await test_session.commit()

    fallback_rows = await enqueue_supplier_request(
        test_session,
        reclamation_id=reclamation.id,
    )
    assert "Причина возврата: Отказ клиента." in fallback_rows[0].body_text


@pytest.mark.asyncio
async def test_waiting_supplier_tab_restores_status_from_existing_outbox(
    test_session: AsyncSession,
):
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.CHECKED,
        sender_email="customer@example.com",
    )
    test_session.add(reclamation)
    await test_session.flush()
    test_session.add(
        EmailOutbox(
            status=EMAIL_OUTBOX_STATUS.PENDING,
            from_email="returns@example.com",
            to_email="supplier@example.com",
            subject="Запрос возврата",
            source_type="reclamation_supplier",
            source_id=reclamation.id,
        )
    )
    await test_session.commit()

    rows = await list_reclamations(
        test_session,
        status=RECLAMATION_STATUS.WAITING_SUPPLIER,
    )

    await test_session.refresh(reclamation)
    assert reclamation.status == RECLAMATION_STATUS.WAITING_SUPPLIER
    assert [row["id"] for row in rows] == [reclamation.id]


@pytest.mark.asyncio
async def test_mark_sent_marks_source_email_answered_without_duplicate_retry(
    test_session: AsyncSession,
    monkeypatch,
):
    account = EmailAccount(
        name="Reclamations",
        email="reclamations@example.com",
        password="secret",
        imap_host="imap.example.com",
        imap_port=993,
        imap_folder="INBOX",
        purposes=["reclamation"],
        is_active=True,
    )
    test_session.add(account)
    await test_session.flush()
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.APPROVED,
        extracted_data={
            "mailbox": {
                "email_account_id": account.id,
                "folder": "INBOX",
                "uid": "12345",
            }
        },
    )
    test_session.add(reclamation)
    await test_session.flush()
    outbox = EmailOutbox(
        status=EMAIL_OUTBOX_STATUS.PENDING,
        from_email=account.email,
        to_email="customer@example.com",
        source_type="reclamation",
        source_id=reclamation.id,
    )
    test_session.add(outbox)
    await test_session.commit()
    flagged = {}

    def fake_flag(**kwargs):
        flagged.update(kwargs)

    monkeypatch.setattr(
        "dz_fastapi.services.email_outbox."
        "_flag_source_email_answered_sync",
        fake_flag,
    )

    await mark_outbox_sent(test_session, outbox_id=outbox.id)
    await test_session.refresh(reclamation)

    assert flagged["uid"] == "12345"
    assert flagged["folder"] == "INBOX"
    mailbox = reclamation.extracted_data["mailbox"]
    assert mailbox["answered_flag_status"] == "marked"
    assert mailbox["reply_outbox_id"] == outbox.id
    sent_event = (
        await test_session.execute(
            select(ReclamationEvent).where(
                ReclamationEvent.reclamation_id == reclamation.id,
                ReclamationEvent.event_type == "email_sent",
            )
        )
    ).scalar_one()
    assert sent_event.details["outbox_id"] == outbox.id

    await mark_outbox_error(
        test_session,
        outbox_id=outbox.id,
        error="HTTP response lost",
        retry=True,
    )
    await test_session.refresh(outbox)
    assert outbox.status == EMAIL_OUTBOX_STATUS.SENT


def test_source_email_is_marked_read_answered_and_flagged(monkeypatch):
    captured = {}

    class FakeFolder:
        def set(self, folder):
            captured["folder"] = folder

    class FakeMailbox:
        folder = FakeFolder()

        def login(self, email, password):
            captured["email"] = email
            captured["password"] = password
            return self

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def flag(self, uid, flags, value):
            captured["uid"] = uid
            captured["flags"] = flags
            captured["value"] = value

    monkeypatch.setattr(
        "dz_fastapi.services.email._create_mailbox",
        lambda host, port, ssl: FakeMailbox(),
    )

    _flag_source_email_answered_sync(
        host="imap.example.com",
        port=993,
        email="reclamations@example.com",
        password="secret",
        folder="INBOX",
        uid="12345",
    )

    assert captured["folder"] == "INBOX"
    assert captured["uid"] == "12345"
    assert captured["flags"] == [r"\Seen", r"\Answered", r"\Flagged"]
    assert captured["value"] is True


@pytest.mark.asyncio
async def test_resolve_and_reply_saves_decision_and_email_atomically(
    test_session: AsyncSession,
):
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.CHECKED,
        sender_email="returns@example.com",
        email_subject="Возврат детали",
        items=[
            ReclamationItem(
                oem_number="9031362001",
                brand_name="TOYOTA",
                quantity=1,
            )
        ],
    )
    test_session.add(reclamation)
    await test_session.commit()

    outbox = await apply_and_enqueue_customer_reply(
        test_session,
        reclamation_id=reclamation.id,
        action="rejected",
        resolution_comment="Товар утратил товарный вид",
        resolved_by_user_id=None,
    )

    await test_session.refresh(reclamation)
    assert reclamation.status == RECLAMATION_STATUS.REJECTED
    assert reclamation.resolution == "rejected"
    assert reclamation.resolution_comment == "Товар утратил товарный вид"
    assert outbox.to_email == "returns@example.com"
    assert "Причина отказа: Товар утратил товарный вид." in outbox.body_text


@pytest.mark.asyncio
async def test_resolve_and_reply_requires_rejection_reason(
    test_session: AsyncSession,
):
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.CHECKED,
        sender_email="returns@example.com",
    )
    test_session.add(reclamation)
    await test_session.commit()

    with pytest.raises(ValueError, match="обязательно укажите причину"):
        await apply_and_enqueue_customer_reply(
            test_session,
            reclamation_id=reclamation.id,
            action="rejected",
            resolution_comment="",
            resolved_by_user_id=None,
        )

    await test_session.refresh(reclamation)
    assert reclamation.resolution is None
    assert reclamation.status == RECLAMATION_STATUS.CHECKED


@pytest.mark.asyncio
async def test_apply_and_reply_requests_documents_atomically(
    test_session: AsyncSession,
):
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.CHECKED,
        sender_email="returns@example.com",
        email_subject="Рекламация по браку",
        check_result={
            "documents": {
                "missing_labels": [
                    "Заказ-наряд на снятие",
                    "Акт дефектовки",
                ]
            }
        },
        items=[
            ReclamationItem(
                oem_number="9031362001",
                brand_name="TOYOTA",
                quantity=1,
            )
        ],
    )
    test_session.add(reclamation)
    await test_session.commit()

    outbox = await apply_and_enqueue_customer_reply(
        test_session,
        reclamation_id=reclamation.id,
        action="request_documents",
        resolution_comment=None,
        resolved_by_user_id=None,
    )

    await test_session.refresh(reclamation)
    assert reclamation.status == RECLAMATION_STATUS.WAITING_DOCS
    assert reclamation.resolution is None
    assert "Заказ-наряд на снятие" in outbox.body_text
    assert "Акт дефектовки" in outbox.body_text


@pytest.mark.asyncio
async def test_ingest_reclamation_uses_structured_attachment_data(
    test_session: AsyncSession,
    monkeypatch,
):
    customer = Customer(
        name="Attachment reclamation customer",
        email_contact="returns@example.com",
        type_prices="Wholesale",
    )
    test_session.add(customer)
    await test_session.commit()

    monkeypatch.setattr(
        "dz_fastapi.services.reclamations.parse_reclamation_attachment",
        lambda _filename, _payload: {
            "parser": "torg2_xls",
            "document_number": "2801",
            "document_date": "2026-06-25",
            "reason": "Отказ клиента",
            "items": [
                {
                    "oem_number": "14775PCX000",
                    "brand_name": "HONDA",
                    "autopart_name": "Седло пружины клапана HONDA",
                    "quantity": 8,
                    "reason": "Отказ клиента",
                    "unit_price": 479.0,
                    "line_sum": 3832.0,
                }
            ],
        },
    )

    reclamation = await ingest_reclamation_email(
        test_session,
        ReclamationInboundEmail(
            from_="returns@example.com",
            subject="Акт расхождений",
            body_text=(
                "Просим рассмотреть возврат во вложении. "
                "Форма содержит служебную колонку Брак."
            ),
            message_id="<torg2-test@example.com>",
            attachments=[
                ReclamationInboundAttachment(
                    filename="akt00136.xls",
                    payload=b"test-xls",
                    content_type="application/vnd.ms-excel",
                )
            ],
        ),
    )

    assert reclamation is not None
    assert reclamation.customer_id == customer.id
    assert reclamation.stated_document_number == "2801"
    assert reclamation.stated_document_date == date(2026, 6, 25)
    assert reclamation.stated_reason == "Отказ клиента"
    assert reclamation.reclamation_type == "customer_refusal"
    assert len(reclamation.items) == 1
    assert reclamation.items[0].oem_number == "14775PCX000"
    assert reclamation.items[0].brand_name == "HONDA"
    assert reclamation.items[0].quantity == 8
    assert reclamation.items[0].reason == "Отказ клиента"


@pytest.mark.asyncio
async def test_recognize_prefers_saved_attachment_reason_over_email_text(
    test_session: AsyncSession,
):
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.RECOGNIZED,
        reclamation_type="defect",
        email_subject="Акт расхождений",
        email_body="В форме присутствует служебная колонка Брак.",
        stated_reason="Брак",
        items=[],
        extracted_data={
            "attachments": [
                {
                    "parser": "torg2_xls",
                    "reason": "Отказ клиента",
                    "items": [
                        {
                            "oem_number": "19115RGA000",
                            "reason": "Отказ клиента",
                            "quantity": 1,
                        }
                    ],
                }
            ]
        },
    )
    test_session.add(reclamation)
    await test_session.flush()

    await recognize_reclamation_items(test_session, reclamation)
    await test_session.commit()

    assert reclamation.stated_reason == "Отказ клиента"
    assert reclamation.reclamation_type == "customer_refusal"


@pytest.mark.asyncio
async def test_recheck_reparses_saved_torg2_and_creates_return_draft(
    test_session: AsyncSession,
    created_customers,
    monkeypatch,
    tmp_path,
):
    source_file = tmp_path / "return-act.xls"
    source_file.write_bytes(b"legacy-torg2")
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.RECOGNIZED,
        customer_id=created_customers[0].id,
        email_subject="Возврат готов к передаче",
        email_body="Документ возврата во вложении",
        extracted_data={
            "attachments": [
                {
                    "parser": "torg2_xls",
                    "filename": source_file.name,
                    "items": [],
                }
            ]
        },
        attachments=[
            ReclamationAttachment(
                kind=RECLAMATION_ATTACHMENT_KIND.OTHER,
                file_name=source_file.name,
                local_file_path=str(source_file),
                size_bytes=source_file.stat().st_size,
            )
        ],
    )
    test_session.add(reclamation)
    await test_session.commit()
    monkeypatch.setattr(
        "dz_fastapi.services.reclamations.parse_reclamation_attachment",
        lambda _filename, _payload: {
            "parser": "torg2_xls",
            "filename": source_file.name,
            "original_document_number": "3441",
            "original_document_date": "2026-07-27",
            "external_document_number": "866018",
            "external_document_date": "2026-07-31",
            "reason": "Отказ поставщика",
            "items": [
                {
                    "oem_number": "371205X00A",
                    "brand_name": "NISSAN",
                    "autopart_name": "Болт крепления",
                    "quantity": 1,
                    "unit_price": 77,
                    "total_with_vat": "77.00",
                    "reason": "Отказ поставщика",
                }
            ],
        },
    )

    created = await recognize_reclamation_items(test_session, reclamation)
    await test_session.commit()

    assert created == 1
    assert [item.oem_number for item in reclamation.items] == ["371205X00A"]
    assert reclamation.stated_reason == "Отказ поставщика"
    assert reclamation.return_from_customer_id is not None


@pytest.mark.asyncio
async def test_cleanup_removes_only_old_closed_reclamation_files(
    test_session: AsyncSession,
    monkeypatch,
    tmp_path,
):
    storage_root = tmp_path / "reclamation_attachments"
    closed_dir = storage_root / "closed"
    active_dir = storage_root / "active"
    closed_dir.mkdir(parents=True)
    active_dir.mkdir(parents=True)
    closed_file = closed_dir / "old-photo.jpg"
    active_file = active_dir / "active-photo.jpg"
    closed_file.write_bytes(b"old")
    active_file.write_bytes(b"active")
    old_date = datetime.now(UTC) - timedelta(days=181)

    closed = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.CLOSED,
        updated_at=old_date,
        attachments=[
            ReclamationAttachment(
                kind=RECLAMATION_ATTACHMENT_KIND.PHOTO,
                file_name=closed_file.name,
                local_file_path=str(closed_file),
            )
        ],
    )
    active = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.APPROVED,
        updated_at=old_date,
        attachments=[
            ReclamationAttachment(
                kind=RECLAMATION_ATTACHMENT_KIND.PHOTO,
                file_name=active_file.name,
                local_file_path=str(active_file),
            )
        ],
    )
    test_session.add_all([closed, active])
    await test_session.commit()
    closed_attachment_id = closed.attachments[0].id
    active_attachment_id = active.attachments[0].id
    monkeypatch.setattr(
        "dz_fastapi.services.reclamations.RECLAMATION_ATTACHMENTS_DIR",
        str(storage_root),
    )

    result = await cleanup_closed_reclamation_files(
        test_session,
        max_days=180,
    )

    closed_attachment = await test_session.get(
        ReclamationAttachment,
        closed_attachment_id,
    )
    active_attachment = await test_session.get(
        ReclamationAttachment,
        active_attachment_id,
    )
    assert result == {
        "candidates": 1,
        "removed": 1,
        "missing": 0,
        "skipped": 0,
    }
    assert closed_attachment.local_file_path is None
    assert not closed_file.exists()
    assert active_attachment.local_file_path == str(active_file)
    assert active_file.exists()


def test_order_return_start_date_uses_moscow_cutoff_and_workday():
    before_cutoff = datetime(2026, 7, 17, 11, 59, tzinfo=UTC)
    after_cutoff = datetime(2026, 7, 17, 12, 0, tzinfo=UTC)

    holiday_set = {date(2026, 7, 20)}

    assert _order_return_start_date(
        {"received_at": before_cutoff}, holiday_set
    ) == date(2026, 7, 17)
    assert _order_return_start_date(
        {"received_at": after_cutoff}, holiday_set
    ) == date(2026, 7, 21)


def test_elapsed_return_days_excludes_holidays():
    elapsed, excluded = _elapsed_return_days(
        date(2026, 1, 1),
        date(2026, 1, 6),
        {date(2026, 1, 2), date(2026, 1, 5)},
    )

    assert elapsed == 3
    assert excluded == 2


@pytest.mark.asyncio
async def test_match_oem_uses_customer_order_history(
    test_session: AsyncSession,
    monkeypatch,
):
    monkeypatch.setattr(
        "dz_fastapi.services.reclamation_check.now_moscow",
        lambda: datetime(2026, 7, 21, 9, 0, tzinfo=UTC),
    )
    customer = Customer(
        name="Reclamation customer",
        email_contact="reclamation-customer@example.com",
        type_prices="Wholesale",
    )
    test_session.add(customer)
    await test_session.flush()
    order = CustomerOrder(
        customer_id=customer.id,
        order_number="ORDER-948",
        order_date=date(2026, 7, 17),
        received_at=datetime(2026, 7, 17, 12, 0, tzinfo=UTC),
    )
    test_session.add(order)
    await test_session.flush()
    test_session.add(
        CustomerOrderItem(
            order_id=order.id,
            oem="14775-PCX-000",
            brand="HONDA",
            name="Трубка вентиляции",
            requested_qty=1,
        )
    )
    await test_session.commit()

    matches = await _match_oems_in_text(
        test_session,
        "Возврат позиции 14775PCX000",
        customer_id=customer.id,
    )

    assert matches == [
        {
            "autopart_id": None,
            "oem_number": "14775PCX000",
            "autopart_name": "Трубка вентиляции",
            "brand_name": "HONDA",
        }
    ]

    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.RECOGNIZED,
        customer_id=customer.id,
        email_subject="Рекламация клиента",
        email_body="Просим вернуть позицию 14775PCX000",
    )
    test_session.add(reclamation)
    await test_session.commit()

    checked = await run_reclamation_check(
        test_session,
        reclamation_id=reclamation.id,
    )
    item_check = checked.check_result["items"][0]
    assert len(checked.items) == 1
    assert checked.items[0].oem_number == "14775PCX000"
    assert checked.items[0].brand_name == "HONDA"
    assert item_check["customer_order_found"] is True
    assert item_check["customer_order_number"] == "ORDER-948"
    assert item_check["customer_order_requested_qty"] == 1
    assert item_check["shipment_found"] is False
    assert item_check["return_reference_source"] == "customer_order"
    assert item_check["return_start_date"] == "2026-07-20"
    assert item_check["verdict"] == "approve"


def test_relay_payload_embeds_safe_attachment_without_local_path(
    tmp_path,
    monkeypatch,
):
    attachment_path = tmp_path / "defect.pdf"
    attachment_path.write_bytes(b"document-payload")
    monkeypatch.setenv("EMAIL_OUTBOX_ATTACHMENT_ROOTS", str(tmp_path))
    outbox = EmailOutbox(
        id=17,
        status=EMAIL_OUTBOX_STATUS.PENDING,
        to_email="customer@example.com",
        body_text="Ответ",
        attachments=[
            {
                "file_name": "defect.pdf",
                "local_file_path": str(attachment_path),
                "content_type": "application/pdf",
            }
        ],
    )

    payload = serialize_outbox_for_relay(outbox)

    assert payload["attachment_errors"] == []
    assert payload["attachments"] == [
        {
            "filename": "defect.pdf",
            "content_type": "application/pdf",
            "content_base64": base64.b64encode(
                b"document-payload"
            ).decode("ascii"),
        }
    ]
    assert "local_file_path" not in json.dumps(payload)


@pytest.mark.asyncio
async def test_reclamation_access_is_limited_to_dedicated_roles():
    for role in (UserRole.ADMIN, UserRole.RECLAMATION):
        user = SimpleNamespace(role=role)
        assert await require_reclamation_access(user) is user

    with pytest.raises(HTTPException) as exc_info:
        await require_reclamation_access(
            SimpleNamespace(role=UserRole.MANAGER)
        )
    assert exc_info.value.status_code == 403


@pytest.mark.asyncio
async def test_email_relay_uses_service_token(monkeypatch):
    monkeypatch.setenv("EMAIL_RELAY_API_TOKEN", "relay-secret")

    await require_email_relay("relay-secret")
    with pytest.raises(HTTPException) as exc_info:
        await require_email_relay("wrong")
    assert exc_info.value.status_code == 401


def test_api_redacts_portal_tokens_from_nested_email_data():
    payload = {
        "links": [
            "https://froza.ru/supplier/one-question/"
            "?token=0123456789abcdef&id=42"
        ],
        "thread_messages": [
            {
                "body": (
                    '<a href="https://froza.ru/supplier/one-question/'
                    '?token=secret&amp;id=43">ответить</a>'
                )
            }
        ],
    }

    public_payload = _redact_portal_tokens(payload)
    serialized = json.dumps(public_payload)

    assert "token=" not in serialized
    assert "id=42" not in serialized
    assert "id=43" not in serialized
    assert "https://froza.ru/supplier/one-question/" in serialized


@pytest.mark.asyncio
async def test_manual_reclamation_api_returns_fresh_audit_and_redacted_link(
    async_client,
    test_session: AsyncSession,
):
    test_session.add(
        User(
            id=1,
            name="Test Admin",
            email="test-admin@example.com",
            password_hash="not-used",
            role=UserRole.ADMIN,
            status=UserStatus.ACTIVE,
        )
    )
    await test_session.commit()

    response = await async_client.post(
        "/reclamations",
        json={
            "subject": "Ручная рекламация",
            "body": (
                "https://froza.ru/supplier/one-question/"
                "?token=secret&id=42"
            ),
            "source_link": (
                "https://froza.ru/supplier/one-question/"
                "?token=secret&id=42"
            ),
        },
    )

    assert response.status_code == 201, response.text
    payload = response.json()
    assert payload["source_link"] == (
        "https://froza.ru/supplier/one-question/"
    )
    assert "token=" not in payload["email_body"]
    assert payload["events"][0]["event_type"] == "created_manually"
    assert payload["events"][0]["actor_user_name"] == "Test Admin"


@pytest.mark.asyncio
async def test_reclamation_sync_isolates_bad_email_and_advances_uid(
    test_session: AsyncSession,
    monkeypatch,
):
    account = EmailAccount(
        name="Reclamation incremental",
        email="reclamation-incremental@example.com",
        password="secret",
        imap_host="imap.example.com",
        imap_port=993,
        imap_folder="INBOX",
        purposes=["reclamation"],
        is_active=True,
    )
    test_session.add(account)
    await test_session.commit()
    fetched_with = {}
    emails = [
        ReclamationInboundEmail(
            from_="bad@example.com",
            subject="Повреждённое письмо",
            body_text="bad",
            message_id="<bad@example.com>",
            uid="101",
        ),
        ReclamationInboundEmail(
            from_="good@example.com",
            subject="Возврат 14775PCX000",
            body_text="14775PCX000 - 1 шт.",
            message_id="<good@example.com>",
            uid="102",
        ),
    ]

    async def fake_fetch(_account, days=7, *, last_uid=0, limit=200):
        fetched_with.update(
            {"days": days, "last_uid": last_uid, "limit": limit}
        )
        return emails

    async def fake_ingest(session, email):
        if email.uid == "101":
            raise ValueError("broken parser")
        rec = Reclamation(
            source=RECLAMATION_SOURCE.EMAIL,
            status=RECLAMATION_STATUS.RECOGNIZED,
            sender_email=email.from_,
            email_message_id=email.message_id,
            email_subject=email.subject,
        )
        session.add(rec)
        await session.commit()
        await session.refresh(rec)
        return rec

    monkeypatch.setattr(
        "dz_fastapi.services.reclamations.fetch_reclamation_emails",
        fake_fetch,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.reclamations.ingest_reclamation_email",
        fake_ingest,
    )

    result = await sync_reclamation_mailbox(test_session)

    assert fetched_with["last_uid"] == 0
    assert result["fetched"] == 2
    assert result["created"] == 1
    assert result["errors"] == 1
    rows = (
        await test_session.execute(
            select(ReclamationMailMessage).order_by(
                ReclamationMailMessage.uid
            )
        )
    ).scalars().all()
    assert [row.processing_status for row in rows] == [
        "error",
        "processed",
    ]
    assert rows[0].processing_error == "broken parser"
    state = (
        await test_session.execute(select(ReclamationMailboxState))
    ).scalar_one()
    assert state.last_uid == 102


@pytest.mark.asyncio
async def test_reclamation_sync_skips_service_mail_without_creating_cards(
    test_session: AsyncSession,
    monkeypatch,
):
    account = EmailAccount(
        name="Reclamation service mail",
        email="reclamation-service@example.com",
        password="secret",
        imap_host="imap.example.com",
        imap_port=993,
        imap_folder="INBOX",
        purposes=["reclamation"],
        is_active=True,
    )
    admin = User(
        name="Service mail admin",
        email="service-mail-admin@example.com",
        password_hash="not-used",
        role=UserRole.ADMIN,
        status=UserStatus.ACTIVE,
    )
    existing_service_card = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.NEW,
        sender_email="opt@stparts.ru",
        email_subject=(
            "АВТОПАРТС УПД №3500 успешно загружено в базу STparts.ru"
        ),
    )
    test_session.add_all([account, admin, existing_service_card])
    await test_session.commit()
    emails = [
        ReclamationInboundEmail(
            from_="opt@stparts.ru",
            subject=(
                "АВТОПАРТС УПД №3515 от 31.07.2026 успешно загружено "
                "в базу STparts.ru"
            ),
            uid="201",
        ),
        ReclamationInboundEmail(
            from_="sverka@froza.ru",
            subject="Сверка FROZA за период 01.04.26-30.06.26",
            body_text="Ответ на отправленный акт сверки ожидается 5 рабочих дней.",
            uid="202",
        ),
    ]

    async def fake_fetch(_account, days=7, *, last_uid=0, limit=200):
        return emails

    async def fail_ingest(*_args, **_kwargs):
        raise AssertionError("Служебное письмо не должно стать рекламацией")

    monkeypatch.setattr(
        "dz_fastapi.services.reclamations.fetch_reclamation_emails",
        fake_fetch,
    )
    monkeypatch.setattr(
        "dz_fastapi.services.reclamations.ingest_reclamation_email",
        fail_ingest,
    )

    result = await sync_reclamation_mailbox(test_session)

    assert result["created"] == 0
    assert result["skipped"] == 2
    assert result["archived_service"] == 1
    await test_session.refresh(existing_service_card)
    assert existing_service_card.status == RECLAMATION_STATUS.CLOSED
    assert existing_service_card.extracted_data["service_mail_type"] == (
        "document_delivery_confirmation"
    )
    rows = (
        await test_session.execute(
            select(ReclamationMailMessage).order_by(ReclamationMailMessage.uid)
        )
    ).scalars().all()
    assert [row.processing_status for row in rows] == ["skipped", "skipped"]
    assert rows[0].parser_version.startswith("service:document")
    assert rows[1].parser_version.startswith("service:reconciliation")
    reclamations = (
        await test_session.execute(select(Reclamation))
    ).scalars().all()
    assert reclamations == [existing_service_card]
    assert await list_reclamations(test_session) == []
    notifications = (
        await test_session.execute(select(AppNotification))
    ).scalars().all()
    assert len(notifications) == 1
    assert notifications[0].title == "Получен акт сверки"
    assert notifications[0].link == "/inbox"


@pytest.mark.asyncio
async def test_thread_reply_creates_notification_and_audit_event(
    test_session: AsyncSession,
):
    operator = User(
        name="Рекламации",
        email="reclamation-role@example.com",
        password_hash="not-used",
        role=UserRole.RECLAMATION,
        status=UserStatus.ACTIVE,
    )
    reclamation = Reclamation(
        source=RECLAMATION_SOURCE.EMAIL,
        status=RECLAMATION_STATUS.CHECKED,
        sender_email="customer@example.com",
        email_subject="Возврат 14775PCX000",
        extracted_data={},
    )
    test_session.add_all([operator, reclamation])
    await test_session.commit()

    appended = await _append_thread_message(
        test_session,
        reclamation=reclamation,
        email=ReclamationInboundEmail(
            from_="customer@example.com",
            subject="Re: Возврат 14775PCX000",
            body_text="Документы отправим сегодня",
            message_id="<follow-up@example.com>",
        ),
    )

    assert appended is True
    event = (
        await test_session.execute(
            select(ReclamationEvent).where(
                ReclamationEvent.reclamation_id == reclamation.id
            )
        )
    ).scalar_one()
    assert event.event_type == "thread_message_received"
    notification = (
        await test_session.execute(
            select(AppNotification).where(
                AppNotification.user_id == operator.id
            )
        )
    ).scalar_one()
    assert notification.link == (
        f"/reclamations?openId={reclamation.id}"
    )


@pytest.mark.asyncio
async def test_customer_of_second_company_is_served_by_it(test_session: AsyncSession):
    from types import SimpleNamespace

    from dz_fastapi.models.partner import CustomerOrder
    from dz_fastapi.models.settings import CompanyProfile
    from dz_fastapi.services.one_c_enterprise_dispatch import event_company_id

    profile = CompanyProfile(short_name="ИП Тест", ozon_account_id="test-account")
    test_session.add(profile)
    await test_session.flush()
    customer = Customer(name="Клиент ИП", company_profile_id=profile.id)
    test_session.add(customer)
    await test_session.flush()
    order = CustomerOrder(customer_id=customer.id)
    test_session.add(order)
    await test_session.commit()

    event = SimpleNamespace(entity_type="customer_order", entity_id=order.id)
    assert await event_company_id(test_session, event) == profile.id
    customer.company_profile_id = None
    await test_session.commit()
    assert await event_company_id(test_session, event) is None


def test_return_table_reads_exist_and_rns_layouts():
    from dz_fastapi.services.reclamation_attachment_parser import parse_return_table

    exist = parse_return_table([
        ["Каталог", "Артикул", "Кол-во", "Сумма", "Номер вх. документа",
         "Дата вх. документа", "Комментарий"],
        ["Toyota", "42323-60020", 2.0, 544.0, "6185", "14.12.2026", "Отказ клиента"],
    ])
    assert exist["document_number"] == "6185"
    assert exist["document_date"] == "2026-12-14"
    assert exist["items"][0]["oem_number"] == "4232360020"
    assert exist["items"][0]["quantity"] == 2
    assert exist["items"][0]["unit_price"] == 272.0

    rns = parse_return_table([
        ["Дата:", "25.12.2026"],
        ["№\nп/п", "Марка", "Артикул", "Наименование", "Колво", "Причина", "№\nнакладной"],
        ["1", "DragonZap", "DZS1010370300", "Фонарь", "1", "Отказ клиента", "6195"],
        ["Возвращаемый товар мною принят.", "", "", "", "", "", ""],
    ])
    assert [item["oem_number"] for item in rns["items"]] == ["DZS1010370300"]
    assert rns["reason"] == "Отказ клиента"


@pytest.mark.asyncio
async def test_bulk_approval_replies_and_drafts_return(test_session: AsyncSession):
    from sqlalchemy.orm import selectinload

    from dz_fastapi.models.inventory import ReturnDocumentStatus, ReturnFromCustomer
    from dz_fastapi.models.partner import EmailOutbox
    from dz_fastapi.services.reclamation_replies import bulk_approve

    customer = Customer(name="Клиент на согласование")
    test_session.add(customer)
    await test_session.flush()
    ready = Reclamation(
        status=RECLAMATION_STATUS.CHECKED, recommendation="approve",
        customer_id=customer.id, sender_email="client@example.com",
        items=[ReclamationItem(oem_number="ABC123", quantity=2)],
    )
    manual = Reclamation(
        status=RECLAMATION_STATUS.CHECKED, recommendation="manual",
        customer_id=customer.id, sender_email="client@example.com",
        items=[ReclamationItem(oem_number="ABC124", quantity=1)],
    )
    test_session.add_all([ready, manual])
    await test_session.commit()
    ids = [ready.id, manual.id]

    result = await bulk_approve(test_session, reclamation_ids=ids, user_id=None)

    assert result["approved"] == [ids[0]]
    assert [row["id"] for row in result["skipped"]] == [ids[1]]
    letters = (await test_session.scalars(select(EmailOutbox))).all()
    assert [letter.to_email for letter in letters] == ["client@example.com"]
    draft = (
        await test_session.scalars(
            select(ReturnFromCustomer).options(selectinload(ReturnFromCustomer.items))
        )
    ).one()
    assert draft.status == ReturnDocumentStatus.CREATED
    assert [(item.oem_number, item.quantity) for item in draft.items] == [("ABC123", 2)]


@pytest.mark.asyncio
async def test_silent_supplier_is_reminded_twice(test_session: AsyncSession):
    from dz_fastapi.models.partner import EmailOutbox
    from dz_fastapi.services.reclamation_replies import (
        OUTBOX_SOURCE_SUPPLIER,
        remind_silent_suppliers,
    )

    claim = Reclamation(status=RECLAMATION_STATUS.WAITING_SUPPLIER)
    test_session.add(claim)
    await test_session.flush()
    old = now_moscow() - timedelta(days=4)
    test_session.add(EmailOutbox(
        to_email="supplier@example.com", subject="Запрос", body_text="Позиции",
        source_type=OUTBOX_SOURCE_SUPPLIER, source_id=claim.id, created_at=old,
    ))
    await test_session.commit()

    assert await remind_silent_suppliers(test_session) == 1
    # Свежее напоминание ещё не повторяем.
    assert await remind_silent_suppliers(test_session) == 0

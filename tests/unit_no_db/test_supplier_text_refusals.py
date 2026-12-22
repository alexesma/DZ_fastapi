from types import SimpleNamespace

import pytest

from dz_fastapi.services.supplier_order_responses import (
    _detect_global_text_decision,
    _extract_supplier_order_id,
    _get_message_text_content,
    _parse_supplier_text_response,
    _strip_quoted_reply_content,
)


def parse(text):
    result = _parse_supplier_text_response(
        text, value_after_article_type="both", confirm_keywords=None, reject_keywords=None,
    )
    return {row.oem_number: (row.text_decision, row.confirmed_quantity) for row in result.rows}


def whole(text):
    return _detect_global_text_decision(text, confirm_keywords=None, reject_keywords=None)[0]


@pytest.mark.parametrize("text", [
    "отказ по UH7168615", "Отказ UH7168615", "UH7168615 отказ", "нет UH7168615",
    "отказ по поз. UH7168615", "UH7168615 снят с производства", "UH7168615 не будет",
    "Всё есть кроме UH7168615", "UH7168615 только 0",
])
def test_one_line_refusal(text):
    assert parse(text)["UH7168615"] == ("reject", 0)


def test_not_found_line():
    assert parse("15193-31020 не нашли") == {"15193-31020": ("reject", 0)}


def test_several_and_numeric_articles():
    assert parse("отказ по UH7168615, UH7168616") == {
        "UH7168615": ("reject", 0), "UH7168616": ("reject", 0),
    }
    assert parse("9004211123 отказ") == {"9004211123": ("reject", 0)}
    assert parse("отказ по 90042-11123") == {"90042-11123": ("reject", 0)}


def test_refusal_belongs_to_the_article_on_the_left():
    assert parse("UH7168615 отказ UH7168616 есть") == {
        "UH7168615": ("reject", 0), "UH7168616": ("confirm", None),
    }


def test_digits_and_letters_inside_words_are_not_keywords():
    assert "UH7168615" not in parse("UH7168615 подорожала, 500р")


def test_partial_quantity():
    assert parse("UH7168615 только 2 шт")["UH7168615"] == ("confirm", 2)


@pytest.mark.parametrize("text", [
    "всё есть кроме одной позиции", "отказ по одной позиции", "частично отказ",
    "Принято в работу", "Подорожало, теперь 500р", "Счёт выставим завтра",
    "отказ, будет 4 штуки", "4 штуки в наличии",
])
def test_unclear_reply_does_not_decide_the_whole_order(text):
    assert whole(text) is None


@pytest.mark.parametrize("text,decision", [
    ("отказ", "reject"), ("Нет в наличии", "reject"), ("снят с производства", "reject"),
    ("есть", "confirm"), ("не нашли", "reject"), ("продали", "reject"),
    ("в резерв", "confirm"), ("в реззерве", "confirm"),
    ("Зарезервировано", "confirm"), ("отказов нет", "confirm"),
])
def test_whole_order_replies(text, decision):
    assert whole(text) == decision


_MAZDA_REPLY = """ОТКАЗ

С уважением ООО "Автэк-Мазда"
ТЦ "АвтоМолл" Пав. 2/7
Москва, МКАД, 55 км, пересечение с ул. Горбунова.
Ежедневно с 9:00 - до 19:00

✉ mazda.club@mail.ru
☎ +7(495)940-69-31
📱 https://t.me/avtekmazda

>
> Понедельник, 21 декабря 2026, 10:10 +03:00 от order@dragonzap.online:
>
> *Заказ поставщику № 1523*
> Сумма Прайс 1 MAZDA UH7168615 52410 ГАЙКА М8 UH7168615 1 150 150
"""

_TOYOTA_REPLY = """В РЕЗЕРВЕ



----------------
Кому: avtek3915@yandex.ru (avtek3915@yandex.ru);

Тема: Заказ от DRAGONZAP;

21.12.2026, 19:15, "order@dragonzap.online" <order@dragonzap.online>:

> Заказ поставщику № 1542
> №ПроизводительНомер 1TOYOTA901711401152666Гайка 90171-14011
"""


@pytest.mark.parametrize(
    "text,decision", [(_MAZDA_REPLY, "reject"), (_TOYOTA_REPLY, "confirm")]
)
def test_real_reply_with_signature_and_quote(text, decision):
    message = SimpleNamespace(text=text, html=None)
    own_text = _strip_quoted_reply_content(_get_message_text_content(message))
    assert parse(own_text) == {}
    assert whole(own_text) == decision
    assert _extract_supplier_order_id("Re: Заказ от DRAGONZAP", text[:2000]) in (1523, 1542)

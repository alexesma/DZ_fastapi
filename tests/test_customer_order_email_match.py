from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from dz_fastapi.core.time import now_moscow
from dz_fastapi.services import customer_orders as service
from dz_fastapi.services.customer_order_identity import match_customer_order

SUBJECT = (
    "Заказы от клиента landzap.pro, номера заказов(294867710), "
    "дата заказов(2026-12-22 22:02:10)"
)


def config(**values):
    fields = (
        "order_number_regex_subject", "order_number_regex_body",
        "order_number_regex_filename", "order_number_source",
        "order_number_prefix", "order_number_suffix",
    )
    return SimpleNamespace(**{name: values.get(name) for name in fields})


def test_order_number_is_taken_from_the_subject():
    assert service._extract_order_number(config(), SUBJECT, "a.xls", None) == "294867710"
    several = SUBJECT.replace("294867710", "294867710, 294867711")
    assert service._extract_order_number(config(), several, "a.xls", None) is None
    assert service._extract_order_number(
        config(order_number_prefix="заказ №", order_number_suffix="от"),
        "Новый заказ № A-15 от 22.12", None, None,
    ) == "A-15"


def test_email_order_time_is_the_letter_time():
    sent = datetime(2026, 12, 22, 19, 3, tzinfo=timezone.utc)
    assert service._message_received_at(SimpleNamespace(date=sent)) == sent
    # письмо без даты: imap_tools ставит 1900 год
    missing = service._message_received_at(SimpleNamespace(date=datetime(1900, 1, 1)))
    assert now_moscow() - missing < timedelta(minutes=1)


def test_late_processed_letter_matches_the_site_order():
    sent = datetime(2026, 12, 22, 19, 3, tzinfo=timezone.utc)
    row = {"oem": "38231SFEJ01", "brand": "HONDA", "quantity": 1, "price": 2452}
    site = SimpleNamespace(
        order_number="294867710", order_date=sent.date(), received_at=sent, items=[row],
    )
    match = match_customer_order(
        [site],
        incoming_number="294867710",
        incoming_date=None,
        incoming_at=sent + timedelta(hours=3),
        incoming_items=[row],
    )
    assert match.order is site

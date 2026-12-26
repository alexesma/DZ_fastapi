"""Печатная форма счёта на оплату: номер из 1С, реквизиты и товары из программы."""

import base64
from decimal import ROUND_HALF_UP, Decimal
from functools import lru_cache
from pathlib import Path

from jinja2 import Environment, FileSystemLoader, select_autoescape
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from dz_fastapi.models.partner import CustomerOrder
from dz_fastapi.services.one_c_invoices import invoice_for
from dz_fastapi.services.shipment_print_documents import _buyer, _money, load_seller

_TEMPLATES = Path(__file__).parent.parent / "templates" / "shipment"
_env = Environment(
    loader=FileSystemLoader(str(_TEMPLATES)), autoescape=select_autoescape(["html"]),
)
_VAT_RATE = Decimal("22")
_UNITS = (
    "", "один", "два", "три", "четыре", "пять", "шесть", "семь", "восемь", "девять",
    "десять", "одиннадцать", "двенадцать", "тринадцать", "четырнадцать", "пятнадцать",
    "шестнадцать", "семнадцать", "восемнадцать", "девятнадцать",
)
_TENS = (
    "", "", "двадцать", "тридцать", "сорок", "пятьдесят", "шестьдесят", "семьдесят",
    "восемьдесят", "девяносто",
)
_HUNDREDS = (
    "", "сто", "двести", "триста", "четыреста", "пятьсот", "шестьсот", "семьсот",
    "восемьсот", "девятьсот",
)


def _plural(number: int, one: str, few: str, many: str) -> str:
    if 11 <= number % 100 <= 14:
        return many
    return one if number % 10 == 1 else few if 2 <= number % 10 <= 4 else many


def _triple(number: int, feminine: bool) -> list[str]:
    words = [_HUNDREDS[number // 100]]
    rest = number % 100
    if rest >= 20:
        words.append(_TENS[rest // 10])
        rest %= 10
    word = _UNITS[rest]
    if feminine:
        word = {"один": "одна", "два": "две"}.get(word, word)
    return [item for item in (*words, word) if item]


def amount_in_words(amount: Decimal) -> str:
    total = int((amount * 100).to_integral_value(rounding=ROUND_HALF_UP))
    rubles, kopecks = divmod(total, 100)
    words: list[str] = []
    for power, feminine, forms in (
        (10**6, False, ("миллион", "миллиона", "миллионов")),
        (10**3, True, ("тысяча", "тысячи", "тысяч")),
    ):
        part = rubles // power % 1000
        if part:
            words += [*_triple(part, feminine), _plural(part, *forms)]
    words += _triple(rubles % 1000, False) or ([] if words else ["ноль"])
    text = " ".join(words)
    return (
        f"{text[0].upper()}{text[1:]} {_plural(rubles, 'рубль', 'рубля', 'рублей')} "
        f"{kopecks:02d} {_plural(kopecks, 'копейка', 'копейки', 'копеек')}"
    )


@lru_cache(maxsize=1)
def _logo() -> str:
    data = base64.b64encode((_TEMPLATES / "dragonzap_logo.png").read_bytes()).decode()
    return f"data:image/png;base64,{data}"


async def render_invoice(session: AsyncSession, order_id: int) -> str:
    invoice = await invoice_for(session, order_id)
    if invoice is None or not invoice.number:
        raise ValueError("Сначала выставите счёт в 1С")
    order = await session.scalar(
        select(CustomerOrder)
        .options(selectinload(CustomerOrder.items), selectinload(CustomerOrder.customer))
        .where(CustomerOrder.id == order_id)
    )
    rows, total = [], Decimal("0")
    for item in sorted(order.items, key=lambda line: line.id):
        quantity = item.ship_qty
        if quantity is None:
            quantity = item.requested_qty - (item.reject_qty or 0)
        if quantity <= 0:
            continue
        price = Decimal(str(item.requested_price or 0))
        amount = price * quantity
        total += amount
        rows.append({
            "name": " ".join(filter(None, (item.brand, item.oem, item.name))),
            "quantity": quantity, "price": _money(price), "amount": _money(amount),
        })
    # Счёт на бумаге обязан совпадать с документом в 1С.
    if invoice.amount is None or abs(total - Decimal(str(invoice.amount))) >= Decimal("0.01"):
        raise ValueError(
            "Заказ изменился после выставления счёта: нажмите «Обновить счёт в 1С»"
        )
    seller = await load_seller(session)
    vat = None
    if seller.get("vat_payer", True):
        vat = _money(total * _VAT_RATE / (100 + _VAT_RATE))
    return _env.get_template("payment_invoice.html").render(
        number=invoice.number,
        date=(invoice.date or "")[:10].split("-")[::-1],
        seller=seller,
        buyer=_buyer(order.customer),
        order_number=order.order_number or order.id,
        rows=rows,
        total=_money(total),
        total_words=amount_in_words(total),
        vat=vat,
        vat_rate=int(_VAT_RATE),
        logo=_logo(),
    )

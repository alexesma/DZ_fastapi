"""Вызов SOAP-сервисов поставщиков (Froza, All4car)."""

from xml.etree import ElementTree
from xml.sax.saxutils import escape

import httpx

# проценка у этих поставщиков отвечает до десятков секунд
TIMEOUT = 90
NAMESPACE = "http://tempuri.org/"


class SupplierApiError(Exception):
    pass


def xml(fields: list) -> str:
    """[(имя, значение)] в XML; вложенный список становится вложенными тегами."""
    parts = []
    for name, value in fields:
        if value is None:
            continue
        if isinstance(value, list):
            body = xml(value)
        elif isinstance(value, bool):
            body = "true" if value else "false"
        else:
            body = escape(str(value))
        parts.append(f"<{name}>{body}</{name}>")
    return "".join(parts)


async def call(title: str, url: str, method: str, fields: list) -> ElementTree.Element:
    """Возвращает элемент <method>Result без пространств имён."""
    body = (
        '<?xml version="1.0" encoding="utf-8"?>'
        '<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/"><soap:Body>'
        f'<{method} xmlns="{NAMESPACE}">{xml(fields)}</{method}>'
        "</soap:Body></soap:Envelope>"
    )
    headers = {
        "Content-Type": "text/xml; charset=utf-8",
        "SOAPAction": f'"{NAMESPACE}{method}"',
    }
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT) as client:
            response = await client.post(url, content=body.encode(), headers=headers)
    except httpx.HTTPError:
        raise SupplierApiError(f"{title} не отвечает. Повторите позже") from None
    if response.status_code == 403:
        # страница отказа — правильный XML, без этой проверки она читается как «пусто»
        raise SupplierApiError(
            f"{title} отказал в доступе (403). Попросите поставщика разрешить "
            "доступ к API для вашего логина и IP-адреса нашего сервера"
        )
    try:
        root = ElementTree.fromstring(response.content)
    except ElementTree.ParseError:
        raise SupplierApiError(f"{title} вернул ошибку {response.status_code}") from None
    for element in root.iter():
        element.tag = element.tag.rsplit("}", 1)[-1]
    fault = root.findtext(".//faultstring")
    if fault:
        raise SupplierApiError(f"{title}: {fault[:300]}")
    result = root.find(f".//{method}Result")
    if result is None and response.status_code != 200:
        raise SupplierApiError(f"{title} вернул ошибку {response.status_code}")
    if result is None:
        # пустой ответ сервис может прислать и без элемента результата
        result = ElementTree.Element(f"{method}Result")
    return result


def number(value) -> float | None:
    text = str(value or "").replace(",", ".").replace(" ", "")
    digits = "".join(char for char in text if char.isdigit() or char == ".")
    try:
        return float(digits)
    except ValueError:
        return None


def whole(value) -> int | None:
    parsed = number(value)
    return None if parsed is None else int(parsed)

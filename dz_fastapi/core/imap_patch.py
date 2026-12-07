"""Чтение больших писем по IMAP частями.

Python 3.12 с OpenSSL 3 падает на ``ssl.SSLError: [SSL: BAD_LENGTH]``, когда
``imaplib`` читает вложение в несколько мегабайт одним вызовом ``read``.
Из-за этого ящик с таким письмом переставал читаться (так остановились прайсы
поставщиков, приславших xls на 2–3 МБ). Читаем тем же потоком, но кусками.
"""

from __future__ import annotations

import imaplib

READ_CHUNK = 64 * 1024
_PATCH_FLAG = "_dz_chunked_read"


def _chunked_read(self, size: int) -> bytes:
    if size <= READ_CHUNK:
        return self.file.read(size)
    parts: list[bytes] = []
    remaining = size
    while remaining > 0:
        chunk = self.file.read(min(READ_CHUNK, remaining))
        if not chunk:
            break
        parts.append(chunk)
        remaining -= len(chunk)
    return b"".join(parts)


def apply_imap_chunked_read() -> None:
    """Подменяет ``read`` у IMAP-клиентов. Повторный вызов безопасен."""
    for cls in (imaplib.IMAP4, imaplib.IMAP4_SSL):
        if "read" in cls.__dict__ and not getattr(cls.__dict__["read"], _PATCH_FLAG, False):
            _chunked_read.__dict__[_PATCH_FLAG] = True
            cls.read = _chunked_read


apply_imap_chunked_read()

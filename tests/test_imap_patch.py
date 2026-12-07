import imaplib

import dz_fastapi.core.imap_patch as patch


class _Reader:
    """Файл, который, как проблемный SSL-сокет, не отдаёт больше лимита за раз."""

    def __init__(self, data: bytes, limit: int):
        self.data, self.pos, self.limit, self.calls = data, 0, limit, []

    def read(self, size):
        self.calls.append(size)
        if size > self.limit:
            raise OSError("BAD_LENGTH")
        chunk = self.data[self.pos:self.pos + size]
        self.pos += len(chunk)
        return chunk


def test_big_literal_is_read_in_chunks():
    data = bytes(range(256)) * 20000  # около 5 МБ
    client = imaplib.IMAP4_SSL.__new__(imaplib.IMAP4_SSL)
    client.file = _Reader(data, limit=patch.READ_CHUNK)

    assert client.read(len(data)) == data
    assert max(client.file.calls) <= patch.READ_CHUNK


def test_short_read_at_eof_returns_what_is_left_and_patch_is_idempotent():
    client = imaplib.IMAP4_SSL.__new__(imaplib.IMAP4_SSL)
    client.file = _Reader(b"x" * 100, limit=patch.READ_CHUNK)
    patch.apply_imap_chunked_read()
    patch.apply_imap_chunked_read()

    assert client.read(patch.READ_CHUNK * 3) == b"x" * 100

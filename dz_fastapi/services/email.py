import asyncio
import base64
import logging
import mimetypes
import os
import re
import smtplib
import socket
import threading
import time
import unicodedata
from collections import deque
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from email.message import EmailMessage
from io import BytesIO
from types import SimpleNamespace
from typing import Optional

import aiofiles
import httpx
import pandas as pd
from fastapi import HTTPException

import dz_fastapi.core.imap_patch  # noqa: F401  (чтение больших писем по IMAP)

try:
    from imap_tools import AND, MailBox, MailBoxSsl
except ImportError:  # pragma: no cover - fallback for older imap_tools
    from imap_tools import AND, MailBox

    MailBoxSsl = None
try:
    from imap_tools.errors import MailboxUidsError
except ImportError:  # pragma: no cover - older imap_tools fallback
    MailboxUidsError = Exception
from jinja2 import Environment, FileSystemLoader
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.constants import DEPTH_DAY_EMAIL, IMAP_SERVER, IMAP_SOCKET_TIMEOUT
from dz_fastapi.core.email_folders import (
    DEFAULT_IMAP_FOLDER,
    normalize_imap_folder,
    resolve_imap_folders,
)
from dz_fastapi.crud.email_account import crud_email_account
from dz_fastapi.crud.partner import (
    crud_provider,
    crud_provider_pricelist_config,
    get_last_uid,
    set_last_uid,
)
from dz_fastapi.models.partner import Order, Provider, ProviderPriceListConfig
from dz_fastapi.services.google_oauth import refresh_google_access_token_sync
from dz_fastapi.services.resend_api import fetch_received_emails_for_address, send_email_via_resend
from dz_fastapi.services.utils import normalize_str

logger = logging.getLogger("dz_fastapi")

# Email account credentials
EMAIL_NAME = os.getenv("EMAIL_NAME_PRICE")
EMAIL_PASSWORD = os.getenv("EMAIL_PASSWORD_PRICE")
EMAIL_HOST = os.getenv("EMAIL_HOST_PRICE")

SMTP_SERVER = os.getenv("SMTP_SERVER")
SMTP_PORT = int(os.getenv("SMTP_PORT", 465))
SMTP_USERNAME = os.getenv("EMAIL_NAME")
SMTP_PASSWORD = os.getenv("EMAIL_PASSWORD")
EMAIL_TRANSPORT = os.getenv("EMAIL_TRANSPORT", "smtp").strip().lower()
GOOGLE_OAUTH_REFRESH_TOKEN = os.getenv("GOOGLE_OAUTH_REFRESH_TOKEN")
GMAIL_API_TIMEOUT = int(os.getenv("GMAIL_API_TIMEOUT", 20))
RESEND_API_KEY = os.getenv("RESEND_API_KEY")
RESEND_TIMEOUT = int(os.getenv("RESEND_API_TIMEOUT", "20"))
RESEND_FROM_EMAIL = os.getenv("RESEND_FROM_EMAIL")
SMTP_DEBUG = os.getenv("SMTP_DEBUG", "false").strip().lower() in {
    "1",
    "true",
    "yes",
    "on",
}
SELECTEL_SMTP_HOST = "smtp.mail.selcloud.ru"
SELECTEL_SMTP_RATE_LIMIT = max(
    int(os.getenv("SELECTEL_SMTP_RATE_LIMIT", "90")),
    1,
)
SELECTEL_SMTP_RATE_WINDOW_SECONDS = max(
    int(os.getenv("SELECTEL_SMTP_RATE_WINDOW_SECONDS", "300")),
    1,
)
_selectel_smtp_rate_events: dict[str, deque[float]] = {}
_selectel_smtp_rate_locks: dict[str, threading.Lock] = {}
_selectel_smtp_rate_locks_guard = threading.Lock()

DOWNLOAD_FOLDER = "uploads/pricelistprovider"
PROCESSED_FOLDER = "processed"
GMAIL_API_SEND_URL = (
    "https://gmail.googleapis.com/gmail/v1/users/me/messages/send"
)


def _ensure_parent_dir(filepath: str) -> None:
    parent_dir = os.path.dirname(filepath)
    if parent_dir:
        os.makedirs(parent_dir, exist_ok=True)


def _price_email_since_date() -> date:
    return date.today() - timedelta(days=DEPTH_DAY_EMAIL)


def _scheduled_price_email_since_date() -> date:
    return date.today()


async def _get_last_uid_compat(
    provider_id: int,
    session: AsyncSession,
    provider_config_id: int | None = None,
    folder: str | None = None,
) -> int:
    if folder is None:
        return await get_last_uid(
            provider_id,
            session,
            provider_config_id=provider_config_id,
        )
    try:
        return await get_last_uid(
            provider_id,
            session,
            provider_config_id=provider_config_id,
            folder=folder,
        )
    except TypeError as exc:
        if folder is None or "folder" not in str(exc):
            raise
        return await get_last_uid(
            provider_id,
            session,
            provider_config_id=provider_config_id,
        )


async def _set_last_uid_compat(
    provider_id: int,
    last_uid: int,
    session: AsyncSession,
    provider_config_id: int | None = None,
    folder: str | None = None,
) -> None:
    if folder is None:
        await set_last_uid(
            provider_id,
            last_uid,
            session,
            provider_config_id=provider_config_id,
        )
        return
    try:
        await set_last_uid(
            provider_id,
            last_uid,
            session,
            provider_config_id=provider_config_id,
            folder=folder,
        )
    except TypeError as exc:
        if folder is None or "folder" not in str(exc):
            raise
        await set_last_uid(
            provider_id,
            last_uid,
            session,
            provider_config_id=provider_config_id,
        )


def _clean_mail_setting(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = str(value).strip()
    return cleaned or None


class _ResolvedHostSMTP(smtplib.SMTP):
    def __init__(self, *args, resolved_host: str | None = None, **kwargs):
        self._resolved_host = resolved_host
        super().__init__(*args, **kwargs)

    def _get_socket(self, host, port, timeout):
        target_host = self._resolved_host or host
        if self.debuglevel > 0:
            self._print_debug("connect:", (target_host, port))
        return socket.create_connection(
            (target_host, port), timeout, self.source_address
        )


class _ResolvedHostSMTP_SSL(smtplib.SMTP_SSL):
    def __init__(self, *args, resolved_host: str | None = None, **kwargs):
        self._resolved_host = resolved_host
        super().__init__(*args, **kwargs)

    def _get_socket(self, host, port, timeout):
        target_host = self._resolved_host or host
        if self.debuglevel > 0:
            self._print_debug("connect:", (target_host, port))
        new_socket = socket.create_connection(
            (target_host, port), timeout, self.source_address
        )
        return self.context.wrap_socket(new_socket, server_hostname=host)


@dataclass
class _FetchedAttachment:
    filename: Optional[str]
    payload: bytes


@dataclass
class _FetchedInboxMessage:
    uid: Optional[str]
    from_: str
    subject: str
    attachments: list[_FetchedAttachment]
    date: Optional[datetime] = None
    folder_name: Optional[str] = None
    email_account_id: Optional[int] = None
    imap_uidvalidity: Optional[int] = None


def _message_sort_key(msg: _FetchedInboxMessage) -> tuple[int, float]:
    uid = _safe_uid_as_int(getattr(msg, "uid", None))
    if uid is not None:
        return (1, float(uid))
    msg_date = getattr(msg, "date", None)
    if isinstance(msg_date, datetime):
        try:
            return (0, msg_date.timestamp())
        except Exception:
            return (0, 0.0)
    return (0, 0.0)


def _message_identity_key(msg: _FetchedInboxMessage) -> tuple:
    msg_date = getattr(msg, "date", None)
    if hasattr(msg_date, "isoformat"):
        msg_date = msg_date.isoformat()
    attachments = tuple(
        sorted(
            str(getattr(att, "filename", "") or "").strip().lower()
            for att in (getattr(msg, "attachments", None) or [])
        )
    )
    return (
        _extract_email(getattr(msg, "from_", None)).lower(),
        str(getattr(msg, "subject", "") or "").strip(),
        str(msg_date or ""),
        attachments,
        int(getattr(msg, "email_account_id", 0) or 0),
    )


def _dedupe_fetched_messages(
    messages: list[_FetchedInboxMessage],
) -> list[_FetchedInboxMessage]:
    deduped: dict[tuple, _FetchedInboxMessage] = {}
    for msg in messages:
        key = _message_identity_key(msg)
        current = deduped.get(key)
        if current is None or _message_sort_key(msg) > _message_sort_key(
            current
        ):
            deduped[key] = msg
    return list(deduped.values())


def _strip_file_extension(name: str) -> str:
    if "." in name:
        return name.rsplit(".", 1)[0]
    return name


def _attachment_name_matches_pattern(filename: str, pattern: str) -> bool:
    """Совпадение имени вложения с шаблоном, игнорируя расширение.

    Поставщик может слать прайс то .xlsx, то .zip с тем же базовым именем —
    сравнение без расширения позволяет принять архив под тем же шаблоном
    (на уровне обработки zip/rar уже распаковываются).

    Префикс ``=`` включает строгое совпадение полного имени. Это позволяет
    развести похожие файлы вроде ``Cosmo.xlsx`` и ``Cosmo Nal.xlsx``, не
    меняя прежнее гибкое поведение остальных конфигураций.
    """
    filename_norm = normalize_str(filename or "").lower()
    pattern_norm = normalize_str(pattern or "").lower()
    if not pattern_norm:
        return True
    if pattern_norm.startswith("="):
        exact_name = pattern_norm[1:].strip()
        return bool(exact_name) and filename_norm == exact_name
    if pattern_norm in filename_norm or filename_norm in pattern_norm:
        return True
    file_base = _strip_file_extension(filename_norm)
    pattern_base = _strip_file_extension(pattern_norm)
    if pattern_base and (
        pattern_base in file_base or file_base in pattern_base
    ):
        return True
    return False


def _message_matches_provider_config(
    msg: _FetchedInboxMessage,
    provider_conf: ProviderPriceListConfig,
) -> bool:
    expected_account_id = getattr(
        provider_conf, "incoming_email_account_id", None
    )
    msg_account_id = getattr(msg, "email_account_id", None)
    if (
        expected_account_id is not None
        and msg_account_id is not None
        and int(msg_account_id) != int(expected_account_id)
    ):
        return False

    subject = str(getattr(msg, "subject", "") or "")
    if provider_conf.name_mail and (
        normalize_str(provider_conf.name_mail) not in normalize_str(subject)
    ):
        return False
    if provider_conf.file_url:
        return True
    attachments = getattr(msg, "attachments", []) or []
    if not attachments:
        return False
    raw_pattern = (
        getattr(provider_conf, "filename_pattern", None)
        or provider_conf.name_price
    )
    if not raw_pattern:
        return True
    for att in attachments:
        if _attachment_name_matches_pattern(
            getattr(att, "filename", "") or "",
            raw_pattern,
        ):
            return True
    return False


def _message_matches_provider_header_filters(
    msg: _FetchedInboxMessage,
    provider: Provider,
    provider_conf: ProviderPriceListConfig,
    since_date: date,
) -> bool:
    sender = _extract_email(getattr(msg, "from_", None)).lower()
    expected_sender = _extract_email(
        getattr(provider, "email_incoming_price", None)
    ).lower()
    # Лояльное сравнение «содержит» (как серверный SEARCH from_), а не
    # строгое ==: иначе fallback отбрасывает письма, которые серверный
    # поиск нашёл бы (другой адрес рассылки/поддомен у того же отправителя).
    if (
        expected_sender
        and sender
        and expected_sender not in sender
        and sender not in expected_sender
    ):
        return False

    subject = str(getattr(msg, "subject", "") or "")
    if provider_conf.name_mail and (
        normalize_str(provider_conf.name_mail) not in normalize_str(subject)
    ):
        return False

    msg_date = getattr(msg, "date", None)
    msg_day = None
    if isinstance(msg_date, datetime):
        msg_day = msg_date.date()
    elif isinstance(msg_date, date):
        msg_day = msg_date
    if msg_day is not None and msg_day < since_date:
        return False

    return True


def _is_mailbox_uid_search_error(exc: Exception) -> bool:
    if isinstance(exc, MailboxUidsError):
        return True
    text = str(exc).upper()
    return "UID SEARCH" in text and "[UNAVAILABLE]" in text


def _fetch_recent_mail_headers_for_fallback(
    mailbox,
    since_date: date,
    max_emails: int,
    provider_conf: ProviderPriceListConfig,
    folder: str,
):
    attempts = [
        (
            AND(date_gte=since_date, all=True),
            dict(
                mark_seen=False,
                reverse=True,
                headers_only=True,
                limit=max_emails,
            ),
            "date_gte",
        ),
        (
            "ALL",
            dict(
                mark_seen=False,
                reverse=True,
                headers_only=True,
                limit=max_emails,
            ),
            "all",
        ),
    ]
    for criteria, kwargs, label in attempts:
        try:
            headers = list(mailbox.fetch(criteria, **kwargs))
            logger.debug(
                "Fetched %s mailbox headers via fallback=%s "
                "for provider_config_id=%s folder=%s",
                len(headers),
                label,
                provider_conf.id if provider_conf else None,
                folder,
            )
            return headers
        except Exception as fallback_exc:  # pragma: no cover - defensive
            logger.warning(
                "Fallback header fetch failed mode=%s "
                "for provider_config_id=%s folder=%s: %s",
                label,
                provider_conf.id if provider_conf else None,
                folder,
                fallback_exc,
            )
    return []


def _fetch_candidate_emails_with_uid_fallback(
    mailbox,
    provider: Provider,
    provider_conf: ProviderPriceListConfig,
    since_date: date,
    max_emails: int,
    last_uid: int,
    folder: str,
):
    header_messages = _fetch_recent_mail_headers_for_fallback(
        mailbox=mailbox,
        since_date=since_date,
        max_emails=max_emails,
        provider_conf=provider_conf,
        folder=folder,
    )
    matching_headers = [
        msg
        for msg in header_messages
        if (_safe_uid_as_int(getattr(msg, "uid", None)) or 0) > last_uid
        and _message_matches_provider_header_filters(
            msg,
            provider,
            provider_conf,
            since_date,
        )
    ]
    matching_headers.sort(key=_message_sort_key, reverse=True)
    if not matching_headers:
        logger.debug(
            "UID fallback found no matching headers "
            "for provider_config_id=%s folder=%s",
            provider_conf.id if provider_conf else None,
            folder,
        )
        return []

    full_messages = []
    for header_msg in matching_headers:
        uid = getattr(header_msg, "uid", None)
        if not uid:
            continue
        try:
            fetched_messages = list(
                mailbox.fetch(
                    f"UID {uid}",
                    mark_seen=False,
                )
            )
        except Exception as fetch_exc:  # pragma: no cover - defensive
            logger.warning(
                "UID fallback full fetch failed uid=%s "
                "for provider_config_id=%s folder=%s: %s",
                uid,
                provider_conf.id if provider_conf else None,
                folder,
                fetch_exc,
            )
            continue
        if not fetched_messages:
            continue
        full_msg = fetched_messages[0]
        setattr(full_msg, "folder_name", folder)
        if _message_matches_provider_config(full_msg, provider_conf):
            full_messages.append(full_msg)

    logger.debug(
        "UID fallback produced %s candidate emails "
        "for provider_config_id=%s folder=%s",
        len(full_messages),
        provider_conf.id if provider_conf else None,
        folder,
    )
    return full_messages


def _resolve_smtp_host(host: str) -> tuple[str, str]:
    try:
        addrinfo = socket.getaddrinfo(
            host,
            None,
            type=socket.SOCK_STREAM,
        )
    except OSError as exc:
        logger.warning("SMTP host resolve failed for %s: %s", host, exc)
        return host, "unresolved"

    ipv4_hosts = []
    ipv6_hosts = []
    for family, _, _, _, sockaddr in addrinfo:
        if family == socket.AF_INET:
            ipv4_hosts.append(sockaddr[0])
        elif family == socket.AF_INET6:
            ipv6_hosts.append(sockaddr[0])

    if ipv4_hosts:
        return ipv4_hosts[0], "ipv4"
    if ipv6_hosts:
        return ipv6_hosts[0], "ipv6"
    return host, "unknown"


def _create_mailbox(
    server_mail: str,
    port: int,
    ssl: bool = True,
    timeout: int = IMAP_SOCKET_TIMEOUT,
):
    if ssl and MailBoxSsl is not None:
        return MailBoxSsl(server_mail, port, timeout=timeout)
    return MailBox(server_mail, port, timeout=timeout)


def _extract_email(value: Optional[str]) -> str:
    if not value:
        return ""
    match = re.search(r"[\\w\\.-]+@[\\w\\.-]+\\.[\\w]+", value)
    return match.group(0).lower() if match else value.lower()


def _normalize_recipients(
    to_email: str | list[str] | tuple[str, ...]
) -> list[str]:
    if isinstance(to_email, (list, tuple)):
        raw_values = list(to_email)
    else:
        raw_values = re.split(r"[;,]", str(to_email or ""))
    recipients = []
    for value in raw_values:
        email = _extract_email(str(value).strip())
        if email:
            recipients.append(email)
    return recipients


def get_outbound_email_transport(account) -> str:
    transport = (
        getattr(account, "outbound_transport", None)
        or getattr(account, "transport", "smtp")
        or "smtp"
    )
    return str(transport).strip().lower()


def build_email_delivery_kwargs(account) -> dict:
    transport = get_outbound_email_transport(account)
    if transport == "gmail_api":
        return {
            "transport": "gmail_api",
            "from_email": account.email,
            "oauth_refresh_token": getattr(
                account, "oauth_refresh_token", None
            ),
        }
    if transport == "resend_api":
        return {
            "transport": "resend_api",
            "from_email": account.email,
            "resend_api_key": getattr(account, "resend_api_key", None),
            "resend_timeout": getattr(account, "resend_timeout", None),
        }
    return {
        "transport": "smtp",
        "smtp_host": account.smtp_host,
        "smtp_port": account.smtp_port,
        "smtp_user": getattr(account, "smtp_username", None) or account.email,
        "smtp_password": account.password,
        "from_email": account.email,
        "use_ssl": bool(account.smtp_use_ssl),
    }


def describe_email_delivery(account) -> str:
    transport = get_outbound_email_transport(account)
    if transport == "gmail_api":
        return "transport=gmail_api oauth_provider=%s has_refresh_token=%s" % (
            getattr(account, "oauth_provider", None),
            bool(getattr(account, "oauth_refresh_token", None)),
        )
    if transport == "resend_api":
        return "transport=resend_api has_api_key=%s timeout=%s" % (
            bool(getattr(account, "resend_api_key", None)),
            getattr(account, "resend_timeout", None),
        )
    return (
        "transport=smtp smtp_host=%s smtp_port=%s smtp_ssl=%s "
        "smtp_user=%s via_relay=%s"
    ) % (
        getattr(account, "smtp_host", None),
        getattr(account, "smtp_port", None),
        bool(getattr(account, "smtp_use_ssl", True)),
        getattr(account, "smtp_username", None) or getattr(account, "email", None),
        getattr(account, "smtp_via_relay", True) is not False,
    )


def _send_email_via_gmail_api(
    *,
    to_email,
    subject,
    body,
    attachment_bytes=None,
    attachment_filename: str | None = None,
    is_html: bool,
    from_email: str,
    oauth_refresh_token: str | None = None,
) -> bool:
    recipients = _normalize_recipients(to_email)
    refresh_token = oauth_refresh_token or GOOGLE_OAUTH_REFRESH_TOKEN

    if not refresh_token or not from_email:
        logger.error(
            "Gmail API settings are incomplete: "
            "from_email=%s has_refresh_token=%s",
            from_email,
            bool(refresh_token),
        )
        return False
    if not recipients:
        logger.error(
            "No valid recipients for Gmail API email send: %s",
            to_email,
        )
        return False

    try:
        token_data = refresh_google_access_token_sync(refresh_token)
        access_token = token_data.get("access_token")
        if not access_token:
            logger.error("Google OAuth access token not returned")
            return False
        msg = _create_email_message(
            to_email=", ".join(recipients),
            subject=subject,
            body=body,
            attachment_bytes=attachment_bytes,
            attachment_filename=attachment_filename,
            from_email=from_email,
            is_html=is_html,
        )
        raw_message = (
            base64.urlsafe_b64encode(msg.as_bytes())
            .decode("ascii")
            .rstrip("=")
        )
        headers = {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json",
        }
        payload = {"raw": raw_message}
        logger.info(
            "Sending email via Gmail API timeout=%s " "from=%s to=%s",
            GMAIL_API_TIMEOUT,
            from_email,
            ",".join(recipients),
        )
        response = httpx.post(
            GMAIL_API_SEND_URL,
            json=payload,
            headers=headers,
            timeout=GMAIL_API_TIMEOUT,
        )
        response.raise_for_status()
        logger.info(
            "Gmail API email sent successfully status=%s",
            response.status_code,
        )
        return True
    except Exception as exc:
        logger.error(
            "Failed to send email via Gmail API: %s",
            exc,
        )
        return False


def _send_email_via_resend(
    *,
    to_email,
    subject,
    body,
    attachment_bytes=None,
    attachment_filename: str | None = None,
    is_html: bool,
    from_email: str | None = None,
    resend_api_key: str | None = None,
    resend_timeout: int | None = None,
    resend_idempotency_key: str | None = None,
) -> bool:
    recipients = _normalize_recipients(to_email)
    resolved_from_email = (
        _clean_mail_setting(from_email)
        or _clean_mail_setting(RESEND_FROM_EMAIL)
        or _clean_mail_setting(EMAIL_NAME)
    )
    return send_email_via_resend(
        api_key=resend_api_key or RESEND_API_KEY,
        from_email=resolved_from_email,
        to_email=recipients,
        subject=subject,
        body=body,
        is_html=is_html,
        attachment_bytes=attachment_bytes,
        attachment_filename=attachment_filename,
        timeout=resend_timeout or RESEND_TIMEOUT,
        idempotency_key=resend_idempotency_key,
    )


def _create_email_message(
    *,
    to_email,
    subject,
    body,
    attachment_bytes=None,
    attachment_filename: str | None = None,
    from_email: str,
    is_html: bool,
) -> EmailMessage:
    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = from_email
    msg["To"] = to_email
    if is_html:
        msg.add_alternative(body, subtype="html")
    else:
        msg.set_content(body)

    if attachment_bytes is not None and attachment_filename:
        content_type, _ = mimetypes.guess_type(attachment_filename)
        if content_type and "/" in content_type:
            maintype, subtype = content_type.split("/", 1)
        else:
            maintype = "application"
            subtype = "vnd.openxmlformats-officedocument.spreadsheetml.sheet"

        msg.add_attachment(
            attachment_bytes,
            maintype=maintype,
            subtype=subtype,
            filename=attachment_filename,
        )
    return msg


def _wait_for_selectel_smtp_rate_limit(
    smtp_host: str,
    smtp_user: str,
) -> None:
    if smtp_host.strip().lower() != SELECTEL_SMTP_HOST:
        return
    limiter_key = f"{smtp_host.strip().lower()}:{smtp_user.strip().casefold()}"
    with _selectel_smtp_rate_locks_guard:
        lock = _selectel_smtp_rate_locks.setdefault(
            limiter_key,
            threading.Lock(),
        )
        events = _selectel_smtp_rate_events.setdefault(limiter_key, deque())

    with lock:
        while True:
            now = time.monotonic()
            cutoff = now - SELECTEL_SMTP_RATE_WINDOW_SECONDS
            while events and events[0] <= cutoff:
                events.popleft()
            if len(events) < SELECTEL_SMTP_RATE_LIMIT:
                events.append(now)
                return
            wait_seconds = max(
                events[0] + SELECTEL_SMTP_RATE_WINDOW_SECONDS - now,
                0.01,
            )
            logger.info(
                "Selectel SMTP rate limit reached; waiting %.1f seconds",
                wait_seconds,
            )
            time.sleep(wait_seconds)


def _send_email_via_smtp(
    *,
    to_email,
    subject,
    body,
    attachment_bytes=None,
    attachment_filename: str | None = None,
    is_html: bool,
    smtp_host: str | None = None,
    smtp_port: int | None = None,
    smtp_user: str | None = None,
    smtp_password: str | None = None,
    from_email: str | None = None,
    use_ssl: bool = True,
) -> bool:
    smtp_user = _clean_mail_setting(smtp_user) or _clean_mail_setting(
        EMAIL_NAME
    )
    smtp_password = smtp_password or EMAIL_PASSWORD
    smtp_host = _clean_mail_setting(smtp_host) or _clean_mail_setting(
        SMTP_SERVER
    )
    smtp_port = smtp_port or SMTP_PORT
    from_email = _clean_mail_setting(from_email) or _clean_mail_setting(
        EMAIL_NAME
    )

    if not smtp_user or not smtp_password or not smtp_host:
        logger.error("Email credentials are not set.")
        return False

    resolved_host, resolved_family = _resolve_smtp_host(smtp_host)
    msg = _create_email_message(
        to_email=to_email,
        subject=subject,
        body=body,
        attachment_bytes=attachment_bytes,
        attachment_filename=attachment_filename,
        from_email=from_email,
        is_html=is_html,
    )

    try:
        _wait_for_selectel_smtp_rate_limit(smtp_host, smtp_user)
        logger.info(
            "Sending email via SMTP host=%s resolved_host=%s family=%s "
            "port=%s user=%s ssl=%s to=%s",
            smtp_host,
            resolved_host,
            resolved_family,
            smtp_port,
            smtp_user,
            use_ssl,
            to_email,
        )
        if use_ssl:
            smtp_ctx = _ResolvedHostSMTP_SSL(
                smtp_host,
                smtp_port,
                timeout=20,
                resolved_host=resolved_host,
            )
        else:
            smtp_ctx = _ResolvedHostSMTP(
                smtp_host,
                smtp_port,
                timeout=20,
                resolved_host=resolved_host,
            )
        with smtp_ctx as smtp:
            smtp.set_debuglevel(1 if SMTP_DEBUG else 0)
            logger.debug(
                "SMTP connection established for host=%s",
                smtp_host,
            )
            if not use_ssl:
                smtp.ehlo()
                smtp.starttls()
                smtp.ehlo()
            logger.debug("SMTP login start for user=%s", smtp_user)
            smtp.login(smtp_user, smtp_password)
            logger.debug("SMTP login ok for user=%s", smtp_user)
            logger.debug("SMTP send start to=%s", to_email)
            smtp.send_message(msg)
            logger.debug("SMTP send ok to=%s", to_email)
        logger.info("Email sent to %s", to_email)
        return True
    except Exception as exc:
        logger.error(
            "Failed to send email via host=%s resolved_host=%s port=%s "
            "user=%s ssl=%s: %s",
            smtp_host,
            resolved_host,
            smtp_port,
            smtp_user,
            use_ssl,
            exc,
        )
        return False


# os.makedirs(PROCESSED_FOLDER, exist_ok=True)


def safe_filename(filename: str) -> str:
    # Normalize Unicode characters
    value = (
        unicodedata.normalize("NFKD", filename)
        .encode("ascii", "ignore")
        .decode("ascii")
    )
    # Remove any remaining non-alphanumeric
    # characters except dot and underscore
    value = re.sub(r"[^\w\s\.-]", "", value)
    # Replace spaces with underscores
    value = re.sub(r"\s+", "_", value).strip()
    return value


def _imap_fetch_provider_attachment(
    *,
    mailbox_host: str,
    mailbox_port: int,
    mailbox_login: str,
    mailbox_password: str,
    mailbox_folders: list,
    mailbox_folder: str,
    since_date,
    provider_id: int,
    provider_conf_id: int,
    email_incoming_price: str | None,
    name_mail: str | None,
    filename_pattern: str | None,
    max_emails: int,
    last_uids: dict,
    ignore_last_uid: bool = False,
) -> tuple | None:
    """Blocking IMAP fetch — must be called via asyncio.to_thread.

    Returns ``(filepath, uid_to_set, folder_name)`` on success or ``None``
    if no matching attachment was found.

    ``ignore_last_uid=True`` (ручное «принудительно скачать») берёт свежее
    подходящее письмо из окна дат даже если оно уже скачивалось.
    """
    criteria_kwargs: dict = {"date_gte": since_date}
    if email_incoming_price:
        criteria_kwargs["from_"] = email_incoming_price
    use_local_subject_filter = (
        mailbox_host or ""
    ).strip().lower() == "imap.gmail.com" and bool(name_mail)
    if name_mail and not use_local_subject_filter:
        criteria_kwargs["subject"] = name_mail
    criteria = AND(**criteria_kwargs)
    logger.debug(f"[thread] Using criteria: {criteria}")
    if use_local_subject_filter:
        logger.debug(
            "[thread] Skipping IMAP SUBJECT search for Gmail "
            "provider_conf_id=%s; local subject filter=%r",
            provider_conf_id,
            name_mail,
        )

    fetch_kwargs: dict = {}
    if not use_local_subject_filter:
        fetch_kwargs["charset"] = "utf-8"

    with _create_mailbox(mailbox_host, mailbox_port, True).login(
        mailbox_login, mailbox_password
    ) as mailbox:
        logger.debug(
            "[thread] Mailbox login successful for provider_conf_id=%s",
            provider_conf_id,
        )
        selected_msg = None
        selected_folder = None

        for folder in mailbox_folders:
            mailbox.folder.set(folder)
            logger.debug(
                "[thread] Mailbox folder selected=%s "
                "for provider_conf_id=%s",
                folder,
                provider_conf_id,
            )
            # Отладочный fetch — защищён: при полном отказе SEARCH у
            # провайдера он не должен ронять весь запрос (иначе 500).
            try:
                debug_emails = list(
                    mailbox.fetch(
                        AND(date_gte=date.today(), all=True),
                        headers_only=True,
                        limit=20,
                        mark_seen=False,
                        reverse=True,
                    )
                )
                logger.debug(
                    "[thread] Fetched %s recent headers for "
                    "provider_conf_id=%s folder=%s",
                    len(debug_emails),
                    provider_conf_id,
                    folder,
                )
                for msg in debug_emails:
                    logger.debug(
                        "Uid: %s, from: %s, date: %s, subject: %s",
                        msg.uid,
                        msg.from_,
                        msg.date,
                        msg.subject,
                    )
            except Exception as debug_exc:  # pragma: no cover - defensive
                logger.debug(
                    "[thread] Debug header fetch failed "
                    "provider_conf_id=%s folder=%s: %s",
                    provider_conf_id,
                    folder,
                    debug_exc,
                )

            # В режиме «принудительно» порог UID обнуляем — берём свежее
            # подходящее письмо, даже если его уже скачивали.
            last_uid = 0 if ignore_last_uid else last_uids.get(folder, 0)
            logger.debug(
                "[thread] Last UID for folder %s: %s (ignore=%s)",
                folder,
                last_uid,
                ignore_last_uid,
            )

            # Ретрай комбинированного SEARCH: [UNAVAILABLE] у Yandex/Mail.ru
            # часто транзиентный и проходит со 2-3 попытки. Только потом
            # уходим в локальный fallback по заголовкам.
            email_list = None
            search_error: Exception | None = None
            for attempt in range(3):
                try:
                    email_list = list(
                        mailbox.fetch(
                            criteria, mark_seen=False, **fetch_kwargs
                        )
                    )
                    search_error = None
                    break
                except Exception as exc:
                    if not _is_mailbox_uid_search_error(exc):
                        raise
                    search_error = exc
                    if attempt < 2:
                        time.sleep(1.5 * (attempt + 1))
            if email_list is None:
                logger.warning(
                    "[thread] IMAP UID SEARCH failed after retries; "
                    "using UID fallback for provider_id=%s "
                    "provider_conf_id=%s folder=%s: %s",
                    provider_id,
                    provider_conf_id,
                    folder,
                    search_error,
                )

                email_list = _fetch_candidate_emails_with_uid_fallback(
                    mailbox=mailbox,
                    provider=SimpleNamespace(
                        id=provider_id,
                        email_incoming_price=email_incoming_price,
                    ),
                    provider_conf=SimpleNamespace(
                        id=provider_conf_id,
                        incoming_email_account_id=None,
                        name_mail=name_mail,
                        filename_pattern=filename_pattern,
                        name_price=filename_pattern,
                        file_url=None,
                    ),
                    since_date=since_date,
                    max_emails=max_emails,
                    last_uid=last_uid,
                    folder=folder,
                )

            for msg in email_list:
                setattr(msg, "folder_name", folder)

            logger.debug(
                "[thread] Fetched %s candidate emails "
                "for provider_conf_id=%s folder=%s",
                len(email_list),
                provider_conf_id,
                folder,
            )

            emails = [
                msg
                for msg in email_list
                if (_safe_uid_as_int(getattr(msg, "uid", None)) or 0)
                > last_uid
            ]
            logger.debug(
                "[thread] %s emails with UID > %s in folder=%s.",
                len(emails),
                last_uid,
                folder,
            )

            matching_emails = [
                msg
                for msg in emails
                if _message_matches_provider_config(
                    msg,
                    SimpleNamespace(
                        id=provider_conf_id,
                        incoming_email_account_id=None,
                        name_mail=name_mail,
                        filename_pattern=filename_pattern,
                        name_price=filename_pattern,
                        file_url=None,
                    ),
                )
            ]
            if not matching_emails:
                continue
            candidate_msg = max(matching_emails, key=_message_sort_key)
            if selected_msg is None or _message_sort_key(
                candidate_msg
            ) > _message_sort_key(selected_msg):
                selected_msg = candidate_msg
                selected_folder = folder

        if selected_msg is None:
            logger.debug("[thread] No matching attachments found.")
            return None

        msg = selected_msg
        mailbox.folder.set(selected_folder or mailbox_folder)
        logger.debug(
            "[thread] Selected email uid=%s for provider_conf_id=%s "
            "folder=%s",
            getattr(msg, "uid", None),
            provider_conf_id,
            selected_folder,
        )
        raw_subject = msg.obj.get("Subject")
        if raw_subject is None:
            logger.debug("[thread] No Subject found for this email.")

        for att in msg.attachments:
            logger.debug(f"[thread] Found attachment: {att.filename}")
            if _attachment_name_matches_pattern(
                att.filename or "",
                filename_pattern or "",
            ):
                filepath = os.path.join(DOWNLOAD_FOLDER, att.filename)
                _ensure_parent_dir(filepath)
                with open(filepath, "wb") as f:
                    f.write(att.payload)
                logger.debug(f"[thread] Downloaded attachment: {filepath}")
                mailbox.flag(msg.uid, [r"\Seen"], True)
                uid_to_set = _safe_uid_as_int(getattr(msg, "uid", None))
                folder_name = getattr(msg, "folder_name", None)
                return filepath, uid_to_set, folder_name

        logger.debug("[thread] No matching attachments found.")
        return None


async def download_price_provider(
    provider: Provider,
    provider_conf: ProviderPriceListConfig,
    session: AsyncSession,
    max_emails: int = 50,
    server_mail: str = EMAIL_HOST,
    email_account: str = EMAIL_NAME,
    email_password: str = EMAIL_PASSWORD,
    force: bool = False,
):
    """
    Загружает данные провайдера из почты.

    Args:
        provider (Provider): Поставщик.
        provider_conf (ProviderPriceListConfig): Конфигурация поставщика.
        session (AsyncSession): Сессия для взаимодействия с базой данных.
        max_emails (int): Максимальное количество писем для обработки.
        server_mail (str): Адрес IMAP-сервера.
        email_account (str): Учетная запись электронной почты.
        email_password (str): Пароль от учетной записи.

    Raises:
        HTTPException: Если провайдер не найден.
    """
    if not os.path.exists(DOWNLOAD_FOLDER):
        os.makedirs(DOWNLOAD_FOLDER)
        logger.info(f"Created directory: {DOWNLOAD_FOLDER}")

    try:
        mailbox_host = _clean_mail_setting(server_mail)
        mailbox_port = IMAP_SERVER
        mailbox_folder = DEFAULT_IMAP_FOLDER
        mailbox_folders = [mailbox_folder]
        mailbox_login = _clean_mail_setting(email_account)
        mailbox_password = email_password

        if provider_conf.incoming_email_account_id:
            selected_account = await crud_email_account.get(
                session, provider_conf.incoming_email_account_id
            )
            if selected_account:
                mailbox_host = (
                    _clean_mail_setting(selected_account.imap_host)
                    or mailbox_host
                )
                mailbox_port = selected_account.imap_port or mailbox_port
                mailbox_folder = (
                    _clean_mail_setting(selected_account.imap_folder)
                    or mailbox_folder
                )
                mailbox_login = _clean_mail_setting(selected_account.email)
                mailbox_password = selected_account.password
                mailbox_folders = resolve_imap_folders(
                    selected_account.imap_folder,
                    getattr(selected_account, "imap_additional_folders", None),
                    default=mailbox_folder,
                )
                logger.debug(
                    "Using configured mailbox for provider config %s: "
                    "email_account_id=%s",
                    provider_conf.id,
                    provider_conf.incoming_email_account_id,
                )
            else:
                logger.warning(
                    "Configured mailbox %s is missing for "
                    "provider config %s. Fallback to ENV mailbox.",
                    provider_conf.incoming_email_account_id,
                    provider_conf.id,
                )
        else:
            mailbox_folders = resolve_imap_folders(
                mailbox_folder,
                None,
                default=mailbox_folder,
            )

        since_date = _price_email_since_date()
        filename_pattern = (
            getattr(provider_conf, "filename_pattern", None)
            or provider_conf.name_price
        )
        logger.debug(
            f"Email criteria: from = {provider.email_incoming_price}, "
            f"need name_mail = {provider_conf.name_mail}, "
            f"need filename_pattern = {filename_pattern}"
        )

        # Pre-fetch last_uid for every folder (async DB calls must happen
        # before we enter the thread).
        last_uids: dict[str, int] = {}
        for folder in mailbox_folders:
            last_uids[folder] = await _get_last_uid_compat(
                provider.id,
                session,
                provider_config_id=provider_conf.id,
                folder=folder,
            )

        logger.debug(
            "Connecting to mailbox host=%s port=%s folders=%s login=%s "
            "for provider_config_id=%s",
            mailbox_host,
            mailbox_port,
            mailbox_folders,
            mailbox_login,
            provider_conf.id if provider_conf else None,
        )

        # All blocking IMAP I/O runs in a thread so the event loop is free.
        imap_result = await asyncio.to_thread(
            _imap_fetch_provider_attachment,
            mailbox_host=mailbox_host,
            mailbox_port=mailbox_port,
            mailbox_login=mailbox_login,
            mailbox_password=mailbox_password,
            mailbox_folders=mailbox_folders,
            mailbox_folder=mailbox_folder,
            since_date=since_date,
            provider_id=provider.id,
            provider_conf_id=provider_conf.id,
            email_incoming_price=provider.email_incoming_price,
            name_mail=provider_conf.name_mail,
            filename_pattern=filename_pattern,
            max_emails=max_emails,
            last_uids=last_uids,
            ignore_last_uid=force,
        )

        if imap_result is None:
            return None

        filepath, uid_to_set, folder_name = imap_result
        if uid_to_set is not None:
            # В режиме «принудительно» курсор last_uid только продвигаем
            # вперёд и никогда не опускаем — чтобы повторное ручное
            # скачивание старого письма не сбило ночной регламент.
            stored_last_uid = last_uids.get(folder_name, 0)
            if not force or uid_to_set > stored_last_uid:
                await _set_last_uid_compat(
                    provider.id,
                    uid_to_set,
                    session,
                    provider_config_id=provider_conf.id,
                    folder=folder_name,
                )
        return filepath
    except ValueError as e:
        logger.error(f"Ошибка обработки писем: {e}")
        raise HTTPException(status_code=400, detail="Invalid email data")
    except (TimeoutError, OSError) as e:
        logger.warning(
            "IMAP network timeout/error for provider_id=%s "
            "provider_config_id=%s mailbox_login=%s mailbox_host=%s: %s",
            provider.id if provider else None,
            provider_conf.id if provider_conf else None,
            mailbox_login,
            mailbox_host,
            e,
        )
        raise HTTPException(
            status_code=504, detail="IMAP connection timed out"
        )
    except Exception as e:
        logger.exception(
            "Unexpected error while processing emails for provider_id=%s "
            "provider_config_id=%s mailbox_login=%s mailbox_host=%s "
            "mailbox_port=%s mailbox_folder=%s: %s",
            provider.id if provider else None,
            provider_conf.id if provider_conf else None,
            mailbox_login,
            mailbox_host,
            mailbox_port,
            mailbox_folder,
            e,
        )
        raise HTTPException(
            status_code=500, detail="Error fetching provider emails"
        )


class _SendErrorCapture(logging.Handler):
    """Собирает сообщения об ошибках отправки из текущего потока для журнала."""

    def __init__(self) -> None:
        super().__init__(level=logging.ERROR)
        self._thread_id = threading.get_ident()
        self.messages: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        if record.thread == self._thread_id:
            try:
                self.messages.append(record.getMessage())
            except Exception:  # noqa: BLE001
                pass

    @property
    def text(self) -> str:
        return " | ".join(self.messages)[:2000]


def run_send_with_error_capture(send):
    """Выполняет отправку и возвращает (успех, текст ошибки)."""
    capture = _SendErrorCapture()
    logger.addHandler(capture)
    try:
        ok = bool(send())
        error = None if ok else (capture.text or "Почтовый транспорт вернул ошибку")
        return ok, error
    except Exception as exc:  # noqa: BLE001
        return False, f"{exc}"[:2000]
    finally:
        logger.removeHandler(capture)


def _resend_fallback_credentials() -> tuple[str | None, str | None]:
    """Ключ и адрес отправителя Resend: из окружения, иначе из почтовых
    аккаунтов с транспортом resend_api."""
    api_key = _clean_mail_setting(RESEND_API_KEY)
    from_email = _clean_mail_setting(RESEND_FROM_EMAIL)
    if api_key and from_email:
        return api_key, from_email
    try:
        from sqlalchemy import text

        from dz_fastapi.services.email_journal import _get_engine

        with _get_engine().connect() as connection:
            row = connection.execute(
                text(
                    "select email, resend_api_key from emailaccount "
                    "where transport = 'resend_api' "
                    "and resend_api_key is not null and resend_api_key <> '' "
                    "order by id limit 1"
                )
            ).first()
        if row:
            return api_key or row.resend_api_key, from_email or row.email
    except Exception as exc:  # noqa: BLE001
        logger.warning("Resend fallback credentials lookup failed: %s", exc)
    return api_key, from_email


def send_via_resend_fallback(
    to_email,
    subject,
    body,
    attachment_bytes=None,
    attachment_filename: str | None = None,
    is_html: bool = False,
) -> tuple[bool, str | None]:
    """Запасная отправка через Resend после исчерпания основного канала.

    Возвращает (успех, ошибка).
    """
    api_key, from_email = _resend_fallback_credentials()
    if not api_key:
        return False, "Resend не настроен (нет ключа), запасной канал недоступен"

    def send():
        return _send_email_via_resend(
            to_email=to_email,
            subject=subject,
            body=body,
            attachment_bytes=attachment_bytes,
            attachment_filename=attachment_filename,
            is_html=is_html,
            from_email=from_email,
            resend_api_key=api_key,
        )

    ok, error = run_send_with_error_capture(send)
    return ok, (None if ok else f"Resend: {error}")


def send_email_with_attachment(
    to_email,
    subject,
    body,
    attachment_bytes=None,
    attachment_filename: str | None = None,
    is_html: bool = False,
    smtp_host: str | None = None,
    smtp_port: int | None = None,
    smtp_user: str | None = None,
    smtp_password: str | None = None,
    from_email: str | None = None,
    use_ssl: bool = True,
    transport: str | None = None,
    oauth_refresh_token: str | None = None,
    resend_api_key: str | None = None,
    resend_timeout: int | None = None,
    resend_idempotency_key: str | None = None,
    *,
    log_source: str | None = None,
    log_source_id: int | None = None,
    auto_retry: bool = True,
) -> bool:
    """Отправляет письмо и записывает результат в журнал писем.

    ``auto_retry``: при неудаче письмо попадёт в очередь повторов
    (через 1, 2, 3 и 5 минут). Процессы со своими повторами (заказы
    поставщикам) передают False.
    """
    from dz_fastapi.services import email_journal

    started = time.monotonic()
    raised: Exception | None = None
    capture = _SendErrorCapture()
    logger.addHandler(capture)
    try:
        ok = bool(
            _send_email_with_attachment_impl(
                to_email,
                subject,
                body,
                attachment_bytes,
                attachment_filename,
                is_html,
                smtp_host,
                smtp_port,
                smtp_user,
                smtp_password,
                from_email,
                use_ssl,
                transport,
                oauth_refresh_token,
                resend_api_key,
                resend_timeout,
                resend_idempotency_key,
            )
        )
        error = None if ok else (capture.text or "Почтовый транспорт вернул ошибку")
    except Exception as exc:  # noqa: BLE001
        ok, error, raised = False, f"{exc}"[:2000], exc
    finally:
        logger.removeHandler(capture)
    email_journal.record_send(
        to_email=to_email,
        from_email=from_email or EMAIL_NAME,
        subject=subject,
        transport=(transport or EMAIL_TRANSPORT or "smtp"),
        source=log_source,
        source_id=log_source_id,
        attachment_bytes=attachment_bytes,
        attachment_name=attachment_filename,
        body=body,
        is_html=is_html,
        ok=ok,
        error=error,
        duration_ms=int((time.monotonic() - started) * 1000),
        auto_retry=auto_retry,
    )
    if raised is not None:
        raise raised
    return ok


def _send_email_with_attachment_impl(
    to_email,
    subject,
    body,
    attachment_bytes=None,
    attachment_filename: str | None = None,
    is_html: bool = False,
    smtp_host: str | None = None,
    smtp_port: int | None = None,
    smtp_user: str | None = None,
    smtp_password: str | None = None,
    from_email: str | None = None,
    use_ssl: bool = True,
    transport: str | None = None,
    oauth_refresh_token: str | None = None,
    resend_api_key: str | None = None,
    resend_timeout: int | None = None,
    resend_idempotency_key: str | None = None,
) -> bool:
    logger.debug(
        "Inside send_email_with_attachment with attachment=%s size=%s",
        bool(attachment_bytes is not None and attachment_filename),
        len(attachment_bytes) if attachment_bytes is not None else 0,
    )

    transport = (transport or EMAIL_TRANSPORT or "smtp").strip().lower()
    if transport not in {"smtp", "gmail_api", "resend_api"}:
        logger.warning(
            "Unknown email transport %s, fallback to smtp",
            transport,
        )
        transport = "smtp"
    from_email = _clean_mail_setting(from_email) or _clean_mail_setting(
        EMAIL_NAME
    )

    if transport == "resend_api":
        return _send_email_via_resend(
            to_email=to_email,
            subject=subject,
            body=body,
            attachment_bytes=attachment_bytes,
            attachment_filename=attachment_filename,
            is_html=is_html,
            from_email=from_email,
            resend_api_key=resend_api_key,
            resend_timeout=resend_timeout,
            resend_idempotency_key=resend_idempotency_key,
        )

    if transport == "gmail_api":
        sent = _send_email_via_gmail_api(
            to_email=to_email,
            subject=subject,
            body=body,
            attachment_bytes=attachment_bytes,
            attachment_filename=attachment_filename,
            is_html=is_html,
            from_email=from_email,
            oauth_refresh_token=oauth_refresh_token,
        )
        if sent:
            return True

        resolved_smtp_user = _clean_mail_setting(
            smtp_user
        ) or _clean_mail_setting(EMAIL_NAME)
        resolved_smtp_password = smtp_password or EMAIL_PASSWORD
        resolved_smtp_host = _clean_mail_setting(
            smtp_host
        ) or _clean_mail_setting(SMTP_SERVER)
        can_fallback_to_smtp = (
            bool(resolved_smtp_user)
            and bool(resolved_smtp_password)
            and bool(resolved_smtp_host)
            and (
                any(
                    value is not None
                    for value in (
                        smtp_host,
                        smtp_port,
                        smtp_user,
                        smtp_password,
                    )
                )
                or from_email == resolved_smtp_user
            )
        )
        if can_fallback_to_smtp:
            logger.warning(
                "Gmail API email send failed, fallback to SMTP "
                "host=%s user=%s",
                resolved_smtp_host,
                resolved_smtp_user,
            )
            return _send_email_via_smtp(
                to_email=to_email,
                subject=subject,
                body=body,
                attachment_bytes=attachment_bytes,
                attachment_filename=attachment_filename,
                is_html=is_html,
                smtp_host=smtp_host,
                smtp_port=smtp_port,
                smtp_user=smtp_user,
                smtp_password=smtp_password,
                from_email=from_email,
                use_ssl=use_ssl,
            )
        return False

    return _send_email_via_smtp(
        to_email=to_email,
        subject=subject,
        body=body,
        attachment_bytes=attachment_bytes,
        attachment_filename=attachment_filename,
        is_html=is_html,
        smtp_host=smtp_host,
        smtp_port=smtp_port,
        smtp_user=smtp_user,
        smtp_password=smtp_password,
        from_email=from_email,
        use_ssl=use_ssl,
    )


def send_test_outbound_email(
    to_email: str,
    from_email: str | None = None,
    transport: str | None = None,
    smtp_host: str | None = None,
    smtp_port: int | None = None,
    smtp_user: str | None = None,
    smtp_password: str | None = None,
    use_ssl: bool = True,
    oauth_refresh_token: str | None = None,
    resend_api_key: str | None = None,
    resend_timeout: int | None = None,
) -> bool:
    return send_email_with_attachment(
        to_email=to_email,
        subject="Тест исходящей почты",
        body=(
            "Это тестовое письмо из DZ_fastapi. "
            "Если вы его получили, исходящая почта настроена."
        ),
        attachment_bytes=b"Test email from DZ_fastapi",
        attachment_filename="email_test.txt",
        from_email=from_email,
        transport=transport,
        smtp_host=smtp_host,
        smtp_port=smtp_port,
        smtp_user=smtp_user,
        smtp_password=smtp_password,
        use_ssl=use_ssl,
        oauth_refresh_token=oauth_refresh_token,
        resend_api_key=resend_api_key,
        resend_timeout=resend_timeout,
    )


def send_email_message(
    to_email,
    subject,
    body,
    is_html: bool = False,
    smtp_host: str | None = None,
    smtp_port: int | None = None,
    smtp_user: str | None = None,
    smtp_password: str | None = None,
    from_email: str | None = None,
    use_ssl: bool = True,
    transport: str | None = None,
    oauth_refresh_token: str | None = None,
    resend_api_key: str | None = None,
    resend_timeout: int | None = None,
) -> bool:
    return send_email_with_attachment(
        to_email=to_email,
        subject=subject,
        body=body,
        attachment_bytes=None,
        attachment_filename=None,
        is_html=is_html,
        smtp_host=smtp_host,
        smtp_port=smtp_port,
        smtp_user=smtp_user,
        smtp_password=smtp_password,
        from_email=from_email,
        use_ssl=use_ssl,
        transport=transport,
        oauth_refresh_token=oauth_refresh_token,
        resend_api_key=resend_api_key,
        resend_timeout=resend_timeout,
    )


async def download_new_price_provider(
    msg: MailBox.email_message_class,
    provider: Provider,
    provider_conf: ProviderPriceListConfig,
    session: AsyncSession,
) -> Optional[str]:
    subject = msg.subject
    logger.debug(f"Письмо uid={msg.uid}, subject={subject}")
    # Если тема не соответствует критерию, пропускаем письмо
    if provider_conf.name_mail and (
        normalize_str(provider_conf.name_mail) not in normalize_str(subject)
    ):
        logger.debug(
            f"Тема {subject} не содержит "
            f"{provider_conf.name_mail}, пропускаем"
        )
        return None
    # Если в конфигурации указан URL, пытаемся скачать файл по URL
    if provider_conf.file_url:
        logger.debug(f"Найден URL в конфигурации = {provider_conf.file_url}")
        try:
            async with httpx.AsyncClient(timeout=30) as client:
                resp = await client.get(provider_conf.file_url)
                if resp.status_code != 200:
                    logger.debug(
                        f"Failed to download file from URL "
                        f"{provider_conf.file_url}: {resp.status_code}"
                    )
                    return None
                filename = os.path.basename(provider_conf.file_url)
                filepath = os.path.join(DOWNLOAD_FOLDER, filename)
                _ensure_parent_dir(filepath)
                async with aiofiles.open(filepath, "wb") as f:
                    await f.write(resp.content)
                logger.debug(f"Загрузка файла из URL: {filepath}")
                current_uid = _safe_uid_as_int(getattr(msg, "uid", None))
                if current_uid is not None:
                    await _set_last_uid_compat(
                        provider.id,
                        current_uid,
                        session,
                        provider_config_id=provider_conf.id,
                        folder=getattr(msg, "folder_name", None),
                    )
                return filepath
        except Exception as e:
            logger.exception(
                f"Error downloading file from "
                f"URL {provider_conf.file_url}: {e}"
            )
            return None
    for att in msg.attachments:
        logger.debug(f"Found attachment: {att.filename}")

        raw_pattern = (
            getattr(provider_conf, "filename_pattern", None)
            or provider_conf.name_price
        )
        if _attachment_name_matches_pattern(
            att.filename or "",
            raw_pattern or "",
        ):
            logger.debug("Имя вложения совпало")
            filepath = os.path.join(DOWNLOAD_FOLDER, att.filename)
            try:
                _ensure_parent_dir(filepath)
                async with aiofiles.open(filepath, "wb") as f:
                    await f.write(att.payload)
                logger.debug("Скачано вложение: %s", filepath)
            except Exception as e:
                logger.exception(f"Ошибка записи файла {filepath}: {e}")
                continue
            logger.debug(f"Downloaded attachment: {filepath}")
            current_uid = _safe_uid_as_int(getattr(msg, "uid", None))
            if current_uid is not None:
                await _set_last_uid_compat(
                    provider.id,
                    current_uid,
                    session,
                    provider_config_id=provider_conf.id,
                    folder=getattr(msg, "folder_name", None),
                )
            return filepath
    logger.debug(
        f"В письме uid={msg.uid} нет вложений, соответствующих критерию"
    )
    return None


def _fetch_mailbox_messages(
    server_mail: str,
    email_account: str,
    email_password: str,
    main_box: str,
    port: int = IMAP_SERVER,
    ssl: bool = True,
):
    with _create_mailbox(server_mail, port, ssl).login(
        email_account, email_password
    ) as mailbox:
        mailbox.folder.set(main_box)
        messages = list(
            mailbox.fetch(
                AND(date_gte=_scheduled_price_email_since_date(), all=True),
                charset="utf-8",
                mark_seen=False,
            )
        )
        folder_name = normalize_imap_folder(main_box)
        for message in messages:
            setattr(message, "folder_name", folder_name)
        return messages


def _safe_uid_as_int(value: str | None) -> int | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text.isdigit():
        return None
    try:
        return int(text)
    except ValueError:
        return None


async def _fetch_resend_price_messages(
    account,
) -> tuple[list[_FetchedInboxMessage], datetime | None]:
    emails = await fetch_received_emails_for_address(
        api_key=account.resend_api_key,
        email=account.email,
        date_from=_scheduled_price_email_since_date(),
        received_after=getattr(account, "resend_last_received_at", None),
        timeout=getattr(account, "resend_timeout", None),
    )
    messages = []
    for item in emails:
        messages.append(
            _FetchedInboxMessage(
                # Resend returns a stable UUID for every received message.
                # Treat it exactly like an IMAP UID so the generic Inbox
                # does not save the same message again on every poll.
                uid=str(item.get("id") or "") or None,
                from_=_extract_email(item.get("from")),
                subject=str(item.get("subject") or ""),
                attachments=[
                    _FetchedAttachment(
                        att.get("filename"),
                        att.get("payload") or b"",
                    )
                    for att in (item.get("attachments") or [])
                ],
                date=item.get("created_at"),
                folder_name="RESEND",
                email_account_id=getattr(account, "id", None),
            )
        )
    last_received_at = emails[-1].get("created_at") if emails else None
    return messages, last_received_at


async def get_emails(
    session: AsyncSession,
    server_mail: str = EMAIL_HOST,
    email_account: str = EMAIL_NAME,
    email_password: str = EMAIL_PASSWORD,
    main_box: str = "INBOX",
    diagnostics: dict | None = None,
) -> list[tuple[Provider, str]]:
    """Скачивает прайсы поставщиков из почты.

    В ``diagnostics`` (если передан) складывается исход шага загрузки по
    каждой конфигурации, у поставщика которой сегодня были письма. Прежде
    этот шаг не оставлял никакого следа: конфигурация Кунцево четыре с
    половиной месяца ничего не загружала, и понять, на чём именно письмо
    отсеивается, можно было только чтением отладочного журнала.
    """
    downloaded_files = []
    # config_id -> исход отбора писем для этой конфигурации
    config_probe: dict[int, dict] = {}
    # Отправители, для которых поставщик не нашёлся. Без этого счёта
    # такие письма исчезали бесследно: у ALYANS адрес в карточке
    # отличался регистром, письма пропускались как чужие, и разбор
    # причин показывал пустоту.
    unknown_senders: dict[str, int] = {}
    all_emails = []
    resend_cursors: dict[int, object] = {}
    selected_candidates: dict[
        int,
        tuple[Provider, ProviderPriceListConfig, _FetchedInboxMessage],
    ] = {}
    provider_cache: dict[str, Provider | None] = {}
    provider_configs_cache: dict[int, list[ProviderPriceListConfig]] = {}
    config_last_uid_cache: dict[tuple[int, str | None], int] = {}
    accounts = await crud_email_account.get_active_by_purpose(
        session, "prices_in"
    )
    accounts = list(accounts or [])
    accounts_by_id = {
        int(account.id): account
        for account in accounts
        if getattr(account, "id", None) is not None
    }
    if session is not None:
        config_account_ids = (
            (
                await session.execute(
                    select(
                        ProviderPriceListConfig.incoming_email_account_id
                    ).where(
                        ProviderPriceListConfig.is_active.is_(True),
                        ProviderPriceListConfig.incoming_email_account_id.is_not(
                            None
                        ),
                    )
                )
            )
            .scalars()
            .all()
        )
        for account_id in config_account_ids:
            try:
                normalized_account_id = int(account_id)
            except (TypeError, ValueError):
                continue
            if normalized_account_id in accounts_by_id:
                continue
            extra_account = await crud_email_account.get(
                session, normalized_account_id
            )
            if not extra_account or not bool(extra_account.is_active):
                continue
            accounts.append(extra_account)
            accounts_by_id[normalized_account_id] = extra_account

    # Освобождаем соединение перед разбором почты. Дальше идёт самая
    # долгая часть работы — обход всех ящиков по IMAP, минуты и десятки.
    # Прежде сессия держала на это время открытую транзакцию, и Postgres
    # убивал её по idle_in_transaction_session_timeout (полчаса). Первый
    # же запрос после выборки падал с «connection is closed» — так
    # выглядела ошибка на поиске поставщика по informer@tochka.com.
    # Настройки пула тут не спасают: pool_pre_ping и pool_recycle
    # проверяют соединение при выдаче из пула, а это уже выдано.
    # expire_on_commit=False, поэтому загруженные учётные записи после
    # commit остаются пригодными и новую транзакцию не открывают.
    if session is not None:
        await session.commit()

    if accounts:
        for account in accounts:
            try:
                if (account.transport or "").strip().lower() == "resend_api":
                    if not account.resend_api_key:
                        logger.warning(
                            "Resend API key is missing "
                            "for prices_in account id=%s",
                            account.id,
                        )
                        continue
                    (
                        messages,
                        last_received_at,
                    ) = await _fetch_resend_price_messages(account)
                    all_emails.extend(messages)
                    if last_received_at is not None:
                        resend_cursors[account.id] = last_received_at
                    continue
                host = account.imap_host or server_mail
                if not host:
                    continue
                messages = []
                folders = resolve_imap_folders(
                    account.imap_folder,
                    getattr(account, "imap_additional_folders", None),
                    default=main_box or DEFAULT_IMAP_FOLDER,
                )
                for folder in folders:
                    folder_messages = await asyncio.to_thread(
                        _fetch_mailbox_messages,
                        host,
                        account.email,
                        account.password,
                        folder,
                        account.imap_port or IMAP_SERVER,
                        True,
                    )
                    for msg in folder_messages:
                        setattr(msg, "email_account_id", account.id)
                    messages.extend(folder_messages)
                messages = _dedupe_fetched_messages(messages)
                all_emails.extend(messages)
            except Exception as exc:
                logger.error(
                    "Price inbox fetch failed for account id=%s email=%s "
                    "transport=%s host=%s: %s",
                    getattr(account, "id", None),
                    getattr(account, "email", None),
                    getattr(account, "transport", None),
                    getattr(account, "imap_host", None) or server_mail,
                    exc,
                    exc_info=True,
                )
                continue
    else:
        all_emails = _dedupe_fetched_messages(
            await asyncio.to_thread(
                _fetch_mailbox_messages,
                server_mail,
                email_account,
                email_password,
                main_box,
                IMAP_SERVER,
                True,
            )
        )
    all_emails = _dedupe_fetched_messages(all_emails)
    logger.debug(f"Получено {len(all_emails)} писем за сегодня")
    for msg in all_emails:
        logger.debug(
            f"Письмо: uid={msg.uid}, from={msg.from_}, "
            f"date={msg.date}, subject={msg.subject}"
        )
        sender_email = _extract_email(msg.from_)
        if sender_email not in provider_cache:
            provider_cache[sender_email] = (
                await crud_provider.get_by_email_incoming_price(
                    session=session, email=sender_email
                )
            )
        provider = provider_cache[sender_email]
        if not provider:
            logger.debug(
                f"Провайдер для email {msg.from_} "
                f"не найден, пропускаем письмо uid={msg.uid}"
            )
            if sender_email:
                unknown_senders[sender_email] = (
                    unknown_senders.get(sender_email, 0) + 1
                )
            continue  # Если провайдера нет, пропускаем письмо

        # Получаем все конфигурации для данного провайдера
        if provider.id not in provider_configs_cache:
            provider_configs_cache[provider.id] = (
                await crud_provider_pricelist_config.get_configs(
                    provider_id=provider.id,
                    session=session,
                    only_active=True,
                )
            )
        provider_confs = provider_configs_cache[provider.id]
        if not provider_confs:
            logger.debug(
                f"Конфигураций для провайдера {provider.id} не найдена, "
                f"пропускаем письмо uid={msg.uid}"
            )
            continue

        for provider_conf in provider_confs:
            logger.debug("Config: %s", provider_conf)
            probe = config_probe.setdefault(
                int(provider_conf.id),
                {
                    "provider_id": int(provider.id),
                    "provider": getattr(provider, "name", None),
                    "config": (
                        getattr(provider_conf, "name_price", None)
                        or str(provider_conf.id)
                    ),
                    "pattern": (
                        getattr(provider_conf, "filename_pattern", None)
                        or getattr(provider_conf, "name_price", None)
                    ),
                    "name_mail": getattr(provider_conf, "name_mail", None),
                    "emails_seen": 0,
                    "emails_matched": 0,
                    "skipped_old_uid": 0,
                },
            )
            probe["emails_seen"] += 1
            if not _message_matches_provider_config(msg, provider_conf):
                # Что именно пришло и не подошло: без этого непонятно, менять
                # шаблон имени файла или письмо вообще не прайс.
                samples = probe.setdefault("unmatched_samples", [])
                if len(samples) < 3:
                    samples.append(
                        {
                            "subject": str(getattr(msg, "subject", "") or "")[:120],
                            "attachments": [
                                str(getattr(att, "filename", "") or "")[:120]
                                for att in (getattr(msg, "attachments", None) or [])
                            ][:5],
                        }
                    )
                continue
            probe["emails_matched"] += 1
            folder_name = getattr(msg, "folder_name", None)
            cache_key = (provider_conf.id, folder_name)
            if cache_key not in config_last_uid_cache:
                config_last_uid_cache[cache_key] = await _get_last_uid_compat(
                    provider_id=provider.id,
                    provider_config_id=provider_conf.id,
                    session=session,
                    folder=folder_name,
                )
            last_uid = config_last_uid_cache[cache_key]
            msg_uid_int = _safe_uid_as_int(getattr(msg, "uid", None))
            if msg_uid_int is not None and last_uid >= msg_uid_int:
                logger.debug(
                    "Старое UID = %s для config_id=%s, пропускаем письмо",
                    msg.uid,
                    provider_conf.id,
                )
                probe["skipped_old_uid"] += 1
                probe["last_uid"] = last_uid
                continue
            current = selected_candidates.get(provider_conf.id)
            if current is None or _message_sort_key(msg) > _message_sort_key(
                current[2]
            ):
                selected_candidates[provider_conf.id] = (
                    provider,
                    provider_conf,
                    msg,
                )
        if not any(
            provider_conf.id in selected_candidates
            and selected_candidates[provider_conf.id][2] is msg
            for provider_conf in provider_confs
        ):
            logger.debug(
                f"Письмо uid={msg.uid} не удовлетворило условиям загрузки"
            )
    for provider, provider_conf, msg in selected_candidates.values():
        probe = config_probe.get(int(provider_conf.id))
        if probe is not None:
            probe["chosen_uid"] = str(getattr(msg, "uid", "") or "")
            probe["chosen_subject"] = str(getattr(msg, "subject", "") or "")[:200]
        filepath = await download_new_price_provider(
            msg=msg,
            provider=provider,
            provider_conf=provider_conf,
            session=session,
        )
        if filepath:
            downloaded_files.append((provider, filepath, provider_conf))
            if probe is not None:
                probe["outcome"] = "downloaded"
                probe["file"] = os.path.basename(filepath)
        elif probe is not None:
            probe["outcome"] = "download_failed"
    if diagnostics is not None:
        for config_id, probe in config_probe.items():
            if "outcome" in probe:
                continue
            if probe["emails_matched"] == 0:
                probe["outcome"] = "no_matching_email"
            elif probe["skipped_old_uid"]:
                probe["outcome"] = "only_already_loaded_emails"
            else:
                probe["outcome"] = "not_selected"
        problems = [
            {"config_id": config_id, **probe}
            for config_id, probe in sorted(config_probe.items())
            if probe.get("outcome") != "downloaded"
        ]
        diagnostics["considered_configs"] = len(config_probe)
        diagnostics["downloaded"] = len(downloaded_files)
        diagnostics["problems"] = problems
        diagnostics["unknown_senders"] = [
            {"email": адрес, "emails": количество}
            for адрес, количество in sorted(
                unknown_senders.items(), key=lambda пара: -пара[1]
            )
        ]
        if problems:
            logger.info(
                "Шаг загрузки: без файла осталось конфигураций %s: %s",
                len(problems),
                "; ".join(
                    f"config_id={row['config_id']} ({row['config']}) "
                    f"{row['outcome']}"
                    for row in problems
                ),
            )
    if resend_cursors and session is not None:
        for account in accounts:
            if account.id in resend_cursors:
                account.resend_last_received_at = resend_cursors[account.id]
                session.add(account)
        await session.commit()
    return downloaded_files


def send_order_to_provider(order: Order, provider_email: str):
    order_items = [
        {
            "make_name": item.autopart.brand.name,
            "oem": item.autopart.oem_number,
            "detail_name": item.autopart.name,
            "qnt": item.quantity,
            "cost": float(item.price),
            "sum": item.quantity * float(item.price),
        }
        for item in order.order_items
    ]
    total_sum = sum(item["sum"] for item in order_items)
    env = Environment(loader=FileSystemLoader("email_form"))
    template = env.get_template("from_order_email.html")
    html_body = template.render(
        customer_title=order.provider.name,
        order_id=order.id,
        order_items=order_items,
        total_sum=total_sum,
    )
    buffer = BytesIO()
    pd.DataFrame(order_items).to_excel(buffer, index=False, sheet_name="Order")
    buffer.seek(0)
    send_email_with_attachment(
        to_email=provider_email,
        subject=f"Заказ №{order.id}",
        body=html_body,
        attachment_filename=f"order_{order.id}.xlsx",
        attachment_bytes=buffer.read(),
        is_html=True,
    )

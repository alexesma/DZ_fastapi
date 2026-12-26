import asyncio
import base64
import hashlib
import logging
import os
import re
from collections import Counter
from contextlib import suppress
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from email import message_from_bytes
from email.header import decode_header
from email.utils import parseaddr
from html import escape
from io import BytesIO
from typing import Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import aiofiles
import httpx
import pandas as pd

import dz_fastapi.core.imap_patch  # noqa: F401  (чтение больших писем по IMAP)

try:
    from imap_tools import AND, MailBox, MailBoxSsl
    from imap_tools.errors import MailboxFolderSelectError
except ImportError:  # pragma: no cover - fallback for older imap_tools
    from imap_tools import AND, MailBox

    MailBoxSsl = None
    try:
        from imap_tools.errors import MailboxFolderSelectError
    except ImportError:
        MailboxFolderSelectError = Exception
from openpyxl import Workbook, load_workbook
from openpyxl.styles import Alignment, Border, Font, Side
from openpyxl.utils import get_column_letter
from sqlalchemy import delete, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import joinedload, selectinload
from sqlalchemy.sql import func

from dz_fastapi.api.validators import normalize_brand_name
from dz_fastapi.core.constants import IMAP_SERVER
from dz_fastapi.core.email_folders import (
    DEFAULT_IMAP_FOLDER,
    normalize_imap_folder,
    resolve_imap_folders,
)
from dz_fastapi.core.scheduler_settings import SCHEDULER_SETTING_DEFAULTS
from dz_fastapi.core.time import now_moscow
from dz_fastapi.crud.brand import brand_crud
from dz_fastapi.crud.customer_order import crud_customer_order, crud_customer_order_config
from dz_fastapi.crud.email_account import crud_email_account
from dz_fastapi.crud.partner import (
    crud_customer_pricelist,
    crud_customer_pricelist_config,
    crud_customer_pricelist_source,
    crud_pricelist,
)
from dz_fastapi.crud.settings import crud_customer_order_inbox_settings, crud_scheduler_setting
from dz_fastapi.models.autopart import AutoPart, preprocess_oem_number
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.cross import AutoPartCross
from dz_fastapi.models.notification import AppNotificationLevel
from dz_fastapi.models.partner import (
    CUSTOMER_ORDER_ITEM_STATUS,
    CUSTOMER_ORDER_SHIP_MODE,
    CUSTOMER_ORDER_STATUS,
    ORDER_TRACKING_SOURCE,
    STOCK_ORDER_STATUS,
    SUPPLIER_ORDER_STATUS,
    Customer,
    CustomerOrder,
    CustomerOrderConfig,
    CustomerOrderItem,
    CustomerPriceList,
    CustomerPriceListAutoPartAssociation,
    CustomerPriceListConfig,
    CustomerPriceListExportRow,
    CustomerPriceListPublishedAlias,
    CustomerPriceListSource,
    PriceList,
    PriceListAutoPartAssociation,
    Provider,
    ProviderPriceListConfig,
    StockOrder,
    StockOrderItem,
    SupplierOrder,
    SupplierOrderItem,
    SupplierReceipt,
    SupplierReceiptItem,
)
from dz_fastapi.services import supplier_api, tiss_orders
from dz_fastapi.services.credit_control import assert_customer_credit_available
from dz_fastapi.services.customer_order_identity import (
    canonical_order_number,
    clean_order_number,
    lock_customer_order_identity,
    match_customer_order,
)
from dz_fastapi.services.customer_order_routing import compare_order_pricelists
from dz_fastapi.services.email import (
    build_email_delivery_kwargs,
    send_email_with_attachment,
    send_via_resend_fallback,
)
from dz_fastapi.services.google_oauth import refresh_google_access_token
from dz_fastapi.services.lykmc import public_oem, rename_lykmc_rows, with_prefixed_oems
from dz_fastapi.services.notifications import create_admin_notifications
from dz_fastapi.services.process import (
    _apply_provider_mailing_brand_whitelist,
    _apply_source_filters,
    _apply_source_markups,
    _attach_catalog_filter_dimensions,
    _load_brand_filter_aliases,
    _uses_catalog_filter_rules,
    apply_provider_filters_to_dataframe,
    load_provider_filter_brand_aliases,
)
from dz_fastapi.services.resend_api import (
    fetch_received_email_by_id,
    fetch_received_emails_for_address,
)

logger = logging.getLogger("dz_fastapi")

EMAIL_NAME_ORDER = os.getenv("EMAIL_NAME_ORDERS")
EMAIL_PASSWORD_ORDER = os.getenv("EMAIL_PASSWORD_ORDERS")
EMAIL_HOST_ORDER = os.getenv("EMAIL_HOST_ORDERS")
EMAIL_FOLDER_ORDER = os.getenv("EMAIL_FOLDER_ORDERS", "INBOX")

ORDERS_UPLOAD_DIR = os.getenv("CUSTOMER_ORDERS_UPLOAD_DIR", "uploads/orders")
ORDERS_RESPONSE_DIR = os.getenv("CUSTOMER_ORDERS_RESPONSE_DIR", "uploads/orders/responses")
ORDERS_REPORT_DIR = os.getenv("CUSTOMER_ORDERS_REPORT_DIR", "uploads/orders/reports")
ORDERS_ERROR_DIR = os.getenv("CUSTOMER_ORDERS_ERROR_DIR", "uploads/orders/errors")
ORDERS_RETENTION_DAYS = int(os.getenv("CUSTOMER_ORDERS_REPORT_DAYS", 7))
ORDER_ERROR_DETAIL_MAX_LEN = 500
SUPPORTED_CUSTOMER_ORDER_EXTENSIONS = {"csv", "xls", "xlsx"}
CUSTOMER_ORDERS_FETCH_LIMIT = int(os.getenv("CUSTOMER_ORDERS_FETCH_LIMIT") or "0")
CUSTOMER_ORDERS_IMAP_TIMEOUT_SEC = max(
    5,
    int(os.getenv("CUSTOMER_ORDERS_IMAP_TIMEOUT_SEC", "30")),
)
CUSTOMER_ORDERS_IMAP_RETRIES = max(
    1,
    int(os.getenv("CUSTOMER_ORDERS_IMAP_RETRIES", "3")),
)
CUSTOMER_ORDERS_IMAP_RETRY_DELAY_SEC = max(
    1,
    int(os.getenv("CUSTOMER_ORDERS_IMAP_RETRY_DELAY_SEC", "5")),
)


def _customer_order_auto_reply_enabled() -> bool:
    if _customer_order_reply_override_email():
        return True
    return str(os.getenv("CUSTOMER_ORDER_AUTO_REPLY_ENABLED", "0")).strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }


def _customer_order_reply_override_email() -> Optional[str]:
    value = str(
        os.getenv(
            "CUSTOMER_ORDER_REPLY_OVERRIDE_EMAIL",
            "info@dragonzap.ru",
        )
    ).strip()
    return value or None


def _supplier_order_override_email() -> Optional[str]:
    value = str(
        os.getenv(
            "SUPPLIER_ORDER_OVERRIDE_EMAIL",
            "info@dragonzap.ru",
        )
    ).strip()
    return value or None


async def _supplier_order_override_email_from_settings(
    session: AsyncSession,
) -> Optional[str]:
    try:
        inbox_settings = await crud_customer_order_inbox_settings.get_or_create(session)
    except Exception:
        return _supplier_order_override_email()
    if not bool(getattr(inbox_settings, "supplier_order_stub_enabled", True)):
        return None
    configured_email = str(getattr(inbox_settings, "supplier_order_stub_email", "") or "").strip()
    if configured_email:
        return configured_email
    return _supplier_order_override_email()


async def _supplier_order_stub_address_from_settings(
    session: AsyncSession,
) -> Optional[str]:
    """Общий адрес заглушки; включается она в карточке поставщика."""
    try:
        inbox_settings = await crud_customer_order_inbox_settings.get_or_create(session)
    except Exception:
        return _supplier_order_override_email()
    configured_email = str(
        getattr(inbox_settings, "supplier_order_stub_email", "") or ""
    ).strip()
    return configured_email or _supplier_order_override_email()


async def _notify_admins(
    session: AsyncSession,
    *,
    title: str,
    message: str,
    level: str = AppNotificationLevel.INFO,
    link: str | None = None,
    commit: bool = False,
) -> None:
    try:
        await create_admin_notifications(
            session=session,
            title=title,
            message=message,
            level=level,
            link=link,
            commit=commit,
        )
    except Exception as exc:
        logger.error(
            "Failed to create admin notification: %s",
            exc,
            exc_info=True,
        )


def _create_mailbox(server_mail: str, port: int, ssl: bool = True, timeout: int = 30):
    if ssl and MailBoxSsl is not None:
        return MailBoxSsl(server_mail, port, timeout=timeout)
    return MailBox(server_mail, port, timeout=timeout)


@dataclass
class ParsedOrderRow:
    row_index: int
    oem: str
    brand: str
    name: Optional[str]
    requested_qty: int
    requested_price: Optional[float]


@dataclass
class OfferRow:
    autopart_id: int
    provider_id: int
    provider_config_id: Optional[int]
    quantity: int
    price: float
    supplier_price: float
    is_own_price: bool
    match_type: str = "direct"
    actual_oem: Optional[str] = None
    actual_brand: Optional[str] = None
    actual_name: Optional[str] = None
    vat_rate: Optional[float] = None
    alternatives: Tuple["OfferRow", ...] = ()
    pricelist_id: Optional[int] = None
    multiplicity: int = 1


@dataclass(frozen=True)
class OrderRowPlan:
    customer_price: Optional[float]
    price_diff_pct: float
    reject_reason: Optional[str]
    ship_qty: int
    reject_qty: int


@dataclass(frozen=True)
class OfferAllocation:
    offer: OfferRow
    quantity: int
    price_diff_pct: float


@dataclass(frozen=True)
class MultiOfferPlan:
    customer_price: Optional[float]
    allocations: Tuple[OfferAllocation, ...]
    reject_reason: Optional[str]
    reject_qty: int
    multiplicity_blocked: bool = False
    multiplicity: int = 1

    @property
    def ship_qty(self) -> int:
        return sum(allocation.quantity for allocation in self.allocations)


@dataclass(frozen=True)
class PriceOverrideContext:
    item: CustomerOrderItem
    order: CustomerOrder
    offer: OfferRow
    provider: Provider
    provider_order_config_id: Optional[int]
    requested_qty: int
    available_qty: int
    accepted_qty: int
    remaining_reject_qty: int
    supplier_price: float
    offer_price: float
    customer_price: float
    price_diff_pct: float
    actual_markup_pct: float
    actual_margin_pct: float
    planned_markup_pct: float
    price_warning_pct: float


def _optional_int(value) -> Optional[int]:
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return None


def _supplier_order_source_config_id(
    *,
    split_orders_by_pricelist: bool,
    provider_config_id: Optional[int],
) -> Optional[int]:
    """The grouping key stored on a generated supplier order."""
    if not split_orders_by_pricelist:
        return None
    return _optional_int(provider_config_id)


async def _get_or_create_open_supplier_order(
    session: AsyncSession,
    *,
    provider_id: int,
    provider_config_id: Optional[int],
) -> SupplierOrder:
    source_filter = (
        SupplierOrder.provider_config_id.is_(None)
        if provider_config_id is None
        else SupplierOrder.provider_config_id == provider_config_id
    )
    order_stmt = (
        select(SupplierOrder)
        .where(
            SupplierOrder.provider_id == provider_id,
            source_filter,
            SupplierOrder.status == SUPPLIER_ORDER_STATUS.NEW,
        )
        .order_by(SupplierOrder.created_at.asc())
        .limit(1)
        .with_for_update(of=SupplierOrder)
    )
    supplier_order = (await session.execute(order_stmt)).scalar_one_or_none()
    if supplier_order is not None:
        return supplier_order
    supplier_order = SupplierOrder(
        provider_id=provider_id,
        provider_config_id=provider_config_id,
        status=SUPPLIER_ORDER_STATUS.NEW,
    )
    session.add(supplier_order)
    await session.flush()
    return supplier_order


@dataclass(frozen=True)
class ConfirmedOwnCrossAlias:
    source_autopart_id: int
    source_oem: str
    source_brand: str
    advertised_oem: str
    advertised_brand: str


@dataclass
class SimpleAttachment:
    filename: Optional[str]
    payload: bytes


@dataclass
class SimpleMessage:
    uid: Optional[str]
    from_: str
    subject: str
    attachments: List[SimpleAttachment]
    text: Optional[str]
    html: Optional[str]
    external_id: Optional[str] = None
    received_at: Optional[datetime] = None
    folder_name: Optional[str] = None


async def _fetch_order_messages(
    server_mail: str,
    email_account: str,
    email_password: str,
    folder: str,
    date_from: date,
    mark_seen: bool,
    last_uid: Optional[int] = None,
    port: int = 993,
    ssl: bool = True,
    from_email: Optional[str] = None,
    allowed_senders: Optional[set[str]] = None,
    limit: Optional[int] = None,
    additional_uids: Optional[set[int]] = None,
) -> list:
    def _fetch():
        mailbox = _create_mailbox(
            server_mail, port, ssl, timeout=CUSTOMER_ORDERS_IMAP_TIMEOUT_SEC
        ).login(email_account, email_password)
        try:
            mailbox.folder.set(folder)
            fetched = None
            uid_sequence = [
                str(int(uid)) for uid in sorted(additional_uids or set()) if int(uid) > 0
            ]
            if last_uid and int(last_uid) > 0:
                uid_sequence.append(f"{int(last_uid) + 1}:*")
            if uid_sequence:
                uid_criteria = f"UID {','.join(uid_sequence)}"
                try:
                    fetched = mailbox.fetch(
                        uid_criteria,
                        mark_seen=mark_seen,
                    )
                except Exception as uid_exc:
                    logger.warning(
                        "UID fetch failed for order inbox %s "
                        "(folder=%s, criteria=%s). Fallback to date search: %s",
                        email_account,
                        folder,
                        uid_criteria,
                        uid_exc,
                    )
            if fetched is None:
                query_kwargs = {
                    "date_gte": date_from,
                    "all": True,
                }
                normalized_from = str(from_email or "").strip()
                if normalized_from:
                    query_kwargs["from_"] = normalized_from
                fetched = mailbox.fetch(
                    AND(**query_kwargs),
                    mark_seen=mark_seen,
                    charset="utf-8",
                )
            messages = []
            remaining = max(int(limit or 0), 0)
            normalized_allowed = {
                _extract_email(sender).lower()
                for sender in (allowed_senders or set())
                if _extract_email(sender)
            }
            for message in fetched:
                if normalized_allowed:
                    sender = _extract_email(getattr(message, "from_", None))
                    if sender.lower() not in normalized_allowed:
                        continue
                messages.append(message)
                if remaining and len(messages) >= remaining:
                    break
            folder_name = normalize_imap_folder(folder)
            for message in messages:
                setattr(message, "folder_name", folder_name)
            return messages
        finally:
            with suppress(Exception):
                mailbox.logout()

    for attempt in range(1, CUSTOMER_ORDERS_IMAP_RETRIES + 1):
        try:
            return await asyncio.to_thread(_fetch)
        except Exception as exc:
            if not _is_retryable_imap_fetch_error(exc) or attempt >= CUSTOMER_ORDERS_IMAP_RETRIES:
                raise
            delay = CUSTOMER_ORDERS_IMAP_RETRY_DELAY_SEC * attempt
            logger.warning(
                "Transient IMAP fetch error for %s (folder=%s). " "Retry %s/%s in %ss. Error: %s",
                email_account,
                folder,
                attempt,
                CUSTOMER_ORDERS_IMAP_RETRIES,
                delay,
                exc,
            )
            await asyncio.sleep(delay)
    return []


def _decode_header_value(value: Optional[str]) -> str:
    if not value:
        return ""
    parts = decode_header(value)
    decoded = ""
    for part, encoding in parts:
        if isinstance(part, bytes):
            try:
                decoded += part.decode(encoding or "utf-8", errors="ignore")
            except Exception:
                decoded += part.decode("utf-8", errors="ignore")
        else:
            decoded += str(part)
    return decoded


def _parse_raw_email(raw_bytes: bytes) -> SimpleMessage:
    msg = message_from_bytes(raw_bytes)
    subject = _decode_header_value(msg.get("Subject"))
    from_value = _decode_header_value(msg.get("From"))
    text = None
    html = None
    attachments: List[SimpleAttachment] = []
    for part in msg.walk():
        content_disposition = part.get_content_disposition()
        filename = part.get_filename()
        content_type = part.get_content_type()
        if content_disposition == "attachment" or filename:
            payload = part.get_payload(decode=True) or b""
            attachments.append(SimpleAttachment(filename, payload))
            continue
        if content_type == "text/plain" and text is None:
            payload = part.get_payload(decode=True) or b""
            charset = part.get_content_charset() or "utf-8"
            text = payload.decode(charset, errors="ignore")
        if content_type == "text/html" and html is None:
            payload = part.get_payload(decode=True) or b""
            charset = part.get_content_charset() or "utf-8"
            html = payload.decode(charset, errors="ignore")
    return SimpleMessage(
        uid=None,
        from_=from_value,
        subject=subject,
        attachments=attachments,
        text=text,
        html=html,
        external_id=None,
        received_at=None,
    )


async def _fetch_gmail_messages(
    account,
    date_from: date,
    label: Optional[str] = None,
    allowed_senders: Optional[set[str]] = None,
    limit: Optional[int] = None,
) -> List[SimpleMessage]:
    if not account.oauth_refresh_token:
        return []
    token_data = await refresh_google_access_token(account.oauth_refresh_token)
    access_token = token_data.get("access_token")
    if not access_token:
        raise RuntimeError("Google OAuth access token not returned")
    headers = {"Authorization": f"Bearer {access_token}"}
    query = f'after:{date_from.strftime("%Y/%m/%d")}'
    if label and label.upper() != "INBOX":
        query = f"{query} label:{label}"
    url = "https://gmail.googleapis.com/gmail/v1/users/me/messages"
    messages: List[SimpleMessage] = []
    normalized_allowed = {
        _extract_email(sender).lower()
        for sender in (allowed_senders or set())
        if _extract_email(sender)
    }
    page_token = None
    async with httpx.AsyncClient(timeout=20) as client:
        while True:
            remaining = None
            if limit and limit > 0:
                remaining = max(limit - len(messages), 0)
                if remaining <= 0:
                    break
            max_results = min(200, remaining) if remaining else 200
            params = {
                "q": query,
                "maxResults": max_results,
            }
            if page_token:
                params["pageToken"] = page_token
            response = await client.get(url, headers=headers, params=params)
            response.raise_for_status()
            payload = response.json()
            for item in payload.get("messages", []):
                message_id = item.get("id")
                if not message_id:
                    continue
                raw_response = await client.get(
                    f"{url}/{message_id}",
                    headers=headers,
                    params={"format": "raw"},
                )
                raw_response.raise_for_status()
                raw_payload = raw_response.json()
                raw_data = raw_payload.get("raw")
                if not raw_data:
                    continue
                raw_bytes = base64.urlsafe_b64decode(raw_data + "==")
                parsed_message = _parse_raw_email(raw_bytes)
                sender = _extract_email(parsed_message.from_)
                if normalized_allowed and sender.lower() not in normalized_allowed:
                    continue
                messages.append(parsed_message)
                messages[-1].external_id = str(message_id)
                messages[-1].folder_name = normalize_imap_folder(label)
                if limit and limit > 0 and len(messages) >= limit:
                    break
            if limit and limit > 0 and len(messages) >= limit:
                break
            page_token = payload.get("nextPageToken")
            if not page_token:
                break
    return messages


def _safe_uid_as_int(value: Optional[str]) -> Optional[int]:
    if value is None:
        return None
    text = str(value).strip()
    if not text.isdigit():
        return None
    try:
        return int(text)
    except ValueError:
        return None


async def _fetch_resend_messages(
    account,
    date_from: date,
    allowed_senders: Optional[set[str]] = None,
    limit: Optional[int] = None,
    cursor_attribute: Optional[str] = "resend_last_received_at",
    body_senders: Optional[set[str]] = None,
) -> List[SimpleMessage]:
    if not account.resend_api_key:
        return []
    emails = await fetch_received_emails_for_address(
        api_key=account.resend_api_key,
        email=account.email,
        date_from=date_from,
        received_after=(
            getattr(account, cursor_attribute, None)
            if cursor_attribute
            else None
        ),
        timeout=getattr(account, "resend_timeout", None),
    )
    messages: List[SimpleMessage] = []
    normalized_allowed = {
        _extract_email(sender).lower()
        for sender in (allowed_senders or set())
        if _extract_email(sender)
    }
    for item in emails:
        sender = _extract_email(item.get("from"))
        if normalized_allowed and sender.lower() not in normalized_allowed:
            continue
        # Список писем Resend не содержит текста — его отдаёт только запрос
        # одного письма. Пустой body_senders — значит, нужен текст всех.
        if (
            body_senders is not None
            and (
                not body_senders
                or parseaddr(str(item.get("from") or ""))[1].lower() in body_senders
            )
            and not (item.get("text") or item.get("html"))
        ):
            full = await fetch_received_email_by_id(
                api_key=account.resend_api_key,
                email_id=str(item.get("id")),
                timeout=getattr(account, "resend_timeout", None),
                include_attachments=False,
            )
            item = {**item, "text": full.get("text"), "html": full.get("html")}
        messages.append(
            SimpleMessage(
                uid=None,
                from_=sender,
                subject=str(item.get("subject") or ""),
                attachments=[
                    SimpleAttachment(
                        att.get("filename"),
                        att.get("payload") or b"",
                    )
                    for att in (item.get("attachments") or [])
                ],
                text=item.get("text"),
                html=item.get("html"),
                external_id=str(item.get("id") or ""),
                received_at=item.get("created_at"),
            )
        )
        if limit and limit > 0 and len(messages) >= limit:
            break
    return messages


def _remaining_customer_orders_fetch_limit(
    current_count: int,
) -> Optional[int]:
    if CUSTOMER_ORDERS_FETCH_LIMIT <= 0:
        return None
    return max(CUSTOMER_ORDERS_FETCH_LIMIT - current_count, 0)


def _customer_orders_fetch_limit_reached(current_count: int) -> bool:
    return CUSTOMER_ORDERS_FETCH_LIMIT > 0 and current_count >= (CUSTOMER_ORDERS_FETCH_LIMIT)


def _match_pattern(pattern: Optional[str], value: Optional[str]) -> bool:
    if not pattern:
        return True
    if not value:
        return False
    try:
        return re.search(pattern, value, flags=re.IGNORECASE) is not None
    except re.error:
        return pattern.lower() in value.lower()


def _order_attachment_extension(attachment) -> str:
    filename = str(getattr(attachment, "filename", "") or "").strip()
    return filename.rsplit(".", 1)[-1].lower() if "." in filename else ""


def _select_order_attachment(config: CustomerOrderConfig, attachments: list):
    attachments = list(attachments or [])
    if not attachments:
        return None

    filename_pattern = str(config.order_filename_pattern or "").strip()
    if filename_pattern:
        for attachment in attachments:
            if _match_pattern(filename_pattern, getattr(attachment, "filename", None)):
                return attachment

    tabular_attachments = [
        attachment
        for attachment in attachments
        if _order_attachment_extension(attachment) in SUPPORTED_CUSTOMER_ORDER_EXTENSIONS
    ]
    if len(tabular_attachments) == 1:
        return tabular_attachments[0]
    if filename_pattern:
        return None
    if tabular_attachments:
        return tabular_attachments[0]
    return attachments[0]


def _extract_email(value: Optional[str]) -> str:
    if not value:
        return ""
    match = re.search(r"[\\w\\.-]+@[\\w\\.-]+\\.[\\w]+", value)
    return match.group(0).lower() if match else value.lower()


def _is_too_many_connections_error(exc: Exception) -> bool:
    text = str(exc).lower()
    return "too many simultaneous connections" in text or "too many connections" in text


def _is_retryable_imap_fetch_error(exc: Exception) -> bool:
    if _is_too_many_connections_error(exc):
        return True
    text = str(exc).lower()
    retry_markers = (
        "socket error",
        "broken pipe",
        "socket error: eof",
        "command: uid => socket error: eof",
        "connection reset",
        "connection aborted",
        "server is closing this connection",
        "wrong version number",
        "eof occurred in violation of protocol",
        "unexpected eof while reading",
        "timed out",
        "timeout",
    )
    return any(marker in text for marker in retry_markers)


async def _get_out_account(session: AsyncSession, purpose: str):
    accounts = await crud_email_account.get_active_by_purpose(session, purpose)
    return accounts[0] if accounts else None


def _normalize_email_list(values: object) -> List[str]:
    if not values:
        return []
    if isinstance(values, str):
        raw_values = re.split(r"[;,]", values)
    elif isinstance(values, (list, tuple, set)):
        raw_values = values
    else:
        raw_values = [values]
    return list(
        dict.fromkeys(
            str(value).strip().lower()
            for value in raw_values
            if str(value).strip()
        )
    )


def _config_sender_emails(config: CustomerOrderConfig) -> list[str]:
    """Адреса отправителей настройки без повторов.

    Один и тот же адрес бывает и в ``order_email``, и в ``order_emails``.
    Раньше настройка попадала в список кандидатов письма дважды, система
    принимала её за две конкурирующие конфигурации и отказывалась выбирать
    прайс («одинаковый минимальный процент отказа»).
    """
    emails = _normalize_email_list(config.order_emails)
    if config.order_email:
        emails.append(config.order_email.strip().lower())
    return list(dict.fromkeys(email for email in emails if email))


def _normalize_email_account_ids(values) -> list[int]:
    if not values:
        return []
    result: list[int] = []
    seen: set[int] = set()
    for value in values:
        try:
            parsed = int(value)
        except (TypeError, ValueError):
            continue
        if parsed < 1 or parsed in seen:
            continue
        seen.add(parsed)
        result.append(parsed)
    return result


def _get_config_email_account_ids(config) -> list[int]:
    scoped_ids = _normalize_email_account_ids(getattr(config, "email_account_ids", None))
    if scoped_ids:
        return scoped_ids
    account_id = getattr(config, "email_account_id", None)
    if account_id is None:
        return []
    try:
        parsed = int(account_id)
    except (TypeError, ValueError):
        return []
    return [parsed] if parsed > 0 else []


def _config_has_email_account_scope(config) -> bool:
    return bool(_get_config_email_account_ids(config))


def _config_uses_multiple_email_accounts(config) -> bool:
    return len(_get_config_email_account_ids(config)) > 1


def _pick_configs_for_account(configs, account_id: Optional[int]):
    if not configs:
        return []
    if account_id is not None:
        matched = [cfg for cfg in configs if account_id in _get_config_email_account_ids(cfg)]
        if matched:
            return matched
        return [cfg for cfg in configs if not _config_has_email_account_scope(cfg)]
    return [cfg for cfg in configs if not _config_has_email_account_scope(cfg)]


def _filter_messages_by_senders(
    messages: List[object],
    allowed_senders: set[str],
) -> List[object]:
    if not allowed_senders:
        return list(messages)
    return [
        msg for msg in messages if _extract_email(getattr(msg, "from_", None)) in allowed_senders
    ]


def _message_sort_key(item: tuple[object, Optional[object]]) -> tuple:
    msg, inbox_account = item
    account_id = inbox_account.id if inbox_account else 0
    uid = _safe_uid_as_int(getattr(msg, "uid", None))
    message_dt = getattr(msg, "received_at", None) or getattr(msg, "date", None) or datetime.min
    if hasattr(message_dt, "isoformat"):
        message_dt = message_dt.isoformat()
    else:
        message_dt = str(message_dt)
    external_id = str(getattr(msg, "external_id", "") or "")
    return (
        account_id,
        0 if uid is not None else 1,
        uid if uid is not None else 0,
        message_dt,
        external_id,
    )


def _message_identity_key(item: tuple[object, Optional[object]]) -> tuple:
    msg, inbox_account = item
    account_id = inbox_account.id if inbox_account else 0
    external_id = str(getattr(msg, "external_id", "") or "").strip()
    if external_id:
        return ("external", account_id, external_id)
    message_dt = getattr(msg, "received_at", None) or getattr(msg, "date", None) or ""
    if hasattr(message_dt, "isoformat"):
        message_dt = message_dt.isoformat()
    attachments = tuple(
        sorted(
            str(getattr(att, "filename", "") or "").strip().lower()
            for att in (getattr(msg, "attachments", None) or [])
        )
    )
    return (
        "fallback",
        account_id,
        _extract_email(getattr(msg, "from_", None)).lower(),
        str(getattr(msg, "subject", "") or "").strip(),
        str(message_dt),
        attachments,
    )


def _dedupe_order_messages(
    items: list[tuple[object, Optional[object]]]
) -> list[tuple[object, Optional[object]]]:
    deduped: dict[tuple, tuple[object, Optional[object]]] = {}
    for item in items:
        key = _message_identity_key(item)
        current = deduped.get(key)
        if current is None or _message_sort_key(item) > _message_sort_key(current):
            deduped[key] = item
    return list(deduped.values())


_LISTED_ORDER_NUMBER_RE = re.compile(
    r"номер[а]?\s+заказ\w*\s*\(\s*([\w\-/]+)\s*\)", re.IGNORECASE,
)


def _strip_html(text: str) -> str:
    return re.sub(r"<[^>]+>", " ", text)


def _find_order_number_in_text(
    text: Optional[str],
    prefix: Optional[str],
    suffix: Optional[str],
) -> Optional[str]:
    if not text:
        return None
    if prefix or suffix:
        prefix_re = re.escape(prefix) if prefix else ""
        suffix_re = re.escape(suffix) if suffix else ""
        pattern = rf"{prefix_re}\s*([\w\-\/]+)\s*{suffix_re}"
        match = re.search(pattern, text)
        if match:
            return match.group(1)
    return None


def _normalize_oem_key(oem: Optional[str]) -> str:
    value = str(oem or "").strip()
    if not value:
        return ""
    return preprocess_oem_number(value)


def _canonicalize_brand_key(
    brand: Optional[str],
    brand_aliases: Optional[Dict[str, str]] = None,
) -> str:
    normalized = normalize_brand_name(str(brand or ""))
    if not normalized:
        return ""
    if not brand_aliases:
        return normalized
    return brand_aliases.get(normalized, normalized)


def _normalize_key(
    oem: Optional[str],
    brand: Optional[str],
    brand_aliases: Optional[Dict[str, str]] = None,
) -> Tuple[str, str]:
    return (
        _normalize_oem_key(oem),
        _canonicalize_brand_key(brand, brand_aliases),
    )


def _repair_cp1251_mojibake(
    value: Optional[object],
) -> Optional[str]:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    if re.search(r"[А-Яа-яЁё]", text):
        return text

    latin1_like_count = len(re.findall(r"[À-ÿ]", text))
    if latin1_like_count < 3:
        return text

    for source_encoding in ("latin1", "cp1252"):
        try:
            repaired = text.encode(source_encoding).decode("cp1251")
        except (UnicodeEncodeError, UnicodeDecodeError):
            continue
        if len(re.findall(r"[А-Яа-яЁё]", repaired)) >= latin1_like_count:
            return repaired
    return text


async def _load_brand_alias_map(
    session: AsyncSession,
) -> Dict[str, str]:
    alias_map: Dict[str, str] = {}
    brands = await brand_crud.get_multi_with_synonyms(session)
    canonical_map = brand_crud.build_canonical_brand_map(brands)
    for brand in brands:
        canonical = canonical_map.get(brand.id, brand)
        canonical_name = normalize_brand_name(canonical.name)
        if not canonical_name:
            continue
        alias_map[canonical_name] = canonical_name
        alias = normalize_brand_name(brand.name)
        if alias:
            alias_map[alias] = canonical_name
    return alias_map


def _safe_int(value: Optional[object]) -> Optional[int]:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        try:
            return int(value)
        except (TypeError, ValueError):
            return None
    try:
        value_str = str(value).strip()
        if value_str == "":
            return None
        return int(float(value_str.replace(",", ".")))
    except (TypeError, ValueError):
        return None


def _safe_float(value: Optional[object]) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    try:
        value_str = str(value).strip()
        if value_str == "":
            return None
        # Remove thousands separators: regular space,
        # non-breaking space (\xa0),
        # narrow no-break space ( ) — common in Russian/Excel number formats
        # e.g. "2 792,00" or "2\xa0792,00" → 2792.0
        cleaned = value_str.replace(" ", "").replace("\xa0", "").replace(" ", "").replace(",", ".")
        return float(cleaned)
    except (TypeError, ValueError):
        return None


def _parse_date(value: Optional[object]) -> Optional[date]:
    if value is None:
        return None
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, datetime):
        return value.date()
    try:
        return pd.to_datetime(value).date()
    except (TypeError, ValueError):
        return None


def _configured_order_columns(config: CustomerOrderConfig) -> tuple[tuple[str, int], ...]:
    configured = (
        ("OEM", config.oem_col),
        ("Бренд", config.brand_col),
        ("Количество", config.qty_col),
        ("Наименование", config.name_col),
        ("Цена", config.price_col),
        ("Дата заказа", config.order_date_column),
        ("Номер заказа", config.order_number_column),
    )
    return tuple((name, int(column)) for name, column in configured if column is not None)


def _validate_order_columns(
    config: CustomerOrderConfig,
    *,
    column_count: int,
    format_name: str,
) -> None:
    missing_columns = [
        f"{name}={get_column_letter(column + 1)}"
        for name, column in _configured_order_columns(config)
        if column >= column_count
    ]
    if not missing_columns:
        return
    available = f"A–{get_column_letter(column_count)}" if column_count else "нет колонок"
    raise ValueError(
        f"Формат {format_name} изменился: в файле доступны колонки {available}, "
        f"но настройка ожидает {', '.join(missing_columns)}"
    )


def _empty_order_rows_error(
    config: CustomerOrderConfig,
    *,
    row_count: int,
    column_count: int,
    format_name: str,
    sheet_name: Optional[str] = None,
) -> ValueError:
    expected = ", ".join(
        f"{name}={get_column_letter(column + 1)}"
        for name, column in _configured_order_columns(config)
        if name in {"OEM", "Бренд", "Количество"}
    )
    sheet = f", лист «{sheet_name}»" if sheet_name else ""
    return ValueError(
        f"В {format_name} не распознано ни одной позиции: "
        f"строк {row_count}, колонок {column_count}{sheet}, "
        f"начало данных со строки {max(1, int(config.order_start_row or 1))}; "
        f"ожидаются {expected}. Проверьте настройки колонок и строку начала."
    )


def _extract_order_number(
    config: CustomerOrderConfig,
    subject: Optional[str],
    filename: Optional[str],
    body: Optional[str],
) -> Optional[str]:
    if config.order_number_regex_subject and subject:
        match = re.search(config.order_number_regex_subject, subject)
        if match:
            return match.group(0)
    if config.order_number_regex_body and body:
        match = re.search(config.order_number_regex_body, body)
        if match:
            return match.group(0)
    if config.order_number_regex_filename and filename:
        match = re.search(config.order_number_regex_filename, filename)
        if match:
            return match.group(0)
    source = (config.order_number_source or "").lower()
    sources = []
    if source in ("subject", "filename", "body"):
        sources = [source]
    else:
        sources = ["subject", "body", "filename"]

    for item in sources:
        if item == "subject":
            found = _find_order_number_in_text(
                subject, config.order_number_prefix, config.order_number_suffix
            )
        elif item == "body":
            found = _find_order_number_in_text(
                body, config.order_number_prefix, config.order_number_suffix
            )
        else:
            found = _find_order_number_in_text(
                filename,
                config.order_number_prefix,
                config.order_number_suffix,
            )
        if found:
            return found
    # так пишут заказы с сайтов клиентов: «номера заказов(294867710)»;
    # если номеров несколько, ни один не считаем номером заказа
    match = _LISTED_ORDER_NUMBER_RE.search(subject or "")
    return match.group(1) if match else None


def _message_received_at(msg) -> datetime:
    """Когда пришло письмо: проверка почты может идти на несколько часов позже."""
    received = getattr(msg, "received_at", None)
    if received:
        return received
    now = now_moscow()
    sent = getattr(msg, "date", None)
    # у письма без даты в заголовке imap_tools подставляет 1900 год
    if not isinstance(sent, datetime) or sent.year < 2000:
        return now
    if sent.tzinfo is None:
        sent = sent.replace(tzinfo=now.tzinfo)
    return min(sent, now)


def _parse_excel_order(
    file_bytes: bytes,
    config: CustomerOrderConfig,
) -> Tuple[List[ParsedOrderRow], Optional[date], Optional[str], BytesIO]:
    wb = load_workbook(BytesIO(file_bytes))
    ws = wb.active
    _validate_order_columns(
        config,
        column_count=ws.max_column,
        format_name="XLSX",
    )

    parsed_rows: List[ParsedOrderRow] = []
    order_date: Optional[date] = None
    order_number: Optional[str] = None

    oem_col = config.oem_col + 1
    brand_col = config.brand_col + 1
    name_col = config.name_col + 1 if config.name_col is not None else None
    qty_col = config.qty_col + 1
    price_col = config.price_col + 1 if config.price_col is not None else None
    order_date_col = config.order_date_column + 1 if config.order_date_column is not None else None
    order_date_row = int(config.order_date_row) if config.order_date_row is not None else None
    order_number_col = (
        config.order_number_column + 1 if config.order_number_column is not None else None
    )
    order_number_row = int(config.order_number_row) if config.order_number_row is not None else None

    start_row = max(1, int(config.order_start_row or 1))
    for row_idx, row in enumerate(ws.iter_rows(values_only=True), start=1):
        if (
            order_date is None
            and order_date_col is not None
            and (order_date_row is None or row_idx == order_date_row)
            and order_date_col - 1 < len(row)
        ):
            order_date = _parse_date(row[order_date_col - 1])
        if (
            order_number is None
            and order_number_col is not None
            and (order_number_row is None or row_idx == order_number_row)
            and order_number_col - 1 < len(row)
        ):
            value = row[order_number_col - 1]
            if value is not None and str(value).strip():
                order_number = clean_order_number(value)
        if row_idx < start_row:
            continue
        oem = row[oem_col - 1] if oem_col - 1 < len(row) else None
        brand = row[brand_col - 1] if brand_col - 1 < len(row) else None
        qty = row[qty_col - 1] if qty_col - 1 < len(row) else None
        if not oem or not brand or qty is None:
            continue
        requested_qty = _safe_int(qty)
        if requested_qty is None:
            continue
        name = None
        if name_col is not None and name_col - 1 < len(row):
            name = row[name_col - 1]
            name = _repair_cp1251_mojibake(name)
        requested_price = None
        if price_col is not None and price_col - 1 < len(row):
            requested_price = _safe_float(row[price_col - 1])
        parsed_rows.append(
            ParsedOrderRow(
                row_index=row_idx,
                oem=str(oem).strip(),
                brand=str(brand).strip(),
                name=name,
                requested_qty=requested_qty,
                requested_price=requested_price,
            )
        )

    if not parsed_rows:
        raise _empty_order_rows_error(
            config,
            row_count=ws.max_row,
            column_count=ws.max_column,
            format_name="XLSX",
            sheet_name=ws.title,
        )

    output = BytesIO()
    wb.save(output)
    output.seek(0)
    return parsed_rows, order_date, order_number, output


def _parse_csv_order(
    file_bytes: bytes,
    config: CustomerOrderConfig,
) -> Tuple[List[ParsedOrderRow], Optional[date], Optional[str], BytesIO]:
    df = pd.read_csv(BytesIO(file_bytes), header=None)
    _validate_order_columns(
        config,
        column_count=len(df.columns),
        format_name="CSV",
    )
    parsed_rows: List[ParsedOrderRow] = []
    order_date: Optional[date] = None
    order_number: Optional[str] = None

    start_row = max(1, int(config.order_start_row or 1))
    order_date_row = int(config.order_date_row) if config.order_date_row is not None else None
    order_number_row = int(config.order_number_row) if config.order_number_row is not None else None
    for idx, row in df.iterrows():
        row_num = idx + 1
        if (
            order_date is None
            and config.order_date_column is not None
            and (order_date_row is None or row_num == order_date_row)
        ):
            order_date = _parse_date(row[config.order_date_column])
        if (
            order_number is None
            and config.order_number_column is not None
            and (order_number_row is None or row_num == order_number_row)
        ):
            value = row[config.order_number_column]
            if not pd.isna(value) and str(value).strip():
                order_number = clean_order_number(value)
        if idx + 1 < start_row:
            continue
        oem = row[config.oem_col]
        brand = row[config.brand_col]
        qty = row[config.qty_col]
        if pd.isna(oem) or pd.isna(brand) or pd.isna(qty):
            continue
        requested_qty = _safe_int(qty)
        if requested_qty is None:
            continue
        name = None
        if config.name_col is not None:
            value = row[config.name_col]
            if not pd.isna(value):
                name = _repair_cp1251_mojibake(value)
        requested_price = None
        if config.price_col is not None:
            value = row[config.price_col]
            if not pd.isna(value):
                requested_price = _safe_float(value)
        parsed_rows.append(
            ParsedOrderRow(
                row_index=idx,
                oem=str(oem).strip(),
                brand=str(brand).strip(),
                name=name,
                requested_qty=requested_qty,
                requested_price=requested_price,
            )
        )

    if not parsed_rows:
        raise _empty_order_rows_error(
            config,
            row_count=len(df.index),
            column_count=len(df.columns),
            format_name="CSV",
        )

    output = BytesIO()
    df.to_csv(output, index=False, header=False)
    output.seek(0)
    return parsed_rows, order_date, order_number, output


def _parse_xls_order(
    file_bytes: bytes,
    config: CustomerOrderConfig,
) -> Tuple[List[ParsedOrderRow], Optional[date], Optional[str], BytesIO]:
    df = pd.read_excel(BytesIO(file_bytes), header=None, engine="xlrd")
    _validate_order_columns(
        config,
        column_count=len(df.columns),
        format_name="XLS",
    )

    parsed_rows: List[ParsedOrderRow] = []
    order_date: Optional[date] = None
    order_number: Optional[str] = None

    start_row = max(1, int(config.order_start_row or 1))
    order_date_row = int(config.order_date_row) if config.order_date_row is not None else None
    order_number_row = int(config.order_number_row) if config.order_number_row is not None else None
    for idx, row in df.iterrows():
        row_num = idx + 1
        if (
            order_date is None
            and config.order_date_column is not None
            and (order_date_row is None or row_num == order_date_row)
        ):
            order_date = _parse_date(row[config.order_date_column])
        if (
            order_number is None
            and config.order_number_column is not None
            and (order_number_row is None or row_num == order_number_row)
        ):
            value = row[config.order_number_column]
            if not pd.isna(value) and str(value).strip():
                order_number = clean_order_number(value)
        if idx + 1 < start_row:
            continue
        oem = row[config.oem_col]
        brand = row[config.brand_col]
        qty = row[config.qty_col]
        if pd.isna(oem) or pd.isna(brand) or pd.isna(qty):
            continue
        requested_qty = _safe_int(qty)
        if requested_qty is None:
            continue
        name = None
        if config.name_col is not None:
            value = row[config.name_col]
            if not pd.isna(value):
                name = _repair_cp1251_mojibake(value)
        requested_price = None
        if config.price_col is not None:
            value = row[config.price_col]
            if not pd.isna(value):
                requested_price = _safe_float(value)
        parsed_rows.append(
            ParsedOrderRow(
                # XLS преобразуется в XLSX перед заполнением ответа, поэтому
                # здесь нужна нумерация строк Excel, начинающаяся с единицы.
                row_index=idx + 1,
                oem=str(oem).strip(),
                brand=str(brand).strip(),
                name=name,
                requested_qty=requested_qty,
                requested_price=requested_price,
            )
        )

    if not parsed_rows:
        raise _empty_order_rows_error(
            config,
            row_count=len(df.index),
            column_count=len(df.columns),
            format_name="XLS",
        )

    output = BytesIO()
    df.to_excel(output, index=False, header=False)
    output.seek(0)
    return parsed_rows, order_date, order_number, output


def _parse_order_attachment(
    file_bytes: bytes,
    filename: str,
    config: CustomerOrderConfig,
) -> Tuple[List[ParsedOrderRow], Optional[date], Optional[str], BytesIO, str]:
    file_ext = (filename.rsplit(".", 1)[-1] if "." in filename else "").lower()
    if file_ext == "csv":
        parsed_rows, order_date, order_number, file_buffer = _parse_csv_order(file_bytes, config)
    elif file_ext == "xls":
        parsed_rows, order_date, order_number, file_buffer = _parse_xls_order(file_bytes, config)
    elif file_ext == "xlsx":
        parsed_rows, order_date, order_number, file_buffer = _parse_excel_order(file_bytes, config)
    else:
        raise ValueError(f'Неподдерживаемый тип файла: {file_ext or "unknown"}')
    return parsed_rows, order_date, order_number, file_buffer, file_ext


def _response_row_totals(
    items: List[CustomerOrderItem],
) -> Dict[int, Tuple[int, int, Optional[float]]]:
    """Return one customer-facing result for each original file row."""
    totals: Dict[int, Tuple[int, int, Optional[float]]] = {}
    for item in items:
        if item.row_index is None:
            continue
        ship_qty, reject_qty, ship_price = totals.get(item.row_index, (0, 0, None))
        ship_qty += max(int(item.ship_qty or 0), 0)
        reject_qty += max(int(item.reject_qty or 0), 0)
        if ship_price is None and item.ship_qty and item.requested_price is not None:
            ship_price = float(item.requested_price)
        totals[item.row_index] = (ship_qty, reject_qty, ship_price)
    return totals


def _apply_response_updates_excel(
    file_bytes: BytesIO,
    config: CustomerOrderConfig,
    items: List[CustomerOrderItem],
):
    wb = load_workbook(file_bytes)
    ws = wb.active
    qty_col = config.qty_col + 1
    ship_col = config.ship_qty_col + 1 if config.ship_qty_col is not None else None
    ship_price_col = config.ship_price_col + 1 if config.ship_price_col is not None else None
    reject_col = config.reject_qty_col + 1 if config.reject_qty_col is not None else None

    for row_index, (ship_qty, reject_qty, ship_price) in _response_row_totals(items).items():
        if config.ship_mode == CUSTOMER_ORDER_SHIP_MODE.REPLACE_QTY:
            ws.cell(row=row_index, column=qty_col).value = ship_qty
        elif config.ship_mode == CUSTOMER_ORDER_SHIP_MODE.WRITE_SHIP_QTY:
            if ship_col is None:
                raise ValueError("ship_qty_col is required for WRITE_SHIP_QTY")
            ws.cell(row=row_index, column=ship_col).value = ship_qty
        elif config.ship_mode == CUSTOMER_ORDER_SHIP_MODE.WRITE_REJECT_QTY:
            if reject_col is None:
                raise ValueError("reject_qty_col is required for WRITE_REJECT_QTY")
            ws.cell(row=row_index, column=reject_col).value = reject_qty
        if ship_price_col is not None:
            ws.cell(row=row_index, column=ship_price_col).value = ship_price

    output = BytesIO()
    wb.save(output)
    output.seek(0)
    return output


def _apply_response_updates_csv(
    file_bytes: BytesIO,
    config: CustomerOrderConfig,
    items: List[CustomerOrderItem],
):
    file_bytes.seek(0)
    df = pd.read_csv(file_bytes, header=None)
    if config.ship_price_col is not None:
        df[config.ship_price_col] = df[config.ship_price_col].astype(object)
    for row_index, (ship_qty, reject_qty, ship_price) in _response_row_totals(items).items():
        if config.ship_mode == CUSTOMER_ORDER_SHIP_MODE.REPLACE_QTY:
            df.iat[row_index, config.qty_col] = ship_qty
        elif config.ship_mode == CUSTOMER_ORDER_SHIP_MODE.WRITE_SHIP_QTY:
            if config.ship_qty_col is None:
                raise ValueError("ship_qty_col is required for WRITE_SHIP_QTY")
            df.iat[row_index, config.ship_qty_col] = ship_qty
        elif config.ship_mode == CUSTOMER_ORDER_SHIP_MODE.WRITE_REJECT_QTY:
            if config.reject_qty_col is None:
                raise ValueError("reject_qty_col is required for WRITE_REJECT_QTY")
            df.iat[row_index, config.reject_qty_col] = reject_qty
        if config.ship_price_col is not None:
            df.iat[row_index, config.ship_price_col] = (
                ship_price if ship_price is not None else ""
            )

    output = BytesIO()
    df.to_csv(output, index=False, header=False)
    output.seek(0)
    return output


async def _load_latest_customer_pricelist(
    session: AsyncSession,
    customer_id: int,
    customer_config_id: Optional[int] = None,
    normalized_oems: Optional[set[str]] = None,
    snapshot_id: Optional[int] = None,
) -> Optional[CustomerPriceList]:
    association_relation = CustomerPriceList.autopart_associations
    alias_relation = CustomerPriceList.published_aliases
    if normalized_oems is not None:
        normalized_oems = {oem for oem in normalized_oems if oem}
        matching_autopart_ids = select(AutoPart.id).where(AutoPart.oem_number.in_(normalized_oems))
        association_relation = association_relation.and_(
            CustomerPriceListAutoPartAssociation.autopart_id.in_(matching_autopart_ids)
        )
        alias_relation = alias_relation.and_(
            CustomerPriceListPublishedAlias.normalized_oem.in_(normalized_oems)
        )

    base_stmt = (
        select(CustomerPriceList)
        .where(CustomerPriceList.customer_id == customer_id)
        .options(
            selectinload(association_relation)
            .joinedload(CustomerPriceListAutoPartAssociation.autopart)
            .joinedload(AutoPart.brand),
            selectinload(alias_relation)
            .joinedload(CustomerPriceListPublishedAlias.source_autopart)
            .joinedload(AutoPart.brand),
        )
    )
    if customer_config_id is not None:
        base_stmt = base_stmt.where(CustomerPriceList.customer_config_id == customer_config_id)
    if snapshot_id is not None:
        result = await session.execute(base_stmt.where(CustomerPriceList.id == snapshot_id))
        return result.unique().scalars().first()
    ordering = (CustomerPriceList.date.desc(), CustomerPriceList.id.desc())
    # Действующим считаем и отправленный прайс, и собранный без рассылки:
    # клиент может заказывать через сайт, и тогда письма нет, а цены и
    # подстановка наших аналогов должны работать. Старые строки знают
    # только sent_at, поэтому проверяем оба поля.
    sent_result = await session.execute(
        base_stmt.where(
            or_(
                CustomerPriceList.published_at.is_not(None),
                CustomerPriceList.sent_at.is_not(None),
            )
        )
        .order_by(*ordering)
        .limit(1)
    )
    sent = sent_result.unique().scalars().first()
    if sent is not None:
        return sent
    # Compatibility only for price lists created before config/sent tracking.
    result = await session.execute(
        base_stmt.where(CustomerPriceList.customer_config_id.is_(None)).order_by(*ordering).limit(1)
    )
    return result.unique().scalars().first()


def _build_expected_price_map(
    pricelist: CustomerPriceList,
    brand_aliases: Optional[Dict[str, str]] = None,
) -> Dict:
    expected = {}
    for assoc in pricelist.autopart_associations:
        autopart = assoc.autopart
        if not autopart or not autopart.brand:
            continue
        key = _normalize_key(autopart.oem_number, autopart.brand.name, brand_aliases)
        expected[key] = float(assoc.price or 0)
    for alias in pricelist.published_aliases or []:
        key = _normalize_key(
            alias.advertised_oem,
            alias.advertised_brand,
            brand_aliases,
        )
        expected[key] = float(alias.price or 0)
    return expected


def _merge_published_dragonzap_alias_offers(
    pricelist: Optional[CustomerPriceList],
    offers: Dict[Tuple[str, str], OfferRow],
    brand_aliases: Optional[Dict[str, str]] = None,
) -> Dict[Tuple[str, str], OfferRow]:
    if pricelist is None or not pricelist.published_aliases:
        return offers
    merged = dict(offers)
    for alias in pricelist.published_aliases:
        source = alias.source_autopart
        if source is None or source.brand is None:
            continue
        source_key = _normalize_key(
            source.oem_number,
            source.brand.name,
            brand_aliases,
        )
        source_offer = offers.get(source_key)
        if source_offer is None or not source_offer.is_own_price:
            continue
        advertised_key = _normalize_key(
            alias.advertised_oem,
            alias.advertised_brand,
            brand_aliases,
        )
        if advertised_key in merged:
            continue
        merged[advertised_key] = OfferRow(
            autopart_id=source_offer.autopart_id,
            provider_id=source_offer.provider_id,
            provider_config_id=source_offer.provider_config_id,
            quantity=source_offer.quantity,
            price=source_offer.price,
            supplier_price=source_offer.supplier_price,
            is_own_price=True,
            match_type="dragonzap_cross",
            actual_oem=source_offer.actual_oem,
            actual_brand=source_offer.actual_brand,
            actual_name=source_offer.actual_name,
            pricelist_id=source_offer.pricelist_id,
        )
    return merged


def _merge_confirmed_own_cross_offers(
    aliases: List[ConfirmedOwnCrossAlias],
    offers: Dict[Tuple[str, str], OfferRow],
    brand_aliases: Optional[Dict[str, str]] = None,
) -> Dict[Tuple[str, str], OfferRow]:
    """Expose confirmed catalogue crosses for physical Dragonzap stock.

    A cross is deliberately allowed only when its source offer belongs to our
    own price. Supplier substitutions remain controlled by the customer's
    configured sources and cannot silently replace the requested item.
    """

    if not aliases or not offers:
        return offers
    merged = dict(offers)
    own_offers_by_autopart = {
        int(offer.autopart_id): offer
        for offer in offers.values()
        if offer.is_own_price and offer.quantity > 0 and offer.price > 0
    }
    for alias in aliases:
        source_offer = own_offers_by_autopart.get(int(alias.source_autopart_id))
        if source_offer is None:
            continue
        advertised_key = _normalize_key(
            alias.advertised_oem,
            alias.advertised_brand,
            brand_aliases,
        )
        if advertised_key in merged:
            continue
        merged[advertised_key] = OfferRow(
            autopart_id=source_offer.autopart_id,
            provider_id=source_offer.provider_id,
            provider_config_id=source_offer.provider_config_id,
            quantity=source_offer.quantity,
            price=source_offer.price,
            supplier_price=source_offer.supplier_price,
            is_own_price=True,
            match_type="confirmed_own_cross",
            actual_oem=source_offer.actual_oem or alias.source_oem,
            actual_brand=source_offer.actual_brand or alias.source_brand,
            actual_name=source_offer.actual_name,
            pricelist_id=source_offer.pricelist_id,
        )
    return merged


async def _load_confirmed_own_cross_aliases(
    session: AsyncSession,
    parsed_rows: List[ParsedOrderRow],
    brand_aliases: Optional[Dict[str, str]] = None,
) -> List[ConfirmedOwnCrossAlias]:
    requested_keys = {
        _normalize_key(row.oem, row.brand, brand_aliases)
        for row in parsed_rows
        if _normalize_oem_key(row.oem)
    }
    requested_oems = {key[0] for key in requested_keys}
    if not requested_oems:
        return []

    rows = (
        (
            await session.scalars(
                select(AutoPartCross)
                .options(
                    joinedload(AutoPartCross.source_autopart).joinedload(AutoPart.brand),
                    joinedload(AutoPartCross.cross_brand),
                )
                .where(
                    AutoPartCross.cross_oem_number.in_(requested_oems),
                )
            )
        )
        .unique()
        .all()
    )
    aliases: List[ConfirmedOwnCrossAlias] = []
    for cross in rows:
        source = cross.source_autopart
        cross_brand = cross.cross_brand
        source_brand = getattr(getattr(source, "brand", None), "name", None)
        advertised_brand = getattr(cross_brand, "name", None)
        if not source or not source_brand or not advertised_brand:
            continue
        advertised_key = _normalize_key(
            cross.cross_oem_number,
            advertised_brand,
            brand_aliases,
        )
        if advertised_key not in requested_keys:
            continue
        aliases.append(
            ConfirmedOwnCrossAlias(
                source_autopart_id=int(source.id),
                source_oem=str(source.oem_number),
                source_brand=str(source_brand),
                advertised_oem=str(cross.cross_oem_number),
                advertised_brand=str(advertised_brand),
            )
        )
    return aliases


def _make_virtual_own_source(
    config_id: int,
    provider_config: ProviderPriceListConfig,
) -> CustomerPriceListSource:
    source = CustomerPriceListSource(
        customer_config_id=config_id,
        provider_config_id=int(provider_config.id),
        enabled=True,
        markup=1.0,
        mask_price_quantity=False,
        brand_markups={},
        brand_filters={},
        position_filters={},
        min_price=None,
        max_price=None,
        min_quantity=None,
        max_quantity=None,
        additional_filters={},
    )
    source.provider_config = provider_config
    return source


async def _get_order_offer_sources(
    session: AsyncSession,
    config: CustomerPriceListConfig,
) -> List[CustomerPriceListSource]:
    """Return configured sources plus active own-price fallbacks.

    Our physical stock must remain eligible for fulfilling an order even when
    an administrator forgot to add one of the Dragonzap price configurations
    to an older customer card. The fallback is used only during order
    allocation; it does not silently change the customer's mailing settings.

    Only the base own-stock configuration (``use_for_order_insights``) is
    added. Other own configurations are derived prices: e.g. the Zzap price
    that re-publishes Cosmopart goods as our stock. Adding them made such
    items look like our physical stock for customers who never received that
    price (order 6961, TO05GS3011WS). If no config is marked as the base one,
    every active own config is added, as before.
    """

    sources = list(
        await crud_customer_pricelist_source.get_by_config_id(
            config_id=config.id,
            session=session,
        )
    )
    if session is None:  # Pure unit tests and offline price calculations.
        return sources
    configured_ids = {int(source.provider_config_id) for source in sources}
    own_configs = (
        await session.scalars(
            select(ProviderPriceListConfig)
            .join(Provider, Provider.id == ProviderPriceListConfig.provider_id)
            .options(selectinload(ProviderPriceListConfig.provider))
            .where(
                Provider.is_own_price.is_(True),
                ProviderPriceListConfig.is_active.is_(True),
            )
            .order_by(ProviderPriceListConfig.id.asc())
        )
    ).all()
    base_configs = [item for item in own_configs if item.use_for_order_insights]
    for provider_config in base_configs or own_configs:
        if int(provider_config.id) in configured_ids:
            continue
        sources.append(_make_virtual_own_source(int(config.id), provider_config))
    return sources


def _offer_multiplicity(value) -> int:
    try:
        return max(int(value), 1)
    except (TypeError, ValueError):
        return 1


async def _build_current_offers(
    session: AsyncSession,
    config: CustomerPriceListConfig,
    brand_aliases: Optional[Dict[str, str]] = None,
    required_oems: Optional[set[str]] = None,
) -> Dict[Tuple[str, str], OfferRow]:
    sources = await _get_order_offer_sources(session, config)
    brand_filter_aliases = (
        await _load_brand_filter_aliases(session) if session is not None else {}
    )
    provider_filter_brand_aliases = (
        await load_provider_filter_brand_aliases(session)
        if session is not None
        else {}
    )
    combined_data = []
    # Правила «Честный знак» и применимости считаются по справочнику; без этих
    # колонок apply_coefficient молча их пропускает, и позиция из исключённой
    # категории проходила в заказ, хотя в прайс клиента не попадала.
    catalog_filter_rules_enabled = _uses_catalog_filter_rules(config)
    catalog_filter_cache: dict = {}
    for source in sources:
        if not source.enabled:
            continue
        latest_pl = await crud_pricelist.get_latest_pricelist_by_config(
            session=session, provider_config_id=source.provider_config_id,
            active_only=True,
        )
        if not latest_pl:
            continue
        df = await crud_pricelist.fetch_pricelist_dataframe(
            latest_pl.id,
            session,
            oem_numbers=(
                with_prefixed_oems(required_oems) if required_oems else required_oems
            ),
        )
        if df.empty:
            continue
        df = apply_provider_filters_to_dataframe(
            df,
            getattr(source, "provider_config", None),
            brand_aliases=provider_filter_brand_aliases,
        )
        if df.empty:
            continue
        # Order allocation must see the same source rows that were eligible
        # for the customer export. Otherwise a hidden brand, position or
        # price/quantity range can leak back into an incoming order.
        df = _apply_provider_mailing_brand_whitelist(
            df,
            getattr(source, "provider_config", None),
        )
        df = _apply_source_filters(
            df,
            source,
            brand_filter_aliases=brand_filter_aliases,
        )
        if df.empty:
            continue
        # Keep the original supplier price from the provider price list.
        # Later we apply customer-facing markups to `price`, but supplier
        # orders must use this raw source price.
        df = df.copy()
        df["price"] = pd.to_numeric(df["price"], errors="coerce")
        df["supplier_price"] = df["price"]
        if catalog_filter_rules_enabled:
            df = await _attach_catalog_filter_dimensions(
                df, session, catalog_filter_cache
            )
        df = crud_customer_pricelist.apply_coefficient(
            df,
            config,
            apply_general_markup=False,
            brand_filter_aliases=brand_filter_aliases,
        )
        df = _apply_source_markups(df, config, source)
        provider_config = getattr(source, "provider_config", None)
        provider = getattr(provider_config, "provider", None)
        df["__provider_vat_rate"] = (
            getattr(provider, "vat_rate", None)
            if getattr(provider, "is_vat_payer", False)
            else None
        )
        combined_data.append(df)

    if not combined_data:
        return {}

    final_df = rename_lykmc_rows(pd.concat(combined_data, ignore_index=True))
    final_df["__normalized_oem"] = final_df["oem_number"].map(_normalize_oem_key)
    final_df["__normalized_brand"] = final_df["brand"].map(
        lambda brand: _canonicalize_brand_key(brand, brand_aliases)
    )

    grouped_offers: Dict[Tuple[str, str], List[OfferRow]] = {}
    for _, row in final_df.iterrows():
        key = (
            str(row.get("__normalized_oem") or ""),
            str(row.get("__normalized_brand") or ""),
        )
        supplier_price_raw = row.get("supplier_price")
        if pd.isna(supplier_price_raw):
            supplier_price_raw = row.get("price")
        supplier_price = float(supplier_price_raw) if pd.notna(supplier_price_raw) else 0.0
        vat_rate_raw = row.get("__provider_vat_rate")
        vat_rate = float(vat_rate_raw) if pd.notna(vat_rate_raw) else None
        grouped_offers.setdefault(key, []).append(OfferRow(
            autopart_id=int(row.get("autopart_id")),
            provider_id=int(row.get("provider_id")),
            provider_config_id=_optional_int(row.get("provider_config_id")),
            quantity=int(row.get("quantity") or 0),
            price=float(row.get("price") or 0),
            supplier_price=supplier_price,
            is_own_price=bool(row.get("is_own_price")),
            actual_oem=str(row.get("oem_number") or "").strip() or None,
            actual_brand=str(row.get("brand") or "").strip() or None,
            actual_name=str(row.get("name") or "").strip() or None,
            vat_rate=vat_rate,
            pricelist_id=_optional_int(row.get("pricelist_id")),
            multiplicity=_offer_multiplicity(row.get("multiplicity")),
        ))

    offers = {}
    for key, candidates in grouped_offers.items():
        # The same provider may publish overlapping price lists for one stock
        # pool. Keep one offer per provider so its quantity is not counted twice.
        candidates.sort(key=_offer_profit_rank)
        unique_providers = []
        seen_providers = set()
        for candidate in candidates:
            if candidate.provider_id in seen_providers:
                continue
            seen_providers.add(candidate.provider_id)
            unique_providers.append(candidate)
        primary = unique_providers[0]
        primary.alternatives = tuple(unique_providers[1:])
        offers[key] = primary
    return offers


SUPPLIER_STOCK_RESERVE_ENABLED = os.getenv(
    "CUSTOMER_ORDER_RESERVE_SUPPLIER_STOCK", "1"
).strip().lower() in {"1", "true", "yes", "on"}
_RESERVING_SUPPLIER_ORDER_STATUSES = (
    SUPPLIER_ORDER_STATUS.NEW,
    SUPPLIER_ORDER_STATUS.SCHEDULED,
    SUPPLIER_ORDER_STATUS.SENT,
    SUPPLIER_ORDER_STATUS.ERROR,
)


async def _load_reserved_supplier_stock(
    session: AsyncSession,
    offers: Dict[Tuple[str, str], OfferRow],
    *,
    exclude_order_id: Optional[int] = None,
) -> Dict[Tuple[int, int], int]:
    """Количество, уже заказанное у поставщика или со склада после загрузки прайса.

    Остаток в прайсе поставщика не знает про наши заказы, отправленные позже
    даты прайса. Без этой поправки два клиента подряд получали подтверждение
    на одну и ту же последнюю штуку. Результат — начальное значение
    ``allocated`` для раскладки (ключ: поставщик, запчасть).
    """
    if not SUPPLIER_STOCK_RESERVE_ENABLED or session is None:
        return {}
    candidates = {
        (int(offer.provider_id), int(offer.autopart_id)): offer.pricelist_id
        for primary in offers.values()
        for offer in (primary, *primary.alternatives)
    }
    own_keys = {
        (int(offer.provider_id), int(offer.autopart_id))
        for primary in offers.values()
        for offer in (primary, *primary.alternatives)
        if offer.is_own_price
    }
    pricelist_ids = {pid for pid in candidates.values() if pid is not None}
    if not candidates or not pricelist_ids:
        return {}
    price_rows = (
        await session.execute(
            select(PriceList.id, PriceList.created_at, PriceList.date).where(
                PriceList.id.in_(pricelist_ids)
            )
        )
    ).all()
    # Прайс учитывает заказы, отправленные до его загрузки; без времени
    # загрузки (старые записи) берём начало дня даты прайса.
    price_since: Dict[int, datetime] = {}
    for pricelist_id, loaded_at, price_date in price_rows:
        if loaded_at is not None:
            price_since[int(pricelist_id)] = _as_moscow(loaded_at)
        elif price_date is not None:
            price_since[int(pricelist_id)] = datetime.combine(
                price_date, datetime.min.time(), tzinfo=ZoneInfo("Europe/Moscow"),
            )
    if not price_since:
        return {}
    ordered_qty = func.coalesce(
        SupplierOrderItem.confirmed_quantity, SupplierOrderItem.quantity
    )
    stmt = (
        select(
            SupplierOrder.provider_id,
            SupplierOrderItem.autopart_id,
            SupplierOrder.created_at,
            ordered_qty,
        )
        .select_from(SupplierOrderItem)
        .join(SupplierOrder, SupplierOrder.id == SupplierOrderItem.supplier_order_id)
        .outerjoin(
            CustomerOrderItem,
            CustomerOrderItem.id == SupplierOrderItem.customer_order_item_id,
        )
        .where(
            SupplierOrder.status.in_(_RESERVING_SUPPLIER_ORDER_STATUSES),
            SupplierOrder.provider_id.in_({key[0] for key in candidates}),
            SupplierOrderItem.autopart_id.in_({key[1] for key in candidates}),
            SupplierOrder.created_at >= min(price_since.values()),
        )
    )
    if exclude_order_id is not None:
        stmt = stmt.where(
            or_(
                SupplierOrderItem.customer_order_item_id.is_(None),
                CustomerOrderItem.order_id != exclude_order_id,
            )
        )
    reserved: Dict[Tuple[int, int], int] = {}
    for provider_id, autopart_id, created_at, quantity in (await session.execute(stmt)).all():
        key = (int(provider_id), int(autopart_id))
        since = price_since.get(candidates.get(key))
        if since is None or created_at is None or _as_moscow(created_at) < since:
            continue
        reserved[key] = reserved.get(key, 0) + max(int(quantity or 0), 0)
    if own_keys:
        # Свой склад: прайс тоже не знает про складские заказы, созданные
        # после его загрузки.
        own_by_part = {part_id: provider_id for provider_id, part_id in own_keys}
        stock_stmt = (
            select(StockOrderItem.autopart_id, StockOrder.created_at, StockOrderItem.quantity)
            .join(StockOrder, StockOrder.id == StockOrderItem.stock_order_id)
            .outerjoin(
                CustomerOrderItem,
                CustomerOrderItem.id == StockOrderItem.customer_order_item_id,
            )
            .where(
                StockOrder.status.not_in(
                    (STOCK_ORDER_STATUS.ERROR, STOCK_ORDER_STATUS.CANCELLED)
                ),
                StockOrderItem.autopart_id.in_(set(own_by_part)),
                StockOrder.created_at >= min(price_since.values()),
            )
        )
        if exclude_order_id is not None:
            stock_stmt = stock_stmt.where(
                or_(
                    StockOrderItem.customer_order_item_id.is_(None),
                    CustomerOrderItem.order_id != exclude_order_id,
                )
            )
        for autopart_id, created_at, quantity in (await session.execute(stock_stmt)).all():
            key = (own_by_part[int(autopart_id)], int(autopart_id))
            since = price_since.get(candidates.get(key))
            if since is None or created_at is None or _as_moscow(created_at) < since:
                continue
            reserved[key] = reserved.get(key, 0) + max(int(quantity or 0), 0)
    return reserved


def _offer_profit_rank(offer: OfferRow) -> tuple:
    """Prefer own stock, then the lowest purchase cost after input VAT."""
    rate = offer.vat_rate or 0
    net_cost = (
        offer.supplier_price / (1 + rate / 100)
        if 0 < rate <= 100
        else offer.supplier_price
    )
    return (
        0 if offer.is_own_price else 1,
        net_cost,
        offer.price,
        offer.provider_id,
        offer.provider_config_id or 0,
    )


def _resolve_customer_target_price(
    expected_price: Optional[float],
    requested_price: Optional[float],
    offer: Optional[OfferRow],
) -> Optional[float]:
    if requested_price is not None and requested_price > 0:
        return float(requested_price)
    if expected_price is not None and expected_price > 0:
        return float(expected_price)
    if offer and offer.price and offer.price > 0:
        return float(offer.price)
    return None


def _compute_price_diff_pct(customer_price: float, offered_price: float) -> float:
    if customer_price <= 0 or offered_price <= 0:
        return 0.0
    if customer_price >= offered_price:
        return 0.0
    return ((offered_price - customer_price) / offered_price) * 100


def _plan_customer_order_row(config, row, offer, expected_price, allocated):
    """Shared dry-run/processing decision; only mutates the in-memory allocation."""
    price = _resolve_customer_target_price(expected_price, row.requested_price, offer)
    diff = _compute_price_diff_pct(price, offer.price) if price and offer else 0.0
    reason = None
    if not offer:
        reason = "NO_OFFER"
    elif not price or price <= 0:
        reason = "NO_TARGET_PRICE"
    elif not offer.is_own_price and diff > (config.price_warning_pct or 5.0):
        reason = "PRICE_TOO_HIGH"
    if reason:
        return OrderRowPlan(price, diff, reason, 0, row.requested_qty)
    key = int(offer.autopart_id)
    used = allocated.get(key, 0)
    ship_qty = min(row.requested_qty, max(int(offer.quantity or 0) - used, 0))
    allocated[key] = used + ship_qty
    return OrderRowPlan(price, diff, None, ship_qty, max(row.requested_qty - ship_qty, 0))


def _plan_customer_order_allocations(
    config,
    row: ParsedOrderRow,
    primary: Optional[OfferRow],
    expected_price: Optional[float],
    allocated: dict[tuple[int, int], int],
) -> MultiOfferPlan:
    """Fill a customer row from eligible suppliers without sharing their stocks."""
    customer_price = _resolve_customer_target_price(
        expected_price, row.requested_price, primary,
    )
    if primary is None:
        return MultiOfferPlan(customer_price, (), "NO_OFFER", row.requested_qty)
    if not customer_price or customer_price <= 0:
        return MultiOfferPlan(customer_price, (), "NO_TARGET_PRICE", row.requested_qty)

    remaining = row.requested_qty
    allocations = []
    has_acceptable_price = False
    multiplicity_blocked = False
    for offer in (primary, *primary.alternatives):
        diff = _compute_price_diff_pct(customer_price, offer.price)
        if not offer.is_own_price and diff > (config.price_warning_pct or 5.0):
            continue
        has_acceptable_price = True
        stock_key = (int(offer.provider_id), int(offer.autopart_id))
        available = max(int(offer.quantity or 0) - allocated.get(stock_key, 0), 0)
        quantity = min(remaining, available)
        step = 1 if offer.is_own_price else max(int(offer.multiplicity or 1), 1)
        if step > 1 and quantity > 0:
            # Поставщик продаёт только кратными партиями: докупить 1 шт при
            # кратности 4 нельзя, лишнее клиенту не подтверждаем.
            aligned = quantity - quantity % step
            if aligned < quantity:
                multiplicity_blocked = True
            quantity = aligned
        if quantity <= 0:
            continue
        allocations.append(OfferAllocation(offer, quantity, diff))
        allocated[stock_key] = allocated.get(stock_key, 0) + quantity
        remaining -= quantity
        if remaining == 0:
            break

    if allocations:
        reason = "PARTIAL_STOCK" if remaining else None
    elif not has_acceptable_price:
        reason = "PRICE_TOO_HIGH"
    elif multiplicity_blocked:
        reason = "MULTIPLICITY"
    else:
        reason = "ZERO_STOCK"
    return MultiOfferPlan(
        customer_price,
        tuple(allocations),
        reason,
        remaining,
        multiplicity_blocked=multiplicity_blocked,
        multiplicity=max(int(primary.multiplicity or 1), 1),
    )


def _offer_decision_snapshot(
    config,
    row: ParsedOrderRow,
    primary: Optional[OfferRow],
    customer_price: Optional[float],
    allocated: dict[tuple[int, int], int],
) -> dict:
    """Record what the routing engine actually saw for later diagnosis."""
    candidates = []
    for offer in (primary, *primary.alternatives) if primary else ():
        price_diff_pct = (
            _compute_price_diff_pct(customer_price, offer.price)
            if customer_price else None
        )
        stock_key = (int(offer.provider_id), int(offer.autopart_id))
        available_qty = max(int(offer.quantity or 0) - allocated.get(stock_key, 0), 0)
        if not customer_price:
            decision = "no_target_price"
        elif (not offer.is_own_price
              and price_diff_pct > (config.price_warning_pct or 5.0)):
            decision = "price_too_high"
        elif available_qty <= 0:
            decision = "no_stock"
        else:
            decision = "eligible"
        candidates.append({
            "provider_id": int(offer.provider_id),
            "provider_config_id": _optional_int(offer.provider_config_id),
            "pricelist_id": _optional_int(offer.pricelist_id),
            "supplier_price": float(offer.supplier_price or 0),
            "offer_price": float(offer.price or 0),
            "available_qty": available_qty,
            "multiplicity": int(offer.multiplicity or 1),
            "price_diff_pct": price_diff_pct,
            "decision": decision,
        })
    return {
        "evaluated_at": now_moscow().isoformat(),
        "requested_qty": row.requested_qty,
        "customer_price": customer_price,
        "price_warning_pct": float(config.price_warning_pct or 5.0),
        "candidates": candidates,
    }


def _compute_order_requested_total(
    parsed_rows: List[ParsedOrderRow],
) -> Optional[float]:
    total = 0.0
    has_price = False
    for row in parsed_rows:
        if row.requested_price is None:
            continue
        has_price = True
        total += float(row.requested_price) * int(row.requested_qty or 0)
    if not has_price:
        return None
    return round(total, 2)


def _normalized_order_number(value: object) -> str:
    return canonical_order_number(value)


def _order_item_money(value: object) -> str:
    if value in (None, ""):
        return ""
    try:
        return str(Decimal(str(value)).quantize(Decimal("0.01")))
    except (InvalidOperation, ValueError):
        return str(value).strip()


def _parsed_order_fingerprint(
    rows: List[ParsedOrderRow],
) -> tuple[tuple[str, str, int, str], ...]:
    return tuple(
        sorted(
            (
                str(row.oem or "").strip().casefold(),
                str(row.brand or "").strip().casefold(),
                int(row.requested_qty or 0),
                _order_item_money(row.requested_price),
            )
            for row in rows
        )
    )


def _order_core_fingerprint(
    rows: List[ParsedOrderRow] | list[CustomerOrderItem],
) -> tuple[tuple[str, int], ...]:
    quantities: Counter[str] = Counter()
    for row in rows:
        normalized_oem = preprocess_oem_number(str(getattr(row, "oem", "") or ""))
        if normalized_oem:
            quantities[normalized_oem] += int(getattr(row, "requested_qty", 0) or 0)
    return tuple(sorted(quantities.items()))


def _customer_order_requested_total(order: CustomerOrder) -> Optional[float]:
    total = 0.0
    has_price = False
    for item in order.items or []:
        if item.requested_price is None:
            continue
        has_price = True
        total += float(item.requested_price) * int(item.requested_qty or 0)
    return round(total, 2) if has_price else None


def _timestamps_are_close(
    first: Optional[datetime],
    second: Optional[datetime],
    *,
    max_minutes: int,
) -> bool:
    if first is None or second is None:
        return False
    try:
        return abs((first - second).total_seconds()) <= max_minutes * 60
    except TypeError:
        return False


async def _find_partssoft_order_duplicate(
    session: AsyncSession,
    *,
    customer_id: int,
    rows: List[ParsedOrderRow],
    order_number: Optional[str],
    order_date: Optional[date],
    received_at: Optional[datetime] = None,
    exclude_order_id: Optional[int] = None,
) -> Optional[CustomerOrder]:
    match = await _find_partssoft_order_duplicate_match(
        session,
        customer_id=customer_id,
        rows=rows,
        order_number=order_number,
        order_date=order_date,
        received_at=received_at,
        exclude_order_id=exclude_order_id,
    )
    return match.order if match is not None else None


async def _find_partssoft_order_duplicate_match(
    session: AsyncSession,
    *,
    customer_id: int,
    rows: List[ParsedOrderRow],
    order_number: Optional[str],
    order_date: Optional[date],
    received_at: Optional[datetime] = None,
    exclude_order_id: Optional[int] = None,
):
    stmt = (
        select(CustomerOrder)
        .options(selectinload(CustomerOrder.items))
        .where(
            CustomerOrder.customer_id == customer_id,
            CustomerOrder.external_source == "PARTS_SOFT",
            CustomerOrder.external_order_id.is_not(None),
        )
        .order_by(CustomerOrder.received_at.desc(), CustomerOrder.id.desc())
    )
    if exclude_order_id is not None:
        stmt = stmt.where(CustomerOrder.id != exclude_order_id)
    candidates = (await session.scalars(stmt)).unique().all()
    return match_customer_order(
        candidates,
        incoming_number=order_number,
        incoming_date=order_date,
        incoming_at=received_at,
        incoming_items=rows,
    )


def _get_response_ship_price_value(
    item: CustomerOrderItem,
    blank_value=None,
):
    if not (item.ship_qty and item.ship_qty > 0):
        return blank_value
    if item.requested_price is None:
        return blank_value
    return float(item.requested_price)


def _set_reject_reason(
    item: CustomerOrderItem,
    code: Optional[str],
    text: Optional[str],
) -> None:
    item.reject_reason_code = code or None
    item.reject_reason_text = _truncate_error_details(text)


def _clear_reject_reason(item: CustomerOrderItem) -> None:
    _set_reject_reason(item, None, None)


def _source_display_name(source) -> str:
    provider_config = getattr(source, "provider_config", None)
    provider = getattr(provider_config, "provider", None)
    provider_name = getattr(provider, "name", None) or (
        f"provider_config_id={source.provider_config_id}"
    )
    config_name = getattr(provider_config, "name_price", None)
    if config_name:
        return f"{provider_name} / {config_name}"
    return provider_name


def _describe_source_filter_rules(source) -> str:
    parts: List[str] = []
    if source.brand_filters:
        parts.append("brand_filters")
    if source.position_filters:
        parts.append("position_filters")
    if source.min_price is not None:
        parts.append(f"min_price={float(source.min_price):.2f}")
    if source.max_price is not None:
        parts.append(f"max_price={float(source.max_price):.2f}")
    if source.min_quantity is not None:
        parts.append(f"min_quantity={int(source.min_quantity)}")
    if source.max_quantity is not None:
        parts.append(f"max_quantity={int(source.max_quantity)}")
    if source.additional_filters:
        parts.append("additional_filters")
    return ", ".join(parts) if parts else "неизвестные правила"


def _merge_pricelist_filter_blocks(
    base: dict,
    override: Optional[dict],
) -> dict:
    merged = dict(base)
    if not override:
        return merged
    for key, value in override.items():
        merged[key] = value
    return merged


def _resolve_pricelist_filters_for_offer(
    config: CustomerPriceListConfig,
    provider_id: Optional[int],
    is_own_price: bool,
) -> dict:
    if config.default_filters:
        base = dict(config.default_filters)
    else:
        base = {
            "brand_filters": config.brand_filters,
            "category_filter": config.category_filter,
            "price_intervals": config.price_intervals,
            "position_filters": config.position_filters,
            "supplier_quantity_filters": (config.supplier_quantity_filters),
            "additional_filters": config.additional_filters,
        }

    if is_own_price:
        return _merge_pricelist_filter_blocks(base, config.own_filters)

    supplier_filters = config.supplier_filters or {}
    if provider_id is not None:
        override = supplier_filters.get(provider_id)
        if override is None:
            override = supplier_filters.get(str(provider_id))
        if override:
            return _merge_pricelist_filter_blocks(base, override)
    return _merge_pricelist_filter_blocks(base, config.other_filters)


def _describe_pricelist_filter_rules(filters_cfg: dict) -> str:
    parts: List[str] = []
    if filters_cfg.get("brand_filters"):
        parts.append("brand_filters")
    if filters_cfg.get("position_filters"):
        parts.append("position_filters")
    if filters_cfg.get("price_intervals"):
        parts.append("price_intervals")
    if filters_cfg.get("supplier_quantity_filters"):
        parts.append("supplier_quantity_filters")
    min_price = filters_cfg.get("min_price")
    if min_price is not None:
        parts.append(f"min_price={float(min_price):.2f}")
    max_price = filters_cfg.get("max_price")
    if max_price is not None:
        parts.append(f"max_price={float(max_price):.2f}")
    min_qty = filters_cfg.get("min_quantity")
    if min_qty is not None:
        parts.append(f"min_quantity={int(min_qty)}")
    max_qty = filters_cfg.get("max_quantity")
    if max_qty is not None:
        parts.append(f"max_quantity={int(max_qty)}")
    if filters_cfg.get("additional_filters"):
        parts.append("additional_filters")
    return ", ".join(parts) if parts else "неизвестные правила"


def _normalize_offer_dataframe_keys(
    df: pd.DataFrame,
    brand_aliases: Optional[Dict[str, str]] = None,
) -> pd.DataFrame:
    if df.empty:
        return df.copy()
    normalized = df.copy()
    normalized["__normalized_oem"] = normalized["oem_number"].map(_normalize_oem_key)
    normalized["__normalized_brand"] = normalized["brand"].map(
        lambda brand: _canonicalize_brand_key(brand, brand_aliases)
    )
    return normalized


async def _diagnose_missing_offer_reason(
    session: AsyncSession,
    pricelist_config: Optional[CustomerPriceListConfig],
    row: ParsedOrderRow,
    brand_aliases: Optional[Dict[str, str]] = None,
) -> tuple[str, str]:
    if not pricelist_config:
        return (
            "NO_LINKED_PRICELIST",
            "К заказу не привязана конфигурация клиентского прайса.",
        )

    sources = await _get_order_offer_sources(session, pricelist_config)
    enabled_sources = [source for source in sources if source.enabled]
    if not enabled_sources:
        return (
            "NO_LINKED_SOURCE",
            "У клиентского прайса нет активных источников предложений.",
        )

    key = _normalize_key(row.oem, row.brand, brand_aliases)
    brand_filter_aliases = await _load_brand_filter_aliases(session)
    diagnostics: List[str] = []
    filtered_out = False
    nonpositive_offer = False

    for source in enabled_sources:
        latest_pl = await crud_pricelist.get_latest_pricelist_by_config(
            session=session,
            provider_config_id=source.provider_config_id,
            active_only=True,
        )
        if not latest_pl:
            continue
        raw_df = await crud_pricelist.fetch_pricelist_dataframe(
            latest_pl.id,
            session,
            oem_numbers={key[0]},
        )
        if raw_df.empty:
            continue

        raw_df = _normalize_offer_dataframe_keys(raw_df, brand_aliases)
        raw_match = raw_df[
            (raw_df["__normalized_oem"] == key[0]) & (raw_df["__normalized_brand"] == key[1])
        ]
        if raw_match.empty:
            continue

        source_name = _source_display_name(source)
        numeric_raw = raw_match.copy()
        numeric_raw["price"] = pd.to_numeric(numeric_raw["price"], errors="coerce")
        numeric_raw["quantity"] = pd.to_numeric(numeric_raw["quantity"], errors="coerce")
        positive_raw = numeric_raw[(numeric_raw["price"] > 0) & (numeric_raw["quantity"] > 0)]
        if positive_raw.empty:
            diagnostics.append(
                f"{source_name}: предложение найдено, но цена или остаток " "неположительные."
            )
            nonpositive_offer = True
            continue

        filtered_df = _apply_provider_mailing_brand_whitelist(
            raw_df,
            getattr(source, "provider_config", None),
        )
        filtered_df = _apply_source_filters(
            filtered_df,
            source,
            brand_filter_aliases=brand_filter_aliases,
        )
        filtered_df = _normalize_offer_dataframe_keys(filtered_df, brand_aliases)
        filtered_match = filtered_df[
            (filtered_df["__normalized_oem"] == key[0])
            & (filtered_df["__normalized_brand"] == key[1])
        ]
        if filtered_match.empty:
            diagnostics.append(
                f"{source_name}: позиция исключена фильтрами источника "
                f"({_describe_source_filter_rules(source)})."
            )
            filtered_out = True
            continue

        first_match = positive_raw.iloc[0]
        provider_id_value = first_match.get("provider_id")
        own_flag_value = first_match.get("is_own_price")
        provider_id = int(provider_id_value) if pd.notna(provider_id_value) else None
        own_flag = bool(own_flag_value) if pd.notna(own_flag_value) else False

        if _uses_catalog_filter_rules(pricelist_config):
            filtered_df = await _attach_catalog_filter_dimensions(
                filtered_df, session, {}
            )
        config_filtered_df = crud_customer_pricelist.apply_coefficient(
            filtered_df,
            pricelist_config,
            apply_general_markup=False,
            provider_id=provider_id,
            is_own_price=own_flag,
            brand_filter_aliases=brand_filter_aliases,
        )
        config_filtered_df = _normalize_offer_dataframe_keys(config_filtered_df, brand_aliases)
        config_match = config_filtered_df[
            (config_filtered_df["__normalized_oem"] == key[0])
            & (config_filtered_df["__normalized_brand"] == key[1])
        ]
        if config_match.empty:
            pricelist_filters = _resolve_pricelist_filters_for_offer(
                pricelist_config,
                provider_id=provider_id,
                is_own_price=own_flag,
            )
            diagnostics.append(
                f"{source_name}: позиция исключена фильтрами клиентского "
                "прайса "
                f"({_describe_pricelist_filter_rules(pricelist_filters)})."
            )
            continue

        final_df = _apply_source_markups(config_filtered_df, pricelist_config, source)
        final_df = _normalize_offer_dataframe_keys(final_df, brand_aliases)
        final_match = final_df[
            (final_df["__normalized_oem"] == key[0]) & (final_df["__normalized_brand"] == key[1])
        ]
        if final_match.empty:
            diagnostics.append(
                f"{source_name}: предложение найдено, но не попало в "
                "итоговый набор офферов после обработки."
            )
            continue

        diagnostics.append(
            f"{source_name}: предложение есть в текущем прайсе, но итоговый "
            "подбор его не сопоставил со строкой заказа; требуется проверка."
        )

    if filtered_out:
        return "FILTERED_BY_SOURCE_RULE", " ".join(diagnostics[:2])
    if nonpositive_offer:
        return "NONPOSITIVE_OFFER", " ".join(diagnostics[:2])
    if diagnostics:
        if any("фильтрами клиентского прайса" in item for item in diagnostics):
            return "FILTERED_BY_PRICE_CONFIG", " ".join(diagnostics[:2])
        return "OFFER_MATCH_DIAGNOSTIC", " ".join(diagnostics[:2])
    return "NO_OFFER", "Нет предложения в подключенных источниках клиента."


def _format_order_amount(value: Optional[float]) -> str:
    if value is None:
        return "не определена"
    return f"{value:,.2f}".replace(",", " ")


def _truncate_error_details(reason: Optional[str]) -> Optional[str]:
    if not reason:
        return None
    reason = str(reason).strip()
    if not reason:
        return None
    return reason[:ORDER_ERROR_DETAIL_MAX_LEN]


def _order_source_storage_name(order_id: int, filename: Optional[str]) -> str:
    safe_name = os.path.basename(filename or "order.xlsx") or "order.xlsx"
    return f"{order_id}_{safe_name}"


def _order_source_storage_path(order: CustomerOrder) -> Optional[str]:
    if not order.id or not order.source_filename:
        return None
    return os.path.join(
        ORDERS_ERROR_DIR,
        _order_source_storage_name(order.id, order.source_filename),
    )


async def _save_order_source_file(
    order: CustomerOrder,
    payload: bytes,
) -> Optional[str]:
    path = _order_source_storage_path(order)
    if not path:
        return None
    os.makedirs(ORDERS_ERROR_DIR, exist_ok=True)
    async with aiofiles.open(path, "wb") as f:
        await f.write(payload)
    return path


async def _load_order_source_file(order: CustomerOrder) -> Optional[bytes]:
    path = _order_source_storage_path(order)
    if not path or not os.path.isfile(path):
        return None
    async with aiofiles.open(path, "rb") as f:
        return await f.read()


def _mark_inbox_account_received_at(
    inbox_account,
    received_at: Optional[datetime],
) -> bool:
    if (
        not inbox_account
        or (inbox_account.transport or "").strip().lower() != "resend_api"
        or not received_at
    ):
        return False
    inbox_account.resend_last_received_at = received_at
    return True


def _advance_config_last_uid(
    config: CustomerOrderConfig,
    uid: Optional[object],
    folder_name: Optional[str] = None,
    account_id: Optional[int] = None,
) -> bool:
    msg_uid_int = _safe_uid_as_int(uid)
    if msg_uid_int is None:
        return False
    config.last_uid = max(int(config.last_uid or 0), msg_uid_int)
    if folder_name:
        normalized_folder = normalize_imap_folder(folder_name)
        folder_uids = dict(config.folder_last_uids or {})
        parsed_account_id: Optional[int]
        try:
            parsed_account_id = int(account_id) if account_id is not None else None
        except (TypeError, ValueError):
            parsed_account_id = None
        if parsed_account_id and parsed_account_id > 0:
            scoped_key = f"{parsed_account_id}:{normalized_folder}"
            folder_uids[scoped_key] = msg_uid_int
            if not _config_uses_multiple_email_accounts(config):
                folder_uids[normalized_folder] = msg_uid_int
        else:
            folder_uids[normalized_folder] = msg_uid_int
        config.folder_last_uids = folder_uids
    return True


def _get_config_last_uid(
    config: CustomerOrderConfig,
    folder_name: Optional[str] = None,
    account_id: Optional[int] = None,
) -> int:
    if folder_name:
        folder_uids = dict(config.folder_last_uids or {})
        normalized_folder = normalize_imap_folder(folder_name)
        parsed_account_id: Optional[int]
        try:
            parsed_account_id = int(account_id) if account_id is not None else None
        except (TypeError, ValueError):
            parsed_account_id = None
        if parsed_account_id and parsed_account_id > 0:
            scoped_key = f"{parsed_account_id}:{normalized_folder}"
            scoped_uid = folder_uids.get(scoped_key)
            if scoped_uid is not None:
                try:
                    return int(scoped_uid)
                except (TypeError, ValueError):
                    pass
            if _config_uses_multiple_email_accounts(config):
                return 0
        folder_uid = folder_uids.get(normalized_folder)
        if folder_uid is not None:
            try:
                return int(folder_uid)
            except (TypeError, ValueError):
                pass
    return int(config.last_uid or 0)


def _mark_order_error(
    order: CustomerOrder,
    reason: Optional[str],
) -> None:
    order.status = CUSTOMER_ORDER_STATUS.ERROR
    order.processed_at = now_moscow()
    order.error_details = _truncate_error_details(reason)


def _build_order_reply_recipients(
    sender: Optional[str],
    config: CustomerOrderConfig,
    *,
    use_override: bool = True,
) -> str:
    recipients = set()
    if sender:
        recipients.add(sender)
    for email in _normalize_email_list(config.order_reply_emails):
        recipients.add(email)
    if use_override:
        override_email = _customer_order_reply_override_email()
        if override_email:
            return override_email
    return ",".join(sorted(recipients))


def _build_supplier_order_recipient(
    provider: Optional[Provider],
    *,
    use_override: bool = True,
) -> Optional[str]:
    if use_override:
        override_email = _supplier_order_override_email()
        if override_email:
            return override_email
    if provider and provider.email_contact:
        return provider.email_contact
    return None


async def _send_email_attachment_async(
    to_email: str,
    subject: str,
    body: str,
    attachment: bytes,
    filename: str,
    use_tls: bool,
    **kwargs,
):
    return await asyncio.to_thread(
        send_email_with_attachment,
        to_email,
        subject,
        body,
        attachment,
        filename,
        use_tls,
        **kwargs,
    )


def _supplier_order_print_code(order_id: int) -> str:
    return f"A{int(order_id):010d}"


def _supplier_order_attachment_filename(order_id: int) -> str:
    return f"МастерА{int(order_id):010d}.xlsx"


def _supplier_order_provider_alias(provider: Optional[Provider]) -> str:
    if not provider:
        return ""
    for raw_email in (
        getattr(provider, "email_contact", None),
        getattr(provider, "email_incoming_price", None),
    ):
        value = str(raw_email or "").strip()
        if "@" in value:
            local = value.split("@", 1)[0].strip()
            if local:
                return local.upper()
    return ""


def _format_numeric_for_excel(value: Optional[float]) -> object:
    if value is None:
        return ""
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return value
    if parsed.is_integer():
        return int(parsed)
    return round(parsed, 2)


def _supplier_order_clean_oem(oem: str) -> str:
    """Артикул для заказа поставщику: без дефисов, пробелов и прочих
    спецсимволов — только буквы и цифры."""
    return re.sub(r"[\W_]+", "", oem or "")


def _build_supplier_order_rows(
    order: SupplierOrder,
) -> tuple[list[dict[str, object]], int, float]:
    rows: list[dict[str, object]] = []
    total_qty = 0
    total_sum = 0.0
    for index, item in enumerate(order.items or [], start=1):
        autopart = item.autopart
        brand_name = autopart.brand.name if autopart and autopart.brand else ""
        oem_number = _supplier_order_clean_oem(
            item.oem_number or (autopart.oem_number if autopart else "") or ""
        )
        # LYKMC принимает заказ только по своему артикулу с префиксом.
        if autopart and public_oem(brand_name, autopart.oem_number):
            oem_number = _supplier_order_clean_oem(autopart.oem_number)
        part_name = item.autopart_name or (autopart.name if autopart else "") or ""
        quantity = int(item.quantity or 0)
        price = float(item.price) if item.price is not None else 0.0
        line_sum = round(quantity * price, 2)
        total_qty += quantity
        total_sum += line_sum
        rows.append(
            {
                "index": index,
                "brand": brand_name,
                "oem": oem_number,
                "comment": (
                    int(item.customer_order_item_id)
                    if item.customer_order_item_id is not None
                    else ""
                ),
                "name": part_name,
                "note": "",
                "qty": quantity,
                "price": _format_numeric_for_excel(price),
                "sum": _format_numeric_for_excel(line_sum),
                "price_code": "",
            }
        )
    return rows, total_qty, round(total_sum, 2)


def _build_supplier_order_attachment_bytes(
    *,
    order: SupplierOrder,
    rows: list[dict[str, object]],
    total_qty: int,
    total_sum: float,
) -> bytes:
    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "TDSheet"

    column_widths = [
        6.0,
        15.5,
        13.83,
        10.5,
        23.33,
        10.5,
        8.0,
        10.5,
        10.5,
        10.5,
    ]
    for index, width in enumerate(column_widths, start=1):
        sheet.column_dimensions[get_column_letter(index)].width = width

    row_heights = {
        1: 15.75,
        3: 15.75,
        5: 15.75,
        6: 11.25,
        8: 12.75,
        9: 12.75,
    }
    for row_idx, height in row_heights.items():
        sheet.row_dimensions[row_idx].height = height

    thin_side = Side(style="thin", color="000000")
    no_side = Side(style=None)

    def _make_border(
        *,
        left: bool = False,
        right: bool = False,
        top: bool = False,
        bottom: bool = False,
    ) -> Border:
        return Border(
            left=thin_side if left else no_side,
            right=thin_side if right else no_side,
            top=thin_side if top else no_side,
            bottom=thin_side if bottom else no_side,
        )

    font_title = Font(name="Arial", size=12)
    font_main = Font(name="Arial", size=10)
    font_small = Font(name="Arial", size=8)
    align_left = Alignment(horizontal="left", vertical="center")
    align_right = Alignment(horizontal="right", vertical="center")
    align_general = Alignment(horizontal="general", vertical="center")
    align_right_wrap = Alignment(
        horizontal="right",
        vertical="center",
        wrap_text=True,
    )

    order_datetime = order.created_at or now_moscow()
    order_datetime_text = order_datetime.strftime("%d.%m.%Y %H:%M:%S")
    provider_name = str(getattr(getattr(order, "provider", None), "name", "") or "").strip()
    provider_alias = _supplier_order_provider_alias(order.provider)
    provider_line = " ".join(part for part in [provider_name, provider_alias] if part).strip()
    provider_config_name = str(
        getattr(getattr(order, "provider_config", None), "name_price", "") or ""
    ).strip()
    if provider_config_name:
        provider_line = f"{provider_line} / {provider_config_name}".strip(" / ")

    sheet.merge_cells("H1:J1")
    cell_h1 = sheet["H1"]
    cell_h1.value = "Заказ поставщику"
    cell_h1.font = font_title
    cell_h1.alignment = align_right_wrap

    sheet["C3"].value = "Дата"
    sheet["C3"].font = font_main
    sheet["C3"].alignment = align_left
    sheet["C3"].border = _make_border(left=True, top=True, bottom=True)

    sheet.merge_cells("D3:E3")
    sheet["D3"].value = order_datetime_text
    sheet["D3"].font = font_title
    sheet["D3"].alignment = align_left
    sheet["D3"].border = _make_border(top=True, right=True, bottom=True)

    sheet["C5"].value = int(order.id)
    sheet["C5"].font = font_title
    sheet["C5"].alignment = align_left
    sheet["C5"].border = _make_border(
        left=True,
        right=True,
        top=True,
        bottom=True,
    )

    sheet["E5"].value = _supplier_order_print_code(order.id)
    sheet["E5"].font = font_title
    sheet["E5"].alignment = align_left
    sheet["E5"].border = _make_border(
        left=True,
        right=True,
        top=True,
        bottom=True,
    )

    sheet["E6"].value = provider_line
    sheet["E6"].font = font_small
    sheet["E6"].alignment = align_left
    sheet["E6"].border = _make_border(
        left=True,
        right=True,
        top=True,
        bottom=True,
    )

    sheet["F8"].value = "Итого:"
    sheet["F8"].font = font_main
    sheet["F8"].alignment = align_left
    sheet["G8"].value = total_qty
    sheet["G8"].font = font_main
    sheet["G8"].alignment = align_right
    sheet["G8"].number_format = "0.00"
    sheet["H8"].value = "RUR"
    sheet["H8"].font = font_main
    sheet["H8"].alignment = align_left
    sheet["I8"].value = round(total_sum, 2)
    sheet["I8"].font = font_main
    sheet["I8"].alignment = align_right
    sheet["I8"].number_format = "0.00"

    headers = [
        "№",
        "Производитель",
        "Номер детали",
        "Комментарий",
        "Наименование",
        "Примечание",
        "Кол-во",
        "Цена",
        "Сумма",
        "Прайс",
    ]
    for col_idx, title in enumerate(headers, start=1):
        cell = sheet.cell(row=9, column=col_idx)
        cell.value = title
        cell.font = font_main
        cell.alignment = align_left
        cell.border = _make_border(left=True, right=True, top=True)

    data_row_start = 10
    for index, row in enumerate(rows):
        row_idx = data_row_start + index
        sheet.row_dimensions[row_idx].height = 12.75
        values = [
            row["index"],
            row["brand"],
            row["oem"],
            row["comment"],
            row["name"],
            row["note"],
            row["qty"],
            row["price"],
            row["sum"],
            row["price_code"],
        ]
        for col_idx, value in enumerate(values, start=1):
            cell = sheet.cell(row=row_idx, column=col_idx, value=value)
            cell.font = font_main
            if col_idx in {1, 7, 8, 9}:
                cell.alignment = align_right
            elif col_idx == 3:
                cell.alignment = align_general
            else:
                cell.alignment = align_left
            cell.border = _make_border(left=True, right=True, bottom=True)

    output = BytesIO()
    workbook.save(output)
    return output.getvalue()


def _build_supplier_order_body_html(
    *,
    order: SupplierOrder,
    rows: list[dict[str, object]],
    total_qty: int,
    total_sum: float,
) -> str:
    order_datetime = order.created_at or now_moscow()
    order_datetime_text = order_datetime.strftime("%d.%m.%Y %H:%M:%S")
    provider_name = str(getattr(getattr(order, "provider", None), "name", "") or "").strip()
    provider_alias = _supplier_order_provider_alias(order.provider)
    provider_line = " ".join(part for part in [provider_name, provider_alias] if part).strip()
    provider_config_name = str(
        getattr(getattr(order, "provider_config", None), "name_price", "") or ""
    ).strip()
    if provider_config_name:
        provider_line = f"{provider_line} / {provider_config_name}".strip(" / ")
    row_lines = "".join(
        (
            "<tr>"
            f'<td>{escape(str(row["index"]))}</td>'
            f'<td>{escape(str(row["brand"] or ""))}</td>'
            f'<td>{escape(str(row["oem"] or ""))}</td>'
            f'<td>{escape(str(row["comment"] or ""))}</td>'
            f'<td>{escape(str(row["name"] or ""))}</td>'
            f'<td>{escape(str(row["note"] or ""))}</td>'
            f'<td>{escape(str(row["qty"] or ""))}</td>'
            f'<td>{escape(str(row["price"] or ""))}</td>'
            f'<td>{escape(str(row["sum"] or ""))}</td>'
            f'<td>{escape(str(row["price_code"] or ""))}</td>'
            "</tr>"
        )
        for row in rows
    )
    return (
        "<div>"
        f"<p><b>Заказ поставщику № {escape(str(order.id))}</b></p>"
        '<table cellspacing="0" cellpadding="2">'
        f"<tr><td><b>Дата</b></td><td>{escape(order_datetime_text)}</td></tr>"
        f"<tr><td><b>{escape(str(order.id))}</b></td>"
        f"<td><b>{escape(_supplier_order_print_code(order.id))}</b></td></tr>"
        f"<tr><td></td><td>{escape(provider_line)}</td></tr>"
        "</table>"
        "<br/>"
        '<table border="1" cellpadding="4" cellspacing="0" '
        'style="border-collapse: collapse;">'
        "<thead>"
        "<tr>"
        "<th>№</th>"
        "<th>Производитель</th>"
        "<th>Номер детали</th>"
        "<th>Комментарий</th>"
        "<th>Наименование</th>"
        "<th>Примечание</th>"
        "<th>Кол-во</th>"
        "<th>Цена</th>"
        "<th>Сумма</th>"
        "<th>Прайс</th>"
        "</tr>"
        "</thead>"
        f"<tbody>{row_lines}</tbody>"
        "<tfoot>"
        f'<tr><td colspan="6"><b>Итого:</b></td>'
        f"<td>{escape(str(total_qty))}</td>"
        "<td>RUR</td>"
        f'<td>{escape(f"{total_sum:.2f}")}</td>'
        "<td></td></tr>"
        "</tfoot>"
        "</table>"
        "</div>"
    )


def _customer_order_forward_attachment_filename(order_id: int) -> str:
    return f"Заказ_клиента_{int(order_id):010d}.xlsx"


def _build_customer_order_forward_rows(
    order: CustomerOrder,
) -> tuple[list[dict[str, object]], int, float]:
    grouped: dict[tuple[str, int], dict[str, object]] = {}
    total_qty = 0
    total_sum = 0.0
    for index, item in enumerate(order.items or [], start=1):
        quantity = int(item.requested_qty or 0)
        price = float(item.requested_price or 0)
        line_sum = round(quantity * price, 2)
        total_qty += quantity
        total_sum += line_sum
        group_key = (
            ("row", int(item.row_index))
            if item.row_index is not None else ("item", index)
        )
        if group_key not in grouped:
            grouped[group_key] = {
                "brand": item.brand or "",
                "oem": item.oem or "",
                "comment": order.order_number or order.id,
                "name": item.name or "",
                "note": item.reject_reason_text or "",
                "qty": 0,
                "price": _format_numeric_for_excel(price),
                "sum": 0.0,
                "price_code": "",
            }
        grouped[group_key]["qty"] += quantity
        grouped[group_key]["sum"] += line_sum
        if item.reject_reason_text:
            grouped[group_key]["note"] = item.reject_reason_text
    rows = []
    for index, row in enumerate(grouped.values(), start=1):
        rows.append({
            **row,
            "index": index,
            "sum": _format_numeric_for_excel(row["sum"]),
        })
    return rows, total_qty, round(total_sum, 2)


def _build_customer_order_forward_attachment_bytes(
    *,
    order: CustomerOrder,
    rows: list[dict[str, object]],
    total_qty: int,
    total_sum: float,
) -> bytes:
    # Раньше отдавали HTML-таблицу с расширением .xls — 1С такой файл не
    # загружает. Теперь формируем НАСТОЯЩИЙ .xlsx (openpyxl) с числовыми
    # ячейками количества/цены/суммы.
    order_datetime = order.received_at or now_moscow()
    order_datetime_text = order_datetime.strftime("%d.%m.%Y %H:%M:%S")

    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "TDSheet"

    headers = [
        "№",
        "Производитель",
        "Номер детали",
        "Комментарий",
        "Наименование",
        "Примечание",
        "Кол-во",
        "Цена",
        "Сумма",
        "Прайс",
    ]
    column_widths = [6.0, 15.5, 14.0, 12.0, 26.0, 12.0, 8.0, 11.0, 12.0, 10.0]
    for index, width in enumerate(column_widths, start=1):
        sheet.column_dimensions[get_column_letter(index)].width = width

    font_title = Font(name="Arial", size=12, bold=True)
    font_bold = Font(name="Arial", size=10, bold=True)
    font_main = Font(name="Arial", size=10)
    align_left = Alignment(horizontal="left", vertical="center")
    align_right = Alignment(horizontal="right", vertical="center")
    align_center = Alignment(horizontal="center", vertical="center", wrap_text=True)
    thin = Side(style="thin", color="000000")
    border = Border(left=thin, right=thin, top=thin, bottom=thin)

    sheet["A1"] = f"Заказ клиента № {order.order_number or order.id}"
    sheet["A1"].font = font_title
    sheet["A2"] = f"Дата: {order_datetime_text}"
    sheet["A2"].font = font_main
    sheet["A3"] = f"ID заказа: {order.id}"
    sheet["A3"].font = font_main

    header_row = 5
    for col_index, title in enumerate(headers, start=1):
        cell = sheet.cell(row=header_row, column=col_index, value=title)
        cell.font = font_bold
        cell.alignment = align_center
        cell.border = border

    numeric_columns = {7, 8, 9}  # Кол-во, Цена, Сумма
    current_row = header_row + 1
    for row in rows:
        values = [
            row.get("index"),
            row.get("brand") or "",
            row.get("oem") or "",
            row.get("comment") or "",
            row.get("name") or "",
            row.get("note") or "",
            row.get("qty") or 0,
            row.get("price"),
            row.get("sum"),
            row.get("price_code") or "",
        ]
        for col_index, value in enumerate(values, start=1):
            cell = sheet.cell(row=current_row, column=col_index, value=value)
            cell.font = font_main
            cell.border = border
            cell.alignment = align_right if col_index in numeric_columns else align_left
        current_row += 1

    sheet.cell(row=current_row, column=1, value="Итого:").font = font_bold
    sheet.cell(row=current_row, column=7, value=total_qty).font = font_bold
    sheet.cell(row=current_row, column=8, value="RUR").font = font_bold
    sheet.cell(row=current_row, column=9, value=round(float(total_sum), 2)).font = font_bold
    for col_index in range(1, len(headers) + 1):
        sheet.cell(row=current_row, column=col_index).border = border

    output = BytesIO()
    workbook.save(output)
    return output.getvalue()


async def _send_forwarded_customer_order_email(
    session: AsyncSession,
    config: CustomerOrderConfig,
    order: CustomerOrder,
) -> bool:
    config_id = int(getattr(config, "id", 0) or 0)
    order_id = int(getattr(order, "id", 0) or 0)
    order_label = str(order_id or "")

    if not bool(getattr(config, "forward_customer_order_enabled", False)):
        return False

    to_email = str(getattr(config, "forward_customer_order_email", "") or "").strip()
    if not to_email:
        logger.warning(
            "Customer order forwarding enabled without recipient: " "config_id=%s order_id=%s",
            config_id,
            order_id,
        )
        await _notify_admins(
            session,
            title="Переотправка заказа клиента не выполнена",
            message=(
                f"Конфиг заказа: {config_id}\n"
                f"Заказ: {order_label}\n"
                "Причина: не указан email получателя."
            ),
            level=AppNotificationLevel.WARNING,
            link="/customer-orders",
            commit=True,
        )
        return False

    try:
        loaded_order = (
            await session.execute(
                select(CustomerOrder)
                .options(selectinload(CustomerOrder.items))
                .where(CustomerOrder.id == order.id)
            )
        ).scalar_one_or_none()
        if loaded_order is not None:
            order = loaded_order
        order_id = int(order.id)
        order_label = str(order.order_number or order_id)

        out_account = None
        account_id = getattr(config, "forward_customer_order_email_account_id", None)
        if account_id:
            out_account = await crud_email_account.get(session, int(account_id))
            if out_account and not bool(getattr(out_account, "is_active", True)):
                out_account = None
        if out_account is None:
            out_account = await _get_out_account(session, "orders_out")

        kwargs = {}
        if out_account:
            kwargs = build_email_delivery_kwargs(out_account)

        rows, total_qty, total_sum = _build_customer_order_forward_rows(order)
        attachment_bytes = _build_customer_order_forward_attachment_bytes(
            order=order,
            rows=rows,
            total_qty=total_qty,
            total_sum=total_sum,
        )
        filename = _customer_order_forward_attachment_filename(order_id)
        subject = f"Заказ клиента {order_label}"
        body = (
            "Во вложении заказ клиента для обработки.\n"
            f"ID заказа в системе: {order_id}\n"
            f"Строк: {len(rows)}\n"
            f"Итого количество: {total_qty}\n"
            f"Итого сумма: {total_sum:.2f} RUR"
        )
        await _send_email_attachment_async(
            to_email,
            subject,
            body,
            attachment_bytes,
            filename,
            False,
            log_source="customer_forward",
            log_source_id=order_id,
            **kwargs,
        )
        logger.info(
            "Forwarded customer order email sent: order_id=%s config_id=%s to=%s",
            order_id,
            config_id,
            to_email,
        )
        await _notify_admins(
            session,
            title="Заказ клиента переотправлен",
            message=(
                f"Конфиг заказа: {config_id}\n"
                f"Заказ: {order_label}\n"
                f"Получатель: {to_email}\n"
                f"Строк: {len(rows)}"
            ),
            level=AppNotificationLevel.SUCCESS,
            link="/customer-orders",
            commit=True,
        )
        return True
    except Exception as exc:
        logger.error(
            "Failed to forward customer order email: order_id=%s config_id=%s: %s",
            order_id,
            config_id,
            exc,
            exc_info=True,
        )
        await _notify_admins(
            session,
            title="Ошибка переотправки заказа клиента",
            message=(
                f"Конфиг заказа: {config_id}\n"
                f"Заказ: {order_label}\n"
                f"Получатель: {to_email}\n"
                f"Ошибка: {exc}"
            ),
            level=AppNotificationLevel.ERROR,
            link="/customer-orders",
            commit=True,
        )
        return False


async def forward_latest_customer_order_for_config(
    session: AsyncSession,
    *,
    config_id: int,
) -> dict[str, int | str | None]:
    config = await crud_customer_order_config.get_by_id(
        session=session,
        config_id=config_id,
    )
    if config is None:
        raise LookupError("Config not found")
    if not bool(getattr(config, "forward_customer_order_enabled", False)):
        raise ValueError("Переотправка заказа клиента выключена")
    if not str(getattr(config, "forward_customer_order_email", "") or "").strip():
        raise ValueError("Не указан email получателя для переотправки")

    order = (
        await session.execute(
            select(CustomerOrder)
            .options(selectinload(CustomerOrder.items))
            .where(
                CustomerOrder.order_config_id == config_id,
                CustomerOrder.deleted_at.is_(None),
            )
            .order_by(CustomerOrder.id.desc())
            .limit(1)
        )
    ).scalar_one_or_none()
    if order is None:
        raise LookupError("Для этой конфигурации ещё нет импортированных заказов клиента")
    order_id = int(order.id)
    order_label = str(order.order_number or order_id)

    sent = await _send_forwarded_customer_order_email(session, config, order)
    if not sent:
        raise RuntimeError("Не удалось переотправить заказ клиента")
    return {"id": order_id, "order_number": order_label}


async def _send_order_import_notification(
    session: AsyncSession,
    config: CustomerOrderConfig,
    sender: str,
    subject: Optional[str],
    filename: Optional[str],
    *,
    success: bool,
    reason: Optional[str] = None,
    order_number: Optional[str] = None,
    total_amount: Optional[float] = None,
    rows_count: Optional[int] = None,
):
    customer_name = getattr(getattr(config, "customer", None), "name", None) or str(
        config.customer_id
    )
    lines = [
        "Заказ загружен" if success else "Заказ не загружен",
        f"Клиент: {customer_name}",
        f"Конфиг заказа: {config.id}",
        f"Отправитель: {sender}",
    ]
    if subject:
        lines.append(f"Тема: {subject}")
    if filename:
        lines.append(f"Файл: {filename}")
    if order_number:
        lines.append(f"Номер заказа: {order_number}")
    if rows_count is not None:
        lines.append(f"Строк заказа: {rows_count}")
    lines.append(f"Сумма заказа: {_format_order_amount(total_amount)}")
    if reason:
        lines.append(f"Причина: {reason}")
    await _notify_admins(
        session,
        title=("Импорт заказа клиента" if success else "Ошибка импорта заказа клиента"),
        message="\n".join(lines),
        level=(AppNotificationLevel.SUCCESS if success else AppNotificationLevel.ERROR),
        link="/customer-orders",
        commit=True,
    )


async def _send_price_warning(
    session: AsyncSession,
    order: CustomerOrder,
    item: CustomerOrderItem,
    customer_price: float,
    offered_price: float,
    diff_pct: float,
    critical: bool,
):
    label = "!!!" if critical else "!"
    text = (
        f"{label} Отклонение цены по заказу клиента {order.customer_id} "
        f"({order.order_number or order.id})\n"
        f"Позиция: {item.oem} / {item.brand}\n"
        f"Цена клиента/прайса: {customer_price:.2f}, текущая: "
        f"{offered_price:.2f}, "
        f"отклонение: {diff_pct:.2f}%"
    )
    await _notify_admins(
        session,
        title="Отклонение цены по заказу клиента",
        message=text,
        level=(AppNotificationLevel.ERROR if critical else AppNotificationLevel.WARNING),
        link=f"/customer-orders/{order.id}",
    )


async def _send_reject_report(
    session: AsyncSession,
    order: CustomerOrder,
    rejected_items: List[CustomerOrderItem],
):
    if not rejected_items:
        return
    result = await session.execute(select(Customer.name).where(Customer.id == order.customer_id))
    customer_name = result.scalar()
    lines = [
        f"Клиент: {customer_name or order.customer_id}",
        f"Заказ: {order.order_number or order.id}",
        "Отказы:",
    ]
    for item in rejected_items:
        price = item.requested_price if item.requested_price is not None else item.matched_price
        price_value = float(price) if price is not None else 0.0
        price_text = f"{price_value:.2f}"
        qty = item.reject_qty or item.requested_qty
        name = item.name or ""
        lines.append(f"- {item.oem} / {item.brand} / {name} — " f"{qty} шт, {price_text}")
    await _notify_admins(
        session,
        title="Отказы по заказу клиента",
        message="\n".join(lines),
        level=AppNotificationLevel.WARNING,
        link=f"/customer-orders/{order.id}",
        commit=True,
    )


async def _resolve_pricelist_config(
    session: AsyncSession,
    config: CustomerOrderConfig,
) -> CustomerPriceListConfig | None:
    config_id = (
        config.reference_pricelist_config_id
        or config.pricelist_config_id
    )
    if not config_id:
        return None
    return await crud_customer_pricelist_config.get_any_by_id(
        config_id=config_id,
        session=session,
    )


async def _prepare_customer_order_context(
    session: AsyncSession,
    config: CustomerOrderConfig,
    parsed_rows: List[ParsedOrderRow],
    snapshot_id: Optional[int] = None,
    *,
    require_published_pricelist: bool = False,
):
    brand_aliases = await _load_brand_alias_map(session)
    confirmed_cross_aliases = await _load_confirmed_own_cross_aliases(
        session,
        parsed_rows,
        brand_aliases,
    )
    requested_oems = {
        _normalize_oem_key(row.oem) for row in parsed_rows if _normalize_oem_key(row.oem)
    }
    pricelist_config = await _resolve_pricelist_config(session, config)
    snapshot_options = {"snapshot_id": snapshot_id} if snapshot_id is not None else {}
    last_pricelist = (
        await _load_latest_customer_pricelist(
            session,
            getattr(pricelist_config, "customer_id", config.customer_id),
            pricelist_config.id,
            normalized_oems=requested_oems,
            **snapshot_options,
        )
        if pricelist_config is not None
        else None
    )
    if require_published_pricelist and last_pricelist is None:
        raise ValueError(
            "Для конфигурации обработки заказов нет опубликованного прайса. "
            "Сначала сформируйте или отправьте клиентский прайс либо выберите "
            "конфигурацию, по которой клиент действительно сделал заказ."
        )
    expected_prices = (
        _build_expected_price_map(last_pricelist, brand_aliases) if last_pricelist else {}
    )
    if snapshot_id is not None and last_pricelist is None:
        raise ValueError("Сохранённая версия прайса заказа недоступна; проверьте его вручную")
    exact_export_rows = []
    has_exact_export_snapshot = False
    if last_pricelist is not None and session is not None:
        has_exact_export_snapshot = bool(
            await session.scalar(
                select(CustomerPriceListExportRow.id)
                .where(
                    CustomerPriceListExportRow.customer_pricelist_id
                    == last_pricelist.id
                )
                .limit(1)
            )
        )
        exact_export_rows = (await session.scalars(
            select(CustomerPriceListExportRow).where(
                CustomerPriceListExportRow.customer_pricelist_id == last_pricelist.id,
                CustomerPriceListExportRow.normalized_oem.in_(requested_oems),
            )
        )).all()
        if has_exact_export_snapshot:
            expected_prices = {}
        for row in exact_export_rows:
            expected_prices[_normalize_key(
                row.advertised_oem, row.advertised_brand, brand_aliases,
            )] = float(row.price)
    source_oems = (
        {
            _normalize_oem_key(alias.source_autopart.oem_number)
            for alias in (last_pricelist.published_aliases or [])
            if alias.source_autopart is not None
        }
        if last_pricelist
        else set()
    )
    source_oems.update(_normalize_oem_key(alias.source_oem) for alias in confirmed_cross_aliases)
    offers = (
        await _build_current_offers(
            session,
            pricelist_config,
            brand_aliases,
            required_oems=requested_oems | source_oems,
        )
        if pricelist_config
        else {}
    )
    offers = _merge_published_dragonzap_alias_offers(
        last_pricelist,
        offers,
        brand_aliases,
    )
    offers = _merge_confirmed_own_cross_offers(
        confirmed_cross_aliases,
        offers,
        brand_aliases,
    )
    # The published export supplies the customer's historical price reference.
    # Fulfilment uses current eligible offers, including positions absent from
    # that export; the requested price and tolerance checks remain in force.
    return expected_prices, offers, brand_aliases, pricelist_config


async def _estimate_customer_order_rejections(session, config, rows, snapshot_id):
    expected, offers, aliases, price_config = await _prepare_customer_order_context(
        session, config, rows, snapshot_id=snapshot_id,
    )
    if price_config is None:
        raise ValueError("Конфигурация прайса недоступна")
    if not rows or any(row.requested_qty <= 0 for row in rows):
        raise ValueError("Не распознано положительное количество заказа")
    by_amount = all(row.requested_price is not None and row.requested_price > 0 for row in rows)
    total, rejected = Decimal(0), Decimal(0)
    requested_qty = rejected_qty = 0
    allocated = await _load_reserved_supplier_stock(session, offers)
    for row in rows:
        key = _normalize_key(row.oem, row.brand, aliases)
        plan = _plan_customer_order_allocations(
            config, row, offers.get(key), expected.get(key), allocated,
        )
        weight = Decimal(str(row.requested_price)) if by_amount else Decimal(1)
        total += weight * row.requested_qty
        rejected += weight * plan.reject_qty
        requested_qty += row.requested_qty
        rejected_qty += plan.reject_qty
    return {
        "rejection_metric": "amount" if by_amount else "quantity",
        "requested_value": str(total), "rejected_value": str(rejected),
        "requested_qty": requested_qty, "rejected_qty": rejected_qty,
        "rejected_pct": float(rejected / total * 100),
    }


async def _process_manual_rows(
    session: AsyncSession,
    config: CustomerOrderConfig,
    order: CustomerOrder,
    parsed_rows: List[ParsedOrderRow],
    *,
    commit: bool = True,
    require_published_pricelist: bool = False,
    require_published_positions: bool = False,
):
    await assert_customer_credit_available(
        session,
        customer_id=config.customer_id,
    )

    (
        expected_prices,
        offers,
        brand_aliases,
        pricelist_config,
    ) = await _prepare_customer_order_context(
        session, config, parsed_rows,
        snapshot_id=(order.external_payload or {}).get("pricelist_routing", {}).get("pricelist_id"),
        require_published_pricelist=require_published_pricelist,
    )
    if require_published_positions and any(
        _normalize_key(row.oem, row.brand, brand_aliases) not in expected_prices
        for row in parsed_rows
    ):
        raise ValueError("Позиции нет в опубликованном прайсе Emex на момент заказа")

    order_items: List[CustomerOrderItem] = []
    supplier_items: Dict[Tuple[int, Optional[int]], List[CustomerOrderItem]] = {}
    stock_items: List[CustomerOrderItem] = []
    rejected_items: List[CustomerOrderItem] = []
    allocated_qty_by_source_part: Dict[Tuple[int, int], int] = (
        await _load_reserved_supplier_stock(session, offers, exclude_order_id=order.id)
    )
    supplier_provider_ids = {
        int(candidate.provider_id)
        for offer in offers.values()
        for candidate in (offer, *offer.alternatives)
        if not candidate.is_own_price
    }
    split_provider_ids: set[int] = set()
    if supplier_provider_ids:
        split_provider_ids = set(
            (
                await session.scalars(
                    select(Provider.id).where(
                        Provider.id.in_(supplier_provider_ids),
                        Provider.split_orders_by_pricelist.is_(True),
                    )
                )
            ).all()
        )

    for row in parsed_rows:
        key = _normalize_key(row.oem, row.brand, brand_aliases)
        expected_price = expected_prices.get(key)
        primary = offers.get(key)
        offer_decision = _offer_decision_snapshot(
            config, row, primary,
            _resolve_customer_target_price(expected_price, row.requested_price, primary),
            allocated_qty_by_source_part,
        )
        plan = _plan_customer_order_allocations(
            config, row, primary, expected_price, allocated_qty_by_source_part,
        )
        for allocation in plan.allocations:
            offer = allocation.offer
            item = CustomerOrderItem(
                order_id=order.id,
                row_index=row.row_index,
                oem=row.oem,
                brand=row.brand,
                name=row.name,
                requested_qty=allocation.quantity,
                requested_price=row.requested_price,
                ship_qty=allocation.quantity,
                reject_qty=0,
                status=(
                    CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK
                    if offer.is_own_price else CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER
                ),
                supplier_id=None if offer.is_own_price else offer.provider_id,
                provider_config_id=(
                    None if offer.is_own_price
                    else _optional_int(offer.provider_config_id)
                ),
                autopart_id=offer.autopart_id,
                match_type=offer.match_type,
                actual_oem=offer.actual_oem,
                actual_brand=offer.actual_brand,
                actual_name=offer.actual_name,
                matched_price=offer.supplier_price,
                price_diff_pct=allocation.price_diff_pct,
            )
            warning_pct = config.price_warning_pct or 5.0
            tolerance_pct = config.price_tolerance_pct or 2.0
            if allocation.price_diff_pct > tolerance_pct:
                await _send_price_warning(
                    session, order, item, plan.customer_price, offer.price,
                    allocation.price_diff_pct,
                    critical=allocation.price_diff_pct > warning_pct,
                )
            order_items.append(item)
            session.add(item)
            await session.flush()
            if offer.is_own_price:
                stock_items.append(item)
            else:
                source_config_id = _supplier_order_source_config_id(
                    split_orders_by_pricelist=(offer.provider_id in split_provider_ids),
                    provider_config_id=item.provider_config_id,
                )
                supplier_items.setdefault(
                    (offer.provider_id, source_config_id), [],
                ).append(item)

        if plan.reject_qty:
            item = CustomerOrderItem(
                order_id=order.id,
                row_index=row.row_index,
                oem=row.oem,
                brand=row.brand,
                name=row.name,
                requested_qty=plan.reject_qty,
                requested_price=row.requested_price,
                ship_qty=0,
                reject_qty=plan.reject_qty,
                status=CUSTOMER_ORDER_ITEM_STATUS.REJECTED,
                match_type=primary.match_type if primary else None,
                actual_oem=primary.actual_oem if primary else None,
                actual_brand=primary.actual_brand if primary else None,
                actual_name=primary.actual_name if primary else None,
                source_payload={"offer_decision": offer_decision},
            )
            if plan.reject_reason == "NO_OFFER":
                reason_code, reason_text = await _diagnose_missing_offer_reason(
                    session, pricelist_config, row, brand_aliases,
                )
            elif plan.reject_reason == "NO_TARGET_PRICE":
                reason_code = "NO_TARGET_PRICE"
                reason_text = (
                    "Не удалось определить целевую цену для строки заказа: "
                    "нет цены в заказе и нет цены в клиентском прайсе."
                )
            elif plan.reject_reason == "PRICE_TOO_HIGH":
                reason_code = "PRICE_TOO_HIGH"
                cheapest = min(
                    (primary, *primary.alternatives),
                    key=lambda candidate: candidate.price,
                )
                diff = _compute_price_diff_pct(plan.customer_price, cheapest.price)
                reason_text = (
                    "Все предложения выше допустимой цены клиента: "
                    f"минимум {cheapest.price:.2f} против {plan.customer_price:.2f} "
                    f"({diff:.2f}%)."
                )
                item.price_diff_pct = diff
                item.matched_price = cheapest.supplier_price
                await _send_price_warning(
                    session, order, item, plan.customer_price, cheapest.price,
                    diff, critical=True,
                )
            elif plan.reject_reason == "MULTIPLICITY":
                reason_code = "MULTIPLICITY"
                reason_text = (
                    f"Количество {row.requested_qty} не кратно партии поставщика "
                    f"({plan.multiplicity} шт): меньшую партию поставщик не продаёт."
                )
            elif plan.allocations:
                reason_code = "PARTIAL_STOCK"
                reason_text = (
                    f"Доступно у разрешённых поставщиков {plan.ship_qty} "
                    f"из {row.requested_qty}."
                )
                if plan.multiplicity_blocked:
                    reason_text += f" Заказ у поставщика кратен {plan.multiplicity} шт."
            else:
                reason_code = "ZERO_STOCK"
                reason_text = "Предложения найдены, но доступный остаток равен 0."
            _set_reject_reason(item, reason_code, reason_text)
            order_items.append(item)
            rejected_items.append(item)
            session.add(item)
            await session.flush()

    if stock_items:
        stock_order = StockOrder(
            customer_id=config.customer_id,
            status=STOCK_ORDER_STATUS.NEW,
            packing_required=True,
        )
        session.add(stock_order)
        await session.flush()
        for item in stock_items:
            session.add(
                StockOrderItem(
                    stock_order_id=stock_order.id,
                    customer_order_item_id=item.id,
                    autopart_id=item.autopart_id,
                    quantity=item.ship_qty or 0,
                )
            )

    for (provider_id, provider_config_id), items in supplier_items.items():
        supplier_order = await _get_or_create_open_supplier_order(
            session,
            provider_id=provider_id,
            provider_config_id=provider_config_id,
        )
        for item in items:
            session.add(
                SupplierOrderItem(
                    supplier_order_id=supplier_order.id,
                    customer_order_item_id=item.id,
                    autopart_id=item.autopart_id,
                    oem_number=item.oem,
                    brand_name=item.brand,
                    autopart_name=item.name,
                    quantity=item.ship_qty or 0,
                    price=item.matched_price,
                )
            )

    order.status = CUSTOMER_ORDER_STATUS.PROCESSED
    order.processed_at = now_moscow()
    order.processing_owner = "LOCAL"
    order.processing_state = "LOCAL_PROCESSED"
    if commit:
        await session.commit()
    else:
        await session.flush()
    return order_items, rejected_items


async def _get_customer_order_for_processing(
    session: AsyncSession,
    order_id: int,
) -> CustomerOrder | None:
    """Lock one order so concurrent workers cannot create procurement twice."""

    return (
        await session.execute(
            select(CustomerOrder)
            .options(selectinload(CustomerOrder.items))
            .where(
                CustomerOrder.id == order_id,
                CustomerOrder.deleted_at.is_(None),
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    ).scalar_one_or_none()


async def _partssoft_local_processing_config(
    session: AsyncSession,
    order: CustomerOrder,
    *,
    require_inn: bool = True,
) -> tuple[CustomerOrderConfig | None, str | None]:
    """Resolve a Parts-Soft wholesale route or expose candidates for review."""

    customer = await session.get(Customer, int(order.customer_id))
    if customer is None or (
        require_inn and not re.sub(r"\D", "", str(customer.inn or ""))
    ):
        return None, None
    configs = [
        config
        for config in await crud_customer_order_config.list_by_customer_id(
            session=session,
            customer_id=order.customer_id,
        )
        if config.pricelist_config_id or config.reference_pricelist_config_id
    ]
    if not configs:
        return None, "WHOLESALE_CONFIG_MISSING"
    selected = next(
        (config for config in configs if config.id == order.order_config_id),
        None,
    )
    if selected is not None:
        return selected, None
    if len(configs) == 1:
        return configs[0], None

    rows = [
        ParsedOrderRow(
            row_index=item.row_index or index,
            oem=item.oem,
            brand=item.brand,
            name=item.name,
            requested_qty=item.requested_qty,
            requested_price=item.requested_price,
        )
        for index, item in enumerate(order.items or [], start=1)
    ]
    if not rows:
        return None, "ORDER_ITEMS_MISSING"
    routing = await compare_order_pricelists(
        session,
        [{"config": config, "rows": rows, "filename": None} for config in configs],
        order.received_at or now_moscow(),
        _normalize_key,
        _estimate_customer_order_rejections,
    )
    order.external_payload = {
        **(order.external_payload or {}),
        "pricelist_routing": routing,
    }
    if routing["selected_order_config_id"] is None:
        return None, "CONFIG_AMBIGUOUS"
    selected = next(
        config for config in configs if config.id == routing["selected_order_config_id"]
    )
    order.order_config_id = selected.id
    return selected, None


def _build_order_response_buffer(
    file_ext: str,
    file_buffer,
    config: CustomerOrderConfig,
    order_items: List[CustomerOrderItem],
):
    if file_ext == "csv":
        return _apply_response_updates_csv(file_buffer, config, order_items)
    return _apply_response_updates_excel(file_buffer, config, order_items)


async def _write_order_response_file(
    order: CustomerOrder,
    filename: str,
    file_ext: str,
    response_buffer: BytesIO,
) -> tuple[str, str]:
    os.makedirs(ORDERS_RESPONSE_DIR, exist_ok=True)
    if file_ext == "xls":
        base = filename.rsplit(".", 1)[0]
        response_name = f"{base}.xlsx"
    else:
        response_name = filename
    response_path = os.path.join(
        ORDERS_RESPONSE_DIR,
        f"{order.id}_{response_name}",
    )
    async with aiofiles.open(response_path, "wb") as f:
        await f.write(response_buffer.getvalue())
    order.response_file_path = response_path
    order.response_file_name = response_name
    return response_path, response_name


async def _send_order_response_email(
    session: AsyncSession,
    config: CustomerOrderConfig,
    order: CustomerOrder,
    attachment_bytes: Optional[bytes] = None,
) -> None:
    if not _customer_order_auto_reply_enabled():
        logger.info(
            "Skipping automatic order response email for order_id=%s "
            "because CUSTOMER_ORDER_AUTO_REPLY_ENABLED is disabled",
            order.id,
        )
        order.status = CUSTOMER_ORDER_STATUS.PROCESSED
        order.error_details = None
        await session.commit()
        return

    if attachment_bytes is None:
        if not order.response_file_path or not os.path.isfile(order.response_file_path):
            raise ValueError("Response file is missing")
        async with aiofiles.open(order.response_file_path, "rb") as f:
            attachment_bytes = await f.read()
    if not attachment_bytes:
        raise ValueError("Response file is empty")
    if not order.response_file_name:
        raise ValueError("Response filename is missing")

    original_recipients = _build_order_reply_recipients(
        order.source_email,
        config,
        use_override=False,
    )
    to_email = _build_order_reply_recipients(order.source_email, config)
    if not to_email:
        raise ValueError("No recipients for order response")
    override_email = _customer_order_reply_override_email()

    try:
        out_account = await _get_out_account(session, "orders_out")
        kwargs = {}
        if out_account:
            kwargs = build_email_delivery_kwargs(out_account)
        body = "Во вложении файл с подтвержденными количествами."
        if override_email:
            original_recipients_label = original_recipients or "не определены"
            body = (
                "Заглушка ответа по заказу. Письмо отправлено только на "
                f"{override_email} для ручной сверки.\n"
                f"Исходные адресаты: {original_recipients_label}\n"
                f'Письмо-источник: {order.source_email or "не определено"}\n\n'
                "Во вложении файл с подтвержденными количествами."
            )
        await _send_email_attachment_async(
            to_email,
            f"Ответ по заказу {order.order_number or order.id}",
            body,
            attachment_bytes,
            order.response_file_name,
            False,
            log_source="customer_reply",
            log_source_id=order.id,
            **kwargs,
        )
        order.status = (
            CUSTOMER_ORDER_STATUS.PROCESSED if override_email else CUSTOMER_ORDER_STATUS.SENT
        )
        order.reply_state = "test" if override_email else "sent"
        order.error_details = None
    except Exception as exc:
        logger.error("Failed to send order response: %s", exc, exc_info=True)
        order.reply_state = "failed"
        _mark_order_error(order, f"Ошибка отправки ответа: {exc}")
    await session.commit()


async def _is_customer_order_ready_for_response(
    session: AsyncSession,
    order: CustomerOrder,
    quantities: dict | None = None,
) -> bool:
    if not order.items:
        return False

    customer_order_item_ids = [int(item.id) for item in (order.items or [])]
    if not customer_order_item_ids:
        return False

    supplier_rows = (
        (
            await session.execute(
                select(SupplierOrderItem).where(
                    SupplierOrderItem.customer_order_item_id.in_(customer_order_item_ids)
                )
            )
        )
        .scalars()
        .all()
    )
    stock_rows = (
        (
            await session.execute(
                select(StockOrderItem).where(
                    StockOrderItem.customer_order_item_id.in_(customer_order_item_ids)
                )
            )
        )
        .scalars()
        .all()
    )

    reply_mode = await session.scalar(
        select(Customer.order_reply_mode).where(Customer.id == order.customer_id)
    )
    if reply_mode == "manual":
        return False

    accepted = {}
    if reply_mode == "received":
        rows = await session.execute(
            select(SupplierReceiptItem, StockOrderItem.picked_quantity)
            .join(SupplierReceipt, SupplierReceipt.id == SupplierReceiptItem.receipt_id)
            .join(StockOrderItem, StockOrderItem.supplier_receipt_item_id == SupplierReceiptItem.id)
            .where(
                SupplierReceiptItem.customer_order_item_id.in_(customer_order_item_ids),
                SupplierReceipt.posted_at.is_not(None),
            )
        )
        by_receipt = {}
        for receipt, picked in rows:
            key = receipt.customer_order_item_id
            previous = by_receipt.get(receipt.id, 0)
            qty = min(int(receipt.received_quantity or 0), previous + int(picked or 0))
            by_receipt[receipt.id] = qty
            accepted[key] = accepted.get(key, 0) + qty - previous

    replaced = {
        key for item in order.items
        for key, info in (item.source_payload or {}).get("approved_reorders", {}).items()
        if info.get("full")
    }
    supplier_by_customer_item = {
        int(row.customer_order_item_id): row
        for row in supplier_rows
        if row.customer_order_item_id is not None and str(row.id) not in replaced
    }
    picked = Counter()
    for row in stock_rows:
        if row.supplier_receipt_item_id is None:
            picked[row.customer_order_item_id] += min(
                int(row.quantity or 0), int(row.picked_quantity or 0)
            )

    for item in order.items or []:
        requested_qty = max(int(item.requested_qty or 0), 0)
        status_value = item.status

        target = item.ship_qty if item.ship_qty is not None else requested_qty
        if target < 0 or target > requested_qty:
            return False
        if status_value == CUSTOMER_ORDER_ITEM_STATUS.REJECTED:
            target = 0
        elif status_value == CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK:
            if not target or picked[item.id] < target:
                return False
        elif status_value == CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER:
            supplier = supplier_by_customer_item.get(item.id)
            if supplier is None:
                return False
            confirmed = supplier.confirmed_quantity
            received = int(supplier.received_quantity or 0)
            if reply_mode == "received":
                if not target or accepted.get(item.id, 0) < target:
                    return False
            elif received < target:
                if confirmed is None:
                    return False
                target = min(target, max(0, received, confirmed))
        else:
            return False
        if quantities is not None:
            quantities[item.id] = target
    return True


async def refresh_order_response_file(
    session: AsyncSession,
    *,
    order_id: int,
) -> bool:
    """Пересобрать файл ответа клиенту по текущим строкам заказа.

    Нужен, когда после обработки меняется отгружаемое/отказанное
    количество (например, недостача при сборке). Если ответ уже отправлен
    клиенту, файл не трогаем. Возвращает True, если файл пересобран.
    """
    order = (await session.execute(
        select(CustomerOrder)
        .options(selectinload(CustomerOrder.items))
        .where(CustomerOrder.id == order_id, CustomerOrder.deleted_at.is_(None))
    )).scalar_one_or_none()
    if (
        order is None
        or order.status == CUSTOMER_ORDER_STATUS.SENT
        or not order.order_config_id
        or not order.response_file_path
    ):
        return False
    config = await crud_customer_order_config.get_by_id(
        session=session, config_id=order.order_config_id
    )
    source_bytes = await _load_order_source_file(order)
    if config is None or not source_bytes:
        return False
    filename = order.source_filename or "order.xlsx"
    try:
        _, _, _, file_buffer, file_ext = _parse_order_attachment(
            source_bytes, filename, config
        )
        response_buffer = _build_order_response_buffer(
            file_ext, file_buffer, config, order.items
        )
        await _write_order_response_file(order, filename, file_ext, response_buffer)
        session.add(order)
        await session.commit()
    except Exception:  # noqa: BLE001
        await session.rollback()
        logger.exception("Не удалось пересобрать ответ клиенту: order_id=%s", order_id)
        return False
    return True


async def try_finalize_customer_order_response(
    session: AsyncSession,
    *,
    order_id: int,
) -> bool:
    order = (
        await session.execute(
            select(CustomerOrder)
            .options(selectinload(CustomerOrder.items))
            .execution_options(populate_existing=True)
            .where(
                CustomerOrder.id == order_id,
                CustomerOrder.deleted_at.is_(None),
            )
        )
    ).scalar_one_or_none()
    if not order or order.external_source == "emex":
        return False
    if order.status != CUSTOMER_ORDER_STATUS.PROCESSED or order.reply_state:
        return False
    if not order.order_config_id:
        return False
    if not _customer_order_auto_reply_enabled():
        return False
    quantities = {}
    if not await _is_customer_order_ready_for_response(session, order, quantities):
        return False

    config = await crud_customer_order_config.get_by_id(
        session=session,
        config_id=order.order_config_id,
    )
    if not config or config.customer_id != order.customer_id or not config.is_active:
        return False
    source = await _load_order_source_file(order)
    if not source or not order.source_filename:
        return False
    filename = os.path.basename(order.source_filename)
    parsed, _, _, buffer, ext = _parse_order_attachment(source, filename, config)
    # Do not change fulfilment quantities when generating the customer's attachment.
    answers = [
        CustomerOrderItem(
            row_index=item.row_index, requested_price=item.requested_price,
            ship_qty=quantities[item.id],
            reject_qty=int(item.requested_qty or 0) - quantities[item.id],
        )
        for item in order.items
    ]
    totals = _response_row_totals(answers)
    if {row.row_index: row.requested_qty for row in parsed} != {
        index: ship + reject for index, (ship, reject, _) in totals.items()
    }:
        logger.warning("Response rows differ from source for order %s", order_id)
        return False
    attachment = _build_order_response_buffer(ext, buffer, config, answers)
    # Claim before contacting the mail service. Ambiguous delivery needs manual review.
    claimed = await session.scalar(
        update(CustomerOrder).where(
            CustomerOrder.id == order_id, CustomerOrder.deleted_at.is_(None),
            CustomerOrder.status == CUSTOMER_ORDER_STATUS.PROCESSED,
            CustomerOrder.reply_state.is_(None),
        ).values(reply_state="sending").returning(CustomerOrder.id)
    )
    if claimed is None:
        return False
    await _write_order_response_file(order, filename, ext, attachment)
    await session.commit()
    try:
        await _send_order_response_email(session, config, order, attachment.getvalue())
    except Exception:
        await session.rollback()
        await session.execute(update(CustomerOrder).where(
            CustomerOrder.id == order_id, CustomerOrder.reply_state == "sending",
        ).values(reply_state="failed"))
        await session.commit()
        raise
    return order.reply_state in ("sent", "test")


async def _complete_imported_order_processing(
    session: AsyncSession,
    config: CustomerOrderConfig,
    order: CustomerOrder,
    parsed_rows: List[ParsedOrderRow],
    file_buffer,
    file_ext: str,
    filename: str,
    total_amount: Optional[float],
) -> CustomerOrder:
    order_items, rejected_items = await _process_manual_rows(
        session,
        config,
        order,
        parsed_rows,
        require_published_pricelist=True,
    )
    response_buffer = _build_order_response_buffer(file_ext, file_buffer, config, order_items)
    await _write_order_response_file(order, filename, file_ext, response_buffer)
    order.status = CUSTOMER_ORDER_STATUS.PROCESSED
    order.error_details = None
    await session.commit()

    await _send_order_import_notification(
        session,
        config,
        order.source_email or "",
        order.source_subject,
        filename,
        success=True,
        order_number=order.order_number,
        total_amount=total_amount,
        rows_count=len(parsed_rows),
    )
    await _send_reject_report(session, order, rejected_items)
    await _send_forwarded_customer_order_email(session, config, order)
    if _customer_order_auto_reply_enabled():
        sent = await try_finalize_customer_order_response(
            session,
            order_id=order.id,
        )
        if not sent:
            logger.info(
                ("Automatic customer order response deferred: " "order_id=%s not ready yet"),
                order.id,
            )
    else:
        logger.info(
            "Automatic customer order response email disabled; "
            "response file kept for order_id=%s",
            order.id,
        )
    return order


def _apply_matched_email_state_for_configs(
    session: AsyncSession,
    configs: list[CustomerOrderConfig],
    msg,
    inbox_account,
) -> None:
    account_id = inbox_account.id if inbox_account else None
    seen_ids: set[int] = set()
    for config in configs:
        config_id = int(getattr(config, "id", 0) or 0)
        if config_id and config_id in seen_ids:
            continue
        if config_id:
            seen_ids.add(config_id)
        _advance_config_last_uid(
            config,
            getattr(msg, "uid", None),
            getattr(msg, "folder_name", None),
            account_id,
        )
        session.add(config)

    if _mark_inbox_account_received_at(inbox_account, getattr(msg, "received_at", None)):
        session.add(inbox_account)


def _apply_matched_email_state(
    session: AsyncSession,
    config: CustomerOrderConfig,
    msg,
    inbox_account,
) -> None:
    _apply_matched_email_state_for_configs(
        session,
        [config],
        msg,
        inbox_account,
    )


async def _create_import_order_stub(
    session: AsyncSession,
    config: CustomerOrderConfig,
    sender: str,
    msg,
    filename: str,
    file_hash: str,
    order_number: Optional[str] = None,
    order_date: Optional[date] = None,
) -> CustomerOrder:
    order = CustomerOrder(
        customer_id=config.customer_id,
        order_config_id=config.id,
        status=CUSTOMER_ORDER_STATUS.NEW,
        received_at=_message_received_at(msg),
        source_email=sender,
        source_uid=_safe_uid_as_int(getattr(msg, "uid", None)),
        source_subject=getattr(msg, "subject", None),
        source_filename=filename,
        order_number=order_number,
        order_date=order_date,
        file_hash=file_hash,
    )
    session.add(order)
    await session.flush()
    await session.refresh(order)
    return order


async def _ensure_import_order_stub(
    session: AsyncSession,
    *,
    order_id: Optional[int],
    config: CustomerOrderConfig,
    sender: str,
    msg,
    filename: str,
    file_hash: str,
    order_number: Optional[str] = None,
    order_date: Optional[date] = None,
) -> CustomerOrder:
    if order_id is not None:
        order = await session.get(CustomerOrder, order_id)
        if order:
            if order_number and not order.order_number:
                order.order_number = order_number
            if order_date and not order.order_date:
                order.order_date = order_date
            return order
    return await _create_import_order_stub(
        session,
        config,
        sender,
        msg,
        filename,
        file_hash,
        order_number=order_number,
        order_date=order_date,
    )


async def _is_resumable_import_stub(
    session: AsyncSession,
    order: CustomerOrder,
) -> bool:
    if order.status != CUSTOMER_ORDER_STATUS.NEW or not order.file_hash:
        return False
    item_id = (
        await session.execute(
            select(CustomerOrderItem.id).where(CustomerOrderItem.order_id == order.id).limit(1)
        )
    ).scalar_one_or_none()
    return item_id is None


def _is_same_file_delivery(
    order: CustomerOrder,
    msg,
    *,
    sender: str,
    order_number_hint: Optional[str],
) -> bool:
    """Distinguish a redelivery from a legitimate repeated order file.

    A file hash alone is not a business order identifier: a customer may send
    an unchanged template with the same rows again on another day. Mailbox UID,
    a stable order number, or a short delivery interval are strong enough to
    suppress the duplicate without blocking that later order.
    """
    incoming_uid = _safe_uid_as_int(getattr(msg, "uid", None))
    same_sender = (order.source_email or "").strip().casefold() == sender.strip().casefold()
    if incoming_uid is not None and order.source_uid == incoming_uid and same_sender:
        return True

    existing_number = canonical_order_number(order.order_number)
    incoming_number = canonical_order_number(order_number_hint)
    if existing_number and incoming_number and existing_number == incoming_number:
        return True

    incoming_received_at = getattr(msg, "received_at", None)
    if order.received_at is None or incoming_received_at is None:
        # Preserve conservative legacy handling for records which do not carry
        # enough delivery metadata to prove that this is a new order.
        return True
    try:
        return abs((incoming_received_at - order.received_at).total_seconds()) <= 12 * 3600
    except TypeError:
        return incoming_received_at.date() == order.received_at.date()


async def _find_duplicate_file_delivery(
    session: AsyncSession,
    *,
    customer_id: int,
    file_hash: str,
    msg,
    sender: str,
    order_number_hint: Optional[str],
) -> Optional[CustomerOrder]:
    candidates = (
        await session.scalars(
            select(CustomerOrder)
            .where(
                CustomerOrder.customer_id == customer_id,
                CustomerOrder.file_hash == file_hash,
            )
            .order_by(CustomerOrder.received_at.desc(), CustomerOrder.id.desc())
        )
    ).all()
    return next(
        (
            order
            for order in candidates
            if _is_same_file_delivery(
                order,
                msg,
                sender=sender,
                order_number_hint=order_number_hint,
            )
        ),
        None,
    )


async def _store_import_error(
    session: AsyncSession,
    config: CustomerOrderConfig,
    order: CustomerOrder,
    msg,
    inbox_account,
    file_bytes: bytes,
    configs_for_uid_update: Optional[list[CustomerOrderConfig]] = None,
    *,
    reason: str,
    total_amount: Optional[float] = None,
    rows_count: Optional[int] = None,
) -> CustomerOrder:
    _mark_order_error(order, reason)
    await _save_order_source_file(order, file_bytes)
    _apply_matched_email_state_for_configs(
        session,
        configs_for_uid_update or [config],
        msg,
        inbox_account,
    )
    session.add(order)
    await session.commit()
    await _send_order_import_notification(
        session,
        config,
        order.source_email or "",
        order.source_subject,
        order.source_filename,
        success=False,
        reason=reason,
        order_number=order.order_number,
        total_amount=total_amount,
        rows_count=rows_count,
    )
    return order


async def create_manual_customer_order(
    session: AsyncSession,
    customer_id: int,
    order_number: str | None,
    order_date,
    items: List[dict],
    auto_process: bool,
    order_config_id: int | None = None,
) -> CustomerOrder:
    cleaned_items: list[dict] = []
    for item in items or []:
        oem = (item.get("oem") or "").strip()
        brand = (item.get("brand") or "").strip()
        name = _repair_cp1251_mojibake(item.get("name"))
        try:
            quantity = int(item.get("quantity") or 0)
        except (TypeError, ValueError):
            quantity = 0
        price = item.get("price")
        if not oem or not brand or quantity <= 0:
            continue
        cleaned_items.append(
            {
                "oem": oem,
                "brand": brand,
                "name": name,
                "quantity": quantity,
                "price": price,
            }
        )
    if not cleaned_items:
        raise ValueError("Items list is empty")

    config = None
    if auto_process:
        if order_config_id is not None:
            config = await crud_customer_order_config.get_by_id(
                session=session, config_id=order_config_id
            )
            if not config or config.customer_id != customer_id:
                raise ValueError("Customer order config not found")
        else:
            configs = await crud_customer_order_config.list_by_customer_id(
                session=session, customer_id=customer_id
            )
            if not configs:
                raise ValueError("Customer order config not found for auto processing")
            if len(configs) > 1:
                raise ValueError("Multiple configs found, choose one for processing")
            config = configs[0]
        if not config.pricelist_config_id:
            raise ValueError("Order config must be linked to a pricelist config")

    order = CustomerOrder(
        customer_id=customer_id,
        status=CUSTOMER_ORDER_STATUS.NEW,
        received_at=now_moscow(),
        source_email="manual",
        order_number=order_number,
        order_date=order_date or now_moscow().date(),
    )
    session.add(order)
    await session.flush()

    if auto_process:
        parsed_rows = []
        for idx, item in enumerate(cleaned_items, start=1):
            parsed_rows.append(
                ParsedOrderRow(
                    row_index=idx,
                    oem=item["oem"].strip(),
                    brand=item["brand"].strip(),
                    name=(item.get("name") or "").strip() or None,
                    requested_qty=int(item["quantity"]),
                    requested_price=item.get("price"),
                )
            )
        order_items, rejected_items = await _process_manual_rows(
            session, config, order, parsed_rows
        )
        if rejected_items:
            await _send_reject_report(session, order, rejected_items)
        await session.refresh(order)
        return order

    for idx, item in enumerate(cleaned_items, start=1):
        session.add(
            CustomerOrderItem(
                order_id=order.id,
                row_index=idx,
                oem=item["oem"].strip(),
                brand=item["brand"].strip(),
                name=(item.get("name") or "").strip() or None,
                requested_qty=int(item["quantity"]),
                requested_price=item.get("price"),
                status=CUSTOMER_ORDER_ITEM_STATUS.NEW,
            )
        )
    await session.commit()
    await session.refresh(order)
    return order


async def process_manual_customer_order(
    session: AsyncSession,
    order_id: int,
    *,
    automatic_emex_code: str | None = None,
) -> CustomerOrder:
    order = await _get_customer_order_for_processing(session, order_id)
    if not order:
        raise LookupError("Order not found")
    if automatic_emex_code is not None:
        payload = order.external_payload or {}
        remote = payload.get("remote") or {}
        if (
            order.external_source != "emex"
            or order.import_origin != "emex_api"
            or order.status != CUSTOMER_ORDER_STATUS.NEW
            or remote.get("priceListCode") != automatic_emex_code
            or remote.get("status") != "new"
            or remote.get("confirmedQuantity") is not None
            or (payload.get("response") or {}).get("state") in {"sending", "unknown", "applied"}
        ):
            return order
    if order.status != CUSTOMER_ORDER_STATUS.NEW:
        raise ValueError("Order already processed")
    if str(order.external_source or "").upper() == "PARTS_SOFT":
        config, review_reason = await _partssoft_local_processing_config(session, order)
        if config is not None:
            order.processing_owner = "LOCAL"
            order.processing_state = "LOCAL_PROCESSING"
            await session.flush()
            return await _process_partssoft_wholesale_order(
                session,
                order,
                config,
            )
        if review_reason is not None:
            order.processing_owner = "REVIEW_REQUIRED"
            order.processing_state = review_reason
            session.add(order)
            await session.commit()
            if review_reason == "CONFIG_AMBIGUOUS":
                raise ValueError(
                    "Не удалось однозначно выбрать прайс. "
                    "Выберите конфигурацию в карточке заказа"
                )
            raise ValueError(
                f"Маршрут оптового заказа Parts-Soft требует настройки: {review_reason}"
            )
        order.processing_owner = "PARTS_SOFT_SITE"
        order.processing_state = "EXTERNAL_UNVERIFIED"
        return await _process_partssoft_customer_order(session, order)
    if order.external_source == "emex":
        price_config_id = (order.external_payload or {}).get("config_id")
        configs = (await session.scalars(select(CustomerOrderConfig).where(
            CustomerOrderConfig.customer_id == order.customer_id,
            CustomerOrderConfig.pricelist_config_id == price_config_id,
            CustomerOrderConfig.is_active.is_(True),
        ).limit(2))).all()
        if len(configs) != 1:
            raise ValueError("Для Emex привяжите одну активную настройку заказов к прайсу Emex")
        config = configs[0]
    else:
        config = await crud_customer_order_config.get_by_customer_id(
            session=session, customer_id=order.customer_id
        )
        if not config:
            raise ValueError("Customer order config not found")
    if not config.pricelist_config_id:
        raise ValueError("Order config must be linked to a pricelist config")
    if automatic_emex_code is not None:
        if config.reference_pricelist_config_id not in (None, config.pricelist_config_id):
            raise ValueError("Для автоподбора Emex настройте единый прайс для заказов и публикации")
        publication_at = func.coalesce(CustomerPriceList.published_at, CustomerPriceList.sent_at)
        snapshot_id = await session.scalar(
            select(CustomerPriceList.id)
            .join(
                CustomerPriceListConfig,
                CustomerPriceListConfig.id == CustomerPriceList.customer_config_id,
            )
            .where(
                CustomerPriceList.customer_config_id == config.pricelist_config_id,
                CustomerPriceList.customer_id == order.customer_id,
                CustomerPriceListConfig.is_active.is_(True),
                CustomerPriceListConfig.emex_import_orders.is_(True),
                CustomerPriceListConfig.emex_price_list_code == automatic_emex_code,
                CustomerPriceList.generation_status == "sent",
                CustomerPriceList.generation_summary["emex"]["code"].as_string()
                == automatic_emex_code,
                CustomerPriceList.generation_summary["emex"]["status"].as_string() == "completed",
                publication_at <= order.received_at,
            )
            .order_by(publication_at.desc(), CustomerPriceList.id.desc())
            .limit(1)
        )
        if snapshot_id is None:
            raise ValueError("Нет подтверждённой публикации прайса Emex на момент заказа")
        order.external_payload = {
            **payload,
            "pricelist_routing": {"pricelist_id": snapshot_id},
        }
        order.order_config_id = config.id
    order.processing_owner = "LOCAL"
    order.processing_state = "LOCAL_PROCESSING"
    await session.flush()

    existing_link = await session.execute(
        select(SupplierOrderItem.id)
        .join(CustomerOrderItem)
        .where(CustomerOrderItem.order_id == order.id)
        .limit(1)
    )
    if existing_link.scalar_one_or_none() is not None:
        raise ValueError("Order already has supplier items")

    if not order.items:
        raise ValueError("Order has no items")

    parsed_rows = []
    for idx, item in enumerate(order.items, start=1):
        parsed_rows.append(
            ParsedOrderRow(
                row_index=item.row_index or idx,
                oem=item.oem,
                brand=item.brand,
                name=item.name,
                requested_qty=item.requested_qty,
                requested_price=item.requested_price,
            )
        )

    await session.execute(delete(CustomerOrderItem).where(CustomerOrderItem.order_id == order.id))
    await session.flush()
    if automatic_emex_code is not None:
        await _process_manual_rows(
            session, config, order, parsed_rows,
            require_published_pricelist=True, require_published_positions=True,
        )
        return order
    _, rejected_items = await _process_manual_rows(session, config, order, parsed_rows)
    if rejected_items:
        await _send_reject_report(session, order, rejected_items)
    await session.refresh(order)
    return order


async def _process_partssoft_wholesale_order(
    session: AsyncSession,
    order: CustomerOrder,
    config: CustomerOrderConfig,
) -> CustomerOrder:
    """Run a linked wholesale site order through the regular purchase flow.

    Parts-Soft identifiers and the original row payload remain attached to the
    newly matched rows, while supplier and stock orders are built from the
    current local customer pricelist just like an email order.
    """
    if not order.items:
        raise ValueError("Order has no items")

    source_rows = []
    parsed_rows = []
    for idx, item in enumerate(order.items, start=1):
        row_index = item.row_index or idx
        parsed_rows.append(
            ParsedOrderRow(
                row_index=row_index,
                oem=item.oem,
                brand=item.brand,
                name=item.name,
                requested_qty=item.requested_qty,
                requested_price=item.requested_price,
            )
        )
        source_rows.append(
            {
                "row_index": row_index,
                "external_order_item_id": item.external_order_item_id,
                "external_offer_id": item.external_offer_id,
                "external_provider_id": item.external_provider_id,
                "external_warehouse_id": item.external_warehouse_id,
                "source_payload": dict(item.source_payload or {}),
            }
        )

    await session.execute(delete(CustomerOrderItem).where(CustomerOrderItem.order_id == order.id))
    await session.flush()
    order_items, rejected_items = await _process_manual_rows(
        session,
        config,
        order,
        parsed_rows,
        commit=False,
    )

    source_by_row = {row["row_index"]: row for row in source_rows}
    linked_external_rows = set()
    for item in order_items:
        source = source_by_row.get(item.row_index)
        if source is None:
            continue
        # Several local allocations can belong to one Parts-Soft line. Its
        # external identifier is unique per order and belongs to the first.
        if item.row_index not in linked_external_rows:
            item.external_order_item_id = source["external_order_item_id"]
            linked_external_rows.add(item.row_index)
        item.external_offer_id = source["external_offer_id"]
        item.external_provider_id = source["external_provider_id"]
        item.external_warehouse_id = source["external_warehouse_id"]
        item.source_payload = {
            **source["source_payload"],
            "original_external_order_item_id": source["external_order_item_id"],
        }
        item.source_resolution_status = "local_workflow"
        session.add(item)
    order.processing_owner = "LOCAL"
    order.processing_state = "LOCAL_PROCESSED"
    await session.commit()

    if rejected_items:
        await _send_reject_report(session, order, rejected_items)
    await session.refresh(order)
    return order


async def force_process_partssoft_customer_order(
    session: AsyncSession,
    order_id: int,
) -> CustomerOrder:
    """Move a site-managed Parts-Soft order into the local purchase workflow."""
    order = await _get_customer_order_for_processing(session, order_id)
    if not order:
        raise LookupError("Order not found")
    if str(order.external_source or "").upper() != "PARTS_SOFT":
        raise ValueError("Принудительная обработка доступна только для заказов Parts-Soft")

    config, review_reason = await _partssoft_local_processing_config(
        session,
        order,
        require_inn=False,
    )
    if config is None:
        order.processing_state = review_reason
        session.add(order)
        await session.commit()
        if review_reason == "CONFIG_AMBIGUOUS":
            raise ValueError("Выберите конфигурацию прайса в карточке заказа")
        raise ValueError("Для клиента не настроена конфигурация заказов с клиентским прайсом")

    item_ids = [int(item.id) for item in (order.items or [])]
    if not item_ids:
        raise ValueError("Order has no items")
    supplier_link = await session.scalar(
        select(SupplierOrderItem.id)
        .where(SupplierOrderItem.customer_order_item_id.in_(item_ids))
        .limit(1)
    )
    stock_link = await session.scalar(
        select(StockOrderItem.id)
        .where(StockOrderItem.customer_order_item_id.in_(item_ids))
        .limit(1)
    )
    if supplier_link is not None or stock_link is not None:
        raise ValueError("Заказ уже имеет локальные складские или поставщицкие заказы")

    order.processing_owner = "LOCAL"
    order.processing_state = "LOCAL_PROCESSING"
    await session.flush()
    return await _process_partssoft_wholesale_order(session, order, config)


async def update_customer_order(
    session: AsyncSession,
    order_id: int,
    *,
    customer_id: int | None,
    order_number: str | None,
    order_date: date | None,
    fields_set: set[str],
) -> CustomerOrder:
    order = await crud_customer_order.get_by_id(session=session, order_id=order_id)
    if not order:
        raise LookupError("Order not found")

    if "customer_id" in fields_set and customer_id != order.customer_id:
        if order.status != CUSTOMER_ORDER_STATUS.NEW:
            raise ValueError("Клиента можно изменить только до обработки заказа")
        customer = await session.get(Customer, customer_id)
        if customer is None:
            raise ValueError("Customer not found")
        order.customer_id = customer_id
    if "order_number" in fields_set:
        order.order_number = (order_number or "").strip() or None
    if "order_date" in fields_set:
        order.order_date = order_date

    await session.commit()
    await session.refresh(order)
    return order


async def soft_delete_customer_order(
    session: AsyncSession,
    order_id: int,
    *,
    user_id: int | None,
) -> None:
    order = await crud_customer_order.get_by_id(session=session, order_id=order_id)
    if not order:
        raise LookupError("Order not found")
    order.deleted_at = now_moscow()
    order.deleted_by_user_id = user_id
    session.add(order)
    await session.commit()


async def _process_partssoft_customer_order(
    session: AsyncSession,
    order: CustomerOrder,
) -> CustomerOrder:
    """Accept an API-imported site order without an email parsing config.

    The customer has already chosen the offer in Parts-Soft. Re-running the
    email price matching algorithm could change that choice and requires a
    customer-specific XLSX config, so this path preserves the selected source.
    """
    if not order.items:
        raise ValueError("Order has no items")

    brand_aliases = await _load_brand_alias_map(session)
    requested_oems = {_normalize_oem_key(item.oem) for item in order.items if item.oem}
    candidates = (
        await session.execute(
            select(AutoPart, Brand.name)
            .join(Brand, Brand.id == AutoPart.brand_id)
            .where(AutoPart.oem_number.in_(requested_oems))
        )
    ).all()
    autoparts = {
        _normalize_key(autopart.oem_number, brand_name, brand_aliases): (
            autopart,
            brand_name,
        )
        for autopart, brand_name in candidates
    }

    for item in order.items:
        matched = autoparts.get(_normalize_key(item.oem, item.brand, brand_aliases))
        if matched is not None:
            autopart, brand_name = matched
            item.autopart_id = autopart.id
            item.actual_oem = autopart.oem_number
            item.actual_brand = brand_name
            item.actual_name = autopart.name
            item.match_type = "partssoft_product"
        else:
            item.actual_oem = item.oem
            item.actual_brand = item.brand
            item.actual_name = item.name
            item.match_type = "partssoft_source"
        item.status = CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER
        item.ship_qty = item.requested_qty
        item.reject_qty = 0
        item.matched_price = item.requested_price
        item.source_resolution_status = "partssoft_processed"
        _clear_reject_reason(item)
        session.add(item)

    order.status = CUSTOMER_ORDER_STATUS.PROCESSED
    order.processed_at = now_moscow()
    order.error_details = None
    order.processing_owner = "PARTS_SOFT_SITE"
    order.processing_state = "EXTERNAL_UNVERIFIED"
    session.add(order)
    await session.commit()
    await session.refresh(order)
    return order


async def select_customer_order_pricelist(
    session: AsyncSession, order_id: int, config_id: int, user_id: int,
) -> None:
    order = await session.scalar(
        select(CustomerOrder).where(
            CustomerOrder.id == order_id, CustomerOrder.deleted_at.is_(None),
        ).with_for_update()
    )
    if order is None:
        raise LookupError("Заказ не найден")
    routing = (order.external_payload or {}).get("pricelist_routing") or {}
    # A failed email order stays an email order even after it is linked to the
    # site: only site orders themselves wait for the choice as NEW or PROCESSED.
    is_partssoft = (
        str(order.external_source or "").upper() == "PARTS_SOFT"
        and order.status != CUSTOMER_ORDER_STATUS.ERROR
    )
    allowed_status = (
        order.status in (CUSTOMER_ORDER_STATUS.NEW, CUSTOMER_ORDER_STATUS.PROCESSED)
        if is_partssoft
        else order.status == CUSTOMER_ORDER_STATUS.ERROR
    )
    if routing.get("basis") != "review_required" or not allowed_status:
        raise ValueError("Заказ не ожидает выбора конфигурации")
    if not is_partssoft and await session.scalar(select(CustomerOrderItem.id).where(
        CustomerOrderItem.order_id == order.id,
    ).limit(1)):
        raise ValueError("В заказе уже есть обработанные позиции; смена конфигурации запрещена")
    candidate = next((row for row in routing.get("candidates", [])
                      if row["order_config_id"] == config_id), None)
    config = await session.get(CustomerOrderConfig, config_id)
    effective_pricelist_config_id = (
        config.reference_pricelist_config_id or config.pricelist_config_id
        if config is not None
        else None
    )
    if (candidate is None or config is None or not config.is_active
            or config.customer_id != order.customer_id
            or effective_pricelist_config_id != candidate["pricelist_config_id"]):
        raise ValueError("Выбранная конфигурация недоступна для этого заказа")
    if not is_partssoft:
        # Each parser may have selected a different attachment. Only the saved
        # file may be retried; never apply a choice that refers to another attachment.
        if candidate.get("filename") and candidate["filename"] != order.source_filename:
            raise ValueError("Конфигурация относится к другому вложению; загрузите его отдельно")
        source_bytes = await _load_order_source_file(order)
        if not source_bytes:
            raise ValueError("Исходный файл недоступен. Загрузите заказ заново")
        parsed = _parse_order_attachment(
            source_bytes, order.source_filename or "order.xlsx", config
        )
        if not parsed[0]:
            raise ValueError("В файле не распознаны позиции. Проверьте настройки разбора")
    routing = {
        **routing, "basis": "manual", "selected_order_config_id": config.id,
        "pricelist_id": candidate.get("pricelist_id"),
        "selected_by_user_id": user_id, "selected_at": now_moscow().isoformat(),
    }
    order.order_config_id = config.id
    order.external_payload = {**(order.external_payload or {}), "pricelist_routing": routing}
    order.error_details = "Конфигурация выбрана. Нажмите «Повторить обработку»."
    if is_partssoft:
        order.processing_state = "CONFIG_SELECTED"
        order.error_details = "Конфигурация выбрана. Запустите обработку заказа ещё раз."
    await session.commit()


async def retry_customer_order(
    session: AsyncSession,
    order_id: int,
) -> CustomerOrder:
    order = await crud_customer_order.get_by_id(session=session, order_id=order_id)
    if not order:
        raise LookupError("Order not found")
    if order.processing_state in {"EMEX_EMAIL_REVIEW", "EMEX_EMAIL_DUPLICATE"}:
        raise ValueError("Сверьте письмо Emex с заказом API. Повторный импорт письма отключён")
    order_id = order.id
    if (
        (order.external_payload or {}).get("pricelist_routing", {}).get("basis")
        == "review_required"
    ):
        raise ValueError("Сначала выберите конфигурацию прайса в карточке заказа")
    interrupted_import = await _is_resumable_import_stub(session, order)
    if order.status != CUSTOMER_ORDER_STATUS.ERROR and not interrupted_import:
        raise ValueError("Only errored or interrupted imports can be retried")
    if not order.order_config_id:
        raise ValueError("Order is not linked to an order config")

    config = await crud_customer_order_config.get_by_id(
        session=session, config_id=order.order_config_id
    )
    if not config:
        raise ValueError("Order config not found")
    if not config.is_active:
        # Конфигурацию отключили (например, дубль «на удаление»): заказ,
        # застрявший на ней, переводим на единственную активную настройку
        # клиента, иначе повтор всегда падает на отключённой.
        active = [
            candidate
            for candidate in await crud_customer_order_config.list_by_customer_id(
                session=session, customer_id=order.customer_id
            )
            if candidate.is_active
            and (candidate.pricelist_config_id or candidate.reference_pricelist_config_id)
        ]
        if len(active) == 1:
            config = active[0]
            order.order_config_id = config.id
            session.add(order)
            await session.commit()

    if order.response_file_path and os.path.isfile(order.response_file_path):
        if _customer_order_auto_reply_enabled():
            sent = await try_finalize_customer_order_response(
                session,
                order_id=order.id,
            )
            if not sent:
                order.status = CUSTOMER_ORDER_STATUS.PROCESSED
                order.error_details = None
                session.add(order)
                await session.commit()
        else:
            order.status = CUSTOMER_ORDER_STATUS.PROCESSED
            order.error_details = None
            session.add(order)
            await session.commit()
        await session.refresh(order)
        if order.status == CUSTOMER_ORDER_STATUS.ERROR:
            raise ValueError(order.error_details or "Не удалось повторно отправить ответ")
        return order

    source_bytes = await _load_order_source_file(order)
    if not source_bytes:
        reason = (
            "Исходный файл заказа больше недоступен. "
            "Проверьте письмо вручную и загрузите заказ заново."
        )
        _mark_order_error(order, reason)
        session.add(order)
        await session.commit()
        raise ValueError(reason)

    filename = order.source_filename or "order.xlsx"
    try:
        (
            parsed_rows,
            order_date,
            order_number_file,
            file_buffer,
            file_ext,
        ) = _parse_order_attachment(source_bytes, filename, config)
    except Exception as exc:
        reason = f"Ошибка повторного разбора файла: {exc}"
        _mark_order_error(order, reason)
        session.add(order)
        await session.commit()
        raise ValueError(reason) from exc

    if order.order_date is None and order_date:
        order.order_date = order_date
    if not order.order_number and order_number_file:
        order.order_number = order_number_file

    if order.items:
        try:
            response_buffer = _build_order_response_buffer(
                file_ext, file_buffer, config, order.items
            )
            await _write_order_response_file(order, filename, file_ext, response_buffer)
            order.status = CUSTOMER_ORDER_STATUS.PROCESSED
            order.error_details = None
            session.add(order)
            await session.commit()
            if _customer_order_auto_reply_enabled():
                sent = await try_finalize_customer_order_response(
                    session,
                    order_id=order.id,
                )
                if not sent:
                    order.status = CUSTOMER_ORDER_STATUS.PROCESSED
                    order.error_details = None
                    session.add(order)
                    await session.commit()
            else:
                order.status = CUSTOMER_ORDER_STATUS.PROCESSED
                order.error_details = None
                session.add(order)
                await session.commit()
        except Exception as exc:
            reason = f"Ошибка повторной отправки ответа: {exc}"
            _mark_order_error(order, reason)
            session.add(order)
            await session.commit()
            raise ValueError(reason) from exc
        await session.refresh(order)
        if order.status == CUSTOMER_ORDER_STATUS.ERROR:
            raise ValueError(order.error_details or "Не удалось повторно отправить ответ")
        return order

    requested_total = _compute_order_requested_total(parsed_rows)
    if not parsed_rows:
        reason = "Не удалось распознать строки заказа"
        _mark_order_error(order, reason)
        session.add(order)
        await session.commit()
        raise ValueError(reason)

    order.status = CUSTOMER_ORDER_STATUS.NEW
    order.processed_at = None
    order.error_details = None
    session.add(order)
    await session.commit()

    try:
        await _complete_imported_order_processing(
            session,
            config,
            order,
            parsed_rows,
            file_buffer,
            file_ext,
            filename,
            requested_total,
        )
    except Exception as exc:
        await session.rollback()
        order = await session.get(CustomerOrder, order_id)
        if not order:
            raise ValueError("Order not found after retry rollback") from exc
        reason = f"Ошибка повторной обработки: {exc}"
        _mark_order_error(order, reason)
        session.add(order)
        await session.commit()
        raise ValueError(reason) from exc

    await session.refresh(order)
    if order.status == CUSTOMER_ORDER_STATUS.ERROR:
        raise ValueError(order.error_details or "Не удалось завершить повторную обработку")
    return order


async def retry_customer_order_errors_for_config(
    session: AsyncSession,
    config_id: int,
) -> Dict[str, int]:
    config = await crud_customer_order_config.get_by_id(session=session, config_id=config_id)
    if not config:
        raise LookupError("Config not found")

    result = await session.execute(
        select(CustomerOrder.id)
        .where(
            CustomerOrder.order_config_id == config_id,
            CustomerOrder.status == CUSTOMER_ORDER_STATUS.ERROR,
            CustomerOrder.deleted_at.is_(None),
        )
        .order_by(CustomerOrder.received_at.asc(), CustomerOrder.id.asc())
    )
    order_ids = list(result.scalars().all())
    stats = {
        "config_id": config_id,
        "total": len(order_ids),
        "retried": 0,
        "succeeded": 0,
        "failed": 0,
    }
    for order_id in order_ids:
        stats["retried"] += 1
        try:
            await retry_customer_order(session, order_id)
            stats["succeeded"] += 1
        except Exception as exc:
            logger.warning(
                "Retry failed for customer order %s: %s",
                order_id,
                exc,
            )
            stats["failed"] += 1
    return stats


async def _manual_order_provider_config_id(
    session: AsyncSession,
    provider_id: int,
    items: list[dict],
) -> int | None:
    """Прайс, к которому относится заказ, собранный из поиска по артикулу.

    Берём прайс из позиций (его передаёт страница), иначе определяем по
    последнему прайсу, где есть позиция. Если позиции из разных прайсов
    или прайс не определился — заказ остаётся без привязки.
    """
    config_ids: set[int | None] = set()
    for item in items:
        config_id = item.get("provider_config_id")
        if config_id is None and item.get("autopart_id"):
            _, _, config_id = await _latest_supplier_item_offer(
                session,
                provider_id=provider_id,
                provider_config_id=None,
                autopart_id=int(item["autopart_id"]),
            )
        config_ids.add(int(config_id) if config_id is not None else None)
    if len(config_ids) != 1 or None in config_ids:
        return None
    config_id = next(iter(config_ids))
    config = await session.get(ProviderPriceListConfig, config_id)
    if config is None or config.provider_id != provider_id:
        return None
    return config_id


async def create_manual_supplier_order(
    session: AsyncSession,
    provider_id: int,
    items: List[dict],
    created_by_user_id: int | None = None,
) -> SupplierOrder:
    provider = await session.get(Provider, provider_id)
    if not provider:
        raise ValueError("Supplier not found")
    cleaned_items: list[dict] = []
    for item in items or []:
        autopart_id = item.get("autopart_id")
        oem = (item.get("oem") or "").strip()
        brand = (item.get("brand") or "").strip()
        try:
            quantity = int(item.get("quantity") or 0)
        except (TypeError, ValueError):
            quantity = 0
        try:
            multiplicity = max(int(item.get("multiplicity") or 1), 1)
        except (TypeError, ValueError):
            multiplicity = 1
        price_raw = item.get("price")
        try:
            price_value = float(price_raw) if price_raw is not None else None
        except (TypeError, ValueError):
            price_value = None
        if not oem or not brand or quantity <= 0:
            continue
        if quantity % multiplicity != 0:
            raise ValueError(
                f"Количество {quantity} для {brand} {oem} должно быть "
                f"кратно {multiplicity}"
            )
        cleaned_items.append(
            {
                "autopart_id": autopart_id,
                "oem": oem,
                "brand": brand,
                "name": (item.get("name") or "").strip() or None,
                "quantity": quantity,
                "multiplicity": multiplicity,
                "price": price_value,
                "provider_config_id": item.get("provider_config_id"),
                "min_delivery_day": item.get("min_delivery_day"),
                "max_delivery_day": item.get("max_delivery_day"),
            }
        )
    if not cleaned_items:
        raise ValueError("Items list is empty")

    provider_config_id = await _manual_order_provider_config_id(
        session, provider_id, cleaned_items
    )
    supplier_order = SupplierOrder(
        provider_id=provider_id,
        provider_config_id=provider_config_id,
        status=SUPPLIER_ORDER_STATUS.NEW,
        source_type=ORDER_TRACKING_SOURCE.SEARCH_OFFERS.value,
        created_by_user_id=created_by_user_id,
    )
    session.add(supplier_order)
    await session.flush()

    for item in cleaned_items:
        autopart_id = item.get("autopart_id")
        oem = item["oem"]
        brand = item["brand"]
        name = item.get("name")
        brand_key = brand.lower()
        quantity = item["quantity"]
        autopart = None
        if autopart_id is not None:
            autopart = await session.get(AutoPart, autopart_id)
        if autopart is None:
            autopart_stmt = (
                select(AutoPart)
                .join(Brand)
                .where(
                    AutoPart.oem_number == oem,
                    func.lower(Brand.name) == brand_key,
                )
                .limit(1)
            )
            autopart = (await session.execute(autopart_stmt)).scalar_one_or_none()
        price_value = item.get("price")
        if price_value is None and autopart:
            price_stmt = (
                select(PriceListAutoPartAssociation.price)
                .join(PriceList)
                .where(
                    PriceList.provider_id == provider_id,
                    PriceListAutoPartAssociation.autopart_id == autopart.id,
                )
                .order_by(
                    PriceList.date.desc().nullslast(),
                    PriceList.id.desc(),
                )
                .limit(1)
            )
            price_value = ((await session.execute(price_stmt)).scalar_one_or_none()) or 0.0
        elif price_value is None:
            price_value = 0.0

        session.add(
            SupplierOrderItem(
                supplier_order_id=supplier_order.id,
                customer_order_item_id=None,
                autopart_id=autopart.id if autopart else None,
                oem_number=oem,
                brand_name=brand,
                autopart_name=name or (autopart.name if autopart else None),
                quantity=quantity,
                price=price_value,
                min_delivery_day=item.get("min_delivery_day"),
                max_delivery_day=item.get("max_delivery_day"),
            )
        )

    await session.commit()
    await session.refresh(supplier_order)
    return supplier_order


def _assert_supplier_order_editable(order: SupplierOrder) -> None:
    if order.sent_at is not None or order.status in {
        SUPPLIER_ORDER_STATUS.SENT,
        SUPPLIER_ORDER_STATUS.REMOVED,
    }:
        raise ValueError("Редактировать можно только заказ, который ещё не отправлен")


async def _latest_supplier_item_offer(
    session: AsyncSession,
    *,
    provider_id: int,
    provider_config_id: int | None,
    autopart_id: int,
) -> tuple[Decimal | None, int, int | None]:
    ranked_pricelists = (
        select(
            PriceList.id.label("pricelist_id"),
            PriceList.date.label("pricelist_date"),
            PriceList.provider_config_id.label("provider_config_id"),
            func.row_number().over(
                partition_by=PriceList.provider_config_id,
                order_by=(
                    PriceList.date.desc().nullslast(),
                    PriceList.id.desc(),
                ),
            ).label("latest_rank"),
        )
        .where(
            PriceList.provider_id == provider_id,
            PriceList.is_active.is_(True),
        )
    )
    if provider_config_id is not None:
        ranked_pricelists = ranked_pricelists.where(
            PriceList.provider_config_id == provider_config_id
        )
    latest_pricelists = ranked_pricelists.subquery()
    stmt = (
        select(
            PriceListAutoPartAssociation.price,
            PriceListAutoPartAssociation.multiplicity,
            latest_pricelists.c.provider_config_id,
        )
        .join(
            latest_pricelists,
            latest_pricelists.c.pricelist_id
            == PriceListAutoPartAssociation.pricelist_id,
        )
        .where(
            latest_pricelists.c.latest_rank == 1,
            PriceListAutoPartAssociation.autopart_id == autopart_id,
        )
        .order_by(
            latest_pricelists.c.pricelist_date.desc().nullslast(),
            latest_pricelists.c.pricelist_id.desc(),
        )
        .limit(1)
    )
    row = (await session.execute(stmt)).first()
    if row is None:
        return None, 1, provider_config_id
    return row.price, max(int(row.multiplicity or 1), 1), row.provider_config_id


async def _supplier_order_autopart(
    session: AsyncSession,
    *,
    autopart_id: int | None,
    oem: str,
    brand: str,
) -> AutoPart | None:
    autopart = await session.get(AutoPart, autopart_id) if autopart_id else None
    if autopart is not None:
        return autopart
    return (
        await session.execute(
            select(AutoPart)
            .join(Brand)
            .where(
                AutoPart.oem_number == preprocess_oem_number(oem),
                func.lower(Brand.name) == normalize_brand_name(brand).lower(),
            )
            .limit(1)
        )
    ).scalar_one_or_none()


async def _supplier_order_customer_item(
    session: AsyncSession,
    customer_order_item_id: int | None,
    *,
    current_supplier_item_id: int | None = None,
) -> CustomerOrderItem | None:
    if customer_order_item_id is None:
        return None
    item = await session.get(CustomerOrderItem, int(customer_order_item_id))
    if item is None:
        raise ValueError("Позиция заказа клиента не найдена")
    existing = await session.scalar(
        select(SupplierOrderItem.id).where(
            SupplierOrderItem.customer_order_item_id == item.id,
            *(
                (SupplierOrderItem.id != current_supplier_item_id,)
                if current_supplier_item_id is not None
                else ()
            ),
        )
    )
    if existing is not None:
        raise ValueError("Позиция клиента уже добавлена в другой заказ поставщику")
    return item


def _mark_customer_item_removed_from_supplier(item: CustomerOrderItem) -> None:
    item.status = CUSTOMER_ORDER_ITEM_STATUS.REJECTED
    item.ship_qty = 0
    item.reject_qty = max(int(item.requested_qty or 0), 0)
    item.supplier_id = None
    item.provider_config_id = None
    _set_reject_reason(
        item,
        "MANUAL_SUPPLIER_ORDER_REMOVAL",
        "Менеджер удалил позицию из неотправленного заказа поставщику.",
    )


def _link_customer_item_to_supplier(
    item: CustomerOrderItem,
    *,
    order: SupplierOrder,
    supplier_item: SupplierOrderItem,
    provider_config_id: int | None,
) -> None:
    requested_qty = max(int(item.requested_qty or 0), 0)
    quantity = int(supplier_item.quantity or 0)
    if requested_qty and quantity > requested_qty:
        raise ValueError(
            f"Нельзя заказать {quantity} шт.: клиент заказал {requested_qty} шт."
        )
    item.status = CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER
    item.supplier_id = int(order.provider_id)
    item.provider_config_id = provider_config_id
    item.autopart_id = supplier_item.autopart_id
    item.matched_price = supplier_item.price
    item.ship_qty = quantity
    item.reject_qty = max(requested_qty - quantity, 0)
    if item.reject_qty:
        _set_reject_reason(
            item,
            "MANUAL_PARTIAL_SUPPLIER_ORDER",
            f"Менеджер заказал у поставщика {quantity} из {requested_qty} шт.",
        )
    else:
        _clear_reject_reason(item)


async def add_supplier_order_item(
    session: AsyncSession,
    *,
    order_id: int,
    data: dict,
) -> SupplierOrder:
    order = await session.scalar(
        select(SupplierOrder).where(SupplierOrder.id == order_id).with_for_update()
    )
    if order is None:
        raise LookupError("Заказ поставщику не найден")
    _assert_supplier_order_editable(order)

    customer_item = await _supplier_order_customer_item(
        session,
        data.get("customer_order_item_id"),
    )
    oem = str(data.get("oem") or (customer_item.oem if customer_item else "")).strip()
    brand = str(data.get("brand") or (customer_item.brand if customer_item else "")).strip()
    name = str(data.get("name") or (customer_item.name if customer_item else "")).strip()
    quantity = int(data.get("quantity") or 0)
    if not oem or not brand or quantity <= 0:
        raise ValueError("Укажите OEM, бренд и количество")
    autopart = await _supplier_order_autopart(
        session,
        autopart_id=data.get("autopart_id") or (
            customer_item.autopart_id if customer_item else None
        ),
        oem=oem,
        brand=brand,
    )
    if autopart is None:
        raise ValueError("Запчасть не найдена в каталоге DragonZap")
    offer_price, multiplicity, offer_config_id = await _latest_supplier_item_offer(
        session,
        provider_id=int(order.provider_id),
        provider_config_id=order.provider_config_id,
        autopart_id=int(autopart.id),
    )
    price = data.get("price")
    if price is None:
        if offer_price is None:
            raise ValueError(
                "Позиция не найдена в актуальном прайсе поставщика; укажите цену вручную"
            )
        price = offer_price
    if quantity % multiplicity != 0:
        raise ValueError(f"Количество должно быть кратно {multiplicity}")
    supplier_item = SupplierOrderItem(
        supplier_order_id=order.id,
        customer_order_item_id=(customer_item.id if customer_item else None),
        autopart_id=autopart.id,
        oem_number=preprocess_oem_number(oem),
        brand_name=brand,
        autopart_name=name or autopart.name,
        quantity=quantity,
        price=Decimal(str(price)),
        min_delivery_day=data.get("min_delivery_day"),
        max_delivery_day=data.get("max_delivery_day"),
    )
    session.add(supplier_item)
    await session.flush()
    if customer_item is not None:
        _link_customer_item_to_supplier(
            customer_item,
            order=order,
            supplier_item=supplier_item,
            provider_config_id=offer_config_id or order.provider_config_id,
        )
    await session.commit()
    return order


async def update_supplier_order_item(
    session: AsyncSession,
    *,
    order_id: int,
    item_id: int,
    data: dict,
) -> SupplierOrder:
    order = await session.scalar(
        select(SupplierOrder).where(SupplierOrder.id == order_id).with_for_update()
    )
    if order is None:
        raise LookupError("Заказ поставщику не найден")
    _assert_supplier_order_editable(order)
    supplier_item = await session.scalar(
        select(SupplierOrderItem).where(
            SupplierOrderItem.id == item_id,
            SupplierOrderItem.supplier_order_id == order.id,
        )
    )
    if supplier_item is None:
        raise LookupError("Позиция заказа поставщику не найдена")
    old_customer_item = await session.get(
        CustomerOrderItem,
        supplier_item.customer_order_item_id,
    ) if supplier_item.customer_order_item_id else None
    customer_item = old_customer_item
    if "customer_order_item_id" in data:
        new_customer_id = data.get("customer_order_item_id")
        if old_customer_item is not None and old_customer_item.id != new_customer_id:
            _mark_customer_item_removed_from_supplier(old_customer_item)
        customer_item = await _supplier_order_customer_item(
            session,
            new_customer_id,
            current_supplier_item_id=supplier_item.id,
        )
        supplier_item.customer_order_item_id = (
            customer_item.id if customer_item is not None else None
        )
    if data.get("quantity") is not None:
        supplier_item.quantity = int(data["quantity"])
    if data.get("price") is not None:
        supplier_item.price = Decimal(str(data["price"]))
    if customer_item is not None:
        _link_customer_item_to_supplier(
            customer_item,
            order=order,
            supplier_item=supplier_item,
            provider_config_id=(
                customer_item.provider_config_id or order.provider_config_id
            ),
        )
    await session.commit()
    return order


async def delete_supplier_order_item(
    session: AsyncSession,
    *,
    order_id: int,
    item_id: int,
) -> SupplierOrder:
    order = await session.scalar(
        select(SupplierOrder).where(SupplierOrder.id == order_id).with_for_update()
    )
    if order is None:
        raise LookupError("Заказ поставщику не найден")
    _assert_supplier_order_editable(order)
    supplier_item = await session.scalar(
        select(SupplierOrderItem).where(
            SupplierOrderItem.id == item_id,
            SupplierOrderItem.supplier_order_id == order.id,
        )
    )
    if supplier_item is None:
        raise LookupError("Позиция заказа поставщику не найдена")
    if supplier_item.customer_order_item_id is not None:
        customer_item = await session.get(
            CustomerOrderItem,
            supplier_item.customer_order_item_id,
        )
        if customer_item is not None:
            _mark_customer_item_removed_from_supplier(customer_item)
    await session.delete(supplier_item)
    await session.commit()
    return order


async def _refresh_after_rollback(session: AsyncSession, *groups) -> None:
    """Перечитывает объекты, «просроченные» откатом транзакции.

    После ``rollback`` SQLAlchemy помечает все загруженные объекты просроченными.
    В асинхронном коде первое же обращение к такому объекту
    (``config.customer_id``) падало с ``greenlet_spawn``: письмо не сохранялось,
    отметка ящика не двигалась, а вся оставшаяся пачка писем падала следом
    и повторялась на каждом проходе.
    """
    seen: set[int] = set()
    for group in groups:
        for obj in group or ():
            if obj is None or id(obj) in seen:
                continue
            seen.add(id(obj))
            try:
                await session.refresh(obj)
                if isinstance(obj, CustomerOrderConfig):
                    # Клиент нужен уведомлениям об ошибке импорта; без явной
                    # подгрузки обращение к config.customer снова падало.
                    await session.refresh(obj, attribute_names=["customer"])
            except Exception as exc:  # noqa: BLE001
                logger.warning("Could not refresh %r after rollback: %s", obj, exc)


async def process_customer_orders(
    session: AsyncSession,
    customer_id: Optional[int] = None,
    config_id: Optional[int] = None,
) -> None:
    order_accounts = await crud_email_account.get_active_by_purpose(session, "orders_in")
    if not order_accounts and (
        not EMAIL_NAME_ORDER or not EMAIL_PASSWORD_ORDER or not EMAIL_HOST_ORDER
    ):
        logger.warning("Order email credentials are not configured.")
        return

    config_stmt = (
        select(CustomerOrderConfig)
        .where(CustomerOrderConfig.is_active.is_(True))
        .options(joinedload(CustomerOrderConfig.customer))
    )
    if customer_id is not None:
        config_stmt = config_stmt.where(CustomerOrderConfig.customer_id == customer_id)
    if config_id is not None:
        config_stmt = config_stmt.where(
            CustomerOrderConfig.customer_id == select(CustomerOrderConfig.customer_id)
            .where(CustomerOrderConfig.id == config_id).scalar_subquery()
        )
    configs = await session.execute(config_stmt)
    configs = configs.scalars().all()
    if not configs:
        logger.info("No active customer order configs found.")
        return

    # Import stubs are committed before parsing so an OOM/restart cannot lose
    # the source identity. Fetch their exact UIDs alongside new mail; lowering
    # the normal UID floor would re-read every intervening message.
    resumable_stub = (
        ~select(CustomerOrderItem.id).where(CustomerOrderItem.order_id == CustomerOrder.id).exists()
    )
    recovery_rows = (
        await session.execute(
            select(
                CustomerOrder.order_config_id,
                CustomerOrder.source_uid,
            )
            .where(
                CustomerOrder.order_config_id.in_([config.id for config in configs]),
                CustomerOrder.status == CUSTOMER_ORDER_STATUS.NEW,
                CustomerOrder.file_hash.is_not(None),
                CustomerOrder.source_uid.is_not(None),
                resumable_stub,
            )
            .distinct()
        )
    ).all()
    recovery_uids_by_config: dict[int, set[int]] = {}
    for row in recovery_rows:
        if row.order_config_id is None or row.source_uid is None:
            continue
        recovery_uids_by_config.setdefault(int(row.order_config_id), set()).add(int(row.source_uid))
    if recovery_uids_by_config:
        logger.info(
            "Customer order recovery will fetch interrupted IMAP UIDs: %s",
            {config_key: sorted(uids) for config_key, uids in recovery_uids_by_config.items()},
        )

    specific_account_ids: set[int] = set()
    for cfg in configs:
        specific_account_ids.update(_get_config_email_account_ids(cfg))
    if order_accounts and specific_account_ids:
        order_accounts = [
            account for account in order_accounts if account.id in specific_account_ids
        ]

    config_by_email: dict[str, list[CustomerOrderConfig]] = {}
    global_sender_filter: set[str] = set()
    account_sender_filter: dict[int, set[str]] = {}
    global_configs_for_uid: list[CustomerOrderConfig] = []
    account_configs_for_uid: dict[int, list[CustomerOrderConfig]] = {}
    for config in configs:
        emails = _config_sender_emails(config)
        config_account_ids = _get_config_email_account_ids(config)
        for email in emails:
            config_by_email.setdefault(email, []).append(config)
            if not config_account_ids:
                global_sender_filter.add(email)
            else:
                for account_id in config_account_ids:
                    account_sender_filter.setdefault(account_id, set()).add(email)
        if not config_account_ids:
            global_configs_for_uid.append(config)
        else:
            for account_id in config_account_ids:
                account_configs_for_uid.setdefault(account_id, []).append(config)

    # Для автоматического шедулера ускоряем IMAP-запросы по UID.
    # В ручных запусках (customer_id/config_id) сохраняем старую
    # дату-поиска, чтобы можно было импортировать исторические письма.
    use_uid_optimization = customer_id is None and config_id is None

    inbox_settings = await crud_customer_order_inbox_settings.get_or_create(session)
    lookback_days = max(1, int(inbox_settings.lookback_days or 1))
    mark_seen = bool(inbox_settings.mark_seen)
    date_from = now_moscow().date() - timedelta(days=lookback_days - 1)

    messages: list[tuple[object, Optional[object]]] = []
    if order_accounts:
        unique_accounts = {}
        for account in order_accounts:
            host = (account.imap_host or EMAIL_HOST_ORDER or "").strip().lower()
            folders = tuple(
                folder.casefold()
                for folder in resolve_imap_folders(
                    account.imap_folder,
                    getattr(account, "imap_additional_folders", None),
                    default=EMAIL_FOLDER_ORDER or DEFAULT_IMAP_FOLDER,
                )
            )
            port = account.imap_port or IMAP_SERVER
            key = (account.email.strip().lower(), host, folders, port)
            if key not in unique_accounts:
                unique_accounts[key] = account
        order_accounts = list(unique_accounts.values())

        for account in order_accounts:
            if _customer_orders_fetch_limit_reached(len(messages)):
                logger.info(
                    "Customer order fetch limit reached before account processing: limit=%s",
                    CUSTOMER_ORDERS_FETCH_LIMIT,
                )
                break
            host = account.imap_host or EMAIL_HOST_ORDER
            transport = (account.transport or "smtp").strip().lower()
            folders = resolve_imap_folders(
                account.imap_folder,
                getattr(account, "imap_additional_folders", None),
                default=EMAIL_FOLDER_ORDER or DEFAULT_IMAP_FOLDER,
            )
            allowed_senders = set(global_sender_filter)
            allowed_senders.update(account_sender_filter.get(int(account.id), set()))
            recovery_uids: set[int] = set()
            for cfg in configs:
                if cfg.id not in recovery_uids_by_config:
                    continue
                config_account_ids = _get_config_email_account_ids(cfg)
                if not config_account_ids or account.id in config_account_ids:
                    recovery_uids.update(recovery_uids_by_config[cfg.id])
            folder_uid_floor: dict[str, int] = {}
            if use_uid_optimization:
                uid_configs = list(global_configs_for_uid)
                uid_configs.extend(account_configs_for_uid.get(int(account.id), []))
                for folder in folders:
                    normalized_folder = normalize_imap_folder(folder)
                    floor_uid = 0
                    for cfg in uid_configs:
                        floor_uid = max(
                            floor_uid,
                            _get_config_last_uid(
                                cfg,
                                normalized_folder,
                                account_id=account.id,
                            ),
                        )
                    if floor_uid > 0:
                        folder_uid_floor[folder] = floor_uid
            if transport == "resend_api":
                try:
                    remaining_limit = _remaining_customer_orders_fetch_limit(len(messages))
                    account_messages = await _fetch_resend_messages(
                        account,
                        date_from,
                        allowed_senders=allowed_senders,
                        limit=remaining_limit,
                    )
                    fetched_count = len(account_messages)
                    account_messages = _filter_messages_by_senders(
                        account_messages, allowed_senders
                    )
                    logger.debug(
                        "Order inbox %s transport=%s fetched=%s " "matched_sender=%s",
                        account.email,
                        transport,
                        fetched_count,
                        len(account_messages),
                    )
                    messages.extend([(msg, account) for msg in account_messages])
                    if _customer_orders_fetch_limit_reached(len(messages)):
                        logger.info(
                            "Customer order fetch limit reached after Resend account %s: limit=%s",
                            account.email,
                            CUSTOMER_ORDERS_FETCH_LIMIT,
                        )
                        break
                except Exception as exc:
                    logger.error(
                        "Order inbox fetch failed for Resend %s: %s",
                        account.email,
                        exc,
                        exc_info=True,
                    )
                continue
            if account.oauth_provider == "google":
                try:
                    account_messages = []
                    for label in folders:
                        remaining_limit = _remaining_customer_orders_fetch_limit(
                            len(messages) + len(account_messages)
                        )
                        if remaining_limit == 0:
                            break
                        account_messages.extend(
                            await _fetch_gmail_messages(
                                account,
                                date_from,
                                label=label,
                                allowed_senders=allowed_senders,
                                limit=remaining_limit,
                            )
                        )
                        if _customer_orders_fetch_limit_reached(
                            len(messages) + len(account_messages)
                        ):
                            break
                    fetched_count = len(account_messages)
                    account_messages = _filter_messages_by_senders(
                        account_messages, allowed_senders
                    )
                    logger.debug(
                        "Order inbox %s transport=%s fetched=%s " "matched_sender=%s",
                        account.email,
                        transport,
                        fetched_count,
                        len(account_messages),
                    )
                    messages.extend([(msg, account) for msg in account_messages])
                    if _customer_orders_fetch_limit_reached(len(messages)):
                        logger.info(
                            "Customer order fetch limit reached after Google account %s: limit=%s",
                            account.email,
                            CUSTOMER_ORDERS_FETCH_LIMIT,
                        )
                        break
                except Exception as exc:
                    logger.error(
                        "Order inbox fetch failed for %s: %s",
                        account.email,
                        exc,
                        exc_info=True,
                    )
                continue
            if not host:
                continue
            try:
                account_messages = []
                for folder in folders:
                    remaining_limit = _remaining_customer_orders_fetch_limit(
                        len(messages) + len(account_messages)
                    )
                    if remaining_limit == 0:
                        break
                    try:
                        account_messages.extend(
                            await _fetch_order_messages(
                                host,
                                account.email,
                                account.password,
                                folder,
                                date_from,
                                mark_seen,
                                last_uid=folder_uid_floor.get(folder),
                                port=account.imap_port or IMAP_SERVER,
                                ssl=True,
                                from_email=(
                                    next(iter(allowed_senders))
                                    if len(allowed_senders) == 1
                                    else None
                                ),
                                allowed_senders=allowed_senders,
                                limit=remaining_limit,
                                additional_uids=recovery_uids,
                            )
                        )
                    except MailboxFolderSelectError as folder_exc:
                        logger.warning(
                            'IMAP папка "%s" не найдена для %s — пропускаем. '
                            "Проверьте название папки в настройках аккаунта. "
                            "Ошибка: %s",
                            folder,
                            account.email,
                            folder_exc,
                        )
                fetched_count = len(account_messages)
                account_messages = _filter_messages_by_senders(account_messages, allowed_senders)
                logger.debug(
                    "Order inbox %s transport=imap fetched=%s " "matched_sender=%s",
                    account.email,
                    fetched_count,
                    len(account_messages),
                )
                messages.extend([(msg, account) for msg in account_messages])
                if _customer_orders_fetch_limit_reached(len(messages)):
                    logger.info(
                        "Customer order fetch limit reached after IMAP account %s: limit=%s",
                        account.email,
                        CUSTOMER_ORDERS_FETCH_LIMIT,
                    )
                    break
            except Exception as exc:
                if _is_too_many_connections_error(exc):
                    logger.warning(
                        "Order inbox fetch throttled for %s: %s",
                        account.email,
                        exc,
                    )
                else:
                    logger.error(
                        "Order inbox fetch failed for %s: %s",
                        account.email,
                        exc,
                        exc_info=True,
                    )
                continue
    else:
        try:
            fallback_last_uid = None
            if use_uid_optimization:
                normalized_folder = normalize_imap_folder(EMAIL_FOLDER_ORDER)
                uid_floor = 0
                for cfg in configs:
                    uid_floor = max(
                        uid_floor,
                        _get_config_last_uid(cfg, normalized_folder),
                    )
                if uid_floor > 0:
                    fallback_last_uid = uid_floor
            fallback_recovery_uids = {
                uid for uids in recovery_uids_by_config.values() for uid in uids
            }
            remaining_limit = _remaining_customer_orders_fetch_limit(0)
            fallback_messages = await _fetch_order_messages(
                EMAIL_HOST_ORDER,
                EMAIL_NAME_ORDER,
                EMAIL_PASSWORD_ORDER,
                EMAIL_FOLDER_ORDER,
                date_from,
                mark_seen,
                last_uid=fallback_last_uid,
                port=IMAP_SERVER,
                ssl=True,
                from_email=(
                    next(iter(global_sender_filter)) if len(global_sender_filter) == 1 else None
                ),
                allowed_senders=global_sender_filter,
                limit=remaining_limit,
                additional_uids=fallback_recovery_uids,
            )
            fetched_count = len(fallback_messages)
            fallback_messages = _filter_messages_by_senders(fallback_messages, global_sender_filter)
            logger.debug(
                "Fallback order inbox fetched=%s matched_sender=%s",
                fetched_count,
                len(fallback_messages),
            )
            messages = [(msg, None) for msg in fallback_messages]
        except Exception as exc:
            logger.error(
                "Order inbox fetch failed for fallback mailbox: %s",
                exc,
                exc_info=True,
            )
            return

    if not messages:
        logger.info("No order emails found.")
        return

    messages = _dedupe_order_messages(messages)
    messages.sort(key=_message_sort_key)

    if _customer_orders_fetch_limit_reached(len(messages)):
        logger.info(
            "Customer order candidate limit reached after dedupe: limit=%s",
            CUSTOMER_ORDERS_FETCH_LIMIT,
        )

    logger.debug(
        "Получено %d писем-кандидатов после фильтра по отправителю",
        len(messages),
    )

    for msg, inbox_account in messages:
        config = None
        attachment = None
        order = None
        order_id = None
        sender = _extract_email(msg.from_)
        filename = None
        file_bytes = b""
        file_hash = ""
        requested_total = None
        parsed_rows: List[ParsedOrderRow] | None = None
        order_number_hint = None
        routing = None
        try:
            configs_for_sender = config_by_email.get(sender) or []
            account_id = inbox_account.id if inbox_account else None
            logger.debug(
                "Processing order email sender=%s subject=%s account_id=%s "
                "attachments=%s uid=%s",
                sender,
                getattr(msg, "subject", ""),
                account_id,
                len(getattr(msg, "attachments", []) or []),
                getattr(msg, "uid", None),
            )
            if not configs_for_sender:
                logger.debug(
                    "No order config found for sender=%s account_id=%s",
                    sender,
                    account_id,
                )
            candidate_configs = _pick_configs_for_account(configs_for_sender, account_id)
            configs_for_uid_update = list(candidate_configs)
            if configs_for_sender and not candidate_configs:
                logger.debug(
                    "Sender=%s matched configs=%s but none for account_id=%s",
                    sender,
                    [cfg.id for cfg in configs_for_sender],
                    account_id,
                )
            matched_candidates = []
            has_pending_candidate = False
            for candidate in candidate_configs:
                # Достаточно собственного прайса или прайса-эталона другого клиента
                if not (candidate.pricelist_config_id or candidate.reference_pricelist_config_id):
                    logger.warning(
                        "Order config %s has neither pricelist_config_id nor "
                        "reference_pricelist_config_id; skip",
                        candidate.id,
                    )
                    continue
                msg_uid_int = _safe_uid_as_int(msg.uid)
                folder_last_uid = _get_config_last_uid(
                    candidate,
                    getattr(msg, "folder_name", None),
                    account_id=account_id,
                )
                is_recovery_uid = (
                    msg_uid_int is not None
                    and msg_uid_int in recovery_uids_by_config.get(candidate.id, set())
                )
                already_seen = (
                    msg_uid_int is not None
                    and msg_uid_int <= folder_last_uid
                    and not is_recovery_uid
                )
                if already_seen:
                    logger.debug(
                        "Skip order config %s for sender=%s: "
                        "msg_uid=%s <= last_uid=%s folder=%s",
                        candidate.id,
                        sender,
                        msg_uid_int,
                        folder_last_uid,
                        getattr(msg, "folder_name", None),
                    )
                if not _match_pattern(candidate.order_subject_pattern, msg.subject):
                    logger.debug(
                        "Skip order config %s for sender=%s: "
                        "subject mismatch pattern=%r subject=%r",
                        candidate.id,
                        sender,
                        candidate.order_subject_pattern,
                        getattr(msg, "subject", None),
                    )
                    continue
                candidate_attachment = _select_order_attachment(
                    candidate,
                    msg.attachments,
                )
                if candidate_attachment is None:
                    logger.debug(
                        "Skip order config %s for sender=%s: "
                        "no suitable attachment filename_pattern=%r files=%s",
                        candidate.id,
                        sender,
                        candidate.order_filename_pattern,
                        [getattr(item, "filename", None) for item in (msg.attachments or [])],
                    )
                    continue
                matched_candidates.append((candidate, candidate_attachment))
                has_pending_candidate = has_pending_candidate or not already_seen

            if not has_pending_candidate:
                matched_candidates = []
            if matched_candidates:
                config, attachment = matched_candidates[0]
            if len(matched_candidates) > 1:
                brand_aliases = await _load_brand_alias_map(session)
                comparisons = []
                for candidate, candidate_attachment in matched_candidates:
                    comparison = {
                        "config": candidate, "filename": candidate_attachment.filename,
                    }
                    try:
                        parsed = _parse_order_attachment(
                            candidate_attachment.payload or b"",
                            candidate_attachment.filename or "order.xlsx", candidate,
                        )
                        comparison["rows"] = parsed[0]
                        if not parsed[0]:
                            comparison["parse_error"] = "Не распознаны строки заказа"
                    except Exception as exc:
                        comparison["parse_error"] = str(exc)[:300]
                    comparisons.append(comparison)
                received_at = getattr(msg, "received_at", None) or getattr(msg, "date", None)
                if not isinstance(received_at, datetime):
                    received_at = now_moscow()
                if received_at.tzinfo is None:
                    received_at = received_at.replace(tzinfo=now_moscow().tzinfo)
                routing = await compare_order_pricelists(
                    session, comparisons, received_at,
                    lambda oem, brand: _normalize_key(oem, brand, brand_aliases),
                    _estimate_customer_order_rejections,
                )
                if routing["selected_order_config_id"] is not None:
                    config, attachment = next(
                        pair for pair in matched_candidates
                        if pair[0].id == routing["selected_order_config_id"]
                    )

            if not config or not attachment:
                if not msg.attachments:
                    logger.info("No attachment for order email uid=%s", msg.uid)
                if (
                    inbox_account
                    and (inbox_account.transport or "").strip().lower() == "resend_api"
                    and msg.received_at
                ):
                    inbox_account.resend_last_received_at = msg.received_at
                    session.add(inbox_account)
                    await session.commit()
                continue

            filename = attachment.filename or "order.xlsx"
            file_bytes = attachment.payload or b""
            file_hash = hashlib.sha256(file_bytes).hexdigest()
            body_text = msg.text or ""
            if not body_text and msg.html:
                body_text = _strip_html(msg.html)
            order_number_hint = _extract_order_number(config, msg.subject, filename, body_text)

            # The Parts-Soft poller and the mailbox poller may see the same
            # order at the same time. Hold one customer-scoped transaction
            # lock from the first duplicate check through the final outcome.
            await lock_customer_order_identity(session, int(config.customer_id))

            existing_order = await _find_duplicate_file_delivery(
                session,
                customer_id=int(config.customer_id),
                file_hash=file_hash,
                msg=msg,
                sender=sender,
                order_number_hint=order_number_hint,
            )
            if existing_order:
                if await _is_resumable_import_stub(session, existing_order):
                    order = existing_order
                    order_id = existing_order.id
                    logger.warning(
                        "Resume interrupted customer order import: "
                        "order_id=%s uid=%s filename=%s",
                        order_id,
                        getattr(msg, "uid", None),
                        filename,
                    )
                else:
                    _apply_matched_email_state_for_configs(
                        session,
                        configs_for_uid_update or [config],
                        msg,
                        inbox_account,
                    )
                    await _send_order_import_notification(
                        session,
                        config,
                        sender,
                        getattr(msg, "subject", None),
                        filename,
                        success=False,
                        reason="Дубликат файла: заказ уже загружен ранее",
                        order_number=(existing_order.order_number or order_number_hint),
                    )
                    await session.commit()
                    continue

            if order is None:
                order = await _create_import_order_stub(
                    session,
                    config,
                    sender,
                    msg,
                    filename,
                    file_hash,
                    order_number=order_number_hint,
                )
                order_id = order.id
            await _save_order_source_file(order, file_bytes)

            if routing is not None:
                order.external_payload = {
                    **(order.external_payload or {}), "pricelist_routing": routing,
                }
                order.order_config_id = config.id

            try:
                (
                    parsed_rows,
                    order_date,
                    order_number_file,
                    file_buffer,
                    file_ext,
                ) = _parse_order_attachment(file_bytes, filename, config)
            except Exception as exc:
                logger.error(
                    "Failed to parse order email uid=%s: %s",
                    getattr(msg, "uid", None),
                    exc,
                    exc_info=True,
                )
                order = await _ensure_import_order_stub(
                    session,
                    order_id=order_id,
                    config=config,
                    sender=sender,
                    msg=msg,
                    filename=filename,
                    file_hash=file_hash,
                    order_number=order_number_hint,
                )
                order_id = order.id
                if routing is not None:
                    order.external_payload = {
                        **(order.external_payload or {}), "pricelist_routing": routing,
                    }
                await _store_import_error(
                    session,
                    config,
                    order,
                    msg,
                    inbox_account,
                    file_bytes,
                    configs_for_uid_update,
                    reason=(
                        str(exc)
                        if str(exc).startswith("Неподдерживаемый тип файла:")
                        else f"Ошибка разбора файла: {exc}"
                    ),
                )
                continue

            if order.order_date is None and order_date:
                order.order_date = order_date
            if not order.order_number:
                order.order_number = order_number_file or order_number_hint
            session.add(order)
            await session.flush()

            requested_total = _compute_order_requested_total(parsed_rows)
            if not parsed_rows:
                logger.info("No order rows found in %s", filename)
                await _store_import_error(
                    session,
                    config,
                    order,
                    msg,
                    inbox_account,
                    file_bytes,
                    configs_for_uid_update,
                    reason="Не удалось распознать строки заказа",
                    total_amount=requested_total,
                    rows_count=0,
                )
                continue

            emex_config = (
                await session.get(CustomerPriceListConfig, config.pricelist_config_id)
                if config.pricelist_config_id else None
            )
            if emex_config and emex_config.emex_price_list_code and emex_config.emex_import_orders:
                from dz_fastapi.services.customer_order_identity import emex_item_key
                from dz_fastapi.services.emex_orders import matching_email_order

                duplicate = await matching_email_order(
                    session, emex_config, order.order_number, parsed_rows,
                )
                order.external_payload = {
                    **(order.external_payload or {}),
                    "emex_config_id": emex_config.id,
                    "emex_rows": [emex_item_key(row) for row in parsed_rows],
                }
                if duplicate:
                    order.processing_state = "EMEX_EMAIL_DUPLICATE"
                    order.external_payload = {
                        **order.external_payload, "duplicate_of": duplicate.id,
                    }
                    order.deleted_at = now_moscow()
                    _apply_matched_email_state_for_configs(
                        session, configs_for_uid_update or [config], msg, inbox_account,
                    )
                    await session.commit()
                else:
                    order.processing_state = "EMEX_EMAIL_REVIEW"
                    order.processing_owner = "REVIEW_REQUIRED"
                    await _store_import_error(
                        session, config, order, msg, inbox_account, file_bytes,
                        configs_for_uid_update,
                        reason="Письмо Emex ожидает сверки с API по SubId или GlobalId",
                        total_amount=requested_total, rows_count=len(parsed_rows),
                    )
                continue

            duplicate_match = await _find_partssoft_order_duplicate_match(
                session,
                customer_id=config.customer_id,
                rows=parsed_rows,
                order_number=order_number_file or order_number_hint,
                order_date=order_date,
                received_at=order.received_at,
                exclude_order_id=order.id,
            )
            duplicate_partssoft_order = (
                duplicate_match.order if duplicate_match is not None else None
            )
            if duplicate_partssoft_order is not None:
                stub_source_path = _order_source_storage_path(order)
                duplicate_partssoft_order.order_config_id = (
                    duplicate_partssoft_order.order_config_id or config.id
                )
                duplicate_partssoft_order.source_email = sender
                duplicate_partssoft_order.source_uid = _safe_uid_as_int(getattr(msg, "uid", None))
                duplicate_partssoft_order.source_subject = getattr(msg, "subject", None)
                duplicate_partssoft_order.source_filename = filename
                duplicate_partssoft_order.file_hash = file_hash
                duplicate_partssoft_order.identity_match_basis = duplicate_match.basis
                # the site had no client number of its own: take the one from the letter
                email_number = order_number_file or order_number_hint
                if email_number and not clean_order_number(
                    (duplicate_partssoft_order.external_payload or {}).get(
                        "load_order_client_number"
                    )
                ):
                    duplicate_partssoft_order.order_number = email_number
                if duplicate_partssoft_order.processing_owner == "PARTS_SOFT_SITE":
                    duplicate_partssoft_order.processing_owner = "REVIEW_REQUIRED"
                    duplicate_partssoft_order.processing_state = "EMAIL_SOURCE_CONFLICT"
                await _save_order_source_file(duplicate_partssoft_order, file_bytes)
                session.add(duplicate_partssoft_order)
                await session.delete(order)
                _apply_matched_email_state_for_configs(
                    session,
                    configs_for_uid_update or [config],
                    msg,
                    inbox_account,
                )
                await session.commit()
                if stub_source_path:
                    with suppress(OSError):
                        os.remove(stub_source_path)
                await _send_order_import_notification(
                    session,
                    config,
                    sender,
                    getattr(msg, "subject", None),
                    filename,
                    success=True,
                    reason=(
                        "Заказ уже получен из Parts-Soft; письмо привязано "
                        "к существующему заказу, дубль не создан"
                    ),
                    order_number=duplicate_partssoft_order.order_number,
                    total_amount=requested_total,
                    rows_count=len(parsed_rows),
                )
                logger.info(
                    "Customer order email linked to Parts-Soft order: "
                    "partssoft_order_id=%s external_order_id=%s file_hash=%s",
                    duplicate_partssoft_order.id,
                    duplicate_partssoft_order.external_order_id,
                    file_hash,
                )
                continue

            if routing and routing["basis"] == "review_required":
                await _store_import_error(
                    session, config, order, msg, inbox_account, file_bytes,
                    configs_for_uid_update,
                    reason=(
                        "Не удалось выбрать прайс с наименьшим процентом отказа. "
                        "Выберите конфигурацию в карточке заказа. "
                        "Заказы поставщикам и ответ с отказами не сформированы."
                    ),
                )
                continue

            try:
                await _complete_imported_order_processing(
                    session,
                    config,
                    order,
                    parsed_rows,
                    file_buffer,
                    file_ext,
                    filename,
                    requested_total,
                )
                _apply_matched_email_state_for_configs(
                    session,
                    configs_for_uid_update or [config],
                    msg,
                    inbox_account,
                )
                await session.commit()
            except Exception as exc:
                await session.rollback()
                await _refresh_after_rollback(session, configs, order_accounts)
                logger.error(
                    "Failed to process order email uid=%s: %s",
                    getattr(msg, "uid", None),
                    exc,
                    exc_info=True,
                )
                order = await _ensure_import_order_stub(
                    session,
                    order_id=order_id,
                    config=config,
                    sender=sender,
                    msg=msg,
                    filename=filename,
                    file_hash=file_hash,
                    order_number=order_number_file or order_number_hint,
                    order_date=order_date,
                )
                order_id = order.id
                if routing is not None:
                    order.external_payload = {
                        **(order.external_payload or {}), "pricelist_routing": routing,
                    }
                await _store_import_error(
                    session,
                    config,
                    order,
                    msg,
                    inbox_account,
                    file_bytes,
                    configs_for_uid_update,
                    reason=f"Ошибка обработки: {exc}",
                    total_amount=requested_total,
                    rows_count=len(parsed_rows),
                )
        except Exception as exc:
            await session.rollback()
            await _refresh_after_rollback(session, configs, order_accounts)
            if config and attachment and filename is not None:
                try:
                    order = await _ensure_import_order_stub(
                        session,
                        order_id=order_id,
                        config=config,
                        sender=sender,
                        msg=msg,
                        filename=filename,
                        file_hash=(file_hash or hashlib.sha256(file_bytes).hexdigest()),
                        order_number=order_number_hint,
                    )
                    order_id = order.id
                    if routing is not None:
                        order.external_payload = {
                            **(order.external_payload or {}), "pricelist_routing": routing,
                        }
                    await _store_import_error(
                        session,
                        config,
                        order,
                        msg,
                        inbox_account,
                        file_bytes,
                        configs_for_uid_update if config else None,
                        reason=f"Ошибка обработки: {exc}",
                        total_amount=requested_total,
                        rows_count=len(parsed_rows or []),
                    )
                except Exception as persist_exc:
                    await session.rollback()
                    await _refresh_after_rollback(session, configs, order_accounts)
                    logger.error(
                        "Failed to persist order import error uid=%s: %s",
                        getattr(msg, "uid", None),
                        persist_exc,
                        exc_info=True,
                    )
            logger.error(
                "Failed to process order email uid=%s: %s",
                getattr(msg, "uid", None),
                exc,
                exc_info=True,
            )


def _config_order_recipients(config: Optional[ProviderPriceListConfig]) -> list[str]:
    recipients = _normalize_email_list(getattr(config, "order_emails", None))
    if not recipients:
        recipients = _normalize_email_list(getattr(config, "order_email_to", None))
    return recipients


async def _resolve_supplier_order_configs(
    session: AsyncSession,
    order: SupplierOrder,
) -> list[ProviderPriceListConfig]:
    """Настройки прайса, чьи адреса, тема и пр. относятся к заказу.

    1. Заказ привязан к одному прайсу — он.
    2. Иначе прайсы из позиций клиентского заказа, по которым собран заказ
       (их может быть несколько, если деление по прайсам выключено).
    3. Иначе (позиции добавлены вручную) — активные прайсы поставщика
       с заполненными адресами заказа. Раньше в этих случаях письмо
       уходило на почту из «Контактов», минуя адреса заказов.
    """
    if order.provider_config is not None:
        return [order.provider_config]
    config_ids = {
        int(config_id)
        for config_id in (
            await session.scalars(
                select(CustomerOrderItem.provider_config_id)
                .join(
                    SupplierOrderItem,
                    SupplierOrderItem.customer_order_item_id
                    == CustomerOrderItem.id,
                )
                .where(
                    SupplierOrderItem.supplier_order_id == order.id,
                    CustomerOrderItem.provider_config_id.is_not(None),
                )
                .distinct()
            )
        ).all()
        if config_id is not None
    }
    if config_ids:
        configs = (
            await session.scalars(
                select(ProviderPriceListConfig)
                .where(ProviderPriceListConfig.id.in_(config_ids))
                .order_by(ProviderPriceListConfig.id)
            )
        ).all()
        return list(configs)
    configs = (
        await session.scalars(
            select(ProviderPriceListConfig)
            .where(
                ProviderPriceListConfig.provider_id == order.provider_id,
                ProviderPriceListConfig.is_active.is_(True),
            )
            .order_by(ProviderPriceListConfig.id)
        )
    ).all()
    return [config for config in configs if _config_order_recipients(config)]


# Повторы отправки заказа поставщику: паузы между попытками растут, чтобы
# переждать временный сбой почты, но не засыпать поставщика письмами.
SUPPLIER_ORDER_RETRY_DELAYS_MIN = (1, 2, 3, 5)
SUPPLIER_ORDER_MAX_SEND_ATTEMPTS = len(SUPPLIER_ORDER_RETRY_DELAYS_MIN) + 1
SUPPLIER_ORDER_NO_RECIPIENT_ERROR = "Не указан адрес получателя заказа"
# Старые заказы в ERROR сами не повторяем и не поднимаем тревогу: устаревший
# заказ поставщику нельзя отправлять без решения человека.
SUPPLIER_ORDER_RETRY_WINDOW = timedelta(hours=48)
SUPPLIER_ORDER_ALERT_WINDOW = timedelta(days=7)


def _as_moscow(value: datetime | None) -> datetime | None:
    if value is not None and value.tzinfo is None:
        return value.replace(tzinfo=ZoneInfo("Europe/Moscow"))
    return value


def _supplier_order_retry_delay(attempts: int) -> timedelta:
    index = min(max(int(attempts or 1) - 1, 0), len(SUPPLIER_ORDER_RETRY_DELAYS_MIN) - 1)
    return timedelta(minutes=SUPPLIER_ORDER_RETRY_DELAYS_MIN[index])


def _supplier_order_error_is_permanent(order: SupplierOrder) -> bool:
    """Ошибки, которые повтор не исправит: нужно вмешательство человека."""
    return str(order.last_send_error or "").startswith(SUPPLIER_ORDER_NO_RECIPIENT_ERROR)


def _supplier_order_retry_due(order: SupplierOrder, now: datetime) -> bool:
    if order.status != SUPPLIER_ORDER_STATUS.ERROR or order.sent_at is not None:
        return False
    if _supplier_order_error_is_permanent(order):
        return False
    created = _as_moscow(order.created_at)
    if created is not None and now - created > SUPPLIER_ORDER_RETRY_WINDOW:
        return False
    attempts = int(order.send_attempts or 0)
    if attempts >= SUPPLIER_ORDER_MAX_SEND_ATTEMPTS:
        return False
    last = _as_moscow(order.last_send_attempt_at)
    if last is None:
        return True
    return now - last >= _supplier_order_retry_delay(attempts)


async def collect_supplier_order_send_alerts(session: AsyncSession) -> list[dict]:
    """Заказы, которые не ушли и сами уже не уйдут; помечает, что сообщили."""
    orders = (
        await session.execute(
            select(SupplierOrder)
            .options(joinedload(SupplierOrder.provider))
            .where(
                SupplierOrder.status == SUPPLIER_ORDER_STATUS.ERROR,
                SupplierOrder.send_alerted_at.is_(None),
                SupplierOrder.created_at >= now_moscow() - SUPPLIER_ORDER_ALERT_WINDOW,
            )
            .with_for_update(of=SupplierOrder, skip_locked=True)
        )
    ).scalars().all()
    alerts = []
    now = now_moscow()
    for order in orders:
        permanent = _supplier_order_error_is_permanent(order)
        exhausted = int(order.send_attempts or 0) >= SUPPLIER_ORDER_MAX_SEND_ATTEMPTS
        too_old_to_retry = (
            order.created_at is not None
            and now - _as_moscow(order.created_at) > SUPPLIER_ORDER_RETRY_WINDOW
        )
        if not (permanent or exhausted or too_old_to_retry):
            continue
        order.send_alerted_at = now
        alerts.append(
            {
                "id": order.id,
                "provider": order.provider.name if order.provider else None,
                "attempts": int(order.send_attempts or 0),
                "error": str(order.last_send_error or "")[:300],
                "permanent": permanent,
            }
        )
    await session.commit()
    return alerts


async def send_supplier_orders(
    session: AsyncSession,
    supplier_order_ids: List[int],
) -> Dict[str, int]:
    if not supplier_order_ids:
        return {"sent": 0, "failed": 0}

    stmt = (
        select(SupplierOrder)
        .where(SupplierOrder.id.in_(supplier_order_ids))
        .options(
            joinedload(SupplierOrder.items)
            .joinedload(SupplierOrderItem.autopart)
            .joinedload(AutoPart.brand),
            joinedload(SupplierOrder.provider),
            joinedload(SupplierOrder.provider_config),
        )
    )
    result = await session.execute(stmt)
    orders = result.unique().scalars().all()
    sent = 0
    failed = 0
    skipped_empty = 0

    account = await _get_out_account(session, "orders_out")
    smtp_kwargs = {}
    if account:
        smtp_kwargs = build_email_delivery_kwargs(account)
    default_stub_email = await _supplier_order_stub_address_from_settings(session)

    for order in orders:
        if order.source_one_c:
            continue
        if not order.items:
            # Все позиции убрали (удалили в заказе поставщику или клиент
            # отказался): пустое письмо поставщику уходить не должно.
            logger.info("Supplier order %s has no items: not sent, removed", order.id)
            if order.status in (SUPPLIER_ORDER_STATUS.NEW, SUPPLIER_ORDER_STATUS.SCHEDULED):
                await session.delete(order)
            skipped_empty += 1
            continue
        order.last_send_attempt_at = now_moscow()
        order.last_send_error = None
        order.send_attempts = int(order.send_attempts or 0) + 1
        provider = order.provider
        is_manual_search_order = order.source_type == ORDER_TRACKING_SOURCE.SEARCH_OFFERS.value
        # Заглушка задаётся в карточке поставщика; ручные заказы из поиска
        # предложений всегда идут поставщику.
        stub_enabled = bool(getattr(provider, "order_stub_enabled", True))
        override_email = (
            None
            if is_manual_search_order or not stub_enabled
            else (
                str(getattr(provider, "order_stub_email", "") or "").strip()
                or default_stub_email
            )
        )
        order_configs = await _resolve_supplier_order_configs(session, order)
        # Тема и название прайса берутся только когда прайс один; при
        # нескольких прайсах адреса объединяем, тема остаётся стандартной.
        order_config = order_configs[0] if len(order_configs) == 1 else None
        configured_recipients: list[str] = []
        for candidate in order_configs:
            for address in _config_order_recipients(candidate):
                if address not in configured_recipients:
                    configured_recipients.append(address)
        original_recipient = (
            ",".join(configured_recipients)
            or _build_supplier_order_recipient(provider, use_override=False)
        )
        # Поставщику TISS заказ уходит по API. Заглушка действует и здесь:
        # пока она включена, настоящий заказ не создаётся.
        if not override_email and await tiss_orders.handles(session, order.provider_id):
            try:
                await tiss_orders.send_order(session, order)
                order.status = SUPPLIER_ORDER_STATUS.SENT
                order.sent_at = now_moscow()
                order.sent_to_stub = False
                order.send_alerted_at = None
                sent += 1
            except Exception as exc:
                logger.error("Failed to send supplier order %s to TISS: %s", order.id, exc)
                order.status = SUPPLIER_ORDER_STATUS.ERROR
                order.last_send_error = str(exc)[:2000]
                # Сами не повторяем: без ответа неизвестно, создан ли заказ.
                order.send_attempts = SUPPLIER_ORDER_MAX_SEND_ATTEMPTS
                failed += 1
            continue
        service = (
            None if override_email
            else await supplier_api.service_of(session, order.provider_id)
        )
        if service:
            try:
                problems = await supplier_api.send_order(session, service, order)
                order.status = SUPPLIER_ORDER_STATUS.SENT
                order.sent_at = now_moscow()
                order.sent_to_stub = False
                order.send_alerted_at = None
                order.last_send_error = problems
                sent += 1
            except Exception as exc:
                logger.error(
                    "Failed to send supplier order %s to %s: %s", order.id, service, exc,
                )
                order.status = SUPPLIER_ORDER_STATUS.ERROR
                order.last_send_error = str(exc)[:2000]
                # Сами не повторяем: без ответа неизвестно, создан ли заказ.
                order.send_attempts = SUPPLIER_ORDER_MAX_SEND_ATTEMPTS
                failed += 1
            continue
        to_email = override_email or original_recipient
        if not to_email:
            order.status = SUPPLIER_ORDER_STATUS.ERROR
            order.last_send_error = SUPPLIER_ORDER_NO_RECIPIENT_ERROR
            failed += 1
            continue

        try:
            rows, total_qty, total_sum = _build_supplier_order_rows(order)
            attachment_bytes = _build_supplier_order_attachment_bytes(
                order=order,
                rows=rows,
                total_qty=total_qty,
                total_sum=total_sum,
            )
            provider_name = provider.name if provider and provider.name else "Поставщик"
            attachment_filename = _supplier_order_attachment_filename(order.id)
            body = _build_supplier_order_body_html(
                order=order,
                rows=rows,
                total_qty=total_qty,
                total_sum=total_sum,
            )
            subject = f"Заказ поставщику № {order.id}"
            provider_config_name = str(
                getattr(order_config, "name_price", "") or ""
            ).strip()
            if provider_config_name:
                subject = f"{subject} / {provider_config_name}"
            # Робот поставщика разбирает заказ по коду в теме — тема из
            # настроек прайса заменяет стандартную целиком.
            custom_subject = str(
                getattr(order_config, "order_email_subject", "") or ""
            ).strip()
            if custom_subject:
                subject = custom_subject
            if override_email:
                original_recipient_label = original_recipient or "не указан"
                subject = f"[STUB] {subject}"
                body = (
                    "<p><b>Заглушка отправки заказа поставщику.</b></p>"
                    f"<p>Письмо отправлено только на "
                    f"{escape(override_email)} для ручной сверки.<br/>"
                    f"Поставщик: {escape(provider_name)}<br/>"
                    f"Исходный адресат: "
                    f"{escape(original_recipient_label)}</p>"
                    f"{body}"
                )
            logger.info(
                "Sending supplier order email: order_id=%s to=%s "
                "filename=%s attachment_size=%s attachment_head=%s",
                order.id,
                to_email,
                attachment_filename,
                len(attachment_bytes),
                attachment_bytes[:8].hex(),
            )
            delivered = await _send_email_attachment_async(
                to_email,
                subject,
                body,
                attachment_bytes,
                attachment_filename,
                True,
                log_source="supplier_order",
                log_source_id=order.id,
                auto_retry=False,
                **smtp_kwargs,
            )
            # Транспорт почты не бросает исключение, а возвращает False
            # (например, SMTP-порт закрыт): без проверки заказ ложно
            # помечался бы отправленным.
            if delivered is False and (
                int(order.send_attempts or 0) >= SUPPLIER_ORDER_MAX_SEND_ATTEMPTS
            ):
                # Последняя попытка основного канала не удалась — запасной
                # канал Resend, чтобы заказ не остался неотправленным.
                delivered, fallback_error = await asyncio.to_thread(
                    send_via_resend_fallback,
                    to_email,
                    subject,
                    body,
                    attachment_bytes,
                    attachment_filename,
                    True,
                )
                if delivered:
                    logger.warning(
                        "Supplier order %s sent via Resend fallback", order.id
                    )
                else:
                    logger.error(
                        "Supplier order %s Resend fallback failed: %s",
                        order.id,
                        fallback_error,
                    )
            if delivered is False:
                raise RuntimeError(
                    "Письмо не отправлено: ошибка почтового транспорта, "
                    "подробности в логе"
                )
            order.status = SUPPLIER_ORDER_STATUS.SENT
            order.sent_at = now_moscow()
            order.sent_to_stub = bool(override_email)
            order.last_send_error = None
            order.send_alerted_at = None
            sent += 1
        except Exception as exc:
            logger.error(
                "Failed to send supplier order %s: %s",
                order.id,
                exc,
                exc_info=True,
            )
            order.status = SUPPLIER_ORDER_STATUS.ERROR
            order.last_send_error = str(exc)[:2000]
            failed += 1

    await session.commit()
    result = {"sent": sent, "failed": failed}
    if skipped_empty:
        result["skipped_empty"] = skipped_empty
    return result


def _latest_supplier_order_cutoff(
    now: datetime,
    *,
    days: list[str],
    times: list[str],
) -> Optional[datetime]:
    """Latest configured Moscow cutoff; used to seal one accumulated batch."""
    moscow = ZoneInfo("Europe/Moscow")
    now = now.astimezone(moscow)
    day_keys = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")
    for offset in range(8):
        candidate_day = now.date() - timedelta(days=offset)
        if days and day_keys[candidate_day.weekday()] not in days:
            continue
        candidates = []
        for raw in times:
            try:
                hour, minute = map(int, str(raw).split(":"))
                if not (0 <= hour <= 23 and 0 <= minute <= 59):
                    continue
                cutoff = datetime(
                    candidate_day.year, candidate_day.month, candidate_day.day,
                    hour, minute, tzinfo=moscow,
                )
            except (TypeError, ValueError):
                continue
            if cutoff <= now:
                candidates.append(cutoff)
        if candidates:
            return max(candidates)
    return None


async def send_scheduled_supplier_orders(session: AsyncSession) -> Dict[str, int]:
    """Seal batches at each provider's cutoff, falling back to the global one."""
    now = now_moscow()
    defaults = SCHEDULER_SETTING_DEFAULTS["supplier_orders_send"]
    general = await crud_scheduler_setting.get_or_create(
        session, "supplier_orders_send", defaults
    )
    orders = (
        await session.execute(
            select(SupplierOrder)
            .options(joinedload(SupplierOrder.provider))
            .where(SupplierOrder.status.in_([
                SUPPLIER_ORDER_STATUS.NEW,
                SUPPLIER_ORDER_STATUS.SCHEDULED,
            ]))
            .order_by(SupplierOrder.created_at.asc())
            .with_for_update(of=SupplierOrder, skip_locked=True)
        )
    ).scalars().all()
    order_ids = []
    # Не ушедшие заказы повторяем сами: раньше после первой ошибки заказ
    # оставался в ERROR навсегда, пока кто-то не нажмёт «Отправить».
    retry_orders = (
        await session.execute(
            select(SupplierOrder)
            .where(SupplierOrder.status == SUPPLIER_ORDER_STATUS.ERROR)
            .with_for_update(of=SupplierOrder, skip_locked=True)
        )
    ).scalars().all()
    order_ids.extend(
        order.id for order in retry_orders if _supplier_order_retry_due(order, now)
    )
    for order in orders:
        if order.status == SUPPLIER_ORDER_STATUS.SCHEDULED:
            order_ids.append(order.id)
            continue
        provider = order.provider
        if provider and provider.order_schedule_enabled:
            days = provider.order_schedule_days or []
            times = provider.order_schedule_times or []
        elif general.enabled:
            days = general.days or []
            times = general.times or []
        else:
            continue
        if not times:
            continue
        cutoff = _latest_supplier_order_cutoff(now, days=days, times=times)
        created_at = order.created_at
        if created_at and created_at.tzinfo is None:
            created_at = created_at.replace(tzinfo=ZoneInfo("Europe/Moscow"))
        if cutoff is None or (created_at and created_at > cutoff):
            continue
        order.status = SUPPLIER_ORDER_STATUS.SCHEDULED
        order.scheduled_at = cutoff
        order_ids.append(order.id)
    if not order_ids:
        return {"sent": 0, "failed": 0}
    await session.commit()
    return await send_supplier_orders(session, order_ids)


def _serialize_price_override_context(context: PriceOverrideContext) -> dict:
    return {
        "item_id": int(context.item.id),
        "provider_id": int(context.provider.id),
        "provider_name": str(context.provider.name),
        "provider_config_id": _optional_int(context.offer.provider_config_id),
        "requested_qty": context.requested_qty,
        "available_qty": context.available_qty,
        "accepted_qty": context.accepted_qty,
        "remaining_reject_qty": context.remaining_reject_qty,
        "supplier_price": Decimal(str(context.supplier_price)),
        "offer_price": Decimal(str(context.offer_price)),
        "customer_price": Decimal(str(context.customer_price)),
        "price_diff_pct": context.price_diff_pct,
        "actual_markup_pct": context.actual_markup_pct,
        "actual_margin_pct": context.actual_margin_pct,
        "planned_markup_pct": context.planned_markup_pct,
        "price_warning_pct": context.price_warning_pct,
    }


async def _get_price_override_context(
    session: AsyncSession,
    item_id: int,
    *,
    lock_item: bool = False,
) -> PriceOverrideContext:
    stmt = (
        select(CustomerOrderItem)
        .where(CustomerOrderItem.id == item_id)
    )
    if lock_item:
        stmt = stmt.with_for_update(of=CustomerOrderItem)
    item = (
        await session.execute(stmt.execution_options(populate_existing=True))
    ).scalar_one_or_none()
    if item is None:
        raise LookupError("Позиция заказа не найдена")
    if (
        item.status != CUSTOMER_ORDER_ITEM_STATUS.REJECTED
        or item.reject_reason_code != "PRICE_TOO_HIGH"
    ):
        raise ValueError(
            "Принудительное принятие цены доступно только для отказа "
            "«Цена предложения выше допустимой для клиента»."
        )

    existing_supplier_item = await session.scalar(
        select(SupplierOrderItem.id)
        .where(SupplierOrderItem.customer_order_item_id == item.id)
        .limit(1)
    )
    if existing_supplier_item is not None:
        raise ValueError("Заказ поставщику по этой позиции уже создан")

    order = await session.get(CustomerOrder, int(item.order_id))
    if order is None or order.order_config_id is None:
        raise ValueError("У заказа не сохранена конфигурация обработки")
    config = await session.get(CustomerOrderConfig, int(order.order_config_id))
    if config is None:
        raise ValueError("Конфигурация обработки заказа больше недоступна")

    row = ParsedOrderRow(
        row_index=int(item.row_index or 0),
        oem=str(item.oem or ""),
        brand=str(item.brand or ""),
        name=item.name,
        requested_qty=int(item.requested_qty or 0),
        requested_price=(
            float(item.requested_price) if item.requested_price is not None else None
        ),
    )
    routing = (order.external_payload or {}).get("pricelist_routing") or {}
    snapshot_id = _optional_int(routing.get("pricelist_id"))
    expected_prices, offers, aliases, _ = await _prepare_customer_order_context(
        session,
        config,
        [row],
        snapshot_id=snapshot_id,
        require_published_pricelist=True,
    )
    key = _normalize_key(row.oem, row.brand, aliases)
    offer = offers.get(key)
    if offer is None:
        raise ValueError(
            "Предложение из клиентского прайса больше недоступно. "
            "Повторно обработайте заказ или назначьте поставщика вручную."
        )
    if offer.is_own_price:
        raise ValueError("Предложение относится к нашему складу, а не к поставщику")

    customer_price = _resolve_customer_target_price(
        expected_prices.get(key),
        row.requested_price,
        offer,
    )
    if customer_price is None or customer_price <= 0:
        raise ValueError("Не удалось определить цену клиента для этой позиции")
    regular_plan = _plan_customer_order_allocations(
        config, row, offer, expected_prices.get(key), {},
    )
    if regular_plan.allocations:
        raise ValueError(
            "Есть подходящее предложение без принудительного принятия цены. "
            "Используйте «Проверить сейчас»."
        )
    supplier_price = float(offer.supplier_price or 0)
    if supplier_price <= 0:
        raise ValueError("В предложении поставщика отсутствует закупочная цена")

    provider = await session.get(Provider, int(offer.provider_id))
    if provider is None:
        raise ValueError("Поставщик предложения больше недоступен")

    requested_qty = max(0, int(item.requested_qty or 0))
    available_qty = max(0, int(offer.quantity or 0))
    accepted_qty = min(requested_qty, available_qty)
    if accepted_qty <= 0:
        raise ValueError("У поставщика больше нет доступного остатка по этой позиции")
    offer_price = float(offer.price or 0)
    price_diff_pct = _compute_price_diff_pct(customer_price, offer_price)
    actual_markup_pct = ((customer_price / supplier_price) - 1) * 100
    actual_margin_pct = ((customer_price - supplier_price) / customer_price) * 100
    planned_markup_pct = ((offer_price / supplier_price) - 1) * 100
    provider_order_config_id = _supplier_order_source_config_id(
        split_orders_by_pricelist=bool(provider.split_orders_by_pricelist),
        provider_config_id=_optional_int(offer.provider_config_id),
    )
    return PriceOverrideContext(
        item=item,
        order=order,
        offer=offer,
        provider=provider,
        provider_order_config_id=provider_order_config_id,
        requested_qty=requested_qty,
        available_qty=available_qty,
        accepted_qty=accepted_qty,
        remaining_reject_qty=requested_qty - accepted_qty,
        supplier_price=supplier_price,
        offer_price=offer_price,
        customer_price=customer_price,
        price_diff_pct=price_diff_pct,
        actual_markup_pct=actual_markup_pct,
        actual_margin_pct=actual_margin_pct,
        planned_markup_pct=planned_markup_pct,
        price_warning_pct=float(config.price_warning_pct or 5.0),
    )


async def get_customer_order_price_override_preview(
    session: AsyncSession,
    item_id: int,
) -> dict:
    context = await _get_price_override_context(session, item_id)
    return _serialize_price_override_context(context)


async def force_accept_customer_order_price(
    session: AsyncSession,
    item_id: int,
    *,
    approved_by_user_id: int,
) -> tuple[CustomerOrderItem, int, dict]:
    context = await _get_price_override_context(session, item_id, lock_item=True)
    item = context.item
    await assert_customer_credit_available(
        session,
        customer_id=int(context.order.customer_id),
    )

    supplier_order = await _get_or_create_open_supplier_order(
        session,
        provider_id=int(context.provider.id),
        provider_config_id=context.provider_order_config_id,
    )
    session.add(
        SupplierOrderItem(
            supplier_order_id=supplier_order.id,
            customer_order_item_id=item.id,
            autopart_id=context.offer.autopart_id,
            oem_number=item.oem,
            brand_name=item.brand,
            autopart_name=item.name,
            quantity=context.accepted_qty,
            price=context.supplier_price,
        )
    )

    item.status = CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER
    item.supplier_id = int(context.provider.id)
    item.provider_config_id = _optional_int(context.offer.provider_config_id)
    item.autopart_id = context.offer.autopart_id
    item.match_type = context.offer.match_type
    item.actual_oem = context.offer.actual_oem
    item.actual_brand = context.offer.actual_brand
    item.actual_name = context.offer.actual_name
    item.matched_price = context.supplier_price
    item.price_diff_pct = context.price_diff_pct
    item.ship_qty = context.accepted_qty
    item.reject_qty = context.remaining_reject_qty
    item.source_resolution_status = "price_override"
    if context.remaining_reject_qty:
        _set_reject_reason(
            item,
            "PARTIAL_STOCK",
            "Цена принята администратором; частичная отгрузка: доступно "
            f"{context.accepted_qty} из {context.requested_qty}.",
        )
    else:
        _clear_reject_reason(item)
    item.source_payload = {
        **(item.source_payload or {}),
        "price_override": {
            "approved_by_user_id": int(approved_by_user_id),
            "approved_at": now_moscow().isoformat(),
            "provider_id": int(context.provider.id),
            "provider_config_id": _optional_int(context.offer.provider_config_id),
            "supplier_order_id": int(supplier_order.id),
            "supplier_price": context.supplier_price,
            "offer_price": context.offer_price,
            "customer_price": context.customer_price,
            "price_diff_pct": context.price_diff_pct,
            "actual_markup_pct": context.actual_markup_pct,
            "actual_margin_pct": context.actual_margin_pct,
            "quantity": context.accepted_qty,
        },
    }
    preview = _serialize_price_override_context(context)
    order_id = int(item.order_id)
    supplier_order_id = int(supplier_order.id)
    await session.commit()

    try:
        await try_finalize_customer_order_response(session, order_id=order_id)
    except Exception:
        await session.rollback()
        logger.exception(
            "Failed to refresh customer response after price override: order_id=%s item_id=%s",
            order_id,
            item_id,
        )

    refreshed = (
        await session.execute(
            select(CustomerOrderItem)
            .options(joinedload(CustomerOrderItem.order))
            .where(CustomerOrderItem.id == item_id)
        )
    ).scalar_one()
    return refreshed, supplier_order_id, preview


async def recheck_rejected_customer_order_item(
    session: AsyncSession,
    item_id: int,
    *,
    checked_by_user_id: int,
) -> CustomerOrderItem:
    """Accept a formerly rejected line only when a current offer passes normal checks."""
    item = (
        await session.execute(
            select(CustomerOrderItem)
            .where(CustomerOrderItem.id == item_id)
            .with_for_update(of=CustomerOrderItem)
            .execution_options(populate_existing=True)
        )
    ).scalar_one_or_none()
    if item is None:
        raise LookupError("Позиция заказа не найдена")
    eligible_reasons = {
        "NO_OFFER", "NO_TARGET_PRICE", "OFFER_MATCH_DIAGNOSTIC", "ZERO_STOCK",
        "NONPOSITIVE_OFFER", "FILTERED_BY_SOURCE_RULE",
        "FILTERED_BY_PRICE_CONFIG", "PRICE_TOO_HIGH", "PARTIAL_STOCK",
        "MULTIPLICITY",
    }
    if (
        item.status != CUSTOMER_ORDER_ITEM_STATUS.REJECTED
        or item.reject_reason_code not in eligible_reasons
    ):
        raise ValueError("Повторная проверка доступна только для автоматического отказа")
    previous_reject_reason_code = item.reject_reason_code
    previous_reject_reason_text = item.reject_reason_text
    if await session.scalar(
        select(SupplierOrderItem.id)
        .where(SupplierOrderItem.customer_order_item_id == item.id)
        .limit(1)
    ) or await session.scalar(
        select(StockOrderItem.id)
        .where(StockOrderItem.customer_order_item_id == item.id)
        .limit(1)
    ):
        raise ValueError("По позиции уже создан заказ на поставку или сборку")

    order = await session.get(CustomerOrder, int(item.order_id))
    if order is None or order.order_config_id is None:
        raise ValueError("У заказа не сохранена конфигурация обработки")
    if order.status == CUSTOMER_ORDER_STATUS.SENT:
        raise ValueError(
            "Клиенту уже отправлен ответ по заказу. Сначала согласуйте изменение "
            "отказа с клиентом."
        )
    config = await session.get(CustomerOrderConfig, int(order.order_config_id))
    if config is None:
        raise ValueError("Конфигурация обработки заказа больше недоступна")
    response_source = None
    if order.response_file_path:
        source_bytes = await _load_order_source_file(order)
        if not source_bytes:
            raise ValueError("Исходный файл заказа недоступен для обновления ответа клиенту")
        filename = order.source_filename or "order.xlsx"
        try:
            _, _, _, file_buffer, file_ext = _parse_order_attachment(
                source_bytes, filename, config,
            )
        except Exception as exc:
            raise ValueError(f"Не удалось обновить ответ клиенту: {exc}") from exc
        response_source = (filename, file_ext, file_buffer)
    row = ParsedOrderRow(
        row_index=int(item.row_index or 0),
        oem=str(item.oem or ""),
        brand=str(item.brand or ""),
        name=item.name,
        requested_qty=int(item.requested_qty or 0),
        requested_price=(
            float(item.requested_price) if item.requested_price is not None else None
        ),
    )
    if row.requested_qty <= 0:
        raise ValueError("В позиции нет положительного количества")
    routing = (order.external_payload or {}).get("pricelist_routing") or {}
    expected, offers, aliases, _ = await _prepare_customer_order_context(
        session,
        config,
        [row],
        snapshot_id=_optional_int(routing.get("pricelist_id")),
        require_published_pricelist=True,
    )
    key = _normalize_key(row.oem, row.brand, aliases)
    offer = offers.get(key)
    plan = _plan_customer_order_allocations(
        config, row, offer, expected.get(key),
        await _load_reserved_supplier_stock(session, offers, exclude_order_id=order.id),
    )
    if plan.reject_reason == "PRICE_TOO_HIGH":
        raise ValueError("Текущая цена выше допустимой; проверьте её вручную")
    if not plan.allocations:
        raise ValueError("Подходящего предложения с доступным остатком сейчас нет")
    if any(
        not allocation.offer.is_own_price
        and float(allocation.offer.supplier_price or 0) <= 0
        for allocation in plan.allocations
    ):
        raise ValueError("В текущем предложении нет закупочной цены")
    await assert_customer_credit_available(session, customer_id=int(order.customer_id))
    checked_at = now_moscow().isoformat()
    original_payload = dict(item.source_payload or {})
    for index, allocation in enumerate(plan.allocations):
        candidate = allocation.offer
        current_item = item if index == 0 else CustomerOrderItem(
            order_id=order.id,
            row_index=row.row_index,
            oem=row.oem,
            brand=row.brand,
            name=row.name,
            requested_price=row.requested_price,
        )
        if index:
            session.add(current_item)
        current_item.requested_qty = allocation.quantity
        current_item.ship_qty = allocation.quantity
        current_item.reject_qty = 0
        current_item.status = (
            CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK
            if candidate.is_own_price else CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER
        )
        current_item.supplier_id = (
            None if candidate.is_own_price else int(candidate.provider_id)
        )
        current_item.provider_config_id = (
            None if candidate.is_own_price
            else _optional_int(candidate.provider_config_id)
        )
        current_item.autopart_id = candidate.autopart_id
        current_item.match_type = candidate.match_type
        current_item.actual_oem = candidate.actual_oem
        current_item.actual_brand = candidate.actual_brand
        current_item.actual_name = candidate.actual_name
        current_item.matched_price = candidate.supplier_price
        current_item.price_diff_pct = allocation.price_diff_pct
        current_item.source_resolution_status = "current_offer_recheck"
        current_item.source_payload = {
            **original_payload,
            "current_offer_recheck": {
                "checked_at": checked_at,
                "checked_by_user_id": checked_by_user_id,
                "previous_reject_reason_code": previous_reject_reason_code,
                "previous_reject_reason_text": previous_reject_reason_text,
                "provider_id": int(candidate.provider_id),
                "provider_config_id": _optional_int(candidate.provider_config_id),
                "quantity": allocation.quantity,
                "supplier_price": candidate.supplier_price,
                "offer_price": candidate.price,
            },
        }
        _clear_reject_reason(current_item)
        await session.flush()
        if candidate.is_own_price:
            stock_order = StockOrder(
                customer_id=order.customer_id,
                status=STOCK_ORDER_STATUS.NEW,
                packing_required=True,
            )
            session.add(stock_order)
            await session.flush()
            session.add(StockOrderItem(
                stock_order_id=stock_order.id,
                customer_order_item_id=current_item.id,
                autopart_id=candidate.autopart_id,
                quantity=allocation.quantity,
            ))
        else:
            provider = await session.get(Provider, int(candidate.provider_id))
            if provider is None:
                raise ValueError("Поставщик текущего предложения больше недоступен")
            supplier_order = await _get_or_create_open_supplier_order(
                session,
                provider_id=int(provider.id),
                provider_config_id=_supplier_order_source_config_id(
                    split_orders_by_pricelist=bool(provider.split_orders_by_pricelist),
                    provider_config_id=_optional_int(candidate.provider_config_id),
                ),
            )
            session.add(SupplierOrderItem(
                supplier_order_id=supplier_order.id,
                customer_order_item_id=current_item.id,
                autopart_id=candidate.autopart_id,
                oem_number=current_item.oem,
                brand_name=current_item.brand,
                autopart_name=current_item.name,
                quantity=allocation.quantity,
                price=candidate.supplier_price,
            ))

    if plan.reject_qty:
        remainder = CustomerOrderItem(
            order_id=order.id,
            row_index=row.row_index,
            oem=row.oem,
            brand=row.brand,
            name=row.name,
            requested_qty=plan.reject_qty,
            requested_price=row.requested_price,
            ship_qty=0,
            reject_qty=plan.reject_qty,
            status=CUSTOMER_ORDER_ITEM_STATUS.REJECTED,
            source_resolution_status="current_offer_recheck",
            source_payload={
                **original_payload,
                "current_offer_recheck": {
                    "checked_at": checked_at,
                    "checked_by_user_id": checked_by_user_id,
                    "previous_reject_reason_code": previous_reject_reason_code,
                    "previous_reject_reason_text": previous_reject_reason_text,
                    "remaining_quantity": plan.reject_qty,
                },
            },
        )
        _set_reject_reason(
            remainder,
            "PARTIAL_STOCK",
            f"У разрешённых поставщиков доступно {plan.ship_qty} "
            f"из {row.requested_qty}.",
        )
        session.add(remainder)
    if response_source is not None:
        filename, file_ext, file_buffer = response_source
        await session.flush()
        order_items = (
            await session.scalars(
                select(CustomerOrderItem)
                .where(CustomerOrderItem.order_id == order.id)
                .order_by(CustomerOrderItem.row_index.asc(), CustomerOrderItem.id.asc())
            )
        ).all()
        response_buffer = _build_order_response_buffer(
            file_ext, file_buffer, config, order_items,
        )
        await _write_order_response_file(order, filename, file_ext, response_buffer)
    await session.commit()
    try:
        await try_finalize_customer_order_response(session, order_id=int(order.id))
    except Exception:
        await session.rollback()
        logger.exception(
            "Failed to refresh customer response after offer recheck: item_id=%s",
            item_id,
        )
    return (
        await session.execute(
            select(CustomerOrderItem)
            .options(joinedload(CustomerOrderItem.order))
            .where(CustomerOrderItem.id == item_id)
        )
    ).scalar_one()


async def update_customer_order_item_manual(
    session: AsyncSession,
    item_id: int,
    status: CUSTOMER_ORDER_ITEM_STATUS | None,
    supplier_id: int | None,
) -> CustomerOrderItem:
    stmt = (
        select(CustomerOrderItem)
        .options(joinedload(CustomerOrderItem.order))
        .where(CustomerOrderItem.id == item_id)
    )
    item = (await session.execute(stmt)).scalar_one_or_none()
    if not item:
        raise LookupError("Order item not found")

    target_status = status
    if target_status is None and supplier_id is not None:
        target_status = CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER

    if target_status not in (
        CUSTOMER_ORDER_ITEM_STATUS.REJECTED,
        CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER,
        CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK,
    ):
        raise ValueError("Unsupported status")

    if target_status == CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER:
        if not supplier_id:
            raise ValueError("supplier_id is required")
        provider = await session.get(Provider, supplier_id)
        if not provider:
            raise ValueError("Supplier not found")
        if provider.is_own_price:
            target_status = CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK
            supplier_id = None
    if target_status == CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK:
        supplier_id = None

    if target_status in (
        CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER,
        CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK,
    ):
        await assert_customer_credit_available(
            session,
            customer_id=item.order.customer_id,
        )

    existing_item = None
    existing_order = None
    existing_stmt = (
        select(SupplierOrderItem, SupplierOrder)
        .join(SupplierOrder)
        .where(SupplierOrderItem.customer_order_item_id == item.id)
    )
    existing_row = (await session.execute(existing_stmt)).first()
    if existing_row:
        existing_item, existing_order = existing_row

    existing_stock_item = None
    existing_stock_order = None
    existing_stock_stmt = (
        select(StockOrderItem, StockOrder)
        .join(StockOrder)
        .where(StockOrderItem.customer_order_item_id == item.id)
    )
    existing_stock_row = (await session.execute(existing_stock_stmt)).first()
    if existing_stock_row:
        existing_stock_item, existing_stock_order = existing_stock_row

    def _is_modifiable(order: SupplierOrder) -> bool:
        return order.status in (
            SUPPLIER_ORDER_STATUS.NEW,
            SUPPLIER_ORDER_STATUS.SCHEDULED,
        )

    def _is_stock_modifiable(order: StockOrder) -> bool:
        return order.status == STOCK_ORDER_STATUS.NEW

    if target_status == CUSTOMER_ORDER_ITEM_STATUS.REJECTED:
        if existing_stock_item and existing_stock_order:
            if not _is_stock_modifiable(existing_stock_order):
                raise ValueError("Stock order already closed")
            await session.delete(existing_stock_item)
            await session.flush()
            remaining_stmt = (
                select(StockOrderItem.id)
                .where(StockOrderItem.stock_order_id == existing_stock_order.id)
                .limit(1)
            )
            remaining = (await session.execute(remaining_stmt)).scalar_one_or_none()
            if remaining is None:
                await session.delete(existing_stock_order)
        if existing_item and existing_order:
            if not _is_modifiable(existing_order):
                raise ValueError("Supplier order already sent")
            await session.delete(existing_item)
            await session.flush()
            remaining_stmt = (
                select(SupplierOrderItem.id)
                .where(SupplierOrderItem.supplier_order_id == existing_order.id)
                .limit(1)
            )
            remaining = (await session.execute(remaining_stmt)).scalar_one_or_none()
            if remaining is None:
                await session.delete(existing_order)
        item.status = CUSTOMER_ORDER_ITEM_STATUS.REJECTED
        item.supplier_id = None
        item.provider_config_id = None
        item.ship_qty = 0
        item.reject_qty = item.requested_qty
        _set_reject_reason(
            item,
            "MANUAL_REJECT",
            "Позиция отклонена вручную пользователем.",
        )
        await session.commit()
        await session.refresh(item)
        try:
            await try_finalize_customer_order_response(
                session,
                order_id=int(item.order_id),
            )
        except Exception:
            await session.rollback()
        return item

    if target_status == CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK:
        if existing_item and existing_order:
            if not _is_modifiable(existing_order):
                raise ValueError("Supplier order already sent")
            await session.delete(existing_item)
            await session.flush()
            remaining_stmt = (
                select(SupplierOrderItem.id)
                .where(SupplierOrderItem.supplier_order_id == existing_order.id)
                .limit(1)
            )
            remaining = (await session.execute(remaining_stmt)).scalar_one_or_none()
            if remaining is None:
                await session.delete(existing_order)
            existing_item = None
            existing_order = None

        stock_order = existing_stock_order
        if not stock_order:
            unrelated_item = (
                select(StockOrderItem.id)
                .outerjoin(
                    CustomerOrderItem,
                    CustomerOrderItem.id == StockOrderItem.customer_order_item_id,
                )
                .where(
                    StockOrderItem.stock_order_id == StockOrder.id,
                    or_(
                        CustomerOrderItem.order_id.is_(None),
                        CustomerOrderItem.order_id != item.order_id,
                    ),
                )
                .correlate(StockOrder)
                .exists()
            )
            order_stmt = (
                select(StockOrder)
                .join(StockOrderItem)
                .join(
                    CustomerOrderItem,
                    CustomerOrderItem.id == StockOrderItem.customer_order_item_id,
                )
                .where(
                    StockOrder.customer_id == item.order.customer_id,
                    CustomerOrderItem.order_id == item.order_id,
                    StockOrder.status == STOCK_ORDER_STATUS.NEW,
                    StockOrder.shipment_document_id.is_(None),
                    ~unrelated_item,
                )
                .order_by(StockOrder.created_at.asc())
                .limit(1)
            )
            stock_order = (await session.execute(order_stmt)).scalar_one_or_none()
            if not stock_order:
                stock_order = StockOrder(
                    customer_id=item.order.customer_id,
                    status=STOCK_ORDER_STATUS.NEW,
                    packing_required=True,
                )
                session.add(stock_order)
                await session.flush()

        if (
            existing_stock_item
            and stock_order
            and existing_stock_order
            and stock_order.id == existing_stock_order.id
        ):
            stock_order.packing_required = True
            existing_stock_item.quantity = item.requested_qty
            existing_stock_item.autopart_id = item.autopart_id
        else:
            stock_order.packing_required = True
            session.add(
                StockOrderItem(
                    stock_order_id=stock_order.id,
                    customer_order_item_id=item.id,
                    autopart_id=item.autopart_id,
                    quantity=item.requested_qty,
                )
            )

        item.status = CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK
        item.supplier_id = None
        item.provider_config_id = None
        item.ship_qty = item.requested_qty
        item.reject_qty = 0
        _clear_reject_reason(item)

        await session.commit()
        await session.refresh(item)
        try:
            await try_finalize_customer_order_response(
                session,
                order_id=int(item.order_id),
            )
        except Exception:
            await session.rollback()
        return item

    if existing_stock_item and existing_stock_order:
        if not _is_stock_modifiable(existing_stock_order):
            raise ValueError("Stock order already closed")
        await session.delete(existing_stock_item)
        await session.flush()
        remaining_stmt = (
            select(StockOrderItem.id)
            .where(StockOrderItem.stock_order_id == existing_stock_order.id)
            .limit(1)
        )
        remaining = (await session.execute(remaining_stmt)).scalar_one_or_none()
        if remaining is None:
            await session.delete(existing_stock_order)

    # Resolve supplier price: always use the supplier's own price list price,
    # never fall back to the customer's requested_price (that is the customer-
    # facing sale price, not what we pay the supplier).
    # Priority:
    #   1. Current supplier's price list (PriceListAutoPartAssociation)
    #   2. matched_price already on the item
    #      (may be from a previous pricelist run)
    #   3. None (leave blank rather than use customer price)
    supplier_price: Optional[float] = None
    matched_provider_config_id: Optional[int] = None
    if item.autopart_id and supplier_id:
        price_stmt = (
            select(
                PriceListAutoPartAssociation.price,
                PriceList.provider_config_id,
            )
            .join(PriceList)
            .where(
                PriceList.provider_id == supplier_id,
                PriceListAutoPartAssociation.autopart_id == item.autopart_id,
            )
            .order_by(
                PriceList.date.desc().nullslast(),
                PriceList.id.desc(),
            )
            .limit(1)
        )
        price_row = (await session.execute(price_stmt)).first()
        if price_row is not None:
            supplier_price = price_row.price
            matched_provider_config_id = _optional_int(price_row.provider_config_id)
    if not supplier_price and item.matched_price:
        supplier_price = float(item.matched_price)

    order_provider_config_id = _supplier_order_source_config_id(
        split_orders_by_pricelist=bool(getattr(provider, "split_orders_by_pricelist", False)),
        provider_config_id=matched_provider_config_id,
    )

    if existing_item and existing_order:
        if not _is_modifiable(existing_order):
            raise ValueError("Supplier order already sent")
        if (
            existing_order.provider_id != supplier_id
            or existing_order.provider_config_id != order_provider_config_id
        ):
            await session.delete(existing_item)
            await session.flush()
            remaining_stmt = (
                select(SupplierOrderItem.id)
                .where(SupplierOrderItem.supplier_order_id == existing_order.id)
                .limit(1)
            )
            remaining = (await session.execute(remaining_stmt)).scalar_one_or_none()
            if remaining is None:
                await session.delete(existing_order)
            existing_item = None
            existing_order = None

    supplier_order = existing_order
    if not supplier_order:
        supplier_order = await _get_or_create_open_supplier_order(
            session,
            provider_id=int(supplier_id),
            provider_config_id=order_provider_config_id,
        )

    if existing_item and supplier_order and supplier_order.id == existing_order.id:
        existing_item.quantity = item.requested_qty
        existing_item.price = supplier_price
        existing_item.autopart_id = item.autopart_id
    else:
        session.add(
            SupplierOrderItem(
                supplier_order_id=supplier_order.id,
                customer_order_item_id=item.id,
                autopart_id=item.autopart_id,
                oem_number=item.oem,
                brand_name=item.brand,
                autopart_name=item.name,
                quantity=item.requested_qty,
                price=supplier_price,
            )
        )

    item.status = CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER
    item.supplier_id = supplier_id
    item.provider_config_id = matched_provider_config_id
    item.ship_qty = item.requested_qty
    item.reject_qty = 0
    _clear_reject_reason(item)

    await session.commit()
    await session.refresh(item)
    try:
        await try_finalize_customer_order_response(
            session,
            order_id=int(item.order_id),
        )
    except Exception:
        await session.rollback()
    return item


def cleanup_order_reports(days: int = ORDERS_RETENTION_DAYS) -> int:
    if days <= 0:
        return 0
    cutoff = now_moscow().timestamp() - days * 86400
    if not os.path.isdir(ORDERS_REPORT_DIR):
        return 0
    removed = 0
    for root, _, files in os.walk(ORDERS_REPORT_DIR):
        for name in files:
            path = os.path.join(root, name)
            try:
                if os.path.getmtime(path) < cutoff:
                    os.remove(path)
                    removed += 1
            except Exception as exc:
                logger.error("Failed to remove report %s: %s", path, exc)
    return removed


def cleanup_order_error_files(days: int) -> int:
    if days <= 0:
        return 0
    cutoff = now_moscow().timestamp() - days * 86400
    if not os.path.isdir(ORDERS_ERROR_DIR):
        return 0
    removed = 0
    for root, _, files in os.walk(ORDERS_ERROR_DIR):
        for name in files:
            path = os.path.join(root, name)
            try:
                if os.path.getmtime(path) < cutoff:
                    os.remove(path)
                    removed += 1
            except Exception as exc:
                logger.error(
                    "Failed to remove order error file %s: %s",
                    path,
                    exc,
                )
    return removed

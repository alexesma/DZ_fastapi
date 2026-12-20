import asyncio
import copy
import csv
import hashlib
import itertools
import logging
import os
import re
import uuid
from collections import Counter
from datetime import date, datetime, timedelta
from decimal import ROUND_CEILING, ROUND_HALF_UP, Decimal, InvalidOperation
from functools import partial
from io import BytesIO
from pathlib import Path
from time import monotonic
from typing import Any, Awaitable, Callable, Dict, Iterable, List, Optional

import numpy as np
import pandas as pd
from fastapi import HTTPException
from libarchive import memory_reader
from openpyxl import Workbook
from openpyxl.cell import WriteOnlyCell
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter
from sqlalchemy import func, insert, or_, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased, selectinload

from dz_fastapi.analytics.price_history import analyze_new_pricelist
from dz_fastapi.core.constants import (
    BRILLIANCE_OEM,
    CUMMINS_OEM,
    FAW_OEM,
    GEELY_NOT_OEM,
    INDICATOR_BYD,
    INDICATOR_BYD_FIRST_FIVE,
    INDICATOR_BYD_FIRST_THREE,
    INDICATOR_CHANGAN_END_THREE,
    INDICATOR_CHANGAN_FIRST_FOUR,
    INDICATOR_CHANGAN_FIRST_SEVEN,
    INDICATOR_CHANGAN_FIRST_THREE,
    INDICATOR_CHANGAN_FIRST_TWO,
    INDICATOR_CHERY_10_11_POSITION,
    INDICATOR_CHERY_FIRST_THREE,
    INDICATOR_CHERY_FIRST_THREE_LEN_10,
    INDICATOR_CHERY_FULL,
    INDICATOR_CHERY_GW_FIRST_THREE,
    INDICATOR_CHERY_GW_FIRST_TWO,
    INDICATOR_CHERY_GW_FULL,
    INDICATOR_DONGFENG_FULL,
    INDICATOR_END_IS_NOT_LIFAN,
    INDICATOR_FAW_OTHER_PATTERNS,
    INDICATOR_FAW_PREFIXES,
    INDICATOR_FOTON,
    INDICATOR_GEELY_FIRST_THREE,
    INDICATOR_GEELY_FIRST_TWO,
    INDICATOR_HAIMA_FULL,
    INDICATOR_HAVAL,
    INDICATOR_JAC,
    INDICATOR_LIFAN_END_FIVE,
    INDICATOR_LIFAN_END_FOUR,
    INDICATOR_LIFAN_END_THREE,
    INDICATOR_LIFAN_END_TWO,
    INDICATOR_LIFAN_FIRST_THREE,
    INDICATOR_LIFAN_FIRST_THREE_2,
    INDICATOR_LIFAN_LEN_NINE,
    INDICATOR_LIFAN_LEN_SEVEN,
    INDICATOR_LIFAN_LEN_TEN,
    INDICATOR_LIFAN_WHISOUT,
    INDICATOR_LIFAN_WHISOUT_FIRST,
    MAX_PRICE_LISTS,
    ORIGINAL_BRANDS,
)
from dz_fastapi.core.time import now_moscow
from dz_fastapi.crud.email_account import crud_email_account
from dz_fastapi.crud.partner import (
    crud_customer_pricelist,
    crud_customer_pricelist_config,
    crud_customer_pricelist_source,
    crud_pricelist,
    crud_provider,
)
from dz_fastapi.crud.price_control import crud_customer_pricelist_override
from dz_fastapi.models.autopart import AutoPart, preprocess_oem_number
from dz_fastapi.models.brand import Brand, brand_synonyms
from dz_fastapi.models.cross import AutoPartCross
from dz_fastapi.models.nomenclature import (
    ApplicabilityNode,
    autopart_applicability_association,
    autopart_honest_sign_association,
)
from dz_fastapi.models.notification import AppNotificationLevel
from dz_fastapi.models.partner import (
    Customer,
    CustomerPriceList,
    CustomerPriceListConfig,
    CustomerPriceListExportRow,
    CustomerPriceListPublicationRule,
    CustomerPriceListPublicationRuleTarget,
    CustomerPriceListPublishedAlias,
    PriceListAutoPartAssociation,
    Provider,
    ProviderPriceListConfig,
    ProviderPricelistReview,
)
from dz_fastapi.schemas.autopart import AutoPartResponse
from dz_fastapi.schemas.partner import (
    AutoPartInPricelist,
    CustomerPriceListCreate,
    CustomerPriceListResponse,
    PriceListCreate,
)
from dz_fastapi.services.email import (
    EMAIL_NAME,
    EMAIL_TRANSPORT,
    SMTP_PORT,
    SMTP_SERVER,
    build_email_delivery_kwargs,
    describe_email_delivery,
    get_outbound_email_transport,
    send_email_with_attachment,
    send_via_resend_fallback,
)
from dz_fastapi.services.email_outbox import (
    cancel_superseded_customer_pricelist_outbox,
    customer_pricelist_has_successful_delivery,
    enqueue_email,
    record_customer_pricelist_delivery_channel,
)
from dz_fastapi.services.lykmc import rename_lykmc_rows
from dz_fastapi.services.notifications import create_admin_notifications
from dz_fastapi.services.pricelist_guard import guard_automatic_provider_pricelist
from dz_fastapi.services.regulatory import (
    _certificate_values_from_supplier_row,
    import_supplier_regulatory,
)
from dz_fastapi.services.utils import (
    CERTIFICATION_NOT_REQUIRED_TEXT,
    brand_filters,
    normalize_markup,
    normalize_mixed_cyrillic,
    position_exclude,
    position_filters,
    prepare_excel_data_from_records,
)
from dz_fastapi.services.watchlist import handle_provider_pricelist_watch

logger = logging.getLogger("dz_fastapi")


def describe_stale_customer_pricelist_sources(
    stale_sources: list[dict[str, Any]],
) -> str:
    return "; ".join(
        (
            f"{row['source_name']}: "
            + (
                (
                    f"новый файл {row['pending_review_filename']} "
                    "ожидает проверки"
                )
                if row.get("pending_review_id")
                else (
                    f"прайс от {row['pricelist_date']} "
                    f"({row['age_business_days']} раб. дн.)"
                    if row.get("pricelist_date")
                    else "прайс ещё не загружался"
                )
            )
        )
        for row in stale_sources
    )


def describe_empty_customer_pricelist_sources(
    source_freshness: list[dict[str, Any]],
    *,
    enabled_sources_count: int,
) -> str:
    """Explain why configured sources produced no rows for an export."""
    if enabled_sources_count == 0:
        return "Файл прайса не сформирован: все подключённые источники отключены."

    excluded_stale = [
        row for row in source_freshness if row.get("excluded_from_delivery")
    ]
    filtered_empty = [
        row
        for row in source_freshness
        if row.get("pricelist_id") is not None
        and row.get("rows_after_source_filters") == 0
        and not row.get("excluded_from_delivery")
    ]
    unavailable = [
        row
        for row in source_freshness
        if row.get("pricelist_id") is None
        and row not in excluded_stale
    ]

    reasons: list[str] = []
    if excluded_stale:
        reasons.append(
            "исключены неактуальные источники — "
            + describe_stale_customer_pricelist_sources(excluded_stale)
        )
    if filtered_empty:
        reasons.append(
            "фильтры исключили все позиции в источниках — "
            + ", ".join(str(row["source_name"]) for row in filtered_empty)
        )
    if unavailable:
        reasons.append(
            "прайс ещё не загружен для источников — "
            + ", ".join(str(row["source_name"]) for row in unavailable)
        )

    if not reasons:
        reasons.append("подключённые источники не содержат доступных позиций")
    return "Файл прайса не сформирован: " + "; ".join(reasons) + "."


class StaleCustomerPricelistSourcesError(HTTPException):
    """Compatibility error for callers that still explicitly block stale sources."""

    def __init__(self, stale_sources: list[dict[str, Any]]):
        self.stale_sources = stale_sources
        details = describe_stale_customer_pricelist_sources(stale_sources)
        self.message = "Рассылка отложена: источники прайса не готовы. " + details
        super().__init__(status_code=409, detail=self.message)

    def __str__(self) -> str:
        return self.message


def source_pricelist_business_age(pricelist_date: date, today: date) -> int:
    """Count weekdays after the source date through today."""
    if pricelist_date >= today:
        return 0
    current = pricelist_date
    age = 0
    while current < today:
        current = date.fromordinal(current.toordinal() + 1)
        if current.weekday() < 5:
            age += 1
    return age


def _uses_catalog_filter_rules(config: CustomerPriceListConfig) -> bool:
    groups = [
        config.default_filters,
        config.own_filters,
        config.other_filters,
        *(config.supplier_filters or {}).values(),
    ]
    return any(
        isinstance(rule, dict)
        and str(rule.get("field") or "").strip().lower()
        in {"applicability", "honest_sign"}
        for group in groups
        if isinstance(group, dict)
        for rule in (group.get("rules") or [])
    )


async def _attach_catalog_filter_dimensions(
    df: pd.DataFrame,
    session: AsyncSession,
    cache: dict[str, Any],
) -> pd.DataFrame:
    """Adds catalog membership ids used by configurable pricelist rules."""
    if df.empty or "autopart_id" not in df.columns:
        return df
    ids = {
        int(value)
        for value in pd.to_numeric(df["autopart_id"], errors="coerce").dropna()
    }
    loaded: set[int] = cache.setdefault("loaded", set())
    missing = sorted(ids - loaded)
    honest: dict[int, set[int]] = cache.setdefault("honest", {})
    applicability: dict[int, set[int]] = cache.setdefault("applicability", {})
    if missing:
        parent_by_id = cache.get("applicability_parents")
        if parent_by_id is None:
            parent_by_id = dict(
                (
                    await session.execute(
                        select(ApplicabilityNode.id, ApplicabilityNode.parent_id)
                    )
                ).all()
            )
            cache["applicability_parents"] = parent_by_id
        for chunk_start in range(0, len(missing), 5000):
            chunk = missing[chunk_start:chunk_start + 5000]
            honest_rows = (
                await session.execute(
                    select(
                        autopart_honest_sign_association.c.autopart_id,
                        autopart_honest_sign_association.c.honest_sign_category_id,
                    ).where(
                        autopart_honest_sign_association.c.autopart_id.in_(chunk)
                    )
                )
            ).all()
            for autopart_id, category_id in honest_rows:
                honest.setdefault(int(autopart_id), set()).add(int(category_id))

            applicability_rows = (
                await session.execute(
                    select(
                        autopart_applicability_association.c.autopart_id,
                        autopart_applicability_association.c.applicability_node_id,
                    ).where(
                        autopart_applicability_association.c.autopart_id.in_(chunk)
                    )
                )
            ).all()
            for autopart_id, node_id in applicability_rows:
                memberships = applicability.setdefault(int(autopart_id), set())
                current = int(node_id)
                visited: set[int] = set()
                while current and current not in visited:
                    visited.add(current)
                    memberships.add(current)
                    current = int(parent_by_id.get(current) or 0)
        loaded.update(missing)

    result = df.copy()
    result["__honest_sign_category_ids"] = result["autopart_id"].map(
        lambda value: tuple(honest.get(int(value), ())) if pd.notna(value) else ()
    )
    result["__applicability_node_ids"] = result["autopart_id"].map(
        lambda value: tuple(applicability.get(int(value), ())) if pd.notna(value) else ()
    )
    return result

DEFAULT_CUSTOMER_PRICELIST_FILE_NAME = "zzap_kross"
DEFAULT_CUSTOMER_PRICELIST_OUTBOX_EMAIL = (
    os.getenv(
        "CUSTOMER_PRICELIST_OUTBOX_EMAIL",
        "price@dragonzap.online",
    )
    .strip()
    .lower()
)
CUSTOMER_PRICELIST_ARTIFACT_ROOT = Path(
    os.getenv("CUSTOMER_PRICELIST_ARTIFACT_ROOT", "uploads/customer_pricelists")
)

CUSTOMER_PRICELIST_PIPELINE_DEFAULT = [
    "source_filters",
    "price_control_before",
    "dragonzap_crosses",
    "dragonzap_transform",
    "product_labels",
    "price_control_after",
    "publication_rules",
    "final_filters",
    "deduplication",
    "quality_control",
]


def _customer_pricelist_setting(
    config: CustomerPriceListConfig,
    key: str,
    default: Any,
) -> Any:
    settings = getattr(config, "additional_filters", None) or {}
    return settings.get(key, default) if isinstance(settings, dict) else default


def customer_pricelist_pipeline(config: CustomerPriceListConfig) -> list[str]:
    raw = _customer_pricelist_setting(
        config,
        "PIPELINE_ORDER",
        CUSTOMER_PRICELIST_PIPELINE_DEFAULT,
    )
    requested = [str(value) for value in raw] if isinstance(raw, list) else []
    result = [value for value in requested if value in CUSTOMER_PRICELIST_PIPELINE_DEFAULT]
    for value in CUSTOMER_PRICELIST_PIPELINE_DEFAULT:
        if value not in result:
            result.append(value)
    dependencies = {
        "price_control_before": {"source_filters"},
        "dragonzap_crosses": {"source_filters", "price_control_before"},
        "dragonzap_transform": {"dragonzap_crosses"},
        "product_labels": {"dragonzap_transform"},
        "price_control_after": {"dragonzap_transform"},
        "publication_rules": {
            "price_control_before",
            "dragonzap_crosses",
            "dragonzap_transform",
            "product_labels",
            "price_control_after",
        },
        "deduplication": {
            "price_control_before",
            "dragonzap_crosses",
            "dragonzap_transform",
            "product_labels",
            "price_control_after",
            "publication_rules",
            "final_filters",
        },
        "final_filters": {
            "price_control_before",
            "dragonzap_crosses",
            "dragonzap_transform",
            "product_labels",
            "price_control_after",
            "publication_rules",
        },
        "quality_control": set(CUSTOMER_PRICELIST_PIPELINE_DEFAULT) - {"quality_control"},
    }
    ordered: list[str] = []
    pending = list(result)
    while pending:
        available = [
            value
            for value in pending
            if dependencies.get(value, set()).issubset(set(ordered))
        ]
        value = available[0] if available else pending[0]
        ordered.append(value)
        pending.remove(value)
    return ordered


def _customer_pricelist_v2_enabled(config: CustomerPriceListConfig) -> bool:
    return bool(_customer_pricelist_setting(config, "PIPELINE_V2_ENABLED", False))


def customer_pricelist_sends_email(config: CustomerPriceListConfig) -> bool:
    """Рассылка прайса клиенту по расписанию включена явно.

    По умолчанию регламент только собирает прайс и делает его действующим
    (по нему считаются заказы клиента), но клиенту ничего не отправляет:
    пока прайсы уходят из старой программы, отправка из этой системы дала бы
    клиенту двойную рассылку. Письмо клиенту уходит либо при включённой
    настройке ``SEND_PRICELIST_BY_EMAIL``, либо по явной команде «Отправить».
    """
    return bool(_customer_pricelist_setting(config, "SEND_PRICELIST_BY_EMAIL", False))


def customer_pricelist_requires_draft(
    config: CustomerPriceListConfig,
) -> bool:
    if getattr(config, "emex_price_list_code", None) and not config.emex_auto_publish:
        return True
    return bool(_customer_pricelist_setting(config, "REQUIRE_DRAFT_APPROVAL", False))


def _dataframe_summary(df: pd.DataFrame, label: str) -> str:
    if df is None:
        return f"{label}: <none>"
    columns = [str(col) for col in list(df.columns[:10])]
    extra_columns = max(len(df.columns) - len(columns), 0)
    return (
        f"{label}: rows={len(df)} cols={len(df.columns)} "
        f"columns={columns}"
        f"{' ...' if extra_columns else ''}"
    )


def _is_pricelist_out_account_eligible(account) -> bool:
    purposes = [str(p).lower() for p in (account.purposes or [])]
    return account.is_active and (
        "prices_out" in purposes or "orders_out" in purposes or "orders_in" in purposes
    )


async def _get_preferred_pricelist_out_account(
    session: AsyncSession,
):
    if not DEFAULT_CUSTOMER_PRICELIST_OUTBOX_EMAIL:
        return None
    account = await crud_email_account.get_by_email(
        session,
        DEFAULT_CUSTOMER_PRICELIST_OUTBOX_EMAIL,
    )
    if not account:
        return None
    if not _is_pricelist_out_account_eligible(account):
        logger.warning(
            "Preferred customer pricelist outbox is inactive "
            "or missing required purpose: email=%s",
            DEFAULT_CUSTOMER_PRICELIST_OUTBOX_EMAIL,
        )
        return None
    return account


def _configured_pricelist_out_account_ids(
    config: CustomerPriceListConfig,
) -> list[int]:
    raw_ids = getattr(config, "outgoing_email_account_ids", None) or []
    if not raw_ids and getattr(config, "outgoing_email_account_id", None):
        raw_ids = [config.outgoing_email_account_id]
    result: list[int] = []
    seen: set[int] = set()
    for raw_id in raw_ids:
        try:
            account_id = int(raw_id)
        except (TypeError, ValueError):
            continue
        if account_id > 0 and account_id not in seen:
            seen.add(account_id)
            result.append(account_id)
    return result


async def _get_pricelist_out_accounts(
    session: AsyncSession,
    config: CustomerPriceListConfig,
) -> list[Any]:
    configured_ids = _configured_pricelist_out_account_ids(config)
    selected_accounts: list[Any] = []
    seen_emails: set[str] = set()
    for account_id in configured_ids:
        selected = await crud_email_account.get(session, account_id)
        if not selected:
            logger.warning("Configured outgoing mailbox not found: id=%s", account_id)
            continue
        if not _is_pricelist_out_account_eligible(selected):
            logger.warning(
                "Configured outgoing mailbox is inactive or missing "
                "prices_out/orders_out/orders_in purpose: id=%s",
                account_id,
            )
            continue
        email_key = str(selected.email or "").strip().casefold()
        if email_key and email_key in seen_emails:
            continue
        if email_key:
            seen_emails.add(email_key)
        selected_accounts.append(selected)
        logger.info(
            "Using config outgoing email account for pricelist send: "
            "config=%s account_id=%s email=%s",
            config.id,
            selected.id,
            selected.email,
        )

    if selected_accounts:
        return selected_accounts

    account = await _get_preferred_pricelist_out_account(session)
    if account:
        logger.info(
            "Using preferred outgoing email account for pricelist send: "
            "config=%s account_id=%s email=%s",
            config.id,
            account.id,
            account.email,
        )
        return [account]

    for purpose in ("prices_out", "orders_out", "orders_in"):
        accounts = await crud_email_account.get_active_by_purpose(
            session=session,
            purpose=purpose,
        )
        if accounts:
            return [accounts[0]]
    return []


def _resolve_customer_pricelist_export_format(
    config: CustomerPriceListConfig,
) -> str:
    export_format = str(getattr(config, "export_file_format", None) or "xlsx").strip().lower()
    if export_format not in {"xlsx", "csv"}:
        return "xlsx"
    return export_format


def _build_customer_pricelist_attachment_filename(
    config: CustomerPriceListConfig,
) -> str:
    base_name = str(
        getattr(config, "export_file_name", None) or DEFAULT_CUSTOMER_PRICELIST_FILE_NAME
    ).strip()
    if not base_name:
        base_name = DEFAULT_CUSTOMER_PRICELIST_FILE_NAME
    base_name = re.sub(r'[\\/:*?"<>|]+', "_", base_name).strip(" .")
    if not base_name:
        base_name = DEFAULT_CUSTOMER_PRICELIST_FILE_NAME

    export_format = _resolve_customer_pricelist_export_format(config)
    extension = (
        str(getattr(config, "export_file_extension", None) or export_format)
        .strip()
        .lstrip(".")
        .lower()
    )
    extension = re.sub(r"[^a-z0-9_]+", "", extension) or export_format
    return f"{base_name}.{extension}"


CUSTOMER_PRICELIST_COLUMN_WIDTHS = {
    "Производитель": 20,
    "Наименование": 56,
    "Артикул": 32,
    "Количество": 12,
    "Кратность": 12,
    "Цена": 14,
    "ТН ВЭД": 16,
    "ОКПД 2": 18,
    "Честный знак": 24,
    "Номер сертификата ЕАС": 34,
    "Ссылка ФГИС": 50,
}
CUSTOMER_PRICELIST_WRAPPED_COLUMNS = frozenset(
    {
        "Наименование",
        "Артикул",
        "Честный знак",
        "Номер сертификата ЕАС",
        "Ссылка ФГИС",
    }
)

CUSTOMER_PRICE_CALCULATION_PRECISION = Decimal("0.000001")


def round_customer_price_up(value: object) -> int:
    """Round a calculated customer price up to a whole ruble."""
    try:
        # Remove binary float noise without hiding meaningful fractions.
        price = Decimal(str(value)).quantize(
            CUSTOMER_PRICE_CALCULATION_PRECISION,
            rounding=ROUND_HALF_UP,
        )
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError(f"Некорректная цена клиентского прайса: {value}") from exc
    if not price.is_finite() or price <= 0:
        raise ValueError(f"Цена клиентского прайса должна быть положительной: {value}")
    return int(price.to_integral_value(rounding=ROUND_CEILING))


def _round_customer_record_prices_up(
    records: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    rounded_records: list[dict[str, Any]] = []
    for record in records:
        rounded = dict(record)
        rounded["price"] = round_customer_price_up(record.get("price"))
        rounded_records.append(rounded)
    return rounded_records


def _round_customer_excel_prices_up(df_excel: pd.DataFrame) -> pd.DataFrame:
    if df_excel.empty or "Цена" not in df_excel.columns:
        return df_excel
    rounded = df_excel.copy()
    rounded["Цена"] = rounded["Цена"].map(round_customer_price_up)
    return rounded


def _build_customer_pricelist_attachment_bytes(
    df_excel: pd.DataFrame,
    config: CustomerPriceListConfig,
) -> bytes:
    """CPU-тяжёлая генерация вложения — вызывать через asyncio.to_thread.

    Используем write-only режим openpyxl и общие объекты стилей:
    классический режим с созданием Font на каждую ячейку на прайсе
    в 100к строк работал минуты и держал весь файл в памяти.
    """
    export_format = _resolve_customer_pricelist_export_format(config)
    if export_format == "csv":
        return df_excel.to_csv(index=False).encode("utf-8-sig")

    output = BytesIO()
    wb = Workbook(write_only=True)
    ws = wb.create_sheet()
    ws.title = "Прайс"

    # Write-only worksheet serializes its column settings with the first row,
    # so dimensions must be configured before any append call.
    for column_index, column_title in enumerate(df_excel.columns, start=1):
        ws.column_dimensions[get_column_letter(column_index)].width = (
            CUSTOMER_PRICELIST_COLUMN_WIDTHS.get(str(column_title), 18)
        )
    ws.row_dimensions[2].height = 26
    ws.freeze_panes = "A3"

    note_font = Font(name="Arial", size=7)
    header_font = Font(name="Arial", size=10, bold=True)
    header_fill = PatternFill(start_color="D9EAD3", end_color="D9EAD3", fill_type="solid")
    center_alignment = Alignment(horizontal="center", vertical="center")
    wrapped_alignment = Alignment(vertical="top", wrap_text=True)
    data_alignment = Alignment(vertical="top")
    data_font = Font(name="Arial", size=10)

    current_time = now_moscow().strftime("%Y-%m-%d %H:%M:%S")
    note_cell = WriteOnlyCell(ws, value=f"Сформирован {current_time}")
    note_cell.font = note_font
    note_cell.alignment = center_alignment
    ws.append([None, None, None, None, note_cell])

    logger.debug("Write headers on the second row")
    header_cells = []
    for column_title in df_excel.columns:
        cell = WriteOnlyCell(ws, value=column_title)
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = center_alignment
        header_cells.append(cell)
    ws.append(header_cells)

    # Regex that matches characters illegal in Excel worksheets
    # (control characters except tab \x09, newline \x0A, carriage return \x0D)
    _illegal_chars_re = re.compile(r"[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]")

    def _sanitize_cell(value: Any) -> Any:
        if isinstance(value, str):
            return _illegal_chars_re.sub("", value)
        return value

    logger.debug("Write data rows starting from the third row")
    for row_data in df_excel.itertuples(index=False):
        row_cells = []
        for column_title, cell_value in zip(df_excel.columns, row_data):
            cell = WriteOnlyCell(ws, value=_sanitize_cell(cell_value))
            cell.font = data_font
            cell.alignment = (
                wrapped_alignment
                if str(column_title) in CUSTOMER_PRICELIST_WRAPPED_COLUMNS
                else data_alignment
            )
            row_cells.append(cell)
        ws.append(row_cells)

    wb.save(output)
    attachment_bytes = output.getvalue()
    logger.debug(
        "Workbook saved successfully. Size: %s bytes",
        len(attachment_bytes),
    )
    return attachment_bytes


def deduplicate_autoparts_data(autoparts_data: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    unique_map = {}
    for row in autoparts_data:
        key = (
            row.get("brand", "").strip().lower(),
            row["oem_number"].strip().lower(),
        )
        if key not in unique_map:
            unique_map[key] = copy.deepcopy(row)
        else:
            if unique_map[key]["price"] < row["price"]:
                continue
            unique_map[key]["quantity"] = row["quantity"]
            unique_map[key]["price"] = row["price"]
            if "multiplicity" in row:
                unique_map[key]["multiplicity"] = row.get("multiplicity")
    return list(unique_map.values())


def extract_first_file_from_archive(file_content: bytes) -> (str, bytes):
    extracted_content = None
    extracted_extension = None
    try:
        with memory_reader(file_content) as entries:
            for entry in entries:
                if entry.isfile:
                    extracted_content = b"".join(list(entry.get_blocks()))
                    extracted_extension = entry.pathname.split(".")[-1].lower()
                    break
    except Exception as e:
        raise Exception(f"Error reading archive: {e}")
    if extracted_content is None:
        raise Exception("Archive is empty")
    return extracted_extension, extracted_content


def _sanitize_positive_price_quantity(df: pd.DataFrame, context: str = "") -> pd.DataFrame:
    if df.empty:
        return df
    df = df.copy()
    original_len = len(df)
    df["price"] = pd.to_numeric(df["price"], errors="coerce")
    df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce")
    df = df[df["price"].notna() & df["quantity"].notna()]
    df = df[(df["price"] > 0) & (df["quantity"] > 0)]
    dropped = original_len - len(df)
    if dropped > 0:
        logger.debug(
            "Dropped %s rows with non-positive price/quantity%s",
            dropped,
            f" ({context})" if context else "",
        )
    return df


async def _load_brand_filter_aliases(
    session: AsyncSession,
) -> dict[int, frozenset[int]]:
    """Return every brand id mapped to its complete synonym component.

    Brand selectors intentionally expose one canonical brand per synonym family.
    Older catalogue rows can still reference another id from that family, so an
    id-only filter must expand the selected canonical id before comparing rows.
    """

    rows = (
        await session.execute(
            select(brand_synonyms.c.brand_id, brand_synonyms.c.synonym_id)
        )
    ).all()
    adjacency: dict[int, set[int]] = {}
    for brand_id, synonym_id in rows:
        left = int(brand_id)
        right = int(synonym_id)
        adjacency.setdefault(left, set()).add(right)
        adjacency.setdefault(right, set()).add(left)

    aliases: dict[int, frozenset[int]] = {}
    visited: set[int] = set()
    for brand_id in adjacency:
        if brand_id in visited:
            continue
        component: set[int] = set()
        pending = [brand_id]
        while pending:
            current = pending.pop()
            if current in component:
                continue
            component.add(current)
            pending.extend(adjacency.get(current, ()))
        visited.update(component)
        frozen_component = frozenset(component)
        for component_id in component:
            aliases[component_id] = frozen_component
    return aliases


def _expand_brand_filter_ids(
    values: list[int],
    brand_filter_aliases: dict[int, frozenset[int]] | None,
) -> list[int]:
    expanded: set[int] = set()
    for value in values:
        brand_id = int(value)
        expanded.update((brand_filter_aliases or {}).get(brand_id, (brand_id,)))
    return sorted(expanded)


def _apply_source_filters(
    df: pd.DataFrame,
    source,
    *,
    ignore_price_quantity_filters: bool = False,
    dragonzap_mode: str = "normal",
    brand_filter_aliases: dict[int, frozenset[int]] | None = None,
) -> pd.DataFrame:
    df = _sanitize_positive_price_quantity(df, context="source_filters")
    dragonzap_mode = str(dragonzap_mode or "normal").strip().lower()
    if dragonzap_mode not in {"normal", "exclude", "transform_only", "auto"}:
        dragonzap_mode = "normal"
    if "__transform_only" not in df.columns:
        df["__transform_only"] = False

    def _to_int_list(values):
        cleaned = []
        for value in values or []:
            try:
                cleaned.append(int(value))
            except (TypeError, ValueError):
                continue
        return cleaned

    dragonzap_rows = df[df["brand"].map(_is_dragonzap_brand)].copy()
    if source.brand_filters:
        normalized = dict(source.brand_filters)
        if "brands" in normalized:
            normalized["brands"] = _expand_brand_filter_ids(
                _to_int_list(normalized.get("brands")),
                brand_filter_aliases,
            )
        # An unfinished include rule must not silently remove the whole source.
        # Empty selections have the same meaning at source and config level:
        # no filter.
        if normalized.get("brands"):
            df = brand_filters(brand_filters=normalized, df=df)
    if dragonzap_mode == "exclude":
        df = df[~df["brand"].map(_is_dragonzap_brand)].copy()
    elif dragonzap_mode == "transform_only":
        df = df[~df["brand"].map(_is_dragonzap_brand)].copy()
        if not dragonzap_rows.empty:
            dragonzap_rows["__transform_only"] = True
            df = pd.concat([df, dragonzap_rows], ignore_index=True)
    elif dragonzap_mode == "auto" and not dragonzap_rows.empty:
        remaining_ids = set(pd.to_numeric(df.get("autopart_id"), errors="coerce").dropna())
        removed = dragonzap_rows[
            ~pd.to_numeric(dragonzap_rows.get("autopart_id"), errors="coerce").isin(
                remaining_ids
            )
        ].copy()
        if not removed.empty:
            removed["__transform_only"] = True
            df = pd.concat([df, removed], ignore_index=True)
    if source.position_filters:
        normalized = dict(source.position_filters)
        if "autoparts" in normalized:
            normalized["autoparts"] = _to_int_list(normalized.get("autoparts"))
        if normalized.get("autoparts"):
            df = position_filters(position_filters=normalized, df=df)

    if not ignore_price_quantity_filters:
        if source.min_price is not None:
            df = df[df["price"] >= float(source.min_price)]
        if source.max_price is not None:
            df = df[df["price"] <= float(source.max_price)]
        if source.min_quantity is not None:
            df = df[df["quantity"] >= int(source.min_quantity)]
        if source.max_quantity is not None:
            df = df[df["quantity"] <= int(source.max_quantity)]

        source_settings = getattr(source, "additional_filters", None) or {}
        brand_rules = source_settings.get("BRAND_FILTER_RULES", [])
        if isinstance(brand_rules, list) and "brand_id" in df.columns:
            for rule in brand_rules:
                if not isinstance(rule, dict):
                    continue
                brand_ids = {
                    int(value)
                    for value in rule.get("brand_ids", [])
                    if str(value).isdigit()
                }
                if not brand_ids:
                    continue
                brand_mask = pd.to_numeric(df["brand_id"], errors="coerce").isin(brand_ids)
                condition = brand_mask.copy()
                if rule.get("min_price") is not None:
                    condition &= df["price"] >= float(rule["min_price"])
                if rule.get("max_price") is not None:
                    condition &= df["price"] <= float(rule["max_price"])
                if rule.get("min_quantity") is not None:
                    condition &= df["quantity"] >= int(rule["min_quantity"])
                if rule.get("max_quantity") is not None:
                    condition &= df["quantity"] <= int(rule["max_quantity"])
                action = str(rule.get("action") or "include").strip().lower()
                if action == "exclude":
                    df = df[~condition]
                else:
                    df = df[~brand_mask | condition]

    return _sanitize_positive_price_quantity(df, context="source_filters_after_limits")


def _normalize_brand_name_set(values) -> set[str]:
    return {
        " ".join(str(value or "").split()).casefold()
        for value in values or []
        if str(value or "").strip()
    }


def _apply_provider_mailing_brand_whitelist(
    df: pd.DataFrame,
    provider_config: ProviderPriceListConfig | None,
) -> pd.DataFrame:
    """Limit customer exports without changing the imported supplier price."""
    included_brands = _normalize_brand_name_set(
        getattr(provider_config, "mailing_included_brands", None)
    )
    if df.empty or not included_brands:
        return df
    if "brand" not in df.columns:
        return df.iloc[0:0].copy()
    normalized_brands = df["brand"].map(
        lambda value: " ".join(str(value or "").split()).casefold()
    )
    return df[normalized_brands.isin(included_brands)].copy()


def _normalize_source_brand_markup_key(value: object) -> str:
    normalized = normalize_mixed_cyrillic(str(value or "")).strip()
    normalized = re.sub(r"\s+", " ", normalized)
    return normalized.upper()


def _resolve_source_brand_markup_multipliers(source) -> dict[str, float]:
    raw_map = getattr(source, "brand_markups", None) or {}
    if not isinstance(raw_map, dict):
        return {}
    result: dict[str, float] = {}
    for raw_brand, raw_markup in raw_map.items():
        key = _normalize_source_brand_markup_key(raw_brand)
        if not key:
            continue
        result[key] = normalize_markup(raw_markup)
    return result


def _stable_unit_interval(*parts: object) -> float:
    seed = "|".join(str(part or "") for part in parts)
    digest = hashlib.blake2b(seed.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "big") / float(2**64 - 1)


def _customer_pricelist_mask_week_key() -> str:
    year, week, _ = now_moscow().isocalendar()
    return f"{year}-W{week:02d}"


def _masked_markup_multiplier(base_multiplier: float, unit: float) -> float:
    markup = max(float(base_multiplier or 1.0) - 1.0, 0.0)
    if markup <= 0:
        return 1.0
    min_markup = markup * 0.9
    max_markup = markup * 1.2
    return 1.0 + min_markup + (max_markup - min_markup) * unit


def _mask_supplier_quantity(quantity: object, unit: float) -> int:
    try:
        qty = int(float(quantity or 0))
    except (TypeError, ValueError):
        return 0
    if qty <= 0:
        return 0
    if qty <= 2:
        return qty
    if qty <= 5:
        return max(qty - 1, 1)
    if qty <= 10:
        return max(qty - 2, 1)
    if qty <= 30:
        masked = round(qty * (0.65 + 0.25 * unit))
    elif qty <= 100:
        masked = round(qty * (0.50 + 0.30 * unit))
    else:
        masked = round(qty * (0.25 + 0.30 * unit))
        masked = min(masked, 180)
        masked = max(10, int(round(masked / 5) * 5))
    return max(1, min(int(masked), qty))


def _apply_supplier_price_quantity_mask(
    df: pd.DataFrame,
    config: CustomerPriceListConfig,
    source,
) -> pd.DataFrame:
    if df.empty or not bool(getattr(source, "mask_price_quantity", False)):
        return df

    df = df.copy()
    week_key = _customer_pricelist_mask_week_key()
    source_id = getattr(source, "id", None) or getattr(source, "provider_config_id", "")
    customer_id = getattr(config, "customer_id", "")

    def _row_key(row: pd.Series) -> tuple[object, ...]:
        return (
            customer_id,
            source_id,
            row.get("provider_config_id", ""),
            row.get("brand", ""),
            row.get("oem_number", ""),
            week_key,
        )

    def _masked_quantity(row: pd.Series) -> int:
        if bool(row.get("is_own_price")):
            return int(float(row.get("quantity") or 0))
        unit = _stable_unit_interval(*_row_key(row), "qty")
        return _mask_supplier_quantity(row.get("quantity"), unit)

    def _masked_price(row: pd.Series) -> float:
        price = float(row.get("price") or 0)
        if price <= 0 or bool(row.get("is_own_price")):
            return price
        source_multiplier = float(row.get("__source_multiplier") or 1.0)
        if source_multiplier <= 1.0:
            return max(1, round(price))
        unit = _stable_unit_interval(*_row_key(row), "price")
        masked_source_multiplier = _masked_markup_multiplier(source_multiplier, unit)
        return max(1, round(price / source_multiplier * masked_source_multiplier))

    df["quantity"] = df.apply(_masked_quantity, axis=1)
    df["price"] = df.apply(_masked_price, axis=1)
    return _sanitize_positive_price_quantity(df, context="source_masking")


def _apply_source_markups(
    df: pd.DataFrame,
    config: CustomerPriceListConfig,
    source,
) -> pd.DataFrame:
    df = df.copy()
    general_multiplier = normalize_markup(config.general_markup)
    default_source_multiplier = normalize_markup(source.markup)
    brand_markup_multipliers = _resolve_source_brand_markup_multipliers(source)

    own_multiplier = normalize_markup(config.own_price_list_markup)
    third_multiplier = normalize_markup(config.third_party_markup)

    df["price"] = pd.to_numeric(df["price"], errors="coerce")
    df["is_own_price"] = df.get("is_own_price", False)
    df["__brand_markup_key"] = (
        df.get("brand", "").fillna("").astype(str).map(_normalize_source_brand_markup_key)
    )
    df["__source_multiplier"] = (
        df["__brand_markup_key"].map(brand_markup_multipliers).fillna(default_source_multiplier)
    )

    def _row_multiplier(is_own: bool) -> float:
        return own_multiplier if is_own else third_multiplier

    df["price"] = df.apply(
        lambda row: (
            row["price"]
            * general_multiplier
            * float(row.get("__source_multiplier") or 1.0)
            * _row_multiplier(bool(row.get("is_own_price")))
        ),
        axis=1,
    )
    df = _apply_supplier_price_quantity_mask(df, config, source)
    df = df.drop(columns=["__brand_markup_key", "__source_multiplier"])
    return _sanitize_positive_price_quantity(df, context="source_markups")


def apply_price_overrides(df: pd.DataFrame, overrides: dict[int, float]) -> pd.DataFrame:
    if df.empty or not overrides:
        return df
    df = df.copy()
    df["price"] = df["autopart_id"].map(overrides).fillna(df["price"])
    return _sanitize_positive_price_quantity(df, context="price_overrides")


def _normalize_dedup_oem_key(value: object) -> str:
    normalized = preprocess_oem_number(str(value or "")).strip()
    return normalized.upper()


def _normalize_dedup_brand_key(value: object) -> str:
    normalized = normalize_mixed_cyrillic(str(value or "")).strip()
    normalized = re.sub(r"\s+", " ", normalized)
    return normalized.upper()


def _collapse_duplicate_rows(
    df: pd.DataFrame,
    *,
    prefer_min_price: bool,
) -> pd.DataFrame:
    if df.empty:
        return df

    collapsed = df.copy()
    collapsed["price"] = pd.to_numeric(collapsed["price"], errors="coerce")
    oem_series = (
        collapsed["oem_number"]
        if "oem_number" in collapsed.columns
        else pd.Series("", index=collapsed.index)
    )
    brand_series = (
        collapsed["brand"] if "brand" in collapsed.columns else pd.Series("", index=collapsed.index)
    )
    collapsed["__dedup_oem"] = oem_series.map(_normalize_dedup_oem_key)
    collapsed["__dedup_brand"] = brand_series.map(_normalize_dedup_brand_key)
    quantity_series = (
        collapsed["quantity"]
        if "quantity" in collapsed.columns
        else pd.Series(0, index=collapsed.index)
    )
    collapsed["__dedup_quantity"] = pd.to_numeric(
        quantity_series,
        errors="coerce",
    ).fillna(0)
    if "is_own_price" in collapsed.columns:
        collapsed["__own_rank"] = (
            collapsed["is_own_price"].fillna(False).astype(bool).astype(int)
        )
    else:
        collapsed["__own_rank"] = 0

    if prefer_min_price:
        collapsed = collapsed.sort_values(
            by=[
                "__dedup_oem",
                "__dedup_brand",
                "__own_rank",
                "price",
                "__dedup_quantity",
            ],
            ascending=[True, True, False, True, False],
        )
    elif "is_own_price" in collapsed.columns:
        collapsed = collapsed.sort_values(
            by=[
                "__dedup_oem",
                "__dedup_brand",
                "__own_rank",
                "price",
                "__dedup_quantity",
            ],
            ascending=[True, True, False, True, False],
        )
    else:
        collapsed = collapsed.sort_values(
            by=["__dedup_oem", "__dedup_brand", "price", "__dedup_quantity"],
            ascending=[True, True, True, False],
        )

    collapsed = collapsed.drop_duplicates(
        subset=["__dedup_oem", "__dedup_brand"],
        keep="first",
    )
    return collapsed.drop(
        columns=[
            "__dedup_oem",
            "__dedup_brand",
            "__dedup_quantity",
            "__own_rank",
            "__dz_own_rank",
        ],
        errors="ignore",
    )


def _collapse_duplicate_excel_rows(df_excel: pd.DataFrame) -> pd.DataFrame:
    if df_excel.empty:
        return df_excel
    if not {"Производитель", "Артикул"}.issubset(df_excel.columns):
        return df_excel

    collapsed = df_excel.copy()
    collapsed["__dedup_oem"] = collapsed["Артикул"].map(_normalize_dedup_oem_key)
    collapsed["__dedup_brand"] = collapsed["Производитель"].map(_normalize_dedup_brand_key)

    # The record-level policy has already selected own stock and manual fixed
    # prices. This final guard must preserve that order instead of selecting a
    # cheaper row and silently undoing the configured priority.
    collapsed = collapsed.sort_values(
        by=["__dedup_oem", "__dedup_brand"],
        ascending=[True, True],
        kind="stable",
    )

    collapsed = collapsed.drop_duplicates(
        subset=["__dedup_oem", "__dedup_brand"],
        keep="first",
    )
    return collapsed.drop(
        columns=["__dedup_oem", "__dedup_brand"],
        errors="ignore",
    )


def _is_dragonzap_brand(value: object) -> bool:
    return _normalize_dedup_brand_key(value) == "DRAGONZAP"


def _prefixed_name(name: object, prefix: str) -> str:
    value = str(name or "").strip()
    marker = str(prefix or "").strip()
    if not marker or value.startswith(marker):
        return value
    return f"{marker} {value}".strip()


def _transform_dragonzap_records(
    records: list[dict[str, Any]],
    *,
    keep_source: bool,
) -> list[dict[str, Any]]:
    """Create client-facing original offers while retaining physical ids."""

    result: list[dict[str, Any]] = []
    for source in records:
        row = dict(source)
        row.setdefault("__row_type", "direct")
        if not _is_dragonzap_brand(row.get("brand")):
            row.setdefault("__origin_type", "original_source")
            result.append(row)
            continue

        source_oem = str(row.get("oem_number") or "").strip()
        source_brand = str(row.get("brand") or "").strip()
        advertised_oem = source_oem[2:] if source_oem.upper().startswith("DZ") else source_oem
        assigned_brands = assign_brand(advertised_oem)
        for assigned_brand in assigned_brands:
            transformed = dict(row)
            transformed_row_type = (
                "transformed_cross"
                if row.get("__row_type") == "automatic_cross"
                else "zzap_transform"
            )
            transformed.update(
                {
                    "brand": assigned_brand,
                    "oem_number": advertised_oem,
                    "__source_oem": source_oem,
                    "__source_brand": source_brand,
                    "__origin_type": "dragonzap_transform",
                    "__row_type": transformed_row_type,
                }
            )
            result.append(transformed)

        if keep_source and not bool(row.get("__transform_only")):
            row["__origin_type"] = "dragonzap_source"
            result.append(row)
    return result


def _apply_product_labels(
    records: list[dict[str, Any]],
    *,
    label_original: bool,
    label_transformed: bool,
    original_label: str,
    transformed_label: str,
) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    original_keys = {_normalize_dedup_brand_key(value) for value in ORIGINAL_BRANDS}
    for source in records:
        row = dict(source)
        origin_type = row.get("__origin_type")
        if label_transformed and origin_type == "dragonzap_transform":
            row["name"] = _prefixed_name(row.get("name"), transformed_label)
        elif (
            label_original
            and origin_type == "original_source"
            and _normalize_dedup_brand_key(row.get("brand")) in original_keys
        ):
            row["name"] = _prefixed_name(row.get("name"), original_label)
        result.append(row)
    return result


def _collapse_output_records(
    records: Iterable[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Prefer own stock, then manual prices, price and available quantity.

    Rows are only inspected and never mutated, so keep references to the
    original dictionaries. Copying every row here is very expensive for a
    client price with hundreds of thousands of offers: callers already own
    these records, and the extra copies could push the API worker over its
    memory limit while a file was built manually.
    """

    origin_rank = {
        "original_source": 0,
        "dragonzap_transform": 1,
        "dragonzap_source": 2,
    }
    selected: dict[tuple[str, str], dict[str, Any]] = {}
    for row in records:
        key = (
            _normalize_dedup_brand_key(row.get("brand")),
            _normalize_dedup_oem_key(row.get("oem_number")),
        )
        candidate_rank = (
            0 if bool(row.get("is_own_price")) else 1,
            0 if row.get("__publication_rule_fixed_price") else 1,
            float(row.get("price") or float("inf")),
            -int(float(row.get("quantity") or 0)),
            origin_rank.get(str(row.get("__origin_type") or ""), 3),
            int(row.get("autopart_id") or 0),
        )
        current = selected.get(key)
        if current is None:
            selected[key] = row
            continue
        current_rank = (
            0 if bool(current.get("is_own_price")) else 1,
            0 if current.get("__publication_rule_fixed_price") else 1,
            float(current.get("price") or float("inf")),
            -int(float(current.get("quantity") or 0)),
            origin_rank.get(str(current.get("__origin_type") or ""), 3),
            int(current.get("autopart_id") or 0),
        )
        if candidate_rank < current_rank:
            selected[key] = row
    return list(selected.values())


def _final_filter_rule_matches(row: dict[str, Any], rule: dict[str, Any]) -> bool:
    """Match a generated client-facing row against one final filter rule."""

    conditions = 0
    brand_values = {
        _normalize_dedup_brand_key(value)
        for value in rule.get("brands", [])
        if str(value or "").strip()
    }
    if brand_values:
        conditions += 1
        if _normalize_dedup_brand_key(row.get("brand")) not in brand_values:
            return False

    oem_value = _normalize_dedup_oem_key(rule.get("oem"))
    if oem_value:
        conditions += 1
        row_oem = _normalize_dedup_oem_key(row.get("oem_number"))
        match_mode = str(rule.get("oem_match") or "exact").strip().lower()
        if match_mode == "contains":
            matched = oem_value in row_oem
        elif match_mode == "prefix":
            matched = row_oem.startswith(oem_value)
        else:
            matched = row_oem == oem_value
        if not matched:
            return False

    name_value = str(rule.get("name_contains") or "").strip().casefold()
    if name_value:
        conditions += 1
        if name_value not in str(row.get("name") or "").casefold():
            return False

    row_types = {
        str(value).strip().lower()
        for value in rule.get("row_types", [])
        if str(value or "").strip()
    }
    if row_types:
        conditions += 1
        if str(row.get("__row_type") or "direct").strip().lower() not in row_types:
            return False

    origin_types = {
        str(value).strip().lower()
        for value in rule.get("origin_types", [])
        if str(value or "").strip()
    }
    if origin_types:
        conditions += 1
        if str(row.get("__origin_type") or "").strip().lower() not in origin_types:
            return False

    provider_config_ids = {
        int(value)
        for value in rule.get("provider_config_ids", [])
        if str(value).isdigit()
    }
    if provider_config_ids:
        conditions += 1
        try:
            row_provider_config_id = int(row.get("provider_config_id") or 0)
        except (TypeError, ValueError):
            return False
        if row_provider_config_id not in provider_config_ids:
            return False

    numeric_rules = (
        ("min_price", "price", float, lambda current, limit: current >= limit),
        ("max_price", "price", float, lambda current, limit: current <= limit),
        ("min_quantity", "quantity", int, lambda current, limit: current >= limit),
        ("max_quantity", "quantity", int, lambda current, limit: current <= limit),
    )
    for rule_key, row_key, converter, comparator in numeric_rules:
        if rule.get(rule_key) in (None, ""):
            continue
        conditions += 1
        try:
            if not comparator(converter(float(row.get(row_key) or 0)), converter(rule[rule_key])):
                return False
        except (TypeError, ValueError):
            return False
    return conditions > 0


def _apply_final_output_filters(
    records: list[dict[str, Any]],
    rules: Any,
    *,
    enabled: bool,
    policy: Any = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    criteria_keys = {
        "brands",
        "oem",
        "name_contains",
        "row_types",
        "origin_types",
        "provider_config_ids",
        "min_price",
        "max_price",
        "min_quantity",
        "max_quantity",
    }

    def has_criteria(rule: dict[str, Any]) -> bool:
        return any(rule.get(key) not in (None, "", []) for key in criteria_keys)

    normalized_rules = [
        dict(rule)
        for rule in (rules if isinstance(rules, list) else [])
        if isinstance(rule, dict) and rule.get("enabled", True) and has_criteria(rule)
    ]
    raw_policy = policy if isinstance(policy, dict) else {}
    brand_mode = str(raw_policy.get("brand_mode") or "all").strip().lower()
    if brand_mode not in {"all", "include", "exclude"}:
        brand_mode = "all"
    policy_brands = {
        _normalize_dedup_brand_key(value)
        for value in raw_policy.get("brands", [])
        if str(value or "").strip()
    }
    position_mode = str(raw_policy.get("position_mode") or "all").strip().lower()
    if position_mode not in {"all", "include", "exclude"}:
        position_mode = "all"
    policy_positions: set[tuple[str, str]] = set()
    for value in raw_policy.get("positions", []):
        if isinstance(value, dict):
            brand_value = value.get("brand")
            oem_value = value.get("oem") or value.get("oem_number")
        else:
            raw_value = str(value or "").strip()
            if "|" in raw_value:
                brand_value, oem_value = raw_value.split("|", 1)
            else:
                brand_value, oem_value = "", raw_value
        normalized_oem = _normalize_dedup_oem_key(oem_value)
        if normalized_oem:
            policy_positions.add(
                (_normalize_dedup_brand_key(brand_value), normalized_oem)
            )
    try:
        min_quantity = (
            int(float(raw_policy.get("min_quantity")))
            if raw_policy.get("min_quantity") not in (None, "")
            else None
        )
    except (TypeError, ValueError):
        min_quantity = None
    if min_quantity is not None and min_quantity <= 0:
        min_quantity = None
    policy_filters_count = sum(
        (
            brand_mode != "all" and bool(policy_brands),
            position_mode != "all" and bool(policy_positions),
            min_quantity is not None,
        )
    )
    if not enabled or (not normalized_rules and not policy_filters_count):
        return records, {
            "enabled": bool(enabled),
            "rules_count": len(normalized_rules) + policy_filters_count,
            "input_count": len(records),
            "output_count": len(records),
            "excluded_count": 0,
            "examples": [],
            "policy": raw_policy,
        }

    include_rules = [
        rule for rule in normalized_rules if str(rule.get("action")).lower() == "include"
    ]
    exclude_rules = [
        rule for rule in normalized_rules if str(rule.get("action")).lower() != "include"
    ]
    output: list[dict[str, Any]] = []
    examples: list[dict[str, Any]] = []
    for row in records:
        excluded_by = next(
            (rule for rule in exclude_rules if _final_filter_rule_matches(row, rule)),
            None,
        )
        include_match = next(
            (rule for rule in include_rules if _final_filter_rule_matches(row, rule)),
            None,
        )
        manual_override = bool(row.get("__manual_publication_rule"))
        reason = None
        matched_rule = excluded_by
        if excluded_by is not None:
            reason = "Совпало с запрещающим финальным правилом."
        elif include_rules and include_match is None and not manual_override:
            reason = "Не совпало ни с одним разрешающим финальным правилом."
        row_brand = _normalize_dedup_brand_key(row.get("brand"))
        row_oem = _normalize_dedup_oem_key(row.get("oem_number"))
        if reason is None and brand_mode == "include" and policy_brands:
            if row_brand not in policy_brands:
                matched_rule = {"id": "policy-brands", "name": "Белый список брендов"}
                reason = "Бренд не входит в белый список."
        if reason is None and brand_mode == "exclude" and policy_brands:
            if row_brand in policy_brands:
                matched_rule = {"id": "policy-brands", "name": "Чёрный список брендов"}
                reason = "Бренд входит в чёрный список."
        position_matches = any(
            row_oem == allowed_oem
            and (not allowed_brand or row_brand == allowed_brand)
            for allowed_brand, allowed_oem in policy_positions
        )
        if reason is None and position_mode == "include" and policy_positions:
            if not position_matches:
                matched_rule = {"id": "policy-positions", "name": "Белый список позиций"}
                reason = "Позиция не входит в белый список."
        if reason is None and position_mode == "exclude" and policy_positions:
            if position_matches:
                matched_rule = {"id": "policy-positions", "name": "Чёрный список позиций"}
                reason = "Позиция входит в чёрный список."
        if reason is None and min_quantity is not None:
            try:
                row_quantity = int(float(row.get("quantity") or 0))
            except (TypeError, ValueError):
                row_quantity = 0
            if row_quantity < min_quantity:
                matched_rule = {"id": "policy-quantity", "name": "Минимальный остаток"}
                reason = f"Остаток меньше {min_quantity} шт."
        if reason is None:
            output.append(row)
            continue
        if len(examples) < 10:
            examples.append(
                {
                    "brand": str(row.get("brand") or ""),
                    "oem": str(row.get("oem_number") or ""),
                    "name": str(row.get("name") or ""),
                    "quantity": int(float(row.get("quantity") or 0)),
                    "price": float(row.get("price") or 0),
                    "source_autopart_id": row.get("autopart_id"),
                    "rule_id": matched_rule.get("id") if matched_rule else None,
                    "rule_name": matched_rule.get("name") if matched_rule else None,
                    "reason": reason,
                }
            )
    return output, {
        "enabled": True,
        "rules_count": len(normalized_rules) + policy_filters_count,
        "input_count": len(records),
        "output_count": len(output),
        "excluded_count": len(records) - len(output),
        "examples": examples,
        "policy": raw_policy,
    }


async def _load_customer_benchmark_prices(
    session: AsyncSession,
    provider_config_ids: list[int],
) -> tuple[dict[tuple[str, str], float], list[int]]:
    latest_ids: list[int] = []
    for provider_config_id in provider_config_ids:
        pricelist = await crud_pricelist.get_latest_pricelist_by_config(
            session=session,
            provider_config_id=int(provider_config_id),
            load_relations=False,
        )
        if pricelist is not None:
            latest_ids.append(int(pricelist.id))
    if not latest_ids:
        return {}, []

    rows = (
        await session.execute(
            select(
                Brand.name,
                AutoPart.oem_number,
                func.min(PriceListAutoPartAssociation.price),
            )
            .join(
                AutoPart,
                AutoPart.id == PriceListAutoPartAssociation.autopart_id,
            )
            .join(Brand, Brand.id == AutoPart.brand_id)
            .where(
                PriceListAutoPartAssociation.pricelist_id.in_(latest_ids),
                PriceListAutoPartAssociation.quantity > 0,
                PriceListAutoPartAssociation.price > 0,
            )
            .group_by(Brand.name, AutoPart.oem_number)
        )
    ).all()
    prices: dict[tuple[str, str], float] = {}
    for brand_name, oem_number, price in rows:
        if price is None:
            continue
        key = (
            _normalize_dedup_brand_key(brand_name),
            _normalize_dedup_oem_key(oem_number),
        )
        numeric_price = float(price)
        current = prices.get(key)
        if current is None or numeric_price < current:
            prices[key] = numeric_price
    return prices, latest_ids


def _apply_benchmark_floor_records(
    records: list[dict[str, Any]],
    benchmark_prices: dict[tuple[str, str], float],
    *,
    multiplier: float,
    rounding_step: float,
    stage: str,
) -> tuple[list[dict[str, Any]], int]:
    result: list[dict[str, Any]] = []
    changed = 0
    multiplier = max(float(multiplier or 1.0), 0.0)
    rounding_step = max(float(rounding_step or 1.0), 0.01)
    for source in records:
        row = dict(source)
        if row.get("__publication_rule_fixed_price"):
            result.append(row)  # цену задало правило публикации
            continue
        key = (
            _normalize_dedup_brand_key(row.get("brand")),
            _normalize_dedup_oem_key(row.get("oem_number")),
        )
        benchmark = benchmark_prices.get(key)
        if benchmark is not None:
            before = float(row.get("price") or 0)
            floor = float(np.ceil(benchmark * multiplier / rounding_step) * rounding_step)
            if floor > before:
                row["price"] = floor
                row[f"__price_before_{stage}"] = before
                row[f"__benchmark_price_{stage}"] = benchmark
                changed += 1
        result.append(row)
    return result, changed


async def _load_regulatory_attrs(
    session: AsyncSession,
    autopart_ids: set[int],
) -> dict[int, dict]:
    """Обязательные реквизиты прайса по id номенклатуры.

    Для алиасов Dragonzap берётся карточка физической позиции, а не
    рекламируемого артикула: ТН ВЭД и сертификат описывают товар, который
    клиент реально получит.
    """
    ids = sorted({int(item) for item in autopart_ids if item is not None})
    if not ids:
        return {}
    # Прайс может содержать десятки тысяч позиций, а asyncpg не принимает
    # больше 32767 параметров на запрос — идём порциями.
    result: dict[int, dict] = {}
    for start in range(0, len(ids), 10000):
        result.update(await _load_regulatory_attrs_chunk(
            session, ids[start:start + 10000]
        ))
    return result


async def _load_regulatory_attrs_chunk(
    session: AsyncSession,
    ids: list[int],
) -> dict[int, dict]:
    stmt = select(
        AutoPart.id,
        AutoPart.tnved_code,
        AutoPart.okpd2_code,
        AutoPart.honest_sign_category,
        AutoPart.certification_required,
        AutoPart.eac_cert_number,
        AutoPart.eac_cert_url,
        AutoPart.eac_cert_valid_until,
    ).where(AutoPart.id.in_(ids))
    return {
        int(row.id): {
            "tnved_code": row.tnved_code,
            "okpd2_code": row.okpd2_code,
            "honest_sign_category": row.honest_sign_category,
            "certification_required": row.certification_required,
            "eac_cert_number": row.eac_cert_number,
            "eac_cert_url": row.eac_cert_url,
            "eac_cert_valid_until": row.eac_cert_valid_until,
        }
        for row in (await session.execute(stmt)).all()
    }


def _collect_autopart_ids(*record_groups) -> set[int]:
    ids: set[int] = set()
    for records in record_groups:
        for record in records or []:
            value = record.get("autopart_id")
            if value is None:
                continue
            try:
                ids.add(int(value))
            except (TypeError, ValueError):
                continue
    return ids


def _regulatory_column_gaps(df_excel) -> Optional[dict[str, int]]:
    """Сколько строк уезжает клиенту без обязательных реквизитов.

    Считаются только те пропуски, которые действительно нарушение.
    «Честный знак» пуст у большинства запчастей законно — маркировке
    подлежит не всё, поэтому пустая ячейка здесь не дефект. Ссылка ФГИС
    нужна там, где стоит номер документа: у позиций с отметкой
    «Не требует сертификации» ссылаться не на что.
    """
    if df_excel is None or "Номер сертификата ЕАС" not in df_excel.columns:
        return None

    def blank(column: str):
        values = df_excel[column].astype(str).str.strip()
        return values.isin(("", "nan", "None"))

    gaps: dict[str, int] = {}
    for column in ("ТН ВЭД", "ОКПД 2", "Номер сертификата ЕАС"):
        if column not in df_excel.columns:
            continue
        missing = int(blank(column).sum())
        if missing:
            gaps[column] = missing

    if "Ссылка ФГИС" in df_excel.columns:
        numbered = ~blank("Номер сертификата ЕАС") & (
            df_excel["Номер сертификата ЕАС"].astype(str).str.strip()
            != CERTIFICATION_NOT_REQUIRED_TEXT
        )
        missing = int((numbered & blank("Ссылка ФГИС")).sum())
        if missing:
            gaps["Ссылка ФГИС"] = missing
    return gaps


async def _build_dragonzap_cross_alias_records(
    session: AsyncSession,
    *,
    customer_id: int,
    source_df: pd.DataFrame,
) -> list[dict[str, Any]]:
    """Build DZ-only aliases while preserving the selected physical item id."""

    if source_df.empty or "is_own_price" not in source_df.columns:
        return []
    own_rows = source_df[
        source_df["is_own_price"].fillna(False).astype(bool)
        & source_df["brand"].map(_is_dragonzap_brand)
        & (pd.to_numeric(source_df["quantity"], errors="coerce").fillna(0) > 0)
    ].copy()
    if own_rows.empty:
        return []

    own_rows["autopart_id"] = pd.to_numeric(own_rows["autopart_id"], errors="coerce")
    own_rows = own_rows.dropna(subset=["autopart_id"])
    own_rows["autopart_id"] = own_rows["autopart_id"].astype(int)
    seed_ids = set(own_rows["autopart_id"].tolist())

    source_part = aliased(AutoPart)
    target_part = aliased(AutoPart)
    source_brand = aliased(Brand)
    target_brand = aliased(Brand)
    edge_rows = (
        await session.execute(
            select(
                AutoPartCross.source_autopart_id,
                AutoPartCross.cross_autopart_id,
            )
            .join(source_part, source_part.id == AutoPartCross.source_autopart_id)
            .join(source_brand, source_brand.id == source_part.brand_id)
            .join(target_part, target_part.id == AutoPartCross.cross_autopart_id)
            .join(target_brand, target_brand.id == target_part.brand_id)
            .where(
                AutoPartCross.is_bidirectional.is_(True),
                AutoPartCross.cross_autopart_id.is_not(None),
                func.upper(source_brand.name) == "DRAGONZAP",
                func.upper(target_brand.name) == "DRAGONZAP",
            )
        )
    ).all()

    parent: dict[int, int] = {}

    def find(value: int) -> int:
        parent.setdefault(value, value)
        while parent[value] != value:
            parent[value] = parent[parent[value]]
            value = parent[value]
        return value

    def union(left: int, right: int) -> None:
        left_root, right_root = find(left), find(right)
        if left_root != right_root:
            parent[right_root] = left_root

    for source_id, target_id in edge_rows:
        if source_id is not None and target_id is not None:
            union(int(source_id), int(target_id))
    for seed_id in seed_ids:
        find(seed_id)

    relevant_roots = {find(seed_id) for seed_id in seed_ids}
    relevant_ids = {autopart_id for autopart_id in parent if find(autopart_id) in relevant_roots}
    member_rows = (
        await session.execute(
            select(
                AutoPart.id,
                Brand.name,
                AutoPart.oem_number,
                AutoPart.name,
            )
            .join(Brand, Brand.id == AutoPart.brand_id)
            .where(
                AutoPart.id.in_(relevant_ids),
                func.upper(Brand.name) == "DRAGONZAP",
            )
        )
    ).all()

    candidates_by_root: dict[int, list[dict[str, Any]]] = {}
    for record in own_rows.to_dict("records"):
        candidates_by_root.setdefault(find(int(record["autopart_id"])), []).append(record)
    for candidates in candidates_by_root.values():
        candidates.sort(
            key=lambda row: (
                float(row.get("price") or float("inf")),
                -int(float(row.get("quantity") or 0)),
                int(row["autopart_id"]),
            )
        )

    direct_keys = {
        (
            _normalize_dedup_oem_key(row.get("oem_number")),
            _normalize_dedup_brand_key(row.get("brand")),
        )
        for row in own_rows.to_dict("records")
    }
    direct_min_prices: dict[tuple[str, str], float] = {}
    for row in source_df.to_dict("records"):
        key = (
            _normalize_dedup_oem_key(row.get("oem_number")),
            _normalize_dedup_brand_key(row.get("brand")),
        )
        price = float(row.get("price") or 0)
        if price > 0:
            direct_min_prices[key] = min(direct_min_prices.get(key, price), price)

    week_key = _customer_pricelist_mask_week_key()
    aliases_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    for member_id, brand_name, oem_number, part_name in member_rows:
        key = (
            _normalize_dedup_oem_key(oem_number),
            _normalize_dedup_brand_key(brand_name),
        )
        if key in direct_keys:
            continue
        candidates = candidates_by_root.get(find(int(member_id))) or []
        if not candidates:
            continue
        selected = candidates[0]
        selected_price = float(selected.get("price") or 0)
        if direct_min_prices.get(key, selected_price) < selected_price:
            continue
        quantity = int(float(selected.get("quantity") or 0))
        unit = _stable_unit_interval(
            customer_id,
            int(selected["autopart_id"]),
            int(member_id),
            week_key,
            "dragonzap_cross_qty",
        )
        alias = dict(selected)
        alias.update(
            {
                "autopart_id": int(selected["autopart_id"]),
                "__source_oem": selected.get("oem_number"),
                "__source_brand": selected.get("brand"),
                "brand": "DRAGONZAP",
                "oem_number": str(oem_number or "").strip(),
                "name": str(part_name or selected.get("name") or "").strip(),
                "quantity": _mask_supplier_quantity(quantity, unit),
                "price": selected_price,
                "__dragonzap_alias": True,
            }
        )
        current = aliases_by_key.get(key)
        if current is None or (float(alias["price"]), int(alias["autopart_id"])) < (
            float(current["price"]),
            int(current["autopart_id"]),
        ):
            aliases_by_key[key] = alias
    return list(aliases_by_key.values())


def _record_publication_rule_id(record: Optional[dict[str, Any]]) -> Optional[int]:
    value = (record or {}).get("__publication_rule_id")
    try:
        return int(value) if value is not None and not pd.isna(value) else None
    except (TypeError, ValueError):
        return None


def _build_publication_price_book(df: pd.DataFrame) -> dict[tuple[int, int], float]:
    """Минимальная цена позиции в каждом прайсе-источнике.

    Строится до сворачивания дубликатов: после него в прайсе остаётся только
    самое выгодное предложение, а правилу «% от прайса» нужна цена из
    конкретного источника.
    """
    required = {"autopart_id", "provider_config_id", "price"}
    if df is None or df.empty or not required.issubset(df.columns):
        return {}
    book = pd.DataFrame(
        {
            "autopart_id": pd.to_numeric(df["autopart_id"], errors="coerce"),
            "provider_config_id": pd.to_numeric(df["provider_config_id"], errors="coerce"),
            "price": pd.to_numeric(df["price"], errors="coerce"),
        }
    ).dropna()
    book = book[book["price"] > 0]
    if book.empty:
        return {}
    grouped = book.groupby(["autopart_id", "provider_config_id"])["price"].min()
    return {
        (int(autopart_id), int(provider_config_id)): float(price)
        for (autopart_id, provider_config_id), price in grouped.items()
    }


def _publication_rule_price(
    rule: CustomerPriceListPublicationRule,
    *,
    selected_price: float,
    price_book: dict[tuple[int, int], float],
) -> tuple[float, bool, Optional[str]]:
    """Цена кросса по правилу: (цена, задана ли правилом, предупреждение)."""
    price_mode = str(getattr(rule, "price_mode", None) or "default").lower()
    if rule.fixed_price is not None and price_mode != "percent":
        return float(rule.fixed_price), True, None
    if price_mode != "percent" or rule.price_percent is None:
        return selected_price, False, None
    base = selected_price
    warning = None
    source = rule.price_source
    if source is not None:
        source_price = price_book.get(
            (int(rule.source_autopart_id), int(source.provider_config_id))
        )
        if source_price is None:
            warning = (
                "в выбранном прайсе нет этой позиции, цена взята "
                "из итогового прайса"
            )
        else:
            base = source_price
    elif rule.price_source_id is not None:
        warning = "выбранный прайс удалён из конфигурации, цена взята из итогового прайса"
    price = Decimal(str(base)) * Decimal(str(rule.price_percent)) / Decimal(100)
    step = int(getattr(rule, "price_rounding_step", None) or 0)
    if step > 1:
        price = (price / step).to_integral_value(rounding=ROUND_CEILING) * step
    return float(price.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)), True, warning


async def _apply_customer_publication_rules(
    session: AsyncSession,
    *,
    config_id: int,
    customer_id: int,
    source_df: pd.DataFrame,
    automatic_aliases: list[dict[str, Any]],
    only_configured_when_rules_exist: bool = False,
    price_book: Optional[dict[tuple[int, int], float]] = None,
    today: Optional[date] = None,
) -> tuple[pd.DataFrame, list[dict[str, Any]], dict[str, Any]]:
    """Apply explicit per-client publication rules after price selection."""

    today = today or now_moscow().date()
    rules = list(
        (
            await session.execute(
                select(CustomerPriceListPublicationRule)
                .options(
                    selectinload(CustomerPriceListPublicationRule.source_autopart)
                    .selectinload(AutoPart.brand),
                    selectinload(CustomerPriceListPublicationRule.target_autopart)
                    .selectinload(AutoPart.brand),
                    selectinload(CustomerPriceListPublicationRule.targets)
                    .selectinload(CustomerPriceListPublicationRuleTarget.target_autopart)
                    .selectinload(AutoPart.brand),
                )
                .where(
                    CustomerPriceListPublicationRule.config_id == config_id,
                    CustomerPriceListPublicationRule.is_active.is_(True),
                    or_(
                        CustomerPriceListPublicationRule.valid_from.is_(None),
                        CustomerPriceListPublicationRule.valid_from <= today,
                    ),
                    or_(
                        CustomerPriceListPublicationRule.valid_to.is_(None),
                        CustomerPriceListPublicationRule.valid_to >= today,
                    ),
                )
                .order_by(CustomerPriceListPublicationRule.id.asc())
            )
        )
        .scalars()
        .all()
    )
    if not rules:
        return (
            source_df,
            automatic_aliases,
            {
                "publication_rules": 0,
                "manual_aliases": 0,
                "hidden_positions": 0,
                "unconfigured_positions": 0,
                "only_configured_positions": bool(only_configured_when_rules_exist),
                "publication_rule_warnings": [],
            },
        )

    working = source_df.copy()
    working["autopart_id"] = pd.to_numeric(working.get("autopart_id"), errors="coerce")
    suppressed_source_ids: set[int] = set()
    configured_source_ids = {int(rule.source_autopart_id) for rule in rules}
    manual_aliases: list[dict[str, Any]] = []
    manual_aliases_price_only = 0
    warnings: list[str] = []
    week_key = _customer_pricelist_mask_week_key()

    for rule in rules:
        source_part = rule.source_autopart
        source_brand_name = (
            source_part.brand.name if source_part and source_part.brand else ""
        )
        source_oem = source_part.oem_number if source_part else ""
        source_id = int(rule.source_autopart_id)
        candidates = working[working["autopart_id"] == source_id]
        if candidates.empty:
            warnings.append(
                f"{source_brand_name} {source_oem}: фактическая позиция "
                "не попала в прайс после фильтров"
            )
            continue
        selected = (
            candidates.sort_values(by=["price", "quantity"], ascending=[True, False], kind="stable")
            .iloc[0]
            .to_dict()
        )
        mode = str(rule.mode or "only_cross").lower()
        rule_price, price_is_manual, price_warning = _publication_rule_price(
            rule,
            selected_price=float(selected.get("price") or 0),
            price_book=price_book or {},
        )
        if price_warning:
            warnings.append(f"{source_brand_name} {source_oem}: {price_warning}")
        if mode in {"hide", "only_cross"}:
            suppressed_source_ids.add(source_id)
        if mode == "hide":
            continue
        if mode == "price_only":
            # Позиция остаётся в прайсе под своим артикулом, меняется только цена.
            for column, default in (
                ("__publication_rule_fixed_price", False),
                ("__publication_rule_id", None),
            ):
                if column not in working.columns:
                    working[column] = pd.Series(
                        [default] * len(working), index=working.index, dtype="object"
                    )
            mask = working["autopart_id"] == source_id
            working.loc[mask, "price"] = rule_price
            working.loc[mask, "__publication_rule_fixed_price"] = True
            working.loc[mask, "__publication_rule_id"] = int(rule.id)
            manual_aliases_price_only += 1
            continue
        target_parts = [
            item.target_autopart
            for item in (rule.targets or [])
            if item.target_autopart is not None
        ]
        if not target_parts and rule.target_autopart is not None:
            target_parts = [rule.target_autopart]
        if not target_parts:
            warnings.append(
                f"{source_brand_name} {source_oem}: выбранные кроссы больше не существуют"
            )
            continue
        for target_part in target_parts:
            target_brand_name = (
                target_part.brand.name if target_part.brand is not None else ""
            )
            target_oem = target_part.oem_number
            if not target_brand_name or not target_oem:
                warnings.append(
                    f"{source_brand_name} {source_oem}: один из выбранных кроссов "
                    "не содержит бренд или артикул"
                )
                continue
            quantity = int(float(selected.get("quantity") or 0))
            unit = _stable_unit_interval(
                customer_id,
                source_id,
                int(target_part.id),
                week_key,
                "manual_customer_cross_qty",
            )
            alias = dict(selected)
            alias.update(
                {
                    "autopart_id": source_id,
                    "__source_oem": selected.get("oem_number"),
                    "brand": str(target_brand_name).strip(),
                    "oem_number": str(target_oem).strip(),
                    "name": str(target_part.name or selected.get("name") or "").strip(),
                    "quantity": _mask_supplier_quantity(quantity, unit),
                    "price": rule_price,
                    "__dragonzap_alias": True,
                    "__manual_publication_rule": True,
                    # Цена задана правилом (жёсткая или процент): её не
                    # трогают выбор дешёвого дубля и контроль цены.
                    "__publication_rule_fixed_price": price_is_manual,
                    "__publication_rule_id": int(rule.id),
                    "__row_type": "manual_cross",
                }
            )
            manual_aliases.append(alias)

    unconfigured_positions = 0
    if only_configured_when_rules_exist:
        configured_mask = working["autopart_id"].isin(configured_source_ids)
        unconfigured_positions = int((~configured_mask).sum())
        working = working[configured_mask].copy()
        automatic_aliases = [
            alias
            for alias in automatic_aliases
            if int(alias.get("autopart_id") or 0) in configured_source_ids
        ]

    if suppressed_source_ids:
        working = working[~working["autopart_id"].isin(suppressed_source_ids)].copy()
        automatic_aliases = [
            alias
            for alias in automatic_aliases
            if int(alias.get("autopart_id") or 0) not in suppressed_source_ids
        ]

    aliases_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    for alias in [*automatic_aliases, *manual_aliases]:
        key = (
            _normalize_dedup_brand_key(alias.get("brand")),
            _normalize_dedup_oem_key(alias.get("oem_number")),
        )
        current = aliases_by_key.get(key)
        if current is None or alias.get("__manual_publication_rule"):
            aliases_by_key[key] = alias

    return (
        working,
        list(aliases_by_key.values()),
        {
            "publication_rules": len(rules),
            "manual_aliases": len(manual_aliases),
            "price_only_positions": manual_aliases_price_only,
            "hidden_positions": len(suppressed_source_ids),
            "unconfigured_positions": unconfigured_positions,
            "only_configured_positions": bool(only_configured_when_rules_exist),
            "publication_rule_warnings": warnings,
        },
    )


def _sync_dragonzap_alias_prices(
    aliases: list[dict[str, Any]],
    df_excel: pd.DataFrame,
) -> None:
    """Keep alias price identical to its source after optional ZZAP floors."""

    prices: dict[tuple[str, str], float] = {}
    if {"Производитель", "Артикул", "Цена"}.issubset(df_excel.columns):
        for row in df_excel.to_dict("records"):
            key = (
                _normalize_dedup_brand_key(row.get("Производитель")),
                _normalize_dedup_oem_key(row.get("Артикул")),
            )
            value = pd.to_numeric(row.get("Цена"), errors="coerce")
            if pd.notna(value):
                prices[key] = float(value)
    for alias in aliases:
        if alias.get("__manual_publication_rule"):
            continue
        source_key = (
            _normalize_dedup_brand_key(alias.get("brand")),
            _normalize_dedup_oem_key(alias.get("__source_oem") or ""),
        )
        if source_key in prices:
            alias["price"] = prices[source_key]


def _text_sanity_score(df: pd.DataFrame) -> float:
    """Насколько похож распознанный текст на настоящую кириллицу/латиницу.

    Разделитель колонок — ASCII-символ, поэтому любая однобайтная
    кодировка (cp1251, koi8-r, cp866, latin1) одинаково успешно режет
    файл на колонки, даже если сама кодировка выбрана неверно: колонки
    появятся, а в ячейках будет каша вида "Äàò÷çàäíõîäà" вместо
    "Датчик заднего хода". Разделитель тут не отличает верную кодировку
    от случайно подошедшей, поэтому дальше сверяем сам текст: буквы
    U+0080–U+024F вне кириллического диапазона — верный признак, что
    кириллицу прочитали не той кодировкой.
    """
    sample = " ".join(str(v) for v in df.head(50).to_numpy().flatten())[:5000]
    if not sample:
        return 0.0
    good = sum(
        1
        for ch in sample
        if ch.isascii() or "А" <= ch <= "я" or ch in "ЁёІіЇїЎў"
    )
    suspicious = sum(1 for ch in sample if "" <= ch <= "ɏ" and not ("А" <= ch <= "я"))
    return (good - suspicious * 2) / len(sample)


# Какую долю нечитаемых байт и битых строк терпим, не считая файл испорченным.
CSV_MAX_UNDEFINED_BYTE_SHARE = 0.001
CSV_MAX_SKIPPED_LINE_SHARE = 0.01


def _read_csv_line_by_line(
    file: bytes, encoding: str, sep: str, errors: str
) -> pd.DataFrame:
    """Читает CSV построчно, когда из-за кавычки pandas отвергает весь файл.

    Поставщик может прислать поле с незакрытой кавычкой. Такую строку режем
    по разделителю как есть, остальные разбираем обычными правилами CSV.
    """
    rows = []
    for line in re.split(r"\r\n|\n|\r", file.decode(encoding, errors)):
        if not line.strip():
            continue
        if line.count('"') % 2:
            rows.append(line.split(sep))
        else:
            rows.append(next(csv.reader([line], delimiter=sep)))
    if not rows:
        raise pd.errors.ParserError("empty file")

    width = Counter(len(row) for row in rows).most_common(1)[0][0]
    result = []
    for row in rows:
        # Лишние непустые поля сдвинули бы цену и остаток — строку не берём.
        if any(cell.strip() for cell in row[width:]):
            continue
        row = row[:width] + [""] * (width - len(row))
        result.append([cell if cell else np.nan for cell in row])

    skipped = len(rows) - len(result)
    if skipped > len(rows) * CSV_MAX_SKIPPED_LINE_SHARE:
        raise pd.errors.ParserError(f"too many broken lines: {skipped}")
    logger.warning(
        "CSV с битыми кавычками прочитан построчно: строк=%s пропущено=%s",
        len(result),
        skipped,
    )
    return pd.DataFrame(result)


def open_csv(file: bytes) -> pd.DataFrame:
    encodings = [
        "utf-8-sig",
        "utf-8",
        "cp1251",
        "windows-1251",
        "koi8-r",
        "cp866",
        "latin1",
    ]
    separators = [",", ";", "\t", "|"]
    best: tuple[float, pd.DataFrame, str, str] | None = None
    first_line = file.split(b"\n", 1)[0]
    header_sep = max(separators, key=lambda sep: first_line.count(sep.encode()))
    # 0x98 — единственный байт, не определённый в cp1251. Один такой символ
    # в названии не должен отдавать файл другой кодировке.
    mostly_cp1251 = (
        file.count(b"\x98") <= len(file) * CSV_MAX_UNDEFINED_BYTE_SHARE
    )
    for encoding in encodings:
        errors = "strict"
        if mostly_cp1251 and encoding in ("cp1251", "windows-1251"):
            errors = "replace"
        for sep in separators:
            try:
                try:
                    df = pd.read_csv(
                        BytesIO(file),
                        sep=sep,
                        engine="python",
                        header=None,
                        encoding=encoding,
                        encoding_errors=errors,
                    )
                except pd.errors.ParserError:
                    if sep != header_sep:
                        raise
                    df = _read_csv_line_by_line(file, encoding, sep, errors)
                if df.shape[1] > 1:
                    score = _text_sanity_score(df)
                    if best is None or score > best[0]:
                        best = (score, df, encoding, sep)
            except (UnicodeDecodeError, pd.errors.ParserError, csv.Error):
                continue
    if best is not None:
        _, df, encoding, sep = best
        logger.debug(
            "CSV detected with encoding=%s, separator=%s",
            encoding,
            sep,
        )
        return df
    raise HTTPException(status_code=400, detail="Invalid CSV file.")


def process_download_pricelist(file_extension: str, file_content: bytes) -> pd.DataFrame:
    """
    Функция принимает файл (архив или обычный файл) и возвращает DataFrame.
    Поддерживает форматы: zip, rar, xls, xlsx, csv.
    """
    try:
        # Разархивируем ZIP
        if file_extension in ["zip", "rar"]:
            logger.debug(f"File is an archive ({file_extension}), " f"attempting extraction...")
            file_extension, file_content = extract_first_file_from_archive(file_content)
            logger.debug(f"Extracted file extension: {file_extension}")

        if file_extension in ["xls", "xlsx"]:
            try:
                df = pd.read_excel(
                    BytesIO(file_content),
                    header=None,
                    engine="xlrd" if file_extension == "xls" else "openpyxl",
                )
            except Exception as e:
                logger.error(f"Error reading Excel file: {e}")
                raise HTTPException(status_code=400, detail="Invalid Excel file.")
        elif file_extension == "csv":
            try:
                df = open_csv(file_content)
            except Exception as e:
                logger.error(f"Error reading CSV file: {e}")
                raise HTTPException(status_code=400, detail="Invalid CSV file.")
        else:
            raise HTTPException(
                status_code=400,
                detail=f"Unsupported file type: {file_extension}",
            )
        return df
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Invalid format file:{e}")


def _collect_regulatory_rows(
    data_df,
    brand_col: Optional[int],
    oem_col: int,
    name_col: Optional[int],
    regulatory_cols: Optional[dict],
) -> list[dict]:
    """Строки с обязательными реквизитами из того же файла прайса.

    Собираются отдельно от цен и остатков и намеренно не подмешиваются
    в основной поток: приём прайса не должен зависеть от того, что
    поставщик написал в колонке сертификата.

    Без колонки бренда не работаем: позицию не с чем сопоставить, а
    угадывать бренд по артикулу значит приписать чужой сертификат.
    """
    if not regulatory_cols or brand_col is None:
        return []
    present = {
        field: index
        for field, index in regulatory_cols.items()
        if index is not None
    }
    if not present:
        return []

    def cell(row, index):
        if index is None or index not in data_df.columns:
            return None
        value = row.get(index)
        if value is None or (isinstance(value, float) and pd.isna(value)):
            return None
        text = str(value).strip()
        return text or None

    rows_by_key: dict[tuple[str, str], dict] = {}
    for _, row in data_df.iterrows():
        brand = cell(row, brand_col)
        article = cell(row, oem_col)
        if not brand or not article:
            continue
        regulatory = {
            "tnved_code": cell(row, present.get("tnved_code")),
            "okpd2_code": cell(row, present.get("okpd2_code")),
            "honest_sign": cell(row, present.get("honest_sign")),
            "eac_cert_number": cell(row, present.get("eac_cert_number")),
            "eac_cert_url": cell(row, present.get("eac_cert_url")),
        }
        # Настроенные, но пустые колонки встречаются почти во всём прайсе.
        # Не создаём для них сотни тысяч бесполезных словарей.
        if not any(regulatory.values()):
            continue
        key = (brand.casefold(), preprocess_oem_number(article))
        rows_by_key[key] = {
            "brand": brand,
            "article": article,
            "name": cell(row, name_col) or "",
            **regulatory,
        }
    return list(rows_by_key.values())


async def _apply_pricelist_regulatory(
    session: AsyncSession,
    rows: list[dict],
    *,
    provider=None,
) -> dict:
    """Записывает реквизиты, приехавшие вместе с прайсом.

    Отдельным шагом и под общим перехватом: приём прайса — основной путь
    всей системы, и сбой в реквизитах не должен ронять загрузку цен и
    остатков. Не получилось — прайс всё равно принят, а в журнале
    останется причина.
    """
    if not rows:
        return {"rows": 0}
    try:
        return await import_supplier_regulatory(
            session, rows, dry_run=False
        )
    except Exception as error:  # noqa: BLE001 — приём прайса важнее
        await session.rollback()
        logger.exception(
            "Реквизиты из прайса не записаны (provider_id=%s): %s",
            getattr(provider, "id", None),
            error,
        )
        return {"rows": len(rows), "failed": True}


def _prepare_pricelist_data(
    file_extension: str,
    file_content: bytes,
    start_row: int,
    oem_col: int,
    brand_col: Optional[int],
    name_col: Optional[int],
    multiplicity_col: Optional[int],
    qty_col: int,
    price_col: int,
    regulatory_cols: Optional[dict] = None,
):
    df = process_download_pricelist(file_extension=file_extension, file_content=file_content)
    data_df = df.iloc[start_row:]
    regulatory_rows = _collect_regulatory_rows(
        data_df, brand_col, oem_col, name_col, regulatory_cols
    )
    required_columns = {
        "oem_number": oem_col,
        "brand": brand_col,
        "name": name_col,
        "multiplicity": multiplicity_col,
        "quantity": qty_col,
        "price": price_col,
    }
    required_columns = {k: v for k, v in required_columns.items() if v is not None}

    data_df = data_df.loc[:, list(required_columns.values())]
    data_df.columns = list(required_columns.keys())

    total_rows = len(data_df)
    data_df.dropna(subset=["oem_number", "quantity", "price"], inplace=True)
    data_df["oem_number"] = (
        data_df["oem_number"].astype(str).str.strip().apply(preprocess_oem_number)
    )
    if "name" in data_df.columns:
        data_df["name"] = data_df["name"].astype(str).str.strip().apply(normalize_mixed_cyrillic)
    if "brand" in data_df.columns:
        data_df["brand"] = data_df["brand"].astype(str).str.strip()
    data_df["quantity"] = (
        data_df["quantity"]
        .astype(str)
        .str.replace(",", ".", regex=False)
        .str.replace(r"[^\d\.]", "", regex=True)
    )
    if "multiplicity" in data_df.columns:
        data_df["multiplicity"] = (
            data_df["multiplicity"]
            .astype(str)
            .str.replace(",", ".", regex=False)
            .str.replace(r"[^\d\.]", "", regex=True)
        )
    else:
        # Если колонка кратности не задана в конфигурации, используем 1.
        data_df["multiplicity"] = 1
    data_df["price"] = (
        data_df["price"]
        .astype(str)
        .str.replace(",", ".", regex=False)
        .str.replace(r"[^\d\.]", "", regex=True)
    )
    data_df["quantity"] = pd.to_numeric(data_df["quantity"], errors="coerce")
    data_df["multiplicity"] = pd.to_numeric(data_df["multiplicity"], errors="coerce")
    data_df.loc[data_df["multiplicity"] <= 0, "multiplicity"] = None
    data_df["multiplicity"] = data_df["multiplicity"].fillna(1).apply(int)
    data_df["price"] = pd.to_numeric(data_df["price"], errors="coerce")
    data_df.dropna(subset=["quantity", "price"], inplace=True)
    # Остаток в базе целочисленный (quantity integer NOT NULL), и раньше
    # дробное значение срывало всю загрузку: запись падала, прайс не
    # создавался, водяной знак письма не двигался — поставщик молча
    # выпадал из обновлений до тех пор, пока это не замечали руками.
    # Кунцево так простояло четыре с половиной месяца.
    #
    # Округляем и позицию сохраняем: единичные дробные остатки поставщики
    # присылают и в норме. Массовая дробность — признак того, что колонки
    # перепутаны, поэтому её считаем и выносим в статистику.
    quantity_rows = int(len(data_df))
    rounded_quantity_rows = int((data_df["quantity"] % 1 != 0).sum())
    data_df["quantity"] = data_df["quantity"].round().astype("int64")
    MAX_PRICE = 99999999.99
    before_count = len(data_df)
    data_df = data_df[data_df["price"] <= MAX_PRICE]
    after_count = len(data_df)
    logger.debug(
        f"Removed {before_count - after_count} " f"rows due to exceeding price {MAX_PRICE}"
    )
    data_df = data_df[data_df["price"] >= 0]
    clean_rows = len(data_df)

    autoparts_data = data_df.to_dict(orient="records")
    deduplicated_data = deduplicate_autoparts_data(autoparts_data)
    regulatory_by_key = {
        (
            str(row.get("brand") or "").strip().casefold(),
            preprocess_oem_number(str(row.get("article") or "")),
        ): row
        for row in regulatory_rows
    }
    for item in deduplicated_data:
        regulatory = regulatory_by_key.get(
            (
                str(item.get("brand") or "").strip().casefold(),
                preprocess_oem_number(str(item.get("oem_number") or "")),
            )
        )
        if regulatory is None:
            continue
        required, cert_number, cert_url = (
            _certificate_values_from_supplier_row(regulatory)
        )
        item["tnved_code"] = regulatory.get("tnved_code")
        item["okpd2_code"] = regulatory.get("okpd2_code")
        item["certification_required"] = required
        item["eac_cert_number"] = cert_number
        item["eac_cert_url"] = cert_url
    dedup_rows = len(deduplicated_data)
    del autoparts_data
    del data_df

    stats = {
        "rows_total": int(total_rows),
        "rows_clean": int(clean_rows),
        "rows_deduplicated": int(dedup_rows),
        "rows_removed": int(max(total_rows - clean_rows, 0)),
        "rows_dedup_removed": int(max(clean_rows - dedup_rows, 0)),
        "rows_regulatory": int(len(regulatory_rows)),
        "rows_quantity_rounded": rounded_quantity_rows,
        "quantity_rows_checked": quantity_rows,
        "quantity_rounded_share": (
            round(rounded_quantity_rows / quantity_rows, 4)
            if quantity_rows
            else 0.0
        ),
    }
    return deduplicated_data, stats, regulatory_rows


def _normalize_exclude_positions(exclude_positions):
    if not exclude_positions:
        return set()
    normalized = set()
    for item in exclude_positions:
        if not isinstance(item, dict):
            continue
        brand = str(item.get("brand", "")).strip().upper()
        oem = str(item.get("oem", "")).strip().upper()
        if brand and oem:
            normalized.add((brand, oem))
    return normalized


def canonical_provider_filter_brand(
    value: object,
    brand_aliases: dict[str, str] | None = None,
) -> str:
    """Normalize spelling and collapse a registered synonym family."""
    normalized = normalize_mixed_cyrillic(str(value or "")).casefold()
    normalized = re.sub(r"[^0-9a-zа-яё]+", "", normalized)
    return (brand_aliases or {}).get(normalized, normalized)


async def load_provider_filter_brand_aliases(
    session: AsyncSession,
) -> dict[str, str]:
    """Map every catalog brand spelling to one synonym-family key."""
    brands = (
        await session.execute(select(Brand.id, Brand.name, Brand.main_brand))
    ).all()
    relations = (
        await session.execute(
            select(brand_synonyms.c.brand_id, brand_synonyms.c.synonym_id)
        )
    ).all()
    names = {int(row.id): str(row.name or "") for row in brands}
    main_ids = {int(row.id) for row in brands if bool(row.main_brand)}
    adjacency: dict[int, set[int]] = {brand_id: set() for brand_id in names}
    for brand_id, synonym_id in relations:
        left = int(brand_id)
        right = int(synonym_id)
        adjacency.setdefault(left, set()).add(right)
        adjacency.setdefault(right, set()).add(left)

    aliases: dict[str, str] = {}
    visited: set[int] = set()
    for brand_id in names:
        if brand_id in visited:
            continue
        component: set[int] = set()
        pending = [brand_id]
        while pending:
            current = pending.pop()
            if current in component:
                continue
            component.add(current)
            pending.extend(adjacency.get(current, ()))
        visited.update(component)
        preferred = sorted(component & main_ids) or sorted(component)
        canonical_name = names.get(preferred[0], "")
        canonical_key = canonical_provider_filter_brand(canonical_name)
        for component_id in component:
            alias_key = canonical_provider_filter_brand(names.get(component_id, ""))
            if alias_key:
                aliases[alias_key] = canonical_key
    return aliases


def _normalize_excluded_brands(excluded_brands):
    return _normalize_brand_name_set(excluded_brands)


def _apply_provider_filters(
    items,
    provider_list_conf,
    *,
    brand_aliases: dict[str, str] | None = None,
):
    if not items:
        return items
    min_price = getattr(provider_list_conf, "min_price", None)
    max_price = getattr(provider_list_conf, "max_price", None)
    min_quantity = getattr(provider_list_conf, "min_quantity", None)
    max_quantity = getattr(provider_list_conf, "max_quantity", None)
    exclude_positions = {
        (canonical_provider_filter_brand(brand, brand_aliases), preprocess_oem_number(oem))
        for brand, oem in _normalize_exclude_positions(
            getattr(provider_list_conf, "exclude_positions", None)
        )
    }
    excluded_brands = {
        canonical_provider_filter_brand(value, brand_aliases)
        for value in getattr(provider_list_conf, "excluded_brands", []) or []
    }

    filtered = []
    removed = 0
    for item in items:
        price = float(item.get("price", 0))
        quantity = int(item.get("quantity", 0))
        brand = canonical_provider_filter_brand(item.get("brand", ""), brand_aliases)
        oem = preprocess_oem_number(str(item.get("oem_number", "")))

        if brand in excluded_brands:
            removed += 1
            continue

        if min_price is not None and price < min_price:
            removed += 1
            continue
        if max_price is not None and price > max_price:
            removed += 1
            continue
        if min_quantity is not None and quantity < min_quantity:
            removed += 1
            continue
        if max_quantity is not None and quantity > max_quantity:
            removed += 1
            continue
        if exclude_positions and (brand, oem) in exclude_positions:
            removed += 1
            continue

        filtered.append(item)

    if removed:
        logger.debug(f"Removed {removed} items by provider filters")
    return filtered


def apply_provider_filters_to_dataframe(
    df: pd.DataFrame,
    provider_list_conf: ProviderPriceListConfig | None,
    *,
    brand_aliases: dict[str, str] | None = None,
) -> pd.DataFrame:
    """Apply current provider rules to an already imported price snapshot.

    Configuration changes must affect customer exports and order allocation
    immediately, without waiting for the supplier to send the next file.
    """
    if df.empty or provider_list_conf is None:
        return df
    filtered = _apply_provider_filters(
        df.to_dict(orient="records"),
        provider_list_conf,
        brand_aliases=brand_aliases,
    )
    if not filtered:
        return df.iloc[0:0].copy()
    return pd.DataFrame.from_records(filtered, columns=df.columns)


def parse_exclude_positions_file(file_extension, file_content):
    buffer = BytesIO(file_content)
    ext = file_extension.lower()
    if ext in ("xlsx", "xls"):
        df = pd.read_excel(buffer, header=None, dtype=str)
    elif ext in ("csv", "txt"):
        df = pd.read_csv(buffer, header=None, dtype=str)
    else:
        raise ValueError("Unsupported file extension")

    df = df.dropna(how="all")
    items = []
    for _, row in df.iterrows():
        brand = str(row.iloc[0]).strip() if len(row) > 0 else ""
        oem = str(row.iloc[1]).strip() if len(row) > 1 else ""
        if not brand or not oem:
            continue
        items.append({"brand": brand, "oem": oem})
    return items


async def process_provider_pricelist(
    provider: Provider,
    file_content: bytes,
    file_extension: str,
    provider_list_conf: ProviderPriceListConfig,
    use_stored_params: bool,
    start_row: Optional[int],
    oem_col: Optional[int],
    brand_col: Optional[int],
    name_col: Optional[int],
    multiplicity_col: Optional[int],
    qty_col: Optional[int],
    price_col: Optional[int],
    session: AsyncSession,
    return_stats: bool = False,
    include_autoparts_response: bool = True,
    enforce_anomaly_guard: bool = True,
    source_filename: str | None = None,
):
    logger.debug(
        f"Зашли в process_provider_pricelist "
        f"provider name = {provider.name} "
        f"file_extension = {file_extension} "
        f"use_stored_params = {use_stored_params}"
    )
    if not provider_list_conf:
        raise HTTPException(status_code=404, detail="Configuration not transferred")

    if session.get_bind().dialect.name == "postgresql":
        lock_key = 4_450_000_000 + int(provider_list_conf.id)
        lock_acquired = (
            await session.execute(
                text("SELECT pg_try_advisory_xact_lock(:lock_key)"),
                {"lock_key": lock_key},
            )
        ).scalar_one()
        if not lock_acquired:
            raise HTTPException(
                status_code=409,
                detail=(
                    "Этот прайс уже обрабатывается. Дождитесь завершения "
                    "текущей загрузки и не запускайте её повторно."
                ),
            )

    if use_stored_params:
        start_row = provider_list_conf.start_row
        oem_col = provider_list_conf.oem_col
        brand_col = provider_list_conf.brand_col
        name_col = provider_list_conf.name_col
        multiplicity_col = provider_list_conf.multiplicity_col
        qty_col = provider_list_conf.qty_col
        price_col = provider_list_conf.price_col
    else:
        if None in (start_row, oem_col, qty_col, price_col):
            raise HTTPException(status_code=400, detail="Missing required parameters.")

    # Указатели на колонки реквизитов берём только из конфигурации: при
    # ручной загрузке с произвольными номерами колонок их не передают.
    regulatory_cols = {
        "tnved_code": provider_list_conf.tnved_col,
        "okpd2_code": provider_list_conf.okpd2_col,
        "honest_sign": provider_list_conf.honest_sign_col,
        "eac_cert_number": provider_list_conf.eac_cert_col,
        "eac_cert_url": provider_list_conf.eac_cert_url_col,
    }

    try:
        deduplicated_data, stats, regulatory_rows = await asyncio.to_thread(
            _prepare_pricelist_data,
            file_extension,
            file_content,
            start_row,
            oem_col,
            brand_col,
            name_col,
            multiplicity_col,
            qty_col,
            price_col,
            regulatory_cols,
        )
    except KeyError as e:
        raise HTTPException(status_code=422, detail=f"Invalid column indices provided: {e}")
    except Exception as e:
        logger.error(f"Error during data cleaning: {e}")
        raise HTTPException(status_code=400, detail="Error during data cleaning.")

    provider_filter_brand_aliases = await load_provider_filter_brand_aliases(session)
    deduplicated_data = _apply_provider_filters(
        deduplicated_data,
        provider_list_conf,
        brand_aliases=provider_filter_brand_aliases,
    )
    stats["rows_after_filters"] = int(len(deduplicated_data))
    logger.info(
        "Prepared provider pricelist payload: provider_id=%s "
        "config_id=%s rows_total=%s rows_clean=%s "
        "rows_deduplicated=%s rows_removed=%s "
        "rows_dedup_removed=%s rows_after_filters=%s",
        provider.id,
        provider_list_conf.id,
        stats.get("rows_total"),
        stats.get("rows_clean"),
        stats.get("rows_deduplicated"),
        stats.get("rows_removed"),
        stats.get("rows_dedup_removed"),
        stats.get("rows_after_filters"),
    )

    if enforce_anomaly_guard:
        anomaly = await guard_automatic_provider_pricelist(
            session=session,
            provider=provider,
            provider_config=provider_list_conf,
            items=deduplicated_data,
            source_filename=source_filename,
            file_content=file_content,
            file_extension=file_extension,
            parse_stats=stats,
        )
        if anomaly.blocked:
            raise HTTPException(
                status_code=409,
                detail=(
                    "Подозрительное обновление прайса заблокировано. "
                    "Администратору отправлено предупреждение. После проверки "
                    "файл можно принять через ручную загрузку."
                ),
            )

    pricelist_in = PriceListCreate(
        provider_id=provider.id,
        provider_config_id=provider_list_conf.id,
        autoparts=[],
    )

    # Передаём строки прайса обычными dict-ами: построение и валидация
    # десятков тысяч вложенных pydantic-моделей с последующим model_dump()
    # занимали десятки секунд CPU прямо в event loop.
    autoparts_payload: list[dict] = []
    for item in deduplicated_data:
        try:
            autoparts_payload.append(
                {
                    "autopart": {
                        "oem_number": item["oem_number"],
                        "brand": item.get("brand"),
                        "name": item.get("name"),
                    },
                    "quantity": int(item["quantity"]),
                    "price": float(item["price"]),
                    "multiplicity": int(item.get("multiplicity") or 1),
                    "tnved_code": item.get("tnved_code"),
                    "okpd2_code": item.get("okpd2_code"),
                    "certification_required": item.get(
                        "certification_required"
                    ),
                    "eac_cert_number": item.get("eac_cert_number"),
                    "eac_cert_url": item.get("eac_cert_url"),
                }
            )
        except KeyError as ke:
            logger.error(f"Missing key in item: {ke}")
            raise HTTPException(status_code=400, detail=f"Missing key in item: {ke}")

    # Create the price list
    try:
        pricelist = await crud_pricelist.create(
            obj_in=pricelist_in,
            session=session,
            include_autoparts_response=include_autoparts_response,
            autoparts_payload=autoparts_payload,
        )
        await handle_provider_pricelist_watch(
            session=session,
            provider=provider,
            provider_config=provider_list_conf,
            pricelist_id=pricelist.id,
            items=deduplicated_data,
        )
        # Получили Pydantic-ответ с .id
        created_id = pricelist.id
        # А теперь достаём полноценный ORM-объект (со всеми relationships)
        pl_orm = await crud_pricelist.get(session=session, obj_id=created_id)

        await analyze_new_pricelist(pl_orm, session=session)
        stats["regulatory"] = await _apply_pricelist_regulatory(
            session, regulatory_rows, provider=provider
        )
        if return_stats:
            return pricelist, stats
        return pricelist
    except HTTPException as e:
        raise e
    except Exception as e:
        logger.exception(f"Unexpected error occurred while creating PriceList: {e}")
        raise HTTPException(
            status_code=500,
            detail="Unexpected error during PriceList creation",
        )


def starts_with_any(s, prefixes):
    return any(s.startswith(pref) for pref in prefixes)


def contains_any(s, substrings):
    return any(sub in s for sub in substrings)


def is_chery_haval_gw(oem_original):
    return (
        oem_original[:2] in INDICATOR_CHERY_GW_FIRST_TWO
        or oem_original[:3] in INDICATOR_CHERY_GW_FIRST_THREE
        or oem_original in INDICATOR_CHERY_GW_FULL
    )


def is_faw(oem_original):
    # FAW
    # Условие для определения FAW:
    # - начинается на один из INDICATOR_FAW_PREFIXES или
    # - попадает в FAW_OEM или
    # - содержит любой из INDICATOR_FAW_OTHER_PATTERNS
    return (
        starts_with_any(oem_original, INDICATOR_FAW_PREFIXES)
        or oem_original in FAW_OEM
        or contains_any(oem_original, INDICATOR_FAW_OTHER_PATTERNS)
    )


def is_dongfeng(oem_original):
    return oem_original in INDICATOR_DONGFENG_FULL


def is_haima(oem_original):
    return oem_original in INDICATOR_HAIMA_FULL


def is_lifan_simple(oem_original):
    # Простое условие для Лифан по одному из критериев
    # Второй критерий для LIFAN: Если длина 8 и
    # первые 3 символа в INDICATOR_LIFAN_FIRST_THREE_2
    return len(oem_original) == 8 and oem_original[:3] in INDICATOR_LIFAN_FIRST_THREE_2


def is_changan(oem_original):
    return (
        oem_original[:3] in INDICATOR_CHANGAN_FIRST_THREE
        or (len(oem_original) == 15 and oem_original[:4] in INDICATOR_CHANGAN_FIRST_FOUR)
        or (len(oem_original) == 8 and oem_original[:2] in INDICATOR_CHANGAN_FIRST_TWO)
        or (len(oem_original) == 14 and oem_original[:7] in INDICATOR_CHANGAN_FIRST_SEVEN)
        or (len(oem_original) == 10 and oem_original[-3:] in INDICATOR_CHANGAN_END_THREE)
    )


def is_chery(oem_original):
    # CHERY Определяется сложными условиями
    # Разбиваем на несколько отдельных проверок:
    cond1 = oem_original[:3] in INDICATOR_CHERY_FIRST_THREE and len(oem_original) > 8
    cond2 = oem_original in INDICATOR_CHERY_FULL
    cond3 = len(oem_original) >= 11 and oem_original[9:11] in INDICATOR_CHERY_10_11_POSITION
    cond4 = (
        len(oem_original) == 10
        and oem_original[:3] in INDICATOR_CHERY_FIRST_THREE_LEN_10
        and oem_original[7:] not in INDICATOR_HAVAL
    )
    return cond1 or cond2 or cond3 or cond4


def is_lifan(oem_original):
    # LIFAN Определяется набором сложных условий
    cond1 = (
        len(oem_original) == 8
        and (oem_original not in INDICATOR_LIFAN_WHISOUT)
        and (oem_original[-1] not in INDICATOR_END_IS_NOT_LIFAN)
        and (oem_original[:1] not in INDICATOR_LIFAN_WHISOUT_FIRST)
    )
    cond2 = len(oem_original) == 10 and oem_original[-2:] in INDICATOR_LIFAN_END_TWO
    cond3 = len(oem_original) == 10 and oem_original[-3:] in INDICATOR_LIFAN_END_THREE
    cond4 = (
        len(oem_original) == 7 and oem_original[:3] in INDICATOR_LIFAN_LEN_SEVEN
    )  # Исправлено [:2] на [:3]
    cond5 = len(oem_original) == 9 and oem_original[:4] in INDICATOR_LIFAN_LEN_NINE
    cond6 = oem_original[:3] in INDICATOR_LIFAN_FIRST_THREE
    cond7 = len(oem_original) == 12 and oem_original[-5:] in INDICATOR_LIFAN_END_FIVE
    cond8 = len(oem_original) == 11 and oem_original[-4:] in INDICATOR_LIFAN_END_FOUR
    cond9 = len(oem_original) == 13 and oem_original[-5:] in INDICATOR_LIFAN_END_FIVE
    cond10 = (
        len(oem_original) == 10 and oem_original[:3] in INDICATOR_LIFAN_LEN_TEN
    )  # Исправил на [:3] для единообразия,
    # хотя можно [:2], но в списке по 3 символа.
    return cond1 or cond2 or cond3 or cond4 or cond5 or cond6 or cond7 or cond8 or cond9 or cond10


def is_byd(oem_original):
    cond1 = oem_original[:3] in INDICATOR_BYD_FIRST_THREE and len(oem_original) != 11
    cond2 = oem_original in INDICATOR_BYD
    cond3 = oem_original[:5] in INDICATOR_BYD_FIRST_FIVE and len(oem_original) == 10
    return cond1 or cond2 or cond3


def is_geely(oem_original):
    cond1 = oem_original[:3] in INDICATOR_GEELY_FIRST_THREE
    cond2 = (
        len(oem_original) == 10 and oem_original.isdigit() and (oem_original not in GEELY_NOT_OEM)
    )
    cond3 = (len(oem_original) in [11, 12, 13]) and oem_original.isdigit()
    cond4 = len(oem_original) == 11 and oem_original[:2] in INDICATOR_GEELY_FIRST_TWO
    return cond1 or cond2 or cond3 or cond4


def is_jac(oem_original):
    return oem_original in INDICATOR_JAC


def is_foton(oem_original):
    return oem_original in INDICATOR_FOTON


def is_brilliance(oem_original):
    return oem_original in BRILLIANCE_OEM


def is_cummins(oem_original):
    return oem_original in CUMMINS_OEM


def assign_brand(oem_original):
    # 1. CHERY & HAVAL GW
    if is_chery_haval_gw(oem_original):
        return ["CHERY", "HAVAL"]

    # 2. FAW
    if is_faw(oem_original):
        return ["FAW"]

    # 3. DONGFENG
    if is_dongfeng(oem_original):
        return ["DONGFENG"]

    # 4. HAIMA
    if is_haima(oem_original):
        return ["HAIMA"]

    # 5. Часть логики LIFAN (простое правило)
    if is_lifan_simple(oem_original):
        return ["LIFAN"]

    # 6. CHANGAN
    if is_changan(oem_original):
        return ["CHANGAN"]

    # 7. CHERY
    if is_chery(oem_original):
        return ["CHERY"]

    # 8. LIFAN
    if is_lifan(oem_original):
        return ["LIFAN"]

    # 9. BYD
    if is_byd(oem_original):
        return ["BYD"]

    # 10. GEELY
    if is_geely(oem_original):
        return ["GEELY"]

    # 11. JAC
    if is_jac(oem_original):
        return ["JAC"]

    # 12. FOTON
    if is_foton(oem_original):
        return ["FOTON"]

    # 13. BRILLIANCE
    if is_brilliance(oem_original):
        return ["BRILLIANCE"]

    # 14. CUMMINS
    if is_cummins(oem_original):
        return ["CUMMINS"]

    # 15. Если ни одно условие не выполнилось - HAVAL
    return ["HAVAL"]


# def assign_brand(oem_original):
#
#     if oem_original[:2] in (
#             INDICATOR_CHERY_GW_FIRST_TWO
#     ) or oem_original[:3] in (
#         INDICATOR_CHERY_GW_FIRST_THREE
#     ) or oem_original in (
#         INDICATOR_CHERY_GW_FULL
#     ):
#         return ['CHERY', 'HAVAL']
#     elif any(
#             oem_original.startswith(
#                 prefix
#             ) for prefix in INDICATOR_FAW_PREFIXES
#     ) or (
#             oem_original in FAW_OEM
#     ):
#         return ['FAW']
#     elif any(
#             pattern in oem_original
#             for pattern in INDICATOR_FAW_OTHER_PATTERNS
#     ):
#         return ['FAW']
#     elif oem_original in INDICATOR_DONGFENG_FULL:
#         return ['DONGFENG']
#     elif oem_original in INDICATOR_HAIMA_FULL:
#         return ['HAIMA']
#     elif (
#     len(oem_original) == 8 and oem_original[:3]
#     in INDICATOR_LIFAN_FIRST_THREE_2
#     ):
#         return ['LIFAN']
#     elif (oem_original[:3] in INDICATOR_CHANGAN_FIRST_THREE) or (
#         len(
#             oem_original
#         ) == 15 and oem_original[:4] in INDICATOR_CHANGAN_FIRST_FOUR
#     ) or (
#             len(
#             oem_original
#             ) == 8 and oem_original[:2] in INDICATOR_CHANGAN_FIRST_TWO
#     ) or (
#             len(
#                 oem_original
#             ) == 14 and oem_original[:7] in INDICATOR_CHANGAN_FIRST_SEVEN
#     ) or (
#         len(oem_original) == 10 and oem_original[-3:]
#         in INDICATOR_CHANGAN_END_THREE
#     ):
#         return ['CHANGAN']
#     elif oem_original[:3] in (
#             INDICATOR_CHERY_FIRST_THREE
#     ) and len(oem_original) > 8 or oem_original in (
#         INDICATOR_CHERY_FULL
#     ) or (
#         len(
#             oem_original
#         ) >= 11 and oem_original[9:11] in INDICATOR_CHERY_10_11_POSITION
#     ) or (
#         len(
#             oem_original
#         ) == 10 and oem_original[:3]
#         in INDICATOR_CHERY_FIRST_THREE_LEN_10
#         and oem_original[7:] not in INDICATOR_HAVAL
#     ):
#         return ['CHERY']
#     elif (
#             len(oem_original) == 8 and (oem_original not in (
#         INDICATOR_LIFAN_WHISOUT
#     ) and oem_original[-1] not in INDICATOR_END_IS_NOT_LIFAN
#     ) and (oem_original[:1] not in INDICATOR_LIFAN_WHISOUT_FIRST)
#     ) or (len(oem_original) == 10 and oem_original[-2:] in (
#             INDICATOR_LIFAN_END_TWO
#     )) or (len(oem_original) == 10 and oem_original[-3:] in (
#             INDICATOR_LIFAN_END_THREE
#     )) or (len(oem_original) == 7 and oem_original[:2] in (
#             INDICATOR_LIFAN_LEN_SEVEN
#     )) or (len(oem_original) == 9 and oem_original[:4] in (
#             INDICATOR_LIFAN_LEN_NINE
#     )) or (oem_original[:3] in INDICATOR_LIFAN_FIRST_THREE
#     ) or (len(oem_original) == 12 and oem_original[-5:] in (
#             INDICATOR_LIFAN_END_FIVE
#     )) or (len(oem_original) == 11 and oem_original[-4:] in
#            INDICATOR_LIFAN_END_FOUR
#     ) or (len(oem_original) == 13 and oem_original[-5:] in
#           INDICATOR_LIFAN_END_FIVE
#     ) or (
#         len(oem_original) == 10 and oem_original[:2]
#         in INDICATOR_LIFAN_LEN_TEN
#     ):
#         return ['LIFAN']
#     elif (
#             oem_original[:3]
#             in INDICATOR_BYD_FIRST_THREE and len(oem_original) != 11
#     ) or (
#             oem_original in INDICATOR_BYD
#     ) or (
#             oem_original[:5]
#             in INDICATOR_BYD_FIRST_FIVE and len(oem_original) == 10
#     ):
#         return ['BYD']
#     elif oem_original[:3] in (
#             INDICATOR_GEELY_FIRST_THREE
#     ) or (len(oem_original) == 10
#     and oem_original.isdigit()
#     and (oem_original not in GEELY_NOT_OEM)) or (
#             (len(oem_original) == 12
#             or len(oem_original) == 11
#             or len(oem_original) == 13)
#             and oem_original.isdigit()
#     ) or (len(oem_original) == 11
#     and oem_original[:2] in INDICATOR_GEELY_FIRST_TWO):
#         return ['GEELY']
#     elif oem_original in INDICATOR_JAC:
#         return ['JAC']
#     elif oem_original in INDICATOR_FOTON:
#         return ['FOTON']
#     elif oem_original in BRILLIANCE_OEM:
#         return ['BRILLIANCE']
#     elif oem_original in CUMMINS_OEM:
#         return ['CUMMINS']
#     else:
#         return ['HAVAL']


async def add_origin_brand_from_dz(
    price_zzap: pd.DataFrame,
    session: AsyncSession,
    *,
    label_products: bool = True,
) -> pd.DataFrame:
    # Создаем копию DataFrame для предотвращения изменения оригинала
    price_zzap = price_zzap.copy()

    # Добавляем префикс 'Оригинал ' к названию для оригинальных брендов
    mask_original = price_zzap["Производитель"].isin(ORIGINAL_BRANDS)
    if label_products:
        price_zzap.loc[mask_original, "Наименование"] = (
            ">>Оригинал<< " + price_zzap.loc[mask_original, "Наименование"]
        )

    # Обработка записей с брендом 'DRAGONZAP'
    dz_items = price_zzap.loc[price_zzap["Производитель"] == "DRAGONZAP"].copy()

    # Добавляем префикс 'Неоригинал ' к названию для новых брендов
    if label_products:
        dz_items["Наименование"] = ">>Неоригинал<< " + dz_items["Наименование"]
    dz_items["Артикул"] = dz_items["Артикул"].apply(lambda x: x[2:] if "DZ" in x else x)

    # Применяем функцию assign_brand для получения новых брендов
    dz_items["assigned_brands"] = dz_items["Артикул"].apply(assign_brand)

    # Разворачиваем список брендов в отдельные строки
    dz_items = dz_items.explode("assigned_brands")

    # Обновляем поле 'brand' с новым брендом
    dz_items["Производитель"] = dz_items["assigned_brands"]

    # Удаляем временное поле 'assigned_brands'
    dz_items = dz_items.drop(columns=["assigned_brands"])

    # Получаем уникальные названия новых брендов
    # new_brands = dz_items['Brand'].unique().tolist()
    #
    # # Получаем записи брендов из базы данных
    # brand_records = await brand_crud.get_brands_by_names(new_brands, session)
    #
    # # Создаем словарь соответствия названий брендов и их ID
    # brand_id_map = {brand.name: brand.id for brand in brand_records}
    #
    # # Присваиваем brand_id новым записям
    # dz_items['brand_id'] = dz_items['Brand'].map(brand_id_map)
    #
    # # Проверяем, есть ли бренды без brand_id
    # missing_brands = dz_items[dz_items['brand_id'].isna()]['brand'].unique()
    # if len(missing_brands) > 0:
    #     logger.warning(f"Missing brand_id for brands: {missing_brands}")

    # # Automatically create missing brands
    # await create_missing_brands(missing_brands, session)

    # # Fetch brand records again
    # brand_records = await brand_crud.get_brands_by_names(new_brands, session)
    # brand_id_map = {brand.name: brand.id for brand in brand_records}
    #
    # # Update brand_id for dz_items
    # dz_items['brand_id'] = dz_items['brand'].map(brand_id_map)

    # Объединяем оригинальный DataFrame с новыми записями
    price_zzap = pd.concat([price_zzap, dz_items], ignore_index=True)

    return price_zzap


def expand_dz_brands(df: pd.DataFrame) -> pd.DataFrame:
    """
    Expand DRAGONZAP positions into separate rows per assigned brand,
    WITHOUT adding any label prefixes to names.

    Works on the EXCEL DataFrame format (columns: 'Производитель', 'Артикул').
    Must be called AFTER prepare_excel_data() —
    same stage as add_origin_brand_from_dz.

    Logic:
    - Positions with Производитель == 'DRAGONZAP':
        * Strip leading 'DZ' prefix from oem_number
        * Determine target brand(s) via assign_brand()
        * Explode into one row per assigned brand
    - All other positions pass through unchanged.
    """
    required_columns = {"Производитель", "Артикул"}
    if not required_columns.issubset(df.columns):
        logger.warning(
            "DZ_EXPAND_BRANDS skipped: required columns are missing; columns=%s rows=%s",
            list(df.columns),
            len(df),
        )
        return df.copy()

    df = df.copy()

    mask_dz = df["Производитель"].fillna("").astype(str).str.upper() == "DRAGONZAP"
    dz_items = df.loc[mask_dz].copy()

    if not dz_items.empty:
        # Strip 'DZ' prefix from OEM number
        dz_items["Артикул"] = dz_items["Артикул"].apply(
            lambda x: (x[2:] if isinstance(x, str) and x.upper().startswith("DZ") else x)
        )
        # Determine brand(s) per OEM
        dz_items["assigned_brands"] = dz_items["Артикул"].apply(assign_brand)
        # One row per assigned brand
        dz_items = dz_items.explode("assigned_brands")
        dz_items["Производитель"] = dz_items["assigned_brands"]
        dz_items = dz_items.drop(columns=["assigned_brands"])

    # Replace DRAGONZAP rows with expanded brand rows
    df_result = pd.concat([df[~mask_dz], dz_items], ignore_index=True)
    return df_result


def _pricelist_payload_fingerprint(
    to_email, subject, body, attachment_bytes
) -> str:
    digest = hashlib.sha256()
    for part in (to_email, subject, body):
        digest.update(str(part or "").encode("utf-8"))
        digest.update(b"\0")
    digest.update(attachment_bytes or b"")
    return digest.hexdigest()[:16]


def _short_send_error(text: str | None) -> str | None:
    """Суть отказа почтового сервера без служебных деталей подключения."""
    if not text:
        return None
    match = re.search(r"\((\d{3}),\s*b?['\"]([^'\"]+)['\"]\)", text)
    if match:
        return f"сервер ответил {match.group(1)}: {match.group(2)}"
    return text.strip().splitlines()[-1][:300]


async def _last_pricelist_send_error(
    session: AsyncSession, customer_pricelist_id: int | None
) -> str | None:
    """Причина последнего отказа при отправке этого прайса (из журнала писем)."""
    if customer_pricelist_id is None:
        return None
    try:
        from dz_fastapi.models.email_send_log import EmailSendLog

        text = (
            await session.execute(
                select(EmailSendLog.last_error)
                .where(
                    EmailSendLog.source == "pricelist",
                    EmailSendLog.source_id == int(customer_pricelist_id),
                    EmailSendLog.status == "failed",
                )
                .order_by(EmailSendLog.id.desc())
                .limit(1)
            )
        ).scalar_one_or_none()
    except Exception:  # noqa: BLE001 - причина нужна для текста, не для логики
        return None
    return _short_send_error(text)


async def send_pricelist(
    session: AsyncSession,
    df_excel: pd.DataFrame | None,
    customer: Customer,
    config: CustomerPriceListConfig,
    to_emails: Optional[List[str]],
    subject: str,
    body: str,
    attachment_filename: str | None = None,
    attachment_bytes: bytes | None = None,
    attachment_local_path: str | None = None,
    attachment_content_type: str | None = None,
    customer_pricelist_id: int | None = None,
) -> str:
    if getattr(config, "emex_price_list_code", None):
        from dz_fastapi.services.emex import publish_pricelist

        return await publish_pricelist(session, config, customer_pricelist_id)
    logger.debug("Build customer pricelist attachment")
    to_email = None
    if to_emails:
        to_email = ",".join([email for email in to_emails if email])
    if not to_email:
        to_email = customer.email_outgoing_price
    if not to_email:
        raise ValueError(
            "Не указан получатель прайс-листа: заполните получателей "
            "в конфигурации или email для исходящего прайса в карточке клиента"
        )
    subject = subject
    body = body

    # CPU-тяжёлая генерация файла — в отдельном потоке, чтобы не
    # блокировать event loop (а с ним и все остальные запросы) на минуты.
    if attachment_bytes is None:
        if df_excel is None:
            raise ValueError("df_excel or attachment_bytes is required")
        attachment_bytes = await asyncio.to_thread(
            _build_customer_pricelist_attachment_bytes,
            df_excel,
            config,
        )
    attachment_filename = attachment_filename or _build_customer_pricelist_attachment_filename(
        config
    )

    # Resolve all explicitly selected senders. The generated attachment is
    # shared; only the delivery operation is repeated per mailbox.
    logger.debug("Send the email asynchronously")
    loop = asyncio.get_running_loop()
    accounts = await _get_pricelist_out_accounts(session, config)
    delivery_accounts: list[Any | None] = accounts or [None]
    smtp_via_relay = bool(
        _customer_pricelist_setting(config, "SMTP_VIA_RELAY", True)
    )
    relay_accounts = [
        account
        for account in delivery_accounts
        if account is not None
        and get_outbound_email_transport(account) == "smtp"
        and smtp_via_relay
        and getattr(account, "smtp_via_relay", True) is not False
    ]
    relay_account_ids = {id(account) for account in relay_accounts}
    direct_accounts = [
        account for account in delivery_accounts if id(account) not in relay_account_ids
    ]

    relay_recipients: list[str] = []
    seen_recipients: set[str] = set()
    for value in to_emails or [to_email]:
        for raw_recipient in re.split(r"[;,]", str(value or "")):
            recipient = raw_recipient.strip()
            recipient_key = recipient.casefold()
            if recipient and recipient_key not in seen_recipients:
                seen_recipients.add(recipient_key)
                relay_recipients.append(recipient)
    if not relay_recipients:
        raise RuntimeError("Для отправки прайс-листа не заданы получатели")
    if relay_accounts and (not attachment_local_path or customer_pricelist_id is None):
        raise RuntimeError(
            "Для отправки прайс-листа через внешний релей "
            "не сохранён файл или идентификатор прайса"
        )

    # Direct transports run first. If one fails, relay messages have not yet
    # been queued, which avoids a misleading partly queued state.
    for account in direct_accounts:
        kwargs = {}
        if account:
            logger.info(
                "Using configured outgoing email account for pricelist send: "
                "config=%s account_id=%s email=%s %s",
                config.id,
                account.id,
                account.email,
                describe_email_delivery(account),
            )
            kwargs = build_email_delivery_kwargs(account)
        else:
            logger.info(
                "Using ENV email settings for pricelist send: config=%s "
                "transport=%s host=%s port=%s user=%s",
                config.id,
                EMAIL_TRANSPORT,
                SMTP_SERVER,
                SMTP_PORT,
                EMAIL_NAME,
            )
        sender_key = str(getattr(account, "id", None) or "env")
        payload_fingerprint = _pricelist_payload_fingerprint(
            to_email, subject, body, attachment_bytes
        )
        try:
            sent = await loop.run_in_executor(
                None,
                partial(
                    send_email_with_attachment,
                    to_email=to_email,
                    subject=subject,
                    body=body,
                    attachment_bytes=attachment_bytes,
                    attachment_filename=attachment_filename,
                    log_source="pricelist",
                    log_source_id=(
                        int(customer_pricelist_id)
                        if customer_pricelist_id is not None
                        else None
                    ),
                    # Несколько адресов: при неудаче ниже письмо уйдёт каждому
                    # отдельно, общий повтор продублировал бы рассылку.
                    auto_retry=len(relay_recipients) <= 1,
                    # Resend помнит ключ 24 часа и отвечает 409, если с тем же
                    # ключом пришло другое тело (другие получатели, тема или
                    # файл после перегенерации). Поэтому в ключ входит отпечаток
                    # содержимого: тот же запрос по-прежнему не продублируется.
                    resend_idempotency_key=(
                        f"customer-pricelist/{customer_pricelist_id}"
                        f"/sender/{sender_key}"
                        f"/{payload_fingerprint}"
                        if customer_pricelist_id is not None
                        else None
                    ),
                    **kwargs,
                ),
            )
        except Exception as exc:
            if customer_pricelist_id is not None:
                await record_customer_pricelist_delivery_channel(
                    session,
                    customer_pricelist_id=int(customer_pricelist_id),
                    kind="direct",
                    status="failed",
                    from_email=(account.email if account else EMAIL_NAME),
                    transport=(
                        get_outbound_email_transport(account)
                        if account
                        else EMAIL_TRANSPORT
                    ),
                    account_id=(getattr(account, "id", None) if account else None),
                    recipients=relay_recipients,
                    error=str(exc),
                )
            raise
        rejected_recipients: list[str] = []
        if not sent and len(relay_recipients) > 1:
            # Один недоставляемый адрес (опечатка, адрес из стоп-листа
            # почтового сервера) не должен лишать прайса остальных
            # получателей: пробуем адреса по одному и находим виновника.
            delivered_to: list[str] = []
            for recipient in relay_recipients:
                single_fingerprint = _pricelist_payload_fingerprint(
                    recipient, subject, body, attachment_bytes
                )
                try:
                    one_sent = await loop.run_in_executor(
                        None,
                        partial(
                            send_email_with_attachment,
                            to_email=recipient,
                            subject=subject,
                            body=body,
                            attachment_bytes=attachment_bytes,
                            attachment_filename=attachment_filename,
                            log_source="pricelist",
                            log_source_id=(
                                int(customer_pricelist_id)
                                if customer_pricelist_id is not None
                                else None
                            ),
                            resend_idempotency_key=(
                                f"customer-pricelist/{customer_pricelist_id}"
                                f"/sender/{sender_key}/single"
                                f"/{single_fingerprint}"
                                if customer_pricelist_id is not None
                                else None
                            ),
                            **kwargs,
                        ),
                    )
                except Exception as exc:
                    logger.error(
                        "Pricelist send to single recipient %s failed: %s",
                        recipient,
                        exc,
                    )
                    one_sent = False
                (delivered_to if one_sent else rejected_recipients).append(recipient)
            sent = bool(delivered_to)
            if sent and rejected_recipients:
                rejected_text = ", ".join(rejected_recipients)
                logger.warning(
                    "Customer pricelist delivered partially: config=%s "
                    "customer=%s rejected=%s",
                    config.id,
                    customer.id,
                    rejected_text,
                )
                try:
                    await create_admin_notifications(
                        session,
                        title="Прайс отправлен не всем получателям",
                        message=(
                            f"Клиент {customer.name}, конфигурация "
                            f"#{config.id}. Почтовый сервер отклонил адреса: "
                            f"{rejected_text}. Проверьте их в настройке "
                            "прайса клиента."
                        ),
                        level=AppNotificationLevel.WARNING,
                        link="/admin/settings",
                        commit=False,
                    )
                except Exception as notify_exc:
                    logger.error(
                        "Failed to create rejected recipients notification: %s",
                        notify_exc,
                    )
        fallback_error: str | None = None
        used_fallback = False
        if not sent:
            # Основной канал не справился ни со всеми адресами сразу, ни с каждым
            # по отдельности: последняя попытка через резервный канал (Resend).
            fallback_delivered: list[str] = []
            fallback_errors: list[str] = []
            for recipient in relay_recipients:
                ok, error = await loop.run_in_executor(
                    None,
                    partial(
                        send_via_resend_fallback,
                        recipient,
                        subject,
                        body,
                        attachment_bytes,
                        attachment_filename,
                    ),
                )
                if ok:
                    fallback_delivered.append(recipient)
                elif error:
                    fallback_errors.append(error)
            if fallback_delivered:
                sent = used_fallback = True
                logger.warning(
                    "Customer pricelist sent via Resend fallback: config=%s "
                    "customer=%s recipients=%s",
                    config.id,
                    customer.id,
                    ", ".join(fallback_delivered),
                )
            else:
                fallback_error = fallback_errors[0] if fallback_errors else None
        if not sent:
            sender = account.email if account else EMAIL_NAME
            if customer_pricelist_id is not None:
                await record_customer_pricelist_delivery_channel(
                    session,
                    customer_pricelist_id=int(customer_pricelist_id),
                    kind="direct",
                    status="failed",
                    from_email=sender,
                    transport=(
                        get_outbound_email_transport(account)
                        if account
                        else EMAIL_TRANSPORT
                    ),
                    account_id=(getattr(account, "id", None) if account else None),
                    recipients=relay_recipients,
                    error="Почтовый транспорт не подтвердил отправку",
                )
            reason = await _last_pricelist_send_error(session, customer_pricelist_id)
            raise RuntimeError(
                "Почтовый транспорт не подтвердил отправку прайс-листа "
                f"клиенту «{customer.name}» (конфигурация «{config.name}») "
                f"с адреса {sender or 'не указан'}, в том числе через резервный канал"
                + (f". Причина: {reason}" if reason else "")
                + (f". Резервный канал: {fallback_error}" if fallback_error else "")
            )
        if customer_pricelist_id is not None:
            await record_customer_pricelist_delivery_channel(
                session,
                customer_pricelist_id=int(customer_pricelist_id),
                kind="direct",
                status="sent",
                from_email=(account.email if account else EMAIL_NAME),
                transport=(
                    get_outbound_email_transport(account)
                    if account
                    else EMAIL_TRANSPORT
                ),
                account_id=(getattr(account, "id", None) if account else None),
                recipients=relay_recipients,
                error=(
                    "Отправлено через резервный канал Resend"
                    if used_fallback
                    else (
                        "Отклонены адреса: " + ", ".join(rejected_recipients)
                        if rejected_recipients
                        else None
                    )
                ),
            )

    if relay_accounts:
        for account in relay_accounts:
            for recipient in relay_recipients:
                await enqueue_email(
                    session,
                    to_email=recipient,
                    from_email=account.email,
                    subject=subject,
                    body_text=body,
                    attachments=[
                        {
                            "filename": attachment_filename,
                            "local_file_path": attachment_local_path,
                            "content_type": attachment_content_type,
                        }
                    ],
                    source_type="customer_pricelist",
                    source_id=customer_pricelist_id,
                    commit=False,
                )
            await record_customer_pricelist_delivery_channel(
                session,
                customer_pricelist_id=int(customer_pricelist_id),
                kind="relay",
                status="queued",
                from_email=account.email,
                transport="smtp_relay",
                account_id=account.id,
                recipients=relay_recipients,
            )
            logger.info(
                "Customer pricelist queued for external email relay: "
                "pricelist_id=%s config=%s from=%s recipients=%s outbox_count=%s",
                customer_pricelist_id,
                config.id,
                account.email,
                ",".join(relay_recipients),
                len(relay_recipients),
            )
    # A newly accepted delivery supersedes any older unclaimed relay rows,
    # even when the configuration has since switched to a direct transport.
    # Previously such rows stayed pending forever and were sent much later
    # when the Windows relay came back online.
    if customer_pricelist_id is not None:
        cancelled_count = await cancel_superseded_customer_pricelist_outbox(
            session,
            customer_config_id=int(config.id),
            current_pricelist_id=int(customer_pricelist_id),
        )
        if cancelled_count:
            logger.info(
                "Cancelled superseded customer pricelist relay messages: "
                "config=%s current_pricelist_id=%s count=%s",
                config.id,
                customer_pricelist_id,
                cancelled_count,
            )
    if relay_accounts:
        return "partially_sent" if direct_accounts else "queued"
    logger.debug("Final send email")
    return "sent"


async def _persist_customer_pricelist_artifact(
    *,
    customer_pricelist: CustomerPriceList,
    customer: Customer,
    config: CustomerPriceListConfig,
    df_excel: pd.DataFrame,
    direct_records: list[dict[str, Any]],
    alias_records: list[dict[str, Any]],
    session: AsyncSession,
    progress_callback=None,
) -> bytes:
    """Persist the exact attachment and searchable rows before delivery."""

    attachment_filename = _build_customer_pricelist_attachment_filename(config)
    attachment_bytes = await asyncio.to_thread(
        _build_customer_pricelist_attachment_bytes,
        df_excel,
        config,
    )
    artifact_dir = (
        CUSTOMER_PRICELIST_ARTIFACT_ROOT
        / str(customer.id)
        / str(config.id)
        / str(customer_pricelist.id)
    )
    artifact_path = artifact_dir / attachment_filename

    def _write_artifact() -> None:
        artifact_dir.mkdir(parents=True, exist_ok=True)
        temporary = artifact_path.with_suffix(f"{artifact_path.suffix}.tmp")
        temporary.write_bytes(attachment_bytes)
        temporary.replace(artifact_path)

    await asyncio.to_thread(_write_artifact)

    await _pricelist_progress(progress_callback, "Файл создан. Сохранение строк для поиска", 88)
    direct_lookup: dict[tuple[str, str], dict[str, Any]] = {}
    oem_lookup: dict[str, dict[str, Any]] = {}
    for record in direct_records:
        key = (
            _normalize_dedup_brand_key(record.get("brand")),
            _normalize_dedup_oem_key(record.get("oem_number")),
        )
        direct_lookup[key] = record
        oem_lookup.setdefault(key[1], record)
        if key[0] == "DRAGONZAP" and key[1].startswith("DZ"):
            oem_lookup.setdefault(key[1][2:], record)
    alias_lookup: dict[tuple[str, str], dict[str, Any]] = {}
    for record in alias_records:
        key = (
            _normalize_dedup_brand_key(record.get("brand")),
            _normalize_dedup_oem_key(record.get("oem_number")),
        )
        alias_lookup[key] = record

    insert_rows: list[dict[str, Any]] = []
    for row_index, row in enumerate(df_excel.itertuples(index=False, name=None), start=1):
        values = dict(zip(df_excel.columns, row))
        brand = str(values.get("Производитель") or "").strip()
        oem = str(values.get("Артикул") or "").strip()
        key = (
            _normalize_dedup_brand_key(brand),
            _normalize_dedup_oem_key(oem),
        )
        source = alias_lookup.get(key)
        if source is not None:
            row_type = str(
                source.get("__row_type")
                or (
                    "manual_cross"
                    if source.get("__manual_publication_rule")
                    else "automatic_cross"
                )
            )
        else:
            source = direct_lookup.get(key)
            row_type = str((source or {}).get("__row_type") or "direct")
        if source is None:
            source = oem_lookup.get(key[1])
            row_type = "zzap_transform"
        quantity_value = pd.to_numeric(values.get("Количество"), errors="coerce")
        multiplicity_value = pd.to_numeric(values.get("Кратность"), errors="coerce")
        price_value = pd.to_numeric(values.get("Цена"), errors="coerce")
        if pd.isna(quantity_value) or pd.isna(price_value):
            continue
        insert_rows.append(
            {
                "customer_pricelist_id": customer_pricelist.id,
                "source_autopart_id": (
                    int(source.get("autopart_id")) if source and source.get("autopart_id") else None
                ),
                "advertised_brand": brand,
                "advertised_oem": oem,
                "advertised_name": (str(values.get("Наименование") or "").strip() or None),
                "normalized_brand": key[0],
                "normalized_oem": key[1],
                "quantity": int(float(quantity_value)),
                "multiplicity": (
                    max(int(float(multiplicity_value)), 1)
                    if not pd.isna(multiplicity_value)
                    else 1
                ),
                "price": float(price_value),
                "row_type": row_type,
                "publication_rule_id": _record_publication_rule_id(source),
            }
        )
        if len(insert_rows) >= 5000:
            await session.execute(insert(CustomerPriceListExportRow), insert_rows)
            insert_rows.clear()
            await _pricelist_progress(
                progress_callback,
                f"Сохранение строк прайса: {row_index} из {len(df_excel)}",
                88 + int(6 * row_index / max(1, len(df_excel))),
            )
    if insert_rows:
        await session.execute(insert(CustomerPriceListExportRow), insert_rows)

    customer_pricelist.artifact_path = str(artifact_path)
    customer_pricelist.artifact_filename = attachment_filename
    customer_pricelist.artifact_content_type = (
        "text/csv"
        if _resolve_customer_pricelist_export_format(config) == "csv"
        else "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    )
    customer_pricelist.positions_count = len(df_excel)
    customer_pricelist.generated_at = now_moscow()
    session.add(customer_pricelist)
    return attachment_bytes


async def _pricelist_progress(callback, stage: str, percent: int) -> None:
    if callback is not None:
        await callback(stage, percent)


async def _process_customer_pricelist_unlocked(
    customer: Customer,
    request: CustomerPriceListCreate,
    session: AsyncSession,
    include_autoparts_response: bool = True,
    delivery_mode: str = "auto",
    progress_callback: Optional[Callable[[str, int], Awaitable[None]]] = None,
) -> CustomerPriceListResponse:

    await _pricelist_progress(progress_callback, "Чтение настроек прайса", 5)
    config = await crud_customer_pricelist_config.get_by_id(
        config_id=request.config_id, customer_id=customer.id, session=session,
        load_relations=False,
    )
    if not config:
        raise HTTPException(
            status_code=400,
            detail="No pricelist configuration found for the customer",
        )
    # Удаляем старую историю пакетно по id. Нельзя вызывать здесь
    # get_all_pricelist(): он подгружает все позиции всех старых прайсов и
    # на крупных клиентах занимал несколько гигабайт памяти scheduler.
    await crud_customer_pricelist.delete_older_pricelists(
        session=session,
        customer_id=customer.id,
        max_count=MAX_PRICE_LISTS,
    )

    if delivery_mode not in {"auto", "draft", "send"}:
        raise ValueError("delivery_mode must be auto, draft or send")

    combined_data = []
    dz_expand_enabled = False
    pipeline_v2 = _customer_pricelist_v2_enabled(config)
    pipeline_order = customer_pricelist_pipeline(config)
    transform_enabled = pipeline_v2 and bool(
        _customer_pricelist_setting(config, "DZ_ORIGINAL_TRANSFORM_ENABLED", False)
    )
    catalog_filter_rules_enabled = _uses_catalog_filter_rules(config)
    catalog_filter_cache: dict[str, Any] = {}
    brand_filter_aliases = await _load_brand_filter_aliases(session)
    provider_filter_brand_aliases = await load_provider_filter_brand_aliases(session)
    source_pricelist_ids: list[int] = []
    source_filter_summary: list[dict[str, Any]] = []
    source_freshness_summary: list[dict[str, Any]] = []
    configured_sources = await crud_customer_pricelist_source.get_by_config_id(
        config_id=config.id,
        session=session,
        load_relations=False,
    )

    # Старые клиенты API могли передавать произвольные ID прайсов в ``items``.
    # Если у конфигурации уже заведены источники, именно они являются единственным
    # источником истины. Иначе ручной запрос мог незаметно подмешать, например,
    # розничный прайс вместо подключённого оптового прайса того же поставщика.
    # ``items`` оставляем только для старых конфигураций без списка источников.
    if request.items and not configured_sources:
        for pricelist_id in request.items:
            df = await crud_pricelist.fetch_pricelist_dataframe(
                pricelist_id, session
            )
            if df.empty:
                continue
            logger.debug(_dataframe_summary(df, "customer_pricelist_source_df"))

            provider_config = None
            if "provider_config_id" in df.columns:
                provider_config_ids = (
                    pd.to_numeric(df["provider_config_id"], errors="coerce")
                    .dropna()
                    .astype(int)
                    .unique()
                    .tolist()
                )
                if len(provider_config_ids) == 1:
                    provider_config = await session.get(
                        ProviderPriceListConfig,
                        provider_config_ids[0],
                    )
            df = apply_provider_filters_to_dataframe(
                df,
                provider_config,
                brand_aliases=provider_filter_brand_aliases,
            )
            df = _apply_provider_mailing_brand_whitelist(df, provider_config)
            if df.empty:
                continue

            if catalog_filter_rules_enabled:
                df = await _attach_catalog_filter_dimensions(
                    df, session, catalog_filter_cache
                )

            df = crud_customer_pricelist.apply_coefficient(
                df,
                config,
                apply_general_markup=True,
                brand_filter_aliases=brand_filter_aliases,
            )
            combined_data.append(df)
    else:
        sources = configured_sources
        if request.items and sources:
            logger.warning(
                "Ignoring explicit pricelist ids for configured customer sources: "
                "customer_id=%s config_id=%s requested_pricelist_ids=%s",
                customer.id,
                config.id,
                request.items,
            )
        if not sources:
            raise HTTPException(
                status_code=400,
                detail=(
                    "Файл прайса не сформирован: в конфигурации не подключён "
                    "ни один источник."
                ),
            )
        enabled_sources = [source for source in sources if source.enabled]
        resolved_sources = []
        max_source_age = max(
            0,
            int(getattr(config, "max_source_age_business_days", 1) or 0),
        )
        stale_sources: list[dict[str, Any]] = []
        today = now_moscow().date()
        for source_index, source in enumerate(enabled_sources):
            source_label = source.provider_config.name_price or str(source.provider_config_id)
            await _pricelist_progress(
                progress_callback,
                f"Чтение источника {source_index + 1}/{len(enabled_sources)}: {source_label}",
                10 + int(35 * source_index / max(1, len(enabled_sources))),
            )
            latest_pl = await crud_pricelist.get_latest_pricelist_by_config(
                session=session, provider_config_id=source.provider_config_id,
                load_relations=False,
            )
            filtered_df = None
            source_rows_before = 0
            dragonzap_mode = "normal"
            if latest_pl is not None:
                filtered_df = await crud_pricelist.fetch_pricelist_dataframe(
                    latest_pl.id, session
                )
                logger.debug(
                    _dataframe_summary(filtered_df, "customer_pricelist_latest_df")
                )
                if catalog_filter_rules_enabled and not filtered_df.empty:
                    filtered_df = await _attach_catalog_filter_dimensions(
                        filtered_df, session, catalog_filter_cache
                    )
                source_rows_before = len(filtered_df)
                filtered_df = apply_provider_filters_to_dataframe(
                    filtered_df,
                    source.provider_config,
                    brand_aliases=provider_filter_brand_aliases,
                )
                provider_mailing_brands = list(
                    getattr(
                        source.provider_config,
                        "mailing_included_brands",
                        None,
                    )
                    or []
                )
                filtered_df = _apply_provider_mailing_brand_whitelist(
                    filtered_df,
                    source.provider_config,
                )
                rows_after_provider_whitelist = len(filtered_df)
                source_settings = source.additional_filters or {}
                dragonzap_mode = str(
                    source_settings.get("DRAGONZAP_MODE") or ""
                ).strip().lower()
                if pipeline_v2 and transform_enabled and not dragonzap_mode:
                    dragonzap_mode = "auto"
                filtered_df = _apply_source_filters(
                    filtered_df,
                    source,
                    dragonzap_mode=dragonzap_mode or "normal",
                    brand_filter_aliases=brand_filter_aliases,
                )
                if (
                    not pipeline_v2
                    and "__transform_only" in filtered_df.columns
                ):
                    # The legacy pipeline cannot produce transformed rows.
                    # Keep transform-only physical rows out instead of
                    # publishing them unchanged under the DRAGONZAP brand.
                    filtered_df = filtered_df[
                        ~filtered_df["__transform_only"].fillna(False).astype(bool)
                    ].copy()
                source_filter_summary.append(
                    {
                        "source_id": int(source.id),
                        "provider_config_id": int(source.provider_config_id),
                        "provider_id": int(source.provider_config.provider_id),
                        "provider_name": str(
                            getattr(source.provider_config.provider, "name", "") or ""
                        ),
                        "source_name": str(
                            getattr(source.provider_config, "name_price", "") or ""
                        ),
                        "pricelist_id": int(latest_pl.id),
                        "rows_before": source_rows_before,
                        "rows_after_provider_whitelist": (
                            rows_after_provider_whitelist
                        ),
                        "rows_after": len(filtered_df),
                        "excluded": max(source_rows_before - len(filtered_df), 0),
                        "transform_only": int(
                            filtered_df.get(
                                "__transform_only", pd.Series(dtype=bool)
                            )
                            .fillna(False)
                            .astype(bool)
                            .sum()
                        ),
                        "dragonzap_mode": dragonzap_mode or "normal",
                        "provider_mailing_brands": provider_mailing_brands,
                    }
                )
            logger.info(
                "Customer pricelist source loaded: config_id=%s source_id=%s "
                "pricelist_id=%s rows_before=%s rows_after=%s",
                config.id, source.id, latest_pl.id if latest_pl else None,
                source_rows_before, len(filtered_df) if filtered_df is not None else 0,
            )
            participates = filtered_df is None or not filtered_df.empty
            pending_review = (
                await session.execute(
                    select(ProviderPricelistReview)
                    .where(
                        ProviderPricelistReview.provider_config_id
                        == source.provider_config_id,
                        ProviderPricelistReview.status.in_(
                            ("pending", "queued", "processing")
                        ),
                    )
                    .order_by(
                        ProviderPricelistReview.created_at.desc(),
                        ProviderPricelistReview.id.desc(),
                    )
                    .limit(1)
                )
            ).scalar_one_or_none()
            if (
                pending_review is not None
                and latest_pl is not None
                and pending_review.previous_pricelist_id is not None
                and int(pending_review.previous_pricelist_id) != int(latest_pl.id)
            ):
                # A forgotten review for an older generation must not block a
                # newer price list that has already become the active source.
                pending_review = None
            source_name = (
                str(getattr(source.provider_config, "name_price", "") or "").strip()
                or f"источник #{source.provider_config_id}"
            )
            source_date = latest_pl.date if latest_pl else None
            age_business_days = (
                source_pricelist_business_age(source_date, today)
                if source_date is not None
                else None
            )
            stale_override_until = getattr(
                source.provider_config,
                "stale_override_until",
                None,
            )
            stale_override_active = bool(
                stale_override_until is not None
                and stale_override_until > now_moscow()
            )
            freshness = {
                "source_id": int(source.id),
                "provider_config_id": int(source.provider_config_id),
                "source_name": source_name,
                "pricelist_id": int(latest_pl.id) if latest_pl else None,
                "pricelist_date": source_date.isoformat() if source_date else None,
                "age_business_days": age_business_days,
                "max_age_business_days": max_source_age,
                "stale_override_until": (
                    stale_override_until.isoformat()
                    if stale_override_until is not None
                    else None
                ),
                "stale_override_active": stale_override_active,
                "participates": participates,
                "rows_after_source_filters": (
                    len(filtered_df) if filtered_df is not None else None
                ),
                "pending_review_id": (
                    int(pending_review.id) if pending_review else None
                ),
                "pending_review_status": (
                    str(pending_review.status) if pending_review else None
                ),
                "pending_review_filename": (
                    str(pending_review.source_filename) if pending_review else None
                ),
                "fresh": (
                    not participates
                    or (
                        pending_review is None
                        and age_business_days is not None
                        and (
                            age_business_days <= max_source_age
                            or stale_override_active
                        )
                    )
                ),
            }
            freshness["excluded_from_delivery"] = bool(
                not freshness["fresh"]
                and getattr(config, "block_stale_sources", True)
            )
            source_freshness_summary.append(freshness)
            if not freshness["fresh"]:
                stale_sources.append(freshness)
            resolved_sources.append((source, latest_pl, filtered_df, freshness))

        excluded_stale_sources = [
            source for source in stale_sources if source["excluded_from_delivery"]
        ]
        if excluded_stale_sources:
            logger.warning(
                "Stale sources excluded from customer pricelist: config_id=%s "
                "provider_config_ids=%s",
                config.id,
                [source["provider_config_id"] for source in excluded_stale_sources],
            )

        if not combined_data and not enabled_sources:
            raise HTTPException(
                status_code=400,
                detail=describe_empty_customer_pricelist_sources(
                    source_freshness_summary,
                    enabled_sources_count=0,
                ),
            )

        for source, latest_pl, df, freshness in resolved_sources:
            if freshness["excluded_from_delivery"]:
                continue
            if not latest_pl or df is None or df.empty:
                continue
            if (source.additional_filters or {}).get("DZ_EXPAND_BRANDS"):
                dz_expand_enabled = True
            source_pricelist_ids.append(int(latest_pl.id))

            df = crud_customer_pricelist.apply_coefficient(
                df,
                config,
                apply_general_markup=False,
                brand_filter_aliases=brand_filter_aliases,
            )
            df = _apply_source_markups(df, config, source)
            combined_data.append(df)

        if not combined_data:
            raise HTTPException(
                status_code=400,
                detail=describe_empty_customer_pricelist_sources(
                    source_freshness_summary,
                    enabled_sources_count=len(enabled_sources),
                ),
            )

    await _pricelist_progress(progress_callback, "Объединение предложений и расчёт цен", 48)
    if combined_data:
        final_df = pd.concat(combined_data, ignore_index=True)
    else:
        final_df = pd.DataFrame()

    logger.debug(_dataframe_summary(final_df, "customer_pricelist_final_df"))
    publication_price_book: dict[tuple[int, int], float] = {}
    if not final_df.empty:
        overrides = await crud_customer_pricelist_override.get_for_config(
            session=session, config_id=config.id
        )
        if overrides:
            final_df = apply_price_overrides(final_df, overrides)
    # Apply exclusions

    if not final_df.empty:
        if request.excluded_supplier_positions:
            for (
                provider_id,
                excluded_autoparts,
            ) in request.excluded_supplier_positions.items():
                excluded_autoparts = [
                    int(v) for v in (excluded_autoparts or []) if str(v).isdigit()
                ]
                final_df = position_exclude(
                    provider_id=provider_id,
                    excluded_autoparts=excluded_autoparts,
                    df=final_df,
                )
        final_df = rename_lykmc_rows(final_df)
        publication_price_book = _build_publication_price_book(final_df)
        # Сворачивание дубликатов на больших прайсах — чистый CPU (pandas),
        # выносим из event loop.
        final_df = await asyncio.to_thread(
            _collapse_duplicate_rows,
            final_df,
            prefer_min_price=bool(getattr(config, "collapse_duplicates_by_min_price", True)),
        )
        lykmc_rows = (
            final_df[final_df["__lykmc"].eq(True)].to_dict("records")
            if "__lykmc" in final_df.columns
            else []
        )
        if pipeline_v2:
            physical_records = final_df.to_dict("records")
            direct_output_records = []
            for source_row in physical_records:
                output_row = dict(source_row)
                output_row.setdefault("__row_type", "direct")
                output_row.setdefault(
                    "__origin_type",
                    (
                        "dragonzap_source"
                        if _is_dragonzap_brand(output_row.get("brand"))
                        else "original_source"
                    ),
                )
                direct_output_records.append(output_row)
            dragonzap_alias_records: list[dict[str, Any]] = []
            rule_summary: dict[str, Any] = {
                "publication_rules": 0,
                "manual_aliases": 0,
                "hidden_positions": 0,
                "unconfigured_positions": 0,
                "only_configured_positions": bool(
                    _customer_pricelist_setting(
                        config,
                        "PUBLICATION_RULES_ONLY_CONFIGURED",
                        False,
                    )
                ),
                "publication_rule_warnings": [],
                "final_filters": {
                    "enabled": False,
                    "rules_count": 0,
                    "input_count": 0,
                    "output_count": 0,
                    "excluded_count": 0,
                    "examples": [],
                },
            }
            publish_dz_crosses = bool(
                _customer_pricelist_setting(config, "PUBLISH_CONFIRMED_DZ_CROSSES", False)
            )
            transform_crosses = bool(
                _customer_pricelist_setting(config, "DZ_TRANSFORM_INCLUDE_CROSSES", True)
            )
            keep_dragonzap = bool(
                _customer_pricelist_setting(config, "DZ_TRANSFORM_KEEP_DRAGONZAP", False)
            )
            labels_enabled = bool(
                _customer_pricelist_setting(config, "PRODUCT_LABELS_ENABLED", False)
            )
            price_control_enabled = bool(
                _customer_pricelist_setting(config, "PRICE_CONTROL_ENABLED", False)
            )
            price_control_stages = {
                str(value)
                for value in _customer_pricelist_setting(
                    config,
                    "PRICE_CONTROL_STAGES",
                    [],
                )
                if str(value) in {"before", "after"}
            }
            benchmark_config_ids = [
                int(value)
                for value in _customer_pricelist_setting(
                    config,
                    "PRICE_CONTROL_PROVIDER_CONFIG_IDS",
                    [],
                )
                if str(value).isdigit()
            ]
            benchmark_prices, benchmark_pricelist_ids = await _load_customer_benchmark_prices(
                session,
                benchmark_config_ids if price_control_enabled else [],
            )
            price_multiplier = float(
                _customer_pricelist_setting(config, "PRICE_CONTROL_MULTIPLIER", 1.2)
            )
            price_rounding = float(
                _customer_pricelist_setting(config, "PRICE_CONTROL_ROUNDING_STEP", 10)
            )
            price_changes = {"before": 0, "after": 0}
            raw_cross_records: list[dict[str, Any]] = []

            for pipeline_step in pipeline_order:
                if (
                    pipeline_step == "price_control_before"
                    and price_control_enabled
                    and "before" in price_control_stages
                ):
                    direct_output_records, price_changes["before"] = (
                        _apply_benchmark_floor_records(
                            direct_output_records,
                            benchmark_prices,
                            multiplier=price_multiplier,
                            rounding_step=price_rounding,
                            stage="before",
                        )
                    )
                    final_df = pd.DataFrame(direct_output_records)
                elif pipeline_step == "dragonzap_crosses" and (
                    publish_dz_crosses or (transform_enabled and transform_crosses)
                ):
                    raw_cross_records = await _build_dragonzap_cross_alias_records(
                        session,
                        customer_id=customer.id,
                        source_df=final_df,
                    )
                    for row in raw_cross_records:
                        row["__row_type"] = "automatic_cross"
                        row["__origin_type"] = "dragonzap_source"
                elif pipeline_step == "dragonzap_transform" and transform_enabled:
                    direct_output_records = _transform_dragonzap_records(
                        direct_output_records,
                        keep_source=keep_dragonzap,
                    )
                    transformed_crosses = (
                        _transform_dragonzap_records(raw_cross_records, keep_source=False)
                        if transform_crosses
                        else []
                    )
                    dragonzap_alias_records = [
                        *([dict(row) for row in raw_cross_records] if publish_dz_crosses else []),
                        *transformed_crosses,
                    ]
                elif pipeline_step == "product_labels" and labels_enabled:
                    label_kwargs = {
                        "label_original": bool(
                            _customer_pricelist_setting(config, "LABEL_ORIGINAL_ENABLED", True)
                        ),
                        "label_transformed": bool(
                            _customer_pricelist_setting(config, "LABEL_TRANSFORMED_ENABLED", True)
                        ),
                        "original_label": str(
                            _customer_pricelist_setting(
                                config,
                                "LABEL_ORIGINAL_TEXT",
                                ">>Оригинал<<",
                            )
                        ),
                        "transformed_label": str(
                            _customer_pricelist_setting(
                                config,
                                "LABEL_TRANSFORMED_TEXT",
                                ">>Неоригинал<<",
                            )
                        ),
                    }
                    direct_output_records = _apply_product_labels(
                        direct_output_records,
                        **label_kwargs,
                    )
                    dragonzap_alias_records = _apply_product_labels(
                        dragonzap_alias_records,
                        **label_kwargs,
                    )
                elif (
                    pipeline_step == "price_control_after"
                    and price_control_enabled
                    and "after" in price_control_stages
                ):
                    direct_output_records, direct_changed = _apply_benchmark_floor_records(
                        direct_output_records,
                        benchmark_prices,
                        multiplier=price_multiplier,
                        rounding_step=price_rounding,
                        stage="after",
                    )
                    dragonzap_alias_records, alias_changed = _apply_benchmark_floor_records(
                        dragonzap_alias_records,
                        benchmark_prices,
                        multiplier=price_multiplier,
                        rounding_step=price_rounding,
                        stage="after",
                    )
                    price_changes["after"] = direct_changed + alias_changed
                elif pipeline_step == "publication_rules":
                    output_df = pd.DataFrame(direct_output_records)
                    output_df, dragonzap_alias_records, rule_summary = (
                        await _apply_customer_publication_rules(
                            session,
                            config_id=config.id,
                            customer_id=customer.id,
                            source_df=output_df,
                            automatic_aliases=dragonzap_alias_records,
                            price_book=publication_price_book,
                            only_configured_when_rules_exist=bool(
                                _customer_pricelist_setting(
                                    config,
                                    "PUBLICATION_RULES_ONLY_CONFIGURED",
                                    False,
                                )
                            ),
                        )
                    )
                    direct_output_records = output_df.to_dict("records")
                elif pipeline_step == "final_filters":
                    combined_output = [
                        *({**row, "__output_group": "direct"} for row in direct_output_records),
                        *(
                            {**row, "__output_group": "alias"}
                            for row in dragonzap_alias_records
                        ),
                    ]
                    combined_output, final_filter_summary = _apply_final_output_filters(
                        combined_output,
                        _customer_pricelist_setting(config, "FINAL_FILTER_RULES", []),
                        enabled=bool(
                            _customer_pricelist_setting(
                                config,
                                "FINAL_FILTER_ENABLED",
                                False,
                            )
                        ),
                        policy=_customer_pricelist_setting(
                            config,
                            "FINAL_FILTER_POLICY",
                            {},
                        ),
                    )
                    rule_summary["final_filters"] = final_filter_summary
                    direct_output_records = [
                        row
                        for row in combined_output
                        if row.get("__output_group") == "direct"
                    ]
                    dragonzap_alias_records = [
                        row
                        for row in combined_output
                        if row.get("__output_group") == "alias"
                    ]
                elif pipeline_step == "deduplication":
                    combined_output = [
                        *({**row, "__output_group": "direct"} for row in direct_output_records),
                        *({**row, "__output_group": "alias"} for row in dragonzap_alias_records),
                    ]
                    combined_output = _collapse_output_records(combined_output)
                    direct_output_records = [
                        row for row in combined_output if row.get("__output_group") == "direct"
                    ]
                    dragonzap_alias_records = [
                        row for row in combined_output if row.get("__output_group") == "alias"
                    ]

            direct_output_records = [
                row
                for row in direct_output_records
                if not row.get("__transform_only")
                or row.get("__origin_type") == "dragonzap_transform"
            ]
            dragonzap_alias_records = [
                row
                for row in dragonzap_alias_records
                if not row.get("__transform_only")
                or row.get("__origin_type") == "dragonzap_transform"
            ]
            transformed_direct = [
                row
                for row in direct_output_records
                if str(row.get("__row_type") or "direct") != "direct"
            ]
            direct_output_records = [
                row
                for row in direct_output_records
                if str(row.get("__row_type") or "direct") == "direct"
            ]
            dragonzap_alias_records.extend(transformed_direct)
            final_source_ids = {
                int(row.get("autopart_id") or 0)
                for row in [*direct_output_records, *dragonzap_alias_records]
                if row.get("autopart_id")
            }
            customer_autoparts_data = [
                dict(row)
                for row in physical_records
                if int(row.get("autopart_id") or 0) in final_source_ids
            ]
            if not direct_output_records and not dragonzap_alias_records:
                final_filter_summary = rule_summary.get("final_filters") or {}
                raise HTTPException(
                    status_code=400,
                    detail=(
                        "Финальные фильтры исключили все позиции прайса"
                        if final_filter_summary.get("excluded_count")
                        else "Publication rules excluded all pricelist positions"
                    ),
                )
            v2_summary = {
                "pipeline_v2": True,
                "pipeline_order": pipeline_order,
                "source_pricelist_ids": source_pricelist_ids,
                "source_filters": source_filter_summary,
                "benchmark_pricelist_ids": benchmark_pricelist_ids,
                "benchmark_positions": len(benchmark_prices),
                "price_changes": price_changes,
                "transform_enabled": transform_enabled,
                "duplicate_policy": "own_first_then_cheapest",
            }
            dragonzap_source_records = []
        else:
            if bool(_customer_pricelist_setting(config, "PUBLISH_CONFIRMED_DZ_CROSSES", True)):
                dragonzap_alias_records = await _build_dragonzap_cross_alias_records(
                    session,
                    customer_id=customer.id,
                    source_df=final_df,
                )
            else:
                dragonzap_alias_records = []
            final_df, dragonzap_alias_records, rule_summary = (
                await _apply_customer_publication_rules(
                    session,
                    config_id=config.id,
                    customer_id=customer.id,
                    source_df=final_df,
                    automatic_aliases=dragonzap_alias_records,
                    price_book=publication_price_book,
                    only_configured_when_rules_exist=bool(
                        _customer_pricelist_setting(
                            config,
                            "PUBLICATION_RULES_ONLY_CONFIGURED",
                            False,
                        )
                    ),
                )
            )
            customer_autoparts_data = final_df.to_dict("records")
            if not customer_autoparts_data and not dragonzap_alias_records:
                raise HTTPException(
                    status_code=400,
                    detail="Publication rules excluded all pricelist positions",
                )
            dragonzap_source_records = [
                dict(row)
                for row in customer_autoparts_data
                if bool(row.get("is_own_price")) and _is_dragonzap_brand(row.get("brand"))
            ]
            direct_output_records = customer_autoparts_data
            v2_summary = {"pipeline_v2": False}
        del final_df
    else:
        raise HTTPException(status_code=400, detail="No autoparts to include in the pricelist")

    # Источники и правила работают с точной закупочной ценой. Клиенту
    # публикуем только целые рубли, всегда округляя итоговую цену вверх.
    customer_autoparts_data = _round_customer_record_prices_up(customer_autoparts_data)
    direct_output_records = _round_customer_record_prices_up(direct_output_records)
    dragonzap_source_records = _round_customer_record_prices_up(dragonzap_source_records)
    dragonzap_alias_records = _round_customer_record_prices_up(dragonzap_alias_records)

    await _pricelist_progress(progress_callback, "Сохранение позиций прайса", 65)
    customer_pricelist = CustomerPriceList(
        customer_id=customer.id,
        customer_config_id=config.id,
        date=request.date or date.today(),
        is_active=True,
        generation_status="generating",
        generation_summary=rule_summary,
    )
    session.add(customer_pricelist)
    await session.flush()

    # Полная перезагрузка ассоциаций нужна только когда вызывающему коду
    # требуется развёрнутый ответ (API). Регламенты передают False и
    # экономят повторный SELECT на ~100к строк с autopart+brand.
    associations = await crud_customer_pricelist.create_associations(
        customer_pricelist_id=customer_pricelist.id,
        autoparts_data=customer_autoparts_data,
        session=session,
        load_associations=include_autoparts_response,
    )
    await _pricelist_progress(progress_callback, "Подготовка таблицы и кроссов", 72)
    # Prepare data for Excel file: строим из уже готовых записей,
    # без зависимости от перезагруженных ассоциаций.
    main_records = (
        direct_output_records if pipeline_v2 else customer_autoparts_data
    )
    if bool(getattr(config, "collapse_duplicates_by_min_price", True)):
        direct_record_ids = {id(row) for row in main_records}
        ranked_output = _collapse_output_records(
            itertools.chain(main_records, dragonzap_alias_records)
        )
        main_records = [
            row for row in ranked_output if id(row) in direct_record_ids
        ]
        dragonzap_alias_records = [
            row for row in ranked_output if id(row) not in direct_record_ids
        ]
    # Обязательные реквизиты подтягиваем одним запросом на всю выгрузку,
    # включая позиции-источники и алиасы Dragonzap.
    regulatory_attrs = await _load_regulatory_attrs(
        session,
        _collect_autopart_ids(
            main_records,
            dragonzap_source_records,
            dragonzap_alias_records,
        ),
    )
    df_excel = await asyncio.to_thread(
        prepare_excel_data_from_records,
        main_records,
        regulatory_attrs,
    )

    # DZ brand expansion (without name labels) — applied at Excel level
    # so that the brand column in output reflects assigned brands,
    # not DRAGONZAP.
    # dz_expand_enabled is set when iterating sources above.
    if not pipeline_v2 and dz_expand_enabled:
        logger.debug("DZ_EXPAND_BRANDS: expanding DRAGONZAP positions in Excel DF")
        df_excel = expand_dz_brands(df_excel)

    if not pipeline_v2 and bool(_customer_pricelist_setting(config, "ZZAP", False)):
        logger.debug("Зашел в get additional_filters")
        benchmark_config_id = _customer_pricelist_setting(
            config, "ZZAP_BENCHMARK_PROVIDER_CONFIG_ID", None
        )
        benchmark_pricelist = None
        if benchmark_config_id:
            benchmark_pricelist = await crud_pricelist.get_latest_pricelist_by_config(
                session=session,
                provider_config_id=int(benchmark_config_id),
                load_relations=False,
            )
        if benchmark_pricelist is None:
            provider_diller = await crud_provider.get_provider_or_none(
                provider="AVTODIN KAMA", session=session
            )
            if not provider_diller:
                raise ValueError(
                    "Не выбран контрольный прайс ZZap и поставщик " "AVTODIN KAMA не найден"
                )
            pricelist_ids = await crud_pricelist.get_pricelist_ids_by_provider(
                provider_id=provider_diller.id, session=session
            )
            if not pricelist_ids:
                raise ValueError(f"No pricelists found for provider {provider_diller.name}.")
            benchmark_pricelist_id = pricelist_ids[-1]
        else:
            benchmark_pricelist_id = benchmark_pricelist.id
        df_diller = await crud_pricelist.fetch_pricelist_dataframe(
            benchmark_pricelist_id, session
        )
        logger.debug(_dataframe_summary(df_diller, "zzap_diller_df"))
        df_diller_rename = df_diller.rename(
            columns={
                "brand": "Производитель",
                "name": "Наименование",
                "oem_number": "Артикул",
                "quantity": "Количество",
                "price": "Цена",
            }
        )
        # 1. Предположим, что и df_excel, и
        # df_diller имеют колонку "brand_id" и "price".
        #    Если у вас "brand" (строка), замените ниже 'brand_id' на 'brand'.

        # 2. Соединяем df_excel и df_diller по "brand_id".
        #    how='left' чтобы к df_excel присоединить цены диллера (если есть).
        min_multiplier = max(
            0.0,
            float(_customer_pricelist_setting(config, "ZZAP_MIN_PRICE_MULTIPLIER", 1.2)),
        )
        rounding_step = max(
            0.01,
            float(_customer_pricelist_setting(config, "ZZAP_ROUNDING_STEP", 10)),
        )

        def _apply_diller_floor(
            df_excel_local: pd.DataFrame,
            df_diller_local: pd.DataFrame,
        ) -> pd.DataFrame:
            df_merged = pd.merge(
                df_excel_local,
                df_diller_local,
                on=["Производитель", "Артикул"],
                how="left",
                suffixes=("", "_diller"),  # Чтобы колонки не конфликтовали
            )
            # Поднимаем цену до настроенного порога и шага округления.
            mask = (df_merged["Цена_diller"].notna()) & (
                df_merged["Цена"] < df_merged["Цена_diller"] * min_multiplier
            )
            df_merged.loc[mask, "Цена"] = (
                np.ceil(df_merged.loc[mask, "Цена_diller"] * min_multiplier / rounding_step)
                * rounding_step
            )
            # Возвращаемся к исходному набору колонок df_excel.
            return df_merged[df_excel_local.columns]

        # Merge на 100к+ строк — CPU-тяжёлый pandas, выносим из event loop.
        df_excel = await asyncio.to_thread(_apply_diller_floor, df_excel, df_diller_rename)

        dealer_price_by_key: dict[tuple[str, str], float] = {}
        for dealer_row in df_diller_rename.to_dict("records"):
            dealer_price = pd.to_numeric(dealer_row.get("Цена"), errors="coerce")
            if pd.isna(dealer_price):
                continue
            dealer_key = (
                _normalize_dedup_brand_key(dealer_row.get("Производитель")),
                _normalize_dedup_oem_key(dealer_row.get("Артикул")),
            )
            current = dealer_price_by_key.get(dealer_key)
            if current is None or float(dealer_price) < current:
                dealer_price_by_key[dealer_key] = float(dealer_price)
        for alias in dragonzap_alias_records:
            if alias.get("__publication_rule_fixed_price"):
                continue
            alias_key = (
                _normalize_dedup_brand_key(alias.get("brand")),
                _normalize_dedup_oem_key(alias.get("oem_number")),
            )
            dealer_price = dealer_price_by_key.get(alias_key)
            if dealer_price is None:
                continue
            floor_price = np.ceil(dealer_price * min_multiplier / rounding_step) * rounding_step
            alias["price"] = max(float(alias.get("price") or 0), float(floor_price))

        df_excel = await add_origin_brand_from_dz(
            price_zzap=df_excel,
            session=session,
            label_products=bool(_customer_pricelist_setting(config, "ZZAP_LABEL_PRODUCTS", True)),
        )
        logger.debug(_dataframe_summary(df_excel, "zzap_excel_df"))

    if not pipeline_v2:
        _sync_dragonzap_alias_prices(dragonzap_alias_records, df_excel)
        dragonzap_alias_records = _round_customer_record_prices_up(
            dragonzap_alias_records
        )
    if not pipeline_v2 and dz_expand_enabled and dragonzap_source_records:
        source_excel = await asyncio.to_thread(
            prepare_excel_data_from_records,
            dragonzap_source_records,
            regulatory_attrs,
        )
        df_excel = pd.concat([df_excel, source_excel], ignore_index=True)
    # Связь «артикул без L → деталь LYKMC»: по ней разбирается заказ клиента.
    for row in lykmc_rows:
        session.add(
            CustomerPriceListPublishedAlias(
                customer_pricelist_id=customer_pricelist.id,
                source_autopart_id=int(row["autopart_id"]),
                advertised_oem=str(row["oem_number"]),
                advertised_brand=str(row["brand"]),
                advertised_name=(str(row.get("name") or "").strip() or None),
                normalized_oem=_normalize_dedup_oem_key(row["oem_number"]),
                normalized_brand=_normalize_dedup_brand_key(row["brand"]),
                quantity=int(row.get("quantity") or 0),
                price=float(row.get("price") or 0),
            )
        )
    if dragonzap_alias_records:
        for alias in dragonzap_alias_records:
            session.add(
                CustomerPriceListPublishedAlias(
                    customer_pricelist_id=customer_pricelist.id,
                    source_autopart_id=int(alias["autopart_id"]),
                    advertised_oem=str(alias.get("oem_number") or "").strip(),
                    advertised_brand=str(alias.get("brand") or "DRAGONZAP").strip(),
                    advertised_name=(str(alias.get("name") or "").strip() or None),
                    normalized_oem=_normalize_dedup_oem_key(alias.get("oem_number")),
                    normalized_brand=_normalize_dedup_brand_key(alias.get("brand")),
                    quantity=int(alias.get("quantity") or 0),
                    price=float(alias.get("price") or 0),
                )
            )
        alias_excel = await asyncio.to_thread(
            prepare_excel_data_from_records,
            dragonzap_alias_records,
            regulatory_attrs,
        )
        df_excel = pd.concat([df_excel, alias_excel], ignore_index=True)
        logger.info(
            "Added Dragonzap stock aliases to customer pricelist: "
            "customer_id=%s config_id=%s aliases=%s",
            customer.id,
            config.id,
            len(dragonzap_alias_records),
        )

    if bool(getattr(config, "collapse_duplicates_by_min_price", True)):
        df_excel = await asyncio.to_thread(_collapse_duplicate_excel_rows, df_excel)

    # Последняя защита после ZZap-порогов, разворачивания брендов и алиасов.
    df_excel = _round_customer_excel_prices_up(df_excel)

    if {"Производитель", "Наименование"}.issubset(df_excel.columns):
        df_excel = await asyncio.to_thread(
            lambda df: df.sort_values(
                by=["Производитель", "Наименование"], kind="stable"
            ).reset_index(drop=True),
            df_excel,
        )
    generation_summary = dict(rule_summary)
    generation_summary.update(
        {
            "base_positions": len(customer_autoparts_data),
            "published_crosses": len(dragonzap_alias_records),
            "final_positions": len(df_excel),
            "zzap_mode": bool(_customer_pricelist_setting(config, "ZZAP", False)),
            "dz_expand_brands": bool(dz_expand_enabled),
            "source_freshness": source_freshness_summary,
            "source_pricelist_ids": source_pricelist_ids,
            "source_filters": source_filter_summary,
            "duplicate_policy": (
                "cheapest_then_stock_then_original"
                if bool(getattr(config, "collapse_duplicates_by_min_price", True))
                else "own_first_then_cheapest"
            ),
            "price_rounding": "ceil_to_whole_ruble",
            **v2_summary,
        }
    )
    duplicate_count = 0
    if {"Производитель", "Артикул"}.issubset(df_excel.columns):
        quality_keys = pd.DataFrame(
            {
                "brand": df_excel["Производитель"].map(_normalize_dedup_brand_key),
                "oem": df_excel["Артикул"].map(_normalize_dedup_oem_key),
            }
        )
        duplicate_count = int(quality_keys.duplicated(subset=["brand", "oem"]).sum())

    quality_checks = [
        {
            "key": "non_empty",
            "status": "passed" if len(df_excel) > 0 else "failed",
            "message": f"В итоговом файле {len(df_excel)} строк.",
        },
        {
            "key": "source_mapping",
            "status": (
                "passed"
                if all(
                    row.get("autopart_id")
                    for row in [*direct_output_records, *dragonzap_alias_records]
                )
                else "failed"
            ),
            "message": "Все опубликованные строки связаны с фактической номенклатурой.",
        },
        {
            "key": "positive_values",
            "status": (
                "passed"
                if all(
                    float(row.get("price") or 0) > 0
                    and int(float(row.get("quantity") or 0)) > 0
                    for row in [*direct_output_records, *dragonzap_alias_records]
                )
                else "failed"
            ),
            "message": "Цена и количество проверены.",
        },
        {
            "key": "duplicates",
            "status": "passed" if duplicate_count == 0 else "failed",
            "message": (
                "Совпадений Бренд + Артикул нет."
                if duplicate_count == 0
                else f"Осталось совпадающих строк: {duplicate_count}."
            ),
        },
    ]
    regulatory_gaps = _regulatory_column_gaps(df_excel)
    if regulatory_gaps is not None:
        quality_checks.append(
            {
                "key": "regulatory_columns",
                # Предупреждение, а не отказ. Провал любой проверки
                # блокирует утверждение и отправку прайса, а ТН ВЭД и
                # ОКПД 2 сейчас не заполнены почти нигде — блокирующая
                # проверка остановила бы вообще всю отправку прайсов.
                # Показываем пробел, но решение оставляем человеку.
                "status": "passed" if not regulatory_gaps else "warning",
                "message": (
                    "Обязательные реквизиты заполнены."
                    if not regulatory_gaps
                    else "Не заполнено: "
                    + "; ".join(
                        f"{column} — {count}"
                        for column, count in regulatory_gaps.items()
                    )
                ),
            }
        )
    final_filter_summary = generation_summary.get("final_filters") or {}
    if final_filter_summary.get("enabled"):
        quality_checks.append(
            {
                "key": "final_filters",
                "status": (
                    "passed" if int(final_filter_summary.get("output_count") or 0) > 0 else "failed"
                ),
                "message": (
                    "Финальные фильтры исключили "
                    f"{int(final_filter_summary.get('excluded_count') or 0)} строк; "
                    f"осталось {int(final_filter_summary.get('output_count') or 0)}."
                ),
            }
        )
    if pipeline_v2 and bool(
        _customer_pricelist_setting(config, "PRICE_CONTROL_ENABLED", False)
    ):
        benchmark_ready = bool(v2_summary.get("benchmark_pricelist_ids")) and int(
            v2_summary.get("benchmark_positions") or 0
        ) > 0
        quality_checks.append(
            {
                "key": "benchmark_prices",
                "status": "passed" if benchmark_ready else "failed",
                "message": (
                    "Контрольные прайсы найдены."
                    if benchmark_ready
                    else "Контроль цены включён, но в контрольных прайсах нет предложений."
                ),
            }
        )
    generation_summary["quality_control"] = {
        "enabled": bool(
            _customer_pricelist_setting(config, "QUALITY_CONTROL_ENABLED", pipeline_v2)
        ),
        "status": (
            "failed"
            if any(check["status"] == "failed" for check in quality_checks)
            else "passed"
        ),
        "checks": quality_checks,
    }
    customer_pricelist.generation_summary = generation_summary
    customer_pricelist.generation_status = "draft"
    await _pricelist_progress(progress_callback, "Создание файла и сохранение строк", 85)
    attachment_bytes = await _persist_customer_pricelist_artifact(
        customer_pricelist=customer_pricelist,
        customer=customer,
        config=config,
        df_excel=df_excel,
        direct_records=(direct_output_records if pipeline_v2 else customer_autoparts_data),
        alias_records=dragonzap_alias_records,
        session=session,
        progress_callback=progress_callback,
    )
    await session.commit()

    logger.info(
        "Customer pricelist artifact ready: config_id=%s pricelist_id=%s rows=%s bytes=%s",
        config.id, customer_pricelist.id, customer_pricelist.positions_count,
        len(attachment_bytes),
    )
    # При включённой проверке черновика расписание ничего не публикует и не
    # отправляет: прайс остаётся черновиком до подтверждения оператором.
    publish_only = (
        delivery_mode == "auto"
        and not getattr(config, "emex_price_list_code", None)
        and not customer_pricelist_sends_email(config)
        and not customer_pricelist_requires_draft(config)
    )
    should_send = delivery_mode == "send" or (
        delivery_mode == "auto"
        and not publish_only
        and not customer_pricelist_requires_draft(config)
    )
    quality_control = generation_summary.get("quality_control") or {}
    quality_failed = bool(quality_control.get("enabled")) and (
        quality_control.get("status") == "failed"
    )
    if publish_only:
        # Рассылка клиенту выключена: прайс только становится действующим,
        # заказы клиента считаются по нему. Не прошедший контроль качества
        # прайс не публикуем.
        if quality_failed:
            customer_pricelist.generation_status = "draft"
            customer_pricelist.send_error = (
                "Публикация заблокирована: итоговый файл не прошёл контроль качества."
            )
        else:
            customer_pricelist.published_at = now_moscow()
            customer_pricelist.send_error = None
            logger.info(
                "Прайс клиента %s опубликован без рассылки: конфигурация %s, позиций %s",
                customer.name,
                config.id,
                customer_pricelist.positions_count,
            )
        session.add(customer_pricelist)
        await session.commit()
    if should_send and quality_failed:
        customer_pricelist.generation_status = "draft"
        customer_pricelist.send_error = (
            "Отправка заблокирована: итоговый файл не прошёл контроль качества."
        )
        session.add(customer_pricelist)
        await session.commit()
        if delivery_mode == "send":
            raise HTTPException(status_code=409, detail=customer_pricelist.send_error)
        should_send = False
    recipients = config.emails or (
        [customer.email_outgoing_price] if customer.email_outgoing_price else []
    )
    if should_send and not recipients and not getattr(config, "emex_price_list_code", None):
        # Расписание есть, получателей нет — это рабочий случай, а не
        # ошибка: клиент заказывает через сайт и прайс по почте не
        # получает. Весь конвейер отрабатывает, файл собирается, прайс
        # становится действующим, письмо не уходит. Без этого подбор под
        # заказ не видел наших аналогов и отказывал при товаре в
        # наличии — прайс для него просто не существовал.
        customer_pricelist.published_at = now_moscow()
        customer_pricelist.send_error = None
        should_send = False
        logger.info(
            "Прайс клиента %s собран без отправки: получатели не указаны "
            "(конфигурация %s, позиций %s)",
            customer.name,
            config.id,
            customer_pricelist.positions_count,
        )
        # Отметку «прайс действует» обязательно сохраняем. Без commit она
        # жила только в памяти: сессия планировщика закрывалась, прайс так и
        # оставался черновиком без published_at, подбор заказов не видел
        # опубликованного прайса, а регламент заново собирал его каждые
        # полчаса.
        session.add(customer_pricelist)
        await session.commit()
        if delivery_mode == "send":
            # Человек нажал «Отправить» — молчаливый «успех» вводит в
            # заблуждение: письмо никуда не ушло. Прайс при этом собран и
            # действует, поэтому сообщаем об этом отдельно.
            raise ValueError(
                "Прайс собран и опубликован, но письмо не отправлено: не указаны "
                "получатели. Заполните получателей в конфигурации прайса или "
                "email для исходящего прайса в карточке клиента."
            )
    if should_send:
        await _pricelist_progress(progress_callback, "Отправка прайса", 95)
        logger.debug("Calling send_pricelist")
        try:
            delivery_result = await send_pricelist(
                session=session,
                customer=customer,
                config=config,
                to_emails=recipients,
                df_excel=None,
                attachment_bytes=attachment_bytes,
                attachment_filename=customer_pricelist.artifact_filename,
                attachment_local_path=customer_pricelist.artifact_path,
                attachment_content_type=customer_pricelist.artifact_content_type,
                customer_pricelist_id=customer_pricelist.id,
                subject=f"Прайс лист {customer_pricelist.date}",
                body="Добрый день, высылаем Вам наш прайс-лист",
            )
            handled_at = now_moscow()
            if delivery_result in {"queued", "partially_sent"}:
                customer_pricelist.sent_at = None
                customer_pricelist.generation_status = delivery_result
            else:
                customer_pricelist.sent_at = handled_at
                customer_pricelist.published_at = handled_at
                customer_pricelist.generation_status = "sent"
                config.last_sent_at = handled_at
            customer_pricelist.send_error = None
        except Exception as exc:
            await session.refresh(customer_pricelist)
            customer_pricelist.generation_status = (
                "partially_sent"
                if customer_pricelist_has_successful_delivery(customer_pricelist)
                else "send_failed"
            )
            customer_pricelist.send_error = str(exc)
            session.add(customer_pricelist)
            await session.commit()
            raise
        session.add(customer_pricelist)
        session.add(config)
        await session.commit()
        logger.debug("Finished send_pricelist")

    autoparts_response = []
    for assoc in associations:
        autopart = AutoPartResponse.model_validate(assoc.autopart, from_attributes=True)
        autopart_in_pricelist = AutoPartInPricelist(
            autopart_id=assoc.autopart_id,
            quantity=assoc.quantity,
            price=float(assoc.price),
            autopart=autopart,
        )
        autoparts_response.append(autopart_in_pricelist)

    response = CustomerPriceListResponse(
        id=customer_pricelist.id,
        date=customer_pricelist.date,
        customer_id=customer.id,
        autoparts=autoparts_response,
        positions_count=customer_pricelist.positions_count,
        generation_status=customer_pricelist.generation_status,
        generated_at=customer_pricelist.generated_at,
        artifact_filename=customer_pricelist.artifact_filename,
        generation_summary=generation_summary,
    )
    return response


async def process_customer_pricelist(
    customer: Customer,
    request: CustomerPriceListCreate,
    session: AsyncSession,
    include_autoparts_response: bool = True,
    delivery_mode: str = "auto",
    progress_callback: Optional[Callable[[str, int], Awaitable[None]]] = None,
    lock_token: Optional[str] = None,
) -> CustomerPriceListResponse:
    """Generate one config at a time across HTTP and scheduler processes."""
    customer_id = int(request.customer_id)
    started_at = monotonic()
    logger.info(
        "Customer pricelist generation started: customer_id=%s config_id=%s mode=%s",
        customer_id, request.config_id, delivery_mode,
    )
    lock_token = lock_token or uuid.uuid4().hex
    locked_at = now_moscow()
    stale_before = locked_at - timedelta(hours=2)
    claimed_id = await session.scalar(
        update(CustomerPriceListConfig)
        .where(
            CustomerPriceListConfig.id == request.config_id,
            CustomerPriceListConfig.customer_id == customer_id,
            or_(
                CustomerPriceListConfig.generation_lock_token.is_(None),
                CustomerPriceListConfig.generation_locked_at.is_(None),
                CustomerPriceListConfig.generation_locked_at < stale_before,
            ),
        )
        .values(
            generation_lock_token=lock_token,
            generation_locked_at=locked_at,
        )
        .returning(CustomerPriceListConfig.id)
    )
    if claimed_id is None:
        await session.rollback()
        config_exists = await session.scalar(
            select(CustomerPriceListConfig.id).where(
                CustomerPriceListConfig.id == request.config_id,
                CustomerPriceListConfig.customer_id == customer_id,
            )
        )
        if config_exists is None:
            raise HTTPException(
                status_code=400,
                detail="No pricelist configuration found for the customer",
            )
        raise HTTPException(
            status_code=409,
            detail=(
                "Этот прайс уже формируется. Дождитесь завершения текущего "
                "запуска и обновите страницу."
            ),
        )
    await session.commit()

    try:
        locked_customer = await session.get(Customer, customer_id)
        if locked_customer is None:
            raise HTTPException(status_code=404, detail="Customer not found")
        result = await _process_customer_pricelist_unlocked(
            customer=locked_customer,
            request=request,
            session=session,
            include_autoparts_response=include_autoparts_response,
            delivery_mode=delivery_mode,
            progress_callback=progress_callback,
        )
        logger.info(
            "Customer pricelist generation completed: customer_id=%s config_id=%s "
            "pricelist_id=%s status=%s rows=%s duration_seconds=%.1f",
            customer_id, request.config_id, result.id, result.generation_status,
            result.positions_count, monotonic() - started_at,
        )
        return result
    except HTTPException:
        raise
    except Exception:
        logger.exception(
            "Customer pricelist generation failed: customer_id=%s config_id=%s "
            "duration_seconds=%.1f",
            customer_id, request.config_id, monotonic() - started_at,
        )
        raise
    finally:
        # The implementation intentionally commits its long stages. A token
        # prevents an old worker from clearing a newer lock after stale-lock
        # recovery, and rollback makes cleanup possible after any DB error.
        await session.rollback()
        await session.execute(
            update(CustomerPriceListConfig)
            .where(
                CustomerPriceListConfig.id == request.config_id,
                CustomerPriceListConfig.generation_lock_token == lock_token,
            )
            .values(generation_lock_token=None, generation_locked_at=None)
        )
        await session.commit()


def write_error_for_bulk(
    problem_items: dict,
    not_found: list,
    error_message: str,
    error: Optional[str] = None,
) -> None:
    record_str = {
        k: (v.decode("utf-8", errors="replace") if isinstance(v, bytes) else str(v))
        for k, v in problem_items.items()
    }
    not_found.append(
        {
            "record": record_str,
            "error": f"{error_message}: {error or 'Unknown error'}",
        }
    )


def check_start_and_finish_date(
    date_start: Optional[str], date_finish: Optional[str]
) -> tuple[datetime, datetime]:
    try:
        start_dt = datetime.fromisoformat(date_start) if date_start else datetime(2020, 1, 1)
        finish_dt = datetime.fromisoformat(date_finish) if date_finish else now_moscow()
        return start_dt, finish_dt
    except ValueError:
        raise HTTPException(
            status_code=400,
            detail="Invalid date format. Use YYYY-MM-DD or ISO format.",
        )

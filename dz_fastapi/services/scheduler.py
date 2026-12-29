# scheduler.py
import asyncio
import logging
import os
import re
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta

import aiofiles
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from fastapi import FastAPI, HTTPException
from sqlalchemy import delete, func, or_
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select
from sqlalchemy.orm import selectinload

from dz_fastapi.core.config import settings
from dz_fastapi.core.constants import (
    CONFIG_DATA_CUSTOMER,
    CONFIG_DATA_PROVIDER,
    CUSTOMER,
    CUSTOMER_IN,
    MAX_PRICE_LISTS,
    PROVIDER_IN,
)
from dz_fastapi.core.scheduler_settings import SCHEDULER_SETTING_DEFAULTS
from dz_fastapi.core.time import now_moscow
from dz_fastapi.crud.partner import (
    crud_customer,
    crud_customer_pricelist,
    crud_customer_pricelist_config,
    crud_pricelist,
    crud_provider,
    crud_provider_pricelist_config,
)
from dz_fastapi.crud.settings import (
    crud_customer_order_inbox_settings,
    crud_diadoc_integration_settings,
    crud_price_check_log,
    crud_price_check_schedule,
    crud_price_stale_alert,
    crud_scheduler_setting,
    crud_system_metric_snapshot,
)
from dz_fastapi.models.inventory import ReserveStatus, StockReserve
from dz_fastapi.models.notification import AppNotification
from dz_fastapi.models.partner import (
    Customer,
    CustomerPriceList,
    CustomerPriceListConfig,
    PriceList,
    Provider,
    ProviderPriceListConfig,
    ProviderPricelistReview,
    SupplierOrderMessage,
)
from dz_fastapi.models.partssoft import PartsSoftDocumentSnapshot
from dz_fastapi.models.price_control import PriceControlConfig
from dz_fastapi.models.settings import PriceListStaleAlert
from dz_fastapi.schemas.partner import (
    CustomerCreate,
    CustomerPriceListConfigCreate,
    CustomerPriceListCreate,
    ProviderCreate,
    ProviderPriceListConfigCreate,
)
from dz_fastapi.services import supplier_api, tiss_orders
from dz_fastapi.services.autopurchase import create_autopurchase_run, execute_next_autopurchase_run
from dz_fastapi.services.crosses import sync_automatic_oem_crosses
from dz_fastapi.services.customer_orders import (
    cleanup_order_error_files,
    cleanup_order_reports,
    collect_supplier_order_send_alerts,
    process_customer_orders,
    send_scheduled_supplier_orders,
)
from dz_fastapi.services.diadoc_documents import sync_diadoc_incoming_documents
from dz_fastapi.services.diadoc_events import (
    get_event_cursor,
    initialize_event_cursor,
    stage_event_cursor_boundary,
    sync_event_feed,
)
from dz_fastapi.services.diadoc_integration import get_diadoc_client_for_session
from dz_fastapi.services.diadoc_status import (
    EVENT_FEED_FRESH_WITHIN,
    EVENT_FEED_RECHECK_AFTER,
    refresh_diadoc_outgoing_statuses,
)
from dz_fastapi.services.email import get_emails
from dz_fastapi.services.email_retry import cleanup_email_log, retry_due_emails
from dz_fastapi.services.inbox_email import cleanup_inbox_emails, fetch_and_store_emails
from dz_fastapi.services.inbox_sync import priority_inbox_accounts
from dz_fastapi.services.monitoring import (
    build_snapshot_payload,
    get_monitor_summary,
    tracked_execution,
)
from dz_fastapi.services.monitoring_health import TABLE_SIZES_TRACE, table_stats
from dz_fastapi.services.notifications import create_admin_notifications, notify_admin_all
from dz_fastapi.services.one_c_enterprise_data import drop_inbox, process_exchange_directory
from dz_fastapi.services.one_c_enterprise_data_apply import apply_inbox
from dz_fastapi.services.one_c_enterprise_dispatch import dispatch_next
from dz_fastapi.services.order_timing import (
    OUTSIDE_WINDOW_SLOW_SECONDS,
    get_order_watch,
    get_overdue_supplier_responses,
    is_in_any_order_window,
)
from dz_fastapi.services.ozon_automation import run_ozon_fbs_task, run_ozon_stock_task
from dz_fastapi.services.ozon_carriage import run_ozon_carriage_task
from dz_fastapi.services.ozon_prices import run_ozon_price_task
from dz_fastapi.services.ozon_sync import sync_ozon_finance_task, sync_ozon_orders_task
from dz_fastapi.services.partssoft_exchange import process_product_outbox, sync_partssoft_documents
from dz_fastapi.services.partssoft_order_reconciliation import (
    sync_partssoft_orders,
    sync_partssoft_products,
    sync_partssoft_suppliers,
)
from dz_fastapi.services.partssoft_order_refresh import refresh_partssoft_orders
from dz_fastapi.services.partssoft_receipt_link import auto_link_recent_receipts
from dz_fastapi.services.placed_orders import (
    cleanup_old_tracking_history,
    sync_site_tracking_statuses,
)
from dz_fastapi.services.price_control import run_price_control
from dz_fastapi.services.pricelist_guard import describe_rounded_quantities
from dz_fastapi.services.pricelist_review_queue import (
    cleanup_completed_pricelist_review_files,
    process_next_provider_pricelist_review,
)
from dz_fastapi.services.process import (
    StaleCustomerPricelistSourcesError,
    customer_pricelist_requires_draft,
    describe_stale_customer_pricelist_sources,
    process_customer_pricelist,
    process_provider_pricelist,
)
from dz_fastapi.services.production_waves import create_scheduled_production_wave
from dz_fastapi.services.reclamations import cleanup_closed_reclamation_files
from dz_fastapi.services.relay_health import check_email_relay_health
from dz_fastapi.services.runtime_memory import process_rss_mb, trim_process_memory
from dz_fastapi.services.supplier_order_responses import (
    expire_document_missing_items,
    process_supplier_response_messages,
)
from dz_fastapi.services.supplier_workflow import mark_auto_refused_supplier_items
from dz_fastapi.services.telegram_delivery import deliver_telegram_outbox, server_delivery_enabled
from dz_fastapi.services.watchlist import send_watchlist_daily_notifications
from dz_fastapi.services.watchlist_site import check_watchlist_site
from dz_fastapi.services.wb_orders import run_wb_orders_task
from dz_fastapi.services.wb_stock import run_wb_stock_task
from dz_fastapi.services.yandex_orders import run_yandex_orders_task
from dz_fastapi.services.yandex_stock import run_yandex_stock_task
from dz_fastapi.services.zzap import run_zzap_orders_task

logger = logging.getLogger("dz_fastapi")
EMAIL_NAME_ORDER = os.getenv("EMAIL_NAME_ORDERS")
EMAIL_PASSWORD_ORDER = os.getenv("EMAIL_PASSWORD_ORDERS")
EMAIL_HOST_ORDER = os.getenv("EMAIL_HOST_ORDERS")
PRICELIST_STALE_ALERT_RETENTION_DAYS = int(os.getenv("PRICELIST_STALE_ALERT_RETENTION_DAYS", "7"))
RECLAMATION_ATTACHMENT_RETENTION_DAYS = int(
    os.getenv("RECLAMATION_ATTACHMENT_RETENTION_DAYS", "180")
)
CLEANUP_OLD_PRICELISTS_CATCH_UP_MINUTES = int(
    os.getenv("CLEANUP_OLD_PRICELISTS_CATCH_UP_MINUTES", "360")
)
SCHEDULER_CATCH_UP_MINUTES = {
    "watchlist_site_check": 180,
    "watchlist_notify": 180,
    "pricelist_stale_notify": 180,
    "cleanup_old_pricelists": CLEANUP_OLD_PRICELISTS_CATCH_UP_MINUTES,
    "pricelist_stale_cleanup": CLEANUP_OLD_PRICELISTS_CATCH_UP_MINUTES,
    "metrics_snapshot": 120,
    "dragonzap_production_waves": 60,
}
ENABLE_LEGACY_ZZAP_AUTO_SEND = os.getenv("ENABLE_LEGACY_ZZAP_AUTO_SEND", "0").strip().lower() in {
    "1",
    "true",
    "yes",
    "on",
}
PRICELIST_REVIEW_QUEUE_POLL_SECONDS = max(
    5,
    int(os.getenv("PRICELIST_REVIEW_QUEUE_POLL_SECONDS", "10")),
)
CUSTOMER_PRICELIST_RSS_SOFT_LIMIT_MB = max(
    512,
    int(os.getenv("CUSTOMER_PRICELIST_RSS_SOFT_LIMIT_MB", "5500")),
)
CUSTOMER_PRICELIST_RETRY_MINUTES = max(
    5,
    int(os.getenv("CUSTOMER_PRICELIST_RETRY_MINUTES", "30")),
)
PROVIDER_PRICELIST_RSS_SOFT_LIMIT_MB = max(
    512,
    int(os.getenv("PROVIDER_PRICELIST_RSS_SOFT_LIMIT_MB", "4500")),
)
PARTSSOFT_ORDER_SYNC_MINUTES = max(
    1,
    int(os.getenv("PARTSSOFT_ORDER_SYNC_MINUTES", "10")),
)
PARTSSOFT_ORDER_REFRESH_MINUTES = max(
    5,
    int(os.getenv("PARTSSOFT_ORDER_REFRESH_MINUTES", "20")),
)
PARTSSOFT_ORDER_SYNC_ENABLED = os.getenv("PARTSSOFT_ORDER_SYNC_ENABLED", "1").strip().lower() in {
    "1",
    "true",
    "yes",
    "on",
}
PARTSSOFT_PRODUCT_SYNC_HOURS = max(
    1,
    int(os.getenv("PARTSSOFT_PRODUCT_SYNC_HOURS", "6")),
)
# Полная сверка нужна только чтобы найти карточки, удалённые в Parts-Soft:
# инкрементальная их не видит. Удаляют их редко, а проход по ~200 тыс.
# карточек тяжёлый, поэтому по умолчанию — первая суббота месяца в 03:00
# (день недели + число 1–7 дают именно первую субботу).
PARTSSOFT_PRODUCT_FULL_SYNC_DAY_OF_WEEK = os.getenv(
    "PARTSSOFT_PRODUCT_FULL_SYNC_DAY_OF_WEEK", "sat"
)
PARTSSOFT_PRODUCT_FULL_SYNC_DAY = os.getenv("PARTSSOFT_PRODUCT_FULL_SYNC_DAY", "1-7")
PARTSSOFT_PRODUCT_FULL_SYNC_HOUR = min(
    23, max(0, int(os.getenv("PARTSSOFT_PRODUCT_FULL_SYNC_HOUR", "3")))
)
PARTSSOFT_PRODUCT_SYNC_ENABLED = os.getenv(
    "PARTSSOFT_PRODUCT_SYNC_ENABLED", "1"
).strip().lower() in {"1", "true", "yes", "on"}
PARTSSOFT_PRODUCT_OUTBOX_MINUTES = max(
    1,
    int(os.getenv("PARTSSOFT_PRODUCT_OUTBOX_MINUTES", "5")),
)
PARTSSOFT_DOCUMENT_SYNC_MINUTES = max(
    5,
    int(os.getenv("PARTSSOFT_DOCUMENT_SYNC_MINUTES", "30")),
)
PARTSSOFT_DOCUMENT_SYNC_ENABLED = os.getenv(
    "PARTSSOFT_DOCUMENT_SYNC_ENABLED", "1"
).strip().lower() in {"1", "true", "yes", "on"}
_partssoft_product_sync_lock = asyncio.Lock()
PARTSSOFT_PRODUCT_OUTBOX_BATCH = int(os.getenv("PARTSSOFT_PRODUCT_OUTBOX_BATCH", "100"))


def _env_int_with_min(
    name: str,
    default: int,
    min_value: int = 1,
    max_value: int = 59,
) -> int:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        value = int(str(raw).strip())
    except (TypeError, ValueError):
        logger.warning(
            "Invalid integer env %s=%r. Using default=%s",
            name,
            raw,
            default,
        )
        return default
    if value < min_value or value > max_value:
        logger.warning(
            "Out-of-range env %s=%s. Clamping to [%s, %s].",
            name,
            value,
            min_value,
            max_value,
        )
    return max(min_value, min(value, max_value))


CUSTOMER_ORDERS_CHECK_MINUTES = _env_int_with_min("SCHED_CUSTOMER_ORDERS_EVERY_MINUTES", 2)
SUPPLIER_RESPONSES_CHECK_MINUTES = _env_int_with_min("SCHED_SUPPLIER_RESPONSES_EVERY_MINUTES", 2)
FETCH_INBOX_EMAILS_MINUTES = _env_int_with_min("SCHED_FETCH_INBOX_EVERY_MINUTES", 30)
SUPPLIER_DOCUMENTS_CHECK_MINUTES = _env_int_with_min("SCHED_SUPPLIER_DOCUMENTS_EVERY_MINUTES", 30)
SUPPLIER_RESPONSES_TASK_TIMEOUT_SEC = _env_int_with_min(
    "SUPPLIER_RESPONSES_TASK_TIMEOUT_SEC",
    1200,
    min_value=60,
    max_value=3600,
)
SUPPLIER_DOCUMENTS_TASK_TIMEOUT_SEC = _env_int_with_min(
    "SUPPLIER_DOCUMENTS_TASK_TIMEOUT_SEC",
    2700,
    min_value=60,
    max_value=3500,
)
FETCH_INBOX_TASK_TIMEOUT_SEC = _env_int_with_min(
    "FETCH_INBOX_TASK_TIMEOUT_SEC",
    1200,
    min_value=60,
    max_value=3500,
)
DIADOC_INBOUND_SYNC_MINUTES = _env_int_with_min(
    "SCHED_DIADOC_INBOUND_EVERY_MINUTES", 15, min_value=5, max_value=59
)
DIADOC_OUTBOUND_STATUS_MINUTES = _env_int_with_min(
    "SCHED_DIADOC_OUTBOUND_STATUS_EVERY_MINUTES",
    30,
    min_value=5,
    max_value=59,
)
PRICE_PROVIDER_PROCESS_PARALLELISM = _env_int_with_min(
    "PRICE_PROVIDER_PROCESS_PARALLELISM", 1, min_value=1, max_value=4
)
AUTOPURCHASE_QUEUE_POLL_SECONDS = _env_int_with_min(
    "AUTOPURCHASE_QUEUE_POLL_SECONDS", 15, min_value=5, max_value=300
)
# How long to "slow poll" for orders when outside expected windows (minutes)
ORDERS_SLOW_POLL_MINUTES = _env_int_with_min(
    "SCHED_ORDERS_SLOW_POLL_MINUTES", 20, min_value=5, max_value=59
)


def _cron_minute_for_interval(interval: int) -> str:
    # Cron */59 means :00 and :59, not a true 59-minute interval. For an
    # hourly cadence use one stable start at the beginning of each hour.
    return "0" if interval >= 59 else f"*/{interval}"


def _process_rss_mb() -> float | None:
    return process_rss_mb()


async def _notify_scheduler_issue(
    session: AsyncSession,
    *,
    subject: str,
    text: str,
) -> None:
    try:
        await session.rollback()
        await create_admin_notifications(
            session=session,
            title=subject,
            message=text,
            level="error",
            link="/admin/settings",
        )
    except Exception as exc:
        logger.error(
            "Failed to create scheduler app notification: %s",
            exc,
            exc_info=True,
        )


async def _close_stale_supplier_response_messages(
    session: AsyncSession,
) -> tuple[int, int]:
    settings = await crud_customer_order_inbox_settings.get_or_create(session=session)
    auto_close_enabled = bool(
        getattr(
            settings,
            "supplier_response_auto_close_stale_enabled",
            True,
        )
    )
    stale_days = max(
        1,
        int(getattr(settings, "supplier_response_stale_days", 7) or 7),
    )
    if not auto_close_enabled:
        return 0, stale_days

    cutoff_dt = now_moscow() - timedelta(days=stale_days)
    rows = (
        (
            await session.execute(
                select(SupplierOrderMessage).where(
                    SupplierOrderMessage.message_type.in_(["IMPORT_ERROR", "RETRY_PENDING"]),
                    SupplierOrderMessage.received_at <= cutoff_dt,
                )
            )
        )
        .scalars()
        .all()
    )
    if not rows:
        return 0, stale_days

    closed_note = f"Автозакрыто как устаревшее: старше {stale_days} дн."
    for row in rows:
        details = str(row.import_error_details or "").strip()
        if details:
            if closed_note not in details:
                row.import_error_details = (f"{details}; {closed_note}")[:500]
        else:
            row.import_error_details = closed_note[:500]
        row.message_type = "IGNORED"
        session.add(row)
    await session.commit()
    return len(rows), stale_days


async def expire_reserves_task(app: FastAPI):
    """Переводит ACTIVE резервы с истёкшим expires_at в статус EXPIRED."""
    async with new_session_from_app(app) as session:
        now = now_moscow()
        stmt = select(StockReserve).where(
            StockReserve.status == ReserveStatus.ACTIVE,
            StockReserve.expires_at.isnot(None),
            StockReserve.expires_at <= now,
        )
        rows = (await session.execute(stmt)).scalars().all()
        if rows:
            for reserve in rows:
                reserve.status = ReserveStatus.EXPIRED
            await session.commit()
            logger.info("expire_reserves: expired %d reserves", len(rows))


async def process_autopurchase_runs_task(app: FastAPI):
    async with new_session_from_app(app) as session:
        run_id = await execute_next_autopurchase_run(session)
    if run_id is not None:
        logger.info("Processed autopurchase run id=%s", run_id)


async def evaluate_autopurchase_forecast_task(app: FastAPI):
    """Ежедневная сверка «план vs факт» по созревшим снимкам прогноза."""
    from dz_fastapi.services.autopurchase_feedback import evaluate_due_forecast_snapshots

    async with new_session_from_app(app) as session:
        try:
            stats = await evaluate_due_forecast_snapshots(session)
            if int(stats.get("evaluated") or 0) > 0:
                logger.info("Autopurchase plan/fact evaluation: %s", stats)
        except Exception as exc:
            await session.rollback()
            logger.error(
                "Autopurchase plan/fact evaluation failed: %s",
                exc,
                exc_info=True,
            )


AUTOPURCHASE_NIGHT_RUN_ENABLED = str(
    os.getenv("AUTOPURCHASE_NIGHT_RUN_ENABLED", "0")
).strip().lower() in {"1", "true", "yes", "on"}


async def auto_create_autopurchase_run_task(app: FastAPI):
    """Ночной автозапуск расчёта автозаказа (draft_only).

    Сейчас выключен по умолчанию: ручной запуск остаётся основным сценарием,
    но режим можно вернуть через AUTOPURCHASE_NIGHT_RUN_ENABLED=1.
    """
    if not AUTOPURCHASE_NIGHT_RUN_ENABLED:
        return
    async with new_session_from_app(app) as session:
        try:
            run_data = await create_autopurchase_run(
                session=session,
                initiated_by_user_id=None,
                mode="draft_only",
                limit=1000,
                trigger_source="scheduled",
            )
            logger.info(
                "Night autopurchase run created: id=%s",
                run_data.get("id"),
            )
        except ValueError as exc:
            logger.info("Night autopurchase run skipped: %s", exc)
        except Exception as exc:
            logger.error(
                "Night autopurchase run failed to start: %s",
                exc,
                exc_info=True,
            )


async def create_dragonzap_production_wave_task(app: FastAPI):
    """Create and reserve a DragonZap wave at configured Moscow cutoffs."""

    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="dragonzap_production_waves",
        job_name="Create DragonZap production wave",
    ) as trace:
        async with new_session_from_app(app) as session:
            try:
                should_run, setting = await _should_run_scheduled_job(
                    session,
                    "dragonzap_production_waves",
                )
                if not should_run:
                    trace.details["skipped_by_scheduler_setting"] = True
                    return
                wave = await create_scheduled_production_wave(
                    session,
                    cutoff_at=now_moscow(),
                )
                wave_summary = (
                    {
                        "wave_id": wave.id,
                        "wave_number": wave.number,
                        "wave_status": wave.status.value,
                        "planned_quantity": wave.total_planned_quantity,
                        "error": wave.error_message,
                    }
                    if wave is not None
                    else None
                )
                await session.commit()
                trace.details["created"] = wave_summary is not None
                if wave_summary is not None:
                    trace.details.update(wave_summary)
                    if wave_summary["error"]:
                        await create_admin_notifications(
                            session=session,
                            title=(
                                "Волна DragonZap " f"{wave_summary['wave_number']} требует проверки"
                            ),
                            message=wave_summary["error"],
                            level="warning",
                            link="/warehouse/production-waves",
                            commit=False,
                        )
                        await session.commit()
                if setting:
                    await _mark_scheduler_ran(session, setting, now_moscow())
            except Exception as exc:
                await session.rollback()
                logger.error(
                    "Error in create_dragonzap_production_wave_task: %s",
                    exc,
                    exc_info=True,
                )
                trace.details["error"] = str(exc)[:2000]
                trace.details["__trace_status"] = "error"
                await _notify_scheduler_issue(
                    session,
                    subject="Ошибка формирования волны DragonZap",
                    text=f"Регламент не сформировал производственную волну.\n{exc}",
                )


async def process_provider_pricelist_review_queue_task(app: FastAPI):
    async with new_session_from_app(app) as session:
        review_id = await process_next_provider_pricelist_review(session)
    if review_id is not None:
        trim_process_memory(
            logger,
            context=f"provider pricelist review queue review_id={review_id}",
        )


async def sync_partssoft_orders_task(app: FastAPI):
    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="partssoft_order_sync",
        job_name="Sync Parts-Soft customer orders",
    ) as trace:
        async with new_session_from_app(app) as session:
            result = await sync_partssoft_orders(session, days=1)
            trace.details.update(result)
            logger.info("Parts-Soft order sync completed: %s", result)


async def refresh_partssoft_orders_task(app: FastAPI):
    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="partssoft_order_refresh",
        job_name="Refresh Parts-Soft order states",
    ) as trace:
        async with new_session_from_app(app) as session:
            result = await refresh_partssoft_orders(session)
            result["receipt_links"] = await auto_link_recent_receipts(session)
            trace.details.update(result)
            logger.info("Parts-Soft order refresh completed: %s", result)


async def sync_partssoft_products_task(app: FastAPI):
    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="partssoft_product_sync",
        job_name="Sync Parts-Soft product cards",
    ) as trace:
        async with _partssoft_product_sync_lock:
            async with new_session_from_app(app) as session:
                try:
                    supplier_result = await sync_partssoft_suppliers(session)
                    logger.info("Parts-Soft supplier sync completed: %s", supplier_result)
                except Exception as exc:
                    await session.rollback()
                    supplier_result = {"error": str(exc)}
                    logger.exception("Parts-Soft supplier sync failed")
                product_result = await sync_partssoft_products(session)
                trace.details.update({"suppliers": supplier_result, "products": product_result})
                logger.info("Parts-Soft product sync completed: %s", product_result)


async def sync_partssoft_products_full_task(app: FastAPI):
    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="partssoft_product_full_sync",
        job_name="Full Parts-Soft product reconciliation",
    ) as trace:
        async with _partssoft_product_sync_lock:
            async with new_session_from_app(app) as session:
                result = await sync_partssoft_products(session, full=True)
                trace.details.update(result)
                logger.info(
                    "Parts-Soft full product reconciliation completed: %s",
                    result,
                )


async def process_partssoft_product_outbox_task(app: FastAPI):
    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="partssoft_product_outbox",
        job_name="Send local product changes to Parts-Soft",
    ) as trace:
        async with new_session_from_app(app) as session:
            result = await process_product_outbox(session, limit=PARTSSOFT_PRODUCT_OUTBOX_BATCH)
            trace.details.update(result)
            if result.get("processed"):
                logger.info("Parts-Soft product outbox processed: %s", result)


async def sync_partssoft_documents_task(app: FastAPI):
    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="partssoft_document_sync",
        job_name="Import Parts-Soft invoices",
    ) as trace:
        async with new_session_from_app(app) as session:
            existing = await session.scalar(select(func.count(PartsSoftDocumentSnapshot.id)))
            result = await sync_partssoft_documents(
                session,
                days=30 if not existing else 2,
            )
            trace.details.update(result)
            logger.info("Parts-Soft documents synchronized: %s", result)


async def process_manual_customer_pricelists_task(app: FastAPI):
    from dz_fastapi.services.customer_pricelist_jobs import run_pricelist_jobs

    await run_pricelist_jobs(app.state.session_factory)


async def process_one_c_enterprise_handshake_task(app: FastAPI):
    """Handle UNF headers, then advance one configured outgoing document."""
    try:
        result = await asyncio.to_thread(process_exchange_directory)
    except Exception:
        logger.exception("EnterpriseData handshake poll failed")
        return
    if result.get("response_file") and not result.get("note"):
        logger.info("EnterpriseData handshake response: %s", result["response_file"])
    try:
        async with app.state.session_factory() as session:
            received = await apply_inbox(session)
            await session.commit()
        if received["acknowledge_messages"]:
            await asyncio.to_thread(drop_inbox, received["acknowledge_messages"])
        if received["foreign"]:
            logger.warning(
                "EnterpriseData: %s foreign UNF documents journaled",
                received["foreign"],
            )
        if received["messages"]:
            logger.info("EnterpriseData numbers received from UNF: %s", received)
    except Exception:
        logger.exception("EnterpriseData receive failed")
    try:
        async with app.state.session_factory() as session:
            outcome = await dispatch_next(session)
            await session.commit()
            if outcome.get("sent_event_id"):
                logger.info("EnterpriseData auto-send: %s", outcome)
            elif outcome.get("error_event_id"):
                logger.warning("EnterpriseData auto-send: %s", outcome)
    except Exception:
        logger.exception("EnterpriseData auto-send failed")
    try:
        from dz_fastapi.services.one_c_exchange_health import notify_exchange_stall

        async with app.state.session_factory() as session:
            health = await notify_exchange_stall(session)
            if health["notified"]:
                logger.warning(
                    "EnterpriseData exchange health: %s",
                    health["reasons"] + health["warnings"],
                )
    except Exception:
        logger.exception("EnterpriseData stall check failed")
    try:
        from dz_fastapi.services.one_c_exchange_health import notify_daily_posting_gaps

        async with app.state.session_factory() as session:
            if await notify_daily_posting_gaps(session):
                await session.commit()
    except Exception:
        logger.exception("1C daily posting summary failed")


async def process_one_c_inbound_documents_task(app: FastAPI):
    from dz_fastapi.services.one_c_enterprise_dispatch import lock_enterprise_dispatch
    from dz_fastapi.services.one_c_inbound_documents import import_ready_documents

    try:
        async with app.state.session_factory() as session:
            await lock_enterprise_dispatch(session)
            result = await import_ready_documents(session)
            await session.commit()
        if result.get("created"):
            logger.info("UNF inbound operational documents: %s", result)
    except Exception:
        logger.exception("UNF inbound document import failed")


def start_scheduler(app: FastAPI):
    scheduler = AsyncIOScheduler()
    scheduler.configure(
        timezone="Europe/Moscow",
        job_defaults={
            "coalesce": True,  # Несколько пропущенных триггеров → 1 запуск,
            # не очередь. Если задача опоздала на 5 минут,
            # она запустится 1 раз, а не 20.
            "max_instances": 1,  # Никогда не запускать параллельные копии.
            "misfire_grace_time": None,  # Запускать всегда, без ограничения по
            # времени опоздания. Вместо "was missed"
            # задача встаёт в очередь и выполняется
            # как только event loop освободится.
        },
    )

    handshake_poll_seconds = max(0, int(os.getenv("ONE_C_ED_HANDSHAKE_POLL_SECONDS", "60")))
    if handshake_poll_seconds:
        scheduler.add_job(
            func=process_one_c_enterprise_handshake_task,
            trigger="interval",
            args=[app],
            id="one_c_enterprise_handshake",
            name="Process 1C EnterpriseData handshake messages",
            seconds=handshake_poll_seconds,
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )

    scheduler.add_job(
        func=process_one_c_inbound_documents_task,
        trigger="interval",
        args=[app],
        id="one_c_inbound_documents",
        name="Create operational documents received from UNF",
        seconds=60,
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )

    scheduler.add_job(
        func=process_manual_customer_pricelists_task,
        trigger="interval",
        args=[app],
        id="manual_customer_pricelists",
        name="Process manual customer pricelist queue",
        seconds=10,
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        next_run_time=now_moscow(),
    )

    scheduler.add_job(
        func=process_autopurchase_runs_task,
        trigger="interval",
        args=[app],
        id="process_autopurchase_runs",
        name="Process queued autopurchase runs",
        seconds=AUTOPURCHASE_QUEUE_POLL_SECONDS,
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        next_run_time=now_moscow(),
    )

    scheduler.add_job(
        func=process_provider_pricelist_review_queue_task,
        trigger="interval",
        args=[app],
        id="process_provider_pricelist_review_queue",
        name="Publish approved provider pricelists",
        seconds=PRICELIST_REVIEW_QUEUE_POLL_SECONDS,
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        next_run_time=now_moscow(),
    )
    if PARTSSOFT_ORDER_SYNC_ENABLED:
        scheduler.add_job(
            func=sync_partssoft_orders_task,
            trigger="interval",
            args=[app],
            id="partssoft_order_sync",
            name="Sync Parts-Soft orders for the last 24 hours",
            minutes=PARTSSOFT_ORDER_SYNC_MINUTES,
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
        scheduler.add_job(
            func=refresh_partssoft_orders_task,
            trigger="interval",
            args=[app],
            id="partssoft_order_refresh",
            name="Refresh states of recent Parts-Soft orders",
            minutes=PARTSSOFT_ORDER_REFRESH_MINUTES,
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
    if PARTSSOFT_PRODUCT_SYNC_ENABLED:
        scheduler.add_job(
            func=sync_partssoft_products_task,
            trigger="interval",
            args=[app],
            id="partssoft_product_sync",
            name="Sync Parts-Soft product cards",
            hours=PARTSSOFT_PRODUCT_SYNC_HOURS,
            replace_existing=True,
            max_instances=1,
            coalesce=True,
            next_run_time=now_moscow(),
        )
        scheduler.add_job(
            func=process_partssoft_product_outbox_task,
            trigger="interval",
            args=[app],
            id="partssoft_product_outbox",
            name="Send local product changes to Parts-Soft",
            minutes=PARTSSOFT_PRODUCT_OUTBOX_MINUTES,
            replace_existing=True,
            max_instances=1,
            coalesce=True,
            next_run_time=now_moscow(),
        )
        scheduler.add_job(
            func=sync_partssoft_products_full_task,
            trigger="cron",
            args=[app],
            id="partssoft_product_full_sync",
            name="Full Parts-Soft product reconciliation",
            day_of_week=PARTSSOFT_PRODUCT_FULL_SYNC_DAY_OF_WEEK,
            day=PARTSSOFT_PRODUCT_FULL_SYNC_DAY,
            hour=PARTSSOFT_PRODUCT_FULL_SYNC_HOUR,
            minute=0,
            second=0,
            replace_existing=True,
            max_instances=1,
            coalesce=True,
            # Перезапуск сервера в ночь сверки не должен отменять её на месяц
            misfire_grace_time=6 * 3600,
        )
    if PARTSSOFT_DOCUMENT_SYNC_ENABLED:
        scheduler.add_job(
            func=sync_partssoft_documents_task,
            trigger="interval",
            args=[app],
            id="partssoft_document_sync",
            name="Import Parts-Soft invoices",
            minutes=PARTSSOFT_DOCUMENT_SYNC_MINUTES,
            replace_existing=True,
            max_instances=1,
            coalesce=True,
            next_run_time=now_moscow(),
        )

    # Ночной автозапуск расчёта автозаказа выключен по умолчанию: сейчас
    # используем ручной запуск, а очередь ниже продолжает исполнять такие runs.
    if AUTOPURCHASE_NIGHT_RUN_ENABLED:
        scheduler.add_job(
            func=auto_create_autopurchase_run_task,
            trigger="cron",
            args=[app],
            id="auto_create_autopurchase_run",
            name="Create night autopurchase run",
            hour=5,
            minute=30,
            second=0,
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
    else:
        logger.info("Night autopurchase run disabled via " "AUTOPURCHASE_NIGHT_RUN_ENABLED.")

    # Контур «план vs факт»: ежедневная оценка созревших снимков прогноза
    # автозаказа (работает и при ручных запусках).
    scheduler.add_job(
        func=evaluate_autopurchase_forecast_task,
        trigger="cron",
        args=[app],
        id="evaluate_autopurchase_forecast",
        name="Evaluate autopurchase plan vs fact",
        hour=6,
        minute=15,
        second=0,
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )

    # ── РАСПИСАНИЕ ПО ВРЕМЕННЫМ ОКНАМ (московское время) ────────────────────
    # Все часы — московское время (timezone='Europe/Moscow').
    # Задачи разнесены по секундам старта (second=N) чтобы не создавать
    # «гром стада» на первой секунде каждой минуты.
    #
    # Приоритеты нагрузки:
    #   1. Заказы клиентов — критичные; интенсивно в 08–10 и 13–16 МСК,
    #      фоново только вне вечернего окна сотрудников.
    #   2. Ответы поставщиков — регулярно весь день, чтобы срок молчаливого
    #      подтверждения отсчитывался от фактической отправки.
    #   3. Документы поставщиков, Диадок, inbox — рабочий день 09–18 МСК.
    #   4. Прайсы поставщиков и трекинг сайта — только ночью, без старта
    #      в вечернее окно 19:00–00:30 МСК.
    #   5. Технические задачи очистки — 02–04 МСК (минимум активности).

    # ── 1. Заказы клиентов ────────────────────────────────────────────────
    # Цикл 1: 08:XX–09:XX МСК — интенсивный (каждые N мин); хвост до 10:30 ниже
    scheduler.add_job(
        func=download_customer_orders_task,
        trigger="cron",
        args=[app],
        id="download_customer_orders_cycle1",
        name="Download customer orders — цикл 1 (08–10 МСК)",
        hour="8-9",
        minute=_cron_minute_for_interval(CUSTOMER_ORDERS_CHECK_MINUTES),
        second=15,
        replace_existing=True,
    )
    # Продолжение цикла 1: 10:00–10:29 МСК. Ключевой клиент присылает заказ
    # около 10:00, и фоновый режим (раз в 20 минут) успевал его пропустить.
    scheduler.add_job(
        func=download_customer_orders_task,
        trigger="cron",
        args=[app],
        id="download_customer_orders_cycle1_tail",
        name="Download customer orders — цикл 1, хвост (10:00–10:29 МСК)",
        hour=10,
        minute=(
            f"0-29/{CUSTOMER_ORDERS_CHECK_MINUTES}"
            if CUSTOMER_ORDERS_CHECK_MINUTES < 30
            else "0"
        ),
        second=15,
        replace_existing=True,
    )
    # Цикл 2: 13:XX–15:XX МСК — интенсивный
    scheduler.add_job(
        func=download_customer_orders_task,
        trigger="cron",
        args=[app],
        id="download_customer_orders_cycle2",
        name="Download customer orders — цикл 2 (13–16 МСК)",
        hour="13-15",
        minute=_cron_minute_for_interval(CUSTOMER_ORDERS_CHECK_MINUTES),
        second=15,
        replace_existing=True,
    )
    # Фоновый режим: вне циклов и вне вечернего окна сотрудников.
    # Вечер 19:00–00:30 МСК оставляем свободным от этого регламента.
    scheduler.add_job(
        func=download_customer_orders_task,
        trigger="cron",
        args=[app],
        id="download_customer_orders_bg",
        name="Download customer orders — фон (вне циклов)",
        hour="1-7,11-12,16-18",
        minute=_cron_minute_for_interval(ORDERS_SLOW_POLL_MINUTES),
        second=15,
        replace_existing=True,
    )
    # В 10 часов фон включается только со второй половины часа
    # (до 10:30 работает хвост цикла 1).
    if ORDERS_SLOW_POLL_MINUTES < 30:
        scheduler.add_job(
            func=download_customer_orders_task,
            trigger="cron",
            args=[app],
            id="download_customer_orders_bg_10h",
            name="Download customer orders — фон (10:30–10:59 МСК)",
            hour=10,
            minute=f"30-59/{ORDERS_SLOW_POLL_MINUTES}",
            second=15,
            replace_existing=True,
        )

    # ── 2. Ответы поставщиков ─────────────────────────────────────────────
    # Проверяем почту перед каждым решением по правилу 30 + 15 минут.
    scheduler.add_job(
        func=process_supplier_responses_task,
        trigger="cron",
        args=[app],
        id="process_supplier_responses_active",
        name="Process supplier responses — every day",
        minute=_cron_minute_for_interval(SUPPLIER_RESPONSES_CHECK_MINUTES),
        second=25,
        replace_existing=True,
    )

    # ── 3. Документы поставщиков (УПД/накладные) ─────────────────────────
    # Рабочий день 09–17 МСК, каждые N мин
    scheduler.add_job(
        func=process_supplier_documents_task,
        trigger="cron",
        args=[app],
        id="process_supplier_documents",
        name="Process supplier documents (УПД/накладные)",
        hour="9-17",
        minute=_cron_minute_for_interval(SUPPLIER_DOCUMENTS_CHECK_MINUTES),
        second=35,
        replace_existing=True,
    )
    scheduler.add_job(
        func=expire_supplier_document_remainders_task,
        trigger="cron",
        args=[app],
        id="expire_supplier_document_remainders",
        name="Reject customer-order remainders after document grace period",
        minute=_cron_minute_for_interval(SUPPLIER_RESPONSES_CHECK_MINUTES),
        second=45,
        replace_existing=True,
    )
    scheduler.add_job(
        func=refresh_fulfillment_states_task,
        trigger="cron",
        args=[app],
        id="refresh_fulfillment_states",
        name="Refresh customer order shipped status",
        hour="8-21",
        minute="*/10",
        second=20,
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )
    scheduler.add_job(
        func=close_wholesale_orders_task,
        trigger="cron",
        args=[app],
        id="close_wholesale_orders",
        name="Reject unreceived wholesale order items at 21:00",
        hour=21,
        minute=0,
        second=0,
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )

    # ── 4. Прайсы поставщиков ─────────────────────────────────────────────
    # Проверяем почту регулярно: новые прайсы могут прийти после ночного прогона.
    # Без новых писем тяжёлая обработка не запускается.
    scheduler.add_job(
        func=download_price_provider_task,
        trigger="cron",
        args=[app],
        id="download_price_provider_regular",
        name="Download price provider — every 15 min",
        minute="*/15",
        second=0,
        jitter=10,
        replace_existing=True,
    )
    # Ночная синхронизация автокроссов Dragonzap/original.
    scheduler.add_job(
        func=sync_auto_oem_crosses_task,
        trigger="cron",
        args=[app],
        id="sync_auto_oem_crosses",
        name="Sync automatic Dragonzap/original crosses",
        hour=2,
        minute=10,
        second=0,
        replace_existing=True,
    )

    scheduler.add_job(
        import_emex_orders_task, "interval", args=[app], minutes=10,
        id="emex_import_orders", replace_existing=True, max_instances=1, coalesce=True,
    )

    scheduler.add_job(
        prepare_emex_stickers_task, "interval", args=[app], seconds=15,
        id="emex_prepare_stickers", replace_existing=True, max_instances=1, coalesce=True,
    )

    # ── 5. Отправка прайсов клиентам ─────────────────────────────────────
    # Проверяем пользовательские расписания круглосуточно каждую минуту.
    # Тяжёлая генерация запускается только когда наступило время конфигурации.
    scheduler.add_job(
        func=send_scheduled_customer_pricelists_task,
        trigger="cron",
        args=[app],
        id="send_customer_pricelists",
        name="Send scheduled customer pricelists",
        hour="0-23",
        minute="*",
        second=5,
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )
    scheduler.add_job(
        func=check_email_relay_health_task,
        trigger="cron",
        args=[app],
        id="check_email_relay_health",
        name="Check external email relay health",
        minute="*",
        second=45,
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )

    # ── 6. Контроль цен ───────────────────────────────────────────────────
    # Рабочий день 08–18 МСК, каждые 5 мин
    scheduler.add_job(
        func=price_control_run_task,
        trigger="cron",
        args=[app],
        id="price_control_run",
        name="Price control run",
        hour="8-18",
        minute="*/5",
        second=10,
        replace_existing=True,
    )

    # ── 7. Алерты тайминга заказов ────────────────────────────────────────
    # 07–20 МСК, каждые 2 мин (вне рабочих часов нет смысла)
    scheduler.add_job(
        func=check_order_timing_alerts_task,
        trigger="cron",
        args=[app],
        id="check_order_timing_alerts",
        name="Check missing orders and supplier responses",
        hour="7-20",
        minute="*/2",
        second=45,
        replace_existing=True,
    )

    # ── 8. Синхронизация Диадок-входящих ─────────────────────────────────
    # Рабочий день 09–18 МСК, каждые N мин
    scheduler.add_job(
        func=sync_diadoc_inbound_task,
        trigger="cron",
        args=[app],
        id="sync_diadoc_inbound",
        name="Sync Diadoc inbound documents",
        hour="9-18",
        minute=_cron_minute_for_interval(DIADOC_INBOUND_SYNC_MINUTES),
        second=55,
        replace_existing=True,
    )

    # ── 8b. Статусы исходящих Диадок-документов ──────────────────────────
    # Рабочий день 09–19 МСК, каждые N мин
    scheduler.add_job(
        func=sync_diadoc_outbound_status_task,
        trigger="cron",
        args=[app],
        id="sync_diadoc_outbound_status",
        name="Refresh Diadoc outgoing document statuses",
        hour="9-19",
        minute=_cron_minute_for_interval(DIADOC_OUTBOUND_STATUS_MINUTES),
        second=25,
        replace_existing=True,
    )

    # ── 8b1. Конвейер УПД: черновики по проведённым реализациям ──────────
    scheduler.add_job(
        func=auto_draft_outgoing_upd_task,
        trigger="cron",
        args=[app],
        id="auto_draft_outgoing_upd",
        name="Create UPD drafts for posted shipments",
        hour="8-20",
        minute="*/3",
        second=40,
        replace_existing=True,
    )

    scheduler.add_job(
        func=poll_gis_withdrawals_task,
        trigger="interval",
        minutes=3,
        args=[app],
        id="poll_gis_withdrawals",
        name="Check GIS MT withdrawals",
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )

    # ── 8b2. Напоминание о входе в ГИС МТ (токен живёт ~10 часов) ────────
    scheduler.add_job(
        func=remind_gis_mt_login_task,
        trigger="cron",
        args=[app],
        id="remind_gis_mt_login",
        name="Remind admins to sign in to GIS MT",
        hour="9,13",
        minute=10,
        replace_existing=True,
    )

    # ── 8c. Перепроверка поступлений: привязка к поздним заказам ──────────
    # Рабочий день 08–19 МСК, каждые 30 мин (запрос лёгкий: только
    # поставщики с неполученными складскими позициями заказов)
    scheduler.add_job(
        func=relink_recent_receipts_task,
        trigger="cron",
        args=[app],
        id="relink_recent_receipts",
        name="Relink recent receipts to supplier orders",
        hour="8-19",
        minute="10,40",
        replace_existing=True,
    )

    # ── 8c. Приём рекламаций из почты ────────────────────────────────────
    # Рабочий день 09–19 МСК, каждые 15 мин (задача сама выходит, если
    # не настроен ящик с назначением «reclamation»).
    scheduler.add_job(
        func=sync_reclamations_task,
        trigger="cron",
        args=[app],
        id="sync_reclamations",
        name="Sync reclamations mailbox",
        hour="9-19",
        minute="*/15",
        second=35,
        replace_existing=True,
    )

    # Напоминания поставщикам, не ответившим на запрос о возврате.
    scheduler.add_job(
        func=remind_reclamation_suppliers_task,
        trigger="cron",
        args=[app],
        id="remind_reclamation_suppliers",
        name="Remind suppliers about return requests",
        day_of_week="mon-fri",
        hour=10,
        minute=20,
        replace_existing=True,
    )

    # Закупочные цены в 1С: по ним товар передаётся от ООО к ИП.
    scheduler.add_job(
        func=export_cost_prices_to_1c_task,
        trigger="cron",
        args=[app],
        id="export_cost_prices_to_1c",
        name="Send purchase prices to 1C",
        minute=35,
        replace_existing=True,
    )

    # ── 9. Watchlist — проверка сайта ─────────────────────────────────────
    # Ночь 01–07 МСК (guard в задаче дополнительно ограничивает по настройкам)
    scheduler.add_job(
        func=check_watchlist_site_task,
        trigger="cron",
        args=[app],
        id="check_watchlist_site",
        name="Check watchlist site offers",
        hour="1-7",
        minute="*/10",
        second=20,
        replace_existing=True,
    )

    # ── 10. Watchlist — уведомления ──────────────────────────────────────
    # 08–22 МСК, каждые 10 мин
    scheduler.add_job(
        func=notify_watchlist_task,
        trigger="cron",
        args=[app],
        id="notify_watchlist",
        name="Notify watchlist",
        hour="8-22",
        minute="*/10",
        second=30,
        replace_existing=True,
    )

    # ── 11. Проверка устаревания прайсов поставщиков ──────────────────────
    # Каждые 30 минут в рабочее время. Повтор за тот же день отсекается
    # last_stale_alert_at, а ручное продление — stale_override_until.
    scheduler.add_job(
        func=check_provider_pricelist_staleness_task,
        trigger="cron",
        args=[app],
        id="check_provider_pricelist_staleness",
        name="Check provider pricelist staleness",
        hour="9-18",
        minute="10,40",
        second=0,
        replace_existing=True,
        next_run_time=now_moscow(),
    )

    # ── 13. Снимок системных метрик ───────────────────────────────────────
    # 07–22 МСК, каждые 5 мин
    scheduler.add_job(
        func=collect_system_metrics_snapshot_task,
        trigger="cron",
        args=[app],
        id="metrics_snapshot",
        name="Collect system metrics snapshot",
        hour="7-22",
        minute="*/5",
        second=55,
        replace_existing=True,
    )

    # ── 14. Отправка заказов поставщикам ──────────────────────────────────
    # Проверяем отсечки каждые 5 минут круглосуточно: пользователь может
    # выбрать вечернее или выходное время для отдельного поставщика.
    scheduler.add_job(
        func=send_scheduled_supplier_orders_task,
        trigger="cron",
        args=[app],
        id="send_supplier_orders",
        name="Send scheduled supplier orders",
        minute="*",
        second=0,
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )
    # Повторы неушедших писем: паузы 1, 2, 3 и 5 минут, поэтому раз в минуту.
    scheduler.add_job(
        func=retry_failed_emails_task,
        trigger="cron",
        args=[app],
        id="retry_failed_emails",
        name="Retry failed outgoing emails",
        minute="*",
        second=30,
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )

    if server_delivery_enabled():
        scheduler.add_job(
            func=deliver_telegram_outbox_task,
            trigger="interval",
            args=[app],
            id="deliver_telegram_outbox",
            name="Deliver Telegram messages",
            minutes=1,
            max_instances=1,
            coalesce=True,
            replace_existing=True,
        )

    # ── 15. Синхронизация статусов треккинга ──────────────────────────────
    # Только ночь 01–06 МСК — каждые 30 мин.
    # Вечернее окно сотрудников 19:00–00:30 не трогаем.
    scheduler.add_job(
        func=sync_site_tracking_statuses_task,
        trigger="cron",
        args=[app],
        id="sync_site_tracking_statuses",
        name="Sync Dragonzap tracking statuses",
        hour="1-6",
        minute="*/30",
        second=0,
        jitter=30,
        replace_existing=True,
    )

    scheduler.add_job(
        func=sync_tiss_orders_task,
        trigger="cron",
        args=[app],
        id="sync_tiss_orders",
        name="Sync TISS order statuses",
        hour="7-21",
        minute="*/20",
        second=40,
        max_instances=1,
        coalesce=True,
        replace_existing=True,
    )

    # ── 16. Получение писем в inbox ───────────────────────────────────────
    # Рабочий день 08–18 МСК, каждые N мин
    scheduler.add_job(
        func=fetch_inbox_emails_task,
        trigger="cron",
        args=[app],
        id="fetch_inbox_emails",
        name="Fetch inbox emails (all accounts)",
        hour="8-18",
        minute=_cron_minute_for_interval(FETCH_INBOX_EMAILS_MINUTES),
        second=0,
        jitter=60,
        replace_existing=True,
    )

    scheduler.add_job(
        func=fetch_inbox_emails_task,
        trigger="cron",
        args=[app],
        kwargs={"priority_only": True},
        id="fetch_priority_inbox_emails",
        name="Fetch priority inbox emails (primary folders)",
        hour="8-18",
        minute="5-55/5",
        second=15,
        jitter=15,
        max_instances=1,
        coalesce=True,
        replace_existing=True,
    )

    # ── 17. Истекающие резервы ────────────────────────────────────────────
    # Рабочий день + вечер 08–21 МСК, каждые 15 мин
    scheduler.add_job(
        func=expire_reserves_task,
        trigger="cron",
        args=[app],
        id="expire_reserves",
        name="Expire overdue stock reserves",
        hour="8-21",
        minute="*/15",
        second=15,
        replace_existing=True,
    )

    # ── 18. Производственные волны DragonZap ─────────────────────────────
    # Просыпается каждые 5 минут; точные отсечки задаются администратором.
    scheduler.add_job(
        func=create_dragonzap_production_wave_task,
        trigger="cron",
        args=[app],
        id="create_dragonzap_production_wave",
        name="Create DragonZap production wave",
        hour="0-23",
        minute="*/5",
        second=35,
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )

    # ── Ночные технические задачи (02–04 МСК) ─────────────────────────────
    # Очистка старых прайсов:
    # просыпаемся каждые 10 минут, а точное расписание берём из настройки.
    # Это даёт шанс догнать пропущенный запуск после OOM/рестарта.
    scheduler.add_job(
        func=cleanup_old_pricelists_task,
        trigger="cron",
        args=[app],
        id="cleanup_old_pricelists",
        name="Cleanup old pricelists keep last 5",
        hour="0-23",
        minute="*/10",
        second=0,
        replace_existing=True,
    )

    # 03:00 — очистка старых отчётов заказов
    scheduler.add_job(
        func=cleanup_order_reports_task,
        trigger="cron",
        args=[app],
        id="cleanup_order_reports",
        name="Cleanup order reports",
        hour=3,
        minute=0,
        replace_existing=True,
    )

    # 03:20 — очистка старых треккинг-заказов
    scheduler.add_job(
        func=cleanup_tracking_orders_task,
        trigger="cron",
        args=[app],
        id="cleanup_tracking_orders",
        name="Cleanup tracking orders older than 1 year",
        hour=3,
        minute=20,
        replace_existing=True,
    )

    # Очистка алертов по прайсам:
    # так же просыпаемся часто и полагаемся на guard/догоняющий запуск.
    scheduler.add_job(
        func=cleanup_pricelist_stale_alerts_task,
        trigger="cron",
        args=[app],
        id="cleanup_pricelist_stale_alerts",
        name="Cleanup stale pricelist alerts",
        hour="0-23",
        minute="*/10",
        second=0,
        replace_existing=True,
    )

    # 04:00 — очистка старых inbox-писем
    scheduler.add_job(
        func=cleanup_inbox_emails_task,
        trigger="cron",
        args=[app],
        id="cleanup_inbox_emails",
        name="Cleanup old inbox emails",
        hour=4,
        minute=0,
        replace_existing=True,
    )

    # 04:10 — файлы только у давно закрытых рекламаций; аудит остаётся в БД.
    scheduler.add_job(
        func=cleanup_reclamation_files_task,
        trigger="cron",
        args=[app],
        id="cleanup_reclamation_files",
        name="Cleanup old closed reclamation files",
        hour=4,
        minute=10,
        replace_existing=True,
    )

    # 04:20 — сводка спроса по заказам и движения остатков у
    # поставщиков) для тултипа в поиске и страницы отчёта.
    scheduler.add_job(
        func=refresh_turnover_summary_task,
        trigger="cron",
        args=[app],
        id="refresh_turnover_summary",
        name="Refresh autopart turnover summary",
        hour=4,
        minute=20,
        replace_existing=True,
        max_instances=1,
    )

    # 23:00 — отметка просроченного ответа поставщиков
    scheduler.add_job(
        func=auto_refuse_supplier_items_task,
        trigger="cron",
        args=[app],
        id="auto_refuse_supplier_items",
        name="Mark overdue supplier order responses",
        hour=23,
        minute=0,
        replace_existing=True,
    )

    # ── Ночные задачи очистки накапливаемых таблиц ────────────────────────
    # 01:00 — история цен (autopartpricehistory): хранить 90 дней
    scheduler.add_job(
        func=cleanup_price_history_task,
        trigger="cron",
        args=[app],
        id="cleanup_price_history",
        name="Cleanup AutoPartPriceHistory older than 90 days",
        hour=1,
        minute=0,
        replace_existing=True,
    )

    # 20:00 — уведомления (app_notification): хранить 7 дней
    scheduler.add_job(
        func=cleanup_app_notifications_task,
        trigger="cron",
        args=[app],
        id="cleanup_app_notifications",
        name="Cleanup old AppNotifications",
        hour=20,
        minute=0,
        replace_existing=True,
    )

    # 02:30 — снимки метрик (systemmetricsnapshot): хранить 60 дней
    scheduler.add_job(
        func=cleanup_metric_snapshots_task,
        trigger="cron",
        args=[app],
        id="cleanup_metric_snapshots",
        name="Cleanup old SystemMetricSnapshots",
        hour=2,
        minute=30,
        replace_existing=True,
    )

    # 02:45 — лог проверки прайсов (pricechecklist) + сообщения поставщиков
    scheduler.add_job(
        func=cleanup_misc_logs_task,
        trigger="cron",
        args=[app],
        id="cleanup_misc_logs",
        name="Cleanup PriceCheckLog and old SupplierOrderMessages",
        hour=2,
        minute=45,
        replace_existing=True,
    )

    # 08:00 — перевод просроченных счетов в статус overdue
    scheduler.add_job(
        func=mark_overdue_invoices_task,
        trigger="cron",
        args=[app],
        id="mark_overdue_invoices",
        name="Mark overdue payment invoices",
        hour=8,
        minute=0,
        replace_existing=True,
    )

    if settings.ozon_auto_sync:
        scheduler.add_job(
            sync_ozon_orders_task,
            "interval",
            args=[app],
            id="ozon_orders_and_returns",
            minutes=15,
            replace_existing=True,
        )

    # без сохранённого токена задача ничего не делает
    scheduler.add_job(
        run_yandex_orders_task, "interval", args=[app], id="yandex_orders",
        minutes=10, replace_existing=True, max_instances=1,
    )

    scheduler.add_job(
        run_wb_orders_task, "interval", args=[app], id="wb_orders",
        minutes=10, replace_existing=True, max_instances=1,
    )

    scheduler.add_job(
        run_zzap_orders_task, "interval", args=[app], id="zzap_orders",
        minutes=10, replace_existing=True, max_instances=1,
    )

    # работает, только если в настройках включена автоматическая передача
    scheduler.add_job(
        run_yandex_stock_task, "interval", args=[app], id="yandex_stocks",
        minutes=30, replace_existing=True, max_instances=1,
    )
    scheduler.add_job(
        run_wb_stock_task, "interval", args=[app], id="wb_stocks",
        minutes=30, replace_existing=True, max_instances=1,
    )

    if settings.ozon_auto_fbs:
        scheduler.add_job(
            run_ozon_fbs_task, "interval", args=[app], id="ozon_fbs_workflow",
            minutes=1, replace_existing=True, max_instances=1,
        )

    if settings.ozon_auto_fbs and settings.ozon_allow_stock_writes:
        scheduler.add_job(
            run_ozon_stock_task, "interval", args=[app], id="ozon_publish_stock",
            minutes=5, replace_existing=True, max_instances=1,
        )
    # работает, только если ежедневная отправка включена на странице Ozon
    scheduler.add_job(
        run_ozon_price_task, "cron", args=[app], id="ozon_publish_prices",
        hour="9,13,17", minute=10, replace_existing=True, max_instances=1,
    )
    if settings.ozon_auto_finance:
        scheduler.add_job(
            sync_ozon_finance_task, "cron", args=[app], id="ozon_refresh_finance",
            hour=5, minute=17, replace_existing=True, max_instances=1,
        )

    if settings.ozon_auto_fbs and settings.ozon_carriage_time:
        scheduler.add_job(
            run_ozon_carriage_task, "interval", args=[app], id="ozon_create_carriage",
            minutes=5, replace_existing=True, max_instances=1,
        )

    scheduler.start()
    logger.info("Scheduler started.")
    return scheduler


@asynccontextmanager
async def new_session_from_app(app: FastAPI):
    session_factory = app.state.session_factory
    session = session_factory()
    try:
        yield session
    finally:
        try:
            await session.close()
        except (asyncio.CancelledError, Exception) as e:
            if getattr(app.state, "is_shutting_down", False):
                logger.debug("Ignoring session close error during shutdown: %s", e)
            else:
                raise


async def _process_one(item, app: FastAPI, sem: asyncio.Semaphore):
    provider, filepath, provider_conf = item
    file_content = None
    try:
        async with sem:
            try:
                async with tracked_execution(
                    app,
                    trace_type="provider_pricelist",
                    job_key="process_provider_pricelist",
                    job_name="Process provider pricelist",
                    provider_id=provider.id,
                    provider_config_id=provider_conf.id if provider_conf else None,
                    source_filename=os.path.basename(filepath),
                    details={
                        "provider_name": provider.name,
                        "provider_config_name": (
                            provider_conf.name_price if provider_conf else None
                        ),
                    },
                ) as trace:
                    async with new_session_from_app(app) as session:
                        file_extension = filepath.split(".")[-1].lower()
                        async with aiofiles.open(filepath, "rb") as f:
                            file_content = await f.read()
                        trace.details.update(
                            {
                                "file_extension": file_extension,
                                "file_size_bytes": len(file_content),
                            }
                        )
                        logger.info(
                            f"Скачан прайс для провайдера {provider.id} "
                            f"({provider.name}), размер: {len(file_content)} байт"
                        )
                        rss_before = _process_rss_mb()
                        if rss_before is not None:
                            logger.info(
                                "Provider pricelist processing start: "
                                "provider_id=%s config_id=%s rss_mb=%.1f",
                                provider.id,
                                provider_conf.id if provider_conf else None,
                                rss_before,
                            )
                        try:
                            pricelist, stats = await process_provider_pricelist(
                                provider=provider,
                                file_content=file_content,
                                file_extension=file_extension,
                                provider_list_conf=provider_conf,
                                use_stored_params=True,
                                start_row=None,
                                oem_col=None,
                                brand_col=None,
                                name_col=None,
                                multiplicity_col=None,
                                qty_col=None,
                                price_col=None,
                                session=session,
                                return_stats=True,
                                include_autoparts_response=False,
                                source_filename=os.path.basename(filepath),
                            )
                        except HTTPException as exc:
                            detail = str(exc.detail or "")
                            if (
                                exc.status_code == 409
                                and "Подозрительное обновление прайса" in detail
                            ):
                                trace.details.update(
                                    {
                                        "__trace_status": "needs_review",
                                        "review_required": True,
                                        "review_message": detail,
                                    }
                                )
                                logger.warning(
                                    "Provider pricelist requires admin review: "
                                    "provider_id=%s config_id=%s file=%s",
                                    provider.id,
                                    provider_conf.id if provider_conf else None,
                                    os.path.basename(filepath),
                                )
                                return {
                                    "status": "needs_review",
                                    "provider_id": provider.id,
                                    "provider_name": provider.name,
                                    "provider_config_id": (
                                        provider_conf.id if provider_conf else None
                                    ),
                                    "provider_config_name": (
                                        provider_conf.name_price if provider_conf else None
                                    ),
                                    "source_filename": os.path.basename(filepath),
                                    "message": detail,
                                }
                            raise
                        trace.details.update(
                            {
                                "pricelist_id": getattr(pricelist, "id", None),
                                "stats": stats,
                            }
                        )
                        # Массовое округление остатков прайс не блокирует,
                        # но статус запуска помечаем: иначе подмену колонок
                        # у поставщика снова придётся искать вручную.
                        rounded_note = describe_rounded_quantities(stats)
                        if rounded_note:
                            trace.details["quantity_rounding_warning"] = rounded_note
                            trace.details["__trace_status"] = "warning"
                        logger.info(f"Успешно обработан прайс для провайдера {provider.id}")
                        rss_after = _process_rss_mb()
                        if rss_after is not None:
                            logger.info(
                                "Provider pricelist processing end: "
                                "provider_id=%s config_id=%s rss_mb=%.1f",
                                provider.id,
                                provider_conf.id if provider_conf else None,
                                rss_after,
                            )

                        if ENABLE_LEGACY_ZZAP_AUTO_SEND and (
                            provider.id == 1 or provider.name == PROVIDER_IN["name"]
                        ):
                            logger.info(
                                "Auto-send CUSTOMER_IN branch is enabled for "
                                "provider_id=%s (%s); "
                                "running send_price_list_task.",
                                provider.id,
                                provider.name,
                            )
                            await send_price_list_task(app)
                        return {
                            "status": "success",
                            "provider_id": provider.id,
                            "provider_config_id": (provider_conf.id if provider_conf else None),
                            "source_filename": os.path.basename(filepath),
                        }
            except Exception as e:
                logger.error(
                    f"Ошибка обработки прайса для провайдера {provider.id}: " f"{e}",
                    exc_info=True,
                )
                raise
    except asyncio.CancelledError:
        if getattr(app.state, "is_shutting_down", False):
            logger.info(
                "Отмена обработки прайса провайдера %s при остановке",
                provider.id,
            )
            return
        raise
    finally:
        file_content = None
        trim_process_memory(
            logger,
            context=(
                "provider_pricelist "
                f"provider_id={getattr(provider, 'id', None)} "
                f"config_id={getattr(provider_conf, 'id', None)}"
            ),
        )


async def send_price_list_task(app: FastAPI):
    # logger.info('Starting send_price_list_task')
    # async_session_factory = get_async_session()
    logger.info("Starting send_price_list_task")
    async_session_factory = app.state.session_factory
    async with async_session_factory() as session:
        try:
            customer_in_model = CustomerCreate(**CUSTOMER_IN)

            customer = await crud_customer.get_customer_or_none(customer=CUSTOMER, session=session)
            if not customer:
                customer = await crud_customer.create(obj_in=customer_in_model, session=session)
            config_in_model = CustomerPriceListConfigCreate(**CONFIG_DATA_CUSTOMER)
            configs = await crud_customer_pricelist_config.get_by_customer_id(
                customer_id=customer.id, session=session
            )
            if not configs:
                config = await crud_customer_pricelist_config.create_config(
                    customer_id=customer.id,
                    config_in=config_in_model,
                    session=session,
                )
            else:
                config = configs[-1]

            provider = await crud_provider.get_provider_or_none(
                provider=PROVIDER_IN["name"], session=session
            )
            if not provider:
                logger.error(f"Provider {PROVIDER_IN['name']} not found.")
                raise ValueError(f"Provider {PROVIDER_IN['name']} not found.")
            pricelist_ids = await crud_pricelist.get_pricelist_ids_by_provider(
                provider_id=provider.id, session=session
            )
            if not pricelist_ids:
                logger.error(f"No pricelists found for provider {provider.name}.")
                raise ValueError(f"No pricelists found for provider {provider.name}.")
            logger.debug(f"Using pricelist_ids[-1]: {pricelist_ids[-1]}")
            # Создаем или получаем объект запроса
            request = CustomerPriceListCreate(
                customer_id=customer.id,
                config_id=config.id,
                items=[pricelist_ids[-1]],
            )

            await process_customer_pricelist(
                customer=customer,
                request=request,
                session=session,
                include_autoparts_response=False,
            )

            logger.info(f"Pricelist created and sent for customer {customer.name}")
        except Exception as e:
            logger.error(
                f"Error process. pricelist for customer {customer.name}: {e}",
                exc_info=True,
            )


async def download_customer_orders_task(app: FastAPI):
    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="download_customer_orders",
        job_name="Download customer orders task",
    ) as trace:
        logger.info("Starting download_customer_orders_task")
        rss_before = _process_rss_mb()
        if rss_before is not None:
            logger.info("download_customer_orders_task rss_before=%.1f", rss_before)
        async_session_factory = app.state.session_factory
        async with async_session_factory() as session:
            try:
                should_run, setting = await _should_run_scheduled_job(
                    session, "customer_orders_check"
                )
                if not should_run:
                    trace.details["skipped_by_scheduler_setting"] = True
                    return
                in_window = False
                try:
                    in_window = await is_in_any_order_window(session)
                    trace.details["in_expected_window"] = bool(in_window)
                except Exception as win_exc:
                    logger.warning("Could not compute order windows: %s", win_exc)
                    trace.details["window_check_error"] = str(win_exc)[:500]
                if not in_window:
                    last_run = setting.last_run_at if setting else None
                    if last_run is not None:
                        elapsed = (now_moscow() - last_run).total_seconds()
                        trace.details["elapsed_since_last_run_sec"] = round(elapsed, 1)
                        # Допуск: запуск по cron стартует на секунды раньше, чем
                        # «ровно 20 минут» от прошлого, и без допуска каждый
                        # второй запуск пропускался (реальный шаг — 40 минут).
                        if elapsed < OUTSIDE_WINDOW_SLOW_SECONDS - 120:
                            logger.debug(
                                "Outside order windows, slow mode: elapsed=%.0fs",
                                elapsed,
                            )
                            trace.details["skipped_by_slow_mode"] = True
                            return
                await process_customer_orders(session)
                trace.details["processed"] = True
                if setting:
                    await _mark_scheduler_ran(session, setting, now_moscow())
            except Exception as e:
                logger.error(f"Error processing customer orders: {e}", exc_info=True)
                trace.details["error"] = str(e)[:2000]
                trace.details["__trace_status"] = "error"
                await _notify_scheduler_issue(
                    session,
                    subject="Ошибка регламента обработки заказов",
                    text=(
                        "Ошибка при автоматической обработке заказов клиентов.\n"
                        f"Текст ошибки: {e}"
                    ),
                )
            finally:
                trim_process_memory(logger, context="download_customer_orders_task")


async def process_supplier_responses_task(app: FastAPI):
    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="process_supplier_responses",
        job_name="Process supplier responses task",
    ) as trace:
        logger.info("Starting process_supplier_responses_task")
        async_session_factory = app.state.session_factory
        async with async_session_factory() as session:
            try:
                should_run, setting = await _should_run_scheduled_job(
                    session, "supplier_responses_check"
                )
                if not should_run:
                    trace.details["skipped_by_scheduler_setting"] = True
                    return
                summary = await asyncio.wait_for(
                    process_supplier_response_messages(session, file_payload_mode="responses"),
                    timeout=SUPPLIER_RESPONSES_TASK_TIMEOUT_SEC,
                )
                trace.details["summary"] = summary
                logger.info(
                    "Completed process_supplier_responses_task summary=%s",
                    summary,
                )
                try:
                    closed_count, stale_days = await _close_stale_supplier_response_messages(
                        session
                    )
                    trace.details["stale_closed_count"] = closed_count
                    trace.details["stale_days"] = stale_days
                    if closed_count > 0:
                        logger.info(
                            (
                                "Supplier response stale cleanup completed: "
                                "closed=%s stale_days=%s"
                            ),
                            closed_count,
                            stale_days,
                        )
                except Exception as stale_exc:
                    logger.warning(
                        "Supplier response stale cleanup failed: %s",
                        stale_exc,
                        exc_info=True,
                    )
                    trace.details["stale_cleanup_error"] = str(stale_exc)[:500]
                if setting:
                    await _mark_scheduler_ran(session, setting, now_moscow())
            except Exception as e:
                logger.error(
                    "Error processing supplier responses: %s",
                    e,
                    exc_info=True,
                )
                trace.details["error"] = str(e)[:2000]
                trace.details["__trace_status"] = "error"
                await _notify_scheduler_issue(
                    session,
                    subject="Ошибка регламента обработки ответов поставщиков",
                    text=(
                        "Ошибка при автоматической обработке ответов "
                        f"поставщиков.\nТекст ошибки: {e}"
                    ),
                )


async def expire_supplier_document_remainders_task(app: FastAPI):
    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="expire_supplier_document_remainders",
        job_name="Expire supplier document remainders",
    ) as trace:
        async with app.state.session_factory() as session:
            try:
                trace.details["rejected_items"] = await expire_document_missing_items(session)
            except Exception as exc:
                await session.rollback()
                logger.error("Supplier document grace processing failed: %s", exc, exc_info=True)
                trace.details["error"] = str(exc)[:2000]
                trace.details["__trace_status"] = "error"


async def refresh_fulfillment_states_task(app: FastAPI):
    from dz_fastapi.services.customer_order_closing import refresh_open_fulfillment_states
    from dz_fastapi.services.diadoc_shipment_import import relink_recent_shipments

    async with app.state.session_factory() as session:
        try:
            linked = await relink_recent_shipments(session)
            if linked:
                logger.info("Shipment lines linked to orders: %s", linked)
            changed = await refresh_open_fulfillment_states(session)
            if changed:
                logger.info("Fulfillment states refreshed: %s", changed)
        except Exception as exc:  # noqa: BLE001
            await session.rollback()
            logger.error("Fulfillment state refresh failed: %s", exc, exc_info=True)


async def close_wholesale_orders_task(app: FastAPI):
    from dz_fastapi.services.customer_order_closing import run_evening_closing

    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="close_wholesale_orders",
        job_name="Reject unreceived wholesale order items",
    ) as trace:
        async with app.state.session_factory() as session:
            try:
                from dz_fastapi.services.diadoc_shipment_import import relink_recent_shipments

                await relink_recent_shipments(session)
                stats = await run_evening_closing(session)
                from dz_fastapi.services.stock_order_expiry import close_expired_stock_orders

                trace.details["stock_orders"] = await close_expired_stock_orders(session)
                trace.details.update(
                    {k: v for k, v in stats.items() if k != "changed_order_ids"}
                )
            except Exception as exc:
                await session.rollback()
                logger.error("Wholesale order closing failed: %s", exc, exc_info=True)
                trace.details["error"] = str(exc)[:2000]
                trace.details["__trace_status"] = "error"


async def process_supplier_documents_task(app: FastAPI):
    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="process_supplier_documents",
        job_name="Process supplier documents task",
    ) as trace:
        logger.info("Starting process_supplier_documents_task")
        async_session_factory = app.state.session_factory
        async with async_session_factory() as session:
            try:
                summary = await asyncio.wait_for(
                    process_supplier_response_messages(session, file_payload_mode="documents"),
                    timeout=SUPPLIER_DOCUMENTS_TASK_TIMEOUT_SEC,
                )
                trace.details["summary"] = summary
                logger.info(
                    "Completed process_supplier_documents_task summary=%s",
                    summary,
                )
            except Exception as e:
                logger.error("Error processing supplier documents: %s", e, exc_info=True)
                trace.details["error"] = str(e)[:2000]
                trace.details["__trace_status"] = "error"
                await _notify_scheduler_issue(
                    session,
                    subject="Ошибка обработки документов поставщиков",
                    text=(
                        "Ошибка при автоматической обработке документов "
                        f"(УПД/накладных).\nТекст ошибки: {e}"
                    ),
                )


async def sync_diadoc_inbound_task(app: FastAPI):
    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="sync_diadoc_inbound",
        job_name="Sync Diadoc inbound task",
    ) as trace:
        logger.info("Starting sync_diadoc_inbound_task")
        async_session_factory = app.state.session_factory
        async with async_session_factory() as session:
            try:
                should_run, setting = await _should_run_scheduled_job(
                    session, "diadoc_inbound_sync"
                )
                if not should_run:
                    trace.details["skipped_by_scheduler_setting"] = True
                    return
                integration = await crud_diadoc_integration_settings.get_or_create(session)
                if not integration.refresh_token or not integration.box_id_guid:
                    logger.debug("Diadoc inbound sync skipped: not connected or box not selected")
                    trace.details["skipped_not_connected"] = True
                    return
                if not bool(integration.inbound_sync_enabled):
                    logger.debug("Diadoc inbound sync skipped: disabled in settings")
                    trace.details["skipped_disabled"] = True
                    return
                integration, client = await get_diadoc_client_for_session(session)
                environment = str(integration.environment or "staging")
                box_id_guid = str(integration.box_id_guid)
                event_cursor = await get_event_cursor(
                    session,
                    environment=environment,
                    box_id_guid=box_id_guid,
                )
                if event_cursor is not None and event_cursor.initialized_at is not None:
                    result = await sync_event_feed(
                        session,
                        client=client,
                        environment=environment,
                        box_id_guid=box_id_guid,
                        download_content=bool(integration.inbound_download_content),
                        process_supplier_message=bool(integration.inbound_process_enabled),
                        page_size=max(1, min(int(integration.inbound_sync_count or 50), 100)),
                    )
                    trace.details["summary"] = result
                    integration.last_sync_at = now_moscow()
                    integration.last_error = (
                        "; ".join(str(item) for item in result.get("errors", [])[:5])[:2000] or None
                    )
                    integration.inbound_last_sync_at = integration.last_sync_at
                    integration.inbound_last_error = integration.last_error
                    session.add(integration)
                    await session.commit()
                    logger.info(
                        "Completed sync_diadoc_inbound_task from BoxEvent feed summary=%s",
                        result,
                    )
                    if setting:
                        await _mark_scheduler_ran(session, setting, now_moscow())
                    return
                # Граница берётся ДО первоначального обхода GetDocuments. Так
                # событие, появившееся во время обхода, окажется после границы
                # и не потеряется при следующем запуске ленты.
                event_cursor = await stage_event_cursor_boundary(
                    session,
                    client=client,
                    environment=environment,
                    box_id_guid=box_id_guid,
                )
                await session.commit()
                # Дочитываем очередь до конца. Остановка по created=0 опасна:
                # на уже известной странице могут находиться более старые,
                # ещё не импортированные документы.
                page_count = max(1, min(int(integration.inbound_sync_count or 50), 100))
                after_index_key = integration.inbound_continuation_index_key or None
                combined: dict = {}
                max_pages = 100
                pages_read = 0
                for _page in range(max_pages):
                    pages_read += 1
                    result = await sync_diadoc_incoming_documents(
                        session=session,
                        client=client,
                        environment=environment,
                        box_id_guid=box_id_guid,
                        filter_category="Any.Inbound",
                        count=page_count,
                        after_index_key=after_index_key,
                        download_content=bool(integration.inbound_download_content),
                        register_supplier_message=bool(integration.inbound_process_enabled),
                        process_supplier_message=bool(integration.inbound_process_enabled),
                        process_not_before=integration.inbound_process_from,
                    )
                    for key, value in result.items():
                        if isinstance(value, (int, float)) and key in (
                            "synced",
                            "created",
                            "updated",
                            "downloaded",
                            "registered_supplier_messages",
                            "processed_supplier_messages",
                            "processing_skipped",
                            "provider_resolved",
                            "provider_unresolved",
                        ):
                            combined[key] = combined.get(key, 0) + value
                        elif key == "errors":
                            combined.setdefault("errors", []).extend(value)
                        else:
                            combined[key] = value
                    after_index_key = result.get("last_index_key")
                    has_more_results = bool(result.get("has_more_results") and after_index_key)
                    integration.inbound_continuation_index_key = (
                        after_index_key if has_more_results else None
                    )
                    session.add(integration)
                    await session.commit()
                    if not has_more_results:
                        break
                combined["pages_read"] = pages_read
                if result.get("has_more_results") and after_index_key:
                    combined.setdefault("errors", []).append(
                        "Очередь Диадока превышает 100 страниц; "
                        "дочитывание продолжится следующим запуском"
                    )
                result = combined
                if result.get("has_more_results") and after_index_key:
                    result["event_feed_initialized"] = False
                else:
                    await initialize_event_cursor(
                        session,
                        client=client,
                        environment=environment,
                        box_id_guid=box_id_guid,
                        boundary_event={"IndexKey": event_cursor.index_key},
                    )
                    result["event_feed_initialized"] = True
                trace.details["summary"] = result
                integration.last_sync_at = now_moscow()
                integration.last_error = (
                    "; ".join(str(item) for item in result.get("errors", [])[:5])[:2000] or None
                )
                integration.inbound_last_sync_at = integration.last_sync_at
                integration.inbound_last_error = integration.last_error
                session.add(integration)
                await session.commit()
                logger.info(
                    "Completed sync_diadoc_inbound_task summary=%s",
                    result,
                )
                if setting:
                    await _mark_scheduler_ran(session, setting, now_moscow())
            except Exception as e:
                logger.error(
                    "Error syncing Diadoc inbound documents: %s",
                    e,
                    exc_info=True,
                )
                trace.details["error"] = str(e)[:2000]
                trace.details["__trace_status"] = "error"
                try:
                    integration = await crud_diadoc_integration_settings.get_or_create(session)
                    integration.last_error = str(e)[:2000]
                    integration.inbound_last_error = integration.last_error
                    session.add(integration)
                    await session.commit()
                except Exception:
                    await session.rollback()
                await _notify_scheduler_issue(
                    session,
                    subject="Ошибка синхронизации входящих Диадок",
                    text=(
                        "Ошибка при автоматической синхронизации "
                        f"входящих документов Диадок.\nТекст ошибки: {e}"
                    ),
                )


async def sync_tiss_orders_task(app: FastAPI):
    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="sync_tiss_orders",
        job_name="Sync TISS order statuses",
    ) as trace:
        async with app.state.session_factory() as session:
            try:
                trace.details["summary"] = await tiss_orders.sync_statuses(session)
                trace.details["froza_all4car"] = await supplier_api.sync_statuses(session)
            except Exception as error:
                logger.error("Error syncing TISS orders: %s", error, exc_info=True)
                trace.details["error"] = str(error)[:2000]
                trace.details["__trace_status"] = "error"


async def sync_reclamations_task(app: FastAPI):
    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="sync_reclamations",
        job_name="Sync reclamations mailbox",
    ) as trace:
        async_session_factory = app.state.session_factory
        async with async_session_factory() as session:
            try:
                from dz_fastapi.services.reclamations import sync_reclamation_mailbox

                result = await sync_reclamation_mailbox(session)
                trace.details["summary"] = result
                if int(result.get("created") or 0) > 0:
                    logger.info(
                        "Reclamations sync: created %s new",
                        result["created"],
                    )
            except Exception as e:
                logger.error(
                    "Error syncing reclamations mailbox: %s",
                    e,
                    exc_info=True,
                )
                trace.details["error"] = str(e)[:2000]
                raise


async def relink_recent_receipts_task(app: FastAPI):
    """Периодически привязывает непривязанные строки свежих поступлений к
    заказам поставщику, созданным позже документа."""
    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="relink_recent_receipts",
        job_name="Relink recent receipts to supplier orders",
    ) as trace:
        from dz_fastapi.services.receipt_relink import (
            find_receipts_to_relink,
            relink_receipt_to_orders,
        )

        async_session_factory = app.state.session_factory
        async with async_session_factory() as session:
            try:
                since = now_moscow() - timedelta(days=14)
                receipt_ids = await find_receipts_to_relink(
                    session, limit=300, since=since
                )
                linked = 0
                for receipt_id in receipt_ids:
                    try:
                        result = await relink_receipt_to_orders(
                            session, receipt_id=receipt_id, apply=True
                        )
                        linked += len(result["matches"]) if result["applied"] else 0
                    except Exception as exc:
                        await session.rollback()
                        logger.warning(
                            "Receipt %s relink failed: %s", receipt_id, exc
                        )
                trace.details["checked"] = len(receipt_ids)
                trace.details["linked_rows"] = linked
            except Exception:
                logger.exception("relink_recent_receipts_task failed")
                await session.rollback()


async def auto_draft_outgoing_upd_task(app: FastAPI):
    async with app.state.session_factory() as session:
        try:
            integration = await crud_diadoc_integration_settings.get_or_create(session)
            if integration.outbound_upd_email_enabled:
                # Письмо с УПД в Excel не зависит от ЭДО: уходит всем клиентам.
                from dz_fastapi.services.shipment_upd_email import auto_email_posted_shipments

                mailed = await auto_email_posted_shipments(
                    session,
                    enabled=True,
                    since=integration.outbound_upd_email_from,
                )
                if mailed["sent"] or mailed["failed"]:
                    logger.info("Auto UPD emails: %s", mailed)
            if not integration.outbound_auto_draft_enabled or not integration.refresh_token:
                return
            from dz_fastapi.services.diadoc_outgoing_pipeline import auto_draft_posted_shipments

            integration, client = await get_diadoc_client_for_session(session)
            result = await auto_draft_posted_shipments(
                session, client=client, integration=integration
            )
            if result["created"] or result["errors"]:
                logger.info("Auto UPD drafts: %s", result)
        except Exception as exc:  # noqa: BLE001
            logger.error("Auto UPD draft task failed: %s", exc, exc_info=True)
            await session.rollback()


async def poll_gis_withdrawals_task(app: FastAPI):
    from dz_fastapi.services.gis_mt import poll_withdrawals

    async with app.state.session_factory() as session:
        await poll_withdrawals(session)


async def remind_gis_mt_login_task(app: FastAPI):
    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="remind_gis_mt_login",
        job_name="Remind admins to sign in to GIS MT",
    ) as trace:
        from dz_fastapi.services.gis_mt import remind_gis_mt_login

        async with app.state.session_factory() as session:
            try:
                trace.details.update(await remind_gis_mt_login(session))
            except Exception as exc:  # noqa: BLE001
                logger.error("GIS MT login reminder failed: %s", exc, exc_info=True)
                trace.details["error"] = str(exc)[:2000]
                await session.rollback()


async def sync_diadoc_outbound_status_task(app: FastAPI):
    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="sync_diadoc_outbound_status",
        job_name="Refresh Diadoc outgoing statuses",
    ) as trace:
        logger.info("Starting sync_diadoc_outbound_status_task")
        async_session_factory = app.state.session_factory
        async with async_session_factory() as session:
            try:
                should_run, setting = await _should_run_scheduled_job(
                    session, "diadoc_outbound_status"
                )
                if not should_run:
                    trace.details["skipped_by_scheduler_setting"] = True
                    return
                integration = await crud_diadoc_integration_settings.get_or_create(session)
                if not integration.refresh_token:
                    logger.debug("Diadoc outbound status sync skipped: not connected")
                    trace.details["skipped_not_connected"] = True
                    return
                integration, client = await get_diadoc_client_for_session(session)
                environment = str(integration.environment or "staging")
                # Если лента событий читается, статусы приходят из неё, а
                # опрос остаётся редкой страховкой.
                recheck_after = None
                if integration.box_id_guid and bool(integration.inbound_sync_enabled):
                    event_cursor = await get_event_cursor(
                        session,
                        environment=environment,
                        box_id_guid=str(integration.box_id_guid),
                    )
                    if (
                        event_cursor is not None
                        and event_cursor.initialized_at is not None
                        and event_cursor.last_polled_at is not None
                        and event_cursor.last_polled_at
                        >= now_moscow() - EVENT_FEED_FRESH_WITHIN
                    ):
                        recheck_after = EVENT_FEED_RECHECK_AFTER
                result = await refresh_diadoc_outgoing_statuses(
                    session,
                    client=client,
                    environment=environment,
                    recheck_after=recheck_after,
                )
                result["event_feed_active"] = recheck_after is not None
                trace.details["summary"] = result
                integration.outbound_last_sync_at = now_moscow()
                integration.outbound_last_error = (
                    "; ".join(str(item) for item in result.get("errors", [])[:5])[:2000] or None
                )
                session.add(integration)
                await session.commit()
                try:
                    from dz_fastapi.services.etrn import sync_etrn

                    trace.details["etrn"] = await sync_etrn(
                        session, client=client, integration=integration
                    )
                except Exception as etrn_exc:
                    logger.warning("ETrN sync failed: %s", etrn_exc)
                    await session.rollback()
                logger.info(
                    "Completed sync_diadoc_outbound_status_task summary=%s",
                    result,
                )
                if setting:
                    await _mark_scheduler_ran(session, setting, now_moscow())
            except Exception as e:
                logger.error(
                    "Error refreshing Diadoc outgoing statuses: %s",
                    e,
                    exc_info=True,
                )
                trace.details["error"] = str(e)[:2000]
                try:
                    integration = await crud_diadoc_integration_settings.get_or_create(session)
                    integration.outbound_last_error = str(e)[:2000]
                    session.add(integration)
                    await session.commit()
                except Exception:
                    await session.rollback()
                await _notify_scheduler_issue(
                    session,
                    subject="Ошибка обновления статусов Диадока",
                    text=(
                        "Регламент статусов исходящих документов Диадока "
                        f"завершился с ошибкой: {e}"
                    ),
                )


async def check_order_timing_alerts_task(app: FastAPI):
    """
    Checks for:
    1. Customers whose expected order
    window has passed without an order arriving.
    2. Supplier orders that sent 2+ hours ago with no response received.
    Sends AppNotification + Telegram for
    each issue (deduplicated by title per day).
    """
    logger.info("Starting check_order_timing_alerts_task")
    async_session_factory = app.state.session_factory
    async with async_session_factory() as session:
        try:
            from sqlalchemy import func as _func

            from dz_fastapi.core.time import now_moscow as _now
            from dz_fastapi.models.notification import AppNotification

            today_date = _now().date()

            async def _already_notified(title: str) -> bool:
                """Check if we already sent this notification today."""
                stmt = (
                    select(AppNotification.id)
                    .where(
                        AppNotification.title == title,
                        _func.date(AppNotification.created_at) == today_date,
                    )
                    .limit(1)
                )
                return (await session.execute(stmt)).scalar_one_or_none() is not None

            # --- Missing customer orders ---
            for row in (await get_order_watch(session))["customers"]:
                if row["status"] not in ("late", "silent"):
                    continue
                title = f"Заказ не получен: {row['customer_name']}"
                if await _already_notified(title):
                    continue
                if row["status"] == "silent":
                    # пока не настало обычное время, о молчании не напоминаем
                    if _now().strftime("%H:%M") <= row["deadline"]:
                        continue
                    msg = (
                        f"Клиент «{row['customer_name']}» не заказывает: пропущено "
                        f"дней подряд — {row['missed_days']}, последний заказ "
                        f"{row['last_order_date']}."
                    )
                else:
                    msg = (
                        f"Клиент «{row['customer_name']}» обычно присылает заказ к "
                        f"{row['deadline']}, сегодня его ещё нет."
                    )
                await notify_admin_all(
                    session,
                    title=title,
                    message=msg,
                    level="warning",
                    link="/admin/order-windows",
                    commit=False,
                )
            await session.commit()

            # --- Missing supplier responses ---
            missing_responses = await get_overdue_supplier_responses(session)
            for alert in missing_responses:
                title = f"Нет ответа от поставщика: {alert.provider_name}"
                if await _already_notified(title):
                    continue
                msg = (
                    f"Заказ #{alert.supplier_order_id} поставщику "
                    f"«{alert.provider_name}» отправлен в "
                    f'{alert.sent_at.strftime("%H:%M")}, '
                    f"но ответ не получен до "
                    f'{alert.window_ended_at.strftime("%H:%M")}.'
                )
                await notify_admin_all(
                    session,
                    title=title,
                    message=msg,
                    level="warning",
                    link="/supplier-orders",
                    commit=False,
                )
            await session.commit()

        except Exception as e:
            logger.error("Error in check_order_timing_alerts_task: %s", e, exc_info=True)


async def send_scheduled_supplier_orders_task(app: FastAPI):
    logger.info("Starting send_scheduled_supplier_orders_task")
    async_session_factory = app.state.session_factory
    async with async_session_factory() as session:
        try:
            summary = await send_scheduled_supplier_orders(session)
            logger.info(
                "Completed send_scheduled_supplier_orders_task summary=%s",
                summary,
            )
            for alert in await collect_supplier_order_send_alerts(session):
                reason = (
                    "нужно вмешательство: " if alert["permanent"]
                    else f"{alert['attempts']} попыток не помогли: "
                )
                await create_admin_notifications(
                    session=session,
                    title=f"Заказ поставщику № {alert['id']} не отправлен",
                    message=(
                        f"{alert['provider'] or 'Поставщик'}: {reason}{alert['error']}"
                    ),
                    level="error",
                    link=f"/customer-orders/suppliers/{alert['id']}",
                )
        except Exception as e:
            logger.error(
                f"Error sending scheduled supplier orders: {e}",
                exc_info=True,
            )
            await _notify_scheduler_issue(
                session,
                subject="Ошибка регламента отправки заказов поставщикам",
                text=(
                    "Ошибка при автоматической отправке заказов " f"поставщикам.\nТекст ошибки: {e}"
                ),
            )


async def retry_failed_emails_task(app: FastAPI):
    async_session_factory = app.state.session_factory
    async with async_session_factory() as session:
        try:
            summary = await retry_due_emails(session)
            if summary["retried"]:
                logger.info("retry_failed_emails_task summary=%s", summary)
            if now_moscow().minute == 30:
                await cleanup_email_log(session)
        except Exception as exc:
            logger.error("Error retrying outgoing emails: %s", exc, exc_info=True)


async def cleanup_order_reports_task(app: FastAPI):
    async_session_factory = app.state.session_factory
    async with async_session_factory() as session:
        try:
            inbox_settings = await crud_customer_order_inbox_settings.get_or_create(session)
            reports_removed = await asyncio.to_thread(cleanup_order_reports)
            error_days = max(1, int(inbox_settings.error_file_retention_days or 5))
            error_removed = await asyncio.to_thread(cleanup_order_error_files, error_days)
            logger.info(
                "Cleanup order reports removed %s reports and %s error files",
                reports_removed,
                error_removed,
            )
        except Exception as e:
            logger.error(
                "Error in cleanup_order_reports_task: %s",
                e,
                exc_info=True,
            )
            await _notify_scheduler_issue(
                session,
                subject="Ошибка регламента очистки отчетов заказов",
                text=(
                    "Ошибка при автоматической очистке отчетов по заказам.\n" f"Текст ошибки: {e}"
                ),
            )


async def cleanup_tracking_orders_task(app: FastAPI):
    async_session_factory = app.state.session_factory
    async with async_session_factory() as session:
        try:
            summary = await cleanup_old_tracking_history(session=session)
            logger.info("Cleanup tracking orders summary: %s", summary)
        except Exception as e:
            logger.error(
                "Error in cleanup_tracking_orders_task: %s",
                e,
                exc_info=True,
            )
            await _notify_scheduler_issue(
                session,
                subject="Ошибка очистки истории наших заказов",
                text=(
                    "Ошибка при автоматической очистке истории заказов"
                    " из поиска по артикулу.\n"
                    f"Текст ошибки: {e}"
                ),
            )


async def deliver_telegram_outbox_task(app: FastAPI):
    async with app.state.session_factory() as session:
        result = await deliver_telegram_outbox(session)
    if result["sent"] or result["failed"]:
        logger.info("Telegram delivery: %s", result)


async def sync_site_tracking_statuses_task(app: FastAPI):
    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="sync_site_tracking_statuses",
        job_name="Sync Dragonzap tracking statuses task",
    ) as trace:
        async_session_factory = app.state.session_factory
        async with async_session_factory() as session:
            try:
                summary = await sync_site_tracking_statuses(session=session)
                trace.details["summary"] = summary
                logger.info(
                    "Dragonzap tracking statuses sync summary: %s",
                    summary,
                )
            except Exception as e:
                logger.error(
                    "Error in sync_site_tracking_statuses_task: %s",
                    e,
                    exc_info=True,
                )
                trace.details["error"] = str(e)[:2000]
                trace.details["__trace_status"] = "error"
                await _notify_scheduler_issue(
                    session,
                    subject="Ошибка синхронизации статусов заказов с сайта",
                    text=(
                        "Ошибка при автоматической синхронизации статусов "
                        "заказов Dragonzap.\n"
                        f"Текст ошибки: {e}"
                    ),
                )


def _day_key(now: datetime) -> str:
    mapping = {
        0: "mon",
        1: "tue",
        2: "wed",
        3: "thu",
        4: "fri",
        5: "sat",
        6: "sun",
    }
    return mapping[now.weekday()]


def _latest_due_customer_pricelist_schedule(
    config: CustomerPriceListConfig,
    now: datetime,
) -> datetime | None:
    """Return today's latest scheduled send time that has already arrived."""
    if _day_key(now) not in (config.schedule_days or []):
        return None
    now_minute = now.replace(second=0, microsecond=0)
    due_times: list[datetime] = []
    raw_schedule_times = config.schedule_times or []
    if isinstance(raw_schedule_times, str):
        raw_schedule_times = [raw_schedule_times]
    schedule_times = []
    for raw_value in raw_schedule_times:
        schedule_times.extend(re.split(r"\s*[,;]\s*", str(raw_value)))
    for raw_time in schedule_times:
        try:
            hour_str, minute_str = str(raw_time).split(":", 1)
            hour = int(hour_str)
            minute = int(minute_str)
            if not (0 <= hour <= 23 and 0 <= minute <= 59):
                raise ValueError
            scheduled_at = now_minute.replace(hour=hour, minute=minute)
        except (TypeError, ValueError):
            logger.warning(
                "Invalid customer pricelist schedule time %r for config_id=%s",
                raw_time,
                config.id,
            )
            continue
        if scheduled_at <= now_minute:
            due_times.append(scheduled_at)
    return max(due_times) if due_times else None


def _schedule_was_handled(value: datetime | None, scheduled_at: datetime) -> bool:
    if value is None:
        return False
    if value.tzinfo is None:
        value = value.replace(tzinfo=scheduled_at.tzinfo)
    else:
        value = value.astimezone(scheduled_at.tzinfo)
    return value >= scheduled_at


def _customer_pricelist_delivery_attempt_handled(
    generated_at: datetime | None,
    scheduled_at: datetime,
) -> bool:
    """Do not rebuild a price list repeatedly after one delivery attempt."""
    return _schedule_was_handled(generated_at, scheduled_at)


async def _should_run_scheduled_job(
    session: AsyncSession,
    key: str,
    allow_missed_for: timedelta | None = None,
) -> tuple[bool, object | None]:
    defaults = SCHEDULER_SETTING_DEFAULTS.get(key)
    if not defaults:
        return True, None
    setting = await crud_scheduler_setting.get_or_create(
        session=session, key=key, defaults=defaults
    )
    if not setting.enabled:
        return False, setting
    now = now_moscow()
    days = setting.days or defaults.get("days", [])
    times = setting.times or defaults.get("times", [])
    if key == "supplier_orders_send" and not times:
        return False, setting
    day_key = _day_key(now)
    time_key = now.strftime("%H:%M")
    if days and day_key not in days:
        return False, setting
    if allow_missed_for is None:
        catch_up_minutes = SCHEDULER_CATCH_UP_MINUTES.get(key, 0)
        if catch_up_minutes > 0:
            allow_missed_for = timedelta(minutes=catch_up_minutes)
    now_minute = now.replace(second=0, microsecond=0)
    if allow_missed_for and times:
        scheduled_datetimes = []
        for raw_time in times:
            try:
                hour_str, minute_str = str(raw_time).split(":", 1)
                scheduled_at = now_minute.replace(
                    hour=int(hour_str),
                    minute=int(minute_str),
                )
            except (TypeError, ValueError):
                logger.warning(
                    "Invalid scheduler time %r for key=%s",
                    raw_time,
                    key,
                )
                continue
            scheduled_datetimes.append(scheduled_at)
        for scheduled_at in sorted(scheduled_datetimes, reverse=True):
            delay = now_minute - scheduled_at
            if delay < timedelta(0):
                continue
            if delay > allow_missed_for:
                continue
            if setting.last_run_at and setting.last_run_at >= scheduled_at:
                continue
            if delay > timedelta(0):
                logger.warning(
                    "Running scheduler job %s in catch-up mode: "
                    "scheduled_for=%s now=%s delay_minutes=%s",
                    key,
                    scheduled_at.isoformat(),
                    now_minute.isoformat(),
                    int(delay.total_seconds() // 60),
                )
            return True, setting
    if times and time_key not in times:
        return False, setting
    if setting.last_run_at:
        last_key = setting.last_run_at.strftime("%Y-%m-%d %H:%M")
        now_key = now.strftime("%Y-%m-%d %H:%M")
        if last_key == now_key:
            return False, setting
    return True, setting


async def _mark_scheduler_ran(session: AsyncSession, setting, when: datetime) -> None:
    setting.last_run_at = when
    session.add(setting)
    await session.commit()


async def check_email_relay_health_task(app: FastAPI):
    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="email_relay_health",
        job_name="Check external email relay health",
    ) as trace:
        async with new_session_from_app(app) as session:
            result = await check_email_relay_health(session)
            trace.details.update(result)
            if result.get("status") == "offline":
                logger.warning(
                    "External email relay is offline: pending=%s last_seen_at=%s",
                    result.get("pending_count"),
                    result.get("last_seen_at"),
                )


async def _pricelist_config_label(session, config_id: int) -> str:
    """Человекочитаемое описание конфигурации прайса: клиент и название (без id)."""
    try:
        config = await session.get(CustomerPriceListConfig, config_id)
        if config is None:
            return "Конфигурация прайса не найдена"
        customer = await session.get(Customer, config.customer_id)
        client = f"Клиент «{customer.name}», " if customer else ""
        return f"{client}конфигурация «{config.name}»"
    except Exception:  # noqa: BLE001 - подпись не должна ломать уведомление
        return f"Конфигурация прайса #{config_id}"


async def prepare_emex_stickers_task(app: FastAPI):
    from dz_fastapi.services.emex_stickers import prepare_sticker_jobs

    await prepare_sticker_jobs(app.state.session_factory)


async def import_emex_orders_task(app: FastAPI):
    from dz_fastapi.services.emex_orders import scheduled_import

    await scheduled_import(app.state.session_factory)


async def send_scheduled_customer_pricelists_task(app: FastAPI):
    """
    Проверяет расписания customer pricelist configs и отправляет,
    если текущий день/время совпадают.

    Каждый конфиг обрабатывается в отдельной сессии, чтобы не держать
    соединение к БД открытым на весь цикл (что блокировало пул при
    параллельных HTTP-запросах).
    """
    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="send_scheduled_customer_pricelists",
        job_name="Send scheduled customer pricelists task",
    ) as trace:
        async_session_factory = app.state.session_factory
        now = now_moscow()

        from dz_fastapi.services.emex import pending_price_filter, refresh_pending_prices

        try:
            await refresh_pending_prices(async_session_factory)
        except Exception:
            logger.exception("Не удалось обновить статусы загрузок Emex")

        try:
            async with async_session_factory() as session:
                stmt = (
                    select(CustomerPriceListConfig)
                    .options(selectinload(CustomerPriceListConfig.customer))
                    .where(CustomerPriceListConfig.is_active.is_(True))
                )
                configs = (await session.execute(stmt)).scalars().all()
                config_ids = [config.id for config in configs]
                latest_generated_by_config = {}
                latest_delivery_attempt_by_config = {}
                if config_ids:
                    latest_generated_by_config = dict(
                        (
                            await session.execute(
                                select(
                                    CustomerPriceList.customer_config_id,
                                    func.max(CustomerPriceList.generated_at),
                                )
                                .where(
                                    CustomerPriceList.customer_config_id.in_(config_ids),
                                    CustomerPriceList.generated_at.is_not(None),
                                )
                                .group_by(CustomerPriceList.customer_config_id)
                            )
                        ).all()
                    )
                    latest_delivery_attempt_by_config = dict(
                        (
                            await session.execute(
                                select(
                                    CustomerPriceList.customer_config_id,
                                    func.max(CustomerPriceList.generated_at),
                                )
                                .where(
                                    CustomerPriceList.customer_config_id.in_(config_ids),
                                    CustomerPriceList.generated_at.is_not(None),
                                    or_(
                                        CustomerPriceList.generation_status.in_(
                                            ("queued", "partially_sent", "sent")
                                        ),
                                        # прайс собран и действует без рассылки (нет получателей)
                                        CustomerPriceList.published_at.is_not(None),
                                    ),
                                )
                                .group_by(CustomerPriceList.customer_config_id)
                            )
                        ).all()
                    )
                emex_pending_configs = set((await session.scalars(
                    select(CustomerPriceList.customer_config_id)
                    .where(pending_price_filter()).distinct()
                )).all())
                pending = []
                for config in configs:
                    if config.id in emex_pending_configs:
                        continue
                    if not config.schedule_days or not config.schedule_times:
                        continue
                    scheduled_at = _latest_due_customer_pricelist_schedule(config, now)
                    if scheduled_at is None:
                        continue
                    if _schedule_was_handled(config.last_sent_at, scheduled_at):
                        continue
                    if _schedule_was_handled(config.last_attempt_at, scheduled_at):
                        retry_after = config.last_attempt_at + timedelta(
                            minutes=CUSTOMER_PRICELIST_RETRY_MINUTES
                        )
                        if now < retry_after:
                            continue
                    latest_attempt_at = latest_delivery_attempt_by_config.get(config.id)
                    if _customer_pricelist_delivery_attempt_handled(
                        latest_attempt_at,
                        scheduled_at,
                    ):
                        continue
                    if customer_pricelist_requires_draft(config):
                        latest_generated_at = latest_generated_by_config.get(config.id)
                        if _schedule_was_handled(latest_generated_at, scheduled_at):
                            continue
                    if not config.customer:
                        continue
                    pending.append((config.id, config.customer))
                trace.details["pending_configs"] = len(pending)
        except Exception as e:
            logger.error(
                "Error loading configs in " "send_scheduled_customer_pricelists_task: %s",
                e,
                exc_info=True,
            )
            trace.details["error"] = str(e)[:2000]
            trace.details["__trace_status"] = "error"
            async with async_session_factory() as err_session:
                await _notify_scheduler_issue(
                    err_session,
                    subject="Ошибка регламента отправки прайсов клиентам",
                    text=(
                        "Ошибка при загрузке конфигов авторассылки прайсов.\n" f"Текст ошибки: {e}"
                    ),
                )
            return

        success_count = 0
        error_count = 0
        stale_blocked_count = 0
        stale_excluded_count = 0
        memory_samples = []
        stopped_for_memory = False
        for config_id, customer in pending:
            rss_before = process_rss_mb()
            request = CustomerPriceListCreate(
                customer_id=customer.id,
                config_id=config_id,
                items=[],
            )
            try:
                async with async_session_factory() as session:
                    generated_pricelist = await process_customer_pricelist(
                        customer=customer,
                        request=request,
                        session=session,
                        include_autoparts_response=False,
                    )
                excluded_sources = [
                    row
                    for row in (getattr(generated_pricelist, "generation_summary", {}) or {}).get(
                        "source_freshness", []
                    )
                    if row.get("excluded_from_delivery")
                ]
                if excluded_sources:
                    stale_excluded_count += 1
                    details = describe_stale_customer_pricelist_sources(excluded_sources)
                    logger.warning(
                        "Customer pricelist sent without stale sources: " "config_id=%s details=%s",
                        config_id,
                        details,
                    )
                    try:
                        async with async_session_factory() as notice_session:
                            stale_config = await notice_session.get(
                                CustomerPriceListConfig,
                                config_id,
                            )
                            notify = bool(
                                stale_config
                                and (
                                    stale_config.last_stale_blocked_at is None
                                    or stale_config.last_stale_blocked_at.date()
                                    != now_moscow().date()
                                )
                            )
                            if stale_config:
                                stale_config.last_stale_blocked_at = now_moscow()
                                notice_session.add(stale_config)
                            if notify:
                                stale_label = await _pricelist_config_label(
                                    notice_session, config_id
                                )
                                await create_admin_notifications(
                                    session=notice_session,
                                    title="Устаревший источник исключён из рассылки",
                                    message=(
                                        f"{stale_label}. "
                                        f"{details}. "
                                        "Остальные актуальные источники продолжают рассылаться."
                                    ),
                                    level="warning",
                                    link="/admin/customer-pricelists",
                                    payload={
                                        "notification_type": (
                                            "customer_pricelist_stale_sources_excluded"
                                        ),
                                        "customer_pricelist_config_id": int(config_id),
                                        "sources": excluded_sources,
                                    },
                                    commit=False,
                                )
                            await notice_session.commit()
                    except Exception as notify_exc:
                        logger.error(
                            "Failed to record excluded stale sources for config %s: %s",
                            config_id,
                            notify_exc,
                            exc_info=True,
                        )
                success_count += 1
            except Exception as exc:
                stale_blocked = isinstance(exc, StaleCustomerPricelistSourcesError)
                if stale_blocked:
                    stale_blocked_count += 1
                    logger.warning(
                        "Customer pricelist send postponed for stale sources: "
                        "config_id=%s details=%s",
                        config_id,
                        exc,
                    )
                    try:
                        async with async_session_factory() as err_session:
                            stale_config = await err_session.get(
                                CustomerPriceListConfig,
                                config_id,
                            )
                            notify = bool(
                                stale_config
                                and (
                                    stale_config.last_stale_blocked_at is None
                                    or stale_config.last_stale_blocked_at.date()
                                    != now_moscow().date()
                                )
                            )
                            if stale_config:
                                stale_config.last_stale_blocked_at = now_moscow()
                                err_session.add(stale_config)
                                await err_session.commit()
                            if notify:
                                await _notify_scheduler_issue(
                                    err_session,
                                    subject="Рассылка прайса отложена",
                                    text=(
                                        f"{await _pricelist_config_label(err_session, config_id)}. "
                                        f"{exc}"
                                    ),
                                )
                    except Exception as notify_exc:
                        logger.error(
                            "Failed to record stale customer pricelist block " "for config %s: %s",
                            config_id,
                            notify_exc,
                            exc_info=True,
                        )
                    continue
                error_count += 1
                logger.error(
                    "Error in send_scheduled_customer_pricelists_task " "for config %s: %s",
                    config_id,
                    exc,
                    exc_info=True,
                )
                try:
                    async with async_session_factory() as err_session:
                        await _notify_scheduler_issue(
                            err_session,
                            subject="Ошибка регламента отправки прайсов клиентам",
                            text=(
                                "Ошибка при автоматической отправке прайса. "
                                f"{await _pricelist_config_label(err_session, config_id)}.\n"
                                f"Причина: {exc}"
                            ),
                        )
                except Exception as notify_exc:
                    logger.error(
                        "Failed to send error notification for config %s: %s",
                        config_id,
                        notify_exc,
                    )
            finally:
                try:
                    async with async_session_factory() as attempt_session:
                        attempted_config = await attempt_session.get(
                            CustomerPriceListConfig,
                            config_id,
                        )
                        if attempted_config is not None:
                            attempted_config.last_attempt_at = now_moscow()
                            attempt_session.add(attempted_config)
                            await attempt_session.commit()
                except Exception as attempt_exc:
                    logger.error(
                        "Failed to record customer pricelist attempt for config %s: %s",
                        config_id,
                        attempt_exc,
                    )
                trim_process_memory(
                    logger,
                    context=("send_scheduled_customer_pricelists_task " f"config_id={config_id}"),
                )
                rss_after = process_rss_mb()
                memory_samples.append(
                    {
                        "config_id": config_id,
                        "rss_before_mb": (round(rss_before, 1) if rss_before is not None else None),
                        "rss_after_mb": (round(rss_after, 1) if rss_after is not None else None),
                    }
                )
            if rss_after is not None and rss_after >= CUSTOMER_PRICELIST_RSS_SOFT_LIMIT_MB:
                stopped_for_memory = True
                trace.details["__trace_status"] = "error"
                trace.details["error"] = (
                    "Остановлена очередь клиентских прайсов: RSS scheduler "
                    f"{rss_after:.1f} MB достиг безопасного лимита "
                    f"{CUSTOMER_PRICELIST_RSS_SOFT_LIMIT_MB} MB."
                )
                logger.critical(trace.details["error"])
                try:
                    async with async_session_factory() as err_session:
                        await _notify_scheduler_issue(
                            err_session,
                            subject=("Остановлена рассылка прайсов: высокая память"),
                            text=trace.details["error"],
                        )
                except Exception as notify_exc:
                    logger.error(
                        "Failed to notify about customer pricelist memory " "limit: %s",
                        notify_exc,
                    )
                break
        trace.details["success_count"] = success_count
        trace.details["error_count"] = error_count
        trace.details["stale_blocked_count"] = stale_blocked_count
        trace.details["stale_excluded_count"] = stale_excluded_count
        trace.details["memory_samples"] = memory_samples
        trace.details["stopped_for_memory"] = stopped_for_memory
        if error_count > 0:
            trace.details["__trace_status"] = "error"
        elif stale_blocked_count > 0 or stale_excluded_count > 0:
            trace.details["__trace_status"] = "needs_review"


async def price_control_run_task(app: FastAPI):
    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="price_control_run",
        job_name="Price control run task",
    ) as trace:
        async_session_factory = app.state.session_factory
        now = now_moscow()
        day_key = _day_key(now)
        time_key = now.strftime("%H:%M")
        async with async_session_factory() as session:
            try:
                stmt = select(PriceControlConfig).where(PriceControlConfig.is_active.is_(True))
                configs = (await session.execute(stmt)).scalars().all()
                if not configs:
                    trace.details["active_configs"] = 0
                    return
                trace.details["active_configs"] = len(configs)
                run_count = 0
                error_count = 0
                for config in configs:
                    schedule_days = config.schedule_days or []
                    schedule_times = config.schedule_times or ["09:00"]
                    if schedule_days and day_key not in schedule_days:
                        continue
                    if schedule_times and time_key not in schedule_times:
                        continue
                    if config.last_run_at:
                        last_key = config.last_run_at.strftime("%Y-%m-%d %H:%M")
                        now_key = now.strftime("%Y-%m-%d %H:%M")
                        if last_key == now_key:
                            continue
                    try:
                        await run_price_control(session, config)
                        run_count += 1
                    except Exception as exc:
                        error_count += 1
                        logger.error(
                            "Error running price control for config %s: %s",
                            config.id,
                            exc,
                            exc_info=True,
                        )
                        await _notify_scheduler_issue(
                            session,
                            subject="Ошибка регламента контроля цен",
                            text=(
                                "Ошибка при автоматическом контроле цен "
                                f"для config_id={config.id}.\n"
                                f"Текст ошибки: {exc}"
                            ),
                        )
                trace.details["run_count"] = run_count
                trace.details["error_count"] = error_count
                if error_count > 0:
                    trace.details["__trace_status"] = "error"
                logger.info("Completed price_control_run_task")
            except Exception as exc:
                logger.error(
                    f"Error in price_control_run_task: {exc}",
                    exc_info=True,
                )
                trace.details["error"] = str(exc)[:2000]
                trace.details["__trace_status"] = "error"
                await _notify_scheduler_issue(
                    session,
                    subject="Ошибка регламента контроля цен",
                    text=(
                        "Ошибка при автоматическом запуске контроля цен.\n" f"Текст ошибки: {exc}"
                    ),
                )


async def process_new_provider_emails(session: AsyncSession, app: FastAPI):
    """
    Обрабатывает все новые письма за сегодня,
    скачивая файлы для провайдеров и далее
    запускает функцию обработки прайслеста для каждого провайдера.
    """
    logger.info("Начинаем обработку писем провайдеров...")
    start_time = time.perf_counter()
    # Исход шага загрузки по каждой конфигурации — он попадает в журнал
    # запусков. Без этого молчащую конфигурацию невозможно отличить от
    # той, которой просто не пришло письмо.
    download_diagnostics: dict = {}
    downloaded = await get_emails(session=session, diagnostics=download_diagnostics)

    email_time = time.perf_counter()
    logger.info(f"get_emails() выполнена за {email_time - start_time:.2f} секунд")

    if not downloaded:
        logger.info("Новых писем для обработки не найдено.")
        return {
            "downloaded": 0,
            "successful": 0,
            "errors": 0,
            "review_required": 0,
            "error_details": [],
            "review_details": [],
            "processing_seconds": 0.0,
            "total_seconds": time.perf_counter() - start_time,
            "download_diagnostics": download_diagnostics,
        }
    rss_before = _process_rss_mb()
    logger.info(
        "Starting provider pricelist processing: files=%s parallelism=%s rss_mb=%s",
        len(downloaded),
        PRICE_PROVIDER_PROCESS_PARALLELISM,
        f"{rss_before:.1f}" if rss_before is not None else "n/a",
    )
    sem = asyncio.Semaphore(PRICE_PROVIDER_PROCESS_PARALLELISM)
    process_start = time.perf_counter()
    results = []
    processed_items = []
    stopped_for_memory = False
    try:
        for start in range(
            0,
            len(downloaded),
            PRICE_PROVIDER_PROCESS_PARALLELISM,
        ):
            batch = downloaded[start:start + PRICE_PROVIDER_PROCESS_PARALLELISM]
            tasks = [asyncio.create_task(_process_one(item, app, sem)) for item in batch]
            batch_results = await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )
            results.extend(batch_results)
            processed_items.extend(batch)
            trim_process_memory(
                logger,
                context="process_new_provider_emails batch",
            )
            batch_rss = _process_rss_mb()
            if batch_rss is not None and batch_rss >= PROVIDER_PRICELIST_RSS_SOFT_LIMIT_MB:
                stopped_for_memory = True
                logger.critical(
                    "Provider pricelist queue stopped for memory: "
                    "rss_mb=%.1f limit_mb=%s remaining=%s",
                    batch_rss,
                    PROVIDER_PRICELIST_RSS_SOFT_LIMIT_MB,
                    len(downloaded) - len(processed_items),
                )
                break
    except asyncio.CancelledError:
        # Отмену пробрасываем, а не глотаем. Пустой return отдавал
        # вызывающему None, тот сразу обращался к email_summary.get() и
        # штатная остановка контейнера превращалась в уведомление
        # «Ошибка при автоматической загрузке прайсов поставщиков:
        # 'NoneType' object has no attribute 'get'». Обработчик остановки
        # у вызывающего уже есть, ему и передаём.
        if getattr(app.state, "is_shutting_down", False):
            logger.info("Отмена обработки писем провайдеров при остановке")
        raise
    process_end = time.perf_counter()
    logger.info(f"Обработка прайса выполнена " f"за {process_end - process_start:.2f} секунд")
    successful = 0
    errors = 0
    review_required = 0
    error_details: list[dict[str, object]] = []
    review_details: list[dict[str, object]] = []
    for item, result in zip(processed_items, results):
        if isinstance(result, BaseException):
            errors += 1
            provider, filepath, provider_conf = item
            error_text = str(result).strip() or repr(result).strip()
            if not error_text:
                error_text = type(result).__name__
            error_details.append(
                {
                    "provider_id": getattr(provider, "id", None),
                    "provider_name": getattr(provider, "name", None),
                    "provider_config_id": getattr(provider_conf, "id", None),
                    "provider_config_name": getattr(
                        provider_conf,
                        "name_price",
                        None,
                    ),
                    "source_filename": os.path.basename(str(filepath or "")),
                    "error_type": type(result).__name__,
                    "error": error_text[:2000],
                }
            )
            logger.error(
                "Ошибка обработки прайс-листа provider_id=%s config_id=%s " "file=%s: %s",
                getattr(provider, "id", None),
                getattr(provider_conf, "id", None),
                os.path.basename(str(filepath or "")),
                error_text,
            )
        elif isinstance(result, dict) and result.get("status") == "needs_review":
            review_required += 1
            review_details.append(result)
        else:
            successful += 1

    total_time = time.perf_counter() - start_time
    logger.info(
        f"process_new_provider_emails завершена за {total_time:.2f} секунд. "
        f"Успешно: {successful}, На проверку: {review_required}, "
        f"Ошибок: {errors}"
    )
    rss_after = _process_rss_mb()
    if rss_after is not None:
        logger.info(
            "Finished provider pricelist processing: rss_mb=%.1f",
            rss_after,
        )
    return {
        "downloaded": len(downloaded),
        "successful": successful,
        "errors": errors,
        "review_required": review_required,
        "error_details": error_details,
        "review_details": review_details,
        "stopped_for_memory": stopped_for_memory,
        "remaining": len(downloaded) - len(processed_items),
        "processing_seconds": process_end - process_start,
        "total_seconds": total_time,
        "download_diagnostics": download_diagnostics,
    }


def _is_price_check_due(schedule) -> bool:
    if not schedule.enabled:
        return False
    now = now_moscow()
    day_key = now.strftime("%a").lower()[:3]
    time_key = now.strftime("%H:%M")
    if schedule.days and day_key not in schedule.days:
        return False
    if schedule.times and time_key not in schedule.times:
        return False
    return True


async def download_price_provider_task(app: FastAPI):
    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="download_price_provider",
        job_name="Download price provider task",
    ) as trace:
        logger.info("Starting download_price_provider_task")
        rss_before = _process_rss_mb()
        if rss_before is not None:
            logger.info("download_price_provider_task rss_before=%.1f", rss_before)
        async_session_factory = app.state.session_factory
        async with async_session_factory() as session:
            try:
                schedule = await crud_price_check_schedule.get_or_create(session)
                if not _is_price_check_due(schedule):
                    logger.info("Price check skipped by schedule")
                    trace.details["skipped_by_schedule"] = True
                    await crud_price_check_log.create(
                        session=session,
                        status="SKIP",
                        message="Skipped by schedule",
                    )
                    return
                # Проверяю наличие поставщика
                provider = await crud_provider.get_provider_or_none(
                    provider=PROVIDER_IN["name"], session=session
                )
                if not provider:
                    provider_in_model = ProviderCreate(**PROVIDER_IN)
                    provider = await crud_provider.create(obj_in=provider_in_model, session=session)
                    config_in_model = ProviderPriceListConfigCreate(**CONFIG_DATA_PROVIDER)
                    await crud_provider_pricelist_config.create(
                        provider_id=provider.id,
                        config_in=config_in_model,
                        session=session,
                    )
                    logger.info(f"Created initial provider with id: {provider.id}")
                trace.details["provider_id"] = getattr(provider, "id", None)
                trace.details["provider_name"] = getattr(provider, "name", None)
                email_summary = await process_new_provider_emails(session, app)
                if not email_summary:
                    # Сводки нет только если обработку прервали. Это не
                    # ошибка регламента, и уведомлять о ней не нужно.
                    logger.info("Обработка писем провайдеров прервана без сводки")
                    trace.details["interrupted_without_summary"] = True
                    return
                trace.details["email_processing_summary"] = email_summary
                if email_summary.get("stopped_for_memory"):
                    trace.details["__trace_status"] = "error"
                    trace.details["error"] = (
                        "Очередь прайсов остановлена по безопасному лимиту "
                        "памяти; осталось файлов: "
                        f"{int(email_summary.get('remaining') or 0)}."
                    )
                elif int(email_summary.get("errors") or 0) > 0:
                    trace.details["__trace_status"] = "error"
                    provider_errors = list(email_summary.get("error_details") or [])
                    trace.details["provider_errors"] = provider_errors
                    trace.details["error"] = "; ".join(
                        (
                            f"{row.get('provider_name') or 'Поставщик'} "
                            f"(config_id={row.get('provider_config_id')}), "
                            f"{row.get('source_filename') or 'файл не указан'}: "
                            f"{row.get('error') or row.get('error_type') or 'Ошибка'}"
                        )
                        for row in provider_errors[:10]
                    ) or (f"Не обработано прайсов: " f"{int(email_summary.get('errors') or 0)}")
                elif int(email_summary.get("review_required") or 0) > 0:
                    trace.details["__trace_status"] = "needs_review"
                    trace.details["review_required"] = email_summary.get("review_details")
                schedule.last_checked_at = now_moscow()
                session.add(schedule)
                await session.commit()
                await crud_price_check_log.create(
                    session=session,
                    status="OK",
                    message="Price check completed",
                )
                logger.info("Completed download_price_provider_task")
                rss_after = _process_rss_mb()
                if rss_after is not None:
                    logger.info(
                        "download_price_provider_task rss_after=%.1f",
                        rss_after,
                    )
            except asyncio.CancelledError:
                if getattr(app.state, "is_shutting_down", False):
                    logger.info("download_price_provider_task отменена при остановке")
                    trace.details["cancelled_on_shutdown"] = True
                    return
                raise
            except Exception as e:
                logger.error(f"Error in download_price_provider_task: {e}")
                trace.details["error"] = str(e)[:2000]
                trace.details["__trace_status"] = "error"
                await _notify_scheduler_issue(
                    session,
                    subject="Ошибка регламента загрузки прайсов",
                    text=(
                        "Ошибка при автоматической загрузке прайсов "
                        "поставщиков.\n"
                        f"Текст ошибки: {e}"
                    ),
                )
                try:
                    await crud_price_check_log.create(
                        session=session,
                        status="ERROR",
                        message=str(e)[:240],
                    )
                except Exception:
                    pass
                raise
            finally:
                trim_process_memory(logger, context="download_price_provider_task")


async def sync_auto_oem_crosses_task(app: FastAPI):
    logger.info("Starting sync_auto_oem_crosses_task")
    async_session_factory = app.state.session_factory
    async with async_session_factory() as session:
        try:
            result = await sync_automatic_oem_crosses(session)
            await session.commit()
            logger.info(
                "Completed sync_auto_oem_crosses_task: groups_checked=%s rows_created=%s",
                result.get("groups_checked", 0),
                result.get("rows_created", 0),
            )
        except asyncio.CancelledError:
            if getattr(app.state, "is_shutting_down", False):
                logger.info("sync_auto_oem_crosses_task отменена при остановке")
                return
            raise
        except Exception as e:
            await session.rollback()
            logger.error("Error in sync_auto_oem_crosses_task: %s", e)
            await _notify_scheduler_issue(
                session,
                subject="Ошибка автосоздания кроссов",
                text=(
                    "Ошибка при ночной синхронизации автокроссов "
                    "Dragonzap/original.\n"
                    f"Текст ошибки: {e}"
                ),
            )


async def cleanup_old_pricelists_task(app: FastAPI):
    async_session_factory = app.state.session_factory
    async with async_session_factory() as session:
        try:
            should_run, setting = await _should_run_scheduled_job(session, "cleanup_old_pricelists")
            if not should_run:
                return
            logger.info("Starting cleanup_old_pricelists_task")
            total_deleted = 0
            total_deleted_customer = 0
            while True:
                cleanup = crud_pricelist.cleanup_old_pricelists_keep_last_n
                deleted = await cleanup(
                    session=session,
                    keep_last_n=5,
                    batch_size=500,
                )
                total_deleted += deleted
                if deleted == 0:
                    break
            while True:
                cleanup = crud_customer_pricelist.cleanup_old_pricelists_keep_last_n
                deleted = await cleanup(
                    session=session,
                    keep_last_n=MAX_PRICE_LISTS,
                    # Мелкими порциями: в копии десятки тысяч строк, а на
                    # диске мало места под журнал большой транзакции.
                    batch_size=10,
                )
                total_deleted_customer += deleted
                if deleted == 0:
                    break
            deleted_review_files = await cleanup_completed_pricelist_review_files(session)
            logger.info(
                f"Cleanup finished. "
                f"Deleted provider pricelists: {total_deleted}; "
                f"deleted customer pricelists: {total_deleted_customer}; "
                f"deleted completed review files: {deleted_review_files}"
            )
            if setting:
                await _mark_scheduler_ran(session, setting, now_moscow())
        except Exception as e:
            logger.error(f"Error in cleanup_old_pricelists_task: {e}", exc_info=True)
            await _notify_scheduler_issue(
                session,
                subject="Ошибка регламента очистки прайсов",
                text=("Ошибка при автоматической очистке старых прайсов.\n" f"Текст ошибки: {e}"),
            )
            await session.rollback()


async def check_provider_pricelist_staleness_task(app: FastAPI):
    logger.info("Starting check_provider_pricelist_staleness_task")
    async_session_factory = app.state.session_factory
    async with async_session_factory() as session:
        try:
            now = now_moscow()
            pending_reviews = (
                (
                    await session.execute(
                        select(ProviderPricelistReview)
                        .options(
                            selectinload(ProviderPricelistReview.provider),
                            selectinload(ProviderPricelistReview.provider_config),
                        )
                        .where(ProviderPricelistReview.status == "pending")
                        .order_by(ProviderPricelistReview.created_at.asc())
                    )
                )
                .scalars()
                .all()
            )
            for review in pending_reviews:
                review_link = f"/providers/{review.provider_id}/edit?pricelist_review={review.id}"
                has_open_notification = bool(
                    (
                        await session.execute(
                            select(AppNotification.id)
                            .where(
                                AppNotification.link == review_link,
                                AppNotification.read_at.is_(None),
                            )
                            .limit(1)
                        )
                    ).scalar_one_or_none()
                )
                if has_open_notification:
                    continue
                provider_name = (
                    str(getattr(review.provider, "name", "") or "").strip()
                    or f"Поставщик #{review.provider_id}"
                )
                config_name = (
                    str(getattr(review.provider_config, "name_price", "") or "").strip()
                    or f"#{review.provider_config_id}"
                )
                await create_admin_notifications(
                    session=session,
                    title=f"Прайс заблокирован: {provider_name} / {config_name}",
                    message=(
                        f"Файл {review.source_filename} ожидает обязательной "
                        "проверки. Примите и опубликуйте его либо отклоните "
                        "с указанием причины."
                    ),
                    level="error",
                    link=review_link,
                    payload={
                        "notification_type": "provider_pricelist_review",
                        "review_id": int(review.id),
                        "provider_id": int(review.provider_id),
                        "provider_config_id": int(review.provider_config_id),
                        "provider_name": provider_name,
                        "config_name": config_name,
                        "source_filename": review.source_filename,
                        "reasons": list(review.reasons or []),
                        "metrics": dict(review.metrics or {}),
                        "examples": list(review.examples or []),
                    },
                    commit=False,
                )
            stmt = (
                select(ProviderPriceListConfig)
                .options(selectinload(ProviderPriceListConfig.provider))
                .where(ProviderPriceListConfig.is_active.is_(True))
            )
            configs = (await session.execute(stmt)).scalars().all()

            for config in configs:
                threshold = (
                    3
                    if config.max_days_without_update is None
                    else int(config.max_days_without_update)
                )
                if threshold <= 0:
                    continue
                if config.stale_override_until is not None and config.stale_override_until > now:
                    continue
                last_price_stmt = (
                    select(PriceList.date)
                    .where(PriceList.provider_config_id == config.id)
                    .order_by(PriceList.date.desc())
                    .limit(1)
                )
                last_date = (await session.execute(last_price_stmt)).scalar()
                if not last_date:
                    continue
                days_diff = (now.date() - last_date).days
                if days_diff <= threshold:
                    continue

                if config.last_stale_alert_at and config.last_stale_alert_at.date() == now.date():
                    continue

                if config.provider_id:
                    await crud_price_stale_alert.create(
                        session=session,
                        provider_id=config.provider_id,
                        provider_config_id=config.id,
                        days_diff=days_diff,
                        last_price_date=last_date,
                    )
                    provider = config.provider
                    provider_name = (
                        str(getattr(provider, "name", "") or "").strip()
                        or f"Поставщик #{config.provider_id}"
                    )
                    config_label = config.name_price or f"#{config.id}"
                    await create_admin_notifications(
                        session=session,
                        title=f"Устарел прайс: {provider_name}",
                        message=(
                            f"Источник «{config_label}» не обновлялся "
                            f"{days_diff} дн. Последний прайс: "
                            f"{last_date.strftime('%d.%m.%Y')}. "
                            "Выберите действие, чтобы продолжить работу."
                        ),
                        level="warning",
                        link=f"/providers/{config.provider_id}/edit",
                        payload={
                            "notification_type": "pricelist_stale_action",
                            "provider_id": int(config.provider_id),
                            "provider_name": provider_name,
                            "provider_config_id": int(config.id),
                            "provider_config_name": config_label,
                            "days_diff": int(days_diff),
                            "last_price_date": last_date.isoformat(),
                            "max_days_without_update": int(threshold),
                        },
                        commit=False,
                    )
                config.last_stale_alert_at = now
                session.add(config)

            await session.commit()
            logger.info("Completed check_provider_pricelist_staleness_task")
        except Exception as e:
            logger.error(
                f"Error in check_provider_pricelist_staleness_task: {e}",
                exc_info=True,
            )
            await _notify_scheduler_issue(
                session,
                subject="Ошибка регламента проверки устаревших прайсов",
                text=(
                    "Ошибка при автоматической проверке давности прайсов.\n" f"Текст ошибки: {e}"
                ),
            )
            await session.rollback()


async def _pricelist_refreshed_after_alert(
    session: AsyncSession, config: ProviderPriceListConfig, alert, now: datetime
) -> bool:
    """Прайс уже обновили после утренней тревоги: повторно напоминать не нужно.

    Тревога создаётся раз в сутки, а рассылка по ней идёт каждый час до
    полуночи. Без этой проверки уведомление «устарел» продолжало всплывать
    после того, как прайс загрузили.
    """
    threshold = 3 if config.max_days_without_update is None else int(config.max_days_without_update)
    last_date = (
        await session.execute(
            select(PriceList.date)
            .where(PriceList.provider_config_id == config.id)
            .order_by(PriceList.date.desc())
            .limit(1)
        )
    ).scalar()
    if last_date is None:
        return False
    return last_date > alert.last_price_date or (now.date() - last_date).days <= threshold


async def notify_pricelist_stale_task(app: FastAPI):
    async_session_factory = app.state.session_factory
    async with async_session_factory() as session:
        try:
            should_run, setting = await _should_run_scheduled_job(session, "pricelist_stale_notify")
            if not should_run:
                return
            logger.info("Starting notify_pricelist_stale_task")
            now = now_moscow()
            start = now.replace(hour=0, minute=0, second=0, microsecond=0)
            end = start + timedelta(days=1)
            stmt = (
                select(PriceListStaleAlert, ProviderPriceListConfig, Provider)
                .join(
                    ProviderPriceListConfig,
                    ProviderPriceListConfig.id == PriceListStaleAlert.provider_config_id,
                )
                .join(
                    Provider,
                    Provider.id == PriceListStaleAlert.provider_id,
                )
                .where(
                    PriceListStaleAlert.created_at >= start,
                    PriceListStaleAlert.created_at < end,
                )
                .order_by(
                    Provider.name.asc(),
                    ProviderPriceListConfig.name_price.asc().nulls_last(),
                    PriceListStaleAlert.days_diff.desc(),
                )
            )
            rows = (await session.execute(stmt)).all()
            if not rows:
                logger.info("No stale pricelist alerts for today")
                return

            seen_keys = set()
            unique_rows = []
            for alert, config, provider in rows:
                key = (alert.provider_id, alert.provider_config_id)
                if key in seen_keys:
                    continue
                seen_keys.add(key)
                unique_rows.append((alert, config, provider))

            for alert, config, provider in unique_rows:
                if config.stale_override_until is not None and config.stale_override_until > now:
                    continue
                if await _pricelist_refreshed_after_alert(session, config, alert, now):
                    continue
                config_label = config.name_price or f"#{config.id}"
                await create_admin_notifications(
                    session=session,
                    title=f"Устарел прайс: {provider.name}",
                    message=(
                        f"Источник «{config_label}» не обновлялся "
                        f"{alert.days_diff} дн. Последний прайс: "
                        f"{alert.last_price_date.strftime('%d.%m.%Y')}. "
                        "Выберите действие, чтобы продолжить работу."
                    ),
                    level="warning",
                    link=f"/providers/{provider.id}/edit",
                    payload={
                        "notification_type": "pricelist_stale_action",
                        "provider_id": int(provider.id),
                        "provider_name": provider.name,
                        "provider_config_id": int(config.id),
                        "provider_config_name": config_label,
                        "days_diff": int(alert.days_diff),
                        "last_price_date": alert.last_price_date.isoformat(),
                        "max_days_without_update": int(
                            config.max_days_without_update
                            if config.max_days_without_update is not None
                            else 3
                        ),
                    },
                    commit=False,
                )
            await session.commit()
            logger.info(
                "Sent actionable stale pricelist notifications to admins: count=%s",
                len(unique_rows),
            )
            if setting:
                await _mark_scheduler_ran(session, setting, now)
        except Exception as e:
            logger.error(f"Error in notify_pricelist_stale_task: {e}", exc_info=True)
            await _notify_scheduler_issue(
                session,
                subject="Ошибка регламента уведомлений об устаревших прайсах",
                text=(
                    "Ошибка при автоматической отправке уведомлений "
                    f"об устаревших прайсах.\nТекст ошибки: {e}"
                ),
            )


async def cleanup_pricelist_stale_alerts_task(app: FastAPI):
    async_session_factory = app.state.session_factory
    async with async_session_factory() as session:
        try:
            should_run, setting = await _should_run_scheduled_job(
                session, "pricelist_stale_cleanup"
            )
            if not should_run:
                return
            logger.info("Starting cleanup_pricelist_stale_alerts_task")
            now = now_moscow()
            cutoff = now - timedelta(days=PRICELIST_STALE_ALERT_RETENTION_DAYS)
            stmt = delete(PriceListStaleAlert).where(PriceListStaleAlert.created_at < cutoff)
            result = await session.execute(stmt)
            await session.commit()
            logger.info(
                "Cleanup stale pricelist alerts removed %s rows",
                result.rowcount or 0,
            )
            if setting:
                await _mark_scheduler_ran(session, setting, now)
        except Exception as e:
            logger.error(
                f"Error in cleanup_pricelist_stale_alerts_task: {e}",
                exc_info=True,
            )
            await _notify_scheduler_issue(
                session,
                subject="Ошибка регламента очистки алертов по прайсам",
                text=(
                    "Ошибка при автоматической очистке алертов " f"по прайсам.\nТекст ошибки: {e}"
                ),
            )
            await session.rollback()


async def collect_system_metrics_snapshot_task(app: FastAPI):
    async_session_factory = app.state.session_factory
    async with async_session_factory() as session:
        try:
            should_run, setting = await _should_run_scheduled_job(session, "metrics_snapshot")
            if not should_run:
                return
            logger.info("Starting collect_system_metrics_snapshot_task")
            summary = await get_monitor_summary(session=session, app=app)
            payload = build_snapshot_payload(summary)
            await crud_system_metric_snapshot.create(session=session, payload=payload)
            sizes = {item["table"]: item["size_bytes"] for item in await table_stats(session)}
            async with tracked_execution(
                app,
                trace_type=TABLE_SIZES_TRACE,
                job_key=TABLE_SIZES_TRACE,
                job_name="Table sizes",
                details={"tables": sizes},
            ):
                pass
            if setting:
                await _mark_scheduler_ran(session, setting, now_moscow())
            logger.info("Completed collect_system_metrics_snapshot_task")
        except Exception as e:
            logger.error(
                f"Error in collect_system_metrics_snapshot_task: {e}",
                exc_info=True,
            )
            await _notify_scheduler_issue(
                session,
                subject="Ошибка регламента сбора системных метрик",
                text=("Ошибка при автоматическом сборе системных метрик.\n" f"Текст ошибки: {e}"),
            )


async def check_watchlist_site_task(app: FastAPI):
    async_session_factory = app.state.session_factory
    async with async_session_factory() as session:
        try:
            should_run, setting = await _should_run_scheduled_job(session, "watchlist_site_check")
            if not should_run:
                return
            logger.info("Starting check_watchlist_site_task")
            await check_watchlist_site(session)
            logger.info("Completed check_watchlist_site_task")
            if setting:
                await _mark_scheduler_ran(session, setting, now_moscow())
        except Exception as e:
            logger.error(f"Error in check_watchlist_site_task: {e}")
            await _notify_scheduler_issue(
                session,
                subject="Ошибка регламента проверки watchlist сайта",
                text=("Ошибка при автоматической проверке watchlist сайта.\n" f"Текст ошибки: {e}"),
            )


async def notify_watchlist_task(app: FastAPI):
    async_session_factory = app.state.session_factory
    async with async_session_factory() as session:
        try:
            should_run, setting = await _should_run_scheduled_job(session, "watchlist_notify")
            if not should_run:
                return
            logger.info("Starting notify_watchlist_task")
            await send_watchlist_daily_notifications(session)
            logger.info("Completed notify_watchlist_task")
            if setting:
                await _mark_scheduler_ran(session, setting, now_moscow())
        except Exception as e:
            logger.error(f"Error in notify_watchlist_task: {e}")
            await _notify_scheduler_issue(
                session,
                subject="Ошибка регламента уведомлений watchlist",
                text=(
                    "Ошибка при автоматической отправке уведомлений "
                    f"watchlist.\nТекст ошибки: {e}"
                ),
            )


async def fetch_inbox_emails_task(app: FastAPI, *, priority_only: bool = False):
    """Fetch all configured inbox folders or only priority primary folders."""
    async_session_factory = app.state.session_factory
    if priority_only:
        async with async_session_factory() as session:
            if await session.scalar(priority_inbox_accounts().limit(1)) is None:
                return
    job_key = "fetch_priority_inbox_emails" if priority_only else "fetch_inbox_emails"
    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key=job_key,
        job_name="Fetch inbox emails task",
    ) as trace:
        async with async_session_factory() as session:
            result = None
            try:
                logger.info("Starting fetch_inbox_emails_task")
                result = await asyncio.wait_for(
                    fetch_and_store_emails(session, days=3, priority_only=priority_only),
                    timeout=FETCH_INBOX_TASK_TIMEOUT_SEC,
                )
                trace.details.update(
                    {
                        "fetched": getattr(result, "fetched", None),
                        "stored": getattr(result, "stored", None),
                        "auto_processed": result.auto_processed,
                        "busy_accounts": result.busy_accounts,
                        "failed_accounts": result.failed_accounts,
                    }
                )
                if result.failed_accounts:
                    trace.details["__trace_status"] = "warning"
                logger.info(
                    "fetch_inbox_emails_task done: " "fetched=%s stored=%s auto_processed=%s",
                    result.fetched,
                    result.stored,
                    result.auto_processed,
                )
            except Exception as e:
                logger.error("Error in fetch_inbox_emails_task: %s", e)
                trace.details["error"] = str(e)[:2000]
                trace.details["__trace_status"] = "error"
            finally:
                # Trim after substantial mail processing, not on every priority health check.
                if not priority_only or (result and result.fetched):
                    trim_process_memory(logger, context=job_key)


async def cleanup_inbox_emails_task(app: FastAPI):
    """Удаляет письма из InboxEmail старше 7 дней."""
    async_session_factory = app.state.session_factory
    async with async_session_factory() as session:
        try:
            deleted = await cleanup_inbox_emails(session, max_days=7)
            logger.info("cleanup_inbox_emails_task: deleted %s old emails", deleted)
        except Exception as e:
            logger.error("Error in cleanup_inbox_emails_task: %s", e)


async def remind_reclamation_suppliers_task(app: FastAPI):
    async_session_factory = app.state.session_factory
    async with async_session_factory() as session:
        try:
            from dz_fastapi.services.reclamation_replies import remind_silent_suppliers

            sent = await remind_silent_suppliers(session)
            if sent:
                logger.info("Напоминаний поставщикам о возвратах: %s", sent)
        except Exception as e:
            logger.error("Supplier return reminders failed: %s", e, exc_info=True)


async def export_cost_prices_to_1c_task(app: FastAPI):
    async_session_factory = app.state.session_factory
    async with async_session_factory() as session:
        try:
            from dz_fastapi.services.one_c_prices import request_cost_export

            export = await request_cost_export(session)
            await session.commit()
            if export is not None:
                logger.info("Закупочные цены для 1С: %s", export.total)
        except Exception as e:
            logger.error("Cost price export to 1C failed: %s", e, exc_info=True)


async def cleanup_reclamation_files_task(app: FastAPI):
    """Удаляет старые файлы только у закрытых рекламаций."""
    async_session_factory = app.state.session_factory
    async with async_session_factory() as session:
        try:
            result = await cleanup_closed_reclamation_files(
                session,
                max_days=RECLAMATION_ATTACHMENT_RETENTION_DAYS,
            )
            logger.info(
                "cleanup_reclamation_files_task: retention_days=%s result=%s",
                RECLAMATION_ATTACHMENT_RETENTION_DAYS,
                result,
            )
        except Exception as e:
            logger.error(
                "Error in cleanup_reclamation_files_task: %s",
                e,
                exc_info=True,
            )


async def auto_refuse_supplier_items_task(app: FastAPI):
    """Фиксирует просрочку ответа без изменения суммы отказов."""
    async_session_factory = app.state.session_factory
    async with async_session_factory() as session:
        try:
            marked = await mark_auto_refused_supplier_items(session)
            if marked:
                logger.info(
                    "auto_refuse_supplier_items_task: marked %s items " "as overdue",
                    marked,
                )
            else:
                logger.debug("auto_refuse_supplier_items_task: nothing to mark")
        except Exception as e:
            logger.error("Error in auto_refuse_supplier_items_task: %s", e)


# ── Cleanup накапливаемых таблиц ─────────────────────────────────────────────

PRICE_HISTORY_RETENTION_DAYS = int(os.getenv("PRICE_HISTORY_RETENTION_DAYS", "365"))
APP_NOTIFICATION_RETENTION_DAYS = int(os.getenv("APP_NOTIFICATION_RETENTION_DAYS", "7"))
METRIC_SNAPSHOT_RETENTION_DAYS = int(os.getenv("METRIC_SNAPSHOT_RETENTION_DAYS", "60"))
PRICE_CHECK_LOG_RETENTION_DAYS = int(os.getenv("PRICE_CHECK_LOG_RETENTION_DAYS", "30"))
SUPPLIER_MSG_RETENTION_DAYS = int(os.getenv("SUPPLIER_MSG_RETENTION_DAYS", "7"))
EXECUTION_TRACE_RETENTION_DAYS = int(os.getenv("EXECUTION_TRACE_RETENTION_DAYS", "3"))


async def refresh_turnover_summary_task(app: FastAPI):
    """Пересчитывает autopartturnoversummary (наши заказы + рынок).

    Тултип в поиске и страница отчёта читают только эту готовую таблицу —
    без неё сигнал оборота просто не появится в интерфейсе.
    """
    from dz_fastapi.analytics.turnover import refresh_turnover_summary

    async with tracked_execution(
        app,
        trace_type="scheduler_job",
        job_key="refresh_turnover_summary",
        job_name="Refresh autopart turnover summary",
    ) as trace:
        async_session_factory = app.state.session_factory
        async with async_session_factory() as session:
            try:
                logger.info("Starting refresh_turnover_summary_task")
                affected = await asyncio.wait_for(
                    refresh_turnover_summary(session),
                    timeout=900,
                )
                trace.details["updated_rows"] = int(affected)
                logger.info("refresh_turnover_summary_task finished: rows=%s", affected)
            except Exception as e:
                logger.error("Error in refresh_turnover_summary_task: %s", e, exc_info=True)
                await session.rollback()
                await _notify_scheduler_issue(
                    session,
                    subject="Ошибка пересчёта сводки оборота",
                    text=(
                        "Ошибка при ночном пересчёте autopartturnoversummary.\n"
                        f"Текст ошибки: {e}"
                    ),
                )
                raise


async def cleanup_price_history_task(app: FastAPI):
    """Удаляет записи AutoPartPriceHistory старше PRICE_HISTORY_RETENTION_DAYS.

    История цен нужна для графиков (~30–90 дней), старше — балласт.
    Удаляем батчами чтобы не держать тяжёлый DELETE долго.
    """
    from dz_fastapi.models.autopart import AutoPartPriceHistory

    async_session_factory = app.state.session_factory
    cutoff = now_moscow() - timedelta(days=PRICE_HISTORY_RETENTION_DAYS)
    total_deleted = 0
    batch_size = 5000
    async with async_session_factory() as session:
        try:
            while True:
                # Выбираем ID батчем, затем удаляем — чтобы не держать lock
                ids_stmt = (
                    select(AutoPartPriceHistory.id)
                    .where(AutoPartPriceHistory.created_at < cutoff)
                    .limit(batch_size)
                )
                ids = (await session.execute(ids_stmt)).scalars().all()
                if not ids:
                    break
                await session.execute(
                    delete(AutoPartPriceHistory).where(AutoPartPriceHistory.id.in_(ids))
                )
                await session.commit()
                total_deleted += len(ids)
                if len(ids) < batch_size:
                    break
            if total_deleted:
                logger.info(
                    "cleanup_price_history_task: deleted %s rows " "(older than %s days)",
                    total_deleted,
                    PRICE_HISTORY_RETENTION_DAYS,
                )
        except Exception as exc:
            logger.error(
                "Error in cleanup_price_history_task: %s",
                exc,
                exc_info=True,
            )
            await session.rollback()


async def cleanup_app_notifications_task(app: FastAPI):
    """Удаляет AppNotification старше APP_NOTIFICATION_RETENTION_DAYS.

    Уведомления нужны только для текущей работы менеджера.
    Прочитанные удаляем быстрее (14 дней), непрочитанные — медленнее (30 дней).
    """
    from dz_fastapi.models.notification import AppNotification

    async_session_factory = app.state.session_factory
    now = now_moscow()
    cutoff_read = now - timedelta(days=APP_NOTIFICATION_RETENTION_DAYS)
    cutoff_unread = now - timedelta(days=APP_NOTIFICATION_RETENTION_DAYS)
    total_deleted = 0
    async with async_session_factory() as session:
        try:
            # Удаляем прочитанные (read_at IS NOT NULL) старше 14 дней
            r1 = await session.execute(
                delete(AppNotification).where(
                    AppNotification.read_at.isnot(None),
                    AppNotification.created_at < cutoff_read,
                )
            )
            total_deleted += r1.rowcount or 0

            # Удаляем непрочитанные старше 30 дней
            r2 = await session.execute(
                delete(AppNotification).where(
                    AppNotification.read_at.is_(None),
                    AppNotification.created_at < cutoff_unread,
                )
            )
            total_deleted += r2.rowcount or 0

            await session.commit()
            if total_deleted:
                logger.info(
                    "cleanup_app_notifications_task: deleted %s notifications",
                    total_deleted,
                )
        except Exception as exc:
            logger.error(
                "Error in cleanup_app_notifications_task: %s",
                exc,
                exc_info=True,
            )
            await session.rollback()


async def cleanup_metric_snapshots_task(app: FastAPI):
    """Удаляет SystemMetricSnapshot старше METRIC_SNAPSHOT_RETENTION_DAYS."""
    from dz_fastapi.models.settings import SystemMetricSnapshot

    async_session_factory = app.state.session_factory
    cutoff = now_moscow() - timedelta(days=METRIC_SNAPSHOT_RETENTION_DAYS)
    async with async_session_factory() as session:
        try:
            result = await session.execute(
                delete(SystemMetricSnapshot).where(SystemMetricSnapshot.created_at < cutoff)
            )
            await session.commit()
            deleted = result.rowcount or 0
            if deleted:
                logger.info(
                    "cleanup_metric_snapshots_task: deleted %s snapshots " "(older than %s days)",
                    deleted,
                    METRIC_SNAPSHOT_RETENTION_DAYS,
                )
        except Exception as exc:
            logger.error(
                "Error in cleanup_metric_snapshots_task: %s",
                exc,
                exc_info=True,
            )
            await session.rollback()


async def cleanup_misc_logs_task(app: FastAPI):
    """Очищает служебные логи и старые IGNORED/закрытые SupplierOrderMessage."""
    from dz_fastapi.models.partner import SupplierOrderMessage, SupplierReceipt
    from dz_fastapi.models.settings import ExecutionTrace, PriceCheckLog

    async_session_factory = app.state.session_factory
    now = now_moscow()
    log_cutoff = now - timedelta(days=PRICE_CHECK_LOG_RETENTION_DAYS)
    msg_cutoff = now - timedelta(days=SUPPLIER_MSG_RETENTION_DAYS)
    trace_cutoff = now - timedelta(days=EXECUTION_TRACE_RETENTION_DAYS)
    async with async_session_factory() as session:
        try:
            # PriceCheckLog — хранить 30 дней
            r1 = await session.execute(
                delete(PriceCheckLog).where(PriceCheckLog.checked_at < log_cutoff)
            )
            deleted_logs = r1.rowcount or 0

            # SupplierOrderMessage со статусом IGNORED — старше 90 дней
            # (записи в процессе — не трогаем)
            r2 = await session.execute(
                delete(SupplierOrderMessage).where(
                    SupplierOrderMessage.message_type == "IGNORED",
                    SupplierOrderMessage.received_at < msg_cutoff,
                    ~select(SupplierReceipt.id)
                    .where(SupplierReceipt.source_message_id == SupplierOrderMessage.id)
                    .exists(),
                )
            )
            deleted_msgs = r2.rowcount or 0

            # ExecutionTrace — хранить 14 дней
            r3 = await session.execute(
                delete(ExecutionTrace).where(
                    ExecutionTrace.started_at < trace_cutoff,
                    # Замеры таблиц нужны дольше: по ним считается прирост за неделю.
                    or_(
                        ExecutionTrace.trace_type != TABLE_SIZES_TRACE,
                        ExecutionTrace.started_at < now - timedelta(days=10),
                    ),
                )
            )
            deleted_traces = r3.rowcount or 0

            await session.commit()
            logger.info(
                "cleanup_misc_logs_task: deleted %s price_check_logs, "
                "%s ignored supplier_messages, %s execution_traces",
                deleted_logs,
                deleted_msgs,
                deleted_traces,
            )
        except Exception as exc:
            logger.error(
                "Error in cleanup_misc_logs_task: %s",
                exc,
                exc_info=True,
            )
            await session.rollback()


async def mark_overdue_invoices_task(app: FastAPI):
    """Переводит просроченные счета на оплату в статус 'overdue'.

    Затрагивает счета в статусах 'sent' и 'partially_paid',
    у которых due_date < сегодня (по московскому времени).
    """
    from sqlalchemy import update

    from dz_fastapi.models.finance import InvoiceStatus, PaymentInvoice

    today = now_moscow().date()
    async_session_factory = app.state.session_factory

    async with async_session_factory() as session:
        try:
            result = await session.execute(
                update(PaymentInvoice)
                .where(
                    PaymentInvoice.due_date < today,
                    PaymentInvoice.status.in_(
                        [
                            InvoiceStatus.SENT,
                            InvoiceStatus.PARTIALLY_PAID,
                        ]
                    ),
                )
                .values(status=InvoiceStatus.OVERDUE)
                .execution_options(synchronize_session=False)
            )
            count = result.rowcount or 0
            await session.commit()
            logger.info(
                "mark_overdue_invoices_task: marked %s invoices as overdue",
                count,
            )
        except Exception as exc:
            logger.error(
                "Error in mark_overdue_invoices_task: %s",
                exc,
                exc_info=True,
            )
            await session.rollback()

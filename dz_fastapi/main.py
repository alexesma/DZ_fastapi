import asyncio
import logging
import os
import time
from contextlib import asynccontextmanager
from logging.handlers import RotatingFileHandler
from typing import AsyncIterator

from fastapi import Depends, FastAPI
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from dz_fastapi.api.auth import router as auth_router
from dz_fastapi.api.autopart import router as autopart_router
from dz_fastapi.api.barter import router as barter_router
from dz_fastapi.api.brand import router as brand_router
from dz_fastapi.api.certificate import router as certificate_router
from dz_fastapi.api.client_contracts import router as client_contracts_router
from dz_fastapi.api.countries import router as countries_router
from dz_fastapi.api.cross import router as cross_router
from dz_fastapi.api.customer_assembly import router as customer_assembly_router
from dz_fastapi.api.customer_order import router as customer_order_router
from dz_fastapi.api.dashboard import router as dashboard_router
from dz_fastapi.api.deps import get_current_user
from dz_fastapi.api.diadoc import router as diadoc_router
from dz_fastapi.api.diadoc_etrn import router as diadoc_etrn_router
from dz_fastapi.api.email_account import router as email_account_router
from dz_fastapi.api.email_log import router as email_log_router
from dz_fastapi.api.email_outbox import router as email_outbox_router
from dz_fastapi.api.emex import router as emex_router
from dz_fastapi.api.finance import router as finance_router
from dz_fastapi.api.inbox_email import router as inbox_router
from dz_fastapi.api.inventory import router as inventory_router
from dz_fastapi.api.notifications import router as notifications_router
from dz_fastapi.api.one_c import router as one_c_router
from dz_fastapi.api.one_c_workspace import router as one_c_workspace_router
from dz_fastapi.api.order import router as order_router
from dz_fastapi.api.order_status_mapping import router as order_status_mapping_router
from dz_fastapi.api.ozon import router as ozon_router
from dz_fastapi.api.partner import router as partner_router
from dz_fastapi.api.partssoft import router as partssoft_router
from dz_fastapi.api.price_control import router as price_control_router
from dz_fastapi.api.print_forms import router as print_forms_router
from dz_fastapi.api.print_jobs import router as print_jobs_router
from dz_fastapi.api.process_architecture import router as process_architecture_router
from dz_fastapi.api.receiving_scan import router as receiving_scan_router
from dz_fastapi.api.reclamation import router as reclamation_router
from dz_fastapi.api.regulatory import router as regulatory_router
from dz_fastapi.api.resend_webhook import router as resend_webhook_router
from dz_fastapi.api.scan import router as scan_router
from dz_fastapi.api.services_suppliers import router as suppliers_api_router
from dz_fastapi.api.services_tiss import router as tiss_router
from dz_fastapi.api.settings import router as settings_router
from dz_fastapi.api.shipment_corrections import router as shipment_corrections_router
from dz_fastapi.api.telegram_outbox import router as telegram_outbox_router
from dz_fastapi.api.trips import router as trips_router
from dz_fastapi.api.uploads import mount_uploads
from dz_fastapi.api.watchlist import router as watchlist_router
from dz_fastapi.api.wb import router as wb_router
from dz_fastapi.api.webchat import router as webchat_router
from dz_fastapi.api.yandex import router as yandex_router
from dz_fastapi.api.zzap import router as zzap_router
from dz_fastapi.core.config import settings
from dz_fastapi.core.constants import get_upload_dir
from dz_fastapi.core.db import dispose_engines, get_async_session
from dz_fastapi.services.auth import ensure_admin_user
from dz_fastapi.services.scheduler import start_scheduler
from dz_fastapi.services.telegram_bot import start_telegram_bot

# --- Логирование ---
# Настройка логгера
logger = logging.getLogger("dz_fastapi")
LOG_LEVEL_NAME = os.getenv("APP_LOG_LEVEL", "INFO").strip().upper()
LOG_LEVEL = getattr(logging, LOG_LEVEL_NAME, logging.INFO)
logger.setLevel(LOG_LEVEL)


def _env_flag(name: str, default: str = "1") -> bool:
    return os.getenv(name, default).strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }


# По умолчанию планировщик в API-процессе ВЫКЛЮЧЕН: тяжёлые регламенты
# (загрузка прайсов, почта, документы) должны жить в отдельном контейнере
# scheduler (RUN_MODE=scheduler → dz_fastapi.scheduler_runner). Иначе
# CPU-нагрузка регламентов блокирует HTTP-запросы. Все compose-файлы
# задают ENABLE_SCHEDULER явно.
ENABLE_SCHEDULER = _env_flag("ENABLE_SCHEDULER", "0")
ENABLE_TELEGRAM_BOT = _env_flag("ENABLE_TELEGRAM_BOT", "1")

# Создание обработчика для записи логов в файл
handler = RotatingFileHandler(
    "dz_fastapi.log", maxBytes=200000, backupCount=100
)
handler.setLevel(LOG_LEVEL)

# Создание формата для логов
formatter = logging.Formatter(
    "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
handler.setFormatter(formatter)
# Добавление обработчика к логгеру
logger.addHandler(handler)


# --- Используем одну общую фабрику из app.state ---
async def new_session(app: FastAPI) -> AsyncIterator[AsyncSession]:
    session_factory: async_sessionmaker[AsyncSession] = (
        app.state.session_factory
    )
    async with session_factory() as s:
        yield s


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 1) Создаём одну фабрику сессий и кладём в app.state
    app.state.session_factory = get_async_session()
    app.state.is_shutting_down = False
    app.state.started_at = time.time()
    try:
        async with app.state.session_factory() as session:
            await ensure_admin_user(session)
    except Exception as e:
        logger.error(f"Failed to ensure admin user: {e}")
    try:
        from dz_fastapi.services.countries import reload_directory

        async with app.state.session_factory() as session:
            await reload_directory(session)
    except Exception as e:
        logger.error(f"Failed to load country directory: {e}")
    # 2) Стартуем планировщик, если он включён в этом процессе
    app.state.scheduler = None
    if ENABLE_SCHEDULER:
        scheduler = start_scheduler(app)
        app.state.scheduler = scheduler
        logger.info("Scheduler enabled for this process.")
    else:
        logger.info("Scheduler disabled for this process via ENABLE_SCHEDULER.")
    bot_task = None
    if ENABLE_TELEGRAM_BOT:
        try:
            loop = asyncio.get_event_loop()
            bot_task = loop.create_task(asyncio.to_thread(start_telegram_bot))
            logger.info("Telegram bot enabled for this process.")
        except Exception as e:
            logger.error(f"Failed to start Telegram bot: {e}")
    else:
        logger.info(
            "Telegram bot disabled for this process via ENABLE_TELEGRAM_BOT."
        )
    try:
        yield
    finally:
        # 3) Аккуратно останавливаем планировщик при выключении приложения
        app.state.is_shutting_down = True
        try:
            if app.state.scheduler:
                app.state.scheduler.shutdown(wait=True)
        except Exception as e:
            logger.exception(f"Scheduler shutdown error: {e}")
        # Отменяем задачу бота
        if bot_task:
            bot_task.cancel()
        try:
            await dispose_engines()
        except Exception as e:
            logger.exception(f"Engine dispose error: {e}")


app = FastAPI(
    title=settings.app_title,
    description=settings.app_description,
    lifespan=lifespan,
    docs_url="/docs" if settings.api_docs_enabled else None,
    redoc_url="/redoc" if settings.api_docs_enabled else None,
    openapi_url="/openapi.json" if settings.api_docs_enabled else None,
)


@app.get("/health")
async def health():
    return {"status": "ok"}


uploads_dir = os.path.abspath(get_upload_dir())

mount_uploads(app, uploads_dir)
# CORS настройка!
app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:5173",  # Vite dev server
        "http://localhost:3000",  # Frontend в Docker (dev)
        "http://127.0.0.1:5173",  # Локальный Vite
        "http://127.0.0.1:3000",  # Локальный Docker frontend
        "http://0.0.0.0:3000",  # Локальный Docker frontend (0.0.0.0)
        "http://90.156.158.19",  # Ваш продакшн сервер (frontend)
        "http://90.156.158.19:3000",  # Продакшн с портом
        "https://dragonzap.online",  # Продакшн домен
        "https://dragonzap.ru",  # Продакшн домен
    ],
    allow_credentials=True,
    allow_methods=["GET", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"],
    allow_headers=["*"],
    expose_headers=["X-Total-Count"],
)
AUTH_REQUIRED = [Depends(get_current_user)]

app.include_router(autopart_router)
app.include_router(auth_router)
app.include_router(resend_webhook_router)
# Business APIs are private by default. Keep only health, auth endpoints,
# /site-chat (protected by widget secret), and /1c/exchange BasicAuth outside
# the common browser-session dependency.
app.include_router(brand_router, dependencies=AUTH_REQUIRED)
app.include_router(cross_router, dependencies=AUTH_REQUIRED)
app.include_router(partner_router, dependencies=AUTH_REQUIRED)
app.include_router(client_contracts_router, dependencies=AUTH_REQUIRED)
app.include_router(countries_router, dependencies=AUTH_REQUIRED)
app.include_router(order_router, dependencies=AUTH_REQUIRED)
app.include_router(order_status_mapping_router, dependencies=AUTH_REQUIRED)
app.include_router(customer_assembly_router, dependencies=AUTH_REQUIRED)
app.include_router(customer_order_router, dependencies=AUTH_REQUIRED)
app.include_router(partssoft_router, dependencies=AUTH_REQUIRED)
app.include_router(diadoc_router, dependencies=AUTH_REQUIRED)
app.include_router(diadoc_etrn_router, dependencies=AUTH_REQUIRED)
app.include_router(trips_router, dependencies=AUTH_REQUIRED)
app.include_router(one_c_router)
app.include_router(one_c_workspace_router)
app.include_router(barter_router)
app.include_router(reclamation_router)
app.include_router(email_outbox_router)
app.include_router(email_log_router)
app.include_router(telegram_outbox_router)
app.include_router(email_account_router, dependencies=AUTH_REQUIRED)
app.include_router(inbox_router, dependencies=AUTH_REQUIRED)
app.include_router(notifications_router, dependencies=AUTH_REQUIRED)
app.include_router(dashboard_router, dependencies=AUTH_REQUIRED)
app.include_router(price_control_router, dependencies=AUTH_REQUIRED)
app.include_router(print_jobs_router)
app.include_router(print_forms_router)
app.include_router(scan_router, dependencies=AUTH_REQUIRED)
app.include_router(receiving_scan_router, dependencies=AUTH_REQUIRED)
app.include_router(process_architecture_router)
app.include_router(settings_router, dependencies=AUTH_REQUIRED)
app.include_router(watchlist_router, dependencies=AUTH_REQUIRED)
app.include_router(certificate_router, dependencies=AUTH_REQUIRED)
app.include_router(regulatory_router, dependencies=AUTH_REQUIRED)
app.include_router(webchat_router)
app.include_router(inventory_router)
app.include_router(shipment_corrections_router)
app.include_router(finance_router, dependencies=AUTH_REQUIRED)
app.include_router(ozon_router)
app.include_router(yandex_router)
app.include_router(wb_router)
app.include_router(zzap_router)
app.include_router(tiss_router)
app.include_router(suppliers_api_router)
app.include_router(emex_router)

import hashlib
import logging
import os
import tempfile
from logging.handlers import RotatingFileHandler
from pathlib import Path

import pytest
import pytest_asyncio
from email_validator import validate_email as real_validate_email
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import NullPool

# Боевые переключатели из .env разработчика меняют поведение под тестом:
# в CI их нет, поэтому и локально тесты должны идти с настройками по умолчанию.
# Состав обмена с 1С читается при импорте, поэтому чистим до dz_fastapi.
for _name in [n for n in os.environ if n.startswith(("ONE_C_ED_", "OZON_ALLOW_"))]:
    del os.environ[_name]

from dz_fastapi.api.deps import get_current_user  # noqa: E402
from dz_fastapi.core.base import (  # noqa: E402
    AutoPart,
    Brand,
    Category,
    Customer,
    Provider,
    ProviderPriceListConfig,
    StorageLocation,
)
from dz_fastapi.core.config import settings  # noqa: E402
from dz_fastapi.core.constants import get_max_file_size, get_upload_dir  # noqa: E402
from dz_fastapi.core.db import Base, get_async_session, get_session  # noqa: E402
from dz_fastapi.main import app  # noqa: E402
from dz_fastapi.models.user import User, UserRole, UserStatus  # noqa: E402

logger = logging.getLogger("dz_fastapi")


def pytest_configure(config):
    config.addinivalue_line(
        "markers",
        "no_auth_override: keep real auth dependencies for auth/security tests",
    )


def _quote_identifier(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


@pytest.fixture(scope="session")
def test_schema_name(request) -> str:
    """Give every xdist worker an isolated PostgreSQL schema."""
    worker_input = getattr(request.config, "workerinput", None) or {}
    worker_id = worker_input.get("workerid", "master")
    # Своя схема у каждой копии репозитория: параллельные прогоны из разных
    # веток не удаляют таблицы друг друга в общей тестовой базе.
    copy_id = hashlib.sha1(str(request.config.rootpath).encode()).hexdigest()[:6]
    return f"pytest_{copy_id}_{worker_id}"


@pytest.fixture(autouse=True)
def isolate_inbox_sync_locks(monkeypatch, test_schema_name):
    from dz_fastapi.services import inbox_sync

    # PostgreSQL advisory locks are shared across schemas in the same database.
    worker = test_schema_name.rsplit("_", 1)[-1]
    offset = int(worker.removeprefix("gw")) + 1 if worker.startswith("gw") else 0
    monkeypatch.setattr(inbox_sync, "_LOCK_NAMESPACE", inbox_sync._LOCK_NAMESPACE + offset)


async def _truncate_database(engine, schema_name: str) -> None:
    """Remove test data without rebuilding the complete database schema."""
    async with engine.begin() as conn:
        if conn.dialect.name == "postgresql":
            preparer = conn.dialect.identifier_preparer
            quoted_schema = preparer.quote_schema(schema_name)
            checks = " UNION ALL ".join(
                (
                    f"SELECT '{table.name}' AS table_name "
                    f"WHERE EXISTS (SELECT 1 FROM {quoted_schema}."
                    f"{preparer.quote(table.name)} LIMIT 1)"
                )
                for table in Base.metadata.tables.values()
            )
            populated_tables = (
                (await conn.execute(text(checks))).scalars().all()
                if checks
                else []
            )
            if populated_tables:
                tables = ", ".join(
                    f"{quoted_schema}.{preparer.quote(table_name)}"
                    for table_name in populated_tables
                )
                await conn.execute(
                    text(f"TRUNCATE TABLE {tables} RESTART IDENTITY CASCADE")
                )
            return

        for table in reversed(Base.metadata.sorted_tables):
            await conn.execute(table.delete())


async def _drop_schema(database_url: str, schema_name: str) -> None:
    """Drop a test schema without exhausting PostgreSQL's shared lock table.

    One ``DROP SCHEMA ... CASCADE`` locks every table/index/sequence of the
    schema inside a single transaction; with hundreds of tables and several
    xdist workers that fails with "out of shared memory ... increase
    max_locks_per_transaction". Drop the tables one by one, each in its own
    transaction, then drop the (now almost empty) schema.
    """
    engine = create_async_engine(
        database_url, echo=False, future=True, isolation_level="AUTOCOMMIT"
    )
    try:
        quoted_schema = _quote_identifier(schema_name)
        async with engine.connect() as conn:
            table_names = (
                await conn.execute(
                    text("SELECT tablename FROM pg_tables WHERE schemaname = :s"),
                    {"s": schema_name},
                )
            ).scalars().all()
            for table_name in table_names:
                await conn.execute(
                    text(
                        f"DROP TABLE IF EXISTS {quoted_schema}."
                        f"{_quote_identifier(table_name)} CASCADE"
                    )
                )
            await conn.execute(text(f"DROP SCHEMA IF EXISTS {quoted_schema} CASCADE"))
    finally:
        await engine.dispose()


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def test_engine(test_schema_name):
    """Create tables once per worker instead of twice per individual test."""
    database_url = settings.get_database_url(test=True)
    dialect_name = make_url(database_url).get_backend_name()

    if dialect_name == "postgresql":
        await _drop_schema(database_url, test_schema_name)
        admin_engine = create_async_engine(database_url, echo=False, future=True)
        quoted_schema = _quote_identifier(test_schema_name)
        async with admin_engine.begin() as conn:
            await conn.execute(text(f"CREATE SCHEMA {quoted_schema}"))
        await admin_engine.dispose()

        engine = create_async_engine(
            database_url,
            echo=False,
            future=True,
            poolclass=NullPool,
            connect_args={
                "server_settings": {
                    "search_path": test_schema_name,
                }
            },
        )
    else:
        engine = create_async_engine(
            database_url,
            echo=False,
            future=True,
            poolclass=NullPool,
        )

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    yield engine

    await engine.dispose()

    if dialect_name == "postgresql":
        await _drop_schema(database_url, test_schema_name)
    else:
        cleanup_engine = create_async_engine(database_url, echo=False, future=True)
        async with cleanup_engine.begin() as conn:
            await conn.run_sync(Base.metadata.drop_all)
        await cleanup_engine.dispose()


# @pytest_asyncio.fixture(scope="function")
# async def test_db(test_engine):
#     await _reset_database_schema(test_engine)
#     yield
#     await _reset_database_schema(test_engine)


@pytest_asyncio.fixture(scope="function")
async def test_session(test_engine, test_schema_name) -> AsyncSession:
    async_session = sessionmaker(test_engine, class_=AsyncSession, expire_on_commit=False)
    async with async_session() as session:
        yield session
        await session.rollback()
    await _truncate_database(test_engine, test_schema_name)


@pytest.fixture
def anyio_backend():
    """The application and asyncpg are asyncio-based; Trio is unsupported."""
    return "asyncio"


@pytest_asyncio.fixture
async def created_brand(test_session: AsyncSession) -> Brand:
    brand = Brand(
        name="TEST BRAND",
        country_of_origin="USA",
        website="https://example.com",
        description="A test brand",
    )
    test_session.add(brand)
    await test_session.commit()
    await test_session.refresh(brand)
    return brand


@pytest_asyncio.fixture
async def created_autopart(test_session: AsyncSession, created_brand: Brand) -> AutoPart:
    autopart = AutoPart(
        name="TEST AUTOPART",
        brand_id=created_brand.id,
        oem_number="E4G163611091",
        description="A test autopart",
    )
    test_session.add(autopart)
    await test_session.commit()
    await test_session.refresh(autopart)
    return autopart


@pytest_asyncio.fixture
async def created_category(test_session: AsyncSession) -> Category:
    category = Category(name="Test Category")
    test_session.add(category)
    await test_session.commit()
    await test_session.refresh(category)
    return category


@pytest.fixture(autouse=True)
def _patch_email_validator(monkeypatch):
    """
    В тестах отключаем проверку deliverability (DNS/MX),
    оставляя синтаксическую проверку.
    """
    import dz_fastapi.models.partner as partner_mod

    def patched_validate(email, *args, **kwargs):
        kwargs.setdefault("check_deliverability", False)
        return real_validate_email(email, *args, **kwargs)

    monkeypatch.setattr(partner_mod, "validate_email", patched_validate)


@pytest_asyncio.fixture
async def created_providers(test_session: AsyncSession) -> list[Provider]:
    providers_data = [
        {
            "name": "Test Provider 1",
            "email_contact": "test1@example.com",
            "email_incoming_price": "prices1@example.com",
            "description": "First test provider",
            "comment": "No comment",
            "type_prices": "Wholesale",
        },
        {
            "name": "Test Provider 2",
            "email_contact": "test2@axample.com",
            "email_incoming_price": "prices2@example.com",
            "description": "Second test provider",
            "comment": "No comment",
            "type_prices": "Retail",
        },
    ]

    providers = []
    for data in providers_data:
        provider = Provider(**data)
        test_session.add(provider)
        providers.append(provider)
    await test_session.commit()
    for provider in providers:
        await test_session.refresh(provider)
    return providers


@pytest_asyncio.fixture
async def created_pricelist_config(
    created_providers: list[Provider], test_session: AsyncSession
) -> ProviderPriceListConfig:
    provider_pricelist_config_data = {
        "provider_id": created_providers[0].id,
        "start_row": 1,
        "oem_col": 0,
        "name_col": 2,
        "brand_col": 1,
        "qty_col": 3,
        "price_col": 4,
        "name_price": "PRICE_CONFIG",
        "name_mail": "MAIL_CONFIG",
    }
    config = ProviderPriceListConfig(**provider_pricelist_config_data)
    test_session.add(config)
    await test_session.commit()
    await test_session.refresh(config)
    return config


@pytest_asyncio.fixture
async def created_customers(test_session: AsyncSession) -> list[Customer]:
    customers_data = [
        {
            "name": "Test Customer 1",
            "email_contact": "test1@customer.com",
            "email_outgoing_price": "prices1@costomer.com",
            "description": "First test customer",
            "comment": "No comment",
            "type_prices": "Wholesale",
        },
        {
            "name": "Test Customer 2",
            "email_contact": "test2@customer.com",
            "email_outgoing_price": "prices2@customer.com",
            "description": "Second test customer",
            "comment": "No comment",
            "type_prices": "Retail",
        },
    ]

    customers = []
    for data in customers_data:
        customer = Customer(**data)
        test_session.add(customer)
        customers.append(customer)
    await test_session.commit()
    for customer in customers:
        await test_session.refresh(customer)
    return customers


@pytest_asyncio.fixture
async def created_storage(test_session: AsyncSession) -> StorageLocation:
    storage = StorageLocation(name="AA 8")
    test_session.add(storage)
    await test_session.commit()
    await test_session.refresh(storage)
    return storage


@pytest_asyncio.fixture(scope="function")
async def async_client(test_session: AsyncSession):
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


_DB_FIXTURES = {"test_session", "test_engine"}


def pytest_collection_modifyitems(items):
    """Подмену зависимостей приложения получают только тесты с базой.

    Раньше она была autouse и тянула за собой базу в каждый тест, включая
    чистые расчёты: подключение и очистка таблиц стоили 1–3 секунды.
    Тесту, который ходит в приложение без фикстур базы, нужен
    ``@pytest.mark.usefixtures("override_dependencies")``.
    """
    for item in items:
        names = getattr(item, "fixturenames", None)
        if names is None or "override_dependencies" in names:
            continue
        if _DB_FIXTURES & set(names):
            # Первой, как раньше autouse: остальные фикстуры видят подмену.
            names.insert(0, "override_dependencies")


@pytest.fixture(autouse=True)
def isolate_environment(monkeypatch, test_schema_name):
    """Изоляция, не требующая базы: переключатели, логи и файлы."""
    for name in type(settings).model_fields:
        if name.startswith("ozon_allow_"):
            monkeypatch.setattr(settings, name, False)

    logger = logging.getLogger("dz_fastapi")
    if not logger.handlers:
        logger.setLevel(logging.DEBUG)
        handler = RotatingFileHandler(
            f"test_dz_fastapi_{test_schema_name}.log",
            maxBytes=2000,
            backupCount=100,
        )
        handler.setLevel(logging.DEBUG)
        formatter = logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s")
        handler.setFormatter(formatter)
        logger.addHandler(handler)

    from dz_fastapi.api import partner as partner_api
    from dz_fastapi.services import customer_pricelist_jobs, process

    with tempfile.TemporaryDirectory() as temp_upload_dir:
        # Database IDs repeat across xdist schemas. Keep their files isolated too.
        artifact_root = Path(temp_upload_dir) / "customer_pricelists"
        for module in (process, partner_api, customer_pricelist_jobs):
            monkeypatch.setattr(module, "CUSTOMER_PRICELIST_ARTIFACT_ROOT", artifact_root)
        yield Path(temp_upload_dir)


@pytest_asyncio.fixture(scope="function")
async def override_dependencies(
    test_engine, test_session, isolate_environment, request
):
    """Overrides the application dependencies for tests that use the database."""

    # Override UPLOAD_DIR
    async def override_get_upload_dir():
        return isolate_environment

    # Override MAX_FILE_SIZE
    async def override_get_max_file_size():
        return 1 * 50 * 1024  # 1 MB

    # Create sessionmaker using test_engine
    async_sessionmaker = sessionmaker(test_engine, class_=AsyncSession, expire_on_commit=False)

    # Override get_session
    async def override_get_session():
        async with async_sessionmaker() as session:
            yield session

    async def override_get_current_user():
        return User(
            id=1,
            name="Test Admin",
            email="test-admin@example.com",
            role=UserRole.ADMIN,
            status=UserStatus.ACTIVE,
        )

    # Create and store session factory for scheduler tests
    app.state.session_factory = async_sessionmaker

    # Apply dependency overrides
    app.dependency_overrides[get_upload_dir] = override_get_upload_dir
    app.dependency_overrides[get_max_file_size] = override_get_max_file_size
    app.dependency_overrides[get_session] = override_get_session
    app.dependency_overrides[get_async_session] = override_get_session
    if request.node.get_closest_marker("no_auth_override") is None:
        app.dependency_overrides[get_current_user] = override_get_current_user

    logger.debug("Dependencies overridden for the test")

    yield  # Run the test

    # Clear overrides after test
    app.dependency_overrides.clear()
    if hasattr(app.state, "session_factory"):
        delattr(app.state, "session_factory")


@pytest_asyncio.fixture
async def active_shipment_gis(test_session, monkeypatch):
    from datetime import timedelta
    from unittest.mock import AsyncMock

    from dz_fastapi.core.time import now_moscow
    from dz_fastapi.crud.settings import crud_diadoc_integration_settings
    from dz_fastapi.http.gis_mt_client import GisMtClient
    from dz_fastapi.services.gis_mt import get_or_create_gis_mt_settings

    settings_row = await get_or_create_gis_mt_settings(test_session)
    settings_row.token = "test-token"
    settings_row.token_expires_at = now_moscow() + timedelta(hours=1)
    await crud_diadoc_integration_settings.update(test_session, {"organization_inn": "7700000000"})

    def response(codes):
        return [
            {"cisInfo": {"requestedCis": code, "status": "INTRODUCED", "ownerInn": "7700000000"}}
            for code in codes
        ]

    lookup = AsyncMock(side_effect=response)
    monkeypatch.setattr(GisMtClient, "get_cises_info", lookup)
    return lookup

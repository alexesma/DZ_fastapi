from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    Column,
    Date,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    String,
    Text,
)
from sqlalchemy.orm import relationship

from dz_fastapi.core.db import Base
from dz_fastapi.core.time import now_moscow


class PriceCheckSchedule(Base):
    enabled = Column(Boolean, default=True)
    days = Column(JSON, default=[])
    times = Column(JSON, default=[])
    last_checked_at = Column(
        DateTime(timezone=True),
        nullable=True,
    )
    updated_at = Column(
        DateTime(timezone=True),
        default=now_moscow,
        onupdate=now_moscow,
    )


class SchedulerSetting(Base):
    key = Column(String(64), unique=True, nullable=False, index=True)
    enabled = Column(Boolean, default=True)
    days = Column(JSON, default=[])
    times = Column(JSON, default=[])
    last_run_at = Column(DateTime(timezone=True), nullable=True)
    updated_at = Column(
        DateTime(timezone=True),
        default=now_moscow,
        onupdate=now_moscow,
    )


class ProductionSettings(Base):
    """Расходники выпуска DragonZap: на каждую единицу готового товара по 1 шт.

    ``package_autopart_id`` и ``label_autopart_id`` — служебные позиции каталога
    «Пакет» и «Этикетка»; они списываются вместе с сырьём. ``auto_backflush``
    включает автоматический выпуск при реализации, если готового товара нет.
    """

    package_autopart_id = Column(Integer, ForeignKey("autopart.id"), nullable=True)
    label_autopart_id = Column(Integer, ForeignKey("autopart.id"), nullable=True)
    auto_backflush = Column(Boolean, nullable=False, default=True, server_default="true")
    # Пакет приходит рулоном в метрах, а остаток целый: плёнка учитывается в
    # сантиметрах (100 м = 10 000 ед.), на одну упаковку списывается столько см.
    package_length_cm = Column(Integer, nullable=False, default=30, server_default="30")
    updated_at = Column(
        DateTime(timezone=True),
        default=now_moscow,
        onupdate=now_moscow,
    )


class PrintFormTemplate(Base):
    """Shared layout for one printable label format."""

    key = Column(String(64), unique=True, nullable=False, index=True)
    width_mm = Column(Float, nullable=False)
    height_mm = Column(Float, nullable=False)
    blocks = Column(JSON, nullable=False, default=list)
    updated_at = Column(
        DateTime(timezone=True), default=now_moscow,
        onupdate=now_moscow, nullable=False,
    )


class ApiServiceSetting(Base):
    """Ключ внешнего сервиса, введённый в «API сервисы». Хранится зашифрованным."""

    service = Column(String(32), unique=True, nullable=False, index=True)
    secret = Column(String(1024), nullable=False)
    # Чем заказывать и на какого нашего поставщика записывать заказы.
    contract_id = Column(String(64), nullable=True)
    outlet_id = Column(String(64), nullable=True)
    phone = Column(String(30), nullable=True)
    provider_id = Column(Integer, ForeignKey("provider.id", ondelete="SET NULL"), nullable=True)
    updated_at = Column(
        DateTime(timezone=True), default=now_moscow,
        onupdate=now_moscow, nullable=False,
    )


class CustomerOrderInboxSettings(Base):
    lookback_days = Column(Integer, default=1)
    mark_seen = Column(Boolean, default=False)
    error_file_retention_days = Column(Integer, default=5)
    supplier_response_lookback_days = Column(Integer, default=14)
    supplier_response_auto_close_stale_enabled = Column(
        Boolean,
        default=True,
    )
    supplier_response_stale_days = Column(Integer, default=7)
    supplier_order_stub_enabled = Column(Boolean, default=True)
    supplier_order_stub_email = Column(
        String(255),
        default="info@dragonzap.ru",
    )
    supplier_receipt_upd_email_enabled = Column(Boolean, default=False)
    supplier_receipt_upd_email = Column(String(255), nullable=True)
    supplier_receipt_upd_email_account_id = Column(
        Integer, ForeignKey("emailaccount.id"), nullable=True
    )
    supplier_receipt_upd_email_account = relationship(
        "EmailAccount",
        foreign_keys=[supplier_receipt_upd_email_account_id],
        lazy="selectin",
    )
    updated_at = Column(
        DateTime(timezone=True),
        default=now_moscow,
        onupdate=now_moscow,
    )


class DiadocIntegrationSettings(Base):
    environment = Column(String(32), nullable=False, default="staging")
    organization_id = Column(String(64), nullable=True)
    organization_name = Column(String(255), nullable=True)
    organization_inn = Column(String(32), nullable=True)
    organization_kpp = Column(String(32), nullable=True)
    seller_legal_address = Column(String(500), nullable=True)
    seller_postal_address = Column(String(500), nullable=True)
    signer_full_name = Column(String(255), nullable=True)
    signer_position = Column(String(255), nullable=True)
    signer_basis = Column(String(255), nullable=True)
    formalized_default_function = Column(
        String(64),
        nullable=False,
        default="ДОП",
    )
    box_id = Column(String(255), nullable=True)
    box_id_guid = Column(String(64), nullable=True)
    refresh_token = Column(String(4096), nullable=True)
    access_token = Column(String(4096), nullable=True)
    token_type = Column(String(32), nullable=True)
    token_scope = Column(String(512), nullable=True)
    access_token_expires_at = Column(DateTime(timezone=True), nullable=True)
    connected_user_id = Column(String(64), nullable=True)
    connected_user_name = Column(String(255), nullable=True)
    connected_at = Column(DateTime(timezone=True), nullable=True)
    inbound_sync_enabled = Column(Boolean, default=True, nullable=False)
    inbound_sync_count = Column(Integer, default=50, nullable=False)
    inbound_download_content = Column(Boolean, default=True, nullable=False)
    inbound_process_enabled = Column(Boolean, default=True, nullable=False)
    # Документы старше этой даты только синхронизируются, без обработки.
    inbound_process_from = Column(Date, nullable=True)
    # Импортные реализации из исходящих УПД с этой даты списывают остатки.
    shipment_stock_from = Column(Date, nullable=True)
    # Конвейер исходящих УПД: после проведения реализации черновик УПД
    # создаётся сам. Реализации, проведённые до включения, не трогаются.
    outbound_auto_draft_enabled = Column(
        Boolean, default=False, nullable=False, server_default="false"
    )
    outbound_auto_draft_from = Column(DateTime(timezone=True), nullable=True)
    # УПД в Excel на почту клиенту после проведения — всем клиентам, с ЭДО
    # и без. Реализации, проведённые до включения, не трогаются.
    outbound_upd_email_enabled = Column(
        Boolean, default=False, nullable=False, server_default="false"
    )
    outbound_upd_email_from = Column(DateTime(timezone=True), nullable=True)
    # ЭТрН: подписание Т1/Т3 из DragonZap (по умолчанию — только чтение,
    # титулы подписываются в 1С). Т6 (стоимость) — отдельный флаг.
    etrn_enabled = Column(Boolean, default=False, nullable=False)
    etrn_t6_enabled = Column(Boolean, default=False, nullable=False)
    last_sync_at = Column(DateTime(timezone=True), nullable=True)
    last_error = Column(String(2000), nullable=True)
    inbound_last_sync_at = Column(DateTime(timezone=True), nullable=True)
    inbound_last_error = Column(String(2000), nullable=True)
    inbound_continuation_index_key = Column(String(512), nullable=True)
    outbound_last_sync_at = Column(DateTime(timezone=True), nullable=True)
    outbound_last_error = Column(String(2000), nullable=True)
    created_at = Column(DateTime(timezone=True), default=now_moscow)
    updated_at = Column(
        DateTime(timezone=True),
        default=now_moscow,
        onupdate=now_moscow,
    )


class GisMtSettings(Base):
    """Интеграция с ГИС МТ (Честный знак, True API).

    Токен живёт ~10 часов; получаем его через auth/key → подпись данных
    облачной подписью Диадока → simpleSignIn.
    """

    __tablename__ = "gismtsettings"

    token = Column(String(4096), nullable=True)
    token_expires_at = Column(DateTime(timezone=True), nullable=True)
    # Товарная группа True API (например, autocomponents / tires)
    product_group = Column(String(64), nullable=True)
    auth_uuid = Column(String(128), nullable=True)
    last_error = Column(String(2000), nullable=True)
    last_check_at = Column(DateTime(timezone=True), nullable=True)
    # Назначать коды маркировки при проведении отгрузки автоматически
    # (первые свободные из партии). Выключается, когда коды сканируют при
    # сборке: тогда в УПД идут только отсканированные коды.
    shipment_codes_auto_fifo = Column(
        Boolean, nullable=False, default=True, server_default="true"
    )
    created_at = Column(DateTime(timezone=True), default=now_moscow)
    updated_at = Column(
        DateTime(timezone=True),
        default=now_moscow,
        onupdate=now_moscow,
    )


class SystemMetricSnapshot(Base):
    created_at = Column(
        DateTime(timezone=True), default=now_moscow, nullable=False
    )
    db_size_bytes = Column(BigInteger, nullable=True)
    disk_total_bytes = Column(BigInteger, nullable=True)
    disk_free_bytes = Column(BigInteger, nullable=True)
    mem_total_bytes = Column(BigInteger, nullable=True)
    mem_available_bytes = Column(BigInteger, nullable=True)


class ExecutionTrace(Base):
    trace_type = Column(String(32), nullable=False, index=True)
    job_key = Column(String(64), nullable=False, index=True)
    job_name = Column(String(255), nullable=False)
    status = Column(String(32), nullable=False, index=True, default="started")
    provider_id = Column(Integer, ForeignKey("provider.id"), nullable=True, index=True)
    provider_config_id = Column(
        Integer, ForeignKey("providerpricelistconfig.id"), nullable=True, index=True
    )
    source_filename = Column(String(255), nullable=True)
    started_at = Column(
        DateTime(timezone=True), default=now_moscow, nullable=False, index=True
    )
    finished_at = Column(DateTime(timezone=True), nullable=True)
    duration_ms = Column(Integer, nullable=True)
    rss_before_mb = Column(Float, nullable=True)
    rss_after_mb = Column(Float, nullable=True)
    memory_delta_mb = Column(Float, nullable=True)
    details = Column(JSON, default=dict, nullable=False)

    provider = relationship("Provider", foreign_keys=[provider_id])
    provider_config = relationship(
        "ProviderPriceListConfig", foreign_keys=[provider_config_id]
    )


class PriceListStaleAlert(Base):
    provider_id = Column(Integer, ForeignKey("provider.id"), nullable=False)
    provider_config_id = Column(
        Integer, ForeignKey("providerpricelistconfig.id"), nullable=False
    )
    days_diff = Column(Integer, nullable=False)
    last_price_date = Column(Date, nullable=False)
    created_at = Column(DateTime(timezone=True), default=now_moscow)

    provider = relationship("Provider")


class PriceCheckLog(Base):
    status = Column(String(32), nullable=False)
    message = Column(String(255), nullable=True)
    checked_at = Column(DateTime(timezone=True), default=now_moscow)


class SupplierHoliday(Base):
    """Manual holiday calendar for supplier auto-refusal logic.

    Records here either:
      - Add a non-working day (is_working_day=False, default) — e.g. a public
        holiday that ``python-holidays`` does not know about, or a custom
        company day-off.
      - Override an auto-detected holiday as a working day
        (is_working_day=True)
        — e.g. when a public holiday is moved to another day and this day
        becomes a normal working day.
      - Mark a weekend as a working day (is_working_day=True) — перенос
        рабочего дня на субботу.
    """

    date = Column(Date, nullable=False, unique=True, index=True)
    description = Column(String(255), nullable=True)
    # False = non-working day (holiday); True = forced working day (override)
    is_working_day = Column(Boolean, default=False, nullable=False)
    created_at = Column(DateTime(timezone=True), default=now_moscow)


class CompanyProfile(Base):
    """Юридические данные нашей организации (одна запись).

    Подставляются в УПД, упаковочный лист, транспортную накладную, счёт и
    другие печатные формы.
    """

    __tablename__ = "companyprofile"

    is_individual_entrepreneur = Column(Boolean, nullable=False, default=False)
    short_name = Column(String(255), nullable=True)
    full_name = Column(String(512), nullable=True)
    inn = Column(String(12), nullable=True)
    kpp = Column(String(9), nullable=True)
    ogrn = Column(String(15), nullable=True)
    ogrn_assigned_at = Column(Date, nullable=True)
    okpo = Column(String(14), nullable=True)
    legal_address = Column(Text, nullable=True)
    postal_address = Column(Text, nullable=True)
    shipping_address = Column(Text, nullable=True)
    phone = Column(String(64), nullable=True)
    email = Column(String(255), nullable=True)
    website = Column(String(255), nullable=True)
    bank_name = Column(String(255), nullable=True)
    bank_bik = Column(String(9), nullable=True)
    bank_account = Column(String(20), nullable=True)
    bank_corr_account = Column(String(20), nullable=True)
    director_position = Column(String(255), nullable=True)
    director_name = Column(String(255), nullable=True)
    director_basis = Column(String(255), nullable=True)
    accountant_name = Column(String(255), nullable=True)
    vat_payer = Column(Boolean, nullable=False, default=True)
    # Дополнительное юрлицо (ИП), от имени которого идут продажи через аккаунт Ozon.
    ozon_account_id = Column(String(64), nullable=True, unique=True)
    updated_at = Column(
        DateTime(timezone=True),
        default=now_moscow,
        onupdate=now_moscow,
    )

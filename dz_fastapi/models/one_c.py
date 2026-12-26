"""Reliable outbox and delivery batches for 1C integration."""

from enum import StrEnum, unique
from uuid import uuid4

from sqlalchemy import JSON, Boolean, Column, Date, DateTime
from sqlalchemy import Enum as SAEnum
from sqlalchemy import ForeignKey, Index, Integer, Numeric, String, Text, UniqueConstraint
from sqlalchemy.orm import relationship

from dz_fastapi.core.db import Base
from dz_fastapi.core.time import now_moscow


@unique
class OneCExchangeEventStatus(StrEnum):
    PENDING = "pending"
    IN_FLIGHT = "in_flight"
    SUCCEEDED = "succeeded"
    ERROR = "error"


@unique
class OneCExchangeBatchStatus(StrEnum):
    SENT = "sent"
    SUCCEEDED = "succeeded"
    ERROR = "error"


class OneCExchangeEvent(Base):
    """Immutable business-event snapshot waiting for acknowledgement from 1C."""

    __tablename__ = "onecexchangeevent"

    event_uid = Column(
        String(36),
        nullable=False,
        unique=True,
        index=True,
        default=lambda: str(uuid4()),
    )
    entity_type = Column(String(50), nullable=False, index=True)
    entity_id = Column(Integer, nullable=False, index=True)
    event_type = Column(String(50), nullable=False, index=True)
    payload_version = Column(Integer, nullable=False, default=1)
    payload = Column(JSON, nullable=False)
    idempotency_key = Column(String(160), nullable=False, unique=True, index=True)
    ed_only = Column(Boolean, nullable=False, default=False)
    status = Column(
        SAEnum(
            OneCExchangeEventStatus,
            name="onecexchangeeventstatus",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=OneCExchangeEventStatus.PENDING,
        index=True,
    )
    attempt_count = Column(Integer, nullable=False, default=0)
    next_attempt_at = Column(DateTime(timezone=True), nullable=True, index=True)
    last_attempt_at = Column(DateTime(timezone=True), nullable=True)
    confirmed_at = Column(DateTime(timezone=True), nullable=True)
    external_id = Column(String(100), nullable=True, index=True)
    last_error = Column(Text, nullable=True)
    # EnterpriseData is a separate transport from CommerceML/JSON.  A read
    # receipt from UNF is not proof that the document was posted there.
    ed_message_no = Column(Integer, nullable=True, index=True)
    ed_sent_at = Column(DateTime(timezone=True), nullable=True)
    ed_transport_confirmed_at = Column(DateTime(timezone=True), nullable=True)
    ed_last_error = Column(Text, nullable=True)
    # Явный карантин отличается от технической ошибки: документ остаётся в
    # журнале и может быть возвращён в очередь после исправления исходных данных.
    ed_excluded_at = Column(DateTime(timezone=True), nullable=True, index=True)
    ed_exclusion_reason = Column(Text, nullable=True)
    # Что УНФ прислала обратно о нашем документе: её номер, дата и признак
    # проведения (None — в сообщении этого признака не было).
    ed_unf_ref = Column(String(36), nullable=True, index=True)
    ed_unf_number = Column(String(50), nullable=True, index=True)
    ed_unf_date = Column(DateTime(timezone=True), nullable=True)
    ed_unf_posted = Column(Boolean, nullable=True)
    ed_unf_received_at = Column(DateTime(timezone=True), nullable=True)
    # Exact content sent and last read-only reconciliation with UNF.
    ed_odata_expected = Column(JSON, nullable=True)
    ed_odata_audit = Column(JSON, nullable=True)
    ed_odata_checked_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow, index=True)
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=now_moscow,
        onupdate=now_moscow,
    )

    batch_items = relationship(
        "OneCExchangeBatchItem",
        back_populates="event",
        cascade="all, delete-orphan",
        lazy="selectin",
    )

    __table_args__ = (
        Index(
            "idx_onec_event_queue",
            "status",
            "next_attempt_at",
            "created_at",
        ),
        Index(
            "idx_onec_event_entity",
            "entity_type",
            "entity_id",
            "created_at",
        ),
    )


class OneCEnterpriseConfig(Base):
    """Activation boundary for the native UNF FTP exchange."""

    __tablename__ = "oncenterpriseconfig"

    enabled = Column(Boolean, nullable=False, default=False)
    send_receipts = Column(Boolean, nullable=False, default=True)
    send_shipments = Column(Boolean, nullable=False, default=False)
    send_customer_orders = Column(Boolean, nullable=False, default=False)
    send_supplier_orders = Column(Boolean, nullable=False, default=False)
    send_returns = Column(Boolean, nullable=False, default=False)
    send_stock_documents = Column(Boolean, nullable=False, default=False)
    batch_size = Column(Integer, nullable=False, default=1)
    first_event_id = Column(Integer, nullable=True)
    activation_mode = Column(String(20), nullable=False, default="new")
    # С какой даты документов агент создаёт счета-фактуры; пусто — не создаёт.
    vat_invoices_since = Column(Date, nullable=True)
    updated_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)


class OneCForeignDocument(Base):
    """Документ УНФ, которого нет среди наших событий обмена.

    Заведён в УНФ вручную либо имеет тип, который мы не разбираем. Обмен из-за
    него не останавливается: документ записывается сюда, а исходное сообщение
    лежит в каталоге обмена (``archive_file``), пока его не разберут.
    """

    __tablename__ = "onecforeigndocument"

    message_no = Column(Integer, nullable=False, index=True)
    object_type = Column(String(160), nullable=False)
    reason = Column(String(32), nullable=False)
    ref = Column(String(64), nullable=True)
    number = Column(String(64), nullable=True)
    document_date = Column(String(40), nullable=True)
    posted = Column(Boolean, nullable=True)
    deleted = Column(Boolean, nullable=True)
    comment = Column(Text, nullable=True)
    archive_file = Column(String(255), nullable=True)
    source_xml = Column(Text, nullable=True)
    received_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)
    reviewed_at = Column(DateTime(timezone=True), nullable=True, index=True)
    reviewed_by_user_id = Column(
        Integer, ForeignKey("app_user.id", ondelete="SET NULL"), nullable=True
    )


class OneCExchangeBatch(Base):
    """One deterministic delivery attempt acknowledged as a whole by 1C."""

    __tablename__ = "onecexchangebatch"

    batch_uid = Column(
        String(36),
        nullable=False,
        unique=True,
        index=True,
        default=lambda: str(uuid4()),
    )
    channel = Column(String(32), nullable=False, index=True)
    status = Column(
        SAEnum(
            OneCExchangeBatchStatus,
            name="onecexchangebatchstatus",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=OneCExchangeBatchStatus.SENT,
        index=True,
    )
    content_hash = Column(String(64), nullable=False)
    attempt_count = Column(Integer, nullable=False, default=1)
    sent_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)
    last_sent_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)
    confirmed_at = Column(DateTime(timezone=True), nullable=True)
    last_error = Column(Text, nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow, index=True)

    items = relationship(
        "OneCExchangeBatchItem",
        back_populates="batch",
        cascade="all, delete-orphan",
        lazy="selectin",
        order_by="OneCExchangeBatchItem.id",
    )

    __table_args__ = (Index("idx_onec_batch_channel_status", "channel", "status", "created_at"),)


class OneCExchangeBatchItem(Base):
    __tablename__ = "onecexchangebatchitem"

    batch_id = Column(
        Integer,
        ForeignKey("onecexchangebatch.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    event_id = Column(
        Integer,
        ForeignKey("onecexchangeevent.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    created_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)

    batch = relationship("OneCExchangeBatch", back_populates="items")
    event = relationship("OneCExchangeEvent", back_populates="batch_items", lazy="joined")

    __table_args__ = (
        UniqueConstraint("batch_id", "event_id", name="uq_onec_exchange_batch_event"),
    )


class OneCInvoice(Base):
    """Счёт на оплату в УНФ по заказу клиента из программы."""

    __tablename__ = "onecinvoice"

    customer_order_id = Column(
        Integer, ForeignKey("customerorder.id", ondelete="CASCADE"),
        nullable=False, unique=True,
    )
    status = Column(String(12), nullable=False, default="pending")
    ref = Column(String(36), nullable=False)
    number = Column(String(32), nullable=True)
    date = Column(String(32), nullable=True)
    amount = Column(Numeric(14, 2), nullable=True)
    error = Column(String(500), nullable=True)
    requested_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)
    paid = Column(Numeric(14, 2), nullable=True)
    paid_checked_at = Column(DateTime(timezone=True), nullable=True)


class OneCVatInvoice(Base):
    """Счёт-фактура в УНФ по реализации или поступлению."""

    __tablename__ = "onecvatinvoice"

    kind = Column(String(20), nullable=False)
    source_id = Column(Integer, nullable=False)
    # последнее обработанное событие обмена этого документа
    event_id = Column(Integer, nullable=False)
    status = Column(String(12), nullable=False)
    number = Column(String(32), nullable=True)
    date = Column(String(32), nullable=True)
    error = Column(String(500), nullable=True)
    checked_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)

    __table_args__ = (
        UniqueConstraint("kind", "source_id", name="uq_onecvatinvoice_source"),
    )


class OneCOpeningDebt(Base):
    """Начальные долги: один документ УНФ, повторная отправка его заменяет."""

    __tablename__ = "onecopeningdebt"

    status = Column(String(12), nullable=False, default="draft")
    on_date = Column(Date, nullable=False)
    rows = Column(JSON, nullable=False, default=list)
    number = Column(String(32), nullable=True)
    error = Column(String(2000), nullable=True)
    requested_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)


class OneCCorrection(Base):
    """Корректировка реализации или поступления, отправляемая в УНФ."""

    __tablename__ = "onecorrectiondocument"

    kind = Column(String(10), nullable=False)
    correction_id = Column(Integer, nullable=False)
    status = Column(String(12), nullable=False, default="pending")
    ref = Column(String(36), nullable=False)
    number = Column(String(32), nullable=True)
    date = Column(String(32), nullable=True)
    error = Column(String(500), nullable=True)
    requested_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)

    __table_args__ = (
        UniqueConstraint("kind", "correction_id", name="uq_onecorrectiondocument_source"),
    )


class OneCFinanceSnapshot(Base):
    """Последние расчёты и продажи из УНФ для показа на странице обмена."""

    __tablename__ = "onecfinancesnapshot"

    kind = Column(String(32), nullable=False, unique=True)
    data = Column(JSON, nullable=False, default=dict)
    updated_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)


class SupplierReceiptExpense(Base):
    """Доставка и прочие расходы, входящие в себестоимость поступления."""

    __tablename__ = "supplierreceiptexpense"

    receipt_id = Column(
        Integer, ForeignKey("supplierreceipt.id", ondelete="CASCADE"),
        nullable=False, index=True,
    )
    amount = Column(Numeric(14, 2), nullable=False)
    carrier_inn = Column(String(12), nullable=False)
    vat_included = Column(Boolean, nullable=False, default=True)
    status = Column(String(12), nullable=False, default="pending")
    ref = Column(String(36), nullable=False)
    number = Column(String(32), nullable=True)
    error = Column(String(500), nullable=True)
    requested_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)


class OneCPriceExport(Base):
    """Выгрузка наших цен в УНФ порциями по одному документу установки цен."""

    __tablename__ = "onecpriceexport"

    status = Column(String(12), nullable=False, default="pending")
    lines = Column(JSON, nullable=False, default=list)
    total = Column(Integer, nullable=False, default=0)
    processed = Column(Integer, nullable=False, default=0)
    written = Column(Integer, nullable=False, default=0)
    error = Column(String(500), nullable=True)
    requested_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)


class OneCReconciliation(Base):
    """Акт сверки: цифры собирает агент из регистров УНФ."""

    __tablename__ = "onecreconciliation"

    party_ref = Column(String(36), nullable=False)
    party_name = Column(String(255), nullable=False)
    date_from = Column(Date, nullable=False)
    date_to = Column(Date, nullable=False)
    status = Column(String(12), nullable=False, default="pending")
    data = Column(JSON, nullable=True)
    error = Column(String(500), nullable=True)
    requested_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)


class OneCODataCatalogState(Base):
    """The last complete catalogue scan remains usable during a new scan."""

    __tablename__ = "onecodata_catalog_state"

    kind = Column(String(24), nullable=False, unique=True)
    active_scan = Column(String(36), nullable=True)
    pending_scan = Column(String(36), nullable=True)
    next_offset = Column(Integer, nullable=False, default=0)
    completed_at = Column(DateTime(timezone=True), nullable=True)
    pending_snapshot_at = Column(DateTime(timezone=True), nullable=True)
    snapshot_at = Column(DateTime(timezone=True), nullable=True)


class OneCODataCatalogEntry(Base):
    __tablename__ = "onecodata_catalog_entry"

    kind = Column(String(24), nullable=False)
    scan = Column(String(36), nullable=False)
    ref = Column(String(36), nullable=False)
    match_key = Column(String(512), nullable=True)
    data = Column(JSON, nullable=False)
    __table_args__ = (
        UniqueConstraint("kind", "scan", "ref", name="uq_onecodata_catalog_ref"),
        Index("ix_onecodata_catalog_match", "kind", "scan", "match_key"),
    )

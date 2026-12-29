from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    DateTime,
    ForeignKey,
    Integer,
    Numeric,
    String,
    UniqueConstraint,
)

from dz_fastapi.core.db import Base


class OzonRecord(Base):
    __tablename__ = "ozon_records"
    __table_args__ = (
        UniqueConstraint("account_id", "dataset", "external_id", name="uq_ozon_record"),
    )

    account_id = Column(String(64), nullable=False)
    dataset = Column(String(20), nullable=False)
    external_id = Column(String(255), nullable=False)
    status = Column(String(128), nullable=False)
    payload = Column(JSON, nullable=False)
    synced_at = Column(DateTime(timezone=True), nullable=False)
    workflow_checked_at = Column(DateTime(timezone=True), nullable=True)
    workflow_error = Column(String(500), nullable=True)
    local_price = Column(Numeric(11, 2), nullable=True)
    local_price_updated_at = Column(DateTime(timezone=True), nullable=True)


class OzonOfferLink(Base):
    __tablename__ = "ozon_offer_links"
    __table_args__ = (UniqueConstraint("account_id", "offer_id", name="uq_ozon_offer_link"),)

    account_id = Column(String(64), nullable=False)
    offer_id = Column(String(255), nullable=False)
    autopart_id = Column(Integer, ForeignKey("autopart.id", ondelete="CASCADE"), nullable=False)
    vat_rate = Column(Numeric(5, 2), nullable=False)
    published_stock = Column(Integer, nullable=True)
    published_warehouse_id = Column(BigInteger, nullable=True)
    stock_checked_at = Column(DateTime(timezone=True), nullable=True)
    stock_error = Column(String(500), nullable=True)


class OzonStockConfig(Base):
    __tablename__ = "ozon_stock_configs"
    id = None

    account_id = Column(String(64), primary_key=True)
    mode = Column(String(12), nullable=False)
    provider_config_id = Column(
        Integer, ForeignKey("providerpricelistconfig.id", ondelete="SET NULL"), nullable=True,
    )
    offer_ids = Column(JSON, nullable=False)
    # Обновлять все сопоставленные товары, а не только перечисленные
    all_offers = Column(Boolean, nullable=False, default=False, server_default="false")


class OzonPriceConfig(Base):
    """Ежедневная отправка «Цены для Ozon» и итог последнего запуска."""

    __tablename__ = "ozon_price_configs"
    id = None

    account_id = Column(String(64), primary_key=True)
    enabled = Column(Boolean, nullable=False, default=False)
    last_run_at = Column(DateTime(timezone=True), nullable=True)
    last_result = Column(JSON, nullable=True)


class OzonFulfillment(Base):
    __tablename__ = "ozon_fulfillments"

    record_id = Column(Integer, ForeignKey("ozon_records.id"), nullable=False, unique=True)
    order_id = Column(Integer, ForeignKey("customerorder.id"), nullable=False, unique=True)
    warehouse_id = Column(Integer, ForeignKey("warehouse.id"), nullable=False)
    # Не уникально: общая реализация запуска держит несколько отправлений.
    shipment_id = Column(
        Integer, ForeignKey("shipmentdocument.id", ondelete="SET NULL"), index=True
    )
    assembly_state = Column(String(24), nullable=False, default="new")
    package_snapshot = Column(JSON, nullable=True)
    split_numbers = Column(JSON, nullable=True)


class OzonReturnLink(Base):
    __tablename__ = "ozon_return_links"

    record_id = Column(Integer, ForeignKey("ozon_records.id"), nullable=False, unique=True)
    return_id = Column(Integer, ForeignKey("returnfromcustomer.id"), nullable=False, unique=True)
    package_posting_id = Column(Integer, ForeignKey("ozon_package_postings.id"), index=True)


class OzonPayoutLink(Base):
    __tablename__ = "ozon_payout_links"
    __table_args__ = (
        UniqueConstraint("record_id", "payment_index", name="uq_ozon_payout_payment"),
    )

    record_id = Column(Integer, ForeignKey("ozon_records.id"), nullable=False)
    payment_index = Column(Integer, nullable=False)
    transaction_id = Column(Integer, ForeignKey("banktransaction.id"), nullable=False, unique=True)
    user_id = Column(Integer, ForeignKey("app_user.id", ondelete="SET NULL"), nullable=True)
    payment_snapshot = Column(JSON, nullable=False)


class OzonPackagePosting(Base):
    __tablename__ = "ozon_package_postings"
    __table_args__ = (
        UniqueConstraint("account_id", "posting_number", name="uq_ozon_package_posting"),
    )

    account_id = Column(String(64), nullable=False)
    fulfillment_id = Column(Integer, ForeignKey("ozon_fulfillments.id"), nullable=False, index=True)
    package_id = Column(Integer, ForeignKey("shipmentpackage.id"), nullable=False, unique=True)
    posting_number = Column(String(255), nullable=False)


class AutoPartKitComponent(Base):
    """Состав комплекта: из каких деталей и в каком количестве собран набор (KIT)."""

    __tablename__ = "autopart_kit_components"
    __table_args__ = (
        UniqueConstraint("kit_autopart_id", "component_autopart_id", name="uq_kit_component"),
        CheckConstraint("quantity > 0", name="ck_kit_component_quantity"),
        CheckConstraint("kit_autopart_id <> component_autopart_id", name="ck_kit_not_itself"),
    )

    kit_autopart_id = Column(
        Integer, ForeignKey("autopart.id", ondelete="CASCADE"), nullable=False, index=True
    )
    component_autopart_id = Column(
        Integer, ForeignKey("autopart.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    quantity = Column(Integer, nullable=False)

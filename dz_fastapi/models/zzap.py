"""ZZap: ключ API и заказы покупателей. Все они розничные."""

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    Column,
    DateTime,
    ForeignKey,
    Integer,
    Numeric,
    String,
)

from dz_fastapi.core.db import Base
from dz_fastapi.core.time import now_moscow


class ZzapSettings(Base):
    __tablename__ = "zzap_settings"

    # zzap-api-key, зашифрован
    secret = Column(String(2048), nullable=False)
    customer_id = Column(Integer, ForeignKey("customer.id", ondelete="SET NULL"), nullable=True)
    warehouse_id = Column(Integer, ForeignKey("warehouse.id", ondelete="SET NULL"), nullable=True)
    synced_at = Column(DateTime(timezone=True), nullable=True)
    sync_error = Column(String(500), nullable=True)


class ZzapOrder(Base):
    """Заказ ZZap: одна позиция."""

    __tablename__ = "zzap_orders"

    code_order = Column(BigInteger, nullable=False, unique=True, index=True)
    partnumber = Column(String(255), nullable=False)
    brand = Column(String(255), nullable=False)
    quantity = Column(Integer, nullable=False)
    price = Column(Numeric(12, 2), nullable=False)
    code_track = Column(Integer, nullable=True, index=True)
    status_name = Column(String(255), nullable=True)
    ordered_at = Column(String(32), nullable=True)
    payload = Column(JSON, nullable=False)
    # пользователь снял заказ с комплектации
    released = Column(Boolean, nullable=False, default=False)
    customer_order_id = Column(
        Integer, ForeignKey("customerorder.id", ondelete="SET NULL"), nullable=True, index=True
    )
    error = Column(String(500), nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)

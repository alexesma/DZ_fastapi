"""Wildberries: настройки кабинета, карточки и сборочные задания FBS.

Сопоставление артикулов лежит в общей таблице OzonOfferLink под
account_id вида «wb:<id продавца>».
"""

from sqlalchemy import JSON, BigInteger, Boolean, Column, DateTime, ForeignKey, Integer, String

from dz_fastapi.core.db import Base
from dz_fastapi.core.time import now_moscow


class WbSettings(Base):
    __tablename__ = "wb_settings"

    # токен кабинета, зашифрован
    secret = Column(String(2048), nullable=False)
    seller_id = Column(String(64), nullable=True)
    seller_name = Column(String(255), nullable=True)
    customer_id = Column(Integer, ForeignKey("customer.id", ondelete="SET NULL"), nullable=True)
    warehouse_id = Column(Integer, ForeignKey("warehouse.id", ondelete="SET NULL"), nullable=True)
    synced_at = Column(DateTime(timezone=True), nullable=True)
    sync_error = Column(String(500), nullable=True)


class WbCard(Base):
    """Карточка товара WB: название, фото и нужен ли код маркировки."""

    __tablename__ = "wb_cards"

    nm_id = Column(BigInteger, nullable=False, unique=True, index=True)
    vendor_code = Column(String(255), nullable=False, index=True)
    name = Column(String(500), nullable=True)
    image = Column(String(1000), nullable=True)
    need_kiz = Column(Boolean, nullable=False, default=False)


class WbOrder(Base):
    """Сборочное задание: всегда одна штука товара."""

    __tablename__ = "wb_orders"

    order_id = Column(BigInteger, nullable=False, unique=True, index=True)
    article = Column(String(255), nullable=False)
    supplier_status = Column(String(32), nullable=False, index=True)
    wb_status = Column(String(32), nullable=True)
    supply_id = Column(String(64), nullable=True, index=True)
    # добавлено в поставку и коды маркировки переданы
    assembled = Column(Boolean, nullable=False, default=False)
    payload = Column(JSON, nullable=False)
    sticker = Column(String(32), nullable=True)
    customer_order_id = Column(
        Integer, ForeignKey("customerorder.id", ondelete="SET NULL"), nullable=True, index=True
    )
    error = Column(String(500), nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)

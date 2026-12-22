"""Яндекс Маркет: настройки кабинета и загруженные заказы.

Сопоставление артикулов лежит в общей таблице OzonOfferLink под
account_id вида «yandex:<кабинет>».
"""

from sqlalchemy import JSON, BigInteger, Column, DateTime, ForeignKey, Integer, String

from dz_fastapi.core.db import Base
from dz_fastapi.core.time import now_moscow


class YandexSettings(Base):
    __tablename__ = "yandex_settings"

    # токен кабинета, зашифрован
    secret = Column(String(1024), nullable=False)
    business_id = Column(BigInteger, nullable=True)
    # магазины кабинета: [{"id": 1, "name": "…", "model": "FBS"}]
    campaigns = Column(JSON, nullable=False, default=list)
    customer_id = Column(Integer, ForeignKey("customer.id", ondelete="SET NULL"), nullable=True)
    warehouse_id = Column(Integer, ForeignKey("warehouse.id", ondelete="SET NULL"), nullable=True)
    synced_at = Column(DateTime(timezone=True), nullable=True)
    sync_error = Column(String(500), nullable=True)


class YandexOrder(Base):
    __tablename__ = "yandex_orders"

    order_id = Column(BigInteger, nullable=False, unique=True, index=True)
    campaign_id = Column(BigInteger, nullable=False)
    program_type = Column(String(12), nullable=False)
    status = Column(String(32), nullable=False, index=True)
    substatus = Column(String(64), nullable=True)
    payload = Column(JSON, nullable=False)
    customer_order_id = Column(
        Integer, ForeignKey("customerorder.id", ondelete="SET NULL"), nullable=True, index=True
    )
    error = Column(String(500), nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)

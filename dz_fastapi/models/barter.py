"""Operational barter accounts and immutable monthly reconciliation snapshots."""

from sqlalchemy import (
    JSON,
    Boolean,
    Column,
    Date,
    DateTime,
    ForeignKey,
    Integer,
    Numeric,
    String,
    UniqueConstraint,
)

from dz_fastapi.core.db import Base
from dz_fastapi.core.time import now_moscow


class BarterAccount(Base):
    __tablename__ = "barter_account"

    provider_id = Column(
        Integer, ForeignKey("provider.id", ondelete="RESTRICT"), nullable=False, unique=True
    )
    customer_id = Column(
        Integer, ForeignKey("customer.id", ondelete="RESTRICT"), nullable=False, unique=True
    )
    name = Column(String(255), nullable=False)
    start_date = Column(Date, nullable=False)
    opening_balance = Column(Numeric(14, 2), nullable=True)
    unf_operational = Column(Boolean, nullable=False, default=True)


class BarterMonthClose(Base):
    __tablename__ = "barter_month_close"
    __table_args__ = (UniqueConstraint("account_id", "month", "fingerprint"),)

    account_id = Column(
        Integer, ForeignKey("barter_account.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    month = Column(Date, nullable=False)
    fingerprint = Column(String(64), nullable=False)
    snapshot = Column(JSON, nullable=False)
    review_note = Column(String(2000), nullable=False)
    reviewed_by = Column(Integer, ForeignKey("app_user.id", ondelete="SET NULL"))
    reviewed_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)


class BarterCashPayment(Base):
    """Idempotency and audit record for a payment registered from barter workspace."""

    __tablename__ = "barter_cash_payment"
    __table_args__ = (UniqueConstraint("account_id", "request_id"),)

    account_id = Column(
        Integer, ForeignKey("barter_account.id", ondelete="RESTRICT"), nullable=False
    )
    request_id = Column(String(36), nullable=False)
    fingerprint = Column(String(64), nullable=False)
    customer_payment_id = Column(Integer, ForeignKey("customerpayment.id", ondelete="SET NULL"))
    supplier_payment_id = Column(Integer, ForeignKey("supplierpayment.id", ondelete="SET NULL"))
    created_by = Column(Integer, ForeignKey("app_user.id", ondelete="SET NULL"))
    created_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)


class BarterItemReview(Base):
    """Saved inspection of the original physical allocations of a shipment line."""

    __tablename__ = "barter_item_review"
    __table_args__ = (UniqueConstraint("account_id", "month", "shipment_item_id"),)

    account_id = Column(
        Integer, ForeignKey("barter_account.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    month = Column(Date, nullable=False)
    shipment_item_id = Column(Integer, nullable=False)
    selections = Column(JSON, nullable=False)
    review_note = Column(String(2000), nullable=True)
    reviewed_by = Column(Integer, ForeignKey("app_user.id", ondelete="SET NULL"))
    reviewed_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)

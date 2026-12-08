"""Рейсы: перевозка реализаций клиентам, погрузка и передача коробок."""
from sqlalchemy import (
    CheckConstraint,
    Column,
    DateTime,
    ForeignKey,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import relationship

from dz_fastapi.core.db import Base
from dz_fastapi.core.time import now_moscow

# own — свой транспорт; customer — машина клиента; carrier — сторонний перевозчик
TRIP_KINDS = ("own", "customer", "carrier")
# planned → loading → loaded → in_transit → completed | cancelled
TRIP_STATUSES = (
    "planned", "loading", "loaded", "in_transit", "completed", "cancelled"
)
# delivered | refused | lost — результат передачи коробки
DELIVERY_RESULTS = ("delivered", "refused", "lost")


class Trip(Base):
    __tablename__ = "trip"

    planned_at = Column(DateTime(timezone=True), nullable=False, index=True)
    kind = Column(String(16), nullable=False, default="own")
    status = Column(String(16), nullable=False, default="planned", index=True)
    carrier_id = Column(
        Integer, ForeignKey("transportcarrier.id", ondelete="SET NULL"),
        nullable=True,
    )
    vehicle_id = Column(
        Integer, ForeignKey("transportvehicle.id", ondelete="SET NULL"),
        nullable=True,
    )
    driver_id = Column(
        Integer, ForeignKey("transportdriver.id", ondelete="SET NULL"),
        nullable=True,
    )
    notes = Column(Text, nullable=True)
    loading_closed_at = Column(DateTime(timezone=True), nullable=True)
    loading_closed_by_user_id = Column(
        Integer, ForeignKey("app_user.id", ondelete="SET NULL"), nullable=True
    )
    # Причина закрытия погрузки с недогрузом (если коробки пропущены)
    loading_close_note = Column(String(500), nullable=True)
    departed_at = Column(DateTime(timezone=True), nullable=True)
    completed_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime(timezone=True), default=now_moscow)
    created_by_user_id = Column(
        Integer, ForeignKey("app_user.id", ondelete="SET NULL"), nullable=True
    )

    carrier = relationship("TransportCarrier", lazy="selectin")
    vehicle = relationship("TransportVehicle", lazy="selectin")
    driver = relationship("TransportDriver", lazy="selectin")
    stops = relationship(
        "TripStop", back_populates="trip", cascade="all, delete-orphan",
        lazy="selectin", order_by="TripStop.sequence",
    )
    shipments = relationship(
        "TripShipment", back_populates="trip", cascade="all, delete-orphan",
        lazy="selectin",
    )
    packages = relationship(
        "TripPackage", back_populates="trip", cascade="all, delete-orphan",
        lazy="selectin", order_by="TripPackage.id",
    )


class TripStop(Base):
    """Точка доставки рейса."""

    __tablename__ = "tripstop"

    trip_id = Column(
        Integer, ForeignKey("trip.id", ondelete="CASCADE"), nullable=False,
        index=True,
    )
    sequence = Column(Integer, nullable=False, default=1)
    customer_id = Column(
        Integer, ForeignKey("customer.id", ondelete="SET NULL"), nullable=True
    )
    address_id = Column(
        Integer, ForeignKey("transportaddress.id", ondelete="SET NULL"),
        nullable=True,
    )
    comment = Column(String(500), nullable=True)

    trip = relationship("Trip", back_populates="stops")


class TripShipment(Base):
    """Реализация, включённая в рейс."""

    __tablename__ = "tripshipment"

    trip_id = Column(
        Integer, ForeignKey("trip.id", ondelete="CASCADE"), nullable=False,
        index=True,
    )
    shipment_id = Column(
        Integer, ForeignKey("shipmentdocument.id", ondelete="CASCADE"),
        nullable=False, index=True,
    )
    stop_id = Column(
        Integer, ForeignKey("tripstop.id", ondelete="SET NULL"), nullable=True
    )

    trip = relationship("Trip", back_populates="shipments")

    __table_args__ = (
        # одна реализация едет одним рейсом
        UniqueConstraint("shipment_id", name="uq_trip_shipment_once"),
    )


class TripPackage(Base):
    """Коробка рейса: ожидаемая по реализациям, погрузка, передача."""

    __tablename__ = "trippackage"

    trip_id = Column(
        Integer, ForeignKey("trip.id", ondelete="CASCADE"), nullable=False,
        index=True,
    )
    package_id = Column(
        Integer, ForeignKey("stockorderpackage.id", ondelete="CASCADE"),
        nullable=True, index=True,
    )
    shipment_package_id = Column(
        Integer, ForeignKey("shipmentpackage.id", ondelete="RESTRICT"), nullable=True,
    )
    shipment_id = Column(
        Integer, ForeignKey("shipmentdocument.id", ondelete="SET NULL"),
        nullable=True,
    )
    loaded_at = Column(DateTime(timezone=True), nullable=True)
    loaded_by_user_id = Column(
        Integer, ForeignKey("app_user.id", ondelete="SET NULL"), nullable=True
    )
    handed_over_at = Column(DateTime(timezone=True), nullable=True)
    received_by = Column(String(255), nullable=True)
    delivery_result = Column(String(16), nullable=True)
    delivery_note = Column(String(500), nullable=True)

    trip = relationship("Trip", back_populates="packages")
    package = relationship("StockOrderPackage", lazy="selectin")

    shipment_package = relationship("ShipmentPackage", lazy="selectin")

    @property
    def barcode(self) -> str:
        if self.shipment_package is not None:
            box = self.shipment_package
            return f"DZ-BOX-{box.document_id}-{box.number}"
        return self.package.barcode

    __table_args__ = (
        UniqueConstraint("package_id", name="uq_trip_package_once"),
        UniqueConstraint("shipment_package_id", name="uq_trip_shipment_package_once"),
        CheckConstraint(
            "(package_id IS NULL) <> (shipment_package_id IS NULL)",
            name="ck_trip_package_source",
        ),
    )

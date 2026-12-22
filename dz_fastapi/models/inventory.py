"""
Inventory models:
  - StockByLocation      — остаток конкретной запчасти в конкретной ячейке
  - InventorySession     — сеанс инвентаризации (ручной подсчёт остатков)
  - InventoryItem        — строка подсчёта: запчасть + место + ожидаемо + фактически
  - StockLot             — партия товара с привязкой к ГТД (FIFO)
  - StockMovement        — история движения товара по местам хранения
  - StockDocument        — документ ручного оприходования / списания
  - StockDocumentItem    — строка документа ручного оприходования / списания
  - StockReserve         — резервирование товара под заказ клиента
  - ShipmentDocument     — накладная на отгрузку (аналог «Реализация» в 1С)
  - ShipmentDocumentItem — строка накладной на отгрузку
"""

from decimal import Decimal
from enum import StrEnum, unique

from sqlalchemy import DECIMAL, JSON, Boolean, CheckConstraint, Column, Date, DateTime
from sqlalchemy import Enum as SAEnum
from sqlalchemy import ForeignKey, Index, Integer, String, Text, UniqueConstraint
from sqlalchemy.orm import relationship

from dz_fastapi.core.db import Base
from dz_fastapi.core.time import now_moscow


@unique
class InventoryStatus(StrEnum):
    ACTIVE = "active"
    COMPLETED = "completed"
    CANCELLED = "cancelled"


@unique
class InventoryScopeType(StrEnum):
    FULL = "full"  # весь склад
    SHELF = "shelf"  # все ячейки одного стеллажа (по префиксу)
    LOCATION = "location"  # одно конкретное место


@unique
class MovementType(StrEnum):
    RECEIPT = "receipt"  # приход (поступление от поставщика)
    SHIPMENT = "shipment"  # отгрузка клиенту
    TRANSFER_IN = "transfer_in"  # перемещение — приход
    TRANSFER_OUT = "transfer_out"  # перемещение — уход
    INVENTORY = "inventory"  # корректировка по итогам инвентаризации
    SUPPLIER_CORRECTION = "supplier_correction"  # КСФ/УКД к поступлению
    MANUAL = "manual"  # ручная правка (от StockDocument)
    WRITEOFF = "writeoff"  # списание (от StockDocument)
    CUSTOMER_RETURN = "customer_return"  # возврат от клиента
    SUPPLIER_RETURN = "supplier_return"  # возврат поставщику
    PRODUCTION_CONSUME = "production_consume"  # списание материала в выпуск
    PRODUCTION_OUTPUT = "production_output"  # приход готовой продукции


@unique
class LotSourceType(StrEnum):
    """Источник создания лота — важен для 1С-синхронизации и аудита."""

    RECEIPT = "receipt"  # поступление от поставщика
    TRANSFER = "transfer"  # перемещение из другой ячейки
    MANUAL = "manual"  # ручное оприходование
    OPENING_BALANCE = "opening_balance"  # остаток на начало (backfill)
    INVENTORY_CORRECTION = "inventory_correction"  # излишек по инвентаризации
    CUSTOMER_RETURN = "customer_return"  # возврат товара от клиента
    PRODUCTION = "production"  # выпуск готовой продукции DragonZap


@unique
class StockLotRole(StrEnum):
    """Хозяйственная роль физической партии на складе."""

    ORIGINAL_GOOD = "original_good"
    DRAGONZAP_MATERIAL = "dragonzap_material"
    DRAGONZAP_FINISHED = "dragonzap_finished"


@unique
class StockLotRoleSource(StrEnum):
    """Правило, по которому партии назначена хозяйственная роль."""

    SYSTEM_DEFAULT = "system_default"
    LEGACY_MIGRATION = "legacy_migration"
    MANUAL = "manual"
    PROVIDER_POLICY = "provider_policy"
    ITEM_RULE = "item_rule"
    PRODUCTION = "production"
    CUSTOMER_RETURN = "customer_return"


@unique
class ProductionWaveStatus(StrEnum):
    DRAFT = "draft"
    PLANNED = "planned"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    CANCELLED = "cancelled"


@unique
class ProductionWaveSource(StrEnum):
    MANUAL = "manual"
    SCHEDULED = "scheduled"


@unique
class ProductionWaveLabelStatus(StrEnum):
    PENDING = "pending"
    PRINTED = "printed"


@unique
class CrossDockingItemStatus(StrEnum):
    RECEIVED = "received"
    LABEL_PENDING = "label_pending"
    READY_FOR_CUSTOMER = "ready_for_customer"


@unique
class CrossDockingLabelStatus(StrEnum):
    PENDING = "pending"
    PRINTED = "printed"


@unique
class StockOrderPackageStatus(StrEnum):
    OPEN = "open"
    SEALED = "sealed"
    VERIFIED = "verified"


@unique
class StockOrderPackageEventType(StrEnum):
    CREATED = "created"
    CONTENTS_CHANGED = "contents_changed"
    SEALED = "sealed"
    SCANNED = "scanned"
    VERIFIED = "verified"
    REOPENED = "reopened"
    LABEL_PRINTED = "label_printed"


@unique
class SyncStatus(StrEnum):
    """Статус синхронизации с 1С."""

    PENDING = "pending"  # ещё не синхронизировано
    SYNCED = "synced"  # синхронизировано
    ERROR = "error"  # ошибка синхронизации


@unique
class MarkingCodeStatus(StrEnum):
    RECEIVED = "received"
    IN_STOCK = "in_stock"
    RESERVED = "reserved"
    SHIPPED = "shipped"
    RETURNED_TO_SUPPLIER = "returned_to_supplier"
    WITHDRAWAL_PENDING = "withdrawal_pending"
    WITHDRAWN = "withdrawn"
    ERROR = "error"


@unique
class MarkingMovementType(StrEnum):
    RECEIVED = "received"
    STOCKED = "stocked"
    RESERVED = "reserved"
    SHIPPED = "shipped"
    UNPOSTED = "unposted"
    RETURNED_FROM_CUSTOMER = "returned_from_customer"
    RETURNED_TO_SUPPLIER = "returned_to_supplier"
    WITHDRAWN = "withdrawn"
    GIS_MT_REPORTED = "gis_mt_reported"
    ERROR = "error"
    PRODUCTION = "production"


@unique
class StockDocumentType(StrEnum):
    MANUAL_RECEIPT = "manual_receipt"  # ручное оприходование
    MANUAL_WRITEOFF = "manual_writeoff"  # ручное списание


@unique
class StockDocumentStatus(StrEnum):
    DRAFT = "draft"  # черновик — не влияет на остатки
    POSTED = "posted"  # проведён — остатки изменены
    CANCELLED = "cancelled"  # отменён


class Warehouse(Base):
    """Физический склад / площадка хранения."""

    __tablename__ = "warehouse"

    name = Column(String(120), nullable=False, unique=True, index=True)
    comment = Column(Text, nullable=True)
    is_active = Column(Boolean, nullable=False, default=True)

    locations = relationship(
        "StorageLocation",
        back_populates="warehouse",
        lazy="selectin",
    )
    providers = relationship(
        "Provider",
        back_populates="default_warehouse",
        lazy="selectin",
    )
    receipts = relationship(
        "SupplierReceipt",
        back_populates="warehouse",
        lazy="selectin",
    )


class StockByLocation(Base):
    """Текущий остаток запчасти в конкретной ячейке склада."""

    __tablename__ = "stockbylocation"

    autopart_id = Column(
        Integer,
        ForeignKey("autopart.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    storage_location_id = Column(
        Integer,
        ForeignKey("storagelocation.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    quantity = Column(Integer, nullable=False, default=0)
    updated_at = Column(
        DateTime(timezone=True),
        default=now_moscow,
        onupdate=now_moscow,
    )

    autopart = relationship("AutoPart", lazy="joined")
    storage_location = relationship("StorageLocation", lazy="joined")

    __table_args__ = (
        UniqueConstraint(
            "autopart_id",
            "storage_location_id",
            name="uq_stockbylocation_autopart_location",
        ),
    )


class InventorySession(Base):
    """Сеанс инвентаризации."""

    __tablename__ = "inventorysession"

    name = Column(String(200), nullable=False)
    started_at = Column(DateTime(timezone=True), default=now_moscow, nullable=False)
    finished_at = Column(DateTime(timezone=True), nullable=True)
    status = Column(
        SAEnum(
            InventoryStatus,
            name="inventorystatus",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        default=InventoryStatus.ACTIVE,
        nullable=False,
    )
    scope_type = Column(
        SAEnum(
            InventoryScopeType,
            name="inventoryscopetype",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        default=InventoryScopeType.FULL,
        nullable=False,
    )
    # для SHELF — префикс (напр. "AA"), для LOCATION — имя места (напр. "AA01")
    scope_value = Column(String(100), nullable=True)
    notes = Column(Text, nullable=True)

    items = relationship(
        "InventoryItem",
        back_populates="session",
        cascade="all, delete-orphan",
        lazy="selectin",
    )


class InventoryItem(Base):
    """Строка подсчёта в рамках сеанса инвентаризации."""

    __tablename__ = "inventoryitem"

    session_id = Column(
        Integer,
        ForeignKey("inventorysession.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    autopart_id = Column(
        Integer,
        ForeignKey("autopart.id", ondelete="CASCADE"),
        nullable=False,
    )
    storage_location_id = Column(
        Integer,
        ForeignKey("storagelocation.id", ondelete="CASCADE"),
        nullable=False,
    )
    expected_qty = Column(Integer, default=0, nullable=False)
    actual_qty = Column(Integer, nullable=True)  # None = ещё не посчитано
    discrepancy = Column(Integer, nullable=True)  # actual - expected
    counted_at = Column(DateTime(timezone=True), nullable=True)

    session = relationship(
        "InventorySession",
        back_populates="items",
        lazy="noload",
    )
    autopart = relationship("AutoPart", lazy="joined")
    storage_location = relationship("StorageLocation", lazy="joined")


class StockLot(Base):
    """Партия товара — единица хранения с привязкой к ГТД.

    Создаётся при каждом поступлении (или строке поступления).
    Расходуется по принципу FIFO: сначала списывается самая старая партия.
    Хранится навсегда — обеспечивает аудиторский след для таможни/налоговой.

    Поле source_type описывает, откуда создан лот (важно для 1С-синхронизации).
    Поле external_id используется для связи с записью в 1С.
    """

    __tablename__ = "stocklot"

    autopart_id = Column(
        Integer,
        ForeignKey("autopart.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    storage_location_id = Column(
        Integer,
        ForeignKey("storagelocation.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )

    # ── Источник лота ───────────────────────────────────────────────────────
    source_type = Column(
        SAEnum(
            LotSourceType,
            name="lotsourcetype",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=LotSourceType.RECEIPT,
        index=True,
    )

    # Роль отделяет обычный товар, материал для переупаковки и выпущенный DZ.
    inventory_role = Column(
        SAEnum(
            StockLotRole,
            name="stocklotrole",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=StockLotRole.ORIGINAL_GOOD,
        index=True,
    )
    role_source = Column(
        SAEnum(
            StockLotRoleSource,
            name="stocklotrolesource",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=StockLotRoleSource.SYSTEM_DEFAULT,
    )
    role_rule_reference = Column(String(255), nullable=True)
    role_changed_by_user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    role_changed_at = Column(
        DateTime(timezone=True),
        default=now_moscow,
        nullable=False,
    )
    role_change_reason = Column(Text, nullable=True)

    # ── ГТД и страна происхождения ──────────────────────────────────────────
    gtd_number = Column(String(64), nullable=True, index=True)
    country_code = Column(String(16), nullable=True)
    country_name = Column(String(120), nullable=True)

    # ── Количество ─────────────────────────────────────────────────────────
    initial_quantity = Column(Integer, nullable=False)  # сколько пришло
    remaining_quantity = Column(Integer, nullable=False)  # сколько осталось
    cost_price = Column(
        DECIMAL(12, 4),
        nullable=True,
        comment="Закупочная/учётная себестоимость одной единицы партии",
    )
    marking_codes = Column(
        JSON,
        nullable=True,
        comment="КИЗ/СИЗ, пришедшие в составе этой партии",
    )

    # ── Источник — строка поступления (для RECEIPT-лотов) ──────────────────
    source_receipt_id = Column(
        Integer,
        ForeignKey("supplierreceipt.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    source_receipt_item_id = Column(
        Integer,
        ForeignKey("supplierreceiptitem.id", ondelete="SET NULL"),
        nullable=True,
    )

    # ── Источник — строка ручного документа (для MANUAL/OPENING_BALANCE) ───
    source_document_item_id = Column(
        Integer,
        ForeignKey("stockdocumentitem.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )

    # ── Синхронизация с 1С ──────────────────────────────────────────────────
    external_id = Column(
        String(100),
        nullable=True,
        index=True,
        comment="ID записи в 1С для двусторонней синхронизации",
    )
    sync_status = Column(
        SAEnum(
            SyncStatus,
            name="syncstatus",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=SyncStatus.PENDING,
    )

    # ── Даты ────────────────────────────────────────────────────────────────
    received_at = Column(
        DateTime(timezone=True),
        default=now_moscow,
        nullable=False,
        index=True,
    )
    created_at = Column(
        DateTime(timezone=True),
        default=now_moscow,
        nullable=False,
    )

    autopart = relationship("AutoPart", lazy="joined")
    storage_location = relationship("StorageLocation", lazy="joined")
    source_receipt = relationship("SupplierReceipt", lazy="noload")
    role_changed_by_user = relationship(
        "User",
        foreign_keys=[role_changed_by_user_id],
        lazy="joined",
    )
    role_history = relationship(
        "StockLotRoleChange",
        back_populates="stock_lot",
        cascade="all, delete-orphan",
        lazy="noload",
        order_by="StockLotRoleChange.changed_at",
    )
    marking_code_rows = relationship(
        "ProductMarkingCode",
        back_populates="stock_lot",
        lazy="noload",
    )
    movements = relationship(
        "StockMovement",
        back_populates="stock_lot",
        lazy="noload",
    )

    __table_args__ = (
        # Быстрый FIFO-запрос: по артикулу + ячейке + остаток > 0 + дата
        Index(
            "idx_stocklot_fifo",
            "autopart_id",
            "storage_location_id",
            "remaining_quantity",
            "received_at",
        ),
    )


class StockLotRoleChange(Base):
    """Неизменяемая история назначения и ручной корректировки роли партии."""

    __tablename__ = "stocklotrolechange"

    stock_lot_id = Column(
        Integer,
        ForeignKey("stocklot.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    old_role = Column(
        SAEnum(
            StockLotRole,
            name="stocklotrole",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=True,
    )
    new_role = Column(
        SAEnum(
            StockLotRole,
            name="stocklotrole",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        index=True,
    )
    source = Column(
        SAEnum(
            StockLotRoleSource,
            name="stocklotrolesource",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
    )
    rule_reference = Column(String(255), nullable=True)
    reason = Column(Text, nullable=True)
    changed_by_user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    changed_at = Column(
        DateTime(timezone=True),
        default=now_moscow,
        nullable=False,
        index=True,
    )

    stock_lot = relationship("StockLot", back_populates="role_history")
    changed_by_user = relationship("User", lazy="joined")

    __table_args__ = (
        Index(
            "idx_stocklotrolechange_lot_changed",
            "stock_lot_id",
            "changed_at",
        ),
    )


class DragonzapProductionGroup(Base):
    """Настройки выпуска готового SKU DragonZap из подтверждённых кроссов."""

    __tablename__ = "dragonzapproductiongroup"

    finished_autopart_id = Column(
        Integer,
        ForeignKey("autopart.id", ondelete="CASCADE"),
        nullable=False,
        unique=True,
        index=True,
    )
    is_active = Column(Boolean, nullable=False, default=True, index=True)
    packaging_cost = Column(DECIMAL(12, 4), nullable=False, default=Decimal("0"))
    packaging_description = Column(String(255), nullable=True)
    notes = Column(Text, nullable=True)
    created_by_user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
    )
    updated_by_user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
    )
    created_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=now_moscow,
        onupdate=now_moscow,
    )

    finished_autopart = relationship("AutoPart", lazy="joined")
    created_by_user = relationship(
        "User",
        foreign_keys=[created_by_user_id],
        lazy="joined",
    )
    updated_by_user = relationship(
        "User",
        foreign_keys=[updated_by_user_id],
        lazy="joined",
    )
    material_overrides = relationship(
        "DragonzapProductionMaterialOverride",
        back_populates="production_group",
        cascade="all, delete-orphan",
        lazy="noload",
    )


class DragonzapProductionMaterialOverride(Base):
    """Приоритет или исключение материала внутри автоматически собранной группы."""

    __tablename__ = "dragonzapproductionmaterialoverride"

    production_group_id = Column(
        Integer,
        ForeignKey("dragonzapproductiongroup.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    material_autopart_id = Column(
        Integer,
        ForeignKey("autopart.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    priority = Column(Integer, nullable=False, default=100)
    is_allowed = Column(Boolean, nullable=False, default=True)
    reason = Column(Text, nullable=True)
    updated_by_user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
    )
    created_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=now_moscow,
        onupdate=now_moscow,
    )

    production_group = relationship(
        "DragonzapProductionGroup",
        back_populates="material_overrides",
    )
    material_autopart = relationship("AutoPart", lazy="joined")
    updated_by_user = relationship("User", lazy="joined")

    __table_args__ = (
        CheckConstraint("priority >= 1", name="ck_dragonzap_material_priority"),
        UniqueConstraint(
            "production_group_id",
            "material_autopart_id",
            name="uq_dragonzap_production_material_group_part",
        ),
        Index(
            "idx_dragonzap_production_material_allowed",
            "production_group_id",
            "is_allowed",
            "priority",
        ),
    )


class ProductionWave(Base):
    """Одна агрегированная волна переупаковки и выпуска DragonZap."""

    __tablename__ = "productionwave"

    number = Column(String(64), nullable=True, unique=True, index=True)
    source_shipment_item_id = Column(
        Integer,
        ForeignKey("shipmentdocumentitem.id", ondelete="RESTRICT"),
        nullable=True,
        index=True,
    )
    warehouse_id = Column(
        Integer,
        ForeignKey("warehouse.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    status = Column(
        SAEnum(
            ProductionWaveStatus,
            name="productionwavestatus",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=ProductionWaveStatus.DRAFT,
        index=True,
    )
    source = Column(
        SAEnum(
            ProductionWaveSource,
            name="productionwavesource",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=ProductionWaveSource.MANUAL,
    )
    cutoff_at = Column(DateTime(timezone=True), nullable=True, index=True)
    notes = Column(Text, nullable=True)
    error_message = Column(Text, nullable=True)

    total_planned_quantity = Column(Integer, nullable=False, default=0)
    total_produced_quantity = Column(Integer, nullable=False, default=0)
    total_material_cost = Column(DECIMAL(14, 2), nullable=False, default=Decimal("0"))
    total_packaging_cost = Column(DECIMAL(14, 2), nullable=False, default=Decimal("0"))
    total_finished_cost = Column(DECIMAL(14, 2), nullable=False, default=Decimal("0"))

    created_by_user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
    )
    planned_by_user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
    )
    started_by_user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
    )
    completed_by_user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
    )
    cancelled_by_user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
    )
    created_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)
    planned_at = Column(DateTime(timezone=True), nullable=True)
    started_at = Column(DateTime(timezone=True), nullable=True)
    completed_at = Column(DateTime(timezone=True), nullable=True)
    cancelled_at = Column(DateTime(timezone=True), nullable=True)
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=now_moscow,
        onupdate=now_moscow,
    )

    external_id = Column(String(100), nullable=True, index=True)
    sync_status = Column(
        SAEnum(
            SyncStatus,
            name="syncstatus",
            create_constraint=False,
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=SyncStatus.PENDING,
        index=True,
    )

    warehouse = relationship("Warehouse", lazy="joined")
    created_by_user = relationship(
        "User", foreign_keys=[created_by_user_id], lazy="joined"
    )
    planned_by_user = relationship(
        "User", foreign_keys=[planned_by_user_id], lazy="joined"
    )
    started_by_user = relationship(
        "User", foreign_keys=[started_by_user_id], lazy="joined"
    )
    completed_by_user = relationship(
        "User", foreign_keys=[completed_by_user_id], lazy="joined"
    )
    cancelled_by_user = relationship(
        "User", foreign_keys=[cancelled_by_user_id], lazy="joined"
    )
    items = relationship(
        "ProductionWaveItem",
        back_populates="wave",
        cascade="all, delete-orphan",
        lazy="selectin",
        order_by="ProductionWaveItem.id",
    )
    labels = relationship(
        "ProductionWaveLabel",
        back_populates="wave",
        cascade="all, delete-orphan",
        lazy="selectin",
        order_by="ProductionWaveLabel.id",
    )


class ProductionWaveItem(Base):
    """Агрегированная потребность по одному готовому SKU внутри волны."""

    __tablename__ = "productionwaveitem"

    wave_id = Column(
        Integer,
        ForeignKey("productionwave.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    production_group_id = Column(
        Integer,
        ForeignKey("dragonzapproductiongroup.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    finished_autopart_id = Column(
        Integer,
        ForeignKey("autopart.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    planned_quantity = Column(Integer, nullable=False)
    produced_quantity = Column(Integer, nullable=False, default=0)
    shortage_quantity = Column(Integer, nullable=False, default=0)
    planning_error = Column(Text, nullable=True)
    material_cost = Column(DECIMAL(14, 2), nullable=False, default=Decimal("0"))
    packaging_cost = Column(DECIMAL(14, 2), nullable=False, default=Decimal("0"))
    total_cost = Column(DECIMAL(14, 2), nullable=False, default=Decimal("0"))
    unit_cost = Column(DECIMAL(12, 4), nullable=True)
    notes = Column(Text, nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=now_moscow,
        onupdate=now_moscow,
    )

    wave = relationship("ProductionWave", back_populates="items")
    production_group = relationship("DragonzapProductionGroup", lazy="joined")
    finished_autopart = relationship("AutoPart", lazy="joined")
    demands = relationship(
        "ProductionWaveDemand",
        back_populates="wave_item",
        cascade="all, delete-orphan",
        lazy="selectin",
    )
    allocations = relationship(
        "ProductionWaveAllocation",
        back_populates="wave_item",
        cascade="all, delete-orphan",
        lazy="selectin",
        order_by="ProductionWaveAllocation.id",
    )

    __table_args__ = (
        UniqueConstraint(
            "wave_id",
            "production_group_id",
            name="uq_production_wave_item_group",
        ),
        CheckConstraint("planned_quantity > 0", name="ck_production_wave_item_qty"),
    )


class ProductionWaveDemand(Base):
    """Клиентская строка, ради которой выпускается часть количества."""

    __tablename__ = "productionwavedemand"

    wave_item_id = Column(
        Integer,
        ForeignKey("productionwaveitem.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    customer_order_item_id = Column(
        Integer,
        ForeignKey("customerorderitem.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    stock_order_item_id = Column(
        Integer,
        ForeignKey("stockorderitem.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    quantity = Column(Integer, nullable=False)
    customer_id = Column(
        Integer,
        ForeignKey("customer.id", ondelete="SET NULL"),
        nullable=True,
    )
    customer_name = Column(String(255), nullable=True)
    customer_order_id = Column(
        Integer,
        ForeignKey("customerorder.id", ondelete="SET NULL"),
        nullable=True,
    )
    order_number = Column(String(255), nullable=True)
    order_date = Column(Date, nullable=True)
    requested_brand = Column(String(255), nullable=False)
    requested_oem = Column(String(255), nullable=False)
    requested_name = Column(String(512), nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)

    wave_item = relationship("ProductionWaveItem", back_populates="demands")
    customer_order_item = relationship("CustomerOrderItem", lazy="noload")
    stock_order_item = relationship("StockOrderItem", lazy="noload")

    __table_args__ = (
        UniqueConstraint(
            "wave_item_id",
            "stock_order_item_id",
            name="uq_production_wave_demand_stock_item",
        ),
        CheckConstraint("quantity > 0", name="ck_production_wave_demand_qty"),
    )


class ProductionWaveAllocation(Base):
    """План и факт списания конкретной материальной партии."""

    __tablename__ = "productionwaveallocation"

    wave_item_id = Column(
        Integer,
        ForeignKey("productionwaveitem.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    material_autopart_id = Column(
        Integer,
        ForeignKey("autopart.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    stock_lot_id = Column(
        Integer,
        ForeignKey("stocklot.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    storage_location_id = Column(
        Integer,
        ForeignKey("storagelocation.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    output_stock_lot_id = Column(
        Integer,
        ForeignKey("stocklot.id", ondelete="SET NULL"),
        nullable=True,
        unique=True,
        index=True,
    )
    planned_quantity = Column(Integer, nullable=False)
    consumed_quantity = Column(Integer, nullable=False, default=0)
    unit_material_cost = Column(DECIMAL(12, 4), nullable=True)
    total_material_cost = Column(DECIMAL(14, 2), nullable=False, default=Decimal("0"))
    gtd_number = Column(String(64), nullable=True)
    country_code = Column(String(16), nullable=True)
    country_name = Column(String(120), nullable=True)
    marking_codes = Column(JSON, nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)
    consumed_at = Column(DateTime(timezone=True), nullable=True)

    wave_item = relationship("ProductionWaveItem", back_populates="allocations")
    material_autopart = relationship(
        "AutoPart",
        foreign_keys=[material_autopart_id],
        lazy="joined",
    )
    stock_lot = relationship("StockLot", foreign_keys=[stock_lot_id], lazy="joined")
    output_stock_lot = relationship(
        "StockLot",
        foreign_keys=[output_stock_lot_id],
        lazy="joined",
    )
    storage_location = relationship("StorageLocation", lazy="joined")

    __table_args__ = (
        UniqueConstraint(
            "wave_item_id",
            "stock_lot_id",
            name="uq_production_wave_allocation_lot",
        ),
        CheckConstraint(
            "planned_quantity > 0", name="ck_production_wave_allocation_qty"
        ),
    )


class ProductionWaveLabel(Base):
    """Одна физическая этикетка 58x40 для клиентской строки волны."""

    __tablename__ = "productionwavelabel"

    wave_id = Column(
        Integer,
        ForeignKey("productionwave.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    wave_item_id = Column(
        Integer,
        ForeignKey("productionwaveitem.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    wave_demand_id = Column(
        Integer,
        ForeignKey("productionwavedemand.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    sequence_number = Column(Integer, nullable=False)
    total_labels = Column(Integer, nullable=False)
    quantity = Column(Integer, nullable=False, default=1)
    requested_brand = Column(String(255), nullable=False)
    requested_oem = Column(String(255), nullable=False)
    requested_name = Column(String(512), nullable=True)
    customer_name = Column(String(255), nullable=True)
    order_number = Column(String(255), nullable=True)
    order_date = Column(Date, nullable=True)
    barcode = Column(String(128), nullable=False, unique=True, index=True)
    status = Column(
        SAEnum(
            ProductionWaveLabelStatus,
            name="productionwavelabelstatus",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=ProductionWaveLabelStatus.PENDING,
        index=True,
    )
    print_count = Column(Integer, nullable=False, default=0)
    last_printed_at = Column(DateTime(timezone=True), nullable=True)
    last_printed_by_user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
    )
    last_print_reason = Column(String(500), nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)

    wave = relationship("ProductionWave", back_populates="labels")
    wave_item = relationship("ProductionWaveItem", lazy="noload")
    wave_demand = relationship("ProductionWaveDemand", lazy="noload")
    last_printed_by_user = relationship("User", lazy="joined")
    print_events = relationship(
        "ProductionWaveLabelPrintEvent",
        back_populates="label",
        cascade="all, delete-orphan",
        lazy="selectin",
        order_by="ProductionWaveLabelPrintEvent.printed_at",
    )

    __table_args__ = (
        UniqueConstraint(
            "wave_demand_id",
            "sequence_number",
            name="uq_production_wave_label_demand_sequence",
        ),
        CheckConstraint("quantity > 0", name="ck_production_wave_label_qty"),
        CheckConstraint("sequence_number > 0", name="ck_production_wave_label_sequence"),
        CheckConstraint("total_labels > 0", name="ck_production_wave_label_total"),
    )


class ProductionWaveLabelPrintEvent(Base):
    """Неизменяемая запись каждой передачи этикетки на печать."""

    __tablename__ = "productionwavelabelprintevent"

    label_id = Column(
        Integer,
        ForeignKey("productionwavelabel.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    wave_id = Column(
        Integer,
        ForeignKey("productionwave.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    print_number = Column(Integer, nullable=False)
    printed_by_user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
    )
    printed_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)
    reason = Column(String(500), nullable=True)

    label = relationship("ProductionWaveLabel", back_populates="print_events")
    printed_by_user = relationship("User", lazy="joined")

    __table_args__ = (
        UniqueConstraint(
            "label_id",
            "print_number",
            name="uq_production_wave_label_print_number",
        ),
        CheckConstraint("print_number > 0", name="ck_production_wave_label_print_number"),
    )


class CrossDockingLabel(Base):
    """Клиентская этикетка 58x40 для строки поступления cross-docking."""

    __tablename__ = "crossdockinglabel"

    supplier_receipt_item_id = Column(
        Integer,
        ForeignKey("supplierreceiptitem.id", ondelete="CASCADE"),
        nullable=False,
        unique=True,
        index=True,
    )
    stock_order_item_id = Column(
        Integer,
        ForeignKey("stockorderitem.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    customer_order_item_id = Column(
        Integer,
        ForeignKey("customerorderitem.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    quantity = Column(Integer, nullable=False)
    requested_brand = Column(String(255), nullable=False)
    requested_oem = Column(String(255), nullable=False)
    requested_name = Column(String(512), nullable=True)
    customer_name = Column(String(255), nullable=True)
    order_number = Column(String(255), nullable=True)
    order_date = Column(Date, nullable=True)
    barcode = Column(String(128), nullable=False, unique=True, index=True)
    status = Column(
        SAEnum(
            CrossDockingLabelStatus,
            name="crossdockinglabelstatus",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=CrossDockingLabelStatus.PENDING,
        index=True,
    )
    print_count = Column(Integer, nullable=False, default=0)
    last_printed_at = Column(DateTime(timezone=True), nullable=True)
    last_printed_by_user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
    )
    last_print_reason = Column(String(500), nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)

    receipt_item = relationship(
        "SupplierReceiptItem",
        back_populates="cross_docking_label",
    )
    stock_order_item = relationship("StockOrderItem", lazy="noload")
    customer_order_item = relationship("CustomerOrderItem", lazy="noload")
    last_printed_by_user = relationship("User", lazy="joined")
    print_events = relationship(
        "CrossDockingLabelPrintEvent",
        back_populates="label",
        cascade="all, delete-orphan",
        lazy="selectin",
        order_by="CrossDockingLabelPrintEvent.printed_at",
    )

    __table_args__ = (
        CheckConstraint("quantity > 0", name="ck_cross_docking_label_qty"),
    )


class CrossDockingLabelPrintEvent(Base):
    """Неизменяемая история печати cross-docking этикетки."""

    __tablename__ = "crossdockinglabelprintevent"

    label_id = Column(
        Integer,
        ForeignKey("crossdockinglabel.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    print_number = Column(Integer, nullable=False)
    printed_by_user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
    )
    printed_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)
    reason = Column(String(500), nullable=True)

    label = relationship("CrossDockingLabel", back_populates="print_events")
    printed_by_user = relationship("User", lazy="joined")

    __table_args__ = (
        UniqueConstraint(
            "label_id",
            "print_number",
            name="uq_cross_docking_label_print_number",
        ),
        CheckConstraint(
            "print_number > 0",
            name="ck_cross_docking_label_print_number",
        ),
    )


class StockOrderPackage(Base):
    """Клиентская коробка, объединяющая все источники складского заказа."""

    __tablename__ = "stockorderpackage"

    stock_order_id = Column(
        Integer,
        ForeignKey("stockorder.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    sequence_number = Column(Integer, nullable=False)
    barcode = Column(String(128), nullable=False, unique=True, index=True)
    status = Column(
        SAEnum(
            StockOrderPackageStatus,
            name="stockorderpackagestatus",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=StockOrderPackageStatus.OPEN,
        index=True,
    )
    comment = Column(String(500), nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)
    created_by_user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
    )
    sealed_at = Column(DateTime(timezone=True), nullable=True)
    sealed_by_user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
    )
    verified_at = Column(DateTime(timezone=True), nullable=True)
    verified_by_user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
    )
    print_count = Column(Integer, nullable=False, default=0)
    last_printed_at = Column(DateTime(timezone=True), nullable=True)
    last_printed_by_user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
    )
    last_print_reason = Column(String(500), nullable=True)

    stock_order = relationship("StockOrder", back_populates="packages")
    items = relationship(
        "StockOrderPackageItem",
        back_populates="package",
        cascade="all, delete-orphan",
        lazy="selectin",
        order_by="StockOrderPackageItem.id",
    )
    events = relationship(
        "StockOrderPackageEvent",
        back_populates="package",
        cascade="all, delete-orphan",
        lazy="selectin",
        order_by="StockOrderPackageEvent.created_at",
    )
    created_by_user = relationship("User", foreign_keys=[created_by_user_id])
    sealed_by_user = relationship("User", foreign_keys=[sealed_by_user_id])
    verified_by_user = relationship("User", foreign_keys=[verified_by_user_id])
    last_printed_by_user = relationship(
        "User", foreign_keys=[last_printed_by_user_id]
    )

    __table_args__ = (
        UniqueConstraint(
            "stock_order_id",
            "sequence_number",
            name="uq_stock_order_package_sequence",
        ),
        CheckConstraint(
            "sequence_number > 0",
            name="ck_stock_order_package_sequence",
        ),
    )


class StockOrderPackageItem(Base):
    """Количество одной строки заказа, размещённое в конкретной коробке."""

    __tablename__ = "stockorderpackageitem"

    package_id = Column(
        Integer,
        ForeignKey("stockorderpackage.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    stock_order_item_id = Column(
        Integer,
        ForeignKey("stockorderitem.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    quantity = Column(Integer, nullable=False)
    verified_quantity = Column(Integer, nullable=False, default=0)
    last_scan_code = Column(String(255), nullable=True)
    last_verified_at = Column(DateTime(timezone=True), nullable=True)
    last_verified_by_user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
    )

    package = relationship("StockOrderPackage", back_populates="items")
    stock_order_item = relationship("StockOrderItem", lazy="joined")
    last_verified_by_user = relationship(
        "User", foreign_keys=[last_verified_by_user_id]
    )

    __table_args__ = (
        UniqueConstraint(
            "package_id",
            "stock_order_item_id",
            name="uq_stock_order_package_item",
        ),
        CheckConstraint("quantity > 0", name="ck_stock_order_package_item_qty"),
        CheckConstraint(
            "verified_quantity >= 0 AND verified_quantity <= quantity",
            name="ck_stock_order_package_item_verified_qty",
        ),
    )


class StockOrderPackageEvent(Base):
    """История упаковки, проверки, переоткрытия и печати коробки."""

    __tablename__ = "stockorderpackageevent"

    package_id = Column(
        Integer,
        ForeignKey("stockorderpackage.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    event_type = Column(
        SAEnum(
            StockOrderPackageEventType,
            name="stockorderpackageeventtype",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        index=True,
    )
    user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
    )
    created_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)
    reason = Column(String(500), nullable=True)
    details = Column(JSON, nullable=True)

    package = relationship("StockOrderPackage", back_populates="events")
    user = relationship("User", foreign_keys=[user_id])


class ProductMarkingCode(Base):
    """Код маркировки (КИЗ/СИЗ) с текущим местом в складской цепочке."""

    __tablename__ = "productmarkingcode"

    code = Column(String(255), nullable=False, unique=True, index=True)
    status = Column(
        SAEnum(
            MarkingCodeStatus,
            name="markingcodestatus",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=MarkingCodeStatus.RECEIVED,
        index=True,
    )

    autopart_id = Column(
        Integer,
        ForeignKey("autopart.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    warehouse_id = Column(
        Integer,
        ForeignKey("warehouse.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    storage_location_id = Column(
        Integer,
        ForeignKey("storagelocation.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    stock_lot_id = Column(
        Integer,
        ForeignKey("stocklot.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    supplier_receipt_id = Column(
        Integer,
        ForeignKey("supplierreceipt.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    supplier_receipt_item_id = Column(
        Integer,
        ForeignKey("supplierreceiptitem.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    shipment_document_id = Column(
        Integer,
        ForeignKey("shipmentdocument.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    shipment_document_item_id = Column(
        Integer,
        ForeignKey("shipmentdocumentitem.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    shipment_allocation_id = Column(
        Integer,
        ForeignKey("shipmentdocumentitemlotallocation.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )

    raw_payload = Column(JSON, nullable=True)
    last_error = Column(Text, nullable=True)
    received_at = Column(DateTime(timezone=True), nullable=True)
    shipped_at = Column(DateTime(timezone=True), nullable=True)
    withdrawn_at = Column(DateTime(timezone=True), nullable=True)
    # Сверка с ГИС МТ (Честный знак): статус кода по данным API и время
    gis_status = Column(String(64), nullable=True)
    gis_checked_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(
        DateTime(timezone=True),
        default=now_moscow,
        nullable=False,
    )
    updated_at = Column(
        DateTime(timezone=True),
        default=now_moscow,
        onupdate=now_moscow,
        nullable=False,
    )

    autopart = relationship("AutoPart", lazy="joined")
    warehouse = relationship("Warehouse", lazy="joined")
    storage_location = relationship("StorageLocation", lazy="joined")
    stock_lot = relationship(
        "StockLot",
        back_populates="marking_code_rows",
        lazy="joined",
    )
    movements = relationship(
        "ProductMarkingCodeMovement",
        back_populates="marking_code",
        cascade="all, delete-orphan",
        lazy="noload",
    )

    __table_args__ = (
        Index("idx_productmarkingcode_status_lot", "status", "stock_lot_id"),
        Index(
            "idx_productmarkingcode_receipt_item",
            "supplier_receipt_item_id",
            "status",
        ),
    )


class ProductMarkingCodeMovement(Base):
    """Аудиторская история движения КИЗ."""

    __tablename__ = "productmarkingcodemovement"

    marking_code_id = Column(
        Integer,
        ForeignKey("productmarkingcode.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    movement_type = Column(
        SAEnum(
            MarkingMovementType,
            name="markingmovementtype",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        index=True,
    )
    autopart_id = Column(
        Integer,
        ForeignKey("autopart.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    stock_lot_id = Column(
        Integer,
        ForeignKey("stocklot.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    supplier_receipt_id = Column(
        Integer,
        ForeignKey("supplierreceipt.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    supplier_receipt_item_id = Column(
        Integer,
        ForeignKey("supplierreceiptitem.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    shipment_document_id = Column(
        Integer,
        ForeignKey("shipmentdocument.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    shipment_document_item_id = Column(
        Integer,
        ForeignKey("shipmentdocumentitem.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    shipment_allocation_id = Column(
        Integer,
        ForeignKey("shipmentdocumentitemlotallocation.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    metadata_json = Column(JSON, nullable=True)
    created_at = Column(
        DateTime(timezone=True),
        default=now_moscow,
        nullable=False,
    )

    marking_code = relationship(
        "ProductMarkingCode",
        back_populates="movements",
        lazy="joined",
    )


class StockMovement(Base):
    """История движений товара по местам хранения."""

    __tablename__ = "stockmovement"

    autopart_id = Column(
        Integer,
        ForeignKey("autopart.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    storage_location_id = Column(
        Integer,
        ForeignKey("storagelocation.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    movement_type = Column(
        SAEnum(
            MovementType,
            name="movementtype",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
    )
    quantity = Column(Integer, nullable=False)  # >0 приход, <0 уход
    qty_before = Column(Integer, nullable=True)  # остаток до движения
    qty_after = Column(Integer, nullable=True)  # остаток после
    reference_id = Column(Integer, nullable=True)  # id связанного документа
    reference_type = Column(String(50), nullable=True)
    # 'order'/'inventory'/etc
    notes = Column(Text, nullable=True)
    created_at = Column(DateTime(timezone=True), default=now_moscow, nullable=False)

    # ── Ссылка на лот (заполняется при расходе и при поступлении) ──────────
    stock_lot_id = Column(
        Integer,
        ForeignKey("stocklot.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )

    # ── Синхронизация с 1С ──────────────────────────────────────────────────
    external_id = Column(
        String(100),
        nullable=True,
        index=True,
        comment="ID записи в 1С для двусторонней синхронизации",
    )
    # operation_uid — уникальный идентификатор операции для идемпотентных
    # вызовов от 1С (один вызов = один uid, retry не создаст дубль)
    operation_uid = Column(String(64), nullable=True, unique=True, index=True)
    sync_status = Column(
        SAEnum(
            SyncStatus,
            name="syncstatus",
            create_constraint=False,  # enum already created by StockLot
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=SyncStatus.PENDING,
        index=True,
        comment="Статус синхронизации с 1С",
    )
    synced_at = Column(
        DateTime(timezone=True),
        nullable=True,
        comment="Дата и время успешной синхронизации с 1С",
    )

    autopart = relationship("AutoPart", lazy="noload")
    storage_location = relationship("StorageLocation", lazy="noload")
    stock_lot = relationship(
        "StockLot",
        back_populates="movements",
        lazy="joined",  # нужен для отдачи gtd_number в API без доп. запроса
    )


class StockDocument(Base):
    """Документ ручного оприходования или списания товара.

    Аналог «Оприходование товаров» / «Списание товаров» в 1С.
    Статус DRAFT — черновик, не влияет на остатки.
    Статус POSTED — проведён, остатки изменены,
    созданы StockMovement и StockLot.
    """

    __tablename__ = "stockdocument"

    source_production_wave_id = Column(
        Integer,
        ForeignKey("productionwave.id", ondelete="RESTRICT"),
        nullable=True,
        index=True,
    )

    doc_type = Column(
        SAEnum(
            StockDocumentType,
            name="stockdocumenttype",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        index=True,
    )
    status = Column(
        SAEnum(
            StockDocumentStatus,
            name="stockdocumentstatus",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=StockDocumentStatus.DRAFT,
    )
    document_number = Column(String(100), nullable=True, index=True)
    document_date = Column(
        DateTime(timezone=True),
        default=now_moscow,
        nullable=False,
    )
    warehouse_id = Column(
        Integer,
        ForeignKey("warehouse.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    reason = Column(
        String(255), nullable=True, comment="Причина оприходования / списания"
    )
    notes = Column(Text, nullable=True)

    # ── Синхронизация с 1С ──────────────────────────────────────────────────
    source_one_c = Column(Boolean, nullable=False, default=False, server_default="false")
    external_id = Column(
        String(100), nullable=True, index=True, comment="GUID документа в 1С"
    )
    sync_status = Column(
        SAEnum(
            SyncStatus,
            name="syncstatus",
            create_constraint=False,  # enum already created by StockLot
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=SyncStatus.PENDING,
    )

    created_at = Column(DateTime(timezone=True), default=now_moscow, nullable=False)
    posted_at = Column(DateTime(timezone=True), nullable=True)

    warehouse = relationship("Warehouse", lazy="joined")
    items = relationship(
        "StockDocumentItem",
        back_populates="document",
        cascade="all, delete-orphan",
        lazy="selectin",
    )


class StockDocumentItem(Base):
    """Строка документа ручного оприходования / списания."""

    __tablename__ = "stockdocumentitem"

    document_id = Column(
        Integer,
        ForeignKey("stockdocument.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    autopart_id = Column(
        Integer,
        ForeignKey("autopart.id", ondelete="CASCADE"),
        nullable=False,
    )
    storage_location_id = Column(
        Integer,
        ForeignKey("storagelocation.id", ondelete="SET NULL"),
        nullable=True,
    )
    quantity = Column(Integer, nullable=False)
    cost_price = Column(
        DECIMAL(12, 4),
        nullable=True,
        comment="Себестоимость единицы для ручного оприходования/корректировки",
    )

    # ГТД — заполняется при ручном оприходовании
    gtd_number = Column(String(64), nullable=True)
    country_code = Column(String(16), nullable=True)
    country_name = Column(String(120), nullable=True)

    # Ссылка на созданный лот (заполняется при проведении оприходования)
    lot_id = Column(
        Integer,
        ForeignKey("stocklot.id", ondelete="SET NULL"),
        nullable=True,
    )

    notes = Column(Text, nullable=True)

    document = relationship("StockDocument", back_populates="items", lazy="noload")
    autopart = relationship("AutoPart", lazy="joined")
    storage_location = relationship("StorageLocation", lazy="joined")
    # foreign_keys required: two FK paths exist between StockDocumentItem
    # and StockLot (lot_id here, and source_document_item_id on StockLot)
    lot = relationship(
        "StockLot",
        foreign_keys="StockDocumentItem.lot_id",
        lazy="noload",
    )


# ═══════════════════════════════════════════════════════════════════════════════
# Резервы
# ═══════════════════════════════════════════════════════════════════════════════


@unique
class ReserveStatus(StrEnum):
    ACTIVE = "active"  # товар зарезервирован
    RELEASED = "released"  # снят при отгрузке
    CANCELLED = "cancelled"  # отменён (заказ отменён)
    EXPIRED = "expired"  # истёк срок резерва


class StockReserve(Base):
    """Резервирование товара под конкретный заказ клиента.

    Связывает строку заказа с физическим остатком — пока резерв ACTIVE,
    единицы товара нельзя продать другому клиенту.

    Свободный остаток = StockByLocation.quantity − Σ(ACTIVE StockReserve.quantity)
    """

    __tablename__ = "stockreserve"

    autopart_id = Column(
        Integer,
        ForeignKey("autopart.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    storage_location_id = Column(
        Integer,
        ForeignKey("storagelocation.id", ondelete="SET NULL"),
        nullable=True,  # None = резерв без привязки к конкретной ячейке
        index=True,
    )
    quantity = Column(Integer, nullable=False)

    status = Column(
        SAEnum(
            ReserveStatus,
            name="reservestatus",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=ReserveStatus.ACTIVE,
        index=True,
    )

    # ── Источник резерва ────────────────────────────────────────────────────
    customer_order_item_id = Column(
        Integer,
        ForeignKey("customerorderitem.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    stock_order_item_id = Column(
        Integer,
        ForeignKey("stockorderitem.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )

    # ── Опциональный срок действия резерва ──────────────────────────────────
    expires_at = Column(
        DateTime(timezone=True),
        nullable=True,
        comment="Автоматически переводить в EXPIRED после этой даты",
    )
    released_at = Column(DateTime(timezone=True), nullable=True)

    notes = Column(Text, nullable=True)

    # ── Синхронизация с 1С ──────────────────────────────────────────────────
    external_id = Column(
        String(100),
        nullable=True,
        index=True,
        comment="ID записи в 1С",
    )
    sync_status = Column(
        SAEnum(
            SyncStatus,
            name="syncstatus",
            create_constraint=False,
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=SyncStatus.PENDING,
        index=True,
    )

    created_at = Column(DateTime(timezone=True), default=now_moscow, nullable=False)

    autopart = relationship("AutoPart", lazy="joined")
    storage_location = relationship("StorageLocation", lazy="joined")
    customer_order_item = relationship("CustomerOrderItem", lazy="noload")
    stock_order_item = relationship("StockOrderItem", lazy="noload")

    __table_args__ = (
        Index(
            "idx_stockreserve_active",
            "autopart_id",
            "storage_location_id",
            "status",
        ),
    )


# ═══════════════════════════════════════════════════════════════════════════════
# Накладная на отгрузку
# ═══════════════════════════════════════════════════════════════════════════════


@unique
class ShipmentDocumentStatus(StrEnum):
    DRAFT = "draft"  # черновик — остатки/резервы не затронуты
    POSTED = "posted"  # проведён — резервы сняты, движения созданы
    CANCELLED = "cancelled"  # отменён
    # Реализация, загруженная из УПД Диадока (создана вне системы, например в
    # 1С). Остатки и резервы не трогает, в 1С и ЭДО повторно не уходит: все
    # конвейеры отбирают только DRAFT/POSTED.
    IMPORTED = "imported"


class CustomerOrderPickLabel(Base):
    """One own-stock picking label, tied to a physical location and reserve."""

    __tablename__ = "customerorderpicklabel"

    stock_order_item_id = Column(
        Integer, ForeignKey("stockorderitem.id", ondelete="CASCADE"),
        nullable=False, index=True,
    )
    storage_location_id = Column(
        Integer, ForeignKey("storagelocation.id", ondelete="RESTRICT"),
        nullable=False,
    )
    reserve_id = Column(
        Integer, ForeignKey("stockreserve.id", ondelete="SET NULL"),
        nullable=True,
    )
    quantity = Column(Integer, nullable=False)
    barcode = Column(String(128), nullable=False, unique=True)
    print_count = Column(Integer, nullable=False, default=1)
    printed_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)
    printed_by_user_id = Column(
        Integer, ForeignKey("app_user.id", ondelete="SET NULL"), nullable=True,
    )
    picked_at = Column(DateTime(timezone=True), nullable=True)
    picked_by_user_id = Column(Integer, ForeignKey("app_user.id", ondelete="SET NULL"))
    cancelled_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)

    stock_order_item = relationship("StockOrderItem")
    storage_location = relationship("StorageLocation")
    reserve = relationship("StockReserve")

    __table_args__ = (
        CheckConstraint("quantity > 0", name="ck_customer_order_pick_label_qty"),
    )


class ShipmentDocument(Base):
    """Накладная на отгрузку — аналог «Реализация товаров» в 1С.

    DRAFT  → POSTED  : снимает резервы, расходует FIFO-лоты,
                       создаёт StockMovement(SHIPMENT), уменьшает остатки.
    POSTED → CANCELLED: восстанавливает остатки (обратные движения).
    """

    __tablename__ = "shipmentdocument"

    doc_number = Column(String(100), nullable=True, index=True)
    doc_date = Column(
        DateTime(timezone=True),
        default=now_moscow,
        nullable=False,
    )
    status = Column(
        SAEnum(
            ShipmentDocumentStatus,
            name="shipmentdocumentstatus",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=ShipmentDocumentStatus.DRAFT,
        index=True,
    )

    customer_id = Column(
        Integer,
        ForeignKey("customer.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    customer_order_id = Column(
        Integer,
        ForeignKey("customerorder.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    assembly_managed = Column(Boolean, nullable=False, default=False)
    warehouse_id = Column(
        Integer,
        ForeignKey("warehouse.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )

    reason = Column(String(255), nullable=True)
    notes = Column(Text, nullable=True)

    # ── Синхронизация с 1С ──────────────────────────────────────────────────
    source_one_c = Column(Boolean, nullable=False, default=False, server_default="false")
    external_id = Column(
        String(100), nullable=True, index=True, comment="GUID документа в 1С"
    )
    sync_status = Column(
        SAEnum(
            SyncStatus,
            name="syncstatus",
            create_constraint=False,
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=SyncStatus.PENDING,
        index=True,
    )

    created_at = Column(DateTime(timezone=True), default=now_moscow, nullable=False)
    posted_at = Column(DateTime(timezone=True), nullable=True)
    # Строки УПД, которые не удалось уверенно сопоставить с номенклатурой:
    # [{line, article, name, quantity, price, total, vat_rate, gtd, ...}].
    import_review = Column(JSON, nullable=True)
    # Исходящий документ Диадока, из которого создана импортная реализация.
    source_diadoc_document_id = Column(
        Integer,
        ForeignKey("diadocoutgoingdocument.id", ondelete="SET NULL"),
        nullable=True,
        unique=True,
    )
    # Когда по импортной реализации списаны остатки (проведение из Диадока).
    stock_applied_at = Column(DateTime(timezone=True), nullable=True)
    # Когда документу присвоен порядковый номер собственной серии. После
    # этого номер не меняется ни при повторном проведении, ни ответом УНФ.
    number_assigned_at = Column(DateTime(timezone=True), nullable=True)
    unf_numbering_requested = Column(Boolean, nullable=False, default=False, server_default="false")
    # Конвейер УПД: почему черновик по этой реализации не создался.
    edo_auto_error = Column(String(1000), nullable=True)
    edo_auto_checked_at = Column(DateTime(timezone=True), nullable=True)
    # УПД, отправленный клиенту без ЭДО на почту: когда, куда и кем.
    upd_emailed_at = Column(DateTime(timezone=True), nullable=True)
    upd_emailed_to = Column(String(255), nullable=True)
    upd_emailed_by_user_id = Column(
        Integer, ForeignKey("app_user.id", ondelete="SET NULL"), nullable=True
    )
    upd_email_error = Column(String(500), nullable=True)

    customer = relationship("Customer", lazy="joined")
    customer_order = relationship("CustomerOrder", lazy="noload")
    warehouse = relationship("Warehouse", lazy="joined")
    items = relationship(
        "ShipmentDocumentItem",
        back_populates="document",
        cascade="all, delete-orphan",
        lazy="selectin",
        order_by="ShipmentDocumentItem.id",
    )
    packages = relationship(
        "ShipmentPackage", back_populates="document", cascade="all, delete-orphan",
        lazy="selectin", order_by="ShipmentPackage.id",
    )


class ShipmentDocumentItem(Base):
    """Строка накладной на отгрузку."""

    __tablename__ = "shipmentdocumentitem"

    document_id = Column(
        Integer,
        ForeignKey("shipmentdocument.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    autopart_id = Column(
        Integer,
        ForeignKey("autopart.id", ondelete="CASCADE"),
        nullable=False,
    )
    customer_order_item_id = Column(
        Integer,
        ForeignKey("customerorderitem.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="Строка заказа с артикулом, который видел клиент",
    )
    assembly_pick_label_id = Column(
        Integer, ForeignKey("customerorderpicklabel.id", ondelete="SET NULL"),
        nullable=True, index=True,
    )
    cross_docking_label_id = Column(
        Integer, ForeignKey("crossdockinglabel.id", ondelete="SET NULL"),
        nullable=True, index=True,
    )
    customer_oem = Column(String(255), nullable=True)
    customer_brand = Column(String(255), nullable=True)
    customer_name = Column(String(512), nullable=True)
    storage_location_id = Column(
        Integer,
        ForeignKey("storagelocation.id", ondelete="SET NULL"),
        nullable=True,
    )
    quantity = Column(Integer, nullable=False)
    price = Column(DECIMAL(10, 2), nullable=True, comment="Цена реализации за единицу")
    vat_rate = Column(
        DECIMAL(5, 2),
        nullable=False,
        default=Decimal("22.00"),
        comment="Снимок ставки НДС на момент реализации",
    )
    cost_price = Column(
        DECIMAL(12, 4),
        nullable=True,
        comment="Снимок себестоимости за единицу на момент проведения",
    )
    cost_total = Column(
        DECIMAL(14, 2),
        nullable=True,
        comment="Суммарная себестоимость строки на момент проведения",
    )

    # ── Источник / связи ────────────────────────────────────────────────────
    reserve_id = Column(
        Integer,
        ForeignKey("stockreserve.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="Резерв, который снимается при проведении",
    )
    lot_id = Column(
        Integer,
        ForeignKey("stocklot.id", ondelete="SET NULL"),
        nullable=True,
        comment="FIFO-лот, заполняется при проведении (первый затронутый лот)",
    )
    preferred_lot_id = Column(
        Integer,
        ForeignKey("stocklot.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="Партия cross-docking, которую нужно списать без замены FIFO",
    )

    notes = Column(Text, nullable=True)

    # ── Данные из УПД Диадока (реализации со статусом imported) ─────────────
    import_article = Column(String(255), nullable=True)
    # exact — имя и артикул совпали; manual — сопоставлено вручную
    import_match = Column(String(16), nullable=True)
    import_gtd_number = Column(String(64), nullable=True)
    import_country_code = Column(String(16), nullable=True)
    import_country_name = Column(String(120), nullable=True)
    import_marking_codes = Column(JSON, nullable=True)
    import_vat_amount = Column(DECIMAL(14, 2), nullable=True)
    # Сколько из строки не удалось списать со склада (недостача при проведении
    # импортной реализации). Остаток по строке дописывается, когда товар придёт.
    shortage_quantity = Column(Integer, nullable=False, default=0, server_default="0")

    document = relationship("ShipmentDocument", back_populates="items", lazy="noload")
    autopart = relationship("AutoPart", lazy="joined")
    customer_order_item = relationship("CustomerOrderItem", lazy="joined")
    storage_location = relationship("StorageLocation", lazy="joined")
    reserve = relationship("StockReserve", lazy="noload")
    lot = relationship("StockLot", foreign_keys=[lot_id], lazy="noload")
    preferred_lot = relationship(
        "StockLot",
        foreign_keys=[preferred_lot_id],
        lazy="noload",
    )
    allocations = relationship(
        "ShipmentDocumentItemLotAllocation",
        back_populates="shipment_document_item",
        cascade="all, delete-orphan",
        lazy="selectin",
    )


class ShipmentPackage(Base):
    """A box assembled from one customer realization draft."""

    __tablename__ = "shipmentpackage"

    document_id = Column(
        Integer, ForeignKey("shipmentdocument.id", ondelete="CASCADE"),
        nullable=False, index=True,
    )
    number = Column(Integer, nullable=False)
    sealed_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)

    document = relationship("ShipmentDocument", back_populates="packages")
    items = relationship(
        "ShipmentPackageItem", back_populates="package", cascade="all, delete-orphan",
        lazy="selectin",
    )

    __table_args__ = (
        UniqueConstraint("document_id", "number", name="uq_shipment_package_number"),
    )


class ShipmentPackageItem(Base):
    __tablename__ = "shipmentpackageitem"

    package_id = Column(
        Integer, ForeignKey("shipmentpackage.id", ondelete="CASCADE"),
        nullable=False, index=True,
    )
    shipment_item_id = Column(
        Integer, ForeignKey("shipmentdocumentitem.id", ondelete="CASCADE"),
        nullable=False, index=True,
    )
    quantity = Column(Integer, nullable=False)

    package = relationship("ShipmentPackage", back_populates="items")
    shipment_item = relationship("ShipmentDocumentItem")

    __table_args__ = (
        UniqueConstraint("package_id", "shipment_item_id", name="uq_shipment_package_item"),
        CheckConstraint("quantity > 0", name="ck_shipment_package_item_qty"),
    )


class ShipmentDocumentItemLotAllocation(Base):
    """Фактическое списание строки отгрузки по конкретным FIFO-лотам."""

    __tablename__ = "shipmentdocumentitemlotallocation"

    shipment_document_item_id = Column(
        Integer,
        ForeignKey("shipmentdocumentitem.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    stock_lot_id = Column(
        Integer,
        ForeignKey("stocklot.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    stock_movement_id = Column(
        Integer,
        ForeignKey("stockmovement.id", ondelete="SET NULL"),
        nullable=True,
        unique=True,
        index=True,
    )
    provider_id = Column(
        Integer,
        ForeignKey("provider.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="Поставщик исходной партии на момент отгрузки",
    )
    quantity = Column(Integer, nullable=False)
    marking_codes = Column(
        JSON,
        nullable=True,
        comment="КИЗ/СИЗ, списанные из этой партии по строке отгрузки",
    )
    unit_cost_price = Column(
        DECIMAL(12, 4),
        nullable=True,
        comment="Себестоимость единицы из конкретной партии",
    )
    total_cost_price = Column(
        DECIMAL(14, 2),
        nullable=True,
        comment="Суммарная себестоимость списания из конкретной партии",
    )
    created_at = Column(
        DateTime(timezone=True),
        default=now_moscow,
        nullable=False,
    )

    shipment_document_item = relationship(
        "ShipmentDocumentItem",
        back_populates="allocations",
        lazy="noload",
    )
    stock_lot = relationship("StockLot", lazy="joined")
    stock_movement = relationship("StockMovement", lazy="joined")
    provider = relationship("Provider", lazy="joined")

    __table_args__ = (
        Index(
            "idx_shipment_item_lot_alloc_report",
            "provider_id",
            "shipment_document_item_id",
            "stock_lot_id",
        ),
    )


# ═══════════════════════════════════════════════════════════════════════════════
# Возвраты
# ═══════════════════════════════════════════════════════════════════════════════


@unique
class ReturnDocumentStatus(StrEnum):
    CREATED = "created"
    APPROVED = "approved"
    SHIPPED = "shipped"
    CONFIRMED = "confirmed"
    REJECTED = "rejected"


class ReturnFromCustomer(Base):
    """Возврат товара от клиента.

    CREATED  -> APPROVED  : согласован, но склад не трогаем
    APPROVED -> SHIPPED   : клиент отправил товар обратно
    SHIPPED  -> CONFIRMED : товар физически принят на склад, создаются лоты
    *        -> REJECTED  : возврат отклонён до приёмки
    """

    __tablename__ = "returnfromcustomer"

    source_one_c = Column(Boolean, nullable=False, default=False, server_default="false")
    doc_number = Column(String(100), nullable=True, index=True)
    doc_date = Column(
        DateTime(timezone=True),
        default=now_moscow,
        nullable=False,
    )
    status = Column(
        SAEnum(
            ReturnDocumentStatus,
            name="returndocumentstatus",
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=ReturnDocumentStatus.CREATED,
        index=True,
    )
    customer_id = Column(
        Integer,
        ForeignKey("customer.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    shipment_document_id = Column(
        Integer,
        ForeignKey("shipmentdocument.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    source_diadoc_outgoing_document_id = Column(
        Integer,
        ForeignKey("diadocoutgoingdocument.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="Наша исходящая УПД, которую корректирует возврат",
    )
    source_kind = Column(String(64), nullable=True, index=True)
    external_document_number = Column(String(120), nullable=True, index=True)
    external_document_date = Column(Date, nullable=True, index=True)
    source_document_number = Column(String(120), nullable=True, index=True)
    source_document_date = Column(Date, nullable=True, index=True)
    source_file_name = Column(String(512), nullable=True)
    source_file_sha256 = Column(String(64), nullable=True, unique=True, index=True)
    warehouse_id = Column(
        Integer,
        ForeignKey("warehouse.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    created_by_user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
    )
    diadoc_outgoing_document_id = Column(
        Integer,
        ForeignKey("diadocoutgoingdocument.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    reason = Column(String(255), nullable=True)
    notes = Column(Text, nullable=True)
    external_id = Column(
        String(100),
        nullable=True,
        index=True,
        comment="GUID документа возврата в 1С",
    )
    sync_status = Column(
        SAEnum(
            SyncStatus,
            name="syncstatus",
            create_constraint=False,
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=SyncStatus.PENDING,
        index=True,
    )
    created_at = Column(DateTime(timezone=True), default=now_moscow, nullable=False)
    approved_at = Column(DateTime(timezone=True), nullable=True)
    shipped_at = Column(DateTime(timezone=True), nullable=True)
    confirmed_at = Column(DateTime(timezone=True), nullable=True)
    rejected_at = Column(DateTime(timezone=True), nullable=True)

    customer = relationship("Customer", lazy="joined")
    shipment_document = relationship("ShipmentDocument", lazy="joined")
    warehouse = relationship("Warehouse", lazy="joined")
    created_by_user = relationship("User", foreign_keys=[created_by_user_id])
    diadoc_outgoing_document = relationship(
        "DiadocOutgoingDocument",
        foreign_keys=[diadoc_outgoing_document_id],
        lazy="joined",
    )
    source_diadoc_outgoing_document = relationship(
        "DiadocOutgoingDocument",
        foreign_keys=[source_diadoc_outgoing_document_id],
        lazy="joined",
    )
    items = relationship(
        "ReturnItem",
        back_populates="return_from_customer",
        cascade="all, delete-orphan",
        lazy="selectin",
        foreign_keys="ReturnItem.return_from_customer_id",
    )


class ReturnToSupplier(Base):
    """Возврат товара поставщику.

    CREATED  -> APPROVED : согласован
    APPROVED -> SHIPPED  : товар физически уехал, склад уменьшается
    SHIPPED  -> CONFIRMED: поставщик подтвердил получение
    CREATED/APPROVED -> REJECTED : возврат отклонён до отгрузки
    """

    __tablename__ = "returntosupplier"

    source_one_c = Column(Boolean, nullable=False, default=False, server_default="false")
    doc_number = Column(String(100), nullable=True, index=True)
    doc_date = Column(
        DateTime(timezone=True),
        default=now_moscow,
        nullable=False,
    )
    status = Column(
        SAEnum(
            ReturnDocumentStatus,
            name="returndocumentstatus",
            create_constraint=False,
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=ReturnDocumentStatus.CREATED,
        index=True,
    )
    provider_id = Column(
        Integer,
        ForeignKey("provider.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    supplier_receipt_id = Column(
        Integer,
        ForeignKey("supplierreceipt.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    warehouse_id = Column(
        Integer,
        ForeignKey("warehouse.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    created_by_user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
    )
    diadoc_outgoing_document_id = Column(
        Integer,
        ForeignKey("diadocoutgoingdocument.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    diadoc_incoming_document_id = Column(
        Integer,
        ForeignKey("diadocincomingdocument.id", ondelete="SET NULL"),
        nullable=True,
        unique=True,
        index=True,
    )
    supplier_receipt_correction_id = Column(
        Integer,
        ForeignKey("supplierreceiptcorrection.id", ondelete="SET NULL"),
        nullable=True,
        unique=True,
        index=True,
    )
    diadoc_status = Column(String(32), nullable=True, index=True)
    diadoc_status_updated_at = Column(DateTime(timezone=True), nullable=True)
    reason = Column(String(255), nullable=True)
    notes = Column(Text, nullable=True)
    external_id = Column(
        String(100),
        nullable=True,
        index=True,
        comment="GUID документа возврата в 1С",
    )
    sync_status = Column(
        SAEnum(
            SyncStatus,
            name="syncstatus",
            create_constraint=False,
            values_callable=lambda enum: [item.value for item in enum],
        ),
        nullable=False,
        default=SyncStatus.PENDING,
        index=True,
    )
    created_at = Column(DateTime(timezone=True), default=now_moscow, nullable=False)
    approved_at = Column(DateTime(timezone=True), nullable=True)
    shipped_at = Column(DateTime(timezone=True), nullable=True)
    confirmed_at = Column(DateTime(timezone=True), nullable=True)
    rejected_at = Column(DateTime(timezone=True), nullable=True)

    provider = relationship("Provider", lazy="joined")
    supplier_receipt = relationship("SupplierReceipt", lazy="joined")
    warehouse = relationship("Warehouse", lazy="joined")
    created_by_user = relationship("User", foreign_keys=[created_by_user_id])
    diadoc_outgoing_document = relationship(
        "DiadocOutgoingDocument",
        lazy="joined",
    )
    diadoc_incoming_document = relationship(
        "DiadocIncomingDocument",
        lazy="joined",
    )
    supplier_receipt_correction = relationship(
        "SupplierReceiptCorrection",
        lazy="joined",
    )
    items = relationship(
        "ReturnItem",
        back_populates="return_to_supplier",
        cascade="all, delete-orphan",
        lazy="selectin",
        foreign_keys="ReturnItem.return_to_supplier_id",
    )


class ReturnItem(Base):
    """Строка возврата.

    Одна и та же таблица используется и для возврата от клиента, и для
    возврата поставщику. Поле lot_id:
      - для возврата от клиента: лот, созданный при подтверждении
      - для возврата поставщику: первый лот, списанный при отгрузке
    """

    __tablename__ = "returnitem"

    return_from_customer_id = Column(
        Integer,
        ForeignKey("returnfromcustomer.id", ondelete="CASCADE"),
        nullable=True,
        index=True,
    )
    return_to_supplier_id = Column(
        Integer,
        ForeignKey("returntosupplier.id", ondelete="CASCADE"),
        nullable=True,
        index=True,
    )
    shipment_item_id = Column(
        Integer,
        ForeignKey("shipmentdocumentitem.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    supplier_receipt_item_id = Column(
        Integer,
        ForeignKey("supplierreceiptitem.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    customer_order_item_id = Column(
        Integer,
        ForeignKey("customerorderitem.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    supplier_order_item_id = Column(
        Integer,
        ForeignKey("supplierorderitem.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    order_item_id = Column(
        Integer,
        ForeignKey("orderitem.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    autopart_id = Column(
        Integer,
        ForeignKey("autopart.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    storage_location_id = Column(
        Integer,
        ForeignKey("storagelocation.id", ondelete="SET NULL"),
        nullable=True,
    )
    lot_id = Column(
        Integer,
        ForeignKey("stocklot.id", ondelete="SET NULL"),
        nullable=True,
    )
    marking_codes = Column(JSON, nullable=True)
    quantity = Column(Integer, nullable=False)
    price = Column(DECIMAL(10, 2), nullable=True)
    vat_rate = Column(
        DECIMAL(5, 2),
        nullable=False,
        default=Decimal("22.00"),
        comment="Снимок ставки НДС исходной реализации",
    )
    price_includes_vat = Column(Boolean, nullable=False, default=True)
    gtd_number = Column(String(64), nullable=True)
    country_code = Column(String(16), nullable=True)
    country_name = Column(String(120), nullable=True)
    oem_number = Column(String(120), nullable=True, index=True)
    brand_name = Column(String(120), nullable=True)
    autopart_name = Column(String(512), nullable=True)
    notes = Column(Text, nullable=True)

    return_from_customer = relationship(
        "ReturnFromCustomer",
        back_populates="items",
        foreign_keys=[return_from_customer_id],
        lazy="noload",
    )
    return_to_supplier = relationship(
        "ReturnToSupplier",
        back_populates="items",
        foreign_keys=[return_to_supplier_id],
        lazy="noload",
    )
    shipment_item = relationship("ShipmentDocumentItem", lazy="joined")
    supplier_receipt_item = relationship("SupplierReceiptItem", lazy="joined")
    customer_order_item = relationship("CustomerOrderItem", lazy="noload")
    supplier_order_item = relationship("SupplierOrderItem", lazy="noload")
    order_item = relationship("OrderItem", lazy="noload")
    autopart = relationship("AutoPart", lazy="joined")
    storage_location = relationship("StorageLocation", lazy="joined")
    lot = relationship("StockLot", lazy="noload")


class AdHocLabelPrintEvent(Base):
    """Кто и когда печатал этикетку товара или бирку места хранения.

    Товарные этикетки и бирки мест хранения не хранятся в базе как
    отдельные объекты — их собирают на лету из поиска по номенклатуре
    или из имени места. У этикеток волны сборки и кросс-докинга есть
    печатная история (print_count, print_events), а у этих двух видов
    её не было вовсе: если этикетка отклеилась или принтер зажевал
    бумагу, никакого следа не оставалось. Здесь — одна запись на
    каждое нажатие «Печать», без привязки к конкретной физической
    этикетке.
    """

    __tablename__ = "adhoclabelprintevent"

    kind = Column(String(20), nullable=False, index=True)  # product | location
    autopart_id = Column(
        Integer,
        ForeignKey("autopart.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    storage_location_id = Column(
        Integer,
        ForeignKey("storagelocation.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    # Снимок того, что было напечатано: бренд/артикул/штрихкод/копии на
    # каждую позицию. Не ссылка на текущее состояние карточки — она
    # могла измениться после печати.
    items = Column(JSON, nullable=False, default=list)
    total_labels = Column(Integer, nullable=False, default=0)
    printed_by_user_id = Column(
        Integer,
        ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True,
    )
    printed_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)

    autopart = relationship("AutoPart", lazy="joined")
    storage_location = relationship("StorageLocation", lazy="joined")
    printed_by_user = relationship("User", lazy="joined")

    __table_args__ = (
        CheckConstraint(
            "kind IN ('product', 'location')",
            name="ck_adhoc_label_print_event_kind",
        ),
    )


class ReceiptScanCount(Base):
    """Сколько реально принято и разложено по строке поступления (по сканам)."""

    __tablename__ = "receiptscancount"

    receipt_item_id = Column(
        Integer, ForeignKey("supplierreceiptitem.id", ondelete="CASCADE"),
        nullable=False, unique=True,
    )
    accepted_qty = Column(Integer, nullable=False, default=0)
    placed_qty = Column(Integer, nullable=False, default=0)
    updated_at = Column(
        DateTime(timezone=True), nullable=False, default=now_moscow,
        onupdate=now_moscow,
    )

    __table_args__ = (
        CheckConstraint("accepted_qty >= 0", name="ck_receipt_scan_accepted"),
        CheckConstraint("placed_qty >= 0", name="ck_receipt_scan_placed"),
    )


class DocumentNumbering(Base):
    """Серия собственных порядковых номеров документов (одна на вид и год)."""

    __tablename__ = "documentnumbering"

    kind = Column(String(40), nullable=False, unique=True)
    enabled = Column(Boolean, nullable=False, default=False)
    prefix = Column(String(8), nullable=False, default="")
    digits = Column(Integer, nullable=False, default=6)
    year = Column(Integer, nullable=False)
    last_value = Column(Integer, nullable=False, default=0)


class ShipmentMarkingScan(Base):
    """Код маркировки, отсканированный при сборке отгрузки.

    В УПД покупателю должен уйти код именно той штуки, что лежит в посылке,
    поэтому отсканированный код закрепляется за строкой отгрузки.
    """

    __tablename__ = "shipmentmarkingscan"

    shipment_document_id = Column(
        Integer, ForeignKey("shipmentdocument.id", ondelete="CASCADE"),
        nullable=False, index=True,
    )
    shipment_document_item_id = Column(
        Integer, ForeignKey("shipmentdocumentitem.id", ondelete="CASCADE"),
        nullable=False,
    )
    marking_code_id = Column(
        Integer, ForeignKey("productmarkingcode.id", ondelete="CASCADE"),
        nullable=False, index=True,
    )
    code = Column(String(255), nullable=False)
    scanned_at = Column(
        DateTime(timezone=True), nullable=False, default=now_moscow
    )
    scanned_by_user_id = Column(
        Integer, ForeignKey("app_user.id", ondelete="SET NULL"), nullable=True,
    )

    __table_args__ = (
        UniqueConstraint(
            "shipment_document_id", "marking_code_id",
            name="uq_shipment_marking_scan",
        ),
    )


class ReceiptMarkingScan(Base):
    """Код маркировки, отсканированный при пересчёте поступления.

    ``receipt_item_id`` заполнен, если код есть в документе поставщика
    (статус «подтверждён»); у лишнего кода строки нет.
    """

    __tablename__ = "receiptmarkingscan"

    receipt_id = Column(
        Integer, ForeignKey("supplierreceipt.id", ondelete="CASCADE"),
        nullable=False, index=True,
    )
    receipt_item_id = Column(
        Integer, ForeignKey("supplierreceiptitem.id", ondelete="SET NULL"),
        nullable=True,
    )
    autopart_id = Column(Integer, ForeignKey("autopart.id"), nullable=True)
    code = Column(String(255), nullable=False)
    full_code = Column(Text, nullable=True)
    scanned_at = Column(
        DateTime(timezone=True), nullable=False, default=now_moscow
    )
    scanned_by_user_id = Column(
        Integer, ForeignKey("app_user.id", ondelete="SET NULL"), nullable=True,
    )

    __table_args__ = (
        UniqueConstraint("receipt_id", "code", name="uq_receipt_marking_scan"),
    )

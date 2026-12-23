"""Pydantic schemas for Inventory and StockMovement."""

from datetime import date, datetime
from decimal import Decimal
from typing import List, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, condecimal

from dz_fastapi.models.inventory import (
    InventoryScopeType,
    InventoryStatus,
    LotSourceType,
    MovementType,
    ProductionWaveLabelStatus,
    ProductionWaveSource,
    ProductionWaveStatus,
    ReserveStatus,
    ReturnDocumentStatus,
    ShipmentDocumentStatus,
    StockDocumentStatus,
    StockDocumentType,
    StockLotRole,
    StockLotRoleSource,
    SyncStatus,
)

PriceDecimal = condecimal(max_digits=10, decimal_places=2, ge=0)
CostPriceDecimal = condecimal(max_digits=12, decimal_places=4, ge=0)


class WarehouseBase(BaseModel):
    name: str = Field(..., min_length=1, max_length=120)
    comment: Optional[str] = None
    is_active: bool = True


class WarehouseCreate(WarehouseBase):
    pass


class WarehouseUpdate(BaseModel):
    name: Optional[str] = Field(default=None, min_length=1, max_length=120)
    comment: Optional[str] = None
    is_active: Optional[bool] = None


class WarehouseOut(WarehouseBase):
    id: int
    locations_count: int = 0

    model_config = ConfigDict(from_attributes=True)


# ─── StockByLocation ────────────────────────────────────────────────────────


class StockByLocationOut(BaseModel):
    id: int
    autopart_id: int
    storage_location_id: int
    quantity: int  # физический остаток
    reserved: int = 0  # зарезервировано (сумма ACTIVE резервов)
    available: int = 0  # свободный остаток = quantity − reserved
    updated_at: Optional[datetime] = None
    # denormalised
    autopart_oem: Optional[str] = None
    autopart_name: Optional[str] = None
    autopart_brand: Optional[str] = None
    storage_location_name: Optional[str] = None

    model_config = ConfigDict(from_attributes=True)


class StockByLocationUpsert(BaseModel):
    """Set (or create) stock for one autopart in one location."""

    autopart_id: int
    storage_location_id: int
    quantity: int = Field(..., ge=0)


# ─── InventorySession ────────────────────────────────────────────────────────


class InventorySessionCreate(BaseModel):
    name: str = Field(..., max_length=200)
    scope_type: InventoryScopeType = InventoryScopeType.FULL
    scope_value: Optional[str] = Field(None, max_length=100)
    notes: Optional[str] = None


class InventorySessionUpdate(BaseModel):
    name: Optional[str] = Field(None, max_length=200)
    notes: Optional[str] = None


# ─── InventoryItem ───────────────────────────────────────────────────────────


class InventoryItemCountUpdate(BaseModel):
    actual_qty: int = Field(..., ge=0)


class InventoryScanCount(BaseModel):
    autopart_id: int
    storage_location_id: int
    quantity: int = Field(..., ge=0)
    mode: Literal["set", "add"] = "set"


class InventoryItemOut(BaseModel):
    id: int
    session_id: int
    autopart_id: int
    storage_location_id: int
    expected_qty: int
    actual_qty: Optional[int] = None
    discrepancy: Optional[int] = None
    counted_at: Optional[datetime] = None

    # Denormalised for convenience
    autopart_oem: Optional[str] = None
    autopart_name: Optional[str] = None
    autopart_brand: Optional[str] = None
    storage_location_name: Optional[str] = None

    model_config = ConfigDict(from_attributes=True)


class InventorySessionOut(BaseModel):
    id: int
    name: str
    started_at: datetime
    finished_at: Optional[datetime] = None
    status: InventoryStatus
    scope_type: InventoryScopeType
    scope_value: Optional[str] = None
    notes: Optional[str] = None
    items: List[InventoryItemOut] = Field(default_factory=list)

    model_config = ConfigDict(from_attributes=True)


class InventorySessionListItem(BaseModel):
    """Lightweight session row for list views."""

    id: int
    name: str
    started_at: datetime
    finished_at: Optional[datetime] = None
    status: InventoryStatus
    scope_type: InventoryScopeType
    scope_value: Optional[str] = None
    item_count: int = 0
    counted_count: int = 0

    model_config = ConfigDict(from_attributes=True)


# ─── StockLot ────────────────────────────────────────────────────────────────


class StockLotOut(BaseModel):
    id: int
    autopart_id: int
    storage_location_id: Optional[int] = None
    storage_location_name: Optional[str] = None
    autopart_oem: Optional[str] = None
    autopart_name: Optional[str] = None
    autopart_brand: Optional[str] = None
    source_type: LotSourceType
    inventory_role: StockLotRole
    role_source: StockLotRoleSource
    role_rule_reference: Optional[str] = None
    role_changed_by_user_id: Optional[int] = None
    role_changed_by_name: Optional[str] = None
    role_changed_at: datetime
    role_change_reason: Optional[str] = None
    gtd_number: Optional[str] = None
    country_code: Optional[str] = None
    country_name: Optional[str] = None
    initial_quantity: int
    remaining_quantity: int
    cost_price: Optional[Decimal] = None
    marking_codes: Optional[List[str]] = None
    source_receipt_id: Optional[int] = None
    source_receipt_item_id: Optional[int] = None
    source_document_item_id: Optional[int] = None
    external_id: Optional[str] = None
    sync_status: SyncStatus
    received_at: datetime
    created_at: datetime

    model_config = ConfigDict(from_attributes=True)


class StockLotRoleUpdate(BaseModel):
    inventory_role: StockLotRole
    reason: str = Field(..., min_length=3, max_length=1000)
    rule_reference: Optional[str] = Field(default=None, max_length=255)


class StockLotRoleChangeOut(BaseModel):
    id: int
    stock_lot_id: int
    old_role: Optional[StockLotRole] = None
    new_role: StockLotRole
    source: StockLotRoleSource
    rule_reference: Optional[str] = None
    reason: Optional[str] = None
    changed_by_user_id: Optional[int] = None
    changed_by_name: Optional[str] = None
    changed_at: datetime

    model_config = ConfigDict(from_attributes=True)


# ─── DragonZap production groups ────────────────────────────────────────────


class DragonzapProductionGroupUpdate(BaseModel):
    is_active: Optional[bool] = None
    packaging_cost: Optional[CostPriceDecimal] = None
    packaging_description: Optional[str] = Field(default=None, max_length=255)
    notes: Optional[str] = Field(default=None, max_length=2000)


class DragonzapProductionMaterialUpdate(BaseModel):
    priority: int = Field(default=100, ge=1, le=10000)
    is_allowed: bool = True
    reason: Optional[str] = Field(default=None, max_length=1000)


class DragonzapProductionMaterialOut(BaseModel):
    autopart_id: int
    brand: str
    oem_number: str
    name: Optional[str] = None
    priority: int
    is_allowed: bool
    reason: Optional[str] = None
    available_material_quantity: int = 0
    active_lots_count: int = 0
    has_override: bool = False
    updated_by_user_id: Optional[int] = None
    updated_by_name: Optional[str] = None
    updated_at: Optional[datetime] = None


class DragonzapProductionGroupOut(BaseModel):
    id: int
    finished_autopart_id: int
    finished_brand: str
    finished_oem_number: str
    finished_name: Optional[str] = None
    is_active: bool
    packaging_cost: Decimal
    packaging_description: Optional[str] = None
    notes: Optional[str] = None
    candidates_count: int = 0
    allowed_candidates_count: int = 0
    available_material_quantity: int = 0
    graph_truncated: bool = False
    materials: List[DragonzapProductionMaterialOut] = Field(default_factory=list)
    updated_by_user_id: Optional[int] = None
    updated_by_name: Optional[str] = None
    created_at: datetime
    updated_at: datetime


class DragonzapProductionGroupListOut(BaseModel):
    items: List[DragonzapProductionGroupOut]
    total: int
    synced_groups: int = 0


class DragonzapProductionGroupSyncOut(BaseModel):
    created: int
    total: int


# ─── DragonZap production waves ─────────────────────────────────────────────


class ProductionWaveEligibleRowOut(BaseModel):
    stock_order_item_id: int
    stock_order_id: int
    customer_order_item_id: int
    customer_order_id: int
    customer_id: int
    customer_name: str
    order_number: Optional[str] = None
    order_date: Optional[date] = None
    requested_brand: str
    requested_oem: str
    requested_name: Optional[str] = None
    quantity: int
    production_group_id: int
    finished_autopart_id: int
    finished_brand: str
    finished_oem_number: str
    finished_name: str


class ProductionWaveEligibleListOut(BaseModel):
    items: List[ProductionWaveEligibleRowOut]
    total: int


class ProductionWaveCreate(BaseModel):
    stock_order_item_ids: List[int] = Field(..., min_length=1)
    warehouse_id: Optional[int] = None
    cutoff_at: Optional[datetime] = None
    notes: Optional[str] = None


class ProductionWaveDemandOut(BaseModel):
    id: int
    stock_order_item_id: int
    customer_order_item_id: int
    customer_order_id: Optional[int] = None
    customer_id: Optional[int] = None
    customer_name: Optional[str] = None
    order_number: Optional[str] = None
    order_date: Optional[date] = None
    requested_brand: str
    requested_oem: str
    requested_name: Optional[str] = None
    quantity: int


class ProductionWaveAllocationOut(BaseModel):
    id: int
    material_autopart_id: int
    material_brand: Optional[str] = None
    material_oem_number: str
    material_name: str
    stock_lot_id: int
    storage_location_id: int
    storage_location_name: Optional[str] = None
    output_stock_lot_id: Optional[int] = None
    planned_quantity: int
    consumed_quantity: int
    unit_material_cost: Optional[Decimal] = None
    total_material_cost: Decimal
    gtd_number: Optional[str] = None
    country_code: Optional[str] = None
    country_name: Optional[str] = None
    marking_codes_count: int = 0


class ProductionWaveItemOut(BaseModel):
    id: int
    production_group_id: int
    finished_autopart_id: int
    finished_brand: Optional[str] = None
    finished_oem_number: str
    finished_name: str
    planned_quantity: int
    produced_quantity: int
    shortage_quantity: int
    planning_error: Optional[str] = None
    material_cost: Decimal
    packaging_cost: Decimal
    total_cost: Decimal
    unit_cost: Optional[Decimal] = None
    demands: List[ProductionWaveDemandOut] = Field(default_factory=list)
    allocations: List[ProductionWaveAllocationOut] = Field(default_factory=list)


class ProductionWaveOut(BaseModel):
    id: int
    number: Optional[str] = None
    warehouse_id: int
    warehouse_name: Optional[str] = None
    status: ProductionWaveStatus
    source: ProductionWaveSource
    cutoff_at: Optional[datetime] = None
    notes: Optional[str] = None
    error_message: Optional[str] = None
    total_planned_quantity: int
    total_produced_quantity: int
    total_material_cost: Decimal
    total_packaging_cost: Decimal
    total_finished_cost: Decimal
    created_by_name: Optional[str] = None
    planned_by_name: Optional[str] = None
    started_by_name: Optional[str] = None
    completed_by_name: Optional[str] = None
    cancelled_by_name: Optional[str] = None
    created_at: datetime
    planned_at: Optional[datetime] = None
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    cancelled_at: Optional[datetime] = None
    external_id: Optional[str] = None
    sync_status: SyncStatus
    items: List[ProductionWaveItemOut] = Field(default_factory=list)


class ProductionWaveListOut(BaseModel):
    items: List[ProductionWaveOut]
    total: int


class ProductionWaveLabelPrintEventOut(BaseModel):
    id: int
    print_number: int
    printed_at: datetime
    printed_by_name: Optional[str] = None
    reason: Optional[str] = None


class ProductionWaveLabelOut(BaseModel):
    id: int
    wave_id: int
    wave_item_id: int
    wave_demand_id: int
    sequence_number: int
    total_labels: int
    quantity: int
    requested_brand: str
    requested_oem: str
    requested_name: Optional[str] = None
    customer_name: Optional[str] = None
    order_number: Optional[str] = None
    order_date: Optional[date] = None
    barcode: str
    status: ProductionWaveLabelStatus
    print_count: int
    last_printed_at: Optional[datetime] = None
    last_printed_by_name: Optional[str] = None
    last_print_reason: Optional[str] = None
    created_at: datetime
    print_history: List[ProductionWaveLabelPrintEventOut] = Field(default_factory=list)


class ProductionWaveLabelPrintRequest(BaseModel):
    label_ids: List[int] = Field(default_factory=list)
    reason: Optional[str] = Field(default=None, max_length=500)


# ─── AdHocLabelPrintEvent ───────────────────────────────────────────────────
# Журнал печати для товарных этикеток и бирок мест хранения — этих
# этикеток нет в базе как объектов, они собираются на лету, поэтому
# журнал не привязывается к конкретной этикетке, а фиксирует само
# действие печати.


class AdHocLabelPrintItem(BaseModel):
    """Снимок одной напечатанной этикетки внутри события."""

    brand_name: Optional[str] = None
    oem_number: Optional[str] = None
    name: Optional[str] = None
    barcode: Optional[str] = None
    copies: int = Field(default=1, ge=1)


class AdHocLabelPrintRequest(BaseModel):
    autopart_id: Optional[int] = None
    storage_location_id: Optional[int] = None
    items: List[AdHocLabelPrintItem] = Field(default_factory=list)


class AdHocLabelPrintEventOut(BaseModel):
    id: int
    kind: str
    autopart_id: Optional[int] = None
    storage_location_id: Optional[int] = None
    items: List[AdHocLabelPrintItem]
    total_labels: int
    printed_by_name: Optional[str] = None
    printed_at: datetime

    model_config = ConfigDict(from_attributes=True)


# ─── StockMovement ───────────────────────────────────────────────────────────


class StockMovementOut(BaseModel):
    id: int
    autopart_id: int
    storage_location_id: Optional[int] = None
    movement_type: MovementType
    quantity: int
    qty_before: Optional[int] = None
    qty_after: Optional[int] = None
    reference_id: Optional[int] = None
    reference_type: Optional[str] = None
    notes: Optional[str] = None
    created_at: datetime
    stock_lot_id: Optional[int] = None
    # Денормализованные поля из лота — отдаются клиенту без доп. запроса
    gtd_number: Optional[str] = None
    lot_source_type: Optional[LotSourceType] = None

    # Синхронизация с 1С
    external_id: Optional[str] = None
    operation_uid: Optional[str] = None
    sync_status: SyncStatus = SyncStatus.PENDING
    synced_at: Optional[datetime] = None

    # Денормализованные поля из связанных объектов
    autopart_oem: Optional[str] = None
    autopart_name: Optional[str] = None
    autopart_brand: Optional[str] = None
    storage_location_name: Optional[str] = None

    model_config = ConfigDict(from_attributes=True)


class StockMovementCreate(BaseModel):
    autopart_id: int
    storage_location_id: Optional[int] = None
    movement_type: MovementType
    quantity: int
    notes: Optional[str] = None
    operation_uid: Optional[str] = None
    external_id: Optional[str] = Field(
        None,
        max_length=100,
        description="ID документа в 1С (если движение создаётся из 1С)",
    )


# ─── 1С sync schemas ─────────────────────────────────────────────────────────


class MovementSyncUpdate(BaseModel):
    """Обновление статуса синхронизации одного движения (вызов из 1С)."""

    external_id: Optional[str] = Field(
        None,
        max_length=100,
        description="ID записи в 1С",
    )
    sync_status: SyncStatus
    sync_error: Optional[str] = Field(
        None,
        max_length=500,
        description="Текст ошибки при sync_status=error",
    )


class MovementBulkSyncItem(BaseModel):
    """Один элемент пакетного обновления статуса."""

    id: int
    external_id: Optional[str] = Field(None, max_length=100)
    sync_status: SyncStatus
    sync_error: Optional[str] = Field(None, max_length=500)


class MovementBulkSyncRequest(BaseModel):
    """Пакетное подтверждение синхронизации из 1С."""

    items: List[MovementBulkSyncItem] = Field(
        ...,
        min_length=1,
        description="Список движений с их новыми статусами",
    )


class MovementBulkSyncResult(BaseModel):
    """Результат пакетного обновления."""

    updated: int
    not_found: List[int] = Field(default_factory=list)


class MovementsExportOut(BaseModel):
    """Ответ на экспорт движений для 1С."""

    total: int
    items: List[StockMovementOut]


# ─── Transfer ────────────────────────────────────────────────────────────────


class TransferRequest(BaseModel):
    autopart_id: int
    from_location_id: int
    to_location_id: int
    quantity: int = Field(
        ...,
        gt=0,
        description="Количество единиц для перемещения",
    )
    notes: Optional[str] = None


class TransferResult(BaseModel):
    autopart_id: int
    from_location_id: int
    to_location_id: int
    movement_out_id: Optional[int] = None
    movement_in_id: Optional[int] = None


# ─── StockDocument ───────────────────────────────────────────────────────────


class StockDocumentItemCreate(BaseModel):
    autopart_id: int
    storage_location_id: Optional[int] = None
    quantity: int = Field(..., gt=0)
    cost_price: Optional[CostPriceDecimal] = None
    gtd_number: Optional[str] = Field(None, max_length=64)
    country_code: Optional[str] = Field(None, max_length=16)
    country_name: Optional[str] = Field(None, max_length=120)
    notes: Optional[str] = None


class StockDocumentItemUpdate(BaseModel):
    autopart_id: Optional[int] = None
    storage_location_id: Optional[int] = None
    quantity: Optional[int] = Field(None, gt=0)
    cost_price: Optional[CostPriceDecimal] = None
    gtd_number: Optional[str] = Field(None, max_length=64)
    country_code: Optional[str] = Field(None, max_length=16)
    country_name: Optional[str] = Field(None, max_length=120)
    notes: Optional[str] = None


class StockDocumentItemOut(BaseModel):
    id: int
    document_id: int
    autopart_id: int
    storage_location_id: Optional[int] = None
    quantity: int
    cost_price: Optional[Decimal] = None
    gtd_number: Optional[str] = None
    country_code: Optional[str] = None
    country_name: Optional[str] = None
    lot_id: Optional[int] = None
    notes: Optional[str] = None
    # Денормализованные
    autopart_oem: Optional[str] = None
    autopart_name: Optional[str] = None
    autopart_brand: Optional[str] = None
    storage_location_name: Optional[str] = None

    model_config = ConfigDict(from_attributes=True)


class StockDocumentCreate(BaseModel):
    doc_type: StockDocumentType
    document_number: Optional[str] = Field(None, max_length=100)
    document_date: Optional[datetime] = None
    warehouse_id: Optional[int] = None
    reason: Optional[str] = Field(None, max_length=255)
    notes: Optional[str] = None
    external_id: Optional[str] = Field(None, max_length=100)
    items: List[StockDocumentItemCreate] = Field(default_factory=list)


class StockDocumentUpdate(BaseModel):
    document_number: Optional[str] = Field(None, max_length=100)
    document_date: Optional[datetime] = None
    warehouse_id: Optional[int] = None
    reason: Optional[str] = Field(None, max_length=255)
    notes: Optional[str] = None
    external_id: Optional[str] = Field(None, max_length=100)


class StockDocumentOut(BaseModel):
    id: int
    doc_type: StockDocumentType
    status: StockDocumentStatus
    document_number: Optional[str] = None
    document_date: datetime
    warehouse_id: Optional[int] = None
    warehouse_name: Optional[str] = None
    reason: Optional[str] = None
    notes: Optional[str] = None
    external_id: Optional[str] = None
    sync_status: SyncStatus
    created_at: datetime
    posted_at: Optional[datetime] = None
    items: List[StockDocumentItemOut] = Field(default_factory=list)

    model_config = ConfigDict(from_attributes=True)


class StockDocumentListItem(BaseModel):
    """Облегчённая строка для списка документов."""

    id: int
    doc_type: StockDocumentType
    status: StockDocumentStatus
    document_number: Optional[str] = None
    document_date: datetime
    warehouse_id: Optional[int] = None
    warehouse_name: Optional[str] = None
    reason: Optional[str] = None
    item_count: int = 0
    external_id: Optional[str] = None
    sync_status: Optional[SyncStatus] = None
    created_at: datetime
    posted_at: Optional[datetime] = None

    model_config = ConfigDict(from_attributes=True)


# ─── StorageLocation with autopart count ────────────────────────────────────


class StorageAutoPartItem(BaseModel):
    """Autopart info as stored in a specific location."""

    autopart_id: int
    oem_number: str
    name: str
    brand_name: str
    stock_quantity: int = 0

    model_config = ConfigDict(from_attributes=True)


# ─── Backfill ────────────────────────────────────────────────────────────────


class BackfillResult(BaseModel):
    """Результат backfill-операции opening_balance лотов."""

    lots_created: int
    locations_processed: int
    autoparts_skipped: int  # уже имели лоты — пропущены


# ─── StockReserve ─────────────────────────────────────────────────────────────


class StockReserveCreate(BaseModel):
    autopart_id: int
    quantity: int = Field(..., gt=0)
    storage_location_id: Optional[int] = Field(
        None,
        description="Конкретная ячейка; None = резерв по всему складу",
    )
    customer_order_item_id: Optional[int] = None
    stock_order_item_id: Optional[int] = None
    expires_at: Optional[datetime] = None
    notes: Optional[str] = None
    external_id: Optional[str] = Field(None, max_length=100)


class StockReserveOut(BaseModel):
    id: int
    autopart_id: int
    storage_location_id: Optional[int] = None
    quantity: int
    status: ReserveStatus
    customer_order_item_id: Optional[int] = None
    stock_order_item_id: Optional[int] = None
    expires_at: Optional[datetime] = None
    released_at: Optional[datetime] = None
    notes: Optional[str] = None
    external_id: Optional[str] = None
    sync_status: SyncStatus
    created_at: datetime
    # денормализованные
    autopart_oem: Optional[str] = None
    autopart_name: Optional[str] = None
    autopart_brand: Optional[str] = None
    storage_location_name: Optional[str] = None

    model_config = ConfigDict(from_attributes=True)


class StockReserveCancelRequest(BaseModel):
    """Массовая отмена резервов (например, при отмене заказа)."""

    reserve_ids: List[int] = Field(..., min_length=1)
    reason: Optional[str] = None


class StockReserveCancelResult(BaseModel):
    cancelled: int
    not_found: List[int] = Field(default_factory=list)
    already_inactive: List[int] = Field(default_factory=list)


# ─── ShipmentDocument ─────────────────────────────────────────────────────────


class ShipmentDocumentItemCreate(BaseModel):
    autopart_id: int
    customer_order_item_id: Optional[int] = None
    customer_oem: Optional[str] = Field(None, max_length=255)
    customer_brand: Optional[str] = Field(None, max_length=255)
    customer_name: Optional[str] = Field(None, max_length=512)
    quantity: int = Field(..., gt=0)
    storage_location_id: Optional[int] = None
    price: Optional[PriceDecimal] = None
    vat_rate: Decimal = Field(default=Decimal("22.00"), ge=0, le=100)
    reserve_id: Optional[int] = Field(
        None,
        description="Резерв, который будет снят при проведении",
    )
    notes: Optional[str] = None


class ShipmentDocumentItemUpdate(BaseModel):
    quantity: Optional[int] = Field(None, gt=0)
    storage_location_id: Optional[int] = None
    price: Optional[PriceDecimal] = None
    vat_rate: Optional[Decimal] = Field(default=None, ge=0, le=100)
    reserve_id: Optional[int] = None
    notes: Optional[str] = None


class ShipmentDocumentItemLotAllocationOut(BaseModel):
    id: int
    shipment_document_item_id: int
    stock_lot_id: Optional[int] = None
    stock_movement_id: Optional[int] = None
    provider_id: Optional[int] = None
    provider_name: Optional[str] = None
    quantity: int
    marking_codes: Optional[List[str]] = None
    unit_cost_price: Optional[Decimal] = None
    total_cost_price: Optional[Decimal] = None
    gtd_number: Optional[str] = None
    lot_received_at: Optional[datetime] = None

    model_config = ConfigDict(from_attributes=True)


class ShipmentOrderRef(BaseModel):
    """Заказ клиента, к которому относится позиция реализации."""

    id: int
    number: Optional[str] = None
    status: Optional[str] = None
    received_at: Optional[datetime] = None
    matched_by: str = "document"  # document — по связи строки, recent — по свежим заказам


class ShipmentDocumentItemOut(BaseModel):
    id: int
    document_id: int
    autopart_id: int
    customer_order_item_id: Optional[int] = None
    source_customer_order_id: Optional[int] = None
    orders: List[ShipmentOrderRef] = Field(default_factory=list)
    shortage_quantity: int = 0
    assembly_pick_label_id: Optional[int] = None
    cross_docking_label_id: Optional[int] = None
    customer_oem: Optional[str] = None
    customer_brand: Optional[str] = None
    customer_name: Optional[str] = None
    storage_location_id: Optional[int] = None
    quantity: int
    price: Optional[Decimal] = None
    vat_rate: Decimal = Decimal("22.00")
    cost_price: Optional[Decimal] = None
    cost_total: Optional[Decimal] = None
    reserve_id: Optional[int] = None
    lot_id: Optional[int] = None
    preferred_lot_id: Optional[int] = None
    notes: Optional[str] = None
    # денормализованные
    autopart_oem: Optional[str] = None
    autopart_name: Optional[str] = None
    autopart_brand: Optional[str] = None
    stock_autopart_oem: Optional[str] = None
    stock_autopart_name: Optional[str] = None
    stock_autopart_brand: Optional[str] = None
    storage_location_name: Optional[str] = None
    # из лота (заполняется после проведения)
    gtd_number: Optional[str] = None
    # из УПД Диадока (импортные реализации)
    import_article: Optional[str] = None
    import_match: Optional[str] = None
    import_gtd_number: Optional[str] = None
    import_country_code: Optional[str] = None
    import_country_name: Optional[str] = None
    import_marking_codes: Optional[List[str]] = None
    import_vat_amount: Optional[Decimal] = None
    revenue_total: Optional[Decimal] = None
    gross_profit: Optional[Decimal] = None
    margin_percent: Optional[Decimal] = None
    costed_quantity: int = 0
    uncosted_quantity: int = 0
    allocations: List[ShipmentDocumentItemLotAllocationOut] = Field(
        default_factory=list
    )

    model_config = ConfigDict(from_attributes=True)


class ShipmentDocumentCreate(BaseModel):
    doc_number: Optional[str] = Field(None, max_length=100)
    doc_date: Optional[datetime] = None
    customer_id: Optional[int] = None
    customer_order_id: Optional[int] = None
    warehouse_id: Optional[int] = None
    reason: Optional[str] = Field(None, max_length=255)
    notes: Optional[str] = None
    external_id: Optional[str] = Field(None, max_length=100)
    items: List[ShipmentDocumentItemCreate] = Field(default_factory=list)


class ShipmentDocumentUpdate(BaseModel):
    doc_number: Optional[str] = Field(None, max_length=100)
    doc_date: Optional[datetime] = None
    customer_id: Optional[int] = None
    customer_order_id: Optional[int] = None
    warehouse_id: Optional[int] = None
    reason: Optional[str] = Field(None, max_length=255)
    notes: Optional[str] = None
    external_id: Optional[str] = Field(None, max_length=100)


class ShipmentDocumentOut(BaseModel):
    id: int
    stock_applied_at: Optional[datetime] = None
    doc_number: Optional[str] = None
    doc_date: datetime
    status: ShipmentDocumentStatus
    customer_id: Optional[int] = None
    customer_name: Optional[str] = None
    customer_order_id: Optional[int] = None
    assembly_managed: bool = False
    warehouse_id: Optional[int] = None
    warehouse_name: Optional[str] = None
    reason: Optional[str] = None
    notes: Optional[str] = None
    external_id: Optional[str] = None
    sync_status: SyncStatus
    created_at: datetime
    posted_at: Optional[datetime] = None
    items: List[ShipmentDocumentItemOut] = Field(default_factory=list)
    total_quantity: int = 0
    # Строки УПД, ожидающие сопоставления с номенклатурой (импортные).
    import_review: Optional[List[dict]] = None

    model_config = ConfigDict(from_attributes=True)


class ShipmentImportMatchRequest(BaseModel):
    autopart_id: int


class ShipmentImportCreateRequest(BaseModel):
    """Создать позицию номенклатуры из строки УПД и связать с ней строку."""

    brand_id: int
    name: Optional[str] = None
    oem_number: Optional[str] = None


class ShipmentDocumentListItem(BaseModel):
    """Облегчённая строка для списка накладных."""

    id: int
    doc_number: Optional[str] = None
    doc_date: datetime
    status: ShipmentDocumentStatus
    customer_id: Optional[int] = None
    customer_name: Optional[str] = None
    customer_order_id: Optional[int] = None
    customer_order_ids: List[int] = Field(default_factory=list)
    warehouse_id: Optional[int] = None
    warehouse_name: Optional[str] = None
    reason: Optional[str] = None
    item_count: int = 0
    total_quantity: int = 0
    # Сумма документа с НДС (цена за единицу уже с НДС * количество).
    total_amount: Decimal = Decimal("0.00")
    # Документ Диадока, из которого загружена импортная реализация.
    source_diadoc_document_id: Optional[int] = None
    sync_status: SyncStatus
    # Что стало с документом в 1С: состояние последнего события обмена.
    one_c: Optional[dict] = None
    created_at: datetime
    posted_at: Optional[datetime] = None

    model_config = ConfigDict(from_attributes=True)


class ShipmentPostResult(BaseModel):
    """Результат проведения накладной."""

    document_id: int
    movements_created: int
    reserves_released: int
    lots_consumed: List[int] = Field(
        default_factory=list,
        description="IDs лотов, затронутых при списании",
    )
    credit_warning: Optional[dict] = None
    emex_stickers: Optional[dict] = None


class ShipmentProfitReportRow(BaseModel):
    period_start: Optional[datetime] = None
    customer_id: Optional[int] = None
    customer_name: Optional[str] = None
    provider_id: Optional[int] = None
    provider_name: Optional[str] = None
    brand_id: Optional[int] = None
    brand_name: Optional[str] = None
    autopart_id: Optional[int] = None
    autopart_oem: Optional[str] = None
    autopart_name: Optional[str] = None
    autopart_brand: Optional[str] = None
    quantity: int = 0
    revenue_total: Decimal = Decimal("0.00")
    cost_total: Decimal = Decimal("0.00")
    gross_profit: Optional[Decimal] = None
    margin_percent: Optional[Decimal] = None
    costed_quantity: int = 0
    uncosted_quantity: int = 0

    model_config = ConfigDict(from_attributes=True)


# ─── Returns ────────────────────────────────────────────────────────────────


class ReturnItemCreate(BaseModel):
    shipment_item_id: Optional[int] = None
    supplier_receipt_item_id: Optional[int] = None
    customer_order_item_id: Optional[int] = None
    supplier_order_item_id: Optional[int] = None
    order_item_id: Optional[int] = None
    autopart_id: Optional[int] = None
    storage_location_id: Optional[int] = None
    lot_id: Optional[int] = None
    quantity: int = Field(..., gt=0)
    price: Optional[PriceDecimal] = None
    vat_rate: Decimal = Field(default=Decimal("22.00"), ge=0, le=100)
    price_includes_vat: bool = True
    gtd_number: Optional[str] = Field(None, max_length=64)
    country_code: Optional[str] = Field(None, max_length=16)
    country_name: Optional[str] = Field(None, max_length=120)
    oem_number: Optional[str] = Field(None, max_length=120)
    brand_name: Optional[str] = Field(None, max_length=120)
    autopart_name: Optional[str] = Field(None, max_length=512)
    notes: Optional[str] = None


class ReturnItemUpdate(BaseModel):
    shipment_item_id: Optional[int] = None
    supplier_receipt_item_id: Optional[int] = None
    customer_order_item_id: Optional[int] = None
    supplier_order_item_id: Optional[int] = None
    order_item_id: Optional[int] = None
    autopart_id: Optional[int] = None
    storage_location_id: Optional[int] = None
    lot_id: Optional[int] = None
    quantity: Optional[int] = Field(None, gt=0)
    price: Optional[PriceDecimal] = None
    vat_rate: Optional[Decimal] = Field(default=None, ge=0, le=100)
    price_includes_vat: Optional[bool] = None
    gtd_number: Optional[str] = Field(None, max_length=64)
    country_code: Optional[str] = Field(None, max_length=16)
    country_name: Optional[str] = Field(None, max_length=120)
    oem_number: Optional[str] = Field(None, max_length=120)
    brand_name: Optional[str] = Field(None, max_length=120)
    autopart_name: Optional[str] = Field(None, max_length=512)
    notes: Optional[str] = None


class ReturnItemOut(BaseModel):
    marking_codes: list[str] = Field(default_factory=list)
    id: int
    return_from_customer_id: Optional[int] = None
    return_to_supplier_id: Optional[int] = None
    shipment_item_id: Optional[int] = None
    supplier_receipt_item_id: Optional[int] = None
    customer_order_item_id: Optional[int] = None
    supplier_order_item_id: Optional[int] = None
    order_item_id: Optional[int] = None
    autopart_id: Optional[int] = None
    storage_location_id: Optional[int] = None
    lot_id: Optional[int] = None
    quantity: int
    price: Optional[Decimal] = None
    vat_rate: Decimal = Decimal("22.00")
    price_includes_vat: bool = True
    gtd_number: Optional[str] = None
    country_code: Optional[str] = None
    country_name: Optional[str] = None
    oem_number: Optional[str] = None
    brand_name: Optional[str] = None
    autopart_name: Optional[str] = None
    notes: Optional[str] = None
    storage_location_name: Optional[str] = None
    autopart_oem: Optional[str] = None
    autopart_brand: Optional[str] = None

    model_config = ConfigDict(from_attributes=True)


class ReturnFromCustomerCreate(BaseModel):
    doc_number: Optional[str] = Field(None, max_length=100)
    doc_date: Optional[datetime] = None
    customer_id: Optional[int] = None
    shipment_document_id: Optional[int] = None
    warehouse_id: Optional[int] = None
    reason: Optional[str] = Field(None, max_length=255)
    notes: Optional[str] = None
    external_id: Optional[str] = Field(None, max_length=100)
    items: List[ReturnItemCreate] = Field(default_factory=list)


class ReturnFromCustomerUpdate(BaseModel):
    doc_number: Optional[str] = Field(None, max_length=100)
    doc_date: Optional[datetime] = None
    customer_id: Optional[int] = None
    shipment_document_id: Optional[int] = None
    warehouse_id: Optional[int] = None
    reason: Optional[str] = Field(None, max_length=255)
    notes: Optional[str] = None
    external_id: Optional[str] = Field(None, max_length=100)


class ReturnFromCustomerOut(BaseModel):
    id: int
    doc_number: Optional[str] = None
    doc_date: datetime
    status: ReturnDocumentStatus
    customer_id: Optional[int] = None
    customer_name: Optional[str] = None
    shipment_document_id: Optional[int] = None
    source_diadoc_outgoing_document_id: Optional[int] = None
    source_kind: Optional[str] = None
    external_document_number: Optional[str] = None
    external_document_date: Optional[date] = None
    source_document_number: Optional[str] = None
    source_document_date: Optional[date] = None
    source_file_name: Optional[str] = None
    warehouse_id: Optional[int] = None
    warehouse_name: Optional[str] = None
    diadoc_outgoing_document_id: Optional[int] = None
    diadoc_outgoing_status: Optional[str] = None
    reason: Optional[str] = None
    notes: Optional[str] = None
    external_id: Optional[str] = None
    sync_status: SyncStatus
    created_at: datetime
    approved_at: Optional[datetime] = None
    shipped_at: Optional[datetime] = None
    confirmed_at: Optional[datetime] = None
    rejected_at: Optional[datetime] = None
    items: List[ReturnItemOut] = Field(default_factory=list)
    total_quantity: int = 0

    model_config = ConfigDict(from_attributes=True)


class ReturnFromCustomerListItem(BaseModel):
    id: int
    doc_number: Optional[str] = None
    doc_date: datetime
    status: ReturnDocumentStatus
    customer_id: Optional[int] = None
    customer_name: Optional[str] = None
    shipment_document_id: Optional[int] = None
    warehouse_id: Optional[int] = None
    warehouse_name: Optional[str] = None
    reason: Optional[str] = None
    item_count: int = 0
    total_quantity: int = 0
    diadoc_outgoing_document_id: Optional[int] = None
    diadoc_outgoing_status: Optional[str] = None
    sync_status: SyncStatus
    created_at: datetime
    approved_at: Optional[datetime] = None
    shipped_at: Optional[datetime] = None
    confirmed_at: Optional[datetime] = None
    rejected_at: Optional[datetime] = None

    model_config = ConfigDict(from_attributes=True)


class ReturnToSupplierCreate(BaseModel):
    doc_number: Optional[str] = Field(None, max_length=100)
    doc_date: Optional[datetime] = None
    provider_id: Optional[int] = None
    supplier_receipt_id: Optional[int] = None
    warehouse_id: Optional[int] = None
    reason: Optional[str] = Field(None, max_length=255)
    notes: Optional[str] = None
    external_id: Optional[str] = Field(None, max_length=100)
    items: List[ReturnItemCreate] = Field(default_factory=list)


class ReturnToSupplierUpdate(BaseModel):
    doc_number: Optional[str] = Field(None, max_length=100)
    doc_date: Optional[datetime] = None
    provider_id: Optional[int] = None
    supplier_receipt_id: Optional[int] = None
    warehouse_id: Optional[int] = None
    reason: Optional[str] = Field(None, max_length=255)
    notes: Optional[str] = None
    external_id: Optional[str] = Field(None, max_length=100)


class ReturnToSupplierOut(BaseModel):
    id: int
    doc_number: Optional[str] = None
    doc_date: datetime
    status: ReturnDocumentStatus
    provider_id: Optional[int] = None
    provider_name: Optional[str] = None
    supplier_receipt_id: Optional[int] = None
    warehouse_id: Optional[int] = None
    warehouse_name: Optional[str] = None
    diadoc_outgoing_document_id: Optional[int] = None
    diadoc_outgoing_status: Optional[str] = None
    diadoc_incoming_document_id: Optional[int] = None
    supplier_receipt_correction_id: Optional[int] = None
    diadoc_status: Optional[str] = None
    diadoc_status_updated_at: Optional[datetime] = None
    reason: Optional[str] = None
    notes: Optional[str] = None
    external_id: Optional[str] = None
    sync_status: SyncStatus
    created_at: datetime
    approved_at: Optional[datetime] = None
    shipped_at: Optional[datetime] = None
    confirmed_at: Optional[datetime] = None
    rejected_at: Optional[datetime] = None
    items: List[ReturnItemOut] = Field(default_factory=list)
    total_quantity: int = 0

    model_config = ConfigDict(from_attributes=True)


class ReturnToSupplierListItem(BaseModel):
    id: int
    doc_number: Optional[str] = None
    doc_date: datetime
    status: ReturnDocumentStatus
    provider_id: Optional[int] = None
    provider_name: Optional[str] = None
    supplier_receipt_id: Optional[int] = None
    warehouse_id: Optional[int] = None
    warehouse_name: Optional[str] = None
    reason: Optional[str] = None
    item_count: int = 0
    total_quantity: int = 0
    diadoc_outgoing_document_id: Optional[int] = None
    diadoc_outgoing_status: Optional[str] = None
    diadoc_incoming_document_id: Optional[int] = None
    supplier_receipt_correction_id: Optional[int] = None
    diadoc_status: Optional[str] = None
    diadoc_status_updated_at: Optional[datetime] = None
    sync_status: SyncStatus
    created_at: datetime
    approved_at: Optional[datetime] = None
    shipped_at: Optional[datetime] = None
    confirmed_at: Optional[datetime] = None
    rejected_at: Optional[datetime] = None

    model_config = ConfigDict(from_attributes=True)


# ─── 1С Sync — ShipmentDocument ──────────────────────────────────────────────


class ShipmentSyncUpdate(BaseModel):
    """Обновление статуса синхронизации одной накладной."""

    sync_status: SyncStatus
    external_id: Optional[str] = Field(None, max_length=100)
    synced_at: Optional[datetime] = None


class ShipmentBulkSyncItem(BaseModel):
    shipment_id: int
    sync_status: SyncStatus
    external_id: Optional[str] = Field(None, max_length=100)


class ShipmentBulkSyncRequest(BaseModel):
    items: List[ShipmentBulkSyncItem] = Field(..., min_length=1)


class ShipmentBulkSyncResult(BaseModel):
    updated: int
    errors: List[int] = Field(default_factory=list)  # IDs, которые не найдены


class ShipmentsExportOut(BaseModel):
    """Результат экспорта накладных для 1С."""

    total: int
    items: List[ShipmentDocumentListItem]


# ─── 1С Sync — StockDocument ──────────────────────────────────────────────────


class DocumentSyncUpdate(BaseModel):
    """Обновление статуса синхронизации одного документа оприходования/списания."""

    sync_status: SyncStatus
    external_id: Optional[str] = Field(None, max_length=100)
    synced_at: Optional[datetime] = None


class DocumentBulkSyncItem(BaseModel):
    document_id: int
    sync_status: SyncStatus
    external_id: Optional[str] = Field(None, max_length=100)


class DocumentBulkSyncRequest(BaseModel):
    items: List[DocumentBulkSyncItem] = Field(..., min_length=1)


class DocumentBulkSyncResult(BaseModel):
    updated: int
    errors: List[int] = Field(default_factory=list)


class DocumentsExportOut(BaseModel):
    """Результат экспорта документов оприходования/списания для 1С."""

    total: int
    items: List[StockDocumentListItem]

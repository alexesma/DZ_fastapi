"""
Inventory API
─────────────
Endpoints for managing StockByLocation, InventorySession, InventoryItem,
StockMovement, StockReserve, ShipmentDocument, and transfers.

1С integration endpoints:
  GET  /inventory/movements/export/          — выгрузка непросинхронизированных
  POST /inventory/movements/bulk-sync/       — пакетное подтверждение из 1С
  PATCH /inventory/movements/{id}/sync/      — обновление статуса одного движения
"""

import logging
from datetime import date, datetime, timezone
from decimal import ROUND_HALF_UP, Decimal
from io import BytesIO
from typing import List, Optional

import pandas as pd
from fastapi import (
    APIRouter,
    Body,
    Depends,
    File,
    Form,
    HTTPException,
    Query,
    Response,
    UploadFile,
    status,
)
from fastapi.responses import HTMLResponse, StreamingResponse
from pydantic import BaseModel, Field
from sqlalchemy import delete, func, insert, or_, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select
from sqlalchemy.orm import joinedload, noload, selectinload

from dz_fastapi.api.deps import get_current_user, require_admin
from dz_fastapi.core.db import get_session
from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.autopart import AutoPart, StorageLocation, autopart_storage_association
from dz_fastapi.models.inventory import (
    AdHocLabelPrintEvent,
    DragonzapProductionGroup,
    InventoryItem,
    InventorySession,
    InventoryStatus,
    LotSourceType,
    MovementType,
    ProductionWaveStatus,
    ReserveStatus,
    ReturnDocumentStatus,
    ReturnFromCustomer,
    ReturnItem,
    ReturnToSupplier,
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentItemLotAllocation,
    ShipmentDocumentStatus,
    StockByLocation,
    StockDocument,
    StockDocumentItem,
    StockDocumentStatus,
    StockDocumentType,
    StockLot,
    StockLotRole,
    StockLotRoleChange,
    StockMovement,
    StockReserve,
    SyncStatus,
    Warehouse,
)
from dz_fastapi.models.partner import (
    Customer,
    CustomerOrderItem,
    SupplierReceipt,
    SupplierReceiptItem,
)
from dz_fastapi.models.user import User
from dz_fastapi.schemas.inventory import (
    AdHocLabelPrintEventOut,
    AdHocLabelPrintRequest,
    BackfillResult,
    DocumentBulkSyncRequest,
    DocumentBulkSyncResult,
    DocumentsExportOut,
    DocumentSyncUpdate,
    DragonzapProductionGroupListOut,
    DragonzapProductionGroupOut,
    DragonzapProductionGroupSyncOut,
    DragonzapProductionGroupUpdate,
    DragonzapProductionMaterialUpdate,
    InventoryItemCountUpdate,
    InventoryItemOut,
    InventoryScanCount,
    InventorySessionCreate,
    InventorySessionListItem,
    InventorySessionOut,
    InventorySessionUpdate,
    MovementBulkSyncRequest,
    MovementBulkSyncResult,
    MovementsExportOut,
    MovementSyncUpdate,
    ProductionWaveCreate,
    ProductionWaveEligibleListOut,
    ProductionWaveEligibleRowOut,
    ProductionWaveLabelOut,
    ProductionWaveLabelPrintRequest,
    ProductionWaveListOut,
    ProductionWaveOut,
    ReturnFromCustomerCreate,
    ReturnFromCustomerListItem,
    ReturnFromCustomerOut,
    ReturnFromCustomerUpdate,
    ReturnItemCreate,
    ReturnItemOut,
    ReturnItemUpdate,
    ReturnToSupplierCreate,
    ReturnToSupplierListItem,
    ReturnToSupplierOut,
    ReturnToSupplierUpdate,
    ShipmentBulkSyncRequest,
    ShipmentBulkSyncResult,
    ShipmentDocumentCreate,
    ShipmentDocumentItemCreate,
    ShipmentDocumentItemLotAllocationOut,
    ShipmentDocumentItemOut,
    ShipmentDocumentItemUpdate,
    ShipmentDocumentListItem,
    ShipmentDocumentOut,
    ShipmentDocumentUpdate,
    ShipmentImportCreateRequest,
    ShipmentImportMatchRequest,
    ShipmentOrderRef,
    ShipmentPostResult,
    ShipmentProfitReportRow,
    ShipmentsExportOut,
    ShipmentSyncUpdate,
    StockByLocationOut,
    StockByLocationUpsert,
    StockDocumentCreate,
    StockDocumentItemCreate,
    StockDocumentItemOut,
    StockDocumentItemUpdate,
    StockDocumentListItem,
    StockDocumentOut,
    StockDocumentUpdate,
    StockLotOut,
    StockLotRoleChangeOut,
    StockLotRoleUpdate,
    StockMovementCreate,
    StockMovementOut,
    StockReserveCancelRequest,
    StockReserveCancelResult,
    StockReserveCreate,
    StockReserveOut,
    TransferRequest,
    TransferResult,
)
from dz_fastapi.services.credit_control import CreditLimitExceeded
from dz_fastapi.services.customer_assembly import validate_assembly_quantity
from dz_fastapi.services.inventory_one_c import send_inventory_differences
from dz_fastapi.services.inventory_stock import _apply_stock_delta as apply_stock_delta
from dz_fastapi.services.inventory_stock import _consume_fifo as consume_stock_fifo
from dz_fastapi.services.inventory_stock import _create_stock_lot as create_stock_lot
from dz_fastapi.services.inventory_stock import (
    _infer_autopart_cost_price,
    approve_return_from_customer,
    approve_return_to_supplier,
    backfill_opening_balance_lots,
    cancel_reserve,
    change_stock_lot_role,
    confirm_return_from_customer,
    confirm_return_to_supplier,
    create_reserve,
    get_available_quantity,
    get_lots_for_autopart,
    get_reserved_quantity,
    post_shipment_document,
    post_stock_document,
    reconcile_stock_absolute,
    reject_return_from_customer,
    reject_return_to_supplier,
    ship_return_from_customer,
    ship_return_to_supplier,
    transfer_stock_with_lot_trace,
    unpost_shipment_document,
    unpost_stock_document,
)
from dz_fastapi.services.one_c_receipt_state import shipment_one_c_states
from dz_fastapi.services.ozon_price_receipt import own_price
from dz_fastapi.services.production_groups import (
    delete_material_override,
    list_production_groups,
    sync_production_groups,
    update_production_group,
    upsert_material_override,
)
from dz_fastapi.services.production_waves import (
    cancel_production_wave,
    complete_production_wave,
    create_production_wave,
    get_production_wave,
    list_eligible_demands,
    list_production_wave_labels,
    list_production_waves,
    mark_production_wave_labels_printed,
    production_wave_to_dict,
    replan_production_wave,
    schedule_production_wave,
    start_production_wave,
)

logger = logging.getLogger(__name__)
MONEY_PRECISION = Decimal("0.01")
# Склад — только для авторизованных: остатки, себестоимость, документы.
router = APIRouter(
    prefix="/inventory",
    tags=["inventory"],
    dependencies=[Depends(get_current_user)],
)


# ─── helpers ───────────────────────────────────────────────────────────────


def _sbl_to_out(
    sbl: StockByLocation,
    reserved: int = 0,
) -> StockByLocationOut:
    ap = sbl.autopart
    loc = sbl.storage_location
    available = max(0, sbl.quantity - reserved)
    return StockByLocationOut(
        id=sbl.id,
        autopart_id=sbl.autopart_id,
        storage_location_id=sbl.storage_location_id,
        quantity=sbl.quantity,
        reserved=reserved,
        available=available,
        updated_at=sbl.updated_at,
        autopart_oem=ap.oem_number if ap else None,
        autopart_name=ap.name if ap else None,
        autopart_brand=ap.brand.name if (ap and ap.brand) else None,
        storage_location_name=loc.name if loc else None,
    )


def _item_to_out(item: InventoryItem) -> InventoryItemOut:
    ap = item.autopart
    loc = item.storage_location
    return InventoryItemOut(
        id=item.id,
        session_id=item.session_id,
        autopart_id=item.autopart_id,
        storage_location_id=item.storage_location_id,
        expected_qty=item.expected_qty,
        actual_qty=item.actual_qty,
        discrepancy=item.discrepancy,
        counted_at=item.counted_at,
        autopart_oem=ap.oem_number if ap else None,
        autopart_name=ap.name if ap else None,
        autopart_brand=ap.brand.name if (ap and ap.brand) else None,
        storage_location_name=loc.name if loc else None,
    )


async def _ensure_sbl(
    session: AsyncSession,
    autopart_id: int,
    storage_location_id: int,
    quantity: int,
) -> StockByLocation:
    """Upsert a StockByLocation record and
    keep autopart_storage_association in sync."""
    result = await session.execute(
        select(StockByLocation).where(
            StockByLocation.autopart_id == autopart_id,
            StockByLocation.storage_location_id == storage_location_id,
        )
    )
    sbl = result.scalar_one_or_none()

    if sbl is None:
        sbl = StockByLocation(
            autopart_id=autopart_id,
            storage_location_id=storage_location_id,
            quantity=quantity,
        )
        session.add(sbl)
        # also create M2M link so catalog shows the location
        assoc_exists = (
            await session.execute(
                select(autopart_storage_association).where(
                    autopart_storage_association.c.autopart_id == autopart_id,
                    autopart_storage_association.c.storage_location_id
                    == storage_location_id,
                )
            )
        ).first()
        if not assoc_exists:
            await session.execute(
                insert(autopart_storage_association).values(
                    autopart_id=autopart_id,
                    storage_location_id=storage_location_id,
                )
            )
    else:
        sbl.quantity = quantity
        sbl.updated_at = now_moscow()

    return sbl


def _movement_to_out(m: StockMovement) -> StockMovementOut:
    lot = getattr(m, "stock_lot", None)
    ap = m.autopart
    return StockMovementOut(
        id=m.id,
        autopart_id=m.autopart_id,
        storage_location_id=m.storage_location_id,
        movement_type=m.movement_type,
        quantity=m.quantity,
        qty_before=m.qty_before,
        qty_after=m.qty_after,
        reference_id=m.reference_id,
        reference_type=m.reference_type,
        notes=m.notes,
        created_at=m.created_at,
        stock_lot_id=m.stock_lot_id,
        # Денормализованные из лота (lot lazy='joined' — уже загружен)
        gtd_number=lot.gtd_number if lot else None,
        lot_source_type=lot.source_type if lot else None,
        # Синхронизация с 1С
        external_id=m.external_id,
        operation_uid=m.operation_uid,
        sync_status=m.sync_status,
        synced_at=m.synced_at,
        # Денормализованные из автозапчасти
        autopart_oem=ap.oem_number if ap else None,
        autopart_name=ap.name if ap else None,
        autopart_brand=ap.brand.name if (ap and ap.brand) else None,
        storage_location_name=(
            m.storage_location.name if m.storage_location else None
        ),
    )


def _movements_query(
    autopart_id: Optional[int] = None,
    storage_location_id: Optional[int] = None,
    movement_type: Optional[MovementType] = None,
    sync_status: Optional[SyncStatus] = None,
    date_from: Optional[datetime] = None,
    date_to: Optional[datetime] = None,
    reference_id: Optional[int] = None,
    reference_type: Optional[str] = None,
):
    """Строит базовый SELECT с eager-loading и всеми опциональными фильтрами."""
    stmt = (
        select(StockMovement)
        .options(
            selectinload(StockMovement.autopart).selectinload(AutoPart.brand),
            selectinload(StockMovement.storage_location),
        )
        .order_by(StockMovement.created_at.desc())
    )
    if autopart_id is not None:
        stmt = stmt.where(StockMovement.autopart_id == autopart_id)
    if storage_location_id is not None:
        stmt = stmt.where(
            StockMovement.storage_location_id == storage_location_id
        )
    if movement_type is not None:
        stmt = stmt.where(StockMovement.movement_type == movement_type)
    if sync_status is not None:
        stmt = stmt.where(StockMovement.sync_status == sync_status)
    if date_from is not None:
        stmt = stmt.where(StockMovement.created_at >= date_from)
    if date_to is not None:
        stmt = stmt.where(StockMovement.created_at <= date_to)
    if reference_id is not None:
        stmt = stmt.where(StockMovement.reference_id == reference_id)
    if reference_type is not None:
        stmt = stmt.where(StockMovement.reference_type == reference_type)
    return stmt


# ─── StockByLocation endpoints ─────────────────────────────────────────────


@router.get(
    "/stock/",
    response_model=List[StockByLocationOut],
    summary="Остатки по ячейкам",
)
async def list_stock_by_location(
    storage_location_id: Optional[int] = Query(None),
    autopart_id: Optional[int] = Query(None),
    session: AsyncSession = Depends(get_session),
):
    """Return StockByLocation records with optional filters."""
    stmt = select(StockByLocation).options(
        selectinload(StockByLocation.autopart).selectinload(AutoPart.brand),
        selectinload(StockByLocation.storage_location),
    )
    if storage_location_id:
        stmt = stmt.where(
            StockByLocation.storage_location_id == storage_location_id
        )
    if autopart_id:
        stmt = stmt.where(StockByLocation.autopart_id == autopart_id)
    stmt = stmt.order_by(
        StockByLocation.storage_location_id, StockByLocation.autopart_id
    )
    rows = (await session.execute(stmt)).scalars().all()

    # Batch-fetch reserved quantities for all (autopart, location) pairs
    if rows:
        key_pairs = [(r.autopart_id, r.storage_location_id) for r in rows]
        reserve_stmt = (
            select(
                StockReserve.autopart_id,
                StockReserve.storage_location_id,
                func.sum(StockReserve.quantity).label("total_reserved"),
            )
            .where(
                StockReserve.status == ReserveStatus.ACTIVE,
                StockReserve.autopart_id.in_([p[0] for p in key_pairs]),
            )
            .group_by(
                StockReserve.autopart_id,
                StockReserve.storage_location_id,
            )
        )
        reserve_rows = (await session.execute(reserve_stmt)).all()
        reserved_map = {
            (rr.autopart_id, rr.storage_location_id): int(rr.total_reserved)
            for rr in reserve_rows
        }
    else:
        reserved_map = {}

    return [
        _sbl_to_out(
            r,
            reserved=reserved_map.get(
                (r.autopart_id, r.storage_location_id), 0
            ),
        )
        for r in rows
    ]


@router.put(
    "/stock/",
    response_model=StockByLocationOut,
    status_code=status.HTTP_200_OK,
    summary="Установить остаток запчасти в ячейке (upsert)",
)
async def upsert_stock_by_location(
    data: StockByLocationUpsert,
    session: AsyncSession = Depends(get_session),
):
    """
    Create or update the quantity for a specific (autopart, location) pair.
    Also ensures the autopart_storage_association link exists.
    If quantity is set to 0 the record stays (preserves history);
    delete it explicitly if you want to remove it entirely.
    """
    # Validate references
    if not (await session.get(AutoPart, data.autopart_id)):
        raise HTTPException(status_code=404, detail="Запчасть не найдена")
    if not (await session.get(StorageLocation, data.storage_location_id)):
        raise HTTPException(
            status_code=404, detail="Место хранения не найдено"
        )

    await reconcile_stock_absolute(
        session,
        autopart_id=data.autopart_id,
        storage_location_id=data.storage_location_id,
        target_quantity=data.quantity,
        notes="Ручная установка остатка через PUT /inventory/stock",
    )
    if data.quantity == 0:
        await _ensure_sbl(
            session,
            data.autopart_id,
            data.storage_location_id,
            0,
        )
    await session.commit()

    # Reload with relationships
    result = await session.execute(
        select(StockByLocation)
        .where(
            StockByLocation.autopart_id == data.autopart_id,
            StockByLocation.storage_location_id == data.storage_location_id,
        )
        .options(
            selectinload(StockByLocation.autopart).selectinload(
                AutoPart.brand
            ),
            selectinload(StockByLocation.storage_location),
        )
    )
    return _sbl_to_out(result.scalar_one())


@router.delete(
    "/stock/{sbl_id}/",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Удалить запись остатка (убрать запчасть из ячейки)",
)
async def delete_stock_by_location(
    sbl_id: int,
    remove_location_link: bool = Query(
        True,
        description="Также убрать запись из autopart_storage_association",
    ),
    session: AsyncSession = Depends(get_session),
):
    sbl = await session.get(StockByLocation, sbl_id)
    if not sbl:
        raise HTTPException(status_code=404, detail="Запись не найдена")

    ap_id = sbl.autopart_id
    loc_id = sbl.storage_location_id
    await session.delete(sbl)

    if remove_location_link:
        await session.execute(
            delete(autopart_storage_association).where(
                autopart_storage_association.c.autopart_id == ap_id,
                autopart_storage_association.c.storage_location_id == loc_id,
            )
        )

    await session.commit()


# ─── Инвентаризация из файла старой 1С ──────────────────────────────────────


def _parse_brand_decisions(raw: str) -> dict:
    """JSON {ключ бренда: {action: create|map|skip, brand_id}} из формы."""
    import json

    if not raw:
        return {}
    try:
        data = json.loads(raw)
    except ValueError:
        raise HTTPException(status_code=400, detail="Некорректные решения по брендам")
    return data if isinstance(data, dict) else {}


@router.post(
    "/file-import/preview",
    summary="Предпросмотр загрузки инвентаризации из файла (без изменений)",
)
async def inventory_file_preview(
    file: UploadFile = File(...),
    zero_missing: bool = Form(False),
    brand_decisions: str = Form(""),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from dz_fastapi.services.inventory_file_import import build_plan, parse_inventory_file

    try:
        rows = parse_inventory_file(await file.read())
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Не удалось прочитать файл: {exc}")
    plan = await build_plan(
        session,
        rows,
        zero_missing=zero_missing,
        brand_decisions=_parse_brand_decisions(brand_decisions),
    )
    return plan.report


@router.post(
    "/file-import/apply",
    status_code=status.HTTP_202_ACCEPTED,
    summary="Применить инвентаризацию из файла (меняет остатки и места)",
)
async def inventory_file_apply(
    file: UploadFile = File(...),
    confirm: str = Form(""),
    zero_missing: bool = Form(False),
    brand_decisions: str = Form(""),
    name: str = Form("Инвентаризация из файла старой 1С"),
    _: User = Depends(require_admin),
):
    from dz_fastapi.services.inventory_file_import import parse_inventory_file, start_import_job

    if confirm != "APPLY":
        raise HTTPException(status_code=400, detail="Нужно подтверждение: confirm=APPLY")
    content = await file.read()
    try:
        if not parse_inventory_file(content):
            raise ValueError("в файле нет строк с остатком")
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Не удалось прочитать файл: {exc}")
    return {
        "job_id": start_import_job(
            content, name[:180], zero_missing, _parse_brand_decisions(brand_decisions)
        )
    }


@router.get("/file-import/jobs/{job_id}", summary="Ход загрузки инвентаризации")
async def inventory_file_job(job_id: str, _: User = Depends(require_admin)):
    from dz_fastapi.services.inventory_file_import import JOBS

    job = JOBS.get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Задача не найдена (сервис перезапускался?)")
    return job


# ─── InventorySession CRUD ──────────────────────────────────────────────────


@router.post(
    "/sessions/",
    status_code=status.HTTP_201_CREATED,
    response_model=InventorySessionOut,
    summary="Начать новый сеанс инвентаризации",
)
async def start_inventory_session(
    data: InventorySessionCreate,
    session: AsyncSession = Depends(get_session),
):
    """
    Creates a new InventorySession. Populates InventoryItems
    from StockByLocation
    (expected_qty = current per-location quantity). Falls back to 0 for items
    that have a location link but no StockByLocation record yet.
    """
    inv_session = InventorySession(
        name=data.name,
        scope_type=data.scope_type,
        scope_value=data.scope_value,
        notes=data.notes,
    )
    session.add(inv_session)
    await session.flush()

    # ── Filter locations by scope ───────────────────────────────────────────
    loc_stmt = select(StorageLocation)
    if data.scope_type.value == "shelf" and data.scope_value:
        prefix = data.scope_value.upper()
        loc_stmt = loc_stmt.where(StorageLocation.name.like(f"{prefix}%"))
    elif data.scope_type.value == "location" and data.scope_value:
        loc_stmt = loc_stmt.where(
            StorageLocation.name == data.scope_value.upper()
        )
    loc_ids = [r.id for r in (await session.execute(loc_stmt)).scalars().all()]

    # ── Get StockByLocation rows for these locations (non-zero only) ────────
    if loc_ids:
        sbl_rows = (
            (
                await session.execute(
                    select(StockByLocation).where(
                        StockByLocation.storage_location_id.in_(loc_ids),
                        StockByLocation.quantity != 0,
                    )
                )
            )
            .scalars()
            .all()
        )
    else:
        sbl_rows = []

    # ── Build InventoryItems ────────────────────────────────────────────────
    seen: set[tuple[int, int]] = set()
    for sbl in sbl_rows:
        key = (sbl.autopart_id, sbl.storage_location_id)
        if key in seen:
            continue
        seen.add(key)
        session.add(
            InventoryItem(
                session_id=inv_session.id,
                autopart_id=sbl.autopart_id,
                storage_location_id=sbl.storage_location_id,
                expected_qty=sbl.quantity,
            )
        )

    await session.commit()

    # ── Reload with relationships ───────────────────────────────────────────
    result = await session.execute(
        select(InventorySession)
        .where(InventorySession.id == inv_session.id)
        .options(
            selectinload(InventorySession.items)
            .selectinload(InventoryItem.autopart)
            .selectinload(AutoPart.brand),
            selectinload(InventorySession.items).selectinload(
                InventoryItem.storage_location
            ),
        )
    )
    inv_session = result.scalar_one()
    out_items = [_item_to_out(it) for it in inv_session.items]
    return InventorySessionOut(
        id=inv_session.id,
        name=inv_session.name,
        started_at=inv_session.started_at,
        finished_at=inv_session.finished_at,
        status=inv_session.status,
        scope_type=inv_session.scope_type,
        scope_value=inv_session.scope_value,
        notes=inv_session.notes,
        items=out_items,
    )


@router.get(
    "/sessions/",
    response_model=List[InventorySessionListItem],
    summary="Список сеансов инвентаризации",
)
async def list_inventory_sessions(
    status_filter: Optional[InventoryStatus] = Query(None, alias="status"),
    offset: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=200),
    session: AsyncSession = Depends(get_session),
):
    stmt = select(InventorySession)
    if status_filter:
        stmt = stmt.where(InventorySession.status == status_filter)
    stmt = (
        stmt.order_by(InventorySession.started_at.desc())
        .offset(offset)
        .limit(limit)
    )
    sessions = (await session.execute(stmt)).scalars().all()

    counts: dict[int, tuple[int, int]] = {}
    if sessions:
        ids = [s.id for s in sessions]
        count_rows = (
            await session.execute(
                select(
                    InventoryItem.session_id,
                    func.count(InventoryItem.id).label("total"),
                    func.count(InventoryItem.actual_qty).label("counted"),
                )
                .where(InventoryItem.session_id.in_(ids))
                .group_by(InventoryItem.session_id)
            )
        ).all()
        counts = {r[0]: (r[1], r[2]) for r in count_rows}

    return [
        InventorySessionListItem(
            id=s.id,
            name=s.name,
            started_at=s.started_at,
            finished_at=s.finished_at,
            status=s.status,
            scope_type=s.scope_type,
            scope_value=s.scope_value,
            item_count=counts.get(s.id, (0, 0))[0],
            counted_count=counts.get(s.id, (0, 0))[1],
        )
        for s in sessions
    ]


@router.get(
    "/sessions/{session_id}/",
    response_model=InventorySessionOut,
    summary="Сеанс инвентаризации (с позициями)",
)
async def get_inventory_session(
    session_id: int,
    session: AsyncSession = Depends(get_session),
):
    result = await session.execute(
        select(InventorySession)
        .where(InventorySession.id == session_id)
        .options(
            selectinload(InventorySession.items)
            .selectinload(InventoryItem.autopart)
            .selectinload(AutoPart.brand),
            selectinload(InventorySession.items).selectinload(
                InventoryItem.storage_location
            ),
        )
    )
    inv_session = result.scalar_one_or_none()
    if not inv_session:
        raise HTTPException(status_code=404, detail="Сеанс не найден")

    return InventorySessionOut(
        id=inv_session.id,
        name=inv_session.name,
        started_at=inv_session.started_at,
        finished_at=inv_session.finished_at,
        status=inv_session.status,
        scope_type=inv_session.scope_type,
        scope_value=inv_session.scope_value,
        notes=inv_session.notes,
        items=[_item_to_out(it) for it in inv_session.items],
    )


@router.patch(
    "/sessions/{session_id}/",
    response_model=InventorySessionOut,
    summary="Обновить название/примечания сеанса",
)
async def update_inventory_session(
    session_id: int,
    data: InventorySessionUpdate,
    session: AsyncSession = Depends(get_session),
):
    result = await session.execute(
        select(InventorySession).where(InventorySession.id == session_id)
    )
    inv_session = result.scalar_one_or_none()
    if not inv_session:
        raise HTTPException(status_code=404, detail="Сеанс не найден")
    if inv_session.status != InventoryStatus.ACTIVE:
        raise HTTPException(
            status_code=400, detail="Можно редактировать только активный сеанс"
        )
    if data.name is not None:
        inv_session.name = data.name
    if data.notes is not None:
        inv_session.notes = data.notes
    await session.commit()
    return await get_inventory_session(session_id, session)


@router.patch(
    "/sessions/{session_id}/items/{item_id}/",
    response_model=InventoryItemOut,
    summary="Внести фактическое количество для позиции",
)
async def count_inventory_item(
    session_id: int,
    item_id: int,
    data: InventoryItemCountUpdate,
    session: AsyncSession = Depends(get_session),
):
    result = await session.execute(
        select(InventoryItem)
        .where(
            InventoryItem.id == item_id, InventoryItem.session_id == session_id
        )
        .options(
            selectinload(InventoryItem.autopart).selectinload(AutoPart.brand),
            selectinload(InventoryItem.storage_location),
        )
    )
    item = result.scalar_one_or_none()
    if not item:
        raise HTTPException(status_code=404, detail="Позиция не найдена")

    sess_status = (
        await session.execute(
            select(InventorySession.status).where(
                InventorySession.id == session_id
            )
        )
    ).scalar_one_or_none()
    if sess_status != InventoryStatus.ACTIVE:
        raise HTTPException(
            status_code=400, detail="Сеанс завершён или отменён"
        )

    item.actual_qty = data.actual_qty
    item.discrepancy = data.actual_qty - item.expected_qty
    item.counted_at = now_moscow()
    await session.commit()
    return _item_to_out(item)


@router.post(
    "/sessions/{session_id}/scan-count/",
    response_model=InventoryItemOut,
    summary="Посчитать товар в месте (по сканированию), позиция создаётся при необходимости",
)
async def scan_count_inventory_item(
    session_id: int,
    data: InventoryScanCount,
    session: AsyncSession = Depends(get_session),
):
    inv_session = await session.get(InventorySession, session_id)
    if inv_session is None:
        raise HTTPException(status_code=404, detail="Сеанс не найден")
    if inv_session.status != InventoryStatus.ACTIVE:
        raise HTTPException(
            status_code=400, detail="Сеанс завершён или отменён"
        )
    if await session.get(AutoPart, data.autopart_id) is None:
        raise HTTPException(status_code=404, detail="Товар не найден")
    if await session.get(StorageLocation, data.storage_location_id) is None:
        raise HTTPException(status_code=404, detail="Место не найдено")
    item = (
        await session.execute(
            select(InventoryItem)
            .where(
                InventoryItem.session_id == session_id,
                InventoryItem.autopart_id == data.autopart_id,
                InventoryItem.storage_location_id == data.storage_location_id,
            )
            .with_for_update(of=InventoryItem)
        )
    ).scalar_one_or_none()
    if item is None:
        # товар нашли там, где система его не ждала: ожидаем текущий остаток
        expected = (
            await session.execute(
                select(StockByLocation.quantity).where(
                    StockByLocation.autopart_id == data.autopart_id,
                    StockByLocation.storage_location_id
                    == data.storage_location_id,
                )
            )
        ).scalar_one_or_none()
        item = InventoryItem(
            session_id=session_id,
            autopart_id=data.autopart_id,
            storage_location_id=data.storage_location_id,
            expected_qty=int(expected or 0),
        )
        session.add(item)
    base = (item.actual_qty or 0) if data.mode == "add" else 0
    item.actual_qty = base + data.quantity
    item.discrepancy = item.actual_qty - item.expected_qty
    item.counted_at = now_moscow()
    await session.commit()
    result = await session.execute(
        select(InventoryItem)
        .where(InventoryItem.id == item.id)
        .options(
            selectinload(InventoryItem.autopart).selectinload(AutoPart.brand),
            selectinload(InventoryItem.storage_location),
        )
    )
    return _item_to_out(result.scalar_one())


@router.post(
    "/sessions/{session_id}/complete/",
    response_model=InventorySessionOut,
    summary="Завершить инвентаризацию и обновить остатки по ячейкам",
)
async def complete_inventory_session(
    session_id: int,
    apply_adjustments: bool = Body(
        True,
        embed=True,
        description="Обновить StockByLocation "
        "и создать StockMovement для расхождений",
    ),
    session: AsyncSession = Depends(get_session),
):
    """
    Marks session COMPLETED.
    If apply_adjustments=True:
      - Sets StockByLocation.quantity = actual_qty for each item.
      - Creates StockMovement(type=inventory) for every non-zero discrepancy.
    Uncounted items are treated as confirmed
    (actual = expected, discrepancy = 0).
    """
    result = await session.execute(
        select(InventorySession)
        .where(InventorySession.id == session_id)
        .options(
            selectinload(InventorySession.items)
            .selectinload(InventoryItem.autopart)
            .selectinload(AutoPart.brand),
            selectinload(InventorySession.items).selectinload(
                InventoryItem.storage_location
            ),
        )
    )
    inv_session = result.scalar_one_or_none()
    if not inv_session:
        raise HTTPException(status_code=404, detail="Сеанс не найден")
    if inv_session.status != InventoryStatus.ACTIVE:
        raise HTTPException(
            status_code=400, detail="Сеанс уже завершён или отменён"
        )

    differences = []
    for item in inv_session.items:
        if item.actual_qty is None:
            item.actual_qty = item.expected_qty
            item.discrepancy = 0
            item.counted_at = now_moscow()

        if apply_adjustments:
            current = (await session.execute(
                select(StockByLocation.quantity).where(
                    StockByLocation.autopart_id == item.autopart_id,
                    StockByLocation.storage_location_id
                    == item.storage_location_id,
                )
            )).scalar_one_or_none() or 0
            delta = int(item.actual_qty) - int(current)
            if delta:
                cost = await _infer_autopart_cost_price(
                    session,
                    autopart_id=item.autopart_id,
                    storage_location_id=item.storage_location_id,
                ) if delta > 0 else None
                if delta > 0 and not cost:
                    cost = await own_price(session, item.autopart_id)
                differences.append({
                    "autopart_id": item.autopart_id,
                    "location_id": item.storage_location_id,
                    "warehouse_id": getattr(
                        item.storage_location, "warehouse_id", None
                    ),
                    "delta": delta,
                    "cost": cost,
                })
            await reconcile_stock_absolute(
                session,
                autopart_id=item.autopart_id,
                storage_location_id=item.storage_location_id,
                target_quantity=item.actual_qty,
                inventory_session_id=inv_session.id,
                notes=f"Инвентаризация «{inv_session.name}»",
            )

    await send_inventory_differences(session, inv_session, differences)
    inv_session.status = InventoryStatus.COMPLETED
    inv_session.finished_at = now_moscow()
    await session.commit()

    return InventorySessionOut(
        id=inv_session.id,
        name=inv_session.name,
        started_at=inv_session.started_at,
        finished_at=inv_session.finished_at,
        status=inv_session.status,
        scope_type=inv_session.scope_type,
        scope_value=inv_session.scope_value,
        notes=inv_session.notes,
        items=[_item_to_out(it) for it in inv_session.items],
    )


@router.post(
    "/sessions/{session_id}/cancel/",
    response_model=InventorySessionListItem,
    summary="Отменить сеанс инвентаризации",
)
async def cancel_inventory_session(
    session_id: int,
    session: AsyncSession = Depends(get_session),
):
    result = await session.execute(
        select(InventorySession).where(InventorySession.id == session_id)
    )
    inv_session = result.scalar_one_or_none()
    if not inv_session:
        raise HTTPException(status_code=404, detail="Сеанс не найден")
    if inv_session.status != InventoryStatus.ACTIVE:
        raise HTTPException(
            status_code=400, detail="Сеанс уже завершён или отменён"
        )
    inv_session.status = InventoryStatus.CANCELLED
    inv_session.finished_at = now_moscow()
    await session.commit()
    return InventorySessionListItem(
        id=inv_session.id,
        name=inv_session.name,
        started_at=inv_session.started_at,
        finished_at=inv_session.finished_at,
        status=inv_session.status,
        scope_type=inv_session.scope_type,
        scope_value=inv_session.scope_value,
        item_count=0,
        counted_count=0,
    )


# ─── StockMovement ──────────────────────────────────────────────────────────


@router.get(
    "/movements/",
    response_model=List[StockMovementOut],
    summary="История движений товара",
)
async def list_stock_movements(
    autopart_id: Optional[int] = Query(None),
    storage_location_id: Optional[int] = Query(None),
    movement_type: Optional[MovementType] = Query(None),
    sync_status: Optional[SyncStatus] = Query(
        None,
        description="Фильтр по статусу синхронизации с 1С",
    ),
    date_from: Optional[datetime] = Query(
        None, description="Движения с этой даты (включительно)"
    ),
    date_to: Optional[datetime] = Query(
        None, description="Движения по эту дату (включительно)"
    ),
    reference_id: Optional[int] = Query(None),
    reference_type: Optional[str] = Query(None),
    offset: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=500),
    session: AsyncSession = Depends(get_session),
):
    stmt = (
        _movements_query(
            autopart_id=autopart_id,
            storage_location_id=storage_location_id,
            movement_type=movement_type,
            sync_status=sync_status,
            date_from=date_from,
            date_to=date_to,
            reference_id=reference_id,
            reference_type=reference_type,
        )
        .offset(offset)
        .limit(limit)
    )

    movements = (await session.execute(stmt)).scalars().all()
    return [_movement_to_out(m) for m in movements]


@router.post(
    "/movements/",
    response_model=StockMovementOut,
    status_code=status.HTTP_201_CREATED,
    summary="Создать движение товара вручную",
)
async def create_stock_movement(
    data: StockMovementCreate,
    session: AsyncSession = Depends(get_session),
):
    if not (await session.get(AutoPart, data.autopart_id)):
        raise HTTPException(status_code=404, detail="Запчасть не найдена")
    if data.storage_location_id is None:
        raise HTTPException(
            status_code=400,
            detail="Для ручного движения требуется storage_location_id",
        )
    if not (await session.get(StorageLocation, data.storage_location_id)):
        raise HTTPException(
            status_code=404,
            detail="Место хранения не найдено",
        )

    if data.quantity == 0:
        raise HTTPException(
            status_code=400,
            detail="Количество движения не может быть 0",
        )

    try:
        created_movements: list[StockMovement]
        if data.quantity > 0:
            lot = await create_stock_lot(
                session,
                autopart_id=data.autopart_id,
                storage_location_id=data.storage_location_id,
                source_type=LotSourceType.MANUAL,
                quantity=data.quantity,
                received_at=now_moscow(),
            )
            mv = await apply_stock_delta(
                session,
                autopart_id=data.autopart_id,
                storage_location_id=data.storage_location_id,
                quantity_delta=data.quantity,
                movement_type=data.movement_type,
                reference_type="manual_movement",
                notes=data.notes,
                stock_lot_id=lot.id,
                operation_uid=data.operation_uid,
            )
            created_movements = [mv] if mv is not None else []
        else:
            created_movements = await consume_stock_fifo(
                session,
                autopart_id=data.autopart_id,
                storage_location_id=data.storage_location_id,
                quantity=abs(data.quantity),
                movement_type=data.movement_type,
                reference_type="manual_movement",
                notes=data.notes,
            )
            if data.operation_uid and created_movements:
                created_movements[0].operation_uid = data.operation_uid
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    if not created_movements:
        raise HTTPException(
            status_code=400,
            detail="Не удалось создать движение с указанными параметрами",
        )

    movement_ids = [m.id for m in created_movements]
    result = await session.execute(
        select(StockMovement)
        .where(StockMovement.id.in_(movement_ids))
        .options(
            selectinload(StockMovement.autopart).selectinload(AutoPart.brand),
            selectinload(StockMovement.storage_location),
        )
        .order_by(StockMovement.created_at.desc(), StockMovement.id.desc())
    )
    movement = result.scalars().first()
    await session.commit()
    return _movement_to_out(movement)


# ─── 1С integration: движения ───────────────────────────────────────────────
# ВАЖНО: статические пути (/export/, /bulk-sync/) объявлены РАНЬШЕ
# параметрических (/{movement_id}/), иначе FastAPI поймает "export" как int.


@router.get(
    "/movements/export/",
    response_model=MovementsExportOut,
    summary="Выгрузка движений для 1С (только непросинхронизированные)",
    description=(
        "Возвращает движения со статусом `pending` (или другим, если указан "
        "`sync_status`). Используется 1С для периодического получения новых "
        "складских движений. После обработки вызывайте `POST /movements/bulk-sync/`."
    ),
)
async def export_movements_for_1c(
    movement_type: Optional[MovementType] = Query(None),
    sync_status: Optional[SyncStatus] = Query(
        SyncStatus.PENDING,
        description="Статус синхронизации (по умолчанию pending)",
    ),
    date_from: Optional[datetime] = Query(None),
    date_to: Optional[datetime] = Query(None),
    offset: int = Query(0, ge=0),
    limit: int = Query(200, ge=1, le=1000),
    session: AsyncSession = Depends(get_session),
):
    # Считаем total без LIMIT/OFFSET
    count_stmt = (
        _movements_query(
            movement_type=movement_type,
            sync_status=sync_status,
            date_from=date_from,
            date_to=date_to,
        )
        .with_only_columns(func.count())
        .order_by(None)
    )
    total = (await session.execute(count_stmt)).scalar_one()

    rows = (
        (
            await session.execute(
                _movements_query(
                    movement_type=movement_type,
                    sync_status=sync_status,
                    date_from=date_from,
                    date_to=date_to,
                )
                .offset(offset)
                .limit(limit)
            )
        )
        .scalars()
        .all()
    )

    return MovementsExportOut(
        total=total,
        items=[_movement_to_out(m) for m in rows],
    )


@router.patch(
    "/movements/{movement_id}/sync/",
    response_model=StockMovementOut,
    summary="Обновить статус синхронизации движения (вызов из 1С)",
    description=(
        "Обновляет `sync_status`, `external_id` и `synced_at` для одного "
        "движения. При `sync_status=synced` автоматически проставляется "
        "`synced_at = now()`."
    ),
)
async def sync_stock_movement(
    movement_id: int,
    data: MovementSyncUpdate,
    session: AsyncSession = Depends(get_session),
):
    result = await session.execute(
        select(StockMovement)
        .where(StockMovement.id == movement_id)
        .options(
            selectinload(StockMovement.autopart).selectinload(AutoPart.brand),
            selectinload(StockMovement.storage_location),
        )
    )
    movement = result.scalars().first()
    if movement is None:
        raise HTTPException(status_code=404, detail="Движение не найдено")

    movement.sync_status = data.sync_status
    if data.external_id is not None:
        movement.external_id = data.external_id
    if data.sync_status == SyncStatus.SYNCED:
        movement.synced_at = now_moscow()
    else:
        movement.synced_at = None

    await session.commit()
    await session.refresh(movement)
    return _movement_to_out(movement)


@router.post(
    "/movements/bulk-sync/",
    response_model=MovementBulkSyncResult,
    summary="Пакетное подтверждение синхронизации из 1С",
    description=(
        "Обновляет статусы сразу для нескольких движений. "
        "Возвращает количество обновлённых записей и список ID не найденных."
    ),
)
async def bulk_sync_movements(
    data: MovementBulkSyncRequest,
    session: AsyncSession = Depends(get_session),
):
    ids = [item.id for item in data.items]
    existing = (
        (
            await session.execute(
                select(StockMovement.id).where(StockMovement.id.in_(ids))
            )
        )
        .scalars()
        .all()
    )
    existing_set = set(existing)
    not_found = [i for i in ids if i not in existing_set]

    now = now_moscow()
    updated = 0
    for item in data.items:
        if item.id not in existing_set:
            continue
        values: dict = {"sync_status": item.sync_status}
        if item.external_id is not None:
            values["external_id"] = item.external_id
        if item.sync_status == SyncStatus.SYNCED:
            values["synced_at"] = now
        else:
            values["synced_at"] = None
        await session.execute(
            update(StockMovement)
            .where(StockMovement.id == item.id)
            .values(**values)
        )
        updated += 1

    await session.commit()
    return MovementBulkSyncResult(updated=updated, not_found=not_found)


@router.get(
    "/movements/{movement_id}/",
    response_model=StockMovementOut,
    summary="Получить одно движение по ID",
)
async def get_stock_movement(
    movement_id: int,
    session: AsyncSession = Depends(get_session),
):
    result = await session.execute(
        select(StockMovement)
        .where(StockMovement.id == movement_id)
        .options(
            selectinload(StockMovement.autopart).selectinload(AutoPart.brand),
            selectinload(StockMovement.storage_location),
        )
    )
    movement = result.scalars().first()
    if movement is None:
        raise HTTPException(status_code=404, detail="Движение не найдено")
    return _movement_to_out(movement)


# ─── Transfer ───────────────────────────────────────────────────────────────


@router.post(
    "/transfer/",
    response_model=TransferResult,
    status_code=status.HTTP_201_CREATED,
    summary="Переместить N единиц товара между ячейками",
)
async def transfer_autopart(
    data: TransferRequest,
    session: AsyncSession = Depends(get_session),
):
    """
    Moves `quantity` units of an autopart
    from one storage location to another:
    1. Checks source StockByLocation has enough stock.
    2. Decreases source quantity (removes record + M2M if reaches 0).
    3. Increases destination quantity (creates record + M2M if new).
    4. Creates TRANSFER_OUT and TRANSFER_IN StockMovement records.
    """
    if data.from_location_id == data.to_location_id:
        raise HTTPException(
            status_code=400, detail="Место-источник и назначение совпадают"
        )

    # ── Validate locations ──────────────────────────────────────────────────
    locs = (
        (
            await session.execute(
                select(StorageLocation).where(
                    StorageLocation.id.in_(
                        [data.from_location_id, data.to_location_id]
                    )
                )
            )
        )
        .scalars()
        .all()
    )
    loc_map = {loc.id: loc for loc in locs}

    if data.from_location_id not in loc_map:
        raise HTTPException(
            status_code=404, detail="Место-источник не найдено"
        )
    if data.to_location_id not in loc_map:
        raise HTTPException(
            status_code=404, detail="Место-назначение не найдено"
        )

    # ── Check source StockByLocation ─────────────────────────────────────────
    src_sbl_result = await session.execute(
        select(StockByLocation).where(
            StockByLocation.autopart_id == data.autopart_id,
            StockByLocation.storage_location_id == data.from_location_id,
        )
    )
    src_sbl = src_sbl_result.scalar_one_or_none()
    if not src_sbl or src_sbl.quantity < data.quantity:
        available = src_sbl.quantity if src_sbl else 0
        raise HTTPException(
            status_code=400,
            detail=(
                f"Недостаточно товара в "
                f"«{loc_map[data.from_location_id].name}»: "
                f"доступно {available}, запрошено {data.quantity}"
            ),
        )

    # ── Capacity check for destination ───────────────────────────────────────
    dest_loc = loc_map[data.to_location_id]
    dest_sbl_result = await session.execute(
        select(StockByLocation).where(
            StockByLocation.autopart_id == data.autopart_id,
            StockByLocation.storage_location_id == data.to_location_id,
        )
    )
    dest_sbl = dest_sbl_result.scalar_one_or_none()

    if dest_loc.capacity is not None and dest_sbl is None:
        # new SKU coming in — check SKU count
        current_sku_count = (
            await session.execute(
                select(func.count())
                .select_from(StockByLocation)
                .where(
                    StockByLocation.storage_location_id == data.to_location_id
                )
            )
        ).scalar_one()
        if current_sku_count >= dest_loc.capacity:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"Место «{dest_loc.name}» заполнено "
                    f"({current_sku_count}/{dest_loc.capacity} SKU)"
                ),
            )

    from_name = loc_map[data.from_location_id].name
    to_name = loc_map[data.to_location_id].name
    note = data.notes or f"Перемещение {from_name} → {to_name}"

    # Переносим лоты (ГТД) между ячейками (flush внутри функции)
    transfer_result = await transfer_stock_with_lot_trace(
        session,
        autopart_id=data.autopart_id,
        from_location_id=data.from_location_id,
        to_location_id=data.to_location_id,
        quantity=data.quantity,
        notes=note,
    )

    await session.commit()

    return TransferResult(
        autopart_id=data.autopart_id,
        from_location_id=data.from_location_id,
        to_location_id=data.to_location_id,
        movement_out_id=transfer_result["movement_out_id"],
        movement_in_id=transfer_result["movement_in_id"],
    )


# ─── Stock Lots (GTD / партионный учёт) ────────────────────────────────────


def _lot_to_out(lot: StockLot) -> StockLotOut:
    loc = getattr(lot, "storage_location", None)
    autopart = getattr(lot, "autopart", None)
    brand = getattr(autopart, "brand", None) if autopart else None
    changed_by = getattr(lot, "role_changed_by_user", None)
    return StockLotOut(
        id=lot.id,
        autopart_id=lot.autopart_id,
        storage_location_id=lot.storage_location_id,
        storage_location_name=loc.name if loc else None,
        autopart_oem=autopart.oem_number if autopart else None,
        autopart_name=autopart.name if autopart else None,
        autopart_brand=brand.name if brand else None,
        source_type=lot.source_type,
        inventory_role=lot.inventory_role,
        role_source=lot.role_source,
        role_rule_reference=lot.role_rule_reference,
        role_changed_by_user_id=lot.role_changed_by_user_id,
        role_changed_by_name=(
            changed_by.name or changed_by.email if changed_by else None
        ),
        role_changed_at=lot.role_changed_at,
        role_change_reason=lot.role_change_reason,
        gtd_number=lot.gtd_number,
        country_code=lot.country_code,
        country_name=lot.country_name,
        initial_quantity=lot.initial_quantity,
        remaining_quantity=lot.remaining_quantity,
        cost_price=lot.cost_price,
        source_receipt_id=lot.source_receipt_id,
        source_receipt_item_id=lot.source_receipt_item_id,
        source_document_item_id=lot.source_document_item_id,
        external_id=lot.external_id,
        sync_status=lot.sync_status,
        received_at=lot.received_at,
        created_at=lot.created_at,
    )


@router.get(
    "/autoparts/{autopart_id}/lots",
    response_model=List[StockLotOut],
    summary="Партии (лоты) по артикулу",
)
async def get_autopart_lots(
    autopart_id: int,
    storage_location_id: Optional[int] = Query(default=None),
    only_active: bool = Query(
        default=False, description="Только с остатком > 0"
    ),
    session: AsyncSession = Depends(get_session),
):
    lots = await get_lots_for_autopart(
        session,
        autopart_id=autopart_id,
        storage_location_id=storage_location_id,
        only_active=only_active,
    )
    return [_lot_to_out(lot) for lot in lots]


@router.get(
    "/gtd-report",
    summary="Отчёт по ГТД: приход, отгрузка, остаток и поставщики без ГТД",
)
async def gtd_report_endpoint(
    gtd_number: Optional[str] = Query(default=None),
    provider_id: Optional[int] = Query(default=None),
    only_remaining: bool = Query(default=False),
    date_from: Optional[date] = Query(default=None),
    date_to: Optional[date] = Query(default=None),
    limit: int = Query(default=500, ge=1, le=2000),
    offset: int = Query(default=0, ge=0),
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.services.gtd_report import build_gtd_report

    return await build_gtd_report(
        session,
        gtd_number=gtd_number,
        provider_id=provider_id,
        only_remaining=only_remaining,
        date_from=date_from,
        date_to=date_to,
        limit=limit,
        offset=offset,
    )


@router.get(
    "/lots",
    response_model=List[StockLotOut],
    summary="Список партий с фильтрацией",
)
async def list_stock_lots(
    autopart_id: Optional[int] = Query(default=None),
    storage_location_id: Optional[int] = Query(default=None),
    gtd_number: Optional[str] = Query(default=None),
    source_receipt_id: Optional[int] = Query(default=None),
    inventory_role: Optional[StockLotRole] = Query(default=None),
    only_active: bool = Query(default=False),
    limit: int = Query(default=100, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
    session: AsyncSession = Depends(get_session),
):
    from sqlalchemy import asc as _asc

    stmt = select(StockLot).options(
        selectinload(StockLot.autopart).selectinload(AutoPart.brand),
        selectinload(StockLot.storage_location),
        selectinload(StockLot.role_changed_by_user),
    )
    if autopart_id is not None:
        stmt = stmt.where(StockLot.autopart_id == autopart_id)
    if storage_location_id is not None:
        stmt = stmt.where(StockLot.storage_location_id == storage_location_id)
    if gtd_number is not None:
        stmt = stmt.where(StockLot.gtd_number.ilike(f"%{gtd_number}%"))
    if source_receipt_id is not None:
        stmt = stmt.where(StockLot.source_receipt_id == source_receipt_id)
    if inventory_role is not None:
        stmt = stmt.where(StockLot.inventory_role == inventory_role)
    if only_active:
        stmt = stmt.where(StockLot.remaining_quantity > 0)
    stmt = stmt.order_by(_asc(StockLot.received_at), _asc(StockLot.id))
    stmt = stmt.offset(offset).limit(limit)
    lots = (await session.execute(stmt)).scalars().all()
    return [_lot_to_out(lot) for lot in lots]


@router.get(
    "/lots/{lot_id}",
    response_model=StockLotOut,
    summary="Партия по ID",
)
async def get_stock_lot(
    lot_id: int,
    session: AsyncSession = Depends(get_session),
):
    lot = (
        await session.execute(
            select(StockLot)
            .where(StockLot.id == lot_id)
            .options(
                selectinload(StockLot.autopart).selectinload(AutoPart.brand),
                selectinload(StockLot.storage_location),
                selectinload(StockLot.role_changed_by_user),
            )
        )
    ).scalar_one_or_none()
    if lot is None:
        raise HTTPException(status_code=404, detail="Партия не найдена")
    return _lot_to_out(lot)


@router.patch(
    "/lots/{lot_id}/role",
    response_model=StockLotOut,
    summary="Изменить хозяйственную роль партии",
)
async def update_stock_lot_role(
    lot_id: int,
    data: StockLotRoleUpdate,
    current_user: User = Depends(require_admin),
    session: AsyncSession = Depends(get_session),
):
    try:
        await change_stock_lot_role(
            session,
            lot_id=lot_id,
            new_role=data.inventory_role,
            changed_by_user_id=current_user.id,
            reason=data.reason,
            rule_reference=data.rule_reference,
        )
        await session.commit()
    except LookupError as exc:
        await session.rollback()
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        await session.rollback()
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    return await get_stock_lot(lot_id=lot_id, session=session)


@router.get(
    "/lots/{lot_id}/role-history",
    response_model=List[StockLotRoleChangeOut],
    summary="История хозяйственной роли партии",
)
async def get_stock_lot_role_history(
    lot_id: int,
    session: AsyncSession = Depends(get_session),
):
    if await session.get(StockLot, lot_id) is None:
        raise HTTPException(status_code=404, detail="Партия не найдена")
    changes = (
        await session.execute(
            select(StockLotRoleChange)
            .where(StockLotRoleChange.stock_lot_id == lot_id)
            .options(selectinload(StockLotRoleChange.changed_by_user))
            .order_by(
                StockLotRoleChange.changed_at.desc(),
                StockLotRoleChange.id.desc(),
            )
        )
    ).scalars().all()
    return [
        StockLotRoleChangeOut(
            id=change.id,
            stock_lot_id=change.stock_lot_id,
            old_role=change.old_role,
            new_role=change.new_role,
            source=change.source,
            rule_reference=change.rule_reference,
            reason=change.reason,
            changed_by_user_id=change.changed_by_user_id,
            changed_by_name=(
                change.changed_by_user.name or change.changed_by_user.email
                if change.changed_by_user
                else None
            ),
            changed_at=change.changed_at,
        )
        for change in changes
    ]


# ─── DragonZap production waves ────────────────────────────────────────────


@router.get(
    "/production-waves/eligible",
    response_model=ProductionWaveEligibleListOut,
    summary="Строки заказов, доступные для новой волны DragonZap",
)
async def get_production_wave_eligible_rows(
    warehouse_id: Optional[int] = Query(default=None),
    limit: int = Query(default=200, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    session: AsyncSession = Depends(get_session),
):
    rows, total = await list_eligible_demands(
        session,
        warehouse_id=warehouse_id,
        limit=limit,
        offset=offset,
    )
    return ProductionWaveEligibleListOut(
        items=[ProductionWaveEligibleRowOut(**row) for row in rows],
        total=total,
    )


@router.get(
    "/production-waves",
    response_model=ProductionWaveListOut,
    summary="Производственные волны DragonZap",
)
async def get_production_waves(
    wave_status: Optional[ProductionWaveStatus] = Query(
        default=None,
        alias="status",
    ),
    limit: int = Query(default=50, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    session: AsyncSession = Depends(get_session),
):
    waves, total = await list_production_waves(
        session,
        status=wave_status,
        limit=limit,
        offset=offset,
    )
    return ProductionWaveListOut(
        items=[ProductionWaveOut(**production_wave_to_dict(wave)) for wave in waves],
        total=total,
    )


@router.post(
    "/production-waves",
    response_model=ProductionWaveOut,
    status_code=status.HTTP_201_CREATED,
    summary="Сформировать черновик волны из клиентских заказов",
)
async def post_production_wave(
    data: ProductionWaveCreate,
    current_user: User = Depends(get_current_user),
    session: AsyncSession = Depends(get_session),
):
    try:
        wave = await create_production_wave(
            session,
            stock_order_item_ids=data.stock_order_item_ids,
            warehouse_id=data.warehouse_id,
            cutoff_at=data.cutoff_at,
            notes=data.notes,
            user_id=current_user.id,
        )
        await session.commit()
        wave = await get_production_wave(session, wave.id)
    except LookupError as exc:
        await session.rollback()
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        await session.rollback()
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return ProductionWaveOut(**production_wave_to_dict(wave))


@router.get(
    "/production-waves/{wave_id}",
    response_model=ProductionWaveOut,
    summary="Карточка производственной волны",
)
async def get_production_wave_by_id(
    wave_id: int,
    session: AsyncSession = Depends(get_session),
):
    try:
        wave = await get_production_wave(session, wave_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return ProductionWaveOut(**production_wave_to_dict(wave))


def _production_wave_label_out(label) -> ProductionWaveLabelOut:
    printed_by = label.last_printed_by_user
    return ProductionWaveLabelOut(
        id=label.id,
        wave_id=label.wave_id,
        wave_item_id=label.wave_item_id,
        wave_demand_id=label.wave_demand_id,
        sequence_number=label.sequence_number,
        total_labels=label.total_labels,
        quantity=label.quantity,
        requested_brand=label.requested_brand,
        requested_oem=label.requested_oem,
        requested_name=label.requested_name,
        customer_name=label.customer_name,
        order_number=label.order_number,
        order_date=label.order_date,
        barcode=label.barcode,
        status=label.status,
        print_count=label.print_count,
        last_printed_at=label.last_printed_at,
        last_printed_by_name=(
            printed_by.name or printed_by.email if printed_by else None
        ),
        last_print_reason=label.last_print_reason,
        created_at=label.created_at,
        print_history=[
            {
                "id": event.id,
                "print_number": event.print_number,
                "printed_at": event.printed_at,
                "printed_by_name": (
                    event.printed_by_user.name or event.printed_by_user.email
                    if event.printed_by_user
                    else None
                ),
                "reason": event.reason,
            }
            for event in label.print_events
        ],
    )


@router.get(
    "/production-waves/{wave_id}/labels",
    response_model=list[ProductionWaveLabelOut],
    summary="Этикетки 58x40 для производственной волны",
)
async def get_production_wave_labels_route(
    wave_id: int,
    session: AsyncSession = Depends(get_session),
):
    try:
        labels = await list_production_wave_labels(session, wave_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return [_production_wave_label_out(label) for label in labels]


@router.post(
    "/production-waves/{wave_id}/labels/printed",
    response_model=list[ProductionWaveLabelOut],
    summary="Зафиксировать первую или повторную печать этикеток",
)
async def mark_production_wave_labels_printed_route(
    wave_id: int,
    data: ProductionWaveLabelPrintRequest,
    current_user: User = Depends(get_current_user),
    session: AsyncSession = Depends(get_session),
):
    try:
        labels = await mark_production_wave_labels_printed(
            session,
            wave_id=wave_id,
            label_ids=data.label_ids,
            user_id=current_user.id,
            reason=data.reason,
        )
        await session.commit()
    except LookupError as exc:
        await session.rollback()
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        await session.rollback()
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return [_production_wave_label_out(label) for label in labels]


def _adhoc_label_print_event_out(event: AdHocLabelPrintEvent) -> AdHocLabelPrintEventOut:
    printed_by = getattr(event, "printed_by_user", None)
    return AdHocLabelPrintEventOut(
        id=event.id,
        kind=event.kind,
        autopart_id=event.autopart_id,
        storage_location_id=event.storage_location_id,
        items=event.items or [],
        total_labels=event.total_labels,
        printed_by_name=getattr(printed_by, "name", None),
        printed_at=event.printed_at,
    )


async def _record_adhoc_label_print(
    session: AsyncSession,
    *,
    kind: str,
    data: AdHocLabelPrintRequest,
    user_id: int,
) -> AdHocLabelPrintEvent:
    if not data.items:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Список этикеток пуст",
        )
    total = sum(max(1, int(item.copies or 1)) for item in data.items)
    event = AdHocLabelPrintEvent(
        kind=kind,
        autopart_id=data.autopart_id,
        storage_location_id=data.storage_location_id,
        items=[item.model_dump() for item in data.items],
        total_labels=total,
        printed_by_user_id=user_id,
    )
    session.add(event)
    await session.commit()
    await session.refresh(event, attribute_names=["printed_by_user"])
    return event


@router.post(
    "/labels/product/print-events",
    response_model=AdHocLabelPrintEventOut,
    summary="Записать печать товарных этикеток",
)
async def record_product_label_print(
    data: AdHocLabelPrintRequest,
    current_user: User = Depends(get_current_user),
    session: AsyncSession = Depends(get_session),
):
    event = await _record_adhoc_label_print(
        session, kind="product", data=data, user_id=current_user.id
    )
    return _adhoc_label_print_event_out(event)


@router.post(
    "/labels/location/print-events",
    response_model=AdHocLabelPrintEventOut,
    summary="Записать печать бирки места хранения",
)
async def record_location_label_print(
    data: AdHocLabelPrintRequest,
    current_user: User = Depends(get_current_user),
    session: AsyncSession = Depends(get_session),
):
    event = await _record_adhoc_label_print(
        session, kind="location", data=data, user_id=current_user.id
    )
    return _adhoc_label_print_event_out(event)


@router.get(
    "/labels/print-events",
    response_model=list[AdHocLabelPrintEventOut],
    summary="Журнал печати товарных этикеток и бирок мест хранения",
)
async def list_adhoc_label_print_events(
    kind: Optional[str] = Query(default=None, pattern="^(product|location)$"),
    autopart_id: Optional[int] = Query(default=None),
    storage_location_id: Optional[int] = Query(default=None),
    limit: int = Query(default=100, ge=1, le=500),
    session: AsyncSession = Depends(get_session),
):
    stmt = select(AdHocLabelPrintEvent).order_by(
        AdHocLabelPrintEvent.printed_at.desc()
    )
    if kind:
        stmt = stmt.where(AdHocLabelPrintEvent.kind == kind)
    if autopart_id is not None:
        stmt = stmt.where(AdHocLabelPrintEvent.autopart_id == autopart_id)
    if storage_location_id is not None:
        stmt = stmt.where(
            AdHocLabelPrintEvent.storage_location_id == storage_location_id
        )
    stmt = stmt.limit(limit)
    events = (await session.execute(stmt)).scalars().all()
    return [_adhoc_label_print_event_out(event) for event in events]


async def _run_wave_action(
    session: AsyncSession,
    action,
    *,
    wave_id: int,
    user_id: Optional[int] = None,
) -> ProductionWaveOut:
    try:
        if user_id is None:
            wave = await action(session, wave_id)
        else:
            wave = await action(session, wave_id=wave_id, user_id=user_id)
        await session.commit()
        wave = await get_production_wave(session, wave.id)
    except LookupError as exc:
        await session.rollback()
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        await session.rollback()
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return ProductionWaveOut(**production_wave_to_dict(wave))


@router.post(
    "/production-waves/{wave_id}/replan",
    response_model=ProductionWaveOut,
    summary="Пересчитать FIFO-план черновика",
)
async def replan_production_wave_route(
    wave_id: int,
    session: AsyncSession = Depends(get_session),
):
    return await _run_wave_action(
        session,
        replan_production_wave,
        wave_id=wave_id,
    )


@router.post(
    "/production-waves/{wave_id}/plan",
    response_model=ProductionWaveOut,
    summary="Зафиксировать план и резерв партий",
)
async def plan_production_wave_route(
    wave_id: int,
    current_user: User = Depends(get_current_user),
    session: AsyncSession = Depends(get_session),
):
    return await _run_wave_action(
        session,
        schedule_production_wave,
        wave_id=wave_id,
        user_id=current_user.id,
    )


@router.post(
    "/production-waves/{wave_id}/start",
    response_model=ProductionWaveOut,
    summary="Запустить переупаковку по волне",
)
async def start_production_wave_route(
    wave_id: int,
    current_user: User = Depends(get_current_user),
    session: AsyncSession = Depends(get_session),
):
    return await _run_wave_action(
        session,
        start_production_wave,
        wave_id=wave_id,
        user_id=current_user.id,
    )


@router.post(
    "/production-waves/{wave_id}/complete",
    response_model=ProductionWaveOut,
    summary="Провести списание материала и выпуск DragonZap",
)
async def complete_production_wave_route(
    wave_id: int,
    current_user: User = Depends(get_current_user),
    session: AsyncSession = Depends(get_session),
):
    return await _run_wave_action(
        session,
        complete_production_wave,
        wave_id=wave_id,
        user_id=current_user.id,
    )


@router.post(
    "/production-waves/{wave_id}/cancel",
    response_model=ProductionWaveOut,
    summary="Отменить волну до фактического выпуска",
)
async def cancel_production_wave_route(
    wave_id: int,
    current_user: User = Depends(get_current_user),
    session: AsyncSession = Depends(get_session),
):
    return await _run_wave_action(
        session,
        cancel_production_wave,
        wave_id=wave_id,
        user_id=current_user.id,
    )


# ─── DragonZap production groups ───────────────────────────────────────────


async def _production_group_out(
    session: AsyncSession,
    group_id: int,
) -> DragonzapProductionGroupOut:
    items, _ = await list_production_groups(
        session,
        group_id=group_id,
        limit=1,
    )
    if not items:
        raise HTTPException(status_code=404, detail="Группа выпуска не найдена")
    return DragonzapProductionGroupOut(**items[0])


@router.get(
    "/production-groups",
    response_model=DragonzapProductionGroupListOut,
    summary="Группы выпуска DragonZap из подтверждённых кроссов",
)
async def get_dragonzap_production_groups(
    q: Optional[str] = Query(default=None, max_length=120),
    is_active: Optional[bool] = Query(default=None),
    limit: int = Query(default=20, ge=1, le=50),
    offset: int = Query(default=0, ge=0),
    session: AsyncSession = Depends(get_session),
):
    created, _ = await sync_production_groups(session)
    if created:
        await session.commit()
    items, total = await list_production_groups(
        session,
        query=q,
        is_active=is_active,
        limit=limit,
        offset=offset,
    )
    return DragonzapProductionGroupListOut(
        items=[DragonzapProductionGroupOut(**item) for item in items],
        total=total,
        synced_groups=created,
    )


@router.post(
    "/production-groups/sync",
    response_model=DragonzapProductionGroupSyncOut,
    summary="Обновить группы выпуска из каталога кроссов",
)
async def sync_dragonzap_production_groups(
    current_user: User = Depends(require_admin),
    session: AsyncSession = Depends(get_session),
):
    created, total = await sync_production_groups(
        session,
        user_id=current_user.id,
    )
    await session.commit()
    return DragonzapProductionGroupSyncOut(created=created, total=total)


@router.get(
    "/production-groups/{group_id}",
    response_model=DragonzapProductionGroupOut,
    summary="Группа выпуска DragonZap",
)
async def get_dragonzap_production_group(
    group_id: int,
    session: AsyncSession = Depends(get_session),
):
    return await _production_group_out(session, group_id)


@router.patch(
    "/production-groups/{group_id}",
    response_model=DragonzapProductionGroupOut,
    summary="Изменить настройки группы выпуска",
)
async def patch_dragonzap_production_group(
    group_id: int,
    data: DragonzapProductionGroupUpdate,
    current_user: User = Depends(require_admin),
    session: AsyncSession = Depends(get_session),
):
    try:
        await update_production_group(
            session,
            group_id=group_id,
            values=data.model_dump(exclude_unset=True),
            user_id=current_user.id,
        )
        await session.commit()
    except LookupError as exc:
        await session.rollback()
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return await _production_group_out(session, group_id)


@router.put(
    "/production-groups/{group_id}/materials/{material_autopart_id}",
    response_model=DragonzapProductionGroupOut,
    summary="Настроить материал группы выпуска",
)
async def put_dragonzap_production_material(
    group_id: int,
    material_autopart_id: int,
    data: DragonzapProductionMaterialUpdate,
    current_user: User = Depends(require_admin),
    session: AsyncSession = Depends(get_session),
):
    try:
        await upsert_material_override(
            session,
            group_id=group_id,
            material_autopart_id=material_autopart_id,
            values=data.model_dump(),
            user_id=current_user.id,
        )
        await session.commit()
    except LookupError as exc:
        await session.rollback()
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        await session.rollback()
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return await _production_group_out(session, group_id)


@router.delete(
    "/production-groups/{group_id}/materials/{material_autopart_id}",
    response_model=DragonzapProductionGroupOut,
    summary="Сбросить ручную настройку материала",
)
async def reset_dragonzap_production_material(
    group_id: int,
    material_autopart_id: int,
    _current_user: User = Depends(require_admin),
    session: AsyncSession = Depends(get_session),
):
    if await session.get(DragonzapProductionGroup, group_id) is None:
        raise HTTPException(status_code=404, detail="Группа выпуска не найдена")
    await delete_material_override(
        session,
        group_id=group_id,
        material_autopart_id=material_autopart_id,
    )
    await session.commit()
    return await _production_group_out(session, group_id)


# ─── StockDocument (ручные документы оприходования / списания) ─────────────


def _doc_item_to_out(item: StockDocumentItem) -> StockDocumentItemOut:
    ap = getattr(item, "autopart", None)
    loc = getattr(item, "storage_location", None)
    return StockDocumentItemOut(
        id=item.id,
        document_id=item.document_id,
        autopart_id=item.autopart_id,
        storage_location_id=item.storage_location_id,
        quantity=item.quantity,
        cost_price=item.cost_price,
        gtd_number=item.gtd_number,
        country_code=item.country_code,
        country_name=item.country_name,
        lot_id=item.lot_id,
        notes=item.notes,
        autopart_oem=ap.oem_number if ap else None,
        autopart_name=ap.name if ap else None,
        autopart_brand=ap.brand.name if (ap and ap.brand) else None,
        storage_location_name=loc.name if loc else None,
    )


def _doc_to_out(doc: StockDocument) -> StockDocumentOut:
    wh = getattr(doc, "warehouse", None)
    return StockDocumentOut(
        id=doc.id,
        doc_type=doc.doc_type,
        status=doc.status,
        document_number=doc.document_number,
        document_date=doc.document_date,
        warehouse_id=doc.warehouse_id,
        warehouse_name=wh.name if wh else None,
        reason=doc.reason,
        notes=doc.notes,
        external_id=doc.external_id,
        sync_status=doc.sync_status,
        created_at=doc.created_at,
        posted_at=doc.posted_at,
        items=[_doc_item_to_out(i) for i in (doc.items or [])],
    )


def _doc_to_list_item(doc: StockDocument) -> StockDocumentListItem:
    wh = getattr(doc, "warehouse", None)
    return StockDocumentListItem(
        id=doc.id,
        doc_type=doc.doc_type,
        status=doc.status,
        document_number=doc.document_number,
        document_date=doc.document_date,
        warehouse_id=doc.warehouse_id,
        warehouse_name=wh.name if wh else None,
        reason=doc.reason,
        item_count=len(doc.items or []),
        external_id=doc.external_id,
        sync_status=doc.sync_status,
        created_at=doc.created_at,
        posted_at=doc.posted_at,
    )


@router.get(
    "/documents/",
    response_model=List[StockDocumentListItem],
    summary="Список документов ручного оприходования / списания",
)
async def list_stock_documents(
    doc_type: Optional[str] = Query(None),
    status: Optional[str] = Query(None),
    warehouse_id: Optional[int] = Query(None),
    offset: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=200),
    db: AsyncSession = Depends(get_session),
):
    stmt = (
        select(StockDocument)
        .order_by(StockDocument.document_date.desc(), StockDocument.id.desc())
        .offset(offset)
        .limit(limit)
    )
    if doc_type:
        stmt = stmt.where(StockDocument.doc_type == doc_type)
    if status:
        stmt = stmt.where(StockDocument.status == status)
    if warehouse_id:
        stmt = stmt.where(StockDocument.warehouse_id == warehouse_id)
    docs = (await db.execute(stmt)).scalars().all()

    return [_doc_to_list_item(doc) for doc in docs]


@router.post(
    "/documents/",
    response_model=StockDocumentOut,
    status_code=status.HTTP_201_CREATED,
    summary="Создать документ оприходования или списания (черновик)",
)
async def create_stock_document(
    data: StockDocumentCreate,
    db: AsyncSession = Depends(get_session),
):
    doc = StockDocument(
        doc_type=data.doc_type,
        status=StockDocumentStatus.DRAFT,
        document_number=data.document_number,
        document_date=data.document_date or now_moscow(),
        warehouse_id=data.warehouse_id,
        reason=data.reason,
        notes=data.notes,
        external_id=data.external_id,
    )
    db.add(doc)
    await db.flush()

    for item_data in data.items:
        item = StockDocumentItem(
            document_id=doc.id,
            autopart_id=item_data.autopart_id,
            storage_location_id=item_data.storage_location_id,
            quantity=item_data.quantity,
            cost_price=item_data.cost_price,
            gtd_number=item_data.gtd_number,
            country_code=item_data.country_code,
            country_name=item_data.country_name,
            notes=item_data.notes,
        )
        db.add(item)

    await db.flush()

    # Reload with relationships
    stmt = (
        select(StockDocument)
        .options(selectinload(StockDocument.items))
        .where(StockDocument.id == doc.id)
    )
    doc = (await db.execute(stmt)).scalar_one()
    await db.commit()
    return _doc_to_out(doc)


@router.get(
    "/documents/{doc_id}",
    response_model=StockDocumentOut,
    summary="Документ оприходования / списания по ID",
)
async def get_stock_document(
    doc_id: int,
    db: AsyncSession = Depends(get_session),
):
    stmt = (
        select(StockDocument)
        .options(
            selectinload(StockDocument.items)
            .selectinload(StockDocumentItem.autopart)
            .selectinload(AutoPart.brand),
            selectinload(StockDocument.items).selectinload(
                StockDocumentItem.storage_location
            ),
        )
        .where(StockDocument.id == doc_id)
    )
    doc = (await db.execute(stmt)).scalar_one_or_none()
    if doc is None:
        raise HTTPException(status_code=404, detail="Документ не найден")
    return _doc_to_out(doc)


@router.patch(
    "/documents/{doc_id}",
    response_model=StockDocumentOut,
    summary="Обновить реквизиты черновика или распроведённого документа",
)
async def update_stock_document(
    doc_id: int,
    data: StockDocumentUpdate,
    db: AsyncSession = Depends(get_session),
):
    stmt = (
        select(StockDocument)
        .options(selectinload(StockDocument.items))
        .where(StockDocument.id == doc_id)
    )
    doc = (await db.execute(stmt)).scalar_one_or_none()
    if doc is None:
        raise HTTPException(status_code=404, detail="Документ не найден")
    if doc.status not in (
        StockDocumentStatus.DRAFT, StockDocumentStatus.CANCELLED,
    ):
        raise HTTPException(
            status_code=400,
            detail="Редактировать можно черновик или распроведённый документ",
        )
    for field, value in data.model_dump(exclude_unset=True).items():
        setattr(doc, field, value)
    await db.commit()
    return _doc_to_out(doc)


@router.post(
    "/documents/{doc_id}/items",
    response_model=StockDocumentItemOut,
    status_code=status.HTTP_201_CREATED,
    summary="Добавить строку в черновик или распроведённый документ",
)
async def add_document_item(
    doc_id: int,
    data: StockDocumentItemCreate,
    db: AsyncSession = Depends(get_session),
):
    doc = await db.get(StockDocument, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Документ не найден")
    if doc.status not in (
        StockDocumentStatus.DRAFT, StockDocumentStatus.CANCELLED,
    ):
        raise HTTPException(
            status_code=400, detail="Документ уже проведён"
        )

    item = StockDocumentItem(
        document_id=doc_id,
        autopart_id=data.autopart_id,
        storage_location_id=data.storage_location_id,
        quantity=data.quantity,
        cost_price=data.cost_price,
        gtd_number=data.gtd_number,
        country_code=data.country_code,
        country_name=data.country_name,
        notes=data.notes,
    )
    db.add(item)
    await db.flush()

    # Reload with relationships
    stmt = (
        select(StockDocumentItem)
        .options(
            selectinload(StockDocumentItem.autopart).selectinload(
                AutoPart.brand
            ),
            selectinload(StockDocumentItem.storage_location),
        )
        .where(StockDocumentItem.id == item.id)
    )
    item = (await db.execute(stmt)).scalar_one()
    await db.commit()
    return _doc_item_to_out(item)


@router.patch(
    "/documents/{doc_id}/items/{item_id}",
    response_model=StockDocumentItemOut,
    summary="Обновить строку черновика или распроведённого документа",
)
async def update_document_item(
    doc_id: int,
    item_id: int,
    data: StockDocumentItemUpdate,
    db: AsyncSession = Depends(get_session),
):
    doc = await db.get(StockDocument, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Документ не найден")
    if doc.status not in (
        StockDocumentStatus.DRAFT, StockDocumentStatus.CANCELLED,
    ):
        raise HTTPException(
            status_code=400, detail="Документ уже проведён"
        )

    stmt = (
        select(StockDocumentItem)
        .options(
            selectinload(StockDocumentItem.autopart).selectinload(
                AutoPart.brand
            ),
            selectinload(StockDocumentItem.storage_location),
        )
        .where(
            StockDocumentItem.id == item_id,
            StockDocumentItem.document_id == doc_id,
        )
    )
    item = (await db.execute(stmt)).scalar_one_or_none()
    if item is None:
        raise HTTPException(status_code=404, detail="Строка не найдена")

    for field, value in data.model_dump(exclude_unset=True).items():
        setattr(item, field, value)
    await db.commit()
    return _doc_item_to_out(item)


@router.delete(
    "/documents/{doc_id}/items/{item_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Удалить строку черновика или распроведённого документа",
)
async def delete_document_item(
    doc_id: int,
    item_id: int,
    db: AsyncSession = Depends(get_session),
):
    doc = await db.get(StockDocument, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Документ не найден")
    if doc.status not in (
        StockDocumentStatus.DRAFT, StockDocumentStatus.CANCELLED,
    ):
        raise HTTPException(
            status_code=400, detail="Документ уже проведён"
        )

    item = await db.get(StockDocumentItem, item_id)
    if item is None or item.document_id != doc_id:
        raise HTTPException(status_code=404, detail="Строка не найдена")
    await db.delete(item)
    await db.commit()


@router.post(
    "/documents/{doc_id}/post",
    summary="Провести документ — обновить остатки",
)
async def post_document(
    doc_id: int,
    db: AsyncSession = Depends(get_session),
):
    try:
        result = await post_stock_document(db, document_id=doc_id)
    except LookupError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    await db.commit()
    return result


@router.post(
    "/documents/{doc_id}/unpost",
    summary="Распровести документ — отменить изменения остатков",
)
async def unpost_document(
    doc_id: int,
    db: AsyncSession = Depends(get_session),
):
    try:
        result = await unpost_stock_document(db, document_id=doc_id)
    except LookupError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    await db.commit()
    return result


@router.delete(
    "/documents/{doc_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Удалить черновик",
)
async def delete_stock_document(
    doc_id: int,
    db: AsyncSession = Depends(get_session),
):
    doc = await db.get(StockDocument, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Документ не найден")
    if doc.status == StockDocumentStatus.POSTED:
        raise HTTPException(
            status_code=400,
            detail="Нельзя удалить проведённый документ. "
            "Сначала распроведите.",
        )
    await db.delete(doc)
    await db.commit()


# ─── Admin / backfill ────────────────────────────────────────────────────────


@router.post(
    "/admin/backfill-lots",
    response_model=BackfillResult,
    summary="Backfill: создать opening_balance лоты для товара без партий",
    description=(
        "Одноразовая операция — создаёт лоты с source_type=opening_balance "
        "для всех позиций StockByLocation, у которых нет активных лотов. "
        "Безопасно запускать повторно: "
        "позиции с уже покрытым остатком пропускаются."
    ),
)
async def run_backfill_lots(
    db: AsyncSession = Depends(get_session),
):
    result = await backfill_opening_balance_lots(db)
    await db.commit()
    return BackfillResult(**result)


# ═══════════════════════════════════════════════════════════════════════════════
# Резервы (StockReserve)
# ═══════════════════════════════════════════════════════════════════════════════


def _reserve_to_out(r: StockReserve) -> StockReserveOut:
    ap = r.autopart
    loc = r.storage_location
    return StockReserveOut(
        id=r.id,
        autopart_id=r.autopart_id,
        storage_location_id=r.storage_location_id,
        quantity=r.quantity,
        status=r.status,
        customer_order_item_id=r.customer_order_item_id,
        stock_order_item_id=r.stock_order_item_id,
        expires_at=r.expires_at,
        released_at=r.released_at,
        notes=r.notes,
        external_id=r.external_id,
        sync_status=r.sync_status,
        created_at=r.created_at,
        autopart_oem=ap.oem_number if ap else None,
        autopart_name=ap.name if ap else None,
        autopart_brand=ap.brand.name if (ap and ap.brand) else None,
        storage_location_name=loc.name if loc else None,
    )


@router.post(
    "/reserves/",
    response_model=StockReserveOut,
    status_code=status.HTTP_201_CREATED,
    summary="Создать резерв товара под заказ",
)
async def create_stock_reserve(
    data: StockReserveCreate,
    session: AsyncSession = Depends(get_session),
):
    """Резервирует `quantity` единиц запчасти.
    Проверяет, что свободного остатка достаточно (физический − уже зарезервированный).
    """
    if not (await session.get(AutoPart, data.autopart_id)):
        raise HTTPException(status_code=404, detail="Запчасть не найдена")
    if data.storage_location_id and not (
        await session.get(StorageLocation, data.storage_location_id)
    ):
        raise HTTPException(status_code=404, detail="Ячейка не найдена")

    try:
        reserve = await create_reserve(
            session,
            autopart_id=data.autopart_id,
            quantity=data.quantity,
            storage_location_id=data.storage_location_id,
            customer_order_item_id=data.customer_order_item_id,
            stock_order_item_id=data.stock_order_item_id,
            expires_at=data.expires_at,
            notes=data.notes,
            external_id=data.external_id,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    # Reload with joined autopart.brand
    result = await session.execute(
        select(StockReserve)
        .where(StockReserve.id == reserve.id)
        .options(
            selectinload(StockReserve.autopart).selectinload(AutoPart.brand),
            selectinload(StockReserve.storage_location),
        )
    )
    reserve = result.scalar_one()
    await session.commit()
    return _reserve_to_out(reserve)


@router.get(
    "/reserves/",
    response_model=List[StockReserveOut],
    summary="Список резервов",
)
async def list_reserves(
    autopart_id: Optional[int] = Query(None),
    storage_location_id: Optional[int] = Query(None),
    status_filter: Optional[ReserveStatus] = Query(
        None,
        alias="status",
        description="Фильтр по статусу (по умолчанию все)",
    ),
    customer_order_item_id: Optional[int] = Query(None),
    stock_order_item_id: Optional[int] = Query(None),
    offset: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=500),
    session: AsyncSession = Depends(get_session),
):
    stmt = (
        select(StockReserve)
        .options(
            selectinload(StockReserve.autopart).selectinload(AutoPart.brand),
            selectinload(StockReserve.storage_location),
        )
        .order_by(StockReserve.created_at.desc())
        .offset(offset)
        .limit(limit)
    )
    if autopart_id is not None:
        stmt = stmt.where(StockReserve.autopart_id == autopart_id)
    if storage_location_id is not None:
        stmt = stmt.where(
            StockReserve.storage_location_id == storage_location_id
        )
    if status_filter is not None:
        stmt = stmt.where(StockReserve.status == status_filter)
    if customer_order_item_id is not None:
        stmt = stmt.where(
            StockReserve.customer_order_item_id == customer_order_item_id
        )
    if stock_order_item_id is not None:
        stmt = stmt.where(
            StockReserve.stock_order_item_id == stock_order_item_id
        )
    rows = (await session.execute(stmt)).scalars().all()
    return [_reserve_to_out(r) for r in rows]


@router.get(
    "/reserves/{reserve_id}/",
    response_model=StockReserveOut,
    summary="Получить резерв по ID",
)
async def get_reserve(
    reserve_id: int,
    session: AsyncSession = Depends(get_session),
):
    result = await session.execute(
        select(StockReserve)
        .where(StockReserve.id == reserve_id)
        .options(
            selectinload(StockReserve.autopart).selectinload(AutoPart.brand),
            selectinload(StockReserve.storage_location),
        )
    )
    reserve = result.scalar_one_or_none()
    if reserve is None:
        raise HTTPException(status_code=404, detail="Резерв не найден")
    return _reserve_to_out(reserve)


@router.delete(
    "/reserves/{reserve_id}/",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Отменить резерв",
)
async def cancel_stock_reserve(
    reserve_id: int,
    session: AsyncSession = Depends(get_session),
):
    """Переводит резерв в статус CANCELLED. Нельзя отменить уже снятый резерв."""
    reserve = await session.get(StockReserve, reserve_id)
    if reserve is None:
        raise HTTPException(status_code=404, detail="Резерв не найден")
    if reserve.status == ReserveStatus.RELEASED:
        raise HTTPException(
            status_code=400,
            detail="Резерв уже снят при отгрузке — отменить нельзя",
        )
    if reserve.status == ReserveStatus.CANCELLED:
        raise HTTPException(
            status_code=400,
            detail="Резерв уже отменён",
        )
    await cancel_reserve(session, reserve)
    await session.commit()


@router.post(
    "/reserves/bulk-cancel/",
    response_model=StockReserveCancelResult,
    summary="Массовая отмена резервов (например, при отмене заказа)",
)
async def bulk_cancel_reserves(
    data: StockReserveCancelRequest,
    session: AsyncSession = Depends(get_session),
):
    rows = (
        (
            await session.execute(
                select(StockReserve).where(
                    StockReserve.id.in_(data.reserve_ids)
                )
            )
        )
        .scalars()
        .all()
    )

    found_ids = {r.id for r in rows}
    not_found = [i for i in data.reserve_ids if i not in found_ids]
    already_inactive: list[int] = []
    cancelled_count = 0

    for reserve in rows:
        if reserve.status != ReserveStatus.ACTIVE:
            already_inactive.append(reserve.id)
            continue
        await cancel_reserve(session, reserve)
        cancelled_count += 1

    await session.commit()
    return StockReserveCancelResult(
        cancelled=cancelled_count,
        not_found=not_found,
        already_inactive=already_inactive,
    )


@router.get(
    "/available/",
    summary="Свободный остаток по запчасти",
    response_model=dict,
)
async def get_available_stock(
    autopart_id: int = Query(...),
    storage_location_id: Optional[int] = Query(None),
    session: AsyncSession = Depends(get_session),
):
    """Возвращает физический, зарезервированный и свободный остатки."""
    physical = await get_available_quantity(
        session,
        autopart_id=autopart_id,
        storage_location_id=storage_location_id,
    ) + await get_reserved_quantity(
        session,
        autopart_id=autopart_id,
        storage_location_id=storage_location_id,
    )
    reserved = await get_reserved_quantity(
        session,
        autopart_id=autopart_id,
        storage_location_id=storage_location_id,
    )
    return {
        "autopart_id": autopart_id,
        "storage_location_id": storage_location_id,
        "physical": physical,
        "reserved": reserved,
        "available": max(0, physical - reserved),
    }


# ═══════════════════════════════════════════════════════════════════════════════
# Накладные на отгрузку (ShipmentDocument)
# ═══════════════════════════════════════════════════════════════════════════════


def _quantize_money(value: Decimal | None) -> Decimal | None:
    if value is None:
        return None
    return value.quantize(MONEY_PRECISION, rounding=ROUND_HALF_UP)


def _shipment_item_revenue_total(
    item: ShipmentDocumentItem,
) -> Optional[Decimal]:
    if item.price is None:
        return None
    return _quantize_money(Decimal(str(item.price)) * Decimal(item.quantity))


def _shipment_item_cost_breakdown(
    item: ShipmentDocumentItem,
) -> tuple[int, int]:
    allocations = item.allocations or []
    costed_quantity = sum(
        int(allocation.quantity or 0)
        for allocation in allocations
        if allocation.total_cost_price is not None
    )
    uncosted_quantity = max(0, int(item.quantity or 0) - costed_quantity)
    return costed_quantity, uncosted_quantity


def _shipment_allocation_to_out(
    allocation: ShipmentDocumentItemLotAllocation,
) -> ShipmentDocumentItemLotAllocationOut:
    provider = allocation.provider
    lot = allocation.stock_lot
    return ShipmentDocumentItemLotAllocationOut(
        id=allocation.id,
        shipment_document_item_id=allocation.shipment_document_item_id,
        stock_lot_id=allocation.stock_lot_id,
        stock_movement_id=allocation.stock_movement_id,
        provider_id=allocation.provider_id,
        provider_name=provider.name if provider else None,
        quantity=allocation.quantity,
        marking_codes=allocation.marking_codes,
        unit_cost_price=allocation.unit_cost_price,
        total_cost_price=allocation.total_cost_price,
        gtd_number=lot.gtd_number if lot else None,
        lot_received_at=lot.received_at if lot else None,
    )


def _shipment_item_to_out(
    item: ShipmentDocumentItem,
) -> ShipmentDocumentItemOut:
    ap = item.autopart
    loc = item.storage_location
    lot = item.lot if hasattr(item, "lot") else None
    revenue_total = _shipment_item_revenue_total(item)
    costed_quantity, uncosted_quantity = _shipment_item_cost_breakdown(item)
    cost_total = _quantize_money(
        Decimal(str(item.cost_total)) if item.cost_total is not None else None
    )
    gross_profit = None
    margin_percent = None
    if revenue_total is not None and cost_total is not None and uncosted_quantity == 0:
        gross_profit = _quantize_money(revenue_total - cost_total)
        if revenue_total != Decimal("0.00"):
            margin_percent = _quantize_money(
                (gross_profit / revenue_total) * Decimal("100")
            )
    return ShipmentDocumentItemOut(
        id=item.id,
        document_id=item.document_id,
        autopart_id=item.autopart_id,
        customer_order_item_id=item.customer_order_item_id,
        source_customer_order_id=(item.customer_order_item.order_id
                                  if item.customer_order_item else None),
        assembly_pick_label_id=item.assembly_pick_label_id,
        cross_docking_label_id=item.cross_docking_label_id,
        customer_oem=item.customer_oem,
        customer_brand=item.customer_brand,
        customer_name=item.customer_name,
        storage_location_id=item.storage_location_id,
        quantity=item.quantity,
        price=item.price,
        vat_rate=item.vat_rate,
        cost_price=item.cost_price,
        cost_total=cost_total,
        reserve_id=item.reserve_id,
        lot_id=item.lot_id,
        preferred_lot_id=item.preferred_lot_id,
        notes=item.notes,
        autopart_oem=item.customer_oem or (ap.oem_number if ap else None),
        autopart_name=item.customer_name or (ap.name if ap else None),
        autopart_brand=item.customer_brand
        or (ap.brand.name if (ap and ap.brand) else None),
        stock_autopart_oem=ap.oem_number if ap else None,
        stock_autopart_name=ap.name if ap else None,
        stock_autopart_brand=ap.brand.name if (ap and ap.brand) else None,
        storage_location_name=loc.name if loc else None,
        gtd_number=(lot.gtd_number if lot else None) or item.import_gtd_number,
        import_article=item.import_article,
        shortage_quantity=int(item.shortage_quantity or 0),
        import_match=item.import_match,
        import_gtd_number=item.import_gtd_number,
        import_country_code=item.import_country_code,
        import_country_name=item.import_country_name,
        import_marking_codes=item.import_marking_codes,
        import_vat_amount=item.import_vat_amount,
        revenue_total=revenue_total,
        gross_profit=gross_profit,
        margin_percent=margin_percent,
        costed_quantity=costed_quantity,
        uncosted_quantity=uncosted_quantity,
        allocations=[
            _shipment_allocation_to_out(allocation)
            for allocation in (item.allocations or [])
        ],
    )


async def _shipment_to_out_with_orders(
    session: AsyncSession, doc: ShipmentDocument
) -> ShipmentDocumentOut:
    """Карточка реализации с заказами клиентов напротив каждой позиции."""
    from dz_fastapi.services.diadoc_shipment_import import shipment_item_orders

    orders = await shipment_item_orders(session, doc)
    return _shipment_to_out(doc, item_orders=orders)


def _shipment_to_out(
    doc: ShipmentDocument, item_orders: Optional[dict] = None
) -> ShipmentDocumentOut:
    customer = doc.customer
    warehouse = doc.warehouse
    items = [_shipment_item_to_out(i) for i in (doc.items or [])]
    if item_orders:
        for out_item in items:
            out_item.orders = [ShipmentOrderRef(**ref) for ref in item_orders.get(out_item.id, [])]
    return ShipmentDocumentOut(
        id=doc.id,
        stock_applied_at=doc.stock_applied_at,
        doc_number=doc.doc_number,
        doc_date=doc.doc_date,
        status=doc.status,
        customer_id=doc.customer_id,
        customer_name=customer.document_name if customer else None,
        customer_order_id=doc.customer_order_id,
        assembly_managed=bool(doc.assembly_managed),
        warehouse_id=doc.warehouse_id,
        warehouse_name=warehouse.name if warehouse else None,
        reason=doc.reason,
        notes=doc.notes,
        external_id=doc.external_id,
        sync_status=doc.sync_status,
        created_at=doc.created_at,
        posted_at=doc.posted_at,
        items=items,
        total_quantity=sum(i.quantity for i in items),
        import_review=doc.import_review,
    )


_NAME_FROM_DOC = object()


def _shipment_to_list_item(
    doc: ShipmentDocument,
    customer_name=_NAME_FROM_DOC,
    warehouse_name=_NAME_FROM_DOC,
) -> ShipmentDocumentListItem:
    if customer_name is _NAME_FROM_DOC:
        customer_name = doc.customer.document_name if doc.customer else None
    if warehouse_name is _NAME_FROM_DOC:
        warehouse_name = doc.warehouse.name if doc.warehouse else None
    items = doc.items or []
    customer_order_ids = {doc.customer_order_id} if doc.customer_order_id else set()
    customer_order_ids.update(
        item.customer_order_item.order_id
        for item in items if item.customer_order_item is not None
    )
    return ShipmentDocumentListItem(
        id=doc.id,
        doc_number=doc.doc_number,
        doc_date=doc.doc_date,
        status=doc.status,
        customer_id=doc.customer_id,
        customer_name=customer_name,
        customer_order_id=doc.customer_order_id,
        customer_order_ids=sorted(customer_order_ids),
        warehouse_id=doc.warehouse_id,
        warehouse_name=warehouse_name,
        reason=doc.reason,
        item_count=len(items),
        total_quantity=sum(i.quantity for i in items),
        total_amount=_quantize_money(
            sum(
                (Decimal(str(i.price or 0)) * i.quantity for i in items),
                Decimal("0"),
            )
        )
        or Decimal("0.00"),
        source_diadoc_document_id=doc.source_diadoc_document_id,
        sync_status=doc.sync_status,
        created_at=doc.created_at,
        posted_at=doc.posted_at,
    )


def _light_shipment_options():
    """Загрузка накладной для списков: только то, что нужно для строки.

    Позиция по умолчанию тянет за собой запчасть и всё её дерево (места
    хранения -> все запчасти места -> категории ...), клиент и склад — тоже
    тяжёлые деревья; на реальных данных это съедало гигабайты памяти и
    убивало процесс по OOM, поэтому эти связи отключаем.
    """
    return (
        selectinload(ShipmentDocument.items).options(
            noload(ShipmentDocumentItem.autopart),
            noload(ShipmentDocumentItem.storage_location),
            noload(ShipmentDocumentItem.allocations),
            joinedload(ShipmentDocumentItem.customer_order_item).options(
                noload(CustomerOrderItem.autopart),
            ),
        ),
        noload(ShipmentDocument.packages),
        noload(ShipmentDocument.customer),
        noload(ShipmentDocument.warehouse),
    )


async def _shipment_list_items(
    session: AsyncSession, rows: list[ShipmentDocument]
) -> list[ShipmentDocumentListItem]:
    customer_ids = {r.customer_id for r in rows if r.customer_id}
    warehouse_ids = {r.warehouse_id for r in rows if r.warehouse_id}
    customer_names = {}
    if customer_ids:
        customer_names = {
            cid: (legal or name)
            for cid, name, legal in (await session.execute(
                select(Customer.id, Customer.name, Customer.legal_name)
                .where(Customer.id.in_(customer_ids))
            )).all()
        }
    warehouse_names = {}
    if warehouse_ids:
        warehouse_names = dict((await session.execute(
            select(Warehouse.id, Warehouse.name)
            .where(Warehouse.id.in_(warehouse_ids))
        )).all())
    one_c = await shipment_one_c_states(session, [r.id for r in rows])
    items = [
        _shipment_to_list_item(
            r,
            customer_name=customer_names.get(r.customer_id),
            warehouse_name=warehouse_names.get(r.warehouse_id),
        )
        for r in rows
    ]
    for item in items:
        item.one_c = one_c.get(item.id)
    return items


def _shipment_profit_period_start(
    dt_value: datetime,
    period: str,
) -> Optional[datetime]:
    if period == "all":
        return None
    if period == "day":
        return dt_value.replace(hour=0, minute=0, second=0, microsecond=0)
    return dt_value.replace(
        day=1,
        hour=0,
        minute=0,
        second=0,
        microsecond=0,
    )


async def _load_shipment(
    session: AsyncSession, doc_id: int, *, lock: bool = False
) -> ShipmentDocument:
    """Load ShipmentDocument with all relations needed for output."""
    stmt = (
        select(ShipmentDocument)
        .where(ShipmentDocument.id == doc_id)
        .options(
            selectinload(ShipmentDocument.items)
            .selectinload(ShipmentDocumentItem.autopart)
            .selectinload(AutoPart.brand),
            selectinload(ShipmentDocument.items).selectinload(
                ShipmentDocumentItem.storage_location
            ),
            selectinload(ShipmentDocument.items).selectinload(
                ShipmentDocumentItem.lot
            ),
            selectinload(ShipmentDocument.items)
            .selectinload(ShipmentDocumentItem.allocations)
            .selectinload(ShipmentDocumentItemLotAllocation.provider),
            selectinload(ShipmentDocument.items)
            .selectinload(ShipmentDocumentItem.allocations)
            .selectinload(ShipmentDocumentItemLotAllocation.stock_lot),
            selectinload(ShipmentDocument.customer),
            selectinload(ShipmentDocument.warehouse),
        )
    )
    if lock:
        stmt = stmt.with_for_update(of=ShipmentDocument).execution_options(populate_existing=True)
    return (await session.execute(stmt)).scalar_one_or_none()


@router.post(
    "/shipments/",
    response_model=ShipmentDocumentOut,
    status_code=status.HTTP_201_CREATED,
    summary="Создать накладную на отгрузку",
)
async def create_shipment_document(
    data: ShipmentDocumentCreate,
    session: AsyncSession = Depends(get_session),
):
    doc = ShipmentDocument(
        doc_number=data.doc_number,
        doc_date=data.doc_date or now_moscow(),
        customer_id=data.customer_id,
        customer_order_id=data.customer_order_id,
        warehouse_id=data.warehouse_id,
        reason=data.reason,
        notes=data.notes,
        external_id=data.external_id,
    )
    session.add(doc)
    await session.flush()

    for item_data in data.items:
        customer_order_item = None
        if item_data.customer_order_item_id is not None:
            customer_order_item = await session.get(
                CustomerOrderItem, item_data.customer_order_item_id
            )
            if customer_order_item is None:
                raise HTTPException(
                    status_code=404,
                    detail="Строка заказа клиента не найдена",
                )
            if (
                data.customer_order_id is not None
                and customer_order_item.order_id != data.customer_order_id
            ):
                raise HTTPException(
                    status_code=400,
                    detail="Строка относится к другому заказу клиента",
                )
            if customer_order_item.autopart_id != item_data.autopart_id:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        "Фактическая складская позиция не совпадает "
                        "со строкой заказа клиента"
                    ),
                )
        elif data.customer_order_id is not None:
            candidates = (
                (
                    await session.execute(
                        select(CustomerOrderItem).where(
                            CustomerOrderItem.order_id
                            == data.customer_order_id,
                            CustomerOrderItem.autopart_id
                            == item_data.autopart_id,
                            CustomerOrderItem.ship_qty > 0,
                        )
                    )
                )
                .scalars()
                .all()
            )
            if len(candidates) == 1:
                customer_order_item = candidates[0]
        item = ShipmentDocumentItem(
            document_id=doc.id,
            autopart_id=item_data.autopart_id,
            customer_order_item_id=(
                customer_order_item.id if customer_order_item else None
            ),
            customer_oem=item_data.customer_oem
            or getattr(customer_order_item, "oem", None),
            customer_brand=item_data.customer_brand
            or getattr(customer_order_item, "brand", None),
            customer_name=item_data.customer_name
            or getattr(customer_order_item, "name", None),
            storage_location_id=item_data.storage_location_id,
            quantity=item_data.quantity,
            price=item_data.price,
            vat_rate=item_data.vat_rate,
            reserve_id=item_data.reserve_id,
            notes=item_data.notes,
        )
        session.add(item)

    await session.flush()
    doc = await _load_shipment(session, doc.id)
    await session.commit()
    return await _shipment_to_out_with_orders(session, doc)


@router.get(
    "/shipments/",
    response_model=List[ShipmentDocumentListItem],
    summary="Список накладных на отгрузку",
)
async def list_shipment_documents(
    response: Response,
    status_filter: Optional[ShipmentDocumentStatus] = Query(
        None, alias="status"
    ),
    doc_number: Optional[str] = Query(None),
    customer_id: Optional[int] = Query(None),
    customer_order_id: Optional[int] = Query(None),
    autopart_id: Optional[int] = Query(None),
    provider_id: Optional[int] = Query(None),
    sync_status: Optional[SyncStatus] = Query(None),
    date_from: Optional[datetime] = Query(None),
    date_to: Optional[datetime] = Query(None),
    posted_from: Optional[datetime] = Query(None),
    posted_to: Optional[datetime] = Query(None),
    offset: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=500),
    session: AsyncSession = Depends(get_session),
):
    stmt = select(ShipmentDocument)
    if status_filter is not None:
        stmt = stmt.where(ShipmentDocument.status == status_filter)
    if doc_number:
        stmt = stmt.where(ShipmentDocument.doc_number.ilike(f"%{doc_number.strip()}%"))
    if customer_id is not None:
        stmt = stmt.where(ShipmentDocument.customer_id == customer_id)
    if customer_order_id is not None:
        stmt = stmt.where(
            or_(
                ShipmentDocument.customer_order_id == customer_order_id,
                ShipmentDocument.items.any(
                    ShipmentDocumentItem.customer_order_item.has(
                        CustomerOrderItem.order_id == customer_order_id
                    )
                ),
            )
        )
    if autopart_id is not None:
        stmt = stmt.where(
            ShipmentDocument.items.any(
                ShipmentDocumentItem.autopart_id == autopart_id
            )
        )
    if provider_id is not None:
        stmt = stmt.where(
            ShipmentDocument.items.any(
                ShipmentDocumentItem.allocations.any(
                    ShipmentDocumentItemLotAllocation.provider_id
                    == provider_id
                )
            )
        )
    if sync_status is not None:
        stmt = stmt.where(ShipmentDocument.sync_status == sync_status)
    if date_from is not None:
        stmt = stmt.where(ShipmentDocument.doc_date >= date_from)
    if date_to is not None:
        stmt = stmt.where(ShipmentDocument.doc_date <= date_to)
    if posted_from is not None:
        stmt = stmt.where(ShipmentDocument.posted_at >= posted_from)
    if posted_to is not None:
        stmt = stmt.where(ShipmentDocument.posted_at <= posted_to)

    total = (await session.execute(
        select(func.count()).select_from(stmt.subquery())
    )).scalar_one()
    response.headers["X-Total-Count"] = str(total)
    stmt = stmt.options(*_light_shipment_options()).order_by(
        ShipmentDocument.doc_date.desc(), ShipmentDocument.id.desc()
    ).offset(offset).limit(limit)
    rows = (await session.execute(stmt)).scalars().all()
    return await _shipment_list_items(session, rows)


async def _collect_shipment_profit_report_rows(
    session: AsyncSession,
    *,
    period: str,
    group_by_customer: bool,
    group_by_provider: bool,
    group_by_brand: bool,
    group_by_autopart: bool,
    customer_id: Optional[int],
    provider_id: Optional[int],
    autopart_id: Optional[int],
    date_from: Optional[datetime],
    date_to: Optional[datetime],
) -> list[ShipmentProfitReportRow]:
    stmt = (
        select(ShipmentDocument)
        .where(ShipmentDocument.status == ShipmentDocumentStatus.POSTED)
        .options(
            selectinload(ShipmentDocument.customer),
            selectinload(ShipmentDocument.items)
            .selectinload(ShipmentDocumentItem.autopart)
            .selectinload(AutoPart.brand),
            selectinload(ShipmentDocument.items)
            .selectinload(ShipmentDocumentItem.allocations)
            .selectinload(ShipmentDocumentItemLotAllocation.provider),
            selectinload(ShipmentDocument.items)
            .selectinload(ShipmentDocumentItem.allocations)
            .selectinload(ShipmentDocumentItemLotAllocation.stock_lot),
        )
        .order_by(ShipmentDocument.posted_at.desc(), ShipmentDocument.id.desc())
    )
    if customer_id is not None:
        stmt = stmt.where(ShipmentDocument.customer_id == customer_id)
    if date_from is not None:
        stmt = stmt.where(ShipmentDocument.posted_at >= date_from)
    if date_to is not None:
        stmt = stmt.where(ShipmentDocument.posted_at <= date_to)

    docs = (await session.execute(stmt)).scalars().all()
    grouped: dict[
        tuple[Optional[datetime], Optional[int], Optional[int], Optional[int], Optional[int]],
        dict,
    ] = {}

    for doc in docs:
        effective_dt = doc.posted_at or doc.doc_date
        period_start = _shipment_profit_period_start(effective_dt, period)
        current_customer_id = doc.customer_id if group_by_customer else None
        current_customer_name = (
            doc.customer.document_name
            if group_by_customer and doc.customer is not None
            else None
        )

        for item in doc.items or []:
            if autopart_id is not None and item.autopart_id != autopart_id:
                continue

            sale_unit_price = (
                Decimal(str(item.price)) if item.price is not None else None
            )
            autopart = item.autopart
            brand_id = (
                autopart.brand_id
                if autopart is not None and group_by_brand
                else None
            )
            brand_name = (
                autopart.brand.name
                if (
                    autopart is not None
                    and autopart.brand is not None
                    and group_by_brand
                )
                else None
            )
            allocations = list(item.allocations or [])
            allocated_quantity = 0

            for allocation in allocations:
                quantity_piece = int(allocation.quantity or 0)
                if quantity_piece <= 0:
                    continue
                allocated_quantity += quantity_piece
                current_provider_id = allocation.provider_id
                if (
                    provider_id is not None
                    and current_provider_id != provider_id
                ):
                    continue

                key = (
                    period_start,
                    current_customer_id,
                    current_provider_id if group_by_provider else None,
                    brand_id,
                    item.autopart_id if group_by_autopart else None,
                )
                provider_name = (
                    allocation.provider.name
                    if allocation.provider is not None
                    else None
                )
                row = grouped.setdefault(
                    key,
                    {
                        "period_start": period_start,
                        "customer_id": current_customer_id,
                        "customer_name": current_customer_name,
                        "provider_id": (
                            current_provider_id if group_by_provider else None
                        ),
                        "provider_name": (
                            provider_name if group_by_provider else None
                        ),
                        "brand_id": brand_id,
                        "brand_name": brand_name,
                        "autopart_id": (
                            item.autopart_id if group_by_autopart else None
                        ),
                        "autopart_oem": (
                            autopart.oem_number
                            if group_by_autopart and autopart is not None
                            else None
                        ),
                        "autopart_name": (
                            autopart.name
                            if group_by_autopart and autopart is not None
                            else None
                        ),
                        "autopart_brand": (
                            autopart.brand.name
                            if (
                                group_by_autopart
                                and autopart is not None
                                and autopart.brand is not None
                            )
                            else None
                        ),
                        "quantity": 0,
                        "revenue_total": Decimal("0.00"),
                        "cost_total": Decimal("0.00"),
                        "gross_profit": None,
                        "margin_percent": None,
                        "costed_quantity": 0,
                        "uncosted_quantity": 0,
                    },
                )
                row["quantity"] += quantity_piece
                if sale_unit_price is not None:
                    row["revenue_total"] += sale_unit_price * Decimal(
                        quantity_piece
                    )
                if allocation.total_cost_price is not None:
                    row["cost_total"] += Decimal(
                        str(allocation.total_cost_price)
                    )
                    row["costed_quantity"] += quantity_piece
                else:
                    row["uncosted_quantity"] += quantity_piece

            remainder_quantity = max(
                0,
                int(item.quantity or 0) - allocated_quantity,
            )
            if remainder_quantity <= 0:
                continue
            if provider_id is not None:
                continue

            key = (
                period_start,
                current_customer_id,
                None if group_by_provider else None,
                brand_id,
                item.autopart_id if group_by_autopart else None,
            )
            row = grouped.setdefault(
                key,
                {
                    "period_start": period_start,
                    "customer_id": current_customer_id,
                    "customer_name": current_customer_name,
                    "provider_id": None,
                    "provider_name": None,
                    "brand_id": brand_id,
                    "brand_name": brand_name,
                    "autopart_id": (
                        item.autopart_id if group_by_autopart else None
                    ),
                    "autopart_oem": (
                        autopart.oem_number
                        if group_by_autopart and autopart is not None
                        else None
                    ),
                    "autopart_name": (
                        autopart.name
                        if group_by_autopart and autopart is not None
                        else None
                    ),
                    "autopart_brand": (
                        autopart.brand.name
                        if (
                            group_by_autopart
                            and autopart is not None
                            and autopart.brand is not None
                        )
                        else None
                    ),
                    "quantity": 0,
                    "revenue_total": Decimal("0.00"),
                    "cost_total": Decimal("0.00"),
                    "gross_profit": None,
                    "margin_percent": None,
                    "costed_quantity": 0,
                    "uncosted_quantity": 0,
                },
            )
            row["quantity"] += remainder_quantity
            if sale_unit_price is not None:
                row["revenue_total"] += sale_unit_price * Decimal(
                    remainder_quantity
                )
            row["uncosted_quantity"] += remainder_quantity

    rows: list[ShipmentProfitReportRow] = []
    for row in grouped.values():
        row["revenue_total"] = _quantize_money(row["revenue_total"]) or Decimal(
            "0.00"
        )
        row["cost_total"] = _quantize_money(row["cost_total"]) or Decimal(
            "0.00"
        )
        if row["uncosted_quantity"] == 0:
            gross_profit = _quantize_money(
                row["revenue_total"] - row["cost_total"]
            )
            row["gross_profit"] = gross_profit
            if row["revenue_total"] != Decimal("0.00"):
                row["margin_percent"] = _quantize_money(
                    (gross_profit / row["revenue_total"]) * Decimal("100")
                )
        rows.append(ShipmentProfitReportRow(**row))

    rows.sort(
        key=lambda row: (
            row.period_start.isoformat() if row.period_start else "",
            row.customer_name or "",
            row.provider_name or "",
            row.brand_name or "",
            row.autopart_oem or "",
            row.autopart_id or 0,
        )
    )
    return rows


def _shipment_profit_report_rows_to_excel(
    rows: list[ShipmentProfitReportRow],
    *,
    period: str,
) -> BytesIO:
    export_rows = [
        {
            "Период": format_period,
            "Клиент": row.customer_name,
            "Поставщик": row.provider_name,
            "Бренд": row.brand_name or row.autopart_brand,
            "OEM": row.autopart_oem,
            "Наименование": row.autopart_name,
            "Количество": row.quantity,
            "Выручка": float(row.revenue_total),
            "Себестоимость": float(row.cost_total),
            "Валовая прибыль": (
                float(row.gross_profit) if row.gross_profit is not None else None
            ),
            "Маржа %": (
                float(row.margin_percent) if row.margin_percent is not None else None
            ),
            "Оценено, шт": row.costed_quantity,
            "Неоценено, шт": row.uncosted_quantity,
        }
        for row in rows
        for format_period in [
            (
                row.period_start.strftime("%d.%m.%Y")
                if row.period_start is not None and period == "day"
                else row.period_start.strftime("%m.%Y")
                if row.period_start is not None and period == "month"
                else "Весь период"
            )
        ]
    ]
    dataframe = pd.DataFrame(export_rows)
    output = BytesIO()
    with pd.ExcelWriter(output, engine="openpyxl") as writer:
        dataframe.to_excel(writer, index=False, sheet_name="profit_report")
        worksheet = writer.sheets["profit_report"]
        for column_cells in worksheet.columns:
            max_length = max(
                len(str(cell.value)) if cell.value is not None else 0
                for cell in column_cells
            )
            worksheet.column_dimensions[
                column_cells[0].column_letter
            ].width = min(max(max_length + 2, 12), 40)
    output.seek(0)
    return output


@router.get(
    "/shipments/profit-report/",
    response_model=List[ShipmentProfitReportRow],
    summary="Отчёт по выручке, себестоимости и валовой прибыли",
)
async def get_shipment_profit_report(
    period: str = Query("month", pattern="^(all|day|month)$"),
    group_by_customer: bool = Query(False),
    group_by_provider: bool = Query(True),
    group_by_brand: bool = Query(False),
    group_by_autopart: bool = Query(True),
    customer_id: Optional[int] = Query(None),
    provider_id: Optional[int] = Query(None),
    autopart_id: Optional[int] = Query(None),
    date_from: Optional[datetime] = Query(None),
    date_to: Optional[datetime] = Query(None),
    session: AsyncSession = Depends(get_session),
):
    return await _collect_shipment_profit_report_rows(
        session,
        period=period,
        group_by_customer=group_by_customer,
        group_by_provider=group_by_provider,
        group_by_brand=group_by_brand,
        group_by_autopart=group_by_autopart,
        customer_id=customer_id,
        provider_id=provider_id,
        autopart_id=autopart_id,
        date_from=date_from,
        date_to=date_to,
    )


@router.get(
    "/shipments/profit-report/export/",
    summary="Экспорт отчёта по валовой прибыли в Excel",
)
async def export_shipment_profit_report(
    period: str = Query("month", pattern="^(all|day|month)$"),
    group_by_customer: bool = Query(False),
    group_by_provider: bool = Query(True),
    group_by_brand: bool = Query(False),
    group_by_autopart: bool = Query(True),
    customer_id: Optional[int] = Query(None),
    provider_id: Optional[int] = Query(None),
    autopart_id: Optional[int] = Query(None),
    date_from: Optional[datetime] = Query(None),
    date_to: Optional[datetime] = Query(None),
    session: AsyncSession = Depends(get_session),
):
    rows = await _collect_shipment_profit_report_rows(
        session,
        period=period,
        group_by_customer=group_by_customer,
        group_by_provider=group_by_provider,
        group_by_brand=group_by_brand,
        group_by_autopart=group_by_autopart,
        customer_id=customer_id,
        provider_id=provider_id,
        autopart_id=autopart_id,
        date_from=date_from,
        date_to=date_to,
    )
    workbook = _shipment_profit_report_rows_to_excel(rows, period=period)
    filename = (
        "shipment_profit_report_"
        f"{period}_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.xlsx"
    )
    return StreamingResponse(
        workbook,
        media_type=(
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        ),
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"'
        },
    )


@router.get(
    "/print-documents/kinds",
    summary="Печатные формы реализации: список и правовое основание",
)
async def list_shipment_print_document_kinds():
    from dz_fastapi.services.shipment_print_documents import DOCUMENT_KINDS, LEGAL_NOTES

    return [
        {"kind": kind, "title": title, "legal_basis": LEGAL_NOTES[kind]}
        for kind, title in DOCUMENT_KINDS.items()
    ]


@router.get(
    "/shipments/{doc_id}/print/{kind}",
    response_class=HTMLResponse,
    summary="Печатная форма реализации: УПД, упаковочный лист, ТН",
)
async def print_shipment_document(
    doc_id: int,
    kind: str,
    upd_status: int = Query(default=1, alias="status", ge=1, le=2),
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.services.diadoc_outgoing import _load_shipment_document
    from dz_fastapi.services.shipment_print_documents import (
        DOCUMENT_KINDS,
        render_packing_list,
        render_transport_waybill,
        render_upd,
    )

    if kind not in DOCUMENT_KINDS:
        raise HTTPException(status_code=404, detail="Неизвестная печатная форма")
    doc = await _load_shipment_document(session, shipment_id=doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Реализация не найдена")
    if kind == "upd":
        try:
            html = await render_upd(session, doc, status=upd_status)
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc
    elif kind == "packing_list":
        html = await render_packing_list(session, doc)
    else:
        html = await render_transport_waybill(session, doc)
    return HTMLResponse(content=html)


@router.get(
    "/shipments/{doc_id}/",
    response_model=ShipmentDocumentOut,
    summary="Получить накладную по ID",
)
async def get_shipment_document(
    doc_id: int,
    session: AsyncSession = Depends(get_session),
):
    doc = await _load_shipment(session, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Накладная не найдена")
    return await _shipment_to_out_with_orders(session, doc)


@router.patch(
    "/shipments/{doc_id}/",
    response_model=ShipmentDocumentOut,
    summary="Обновить реквизиты накладной (только DRAFT)",
)
async def update_shipment_document(
    doc_id: int,
    data: ShipmentDocumentUpdate,
    session: AsyncSession = Depends(get_session),
):
    doc = await session.get(ShipmentDocument, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Накладная не найдена")
    if doc.status != ShipmentDocumentStatus.DRAFT:
        raise HTTPException(
            status_code=400,
            detail="Можно редактировать только черновик",
        )
    if doc.assembly_managed and any(
        key in data.model_fields_set
        for key in ("customer_id", "customer_order_id", "warehouse_id")
    ):
        raise HTTPException(status_code=409, detail="Источник комплектации менять нельзя")
    for field, value in data.model_dump(exclude_unset=True).items():
        setattr(doc, field, value)
    await session.flush()
    doc = await _load_shipment(session, doc_id)
    await session.commit()
    return await _shipment_to_out_with_orders(session, doc)


@router.post(
    "/shipments/{doc_id}/import-review/{index}/match",
    response_model=ShipmentDocumentOut,
    summary="Сопоставить строку импортной реализации с номенклатурой",
)
async def match_imported_shipment_line(
    doc_id: int,
    index: int,
    data: ShipmentImportMatchRequest,
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.services.diadoc_shipment_import import resolve_review_line

    doc = await session.get(ShipmentDocument, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Накладная не найдена")
    try:
        await resolve_review_line(session, doc, index=index, autopart_id=data.autopart_id)
    except ValueError as exc:
        await session.rollback()
        raise HTTPException(status_code=400, detail=str(exc))
    await session.commit()
    session.expire_all()
    return await _shipment_to_out_with_orders(session, await _load_shipment(session, doc_id))


@router.post(
    "/shipments/{doc_id}/import-review/{index}/create",
    response_model=ShipmentDocumentOut,
    summary="Создать позицию номенклатуры из строки УПД и сопоставить с ней",
)
async def create_part_for_imported_shipment_line(
    doc_id: int,
    index: int,
    data: ShipmentImportCreateRequest,
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.services.diadoc_shipment_import import (
        create_part_for_review_line,
        resolve_review_line,
    )

    doc = await session.get(ShipmentDocument, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Накладная не найдена")
    try:
        part = await create_part_for_review_line(
            session,
            doc,
            index=index,
            brand_id=data.brand_id,
            name=data.name,
            oem_number=data.oem_number,
        )
        await resolve_review_line(session, doc, index=index, autopart_id=part.id)
    except ValueError as exc:
        await session.rollback()
        raise HTTPException(status_code=400, detail=str(exc))
    await session.commit()
    session.expire_all()
    return await _shipment_to_out_with_orders(session, await _load_shipment(session, doc_id))


class ShipmentImportStockStart(BaseModel):
    from_date: Optional[date] = None


@router.put(
    "/shipments/import-stock/start",
    summary="С какой даты УПД из Диадока списывают остатки (пусто — выключить)",
)
async def set_import_stock_start(
    data: ShipmentImportStockStart,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from dz_fastapi.models.settings import DiadocIntegrationSettings

    rows = (await session.execute(select(DiadocIntegrationSettings))).scalars().all()
    if not rows:
        raise HTTPException(status_code=404, detail="Настройки Диадока не найдены")
    for row in rows:
        row.shipment_stock_from = data.from_date
    await session.commit()
    return {"from_date": data.from_date, "settings": len(rows)}


@router.get(
    "/shipments/shortages",
    summary="Недостача при списании импортных реализаций",
)
async def list_import_shortages(
    limit: int = Query(default=300, ge=1, le=1000),
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.models.brand import Brand
    from dz_fastapi.models.partner import Customer
    from dz_fastapi.services.diadoc_shipment_posting import free_quantity

    rows = (
        await session.execute(
            select(ShipmentDocumentItem, ShipmentDocument, AutoPart, Brand, Customer)
            .join(ShipmentDocument, ShipmentDocument.id == ShipmentDocumentItem.document_id)
            .join(AutoPart, AutoPart.id == ShipmentDocumentItem.autopart_id)
            .outerjoin(Brand, Brand.id == AutoPart.brand_id)
            .outerjoin(Customer, Customer.id == ShipmentDocument.customer_id)
            .where(
                ShipmentDocument.stock_applied_at.is_not(None),
                ShipmentDocumentItem.shortage_quantity > 0,
            )
            .order_by(ShipmentDocument.doc_date.desc(), ShipmentDocumentItem.id)
            .limit(limit)
        )
    ).all()
    result = []
    for item, doc, part, brand, customer in rows:
        result.append(
            {
                "item_id": item.id,
                "document_id": doc.id,
                "doc_number": doc.doc_number,
                "doc_date": doc.doc_date,
                "customer_name": customer.document_name if customer else None,
                "autopart_id": part.id,
                "oem": part.oem_number,
                "brand": brand.name if brand else None,
                "name": part.name,
                "quantity": int(item.quantity or 0),
                "shortage": int(item.shortage_quantity or 0),
                "free_now": await free_quantity(session, part.id),
                "customer_order_item_id": item.customer_order_item_id,
            }
        )
    return result


@router.post(
    "/shipments/shortages/retry",
    summary="Дописать списание по строкам с недостачей, если товар уже пришёл",
)
async def retry_import_shortages(
    shipment_id: Optional[int] = Query(default=None),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from dz_fastapi.services.diadoc_shipment_posting import retry_shortages

    result = await retry_shortages(session, shipment_id=shipment_id)
    await session.commit()
    return result


@router.post(
    "/shipments/{doc_id}/apply-stock",
    summary="Списать остатки по импортной реализации из Диадока",
)
async def apply_import_stock(
    doc_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from dz_fastapi.services.diadoc_shipment_posting import apply_imported_shipment_stock

    result = await apply_imported_shipment_stock(session, doc_id)
    await session.commit()
    return result


class ShipmentReapplyRequest(BaseModel):
    date_from: date
    date_to: date


class ShipmentReapplyApplyRequest(ShipmentReapplyRequest):
    shipment_ids: Optional[list[int]] = Field(default=None, min_length=1, max_length=50)


class ShipmentReapplyPreviewRequest(ShipmentReapplyRequest):
    after_shipment_id: Optional[int] = Field(default=None, gt=0)


@router.post(
    "/shipments/import-stock/reapply/preview",
    summary="Предпросмотр перепроведения импортных реализаций",
)
async def preview_reapply_import_stock(
    data: ShipmentReapplyPreviewRequest,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from dz_fastapi.services.diadoc_shipment_posting import preview_imported_shipment_reapply

    if data.date_to < data.date_from:
        raise HTTPException(status_code=400, detail="Конец периода раньше начала")
    try:
        return await preview_imported_shipment_reapply(
            session, date_from=data.date_from, date_to=data.date_to,
            after_shipment_id=data.after_shipment_id,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.post(
    "/shipments/import-stock/reapply",
    summary="Перепровести импортные реализации за период по текущим правилам",
)
async def reapply_import_stock(
    data: ShipmentReapplyApplyRequest,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from dz_fastapi.services.diadoc_shipment_posting import reapply_imported_shipments

    if data.date_to < data.date_from:
        raise HTTPException(status_code=400, detail="Конец периода раньше начала")
    result = await reapply_imported_shipments(
        session, date_from=data.date_from, date_to=data.date_to, shipment_ids=data.shipment_ids
    )
    await session.commit()
    return result


class ProductionSettingsUpdate(BaseModel):
    auto_backflush: Optional[bool] = None
    package_length_cm: Optional[int] = Field(default=None, ge=1, le=500)


def _production_settings_out(row) -> dict:
    return {
        "package_autopart_id": row.package_autopart_id,
        "label_autopart_id": row.label_autopart_id,
        "auto_backflush": bool(row.auto_backflush),
        "package_length_cm": int(row.package_length_cm or 30),
    }


@router.get("/production-settings", summary="Расходники и автовыпуск DragonZap")
async def get_production_settings_endpoint(session: AsyncSession = Depends(get_session)):
    from dz_fastapi.services.production_backflush import get_production_settings

    return _production_settings_out(await get_production_settings(session))


@router.post(
    "/production-settings/setup",
    summary="Завести в каталоге позиции «Пакет» и «Этикетка» для выпуска",
)
async def setup_production_consumables(
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from dz_fastapi.services.production_backflush import ensure_consumables

    settings = await ensure_consumables(session)
    await session.commit()
    return _production_settings_out(settings)


@router.put("/production-settings", summary="Настроить расход пакета и автовыпуск")
async def update_production_settings(
    data: ProductionSettingsUpdate,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from dz_fastapi.services.production_backflush import get_production_settings

    settings = await get_production_settings(session)
    for field, value in data.model_dump(exclude_none=True).items():
        setattr(settings, field, value)
    await session.commit()
    return _production_settings_out(settings)


@router.post(
    "/shipments/import-review/rematch",
    summary="Повторно сопоставить строки импортных реализаций по заказам и правилам",
)
async def rematch_imported_shipments(
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.services.diadoc_shipment_import import rematch_all_imported

    result = await rematch_all_imported(session)
    await session.commit()
    return result


@router.post(
    "/shipments/{doc_id}/items/",
    response_model=ShipmentDocumentItemOut,
    status_code=status.HTTP_201_CREATED,
    summary="Добавить строку в накладную (только DRAFT)",
)
async def add_shipment_item(
    doc_id: int,
    data: ShipmentDocumentItemCreate,
    session: AsyncSession = Depends(get_session),
):
    doc = await session.get(ShipmentDocument, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Накладная не найдена")
    if doc.status != ShipmentDocumentStatus.DRAFT:
        raise HTTPException(
            status_code=400,
            detail="Можно добавлять строки только в черновик",
        )
    if doc.assembly_managed:
        raise HTTPException(status_code=409, detail="Позиции добавляются из заказов клиента")
    customer_order_item = None
    if data.customer_order_item_id is not None:
        customer_order_item = await session.get(
            CustomerOrderItem, data.customer_order_item_id
        )
        if customer_order_item is None:
            raise HTTPException(
                status_code=404, detail="Строка заказа клиента не найдена"
            )
        if (
            doc.customer_order_id is not None
            and customer_order_item.order_id != doc.customer_order_id
        ):
            raise HTTPException(
                status_code=400,
                detail="Строка относится к другому заказу клиента",
            )
        if customer_order_item.autopart_id != data.autopart_id:
            raise HTTPException(
                status_code=400,
                detail=(
                    "Фактическая складская позиция не совпадает "
                    "со строкой заказа клиента"
                ),
            )
    elif doc.customer_order_id is not None:
        candidates = (
            (
                await session.execute(
                    select(CustomerOrderItem).where(
                        CustomerOrderItem.order_id == doc.customer_order_id,
                        CustomerOrderItem.autopart_id == data.autopart_id,
                        CustomerOrderItem.ship_qty > 0,
                    )
                )
            )
            .scalars()
            .all()
        )
        if len(candidates) == 1:
            customer_order_item = candidates[0]
    item = ShipmentDocumentItem(
        document_id=doc_id,
        autopart_id=data.autopart_id,
        customer_order_item_id=(
            customer_order_item.id if customer_order_item else None
        ),
        customer_oem=data.customer_oem
        or getattr(customer_order_item, "oem", None),
        customer_brand=data.customer_brand
        or getattr(customer_order_item, "brand", None),
        customer_name=data.customer_name
        or getattr(customer_order_item, "name", None),
        storage_location_id=data.storage_location_id,
        quantity=data.quantity,
        price=data.price,
        vat_rate=data.vat_rate,
        reserve_id=data.reserve_id,
        notes=data.notes,
    )
    session.add(item)
    await session.flush()

    result = await session.execute(
        select(ShipmentDocumentItem)
        .where(ShipmentDocumentItem.id == item.id)
        .options(
            selectinload(ShipmentDocumentItem.autopart).selectinload(
                AutoPart.brand
            ),
            selectinload(ShipmentDocumentItem.storage_location),
            selectinload(ShipmentDocumentItem.lot),
        )
    )
    item = result.scalar_one()
    await session.commit()
    return _shipment_item_to_out(item)


@router.patch(
    "/shipments/{doc_id}/items/{item_id}/",
    response_model=ShipmentDocumentItemOut,
    summary="Обновить строку накладной (только DRAFT)",
)
async def update_shipment_item(
    doc_id: int,
    item_id: int,
    data: ShipmentDocumentItemUpdate,
    session: AsyncSession = Depends(get_session),
):
    doc = (await session.execute(
        select(ShipmentDocument).where(ShipmentDocument.id == doc_id)
        .with_for_update(of=ShipmentDocument)
    )).scalar_one_or_none()
    if doc is None:
        raise HTTPException(status_code=404, detail="Накладная не найдена")
    if doc.status != ShipmentDocumentStatus.DRAFT:
        raise HTTPException(
            status_code=400,
            detail="Можно редактировать только черновик",
        )
    item = await session.get(ShipmentDocumentItem, item_id)
    if item is None or item.document_id != doc_id:
        raise HTTPException(status_code=404, detail="Строка не найдена")

    if doc.assembly_managed:
        if any(key not in {"quantity", "price", "notes"}
               for key in data.model_fields_set):
            raise HTTPException(status_code=409,
                                detail=("В этом черновике можно изменить "
                                        "количество, цену и примечание"))
        if data.quantity is not None:
            try:
                await validate_assembly_quantity(session, item, data.quantity)
            except ValueError as exc:
                raise HTTPException(status_code=409, detail=str(exc)) from exc

    for field, value in data.model_dump(exclude_unset=True).items():
        setattr(item, field, value)
    await session.flush()

    result = await session.execute(
        select(ShipmentDocumentItem)
        .where(ShipmentDocumentItem.id == item_id)
        .options(
            selectinload(ShipmentDocumentItem.autopart).selectinload(
                AutoPart.brand
            ),
            selectinload(ShipmentDocumentItem.storage_location),
            selectinload(ShipmentDocumentItem.lot),
        )
    )
    item = result.scalar_one()
    await session.commit()
    return _shipment_item_to_out(item)


@router.delete(
    "/shipments/{doc_id}/items/{item_id}/",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Удалить строку накладной (только DRAFT)",
)
async def delete_shipment_item(
    doc_id: int,
    item_id: int,
    session: AsyncSession = Depends(get_session),
):
    doc = (await session.execute(
        select(ShipmentDocument).where(ShipmentDocument.id == doc_id)
        .with_for_update(of=ShipmentDocument)
    )).scalar_one_or_none()
    if doc is None:
        raise HTTPException(status_code=404, detail="Накладная не найдена")
    if doc.status != ShipmentDocumentStatus.DRAFT:
        raise HTTPException(
            status_code=400,
            detail="Можно удалять строки только в черновике",
        )
    item = await session.get(ShipmentDocumentItem, item_id)
    if item is None or item.document_id != doc_id:
        raise HTTPException(status_code=404, detail="Строка не найдена")
    if doc.assembly_managed:
        from dz_fastapi.models.inventory import ShipmentPackageItem
        boxed = (await session.execute(
            select(ShipmentPackageItem.id).where(
                ShipmentPackageItem.shipment_item_id == item.id).limit(1)
        )).scalar_one_or_none()
        if boxed is not None:
            raise HTTPException(status_code=409,
                                detail="Сначала уберите позицию из коробки")
    await session.delete(item)
    await session.commit()


@router.post(
    "/shipments/{doc_id}/post/",
    response_model=ShipmentPostResult,
    summary="Провести накладную на отгрузку",
    description=(
        "Снимает резервы, расходует FIFO-лоты, уменьшает остатки, "
        "создаёт StockMovement(SHIPMENT) для каждой строки."
    ),
)
async def post_shipment(
    doc_id: int,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(get_current_user),
):
    try:
        result = await post_shipment_document(session, doc_id, user_id=current_user.id)
    except CreditLimitExceeded as exc:
        raise HTTPException(status_code=409, detail=exc.to_detail()) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    await session.commit()
    return ShipmentPostResult(
        document_id=doc_id,
        movements_created=result["movements_created"],
        reserves_released=result["reserves_released"],
        lots_consumed=result["lot_ids"],
        credit_warning=result.get("credit_warning"),
        emex_stickers=result.get("emex_stickers"),
    )


@router.post(
    "/shipments/{doc_id}/unpost/",
    response_model=dict,
    summary="Отменить проводку накладной",
    description=(
        "Создаёт обратные движения, восстанавливает остатки и лоты. "
        "Резервы не восстанавливаются — при необходимости создайте новые."
    ),
)
async def unpost_shipment(
    doc_id: int,
    session: AsyncSession = Depends(get_session),
):
    try:
        result = await unpost_shipment_document(session, doc_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    await session.commit()
    return result


@router.delete(
    "/shipments/{doc_id}/",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Удалить накладную (только DRAFT или CANCELLED)",
)
async def delete_shipment_document(
    doc_id: int,
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.models.ozon import OzonFulfillment

    doc = await session.scalar(
        select(ShipmentDocument).where(ShipmentDocument.id == doc_id)
        .with_for_update(of=ShipmentDocument)
    )
    if doc is None:
        raise HTTPException(status_code=404, detail="Накладная не найдена")
    if doc.status == ShipmentDocumentStatus.POSTED:
        raise HTTPException(
            status_code=400,
            detail="Проведённую накладную нельзя удалить — сначала отмените проводку",
        )
    if await session.scalar(select(OzonFulfillment.id).where(
        OzonFulfillment.shipment_id == doc.id,
        OzonFulfillment.assembly_state.in_(("marks_pending", "pending")),
    )):
        raise HTTPException(status_code=409, detail="Сборка накладной уже передана в Ozon")
    await session.delete(doc)
    await session.commit()


# ═══════════════════════════════════════════════════════════════════════════════
# Возвраты
# ═══════════════════════════════════════════════════════════════════════════════


def _return_item_to_out(item: ReturnItem) -> ReturnItemOut:
    autopart = getattr(item, "autopart", None)
    location = getattr(item, "storage_location", None)
    return ReturnItemOut(
        marking_codes=item.marking_codes or [],
        id=item.id,
        return_from_customer_id=item.return_from_customer_id,
        return_to_supplier_id=item.return_to_supplier_id,
        shipment_item_id=item.shipment_item_id,
        supplier_receipt_item_id=item.supplier_receipt_item_id,
        customer_order_item_id=item.customer_order_item_id,
        supplier_order_item_id=item.supplier_order_item_id,
        order_item_id=item.order_item_id,
        autopart_id=item.autopart_id,
        storage_location_id=item.storage_location_id,
        lot_id=item.lot_id,
        quantity=item.quantity,
        price=item.price,
        vat_rate=item.vat_rate,
        price_includes_vat=item.price_includes_vat,
        gtd_number=item.gtd_number,
        country_code=item.country_code,
        country_name=item.country_name,
        oem_number=item.oem_number,
        brand_name=item.brand_name,
        autopart_name=item.autopart_name,
        notes=item.notes,
        storage_location_name=location.name if location else None,
        autopart_oem=autopart.oem_number if autopart else item.oem_number,
        autopart_brand=(
            autopart.brand.name
            if autopart is not None and autopart.brand is not None
            else item.brand_name
        ),
    )


def _customer_return_to_out(doc: ReturnFromCustomer) -> ReturnFromCustomerOut:
    customer = getattr(doc, "customer", None)
    warehouse = getattr(doc, "warehouse", None)
    diadoc_outgoing = getattr(doc, "diadoc_outgoing_document", None)
    items = [_return_item_to_out(item) for item in (doc.items or [])]
    return ReturnFromCustomerOut(
        id=doc.id,
        doc_number=doc.doc_number,
        doc_date=doc.doc_date,
        status=doc.status,
        customer_id=doc.customer_id,
        customer_name=customer.document_name if customer else None,
        shipment_document_id=doc.shipment_document_id,
        source_diadoc_outgoing_document_id=(
            doc.source_diadoc_outgoing_document_id
        ),
        source_kind=doc.source_kind,
        external_document_number=doc.external_document_number,
        external_document_date=doc.external_document_date,
        source_document_number=doc.source_document_number,
        source_document_date=doc.source_document_date,
        source_file_name=doc.source_file_name,
        warehouse_id=doc.warehouse_id,
        warehouse_name=warehouse.name if warehouse else None,
        diadoc_outgoing_document_id=doc.diadoc_outgoing_document_id,
        diadoc_outgoing_status=(
            diadoc_outgoing.status if diadoc_outgoing else None
        ),
        reason=doc.reason,
        notes=doc.notes,
        external_id=doc.external_id,
        sync_status=doc.sync_status,
        created_at=doc.created_at,
        approved_at=doc.approved_at,
        shipped_at=doc.shipped_at,
        confirmed_at=doc.confirmed_at,
        rejected_at=doc.rejected_at,
        items=items,
        total_quantity=sum(
            int(item.quantity or 0) for item in doc.items or []
        ),
    )


def _customer_return_to_list_item(
    doc: ReturnFromCustomer,
) -> ReturnFromCustomerListItem:
    customer = getattr(doc, "customer", None)
    warehouse = getattr(doc, "warehouse", None)
    diadoc_outgoing = getattr(doc, "diadoc_outgoing_document", None)
    return ReturnFromCustomerListItem(
        id=doc.id,
        doc_number=doc.doc_number,
        doc_date=doc.doc_date,
        status=doc.status,
        customer_id=doc.customer_id,
        customer_name=customer.document_name if customer else None,
        shipment_document_id=doc.shipment_document_id,
        warehouse_id=doc.warehouse_id,
        warehouse_name=warehouse.name if warehouse else None,
        reason=doc.reason,
        item_count=len(doc.items or []),
        total_quantity=sum(
            int(item.quantity or 0) for item in doc.items or []
        ),
        diadoc_outgoing_document_id=doc.diadoc_outgoing_document_id,
        diadoc_outgoing_status=(
            diadoc_outgoing.status if diadoc_outgoing else None
        ),
        sync_status=doc.sync_status,
        created_at=doc.created_at,
        approved_at=doc.approved_at,
        shipped_at=doc.shipped_at,
        confirmed_at=doc.confirmed_at,
        rejected_at=doc.rejected_at,
    )


def _supplier_return_to_out(doc: ReturnToSupplier) -> ReturnToSupplierOut:
    provider = getattr(doc, "provider", None)
    warehouse = getattr(doc, "warehouse", None)
    diadoc_outgoing = getattr(doc, "diadoc_outgoing_document", None)
    items = [_return_item_to_out(item) for item in (doc.items or [])]
    return ReturnToSupplierOut(
        id=doc.id,
        doc_number=doc.doc_number,
        doc_date=doc.doc_date,
        status=doc.status,
        provider_id=doc.provider_id,
        provider_name=provider.name if provider else None,
        supplier_receipt_id=doc.supplier_receipt_id,
        warehouse_id=doc.warehouse_id,
        warehouse_name=warehouse.name if warehouse else None,
        diadoc_outgoing_document_id=doc.diadoc_outgoing_document_id,
        diadoc_outgoing_status=(
            diadoc_outgoing.status if diadoc_outgoing else None
        ),
        diadoc_incoming_document_id=doc.diadoc_incoming_document_id,
        supplier_receipt_correction_id=doc.supplier_receipt_correction_id,
        diadoc_status=doc.diadoc_status,
        diadoc_status_updated_at=doc.diadoc_status_updated_at,
        reason=doc.reason,
        notes=doc.notes,
        external_id=doc.external_id,
        sync_status=doc.sync_status,
        created_at=doc.created_at,
        approved_at=doc.approved_at,
        shipped_at=doc.shipped_at,
        confirmed_at=doc.confirmed_at,
        rejected_at=doc.rejected_at,
        items=items,
        total_quantity=sum(
            int(item.quantity or 0) for item in doc.items or []
        ),
    )


def _supplier_return_to_list_item(
    doc: ReturnToSupplier,
) -> ReturnToSupplierListItem:
    provider = getattr(doc, "provider", None)
    warehouse = getattr(doc, "warehouse", None)
    diadoc_outgoing = getattr(doc, "diadoc_outgoing_document", None)
    return ReturnToSupplierListItem(
        id=doc.id,
        doc_number=doc.doc_number,
        doc_date=doc.doc_date,
        status=doc.status,
        provider_id=doc.provider_id,
        provider_name=provider.name if provider else None,
        supplier_receipt_id=doc.supplier_receipt_id,
        warehouse_id=doc.warehouse_id,
        warehouse_name=warehouse.name if warehouse else None,
        reason=doc.reason,
        item_count=len(doc.items or []),
        total_quantity=sum(
            int(item.quantity or 0) for item in doc.items or []
        ),
        diadoc_outgoing_document_id=doc.diadoc_outgoing_document_id,
        diadoc_outgoing_status=(
            diadoc_outgoing.status if diadoc_outgoing else None
        ),
        diadoc_incoming_document_id=doc.diadoc_incoming_document_id,
        supplier_receipt_correction_id=doc.supplier_receipt_correction_id,
        diadoc_status=doc.diadoc_status,
        diadoc_status_updated_at=doc.diadoc_status_updated_at,
        sync_status=doc.sync_status,
        created_at=doc.created_at,
        approved_at=doc.approved_at,
        shipped_at=doc.shipped_at,
        confirmed_at=doc.confirmed_at,
        rejected_at=doc.rejected_at,
    )


async def _load_customer_return_doc(
    session: AsyncSession,
    doc_id: int,
) -> ReturnFromCustomer | None:
    result = await session.execute(
        select(ReturnFromCustomer)
        .where(ReturnFromCustomer.id == doc_id)
        .options(
            selectinload(ReturnFromCustomer.customer),
            selectinload(ReturnFromCustomer.warehouse),
            selectinload(ReturnFromCustomer.shipment_document),
            selectinload(ReturnFromCustomer.items)
            .selectinload(ReturnItem.autopart)
            .selectinload(AutoPart.brand),
            selectinload(ReturnFromCustomer.items).selectinload(
                ReturnItem.storage_location
            ),
            selectinload(ReturnFromCustomer.items).selectinload(
                ReturnItem.lot
            ),
        )
    )
    return result.scalar_one_or_none()


async def _load_supplier_return_doc(
    session: AsyncSession,
    doc_id: int,
) -> ReturnToSupplier | None:
    result = await session.execute(
        select(ReturnToSupplier)
        .where(ReturnToSupplier.id == doc_id)
        .options(
            selectinload(ReturnToSupplier.provider),
            selectinload(ReturnToSupplier.warehouse),
            selectinload(ReturnToSupplier.supplier_receipt),
            selectinload(ReturnToSupplier.items)
            .selectinload(ReturnItem.autopart)
            .selectinload(AutoPart.brand),
            selectinload(ReturnToSupplier.items).selectinload(
                ReturnItem.storage_location
            ),
            selectinload(ReturnToSupplier.items).selectinload(ReturnItem.lot),
        )
    )
    return result.scalar_one_or_none()


async def _populate_return_item_from_payload(
    session: AsyncSession,
    item: ReturnItem,
    payload: ReturnItemCreate | ReturnItemUpdate,
) -> None:
    explicit = payload.model_dump(exclude_unset=True)

    shipment_item_id = explicit.get("shipment_item_id")
    if shipment_item_id is not None:
        shipment_item = (
            await session.execute(
                select(ShipmentDocumentItem)
                .where(ShipmentDocumentItem.id == shipment_item_id)
                .options(
                    selectinload(ShipmentDocumentItem.autopart).selectinload(
                        AutoPart.brand
                    ),
                    selectinload(ShipmentDocumentItem.lot),
                )
            )
        ).scalar_one_or_none()
        if shipment_item is None:
            raise HTTPException(
                status_code=404,
                detail="Строка отгрузки для возврата не найдена",
            )
        item.shipment_item_id = shipment_item.id
        item.autopart_id = shipment_item.autopart_id
        if "storage_location_id" in explicit:
            item.storage_location_id = explicit.get("storage_location_id")
        item.price = explicit.get("price", shipment_item.price)
        item.vat_rate = explicit.get("vat_rate", shipment_item.vat_rate)
        item.oem_number = (
            getattr(shipment_item, "customer_oem", None)
            or getattr(
                getattr(shipment_item, "autopart", None), "oem_number", None
            )
            or item.oem_number
        )
        item.brand_name = (
            getattr(shipment_item, "customer_brand", None)
            or getattr(
                getattr(
                    getattr(shipment_item, "autopart", None), "brand", None
                ),
                "name",
                None,
            )
            or item.brand_name
        )
        item.autopart_name = (
            getattr(shipment_item, "customer_name", None)
            or getattr(getattr(shipment_item, "autopart", None), "name", None)
            or item.autopart_name
        )
        source_lot = getattr(shipment_item, "lot", None)
        if source_lot is not None:
            item.gtd_number = item.gtd_number or source_lot.gtd_number
            item.country_code = item.country_code or source_lot.country_code
            item.country_name = item.country_name or source_lot.country_name

    supplier_receipt_item_id = explicit.get("supplier_receipt_item_id")
    if supplier_receipt_item_id is not None:
        source_item = (
            await session.execute(
                select(SupplierReceiptItem)
                .where(SupplierReceiptItem.id == supplier_receipt_item_id)
                .options(selectinload(SupplierReceiptItem.autopart))
            )
        ).scalar_one_or_none()
        if source_item is None:
            raise HTTPException(
                status_code=404,
                detail="Строка поступления для возврата не найдена",
            )
        item.supplier_receipt_item_id = source_item.id
        item.autopart_id = source_item.autopart_id
        item.price = explicit.get("price", source_item.price)
        item.gtd_number = source_item.gtd_code
        item.country_code = source_item.country_code
        item.country_name = source_item.country_name
        item.oem_number = source_item.oem_number
        item.brand_name = source_item.brand_name
        item.autopart_name = source_item.autopart_name
        item.customer_order_item_id = source_item.customer_order_item_id
        item.supplier_order_item_id = source_item.supplier_order_item_id
        item.order_item_id = source_item.order_item_id

        if explicit.get("lot_id") is None:
            lot_stmt = (
                select(StockLot.id)
                .where(
                    StockLot.source_receipt_item_id == source_item.id,
                    StockLot.remaining_quantity > 0,
                )
                .order_by(StockLot.received_at.asc(), StockLot.id.asc())
                .limit(1)
            )
            item.lot_id = (
                await session.execute(lot_stmt)
            ).scalar_one_or_none()

    for field, value in explicit.items():
        setattr(item, field, value)

    if item.autopart_id is None:
        raise HTTPException(
            status_code=400,
            detail="Не удалось определить запчасть для строки возврата",
        )


@router.get(
    "/customer-returns/",
    response_model=List[ReturnFromCustomerListItem],
    summary="Список возвратов от клиентов",
)
async def list_customer_returns(
    status_filter: Optional[ReturnDocumentStatus] = Query(
        None,
        alias="status",
    ),
    customer_id: Optional[int] = Query(None),
    shipment_document_id: Optional[int] = Query(None),
    warehouse_id: Optional[int] = Query(None),
    offset: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=500),
    session: AsyncSession = Depends(get_session),
):
    stmt = (
        select(ReturnFromCustomer)
        .options(
            selectinload(ReturnFromCustomer.items),
            selectinload(ReturnFromCustomer.customer),
            selectinload(ReturnFromCustomer.warehouse),
        )
        .order_by(
            ReturnFromCustomer.doc_date.desc(), ReturnFromCustomer.id.desc()
        )
        .offset(offset)
        .limit(limit)
    )
    if status_filter is not None:
        stmt = stmt.where(ReturnFromCustomer.status == status_filter)
    if customer_id is not None:
        stmt = stmt.where(ReturnFromCustomer.customer_id == customer_id)
    if shipment_document_id is not None:
        stmt = stmt.where(
            ReturnFromCustomer.shipment_document_id == shipment_document_id
        )
    if warehouse_id is not None:
        stmt = stmt.where(ReturnFromCustomer.warehouse_id == warehouse_id)
    rows = (await session.execute(stmt)).scalars().all()
    return [_customer_return_to_list_item(row) for row in rows]


@router.post(
    "/customer-returns/",
    response_model=ReturnFromCustomerOut,
    status_code=status.HTTP_201_CREATED,
    summary="Создать возврат от клиента",
)
async def create_customer_return(
    data: ReturnFromCustomerCreate,
    session: AsyncSession = Depends(get_session),
):
    doc = ReturnFromCustomer(
        doc_number=data.doc_number,
        doc_date=data.doc_date or now_moscow(),
        customer_id=data.customer_id,
        shipment_document_id=data.shipment_document_id,
        warehouse_id=data.warehouse_id,
        reason=data.reason,
        notes=data.notes,
        external_id=data.external_id,
        status=ReturnDocumentStatus.CREATED,
    )
    if doc.shipment_document_id:
        shipment = await session.get(
            ShipmentDocument, doc.shipment_document_id
        )
        if shipment is not None:
            if doc.customer_id is None:
                doc.customer_id = shipment.customer_id
            if doc.warehouse_id is None:
                doc.warehouse_id = shipment.warehouse_id
    session.add(doc)
    await session.flush()

    for item_payload in data.items:
        item = ReturnItem(
            return_from_customer_id=doc.id,
            quantity=item_payload.quantity,
            notes=item_payload.notes,
        )
        session.add(item)
        await session.flush()
        await _populate_return_item_from_payload(session, item, item_payload)

    await session.flush()
    doc = await _load_customer_return_doc(session, doc.id)
    await session.commit()
    return _customer_return_to_out(doc)


@router.get(
    "/customer-returns/{doc_id}/",
    response_model=ReturnFromCustomerOut,
    summary="Возврат от клиента по ID",
)
async def get_customer_return(
    doc_id: int,
    session: AsyncSession = Depends(get_session),
):
    doc = await _load_customer_return_doc(session, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Возврат не найден")
    return _customer_return_to_out(doc)


@router.patch(
    "/customer-returns/{doc_id}/",
    response_model=ReturnFromCustomerOut,
    summary="Обновить возврат от клиента",
)
async def update_customer_return(
    doc_id: int,
    data: ReturnFromCustomerUpdate,
    session: AsyncSession = Depends(get_session),
):
    doc = await session.get(ReturnFromCustomer, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Возврат не найден")
    if doc.status != ReturnDocumentStatus.CREATED:
        raise HTTPException(
            status_code=400,
            detail="Редактировать можно только возврат в статусе CREATED",
        )
    for field, value in data.model_dump(exclude_unset=True).items():
        setattr(doc, field, value)
    await session.flush()
    doc = await _load_customer_return_doc(session, doc_id)
    await session.commit()
    return _customer_return_to_out(doc)


@router.post(
    "/customer-returns/{doc_id}/items/",
    response_model=ReturnItemOut,
    status_code=status.HTTP_201_CREATED,
    summary="Добавить строку в возврат от клиента",
)
async def add_customer_return_item(
    doc_id: int,
    data: ReturnItemCreate,
    session: AsyncSession = Depends(get_session),
):
    doc = await session.get(ReturnFromCustomer, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Возврат не найден")
    if doc.status != ReturnDocumentStatus.CREATED:
        raise HTTPException(
            status_code=400,
            detail="Добавлять строки можно только в CREATED",
        )
    item = ReturnItem(
        return_from_customer_id=doc_id,
        quantity=data.quantity,
        notes=data.notes,
    )
    session.add(item)
    await session.flush()
    await _populate_return_item_from_payload(session, item, data)
    await session.flush()
    result = await session.execute(
        select(ReturnItem)
        .where(ReturnItem.id == item.id)
        .options(
            selectinload(ReturnItem.autopart).selectinload(AutoPart.brand),
            selectinload(ReturnItem.storage_location),
            selectinload(ReturnItem.lot),
        )
    )
    item = result.scalar_one()
    await session.commit()
    return _return_item_to_out(item)


@router.patch(
    "/customer-returns/{doc_id}/items/{item_id}/",
    response_model=ReturnItemOut,
    summary="Обновить строку возврата от клиента",
)
async def update_customer_return_item(
    doc_id: int,
    item_id: int,
    data: ReturnItemUpdate,
    session: AsyncSession = Depends(get_session),
):
    doc = await session.get(ReturnFromCustomer, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Возврат не найден")
    if doc.status != ReturnDocumentStatus.CREATED:
        raise HTTPException(
            status_code=400,
            detail="Редактировать строки можно только в CREATED",
        )
    item = await session.get(ReturnItem, item_id)
    if item is None or item.return_from_customer_id != doc_id:
        raise HTTPException(status_code=404, detail="Строка не найдена")
    await _populate_return_item_from_payload(session, item, data)
    await session.flush()
    result = await session.execute(
        select(ReturnItem)
        .where(ReturnItem.id == item.id)
        .options(
            selectinload(ReturnItem.autopart).selectinload(AutoPart.brand),
            selectinload(ReturnItem.storage_location),
            selectinload(ReturnItem.lot),
        )
    )
    item = result.scalar_one()
    await session.commit()
    return _return_item_to_out(item)


@router.delete(
    "/customer-returns/{doc_id}/items/{item_id}/",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Удалить строку возврата от клиента",
)
async def delete_customer_return_item(
    doc_id: int,
    item_id: int,
    session: AsyncSession = Depends(get_session),
):
    doc = await session.get(ReturnFromCustomer, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Возврат не найден")
    if doc.status != ReturnDocumentStatus.CREATED:
        raise HTTPException(
            status_code=400,
            detail="Удалять строки можно только в CREATED",
        )
    item = await session.get(ReturnItem, item_id)
    if item is None or item.return_from_customer_id != doc_id:
        raise HTTPException(status_code=404, detail="Строка не найдена")
    await session.delete(item)
    await session.commit()


@router.post(
    "/customer-returns/{doc_id}/approve/",
    response_model=ReturnFromCustomerOut,
    summary="Согласовать возврат от клиента",
)
async def approve_customer_return(
    doc_id: int,
    session: AsyncSession = Depends(get_session),
):
    try:
        await approve_return_from_customer(session, doc_id=doc_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    doc = await _load_customer_return_doc(session, doc_id)
    await session.commit()
    return _customer_return_to_out(doc)


@router.post(
    "/customer-returns/{doc_id}/ship/",
    response_model=ReturnFromCustomerOut,
    summary="Перевести возврат от клиента в SHIPPED",
)
async def ship_customer_return(
    doc_id: int,
    session: AsyncSession = Depends(get_session),
):
    try:
        await ship_return_from_customer(session, doc_id=doc_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    doc = await _load_customer_return_doc(session, doc_id)
    await session.commit()
    return _customer_return_to_out(doc)


@router.post(
    "/customer-returns/{doc_id}/confirm/",
    response_model=ReturnFromCustomerOut,
    summary="Подтвердить приёмку возврата от клиента",
)
async def confirm_customer_return(
    doc_id: int,
    scans: dict[int, list[str]] | None = None,
    session: AsyncSession = Depends(get_session),
):
    try:
        await confirm_return_from_customer(session, doc_id=doc_id, scans=scans)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    doc = await _load_customer_return_doc(session, doc_id)
    await session.commit()
    return _customer_return_to_out(doc)


@router.post(
    "/customer-returns/{doc_id}/reject/",
    response_model=ReturnFromCustomerOut,
    summary="Отклонить возврат от клиента",
)
async def reject_customer_return(
    doc_id: int,
    session: AsyncSession = Depends(get_session),
):
    try:
        await reject_return_from_customer(session, doc_id=doc_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    doc = await _load_customer_return_doc(session, doc_id)
    await session.commit()
    return _customer_return_to_out(doc)


@router.delete(
    "/customer-returns/{doc_id}/",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Удалить возврат от клиента",
)
async def delete_customer_return(
    doc_id: int,
    session: AsyncSession = Depends(get_session),
):
    doc = await session.get(ReturnFromCustomer, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Возврат не найден")
    if doc.source_kind == "ozon_fbs":
        raise HTTPException(
            status_code=409, detail="Для возврата Ozon используйте действие «Отклонить»",
        )
    if doc.status not in {
        ReturnDocumentStatus.CREATED,
        ReturnDocumentStatus.REJECTED,
    }:
        raise HTTPException(
            status_code=400,
            detail="Удалять можно только CREATED или REJECTED возврат",
        )
    await session.delete(doc)
    await session.commit()


@router.get(
    "/supplier-returns/",
    response_model=List[ReturnToSupplierListItem],
    summary="Список возвратов поставщикам",
)
async def list_supplier_returns(
    status_filter: Optional[ReturnDocumentStatus] = Query(
        None,
        alias="status",
    ),
    provider_id: Optional[int] = Query(None),
    supplier_receipt_id: Optional[int] = Query(None),
    warehouse_id: Optional[int] = Query(None),
    offset: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=500),
    session: AsyncSession = Depends(get_session),
):
    stmt = (
        select(ReturnToSupplier)
        .options(
            selectinload(ReturnToSupplier.items),
            selectinload(ReturnToSupplier.provider),
            selectinload(ReturnToSupplier.warehouse),
        )
        .order_by(ReturnToSupplier.doc_date.desc(), ReturnToSupplier.id.desc())
        .offset(offset)
        .limit(limit)
    )
    if status_filter is not None:
        stmt = stmt.where(ReturnToSupplier.status == status_filter)
    if provider_id is not None:
        stmt = stmt.where(ReturnToSupplier.provider_id == provider_id)
    if supplier_receipt_id is not None:
        stmt = stmt.where(
            ReturnToSupplier.supplier_receipt_id == supplier_receipt_id
        )
    if warehouse_id is not None:
        stmt = stmt.where(ReturnToSupplier.warehouse_id == warehouse_id)
    rows = (await session.execute(stmt)).scalars().all()
    return [_supplier_return_to_list_item(row) for row in rows]


@router.post(
    "/supplier-returns/",
    response_model=ReturnToSupplierOut,
    status_code=status.HTTP_201_CREATED,
    summary="Создать возврат поставщику",
)
async def create_supplier_return(
    data: ReturnToSupplierCreate,
    session: AsyncSession = Depends(get_session),
):
    doc = ReturnToSupplier(
        doc_number=data.doc_number,
        doc_date=data.doc_date or now_moscow(),
        provider_id=data.provider_id,
        supplier_receipt_id=data.supplier_receipt_id,
        warehouse_id=data.warehouse_id,
        reason=data.reason,
        notes=data.notes,
        external_id=data.external_id,
        status=ReturnDocumentStatus.CREATED,
    )
    if doc.supplier_receipt_id:
        receipt = await session.get(SupplierReceipt, doc.supplier_receipt_id)
        if receipt is not None:
            if doc.provider_id is None:
                doc.provider_id = getattr(receipt, "provider_id", None)
            if doc.warehouse_id is None:
                doc.warehouse_id = getattr(receipt, "warehouse_id", None)
    session.add(doc)
    await session.flush()

    for item_payload in data.items:
        item = ReturnItem(
            return_to_supplier_id=doc.id,
            quantity=item_payload.quantity,
            notes=item_payload.notes,
        )
        session.add(item)
        await session.flush()
        await _populate_return_item_from_payload(session, item, item_payload)

    await session.flush()
    doc = await _load_supplier_return_doc(session, doc.id)
    await session.commit()
    return _supplier_return_to_out(doc)


@router.get(
    "/supplier-returns/{doc_id}/",
    response_model=ReturnToSupplierOut,
    summary="Возврат поставщику по ID",
)
async def get_supplier_return(
    doc_id: int,
    session: AsyncSession = Depends(get_session),
):
    doc = await _load_supplier_return_doc(session, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Возврат не найден")
    return _supplier_return_to_out(doc)


@router.patch(
    "/supplier-returns/{doc_id}/",
    response_model=ReturnToSupplierOut,
    summary="Обновить возврат поставщику",
)
async def update_supplier_return(
    doc_id: int,
    data: ReturnToSupplierUpdate,
    session: AsyncSession = Depends(get_session),
):
    doc = await session.get(ReturnToSupplier, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Возврат не найден")
    if doc.status != ReturnDocumentStatus.CREATED:
        raise HTTPException(
            status_code=400,
            detail="Редактировать можно только возврат в статусе CREATED",
        )
    for field, value in data.model_dump(exclude_unset=True).items():
        setattr(doc, field, value)
    await session.flush()
    doc = await _load_supplier_return_doc(session, doc_id)
    await session.commit()
    return _supplier_return_to_out(doc)


@router.post(
    "/supplier-returns/{doc_id}/items/",
    response_model=ReturnItemOut,
    status_code=status.HTTP_201_CREATED,
    summary="Добавить строку в возврат поставщику",
)
async def add_supplier_return_item(
    doc_id: int,
    data: ReturnItemCreate,
    session: AsyncSession = Depends(get_session),
):
    doc = await session.get(ReturnToSupplier, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Возврат не найден")
    if doc.status != ReturnDocumentStatus.CREATED:
        raise HTTPException(
            status_code=400,
            detail="Добавлять строки можно только в CREATED",
        )
    item = ReturnItem(
        return_to_supplier_id=doc_id,
        quantity=data.quantity,
        notes=data.notes,
    )
    session.add(item)
    await session.flush()
    await _populate_return_item_from_payload(session, item, data)
    await session.flush()
    result = await session.execute(
        select(ReturnItem)
        .where(ReturnItem.id == item.id)
        .options(
            selectinload(ReturnItem.autopart).selectinload(AutoPart.brand),
            selectinload(ReturnItem.storage_location),
            selectinload(ReturnItem.lot),
        )
    )
    item = result.scalar_one()
    await session.commit()
    return _return_item_to_out(item)


@router.patch(
    "/supplier-returns/{doc_id}/items/{item_id}/",
    response_model=ReturnItemOut,
    summary="Обновить строку возврата поставщику",
)
async def update_supplier_return_item(
    doc_id: int,
    item_id: int,
    data: ReturnItemUpdate,
    session: AsyncSession = Depends(get_session),
):
    doc = await session.get(ReturnToSupplier, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Возврат не найден")
    if doc.status != ReturnDocumentStatus.CREATED:
        raise HTTPException(
            status_code=400,
            detail="Редактировать строки можно только в CREATED",
        )
    item = await session.get(ReturnItem, item_id)
    if item is None or item.return_to_supplier_id != doc_id:
        raise HTTPException(status_code=404, detail="Строка не найдена")
    await _populate_return_item_from_payload(session, item, data)
    await session.flush()
    result = await session.execute(
        select(ReturnItem)
        .where(ReturnItem.id == item.id)
        .options(
            selectinload(ReturnItem.autopart).selectinload(AutoPart.brand),
            selectinload(ReturnItem.storage_location),
            selectinload(ReturnItem.lot),
        )
    )
    item = result.scalar_one()
    await session.commit()
    return _return_item_to_out(item)


@router.delete(
    "/supplier-returns/{doc_id}/items/{item_id}/",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Удалить строку возврата поставщику",
)
async def delete_supplier_return_item(
    doc_id: int,
    item_id: int,
    session: AsyncSession = Depends(get_session),
):
    doc = await session.get(ReturnToSupplier, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Возврат не найден")
    if doc.status != ReturnDocumentStatus.CREATED:
        raise HTTPException(
            status_code=400,
            detail="Удалять строки можно только в CREATED",
        )
    item = await session.get(ReturnItem, item_id)
    if item is None or item.return_to_supplier_id != doc_id:
        raise HTTPException(status_code=404, detail="Строка не найдена")
    await session.delete(item)
    await session.commit()


@router.post(
    "/supplier-returns/{doc_id}/approve/",
    response_model=ReturnToSupplierOut,
    summary="Согласовать возврат поставщику",
)
async def approve_supplier_return(
    doc_id: int,
    session: AsyncSession = Depends(get_session),
):
    try:
        await approve_return_to_supplier(session, doc_id=doc_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    doc = await _load_supplier_return_doc(session, doc_id)
    await session.commit()
    return _supplier_return_to_out(doc)


@router.post(
    "/supplier-returns/{doc_id}/ship/",
    response_model=ReturnToSupplierOut,
    summary="Отгрузить возврат поставщику",
)
async def ship_supplier_return(
    doc_id: int,
    scans: dict[int, list[str]] | None = None,
    session: AsyncSession = Depends(get_session),
):
    try:
        await ship_return_to_supplier(session, doc_id=doc_id, scans=scans)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    doc = await _load_supplier_return_doc(session, doc_id)
    await session.commit()
    return _supplier_return_to_out(doc)


@router.post(
    "/supplier-returns/{doc_id}/confirm/",
    response_model=ReturnToSupplierOut,
    summary="Подтвердить возврат поставщику",
)
async def confirm_supplier_return(
    doc_id: int,
    session: AsyncSession = Depends(get_session),
):
    try:
        await confirm_return_to_supplier(session, doc_id=doc_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    doc = await _load_supplier_return_doc(session, doc_id)
    await session.commit()
    return _supplier_return_to_out(doc)


@router.post(
    "/supplier-returns/{doc_id}/reject/",
    response_model=ReturnToSupplierOut,
    summary="Отклонить возврат поставщику",
)
async def reject_supplier_return(
    doc_id: int,
    session: AsyncSession = Depends(get_session),
):
    try:
        await reject_return_to_supplier(session, doc_id=doc_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    doc = await _load_supplier_return_doc(session, doc_id)
    await session.commit()
    return _supplier_return_to_out(doc)


@router.delete(
    "/supplier-returns/{doc_id}/",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Удалить возврат поставщику",
)
async def delete_supplier_return(
    doc_id: int,
    session: AsyncSession = Depends(get_session),
):
    doc = await session.get(ReturnToSupplier, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Возврат не найден")
    if doc.status not in {
        ReturnDocumentStatus.CREATED,
        ReturnDocumentStatus.REJECTED,
    }:
        raise HTTPException(
            status_code=400,
            detail="Удалять можно только CREATED или REJECTED возврат",
        )
    await session.delete(doc)
    await session.commit()


# ─── 1С Sync — ShipmentDocument ──────────────────────────────────────────────
# ВАЖНО: /shipments/export/ и /shipments/bulk-sync/ объявлены ДО /{doc_id}/
# чтобы FastAPI не пытался разобрать "export" как int.


@router.get(
    "/shipments/export/",
    response_model=ShipmentsExportOut,
    summary="Экспорт накладных для 1С (статус pending)",
)
async def export_shipments_for_1c(
    limit: int = Query(default=200, ge=1, le=1000),
    sync_status: SyncStatus = Query(default=SyncStatus.PENDING),
    session: AsyncSession = Depends(get_session),
):
    """Возвращает накладные с заданным sync_status для передачи в 1С.
    После обработки вызывайте `POST /shipments/bulk-sync/`.
    """
    stmt = (
        select(ShipmentDocument)
        .where(ShipmentDocument.sync_status == sync_status)
        .options(*_light_shipment_options())
        .order_by(ShipmentDocument.id)
        .limit(limit)
    )
    rows = (await session.execute(stmt)).scalars().all()
    items = await _shipment_list_items(session, rows)
    return ShipmentsExportOut(total=len(items), items=items)


@router.patch(
    "/shipments/{doc_id}/sync/",
    response_model=ShipmentDocumentListItem,
    summary="Обновить sync_status накладной (из 1С)",
)
async def sync_shipment_document(
    doc_id: int,
    body: ShipmentSyncUpdate,
    session: AsyncSession = Depends(get_session),
):
    doc = await session.get(ShipmentDocument, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Накладная не найдена")
    doc.sync_status = body.sync_status
    if body.external_id is not None:
        doc.external_id = body.external_id
    await session.commit()
    await session.refresh(doc)
    stmt = (
        select(ShipmentDocument)
        .where(ShipmentDocument.id == doc_id)
        .options(
            selectinload(ShipmentDocument.items),
            selectinload(ShipmentDocument.customer),
            selectinload(ShipmentDocument.warehouse),
        )
    )
    doc = (await session.execute(stmt)).scalar_one()
    return _shipment_to_list_item(doc)


@router.post(
    "/shipments/bulk-sync/",
    response_model=ShipmentBulkSyncResult,
    summary="Массовое обновление sync_status накладных (подтверждение из 1С)",
)
async def bulk_sync_shipments(
    body: ShipmentBulkSyncRequest,
    session: AsyncSession = Depends(get_session),
):
    ids = [i.shipment_id for i in body.items]
    existing = (
        (
            await session.execute(
                select(ShipmentDocument.id).where(ShipmentDocument.id.in_(ids))
            )
        )
        .scalars()
        .all()
    )
    existing_set = set(existing)

    updated = 0
    errors = []
    for item in body.items:
        if item.shipment_id not in existing_set:
            errors.append(item.shipment_id)
            continue
        stmt = (
            update(ShipmentDocument)
            .where(ShipmentDocument.id == item.shipment_id)
            .values(
                sync_status=item.sync_status,
                **(
                    {"external_id": item.external_id}
                    if item.external_id
                    else {}
                ),
            )
        )
        await session.execute(stmt)
        updated += 1
    await session.commit()
    return ShipmentBulkSyncResult(updated=updated, errors=errors)


# ─── 1С Sync — StockDocument ──────────────────────────────────────────────────
# ВАЖНО: /documents/export/ и /documents/bulk-sync/ уже стоят ПОСЛЕ
# параметрических /{doc_id}/ для StockDocument — поэтому используем
# вспомогательные пути без конфликта с int.
# Маршруты /documents/export-1c/ и /documents/bulk-sync-1c/ выбраны
# чтобы не пересекаться с существующими /{doc_id}/ роутами (там уже есть
# GET /documents/{id} и другие). Если переупорядочить — можно убрать суффикс.


@router.get(
    "/documents/export-1c/",
    response_model=DocumentsExportOut,
    summary="Экспорт документов оприходования/списания для 1С",
)
async def export_documents_for_1c(
    limit: int = Query(default=200, ge=1, le=1000),
    sync_status: SyncStatus = Query(default=SyncStatus.PENDING),
    doc_type: Optional[StockDocumentType] = Query(default=None),
    session: AsyncSession = Depends(get_session),
):
    """Возвращает StockDocument-ы с заданным sync_status."""
    stmt = (
        select(StockDocument)
        .where(StockDocument.sync_status == sync_status)
        .options(
            selectinload(StockDocument.items),
            selectinload(StockDocument.warehouse),
        )
        .order_by(StockDocument.id)
        .limit(limit)
    )
    if doc_type is not None:
        stmt = stmt.where(StockDocument.doc_type == doc_type)
    rows = (await session.execute(stmt)).scalars().all()
    items = [_doc_to_list_item(r) for r in rows]
    return DocumentsExportOut(total=len(items), items=items)


@router.patch(
    "/documents/{doc_id}/sync/",
    response_model=StockDocumentListItem,
    summary="Обновить sync_status документа (из 1С)",
)
async def sync_stock_document(
    doc_id: int,
    body: DocumentSyncUpdate,
    session: AsyncSession = Depends(get_session),
):
    doc = await session.get(StockDocument, doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="Документ не найден")
    doc.sync_status = body.sync_status
    if body.external_id is not None:
        doc.external_id = body.external_id
    await session.commit()
    await session.refresh(doc)
    stmt = (
        select(StockDocument)
        .where(StockDocument.id == doc_id)
        .options(
            selectinload(StockDocument.items),
            selectinload(StockDocument.warehouse),
        )
    )
    doc = (await session.execute(stmt)).scalar_one()
    return _doc_to_list_item(doc)


@router.post(
    "/documents/bulk-sync-1c/",
    response_model=DocumentBulkSyncResult,
    summary="Массовое обновление sync_status документов (подтверждение из 1С)",
)
async def bulk_sync_documents(
    body: DocumentBulkSyncRequest,
    session: AsyncSession = Depends(get_session),
):
    ids = [i.document_id for i in body.items]
    existing = (
        (
            await session.execute(
                select(StockDocument.id).where(StockDocument.id.in_(ids))
            )
        )
        .scalars()
        .all()
    )
    existing_set = set(existing)

    updated = 0
    errors = []
    for item in body.items:
        if item.document_id not in existing_set:
            errors.append(item.document_id)
            continue
        stmt = (
            update(StockDocument)
            .where(StockDocument.id == item.document_id)
            .values(
                sync_status=item.sync_status,
                **(
                    {"external_id": item.external_id}
                    if item.external_id
                    else {}
                ),
            )
        )
        await session.execute(stmt)
        updated += 1
    await session.commit()
    return DocumentBulkSyncResult(updated=updated, errors=errors)


# ── Маркировка (Честный знак): реестр КИЗ ────────────────────────────────


@router.get(
    "/marking-codes/summary",
    summary="Сводка по кодам маркировки",
)
async def marking_codes_summary(
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.services.marking_codes import get_marking_codes_summary

    return await get_marking_codes_summary(session)


@router.get(
    "/marking-codes",
    summary="Реестр кодов маркировки",
)
async def marking_codes_list(
    status_filter: Optional[str] = Query(default=None, alias="status"),
    autopart_id: Optional[int] = Query(default=None),
    q: Optional[str] = Query(default=None),
    limit: int = Query(default=200, ge=1, le=1000),
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.services.marking_codes import list_marking_codes

    return await list_marking_codes(
        session,
        status=status_filter,
        autopart_id=autopart_id,
        query=q,
        limit=limit,
    )


@router.get(
    "/marking-codes/discrepancies",
    summary="Расхождения приёмки: число КИЗ не совпадает со штуками",
)
async def marking_discrepancies(
    limit: int = Query(default=100, ge=1, le=500),
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.services.marking_codes import list_receipt_marking_discrepancies

    return await list_receipt_marking_discrepancies(
        session, limit=limit
    )


@router.get(
    "/marking-codes/{marking_code_id}/movements",
    summary="История движений кода маркировки",
)
async def marking_code_movements(
    marking_code_id: int,
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.services.marking_codes import get_marking_code_movements

    return await get_marking_code_movements(
        session, marking_code_id=marking_code_id
    )


# ── ГИС МТ (Честный знак) ────────────────────────────────────────────────


@router.get("/gis-mt/status", summary="Статус интеграции с ГИС МТ")
async def gis_mt_status(
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.services.gis_mt import get_gis_mt_status

    return await get_gis_mt_status(session)


@router.put(
    "/gis-mt/product-group",
    summary="Задать товарную группу ГИС МТ",
)
async def gis_mt_set_product_group(
    product_group: str = Query(...),
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.services.gis_mt import update_gis_mt_product_group

    return await update_gis_mt_product_group(
        session, product_group=product_group
    )


@router.get(
    "/document-numbering",
    summary="Собственная нумерация документов",
)
async def document_numbering_list(
    session: AsyncSession = Depends(get_session),
    _admin: User = Depends(require_admin),
):
    from dz_fastapi.services.document_numbering import get_numbering

    return await get_numbering(session)


@router.put(
    "/document-numbering/{kind}",
    summary="Настроить серию номеров документов",
)
async def document_numbering_update(
    kind: str,
    enabled: bool = Body(...),
    prefix: str = Body(default="", max_length=8),
    digits: int = Body(default=6),
    last_value: Optional[int] = Body(default=None),
    session: AsyncSession = Depends(get_session),
    _admin: User = Depends(require_admin),
):
    from dz_fastapi.services.document_numbering import update_numbering

    try:
        result = await update_numbering(
            session,
            kind,
            enabled=enabled,
            prefix=prefix,
            digits=digits,
            last_value=last_value,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    await session.commit()
    return result


@router.put(
    "/gis-mt/shipment-codes-auto-fifo",
    summary="Автоназначение кодов маркировки при проведении отгрузки",
)
async def gis_mt_set_shipment_codes_auto_fifo(
    enabled: bool = Query(...),
    session: AsyncSession = Depends(get_session),
    _admin: User = Depends(require_admin),
):
    from dz_fastapi.services.gis_mt import update_shipment_codes_auto_fifo

    return await update_shipment_codes_auto_fifo(session, enabled=enabled)


@router.post(
    "/shipments/{doc_id}/upd-email",
    summary="Отправить УПД клиенту на почту (для клиентов без ЭДО)",
)
async def shipment_upd_email(
    doc_id: int,
    to_email: Optional[str] = Body(default=None, embed=True, max_length=255),
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(require_admin),
):
    from dz_fastapi.services.shipment_upd_email import send_shipment_upd_email

    user_id = current_user.id
    try:
        result = await send_shipment_upd_email(
            session, doc_id, to_email=to_email, user_id=user_id
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    await session.commit()
    return result


@router.get(
    "/shipments/{doc_id}/marking-scan",
    summary="Коды маркировки отгрузки: нужно, назначено, отсканировано",
)
async def shipment_marking_scan_state(
    doc_id: int,
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.services.shipment_marking_scan import shipment_marking_state

    doc = await _load_shipment(session, doc_id)
    return await shipment_marking_state(session, doc)


@router.post(
    "/shipments/{doc_id}/marking-scan",
    summary="Скан кода маркировки при сборке отгрузки",
)
async def shipment_marking_scan(
    doc_id: int,
    code: str = Body(..., embed=True, min_length=1, max_length=512),
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(get_current_user),
):
    from dz_fastapi.services.shipment_marking_scan import (
        ShipmentMarkingScanError,
        record_shipment_aggregate_scan,
        record_shipment_marking_scan,
        shipment_marking_state,
    )

    user_id = current_user.id
    doc = await _load_shipment(session, doc_id, lock=True)
    if doc is None:
        raise HTTPException(status_code=404, detail="Отгрузка не найдена")
    try:
        result = await record_shipment_aggregate_scan(session, doc, code, user_id=user_id)
        if result is None:
            result = await record_shipment_marking_scan(session, doc, code, user_id=user_id)
    except ShipmentMarkingScanError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    await session.commit()
    session.expire_all()
    doc = await _load_shipment(session, doc_id)
    return {**result, "state": await shipment_marking_state(session, doc)}


@router.delete(
    "/shipments/{doc_id}/marking-scan/{scan_id}",
    summary="Убрать ошибочный скан кода маркировки",
)
async def shipment_marking_scan_delete(
    doc_id: int,
    scan_id: int,
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.models.inventory import ShipmentMarkingScan
    from dz_fastapi.services.shipment_marking_scan import shipment_marking_state

    await session.execute(
        select(ShipmentDocument.id).where(ShipmentDocument.id == doc_id).with_for_update()
    )
    from dz_fastapi.models.ozon import OzonFulfillment

    if await session.scalar(select(OzonFulfillment.id).where(
        OzonFulfillment.shipment_id == doc_id, OzonFulfillment.assembly_state != "new",
    )):
        raise HTTPException(status_code=409, detail="Коды уже связаны с отправлением Ozon")
    scan = await session.get(ShipmentMarkingScan, scan_id)
    if scan is None or scan.shipment_document_id != doc_id:
        raise HTTPException(status_code=404, detail="Скан не найден")
    await session.delete(scan)
    await session.commit()
    doc = await _load_shipment(session, doc_id)
    return await shipment_marking_state(session, doc)


@router.post(
    "/shipments/{doc_id}/marking-scan/auto-assign",
    summary="Назначить недостающие коды автоматически (администратор)",
)
async def shipment_marking_auto_assign(
    doc_id: int,
    session: AsyncSession = Depends(get_session),
    _admin: User = Depends(require_admin),
):
    from dz_fastapi.services.marking_codes import allocate_marking_codes_for_shipment_allocation
    from dz_fastapi.services.shipment_marking_scan import shipment_marking_state

    doc = await _load_shipment(session, doc_id, lock=True)
    if doc is None:
        raise HTTPException(status_code=404, detail="Отгрузка не найдена")
    if doc.status != ShipmentDocumentStatus.POSTED:
        raise HTTPException(
            status_code=409,
            detail="Коды назначаются только проведённой отгрузке",
        )
    from dz_fastapi.models.ozon import OzonFulfillment

    if await session.scalar(select(OzonFulfillment.id).where(
        OzonFulfillment.shipment_id == doc_id,
    )):
        raise HTTPException(status_code=409, detail="Для Ozon используются фактические сканы")
    assigned = 0
    for item in doc.items:
        for allocation in item.allocations:
            assigned += len(
                await allocate_marking_codes_for_shipment_allocation(
                    session,
                    allocation=allocation,
                    shipment_document_id=doc.id,
                    shipment_document_item_id=item.id,
                )
            )
    await session.commit()
    session.expire_all()
    doc = await _load_shipment(session, doc_id)
    return {"assigned": assigned, "state": await shipment_marking_state(session, doc)}


@router.post(
    "/gis-mt/auth/start",
    summary="Вход в ГИС МТ через облачную подпись (шаг 1: SMS)",
)
async def gis_mt_auth_start(
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.services.diadoc_integration import get_diadoc_client_for_session
    from dz_fastapi.services.gis_mt import start_gis_mt_auth_task

    try:
        integration, client = await get_diadoc_client_for_session(session)
        task = await start_gis_mt_auth_task(
            session,
            diadoc_client=client,
            environment=str(integration.environment or "staging"),
        )
        return {"task_id": int(task.id), "state": task.state}
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post(
    "/gis-mt/check",
    summary="Сверка кодов со статусами в ГИС МТ",
)
async def gis_mt_check(
    ids: Optional[List[int]] = Body(default=None, embed=True),
    limit: int = Query(default=1000, ge=1, le=5000),
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.services.gis_mt import check_marking_codes_with_gis

    try:
        return await check_marking_codes_with_gis(
            session,
            marking_code_ids=ids,
            limit=limit,
        )
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post(
    "/gis-mt/withdraw/{task_id:int}/check",
    summary="Проверить результат вывода из оборота",
)
async def check_withdrawal_result(
    task_id: int,
    document_id: str | None = Body(None, embed=True, max_length=255),
    session: AsyncSession = Depends(get_session),
    _admin: User = Depends(require_admin),
):
    from dz_fastapi.services.gis_mt import refresh_withdrawal

    try:
        task = await refresh_withdrawal(session, task_id, document_id)
        return {"state": task.state, "error": task.error_details}
    except Exception as exc:
        await session.rollback()
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post(
    "/gis-mt/withdraw/start",
    summary="Вывод кодов из оборота (шаг 1: SMS)",
)
async def gis_mt_withdraw_start(
    ids: List[int] = Body(..., embed=True),
    action: str = Body(default="OWN_USE", embed=True),
    document_number: Optional[str] = Body(default=None, embed=True),
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.crud.settings import crud_diadoc_integration_settings
    from dz_fastapi.services.diadoc_integration import get_diadoc_client_for_session
    from dz_fastapi.services.gis_mt import start_gis_mt_withdraw_task

    try:
        integration = await crud_diadoc_integration_settings.get_or_create(
            session
        )
        organization_inn = str(integration.organization_inn or "").strip()
        if not organization_inn:
            raise ValueError(
                "Не заполнен ИНН организации в настройках Диадока"
            )
        integration, client = await get_diadoc_client_for_session(session)
        task = await start_gis_mt_withdraw_task(
            session,
            diadoc_client=client,
            environment=str(integration.environment or "staging"),
            organization_inn=organization_inn,
            marking_code_ids=ids,
            action=action,
            document_number=document_number,
        )
        return {"task_id": int(task.id), "state": task.state}
    except HTTPException:
        raise
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=400, detail=str(exc)) from exc

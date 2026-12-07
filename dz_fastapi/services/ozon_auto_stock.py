from datetime import datetime, timedelta, timezone
from time import monotonic

from sqlalchemy import exists, func, or_, select, update

from dz_fastapi.core.config import settings
from dz_fastapi.models.autopart import StorageLocation
from dz_fastapi.models.inventory import (
    ReserveStatus,
    StockByLocation,
    StockLot,
    StockReserve,
    Warehouse,
)
from dz_fastapi.models.ozon import OzonFulfillment, OzonOfferLink, OzonRecord
from dz_fastapi.models.partner import (
    STOCK_ORDER_STATUS,
    CustomerOrder,
    CustomerOrderItem,
    StockOrder,
    StockOrderItem,
    SupplierReceiptItem,
)
from dz_fastapi.services.ozon_kits import kit_components
from dz_fastapi.services.ozon_seller import Dataset, OzonError
from dz_fastapi.services.ozon_sync import OzonBusy, lock, open_seller, scope


def auto_stock_offers() -> set[str]:
    return {
        offer for value in settings.ozon_auto_stock_offers.split(",") if (offer := value.strip())
    }


async def available_for_ozon(session, autopart_id: int, warehouse_id: int) -> int | None:
    kit = await kit_components(session, autopart_id)
    if kit:
        counts = []
        for part_id, per_kit in kit:
            free = await part_available(session, part_id, warehouse_id)
            # Нет учёта по детали — набор собрать нельзя, остаток 0 (снимаем с продажи).
            counts.append((free or 0) // per_kit)
        return min(counts)
    return await part_available(session, autopart_id, warehouse_id)


async def part_available(session, autopart_id: int, warehouse_id: int) -> int | None:
    physical = await session.scalar(
        select(func.sum(StockByLocation.quantity))
        .join(
            StorageLocation,
            StorageLocation.id == StockByLocation.storage_location_id,
        )
        .where(
            StockByLocation.autopart_id == autopart_id,
            StorageLocation.warehouse_id == warehouse_id,
        )
    )
    if physical is None:
        return None

    reserved = await session.scalar(
        select(func.coalesce(func.sum(StockReserve.quantity), 0))
        .outerjoin(
            StorageLocation,
            StorageLocation.id == StockReserve.storage_location_id,
        )
        .where(
            StockReserve.autopart_id == autopart_id,
            StockReserve.status == ReserveStatus.ACTIVE,
            or_(
                StorageLocation.warehouse_id == warehouse_id,
                StockReserve.storage_location_id.is_(None),
            ),
        )
    )
    cross_dock = await session.scalar(
        select(func.coalesce(func.sum(StockLot.remaining_quantity), 0))
        .join(StorageLocation, StorageLocation.id == StockLot.storage_location_id)
        .join(SupplierReceiptItem, SupplierReceiptItem.id == StockLot.source_receipt_item_id)
        .where(
            StockLot.autopart_id == autopart_id,
            StockLot.remaining_quantity > 0,
            StorageLocation.warehouse_id == warehouse_id,
            SupplierReceiptItem.customer_order_item_id.is_not(None),
        )
    )
    # Pending customer demand can overlap a pick reserve. Count it conservatively
    # until dispatch, so a partially picked order cannot put units back on sale.
    pending = await session.scalar(
        select(func.coalesce(func.sum(StockOrderItem.quantity), 0))
        .join(StockOrder, StockOrder.id == StockOrderItem.stock_order_id)
        .outerjoin(CustomerOrderItem, CustomerOrderItem.id == StockOrderItem.customer_order_item_id)
        .outerjoin(CustomerOrder, CustomerOrder.id == CustomerOrderItem.order_id)
        .where(
            StockOrderItem.autopart_id == autopart_id,
            StockOrderItem.supplier_receipt_item_id.is_(None),
            StockOrder.status.in_((STOCK_ORDER_STATUS.NEW, STOCK_ORDER_STATUS.COMPLETED)),
            CustomerOrder.deleted_at.is_(None),
        )
    )
    return min(
        2**31 - 1, max(0, physical - reserved - cross_dock - pending - settings.ozon_stock_buffer)
    )


async def publish_ozon_stock(app, account: str) -> None:
    offers = auto_stock_offers()
    if not offers or not settings.ozon_allow_stock_writes:
        return
    remote_id = settings.ozon_remote_warehouse_id
    warehouse_id = settings.ozon_fbs_warehouse_id
    factory = app.state.session_factory
    async with factory() as session:
        now = datetime.now(timezone.utc)
        synced_at = await session.scalar(
            select(OzonRecord.synced_at).where(
                OzonRecord.account_id == account,
                OzonRecord.dataset == "sync-state",
                OzonRecord.external_id == Dataset.FBS,
            )
        )
        local_warehouse = await session.get(Warehouse, warehouse_id)
        if not synced_at or synced_at < now - timedelta(minutes=25):
            return
        if local_warehouse is None or not local_warehouse.is_active:
            return
        remote_warehouse = OzonRecord.payload["warehouse_id"].as_string()
        unimported = await session.scalar(
            select(
                exists().where(
                    *scope(account, Dataset.FBS),
                    OzonRecord.status == "awaiting_packaging",
                    OzonRecord.synced_at >= now - timedelta(days=7),
                    or_(remote_warehouse == str(remote_id), remote_warehouse.is_(None)),
                    ~exists().where(OzonFulfillment.record_id == OzonRecord.id),
                )
            )
        )
        if unimported:
            return
        warehouse = await session.scalar(
            select(OzonRecord).where(
                *scope(account, Dataset.WAREHOUSES),
                OzonRecord.external_id == str(remote_id),
            )
        )
        if warehouse is None or warehouse.payload.get("is_archived"):
            return
        ids = (
            await session.scalars(
                select(OzonOfferLink.id)
                .where(
                    OzonOfferLink.account_id == account,
                    OzonOfferLink.offer_id.in_(offers),
                )
                .order_by(OzonOfferLink.stock_checked_at.asc().nulls_first(), OzonOfferLink.id)
                .limit(25)
            )
        ).all()
    deadline = monotonic() + 40
    for row_id in ids:
        if monotonic() >= deadline:
            return
        async with factory() as session:
            try:
                await lock(session, account, Dataset.STOCK)
            except OzonBusy:
                return
            row = await session.scalar(
                select(OzonOfferLink)
                .where(
                    OzonOfferLink.id == row_id,
                )
                .with_for_update()
            )
            if row is None:
                continue
            row.stock_checked_at = datetime.now(timezone.utc)
            row.stock_error = None
            try:
                stock = await available_for_ozon(session, row.autopart_id, warehouse_id)
                if stock is None:
                    raise ValueError("По товару нет учётного остатка на складе DragonZap")
                if (row.published_warehouse_id, row.published_stock) != (remote_id, stock):
                    async with open_seller(account) as client:
                        await client.set_stock(row.offer_id, remote_id, stock)
                    row.published_stock = stock
                    row.published_warehouse_id = remote_id
            except (ValueError, OzonError, TimeoutError) as exc:
                row.stock_error = str(exc)[:500] or "Ozon не ответил вовремя"
            await session.commit()


async def invalidate_stock_publication(session, account: str, offer_id: str) -> None:
    await session.execute(
        update(OzonOfferLink)
        .where(
            OzonOfferLink.account_id == account,
            OzonOfferLink.offer_id == offer_id,
        )
        .values(published_stock=None)
    )

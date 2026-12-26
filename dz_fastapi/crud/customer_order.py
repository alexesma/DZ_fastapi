import logging
from datetime import date, datetime, time
from typing import List, Optional

from sqlalchemy import and_, false, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import joinedload, selectinload

from dz_fastapi.core.time import MOSCOW_TZ
from dz_fastapi.models.autopart import AutoPart, preprocess_oem_number
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.partner import (
    STOCK_ORDER_STATUS,
    TYPE_PRICES,
    Customer,
    CustomerOrder,
    CustomerOrderConfig,
    CustomerOrderItem,
    StockOrder,
    StockOrderItem,
    SupplierOrder,
    SupplierOrderItem,
    SupplierReceipt,
    SupplierReceiptItem,
)

logger = logging.getLogger("dz_fastapi")


def _normalize_email_account_ids(values) -> tuple[int, ...]:
    if not values:
        return tuple()
    result: list[int] = []
    seen: set[int] = set()
    for value in values:
        try:
            parsed = int(value)
        except (TypeError, ValueError):
            continue
        if parsed < 1 or parsed in seen:
            continue
        seen.add(parsed)
        result.append(parsed)
    return tuple(result)


def _effective_order_mailbox_scope(
    config: CustomerOrderConfig,
) -> tuple[int, ...]:
    scoped_ids = _normalize_email_account_ids(getattr(config, "email_account_ids", None))
    if scoped_ids:
        return scoped_ids
    account_id = getattr(config, "email_account_id", None)
    if account_id is None:
        return tuple()
    try:
        parsed = int(account_id)
    except (TypeError, ValueError):
        return tuple()
    return (parsed,) if parsed > 0 else tuple()


class CRUDCustomerOrderConfig:
    async def get_by_id(
        self, session: AsyncSession, config_id: int
    ) -> Optional[CustomerOrderConfig]:
        result = await session.execute(
            select(CustomerOrderConfig).where(CustomerOrderConfig.id == config_id)
        )
        return result.scalars().first()

    async def get_by_customer_and_pricelist(
        self,
        session: AsyncSession,
        customer_id: int,
        pricelist_config_id: int,
    ) -> Optional[CustomerOrderConfig]:
        result = await session.execute(
            select(CustomerOrderConfig).where(
                CustomerOrderConfig.customer_id == customer_id,
                CustomerOrderConfig.pricelist_config_id == pricelist_config_id,
            )
        )
        return result.scalars().first()

    async def get_by_customer_id(
        self, session: AsyncSession, customer_id: int
    ) -> Optional[CustomerOrderConfig]:
        result = await session.execute(
            select(CustomerOrderConfig)
            .where(
                CustomerOrderConfig.customer_id == customer_id,
                CustomerOrderConfig.is_active.is_(True),
            )
            .order_by(CustomerOrderConfig.id.desc())
        )
        return result.scalars().first()

    async def list_by_customer_id(
        self, session: AsyncSession, customer_id: int
    ) -> List[CustomerOrderConfig]:
        result = await session.execute(
            select(CustomerOrderConfig).where(
                CustomerOrderConfig.customer_id == customer_id,
                CustomerOrderConfig.is_active.is_(True),
            )
        )
        return result.scalars().all()

    async def create(
        self,
        session: AsyncSession,
        customer_id: int,
        data: dict,
    ) -> CustomerOrderConfig:
        config = CustomerOrderConfig(customer_id=customer_id, **data)
        session.add(config)
        await session.commit()
        await session.refresh(config)
        return config

    async def update(
        self,
        session: AsyncSession,
        config: CustomerOrderConfig,
        data: dict,
    ) -> CustomerOrderConfig:
        previous_scope = _effective_order_mailbox_scope(config)
        for key, value in data.items():
            setattr(config, key, value)
        new_scope = _effective_order_mailbox_scope(config)
        if new_scope != previous_scope:
            config.last_uid = 0
        await session.commit()
        await session.refresh(config)
        return config

    async def delete(self, session: AsyncSession, config: CustomerOrderConfig) -> None:
        await session.delete(config)
        await session.commit()

    async def upsert(
        self,
        session: AsyncSession,
        customer_id: int,
        data: dict,
    ) -> CustomerOrderConfig:
        config = await self.get_by_customer_id(session=session, customer_id=customer_id)
        if config is None:
            config = CustomerOrderConfig(customer_id=customer_id, **data)
            session.add(config)
        else:
            previous_scope = _effective_order_mailbox_scope(config)
            for key, value in data.items():
                setattr(config, key, value)
            new_scope = _effective_order_mailbox_scope(config)
            if new_scope != previous_scope:
                config.last_uid = 0
        await session.commit()
        await session.refresh(config)
        return config


class CRUDCustomerOrder:
    @staticmethod
    def _filter_orders(
        stmt,
        customer_id: Optional[int] = None,
        customer_group: Optional[str] = None,
        status: Optional[str] = None,
        date_from: Optional[date] = None,
        date_to: Optional[date] = None,
        supplier_ids: Optional[List[int]] = None,
        item_oem: Optional[str] = None,
        exclude_errors: bool = False,
    ):
        stmt = stmt.where(CustomerOrder.deleted_at.is_(None))
        if customer_id is not None:
            stmt = stmt.where(CustomerOrder.customer_id == customer_id)
        # заказы маркетплейса — отдельная группа: среди оптовых и розничных их нет
        marketplaces = ("ozon", "yandex", "wildberries")
        not_ozon = or_(
            CustomerOrder.external_source.is_(None),
            CustomerOrder.external_source.not_in(marketplaces),
        )
        if customer_group == "ozon":
            stmt = stmt.where(CustomerOrder.external_source.in_(marketplaces))
        elif customer_group == "wholesale":
            stmt = stmt.where(
                not_ozon,
                CustomerOrder.customer.has(Customer.type_prices == TYPE_PRICES.WHOLESALE),
            )
        elif customer_group == "retail":
            stmt = stmt.where(not_ozon, CustomerOrder.customer.has(
                Customer.type_prices.in_((TYPE_PRICES.RETAIL, TYPE_PRICES.CASH))
            ))
        if status is not None:
            stmt = stmt.where(CustomerOrder.status == status)
        if exclude_errors:
            stmt = stmt.where(CustomerOrder.status != "ERROR")
        item_conditions = []
        if supplier_ids:
            item_conditions.append(CustomerOrderItem.supplier_id.in_(supplier_ids))
        if item_oem:
            normalized = preprocess_oem_number(item_oem)
            if not normalized:
                return stmt.where(false())
            normalized_oem = func.regexp_replace(
                func.upper(CustomerOrderItem.oem), "[^A-Z0-9]", "", "g"
            )
            item_conditions.append(normalized_oem.like(f"%{normalized}%"))
        if item_conditions:
            stmt = stmt.where(CustomerOrder.items.any(and_(*item_conditions)))
        if date_from is not None:
            stmt = stmt.where(
                CustomerOrder.received_at >= datetime.combine(date_from, datetime.min.time())
            )
        if date_to is not None:
            stmt = stmt.where(
                CustomerOrder.received_at <= datetime.combine(date_to, datetime.max.time())
            )
        return stmt

    async def get_by_id(
        self,
        session: AsyncSession,
        order_id: int,
        *,
        include_deleted: bool = False,
    ) -> Optional[CustomerOrder]:
        stmt = (
            select(CustomerOrder)
            .options(joinedload(CustomerOrder.items), joinedload(CustomerOrder.customer))
            .where(CustomerOrder.id == order_id)
        )
        if not include_deleted:
            stmt = stmt.where(CustomerOrder.deleted_at.is_(None))
        result = await session.execute(stmt)
        return result.scalars().first()

    async def list_orders(
        self,
        session: AsyncSession,
        customer_id: Optional[int] = None,
        customer_group: Optional[str] = None,
        status: Optional[str] = None,
        date_from: Optional[date] = None,
        date_to: Optional[date] = None,
        supplier_ids: Optional[List[int]] = None,
        item_oem: Optional[str] = None,
        exclude_errors: bool = False,
        skip: int = 0,
        limit: int = 100,
    ) -> List[CustomerOrder]:
        stmt = self._filter_orders(
            select(CustomerOrder)
            .options(
                joinedload(CustomerOrder.items),
                joinedload(CustomerOrder.customer),
            ),
            customer_id=customer_id,
            customer_group=customer_group,
            status=status,
            date_from=date_from,
            date_to=date_to,
            supplier_ids=supplier_ids,
            item_oem=item_oem,
            exclude_errors=exclude_errors,
        )
        stmt = stmt.order_by(CustomerOrder.received_at.desc()).offset(skip).limit(limit)
        result = await session.execute(stmt)
        return result.unique().scalars().all()

    async def count_orders(
        self,
        session: AsyncSession,
        customer_id: Optional[int] = None,
        customer_group: Optional[str] = None,
        status: Optional[str] = None,
        date_from: Optional[date] = None,
        date_to: Optional[date] = None,
        supplier_ids: Optional[List[int]] = None,
        item_oem: Optional[str] = None,
        exclude_errors: bool = False,
    ) -> int:
        stmt = self._filter_orders(
            select(func.count(CustomerOrder.id)),
            customer_id=customer_id,
            customer_group=customer_group,
            status=status,
            date_from=date_from,
            date_to=date_to,
            supplier_ids=supplier_ids,
            item_oem=item_oem,
            exclude_errors=exclude_errors,
        )
        return int(await session.scalar(stmt) or 0)

    async def suggest_item_oems(
        self, session: AsyncSession, query: str, limit: int = 20
    ) -> List[str]:
        normalized = preprocess_oem_number(query)
        if not normalized:
            return []
        normalized_oem = func.regexp_replace(
            func.upper(CustomerOrderItem.oem), "[^A-Z0-9]", "", "g"
        )
        stmt = (
            select(normalized_oem.label("oem"))
            .join(CustomerOrder, CustomerOrderItem.order_id == CustomerOrder.id)
            .where(CustomerOrder.deleted_at.is_(None))
            .where(normalized_oem.like(f"{normalized}%"))
            .distinct()
            .order_by(normalized_oem)
            .limit(limit)
        )
        return list((await session.scalars(stmt)).all())

    async def get_stats_rows(
        self,
        session: AsyncSession,
        *,
        kind: str,
        value: str,
        date_from: datetime,
    ):
        normalized = str(value or "").strip().lower()
        if not normalized:
            return []

        stmt = (
            select(
                CustomerOrderItem.id.label("item_id"),
                CustomerOrder.id.label("order_id"),
                CustomerOrder.customer_id.label("customer_id"),
                Customer.name.label("customer_name"),
                CustomerOrder.order_number.label("order_number"),
                CustomerOrder.received_at.label("received_at"),
                CustomerOrderItem.requested_qty.label("requested_qty"),
                CustomerOrderItem.requested_price.label("requested_price"),
                CustomerOrderItem.ship_qty.label("ship_qty"),
                CustomerOrderItem.reject_qty.label("reject_qty"),
                CustomerOrderItem.status.label("status"),
            )
            .join(
                CustomerOrder,
                CustomerOrderItem.order_id == CustomerOrder.id,
            )
            .outerjoin(Customer, Customer.id == CustomerOrder.customer_id)
            .where(CustomerOrder.received_at >= date_from)
            .where(CustomerOrder.deleted_at.is_(None))
            .order_by(
                CustomerOrder.received_at.desc(),
                CustomerOrder.id.desc(),
                CustomerOrderItem.id.desc(),
            )
        )

        if kind == "brand":
            stmt = stmt.where(func.lower(CustomerOrderItem.brand) == normalized)
        else:
            normalized_oem = preprocess_oem_number(value)
            if not normalized_oem:
                return []
            stmt = stmt.where(
                func.regexp_replace(
                    func.upper(CustomerOrderItem.oem), "[^A-Z0-9]", "", "g"
                )
                == normalized_oem
            )

        result = await session.execute(stmt)
        return result.all()


class CRUDStockOrder:
    async def list_stock_orders(
        self,
        session: AsyncSession,
        date_from: Optional[date] = None,
        date_to: Optional[date] = None,
        brand_id: Optional[int] = None,
        customer_id: Optional[int] = None,
        customer_order_id: Optional[int] = None,
        storage_location_id: Optional[int] = None,
        skip: int = 0,
        limit: int = 100,
    ) -> List[StockOrder]:
        stmt = (
            select(StockOrder)
            .options(
                joinedload(StockOrder.customer),
                joinedload(StockOrder.items)
                .joinedload(StockOrderItem.autopart)
                .selectinload(AutoPart.storage_locations),
                joinedload(StockOrder.items).joinedload(StockOrderItem.picked_by_user),
                joinedload(StockOrder.items)
                .joinedload(StockOrderItem.customer_order_item)
                .joinedload(CustomerOrderItem.order),
                joinedload(StockOrder.items)
                .joinedload(StockOrderItem.supplier_receipt_item)
                .joinedload(SupplierReceiptItem.receipt)
                .joinedload(SupplierReceipt.provider),
                selectinload(StockOrder.packages),
            )
            .where(StockOrder.status != STOCK_ORDER_STATUS.CANCELLED)
            .order_by(StockOrder.created_at.desc())
        )
        if customer_id is not None:
            stmt = stmt.where(StockOrder.customer_id == customer_id)
        if customer_order_id is not None:
            stmt = stmt.where(
                StockOrder.items.any(
                    StockOrderItem.customer_order_item.has(
                        CustomerOrderItem.order_id == customer_order_id
                    )
                )
            )
        if date_from is not None or date_to is not None:
            created_range = []
            receipt_range = []
            if date_from is not None:
                lower_bound = datetime.combine(date_from, time.min, tzinfo=MOSCOW_TZ)
                created_range.append(StockOrder.created_at >= lower_bound)
                receipt_range.append(SupplierReceipt.posted_at >= lower_bound)
            if date_to is not None:
                upper_bound = datetime.combine(date_to, time.max, tzinfo=MOSCOW_TZ)
                created_range.append(StockOrder.created_at <= upper_bound)
                receipt_range.append(SupplierReceipt.posted_at <= upper_bound)
            recent_receipt = (
                select(StockOrderItem.id)
                .join(
                    SupplierReceiptItem,
                    SupplierReceiptItem.id == StockOrderItem.supplier_receipt_item_id,
                )
                .join(SupplierReceipt, SupplierReceipt.id == SupplierReceiptItem.receipt_id)
                .where(
                    StockOrderItem.stock_order_id == StockOrder.id,
                    SupplierReceipt.posted_at.is_not(None),
                    *receipt_range,
                )
                .correlate(StockOrder)
                .exists()
            )
            stmt = stmt.where(or_(and_(*created_range), recent_receipt))
        if brand_id is not None or storage_location_id is not None:
            stmt = stmt.join(StockOrderItem).join(AutoPart)
            if brand_id is not None:
                stmt = stmt.join(Brand).where(Brand.id == brand_id)
            if storage_location_id is not None:
                stmt = stmt.where(AutoPart.storage_locations.any(id=storage_location_id))
        stmt = stmt.offset(skip).limit(limit)
        result = await session.execute(stmt)
        return result.scalars().unique().all()


class CRUDSupplierOrder:
    async def get_by_id(
        self,
        session: AsyncSession,
        order_id: int,
    ) -> Optional[SupplierOrder]:
        stmt = (
            select(SupplierOrder)
            .options(
                selectinload(SupplierOrder.items).selectinload(
                    SupplierOrderItem.customer_order_item
                ).selectinload(CustomerOrderItem.order).selectinload(
                    CustomerOrder.customer
                ),
                selectinload(SupplierOrder.items)
                .selectinload(SupplierOrderItem.receipt_items)
                .selectinload(SupplierReceiptItem.receipt),
                selectinload(SupplierOrder.items)
                .selectinload(SupplierOrderItem.autopart)
                .selectinload(AutoPart.brand),
                selectinload(SupplierOrder.provider),
                selectinload(SupplierOrder.provider_config),
            )
            .where(SupplierOrder.id == order_id)
        )
        result = await session.execute(stmt)
        return result.scalars().first()

    async def list_supplier_orders(
        self,
        session: AsyncSession,
        provider_id: Optional[int] = None,
        status: Optional[str] = None,
        date_from: Optional[date] = None,
        date_to: Optional[date] = None,
        use_sent_at_for_period: bool = False,
        skip: int = 0,
        limit: int = 100,
    ) -> List[SupplierOrder]:
        period_column = (
            func.coalesce(SupplierOrder.sent_at, SupplierOrder.created_at)
            if use_sent_at_for_period
            else SupplierOrder.created_at
        )
        stmt = select(SupplierOrder).options(
            selectinload(SupplierOrder.provider),
            selectinload(SupplierOrder.provider_config),
            selectinload(SupplierOrder.items)
            .selectinload(SupplierOrderItem.customer_order_item)
            .selectinload(CustomerOrderItem.order)
            .selectinload(CustomerOrder.customer),
            selectinload(SupplierOrder.items)
            .selectinload(SupplierOrderItem.customer_order_item)
            .selectinload(CustomerOrderItem.order)
            .selectinload(CustomerOrder.items),
            selectinload(SupplierOrder.items)
            .selectinload(SupplierOrderItem.autopart)
            .selectinload(AutoPart.brand),
            selectinload(SupplierOrder.items)
            .selectinload(SupplierOrderItem.receipt_items)
            .selectinload(SupplierReceiptItem.receipt),
        )
        if provider_id is not None:
            stmt = stmt.where(SupplierOrder.provider_id == provider_id)
        if status is not None:
            stmt = stmt.where(SupplierOrder.status == status)
        if date_from is not None:
            stmt = stmt.where(period_column >= datetime.combine(date_from, datetime.min.time()))
        if date_to is not None:
            stmt = stmt.where(period_column <= datetime.combine(date_to, datetime.max.time()))
        if use_sent_at_for_period:
            stmt = stmt.order_by(
                period_column.desc(),
                SupplierOrder.id.desc(),
            )
        else:
            stmt = stmt.order_by(SupplierOrder.created_at.desc())
        stmt = stmt.offset(skip).limit(limit)
        result = await session.execute(stmt)
        return result.scalars().unique().all()


crud_customer_order_config = CRUDCustomerOrderConfig()
crud_customer_order = CRUDCustomerOrder()
crud_stock_order = CRUDStockOrder()
crud_supplier_order = CRUDSupplierOrder()

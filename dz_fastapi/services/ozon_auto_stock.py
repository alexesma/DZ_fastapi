from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from time import monotonic

import pandas as pd
from sqlalchemy import and_, exists, func, or_, select, update
from sqlalchemy.orm import raiseload

from dz_fastapi.core.config import settings
from dz_fastapi.core.time import now_moscow
from dz_fastapi.crud.partner import crud_pricelist
from dz_fastapi.models.autopart import AutoPart, StorageLocation
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.inventory import (
    ReserveStatus,
    StockByLocation,
    StockLot,
    StockReserve,
    Warehouse,
)
from dz_fastapi.models.notification import AppNotification
from dz_fastapi.models.ozon import (
    AutoPartKitComponent,
    OzonFulfillment,
    OzonOfferLink,
    OzonRecord,
    OzonStockConfig,
)
from dz_fastapi.models.partner import (
    STOCK_ORDER_STATUS,
    CustomerOrder,
    CustomerOrderItem,
    PriceList,
    PriceListAutoPartAssociation,
    Provider,
    ProviderPriceListConfig,
    ProviderPricelistReview,
    StockOrder,
    StockOrderItem,
    SupplierReceiptItem,
)
from dz_fastapi.services.crosses import (
    DRAGONZAP_BRAND_NAME,
    resolve_bidirectional_cross_component_ids,
)
from dz_fastapi.services.customer_order_closing import (
    _REAL_SHIPMENT,
    _shipped_by_item,
    closing_deadline,
    is_working_day,
)
from dz_fastapi.services.notifications import notify_admin_all
from dz_fastapi.services.ozon_kits import kit_components
from dz_fastapi.services.ozon_seller import Dataset, OzonError
from dz_fastapi.services.ozon_sync import OzonBusy, lock, open_seller, scope


def auto_stock_offers() -> set[str]:
    return {
        offer for value in settings.ozon_auto_stock_offers.split(",") if (offer := value.strip())
    }


@dataclass(frozen=True)
class StockSource:
    mode: str
    provider_config_id: int | None
    offers: frozenset[str]
    all_offers: bool = False


async def stock_source(session, account: str) -> StockSource:
    config = await session.get(OzonStockConfig, account)
    if config is None:
        return StockSource("warehouse", None, frozenset(auto_stock_offers()))
    offers = config.offer_ids
    if config.all_offers:
        offers = await session.scalars(
            select(OzonOfferLink.offer_id).where(OzonOfferLink.account_id == account)
        )
    return StockSource(
        config.mode, config.provider_config_id, frozenset(offers), config.all_offers,
    )


def business_days_since(day, today) -> int:
    """Рабочих дней после даты прайса: праздники, как и выходные, не считаются."""
    return sum(
        is_working_day(day + timedelta(days=offset))
        for offset in range(1, (today - day).days + 1)
    )


async def incoming_price(session, config_id):
    if config_id is None:
        return None, None, "Входящий прайс не выбран или удалён"
    config = await session.scalar(
        select(ProviderPriceListConfig).options(raiseload("*")).where(
            ProviderPriceListConfig.id == config_id, ProviderPriceListConfig.is_active.is_(True),
        )
    )
    if config is None:
        return None, None, "Источник остатков отключён"
    latest = await crud_pricelist.get_latest_pricelist_by_config(
        session, config_id, load_relations=False, active_only=True,
    )
    if latest is None or latest.date is None:
        return config, latest, "У источника нет загруженного прайса с датой"
    now = now_moscow()
    if (business_days_since(latest.date, now.date()) > 1
            and not (config.stale_override_until and config.stale_override_until > now)):
        return config, latest, "Прайс устарел: больше одного рабочего дня"
    review = await session.scalar(select(ProviderPricelistReview.id).where(
        ProviderPricelistReview.provider_config_id == config_id,
        ProviderPricelistReview.status.in_(("pending", "queued", "processing")),
        or_(ProviderPricelistReview.previous_pricelist_id == latest.id,
            ProviderPricelistReview.previous_pricelist_id.is_(None)),
    ).limit(1))
    return config, latest, "Новый прайс ожидает проверки" if review is not None else None


# Прайс старше одного рабочего дня — предупреждаем и держим остатки,
# старше двух — обнуляем.
STALE_HOLD_DAYS = 2


def on_hold(config, latest) -> bool:
    """При проблеме с прайсом пока не трогаем остатки на Ozon."""
    return bool(
        config is not None and latest is not None and latest.date is not None
        and business_days_since(latest.date, now_moscow().date()) <= STALE_HOLD_DAYS
    )


async def warn_source_problem(factory, config_id) -> None:
    """Раз в день сообщить администраторам, что с прайсом для Ozon беда."""
    async with factory() as session:
        config, latest, error = await incoming_price(session, config_id)
        if not error:
            return
        hold = on_hold(config, latest)
        title = "Ozon: остатки заморожены" if hold else "Ozon: остатки обнуляются"
        today = now_moscow().replace(hour=0, minute=0, second=0, microsecond=0)
        if await session.scalar(select(AppNotification.id).where(
            AppNotification.title == title, AppNotification.created_at >= today,
        ).limit(1)):
            return
        advice = (
            "Остатки на Ozon пока не меняются. Загрузите свежий прайс или проверьте новый: "
            "если прайс отстанет больше чем на два рабочих дня, отправим нули."
            if hold else "По артикулам из этого прайса на Ozon отправляется 0."
        )
        await notify_admin_all(
            session, title=title, message=f"{error}. {advice}", level="error",
        )


async def cross_group(session, autopart_id: int) -> list[int]:
    """Карточка и её кроссы, первой — сама карточка. Комплекты не берём."""
    ids = await resolve_bidirectional_cross_component_ids(
        session, seed_autopart_ids=[autopart_id]
    )
    ids |= await own_prefix_twins(session, ids)
    others = ids - {autopart_id}
    if others:
        others -= set(await session.scalars(
            select(AutoPartKitComponent.kit_autopart_id).where(
                AutoPartKitComponent.kit_autopart_id.in_(others)
            )
        ))
    return [autopart_id, *sorted(others)]


async def own_prefix_twins(session, ids: set[int]) -> set[int]:
    """DRAGONZAP X и DZX — одна деталь: на складе она лежит под артикулом с DZ."""
    rows = (await session.execute(
        select(AutoPart.brand_id, AutoPart.oem_number)
        .join(Brand, Brand.id == AutoPart.brand_id)
        .where(AutoPart.id.in_(ids), func.upper(Brand.name) == DRAGONZAP_BRAND_NAME)
    )).all()
    if not rows:
        return set()
    wanted = [
        and_(
            AutoPart.brand_id == brand_id,
            AutoPart.oem_number == (oem[2:] if oem.startswith("DZ") else f"DZ{oem}"),
        )
        for brand_id, oem in rows
    ]
    return set(await session.scalars(select(AutoPart.id).where(or_(*wanted))))


async def stock_donor(session, autopart_id: int, warehouse_id: int) -> tuple[int, int | None]:
    """Чей остаток предлагаем за эту карточку: кросс с наибольшим свободным.

    Остатки не складываются: отгружается одна конкретная деталь, и её же
    цены показываем. При равенстве остаётся сама карточка.
    """
    best_id, best = autopart_id, None
    for part_id in await cross_group(session, autopart_id):
        free = await part_available(session, part_id, warehouse_id)
        if free is not None and (best is None or free > best):
            best_id, best = part_id, free
    return best_id, best


async def group_stock(session, autopart_id: int, warehouse_id: int) -> list[tuple[int, int]]:
    """Свободный остаток карточки и каждого её кросса, у кого он учтён."""
    stock = []
    for part_id in await cross_group(session, autopart_id):
        free = await part_available(session, part_id, warehouse_id)
        if free is not None:
            stock.append((part_id, free))
    return stock


async def allocate_stock(session, autopart_id: int, quantity: int, warehouse_id: int):
    """Из чьих остатков отгружать: [(деталь, штук)].

    Ozon получает сумму по кроссам, поэтому заказ может не помещаться в одну
    деталь. Тогда берём начиная с самого большого остатка, а нехватку
    оставляем на самой карточке.
    """
    donor_id, free = await stock_donor(session, autopart_id, warehouse_id)
    if free is not None and free + settings.ozon_stock_buffer >= quantity:
        return [(donor_id, quantity)]
    taken = {}
    left = quantity
    for part_id, part_free in sorted(
        await group_stock(session, autopart_id, warehouse_id), key=lambda row: -row[1]
    ):
        if left and part_free:
            taken[part_id] = min(left, part_free)
            left -= taken[part_id]
    if left:
        taken[autopart_id] = taken.get(autopart_id, 0) + left
    return list(taken.items())


async def own_price(session, autopart_id: int):
    """Цена детали в нашем действующем прайсе — там же, где «Наше наличие»."""
    association = PriceListAutoPartAssociation
    latest = (
        select(
            PriceList.id.label("pricelist_id"),
            func.coalesce(ProviderPriceListConfig.use_for_order_insights, False).label("base"),
            func.row_number().over(
                partition_by=func.coalesce(PriceList.provider_config_id, PriceList.provider_id),
                order_by=(PriceList.date.desc(), PriceList.id.desc()),
            ).label("rank"),
        )
        .join(Provider, Provider.id == PriceList.provider_id)
        .outerjoin(
            ProviderPriceListConfig,
            ProviderPriceListConfig.id == PriceList.provider_config_id,
        )
        .where(PriceList.is_active.is_(True), Provider.is_own_price.is_(True))
        .subquery()
    )
    return await session.scalar(
        select(association.price)
        .join(latest, latest.c.pricelist_id == association.pricelist_id)
        .where(latest.c.rank == 1, association.autopart_id == autopart_id)
        .order_by(latest.c.base.desc(), association.price)
        .limit(1)
    )


async def wholesale_price(session, autopart_id: int, warehouse_id: int | None):
    """Наша оптовая за карточку и артикул, чья это цена.

    Цена есть не у каждой карточки: в прайсе деталь часто стоит под кроссом.
    Сначала берём тот кросс, чей остаток и предлагаем, потом остальные.
    """
    donor_id = autopart_id
    if warehouse_id:
        donor_id, _ = await stock_donor(session, autopart_id, warehouse_id)
    for part_id in dict.fromkeys([donor_id, *await cross_group(session, autopart_id)]):
        part = (await session.execute(
            select(AutoPart.oem_number, AutoPart.wholesale_price).where(AutoPart.id == part_id)
        )).one()
        price = part.wholesale_price or await own_price(session, part_id)
        if price:
            return price, part.oem_number
    return None, None


async def incoming_price_stock(session, config, pricelist_id, autopart_id, brand_aliases, kit=()):
    from dz_fastapi.services.process import (
        _apply_provider_mailing_brand_whitelist,
        apply_provider_filters_to_dataframe,
    )

    parts = kit or [(autopart_id, 1)]
    groups = {part_id: await cross_group(session, part_id) for part_id, _ in parts}
    association = PriceListAutoPartAssociation
    rows = (await session.execute(select(
        association.autopart_id, association.quantity, association.price,
        AutoPart.oem_number, Brand.name.label("brand"),
    ).join(AutoPart, AutoPart.id == association.autopart_id)
        .join(Brand, Brand.id == AutoPart.brand_id)
        .where(
            association.pricelist_id == pricelist_id,
            association.autopart_id.in_(
                [member for group in groups.values() for member in group]
                + ([autopart_id] if kit else [])
            ),
        ))).mappings().all()
    if not rows:
        return 0
    allowed = apply_provider_filters_to_dataframe(
        pd.DataFrame([dict(row) for row in rows]), config, brand_aliases=brand_aliases,
    )
    allowed = _apply_provider_mailing_brand_whitelist(allowed, config)
    if allowed.empty:
        return 0
    quantities = dict(zip(allowed["autopart_id"], allowed["quantity"], strict=True))
    available = []
    for part_id, per_kit in parts:
        best = total = 0
        for member in groups[part_id]:
            if member not in quantities:
                continue
            pending = await unshipped_quantity(session, member)
            free = max(0, int(quantities[member]) - pending - settings.ozon_stock_buffer)
            best = max(best, free)
            total += free
        # Обычной карточке предлагаем сумму по кроссам; деталь комплекта
        # отгружается одним артикулом, поэтому там берём наибольший.
        available.append(best // per_kit if kit else total)
    ready = 0
    if kit and autopart_id in quantities:
        # Собранные наборы стоят в прайсе отдельной строкой, сверх россыпи.
        pending = await unshipped_quantity(session, autopart_id)
        ready = max(0, int(quantities[autopart_id]) - pending - settings.ozon_stock_buffer)
    return min(2**31 - 1, ready + min(available))


async def available_for_ozon(session, autopart_id: int, warehouse_id: int) -> int | None:
    kit = await kit_components(session, autopart_id)
    if kit:
        return await warehouse_kit_stock(session, kit, warehouse_id)
    stock = await group_stock(session, autopart_id, warehouse_id)
    return min(2**31 - 1, sum(free for _, free in stock)) if stock else None


async def warehouse_kit_stock(session, kit, warehouse_id):
    counts = []
    for part_id, per_kit in kit:
        _, free = await stock_donor(session, part_id, warehouse_id)
        counts.append((free or 0) // per_kit)
    return min(counts)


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
    pending = await pending_stock_order_quantity(session, autopart_id)
    return min(
        2**31 - 1, max(0, physical - reserved - cross_dock - pending - settings.ozon_stock_buffer)
    )


async def unshipped_quantity(session, autopart_id: int, now: datetime | None = None) -> int:
    """Сколько вычитать из входящего прайса: продано, но ещё не отгружено.

    Отгруженное поставщик уже снял из прайса. Отправление Ozon держит товар,
    пока ждёт отгрузки по статусу Ozon. Остальные заказы — до того же срока,
    когда ставятся отказы (21:00 следующего рабочего дня), за вычетом
    проведённых реализаций.
    """
    from dz_fastapi.services.ozon_fulfillment import AWAITING_STATUSES

    now = now or now_moscow()
    rows = (await session.execute(
        select(
            StockOrderItem.quantity, StockOrderItem.customer_order_item_id,
            func.coalesce(CustomerOrder.received_at, StockOrder.created_at), OzonRecord.status,
        )
        .join(StockOrder, StockOrder.id == StockOrderItem.stock_order_id)
        .outerjoin(CustomerOrderItem, CustomerOrderItem.id == StockOrderItem.customer_order_item_id)
        .outerjoin(CustomerOrder, CustomerOrder.id == CustomerOrderItem.order_id)
        .outerjoin(OzonFulfillment, OzonFulfillment.order_id == CustomerOrder.id)
        .outerjoin(OzonRecord, OzonRecord.id == OzonFulfillment.record_id)
        .where(
            StockOrderItem.autopart_id == autopart_id,
            StockOrderItem.supplier_receipt_item_id.is_(None),
            StockOrder.status.in_((STOCK_ORDER_STATUS.NEW, STOCK_ORDER_STATUS.COMPLETED)),
            CustomerOrder.deleted_at.is_(None),
        )
    )).all()
    ozon, other, ordered = 0, 0, {}
    for quantity, item_id, received_at, ozon_status in rows:
        if ozon_status is not None:
            ozon += quantity if ozon_status in AWAITING_STATUSES else 0
        elif now < closing_deadline(received_at):
            if item_id is None:
                other += quantity
            else:
                ordered[item_id] = ordered.get(item_id, 0) + quantity
    shipped = await _shipped_by_item(session, list(ordered), _REAL_SHIPMENT)
    return ozon + other + sum(
        max(0, quantity - shipped.get(item_id, 0)) for item_id, quantity in ordered.items()
    )


async def pending_stock_order_quantity(session, autopart_id):
    # Keep open warehouse demand out of stock offered to the marketplace.
    return await session.scalar(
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


async def kit_stock_view(session, account: str, kit_id: int, kit, warehouse_id):
    """Для карточки: сколько наборов уйдёт в Ozon и что есть из состава.

    Источник тот же, что и при отправке остатков: склад или входящий прайс.
    """
    source = await stock_source(session, account)
    error = None
    if source.mode == "pricelist":
        from dz_fastapi.services.process import load_provider_filter_brand_aliases

        config, latest, error = await incoming_price(session, source.provider_config_id)
        aliases = await load_provider_filter_brand_aliases(session)

        async def count(part_id, parts=()):
            if error:
                return 0
            return await incoming_price_stock(
                session, config, latest.id, part_id, aliases, parts,
            )

        total = await count(kit_id, kit)
        components = [(part_id, await count(part_id), per_kit) for part_id, per_kit in kit]
    else:
        total = await warehouse_kit_stock(session, kit, warehouse_id) if warehouse_id else 0
        components = []
        for part_id, per_kit in kit:
            free = (await stock_donor(session, part_id, warehouse_id))[1] if warehouse_id else 0
            components.append((part_id, free or 0, per_kit))
    return {"source": source.mode, "error": error, "total": total, "components": components}


async def publish_ozon_stock(app, account: str) -> None:
    if not settings.ozon_allow_stock_writes:
        return
    remote_id = settings.ozon_remote_warehouse_id
    warehouse_id = settings.ozon_fbs_warehouse_id
    factory = app.state.session_factory
    async with factory() as session:
        source = await stock_source(session, account)
        if not source.offers:
            return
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
                    OzonOfferLink.offer_id.in_(source.offers),
                )
                .order_by(OzonOfferLink.stock_checked_at.asc().nulls_first(), OzonOfferLink.id)
                .limit(25)
            )
        ).all()
    if not ids:
        return
    brand_aliases = {}
    if source.mode == "pricelist":
        from dz_fastapi.services.process import load_provider_filter_brand_aliases

        async with factory() as session:
            brand_aliases = await load_provider_filter_brand_aliases(session)
    if source.mode == "pricelist":
        await warn_source_problem(factory, source.provider_config_id)
    deadline = monotonic() + 40
    for row_id in ids:
        if monotonic() >= deadline:
            return
        async with factory() as session:
            try:
                await lock(session, account, Dataset.STOCK)
            except OzonBusy:
                return
            if source != await stock_source(session, account):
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
                source_error = None
                kit = await kit_components(session, row.autopart_id)
                if source.mode == "pricelist":
                    config, latest, source_error = await incoming_price(
                        session, source.provider_config_id,
                    )
                    if source_error and on_hold(config, latest):
                        row.stock_error = f"{source_error}. Остаток на Ozon не меняем"[:500]
                        await session.commit()
                        continue
                    stock = 0 if source_error else await incoming_price_stock(
                        session, config, latest.id, row.autopart_id, brand_aliases, kit,
                    )
                else:
                    stock = await available_for_ozon(session, row.autopart_id, warehouse_id)
                if stock is None:
                    raise ValueError("По товару нет учётного остатка на складе DragonZap")
                if (row.published_warehouse_id, row.published_stock) != (remote_id, stock):
                    async with open_seller(account) as client:
                        await client.set_stock(row.offer_id, remote_id, stock)
                    row.published_stock = stock
                    row.published_warehouse_id = remote_id
                row.stock_error = source_error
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

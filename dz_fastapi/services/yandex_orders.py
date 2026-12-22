"""Заказы Яндекс Маркета: загрузка и складские заказы DragonZap.

Складской заказ создаётся для моделей, где товар наш (FBS, Экспресс, DBS),
и дальше идёт по обычной «Сборке заказов» и реализациям.
"""

import logging
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256

from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import selectinload

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.inventory import CustomerOrderPickLabel, ReserveStatus, StockReserve
from dz_fastapi.models.ozon import OzonOfferLink
from dz_fastapi.models.partner import (
    CUSTOMER_ORDER_ITEM_STATUS,
    CUSTOMER_ORDER_STATUS,
    STOCK_ORDER_STATUS,
    CustomerOrder,
    CustomerOrderItem,
    StockOrder,
    StockOrderItem,
)
from dz_fastapi.models.yandex import YandexOrder, YandexSettings
from dz_fastapi.services import yandex_market
from dz_fastapi.services.diadoc_shipment_import import load_brand_index
from dz_fastapi.services.ozon_auto_stock import allocate_stock
from dz_fastapi.services.ozon_kits import kit_components
from dz_fastapi.services.ozon_offers import match_offer
from dz_fastapi.services.ozon_price_receipt import cover_from_pricelist

logger = logging.getLogger("dz_fastapi")

OUR_STOCK_MODELS = ("FBS", "EXPRESS", "DBS")
DEFAULT_VAT = Decimal("0.00")


def account(row: YandexSettings) -> str:
    return f"yandex:{row.business_id}"


async def offer_link(session, row, offer_id: str, brands) -> OzonOfferLink | None:
    """Привязка артикула; незнакомый пробуем узнать по схеме БРЕНД+артикул."""
    link = await session.scalar(select(OzonOfferLink).where(
        OzonOfferLink.account_id == account(row), OzonOfferLink.offer_id == offer_id,
    ))
    if link is None:
        autopart_id = await match_offer(session, offer_id, brands)
        if autopart_id is not None:
            link = OzonOfferLink(
                account_id=account(row), offer_id=offer_id,
                autopart_id=autopart_id, vat_rate=DEFAULT_VAT,
            )
            session.add(link)
            await session.flush()
    return link


def unit_price(item: dict) -> Decimal:
    """Что получаем за штуку: платёж покупателя, баллы и вознаграждение Маркета."""
    prices = item.get("prices") or {}
    total = sum(
        Decimal(str((prices.get(name) or {}).get("value") or 0))
        for name in ("payment", "cashback", "subsidy")
    )
    return (total / max(1, int(item.get("count") or 1))).quantize(Decimal("0.01"))


async def create_stock_order(session, row: YandexSettings, record: YandexOrder) -> None:
    if not row.customer_id or not row.warehouse_id:
        raise ValueError("Выберите контрагента и склад в настройках Яндекс Маркета")
    brands = await load_brand_index(session)
    items = record.payload.get("items") or []
    if not items:
        raise ValueError("В заказе нет товаров")
    order = CustomerOrder(
        customer_id=row.customer_id,
        external_source="yandex",
        import_origin="yandex_market",
        external_order_id=sha256(f"{account(row)}:{record.order_id}".encode()).hexdigest(),
        order_number=str(record.order_id),
        processing_owner="LOCAL",
        status=CUSTOMER_ORDER_STATUS.PROCESSED,
    )
    stock_order = StockOrder(customer_id=row.customer_id, status=STOCK_ORDER_STATUS.NEW)
    for item in items:
        offer = str(item.get("offerId") or "")
        link = await offer_link(session, row, offer, brands)
        if link is None:
            raise ValueError(f"Сопоставьте артикул «{offer}» с номенклатурой")
        count = int(item.get("count") or 0)
        if count <= 0:
            raise ValueError("В заказе нулевое количество")
        kit = await kit_components(session, link.autopart_id)
        price = unit_price(item)
        units = sum(per_kit for _, per_kit in kit) if kit else 1
        for part_id, per_kit in kit or [(link.autopart_id, 1)]:
            quantity = count * per_kit
            allocation = (
                [(part_id, quantity)] if kit
                else await allocate_stock(session, part_id, quantity, row.warehouse_id)
            )
            for donor_id, ship_quantity in allocation:
                part, shipped = [
                    await session.scalar(
                        select(AutoPart).options(selectinload(AutoPart.brand))
                        .where(AutoPart.id == wanted)
                    )
                    for wanted in (part_id, donor_id)
                ]
                order_item = CustomerOrderItem(
                    order=order,
                    row_index=len(order.items) + 1,
                    external_order_item_id=str(len(order.items) + 1),
                    external_offer_id=offer[:128],
                    autopart_id=shipped.id,
                    oem=part.oem_number,
                    brand=part.brand.name,
                    name=part.name,
                    actual_oem=shipped.oem_number,
                    actual_brand=shipped.brand.name,
                    actual_name=shipped.name,
                    requested_qty=ship_quantity,
                    ship_qty=ship_quantity,
                    reject_qty=0,
                    requested_price=(price / units).quantize(Decimal("0.01")),
                    status=CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK,
                    source_payload={"yandex_item_id": item.get("id"), "offer_id": offer},
                )
                stock_order.items.append(StockOrderItem(
                    customer_order_item=order_item, autopart_id=shipped.id,
                    quantity=ship_quantity,
                ))
    session.add_all([order, stock_order])
    await session.flush()
    record.customer_order_id = order.id
    for item in stock_order.items:
        await cover_from_pricelist(session, item, row.warehouse_id)


async def _close_cancelled(session, record: YandexOrder) -> None:
    """Отменённый на Маркете заказ убираем из сборки и снимаем его резерв."""
    order = await session.get(CustomerOrder, record.customer_order_id)
    if order is None or order.deleted_at is not None:
        return
    lines = (await session.scalars(
        select(StockOrderItem)
        .join(CustomerOrderItem, CustomerOrderItem.id == StockOrderItem.customer_order_item_id)
        .where(CustomerOrderItem.order_id == order.id)
    )).all()
    stock_orders = [
        await session.get(StockOrder, stock_order_id)
        for stock_order_id in {line.stock_order_id for line in lines}
    ]
    labels = (await session.scalars(
        select(CustomerOrderPickLabel).where(
            CustomerOrderPickLabel.stock_order_item_id.in_([line.id for line in lines]),
            CustomerOrderPickLabel.cancelled_at.is_(None),
        ).with_for_update()
    )).all()
    if any(line.picked_quantity for line in lines) or any(
        stock_order.shipment_document_id for stock_order in stock_orders
    ):
        record.error = "Заказ отменён, но уже собирается: верните товар на место вручную"
        return
    now = now_moscow()
    for label in labels:
        label.cancelled_at = now
        reserve = await session.get(StockReserve, label.reserve_id) if label.reserve_id else None
        if reserve is not None and reserve.status == ReserveStatus.ACTIVE:
            reserve.status = ReserveStatus.RELEASED
            reserve.released_at = now
    for stock_order in stock_orders:
        stock_order.status = STOCK_ORDER_STATUS.ERROR
    order.deleted_at = now


def needs_stock_order(record: YandexOrder) -> bool:
    return (
        record.program_type in OUR_STOCK_MODELS
        and record.status == "PROCESSING"
        and not record.customer_order_id
        and not record.payload.get("fake")
    )


async def sync_orders(session, days: int = 14) -> dict:
    row = await yandex_market.get_settings(session)
    key = yandex_market.load_key(row)
    if not key or not row.business_id:
        raise yandex_market.YandexError("Сначала сохраните токен Яндекс Маркета")
    since = (now_moscow() - timedelta(days=days)).strftime("%Y-%m-%dT00:00:00+03:00")
    remote = await yandex_market.business_orders(
        key, row.business_id, {"dates": {"updateDateFrom": since}},
    )
    created = failed = 0
    for data in remote:
        order_id = int(data["orderId"])
        record = await session.scalar(
            select(YandexOrder).where(YandexOrder.order_id == order_id).with_for_update()
        )
        if record is None:
            record = YandexOrder(order_id=order_id)
            session.add(record)
        record.campaign_id = int(data["campaignId"])
        record.program_type = str(data.get("programType") or "")
        record.status = str(data.get("status") or "")
        record.substatus = data.get("substatus")
        record.payload = data
        record.error = None
        await session.flush()
        try:
            async with session.begin_nested():
                if needs_stock_order(record):
                    await create_stock_order(session, row, record)
                    created += 1
                elif record.status == "CANCELLED" and record.customer_order_id:
                    await _close_cancelled(session, record)
        except (ValueError, LookupError, SQLAlchemyError) as error:
            logger.warning("Yandex order %s was not processed: %s", order_id, error)
            await session.refresh(record)
            record.error = (
                str(error)[:500] if isinstance(error, ValueError)
                else "Не удалось создать складской заказ, смотрите журнал"
            )
            failed += 1
    row.synced_at = now_moscow()
    row.sync_error = None
    await session.commit()
    return {"loaded": len(remote), "created": created, "failed": failed}


async def run_yandex_orders_task(app) -> None:
    async with app.state.session_factory() as session:
        row = await yandex_market.get_settings(session)
        if not yandex_market.load_key(row) or not row.business_id:
            return
        try:
            await sync_orders(session, days=7)
        except (yandex_market.YandexError, SQLAlchemyError) as error:
            logger.warning("Yandex orders sync failed: %s", error)
            await session.rollback()
            row = await yandex_market.get_settings(session)
            row.sync_error = str(error)[:500]
            await session.commit()

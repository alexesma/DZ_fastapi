"""Сборочные задания Wildberries FBS: загрузка, складские заказы и карточки."""

import logging
from datetime import timedelta
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.ozon import OzonOfferLink
from dz_fastapi.models.wb import WbCard, WbOrder, WbSettings
from dz_fastapi.services import wb_batch, wb_market
from dz_fastapi.services.diadoc_shipment_import import load_brand_index
from dz_fastapi.services.marketplace_orders import build_stock_order
from dz_fastapi.services.marketplace_shipped import ship_wb
from dz_fastapi.services.ozon_offers import match_offer

logger = logging.getLogger("dz_fastapi")

OPEN = ("new", "confirm")
CANCELLED_BY_WB = ("canceled", "canceled_by_client", "declined_by_client", "defect")


def account(row: WbSettings) -> str:
    return f"wb:{row.seller_id}"


async def offer_link(session, row, article: str, brands) -> OzonOfferLink | None:
    link = await session.scalar(select(OzonOfferLink).where(
        OzonOfferLink.account_id == account(row), OzonOfferLink.offer_id == article,
    ))
    if link is None:
        autopart_id = await match_offer(session, article, brands)
        if autopart_id is not None:
            link = OzonOfferLink(
                account_id=account(row), offer_id=article,
                autopart_id=autopart_id, vat_rate=Decimal("0.00"),
            )
            session.add(link)
            await session.flush()
    return link


def unit_price(data: dict) -> Decimal:
    """Цена в рублях с учётом скидок (WB присылает копейки)."""
    value = data.get("convertedPrice") or data.get("price") or 0
    return (Decimal(str(value)) / 100).quantize(Decimal("0.01"))


async def create_stock_order(session, row: WbSettings, record: WbOrder) -> None:
    if not row.customer_id or not row.warehouse_id:
        raise ValueError("Выберите контрагента и склад в настройках Wildberries")
    brands = await load_brand_index(session)
    record.customer_order_id = await build_stock_order(
        session,
        customer_id=row.customer_id,
        warehouse_id=row.warehouse_id,
        source="wildberries",
        origin="wildberries",
        account=account(row),
        number=record.order_id,
        link=lambda offer: offer_link(session, row, offer, brands),
        lines=[{
            "offer": record.article, "count": 1, "price": unit_price(record.payload),
            "payload": {"wb_order_id": record.order_id},
        }],
    )


async def load_cards(session, key: str, found: list[dict] | None = None) -> int:
    if found is None:
        found = await wb_market.cards(key)
    known = {card.nm_id: card for card in (await session.scalars(select(WbCard))).all()}
    for data in found:
        card = known.get(data["nmID"])
        if card is None:
            card = WbCard(nm_id=data["nmID"])
            session.add(card)
            known[card.nm_id] = card
        card.vendor_code = str(data.get("vendorCode") or "")[:255]
        card.name = str(data.get("title") or "")[:500] or None
        photos = data.get("photos") or []
        card.image = photos[0].get("c246x328") if photos else None
        card.need_kiz = bool(data.get("needKiz"))
    await session.flush()
    return len(found)


async def _remember(session, data: dict) -> WbOrder:
    order_id = int(data["id"])
    record = await session.scalar(
        select(WbOrder).where(WbOrder.order_id == order_id).with_for_update()
    )
    if record is None:
        record = WbOrder(order_id=order_id, supplier_status="new", assembled=False, payload={})
        session.add(record)
    record.article = str(data.get("article") or "")[:255]
    # список всех заданий не отдаёт требования маркировки: прежние не теряем
    record.payload = {**(record.payload or {}), **data}
    record.supply_id = data.get("supplyId") or record.supply_id
    return record


async def sync_orders(session, days: int = 14) -> dict:
    row = await wb_market.get_settings(session)
    key = wb_market.load_key(row)
    if not key:
        raise wb_market.WbError("Сначала сохраните токен Wildberries")
    fresh = {int(data["id"]): data for data in await wb_market.new_orders(key)}
    since = int((now_moscow() - timedelta(days=days)).timestamp())
    listed = {int(data["id"]): data for data in await wb_market.orders_since(key, since)}
    known = set((await session.scalars(
        select(WbOrder.order_id).where(WbOrder.supplier_status.in_(OPEN))
    )).all())
    ids = sorted(set(fresh) | set(listed) | known)
    states = await wb_market.statuses(key, ids) if ids else {}

    # карточки нужны для названий, фото и признака маркировки
    articles = {data.get("nmId") for data in fresh.values()}
    cards = {card.nm_id: card for card in (await session.scalars(select(WbCard))).all()}
    if articles - set(cards) - {None}:
        try:
            await load_cards(session, key)
        except wb_market.WbError as error:
            logger.warning("WB cards were not loaded: %s", error)
        cards = {card.nm_id: card for card in (await session.scalars(select(WbCard))).all()}

    loaded = created = failed = 0
    for order_id in ids:
        state = states.get(order_id) or {}
        status = state.get("supplierStatus") or ("new" if order_id in fresh else None)
        data = {**listed.get(order_id, {}), **fresh.get(order_id, {})}
        # чужую историю не копим: новые записи — только по открытым заданиям
        if order_id not in known and status not in OPEN:
            record = await session.scalar(select(WbOrder).where(WbOrder.order_id == order_id))
            if record is None:
                continue
        if data:
            card = cards.get(data.get("nmId"))
            if card is not None:
                data["needKiz"] = card.need_kiz
            record = await _remember(session, data)
        else:
            record = await session.scalar(
                select(WbOrder).where(WbOrder.order_id == order_id).with_for_update()
            )
        loaded += 1
        if status:
            record.supplier_status = status
        record.wb_status = state.get("wbStatus") or record.wb_status
        record.error = None
        await session.flush()
        try:
            async with session.begin_nested():
                cancelled = (record.supplier_status == "cancel"
                             or record.wb_status in CANCELLED_BY_WB)
                if cancelled:
                    record.supplier_status = "cancel"
                    if record.customer_order_id and not await wb_batch.cancel_order(
                        session, record
                    ):
                        record.error = (
                            "Заказ отменён, но реализация уже проведена: оформите возврат"
                        )
                elif record.supplier_status in OPEN and not record.customer_order_id:
                    await create_stock_order(session, row, record)
                    created += 1
        except (ValueError, LookupError, SQLAlchemyError) as error:
            logger.warning("WB order %s was not processed: %s", order_id, error)
            await session.refresh(record)
            record.error = (
                str(error)[:500] if isinstance(error, ValueError)
                else "Не удалось создать складской заказ, смотрите журнал"
            )
            failed += 1
    await wb_batch.post_accepted(session)
    await ship_wb(session)
    row.synced_at = now_moscow()
    row.sync_error = None
    await session.commit()
    return {"loaded": loaded, "created": created, "failed": failed}


async def run_wb_orders_task(app) -> None:
    async with app.state.session_factory() as session:
        row = await wb_market.get_settings(session)
        if not wb_market.load_key(row):
            return
        try:
            await sync_orders(session, days=7)
        except (wb_market.WbError, SQLAlchemyError) as error:
            logger.warning("WB orders sync failed: %s", error)
            await session.rollback()
            row = await wb_market.get_settings(session)
            row.sync_error = str(error)[:500]
            await session.commit()

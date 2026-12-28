"""Товары Wildberries: карточки по размерам, остатки и цены.

Остаток считается так же, как для Ozon и Маркета: по нашему прайсу или по складу.
"""

import logging
from collections import Counter
from decimal import Decimal

from sqlalchemy import select, update
from sqlalchemy.exc import SQLAlchemyError

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.ozon import OzonOfferLink
from dz_fastapi.models.wb import WbOffer, WbOrder, WbSettings
from dz_fastapi.services import wb_market, wb_orders
from dz_fastapi.services.diadoc_shipment_import import load_brand_index
from dz_fastapi.services.yandex_stock import StockCalculator

logger = logging.getLogger("dz_fastapi")

# предел WB на остаток одного размера
MAX_STOCK = 100_000


async def connection(session) -> tuple[WbSettings, str]:
    row = await wb_market.get_settings(session)
    key = wb_market.load_key(row)
    if not key:
        raise wb_market.WbError("Сначала сохраните токен Wildberries")
    return row, key


async def load_offers(session) -> dict:
    row, key = await connection(session)
    cards = await wb_market.cards(key)
    await wb_orders.load_cards(session, key, cards)
    existing = {item.chrt_id: item for item in (await session.scalars(select(WbOffer))).all()}
    brands = await load_brand_index(session)
    seen, articles = set(), {}
    for card in cards:
        article = str(card.get("vendorCode") or "")[:255]
        for size in card.get("sizes") or []:
            chrt_id = size.get("chrtID")
            if not article or not chrt_id:
                continue
            offer = existing.get(chrt_id)
            if offer is None:
                offer = existing[chrt_id] = WbOffer(chrt_id=chrt_id)
                session.add(offer)
            offer.nm_id, offer.article = card["nmID"], article
            offer.size = str(size.get("techSize") or "")[:64] or None
            offer.barcode = str(next(iter(size.get("skus") or []), ""))[:64] or None
            seen.add(chrt_id)
        if article:
            articles[article] = None
    for chrt_id, offer in existing.items():
        if chrt_id not in seen:
            await session.delete(offer)
    linked = 0
    for article in articles:
        if await wb_orders.offer_link(session, row, article, brands):
            linked += 1
    warning = None
    try:
        await apply_prices(session, await wb_market.goods(key))
    except wb_market.WbError as error:
        warning = f"Цены не загружены. {error}"
    await session.commit()
    return {"loaded": len(seen), "linked": linked, "warning": warning}


async def apply_prices(session, goods: list[dict]) -> None:
    by_card = {item.get("nmID"): item for item in goods}
    await session.flush()
    for offer in (await session.scalars(select(WbOffer))).all():
        item = by_card.get(offer.nm_id)
        if not item:
            continue
        sizes = item.get("sizes") or []
        size = next((s for s in sizes if s.get("sizeID") == offer.chrt_id), None)
        if size and size.get("price") is not None:
            offer.price = Decimal(str(size["price"]))
        offer.discount = item.get("discount")


async def links_of(session, row, articles) -> dict[str, int]:
    return dict((await session.execute(
        select(OzonOfferLink.offer_id, OzonOfferLink.autopart_id).where(
            OzonOfferLink.account_id == wb_orders.account(row),
            OzonOfferLink.offer_id.in_(articles),
        )
    )).all())


async def waiting_orders(session) -> Counter:
    """Задания, которые ещё не попали в сборку: их товар тоже уже продан."""
    return Counter((await session.scalars(select(WbOrder.article).where(
        WbOrder.supplier_status.in_(wb_orders.OPEN),
        WbOrder.customer_order_id.is_(None),
    ))).all())


async def publish_stocks(session, only_changed: bool = False) -> dict:
    row, key = await connection(session)
    if not row.stock_warehouse_id:
        raise wb_market.WbError("Выберите склад продавца на WB")
    calculator = await StockCalculator.create(session, row)
    if calculator.hold:
        raise wb_market.WbError(f"{calculator.problem}. Остатки на WB не меняем")
    offers = (await session.scalars(select(WbOffer).order_by(WbOffer.id))).all()
    links = await links_of(session, row, [offer.article for offer in offers])
    waiting = await waiting_orders(session)
    sizes = Counter(offer.article for offer in offers)
    changes = []
    for offer in offers:
        if offer.article not in links:
            continue
        if sizes[offer.article] > 1:
            offer.error = "У артикула несколько размеров: остаток задайте в кабинете WB"
            continue
        stock = await calculator.stock(links[offer.article])
        if stock is None:
            offer.error = "На складе нет учётного остатка по этому товару"
            continue
        stock = min(MAX_STOCK, max(0, stock - waiting.get(offer.article, 0)))
        if only_changed and stock == offer.sent_stock and not offer.error:
            continue
        changes.append((offer, stock))
    sent = 0
    for start in range(0, len(changes), 1000):
        batch = changes[start:start + 1000]
        await wb_market.send_stocks(key, row.stock_warehouse_id, [
            {"chrtId": offer.chrt_id, "amount": stock} for offer, stock in batch
        ])
        for offer, stock in batch:
            offer.sent_stock, offer.sent_at, offer.error = stock, now_moscow(), None
            sent += 1
        await session.commit()
    await session.commit()
    return {"sent": sent, "warning": calculator.problem}


async def publish_prices(session, prices: dict[int, int]) -> dict:
    """prices: {nmID: цена до скидки}. Скидку не меняем."""
    _, key = await connection(session)
    known = set((await session.scalars(
        select(WbOffer.nm_id).where(WbOffer.nm_id.in_(prices))
    )).all())
    if known != set(prices):
        raise ValueError("Часть товаров не найдена, обновите список")
    task = await wb_market.upload_prices(
        key, [{"nmID": nm_id, "price": price} for nm_id, price in prices.items()]
    )
    return {"task_id": task.get("id"), "sent": len(prices)}


async def reset_sent(session, article: str | None = None) -> None:
    statement = update(WbOffer).values(sent_stock=None)
    if article:
        statement = statement.where(WbOffer.article == article)
    await session.execute(statement)


async def run_wb_stock_task(app) -> None:
    async with app.state.session_factory() as session:
        row = await wb_market.get_settings(session)
        if not row or not row.auto_stock or not wb_market.load_key(row):
            return
        try:
            await publish_stocks(session, only_changed=True)
        except (wb_market.WbError, SQLAlchemyError) as error:
            logger.warning("WB stock publication failed: %s", error)
            await session.rollback()
            row = await wb_market.get_settings(session)
            row.sync_error = str(error)[:500]
            await session.commit()

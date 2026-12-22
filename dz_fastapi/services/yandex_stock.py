"""Товары Яндекс Маркета: загрузка каталога, остатки и цены.

Остаток считается так же, как для Ozon: по нашему прайсу или по складу.
"""

import logging
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.ozon import OzonOfferLink
from dz_fastapi.models.yandex import YandexOffer, YandexOrder, YandexSettings
from dz_fastapi.services import yandex_market
from dz_fastapi.services.diadoc_shipment_import import load_brand_index
from dz_fastapi.services.ozon_auto_stock import (
    available_for_ozon,
    incoming_price,
    incoming_price_stock,
    on_hold,
    wholesale_price,
)
from dz_fastapi.services.ozon_kits import kit_components
from dz_fastapi.services.yandex_orders import OUR_STOCK_MODELS, account, offer_link

logger = logging.getLogger("dz_fastapi")


async def connection(session) -> tuple[YandexSettings, str]:
    row = await yandex_market.get_settings(session)
    key = yandex_market.load_key(row)
    if not key or not row.business_id:
        raise yandex_market.YandexError("Сначала сохраните токен Яндекс Маркета")
    return row, key


async def load_offers(session) -> dict:
    row, key = await connection(session)
    remote = await yandex_market.offer_mappings(key, row.business_id)
    existing = {
        offer.offer_id: offer for offer in (await session.scalars(select(YandexOffer))).all()
    }
    brands = await load_brand_index(session)
    linked = 0
    for item in remote:
        data = item.get("offer") or {}
        offer_id = str(data.get("offerId") or "")
        if not offer_id:
            continue
        offer = existing.get(offer_id)
        if offer is None:
            offer = existing[offer_id] = YandexOffer(offer_id=offer_id)
            session.add(offer)
        offer.name = str(data.get("name") or "")[:500]
        offer.archived = bool(data.get("archived"))
        offer.image = next(iter(data.get("pictures") or []), "")[:1000] or None
        price = (data.get("basicPrice") or {}).get("value")
        offer.market_price = Decimal(str(price)) if price is not None else None
        if await offer_link(session, row, offer_id, brands):
            linked += 1
    await session.commit()
    return {"loaded": len(remote), "linked": linked}


async def links_of(session, row, offer_ids) -> dict[str, int]:
    return dict((await session.execute(
        select(OzonOfferLink.offer_id, OzonOfferLink.autopart_id).where(
            OzonOfferLink.account_id == account(row),
            OzonOfferLink.offer_id.in_(offer_ids),
        )
    )).all())


async def waiting_orders(session) -> dict[str, int]:
    """Заказы, которые ещё не попали в сборку: их товар тоже уже продан."""
    rows = (await session.scalars(select(YandexOrder).where(
        YandexOrder.status == "PROCESSING",
        YandexOrder.customer_order_id.is_(None),
        YandexOrder.program_type.in_(OUR_STOCK_MODELS),
    ))).all()
    counts: dict[str, int] = {}
    for order in rows:
        if order.payload.get("fake"):
            continue
        for item in order.payload.get("items") or []:
            offer = str(item.get("offerId") or "")
            counts[offer] = counts.get(offer, 0) + int(item.get("count") or 0)
    return counts


class StockCalculator:
    """Остаток карточки из выбранного источника."""

    @classmethod
    async def create(cls, session, row: YandexSettings):
        self = cls()
        self.session, self.row = session, row
        self.problem, self.hold = None, False
        self.pricelist = self.config = None
        self.aliases = {}
        if row.stock_mode == "pricelist":
            from dz_fastapi.services.process import load_provider_filter_brand_aliases

            self.config, self.pricelist, self.problem = await incoming_price(
                session, row.stock_config_id,
            )
            self.hold = bool(self.problem) and on_hold(self.config, self.pricelist)
            self.aliases = await load_provider_filter_brand_aliases(session)
        elif row.stock_mode != "warehouse" or not row.warehouse_id:
            self.problem, self.hold = "Выберите источник остатков в настройках", True
        return self

    async def stock(self, autopart_id: int) -> int | None:
        """None — остаток неизвестен и на Маркете его менять нельзя."""
        if self.hold:
            return None
        if self.row.stock_mode == "warehouse":
            return await available_for_ozon(self.session, autopart_id, self.row.warehouse_id)
        if self.problem:
            # прайс сильно устарел или отключён — предлагать нечего
            return 0
        kit = await kit_components(self.session, autopart_id)
        return await incoming_price_stock(
            self.session, self.config, self.pricelist.id, autopart_id, self.aliases, kit,
        )


async def our_price(session, row, autopart_id: int):
    kit = await kit_components(session, autopart_id)
    total = Decimal("0")
    for part_id, per_kit in kit or [(autopart_id, 1)]:
        price, _ = await wholesale_price(session, part_id, row.warehouse_id)
        if not price:
            return None
        total += Decimal(str(price)) * per_kit
    return total


async def publish_stocks(session, only_changed: bool = False) -> dict:
    row, key = await connection(session)
    shops = [item["id"] for item in row.campaigns if item.get("model") in OUR_STOCK_MODELS]
    if not shops:
        raise yandex_market.YandexError("Нет магазина со своими остатками (FBS, Экспресс, DBS)")
    calculator = await StockCalculator.create(session, row)
    if calculator.hold:
        raise yandex_market.YandexError(f"{calculator.problem}. Остатки на Маркете не меняем")
    offers = (await session.scalars(
        select(YandexOffer).where(YandexOffer.archived.is_(False)).order_by(YandexOffer.id)
    )).all()
    links = await links_of(session, row, [offer.offer_id for offer in offers])
    waiting = await waiting_orders(session)
    changes = []
    for offer in offers:
        if offer.offer_id not in links:
            continue
        stock = await calculator.stock(links[offer.offer_id])
        if stock is None:
            offer.error = "На складе нет учётного остатка по этому товару"
            continue
        stock = max(0, stock - waiting.get(offer.offer_id, 0))
        if only_changed and stock == offer.sent_stock and not offer.error:
            continue
        changes.append((offer, stock))
    sent = rejected = 0
    for shop in shops:
        if not changes:
            break
        target = await yandex_market.warehouse_target(key, row.business_id, shop)
        for start in range(0, len(changes), 500):
            batch = changes[start:start + 500]
            errors = await yandex_market.send_stocks(key, row.business_id, [
                {"offerId": offer.offer_id, "count": stock, **target} for offer, stock in batch
            ])
            for offer, stock in batch:
                offer.error = (errors.get(offer.offer_id) or "")[:500] or None
                if offer.error:
                    rejected += 1
                else:
                    offer.sent_stock, offer.sent_at = stock, now_moscow()
                    sent += 1
            await session.commit()
    await session.commit()
    return {"sent": sent, "rejected": rejected, "warning": calculator.problem}


async def publish_prices(session, prices: dict[str, int]) -> dict:
    row, key = await connection(session)
    offers = {
        offer.offer_id: offer for offer in (await session.scalars(
            select(YandexOffer).where(YandexOffer.offer_id.in_(prices))
        )).all()
    }
    if len(offers) != len(prices):
        raise ValueError("Часть артикулов не найдена, обновите список товаров")
    errors = await yandex_market.send_prices(key, row.business_id, prices)
    for offer_id, offer in offers.items():
        offer.error = (errors.get(offer_id) or "")[:500] or None
        if not offer.error:
            offer.market_price = Decimal(prices[offer_id])
    await session.commit()
    return {"sent": len(prices) - len(errors), "rejected": len(errors)}


async def run_yandex_stock_task(app) -> None:
    async with app.state.session_factory() as session:
        row = await yandex_market.get_settings(session)
        if not row or not row.auto_stock or not yandex_market.load_key(row):
            return
        try:
            await publish_stocks(session, only_changed=True)
        except (yandex_market.YandexError, SQLAlchemyError) as error:
            logger.warning("Yandex stock publication failed: %s", error)
            await session.rollback()
            row = await yandex_market.get_settings(session)
            row.sync_error = str(error)[:500]
            await session.commit()

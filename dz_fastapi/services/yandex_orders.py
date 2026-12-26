"""Заказы Яндекс Маркета: загрузка и складские заказы DragonZap.

Складской заказ создаётся для моделей, где товар наш (FBS, Экспресс, DBS),
и дальше идёт по обычной «Сборке заказов» и реализациям.
"""

import logging
from datetime import timedelta
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.ozon import OzonOfferLink
from dz_fastapi.models.yandex import YandexOrder, YandexSettings
from dz_fastapi.services import yandex_batch, yandex_market
from dz_fastapi.services.diadoc_shipment_import import load_brand_index
from dz_fastapi.services.marketplace_orders import build_stock_order
from dz_fastapi.services.marketplace_shipped import ship_yandex
from dz_fastapi.services.ozon_offers import match_offer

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
    record.customer_order_id = await build_stock_order(
        session,
        customer_id=row.customer_id,
        warehouse_id=row.warehouse_id,
        source="yandex",
        origin="yandex_market",
        account=account(row),
        number=record.order_id,
        link=lambda offer: offer_link(session, row, offer, brands),
        lines=[{
            "offer": str(item.get("offerId") or ""),
            "count": int(item.get("count") or 0),
            "price": unit_price(item),
            "payload": {"yandex_item_id": item.get("id")},
        } for item in record.payload.get("items") or []],
    )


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
                    if not await yandex_batch.cancel_order(session, record):
                        record.error = (
                            "Заказ отменён, но реализация уже проведена: оформите возврат"
                        )
        except (ValueError, LookupError, SQLAlchemyError) as error:
            logger.warning("Yandex order %s was not processed: %s", order_id, error)
            await session.refresh(record)
            record.error = (
                str(error)[:500] if isinstance(error, ValueError)
                else "Не удалось создать складской заказ, смотрите журнал"
            )
            failed += 1
    await yandex_batch.post_accepted(session)
    await ship_yandex(session)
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

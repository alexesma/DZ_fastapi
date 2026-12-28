"""Страницы «Wildberries» и «Сборка WB»: подключение, заказы, стикеры и поставки."""

from datetime import date, timedelta
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import exists, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from dz_fastapi.api.deps import get_current_user, require_admin
from dz_fastapi.core.db import get_session
from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.inventory import Warehouse
from dz_fastapi.models.ozon import OzonOfferLink
from dz_fastapi.models.partner import Customer, Provider, ProviderPriceListConfig
from dz_fastapi.models.user import User
from dz_fastapi.models.wb import WbCard, WbOffer, WbOrder, WbSettings
from dz_fastapi.services import wb_batch, wb_market, wb_money, wb_orders, wb_stock
from dz_fastapi.services.yandex_stock import StockCalculator, our_price

router = APIRouter(prefix="/wb", tags=["wildberries"], dependencies=[Depends(require_admin)])


async def reply(request):
    try:
        return await request
    except wb_market.WbError as error:
        raise HTTPException(502, str(error)) from None


async def connected(session) -> tuple[WbSettings, str]:
    row = await wb_market.get_settings(session)
    key = wb_market.load_key(row)
    if not key:
        raise HTTPException(409, "Сначала сохраните токен Wildberries")
    return row, key


@router.get("/status")
async def status(session: AsyncSession = Depends(get_session)):
    row = await wb_market.get_settings(session)
    key = wb_market.load_key(row)
    return {
        "configured": bool(key),
        # сам токен в браузер не отдаётся
        "tail": key[-4:] if len(key) > 8 else "",
        "seller_name": row.seller_name if row else None,
        "customer_id": row.customer_id if row else None,
        "warehouse_id": row.warehouse_id if row else None,
        "synced_at": row.synced_at if row else None,
        "sync_error": row.sync_error if row else None,
        "stock_warehouse_id": row.stock_warehouse_id if row else None,
        "stock_mode": row.stock_mode if row else None,
        "stock_config_id": row.stock_config_id if row else None,
        "auto_stock": bool(row and row.auto_stock),
    }


class Key(BaseModel):
    key: str = Field(min_length=10, max_length=1200)


@router.put("/key")
async def save_key(data: Key, session: AsyncSession = Depends(get_session)):
    """Сохраняет только токен, который WB принял для раздела «Маркетплейс»."""
    key = data.key.strip()
    seller = await reply(wb_market.seller(key))
    await reply(wb_market.new_orders(key))
    row = await wb_market.get_settings(session)
    if row is None:
        row = WbSettings()
        session.add(row)
    row.secret = wb_market.encrypt_key(key)
    row.seller_id = str(seller.get("sid") or "")[:64]
    row.seller_name = str(seller.get("name") or "")[:255]
    await session.commit()
    return {"seller_name": row.seller_name}


class Settings(BaseModel):
    customer_id: int = Field(gt=0)
    warehouse_id: int = Field(gt=0)


@router.put("/settings")
async def save_settings(data: Settings, session: AsyncSession = Depends(get_session)):
    row, _ = await connected(session)
    if not await session.get(Customer, data.customer_id):
        raise HTTPException(404, "Контрагент не найден")
    if not await session.get(Warehouse, data.warehouse_id):
        raise HTTPException(404, "Склад не найден")
    row.customer_id, row.warehouse_id = data.customer_id, data.warehouse_id
    await session.commit()
    return data


@router.post("/sync")
async def sync(
    days: int = Query(14, ge=1, le=30), session: AsyncSession = Depends(get_session)
):
    return await reply(wb_orders.sync_orders(session, days))


@router.get("/orders")
async def orders(
    status_filter: str | None = Query(None, alias="status", max_length=32),
    q: str | None = Query(None, max_length=100),
    page: int = Query(1, ge=1),
    session: AsyncSession = Depends(get_session),
):
    statement = select(WbOrder)
    if status_filter:
        statement = statement.where(WbOrder.supplier_status == status_filter)
    if q and q.strip().isdigit():
        statement = statement.where(WbOrder.order_id == int(q))
    elif q and q.strip():
        statement = statement.where(WbOrder.article.ilike(f"%{q.strip()}%"))
    total = await session.scalar(select(func.count()).select_from(statement.subquery()))
    rows = (await session.scalars(
        statement.order_by(WbOrder.order_id.desc()).limit(50).offset((page - 1) * 50)
    )).all()
    cards = {card.nm_id: card for card in (await session.scalars(select(WbCard).where(
        WbCard.nm_id.in_([row.payload.get("nmId") for row in rows if row.payload.get("nmId")])
    ))).all()}
    return {
        "total": total,
        "items": [{
            "order_id": str(row.order_id),
            "article": row.article,
            "name": getattr(cards.get(row.payload.get("nmId")), "name", None),
            "status": row.supplier_status,
            "wb_status": row.wb_status,
            "created_at": row.payload.get("createdAt"),
            "price": float(wb_orders.unit_price(row.payload)),
            "supply_id": row.supply_id,
            "sticker": row.sticker,
            "marking": wb_batch.MARKET.requires_code(row),
            "customer_order_id": row.customer_order_id,
            "error": row.error,
        } for row in rows],
    }


class Link(BaseModel):
    article: str = Field(min_length=1, max_length=255)
    autopart_id: int = Field(gt=0)


@router.put("/offers")
async def link_offer(data: Link, session: AsyncSession = Depends(get_session)):
    row, _ = await connected(session)
    if not await session.get(AutoPart, data.autopart_id):
        raise HTTPException(404, "Номенклатура не найдена")
    link = await session.scalar(select(OzonOfferLink).where(
        OzonOfferLink.account_id == wb_orders.account(row),
        OzonOfferLink.offer_id == data.article,
    ))
    if link is None:
        link = OzonOfferLink(
            account_id=wb_orders.account(row), offer_id=data.article, vat_rate=0,
            autopart_id=data.autopart_id,
        )
        session.add(link)
    link.autopart_id = data.autopart_id
    await session.execute(
        update(WbOrder).where(WbOrder.article == data.article).values(error=None)
    )
    await wb_stock.reset_sent(session, data.article)
    await session.commit()
    return data


class Stickers(BaseModel):
    order_ids: list[int] = Field(min_length=1, max_length=500)


@router.post("/stickers")
async def order_stickers(data: Stickers, session: AsyncSession = Depends(get_session)):
    """PNG 58×40 в base64, в порядке запроса."""
    _, key = await connected(session)
    found = {
        row["orderId"]: row
        for row in await reply(wb_market.stickers(key, data.order_ids))
    }
    return [
        {"order_id": str(order_id), "file": found[order_id]["file"]}
        for order_id in data.order_ids if order_id in found
    ]


@router.get("/supplies")
async def supplies(session: AsyncSession = Depends(get_session)):
    """Поставки с нашими заданиями, свежие сверху."""
    _, key = await connected(session)
    rows = (await session.execute(
        select(WbOrder.supply_id, func.count(), func.max(WbOrder.order_id),
               func.count().filter(WbOrder.supplier_status == "confirm"))
        .where(WbOrder.supply_id.is_not(None), WbOrder.supplier_status != "cancel")
        .group_by(WbOrder.supply_id)
        .order_by(func.max(WbOrder.order_id).desc()).limit(15)
    )).all()
    result = []
    for supply_id, count, _, waiting in rows:
        data = await reply(wb_market.supply(key, supply_id))
        result.append({
            "id": supply_id, "name": data.get("name"), "count": count,
            "done": bool(data.get("done")) or not waiting,
            "cargo_type": data.get("cargoType"),
            "point_id": data.get("shippingPointId"),
            "shipping_date": data.get("shippingDt"),
            "shipping_type": data.get("shippingType"),
        })
    return result


@router.get("/supplies/{supply_id}/points")
async def supply_points(
    supply_id: str,
    city: str = Query(min_length=2, max_length=100),
    date: str | None = Query(None, pattern=r"^\d{4}-\d{2}-\d{2}$"),
    session: AsyncSession = Depends(get_session),
):
    _, key = await connected(session)
    await known_supply(session, supply_id)
    return await reply(wb_market.shipping_points(key, supply_id, city, date))


async def known_supply(session, supply_id: str):
    if not await session.scalar(
        select(WbOrder.id).where(WbOrder.supply_id == supply_id).limit(1)
    ):
        raise HTTPException(404, "Поставка не найдена")


class Shipping(BaseModel):
    point_id: int = Field(gt=0)
    type: Literal["selfShipping", "transportCompany"] = "selfShipping"
    date: str | None = Field(None, pattern=r"^\d{4}-\d{2}-\d{2}$")


@router.put("/supplies/{supply_id}/shipping")
async def supply_shipping(
    supply_id: str, data: Shipping, session: AsyncSession = Depends(get_session)
):
    _, key = await connected(session)
    await known_supply(session, supply_id)
    await reply(wb_market.set_shipping(key, supply_id, data.point_id, data.type, data.date))
    return data


@router.post("/supplies/{supply_id}/deliver")
async def supply_deliver(supply_id: str, session: AsyncSession = Depends(get_session)):
    _, key = await connected(session)
    await known_supply(session, supply_id)
    pending = (await session.scalars(select(WbOrder.order_id).where(
        WbOrder.supply_id == supply_id, WbOrder.supplier_status == "confirm",
        WbOrder.assembled.is_(False),
    ))).all()
    if pending:
        raise HTTPException(
            409, f"Не собраны задания: {', '.join(str(value) for value in pending[:10])}"
        )
    await reply(wb_market.deliver(key, supply_id))
    await session.execute(
        update(WbOrder)
        .where(WbOrder.supply_id == supply_id, WbOrder.supplier_status == "confirm")
        .values(supplier_status="complete")
    )
    await wb_batch.post_accepted(session)
    await session.commit()
    return {"done": True}


@router.get("/supplies/{supply_id}/barcode")
async def supply_barcode(supply_id: str, session: AsyncSession = Depends(get_session)):
    _, key = await connected(session)
    await known_supply(session, supply_id)
    return await reply(wb_market.supply_barcode(key, supply_id))


class Scan(BaseModel):
    code: str | None = Field(None, max_length=500)
    autopart_id: int | None = Field(None, gt=0)


@router.get("/batch")
async def batch(session: AsyncSession = Depends(get_session)):
    return await wb_batch.batch_list(session)


@router.post("/batch/scan")
async def batch_scan(
    data: Scan,
    session: AsyncSession = Depends(get_session),
    user: User = Depends(get_current_user),
):
    try:
        result = await wb_batch.batch_scan(
            session, user.id, code=data.code, autopart_id=data.autopart_id
        )
    except ValueError as error:
        await session.rollback()
        raise HTTPException(409, str(error)) from None
    await session.commit()
    return result


@router.post("/batch/print")
async def batch_print(
    session: AsyncSession = Depends(get_session), user: User = Depends(get_current_user)
):
    try:
        return await wb_batch.print_run(session, user.id)
    except ValueError as error:
        raise HTTPException(409, str(error)) from None


@router.get("/batch/runs")
async def batch_runs(session: AsyncSession = Depends(get_session)):
    return await wb_batch.list_runs(session)


@router.get("/batch/runs/{document_id}")
async def batch_run(document_id: int, session: AsyncSession = Depends(get_session)):
    return await wb_batch.run_sheet(session, document_id)


@router.post("/batch/orders/{order_id}/not-found")
async def batch_not_found(order_id: int, session: AsyncSession = Depends(get_session)):
    try:
        await reply(wb_batch.report_not_found(session, order_id))
    except ValueError as error:
        raise HTTPException(409, str(error)) from None
    return {"status": "cancel"}


@router.post("/batch/orders/{order_id}/confirm")
async def batch_confirm(order_id: int, session: AsyncSession = Depends(get_session)):
    try:
        await reply(wb_batch.retry_confirm(session, order_id))
    except ValueError as error:
        raise HTTPException(409, str(error)) from None
    return {"status": "assembled"}


@router.post("/offers/load")
async def load_offers(session: AsyncSession = Depends(get_session)):
    return await reply(wb_stock.load_offers(session))


@router.get("/offers")
async def offers(
    q: str | None = Query(None, max_length=100),
    unlinked: bool = False,
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=200),
    session: AsyncSession = Depends(get_session),
):
    row, _ = await connected(session)
    linked = exists().where(
        OzonOfferLink.account_id == wb_orders.account(row),
        OzonOfferLink.offer_id == WbOffer.article,
    )
    statement = select(WbOffer, WbCard.name, WbCard.image).outerjoin(
        WbCard, WbCard.nm_id == WbOffer.nm_id
    )
    if q and q.strip():
        pattern = f"%{q.strip()}%"
        statement = statement.where(
            or_(WbOffer.article.ilike(pattern), WbCard.name.ilike(pattern))
        )
    if unlinked:
        statement = statement.where(~linked)
    total = await session.scalar(select(func.count()).select_from(statement.subquery()))
    rows = (await session.execute(
        statement.order_by(WbOffer.article, WbOffer.chrt_id)
        .limit(page_size).offset((page - 1) * page_size)
    )).all()
    links = await wb_stock.links_of(session, row, [offer.article for offer, _, _ in rows])
    parts = {
        part.id: f"{part.brand.name} {part.oem_number}" for part in (await session.scalars(
            select(AutoPart).options(selectinload(AutoPart.brand))
            .where(AutoPart.id.in_(links.values()))
        )).all()
    }
    calculator = await StockCalculator.create(session, row)
    items = []
    for offer, name, image in rows:
        part_id = links.get(offer.article)
        price = await our_price(session, row, part_id) if part_id else None
        items.append({
            "chrt_id": str(offer.chrt_id),
            "nm_id": offer.nm_id,
            "article": offer.article,
            "size": offer.size,
            "name": name,
            "image": image,
            "part": parts.get(part_id),
            "stock": await calculator.stock(part_id) if part_id else None,
            "sent_stock": offer.sent_stock,
            "our_price": float(price) if price is not None else None,
            "price": float(offer.price) if offer.price is not None else None,
            "discount": offer.discount,
            "error": offer.error,
        })
    return {"total": total, "items": items, "warning": calculator.problem}


@router.get("/stock-sources")
async def stock_sources(session: AsyncSession = Depends(get_session)):
    rows = (await session.execute(
        select(ProviderPriceListConfig.id, ProviderPriceListConfig.name_price, Provider.name)
        .join(Provider, Provider.id == ProviderPriceListConfig.provider_id)
        .where(ProviderPriceListConfig.is_active.is_(True))
        .order_by(Provider.name, ProviderPriceListConfig.name_price)
    )).all()
    return [{"id": key, "name": label, "provider": name} for key, label, name in rows]


@router.get("/stock-warehouses")
async def stock_warehouses(session: AsyncSession = Depends(get_session)):
    _, key = await connected(session)
    return [
        {"id": item["id"], "name": item.get("name")}
        for item in await reply(wb_market.seller_warehouses(key))
    ]


class StockSettings(BaseModel):
    warehouse_id: int = Field(gt=0)
    mode: Literal["pricelist", "warehouse"]
    config_id: int | None = Field(default=None, gt=0)
    auto: bool = False


@router.put("/stock-settings")
async def save_stock_settings(data: StockSettings, session: AsyncSession = Depends(get_session)):
    row, _ = await connected(session)
    config_id = data.config_id if data.mode == "pricelist" else None
    if data.mode == "pricelist" and (
        config_id is None or not await session.get(ProviderPriceListConfig, config_id)
    ):
        raise HTTPException(422, "Выберите прайс, из которого брать остатки")
    before = (row.stock_warehouse_id, row.stock_mode, row.stock_config_id)
    if before != (data.warehouse_id, data.mode, config_id):
        # другой склад или источник — все остатки надо передать заново
        await wb_stock.reset_sent(session)
    row.stock_warehouse_id, row.stock_mode = data.warehouse_id, data.mode
    row.stock_config_id, row.auto_stock = config_id, data.auto
    await session.commit()
    return data


@router.post("/stocks/send")
async def send_stocks(session: AsyncSession = Depends(get_session)):
    return await reply(wb_stock.publish_stocks(session))


class Price(BaseModel):
    nm_id: int = Field(gt=0)
    price: int = Field(gt=0, le=10_000_000)


class Prices(BaseModel):
    items: list[Price] = Field(min_length=1, max_length=1000)


@router.post("/prices")
async def send_prices(data: Prices, session: AsyncSession = Depends(get_session)):
    try:
        return await reply(wb_stock.publish_prices(
            session, {item.nm_id: item.price for item in data.items},
        ))
    except ValueError as error:
        raise HTTPException(409, str(error)) from None


@router.get("/prices/status/{task_id}")
async def price_status(task_id: int, session: AsyncSession = Depends(get_session)):
    _, key = await connected(session)
    data = await reply(wb_market.price_task(key, task_id))
    return {
        "status": data.get("status"),
        "total": data.get("overAllGoodsNumber"),
        "accepted": data.get("successGoodsNumber"),
    }


@router.get("/returns")
async def returns(archive: bool = False, session: AsyncSession = Depends(get_session)):
    _, key = await connected(session)
    return [{
        "id": item.get("id"),
        "created_at": item.get("dt"),
        "name": item.get("imt_name"),
        "nm_id": item.get("nm_id"),
        "price": item.get("price"),
        "comment": item.get("user_comment"),
        "answer": item.get("wb_comment"),
        "status": item.get("status"),
        "photos": item.get("photos") or [],
        "actions": item.get("actions") or [],
    } for item in await reply(wb_market.claims(key, archive))]


class ClaimAnswer(BaseModel):
    id: str = Field(min_length=1, max_length=64)
    action: str = Field(min_length=1, max_length=40)
    comment: str | None = Field(None, max_length=1000)


@router.post("/returns/answer")
async def answer_return(data: ClaimAnswer, session: AsyncSession = Depends(get_session)):
    _, key = await connected(session)
    if data.action == "rejectcustom" and len((data.comment or "").strip()) < 10:
        raise HTTPException(422, "Напишите причину отказа, не короче 10 символов")
    await reply(wb_market.answer_claim(key, data.id, data.action, data.comment))
    return {"done": True}


@router.get("/reviews")
async def reviews(
    kind: Literal["feedbacks", "questions"] = "feedbacks",
    answered: bool = False,
    session: AsyncSession = Depends(get_session),
):
    _, key = await connected(session)
    return [{
        "id": item.get("id"),
        "created_at": item.get("createdDate"),
        "rating": item.get("productValuation"),
        "text": "\n".join(filter(None, [
            item.get("text"),
            item.get("pros") and f"Плюсы: {item['pros']}",
            item.get("cons") and f"Минусы: {item['cons']}",
        ])),
        "article": (item.get("productDetails") or {}).get("supplierArticle"),
        "name": (item.get("productDetails") or {}).get("productName"),
        "answer": (item.get("answer") or {}).get("text"),
    } for item in await reply(wb_market.reviews(key, kind, answered))]


class ReviewAnswer(BaseModel):
    kind: Literal["feedbacks", "questions"]
    id: str = Field(min_length=1, max_length=64)
    text: str = Field(min_length=2, max_length=5000)


@router.post("/reviews/answer")
async def answer_review(data: ReviewAnswer, session: AsyncSession = Depends(get_session)):
    _, key = await connected(session)
    send = (wb_market.answer_feedback if data.kind == "feedbacks"
            else wb_market.answer_question)
    await reply(send(key, data.id, data.text.strip()))
    return {"done": True}


@router.get("/balance")
async def balance(session: AsyncSession = Depends(get_session)):
    _, key = await connected(session)
    data = await reply(wb_market.balance(key))
    return {"current": data.get("current"), "for_withdraw": data.get("for_withdraw")}


@router.get("/money")
async def money(date_from: date, date_to: date, session: AsyncSession = Depends(get_session)):
    _, key = await connected(session)
    if not timedelta(0) <= date_to - date_from <= timedelta(days=92):
        raise HTTPException(422, "Выберите период не больше трёх месяцев")
    rows = await reply(wb_market.sales_report(key, str(date_from), str(date_to)))
    return wb_money.summarize(rows)

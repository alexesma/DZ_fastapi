"""Страницы «Wildberries» и «Сборка WB»: подключение, заказы, стикеры и поставки."""

from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.api.deps import get_current_user, require_admin
from dz_fastapi.core.db import get_session
from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.inventory import Warehouse
from dz_fastapi.models.ozon import OzonOfferLink
from dz_fastapi.models.partner import Customer
from dz_fastapi.models.user import User
from dz_fastapi.models.wb import WbCard, WbOrder, WbSettings
from dz_fastapi.services import wb_batch, wb_market, wb_orders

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

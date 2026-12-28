"""Страница «ZZap»: ключ, розничные заказы и их статусы."""

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.api.deps import require_admin
from dz_fastapi.core.db import get_session
from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.inventory import Warehouse
from dz_fastapi.models.ozon import OzonOfferLink
from dz_fastapi.models.partner import TYPE_PRICES, Customer
from dz_fastapi.models.zzap import ZzapOrder, ZzapSettings
from dz_fastapi.services import zzap

router = APIRouter(prefix="/zzap", tags=["zzap"], dependencies=[Depends(require_admin)])

RETAIL_TYPES = (TYPE_PRICES.RETAIL, TYPE_PRICES.CASH)


async def reply(request):
    try:
        return await request
    except zzap.ZzapError as error:
        raise HTTPException(502, str(error)) from None


async def connected(session) -> tuple[ZzapSettings, str]:
    row = await zzap.get_settings(session)
    key = zzap.load_key(row)
    if not key:
        raise HTTPException(409, "Сначала сохраните ключ ZZap")
    return row, key


@router.get("/status")
async def status(session: AsyncSession = Depends(get_session)):
    row = await zzap.get_settings(session)
    key = zzap.load_key(row)
    customers = (await session.execute(
        select(Customer.id, Customer.name).where(Customer.type_prices.in_(RETAIL_TYPES))
        .order_by(Customer.name)
    )).all()
    return {
        "configured": bool(key),
        # сам ключ в браузер не отдаётся
        "tail": key[-4:] if len(key) > 8 else "",
        "customer_id": row.customer_id if row else None,
        "warehouse_id": row.warehouse_id if row else None,
        "synced_at": row.synced_at if row else None,
        "sync_error": row.sync_error if row else None,
        "retail_customers": [{"id": key_, "name": name} for key_, name in customers],
    }


class Key(BaseModel):
    key: str = Field(min_length=10, max_length=1200)


@router.put("/key")
async def save_key(data: Key, session: AsyncSession = Depends(get_session)):
    """Сохраняет только ключ, который ZZap принял."""
    key = data.key.strip()
    await reply(zzap.statuses(key))
    row = await zzap.get_settings(session)
    if row is None:
        row = ZzapSettings()
        session.add(row)
    row.secret = zzap.encrypt_key(key)
    await session.commit()
    return {"saved": True}


class Settings(BaseModel):
    customer_id: int = Field(gt=0)
    warehouse_id: int = Field(gt=0)


@router.put("/settings")
async def save_settings(data: Settings, session: AsyncSession = Depends(get_session)):
    row, _ = await connected(session)
    customer = await session.get(Customer, data.customer_id)
    if not customer:
        raise HTTPException(404, "Контрагент не найден")
    if customer.type_prices not in RETAIL_TYPES:
        raise HTTPException(422, "Заказы ZZap розничные: выберите розничного контрагента")
    if not await session.get(Warehouse, data.warehouse_id):
        raise HTTPException(404, "Склад не найден")
    row.customer_id, row.warehouse_id = data.customer_id, data.warehouse_id
    await session.commit()
    return data


@router.post("/sync")
async def sync(
    days: int = Query(14, ge=1, le=90), session: AsyncSession = Depends(get_session)
):
    return await reply(zzap.sync_orders(session, days))


@router.get("/statuses")
async def statuses(session: AsyncSession = Depends(get_session)):
    _, key = await connected(session)
    return [
        {"code": item.get("code_track"), "name": item.get("class_track")}
        for item in await reply(zzap.statuses(key))
    ]


@router.get("/orders")
async def orders(
    q: str | None = Query(None, max_length=100),
    page: int = Query(1, ge=1),
    session: AsyncSession = Depends(get_session),
):
    statement = select(ZzapOrder)
    if q and q.strip().isdigit() and len(q.strip()) >= 8:
        statement = statement.where(ZzapOrder.code_order == int(q))
    elif q and q.strip():
        statement = statement.where(ZzapOrder.partnumber.ilike(f"%{q.strip()}%"))
    total = await session.scalar(select(func.count()).select_from(statement.subquery()))
    rows = (await session.scalars(
        statement.order_by(ZzapOrder.code_order.desc()).limit(50).offset((page - 1) * 50)
    )).all()
    return {
        "total": total,
        "items": [{
            "code_order": str(row.code_order),
            "partnumber": row.partnumber,
            "brand": row.brand,
            "quantity": row.quantity,
            "price": float(row.price),
            "status": row.status_name,
            "code_track": row.code_track,
            "created_at": row.ordered_at,
            "client": row.payload.get("client_name"),
            "phone": row.payload.get("client_phone"),
            "comment": row.payload.get("comment"),
            "response": row.payload.get("response"),
            "customer_order_id": row.customer_order_id,
            "released": row.released,
            "error": row.error,
        } for row in rows],
    }


async def known_order(session, code_order: int) -> ZzapOrder:
    order = await session.scalar(select(ZzapOrder).where(ZzapOrder.code_order == code_order))
    if order is None:
        raise HTTPException(404, "Заказ не найден")
    return order


@router.post("/orders/{code_order}/take")
async def take(code_order: int, session: AsyncSession = Depends(get_session)):
    try:
        order_id = await zzap.take(session, code_order)
    except ValueError as error:
        await session.rollback()
        order = await known_order(session, code_order)
        order.error = str(error)[:500]
        await session.commit()
        raise HTTPException(409, str(error)) from None
    await session.commit()
    return {"customer_order_id": order_id}


@router.post("/orders/{code_order}/release")
async def release(code_order: int, session: AsyncSession = Depends(get_session)):
    """Не держать товар: складской заказ закроется в обычный срок."""
    order = await known_order(session, code_order)
    order.released = True
    await session.commit()
    return {"released": True}


class Status(BaseModel):
    code_track: int
    comment: str | None = Field(None, max_length=1000)


@router.post("/orders/{code_order}/status")
async def change_status(
    code_order: int, data: Status, session: AsyncSession = Depends(get_session)
):
    _, key = await connected(session)
    order = await known_order(session, code_order)
    names = {
        item.get("code_track"): item.get("class_track")
        for item in await reply(zzap.statuses(key))
    }
    if data.code_track not in names:
        raise HTTPException(422, "Такого статуса на ZZap нет")
    await reply(zzap.change_status(key, code_order, data.code_track, data.comment))
    order.code_track, order.status_name = data.code_track, names[data.code_track]
    await session.commit()
    return {"status": order.status_name}


class Link(BaseModel):
    autopart_id: int = Field(gt=0)


@router.put("/orders/{code_order}/offer")
async def link_offer(
    code_order: int, data: Link, session: AsyncSession = Depends(get_session)
):
    order = await known_order(session, code_order)
    if not await session.get(AutoPart, data.autopart_id):
        raise HTTPException(404, "Номенклатура не найдена")
    link = await session.scalar(select(OzonOfferLink).where(
        OzonOfferLink.account_id == zzap.ACCOUNT,
        OzonOfferLink.offer_id == zzap.offer_id(order),
    ))
    if link is None:
        link = OzonOfferLink(
            account_id=zzap.ACCOUNT, offer_id=zzap.offer_id(order), vat_rate=0,
            autopart_id=data.autopart_id,
        )
        session.add(link)
    link.autopart_id = data.autopart_id
    order.error = None
    await session.commit()
    return data

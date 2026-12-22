"""Страница «Яндекс Маркет»: подключение, заказы, ярлыки и отгрузки."""

from datetime import date

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import Response
from pydantic import BaseModel, Field
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.api.deps import require_admin
from dz_fastapi.core.db import get_session
from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.inventory import Warehouse
from dz_fastapi.models.ozon import OzonOfferLink
from dz_fastapi.models.partner import Customer, CustomerOrderItem, StockOrderItem
from dz_fastapi.models.yandex import YandexOrder, YandexSettings
from dz_fastapi.services import yandex_market, yandex_orders

router = APIRouter(prefix="/yandex", tags=["yandex"], dependencies=[Depends(require_admin)])


async def reply(request):
    try:
        return await request
    except yandex_market.YandexError as error:
        raise HTTPException(502, str(error)) from None


async def connected(session) -> tuple[YandexSettings, str]:
    row = await yandex_market.get_settings(session)
    key = yandex_market.load_key(row)
    if not key:
        raise HTTPException(409, "Сначала сохраните токен Яндекс Маркета")
    return row, key


@router.get("/status")
async def status(session: AsyncSession = Depends(get_session)):
    row = await yandex_market.get_settings(session)
    key = yandex_market.load_key(row)
    return {
        "configured": bool(key),
        # сам токен в браузер не отдаётся
        "tail": key[-4:] if len(key) > 8 else "",
        "business_id": row.business_id if row else None,
        "campaigns": row.campaigns if row else [],
        "customer_id": row.customer_id if row else None,
        "warehouse_id": row.warehouse_id if row else None,
        "synced_at": row.synced_at if row else None,
        "sync_error": row.sync_error if row else None,
    }


class Key(BaseModel):
    key: str = Field(min_length=10, max_length=300)


@router.put("/key")
async def save_key(data: Key, session: AsyncSession = Depends(get_session)):
    """Сохраняет только токен, который Маркет принял, и запоминает магазины."""
    key = data.key.strip()
    found = await reply(yandex_market.campaigns(key))
    if not found:
        raise HTTPException(422, "Токен принят, но магазинов по нему нет")
    row = await yandex_market.get_settings(session)
    if row is None:
        row = YandexSettings()
        session.add(row)
    row.secret = yandex_market.encrypt_key(key)
    row.business_id = found[0]["business"]["id"]
    row.campaigns = [
        {"id": item["id"], "name": item.get("domain"), "model": item.get("placementType")}
        for item in found if item["business"]["id"] == row.business_id
    ]
    await session.commit()
    return {"campaigns": row.campaigns}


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
    return await reply(yandex_orders.sync_orders(session, days))


@router.get("/orders")
async def orders(
    status_filter: str | None = Query(None, alias="status", max_length=32),
    model: str | None = Query(None, max_length=12),
    q: str | None = Query(None, max_length=100),
    page: int = Query(1, ge=1),
    session: AsyncSession = Depends(get_session),
):
    statement = select(YandexOrder)
    if status_filter:
        statement = statement.where(YandexOrder.status == status_filter)
    if model:
        statement = statement.where(YandexOrder.program_type == model)
    if q and q.strip().isdigit():
        statement = statement.where(YandexOrder.order_id == int(q))
    total = await session.scalar(select(func.count()).select_from(statement.subquery()))
    rows = (await session.scalars(
        statement.order_by(YandexOrder.order_id.desc()).limit(50).offset((page - 1) * 50)
    )).all()
    picked = dict()
    ids = [row.customer_order_id for row in rows if row.customer_order_id]
    for order_id, left in (await session.execute(
        select(
            CustomerOrderItem.order_id,
            func.sum(StockOrderItem.quantity - func.coalesce(StockOrderItem.picked_quantity, 0)),
        )
        .join(StockOrderItem, StockOrderItem.customer_order_item_id == CustomerOrderItem.id)
        .where(CustomerOrderItem.order_id.in_(ids))
        .group_by(CustomerOrderItem.order_id)
    )).all():
        picked[order_id] = left <= 0
    return {
        "total": total,
        "items": [{
            "order_id": row.order_id,
            "model": row.program_type,
            "status": row.status,
            "substatus": row.substatus,
            "created_at": row.payload.get("creationDate"),
            "shipment_date": ((row.payload.get("delivery") or {}).get("shipment") or {})
            .get("shipmentDate"),
            "test": bool(row.payload.get("fake")),
            "cancel_requested": bool(row.payload.get("cancelRequested")),
            "items": [{
                "offer_id": item.get("offerId"), "name": item.get("offerName"),
                "count": item.get("count"), "price": float(yandex_orders.unit_price(item)),
            } for item in row.payload.get("items") or []],
            "customer_order_id": row.customer_order_id,
            "picked": picked.get(row.customer_order_id, False),
            "error": row.error,
        } for row in rows],
    }


async def order_record(session, order_id: int) -> YandexOrder:
    record = await session.scalar(
        select(YandexOrder).where(YandexOrder.order_id == order_id).with_for_update()
    )
    if record is None:
        raise HTTPException(404, "Заказ не найден")
    return record


# действие -> (модели, откуда, новый статус, этап)
ACTIONS = {
    "ready": (("FBS", "EXPRESS"), ("PROCESSING",), "PROCESSING", "READY_TO_SHIP"),
    "delivery": (("DBS",), ("PROCESSING",), "DELIVERY", None),
    "pickup": (("DBS",), ("DELIVERY",), "PICKUP", None),
    "delivered": (("DBS",), ("DELIVERY", "PICKUP"), "DELIVERED", None),
    "cancel": (("FBS", "EXPRESS", "DBS"), ("PROCESSING",), "CANCELLED", "SHOP_FAILED"),
}


@router.post("/orders/{order_id}/{action}")
async def change_order(
    order_id: int, action: str, session: AsyncSession = Depends(get_session)
):
    if action not in ACTIONS:
        raise HTTPException(404, "Неизвестное действие")
    _, key = await connected(session)
    record = await order_record(session, order_id)
    models, sources, new_status, substatus = ACTIONS[action]
    if record.program_type not in models or record.status not in sources:
        raise HTTPException(409, "Это действие сейчас недоступно для заказа")
    if action == "ready":
        await reply(yandex_market.set_boxes(
            key, record.campaign_id, order_id, record.payload.get("items") or [],
        ))
    await reply(yandex_market.set_status(
        key, record.campaign_id, order_id, new_status, substatus,
    ))
    record.status, record.substatus = new_status, substatus
    await session.commit()
    return {"status": new_status, "substatus": substatus}


def pdf(content: bytes, name: str) -> Response:
    return Response(content, media_type="application/pdf", headers={
        "Content-Disposition": f'inline; filename="{name}.pdf"',
    })


@router.get("/orders/{order_id}/labels")
async def order_labels(order_id: int, session: AsyncSession = Depends(get_session)):
    _, key = await connected(session)
    record = await order_record(session, order_id)
    content = await reply(yandex_market.labels(key, record.campaign_id, order_id))
    return pdf(content, f"yandex-{order_id}")


@router.get("/shipments/{campaign_id}")
async def shipments(
    campaign_id: int, date_from: date, date_to: date,
    session: AsyncSession = Depends(get_session),
):
    _, key = await connected(session)
    return {"items": await reply(yandex_market.shipments(
        key, campaign_id, str(date_from), str(date_to),
    ))}


@router.post("/shipments/{campaign_id}/{shipment_id}/confirm")
async def confirm_shipment(
    campaign_id: int, shipment_id: int, session: AsyncSession = Depends(get_session)
):
    _, key = await connected(session)
    await reply(yandex_market.confirm_shipment(key, campaign_id, shipment_id))
    return {"confirmed": True}


@router.get("/shipments/{campaign_id}/{shipment_id}/act")
async def shipment_act(
    campaign_id: int, shipment_id: int, session: AsyncSession = Depends(get_session)
):
    _, key = await connected(session)
    content = await reply(yandex_market.shipment_act(key, campaign_id, shipment_id))
    return pdf(content, f"yandex-act-{shipment_id}")


class Link(BaseModel):
    offer_id: str = Field(min_length=1, max_length=255)
    autopart_id: int = Field(gt=0)


@router.put("/offers")
async def link_offer(data: Link, session: AsyncSession = Depends(get_session)):
    """Ручная привязка артикула Маркета к номенклатуре."""
    row, _ = await connected(session)
    if not await session.get(AutoPart, data.autopart_id):
        raise HTTPException(404, "Карточка не найдена")
    link = await session.scalar(select(OzonOfferLink).where(
        OzonOfferLink.account_id == yandex_orders.account(row),
        OzonOfferLink.offer_id == data.offer_id,
    ))
    if link is None:
        link = OzonOfferLink(
            account_id=yandex_orders.account(row), offer_id=data.offer_id,
            vat_rate=yandex_orders.DEFAULT_VAT,
        )
        session.add(link)
    link.autopart_id = data.autopart_id
    await session.commit()
    return data

"""Страница «Яндекс Маркет»: подключение, заказы, ярлыки и отгрузки."""

from datetime import date, timedelta
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import Response
from pydantic import BaseModel, Field
from sqlalchemy import delete, exists, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from dz_fastapi.api.deps import get_current_user, require_admin
from dz_fastapi.core.db import get_session
from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.inventory import Warehouse
from dz_fastapi.models.ozon import OzonOfferLink
from dz_fastapi.models.partner import (
    Customer,
    CustomerOrderItem,
    Provider,
    ProviderPriceListConfig,
    StockOrderItem,
)
from dz_fastapi.models.user import User
from dz_fastapi.models.yandex import YandexOffer, YandexOrder, YandexSettings
from dz_fastapi.services import (
    yandex_batch,
    yandex_market,
    yandex_money,
    yandex_orders,
    yandex_stock,
)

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
        "stock_mode": row.stock_mode if row else None,
        "stock_config_id": row.stock_config_id if row else None,
        "auto_stock": row.auto_stock if row else False,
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
    if row.business_id and row.business_id != found[0]["business"]["id"]:
        # другой кабинет: его товары загрузим заново, сами ничего не отправляем
        await session.execute(delete(YandexOffer))
        row.auto_stock, row.synced_at, row.sync_error = False, None, None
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
    if action == "ready" and record.customer_order_id:
        # та же проверка маркировки, что и в «Сборке Яндекс»
        try:
            await reply(yandex_batch.confirm_assembled(session, record))
        except ValueError as error:
            raise HTTPException(409, str(error)) from None
    else:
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
    offer = await session.scalar(
        select(YandexOffer).where(YandexOffer.offer_id == data.offer_id)
    )
    if offer:
        offer.sent_stock = None
    await session.commit()
    return data


@router.post("/offers/load")
async def load_offers(session: AsyncSession = Depends(get_session)):
    return await reply(yandex_stock.load_offers(session))


@router.get("/offers")
async def offers(
    q: str | None = Query(None, max_length=100),
    unlinked: bool = False,
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=500),
    session: AsyncSession = Depends(get_session),
):
    row, _ = await connected(session)
    linked = exists().where(
        OzonOfferLink.account_id == yandex_orders.account(row),
        OzonOfferLink.offer_id == YandexOffer.offer_id,
    )
    statement = select(YandexOffer).where(YandexOffer.archived.is_(False))
    if q and q.strip():
        pattern = f"%{q.strip()}%"
        statement = statement.where(
            or_(YandexOffer.offer_id.ilike(pattern), YandexOffer.name.ilike(pattern))
        )
    if unlinked:
        statement = statement.where(~linked)
    total = await session.scalar(select(func.count()).select_from(statement.subquery()))
    rows = (await session.scalars(
        statement.order_by(YandexOffer.offer_id)
        .limit(page_size).offset((page - 1) * page_size)
    )).all()
    links = await yandex_stock.links_of(session, row, [item.offer_id for item in rows])
    parts = {
        part.id: f"{part.brand.name} {part.oem_number}" for part in (await session.scalars(
            select(AutoPart).options(selectinload(AutoPart.brand))
            .where(AutoPart.id.in_(links.values()))
        )).all()
    }
    calculator = await yandex_stock.StockCalculator.create(session, row)
    waiting = await yandex_stock.waiting_orders(session)
    items = []
    for offer in rows:
        part_id = links.get(offer.offer_id)
        stock = await calculator.stock(part_id) if part_id else None
        price = await yandex_stock.our_price(session, row, part_id) if part_id else None
        items.append({
            "offer_id": offer.offer_id,
            "name": offer.name,
            "part": parts.get(part_id),
            "stock": None if stock is None else max(0, stock - waiting.get(offer.offer_id, 0)),
            "sent_stock": offer.sent_stock,
            "sent_at": offer.sent_at,
            "our_price": float(price) if price else None,
            "market_price": float(offer.market_price) if offer.market_price else None,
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


class StockSettings(BaseModel):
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
    if (row.stock_mode, row.stock_config_id) != (data.mode, config_id):
        # другой источник — все остатки надо передать заново
        await session.execute(update(YandexOffer).values(sent_stock=None))
    row.stock_mode, row.stock_config_id, row.auto_stock = data.mode, config_id, data.auto
    await session.commit()
    return data


@router.post("/stocks/send")
async def send_stocks(session: AsyncSession = Depends(get_session)):
    return await reply(yandex_stock.publish_stocks(session))


class Price(BaseModel):
    offer_id: str = Field(min_length=1, max_length=255)
    price: int = Field(gt=0, le=10_000_000)


class Prices(BaseModel):
    items: list[Price] = Field(min_length=1, max_length=500)


@router.post("/prices")
async def send_prices(data: Prices, session: AsyncSession = Depends(get_session)):
    try:
        return await reply(yandex_stock.publish_prices(
            session, {item.offer_id: item.price for item in data.items},
        ))
    except ValueError as error:
        raise HTTPException(409, str(error)) from None


def period(date_from: date, date_to: date) -> tuple[str, str]:
    if not timedelta(0) <= date_to - date_from <= timedelta(days=92):
        raise HTTPException(422, "Выберите период не больше трёх месяцев")
    return str(date_from), str(date_to)


@router.get("/money")
async def money(date_from: date, date_to: date, session: AsyncSession = Depends(get_session)):
    row, key = await connected(session)
    start, end = period(date_from, date_to)
    rows = []
    for shop in row.campaigns:
        found = await reply(yandex_market.order_stats(key, shop["id"], start, end))
        rows += [yandex_money.order_money(item) for item in found if not item.get("fake")]
    await yandex_money.add_costs(session, row, rows)
    return {"items": sorted(rows, key=lambda item: (item["date"] or "", item["order_id"]),
                            reverse=True)}


@router.get("/returns")
async def returns(date_from: date, date_to: date, session: AsyncSession = Depends(get_session)):
    row, key = await connected(session)
    start, end = period(date_from, date_to)
    items = []
    for shop in row.campaigns:
        for item in await reply(yandex_market.returns(key, shop["id"], start, end)):
            point = item.get("logisticPickupPoint") or {}
            address = point.get("address") or {}
            items.append({
                "id": item.get("id"),
                "order_id": item.get("orderId"),
                "type": item.get("returnType"),
                "created_at": item.get("creationDate"),
                "status": item.get("shipmentStatus"),
                "amount": (item.get("amount") or {}).get("value"),
                "point": ", ".join(filter(None, [
                    point.get("name"), address.get("city"), address.get("street"),
                    address.get("house"),
                ])),
                "pickup_till": item.get("pickupTillDate"),
                "items": [{"offer_id": line.get("shopSku"), "count": line.get("count")}
                          for line in item.get("items") or []],
            })
    return {"items": sorted(items, key=lambda item: item["created_at"] or "", reverse=True)}


class Report(BaseModel):
    kind: Literal[
        "united-netting", "united-marketplace-services", "united-orders", "united-returns",
        "goods-realization",
    ]
    date_from: date
    date_to: date


@router.post("/reports")
async def order_report(data: Report, session: AsyncSession = Depends(get_session)):
    row, key = await connected(session)
    start, end = period(data.date_from, data.date_to)
    if data.kind == "goods-realization":
        # отчёт о реализации Маркет даёт по магазину за календарный месяц
        shop = next(
            (item for item in row.campaigns if item.get("model") == "FBS"), row.campaigns[0]
        )
        body = {"campaignId": shop["id"], "year": data.date_from.year,
                "month": data.date_from.month}
    else:
        body = {"businessId": row.business_id, "dateFrom": start, "dateTo": end}
    return {"report_id": await reply(yandex_market.generate_report(key, data.kind, body))}


@router.get("/reports/{report_id}")
async def report_status(report_id: str, session: AsyncSession = Depends(get_session)):
    row, key = await connected(session)
    report = await reply(yandex_market.report_info(key, row.business_id, report_id))
    return {"status": report.get("status"), "file": report.get("file"),
            "substatus": report.get("subStatus")}


async def batch_action(request):
    try:
        return await reply(request)
    except ValueError as error:
        raise HTTPException(409, str(error)) from None


@router.get("/batch")
async def batch(session: AsyncSession = Depends(get_session)):
    return await yandex_batch.batch_list(session)


class Scan(BaseModel):
    code: str | None = Field(default=None, max_length=300)
    autopart_id: int | None = Field(default=None, gt=0)


@router.post("/batch/scan")
async def batch_scan(
    data: Scan, session: AsyncSession = Depends(get_session),
    user: User = Depends(get_current_user),
):
    if not (data.code or data.autopart_id):
        raise HTTPException(422, "Отсканируйте деталь")
    result = await batch_action(yandex_batch.batch_scan(
        session, user.id, code=data.code, autopart_id=data.autopart_id,
    ))
    await session.commit()
    return result


@router.post("/batch/print")
async def batch_print(
    session: AsyncSession = Depends(get_session), user: User = Depends(get_current_user),
):
    return await batch_action(yandex_batch.print_run(session, user.id))


@router.get("/batch/runs")
async def batch_runs(session: AsyncSession = Depends(get_session)):
    return await yandex_batch.list_runs(session)


@router.get("/batch/runs/{document_id}")
async def batch_run(document_id: int, session: AsyncSession = Depends(get_session)):
    return await yandex_batch.run_sheet(session, document_id)


@router.post("/batch/orders/{order_id}/not-found")
async def batch_not_found(order_id: int, session: AsyncSession = Depends(get_session)):
    await batch_action(yandex_batch.report_not_found(session, order_id))
    return {"cancelled": True}


@router.post("/batch/orders/{order_id}/confirm")
async def batch_confirm(order_id: int, session: AsyncSession = Depends(get_session)):
    try:
        await reply(yandex_batch.retry_confirm(session, order_id))
    except ValueError as error:
        raise HTTPException(409, str(error)) from None
    return {"status": "assembled"}

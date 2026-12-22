"""Вкладка «API сервисы»: поставщик TISS."""

import logging
import re

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.api.autopart import _effective_vat_rate, _enum_text
from dz_fastapi.api.deps import require_admin
from dz_fastapi.core.db import get_session
from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.partner import SUPPLIER_ORDER_STATUS, Provider
from dz_fastapi.models.user import User
from dz_fastapi.services import tiss
from dz_fastapi.services.customer_orders import create_manual_supplier_order

logger = logging.getLogger("dz_fastapi")
TISS_NAME = re.compile(r"tiss|тисс", re.IGNORECASE)

router = APIRouter(
    prefix="/services/tiss", tags=["services"], dependencies=[Depends(require_admin)],
)


async def reply(request):
    try:
        return await request
    except tiss.TissError as error:
        raise HTTPException(502, str(error)) from None


async def api_key(session: AsyncSession = Depends(get_session)) -> str:
    return await tiss.load_key(session) or ""


@router.get("/status")
async def status(session: AsyncSession = Depends(get_session), key: str = Depends(api_key)):
    row = await tiss.get_setting(session)
    provider = (
        await session.get(Provider, row.provider_id) if row and row.provider_id else None
    )
    return {
        "configured": bool(key),
        # сам ключ в браузер не отдаётся
        "tail": key[-4:] if len(key) > 8 else "",
        "contract_id": row.contract_id if row else None,
        "outlet_id": row.outlet_id if row else None,
        "phone": row.phone if row else None,
        "provider_id": provider.id if provider else None,
        "provider_name": provider.name if provider else None,
    }


class Settings(BaseModel):
    contract_id: str | None = Field(default=None, max_length=64)
    outlet_id: str | None = Field(default=None, max_length=64)
    phone: str | None = Field(default=None, max_length=30)
    provider_id: int | None = Field(default=None, gt=0)


@router.put("/settings")
async def save_settings(data: Settings, session: AsyncSession = Depends(get_session)):
    """Меняет только переданные поля."""
    row = await tiss.get_setting(session)
    if row is None:
        raise HTTPException(409, "Сначала сохраните ключ TISS")
    values = data.model_dump(exclude_unset=True)
    if values.get("provider_id") and not await session.get(Provider, values["provider_id"]):
        raise HTTPException(404, "Поставщик не найден")
    for name, value in values.items():
        setattr(row, name, value)
    await session.commit()
    return values


@router.get("/providers")
async def providers(session: AsyncSession = Depends(get_session)):
    """Наши поставщики; похожие на TISS предлагаются первыми."""
    rows = (await session.execute(
        select(Provider.id, Provider.name, Provider.legal_name, Provider.inn)
        .order_by(Provider.name)
    )).all()
    items = [{
        "id": row.id,
        "name": row.name,
        "legal_name": row.legal_name,
        "inn": row.inn,
        "suggested": bool(TISS_NAME.search(f"{row.name} {row.legal_name or ''}")),
    } for row in rows]
    return {"items": sorted(items, key=lambda item: not item["suggested"])}


@router.get("/search")
async def search(
    oem: str = Query(min_length=1, max_length=100),
    session: AsyncSession = Depends(get_session),
    key: str = Depends(api_key),
):
    """Для страницы поиска: без настроек TISS просто ничего не добавляет."""
    row = await tiss.get_setting(session)
    if not (key and row and row.contract_id and row.outlet_id) or len(oem.strip()) < 3:
        return {"items": []}
    provider = (
        await session.get(Provider, row.provider_id) if row.provider_id else None
    )
    items = await reply(tiss.search_rows(key, row.contract_id, row.outlet_id, oem.strip()))
    result = {
        "items": items,
        "provider_id": provider.id if provider else None,
        "provider_name": provider.name if provider else None,
    }
    if provider:
        # НДС и доставка считаются в таблице так же, как для прайсов поставщика.
        type_prices = _enum_text(provider.type_prices)
        result["provider_vat_rate"] = _effective_vat_rate(
            provider.vat_rate, provider.is_vat_payer or type_prices == "Wholesale",
        )
        result["provider_type_prices"] = type_prices
        result["provider_delivery_method"] = _enum_text(provider.default_delivery_method)
    return result


class ApiKey(BaseModel):
    api_key: str = Field(min_length=8, max_length=500)


@router.put("/key")
async def save_key(data: ApiKey, session: AsyncSession = Depends(get_session)):
    await reply(tiss.save_key(session, data.api_key.strip()))
    return {"configured": True}


@router.get("/references")
async def references(key: str = Depends(api_key)):
    return await reply(tiss.references(key))


@router.get("/products")
async def products(
    code: str = Query(min_length=3, max_length=100), key: str = Depends(api_key),
):
    return {"items": await reply(tiss.products(key, code.strip()))}


class OfferSearch(BaseModel):
    code: str = Field(min_length=1, max_length=100)
    brand: str = Field(min_length=1, max_length=200)
    contract_id: str
    outlet_id: str


@router.post("/offers")
async def offers(data: OfferSearch, key: str = Depends(api_key)):
    return await reply(tiss.offers(key, data.code, data.brand, data.contract_id, data.outlet_id))


class OrderLine(BaseModel):
    searchId: str
    offerId: str
    quantity: int = Field(ge=1)
    price: float = Field(gt=0)
    # для записи в наши заказы поставщикам, в TISS не передаётся
    oem: str = Field(min_length=1, max_length=120)
    brand: str = Field(min_length=1, max_length=120)
    name: str | None = Field(default=None, max_length=512)
    delivery_days: int | None = Field(default=None, ge=0)


class Order(BaseModel):
    contractId: str
    outletId: str
    phoneNumber: str = Field(min_length=5, max_length=30)
    comment: str = Field(default="", max_length=1000)
    items: list[OrderLine] = Field(min_length=1, max_length=200)


async def record_supplier_order(
    session, order: Order, user_id: int, request_id: str,
) -> str | None:
    """Записать принятый TISS заказ на привязанного поставщика.

    Возвращает предупреждение, если записать не получилось: заказ в TISS уже есть.
    """
    row = await tiss.get_setting(session)
    if row is None or not row.provider_id:
        return "Поставщик не привязан: в заказы поставщикам заказ не записан"
    try:
        supplier_order = await create_manual_supplier_order(
            session,
            provider_id=row.provider_id,
            items=[{
                "oem": line.oem, "brand": line.brand, "name": line.name,
                "quantity": line.quantity, "price": line.price,
                "min_delivery_day": line.delivery_days,
                "max_delivery_day": line.delivery_days,
            } for line in order.items],
            created_by_user_id=user_id,
        )
        # уже у поставщика: письмо отправлять не нужно
        supplier_order.status = SUPPLIER_ORDER_STATUS.SENT
        supplier_order.sent_at = now_moscow()
        supplier_order.external_request_id = request_id
        await session.commit()
    except Exception:
        logger.exception("TISS order accepted but not recorded")
        await session.rollback()
        return "Заказ в TISS создан, но в заказы поставщикам не записан"
    return None


@router.post("/orders")
async def create_order(
    order: Order,
    session: AsyncSession = Depends(get_session),
    user: User = Depends(require_admin),
    key: str = Depends(api_key),
):
    user_id = user.id
    body = {
        **order.model_dump(exclude={"items"}),
        "items": [
            line.model_dump(include={"searchId", "offerId", "quantity", "price"})
            for line in order.items
        ],
        # дороже, чем видели при заказе, не берём
        "excludeOnPriceIncrease": True,
    }
    result = await reply(tiss.create_order(key, body))
    logger.info("TISS order request %s created by user %s", result.get("id"), user_id)
    warning = await record_supplier_order(
        session, order, user_id, result.get("id"),
    )
    return {**result, "warning": warning}


@router.get("/orders")
async def orders(days: int = Query(30, ge=1, le=90), key: str = Depends(api_key)):
    return {"items": await reply(tiss.orders(key, days))}

"""Вкладка «API сервисы»: поставщики Froza, All4car, Forum-Auto и Ivers."""

from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.api.autopart import _effective_vat_rate, _enum_text
from dz_fastapi.api.deps import require_admin
from dz_fastapi.core.db import get_session
from dz_fastapi.models.partner import Provider
from dz_fastapi.services import supplier_api
from dz_fastapi.services.supplier_soap import SupplierApiError

router = APIRouter(
    prefix="/services/suppliers", tags=["services"], dependencies=[Depends(require_admin)],
)
Service = Literal["froza", "all4car", "forum_auto", "ivers"]


async def reply(request):
    try:
        return await request
    except SupplierApiError as error:
        raise HTTPException(502, str(error)) from None


@router.get("/{service}/status")
async def status(service: Service, session: AsyncSession = Depends(get_session)):
    row = await supplier_api.get_setting(session, service)
    creds = await supplier_api.load_credentials(session, service)
    provider = (
        await session.get(Provider, row.provider_id) if row and row.provider_id else None
    )
    return {
        "configured": bool(creds),
        # пароль и код доступа в браузер не отдаются
        "login": creds["login"] if creds else "",
        "provider_id": provider.id if provider else None,
        "provider_name": provider.name if provider else None,
    }


class Credentials(BaseModel):
    login: str = Field(min_length=1, max_length=100)
    password: str = Field(min_length=1, max_length=200)


@router.put("/{service}/credentials")
async def save_credentials(
    service: Service, data: Credentials, session: AsyncSession = Depends(get_session),
):
    await reply(supplier_api.save_credentials(
        session, service, data.login.strip(), data.password.strip(),
    ))
    return {"configured": True}


class Settings(BaseModel):
    provider_id: int | None = Field(gt=0)


@router.put("/{service}/settings")
async def save_settings(
    service: Service, data: Settings, session: AsyncSession = Depends(get_session),
):
    row = await supplier_api.get_setting(session, service)
    if row is None:
        raise HTTPException(409, "Сначала сохраните доступы")
    if data.provider_id and not await session.get(Provider, data.provider_id):
        raise HTTPException(404, "Поставщик не найден")
    row.provider_id = data.provider_id
    await session.commit()
    return data


async def credentials(service: Service, session) -> dict:
    creds = await supplier_api.load_credentials(session, service)
    if not creds:
        raise HTTPException(409, "Сначала сохраните доступы")
    return creds


@router.get("/{service}/search")
async def search(
    service: Service,
    oem: str = Query(min_length=1, max_length=100),
    session: AsyncSession = Depends(get_session),
):
    """Для страницы поиска: без доступов сервис просто ничего не добавляет."""
    creds = await supplier_api.load_credentials(session, service)
    if not creds or len(oem.strip()) < 3:
        return {"items": []}
    row = await supplier_api.get_setting(session, service)
    provider = (
        await session.get(Provider, row.provider_id) if row.provider_id else None
    )
    items = await reply(supplier_api.CLIENTS[service].search_rows(creds, oem.strip()))
    result = {
        "items": [{key: value for key, value in item.items() if key != "ref"} for item in items],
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


@router.get("/{service}/orders")
async def orders(
    service: Service,
    days: int = Query(30, ge=1, le=90),
    session: AsyncSession = Depends(get_session),
):
    creds = await credentials(service, session)
    return {"items": await reply(supplier_api.CLIENTS[service].orders(creds, days))}


@router.get("/providers")
async def providers(session: AsyncSession = Depends(get_session)):
    rows = (await session.execute(
        select(Provider.id, Provider.name, Provider.legal_name, Provider.inn)
        .order_by(Provider.name)
    )).all()
    return {"items": [
        {"id": row.id, "name": row.name, "legal_name": row.legal_name, "inn": row.inn}
        for row in rows
    ]}

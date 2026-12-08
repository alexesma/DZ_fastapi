"""Authenticated Emex operator workspace with a fixed upstream operation list."""

import os
from datetime import date
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Response
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.api.deps import require_admin
from dz_fastapi.core.db import get_session
from dz_fastapi.models.partner import (
    Customer,
    CustomerOrder,
    CustomerPriceList,
    CustomerPriceListConfig,
)
from dz_fastapi.services.emex import (
    EmexError,
    _code_path,
    emex_client,
    pending_price_filter,
    request,
)
from dz_fastapi.services.emex_invoices import invoice_from_shipment
from dz_fastapi.services.emex_orders import SOURCE, import_orders, order_payload, respond_orders

router = APIRouter(prefix="/emex", tags=["emex"], dependencies=[Depends(require_admin)])

# name -> method, fixed endpoint, requires a JSON body, returns PDF
OPERATIONS = {
    "brands": ("GET", "/references/makes", False, False),
    "prices": ("GET", "/pricelists", False, False),
    "price": ("GET", "/pricelists/{code}", False, False),
    "price_create": ("POST", "/pricelists", True, False),
    "price_edit": ("PATCH", "/pricelists/{code}", True, False),
    "price_schedule": ("PUT", "/pricelists/{code}/delivery-preferences", True, False),
    "price_replace": ("POST", "/pricelists/{code}/replace", False, False),
    "price_update": ("POST", "/pricelists/{code}/update", False, False),
    "price_part": ("POST", "/pricelists/{code}/sessions/{upload}/parts", True, False),
    "price_start": ("POST", "/pricelists/{code}/sessions/{upload}/start", False, False),
    "price_status": ("GET", "/pricelists/{code}/sessions/{upload}", False, False),
    "price_errors": ("GET", "/pricelists/{code}/sessions/{upload}/errors/rows", False, False),
    "orders": ("GET", "/orders", False, False),
    "invoices": ("GET", "/invoices", False, False),
    "invoice_create": ("POST", "/invoices/create", True, False),
    "invoice": ("GET", "/invoices/{record}", False, False),
    "invoice_details": ("GET", "/invoices/{record}/details", False, False),
    "invoice_delete": ("DELETE", "/invoices/{record}", False, False),
    "deliveries": ("GET", "/supplier-deliveries/active", False, False),
    "delivery_history": ("GET", "/supplier-deliveries/history", False, False),
    "delivery_create": ("POST", "/supplier-deliveries", True, False),
    "delivery_invoices": ("GET", "/supplier-deliveries/{record}/invoices", False, False),
    "delivery_delete": ("DELETE", "/supplier-deliveries/{record}", False, False),
    "delivery_qr": ("GET", "/supplier-deliveries/{record}/qr", False, True),
    "stickers": ("GET", "/invoices/{record}/stickers", False, False),
    "stickers_edit": ("PUT", "/invoices/{record}/stickers", True, False),
    "stickers_print": ("POST", "/invoices/{record}/stickers/print", True, True),
    "stickers_complete": ("POST", "/invoices/{record}/stickers/complete", False, False),
}


class OrderDates(BaseModel):
    date_from: date
    date_to: date
    status: list[str] | None = Field(default=None, max_length=12)


class ResponseItem(BaseModel):
    order_id: int = Field(gt=0)
    quantity: int = Field(ge=0, strict=True)


class OrderResponseInput(BaseModel):
    items: list[ResponseItem] = Field(min_length=1, max_length=100)


class OperationInput(BaseModel):
    price_list_code: str | None = Field(default=None, max_length=4)
    record_id: int | None = Field(default=None, gt=0)
    session_id: UUID | None = None
    params: dict[str, str | int | bool | list[str]] = Field(default_factory=dict, max_length=20)
    body: dict[str, Any] | None = None


def _emex_exception(exc):
    status = 400 if exc.status is None else 502
    return HTTPException(status, detail={
        "message": str(exc), "upstream_status": exc.status, "result": exc.payload,
    })


@router.get("/configs")
async def configs(session: AsyncSession = Depends(get_session)):
    rows = (await session.execute(
        select(CustomerPriceListConfig.id, CustomerPriceListConfig.name,
               CustomerPriceListConfig.emex_price_list_code, Customer.name)
        .join(Customer, Customer.id == CustomerPriceListConfig.customer_id)
        .order_by(Customer.name, CustomerPriceListConfig.id)
    )).all()
    return [
        {"id": row[0], "name": row[1], "code": row[2], "customer": row[3]}
        for row in rows if row[2] or os.environ.get(f"EMEX_API_TOKEN_{row[0]}")
    ]


@router.get("/{config_id}/orders")
async def orders(config_id: int, limit: int = 100, offset: int = 0,
                 session: AsyncSession = Depends(get_session)):
    rows = (await session.scalars(select(CustomerOrder).where(
        CustomerOrder.external_source == SOURCE,
        CustomerOrder.deleted_at.is_(None),
        CustomerOrder.external_payload["config_id"].as_integer() == config_id,
    ).order_by(CustomerOrder.received_at.desc(), CustomerOrder.id.desc())
        .offset(max(0, offset)).limit(max(1, min(200, limit))))).all()
    return [order_payload(row) for row in rows]


@router.post("/{config_id}/orders/import")
async def import_from_emex(config_id: int, body: OrderDates,
                           session: AsyncSession = Depends(get_session)):
    if not 0 <= (body.date_to - body.date_from).days <= 31:
        raise HTTPException(422, "Выберите период не более 32 дней")
    try:
        return await import_orders(session, config_id, body.date_from, body.date_to, body.status)
    except EmexError as exc:
        await session.rollback()
        raise _emex_exception(exc) from exc


@router.post("/{config_id}/orders/respond")
async def send_responses(config_id: int, body: OrderResponseInput,
                         session: AsyncSession = Depends(get_session)):
    quantities = {row.order_id: row.quantity for row in body.items}
    if len(quantities) != len(body.items):
        raise HTTPException(422, "В ответе повторяются заказы")
    try:
        return await respond_orders(session, config_id, quantities)
    except EmexError as exc:
        await session.rollback()
        raise _emex_exception(exc) from exc


@router.get("/{config_id}/invoices/from-shipment/{shipment_id}")
async def invoice_preview(config_id: int, shipment_id: int,
                          session: AsyncSession = Depends(get_session)):
    config = await session.get(CustomerPriceListConfig, config_id)
    if config is None or not config.emex_price_list_code:
        raise HTTPException(404, "Настройка Emex не найдена")
    try:
        return await invoice_from_shipment(session, config, shipment_id)
    except EmexError as exc:
        raise _emex_exception(exc) from exc


@router.get("/{config_id}/publications")
async def publications(config_id: int, session: AsyncSession = Depends(get_session)):
    rows = (await session.execute(select(
        CustomerPriceList.id, CustomerPriceList.generated_at,
        CustomerPriceList.send_error, CustomerPriceList.generation_summary["emex"],
    ).where(
        CustomerPriceList.customer_config_id == config_id,
        CustomerPriceList.generation_summary["emex"]["session_id"].as_string().is_not(None),
    ).order_by(CustomerPriceList.id.desc()).limit(30))).all()
    result = []
    for row in rows:
        meta = row[3]
        rejected = int(meta.get("rejectedRows") or 0)
        unknown = int(meta.get("unknownBrandsCount") or 0)
        warning = None
        if meta.get("status") == "completed" and (rejected or unknown):
            warning = (
                f"Принято с предупреждением: отклонено строк {rejected}, "
                f"неизвестных брендов {unknown}"
            )
        result.append({
            "id": row[0], "generated_at": row[1], "error": row[2], "warning": warning, **meta,
        })
    return result


@router.post("/{config_id}/operations/{operation}")
async def operator_action(config_id: int, operation: str, body: OperationInput,
                          session: AsyncSession = Depends(get_session)):
    if operation not in OPERATIONS:
        raise HTTPException(404, "Операция Emex не найдена")
    method, template, needs_body, pdf = OPERATIONS[operation]
    config = await session.get(
        CustomerPriceListConfig, config_id, with_for_update=method != "GET" and not pdf,
    )
    if not config:
        raise HTTPException(404, "Операция или настройка Emex не найдена")
    if operation.startswith("price_") and method != "GET":
        pending = await session.scalar(select(CustomerPriceList.id).where(
            CustomerPriceList.customer_config_id == config_id, pending_price_filter(),
        ).limit(1))
        if pending or config.generation_lock_token:
            raise HTTPException(409, "Дождитесь окончания загрузки прайса Emex")
    if needs_body != (body.body is not None):
        raise HTTPException(422, "Проверьте тело запроса для операции")
    if "{record}" in template and body.record_id is None:
        raise HTTPException(422, "Введите идентификатор документа или поставки")
    if "{upload}" in template and body.session_id is None:
        raise HTTPException(422, "Введите идентификатор сессии загрузки")
    try:
        code = (body.price_list_code or config.emex_price_list_code or "").upper()
        if "{code}" in template:
            _code_path(code)
        if method != "GET" and "{code}" in template and code != config.emex_price_list_code:
            raise EmexError("Настройте этот код в конфигурации перед изменением прайса")
        path = template.format(code=code, record=body.record_id, upload=body.session_id)
        async with emex_client(config_id) as client:
            result = await request(
                client, method, path, params=body.params, payload=body.body, pdf=pdf,
            )
    except EmexError as exc:
        raise _emex_exception(exc) from exc
    if pdf:
        return Response(result, media_type="application/pdf")
    return result

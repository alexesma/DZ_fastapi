"""Обмен с 1С.

`/1c/exchange` — стандартный протокол «Обмен с сайтом» (его штатно
понимает 1С:УТ/УНФ): 1С сама ходит по расписанию и забирает проведённые
отгрузки как документы CommerceML. Авторизация — логин/пароль из env
(ONE_C_EXCHANGE_LOGIN / ONE_C_EXCHANGE_PASSWORD) + подписанная cookie.

Остальные эндпоинты — ручные выгрузки для бухгалтерии (Excel/XML) и
управление очередью, доступны только админам.
"""

import asyncio
import base64
import hashlib
import hmac
import logging
import os
import time
from datetime import date
from decimal import Decimal
from typing import Literal, Optional
from urllib.parse import quote

from fastapi import APIRouter, Depends, File, HTTPException, Query, Request, UploadFile, status
from fastapi.responses import HTMLResponse, PlainTextResponse, Response
from pydantic import BaseModel, Field
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from dz_fastapi.api.deps import get_current_user, require_admin
from dz_fastapi.api.one_c_odata_bridge import router as odata_bridge_router
from dz_fastapi.core.config import settings
from dz_fastapi.core.db import get_session
from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.diadoc import DiadocIncomingDocument, DiadocOutgoingDocument
from dz_fastapi.models.inventory import ShipmentDocument
from dz_fastapi.models.one_c import (
    OneCEnterpriseConfig,
    OneCExchangeBatch,
    OneCExchangeBatchItem,
    OneCExchangeEvent,
    OneCExchangeEventStatus,
)
from dz_fastapi.models.partner import SupplierReceipt
from dz_fastapi.models.settings import CompanyProfile
from dz_fastapi.models.user import User
from dz_fastapi.schemas.one_c import (
    ONE_C_OUTBOX_CONTRACT_VERSION,
    OneCBatchAckRequest,
    OneCOutboxEnvelope,
    OneCOutboxPingResponse,
)
from dz_fastapi.services.diadoc_shipment_posting import is_exchangeable_shipment
from dz_fastapi.services.one_c_document_map import build_document_map, event_stage
from dz_fastapi.services.one_c_enterprise_data import (
    get_exchange_status as get_enterprise_data_status,
)
from dz_fastapi.services.one_c_enterprise_data import (
    process_exchange_directory,
    read_incoming_archive,
    regenerate_outgoing_message,
    send_body_message,
)
from dz_fastapi.services.one_c_enterprise_data_export import (
    event_body_objects,
    preview_outbox_event,
)
from dz_fastapi.services.one_c_enterprise_dispatch import (
    backfill_history_step,
    config_data,
    current_event_payload,
    dispatch_next,
    event_company_id,
    history_audit,
    lock_enterprise_dispatch,
    mapping_report,
    pending_mapping_reports,
    quarantine_history_problems,
    recheck_enterprise_preparation_errors,
    reconcile_transport,
    set_config,
)
from dz_fastapi.services.one_c_exchange import (
    build_commerceml_sale_xml,
    build_commerceml_sale_xml_from_snapshots,
    build_counterparties_xlsx,
    build_nomenclature_xlsx,
    build_receipts_xlsx,
    build_shipments_xlsx,
    get_one_c_exchange_status,
    get_sales_history_summary,
    import_sales_history_xlsx,
    list_shipments_for_1c,
    reset_shipments_sync_status,
)
from dz_fastapi.services.one_c_exchange_cadence import exchange_cadence
from dz_fastapi.services.one_c_invoice_print import render_invoice
from dz_fastapi.services.one_c_invoices import invoice_for, request_invoice
from dz_fastapi.services.one_c_invoices import serialize as serialize_invoice
from dz_fastapi.services.one_c_mapping_check import (
    check_payload,
    check_purchase_cost,
    format_errors,
)
from dz_fastapi.services.one_c_odata_reconcile import (
    expected_from_objects,
    resolve_payload_catalogs,
)
from dz_fastapi.services.one_c_operator_queue import IssueKind, list_operator_issues
from dz_fastapi.services.one_c_outbox import (
    CHANNEL_COMMERCEML,
    CHANNEL_JSON,
    ENTITY_PRODUCTION_WAVE,
    ENTITY_RECEIPT,
    ENTITY_SHIPMENT,
    ENTITY_SHIPMENT_CORRECTION,
    ENTITY_STOCK_DOCUMENT,
    EVENT_POSTED,
    acknowledge_delivery_batch,
    acknowledge_latest_batch,
    backfill_pending_shipment_events,
    enqueue_receipt_event,
    get_one_c_outbox_status,
    get_or_create_delivery_batch,
    latest_exchange_event,
    retry_one_c_event,
    serialize_one_c_batch,
    serialize_one_c_event,
)
from dz_fastapi.services.one_c_production_dependencies import production_wait_reason
from dz_fastapi.services.one_c_shipment_chain import duplicate_chains, shipment_chain

logger = logging.getLogger("dz_fastapi")

router = APIRouter(prefix="/1c", tags=["1c"])
router.include_router(odata_bridge_router)

ONE_C_COOKIE_NAME = "dz1c"
ONE_C_COOKIE_TTL_SECONDS = 24 * 3600
XLSX_MEDIA_TYPE = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"


class EnterpriseAutoSettingsUpdate(BaseModel):
    enabled: bool
    send_receipts: bool = True
    send_shipments: bool = False
    send_customer_orders: bool = False
    send_supplier_orders: bool = False
    send_returns: bool = False
    send_stock_documents: bool = False
    include_history: bool = False
    activation_mode: Literal["new", "resume", "history"] | None = None
    batch_size: int | None = Field(default=None, ge=1, le=50)


class EnterpriseEventExclusion(BaseModel):
    reason: str = Field(min_length=3, max_length=1000)


def _one_c_credentials() -> tuple[str, str]:
    login = str(os.getenv("ONE_C_EXCHANGE_LOGIN") or "").strip()
    password = str(os.getenv("ONE_C_EXCHANGE_PASSWORD") or "").strip()
    return login, password


def _sign_cookie_value(payload: str) -> str:
    digest = hmac.new(
        settings.jwt_secret.encode("utf-8"),
        payload.encode("utf-8"),
        hashlib.sha256,
    ).digest()
    return base64.urlsafe_b64encode(digest).decode("ascii").rstrip("=")


def _build_session_cookie() -> str:
    timestamp = str(int(time.time()))
    return f"{timestamp}.{_sign_cookie_value(timestamp)}"


def _cookie_is_valid(value: str) -> bool:
    try:
        timestamp_str, signature = str(value or "").split(".", 1)
    except ValueError:
        return False
    if not hmac.compare_digest(signature, _sign_cookie_value(timestamp_str)):
        return False
    try:
        timestamp = int(timestamp_str)
    except ValueError:
        return False
    return time.time() - timestamp <= ONE_C_COOKIE_TTL_SECONDS


def _basic_auth_is_valid(request: Request) -> bool:
    login, password = _one_c_credentials()
    if not login or not password:
        return False
    header = str(request.headers.get("Authorization") or "")
    if not header.lower().startswith("basic "):
        return False
    try:
        decoded = base64.b64decode(header[6:]).decode("utf-8")
        got_login, got_password = decoded.split(":", 1)
    except Exception:  # noqa: BLE001
        return False
    return hmac.compare_digest(got_login, login) and hmac.compare_digest(got_password, password)


def _request_is_authorized(request: Request) -> bool:
    if _basic_auth_is_valid(request):
        return True
    return _cookie_is_valid(request.cookies.get(ONE_C_COOKIE_NAME, ""))


@router.api_route(
    "/exchange",
    methods=["GET", "POST"],
    include_in_schema=False,
)
async def one_c_exchange_protocol(
    request: Request,
    type: str = Query(default=""),
    mode: str = Query(default=""),
    session: AsyncSession = Depends(get_session),
):
    """Протокол «Обмен с сайтом»: checkauth → init → query → success."""
    login, password = _one_c_credentials()
    if not login or not password:
        return PlainTextResponse(
            "failure\nОбмен с 1С не настроен: задайте "
            "ONE_C_EXCHANGE_LOGIN и ONE_C_EXCHANGE_PASSWORD",
            status_code=503,
        )
    exchange_type = str(type or "").strip().lower()
    exchange_mode = str(mode or "").strip().lower()

    if exchange_mode == "checkauth":
        if not _basic_auth_is_valid(request):
            return PlainTextResponse("failure\nНеверный логин или пароль")
        cookie_value = _build_session_cookie()
        return PlainTextResponse(f"success\n{ONE_C_COOKIE_NAME}\n{cookie_value}")

    if not _request_is_authorized(request):
        return PlainTextResponse("failure\nНе авторизовано", status_code=401)

    if exchange_mode == "init":
        return PlainTextResponse("zip=no\nfile_limit=10000000")

    if exchange_type == "sale" and exchange_mode == "query":
        await backfill_pending_shipment_events(session)
        batch = await get_or_create_delivery_batch(
            session,
            channel=CHANNEL_COMMERCEML,
            entity_types=[ENTITY_SHIPMENT],
            event_types=[EVENT_POSTED],
            limit=100,
        )
        snapshots = [item.event.payload for item in batch.items] if batch is not None else []
        xml_payload = build_commerceml_sale_xml_from_snapshots(
            snapshots,
            formed_at=batch.sent_at if batch else None,
        )
        await session.commit()
        logger.info(
            "1C exchange: sent batch=%s shipments=%s attempt=%s",
            batch.batch_uid if batch else None,
            len(snapshots),
            batch.attempt_count if batch else 0,
        )
        return Response(
            content=xml_payload,
            media_type="application/xml; charset=utf-8",
            headers=({"X-DZ-1C-Batch-ID": batch.batch_uid} if batch else {}),
        )

    if exchange_mode == "success":
        batch = await acknowledge_latest_batch(session, channel=CHANNEL_COMMERCEML)
        await session.commit()
        logger.info(
            "1C exchange: confirmed batch=%s",
            batch.batch_uid if batch else None,
        )
        return PlainTextResponse("success")

    if exchange_mode == "file":
        # Двусторонний обмен каталогом нам не нужен — файл из 1С
        # принимаем и игнорируем, чтобы настройка в 1С не падала.
        body = await request.body()
        logger.info(
            "1C exchange: ignored inbound %s file (%s bytes)",
            exchange_type or "<no type>",
            len(body),
        )
        return PlainTextResponse("success")

    if exchange_mode in ("import", "complete", "deactivate"):
        return PlainTextResponse("success")

    return PlainTextResponse(f"failure\nНеизвестный режим: {exchange_mode}", status_code=400)


def _xlsx_response(content: bytes, filename: str) -> Response:
    return Response(
        content=content,
        media_type=XLSX_MEDIA_TYPE,
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@router.get("/status", summary="Статус обмена с 1С")
async def one_c_status(
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    login, password = _one_c_credentials()
    counters = await get_one_c_exchange_status(session)
    outbox = await get_one_c_outbox_status(session)
    return {
        "configured": bool(login and password),
        "login": login or None,
        **counters,
        **outbox,
    }


@router.get(
    "/enterprise-data/status",
    summary="Состояние обмена с 1С через EnterpriseData (FTP)",
)
async def enterprise_data_status(
    _: User = Depends(require_admin),
):
    return await asyncio.to_thread(get_enterprise_data_status)


@router.get(
    "/enterprise-data/foreign-documents",
    summary="Документы УНФ, которых нет в DragonZap",
)
async def enterprise_data_foreign_documents(
    include_reviewed: bool = Query(default=False),
    limit: int = Query(default=200, ge=1, le=1000),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from dz_fastapi.models.one_c import OneCForeignDocument

    query = select(OneCForeignDocument).order_by(OneCForeignDocument.id.desc())
    if not include_reviewed:
        query = query.where(OneCForeignDocument.reviewed_at.is_(None))
    rows = (await session.execute(query.limit(limit))).scalars().all()
    return [
        {
            "id": row.id,
            "message_no": row.message_no,
            "object_type": row.object_type,
            "reason": row.reason,
            "ref": row.ref,
            "number": row.number,
            "document_date": row.document_date,
            "posted": row.posted,
            "deleted": row.deleted,
            "comment": row.comment,
            "archive_file": row.archive_file,
            "has_source_xml": bool(row.source_xml),
            "received_at": row.received_at,
            "reviewed_at": row.reviewed_at,
        }
        for row in rows
    ]


@router.get("/enterprise-data/foreign-documents/{document_id}/source")
async def enterprise_data_foreign_source(
    document_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from dz_fastapi.models.one_c import OneCForeignDocument

    document = await session.get(OneCForeignDocument, document_id)
    if document is None or document.source_xml is None:
        raise HTTPException(404, "Исходный XML не сохранён")
    return {"xml": document.source_xml}


@router.post(
    "/enterprise-data/foreign-documents/{document_id}/reviewed",
    summary="Отметить посторонний документ УНФ разобранным",
)
async def enterprise_data_foreign_document_reviewed(
    document_id: int,
    session: AsyncSession = Depends(get_session),
    user: User = Depends(require_admin),
):
    from dz_fastapi.models.one_c import OneCForeignDocument

    user_id = user.id
    row = await session.get(OneCForeignDocument, document_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Документ не найден")
    row.reviewed_at = now_moscow()
    row.reviewed_by_user_id = user_id
    await session.commit()
    return {"id": document_id, "reviewed": True}


@router.get("/control", summary="Контроль обмена с 1С: что требует внимания")
async def one_c_control(
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from dz_fastapi.services.one_c_control import control_summary
    from dz_fastapi.services.one_c_exchange_health import exchange_health

    transport = await asyncio.to_thread(get_enterprise_data_status)
    return {
        **await control_summary(session),
        "health": await exchange_health(session, transport),
    }


@router.get("/enterprise-data/auto", summary="Автоотправка EnterpriseData")
async def enterprise_data_auto_status(
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from dz_fastapi.services.one_c_exchange_health import exchange_health

    config = await session.get(OneCEnterpriseConfig, 1)
    transport = await asyncio.to_thread(get_enterprise_data_status)
    return {
        "config": config_data(config),
        "transport": transport,
        "health": await exchange_health(session, transport),
    }


@router.get(
    "/enterprise-data/document-map",
    summary="Карта документов: где создаётся, куда уходит и на какой стадии стоит",
)
async def enterprise_data_document_map(
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    return await build_document_map(session)


@router.get(
    "/enterprise-data/mapping-check",
    summary="Проверка сопоставления документов с УНФ до отправки",
)
async def enterprise_data_mapping_check(
    event_id: int | None = Query(default=None, gt=0),
    limit: int = Query(default=50, ge=1, le=200),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    if event_id is not None:
        event = await session.get(OneCExchangeEvent, event_id)
        if event is None:
            raise HTTPException(status_code=404, detail="Событие обмена не найдено")
        return await mapping_report(session, event)
    return await pending_mapping_reports(session, limit=limit)


@router.get(
    "/enterprise-data/shipment-chain/{shipment_id}",
    summary="Цепочка реализации: УНФ, УПД, сверка строк, сумм и кодов",
)
async def enterprise_data_shipment_chain(
    shipment_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        return await shipment_chain(session, shipment_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.get(
    "/enterprise-data/duplicate-chains",
    summary="Реализации с дублями документа УНФ или УПД",
)
async def enterprise_data_duplicate_chains(
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    return await duplicate_chains(session)


@router.get(
    "/enterprise-data/cadence",
    summary="Каденция обмена: время отправки и чтения сообщений, интервалы между запусками",
)
async def enterprise_data_cadence(
    days: int = Query(default=3, ge=1, le=30),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    return await exchange_cadence(session, days=days)


@router.get("/enterprise-data/operator-issues", summary="Расхождения для оператора УНФ")
async def enterprise_data_operator_issues(
    kind: IssueKind,
    limit: int = Query(default=30, ge=1, le=100),
    before_id: int | None = Query(default=None, gt=0),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    return await list_operator_issues(session, kind=kind, limit=limit, before_id=before_id)


@router.get(
    "/enterprise-data/history/audit",
    summary="Проверить полноту исторических документов и договоров перед переносом",
)
async def enterprise_data_history_audit(
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    return await history_audit(session)


@router.get(
    "/enterprise-data/opening-balance/preview",
    summary="Предпросмотр документа начальных остатков для 1С",
)
async def enterprise_data_opening_balance_preview(
    warehouse_id: Optional[int] = Query(default=None),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from dz_fastapi.services.one_c_opening_balance import preview_opening_balance

    try:
        return await preview_opening_balance(session, warehouse_id=warehouse_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


class OpeningBalanceRequest(BaseModel):
    document_date: date
    confirm: str = ""
    warehouse_id: Optional[int] = None


@router.post(
    "/enterprise-data/opening-balance",
    summary="Создать документ начальных остатков и поставить в очередь 1С",
)
async def enterprise_data_opening_balance_create(
    body: OpeningBalanceRequest,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from datetime import datetime, time

    from dz_fastapi.services.one_c_opening_balance import create_opening_balance_event

    if body.confirm != "OPENING":
        raise HTTPException(status_code=400, detail="Нужно подтверждение OPENING")
    try:
        result = await create_opening_balance_event(
            session,
            document_date=datetime.combine(body.document_date, time(9, 0)),
            warehouse_id=body.warehouse_id,
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    await session.commit()
    return result


@router.post(
    "/enterprise-data/opening-balance/refill-prices",
    summary="Дозаполнить нулевые цены в документе начальных остатков",
)
async def enterprise_data_opening_balance_refill_prices(
    fallback_price: Optional[Decimal] = Query(
        default=None,
        gt=0,
        description="Цена для строк, у которых закупочную цену найти нельзя",
    ),
    warehouse_id: Optional[int] = Query(default=None),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from dz_fastapi.services.one_c_opening_balance import refill_opening_balance_prices

    try:
        result = await refill_opening_balance_prices(
            session, warehouse_id=warehouse_id, fallback_price=fallback_price
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    await session.commit()
    return result


class OpeningBalanceRebase(BaseModel):
    unf_stock: dict[str, int] = Field(
        description="Остатки склада в 1С по названию номенклатуры (весь склад)"
    )


@router.post(
    "/enterprise-data/opening-balance/rebase",
    summary="Пересобрать документ начальных остатков как разницу с остатками 1С",
)
async def enterprise_data_opening_balance_rebase(
    data: OpeningBalanceRebase,
    apply: bool = Query(default=False, description="Без apply — только расчёт"),
    warehouse_id: Optional[int] = Query(default=None),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from dz_fastapi.services.one_c_opening_balance import rebase_opening_balance_on_unf

    try:
        result = await rebase_opening_balance_on_unf(
            session, unf_stock=data.unf_stock, warehouse_id=warehouse_id, apply=apply
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    if apply:
        await session.commit()
    return result


@router.post(
    "/enterprise-data/opening-balance/unf-excess",
    summary="Списать в УНФ излишек сверх наших остатков склада",
)
async def enterprise_data_unf_excess_writeoff(
    data: OpeningBalanceRebase,
    document_date: date = Query(description="Дата документа списания"),
    apply: bool = Query(default=False, description="Без apply — только расчёт"),
    warehouse_id: Optional[int] = Query(default=None),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from datetime import datetime, time

    from dz_fastapi.services.one_c_opening_balance import create_unf_excess_writeoff

    try:
        result = await create_unf_excess_writeoff(
            session,
            unf_stock=data.unf_stock,
            document_date=datetime.combine(document_date, time(9, 0)),
            warehouse_id=warehouse_id,
            apply=apply,
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    if apply:
        await session.commit()
    return result


@router.post(
    "/enterprise-data/history/backfill",
    summary="Подготовить исторические документы для EnterpriseData",
)
async def enterprise_data_history_backfill(
    limit: int = Query(default=50, ge=1, le=100),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        result = await backfill_history_step(session, limit=limit)
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    await session.commit()
    return result


@router.put("/enterprise-data/auto", summary="Настроить автоотправку EnterpriseData")
async def enterprise_data_auto_update(
    data: EnterpriseAutoSettingsUpdate,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    if data.enabled:
        transport = await asyncio.to_thread(get_enterprise_data_status)
        negotiated = set(transport.get("negotiated_sending") or [])
        required: set[str] = set()
        if data.send_receipts:
            required.add("Документ.ПоступлениеТоваровУслуг")
        if data.send_shipments:
            required.add("Документ.РеализацияТоваровУслуг")
        if data.send_customer_orders:
            required.add("Документ.ЗаказКлиента")
        if data.send_supplier_orders:
            required.add("Документ.ЗаказПоставщику")
        if data.send_returns:
            required.update(
                {
                    "Документ.ВозвратТоваровОтПокупателя",
                    "Документ.ВозвратТоваровПоставщику",
                }
            )
        if data.send_stock_documents:
            # Списания без приёма в УНФ упадут отдельным событием на отправке;
            # оприходование (в т.ч. начальные остатки) от них не зависит.
            required.add("Документ.ОприходованиеТоваров")
        unsupported = sorted(required - negotiated)
        if unsupported:
            raise HTTPException(
                status_code=409,
                detail="УНФ не подтвердила приём: " + ", ".join(unsupported),
            )
    try:
        config = await set_config(
            session,
            enabled=data.enabled,
            send_receipts=data.send_receipts,
            send_shipments=data.send_shipments,
            send_customer_orders=data.send_customer_orders,
            send_supplier_orders=data.send_supplier_orders,
            send_returns=data.send_returns,
            send_stock_documents=data.send_stock_documents,
            include_history=data.include_history,
            activation_mode=data.activation_mode,
            batch_size=data.batch_size,
        )
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    await session.commit()
    return config_data(config)


@router.post(
    "/enterprise-data/history/quarantine-problems",
    summary="Исключить проблемные исторические поступления из автообмена",
)
async def enterprise_data_quarantine_history_problems(
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    config = await session.get(OneCEnterpriseConfig, 1)
    if config is not None and config.enabled:
        raise HTTPException(
            status_code=409,
            detail="Перед изменением карантина остановите автоотправку",
        )
    result = await quarantine_history_problems(session)
    await session.commit()
    return result


@router.post(
    "/enterprise-data/retry-errors",
    summary="Повторить подготовку всех документов с ошибкой",
)
async def enterprise_data_retry_errors(
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    """Validate a bounded group; unresolved errors remain visible."""
    await lock_enterprise_dispatch(session)
    config = await session.get(OneCEnterpriseConfig, 1)
    from dz_fastapi.services.one_c_enterprise_dispatch import enabled_enterprise_entities

    result = await recheck_enterprise_preparation_errors(
        session, limit=50, apply=True, retry_before=now_moscow(),
        entity_types=enabled_enterprise_entities(config) if config else [],
    )
    await session.commit()
    return result


@router.post(
    "/enterprise-data/events/{event_id}/exclude",
    summary="Исключить событие из EnterpriseData",
)
async def enterprise_data_exclude_event(
    event_id: int,
    data: EnterpriseEventExclusion,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    event = await session.get(OneCExchangeEvent, event_id)
    if event is None:
        raise HTTPException(status_code=404, detail="Событие не найдено")
    if event.ed_message_no is not None and event.ed_transport_confirmed_at is None:
        raise HTTPException(
            status_code=409,
            detail="Событие уже передано и ожидает подтверждения УНФ",
        )
    event.ed_excluded_at = now_moscow()
    event.ed_exclusion_reason = data.reason.strip()
    await session.commit()
    return serialize_one_c_event(event, include_payload=False)


@router.post(
    "/enterprise-data/events/{event_id}/restore",
    summary="Вернуть событие из карантина EnterpriseData",
)
async def enterprise_data_restore_event(
    event_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    event = await session.get(OneCExchangeEvent, event_id)
    if event is None:
        raise HTTPException(status_code=404, detail="Событие не найдено")
    if (event.payload or {}).get("unf_origin"):
        raise HTTPException(409, "Документ уже создан в УНФ")
    event.ed_excluded_at = None
    event.ed_exclusion_reason = None
    event.ed_last_error = None
    await session.commit()
    return serialize_one_c_event(event, include_payload=False)


@router.post(
    "/enterprise-data/dispatch-next",
    summary="Отправить следующую настроенную партию EnterpriseData сейчас",
)
async def enterprise_data_dispatch_next(
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    """Run the same guarded dispatch as the scheduler for diagnosis and recovery."""
    await asyncio.to_thread(process_exchange_directory)
    result = await dispatch_next(session)
    await session.commit()
    return result


@router.post(
    "/enterprise-data/events/{event_id}/resend",
    summary="Повторно отправить сообщение, которое УНФ не смогла прочитать",
)
async def enterprise_data_resend(
    event_id: int,
    new_message: bool = Query(
        default=False,
        description="Отправить уже подтверждённый документ новым сообщением",
    ),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from dz_fastapi.services.one_c_enterprise_dispatch import resend_unread_event

    try:
        result = await resend_unread_event(session, event_id, as_new_message=new_message)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    await session.commit()
    return result


@router.post("/enterprise-data/reconcile", summary="Сверить подтверждения чтения УНФ с очередью")
async def enterprise_data_reconcile(
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    transport = await asyncio.to_thread(get_enterprise_data_status)
    changed = await reconcile_transport(session, transport)
    await session.commit()
    return {"event_ids": changed}


@router.post(
    "/enterprise-data/retry/{event_id}", summary="Повторить подготовку документа EnterpriseData"
)
async def enterprise_data_retry(
    event_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    await lock_enterprise_dispatch(session)
    event = await session.get(OneCExchangeEvent, event_id, with_for_update=True)
    if event is None:
        raise HTTPException(status_code=404, detail="Событие не найдено")
    if event.ed_excluded_at is not None:
        raise HTTPException(status_code=409, detail="Событие исключено из обмена")
    newer = await session.scalar(select(OneCExchangeEvent.id).where(
        OneCExchangeEvent.entity_type == event.entity_type,
        OneCExchangeEvent.entity_id == event.entity_id,
        OneCExchangeEvent.id > event.id,
    ).order_by(OneCExchangeEvent.id.desc()).limit(1))
    if newer is not None:
        raise HTTPException(
            status_code=409, detail=f"Есть более новое событие №{newer}; откройте его"
        )
    if event.ed_message_no is not None:
        raise HTTPException(
            status_code=409, detail="Документ уже отправлен. Проверьте проведение в УНФ."
        )
    if not event.ed_last_error:
        return serialize_one_c_event(event, include_payload=False)
    result = await recheck_enterprise_preparation_errors(
        session, limit=1, apply=True, entity_types=[event.entity_type], event_id=event_id,
    )
    await session.commit()
    if not result["requeued"] and not result["excluded"]:
        raise HTTPException(status_code=409, detail=event.ed_last_error or "Документ пока не готов")
    return serialize_one_c_event(event, include_payload=False)


@router.get("/enterprise-data/posting-stock/{event_id}", summary="Остатки УНФ для реализации")
async def enterprise_data_posting_stock(
    event_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from dz_fastapi.services.one_c_odata_balances import posting_stock_diagnostics

    event = await session.get(OneCExchangeEvent, event_id)
    if event is None:
        raise HTTPException(status_code=404, detail="Событие не найдено")
    return await posting_stock_diagnostics(session, event)


@router.get(
    "/enterprise-data/incoming/{file_name}",
    summary="Скачать входящий архив EnterpriseData для проверки формата",
)
async def enterprise_data_incoming_file(
    file_name: str,
    outgoing: bool = Query(default=False),
    _: User = Depends(require_admin),
):
    try:
        content = await asyncio.to_thread(read_incoming_archive, file_name, outgoing=outgoing)
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    media_type = "application/zip" if file_name.lower().endswith(".zip") else "application/xml"
    return Response(
        content=content,
        media_type=media_type,
        headers={
            "Content-Disposition": f"attachment; filename*=UTF-8''{quote(file_name)}",
            "Cache-Control": "no-store",
            "X-Content-Type-Options": "nosniff",
        },
    )


async def _company_for_enterprise_data(
    session: AsyncSession, event: OneCExchangeEvent,
) -> dict:
    profile_id = await event_company_id(session, event)
    profile = (
        (
            await session.execute(
                select(CompanyProfile)
                .where(CompanyProfile.ozon_account_id.is_(None) if profile_id is None
                       else CompanyProfile.id == profile_id)
                .order_by(CompanyProfile.id)
            )
        )
        .scalars()
        .first()
    )
    if profile is None:
        raise HTTPException(status_code=409, detail="Не заполнены реквизиты организации")
    return {
        "short_name": profile.short_name,
        "full_name": profile.full_name,
        "inn": profile.inn,
        "kpp": profile.kpp,
        "is_individual_entrepreneur": profile.is_individual_entrepreneur,
        "vat_payer": profile.vat_payer,
    }


async def _payload_for_enterprise_data(
    event: OneCExchangeEvent,
    session: AsyncSession,
    *,
    repair_receipt: bool = False,
) -> dict:
    """Use the same current payload rules as the automatic dispatcher."""
    return await current_event_payload(
        session,
        event,
        repair_receipt=repair_receipt,
    )


@router.get(
    "/enterprise-data/preview/{event_id}",
    summary="Предпросмотр XML документа для штатной синхронизации УНФ",
)
async def enterprise_data_preview(
    event_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    event = await session.get(OneCExchangeEvent, event_id)
    if event is None:
        raise HTTPException(status_code=404, detail="Событие обмена не найдено")
    company = await _company_for_enterprise_data(session, event)
    try:
        payload = await _payload_for_enterprise_data(
            event,
            session,
            repair_receipt=False,
        )
        payload = await resolve_payload_catalogs(session, payload, company)
        if payload.get("_odata_organization_ref"):
            company = {**company, "_odata_ref": payload["_odata_organization_ref"]}
        xml = preview_outbox_event(event.entity_type, event.event_type, payload, company)
    except (KeyError, TypeError, ValueError) as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return Response(
        content=xml,
        media_type="application/xml; charset=utf-8",
        headers={"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"},
    )


@router.post(
    "/enterprise-data/send/{event_id}",
    summary="Положить на FTP сообщение с одним проведённым документом для УНФ",
)
async def enterprise_data_send(
    event_id: int,
    replace_unread: bool = Query(default=False),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    """Ручная пробная отправка: статус события не меняется, автоматического
    подтверждения нет — результат проверяется в УНФ."""
    await lock_enterprise_dispatch(session)
    event = await session.get(OneCExchangeEvent, event_id, with_for_update=True)
    if event is None:
        raise HTTPException(status_code=404, detail="Событие обмена не найдено")
    if event.ed_excluded_at is not None:
        raise HTTPException(status_code=409, detail="Документ исключён из обмена")
    newer = await session.scalar(select(OneCExchangeEvent.id).where(
        OneCExchangeEvent.entity_type == event.entity_type,
        OneCExchangeEvent.entity_id == event.entity_id,
        OneCExchangeEvent.id > event.id,
    ).order_by(OneCExchangeEvent.id.desc()).limit(1))
    if newer is not None:
        raise HTTPException(status_code=409, detail=f"Есть более новое событие №{newer}")
    if event.ed_message_no is not None and not event.ed_transport_confirmed_at:
        raise HTTPException(status_code=409, detail="УНФ ещё не прочитала предыдущий пакет")
    if event.ed_unf_posted is True and event.event_type == "posted":
        raise HTTPException(status_code=409, detail="УНФ уже подтвердила проведение документа")
    if reason := await production_wait_reason(session, event):
        raise HTTPException(status_code=409, detail=reason)
    if event.entity_type == ENTITY_RECEIPT:
        receipt = await session.get(SupplierReceipt, event.entity_id)
        if receipt is None or receipt.posted_at is None:
            raise HTTPException(status_code=409, detail="Поступление больше не проведено")
    elif event.entity_type == ENTITY_SHIPMENT:
        shipment = await session.get(ShipmentDocument, event.entity_id)
        if shipment is None or not is_exchangeable_shipment(shipment):
            raise HTTPException(status_code=409, detail="Реализация больше не проведена")
    company = await _company_for_enterprise_data(session, event)
    entity_type = event.entity_type
    entity_id = event.entity_id
    event_db_id = event.id
    try:
        payload = await _payload_for_enterprise_data(
            event,
            session,
            repair_receipt=True,
        )
        payload = await resolve_payload_catalogs(session, payload, company)
        problems = check_payload(event.entity_type, event.event_type, payload, company)
        problems += await check_purchase_cost(session, event.entity_type, payload)
        if blocking := format_errors(problems):
            raise ValueError(blocking)
        objects = event_body_objects(event.entity_type, event.event_type, payload, company)
        if entity_type == ENTITY_RECEIPT:
            # Stock repair is an idempotent database operation and must survive
            # a busy/unavailable FTP volume.  Otherwise an external transport
            # problem silently rolls the repaired receipt back as well.
            await session.commit()
        sent = await asyncio.to_thread(
            send_body_message,
            objects,
            description=f"{entity_type}:{entity_id} event {event_db_id}",
            replace_unread=replace_unread,
        )
        event = await session.get(OneCExchangeEvent, event_db_id)
        event.ed_message_no = sent["message_no"]
        event.ed_sent_at = now_moscow()
        event.ed_odata_expected = expected_from_objects(objects)
        event.ed_odata_audit = None
        event.ed_odata_checked_at = None
        event.ed_transport_confirmed_at = None
        event.ed_unf_received_at = None
        event.ed_unf_posted = None
        event.ed_last_error = None
        await session.commit()
        return sent
    except (KeyError, TypeError, ValueError) as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except (OSError, TimeoutError) as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@router.post(
    "/enterprise-data/prepare-receipt/{receipt_id}",
    summary="Добавить проведённое поступление в очередь пробной отправки УНФ",
)
async def enterprise_data_prepare_receipt(
    receipt_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    receipt = await session.get(SupplierReceipt, receipt_id)
    if receipt is None:
        raise HTTPException(status_code=404, detail="Поступление не найдено")
    if receipt.posted_at is None:
        raise HTTPException(status_code=409, detail="Сначала проведите поступление")
    event = await enqueue_receipt_event(session, receipt_id)
    await session.commit()
    return serialize_one_c_event(event, include_payload=False)


@router.post(
    "/enterprise-data/process",
    summary="Разобрать входящие сообщения 1С и сформировать ответ",
)
async def enterprise_data_process(
    _: User = Depends(require_admin),
):
    try:
        return await asyncio.to_thread(process_exchange_directory)
    except Exception as exc:  # noqa: BLE001
        logger.exception("Ошибка обработки обмена EnterpriseData")
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post(
    "/enterprise-data/announce",
    summary="Пересобрать исходящее сообщение с объявленным составом объектов",
)
async def enterprise_data_announce(
    bump_message_no: bool = Query(default=False),
    _: User = Depends(require_admin),
):
    """1С требует «получить параметры из приложения», когда не знает, какими
    объектами мы готовы обмениваться. Здесь мы перевыкладываем сообщение с
    актуальным составом, не дожидаясь нового входящего."""
    try:
        return await asyncio.to_thread(regenerate_outgoing_message, bump_message_no=bump_message_no)
    except Exception as exc:  # noqa: BLE001
        logger.exception("Не удалось пересобрать сообщение EnterpriseData")
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.get("/events", summary="Журнал событий обмена с 1С")
async def list_one_c_events(
    event_status: Optional[OneCExchangeEventStatus] = Query(default=None, alias="status"),
    entity_type: Optional[str] = Query(default=None),
    enterprise_error: bool = Query(default=False),
    enterprise_excluded: bool = Query(default=False),
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    error_category: Optional[str] = Query(default=None),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    stmt = select(OneCExchangeEvent)
    if event_status:
        stmt = stmt.where(OneCExchangeEvent.status == event_status)
    if entity_type:
        stmt = stmt.where(OneCExchangeEvent.entity_type == entity_type)
    if enterprise_error:
        stmt = stmt.where(OneCExchangeEvent.ed_last_error.is_not(None), latest_exchange_event())
        if not enterprise_excluded:
            stmt = stmt.where(OneCExchangeEvent.ed_excluded_at.is_(None))
    if error_category:
        from dz_fastapi.services.one_c_exchange_health import (
            ERROR_CATEGORIES,
            enterprise_error_category,
        )

        if error_category not in ERROR_CATEGORIES:
            raise HTTPException(status_code=422, detail="Неизвестная категория ошибки")
        stmt = stmt.where(
            OneCExchangeEvent.ed_last_error.is_not(None),
            enterprise_error_category() == error_category,
        )
    if enterprise_excluded:
        stmt = stmt.where(OneCExchangeEvent.ed_excluded_at.is_not(None))
    total = await session.scalar(select(func.count()).select_from(stmt.subquery()))
    rows = (await session.execute(
        stmt.order_by(OneCExchangeEvent.created_at.desc(), OneCExchangeEvent.id.desc())
        .offset(offset).limit(limit)
    )).scalars().all()
    return {
        "items": [serialize_one_c_event(row, include_payload=False) for row in rows],
        "total": int(total or 0),
    }


@router.get(
    "/exchange-cards",
    summary="Единые карточки обмена DragonZap, УНФ и Диадок",
)
async def list_exchange_cards(
    limit: int = Query(default=100, ge=1, le=300),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    raw_events = (
        await session.execute(
            select(OneCExchangeEvent)
            .order_by(OneCExchangeEvent.created_at.desc(), OneCExchangeEvent.id.desc())
            .limit(limit * 3)
        )
    ).scalars().all()
    events: list[OneCExchangeEvent] = []
    seen: set[tuple[str, int]] = set()
    for event in raw_events:
        key = (event.entity_type, int(event.entity_id))
        if key in seen:
            continue
        seen.add(key)
        events.append(event)
        if len(events) >= limit:
            break

    source_types = {
        "shipment": "shipment_document",
        "customer_return": "return_from_customer",
        "supplier_return": "return_to_supplier",
    }
    source_ids = {int(row.entity_id) for row in events if row.entity_type in source_types}
    outgoing_rows = []
    if source_ids:
        outgoing_rows = (
            await session.execute(
                select(DiadocOutgoingDocument)
                .where(
                    DiadocOutgoingDocument.source_id.in_(source_ids),
                    DiadocOutgoingDocument.source_type.in_(tuple(source_types.values())),
                )
                .order_by(DiadocOutgoingDocument.id.desc())
            )
        ).scalars().all()
    outgoing = {}
    for row in outgoing_rows:
        outgoing.setdefault((row.source_type, int(row.source_id)), row)

    receipt_ids = [int(row.entity_id) for row in events if row.entity_type == ENTITY_RECEIPT]
    incoming = {}
    if receipt_ids:
        rows = await session.execute(
            select(SupplierReceipt.id, DiadocIncomingDocument)
            .join(
                DiadocIncomingDocument,
                DiadocIncomingDocument.supplier_order_message_id
                == SupplierReceipt.source_message_id,
            )
            .where(SupplierReceipt.id.in_(receipt_ids))
            .order_by(DiadocIncomingDocument.id.desc())
        )
        for receipt_id, document in rows.all():
            incoming.setdefault(int(receipt_id), document)

    cards = []
    for event in events:
        payload = event.payload or {}
        diadoc = None
        source_type = source_types.get(event.entity_type)
        outgoing_document = (
            outgoing.get((source_type, int(event.entity_id))) if source_type else None
        )
        incoming_document = (
            incoming.get(int(event.entity_id)) if event.entity_type == ENTITY_RECEIPT else None
        )
        if outgoing_document is not None:
            diadoc = {
                "direction": "outbound",
                "id": outgoing_document.id,
                "document_number": outgoing_document.document_number,
                "status": outgoing_document.status,
                "is_finished": outgoing_document.docflow_is_finished,
                "status_text": outgoing_document.docflow_status_text,
                "message_id": outgoing_document.message_id,
                "entity_id": outgoing_document.entity_id,
                "error": outgoing_document.error_details,
            }
        elif incoming_document is not None:
            diadoc = {
                "direction": "inbound",
                "id": incoming_document.id,
                "document_number": incoming_document.document_number,
                "status": incoming_document.status,
                "is_finished": incoming_document.docflow_is_finished,
                "status_text": incoming_document.docflow_status_text,
                "message_id": incoming_document.message_id,
                "entity_id": incoming_document.entity_id,
                "error": incoming_document.import_error_details,
            }
        cards.append(
            {
                "entity_type": event.entity_type,
                "entity_id": event.entity_id,
                "event_id": event.id,
                "document_number": payload.get("document_number"),
                "document_date": payload.get("document_date") or payload.get("created_at"),
                "event_type": event.event_type,
                "event_created_at": event.created_at,
                "dragonzap_status": payload.get("status"),
                "unf": {
                    "message_no": event.ed_message_no,
                    "sent_at": event.ed_sent_at,
                    "transport_confirmed_at": event.ed_transport_confirmed_at,
                    "number": event.ed_unf_number,
                    "ref": event.ed_unf_ref,
                    "posted": event.ed_unf_posted,
                    "odata_audit": event.ed_odata_audit,
                    "odata_checked_at": event.ed_odata_checked_at,
                    "received_at": event.ed_unf_received_at,
                    "error": event.ed_last_error,
                    "excluded_at": event.ed_excluded_at,
                    "exclusion_reason": event.ed_exclusion_reason,
                },
                "stages": event_stage(event),
                "diadoc": diadoc,
            }
        )
    return {"items": cards}


@router.get("/batches", summary="Пакеты передачи в 1С")
async def list_one_c_batches(
    limit: int = Query(default=50, ge=1, le=200),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    rows = (
        (
            await session.execute(
                select(OneCExchangeBatch)
                .options(
                    selectinload(OneCExchangeBatch.items).selectinload(OneCExchangeBatchItem.event)
                )
                .order_by(
                    OneCExchangeBatch.created_at.desc(),
                    OneCExchangeBatch.id.desc(),
                )
                .limit(limit)
            )
        )
        .scalars()
        .all()
    )
    return {"items": [serialize_one_c_batch(row) for row in rows]}


@router.post("/events/{event_id}/retry", summary="Повторить событие обмена")
async def retry_one_c_event_endpoint(
    event_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        event = await retry_one_c_event(session, event_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    await session.commit()
    return serialize_one_c_event(event, include_payload=False)


def _one_c_outbox_response(batch: Optional[OneCExchangeBatch]) -> dict:
    if batch is None:
        return {
            "protocol": "dz-1c-outbox",
            "contract_version": ONE_C_OUTBOX_CONTRACT_VERSION,
            "batch_uid": None,
            "content_hash": None,
            "formed_at": None,
            "attempt": 0,
            "events": [],
        }
    return {
        "protocol": "dz-1c-outbox",
        "contract_version": ONE_C_OUTBOX_CONTRACT_VERSION,
        "batch_uid": batch.batch_uid,
        "content_hash": batch.content_hash,
        "formed_at": batch.sent_at,
        "attempt": batch.attempt_count,
        "events": [serialize_one_c_event(item.event) for item in batch.items],
    }


@router.get(
    "/outbox/v1/ping",
    summary="Проверить подключение адаптера 1С",
    response_model=OneCOutboxPingResponse,
)
async def ping_one_c_outbox(request: Request):
    if not _request_is_authorized(request):
        raise HTTPException(status_code=401, detail="Не авторизовано")
    return {
        "protocol": "dz-1c-outbox",
        "contract_version": ONE_C_OUTBOX_CONTRACT_VERSION,
        "status": "ok",
        "server_time": now_moscow(),
    }


@router.get(
    "/outbox/query",
    summary="Получить идемпотентный JSON-пакет для расширения 1С",
    response_model=OneCOutboxEnvelope,
)
@router.get(
    "/outbox/v1/query",
    summary="Получить JSON-пакет DZ-1C v1",
    response_model=OneCOutboxEnvelope,
)
async def query_one_c_outbox(
    request: Request,
    limit: int = Query(default=100, ge=1, le=500),
    session: AsyncSession = Depends(get_session),
):
    if not _request_is_authorized(request):
        raise HTTPException(status_code=401, detail="Не авторизовано")
    await backfill_pending_shipment_events(session)
    batch = await get_or_create_delivery_batch(
        session,
        channel=CHANNEL_JSON,
        entity_types=[
            ENTITY_SHIPMENT,
            ENTITY_SHIPMENT_CORRECTION,
            ENTITY_RECEIPT,
            ENTITY_STOCK_DOCUMENT,
            ENTITY_PRODUCTION_WAVE,
        ],
        limit=limit,
    )
    await session.commit()
    return _one_c_outbox_response(batch)


@router.post(
    "/outbox/{batch_uid}/ack",
    summary="Подтвердить обработку JSON-пакета расширением 1С",
)
@router.post(
    "/outbox/v1/{batch_uid}/ack",
    summary="Подтвердить обработку пакета DZ-1C v1",
)
async def acknowledge_one_c_outbox(
    batch_uid: str,
    payload: OneCBatchAckRequest,
    request: Request,
    session: AsyncSession = Depends(get_session),
):
    if not _request_is_authorized(request):
        raise HTTPException(status_code=401, detail="Не авторизовано")
    try:
        batch = await acknowledge_delivery_batch(
            session,
            batch_uid=batch_uid,
            success=payload.success,
            error=payload.error,
            external_ids=payload.external_ids,
            event_results={result.event_uid: result.model_dump() for result in payload.results}
            or None,
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    await session.commit()
    return serialize_one_c_batch(batch)


@router.get(
    "/export/shipments.xlsx",
    summary="Выгрузка реализаций (Excel)",
)
async def export_shipments_xlsx(
    date_from: Optional[date] = Query(default=None),
    date_to: Optional[date] = Query(default=None),
    only_pending: bool = Query(default=False),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    content = await build_shipments_xlsx(
        session,
        date_from=date_from,
        date_to=date_to,
        only_pending=only_pending,
    )
    return _xlsx_response(content, "realizatsii_1c.xlsx")


@router.get(
    "/export/shipments.xml",
    summary="Выгрузка реализаций (CommerceML XML)",
)
async def export_shipments_xml(
    date_from: Optional[date] = Query(default=None),
    date_to: Optional[date] = Query(default=None),
    only_pending: bool = Query(default=False),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    shipments = await list_shipments_for_1c(
        session,
        only_pending=only_pending,
        date_from=date_from,
        date_to=date_to,
    )
    # Экспорт без лимита может быть большим — строим XML вне event loop.
    xml_payload = await asyncio.to_thread(build_commerceml_sale_xml, shipments)
    return Response(
        content=xml_payload,
        media_type="application/xml; charset=utf-8",
        headers={"Content-Disposition": 'attachment; filename="orders_1c.xml"'},
    )


@router.get(
    "/export/receipts.xlsx",
    summary="Выгрузка поступлений (Excel)",
)
async def export_receipts_xlsx(
    date_from: Optional[date] = Query(default=None),
    date_to: Optional[date] = Query(default=None),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    content = await build_receipts_xlsx(session, date_from=date_from, date_to=date_to)
    return _xlsx_response(content, "postupleniya_1c.xlsx")


@router.get(
    "/export/counterparties.xlsx",
    summary="Выгрузка контрагентов (Excel)",
)
async def export_counterparties_xlsx(
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    content = await build_counterparties_xlsx(session)
    return _xlsx_response(content, "kontragenty_1c.xlsx")


@router.get(
    "/export/nomenclature.xlsx",
    summary="Выгрузка номенклатуры (Excel)",
)
async def export_nomenclature_xlsx(
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    content = await build_nomenclature_xlsx(session)
    return _xlsx_response(content, "nomenklatura_1c.xlsx")


@router.post(
    "/reset-export",
    summary="Вернуть отгрузки периода в очередь выгрузки в 1С",
)
async def reset_export(
    date_from: Optional[date] = Query(default=None),
    date_to: Optional[date] = Query(default=None),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    if date_from is None and date_to is None:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Укажите период (date_from и/или date_to)",
        )
    count = await reset_shipments_sync_status(session, date_from=date_from, date_to=date_to)
    return {"reset": count}


@router.get(
    "/sales-history/summary",
    summary="Сводка загруженной истории продаж из 1С",
)
async def sales_history_summary(
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    return await get_sales_history_summary(session)


@router.post(
    "/sales-history/import",
    summary="Загрузка истории продаж из Excel (выгрузка 1С)",
)
async def sales_history_import(
    file: UploadFile = File(...),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    payload = await file.read()
    if not payload:
        raise HTTPException(status_code=400, detail="Файл пустой")
    try:
        return await import_sales_history_xlsx(session, payload)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(
            status_code=400,
            detail=f"Не удалось разобрать файл: {exc}",
        ) from exc


@router.get("/invoices/{order_id}", summary="Счёт на оплату по заказу клиента")
async def get_order_invoice(
    order_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(get_current_user),
):
    return serialize_invoice(await invoice_for(session, order_id))


@router.post("/invoices/{order_id}", summary="Выставить счёт на оплату в 1С")
async def create_order_invoice(
    order_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(get_current_user),
):
    try:
        invoice = await request_invoice(session, order_id)
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    await session.commit()
    return serialize_invoice(invoice)


@router.get("/invoices/{order_id}/print", summary="Печатная форма счёта на оплату")
async def print_order_invoice(
    order_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(get_current_user),
):
    try:
        return HTMLResponse(await render_invoice(session, order_id))
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc

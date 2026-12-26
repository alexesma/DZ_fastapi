"""Read-only UNF observations from an agent inside the Rarus VPN."""

import hmac
import os
from datetime import date, datetime
from decimal import Decimal
from typing import Literal
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Query
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field, StrictBool
from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.api.deps import get_current_user, require_admin
from dz_fastapi.core.db import get_session
from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.diadoc import DiadocOutgoingDocument
from dz_fastapi.models.inventory import ShipmentDocument, ShipmentDocumentStatus
from dz_fastapi.models.one_c import OneCExchangeEvent, OneCReconciliation
from dz_fastapi.models.user import User
from dz_fastapi.services.one_c_corrections import apply_correction_result, correction_jobs
from dz_fastapi.services.one_c_document_map import current_unf_answer
from dz_fastapi.services.one_c_enterprise_data_apply import _apply_source_result, _parse_date
from dz_fastapi.services.one_c_enterprise_data_export import event_document_ref
from dz_fastapi.services.one_c_enterprise_dispatch import lock_enterprise_dispatch
from dz_fastapi.services.one_c_finance import finance_jobs, finance_report, store_finance
from dz_fastapi.services.one_c_inbound_documents import (
    auto_import_enabled,
    import_ready_documents,
    import_unf_document,
)
from dz_fastapi.services.one_c_inbound_returns import import_ready_returns
from dz_fastapi.services.one_c_invoices import (
    apply_invoice_result,
    apply_payments,
    invoice_jobs,
    payment_jobs,
)
from dz_fastapi.services.one_c_number_authority import unf_numbering_enabled
from dz_fastapi.services.one_c_odata_balances import (
    balance_jobs,
    balance_report,
    store_balance_page,
)
from dz_fastapi.services.one_c_odata_inbound import (
    INBOUND_PAGE_SIZE,
    inbound_directory,
    inbound_document,
    inbound_jobs,
    inbound_report,
    store_inbound_page,
)
from dz_fastapi.services.one_c_odata_reconcile import (
    CATALOG_PAGE_SIZE,
    catalog_jobs,
    catalog_status,
    expected_for_event,
    reconcile_document,
    resolve_sent_reference_aliases,
    store_catalog_page,
)
from dz_fastapi.services.one_c_odata_revision import (
    DOCUMENT_COLLECTIONS,
    apply_revision_result,
    document_collection,
    revision_jobs,
)
from dz_fastapi.services.one_c_odata_write import apply_write_result, write_jobs
from dz_fastapi.services.one_c_opening_debts import (
    apply_debt_result,
    debt_jobs,
    debts,
    save_debts,
    send_debts,
)
from dz_fastapi.services.one_c_prices import (
    apply_price_result,
    latest_export,
    price_jobs,
    request_export,
    serialize_export,
)
from dz_fastapi.services.one_c_reconciliation import (
    act_jobs,
    apply_act_result,
    render_act,
    request_act,
    serialize_act,
)
from dz_fastapi.services.one_c_vat_invoices import (
    apply_vat_invoice_result,
    set_vat_invoices_since,
    vat_invoice_jobs,
    vat_invoice_overview,
)
from dz_fastapi.services.receipt_expenses import (
    add_expense,
    apply_expense_result,
    expense_jobs,
    receipt_expenses,
    serialize_expense,
)
from dz_fastapi.services.relay_health import ODATA_BRIDGE_WORKER, record_relay_heartbeat

router = APIRouter(prefix="/odata-bridge", tags=["1c"])


def require_bridge_token(x_one_c_bridge_token: str = Header(default="")) -> None:
    token = os.getenv("ONE_C_ODATA_BRIDGE_TOKEN", "").strip()
    if len(token) < 32 or not hmac.compare_digest(
        token.encode("utf-8"), x_one_c_bridge_token.encode("utf-8")
    ):
        raise HTTPException(401, "Invalid OData bridge token")


def _latest_events():
    return (
        select(func.max(OneCExchangeEvent.id))
        .where(
            OneCExchangeEvent.entity_type.in_((*DOCUMENT_COLLECTIONS, "stock_document")),
            OneCExchangeEvent.event_type.in_(("posted", "cancelled")),
        )
        .group_by(OneCExchangeEvent.entity_type, OneCExchangeEvent.entity_id)
    )


def _candidate(event: OneCExchangeEvent) -> dict | None:
    payload = event.payload or {}
    collection = document_collection(event.entity_type, payload)
    if not collection or payload.get("document_id") is None:
        return None
    refs = [event_document_ref(event.entity_type, payload["document_id"], payload)]
    if event.ed_unf_ref and event.ed_unf_ref not in refs:
        try:
            refs.append(str(UUID(event.ed_unf_ref)))
        except ValueError:
            pass
    return {
        "event_id": event.id,
        "message_no": event.ed_message_no,
        "sent_at": event.ed_sent_at,
        "previous_received_at": event.ed_unf_received_at,
        "collection": collection,
        "refs": refs,
    }


@router.get("/pending", dependencies=[Depends(require_bridge_token)])
async def pending_observations(
    after_id: int = Query(0, ge=0),
    limit: int = Query(200, ge=1, le=500),
    include_reconciled: bool = False,
    recent: bool = False,
    session: AsyncSession = Depends(get_session),
):
    event = OneCExchangeEvent
    order = (event.ed_sent_at.desc(), event.id.desc()) if recent else (event.id,)
    rows = (await session.scalars(
        select(event).where(
            event.id.in_(_latest_events()),
            event.id > after_id,
            event.ed_message_no.is_not(None),
            event.ed_sent_at.is_not(None),
            event.ed_transport_confirmed_at.is_not(None),
            event.ed_excluded_at.is_(None),
            or_(
                include_reconciled,
                ~current_unf_answer(),
                event.ed_unf_posted.is_(None),
                (event.event_type == "posted") & event.ed_unf_posted.is_(False),
                (event.event_type == "cancelled") & event.ed_unf_posted.is_(True),
            ),
        ).order_by(*order).limit(limit)
    )).all()
    return {
        "items": [item for row in rows if (item := _candidate(row)) is not None],
        "next_after_id": rows[-1].id if not recent and len(rows) == limit else 0,
    }


class EventVersion(BaseModel):
    event_id: int = Field(gt=0)
    message_no: int
    sent_at: datetime
    previous_received_at: datetime | None = None


class AuditLine(BaseModel):
    ref: UUID | None = None
    quantity: Decimal | None = None
    price: Decimal | None = None
    amount: Decimal | None = None


class AuditDetails(BaseModel):
    party_ref: UUID | None = None
    contract_ref: UUID | None = None
    organization_ref: UUID | None = None
    basis_ref: UUID | None = None
    total: Decimal | None = None
    lines: list[AuditLine] | None = Field(default=None, max_length=10000)


class Observation(EventVersion):
    ref: UUID
    number: str = Field(max_length=50)
    date: datetime
    posted: StrictBool
    deleted: StrictBool
    audit: AuditDetails | None = None


class MissingObservation(EventVersion):
    reason: Literal["missing", "ambiguous"]


class Observations(BaseModel):
    items: list[Observation] = Field(max_length=500)
    missing: list[MissingObservation] = Field(default_factory=list, max_length=500)


async def _current_event(session: AsyncSession, observation: EventVersion):
    event = await session.get(OneCExchangeEvent, observation.event_id, with_for_update=True)
    if (
        event is None
        or event.ed_message_no != observation.message_no
        or event.ed_sent_at != observation.sent_at
        or event.ed_unf_received_at != observation.previous_received_at
        or event.ed_transport_confirmed_at is None
        or event.ed_excluded_at is not None
        or event.event_type not in {"posted", "cancelled"}
    ):
        return None
    latest = await session.scalar(select(func.max(OneCExchangeEvent.id)).where(
        OneCExchangeEvent.entity_type == event.entity_type,
        OneCExchangeEvent.entity_id == event.entity_id,
        OneCExchangeEvent.event_type.in_(("posted", "cancelled")),
    ))
    return event if latest == event.id else None


@router.post("/observations", dependencies=[Depends(require_bridge_token)])
async def apply_observations(body: Observations, session: AsyncSession = Depends(get_session)):
    await lock_enterprise_dispatch(session)
    applied = 0
    for observation in body.items:
        event = await _current_event(session, observation)
        candidate = _candidate(event) if event else None
        if not candidate or str(observation.ref) not in candidate["refs"]:
            continue
        document = {
            "ref": str(observation.ref),
            "number": observation.number,
            "date": observation.date.isoformat(),
            "posted": observation.posted,
            "deleted": observation.deleted,
        }
        event.ed_unf_ref = document["ref"]
        event.ed_unf_number = document["number"]
        event.ed_unf_date = _parse_date(document["date"])
        event.ed_unf_posted = observation.posted and not observation.deleted
        received_at = now_moscow()
        event.ed_unf_received_at = received_at
        await _apply_source_result(session, event, document, received_at)
        if observation.audit is not None:
            expected, source = await expected_for_event(session, event)
            actual = {**document, **observation.audit.model_dump(mode="json")}
            # OData date is in UNF local time and must not be UTC-converted.
            audit = reconcile_document(expected, actual, source)
            if expected and source == "sent_xml" and any(
                issue["field"] in {"party_ref", "contract_ref", "lines"}
                for issue in audit["issues"]
            ):
                resolved = await resolve_sent_reference_aliases(session, event, expected)
                if resolved != expected:
                    audit = reconcile_document(resolved, actual, source)
                    audit["verified_catalog_aliases"] = True
            event.ed_odata_audit = audit
            event.ed_odata_checked_at = received_at
        applied += 1
    for missing in body.missing:
        event = await _current_event(session, missing)
        if event is not None:
            event.ed_odata_audit = {"status": missing.reason, "issues": []}
            event.ed_odata_checked_at = now_moscow()
    await record_relay_heartbeat(session, worker=ODATA_BRIDGE_WORKER)
    await session.commit()
    return {"applied": applied, "skipped": len(body.items) - applied}


CatalogKind = Literal["organization", "counterparty", "contract", "product", "warehouse"]


class CatalogRow(BaseModel):
    ref: UUID
    code: str | None = Field(default=None, max_length=100)
    name: str | None = Field(default=None, max_length=512)
    inn: str | None = Field(default=None, max_length=32)
    kpp: str | None = Field(default=None, max_length=32)
    article: str | None = Field(default=None, max_length=255)
    owner: UUID | None = None
    organization: UUID | None = None
    role: str | None = Field(default=None, max_length=64)
    number: str | None = Field(default=None, max_length=100)
    date: str | None = Field(default=None, max_length=40)
    deleted: StrictBool
    folder: StrictBool = False


class CatalogPage(BaseModel):
    kind: CatalogKind
    scan: UUID
    offset: int = Field(ge=0)
    rows: list[CatalogRow] = Field(max_length=CATALOG_PAGE_SIZE)


@router.get("/catalog-jobs", dependencies=[Depends(require_bridge_token)])
async def get_catalog_jobs(session: AsyncSession = Depends(get_session)):
    return {"items": await catalog_jobs(session)}


@router.post("/catalog-page", dependencies=[Depends(require_bridge_token)])
async def receive_catalog_page(body: CatalogPage, session: AsyncSession = Depends(get_session)):
    await lock_enterprise_dispatch(session)
    try:
        result = await store_catalog_page(session, body.kind, str(body.scan), body.offset,
                                          [row.model_dump(mode="json") for row in body.rows])
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
    await session.commit()
    return result


@router.get("/reconciliation")
async def reconciliation_report(
    after_id: int = Query(default=0, ge=0),
    limit: int = Query(default=100, ge=1, le=500),
    status: Literal["matched", "different", "incomplete", "missing", "ambiguous"] | None = None,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    event = OneCExchangeEvent
    scope = (event.id.in_(_latest_events()), event.ed_message_no.is_not(None),
             event.ed_transport_confirmed_at.is_not(None), event.ed_excluded_at.is_(None))
    query = select(event).where(*scope, event.id > after_id,
                                event.ed_odata_checked_at.is_not(None))
    if status:
        query = query.where(event.ed_odata_audit["status"].as_string() == status)
    rows = (await session.scalars(query.order_by(event.id).limit(limit))).all()
    statuses = (await session.execute(select(
        event.ed_odata_audit["status"].as_string().label("audit_status"), func.count(event.id),
    ).where(*scope, event.ed_odata_checked_at.is_not(None))
        .group_by("audit_status"))).all()
    eligible = await session.scalar(select(func.count(event.id)).where(*scope))
    counts = dict(statuses)
    return {"catalogs": await catalog_status(session), "counts": counts,
            "eligible": eligible, "unchecked": max(0, eligible - sum(counts.values())),
            "items": [{"event_id": row.id, "entity_type": row.entity_type,
                       "entity_id": row.entity_id, "number": row.ed_unf_number,
                       "checked_at": row.ed_odata_checked_at, "audit": row.ed_odata_audit}
                      for row in rows],
            "next_after_id": rows[-1].id if len(rows) == limit else 0}


BalanceKind = Literal["warehouse_balance", "accounting_balance"]


class BalanceRow(BaseModel):
    product: UUID
    organization: UUID
    warehouse: UUID
    warehouse_type: str = Field(max_length=100)
    quantity: Decimal
    amount: Decimal | None = None
    net_amount: Decimal | None = None


class BalancePage(BaseModel):
    kind: BalanceKind
    scan: UUID
    offset: int = Field(ge=0)
    rows: list[BalanceRow] = Field(max_length=CATALOG_PAGE_SIZE)


@router.get("/balance-jobs", dependencies=[Depends(require_bridge_token)])
async def get_balance_jobs(session: AsyncSession = Depends(get_session)):
    await lock_enterprise_dispatch(session)
    result = await balance_jobs(session)
    await session.commit()
    return {"items": result}


@router.post("/balance-page", dependencies=[Depends(require_bridge_token)])
async def receive_balance_page(body: BalancePage, session: AsyncSession = Depends(get_session)):
    if body.kind == "accounting_balance" and any(
        row.amount is None or row.net_amount is None for row in body.rows
    ):
        raise HTTPException(422, "Missing accounting balance amounts")
    await lock_enterprise_dispatch(session)
    try:
        result = await store_balance_page(session, body.kind, str(body.scan), body.offset,
                                          [row.model_dump(mode="json") for row in body.rows])
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
    await session.commit()
    return result


@router.get("/balances")
async def get_balances(
    kind: BalanceKind = "warehouse_balance",
    offset: int = Query(default=0, ge=0),
    limit: int = Query(default=100, ge=1, le=300),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    return await balance_report(session, kind, offset, limit)


InboundKind = Literal[
    "inbound_sales", "inbound_receipts", "inbound_customer_order", "inbound_supplier_order",
    "inbound_stock_receipt", "inbound_stock_writeoff",
]


class InboundRow(BaseModel):
    ref: UUID
    number: str = Field(max_length=100)
    date: datetime
    posted: StrictBool
    deleted: StrictBool
    operation: str | None = Field(default=None, max_length=150)
    data: dict


class InboundPage(BaseModel):
    kind: InboundKind
    scan: UUID
    offset: int = Field(ge=0)
    rows: list[InboundRow] = Field(max_length=INBOUND_PAGE_SIZE)


class FinanceRow(BaseModel):
    ref: UUID
    name: str = Field(max_length=500)
    customer_debt: Decimal = Decimal("0")
    customer_advance: Decimal = Decimal("0")
    supplier_debt: Decimal = Decimal("0")
    supplier_advance: Decimal = Decimal("0")
    sales: Decimal = Decimal("0")
    cost: Decimal = Decimal("0")
    paid_in: Decimal = Decimal("0")
    paid_out: Decimal = Decimal("0")


class FinancePage(BaseModel):
    month_start: str = Field(max_length=32)
    rows: list[FinanceRow] = Field(max_length=5000)


@router.get("/finance-jobs", dependencies=[Depends(require_bridge_token)])
async def get_finance_jobs(session: AsyncSession = Depends(get_session)):
    return {"items": await finance_jobs(session)}


@router.post("/finance-page", dependencies=[Depends(require_bridge_token)])
async def receive_finance_page(body: FinancePage, session: AsyncSession = Depends(get_session)):
    await store_finance(
        session, body.month_start, [row.model_dump(mode="json") for row in body.rows]
    )
    await session.commit()
    return {"complete": True}


@router.get("/finance")
async def get_finance(
    session: AsyncSession = Depends(get_session), _: User = Depends(require_admin),
):
    return await finance_report(session)


class InvoiceResult(BaseModel):
    order_id: int
    number: str | None = Field(default=None, max_length=32)
    date: str | None = Field(default=None, max_length=32)
    amount: Decimal | None = None
    error: str | None = Field(default=None, max_length=2000)


@router.get("/invoice-jobs", dependencies=[Depends(require_bridge_token)])
async def get_invoice_jobs(session: AsyncSession = Depends(get_session)):
    return {"items": await invoice_jobs(session)}


@router.post("/invoice-result", dependencies=[Depends(require_bridge_token)])
async def receive_invoice_result(
    body: InvoiceResult, session: AsyncSession = Depends(get_session),
):
    await apply_invoice_result(session, body.model_dump(mode="json"))
    await session.commit()
    return {"complete": True}


class PaymentRow(BaseModel):
    order_id: int
    paid: float


class PaymentResult(BaseModel):
    rows: list[PaymentRow] = Field(max_length=500)


@router.get("/payment-jobs", dependencies=[Depends(require_bridge_token)])
async def get_payment_jobs(session: AsyncSession = Depends(get_session)):
    return {"items": await payment_jobs(session)}


@router.post("/payment-result", dependencies=[Depends(require_bridge_token)])
async def receive_payment_result(
    body: PaymentResult, session: AsyncSession = Depends(get_session),
):
    await apply_payments(session, [row.model_dump() for row in body.rows])
    await session.commit()
    return {"complete": True}


class ExpenseResult(BaseModel):
    id: int
    number: str | None = Field(default=None, max_length=32)
    error: str | None = Field(default=None, max_length=2000)


@router.get("/expense-jobs", dependencies=[Depends(require_bridge_token)])
async def get_expense_jobs(session: AsyncSession = Depends(get_session)):
    items = await expense_jobs(session)
    await session.commit()
    return {"items": items}


@router.post("/expense-result", dependencies=[Depends(require_bridge_token)])
async def receive_expense_result(
    body: ExpenseResult, session: AsyncSession = Depends(get_session),
):
    await apply_expense_result(session, body.model_dump(mode="json"))
    await session.commit()
    return {"complete": True}


class ExpenseRequest(BaseModel):
    amount: Decimal = Field(gt=0, lt=100000000)
    carrier_inn: str = Field(pattern=r"^(\d{10}|\d{12})$")
    vat_included: bool = True


@router.get("/receipts/{receipt_id}/expenses")
async def list_expenses(
    receipt_id: int, session: AsyncSession = Depends(get_session),
    _: User = Depends(get_current_user),
):
    return {"items": await receipt_expenses(session, receipt_id)}


@router.post("/receipts/{receipt_id}/expenses")
async def create_expense(
    receipt_id: int, body: ExpenseRequest, session: AsyncSession = Depends(get_session),
    _: User = Depends(get_current_user),
):
    try:
        row = await add_expense(session, receipt_id, **body.model_dump())
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    await session.commit()
    return serialize_expense(row)


class VatInvoiceResult(BaseModel):
    kind: Literal["shipment", "supplier_receipt"]
    source_id: int
    event_id: int
    status: Literal["done", "skipped", "removed", "error"]
    number: str | None = Field(default=None, max_length=32)
    date: str | None = Field(default=None, max_length=32)
    error: str | None = Field(default=None, max_length=2000)


@router.get("/vat-invoice-jobs", dependencies=[Depends(require_bridge_token)])
async def get_vat_invoice_jobs(session: AsyncSession = Depends(get_session)):
    return {"items": await vat_invoice_jobs(session)}


@router.post("/vat-invoice-result", dependencies=[Depends(require_bridge_token)])
async def receive_vat_invoice_result(
    body: VatInvoiceResult, session: AsyncSession = Depends(get_session),
):
    await apply_vat_invoice_result(session, body.model_dump(mode="json"))
    await session.commit()
    return {"complete": True}


class VatInvoiceSettings(BaseModel):
    since: date | None = None


@router.get("/vat-invoices")
async def get_vat_invoices(
    session: AsyncSession = Depends(get_session), _: User = Depends(require_admin),
):
    return await vat_invoice_overview(session)


@router.put("/vat-invoices")
async def put_vat_invoices(
    body: VatInvoiceSettings, session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        await set_vat_invoices_since(session, body.since)
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    await session.commit()
    return await vat_invoice_overview(session)


class OpeningDebtRow(BaseModel):
    inn: str = Field(pattern=r"^(\d{10}|\d{12})$")
    name: str = Field(default="", max_length=100)
    kind: Literal["customer_debt", "customer_advance", "supplier_debt", "supplier_advance"]
    amount: Decimal = Field(gt=0, lt=1000000000)


class OpeningDebts(BaseModel):
    on_date: date
    rows: list[OpeningDebtRow] = Field(max_length=2000)


class OpeningDebtResult(BaseModel):
    id: int
    number: str | None = Field(default=None, max_length=32)
    error: str | None = Field(default=None, max_length=20000)


@router.get("/opening-debt-jobs", dependencies=[Depends(require_bridge_token)])
async def get_opening_debt_jobs(session: AsyncSession = Depends(get_session)):
    return {"items": await debt_jobs(session)}


@router.post("/opening-debt-result", dependencies=[Depends(require_bridge_token)])
async def receive_opening_debt_result(
    body: OpeningDebtResult, session: AsyncSession = Depends(get_session),
):
    await apply_debt_result(session, body.model_dump(mode="json"))
    await session.commit()
    return {"complete": True}


@router.get("/opening-debts")
async def get_opening_debts(
    session: AsyncSession = Depends(get_session), _: User = Depends(require_admin),
):
    return await debts(session)


@router.put("/opening-debts")
async def put_opening_debts(
    body: OpeningDebts, session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        result = await save_debts(session, body.on_date, [row.model_dump() for row in body.rows])
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    await session.commit()
    return result


@router.post("/opening-debts/send")
async def post_opening_debts(
    session: AsyncSession = Depends(get_session), _: User = Depends(require_admin),
):
    try:
        result = await send_debts(session)
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    await session.commit()
    return result


class PriceResult(BaseModel):
    id: int
    offset: int = Field(ge=0)
    written: int = Field(default=0, ge=0)
    error: str | None = Field(default=None, max_length=2000)


@router.get("/price-jobs", dependencies=[Depends(require_bridge_token)])
async def get_price_jobs(session: AsyncSession = Depends(get_session)):
    return {"items": await price_jobs(session)}


@router.post("/price-result", dependencies=[Depends(require_bridge_token)])
async def receive_price_result(body: PriceResult, session: AsyncSession = Depends(get_session)):
    await apply_price_result(session, body.model_dump(mode="json"))
    await session.commit()
    return {"complete": True}


@router.get("/prices")
async def get_price_export(
    session: AsyncSession = Depends(get_session), _: User = Depends(require_admin),
):
    return serialize_export(await latest_export(session))


@router.post("/prices")
async def create_price_export(
    session: AsyncSession = Depends(get_session), _: User = Depends(require_admin),
):
    try:
        export = await request_export(session)
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    await session.commit()
    return serialize_export(export)


class ActRow(BaseModel):
    date: str | None = Field(default=None, max_length=32)
    number: str | None = Field(default=None, max_length=64)
    type: str | None = Field(default=None, max_length=100)
    debit: float = 0
    credit: float = 0


class ActResult(BaseModel):
    id: int
    opening: float = 0
    rows: list[ActRow] = Field(default_factory=list, max_length=5000)
    error: str | None = Field(default=None, max_length=2000)


@router.get("/act-jobs", dependencies=[Depends(require_bridge_token)])
async def get_act_jobs(session: AsyncSession = Depends(get_session)):
    return {"items": await act_jobs(session)}


@router.post("/act-result", dependencies=[Depends(require_bridge_token)])
async def receive_act_result(body: ActResult, session: AsyncSession = Depends(get_session)):
    await apply_act_result(session, body.model_dump(mode="json"))
    await session.commit()
    return {"complete": True}


class ActRequest(BaseModel):
    party_ref: str = Field(max_length=36)
    party_name: str = Field(max_length=255)
    date_from: date
    date_to: date


@router.post("/acts")
async def create_act(
    body: ActRequest, session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        act = await request_act(session, **body.model_dump())
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    await session.commit()
    return serialize_act(act)


@router.get("/acts/{act_id}")
async def get_act(
    act_id: int, session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    act = await session.get(OneCReconciliation, act_id)
    if act is None:
        raise HTTPException(status_code=404, detail="Акт не найден")
    return serialize_act(act)


@router.get("/acts/{act_id}/print")
async def print_act(
    act_id: int, session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        return HTMLResponse(await render_act(session, act_id))
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


class CorrectionResult(BaseModel):
    id: int
    number: str | None = Field(default=None, max_length=32)
    date: str | None = Field(default=None, max_length=32)
    error: str | None = Field(default=None, max_length=2000)


@router.get("/correction-jobs", dependencies=[Depends(require_bridge_token)])
async def get_correction_jobs(session: AsyncSession = Depends(get_session)):
    jobs = await correction_jobs(session)
    await session.commit()
    return {"items": jobs}


@router.post("/correction-result", dependencies=[Depends(require_bridge_token)])
async def receive_correction_result(
    body: CorrectionResult, session: AsyncSession = Depends(get_session),
):
    await apply_correction_result(session, body.model_dump(mode="json"))
    await session.commit()
    return {"complete": True}


@router.get("/inbound-jobs", dependencies=[Depends(require_bridge_token)])
async def get_inbound_jobs(session: AsyncSession = Depends(get_session)):
    return {"items": await inbound_jobs(session)}


@router.post("/inbound-page", dependencies=[Depends(require_bridge_token)])
async def receive_inbound_page(body: InboundPage, session: AsyncSession = Depends(get_session)):
    await lock_enterprise_dispatch(session)
    try:
        result = await store_inbound_page(session, body.kind, str(body.scan), body.offset,
                                          [row.model_dump(mode="json") for row in body.rows])
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
    await session.commit()
    return result


@router.get("/inbound")
async def get_inbound(
    kind: InboundKind = "inbound_sales",
    offset: int = Query(default=0, ge=0),
    limit: int = Query(default=30, ge=1, le=100),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    return {**await inbound_report(session, kind, offset, limit),
            "auto_import_enabled": auto_import_enabled()}


@router.get("/inbound/{kind}/{ref}")
async def get_inbound_document(
    kind: InboundKind, ref: UUID, session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    row = await inbound_document(session, kind, str(ref))
    if row is None:
        raise HTTPException(404, "Документ УНФ не найден")
    return {**row.data, "directory": await inbound_directory(session, row.data["data"])}


class ImportInboundReturn(BaseModel):
    basis_id: int = Field(gt=0)


@router.post("/inbound/{kind}/{ref}/return")
async def create_inbound_return(
    kind: InboundKind, ref: UUID, body: ImportInboundReturn,
    session: AsyncSession = Depends(get_session), user: User = Depends(require_admin),
):
    await lock_enterprise_dispatch(session)
    try:
        result = await import_unf_document(session, kind, str(ref), user.id, body.basis_id)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    await session.commit()
    return result


@router.get("/numbering")
async def get_unf_numbering(_: User = Depends(require_admin)):
    return {"enabled": unf_numbering_enabled()}


class NumberingPilot(BaseModel):
    enabled: StrictBool


@router.patch("/numbering/pilot/{shipment_id}")
async def set_numbering_pilot(
    shipment_id: int,
    body: NumberingPilot,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    shipment = await session.scalar(select(ShipmentDocument).where(
        ShipmentDocument.id == shipment_id
    ).with_for_update(of=ShipmentDocument))
    if shipment is None:
        raise HTTPException(404, "Реализация не найдена")
    if (shipment.status != ShipmentDocumentStatus.DRAFT or shipment.number_assigned_at
            or shipment.external_id or shipment.source_diadoc_document_id
            or shipment.upd_emailed_at):
        raise HTTPException(409, "Выберите новую реализацию без присвоенного учётного номера")
    existing = await session.scalar(select(OneCExchangeEvent.id).where(
        OneCExchangeEvent.entity_type == "shipment",
        OneCExchangeEvent.entity_id == shipment_id,
    ).limit(1))
    diadoc = await session.scalar(select(DiadocOutgoingDocument.id).where(
        DiadocOutgoingDocument.source_type == "shipment_document",
        DiadocOutgoingDocument.source_id == shipment_id,
    ).limit(1))
    if existing is not None or diadoc is not None:
        raise HTTPException(409, "Реализация уже зарегистрирована в обмене или Диадоке")
    shipment.unf_numbering_requested = body.enabled
    await session.commit()
    return {"shipment_id": shipment_id, "enabled": body.enabled}


@router.post("/inbound-auto-returns", dependencies=[Depends(require_bridge_token)])
async def auto_import_unf_returns(session: AsyncSession = Depends(get_session)):
    await lock_enterprise_dispatch(session)
    result = await import_ready_returns(session)
    await session.commit()
    return result


@router.post("/inbound/{kind}/{ref}/import")
async def create_inbound_document(
    kind: InboundKind, ref: UUID,
    session: AsyncSession = Depends(get_session), user: User = Depends(require_admin),
):
    await lock_enterprise_dispatch(session)
    try:
        result = await import_unf_document(session, kind, str(ref), user.id)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    await session.commit()
    return result


@router.post("/inbound-auto-documents", dependencies=[Depends(require_bridge_token)])
async def auto_import_unf_documents(session: AsyncSession = Depends(get_session)):
    await lock_enterprise_dispatch(session)
    result = await import_ready_documents(session)
    await session.commit()
    return result


@router.get("/write-jobs", dependencies=[Depends(require_bridge_token)])
async def get_write_jobs(session: AsyncSession = Depends(get_session)):
    await lock_enterprise_dispatch(session)
    jobs = await write_jobs(session)
    await session.commit()
    return {"items": jobs}


class WriteResult(BaseModel):
    event_id: int = Field(gt=0)
    ref: UUID | None = None
    number: str | None = Field(default=None, max_length=50)
    date: str | None = Field(default=None, max_length=40)
    posted: StrictBool = False
    error: str | None = Field(default=None, max_length=2000)


@router.post("/write-result", dependencies=[Depends(require_bridge_token)])
async def receive_write_result(body: WriteResult, session: AsyncSession = Depends(get_session)):
    await lock_enterprise_dispatch(session)
    applied = await apply_write_result(
        session, event_id=body.event_id, ref=str(body.ref) if body.ref else None,
        number=body.number, date=body.date, posted=body.posted, error=body.error,
    )
    await session.commit()
    return {"applied": applied}


@router.get("/revision-jobs", dependencies=[Depends(require_bridge_token)])
async def get_revision_jobs(session: AsyncSession = Depends(get_session)):
    await lock_enterprise_dispatch(session)
    jobs = await revision_jobs(session)
    await session.commit()
    return {"items": jobs}


class RevisionResult(WriteResult):
    done: StrictBool = False


@router.post("/revision-result", dependencies=[Depends(require_bridge_token)])
async def receive_revision_result(
    body: RevisionResult, session: AsyncSession = Depends(get_session),
):
    await lock_enterprise_dispatch(session)
    applied = await apply_revision_result(
        session, event_id=body.event_id, ref=str(body.ref) if body.ref else None,
        number=body.number, date=body.date, posted=body.posted, done=body.done,
        error=body.error,
    )
    await session.commit()
    return {"applied": applied}

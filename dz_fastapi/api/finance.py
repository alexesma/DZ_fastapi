"""API routes for financial documents: invoices, payments, bank statements."""

import logging
from datetime import date
from decimal import Decimal
from typing import List, Literal, Optional

from fastapi import APIRouter, Body, Depends, File, HTTPException, Query, UploadFile, status
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.api.deps import require_admin
from dz_fastapi.core.db import get_session
from dz_fastapi.crud.finance import (
    add_invoice_item,
    create_customer_payment,
    create_invoice,
    create_supplier_document,
    create_supplier_payment,
    delete_customer_payment,
    delete_invoice,
    delete_invoice_item,
    delete_supplier_document,
    delete_supplier_payment,
    document_owed,
    get_creditors_report,
    get_customer_debt,
    get_customer_payment,
    get_debtors_report,
    get_invoice,
    get_invoice_item,
    get_supplier_document,
    get_supplier_payment,
    list_customer_payments,
    list_invoices,
    list_supplier_documents,
    list_supplier_payments,
    update_customer_payment,
    update_invoice,
    update_invoice_item,
    update_supplier_document,
    update_supplier_payment,
)
from dz_fastapi.models.finance import BankAccount, DebtAdjustment, InvoiceStatus
from dz_fastapi.models.partner import Customer, Provider
from dz_fastapi.models.user import User
from dz_fastapi.schemas.finance import (
    AutoMatchResult,
    BankAccountCreate,
    BankAccountOut,
    BankAccountUpdate,
    BankCategoryCreate,
    BankCategoryOut,
    BankCategoryRuleOut,
    BankCategoryUpdate,
    BankStatementOut,
    BankTransactionAssignRequest,
    BankTransactionAssignResult,
    BankTransactionCategorizeRequest,
    BankTransactionCategorizeResult,
    BankTransactionMatchRequest,
    BankTransactionOut,
    CategoryAnalyticsOut,
    CustomerDebtOut,
    CustomerPaymentCreate,
    CustomerPaymentOut,
    CustomerPaymentUpdate,
    DepositSummaryOut,
    PartnerSuggestion,
    PaymentInvoiceCreate,
    PaymentInvoiceItemCreate,
    PaymentInvoiceItemOut,
    PaymentInvoiceItemUpdate,
    PaymentInvoiceListOut,
    PaymentInvoiceOut,
    PaymentInvoiceUpdate,
    ProviderDebtOut,
    ReconciliationActLineOut,
    ReconciliationActOut,
    SupplierDocumentCreate,
    SupplierDocumentOut,
    SupplierDocumentUpdate,
    SupplierPaymentCreate,
    SupplierPaymentOut,
    SupplierPaymentUpdate,
)
from dz_fastapi.services import finance_ledger
from dz_fastapi.services.credit_control import (
    CreditLimitExceeded,
    ReconciliationAct,
    ReconciliationActLine,
    assert_customer_credit_available,
    render_reconciliation_act_html,
)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/finance", tags=["Finance"])


def _invoice_pending_amount(data: PaymentInvoiceCreate) -> Decimal:
    if not data.items:
        return Decimal(str(data.total_amount or 0))
    total = Decimal("0.00")
    for item in data.items:
        quantity = Decimal(str(item.quantity or 0))
        unit_price = Decimal(str(item.unit_price or 0))
        vat_rate = Decimal(str(item.vat_rate or 0))
        total += unit_price * quantity * (Decimal("1") + vat_rate / Decimal("100"))
    return total.quantize(Decimal("0.01"))


# ──────────────────────────────────────────────────────────────────────────────
# PaymentInvoice (Счёт на оплату)
# ──────────────────────────────────────────────────────────────────────────────


@router.post(
    "/invoices",
    response_model=PaymentInvoiceOut,
    status_code=status.HTTP_201_CREATED,
    summary="Создать счёт на оплату",
)
async def create_invoice_endpoint(
    data: PaymentInvoiceCreate,
    session: AsyncSession = Depends(get_session),
):
    customer_result = await session.execute(
        select(Customer).where(Customer.id == data.customer_id)
    )
    customer = customer_result.scalar_one_or_none()
    if not customer:
        raise HTTPException(status_code=404, detail="Клиент не найден")
    try:
        await assert_customer_credit_available(
            session,
            customer_id=data.customer_id,
            pending_amount=_invoice_pending_amount(data),
        )
    except CreditLimitExceeded as exc:
        raise HTTPException(status_code=409, detail=exc.to_detail()) from exc
    return await create_invoice(session, data)


@router.get(
    "/invoices",
    response_model=List[PaymentInvoiceListOut],
    summary="Список счетов на оплату",
)
async def list_invoices_endpoint(
    customer_id: Optional[int] = Query(default=None),
    invoice_status: Optional[InvoiceStatus] = Query(
        default=None, alias="status"
    ),
    date_from: Optional[date] = Query(default=None),
    date_to: Optional[date] = Query(default=None),
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=100, ge=1, le=500),
    session: AsyncSession = Depends(get_session),
):
    invoices = await list_invoices(
        session,
        customer_id=customer_id,
        status=invoice_status,
        date_from=date_from,
        date_to=date_to,
        skip=skip,
        limit=limit,
    )
    result = []
    for inv in invoices:
        item = PaymentInvoiceListOut.model_validate(inv)
        if inv.customer:
            item.customer_name = inv.customer.name
        result.append(item)
    return result


@router.get(
    "/invoices/{invoice_id}",
    response_model=PaymentInvoiceOut,
    summary="Счёт на оплату по ID",
)
async def get_invoice_endpoint(
    invoice_id: int,
    session: AsyncSession = Depends(get_session),
):
    invoice = await get_invoice(session, invoice_id)
    if not invoice:
        raise HTTPException(status_code=404, detail="Счёт не найден")
    return invoice


@router.patch(
    "/invoices/{invoice_id}",
    response_model=PaymentInvoiceOut,
    summary="Обновить счёт на оплату",
)
async def update_invoice_endpoint(
    invoice_id: int,
    data: PaymentInvoiceUpdate,
    session: AsyncSession = Depends(get_session),
):
    invoice = await get_invoice(session, invoice_id)
    if not invoice:
        raise HTTPException(status_code=404, detail="Счёт не найден")
    return await update_invoice(session, invoice, data)


@router.delete(
    "/invoices/{invoice_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Удалить счёт на оплату",
)
async def delete_invoice_endpoint(
    invoice_id: int,
    session: AsyncSession = Depends(get_session),
):
    invoice = await get_invoice(session, invoice_id)
    if not invoice:
        raise HTTPException(status_code=404, detail="Счёт не найден")
    if invoice.status not in (InvoiceStatus.DRAFT, InvoiceStatus.CANCELLED):
        raise HTTPException(
            status_code=400,
            detail="Удалить можно только счета в статусе DRAFT или CANCELLED",
        )
    await delete_invoice(session, invoice)


# ──────────────────────────────────────────────────────────────────────────────
# PaymentInvoiceItem (Позиции счёта)
# ──────────────────────────────────────────────────────────────────────────────


@router.get(
    "/invoices/{invoice_id}/items",
    response_model=List[PaymentInvoiceItemOut],
    summary="Позиции счёта",
)
async def list_invoice_items_endpoint(
    invoice_id: int,
    session: AsyncSession = Depends(get_session),
):
    invoice = await get_invoice(session, invoice_id)
    if not invoice:
        raise HTTPException(status_code=404, detail="Счёт не найден")
    return invoice.items


@router.post(
    "/invoices/{invoice_id}/items",
    response_model=PaymentInvoiceItemOut,
    status_code=status.HTTP_201_CREATED,
    summary="Добавить позицию к счёту",
)
async def add_invoice_item_endpoint(
    invoice_id: int,
    data: PaymentInvoiceItemCreate,
    session: AsyncSession = Depends(get_session),
):
    invoice = await get_invoice(session, invoice_id)
    if not invoice:
        raise HTTPException(status_code=404, detail="Счёт не найден")
    return await add_invoice_item(session, invoice, data)


@router.patch(
    "/invoices/{invoice_id}/items/{item_id}",
    response_model=PaymentInvoiceItemOut,
    summary="Обновить позицию счёта",
)
async def update_invoice_item_endpoint(
    invoice_id: int,
    item_id: int,
    data: PaymentInvoiceItemUpdate,
    session: AsyncSession = Depends(get_session),
):
    item = await get_invoice_item(session, item_id)
    if not item or item.invoice_id != invoice_id:
        raise HTTPException(status_code=404, detail="Позиция не найдена")
    return await update_invoice_item(session, item, data)


@router.delete(
    "/invoices/{invoice_id}/items/{item_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Удалить позицию счёта",
)
async def delete_invoice_item_endpoint(
    invoice_id: int,
    item_id: int,
    session: AsyncSession = Depends(get_session),
):
    item = await get_invoice_item(session, item_id)
    if not item or item.invoice_id != invoice_id:
        raise HTTPException(status_code=404, detail="Позиция не найдена")
    await delete_invoice_item(session, item)


# ──────────────────────────────────────────────────────────────────────────────
# CustomerPayment (Оплата от клиента)
# ──────────────────────────────────────────────────────────────────────────────


@router.post(
    "/customer-payments",
    response_model=CustomerPaymentOut,
    status_code=status.HTTP_201_CREATED,
    summary="Зарегистрировать оплату от клиента",
)
async def create_customer_payment_endpoint(
    data: CustomerPaymentCreate,
    session: AsyncSession = Depends(get_session),
):
    return await create_customer_payment(session, data)


@router.get(
    "/customer-payments",
    response_model=List[CustomerPaymentOut],
    summary="Список оплат от клиентов",
)
async def list_customer_payments_endpoint(
    customer_id: Optional[int] = Query(default=None),
    invoice_id: Optional[int] = Query(default=None),
    date_from: Optional[date] = Query(default=None),
    date_to: Optional[date] = Query(default=None),
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=100, ge=1, le=500),
    session: AsyncSession = Depends(get_session),
):
    payments = await list_customer_payments(
        session,
        customer_id=customer_id,
        invoice_id=invoice_id,
        date_from=date_from,
        date_to=date_to,
        skip=skip,
        limit=limit,
    )
    result = []
    for p in payments:
        item = CustomerPaymentOut.model_validate(p)
        if p.customer:
            item.customer_name = p.customer.name
        result.append(item)
    return result


@router.get(
    "/customer-payments/{payment_id}",
    response_model=CustomerPaymentOut,
    summary="Оплата клиента по ID",
)
async def get_customer_payment_endpoint(
    payment_id: int,
    session: AsyncSession = Depends(get_session),
):
    payment = await get_customer_payment(session, payment_id)
    if not payment:
        raise HTTPException(status_code=404, detail="Оплата не найдена")
    return payment


@router.patch(
    "/customer-payments/{payment_id}",
    response_model=CustomerPaymentOut,
    summary="Обновить оплату клиента",
)
async def update_customer_payment_endpoint(
    payment_id: int,
    data: CustomerPaymentUpdate,
    session: AsyncSession = Depends(get_session),
):
    payment = await get_customer_payment(session, payment_id)
    if not payment:
        raise HTTPException(status_code=404, detail="Оплата не найдена")
    return await update_customer_payment(session, payment, data)


@router.delete(
    "/customer-payments/{payment_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Удалить оплату клиента",
)
async def delete_customer_payment_endpoint(
    payment_id: int,
    session: AsyncSession = Depends(get_session),
):
    payment = await get_customer_payment(session, payment_id)
    if not payment:
        raise HTTPException(status_code=404, detail="Оплата не найдена")
    await delete_customer_payment(session, payment)


# ──────────────────────────────────────────────────────────────────────────────
# SupplierPayment (Оплата поставщику)
# ──────────────────────────────────────────────────────────────────────────────


@router.post(
    "/supplier-payments",
    response_model=SupplierPaymentOut,
    status_code=status.HTTP_201_CREATED,
    summary="Зарегистрировать оплату поставщику",
)
async def create_supplier_payment_endpoint(
    data: SupplierPaymentCreate,
    session: AsyncSession = Depends(get_session),
):
    return await create_supplier_payment(session, data)


@router.get(
    "/supplier-payments",
    response_model=List[SupplierPaymentOut],
    summary="Список оплат поставщикам",
)
async def list_supplier_payments_endpoint(
    provider_id: Optional[int] = Query(default=None),
    supplier_order_id: Optional[int] = Query(default=None),
    date_from: Optional[date] = Query(default=None),
    date_to: Optional[date] = Query(default=None),
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=100, ge=1, le=500),
    session: AsyncSession = Depends(get_session),
):
    payments = await list_supplier_payments(
        session,
        provider_id=provider_id,
        supplier_order_id=supplier_order_id,
        date_from=date_from,
        date_to=date_to,
        skip=skip,
        limit=limit,
    )
    result = []
    for p in payments:
        item = SupplierPaymentOut.model_validate(p)
        if p.provider:
            item.provider_name = p.provider.name
        result.append(item)
    return result


@router.get(
    "/supplier-payments/{payment_id}",
    response_model=SupplierPaymentOut,
    summary="Оплата поставщику по ID",
)
async def get_supplier_payment_endpoint(
    payment_id: int,
    session: AsyncSession = Depends(get_session),
):
    payment = await get_supplier_payment(session, payment_id)
    if not payment:
        raise HTTPException(status_code=404, detail="Оплата не найдена")
    return payment


@router.patch(
    "/supplier-payments/{payment_id}",
    response_model=SupplierPaymentOut,
    summary="Обновить оплату поставщику",
)
async def update_supplier_payment_endpoint(
    payment_id: int,
    data: SupplierPaymentUpdate,
    session: AsyncSession = Depends(get_session),
):
    payment = await get_supplier_payment(session, payment_id)
    if not payment:
        raise HTTPException(status_code=404, detail="Оплата не найдена")
    return await update_supplier_payment(session, payment, data)


@router.delete(
    "/supplier-payments/{payment_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Удалить оплату поставщику",
)
async def delete_supplier_payment_endpoint(
    payment_id: int,
    session: AsyncSession = Depends(get_session),
):
    payment = await get_supplier_payment(session, payment_id)
    if not payment:
        raise HTTPException(status_code=404, detail="Оплата не найдена")
    await delete_supplier_payment(session, payment)


# ──────────────────────────────────────────────────────────────────────────────
# Invoice print & email
# ──────────────────────────────────────────────────────────────────────────────


@router.get(
    "/invoices/{invoice_id}/print",
    response_class=HTMLResponse,
    summary="HTML-версия счёта для печати / сохранения PDF",
)
async def print_invoice_endpoint(
    invoice_id: int,
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.services.finance import render_invoice_html

    invoice = await get_invoice(session, invoice_id)
    if not invoice:
        raise HTTPException(status_code=404, detail="Счёт не найден")
    html = await render_invoice_html(session, invoice)
    return HTMLResponse(content=html)


@router.post(
    "/invoices/{invoice_id}/send-email",
    status_code=status.HTTP_200_OK,
    summary="Отправить счёт клиенту по email",
)
async def send_invoice_email_endpoint(
    invoice_id: int,
    to_email: Optional[str] = Body(default=None, embed=True),
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.services.finance import send_invoice_email

    invoice = await get_invoice(session, invoice_id)
    if not invoice:
        raise HTTPException(status_code=404, detail="Счёт не найден")
    ok = await send_invoice_email(session, invoice, to_email=to_email)
    if not ok:
        raise HTTPException(
            status_code=500,
            detail="Не удалось отправить письмо. Проверьте настройки почты.",
        )
    return {"detail": "Счёт отправлен"}


# ──────────────────────────────────────────────────────────────────────────────
# Debt / Reports
# ──────────────────────────────────────────────────────────────────────────────


@router.get(
    "/debtors",
    response_model=List[CustomerDebtOut],
    summary="Отчёт по дебиторской задолженности",
)
async def debtors_report_endpoint(
    only_overdue: bool = Query(
        default=False, description="Только просроченная задолженность"
    ),
    session: AsyncSession = Depends(get_session),
):
    return await get_debtors_report(session, only_overdue=only_overdue)


@router.get(
    "/debtors/{customer_id}",
    response_model=CustomerDebtOut,
    summary="Задолженность конкретного клиента",
)
async def customer_debt_endpoint(
    customer_id: int,
    session: AsyncSession = Depends(get_session),
):
    result = await get_customer_debt(session, customer_id)
    if not result:
        raise HTTPException(status_code=404, detail="Клиент не найден")
    return result


def _reconciliation_act_to_out(act) -> ReconciliationActOut:
    return ReconciliationActOut(
        customer_id=act.customer_id,
        customer_name=act.customer_name,
        date_from=act.date_from,
        date_to=act.date_to,
        opening_balance=act.opening_balance,
        debit_turnover=act.debit_turnover,
        credit_turnover=act.credit_turnover,
        closing_balance=act.closing_balance,
        lines=[
            ReconciliationActLineOut(
                operation_date=line.operation_date,
                operation_type=line.operation_type,
                document_number=line.document_number,
                description=line.description,
                debit=line.debit,
                credit=line.credit,
                balance=line.balance,
            )
            for line in act.lines
        ],
    )


async def _ledger_act(
    session: AsyncSession,
    kind: str,
    party_id: int,
    date_from: Optional[date],
    date_to: Optional[date],
    company_id: Optional[int],
) -> ReconciliationAct:
    model = Customer if kind == finance_ledger.CUSTOMER else Provider
    party = await session.get(model, party_id)
    if party is None:
        raise HTTPException(status_code=404, detail="Контрагент не найден")
    rows = await finance_ledger.movements(
        session, kind, party_id=party_id, company_id=company_id
    )
    rows.sort(key=lambda row: (row.day, row.operation == "payment"))
    titles = {
        "shipment": "Отгрузка", "receipt": "Приход", "return": "Возврат",
        "payment": "Оплата", "adjustment": "Поправка долга",
    }
    opening = sum(
        (row.amount for row in rows if date_from and row.day < date_from), Decimal("0.00")
    )
    balance, lines = opening, []
    for row in rows:
        if (date_from and row.day < date_from) or (date_to and row.day > date_to):
            continue
        balance += row.amount
        lines.append(ReconciliationActLine(
            operation_date=row.day,
            operation_type="payment" if row.operation == "payment" else "invoice",
            document_number=row.number,
            description=titles[row.operation],
            debit=max(row.amount, Decimal("0.00")),
            credit=max(-row.amount, Decimal("0.00")),
            balance=balance,
        ))
    return ReconciliationAct(
        customer_id=party_id,
        customer_name=str(party.name or ""),
        date_from=date_from,
        date_to=date_to,
        opening_balance=opening,
        debit_turnover=sum((line.debit for line in lines), Decimal("0.00")),
        credit_turnover=sum((line.credit for line in lines), Decimal("0.00")),
        closing_balance=balance,
        lines=lines,
    )


@router.get(
    "/customers/{customer_id}/reconciliation-act",
    response_model=ReconciliationActOut,
    summary="Акт сверки взаиморасчётов с клиентом",
)
async def customer_reconciliation_act_endpoint(
    customer_id: int,
    date_from: Optional[date] = Query(default=None),
    date_to: Optional[date] = Query(default=None),
    company_id: Optional[int] = Query(default=None),
    session: AsyncSession = Depends(get_session),
):
    return _reconciliation_act_to_out(await _ledger_act(
        session, finance_ledger.CUSTOMER, customer_id, date_from, date_to, company_id
    ))


@router.get(
    "/customers/{customer_id}/reconciliation-act/print",
    response_class=HTMLResponse,
    summary="Печатная форма акта сверки",
)
async def customer_reconciliation_act_print_endpoint(
    customer_id: int,
    date_from: Optional[date] = Query(default=None),
    date_to: Optional[date] = Query(default=None),
    company_id: Optional[int] = Query(default=None),
    session: AsyncSession = Depends(get_session),
):
    return HTMLResponse(render_reconciliation_act_html(await _ledger_act(
        session, finance_ledger.CUSTOMER, customer_id, date_from, date_to, company_id
    )))


# ── Долги по документам, фирмы и прибыль ─────────────────────────────────────


LedgerKind = Literal["customer", "provider"]


class DebtAdjustmentIn(BaseModel):
    kind: LedgerKind
    party_id: int
    balance: Decimal = Field(description="Каким долг должен быть на дату")
    on_date: date
    company_id: Optional[int] = None
    comment: Optional[str] = Field(default=None, max_length=500)


class AccountCompanyIn(BaseModel):
    company_id: Optional[int] = None


@router.get("/ledger/companies")
async def ledger_companies(session: AsyncSession = Depends(get_session)):
    main, companies = await finance_ledger.companies(session)
    accounts = (await session.scalars(select(BankAccount).order_by(BankAccount.id))).all()
    return {
        "companies": companies,
        "accounts": [
            {"id": row.id, "number": row.account_number, "bank": row.bank_name,
             "company_id": row.company_profile_id or main}
            for row in accounts
        ],
    }


@router.put("/ledger/accounts/{account_id}", dependencies=[Depends(require_admin)])
async def set_account_company(
    account_id: int, data: AccountCompanyIn, session: AsyncSession = Depends(get_session)
):
    account = await session.get(BankAccount, account_id)
    if account is None:
        raise HTTPException(status_code=404, detail="Счёт не найден")
    main, companies = await finance_ledger.companies(session)
    if data.company_id not in {row["id"] for row in companies}:
        raise HTTPException(status_code=422, detail="Фирма не найдена")
    account.company_profile_id = None if data.company_id == main else data.company_id
    await session.commit()
    return {"ok": True}


@router.get("/ledger/debts")
async def ledger_debts(
    kind: LedgerKind = Query(default="customer"),
    company_id: Optional[int] = Query(default=None),
    session: AsyncSession = Depends(get_session),
):
    return await finance_ledger.debts(session, kind, company_id)


@router.get("/ledger/act")
async def ledger_act(
    kind: LedgerKind,
    party_id: int,
    company_id: Optional[int] = Query(default=None),
    session: AsyncSession = Depends(get_session),
):
    return _reconciliation_act_to_out(
        await _ledger_act(session, kind, party_id, None, None, company_id)
    )


@router.post("/ledger/adjustments", status_code=status.HTTP_201_CREATED)
async def create_debt_adjustment(
    data: DebtAdjustmentIn,
    session: AsyncSession = Depends(get_session),
    user: User = Depends(require_admin),
):
    try:
        row = await finance_ledger.adjust_to_balance(
            session, kind=data.kind, party_id=data.party_id, balance=data.balance,
            on_date=data.on_date, company_id=data.company_id, comment=data.comment,
            user_id=user.id,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    await session.commit()
    return {"id": row.id, "amount": row.amount}


@router.get("/ledger/adjustments")
async def list_debt_adjustments(
    kind: LedgerKind,
    party_id: int,
    session: AsyncSession = Depends(get_session),
):
    column = (DebtAdjustment.customer_id if kind == "customer"
              else DebtAdjustment.provider_id)
    rows = (await session.scalars(
        select(DebtAdjustment).where(column == party_id).order_by(DebtAdjustment.id.desc())
    )).all()
    return [{"id": row.id, "date": row.adjustment_date, "amount": row.amount,
             "comment": row.comment} for row in rows]


@router.delete("/ledger/adjustments/{adjustment_id}", dependencies=[Depends(require_admin)])
async def delete_debt_adjustment(
    adjustment_id: int, session: AsyncSession = Depends(get_session)
):
    row = await session.get(DebtAdjustment, adjustment_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Поправка не найдена")
    await session.delete(row)
    await session.commit()
    return {"ok": True}


@router.get("/ledger/profit")
async def ledger_profit(
    company_id: Optional[int] = Query(default=None),
    session: AsyncSession = Depends(get_session),
):
    return await finance_ledger.profit_by_month(session, company_id)


def _supplier_document_out(document, paid: Decimal) -> SupplierDocumentOut:
    from dz_fastapi.core.time import now_moscow

    owed, overdue = document_owed(document, paid, now_moscow().date())
    out = SupplierDocumentOut.model_validate(document)
    out.provider_name = document.provider.name if document.provider else None
    out.paid = paid
    out.owed = owed
    out.is_overdue = overdue
    return out


@router.get(
    "/supplier-documents",
    response_model=List[SupplierDocumentOut],
    summary="Входящие документы поставщиков (счета, акты)",
)
async def list_supplier_documents_endpoint(
    provider_id: Optional[int] = Query(default=None),
    status_filter: Optional[str] = Query(default=None, alias="status"),
    doc_type: Optional[str] = Query(default=None),
    only_unpaid: bool = Query(default=False),
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=100, ge=1, le=500),
    session: AsyncSession = Depends(get_session),
):
    rows = await list_supplier_documents(
        session,
        provider_id=provider_id,
        status=status_filter,
        doc_type=doc_type,
        only_unpaid=only_unpaid,
        skip=skip,
        limit=limit,
    )
    return [_supplier_document_out(doc, paid) for doc, paid in rows]


@router.post(
    "/supplier-documents",
    response_model=SupplierDocumentOut,
    status_code=status.HTTP_201_CREATED,
    summary="Добавить входящий документ поставщика",
)
async def create_supplier_document_endpoint(
    data: SupplierDocumentCreate,
    session: AsyncSession = Depends(get_session),
):
    document = await create_supplier_document(session, data)
    return _supplier_document_out(document, Decimal("0.00"))


@router.patch(
    "/supplier-documents/{document_id}",
    response_model=SupplierDocumentOut,
    summary="Изменить входящий документ поставщика",
)
async def update_supplier_document_endpoint(
    document_id: int,
    data: SupplierDocumentUpdate,
    session: AsyncSession = Depends(get_session),
):
    document = await get_supplier_document(session, document_id)
    if document is None:
        raise HTTPException(status_code=404, detail="Документ не найден")
    document = await update_supplier_document(session, document, data)
    rows = await list_supplier_documents(
        session, provider_id=document.provider_id, limit=500
    )
    paid = next((p for d, p in rows if d.id == document.id), Decimal("0.00"))
    return _supplier_document_out(document, paid)


@router.delete(
    "/supplier-documents/{document_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Удалить входящий документ поставщика",
)
async def delete_supplier_document_endpoint(
    document_id: int,
    session: AsyncSession = Depends(get_session),
):
    document = await get_supplier_document(session, document_id)
    if document is None:
        raise HTTPException(status_code=404, detail="Документ не найден")
    await delete_supplier_document(session, document)


@router.get(
    "/creditors",
    response_model=List[ProviderDebtOut],
    summary="Отчёт по кредиторской задолженности (к оплате поставщикам)",
)
async def creditors_report_endpoint(
    only_owed: bool = Query(
        default=False, description="Только поставщики с долгом"
    ),
    session: AsyncSession = Depends(get_session),
):
    return await get_creditors_report(session, only_owed=only_owed)


# ──────────────────────────────────────────────────────────────────────────────
# BankAccount — расчётные счета организации
# ──────────────────────────────────────────────────────────────────────────────


@router.get(
    "/bank-accounts",
    response_model=List[BankAccountOut],
    summary="Расчётные счета",
)
async def list_bank_accounts(session: AsyncSession = Depends(get_session)):
    from dz_fastapi.models.finance import BankAccount

    result = await session.execute(
        select(BankAccount).order_by(BankAccount.id)
    )
    return result.scalars().all()


@router.post(
    "/bank-accounts",
    response_model=BankAccountOut,
    status_code=status.HTTP_201_CREATED,
    summary="Добавить расчётный счёт",
)
async def create_bank_account(
    data: BankAccountCreate,
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.models.finance import BankAccount

    acc = BankAccount(**data.model_dump())
    session.add(acc)
    await session.commit()
    await session.refresh(acc)
    return acc


@router.patch(
    "/bank-accounts/{account_id}",
    response_model=BankAccountOut,
    summary="Изменить расчётный счёт (название банка, БИК, описание)",
)
async def update_bank_account(
    account_id: int,
    data: BankAccountUpdate,
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.models.finance import BankAccount

    acc = await session.get(BankAccount, account_id)
    if not acc:
        raise HTTPException(status_code=404, detail="Счёт не найден")
    for key, value in data.model_dump(exclude_unset=True).items():
        setattr(acc, key, value)
    await session.commit()
    await session.refresh(acc)
    return acc


@router.delete(
    "/bank-accounts/{account_id}", status_code=status.HTTP_204_NO_CONTENT
)
async def delete_bank_account(
    account_id: int,
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.models.finance import BankAccount

    acc = await session.get(BankAccount, account_id)
    if not acc:
        raise HTTPException(status_code=404, detail="Счёт не найден")
    await session.delete(acc)
    await session.commit()


# ──────────────────────────────────────────────────────────────────────────────
# BankStatement — загрузка выписок
# ──────────────────────────────────────────────────────────────────────────────


@router.post(
    "/bank-statements/upload",
    response_model=BankStatementOut,
    status_code=status.HTTP_201_CREATED,
    summary="Загрузить выписку банка (CSV или 1CClientBankExchange .txt)",
)
async def upload_bank_statement(
    file: UploadFile = File(...),
    bank_account_id: Optional[int] = Query(default=None),
    auto_match: bool = Query(
        default=True, description="Запустить авторазноску сразу после загрузки"
    ),
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.models.finance import BankAccount
    from dz_fastapi.services.bank_reconciliation import auto_match_statement
    from dz_fastapi.services.bank_statement_import import (
        resolve_bank_account,
        store_parsed_statement,
    )
    from dz_fastapi.services.bank_statement_parser import detect_and_parse

    content = await file.read()
    if not content:
        raise HTTPException(status_code=400, detail="Файл пустой")

    parsed = detect_and_parse(content, filename=file.filename or "")
    if parsed.format == "unknown" and not parsed.transactions:
        detail = "Неизвестный формат файла. " + "; ".join(parsed.errors[:3])
        raise HTTPException(status_code=422, detail=detail)

    if bank_account_id and not await session.get(
        BankAccount, bank_account_id
    ):
        raise HTTPException(
            status_code=404, detail="Расчётный счёт не найден"
        )
    bank_account = await resolve_bank_account(
        session, parsed, bank_account_id=bank_account_id
    )
    stmt = await store_parsed_statement(
        session,
        parsed,
        filename=file.filename,
        bank_account=bank_account,
    )

    if auto_match and parsed.transactions:
        await auto_match_statement(session, stmt)
        await session.refresh(stmt)

    # Enrich output
    out = BankStatementOut.model_validate(stmt)
    if bank_account:
        out.bank_account_number = bank_account.account_number
        out.bank_account_bank = bank_account.bank_name
    return out


@router.get(
    "/bank-statements",
    response_model=List[BankStatementOut],
    summary="Список выписок",
)
async def list_bank_statements(
    bank_account_id: Optional[int] = Query(default=None),
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=50, ge=1, le=200),
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.models.finance import BankStatement

    q = (
        select(BankStatement)
        .order_by(BankStatement.uploaded_at.desc())
        .offset(skip)
        .limit(limit)
    )
    if bank_account_id:
        q = q.where(BankStatement.bank_account_id == bank_account_id)
    result = await session.execute(q)
    stmts = result.scalars().all()
    # Живой подсчёт обработанных операций: сохранённый счётчик мог отстать.
    handled: dict[int, int] = {}
    if stmts:
        from dz_fastapi.models.finance import BankTransaction, BankTxnStatus

        rows = await session.execute(
            select(BankTransaction.statement_id, func.count())
            .where(
                BankTransaction.statement_id.in_([s.id for s in stmts]),
                BankTransaction.status.in_(
                    [BankTxnStatus.MATCHED, BankTxnStatus.IGNORED]
                ),
            )
            .group_by(BankTransaction.statement_id)
        )
        handled = {statement_id: count for statement_id, count in rows}
    out = []
    for s in stmts:
        item = BankStatementOut.model_validate(s)
        item.matched_count = handled.get(s.id, 0)
        if s.bank_account:
            item.bank_account_number = s.bank_account.account_number
            item.bank_account_bank = s.bank_account.bank_name
        out.append(item)
    return out


@router.delete(
    "/bank-statements/{stmt_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Удалить выписку и все её транзакции",
)
async def delete_bank_statement(
    stmt_id: int,
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.models.finance import BankStatement, BankTransaction
    from dz_fastapi.models.ozon import OzonPayoutLink

    stmt = await session.get(BankStatement, stmt_id)
    if not stmt:
        raise HTTPException(status_code=404, detail="Выписка не найдена")
    if await session.scalar(
        select(OzonPayoutLink.id)
        .join(BankTransaction, BankTransaction.id == OzonPayoutLink.transaction_id)
        .where(BankTransaction.statement_id == stmt_id)
        .limit(1)
    ):
        raise HTTPException(status_code=409, detail="С выпиской сверена выплата Ozon")
    await session.delete(stmt)
    await session.commit()


# ──────────────────────────────────────────────────────────────────────────────
# BankTransaction — просмотр и разноска
# ──────────────────────────────────────────────────────────────────────────────


@router.get(
    "/bank-statements/{stmt_id}/transactions",
    response_model=List[BankTransactionOut],
    summary="Транзакции выписки",
)
async def list_bank_transactions(
    stmt_id: int,
    direction: Optional[str] = Query(
        default=None, description="incoming | outgoing"
    ),
    txn_status: Optional[str] = Query(default=None, alias="status"),
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=200, ge=1, le=1000),
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.models.finance import BankStatement, BankTransaction

    stmt = await session.get(BankStatement, stmt_id)
    if not stmt:
        raise HTTPException(status_code=404, detail="Выписка не найдена")
    q = (
        select(BankTransaction)
        .where(BankTransaction.statement_id == stmt_id)
        .order_by(BankTransaction.value_date)
        .offset(skip)
        .limit(limit)
    )
    if direction:
        q = q.where(BankTransaction.direction == direction)
    if txn_status:
        q = q.where(BankTransaction.status == txn_status)
    result = await session.execute(q)
    return result.scalars().all()


@router.patch(
    "/bank-statements/{stmt_id}/transactions/{txn_id}",
    response_model=BankTransactionOut,
    summary="Ручная разноска / пометить как пропущенную",
)
async def match_bank_transaction(
    stmt_id: int,
    txn_id: int,
    data: BankTransactionMatchRequest,
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.models.finance import BankTransaction, BankTxnStatus

    txn = await session.get(BankTransaction, txn_id)
    if not txn or txn.statement_id != stmt_id:
        raise HTTPException(status_code=404, detail="Транзакция не найдена")

    if data.ignore:
        txn.status = BankTxnStatus.IGNORED
        txn.match_note = data.match_note or "Помечено вручную как пропущенное"
    else:
        if data.customer_payment_id:
            txn.customer_payment_id = data.customer_payment_id
            txn.supplier_payment_id = None
            txn.status = BankTxnStatus.MATCHED
        elif data.supplier_payment_id:
            txn.supplier_payment_id = data.supplier_payment_id
            txn.customer_payment_id = None
            txn.status = BankTxnStatus.MATCHED
        if data.match_note:
            txn.match_note = data.match_note

    await session.commit()
    await session.refresh(txn)
    return txn


@router.post(
    "/bank-statements/{stmt_id}/auto-match",
    response_model=AutoMatchResult,
    summary="Запустить авторазноску по выписке",
)
async def auto_match_bank_statement(
    stmt_id: int,
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.models.finance import BankStatement
    from dz_fastapi.services.bank_reconciliation import auto_match_statement

    stmt = await session.get(BankStatement, stmt_id)
    if not stmt:
        raise HTTPException(status_code=404, detail="Выписка не найдена")
    result = await auto_match_statement(session, stmt)
    return result


@router.get(
    "/bank-statements/{stmt_id}/transactions/{txn_id}/suggestions",
    response_model=List[PartnerSuggestion],
    summary="Подсказки: какие клиенты/поставщики похожи на контрагента",
)
async def bank_transaction_suggestions(
    stmt_id: int,
    txn_id: int,
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.models.finance import BankTransaction
    from dz_fastapi.services.bank_reconciliation import suggest_partners

    txn = await session.get(BankTransaction, txn_id)
    if not txn or txn.statement_id != stmt_id:
        raise HTTPException(status_code=404, detail="Транзакция не найдена")
    return await suggest_partners(session, txn)


@router.post(
    "/bank-statements/{stmt_id}/transactions/{txn_id}/assign",
    response_model=BankTransactionAssignResult,
    summary="Разнести операцию на клиента/поставщика (с запоминанием ИНН)",
)
async def assign_bank_transaction(
    stmt_id: int,
    txn_id: int,
    data: BankTransactionAssignRequest,
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.models.finance import BankTransaction
    from dz_fastapi.services.bank_reconciliation import assign_transaction_to_partner

    txn = await session.get(BankTransaction, txn_id)
    if not txn or txn.statement_id != stmt_id:
        raise HTTPException(status_code=404, detail="Транзакция не найдена")
    try:
        also = await assign_transaction_to_partner(
            session,
            txn,
            customer_id=data.customer_id,
            provider_id=data.provider_id,
            invoice_id=data.invoice_id,
            remember=data.remember,
            note=data.match_note,
        )
    except ValueError as exc:
        await session.rollback()
        raise HTTPException(status_code=400, detail=str(exc))
    await session.refresh(txn)
    return BankTransactionAssignResult(
        transaction=BankTransactionOut.model_validate(txn), also_matched=also
    )


@router.get(
    "/deposits/summary",
    response_model=DepositSummaryOut,
    summary="Депозиты «на вечер»: сделки, проценты, средняя ставка",
)
async def deposits_summary(
    date_from: Optional[date] = Query(default=None),
    date_to: Optional[date] = Query(default=None),
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.services.bank_reconciliation import build_deposit_summary

    return await build_deposit_summary(
        session, date_from=date_from, date_to=date_to
    )


# ──────────────────────────────────────────────────────────────────────────────
# Статьи не торговых операций: налоги, зарплата, аренда, сайт…
# ──────────────────────────────────────────────────────────────────────────────


@router.post(
    "/bank-statements/{stmt_id}/transactions/{txn_id}/categorize",
    response_model=BankTransactionCategorizeResult,
    summary="Отнести операцию на статью (и запомнить контрагента)",
)
async def categorize_bank_transaction(
    stmt_id: int,
    txn_id: int,
    data: BankTransactionCategorizeRequest,
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.models.finance import BankTransaction
    from dz_fastapi.services.bank_categories import categorize_transaction

    txn = await session.get(BankTransaction, txn_id)
    if not txn or txn.statement_id != stmt_id:
        raise HTTPException(status_code=404, detail="Транзакция не найдена")
    try:
        result = await categorize_transaction(
            session,
            txn,
            data.category_code,
            remember=data.remember,
            apply_to_past=data.apply_to_past,
        )
    except ValueError as exc:
        await session.rollback()
        raise HTTPException(status_code=400, detail=str(exc))
    await session.refresh(txn)
    return BankTransactionCategorizeResult(
        transaction=BankTransactionOut.model_validate(txn), **result
    )


@router.get(
    "/bank-categories",
    response_model=List[BankCategoryOut],
    summary="Статьи не торговых операций",
)
async def list_bank_categories(
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.models.finance import BankCategory, BankCategoryRule, BankTransaction
    from dz_fastapi.services.bank_categories import ensure_default_categories

    await ensure_default_categories(session)
    await session.commit()
    categories = (
        await session.execute(
            select(BankCategory).order_by(
                BankCategory.sort_order, BankCategory.id
            )
        )
    ).scalars().all()
    ops = dict(
        (
            await session.execute(
                select(BankTransaction.category, func.count())
                .where(BankTransaction.category.is_not(None))
                .group_by(BankTransaction.category)
            )
        ).all()
    )
    rules = dict(
        (
            await session.execute(
                select(BankCategoryRule.category_code, func.count()).group_by(
                    BankCategoryRule.category_code
                )
            )
        ).all()
    )
    out = []
    for item in categories:
        row = BankCategoryOut.model_validate(item)
        row.operations_count = int(ops.get(item.code, 0))
        row.rules_count = int(rules.get(item.code, 0))
        out.append(row)
    return out


@router.post(
    "/bank-categories",
    response_model=BankCategoryOut,
    status_code=status.HTTP_201_CREATED,
    summary="Добавить статью",
)
async def create_bank_category(
    data: BankCategoryCreate,
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.services.bank_categories import create_category

    try:
        category = await create_category(
            session, name=data.name, kind=data.kind, color=data.color
        )
    except ValueError as exc:
        await session.rollback()
        raise HTTPException(status_code=400, detail=str(exc))
    return BankCategoryOut.model_validate(category)


@router.patch(
    "/bank-categories/{category_id}",
    response_model=BankCategoryOut,
    summary="Переименовать, перекрасить или скрыть статью",
)
async def update_bank_category(
    category_id: int,
    data: BankCategoryUpdate,
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.models.finance import BankCategory

    category = await session.get(BankCategory, category_id)
    if not category:
        raise HTTPException(status_code=404, detail="Статья не найдена")
    payload = data.model_dump(exclude_unset=True)
    if "name" in payload:
        name = payload["name"].strip()
        clash = (
            await session.execute(
                select(BankCategory).where(
                    func.lower(BankCategory.name) == name.lower(),
                    BankCategory.id != category.id,
                )
            )
        ).scalars().first()
        if clash:
            raise HTTPException(
                status_code=400, detail="Статья с таким названием уже есть"
            )
        category.name = name
    if "color" in payload:
        category.color = payload["color"]
    if "is_active" in payload and payload["is_active"] is not None:
        category.is_active = payload["is_active"]
    await session.commit()
    await session.refresh(category)
    return BankCategoryOut.model_validate(category)


@router.delete(
    "/bank-categories/{category_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Удалить пользовательскую статью без операций",
)
async def delete_bank_category(
    category_id: int,
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.models.finance import BankCategory
    from dz_fastapi.services.bank_categories import delete_category

    category = await session.get(BankCategory, category_id)
    if not category:
        raise HTTPException(status_code=404, detail="Статья не найдена")
    try:
        await delete_category(session, category)
    except ValueError as exc:
        await session.rollback()
        raise HTTPException(status_code=400, detail=str(exc))


@router.get(
    "/bank-category-rules",
    response_model=List[BankCategoryRuleOut],
    summary="Запомненные правила: контрагент → статья",
)
async def list_bank_category_rules(
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.models.finance import BankCategory, BankCategoryRule

    names = dict(
        (
            await session.execute(select(BankCategory.code, BankCategory.name))
        ).all()
    )
    rules = (
        await session.execute(
            select(BankCategoryRule).order_by(BankCategoryRule.id.desc())
        )
    ).scalars().all()
    out = []
    for rule in rules:
        row = BankCategoryRuleOut.model_validate(rule)
        row.category_name = names.get(rule.category_code)
        out.append(row)
    return out


@router.delete(
    "/bank-category-rules/{rule_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Забыть правило",
)
async def delete_bank_category_rule(
    rule_id: int,
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.models.finance import BankCategoryRule

    rule = await session.get(BankCategoryRule, rule_id)
    if not rule:
        raise HTTPException(status_code=404, detail="Правило не найдено")
    await session.delete(rule)
    await session.commit()


@router.post(
    "/bank-category-rules/apply",
    summary="Прогнать правила по всем нераспознанным операциям",
)
async def apply_bank_category_rules(
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.services.bank_categories import reapply_rules

    return await reapply_rules(session)


@router.get(
    "/bank-analytics/categories",
    response_model=CategoryAnalyticsOut,
    summary="Расходы и доходы по статьям: итоги, динамика, сравнение",
)
async def bank_category_analytics(
    date_from: Optional[date] = Query(default=None),
    date_to: Optional[date] = Query(default=None),
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.services.bank_categories import build_category_analytics

    return await build_category_analytics(
        session, date_from=date_from, date_to=date_to
    )


@router.get(
    "/bank-operations",
    response_model=List[BankTransactionOut],
    summary="Операции по статье за период (для детализации)",
)
async def bank_operations_by_category(
    category: Optional[str] = Query(default=None),
    uncategorized: bool = Query(default=False),
    date_from: Optional[date] = Query(default=None),
    date_to: Optional[date] = Query(default=None),
    limit: int = Query(default=300, ge=1, le=1000),
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.services.bank_categories import list_category_operations

    return await list_category_operations(
        session,
        category=category,
        uncategorized=uncategorized,
        date_from=date_from,
        date_to=date_to,
        limit=limit,
    )

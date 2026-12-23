"""Operational barter settings and audited monthly reconciliation."""

from datetime import date
from decimal import Decimal
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.api.deps import require_admin
from dz_fastapi.core.db import get_session
from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.barter import BarterAccount, BarterCashPayment, BarterMonthClose
from dz_fastapi.models.finance import CustomerPayment, PaymentMethod, SupplierPayment
from dz_fastapi.models.partner import Customer, Provider
from dz_fastapi.models.user import User
from dz_fastapi.services.barter import fingerprint, month_end, reconciliation

router = APIRouter(prefix="/barter", tags=["Barter"], dependencies=[Depends(require_admin)])


class AccountSettings(BaseModel):
    provider_id: int = Field(gt=0)
    customer_id: int = Field(gt=0)
    name: str = Field(min_length=1, max_length=255)
    start_date: date
    opening_balance: Annotated[Decimal, Field(max_digits=14, decimal_places=2)] | None = None
    unf_operational: bool = True


class CloseRequest(BaseModel):
    month: date
    fingerprint: str = Field(min_length=64, max_length=64)
    review_note: str = Field(min_length=1, max_length=2000)


def _account(account):
    return {
        "id": account.id,
        "name": account.name,
        "provider_id": account.provider_id,
        "customer_id": account.customer_id,
        "start_date": account.start_date,
        "opening_balance": (
            str(account.opening_balance) if account.opening_balance is not None else None
        ),
        "unf_operational": account.unf_operational,
    }


async def _get_account(session, account_id, *, locked=False):
    query = select(BarterAccount).where(BarterAccount.id == account_id)
    if locked:
        query = query.with_for_update()
    account = await session.scalar(query)
    if account is None:
        raise HTTPException(404, "Счёт взаиморасчётов не найден")
    return account


def _validate_month(account, month):
    if month.day != 1 or month_end(month) <= account.start_date:
        raise HTTPException(422, "Выберите месяц в пределах периода взаиморасчётов")
    if month > now_moscow().date().replace(day=1):
        raise HTTPException(422, "Будущий период недоступен")


@router.get("/accounts")
async def accounts(session: AsyncSession = Depends(get_session)):
    accounts = (await session.scalars(select(BarterAccount).order_by(BarterAccount.name))).all()
    providers = (
        await session.execute(
            select(Provider.id, Provider.name).where(
                Provider.name.in_(
                    [f"AVTEK {make}" for make in ("HONDA", "MAZDA", "MITSUBISHI", "TOYOTA")]
                )
            )
        )
    ).all()
    customers = dict(
        (
            await session.execute(
                select(Customer.name, Customer.id).where(
                    Customer.name.in_([f"{provider.name} (Покупатель)" for provider in providers])
                )
            )
        ).all()
    )
    candidates = [
        {"name": p.name, "provider_id": p.id, "customer_id": customers[f"{p.name} (Покупатель)"]}
        for p in providers
        if f"{p.name} (Покупатель)" in customers
        and not any(
            a.provider_id == p.id or a.customer_id == customers[f"{p.name} (Покупатель)"]
            for a in accounts
        )
    ]
    return {"accounts": [_account(a) for a in accounts], "candidates": candidates}


@router.put("/accounts")
async def save_account(data: AccountSettings, session: AsyncSession = Depends(get_session)):
    provider = await session.get(Provider, data.provider_id)
    customer = await session.get(Customer, data.customer_id)
    if provider is None or customer is None:
        raise HTTPException(404, "Карточка поставщика или покупателя не найдена")
    account = await session.scalar(
        select(BarterAccount).where(BarterAccount.provider_id == data.provider_id).with_for_update()
    )
    other = await session.scalar(
        select(BarterAccount.id).where(
            BarterAccount.customer_id == data.customer_id,
            BarterAccount.provider_id != data.provider_id,
        )
    )
    if other is not None or (account and account.customer_id != data.customer_id):
        raise HTTPException(409, "Карточка уже участвует в другом счёте взаиморасчётов")
    if provider.inn and customer.inn and provider.inn.strip() != customer.inn.strip():
        raise HTTPException(422, "ИНН поставщика и покупателя различаются")
    if account is None:
        account = BarterAccount(**data.model_dump())
        session.add(account)
    else:
        closed = await session.scalar(
            select(BarterMonthClose.id).where(BarterMonthClose.account_id == account.id).limit(1)
        )
        if closed and (
            account.start_date != data.start_date or account.opening_balance != data.opening_balance
        ):
            raise HTTPException(409, "Начальные условия нельзя изменять после сохранения сверки")
        for field in ("name", "start_date", "opening_balance", "unf_operational"):
            setattr(account, field, getattr(data, field))
    try:
        await session.flush()
        result = _account(account)
        await session.commit()
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(409, "Карточка уже участвует в другом счёте взаиморасчётов") from exc
    return result


@router.get("/accounts/{account_id}/reconciliation")
async def report(
    account_id: int, month: date = Query(...), session: AsyncSession = Depends(get_session)
):
    account = await _get_account(session, account_id)
    _validate_month(account, month)
    report = await reconciliation(session, account, month)
    digest = fingerprint(report)
    closed = await session.scalar(
        select(BarterMonthClose)
        .where(
            BarterMonthClose.account_id == account.id,
            BarterMonthClose.month == month,
        )
        .order_by(BarterMonthClose.id.desc())
        .limit(1)
    )
    return {
        **report,
        "fingerprint": digest,
        "reviewed": bool(closed and closed.fingerprint == digest),
        "last_reviewed_at": closed.reviewed_at if closed else None,
        "last_review_note": closed.review_note if closed else None,
        "changed_after_review": bool(closed and closed.fingerprint != digest),
    }


@router.post("/accounts/{account_id}/close")
async def close(
    account_id: int,
    data: CloseRequest,
    session: AsyncSession = Depends(get_session),
    user: User = Depends(require_admin),
):
    account = await _get_account(session, account_id, locked=True)
    _validate_month(account, data.month)
    if now_moscow().date() < month_end(data.month):
        raise HTTPException(409, "Сверку можно закрыть после окончания месяца")
    report = await reconciliation(session, account, data.month)
    digest = fingerprint(report)
    if digest != data.fingerprint:
        raise HTTPException(409, "Данные изменились. Обновите сверку")
    if not report["opening_balance_known"]:
        raise HTTPException(409, "Сначала согласуйте начальный баланс")
    if report["missing_prices"]:
        raise HTTPException(409, "Есть строки без цены. Уточните суммы перед закрытием")
    if not data.review_note.strip():
        raise HTTPException(422, "Укажите результат проверки документов")
    existing = await session.scalar(
        select(BarterMonthClose.id).where(
            BarterMonthClose.account_id == account_id,
            BarterMonthClose.month == data.month,
            BarterMonthClose.fingerprint == digest,
        )
    )
    if existing is None:
        audit = BarterMonthClose(
            account_id=account_id,
            month=data.month,
            fingerprint=digest,
            snapshot=report,
            review_note=data.review_note.strip(),
            reviewed_by=user.id,
        )
        session.add(audit)
        await session.flush()
        existing = audit.id
    await session.commit()
    return {"id": existing, "reviewed": True}


@router.get("/accounts/{account_id}/history")
async def history(
    account_id: int, month: date = Query(...), session: AsyncSession = Depends(get_session)
):
    account = await _get_account(session, account_id)
    _validate_month(account, month)
    reviews = (
        await session.scalars(
            select(BarterMonthClose)
            .where(
                BarterMonthClose.account_id == account.id,
                BarterMonthClose.month == month,
            )
            .order_by(BarterMonthClose.id.desc())
        )
    ).all()
    return [
        {
            "id": review.id,
            "reviewed_by": review.reviewed_by,
            "reviewed_at": review.reviewed_at,
            "review_note": review.review_note,
            "snapshot": review.snapshot,
        }
        for review in reviews
    ]


class CashPaymentRequest(BaseModel):
    request_id: UUID
    direction: Literal["incoming", "outgoing"]
    amount: Annotated[Decimal, Field(gt=0, max_digits=12, decimal_places=2)]
    payment_date: date
    reference: str | None = Field(default=None, max_length=255)
    notes: str | None = Field(default=None, max_length=2000)


@router.post("/accounts/{account_id}/cash-payments", status_code=201)
async def register_cash_payment(
    account_id: int,
    data: CashPaymentRequest,
    session: AsyncSession = Depends(get_session),
    user: User = Depends(require_admin),
):
    account = await _get_account(session, account_id, locked=True)
    request_id = str(data.request_id)
    fields = {
        "amount": data.amount.quantize(Decimal("0.01")),
        "payment_date": data.payment_date,
        "payment_method": PaymentMethod.CASH,
        "reference": (data.reference or "").strip() or None,
        "notes": (data.notes or "").strip() or None,
    }
    digest = fingerprint(
        {
            "direction": data.direction,
            "amount": str(fields["amount"]),
            "payment_date": data.payment_date.isoformat(),
            "reference": fields["reference"],
            "notes": fields["notes"],
        }
    )
    existing = await session.scalar(
        select(BarterCashPayment).where(
            BarterCashPayment.account_id == account.id,
            BarterCashPayment.request_id == request_id,
        )
    )
    if existing is not None:
        if existing.fingerprint != digest:
            raise HTTPException(409, "Эта операция уже зарегистрирована с другими реквизитами")
        payment_id = existing.customer_payment_id or existing.supplier_payment_id
        if payment_id is None:
            raise HTTPException(409, "Платёж был удалён. Проверьте раздел Финансы")
        return {
            "id": payment_id,
            "kind": "customer_payment" if existing.customer_payment_id else "supplier_payment",
        }
    if data.payment_date < account.start_date:
        raise HTTPException(422, "Дата оплаты раньше начала учёта. Учтите её в начальном сальдо")
    if data.payment_date > now_moscow().date():
        raise HTTPException(422, "Укажите дату фактической оплаты")
    # Use the same finance records as bank reconciliation and the normal payment screen.
    incoming = data.direction == "incoming"
    payment = (
        CustomerPayment(customer_id=account.customer_id, **fields)
        if incoming
        else SupplierPayment(provider_id=account.provider_id, **fields)
    )
    session.add(payment)
    await session.flush()
    session.add(
        BarterCashPayment(
            account_id=account.id,
            request_id=request_id,
            fingerprint=digest,
            customer_payment_id=payment.id if incoming else None,
            supplier_payment_id=None if incoming else payment.id,
            created_by=user.id,
        )
    )
    result = {"id": payment.id, "kind": "customer_payment" if incoming else "supplier_payment"}
    await session.commit()
    return result

"""Долги и прибыль по документам, в разрезе наших фирм.

Долг клиента: отгрузки − возвраты − оплаты ± поправки.
Наш долг поставщику: приходы − возвраты поставщику − оплаты ± поправки.
Считаем с первого движения; расхождение с фактом закрывается поправкой.
"""

from collections import defaultdict
from dataclasses import dataclass
from datetime import date
from decimal import Decimal

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.barter import BarterAccount
from dz_fastapi.models.finance import (
    BankAccount,
    BankCategory,
    BankStatement,
    BankTransaction,
    CustomerPayment,
    DebtAdjustment,
    SupplierPayment,
)
from dz_fastapi.models.inventory import (
    ReturnDocumentStatus,
    ReturnFromCustomer,
    ReturnItem,
    ReturnToSupplier,
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
)
from dz_fastapi.models.ozon import OzonRecord
from dz_fastapi.models.partner import (
    Customer,
    CustomerOrder,
    Provider,
    SupplierOrderItem,
    SupplierReceipt,
    SupplierReceiptItem,
)
from dz_fastapi.models.settings import CompanyProfile

CUSTOMER = "customer"
PROVIDER = "provider"
ZERO = Decimal("0.00")
_SOLD = (ShipmentDocumentStatus.POSTED, ShipmentDocumentStatus.IMPORTED)
_SENT_BACK = (ReturnDocumentStatus.SHIPPED, ReturnDocumentStatus.CONFIRMED)


def money(value) -> Decimal:
    return Decimal(str(value or 0)).quantize(Decimal("0.01"))


@dataclass
class Movement:
    kind: str  # customer | provider
    party_id: int
    company_id: int
    day: date
    operation: str
    number: str | None
    amount: Decimal  # плюс увеличивает долг


async def companies(session: AsyncSession) -> tuple[int | None, list[dict]]:
    """Наши фирмы: основная и дополнительные."""
    rows = (await session.scalars(select(CompanyProfile).order_by(CompanyProfile.id))).all()
    main = next((row.id for row in rows if row.ozon_account_id is None), None)
    return main, [
        {"id": row.id, "name": row.short_name or row.full_name, "main": row.id == main}
        for row in rows
    ]


def _day(*values) -> date:
    for value in values:
        if value is not None:
            return value.date() if hasattr(value, "date") else value
    return date.min


async def movements(
    session: AsyncSession,
    kind: str,
    *,
    party_id: int | None = None,
    company_id: int | None = None,
) -> list[Movement]:
    main, _ = await companies(session)
    main = main or 0
    result = await (
        _customer_movements(session, party_id, main) if kind == CUSTOMER
        else _provider_movements(session, party_id, main)
    )
    column = DebtAdjustment.customer_id if kind == CUSTOMER else DebtAdjustment.provider_id
    query = select(DebtAdjustment).where(column.is_not(None))
    if party_id is not None:
        query = query.where(column == party_id)
    for row in (await session.scalars(query)).all():
        result.append(Movement(
            kind, row.customer_id if kind == CUSTOMER else row.provider_id,
            row.company_profile_id or main, row.adjustment_date, "adjustment",
            row.comment, money(row.amount),
        ))
    if company_id is not None:
        result = [row for row in result if row.company_id == company_id]
    return result


async def _payment_companies(session: AsyncSession, column) -> dict[int, int | None]:
    """Оплата → фирма того расчётного счёта, по которому она прошла."""
    rows = await session.execute(
        select(column, BankAccount.company_profile_id)
        .join(BankStatement, BankStatement.id == BankTransaction.statement_id)
        .join(BankAccount, BankAccount.id == BankStatement.bank_account_id)
        .where(column.is_not(None))
    )
    return dict(rows.all())


async def _customer_movements(session, party_id, main) -> list[Movement]:
    company_of = dict((await session.execute(
        select(Customer.id, Customer.company_profile_id)
    )).all())

    def company(customer_id):
        return company_of.get(customer_id) or main

    result = []
    total = func.sum(ShipmentDocumentItem.quantity * ShipmentDocumentItem.price)
    query = (
        select(
            ShipmentDocument.customer_id, ShipmentDocument.doc_date,
            ShipmentDocument.posted_at, ShipmentDocument.created_at,
            ShipmentDocument.doc_number, total,
        )
        .join(ShipmentDocumentItem, ShipmentDocumentItem.document_id == ShipmentDocument.id)
        .where(ShipmentDocument.status.in_(_SOLD), ShipmentDocument.customer_id.is_not(None))
        .group_by(ShipmentDocument.id)
    )
    if party_id is not None:
        query = query.where(ShipmentDocument.customer_id == party_id)
    for cid, doc_date, posted, created, number, amount in await session.execute(query):
        result.append(Movement(CUSTOMER, cid, company(cid), _day(doc_date, posted, created),
                               "shipment", number, money(amount)))

    total = func.sum(ReturnItem.quantity * ReturnItem.price)
    query = (
        select(
            ReturnFromCustomer.customer_id, ReturnFromCustomer.confirmed_at,
            ReturnFromCustomer.doc_date, ReturnFromCustomer.doc_number, total,
        )
        .join(ReturnItem, ReturnItem.return_from_customer_id == ReturnFromCustomer.id)
        .where(
            ReturnFromCustomer.status == ReturnDocumentStatus.CONFIRMED,
            ReturnFromCustomer.customer_id.is_not(None),
        )
        .group_by(ReturnFromCustomer.id)
    )
    if party_id is not None:
        query = query.where(ReturnFromCustomer.customer_id == party_id)
    for cid, confirmed, doc_date, number, amount in await session.execute(query):
        result.append(Movement(CUSTOMER, cid, company(cid), _day(confirmed, doc_date),
                               "return", number, -money(amount)))

    accounts = await _payment_companies(session, BankTransaction.customer_payment_id)
    query = select(CustomerPayment)
    if party_id is not None:
        query = query.where(CustomerPayment.customer_id == party_id)
    for row in (await session.scalars(query)).all():
        # Оплата по выписке принадлежит фирме счёта, ручная — фирме клиента
        owner = (accounts[row.id] or main) if row.id in accounts else company(row.customer_id)
        result.append(Movement(CUSTOMER, row.customer_id, owner, row.payment_date,
                               "payment", row.reference, -money(row.amount)))
    return result


async def _provider_movements(session, party_id, main) -> list[Movement]:
    result = []
    total = func.sum(func.coalesce(
        SupplierReceiptItem.total_price_with_vat,
        SupplierReceiptItem.received_quantity * SupplierReceiptItem.price,
    ))
    query = (
        select(
            SupplierReceipt.provider_id, SupplierReceipt.document_date,
            SupplierReceipt.posted_at, SupplierReceipt.document_number, total,
        )
        .join(SupplierReceiptItem, SupplierReceiptItem.receipt_id == SupplierReceipt.id)
        .where(
            SupplierReceipt.posted_at.is_not(None),
            SupplierReceipt.replaced_at.is_(None),
            SupplierReceipt.is_technical.is_not(True),
        )
        .group_by(SupplierReceipt.id)
    )
    if party_id is not None:
        query = query.where(SupplierReceipt.provider_id == party_id)
    for pid, doc_date, posted, number, amount in await session.execute(query):
        result.append(Movement(PROVIDER, pid, main, _day(doc_date, posted),
                               "receipt", number, money(amount)))

    total = func.sum(ReturnItem.quantity * ReturnItem.price)
    query = (
        select(
            ReturnToSupplier.provider_id, ReturnToSupplier.shipped_at,
            ReturnToSupplier.doc_date, ReturnToSupplier.doc_number, total,
        )
        .join(ReturnItem, ReturnItem.return_to_supplier_id == ReturnToSupplier.id)
        .where(ReturnToSupplier.status.in_(_SENT_BACK))
        .group_by(ReturnToSupplier.id)
    )
    if party_id is not None:
        query = query.where(ReturnToSupplier.provider_id == party_id)
    for pid, shipped, doc_date, number, amount in await session.execute(query):
        result.append(Movement(PROVIDER, pid, main, _day(shipped, doc_date),
                               "return", number, -money(amount)))

    accounts = await _payment_companies(session, BankTransaction.supplier_payment_id)
    query = select(SupplierPayment)
    if party_id is not None:
        query = query.where(SupplierPayment.provider_id == party_id)
    for row in (await session.scalars(query)).all():
        result.append(Movement(PROVIDER, row.provider_id, accounts.get(row.id) or main,
                               row.payment_date, "payment", row.reference, -money(row.amount)))
    return result


async def marketplace_customer_ids(session: AsyncSession) -> set[int]:
    return set((await session.scalars(
        select(CustomerOrder.customer_id)
        .where(func.lower(CustomerOrder.external_source).in_(("ozon", "yandex")))
        .distinct()
    )).all())


async def _excluded_parties(session: AsyncSession, kind: str) -> set[int]:
    """Бартер считается на своей странице, маркетплейсы — по их отчётам."""
    column = BarterAccount.customer_id if kind == CUSTOMER else BarterAccount.provider_id
    excluded = set((await session.scalars(select(column))).all())
    if kind == CUSTOMER:
        excluded |= await marketplace_customer_ids(session)
    return excluded


async def debts(session: AsyncSession, kind: str, company_id: int | None = None) -> list[dict]:
    excluded = await _excluded_parties(session, kind)
    grouped: dict[int, list[Movement]] = defaultdict(list)
    for row in await movements(session, kind, company_id=company_id):
        if row.party_id not in excluded:
            grouped[row.party_id].append(row)
    model = Customer if kind == CUSTOMER else Provider
    names = dict((await session.execute(
        select(model.id, model.name).where(model.id.in_(grouped))
    )).all()) if grouped else {}

    result = []
    for party_id, rows in grouped.items():
        sums = defaultdict(lambda: ZERO)
        for row in rows:
            sums[row.operation] += row.amount
        paid_days = [row.day for row in rows if row.operation == "payment"]
        result.append({
            "party_id": party_id,
            "name": names.get(party_id, f"#{party_id}"),
            "documents": sums["shipment"] + sums["receipt"],
            "returns": -sums["return"],
            "paid": -sums["payment"],
            "adjustment": sums["adjustment"],
            "debt": sum((row.amount for row in rows), ZERO),
            "first_date": min(row.day for row in rows),
            "last_payment_date": max(paid_days) if paid_days else None,
        })
    result.sort(key=lambda row: (-row["debt"], row["name"]))
    return result


async def adjust_to_balance(
    session: AsyncSession,
    *,
    kind: str,
    party_id: int,
    balance: Decimal,
    on_date: date,
    company_id: int | None,
    comment: str | None,
    user_id: int | None,
) -> DebtAdjustment:
    """Ставит долг на дату равным факту: сохраняет разницу с расчётом."""
    main, known = await companies(session)
    company = company_id or main
    model = Customer if kind == CUSTOMER else Provider
    if await session.get(model, party_id) is None:
        raise ValueError("Контрагент не найден")
    if company_id is not None and company_id not in {row["id"] for row in known}:
        raise ValueError("Фирма не найдена")
    rows = await movements(session, kind, party_id=party_id, company_id=company or 0)
    current = sum((row.amount for row in rows if row.day <= on_date), ZERO)
    difference = money(balance) - current
    if not difference:
        raise ValueError("Долг уже равен этой сумме")
    adjustment = DebtAdjustment(
        customer_id=party_id if kind == CUSTOMER else None,
        provider_id=party_id if kind == PROVIDER else None,
        company_profile_id=company,
        adjustment_date=on_date,
        amount=difference,
        comment=comment,
        created_by_user_id=user_id,
    )
    session.add(adjustment)
    await session.flush()
    return adjustment


# ── Прибыль ──────────────────────────────────────────────────────────────────


async def _last_purchase_prices(session: AsyncSession) -> dict[int, Decimal]:
    """Оценка закупочной цены: последний приход, а без него — последний заказ."""
    order = SupplierOrderItem
    ordered = await session.execute(
        select(order.autopart_id, order.price)
        .where(order.price > 0, order.autopart_id.is_not(None))
        .distinct(order.autopart_id)
        .order_by(order.autopart_id, order.id.desc())
    )
    item, receipt = SupplierReceiptItem, SupplierReceipt
    received = await session.execute(
        select(item.autopart_id, item.price)
        .join(receipt, receipt.id == item.receipt_id)
        .where(receipt.posted_at.is_not(None), item.price > 0, item.autopart_id.is_not(None))
        .distinct(item.autopart_id)
        .order_by(item.autopart_id, receipt.posted_at.desc(), item.id.desc())
    )
    prices = {autopart_id: money(price) for autopart_id, price in ordered}
    prices.update({autopart_id: money(price) for autopart_id, price in received})
    return prices


async def profit_by_month(session: AsyncSession, company_id: int | None = None) -> dict:
    main, known = await companies(session)
    main = main or 0
    extra = next((row["id"] for row in known if not row["main"]), main)
    company_of = dict((await session.execute(
        select(Customer.id, Customer.company_profile_id)
    )).all())
    prices = await _last_purchase_prices(session)
    months: dict[str, dict] = defaultdict(lambda: {
        "revenue": ZERO, "returns": ZERO, "cost": ZERO, "cost_estimated": ZERO,
        "cost_unknown_revenue": ZERO, "marketplace_fees": ZERO,
        "marketplace_sales": ZERO, "expenses": ZERO,
        "taxes": ZERO, "other_income": ZERO, "unsorted_outgoing": ZERO,
        "by_category": defaultdict(lambda: ZERO),
    })

    def wanted(company):
        return company_id is None or company == company_id

    rows = await session.execute(
        select(
            ShipmentDocument.customer_id, ShipmentDocument.doc_date,
            ShipmentDocument.posted_at, ShipmentDocument.created_at,
            ShipmentDocumentItem.quantity, ShipmentDocumentItem.price,
            ShipmentDocumentItem.cost_total, ShipmentDocumentItem.autopart_id,
        )
        .join(ShipmentDocumentItem, ShipmentDocumentItem.document_id == ShipmentDocument.id)
        .where(ShipmentDocument.status.in_(_SOLD))
    )
    for cid, doc_date, posted, created, quantity, price, cost, autopart_id in rows:
        if not wanted(company_of.get(cid) or main):
            continue
        month = months[_day(doc_date, posted, created).strftime("%Y-%m")]
        revenue = money((quantity or 0) * (price or 0))
        month["revenue"] += revenue
        if cost:
            month["cost"] += money(cost)
        elif autopart_id in prices:
            estimated = money(prices[autopart_id] * (quantity or 0))
            month["cost"] += estimated
            month["cost_estimated"] += estimated
        else:
            month["cost_unknown_revenue"] += revenue

    for row in await movements(session, CUSTOMER, company_id=company_id):
        if row.operation == "return":
            months[row.day.strftime("%Y-%m")]["returns"] += -row.amount
    returned = await session.execute(
        select(
            ReturnFromCustomer.customer_id, ReturnFromCustomer.confirmed_at,
            ReturnFromCustomer.doc_date, ReturnItem.quantity, ReturnItem.autopart_id,
        )
        .join(ReturnItem, ReturnItem.return_from_customer_id == ReturnFromCustomer.id)
        .where(ReturnFromCustomer.status == ReturnDocumentStatus.CONFIRMED)
    )
    for cid, confirmed, doc_date, quantity, autopart_id in returned:
        if wanted(company_of.get(cid) or main) and autopart_id in prices:
            months[_day(confirmed, doc_date).strftime("%Y-%m")]["cost"] -= money(
                prices[autopart_id] * quantity
            )

    categories = {
        row.code: row for row in (await session.scalars(select(BankCategory))).all()
    }
    transactions = await session.execute(
        select(BankTransaction, BankAccount.company_profile_id)
        .join(BankStatement, BankStatement.id == BankTransaction.statement_id)
        .join(BankAccount, BankAccount.id == BankStatement.bank_account_id)
    )
    for txn, account_company in transactions:
        if not wanted(account_company or main):
            continue
        month = months[txn.value_date.strftime("%Y-%m")]
        outgoing = str(getattr(txn.direction, "value", txn.direction)) == "outgoing"
        status = str(getattr(txn.status, "value", txn.status))
        category = categories.get(txn.category) if txn.category else None
        if outgoing and category is not None and category.kind == "expense":
            key = "taxes" if txn.category == "tax" else "expenses"
            month[key] += money(txn.amount)
            month["by_category"][category.name] += money(txn.amount)
        elif not outgoing and category is not None and category.kind == "income":
            month["other_income"] += money(txn.amount)
        elif outgoing and status == "unmatched" and category is None:
            month["unsorted_outgoing"] += money(txn.amount)

    for record in (await session.scalars(
        select(OzonRecord).where(OzonRecord.dataset == "cash-flow")
    )).all():
        company = await session.scalar(
            select(CompanyProfile.id).where(CompanyProfile.ozon_account_id == record.account_id)
        ) or extra
        data = record.payload or {}
        if not wanted(company) or not data.get("date_from"):
            continue
        fees = -sum(
            (money(data.get(key)) for key in (
                "commission_amount", "item_delivery_and_return_amount", "services_amount",
            )), ZERO,
        )
        month = months[str(data["date_from"])[:7]]
        month["marketplace_fees"] += fees
        # Для сверки: не все продажи маркетплейса могут быть реализациями у нас
        month["marketplace_sales"] += (
            money(data.get("orders_amount")) + money(data.get("returns_amount"))
        )

    result = []
    for key in sorted(months, reverse=True):
        month = months[key]
        net = month["revenue"] - month["returns"]
        gross = net - month["cost"] - month["cost_unknown_revenue"]
        profit = (gross - month["marketplace_fees"] - month["expenses"] - month["taxes"]
                  + month["other_income"])
        month["by_category"] = [
            {"name": name, "amount": amount}
            for name, amount in sorted(month["by_category"].items(), key=lambda x: -x[1])
        ]
        result.append({"month": key, "gross_profit": gross, "profit": profit, **month})
    return {"months": result, "generated_at": now_moscow().isoformat()}

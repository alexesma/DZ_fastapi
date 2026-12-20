from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.models.finance import BankAccount, BankStatement, BankTransaction, BankTxnDirection
from dz_fastapi.models.ozon import OzonPayoutLink, OzonRecord
from dz_fastapi.models.settings import CompanyProfile
from dz_fastapi.services.ozon_fulfillment import decimal_amount


def payout_amount(value) -> Decimal:
    """Сумма выплаты. Ozon пишет перечисление продавцу с минусом (списание с его баланса)."""
    return decimal_amount(str(value).strip().removeprefix("-"))


async def payout_plan(
    session: AsyncSession,
    record: OzonRecord,
    bank_account_id: int,
    payer_inn: str,
    start: date,
    end: date,
    *,
    lock_transactions: bool = False,
) -> list[dict]:
    linked = set(
        await session.scalars(
            select(OzonPayoutLink.payment_index).where(OzonPayoutLink.record_id == record.id)
        )
    )
    payments = record.payload.get("payments") or []
    keys = [
        (payment.get("currency_code"), payout_amount(payment.get("payment")))
        for payment in payments
    ]
    counts = Counter(keys)
    query = (
        select(BankTransaction)
        .join(BankStatement, BankTransaction.statement_id == BankStatement.id)
        .where(
            BankStatement.bank_account_id == bank_account_id,
            BankTransaction.direction == BankTxnDirection.INCOMING,
            BankTransaction.counterparty_inn == payer_inn,
            BankTransaction.value_date.between(start, end),
            BankTransaction.amount.in_({amount for _, amount in keys if amount > 0}),
        )
        .order_by(BankTransaction.id)
    )
    if lock_transactions:
        query = query.with_for_update(of=BankTransaction)
    candidates = (await session.scalars(query)).all()
    # Read links after taking the same bank row locks as the manual matching path.
    used = set(
        await session.scalars(
            select(OzonPayoutLink.transaction_id).where(
                OzonPayoutLink.transaction_id.in_([txn.id for txn in candidates])
            )
        )
    )
    by_key = defaultdict(list)
    for txn in candidates:
        by_key[txn.currency, txn.amount].append(txn)
    result = []
    for index, key in enumerate(keys):
        if index in linked:
            continue
        rows = by_key[key]
        available = [txn for txn in rows if txn.id not in used]
        entry = {"payment_index": index, "status": "missing"}
        if available and counts[key] == 1 and len(rows) == 1:
            txn = available[0]
            entry.update(
                status="ready", transaction_id=txn.id, date=txn.value_date, number=txn.doc_number
            )
        elif rows:
            entry["status"] = "ambiguous"
        result.append(entry)
    return result


def bank_exchange(
    bank: BankAccount, company: CompanyProfile, transactions: list[BankTransaction]
) -> bytes:
    def fmt(day: date) -> str:
        return day.strftime("%d.%m.%Y")

    def field(name: str, value) -> str:
        return f"{name}={' '.join(str(value).splitlines()) if value is not None else ''}"

    dates = [txn.value_date for txn in transactions]
    start, end = fmt(min(dates)), fmt(max(dates))
    lines = [
        "1CClientBankExchange",
        "ВерсияФормата=1.03",
        "Кодировка=Windows",
        "Отправитель=DragonZap",
        "Получатель=1С",
        f"ДатаНачала={start}",
        f"ДатаКонца={end}",
        field("РасчСчет", bank.account_number),
        "Документ=Платежное поручение",
        "СекцияРасчСчет",
        f"ДатаНачала={start}",
        f"ДатаКонца={end}",
        field("РасчСчет", bank.account_number),
        f"ВсегоПоступило={sum((txn.amount for txn in transactions), Decimal(0)):.2f}",
        "ВсегоСписано=0.00",
        "КонецРасчСчет",
    ]
    for txn in transactions:
        if not (
            txn.doc_number and txn.doc_date and txn.counterparty_account and txn.counterparty_bik
        ):
            raise ValueError(
                f"В строке банка #{txn.id} не хватает реквизитов платёжного поручения."
            )
        lines.extend(
            [
                "СекцияДокумент=Платежное поручение",
                field("Номер", txn.doc_number),
                f"Дата={fmt(txn.doc_date)}",
                f"Сумма={txn.amount:.2f}",
                f"ДатаПоступило={fmt(txn.value_date)}",
                field("ПлательщикСчет", txn.counterparty_account),
                field("ПлательщикРасчСчет", txn.counterparty_account),
                field("Плательщик1", txn.counterparty_name),
                field("ПлательщикИНН", txn.counterparty_inn),
                field("ПлательщикКПП", txn.counterparty_kpp),
                field("ПлательщикБанк1", txn.counterparty_bank),
                field("ПлательщикБИК", txn.counterparty_bik),
                field("ПолучательСчет", bank.account_number),
                field("ПолучательРасчСчет", bank.account_number),
                field("Получатель1", company.full_name or company.short_name),
                field("ПолучательИНН", company.inn),
                field("ПолучательКПП", company.kpp),
                field("ПолучательБанк1", bank.bank_name),
                field("ПолучательБИК", bank.bik),
                field("ПолучательКорсчет", bank.corr_account),
                field("НазначениеПлатежа", txn.purpose),
                "КонецДокумента",
            ]
        )
    lines.append("КонецФайла")
    try:
        return ("\r\n".join(lines) + "\r\n").encode("cp1251")
    except UnicodeEncodeError as exc:
        raise ValueError(
            "В банковской выписке есть символы, которых нет в Windows-1251."
        ) from exc

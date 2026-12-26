"""Акт сверки по данным УНФ: долг на начало, документы за период, долг на конец.

Расчёты с покупателями и с поставщиками сводятся вместе, чтобы у контрагента,
который и покупает, и поставляет, получалось одно сальдо. Плюс — должны нам.
"""

from datetime import date
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.one_c import OneCReconciliation
from dz_fastapi.services.one_c_invoice_print import _env, _logo, amount_in_words
from dz_fastapi.services.shipment_print_documents import _money, load_seller

_JOB_LIMIT = 2
DOCUMENT_TITLES = {
    "Document_РасходнаяНакладная": "Продажа",
    "Document_ПриходнаяНакладная": "Поступление",
    "Document_ПоступлениеНаСчет": "Оплата на счёт",
    "Document_ПоступлениеВКассу": "Оплата в кассу",
    "Document_РасходСоСчета": "Оплата со счёта",
    "Document_РасходИзКассы": "Оплата из кассы",
    "Document_КорректировкаРеализации": "Корректировка продажи",
    "Document_КорректировкаПоступления": "Корректировка поступления",
    "Document_ЗачетВзаимныхТребований": "Взаимозачёт",
}


async def request_act(
    session: AsyncSession, *, party_ref: str, party_name: str, date_from: date, date_to: date,
) -> OneCReconciliation:
    if date_from > date_to:
        raise ValueError("Начало периода позже конца")
    act = OneCReconciliation(
        party_ref=party_ref, party_name=party_name[:255],
        date_from=date_from, date_to=date_to, status="pending",
    )
    session.add(act)
    await session.flush()
    return act


def serialize_act(act: OneCReconciliation) -> dict:
    return {"id": act.id, "status": act.status, "error": act.error}


async def act_jobs(session: AsyncSession) -> list[dict]:
    acts = (await session.scalars(
        select(OneCReconciliation).where(OneCReconciliation.status == "pending")
        .order_by(OneCReconciliation.requested_at).limit(_JOB_LIMIT)
    )).all()
    return [{
        "id": act.id, "party_ref": act.party_ref,
        "date_from": act.date_from.isoformat(), "date_to": act.date_to.isoformat(),
    } for act in acts]


async def apply_act_result(session: AsyncSession, result: dict) -> None:
    act = await session.get(OneCReconciliation, result["id"])
    if act is None or act.status != "pending":
        return
    if result.get("error"):
        act.status, act.error = "error", str(result["error"])[:500]
    else:
        act.status = "done"
        act.data = {"opening": result["opening"], "rows": result["rows"]}
    await session.flush()


def act_totals(data: dict) -> dict:
    opening = Decimal(str(data["opening"]))
    rows = sorted(data["rows"], key=lambda row: (row.get("date") or "", row.get("number") or ""))
    debit = sum((Decimal(str(row["debit"])) for row in rows), Decimal("0"))
    credit = sum((Decimal(str(row["credit"])) for row in rows), Decimal("0"))
    return {
        "opening": opening, "rows": rows, "debit": debit, "credit": credit,
        "closing": opening + debit - credit,
    }


def _day(value: str) -> str:
    return ".".join((value or "")[:10].split("-")[::-1])


def _side(amount: Decimal) -> str:
    if not amount:
        return "none"
    return "us" if amount > 0 else "them"


async def render_act(session: AsyncSession, act_id: int) -> str:
    act = await session.get(OneCReconciliation, act_id)
    if act is None or act.status != "done":
        raise ValueError("Акт ещё не готов")
    totals = act_totals(act.data)
    closing = totals["closing"]
    rows = [{
        "date": _day(row.get("date")),
        "title": DOCUMENT_TITLES.get(row.get("type"), "Расчёты"),
        "number": row.get("number") or "",
        "debit": _money(Decimal(str(row["debit"]))) if row["debit"] else "",
        "credit": _money(Decimal(str(row["credit"]))) if row["credit"] else "",
    } for row in totals["rows"]]
    return _env.get_template("reconciliation_act.html").render(
        seller=await load_seller(session),
        party=act.party_name,
        date_from=_day(act.date_from.isoformat()),
        date_to=_day(act.date_to.isoformat()),
        made=_day(now_moscow().date().isoformat()),
        opening=_money(abs(totals["opening"])),
        opening_side=_side(totals["opening"]),
        rows=rows,
        debit=_money(totals["debit"]),
        credit=_money(totals["credit"]),
        closing=_money(abs(closing)),
        closing_side=_side(closing),
        closing_words=amount_in_words(abs(closing)),
        logo=_logo(),
    )

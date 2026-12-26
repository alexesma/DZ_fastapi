"""Начальные долги контрагентов для рабочей базы УНФ.

Суммы вводит менеджер: своих данных о долгах в программе недостаточно.
"""

from datetime import date
from uuid import NAMESPACE_URL, uuid5

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.one_c import OneCOpeningDebt
from dz_fastapi.models.partner import Customer, Provider

REF = str(uuid5(NAMESPACE_URL, "dragonzap:opening-debts"))


async def _current(session: AsyncSession) -> OneCOpeningDebt | None:
    return await session.scalar(
        select(OneCOpeningDebt).order_by(OneCOpeningDebt.id).limit(1)
    )


def serialize_debts(document: OneCOpeningDebt | None) -> dict:
    if document is None:
        return {"status": None, "on_date": None, "rows": [], "number": None, "error": None}
    return {
        "status": document.status, "on_date": document.on_date.isoformat(),
        "rows": document.rows, "number": document.number, "error": document.error,
    }


async def debts(session: AsyncSession) -> dict:
    return serialize_debts(await _current(session))


async def _names(session: AsyncSession, inns: set[str]) -> dict[str, str]:
    names = {}
    for model in (Provider, Customer):
        rows = await session.execute(
            select(model.inn, model.name).where(model.inn.in_(inns))
        )
        names.update({inn: name for inn, name in rows})
    return names


async def save_debts(session: AsyncSession, on_date: date, rows: list[dict]) -> dict:
    document = await _current(session)
    if document is not None and document.status == "pending":
        raise ValueError("Долги сейчас передаются в 1С, подождите")
    keys = [(row["inn"], row["kind"]) for row in rows]
    repeated = sorted({inn for inn, kind in keys if keys.count((inn, kind)) > 1})
    if repeated:
        raise ValueError("Один ИНН указан дважды: " + ", ".join(repeated))
    names = await _names(session, {row["inn"] for row in rows if not row.get("name")})
    stored = [{
        "inn": row["inn"], "kind": row["kind"], "amount": round(float(row["amount"]), 2),
        "name": (row.get("name") or names.get(row["inn"]) or "").strip(),
    } for row in rows]
    if document is None:
        document = OneCOpeningDebt()
        session.add(document)
    document.on_date, document.rows = on_date, stored
    document.status, document.error = "draft", None
    await session.flush()
    return serialize_debts(document)


async def send_debts(session: AsyncSession) -> dict:
    document = await _current(session)
    if document is None or not document.rows:
        raise ValueError("Сначала добавьте и сохраните долги")
    unnamed = [row["inn"] for row in document.rows if not row["name"]]
    if unnamed:
        raise ValueError("Укажите название для ИНН: " + ", ".join(unnamed[:10]))
    document.status, document.error = "pending", None
    document.requested_at = now_moscow()
    await session.flush()
    return serialize_debts(document)


async def debt_jobs(session: AsyncSession) -> list[dict]:
    document = await _current(session)
    if document is None or document.status != "pending":
        return []
    return [{
        "id": document.id, "ref": REF, "rows": document.rows,
        "date": document.on_date.isoformat() + "T00:00:00",
    }]


async def apply_debt_result(session: AsyncSession, result: dict) -> None:
    document = await _current(session)
    if document is None or document.id != result["id"] or document.status != "pending":
        return
    error = result.get("error")
    document.status = "error" if error or not result.get("number") else "done"
    document.number = result.get("number") or document.number
    document.error = str(error)[:2000] if error else None
    await session.flush()

"""Договоры с поставщиками и покупателями."""

from __future__ import annotations

from datetime import date
from typing import Optional

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.models.partner import ClientContract, Customer, Provider


async def _client_role(session: AsyncSession, client_id: int) -> str:
    if await session.get(Provider, client_id) is not None:
        return "supplier"
    if await session.get(Customer, client_id) is not None:
        return "customer"
    raise LookupError("Контрагент не найден")


async def _sync_main_contract_to_client(session: AsyncSession, contract: ClientContract) -> None:
    """Основной договор дублируем в карточку: на нём держится обмен с УНФ."""
    model = Provider if contract.role == "supplier" else Customer
    client = await session.get(model, contract.client_id)
    if client is None:
        return
    client.one_c_contract_name = contract.name
    client.one_c_contract_number = contract.number
    client.one_c_contract_date = contract.contract_date
    client.one_c_contract_guid = contract.one_c_guid


async def _make_single_main(session: AsyncSession, contract: ClientContract) -> None:
    await session.execute(
        update(ClientContract)
        .where(
            ClientContract.client_id == contract.client_id,
            ClientContract.id != contract.id,
            ClientContract.is_main.is_(True),
        )
        .values(is_main=False)
    )


async def list_contracts(
    session: AsyncSession,
    *,
    client_id: Optional[int] = None,
    role: Optional[str] = None,
    active_only: bool = False,
) -> list[ClientContract]:
    stmt = select(ClientContract).order_by(
        ClientContract.is_main.desc(),
        ClientContract.contract_date.desc().nullslast(),
        ClientContract.id.desc(),
    )
    if client_id is not None:
        stmt = stmt.where(ClientContract.client_id == client_id)
    if role:
        stmt = stmt.where(ClientContract.role == role)
    if active_only:
        stmt = stmt.where(ClientContract.is_active.is_(True))
    return list((await session.execute(stmt)).scalars().all())


async def create_contract(session: AsyncSession, *, data: dict) -> ClientContract:
    client_id = int(data["client_id"])
    role = data.get("role") or await _client_role(session, client_id)
    data = {**data, "role": role}
    conditions = [
        ClientContract.client_id == client_id,
        ClientContract.number == data["number"],
    ]
    if data.get("contract_date") is None:
        conditions.append(ClientContract.contract_date.is_(None))
    else:
        conditions.append(ClientContract.contract_date == data["contract_date"])
    existing = (
        await session.execute(select(ClientContract).where(*conditions).limit(1))
    ).scalar_one_or_none()
    if existing is not None:
        raise ValueError("Такой договор (номер и дата) у контрагента уже есть")
    has_any = (
        await session.execute(
            select(ClientContract.id).where(ClientContract.client_id == client_id).limit(1)
        )
    ).first()
    contract = ClientContract(**data)
    if not has_any:
        contract.is_main = True
    session.add(contract)
    await session.flush()
    if contract.is_main:
        await _make_single_main(session, contract)
        await _sync_main_contract_to_client(session, contract)
    await session.commit()
    await session.refresh(contract)
    return contract


async def update_contract(session: AsyncSession, *, contract_id: int, data: dict) -> ClientContract:
    contract = await session.get(ClientContract, contract_id)
    if contract is None:
        raise LookupError("Договор не найден")
    for key, value in data.items():
        setattr(contract, key, value)
    await session.flush()
    if contract.is_main:
        await _make_single_main(session, contract)
        await _sync_main_contract_to_client(session, contract)
    await session.commit()
    await session.refresh(contract)
    return contract


async def delete_contract(session: AsyncSession, *, contract_id: int) -> None:
    contract = await session.get(ClientContract, contract_id)
    if contract is None:
        raise LookupError("Договор не найден")
    await session.delete(contract)
    await session.commit()


async def find_or_create_contract(
    session: AsyncSession,
    *,
    client_id: int,
    number: str,
    contract_date: Optional[date] = None,
    vat_rate=None,
) -> ClientContract:
    """Договор из входящего документа: ищем по номеру/дате, иначе заводим."""
    number = str(number or "").strip()
    stmt = select(ClientContract).where(
        ClientContract.client_id == client_id, ClientContract.number == number
    )
    if contract_date is not None:
        stmt = stmt.where(ClientContract.contract_date == contract_date)
    found = (await session.execute(stmt.limit(1))).scalar_one_or_none()
    if found is not None:
        return found
    return await create_contract(
        session,
        data={
            "client_id": client_id,
            "number": number,
            "contract_date": contract_date,
            "vat_rate": vat_rate,
            "is_main": False,
            "is_active": True,
            "prices_include_vat": True,
            "currency": "RUB",
        },
    )

"""Договоры с поставщиками и покупателями."""

from __future__ import annotations

import os
from datetime import date
from decimal import Decimal
from typing import Optional

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.models.diadoc import DiadocOutgoingDocument
from dz_fastapi.models.partner import ClientContract, Customer, Provider, SupplierReceipt
from dz_fastapi.services.upd_xml import extract_contract_info, extract_document_parties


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


async def create_contract(
    session: AsyncSession, *, data: dict, commit: bool = True
) -> ClientContract:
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
    if commit:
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
    role: Optional[str] = None,
    commit: bool = True,
) -> tuple[ClientContract, bool]:
    """Договор из документа: ищем по номеру/дате, иначе заводим.

    Возвращает (договор, создан_ли_сейчас).
    """
    number = str(number or "").strip()
    stmt = select(ClientContract).where(
        ClientContract.client_id == client_id, ClientContract.number == number
    )
    if contract_date is not None:
        stmt = stmt.where(ClientContract.contract_date == contract_date)
    found = (await session.execute(stmt.limit(1))).scalar_one_or_none()
    if found is not None:
        return found, False
    created = await create_contract(
        session,
        data={
            "client_id": client_id,
            "role": role,
            "number": number,
            "contract_date": contract_date,
            "vat_rate": vat_rate,
            "is_main": False,
            "is_active": True,
            "prices_include_vat": True,
            "currency": "RUB",
        },
        commit=commit,
    )
    return created, True


def _read_contract_ref(path: Optional[str]):
    if not path or not os.path.exists(os.path.abspath(path)):
        return None
    with open(os.path.abspath(path), "rb") as handle:
        return extract_contract_info(handle.read())


async def attach_contract_to_receipts(
    session: AsyncSession,
    *,
    provider_id: int,
    file_path: Optional[str],
    receipt_ids: list[int],
) -> Optional[ClientContract]:
    """Договор из документа поставщика → поступления (создаём, если нет)."""
    ref = _read_contract_ref(file_path)
    if ref is None or not receipt_ids:
        return None
    contract, _ = await find_or_create_contract(
        session,
        client_id=provider_id,
        number=ref.number,
        contract_date=ref.contract_date,
        vat_rate=ref.vat_rate,
        role="supplier",
        commit=False,
    )
    for receipt_id in receipt_ids:
        receipt = await session.get(SupplierReceipt, int(receipt_id))
        if receipt is None:
            continue
        if receipt.contract_id is None:
            receipt.contract_id = contract.id
        if receipt.vat_rate is None and ref.vat_rate is not None:
            receipt.vat_rate = Decimal(str(ref.vat_rate))
    await session.commit()
    return contract


async def import_customer_contracts_from_outgoing(
    session: AsyncSession, *, apply: bool = False
) -> dict:
    """Разовый проход по исходящим документам Диадок (реализации).

    Из XML берём договор покупателя и заводим его, если такого ещё нет.
    Покупатель определяется по customer_id документа, иначе по ИНН.
    Без ``apply`` ничего не меняется — только отчёт.
    """
    docs = (
        await session.execute(
            select(DiadocOutgoingDocument).order_by(DiadocOutgoingDocument.id)
        )
    ).scalars().all()
    report = {
        "documents": len(docs),
        "no_file": 0,
        "no_contract": 0,
        "no_customer": 0,
        "existing": 0,
        "created": [],
    }
    seen: set[tuple] = set()
    for doc in docs:
        path = doc.local_file_path
        if not path or not os.path.exists(os.path.abspath(path)):
            report["no_file"] += 1
            continue
        with open(os.path.abspath(path), "rb") as handle:
            payload = handle.read()
        ref = extract_contract_info(payload)
        if ref is None:
            report["no_contract"] += 1
            continue
        customer_id = doc.customer_id
        if customer_id is None:
            parties = extract_document_parties(payload)
            inn = parties.buyer_inn if parties else None
            if inn:
                customer_id = (
                    await session.execute(
                        select(Customer.id).where(Customer.inn == inn).limit(1)
                    )
                ).scalar_one_or_none()
        if customer_id is None:
            report["no_customer"] += 1
            continue
        key = (customer_id, ref.number, ref.contract_date)
        if key in seen:
            continue
        seen.add(key)
        existing = (
            await session.execute(
                select(ClientContract.id).where(
                    ClientContract.client_id == customer_id,
                    ClientContract.number == ref.number,
                    ClientContract.contract_date.is_(None)
                    if ref.contract_date is None
                    else ClientContract.contract_date == ref.contract_date,
                )
            )
        ).first()
        if existing:
            report["existing"] += 1
            continue
        entry = {
            "customer_id": customer_id,
            "number": ref.number,
            "date": ref.contract_date.isoformat() if ref.contract_date else None,
            "vat_rate": ref.vat_rate,
        }
        if apply:
            await find_or_create_contract(
                session,
                client_id=customer_id,
                number=ref.number,
                contract_date=ref.contract_date,
                vat_rate=ref.vat_rate,
                role="customer",
                commit=False,
            )
        report["created"].append(entry)
    if apply:
        await session.commit()
    return report

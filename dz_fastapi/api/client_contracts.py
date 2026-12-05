from typing import List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.db import get_session
from dz_fastapi.schemas.client_contract import (
    ClientContractCreate,
    ClientContractResponse,
    ClientContractUpdate,
)
from dz_fastapi.services import client_contracts as svc

router = APIRouter(prefix="/client-contracts", tags=["client-contracts"])


def _response(contract) -> ClientContractResponse:
    return ClientContractResponse.model_validate(contract)


@router.get("/", response_model=List[ClientContractResponse])
async def list_client_contracts(
    client_id: Optional[int] = Query(default=None),
    role: Optional[str] = Query(default=None, pattern="^(supplier|customer)$"),
    active_only: bool = Query(default=False),
    session: AsyncSession = Depends(get_session),
):
    contracts = await svc.list_contracts(
        session, client_id=client_id, role=role, active_only=active_only
    )
    return [_response(c) for c in contracts]


@router.post("/", response_model=ClientContractResponse, status_code=status.HTTP_201_CREATED)
async def create_client_contract(
    payload: ClientContractCreate,
    session: AsyncSession = Depends(get_session),
):
    try:
        contract = await svc.create_contract(session, data=payload.model_dump())
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return _response(contract)


@router.patch("/{contract_id}", response_model=ClientContractResponse)
async def update_client_contract(
    contract_id: int,
    payload: ClientContractUpdate,
    session: AsyncSession = Depends(get_session),
):
    try:
        contract = await svc.update_contract(
            session, contract_id=contract_id, data=payload.model_dump(exclude_unset=True)
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return _response(contract)


@router.delete("/{contract_id}")
async def delete_client_contract(
    contract_id: int,
    session: AsyncSession = Depends(get_session),
):
    try:
        await svc.delete_contract(session, contract_id=contract_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return {"id": contract_id, "deleted": True}

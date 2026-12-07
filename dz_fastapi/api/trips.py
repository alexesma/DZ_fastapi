"""Рейсы: состав, погрузка коробок, передача, ЭТрН."""
from datetime import datetime
from typing import Any, Optional

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.api.deps import get_current_user, require_admin
from dz_fastapi.core.db import get_session
from dz_fastapi.models.trip import Trip
from dz_fastapi.models.user import User
from dz_fastapi.services import trips as svc
from dz_fastapi.services.diadoc_integration import get_diadoc_client_for_session
from dz_fastapi.services.etrn import EtrnError

router = APIRouter(prefix="/trips", tags=["trips"])


class StopIn(BaseModel):
    customer_id: Optional[int] = None
    address_id: Optional[int] = None
    comment: Optional[str] = Field(default=None, max_length=500)


class TripIn(BaseModel):
    planned_at: datetime
    kind: str = "own"
    carrier_id: Optional[int] = None
    vehicle_id: Optional[int] = None
    driver_id: Optional[int] = None
    notes: Optional[str] = None
    stops: list[StopIn] = Field(default_factory=list)
    shipment_ids: list[int] = Field(default_factory=list)


class ShipmentsIn(BaseModel):
    shipment_ids: list[int] = Field(min_length=1)


class ScanIn(BaseModel):
    barcode: str = Field(min_length=1, max_length=128)


class CloseLoadingIn(BaseModel):
    note: Optional[str] = Field(default=None, max_length=500)


class HandOverIn(BaseModel):
    barcodes: list[str] = Field(min_length=1)
    received_by: str = Field(default="", max_length=255)
    result: str = "delivered"
    note: Optional[str] = Field(default=None, max_length=500)


class EtrnCreateIn(BaseModel):
    # масса брутто по клиентам, кг: {"<customer_id>": 12.5}
    weights: dict[int, float] = Field(default_factory=dict)


class TransportChangeIn(BaseModel):
    carrier_id: Optional[int] = None
    vehicle_id: Optional[int] = None
    driver_id: Optional[int] = None
    reason: Optional[str] = Field(default=None, max_length=300)


def _fail(exc: Exception):
    if isinstance(exc, (svc.TripError, EtrnError)):
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    raise exc


@router.get("")
async def list_trips(
    status: Optional[str] = None,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(get_current_user),
):
    stmt = select(Trip).order_by(Trip.planned_at.desc()).limit(200)
    if status:
        stmt = stmt.where(Trip.status == status)
    rows = (await session.execute(stmt)).scalars().all()
    return [await svc.trip_view(session, trip) for trip in rows]


@router.get("/{trip_id}")
async def get_trip(
    trip_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(get_current_user),
):
    try:
        return await svc.trip_view(session, await svc.load_trip(session, trip_id))
    except Exception as exc:
        _fail(exc)


@router.post("", status_code=201)
async def create_trip(
    body: TripIn,
    session: AsyncSession = Depends(get_session),
    user: User = Depends(require_admin),
):
    try:
        trip = await svc.create_trip(session, body.model_dump(), user.id)
        return await svc.trip_view(session, trip)
    except Exception as exc:
        await session.rollback()
        _fail(exc)


@router.post("/{trip_id}/shipments")
async def add_shipments(
    trip_id: int,
    body: ShipmentsIn,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        trip = await svc.add_shipments(session, trip_id, body.shipment_ids)
        return await svc.trip_view(session, trip)
    except Exception as exc:
        await session.rollback()
        _fail(exc)


@router.post("/{trip_id}/scan")
async def scan(
    trip_id: int,
    body: ScanIn,
    session: AsyncSession = Depends(get_session),
    user: User = Depends(get_current_user),
):
    try:
        return await svc.scan_package(session, trip_id, body.barcode, user.id)
    except Exception as exc:
        await session.rollback()
        _fail(exc)


@router.post("/{trip_id}/close-loading")
async def close_loading(
    trip_id: int,
    body: CloseLoadingIn,
    session: AsyncSession = Depends(get_session),
    user: User = Depends(get_current_user),
):
    try:
        trip = await svc.close_loading(session, trip_id, user.id, body.note)
        return await svc.trip_view(session, trip)
    except Exception as exc:
        await session.rollback()
        _fail(exc)


@router.post("/{trip_id}/depart")
async def depart(
    trip_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(get_current_user),
):
    try:
        return await svc.trip_view(session, await svc.depart(session, trip_id))
    except Exception as exc:
        await session.rollback()
        _fail(exc)


@router.post("/{trip_id}/hand-over")
async def hand_over(
    trip_id: int,
    body: HandOverIn,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(get_current_user),
):
    try:
        return await svc.hand_over(
            session, trip_id, barcodes=body.barcodes,
            received_by=body.received_by, result=body.result, note=body.note,
        )
    except Exception as exc:
        await session.rollback()
        _fail(exc)


@router.put("/{trip_id}/transport")
async def change_transport(
    trip_id: int,
    body: TransportChangeIn,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
) -> dict[str, Any]:
    try:
        return await svc.change_transport(session, trip_id, **body.model_dump())
    except Exception as exc:
        await session.rollback()
        _fail(exc)


@router.get("/{trip_id}/etrn-prefill/{customer_id}")
async def etrn_prefill(
    trip_id: int,
    customer_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        trip = await svc.load_trip(session, trip_id)
        data, missing = await svc.waybill_prefill(session, trip, customer_id)
        return {"data": data, "missing": missing}
    except Exception as exc:
        _fail(exc)


@router.post("/{trip_id}/etrn", status_code=201)
async def create_etrn(
    trip_id: int,
    body: Optional[EtrnCreateIn] = None,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        integration, _client = await get_diadoc_client_for_session(session)
        created = await svc.create_waybills(
            session, trip_id, integration=integration,
            weights=(body.weights if body else None),
        )
        return {"created": [int(w.id) for w in created]}
    except Exception as exc:
        await session.rollback()
        _fail(exc)


@router.post("/etrn/{waybill_id}/reissue", status_code=201)
async def reissue_etrn(
    waybill_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    """Новый черновик Т1 вместо отправленного после смены транспорта."""
    try:
        integration, _client = await get_diadoc_client_for_session(session)
        new = await svc.reissue_waybill(
            session, waybill_id, integration=integration
        )
        return {"created": int(new.id), "number": new.number}
    except Exception as exc:
        await session.rollback()
        _fail(exc)

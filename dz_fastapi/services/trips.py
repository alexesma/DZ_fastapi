"""Рейсы: состав, погрузка коробок, передача и связь с ЭТрН."""
from __future__ import annotations

from typing import Any, Optional

from sqlalchemy import String, cast, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.etrn import (
    EtrnWaybill,
    TransportAddress,
    TransportCarrier,
    TransportDriver,
    TransportVehicle,
)
from dz_fastapi.models.inventory import (
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
    ShipmentPackage,
    ShipmentPackageItem,
    StockOrderPackage,
    StockOrderPackageItem,
)
from dz_fastapi.models.notification import AppNotificationLevel
from dz_fastapi.models.partner import StockOrder, StockOrderItem
from dz_fastapi.models.trip import (
    DELIVERY_RESULTS,
    TRIP_KINDS,
    Trip,
    TripPackage,
    TripShipment,
    TripStop,
)
from dz_fastapi.services.diadoc_transport import kl_status_label
from dz_fastapi.services.etrn import EtrnError, _driver_snapshot, _vehicle_snapshot, box_guid


class TripError(ValueError):
    pass


async def _get(session: AsyncSession, model: Any, item_id: Any, what: str):
    row = await session.get(model, int(item_id))
    if row is None:
        raise TripError(f"{what} не найден (id={item_id})")
    return row


async def load_trip(session: AsyncSession, trip_id: int) -> Trip:
    trip = (
        await session.execute(
            select(Trip)
            .where(Trip.id == trip_id)
            .execution_options(populate_existing=True)
            .with_for_update(of=Trip)
        )
    ).scalar_one_or_none()
    if trip is None:
        raise TripError("Рейс не найден")
    return trip


def _check_transport(
    kind: str, carrier_id: Optional[int], vehicle_id: Optional[int]
) -> None:
    if kind not in TRIP_KINDS:
        raise TripError("Тип транспорта: own, customer или carrier")
    if kind == "carrier" and not carrier_id:
        raise TripError("Для стороннего перевозчика укажите перевозчика")
    if not (carrier_id or vehicle_id) and kind != "own":
        raise TripError("Укажите перевозчика или машину")


async def create_trip(
    session: AsyncSession, data: dict[str, Any], user_id: Optional[int]
) -> Trip:
    kind = data.get("kind") or "own"
    _check_transport(kind, data.get("carrier_id"), data.get("vehicle_id"))
    for key, model, what in (
        ("carrier_id", TransportCarrier, "Перевозчик"),
        ("vehicle_id", TransportVehicle, "Машина"),
        ("driver_id", TransportDriver, "Водитель"),
    ):
        if data.get(key):
            await _get(session, model, data[key], what)
    trip = Trip(
        planned_at=data["planned_at"],
        kind=kind,
        carrier_id=data.get("carrier_id"),
        vehicle_id=data.get("vehicle_id"),
        driver_id=data.get("driver_id"),
        notes=data.get("notes"),
        created_by_user_id=user_id,
    )
    session.add(trip)
    await session.flush()
    for index, stop in enumerate(data.get("stops") or [], start=1):
        session.add(TripStop(
            trip_id=trip.id, sequence=index,
            customer_id=stop.get("customer_id"),
            address_id=stop.get("address_id"),
            comment=stop.get("comment"),
        ))
    await session.flush()
    if data.get("shipment_ids"):
        await add_shipments(session, trip.id, list(data["shipment_ids"]))
    await session.commit()
    return await load_trip(session, trip.id)


async def add_shipments(
    session: AsyncSession, trip_id: int, shipment_ids: list[int]
) -> Trip:
    trip = await load_trip(session, trip_id)
    if trip.status not in ("planned", "loading"):
        raise TripError("В рейс после закрытия погрузки добавлять нельзя")
    stops = {s.customer_id: s for s in trip.stops if s.customer_id}
    for shipment_id in shipment_ids:
        shipment = await session.get(
            ShipmentDocument, shipment_id, populate_existing=True,
            with_for_update={"of": ShipmentDocument},
        )
        if shipment is None:
            raise TripError(f"Реализация не найдена (id={shipment_id})")
        if shipment.status == ShipmentDocumentStatus.CANCELLED:
            raise TripError(f"Реализация {shipment_id} отменена")
        other = await session.scalar(
            select(TripShipment).where(TripShipment.shipment_id == shipment.id)
        )
        if other is not None and other.trip_id != trip.id:
            raise TripError(f"Реализация {shipment_id} уже в рейсе №{other.trip_id}")
        if other is None:
            stop = stops.get(shipment.customer_id)
            if stop is None and shipment.customer_id:
                stop = TripStop(
                    trip_id=trip.id, sequence=len(trip.stops) + 1,
                    customer_id=shipment.customer_id,
                )
                session.add(stop)
                await session.flush()
                stops[shipment.customer_id] = stop
                trip.stops.append(stop)
            session.add(TripShipment(
                trip_id=trip.id, shipment_id=shipment.id,
                stop_id=stop.id if stop else None,
            ))
        if shipment.assembly_managed:
            await _add_realization_boxes(session, trip, shipment)
        elif other is None:
            packages = (await session.scalars(
                select(StockOrderPackage)
                .join(StockOrder, StockOrder.id == StockOrderPackage.stock_order_id)
                .where(StockOrder.shipment_document_id == shipment.id)
            )).all()
            for package in packages:
                session.add(TripPackage(
                    trip_id=trip.id, package_id=package.id, shipment_id=shipment.id,
                ))
    await session.commit()
    return await load_trip(session, trip_id)


async def _add_realization_boxes(session: AsyncSession, trip: Trip, shipment: ShipmentDocument):
    if shipment.status != ShipmentDocumentStatus.POSTED:
        raise TripError(f"Проведите реализацию {shipment.id} перед добавлением коробок в рейс")
    legacy = await session.scalar(select(TripPackage.id).where(
        TripPackage.trip_id == trip.id, TripPackage.shipment_id == shipment.id,
        TripPackage.package_id.is_not(None),
    ).limit(1))
    if legacy is not None:
        return
    boxes = (await session.scalars(
        select(ShipmentPackage).where(ShipmentPackage.document_id == shipment.id)
    )).all()
    if not boxes or any(box.sealed_at is None for box in boxes):
        raise TripError(f"В реализации {shipment.id} нет полного комплекта закрытых коробок")
    existing = set(await session.scalars(select(TripPackage.shipment_package_id).where(
        TripPackage.trip_id == trip.id, TripPackage.shipment_id == shipment.id,
    )))
    for box in boxes:
        if box.id not in existing:
            session.add(TripPackage(
                trip_id=trip.id, shipment_package_id=box.id, shipment_id=shipment.id,
            ))


# ------------------------------------------------------------ погрузка


def loading_progress(trip: Trip) -> dict[str, Any]:
    expected = list(trip.packages)
    loaded = [p for p in expected if p.loaded_at is not None]
    missing = [p for p in expected if p.loaded_at is None]
    return {
        "expected": len(expected),
        "loaded": len(loaded),
        "missing": [
            {"trip_package_id": p.id, "barcode": p.barcode,
             "shipment_id": p.shipment_id}
            for p in missing
        ],
    }


async def scan_package(
    session: AsyncSession, trip_id: int, barcode: str, user_id: Optional[int]
) -> dict[str, Any]:
    trip = await load_trip(session, trip_id)
    if trip.status not in ("planned", "loading"):
        raise TripError("Погрузка этого рейса уже закрыта")
    code = (barcode or "").strip()
    row = next((p for p in trip.packages if p.barcode == code), None)
    if row is None:
        elsewhere = await session.scalar(
            select(TripPackage.trip_id)
            .outerjoin(StockOrderPackage, StockOrderPackage.id == TripPackage.package_id)
            .outerjoin(ShipmentPackage, ShipmentPackage.id == TripPackage.shipment_package_id)
            .where(or_(
                StockOrderPackage.barcode == code,
                ("DZ-BOX-" + cast(ShipmentPackage.document_id, String)
                 + "-" + cast(ShipmentPackage.number, String)) == code,
            ))
        )
        if elsewhere is not None:
            raise TripError(f"Коробка {code} относится к рейсу №{elsewhere}")
        raise TripError(f"Коробки {code} нет в составе рейса")
    if row.loaded_at is not None:
        raise TripError(f"Коробка {code} уже отсканирована")
    row.loaded_at = now_moscow()
    row.loaded_by_user_id = user_id
    trip.status = "loading"
    await session.commit()
    return loading_progress(await load_trip(session, trip_id))


async def close_loading(
    session: AsyncSession, trip_id: int, user_id: Optional[int],
    note: Optional[str] = None,
) -> Trip:
    trip = await load_trip(session, trip_id)
    if trip.status not in ("planned", "loading"):
        raise TripError("Погрузка уже закрыта")
    for link in trip.shipments:
        shipment = await session.get(
            ShipmentDocument, link.shipment_id, populate_existing=True,
            with_for_update={"of": ShipmentDocument},
        )
        if shipment is not None and shipment.assembly_managed:
            await _add_realization_boxes(session, trip, shipment)
    trip = await load_trip(session, trip_id)
    progress = loading_progress(trip)
    if progress["missing"] and not (note or "").strip():
        codes = ", ".join(m["barcode"] for m in progress["missing"][:10])
        raise TripError(
            f"Не отсканировано коробок: {len(progress['missing'])} ({codes}). "
            "Досканируйте или закройте погрузку с причиной"
        )
    trip.status = "loaded"
    trip.loading_closed_at = now_moscow()
    trip.loading_closed_by_user_id = user_id
    trip.loading_close_note = (note or "").strip()[:500] or None
    await session.commit()
    return await load_trip(session, trip_id)


async def depart(session: AsyncSession, trip_id: int) -> Trip:
    trip = await load_trip(session, trip_id)
    if trip.status != "loaded":
        raise TripError("Выезд возможен после закрытия погрузки")
    trip.status = "in_transit"
    trip.departed_at = now_moscow()
    await session.commit()
    return await load_trip(session, trip_id)


async def hand_over(
    session: AsyncSession, trip_id: int, *, barcodes: list[str],
    received_by: str, result: str = "delivered", note: Optional[str] = None,
) -> dict[str, Any]:
    trip = await load_trip(session, trip_id)
    if trip.status not in ("loaded", "in_transit"):
        raise TripError("Передача возможна после закрытия погрузки")
    if result not in DELIVERY_RESULTS:
        raise TripError("Результат: delivered, refused или lost")
    if result == "delivered" and not (received_by or "").strip():
        raise TripError("Укажите, кто принял коробки")
    by_code = {p.barcode: p for p in trip.packages}
    now = now_moscow()
    for code in barcodes:
        row = by_code.get(code.strip())
        if row is None:
            raise TripError(f"Коробки {code} нет в рейсе")
        if row.loaded_at is None:
            raise TripError(f"Коробка {code} не была погружена")
        row.handed_over_at = now
        row.received_by = (received_by or "").strip() or None
        row.delivery_result = result
        row.delivery_note = (note or "").strip()[:500] or None
    handed = [p for p in trip.packages if p.loaded_at is not None]
    if handed and all(p.delivery_result for p in handed):
        trip.status = "completed"
        trip.completed_at = now
    await session.commit()
    return await trip_view(session, await load_trip(session, trip_id))


# ------------------------------------------------------------- ЭТрН


async def _warehouse_address(session: AsyncSession) -> Optional[TransportAddress]:
    return (await session.scalars(
        select(TransportAddress)
        .where(TransportAddress.kind == "warehouse",
               TransportAddress.is_active.is_(True))
        .order_by(TransportAddress.id).limit(1)
    )).first()


async def cargo_weight(
    session: AsyncSession, package_ids: list[int], shipment_package_ids: list[int] | None = None,
) -> tuple[float, int]:
    """Масса коробок, кг, и число позиций без известного веса."""
    rows = []
    if package_ids:
        rows.extend((await session.execute(
            select(StockOrderPackageItem.quantity, AutoPart.weight)
            .join(StockOrderItem, StockOrderItem.id == StockOrderPackageItem.stock_order_item_id)
            .outerjoin(AutoPart, AutoPart.id == StockOrderItem.autopart_id)
            .where(StockOrderPackageItem.package_id.in_(package_ids))
        )).all())
    if shipment_package_ids:
        rows.extend((await session.execute(
            select(ShipmentPackageItem.quantity, AutoPart.weight)
            .join(
                ShipmentDocumentItem,
                ShipmentDocumentItem.id == ShipmentPackageItem.shipment_item_id,
            )
            .outerjoin(AutoPart, AutoPart.id == ShipmentDocumentItem.autopart_id)
            .where(ShipmentPackageItem.package_id.in_(shipment_package_ids))
        )).all())
    total = sum(int(qty) * float(weight) for qty, weight in rows if weight)
    unknown = sum(1 for _, weight in rows if not weight)
    return round(total, 3), unknown


async def waybill_prefill(
    session: AsyncSession, trip: Trip, customer_id: int,
    gross_weight: Optional[float] = None,
) -> tuple[dict[str, Any], list[str]]:
    """Данные Т1 из рейса для одного получателя и список недостающего.

    Масса груза считается по весу позиций в коробках; если вес известен
    не у всех позиций, массу нужно указать вручную (gross_weight, кг).
    """
    docs = []
    for link in trip.shipments:
        doc = await session.get(ShipmentDocument, link.shipment_id)
        if doc is not None and doc.customer_id == customer_id:
            docs.append(doc)
    if not docs:
        raise TripError("В рейсе нет реализаций этого клиента")
    first = docs[0]
    doc_ids = {d.id for d in docs}
    customer_packages = [p for p in trip.packages if p.shipment_id in doc_ids]
    places = len(customer_packages)
    computed, unknown = await cargo_weight(
        session, [p.package_id for p in customer_packages if p.package_id is not None],
        [p.shipment_package_id for p in customer_packages if p.shipment_package_id is not None],
    )
    weight = gross_weight if gross_weight else computed
    stop = next((s for s in trip.stops if s.customer_id == customer_id), None)
    warehouse = await _warehouse_address(session)
    number = first.doc_number or f"SHIP-{first.id}"
    data: dict[str, Any] = {
        "number": f"ТрН-{number}",
        "date": trip.planned_at.date().isoformat(),
        "order_number": number,
        "shipment_id": int(first.id),
        "customer_id": customer_id,
        "carrier_id": trip.carrier_id,
        "driver_id": trip.driver_id,
        "vehicle_id": trip.vehicle_id,
        "loading_address_id": warehouse.id if warehouse else None,
        "delivery_address_id": stop.address_id if stop else None,
        "loading_arrival_at": trip.planned_at.isoformat(),
        "loading_departure_at": trip.planned_at.isoformat(),
        "cargo": [{
            "name": "Автозапчасти", "places": places, "gross_weight": weight,
        }],
        "weight_computed": computed,
        "weight_unknown_items": unknown,
    }
    missing = []
    if not weight:
        missing.append("масса груза (нет веса у позиций)")
    elif unknown and not gross_weight:
        missing.append(f"масса груза (вес неизвестен у {unknown} поз.)")
    for key, text in (
        ("carrier_id", "перевозчик"), ("driver_id", "водитель"),
        ("vehicle_id", "машина"), ("loading_address_id", "адрес склада"),
        ("delivery_address_id", "адрес доставки"),
    ):
        if not data.get(key):
            missing.append(text)
    if not places:
        missing.append("коробки по реализациям")
    return data, missing


async def create_waybills(
    session: AsyncSession, trip_id: int, *, integration: Any,
    overrides: Optional[dict[str, Any]] = None,
    weights: Optional[dict[int, float]] = None,
) -> list[EtrnWaybill]:
    """Черновики Т1 по одному на каждого клиента рейса.

    weights — масса брутто по клиентам (кг), когда вес позиций неизвестен.
    """
    from dz_fastapi.services.etrn import upsert_outgoing_draft

    trip = await load_trip(session, trip_id)
    customers = []
    for link in trip.shipments:
        doc = await session.get(ShipmentDocument, link.shipment_id)
        if doc is not None and doc.customer_id not in customers:
            customers.append(doc.customer_id)
    existing = {
        w.customer_id for w in (await session.scalars(
            select(EtrnWaybill).where(EtrnWaybill.trip_id == trip.id)
        )).all()
    }
    created: list[EtrnWaybill] = []
    for customer_id in customers:
        if customer_id in existing:
            continue
        data, missing = await waybill_prefill(
            session, trip, customer_id,
            gross_weight=(weights or {}).get(int(customer_id)),
        )
        if missing:
            raise TripError("Для ЭТрН не хватает: " + ", ".join(missing))
        if not (overrides or {}).get("consignee_box_id"):
            from dz_fastapi.services.diadoc_outgoing import resolve_diadoc_box_for_customer

            data["consignee_box_id"] = await resolve_diadoc_box_for_customer(
                session, customer_id=int(customer_id)
            )
        data.update(overrides or {})
        try:
            waybill = await upsert_outgoing_draft(
                session, integration=integration, data=data
            )
        except EtrnError as exc:
            raise TripError(str(exc)) from exc
        waybill.trip_id = trip.id
        await session.commit()
        created.append(waybill)
    return created


async def reissue_waybill(
    session: AsyncSession, waybill_id: int, *, integration: Any
) -> EtrnWaybill:
    """Новый черновик Т1 вместо отправленного, когда в рейсе сменили транспорт.

    Старая ЭТрН остаётся в Диадоке и помечается «заменена»; её нужно
    аннулировать там вручную. Номер нового документа получает суффикс.
    """
    from dz_fastapi.services.etrn import upsert_outgoing_draft

    old = await session.get(EtrnWaybill, int(waybill_id))
    if old is None or old.trip_id is None:
        raise TripError("ЭТрН рейса не найдена")
    change = (old.payload or {}).get("trip_change") or {}
    if not change.get("needs_reissue"):
        raise TripError("Эта ЭТрН не требует переоформления")
    trip = await load_trip(session, int(old.trip_id))
    old_payload = old.payload or {}
    weight = ((old_payload.get("cargo") or [{}])[0]).get("gross_weight")
    data, missing = await waybill_prefill(
        session, trip, int(old.customer_id), gross_weight=weight or None
    )
    if missing:
        raise TripError("Для ЭТрН не хватает: " + ", ".join(missing))
    base = (old.number or data["number"]).split("/П")[0]
    revision = 2 + int(change.get("revision") or 0)
    data["number"] = f"{base}/П{revision}"
    data["consignee_box_id"] = (old_payload.get("consignee") or {}).get("box_id")
    data["consignee_phone"] = (old_payload.get("consignee") or {}).get("phone")
    data["consignee_name"] = (old_payload.get("consignee") or {}).get("name")
    try:
        new = await upsert_outgoing_draft(
            session, integration=integration, data=data
        )
    except EtrnError as exc:
        raise TripError(str(exc)) from exc
    new.trip_id = trip.id
    new_payload = dict(new.payload or {})
    new_payload["reissue_of"] = int(old.id)
    new_payload["trip_change"] = {"revision": revision - 1}
    new.payload = new_payload
    old_payload = dict(old_payload)
    old_payload["trip_change"] = {
        **change, "needs_reissue": False, "superseded_by": int(new.id),
        "revision": revision - 1,
    }
    old.payload = old_payload
    await session.commit()
    return new


async def change_transport(
    session: AsyncSession, trip_id: int, *,
    carrier_id: Optional[int] = None, vehicle_id: Optional[int] = None,
    driver_id: Optional[int] = None, reason: Optional[str] = None,
) -> dict[str, Any]:
    """Сменить перевозчика/машину/водителя и обновить ЭТрН рейса."""
    trip = await load_trip(session, trip_id)
    if trip.status in ("completed", "cancelled"):
        raise TripError("Рейс завершён")
    for value, model, what, attr in (
        (carrier_id, TransportCarrier, "Перевозчик", "carrier_id"),
        (vehicle_id, TransportVehicle, "Машина", "vehicle_id"),
        (driver_id, TransportDriver, "Водитель", "driver_id"),
    ):
        if value:
            await _get(session, model, value, what)
            setattr(trip, attr, int(value))
    carrier = await session.get(TransportCarrier, trip.carrier_id) \
        if trip.carrier_id else None
    driver = await session.get(TransportDriver, trip.driver_id) \
        if trip.driver_id else None
    vehicle = await session.get(TransportVehicle, trip.vehicle_id) \
        if trip.vehicle_id else None
    updated: list[int] = []
    reissue: list[int] = []
    waybills = (await session.scalars(
        select(EtrnWaybill).where(EtrnWaybill.trip_id == trip.id)
    )).all()
    for waybill in waybills:
        if ((waybill.payload or {}).get("trip_change") or {}).get("superseded_by"):
            continue
        waybill.carrier_id = trip.carrier_id
        waybill.driver_id = trip.driver_id
        waybill.vehicle_id = trip.vehicle_id
        payload = dict(waybill.payload or {})
        if waybill.status in ("draft", "error") and not waybill.t1_message_id:
            if carrier is not None:
                payload["carrier"] = {
                    "name": carrier.name, "inn": carrier.inn,
                    "kpp": carrier.kpp, "phone": carrier.phone,
                    "box_id": box_guid(carrier.diadoc_box_id)
                    if carrier.diadoc_box_id else None,
                }
                waybill.counteragent_box_id = payload["carrier"]["box_id"]
            if driver is not None:
                payload["driver"] = _driver_snapshot(driver)
            if vehicle is not None:
                payload["vehicle"] = _vehicle_snapshot(vehicle)
            waybill.payload = payload
            waybill.last_error = None
            updated.append(int(waybill.id))
        else:
            # Т1 уже отправлен/подписан: менять нельзя, нужно переоформление.
            payload["trip_change"] = {
                "needs_reissue": True,
                "at": now_moscow().isoformat(),
                "reason": (reason or "").strip()[:300] or None,
            }
            waybill.payload = payload
            reissue.append(int(waybill.id))
    if reissue:
        from dz_fastapi.services.notifications import create_admin_notifications

        await create_admin_notifications(
            session,
            title=f"Рейс №{trip.id}: смена машины или водителя",
            message=(
                "ЭТрН уже отправлены: " + ", ".join(f"#{i}" for i in reissue)
                + ". Данные в них не изменить — нужно переоформить документ."
            ),
            level=AppNotificationLevel.ERROR,
            link="/trips",
            payload={"kind": "trip_transport_changed", "trip_id": int(trip.id)},
            commit=False,
        )
    await session.commit()
    return {"updated_waybills": updated, "needs_reissue": reissue}


# --------------------------------------------------------------- вид


def _waybill_view(waybill: EtrnWaybill) -> dict[str, Any]:
    change = (waybill.payload or {}).get("trip_change") or {}
    return {
        "id": int(waybill.id),
        "customer_id": waybill.customer_id,
        "number": waybill.number,
        "status": waybill.status,
        "stage": kl_status_label(waybill.kl_status) if waybill.kl_status else None,
        "t3_state": waybill.t3_state,
        "t3_result": waybill.t3_result,
        "error": waybill.last_error or waybill.gis_status_text,
        "needs_reissue": bool(change.get("needs_reissue")),
        "superseded_by": change.get("superseded_by"),
        "reissue_of": (waybill.payload or {}).get("reissue_of"),
    }


async def trip_view(session: AsyncSession, trip: Trip) -> dict[str, Any]:
    waybills = (await session.scalars(
        select(EtrnWaybill).where(EtrnWaybill.trip_id == trip.id)
        .order_by(EtrnWaybill.id)
    )).all()
    progress = loading_progress(trip)
    return {
        "id": int(trip.id),
        "planned_at": trip.planned_at,
        "kind": trip.kind,
        "status": trip.status,
        "carrier": trip.carrier.name if trip.carrier else None,
        "vehicle": trip.vehicle.plate_number if trip.vehicle else None,
        "driver": (
            f"{trip.driver.last_name} {trip.driver.first_name}"
            if trip.driver else None
        ),
        "notes": trip.notes,
        "loading_closed_at": trip.loading_closed_at,
        "loading_close_note": trip.loading_close_note,
        "stops": [
            {"id": s.id, "sequence": s.sequence, "customer_id": s.customer_id,
             "address_id": s.address_id, "comment": s.comment}
            for s in trip.stops
        ],
        "shipment_ids": [s.shipment_id for s in trip.shipments],
        "loading": progress,
        "packages": [
            {
                "barcode": p.barcode,
                "shipment_id": p.shipment_id,
                "loaded_at": p.loaded_at,
                "handed_over_at": p.handed_over_at,
                "received_by": p.received_by,
                "delivery_result": p.delivery_result,
                "delivery_note": p.delivery_note,
            }
            for p in trip.packages
        ],
        "handed_over": sum(1 for p in trip.packages if p.handed_over_at),
        "waybills": [_waybill_view(w) for w in waybills],
    }

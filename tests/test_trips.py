from datetime import datetime

import pytest
from sqlalchemy import select

from dz_fastapi.core.time import MOSCOW_TZ
from dz_fastapi.models.etrn import (
    EtrnWaybill,
    TransportAddress,
    TransportCarrier,
    TransportDriver,
    TransportVehicle,
)
from dz_fastapi.models.inventory import (
    ShipmentDocument,
    ShipmentDocumentStatus,
    StockOrderPackage,
    StockOrderPackageItem,
)
from dz_fastapi.models.partner import StockOrder, StockOrderItem
from dz_fastapi.models.settings import DiadocIntegrationSettings
from dz_fastapi.services import trips as svc

BOX = "11111111-1111-1111-1111-111111111111"
CARRIER_BOX = "22222222-2222-2222-2222-222222222222"
CLIENT_BOX = "33333333-3333-3333-3333-333333333333"
ADDRESS = {
    "zip_code": "620050", "region_code": "66", "city": "Екатеринбург",
    "street": "Ленина", "building": "1",
}


def _integration():
    return DiadocIntegrationSettings(
        etrn_enabled=True, environment="staging", box_id_guid=BOX
    )


async def _fixture(session, customer, packages=2, autopart=None, weight=0.5):
    doc = ShipmentDocument(
        doc_number="РТ-1", doc_date=datetime(2026, 11, 17, 15, tzinfo=MOSCOW_TZ),
        status=ShipmentDocumentStatus.POSTED, customer_id=customer.id,
    )
    session.add(doc)
    await session.flush()
    order = StockOrder(customer_id=customer.id, shipment_document_id=doc.id)
    session.add(order)
    await session.flush()
    if autopart is not None:
        autopart.weight = weight
        item = StockOrderItem(
            stock_order_id=order.id, autopart_id=autopart.id, quantity=packages * 2
        )
        session.add(item)
        await session.flush()
    for number in range(1, packages + 1):
        package = StockOrderPackage(
            stock_order_id=order.id, sequence_number=number,
            barcode=f"BOX-{doc.id}-{number}",
        )
        session.add(package)
        await session.flush()
        if autopart is not None:
            session.add(StockOrderPackageItem(
                package_id=package.id, stock_order_item_id=item.id, quantity=2
            ))
    carrier = TransportCarrier(name="ИП Перевозчик", diadoc_box_id=CARRIER_BOX)
    session.add(carrier)
    await session.flush()
    driver = TransportDriver(
        carrier_id=carrier.id, last_name="Кислицын", first_name="Михаил"
    )
    vehicle = TransportVehicle(carrier_id=carrier.id, plate_number="В777УС116")
    warehouse = TransportAddress(kind="warehouse", label="Склад", **ADDRESS)
    delivery = TransportAddress(
        kind="customer", label="Клиент", customer_id=customer.id, **ADDRESS
    )
    session.add_all([driver, vehicle, warehouse, delivery])
    await session.commit()
    return doc, carrier, driver, vehicle, delivery


async def _trip(session, customer, autopart=None, **kwargs):
    doc, carrier, driver, vehicle, delivery = await _fixture(
        session, customer, autopart=autopart
    )
    trip = await svc.create_trip(session, {
        "planned_at": datetime(2026, 11, 18, 9, tzinfo=MOSCOW_TZ),
        "kind": "carrier", "carrier_id": carrier.id, "vehicle_id": vehicle.id,
        "driver_id": driver.id,
        "stops": [{"customer_id": customer.id, "address_id": delivery.id}],
        "shipment_ids": [doc.id], **kwargs,
    }, user_id=None)
    return trip, doc, carrier, driver, vehicle


@pytest.mark.asyncio
async def test_trip_collects_packages_and_one_trip_per_shipment(
    test_session, created_customers
):
    trip, doc, *_ = await _trip(test_session, created_customers[0])
    assert len(trip.packages) == 2
    with pytest.raises(svc.TripError, match="уже в рейсе"):
        await svc.create_trip(test_session, {
            "planned_at": datetime(2026, 11, 19, 9, tzinfo=MOSCOW_TZ),
            "kind": "own", "shipment_ids": [doc.id],
        }, user_id=None)


@pytest.mark.asyncio
async def test_loading_shows_missing_box_and_blocks_close(
    test_session, created_customers
):
    trip, doc, *_ = await _trip(test_session, created_customers[0])
    progress = await svc.scan_package(test_session, trip.id, f"BOX-{doc.id}-1", None)
    assert progress["loaded"] == 1
    assert [m["barcode"] for m in progress["missing"]] == [f"BOX-{doc.id}-2"]
    with pytest.raises(svc.TripError, match="Не отсканировано"):
        await svc.close_loading(test_session, trip.id, None)
    with pytest.raises(svc.TripError, match="уже отсканирована"):
        await svc.scan_package(test_session, trip.id, f"BOX-{doc.id}-1", None)
    with pytest.raises(svc.TripError, match="нет в составе"):
        await svc.scan_package(test_session, trip.id, "FOREIGN", None)
    closed = await svc.close_loading(
        test_session, trip.id, None, note="коробка осталась на складе"
    )
    assert closed.status == "loaded"


@pytest.mark.asyncio
async def test_hand_over_records_receiver_and_completes(
    test_session, created_customers
):
    trip, doc, *_ = await _trip(test_session, created_customers[0])
    for number in (1, 2):
        await svc.scan_package(test_session, trip.id, f"BOX-{doc.id}-{number}", None)
    await svc.close_loading(test_session, trip.id, None)
    with pytest.raises(svc.TripError, match="кто принял"):
        await svc.hand_over(test_session, trip.id, barcodes=[f"BOX-{doc.id}-1"],
                            received_by="")
    view = await svc.hand_over(
        test_session, trip.id, barcodes=[f"BOX-{doc.id}-1", f"BOX-{doc.id}-2"],
        received_by="Петров П.",
    )
    assert view["handed_over"] == 2
    assert view["status"] == "completed"
    assert {p["received_by"] for p in view["packages"]} == {"Петров П."}


@pytest.mark.asyncio
async def test_waybill_from_trip_and_transport_change(
    test_session, created_customers, created_autopart
):
    customer = created_customers[0]
    trip, doc, carrier, driver, vehicle = await _trip(
        test_session, customer, created_autopart
    )
    prefill, missing = await svc.waybill_prefill(
        test_session, await svc.load_trip(test_session, trip.id), customer.id
    )
    assert missing == []
    assert prefill["cargo"][0]["places"] == 2
    assert prefill["cargo"][0]["gross_weight"] == 2.0  # 2 коробки × 2 шт × 0.5 кг

    created = await svc.create_waybills(
        test_session, trip.id, integration=_integration(),
        overrides={"consignee_box_id": CLIENT_BOX},
    )
    assert len(created) == 1
    waybill_id = created[0].id

    # новая машина и водитель: неотправленный черновик обновляется
    new_vehicle = TransportVehicle(carrier_id=carrier.id, plate_number="А111АА66")
    new_driver = TransportDriver(
        carrier_id=carrier.id, last_name="Иванов", first_name="Иван"
    )
    test_session.add_all([new_vehicle, new_driver])
    await test_session.commit()
    result = await svc.change_transport(
        test_session, trip.id, vehicle_id=new_vehicle.id, driver_id=new_driver.id
    )
    assert result == {"updated_waybills": [waybill_id], "needs_reissue": []}
    waybill = await test_session.get(EtrnWaybill, waybill_id)
    await test_session.refresh(waybill)
    assert waybill.payload["vehicle"]["plate_number"] == "А111АА66"
    assert waybill.payload["driver"]["last_name"] == "Иванов"

    # уже отправленный документ не меняем, а помечаем на переоформление
    waybill.status = "sent"
    waybill.t1_message_id = "M-1"
    await test_session.commit()
    result = await svc.change_transport(
        test_session, trip.id, vehicle_id=vehicle.id, reason="поломка"
    )
    assert result["needs_reissue"] == [waybill_id]
    view = await svc.trip_view(
        test_session, await svc.load_trip(test_session, trip.id)
    )
    assert view["waybills"][0]["needs_reissue"] is True
    assert view["waybills"][0]["status"] == "sent"
    rows = (await test_session.execute(select(EtrnWaybill))).scalars().all()
    assert len(rows) == 1


@pytest.mark.asyncio
async def test_waybill_requires_complete_trip(test_session, created_customers):
    customer = created_customers[0]
    doc, *_ = await _fixture(test_session, customer)
    trip = await svc.create_trip(test_session, {
        "planned_at": datetime(2026, 11, 18, 9, tzinfo=MOSCOW_TZ),
        "kind": "own", "shipment_ids": [doc.id],
    }, user_id=None)
    with pytest.raises(svc.TripError, match="не хватает"):
        await svc.create_waybills(
            test_session, trip.id, integration=_integration()
        )


@pytest.mark.asyncio
async def test_unknown_weight_needs_manual_value(test_session, created_customers, created_autopart):
    customer = created_customers[0]
    trip, *_ = await _trip(test_session, customer, created_autopart)
    created_autopart.weight = None
    await test_session.commit()
    loaded = await svc.load_trip(test_session, trip.id)
    _, missing = await svc.waybill_prefill(test_session, loaded, customer.id)
    assert any("масса" in m for m in missing)
    data, missing = await svc.waybill_prefill(
        test_session, loaded, customer.id, gross_weight=7.5
    )
    assert missing == []
    assert data["cargo"][0]["gross_weight"] == 7.5


@pytest.mark.asyncio
async def test_reissue_creates_new_draft_and_marks_old(
    test_session, created_customers, created_autopart
):
    customer = created_customers[0]
    trip, doc, carrier, driver, vehicle = await _trip(
        test_session, customer, created_autopart
    )
    created = await svc.create_waybills(
        test_session, trip.id, integration=_integration(),
        overrides={"consignee_box_id": CLIENT_BOX},
    )
    old = created[0]
    old.status = "sent"
    old.t1_message_id = "M-1"
    await test_session.commit()
    new_vehicle = TransportVehicle(carrier_id=carrier.id, plate_number="А111АА66")
    test_session.add(new_vehicle)
    await test_session.commit()
    await svc.change_transport(test_session, trip.id, vehicle_id=new_vehicle.id)

    new = await svc.reissue_waybill(test_session, old.id, integration=_integration())
    await test_session.refresh(old)

    assert new.id != old.id
    assert new.number.endswith("/П2")
    assert new.payload["vehicle"]["plate_number"] == "А111АА66"
    assert new.payload["consignee"]["box_id"] == CLIENT_BOX
    assert old.payload["trip_change"]["superseded_by"] == new.id
    assert old.payload["trip_change"]["needs_reissue"] is False
    with pytest.raises(svc.TripError, match="не требует"):
        await svc.reissue_waybill(test_session, old.id, integration=_integration())
    # повторная смена машины не помечает уже заменённую ЭТрН
    result = await svc.change_transport(test_session, trip.id, vehicle_id=vehicle.id)
    assert old.id not in result["needs_reissue"]

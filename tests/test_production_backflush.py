from datetime import datetime, timedelta
from decimal import Decimal

import pytest
from sqlalchemy import func, select

from dz_fastapi.core.time import MOSCOW_TZ, now_moscow
from dz_fastapi.models.autopart import AutoPart, LocationType, StorageLocation
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.cross import AutoPartCross
from dz_fastapi.models.diadoc import DiadocOutgoingDocument
from dz_fastapi.models.inventory import (
    LotSourceType,
    MovementType,
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
    StockByLocation,
    StockLotRole,
    SyncStatus,
    Warehouse,
)
from dz_fastapi.models.partner import Customer
from dz_fastapi.services.diadoc_shipment_posting import (
    apply_imported_shipment_stock,
    reapply_imported_shipments,
)
from dz_fastapi.services.inventory_stock import _apply_stock_delta, _create_stock_lot
from dz_fastapi.services.production_backflush import ensure_consumables, get_production_settings
from dz_fastapi.services.production_groups import sync_production_groups


async def _stock(session, part_id) -> int:
    return int(
        (
            await session.execute(
                select(func.coalesce(func.sum(StockByLocation.quantity), 0)).where(
                    StockByLocation.autopart_id == part_id
                )
            )
        ).scalar_one()
    )


async def _add_lot(session, part_id, location_id, quantity, cost, *, role=None):
    lot = await _create_stock_lot(
        session,
        autopart_id=part_id,
        storage_location_id=location_id,
        quantity=quantity,
        source_type=LotSourceType.RECEIPT,
        cost_price=Decimal(cost),
        received_at=now_moscow() - timedelta(days=5),
        inventory_role=role,
    )
    await _apply_stock_delta(
        session,
        autopart_id=part_id,
        storage_location_id=location_id,
        quantity_delta=quantity,
        movement_type=MovementType.RECEIPT,
        stock_lot_id=lot.id,
    )
    return lot


async def _world(session, *, material_qty: int, wanted: int):
    own = Brand(name="DRAGONZAP")
    other = Brand(name="GEELY")
    warehouse = Warehouse(name="Основной склад", is_active=True)
    customer = Customer(name="Клиент", inn="7700000009")
    session.add_all([own, other, warehouse, customer])
    await session.flush()
    finished = AutoPart(brand_id=own.id, oem_number="DZ1014003218", name="Готовая позиция")
    material = AutoPart(brand_id=other.id, oem_number="1014003218", name="Сырьё")
    session.add_all([finished, material])
    await session.flush()
    session.add(
        AutoPartCross(
            source_autopart_id=finished.id,
            cross_autopart_id=material.id,
            cross_brand_id=other.id,
            cross_oem_number=material.oem_number,
            priority=10,
        )
    )
    location = StorageLocation(
        name="MAT", warehouse_id=warehouse.id, location_type=LocationType.OTHER
    )
    session.add(location)
    await session.flush()
    await sync_production_groups(session)
    settings = await ensure_consumables(session)
    if material_qty:
        await _add_lot(
            session,
            material.id,
            location.id,
            material_qty,
            "10",
            role=StockLotRole.DRAGONZAP_MATERIAL,
        )
    # Пакет в сантиметрах (10 м = 1000 см по 0,05 ₽/см), этикетки по 2 ₽.
    await _add_lot(session, settings.package_autopart_id, location.id, 1000, "0.05")
    await _add_lot(session, settings.label_autopart_id, location.id, 10, "2")
    outgoing = DiadocOutgoingDocument(
        environment="staging",
        from_box_id_guid="box-1",
        to_box_id_guid="box-c",
        customer_id=customer.id,
        source_type="diadoc_external",
        type_named_id="UniversalTransferDocument",
        file_name="upd.xml",
        local_file_path="/nonexistent/upd.xml",
        document_number="1",
        entity_id="entity-1",
        message_id="message-1",
        status="sent",
        is_draft=False,
    )
    session.add(outgoing)
    await session.flush()
    shipment = ShipmentDocument(
        doc_number="5969",
        doc_date=datetime(2026, 12, 2, 12, 0, tzinfo=MOSCOW_TZ),
        status=ShipmentDocumentStatus.IMPORTED,
        customer_id=customer.id,
        sync_status=SyncStatus.SYNCED,
        source_diadoc_document_id=outgoing.id,
    )
    session.add(shipment)
    await session.flush()
    item = ShipmentDocumentItem(
        document_id=shipment.id, autopart_id=finished.id, quantity=wanted, price=Decimal("100")
    )
    session.add(item)
    await session.commit()
    return finished, material, settings, shipment, item


@pytest.mark.asyncio
async def test_ensure_consumables_creates_package_and_label_once(test_session):
    session = test_session
    session.add(Brand(name="DRAGONZAP"))
    await session.flush()
    first = await ensure_consumables(session)
    await session.commit()
    again = await ensure_consumables(session)
    assert first.package_autopart_id == again.package_autopart_id
    assert first.label_autopart_id == again.label_autopart_id
    assert first.package_length_cm == 30
    count = (
        await session.execute(
            select(func.count(AutoPart.id)).where(AutoPart.oem_number.in_(["DZPACKAGE", "DZLABEL"]))
        )
    ).scalar_one()
    assert count == 2


@pytest.mark.asyncio
async def test_shipment_without_finished_stock_triggers_production_with_package_and_label(
    test_session,
):
    finished, material, settings, shipment, item = await _world(
        test_session, material_qty=10, wanted=3
    )

    result = await apply_imported_shipment_stock(test_session, shipment.id)
    await test_session.commit()

    assert result == {"applied": True, "written": 3, "covered": 0, "shortage": 0}
    assert await _stock(test_session, material.id) == 7  # 1 шт. сырья на 1 готовую
    assert await _stock(test_session, settings.package_autopart_id) == 1000 - 3 * 30
    assert await _stock(test_session, settings.label_autopart_id) == 10 - 3
    assert await _stock(test_session, finished.id) == 0  # выпущено ровно под реализацию
    await test_session.refresh(item)
    # Себестоимость 1 шт.: сырьё 10 + пакет 30 см × 0,05 + этикетка 2 = 13,50.
    assert item.cost_price == Decimal("13.5000")
    assert item.cost_total == Decimal("40.50")
    assert item.shortage_quantity == 0
    day = shipment.doc_date.date()
    reapply = await reapply_imported_shipments(test_session, date_from=day, date_to=day)
    assert reapply["skip_reasons"] == {shipment.id: "production_correction_required"}
    assert await _stock(test_session, material.id) == 7
    assert await _stock(test_session, finished.id) == 0


@pytest.mark.asyncio
async def test_package_length_is_configurable(test_session):
    finished, material, settings, shipment, item = await _world(
        test_session, material_qty=10, wanted=2
    )
    row = await get_production_settings(test_session)
    row.package_length_cm = 20
    await test_session.commit()

    await apply_imported_shipment_stock(test_session, shipment.id)
    await test_session.commit()

    assert await _stock(test_session, settings.package_autopart_id) == 1000 - 2 * 20


@pytest.mark.asyncio
async def test_production_is_limited_by_material_and_rest_goes_to_technical_receipt(
    test_session,
):
    finished, material, settings, shipment, item = await _world(
        test_session, material_qty=1, wanted=3
    )

    result = await apply_imported_shipment_stock(test_session, shipment.id)
    await test_session.commit()

    assert result == {"applied": True, "written": 1, "covered": 2, "shortage": 0}
    assert await _stock(test_session, material.id) == 0
    assert await _stock(test_session, settings.package_autopart_id) == 1000 - 30
    await test_session.refresh(item)
    assert item.shortage_quantity == 0


@pytest.mark.asyncio
async def test_production_creates_exchange_documents_for_unf_without_touching_stock(test_session):
    from dz_fastapi.models.inventory import StockDocument, StockDocumentItem
    from dz_fastapi.models.one_c import OneCExchangeEvent

    finished, material, settings, shipment, item = await _world(
        test_session, material_qty=10, wanted=3
    )

    await apply_imported_shipment_stock(test_session, shipment.id)
    await test_session.commit()

    documents = (
        (
            await test_session.execute(
                select(StockDocument)
                .where(StockDocument.reason.like("Выпуск DragonZap%"))
                .order_by(StockDocument.id)
            )
        )
        .scalars()
        .all()
    )
    assert [d.document_number.rsplit("-", 1)[1] for d in documents] == ["S", "O"]
    writeoff, receipt = documents
    assert writeoff.doc_type.value == "manual_writeoff"
    assert receipt.doc_type.value == "manual_receipt"
    assert writeoff.document_date < receipt.document_date < shipment.doc_date  # до реализации

    async def lines(document):
        rows = (
            (
                await test_session.execute(
                    select(StockDocumentItem).where(StockDocumentItem.document_id == document.id)
                )
            )
            .scalars()
            .all()
        )
        return {r.autopart_id: (r.quantity, r.cost_price) for r in rows}

    out = await lines(writeoff)
    assert out[material.id] == (3, Decimal("10.0000"))
    assert out[settings.package_autopart_id] == (90, Decimal("0.0500"))
    assert out[settings.label_autopart_id] == (3, Decimal("2.0000"))
    # Готовое оприходуется с себестоимостью сырья и расходников (13,50 за шт.).
    assert (await lines(receipt))[finished.id] == (3, Decimal("13.5000"))
    events = (
        (
            await test_session.execute(
                select(OneCExchangeEvent).where(OneCExchangeEvent.entity_type == "stock_document")
            )
        )
        .scalars()
        .all()
    )
    assert len(events) == 2
    # Остатки сырья и готового определяются партиями выпуска, а не этими документами.
    assert await _stock(test_session, material.id) == 7
    assert await _stock(test_session, finished.id) == 0

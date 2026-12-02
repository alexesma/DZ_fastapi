from datetime import date, datetime
from decimal import Decimal

import pytest
from sqlalchemy import func, select

from dz_fastapi.core.time import MOSCOW_TZ
from dz_fastapi.models.autopart import AutoPart, StorageLocation
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.diadoc import DiadocOutgoingDocument
from dz_fastapi.models.inventory import (
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
    StockByLocation,
    SyncStatus,
    Warehouse,
)
from dz_fastapi.models.one_c import OneCExchangeEvent
from dz_fastapi.models.partner import Customer
from dz_fastapi.models.settings import DiadocIntegrationSettings
from dz_fastapi.services.diadoc_shipment_posting import (
    apply_imported_shipment_stock,
    exchangeable_shipment,
    preview_imported_shipment_reapply,
    reapply_imported_shipments,
    retry_shortages,
)
from dz_fastapi.services.inventory_stock import reconcile_stock_absolute


def _unmarked_upd() -> str:
    from tests.test_diadoc_shipment_import import UPD

    return UPD.replace("<НомСредИдентТов>010460123456789021ABC123</НомСредИдентТов>", "")


async def _world(test_session, *, stock: int, wanted: int):
    brand = Brand(name="TOYOTA")
    warehouse = Warehouse(name="Основной склад")
    customer = Customer(name="Клиент", inn="7700000009")
    test_session.add_all([brand, warehouse, customer])
    await test_session.flush()
    cell = StorageLocation(name="A 1", warehouse_id=warehouse.id)
    part = AutoPart(brand_id=brand.id, oem_number="P1", name="Деталь")
    test_session.add_all([cell, part])
    await test_session.flush()
    if stock:
        await reconcile_stock_absolute(
            test_session,
            autopart_id=part.id,
            storage_location_id=cell.id,
            target_quantity=stock,
            unit_cost=Decimal("10"),
        )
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
    test_session.add(outgoing)
    await test_session.flush()
    shipment = ShipmentDocument(
        doc_number="5969",
        doc_date=datetime(2026, 12, 2, 12, 0, tzinfo=MOSCOW_TZ),
        status=ShipmentDocumentStatus.IMPORTED,
        customer_id=customer.id,
        sync_status=SyncStatus.SYNCED,
        source_diadoc_document_id=outgoing.id,
    )
    test_session.add(shipment)
    await test_session.flush()
    item = ShipmentDocumentItem(
        document_id=shipment.id,
        autopart_id=part.id,
        quantity=wanted,
        price=Decimal("50"),
    )
    test_session.add(item)
    await test_session.commit()
    return part, shipment, item


async def _stock(test_session, part) -> int:
    return int(
        (
            await test_session.execute(
                select(func.coalesce(func.sum(StockByLocation.quantity), 0)).where(
                    StockByLocation.autopart_id == part.id
                )
            )
        ).scalar_one()
    )


@pytest.mark.asyncio
async def test_apply_writes_stock_off_and_queues_one_c_but_stays_imported(test_session):
    part, shipment, item = await _world(test_session, stock=5, wanted=3)

    result = await apply_imported_shipment_stock(test_session, shipment.id)
    await test_session.commit()

    assert result == {"applied": True, "written": 3, "covered": 0, "shortage": 0}
    assert await _stock(test_session, part) == 2
    await test_session.refresh(shipment)
    await test_session.refresh(item)
    assert shipment.status == ShipmentDocumentStatus.IMPORTED  # в ЭДО не попадёт
    assert shipment.stock_applied_at is not None
    assert item.shortage_quantity == 0
    assert item.cost_price == Decimal("10.0000")
    events = (
        (
            await test_session.execute(
                select(OneCExchangeEvent).where(
                    OneCExchangeEvent.entity_type == "shipment",
                    OneCExchangeEvent.entity_id == shipment.id,
                )
            )
        )
        .scalars()
        .all()
    )
    assert len(events) == 1
    ids = (
        (await test_session.execute(select(ShipmentDocument.id).where(exchangeable_shipment())))
        .scalars()
        .all()
    )
    assert ids == [shipment.id]
    # Повторно не списывается.
    again = await apply_imported_shipment_stock(test_session, shipment.id)
    assert again == {"applied": False, "reason": "already_applied"}
    assert await _stock(test_session, part) == 2


@pytest.mark.asyncio
async def test_reapply_rewrites_stock_without_double_write_off(test_session):
    part, shipment, item = await _world(test_session, stock=5, wanted=3)
    await apply_imported_shipment_stock(test_session, shipment.id)
    await test_session.commit()
    assert await _stock(test_session, part) == 2
    day = shipment.doc_date.date()

    result = await reapply_imported_shipments(test_session, date_from=day, date_to=day)
    await test_session.commit()

    assert result["documents"] == [shipment.id]
    assert result["written"] == 3
    assert result["shortage"] == 0
    assert await _stock(test_session, part) == 2
    await test_session.refresh(shipment)
    assert shipment.stock_applied_at is not None

    shipment.sync_status = SyncStatus.SYNCED
    await test_session.commit()
    result = await reapply_imported_shipments(test_session, date_from=day, date_to=day)
    assert result["skipped"] == [shipment.id]
    assert await _stock(test_session, part) == 2


@pytest.mark.asyncio
async def test_reapply_relinks_lines_to_customer_orders_and_their_nomenclature(test_session):
    from dz_fastapi.models.partner import CustomerOrder, CustomerOrderItem

    part, shipment, item = await _world(test_session, stock=0, wanted=2)
    item.customer_oem = "P1"
    cell = (await test_session.execute(select(StorageLocation))).scalars().first()
    actual = AutoPart(brand_id=part.brand_id, oem_number="DZ-ACTUAL", name="Фактическая")
    test_session.add(actual)
    await test_session.flush()
    await reconcile_stock_absolute(
        test_session,
        autopart_id=actual.id,
        storage_location_id=cell.id,
        target_quantity=5,
        unit_cost=Decimal("10"),
    )
    order = CustomerOrder(
        customer_id=shipment.customer_id,
        received_at=datetime(2026, 12, 2, 9, 0, tzinfo=MOSCOW_TZ),
    )
    test_session.add(order)
    await test_session.flush()
    order_item = CustomerOrderItem(
        order_id=order.id, oem="P1", brand="TOYOTA", requested_qty=2, ship_qty=2,
        autopart_id=actual.id,
    )
    test_session.add(order_item)
    await test_session.commit()
    first = await apply_imported_shipment_stock(test_session, shipment.id)
    await test_session.commit()
    assert first["covered"] == 2  # по старой привязке товара нет: технический приход

    day = shipment.doc_date.date()
    preview = await preview_imported_shipment_reapply(test_session, date_from=day, date_to=day)
    assert preview["technical_retired"] == 1
    assert preview["changes"][0]["before"]["autopart_id"] == part.id
    assert preview["changes"][0]["after"]["autopart_id"] == actual.id
    await test_session.refresh(item)
    assert item.autopart_id == part.id
    assert await _stock(test_session, actual) == 5
    event_before = (await test_session.scalars(
        select(OneCExchangeEvent).where(OneCExchangeEvent.entity_type == "shipment")
    )).one()
    assert event_before.payload["items"][0]["physical"]["autopart_id"] == part.id

    result = await reapply_imported_shipments(test_session, date_from=day, date_to=day)
    await test_session.commit()

    assert result["relinked"] == 1
    assert result["technical_retired"] == 1
    assert result["covered"] == 0 and result["shortage"] == 0
    await test_session.refresh(item)
    assert item.customer_order_item_id == order_item.id
    assert item.autopart_id == actual.id
    assert await _stock(test_session, actual) == 3
    assert await _stock(test_session, part) == 0  # технический приход снят
    event = (await test_session.scalars(
        select(OneCExchangeEvent).where(OneCExchangeEvent.entity_type == "shipment")
    )).one()
    assert event.payload["items"][0]["physical"]["autopart_id"] == actual.id


@pytest.mark.asyncio
async def test_reapply_skips_shipment_already_in_unf_package(test_session):
    part, shipment, _ = await _world(test_session, stock=5, wanted=3)
    await apply_imported_shipment_stock(test_session, shipment.id)
    event = (await test_session.scalars(select(OneCExchangeEvent))).one()
    event.ed_message_no = 21
    await test_session.commit()
    day = shipment.doc_date.date()

    result = await reapply_imported_shipments(test_session, date_from=day, date_to=day)

    assert result["skip_reasons"] == {shipment.id: "already_sent_to_one_c"}
    assert await _stock(test_session, part) == 2
    assert event.ed_message_no == 21


@pytest.mark.asyncio
async def test_empty_reapply_preserves_unrelated_technical_receipt(test_session):
    from dz_fastapi.services.technical_receipts import add_technical_receipt_lines

    part, shipment, item = await _world(test_session, stock=0, wanted=2)
    day = shipment.doc_date.date()
    [(receipt, _, _)] = await add_technical_receipt_lines(test_session, item, 2, day)
    await test_session.commit()

    result = await reapply_imported_shipments(test_session, date_from=day, date_to=day)

    assert result["technical_retired"] == 0
    assert await _stock(test_session, part) == 2
    assert receipt.replaced_at is None


@pytest.mark.asyncio
async def test_imported_marking_waits_for_exact_codes_and_rebuilds_xml(test_session):
    from xml.etree import ElementTree as ET

    from dz_fastapi.models.inventory import MarkingCodeStatus, ProductMarkingCode, StockLot
    from dz_fastapi.services.one_c_enterprise_data_export import DATA_NS, object_xml
    from dz_fastapi.services.one_c_operator_queue import list_operator_issues

    part, shipment, item = await _world(test_session, stock=2, wanted=1)
    expected = "010460123456789021ABCDEFGHIJKLM"
    other = "010460123456789021NOPQRSTUVWXYZ"
    item.import_marking_codes = [expected]
    lot = (await test_session.scalars(select(StockLot))).one()
    wrong_code = ProductMarkingCode(
        code=other, autopart_id=part.id, stock_lot_id=lot.id, status=MarkingCodeStatus.IN_STOCK
    )
    test_session.add(wrong_code)
    await test_session.commit()

    result = await apply_imported_shipment_stock(test_session, shipment.id)
    event = (await test_session.scalars(select(OneCExchangeEvent))).one()
    company = {"short_name": "Драгонзап", "inn": "1234567890", "kpp": "123456789"}
    assert result["shortage"] == 1
    assert result["covered"] == 0
    assert await _stock(test_session, part) == 2
    marking = await list_operator_issues(test_session, kind="marking", limit=10, before_id=None)
    assert [(row["document_id"], row["shortage"]) for row in marking["items"]] == [
        (shipment.id, 1)
    ]
    payload = {**event.payload, "warehouse": {"name": "Основной склад"}}
    with pytest.raises(ValueError, match="Число КИ"):
        object_xml("Документ.РеализацияТоваровУслуг", payload, company)

    matching_code = ProductMarkingCode(
        code=expected, autopart_id=part.id, stock_lot_id=lot.id, status=MarkingCodeStatus.IN_STOCK
    )
    test_session.add(matching_code)
    await test_session.commit()

    retry = await retry_shortages(test_session, shipment_id=shipment.id)
    assert retry == {"items": 1, "written": 1}
    assert await _stock(test_session, part) == 1
    assert matching_code.status == MarkingCodeStatus.SHIPPED
    assert wrong_code.status == MarkingCodeStatus.IN_STOCK
    assert event.payload["items"][0]["marking_codes"] == [expected]
    marking = await list_operator_issues(test_session, kind="marking", limit=10, before_id=None)
    assert marking["items"] == []
    payload = {**event.payload, "warehouse": {"name": "Основной склад"}}
    document = ET.fromstring(object_xml("Документ.РеализацияТоваровУслуг", payload, company))
    assert [code.text for code in document.findall(f".//{{{DATA_NS}}}Штрихкод")] == [expected]


@pytest.mark.asyncio
async def test_shortage_is_recorded_and_written_off_later(test_session, monkeypatch):
    from dz_fastapi.services import technical_receipts

    async def failing(*_args, **_kwargs):
        raise RuntimeError("нет цены")

    monkeypatch.setattr(technical_receipts, "add_technical_receipt_lines", failing)
    part, shipment, item = await _world(test_session, stock=1, wanted=4)

    result = await apply_imported_shipment_stock(test_session, shipment.id)
    await test_session.commit()
    assert result == {"applied": True, "written": 1, "covered": 0, "shortage": 3}
    assert await _stock(test_session, part) == 0  # в минус не уходим
    await test_session.refresh(item)
    await test_session.refresh(shipment)
    assert item.shortage_quantity == 3
    assert item.cost_price is None  # себестоимость не по всем 4 шт.
    assert "Недостача при списании: 1 поз., 3 шт." in shipment.notes

    # Пока товара нет, дописывать нечего.
    assert await retry_shortages(test_session) == {"items": 0, "written": 0}

    cell = (await test_session.execute(select(StorageLocation))).scalars().first()
    await reconcile_stock_absolute(
        test_session,
        autopart_id=part.id,
        storage_location_id=cell.id,
        target_quantity=5,
        unit_cost=Decimal("20"),
    )
    await test_session.commit()
    assert await retry_shortages(test_session) == {"items": 1, "written": 3}
    await test_session.commit()
    assert await _stock(test_session, part) == 2
    await test_session.refresh(item)
    await test_session.refresh(shipment)
    assert item.shortage_quantity == 0
    assert item.cost_total == Decimal("70.00")  # 1×10 + 3×20
    assert item.cost_price == Decimal("17.5000")
    assert "Недостача" not in (shipment.notes or "")


async def _technical_receipts(test_session):
    from dz_fastapi.models.partner import SupplierReceipt

    return (
        (
            await test_session.execute(
                select(SupplierReceipt).where(SupplierReceipt.is_technical.is_(True))
            )
        )
        .scalars()
        .all()
    )


@pytest.mark.asyncio
async def test_missing_goods_are_covered_by_a_same_day_technical_receipt(test_session):
    from sqlalchemy.orm import selectinload

    from dz_fastapi.models.partner import SupplierReceipt

    part, shipment, item = await _world(test_session, stock=1, wanted=4)

    result = await apply_imported_shipment_stock(test_session, shipment.id)
    await test_session.commit()

    assert result == {"applied": True, "written": 1, "covered": 3, "shortage": 0}
    assert await _stock(test_session, part) == 0
    await test_session.refresh(item)
    assert item.shortage_quantity == 0
    assert item.cost_total == Decimal("13.00")  # 1×10 + 3×1 (цена не найдена)
    receipts = await _technical_receipts(test_session)
    assert len(receipts) == 1
    receipt = (
        await test_session.execute(
            select(SupplierReceipt)
            .where(SupplierReceipt.id == receipts[0].id)
            .options(selectinload(SupplierReceipt.items), selectinload(SupplierReceipt.provider))
        )
    ).scalar_one()
    assert receipt.posted_at is None  # ни в УНФ, ни в проведённые не попадает
    assert receipt.document_date == date(2026, 12, 2)
    assert receipt.provider.name.startswith("Неопределённый")
    assert [(i.autopart_id, i.received_quantity) for i in receipt.items] == [(part.id, 3)]


@pytest.mark.asyncio
async def test_real_receipt_replaces_technical_one_fully_and_reprices_the_shipment(test_session):
    from dz_fastapi.models.partner import SupplierReceipt, SupplierReceiptItem
    from dz_fastapi.services.inventory_stock import receive_stock
    from dz_fastapi.services.technical_receipts import reconcile_technical_receipts

    part, shipment, item = await _world(test_session, stock=1, wanted=4)
    await apply_imported_shipment_stock(test_session, shipment.id)
    await test_session.commit()
    technical = (await _technical_receipts(test_session))[0]

    real = SupplierReceipt(
        provider_id=technical.provider_id,
        document_number="ПОСТ-1",
        document_date=date(2026, 12, 2),
        posted_at=datetime(2026, 12, 2, 18, 0, tzinfo=MOSCOW_TZ),
    )
    test_session.add(real)
    await test_session.flush()
    test_session.add(
        SupplierReceiptItem(
            receipt_id=real.id,
            autopart_id=part.id,
            received_quantity=5,
            ordered_quantity=5,
            price=Decimal("30"),
        )
    )
    await test_session.flush()
    await test_session.refresh(real, attribute_names=["items"])
    await receive_stock(test_session, receipt=real)
    await test_session.commit()
    assert await _stock(test_session, part) == 5  # технический приход списан целиком

    result = await reconcile_technical_receipts(test_session, real)
    await test_session.commit()

    assert result == {"matched": 3, "receipts": 1, "replaced": 1, "skipped": 0}
    await test_session.refresh(technical)
    assert technical.replaced_at is not None
    # 1 шт. со склада + 5 шт. настоящего прихода − 4 в реализации.
    assert await _stock(test_session, part) == 2
    await test_session.refresh(item)
    assert item.shortage_quantity == 0
    # Себестоимость пересчитана: 1×10 (склад) + 3×30 (настоящий приход).
    assert item.cost_total == Decimal("100.00")


@pytest.mark.asyncio
async def test_real_receipt_replaces_technical_one_partly(test_session):
    from dz_fastapi.models.partner import SupplierReceipt, SupplierReceiptItem
    from dz_fastapi.services.inventory_stock import receive_stock
    from dz_fastapi.services.technical_receipts import reconcile_technical_receipts

    part, shipment, item = await _world(test_session, stock=1, wanted=4)
    await apply_imported_shipment_stock(test_session, shipment.id)
    await test_session.commit()
    technical = (await _technical_receipts(test_session))[0]

    real = SupplierReceipt(
        provider_id=technical.provider_id,
        document_number="ПОСТ-2",
        document_date=date(2026, 12, 3),
        posted_at=datetime(2026, 12, 3, 12, 0, tzinfo=MOSCOW_TZ),
    )
    test_session.add(real)
    await test_session.flush()
    test_session.add(
        SupplierReceiptItem(
            receipt_id=real.id,
            autopart_id=part.id,
            received_quantity=2,
            ordered_quantity=2,
            price=Decimal("30"),
        )
    )
    await test_session.flush()
    await test_session.refresh(real, attribute_names=["items"])
    await receive_stock(test_session, receipt=real)
    await test_session.commit()

    result = await reconcile_technical_receipts(test_session, real)
    await test_session.commit()

    assert result == {"matched": 2, "receipts": 1, "replaced": 0, "skipped": 0}
    await test_session.refresh(technical)
    assert technical.replaced_at is None  # одна позиция осталась без настоящего прихода
    left = (await _technical_receipts(test_session))[0]
    await test_session.refresh(left, attribute_names=["items"])
    assert [i.received_quantity for i in left.items] == [1]
    assert await _stock(test_session, part) == 0  # 1 склад + 2 настоящих + 1 технический − 4
    await test_session.refresh(item)
    assert item.shortage_quantity == 0


@pytest.mark.asyncio
async def test_import_applies_stock_only_from_the_start_date(test_session, tmp_path):
    from dz_fastapi.services.diadoc_shipment_import import import_shipment_from_outgoing_upd

    brand = Brand(name="TESTBRAND")
    warehouse = Warehouse(name="Основной склад")
    customer = Customer(name="Клиент", inn="7700000009")
    test_session.add_all([brand, warehouse, customer])
    await test_session.flush()
    cell = StorageLocation(name="A 1", warehouse_id=warehouse.id)
    part = AutoPart(brand_id=brand.id, oem_number="A111012010", name="Фильтр")
    test_session.add_all([cell, part])
    await test_session.flush()
    await reconcile_stock_absolute(
        test_session,
        autopart_id=part.id,
        storage_location_id=cell.id,
        target_quantity=12,
        unit_cost=Decimal("100"),
    )
    path = tmp_path / "upd.xml"
    path.write_text(_unmarked_upd(), encoding="utf-8")

    def outgoing(number):
        return DiadocOutgoingDocument(
            environment="staging",
            from_box_id_guid="box-1",
            to_box_id_guid="box-c",
            customer_id=customer.id,
            source_type="diadoc_external",
            type_named_id="UniversalTransferDocument",
            file_name="upd.xml",
            local_file_path=str(path),
            document_number=number,
            entity_id=f"entity-{number}",
            message_id=f"message-{number}",
            status="sent",
            is_draft=False,
        )

    first, second = outgoing("1"), outgoing("2")
    test_session.add_all([first, second, DiadocIntegrationSettings(environment="staging")])
    await test_session.commit()

    # Функция выключена: УПД импортируется, остатки не трогаются.
    result = await import_shipment_from_outgoing_upd(test_session, first, our_inn=None)
    assert result["created"] is True
    assert await _stock(test_session, part) == 12
    shipment = await test_session.get(ShipmentDocument, result["shipment_id"])
    assert shipment.stock_applied_at is None

    # Включили со старта после даты УПД (08.10.2026): документ тоже не списывается.
    settings = (await test_session.execute(select(DiadocIntegrationSettings))).scalar_one()
    settings.shipment_stock_from = date(2026, 12, 1)
    await test_session.commit()
    second_result = await import_shipment_from_outgoing_upd(test_session, second, our_inn=None)
    assert second_result["created"] is True
    assert await _stock(test_session, part) == 12

    # Старт раньше даты УПД: списывается 10 шт. из 12.
    settings.shipment_stock_from = date(2026, 10, 1)
    third = outgoing("3")
    test_session.add(third)
    await test_session.commit()
    third_result = await import_shipment_from_outgoing_upd(test_session, third, our_inn=None)
    await test_session.commit()
    assert await _stock(test_session, part) == 2
    applied = await test_session.get(ShipmentDocument, third_result["shipment_id"])
    assert applied.stock_applied_at is not None
    assert applied.status == ShipmentDocumentStatus.IMPORTED


@pytest.mark.asyncio
async def test_import_links_order_item_and_releases_its_reserve(test_session, tmp_path):
    from dz_fastapi.models.inventory import ReserveStatus, StockReserve
    from dz_fastapi.models.partner import CustomerOrder, CustomerOrderItem
    from dz_fastapi.services.diadoc_shipment_import import import_shipment_from_outgoing_upd

    brand = Brand(name="TESTBRAND")
    warehouse = Warehouse(name="Основной склад")
    customer = Customer(name="Клиент", inn="7700000009")
    test_session.add_all([brand, warehouse, customer])
    await test_session.flush()
    cell = StorageLocation(name="A 1", warehouse_id=warehouse.id)
    part = AutoPart(brand_id=brand.id, oem_number="A111012010", name="Фильтр")
    test_session.add_all([cell, part])
    await test_session.flush()
    await reconcile_stock_absolute(
        test_session,
        autopart_id=part.id,
        storage_location_id=cell.id,
        target_quantity=12,
        unit_cost=Decimal("100"),
    )
    order = CustomerOrder(
        customer_id=customer.id, received_at=datetime(2026, 10, 7, 10, 0, tzinfo=MOSCOW_TZ)
    )
    test_session.add(order)
    await test_session.flush()
    order_item = CustomerOrderItem(
        order_id=order.id,
        oem="A11-1012010",
        brand="TESTBRAND",
        requested_qty=10,
        ship_qty=10,
        autopart_id=part.id,
    )
    test_session.add(order_item)
    await test_session.flush()
    reserve = StockReserve(
        autopart_id=part.id,
        storage_location_id=cell.id,
        quantity=10,
        status=ReserveStatus.ACTIVE,
        customer_order_item_id=order_item.id,
    )
    path = tmp_path / "upd.xml"
    path.write_text(_unmarked_upd(), encoding="utf-8")
    outgoing = DiadocOutgoingDocument(
        environment="staging",
        from_box_id_guid="box-1",
        to_box_id_guid="box-c",
        customer_id=customer.id,
        source_type="diadoc_external",
        type_named_id="UniversalTransferDocument",
        file_name="upd.xml",
        local_file_path=str(path),
        document_number="4890",
        entity_id="entity-1",
        message_id="message-1",
        status="sent",
        is_draft=False,
    )
    test_session.add_all(
        [
            reserve,
            outgoing,
            DiadocIntegrationSettings(environment="staging", shipment_stock_from=date(2026, 10, 1)),
        ]
    )
    await test_session.commit()

    result = await import_shipment_from_outgoing_upd(test_session, outgoing, our_inn=None)
    await test_session.commit()

    item = (
        await test_session.execute(
            select(ShipmentDocumentItem).where(
                ShipmentDocumentItem.document_id == result["shipment_id"]
            )
        )
    ).scalar_one()
    assert item.customer_order_item_id == order_item.id
    await test_session.refresh(reserve)
    assert reserve.status == ReserveStatus.RELEASED
    assert await _stock(test_session, part) == 2


async def _supplier_orders(test_session, part, customer, *, linked, quantities):
    """Заказы поставщикам (отправлены) по этой номенклатуре: [(поставщик, количество, цена)]."""
    from dz_fastapi.models.partner import (
        SUPPLIER_ORDER_STATUS,
        CustomerOrder,
        CustomerOrderItem,
        Provider,
        SupplierOrder,
        SupplierOrderItem,
    )

    order = CustomerOrder(
        customer_id=customer.id, received_at=datetime(2026, 12, 2, 9, 0, tzinfo=MOSCOW_TZ)
    )
    test_session.add(order)
    await test_session.flush()
    order_item = CustomerOrderItem(
        order_id=order.id, oem="P1", brand="TOYOTA", requested_qty=4, ship_qty=4,
        autopart_id=part.id,
    )
    test_session.add(order_item)
    await test_session.flush()
    providers = []
    for index, (name, quantity, price) in enumerate(quantities):
        provider = Provider(name=name)
        test_session.add(provider)
        await test_session.flush()
        supplier_order = SupplierOrder(
            provider_id=provider.id,
            status=SUPPLIER_ORDER_STATUS.SENT,
            sent_at=datetime(2026, 12, 2, 10 + index, 0, tzinfo=MOSCOW_TZ),
        )
        test_session.add(supplier_order)
        await test_session.flush()
        test_session.add(
            SupplierOrderItem(
                supplier_order_id=supplier_order.id,
                customer_order_item_id=order_item.id if linked else None,
                autopart_id=part.id,
                quantity=quantity,
                price=Decimal(price),
                response_price=Decimal(price),
            )
        )
        providers.append(provider)
    await test_session.flush()
    return order_item, providers


async def _receipt_lines(test_session):
    from sqlalchemy.orm import selectinload

    from dz_fastapi.models.partner import SupplierReceipt

    receipts = (
        (
            await test_session.execute(
                select(SupplierReceipt)
                .where(SupplierReceipt.is_technical.is_(True))
                .options(
                    selectinload(SupplierReceipt.items), selectinload(SupplierReceipt.provider)
                )
                .order_by(SupplierReceipt.id)
            )
        )
        .scalars()
        .all()
    )
    return [
        (
            r.provider.name,
            [(i.received_quantity, i.price, i.supplier_order_item_id) for i in r.items],
        )
        for r in receipts
    ]


@pytest.mark.asyncio
async def test_technical_receipt_goes_to_the_supplier_of_the_customer_order_item(test_session):
    part, shipment, item = await _world(test_session, stock=0, wanted=3)
    customer = await test_session.get(Customer, shipment.customer_id)
    order_item, (supplier,) = await _supplier_orders(
        test_session, part, customer, linked=True, quantities=[("Поставщик А", 3, "55.00")]
    )
    item.customer_order_item_id = order_item.id
    await test_session.commit()

    result = await apply_imported_shipment_stock(test_session, shipment.id)
    await test_session.commit()

    assert result == {"applied": True, "written": 0, "covered": 3, "shortage": 0}
    lines = await _receipt_lines(test_session)
    assert [name for name, _ in lines] == ["Поставщик А"]
    assert lines[0][1][0][:2] == (3, Decimal("55.00"))
    assert lines[0][1][0][2] is not None  # привязана к строке заказа поставщику
    await test_session.refresh(item)
    assert item.cost_total == Decimal("165.00")  # 3 × 55 по заказу поставщику


@pytest.mark.asyncio
async def test_missing_quantity_is_split_between_suppliers_in_order_of_sending(test_session):
    part, shipment, item = await _world(test_session, stock=0, wanted=3)
    customer = await test_session.get(Customer, shipment.customer_id)
    order_item, _ = await _supplier_orders(
        test_session,
        part,
        customer,
        linked=True,
        quantities=[("Поставщик А", 2, "40.00"), ("Поставщик Б", 5, "60.00")],
    )
    item.customer_order_item_id = order_item.id
    await test_session.commit()

    await apply_imported_shipment_stock(test_session, shipment.id)
    await test_session.commit()

    lines = await _receipt_lines(test_session)
    assert [(name, [(q, p) for q, p, _ in items]) for name, items in lines] == [
        ("Поставщик А", [(2, Decimal("40.00"))]),
        ("Поставщик Б", [(1, Decimal("60.00"))]),
    ]
    await test_session.refresh(item)
    assert item.shortage_quantity == 0
    assert item.cost_total == Decimal("140.00")  # 2×40 + 1×60


@pytest.mark.asyncio
async def test_without_link_recent_supplier_orders_of_the_same_part_are_used(test_session):
    part, shipment, item = await _world(test_session, stock=0, wanted=2)
    customer = await test_session.get(Customer, shipment.customer_id)
    await _supplier_orders(
        test_session, part, customer, linked=False, quantities=[("Поставщик В", 2, "70.00")]
    )
    await test_session.commit()

    await apply_imported_shipment_stock(test_session, shipment.id)
    await test_session.commit()

    lines = await _receipt_lines(test_session)
    assert [name for name, _ in lines] == ["Поставщик В"]


@pytest.mark.asyncio
async def test_supplier_attribution_excludes_future_orders_and_caps_quantity(test_session):
    from dz_fastapi.models.partner import SupplierOrder
    from dz_fastapi.services.one_c_operator_queue import list_operator_issues
    from dz_fastapi.services.technical_receipts import UNDEFINED_PROVIDER_NAME

    part, shipment, _ = await _world(test_session, stock=0, wanted=3)
    customer = await test_session.get(Customer, shipment.customer_id)
    await _supplier_orders(
        test_session, part, customer, linked=False,
        quantities=[("Текущий", 1, "40.00"), ("Будущий", 10, "80.00")],
    )
    future = (await test_session.scalars(
        select(SupplierOrder).order_by(SupplierOrder.id.desc()).limit(1)
    )).one()
    future.sent_at = datetime(2026, 12, 3, 10, 0, tzinfo=MOSCOW_TZ)
    await test_session.commit()

    await apply_imported_shipment_stock(test_session, shipment.id)
    lines = await _receipt_lines(test_session)
    assert [(name, [line[0] for line in entries]) for name, entries in lines] == [
        ("Текущий", [1]), (UNDEFINED_PROVIDER_NAME, [2]),
    ]
    page = await list_operator_issues(test_session, kind="supplier", limit=1, before_id=None)
    assert len(page["items"]) == 1
    assert page["items"][0]["quantity"] == 2
    assert page["next_before_id"] is None


@pytest.mark.asyncio
async def test_one_upd_line_can_cover_several_order_lines(test_session):
    from dz_fastapi.services.diadoc_shipment_import import (
        _combine_order_lines,
        pick_order_line_for_article,
    )

    def line(item_id, qty, autopart_id=7):
        return {"item_id": item_id, "ship_qty": qty, "autopart_id": autopart_id}

    combo = _combine_order_lines([line(1, 2), line(2, 1), line(3, 2)], 3)
    assert [c["item_id"] for c in combo] == [1, 2]
    assert _combine_order_lines([line(1, 2), line(2, 2)], 3) is None
    # разная номенклатура не складывается
    assert _combine_order_lines([line(1, 2), line(2, 1, autopart_id=8)], 3) is None

    index = {"X1": [line(10, 2), line(11, 1)]}
    taken: set[int] = set()
    picked = await pick_order_line_for_article(test_session, index, "X1", 3, taken)
    assert picked["item_id"] == 10
    assert taken == {11}


async def _short_world_with_order(test_session, *, order_status: str):
    from dz_fastapi.models.partner import (
        CUSTOMER_ORDER_ITEM_STATUS,
        CustomerOrder,
        CustomerOrderItem,
    )

    part, shipment, item = await _world(test_session, stock=0, wanted=2)
    order = CustomerOrder(
        customer_id=shipment.customer_id,
        received_at=datetime(2026, 12, 2, 9, 0, tzinfo=MOSCOW_TZ),
    )
    test_session.add(order)
    await test_session.flush()
    order_item = CustomerOrderItem(
        order_id=order.id,
        oem="P1",
        brand="TOYOTA",
        requested_qty=2,
        ship_qty=2,
        autopart_id=part.id,
        status=CUSTOMER_ORDER_ITEM_STATUS[order_status],
    )
    test_session.add(order_item)
    await test_session.flush()
    item.customer_order_item_id = order_item.id
    await test_session.commit()
    await apply_imported_shipment_stock(test_session, shipment.id)
    await test_session.commit()
    return part, shipment


@pytest.mark.asyncio
async def test_own_stock_item_without_balance_goes_to_unrecorded_provider(test_session):
    from dz_fastapi.models.partner import Provider
    from dz_fastapi.services.technical_receipts import UNRECORDED_PROVIDER_NAME

    await _short_world_with_order(test_session, order_status="OWN_STOCK")

    receipts = await _technical_receipts(test_session)
    assert len(receipts) == 1
    provider = await test_session.get(Provider, receipts[0].provider_id)
    assert provider.name == UNRECORDED_PROVIDER_NAME


@pytest.mark.asyncio
async def test_technical_receipt_converts_to_real_one_with_provider_vat(test_session):
    from types import SimpleNamespace

    from dz_fastapi.models.partner import TYPE_PRICES, Provider
    from dz_fastapi.services.one_c_outbox import build_receipt_snapshot
    from dz_fastapi.services.technical_receipts import convert_technical_receipt

    part, _shipment = await _short_world_with_order(test_session, order_status="OWN_STOCK")
    technical = (await _technical_receipts(test_session))[0]
    stock_before = await _stock(test_session, part)

    with pytest.raises(ValueError, match="настоящего поставщика"):
        await convert_technical_receipt(
            test_session, receipt_id=technical.id, user=SimpleNamespace(id=None)
        )

    # Тип цен определяет НДС поставщика: розница и наличные — без НДС.
    no_vat = Provider(name="ИП Без НДС", is_vat_payer=False, type_prices=TYPE_PRICES.RETAIL)
    payer = Provider(name="ООО С НДС", is_vat_payer=True, type_prices=TYPE_PRICES.WHOLESALE)
    test_session.add_all([no_vat, payer])
    await test_session.commit()

    receipt = await convert_technical_receipt(
        test_session,
        receipt_id=technical.id,
        user=SimpleNamespace(id=None),
        provider_id=no_vat.id,
        document_number="РЕАЛ-1",
    )

    assert receipt.is_technical is False
    assert receipt.posted_at is not None
    assert receipt.provider_id == no_vat.id
    assert receipt.document_number == "РЕАЛ-1"
    assert await _stock(test_session, part) == stock_before  # остатки не удвоились
    snapshot = await build_receipt_snapshot(test_session, receipt.id)
    assert {row["vat_rate"] for row in snapshot["items"]} == {"none"}

    receipt.provider_id = payer.id
    await test_session.commit()
    snapshot = await build_receipt_snapshot(test_session, receipt.id)
    assert {row["vat_rate"] for row in snapshot["items"]} == {"22"}

from datetime import date
from decimal import Decimal

import pytest
from sqlalchemy import func, select

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.autopart import AutoPart, StorageLocation
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.inventory import StockByLocation, StockDocument, Warehouse
from dz_fastapi.models.partner import Provider, SupplierReceipt, SupplierReceiptItem
from dz_fastapi.services.inventory_stock import reconcile_stock_absolute
from dz_fastapi.services.one_c_opening_balance import (
    build_opening_rows,
    create_opening_balance_event,
    preview_opening_balance,
)


@pytest.mark.asyncio
async def test_opening_balance_event_does_not_change_stock_and_is_single(test_session):
    main = Warehouse(name="Основной склад")
    other = Warehouse(name="Склад Заказа")
    brand = Brand(name="TOYOTA")
    test_session.add_all([main, other, brand])
    await test_session.flush()
    cell = StorageLocation(name="A 1", warehouse_id=main.id)
    far = StorageLocation(name="B 1", warehouse_id=other.id)
    part = AutoPart(brand_id=brand.id, oem_number="X1", name="Деталь")
    part2 = AutoPart(brand_id=brand.id, oem_number="X2", name="Другая")
    test_session.add_all([cell, far, part, part2])
    await test_session.flush()
    await reconcile_stock_absolute(
        test_session,
        autopart_id=part.id,
        storage_location_id=cell.id,
        target_quantity=5,
        unit_cost=Decimal("100"),
    )
    await reconcile_stock_absolute(
        test_session,
        autopart_id=part2.id,
        storage_location_id=far.id,
        target_quantity=7,
        unit_cost=Decimal("10"),
    )
    await test_session.commit()

    preview = await preview_opening_balance(test_session)
    assert preview["positions"] == 1
    assert preview["quantity"] == 5
    assert preview["amount"] == "500.00"
    assert preview["existing_document_id"] is None

    before = (
        await test_session.execute(select(func.sum(StockByLocation.quantity)))
    ).scalar_one()
    from datetime import datetime

    result = await create_opening_balance_event(
        test_session, document_date=datetime(2026, 11, 21, 9, 0)
    )
    await test_session.commit()
    after = (
        await test_session.execute(select(func.sum(StockByLocation.quantity)))
    ).scalar_one()
    assert before == after
    assert result["lines"] == 1

    document = await test_session.get(StockDocument, result["document_id"])
    assert document.document_number.startswith("DZ-OPEN-")

    from dz_fastapi.services.one_c_enterprise_data_export import preview_outbox_event
    from dz_fastapi.services.one_c_outbox import build_stock_document_snapshot

    payload = await build_stock_document_snapshot(test_session, result["document_id"])
    xml = preview_outbox_event(
        "stock_document",
        "posted",
        payload,
        {
            "short_name": "ООО Тест",
            "full_name": "ООО Тест",
            "inn": "7701234567",
            "kpp": "770101001",
            "is_individual_entrepreneur": False,
        },
    )
    text = xml.decode("utf-8")
    assert "ОприходованиеТоваров" in text
    assert "<ВидОперации>ОприходованиеСобственныхТоваров</ВидОперации>" in text
    assert "<ТипЗапасов>СобственныеТовары</ТипЗапасов>" in text
    assert "</Склад><Комментарий>" not in text and "<СтавкаНДС>" not in text

    with pytest.raises(ValueError):
        await create_opening_balance_event(
            test_session, document_date=datetime(2026, 11, 21, 9, 0)
        )


@pytest.mark.asyncio
async def test_opening_balance_uses_purchase_price_when_lot_has_no_cost(test_session):
    main = Warehouse(name="Основной склад")
    brand = Brand(name="TOYOTA")
    provider = Provider(name="Поставщик цены")
    test_session.add_all([main, brand, provider])
    await test_session.flush()
    cell = StorageLocation(name="A 1", warehouse_id=main.id)
    part = AutoPart(brand_id=brand.id, oem_number="NC1", name="Без цены")
    bare = AutoPart(brand_id=brand.id, oem_number="NC2", name="Совсем без цены")
    test_session.add_all([cell, part, bare])
    await test_session.flush()
    for item in (part, bare):
        await reconcile_stock_absolute(
            test_session,
            autopart_id=item.id,
            storage_location_id=cell.id,
            target_quantity=3,
            unit_cost=None,
        )
    receipt = SupplierReceipt(
        provider_id=provider.id,
        document_number="OLD-1",
        document_date=date(2026, 1, 1),
        posted_at=now_moscow(),
        items=[
            SupplierReceiptItem(
                autopart_id=part.id, received_quantity=1, price=Decimal("250.00")
            )
        ],
    )
    test_session.add(receipt)
    await test_session.commit()

    built = await build_opening_rows(test_session, main)
    by_part = {r["autopart_id"]: r for r in built["rows"]}
    assert by_part[part.id]["cost_price"] == Decimal("250.0000")
    assert by_part[bare.id]["cost_price"] == Decimal("0.0000")
    assert built["quantity_purchase_price"] == 3
    assert built["quantity_without_cost"] == 3


@pytest.mark.asyncio
async def test_refill_opening_balance_prices_updates_document_and_event(test_session):
    from datetime import datetime

    from dz_fastapi.models.one_c import OneCExchangeEvent
    from dz_fastapi.services.one_c_opening_balance import refill_opening_balance_prices

    main = Warehouse(name="Основной склад")
    brand = Brand(name="TOYOTA")
    provider = Provider(name="Поставщик цены 2")
    test_session.add_all([main, brand, provider])
    await test_session.flush()
    cell = StorageLocation(name="A 1", warehouse_id=main.id)
    part = AutoPart(brand_id=brand.id, oem_number="RF1", name="Дозаполнить")
    test_session.add_all([cell, part])
    await test_session.flush()
    await reconcile_stock_absolute(
        test_session,
        autopart_id=part.id,
        storage_location_id=cell.id,
        target_quantity=2,
        unit_cost=None,
    )
    created = await create_opening_balance_event(
        test_session, document_date=datetime(2026, 11, 21, 9, 0)
    )
    await test_session.commit()
    event = await test_session.get(OneCExchangeEvent, created["event_id"])
    assert event.payload["items"][0]["cost_price"] in (0, "0", "0.0000", 0.0)

    test_session.add(
        SupplierReceipt(
            provider_id=provider.id,
            document_number="OLD-2",
            document_date=date(2026, 1, 1),
            posted_at=now_moscow(),
            items=[
                SupplierReceiptItem(
                    autopart_id=part.id, received_quantity=1, price=Decimal("77.00")
                )
            ],
        )
    )
    await test_session.commit()

    result = await refill_opening_balance_prices(test_session)
    await test_session.commit()
    assert result["lines_updated"] == 1
    assert result["lines_still_without_price"] == 0
    await test_session.refresh(event)
    assert Decimal(str(event.payload["items"][0]["cost_price"])) == Decimal("77")


@pytest.mark.asyncio
async def test_refill_uses_explicit_fallback_price_for_the_rest(test_session):
    from datetime import datetime

    from dz_fastapi.models.one_c import OneCExchangeEvent
    from dz_fastapi.services.one_c_opening_balance import refill_opening_balance_prices

    main = Warehouse(name="Основной склад")
    brand = Brand(name="TOYOTA")
    test_session.add_all([main, brand])
    await test_session.flush()
    cell = StorageLocation(name="A 1", warehouse_id=main.id)
    part = AutoPart(brand_id=brand.id, oem_number="FB1", name="Нет цены нигде")
    test_session.add_all([cell, part])
    await test_session.flush()
    await reconcile_stock_absolute(
        test_session,
        autopart_id=part.id,
        storage_location_id=cell.id,
        target_quantity=1,
        unit_cost=None,
    )
    created = await create_opening_balance_event(
        test_session, document_date=datetime(2026, 11, 21, 9, 0)
    )
    await test_session.commit()

    result = await refill_opening_balance_prices(test_session)
    assert result["lines_still_without_price"] == 1
    result = await refill_opening_balance_prices(test_session, fallback_price=Decimal("1"))
    await test_session.commit()
    assert result["lines_still_without_price"] == 0
    event = await test_session.get(OneCExchangeEvent, created["event_id"])
    assert Decimal(str(event.payload["items"][0]["cost_price"])) == Decimal("1")


@pytest.mark.asyncio
async def test_rebase_opening_balance_subtracts_other_documents_in_unf(test_session):
    from datetime import datetime

    from dz_fastapi.models.inventory import StockDocumentItem
    from dz_fastapi.models.one_c import OneCExchangeEvent
    from dz_fastapi.services.one_c_opening_balance import rebase_opening_balance_on_unf

    main = Warehouse(name="Основной склад")
    brand = Brand(name="TOYOTA")
    test_session.add_all([main, brand])
    await test_session.flush()
    cell = StorageLocation(name="A 1", warehouse_id=main.id)
    a = AutoPart(brand_id=brand.id, oem_number="R1", name="Первая")
    b = AutoPart(brand_id=brand.id, oem_number="R2", name="Вторая")
    c = AutoPart(brand_id=brand.id, oem_number="R3", name="Третья")
    test_session.add_all([cell, a, b, c])
    await test_session.flush()
    for part, qty in ((a, 10), (b, 4), (c, 3)):
        await reconcile_stock_absolute(
            test_session,
            autopart_id=part.id,
            storage_location_id=cell.id,
            target_quantity=qty,
            unit_cost=Decimal("10"),
        )
    created = await create_opening_balance_event(
        test_session, document_date=datetime(2026, 11, 21, 9, 0)
    )
    await test_session.commit()

    # В 1С: документ остатков (10/4/3) + чужие приходы: a +3, b +9, d +2 (нет у нас)
    unf = {
        "TOYOTA R1 Первая": 13,
        "TOYOTA R2 Вторая": 13,
        "TOYOTA R3 Третья": 3,
        "TOYOTA R9 Лишняя": 2,
    }
    dry = await rebase_opening_balance_on_unf(test_session, unf_stock=unf)
    assert dry["applied"] is False
    assert dry["unf_other_quantity"] == 14
    assert dry["new_quantity"] == 10  # a: 10-3, b: 4-9 -> 0, c: 3
    assert dry["unf_more_quantity"] == 5
    assert dry["unf_only_quantity"] == 2

    result = await rebase_opening_balance_on_unf(
        test_session, unf_stock=unf, apply=True
    )
    await test_session.commit()
    assert result["applied"] is True
    items = (
        (
            await test_session.execute(
                select(StockDocumentItem).where(
                    StockDocumentItem.document_id == created["document_id"]
                )
            )
        )
        .scalars()
        .all()
    )
    assert sorted(int(i.quantity) for i in items) == [3, 7]
    event = await test_session.get(OneCExchangeEvent, created["event_id"])
    await test_session.refresh(event)
    assert sorted(i["quantity"] for i in event.payload["items"]) == [3, 7]


@pytest.mark.asyncio
async def test_unf_excess_writeoff_covers_only_what_unf_has_above_our_stock(test_session):
    from datetime import datetime

    from dz_fastapi.models.inventory import StockDocumentItem
    from dz_fastapi.services.one_c_opening_balance import create_unf_excess_writeoff

    main = Warehouse(name="Основной склад")
    other = Warehouse(name="Склад Заказа")
    brand = Brand(name="TOYOTA")
    test_session.add_all([main, other, brand])
    await test_session.flush()
    cell = StorageLocation(name="A 1", warehouse_id=main.id)
    far = StorageLocation(name="B 1", warehouse_id=other.id)
    a = AutoPart(brand_id=brand.id, oem_number="E1", name="Первая")
    b = AutoPart(brand_id=brand.id, oem_number="E2", name="Вторая")
    test_session.add_all([cell, far, a, b])
    await test_session.flush()
    await reconcile_stock_absolute(
        test_session,
        autopart_id=a.id,
        storage_location_id=cell.id,
        target_quantity=5,
        unit_cost=Decimal("10"),
    )
    # b лежит только на втором складе: в основном складе его нет
    await reconcile_stock_absolute(
        test_session,
        autopart_id=b.id,
        storage_location_id=far.id,
        target_quantity=7,
        unit_cost=Decimal("20"),
    )
    await test_session.commit()

    # В УНФ основной склад: a=5 (как у нас), b=3 (у нас в основном 0), неизвестная позиция
    unf = {"TOYOTA E1 Первая": 5, "TOYOTA E2 Вторая": 3, "TOYOTA ZZ Чужая": 4}
    dry = await create_unf_excess_writeoff(
        test_session, unf_stock=unf, document_date=datetime(2026, 12, 1)
    )
    assert dry["applied"] is False
    assert dry["lines"] == 1
    assert dry["quantity"] == 3
    assert dry["unresolved_quantity"] == 4

    stock_before = (
        await test_session.execute(select(func.sum(StockByLocation.quantity)))
    ).scalar_one()
    result = await create_unf_excess_writeoff(
        test_session, unf_stock=unf, document_date=datetime(2026, 12, 1), apply=True
    )
    await test_session.commit()
    assert result["applied"] is True
    items = (
        (
            await test_session.execute(
                select(StockDocumentItem).where(
                    StockDocumentItem.document_id == result["document_id"]
                )
            )
        )
        .scalars()
        .all()
    )
    assert [(i.autopart_id, int(i.quantity)) for i in items] == [(b.id, 3)]
    stock_after = (
        await test_session.execute(select(func.sum(StockByLocation.quantity)))
    ).scalar_one()
    assert stock_after == stock_before

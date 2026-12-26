from datetime import datetime
from decimal import Decimal

import pytest
from sqlalchemy import select

from dz_fastapi.core.time import MOSCOW_TZ
from dz_fastapi.models.autopart import AutoPart, preprocess_oem_number
from dz_fastapi.models.brand import Brand, brand_synonyms
from dz_fastapi.models.diadoc import DiadocOutgoingDocument
from dz_fastapi.models.inventory import (
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
    StockLot,
    SyncStatus,
)
from dz_fastapi.models.partner import Customer
from dz_fastapi.services.diadoc_shipment_import import (
    import_pending_upd_shipments,
    import_shipment_from_outgoing_upd,
)

UPD = """<?xml version="1.0" encoding="utf-8"?>
<Файл ВерсФорм="5.03">
  <Документ КНД="1115131" Функция="СЧФДОП">
    <СвСчФакт НомерДок="4890" ДатаДок="08.10.2026">
      <СвПрод><ИдСвед><СвЮЛУч НаимОрг="Мы" ИННЮЛ="7701234567"/></ИдСвед></СвПрод>
      <СвПокуп><ИдСвед><СвЮЛУч НаимОрг="Клиент" ИННЮЛ="7700000009"/></ИдСвед></СвПокуп>
    </СвСчФакт>
    <ТаблСчФакт>
      <СведТов НомСтр="1" НаимТов="Фильтр" КолТов="10" ЦенаТов="150.50"
               НалСт="20%" СтТовУчНал="1806.00">
        <ДопСведТов АртикулТов="A11-1012010" КрНаимСтрПр="КИТАЙ" КодПроисх="156"/>
        <СвДТ НомерДТ="10702070/120626/0011223"/>
        <НомСредИдентТов>010460123456789021ABC123</НомСредИдентТов>
      </СведТов>
      <СведТов НомСтр="2" НаимТов="Колодки" КолТов="4" ЦенаТов="820.00"
               СтТовУчНал="3936.00">
        <ДопСведТов АртикулТов="UNKNOWN-1"/>
      </СведТов>
    </ТаблСчФакт>
    <ВсегоОпл СтТовУчНалВсего="5742.00"/>
  </Документ>
</Файл>
"""


async def _setup(test_session, tmp_path, *, status="sent"):
    brand = Brand(name="TESTBRAND")
    customer = Customer(name="Клиент", inn="7700000009")
    test_session.add_all([brand, customer])
    await test_session.flush()
    test_session.add(
        AutoPart(
            brand_id=brand.id,
            oem_number=preprocess_oem_number("A11-1012010"),
            name="Фильтр",
        )
    )
    file_path = tmp_path / "upd.xml"
    file_path.write_text(UPD, encoding="utf-8")
    outgoing = DiadocOutgoingDocument(
        environment="staging",
        from_box_id_guid="box-1",
        to_box_id_guid="box-c",
        customer_id=customer.id,
        source_type="diadoc_external",
        type_named_id="UniversalTransferDocument",
        file_name="upd.xml",
        local_file_path=str(file_path),
        document_number="4890",
        entity_id="entity-1",
        message_id="message-1",
        status=status,
        is_draft=False,
    )
    test_session.add(outgoing)
    await test_session.commit()
    return customer, outgoing


@pytest.mark.asyncio
async def test_upd_becomes_imported_shipment_without_stock_effects(test_session, tmp_path):
    customer, outgoing = await _setup(test_session, tmp_path)

    result = await import_shipment_from_outgoing_upd(test_session, outgoing, our_inn="7701234567")
    await test_session.commit()

    assert result["created"] is True
    assert (result["matched"], result["unmatched"]) == (1, 1)
    shipment = (await test_session.execute(select(ShipmentDocument))).scalars().one()
    assert shipment.status == ShipmentDocumentStatus.IMPORTED
    assert shipment.sync_status == SyncStatus.SYNCED  # в 1С повторно не уходит
    assert shipment.customer_id == customer.id
    assert shipment.doc_number == "4890"
    assert shipment.source_diadoc_document_id == outgoing.id
    assert "На сопоставление: 1" in shipment.notes
    assert shipment.import_review[0]["article"] == "UNKNOWN-1"
    item = (await test_session.execute(select(ShipmentDocumentItem))).scalars().one()
    assert item.quantity == 10
    assert item.price == Decimal("180.60")  # 1806 / 10, с НДС
    assert item.vat_rate == Decimal("20")
    assert item.reserve_id is None and item.lot_id is None
    assert item.import_match == "exact"
    assert item.import_gtd_number == "10702070/120626/0011223"
    assert item.import_country_name == "КИТАЙ"
    assert item.import_marking_codes == ["010460123456789021ABC123"]
    assert item.import_vat_amount == Decimal("301.00")  # 1806 - 150.50 * 10

    again = await import_shipment_from_outgoing_upd(test_session, outgoing, our_inn="7701234567")
    assert again["created"] is False and again["reason"] == "already_imported"


@pytest.mark.asyncio
async def test_system_shipment_same_customer_and_total_is_not_duplicated(
    test_session, tmp_path
):
    customer, outgoing = await _setup(test_session, tmp_path)
    brand = (await test_session.execute(select(Brand))).scalars().one()
    part = AutoPart(brand_id=brand.id, oem_number="ZZ1", name="Деталь")
    test_session.add(part)
    await test_session.flush()
    ours = ShipmentDocument(
        doc_number="SHP-CO-000001",
        doc_date=datetime(2026, 10, 9, 10, 0, tzinfo=MOSCOW_TZ),
        status=ShipmentDocumentStatus.POSTED,
        customer_id=customer.id,
    )
    test_session.add(ours)
    await test_session.flush()
    test_session.add(
        ShipmentDocumentItem(
            document_id=ours.id,
            autopart_id=part.id,
            quantity=1,
            price=Decimal("5742.00"),
        )
    )
    await test_session.commit()

    result = await import_shipment_from_outgoing_upd(test_session, outgoing, our_inn="7701234567")

    assert result["created"] is False
    assert result["reason"] == "system_shipment_exists"
    assert result["shipment_id"] == ours.id


@pytest.mark.asyncio
async def test_revoked_and_foreign_seller_documents_are_skipped(test_session, tmp_path):
    _, revoked = await _setup(test_session, tmp_path, status="revoked")
    result = await import_shipment_from_outgoing_upd(test_session, revoked, our_inn="7701234567")
    assert result["reason"] == "revoked"

    revoked.status = "sent"
    revoked.metadata_json = {}
    foreign = await import_shipment_from_outgoing_upd(test_session, revoked, our_inn="9999999999")
    assert foreign["reason"] == "seller_is_not_us"


@pytest.mark.asyncio
async def test_pending_batch_imports_once_and_skips_known(test_session, tmp_path):
    await _setup(test_session, tmp_path)

    first = await import_pending_upd_shipments(test_session, environment="staging")
    second = await import_pending_upd_shipments(test_session, environment="staging")

    assert first["created"] == 1
    assert second["checked"] == 0


@pytest.mark.asyncio
async def test_article_matches_by_brand_synonyms_and_ignores_name(test_session, tmp_path):
    from dz_fastapi.services.diadoc_shipment_import import _find_autopart, load_brand_index

    main = Brand(name="HYUNDAI-KIA")
    alias = Brand(name="MOBIS")
    febi = Brand(name="FEBI")
    other = Brand(name="LEMFORDER")
    test_session.add_all([main, alias, febi, other])
    await test_session.flush()
    await test_session.execute(
        brand_synonyms.insert().values(brand_id=main.id, synonym_id=alias.id)
    )
    one = AutoPart(brand_id=alias.id, oem_number="214212B030", name="Сальник")
    feb = AutoPart(brand_id=febi.id, oem_number="21968", name="Рычаг")
    oth = AutoPart(brand_id=other.id, oem_number="21968", name="Рычаг другой")
    test_session.add_all([one, feb, oth])
    await test_session.commit()
    brands = await load_brand_index(test_session)

    # Единственный бренд: название строки не важно.
    assert await _find_autopart(test_session, "214212B030", "Кольцо уплотнительное", brands) == (
        one.id,
        "exact",
    )
    # Несколько брендов, бренд не назван, партий нигде нет и название не отличает: не угадываем.
    assert await _find_autopart(test_session, "21968", "Деталь", brands) == (None, None)
    # Ближе по названию — берём его.
    assert await _find_autopart(test_session, "21968", "Рычаг другой", brands) == (
        oth.id,
        "exact",
    )
    # Если одним из брендов торговали со склада (были партии) — берём его.
    test_session.add(StockLot(autopart_id=feb.id, initial_quantity=1, remaining_quantity=0))
    await test_session.commit()
    assert await _find_autopart(test_session, "21968", "Деталь", brands) == (feb.id, "exact")
    # Бренд назван в строке (регистр и знаки не важны).
    assert await _find_autopart(test_session, "21968", "Рычаг f.e.b.i.", brands) == (
        feb.id,
        "exact",
    )
    # Партий нет нигде, но артикул с префиксом DZ: берём собственный бренд DRAGONZAP.
    own = Brand(name="DRAGONZAP")
    test_session.add(own)
    await test_session.flush()
    mine = AutoPart(brand_id=own.id, oem_number="DZ5173", name="Брызговик")
    theirs = AutoPart(brand_id=other.id, oem_number="DZ5173", name="Брызговик")
    test_session.add_all([mine, theirs])
    await test_session.commit()
    brands = await load_brand_index(test_session)
    assert await _find_autopart(test_session, "DZ5173", "Брызговик", brands) == (
        mine.id,
        "exact",
    )
    # Артикула нет в каталоге.
    assert await _find_autopart(test_session, "NOPE-1", "Рычаг FEBI", brands) == (None, None)


@pytest.mark.asyncio
async def test_unmatched_line_can_be_matched_by_hand_and_gtd_goes_to_lots(test_session, tmp_path):
    from dz_fastapi.services.diadoc_shipment_import import (
        apply_import_gtd_to_lots,
        resolve_review_line,
    )

    customer, outgoing = await _setup(test_session, tmp_path)
    brand = (await test_session.execute(select(Brand))).scalars().one()
    other = AutoPart(brand_id=brand.id, oem_number="HAND1", name="Деталь вручную")
    test_session.add(other)
    await test_session.commit()

    await import_shipment_from_outgoing_upd(test_session, outgoing, our_inn="7701234567")
    await test_session.commit()
    shipment = (await test_session.execute(select(ShipmentDocument))).scalars().one()
    assert len(shipment.import_review) == 1  # артикула UNKNOWN1 нет в каталоге

    item = await resolve_review_line(test_session, shipment, index=0, autopart_id=other.id)
    await test_session.commit()
    assert item.import_match == "manual"
    assert item.quantity == 4
    assert shipment.import_review is None

    # ГТД из УПД попадает в активные партии без ГТД и не перезаписывает свои.
    matched_item = (
        (
            await test_session.execute(
                select(ShipmentDocumentItem).where(
                    ShipmentDocumentItem.import_gtd_number.is_not(None)
                )
            )
        )
        .scalars()
        .first()
    )
    assert matched_item.import_gtd_number == "10702070/120626/0011223"
    part_id = matched_item.autopart_id
    test_session.add_all(
        [
            StockLot(autopart_id=part_id, initial_quantity=3, remaining_quantity=3),
            StockLot(
                autopart_id=part_id,
                initial_quantity=2,
                remaining_quantity=2,
                gtd_number="OWN/1",
            ),
            StockLot(autopart_id=part_id, initial_quantity=5, remaining_quantity=0),
        ]
    )
    await test_session.commit()
    result = await apply_import_gtd_to_lots(test_session)
    await test_session.commit()
    assert result == {"positions": 1, "lots": 1}
    lots = (
        (await test_session.execute(select(StockLot).where(StockLot.autopart_id == part_id)))
        .scalars()
        .all()
    )
    assert sorted((lot.remaining_quantity, lot.gtd_number) for lot in lots) == [
        (0, None),
        (2, "OWN/1"),
        (3, "10702070/120626/0011223"),
    ]


@pytest.mark.asyncio
async def test_equal_names_prefer_own_brand_but_other_ties_stay_unmatched(test_session):
    from dz_fastapi.services.diadoc_shipment_import import _find_autopart, load_brand_index

    own = Brand(name="DRAGONZAP")
    hot = Brand(name="HOT-PARTS")
    lifan = Brand(name="LIFAN")
    other = Brand(name="OTHERBRAND")
    test_session.add_all([own, hot, lifan, other])
    await test_session.flush()
    mine = AutoPart(brand_id=own.id, oem_number="F3502460", name="Цилиндр Тормозной Задний")
    copy = AutoPart(brand_id=hot.id, oem_number="F3502460", name="Цилиндр Тормозной Задний")
    lf = AutoPart(brand_id=lifan.id, oem_number="F3502460", name="Цилиндр Тормозной Зад Лев")
    a = AutoPart(brand_id=hot.id, oem_number="K9", name="Прокладка Впускная")
    b = AutoPart(brand_id=other.id, oem_number="K9", name="Прокладка Впускная")
    test_session.add_all([mine, copy, lf, a, b])
    await test_session.commit()
    brands = await load_brand_index(test_session)

    # Названия DRAGONZAP и копии равны: берём собственный бренд.
    assert await _find_autopart(test_session, "F3502460", "Цилиндр тормозной задний", brands) == (
        mine.id,
        "exact",
    )
    # Без собственного бренда ничью не разрешаем.
    assert await _find_autopart(test_session, "K9", "Прокладка впускная", brands) == (None, None)


def test_order_lookback_is_two_days_and_four_after_weekend_or_holiday():
    from dz_fastapi.services.diadoc_shipment_import import order_lookback_days

    assert order_lookback_days(datetime(2026, 12, 2, 12, 0)) == 1  # среда: вчера и сегодня
    assert order_lookback_days(datetime(2026, 12, 4, 12, 0)) == 1  # пятница
    assert order_lookback_days(datetime(2026, 12, 7, 12, 0)) == 3  # понедельник: с пятницы
    assert order_lookback_days(datetime(2026, 12, 6, 12, 0)) == 2  # воскресенье
    assert order_lookback_days(datetime(2026, 11, 5, 12, 0)) == 2  # после 4 ноября: со вторника
    assert order_lookback_days(datetime(2027, 1, 11, 12, 0)) == 11  # после каникул: с 31 декабря


@pytest.mark.asyncio
async def test_recent_customer_order_resolves_ambiguous_brand(test_session):
    from datetime import timedelta

    from dz_fastapi.models.partner import CustomerOrder, CustomerOrderItem
    from dz_fastapi.services.diadoc_shipment_import import (
        _find_autopart,
        load_brand_index,
        load_recent_order_parts,
    )

    own = Brand(name="DRAGONZAP")
    hot = Brand(name="HOT-PARTS")
    customer = Customer(name="Клиент", inn="7700000009")
    test_session.add_all([own, hot, customer])
    await test_session.flush()
    mine = AutoPart(brand_id=own.id, oem_number="F3502460", name="Цилиндр Тормозной Задний")
    copy = AutoPart(brand_id=hot.id, oem_number="F3502460", name="Цилиндр Тормозной Задний")
    test_session.add_all([mine, copy])
    await test_session.flush()
    moment = datetime(2026, 12, 2, 12, 0, tzinfo=MOSCOW_TZ)  # среда: глубина 2 дня

    def order(days_ago):
        return CustomerOrder(customer_id=customer.id, received_at=moment - timedelta(days=days_ago))

    fresh, stale = order(1), order(3)
    test_session.add_all([fresh, stale])
    await test_session.flush()
    test_session.add_all(
        [
            CustomerOrderItem(
                order_id=fresh.id,
                oem="F3502460",
                brand="HOT-PARTS",
                requested_qty=1,
                ship_qty=1,
                autopart_id=copy.id,
            ),
            CustomerOrderItem(
                order_id=stale.id,
                oem="F3502460",
                brand="DRAGONZAP",
                requested_qty=1,
                ship_qty=1,
                autopart_id=mine.id,
            ),
        ]
    )
    await test_session.commit()
    brands = await load_brand_index(test_session)

    index = await load_recent_order_parts(test_session, customer.id, moment)
    assert index == {"F3502460": {copy.id}}  # старый заказ (3 дня) не учитывается
    # Заказ клиента важнее правила «при равенстве названий — свой бренд».
    assert await _find_autopart(
        test_session, "F3502460", "Цилиндр тормозной задний", brands, index
    ) == (copy.id, "order")
    # Без заказов работает прежнее правило.
    assert await _find_autopart(
        test_session, "F3502460", "Цилиндр тормозной задний", brands, {}
    ) == (mine.id, "exact")


@pytest.mark.asyncio
async def test_rematch_binds_review_lines_from_recent_orders(test_session):
    from datetime import timedelta

    from dz_fastapi.models.partner import CustomerOrder, CustomerOrderItem
    from dz_fastapi.services.diadoc_shipment_import import rematch_all_imported

    own = Brand(name="DRAGONZAP")
    hot = Brand(name="HOT-PARTS")
    customer = Customer(name="Клиент", inn="7700000009")
    test_session.add_all([own, hot, customer])
    await test_session.flush()
    copy = AutoPart(brand_id=hot.id, oem_number="K77", name="Прокладка Впускная")
    mine = AutoPart(brand_id=own.id, oem_number="K77", name="Прокладка Другая")
    test_session.add_all([copy, mine])
    await test_session.flush()
    moment = datetime(2026, 12, 2, 12, 0, tzinfo=MOSCOW_TZ)
    order = CustomerOrder(customer_id=customer.id, received_at=moment - timedelta(days=1))
    test_session.add(order)
    await test_session.flush()
    test_session.add(
        CustomerOrderItem(
            order_id=order.id,
            oem="K77",
            brand="HOT-PARTS",
            requested_qty=2,
            ship_qty=2,
            autopart_id=copy.id,
        )
    )
    shipment = ShipmentDocument(
        doc_number="1",
        doc_date=moment,
        status=ShipmentDocumentStatus.IMPORTED,
        customer_id=customer.id,
        sync_status=SyncStatus.SYNCED,
        import_review=[
            {"line": 1, "article": "K77", "name": "Прокладка", "quantity": 2, "price": "50.00"},
            {"line": 2, "article": "NOPE", "name": "Нет", "quantity": 1, "price": "10.00"},
        ],
    )
    test_session.add(shipment)
    await test_session.commit()

    result = await rematch_all_imported(test_session)
    await test_session.commit()
    assert result == {"checked": 1, "documents": 1, "lines": 1}
    await test_session.refresh(shipment)
    assert [line["article"] for line in shipment.import_review] == ["NOPE"]
    items = (
        (
            await test_session.execute(
                select(ShipmentDocumentItem).where(ShipmentDocumentItem.document_id == shipment.id)
            )
        )
        .scalars()
        .all()
    )
    assert [(i.autopart_id, i.import_match) for i in items] == [(copy.id, "order")]


@pytest.mark.asyncio
async def test_shipment_item_orders_use_links_and_recent_customer_orders(test_session):
    from datetime import timedelta

    from sqlalchemy.orm import selectinload

    from dz_fastapi.models.partner import CustomerOrder, CustomerOrderItem
    from dz_fastapi.services.diadoc_shipment_import import shipment_item_orders

    brand = Brand(name="TOYOTA")
    customer = Customer(name="Клиент", inn="7700000009")
    test_session.add_all([brand, customer])
    await test_session.flush()
    a = AutoPart(brand_id=brand.id, oem_number="A1", name="Первая")
    b = AutoPart(brand_id=brand.id, oem_number="B1", name="Вторая")
    c = AutoPart(brand_id=brand.id, oem_number="C1", name="Третья")
    test_session.add_all([a, b, c])
    await test_session.flush()
    moment = datetime(2026, 12, 2, 12, 0, tzinfo=MOSCOW_TZ)  # среда: глубина 2 дня
    first = CustomerOrder(
        customer_id=customer.id, order_number="48848", received_at=moment - timedelta(days=1)
    )
    second = CustomerOrder(customer_id=customer.id, received_at=moment - timedelta(hours=5))
    old = CustomerOrder(customer_id=customer.id, received_at=moment - timedelta(days=5))
    test_session.add_all([first, second, old])
    await test_session.flush()

    def order_item(order, part):
        return CustomerOrderItem(
            order_id=order.id, oem=part.oem_number, brand="TOYOTA",
            requested_qty=1, ship_qty=1, autopart_id=part.id,
        )

    linked = order_item(old, c)
    test_session.add_all([order_item(first, a), order_item(second, a), linked, order_item(old, b)])
    await test_session.flush()
    shipment = ShipmentDocument(
        doc_number="1", doc_date=moment, status=ShipmentDocumentStatus.IMPORTED,
        customer_id=customer.id, sync_status=SyncStatus.SYNCED,
    )
    test_session.add(shipment)
    await test_session.flush()
    for part, link in ((a, None), (b, None), (c, linked.id)):
        test_session.add(
            ShipmentDocumentItem(
                document_id=shipment.id, autopart_id=part.id, quantity=1,
                price=Decimal("10"), customer_order_item_id=link,
            )
        )
    await test_session.commit()
    loaded = (
        await test_session.execute(
            select(ShipmentDocument)
            .where(ShipmentDocument.id == shipment.id)
            .options(
                selectinload(ShipmentDocument.items).selectinload(
                    ShipmentDocumentItem.customer_order_item
                )
            )
        )
    ).scalar_one()
    result = await shipment_item_orders(test_session, loaded)
    by_part = {item.autopart_id: result.get(item.id, []) for item in loaded.items}
    assert [(r["id"], r["number"], r["matched_by"]) for r in by_part[a.id]] == [
        (first.id, "48848", "recent"),
        (second.id, None, "recent"),
    ]
    assert by_part[b.id] == []  # заказ 5 дней назад вне глубины
    assert [(r["id"], r["matched_by"]) for r in by_part[c.id]] == [(old.id, "document")]


@pytest.mark.asyncio
async def test_customer_article_is_found_in_todays_order_even_if_catalogue_article_differs(
    test_session,
):
    from datetime import timedelta

    from dz_fastapi.models.partner import CustomerOrder, CustomerOrderItem
    from dz_fastapi.services.diadoc_shipment_import import rematch_all_imported

    own = Brand(name="DRAGONZAP")
    hot = Brand(name="HOT-PARTS")
    customer = Customer(name="Космопарт", inn="7700000009")
    test_session.add_all([own, hot, customer])
    await test_session.flush()
    # У артикула клиента несколько брендов, а в заказе подобрана позиция с другим артикулом.
    cat_a = AutoPart(brand_id=own.id, oem_number="F3502460", name="Цилиндр Тормозной Задний")
    cat_b = AutoPart(brand_id=hot.id, oem_number="F3502460", name="Цилиндр Тормозной Задний")
    actual = AutoPart(brand_id=own.id, oem_number="DZ3502135106", name="Цилиндр тормозной")
    test_session.add_all([cat_a, cat_b, actual])
    await test_session.flush()
    moment = datetime(2026, 12, 1, 15, 0, tzinfo=MOSCOW_TZ)
    yesterday = CustomerOrder(customer_id=customer.id, received_at=moment - timedelta(days=1))
    today = CustomerOrder(customer_id=customer.id, received_at=moment - timedelta(hours=9))
    test_session.add_all([yesterday, today])
    await test_session.flush()

    def line(order):
        return CustomerOrderItem(
            order_id=order.id, oem="F3502460", brand="DRAGONZAP", requested_qty=1, ship_qty=1,
            autopart_id=actual.id, actual_oem="DZ3502135106",
        )

    old_item, new_item = line(yesterday), line(today)
    test_session.add_all([old_item, new_item])
    await test_session.flush()
    # Вчерашняя позиция уже отгружена другой реализацией.
    previous = ShipmentDocument(
        doc_number="0", doc_date=moment - timedelta(days=1), status=ShipmentDocumentStatus.IMPORTED,
        customer_id=customer.id, sync_status=SyncStatus.SYNCED,
    )
    test_session.add(previous)
    await test_session.flush()
    test_session.add(
        ShipmentDocumentItem(
            document_id=previous.id, autopart_id=actual.id, quantity=1, price=Decimal("1"),
            customer_order_item_id=old_item.id,
        )
    )
    shipment = ShipmentDocument(
        doc_number="5969", doc_date=moment, status=ShipmentDocumentStatus.IMPORTED,
        customer_id=customer.id, sync_status=SyncStatus.SYNCED,
        import_review=[
            {"line": 5, "article": "F3502460", "name": "Цилиндр тормозной задний",
             "quantity": 1, "price": "275.00"},
        ],
    )
    test_session.add(shipment)
    await test_session.commit()

    result = await rematch_all_imported(test_session)
    await test_session.commit()

    assert result["lines"] == 1
    item = (
        await test_session.execute(
            select(ShipmentDocumentItem).where(ShipmentDocumentItem.document_id == shipment.id)
        )
    ).scalar_one()
    assert item.autopart_id == actual.id  # фактическая позиция заказа, а не каталожная копия
    assert item.import_match == "order"
    assert item.customer_order_item_id == new_item.id  # сегодняшний заказ, вчерашний уже отгружен


@pytest.mark.asyncio
async def test_review_line_creates_part_and_match_endpoint_returns_card(
    test_session, tmp_path, async_client
):
    customer, outgoing = await _setup(test_session, tmp_path)
    brand = (await test_session.execute(select(Brand))).scalars().one()
    await import_shipment_from_outgoing_upd(test_session, outgoing, our_inn="7701234567")
    await test_session.commit()
    shipment = (await test_session.execute(select(ShipmentDocument))).scalars().one()
    assert len(shipment.import_review) == 1

    response = await async_client.post(
        f"/inventory/shipments/{shipment.id}/import-review/0/create",
        json={"brand_id": brand.id},
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert not body["import_review"]
    created = [i for i in body["items"] if i["import_match"] == "manual"]
    assert len(created) == 1
    assert created[0]["stock_autopart_oem"] == "UNKNOWN1"
    assert created[0]["stock_autopart_name"] == "Колодки"
    parts = (
        (await test_session.execute(select(AutoPart).where(AutoPart.oem_number == "UNKNOWN1")))
        .scalars()
        .all()
    )
    assert len(parts) == 1

    # Повтор по несуществующей строке — понятная ошибка, ничего не создаётся.
    again = await async_client.post(
        f"/inventory/shipments/{shipment.id}/import-review/0/create",
        json={"brand_id": brand.id},
    )
    assert again.status_code == 400
    assert again.json()["detail"] == "Строка не найдена"


@pytest.mark.asyncio
async def test_match_endpoint_returns_updated_card(test_session, tmp_path, async_client):
    customer, outgoing = await _setup(test_session, tmp_path)
    brand = (await test_session.execute(select(Brand))).scalars().one()
    other = AutoPart(brand_id=brand.id, oem_number="HAND2", name="Деталь")
    test_session.add(other)
    await test_session.commit()
    await import_shipment_from_outgoing_upd(test_session, outgoing, our_inn="7701234567")
    await test_session.commit()
    shipment = (await test_session.execute(select(ShipmentDocument))).scalars().one()
    response = await async_client.post(
        f"/inventory/shipments/{shipment.id}/import-review/0/match",
        json={"autopart_id": other.id},
    )
    assert response.status_code == 200, response.text
    assert not response.json()["import_review"]


async def test_recent_shipment_is_linked_later_without_changing_its_part(test_session):
    from datetime import timedelta

    from dz_fastapi.core.time import now_moscow
    from dz_fastapi.models.partner import CustomerOrder, CustomerOrderItem
    from dz_fastapi.services.diadoc_shipment_import import relink_recent_shipments

    brand = Brand(name="TOYOTA")
    customer = Customer(name="Клиент", inn="7700000010")
    test_session.add_all([brand, customer])
    await test_session.flush()
    ordered = AutoPart(brand_id=brand.id, oem_number="A1", name="Заказанная")
    sent = AutoPart(brand_id=brand.id, oem_number="A2", name="Отгруженная")
    test_session.add_all([ordered, sent])
    await test_session.flush()
    order = CustomerOrder(customer_id=customer.id, received_at=now_moscow() - timedelta(hours=1))
    test_session.add(order)
    await test_session.flush()
    item = CustomerOrderItem(
        order_id=order.id, oem="A1", brand="TOYOTA",
        requested_qty=2, ship_qty=2, autopart_id=ordered.id,
    )
    shipment = ShipmentDocument(
        doc_number="7", doc_date=now_moscow(), status=ShipmentDocumentStatus.IMPORTED,
        customer_id=customer.id, sync_status=SyncStatus.SYNCED,
    )
    test_session.add_all([item, shipment])
    await test_session.flush()
    line = ShipmentDocumentItem(
        document_id=shipment.id, autopart_id=sent.id, quantity=2,
        price=Decimal("10"), customer_oem="A1",
    )
    test_session.add(line)
    await test_session.commit()
    item_id, part_id, line_id = item.id, sent.id, line.id

    assert await relink_recent_shipments(test_session) == 1
    test_session.expire_all()
    saved = await test_session.get(ShipmentDocumentItem, line_id)
    assert (saved.customer_order_item_id, saved.autopart_id) == (item_id, part_id)

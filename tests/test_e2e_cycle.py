"""Сквозные сценарии: от заказа клиента до проведённой реализации.

Каждый тест проходит несколько модулей подряд (заказ, отгрузка по времени,
сборка, приход, реализация, проведение), а не один сервис.
"""
import re
from datetime import date, datetime, timedelta
from decimal import Decimal

import pytest
from sqlalchemy import select
from sqlalchemy.orm import selectinload

from dz_fastapi.core.time import MOSCOW_TZ, now_moscow
from dz_fastapi.models.inventory import (
    CrossDockingLabel,
    MarkingCodeStatus,
    ProductMarkingCode,
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
    StockByLocation,
    StockLot,
)
from dz_fastapi.models.partner import (
    CustomerOrder,
    CustomerOrderItem,
    StockOrder,
    StockOrderItem,
    SupplierReceipt,
    SupplierReceiptItem,
)
from dz_fastapi.models.user import User, UserRole, UserStatus
from dz_fastapi.services.auth import get_password_hash
from dz_fastapi.services.customer_assembly import list_assembly_page

SLOT = dict(cutoff="13:00", ready="15:00", pickup="15:30")
CALENDAR = {"week": {str(i): SLOT for i in range(1, 6)}}


async def _login(client, session):
    user = User(
        email="e2e@example.com", password_hash=get_password_hash("secret123"),
        role=UserRole.MANAGER, status=UserStatus.ACTIVE,
    )
    session.add(user)
    await session.commit()
    response = await client.post(
        "/auth/login", json={"email": user.email, "password": "secret123"}
    )
    assert response.status_code == 200, response.text


async def _prepare_customer(session, customer):
    customer.dispatch_calendar = CALENDAR
    customer.postal_address = "Москва, Складская, 2"
    customer.one_c_contract_name = "Основной"
    await session.commit()


async def _order(session, customer, number, received_at, lines):
    """lines: [(autopart, qty, status, supplier_id)] → (order, [items])."""
    order = CustomerOrder(
        customer_id=customer.id, status="PROCESSED", order_number=number,
        received_at=received_at,
    )
    session.add(order)
    await session.flush()
    items = []
    for autopart, qty, status, supplier_id in lines:
        item = CustomerOrderItem(
            order_id=order.id, oem=autopart.oem_number, brand="TEST",
            requested_qty=qty, ship_qty=qty, requested_price=Decimal("100.00"),
            status=status, autopart_id=autopart.id, supplier_id=supplier_id,
        )
        session.add(item)
        items.append(item)
    await session.flush()
    return order, items


async def _own_stock(session, customer, item, autopart, location, qty):
    stock_order = StockOrder(customer_id=customer.id)
    session.add(stock_order)
    await session.flush()
    stock_item = StockOrderItem(
        stock_order_id=stock_order.id, customer_order_item_id=item.id,
        autopart_id=autopart.id, quantity=qty,
    )
    session.add(stock_item)
    await session.flush()
    return stock_item


async def _receive_from_supplier(session, provider, item, autopart, location, qty):
    """Проведённый приход и этикетка кросс-докинга: товар готов к отгрузке."""
    receipt = SupplierReceipt(provider_id=provider.id, posted_at=now_moscow())
    session.add(receipt)
    await session.flush()
    receipt_item = SupplierReceiptItem(
        receipt_id=receipt.id, customer_order_item_id=item.id,
        autopart_id=autopart.id, received_quantity=qty,
    )
    session.add(receipt_item)
    await session.flush()
    session.add(StockLot(
        autopart_id=autopart.id, storage_location_id=location.id,
        source_receipt_id=receipt.id, source_receipt_item_id=receipt_item.id,
        initial_quantity=qty, remaining_quantity=qty,
    ))
    label = CrossDockingLabel(
        supplier_receipt_item_id=receipt_item.id, customer_order_item_id=item.id,
        quantity=qty, requested_brand=item.brand, requested_oem=item.oem,
        barcode=f"E2E-{receipt_item.id}", print_count=1,
    )
    session.add(label)
    await session.flush()
    return receipt_item, label


async def _stock_up(session, autopart, location, qty):
    session.add(StockLot(
        autopart_id=autopart.id, storage_location_id=location.id,
        initial_quantity=qty, remaining_quantity=qty,
    ))
    session.add(StockByLocation(
        autopart_id=autopart.id, storage_location_id=location.id, quantity=qty,
    ))


async def _print_and_confirm(client, stock_items):
    printed = await client.post(
        "/customer-orders/assembly/own-labels/print",
        json={"stock_item_ids": [row.id for row in stock_items]},
    )
    assert printed.status_code == 200, printed.text
    confirmed = await client.post(
        "/customer-orders/assembly/own-labels/confirm",
        json={"label_ids": [row["id"] for row in printed.json()]},
    )
    assert confirmed.status_code == 200, confirmed.text


async def _shipment_lines(client, shipment_id):
    response = await client.get(f"/inventory/shipments/{shipment_id}/")
    assert response.status_code == 200, response.text
    return response.json()["items"]


@pytest.mark.asyncio
async def test_evening_and_morning_orders_go_into_one_shipment(
    async_client, test_session, created_customers, created_autopart, created_storage,
):
    """Вечерний заказ (после времени приёма) и утренний — одна отправка."""
    await _login(async_client, test_session)
    customer = created_customers[0]
    await _prepare_customer(test_session, customer)
    evening, (evening_item,) = await _order(
        test_session, customer, "EVENING", datetime(2026, 12, 7, 19, 0, tzinfo=MOSCOW_TZ),
        [(created_autopart, 2, "OWN_STOCK", None)],
    )
    morning, (morning_item,) = await _order(
        test_session, customer, "MORNING", datetime(2026, 12, 8, 9, 0, tzinfo=MOSCOW_TZ),
        [(created_autopart, 3, "OWN_STOCK", None)],
    )
    other_day, _ = await _order(
        test_session, customer, "NEXT-DAY", datetime(2026, 12, 8, 14, 0, tzinfo=MOSCOW_TZ),
        [(created_autopart, 1, "OWN_STOCK", None)],
    )
    stock = [
        await _own_stock(test_session, customer, evening_item, created_autopart,
                         created_storage, 2),
        await _own_stock(test_session, customer, morning_item, created_autopart,
                         created_storage, 3),
    ]
    await _stock_up(test_session, created_autopart, created_storage, 10)
    await test_session.commit()
    await _print_and_confirm(async_client, stock)

    page = await list_assembly_page(
        test_session, customer_id=customer.id, grouped=True,
        dispatch_day=date(2026, 12, 8),
    )
    numbers = {row["number"] for row in page["items"]}
    # заказ после 13:00 отправляется на следующий день вместе с утренним;
    # заказ 8 декабря после времени приёма уходит уже на 9-е
    assert numbers == {"EVENING", "MORNING"}
    assert page["total"] == 1
    assert other_day.id not in {row["id"] for row in page["items"]}

    created = await async_client.post(
        "/customer-orders/assembly/realizations",
        json={"order_ids": [evening.id, morning.id]},
    )
    assert created.status_code == 201, created.text
    lines = await _shipment_lines(async_client, created.json()["id"])
    assert sorted(row["quantity"] for row in lines) == [2, 3]
    assert {row["source_customer_order_id"] for row in lines} == {evening.id, morning.id}
    shipments = (await test_session.execute(select(ShipmentDocument))).scalars().all()
    assert len(shipments) == 1

    from dz_fastapi.services import trips

    created_autopart.weight = Decimal("0.5")
    await test_session.commit()
    shipment_id = created.json()["id"]
    boxes_url = f"/customer-orders/assembly/realizations/{shipment_id}/boxes"
    for line in lines:
        box = await async_client.post(boxes_url)
        assert box.status_code == 201, box.text
        box_url = f"{boxes_url}/{box.json()['id']}"
        packed = await async_client.put(box_url, json={"items": [
            {"shipment_item_id": line["id"], "quantity": line["quantity"]},
        ]})
        assert packed.status_code == 200, packed.text
        sealed = await async_client.post(f"{box_url}/seal")
        assert sealed.status_code == 200, sealed.text

    posted = await async_client.post(f"/inventory/shipments/{shipment_id}/post/")
    assert posted.status_code == 200, posted.text
    trip = await trips.create_trip(test_session, {
        "planned_at": datetime(2026, 12, 8, 15, tzinfo=MOSCOW_TZ),
        "kind": "own", "shipment_ids": [shipment_id],
    }, user_id=None)
    trip_id = trip.id
    boxes = [f"DZ-BOX-{shipment_id}-{number}" for number in (1, 2)]
    assert {row.barcode for row in trip.packages} == set(boxes)
    prefill, _ = await trips.waybill_prefill(test_session, trip, customer.id)
    assert prefill["cargo"][0]["places"] == 2
    assert prefill["cargo"][0]["gross_weight"] == 2.5
    await trips.scan_package(test_session, trip_id, boxes[0], None)
    with pytest.raises(trips.TripError, match="Не отсканировано коробок: 1"):
        await trips.close_loading(test_session, trip_id, None)
    await trips.scan_package(test_session, trip_id, boxes[1], None)
    await trips.close_loading(test_session, trip_id, None)
    await trips.depart(test_session, trip_id)
    delivered = await trips.hand_over(
        test_session, trip_id, barcodes=boxes, received_by="Тестовый получатель",
    )
    assert delivered["status"] == "completed"
    assert delivered["handed_over"] == 2


@pytest.mark.asyncio
async def test_mixed_shipment_own_supplier_and_marked_item(
    async_client, test_session, created_customers, created_providers,
    created_autopart, created_storage,
):
    """В одной реализации свой товар, товар поставщика и маркированная позиция."""
    await _login(async_client, test_session)
    customer = created_customers[0]
    await _prepare_customer(test_session, customer)
    provider = created_providers[0]
    order, (own_item, supplier_item) = await _order(
        test_session, customer, "MIXED", datetime(2026, 12, 7, 9, 0, tzinfo=MOSCOW_TZ),
        [
            (created_autopart, 2, "OWN_STOCK", None),
            (created_autopart, 3, "SUPPLIER", provider.id),
        ],
    )
    stock_item = await _own_stock(
        test_session, customer, own_item, created_autopart, created_storage, 2
    )
    await _stock_up(test_session, created_autopart, created_storage, 5)
    _, label = await _receive_from_supplier(
        test_session, provider, supplier_item, created_autopart, created_storage, 3
    )
    kiz = "010460000000001721E2EMARK000001"
    test_session.add(ProductMarkingCode(
        code=kiz, status=MarkingCodeStatus.IN_STOCK, autopart_id=created_autopart.id,
    ))
    await test_session.commit()
    await _print_and_confirm(async_client, [stock_item])

    created = await async_client.post(
        "/customer-orders/assembly/realizations", json={"order_ids": [order.id]}
    )
    assert created.status_code == 201, created.text
    shipment_id = created.json()["id"]
    lines = await _shipment_lines(async_client, shipment_id)
    assert sum(row["quantity"] for row in lines) == 5
    assert any(row["assembly_pick_label_id"] for row in lines)
    assert {row["cross_docking_label_id"] for row in lines if row["cross_docking_label_id"]} == {
        label.id
    }
    own_totals = sum(row["quantity"] for row in lines if row["assembly_pick_label_id"])
    assert own_totals == 2

    box = await async_client.post(f"/customer-orders/assembly/realizations/{shipment_id}/boxes")
    assert box.status_code == 201, box.text
    scan_url = (f"/customer-orders/assembly/realizations/{shipment_id}"
                f"/boxes/{box.json()['id']}/scan")
    marked = await async_client.post(scan_url, json={"code": kiz})
    assert marked.status_code == 200, marked.text
    assert marked.json()["marking_code"] is True


@pytest.mark.asyncio
async def test_first_car_takes_ready_part_and_remainder_waits(
    async_client, test_session, created_customers, created_providers,
    created_autopart, created_storage,
):
    """Первая машина берёт готовое; остаток отгружается следующей реализацией."""
    await _login(async_client, test_session)
    customer = created_customers[0]
    await _prepare_customer(test_session, customer)
    provider = created_providers[0]
    order, (own_item, supplier_item) = await _order(
        test_session, customer, "PARTIAL", datetime(2026, 12, 7, 9, 0, tzinfo=MOSCOW_TZ),
        [
            (created_autopart, 2, "OWN_STOCK", None),
            (created_autopart, 4, "SUPPLIER", provider.id),
        ],
    )
    stock_item = await _own_stock(
        test_session, customer, own_item, created_autopart, created_storage, 2
    )
    await _stock_up(test_session, created_autopart, created_storage, 2)
    await test_session.commit()
    await _print_and_confirm(async_client, [stock_item])

    first = await async_client.post(
        "/customer-orders/assembly/realizations", json={"order_ids": [order.id]}
    )
    assert first.status_code == 201, first.text
    first_lines = await _shipment_lines(async_client, first.json()["id"])
    assert sum(row["quantity"] for row in first_lines) == 2

    # поставщик ещё ничего не привёз — вторую реализацию создать нельзя,
    # а заказ остаётся открытым с остатком 4
    nothing = await async_client.post(
        "/customer-orders/assembly/realizations", json={"order_ids": [order.id]}
    )
    assert nothing.status_code in (400, 409), nothing.text
    assembly = await async_client.get("/customer-orders/assembly")
    row = next(row for row in assembly.json() if row["number"] == "PARTIAL")
    assert row["counts"]["ready"] == 0

    # остаток приходит позже и уходит следующей машиной
    await _receive_from_supplier(
        test_session, provider, supplier_item, created_autopart, created_storage, 4
    )
    await test_session.commit()
    second = await async_client.post(
        "/customer-orders/assembly/realizations", json={"order_ids": [order.id]}
    )
    assert second.status_code == 201, second.text
    second_lines = await _shipment_lines(async_client, second.json()["id"])
    assert sum(row["quantity"] for row in second_lines) == 4
    assert first.json()["id"] != second.json()["id"]
    shipped = (await test_session.execute(
        select(ShipmentDocumentItem.customer_order_item_id, ShipmentDocumentItem.quantity)
        .join(ShipmentDocument)
        .where(ShipmentDocument.status != ShipmentDocumentStatus.CANCELLED)
    )).all()
    per_item = {}
    for item_id, quantity in shipped:
        per_item[item_id] = per_item.get(item_id, 0) + quantity
    assert per_item == {own_item.id: 2, supplier_item.id: 4}


async def _supplier_line(session, provider, order_item, quantity, confirmed, price=80):
    from dz_fastapi.models.partner import SupplierOrder, SupplierOrderItem

    supplier_order = SupplierOrder(
        provider_id=provider.id, status="SENT", sent_at=now_moscow()
    )
    session.add(supplier_order)
    await session.flush()
    line = SupplierOrderItem(
        supplier_order_id=supplier_order.id, customer_order_item_id=order_item.id,
        autopart_id=order_item.autopart_id, oem_number=order_item.oem, brand_name="TEST",
        quantity=quantity, confirmed_quantity=confirmed, received_quantity=0, price=price,
    )
    session.add(line)
    await session.flush()
    return line


@pytest.mark.asyncio
async def test_two_clients_one_article_partial_delivery_by_order_time(
    test_session, created_customers, created_providers, created_autopart,
):
    """Артикул заказали двое, поставщик привёз часть: приход идёт по времени заказа,
    а то, что не привезли к сроку, вечером уходит клиенту в отказ."""
    from dz_fastapi.services.customer_order_closing import close_unfulfilled_wholesale_items
    from dz_fastapi.services.supplier_order_responses import (
        ParsedSupplierResponseRow,
        _apply_parsed_rows_without_order_id,
        _build_full_document_items_payload,
        _split_overdelivered_payloads,
    )

    provider = created_providers[0]
    first_customer, second_customer = created_customers
    second_customer.type_prices = "Wholesale"
    await test_session.commit()
    early, (early_item,) = await _order(
        test_session, first_customer, "EARLY", datetime(2026, 12, 7, 9, 0, tzinfo=MOSCOW_TZ),
        [(created_autopart, 4, "SUPPLIER", provider.id)],
    )
    late, (late_item,) = await _order(
        test_session, second_customer, "LATE", datetime(2026, 12, 7, 11, 0, tzinfo=MOSCOW_TZ),
        [(created_autopart, 4, "SUPPLIER", provider.id)],
    )
    early_line = await _supplier_line(test_session, provider, early_item, 4, 4)
    late_line = await _supplier_line(test_session, provider, late_item, 4, 4)
    for line in (early_line, late_line):
        line.oem_number, line.brand_name = "A123", "TEST"
    await test_session.commit()

    rows = [ParsedSupplierResponseRow("A123", "TEST", 5, 10, None, None, total_price_with_vat=50)]
    _, count, _, mapped, unmatched = await _apply_parsed_rows_without_order_id(
        test_session, provider_id=provider.id, parsed_rows=rows,
        default_raw_status=None, default_normalized_status=None,
        date_from=date(2026, 12, 1), document_mode=True,
    )
    assert count == 1 and not unmatched
    orders = {line.supplier_order_id: None for line in (early_line, late_line)}
    from dz_fastapi.models.partner import SupplierOrder

    orders = {
        so.id: so for so in (await test_session.scalars(
            select(SupplierOrder)
            .options(selectinload(SupplierOrder.items))
            .where(SupplierOrder.id.in_(list(orders)))
        )).all()
    }
    payload = _build_full_document_items_payload(
        applied_rows_by_order=mapped, all_orders_by_id=orders, unmatched_rows=[],
    )
    parts = _split_overdelivered_payloads(
        payload, {line.id: line for so in orders.values() for line in so.items}
    )
    delivered = {}
    for part in parts:
        delivered[part["supplier_order_id"]] = delivered.get(part["supplier_order_id"], 0) \
            + part["received_quantity"]
    # заказ раньше получает всё количество, заказ позже — остаток поставки
    assert delivered == {early_line.supplier_order_id: 4, late_line.supplier_order_id: 1}

    early_line.received_quantity = delivered[early_line.supplier_order_id]
    late_line.received_quantity = delivered[late_line.supplier_order_id]
    await test_session.commit()

    # к вечеру следующего рабочего дня недопоставленное закрывается отказом
    deadline = datetime(2026, 12, 8, 21, 0, tzinfo=MOSCOW_TZ)
    stats = await close_unfulfilled_wholesale_items(test_session, now=deadline)
    await test_session.refresh(early_item)
    await test_session.refresh(late_item)
    assert stats["changed_order_ids"] == [late.id]
    assert (early_item.ship_qty, early_item.reject_qty or 0) == (4, 0)
    assert (late_item.ship_qty, late_item.reject_qty) == (1, 3)
    assert late_item.status == "SUPPLIER"


@pytest.mark.asyncio
async def test_partial_refusal_reorder_gives_each_order_its_own_ready_state(
    async_client, test_session, created_customers, created_providers, created_autopart,
):
    """Поставщик отказал по части, перезаказ согласован: каждый исходный заказ
    готовится к ответу отдельно, ответ одного не ждёт другого."""
    from dz_fastapi.models.partner import PriceList, PriceListAutoPartAssociation, SupplierOrderItem
    from dz_fastapi.services.customer_orders import _is_customer_order_ready_for_response

    test_session.add(User(
        id=1, email="manager-e2e@example.org", password_hash="unused",
        role=UserRole.ADMIN, status=UserStatus.ACTIVE,
    ))
    first, second = created_providers[0], created_providers[1]
    first_id = first.id
    reorder_orders = []
    lines = []
    for customer, number in ((created_customers[0], "R-1"), (created_customers[1], "R-2")):
        customer.order_reply_mode = "received"
        order, (item,) = await _order(
            test_session, customer, number, now_moscow() - timedelta(hours=2),
            [(created_autopart, 4, "SUPPLIER", first.id)],
        )
        item.row_index = 1
        lines.append(await _supplier_line(test_session, first, item, 4, 2))
        reorder_orders.append(order)
    prices = PriceList(provider_id=second.id, is_active=True, date=now_moscow().date())
    test_session.add(prices)
    await test_session.flush()
    test_session.add(PriceListAutoPartAssociation(
        pricelist_id=prices.id, autopart_id=created_autopart.id, price=90, quantity=20,
    ))
    await test_session.commit()
    order_ids = [order.id for order in reorder_orders]
    line_ids = [line.id for line in lines]
    prices_id = prices.id

    for line_id in line_ids:
        url = f"/customer-orders/supplier-items/{line_id}/reorder"
        done = await async_client.post(url, json=dict(
            pricelist_id=prices_id, quantity=2, price=90, sale_price=100,
        ))
        assert done.status_code == 201, done.text
    test_session.expire_all()

    # Для каждого заказа теперь две позиции: подтверждённая (2) и перезаказ (2)
    per_order = {}
    customers_of = {}
    for order_id in order_ids:
        items = (await test_session.scalars(
            select(CustomerOrderItem).where(CustomerOrderItem.order_id == order_id)
        )).all()
        assert sorted(item.requested_qty for item in items) == [2, 2]
        per_order[order_id] = [item.id for item in items]
        customers_of[order_id] = (await test_session.get(CustomerOrder, order_id)).customer_id

    async def load_order(order_id):
        return (await test_session.execute(
            select(CustomerOrder).options(selectinload(CustomerOrder.items))
            .where(CustomerOrder.id == order_id).execution_options(populate_existing=True)
        )).scalar_one()

    async def receive(order_id, only_confirmed=False):
        for item_id in per_order[order_id]:
            rows = (await test_session.scalars(
                select(SupplierOrderItem).where(
                    SupplierOrderItem.customer_order_item_id == item_id
                )
            )).all()
            for row in rows:
                if only_confirmed and row.id not in line_ids:
                    continue
                qty = 2
                row.received_quantity = qty
                receipt = SupplierReceipt(
                    provider_id=first_id,
                    posted_at=now_moscow(),
                )
                test_session.add(receipt)
                await test_session.flush()
                received = SupplierReceiptItem(
                    receipt_id=receipt.id, customer_order_item_id=item_id,
                    autopart_id=created_autopart.id, received_quantity=qty,
                )
                test_session.add(received)
                await test_session.flush()
                test_session.add(StockOrderItem(
                    stock_order_id=(await _stock_order(test_session, customers_of[order_id])).id,
                    supplier_receipt_item_id=received.id,
                    autopart_id=created_autopart.id, quantity=qty, picked_quantity=qty,
                ))
        await test_session.commit()
        return await load_order(order_id)

    first_order = await receive(order_ids[0])
    second_order = await load_order(order_ids[1])
    ready_first = await _is_customer_order_ready_for_response(test_session, first_order)
    ready_second = await _is_customer_order_ready_for_response(test_session, second_order)
    assert ready_first is True
    assert ready_second is False
    second_order = await receive(order_ids[1])
    assert await _is_customer_order_ready_for_response(test_session, second_order) is True


async def _stock_order(session, customer_id):
    stock_order = await session.scalar(
        select(StockOrder).where(StockOrder.customer_id == customer_id).limit(1)
    )
    if stock_order is None:
        stock_order = StockOrder(customer_id=customer_id)
        session.add(stock_order)
        await session.flush()
    return stock_order


async def _posted_shipment(session, customer, autopart, quantity=2):
    doc = ShipmentDocument(
        doc_number="E2E-1", doc_date=datetime(2026, 12, 8, 15, 0, tzinfo=MOSCOW_TZ),
        status=ShipmentDocumentStatus.POSTED, customer_id=customer.id,
        posted_at=now_moscow(),
    )
    session.add(doc)
    await session.flush()
    session.add(ShipmentDocumentItem(
        document_id=doc.id, autopart_id=autopart.id, quantity=quantity,
        price=Decimal("100.00"), vat_rate=Decimal("22.00"),
    ))
    await session.flush()
    return doc


@pytest.mark.asyncio
async def test_one_c_rejects_contract_then_resend_updates_same_document(
    test_session, created_customers, created_autopart, monkeypatch,
):
    """УНФ не провела документ из-за договора. После исправления договора документ
    уходит повторно тем же идентификатором: в 1С он обновляется, а не дублируется."""
    from xml.etree import ElementTree as ET

    from dz_fastapi.models.one_c import OneCExchangeEvent
    from dz_fastapi.services import one_c_enterprise_dispatch as dispatch
    from dz_fastapi.services.one_c_outbox import enqueue_shipment_event

    customer = created_customers[0]
    customer.inn, customer.kpp = "7707083893", "770701001"
    customer.legal_name = "ООО Клиент"
    doc = await _posted_shipment(test_session, customer, created_autopart)
    event = await enqueue_shipment_event(test_session, doc.id)
    await dispatch.set_config(
        test_session, enabled=True, send_receipts=False, send_shipments=True,
        include_history=True, batch_size=1,
    )
    await test_session.commit()
    event_id, customer_id = event.id, customer.id

    transport = {"incoming_files": [], "pending_body": None, "last_confirmed_body": None,
                 "peer_confirmed_our_no": 0}
    sent = []

    async def company(_session):
        return {"short_name": "Мы", "full_name": "ООО Мы", "inn": "7701234567",
                "kpp": "770101001"}

    def send(objects, *, description):
        sent.append("".join(ET.tostring(obj, encoding="unicode") for obj in objects))
        return {"message_no": 20 + len(sent)}

    monkeypatch.setattr(dispatch, "get_exchange_status", lambda: transport)
    monkeypatch.setattr(dispatch, "_company", company)
    monkeypatch.setattr(dispatch, "send_body_message", send)

    first = await dispatch.dispatch_next(test_session)
    await test_session.commit()
    assert first["sent_event_ids"] == [event_id], first
    assert "Договор поставки 17" not in sent[0]

    # УНФ прочитала сообщение, но документ не провела: нет договора
    transport["peer_confirmed_our_no"] = 21
    stored = await test_session.get(OneCExchangeEvent, event_id, populate_existing=True)
    stored.ed_unf_received_at = now_moscow() - timedelta(seconds=1)
    stored.ed_unf_posted = False
    stored.ed_last_error = "УНФ вернула состояние, не соответствующее операции: не проведено"
    await test_session.commit()

    customer = await test_session.get(type(customer), customer_id)
    customer.one_c_contract_name = "Договор поставки 17"
    customer.one_c_contract_number = "17"
    customer.one_c_contract_date = date(2026, 2, 1)
    await test_session.commit()

    again = await dispatch.resend_unread_event(test_session, event_id, as_new_message=True)
    await test_session.commit()
    assert again["sent_event_ids"] == [event_id], again
    assert len(sent) == 2
    assert "Договор поставки 17" in sent[1]

    def document_refs(xml):
        return re.findall(r"<[^>]*Документ\.РеализацияТоваровУслуг.*?Ссылка>([^<]+)<", xml, re.S)

    assert document_refs(sent[0]) and document_refs(sent[0]) == document_refs(sent[1])
    events = (await test_session.execute(
        select(OneCExchangeEvent).where(OneCExchangeEvent.entity_id == doc.id)
    )).scalars().all()
    assert len(events) == 1
    assert events[0].ed_message_no == 22

    from dz_fastapi.services.one_c_document_map import event_stage

    assert event_stage(events[0])["stage"] == "sent"
    events[0].ed_transport_confirmed_at = now_moscow()
    assert event_stage(events[0])["stage"] == "read"
    assert event_stage(events[0])["posted"] is None
    events[0].ed_unf_received_at = now_moscow()
    events[0].ed_unf_posted = True
    assert event_stage(events[0])["stage"] == "posted"


@pytest.mark.asyncio
async def test_correction_and_return_are_tied_to_original_shipment_and_upd(
    async_client, test_session, created_customers, created_autopart, tmp_path,
):
    """Корректировка и возврат клиента ссылаются на исходную реализацию и её УПД,
    а цепочка реализации остаётся согласованной после обеих операций."""
    from dz_fastapi.models.diadoc import DiadocOutgoingDocument
    from dz_fastapi.models.inventory import ReturnDocumentStatus, ReturnFromCustomer
    from dz_fastapi.models.one_c import OneCExchangeEvent
    from dz_fastapi.models.shipment_correction import ShipmentCorrection
    from dz_fastapi.services.one_c_outbox import enqueue_shipment_event
    from dz_fastapi.services.one_c_shipment_chain import shipment_chain

    if await test_session.get(User, 1) is None:
        test_session.add(User(
            id=1, email="e2e-corr@example.com", password_hash="unused",
            role=UserRole.ADMIN, status=UserStatus.ACTIVE,
        ))
    customer = created_customers[0]
    doc = await _posted_shipment(test_session, customer, created_autopart, quantity=5)
    item_id = (await test_session.scalar(
        select(ShipmentDocumentItem.id).where(ShipmentDocumentItem.document_id == doc.id)
    ))
    upd = DiadocOutgoingDocument(
        environment="staging", from_box_id_guid="seller-box", to_box_id_guid="buyer-box",
        customer_id=customer.id, source_type="shipment_document", source_id=doc.id,
        type_named_id="UniversalTransferDocument", document_function="СЧФДОП",
        document_version="utd970_05_03_01", document_number=doc.doc_number,
        document_date=doc.doc_date.date(), file_name="upd.xml",
        local_file_path=str(tmp_path / "missing.xml"), is_draft=False,
        message_id="m-1", entity_id="e-1", status="sent",
    )
    test_session.add(upd)
    await enqueue_shipment_event(test_session, doc.id)
    await test_session.commit()
    doc_id, upd_id, customer_id = doc.id, upd.id, customer.id

    before = await shipment_chain(test_session, doc_id)
    assert before["upd"]["id"] == upd_id
    assert before["consistent"] is True

    # корректировка: часть товара уходит из реализации
    created = await async_client.post("/inventory/shipment-corrections", json={
        "shipment_id": doc_id, "doc_number": "UKD-E2E", "doc_date": date.today().isoformat(),
        "basis_number": "ACT-1", "basis_date": date.today().isoformat(),
        "basis_description": "Акт", "reason": "Меньше количество",
        "document_function": "КСЧФДИС",
        "items": [{"shipment_item_id": item_id, "quantity_after": 3, "price_after": "100.00"}],
    })
    assert created.status_code == 200, created.text
    posted = await async_client.post(
        f"/inventory/shipment-corrections/{created.json()['id']}/post"
    )
    assert posted.status_code == 200, posted.text
    correction = await test_session.get(ShipmentCorrection, created.json()["id"])
    assert correction.shipment_id == doc_id
    correction_event = await test_session.scalar(
        select(OneCExchangeEvent).where(OneCExchangeEvent.entity_type == "shipment_correction")
    )
    assert correction_event.payload["source_shipment_id"] == doc_id
    assert correction_event.payload["source_shipment_number"] == "E2E-1"
    assert correction_event.payload["items"][0]["quantity_before"] == 5

    # возврат клиента привязан к той же реализации и тому же УПД
    # (проверка разбора входящего УПД возврата — в тестах customer_return_ukd)
    draft = ReturnFromCustomer(
        customer_id=customer_id, doc_date=now_moscow(), status=ReturnDocumentStatus.CREATED,
        shipment_document_id=doc_id, source_diadoc_outgoing_document_id=upd_id,
    )
    test_session.add(draft)
    await test_session.commit()
    linked = await test_session.get(ReturnFromCustomer, draft.id)
    assert linked.shipment_document_id == doc_id
    assert linked.source_diadoc_outgoing_document_id == upd_id

    after = await shipment_chain(test_session, doc_id)
    assert after["upd"]["id"] == upd_id
    assert after["upd_count"] == 1
    assert after["consistent"] is True

from datetime import timedelta
from decimal import Decimal

import pytest
from sqlalchemy import event, select, update
from sqlalchemy.engine import Engine

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.autopart import StorageLocation
from dz_fastapi.models.inventory import (
    CrossDockingLabel,
    MarkingCodeStatus,
    ProductMarkingCode,
    ShipmentMarkingScan,
    StockByLocation,
    StockLot,
    StockMovement,
)
from dz_fastapi.models.partner import (
    CustomerOrder,
    CustomerOrderItem,
    CustomerPriceList,
    CustomerPriceListAutoPartAssociation,
    StockOrder,
    StockOrderItem,
    SupplierReceipt,
    SupplierReceiptItem,
)
from dz_fastapi.models.user import User, UserRole, UserStatus
from dz_fastapi.services.auth import get_password_hash


@pytest.mark.asyncio
async def test_assembly_partial_realizations_and_box_limits(
    async_client, test_session, created_customers, created_providers, created_autopart,
    created_storage,
):
    user = User(
        email="assembly-manager@example.com",
        password_hash=get_password_hash("secret123"),
        role=UserRole.MANAGER,
        status=UserStatus.ACTIVE,
    )
    test_session.add(user)
    await test_session.flush()
    orders = []
    stock_items = []
    for number, quantity in (("ORDER-A", 3), ("ORDER-B", 2)):
        order = CustomerOrder(
            customer_id=created_customers[0].id,
            status="PROCESSED",
            order_number=number,
        )
        test_session.add(order)
        await test_session.flush()
        item = CustomerOrderItem(
            order_id=order.id,
            oem=created_autopart.oem_number,
            brand="TEST",
            requested_qty=quantity,
            requested_price=Decimal("100.00"),
            ship_qty=quantity,
            status="OWN_STOCK",
            autopart_id=created_autopart.id,
        )
        test_session.add(item)
        stock_order = StockOrder(customer_id=created_customers[0].id)
        test_session.add(stock_order)
        await test_session.flush()
        stock_item = StockOrderItem(
            stock_order_id=stock_order.id,
            customer_order_item_id=item.id,
            autopart_id=created_autopart.id,
            quantity=quantity,
        )
        test_session.add(stock_item)
        await test_session.flush()
        orders.append(order)
        stock_items.append(stock_item)
    unrelated_order = CustomerOrder(
        customer_id=created_customers[1].id,
        status="PROCESSED",
    )
    test_session.add(unrelated_order)
    await test_session.flush()
    unrelated_item = CustomerOrderItem(
        order_id=unrelated_order.id,
        oem=created_autopart.oem_number,
        brand="TEST", requested_qty=2, ship_qty=2,
        status="SUPPLIER", autopart_id=created_autopart.id,
        supplier_id=created_providers[0].id,
    )
    receipt = SupplierReceipt(provider_id=created_providers[0].id,
                              posted_at=now_moscow())
    test_session.add_all([unrelated_item, receipt])
    await test_session.flush()
    receipt_item = SupplierReceiptItem(
        receipt_id=receipt.id,
        customer_order_item_id=unrelated_item.id,
        autopart_id=created_autopart.id,
        received_quantity=2,
    )
    test_session.add(receipt_item)
    await test_session.flush()
    linked_lot = StockLot(
        autopart_id=created_autopart.id,
        storage_location_id=created_storage.id,
        source_receipt_id=receipt.id,
        source_receipt_item_id=receipt_item.id,
        initial_quantity=2,
        remaining_quantity=2,
        received_at=now_moscow() - timedelta(days=1),
    )
    test_session.add(StockByLocation(
        autopart_id=created_autopart.id,
        storage_location_id=created_storage.id,
        quantity=9,
    ))
    test_session.add(linked_lot)
    test_session.add(StockLot(
        autopart_id=created_autopart.id,
        storage_location_id=created_storage.id,
        initial_quantity=7,
        remaining_quantity=7,
    ))
    await test_session.commit()

    login = await async_client.post(
        "/auth/login", json={"email": user.email, "password": "secret123"}
    )
    assert login.status_code == 200

    labels = await async_client.post(
        "/customer-orders/assembly/own-labels/print",
        json={"stock_item_ids": [row.id for row in stock_items]},
    )
    assert labels.status_code == 200, labels.text
    assert sorted(row["quantity"] for row in labels.json()) == [2, 3]
    assert {row["location"] for row in labels.json()} == {created_storage.name}
    pending = (await async_client.get("/customer-orders/assembly")).json()
    assert all(not row["counts"]["ready"] for row in pending)
    denied = await async_client.post(
        "/customer-orders/assembly/realizations",
        json={"order_ids": [row.id for row in orders]},
    )
    assert denied.status_code in (400, 409)
    url = "/customer-orders/assembly/own-labels/confirm"
    payload = {"label_ids": [row["id"] for row in labels.json()]}
    confirmed = await async_client.post(url, json=payload)
    assert confirmed.status_code == 200, confirmed.text
    assert confirmed.json()["quantity"] == 5
    assert (await async_client.post(url, json=payload)).json()["quantity"] == 0
    old_dispatch = await async_client.post(
        f"/customer-orders/stock/orders/{stock_items[0].stock_order_id}/dispatch"
    )
    assert old_dispatch.status_code == 400

    assembly = await async_client.get("/customer-orders/assembly")
    assert assembly.status_code == 200, assembly.text
    by_number = {row["number"]: row for row in assembly.json()}
    assert by_number["ORDER-A"]["counts"]["ready"] == 3
    assert by_number["ORDER-B"]["counts"]["ready"] == 2

    selection = {"order_ids": [row.id for row in orders]}
    url = "/customer-orders/assembly/realizations"
    customer = created_customers[0]
    customer.postal_address = "Москва, Складская, 2"
    customer.one_c_contract_name = "Основной"
    orders[1].external_source = "PARTS_SOFT"
    orders[1].external_payload = {"delivery_address": {"city": "Москва", "house": "7"}}
    await test_session.commit()

    preview = await async_client.post(f"{url}/preview", json=selection)
    assert preview.status_code == 200, preview.text
    assert "ORDER-B" in preview.json()["conflicts"][0]
    assert (await async_client.post(url, json=selection)).status_code == 409

    orders[1].external_payload = {
        "delivery_address": {"city": "Москва", "street": "Складская", "house": "2"}
    }
    await test_session.commit()
    preview = (await async_client.post(f"{url}/preview", json=selection)).json()
    assert preview["ready_total"] == 5
    assert preview["conflicts"] == []
    assert preview["requisites"]["contract"]["name"] == "Основной"

    customer.one_c_contract_name = "Договор изменён"
    await test_session.commit()
    stale = await async_client.post(
        url, json={**selection, "preview_token": preview["preview_token"]}
    )
    assert stale.status_code == 409, stale.text
    assert "предпросмотр" in stale.json()["detail"]

    preview = (await async_client.post(f"{url}/preview", json=selection)).json()
    created = await async_client.post(
        url, json={**selection, "preview_token": preview["preview_token"]}
    )
    assert created.status_code == 201, created.text
    shipment_id = created.json()["id"]
    shipment = await async_client.get(f"/inventory/shipments/{shipment_id}/")
    assert shipment.status_code == 200, shipment.text
    assert shipment.json()["assembly_managed"] is True
    assert shipment.json()["customer_order_id"] is None
    assert len(shipment.json()["items"]) == 2
    assert {item["customer_order_item_id"] for item in shipment.json()["items"]} == {
        item.customer_order_item_id for item in stock_items
    }
    for kind, marker in (
        ("upd", "Универсальный передаточный документ"),
        ("packing_list", "Упаковочный лист"),
        ("transport_waybill", "ТРАНСПОРТНАЯ НАКЛАДНАЯ"),
    ):
        printed_doc = await async_client.get(
            f"/inventory/shipments/{shipment_id}/print/{kind}"
        )
        assert printed_doc.status_code == 200, printed_doc.text
        assert marker in printed_doc.text
        assert created.json()["doc_number"] in printed_doc.text
    upd_text = (await async_client.get(
        f"/inventory/shipments/{shipment_id}/print/upd", params={"status": 2}
    )).text
    assert "23 января 2026 г. № 26" in upd_text and "(5б)" in upd_text
    assert (await async_client.get(
        f"/inventory/shipments/{shipment_id}/print/unknown"
    )).status_code == 404
    kinds = await async_client.get("/inventory/print-documents/kinds")
    assert [row["kind"] for row in kinds.json()] == [
        "upd", "packing_list", "transport_waybill",
    ]
    statements = []

    def capture(conn, cursor, statement, *args):
        statements.append(statement.lower())

    event.listen(Engine, "before_cursor_execute", capture)
    try:
        listed = await async_client.get(
            "/inventory/shipments/",
            params={"doc_number": created.json()["doc_number"]},
        )
    finally:
        event.remove(Engine, "before_cursor_execute", capture)
    assert listed.status_code == 200, listed.text
    # список не должен тянуть запчасти и их дерево (раздувало память до OOM)
    assert not any(
        "autopart_storage_association" in text
        or "autopart_category_association" in text
        or "join autopart" in text
        or "from autopart" in text
        for text in statements
    ), [t.replace(chr(10), ' ')[:200] for t in statements]
    assert listed.headers["x-total-count"] == "1"
    assert listed.json()[0]["customer_order_ids"] == sorted(row.id for row in orders)
    second_order_list = await async_client.get(
        "/inventory/shipments/", params={"customer_order_id": orders[1].id}
    )
    assert shipment_id in [row["id"] for row in second_order_list.json()]
    first = next(row for row in shipment.json()["items"]
                 if row["source_customer_order_id"] == orders[0].id)
    second = next(row for row in shipment.json()["items"]
                  if row["source_customer_order_id"] == orders[1].id)
    edited = await async_client.patch(
        f"/inventory/shipments/{shipment_id}/items/{first['id']}/",
        json={"quantity": 1},
    )
    assert edited.status_code == 200, edited.text

    next_draft = await async_client.post(
        "/customer-orders/assembly/realizations",
        json={"order_ids": [orders[0].id]},
    )
    assert next_draft.status_code == 201, next_draft.text
    first_page = await async_client.get(
        "/inventory/shipments/", params={"offset": 0, "limit": 1}
    )
    second_page = await async_client.get(
        "/inventory/shipments/", params={"offset": 1, "limit": 1}
    )
    assert first_page.headers["x-total-count"] == "2"
    assert second_page.headers["x-total-count"] == "2"
    assert {first_page.json()[0]["id"], second_page.json()[0]["id"]} == {
        shipment_id, next_draft.json()["id"],
    }
    next_doc = await async_client.get(
        f"/inventory/shipments/{next_draft.json()['id']}/"
    )
    assert next_doc.json()["items"][0]["quantity"] == 2
    too_many = await async_client.patch(
        f"/inventory/shipments/{next_draft.json()['id']}/items/"
        f"{next_doc.json()['items'][0]['id']}/",
        json={"quantity": 3},
    )
    assert too_many.status_code == 409

    box = await async_client.post(
        f"/customer-orders/assembly/realizations/{shipment_id}/boxes"
    )
    assert box.status_code == 201, box.text
    scan_url = (f"/customer-orders/assembly/realizations/{shipment_id}"
                f"/boxes/{box.json()['id']}/scan")
    unknown = await async_client.post(scan_url, json={"code": "NO-SUCH-CODE"})
    assert unknown.status_code == 404, unknown.text
    assert created_autopart.barcode
    scanned = await async_client.post(
        scan_url, json={"code": created_autopart.barcode})
    assert scanned.status_code == 200, scanned.text
    assert scanned.json()["added"] == 1
    assert created_autopart.oem_number in scanned.json()["title"]
    assert scanned.json()["box"]["items"][0]["quantity"] == 1
    contents = await async_client.put(
        f"/customer-orders/assembly/realizations/{shipment_id}/boxes/{box.json()['id']}",
        json={"items": [
            {"shipment_item_id": first["id"], "quantity": 1},
            {"shipment_item_id": second["id"], "quantity": 2},
        ]},
    )
    assert contents.status_code == 200, contents.text

    boxes_url = f"/customer-orders/assembly/realizations/{shipment_id}/boxes"
    other_box = await async_client.post(boxes_url)
    assert other_box.status_code == 201, other_box.text
    other_id = other_box.json()["id"]

    # Код маркировки из нашего учёта закрепляется за отгрузкой; позиция уже
    # разложена, поэтому штука в коробку не добавляется.
    if await test_session.get(User, 1) is None:
        test_session.add(User(
            id=1, name="Test Admin", email="test-admin@example.com",
            password_hash="unused", role=UserRole.ADMIN,
            status=UserStatus.ACTIVE,
        ))
    kiz = "010460000000001721BOXSCAN000001"
    missing_mark = await async_client.post(scan_url, json={"code": kiz})
    assert missing_mark.status_code == 409, missing_mark.text
    test_session.add(ProductMarkingCode(
        code=kiz, status=MarkingCodeStatus.IN_STOCK,
        autopart_id=created_autopart.id,
    ))
    await test_session.commit()
    wrong_box = await async_client.post(f"{boxes_url}/{other_id}/scan", json={"code": kiz})
    assert wrong_box.status_code == 409, wrong_box.text
    marked = await async_client.post(scan_url, json={"code": kiz})
    assert marked.status_code == 200, marked.text
    assert marked.json()["marking_code"] is True
    assert marked.json()["added"] == 0
    repeated = await async_client.post(scan_url, json={"code": kiz})
    assert repeated.status_code == 409
    transfer_url = f"{boxes_url}/{box.json()['id']}/transfer"
    move = {"destination_box_id": other_id, "shipment_item_id": second["id"], "quantity": 1}
    overdraw = await async_client.post(transfer_url, json={**move, "quantity": 3})
    assert overdraw.status_code == 409, overdraw.text
    moved = await async_client.post(transfer_url, json=move)
    assert moved.status_code == 204, moved.text
    packed = (await async_client.get(boxes_url)).json()
    assert [sum(row["quantity"] for row in carton["items"]) for carton in packed] == [2, 1]
    duplicate_other = await async_client.post(f"{boxes_url}/{other_id}/scan", json={"code": kiz})
    assert duplicate_other.status_code == 409, duplicate_other.text
    packing_list = await async_client.get(f"/inventory/shipments/{shipment_id}/print/packing_list")
    assert packing_list.status_code == 200
    assert 'Грузовое место 1</td><td class="num">2</td>' in packing_list.text
    assert 'Грузовое место 2</td><td class="num">1</td>' in packing_list.text

    saved = (await test_session.execute(
        select(ShipmentMarkingScan.code).where(
            ShipmentMarkingScan.shipment_document_id == shipment_id)
    )).scalars().all()
    assert saved == [kiz]
    scan_id = await test_session.scalar(select(ShipmentMarkingScan.id).where(
        ShipmentMarkingScan.shipment_document_id == shipment_id
    ))
    removed = await async_client.delete(
        f"/inventory/shipments/{shipment_id}/marking-scan/{scan_id}"
    )
    assert removed.status_code == 200, removed.text
    rescanned = await async_client.post(scan_url, json={"code": kiz})
    assert rescanned.status_code == 200, rescanned.text
    assert rescanned.json()["added"] == 0

    blocked_reduce = await async_client.patch(
        f"/inventory/shipments/{shipment_id}/items/{second['id']}/",
        json={"quantity": 1},
    )
    assert blocked_reduce.status_code == 409
    sealed = await async_client.post(
        f"/customer-orders/assembly/realizations/{shipment_id}/boxes/{box.json()['id']}/seal"
    )
    assert sealed.status_code == 200, sealed.text
    post_url = f"/inventory/shipments/{shipment_id}/post/"
    still_open = await async_client.post(post_url)
    assert still_open.status_code == 400
    assert (await async_client.post(transfer_url, json=move)).status_code == 409
    assert (await async_client.post(f"{boxes_url}/{other_id}/seal")).status_code == 200
    posted = await async_client.post(
        f"/inventory/shipments/{shipment_id}/post/"
    )
    assert posted.status_code == 200, posted.text
    repeated_post = await async_client.post(post_url)
    assert repeated_post.status_code == 400
    movements = (await test_session.scalars(
        select(StockMovement.quantity).where(
            StockMovement.reference_id == shipment_id,
            StockMovement.reference_type == "shipment_document",
        )
    )).all()
    assert sum(movements) == -3
    await test_session.refresh(linked_lot)
    assert linked_lot.remaining_quantity == 2
    after_post = await async_client.get("/customer-orders/assembly")
    by_number = {row["number"]: row for row in after_post.json()}
    assert by_number["ORDER-A"]["counts"]["ready"] == 0
    assert by_number["ORDER-B"]["counts"]["ready"] == 0
    cancelled = await async_client.post(
        f"/inventory/shipments/{shipment_id}/unpost/"
    )
    assert cancelled.status_code == 200, cancelled.text
    after_cancel = await async_client.get("/customer-orders/assembly")
    by_number = {row["number"]: row for row in after_cancel.json()}
    assert by_number["ORDER-A"]["counts"]["ready"] == 1
    assert by_number["ORDER-B"]["counts"]["ready"] == 2


@pytest.mark.asyncio
async def test_cross_docking_requires_posted_receipt_and_printed_label(
    async_client, test_session, created_customers, created_providers,
    created_autopart, created_storage,
):
    user = User(
        email="assembly-cross@example.com",
        password_hash=get_password_hash("secret123"),
        role=UserRole.MANAGER,
        status=UserStatus.ACTIVE,
    )
    test_session.add(user)
    order = CustomerOrder(
        customer_id=created_customers[0].id,
        status="PROCESSED",
        order_number="CROSS-A",
    )
    test_session.add(order)
    await test_session.flush()
    item = CustomerOrderItem(
        order_id=order.id,
        oem=created_autopart.oem_number,
        brand="TEST",
        requested_qty=3,
        requested_price=Decimal("150.00"),
        ship_qty=3,
        status="SUPPLIER",
        autopart_id=created_autopart.id,
        supplier_id=created_providers[0].id,
    )
    receipt = SupplierReceipt(provider_id=created_providers[0].id,
                              posted_at=now_moscow())
    test_session.add_all([item, receipt])
    await test_session.flush()
    receipt_item = SupplierReceiptItem(
        receipt_id=receipt.id,
        customer_order_item_id=item.id,
        autopart_id=created_autopart.id,
        received_quantity=2,
    )
    test_session.add(receipt_item)
    await test_session.flush()
    first_lot = StockLot(
        autopart_id=created_autopart.id,
        storage_location_id=created_storage.id,
        source_receipt_id=receipt.id,
        source_receipt_item_id=receipt_item.id,
        initial_quantity=1,
        remaining_quantity=1,
    )
    second_lot = StockLot(
        autopart_id=created_autopart.id,
        storage_location_id=created_storage.id,
        source_receipt_id=receipt.id,
        source_receipt_item_id=receipt_item.id,
        initial_quantity=1,
        remaining_quantity=1,
    )
    test_session.add_all([first_lot, second_lot])
    await test_session.commit()
    login = await async_client.post(
        "/auth/login", json={"email": user.email, "password": "secret123"}
    )
    assert login.status_code == 200

    before = await async_client.get("/customer-orders/assembly")
    row = next(row for row in before.json() if row["number"] == "CROSS-A")
    assert row["counts"]["received"] == 2
    assert row["counts"]["ready"] == 0

    label = CrossDockingLabel(
        supplier_receipt_item_id=receipt_item.id,
        customer_order_item_id=item.id,
        quantity=2,
        requested_brand=item.brand,
        requested_oem=item.oem,
        barcode="TEST-CROSS-1",
        print_count=1,
    )
    test_session.add(label)
    await test_session.commit()
    after = await async_client.get("/customer-orders/assembly")
    row = next(row for row in after.json() if row["number"] == "CROSS-A")
    assert row["counts"]["cross_labeled"] == 2
    assert row["counts"]["ready"] == 2

    created = await async_client.post(
        "/customer-orders/assembly/realizations",
        json={"order_ids": [order.id]},
    )
    assert created.status_code == 201, created.text
    shipment = await async_client.get(
        f"/inventory/shipments/{created.json()['id']}/"
    )
    assert len(shipment.json()["items"]) == 2
    assert {row["cross_docking_label_id"] for row in shipment.json()["items"]} == {label.id}
    assert {row["preferred_lot_id"] for row in shipment.json()["items"]} == {
        first_lot.id, second_lot.id,
    }


@pytest.mark.asyncio
async def test_own_label_uses_first_sufficient_location_and_reprint_does_not_pick_again(
    async_client, test_session, created_customers, created_autopart,
    created_storage,
):
    user = User(
        email="assembly-location@example.com",
        password_hash=get_password_hash("secret123"),
        role=UserRole.MANAGER,
        status=UserStatus.ACTIVE,
    )
    order = CustomerOrder(customer_id=created_customers[0].id,
                          status="PROCESSED")
    test_session.add_all([user, order])
    await test_session.flush()
    item = CustomerOrderItem(
        order_id=order.id, oem=created_autopart.oem_number,
        brand="TEST", requested_qty=3, ship_qty=3,
        status="OWN_STOCK", autopart_id=created_autopart.id,
    )
    stock_order = StockOrder(customer_id=created_customers[0].id)
    second_location = StorageLocation(name="BB 1")
    test_session.add_all([item, stock_order, second_location])
    await test_session.flush()
    stock_item = StockOrderItem(
        stock_order_id=stock_order.id,
        customer_order_item_id=item.id,
        autopart_id=created_autopart.id,
        quantity=3,
    )
    test_session.add_all([
        stock_item,
        StockByLocation(autopart_id=created_autopart.id,
                        storage_location_id=created_storage.id, quantity=1),
        StockByLocation(autopart_id=created_autopart.id,
                        storage_location_id=second_location.id, quantity=3),
    ])
    await test_session.commit()
    login = await async_client.post(
        "/auth/login", json={"email": user.email, "password": "secret123"}
    )
    assert login.status_code == 200

    printed = await async_client.post(
        "/customer-orders/assembly/own-labels/print",
        json={"stock_item_ids": [stock_item.id]},
    )
    assert printed.status_code == 200, printed.text
    assert len(printed.json()) == 1
    assert printed.json()[0]["location"] == "BB 1"
    label_id = printed.json()[0]["id"]
    repeated = await async_client.post(
        f"/customer-orders/assembly/own-labels/{label_id}/reprint"
    )
    assert repeated.status_code == 200, repeated.text
    assert repeated.json()["print_count"] == 2
    assembly = await async_client.get("/customer-orders/assembly")
    assert assembly.json()[0]["counts"]["own_labeled"] == 3

    cancelled = await async_client.post(
        f"/customer-orders/assembly/own-labels/{label_id}/cancel"
    )
    assert cancelled.status_code == 200, cancelled.text
    invalid = await async_client.post(
        "/customer-orders/assembly/own-labels/confirm", json={"label_ids": [label_id]},
    )
    assert invalid.status_code == 409
    after_cancel = await async_client.get("/customer-orders/assembly")
    assert after_cancel.json()[0]["counts"]["own_labeled"] == 0
    await test_session.execute(
        update(StockByLocation)
        .where(StockByLocation.storage_location_id == second_location.id)
        .values(quantity=2)
    )
    await test_session.commit()
    split = await async_client.post(
        "/customer-orders/assembly/own-labels/print",
        json={"stock_item_ids": [stock_item.id]},
    )
    assert split.status_code == 200, split.text
    assert [(row["location"], row["quantity"]) for row in split.json()] == [
        (created_storage.name, 1), (second_location.name, 2),
    ]
    for row in split.json():
        response = await async_client.post(
            f"/customer-orders/assembly/own-labels/{row['id']}/cancel"
        )
        assert response.status_code == 200
    first_location = await async_client.post(
        "/customer-orders/assembly/own-labels/print",
        json={"stock_item_ids": [stock_item.id],
              "storage_location_id": created_storage.id},
    )
    assert first_location.status_code == 200, first_location.text
    assert [(row["location"], row["quantity"]) for row in first_location.json()] == [
        (created_storage.name, 1),
    ]
    second_location_print = await async_client.post(
        "/customer-orders/assembly/own-labels/print",
        json={"stock_item_ids": [stock_item.id],
              "storage_location_id": second_location.id},
    )
    assert second_location_print.status_code == 200, second_location_print.text
    assert [(row["location"], row["quantity"]) for row in second_location_print.json()] == [
        (second_location.name, 2),
    ]


@pytest.mark.asyncio
async def test_label_uses_custom_label_name_when_set(
    async_client, test_session, created_customers, created_autopart,
    created_storage,
):
    customer = created_customers[0]
    user = User(
        email="assembly-labelname@example.com",
        password_hash=get_password_hash("secret123"),
        role=UserRole.MANAGER,
        status=UserStatus.ACTIVE,
    )
    order = CustomerOrder(customer_id=customer.id, status="PROCESSED")
    test_session.add_all([user, order])
    await test_session.flush()
    item = CustomerOrderItem(
        order_id=order.id, oem=created_autopart.oem_number, brand="TEST",
        requested_qty=1, ship_qty=1, status="OWN_STOCK",
        autopart_id=created_autopart.id,
    )
    stock_order = StockOrder(customer_id=customer.id)
    test_session.add_all([item, stock_order])
    await test_session.flush()
    stock_item = StockOrderItem(
        stock_order_id=stock_order.id, customer_order_item_id=item.id,
        autopart_id=created_autopart.id, quantity=1,
    )
    test_session.add_all([
        stock_item,
        StockByLocation(autopart_id=created_autopart.id,
                        storage_location_id=created_storage.id, quantity=1),
    ])
    await test_session.commit()
    login = await async_client.post(
        "/auth/login", json={"email": user.email, "password": "secret123"}
    )
    assert login.status_code == 200

    printed = await async_client.post(
        "/customer-orders/assembly/own-labels/print",
        json={"stock_item_ids": [stock_item.id]},
    )
    assert printed.status_code == 200, printed.text
    label = printed.json()[0]
    default_name = label["customer_name"]
    assert default_name

    saved = await async_client.patch(
        f"/customers/{customer.id}/", json={"name": customer.name, "label_name": "  Мотор  "}
    )
    assert saved.status_code == 200, saved.text
    assert saved.json()["label_name"] == "Мотор"
    listed = (await async_client.get("/customer-orders/assembly")).json()[0]
    assert listed["customer_label_name"] == "Мотор"
    assert listed["items"][0]["supplier_names"] == []  # позиция со своего склада
    assert listed["customer_name"] != "Мотор"

    cleared = await async_client.patch(
        f"/customers/{customer.id}/", json={"name": customer.name, "label_name": ""}
    )
    assert cleared.json()["label_name"] is None
    listed = (await async_client.get("/customer-orders/assembly")).json()[0]
    assert listed["customer_label_name"] == default_name


@pytest.mark.asyncio
async def test_saving_customer_does_not_load_price_list_rows(
    async_client, test_session, created_customers, created_autopart,
):
    customer = created_customers[0]
    pricelist = CustomerPriceList(customer_id=customer.id)
    test_session.add(pricelist)
    await test_session.flush()
    test_session.add(CustomerPriceListAutoPartAssociation(
        customerpricelist_id=pricelist.id, autopart_id=created_autopart.id,
        quantity=1, price=Decimal("10.00"),
    ))
    await test_session.commit()

    statements = []

    def capture(conn, cursor, statement, *args):
        statements.append(" ".join(statement.lower().split()))

    event.listen(Engine, "before_cursor_execute", capture)
    try:
        saved = await async_client.patch(
            f"/customers/{customer.id}/",
            json={"name": customer.name, "label_name": "Мотор"},
        )
    finally:
        event.remove(Engine, "before_cursor_execute", capture)
    assert saved.status_code == 200, saved.text
    # Позиции ежедневных прайсов (сотни тысяч строк) при сохранении карточки
    # читать нельзя: это вешало сохранение до таймаута.
    heavy = [
        text for text in statements
        if "from customerpricelistautopartassociation" in text
        and "count(" not in text
    ]
    assert not heavy, heavy[:1]


@pytest.mark.asyncio
@pytest.mark.parametrize("parallel", [True, False])
async def test_own_pick_competing_for_last_units(
    test_session, test_engine, created_customers, created_autopart, created_storage, parallel,
):
    import asyncio

    from sqlalchemy.ext.asyncio import AsyncSession

    from dz_fastapi.models.inventory import ReserveStatus, StockReserve
    from dz_fastapi.services.customer_assembly import confirm_own_pick, print_own_labels

    user = User(email="quickpick@example.com", password_hash="unused",
                role=UserRole.MANAGER, status=UserStatus.ACTIVE)
    test_session.add_all([user, StockByLocation(
        autopart_id=created_autopart.id, storage_location_id=created_storage.id, quantity=3,
    )])
    rows = []
    for age in [0, 1]:
        order = CustomerOrder(
            customer_id=created_customers[0].id, status="PROCESSED",
            order_number=f"PICK-{age}", received_at=now_moscow() - timedelta(hours=age),
        )
        stock = StockOrder(customer_id=order.customer_id)
        test_session.add_all([stock, order])
        await test_session.flush()
        item = CustomerOrderItem(
            order_id=order.id, oem="X", brand="B", requested_qty=3, ship_qty=3,
            status="OWN_STOCK", autopart_id=created_autopart.id,
        )
        test_session.add(item)
        await test_session.flush()
        row = StockOrderItem(
            stock_order_id=stock.id, customer_order_item_id=item.id,
            autopart_id=created_autopart.id, quantity=3,
        )
        test_session.add(row)
        await test_session.flush()
        rows.append(row.id)
    await test_session.commit()

    async def issue(ids):
        async with AsyncSession(test_engine) as db:
            result = await print_own_labels(db, ids, user.id)
            await db.commit()
            return result

    if parallel:
        left, right = await asyncio.gather(issue(rows[:1]), issue(rows[1:]))
        labels = left + right
    else:
        labels = await issue(rows)
        assert labels[0]["order_number"] == "PICK-1"
    assert [label["quantity"] for label in labels] == [3]
    assert not await issue(rows)
    reserved = await test_session.scalars(select(StockReserve.quantity).where(
        StockReserve.status == ReserveStatus.ACTIVE,
        StockReserve.autopart_id == created_autopart.id,
    ))
    assert list(reserved) == [3]

    async def pick():
        async with AsyncSession(test_engine) as db:
            count, _ = await confirm_own_pick(db, [labels[0]["id"]], user.id)
            await db.commit()
            return count

    assert sorted(await asyncio.gather(pick(), pick())) == [0, 3]

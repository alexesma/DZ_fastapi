from datetime import date, datetime, timedelta
from decimal import Decimal
from unittest.mock import ANY, AsyncMock

import pytest
from sqlalchemy import select

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.autopart import StorageLocation
from dz_fastapi.models.inventory import (
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentItemLotAllocation,
    ShipmentDocumentStatus,
    StockByLocation,
    StockLot,
    StockMovement,
    Warehouse,
)
from dz_fastapi.models.partner import (
    ORDER_TRACKING_SOURCE,
    SUPPLIER_ORDER_STATUS,
    TYPE_ORDER_ITEM_STATUS,
    TYPE_STATUS_ORDER,
    CustomerOrder,
    CustomerOrderConfig,
    CustomerOrderItem,
    CustomerPriceListConfig,
    Order,
    OrderItem,
    PriceList,
    PriceListAutoPartAssociation,
    StockOrder,
    StockOrderItem,
    SupplierOrder,
    SupplierOrderItem,
    SupplierReceiptItem,
    SupplierResponseConfig,
)
from dz_fastapi.models.user import User, UserRole, UserStatus
from dz_fastapi.services.auth import get_password_hash
from dz_fastapi.services.supplier_order_state import set_supplier_item_decision


async def _create_user(session, email: str, role: UserRole):
    user = User(
        email=email,
        password_hash=get_password_hash("secret123"),
        role=role,
        status=UserStatus.ACTIVE,
    )
    session.add(user)
    await session.commit()
    await session.refresh(user)
    return user


async def _login(async_client, email: str):
    response = await async_client.post(
        "/auth/login",
        json={"email": email, "password": "secret123"},
    )
    assert response.status_code == 200


@pytest.mark.asyncio
async def test_admin_force_price_override_endpoint(
    async_client,
    test_session,
    created_customers,
    created_providers,
    monkeypatch,
):
    config = CustomerOrderConfig(
        customer_id=created_customers[0].id,
        order_email="buyer@example.com",
        oem_col=0,
        brand_col=1,
        qty_col=2,
    )
    test_session.add(config)
    await test_session.flush()
    order = CustomerOrder(
        customer_id=created_customers[0].id,
        order_config_id=config.id,
        status="PROCESSED",
    )
    test_session.add(order)
    await test_session.flush()
    item = CustomerOrderItem(
        order=order,
        oem="ABC1",
        brand="HAVAL",
        requested_qty=1,
        requested_price=Decimal("100.00"),
        ship_qty=1,
        reject_qty=0,
        status="SUPPLIER",
        supplier_id=created_providers[0].id,
        matched_price=Decimal("90.00"),
    )
    test_session.add(item)
    await test_session.commit()
    preview = {
        "item_id": item.id,
        "provider_id": created_providers[0].id,
        "provider_name": created_providers[0].name,
        "provider_config_id": None,
        "requested_qty": 1,
        "available_qty": 10,
        "accepted_qty": 1,
        "remaining_reject_qty": 0,
        "supplier_price": Decimal("90.00"),
        "offer_price": Decimal("110.00"),
        "customer_price": Decimal("100.00"),
        "price_diff_pct": 9.09,
        "actual_markup_pct": 11.11,
        "actual_margin_pct": 10.0,
        "planned_markup_pct": 22.22,
        "price_warning_pct": 5.0,
    }
    force = AsyncMock(return_value=(item, 321, preview))
    monkeypatch.setattr(
        "dz_fastapi.api.customer_order.force_accept_customer_order_price",
        force,
    )
    monkeypatch.setattr(
        "dz_fastapi.api.customer_order.check_customer_credit_policy",
        AsyncMock(return_value=None),
    )

    response = await async_client.post(
        f"/customer-orders/items/{item.id}/force-price-override"
    )

    assert response.status_code == 200, response.text
    assert response.json()["supplier_order_id"] == 321
    assert response.json()["preview"]["accepted_qty"] == 1
    force.assert_awaited_once_with(
        ANY,
        item.id,
        approved_by_user_id=1,
    )


@pytest.mark.asyncio
@pytest.mark.no_auth_override
async def test_manager_cannot_force_price_override(async_client, test_session):
    await _create_user(test_session, "price-manager@example.com", UserRole.MANAGER)
    await _login(async_client, "price-manager@example.com")

    response = await async_client.post(
        "/customer-orders/items/999/force-price-override"
    )

    assert response.status_code == 403
    assert response.json()["detail"] == "Admin access required"


@pytest.mark.asyncio
async def test_customer_order_config_crud(async_client, test_session, created_customers):
    await _create_user(test_session, "manager@example.com", UserRole.MANAGER)
    await _login(async_client, "manager@example.com")

    customer = created_customers[0]
    payload = {
        "customer_id": customer.id,
        "order_email": "orders@client.com",
        "oem_col": 1,
        "brand_col": 2,
        "qty_col": 3,
        "price_tolerance_pct": 2,
        "price_warning_pct": 5,
    }

    response = await async_client.post("/customer-orders/config", json=payload)
    assert response.status_code == 201
    config = response.json()
    assert config["customer_id"] == customer.id
    assert config["oem_col"] == 1
    assert config["brand_col"] == 2
    assert config["qty_col"] == 3

    response = await async_client.get(f"/customer-orders/config/{customer.id}")
    assert response.status_code == 200

    response = await async_client.put(
        f"/customer-orders/config/{customer.id}",
        json={"order_subject_pattern": "test"},
    )
    assert response.status_code == 200
    assert response.json()["order_subject_pattern"] == "test"


@pytest.mark.asyncio
async def test_customer_order_config_accepts_shared_pricelist_reference(
    async_client,
    test_session,
    created_customers,
):
    await _create_user(test_session, "shared-price@example.com", UserRole.MANAGER)
    await _login(async_client, "shared-price@example.com")
    legal_entity = created_customers[0]
    price_owner = created_customers[1]
    local_config = CustomerPriceListConfig(
        customer_id=legal_entity.id,
        name="Local parser",
    )
    shared_config = CustomerPriceListConfig(
        customer_id=price_owner.id,
        name="Motor shared price",
    )
    test_session.add_all([local_config, shared_config])
    await test_session.commit()

    response = await async_client.post(
        "/customer-orders/configs",
        json={
            "customer_id": legal_entity.id,
            "pricelist_config_id": local_config.id,
            "reference_pricelist_config_id": shared_config.id,
            "order_email": "entity@example.com",
            "oem_col": 1,
            "brand_col": 2,
            "qty_col": 3,
        },
    )

    assert response.status_code == 201
    payload = response.json()
    assert payload["reference_pricelist_config_id"] == shared_config.id
    assert payload["reference_pricelist_config_name"] == "Motor shared price"
    assert payload["reference_pricelist_customer_id"] == price_owner.id
    assert payload["reference_pricelist_customer_name"] == price_owner.name
    stored = await test_session.scalar(
        select(CustomerOrderConfig).where(CustomerOrderConfig.id == payload["id"])
    )
    assert stored.customer_id == legal_entity.id


def _shift_to_previous_month(value: datetime) -> datetime:
    year = value.year
    month = value.month - 1
    if month == 0:
        month = 12
        year -= 1
    return value.replace(year=year, month=month)


@pytest.mark.asyncio
async def test_customer_order_item_stats_monthly_breakdown(
    async_client, test_session, created_customers
):
    await _create_user(test_session, "stats@example.com", UserRole.MANAGER)
    await _login(async_client, "stats@example.com")

    customer = created_customers[0]
    other_customer = created_customers[1]
    now = now_moscow().replace(day=15, hour=10, minute=0, second=0)
    previous_month = _shift_to_previous_month(now)

    order_one = CustomerOrder(
        customer_id=customer.id,
        status="SENT",
        received_at=now,
    )
    order_two = CustomerOrder(
        customer_id=customer.id,
        status="SENT",
        received_at=previous_month,
    )
    order_three = CustomerOrder(
        customer_id=other_customer.id,
        status="SENT",
        received_at=previous_month,
    )
    test_session.add_all([order_one, order_two, order_three])
    await test_session.flush()

    test_session.add_all(
        [
            CustomerOrderItem(
                order_id=order_one.id,
                oem="SH0113TM3",
                brand="MAZDA",
                requested_qty=2,
                requested_price=Decimal("2325.00"),
                ship_qty=2,
                status="SUPPLIER",
            ),
            CustomerOrderItem(
                order_id=order_two.id,
                oem="SH01-13TM3",
                brand="MAZDA",
                requested_qty=1,
                requested_price=Decimal("2100.00"),
                ship_qty=0,
                reject_qty=1,
                status="REJECTED",
            ),
            CustomerOrderItem(
                order_id=order_three.id,
                oem="SH0113TM3",
                brand="MAZDA",
                requested_qty=4,
                requested_price=Decimal("2200.00"),
                ship_qty=4,
                status="SUPPLIER",
            ),
        ]
    )
    await test_session.commit()

    response = await async_client.get(
        "/customer-orders/item-stats",
        params={
            "kind": "oem",
            "value": "SH0113TM3",
            "customer_id": customer.id,
            "months": 3,
        },
    )
    assert response.status_code == 200, response.text
    payload = response.json()

    assert payload["kind"] == "oem"
    assert payload["value"] == "SH0113TM3"
    assert payload["current_customer_id"] == customer.id
    assert payload["current_customer_summary"]["orders_count"] == 2
    assert payload["current_customer_summary"]["rows_count"] == 2
    assert payload["current_customer_summary"]["total_requested_qty"] == 3
    assert payload["all_customers_summary"]["orders_count"] == 3
    assert payload["all_customers_summary"]["total_requested_qty"] == 7
    assert len(payload["current_customer_monthly"]) == 3
    assert len(payload["all_customers_monthly"]) == 3
    assert payload["current_customer_recent"][0]["requested_price"] == "2325.00"
    assert payload["all_customers_recent"][0]["customer_id"] == customer.id

    monthly_all = {row["month"]: row for row in payload["all_customers_monthly"]}
    assert monthly_all[date(now.year, now.month, 1).isoformat()]["orders_count"] == 1
    assert (
        monthly_all[date(previous_month.year, previous_month.month, 1).isoformat()]["orders_count"]
        == 2
    )


@pytest.mark.asyncio
async def test_customer_order_summary_includes_partial_reject_qty(
    async_client, test_session, created_customers
):
    await _create_user(test_session, "summary@example.com", UserRole.MANAGER)
    await _login(async_client, "summary@example.com")

    customer = created_customers[0]
    order = CustomerOrder(
        customer_id=customer.id,
        status="PROCESSED",
        received_at=now_moscow(),
    )
    test_session.add(order)
    await test_session.flush()

    test_session.add(
        CustomerOrderItem(
            order_id=order.id,
            oem="16626AD200",
            brand="NISSAN",
            requested_qty=16,
            requested_price=Decimal("100.00"),
            ship_qty=10,
            reject_qty=6,
            status="OWN_STOCK",
        )
    )
    await test_session.commit()

    response = await async_client.get(
        "/customer-orders/summary",
        params={"customer_id": customer.id},
    )
    assert response.status_code == 200, response.text
    rows = response.json()
    row = next((item for item in rows if item["id"] == order.id), None)
    assert row is not None
    assert row["stock_sum"] == pytest.approx(1000.0)
    assert row["rejected_sum"] == pytest.approx(600.0)
    assert row["total_sum"] == pytest.approx(1600.0)
    assert row["rejected_pct"] == pytest.approx(37.5)


@pytest.mark.asyncio
@pytest.mark.parametrize("price", [Decimal("6092.00"), None])
async def test_new_emex_order_summary_shows_requested_quantity_and_amount(
    async_client, test_session, created_customers, price
):
    await _create_user(test_session, "emex-summary@example.com", UserRole.MANAGER)
    await _login(async_client, "emex-summary@example.com")
    customer = created_customers[0]
    order = CustomerOrder(
        customer_id=customer.id,
        status="NEW",
        received_at=now_moscow(),
        external_source="emex",
        external_payload={"remote": {"status": "delivered"}},
        items=[CustomerOrderItem(
            oem="A2048307096",
            brand="DAIMLER AG",
            requested_qty=1,
            requested_price=price,
        )],
    )
    test_session.add(order)
    await test_session.commit()

    response = await async_client.get(
        "/customer-orders/summary-page", params={"customer_id": customer.id},
    )
    assert response.status_code == 200, response.text
    row = next(item for item in response.json()["items"] if item["id"] == order.id)
    assert row["customer_name"] == customer.name
    assert row["status"] == "NEW"
    assert row["emex_status"] == "delivered"
    assert row["requested_qty"] == 1
    assert row["requested_sum"] == (float(price) if price is not None else None)
    assert row["total_sum"] == 0
    assert row["fulfillment"].get("ordered", 0) == 0


@pytest.mark.asyncio
async def test_customer_order_search_filters_and_oem_suggestions(
    async_client, test_session, created_customers, created_providers
):
    await _create_user(test_session, "order-search@example.com", UserRole.MANAGER)
    await _login(async_client, "order-search@example.com")
    now = now_moscow()
    orders = [
        CustomerOrder(
            customer_id=created_customers[0].id,
            status="PROCESSED",
            received_at=now - timedelta(days=days),
        )
        for days in (0, 4)
    ]
    error_order = CustomerOrder(
        customer_id=created_customers[0].id,
        status="ERROR",
        received_at=now,
    )
    test_session.add_all([*orders, error_order])
    await test_session.flush()
    test_session.add_all(
        [
            CustomerOrderItem(
                order_id=order.id,
                oem=oem,
                brand=brand,
                requested_qty=2,
                status="SUPPLIER",
                supplier_id=provider.id,
            )
            for order, oem, brand, provider in zip(
                orders,
                ("90915-YZZD3", "90915YZZD3"),
                ("TOYOTA", "Toyota"),
                created_providers[:2],
            )
        ]
    )
    test_session.add(
        CustomerOrderItem(
            order_id=error_order.id,
            oem="90915YZZD3",
            brand="Toyota",
            requested_qty=1,
        )
    )
    test_session.add(
        CustomerOrderItem(
            order_id=orders[0].id,
            oem="OTHER-PART",
            brand="TOYOTA",
            requested_qty=1,
            status="SUPPLIER",
            supplier_id=created_providers[1].id,
        )
    )
    await test_session.commit()

    suggestions = await async_client.get(
        "/customer-orders/oem-suggestions", params={"q": "90915-"}
    )
    assert suggestions.status_code == 200, suggestions.text
    assert suggestions.json() == ["90915YZZD3"]

    supplier_ids = ",".join(str(provider.id) for provider in created_providers[:2])
    response = await async_client.get(
        "/customer-orders/summary-page",
        params={"item_oem": "90915YZZD3", "supplier_ids": supplier_ids, "limit": 1},
    )
    assert response.status_code == 200, response.text
    assert response.json()["total"] == 2
    assert len(response.json()["items"]) == 1
    assert response.json()["items"][0]["matching_items"][0]["oem"] == "90915-YZZD3"

    error_count = await async_client.get(
        "/customer-orders/count",
        params={"status": "ERROR", "item_oem": "90915-YZZD3"},
    )
    assert error_count.status_code == 200, error_count.text
    assert error_count.json() == 1

    older_page = await async_client.get(
        "/customer-orders/summary-page",
        params={"item_oem": "90915-YZZD3", "supplier_ids": supplier_ids,
                "skip": 1, "limit": 1},
    )
    assert older_page.status_code == 200, older_page.text
    assert older_page.json()["items"][0]["id"] == orders[1].id

    recent = await async_client.get(
        "/customer-orders/summary-page",
        params={"item_oem": "90915YZZD3", "supplier_ids": supplier_ids,
                "date_from": (now.date() - timedelta(days=1)).isoformat()},
    )
    assert recent.status_code == 200, recent.text
    assert recent.json()["total"] == 1
    assert recent.json()["items"][0]["id"] == orders[0].id

    one_supplier = await async_client.get(
        "/customer-orders/summary-page",
        params={"supplier_ids": str(created_providers[1].id)},
    )
    assert one_supplier.status_code == 200, one_supplier.text
    assert one_supplier.json()["total"] == 2

    same_item = await async_client.get(
        "/customer-orders/summary-page",
        params={"supplier_ids": str(created_providers[1].id),
                "item_oem": "90915YZZD3"},
    )
    assert same_item.status_code == 200, same_item.text
    assert same_item.json()["total"] == 1
    assert same_item.json()["items"][0]["id"] == orders[1].id

    invalid = await async_client.get(
        "/customer-orders/summary-page", params={"supplier_ids": "bad"}
    )
    assert invalid.status_code == 422


@pytest.mark.asyncio
async def test_supplier_order_list_rejected_pct_uses_order_value_base(
    async_client,
    test_session,
    created_customers,
    created_providers,
):
    await _create_user(test_session, "supplier-list@example.com", UserRole.MANAGER)
    await _login(async_client, "supplier-list@example.com")

    customer_order = CustomerOrder(
        customer_id=created_customers[0].id,
        status="PROCESSED",
        received_at=now_moscow(),
    )
    test_session.add(customer_order)
    await test_session.flush()

    customer_item = CustomerOrderItem(
        order_id=customer_order.id,
        oem="SMD359158",
        brand="CHERY",
        requested_qty=10,
        requested_price=Decimal("140.00"),
        ship_qty=10,
        status="SUPPLIER",
        matched_price=Decimal("100.00"),
    )
    test_session.add(customer_item)
    await test_session.flush()

    supplier_order = SupplierOrder(
        provider_id=created_providers[0].id,
        status=SUPPLIER_ORDER_STATUS.SENT,
        created_at=now_moscow(),
        sent_at=now_moscow(),
    )
    test_session.add(supplier_order)
    await test_session.flush()

    # Order value base: 10 * 100 = 1000
    # Rejected value: (10 - 7) * 100 = 300 => 30%
    # response_price must not affect rejection percent base.
    test_session.add(
        SupplierOrderItem(
            supplier_order_id=supplier_order.id,
            customer_order_item_id=customer_item.id,
            quantity=10,
            price=Decimal("100.00"),
            confirmed_quantity=7,
            response_price=Decimal("50.00"),
        )
    )
    await test_session.commit()

    response = await async_client.get("/customer-orders/supplier/list")
    assert response.status_code == 200, response.text
    payload = response.json()
    row = next((item for item in payload if item["id"] == supplier_order.id))

    assert row is not None
    assert row["supplier_sum"] == pytest.approx(1000.0)
    assert row["total_sum"] == pytest.approx(1000.0)
    assert row["rejected_sum"] == pytest.approx(300.0)
    assert row["rejected_pct"] == pytest.approx(30.0)

    supplier_item = (
        await test_session.execute(
            select(SupplierOrderItem).where(
                SupplierOrderItem.supplier_order_id == supplier_order.id
            )
        )
    ).scalar_one()
    supplier_item.decision_source = "supplier"
    set_supplier_item_decision(
        supplier_item, confirmed_quantity=5, source="document_timeout"
    )
    await test_session.commit()

    response = await async_client.get("/customer-orders/supplier/list")
    assert response.status_code == 200, response.text
    row = next(item for item in response.json() if item["id"] == supplier_order.id)
    assert row["rejected_sum"] == pytest.approx(500.0)
    assert row["rejected_by_supplier_sum"] == pytest.approx(300.0)
    assert row["rejected_by_document_timeout_sum"] == pytest.approx(200.0)

    detail = await async_client.get(f"/customer-orders/supplier/{supplier_order.id}")
    assert detail.status_code == 200, detail.text
    assert detail.json()["items"][0]["refusal_sources"] == {
        "supplier": 3,
        "document_timeout": 2,
    }


@pytest.mark.asyncio
async def test_unsent_supplier_order_items_can_be_added_edited_and_removed(
    async_client,
    test_session,
    created_autopart,
    created_brand,
    created_customers,
    created_providers,
):
    await _create_user(test_session, "supplier-edit@example.com", UserRole.MANAGER)
    await _login(async_client, "supplier-edit@example.com")
    customer_order = CustomerOrder(
        customer_id=created_customers[0].id,
        order_number="CLIENT-EDIT-1",
        status="PROCESSED",
        received_at=now_moscow(),
    )
    test_session.add(customer_order)
    await test_session.flush()
    customer_item = CustomerOrderItem(
        order_id=customer_order.id,
        oem=created_autopart.oem_number,
        brand=created_brand.name,
        name=created_autopart.name,
        requested_qty=2,
        requested_price=Decimal("90.00"),
        status="REJECTED",
        reject_qty=2,
    )
    supplier_order = SupplierOrder(
        provider_id=created_providers[0].id,
        status=SUPPLIER_ORDER_STATUS.NEW,
        created_at=now_moscow(),
    )
    test_session.add_all([customer_item, supplier_order])
    await test_session.flush()
    pricelist = PriceList(
        provider_id=created_providers[0].id,
        date=now_moscow().date(),
        is_active=True,
    )
    test_session.add(pricelist)
    await test_session.flush()
    test_session.add(
        PriceListAutoPartAssociation(
            pricelist_id=pricelist.id,
            autopart_id=created_autopart.id,
            quantity=10,
            price=Decimal("42.50"),
            multiplicity=1,
        )
    )
    await test_session.commit()

    options = await async_client.get(
        f"/customer-orders/supplier/{supplier_order.id}/customer-item-options",
        params={"oem": created_autopart.oem_number},
    )
    assert options.status_code == 200, options.text
    assert options.json()[0]["item_id"] == customer_item.id

    added = await async_client.post(
        f"/customer-orders/supplier/{supplier_order.id}/items",
        json={
            "autopart_id": created_autopart.id,
            "customer_order_item_id": customer_item.id,
            "oem": created_autopart.oem_number,
            "brand": created_brand.name,
            "name": created_autopart.name,
            "quantity": 2,
        },
    )
    assert added.status_code == 201, added.text
    added_item = added.json()["items"][0]
    assert Decimal(added_item["price"]) == Decimal("42.50")
    assert added_item["customer_order_id"] == customer_order.id
    assert added_item["customer_order_number"] == "CLIENT-EDIT-1"
    assert added_item["customer_name"] == created_customers[0].label_display_name

    updated = await async_client.patch(
        f"/customer-orders/supplier/{supplier_order.id}/items/{added_item['id']}",
        json={"quantity": 1, "price": "44.00"},
    )
    assert updated.status_code == 200, updated.text
    assert updated.json()["items"][0]["quantity"] == 1
    assert Decimal(updated.json()["items"][0]["price"]) == Decimal("44.00")
    await test_session.refresh(customer_item)
    assert customer_item.ship_qty == 1
    assert customer_item.reject_qty == 1

    deleted = await async_client.delete(
        f"/customer-orders/supplier/{supplier_order.id}/items/{added_item['id']}"
    )
    assert deleted.status_code == 200, deleted.text
    assert deleted.json()["items"] == []
    await test_session.refresh(customer_item)
    assert customer_item.status.value == "REJECTED"
    assert customer_item.ship_qty == 0
    assert customer_item.reject_qty == 2
    assert customer_item.reject_reason_code == "MANUAL_SUPPLIER_ORDER_REMOVAL"

    # A position removed from the newest price list must not be ordered using
    # an older snapshot merely because that older snapshot still has a price.
    test_session.add(
        PriceList(
            provider_id=created_providers[0].id,
            date=now_moscow().date() + timedelta(days=1),
            is_active=True,
        )
    )
    await test_session.commit()
    stale_offer = await async_client.post(
        f"/customer-orders/supplier/{supplier_order.id}/items",
        json={
            "autopart_id": created_autopart.id,
            "oem": created_autopart.oem_number,
            "brand": created_brand.name,
            "quantity": 1,
        },
    )
    assert stale_offer.status_code == 400
    assert "актуальном прайсе" in stale_offer.json()["detail"]

    supplier_order.status = SUPPLIER_ORDER_STATUS.SENT
    supplier_order.sent_at = now_moscow()
    await test_session.commit()
    blocked = await async_client.post(
        f"/customer-orders/supplier/{supplier_order.id}/items",
        json={
            "autopart_id": created_autopart.id,
            "oem": created_autopart.oem_number,
            "brand": created_brand.name,
            "quantity": 1,
            "price": "42.50",
        },
    )
    assert blocked.status_code == 400
    assert "ещё не отправлен" in blocked.json()["detail"]


@pytest.mark.asyncio
async def test_historical_auto_refusal_is_overdue_not_confirmed_rejection(
    async_client, test_session, created_providers,
):
    order = SupplierOrder(
        provider_id=created_providers[0].id,
        status=SUPPLIER_ORDER_STATUS.SENT,
        sent_at=now_moscow() - timedelta(days=4),
    )
    test_session.add(order)
    await test_session.flush()
    test_session.add_all([
        SupplierOrderItem(
            supplier_order_id=order.id, quantity=1, price=Decimal("100"),
            auto_refused_at=now_moscow() - timedelta(days=2),
        ),
        SupplierOrderItem(
            supplier_order_id=order.id, quantity=1, price=Decimal("100"),
            auto_refused_at=now_moscow() - timedelta(days=2),
            received_quantity=1, received_at=now_moscow(),
        ),
        SupplierOrderItem(
            supplier_order_id=order.id, quantity=1, price=Decimal("100"),
            confirmed_quantity=0,
        ),
        SupplierOrderItem(
            supplier_order_id=order.id, quantity=1, price=Decimal("100"),
            confirmed_quantity=0, response_status_raw="автоотказ по документу",
            auto_refused_at=now_moscow() - timedelta(days=2),
        ),
        SupplierOrderItem(
            supplier_order_id=order.id, quantity=2, price=Decimal("100"),
            received_quantity=1,
            auto_refused_at=now_moscow() - timedelta(days=2),
        ),
    ])
    await test_session.commit()

    summary = await async_client.get("/customer-orders/supplier/list")
    assert summary.status_code == 200, summary.text
    row = next(row for row in summary.json() if row["id"] == order.id)
    assert row["rejected_sum"] == pytest.approx(100)
    assert row["rejected_pct"] == pytest.approx(100 / 6)
    assert row["overdue_count"] == 3
    assert row["confirmed_rejected_count"] == 1

    detail = await async_client.get(f"/customer-orders/supplier/{order.id}")
    assert detail.status_code == 200, detail.text
    states = {item["response_state"] for item in detail.json()["items"]}
    assert states == {"overdue", "received", "rejected", "partially_received_overdue"}
    assert all(item["response_due_at"] for item in detail.json()["items"])


@pytest.mark.asyncio
async def test_supplier_response_grace_deadlines_are_visible(
    async_client, test_session, created_providers,
):
    sent_at = now_moscow() - timedelta(minutes=35)
    provider = created_providers[0]
    order = SupplierOrder(
        provider_id=provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
        sent_at=sent_at,
    )
    test_session.add(order)
    await test_session.flush()
    test_session.add(SupplierOrderItem(supplier_order_id=order.id, quantity=2))
    test_session.add(
        SupplierResponseConfig(
            provider_id=provider.id,
            name="30 + 15",
            response_type="text",
            auto_confirm_after_minutes=30,
            auto_confirm_grace_minutes=15,
            is_active=True,
        )
    )
    await test_session.commit()

    response = await async_client.get(f"/customer-orders/supplier/{order.id}")
    assert response.status_code == 200, response.text
    item = response.json()["items"][0]
    assert item["response_state"] == "overdue"
    assert datetime.fromisoformat(item["response_due_at"]) == sent_at + timedelta(minutes=30)
    assert datetime.fromisoformat(item["auto_confirm_at"]) == sent_at + timedelta(minutes=45)


@pytest.mark.asyncio
@pytest.mark.no_auth_override
async def test_stock_order_pick_endpoint_updates_progress(
    async_client,
    test_session,
    created_autopart,
    created_customers,
    created_storage,
):
    await _create_user(test_session, "picker@example.com", UserRole.MANAGER)
    await _login(async_client, "picker@example.com")

    created_autopart.storage_locations.append(created_storage)
    stock_order = StockOrder(customer_id=created_customers[0].id)
    test_session.add(stock_order)
    await test_session.flush()

    stock_item = StockOrderItem(
        stock_order_id=stock_order.id,
        autopart_id=created_autopart.id,
        quantity=3,
    )
    test_session.add(stock_item)
    await test_session.commit()

    response = await async_client.patch(
        f"/customer-orders/stock/items/{stock_item.id}/pick",
        json={"increment": 1, "scan_code": created_autopart.barcode},
    )
    assert response.status_code == 200, response.text
    payload = response.json()
    assert payload["picked_quantity"] == 1
    assert payload["stock_order_status"] == "NEW"
    assert payload["pick_last_scan_code"] == created_autopart.barcode
    assert payload["picked_by_email"] == "picker@example.com"

    response = await async_client.patch(
        f"/customer-orders/stock/items/{stock_item.id}/pick",
        json={"picked_quantity": 3},
    )
    assert response.status_code == 200, response.text
    assert response.json()["stock_order_status"] == "COMPLETED"

    response = await async_client.get("/customer-orders/stock/list")
    assert response.status_code == 200, response.text
    rows = response.json()
    assert rows[0]["customer_name"] == created_customers[0].name
    assert rows[0]["items"][0]["picked_quantity"] == 3
    assert rows[0]["items"][0]["picked_by_email"] == "picker@example.com"


@pytest.mark.asyncio
@pytest.mark.no_auth_override
async def test_stock_order_packages_require_final_scan_before_dispatch(
    async_client,
    test_session,
    created_autopart,
    created_customers,
    created_storage,
):
    await _create_user(test_session, "packer@example.com", UserRole.MANAGER)
    await _login(async_client, "packer@example.com")

    warehouse = Warehouse(name="Основной склад", is_active=True)
    test_session.add(warehouse)
    await test_session.flush()
    created_storage.warehouse_id = warehouse.id
    await test_session.commit()
    stock_response = await async_client.post(
        "/inventory/movements/",
        json={
            "autopart_id": created_autopart.id,
            "storage_location_id": created_storage.id,
            "movement_type": "manual",
            "quantity": 2,
        },
    )
    assert stock_response.status_code == 201, stock_response.text

    customer_order = CustomerOrder(
        customer_id=created_customers[0].id,
        order_number="PACK-CLIENT-1",
        status="PROCESSED",
        received_at=now_moscow(),
    )
    test_session.add(customer_order)
    await test_session.flush()
    customer_item = CustomerOrderItem(
        order_id=customer_order.id,
        oem="CLIENT-PACK-OEM",
        brand="DRAGONZAP",
        name="Клиентская позиция для коробки",
        requested_qty=2,
        requested_price=Decimal("300.00"),
        ship_qty=2,
        status="OWN_STOCK",
        autopart_id=created_autopart.id,
    )
    test_session.add(customer_item)
    await test_session.flush()
    stock_order = StockOrder(
        customer_id=created_customers[0].id,
        status="COMPLETED",
        packing_required=True,
    )
    test_session.add(stock_order)
    await test_session.flush()
    stock_item = StockOrderItem(
        stock_order_id=stock_order.id,
        customer_order_item_id=customer_item.id,
        autopart_id=created_autopart.id,
        quantity=2,
        picked_quantity=2,
    )
    test_session.add(stock_item)
    await test_session.commit()

    blocked_dispatch = await async_client.post(
        f"/customer-orders/stock/orders/{stock_order.id}/dispatch"
    )
    assert blocked_dispatch.status_code == 400
    assert "упакуйте заказ" in blocked_dispatch.json()["detail"]

    create_box = await async_client.post(
        f"/customer-orders/stock/orders/{stock_order.id}/packages",
        json={"pack_all_unallocated": True},
    )
    assert create_box.status_code == 201, create_box.text
    packing = create_box.json()
    assert packing["packing_required"] is True
    assert packing["packing_ready"] is False
    assert packing["items"][0]["allocated_quantity"] == 2
    assert packing["items"][0]["unallocated_quantity"] == 0
    box = packing["packages"][0]
    assert box["sequence_number"] == 1
    assert box["status"] == "open"

    packed_pick_reduction = await async_client.patch(
        f"/customer-orders/stock/items/{stock_item.id}/pick",
        json={"picked_quantity": 1},
    )
    assert packed_pick_reduction.status_code == 400
    assert "уже упакованного" in packed_pick_reduction.json()["detail"]

    seal_box = await async_client.post(
        f"/customer-orders/stock/packages/{box['id']}/seal"
    )
    assert seal_box.status_code == 200, seal_box.text
    assert seal_box.json()["packages"][0]["status"] == "sealed"

    early_verify = await async_client.post(
        f"/customer-orders/stock/packages/{box['id']}/verify"
    )
    assert early_verify.status_code == 400
    assert "сканированием" in early_verify.json()["detail"]

    for expected_quantity in (1, 2):
        scan_response = await async_client.post(
            f"/customer-orders/stock/packages/{box['id']}/scan",
            json={"scan_code": created_autopart.barcode},
        )
        assert scan_response.status_code == 200, scan_response.text
        assert (
            scan_response.json()["packages"][0]["verified_quantity"]
            == expected_quantity
        )

    verify_box = await async_client.post(
        f"/customer-orders/stock/packages/{box['id']}/verify"
    )
    assert verify_box.status_code == 200, verify_box.text
    assert verify_box.json()["packing_ready"] is True
    assert verify_box.json()["packages"][0]["status"] == "verified"

    first_print = await async_client.post(
        f"/customer-orders/stock/packages/{box['id']}/label-print",
        json={},
    )
    assert first_print.status_code == 200, first_print.text
    assert first_print.json()["packages"][0]["print_count"] == 1
    reprint_without_reason = await async_client.post(
        f"/customer-orders/stock/packages/{box['id']}/label-print",
        json={},
    )
    assert reprint_without_reason.status_code == 400
    reprint = await async_client.post(
        f"/customer-orders/stock/packages/{box['id']}/label-print",
        json={"reason": "Этикетка повреждена"},
    )
    assert reprint.status_code == 200, reprint.text
    assert reprint.json()["packages"][0]["print_count"] == 2

    list_response = await async_client.get("/customer-orders/stock/list")
    assert list_response.status_code == 200, list_response.text
    listed_order = next(
        row for row in list_response.json() if row["id"] == stock_order.id
    )
    assert listed_order["package_count"] == 1
    assert listed_order["packing_ready"] is True

    dispatch_response = await async_client.post(
        f"/customer-orders/stock/orders/{stock_order.id}/dispatch"
    )
    assert dispatch_response.status_code == 200, dispatch_response.text
    assert dispatch_response.json()["shipment_status"] == "posted"

    reopen_after_dispatch = await async_client.post(
        f"/customer-orders/stock/packages/{box['id']}/reopen",
        json={"reason": "Попытка после отгрузки"},
    )
    assert reopen_after_dispatch.status_code == 400
    assert "Отгруженный заказ" in reopen_after_dispatch.json()["detail"]


@pytest.mark.asyncio
@pytest.mark.no_auth_override
async def test_stock_order_dispatch_creates_idempotent_shipment_document(
    async_client,
    test_session,
    created_autopart,
    created_customers,
    created_storage,
):
    await _create_user(test_session, "shipper@example.com", UserRole.MANAGER)
    await _login(async_client, "shipper@example.com")

    main_warehouse = Warehouse(name="Основной склад", is_active=True)
    other_warehouse = Warehouse(name="Другой склад", is_active=True)
    test_session.add_all([main_warehouse, other_warehouse])
    await test_session.flush()
    created_storage.warehouse_id = main_warehouse.id
    other_storage = StorageLocation(
        name="OTHER 01",
        warehouse_id=other_warehouse.id,
    )
    test_session.add(other_storage)
    await test_session.commit()

    # The older lot belongs to another warehouse and must not be consumed.
    for storage_id, quantity in (
        (other_storage.id, 5),
        (created_storage.id, 3),
    ):
        response = await async_client.post(
            "/inventory/movements/",
            json={
                "autopart_id": created_autopart.id,
                "storage_location_id": storage_id,
                "movement_type": "manual",
                "quantity": quantity,
            },
        )
        assert response.status_code == 201, response.text

    customer_order = CustomerOrder(
        customer_id=created_customers[0].id,
        order_number="CLIENT-ORDER-1",
        status="PROCESSED",
        received_at=now_moscow(),
    )
    test_session.add(customer_order)
    await test_session.flush()
    customer_item = CustomerOrderItem(
        order_id=customer_order.id,
        oem="CLIENT-ALIAS-001",
        brand="DRAGONZAP",
        name="Наименование из заказа клиента",
        requested_qty=2,
        requested_price=Decimal("250.00"),
        ship_qty=2,
        status="OWN_STOCK",
        autopart_id=created_autopart.id,
        actual_oem=created_autopart.oem_number,
        actual_brand="TEST BRAND",
    )
    test_session.add(customer_item)
    await test_session.flush()
    stock_order = StockOrder(
        customer_id=created_customers[0].id,
        status="COMPLETED",
    )
    test_session.add(stock_order)
    await test_session.flush()
    test_session.add(
        StockOrderItem(
            stock_order_id=stock_order.id,
            customer_order_item_id=customer_item.id,
            autopart_id=created_autopart.id,
            quantity=2,
            picked_quantity=2,
        )
    )
    await test_session.commit()

    response = await async_client.post(
        f"/customer-orders/stock/orders/{stock_order.id}/dispatch"
    )
    assert response.status_code == 200, response.text
    payload = response.json()
    assert payload["shipment_status"] == "posted"
    assert payload["already_dispatched"] is False
    shipment_id = payload["shipment_document_id"]

    shipment = await test_session.get(ShipmentDocument, shipment_id)
    assert shipment.status == ShipmentDocumentStatus.POSTED
    assert shipment.customer_order_id == customer_order.id
    assert shipment.warehouse_id == main_warehouse.id
    shipment_item = (
        await test_session.execute(
            select(ShipmentDocumentItem).where(
                ShipmentDocumentItem.document_id == shipment_id
            )
        )
    ).scalar_one()
    assert shipment_item.autopart_id == created_autopart.id
    assert shipment_item.customer_oem == "CLIENT-ALIAS-001"
    assert shipment_item.customer_brand == "DRAGONZAP"
    assert shipment_item.price == Decimal("250.00")
    allocations = (
        await test_session.execute(
            select(ShipmentDocumentItemLotAllocation).where(
                ShipmentDocumentItemLotAllocation.shipment_document_item_id
                == shipment_item.id
            )
        )
    ).scalars().all()
    assert sum(row.quantity for row in allocations) == 2
    assert all(
        row.stock_lot.storage_location_id == created_storage.id
        for row in allocations
    )

    stock_rows = (
        await test_session.execute(
            select(StockByLocation).where(
                StockByLocation.autopart_id == created_autopart.id
            )
        )
    ).scalars().all()
    quantities = {
        row.storage_location_id: row.quantity for row in stock_rows
    }
    assert quantities[created_storage.id] == 1
    assert quantities[other_storage.id] == 5

    repeated = await async_client.post(
        f"/customer-orders/stock/orders/{stock_order.id}/dispatch"
    )
    assert repeated.status_code == 200, repeated.text
    assert repeated.json()["already_dispatched"] is True
    assert repeated.json()["shipment_document_id"] == shipment_id
    document_count = (
        await test_session.execute(select(ShipmentDocument.id))
    ).scalars().all()
    assert document_count == [shipment_id]

    list_response = await async_client.get("/customer-orders/stock/list")
    assert list_response.status_code == 200, list_response.text
    listed_order = next(
        row for row in list_response.json() if row["id"] == stock_order.id
    )
    assert listed_order["shipment_document_id"] == shipment_id

    unpost = await async_client.post(
        f"/inventory/shipments/{shipment_id}/unpost/"
    )
    assert unpost.status_code == 200, unpost.text
    assert unpost.json()["movements_created"] == 1
    await test_session.refresh(stock_order)
    await test_session.refresh(shipment)
    assert stock_order.status.value == "COMPLETED"
    assert shipment.status == ShipmentDocumentStatus.CANCELLED
    restored_rows = (
        await test_session.execute(
            select(StockByLocation).where(
                StockByLocation.autopart_id == created_autopart.id
            ).execution_options(populate_existing=True)
        )
    ).scalars().all()
    restored_quantities = {
        row.storage_location_id: row.quantity for row in restored_rows
    }
    assert restored_quantities[created_storage.id] == 3
    assert restored_quantities[other_storage.id] == 5

    replacement = await async_client.post(
        f"/customer-orders/stock/orders/{stock_order.id}/dispatch"
    )
    assert replacement.status_code == 200, replacement.text
    replacement_payload = replacement.json()
    assert replacement_payload["shipment_document_id"] != shipment_id
    assert replacement_payload["shipment_document_number"].endswith("-R1")
    await test_session.refresh(stock_order)
    assert (
        stock_order.shipment_document_id
        == replacement_payload["shipment_document_id"]
    )
    assert (
        await test_session.execute(select(ShipmentDocument.id))
    ).scalars().all() == [shipment_id, replacement_payload["shipment_document_id"]]


@pytest.mark.asyncio
@pytest.mark.no_auth_override
async def test_cross_docking_receipt_joins_assembly_and_uses_exact_lot(
    async_client,
    test_session,
    created_autopart,
    created_customers,
    created_providers,
    created_storage,
):
    await _create_user(test_session, "crossdock@example.com", UserRole.MANAGER)
    await _login(async_client, "crossdock@example.com")

    warehouse = Warehouse(name="Основной склад", is_active=True)
    test_session.add(warehouse)
    await test_session.flush()
    created_storage.warehouse_id = warehouse.id
    await test_session.commit()

    # An older lot for the same nomenclature must not replace the lot linked
    # to the supplier receipt when the cross-docking line is dispatched.
    movement_response = await async_client.post(
        "/inventory/movements/",
        json={
            "autopart_id": created_autopart.id,
            "storage_location_id": created_storage.id,
            "movement_type": "manual",
            "quantity": 5,
        },
    )
    assert movement_response.status_code == 201, movement_response.text
    manual_lot = (
        await test_session.execute(
            select(StockLot).where(
                StockLot.autopart_id == created_autopart.id,
                StockLot.storage_location_id == created_storage.id,
                StockLot.source_receipt_item_id.is_(None),
            )
        )
    ).scalar_one()

    customer_order = CustomerOrder(
        customer_id=created_customers[0].id,
        order_number="CO-MIXED-1",
        status="PROCESSED",
        received_at=now_moscow(),
    )
    test_session.add(customer_order)
    await test_session.flush()
    own_item = CustomerOrderItem(
        order_id=customer_order.id,
        oem="OWN-CLIENT-OEM",
        brand="DRAGONZAP",
        name="Строка с нашего склада",
        requested_qty=1,
        requested_price=Decimal("250.00"),
        ship_qty=1,
        status="OWN_STOCK",
        autopart_id=created_autopart.id,
    )
    cross_item = CustomerOrderItem(
        order_id=customer_order.id,
        oem="CROSS-CLIENT-OEM",
        brand="TEST BRAND",
        name="Строка cross-docking",
        requested_qty=2,
        requested_price=Decimal("275.00"),
        ship_qty=2,
        status="SUPPLIER",
        autopart_id=created_autopart.id,
    )
    test_session.add_all([own_item, cross_item])
    await test_session.flush()

    stock_order = StockOrder(
        customer_id=created_customers[0].id,
        status="COMPLETED",
    )
    test_session.add(stock_order)
    await test_session.flush()
    test_session.add(
        StockOrderItem(
            stock_order_id=stock_order.id,
            customer_order_item_id=own_item.id,
            autopart_id=created_autopart.id,
            quantity=1,
            picked_quantity=1,
        )
    )

    supplier_order = SupplierOrder(
        provider_id=created_providers[0].id,
        status=SUPPLIER_ORDER_STATUS.SENT,
        created_at=now_moscow(),
        sent_at=now_moscow(),
    )
    test_session.add(supplier_order)
    await test_session.flush()
    supplier_item = SupplierOrderItem(
        supplier_order_id=supplier_order.id,
        customer_order_item_id=cross_item.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name="TEST BRAND",
        autopart_name=created_autopart.name,
        quantity=2,
        confirmed_quantity=2,
        price=Decimal("180.00"),
    )
    test_session.add(supplier_item)
    await test_session.commit()

    receipt_response = await async_client.post(
        "/customer-orders/supplier-receipts",
        json={
            "provider_id": created_providers[0].id,
            "warehouse_id": warehouse.id,
            "items": [
                {
                    "supplier_order_item_id": supplier_item.id,
                    "received_quantity": 2,
                }
            ],
        },
    )
    assert receipt_response.status_code == 201, receipt_response.text
    receipt_id = receipt_response.json()["id"]

    post_response = await async_client.post(
        f"/customer-orders/supplier-receipts/{receipt_id}/post"
    )
    assert post_response.status_code == 200, post_response.text
    posted_item_payload = post_response.json()["items"][0]
    assert posted_item_payload["cross_docking_status"] == "label_pending"
    assert posted_item_payload["document_pending"] is True

    labels_response = await async_client.get(
        f"/customer-orders/supplier-receipts/{receipt_id}/cross-docking-labels"
    )
    assert labels_response.status_code == 200, labels_response.text
    labels_payload = labels_response.json()
    assert len(labels_payload) == 1
    assert labels_payload[0]["requested_brand"] == "TEST BRAND"
    assert labels_payload[0]["requested_oem"] == "CROSS-CLIENT-OEM"
    assert labels_payload[0]["quantity"] == 2
    assert labels_payload[0]["barcode"].startswith("XD-")

    missing_document_response = await async_client.patch(
        f"/customer-orders/supplier-receipts/{receipt_id}/cross-docking-document",
        json={"document_pending": False},
    )
    assert missing_document_response.status_code == 400
    assert "укажите номер" in missing_document_response.json()["detail"]

    document_response = await async_client.patch(
        f"/customer-orders/supplier-receipts/{receipt_id}/cross-docking-document",
        json={
            "document_pending": False,
            "document_number": "CROSS-RC-1",
            "document_date": str(date.today()),
        },
    )
    assert document_response.status_code == 200, document_response.text
    assert document_response.json()["document_number"] == "CROSS-RC-1"
    assert document_response.json()["items"][0]["document_pending"] is False

    receipt_item = (
        await test_session.execute(
            select(SupplierReceiptItem).where(
                SupplierReceiptItem.receipt_id == receipt_id
            )
        )
    ).scalar_one()
    receipt_lot = (
        await test_session.execute(
            select(StockLot).where(
                StockLot.source_receipt_item_id == receipt_item.id
            )
        )
    ).scalar_one()
    cross_stock_item = (
        await test_session.execute(
            select(StockOrderItem).where(
                StockOrderItem.supplier_receipt_item_id == receipt_item.id
            )
        )
    ).scalar_one()
    assert cross_stock_item.stock_order_id == stock_order.id
    assert cross_stock_item.preferred_stock_lot_id == receipt_lot.id
    await test_session.refresh(stock_order)
    assert stock_order.status.value == "NEW"

    list_response = await async_client.get("/customer-orders/stock/list")
    assert list_response.status_code == 200, list_response.text
    listed_order = next(
        row for row in list_response.json() if row["id"] == stock_order.id
    )
    listed_cross_item = next(
        item
        for item in listed_order["items"]
        if item["supplier_receipt_item_id"] == receipt_item.id
    )
    assert listed_cross_item["source_type"] == "cross_docking"
    assert listed_cross_item["provider_name"] == created_providers[0].name

    # Administrators can safely backfill receipts posted before this feature.
    await test_session.delete(cross_stock_item)
    await test_session.commit()
    await _create_user(test_session, "crossdock-admin@example.com", UserRole.ADMIN)
    await _login(async_client, "crossdock-admin@example.com")
    sync_response = await async_client.post(
        "/customer-orders/stock/sync-cross-docking"
    )
    assert sync_response.status_code == 200, sync_response.text
    assert sync_response.json()["items_created"] == 1
    assert sync_response.json()["receipts_skipped"] == 0
    cross_stock_item = (
        await test_session.execute(
            select(StockOrderItem).where(
                StockOrderItem.supplier_receipt_item_id == receipt_item.id
            )
        )
    ).scalar_one()

    pick_response = await async_client.patch(
        f"/customer-orders/stock/items/{cross_stock_item.id}/pick",
        json={"picked_quantity": 2},
    )
    assert pick_response.status_code == 200, pick_response.text
    assert pick_response.json()["stock_order_status"] == "COMPLETED"

    package_response = await async_client.post(
        f"/customer-orders/stock/orders/{stock_order.id}/packages",
        json={"pack_all_unallocated": True},
    )
    assert package_response.status_code == 201, package_response.text
    package_id = package_response.json()["packages"][0]["id"]

    seal_response = await async_client.post(
        f"/customer-orders/stock/packages/{package_id}/seal"
    )
    assert seal_response.status_code == 200, seal_response.text
    for _ in range(3):
        scan_response = await async_client.post(
            f"/customer-orders/stock/packages/{package_id}/scan",
            json={"scan_code": created_autopart.barcode},
        )
        assert scan_response.status_code == 200, scan_response.text
    verify_response = await async_client.post(
        f"/customer-orders/stock/packages/{package_id}/verify"
    )
    assert verify_response.status_code == 200, verify_response.text
    assert verify_response.json()["packing_ready"] is True

    receipt_lot.remaining_quantity = 1
    await test_session.commit()
    insufficient_response = await async_client.post(
        f"/customer-orders/stock/orders/{stock_order.id}/dispatch"
    )
    assert insufficient_response.status_code == 400
    assert "замена другой партией запрещена" in insufficient_response.json()[
        "detail"
    ]
    await test_session.refresh(manual_lot)
    await test_session.refresh(receipt_lot)
    assert manual_lot.remaining_quantity == 5
    assert receipt_lot.remaining_quantity == 1
    assert (
        await test_session.execute(select(ShipmentDocument.id))
    ).scalars().all() == []

    receipt_lot.remaining_quantity = 2
    await test_session.commit()
    dispatch_response = await async_client.post(
        f"/customer-orders/stock/orders/{stock_order.id}/dispatch"
    )
    assert dispatch_response.status_code == 200, dispatch_response.text
    shipment_id = dispatch_response.json()["shipment_document_id"]
    shipment_items = (
        await test_session.execute(
            select(ShipmentDocumentItem).where(
                ShipmentDocumentItem.document_id == shipment_id
            )
        )
    ).scalars().all()
    shipment_by_customer_item = {
        row.customer_order_item_id: row for row in shipment_items
    }
    cross_shipment_item = shipment_by_customer_item[cross_item.id]
    assert cross_shipment_item.customer_oem == "CROSS-CLIENT-OEM"
    assert cross_shipment_item.preferred_lot_id == receipt_lot.id

    cross_allocations = (
        await test_session.execute(
            select(ShipmentDocumentItemLotAllocation).where(
                ShipmentDocumentItemLotAllocation.shipment_document_item_id
                == cross_shipment_item.id
            )
        )
    ).scalars().all()
    assert [(row.stock_lot_id, row.quantity) for row in cross_allocations] == [
        (receipt_lot.id, 2)
    ]

    await test_session.refresh(manual_lot)
    await test_session.refresh(receipt_lot)
    assert manual_lot.remaining_quantity == 4
    assert receipt_lot.remaining_quantity == 0

    unpost_response = await async_client.post(
        f"/customer-orders/supplier-receipts/{receipt_id}/unpost"
    )
    assert unpost_response.status_code == 400, unpost_response.text
    assert "cross-docking уже подобран или отгружен" in unpost_response.json()[
        "detail"
    ]

    label_id = labels_payload[0]["id"]
    first_print_response = await async_client.post(
        f"/customer-orders/supplier-receipts/{receipt_id}/cross-docking-labels/print",
        json={"label_ids": [label_id]},
    )
    assert first_print_response.status_code == 200, first_print_response.text
    assert first_print_response.json()[0]["print_count"] == 1
    assert first_print_response.json()[0]["status"] == "printed"

    reprint_without_reason = await async_client.post(
        f"/customer-orders/supplier-receipts/{receipt_id}/cross-docking-labels/print",
        json={"label_ids": [label_id]},
    )
    assert reprint_without_reason.status_code == 400
    assert "укажите причину" in reprint_without_reason.json()["detail"]

    reprint_response = await async_client.post(
        f"/customer-orders/supplier-receipts/{receipt_id}/cross-docking-labels/print",
        json={
            "label_ids": [label_id],
            "reason": "Этикетка повреждена при приёмке",
        },
    )
    assert reprint_response.status_code == 200, reprint_response.text
    assert reprint_response.json()[0]["print_count"] == 2
    assert len(reprint_response.json()[0]["print_history"]) == 2


@pytest.mark.asyncio
@pytest.mark.no_auth_override
async def test_cross_docking_receipt_does_not_join_another_customer_order(
    async_client,
    test_session,
    created_autopart,
    created_customers,
    created_providers,
    created_storage,
):
    await _create_user(test_session, "crossdock-admin@example.com", UserRole.ADMIN)
    await _login(async_client, "crossdock-admin@example.com")

    warehouse = Warehouse(name="Склад для клиента", is_active=True)
    test_session.add(warehouse)
    await test_session.flush()
    created_storage.warehouse_id = warehouse.id

    customer_id = created_customers[0].id
    old_order = CustomerOrder(
        customer_id=customer_id,
        order_number="OLD-CUSTOMER-ORDER",
        status="PROCESSED",
        received_at=now_moscow() - timedelta(days=10),
    )
    new_order = CustomerOrder(
        customer_id=customer_id,
        order_number="NEW-CUSTOMER-ORDER",
        status="PROCESSED",
        received_at=now_moscow(),
    )
    test_session.add_all([old_order, new_order])
    await test_session.flush()
    old_item = CustomerOrderItem(
        order_id=old_order.id,
        oem="OLD-ITEM",
        brand="TEST",
        requested_qty=1,
        requested_price=Decimal("100"),
        ship_qty=1,
        status="OWN_STOCK",
        autopart_id=created_autopart.id,
    )
    new_item = CustomerOrderItem(
        order_id=new_order.id,
        oem="NEW-ITEM",
        brand="TEST",
        requested_qty=2,
        requested_price=Decimal("100"),
        ship_qty=2,
        status="SUPPLIER",
        autopart_id=created_autopart.id,
    )
    test_session.add_all([old_item, new_item])
    await test_session.flush()
    old_stock_order = StockOrder(customer_id=customer_id, status="NEW")
    test_session.add(old_stock_order)
    await test_session.flush()
    test_session.add(
        StockOrderItem(
            stock_order_id=old_stock_order.id,
            customer_order_item_id=old_item.id,
            autopart_id=created_autopart.id,
            quantity=1,
        )
    )
    supplier_order = SupplierOrder(
        provider_id=created_providers[0].id,
        status=SUPPLIER_ORDER_STATUS.SENT,
        created_at=now_moscow(),
        sent_at=now_moscow(),
    )
    test_session.add(supplier_order)
    await test_session.flush()
    supplier_item = SupplierOrderItem(
        supplier_order_id=supplier_order.id,
        customer_order_item_id=new_item.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name="TEST",
        autopart_name=created_autopart.name,
        quantity=2,
        confirmed_quantity=2,
        price=Decimal("50"),
    )
    test_session.add(supplier_item)
    await test_session.commit()

    receipt_response = await async_client.post(
        "/customer-orders/supplier-receipts",
        json={
            "provider_id": created_providers[0].id,
            "warehouse_id": warehouse.id,
            "items": [
                {"supplier_order_item_id": supplier_item.id, "received_quantity": 2}
            ],
        },
    )
    assert receipt_response.status_code == 201, receipt_response.text
    receipt_id = receipt_response.json()["id"]
    post_response = await async_client.post(
        f"/customer-orders/supplier-receipts/{receipt_id}/post"
    )
    assert post_response.status_code == 200, post_response.text
    receipt_item = (
        await test_session.execute(
            select(SupplierReceiptItem).where(SupplierReceiptItem.receipt_id == receipt_id)
        )
    ).scalar_one()
    cross_stock_item = (
        await test_session.execute(
            select(StockOrderItem).where(
                StockOrderItem.supplier_receipt_item_id == receipt_item.id
            )
        )
    ).scalar_one()
    assert cross_stock_item.stock_order_id != old_stock_order.id

    # A receipt posted today remains visible when its assembly was created earlier.
    own_assembly = await test_session.get(StockOrder, cross_stock_item.stock_order_id)
    own_assembly.created_at = now_moscow() - timedelta(days=10)
    await test_session.commit()
    today = now_moscow().date().isoformat()
    list_response = await async_client.get(
        "/customer-orders/stock/list",
        params={
            "customer_id": customer_id,
            "customer_order_id": new_order.id,
            "date_from": today,
            "date_to": today,
        },
    )
    assert list_response.status_code == 200, list_response.text
    assert any(
        item["customer_order_id"] == new_order.id
        for row in list_response.json()
        for item in row["items"]
    )

    # Reproduce a line linked to an older assembly by the previous code.
    cross_stock_item.stock_order_id = old_stock_order.id
    await test_session.commit()
    sync_response = await async_client.post(
        f"/customer-orders/stock/sync-cross-docking?receipt_id={receipt_id}"
    )
    assert sync_response.status_code == 200, sync_response.text
    assert sync_response.json()["items_reassigned"] == 1
    await test_session.refresh(cross_stock_item)
    assert cross_stock_item.stock_order_id != old_stock_order.id
    assert cross_stock_item.stock_order_id is not None


@pytest.mark.asyncio
async def test_supplier_receipt_candidates_and_create_receipt(
    async_client,
    test_session,
    created_autopart,
    created_customers,
    created_providers,
):
    await _create_user(test_session, "receiver@example.com", UserRole.MANAGER)
    await _login(async_client, "receiver@example.com")

    customer_order = CustomerOrder(
        customer_id=created_customers[0].id,
        order_number="CO-1001",
        status="SENT",
        received_at=now_moscow(),
    )
    test_session.add(customer_order)
    await test_session.flush()

    customer_order_item = CustomerOrderItem(
        order_id=customer_order.id,
        oem=created_autopart.oem_number,
        brand="TEST BRAND",
        name=created_autopart.name,
        requested_qty=4,
        requested_price=Decimal("120.00"),
        ship_qty=4,
        status="SUPPLIER",
        autopart_id=created_autopart.id,
    )
    test_session.add(customer_order_item)
    await test_session.flush()

    supplier_order = SupplierOrder(
        provider_id=created_providers[0].id,
        status=SUPPLIER_ORDER_STATUS.SENT,
        created_at=now_moscow(),
        sent_at=now_moscow(),
    )
    test_session.add(supplier_order)
    await test_session.flush()

    supplier_item = SupplierOrderItem(
        supplier_order_id=supplier_order.id,
        customer_order_item_id=customer_order_item.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name="TEST BRAND",
        autopart_name=created_autopart.name,
        quantity=4,
        confirmed_quantity=3,
        price=Decimal("118.50"),
        response_price=Decimal("119.00"),
        response_status_raw="готово",
    )
    stock_item = SupplierOrderItem(
        supplier_order_id=supplier_order.id,
        oem_number="STOCK-ONLY",
        quantity=2,
    )
    test_session.add_all([supplier_item, stock_item])
    await test_session.commit()

    response = await async_client.get(
        "/customer-orders/supplier-receipts/candidates",
        params={"provider_id": created_providers[0].id},
    )
    assert response.status_code == 200, response.text
    rows = response.json()
    assert len(rows) == 1
    assert rows[0]["pending_quantity"] == 3
    assert rows[0]["customer_name"] == created_customers[0].name
    assert rows[0]["response_status_raw"] == "готово"

    all_rows_response = await async_client.get(
        "/customer-orders/supplier-receipts/candidates",
        params={"provider_id": created_providers[0].id, "customer_only": False},
    )
    assert all_rows_response.status_code == 200, all_rows_response.text
    assert {row["supplier_order_item_id"] for row in all_rows_response.json()} == {
        supplier_item.id, stock_item.id,
    }

    response = await async_client.post(
        "/customer-orders/supplier-receipts",
        json={
            "provider_id": created_providers[0].id,
            "document_number": "RC-77",
            "items": [
                {
                    "supplier_order_item_id": supplier_item.id,
                    "received_quantity": 2,
                    "comment": "Частичное поступление",
                }
            ],
        },
    )
    assert response.status_code == 201, response.text
    payload = response.json()
    assert payload["provider_id"] == created_providers[0].id
    assert payload["document_number"] == "RC-77"
    assert payload["items"][0]["received_quantity"] == 2
    receipt_id = payload["id"]

    await test_session.refresh(supplier_item)
    assert int(supplier_item.received_quantity or 0) == 0
    assert supplier_item.received_at is None

    response = await async_client.get(
        "/customer-orders/supplier-receipts/candidates",
        params={"provider_id": created_providers[0].id},
    )
    assert response.status_code == 200, response.text
    rows = response.json()
    assert len(rows) == 1
    assert rows[0]["supplier_order_item_id"] == supplier_item.id
    assert rows[0]["already_received_quantity"] == 0
    assert rows[0]["pending_quantity"] == 3

    response = await async_client.post(
        f"/customer-orders/supplier-receipts/{receipt_id}/post",
    )
    assert response.status_code == 200, response.text
    assert response.json()["posted_at"] is not None
    await test_session.refresh(supplier_item)
    assert supplier_item.received_quantity == 2
    response = await async_client.get(
        "/customer-orders/supplier-receipts/candidates",
        params={"provider_id": created_providers[0].id},
    )
    assert response.status_code == 200, response.text
    assert response.json()[0]["pending_quantity"] == 1

    response = await async_client.post(
        f"/customer-orders/supplier-receipts/{receipt_id}/unpost",
    )
    assert response.status_code == 200, response.text
    assert response.json()["posted_at"] is None
    await test_session.refresh(supplier_item)
    assert int(supplier_item.received_quantity or 0) == 0

    response = await async_client.delete(
        f"/customer-orders/supplier-receipts/{receipt_id}",
    )
    assert response.status_code == 200, response.text
    assert response.json()["deleted"] is True

    response = await async_client.get(
        "/customer-orders/supplier-receipts/candidates",
        params={"provider_id": created_providers[0].id},
    )
    assert response.status_code == 200, response.text
    rows = response.json()
    assert len(rows) == 1
    assert rows[0]["pending_quantity"] == 3


@pytest.mark.asyncio
async def test_supplier_receipt_zero_quantity_marks_explicit_refusal(
    async_client,
    test_session,
    created_autopart,
    created_customers,
    created_providers,
):
    await _create_user(test_session, "receiver-refusal@example.com", UserRole.MANAGER)
    await _login(async_client, "receiver-refusal@example.com")

    customer_order = CustomerOrder(
        customer_id=created_customers[0].id,
        order_number="CO-REF-1",
        status="PROCESSED",
        received_at=now_moscow(),
    )
    test_session.add(customer_order)
    await test_session.flush()

    customer_order_item = CustomerOrderItem(
        order_id=customer_order.id,
        oem=created_autopart.oem_number,
        brand="TEST BRAND",
        name=created_autopart.name,
        requested_qty=5,
        requested_price=Decimal("140.00"),
        ship_qty=5,
        status="SUPPLIER",
        autopart_id=created_autopart.id,
    )
    test_session.add(customer_order_item)
    await test_session.flush()

    supplier_order = SupplierOrder(
        provider_id=created_providers[0].id,
        status=SUPPLIER_ORDER_STATUS.SENT,
        created_at=now_moscow(),
        sent_at=now_moscow(),
    )
    test_session.add(supplier_order)
    await test_session.flush()

    supplier_item = SupplierOrderItem(
        supplier_order_id=supplier_order.id,
        customer_order_item_id=customer_order_item.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name="TEST BRAND",
        autopart_name=created_autopart.name,
        quantity=5,
        price=Decimal("100.00"),
        auto_refused_at=now_moscow() - timedelta(days=1),
        response_status_raw="автоотказ по документу",
    )
    test_session.add(supplier_item)
    await test_session.commit()

    response = await async_client.post(
        "/customer-orders/supplier-receipts",
        json={
            "provider_id": created_providers[0].id,
            "document_number": "RC-REF-1",
            "items": [
                {
                    "supplier_order_item_id": supplier_item.id,
                    "received_quantity": 0,
                    "comment": "Явный отказ",
                }
            ],
        },
    )
    assert response.status_code == 201, response.text
    payload = response.json()
    assert payload["items"][0]["received_quantity"] == 0
    assert payload["items"][0]["comment"] == "Явный отказ"

    await test_session.refresh(supplier_item)
    assert supplier_item.confirmed_quantity == 0

    response = await async_client.get(
        "/customer-orders/supplier/list",
        params={"provider_id": created_providers[0].id},
    )
    assert response.status_code == 200, response.text
    rows = response.json()
    row = next((item for item in rows if item["id"] == supplier_order.id))
    assert row is not None
    assert row["supplier_sum"] == pytest.approx(500.0)
    assert row["rejected_sum"] == pytest.approx(500.0)
    assert row["rejected_pct"] == pytest.approx(100.0)
    assert row["rejected_by_manager_sum"] == pytest.approx(500.0)
    assert row["rejected_by_supplier_sum"] == pytest.approx(0.0)
    detail = await async_client.get(f"/customer-orders/supplier/{supplier_order.id}")
    assert detail.status_code == 200, detail.text
    assert detail.json()["items"][0]["response_source"] == "manager"
    assert detail.json()["items"][0]["response_state"] == "rejected"


@pytest.mark.asyncio
async def test_manual_supplier_receipt_auto_links_site_tracking_item(
    async_client,
    test_session,
    created_autopart,
    created_customers,
    created_providers,
):
    await _create_user(test_session, "receiver-site@example.com", UserRole.MANAGER)
    await _login(async_client, "receiver-site@example.com")

    order = Order(
        provider_id=created_providers[0].id,
        customer_id=created_customers[0].id,
        source_type=ORDER_TRACKING_SOURCE.DRAGONZAP_SEARCH.value,
        status=TYPE_STATUS_ORDER.ORDERED,
    )
    test_session.add(order)
    await test_session.flush()

    order_item = OrderItem(
        order_id=order.id,
        autopart_id=created_autopart.id,
        oem_number=created_autopart.oem_number,
        brand_name="TEST BRAND",
        autopart_name=created_autopart.name,
        quantity=5,
        price=Decimal("100.00"),
        status=TYPE_ORDER_ITEM_STATUS.SENT,
        tracking_uuid="site-receipt-auto-link",
    )
    test_session.add(order_item)
    await test_session.commit()

    response = await async_client.post(
        "/customer-orders/supplier-receipts/manual",
        json={
            "provider_id": created_providers[0].id,
            "document_number": "MAN-SITE-1",
            "items": [
                {
                    "oem_number": created_autopart.oem_number,
                    "brand_name": "TEST BRAND",
                    "autopart_name": created_autopart.name,
                    "received_quantity": 2,
                }
            ],
        },
    )
    assert response.status_code == 201, response.text
    payload = response.json()
    assert payload["items"][0]["order_item_id"] == order_item.id
    assert payload["posted_at"] is None

    await test_session.refresh(order_item)
    await test_session.refresh(order)
    assert order_item.received_quantity == 0
    assert order_item.status == TYPE_ORDER_ITEM_STATUS.SENT
    assert order.status == TYPE_STATUS_ORDER.ORDERED

    posted = await async_client.post(
        f"/customer-orders/supplier-receipts/{payload['id']}/post"
    )
    assert posted.status_code == 200, posted.text
    await test_session.refresh(order_item)
    await test_session.refresh(order)
    assert order_item.received_quantity == 2
    assert order_item.status == TYPE_ORDER_ITEM_STATUS.IN_PROGRESS
    assert order.status == TYPE_STATUS_ORDER.PROCESSING

    response = await async_client.post(
        "/customer-orders/supplier-receipts/manual",
        json={
            "provider_id": created_providers[0].id,
            "document_number": "MAN-SITE-2",
            "items": [
                {
                    "oem_number": created_autopart.oem_number,
                    "brand_name": "TEST BRAND",
                    "autopart_name": created_autopart.name,
                    "received_quantity": 3,
                }
            ],
        },
    )
    assert response.status_code == 201, response.text
    payload = response.json()
    assert payload["items"][0]["order_item_id"] == order_item.id

    await test_session.refresh(order_item)
    await test_session.refresh(order)
    assert order_item.received_quantity == 2
    assert order_item.status == TYPE_ORDER_ITEM_STATUS.IN_PROGRESS
    assert order.status == TYPE_STATUS_ORDER.PROCESSING

    posted = await async_client.post(
        f"/customer-orders/supplier-receipts/{payload['id']}/post"
    )
    assert posted.status_code == 200, posted.text
    await test_session.refresh(order_item)
    await test_session.refresh(order)
    assert order_item.received_quantity == 5
    assert order_item.status == TYPE_ORDER_ITEM_STATUS.DELIVERED
    assert order.status == TYPE_STATUS_ORDER.ARRIVED


@pytest.mark.asyncio
async def test_manual_supplier_receipt_post_creates_stock_in_default_warehouse(
    async_client,
    test_session,
    created_autopart,
    created_providers,
):
    await _create_user(test_session, "receiver-stock@example.com", UserRole.MANAGER)
    await _login(async_client, "receiver-stock@example.com")

    response = await async_client.post(
        "/customer-orders/supplier-receipts/manual",
        json={
            "provider_id": created_providers[0].id,
            "document_number": "WH-MAN-1",
            "post_now": True,
            "items": [
                {
                    "autopart_id": created_autopart.id,
                    "oem_number": created_autopart.oem_number,
                    "brand_name": "TEST BRAND",
                    "autopart_name": created_autopart.name,
                    "received_quantity": 4,
                }
            ],
        },
    )

    assert response.status_code == 201, response.text
    payload = response.json()
    assert payload["posted_at"] is not None
    assert payload["warehouse_id"] is not None
    assert payload["warehouse_name"] == "Основной склад"

    warehouse = await test_session.get(Warehouse, payload["warehouse_id"])
    assert warehouse is not None
    assert warehouse.name == "Основной склад"

    stock_row = (
        await test_session.execute(
            select(StockByLocation).where(StockByLocation.autopart_id == created_autopart.id)
        )
    ).scalar_one_or_none()
    assert stock_row is not None
    assert stock_row.quantity == 4

    movement = (
        (
            await test_session.execute(
                select(StockMovement)
                .where(
                    StockMovement.autopart_id == created_autopart.id,
                    StockMovement.reference_type == "supplier_receipt",
                    StockMovement.reference_id == payload["id"],
                )
                .order_by(StockMovement.id.desc())
            )
        )
        .scalars()
        .first()
    )
    assert movement is not None
    assert movement.quantity == 4


@pytest.mark.asyncio
async def test_supplier_receipt_correction_preserves_original_and_reverses_stock(
    async_client, test_session, created_autopart, created_providers,
):
    await _create_user(test_session, "correction@example.com", UserRole.MANAGER)
    await _login(async_client, "correction@example.com")
    receipt_response = await async_client.post(
        "/customer-orders/supplier-receipts/manual",
        json={
            "provider_id": created_providers[0].id,
            "document_number": "UPD-10",
            "post_now": True,
            "items": [{
                "autopart_id": created_autopart.id,
                "oem_number": created_autopart.oem_number,
                "brand_name": "TEST BRAND",
                "received_quantity": 4,
            }],
        },
    )
    assert receipt_response.status_code == 201, receipt_response.text
    receipt = receipt_response.json()
    item_id = receipt["items"][0]["id"]
    correction_response = await async_client.post(
        "/customer-orders/supplier-receipts/corrections",
        json={
            "receipt_id": receipt["id"],
            "document_number": "KSF-10",
            "items": [{"receipt_item_id": item_id, "quantity_after": 2}],
        },
    )
    assert correction_response.status_code == 201, correction_response.text
    correction_id = correction_response.json()["id"]
    posted = await async_client.post(
        f"/customer-orders/supplier-receipts/corrections/{correction_id}/post"
    )
    assert posted.status_code == 200, posted.text
    assert posted.json()["items"][0]["quantity_delta"] == 2
    repeated = await async_client.post(
        f"/customer-orders/supplier-receipts/corrections/{correction_id}/post"
    )
    assert repeated.status_code == 200, repeated.text
    original = await async_client.get(
        f"/customer-orders/supplier-receipts/{receipt['id']}"
    )
    assert original.json()["items"][0]["received_quantity"] == 4
    stock = (await test_session.execute(select(StockByLocation).where(
        StockByLocation.autopart_id == created_autopart.id
    ))).scalar_one()
    assert stock.quantity == 2
    correction_movements = (await test_session.execute(select(StockMovement).where(
        StockMovement.reference_type == "supplier_receipt_correction",
        StockMovement.reference_id == correction_id,
    ))).scalars().all()
    assert len(correction_movements) == 1
    assert correction_movements[0].quantity == -2
    # the supplier may also correct the quantity upwards
    increased = await async_client.post(
        "/customer-orders/supplier-receipts/corrections",
        json={
            "receipt_id": receipt["id"],
            "items": [{"receipt_item_id": item_id, "quantity_after": 3}],
        },
    )
    assert increased.status_code == 201, increased.text
    applied = await async_client.post(
        f"/customer-orders/supplier-receipts/corrections/{increased.json()['id']}/post"
    )
    assert applied.status_code == 200, applied.text
    assert applied.json()["items"][0]["quantity_delta"] == -1
    await test_session.refresh(stock)
    assert stock.quantity == 3


@pytest.mark.asyncio
async def test_process_supplier_responses_endpoint(
    async_client,
    test_session,
):
    await _create_user(test_session, "sync@example.com", UserRole.MANAGER)
    await _login(async_client, "sync@example.com")

    async def fake_process_supplier_response_messages(
        session,
        *,
        provider_id=None,
        supplier_response_config_id=None,
        date_from=None,
        date_to=None,
    ):
        assert provider_id == 77
        assert supplier_response_config_id is None
        assert str(date_from) == "2026-04-03"
        assert str(date_to) == "2026-04-04"
        return {
            "fetched_messages": 3,
            "processed_messages": 2,
            "matched_orders": 1,
            "stored_attachments": 1,
            "parsed_response_files": 1,
            "parsed_text_positions": 0,
            "recognized_positions": 2,
            "unresolved_positions": 1,
            "unresolved_examples": ["ABC123: строка заказа не найдена"],
            "updated_items": 2,
            "updated_orders": 1,
            "unmapped_statuses": 1,
            "skipped_messages": 1,
        }

    from dz_fastapi.api import customer_order as customer_order_api

    original = customer_order_api.process_supplier_response_messages
    customer_order_api.process_supplier_response_messages = fake_process_supplier_response_messages
    try:
        response = await async_client.post(
            "/customer-orders/supplier/process-responses",
            params={
                "provider_id": 77,
                "date_from": "2026-04-03",
                "date_to": "2026-04-04",
            },
        )
    finally:
        customer_order_api.process_supplier_response_messages = original

    assert response.status_code == 200, response.text
    payload = response.json()
    assert payload["processed_messages"] == 2
    assert payload["updated_items"] == 2


@pytest.mark.asyncio
async def test_supplier_receipt_providers_endpoint_filters_by_period(
    async_client,
    test_session,
    created_providers,
):
    await _create_user(
        test_session,
        "providers-filter@example.com",
        UserRole.MANAGER,
    )
    await _login(async_client, "providers-filter@example.com")

    now_dt = now_moscow()
    recent_provider = created_providers[0]
    old_provider = created_providers[1]

    recent_order = SupplierOrder(
        provider_id=recent_provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
        created_at=now_dt,
        sent_at=now_dt,
    )
    old_order = SupplierOrder(
        provider_id=old_provider.id,
        status=SUPPLIER_ORDER_STATUS.SENT,
        created_at=now_dt - timedelta(days=15),
        sent_at=now_dt - timedelta(days=15),
    )
    test_session.add_all([recent_order, old_order])
    await test_session.flush()

    # The providers endpoint returns only providers with pending receipt items.
    test_session.add_all(
        [
            SupplierOrderItem(
                supplier_order_id=recent_order.id,
                quantity=2,
            ),
            SupplierOrderItem(
                supplier_order_id=old_order.id,
                quantity=1,
            ),
        ]
    )
    await test_session.commit()

    response = await async_client.get(
        "/customer-orders/supplier-receipts/providers",
        params={
            "date_from": (now_dt.date() - timedelta(days=2)).isoformat(),
            "date_to": now_dt.date().isoformat(),
            "customer_only": False,
        },
    )
    assert response.status_code == 200, response.text
    payload = response.json()
    provider_ids = {row["provider_id"] for row in payload}
    assert recent_provider.id in provider_ids
    assert old_provider.id not in provider_ids
    default_response = await async_client.get(
        "/customer-orders/supplier-receipts/providers",
        params={
            "date_from": (now_dt.date() - timedelta(days=2)).isoformat(),
            "date_to": now_dt.date().isoformat(),
        },
    )
    assert default_response.status_code == 200, default_response.text
    assert default_response.json() == []

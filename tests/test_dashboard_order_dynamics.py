from datetime import timedelta
from types import SimpleNamespace

import pytest

from dz_fastapi.api.dashboard import (
    _build_supplier_reliability,
    get_order_dynamics,
    get_order_margin,
)
from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.partner import (
    CUSTOMER_ORDER_ITEM_STATUS,
    CustomerOrder,
    CustomerOrderItem,
    Order,
    OrderItem,
    SupplierOrder,
    SupplierOrderItem,
)
from dz_fastapi.services.inventory_dashboard import resolve_inventory_unit_cost


@pytest.mark.asyncio
async def test_order_dynamics_aggregates_daily_and_partner_totals(
    test_session,
    created_customers,
    created_providers,
):
    created_at = now_moscow() - timedelta(days=1)
    customer_order = CustomerOrder(
        customer_id=created_customers[0].id,
        received_at=created_at,
    )
    supplier_order = SupplierOrder(
        provider_id=created_providers[0].id,
        source_type="CUSTOMER_ORDER",
        created_at=created_at,
    )
    site_order = Order(
        provider_id=created_providers[0].id,
        customer_id=created_customers[0].id,
        created_at=created_at,
    )
    test_session.add_all([customer_order, supplier_order, site_order])
    await test_session.flush()

    test_session.add_all(
        [
            # Адресуемая строка: мы её обработали и приняли в работу.
            CustomerOrderItem(
                order_id=customer_order.id,
                oem="OEM-1",
                brand="BRAND",
                requested_qty=2,
                requested_price=100,
                status=CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK,
            ),
            # Позиции нет ни в одном источнике — в адресуемый спрос она не
            # входит, иначе покрытие делилось бы на неисполнимый спрос.
            CustomerOrderItem(
                order_id=customer_order.id,
                oem="OEM-2",
                brand="BRAND",
                requested_qty=3,
                matched_price=150,
                status=CUSTOMER_ORDER_ITEM_STATUS.REJECTED,
                reject_reason_code="NO_OFFER",
            ),
            SupplierOrderItem(
                supplier_order_id=supplier_order.id,
                oem_number="OEM-1",
                quantity=4,
                price=80,
            ),
            # Строка ушла поставщику, и под неё куплено 4 из 5 нужных.
            CustomerOrderItem(
                order_id=customer_order.id,
                oem="OEM-3",
                brand="BRAND",
                requested_qty=5,
                requested_price=10,
                status=CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER,
            ),
            OrderItem(
                order_id=site_order.id,
                oem_number="OEM-SITE",
                quantity=6,
                price=50,
            ),
        ]
    )
    await test_session.commit()

    result = await get_order_dynamics(
        days=14,
        partner_limit=10,
        session=test_session,
    )

    assert result["summary"] == {
        "customer_order_count": 1,
        "customer_qty": 10,
        # Строка NO_OFFER в адресуемый спрос не входит.
        "customer_addressable_qty": 7,
        "customer_supplier_qty": 5,
        "supplier_client_qty": 4,
        "customer_sum": 700.0,
        "supplier_order_count": 2,
        "supplier_qty": 10,
        "supplier_sum": 620.0,
        # Закуплено под клиентов 4 из 5; 6 шт. на склад в расчёт не входят.
        "purchase_coverage_pct": 80.0,
    }
    populated_day = next(
        row for row in result["daily"] if row["customer_order_count"]
    )
    assert populated_day["customer_position_count"] == 3
    assert populated_day["supplier_position_count"] == 2
    assert result["customers"][0]["partner_name"] == created_customers[0].name
    assert result["suppliers"][0]["partner_name"] == created_providers[0].name
    assert result["suppliers"][0]["order_count"] == 2
    assert result["suppliers"][0]["total_sum"] == 620.0
    assert result["suppliers_warehouse"][0]["order_count"] == 1
    assert result["suppliers_warehouse"][0]["total_sum"] == 300.0
    assert result["suppliers_cross_docking"][0]["order_count"] == 1
    assert result["suppliers_cross_docking"][0]["total_sum"] == 320.0
    daily_only = await get_order_dynamics(
        days=14, partner_limit=10, session=test_session, include_partners=False,
    )
    assert daily_only["daily"] == result["daily"]
    assert daily_only["summary"] == result["summary"]
    assert not daily_only["customers"]
    assert not daily_only["suppliers"]
    assert not daily_only["suppliers_warehouse"]
    assert not daily_only["suppliers_cross_docking"]


@pytest.mark.asyncio
async def test_order_margin_uses_fulfilled_customer_order_rows(
    test_session,
    created_customers,
):
    customer_order = CustomerOrder(
        customer_id=created_customers[0].id,
        received_at=now_moscow() - timedelta(days=1),
    )
    test_session.add(customer_order)
    await test_session.flush()
    test_session.add(
        CustomerOrderItem(
            order_id=customer_order.id,
            oem="MARGIN-1",
            brand="BRAND",
            requested_qty=3,
            requested_price=100,
            ship_qty=2,
            reject_qty=1,
            matched_price=60,
            status=CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER,
        )
    )
    await test_session.commit()

    result = await get_order_margin(days=30, session=test_session)

    assert result["source"] == "customer_orders_estimate"
    assert len(result["rows"]) == 1
    row = result["rows"][0]
    assert row["ordered_quantity"] == 3
    assert row["order_total"] == 300.0
    assert row["unpriced_order_quantity"] == 0
    assert row["quantity"] == 2
    assert row["revenue_total"] == 200.0
    assert row["cost_total"] == 120.0
    assert row["gross_profit"] == 80.0
    assert row["margin_percent"] == 40.0
    assert row["uncosted_quantity"] == 0


@pytest.mark.asyncio
async def test_order_margin_includes_unprocessed_rows_in_order_totals(
    test_session,
    created_customers,
):
    customer_order = CustomerOrder(
        customer_id=created_customers[0].id,
        received_at=now_moscow() - timedelta(days=1),
    )
    test_session.add(customer_order)
    await test_session.flush()
    test_session.add_all(
        [
            CustomerOrderItem(
                order_id=customer_order.id,
                oem="ORDERED-1",
                brand="BRAND",
                requested_qty=4,
                requested_price=125,
                status=CUSTOMER_ORDER_ITEM_STATUS.NEW,
            ),
            CustomerOrderItem(
                order_id=customer_order.id,
                oem="ORDERED-2",
                brand="BRAND",
                requested_qty=2,
                status=CUSTOMER_ORDER_ITEM_STATUS.NEW,
            ),
        ]
    )
    await test_session.commit()

    result = await get_order_margin(days=30, session=test_session)

    assert len(result["rows"]) == 1
    row = result["rows"][0]
    assert row["ordered_quantity"] == 6
    assert row["order_total"] == 500.0
    assert row["unpriced_order_quantity"] == 2
    assert row["quantity"] == 0
    assert row["gross_profit"] is None


def test_inventory_unit_cost_falls_back_to_own_pricelist_price():
    assert resolve_inventory_unit_cost(125.0, 180.0) == (
        125.0,
        "catalog_cost",
    )
    assert resolve_inventory_unit_cost(None, 180.0) == (
        180.0,
        "own_pricelist_estimate",
    )
    assert resolve_inventory_unit_cost(0, 0) == (None, None)


def test_supplier_reliability_excludes_not_due_lines_from_rating():
    generated_at = now_moscow()
    created_at = generated_at - timedelta(days=10)
    rows = [
        SimpleNamespace(
            order_id=1,
            provider_id=10,
            provider_name="Reliable Parts",
            created_at=created_at,
            quantity=10,
            price=100,
            received_quantity=8,
            received_at=created_at + timedelta(days=4),
            max_delivery_day=7,
        ),
        SimpleNamespace(
            order_id=1,
            provider_id=10,
            provider_name="Reliable Parts",
            created_at=created_at,
            quantity=5,
            price=100,
            received_quantity=0,
            received_at=None,
            max_delivery_day=3,
        ),
        SimpleNamespace(
            order_id=2,
            provider_id=10,
            provider_name="Reliable Parts",
            created_at=generated_at - timedelta(days=1),
            quantity=4,
            price=100,
            received_quantity=0,
            received_at=None,
            max_delivery_day=5,
        ),
    ]

    result = _build_supplier_reliability(
        rows,
        generated_at=generated_at,
    )[0]

    assert result["order_count"] == 2
    assert result["line_count"] == 3
    assert result["evaluated_line_count"] == 2
    assert result["ordered_qty"] == 19
    assert result["evaluated_qty"] == 15
    assert result["received_qty"] == 8
    assert result["pending_qty"] == 11
    assert result["ordered_sum"] == 1900.0
    assert result["evaluated_sum"] == 1500.0
    assert result["received_sum"] == 800.0
    assert result["pending_sum"] == 1100.0
    assert result["fill_rate_pct"] == 53.3
    assert result["on_time_pct"] == 50.0
    assert result["late_line_count"] == 1
    assert result["avg_lead_days"] == 4.0

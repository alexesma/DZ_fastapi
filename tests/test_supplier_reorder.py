from datetime import timedelta
from decimal import Decimal

import pytest
from sqlalchemy import select

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.partner import (
    CustomerOrder,
    CustomerOrderItem,
    PriceList,
    PriceListAutoPartAssociation,
    SupplierOrder,
    SupplierOrderItem,
)
from dz_fastapi.models.user import User, UserRole, UserStatus
from dz_fastapi.services.customer_orders import _is_customer_order_ready_for_response
from dz_fastapi.services.supplier_order_responses import (
    ParsedSupplierResponseRow,
    _apply_parsed_rows_without_order_id,
    _build_full_document_items_payload,
    _split_overdelivered_payloads,
)


async def make_line(db, customer, provider, part, age, confirmed):
    order = CustomerOrder(
        customer_id=customer.id,
        received_at=now_moscow() - timedelta(hours=age),
        order_number=f"CLIENT-{age}",
        status="PROCESSED",
        items=[
            CustomerOrderItem(
                oem="A123",
                brand="TEST",
                row_index=1,
                requested_qty=4,
                ship_qty=4,
                requested_price=120,
                matched_price=80,
                supplier_id=provider.id,
                status="SUPPLIER",
                autopart_id=part.id,
            )
        ],
    )
    db.add(order)
    await db.flush()
    so = SupplierOrder(
        provider_id=provider.id,
        status="SENT",
        sent_at=now_moscow(),
        items=[
            SupplierOrderItem(
                quantity=4,
                price=80,
                confirmed_quantity=confirmed,
                received_quantity=0,
                customer_order_item_id=order.items[0].id,
                autopart_id=part.id,
                brand_name="TEST",
                oem_number="A123",
            )
        ],
    )
    db.add(so)
    await db.flush()
    return order, so


@pytest.mark.asyncio
@pytest.mark.parametrize("codes", ["cdefgh", "cdefghi", "cde"])
async def test_fifo_document(
    test_session, created_customers, created_providers, created_autopart, codes
):
    db = test_session
    provider = created_providers[0]
    _, late = await make_line(db, created_customers[0], provider, created_autopart, 1, 4)
    _, early = await make_line(db, created_customers[1], provider, created_autopart, 3, 4)
    early.items[0].received_quantity = 1
    await db.commit()
    rows = [
        ParsedSupplierResponseRow(
            "A123", "TEST", 2, 10, None, None, total_price_with_vat=20, marking_codes=["a", "b"]
        ),
        ParsedSupplierResponseRow(
            "A123",
            "TEST",
            6,
            10,
            None,
            None,
            total_price_with_vat=60.01,
            marking_codes=list(codes),
        ),
    ]
    _, count, _, mapped, unmatched = await _apply_parsed_rows_without_order_id(
        db,
        provider_id=provider.id,
        parsed_rows=rows,
        default_raw_status=None,
        default_normalized_status=None,
        date_from=now_moscow().date() - timedelta(days=2),
        document_mode=True,
    )
    assert count == 2 and not unmatched
    orders = {so.id: so for so in (early, late)}
    payload = _build_full_document_items_payload(
        applied_rows_by_order=mapped,
        all_orders_by_id=orders,
        unmatched_rows=[],
    )
    parts = _split_overdelivered_payloads(
        payload, {so.items[0].id: so.items[0] for so in orders.values()}
    )
    assert [(p["supplier_order_id"], p["received_quantity"]) for p in parts] == [
        (early.id, 2),
        (early.id, 1),
        (late.id, 4),
        (None, 1),
    ]
    assert sum(Decimal(str(p["total_price_with_vat"])) for p in parts) == Decimal("80.01")
    assert [code for p in parts for code in p["marking_codes"]] == list("ab" + codes)


@pytest.mark.asyncio
@pytest.mark.parametrize("confirmed", [0, 2])
async def test_reorder_approval(
    async_client,
    test_session,
    created_customers,
    created_providers,
    created_autopart,
    confirmed,
):
    db = test_session
    db.add(
        User(
            id=1,
            email="manager@example.org",
            password_hash="unused",
            role=UserRole.ADMIN,
            status=UserStatus.ACTIVE,
        )
    )
    customer, old = await make_line(
        db,
        created_customers[0],
        created_providers[0],
        created_autopart,
        1,
        confirmed,
    )
    prices = PriceList(
        provider_id=created_providers[1].id, is_active=True, date=now_moscow().date()
    )
    db.add(prices)
    await db.flush()
    db.add(
        PriceListAutoPartAssociation(
            pricelist_id=prices.id,
            autopart_id=created_autopart.id,
            price=90,
            quantity=5,
        )
    )
    await db.commit()
    url = f"/customer-orders/supplier-items/{old.items[0].id}/reorder"
    customer_id, old_id, provider_id = customer.id, old.id, created_providers[1].id
    preview = await async_client.get(url)
    assert preview.status_code == 200, preview.text
    assert len(preview.json()["offers"]) == 1
    body = dict(pricelist_id=prices.id, quantity=4 - confirmed, price=90, sale_price=120)
    stale = await async_client.post(url, json={**body, "price": 88})
    assert stale.status_code == 409
    import asyncio

    both = await asyncio.gather(*(async_client.post(url, json=body) for _ in range(2)))
    assert sorted(r.status_code for r in both) == [201, 409]
    done = next(r for r in both if r.status_code == 201)
    db.expire_all()
    new_order = await db.get(SupplierOrder, done.json()["order_id"])
    assert new_order.provider_id == provider_id and new_order.status == "NEW"
    original = await db.get(SupplierOrder, old_id)
    assert original.status == "SENT"
    detail = await async_client.get(f"/customer-orders/supplier/{old_id}")
    assert detail.status_code == 200, detail.text
    assert detail.json()["items"][0]["replacement_order_id"] == new_order.id
    lines = (
        await db.scalars(
            select(CustomerOrderItem).where(CustomerOrderItem.order_id == customer_id)
        )
    ).all()
    assert sum(i.requested_qty for i in lines) == sum(i.ship_qty for i in lines) == 4
    assert len(lines) == (2 if confirmed else 1)
    await db.refresh(customer, ["customer_id", "items"])
    assert not await _is_customer_order_ready_for_response(db, customer)

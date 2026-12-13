from datetime import timedelta

import pytest

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.partner import SUPPLIER_ORDER_STATUS, SupplierOrder
from dz_fastapi.services.order_attention import collect_order_attention


@pytest.mark.asyncio
async def test_attention_report_runs_against_real_schema(test_session, created_providers):
    provider = created_providers[0]
    now = now_moscow()
    test_session.add_all([
        SupplierOrder(
            provider_id=provider.id, status=SUPPLIER_ORDER_STATUS.ERROR,
            created_at=now - timedelta(hours=3), last_send_error="smtp down",
        ),
        SupplierOrder(
            provider_id=provider.id, status=SUPPLIER_ORDER_STATUS.NEW,
            created_at=now - timedelta(hours=30),
        ),
    ])
    await test_session.commit()

    data = await collect_order_attention(test_session, now=now)

    assert data["supplier_orders_failed"]["count"] == 1
    assert data["supplier_orders_failed"]["items"][0]["error"] == "smtp down"
    assert data["supplier_orders_unsent"]["count"] == 1
    assert data["supplier_orders_no_response"]["count"] == 0
    assert data["customer_replies_failed"]["count"] == 0
    assert data["supplier_price_changed"]["count"] == 0
    assert isinstance(data["providers_on_stub"]["items"], list)


@pytest.mark.asyncio
async def test_reserved_stock_queries_run_against_real_schema(test_session, created_providers):
    from dz_fastapi.models.partner import PriceList
    from dz_fastapi.services import customer_orders as service

    provider = created_providers[0]
    pricelist = PriceList(provider_id=provider.id, is_active=True, created_at=now_moscow())
    test_session.add(pricelist)
    await test_session.commit()
    supplier_offer = service.OfferRow(
        autopart_id=1, provider_id=provider.id, provider_config_id=None, quantity=5,
        price=1, supplier_price=1, is_own_price=False, pricelist_id=pricelist.id,
    )
    own_offer = service.OfferRow(
        autopart_id=2, provider_id=provider.id, provider_config_id=None, quantity=5,
        price=1, supplier_price=1, is_own_price=True, pricelist_id=pricelist.id,
    )

    reserved = await service._load_reserved_supplier_stock(
        test_session, {("A", "B"): supplier_offer, ("C", "D"): own_offer},
        exclude_order_id=1,
    )

    assert reserved == {}

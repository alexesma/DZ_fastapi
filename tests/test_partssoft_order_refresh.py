import pytest
from sqlalchemy import select

from dz_fastapi.models.partner import CustomerOrder, Provider
from dz_fastapi.models.partssoft import PartsSoftPriceSupplier
from dz_fastapi.services import partssoft_order_reconciliation as reconciliation
from dz_fastapi.services import partssoft_order_refresh as refresh
from dz_fastapi.services.partssoft_order_refresh import extract_item_state


def _remote_order(**item_overrides):
    item = {
        "id": 8101,
        "oem": "HDLJPJB021R",
        "make_name": "SAILING",
        "detail_name": "Стекло",
        "qnt": 3,
        "cost": "930.00",
        "price_id": 418,
        "status_id": 52,
        "qnt_ordered": 0,
        "qnt_income": None,
        "sys_info": {"visible_sup_logo": "GP30046"},
    }
    item.update(item_overrides)
    return {
        "id": 9101,
        "created_at": "2026-12-06T10:15:00+03:00",
        "customer_id": 711,
        "customer": {
            "id": 711,
            "login_or_email": "refresh-login-711",
            "compile_name": "Тест",
            "email": "refresh-711@example.com",
            "region_id": 77,
        },
        "order_items": [item],
    }


def test_extract_item_state_keeps_quantities_and_supplier_logo():
    state = extract_item_state(_remote_order(qnt_income=3)["order_items"][0])
    assert state["qnt_income"] == 3
    assert state["status_id"] == 52
    assert state["visible_sup_logo"] == "GP30046"
    assert "oem" not in state


@pytest.mark.asyncio
async def test_refresh_updates_item_state_and_assigns_supplier_by_price(
    test_session, monkeypatch
):
    holder = {"order": _remote_order()}

    async def fake_fetch_orders(_days, *, region_id=None):
        created = reconciliation._parse_datetime(holder["order"]["created_at"])
        return created, created, [holder["order"]]

    monkeypatch.setattr(reconciliation, "_fetch_orders", fake_fetch_orders)
    monkeypatch.setattr(refresh, "_fetch_orders", fake_fetch_orders)
    monkeypatch.setattr(reconciliation, "PARTSSOFT_API_AUTO_ORDER_ENABLED", False)

    imported = await reconciliation.sync_partssoft_orders(test_session)
    order = await test_session.get(CustomerOrder, imported["imported_order_ids"][0])
    await test_session.refresh(order, attribute_names=["items"])
    assert order.items[0].supplier_id is None

    provider = Provider(name="МоТехС-РУС тест")
    test_session.add(provider)
    await test_session.flush()

    first = await refresh.refresh_partssoft_orders(test_session)
    assert first["counts"]["new_prices"] == 1
    assert first["counts"]["supplier_unknown"] == 1
    await test_session.refresh(order.items[0])
    assert order.items[0].supplier_id is None
    assert order.items[0].external_state["qnt_income"] is None

    mapping = await test_session.scalar(
        select(PartsSoftPriceSupplier).where(PartsSoftPriceSupplier.price_id == 418)
    )
    mapping.provider_id = provider.id
    await test_session.commit()
    holder["order"] = _remote_order(qnt_ordered=3, qnt_income=3, status_id=60)

    second = await refresh.refresh_partssoft_orders(test_session)
    assert second["counts"]["supplier_assigned"] == 1
    assert second["counts"]["items_updated"] == 1
    await test_session.refresh(order.items[0])
    item = order.items[0]
    assert item.supplier_id == provider.id
    assert item.external_state["qnt_income"] == 3
    assert item.external_state["status_id"] == 60
    assert item.external_state_synced_at is not None

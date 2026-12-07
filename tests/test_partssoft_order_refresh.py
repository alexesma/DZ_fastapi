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


@pytest.mark.asyncio
async def test_receipt_items_link_to_partssoft_customer_items(test_session, monkeypatch):
    from dz_fastapi.models.partner import SupplierReceipt, SupplierReceiptItem
    from dz_fastapi.services.partssoft_receipt_link import (
        auto_link_receipt,
        find_partssoft_candidates,
        link_receipt_item_to_customer_item,
    )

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

    provider = Provider(name="МоТехС-РУС ссылки")
    test_session.add(provider)
    await test_session.flush()
    await refresh.refresh_partssoft_orders(test_session)
    mapping = await test_session.scalar(
        select(PartsSoftPriceSupplier).where(PartsSoftPriceSupplier.price_id == 418)
    )
    mapping.provider_id = provider.id
    await test_session.commit()
    await refresh.refresh_partssoft_orders(test_session)

    receipt = SupplierReceipt(provider_id=provider.id, document_number="УПД-1")
    test_session.add(receipt)
    await test_session.flush()
    good = SupplierReceiptItem(
        receipt_id=receipt.id, oem_number="HDLJPJB021R", brand_name="SAILING", received_quantity=3
    )
    other = SupplierReceiptItem(
        receipt_id=receipt.id, oem_number="NOPE-1", brand_name="SAILING", received_quantity=1
    )
    test_session.add_all([good, other])
    await test_session.commit()
    receipt = (
        await test_session.execute(
            select(SupplierReceipt).where(SupplierReceipt.id == receipt.id)
        )
    ).scalar_one()
    await test_session.refresh(receipt, attribute_names=["items"])

    candidates = await find_partssoft_candidates(test_session, receipt)
    assert list(candidates) == [good.id]
    assert candidates[good.id][0]["remaining"] == 3
    assert candidates[good.id][0]["fits"] is True

    assert await auto_link_receipt(test_session, receipt) == 1
    await test_session.refresh(good)
    assert good.customer_order_item_id == order.items[0].id
    # Остаток исчерпан: второй документ с тем же товаром уже не подходит.
    assert await find_partssoft_candidates(test_session, receipt) == {}

    await link_receipt_item_to_customer_item(
        test_session,
        receipt_id=receipt.id,
        receipt_item_id=good.id,
        customer_order_item_id=None,
    )
    await test_session.refresh(good)
    assert good.customer_order_item_id is None


@pytest.mark.asyncio
async def test_autofill_price_suppliers_uses_external_reference(test_session):
    from dz_fastapi.models.partner import ProviderExternalReference

    provider = Provider(name="Мотекс локальный")
    test_session.add(provider)
    await test_session.flush()
    test_session.add(
        ProviderExternalReference(
            provider_id=provider.id,
            source_system="PARTS_SOFT",
            external_supplier_id=909,
            is_active=True,
        )
    )
    await test_session.commit()

    result = await refresh.autofill_price_suppliers(test_session)
    assert result["counts"]["assigned"] == 1
    row = await test_session.scalar(
        select(PartsSoftPriceSupplier).where(PartsSoftPriceSupplier.price_id == 418)
    )
    assert row.provider_id == provider.id
    assert row.price_name == "МоТехС-РУС"

    # Повторный запуск ничего не меняет и не затирает ручной выбор.
    row.provider_id = None
    await test_session.commit()
    again = await refresh.autofill_price_suppliers(test_session)
    assert again["counts"].get("assigned") == 1


def test_price_list_config_out_splits_comma_joined_order_emails():
    from dz_fastapi.schemas.partner import _split_order_emails

    assert _split_order_emails(["IM@ixora-auto.ru,OrderRobot@ixora-auto.ru"]) == [
        "IM@ixora-auto.ru",
        "OrderRobot@ixora-auto.ru",
    ]
    assert _split_order_emails(["a@b.ru; c@d.ru", "e@f.ru"]) == ["a@b.ru", "c@d.ru", "e@f.ru"]
    assert _split_order_emails(None) is None


@pytest.mark.asyncio
async def test_refresh_does_not_assign_supplier_to_own_stock_items(test_session, monkeypatch):
    from dz_fastapi.models.partner import CUSTOMER_ORDER_ITEM_STATUS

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
    order.items[0].status = CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK
    provider = Provider(name="Сток тест")
    test_session.add(provider)
    await test_session.flush()
    test_session.add(PartsSoftPriceSupplier(price_id=418, provider_id=provider.id))
    await test_session.commit()

    await refresh.refresh_partssoft_orders(test_session)
    await test_session.refresh(order.items[0])
    assert order.items[0].supplier_id is None

"""Остаток Ozon берётся у кросса с наибольшим свободным количеством."""

from datetime import date
from types import SimpleNamespace

import pytest

from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.cross import AutoPartCross
from dz_fastapi.models.inventory import StockByLocation, Warehouse
from dz_fastapi.models.partner import PriceList, PriceListAutoPartAssociation
from dz_fastapi.services import ozon_auto_stock
from dz_fastapi.services.ozon_order_money import order_money, typical_logistics
from dz_fastapi.services.ozon_seller import finance_entries


async def test_stock_donor_picks_the_cross_with_most_stock(monkeypatch):
    stock = {1: None, 2: 58, 3: 4}

    async def group(session, autopart_id):
        return [1, 2, 3]

    async def free(session, autopart_id, warehouse_id):
        return stock[autopart_id]

    monkeypatch.setattr(ozon_auto_stock, "cross_group", group)
    monkeypatch.setattr(ozon_auto_stock, "part_available", free)

    assert await ozon_auto_stock.stock_donor(None, 1, 1) == (2, 58)

    stock.update({1: 58})
    assert await ozon_auto_stock.stock_donor(None, 1, 1) == (1, 58)

    stock.update({1: None, 2: None, 3: None})
    assert await ozon_auto_stock.stock_donor(None, 1, 1) == (1, None)


async def test_stock_of_a_cross_is_offered_for_the_linked_card(
    test_session, created_autopart, created_storage
):
    warehouse = Warehouse(name="FBS cross")
    test_session.add(warehouse)
    await test_session.flush()
    created_storage.warehouse_id = warehouse.id
    cross = AutoPart(
        brand_id=created_autopart.brand_id, oem_number="DZCROSS1", name="Кросс"
    )
    test_session.add(cross)
    await test_session.flush()
    test_session.add_all([
        AutoPartCross(
            source_autopart_id=created_autopart.id,
            cross_brand_id=cross.brand_id,
            cross_oem_number=cross.oem_number,
            cross_autopart_id=cross.id,
            is_bidirectional=True,
        ),
        StockByLocation(
            autopart_id=cross.id, storage_location_id=created_storage.id, quantity=58
        ),
    ])
    await test_session.commit()

    donor = await ozon_auto_stock.stock_donor(
        test_session, created_autopart.id, warehouse.id
    )

    assert donor == (cross.id, 58)


async def test_own_price_comes_from_the_latest_own_pricelist(
    test_session, created_autopart, created_providers
):
    provider = created_providers[0]
    provider.is_own_price = True
    for day, price in ((1, 40), (2, 52)):
        pricelist = PriceList(provider_id=provider.id, date=date(2026, 1, day))
        test_session.add(pricelist)
        await test_session.flush()
        test_session.add(PriceListAutoPartAssociation(
            pricelist_id=pricelist.id, autopart_id=created_autopart.id,
            quantity=1, price=price,
        ))
    await test_session.commit()

    assert await ozon_auto_stock.own_price(test_session, created_autopart.id) == 52


async def test_order_is_split_between_crosses_when_one_is_not_enough(monkeypatch):
    stock = {1: 3, 2: 5}

    async def group(session, autopart_id):
        return [1, 2]

    async def free(session, part_id, warehouse_id):
        return stock[part_id]

    monkeypatch.setattr(ozon_auto_stock, "cross_group", group)
    monkeypatch.setattr(ozon_auto_stock, "part_available", free)
    monkeypatch.setattr(ozon_auto_stock.settings, "ozon_stock_buffer", 0)

    assert await ozon_auto_stock.group_stock(None, 1, 1) == [(1, 3), (2, 5)]
    assert await ozon_auto_stock.allocate_stock(None, 1, 4, 1) == [(2, 4)]
    assert await ozon_auto_stock.allocate_stock(None, 1, 7, 1) == [(2, 5), (1, 2)]
    assert await ozon_auto_stock.allocate_stock(None, 1, 10, 1) == [(2, 5), (1, 5)]


def test_order_money_joins_accruals_to_posting_lines():
    entries = finance_entries([
        {
            "unit_number": "11-22-1", "total_amount": {"amount": "566.55", "currency": "RUB"},
            "posting": {"products": [{
                "sku": 7,
                "commission": {
                    "seller_price": {"amount": "1282"}, "sale_amount": {"amount": "900"},
                    "commission": {"amount": "-220.54"},
                },
                "delivery": {"services": [{"type_id": 32, "accrued": {"amount": "-112.91"}}]},
            }]},
        },
        {
            "unit_number": "11-22", "total_amount": {"amount": "-12.55"},
            "item_fees": {"fees": [
                {"sku": 7, "fees": [{"type_id": 1, "accrued": {"amount": "-12.55"}}]},
            ]},
        },
    ], {"32": "Логистика", "1": "Эквайринг"})
    product = {"sku": 7, "offer_id": "A", "quantity": 1, "price": "900"}
    postings = [
        (number, {"in_process_at": "2026-12-20T10:00:00Z", "order_number": order,
                  "products": [product]})
        for number, order in (("11-22-1", "11-22"), ("33-44-1", "33-44"))
    ]

    rows = order_money(
        postings, [("2026-12-21", entries)],
        date(2026, 12, 1), date(2026, 12, 31), date(2026, 12, 22),
    )

    assert [(row["posting_number"], row["state"], row["total"]) for row in rows] == [
        ("11-22-1", "accrued", 554.0), ("33-44-1", "waiting", None),
    ]
    assert [(line["label"], line["amount"]) for line in rows[0]["lines"]] == [
        ("Продали за", 900.0), ("Комиссия Ozon", -220.54),
        ("Логистика", -112.91), ("Эквайринг", -12.55),
    ]

    fee = {"posting_number": "33-44-1", "sku": 7, "amount": "-5", "label": "Логистика"}
    for status, state in (("delivering", "waiting"), ("cancelled", "debt")):
        postings[1][1]["status"] = status
        rows = order_money(
            postings[1:], [("2026-12-21", [fee])],
            date(2026, 12, 1), date(2026, 12, 31), date(2026, 12, 22),
        )
        assert (rows[0]["state"], rows[0]["total"]) == (state, -5.0)


async def test_wholesale_price_falls_back_to_a_priced_cross(monkeypatch):
    class Session:
        part = None

        async def execute(self, statement):
            part_id = next(iter(statement.compile().params.values()))
            row = SimpleNamespace(oem_number=f"OEM{part_id}", wholesale_price=0)
            return SimpleNamespace(one=lambda: row)

    async def group(session, autopart_id):
        return [1, 2, 3]

    async def price(session, part_id):
        return {3: 70}.get(part_id)

    monkeypatch.setattr(ozon_auto_stock, "cross_group", group)
    monkeypatch.setattr(ozon_auto_stock, "own_price", price)

    assert await ozon_auto_stock.wholesale_price(Session(), 1, None) == (70, "OEM3")


def test_typical_logistics_is_the_middle_of_past_sales():
    rows = [
        {"offer_id": "A", "state": "accrued", "quantity": 1,
         "lines": [{"label": "Логистика", "amount": -cost},
                   {"label": "Эквайринг", "amount": -3}]}
        for cost in (40, 100, 110, 190)
    ]

    assert typical_logistics(rows, "A") == {
        "usual_count": 4, "usual_min": 100, "usual_max": 110,
    }
    assert typical_logistics(rows, "B")["usual_count"] == 0


@pytest.mark.asyncio
async def test_pricelist_receipt_goes_to_unf_with_our_latest_price(
    test_session, created_autopart, created_providers
):
    from dz_fastapi.models.inventory import StockDocument, StockDocumentItem, StockDocumentType
    from dz_fastapi.services.one_c_outbox import build_stock_document_snapshot
    from dz_fastapi.services.ozon_price_receipt import REASON

    provider = created_providers[0]
    provider.is_own_price = True
    for day, price in ((1, 40), (2, 52)):
        pricelist = PriceList(provider_id=provider.id, date=date(2026, 1, day))
        test_session.add(pricelist)
        await test_session.flush()
        test_session.add(PriceListAutoPartAssociation(
            pricelist_id=pricelist.id, autopart_id=created_autopart.id,
            quantity=1, price=price,
        ))
    documents = []
    for reason in (REASON, "Излишки"):
        document = StockDocument(doc_type=StockDocumentType.MANUAL_RECEIPT, reason=reason)
        document.items = [StockDocumentItem(autopart_id=created_autopart.id, quantity=1)]
        test_session.add(document)
        documents.append(document)
    await test_session.commit()

    ours = await build_stock_document_snapshot(test_session, documents[0].id)
    other = await build_stock_document_snapshot(test_session, documents[1].id)

    assert float(ours["items"][0]["cost_price"]) == 52
    assert other["items"][0]["cost_price"] is None

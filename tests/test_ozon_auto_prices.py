from decimal import Decimal

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.ozon import OzonOfferLink, OzonRecord, OzonStockConfig
from dz_fastapi.services import ozon_auto_stock
from dz_fastapi.services.ozon_prices import publish_saved_prices
from dz_fastapi.services.ozon_seller import Dataset


class Client:
    def __init__(self):
        self.sent = []

    async def product_prices(self, offers):
        return [
            {"offer_id": offer, "price": {"price": 952, "currency_code": "RUB"}}
            for offer in offers
        ]

    async def set_prices(self, items):
        self.sent.extend(items)
        return [{"offer_id": item["offer_id"], "updated": True} for item in items]


async def test_sends_only_changed_prices_within_limit(test_session):
    for offer, price in (("send", "792"), ("same", "952"), ("jump", "79"), ("empty", None)):
        test_session.add(OzonRecord(
            account_id="1", dataset=Dataset.PRODUCTS.value, external_id=offer, payload={},
            status="", synced_at=now_moscow(),
            local_price=price and Decimal(price),
        ))
    await test_session.flush()
    client = Client()

    result = await publish_saved_prices(test_session, client, "1")

    assert [(row["offer_id"], row["price"]) for row in client.sent] == [("send", "792.00")]
    assert (result["sent"], result["unchanged"], result["failed"]) == (1, 1, [])
    assert [row["offer_id"] for row in result["held"]] == ["jump"]


async def test_kit_stock_view_counts_full_sets(test_session, monkeypatch):
    async def source(session, account):
        return ozon_auto_stock.StockSource("warehouse", None, frozenset())

    async def donor(session, part_id, warehouse_id):
        return part_id, {1: 70, 2: 9}[part_id]

    monkeypatch.setattr(ozon_auto_stock, "stock_source", source)
    monkeypatch.setattr(ozon_auto_stock, "stock_donor", donor)

    view = await ozon_auto_stock.kit_stock_view(test_session, "1", 10, [(1, 8), (2, 1)], 1)

    assert view["total"] == 8
    assert view["components"] == [(1, 70, 8), (2, 9, 1)]


async def test_all_offers_mode_takes_every_mapped_offer(test_session, created_autopart):
    test_session.add(OzonOfferLink(
        account_id="1", offer_id="mapped", autopart_id=created_autopart.id, vat_rate=0,
    ))
    test_session.add(OzonStockConfig(
        account_id="1", mode="warehouse", offer_ids=[], all_offers=True,
    ))
    await test_session.flush()

    source = await ozon_auto_stock.stock_source(test_session, "1")

    assert source.offers == {"mapped"}

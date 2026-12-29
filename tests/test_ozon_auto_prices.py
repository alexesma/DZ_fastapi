from decimal import Decimal

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.ozon import OzonRecord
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

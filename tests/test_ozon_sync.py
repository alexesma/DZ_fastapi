from contextlib import asynccontextmanager
from datetime import date
from decimal import Decimal

from sqlalchemy import select

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.ozon import OzonRecord
from dz_fastapi.models.partner import PriceList, PriceListAutoPartAssociation
from dz_fastapi.services import ozon_auto_stock, ozon_sync, process
from dz_fastapi.services.ozon_seller import Dataset


async def test_product_sync_keeps_saved_price(test_session, monkeypatch):
    for offer in ("kept", "gone"):
        test_session.add(OzonRecord(
            account_id="1", dataset=Dataset.PRODUCTS.value, external_id=offer, payload={},
            status="", synced_at=now_moscow(), local_price=Decimal("10"),
        ))
    await test_session.commit()

    class Client:
        async def load(self, dataset, start, end):
            return ["kept"]

    @asynccontextmanager
    async def seller(account):
        yield Client()

    monkeypatch.setattr(ozon_sync, "open_seller", seller)
    monkeypatch.setattr(ozon_sync, "compact_record", lambda dataset, item: (item, "", {}))

    await ozon_sync.sync_dataset(
        test_session, "1", Dataset.PRODUCTS, date(2026, 1, 1), date(2026, 1, 2),
    )

    rows = (await test_session.execute(
        select(OzonRecord.external_id, OzonRecord.local_price)
    )).all()
    assert [tuple(row) for row in rows] == [("kept", Decimal("10.00"))]


async def test_ready_kits_are_added_to_assembled_ones(
    test_session, monkeypatch, created_providers, created_autopart,
):
    pricelist = PriceList(provider_id=created_providers[0].id, date=date(2026, 1, 1))
    test_session.add(pricelist)
    await test_session.flush()
    test_session.add(PriceListAutoPartAssociation(
        pricelist_id=pricelist.id, autopart_id=created_autopart.id, quantity=17, price=1,
    ))
    await test_session.flush()

    async def group(session, part_id):
        return [part_id]

    async def nothing(session, part_id):
        return 0

    monkeypatch.setattr(ozon_auto_stock, "cross_group", group)
    monkeypatch.setattr(ozon_auto_stock, "unshipped_quantity", nothing)
    monkeypatch.setattr(process, "apply_provider_filters_to_dataframe", lambda df, *a, **k: df)
    monkeypatch.setattr(process, "_apply_provider_mailing_brand_whitelist", lambda df, c: df)

    total = await ozon_auto_stock.incoming_price_stock(
        test_session, None, pricelist.id, created_autopart.id, {},
        [(created_autopart.id, 8)],
    )

    assert total == 17 + 17 // 8

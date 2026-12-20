from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from sqlalchemy.ext.asyncio import async_sessionmaker

from dz_fastapi.core.time import MOSCOW_TZ, now_moscow
from dz_fastapi.models.inventory import Warehouse
from dz_fastapi.models.ozon import OzonOfferLink, OzonRecord
from dz_fastapi.models.partner import (
    STOCK_ORDER_STATUS,
    CustomerOrder,
    CustomerOrderItem,
    StockOrder,
    StockOrderItem,
)
from dz_fastapi.services import ozon_auto_stock as auto
from dz_fastapi.services.ozon_auto_stock import business_days_since, unshipped_quantity
from dz_fastapi.services.ozon_seller import Dataset


async def test_reserve_lasts_until_the_refusal_deadline(
    test_session, created_autopart, created_customers,
):
    async def order(received_at, quantity):
        customer_order = CustomerOrder(
            customer_id=created_customers[0].id, received_at=received_at,
        )
        item = CustomerOrderItem(
            order=customer_order, oem="A", brand="B", requested_qty=quantity, ship_qty=quantity,
        )
        stock_order = StockOrder(
            customer_id=created_customers[0].id, status=STOCK_ORDER_STATUS.NEW,
        )
        test_session.add_all([customer_order, item, stock_order])
        await test_session.flush()
        test_session.add(StockOrderItem(
            stock_order_id=stock_order.id, customer_order_item_id=item.id,
            autopart_id=created_autopart.id, quantity=quantity,
        ))
        await test_session.commit()

    friday = datetime(2026, 12, 18, 16, 0, tzinfo=MOSCOW_TZ)
    await order(friday - timedelta(days=30), 100)  # старый, давно отгружен
    await order(friday, 3)
    await order(friday + timedelta(days=1), 2)  # суббота

    async def reserved(moment):
        return await unshipped_quantity(test_session, created_autopart.id, now=moment)

    monday = friday + timedelta(days=3)
    assert await reserved(monday.replace(hour=20)) == 5
    assert await reserved(monday.replace(hour=21)) == 0


def test_holidays_do_not_age_the_source_pricelist():
    new_year = datetime(2026, 12, 31).date()
    assert business_days_since(new_year, datetime(2027, 1, 11).date()) == 1


async def test_stale_price_freezes_stock_before_zeroing(
    test_session, created_autopart, monkeypatch,
):
    today = now_moscow().date()
    age = {"days": 2}
    sent, warnings = [], []

    def price_date():
        day = today
        while business_days_since(day, today) < age["days"]:
            day -= timedelta(days=1)
        return day

    async def fake_price(session, config_id):
        return SimpleNamespace(), SimpleNamespace(id=1, date=price_date()), "Прайс устарел"

    async def fake_warn(session, **kwargs):
        warnings.append(kwargs["title"])

    class Client:
        async def set_stock(self, offer_id, warehouse_id, stock):
            sent.append(stock)

    @asynccontextmanager
    async def fake_seller(account):
        yield Client()

    async def fake_source(session, account):
        return auto.StockSource("pricelist", 1, frozenset({"A-1"}))

    warehouse = Warehouse(name="Ozon hold test", is_active=True)
    test_session.add(warehouse)
    await test_session.flush()
    moment = datetime.now(timezone.utc)
    for dataset, key in (("sync-state", Dataset.FBS.value), (Dataset.WAREHOUSES.value, "7")):
        test_session.add(OzonRecord(
            account_id="1", dataset=dataset, external_id=key, status="", payload={},
            synced_at=moment,
        ))
    test_session.add(OzonOfferLink(
        account_id="1", offer_id="A-1", autopart_id=created_autopart.id, vat_rate=0,
    ))
    await test_session.commit()
    for name, value in (
        ("ozon_allow_stock_writes", True), ("ozon_remote_warehouse_id", 7),
        ("ozon_fbs_warehouse_id", warehouse.id),
    ):
        monkeypatch.setattr(auto.settings, name, value)
    monkeypatch.setattr(auto, "incoming_price", fake_price)
    monkeypatch.setattr(auto, "notify_admin_all", fake_warn)
    monkeypatch.setattr(auto, "open_seller", fake_seller)
    monkeypatch.setattr(auto, "stock_source", fake_source)
    factory = async_sessionmaker(test_session.bind, expire_on_commit=False)
    app = SimpleNamespace(state=SimpleNamespace(session_factory=factory))

    await auto.publish_ozon_stock(app, "1")
    assert sent == [] and warnings == ["Ozon: остатки заморожены"]

    age["days"] = 3
    await auto.publish_ozon_stock(app, "1")
    assert sent == [0] and warnings[-1] == "Ozon: остатки обнуляются"

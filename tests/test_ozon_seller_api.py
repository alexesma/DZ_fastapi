import json
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from io import BytesIO

import httpx
import pytest
from openpyxl import load_workbook
from pydantic import SecretStr
from sqlalchemy import func, select, update

from dz_fastapi.api.ozon import daily_accruals, ozon_deductions
from dz_fastapi.core.config import settings
from dz_fastapi.main import app
from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.finance import BankAccount, BankStatement, BankTransaction, BankTxnDirection
from dz_fastapi.models.inventory import (
    MarkingCodeStatus,
    ProductMarkingCode,
    ReserveStatus,
    ShipmentDocument,
    ShipmentDocumentStatus,
    StockByLocation,
    StockDocument,
    StockLot,
    StockReserve,
    SyncStatus,
    Warehouse,
)
from dz_fastapi.models.ozon import OzonFulfillment, OzonOfferLink, OzonRecord
from dz_fastapi.models.partner import (
    CustomerOrder,
    CustomerOrderItem,
    CustomerPriceList,
    CustomerPriceListConfig,
    CustomerPriceListExportRow,
    PriceList,
    PriceListAutoPartAssociation,
    StockOrderItem,
)
from dz_fastapi.models.settings import CompanyProfile
from dz_fastapi.models.user import User
from dz_fastapi.services import ozon_batch
from dz_fastapi.services.bank_statement_parser import parse_1c_exchange
from dz_fastapi.services.ozon_automation import run_ozon_fbs_task, run_ozon_stock_task
from dz_fastapi.services.ozon_carriage import process_carriage
from dz_fastapi.services.ozon_seller import MOSCOW, finance_entries
from dz_fastapi.services.ozon_sync import sync_ozon_orders_task


@pytest.fixture
def ozon_mock(monkeypatch):
    handler = None
    original_client = httpx.AsyncClient
    monkeypatch.setattr(settings, "ozon_client_id", "123")
    monkeypatch.setattr(settings, "ozon_api_key", SecretStr("test-api-key"))
    monkeypatch.setattr(settings, "ozon_allow_stock_writes", False)

    def send(request):
        assert request.url.host == "api-seller.ozon.ru"
        assert request.headers["Client-Id"] == settings.ozon_client_id
        assert request.headers["Api-Key"] == "test-api-key"
        if request.url.path == "/v3/product/info/list" and not getattr(handler, "images", False):
            return httpx.Response(200, json={"items": []})
        return handler(request.url.path, json.loads(request.content) if request.content else None)

    def configure(func):
        nonlocal handler
        handler = func

    def fake_client(**kwargs):
        return original_client(transport=httpx.MockTransport(send), **kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", fake_client)
    return configure


async def test_fbs_sync_is_idempotent_and_account_scoped(async_client, ozon_mock, monkeypatch):
    called = []
    first_status = "awaiting_packaging"

    def handler(path, data):
        assert path == "/v4/posting/fbs/list"
        called.append(data.get("cursor"))
        if data.get("cursor"):
            assert data["cursor"] == "next"
            return httpx.Response(
                200,
                json={
                    "postings": [{
                        "posting_number": "002", "status": "delivered",
                        "in_process_at": "2026-12-03T20:59:59Z",
                    }],
                    "has_next": False,
                },
            )
        return httpx.Response(
            200,
            json={
                "postings": [
                    {
                        "posting_number": "001",
                        "status": first_status,
                        "cancellation": {
                            "cancellation_initiator": "Клиент",
                            "cancel_reason": "Покупатель передумал",
                            "extra": "не сохраняется",
                        },
                        "created_at": "2026-12-03T21:00:00Z",
                        "in_process_at": "2026-12-03T20:00:00Z",
                        "customer": {"name": "hidden"},
                        "products": [{"sku": 100, "offer_id": "DZ-01", "quantity": 2}],
                    }
                ],
                "has_next": True,
                "cursor": "next",
            },
        )

    ozon_mock(handler)
    endpoint = "/ozon/sync/fbs"
    assert (await async_client.post(endpoint, json={})).json()["count"] == 2
    first_status = "delivering"
    assert (await async_client.post(endpoint, json={})).status_code == 200
    assert called == [None, "next", None, "next"]
    rows = (await async_client.get("/ozon/records/fbs?status=delivering")).json()
    assert rows["total"] == 1
    assert rows["items"][0]["id"] == "001"
    assert "customer" not in rows["items"][0]["data"]
    path = "/ozon/records/fbs"
    filtered = await async_client.get(f"{path}?date_field=created&date_from=2026-12-04")
    assert [row["id"] for row in filtered.json()["items"]] == ["001"]
    assert filtered.json()["statuses"] == ["delivered", "delivering"]
    ordered = await async_client.get(f"{path}?sort=created&direction=asc")
    assert [row["id"] for row in ordered.json()["items"]] == ["002", "001"]
    first_status = "cancelled"
    assert (await async_client.post(endpoint, json={})).status_code == 200
    cancelled = (await async_client.get(f"{path}?status=cancelled")).json()["items"][0]
    assert cancelled["data"]["cancellation"] == {
        "cancellation_initiator": "Клиент",
        "cancel_reason": "Покупатель передумал",
    }
    monkeypatch.setattr(settings, "ozon_client_id", "321")
    assert (await async_client.get("/ozon/records/fbs")).json()["total"] == 0


async def test_broken_pagination_writes_no_orders(async_client, ozon_mock):
    ozon_mock(
        lambda *_: httpx.Response(
            200,
            json={
                "postings": [{"posting_number": "001"}],
                "cursor": "repeat",
                "has_next": True,
            },
        )
    )
    assert (await async_client.post("/ozon/sync/fbs", json={})).status_code == 502
    assert (await async_client.get("/ozon/records/fbs")).json()["total"] == 0


async def test_product_stock_filters_and_sort_work_before_pagination(async_client, ozon_mock):
    def seller_stock(path, data):
        assert path == "/v4/product/info/stocks"
        return httpx.Response(200, json={"items": [
            {"offer_id": "P1", "stocks": [
                {"type": "fbs", "present": 12, "reserved": 3},
                {"source": "FBS", "present": 4, "reserved": 2},
                {"type": "fbo", "present": 2, "reserved": 2},
            ]},
            {"offer_id": "P2", "stocks": [
                {"type": "fbo", "present": 7, "reserved": 1},
                {"type": "fbs", "present": 1, "reserved": 3},
            ]},
            {"offer_id": "P3", "stocks": [
                {"type": "fbo", "present": 5, "reserved": 2},
                {"type": "rfbs", "present": 30, "reserved": 1},
            ]},
            {"offer_id": "P4", "stocks": [{"type": "fbs", "present": 4, "reserved": 1}]},
        ], "cursor": ""})

    ozon_mock(seller_stock)
    assert (await async_client.post("/ozon/sync/products", json={})).status_code == 200
    path = "/ozon/records/products"
    ordered = (await async_client.get(f"{path}?sort=stock_fbs&direction=asc")).json()["items"]
    assert [row["id"] for row in ordered] == ["P2", "P4", "P1", "P3"]
    assert ordered[2]["data"]["stock_by_scheme"]["fbs"] == {
        "present": 16, "reserved": 5, "available": 11,
    }
    assert "fbs" not in ordered[3]["data"]["stock_by_scheme"]
    page = (await async_client.get(f"{path}?sort=stock_fbo&direction=desc&limit=1&offset=1")).json()
    assert page["total"] == 4 and [row["id"] for row in page["items"]] == ["P3"]
    both = (await async_client.get(f"{path}?stock_fbo=in_stock&stock_fbs=out_of_stock")).json()
    assert both["total"] == 1 and both["items"][0]["id"] == "P2"
    unknown = (await async_client.get(f"{path}?stock_fbs=unknown")).json()
    assert [row["id"] for row in unknown["items"]] == ["P3"]


async def test_stock_write_requires_flag_and_audits_confirmation(
    async_client,
    ozon_mock,
    monkeypatch,
):
    change = {"offer_id": "P", "warehouse_id": "123456789012345678", "stock": 0}
    assert (await async_client.post("/ozon/stock", json=change)).status_code == 403
    monkeypatch.setattr(settings, "ozon_allow_stock_writes", True)
    assert (await async_client.post("/ozon/stock", json=change)).status_code == 422
    confirmed = False

    def handler(path, body):
        if path == "/v4/product/info/stocks":
            return httpx.Response(200, json={"items": [{"offer_id": "P", "product_id": 42}]})
        if path == "/v2/warehouse/list":
            return httpx.Response(
                200,
                json={
                    "warehouses": [
                        {"warehouse_id": int(change["warehouse_id"]), "name": "Main"},
                    ],
                    "has_next": False,
                },
            )
        assert path == "/v2/products/stocks"
        assert body == {"stocks": [{**change, "warehouse_id": int(change["warehouse_id"])}]}
        return httpx.Response(200, json={"result": [{"updated": confirmed}]})

    ozon_mock(handler)
    for dataset in ("products", "warehouses"):
        assert (await async_client.post(f"/ozon/sync/{dataset}", json={})).status_code == 200
    warehouses = await async_client.get("/ozon/records/warehouses?q=mai")
    assert [row["id"] for row in warehouses.json()["items"]] == [change["warehouse_id"]]
    exact = await async_client.get("/ozon/records/warehouses?q=mai&exact=true")
    assert exact.json()["total"] == 0
    assert (await async_client.post("/ozon/stock", json=change)).status_code == 502
    confirmed = True
    assert (await async_client.post("/ozon/stock", json=change)).json() == {"updated": True}
    rows = (await async_client.get("/ozon/records/stock")).json()["items"]
    assert [row["status"] for row in rows] == ["updated", "unconfirmed"]


@pytest.mark.no_auth_override
async def test_ozon_requires_authentication(async_client):
    assert (await async_client.get("/ozon/status")).status_code == 401


def test_finance_entries_keep_currency_and_exact_amount():
    rows = finance_entries(
        [
            {
                "posting": {
                    "posting_number": "001",
                    "products": [
                        {
                            "sku": 42,
                            "commission": {"seller_price": {"amount": "10.10", "currency": "RUB"}},
                            "delivery": {"services": [{"type_id": 12, "accrued": "-0.012"}]},
                        }
                    ],
                }
            },
            {"non_item_fee": {"type_id": 999, "accrued": "0"}},
        ],
        {"12": "Логистика"},
    )
    assert [row["amount"] for row in rows] == [
        {"amount": "10.10", "currency": "RUB"},
        "-0.012",
        "0",
    ]
    assert rows[1]["label"] == "Логистика"
    assert rows[1]["posting_number"] == "001"
    assert "999" in rows[2]["label"]


async def test_returns_use_last_id_and_keep_status(async_client, ozon_mock):
    def handler(path, data):
        assert path == "/v1/returns/list"
        assert set(data["filter"]["visual_status_change_moment"]) == {"time_from", "time_to"}
        if not data.get("last_id"):
            return httpx.Response(
                200,
                json={
                    "returns": [{"id": 73, "posting_number": "FBS-1"}],
                    "has_next": True,
                },
            )
        assert data["last_id"] == 73
        return httpx.Response(
            200,
            json={
                "returns": [{"id": 74, "visual": {"status": {"display_name": "В пути"}}}],
                "has_next": False,
            },
        )

    ozon_mock(handler)
    result = await async_client.post("/ozon/sync/returns", json={})
    assert result.json()["count"] == 2
    rows = (await async_client.get("/ozon/records/returns?status=В%20пути")).json()["items"]
    assert [row["id"] for row in rows] == ["74"]


async def test_cash_flow_reads_separate_pages_and_links_payments(async_client, ozon_mock):
    def handler(path, data):
        assert path == "/v1/finance/cash-flow-statement/list"
        assert data["page_size"] == 1
        period = {"id": data["page"], "begin": "2026-01-01", "end": "2026-01-15"}
        return httpx.Response(
            200,
            json={
                "result": {
                    "page_count": 2,
                    "cash_flows": [{"period": period, "orders_amount": 2351.22}],
                    "details": {
                        "period": period,
                        "payments": [{"payment": 0, "currency_code": "RUB"}],
                    },
                }
            },
        )

    ozon_mock(handler)
    result = await async_client.post("/ozon/sync/cash-flow", json={})
    assert result.json()["count"] == 2
    rows = (await async_client.get("/ozon/records/cash-flow")).json()["items"]
    assert rows[0]["data"]["orders_amount"] == "2351.22"
    assert rows[0]["data"]["payments"] == [{"payment": 0, "currency_code": "RUB"}]


async def test_auto_sync_continues_when_one_order_scheme_fails(async_client, ozon_mock):
    def handler(path, data):
        if path == "/v4/posting/fbs/list":
            return httpx.Response(403, json={"message": "no access"})
        if path == "/v3/posting/fbo/list":
            assert data["offset"] == 0
            return httpx.Response(
                200,
                json={
                    "result": [{"posting_number": "FBO-1", "status": "delivered"}],
                },
            )
        assert path == "/v1/returns/list"
        return httpx.Response(200, json={"returns": [{"id": 5}], "has_next": False})

    ozon_mock(handler)
    await sync_ozon_orders_task(app)
    assert (await async_client.get("/ozon/records/fbs")).json()["total"] == 0
    assert (await async_client.get("/ozon/records/fbo")).json()["total"] == 1
    assert (await async_client.get("/ozon/records/returns")).json()["total"] == 1


@pytest.mark.parametrize(
    ("with_mark", "cancelled", "automatic"),
    [(False, False, False), (True, False, False), (False, True, False), (True, False, True)],
)
async def test_fbs_order_full_local_handoff(
    with_mark,
    cancelled,
    automatic,
    async_client,
    ozon_mock,
    monkeypatch,
    test_session,
    created_customers,
    created_autopart,
    created_storage,
):
    test_session.add(User(id=1, email="ozon-test@example.com", password_hash="test"))
    warehouse = Warehouse(name="FBS test")
    test_session.add(warehouse)
    await test_session.flush()
    created_storage.warehouse_id = warehouse.id
    test_session.add(
        StockByLocation(
            autopart_id=created_autopart.id,
            storage_location_id=created_storage.id,
            quantity=2,
        )
    )
    ki = "010460000000001721BOXSCAN000001"
    full = ki + "\x1d91abcd\x1d92EncodedTail"
    if with_mark:
        lot = StockLot(
            autopart_id=created_autopart.id,
            storage_location_id=created_storage.id,
            initial_quantity=2,
            remaining_quantity=2,
        )
        test_session.add(lot)
        await test_session.flush()
        test_session.add(
            ProductMarkingCode(
                code=ki,
                status=MarkingCodeStatus.IN_STOCK,
                autopart_id=created_autopart.id,
                stock_lot_id=lot.id,
                storage_location_id=created_storage.id,
                warehouse_id=warehouse.id,
            )
        )
    await test_session.commit()
    if automatic:
        for name, value in {
            "ozon_auto_sync": True,
            "ozon_auto_fbs": True,
            "ozon_remote_warehouse_id": 111,
            "ozon_fbs_customer_id": created_customers[0].id,
            "ozon_fbs_warehouse_id": warehouse.id,
        }.items():
            monkeypatch.setattr(settings, name, value)
    status = "awaiting_packaging"
    products = [
        {"offer_id": "P", "sku": 99, "quantity": 1, "price": "120.00", "currency_code": "RUB"}
    ]

    transferred_marks = []
    marks_accepted = False
    mismatch = False

    def handler(path, data):
        if path == "/v4/product/info/stocks":
            return httpx.Response(200, json={"items": [{"offer_id": "P"}]})
        posting = {
            "posting_number": "FBS-1",
            "status": status,
            "products": products,
            "tpl_integration_type": "ozon",
            "delivery_method": {"warehouse_id": 111},
        }
        if path == "/v4/posting/fbs/list":
            return httpx.Response(200, json={"postings": [posting], "has_next": False})
        if path == "/v3/posting/fbs/get":
            if with_mark:
                posting["requirements"] = {"products_requiring_mandatory_mark": ["99"]}
                if transferred_marks and status == "delivering":
                    posting["product_exemplars"] = {"products": transferred_marks}
                    if mismatch:
                        posting["product_exemplars"] = {"products": []}
            return httpx.Response(200, json={"result": posting})
        if path == "/v6/fbs/posting/product/exemplar/create-or-get":
            return httpx.Response(
                200,
                json={
                    "posting_number": "FBS-1",
                    "products": [
                        {
                            "product_id": 99,
                            "is_mandatory_mark_needed": True,
                            "exemplars": [{"exemplar_id": 20}],
                        },
                    ],
                },
            )
        if path == "/v6/fbs/posting/product/exemplar/set":
            transferred_marks.extend(data["products"])
            assert data["products"] == [
                {
                    "product_id": 99,
                    "exemplars": [
                        {
                            "exemplar_id": 20,
                            "marks": [{"mark": full, "mark_type": "mandatory_mark"}],
                        },
                    ],
                }
            ]
            return httpx.Response(200, json={})
        if path == "/v5/fbs/posting/product/exemplar/status":
            return httpx.Response(
                200,
                json={
                    "posting_number": "FBS-1",
                    "products": transferred_marks,
                    "status": "ship_available" if marks_accepted else "validation_in_process",
                },
            )
        if path == "/v2/posting/fbs/package-label":
            assert data == {"posting_number": ["FBS-1"]}
            return httpx.Response(200, content=b"%PDF-label")
        if path == "/v1/returns/list":
            return httpx.Response(
                200,
                json={
                    "returns": [
                        {
                            "id": 20,
                            "posting_number": "FBS-1",
                            "schema": "Fbs",
                            "product": {"sku": 99, "quantity": 1},
                        }
                    ],
                    "has_next": False,
                },
            )
        assert path == "/v4/posting/fbs/ship"
        assert data["packages"] == [{"products": [{"product_id": 99, "quantity": 1}]}]
        return httpx.Response(200, json={"result": ["FBS-1"]})

    ozon_mock(handler)
    for dataset in ("fbs", "products"):
        assert (await async_client.post(f"/ozon/sync/{dataset}", json={})).status_code == 200
    assert (
        await async_client.put(
            "/ozon/offers/P",
            json={
                "autopart_id": created_autopart.id,
                "vat_rate": "22.00",
            },
        )
    ).status_code == 200
    root = "/ozon/fbs/FBS-1"
    if automatic:
        await run_ozon_fbs_task(app)
        rows = (await async_client.get("/ozon/records/fbs")).json()["items"]
        assert rows[0]["workflow"]["order_id"]
    params = {"customer_id": created_customers[0].id, "warehouse_id": warehouse.id}
    loaded = await async_client.post(f"{root}/import", json=params)
    assert loaded.status_code == 200, loaded.text
    order_id = loaded.json()["order_id"]
    assert (await async_client.post(f"{root}/import", json=params)).json()["order_id"] == order_id
    stock_item_id = await test_session.scalar(
        select(StockOrderItem.id)
        .join(CustomerOrderItem, CustomerOrderItem.id == StockOrderItem.customer_order_item_id)
        .where(CustomerOrderItem.order_id == order_id)
    )
    assembly = "/customer-orders/assembly"
    printed = await async_client.post(
        f"{assembly}/own-labels/print",
        json={"stock_item_ids": [stock_item_id]},
    )
    assert printed.status_code == 200, printed.text
    confirmation = await async_client.post(
        f"{assembly}/own-labels/confirm",
        json={"label_ids": [row["id"] for row in printed.json()]},
    )
    assert confirmation.status_code == 200, confirmation.text
    if automatic:
        await run_ozon_fbs_task(app)
        rows = (await async_client.get("/ozon/records/fbs")).json()["items"]
        assert rows[0]["workflow"]["shipment_id"]
    draft = await async_client.post(f"{root}/draft")
    assert draft.status_code == 200, draft.text
    shipment_id = draft.json()["shipment_id"]
    boxes = f"{assembly}/realizations/{shipment_id}/boxes"
    box = await async_client.post(boxes)
    assert box.status_code == 201, box.text
    box_url = f"{boxes}/{box.json()['id']}"
    scanned = await async_client.post(f"{box_url}/scan", json={"code": created_autopart.barcode})
    assert scanned.status_code == 200, scanned.text
    if with_mark:
        marked = await async_client.post(f"{box_url}/scan", json={"code": full})
        assert marked.status_code == 200, marked.text
    assert (await async_client.post(f"{box_url}/seal")).status_code == 200
    if cancelled:
        assert (await async_client.post(f"{root}/cancel-local")).status_code == 409
        status = "cancelled"
        assert (await async_client.post(f"{root}/cancel-local")).json()["state"] == "cancelled"
        assert await test_session.scalar(select(StockReserve.status)) == ReserveStatus.RELEASED
        assert await test_session.scalar(select(StockByLocation.quantity)) == 2
        return
    generic_post = await async_client.post(f"/inventory/shipments/{shipment_id}/post/")
    assert generic_post.status_code == 400
    assert (await async_client.post(f"{root}/assemble")).status_code == 403
    monkeypatch.setattr(settings, "ozon_allow_fbs_assembly", True)
    if automatic:
        await run_ozon_fbs_task(app)
        rows = (await async_client.get("/ozon/records/fbs")).json()["items"]
        assert rows[0]["workflow"]["state"] == "marks_pending"
        marks_accepted = True
        await run_ozon_fbs_task(app)
        rows = (await async_client.get("/ozon/records/fbs")).json()["items"]
        assert rows[0]["workflow"]["state"] == "pending"
    else:
        if with_mark:
            upload = await async_client.post(f"{root}/assemble")
            assert upload.status_code == 200, upload.text
            assert upload.json()["state"] == "marks_pending"
            assert (await async_client.post(f"{root}/assemble")).status_code == 409
            marks_accepted = True
        assembled = await async_client.post(f"{root}/assemble")
        assert assembled.status_code == 200, assembled.text
        assert assembled.json()["state"] == "pending"
    assert (await async_client.post(f"{root}/assemble")).status_code == 409
    assert (await async_client.post(f"{root}/confirm")).status_code == 409
    status = "delivering"
    assert (await async_client.get(f"{root}/label")).content == b"%PDF-label"
    if with_mark:
        mismatch = True
        assert (await async_client.post(f"{root}/confirm")).status_code == 409
        mismatch = False
    if automatic:
        await run_ozon_fbs_task(app)
        rows = (await async_client.get("/ozon/records/fbs")).json()["items"]
        assert rows[0]["workflow"]["state"] == "handoff"
    done = await async_client.post(f"{root}/confirm")
    assert done.status_code == 200, done.text
    assert done.json()["state"] == "handoff"
    assert (await async_client.post(f"{root}/confirm")).json()["state"] == "handoff"
    assert await test_session.scalar(select(StockByLocation.quantity)) == 1
    assert (await async_client.post("/ozon/sync/returns", json={})).status_code == 200
    if automatic:
        await run_ozon_fbs_task(app)
        rows = (await async_client.get("/ozon/records/returns")).json()["items"]
        assert rows[0]["workflow"]["return_id"]
    returned = await async_client.post("/ozon/returns/20/draft")
    assert returned.status_code == 200, returned.text
    assert (await async_client.post("/ozon/returns/20/draft")).json() == returned.json()
    assert await test_session.scalar(select(StockByLocation.quantity)) == 1
    return_url = f"/inventory/customer-returns/{returned.json()['return_id']}"
    for action in ("approve", "ship"):
        response = await async_client.post(f"{return_url}/{action}/")
        assert response.status_code == 200, response.text
    return_doc = (await async_client.get(f"{return_url}/")).json()
    scans = {str(return_doc["items"][0]["id"]): [full]} if with_mark else {}
    received = await async_client.post(f"{return_url}/confirm/", json=scans)
    assert received.status_code == 200, received.text
    assert await test_session.scalar(select(func.sum(StockByLocation.quantity))) == 2


async def test_payout_link_checks_bank_payment_and_report_changes(
    async_client,
    ozon_mock,
    test_session,
):
    test_session.add(User(id=1, email="ozon-payout@example.com", password_hash="test"))
    day = date(2026, 1, 15)
    statement = BankStatement(period_from=day, period_to=day)
    txn = BankTransaction(
        statement=statement,
        value_date=day,
        currency="RUB",
        amount=Decimal("101.14"),
        direction=BankTxnDirection.INCOMING,
        counterparty_inn="1234567890",
    )
    test_session.add(txn)
    await test_session.commit()
    amount = "101.14"

    def handler(path, data):
        assert path == "/v1/finance/cash-flow-statement/list"
        period = {"id": 13, "begin": "2026-01-01", "end": "2026-01-15"}
        return httpx.Response(
            200,
            json={
                "result": {
                    "page_count": 1,
                    "cash_flows": [{"period": period}],
                    "details": {
                        "period": period,
                        "payments": [{"payment": amount, "currency_code": "RUB"}],
                    },
                }
            },
        )

    ozon_mock(handler)
    assert (await async_client.post("/ozon/sync/cash-flow", json={})).status_code == 200
    root = "/ozon/payout/13/0"
    assert (await async_client.get(f"{root}/candidates?payer_inn=1234567890")).json()[0][
        "id"
    ] == txn.id
    assert (
        await async_client.post(
            f"{root}/match",
            json={
                "transaction_id": txn.id,
                "payer_inn": "1234567891",
            },
        )
    ).status_code == 409
    params = {"transaction_id": txn.id, "payer_inn": "1234567890"}
    for _ in range(2):
        assert (await async_client.post(f"{root}/match", json=params)).status_code == 200
    assert (await async_client.get(f"{root}/candidates?payer_inn=1234567890")).json() == []
    clear = f"{root}/match?transaction_id={txn.id}"
    assert (await async_client.delete(clear)).status_code == 409
    amount = "102.01"
    assert (await async_client.post("/ozon/sync/cash-flow", json={})).status_code == 200
    assert (await async_client.post(f"{root}/match", json=params)).status_code == 409
    rows = (await async_client.get("/ozon/records/cash-flow")).json()["items"]
    assert rows[0]["workflow"]["0"]["changed"] is True
    assert (await async_client.delete(clear)).json() == {"cleared": True}
    assert (await async_client.delete(clear)).json() == {"cleared": False}


@pytest.mark.parametrize("remote_status", ["awaiting_packaging", "awaiting_deliver"])
async def test_auto_fbs_import_requires_matching_remote_warehouse(
    async_client,
    ozon_mock,
    monkeypatch,
    test_session,
    created_customers,
    created_autopart,
    remote_status,
):
    warehouse = Warehouse(name="FBS auto")
    test_session.add(warehouse)
    await test_session.commit()
    monkeypatch.setattr(settings, "ozon_auto_sync", True)
    monkeypatch.setattr(settings, "ozon_auto_fbs", True)
    monkeypatch.setattr(settings, "ozon_remote_warehouse_id", 111)
    monkeypatch.setattr(settings, "ozon_fbs_customer_id", created_customers[0].id)
    monkeypatch.setattr(settings, "ozon_fbs_warehouse_id", warehouse.id)
    data = {
        "posting_number": "AUTO-FBS",
        "tpl_integration_type": "ozon",
        "status": remote_status,
        "products": [
            {"offer_id": "P", "sku": 99, "quantity": 1, "price": "120", "currency_code": "RUB"}
        ],
    }
    warehouse_id = 222

    def handler(path, payload):
        if path == "/v4/product/info/stocks":
            return httpx.Response(200, json={"items": [{"offer_id": "P"}]})
        if path == "/v4/posting/fbs/list":
            return httpx.Response(200, json={"postings": [data], "has_next": False})
        assert path == "/v3/posting/fbs/get"
        assert payload["posting_number"] == "AUTO-FBS"
        return httpx.Response(
            200,
            json={
                "result": {
                    **data,
                    "delivery_method": {"warehouse_id": warehouse_id},
                }
            },
        )

    ozon_mock(handler)
    for dataset in ("fbs", "products"):
        assert (await async_client.post(f"/ozon/sync/{dataset}", json={})).status_code == 200
    assert (
        await async_client.put(
            "/ozon/offers/P",
            json={
                "autopart_id": created_autopart.id,
                "vat_rate": "22.00",
            },
        )
    ).status_code == 200
    await run_ozon_fbs_task(app)
    item = (await async_client.get("/ozon/records/fbs")).json()["items"][0]
    assert item["workflow"] is None
    assert "другому складу" in item["workflow_error"]

    warehouse_id = 111
    await run_ozon_fbs_task(app)
    item = (await async_client.get("/ozon/records/fbs")).json()["items"][0]
    assert item["workflow"]["order_id"]
    assert item["workflow_error"] is None
    await run_ozon_fbs_task(app)
    item = (await async_client.get("/ozon/records/fbs")).json()["items"][0]
    assert item["workflow"]["shipment_id"] is None
    assert item["workflow_error"]


async def test_auto_stock_uses_local_physical_stock_and_skips_duplicate_quantity(
    async_client,
    ozon_mock,
    monkeypatch,
    test_session,
    created_customers,
    created_autopart,
    created_storage,
    created_pricelist_config,
):
    warehouse = Warehouse(name="FBS stock")
    test_session.add(warehouse)
    await test_session.flush()
    created_storage.warehouse_id = warehouse.id
    stock = StockByLocation(
        autopart_id=created_autopart.id,
        storage_location_id=created_storage.id,
        quantity=7,
    )
    test_session.add(stock)
    await test_session.commit()
    for name, value in {
        "ozon_auto_sync": True,
        "ozon_auto_fbs": True,
        "ozon_auto_stock_offers": "P",
        "ozon_allow_stock_writes": True,
        "ozon_remote_warehouse_id": 111,
        "ozon_fbs_customer_id": created_customers[0].id,
        "ozon_fbs_warehouse_id": warehouse.id,
        "ozon_stock_buffer": 2,
    }.items():
        monkeypatch.setattr(settings, name, value)
    sent = []

    def handler(path, data):
        if path == "/v4/posting/fbs/list":
            return httpx.Response(200, json={"postings": [], "has_next": False})
        if path == "/v2/warehouse/list":
            return httpx.Response(
                200,
                json={
                    "warehouses": [
                        {"warehouse_id": 111, "name": "FBS"},
                    ],
                    "has_next": False,
                },
            )
        if path == "/v4/product/info/stocks":
            return httpx.Response(200, json={"items": [{"offer_id": "P"}]})
        assert path == "/v2/products/stocks"
        sent.extend(data["stocks"])
        return httpx.Response(200, json={"result": [{"updated": True}]})

    ozon_mock(handler)
    for dataset in ("products", "warehouses"):
        assert (await async_client.post(f"/ozon/sync/{dataset}", json={})).status_code == 200
    assert (
        await async_client.put(
            "/ozon/offers/P",
            json={
                "autopart_id": created_autopart.id,
                "vat_rate": "22.00",
            },
        )
    ).status_code == 200
    await run_ozon_stock_task(app)
    assert not sent
    assert (await async_client.post("/ozon/sync/fbs", json={})).status_code == 200
    await run_ozon_stock_task(app)
    await run_ozon_stock_task(app)
    stock.quantity = 1
    await test_session.commit()
    await run_ozon_stock_task(app)
    assert sent == [
        {"offer_id": "P", "warehouse_id": 111, "stock": 5},
        {"offer_id": "P", "warehouse_id": 111, "stock": 0},
    ]
    assert (await async_client.get("/ozon/stock/config")).json()["mode"] == "warehouse"
    assert (await async_client.get("/ozon/stock/sources")).json()[0]["id"] == (
        created_pricelist_config.id
    )
    price = PriceList(
        provider_id=created_pricelist_config.provider_id,
        provider_config_id=created_pricelist_config.id, date=datetime.now(MOSCOW).date(),
        is_active=True,
    )
    test_session.add(price)
    await test_session.flush()
    price_row = PriceListAutoPartAssociation(
        pricelist_id=price.id, autopart_id=created_autopart.id,
        quantity=20, price=Decimal("100.00"),
    )
    test_session.add(price_row)
    await test_session.commit()
    source = {"mode": "pricelist", "provider_config_id": created_pricelist_config.id}
    assert (await async_client.put("/ozon/stock/config", json={
        **source, "offer_ids": ["UNMAPPED"],
    })).status_code == 422
    response = await async_client.put("/ozon/stock/config", json={**source, "offer_ids": ["P"]})
    assert response.status_code == 200, response.text
    monkeypatch.setattr(settings, "ozon_auto_stock_offers", "")
    await run_ozon_stock_task(app)
    assert sent[-1]["stock"] == 18
    refreshed_price = PriceList(
        provider_id=price.provider_id, provider_config_id=price.provider_config_id,
        date=price.date, is_active=True,
    )
    test_session.add(refreshed_price)
    await test_session.flush()
    test_session.add(PriceListAutoPartAssociation(
        pricelist_id=refreshed_price.id, autopart_id=created_autopart.id,
        quantity=24, price=Decimal("100.00"),
    ))
    await test_session.commit()
    await run_ozon_stock_task(app)
    assert sent[-1]["stock"] == 22
    from dz_fastapi.models.autopart import AutoPart
    from dz_fastapi.models.ozon import AutoPartKitComponent

    kit = AutoPart(
        brand_id=created_autopart.brand_id, oem_number="AUTOSTOCKKIT", name="Комплект Ozon",
    )
    test_session.add(kit)
    await test_session.flush()
    test_session.add_all([
        AutoPartKitComponent(
            kit_autopart_id=kit.id, component_autopart_id=created_autopart.id, quantity=2,
        ),
        OzonOfferLink(account_id="123", offer_id="PKIT", autopart_id=kit.id, vat_rate=22),
    ])
    stock.quantity = 9
    await test_session.commit()
    response = await async_client.put("/ozon/stock/config", json={
        **source, "offer_ids": ["P", "PKIT"],
    })
    assert response.status_code == 200, response.text
    await run_ozon_stock_task(app)
    assert {"offer_id": "PKIT", "warehouse_id": 111, "stock": 11} in sent
    price.date -= timedelta(days=7)
    refreshed_price.date = price.date
    stock.quantity = 7
    await test_session.commit()
    await run_ozon_stock_task(app)
    assert {row["offer_id"]: row["stock"] for row in sent[-2:]} == {"P": 0, "PKIT": 0}
    count = len(sent)
    await run_ozon_stock_task(app)
    assert len(sent) == count
    assert (await async_client.put("/ozon/stock/config", json={
        "mode": "warehouse", "offer_ids": ["P", "PKIT"],
    })).status_code == 200
    stock.quantity = 9
    await test_session.commit()
    await run_ozon_stock_task(app)
    assert {row["offer_id"]: row["stock"] for row in sent[-2:]} == {"P": 7, "PKIT": 3}


@pytest.mark.parametrize("confirmed_membership", [False, True])
async def test_auto_carriage_approves_only_exact_membership(
    async_client,
    ozon_mock,
    monkeypatch,
    test_session,
    created_customers,
    confirmed_membership,
):
    now = datetime.now(MOSCOW)
    warehouse = Warehouse(name="FBS carrier")
    order = CustomerOrder(customer_id=created_customers[0].id, external_source="ozon")
    record = OzonRecord(
        account_id="123",
        dataset="fbs",
        external_id="READY",
        status="awaiting_deliver",
        synced_at=now,
        payload={"warehouse_id": "111", "delivery_method_id": "55"},
    )
    test_session.add_all([warehouse, order, record])
    await test_session.flush()
    shipment = ShipmentDocument(warehouse_id=warehouse.id, customer_order_id=order.id)
    test_session.add(shipment)
    await test_session.flush()
    test_session.add(
        OzonFulfillment(
            record_id=record.id,
            order_id=order.id,
            warehouse_id=warehouse.id,
            assembly_state="pending",
            shipment_id=shipment.id,
        )
    )
    await test_session.commit()
    for name, value in {
        "ozon_carriage_method_id": 55,
        "ozon_fbs_customer_id": created_customers[0].id,
        "ozon_remote_warehouse_id": 111,
        "ozon_fbs_warehouse_id": warehouse.id,
    }.items():
        monkeypatch.setattr(settings, name, value)
    calls = []
    actual = ["READY", "OUTSIDE"]

    def handler(path, data):
        calls.append(path)
        if path == "/v3/posting/fbs/get":
            return httpx.Response(
                200,
                json={
                    "result": {
                        "posting_number": "READY",
                        "status": "awaiting_deliver",
                        "tpl_integration_type": "ozon",
                        "delivery_method": {"id": 55, "warehouse_id": 111},
                    }
                },
            )
        if path == "/v1/carriage/create":
            assert data == {"delivery_method_id": 55}
            return httpx.Response(200, json={"carriage_id": 700})
        if path == "/v1/carriage/get":
            return httpx.Response(
                200,
                json={
                    "carriage_id": 700,
                    "delivery_method_id": 55,
                    "status": "new",
                    "available_actions": ["can_edit_posting_list"],
                },
            )
        if path == "/v2/posting/fbs/act/get-postings":
            return httpx.Response(
                200, json={"result": [{"posting_number": number} for number in actual]}
            )
        if path == "/v1/carriage/set-postings":
            assert data["posting_numbers"] == ["READY"]
            if confirmed_membership:
                actual.remove("OUTSIDE")
            return httpx.Response(
                200,
                json={
                    "result": [{"posting_number": "READY", "result": True}],
                },
            )
        if path == "/v2/posting/fbs/act/get-pdf":
            assert data == {"id": 700}
            return httpx.Response(200, json={"file_content": "JVBERi1sYWJlbA=="})
        assert path == "/v1/carriage/approve"
        assert data == {"carriage_id": 700}
        return httpx.Response(200, json={})

    ozon_mock(handler)
    if confirmed_membership:
        await process_carriage(test_session, "123", now)
        await process_carriage(test_session, "123", now)
        assert calls.count("/v1/carriage/create") == calls.count("/v1/carriage/approve") == 1
        rows = (await async_client.get("/ozon/records/carriages")).json()["items"]
        assert rows[0]["status"] == "submitted"
        document = await async_client.get(f"/ozon/carriages/{rows[0]['id']}/document")
        assert document.content == b"%PDF-label"
    else:
        with pytest.raises(ValueError, match="точный состав"):
            await process_carriage(test_session, "123", now)
        await test_session.rollback()
        assert "/v1/carriage/approve" not in calls
        rows = (await async_client.get("/ozon/records/carriages")).json()["items"]
        assert rows[0]["status"] == "created"


@pytest.mark.parametrize("lost_ship_reply", [False, True])
async def test_fbs_split_maps_boxes_and_waits_for_each_handoff(
    lost_ship_reply,
    async_client,
    ozon_mock,
    monkeypatch,
    test_session,
    created_customers,
    created_autopart,
    created_storage,
):
    test_session.add(User(id=1, email="ozon-split@example.com", password_hash="test"))
    warehouse = Warehouse(name="FBS split")
    test_session.add(warehouse)
    await test_session.flush()
    created_storage.warehouse_id = warehouse.id
    test_session.add(
        StockByLocation(
            autopart_id=created_autopart.id,
            storage_location_id=created_storage.id,
            quantity=4,
        )
    )
    await test_session.commit()
    monkeypatch.setattr(settings, "ozon_allow_fbs_assembly", True)
    delivery = {"id": 55, "warehouse_id": 111}
    product = {"offer_id": "P", "sku": 99, "quantity": 3, "price": "120", "currency_code": "RUB"}
    split_sent = False
    small_status = "awaiting_deliver"
    large_status = "awaiting_deliver"
    return_qty = 2

    def handler(path, data):
        detail = {
            "posting_number": "ROOT",
            "tpl_integration_type": "ozon",
            "delivery_method": delivery,
            "status": "awaiting_packaging",
            "products": [product],
        }
        if path == "/v4/product/info/stocks":
            return httpx.Response(200, json={"items": [{"offer_id": "P"}]})
        if path == "/v4/posting/fbs/list":
            return httpx.Response(200, json={"postings": [detail], "has_next": False})
        if path == "/v3/posting/fbs/get":
            if split_sent:
                number = data["posting_number"]
                if number == "ROOT":
                    detail.update(related_postings={"related_posting_numbers": ["LARGE", "SMALL"]})
                detail.update(
                    posting_number=number,
                    parent_posting_number="ROOT",
                    status=small_status if number == "SMALL" else large_status,
                    products=[{**product, "quantity": 1 if number == "SMALL" else 2}],
                )
            return httpx.Response(200, json={"result": detail})
        if path == "/v2/posting/fbs/package-label":
            assert data == {"posting_number": ["SMALL"]}
            return httpx.Response(200, content=b"%PDF-label")
        if path == "/v1/returns/list":
            return httpx.Response(
                200,
                json={
                    "returns": [
                        {
                            "id": 817,
                            "schema": "Fbs",
                            "posting_number": "SMALL",
                            "product": {"sku": 99, "quantity": return_qty},
                        }
                    ],
                    "has_next": False,
                },
            )
        if path == "/v1/carriage/create":
            assert data == {"delivery_method_id": 55}
            return httpx.Response(200, json={"carriage_id": 700})
        if path == "/v1/carriage/get":
            return httpx.Response(
                200,
                json={
                    "carriage_id": 700,
                    "delivery_method_id": 55,
                    "status": "new",
                },
            )
        if path == "/v2/posting/fbs/act/get-postings":
            return httpx.Response(
                200,
                json={
                    "result": [
                        {"posting_number": "LARGE"},
                        {"posting_number": "SMALL"},
                    ]
                },
            )
        if path == "/v1/carriage/approve":
            assert data == {"carriage_id": 700}
            return httpx.Response(200, json={})
        assert path == "/v4/posting/fbs/ship"
        assert data["packages"] == [
            {"products": [{"product_id": 99, "quantity": 1}]},
            {"products": [{"product_id": 99, "quantity": 2}]},
        ]
        if lost_ship_reply:
            raise httpx.ReadTimeout("response lost after submission")
        return httpx.Response(200, json={"result": ["LARGE", "SMALL"]})

    ozon_mock(handler)
    for dataset in ("fbs", "products"):
        assert (await async_client.post(f"/ozon/sync/{dataset}", json={})).status_code == 200
    assert (
        await async_client.put(
            "/ozon/offers/P",
            json={
                "autopart_id": created_autopart.id,
                "vat_rate": "22.00",
            },
        )
    ).status_code == 200
    root = "/ozon/fbs/ROOT"
    imported = await async_client.post(
        f"{root}/import",
        json={
            "customer_id": created_customers[0].id,
            "warehouse_id": warehouse.id,
        },
    )
    assert imported.status_code == 200, imported.text
    item_id = await test_session.scalar(select(StockOrderItem.id))
    assembly = "/customer-orders/assembly"
    assert (
        await async_client.post(
            f"{assembly}/own-labels/print",
            json={
                "stock_item_ids": [item_id],
            },
        )
    ).status_code == 200
    labels = await async_client.get(f"{assembly}/own-labels", params={"stock_item_id": item_id})
    confirmation = await async_client.post(
        f"{assembly}/own-labels/confirm",
        json={"label_ids": [row["id"] for row in labels.json()]},
    )
    assert confirmation.status_code == 200, confirmation.text
    draft = await async_client.post(f"{root}/draft")
    assert draft.status_code == 200, draft.text
    boxes = f"{assembly}/realizations/{draft.json()['shipment_id']}/boxes"
    box_ids = []
    for qty in (1, 2):
        box = (await async_client.post(boxes)).json()
        box_ids.append(box["id"])
        for _ in range(qty):
            assert (
                await async_client.post(
                    f"{boxes}/{box['id']}/scan",
                    json={
                        "code": created_autopart.barcode,
                    },
                )
            ).status_code == 200
        assert (await async_client.post(f"{boxes}/{box['id']}/seal")).status_code == 200
    assembled = await async_client.post(f"{root}/assemble")
    assert assembled.status_code == (502 if lost_ship_reply else 200), assembled.text
    split_sent = True
    deleted = await async_client.delete(f"/inventory/shipments/{draft.json()['shipment_id']}/")
    assert deleted.status_code == 409
    assert (await async_client.get(f"{root}/label")).status_code == 409
    refreshed = await async_client.post(f"{root}/refresh")
    assert refreshed.status_code == 200, refreshed.text
    rows = (await async_client.get("/ozon/records/fbs")).json()["items"]
    assert rows[0]["workflow"]["boxes"] == [
        {"id": box_ids[0], "number": 1, "posting_number": "SMALL"},
        {"id": box_ids[1], "number": 2, "posting_number": "LARGE"},
    ]
    label = await async_client.get(f"{root}/label", params={"box_id": box_ids[0]})
    assert label.content == b"%PDF-label"
    for name, value in {
        "ozon_carriage_method_id": 55,
        "ozon_remote_warehouse_id": 111,
        "ozon_fbs_customer_id": created_customers[0].id,
        "ozon_fbs_warehouse_id": warehouse.id,
    }.items():
        monkeypatch.setattr(settings, name, value)
    async with app.state.session_factory() as session:
        await process_carriage(session, "123", datetime.now(MOSCOW))
    carriages = (await async_client.get("/ozon/records/carriages")).json()["items"]
    assert carriages[0]["data"]["postings"] == ["LARGE", "SMALL"]
    assert carriages[0]["status"] == "submitted"
    small_status = "delivering"
    assert (await async_client.post(f"{root}/confirm")).status_code == 409
    assert await test_session.scalar(select(StockByLocation.quantity)) == 4
    large_status = "delivering"
    confirmed = await async_client.post(f"{root}/confirm")
    assert confirmed.status_code == 200, confirmed.text
    assert await test_session.scalar(select(StockByLocation.quantity)) == 1
    assert (await async_client.post("/ozon/sync/returns", json={})).status_code == 200
    assert (await async_client.post("/ozon/returns/817/draft")).status_code == 409
    return_qty = 1
    assert (await async_client.post("/ozon/sync/returns", json={})).status_code == 200
    assert (await async_client.post("/ozon/returns/817/draft")).status_code == 200


async def test_offers_are_mapped_by_brand_prefix_and_orders_carry_photos(
    async_client, ozon_mock, test_session
):
    from dz_fastapi.models.autopart import AutoPart
    from dz_fastapi.models.brand import Brand
    from dz_fastapi.models.ozon import OzonOfferLink
    from dz_fastapi.services.ozon_offers import offer_id_for

    toyota = Brand(name="TOYOTA")
    own = Brand(name="DRAGONZAP")
    test_session.add_all([toyota, own])
    await test_session.flush()
    first = AutoPart(brand_id=toyota.id, oem_number="9034112023", name="Свеча")
    second = AutoPart(brand_id=own.id, oem_number="B1301150", name="Пружина")
    test_session.add_all([first, second])
    await test_session.commit()
    assert offer_id_for("TOYOTA", "9034-112023") == "TOYOTALEXUS9034112023"
    assert offer_id_for("DRAGONZAP", "B1301150") == "DRAGONZAPB1301150"

    def handler(path, data):
        if path == "/v4/product/info/stocks":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {"offer_id": "TOYOTALEXUS9034112023", "product_id": 1, "stocks": []},
                        {"offer_id": "DRAGONZAPB1301150", "product_id": 2, "stocks": []},
                        {"offer_id": "UNKNOWN777", "product_id": 3, "stocks": []},
                    ],
                    "cursor": "",
                },
            )
        if path == "/v4/posting/fbs/list":
            return httpx.Response(
                200,
                json={
                    "postings": [
                        {
                            "posting_number": "P-1",
                            "status": "awaiting_packaging",
                            "products": [
                                {"sku": 1, "offer_id": "DRAGONZAPB1301150", "quantity": 1}
                            ],
                        }
                    ],
                    "has_next": False,
                },
            )
        assert path == "/v3/product/info/list"
        return httpx.Response(
            200,
            json={
                "items": [
                    {
                        "offer_id": "DRAGONZAPB1301150",
                        "primary_image": ["https://cdn.example/a.jpg"],
                        "images": ["https://cdn.example/b.jpg"],
                    }
                ]
            },
        )

    handler.images = True
    ozon_mock(handler)
    result = (await async_client.post("/ozon/sync/products", json={})).json()
    assert result["offers"]["mapped"] == 2
    assert result["offers"]["unmatched"] == ["UNKNOWN777"]
    links = {
        link.offer_id: link.autopart_id
        for link in (await test_session.scalars(select(OzonOfferLink))).all()
    }
    assert links == {
        "TOYOTALEXUS9034112023": first.id,
        "DRAGONZAPB1301150": second.id,
    }
    await async_client.post("/ozon/sync/fbs", json={})
    body = (await async_client.get("/ozon/records/fbs")).json()
    product = body["items"][0]["data"]["products"][0]
    assert product["images"] == ["https://cdn.example/a.jpg", "https://cdn.example/b.jpg"]
    assert body["offers"]["DRAGONZAPB1301150"]["brand"] == "DRAGONZAP"
    assert body["offers"]["DRAGONZAPB1301150"]["oem"] == "B1301150"


async def test_new_product_is_built_from_nomenclature_and_sent_only_when_enabled(
    async_client, ozon_mock, test_session, monkeypatch
):
    from dz_fastapi.models.autopart import AutoPart, Photo
    from dz_fastapi.models.brand import Brand

    toyota = Brand(name="TOYOTA")
    test_session.add(toyota)
    await test_session.flush()
    part = AutoPart(
        brand_id=toyota.id,
        oem_number="9034112023",
        name="Свеча",
        retail_price=Decimal("990.00"),
        width=40,
        height=30,
        length=120,
        weight=0.25,
    )
    test_session.add(part)
    await test_session.flush()
    test_session.add(Photo(autopart_id=part.id, url="/uploads/a.jpg"))
    await test_session.commit()
    sent = []

    def handler(path, data):
        if path == "/v1/description-category/tree":
            return httpx.Response(
                200,
                json={
                    "result": [
                        {
                            "description_category_id": 10,
                            "category_name": "Автотовары",
                            "children": [
                                {"type_id": 77, "type_name": "Свечи зажигания"},
                                {"type_id": 78, "type_name": "Фильтры", "disabled": True},
                            ],
                        }
                    ]
                },
            )
        if path == "/v3/product/import":
            sent.append(data)
            return httpx.Response(200, json={"result": {"task_id": 55}})
        assert path == "/v1/product/import/info"
        return httpx.Response(
            200,
            json={
                "result": {
                    "items": [
                        {
                            "offer_id": "TOYOTALEXUS9034112023",
                            "status": "imported",
                            "errors": [],
                        }
                    ]
                }
            },
        )

    ozon_mock(handler)
    types = (await async_client.get("/ozon/catalog/types?q=свечи")).json()["items"]
    assert types == [
        {"category_id": 10, "type_id": 77, "name": "Свечи зажигания", "path": "Автотовары"}
    ]
    draft = (await async_client.get(f"/ozon/products/draft/{part.id}")).json()
    assert draft["offer_id"] == "TOYOTALEXUS9034112023"
    assert draft["images"] == ["https://dragonzap.online/uploads/a.jpg"]
    body = {
        "offer_id": draft["offer_id"],
        "name": draft["name"],
        "price": "990",
        "vat_rate": "22",
        "category_id": 10,
        "type_id": 77,
        "images": draft["images"],
        "length": 120,
        "width": 40,
        "height": 30,
        "weight_kg": 0.25,
        "attributes": [{"id": 85, "values": [{"dictionary_value_id": 5, "value": "Toyota"}]}],
    }
    assert (await async_client.post("/ozon/products/create", json=body)).status_code == 403
    monkeypatch.setattr(settings, "ozon_allow_product_writes", True)
    assert (await async_client.post("/ozon/products/create", json=body)).json() == {"task_id": 55}
    item = sent[0]["items"][0]
    assert item["vat"] == "0.22"
    assert item["weight"] == 250 and item["weight_unit"] == "g"
    assert item["depth"] == 120 and item["dimension_unit"] == "mm"
    assert item["attributes"][0]["values"] == [{"dictionary_value_id": 5, "value": "Toyota"}]
    status = (await async_client.get("/ozon/products/import/55")).json()
    assert status["items"][0]["status"] == "imported"


async def test_cash_flow_accepts_details_as_list(async_client, ozon_mock):
    def handler(path, data):
        period = {"id": 7, "begin": "2026-01-01", "end": "2026-01-15"}
        return httpx.Response(
            200,
            json={
                "result": {
                    "page_count": 1,
                    "cash_flows": [{"period": period, "orders_amount": 10.5}],
                    "details": [
                        {"period": period, "payments": [{"payment": 5, "currency_code": "RUB"}]}
                    ],
                }
            },
        )

    ozon_mock(handler)
    assert (await async_client.post("/ozon/sync/cash-flow", json={})).json()["count"] == 1
    row = (await async_client.get("/ozon/records/cash-flow")).json()["items"][0]
    assert row["data"]["payments"] == [{"payment": 5, "currency_code": "RUB"}]


async def test_fbo_page_size_period_without_id_and_kit_suggestions(
    async_client, ozon_mock, test_session
):
    from dz_fastapi.models.autopart import AutoPart
    from dz_fastapi.models.brand import Brand

    toyota = Brand(name="TOYOTA")
    test_session.add(toyota)
    await test_session.flush()
    part = AutoPart(brand_id=toyota.id, oem_number="9015960444", name="Кольцо")
    test_session.add(part)
    await test_session.commit()
    limits = []

    def handler(path, data):
        if path == "/v3/posting/fbo/list":
            limits.append(data["limit"])
            return httpx.Response(200, json={"result": [{"posting_number": "F1"}]})
        assert path == "/v1/finance/cash-flow-statement/list"
        return httpx.Response(
            200,
            json={
                "result": {
                    "page_count": 1,
                    "cash_flows": [
                        {"period": {"begin": "2026-12-01", "end": "2026-12-07"}, "orders_amount": 1}
                    ],
                    "details": {"period": {"begin": "2026-12-01", "end": "2026-12-07"}},
                }
            },
        )

    ozon_mock(handler)
    assert (await async_client.post("/ozon/sync/fbo", json={})).status_code == 200
    assert limits == [100]
    assert (await async_client.post("/ozon/sync/cash-flow", json={})).json()["count"] == 1
    items = (await async_client.get("/ozon/records/cash-flow")).json()["items"]
    assert items[0]["id"] == "2026-12-01_2026-12-07"
    found = (
        await async_client.get("/ozon/offer-suggestions?offer_id=TOYOTALEXUS9015960444KIT")
    ).json()["items"]
    assert [item["id"] for item in found] == [part.id]
    assert found[0]["exact"] is False


async def test_kit_card_from_ozon_expands_into_parts_and_limits_published_stock(
    async_client, ozon_mock, test_session, created_customers, created_storage
):
    from decimal import Decimal as D

    from dz_fastapi.models.autopart import AutoPart, Photo
    from dz_fastapi.models.brand import Brand
    from dz_fastapi.models.ozon import AutoPartKitComponent, OzonOfferLink
    from dz_fastapi.services.ozon_auto_stock import available_for_ozon

    test_session.add(User(id=1, email="kit@example.com", password_hash="test"))
    warehouse = Warehouse(name="KIT test")
    test_session.add(warehouse)
    toyota = Brand(name="TOYOTA")
    test_session.add(toyota)
    await test_session.flush()
    created_storage.warehouse_id = warehouse.id
    base = AutoPart(brand_id=toyota.id, oem_number="9015960444", name="Кольцо")
    test_session.add(base)
    await test_session.flush()
    test_session.add(
        StockByLocation(autopart_id=base.id, storage_location_id=created_storage.id, quantity=9)
    )
    await test_session.commit()
    offer = "TOYOTALEXUS9015960444KIT"

    def handler(path, data):
        if path == "/v4/product/info/stocks":
            return httpx.Response(200, json={"items": [{"offer_id": offer}]})
        if path == "/v3/product/info/list":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "offer_id": offer,
                            "name": "Комплект колец 4 шт",
                            "primary_image": ["https://cdn.example/kit.jpg"],
                            "images": ["https://cdn.example/kit2.jpg"],
                        }
                    ]
                },
            )
        if path == "/v4/product/info/attributes":
            return httpx.Response(
                200,
                json={
                    "result": [
                        {
                            "offer_id": offer,
                            "depth": 100,
                            "width": 50,
                            "height": 20,
                            "dimension_unit": "mm",
                            "weight": 250,
                            "weight_unit": "g",
                        }
                    ]
                },
            )
        assert path == "/v4/posting/fbs/list"
        return httpx.Response(
            200,
            json={
                "postings": [
                    {
                        "posting_number": "FBS-KIT",
                        "status": "awaiting_packaging",
                        "products": [
                            {
                                "offer_id": offer,
                                "sku": 77,
                                "quantity": 2,
                                "price": "400.00",
                                "currency_code": "RUB",
                            }
                        ],
                    }
                ],
                "has_next": False,
            },
        )

    handler.images = True
    ozon_mock(handler)
    for dataset in ("products", "fbs"):
        assert (await async_client.post(f"/ozon/sync/{dataset}", json={})).status_code == 200
    created = await async_client.post(
        "/ozon/offer-cards",
        json={"offer_id": offer, "components": [{"autopart_id": base.id, "quantity": 4}]},
    )
    assert created.status_code == 200, created.text
    kit_id = created.json()["autopart_id"]
    kit = await test_session.get(AutoPart, kit_id)
    await test_session.refresh(kit)
    assert kit.oem_number == "9015960444KIT" and kit.length == 100 and kit.weight == 0.25
    photos = (
        await test_session.scalars(select(Photo.url).where(Photo.autopart_id == kit_id))
    ).all()
    assert set(photos) == {"https://cdn.example/kit.jpg", "https://cdn.example/kit2.jpg"}
    link = await test_session.scalar(select(OzonOfferLink).where(OzonOfferLink.offer_id == offer))
    assert link.autopart_id == kit_id and link.vat_rate == D("0")
    assert await available_for_ozon(test_session, kit_id, warehouse.id) == 2  # 9 // 4

    loaded = await async_client.post(
        "/ozon/fbs/FBS-KIT/import",
        json={"customer_id": created_customers[0].id, "warehouse_id": warehouse.id},
    )
    assert loaded.status_code == 200, loaded.text
    items = (
        await test_session.scalars(
            select(CustomerOrderItem).where(CustomerOrderItem.order_id == loaded.json()["order_id"])
        )
    ).all()
    assert [(item.autopart_id, item.ship_qty) for item in items] == [(base.id, 8)]
    assert items[0].requested_price == D("100.00")  # 400 за комплект / 4 штуки
    rows = (await async_client.get("/ozon/records/products")).json()["items"]
    assert rows[0]["workflow"]["kit"][0]["quantity"] == 4
    assert await test_session.scalar(select(func.count(AutoPartKitComponent.id))) == 1


async def test_ozon_legal_entity_is_a_second_company_profile(async_client, ozon_mock, test_session):
    from dz_fastapi.models.settings import CompanyProfile

    body = {
        "short_name": "ИП Озонов",
        "inn": "770000000001",
        "is_individual_entrepreneur": True,
        "vat_payer": False,
    }
    assert (await async_client.put("/ozon/legal-entity", json=body)).status_code == 422
    test_session.add(CompanyProfile(short_name="ООО Главное", inn="7700000000"))
    await test_session.commit()
    saved = await async_client.put("/ozon/legal-entity", json=body)
    assert saved.status_code == 200
    renamed = {**body, "short_name": "ИП Озонов А."}
    again = await async_client.put("/ozon/legal-entity", json=renamed)
    assert again.json()["legal_entity"]["short_name"] == "ИП Озонов А."
    current = (await async_client.get("/ozon/legal-entity")).json()["legal_entity"]
    assert current["vat_payer"] is False
    rows = (await test_session.scalars(select(CompanyProfile))).all()
    assert len(rows) == 2
    bad = await async_client.put("/ozon/legal-entity", json={**body, "inn": "123"})
    assert bad.status_code == 422


async def test_bulk_prices_preview_and_recheck(
    async_client, ozon_mock, test_session, monkeypatch, created_customers, created_autopart,
):
    config = CustomerPriceListConfig(name="Ozon prices", customer_id=created_customers[0].id)
    test_session.add(config)
    await test_session.flush()
    pricelist = CustomerPriceList(
        customer_id=config.customer_id, customer_config_id=config.id, positions_count=1,
        published_at=datetime.now(timezone.utc), generation_status="sent",
    )
    test_session.add(pricelist)
    await test_session.flush()
    test_session.add_all([
        CustomerPriceListExportRow(
            customer_pricelist_id=pricelist.id, source_autopart_id=created_autopart.id,
            advertised_brand="BOSCH", normalized_brand="BOSCH",
            advertised_oem="A1", normalized_oem="A1", price=Decimal("1200.00"), quantity=1,
        ),
        OzonOfferLink(
            account_id="123", offer_id="P1", autopart_id=created_autopart.id, vat_rate=20,
        ),
        OzonOfferLink(
            account_id="123", offer_id="P2", autopart_id=created_autopart.id, vat_rate=20,
        ),
    ])
    price_id = pricelist.id
    await test_session.commit()
    current_price = "1000.00"
    writes = []

    def handler(path, data):
        if path == "/v5/product/info/prices":
            assert set(data["filter"]["offer_id"]) == {"P1", "P2"}
            return httpx.Response(200, json={"items": [
                {"offer_id": "P1", "price": {"price": current_price, "currency_code": "RUB"}},
                {"offer_id": "P2", "price": {"price": "1100.00", "currency_code": "RUB"}},
            ]})
        assert path == "/v1/product/import/prices"
        writes.extend(data["prices"])
        return httpx.Response(200, json={"result": [
            {"offer_id": "P1", "updated": True},
            {"offer_id": "P2", "updated": False, "errors": [{"code": "PRICE_REJECTED"}]},
        ]})

    ozon_mock(handler)
    assert (await async_client.get("/ozon/prices/sources")).json()[0]["id"] == price_id
    preview = await async_client.post("/ozon/prices/preview", json={
        "pricelist_id": price_id, "offer_ids": ["P1", "P2", "UNMAPPED"],
    })
    assert preview.status_code == 200, preview.text
    first, second, unmapped = preview.json()
    assert first["status"] == second["status"] == "ready"
    assert unmapped["status"] == "unmapped"
    payload = {"pricelist_id": price_id, "items": [first, second]}
    monkeypatch.setattr(settings, "ozon_allow_product_writes", False)
    assert (await async_client.post("/ozon/prices/publish", json=payload)).status_code == 403
    monkeypatch.setattr(settings, "ozon_allow_product_writes", True)
    current_price = "1050.00"
    assert (await async_client.post("/ozon/prices/publish", json=payload)).status_code == 409
    assert writes == []
    current_price = "1000.00"
    response = await async_client.post("/ozon/prices/publish", json=payload)
    assert response.status_code == 200, response.text
    assert response.json() == [
        {"offer_id": "P1", "updated": True, "errors": []},
        {"offer_id": "P2", "updated": False, "errors": [{"code": "PRICE_REJECTED"}]},
    ]
    assert [(row["offer_id"], row["price"]) for row in writes] == [
        ("P1", "1200.00"), ("P2", "1200.00"),
    ]


async def test_import_saves_ozon_only_prices(async_client, ozon_mock, test_session):
    test_session.add_all([
        OzonRecord(
            account_id="123", dataset="products", external_id=offer, status="",
            payload={}, synced_at=datetime.now(timezone.utc), local_price=price,
        )
        for offer, price in (("P1", None), ("P2", Decimal("1700.00")))
    ])
    await test_session.commit()

    def handler(path, data):
        assert path == "/v5/product/info/prices"
        assert data["filter"]["offer_id"] == ["P1"]
        return httpx.Response(200, json={"items": [
            {"offer_id": "P1", "price": {"price": "1200.00", "currency_code": "RUB"}},
        ]})

    ozon_mock(handler)
    response = await async_client.post("/ozon/prices/import-current")
    assert response.status_code == 200, response.text
    assert response.json() == {"imported": 1, "unavailable": 0}
    loaded = (await async_client.get("/ozon/records/products")).json()["items"]
    assert {r["id"]: Decimal(str(r["local_price"])) for r in loaded} == {
        "P1": Decimal("1200.00"), "P2": Decimal("1700.00"),
    }
    response = await async_client.put("/ozon/prices/local", json={
        "offer_id": "P1", "price": "1350.00",
    })
    assert response.status_code == 200, response.text
    preview = await async_client.post("/ozon/prices/preview", json={"offer_ids": ["P1"]})
    assert preview.status_code == 200, preview.text
    [item] = preview.json()
    assert item["status"] == "ready"
    assert Decimal(str(item["new_price"])) == Decimal("1350.00")


async def test_ozon_prices_excel_roundtrip(
    async_client, ozon_mock, test_session, created_autopart,
):
    created_autopart.wholesale_price = Decimal("810.00")
    test_session.add_all([
        OzonOfferLink(
            account_id="123", offer_id="00123", autopart_id=created_autopart.id, vat_rate=22,
        ),
        OzonRecord(
            account_id="123", dataset="products", external_id="00123", status="",
            payload={"stocks": [{"type": "fbs", "present": 7, "reserved": 2}]},
            synced_at=datetime.now(timezone.utc), local_price=Decimal("950.00"),
        ),
    ])
    await test_session.commit()
    response = await async_client.get("/ozon/prices/excel")
    assert response.status_code == 200, response.text
    workbook = load_workbook(BytesIO(response.content))
    sheet = workbook.active
    assert [cell.value for cell in sheet[1]] == [
        "Бренд", "Артикул", "Наименование", "Кол-во", "Цена Оптовая", "Цена Озон",
    ]
    assert [cell.value for cell in sheet[2]][1:] == [
        "00123", created_autopart.name, 5, 810, 950,
    ]
    sheet["D2"] = 100
    sheet["E2"] = 100
    sheet["F2"] = 1100
    sheet.append(("", "UNKNOWN", "", None, None, 25))

    async def upload():
        buffer = BytesIO()
        workbook.save(buffer)
        return await async_client.post("/ozon/prices/excel", files={
            "file": ("ozon-products.xlsx", buffer.getvalue()),
        })

    assert (await upload()).status_code == 422
    original_price = await test_session.scalar(select(OzonRecord.local_price))
    assert original_price == Decimal("950.00")
    sheet.delete_rows(3)
    response = await upload()
    assert response.status_code == 200, response.text
    assert response.json() == {"updated": 1, "unchanged": 0}
    assert (await upload()).json() == {"updated": 0, "unchanged": 1}
    await test_session.refresh(created_autopart)
    assert created_autopart.wholesale_price == Decimal("810.00")
    record = (await async_client.get("/ozon/records/products")).json()["items"][0]
    assert Decimal(str(record["local_price"])) == Decimal("1100.00")
    assert record["data"]["stock_by_scheme"]["fbs"]["available"] == 5


async def test_prices_cancel_and_finance_reports(
    async_client, ozon_mock, test_session, monkeypatch
):
    calls = []

    def handler(path, data):
        calls.append((path, data))
        if path == "/v4/product/info/stocks":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {"offer_id": "P1", "product_id": 1, "stocks": [{"sku": 555, "present": 3}]}
                    ],
                    "cursor": "",
                },
            )
        if path == "/v5/product/info/prices":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "offer_id": "P1",
                            "product_id": 1,
                            "price": {"price": "1000.00", "old_price": "0", "min_price": "800"},
                        }
                    ]
                },
            )
        if path == "/v1/product/import/prices":
            ok = data["prices"][0]["price"] == "1100.00"
            return httpx.Response(
                200,
                json={
                    "result": [
                        {
                            "offer_id": "P1",
                            "updated": ok,
                            "errors": [] if ok else [{"code": "X", "message": "плохо"}],
                        }
                    ]
                },
            )
        if path == "/v2/posting/fbs/cancel-reason/list":
            return httpx.Response(
                200,
                json={
                    "result": [
                        {
                            "id": 352,
                            "title": "Товар закончился",
                            "is_available_for_cancellation": True,
                        },
                        {"id": 1, "title": "Скрытая", "is_available_for_cancellation": False},
                    ]
                },
            )
        if path == "/v2/posting/fbs/cancel":
            return httpx.Response(200, json={"result": True})
        if path == "/v3/posting/fbs/get":
            return httpx.Response(
                200, json={"result": {
                    "posting_number": "C-1",
                    "status": "cancelled",
                    "cancellation": {
                        "cancellation_initiator": "Продавец",
                        "cancel_reason": "Товар закончился",
                    },
                }}
            )
        if path == "/v4/posting/fbs/list":
            return httpx.Response(
                200,
                json={
                    "postings": [{"posting_number": "C-1", "status": "awaiting_packaging"}],
                    "has_next": False,
                },
            )
        if path == "/v2/finance/realization":
            return httpx.Response(
                200,
                json={
                    "result": {
                        "header": {"doc_date": "2026-11-30"},
                        "rows": [{"row_number": 1, "item": {"name": "Т", "offer_id": "P1"}}],
                    }
                },
            )
        assert path == "/v1/analytics/stocks"
        return httpx.Response(
            200,
            json={"items": [{"sku": 555, "name": "Т", "available_stock_count": 3, "idc": 12.5}]},
        )

    ozon_mock(handler)
    for dataset in ("products", "fbs"):
        assert (await async_client.post(f"/ozon/sync/{dataset}", json={})).status_code == 200
    prices = (await async_client.get("/ozon/prices?offer_ids=P1")).json()["items"]
    assert prices[0]["price"] == "1000.00"
    body = {"offer_id": "P1", "price": "1100.00"}
    assert (await async_client.post("/ozon/prices", json=body)).status_code == 403
    monkeypatch.setattr(settings, "ozon_allow_product_writes", True)
    assert (await async_client.post("/ozon/prices", json=body)).json() == {"updated": True}
    refused = await async_client.post("/ozon/prices", json={**body, "price": "1200.00"})
    assert refused.status_code == 422 and "плохо" in refused.json()["detail"]
    reasons = (await async_client.get("/ozon/cancel-reasons")).json()["items"]
    assert reasons == [{"id": 352, "title": "Товар закончился"}]
    cancel = {"reason_id": 352, "message": ""}
    assert (await async_client.post("/ozon/fbs/C-1/cancel", json=cancel)).status_code == 403
    monkeypatch.setattr(settings, "ozon_allow_fbs_assembly", True)
    assert (await async_client.post("/ozon/fbs/C-1/cancel", json=cancel)).json() == {
        "status": "cancelled"
    }
    rows = (await async_client.get("/ozon/records/fbs?status=cancelled")).json()["items"]
    assert rows[0]["data"]["cancellation"]["cancellation_initiator"] == "Продавец"
    legacy_report = await async_client.get("/ozon/reports/transactions")
    assert legacy_report.status_code == 410 and "Начисления" in legacy_report.json()["detail"]
    realization = (await async_client.get("/ozon/reports/realization?month=11&year=2026")).json()
    assert realization["items"][0]["offer_id"] == "P1"
    turnover = (await async_client.get("/ozon/reports/turnover")).json()
    assert turnover["items"][0]["offer_id"] == "P1" and turnover["items"][0]["idc"] == "12.5"
    assert turnover["loaded_skus"] == 1
    empty_turnover = (await async_client.get("/ozon/reports/turnover?offset=100")).json()
    assert empty_turnover == {"total_skus": 1, "offset": 100, "loaded_skus": 0, "items": []}


async def test_catalog_archive_photos_supplies_and_actions(
    async_client, ozon_mock, test_session, monkeypatch
):
    from dz_fastapi.models.autopart import AutoPart, Photo
    from dz_fastapi.models.brand import Brand

    brand = Brand(name="TOYOTA")
    test_session.add(brand)
    await test_session.flush()
    part = AutoPart(brand_id=brand.id, oem_number="9034112023", name="Свеча")
    test_session.add(part)
    await test_session.flush()
    test_session.add(Photo(autopart_id=part.id, url="/uploads/s.jpg"))
    await test_session.commit()
    sent = {}

    def handler(path, data):
        sent[path] = data
        if path == "/v4/product/info/stocks":
            return httpx.Response(
                200,
                json={
                    "items": [{"offer_id": "TOYOTALEXUS9034112023", "product_id": 7, "stocks": []}],
                    "cursor": "",
                },
            )
        if path in {"/v1/product/archive", "/v1/product/unarchive"}:
            return httpx.Response(200, json={"result": True})
        if path == "/v1/product/pictures/import":
            return httpx.Response(200, json={"result": {"pictures": [{"url": "x"}]}})
        if path == "/v3/supply-order/list":
            return httpx.Response(200, json={"order_ids": [5]})
        if path == "/v3/supply-order/get":
            return httpx.Response(
                200,
                json={
                    "orders": [
                        {
                            "order_id": 5,
                            "order_number": "S-5",
                            "state": "COMPLETED",
                            "supplies": [{}],
                        }
                    ]
                },
            )
        if path == "/v1/actions":
            assert data is None
            return httpx.Response(200, json={"result": [{"id": 9, "title": "Акция"}]})
        if path == "/v1/actions/products/activate":
            return httpx.Response(200, json={"result": {"product_ids": [7], "rejected": []}})
        assert path == "/v1/actions/products/deactivate"
        return httpx.Response(200, json={"result": {"product_ids": [7]}})

    ozon_mock(handler)
    await async_client.post("/ozon/sync/products", json={})
    offer = "TOYOTALEXUS9034112023"
    assert (await async_client.post(f"/ozon/products/{offer}/archive", json={})).status_code == 403
    monkeypatch.setattr(settings, "ozon_allow_product_writes", True)
    assert (await async_client.post(f"/ozon/products/{offer}/archive", json={})).json() == {
        "archived": True
    }
    assert sent["/v1/product/archive"] == {"product_id": [7]}
    await async_client.post(f"/ozon/products/{offer}/archive", json={"archive": False})
    assert "/v1/product/unarchive" in sent
    assert (await async_client.post(f"/ozon/photos/{offer}")).json() == {"sent": 1, "pictures": 1}
    assert sent["/v1/product/pictures/import"]["images"] == [
        "https://dragonzap.online/uploads/s.jpg"
    ]
    assert (await async_client.get("/ozon/supplies")).json()["items"][0]["number"] == "S-5"
    assert (await async_client.get("/ozon/actions")).json()["items"][0]["title"] == "Акция"
    body = {"offer_id": offer, "price": "900", "stock": 2}
    assert (await async_client.post("/ozon/actions/9/activate", json=body)).json() == {
        "activated": True
    }
    assert sent["/v1/actions/products/activate"]["products"][0]["action_price"] == "900.00"
    assert (await async_client.post("/ozon/actions/9/deactivate", json=body)).json() == {
        "deactivated": True
    }


async def test_content_rating_barcodes_seller_rating_and_labels(
    async_client, ozon_mock, monkeypatch
):
    sent = {}

    def handler(path, data):
        sent[path] = data
        if path == "/v4/product/info/stocks":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "offer_id": "P1",
                            "product_id": 7,
                            "stocks": [{"type": "fbs", "present": 1, "reserved": 0, "sku": 55}],
                        }
                    ],
                    "cursor": "",
                },
            )
        if path == "/v1/product/rating-by-sku":
            return httpx.Response(
                200,
                json={
                    "products": [
                        {"sku": 55, "rating": 71.5, "groups": [{"name": "Фото", "rating": 50}]}
                    ]
                },
            )
        if path == "/v1/product/attributes/update":
            return httpx.Response(200, json={"task_id": 99})
        if path == "/v1/barcode/generate":
            return httpx.Response(200, json={"errors": []})
        if path == "/v1/rating/summary":
            return httpx.Response(
                200,
                json={
                    "groups": [
                        {"group_name": "Доставка", "items": [{"name": "Вовремя", "rating": "ok"}]}
                    ]
                },
            )
        if path == "/v2/delivery-method/list":
            return httpx.Response(
                200, json={"delivery_methods": [{"id": 3, "name": "Курьер", "status": "ACTIVE"}]}
            )
        assert path == "/v2/posting/fbs/package-label"
        return httpx.Response(200, content=b"%PDF-1.4 x")

    ozon_mock(handler)
    await async_client.post("/ozon/sync/products", json={})
    rating = (await async_client.get("/ozon/content-rating")).json()["items"][0]
    assert rating["offer_id"] == "P1" and rating["groups"][0]["name"] == "Фото"
    assert (await async_client.post("/ozon/content/P1", json={"name": "N"})).status_code == 403
    monkeypatch.setattr(settings, "ozon_allow_product_writes", True)
    response = await async_client.post("/ozon/content/P1", json={"name": "N", "description": "D"})
    assert response.json() == {"task_id": 99}
    ids = [a["id"] for a in sent["/v1/product/attributes/update"]["items"][0]["attributes"]]
    assert ids == [4180, 4191]
    assert (await async_client.post("/ozon/content/P1", json={})).status_code == 502
    assert (await async_client.post("/ozon/barcodes/P1")).json() == {"generated": True}
    assert sent["/v1/barcode/generate"] == {"product_ids": [7]}
    assert (await async_client.get("/ozon/seller-rating")).json()["groups"][0]["name"] == "Доставка"
    assert (await async_client.get("/ozon/delivery-methods")).json()["items"][0]["name"] == "Курьер"
    labels = await async_client.get("/ozon/labels", params=[("numbers", "A-1"), ("numbers", "A-2")])
    assert labels.content.startswith(b"%PDF-")
    assert sent["/v2/posting/fbs/package-label"] == {"posting_number": ["A-1", "A-2"]}


async def test_report_creation_and_rfbs_returns(async_client, ozon_mock, monkeypatch):
    sent = {}

    def handler(path, data):
        sent[path] = data
        if path in {"/v1/report/products/create", "/v1/report/postings/create"}:
            return httpx.Response(200, json={"result": {"code": "abc"}})
        if path == "/v1/report/list":
            return httpx.Response(
                200, json={"result": {"reports": [{"code": "abc", "status": "success"}]}}
            )
        if path == "/v1/report/info":
            return httpx.Response(200, json={"result": {"code": "abc", "file": "https://f"}})
        if path == "/v2/returns/rfbs/get":
            return httpx.Response(
                200,
                json={
                    "returns": {
                        "available_actions": [{"action": {"id": -1, "name": "Отклонить"}}],
                        "rejection_reason": [{"id": 5, "name": "Причина"}],
                    }
                },
            )
        if path == "/v2/returns/rfbs/list":
            return httpx.Response(
                200,
                json={
                    "returns": [
                        {
                            "return_id": 9007199254740993,
                            "posting_number": "P-1",
                            "state": {"state_name": "Новый"},
                        }
                    ]
                },
            )
        return httpx.Response(200, json={})

    ozon_mock(handler)
    reports = "/ozon/reports/create"
    assert (await async_client.post(reports, json={"kind": "products"})).json() == {"code": "abc"}
    bad = await async_client.post(reports, json={"kind": "postings"})
    assert bad.status_code == 422
    period = {"kind": "postings", "start": "2026-11-01", "end": "2026-11-30"}
    assert (await async_client.post(reports, json=period)).json() == {"code": "abc"}
    assert sent["/v1/report/postings/create"]["filter"]["processed_at_from"].startswith("2026-1")
    assert (await async_client.get("/ozon/reports/files")).json()["items"][0]["status"] == "success"
    assert (await async_client.get("/ozon/reports/files/abc")).json()["file"] == "https://f"
    rows = (await async_client.get("/ozon/rfbs-returns")).json()["items"]
    return_id = "9007199254740993"
    assert rows[0]["state"] == "Новый" and rows[0]["id"] == return_id
    url = f"/ozon/rfbs-returns/{return_id}"
    assert (await async_client.get(f"{url}")).json()["actions"] == [{"id": -1, "name": "Отклонить"}]
    assert (await async_client.post(f"{url}/action", json={"id": -1})).status_code == 403
    monkeypatch.setattr(settings, "ozon_allow_product_writes", True)
    assert (await async_client.post(f"{url}/action", json={"id": 1020})).status_code == 409
    assert (await async_client.post(f"{url}/action", json={"id": -1})).status_code == 422
    upstream = "/v1/returns/rfbs/action/set"
    assert upstream not in sent
    decision = {"id": -1, "rejection_reason_id": 5, "comment": " Причина отказа "}
    assert (await async_client.post(f"{url}/action", json=decision)).json() == {"done": -1}
    assert sent[upstream] == {**decision, "return_id": int(return_id), "comment": "Причина отказа"}
    page = (await async_client.get("/ozon/rfbs-returns?limit=1")).json()
    assert page["next_id"] == return_id
    await async_client.get(f"/ozon/rfbs-returns?last_id={return_id}")
    assert sent["/v2/returns/rfbs/list"]["last_id"] == int(return_id)


async def test_premium_sections_and_paid_tariff_message(async_client, ozon_mock, monkeypatch):
    sent = {}

    def handler(path, data):
        sent[path] = data
        if path == "/v1/review/list":
            return httpx.Response(403, json={"message": "Premium Plus required"})
        if path == "/v3/chat/list":
            return httpx.Response(200, json={"chats": [{"chat_id": "c1", "unread_count": 2}]})
        if path == "/v3/chat/history":
            return httpx.Response(
                200,
                json={
                    "messages": [{"message_id": 1, "user": {"type": "Customer"}, "data": ["Hi"]}]
                },
            )
        return httpx.Response(200, json={})

    ozon_mock(handler)
    rows = (await async_client.get("/ozon/chats")).json()["items"]
    assert rows[0]["chat_id"] == "c1"
    history = (await async_client.get("/ozon/chats/c1/history")).json()["items"]
    assert history[0]["text"] == "Hi" and history[0]["user"] == "Customer"
    paid = await async_client.get("/ozon/reviews")
    assert paid.status_code == 502 and "платном тарифе" in paid.json()["detail"]
    body = {"text": "Спасибо"}
    assert (await async_client.post("/ozon/chats/c1/send", json=body)).status_code == 403
    monkeypatch.setattr(settings, "ozon_allow_product_writes", True)
    assert (await async_client.post("/ozon/chats/c1/send", json=body)).json() == {"sent": True}
    assert sent["/v1/chat/send/message"] == {"chat_id": "c1", "text": "Спасибо"}
    answer = await async_client.post("/ozon/questions/q1/answer", json=body)
    assert answer.status_code == 422
    await async_client.post("/ozon/questions/q1/answer", json={**body, "sku": 5})
    assert sent["/v1/question/answer/create"]["sku"] == 5
    await async_client.post("/ozon/reviews/r1/answer", json=body)
    opened = await async_client.post("/ozon/arbitration", json={"numbers": ["A-1"]})
    assert opened.json() == {"opened": 1}


async def test_finance_extras_discounts_and_cancellations(async_client, ozon_mock, monkeypatch):
    sent = {}

    def handler(path, data):
        sent[path] = data
        if path == "/v1/finance/balance":
            return httpx.Response(200, json={"total": {"closing_balance": {"value": 5}}})
        if path == "/v4/product/info/limit":
            return httpx.Response(200, json={"daily_create": {"limit": 10, "usage": 1}})
        if path == "/v1/actions/discounts-task/list":
            return httpx.Response(200, json={"result": [{"id": 3, "requested_price": 90}]})
        if path == "/v2/conditional-cancellation/list":
            return httpx.Response(200, json={"result": [{"cancellation_id": 8}]})
        if path == "/v1/report/marked-products-sales/create":
            return httpx.Response(200, json={"result": {"code": "mk"}})
        return httpx.Response(200, json={})

    ozon_mock(handler)
    get = async_client.get
    query = {"start": "2026-11-01", "end": "2026-11-30"}
    balance = (await get("/ozon/balance", params=query)).json()
    assert balance["data"]["total"]["closing_balance"]["value"] == 5
    long = {"start": "2026-01-01", "end": "2026-11-30"}
    assert (await get("/ozon/balance", params=long)).status_code == 422
    limits = (await get("/ozon/product-limits")).json()
    assert limits["data"]["daily_create"]["limit"] == 10
    assert (await get("/ozon/discount-requests")).json()["items"][0]["id"] == "3"
    assert (await get("/ozon/cancellations")).json()["items"][0]["cancellation_id"] == 8
    marked = await async_client.post(
        "/ozon/reports/create", json={"kind": "marked", "start": "2026-11-01"}
    )
    assert marked.json() == {"code": "mk"}
    assert sent["/v1/report/marked-products-sales/create"] == {"date": "2026-11"}
    post = async_client.post
    decline = {"comment": "нет"}
    assert (await post("/ozon/discount-requests/3/decline", json=decline)).status_code == 403
    monkeypatch.setattr(settings, "ozon_allow_product_writes", True)
    assert (await post("/ozon/discount-requests/3/approve", json={})).status_code == 422
    await post("/ozon/discount-requests/3/approve", json={"price": "95"})
    assert sent["/v1/actions/discounts-task/approve"]["tasks"][0]["approved_price"] == 95.0
    await post("/ozon/discount-requests/3/decline", json=decline)
    assert sent["/v1/actions/discounts-task/decline"]["tasks"][0]["seller_comment"] == "нет"
    await post("/ozon/cancellations/8/reject", json=decline)
    assert sent["/v2/conditional-cancellation/reject"] == {"cancellation_id": 8, "comment": "нет"}


async def test_seller_info_and_fbo_warehouses(async_client, ozon_mock):
    sent = {}

    def handler(path, data):
        sent[path] = data
        if path == "/v1/seller/info":
            return httpx.Response(200, json={"company": {"name": "ИП"}})
        return httpx.Response(200, json={"search": [{"name": "Хоругвино"}]})

    ozon_mock(handler)
    info = (await async_client.get("/ozon/seller-info")).json()
    assert info["data"]["company"]["name"] == "ИП"
    found = await async_client.get("/ozon/fbo-warehouses", params={"search": "Хоруг"})
    assert found.json()["data"]["search"][0]["name"] == "Хоругвино"
    assert sent["/v1/warehouse/fbo/list"]["search"] == "Хоруг"
    short = await async_client.get("/ozon/fbo-warehouses", params={"search": "Хо"})
    assert short.status_code == 422


async def test_compensation_reports(async_client, ozon_mock):
    sent = {}

    def handler(path, data):
        sent[path] = data
        return httpx.Response(200, json={"result": {"url": "https://f/x.csv"}})

    ozon_mock(handler)
    for name in ("compensation", "decompensation"):
        got = await async_client.get(f"/ozon/{name}", params={"month": "2026-11"})
        assert got.json()["data"]["url"] == "https://f/x.csv"
        assert sent[f"/v1/finance/{name}"] == {"date": "2026-11", "language": "DEFAULT"}
    assert (await async_client.get("/ozon/compensation", params={"month": "11"})).status_code == 422


async def test_report_code_polling_not_found_and_big_ids(async_client, ozon_mock):
    def handler(path, data):
        if path == "/v1/finance/compensation":
            return httpx.Response(200, json={"result": {"code": "C1"}})
        if path == "/v1/report/info":
            return httpx.Response(
                200, json={"result": {"code": "C1", "status": "success", "file": "https://f"}}
            )
        if path == "/v1/finance/decompensation":
            return httpx.Response(404, json={"message": "rpc error: code = NotFound desc = x"})
        if path == "/v1/actions/discounts-task/list":
            return httpx.Response(
                200,
                text='{"result": [{"id": 165801770108455468, "sku": 1}]}',
                headers={"content-type": "application/json"},
            )
        if path == "/v3/chat/list":
            return httpx.Response(
                200,
                json={
                    "chats": [
                        {"chat": {"chat_id": "c9", "chat_status": "Opened"}, "unread_count": 3}
                    ]
                },
            )
        return httpx.Response(200, json={})

    ozon_mock(handler)
    done = (await async_client.get("/ozon/compensation", params={"month": "2026-11"})).json()
    assert done["data"] == {"code": "C1", "status": "success", "file": "https://f", "error": None}
    missing = await async_client.get("/ozon/decompensation", params={"month": "2026-11"})
    assert missing.status_code == 502 and "документа нет" in missing.json()["detail"]
    ids = (await async_client.get("/ozon/discount-requests")).json()["items"]
    assert ids[0]["id"] == "165801770108455468"
    chat = (await async_client.get("/ozon/chats")).json()["items"][0]
    assert chat["chat_id"] == "c9" and chat["unread_count"] == 3


async def test_kit_composition_stock_and_removal_when_part_missing(
    async_client, test_session, created_storage, monkeypatch
):
    from dz_fastapi.models.autopart import AutoPart
    from dz_fastapi.models.brand import Brand
    from dz_fastapi.services.ozon_auto_stock import available_for_ozon

    warehouse = Warehouse(name="KIT stock")
    brand = Brand(name="SET")
    test_session.add_all([warehouse, brand])
    await test_session.flush()
    created_storage.warehouse_id = warehouse.id
    parts = [AutoPart(brand_id=brand.id, oem_number=f"P{i}", name=f"Деталь {i}") for i in range(3)]
    test_session.add_all(parts)
    await test_session.flush()
    first, second, kit = parts
    test_session.add(
        StockByLocation(autopart_id=first.id, storage_location_id=created_storage.id, quantity=9)
    )
    await test_session.commit()
    monkeypatch.setattr(settings, "ozon_fbs_warehouse_id", warehouse.id)

    body = {
        "components": [
            {"autopart_id": first.id, "quantity": 2},
            {"autopart_id": second.id, "quantity": 1},
        ]
    }
    assert (await async_client.put(f"/ozon/kits/{kit.id}", json=body)).json() == {"saved": True}
    got = (await async_client.get(f"/ozon/kits/{kit.id}")).json()
    assert got["available"] == 0  # у второй детали нет учёта: набор снят с продажи
    assert [c["kits"] for c in got["components"]] == [4, 0]
    assert got["components"][0]["oem"] == "P0" and got["components"][0]["brand"] == "SET"
    assert await available_for_ozon(test_session, kit.id, warehouse.id) == 0

    test_session.add(
        StockByLocation(autopart_id=second.id, storage_location_id=created_storage.id, quantity=3)
    )
    await test_session.commit()
    assert (await async_client.get(f"/ozon/kits/{kit.id}")).json()["available"] == 3
    assert await available_for_ozon(test_session, kit.id, warehouse.id) == 3

    assert (await async_client.delete(f"/ozon/kits/{kit.id}")).json() == {"cleared": True}
    assert (await async_client.get(f"/ozon/kits/{kit.id}")).json() == {
        "components": [],
        "available": None,
    }


async def test_realization_reports_by_number(async_client, ozon_mock):
    def handler(path, data):
        if path == "/v1/report/finance/realization/list":
            assert data == {"from": "2026-11-01", "to": "2026-11-30"}
            return httpx.Response(200, json={"reports": [{"number": "ABC", **data}]})
        assert data == {"number": "ABC"}
        if path == "/v1/report/finance/realization/number/create":
            return httpx.Response(200, json={"code": "file-1"})
        assert path == "/v1/report/finance/realization/number/posting/create"
        return httpx.Response(200, json={})

    ozon_mock(handler)
    root = "/ozon/reports/realization"
    request = await async_client.get(f"{root}/numbers?start=2026-11-01&end=2026-11-30")
    assert request.json()["items"] == [
        {"number": "ABC", "from": "2026-11-01", "to": "2026-11-30"}
    ]
    ordinary = await async_client.post(
        f"{root}/files", json={"number": "ABC", "kind": "realization"}
    )
    assert ordinary.json() == {"code": "file-1", "status": "waiting"}
    postings = await async_client.post(
        f"{root}/files", json={"number": "ABC", "kind": "postings"}
    )
    assert postings.json() == {"status": "unavailable"}


async def test_fbo_booking_and_approval_preserve_identifiers(
    async_client, ozon_mock, monkeypatch
):
    draft_id = 9007199254740993
    approved_act = 100
    sent = {}

    def handler(path, data):
        sent[path] = data
        responses = {
            "/v1/draft/crossdock/create": {"draft_id": draft_id},
            "/v2/draft/create/info": {"status": "SUCCESS", "clusters": []},
            "/v2/draft/timeslot/info": {"result": {"drop_off_warehouse_timeslots": {}}},
            "/v2/draft/supply/create": {"draft_id": draft_id},
            "/v2/draft/supply/create/status": {"status": "SUCCESS", "order_id": draft_id + 1},
            "/v1/supply-order/act/summary/get": {
                "supplies_acts": [
                    {
                        "supply_acts": [
                            {"act_id": approved_act, "act_state": "AWAITING_APPROVAL_BY_SELLER"}
                        ]
                    },
                ]
            },
            "/v1/supply-order/act/accept": {"operation_id": "approval-1"},
        }
        return httpx.Response(200, json=responses[path])

    ozon_mock(handler)
    root = "/ozon/fbo"
    draft = {
        "cluster_id": 11,
        "items": [{"sku": str(draft_id), "quantity": 3}],
        "dropoff": {"warehouse_id": 42, "warehouse_type": "CROSS_DOCK"},
    }
    monkeypatch.setattr(settings, "ozon_allow_fbo_writes", False)
    assert (await async_client.post(f"{root}/drafts", json=draft)).status_code == 403
    monkeypatch.setattr(settings, "ozon_allow_fbo_writes", True)
    response = await async_client.post(f"{root}/drafts", json=draft)
    assert response.json() == {"draft_id": str(draft_id)}
    upstream = sent["/v1/draft/crossdock/create"]
    assert upstream["delivery_info"]["drop_off_warehouse"]["warehouse_id"] == 42
    assert upstream["cluster_info"]["items"] == [{"sku": draft_id, "quantity": 3}]
    url = f"{root}/drafts/{draft_id}"
    assert (await async_client.get(url)).json()["status"] == "SUCCESS"
    placement = {"supply_type": "CROSSDOCK", "cluster_id": 11, "warehouse_id": 0}
    today = datetime.now(MOSCOW).date().isoformat()
    query = await async_client.post(
        f"{url}/slots", json={**placement, "date_from": today, "date_to": today}
    )
    assert query.status_code == 200
    assert sent["/v2/draft/timeslot/info"]["selected_cluster_warehouses"] == [
        {"macrolocal_cluster_id": 11, "storage_warehouse_id": 0}
    ]
    slot_from, slot_to = "2026-12-10T10:00:00+03:00", "2026-12-10T11:00:00+03:00"
    response = await async_client.post(
        f"{url}/book",
        json={**placement, "from_in_timezone": slot_from, "to_in_timezone": slot_to},
    )
    assert response.json()["draft_id"] == str(draft_id)
    assert sent["/v2/draft/supply/create"]["timeslot"] == {
        "from_in_timezone": slot_from,
        "to_in_timezone": slot_to,
    }
    assert (await async_client.get(f"{url}/booking")).json()["order_id"] == str(draft_id + 1)
    approval = f"{root}/orders/50/acts"
    assert (await async_client.post(f"{approval}/9/approve")).status_code == 409
    assert "/v1/supply-order/act/accept" not in sent
    assert (await async_client.post(f"{approval}/{approved_act}/approve")).json() == {
        "operation_id": "approval-1"
    }


async def test_payout_plan_blocks_ambiguity_and_exports_only_matches(
    async_client,
    ozon_mock,
    test_session,
):
    ozon_mock(lambda *_: pytest.fail("No Ozon request is needed for bank reconciliation"))
    day = date(2026, 11, 25)
    bank = BankAccount(account_number="40702810000000000001", bank_name="Банк", bik="044525001")
    statement = BankStatement(bank_account=bank, period_from=day, period_to=day)
    company = CompanyProfile(ozon_account_id="123", inn="1111111111", full_name="ИП Тест")
    record = OzonRecord(
        account_id="123",
        dataset="cash-flow",
        external_id="N1",
        status="ok",
        synced_at=datetime.now(MOSCOW),
        payload={
            "payments": [
                {"currency_code": "RUB", "payment": "-123.45"},
                {"currency_code": "RUB", "payment": "25"},
            ]
        },
    )
    test_session.add_all(
        [
            User(id=1, email="ozon-batch@example.com", password_hash="test"),
            company,
            record,
        ]
    )
    transactions = []
    for index, amount in enumerate(["123.45", "25", "25"], start=1):
        txn = BankTransaction(
            statement=statement,
            doc_number=str(index),
            doc_date=day,
            value_date=day,
            currency="RUB",
            amount=Decimal(amount),
            direction=BankTxnDirection.INCOMING,
            counterparty_inn="1234567890",
            counterparty_name="Озон",
            counterparty_account="40702810000000000002",
            counterparty_bik="044525002",
        )
        test_session.add(txn)
        transactions.append(txn)
    await test_session.commit()
    body = {
        "bank_account_id": bank.id,
        "payer_inn": "1234567890",
        "start": day.isoformat(),
        "end": day.isoformat(),
    }
    root = "/ozon/payout/N1"
    plan = (await async_client.post(f"{root}/plan", json=body)).json()
    assert [row["status"] for row in plan] == ["ready", "ambiguous"]
    bad = [{"payment_index": 1, "transaction_id": transactions[1].id}]
    assert (
        await async_client.post(f"{root}/apply", json={**body, "matches": bad})
    ).status_code == 409
    matches = [{"payment_index": 0, "transaction_id": transactions[0].id}]
    response = await async_client.post(f"{root}/apply", json={**body, "matches": matches})
    assert response.json() == {"matched": 1}
    export = await async_client.get(f"{root}/bank-export?bank_account_id={bank.id}")
    assert export.status_code == 200, export.text
    parsed = parse_1c_exchange(export.content)
    assert not parsed.errors
    assert [txn.amount for txn in parsed.transactions] == [Decimal("123.45")]
    assert parsed.account_number == bank.account_number


def test_daily_accruals_summarize_signed_amounts_per_currency():
    assert daily_accruals([
        {"amount": "900.05"}, {"amount": "-120.10"},
        {"amount": {"amount": "12.34", "currency_code": "USD"}},
        {"amount": {"amount": "-2.00", "currency_code": "USD"}},
    ]) == {
        "count": 4,
        "totals": [
            {"currency": "RUB", "credits": "900.05", "debits": "-120.10", "net": "779.95"},
            {"currency": "USD", "credits": "12.34", "debits": "-2.00", "net": "10.34"},
        ],
    }


async def test_warehouse_details_and_disabled_rename(async_client, ozon_mock, monkeypatch):
    id_fbs = 9007199254740993
    address = {"address": "Москва", "latitude": 55.7, "longitude": 37.6}
    calls = []

    def handler(path, data):
        calls.append(path)
        if path == "/v2/warehouse/list":
            return httpx.Response(200, json={
                "warehouses": [
                    {
                        "warehouse_id": id_fbs, "name": "Основной", "is_rfbs": False,
                        "status": "ACTIVE", "address_info": address,
                        "first_mile": {"type": "DROP_OFF"}, "working_days": ["MONDAY"],
                    },
                    {"warehouse_id": 25, "is_rfbs": True, "address_info": address},
                ],
                "has_next": False,
            })
        if path == "/v1/warehouse/fbs/update":
            assert data == {
                "warehouse_id": id_fbs, "name": "Новое название",
                "address_coordinates": {"latitude": 55.7, "longitude": 37.6},
            }
            return httpx.Response(200, json={"operation_id": "op-id"})
        if path == "/v1/warehouse/operation/status":
            assert data["operation_id"] == "op-id"
            return httpx.Response(200, json={"status": "SUCCESS"})
        assert path == "/v2/delivery-method/list"
        assert data["filter"] == {"warehouse_ids": ["25"]}
        return httpx.Response(
            200, json={"delivery_methods": [{"id": id_fbs, "warehouse_id": 25}], "has_next": False}
        )

    ozon_mock(handler)
    assert (await async_client.post("/ozon/sync/warehouses", json={})).status_code == 200
    rows = (await async_client.get("/ozon/records/warehouses")).json()["items"]
    warehouse = next(row for row in rows if row["id"] == str(id_fbs))
    assert warehouse["data"]["address_info"]["address"] == "Москва"
    assert warehouse["data"]["first_mile"]["type"] == "DROP_OFF"
    rename = f"/ozon/warehouses/{id_fbs}/rename"
    body = {"name": "Новое название"}
    monkeypatch.setattr(settings, "ozon_allow_warehouse_writes", False)
    assert (await async_client.post(rename, json=body)).status_code == 403
    monkeypatch.setattr(settings, "ozon_allow_warehouse_writes", True)
    assert (await async_client.post("/ozon/warehouses/25/rename", json=body)).status_code == 422
    assert "/v1/warehouse/fbs/update" not in calls
    assert (await async_client.post(rename, json=body)).json() == {"operation_id": "op-id"}
    status = await async_client.get("/ozon/warehouses/operation-status?operation_id=op-id")
    assert status.json()["status"] == "SUCCESS"
    methods = (await async_client.get("/ozon/delivery-methods?warehouse_id=25")).json()["items"]
    assert methods[0]["id"] == str(id_fbs) and methods[0]["warehouse_id"] == "25"


def test_ozon_deductions_estimate_payout_range():
    tariff = {"acquiring": 10, "commissions": {
        "sales_percent_fbs": 20, "fbs_deliv_to_customer_amount": 25,
        "fbs_first_mile_min_amount": 0, "fbs_first_mile_max_amount": 30,
        "fbs_direct_flow_trans_min_amount": 40, "fbs_direct_flow_trans_max_amount": 60,
    }}
    result = ozon_deductions("1000", tariff)
    assert (result["commission"], result["payout_min"], result["payout_max"]) == (200, 675, 725)
    assert ozon_deductions("1000", None)["payout_max"] is None


async def test_ozon_batch_scan_picks_and_packs_oldest_posting(
    async_client,
    ozon_mock,
    test_session,
    created_customers,
    created_autopart,
    created_storage,
):
    test_session.add(User(id=1, email="ozon-batch-scan@example.com", password_hash="test"))
    warehouse = Warehouse(name="FBS batch")
    test_session.add(warehouse)
    await test_session.flush()
    created_storage.warehouse_id = warehouse.id
    test_session.add(StockByLocation(
        autopart_id=created_autopart.id, storage_location_id=created_storage.id, quantity=5,
    ))
    created_autopart.barcode = "BATCH-CODE"
    await test_session.commit()
    postings = [
        {
            "posting_number": number, "status": "awaiting_deliver", "shipment_date": date_,
            "products": [{"offer_id": "P", "sku": 99, "quantity": 1, "price": "120",
                          "currency_code": "RUB"}],
        }
        for number, date_ in (("LATE", "2026-12-25T10:00:00Z"), ("SOON", "2026-12-21T10:00:00Z"))
    ]

    def handler(path, payload):
        if path == "/v4/product/info/stocks":
            return httpx.Response(200, json={"items": [{"offer_id": "P"}]})
        assert path == "/v4/posting/fbs/list"
        return httpx.Response(200, json={"postings": postings, "has_next": False})

    ozon_mock(handler)
    for dataset in ("fbs", "products"):
        assert (await async_client.post(f"/ozon/sync/{dataset}", json={})).status_code == 200
    assert (await async_client.put(
        "/ozon/offers/P", json={"autopart_id": created_autopart.id, "vat_rate": "22.00"},
    )).status_code == 200
    params = {"customer_id": created_customers[0].id, "warehouse_id": warehouse.id}
    for number in ("LATE", "SOON"):
        response = await async_client.post(f"/ozon/fbs/{number}/import", json=params)
        assert response.status_code == 200, response.text

    root = "/customer-orders/assembly/ozon-batch"
    batch = (await async_client.get(root)).json()
    assert (batch["items"][0]["total"], batch["items"][0]["picked"]) == (2, 0)
    assert [(row["posting_number"], row["quantity"], row["assembled"], row["offer_id"])
            for row in batch["sheet"]] == [("LATE", 1, True, "P"), ("SOON", 1, True, "P")]
    assert {row["place"] for row in batch["sheet"]} == {created_storage.name}
    assert len(batch["labels"]) == 2
    assert batch["labels"][0]["oem_number"] and batch["labels"][0]["brand"]

    for number, left in (("SOON", 1), ("LATE", 0)):
        # первое отправление — сканером, второе — кнопкой «Собрано»
        body = {"code": "BATCH-CODE"} if left else {"autopart_id": created_autopart.id}
        response = await async_client.post(f"{root}/scan", json=body)
        assert response.status_code == 200, response.text
        assert response.json() == {
            "posting_number": number, "complete": True, "packed": True, "warning": None,
        }
        assert sum(row["total"] for row in (await async_client.get(root)).json()["items"]) == left
    again = await async_client.post(f"{root}/scan", json={"code": "BATCH-CODE"})
    assert again.status_code == 409


async def test_ozon_batch_run_makes_one_draft_and_posts_after_all(
    async_client, ozon_mock, test_session, created_customers, created_autopart,
    created_storage, monkeypatch,
):
    monkeypatch.setattr(settings, "ozon_allow_fbs_assembly", True)
    test_session.add(User(id=1, email="ozon-batch-run@example.com", password_hash="test"))
    warehouse = Warehouse(name="FBS run")
    test_session.add(warehouse)
    await test_session.flush()
    created_storage.warehouse_id = warehouse.id
    test_session.add(StockByLocation(
        autopart_id=created_autopart.id, storage_location_id=created_storage.id, quantity=5,
    ))
    await test_session.commit()
    postings = {
        number: {
            "posting_number": number, "status": "awaiting_packaging",
            "tpl_integration_type": "ozon", "shipment_date": "2026-12-25T10:00:00Z",
            "products": [{"offer_id": "P", "sku": 99, "quantity": 1, "price": "120",
                          "currency_code": "RUB"}],
        }
        for number in ("ONE", "TWO", "LOST")
    }
    shipped, cancelled = [], []

    def handler(path, payload):
        if path == "/v4/product/info/stocks":
            return httpx.Response(200, json={"items": [{"offer_id": "P"}]})
        if path == "/v4/posting/fbs/list":
            return httpx.Response(200, json={
                "postings": list(postings.values()), "has_next": False,
            })
        if path == "/v3/posting/fbs/get":
            return httpx.Response(200, json={"result": postings[payload["posting_number"]]})
        if path == "/v4/posting/fbs/ship":
            shipped.append(payload["posting_number"])
            return httpx.Response(200, json={"result": [payload["posting_number"]]})
        assert path == "/v2/posting/fbs/cancel", path
        cancelled.append(payload["posting_number"])
        return httpx.Response(200, json={"result": True})

    ozon_mock(handler)
    for dataset in ("fbs", "products"):
        assert (await async_client.post(f"/ozon/sync/{dataset}", json={})).status_code == 200
    assert (await async_client.put(
        "/ozon/offers/P", json={"autopart_id": created_autopart.id, "vat_rate": "22.00"},
    )).status_code == 200
    params = {"customer_id": created_customers[0].id, "warehouse_id": warehouse.id}
    for number in postings:
        response = await async_client.post(f"/ozon/fbs/{number}/import", json=params)
        assert response.status_code == 200, response.text

    root = "/customer-orders/assembly/ozon-batch"
    # после загрузки товар оказался под артикулом DZ: берём его
    twin = AutoPart(
        brand_id=created_autopart.brand_id,
        oem_number=f"DZ{created_autopart.oem_number}", name="Двойник",
    )
    brand = await test_session.get(Brand, created_autopart.brand_id)
    brand.name = "DRAGONZAP"
    test_session.add(twin)
    await test_session.flush()
    await test_session.execute(
        update(StockByLocation)
        .where(StockByLocation.autopart_id == created_autopart.id)
        .values(autopart_id=twin.id)
    )
    await test_session.commit()
    batch = (await async_client.get(root)).json()
    assert {row["article"] for row in batch["sheet"]} == {f"DRAGONZAP {twin.oem_number}"}
    assert {row["place"] for row in batch["sheet"]} == {created_storage.name}
    created_autopart = twin

    run = (await async_client.post(f"{root}/run")).json()
    assert (run["count"], run["problems"]) == (3, []), run
    assert sorted(shipped) == ["LOST", "ONE", "TWO"]
    assert (await async_client.post(f"{root}/run")).status_code == 409

    async def sheet():
        data = (await async_client.get(f"{root}/runs/{run['document_id']}")).json()
        return sorted((row["posting_number"], row["quantity"], row["place"])
                      for row in data["sheet"])

    place = created_storage.name
    assert await sheet() == [("LOST", 1, place), ("ONE", 1, place), ("TWO", 1, place)]
    assert len((await async_client.get(f"{root}/runs")).json()) == 1

    async def document_status():
        return await test_session.scalar(
            select(ShipmentDocument.status)
            .where(ShipmentDocument.id == run["document_id"])
            .execution_options(populate_existing=True)
        )

    async def accept(number):
        postings[number] = {**postings[number], "status": "delivering"}
        response = await async_client.post(f"/ozon/fbs/{number}/confirm")
        assert response.status_code == 200, response.text

    await accept("ONE")
    await accept("TWO")
    assert await document_status() == ShipmentDocumentStatus.DRAFT

    response = await async_client.post(f"{root}/LOST/not-found", json={"reason_id": 352})
    assert response.status_code == 200, response.text
    assert cancelled == ["LOST"]
    assert await sheet() == [("ONE", 1, place), ("TWO", 1, place)]
    assert await document_status() == ShipmentDocumentStatus.POSTED
    rows = (await async_client.get("/ozon/records/fbs")).json()["items"]
    assert rows[0]["id"] == "LOST" and rows[0]["workflow"]["not_found"] is True
    left = await test_session.scalar(
        select(StockByLocation.quantity)
        .where(StockByLocation.autopart_id == created_autopart.id)
        .execution_options(populate_existing=True)
    )
    assert left == 3


async def test_ozon_sheet_asks_ozon_for_missing_photos(monkeypatch):
    class Client:
        async def attach_images(self, postings):
            for product in postings[0]["products"]:
                product["images"] = ["https://example.test/1.jpg"]

    @asynccontextmanager
    async def seller(account):
        yield Client()

    monkeypatch.setattr(ozon_batch, "open_seller", seller)
    sheet = [{"offer_id": "A", "image": None}, {"offer_id": "B", "image": "old"}]
    await ozon_batch.add_images("1", sheet)
    assert [row["image"] for row in sheet] == ["https://example.test/1.jpg", "old"]


async def test_ozon_import_receives_from_pricelist_what_cells_lack(
    async_client, ozon_mock, test_session, created_customers, created_autopart,
    created_storage, created_providers,
):
    test_session.add(User(id=1, email="ozon-price@example.com", password_hash="test"))
    warehouse = Warehouse(name="FBS price")
    test_session.add(warehouse)
    await test_session.flush()
    created_storage.warehouse_id = warehouse.id
    provider = created_providers[0]
    provider.is_own_price = True
    pricelist = PriceList(provider_id=provider.id, date=date(2026, 1, 1))
    test_session.add(pricelist)
    await test_session.flush()
    test_session.add(PriceListAutoPartAssociation(
        pricelist_id=pricelist.id, autopart_id=created_autopart.id, quantity=36, price=100,
    ))
    await test_session.commit()
    postings = [
        {
            "posting_number": number, "status": "awaiting_deliver",
            "shipment_date": "2026-12-25T10:00:00Z",
            "products": [{"offer_id": "P", "sku": 99, "quantity": 1, "price": "120",
                          "currency_code": "RUB"}],
        }
        for number in ("A", "B")
    ]

    def handler(path, payload):
        if path == "/v4/product/info/stocks":
            return httpx.Response(200, json={"items": [{"offer_id": "P"}]})
        assert path == "/v4/posting/fbs/list"
        return httpx.Response(200, json={"postings": postings, "has_next": False})

    ozon_mock(handler)
    for dataset in ("fbs", "products"):
        assert (await async_client.post(f"/ozon/sync/{dataset}", json={})).status_code == 200
    assert (await async_client.put(
        "/ozon/offers/P", json={"autopart_id": created_autopart.id, "vat_rate": "22.00"},
    )).status_code == 200
    params = {"customer_id": created_customers[0].id, "warehouse_id": warehouse.id}
    part_id = created_autopart.id
    for number in ("A", "B"):
        response = await async_client.post(f"/ozon/fbs/{number}/import", json=params)
        assert response.status_code == 200, response.text

    async def on_shelf():
        return await test_session.scalar(select(func.sum(StockByLocation.quantity)).where(
            StockByLocation.autopart_id == part_id
        ))

    assert await on_shelf() == 2
    documents = (await test_session.scalars(select(StockDocument))).all()
    assert [row.sync_status for row in documents] == [SyncStatus.SYNCED] * 2

    root = "/customer-orders/assembly/ozon-batch"
    batch = (await async_client.get(root)).json()
    assert {row["place"] for row in batch["sheet"]} == {"PRICE"}
    for _ in range(2):
        response = await async_client.post(f"{root}/scan", json={"autopart_id": part_id})
        assert response.status_code == 200, response.text
        assert response.json()["packed"] is True
    assert await test_session.scalar(select(func.count(StockDocument.id))) == 2
    detail = (await async_client.get(f"/autoparts/{part_id}/detail/")).json()
    assert detail["wholesale_price_pricelist"] == 100


async def test_posting_money_opens_with_card_and_history(
    async_client, ozon_mock, test_session,
):
    posting = {
        "posting_number": "M-1", "status": "awaiting_deliver",
        "shipment_date": "2026-12-25T10:00:00Z",
        "products": [{"offer_id": "P", "sku": 99, "quantity": 1, "price": "675",
                      "currency_code": "RUB"}],
    }

    def handler(path, payload):
        if path == "/v4/posting/fbs/list":
            return httpx.Response(200, json={"postings": [posting], "has_next": False})
        assert path == "/v5/product/info/prices", path
        return httpx.Response(200, json={"items": [{
            "offer_id": "P", "acquiring": 6.75,
            "commissions": {"sales_percent_fbs": 47, "fbs_deliv_to_customer_amount": 25,
                            "fbs_first_mile_min_amount": 10, "fbs_first_mile_max_amount": 10,
                            "fbs_direct_flow_trans_min_amount": 30,
                            "fbs_direct_flow_trans_max_amount": 282},
        }]})

    ozon_mock(handler)
    assert (await async_client.post("/ozon/sync/fbs", json={})).status_code == 200
    response = await async_client.get("/ozon/fbs/M-1/money")

    assert response.status_code == 200, response.text
    item = response.json()["items"][0]
    assert (item["logistics_min"], item["logistics_max"], item["usual_count"]) == (65, 317, 0)

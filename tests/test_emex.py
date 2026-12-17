import json
from datetime import date, datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import UUID

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from dz_fastapi.models.partner import (
    CustomerOrder,
    CustomerOrderConfig,
    CustomerOrderItem,
    CustomerPriceList,
    CustomerPriceListConfig,
    CustomerPriceListExportRow,
    StockOrderItem,
)
from dz_fastapi.services import customer_orders, emex, emex_orders

UPLOAD = "c46046a0-4b56-4d12-8d81-fa08d2d79c18"


async def configured(session, customer):
    config = CustomerPriceListConfig(
        customer_id=customer.id, name="Emex", emex_price_list_code="ABCD",
    )
    session.add(config)
    await session.commit()
    return config


def client(mock):
    return lambda config_id: httpx.AsyncClient(
        base_url=emex.EMEX_URL, transport=httpx.MockTransport(mock),
    )


async def prepare_price(session, config, **summary):
    price = CustomerPriceList(
        customer_id=config.customer_id, customer_config_id=config.id, generation_summary=summary,
    )
    session.add(price)
    await session.flush()
    session.add(CustomerPriceListExportRow(
        customer_pricelist_id=price.id, advertised_brand="BOSCH", advertised_oem="A123",
        normalized_brand="BOSCH", normalized_oem="A123", price=Decimal("1250.50"),
        quantity=6, multiplicity=2,
    ))
    await session.commit()
    return price


@pytest.mark.asyncio
@pytest.mark.parametrize("rejected", [0, 1])
async def test_emex_replace_uses_saved_snapshot_and_waits_for_status(
    test_session, created_customers, monkeypatch, rejected,
):
    from dz_fastapi.services.process import send_pricelist

    config = await configured(test_session, created_customers[0])
    price = await prepare_price(
        test_session, config, source_freshness=[{"excluded_from_delivery": True}],
    )
    calls = []

    def mock(req):
        calls.append((req.method, req.url.path))
        if req.url.path.endswith("/ABCD"):
            return httpx.Response(200, json={
                "isEnabled": True, "currencyCode": "RUR", "isProductsInStock": True,
            })
        if req.url.path.endswith("/replace"):
            return httpx.Response(201, json={"sessionId": UPLOAD})
        if req.url.path.endswith("/parts"):
            assert json.loads(req.content) == {"partNumber": 1, "rows": [{
                "makeName": "BOSCH", "detailNumber": "A123", "price": 1250.50,
                "quantity": 6, "pack": 2, "partDescription": None,
            }]}
            return httpx.Response(202, json={"receivedPartRows": 1, "receivedTotalRows": 1})
        if req.url.path.endswith("/start"):
            return httpx.Response(202, json={"status": "queued"})
        if req.url.path.endswith("/errors/rows"):
            return httpx.Response(200, json={"items": [{"errorCode": "BRAND_NOT_FOUND"}]})
        assert UUID(req.url.path.split("/")[-1]) == UUID(UPLOAD)
        return httpx.Response(200, json={
            "status": "completed", "receivedRows": 1,
            "rejectedRows": rejected, "unknownBrandsCount": rejected,
        })

    monkeypatch.setattr(emex, "emex_client", client(mock))
    assert await send_pricelist(
        test_session, None, created_customers[0], config, None, "", "",
        customer_pricelist_id=price.id,
    ) == "queued"
    assert price.published_at is None
    assert await emex.publish_pricelist(test_session, config, price.id) == "queued"
    await test_session.rollback()
    await emex.refresh_pending_prices(async_sessionmaker(test_session.bind, expire_on_commit=False))
    await test_session.refresh(price)
    assert price.generation_status == "sent"
    assert price.published_at is not None
    assert price.send_error is None
    assert price.generation_summary["emex"]["rejectedRows"] == rejected
    assert sum(path.endswith("/replace") for _, path in calls) == 1


@pytest.mark.asyncio
async def test_emex_empty_snapshot_does_not_replace_remote_price(
    test_session, created_customers, monkeypatch,
):
    config = await configured(test_session, created_customers[0])
    price = CustomerPriceList(
        customer_id=config.customer_id, customer_config_id=config.id,
        generation_summary={"source_freshness": [{"excluded_from_delivery": True}]},
    )
    test_session.add(price)
    await test_session.commit()

    def mock(req):
        assert req.method == "GET"
        assert req.url.path.endswith("/ABCD")
        return httpx.Response(200, json={
            "isEnabled": True, "currencyCode": "RUR", "isProductsInStock": True,
        })

    monkeypatch.setattr(emex, "emex_client", client(mock))
    with pytest.raises(emex.EmexError, match="Пустой прайс"):
        await emex.publish_pricelist(test_session, config, price.id)


def test_offer_validation_and_bounded_parts():
    row = SimpleNamespace(
        advertised_brand="BOSCH", advertised_oem="0780", advertised_name=None,
        price=Decimal("10.2"), quantity=1, multiplicity=1,
    )
    with pytest.raises(emex.EmexError, match="повторяется"):
        list(emex.offer_rows([row, row], in_stock=True))
    [offer] = emex.offer_rows([row], in_stock=True)
    assert offer["detailNumber"] == "0780"
    assert [part for part, _ in emex.encode_parts([offer] * 5, max_rows=2)] == [1, 2, 3]


@pytest.mark.asyncio
async def test_emex_import_deduplicates_and_does_not_repeat_unknown_response(
    test_session, created_customers, monkeypatch,
):
    config = await configured(test_session, created_customers[0])
    remote = {
        "priceListCode": "ABCD", "orderDetailSubId": 1001, "globalId": None,
        "makeName": "BOSCH", "detailNumber": "123", "orderDate": "2026-12-08T10:00:00Z",
        "status": "new", "orderedQuantity": 3, "unitPriceRur": 150, "confirmedQuantity": None,
    }
    answers = []

    def mock(req):
        if req.method == "GET":
            return httpx.Response(200, json={"items": [dict(remote)]})
        answers.append(json.loads(req.content))
        raise httpx.ReadTimeout("response lost", request=req)

    monkeypatch.setattr(emex_orders, "emex_client", client(mock))
    args = (test_session, config.id, date(2026, 12, 8), date(2026, 12, 9))
    assert (await emex_orders.import_orders(*args))["created"] == 1
    assert (await emex_orders.import_orders(*args))["created"] == 0
    order = await test_session.scalar(select(CustomerOrder))
    result = await emex_orders.respond_orders(test_session, config.id, {order.id: 0})
    assert result["orders"][0]["response"]["state"] == "unknown"
    with pytest.raises(emex.EmexError, match="сверьте"):
        await emex_orders.respond_orders(test_session, config.id, {order.id: 0})
    assert answers == [{"items": [{"orderDetailSubId": 1001, "quantity": 0}]}]
    await test_session.rollback()
    remote.update(status="declined", confirmedQuantity=0)
    await emex_orders.import_orders(*args)
    await test_session.refresh(order)
    assert order.external_payload["response"]["state"] == "applied"


@pytest.mark.asyncio
async def test_emex_auto_selects_gxqo_source_only_for_current_new_orders(
    test_session, created_customers, created_autopart, monkeypatch,
):
    config = await configured(test_session, created_customers[0])
    config.emex_price_list_code = "GXQO"
    config.emex_import_orders = True
    order_config = CustomerOrderConfig(
        customer_id=config.customer_id, pricelist_config_id=config.id,
        oem_col=0, brand_col=1, qty_col=2,
    )
    test_session.add(order_config)
    emex_meta = {"code": "GXQO", "status": "completed"}
    published = await prepare_price(test_session, config, emex=emex_meta)
    published.generation_status = "sent"
    published.published_at = datetime(2026, 12, 8, 9, tzinfo=timezone.utc)
    later = await prepare_price(test_session, config, emex=emex_meta)
    later.generation_status = "sent"
    later.published_at = datetime(2026, 12, 8, 11, tzinfo=timezone.utc)
    await test_session.commit()
    config_id, price_id, order_config_id = config.id, published.id, order_config.id
    autopart_id = created_autopart.id

    async def current_offers(session, selected_config, aliases, *, required_oems):
        assert selected_config.id == config_id
        assert required_oems in ({"A123"}, {"MISSING"})
        return {("A123", "BOSCH"): customer_orders.OfferRow(
            autopart_id=autopart_id, provider_id=0, provider_config_id=None,
            quantity=6, price=1250.50, supplier_price=1000, is_own_price=True,
        )}

    monkeypatch.setattr(customer_orders, "_build_current_offers", current_offers)
    rows = [
        {
            "priceListCode": "GXQO", "orderDetailSubId": sub_id,
            "makeName": "BOSCH", "detailNumber": oem, "orderDate": "2026-12-08T10:00:00Z",
            "status": "new", "orderedQuantity": 2, "unitPriceRur": 1250.50,
        }
        for sub_id, oem in [(1, "MISSING"), (2, "A123"), (3, "A123")]
    ]

    def mock(req):
        assert req.method == "GET"
        return httpx.Response(200, json={"items": rows})

    monkeypatch.setattr(emex_orders, "emex_client", client(mock))
    args = (test_session, config_id, date(2026, 12, 8), date(2026, 12, 9))
    assert (await emex_orders.import_orders(*args))["created"] == 3
    rows[2]["status"] = "delivered"
    for _ in range(2):
        await emex_orders.import_orders(*args, auto_codes={"GXQO"})
    orders = (await test_session.scalars(
        select(CustomerOrder).order_by(CustomerOrder.external_order_id),
    )).all()
    assert [row.status for row in orders] == ["NEW", "PROCESSED", "NEW"]
    assert orders[0].processing_state is None
    assert orders[1].external_payload["pricelist_routing"]["pricelist_id"] == price_id
    assert orders[1].order_config_id == order_config_id
    assert orders[2].external_payload["remote"]["status"] == "delivered"
    stock_items = (await test_session.scalars(select(StockOrderItem))).all()
    assert len(stock_items) == 1
    assert stock_items[0].quantity == 2
    item = await test_session.get(CustomerOrderItem, stock_items[0].customer_order_item_id)
    assert item.order_id == orders[1].id


@pytest.mark.asyncio
async def test_emex_workspace_pdf_and_operation_scope(
    async_client, test_session, created_customers, monkeypatch,
):
    from dz_fastapi.api import emex as api

    config = await configured(test_session, created_customers[0])

    def mock(req):
        assert req.url.path == "/api/v1/supplier-deliveries/12/qr"
        return httpx.Response(200, content=b"%PDF-emex")

    monkeypatch.setattr(api, "emex_client", client(mock))
    url = f"/emex/{config.id}/operations"
    response = await async_client.post(f"{url}/delivery_qr", json={"record_id": 12})
    assert response.status_code == 200 and response.content == b"%PDF-emex"
    response = await async_client.post(f"{url}/arbitrary_route", json={})
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_emex_invoice_preview_from_posted_shipment(
    async_client, test_session, created_customers, created_autopart,
):
    from dz_fastapi.models.inventory import (
        ShipmentDocument,
        ShipmentDocumentItem,
        ShipmentDocumentItemLotAllocation,
        StockLot,
    )
    from dz_fastapi.models.partner import CustomerOrderItem

    config = await configured(test_session, created_customers[0])
    created_autopart.weight = 1.25
    order = CustomerOrder(
        customer_id=config.customer_id, external_source="emex", external_order_id="test-1",
        external_payload={"config_id": config.id, "remote": {
            "orderDetailSubId": 722, "makeName": "BOSCH", "detailNumber": "A123",
            "confirmedQuantity": 2, "invoicedQuantity": 0,
        }},
        items=[CustomerOrderItem(brand="BOSCH", oem="A123", requested_qty=2, ship_qty=2)],
    )
    lot = StockLot(
        autopart_id=created_autopart.id, initial_quantity=2, remaining_quantity=0,
        country_code="156", gtd_number="10702030/010624/0001234",
    )
    doc = ShipmentDocument(customer_id=config.customer_id, doc_number="TEST-001", status="posted")
    test_session.add_all([order, lot, doc])
    await test_session.flush()
    line = ShipmentDocumentItem(
        document_id=doc.id, autopart_id=created_autopart.id,
        customer_order_item_id=order.items[0].id, quantity=2, price=Decimal("750.00"),
        vat_rate=Decimal("22.00"),
    )
    test_session.add(line)
    await test_session.flush()
    test_session.add(ShipmentDocumentItemLotAllocation(
        shipment_document_item_id=line.id, stock_lot_id=lot.id, quantity=2,
    ))
    await test_session.commit()

    res = await async_client.get(f"/emex/{config.id}/invoices/from-shipment/{doc.id}")
    assert res.status_code == 200, res.text
    data = res.json()
    assert data["warnings"] == []
    [item] = data["body"]["details"]
    assert item["orderDetailSubId"] == 722 and item["countryCode"] == 156
    amounts = item["taxAmount"], item["amountWithoutTax"], item["fullPrice"]
    assert amounts == (270.49, 1229.51, 1500)


def test_emex_schedule_requires_explicit_activation():
    from dz_fastapi.services.process import customer_pricelist_requires_draft

    config = SimpleNamespace(
        emex_price_list_code="ABCD", emex_auto_publish=False, id=1, additional_filters={},
    )
    assert customer_pricelist_requires_draft(config)
    config.emex_auto_publish = True
    assert not customer_pricelist_requires_draft(config)


@pytest.mark.asyncio
async def test_emex_manual_processing_selects_its_pricelist(
    test_session, created_customers, monkeypatch,
):
    config = await configured(test_session, created_customers[0])
    other = CustomerPriceListConfig(customer_id=config.customer_id, name="Другой прайс")
    test_session.add(other)
    await test_session.flush()
    unrelated = CustomerOrderConfig(
        customer_id=config.customer_id, pricelist_config_id=other.id,
        oem_col=0, brand_col=1, qty_col=2,
    )
    correct = CustomerOrderConfig(
        customer_id=config.customer_id, pricelist_config_id=config.id,
        oem_col=0, brand_col=1, qty_col=2,
    )
    order = CustomerOrder(
        customer_id=config.customer_id, external_source="emex", external_order_id="test-process",
        external_payload={"config_id": config.id},
        items=[CustomerOrderItem(brand="BOSCH", oem="A123", requested_qty=2)],
    )
    test_session.add_all([unrelated, correct, order])
    await test_session.commit()

    async def process(session, chosen, received, rows):
        assert chosen.id == correct.id
        assert received.id == order.id and rows[0].requested_qty == 2
        return [], []

    monkeypatch.setattr(customer_orders, "_process_manual_rows", process)
    await customer_orders.process_manual_customer_order(test_session, order.id)


@pytest.mark.asyncio
async def test_emex_api_closes_held_email_only_when_identity_matches(
    test_session, created_customers, monkeypatch,
):
    config = await configured(test_session, created_customers[0])
    emails = [
        CustomerOrder(
            customer_id=config.customer_id, order_number="Emex-1001",
            processing_state="EMEX_EMAIL_REVIEW", status="ERROR",
            external_payload={"emex_config_id": config.id, "emex_rows": [row]},
        )
        for row in [["123", "bosch", 3], ["123", "bosch", 4]]
    ]
    test_session.add_all(emails)
    await test_session.commit()
    remote = {
        "priceListCode": "ABCD", "orderDetailSubId": 1001, "globalId": 2001,
        "makeName": "BOSCH", "detailNumber": "123", "orderDate": "2026-12-08T10:00:00Z",
        "status": "new", "orderedQuantity": 3, "unitPriceRur": 150,
    }
    monkeypatch.setattr(emex_orders, "emex_client", client(
        lambda req: httpx.Response(200, json={"items": [remote]}),
    ))
    result = await emex_orders.import_orders(
        test_session, config.id, date(2026, 12, 8), date(2026, 12, 9),
    )
    assert result["created"] == 1
    assert emails[0].deleted_at
    assert emails[0].processing_state == "EMEX_EMAIL_DUPLICATE"
    assert emails[1].deleted_at is None
    matching = await emex_orders.matching_email_order(
        test_session, config, "Заказ №2001",
        [{"oem": "1-23", "brand": "BOSCH", "quantity": 3}],
    )
    assert matching.id == emails[0].external_payload["duplicate_of"]


@pytest.mark.asyncio
@pytest.mark.parametrize("timeout", [False, True])
async def test_emex_stickers_use_one_remote_document_and_dedicated_printer(
    test_session, created_customers, monkeypatch, timeout,
):
    from dz_fastapi.models.printing import PrintDevice, PrintJob
    from dz_fastapi.services import emex_stickers

    config = await configured(test_session, created_customers[0])
    printer = PrintDevice(machine_id="warehouse", display_name="Emex tape", system_name="Zebra")
    test_session.add(printer)
    await test_session.flush()
    config.emex_sticker_printer_id = printer.id
    shipment = SimpleNamespace(id=12, customer_id=config.customer_id, doc_number="ТЕСТ-12")
    job = await emex_stickers.enqueue_stickers(test_session, shipment, None)
    await test_session.commit()
    calls = []

    async def draft(*args):
        return {"body": {"documentNumber": shipment.doc_number}, "warnings": []}

    def mock(req):
        calls.append(req.url.path)
        if req.url.path.endswith("/create"):
            assert json.loads(req.content)["stickerType"] == "supplierStickered"
            if timeout:
                raise httpx.ReadTimeout("response lost", request=req)
            return httpx.Response(200, json={"documentId": 456, "invoiceId": 0})
        if req.url.path.endswith("/print"):
            assert json.loads(req.content) == {"format": "tape"}
            return httpx.Response(200, content=b"%PDF-emex")
        return httpx.Response(200, json={})

    monkeypatch.setattr(emex_stickers, "invoice_from_shipment", draft)
    monkeypatch.setattr(emex_stickers, "emex_client", client(mock))
    factory = async_sessionmaker(test_session.bind, expire_on_commit=False)
    for _ in range(3):
        await emex_stickers.prepare_sticker_jobs(factory)
    row = await test_session.get(PrintJob, job["job_id"], populate_existing=True)
    assert row.device_id == printer.id
    assert row.status == ("emex_unknown" if timeout else "pending")
    assert row.pdf_base64 == (None if timeout else "JVBERi1lbWV4")
    assert len(calls) == (1 if timeout else 3)
    if not timeout:
        from dz_fastapi.api.print_jobs import claim_print_jobs

        legacy = await claim_print_jobs("warehouse", 10, False, None, test_session)
        assert legacy == []
        claimed = await claim_print_jobs("warehouse", 10, True, None, test_session)
        assert [item["pdf_base64"] for item in claimed] == ["JVBERi1lbWV4"]
        assert claimed[0]["printer_name"] == printer.system_name
    with pytest.raises(ValueError, match="Emex"):
        await emex_stickers.cancel_unstarted_stickers(test_session, shipment.id)
    await test_session.rollback()


@pytest.mark.asyncio
@pytest.mark.parametrize("document_id", [456, None])
async def test_emex_unknown_job_is_resolved_by_admin(
    test_session, document_id,
):
    from dz_fastapi.api.print_jobs import EmexResolveInput, resolve_emex_job
    from dz_fastapi.models.printing import PrintDevice, PrintJob

    printer = PrintDevice(machine_id="warehouse", display_name="Tape", system_name="Zebra")
    test_session.add(printer)
    await test_session.flush()
    job = PrintJob(
        request_key="emex-stickers-resolve", device_id=printer.id, kind="label",
        title="Emex", html="", status="emex_unknown", error="Проверьте документ",
        emex_context={"config_id": 1, "shipment_id": 7, "create_started": True},
    )
    test_session.add(job)
    await test_session.commit()

    await resolve_emex_job(job.id, EmexResolveInput(document_id=document_id), None, test_session)
    await test_session.refresh(job)

    assert job.status == "emex_prepare" and job.error is None
    assert job.emex_context.get("document_id") == document_id
    assert job.emex_context.get("create_started") == (True if document_id else None)

    with pytest.raises(Exception, match="не ждёт"):
        await resolve_emex_job(job.id, EmexResolveInput(document_id=1), None, test_session)


def test_price_parts_stay_below_gateway_body_limit():
    offer = {
        "makeName": "BOSCH", "detailNumber": "A123456789", "price": 1250.5,
        "quantity": 6, "pack": 2, "partDescription": "Фильтр масляный двигателя",
    }
    parts = list(emex.encode_parts([offer] * 20_000))
    assert len(parts) > 1
    assert all(sum(len(row) + 1 for row in rows) < 512 * 1024 for _, rows in parts)
    assert sum(len(rows) for _, rows in parts) == 20_000

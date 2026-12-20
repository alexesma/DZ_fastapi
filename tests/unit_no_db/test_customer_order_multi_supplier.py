from io import BytesIO
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pandas as pd
import pytest
from openpyxl import Workbook, load_workbook

from dz_fastapi.crud.partner import crud_pricelist
from dz_fastapi.models.partner import CustomerOrderItem, SupplierOrderItem
from dz_fastapi.services import customer_orders as service
from dz_fastapi.services.partssoft_order_reconciliation import (
    local_order_fingerprint,
    remote_order_fingerprint,
)


def _offer(provider_id, quantity, purchase_price, customer_offer_price):
    return service.OfferRow(
        autopart_id=4680,
        provider_id=provider_id,
        provider_config_id=provider_id + 100,
        quantity=quantity,
        price=customer_offer_price,
        supplier_price=purchase_price,
        is_own_price=False,
        vat_rate=22,
    )


def test_order_fingerprint_accepts_items_without_row_index():
    remote = {
        "order_items": [
            {"oem": "4861933010", "make_name": "TOYOTA", "qnt": 6, "cost": 2596},
        ],
    }
    local = SimpleNamespace(items=[SimpleNamespace(
        oem="4861933010", brand="TOYOTA", requested_qty=6,
        requested_price=2596,
    )])

    assert local_order_fingerprint(local) == remote_order_fingerprint(remote)


@pytest.mark.asyncio
async def test_latest_pricelist_can_exclude_inactive_versions():
    session = SimpleNamespace(execute=AsyncMock(return_value=SimpleNamespace(
        scalars=lambda: SimpleNamespace(first=lambda: None),
    )))

    await crud_pricelist.get_latest_pricelist_by_config(
        session, 44, active_only=True,
    )

    statement = session.execute.call_args.args[0]
    assert "is_active IS true" in str(statement)


def test_one_row_uses_cheaper_supplier_then_fills_from_second_supplier():
    aruda = _offer(930, 78, 32.9, 82.25)
    vladimirberg = _offer(938, 156, 80, 88)
    aruda.alternatives = (vladimirberg,)
    config = SimpleNamespace(price_warning_pct=5)
    row = service.ParsedOrderRow(6, "9030122013", "TOYOTA", None, 150, 88)
    allocated = {}

    plan = service._plan_customer_order_allocations(config, row, aruda, None, allocated)

    assert [(part.offer.provider_id, part.quantity) for part in plan.allocations] == [
        (930, 78), (938, 72),
    ]
    assert plan.reject_qty == 0
    assert allocated == {(930, 4680): 78, (938, 4680): 72}

    second_row = service.ParsedOrderRow(7, "9030122013", "TOYOTA", None, 100, 88)
    second_plan = service._plan_customer_order_allocations(
        config, second_row, aruda, None, allocated,
    )
    assert [(part.offer.provider_id, part.quantity) for part in second_plan.allocations] == [
        (938, 84),
    ]
    assert second_plan.reject_qty == 16


def test_expensive_candidate_is_skipped_before_allocating_stock():
    expensive = _offer(930, 78, 32.9, 120)
    acceptable = _offer(938, 156, 80, 88)
    expensive.alternatives = (acceptable,)
    row = service.ParsedOrderRow(6, "9030122013", "TOYOTA", None, 72, 88)
    allocated = {}

    plan = service._plan_customer_order_allocations(
        SimpleNamespace(price_warning_pct=5), row, expensive, None, allocated,
    )

    assert [(part.offer.provider_id, part.quantity) for part in plan.allocations] == [
        (938, 72),
    ]
    assert plan.reject_qty == 0
    assert (930, 4680) not in allocated


def test_rejection_audit_records_each_supplier_and_price_decision():
    expensive = _offer(930, 56, 5000, 7982.50)
    expensive.pricelist_id = 10
    affordable = _offer(938, 58, 2100, 2703.75)
    affordable.pricelist_id = 11
    expensive.alternatives = (affordable,)
    config = SimpleNamespace(price_warning_pct=5)
    row = service.ParsedOrderRow(0, "4861933010", "TOYOTA", None, 6, 2596)

    snapshot = service._offer_decision_snapshot(
        config, row, expensive, 2596, {},
    )

    assert [(candidate["provider_id"], candidate["pricelist_id"],
             candidate["decision"]) for candidate in snapshot["candidates"]] == [
        (930, 10, "price_too_high"),
        (938, 11, "eligible"),
    ]


def test_profit_order_accounts_for_input_vat():
    with_vat = _offer(930, 5, 120, 130)
    without_vat = _offer(938, 5, 105, 130)
    without_vat.vat_rate = None

    assert sorted((without_vat, with_vat), key=service._offer_profit_rank) == [
        with_vat, without_vat,
    ]


@pytest.mark.asyncio
async def test_current_offers_keep_second_supplier_and_rank_by_net_cost(monkeypatch):
    def source(provider_id, config_id, markup):
        provider = SimpleNamespace(vat_rate=22, is_vat_payer=True)
        provider_config = SimpleNamespace(
            provider=provider, mailing_included_brands=[],
        )
        return SimpleNamespace(
            enabled=True,
            provider_config_id=config_id,
            provider_config=provider_config,
            markup=markup,
            brand_markups={},
            brand_filters={},
            position_filters={},
            min_price=None,
            max_price=None,
            min_quantity=None,
            max_quantity=None,
            additional_filters={},
            provider_id=provider_id,
        )

    sources = [source(930, 33, 150), source(938, 44, 10)]
    config = SimpleNamespace(
        id=11,
        individual_markups={},
        default_filters={},
        brand_filters=[],
        category_filter=[],
        price_intervals=[],
        position_filters=[],
        supplier_quantity_filters=[],
        additional_filters={},
        own_filters={},
        other_filters={},
        supplier_filters={},
        general_markup=1,
        own_price_list_markup=1,
        third_party_markup=1,
    )
    monkeypatch.setattr(service, "_get_order_offer_sources", AsyncMock(
        return_value=sources,
    ))
    monkeypatch.setattr(
        service.crud_pricelist,
        "get_latest_pricelist_by_config",
        AsyncMock(
            side_effect=lambda session, provider_config_id, active_only: SimpleNamespace(
                id=provider_config_id,
            ),
        ),
    )

    async def fetch(_pricelist_id, _session, *, oem_numbers):
        provider_id, price, quantity = (
            (930, 32.9, 78) if _pricelist_id == 33 else (938, 80, 156)
        )
        assert oem_numbers == {"9030122013", "L9030122013"}  # + префикс LYKMC
        return pd.DataFrame([{
            "autopart_id": 4680,
            "provider_id": provider_id,
            "provider_config_id": _pricelist_id,
            "oem_number": "9030122013",
            "brand": "TOYOTA",
            "quantity": quantity,
            "price": price,
            "is_own_price": False,
        }])

    monkeypatch.setattr(service.crud_pricelist, "fetch_pricelist_dataframe", fetch)

    offers = await service._build_current_offers(
        None, config, required_oems={"9030122013"},
    )

    primary = offers[("9030122013", "TOYOTA")]
    assert all(
        call.kwargs["active_only"] is True
        for call in service.crud_pricelist.get_latest_pricelist_by_config.call_args_list
    )
    assert primary.provider_id == 930
    assert primary.quantity == 78
    assert primary.price == pytest.approx(82.25)
    assert [(offer.provider_id, offer.quantity, offer.price)
            for offer in primary.alternatives] == [(938, 156, 88.0)]


@pytest.mark.asyncio
async def test_processing_creates_separate_supplier_lines_for_one_customer_row(monkeypatch):
    aruda = _offer(930, 78, 32.9, 82.25)
    aruda.alternatives = (_offer(938, 156, 80, 88),)
    monkeypatch.setattr(
        service,
        "_prepare_customer_order_context",
        AsyncMock(return_value=(
            {}, {("9030122013", "TOYOTA"): aruda}, {}, object(),
        )),
    )
    monkeypatch.setattr(service, "assert_customer_credit_available", AsyncMock())
    monkeypatch.setattr(service, "_get_or_create_open_supplier_order", AsyncMock(
        side_effect=lambda session, provider_id, provider_config_id: SimpleNamespace(
            id=provider_id + 1000,
        ),
    ))

    class Session:
        def __init__(self):
            self.added = []
            self.next_id = 1

        async def scalars(self, _statement):
            return SimpleNamespace(all=lambda: [])

        def add(self, item):
            if isinstance(item, CustomerOrderItem) and item.id is None:
                item.id = self.next_id
                self.next_id += 1
            self.added.append(item)

        async def flush(self):
            pass

        async def commit(self):
            pass

    session = Session()
    config = SimpleNamespace(customer_id=946, price_warning_pct=5, price_tolerance_pct=2)
    order = SimpleNamespace(id=5899, external_payload={})
    row = service.ParsedOrderRow(6, "9030122013", "TOYOTA", None, 150, 88)

    items, rejected = await service._process_manual_rows(
        session, config, order, [row],
    )

    assert rejected == []
    assert [(item.supplier_id, item.requested_qty, item.ship_qty) for item in items] == [
        (930, 78, 78), (938, 72, 72),
    ]
    supplier_lines = [item for item in session.added if isinstance(item, SupplierOrderItem)]
    assert [(item.supplier_order_id, item.quantity, float(item.price))
            for item in supplier_lines] == [(1930, 78, 32.9), (1938, 72, 80.0)]
    assert [item.customer_order_item_id for item in supplier_lines] == [1, 2]


def test_response_file_aggregates_allocations_into_original_row():
    items = [
        SimpleNamespace(row_index=2, ship_qty=78, reject_qty=0, requested_price=88),
        SimpleNamespace(row_index=2, ship_qty=72, reject_qty=0, requested_price=88),
    ]
    config = SimpleNamespace(
        qty_col=2,
        ship_qty_col=3,
        reject_qty_col=4,
        ship_price_col=5,
        ship_mode=service.CUSTOMER_ORDER_SHIP_MODE.WRITE_SHIP_QTY,
    )
    workbook = Workbook()
    sheet = workbook.active
    sheet.cell(row=2, column=3).value = 150
    source = BytesIO()
    workbook.save(source)
    source.seek(0)

    response = service._apply_response_updates_excel(source, config, items)
    updated = load_workbook(response).active

    assert updated.cell(row=2, column=4).value == 150
    assert updated.cell(row=2, column=6).value == 88

    csv_config = SimpleNamespace(**{
        **vars(config),
        "ship_mode": service.CUSTOMER_ORDER_SHIP_MODE.WRITE_REJECT_QTY,
    })
    csv_source = BytesIO(b"header,brand,qty,ship,reject,price\npart,TOYOTA,150,0,0,0\n")
    csv_items = [
        SimpleNamespace(row_index=1, ship_qty=78, reject_qty=0, requested_price=88),
        SimpleNamespace(row_index=1, ship_qty=67, reject_qty=0, requested_price=88),
        SimpleNamespace(row_index=1, ship_qty=0, reject_qty=5, requested_price=88),
    ]
    csv_response = service._apply_response_updates_csv(csv_source, csv_config, csv_items)
    csv_response.seek(0)
    csv = pd.read_csv(csv_response, header=None)
    assert int(csv.iat[1, 4]) == 5


def test_customer_forward_keeps_one_original_line_after_supplier_split():
    parts = [
        SimpleNamespace(
            row_index=6, oem="9030122013", brand="TOYOTA", name="Кольцо",
            requested_qty=78, requested_price=88, reject_reason_text=None,
        ),
        SimpleNamespace(
            row_index=6, oem="9030122013", brand="TOYOTA", name="Кольцо",
            requested_qty=72, requested_price=88, reject_reason_text=None,
        ),
    ]
    order = SimpleNamespace(id=5899, order_number="#", items=parts)

    rows, quantity, amount = service._build_customer_order_forward_rows(order)

    assert quantity == 150
    assert amount == 13200
    assert len(rows) == 1
    assert rows[0]["qty"] == 150
    assert rows[0]["sum"] == 13200


def test_partssoft_duplicate_matching_sees_original_customer_quantity():
    local = SimpleNamespace(items=[
        SimpleNamespace(
            row_index=6, oem="9030122013", brand="TOYOTA",
            requested_qty=78, requested_price=88,
        ),
        SimpleNamespace(
            row_index=6, oem="9030122013", brand="TOYOTA",
            requested_qty=72, requested_price=88,
        ),
    ])
    remote = {"order_items": [{
        "oem": "9030122013", "make_name": "TOYOTA", "qnt": 150, "cost": 88,
    }]}

    assert local_order_fingerprint(local) == remote_order_fingerprint(remote)


def _multiple_offer(provider_id, quantity, multiplicity):
    offer = _offer(provider_id, quantity, 50, 60)
    offer.multiplicity = multiplicity
    return offer


def test_quantity_below_supplier_multiplicity_is_rejected():
    config = SimpleNamespace(price_warning_pct=5)
    row = service.ParsedOrderRow(1, "1420407761G050", "HAMMERSCHMIDT", None, 1, 62)

    plan = service._plan_customer_order_allocations(
        config, row, _multiple_offer(930, 47, 4), None, {},
    )

    assert plan.allocations == ()
    assert plan.reject_reason == "MULTIPLICITY"
    assert plan.reject_qty == 1
    assert plan.multiplicity == 4


def test_quantity_is_rounded_down_to_supplier_multiplicity():
    config = SimpleNamespace(price_warning_pct=5)
    row = service.ParsedOrderRow(1, "1420407761G050", "HAMMERSCHMIDT", None, 6, 62)

    plan = service._plan_customer_order_allocations(
        config, row, _multiple_offer(930, 47, 4), None, {},
    )

    assert [part.quantity for part in plan.allocations] == [4]
    assert plan.reject_qty == 2
    assert plan.reject_reason == "PARTIAL_STOCK"
    assert plan.multiplicity_blocked


def test_remainder_below_multiplicity_goes_to_next_supplier():
    config = SimpleNamespace(price_warning_pct=5)
    first = _multiple_offer(930, 47, 4)
    first.alternatives = (_multiple_offer(938, 10, 1),)
    row = service.ParsedOrderRow(1, "X", "TOYOTA", None, 6, 62)

    plan = service._plan_customer_order_allocations(config, row, first, None, {})

    assert [(p.offer.provider_id, p.quantity) for p in plan.allocations] == [
        (930, 4), (938, 2),
    ]
    assert plan.reject_qty == 0


def test_stock_already_reserved_by_open_supplier_orders_is_not_resold():
    config = SimpleNamespace(price_warning_pct=5)
    offer = _multiple_offer(930, 5, 1)
    row = service.ParsedOrderRow(1, "X", "TOYOTA", None, 5, 62)

    plan = service._plan_customer_order_allocations(
        config, row, offer, None, {(930, 4680): 3},
    )

    assert [part.quantity for part in plan.allocations] == [2]
    assert plan.reject_qty == 3


@pytest.mark.asyncio
async def test_reserve_counts_only_orders_placed_after_pricelist_load():
    from datetime import datetime
    from zoneinfo import ZoneInfo

    msk = ZoneInfo("Europe/Moscow")
    loaded = datetime(2026, 12, 10, 10, 0, tzinfo=msk)
    results = [
        [(7, loaded, None)],
        [
            (930, 4680, datetime(2026, 12, 10, 9, 0, tzinfo=msk), 3),
            (930, 4680, datetime(2026, 12, 10, 11, 0, tzinfo=msk), 2),
            (930, 4680, datetime(2026, 12, 10, 12, 0, tzinfo=msk), 1),
        ],
    ]
    session = SimpleNamespace(execute=AsyncMock(side_effect=[
        SimpleNamespace(all=lambda rows=rows: rows) for rows in results
    ]))
    offer = _offer(930, 10, 50, 60)
    offer.pricelist_id = 7

    reserved = await service._load_reserved_supplier_stock(
        session, {("X", "TOYOTA"): offer}, exclude_order_id=5,
    )

    assert reserved == {(930, 4680): 3}


def test_auto_confirm_query_skips_orders_sent_to_stub():
    import inspect

    from dz_fastapi.services import supplier_order_responses as responses

    source = inspect.getsource(responses._auto_confirm_orders_without_response_timeout)
    assert "SupplierOrder.sent_to_stub.is_(False)" in source


@pytest.mark.asyncio
async def test_reserve_counts_own_stock_orders_created_after_pricelist_load():
    from datetime import datetime
    from zoneinfo import ZoneInfo

    msk = ZoneInfo("Europe/Moscow")
    loaded = datetime(2026, 12, 10, 10, 0, tzinfo=msk)
    results = [
        [(9, loaded, None)],
        [],
        [
            (4680, datetime(2026, 12, 10, 9, 0, tzinfo=msk), 4),
            (4680, datetime(2026, 12, 10, 13, 0, tzinfo=msk), 2),
        ],
    ]
    session = SimpleNamespace(execute=AsyncMock(side_effect=[
        SimpleNamespace(all=lambda rows=rows: rows) for rows in results
    ]))
    offer = _offer(1, 10, 50, 60)
    offer.is_own_price = True
    offer.pricelist_id = 9

    reserved = await service._load_reserved_supplier_stock(
        session, {("X", "TOYOTA"): offer}, exclude_order_id=3,
    )

    assert reserved == {(1, 4680): 2}


@pytest.mark.asyncio
async def test_honest_sign_exclusion_rule_applies_to_order_offers(monkeypatch):
    provider_config = SimpleNamespace(
        provider=SimpleNamespace(vat_rate=22, is_vat_payer=True),
        mailing_included_brands=[],
    )
    source = SimpleNamespace(
        enabled=True, provider_config_id=33, provider_config=provider_config,
        markup=1, brand_markups={}, brand_filters={}, position_filters={},
        min_price=None, max_price=None, min_quantity=None, max_quantity=None,
        additional_filters={}, provider_id=930,
    )
    config = SimpleNamespace(
        id=11, individual_markups={}, brand_filters=[], category_filter=[],
        price_intervals=[], position_filters=[], supplier_quantity_filters=[],
        additional_filters={}, own_filters={}, other_filters={}, supplier_filters={},
        general_markup=1, own_price_list_markup=1, third_party_markup=1,
        default_filters={"rules": [
            {"field": "honest_sign", "mode": "exclude", "values": [5]},
        ]},
    )
    monkeypatch.setattr(service, "_get_order_offer_sources", AsyncMock(return_value=[source]))
    monkeypatch.setattr(
        service.crud_pricelist, "get_latest_pricelist_by_config",
        AsyncMock(return_value=SimpleNamespace(id=33)),
    )

    async def fetch(_pricelist_id, _session, *, oem_numbers):
        return pd.DataFrame([
            {"autopart_id": 1, "provider_id": 930, "provider_config_id": 33,
             "oem_number": "121510100101999", "brand": "RAVENOL", "quantity": 5,
             "price": 100, "is_own_price": False},
            {"autopart_id": 2, "provider_id": 930, "provider_config_id": 33,
             "oem_number": "9030122013", "brand": "TOYOTA", "quantity": 5,
             "price": 50, "is_own_price": False},
        ])

    async def attach(df, _session, _cache):
        df = df.copy()
        df["__honest_sign_category_ids"] = df["autopart_id"].map(
            lambda value: (5,) if value == 1 else ()
        )
        return df

    monkeypatch.setattr(service.crud_pricelist, "fetch_pricelist_dataframe", fetch)
    monkeypatch.setattr(service, "_attach_catalog_filter_dimensions", attach)

    offers = await service._build_current_offers(None, config)

    assert ("121510100101999", "RAVENOL") not in offers
    assert ("9030122013", "TOYOTA") in offers

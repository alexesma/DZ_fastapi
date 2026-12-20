"""LYKMC: «L + артикул» показываем без префикса, заказываем с ним, приходуем DZ."""

from types import SimpleNamespace

import pandas as pd
from sqlalchemy import select

from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.partner import SupplierReceipt, SupplierReceiptItem
from dz_fastapi.services.customer_orders import _build_supplier_order_rows
from dz_fastapi.services.lykmc import (
    merge_offers,
    public_oem,
    relabel_receipt_items,
    rename_lykmc_rows,
)


def test_public_oem_strips_the_prefix_for_lykmc_only():
    assert public_oem("LYKMC", "L5207300K00") == "5207300K00"
    assert public_oem("HAVAL", "L5207300K00") is None
    assert public_oem("LYKMC", "5207300K00") is None


def test_price_rows_are_shown_under_the_original_brand():
    df = pd.DataFrame([
        {"brand": "HAVAL", "oem_number": "5207300K00", "price": 120.0},
        {"brand": "LYKMC", "oem_number": "L5207300K00", "price": 100.0},
    ])

    result = rename_lykmc_rows(df)

    assert result[["brand", "oem_number"]].values.tolist() == [
        ["HAVAL", "5207300K00"], ["HAVAL", "5207300K00"],
    ]


def test_search_hides_the_pricier_duplicate_of_the_same_supplier():
    def offer(provider, brand, oem, price):
        return SimpleNamespace(
            provider_id=provider, provider_config_id=provider,
            brand_name=brand, oem_number=oem, price=price,
        )

    result = merge_offers([
        offer(1, "HAVAL", "5207300K00", 120),
        offer(1, "LYKMC", "L5207300K00", 100),
        offer(2, "HAVAL", "5207300K00", 130),
    ])

    assert [(o.provider_id, o.brand_name, o.oem_number, o.price) for o in result] == [
        (1, "HAVAL", "5207300K00", 100), (2, "HAVAL", "5207300K00", 130),
    ]


def test_supplier_gets_the_prefixed_article():
    autopart = SimpleNamespace(
        oem_number="L5207300K00", name="Деталь", brand=SimpleNamespace(name="LYKMC")
    )
    item = SimpleNamespace(
        autopart=autopart, oem_number="5207300K00", autopart_name=None,
        quantity=1, price=10, customer_order_item_id=None,
    )

    rows, _, _ = _build_supplier_order_rows(SimpleNamespace(items=[item]))

    assert (rows[0]["brand"], rows[0]["oem"]) == ("LYKMC", "L5207300K00")


async def test_receipt_is_taken_as_our_dz_part(test_session, created_providers):
    lykmc, dragonzap = Brand(name="LYKMC"), Brand(name="DRAGONZAP")
    test_session.add_all([lykmc, dragonzap])
    await test_session.flush()
    source = AutoPart(brand_id=lykmc.id, oem_number="L5207300K00", name="Деталь")
    test_session.add(source)
    receipt = SupplierReceipt(provider_id=created_providers[0].id)
    test_session.add(receipt)
    await test_session.flush()
    test_session.add(SupplierReceiptItem(
        receipt_id=receipt.id, autopart_id=source.id,
        oem_number="L5207300K00", brand_name="LYKMC", received_quantity=2,
    ))
    await test_session.flush()

    await relabel_receipt_items(test_session, receipt.id)

    item = await test_session.scalar(select(SupplierReceiptItem))
    part = await test_session.get(AutoPart, item.autopart_id)
    assert (item.brand_name, item.oem_number, part.brand_id) == (
        "DRAGONZAP", "DZ5207300K00", dragonzap.id,
    )

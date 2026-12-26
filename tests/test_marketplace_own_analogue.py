import pytest

from dz_fastapi.models.autopart import AutoPart, StorageLocation
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.inventory import StockByLocation, Warehouse
from dz_fastapi.services.marketplace_shipped import _own_donor


@pytest.mark.asyncio
async def test_shipped_order_takes_our_dz_twin_but_not_a_foreign_brand(test_session):
    own, foreign = Brand(name="DRAGONZAP"), Brand(name="TOYOTA")
    warehouse = Warehouse(name="Ozon")
    test_session.add_all([own, foreign, warehouse])
    await test_session.flush()
    parts = {
        key: AutoPart(brand_id=brand.id, oem_number=oem, name=key)
        for key, brand, oem in (
            ("ordered", own, "F1"), ("twin", own, "DZF1"),
            ("other", foreign, "T1"), ("other_dz", own, "DZT1"),
        )
    }
    place = StorageLocation(name="A1", warehouse_id=warehouse.id)
    test_session.add_all([*parts.values(), place])
    await test_session.flush()
    for key in ("twin", "other_dz"):
        test_session.add(StockByLocation(
            autopart_id=parts[key].id, storage_location_id=place.id, quantity=3,
        ))
    await test_session.flush()

    donor = await _own_donor(test_session, parts["ordered"].id, warehouse.id, 2)
    assert donor == parts["twin"].id
    assert await _own_donor(test_session, parts["ordered"].id, warehouse.id, 4) is None
    assert await _own_donor(test_session, parts["other"].id, warehouse.id, 1) is None

import pytest

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.autopart import StorageLocation
from dz_fastapi.models.inventory import StockByLocation, Warehouse
from dz_fastapi.models.one_c import OneCPriceExport
from dz_fastapi.models.partner import SupplierReceipt, SupplierReceiptItem
from dz_fastapi.models.settings import CompanyProfile
from dz_fastapi.services.one_c_prices import (
    apply_price_result,
    price_jobs,
    request_cost_export,
    request_export,
)


@pytest.mark.asyncio
async def test_prices_go_in_batches(test_session):
    with pytest.raises(ValueError, match="Нет товаров"):
        await request_export(test_session)

    export = OneCPriceExport(
        lines=[{"ref": str(number), "price": 1.0} for number in range(700)],
        total=700, processed=0, written=0, status="pending",
    )
    test_session.add(export)
    await test_session.flush()

    job = (await price_jobs(test_session))[0]
    assert len(job["lines"]) == 500
    await apply_price_result(test_session, {"id": export.id, "offset": 0, "written": 480})
    # повторный ответ о той же порции не двигает очередь
    await apply_price_result(test_session, {"id": export.id, "offset": 0, "written": 480})
    job = (await price_jobs(test_session))[0]
    assert job["offset"] == 500 and len(job["lines"]) == 200
    await apply_price_result(test_session, {"id": export.id, "offset": 500, "written": 200})
    assert export.status == "done" and export.written == 680
    assert await price_jobs(test_session) == []


@pytest.mark.asyncio
async def test_purchase_prices_go_once_then_only_after_new_receipts(
    test_session, created_providers, created_autopart,
):
    warehouse = Warehouse(name="Основной склад")
    test_session.add(warehouse)
    await test_session.flush()
    location = StorageLocation(name="A 1", warehouse_id=warehouse.id)
    test_session.add(location)
    await test_session.flush()
    receipt = SupplierReceipt(provider_id=created_providers[0].id, posted_at=now_moscow())
    test_session.add_all([
        StockByLocation(
            autopart_id=created_autopart.id, storage_location_id=location.id, quantity=3
        ),
        receipt,
    ])
    await test_session.flush()
    test_session.add(SupplierReceiptItem(
        receipt_id=receipt.id, autopart_id=created_autopart.id,
        received_quantity=3, price=410,
    ))
    test_session.add(CompanyProfile(short_name="ООО", inn="9731061118"))
    await test_session.flush()

    export = await request_cost_export(test_session)
    [job] = await price_jobs(test_session)
    assert job["kind"] == "Учетная цена" and job["lines"][0]["price"] == 410
    await apply_price_result(test_session, {"id": export.id, "offset": 0, "written": 1})
    assert await request_cost_export(test_session) is None

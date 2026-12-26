import pytest

from dz_fastapi.models.one_c import OneCPriceExport
from dz_fastapi.services.one_c_prices import apply_price_result, price_jobs, request_export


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

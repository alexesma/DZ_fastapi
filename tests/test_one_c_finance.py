import pytest

from dz_fastapi.services.one_c_finance import finance_jobs, finance_report, store_finance


@pytest.mark.asyncio
async def test_finance_snapshot_is_refreshed_once_an_hour(test_session):
    assert (await finance_jobs(test_session))[0]["month_start"].endswith("-01T00:00:00")
    assert (await finance_report(test_session))["rows"] == []

    await store_finance(test_session, "2026-12-01T00:00:00", [{"name": "Клиент"}])

    assert await finance_jobs(test_session) == []
    report = await finance_report(test_session)
    assert report["rows"] == [{"name": "Клиент"}] and report["updated_at"]

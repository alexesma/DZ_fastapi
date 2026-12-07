import asyncio
from contextlib import asynccontextmanager

import pytest

from dz_fastapi.services import pricelist_download_jobs as jobs


@asynccontextmanager
async def _fake_session():
    yield object()


def _factory():
    return _fake_session()


@pytest.fixture(autouse=True)
def _clean():
    jobs._JOBS.clear()
    yield
    jobs._JOBS.clear()


@pytest.mark.asyncio
async def test_job_finishes_and_second_start_is_not_duplicated():
    gate = asyncio.Event()
    calls = []

    async def runner(_session, provider_id, config_id):
        calls.append((provider_id, config_id))
        await gate.wait()
        return {"detail": "ok", "stats": {"rows": 3}}

    job, started = jobs.start_job(1, 2, runner=runner, session_factory=_factory)
    again, started_again = jobs.start_job(1, 2, runner=runner, session_factory=_factory)
    assert started and not started_again and again is job
    assert job.status == "running"

    gate.set()
    await job.task
    assert job.status == "done" and job.result["stats"] == {"rows": 3}
    assert job.as_dict()["stats"] == {"rows": 3}
    assert calls == [(1, 2)]

    _, restarted = jobs.start_job(1, 2, runner=runner, session_factory=_factory)
    assert restarted


@pytest.mark.asyncio
async def test_errors_are_informative():
    async def no_mail(_s, _p, _c):
        raise jobs.PricelistDownloadError(404, "В почте нет письма")

    async def broken(_s, _p, _c):
        raise RuntimeError("SSL: BAD_LENGTH")

    first, _ = jobs.start_job(1, 1, runner=no_mail, session_factory=_factory)
    second, _ = jobs.start_job(1, 2, runner=broken, session_factory=_factory)
    await first.task
    await second.task

    assert (first.status, first.error_status, first.error) == ("error", 404, "В почте нет письма")
    assert second.status == "error"
    assert "RuntimeError" in second.error and "BAD_LENGTH" in second.error

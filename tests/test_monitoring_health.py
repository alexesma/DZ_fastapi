from datetime import datetime, timedelta

from dz_fastapi.services.monitoring_health import GIB, disk_problem, growth_per_day


def test_growth_needs_at_least_three_days():
    start = datetime(2026, 1, 1)
    assert growth_per_day([(start, 1), (start + timedelta(days=1), 5)]) is None
    assert growth_per_day([(start + timedelta(days=4), 50), (start, 10)]) == 10


def test_disk_problem_levels():
    disk = {"disk_total_bytes": 60 * GIB, "disk_free_bytes": 30 * GIB}
    assert disk_problem(disk, 400) is None
    assert disk_problem(disk, 100)["level"] == "warning"
    assert disk_problem(disk, 10)["level"] == "critical"


async def test_health_endpoint(async_client, created_pricelist_config):
    response = await async_client.get("/settings/monitor/health")

    assert response.status_code == 200, response.text
    body = response.json()
    assert body["tables"] and body["tables"][0]["size_bytes"] > 0
    assert any(item["link"] == "/providers" for item in body["problems"])

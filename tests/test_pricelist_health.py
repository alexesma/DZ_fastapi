from datetime import date

from dz_fastapi.services.pricelist_health import config_status


def test_config_status_priorities():
    base = dict(
        last_date=date(2026, 1, 10), today=date(2026, 1, 12), max_days=3,
        override=False, review=False, error=False,
    )
    assert config_status(**base) == "fresh"
    assert config_status(**{**base, "max_days": 1}) == "stale"
    assert config_status(**{**base, "max_days": 1, "override": True}) == "fresh"
    assert config_status(**{**base, "error": True}) == "error"
    assert config_status(**{**base, "error": True, "review": True}) == "review"
    assert config_status(**{**base, "last_date": None}) == "empty"


async def test_providers_list_reports_pricelist_health(
    async_client, test_session, created_pricelist_config, created_providers
):
    response = await async_client.get("/providers/", params={"problem_only": True})

    assert response.status_code == 200, response.text
    item = next(
        row for row in response.json()["items"]
        if row["id"] == created_pricelist_config.provider_id
    )
    assert item["pricelist_configs"][0]["status"] == "empty"
    assert item["pricelist_configs"][0]["positions"] is None

import pytest

from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.brand import Brand, brand_synonyms


@pytest.mark.asyncio
async def test_presence_matches_by_brand_and_synonym(test_session, async_client):
    kayaba = Brand(name="KAYABA")
    kyb = Brand(name="KYB")
    other = Brand(name="OTHER")
    test_session.add_all([kayaba, kyb, other])
    await test_session.flush()
    await test_session.execute(
        brand_synonyms.insert().values(brand_id=kayaba.id, synonym_id=kyb.id)
    )
    test_session.add(AutoPart(brand_id=kayaba.id, oem_number="3350054", name="Амортизатор"))
    test_session.add(AutoPart(brand_id=other.id, oem_number="777", name="Чужая"))
    await test_session.commit()

    response = await async_client.post(
        "/autoparts/site-offers/presence",
        json={
            "items": [
                {"brand": "kyb", "oem": "335-0054"},  # синоним бренда, артикул с дефисом
                {"brand": "KAYABA", "oem": "3350054"},  # точное совпадение
                {"brand": "KYB", "oem": "777"},  # артикул есть, но у чужого бренда
                {"brand": "NEWBRAND", "oem": "1"},  # бренда нет вообще
                {"brand": "KYB", "oem": ""},
            ]
        },
    )
    assert response.status_code == 200, response.text
    results = response.json()["results"]
    assert results[0]["autopart_id"] is not None
    assert results[1]["autopart_id"] == results[0]["autopart_id"]
    assert results[2]["autopart_id"] is None and results[2]["brand_id"] == kyb.id
    assert results[3] == {"brand": "NEWBRAND", "oem": "1", "autopart_id": None, "brand_id": None}
    assert results[4]["autopart_id"] is None

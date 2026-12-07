import pytest

from dz_fastapi.services.countries import (
    complete_country,
    country_name_for_code,
    normalize_country_code,
)
from dz_fastapi.services.upd_xml import parse_upd_xml


def test_complete_country_fills_missing_part():
    assert complete_country("156", None) == ("156", "КИТАЙ")
    assert complete_country("392", "") == ("392", "ЯПОНИЯ")
    assert complete_country(None, "Республика Корея") == ("410", "Республика Корея")
    assert complete_country("CN", None) == ("156", "КИТАЙ")
    # уже заполненное название не затираем
    assert complete_country("156", "Китай") == ("156", "Китай")
    # прочерки и мусор не превращаем в страну
    assert complete_country("-", "-") == (None, None)
    assert normalize_country_code("10") is None
    assert country_name_for_code("999") is None


def test_upd_country_name_comes_from_code():
    xml = """<?xml version="1.0" encoding="utf-8"?>
<Файл ВерсФорм="5.03"><Документ KND="1">
<СвСчФакт НомерДок="1" ДатаДок="01.12.2026"/>
<ТаблСчФакт><СведТов НомСтр="1" НаимТов="X" КолТов="1" СтТовУчНал="10">
<ДопСведТов АртикулТов="A1" КодПроисх="392"/></СведТов></ТаблСчФакт>
</Документ></Файл>""".encode()
    item = parse_upd_xml(xml).items[0]
    assert (item.country_code, item.country_name) == ("392", "ЯПОНИЯ")


async def _login(session, async_client, email, role):
    from dz_fastapi.models.user import User, UserStatus
    from dz_fastapi.services.auth import get_password_hash

    session.add(
        User(
            email=email,
            password_hash=get_password_hash("secret123"),
            role=role,
            status=UserStatus.ACTIVE,
        )
    )
    await session.commit()
    response = await async_client.post(
        "/auth/login", json={"email": email, "password": "secret123"}
    )
    assert response.status_code == 200


@pytest.mark.asyncio
async def test_country_directory_is_editable_and_used_for_lookup(async_client, test_session):
    from dz_fastapi.models.country import Country
    from dz_fastapi.models.user import UserRole
    from dz_fastapi.services.countries import COUNTRIES, complete_country, reload_directory

    test_session.add_all(
        [Country(code=c, alpha2=a, name=n) for c, a, n in COUNTRIES]
    )
    await test_session.commit()
    await _login(test_session, async_client, "countries-admin@example.com", UserRole.ADMIN)

    listing = await async_client.get("/countries/")
    assert listing.status_code == 200
    rows = {row["code"]: row for row in listing.json()}
    assert rows["156"]["name"] == "КИТАЙ" and len(rows) > 240

    renamed = await async_client.patch(
        f"/countries/{rows['156']['id']}", json={"name": "Китайская Народная Республика"}
    )
    assert renamed.status_code == 200
    assert complete_country("156", None)[1] == "Китайская Народная Республика"

    created = await async_client.post(
        "/countries/", json={"code": "999", "alpha2": "zz", "name": "Тестландия"}
    )
    assert created.status_code == 201 and created.json()["alpha2"] == "ZZ"
    assert complete_country("999", None)[1] == "Тестландия"
    duplicate = await async_client.post("/countries/", json={"code": "999", "name": "X"})
    assert duplicate.status_code == 409

    removed = await async_client.delete(f"/countries/{created.json()['id']}")
    assert removed.status_code == 200
    assert complete_country("999", None)[1] is None

    # вернуть встроенный справочник для остальных тестов
    await async_client.patch(f"/countries/{rows['156']['id']}", json={"name": "КИТАЙ"})
    await reload_directory(test_session)


@pytest.mark.no_auth_override
@pytest.mark.asyncio
async def test_country_edit_requires_admin(async_client, test_session):
    from dz_fastapi.models.user import UserRole

    await _login(test_session, async_client, "countries-mgr@example.com", UserRole.MANAGER)
    denied = await async_client.post("/countries/", json={"code": "998", "name": "X"})
    assert denied.status_code == 403

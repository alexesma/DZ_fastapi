import pytest
from httpx import ASGITransport, AsyncClient

from dz_fastapi.core.config import settings
from dz_fastapi.main import app
from dz_fastapi.models.one_c import OneCExchangeEvent
from dz_fastapi.models.user import User, UserRole, UserStatus
from dz_fastapi.services.auth import create_access_token, get_password_hash
from dz_fastapi.services.one_c_workspace import WORKSPACE_COOKIE, navigation_reference

pytestmark = pytest.mark.no_auth_override
PORTAL = "https://dragonzap.online"
GATEWAY = "https://1c.dragonzap.online"


def test_navigation_reference():
    assert navigation_reference("4a7c3b42-8f6e-11dc-8ca0-000d8843cd1b") == (
        "8ca0000d8843cd1b11dc8f6e4a7c3b42"
    )


@pytest.mark.asyncio
async def test_workspace_requires_employee_single_use_and_logout(test_session, monkeypatch):
    monkeypatch.setenv("ONE_C_WORKSPACE_ORIGIN", GATEWAY)
    user = User(email="workspace@example.com", password_hash="unused", status=UserStatus.ACTIVE,
                role=UserRole.MANAGER)
    user2 = User(email="workspace2@example.com", password_hash=get_password_hash("test-password"),
                 status=UserStatus.ACTIVE,
                 role=UserRole.MANAGER)
    test_session.add_all([user, user2])
    await test_session.flush()
    test_session.add(OneCExchangeEvent(
        entity_type="shipment", entity_id=55081, event_type="posted",
        idempotency_key="workspace-shipment", payload={"document_id": 55081},
        ed_unf_ref="4a7c3b42-8f6e-11dc-8ca0-000d8843cd1b",
    ))
    await test_session.commit()
    async with AsyncClient(transport=ASGITransport(app=app), base_url=PORTAL) as client:
        route = "/1c/workspace"
        assert (await client.post(route + "/launch", json={})).status_code == 401
        client.cookies.set(settings.auth_cookie_name, create_access_token(str(user.id)),
                           domain="dragonzap.online")
        assert (await client.post(route + "/launch", json={
            "entity_type": "shipment", "entity_id": 9,
        })).status_code == 409
        data = (await client.post(route + "/launch", json={
            "entity_type": "shipment", "entity_id": 55081,
        })).json()
        assert data["start_url"].startswith(GATEWAY)
        async with AsyncClient(transport=ASGITransport(app=app), base_url=GATEWAY) as gateway:
            assert (await gateway.get(route + "/gateway-auth")).status_code == 401
            headers = {"origin": PORTAL}
            response = await gateway.post(route + "/gateway-start", data={"ticket": data["ticket"]},
                                          headers=headers)
            assert response.status_code == 200, response.text
            assert "8ca0000d8843cd1b11dc8f6e4a7c3b42" in response.text
            assert gateway.cookies.get(WORKSPACE_COOKIE)
            assert (await gateway.get(route + "/gateway-auth")).status_code == 204
            replay = await gateway.post(route + "/gateway-start", data={"ticket": data["ticket"]},
                                        headers=headers)
            assert replay.status_code == 401
            old_cookie = gateway.cookies.get(WORKSPACE_COOKIE)
            switched = await client.post("/auth/login", json={
                "email": user2.email, "password": "test-password",
            })
            assert switched.status_code == 200
            assert (await gateway.get(route + "/gateway-auth")).status_code == 401
            grant = (await client.post(route + "/launch", json={})).json()
            response = await gateway.post(
                route + "/gateway-start", data={"ticket": grant["ticket"]}, headers=headers,
            )
            assert response.status_code == 200
            assert gateway.cookies.get(WORKSPACE_COOKIE) != old_cookie
            assert (await client.post("/auth/logout")).status_code == 200
            assert (await gateway.get(route + "/gateway-auth")).status_code == 401

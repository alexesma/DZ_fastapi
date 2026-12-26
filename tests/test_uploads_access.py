import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from dz_fastapi.api.uploads import mount_uploads


@pytest.mark.asyncio
async def test_only_photos_and_logos_open_without_login(tmp_path):
    for name in ("autoparts/1/a.webp", "logos/l.png", "orders/o.xls"):
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"data")
    app = FastAPI()
    mount_uploads(app, str(tmp_path))

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        assert (await client.get("/uploads/autoparts/1/a.webp")).status_code == 200
        assert (await client.get("/uploads/logos/l.png")).status_code == 200
        assert (await client.get("/uploads/orders/o.xls")).status_code == 401
        sneaky = await client.get("/uploads/autoparts/%2e%2e/orders/o.xls")
        assert sneaky.status_code in (401, 404)

"""Загруженные файлы: фото товаров и логотипы открыты, остальное — после входа.

Фото и логотипы берут сайт и маркетплейсы, поэтому им вход не нужен. Заказы,
прайсы, вложения писем и документы видит только вошедший сотрудник.
"""

from pathlib import Path

from fastapi import APIRouter, Depends, FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from dz_fastapi.api.deps import get_current_user

PUBLIC_FOLDERS = ("autoparts", "logos")


def mount_uploads(app: FastAPI, uploads_dir: str) -> None:
    root = Path(uploads_dir).resolve()
    for folder in PUBLIC_FOLDERS:
        (root / folder).mkdir(parents=True, exist_ok=True)
        app.mount(
            f"/uploads/{folder}",
            StaticFiles(directory=root / folder),
            name=f"uploads_{folder}",
        )

    router = APIRouter()

    @router.api_route(
        "/uploads/{file_path:path}",
        methods=["GET", "HEAD"],
        include_in_schema=False,
        dependencies=[Depends(get_current_user)],
    )
    async def private_upload(file_path: str):
        path = (root / file_path).resolve()
        if not path.is_relative_to(root) or not path.is_file():
            raise HTTPException(status_code=404, detail="Файл не найден")
        return FileResponse(path, headers={"Cache-Control": "private, max-age=3600"})

    app.include_router(router)

"""Дозаполнение названий стран по коду ОКСМ в уже сохранённых данных.

В документах часто есть только код страны (156, 392), а названия нет. Скрипт
проставляет название только там, где код распознан, а название пустое;
заполненное и нераспознанное не трогает. Запуск внутри контейнера backend,
по умолчанию только отчёт::

    docker exec -e PYTHONPATH=/app dz_fastapi poetry run python scripts/backfill_country_names.py

Применить — добавить ``--apply``.
"""

from __future__ import annotations

import argparse
import asyncio

from dotenv import load_dotenv
from sqlalchemy import func, or_, select, update

import dz_fastapi.core.base  # noqa: F401  (регистрирует все модели SQLAlchemy)
from dz_fastapi.core.db import get_async_session
from dz_fastapi.models.inventory import (
    ReturnItem,
    ShipmentDocumentItem,
    StockDocumentItem,
    StockLot,
)
from dz_fastapi.models.partner import SupplierReceiptItem
from dz_fastapi.services.countries import (
    country_name_for_code,
    normalize_country_code,
    reload_directory,
)

# Код 796 в УПД — это ОКЕИ «штука», а в ОКСМ он же «Теркс и Кайкос». Если он попал
# в поле страны, это почти наверняка ошибка разбора, поэтому название не ставим.
SUSPICIOUS_CODES = {"796"}

TARGETS = (
    (SupplierReceiptItem, "country_code", "country_name"),
    (StockLot, "country_code", "country_name"),
    (StockDocumentItem, "country_code", "country_name"),
    (ReturnItem, "country_code", "country_name"),
    (ShipmentDocumentItem, "import_country_code", "import_country_name"),
)


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    load_dotenv(".env")
    async with get_async_session()() as session:
        await reload_directory(session)
        for model, code_attr, name_attr in TARGETS:
            code_col = getattr(model, code_attr)
            name_col = getattr(model, name_attr)
            rows = (
                await session.execute(
                    select(code_col, func.count())
                    .where(code_col.is_not(None), or_(name_col.is_(None), name_col == ""))
                    .group_by(code_col)
                )
            ).all()
            fixable = {
                code: count
                for code, count in rows
                if normalize_country_code(code) == code and code not in SUSPICIOUS_CODES
            }
            skipped = {code: count for code, count in rows if code in SUSPICIOUS_CODES}
            if skipped:
                print(f"  пропущены подозрительные коды (не страна?): {skipped}")
            total = sum(fixable.values())
            print(f"{model.__tablename__}: без названия {total} строк, коды {sorted(fixable)}")
            if args.apply:
                for code in fixable:
                    await session.execute(
                        update(model)
                        .where(code_col == code, or_(name_col.is_(None), name_col == ""))
                        .values({name_attr: country_name_for_code(code)})
                    )
        if args.apply:
            await session.commit()
    print("ПРИМЕНЕНО" if args.apply else "Пробный прогон: добавьте --apply")


if __name__ == "__main__":
    asyncio.run(main())

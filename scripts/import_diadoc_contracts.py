"""Разовый импорт договоров покупателей из реализаций, подтянутых из Диадок.

Запуск внутри контейнера backend. По умолчанию только отчёт (ничего не
меняется)::

    poetry run python scripts/import_diadoc_contracts.py

Создать недостающие договоры::

    poetry run python scripts/import_diadoc_contracts.py --apply
"""

from __future__ import annotations

import argparse
import asyncio
import json

from dotenv import load_dotenv

import dz_fastapi.core.base  # noqa: F401  (регистрирует все модели SQLAlchemy)
from dz_fastapi.core.db import get_async_session
from dz_fastapi.services.client_contracts import import_customer_contracts_from_outgoing


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    load_dotenv(".env")
    async with get_async_session()() as session:
        report = await import_customer_contracts_from_outgoing(session, apply=args.apply)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    print("ПРИМЕНЕНО" if args.apply else "Пробный прогон: добавьте --apply, чтобы создать договоры")


if __name__ == "__main__":
    asyncio.run(main())

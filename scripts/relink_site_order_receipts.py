"""Привязать строки проведённых приходов к заказам со страницы поиска.

Раньше вторая строка одного документа не находила тот же заказ, если первая
строка его уже заняла (например, 4 + 6 шт. при заказе на 10). Скрипт находит
в проведённых приходах строки без привязки и подбирает для них заказ той же
функцией, что и приложение, затем пересчитывает полученное количество и
статусы заказов. По умолчанию — пробный прогон, для применения --apply.

    docker exec -e PYTHONPATH=/app dz_fastapi poetry run python \
        scripts/relink_site_order_receipts.py [--receipt 2530] [--days 30] [--apply]
"""

import argparse
import asyncio
from datetime import timedelta

from sqlalchemy import select

import dz_fastapi.core.base  # noqa: F401
from dz_fastapi.core.db import get_async_session
from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.partner import SupplierReceipt, SupplierReceiptItem
from dz_fastapi.services.supplier_workflow import (
    _match_site_order_item_for_receipt,
    _recalculate_site_order_items_received,
    _recalculate_site_orders_status,
)


async def main(receipt_id: int | None, days: int, apply: bool) -> None:
    async with get_async_session()() as session:
        stmt = select(SupplierReceipt).where(SupplierReceipt.posted_at.is_not(None))
        if receipt_id is not None:
            stmt = stmt.where(SupplierReceipt.id == receipt_id)
        else:
            stmt = stmt.where(SupplierReceipt.posted_at >= now_moscow() - timedelta(days=days))
        receipts = (await session.execute(stmt.order_by(SupplierReceipt.id))).scalars().all()

        linked_item_ids: set[int] = set()
        found = 0
        for receipt in receipts:
            items = (
                (
                    await session.execute(
                        select(SupplierReceiptItem)
                        .where(
                            SupplierReceiptItem.receipt_id == receipt.id,
                            SupplierReceiptItem.order_item_id.is_(None),
                            SupplierReceiptItem.supplier_order_item_id.is_(None),
                            SupplierReceiptItem.customer_order_item_id.is_(None),
                            SupplierReceiptItem.received_quantity > 0,
                        )
                        .order_by(SupplierReceiptItem.id)
                    )
                )
                .scalars()
                .all()
            )
            reserved: dict[int, int] = {}
            for item in items:
                quantity = int(item.received_quantity or 0)
                matched = await _match_site_order_item_for_receipt(
                    session,
                    provider_id=receipt.provider_id,
                    oem_number=item.oem_number,
                    brand_name=item.brand_name,
                    received_quantity=quantity,
                    reserved_quantities=reserved,
                )
                if matched is None:
                    continue
                found += 1
                reserved[int(matched.id)] = reserved.get(int(matched.id), 0) + quantity
                print(
                    f"приход #{receipt.id}, строка {item.id} ({item.oem_number} "
                    f"{item.brand_name}, {quantity} шт.) -> позиция заказа {matched.id} "
                    f"(заказ {matched.order_id})"
                )
                if apply:
                    item.order_item_id = int(matched.id)
                    if item.autopart_id is None:
                        item.autopart_id = matched.autopart_id
                    linked_item_ids.add(int(matched.id))
            if apply and items:
                await session.flush()

        print(f"Найдено строк для привязки: {found}")
        if not apply:
            print("Пробный прогон, ничего не изменено. Добавьте --apply.")
            return
        order_ids = await _recalculate_site_order_items_received(
            session, order_item_ids=linked_item_ids
        )
        await _recalculate_site_orders_status(session, order_ids=order_ids)
        await session.commit()
        print("ПРИМЕНЕНО")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--receipt", type=int, default=None)
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    asyncio.run(main(args.receipt, args.days, args.apply))

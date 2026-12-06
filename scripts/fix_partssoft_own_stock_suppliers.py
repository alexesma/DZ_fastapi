"""Убрать поставщика и состояние Parts-Soft у позиций «Наш склад».

Автосопоставление прайсов по ошибке проставляло поставщика позициям со своего
склада и локально обработанным заказам. Скрипт возвращает их в исходное
состояние. По умолчанию — пробный прогон, для применения добавьте --apply.

    docker exec -e PYTHONPATH=/app dz_fastapi poetry run python \
        scripts/fix_partssoft_own_stock_suppliers.py [--apply]
"""

import asyncio
import sys

from sqlalchemy import or_, select, update

import dz_fastapi.core.base  # noqa: F401
from dz_fastapi.core.db import get_async_session
from dz_fastapi.models.partner import CUSTOMER_ORDER_ITEM_STATUS, CustomerOrder, CustomerOrderItem


async def main(apply: bool) -> None:
    async with get_async_session()() as session:
        local_order_ids = select(CustomerOrder.id).where(CustomerOrder.processing_owner == "LOCAL")
        extra = or_(
            CustomerOrderItem.status == CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK,
            CustomerOrderItem.order_id.in_(local_order_ids),
        )
        rows = (
            await session.execute(
                select(CustomerOrderItem.id, CustomerOrderItem.status).where(
                    extra, CustomerOrderItem.external_state.is_not(None)
                )
            )
        ).all()
        own_ids = [r.id for r in rows if r.status == CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK]
        print(f"Позиций с лишним состоянием Parts-Soft: {len(rows)}, «Наш склад»: {len(own_ids)}")
        if not apply:
            print("Пробный прогон, ничего не изменено. Добавьте --apply.")
            return
        if own_ids:
            await session.execute(
                update(CustomerOrderItem)
                .where(CustomerOrderItem.id.in_(own_ids))
                .values(supplier_id=None)
            )
        await session.execute(
            update(CustomerOrderItem)
            .where(extra, CustomerOrderItem.external_state.is_not(None))
            .values(external_state=None, external_state_synced_at=None)
        )
        await session.commit()
        print("ПРИМЕНЕНО")


if __name__ == "__main__":
    asyncio.run(main("--apply" in sys.argv))

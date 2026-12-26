from datetime import timedelta

import pytest
from sqlalchemy import select

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.partner import STOCK_ORDER_STATUS, StockOrder, StockOrderItem
from dz_fastapi.services.stock_order_expiry import close_expired_stock_orders


@pytest.mark.asyncio
async def test_old_stock_order_is_cancelled_and_fresh_one_stays(test_session):
    old = StockOrder(created_at=now_moscow() - timedelta(days=10))
    fresh = StockOrder(created_at=now_moscow())
    test_session.add_all([old, fresh])
    await test_session.flush()
    test_session.add_all([
        StockOrderItem(stock_order_id=old.id, quantity=2),
        StockOrderItem(stock_order_id=fresh.id, quantity=1),
    ])
    await test_session.commit()
    old_id, fresh_id = old.id, fresh.id

    stats = await close_expired_stock_orders(test_session)

    assert stats["expired_lines"] == 1 and stats["expired_quantity"] == 2
    test_session.expire_all()
    statuses = dict((await test_session.execute(select(StockOrder.id, StockOrder.status))).all())
    assert statuses == {old_id: STOCK_ORDER_STATUS.CANCELLED, fresh_id: STOCK_ORDER_STATUS.NEW}

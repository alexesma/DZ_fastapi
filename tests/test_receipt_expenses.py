from decimal import Decimal

import pytest
from sqlalchemy import select

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.inventory import StockLot
from dz_fastapi.models.partner import SupplierReceipt, SupplierReceiptItem
from dz_fastapi.services.receipt_expenses import (
    add_expense,
    apply_expense_result,
    expense_jobs,
    receipt_expenses,
)


@pytest.mark.asyncio
async def test_delivery_raises_the_cost_of_the_received_lots(
    test_session, created_providers, created_autopart, created_storage,
):
    receipt = SupplierReceipt(
        provider_id=created_providers[0].id, posted_at=now_moscow(),
        items=[SupplierReceiptItem(
            autopart_id=created_autopart.id, received_quantity=4, price=Decimal("100"),
        )],
    )
    test_session.add(receipt)
    await test_session.flush()
    lot = StockLot(
        autopart_id=created_autopart.id, storage_location_id=created_storage.id,
        initial_quantity=4, remaining_quantity=4, cost_price=Decimal("100"),
        source_receipt_item_id=receipt.items[0].id,
    )
    test_session.add(lot)
    await test_session.flush()

    row = await add_expense(
        test_session, receipt.id, amount=Decimal("40"), carrier_inn="7701234567",
        vat_included=True,
    )
    await test_session.refresh(lot)
    assert lot.cost_price == Decimal("110.00")
    with pytest.raises(ValueError, match="уже добавлен"):
        await add_expense(
            test_session, receipt.id, amount=Decimal("40"), carrier_inn="7701234567",
            vat_included=True,
        )

    # поступление не уходило в 1С: отправлять расходы некуда
    assert await expense_jobs(test_session) == []
    assert (await receipt_expenses(test_session, receipt.id))[0]["status"] == "error"

    await apply_expense_result(test_session, {"id": row.id, "number": "НФНФ-1"})
    assert (await receipt_expenses(test_session, receipt.id))[0]["number"] == "НФНФ-1"
    assert (await test_session.scalars(select(StockLot))).first().cost_price == Decimal("110.00")

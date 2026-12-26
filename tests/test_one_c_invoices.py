from datetime import date

import pytest

from dz_fastapi.models.one_c import OneCExchangeEvent
from dz_fastapi.models.partner import Customer, CustomerOrder
from dz_fastapi.services.one_c_invoices import (
    apply_invoice_result,
    invoice_jobs,
    request_invoice,
    serialize,
)


@pytest.mark.asyncio
async def test_invoice_is_asked_for_an_order_known_to_unf(test_session):
    customer = Customer(name="Покупатель")
    test_session.add(customer)
    await test_session.flush()
    order = CustomerOrder(customer_id=customer.id, order_date=date(2026, 12, 26))
    test_session.add(order)
    await test_session.flush()

    with pytest.raises(ValueError, match="ещё не передан"):
        await request_invoice(test_session, order.id)

    test_session.add(OneCExchangeEvent(
        entity_type="customer_order", entity_id=order.id, event_type="posted",
        idempotency_key="invoice-test", payload={}, ed_unf_ref="order-ref",
    ))
    await test_session.flush()
    invoice = await request_invoice(test_session, order.id)
    job = (await invoice_jobs(test_session))[0]
    assert job["order_ref"] == "order-ref" and job["ref"] == invoice.ref

    await apply_invoice_result(
        test_session, {"order_id": order.id, "number": "СЧ-1", "amount": "150"}
    )
    assert serialize(invoice)["status"] == "done"
    assert serialize(invoice)["number"] == "СЧ-1"
    assert await invoice_jobs(test_session) == []

from datetime import date
from decimal import Decimal

import pytest

from dz_fastapi.models.one_c import OneCExchangeEvent
from dz_fastapi.models.partner import Customer, CustomerOrder
from dz_fastapi.services.one_c_invoice_print import amount_in_words, render_invoice
from dz_fastapi.services.one_c_invoices import (
    apply_invoice_result,
    apply_payments,
    invoice_jobs,
    payment_jobs,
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

    assert (await payment_jobs(test_session))[0]["refs"] == [invoice.ref, "order-ref"]
    await apply_payments(test_session, [{"order_id": order.id, "paid": 50}])
    assert serialize(invoice)["paid"] == 50
    # только что проверяли: повторно не спрашиваем
    assert await payment_jobs(test_session) == []

    # в заказе нет строк на сумму счёта: бумагу с другой суммой не печатаем
    with pytest.raises(ValueError, match="изменился"):
        await render_invoice(test_session, order.id)
    invoice.amount = Decimal("0")
    html = await render_invoice(test_session, order.id)
    assert "СЧ-1" in html and "data:image/png;base64," in html


def test_amount_is_written_in_words():
    assert amount_in_words(Decimal("21001.50")) == (
        "Двадцать одна тысяча один рубль 50 копеек"
    )
    assert amount_in_words(Decimal("2000012")) == (
        "Два миллиона двенадцать рублей 00 копеек"
    )

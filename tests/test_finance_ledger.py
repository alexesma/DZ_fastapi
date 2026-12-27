from datetime import date
from decimal import Decimal

import pytest

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.finance import CustomerPayment, SupplierPayment
from dz_fastapi.models.inventory import (
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
    Warehouse,
)
from dz_fastapi.models.ozon import OzonRecord
from dz_fastapi.models.partner import SupplierReceipt, SupplierReceiptItem
from dz_fastapi.models.settings import CompanyProfile
from dz_fastapi.services import finance_ledger as ledger


@pytest.mark.asyncio
async def test_debts_follow_documents_and_adjustment_fixes_balance(
    test_session, created_customers, created_providers, created_autopart,
):
    customer, provider = created_customers[0], created_providers[0]
    main = CompanyProfile(short_name="ООО", inn="9731061118")
    ip = CompanyProfile(short_name="ИП", inn="771546648415", ozon_account_id="1")
    warehouse = Warehouse(name="Основной склад")
    test_session.add_all([main, ip, warehouse])
    await test_session.flush()
    shipment = ShipmentDocument(
        customer_id=customer.id, warehouse_id=warehouse.id, doc_date=date(2026, 10, 5),
        status=ShipmentDocumentStatus.POSTED,
    )
    receipt = SupplierReceipt(
        provider_id=provider.id, posted_at=date(2026, 10, 1),
        document_date=date(2026, 10, 1),
    )
    test_session.add_all([shipment, receipt])
    await test_session.flush()
    test_session.add_all([
        ShipmentDocumentItem(
            document_id=shipment.id, autopart_id=created_autopart.id,
            quantity=2, price=500,
        ),
        SupplierReceiptItem(
            receipt_id=receipt.id, autopart_id=created_autopart.id,
            received_quantity=2, price=300,
        ),
        CustomerPayment(customer_id=customer.id, amount=400, payment_date=date(2026, 10, 9)),
        SupplierPayment(provider_id=provider.id, amount=100, payment_date=date(2026, 10, 9)),
    ])
    await test_session.flush()

    [row] = await ledger.debts(test_session, ledger.CUSTOMER)
    assert (row["documents"], row["paid"], row["debt"]) == (1000, 400, 600)
    [row] = await ledger.debts(test_session, ledger.PROVIDER)
    assert row["debt"] == 500
    assert await ledger.debts(test_session, ledger.CUSTOMER, ip.id) == []

    await ledger.adjust_to_balance(
        test_session, kind=ledger.CUSTOMER, party_id=customer.id, balance=Decimal("250"),
        on_date=date(2026, 10, 10), company_id=None, comment="по акту", user_id=None,
    )
    [row] = await ledger.debts(test_session, ledger.CUSTOMER, main.id)
    assert (row["adjustment"], row["debt"]) == (-350, 250)

    test_session.add(OzonRecord(
        account_id="1", dataset="cash-flow", external_id="week", status="",
        synced_at=now_moscow(),
        payload={
            "date_from": "2026-10-01T00:00:00Z", "orders_amount": 900,
            "returns_amount": -100, "commission_amount": "-50",
            "item_delivery_and_return_amount": "-20", "services_amount": "-10",
        },
    ))
    await test_session.flush()

    [month] = (await ledger.profit_by_month(test_session))["months"]
    assert (month["revenue"], month["cost"], month["gross_profit"]) == (1000, 600, 400)
    assert (month["marketplace_fees"], month["marketplace_sales"]) == (80, 800)

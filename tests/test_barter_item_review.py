from datetime import datetime, timezone
from decimal import Decimal
from io import BytesIO

import pytest
from openpyxl import load_workbook

from dz_fastapi.models.barter import BarterAccount
from dz_fastapi.models.diadoc import DiadocIncomingDocument
from dz_fastapi.models.inventory import (
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentItemLotAllocation,
    ShipmentDocumentStatus,
    StockLot,
)
from dz_fastapi.models.partner import SupplierOrderMessage, SupplierReceipt, SupplierReceiptItem
from dz_fastapi.models.user import User, UserRole, UserStatus


@pytest.mark.asyncio
async def test_manual_review_uses_only_actual_documented_lots(
    test_session,
    async_client,
    created_providers,
    created_customers,
    created_autopart,
):
    day = datetime(2020, 1, 15, 10, tzinfo=timezone.utc)
    supplier, other_supplier = created_providers[:2]
    target, other_customer = created_customers[:2]
    part = created_autopart
    account = BarterAccount(
        provider_id=supplier.id,
        customer_id=target.id,
        name="Avtek",
        start_date=day.date().replace(day=1),
        opening_balance=Decimal(0),
        unf_operational=True,
    )
    test_session.add_all(
        [
            account,
            User(
                id=1,
                email="review@example.com",
                password_hash="unused",
                role=UserRole.ADMIN,
                status=UserStatus.ACTIVE,
            ),
        ]
    )
    await test_session.flush()

    async def lot(provider, number, price):
        receipt = SupplierReceipt(
            provider_id=provider.id, document_number=number, document_date=day.date(), posted_at=day
        )
        test_session.add(receipt)
        await test_session.flush()
        receipt_item = SupplierReceiptItem(
            receipt_id=receipt.id, autopart_id=part.id, received_quantity=10, price=Decimal(price)
        )
        test_session.add(receipt_item)
        await test_session.flush()
        lot = StockLot(
            autopart_id=part.id,
            initial_quantity=10,
            remaining_quantity=0,
            source_receipt_id=receipt.id,
            source_receipt_item_id=receipt_item.id,
            cost_price=Decimal(price),
        )
        test_session.add(lot)
        await test_session.flush()
        return lot

    l1 = await lot(supplier, "П-1", "95")
    l2 = await lot(other_supplier, "П-2", "98")
    l3 = await lot(supplier, "П-3", "90")
    message = SupplierOrderMessage(provider_id=supplier.id, received_at=day)
    test_session.add(message)
    await test_session.flush()
    receipt = await test_session.get(SupplierReceipt, l1.source_receipt_id)
    receipt.source_message_id = message.id
    test_session.add(
        DiadocIncomingDocument(
            environment="prod",
            box_id_guid="box",
            message_id="msg",
            entity_id="entity",
            provider_id=supplier.id,
            supplier_order_message_id=message.id,
            signed_at=day,
            document_number=receipt.document_number,
            document_date=receipt.document_date,
        )
    )

    async def sale(customer, allocations, number):
        doc = ShipmentDocument(
            customer_id=customer.id,
            doc_number=number,
            doc_date=day,
            posted_at=day,
            status=ShipmentDocumentStatus.POSTED,
        )
        test_session.add(doc)
        await test_session.flush()
        item = ShipmentDocumentItem(
            document_id=doc.id,
            autopart_id=part.id,
            quantity=sum(qty for _, _, qty in allocations),
            price=Decimal(100),
        )
        test_session.add(item)
        await test_session.flush()
        for stock, provider, qty in allocations:
            test_session.add(
                ShipmentDocumentItemLotAllocation(
                    shipment_document_item_id=item.id,
                    stock_lot_id=stock.id,
                    provider_id=provider.id,
                    quantity=qty,
                    unit_cost_price=stock.cost_price,
                )
            )
        await test_session.flush()
        return item

    to_avtek = await sale(target, [(l1, supplier, 2), (l2, other_supplier, 1)], "Р-1")
    from_avtek = await sale(other_customer, [(l3, supplier, 3), (l2, other_supplier, 1)], "Р-2")
    await test_session.commit()
    base = f"/barter/accounts/{account.id}/item-review"
    params = {"month": "2020-01-01"}
    response = await async_client.get(base, params=params)
    assert response.status_code == 200, response.text
    result = response.json()
    rows = {row["id"]: row for row in result["sales"]}
    assert rows[to_avtek.id]["review_quantity"] == 3
    assert rows[from_avtek.id]["quantity"] == 4
    assert rows[from_avtek.id]["review_quantity"] == 3
    choices = result["candidates"][str(to_avtek.id)]
    assert len(choices) == 2
    assert choices[0]["signed_document_ids"] and not choices[0]["requires_paper_review"]
    assert choices[1]["requires_paper_review"]
    assert {row["discount_percent"] for row in choices} == {"5.00", "2.00"}
    other = result["candidates"][str(from_avtek.id)]
    assert len(other) == 1 and other[0]["provider_id"] == supplier.id
    payload = {
        "month": "2020-01-01",
        "selections": [{"id": row["id"], "fingerprint": row["fingerprint"]} for row in choices],
        "review_note": "Проверены оригиналы П-1 и П-2",
        "paper_confirmed": True,
    }
    rejected = await async_client.put(
        base + f"/{to_avtek.id}",
        json={
            **payload,
            "selections": [{"id": other[0]["id"], "fingerprint": other[0]["fingerprint"]}],
        },
    )
    assert rejected.status_code == 409
    assert (
        await async_client.put(base + f"/{to_avtek.id}", json={**payload, "paper_confirmed": False})
    ).status_code == 422
    partial = await async_client.put(
        base + f"/{to_avtek.id}", json={**payload, "selections": payload["selections"][:1]}
    )
    assert partial.status_code == 200, partial.text
    assert partial.json()["checked_quantity"] == 2
    response = await async_client.get(base, params=params)
    assert response.json()["sales"][0]["checked_quantity"] == 2
    full = await async_client.put(base + f"/{to_avtek.id}", json=payload)
    assert full.status_code == 200, full.text
    export = await async_client.get(base + "/export", params=params)
    assert export.status_code == 200
    workbook = load_workbook(BytesIO(export.content))
    assert workbook["Проверенные партии"].max_row == 3
    assert workbook["Сверка реализаций"].max_row == 5
    # Changing the original lines invalidates the saved matching, without copying another article.
    to_avtek.price = Decimal("110")
    await test_session.commit()
    updated = (await async_client.get(base, params=params)).json()
    assert updated["sales"][0]["stale"] is True
    assert updated["sales"][0]["checked_quantity"] == 0

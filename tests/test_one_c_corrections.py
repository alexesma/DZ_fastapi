from datetime import date
from decimal import Decimal

import pytest
from sqlalchemy import select

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.inventory import (
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
)
from dz_fastapi.models.one_c import OneCCorrection, OneCEnterpriseConfig
from dz_fastapi.models.partner import SupplierReceipt, SupplierReceiptItem
from dz_fastapi.models.shipment_correction import ShipmentCorrection
from dz_fastapi.services.one_c_corrections import apply_correction_result, correction_jobs
from dz_fastapi.services.supplier_receipt_corrections import post_correction, save_correction_draft
from scripts.one_c_odata_bridge_linux.bridge import Bridge


def test_bridge_builds_before_and_after_lines_from_the_basis():
    basis = {
        "Ref_Key": "base", "Date": "2026-12-26T12:00:00", "СуммаВключаетНДС": True,
        "СтруктурнаяЕдиница_Key": "store", "Контрагент_Key": "party",
        "Запасы": [{
            "LineNumber": "3", "Номенклатура_Key": "part", "Цена": 122,
            "Всего": 488, "Сумма": 488, "СуммаНДС": 88,
            "СтавкаНДС_Key": "rate", "СтруктурнаяЕдиница_Key": "shelf",
        }],
    }
    job = {
        "kind": "shipment", "basis_collection": "Document_РасходнаяНакладная",
        "date": "2026-12-26T09:00:00", "comment": "test", "number": None,
        "lines": [{
            "product": "part", "quantity_before": 4, "quantity_after": 3,
            "price_before": 122.0, "price_after": 122.0,
        }],
    }
    body = Bridge.correction_body(basis, job)
    line = body["Запасы"][0]
    assert (line["Количество"], line["КоличествоДоИзменения"]) == (3, 4)
    assert (line["Всего"], line["ВсегоДоИзменения"], line["СуммаНДС"]) == (366, 488, 66)
    assert line["СтруктурнаяЕдиница_Key"] == "shelf"
    assert body["СуммаДокумента"] == 366
    # the correction may not be dated before the document it corrects
    assert body["Date"] == "2026-12-26T23:59:00"
    assert body["ЭтоУниверсальныйДокумент"] is True
    assert "Number" not in body


@pytest.mark.asyncio
async def test_one_c_number_becomes_the_correction_number(
    test_session, created_autopart, created_customers,
):
    shipment = ShipmentDocument(
        doc_number="S-1", doc_date=now_moscow(), status=ShipmentDocumentStatus.POSTED,
        customer_id=created_customers[0].id,
        items=[ShipmentDocumentItem(
            autopart_id=created_autopart.id, quantity=2, price=Decimal("10.00"),
        )],
    )
    test_session.add(shipment)
    await test_session.flush()
    docs = [ShipmentCorrection(
        shipment_id=shipment.id, doc_number="б/н", doc_date=date.today(),
        basis_number="1", basis_date=date.today(), basis_description="акт",
        reason="тест", status="posted", posted_at=now_moscow(),
    ) for _ in range(2)]
    test_session.add_all(docs)
    await test_session.flush()
    records = [
        OneCCorrection(kind="shipment", correction_id=doc.id, status="pending", ref="r")
        for doc in docs
    ]
    test_session.add_all(records)
    await test_session.flush()

    # the source was never sent to 1C: the reason stays on the record
    assert await correction_jobs(test_session) == []
    assert records[0].status == "error"

    for record in records:
        await apply_correction_result(test_session, {
            "id": record.id, "number": "НФНФ-000001", "date": "2026-12-26T12:00:00",
        })
    assert [doc.doc_number for doc in docs] == ["НФНФ-000001", "НФНФ-000001/2026"]
    assert all(record.status == "done" for record in records)


@pytest.mark.asyncio
async def test_receipt_correction_changes_price_and_goes_to_one_c(
    test_session, created_providers, monkeypatch,
):
    monkeypatch.setenv("ONE_C_ODATA_WRITE_ALL", "true")
    test_session.add(OneCEnterpriseConfig(id=1, enabled=True))
    receipt = SupplierReceipt(
        provider_id=created_providers[0].id, document_number="P-1", posted_at=now_moscow(),
        items=[SupplierReceiptItem(oem_number="A1", received_quantity=2, price=100)],
    )
    test_session.add(receipt)
    await test_session.commit()

    draft = await save_correction_draft(
        test_session, correction_id=None, receipt_id=receipt.id, document_number="K-1",
        document_date=None, comment=None, user_id=None,
        items=[{
            "receipt_item_id": receipt.items[0].id, "quantity_after": 3,
            "price_after": Decimal("90"),
        }],
    )
    posted = await post_correction(test_session, correction_id=draft.id)

    row = posted.items[0]
    assert (row.quantity_delta, row.price_before, row.price_after) == (-1, 100, 90)
    record = (await test_session.execute(select(OneCCorrection))).scalar_one()
    assert (record.kind, record.status) == ("receipt", "pending")

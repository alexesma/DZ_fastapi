from decimal import Decimal

import pytest

from dz_fastapi.models.inventory import Warehouse
from dz_fastapi.models.user import User, UserRole, UserStatus
from dz_fastapi.services.auth import get_password_hash


async def _login_manager(session, async_client):
    session.add(
        User(
            email="contracts@example.com",
            password_hash=get_password_hash("secret123"),
            role=UserRole.MANAGER,
            status=UserStatus.ACTIVE,
        )
    )
    await session.commit()
    response = await async_client.post(
        "/auth/login", json={"email": "contracts@example.com", "password": "secret123"}
    )
    assert response.status_code == 200


@pytest.mark.asyncio
async def test_contract_crud_main_sync_and_receipt_fields(
    async_client, test_session, created_providers
):
    await _login_manager(test_session, async_client)
    provider = created_providers[0]

    first = await async_client.post(
        "/client-contracts/",
        json={
            "client_id": provider.id,
            "number": "Д-1",
            "contract_date": "2025-01-10",
            "vat_rate": "20",
        },
    )
    assert first.status_code == 201, first.text
    assert first.json()["role"] == "supplier"
    assert first.json()["is_main"] is True  # первый договор — основной

    duplicate = await async_client.post(
        "/client-contracts/",
        json={"client_id": provider.id, "number": "Д-1", "contract_date": "2025-01-10"},
    )
    assert duplicate.status_code == 409

    second = await async_client.post(
        "/client-contracts/",
        json={"client_id": provider.id, "number": "Д-2", "vat_rate": "0", "is_main": True},
    )
    assert second.status_code == 201, second.text
    listing = await async_client.get(f"/client-contracts/?client_id={provider.id}")
    mains = [c for c in listing.json() if c["is_main"]]
    assert [c["number"] for c in mains] == ["Д-2"]
    await test_session.refresh(provider)
    assert provider.one_c_contract_number == "Д-2"

    warehouse_a = Warehouse(name="Склад А")
    warehouse_b = Warehouse(name="Склад Б")
    test_session.add_all([warehouse_a, warehouse_b])
    await test_session.commit()

    created = await async_client.post(
        "/customer-orders/supplier-receipts/manual",
        json={
            "provider_id": provider.id,
            "warehouse_id": warehouse_a.id,
            "document_number": "R-1",
            "contract_id": first.json()["id"],
            "items": [
                {"oem_number": "ABC1", "brand_name": "B", "received_quantity": 1},
                {
                    "oem_number": "ABC2",
                    "brand_name": "B",
                    "received_quantity": 2,
                    "warehouse_id": warehouse_a.id,
                },
            ],
        },
    )
    assert created.status_code == 201, created.text
    receipt_id = created.json()["id"]
    assert Decimal(created.json()["vat_rate"]) == Decimal("20")  # из договора

    detail = await async_client.get(f"/customer-orders/supplier-receipts/{receipt_id}")
    body = detail.json()
    assert body["contract_number"] == "Д-1"
    assert body["contract_date"] == "2025-01-10"

    patched = await async_client.patch(
        f"/customer-orders/supplier-receipts/{receipt_id}",
        json={
            "warehouse_id": warehouse_b.id,
            "apply_warehouse_to_items": True,
            "contract_id": second.json()["id"],
            "vat_rate": "10",
        },
    )
    assert patched.status_code == 200, patched.text
    patched_body = patched.json()
    assert patched_body["contract_number"] == "Д-2"
    assert Decimal(patched_body["vat_rate"]) == Decimal("10")
    assert {i["warehouse_id"] for i in patched_body["items"]} == {warehouse_b.id}

    cleared = await async_client.patch(
        f"/customer-orders/supplier-receipts/{receipt_id}",
        json={"contract_id": None, "vat_rate": None},
    )
    assert cleared.status_code == 200, cleared.text
    assert cleared.json()["contract_number"] is None
    assert cleared.json()["vat_rate"] is None

    foreign = await async_client.patch(
        f"/customer-orders/supplier-receipts/{receipt_id}",
        json={"contract_id": 999999},
    )
    assert foreign.status_code == 400


def _upd_with_contract(buyer_inn: str = "7701234567") -> bytes:
    return f"""<?xml version="1.0" encoding="utf-8"?>
<Файл ВерсФорм="5.03"><Документ КНД="1115131">
<СвСчФакт НомерДок="5" ДатаДок="01.12.2026">
<СвПрод><ИдСвед><СвЮЛУч НаимОрг="Мы" ИННЮЛ="1111111111"/></ИдСвед></СвПрод>
<СвПокуп><ИдСвед>
<СвЮЛУч НаимОрг="Клиент" ИННЮЛ="{buyer_inn}" КПП="770101001"/>
</ИдСвед></СвПокуп>
</СвСчФакт>
<ТаблСчФакт><СведТов НомСтр="1" НаимТов="X" КолТов="1" НалСт="20%" СтТовУчНал="120"/></ТаблСчФакт>
<СвПродПер><СвПер>
<ОснПер НаимОсн="Договор поставки" НомОсн="ДП-77" ДатаОсн="05.03.2025"/>
</СвПер></СвПродПер>
</Документ></Файл>""".encode()


def test_extract_contract_info_from_basis_and_text_fields():
    from dz_fastapi.services.upd_xml import extract_contract_info

    ref = extract_contract_info(_upd_with_contract())
    assert ref.number == "ДП-77"
    assert str(ref.contract_date) == "2025-03-05"
    assert ref.vat_rate == 20.0

    text_variant = """<?xml version="1.0"?><Файл><Документ>
<ИнфПолФХЖ1><ТекстИнф Идентиф="ДоговорНаПоставку_Номер" Значен="К-9"/>
<ТекстИнф Идентиф="ДоговорНаПоставку_Дата" Значен="01.02.2024"/></ИнфПолФХЖ1>
</Документ></Файл>""".encode()
    ref = extract_contract_info(text_variant)
    assert ref.number == "К-9" and str(ref.contract_date) == "2024-02-01"
    assert extract_contract_info(b"<a/>") is None


@pytest.mark.asyncio
async def test_import_customer_contracts_from_outgoing_documents(
    test_session, created_customers, tmp_path
):
    from sqlalchemy import select

    from dz_fastapi.models.diadoc import DiadocOutgoingDocument
    from dz_fastapi.models.partner import ClientContract
    from dz_fastapi.services.client_contracts import import_customer_contracts_from_outgoing

    customer = created_customers[0]
    customer.inn = "7701234567"
    xml_path = tmp_path / "out.xml"
    xml_path.write_bytes(_upd_with_contract(buyer_inn="7701234567"))
    for idx in range(2):  # два документа с одним договором → один договор
        test_session.add(
            DiadocOutgoingDocument(
                environment="prod",
                from_box_id_guid="a",
                to_box_id_guid="b",
                customer_id=None,  # покупатель определяется по ИНН
                file_name=f"out{idx}.xml",
                local_file_path=str(xml_path),
            )
        )
    await test_session.commit()

    dry = await import_customer_contracts_from_outgoing(test_session, apply=False)
    assert len(dry["created"]) == 1
    assert (await test_session.execute(select(ClientContract))).first() is None

    applied = await import_customer_contracts_from_outgoing(test_session, apply=True)
    assert len(applied["created"]) == 1
    contract = (await test_session.execute(select(ClientContract))).scalar_one()
    assert contract.client_id == customer.id and contract.role == "customer"
    assert contract.number == "ДП-77" and contract.is_main is True

    again = await import_customer_contracts_from_outgoing(test_session, apply=True)
    assert again["created"] == [] and again["existing"] == 1

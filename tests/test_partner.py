import io
import logging
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pandas as pd
import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from dz_fastapi.api import partner as partner_api
from dz_fastapi.core.time import now_moscow
from dz_fastapi.crud.partner import crud_customer_pricelist, crud_pricelist, crud_provider
from dz_fastapi.main import app
from dz_fastapi.models.autopart import (
    AutoPart,
    AutoPartPriceHistory,
    AutoPurchaseRun,
    AutoPurchaseRunItem,
)
from dz_fastapi.models.brand import Brand, brand_synonyms
from dz_fastapi.models.cross import AutoPartCross
from dz_fastapi.models.email_account import EmailAccount
from dz_fastapi.models.inventory import Warehouse
from dz_fastapi.models.partner import (
    EMAIL_OUTBOX_STATUS,
    Customer,
    CustomerOrder,
    CustomerPriceList,
    CustomerPriceListAutoPartAssociation,
    CustomerPriceListConfig,
    CustomerPriceListExportRow,
    CustomerPriceListPublicationRule,
    CustomerPriceListPublicationRuleTarget,
    CustomerPriceListSource,
    EmailOutbox,
    PriceList,
    PriceListAutoPartAssociation,
    Provider,
    ProviderExternalReference,
    ProviderPriceListConfig,
    ProviderPricelistReview,
)
from dz_fastapi.models.user import User, UserRole, UserStatus
from dz_fastapi.schemas.autopart import AutoPartPricelist
from dz_fastapi.schemas.partner import (
    CustomerResponse,
    PriceListAutoPartAssociationCreate,
    PriceListCreate,
    ProviderResponse,
)
from dz_fastapi.services import pricelist_review_queue
from dz_fastapi.services import process as process_service
from dz_fastapi.services.email_outbox import mark_outbox_error, mark_outbox_sent
from tests.test_constants import CONFIG_DATA, TEST_CUSTOMER, TEST_PROVIDER

logger = logging.getLogger("dz_fastapi")


@pytest.fixture
def successful_customer_pricelist_delivery(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(
        process_service,
        "send_email_with_attachment",
        lambda **kwargs: True,
    )


@pytest.mark.asyncio
async def test_create_provider(test_session: AsyncSession, async_client: AsyncClient):

    payload = TEST_PROVIDER

    response = await async_client.post("/providers/", json=payload)

    assert response.status_code == 201, response.text
    data = response.json()
    assert data["name"] == "TEST-PROVIDER"
    assert data["description"] == "A test provider"
    assert data["email_contact"] == "test2@example.com"
    assert data["comment"] == "Test comment"
    assert data["email_incoming_price"] == "test3@example.com"
    assert data["type_prices"] == "Retail"
    assert data["is_vat_payer"] is False
    assert data["default_warehouse_name"] == "Основной склад"
    assert data["default_warehouse_id"] is not None
    assert "id" in data

    warehouse = await test_session.get(Warehouse, data["default_warehouse_id"])
    assert warehouse is not None
    assert warehouse.name == "Основной склад"


@pytest.mark.asyncio
async def test_create_provider_sets_vat_by_price_type(
    test_session: AsyncSession, async_client: AsyncClient
):
    payload = {
        **TEST_PROVIDER,
        "name": "Wholesale test provider",
        "type_prices": "Wholesale",
        "email_contact": "wholesale-test@example.com",
        "email_incoming_price": "wholesale-prices@example.com",
    }

    response = await async_client.post("/providers/", json=payload)

    assert response.status_code == 201, response.text
    data = response.json()
    assert data["type_prices"] == "Wholesale"
    assert data["is_vat_payer"] is True


@pytest.mark.asyncio
async def test_get_providers(
    test_session: AsyncSession,
    created_providers: list[Provider],
    async_client: AsyncClient,
):
    response = await async_client.get("/providers/")
    assert response.status_code == 200, response.text

    data = response.json()
    assert isinstance(data, dict)
    for key in ("items", "page", "page_size", "total", "pages"):
        assert key in data
    items = data["items"]
    assert isinstance(items, list)
    by_id = {item["id"]: item for item in items}

    for cp in created_providers:
        assert cp.id in by_id, f"Provider id {cp.id} not found in response"
        item = by_id[cp.id]

        assert item["name"] == cp.name
        assert item.get("email_contact") == getattr(cp, "email_contact", None)
        assert item.get("email_incoming_price") == getattr(cp, "email_incoming_price", None)

        # Дополнительно — типы вложенных структур
        assert "pricelist_configs" in item and isinstance(item["pricelist_configs"], list)
        assert "price_lists" in item and isinstance(item["price_lists"], list)
        # last_email_uid может быть None или словарём
        if item["last_email_uid"] is not None:
            assert isinstance(item["last_email_uid"], dict)
            assert "uid" in item["last_email_uid"]


@pytest.mark.asyncio
async def test_get_provider_success(
    test_session: AsyncSession,
    created_providers: list[Provider],
    async_client: AsyncClient,
):
    created_provider = created_providers[0]

    response = await async_client.get(f"/providers/{created_provider.id}/")

    assert response.status_code == 200, response.text
    data = response.json()

    provider_response = ProviderResponse.model_validate(data)

    assert provider_response.id == created_provider.id
    assert provider_response.name == created_provider.name
    assert provider_response.email_contact == created_provider.email_contact
    assert provider_response.email_incoming_price == (created_provider.email_incoming_price)
    assert provider_response.description == created_provider.description
    assert provider_response.comment == created_provider.comment
    assert provider_response.type_prices == created_provider.type_prices


@pytest.mark.asyncio
async def test_get_provider_not_found(test_session: AsyncSession, async_client: AsyncClient):
    invalid_provider_id = 99999

    response = await async_client.get(f"/providers/{invalid_provider_id}/")

    assert response.status_code == 404, response.text
    data = response.json()

    assert data["detail"] == "Provider not found"


@pytest.mark.asyncio
async def test_delete_provider_success(
    test_session: AsyncSession,
    async_client: AsyncClient,
    created_providers: list[Provider],
):

    provider_to_delete = created_providers[0]

    response = await async_client.delete(f"/providers/{provider_to_delete.id}/")

    assert response.status_code == 200, response.text
    data = response.json()
    deleted_provider = ProviderResponse.model_validate(data)
    assert deleted_provider.id == provider_to_delete.id
    assert deleted_provider.name == provider_to_delete.name

    response = await async_client.get(f"/providers/{provider_to_delete.id}/")

    assert response.status_code == 404, response.text
    data = response.json()
    assert data["detail"] == "Provider not found"


@pytest.mark.asyncio
async def test_delete_provider_not_found(test_session: AsyncSession, async_client: AsyncClient):
    invalid_provider_id = 99999

    response = await async_client.delete(f"/providers/{invalid_provider_id}/")
    assert response.status_code == 404, response.text
    data = response.json()
    assert data["detail"] == "Provider not found"


@pytest.mark.asyncio
async def test_update_provider_success(
    test_session: AsyncSession,
    async_client: AsyncClient,
    created_providers: list[Provider],
):
    provider_to_update = created_providers[0]
    update_data = {
        "name": "Updated Provider Name",
        "email_contact": "updated_email@example.com",
        "description": "Updated description",
    }

    response = await async_client.patch(f"/providers/{provider_to_update.id}/", json=update_data)

    assert response.status_code == 200, response.text
    data = response.json()
    updated_provider = ProviderResponse.model_validate(data)

    assert updated_provider.id == provider_to_update.id
    assert updated_provider.name == update_data["name"]
    assert updated_provider.email_contact == update_data["email_contact"]
    assert updated_provider.description == update_data["description"]


@pytest.mark.asyncio
async def test_update_provider_is_own_price_false_keeps_response_serializable(
    test_session: AsyncSession,
    async_client: AsyncClient,
    created_providers: list[Provider],
):
    provider_to_update = created_providers[0]

    response = await async_client.patch(
        f"/providers/{provider_to_update.id}/",
        json={"is_own_price": False},
    )

    assert response.status_code == 200, response.text
    data = response.json()
    updated_provider = ProviderResponse.model_validate(data)

    assert updated_provider.id == provider_to_update.id
    assert updated_provider.is_own_price is False
    assert isinstance(updated_provider.price_lists, list)


@pytest.mark.asyncio
async def test_update_provider_type_price_sets_vat_flag(
    test_session: AsyncSession,
    async_client: AsyncClient,
    created_providers: list[Provider],
):
    provider_to_update = created_providers[1]
    response = await async_client.patch(
        f"/providers/{provider_to_update.id}/",
        json={"type_prices": "Wholesale"},
    )

    assert response.status_code == 200, response.text
    data = response.json()
    assert data["type_prices"] == "Wholesale"
    assert data["is_vat_payer"] is True


@pytest.mark.asyncio
async def test_update_provider_no_data(
    test_session: AsyncSession,
    async_client: AsyncClient,
    created_providers: list[Provider],
):
    provider_to_update = created_providers[0]
    update_data = {}
    resp_before = await async_client.get(f"/providers/{provider_to_update.id}/")
    before = resp_before.json()

    response = await async_client.patch(f"/providers/{provider_to_update.id}/", json=update_data)
    assert response.status_code == 200
    after = response.json()
    assert after == before


@pytest.mark.asyncio
async def test_update_provider_not_found(test_session: AsyncSession, async_client: AsyncClient):
    invalid_provider_id = 99999
    update_data = {"name": "Updated Provider Name"}

    response = await async_client.patch(f"/providers/{invalid_provider_id}/", json=update_data)

    assert response.status_code == 404, response.text
    data = response.json()
    assert data["detail"] == "Provider not found"


@pytest.mark.asyncio
async def test_merge_providers_keeps_distinct_null_external_ids(
    test_session: AsyncSession,
    created_providers: list[Provider],
):
    source_provider = created_providers[0]
    target_provider = created_providers[1]
    test_session.add_all(
        [
            ProviderExternalReference(
                provider_id=source_provider.id,
                source_system="DRAGONZAP",
                external_supplier_id=None,
                external_supplier_name="Beta quality line",
            ),
            ProviderExternalReference(
                provider_id=target_provider.id,
                source_system="DRAGONZAP",
                external_supplier_id=None,
                external_supplier_name="Alpha quality line",
            ),
        ]
    )
    await test_session.commit()

    merged = await crud_provider.merge_providers(
        source_provider.id,
        target_provider.id,
        test_session,
    )
    assert merged is True

    refs = (
        (
            await test_session.execute(
                select(ProviderExternalReference)
                .where(ProviderExternalReference.provider_id == target_provider.id)
                .order_by(ProviderExternalReference.external_supplier_name.asc())
            )
        )
        .scalars()
        .all()
    )
    assert [ref.external_supplier_name for ref in refs] == [
        "Alpha quality line",
        "Beta quality line",
    ]


@pytest.mark.asyncio
async def test_merge_providers_fills_empty_requisites_without_overwriting_target(
    test_session: AsyncSession,
    created_providers: list[Provider],
):
    source_provider = created_providers[0]
    target_provider = created_providers[1]
    source_provider.legal_name = "ООО ФРОЗА МСК"
    source_provider.inn = "7714388705"
    source_provider.kpp = "772401001"
    source_provider.email_contact = "sale1@froza.ru"
    source_provider.bank_bik = "044525225"
    source_provider.bank_account = "40702810000000000001"
    source_provider.is_vat_payer = True
    target_provider.legal_name = None
    target_provider.inn = None
    target_provider.kpp = None
    target_provider.email_contact = None
    target_provider.bank_name = "Наш проверенный банк"
    target_provider.is_vat_payer = False
    await test_session.commit()

    merged = await crud_provider.merge_providers(
        source_provider.id,
        target_provider.id,
        test_session,
    )

    assert merged is True
    merged_provider = await test_session.get(Provider, target_provider.id)
    assert merged_provider.name == target_provider.name
    assert merged_provider.legal_name == "ООО ФРОЗА МСК"
    assert merged_provider.inn == "7714388705"
    assert merged_provider.kpp == "772401001"
    assert merged_provider.email_contact == "sale1@froza.ru"
    assert merged_provider.bank_bik == "044525225"
    assert merged_provider.bank_account == "40702810000000000001"
    assert merged_provider.bank_name == "Наш проверенный банк"
    assert merged_provider.is_vat_payer is True
    assert await test_session.get(Provider, source_provider.id) is None


@pytest.mark.asyncio
async def test_merge_providers_moves_autopurchase_supplier_references(
    test_session: AsyncSession,
    created_providers: list[Provider],
    created_pricelist_config: ProviderPriceListConfig,
):
    source_provider = created_providers[0]
    target_provider = created_providers[1]
    run = AutoPurchaseRun(
        provider_config_id=created_pricelist_config.id,
        provider_id=source_provider.id,
    )
    test_session.add(run)
    await test_session.flush()
    item = AutoPurchaseRunItem(
        run_id=run.id,
        selected_supplier_id=source_provider.id,
        oem_number="TEST-1",
        decision_status="selected",
        autopurchase_mode="manual",
    )
    test_session.add(item)
    await test_session.commit()

    merged = await crud_provider.merge_providers(
        source_provider.id,
        target_provider.id,
        test_session,
    )

    assert merged is True
    await test_session.refresh(run)
    await test_session.refresh(item)
    assert run.provider_id == target_provider.id
    assert item.selected_supplier_id == target_provider.id
    assert await test_session.get(Provider, source_provider.id) is None


@pytest.mark.asyncio
async def test_create_customer(test_session: AsyncSession, async_client: AsyncClient):
    payload = TEST_CUSTOMER

    response = await async_client.post("/customers/", json=payload)
    assert response.status_code == 201, response.text
    data = response.json()

    assert data["name"] == "TEST-CUSTOMER"
    assert data["description"] == "A test customer"
    assert data["email_contact"] == "testcustomer@example.com"
    assert data["comment"] == "Test comment"
    assert data["email_outgoing_price"] == "testcustomer@example.com"
    assert data["type_prices"] == "Retail"
    assert "id" in data


@pytest.mark.asyncio
async def test_get_customers(
    test_session: AsyncSession,
    async_client: AsyncClient,
    created_customers: list[Customer],
):
    response = await async_client.get("/customers/")

    data = response.json()
    assert isinstance(data, list)
    assert len(data) >= len(created_customers)

    response_providers = [CustomerResponse.model_validate(item) for item in data]

    for created_customer in created_customers:
        customer_in_response = next(
            (p for p in response_providers if p.id == created_customer.id),
            None,
        )
        assert (
            customer_in_response is not None
        ), f"Customer with ID {created_customer.id} not found in response"

        assert customer_in_response.name == created_customer.name
        assert customer_in_response.description == (created_customer.description)
        assert customer_in_response.email_contact == (created_customer.email_contact)
        assert customer_in_response.comment == created_customer.comment
        assert customer_in_response.email_outgoing_price == (created_customer.email_outgoing_price)
        assert customer_in_response.type_prices == (created_customer.type_prices)


@pytest.mark.asyncio
async def test_get_customers_summary_without_counts_is_lightweight_selector(
    async_client: AsyncClient,
    created_customers: list[Customer],
):
    response = await async_client.get(
        "/customers/summary/",
        params={
            "customer_group": "wholesale",
            "include_counts": "false",
            "page_size": 200,
        },
    )

    assert response.status_code == 200, response.text
    payload = response.json()
    assert [item["id"] for item in payload["items"]] == [created_customers[0].id]
    assert payload["items"][0]["price_lists_count"] == 0
    assert payload["items"][0]["pricelist_configs_count"] == 0
    assert payload["items"][0]["pricelist_sources_count"] == 0


@pytest.mark.asyncio
async def test_get_customer_success(
    test_session: AsyncSession,
    async_client: AsyncClient,
    created_customers: list[Customer],
):
    created_customer = created_customers[0]

    response = await async_client.get(f"/customers/{created_customer.id}/")

    assert response.status_code == 200, response.text
    data = response.json()
    customer_response = CustomerResponse.model_validate(data)

    assert customer_response.id == created_customer.id
    assert customer_response.name == created_customer.name
    assert customer_response.email_contact == created_customer.email_contact
    assert customer_response.email_outgoing_price == (created_customer.email_outgoing_price)
    assert customer_response.description == created_customer.description
    assert customer_response.comment == created_customer.comment
    assert customer_response.type_prices == created_customer.type_prices


@pytest.mark.asyncio
async def test_get_customer_success_with_pricelist_counts(
    test_session: AsyncSession,
    async_client: AsyncClient,
    created_autopart: AutoPart,
    created_customers: list[Customer],
):
    customer = created_customers[0]

    first_pricelist = CustomerPriceList(customer_id=customer.id, date=date.today(), is_active=True)
    second_pricelist = CustomerPriceList(customer_id=customer.id, date=date.today(), is_active=True)
    test_session.add_all([first_pricelist, second_pricelist])
    await test_session.flush()

    test_session.add_all(
        [
            CustomerPriceListAutoPartAssociation(
                customerpricelist_id=first_pricelist.id,
                autopart_id=created_autopart.id,
                quantity=2,
                price=Decimal("100.00"),
            ),
            CustomerPriceListAutoPartAssociation(
                customerpricelist_id=second_pricelist.id,
                autopart_id=created_autopart.id,
                quantity=3,
                price=Decimal("200.00"),
            ),
        ]
    )
    await test_session.commit()

    response = await async_client.get(f"/customers/{customer.id}/")

    assert response.status_code == 200, response.text
    data = response.json()
    counts_by_id = {item["id"]: item["autoparts_count"] for item in data["customer_price_lists"]}

    assert counts_by_id[first_pricelist.id] == 1
    assert counts_by_id[second_pricelist.id] == 1


@pytest.mark.asyncio
async def test_delete_older_customer_pricelists_uses_bulk_cleanup(
    test_session: AsyncSession,
    created_autopart: AutoPart,
    created_customers: list[Customer],
):
    customer = created_customers[0]
    today = date.today()
    pricelists = [
        CustomerPriceList(
            customer_id=customer.id,
            date=today - timedelta(days=offset),
            is_active=True,
        )
        for offset in (2, 1, 0)
    ]
    test_session.add_all(pricelists)
    await test_session.flush()
    test_session.add_all(
        [
            CustomerPriceListAutoPartAssociation(
                customerpricelist_id=pricelist.id,
                autopart_id=created_autopart.id,
                quantity=1,
                price=Decimal("100.00"),
            )
            for pricelist in pricelists
        ]
    )
    await test_session.commit()

    deleted = await crud_customer_pricelist.delete_older_pricelists(
        session=test_session,
        customer_id=customer.id,
        max_count=1,
    )

    remaining_ids = set(
        (
            await test_session.execute(
                select(CustomerPriceList.id).where(CustomerPriceList.customer_id == customer.id)
            )
        ).scalars()
    )
    remaining_associations = set(
        (
            await test_session.execute(
                select(CustomerPriceListAutoPartAssociation.customerpricelist_id).where(
                    CustomerPriceListAutoPartAssociation.customerpricelist_id.in_(
                        [pricelist.id for pricelist in pricelists]
                    )
                )
            )
        ).scalars()
    )

    assert deleted == 2
    assert remaining_ids == {pricelists[-1].id}
    assert remaining_associations == {pricelists[-1].id}


@pytest.mark.asyncio
async def test_scheduled_customer_pricelist_cleanup_removes_artifact_files(
    test_session: AsyncSession,
    created_customers: list[Customer],
    tmp_path,
):
    customer = created_customers[0]
    today = date.today()
    artifact_paths = []
    pricelists = []
    for offset in (2, 1, 0):
        artifact_path = tmp_path / f"customer-price-{offset}.xlsx"
        artifact_path.write_bytes(b"price")
        artifact_paths.append(artifact_path)
        pricelists.append(
            CustomerPriceList(
                customer_id=customer.id,
                date=today - timedelta(days=offset),
                is_active=True,
                artifact_path=str(artifact_path),
            )
        )
    test_session.add_all(pricelists)
    await test_session.commit()

    deleted = await crud_customer_pricelist.cleanup_old_pricelists_keep_last_n(
        session=test_session,
        keep_last_n=1,
    )

    assert deleted == 2
    assert [path.exists() for path in artifact_paths] == [False, False, True]


@pytest.mark.asyncio
async def test_cleanup_keeps_published_and_used_copies(
    test_session: AsyncSession, created_customers: list[Customer],
):
    customer = created_customers[0]
    today = date.today()
    pricelists = [
        CustomerPriceList(customer_id=customer.id, date=today - timedelta(days=offset))
        for offset in (3, 2, 1, 0)
    ]
    test_session.add_all(pricelists)
    await test_session.flush()
    used, published, stale, newest = pricelists
    published.published_at = now_moscow()
    test_session.add(CustomerOrder(
        customer_id=customer.id,
        external_payload={"pricelist_routing": {"pricelist_id": used.id}},
    ))
    await test_session.commit()

    deleted = await crud_customer_pricelist.cleanup_old_pricelists_keep_last_n(
        session=test_session, keep_last_n=1,
    )

    assert deleted == 1
    left = set(await test_session.scalars(select(CustomerPriceList.id)))
    assert left == {used.id, published.id, newest.id}


@pytest.mark.asyncio
async def test_get_customer_not_found(test_session: AsyncSession, async_client: AsyncClient):
    invalid_customer_id = 99999

    response = await async_client.get(f"/customers/{invalid_customer_id}/")
    assert response.status_code == 404, response.text
    data = response.json()
    assert data["detail"] == "Customer not found"


@pytest.mark.asyncio
async def test_delete_customer_success(
    test_session: AsyncSession,
    async_client: AsyncClient,
    created_customers: list[Customer],
):
    customer_to_delete = created_customers[0]

    response = await async_client.delete(f"/customers/{customer_to_delete.id}/")
    assert response.status_code == 200, response.text
    data = response.json()
    deleted_customer = CustomerResponse.model_validate(data)
    assert deleted_customer.id == customer_to_delete.id
    assert deleted_customer.name == customer_to_delete.name

    response = await async_client.get(f"/customers/{customer_to_delete.id}/")

    assert response.status_code == 404, response.text
    data = response.json()
    assert data["detail"] == "Customer not found"


@pytest.mark.asyncio
async def test_delete_customer_not_found(test_session: AsyncSession, async_client: AsyncClient):
    invalid_customer_id = 99999

    response = await async_client.delete(f"/customers/{invalid_customer_id}/")
    assert response.status_code == 404, response.text
    data = response.json()
    assert data["detail"] == "Customer not found"


@pytest.mark.asyncio
async def test_update_customer_success(
    test_session: AsyncSession,
    async_client: AsyncClient,
    created_customers: list[Customer],
):
    customer_to_update = created_customers[0]
    update_data = {
        "name": "Updated Customer Name",
        "email_contact": "updated_email@example.com",
        "description": "Updated description",
    }

    response = await async_client.patch(f"/customers/{customer_to_update.id}/", json=update_data)

    assert response.status_code == 200, response.text
    data = response.json()
    updated_customer = CustomerResponse.model_validate(data)

    assert updated_customer.id == customer_to_update.id
    assert updated_customer.name == update_data["name"]
    assert updated_customer.email_contact == update_data["email_contact"]
    assert updated_customer.description == update_data["description"]


@pytest.mark.asyncio
async def test_update_customer_reports_conflicting_provider_name(
    test_session: AsyncSession,
    async_client: AsyncClient,
    created_customers: list[Customer],
):
    provider = Provider(name="ЭЛЕМЕНТ")
    test_session.add(provider)
    await test_session.commit()

    customer = created_customers[0]
    current = await async_client.get(f"/customers/{customer.id}/")
    payload = current.json()
    payload["name"] = "ЭЛЕМЕНТ"

    response = await async_client.patch(
        f"/customers/{customer.id}/",
        json=payload,
    )

    assert response.status_code == 409, response.text
    detail = response.json()["detail"]
    assert detail["code"] == "CLIENT_NAME_CONFLICT"
    assert detail["field"] == "name"
    assert detail["conflict"] == {
        "id": provider.id,
        "name": "ЭЛЕМЕНТ",
        "role": "поставщик",
    }
    assert f"поставщик #{provider.id}" in detail["message"]


@pytest.mark.asyncio
async def test_update_customer_reports_conflicting_contact_email(
    async_client: AsyncClient,
    created_customers: list[Customer],
):
    customer, conflict = created_customers[:2]
    current = await async_client.get(f"/customers/{customer.id}/")
    payload = current.json()
    payload["email_contact"] = conflict.email_contact

    response = await async_client.patch(
        f"/customers/{customer.id}/",
        json=payload,
    )

    assert response.status_code == 409, response.text
    detail = response.json()["detail"]
    assert detail["code"] == "CLIENT_EMAIL_CONFLICT"
    assert detail["field"] == "email_contact"
    assert detail["conflict"]["id"] == conflict.id
    assert detail["conflict"]["role"] == "клиент"


@pytest.mark.asyncio
async def test_update_customer_saves_credit_and_return_terms(
    test_session: AsyncSession,
    async_client: AsyncClient,
    created_customers: list[Customer],
):
    customer = created_customers[0]
    response = await async_client.get(f"/customers/{customer.id}/")
    payload = response.json()
    payload.update(
        {
            "credit_control_mode": "warn",
            "credit_limit": "125000.00",
            "payment_terms_days": 21,
            "return_window_days": 14,
        }
    )

    update_response = await async_client.patch(
        f"/customers/{customer.id}/",
        json=payload,
    )

    assert update_response.status_code == 200, update_response.text
    updated = update_response.json()
    assert updated["credit_control_mode"] == "warn"
    assert updated["credit_limit"] == "125000.00"
    assert updated["payment_terms_days"] == 21
    assert updated["return_window_days"] == 14

    get_response = await async_client.get(f"/customers/{customer.id}/")
    assert get_response.status_code == 200, get_response.text
    saved = get_response.json()
    assert saved["payment_terms_days"] == 21
    assert saved["return_window_days"] == 14


@pytest.mark.asyncio
async def test_update_customer_no_data(
    test_session: AsyncSession,
    async_client: AsyncClient,
    created_customers: list[Customer],
):
    customer_to_update = created_customers[0]
    update_data = {}

    response = await async_client.patch(f"/customers/{customer_to_update.id}/", json=update_data)
    assert response.status_code == 422, response.text
    data = response.json()
    assert isinstance(data, dict), f"Expected response to be a dict, got {type(data)}"
    assert data["detail"][0]["msg"] == "Field required"


@pytest.mark.asyncio
async def test_update_customer_not_found(
    test_session: AsyncSession,
    async_client: AsyncClient,
):
    invalid_customer_id = 99999
    update_data = {"name": "Updated Provider Name"}

    response = await async_client.patch(f"/customers/{invalid_customer_id}/", json=update_data)
    assert response.status_code == 404, response.text
    data = response.json()
    assert data["detail"] == "Customer not found"


@pytest.mark.asyncio
async def test_set_provider_pricelist_config_create(
    created_providers: list[Provider],
    async_client: AsyncClient,
    test_session: AsyncSession,
):
    provider = created_providers[0]

    response = await async_client.post(
        f"/providers/{provider.id}/pricelist-config/", json=CONFIG_DATA
    )
    assert response.status_code == 201
    data = response.json()
    assert data["start_row"] == CONFIG_DATA["start_row"]
    assert data["oem_col"] == CONFIG_DATA["oem_col"]
    assert data["qty_col"] == CONFIG_DATA["qty_col"]
    assert data["price_col"] == CONFIG_DATA["price_col"]


@pytest.mark.asyncio
async def test_pricelist_config_resolves_exclusion_and_multiple_order_emails(
    created_providers: list[Provider],
    async_client: AsyncClient,
    test_session: AsyncSession,
):
    main_brand = Brand(name="AUTO-GA", main_brand=True)
    alias_brand = Brand(name="AG", main_brand=False)
    test_session.add_all([main_brand, alias_brand])
    await test_session.flush()
    await test_session.execute(
        brand_synonyms.insert().values(
            brand_id=main_brand.id,
            synonym_id=alias_brand.id,
        )
    )
    part = AutoPart(brand_id=main_brand.id, oem_number="AG100", name="Фильтр")
    test_session.add(part)
    await test_session.commit()

    response = await async_client.post(
        f"/providers/{created_providers[0].id}/pricelist-config/",
        json={
            **CONFIG_DATA,
            "order_emails": ["orders@auto-ga.ru", "backup@auto-ga.ru"],
            "exclude_positions": [{"brand": "AG", "oem": "AG-100"}],
        },
    )

    assert response.status_code == 201, response.text
    data = response.json()
    assert data["order_emails"] == [
        "orders@auto-ga.ru",
        "backup@auto-ga.ru",
    ]
    assert data["exclude_positions"] == [{
        "autopart_id": str(part.id),
        "brand": "AUTO-GA",
        "oem": "AG100",
        "name": "Фильтр",
    }]

    updated = await async_client.patch(
        (
            f"/providers/{created_providers[0].id}/pricelist-config/"
            f"{data['id']}/"
        ),
        json={
            "order_emails": [
                "orders@auto-ga.ru",
                "backup@auto-ga.ru",
                "third@auto-ga.ru",
            ],
            # Ant Design Select keeps numeric ids in the form.  Updating an
            # unrelated field must not make an existing exclusion invalidate
            # the whole configuration.
            "exclude_positions": [
                {
                    "autopart_id": part.id,
                    "brand": "AUTO-GA",
                    "oem": "AG100",
                    "name": "Фильтр",
                }
            ],
        },
    )
    assert updated.status_code == 200, updated.text
    assert updated.json()["order_emails"] == [
        "orders@auto-ga.ru",
        "backup@auto-ga.ru",
        "third@auto-ga.ru",
    ]
    assert updated.json()["exclude_positions"][0]["autopart_id"] == str(part.id)

    invalid = await async_client.patch(
        f"/providers/{created_providers[0].id}/pricelist-config/{data['id']}/",
        json={"exclude_positions": [{"brand": "RANDOM", "oem": "UNKNOWN"}]},
    )
    assert invalid.status_code == 422
    assert "Выберите её из подсказок" in invalid.json()["detail"]


@pytest.mark.asyncio
async def test_set_provider_pricelist_config_provider_not_found(
    test_session: AsyncSession, async_client: AsyncClient
):
    invalid_customer_id = 99999

    response = await async_client.post(
        f"/providers/{invalid_customer_id}/pricelist-config/", json=CONFIG_DATA
    )
    assert response.status_code == 404
    data = response.json()
    assert data["detail"] == "Provider not found"


@pytest.mark.asyncio
async def test_create_pricelist_config(
    created_providers: list[Provider],
    async_client: AsyncClient,
    test_session: AsyncSession,
):
    provider_id = created_providers[0].id
    config_in_data = {
        "start_row": 1,
        "oem_col": 0,
        "name_col": 2,
        "brand_col": 3,
        "qty_col": 4,
        "price_col": 5,
        "name_price": "PRICE_CONFIG",
        "name_mail": "MAIL_CONFIG",
    }
    response = await async_client.post(
        f"/providers/{provider_id}/pricelist-config/", json=config_in_data
    )
    assert response.status_code == 201
    data = response.json()
    assert data["id"] is not None
    assert data["start_row"] == 1
    assert data["name_price"] == "PRICE_CONFIG"


@pytest.mark.asyncio
async def test_update_provider_pricelist_config(
    created_providers: list[Provider],
    created_pricelist_config: ProviderPriceListConfig,
    async_client: AsyncClient,
    test_session: AsyncSession,
):
    provider = created_providers[0]
    config = created_pricelist_config
    update_data = {
        "name_price": "UPDATED_PRICE",
        "min_delivery_day": 2,
        "max_delivery_day": 5,
        "tnved_col": 6,
        "okpd2_col": 7,
        "honest_sign_col": 8,
        "eac_cert_col": 9,
        "eac_cert_url_col": 10,
        "mailing_included_brands": ["GEELY", "CHERY"],
    }

    response = await async_client.patch(
        f"/providers/{provider.id}/pricelist-config/{config.id}/",
        json=update_data,
    )

    assert response.status_code == 200, response.text
    data = response.json()
    assert data["name_price"] == "UPDATED_PRICE"
    assert data["min_delivery_day"] == 2
    assert data["max_delivery_day"] == 5
    assert data["tnved_col"] == 6
    assert data["okpd2_col"] == 7
    assert data["honest_sign_col"] == 8
    assert data["eac_cert_col"] == 9
    assert data["eac_cert_url_col"] == 10
    assert data["mailing_included_brands"] == ["GEELY", "CHERY"]

    full_response = await async_client.get(f"/providers/{provider.id}/full")
    assert full_response.status_code == 200, full_response.text
    full_config = next(
        row for row in full_response.json()["pricelist_configs"] if row["id"] == config.id
    )
    assert full_config["tnved_col"] == 6
    assert full_config["okpd2_col"] == 7
    assert full_config["honest_sign_col"] == 8
    assert full_config["eac_cert_col"] == 9
    assert full_config["eac_cert_url_col"] == 10
    assert full_config["mailing_included_brands"] == ["GEELY", "CHERY"]


@pytest.mark.asyncio
async def test_provider_pricelist_review_workflow(
    created_providers: list[Provider],
    created_pricelist_config: ProviderPriceListConfig,
    async_client: AsyncClient,
    test_session: AsyncSession,
    tmp_path,
    monkeypatch,
):
    provider = created_providers[0]
    admin = User(
        id=1,
        name="Test Admin",
        email="test-admin@example.com",
        password_hash="not-used",
        role=UserRole.ADMIN,
        status=UserStatus.ACTIVE,
    )
    test_session.add(admin)

    review_file = tmp_path / "blocked-price.xlsx"
    review_file.write_bytes(b"exact blocked pricelist")
    examples = [
        {
            "brand": f"BRAND {index}",
            "oem_number": f"OEM{index}",
            "name": f"Position {index}",
            "quantity": index,
            "price": float(index * 100),
            "change_type": "new",
        }
        for index in range(1, 11)
    ]
    rejected_review = ProviderPricelistReview(
        provider_id=provider.id,
        provider_config_id=created_pricelist_config.id,
        source_filename="blocked-price.xlsx",
        file_path=str(review_file),
        file_extension="xlsx",
        file_sha256="a" * 64,
        status="pending",
        reasons=["Количество позиций изменилось на +43.1%."],
        metrics={
            "previous_positions": 100,
            "candidate_positions": 143,
        },
        examples=examples,
    )
    approved_review = ProviderPricelistReview(
        provider_id=provider.id,
        provider_config_id=created_pricelist_config.id,
        source_filename="approved-price.xlsx",
        file_path=str(review_file),
        file_extension="xlsx",
        file_sha256="b" * 64,
        status="pending",
        reasons=["Медианная цена изменилась на +12.0%."],
        metrics={
            "previous_positions": 100,
            "candidate_positions": 100,
        },
        examples=examples,
    )
    test_session.add_all([rejected_review, approved_review])
    await test_session.commit()

    monkeypatch.setattr(
        partner_api,
        "_pricelist_review_file_path",
        lambda review: str(review_file),
    )

    list_response = await async_client.get(f"/providers/{provider.id}/pricelist-reviews")
    assert list_response.status_code == 200, list_response.text
    listed = list_response.json()
    assert len(listed) == 2
    assert len(listed[0]["examples"]) == 10
    assert listed[0]["config_name"] == "PRICE_CONFIG"

    download_response = await async_client.get(
        f"/providers/{provider.id}/pricelist-reviews/" f"{rejected_review.id}/download"
    )
    assert download_response.status_code == 200, download_response.text
    assert download_response.content == b"exact blocked pricelist"
    assert "blocked-price.xlsx" in download_response.headers["content-disposition"]

    reject_response = await async_client.post(
        f"/providers/{provider.id}/pricelist-reviews/" f"{rejected_review.id}/reject",
        json={"reason": "Поставщик прислал неполный файл"},
    )
    assert reject_response.status_code == 200, reject_response.text
    rejected = reject_response.json()
    assert rejected["status"] == "rejected"
    assert rejected["decision_reason"] == "Поставщик прислал неполный файл"
    assert rejected["decided_by_name"] == "Test Admin"
    assert rejected["decided_at"] is not None
    assert rejected["published_pricelist_id"] is None

    async def fake_process_provider_pricelist(**kwargs):
        pricelist = PriceList(
            provider_id=kwargs["provider"].id,
            provider_config_id=kwargs["provider_list_conf"].id,
            date=date.today(),
            is_active=True,
        )
        kwargs["session"].add(pricelist)
        await kwargs["session"].flush()
        return pricelist, {"rows_after_filters": 143}

    monkeypatch.setattr(
        pricelist_review_queue,
        "process_provider_pricelist",
        fake_process_provider_pricelist,
    )
    monkeypatch.setattr(
        pricelist_review_queue,
        "pricelist_review_file_path",
        lambda review: str(review_file),
    )
    approve_response = await async_client.post(
        f"/providers/{provider.id}/pricelist-reviews/" f"{approved_review.id}/approve",
        json={"reason": "Рост ассортимента подтверждён поставщиком"},
    )
    assert approve_response.status_code == 202, approve_response.text
    queued = approve_response.json()
    assert queued["status"] == "queued"

    duplicate_response = await async_client.post(
        f"/providers/{provider.id}/pricelist-reviews/" f"{approved_review.id}/approve",
        json={},
    )
    assert duplicate_response.status_code == 409

    processed_review_id = await pricelist_review_queue.process_next_provider_pricelist_review(
        test_session
    )
    assert processed_review_id == approved_review.id
    await test_session.refresh(approved_review)
    assert approved_review.status == "approved"
    approved_response = await async_client.get(f"/providers/{provider.id}/pricelist-reviews")
    approved = next(item for item in approved_response.json() if item["id"] == approved_review.id)
    assert approved["decision_reason"] == ("Рост ассортимента подтверждён поставщиком")
    assert approved["decided_by_name"] == "Test Admin"
    assert approved["decided_at"] is not None
    assert approved["published_pricelist_id"] is not None


@pytest.mark.asyncio
async def test_create_provider_pricelist_config_rejects_order_insights_for_non_own_provider(
    created_providers: list[Provider],
    async_client: AsyncClient,
):
    provider = created_providers[0]
    response = await async_client.post(
        f"/providers/{provider.id}/pricelist-config/",
        json={
            **CONFIG_DATA,
            "use_for_order_insights": True,
        },
    )

    assert response.status_code == 400
    assert "Наш прайс" in response.json()["detail"]


@pytest.mark.asyncio
async def test_update_provider_pricelist_config_switches_order_insights_selection(
    async_client: AsyncClient,
    test_session: AsyncSession,
):
    provider = Provider(
        name="Own insight provider",
        email_contact="own-insight@example.com",
        email_incoming_price="own-insight-prices@example.com",
        type_prices="Wholesale",
        is_own_price=True,
    )
    test_session.add(provider)
    await test_session.commit()
    await test_session.refresh(provider)

    first_response = await async_client.post(
        f"/providers/{provider.id}/pricelist-config/",
        json={
            **CONFIG_DATA,
            "name_price": "Own config A",
            "use_for_order_insights": True,
        },
    )
    second_response = await async_client.post(
        f"/providers/{provider.id}/pricelist-config/",
        json={
            **CONFIG_DATA,
            "name_price": "Own config B",
        },
    )

    assert first_response.status_code == 201, first_response.text
    assert second_response.status_code == 201, second_response.text

    first_config_id = first_response.json()["id"]
    second_config_id = second_response.json()["id"]

    toggle_response = await async_client.patch(
        f"/providers/{provider.id}/pricelist-config/{second_config_id}/",
        json={"use_for_order_insights": True},
    )

    assert toggle_response.status_code == 200, toggle_response.text
    assert toggle_response.json()["use_for_order_insights"] is True

    first_config = await test_session.get(
        ProviderPriceListConfig,
        first_config_id,
    )
    second_config = await test_session.get(
        ProviderPriceListConfig,
        second_config_id,
    )

    assert first_config is not None
    assert second_config is not None
    assert first_config.use_for_order_insights is False
    assert second_config.use_for_order_insights is True


@pytest.mark.asyncio
async def test_supplier_response_config_crud(
    created_providers: list[Provider],
    async_client: AsyncClient,
    test_session: AsyncSession,
):
    provider = created_providers[0]
    mailbox = EmailAccount(
        name="Supplier Inbox",
        email="supplier.inbox@example.com",
        password="secret",
        purposes=["orders_out"],
        is_active=True,
    )
    test_session.add(mailbox)
    await test_session.commit()
    await test_session.refresh(mailbox)

    create_payload = {
        "name": "Response config #1",
        "inbox_email_account_id": mailbox.id,
        "sender_emails": ["supplier@example.com", "orders@example.com"],
        "response_type": "text",
        "process_shipping_docs": True,
        "value_after_article_type": "both",
        "confirm_keywords": ["есть", "да"],
        "reject_keywords": ["нет", "0"],
    }
    response = await async_client.post(
        f"/providers/{provider.id}/supplier-response-config/",
        json=create_payload,
    )
    assert response.status_code == 201, response.text
    payload = response.json()
    config_id = payload["id"]
    assert payload["provider_id"] == provider.id
    assert payload["response_type"] == "text"
    assert payload["sender_emails"] == [
        "supplier@example.com",
        "orders@example.com",
    ]

    get_response = await async_client.get(f"/providers/{provider.id}/full")
    assert get_response.status_code == 200, get_response.text
    full_payload = get_response.json()
    configs = full_payload.get("supplier_response_configs") or []
    assert len(configs) == 1
    assert configs[0]["id"] == config_id
    assert configs[0]["name"] == "Response config #1"

    patch_response = await async_client.patch(
        f"/providers/{provider.id}/supplier-response-config/{config_id}/",
        json={
            "response_type": "file",
            "file_format": "excel",
            "start_row": 2,
            "oem_col": 1,
            "qty_col": 2,
        },
    )
    assert patch_response.status_code == 200, patch_response.text
    updated = patch_response.json()
    assert updated["response_type"] == "file"
    assert updated["start_row"] == 2
    assert updated["oem_col"] == 1
    assert updated["qty_col"] == 2

    delete_response = await async_client.delete(
        f"/providers/{provider.id}/supplier-response-config/{config_id}/"
    )
    assert delete_response.status_code == 204, delete_response.text


@pytest.mark.asyncio
async def test_create_provider_pricelist_success(
    created_providers: list[Provider],
    created_pricelist_config: ProviderPriceListConfig,
    created_brand: Brand,
    async_client: AsyncClient,
    test_session: AsyncSession,
):
    provider = created_providers[0]
    provider_list_conf_id = created_pricelist_config.id
    # Создаем фиктивный файл. Здесь используем CSV или другой формат,
    # соответствующий ожидаемому в вашем endpoint-е.
    file_content = (
        "OEM,Brand,Name,Quantity,Price\nSE3841,Test Brand," "Наконечник рулевой тяги,2,1200.00"
    ).encode("utf-8")
    file = io.BytesIO(file_content)
    file.name = "test.csv"
    # Поскольку endpoint использует параметр file: UploadFile = File(...)
    # и другие параметры через Form, формируем multipart/form-data запрос:
    files = {"file": ("test.csv", file, "text/csv")}
    response = await async_client.post(
        f"/providers/{provider.id}/pricelists/{provider_list_conf_id}/upload/",
        files=files,
    )

    assert response.status_code == 201
    data = response.json()
    assert data["provider"]["id"] == provider.id
    # Ручная загрузка возвращает только метаданные и статистику. Возврат
    # всего прайса блокировал единственный API worker и расходовал гигабайты
    # памяти на больших файлах.
    assert data["autoparts"] == []
    assert data["stats"]["rows_total"] == 1
    assert data["stats"]["rows_deduplicated"] == 1


@pytest.mark.asyncio
async def test_create_provider_pricelist_validation_error(
    created_providers: list[Provider],
    created_pricelist_config: ProviderPriceListConfig,
    async_client: AsyncClient,
    test_session: AsyncSession,
):
    provider = created_providers[0]
    provider_list_conf_id = created_pricelist_config.id
    file_content_not_valid = "Quanlity,Price\n2,1200.00".encode("utf-8")
    file = io.BytesIO(file_content_not_valid)
    file.name = "test_not_valid.csv"
    files = {"file": ("test_not_valid.csv", file, "text/csv")}

    response = await async_client.post(
        f"/providers/{provider.id}/pricelists/{provider_list_conf_id}/upload/",
        files=files,
    )

    assert response.status_code == 422, response.text


@pytest.mark.asyncio
async def test_upload_provider_pricelist_no_config(
    created_providers: list[Provider],
    created_pricelist_config: ProviderPriceListConfig,
    created_brand: Brand,
    async_client: AsyncClient,
    test_session: AsyncSession,
):
    provider = created_providers[0]
    provider_list_conf_id = 999
    df = pd.DataFrame(
        {
            0: ["SE3841"],
            1: [f"{created_brand.name}"],
            2: ["Наконечник рулевой тяги"],
            3: [2],
            4: [1200.00],
        }
    )
    csv_bytes = df.to_csv(header=False, index=False).encode("utf-8")
    file = io.BytesIO(csv_bytes)
    file.name = "test.csv"

    response = await async_client.post(
        f"/providers/{provider.id}/pricelists/{provider_list_conf_id}/upload/",
        files={"file": ("test.csv", file, "text/csv")},
    )
    assert response.status_code == 404, response.text
    data = response.json()

    assert data["detail"] == "Provider configuration not found"


@pytest.mark.asyncio
async def test_upload_provider_pricelist_invalid_file(
    created_providers: list[Provider],
    created_pricelist_config: ProviderPriceListConfig,
    created_brand: Brand,
    async_client: AsyncClient,
    test_session: AsyncSession,
):
    provider = created_providers[0]
    provider_list_conf_id = created_pricelist_config.id

    file = io.BytesIO(b"Invalid content")
    file.name = "test.txt"

    response = await async_client.post(
        f"/providers/{provider.id}/pricelists/{provider_list_conf_id}/upload/",
        files={"file": ("test.csv", file, "text/csv")},
    )
    assert response.status_code == 400, response.text
    data = response.json()

    assert data["detail"] in (
        "Invalid format file:400: Invalid CSV file.",
        "Error during data cleaning.",
    )


@pytest.mark.asyncio
async def test_crud_pricelist_create(
    created_providers: list[Provider],
    created_pricelist_config: ProviderPriceListConfig,
    created_brand: Brand,
    test_session: AsyncSession,
):
    provider = created_providers[0]

    autopart_data = AutoPartPricelist(
        oem_number="SE3841",
        brand=f"{created_brand.name}",
        name="Наконечник рулевой тяги",
    )
    autopart_assoc = PriceListAutoPartAssociationCreate(
        autopart=autopart_data, quantity=2, price=1200.00
    )

    pricelist_in = PriceListCreate(
        provider_id=provider.id,
        provider_config_id=created_pricelist_config.id,
        autoparts=[autopart_assoc],
    )
    pricelist = await crud_pricelist.create(obj_in=pricelist_in, session=test_session)
    assert pricelist.provider.id == provider.id
    assert len(pricelist.autoparts) == 1
    assert pricelist.autoparts[0].quantity == 2


@pytest.mark.asyncio
async def test_crud_pricelist_create_no_autoparts(
    created_providers: list[Provider],
    created_pricelist_config: ProviderPriceListConfig,
    created_brand: Brand,
    test_session: AsyncSession,
):
    provider = created_providers[0]
    pricelist_in = PriceListCreate(
        provider_id=provider.id,
        provider_config_id=created_pricelist_config.id,
        autoparts=[],
    )

    pricelist = await crud_pricelist.create(obj_in=pricelist_in, session=test_session)

    assert pricelist.provider.id == provider.id
    assert len(pricelist.autoparts) == 0


async def _count_history(
    session: AsyncSession,
    provider_id: int,
    provider_config_id: int,
    autopart_id: int,
) -> int:
    result = await session.execute(
        select(func.count(AutoPartPriceHistory.id))
        .where(AutoPartPriceHistory.provider_id == provider_id)
        .where(AutoPartPriceHistory.provider_config_id == provider_config_id)
        .where(AutoPartPriceHistory.autopart_id == autopart_id)
    )
    return int(result.scalar_one())


async def _create_pricelist_for_history(
    *,
    provider_id: int,
    provider_config_id: int,
    brand_name: str,
    price: float,
    quantity: int,
    session: AsyncSession,
):
    autopart_data = AutoPartPricelist(
        oem_number="SE3841",
        brand=brand_name,
        name="Наконечник рулевой тяги",
    )
    autopart_assoc = PriceListAutoPartAssociationCreate(
        autopart=autopart_data,
        quantity=quantity,
        price=price,
    )
    pricelist_in = PriceListCreate(
        provider_id=provider_id,
        provider_config_id=provider_config_id,
        autoparts=[autopart_assoc],
    )
    return await crud_pricelist.create(
        obj_in=pricelist_in,
        session=session,
    )


@pytest.mark.asyncio
async def test_price_history_records_on_price_change(
    created_providers: list[Provider],
    created_pricelist_config: ProviderPriceListConfig,
    created_brand: Brand,
    test_session: AsyncSession,
):
    provider = created_providers[0]

    pricelist_1 = await _create_pricelist_for_history(
        provider_id=provider.id,
        provider_config_id=created_pricelist_config.id,
        brand_name=created_brand.name,
        price=100.0,
        quantity=10,
        session=test_session,
    )
    autopart_id = pricelist_1.autoparts[0].autopart.id
    count_1 = await _count_history(
        test_session,
        provider.id,
        created_pricelist_config.id,
        autopart_id,
    )
    assert count_1 == 1

    await _create_pricelist_for_history(
        provider_id=provider.id,
        provider_config_id=created_pricelist_config.id,
        brand_name=created_brand.name,
        price=100.0,
        quantity=10,
        session=test_session,
    )
    count_2 = await _count_history(
        test_session,
        provider.id,
        created_pricelist_config.id,
        autopart_id,
    )
    assert count_2 == count_1

    await _create_pricelist_for_history(
        provider_id=provider.id,
        provider_config_id=created_pricelist_config.id,
        brand_name=created_brand.name,
        price=110.0,
        quantity=10,
        session=test_session,
    )
    count_3 = await _count_history(
        test_session,
        provider.id,
        created_pricelist_config.id,
        autopart_id,
    )
    assert count_3 == count_1 + 1


@pytest.mark.asyncio
async def test_price_history_records_on_quantity_change(
    created_providers: list[Provider],
    created_pricelist_config: ProviderPriceListConfig,
    created_brand: Brand,
    test_session: AsyncSession,
):
    provider = created_providers[0]

    pricelist_1 = await _create_pricelist_for_history(
        provider_id=provider.id,
        provider_config_id=created_pricelist_config.id,
        brand_name=created_brand.name,
        price=100.0,
        quantity=10,
        session=test_session,
    )
    autopart_id = pricelist_1.autoparts[0].autopart.id
    count_1 = await _count_history(
        test_session,
        provider.id,
        created_pricelist_config.id,
        autopart_id,
    )
    assert count_1 == 1

    await _create_pricelist_for_history(
        provider_id=provider.id,
        provider_config_id=created_pricelist_config.id,
        brand_name=created_brand.name,
        price=100.0,
        quantity=10,
        session=test_session,
    )
    count_2 = await _count_history(
        test_session,
        provider.id,
        created_pricelist_config.id,
        autopart_id,
    )
    assert count_2 == count_1

    await _create_pricelist_for_history(
        provider_id=provider.id,
        provider_config_id=created_pricelist_config.id,
        brand_name=created_brand.name,
        price=100.0,
        quantity=8,
        session=test_session,
    )
    count_3 = await _count_history(
        test_session,
        provider.id,
        created_pricelist_config.id,
        autopart_id,
    )
    assert count_3 == count_1 + 1


@pytest.mark.asyncio
async def test_create_customer_pricelist_config(
    created_customers: Customer,
    async_client: AsyncClient,
    test_session: AsyncSession,
):
    customer = created_customers[0]
    config_data = {"name": "Test Config", "own_price_list_markup": 10.0}

    response = await async_client.post(
        f"/customers/{customer.id}/pricelist-configs/", json=config_data
    )

    assert response.status_code == 201
    config = response.json()

    assert config["name"] == "Test Config"
    assert config["general_markup"] == 1.0
    assert config["own_price_list_markup"] == 10.0
    assert config["collapse_duplicates_by_min_price"] is True
    assert config["customer_id"] == customer.id


@pytest.mark.asyncio
async def test_update_customer_pricelist_config(
    created_customers: Customer,
    async_client: AsyncClient,
    test_session: AsyncSession,
):
    customer = created_customers[0]
    config_data = {"name": "Test Config", "general_markup": 10.0}
    response = await async_client.post(
        f"/customers/{customer.id}/pricelist-configs/", json=config_data
    )

    config = response.json()
    config_id = config["id"]
    update_data = {"general_markup": 15.0}

    response = await async_client.patch(
        f"/customers/{customer.id}/pricelist-configs/{config_id}",
        json=update_data,
    )

    assert response.status_code == 200
    updated_config = response.json()
    assert updated_config["general_markup"] == 15.0
    assert updated_config["collapse_duplicates_by_min_price"] is True


@pytest.mark.asyncio
async def test_update_customer_pricelist_config_persists_delivery_mailbox(
    created_customers: Customer,
    async_client: AsyncClient,
    test_session: AsyncSession,
):
    customer = created_customers[0]
    mailbox = EmailAccount(
        name="Customer pricelist sender",
        email="customer-prices@example.com",
        password="secret",
        transport="smtp",
        purposes=["prices_out"],
        is_active=True,
    )
    test_session.add(mailbox)
    await test_session.commit()
    await test_session.refresh(mailbox)

    response = await async_client.post(
        f"/customers/{customer.id}/pricelist-configs/",
        json={"name": "Delivery mailbox config"},
    )
    assert response.status_code == 201, response.text
    config_id = response.json()["id"]

    response = await async_client.patch(
        f"/customers/{customer.id}/pricelist-configs/{config_id}",
        json={
            "outgoing_email_account_id": mailbox.id,
            "emails": ["price-recipient@example.com"],
        },
    )
    assert response.status_code == 200, response.text
    assert response.json()["outgoing_email_account_id"] == mailbox.id
    assert response.json()["outgoing_email_account_ids"] == [mailbox.id]
    assert response.json()["emails"] == ["price-recipient@example.com"]

    persisted = await test_session.get(CustomerPriceListConfig, config_id)
    await test_session.refresh(persisted)
    assert persisted.outgoing_email_account_id == mailbox.id
    assert persisted.outgoing_email_account_ids == [mailbox.id]
    assert persisted.emails == ["price-recipient@example.com"]


@pytest.mark.asyncio
async def test_update_customer_pricelist_config_persists_multiple_delivery_mailboxes(
    created_customers: Customer,
    async_client: AsyncClient,
    test_session: AsyncSession,
):
    customer = created_customers[0]
    mailboxes = [
        EmailAccount(
            name=f"Customer pricelist sender {index}",
            email=f"customer-prices-{index}@example.com",
            password="secret",
            transport="smtp",
            purposes=["prices_out"],
            is_active=True,
        )
        for index in (1, 2)
    ]
    test_session.add_all(mailboxes)
    await test_session.commit()
    for mailbox in mailboxes:
        await test_session.refresh(mailbox)

    response = await async_client.post(
        f"/customers/{customer.id}/pricelist-configs/",
        json={
            "name": "Multiple delivery mailboxes config",
            "outgoing_email_account_ids": [mailboxes[0].id, mailboxes[1].id],
        },
    )

    assert response.status_code == 201, response.text
    payload = response.json()
    assert payload["outgoing_email_account_id"] == mailboxes[0].id
    assert payload["outgoing_email_account_ids"] == [
        mailboxes[0].id,
        mailboxes[1].id,
    ]

    persisted = await test_session.get(CustomerPriceListConfig, payload["id"])
    assert persisted.outgoing_email_account_id == mailboxes[0].id
    assert persisted.outgoing_email_account_ids == [mailboxes[0].id, mailboxes[1].id]


@pytest.mark.asyncio
async def test_mailbox_only_patch_preserves_every_pricelist_filter(
    created_customers: list[Customer],
    created_pricelist_config: ProviderPriceListConfig,
    async_client: AsyncClient,
    test_session: AsyncSession,
):
    customer = created_customers[0]
    mailbox = EmailAccount(
        name="Filter-safe sender",
        email="filter-safe@example.com",
        password="secret",
        transport="smtp",
        purposes=["prices_out"],
        is_active=True,
    )
    filter_values = {
        "default_filters": {
            "rules": [{"field": "brand", "mode": "exclude", "values": [10, 20]}]
        },
        "own_filters": {"min_quantity": 2, "rules": []},
        "other_filters": {"max_price": 5000, "rules": []},
        "supplier_filters": {
            "901": {
                "rules": [{"field": "position", "mode": "only", "values": [123]}]
            }
        },
        "additional_filters": {
            "FINAL_FILTER_ENABLED": True,
            "FINAL_FILTER_RULES": [{"field": "brand", "action": "exclude"}],
        },
    }
    config = CustomerPriceListConfig(
        customer_id=customer.id,
        name="FILTER SAFE CONFIG",
        **filter_values,
    )
    test_session.add_all([mailbox, config])
    await test_session.flush()
    source = CustomerPriceListSource(
        customer_config_id=config.id,
        provider_config_id=created_pricelist_config.id,
        brand_filters={"type": "exclude", "brands": [30]},
        min_quantity=3,
    )
    test_session.add(source)
    await test_session.commit()

    response = await async_client.patch(
        f"/customers/{customer.id}/pricelist-configs/{config.id}",
        json={"outgoing_email_account_ids": [mailbox.id]},
    )

    assert response.status_code == 200, response.text
    payload = response.json()
    for field, expected in filter_values.items():
        assert payload[field] == expected
    assert payload["sources"][0]["brand_filters"] == {
        "type": "exclude",
        "brands": [30],
    }
    assert payload["sources"][0]["min_quantity"] == 3

    await test_session.refresh(config)
    await test_session.refresh(source)
    for field, expected in filter_values.items():
        assert getattr(config, field) == expected
    assert source.brand_filters == {"type": "exclude", "brands": [30]}
    assert source.min_quantity == 3


@pytest.mark.asyncio
async def test_get_customer_pricelist_configs(
    created_customers: Customer,
    async_client: AsyncClient,
    test_session: AsyncSession,
):
    customer = created_customers[0]
    ASGITransport(app=app)
    for i in range(3):
        config_data = {"name": f"Config {i}", "general_markup": 10.0 + i}

        response = await async_client.post(
            f"/customers/{customer.id}/pricelist-configs/", json=config_data
        )

        assert response.status_code == 201

    response = await async_client.get(f"/customers/{customer.id}/pricelist-configs/")

    assert response.status_code == 200
    configs = response.json()
    assert len(configs) == 3
    for i, config in enumerate(configs):
        assert config["name"] == f"Config {i}"
        assert config["general_markup"] == 10.0 + i


@pytest.mark.asyncio
async def test_copy_customer_pricelist_config_clones_all_editable_settings(
    created_customers: list[Customer],
    created_pricelist_config: ProviderPriceListConfig,
    created_autopart: AutoPart,
    created_brand: Brand,
    async_client: AsyncClient,
    test_session: AsyncSession,
):
    source_customer, target_customer = created_customers
    test_session.add(
        User(
            id=1,
            name="Config copy admin",
            email="config-copy-admin@example.com",
            password_hash="not-used",
            role=UserRole.ADMIN,
            status=UserStatus.ACTIVE,
        )
    )
    publication_target = AutoPart(
        brand_id=created_brand.id,
        oem_number="CONFIG-COPY-TARGET",
        name="Publication target",
    )
    test_session.add(publication_target)
    await test_session.flush()
    source_config = CustomerPriceListConfig(
        customer_id=source_customer.id,
        name="FULL CONFIG COPY SOURCE",
        general_markup=1.23,
        own_price_list_markup=1.11,
        third_party_markup=1.34,
        individual_markups={str(created_pricelist_config.provider_id): 1.45},
        brand_filters=[created_brand.id],
        category_filter=[17],
        price_intervals=[{"min_price": 10, "max_price": 100, "coefficient": 1.2}],
        position_filters=[created_autopart.id],
        supplier_quantity_filters=[
            {
                "provider_id": created_pricelist_config.provider_id,
                "min_quantity": 2,
                "max_quantity": 50,
            }
        ],
        additional_filters={"legacy": True},
        default_filters={"rules": [{"type": "brand", "mode": "only", "values": [1]}]},
        own_filters={"rules": [{"type": "position", "mode": "exclude", "values": [2]}]},
        other_filters={"rules": [{"type": "applicability", "mode": "only", "values": [3]}]},
        supplier_filters={
            str(created_pricelist_config.provider_id): {
                "rules": [{"type": "brand", "mode": "exclude", "values": [4]}]
            }
        },
        schedule_days=["mon", "wed"],
        schedule_times=["09:00", "17:30"],
        max_source_age_business_days=2,
        block_stale_sources=False,
        emails=["copied-recipient@example.com"],
        export_file_name="customer-price",
        export_file_format="csv",
        export_file_extension="txt",
        collapse_duplicates_by_min_price=False,
        is_active=True,
        last_sent_at=datetime(2026, 10, 10, tzinfo=timezone.utc),
        last_attempt_at=datetime(2026, 10, 10, tzinfo=timezone.utc),
        generation_lock_token="source-lock",
        generation_locked_at=datetime(2026, 10, 10, tzinfo=timezone.utc),
    )
    source_config.sources = [
        CustomerPriceListSource(
            provider_config_id=created_pricelist_config.id,
            enabled=False,
            markup=1.37,
            mask_price_quantity=True,
            brand_markups={"GEELY": 1.18},
            brand_filters={"mode": "only", "values": [created_brand.id]},
            position_filters={"mode": "exclude", "values": [created_autopart.id]},
            min_price=Decimal("100.50"),
            max_price=Decimal("5000.75"),
            min_quantity=3,
            max_quantity=70,
            additional_filters={"warehouse": "Moscow"},
        )
    ]
    source_config.publication_rules = [
        CustomerPriceListPublicationRule(
            source_autopart_id=created_autopart.id,
            target_autopart_id=publication_target.id,
            fixed_price=Decimal("777.50"),
            mode="only_cross",
            is_active=True,
            created_by_user_id=1,
            updated_by_user_id=1,
            targets=[
                CustomerPriceListPublicationRuleTarget(
                    target_autopart_id=publication_target.id
                )
            ],
        )
    ]
    test_session.add(source_config)
    await test_session.commit()

    response = await async_client.post(
        f"/customers/{source_customer.id}/pricelist-configs/{source_config.id}/copy",
        json={
            "target_customer_id": target_customer.id,
            "name": "FULL CONFIG COPY RESULT",
            "is_active": False,
        },
    )

    assert response.status_code == 201, response.text
    result = response.json()
    copied = result["config"]
    assert copied["customer_id"] == target_customer.id
    assert copied["name"] == "FULL CONFIG COPY RESULT"
    assert copied["is_active"] is False
    assert copied["general_markup"] == 1.23
    assert copied["default_filters"] == source_config.default_filters
    assert copied["supplier_filters"] == source_config.supplier_filters
    assert copied["schedule_days"] == ["mon", "wed"]
    assert copied["schedule_times"] == ["09:00", "17:30"]
    assert copied["emails"] == ["copied-recipient@example.com"]
    assert result["copied_sources"] == 1
    assert result["copied_publication_rules"] == 1
    assert result["copied_publication_targets"] == 1

    copied_config = (
        await test_session.execute(
            select(CustomerPriceListConfig)
            .options(
                selectinload(CustomerPriceListConfig.sources),
                selectinload(CustomerPriceListConfig.publication_rules).selectinload(
                    CustomerPriceListPublicationRule.targets
                ),
            )
            .where(CustomerPriceListConfig.id == copied["id"])
        )
    ).scalar_one()
    assert copied_config.last_sent_at is None
    assert copied_config.last_attempt_at is None
    assert copied_config.generation_lock_token is None
    assert copied_config.generation_locked_at is None
    assert len(copied_config.sources) == 1
    copied_source = copied_config.sources[0]
    assert copied_source.id != source_config.sources[0].id
    assert copied_source.provider_config_id == created_pricelist_config.id
    assert copied_source.enabled is False
    assert copied_source.markup == 1.37
    assert copied_source.mask_price_quantity is True
    assert copied_source.brand_markups == {"GEELY": 1.18}
    assert copied_source.additional_filters == {"warehouse": "Moscow"}
    assert len(copied_config.publication_rules) == 1
    copied_rule = copied_config.publication_rules[0]
    assert copied_rule.id != source_config.publication_rules[0].id
    assert copied_rule.source_autopart_id == created_autopart.id
    assert copied_rule.fixed_price == Decimal("777.50")
    assert [target.target_autopart_id for target in copied_rule.targets] == [
        publication_target.id
    ]

    same_customer_response = await async_client.post(
        f"/customers/{source_customer.id}/pricelist-configs/{source_config.id}/copy",
        json={
            "target_customer_id": source_customer.id,
            "name": "FULL CONFIG COPY SAME CUSTOMER",
        },
    )
    assert same_customer_response.status_code == 201, same_customer_response.text
    assert same_customer_response.json()["config"]["customer_id"] == source_customer.id
    assert same_customer_response.json()["config"]["is_active"] is False

    duplicate_name_response = await async_client.post(
        f"/customers/{source_customer.id}/pricelist-configs/{source_config.id}/copy",
        json={
            "target_customer_id": target_customer.id,
            "name": "  full config copy result  ",
        },
    )
    assert duplicate_name_response.status_code == 409
    assert "уже существует" in duplicate_name_response.json()["detail"]


@pytest.mark.asyncio
async def test_create_customer_pricelist(
    test_session: AsyncSession,
    async_client: AsyncClient,
    created_brand: Brand,
    created_autopart: AutoPart,
    created_providers: list[Provider],
    created_customers: list[Customer],
    successful_customer_pricelist_delivery,
):
    customer = created_customers[0]
    provider = created_providers[0]

    pricelist = PriceList(date=date.today(), provider_id=provider.id, is_active=True)
    test_session.add(pricelist)
    await test_session.flush()

    pricelist_assoc = PriceListAutoPartAssociation(
        pricelist_id=pricelist.id,
        autopart_id=created_autopart.id,
        quantity=10,
        price=100.0,
    )
    test_session.add(pricelist_assoc)
    await test_session.commit()
    await test_session.refresh(pricelist)

    config = CustomerPriceListConfig(
        customer_id=customer.id,
        name="Test Config",
        general_markup=10.0,  # 10% markup
        own_price_list_markup=5.0,
        third_party_markup=15.0,
        # 20% markup for this provider
        individual_markups={str(provider.id): 20.0},
        brand_filters={"include": [created_brand.id]},
        category_filter=[],
        price_intervals=[],
        position_filters=[],
        supplier_quantity_filters=[],
        additional_filters={},
    )
    test_session.add(config)
    await test_session.commit()
    await test_session.refresh(config)

    request_data = {
        "date": str(date.today()),
        "customer_id": customer.id,
        "config_id": config.id,
        "items": [pricelist.id],
        "excluded_own_positions": [],
        "excluded_supplier_positions": [],
    }

    response = await async_client.post(f"/customers/{customer.id}/pricelists/", json=request_data)
    assert response.status_code == 201, response.text

    response_data = response.json()
    # 10% markup + # 20% markup for this provider
    expected_price = 100.0 * 1.20 * 1.10

    assert response_data["customer_id"] == customer.id
    assert response_data["date"] == str(date.today())
    assert len(response_data["autoparts"]) == 1
    autopart_data = response_data["autoparts"][0]
    assert autopart_data["autopart_id"] == created_autopart.id
    assert autopart_data["quantity"] == 10
    # Allowing for floating point errors
    assert abs(float(autopart_data["price"]) - expected_price) < 0.01


@pytest.mark.asyncio
async def test_create_customer_pricelist_no_items(
    test_session: AsyncSession,
    async_client: AsyncClient,
    created_customers: list[Customer],
):
    customer = created_customers[0]

    config = CustomerPriceListConfig(
        customer_id=customer.id,
        name="Test Config",
        general_markup=10.0,
    )
    test_session.add(config)
    await test_session.commit()
    await test_session.refresh(config)

    request_data = {
        "date": str(date.today()),
        "customer_id": customer.id,
        "config_id": config.id,
        "items": [],
        "excluded_own_positions": [],
        "excluded_supplier_positions": [],
    }

    response = await async_client.post(f"/customers/{customer.id}/pricelists/", json=request_data)

    assert response.status_code == 400, f"Unexpected status code: {response.status_code}"

    response_data = response.json()
    assert response_data["detail"] == (
        "Файл прайса не сформирован: в конфигурации не подключён ни один источник."
    )


@pytest.mark.asyncio
async def test_create_customer_pricelist_invalid_customer(
    test_session: AsyncSession,
    async_client: AsyncClient,
    created_customers: list[Customer],
):
    invalid_customer_id = 99999
    request_data = {
        "date": str(date.today()),
        "customer_id": invalid_customer_id,
        "config_id": 1,
        "items": [],
        "excluded_own_positions": [],
        "excluded_supplier_positions": [],
    }

    response = await async_client.post(
        f"/customers/{invalid_customer_id}/pricelists/", json=request_data
    )

    assert response.status_code == 404, f"Unexpected status code: {response.status_code}"

    response_data = response.json()
    assert response_data["detail"] == "Customer not found"


@pytest.mark.asyncio
async def test_customer_pricelist_prioritizes_own_price(
    test_session: AsyncSession,
    async_client: AsyncClient,
    created_customers: list[Customer],
    created_brand: Brand,
    successful_customer_pricelist_delivery,
):
    customer = created_customers[0]

    provider_own = Provider(
        name="Own Provider",
        email_contact="own@example.com",
        email_incoming_price="own_prices@example.com",
        description="Own provider",
        comment="",
        type_prices="Wholesale",
        is_own_price=True,
    )
    provider_other = Provider(
        name="Other Provider",
        email_contact="other@example.com",
        email_incoming_price="other_prices@example.com",
        description="Other provider",
        comment="",
        type_prices="Wholesale",
        is_own_price=False,
    )
    test_session.add_all([provider_own, provider_other])
    await test_session.commit()
    await test_session.refresh(provider_own)
    await test_session.refresh(provider_other)

    own_cfg = ProviderPriceListConfig(
        provider_id=provider_own.id,
        start_row=1,
        oem_col=0,
        qty_col=1,
        price_col=2,
        name_price="OWN_CFG",
        name_mail="OWN_MAIL",
    )
    other_cfg = ProviderPriceListConfig(
        provider_id=provider_other.id,
        start_row=1,
        oem_col=0,
        qty_col=1,
        price_col=2,
        name_price="OTHER_CFG",
        name_mail="OTHER_MAIL",
    )
    disconnected_retail_cfg = ProviderPriceListConfig(
        provider_id=provider_own.id,
        start_row=1,
        oem_col=0,
        qty_col=1,
        price_col=2,
        name_price="DISCONNECTED_RETAIL_CFG",
        name_mail="DISCONNECTED_RETAIL_MAIL",
    )
    test_session.add_all([own_cfg, other_cfg, disconnected_retail_cfg])
    await test_session.commit()
    await test_session.refresh(own_cfg)
    await test_session.refresh(other_cfg)
    await test_session.refresh(disconnected_retail_cfg)

    autopart = AutoPartPricelist(
        oem_number="OEM-OWN-001",
        brand=created_brand.name,
        name="Test Part",
    )
    own_assoc = PriceListAutoPartAssociationCreate(
        autopart=autopart,
        quantity=5,
        price=120.0,
    )
    other_assoc = PriceListAutoPartAssociationCreate(
        autopart=autopart,
        quantity=7,
        price=100.0,
    )
    disconnected_retail_assoc = PriceListAutoPartAssociationCreate(
        autopart=autopart,
        quantity=9,
        price=80.0,
    )
    await crud_pricelist.create(
        obj_in=PriceListCreate(
            provider_id=provider_own.id,
            provider_config_id=own_cfg.id,
            autoparts=[own_assoc],
        ),
        session=test_session,
    )
    await crud_pricelist.create(
        obj_in=PriceListCreate(
            provider_id=provider_other.id,
            provider_config_id=other_cfg.id,
            autoparts=[other_assoc],
        ),
        session=test_session,
    )
    disconnected_retail_pricelist = await crud_pricelist.create(
        obj_in=PriceListCreate(
            provider_id=provider_own.id,
            provider_config_id=disconnected_retail_cfg.id,
            autoparts=[disconnected_retail_assoc],
        ),
        session=test_session,
    )

    config = CustomerPriceListConfig(
        customer_id=customer.id,
        name="OWN PRIORITY CONFIG",
        general_markup=1.0,
        own_price_list_markup=1.0,
        third_party_markup=1.0,
        collapse_duplicates_by_min_price=False,
        additional_filters={},
    )
    test_session.add(config)
    await test_session.commit()
    await test_session.refresh(config)

    test_session.add_all(
        [
            CustomerPriceListSource(
                customer_config_id=config.id,
                provider_config_id=own_cfg.id,
                enabled=True,
                markup=1.0,
                brand_filters={},
                position_filters={},
                additional_filters={},
            ),
            CustomerPriceListSource(
                customer_config_id=config.id,
                provider_config_id=other_cfg.id,
                enabled=True,
                markup=1.0,
                brand_filters={},
                position_filters={},
                additional_filters={},
            ),
        ]
    )
    await test_session.commit()

    request_data = {
        "date": str(date.today()),
        "customer_id": customer.id,
        "config_id": config.id,
        # Старый экран мог прислать ID неподключённого розничного прайса.
        # Настроенные источники конфигурации должны иметь приоритет.
        "items": [disconnected_retail_pricelist.id],
        "excluded_own_positions": [],
        "excluded_supplier_positions": [],
    }
    response = await async_client.post(f"/customers/{customer.id}/pricelists/", json=request_data)

    assert response.status_code == 201, response.text
    payload = response.json()
    assert len(payload["autoparts"]) == 1
    assert abs(float(payload["autoparts"][0]["price"]) - 120.0) < 0.01


@pytest.mark.asyncio
async def test_customer_pricelist_keeps_own_offer_when_min_price_collapse_enabled(
    test_session: AsyncSession,
    async_client: AsyncClient,
    created_customers: list[Customer],
    created_brand: Brand,
    successful_customer_pricelist_delivery,
):
    customer = created_customers[0]

    provider_own = Provider(
        name="Own Provider Min",
        email_contact="own-min@example.com",
        email_incoming_price="own-min-prices@example.com",
        description="Own provider",
        comment="",
        type_prices="Wholesale",
        is_own_price=True,
    )
    provider_other = Provider(
        name="Other Provider Min",
        email_contact="other-min@example.com",
        email_incoming_price="other-min-prices@example.com",
        description="Other provider",
        comment="",
        type_prices="Wholesale",
        is_own_price=False,
    )
    test_session.add_all([provider_own, provider_other])
    await test_session.commit()
    await test_session.refresh(provider_own)
    await test_session.refresh(provider_other)

    own_cfg = ProviderPriceListConfig(
        provider_id=provider_own.id,
        start_row=1,
        oem_col=0,
        qty_col=1,
        price_col=2,
        name_price="OWN_CFG_MIN",
        name_mail="OWN_MAIL_MIN",
    )
    other_cfg = ProviderPriceListConfig(
        provider_id=provider_other.id,
        start_row=1,
        oem_col=0,
        qty_col=1,
        price_col=2,
        name_price="OTHER_CFG_MIN",
        name_mail="OTHER_MAIL_MIN",
    )
    test_session.add_all([own_cfg, other_cfg])
    await test_session.commit()
    await test_session.refresh(own_cfg)
    await test_session.refresh(other_cfg)

    autopart = AutoPartPricelist(
        oem_number="OEM-MIN-001",
        brand=created_brand.name,
        name="Test Part Min",
    )
    own_assoc = PriceListAutoPartAssociationCreate(
        autopart=autopart,
        quantity=5,
        price=120.0,
    )
    other_assoc = PriceListAutoPartAssociationCreate(
        autopart=autopart,
        quantity=7,
        price=100.0,
    )
    await crud_pricelist.create(
        obj_in=PriceListCreate(
            provider_id=provider_own.id,
            provider_config_id=own_cfg.id,
            autoparts=[own_assoc],
        ),
        session=test_session,
    )
    await crud_pricelist.create(
        obj_in=PriceListCreate(
            provider_id=provider_other.id,
            provider_config_id=other_cfg.id,
            autoparts=[other_assoc],
        ),
        session=test_session,
    )

    config = CustomerPriceListConfig(
        customer_id=customer.id,
        name="MIN PRICE DUP CONFIG",
        general_markup=1.0,
        own_price_list_markup=1.0,
        third_party_markup=1.0,
        additional_filters={},
    )
    test_session.add(config)
    await test_session.commit()
    await test_session.refresh(config)

    test_session.add_all(
        [
            CustomerPriceListSource(
                customer_config_id=config.id,
                provider_config_id=own_cfg.id,
                enabled=True,
                markup=1.0,
                brand_filters={},
                position_filters={},
                additional_filters={},
            ),
            CustomerPriceListSource(
                customer_config_id=config.id,
                provider_config_id=other_cfg.id,
                enabled=True,
                markup=1.0,
                brand_filters={},
                position_filters={},
                additional_filters={},
            ),
        ]
    )
    await test_session.commit()

    request_data = {
        "date": str(date.today()),
        "customer_id": customer.id,
        "config_id": config.id,
        "items": [],
        "excluded_own_positions": [],
        "excluded_supplier_positions": [],
    }
    response = await async_client.post(f"/customers/{customer.id}/pricelists/", json=request_data)

    assert response.status_code == 201, response.text
    payload = response.json()
    assert len(payload["autoparts"]) == 1
    assert abs(float(payload["autoparts"][0]["price"]) - 120.0) < 0.01
    assert payload["autoparts"][0]["quantity"] == 5


def test_collapse_duplicate_excel_rows_removes_identical_rows():
    df_excel = pd.DataFrame(
        [
            {
                "Производитель": "CHERY",
                "Наименование": "Сальник Коленвала Задний",
                "Артикул": "SMD359158",
                "Количество": 5,
                "Цена": 70,
            },
            {
                "Производитель": "CHERY",
                "Наименование": "Сальник Коленвала Задний",
                "Артикул": "SMD359158",
                "Количество": 5,
                "Цена": 70,
            },
            {
                "Производитель": "CHERY",
                "Наименование": "Другая позиция",
                "Артикул": "SMD359159",
                "Количество": 3,
                "Цена": 80,
            },
        ]
    )

    collapsed = process_service._collapse_duplicate_excel_rows(df_excel)
    key_mask = (collapsed["Производитель"] == "CHERY") & (collapsed["Артикул"] == "SMD359158")

    assert len(collapsed) == 2
    assert int(key_mask.sum()) == 1


def test_final_excel_dedup_preserves_preselected_priority_over_lower_price():
    df_excel = pd.DataFrame(
        [
            {
                "Производитель": "CHERY",
                "Наименование": "Наше предложение",
                "Артикул": "A-1",
                "Количество": 3,
                "Цена": 700,
            },
            {
                "Производитель": "CHERY",
                "Наименование": "Стороннее предложение",
                "Артикул": "A1",
                "Количество": 20,
                "Цена": 500,
            },
        ]
    )

    collapsed = process_service._collapse_duplicate_excel_rows(df_excel)

    assert len(collapsed) == 1
    assert collapsed.iloc[0]["Наименование"] == "Наше предложение"
    assert collapsed.iloc[0]["Цена"] == 700


def test_collapse_duplicate_rows_prefers_own_stock_for_every_brand():
    rows = pd.DataFrame(
        [
            {
                "autopart_id": 101,
                "brand": "DRAGONZAP",
                "oem_number": "DZ-001",
                "price": 120,
                "quantity": 46,
                "is_own_price": True,
            },
            {
                "autopart_id": 202,
                "brand": "DRAGONZAP",
                "oem_number": "DZ001",
                "price": 90,
                "quantity": 10,
                "is_own_price": False,
            },
            {
                "autopart_id": 303,
                "brand": "TOYOTA",
                "oem_number": "T-001",
                "price": 120,
                "quantity": 5,
                "is_own_price": True,
            },
            {
                "autopart_id": 404,
                "brand": "TOYOTA",
                "oem_number": "T001",
                "price": 90,
                "quantity": 5,
                "is_own_price": False,
            },
        ]
    )

    collapsed = process_service._collapse_duplicate_rows(
        rows,
        prefer_min_price=True,
    )

    by_brand = collapsed.set_index("brand")
    assert int(by_brand.loc["DRAGONZAP", "autopart_id"]) == 101
    assert int(by_brand.loc["DRAGONZAP", "quantity"]) == 46
    assert int(by_brand.loc["TOYOTA", "autopart_id"]) == 303


@pytest.mark.asyncio
async def test_customer_pricelist_source_min_price_filter(
    test_session: AsyncSession,
    async_client: AsyncClient,
    created_customers: list[Customer],
    created_brand: Brand,
    successful_customer_pricelist_delivery,
):
    customer = created_customers[0]

    provider = Provider(
        name="Filter Provider",
        email_contact="filter@example.com",
        email_incoming_price="filter_prices@example.com",
        description="Filter provider",
        comment="",
        type_prices="Wholesale",
    )
    test_session.add(provider)
    await test_session.commit()
    await test_session.refresh(provider)

    cfg = ProviderPriceListConfig(
        provider_id=provider.id,
        start_row=1,
        oem_col=0,
        qty_col=1,
        price_col=2,
        name_price="FILTER_CFG",
        name_mail="FILTER_MAIL",
    )
    test_session.add(cfg)
    await test_session.commit()
    await test_session.refresh(cfg)

    autopart_low = AutoPartPricelist(
        oem_number="OEM-FILTER-LOW",
        brand=created_brand.name,
        name="Low Part",
    )
    autopart_high = AutoPartPricelist(
        oem_number="OEM-FILTER-HIGH",
        brand=created_brand.name,
        name="High Part",
    )
    await crud_pricelist.create(
        obj_in=PriceListCreate(
            provider_id=provider.id,
            provider_config_id=cfg.id,
            autoparts=[
                PriceListAutoPartAssociationCreate(autopart=autopart_low, quantity=5, price=50.0),
                PriceListAutoPartAssociationCreate(autopart=autopart_high, quantity=6, price=150.0),
            ],
        ),
        session=test_session,
    )

    config = CustomerPriceListConfig(
        customer_id=customer.id,
        name="FILTER CONFIG",
        general_markup=1.0,
        own_price_list_markup=1.0,
        third_party_markup=1.0,
        additional_filters={},
    )
    test_session.add(config)
    await test_session.commit()
    await test_session.refresh(config)

    test_session.add(
        CustomerPriceListSource(
            customer_config_id=config.id,
            provider_config_id=cfg.id,
            enabled=True,
            markup=1.0,
            min_price=100.0,
            brand_filters={},
            position_filters={},
            additional_filters={},
        )
    )
    await test_session.commit()

    request_data = {
        "date": str(date.today()),
        "customer_id": customer.id,
        "config_id": config.id,
        "items": [],
        "excluded_own_positions": [],
        "excluded_supplier_positions": [],
    }
    response = await async_client.post(f"/customers/{customer.id}/pricelists/", json=request_data)

    assert response.status_code == 201, response.text
    payload = response.json()
    assert len(payload["autoparts"]) == 1
    assert abs(float(payload["autoparts"][0]["price"]) - 150.0) < 0.01


@pytest.mark.asyncio
async def test_customer_pricelist_source_brand_markups_applied(
    test_session: AsyncSession,
    async_client: AsyncClient,
    created_customers: list[Customer],
    created_brand: Brand,
    successful_customer_pricelist_delivery,
):
    customer = created_customers[0]

    second_brand = Brand(name="SECOND-BRAND")
    test_session.add(second_brand)
    await test_session.commit()
    await test_session.refresh(second_brand)

    provider = Provider(
        name="Brand Markup Provider",
        email_contact="brand-markup@example.com",
        email_incoming_price="brand-markup-prices@example.com",
        description="Brand markup provider",
        comment="",
        type_prices="Wholesale",
    )
    test_session.add(provider)
    await test_session.commit()
    await test_session.refresh(provider)

    cfg = ProviderPriceListConfig(
        provider_id=provider.id,
        start_row=1,
        oem_col=0,
        qty_col=1,
        price_col=2,
        name_price="BRAND_MARKUP_CFG",
        name_mail="BRAND_MARKUP_MAIL",
    )
    test_session.add(cfg)
    await test_session.commit()
    await test_session.refresh(cfg)

    part_one = AutoPartPricelist(
        oem_number="OEM-MARKUP-001",
        brand=created_brand.name,
        name="Part One",
    )
    part_two = AutoPartPricelist(
        oem_number="OEM-MARKUP-002",
        brand=second_brand.name,
        name="Part Two",
    )
    created_pricelist = await crud_pricelist.create(
        obj_in=PriceListCreate(
            provider_id=provider.id,
            provider_config_id=cfg.id,
            autoparts=[
                PriceListAutoPartAssociationCreate(autopart=part_one, quantity=5, price=100.0),
                PriceListAutoPartAssociationCreate(autopart=part_two, quantity=5, price=100.0),
            ],
        ),
        session=test_session,
    )

    config = CustomerPriceListConfig(
        customer_id=customer.id,
        name="BRAND MARKUP CONFIG",
        general_markup=1.0,
        own_price_list_markup=1.0,
        third_party_markup=1.0,
        additional_filters={},
    )
    test_session.add(config)
    await test_session.commit()
    await test_session.refresh(config)

    test_session.add(
        CustomerPriceListSource(
            customer_config_id=config.id,
            provider_config_id=cfg.id,
            enabled=True,
            markup=1.0,
            brand_markups={
                created_brand.name: 10.0,
                second_brand.name: 40.0,
            },
            brand_filters={},
            position_filters={},
            additional_filters={},
        )
    )
    await test_session.commit()

    request_data = {
        "date": str(date.today()),
        "customer_id": customer.id,
        "config_id": config.id,
        "items": [],
        "excluded_own_positions": [],
        "excluded_supplier_positions": [],
    }
    response = await async_client.post(f"/customers/{customer.id}/pricelists/", json=request_data)

    assert response.status_code == 201, response.text
    payload = response.json()
    expected_autopart_ids = {assoc.autopart.id for assoc in created_pricelist.autoparts}
    actual_prices = sorted(
        float(item["price"])
        for item in payload["autoparts"]
        if item["autopart_id"] in expected_autopart_ids
    )
    assert len(actual_prices) == 2
    assert abs(actual_prices[0] - 110.0) < 0.01
    assert abs(actual_prices[1] - 140.0) < 0.01


def test_customer_pricelist_source_masking_changes_supplier_price_and_qty():
    config = CustomerPriceListConfig(
        customer_id=101,
        general_markup=1.0,
        own_price_list_markup=1.0,
        third_party_markup=1.0,
    )
    source = SimpleNamespace(
        id=202,
        provider_config_id=303,
        markup=10.0,
        brand_markups={},
        mask_price_quantity=True,
    )
    df = pd.DataFrame(
        [
            {
                "autopart_id": 1,
                "name": "Masked supplier part",
                "oem_number": "MASK-001",
                "brand_id": 1,
                "brand": "TOYOTA",
                "provider_id": 10,
                "provider_config_id": 303,
                "is_own_price": False,
                "quantity": 7,
                "price": 100.0,
            }
        ]
    )

    masked = process_service._apply_source_markups(df, config, source)

    assert int(masked.iloc[0]["quantity"]) == 5
    assert float(masked.iloc[0]["price"]).is_integer()
    assert 109 <= float(masked.iloc[0]["price"]) <= 112


def test_customer_pricelist_source_masking_does_not_touch_own_price():
    config = CustomerPriceListConfig(
        customer_id=101,
        general_markup=1.0,
        own_price_list_markup=1.0,
        third_party_markup=1.0,
    )
    source = SimpleNamespace(
        id=202,
        provider_config_id=303,
        markup=10.0,
        brand_markups={},
        mask_price_quantity=True,
    )
    df = pd.DataFrame(
        [
            {
                "autopart_id": 1,
                "name": "Own part",
                "oem_number": "OWN-001",
                "brand_id": 1,
                "brand": "DRAGONZAP",
                "provider_id": 10,
                "provider_config_id": 303,
                "is_own_price": True,
                "quantity": 7,
                "price": 100.25,
            }
        ]
    )

    masked = process_service._apply_source_markups(df, config, source)

    assert int(masked.iloc[0]["quantity"]) == 7
    assert abs(float(masked.iloc[0]["price"]) - 110.275) < 0.001


@pytest.mark.asyncio
async def test_dragonzap_cross_alias_uses_cheapest_stock_item_and_masks_qty(
    test_session: AsyncSession,
):
    dz_brand = Brand(name="DRAGONZAP")
    other_brand = Brand(name="CHERY")
    test_session.add_all([dz_brand, other_brand])
    await test_session.flush()
    source_expensive = AutoPart(
        brand_id=dz_brand.id,
        oem_number="DZ-SOURCE-A",
        name="Source A",
    )
    source_cheap = AutoPart(
        brand_id=dz_brand.id,
        oem_number="DZ-SOURCE-B",
        name="Source B",
    )
    dz_alias = AutoPart(
        brand_id=dz_brand.id,
        oem_number="DZ-ALIAS",
        name="Client alias",
    )
    foreign_alias = AutoPart(
        brand_id=other_brand.id,
        oem_number="CHERY-ALIAS",
        name="Foreign alias",
    )
    test_session.add_all([source_expensive, source_cheap, dz_alias, foreign_alias])
    await test_session.flush()
    test_session.add_all(
        [
            AutoPartCross(
                source_autopart_id=source_expensive.id,
                cross_brand_id=dz_brand.id,
                cross_oem_number=dz_alias.oem_number,
                cross_autopart_id=dz_alias.id,
                is_bidirectional=True,
            ),
            AutoPartCross(
                source_autopart_id=source_cheap.id,
                cross_brand_id=dz_brand.id,
                cross_oem_number=dz_alias.oem_number,
                cross_autopart_id=dz_alias.id,
                is_bidirectional=True,
            ),
            AutoPartCross(
                source_autopart_id=source_expensive.id,
                cross_brand_id=other_brand.id,
                cross_oem_number=foreign_alias.oem_number,
                cross_autopart_id=foreign_alias.id,
                is_bidirectional=True,
            ),
        ]
    )
    await test_session.flush()

    source_df = pd.DataFrame(
        [
            {
                "autopart_id": source_expensive.id,
                "brand": "DRAGONZAP",
                "oem_number": source_expensive.oem_number,
                "name": source_expensive.name,
                "quantity": 46,
                "price": 120.0,
                "is_own_price": True,
            },
            {
                "autopart_id": source_cheap.id,
                "brand": "DRAGONZAP",
                "oem_number": source_cheap.oem_number,
                "name": source_cheap.name,
                "quantity": 10,
                "price": 90.0,
                "is_own_price": True,
            },
        ]
    )

    aliases = await process_service._build_dragonzap_cross_alias_records(
        test_session,
        customer_id=101,
        source_df=source_df,
    )

    assert len(aliases) == 1
    assert aliases[0]["oem_number"] == "DZALIAS"
    assert aliases[0]["brand"] == "DRAGONZAP"
    assert aliases[0]["autopart_id"] == source_cheap.id
    assert aliases[0]["price"] == 90.0
    assert aliases[0]["quantity"] == 8


@pytest.mark.asyncio
async def test_customer_publication_rule_only_cross_hides_source_and_other_aliases(
    test_session: AsyncSession,
    created_customers: list[Customer],
):
    customer = created_customers[0]
    dz_brand = Brand(name="DRAGONZAP")
    test_session.add(dz_brand)
    await test_session.flush()
    source = AutoPart(
        brand_id=dz_brand.id,
        oem_number="DZSOURCE001",
        name="Physical item",
    )
    selected_cross = AutoPart(
        brand_id=dz_brand.id,
        oem_number="DZSELECTED001",
        name="Selected client cross",
    )
    other_cross = AutoPart(
        brand_id=dz_brand.id,
        oem_number="DZOTHER001",
        name="Other automatic cross",
    )
    test_session.add_all([source, selected_cross, other_cross])
    await test_session.flush()
    config = CustomerPriceListConfig(
        customer_id=customer.id,
        name="PUBLICATION RULE CONFIG",
        general_markup=1.0,
    )
    test_session.add(config)
    await test_session.flush()
    test_session.add(
        CustomerPriceListPublicationRule(
            config_id=config.id,
            source_autopart_id=source.id,
            target_autopart_id=selected_cross.id,
            mode="only_cross",
            is_active=True,
        )
    )
    await test_session.flush()

    source_df = pd.DataFrame(
        [
            {
                "autopart_id": source.id,
                "brand": "DRAGONZAP",
                "oem_number": source.oem_number,
                "name": source.name,
                "quantity": 20,
                "price": 150.0,
                "is_own_price": True,
            }
        ]
    )
    automatic_aliases = [
        {
            **source_df.iloc[0].to_dict(),
            "brand": "DRAGONZAP",
            "oem_number": other_cross.oem_number,
            "name": other_cross.name,
            "__dragonzap_alias": True,
        }
    ]

    result_df, aliases, summary = await process_service._apply_customer_publication_rules(
        test_session,
        config_id=config.id,
        customer_id=customer.id,
        source_df=source_df,
        automatic_aliases=automatic_aliases,
    )

    assert result_df.empty
    assert len(aliases) == 1
    assert aliases[0]["oem_number"] == selected_cross.oem_number
    assert aliases[0]["autopart_id"] == source.id
    assert aliases[0]["price"] == 150.0
    assert aliases[0]["__manual_publication_rule"] is True
    assert summary["manual_aliases"] == 1
    assert summary["hidden_positions"] == 1


@pytest.mark.asyncio
async def test_customer_publication_rule_replaces_targets_without_duplicate_error(
    test_session: AsyncSession,
    created_customers: list[Customer],
    async_client: AsyncClient,
):
    customer = created_customers[0]
    test_session.add(
        User(
            id=1,
            name="Test Admin",
            email="publication-rule-admin@example.com",
            password_hash="not-used",
            role=UserRole.ADMIN,
            status=UserStatus.ACTIVE,
        )
    )
    brand = Brand(name="PUBLICATION-RULE-BRAND")
    test_session.add(brand)
    await test_session.flush()
    source = AutoPart(brand_id=brand.id, oem_number="RULE-SOURCE", name="Source")
    first_target = AutoPart(brand_id=brand.id, oem_number="RULE-TARGET-1", name="First")
    second_target = AutoPart(brand_id=brand.id, oem_number="RULE-TARGET-2", name="Second")
    test_session.add_all([source, first_target, second_target])
    await test_session.flush()
    test_session.add_all(
        [
            AutoPartCross(
                source_autopart_id=source.id,
                cross_brand_id=brand.id,
                cross_oem_number=target.oem_number,
                cross_autopart_id=target.id,
                is_bidirectional=True,
            )
            for target in (first_target, second_target)
        ]
    )
    config = CustomerPriceListConfig(
        customer_id=customer.id,
        name="PUBLICATION RULE UPDATE",
        general_markup=1.0,
    )
    test_session.add(config)
    await test_session.commit()

    endpoint = f"/customers/{customer.id}/pricelist-configs/{config.id}/publication-rules"
    create_response = await async_client.post(
        endpoint,
        json={
            "source_autopart_id": source.id,
            "target_autopart_ids": [first_target.id],
            "mode": "only_cross",
        },
    )
    assert create_response.status_code == 200, create_response.text

    update_response = await async_client.post(
        endpoint,
        json={
            "source_autopart_id": source.id,
            "target_autopart_ids": [first_target.id, second_target.id],
            "mode": "only_cross",
        },
    )
    assert update_response.status_code == 200, update_response.text
    assert {item["autopart_id"] for item in update_response.json()["targets"]} == {
        first_target.id,
        second_target.id,
    }

    target_rows = list(
        (
            await test_session.execute(
                select(CustomerPriceListPublicationRuleTarget).where(
                    CustomerPriceListPublicationRuleTarget.rule_id == update_response.json()["id"]
                )
            )
        ).scalars()
    )
    assert {row.target_autopart_id for row in target_rows} == {
        first_target.id,
        second_target.id,
    }


@pytest.mark.asyncio
async def test_publication_candidate_search_includes_catalog_item_without_current_price(
    test_session: AsyncSession,
    created_customers: list[Customer],
    async_client: AsyncClient,
):
    customer = created_customers[0]
    test_session.add(
        User(
            id=1,
            name="Candidate Search Admin",
            email="candidate-search-admin@example.com",
            password_hash="not-used",
            role=UserRole.ADMIN,
            status=UserStatus.ACTIVE,
        )
    )
    brand = Brand(name="CATALOG-ONLY-BRAND")
    test_session.add(brand)
    await test_session.flush()
    catalog_item = AutoPart(
        brand_id=brand.id,
        oem_number="CATALOG-ONLY-OEM",
        name="Catalog item without current offer",
    )
    config = CustomerPriceListConfig(
        customer_id=customer.id,
        name="CATALOG CANDIDATE SEARCH",
        general_markup=1.0,
    )
    test_session.add_all([catalog_item, config])
    await test_session.commit()

    response = await async_client.get(
        f"/customers/{customer.id}/pricelist-configs/{config.id}" "/publication-candidates",
        params={"search": "CATALOG-ONLY-OEM"},
    )

    assert response.status_code == 200, response.text
    assert response.json() == [
        {
            "autopart_id": catalog_item.id,
            "brand": brand.name,
            "oem": catalog_item.oem_number,
            "name": catalog_item.name,
            "quantity": 0,
            "price": None,
            "in_current_price": False,
        }
    ]


@pytest.mark.asyncio
async def test_customer_pricelist_auto_mode_keeps_required_approval_as_draft(
    test_session: AsyncSession,
    created_customers: list[Customer],
    created_providers: list[Provider],
    created_autopart: AutoPart,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
):
    customer = created_customers[0]
    provider = created_providers[0]
    pricelist = PriceList(
        date=date.today(),
        provider_id=provider.id,
        is_active=True,
    )
    test_session.add(pricelist)
    await test_session.flush()
    test_session.add(
        PriceListAutoPartAssociation(
            pricelist_id=pricelist.id,
            autopart_id=created_autopart.id,
            quantity=7,
            price=125.0,
        )
    )
    config = CustomerPriceListConfig(
        customer_id=customer.id,
        name="DRAFT APPROVAL CONFIG",
        general_markup=1.0,
        additional_filters={"REQUIRE_DRAFT_APPROVAL": True},
        emails=["price@example.com"],
    )
    test_session.add(config)
    await test_session.commit()

    async def fail_if_sent(**_kwargs):
        raise AssertionError("draft must not be sent")

    monkeypatch.setattr(process_service, "send_pricelist", fail_if_sent)
    monkeypatch.setattr(
        process_service,
        "CUSTOMER_PRICELIST_ARTIFACT_ROOT",
        tmp_path,
    )

    response = await process_service.process_customer_pricelist(
        customer=customer,
        request=process_service.CustomerPriceListCreate(
            customer_id=customer.id,
            config_id=config.id,
            items=[pricelist.id],
        ),
        session=test_session,
        include_autoparts_response=False,
        delivery_mode="auto",
    )

    generated = await test_session.get(CustomerPriceList, response.id)
    export_rows = int(
        (
            await test_session.execute(
                select(func.count(CustomerPriceListExportRow.id)).where(
                    CustomerPriceListExportRow.customer_pricelist_id == response.id
                )
            )
        ).scalar_one()
    )
    assert response.generation_status == "draft"
    assert generated.sent_at is None
    assert generated.artifact_filename
    assert generated.positions_count == 1
    assert export_rows == 1


@pytest.mark.asyncio
async def test_customer_pricelist_send_now_updates_last_sent_at(
    test_session: AsyncSession,
    async_client: AsyncClient,
    created_customers: list[Customer],
    created_brand: Brand,
    successful_customer_pricelist_delivery,
):
    customer = created_customers[0]

    provider = Provider(
        name="Send Provider",
        email_contact="send@example.com",
        email_incoming_price="send_prices@example.com",
        description="Send provider",
        comment="",
        type_prices="Wholesale",
    )
    test_session.add(provider)
    await test_session.commit()
    await test_session.refresh(provider)

    cfg = ProviderPriceListConfig(
        provider_id=provider.id,
        start_row=1,
        oem_col=0,
        qty_col=1,
        price_col=2,
        name_price="SEND_CFG",
        name_mail="SEND_MAIL",
    )
    test_session.add(cfg)
    await test_session.commit()
    await test_session.refresh(cfg)

    autopart = AutoPartPricelist(
        oem_number="OEM-SEND-001",
        brand=created_brand.name,
        name="Send Part",
    )
    await crud_pricelist.create(
        obj_in=PriceListCreate(
            provider_id=provider.id,
            provider_config_id=cfg.id,
            autoparts=[
                PriceListAutoPartAssociationCreate(autopart=autopart, quantity=5, price=100.0),
            ],
        ),
        session=test_session,
    )

    config = CustomerPriceListConfig(
        customer_id=customer.id,
        name="SEND CONFIG",
        general_markup=1.0,
        own_price_list_markup=1.0,
        third_party_markup=1.0,
        emails=["test@example.com"],
        additional_filters={},
    )
    test_session.add(config)
    await test_session.commit()
    await test_session.refresh(config)

    test_session.add(
        CustomerPriceListSource(
            customer_config_id=config.id,
            provider_config_id=cfg.id,
            enabled=True,
            markup=1.0,
            brand_filters={},
            position_filters={},
            additional_filters={},
        )
    )
    await test_session.commit()

    response = await async_client.post(
        f"/customers/{customer.id}/pricelist-configs/{config.id}/send-now"
    )
    assert response.status_code == 200, response.text

    await test_session.refresh(config)
    assert config.last_sent_at is not None


@pytest.mark.asyncio
async def test_send_pricelist_uses_export_file_name_and_csv(
    test_session: AsyncSession,
    created_customers: list[Customer],
    monkeypatch: pytest.MonkeyPatch,
):
    customer = created_customers[0]
    captured = {}

    def fake_send_email_with_attachment(**kwargs):
        captured.update(kwargs)
        return True

    monkeypatch.setattr(
        process_service,
        "send_email_with_attachment",
        fake_send_email_with_attachment,
    )

    config = CustomerPriceListConfig(
        customer_id=customer.id,
        name="EXPORT CONFIG",
        export_file_name="motor_export",
        export_file_format="csv",
        export_file_extension="txt",
    )
    df_excel = pd.DataFrame(
        [
            {
                "Производитель": "MAZDA",
                "Артикул": "ABC123",
                "Цена": 1000,
                "Количество": 3,
            }
        ]
    )

    await process_service.send_pricelist(
        session=test_session,
        df_excel=df_excel,
        customer=customer,
        config=config,
        to_emails=["price@example.com"],
        subject="Тестовый прайс",
        body="Тело письма",
    )

    assert captured["attachment_filename"] == "motor_export.txt"
    attachment_text = captured["attachment_bytes"].decode("utf-8-sig")
    assert "Производитель,Артикул,Цена,Количество" in attachment_text
    assert "MAZDA,ABC123,1000,3" in attachment_text


@pytest.fixture(autouse=True)
def _no_resend_fallback(monkeypatch: pytest.MonkeyPatch):
    """По умолчанию резервный канал Resend в тестах недоступен."""
    monkeypatch.setattr(
        process_service,
        "send_via_resend_fallback",
        lambda *args, **kwargs: (False, "Resend не настроен"),
    )


@pytest.mark.asyncio
async def test_send_pricelist_uses_resend_fallback_when_main_channel_fails(
    test_session: AsyncSession,
    created_customers: list[Customer],
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setattr(process_service, "send_email_with_attachment", lambda **kw: False)
    via_resend = []

    def fake_fallback(to_email, *args, **kwargs):
        via_resend.append(to_email)
        return True, None

    monkeypatch.setattr(process_service, "send_via_resend_fallback", fake_fallback)
    customer = created_customers[0]
    config = CustomerPriceListConfig(customer_id=customer.id, name="FALLBACK CONFIG")

    await process_service.send_pricelist(
        session=test_session,
        df_excel=None,
        customer=customer,
        config=config,
        to_emails=["a@example.com", "b@example.com"],
        subject="Прайс",
        body="Тело",
        attachment_bytes=b"test",
        attachment_filename="price.xlsx",
    )

    assert via_resend == ["a@example.com", "b@example.com"]


@pytest.mark.asyncio
async def test_send_pricelist_error_names_client_config_and_both_channels(
    test_session: AsyncSession,
    created_customers: list[Customer],
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setattr(process_service, "send_email_with_attachment", lambda **kw: False)
    customer = created_customers[0]
    config = CustomerPriceListConfig(customer_id=customer.id, name="ERR CONFIG")

    with pytest.raises(RuntimeError) as exc_info:
        await process_service.send_pricelist(
            session=test_session,
            df_excel=None,
            customer=customer,
            config=config,
            to_emails=["price@example.com"],
            subject="Прайс",
            body="Тело",
            attachment_bytes=b"test",
            attachment_filename="price.xlsx",
        )

    message = str(exc_info.value)
    assert customer.name in message
    assert "ERR CONFIG" in message
    assert "резервный канал" in message
    assert "Resend не настроен" in message


@pytest.mark.asyncio
async def test_send_pricelist_rejects_unconfirmed_delivery(
    test_session: AsyncSession,
    created_customers: list[Customer],
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setattr(
        process_service,
        "send_email_with_attachment",
        lambda **kwargs: False,
    )
    customer = created_customers[0]
    config = CustomerPriceListConfig(
        customer_id=customer.id,
        name="FAILED DELIVERY CONFIG",
    )

    with pytest.raises(RuntimeError, match="не подтвердил отправку"):
        await process_service.send_pricelist(
            session=test_session,
            df_excel=None,
            customer=customer,
            config=config,
            to_emails=["price@example.com"],
            subject="Тестовый прайс",
            body="Тело письма",
            attachment_bytes=b"test",
            attachment_filename="price.xlsx",
        )


@pytest.mark.asyncio
async def test_send_pricelist_delivers_to_valid_recipients_when_one_is_rejected(
    test_session: AsyncSession,
    created_customers: list[Customer],
    monkeypatch: pytest.MonkeyPatch,
):
    sent_to = []

    def fake_send(**kwargs):
        recipient = kwargs["to_email"]
        if "bad@example.ruv" in recipient:
            return False
        sent_to.append(recipient)
        return True

    notifications = []

    async def fake_notify(session, **kwargs):
        notifications.append(kwargs)
        return []

    monkeypatch.setattr(process_service, "send_email_with_attachment", fake_send)
    monkeypatch.setattr(process_service, "create_admin_notifications", fake_notify)
    customer = created_customers[0]
    config = CustomerPriceListConfig(customer_id=customer.id, name="PARTIAL CONFIG")

    result = await process_service.send_pricelist(
        session=test_session,
        df_excel=None,
        customer=customer,
        config=config,
        to_emails=["good@example.com", "bad@example.ruv"],
        subject="Тестовый прайс",
        body="Тело письма",
        attachment_bytes=b"test",
        attachment_filename="price.xlsx",
    )

    assert result == "sent"
    assert sent_to == ["good@example.com"]
    assert len(notifications) == 1
    assert "bad@example.ruv" in notifications[0]["message"]


@pytest.mark.asyncio
async def test_send_pricelist_fails_when_every_recipient_is_rejected(
    test_session: AsyncSession,
    created_customers: list[Customer],
    monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setattr(
        process_service, "send_email_with_attachment", lambda **kwargs: False
    )
    customer = created_customers[0]
    config = CustomerPriceListConfig(customer_id=customer.id, name="ALL BAD CONFIG")

    with pytest.raises(RuntimeError, match="не подтвердил отправку"):
        await process_service.send_pricelist(
            session=test_session,
            df_excel=None,
            customer=customer,
            config=config,
            to_emails=["a@example.com", "b@example.com"],
            subject="Тестовый прайс",
            body="Тело письма",
            attachment_bytes=b"test",
            attachment_filename="price.xlsx",
        )


@pytest.mark.asyncio
async def test_smtp_customer_pricelist_uses_external_relay(
    test_session: AsyncSession,
    created_customers: list[Customer],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
):
    customer = created_customers[0]
    account = EmailAccount(
        name="Customer price relay",
        email="price-relay@example.com",
        password="secret",
        transport="smtp",
        smtp_host="smtp.example.com",
        smtp_port=465,
        smtp_use_ssl=True,
        smtp_via_relay=True,
        purposes=["prices_out"],
        is_active=True,
    )
    test_session.add(account)
    await test_session.flush()
    config = CustomerPriceListConfig(
        customer_id=customer.id,
        name="RELAY DELIVERY CONFIG",
        outgoing_email_account_id=account.id,
    )
    test_session.add(config)
    await test_session.flush()
    customer_pricelist = CustomerPriceList(
        customer_id=customer.id,
        customer_config_id=config.id,
        date=date.today(),
        generation_status="generated",
    )
    test_session.add(customer_pricelist)
    await test_session.commit()
    await test_session.refresh(config)
    await test_session.refresh(customer_pricelist)
    artifact_path = tmp_path / "exist.xlsx"
    artifact_path.write_bytes(b"test-price")

    monkeypatch.setattr(
        process_service,
        "send_email_with_attachment",
        lambda **kwargs: pytest.fail("SMTP must be handled by the relay"),
    )
    result = await process_service.send_pricelist(
        session=test_session,
        df_excel=None,
        customer=customer,
        config=config,
        to_emails=[
            "first@example.com",
            "second@example.com;FIRST@example.com",
        ],
        subject="Прайс лист",
        body="Тело письма",
        attachment_bytes=b"test-price",
        attachment_filename="exist.xlsx",
        attachment_local_path=str(artifact_path),
        attachment_content_type=(
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        ),
        customer_pricelist_id=customer_pricelist.id,
    )

    outbox_rows = list(
        (
            await test_session.execute(
                select(EmailOutbox)
                .where(
                    EmailOutbox.source_type == "customer_pricelist",
                    EmailOutbox.source_id == customer_pricelist.id,
                )
                .order_by(EmailOutbox.id.asc())
            )
        )
        .scalars()
        .all()
    )
    assert result == "queued"
    assert len(outbox_rows) == 2
    assert [row.to_email for row in outbox_rows] == [
        "first@example.com",
        "second@example.com",
    ]
    assert all(row.status == EMAIL_OUTBOX_STATUS.PENDING for row in outbox_rows)
    assert all(row.from_email == account.email for row in outbox_rows)
    assert all(row.attachments[0]["local_file_path"] == str(artifact_path) for row in outbox_rows)
    await test_session.refresh(config)
    assert config.last_sent_at is None

    await mark_outbox_sent(test_session, outbox_id=outbox_rows[0].id)
    await test_session.refresh(customer_pricelist)
    await test_session.refresh(config)
    assert customer_pricelist.generation_status == "partially_sent"
    assert customer_pricelist.sent_at is None
    assert config.last_sent_at is None

    await mark_outbox_sent(test_session, outbox_id=outbox_rows[1].id)
    await test_session.refresh(customer_pricelist)
    await test_session.refresh(config)
    assert customer_pricelist.generation_status == "sent"
    assert customer_pricelist.sent_at is not None
    assert config.last_sent_at == customer_pricelist.sent_at


@pytest.mark.asyncio
async def test_customer_pricelist_queues_every_recipient_from_every_selected_mailbox(
    test_session: AsyncSession,
    created_customers: list[Customer],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
):
    customer = created_customers[0]
    accounts = [
        EmailAccount(
            name=f"Customer price relay {index}",
            email=f"price-relay-{index}@example.com",
            password="secret",
            transport="smtp",
            smtp_host="smtp.example.com",
            smtp_port=465,
            smtp_use_ssl=True,
            purposes=["prices_out"],
            is_active=True,
        )
        for index in (1, 2)
    ]
    test_session.add_all(accounts)
    await test_session.flush()
    config = CustomerPriceListConfig(
        customer_id=customer.id,
        name="MULTIPLE RELAY DELIVERY CONFIG",
        outgoing_email_account_id=accounts[0].id,
        outgoing_email_account_ids=[accounts[0].id, accounts[1].id],
    )
    test_session.add(config)
    await test_session.flush()
    customer_pricelist = CustomerPriceList(
        customer_id=customer.id,
        customer_config_id=config.id,
        date=date.today(),
        generation_status="generated",
    )
    test_session.add(customer_pricelist)
    await test_session.commit()
    artifact_path = tmp_path / "multi-sender.xlsx"
    artifact_path.write_bytes(b"test-price")

    monkeypatch.setattr(
        process_service,
        "send_email_with_attachment",
        lambda **kwargs: pytest.fail("SMTP must be handled by the relay"),
    )
    result = await process_service.send_pricelist(
        session=test_session,
        df_excel=None,
        customer=customer,
        config=config,
        to_emails=["first@example.com", "second@example.com"],
        subject="Прайс лист",
        body="Тело письма",
        attachment_bytes=b"test-price",
        attachment_filename="multi-sender.xlsx",
        attachment_local_path=str(artifact_path),
        attachment_content_type=(
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        ),
        customer_pricelist_id=customer_pricelist.id,
    )

    outbox_rows = list(
        (
            await test_session.scalars(
                select(EmailOutbox)
                .where(
                    EmailOutbox.source_type == "customer_pricelist",
                    EmailOutbox.source_id == customer_pricelist.id,
                )
                .order_by(EmailOutbox.id.asc())
            )
        ).all()
    )
    assert result == "queued"
    assert [(row.from_email, row.to_email) for row in outbox_rows] == [
        (accounts[0].email, "first@example.com"),
        (accounts[0].email, "second@example.com"),
        (accounts[1].email, "first@example.com"),
        (accounts[1].email, "second@example.com"),
    ]

    for row in outbox_rows[:-1]:
        await mark_outbox_sent(test_session, outbox_id=row.id)
    await test_session.refresh(customer_pricelist)
    await test_session.refresh(config)
    assert customer_pricelist.generation_status == "partially_sent"
    assert config.last_sent_at is None

    await mark_outbox_sent(test_session, outbox_id=outbox_rows[-1].id)
    await test_session.refresh(customer_pricelist)
    await test_session.refresh(config)
    assert customer_pricelist.generation_status == "sent"
    assert customer_pricelist.sent_at is not None
    assert config.last_sent_at == customer_pricelist.sent_at


@pytest.mark.asyncio
async def test_customer_pricelist_relay_cancels_superseded_unclaimed_messages(
    test_session: AsyncSession,
    created_customers: list[Customer],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
):
    customer = created_customers[0]
    account = EmailAccount(
        name="Customer price relay",
        email="price-relay@example.com",
        password="secret",
        transport="smtp",
        smtp_host="smtp.example.com",
        smtp_port=465,
        smtp_use_ssl=True,
        purposes=["prices_out"],
        is_active=True,
    )
    test_session.add(account)
    await test_session.flush()
    config = CustomerPriceListConfig(
        customer_id=customer.id,
        name="RELAY SUPERSEDE CONFIG",
        outgoing_email_account_id=account.id,
    )
    test_session.add(config)
    await test_session.flush()
    old_pricelist = CustomerPriceList(
        customer_id=customer.id,
        customer_config_id=config.id,
        date=date.today(),
        generation_status="queued",
    )
    current_pricelist = CustomerPriceList(
        customer_id=customer.id,
        customer_config_id=config.id,
        date=date.today(),
        generation_status="generated",
    )
    test_session.add_all([old_pricelist, current_pricelist])
    await test_session.flush()
    old_outbox = EmailOutbox(
        status=EMAIL_OUTBOX_STATUS.PENDING,
        from_email=account.email,
        to_email="old@example.com",
        source_type="customer_pricelist",
        source_id=old_pricelist.id,
    )
    test_session.add(old_outbox)
    await test_session.commit()
    artifact_path = tmp_path / "latest.xlsx"
    artifact_path.write_bytes(b"latest-price")

    monkeypatch.setattr(
        process_service,
        "send_email_with_attachment",
        lambda **kwargs: pytest.fail("SMTP must be handled by the relay"),
    )
    result = await process_service.send_pricelist(
        session=test_session,
        df_excel=None,
        customer=customer,
        config=config,
        to_emails=["latest@example.com"],
        subject="Latest price",
        body="Body",
        attachment_bytes=b"latest-price",
        attachment_filename="latest.xlsx",
        attachment_local_path=str(artifact_path),
        attachment_content_type=(
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        ),
        customer_pricelist_id=current_pricelist.id,
    )

    await test_session.refresh(old_outbox)
    await test_session.refresh(old_pricelist)
    current_rows = list(
        (
            await test_session.scalars(
                select(EmailOutbox).where(
                    EmailOutbox.source_type == "customer_pricelist",
                    EmailOutbox.source_id == current_pricelist.id,
                )
            )
        ).all()
    )
    assert result == "queued"
    assert old_outbox.status == EMAIL_OUTBOX_STATUS.CANCELLED
    assert old_pricelist.generation_status == "superseded"
    assert old_pricelist.decision_reason == (
        "Автоматически заменён более новым прайс-листом"
    )
    assert old_pricelist.send_error is None
    assert len(current_rows) == 1
    assert current_rows[0].status == EMAIL_OUTBOX_STATUS.PENDING


@pytest.mark.asyncio
async def test_customer_pricelist_tracks_direct_and_relay_delivery_separately(
    test_session: AsyncSession,
    created_customers: list[Customer],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
):
    customer = created_customers[0]
    direct_account = EmailAccount(
        name="Customer price direct",
        email="price-direct@example.com",
        password="not-used-by-resend",
        transport="resend_api",
        resend_api_key="re_test",
        purposes=["prices_out"],
        is_active=True,
    )
    relay_account = EmailAccount(
        name="Customer price relay",
        email="price-relay@example.com",
        password="secret",
        transport="smtp",
        smtp_host="smtp.example.com",
        smtp_port=465,
        smtp_use_ssl=True,
        purposes=["prices_out"],
        is_active=True,
    )
    selectel_account = EmailAccount(
        name="Customer price Selectel direct",
        email="price-selectel@dragonzap.online",
        password="secret",
        transport="smtp",
        smtp_host="smtp.mail.selcloud.ru",
        smtp_port=1127,
        smtp_use_ssl=True,
        smtp_username="selectel-login",
        smtp_via_relay=False,
        purposes=["prices_out"],
        is_active=True,
    )
    test_session.add_all([direct_account, relay_account, selectel_account])
    await test_session.flush()
    config = CustomerPriceListConfig(
        customer_id=customer.id,
        name="DIRECT AND RELAY CONFIG",
        outgoing_email_account_id=direct_account.id,
        outgoing_email_account_ids=[
            direct_account.id,
            selectel_account.id,
            relay_account.id,
        ],
    )
    test_session.add(config)
    await test_session.flush()
    customer_pricelist = CustomerPriceList(
        customer_id=customer.id,
        customer_config_id=config.id,
        date=date.today(),
        generation_status="generated",
    )
    test_session.add(customer_pricelist)
    await test_session.commit()
    artifact_path = tmp_path / "direct-and-relay.xlsx"
    artifact_path.write_bytes(b"test-price")
    monkeypatch.setattr(
        process_service,
        "send_email_with_attachment",
        lambda **kwargs: True,
    )

    result = await process_service.send_pricelist(
        session=test_session,
        df_excel=None,
        customer=customer,
        config=config,
        to_emails=["client@example.com"],
        subject="Прайс лист",
        body="Тело письма",
        attachment_bytes=b"test-price",
        attachment_filename="direct-and-relay.xlsx",
        attachment_local_path=str(artifact_path),
        attachment_content_type=(
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        ),
        customer_pricelist_id=customer_pricelist.id,
    )

    assert result == "partially_sent"
    await test_session.refresh(customer_pricelist)
    channels = customer_pricelist.generation_summary["delivery"]["channels"]
    assert {(item["kind"], item["status"]) for item in channels} == {
        ("direct", "sent"),
        ("relay", "queued"),
    }
    assert sum(
        item["kind"] == "direct" and item["status"] == "sent"
        for item in channels
    ) == 2
    outbox = (
        await test_session.scalars(
            select(EmailOutbox).where(
                EmailOutbox.source_type == "customer_pricelist",
                EmailOutbox.source_id == customer_pricelist.id,
            )
        )
    ).one()

    await mark_outbox_sent(test_session, outbox_id=outbox.id)
    await test_session.refresh(customer_pricelist)
    assert customer_pricelist.generation_status == "sent"
    assert customer_pricelist.sent_at is not None


@pytest.mark.asyncio
async def test_customer_pricelist_relay_terminal_error_updates_draft(
    test_session: AsyncSession,
    created_customers: list[Customer],
):
    customer_pricelist = CustomerPriceList(
        customer_id=created_customers[0].id,
        date=date.today(),
        generation_status="queued",
    )
    test_session.add(customer_pricelist)
    await test_session.flush()
    outbox = EmailOutbox(
        status=EMAIL_OUTBOX_STATUS.PENDING,
        from_email="price@example.com",
        to_email="recipient@example.com",
        source_type="customer_pricelist",
        source_id=customer_pricelist.id,
    )
    test_session.add(outbox)
    await test_session.commit()

    await mark_outbox_error(
        test_session,
        outbox_id=outbox.id,
        error="SMTP unavailable",
        retry=False,
    )
    await test_session.refresh(customer_pricelist)
    assert customer_pricelist.generation_status == "send_failed"
    assert customer_pricelist.send_error == "recipient@example.com: SMTP unavailable"


@pytest.mark.asyncio
async def test_get_customer_pricelists(
    test_session: AsyncSession,
    created_brand: Brand,
    created_autopart: AutoPart,
    created_providers: list[Provider],
    created_customers: list[Customer],
    async_client: AsyncClient,
):

    customer = created_customers[0]

    customer_pricelist = CustomerPriceList(
        customer_id=customer.id, date=date.today(), is_active=True
    )
    test_session.add(customer_pricelist)
    await test_session.flush()

    association = CustomerPriceListAutoPartAssociation(
        customerpricelist_id=customer_pricelist.id,
        autopart_id=created_autopart.id,
        quantity=5,
        price=Decimal("110.00"),
    )
    test_session.add(association)
    await test_session.commit()

    response = await async_client.get(f"/customers/{customer.id}/pricelists/")

    assert response.status_code == 200, f"Unexpected status code: {response.status_code}"

    response_data = response.json()
    assert isinstance(response_data, list)
    assert len(response_data) >= 1

    found = False
    for pricelist in response_data:
        if pricelist["id"] == customer_pricelist.id:
            found = True
            assert pricelist["customer_id"] == customer.id
            assert pricelist["date"] == str(customer_pricelist.date)
            assert "items" in pricelist
            assert len(pricelist["items"]) == 1
            item = pricelist["items"][0]
            assert item["quantity"] == 5
            assert item["price"] == 110.00
            assert "autopart" in item
            autopart = item["autopart"]
            assert autopart["id"] == created_autopart.id
            assert autopart["brand_id"] == created_autopart.brand_id
            break
    assert found, "CustomerPricelist not found in response"


@pytest.mark.asyncio
async def test_delete_customer_pricelist(
    test_session: AsyncSession,
    async_client: AsyncClient,
    created_brand: Brand,
    created_autopart: AutoPart,
    created_providers: list[Provider],
    created_customers: list[Customer],
):
    customer = created_customers[0]

    customer_pricelist = CustomerPriceList(
        customer_id=customer.id, date=date.today(), is_active=True
    )
    test_session.add(customer_pricelist)
    await test_session.flush()

    association = CustomerPriceListAutoPartAssociation(
        customerpricelist_id=customer_pricelist.id,
        autopart_id=created_autopart.id,
        quantity=5,
        price=Decimal("110.00"),
    )
    test_session.add(association)
    await test_session.commit()

    response = await async_client.delete(
        f"/customers/{customer.id}/pricelists/{customer_pricelist.id}"
    )

    assert response.status_code == 200, f"Unexpected status code: {response.status_code}"

    response_data = response.json()
    expected_detail = f"Deleted {customer_pricelist.id} " f"pricelist for customer {customer.id}"
    assert response_data["detail"] == expected_detail

    deleted_pricelist = await crud_customer_pricelist.get_by_id(
        session=test_session,
        customer_id=customer.id,
        pricelist_id=customer_pricelist.id,
    )
    assert deleted_pricelist is None


@pytest.mark.asyncio
async def test_publication_rule_price_modes_via_api(
    test_session: AsyncSession,
    created_customers: list[Customer],
    async_client: AsyncClient,
):
    customer, other_customer = created_customers[0], created_customers[1]
    test_session.add(
        User(
            id=1,
            name="Test Admin",
            email="price-mode-admin@example.com",
            password_hash="not-used",
            role=UserRole.ADMIN,
            status=UserStatus.ACTIVE,
        )
    )
    brand = Brand(name="PRICE-MODE-BRAND")
    provider = Provider(
        name="PriceModeProvider",
        email_contact="pm@example.com",
        email_incoming_price="pm-in@example.com",
        type_prices="Wholesale",
    )
    test_session.add_all([brand, provider])
    await test_session.flush()
    source_part = AutoPart(brand_id=brand.id, oem_number="PM-SOURCE", name="Source")
    target_part = AutoPart(brand_id=brand.id, oem_number="PM-TARGET", name="Target")
    provider_config = ProviderPriceListConfig(
        provider_id=provider.id,
        start_row=1,
        oem_col=0,
        qty_col=1,
        price_col=2,
        name_price="PM_SOURCE",
        name_mail="PM_SOURCE",
    )
    config = CustomerPriceListConfig(customer_id=customer.id, name="PM", general_markup=1.0)
    other_config = CustomerPriceListConfig(
        customer_id=other_customer.id, name="PM other", general_markup=1.0
    )
    test_session.add_all([source_part, target_part, provider_config, config, other_config])
    await test_session.flush()
    own_source = CustomerPriceListSource(
        customer_config_id=config.id, provider_config_id=provider_config.id, enabled=True
    )
    foreign_source = CustomerPriceListSource(
        customer_config_id=other_config.id, provider_config_id=provider_config.id, enabled=True
    )
    test_session.add_all([own_source, foreign_source])
    test_session.add(
        AutoPartCross(
            source_autopart_id=source_part.id,
            cross_brand_id=brand.id,
            cross_oem_number=target_part.oem_number,
            cross_autopart_id=target_part.id,
            is_bidirectional=True,
        )
    )
    await test_session.commit()

    endpoint = f"/customers/{customer.id}/pricelist-configs/{config.id}/publication-rules"
    base = {
        "source_autopart_id": source_part.id,
        "target_autopart_ids": [target_part.id],
        "mode": "only_cross",
    }

    legacy = await async_client.post(endpoint, json={**base, "fixed_price": 150})
    assert legacy.status_code == 200, legacy.text
    assert legacy.json()["price_mode"] == "fixed"
    assert legacy.json()["fixed_price"] == 150

    percent = await async_client.post(
        endpoint,
        json={
            **base,
            "price_mode": "percent",
            "price_percent": 92.5,
            "price_source_id": own_source.id,
        },
    )
    assert percent.status_code == 200, percent.text
    body = percent.json()
    assert body["price_mode"] == "percent"
    assert body["price_percent"] == 92.5
    assert body["fixed_price"] is None
    assert body["price_source_id"] == own_source.id
    assert "PriceModeProvider" in body["price_source_name"]

    foreign = await async_client.post(
        endpoint,
        json={
            **base,
            "price_mode": "percent",
            "price_percent": 90,
            "price_source_id": foreign_source.id,
        },
    )
    assert foreign.status_code == 400, foreign.text

    missing_percent = await async_client.post(endpoint, json={**base, "price_mode": "percent"})
    assert missing_percent.status_code == 422

    reset = await async_client.post(
        endpoint, json={**base, "price_mode": "default", "price_percent": 80}
    )
    assert reset.status_code == 200, reset.text
    assert reset.json()["price_mode"] == "default"
    assert reset.json()["price_percent"] is None
    assert reset.json()["price_source_id"] is None


async def _seed_price_rule_config(test_session, customer):
    test_session.add(
        User(
            id=1,
            name="Bulk Admin",
            email="bulk-rule-admin@example.com",
            password_hash="not-used",
            role=UserRole.ADMIN,
            status=UserStatus.ACTIVE,
        )
    )
    brand = Brand(name="BULK-BRAND")
    provider = Provider(
        name="BulkProvider",
        email_contact="bulk@example.com",
        email_incoming_price="bulk-in@example.com",
        type_prices="Wholesale",
    )
    test_session.add_all([brand, provider])
    await test_session.flush()
    parts = [
        AutoPart(brand_id=brand.id, oem_number=f"BULK{index}", name=f"Bulk {index}")
        for index in range(3)
    ]
    provider_config = ProviderPriceListConfig(
        provider_id=provider.id,
        start_row=1,
        oem_col=0,
        qty_col=1,
        price_col=2,
        name_price="BULK_PRICE",
        name_mail="BULK_PRICE",
    )
    config = CustomerPriceListConfig(customer_id=customer.id, name="BULK", general_markup=1.0)
    test_session.add_all([*parts, provider_config, config])
    await test_session.flush()
    source = CustomerPriceListSource(
        customer_config_id=config.id,
        provider_config_id=provider_config.id,
        enabled=True,
        markup=1.1,
    )
    pricelist = PriceList(
        date=date.today(),
        provider_id=provider.id,
        provider_config_id=provider_config.id,
        is_active=True,
    )
    test_session.add_all([source, pricelist])
    await test_session.flush()
    test_session.add_all(
        PriceListAutoPartAssociation(
            pricelist_id=pricelist.id, autopart_id=part.id, quantity=5, price=1000
        )
        for part in parts[:2]
    )
    await test_session.commit()
    return brand, parts, config, source


@pytest.mark.asyncio
async def test_publication_rule_preview_bulk_and_import(
    test_session: AsyncSession,
    created_customers: list[Customer],
    async_client: AsyncClient,
):
    import pandas as pd

    customer = created_customers[0]
    brand, parts, config, source = await _seed_price_rule_config(test_session, customer)
    base = f"/customers/{customer.id}/pricelist-configs/{config.id}/publication-rules"

    preview = await async_client.post(
        f"{base}/preview",
        json={
            "source_autopart_id": parts[0].id,
            "price_mode": "percent",
            "price_percent": 95,
            "price_rounding_step": 10,
            "price_source_id": source.id,
        },
    )
    assert preview.status_code == 200, preview.text
    body = preview.json()
    assert body["current_price"] == 1100  # 1000 с наценкой источника 1.1
    assert body["result_price"] == 1050  # 1045 вверх до шага 10
    missing = await async_client.post(
        f"{base}/preview",
        json={"source_autopart_id": parts[2].id, "price_mode": "fixed", "fixed_price": 10},
    )
    assert missing.json()["current_price"] is None

    bulk = await async_client.post(
        f"{base}/bulk",
        json={
            "mode": "price_only",
            "price_mode": "percent",
            "price_percent": 90,
            "brand_id": brand.id,
            "valid_to": "2099-01-01",
        },
    )
    assert bulk.status_code == 200, bulk.text
    assert bulk.json()["created"] == 2  # только позиции бренда, которые есть в прайсах
    listed = (await async_client.get(base)).json()
    assert {row["mode"] for row in listed} == {"price_only"}
    assert all(row["price_percent"] == 90 and row["valid_to"] == "2099-01-01" for row in listed)

    again = await async_client.post(
        f"{base}/bulk",
        json={"mode": "hide", "autopart_ids": [parts[0].id]},
    )
    assert again.json() == {"created": 0, "updated": 1, "skipped": 0, "errors": []}

    foreign = await async_client.post(
        f"{base}/bulk",
        json={
            "mode": "price_only",
            "price_mode": "percent",
            "price_percent": 90,
            "price_source_id": 999999,
            "autopart_ids": [parts[0].id],
        },
    )
    assert foreign.status_code == 400
    no_price = await async_client.post(
        f"{base}/bulk", json={"mode": "price_only", "price_mode": "default", "brand_id": brand.id}
    )
    assert no_price.status_code == 422

    frame = pd.DataFrame(
        [
            [brand.name, "BULK2", "цена", "фиксированная", "1 250,5", "", "", "", ""],
            [brand.name, "bulk0", "скрыть", "", "", "", "", "01.12.2026", "31.12.2026"],
            ["НЕТ-БРЕНДА", "X1", "цена", "процент", 90, "", "", "", ""],
            [brand.name, "BULK1", "цена", "процент", 9000, "", "", "", ""],
            [brand.name, "BULK1", "удалить", "", "", "", "", "", ""],
        ],
        columns=[
            "Бренд", "Артикул", "Действие", "Тип цены", "Значение", "Прайс",
            "Округление", "Действует с", "Действует по",
        ],
    )
    buffer = io.BytesIO()
    frame.to_excel(buffer, index=False)
    imported = await async_client.post(
        f"{base}/import",
        files={"file": ("rules.xlsx", buffer.getvalue(), "application/octet-stream")},
    )
    assert imported.status_code == 200, imported.text
    report = imported.json()
    assert report["created"] == 1 and report["updated"] == 1
    assert [item["row"] for item in report["errors"]] == [4, 5, 6]
    assert "не найден" in report["errors"][0]["message"]

    bad = await async_client.post(
        f"{base}/import", files={"file": ("rules.xlsx", b"not excel", "application/octet-stream")}
    )
    assert bad.status_code == 400

    template = await async_client.get(f"{base}/import-template")
    assert template.status_code == 200
    assert template.content[:2] == b"PK"

    listed_ids = [row["id"] for row in (await async_client.get(base)).json()]
    deleted = await async_client.post(
        f"{base}/bulk-delete", json={"rule_ids": [*listed_ids[:2], 999999]}
    )
    assert deleted.status_code == 200, deleted.text
    assert deleted.json() == {"deleted": 2}  # несуществующий id игнорируется
    left = [row["id"] for row in (await async_client.get(base)).json()]
    assert left == listed_ids[2:]
    empty_delete = await async_client.post(f"{base}/bulk-delete", json={"rule_ids": []})
    assert empty_delete.status_code == 422

    invalid_dates = await async_client.post(
        base,
        json={
            "source_autopart_id": parts[0].id,
            "mode": "price_only",
            "price_mode": "fixed",
            "fixed_price": 10,
            "valid_from": "2026-12-31",
            "valid_to": "2026-12-01",
        },
    )
    assert invalid_dates.status_code == 422

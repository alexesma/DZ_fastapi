from decimal import Decimal
from types import SimpleNamespace

import pytest
from sqlalchemy import select

from dz_fastapi.models.autopart import AutoPart, Photo
from dz_fastapi.models.partner import (
    CUSTOMER_ORDER_ITEM_STATUS,
    CUSTOMER_ORDER_STATUS,
    Client,
    Customer,
    CustomerExternalReference,
    CustomerOrder,
    CustomerOrderConfig,
    CustomerOrderItem,
    CustomerPriceListConfig,
    Order,
    OrderItem,
    PartsSoftOrderSnapshot,
    Provider,
    ProviderExternalReference,
)
from dz_fastapi.models.user import User, UserRole, UserStatus
from dz_fastapi.services import partssoft_order_reconciliation as service
from dz_fastapi.services.partssoft_order_reconciliation import (
    _candidate_score,
    _is_order_tracking_token,
    _remote_customer,
    _remote_order_number,
    local_order_fingerprint,
    remote_order_fingerprint,
)


def test_tracking_token_recognizes_regular_and_partssoft_auto_order_ids():
    assert _is_order_tracking_token("4eaf6aa8-6f80-44cc-8ac3-cb4e2c8ff3ca")
    assert _is_order_tracking_token("ps-123-456")
    assert not _is_order_tracking_token("обычный комментарий")


def test_remote_customer_uses_embedded_legal_details():
    customer = _remote_customer(
        {
            "customer_id": 7,
            "customer": {
                "id": 7,
                "compile_name": "Контакт",
                "email": "person@example.com",
                "email_org": "office@example.com",
                "essential": {
                    "company_name": "ООО Тест",
                    "inn": "77-01-23",
                    "kpp": "770101001",
                },
            },
        }
    )
    assert customer["external_id"] == 7
    assert customer["name"] == "ООО Тест"
    assert customer["email"] == "office@example.com"
    assert customer["inn"] == "770123"
    assert customer["kpp"] == "770101001"


def test_remote_order_number_uses_client_number_first():
    assert (
        _remote_order_number(
            {
                "id": 10,
                "order_id": 11,
                "id_1c": "1C-1",
                "load_order_client_number": "CLIENT-1",
            }
        )
        == "CLIENT-1"
    )


@pytest.mark.asyncio
async def test_resolve_customer_does_not_reuse_email_owned_by_another_client(
    test_session,
):
    existing = Client(name="Системный клиент", email_contact="admin@dragonzap.ru")
    test_session.add(existing)
    await test_session.commit()

    customer, result = await service._resolve_sync_customer(
        test_session,
        {
            "customer_id": 924,
            "customer": {
                "id": 924,
                "compile_name": "Розничный покупатель",
                "email": "admin@dragonzap.ru",
            },
        },
    )
    await test_session.commit()

    assert result == "created"
    assert customer.id != existing.id
    assert customer.email_contact is None
    reference = await test_session.scalar(
        select(CustomerExternalReference).where(
            CustomerExternalReference.external_customer_id == 924
        )
    )
    assert reference.customer_id == customer.id


def test_order_fingerprints_normalize_and_sort_rows():
    remote = {
        "order_items": [
            {"oem": " B-2 ", "make_name": "Brand", "qnt": 1, "cost": 20},
            {"oem": "a-1", "make_name": "BRAND", "qnt": 2, "cost": "10.0"},
        ]
    }
    local = SimpleNamespace(
        items=[
            SimpleNamespace(oem="A-1", brand="brand", requested_qty=2, requested_price=10),
            SimpleNamespace(oem="b-2", brand="BRAND", requested_qty=1, requested_price="20.00"),
        ]
    )
    assert remote_order_fingerprint(remote) == local_order_fingerprint(local)


def test_candidate_score_uses_inn_kpp_and_company_name():
    customer = SimpleNamespace(
        id=10,
        name="РМС Черноземье",
        inn="3662217593",
        kpp="366201001",
        email_contact=None,
    )
    score, basis = _candidate_score(
        customer,
        name="ООО «РМС ЧЕРНОЗЕМЬЕ»",
        inn="3662217593",
        kpp="366201001",
        email="",
    )
    assert score == 160
    assert basis == ["ИНН", "КПП", "название"]


@pytest.mark.asyncio
async def test_customer_candidate_search_always_includes_current_link(test_session):
    current = Customer(name="Технический дубль без совпадающих реквизитов")
    matching = Customer(name="ООО Ромашка", inn="7712345678")
    test_session.add_all([current, matching])
    await test_session.flush()

    result = await service.search_local_customer_candidates(
        test_session,
        name="Ромашка",
        inn="7712345678",
        current_customer_id=current.id,
    )

    assert result[0]["id"] == current.id
    assert "текущая связь" in result[0]["match_basis"]
    assert any(row["id"] == matching.id and "ИНН" in row["match_basis"] for row in result)


@pytest.mark.asyncio
async def test_link_partssoft_customer_fills_all_empty_details(
    test_session,
    created_customers,
    monkeypatch,
):
    customer = created_customers[0]
    customer.email_contact = None
    customer.inn = None
    customer.kpp = None
    customer.legal_address = None
    customer.postal_address = None
    customer.credit_limit = None
    customer.payment_terms_days = 0
    await test_session.commit()

    async def fake_fetch_customer(_external_customer_id):
        return {
            "id": 501,
            "compile_name": "ООО Партнёр",
            "email_org": "partner@example.com",
            "ur_type": 0,
            "discount_type_id": 12,
            "region_id": 28,
            "user_id": 4,
            "send_sms": True,
            "send_email": True,
            "nds": 20,
            "credit_limit": "150000.00",
            "pay_delay": 14,
            "essential": {
                "company_name": "ООО Партнёр",
                "company_type": "ООО",
                "inn": "7701234567",
                "kpp": "770101001",
                "bik": "044525225",
                "bank": "ПАО Банк",
                "city": "Москва",
                "loro_account": "40702810000000000001",
                "korr_schet": "30101810400000000225",
            },
            "contact": {"phone": "+74950000000", "cell_phone": "+79990000000"},
            "official_address": {"city": "Москва", "street": "Тверская", "house": "1"},
            "delivery_address": {"city": "Москва", "street": "Складская", "house": "2"},
        }

    monkeypatch.setattr(service, "_fetch_customer", fake_fetch_customer)
    result = await service.link_partssoft_customer(
        test_session,
        external_customer_id=501,
        local_customer_id=customer.id,
    )

    await test_session.refresh(customer)
    reference = await test_session.get(
        CustomerExternalReference,
        result["reference_id"],
    )
    assert customer.inn == "7701234567"
    assert customer.legal_name == "ООО Партнёр"
    assert customer.kpp == "770101001"
    assert customer.email_contact == "partner@example.com"
    assert customer.company_type == "ООО"
    assert customer.phone == "+74950000000"
    assert customer.additional_phone == "+79990000000"
    assert customer.legal_address == "Москва, Тверская, 1"
    assert customer.postal_address == "Москва, Складская, 2"
    assert customer.credit_limit == Decimal("150000.00")
    assert customer.payment_terms_days == 14
    assert customer.vat_rate == Decimal("20.000")
    assert customer.bank_bik == "044525225"
    assert customer.bank_name == "ПАО Банк"
    assert customer.bank_city == "Москва"
    assert customer.bank_account == "40702810000000000001"
    assert customer.correspondent_account == "30101810400000000225"
    assert customer.registration_source == "dragonzap.ru"
    assert reference.external_classification == {
        "ur_type": 0,
        "discount_type_id": 12,
        "region_id": 28,
        "user_id": 4,
        "send_sms": True,
        "send_email": True,
    }
    assert reference.is_verified is True
    assert reference.match_basis == "manual"
    assert reference.external_payload["id"] == 501
    assert reference.last_synced_at is not None


@pytest.mark.asyncio
async def test_automatic_legal_customer_match_requires_confirmation(
    test_session,
    created_customers,
    monkeypatch,
):
    customer = created_customers[0]
    customer.inn = "77-01-234-567"
    customer.kpp = "770 101 001"
    await test_session.commit()

    resolved, result = await service._resolve_sync_customer(
        test_session,
        {
            "customer_id": 777,
            "customer": {
                "id": 777,
                "login_or_email": "wholesale-777",
                "essential": {
                    "company_name": "ООО Партнёр",
                    "inn": "7701234567",
                    "kpp": "770101001",
                },
            },
        },
    )
    await test_session.commit()
    reference = await test_session.scalar(
        select(CustomerExternalReference).where(
            CustomerExternalReference.external_customer_id == 777
        )
    )

    assert resolved.id == customer.id
    assert result == "created"
    assert reference.customer_id == customer.id
    assert reference.is_verified is False
    assert reference.match_basis == "automatic_match"
    assert reference.external_payload["id"] == 777

    resolved_again, repeated_result = await service._resolve_sync_customer(
        test_session,
        {
            "customer_id": 777,
            "customer": {
                "id": 777,
                "login_or_email": "wholesale-777",
                "essential": {
                    "company_name": "ООО Партнёр",
                    "inn": "7701234567",
                    "kpp": "770101001",
                },
            },
        },
    )
    assert resolved_again.id == customer.id
    assert repeated_result == "linked"
    assert len((await test_session.scalars(select(Customer))).all()) == len(created_customers)

    async def fake_fetch_customer(_external_customer_id):
        return {
            "id": 777,
            "login_or_email": "wholesale-777",
            "essential": {
                "company_name": "ООО Партнёр",
                "inn": "7701234567",
                "kpp": "770101001",
            },
        }

    monkeypatch.setattr(service, "_fetch_customer", fake_fetch_customer)
    corrected_customer = created_customers[1]
    await service.link_partssoft_customer(
        test_session,
        external_customer_id=777,
        local_customer_id=corrected_customer.id,
    )
    await test_session.refresh(reference)

    assert reference.customer_id == corrected_customer.id
    assert reference.is_verified is True
    assert reference.match_basis == "manual"


@pytest.mark.asyncio
async def test_sync_imports_retail_order_once_and_preserves_offer_origin(
    test_session,
    monkeypatch,
):
    remote_order = {
        "id": 9001,
        "created_at": "2026-09-09T10:15:00+03:00",
        "load_order_client_number": "WEB-9001",
        "customer_id": 701,
        "customer": {
            "id": 701,
            "login_or_email": "retail-login-701",
            "compile_name": "Иван Иванов",
            "email": "retail-701@example.com",
            "region_id": 77,
        },
        "order_items": [
            {
                "id": 8001,
                "oem": "ABC-123",
                "make_name": "HAVAL",
                "detail_name": "Фильтр",
                "qnt": 2,
                "cost": "1500.50",
                "offer_id": 4401,
                "supplier_id": 55,
                "warehouse_id": 66,
                "hash_key": "offer-hash",
                "system_hash": "system-hash",
            }
        ],
    }

    async def fake_fetch_orders(_days, *, region_id=None):
        assert region_id is None
        created = service._parse_datetime(remote_order["created_at"])
        return created, created, [remote_order]

    monkeypatch.setattr(service, "_fetch_orders", fake_fetch_orders)
    monkeypatch.setattr(service, "PARTSSOFT_API_AUTO_ORDER_ENABLED", False)

    first = await service.sync_partssoft_orders(test_session)
    second = await service.sync_partssoft_orders(test_session)

    assert first["counts"] == {"auto_processed": 1, "imported": 1}
    assert second["counts"] == {"already_imported": 1}
    order = await test_session.get(CustomerOrder, first["imported_order_ids"][0])
    await test_session.refresh(order, attribute_names=["items", "customer"])
    assert order.external_source == "PARTS_SOFT"
    assert order.external_order_id == "9001"
    assert order.import_origin == "partssoft_recovery"
    assert order.status == CUSTOMER_ORDER_STATUS.PROCESSED
    assert order.source_subject == "Восстановлен из Parts-Soft"
    assert order.customer.name == "retail-login-701"
    reference = await test_session.scalar(
        select(CustomerExternalReference).where(
            CustomerExternalReference.external_customer_id == 701
        )
    )
    assert reference.is_verified is True
    assert reference.match_basis == "created_from_partssoft"
    assert len(order.items) == 1
    item = order.items[0]
    assert item.external_offer_id == "4401"
    assert item.external_provider_id == "55"
    assert item.external_warehouse_id == "66"
    assert item.source_resolution_status == "partssoft_processed"
    assert item.source_payload["hash_key"] == "offer-hash"


@pytest.mark.asyncio
async def test_sync_links_partssoft_identity_to_existing_email_order(
    test_session,
    created_customers,
    monkeypatch,
):
    customer = created_customers[0]
    local_order = CustomerOrder(
        customer_id=customer.id,
        status=CUSTOMER_ORDER_STATUS.PROCESSED,
        order_number="WEB-9003",
        order_date=service._parse_datetime("2026-09-09T10:15:00+03:00").date(),
        source_email="orders@example.com",
        file_hash="d" * 64,
    )
    test_session.add(local_order)
    await test_session.flush()
    test_session.add(
        CustomerOrderItem(
            order_id=local_order.id,
            row_index=1,
            oem="ABC-123",
            brand="HAVAL",
            requested_qty=2,
            requested_price=Decimal("1500.50"),
        )
    )
    await test_session.commit()

    remote_order = {
        "id": 9003,
        "created_at": "2026-09-09T10:15:00+03:00",
        "load_order_client_number": "WEB-9003",
        "customer_id": 703,
        "customer": {"id": 703, "compile_name": "Клиент"},
        "order_items": [
            {
                "id": 8003,
                "oem": "ABC-123",
                "make_name": "HAVAL",
                "qnt": 2,
                "cost": "1500.50",
            }
        ],
    }

    async def fake_fetch_orders(_days, *, region_id=None):
        created = service._parse_datetime(remote_order["created_at"])
        return created, created, [remote_order]

    async def fake_resolve_customer(_session, _remote_order):
        return customer, "linked"

    monkeypatch.setattr(service, "_fetch_orders", fake_fetch_orders)
    monkeypatch.setattr(service, "_resolve_sync_customer", fake_resolve_customer)
    monkeypatch.setattr(service, "PARTSSOFT_API_AUTO_ORDER_ENABLED", False)

    result = await service.sync_partssoft_orders(test_session)

    assert result["counts"] == {"linked_existing_order": 1}
    orders = (
        await test_session.scalars(
            select(CustomerOrder).where(CustomerOrder.customer_id == customer.id)
        )
    ).all()
    assert len(orders) == 1
    assert orders[0].id == local_order.id
    assert orders[0].external_source == "PARTS_SOFT"
    assert orders[0].external_order_id == "9003"
    assert orders[0].file_hash == "d" * 64


@pytest.mark.asyncio
async def test_sync_keeps_failed_email_order_waiting_for_pricelist_choice(
    test_session,
    created_customers,
    monkeypatch,
):
    customer = created_customers[0]
    routing = {"basis": "review_required", "candidates": []}
    local_order = CustomerOrder(
        customer_id=customer.id,
        status=CUSTOMER_ORDER_STATUS.ERROR,
        order_number="WEB-9004",
        order_date=service._parse_datetime("2026-09-09T10:15:00+03:00").date(),
        source_email="orders@example.com",
        file_hash="e" * 64,
        external_payload={"pricelist_routing": routing},
    )
    test_session.add(local_order)
    await test_session.commit()

    remote_order = {
        "id": 9004,
        "created_at": "2026-09-09T10:15:00+03:00",
        "load_order_client_number": "WEB-9004",
        "customer_id": 704,
        "customer": {"id": 704, "compile_name": "Клиент"},
        "order_items": [
            {"id": 8004, "oem": "ABC-123", "make_name": "HAVAL", "qnt": 2, "cost": "10"}
        ],
    }

    async def fake_fetch_orders(_days, *, region_id=None):
        created = service._parse_datetime(remote_order["created_at"])
        return created, created, [remote_order]

    async def fake_resolve_customer(_session, _remote_order):
        return customer, "linked"

    monkeypatch.setattr(service, "_fetch_orders", fake_fetch_orders)
    monkeypatch.setattr(service, "_resolve_sync_customer", fake_resolve_customer)
    monkeypatch.setattr(service, "PARTSSOFT_API_AUTO_ORDER_ENABLED", False)

    result = await service.sync_partssoft_orders(test_session)

    assert result["counts"] == {"linked_existing_order": 1}
    await test_session.refresh(local_order)
    assert local_order.external_order_id == "9004"
    assert local_order.status == CUSTOMER_ORDER_STATUS.ERROR
    assert local_order.processing_state == "LOCAL_PENDING"
    assert local_order.external_payload["pricelist_routing"] == routing
    assert not (
        await test_session.scalars(
            select(CustomerOrderItem).where(CustomerOrderItem.order_id == local_order.id)
        )
    ).all()


@pytest.mark.asyncio
async def test_sync_matches_email_order_with_shortened_display_number(
    test_session,
    created_customers,
    monkeypatch,
):
    customer = created_customers[0]
    local_order = CustomerOrder(
        customer_id=customer.id,
        status=CUSTOMER_ORDER_STATUS.PROCESSED,
        order_number="№ 37137 от",
        order_date=service._parse_datetime("2026-09-16T08:10:00+03:00").date(),
        source_email="orders@example.com",
        file_hash="e" * 64,
    )
    test_session.add(local_order)
    await test_session.commit()

    remote_order = {
        "id": 217300,
        "created_at": "2026-09-16T08:10:00+03:00",
        "load_order_client_number": "Заказ № 37137 от 16.09.2026 8:59:40",
        "customer_id": 704,
        "customer": {"id": 704, "compile_name": "Клиент"},
        "order_items": [{"id": 8004, "oem": "A-1", "make_name": "BRAND", "qnt": 1}],
    }

    async def fake_fetch_orders(_days, *, region_id=None):
        created = service._parse_datetime(remote_order["created_at"])
        return created, created, [remote_order]

    async def fake_resolve_customer(_session, _remote_order):
        return customer, "linked"

    monkeypatch.setattr(service, "_fetch_orders", fake_fetch_orders)
    monkeypatch.setattr(service, "_resolve_sync_customer", fake_resolve_customer)
    monkeypatch.setattr(service, "PARTSSOFT_API_AUTO_ORDER_ENABLED", False)

    result = await service.sync_partssoft_orders(test_session)

    assert result["counts"] == {"linked_existing_order": 1}
    orders = (
        await test_session.scalars(
            select(CustomerOrder).where(CustomerOrder.customer_id == customer.id)
        )
    ).all()
    assert len(orders) == 1
    assert orders[0].id == local_order.id
    assert orders[0].external_order_id == "217300"


@pytest.mark.asyncio
async def test_sync_skips_own_site_order_with_legacy_tracking_comment(
    test_session,
    created_customers,
    monkeypatch,
):
    customer = created_customers[0]
    provider = Provider(name="API supplier")
    test_session.add(provider)
    await test_session.flush()
    site_order = Order(provider_id=provider.id, customer_id=customer.id)
    test_session.add(site_order)
    await test_session.flush()
    test_session.add(
        OrderItem(
            order_id=site_order.id,
            oem_number="9165160818",
            brand_name="TOYOTA-LEXUS",
            quantity=20,
            price=80,
            tracking_uuid="dw1227031936",
        )
    )
    await test_session.commit()

    remote_order = {
        "id": 217446,
        "created_at": "2026-09-17T09:37:13.771+03:00",
        "source_type": "api",
        "customer_id": 924,
        "customer": {"id": 924, "compile_name": "1C"},
        "order_items": [
            {
                "id": 472607,
                "oem": "9165160818",
                "make_name": "TOYOTA-LEXUS",
                "qnt": 20,
                "cost": 80,
                "comment": "dw1227031936",
            }
        ],
    }

    async def fake_fetch_orders(_days, *, region_id=None):
        created = service._parse_datetime(remote_order["created_at"])
        return created, created, [remote_order]

    async def fail_resolve_customer(*_args, **_kwargs):
        raise AssertionError("own site order must be detected before customer resolution")

    monkeypatch.setattr(service, "_fetch_orders", fake_fetch_orders)
    monkeypatch.setattr(service, "_resolve_sync_customer", fail_resolve_customer)
    monkeypatch.setattr(service, "PARTSSOFT_API_AUTO_ORDER_ENABLED", False)

    result = await service.sync_partssoft_orders(test_session)

    assert result["counts"] == {"existing_site_order": 1}
    assert (
        await test_session.scalar(
            select(CustomerOrder.id).where(CustomerOrder.external_order_id == "217446")
        )
        is None
    )


@pytest.mark.asyncio
async def test_sync_keeps_partial_site_tracking_match_for_review(
    test_session,
    created_customers,
    monkeypatch,
):
    customer = created_customers[0]
    provider = Provider(name="API supplier")
    test_session.add(provider)
    await test_session.flush()
    site_order = Order(provider_id=provider.id, customer_id=customer.id)
    test_session.add(site_order)
    await test_session.flush()
    test_session.add(
        OrderItem(
            order_id=site_order.id,
            oem_number="KNOWN-1",
            brand_name="BRAND",
            quantity=1,
            price=100,
            tracking_uuid="tracking-known",
        )
    )
    await test_session.commit()

    remote_order = {
        "id": 217447,
        "created_at": "2026-09-17T09:37:13.771+03:00",
        "customer_id": 924,
        "customer": {"id": 924, "compile_name": "1C"},
        "order_items": [
            {
                "id": 1,
                "oem": "KNOWN-1",
                "make_name": "BRAND",
                "qnt": 1,
                "comment": "tracking-known",
            },
            {
                "id": 2,
                "oem": "UNKNOWN-2",
                "make_name": "BRAND",
                "qnt": 1,
                "comment": "tracking-new",
            },
        ],
    }

    async def fake_fetch_orders(_days, *, region_id=None):
        created = service._parse_datetime(remote_order["created_at"])
        return created, created, [remote_order]

    async def fail_resolve_customer(*_args, **_kwargs):
        raise AssertionError("partial site order must remain in reconciliation")

    monkeypatch.setattr(service, "_fetch_orders", fake_fetch_orders)
    monkeypatch.setattr(service, "_resolve_sync_customer", fail_resolve_customer)

    result = await service.sync_partssoft_orders(test_session)

    assert result["counts"] == {"partial_site_match": 1}
    assert (
        await test_session.scalar(
            select(CustomerOrder.id).where(CustomerOrder.external_order_id == "217447")
        )
        is None
    )


def test_partssoft_numberless_order_matches_by_content_total_and_time():
    received_at = service._parse_datetime("2026-09-16T08:16:00+03:00")
    local_order = CustomerOrder(
        id=4072,
        customer_id=944,
        order_number="4072",
        order_date=received_at.date(),
        received_at=received_at,
    )
    local_order.items = [
        CustomerOrderItem(
            oem="BH-3888-E",
            brand="NOK ORIGINAL",
            requested_qty=2,
            requested_price=Decimal("5056.00"),
        )
    ]
    remote_order = {
        "id": 217301,
        "created_at": "2026-09-16T08:20:00+03:00",
        "load_order_client_number": "#",
        "order_items": [
            {
                "id": 8005,
                "oem": "BH3888E",
                "make_name": "NOK",
                "qnt": 2,
                "cost": "5056.00",
            }
        ],
    }

    matched = service._find_matching_local_order(
        [local_order],
        remote_order,
        received_at.date(),
    )

    assert matched is local_order


def test_partssoft_order_matches_by_content_when_display_numbers_differ():
    received_at = service._parse_datetime("2026-09-16T08:16:00+03:00")
    local_order = CustomerOrder(
        id=4072,
        customer_id=944,
        order_number="4072",
        order_date=received_at.date(),
        received_at=received_at,
    )
    local_order.items = [
        CustomerOrderItem(
            oem="BH-3888-E",
            brand="NOK",
            requested_qty=2,
            requested_price=Decimal("5056.00"),
        )
    ]
    remote_order = {
        "id": 217301,
        "created_at": "2026-09-16T08:20:00+03:00",
        "load_order_client_number": "SITE-217301",
        "order_items": [
            {
                "id": 8005,
                "oem": "BH3888E",
                "make_name": "NOK ORIGINAL",
                "qnt": 2,
                "cost": "5056.00",
            }
        ],
    }

    assert service._find_matching_local_order(
        [local_order], remote_order, received_at.date()
    ) is local_order


def test_partssoft_order_number_alone_does_not_match_another_date_or_total():
    local_received_at = service._parse_datetime("2026-09-15T08:16:00+03:00")
    remote_received_at = service._parse_datetime("2026-09-16T08:20:00+03:00")
    local_order = CustomerOrder(
        id=4072,
        customer_id=944,
        order_number="ORDER-77",
        order_date=local_received_at.date(),
        received_at=local_received_at,
    )
    local_order.items = [
        CustomerOrderItem(
            oem="OLD-1",
            brand="BRAND-A",
            requested_qty=1,
            requested_price=Decimal("100.00"),
        )
    ]
    remote_order = {
        "id": 217302,
        "created_at": remote_received_at.isoformat(),
        "load_order_client_number": "ORDER-77",
        "order_items": [
            {
                "oem": "NEW-2",
                "make_name": "BRAND-B",
                "qnt": 3,
                "cost": "900.00",
            }
        ],
    }

    assert service._find_matching_local_order(
        [local_order], remote_order, remote_received_at.date()
    ) is None


def test_partssoft_fallback_does_not_ignore_brand_or_total():
    received_at = service._parse_datetime("2026-09-16T08:16:00+03:00")
    local_order = CustomerOrder(
        id=4072,
        customer_id=944,
        order_number=None,
        order_date=received_at.date(),
        received_at=received_at,
    )
    local_order.items = [
        CustomerOrderItem(
            oem="BH3888E",
            brand="NOK",
            requested_qty=2,
            requested_price=Decimal("5056.00"),
        )
    ]
    remote_order = {
        "id": 217303,
        "created_at": "2026-09-16T08:20:00+03:00",
        "load_order_client_number": "#",
        "order_items": [
            {
                "oem": "BH3888E",
                "make_name": "OTHER",
                "qnt": 2,
                "cost": "9999.00",
            }
        ],
    }

    assert service._find_matching_local_order(
        [local_order], remote_order, received_at.date()
    ) is None


@pytest.mark.asyncio
async def test_api_source_items_are_sent_once_and_marked(
    test_session,
    monkeypatch,
):
    customer = Customer(name="API customer")
    user = User(
        name="Parts-Soft sync",
        email="partssoft-sync@example.com",
        password_hash="test",
        role=UserRole.ADMIN,
        status=UserStatus.ACTIVE,
    )
    test_session.add_all([customer, user])
    await test_session.flush()
    order = CustomerOrder(
        customer_id=customer.id,
        external_source="PARTS_SOFT",
        external_order_id="9002",
        import_origin="partssoft_recovery",
    )
    test_session.add(order)
    await test_session.flush()
    item = service._remote_item_to_customer_order_item(
        {
            "id": 8002,
            "oem": "API-1",
            "make_name": "HAVAL",
            "qnt": 1,
            "cost": "900.00",
            "offer_id": 4402,
            "supplier_id": 55,
            "hash_key": "api-offer-hash",
        },
        order_id=order.id,
        row_index=1,
    )
    test_session.add(item)
    await test_session.commit()

    calls = []

    async def fake_send(**kwargs):
        calls.append(kwargs)
        position = kwargs["request"][0]
        return SimpleNamespace(
            results=[
                {
                    "request_tracking_uuid": position.tracking_uuid,
                    "status": "success",
                }
            ],
            order_id=77,
        )

    from dz_fastapi.services import site_order_sender

    monkeypatch.setattr(service, "PARTSSOFT_API_AUTO_ORDER_ENABLED", True)
    monkeypatch.setenv("KEY_FOR_WEBSITE", "test-key")
    monkeypatch.setattr(site_order_sender, "send_dragonzap_site_order", fake_send)

    counts = await service._auto_order_api_items(
        test_session,
        order_ids=[order.id],
    )
    await test_session.refresh(item)
    second_counts = await service._auto_order_api_items(
        test_session,
        order_ids=[order.id],
    )

    assert counts == {"api_ordered_items": 1}
    assert second_counts == {}
    assert len(calls) == 1
    assert calls[0]["request"][0].hash_key == "api-offer-hash"
    assert item.source_resolution_status == "api_ordered"


@pytest.mark.asyncio
async def test_partssoft_product_sync_merges_card_and_photos(
    test_session,
    monkeypatch,
):
    remote_product = {
        "id": 741717,
        "oem": "ST-MR403027",
        "make_name": "SAT",
        "detail_name": "Тяга рулевая",
        "body": "Подробное описание",
        "weight": 0.3,
        "width": 5,
        "height": 2,
        "length": 22,
        "product_category_ids": [755],
        "product_properties": [{"name": "Минимальный заказ", "value": "1"}],
        "product_photo_url": "/system/product_photo/741717/main.jpg",
        "images": [{"photo_url": "/system/image_photo/1503/extra.jpg"}],
        "updated_at": "2026-08-28T15:03:45+03:00",
    }

    async def fake_fetch_products(updated_since=None):
        yield [remote_product]

    monkeypatch.setattr(service, "_fetch_products", fake_fetch_products)
    monkeypatch.setenv("V3_BASE_URL", "https://admin.dragonzap.ru/api/v3")

    first = await service.sync_partssoft_products(test_session)
    autopart = await test_session.scalar(
        select(AutoPart).where(AutoPart.partssoft_product_id == 741717)
    )
    autopart.partssoft_payload = {
        **autopart.partssoft_payload,
        "_outbound_photo_urls": ["/uploads/autoparts/1/local.jpg"],
    }
    await test_session.commit()
    second = await service.sync_partssoft_products(test_session)

    assert first["counts"]["created"] == 1
    assert first["counts"]["photos_added"] == 2
    assert second["counts"]["updated"] == 1
    assert second["counts"]["photos_existing"] == 2
    # Сервис выпускает объекты из сессии постранично, поэтому читаем заново
    autopart = await test_session.scalar(
        select(AutoPart).where(AutoPart.partssoft_product_id == 741717)
    )
    photos = list(
        (await test_session.scalars(select(Photo).where(Photo.autopart_id == autopart.id))).all()
    )
    assert autopart.oem_number == "STMR403027"
    assert autopart.description == "Подробное описание"
    assert autopart.partssoft_payload["product_category_ids"] == [755]
    assert autopart.partssoft_payload["_outbound_photo_urls"] == ["/uploads/autoparts/1/local.jpg"]
    assert {photo.url for photo in photos} == {
        "https://admin.dragonzap.ru/system/product_photo/741717/main.jpg",
        "https://admin.dragonzap.ru/system/image_photo/1503/extra.jpg",
    }


@pytest.mark.asyncio
async def test_partssoft_supplier_sync_filters_matches_and_does_not_duplicate(
    test_session,
    monkeypatch,
):
    existing = Provider(name="Существующий поставщик", inn="7701001001")
    test_session.add(existing)
    await test_session.commit()

    async def fake_fetch_customers():
        return [
            {
                "id": 501,
                "is_supplier": True,
                "login_or_email": "existing@example.com",
                "email_org": "legal-existing@example.com",
                "nds": 20,
                "credit_limit": "125000.50",
                "pay_delay": 14,
                "essential": {
                    "company_name": "ООО Существующий",
                    "company_type": "ООО",
                    "inn": "7701001001",
                    "kpp": "770101001",
                    "bik": "044525225",
                    "bank": "ПАО Банк",
                    "city": "Москва",
                    "loro_account": "40702810000000000001",
                    "korr_schet": "30101810400000000225",
                },
                "contact": {
                    "phone": "+74950000000",
                    "cell_phone": "+79990000000",
                },
                "official_address": {
                    "city": "Москва",
                    "street": "Тверская",
                    "house": "1",
                },
                "delivery_address": {
                    "city": "Москва",
                    "street": "Складская",
                    "house": "2",
                },
            },
            {
                "id": 502,
                "is_supplier": True,
                "login_or_email": "new@example.com",
                "essential": {
                    "company_name": "ООО Новый поставщик",
                    "inn": "7702002002",
                    "kpp": "770201001",
                },
            },
            {"id": 503, "is_supplier": False, "login_or_email": "customer@example.com"},
        ]

    monkeypatch.setattr(service, "_fetch_customers", fake_fetch_customers)

    first = await service.sync_partssoft_suppliers(test_session)
    second = await service.sync_partssoft_suppliers(test_session)

    assert first["remote_suppliers_total"] == 2
    assert first["counts"]["created"] == 1
    assert first["counts"]["updated"] == 1
    assert first["counts"]["fields_filled"] > 0
    assert second["counts"] == {"fields_filled": 0, "updated": 2}
    providers = list((await test_session.scalars(select(Provider))).all())
    references = list((await test_session.scalars(select(ProviderExternalReference))).all())
    assert len(providers) == 2
    assert {row.external_supplier_id for row in references} == {501, 502}
    assert {row.provider_id for row in references} == {row.id for row in providers}
    assert existing.kpp == "770101001"
    assert existing.legal_name == "ООО Существующий"
    assert existing.company_type == "ООО"
    assert existing.email_contact == "legal-existing@example.com"
    assert existing.legal_address == "Москва, Тверская, 1"
    assert existing.postal_address == "Москва, Складская, 2"
    assert existing.phone == "+74950000000"
    assert existing.additional_phone == "+79990000000"
    assert existing.vat_rate == Decimal("20")
    assert existing.bank_bik == "044525225"
    assert existing.bank_name == "ПАО Банк"
    assert existing.bank_city == "Москва"
    assert existing.bank_account == "40702810000000000001"
    assert existing.correspondent_account == "30101810400000000225"
    assert existing.credit_limit == Decimal("125000.50")
    assert existing.payment_terms_days == 14
    assert existing.is_vat_payer is True
    existing_reference = next(row for row in references if row.external_supplier_id == 501)
    assert existing_reference.external_payload["essential"]["inn"] == "7701001001"
    assert existing_reference.last_synced_at is not None


@pytest.mark.asyncio
async def test_partssoft_order_process_does_not_require_email_config(
    test_session,
):
    from dz_fastapi.services.customer_orders import process_manual_customer_order

    customer = Customer(name="Розничный клиент Parts-Soft")
    test_session.add(customer)
    await test_session.flush()
    order = CustomerOrder(
        customer_id=customer.id,
        external_source="PARTS_SOFT",
        external_order_id="9010",
        status=CUSTOMER_ORDER_STATUS.NEW,
    )
    test_session.add(order)
    await test_session.flush()
    item = service._remote_item_to_customer_order_item(
        {
            "id": 8010,
            "oem": "46530-50041",
            "make_name": "TOYOTA",
            "detail_name": "Колодка стояночного тормоза",
            "qnt": 3,
            "cost": "2967.00",
            "price_id": 383,
        },
        order_id=order.id,
        row_index=1,
    )
    test_session.add(item)
    await test_session.commit()

    processed = await process_manual_customer_order(test_session, order.id)
    await test_session.refresh(item)

    assert processed.status == CUSTOMER_ORDER_STATUS.PROCESSED
    assert item.status == CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER
    assert item.ship_qty == 3
    assert item.source_resolution_status == "partssoft_processed"


@pytest.mark.asyncio
async def test_partssoft_wholesale_order_uses_local_processing_config(
    test_session,
    monkeypatch,
):
    from dz_fastapi.services.customer_orders import process_manual_customer_order

    customer = Customer(name="Оптовый клиент Parts-Soft", inn="7701234567")
    test_session.add(customer)
    await test_session.flush()
    pricelist_config = CustomerPriceListConfig(
        customer_id=customer.id,
        name="Оптовый Parts-Soft test",
    )
    test_session.add(pricelist_config)
    await test_session.flush()
    config = CustomerOrderConfig(
        customer_id=customer.id,
        pricelist_config_id=pricelist_config.id,
        oem_col=0,
        brand_col=1,
        qty_col=2,
    )
    test_session.add(config)
    order = CustomerOrder(
        customer_id=customer.id,
        external_source="PARTS_SOFT",
        external_order_id="9011",
        status=CUSTOMER_ORDER_STATUS.NEW,
    )
    test_session.add(order)
    await test_session.flush()
    source_item = service._remote_item_to_customer_order_item(
        {
            "id": 8011,
            "oem": "13422PT0013",
            "make_name": "HONDA",
            "detail_name": "Деталь",
            "qnt": 2,
            "cost": "1200.00",
            "price_id": 383,
            "provider_id": 44,
        },
        order_id=order.id,
        row_index=1,
    )
    test_session.add(source_item)
    await test_session.commit()

    calls = []

    async def fake_process_rows(
        session,
        selected_config,
        selected_order,
        rows,
        *,
        commit=True,
    ):
        calls.append((selected_config.id, rows[0].oem, rows[0].requested_qty))
        matched_item = CustomerOrderItem(
            order_id=selected_order.id,
            row_index=rows[0].row_index,
            oem=rows[0].oem,
            brand=rows[0].brand,
            name=rows[0].name,
            requested_qty=rows[0].requested_qty,
            requested_price=rows[0].requested_price,
            status=CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER,
            ship_qty=rows[0].requested_qty,
        )
        session.add(matched_item)
        selected_order.status = CUSTOMER_ORDER_STATUS.PROCESSED
        await session.commit()
        await session.refresh(matched_item)
        return [matched_item], []

    monkeypatch.setattr(
        "dz_fastapi.services.customer_orders._process_manual_rows",
        fake_process_rows,
    )

    processed = await process_manual_customer_order(test_session, order.id)
    matched_item = (
        await test_session.execute(
            select(CustomerOrderItem).where(CustomerOrderItem.order_id == order.id)
        )
    ).scalar_one()

    assert calls == [(config.id, "13422PT0013", 2)]
    assert processed.status == CUSTOMER_ORDER_STATUS.PROCESSED
    assert matched_item.external_order_item_id == "8011"
    assert matched_item.external_offer_id == "383"
    assert matched_item.source_resolution_status == "local_workflow"


@pytest.mark.asyncio
async def test_site_processed_partssoft_order_can_be_forced_into_local_workflow(
    test_session,
    monkeypatch,
):
    from dz_fastapi.services.customer_orders import force_process_partssoft_customer_order

    customer = Customer(name="Клиент для принудительной обработки")
    test_session.add(customer)
    await test_session.flush()
    pricelist_config = CustomerPriceListConfig(
        customer_id=customer.id,
        name="Force Parts-Soft processing test",
    )
    test_session.add(pricelist_config)
    await test_session.flush()
    config = CustomerOrderConfig(
        customer_id=customer.id,
        pricelist_config_id=pricelist_config.id,
        oem_col=0,
        brand_col=1,
        qty_col=2,
    )
    order = CustomerOrder(
        customer_id=customer.id,
        external_source="PARTS_SOFT",
        external_order_id="force-9012",
        status=CUSTOMER_ORDER_STATUS.PROCESSED,
    )
    test_session.add_all([config, order])
    await test_session.flush()
    item = CustomerOrderItem(
        order_id=order.id,
        row_index=1,
        oem="FORCE-1",
        brand="TEST",
        requested_qty=1,
        requested_price=Decimal("100"),
        status=CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER,
        source_resolution_status="partssoft_processed",
    )
    test_session.add(item)
    await test_session.commit()

    calls = []

    async def fake_local_processing(session, selected_order, selected_config):
        calls.append((selected_order.id, selected_config.id))
        return selected_order

    monkeypatch.setattr(
        "dz_fastapi.services.customer_orders._process_partssoft_wholesale_order",
        fake_local_processing,
    )

    processed = await force_process_partssoft_customer_order(
        test_session,
        order.id,
    )

    assert processed.id == order.id
    assert calls == [(order.id, config.id)]


@pytest.mark.asyncio
async def test_ambiguous_partssoft_order_exposes_and_accepts_manual_route(
    test_session,
    monkeypatch,
):
    from dz_fastapi.services import customer_orders

    customer = Customer(
        name="Оптовый клиент с несколькими прайсами",
        inn="7701234567",
    )
    test_session.add(customer)
    await test_session.flush()
    price_configs = [
        CustomerPriceListConfig(customer_id=customer.id, name=name)
        for name in ("Основной прайс", "Дополнительный прайс")
    ]
    test_session.add_all(price_configs)
    await test_session.flush()
    configs = [
        CustomerOrderConfig(
            customer_id=customer.id,
            pricelist_config_id=price_config.id,
            oem_col=0,
            brand_col=1,
            qty_col=2,
        )
        for price_config in price_configs
    ]
    order = CustomerOrder(
        customer_id=customer.id,
        external_source="PARTS_SOFT",
        external_order_id="ambiguous-9013",
        status=CUSTOMER_ORDER_STATUS.NEW,
    )
    test_session.add_all([*configs, order])
    await test_session.flush()
    test_session.add(
        CustomerOrderItem(
            order_id=order.id,
            row_index=1,
            oem="AMB-1",
            brand="TEST",
            requested_qty=1,
            requested_price=Decimal("100"),
            status=CUSTOMER_ORDER_ITEM_STATUS.NEW,
        )
    )
    await test_session.commit()

    async def require_choice(*_args, **_kwargs):
        return {
            "basis": "review_required",
            "comparison": "latest_pricelists",
            "review_reason": "Одинаковый ожидаемый процент отказа",
            "selected_order_config_id": None,
            "pricelist_id": None,
            "received_at": service.now_moscow().isoformat(),
            "candidates": [
                {
                    "order_config_id": config.id,
                    "pricelist_config_id": config.pricelist_config_id,
                    "name": price_config.name,
                    "filename": None,
                    "pricelist_id": 1000 + config.id,
                    "rejected_pct": 10,
                }
                for config, price_config in zip(configs, price_configs)
            ],
        }

    monkeypatch.setattr(customer_orders, "compare_order_pricelists", require_choice)
    with pytest.raises(ValueError, match="Выберите конфигурацию"):
        await customer_orders.process_manual_customer_order(test_session, order.id)

    await test_session.refresh(order)
    routing = order.external_payload["pricelist_routing"]
    assert routing["basis"] == "review_required"
    assert len(routing["candidates"]) == 2
    assert order.processing_state == "CONFIG_AMBIGUOUS"

    await customer_orders.select_customer_order_pricelist(
        test_session,
        order.id,
        configs[1].id,
        user_id=1,
    )
    await test_session.refresh(order)
    assert order.order_config_id == configs[1].id
    assert order.external_payload["pricelist_routing"]["basis"] == "manual"
    assert order.processing_state == "CONFIG_SELECTED"

    calls = []

    async def fake_local_processing(session, selected_order, selected_config):
        calls.append((selected_order.id, selected_config.id))
        return selected_order

    monkeypatch.setattr(
        customer_orders,
        "_process_partssoft_wholesale_order",
        fake_local_processing,
    )
    processed = await customer_orders.process_manual_customer_order(test_session, order.id)
    assert processed.id == order.id
    assert calls == [(order.id, configs[1].id)]


@pytest.mark.asyncio
async def test_reconciliation_reads_saved_seven_day_snapshot(
    test_session,
    created_customers,
    monkeypatch,
):
    now = service.now_moscow()
    customer = created_customers[0]
    reference = CustomerExternalReference(
        customer_id=customer.id,
        source_system="PARTS_SOFT",
        external_customer_id=1701,
        is_active=True,
        is_verified=True,
        match_basis="manual",
    )
    snapshot = PartsSoftOrderSnapshot(
        external_order_id="9901",
        order_created_at=now,
        external_customer_id=1701,
        payload={
            "id": 9901,
            "created_at": now.isoformat(),
            "customer_id": 1701,
            "customer": {"id": 1701, "compile_name": customer.name},
            "order_items": [{"id": 1, "oem": "A-1", "make_name": "BRAND", "qnt": 1}],
        },
        last_seen_at=now,
    )
    test_session.add_all([reference, snapshot])
    await test_session.commit()

    async def fail_fetch(*_args, **_kwargs):
        raise AssertionError("cached reconciliation must not call Parts-Soft")

    monkeypatch.setattr(service, "_fetch_orders", fail_fetch)
    result = await service.reconcile_partssoft_orders(test_session)

    assert result["cached"] is True
    assert result["remote_orders_total"] == 1
    assert result["orders"][0]["external_order_id"] == "9901"


@pytest.mark.asyncio
async def test_cached_probable_duplicate_is_linked_to_existing_order(
    test_session,
    created_customers,
):
    now = service.now_moscow()
    customer = created_customers[0]
    reference = CustomerExternalReference(
        customer_id=customer.id,
        source_system="PARTS_SOFT",
        external_customer_id=1702,
        is_active=True,
        is_verified=True,
        match_basis="manual",
    )
    local_order = CustomerOrder(
        customer_id=customer.id,
        order_number="CLIENT-9902",
        order_date=now.date(),
        status=CUSTOMER_ORDER_STATUS.PROCESSED,
    )
    test_session.add_all([reference, local_order])
    await test_session.flush()
    test_session.add(
        CustomerOrderItem(
            order_id=local_order.id,
            row_index=1,
            oem="A-2",
            brand="BRAND",
            requested_qty=1,
            requested_price=100,
        )
    )
    test_session.add(
        PartsSoftOrderSnapshot(
            external_order_id="9902",
            order_created_at=now,
            external_customer_id=1702,
            payload={
                "id": 9902,
                "load_order_client_number": "CLIENT-9902",
                "created_at": now.isoformat(),
                "customer_id": 1702,
                "customer": {"id": 1702, "compile_name": customer.name},
                "order_items": [
                    {
                        "id": 2,
                        "oem": "A-2",
                        "make_name": "BRAND",
                        "qnt": 1,
                        "cost": 100,
                    }
                ],
            },
            last_seen_at=now,
        )
    )
    await test_session.commit()

    result = await service._link_cached_partssoft_order_duplicates(test_session)

    assert result == {"linked_historical_order": 1}
    await test_session.refresh(local_order)
    assert local_order.external_source == "PARTS_SOFT"
    assert local_order.external_order_id == "9902"


@pytest.mark.asyncio
async def test_link_can_merge_existing_partssoft_customer_duplicate(
    test_session,
    monkeypatch,
):
    duplicate = Customer(name="order@cosmopart.ru")
    target = Customer(name="Космопарт", legal_name="ООО Космопарт")
    test_session.add_all([duplicate, target])
    await test_session.flush()
    order = CustomerOrder(customer_id=duplicate.id, order_number="COSMO-1")
    reference = CustomerExternalReference(
        customer_id=duplicate.id,
        source_system="PARTS_SOFT",
        external_customer_id=1801,
        is_active=True,
        is_verified=True,
        match_basis="created_from_partssoft",
    )
    test_session.add_all([order, reference])
    await test_session.commit()

    async def fake_fetch_customer(_external_customer_id):
        return {"id": 1801, "compile_name": "Космопарт"}

    monkeypatch.setattr(service, "_fetch_customer", fake_fetch_customer)
    result = await service.link_partssoft_customer(
        test_session,
        external_customer_id=1801,
        local_customer_id=target.id,
        merge_existing_customer=True,
    )

    assert result["merged_customer_id"] == duplicate.id
    assert await test_session.get(Customer, duplicate.id) is None
    await test_session.refresh(order)
    await test_session.refresh(reference)
    assert order.customer_id == target.id
    assert reference.customer_id == target.id


@pytest.mark.asyncio
async def test_repair_merges_auto_created_partssoft_customer_by_legal_identity(
    test_session,
):
    target = Customer(
        name="Основной клиент",
        inn="77-01-234-567",
        kpp="770 101 001",
    )
    duplicate = Customer(
        name="Parts-Soft duplicate",
        inn="7701234567",
        kpp="770101001",
    )
    test_session.add_all([target, duplicate])
    await test_session.flush()
    order = CustomerOrder(customer_id=duplicate.id, order_number="PS-DUP-1")
    reference = CustomerExternalReference(
        customer_id=duplicate.id,
        source_system="PARTS_SOFT",
        external_customer_id=1901,
        is_active=True,
        is_verified=False,
        match_basis="created_from_partssoft",
    )
    test_session.add_all([order, reference])
    await test_session.commit()
    reference_id = reference.id

    result = await service.repair_partssoft_customer_duplicates(test_session)

    assert result == {"customers_merged": 1}
    assert await test_session.get(Customer, duplicate.id) is None
    await test_session.refresh(order)
    reference = await test_session.get(CustomerExternalReference, reference_id)
    assert order.customer_id == target.id
    assert reference.customer_id == target.id
    assert reference.is_verified is True
    assert reference.match_basis == "automatic_exact_identity"

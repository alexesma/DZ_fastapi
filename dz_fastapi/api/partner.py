import asyncio
import logging
from copy import deepcopy
from datetime import date
from math import ceil
from pathlib import Path
from typing import List, Literal, Optional

from fastapi import APIRouter, Body, Depends, File, Form, HTTPException, Query, UploadFile, status
from fastapi.responses import FileResponse
from fastapi.responses import Response as RawResponse
from httpx import Response
from sqlalchemy import func, or_
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select
from sqlalchemy.orm import joinedload, noload, raiseload, selectinload

from dz_fastapi.analytics.price_history import (
    analyze_autopart_popularity,
    get_pricelist_change_summary,
)
from dz_fastapi.api.deps import get_current_user, require_admin
from dz_fastapi.api.validators import change_brand_name, change_customer_name
from dz_fastapi.core.db import get_session
from dz_fastapi.core.time import now_moscow
from dz_fastapi.crud.autopart import crud_warehouse
from dz_fastapi.crud.email_account import crud_email_account
from dz_fastapi.crud.partner import (
    crud_customer,
    crud_customer_pricelist,
    crud_customer_pricelist_config,
    crud_customer_pricelist_source,
    crud_pricelist,
    crud_provider,
    crud_provider_abbreviation,
    crud_provider_pricelist_config,
    crud_supplier_response_config,
    set_last_uid,
)
from dz_fastapi.models.autopart import AutoPart, preprocess_oem_number
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.partner import (
    TYPE_PRICES,
    Client,
    Customer,
    CustomerPriceList,
    CustomerPriceListAutoPartAssociation,
    CustomerPriceListConfig,
    CustomerPriceListExportRow,
    CustomerPriceListPublicationRule,
    CustomerPriceListPublicationRuleTarget,
    CustomerPriceListSource,
    CustomerReclamationEmail,
    PriceList,
    PriceListAutoPartAssociation,
    Provider,
    ProviderInventoryRoleRule,
    ProviderPriceListConfig,
    ProviderPricelistReview,
)
from dz_fastapi.models.user import User, UserRole
from dz_fastapi.schemas.autopart import AutoPartResponse
from dz_fastapi.schemas.customer_order import (
    SupplierResponseImportErrorItem,
    SupplierResponseInboxMessageItem,
    SupplierResponseMessageActionResult,
    SupplierResponseMessageClassifyIn,
    SupplierResponseProcessResult,
    SupplierResponseRetryErrorsResult,
    SupplierResponseRetryMessageResult,
)
from dz_fastapi.schemas.partner import (
    CustomerAllPriceListResponse,
    CustomerCreate,
    CustomerExternalReferenceOut,
    CustomerListSummary,
    CustomerMergeRequest,
    CustomerMergeResponse,
    CustomerPriceListConfigCopyRequest,
    CustomerPriceListConfigCopyResponse,
    CustomerPriceListConfigCreate,
    CustomerPriceListConfigResponse,
    CustomerPriceListConfigSummary,
    CustomerPriceListConfigUpdate,
    CustomerPriceListCreate,
    CustomerPriceListDraftOut,
    CustomerPriceListDraftRejectIn,
    CustomerPriceListExportRowOut,
    CustomerPriceListItem,
    CustomerPriceListPublicationBulkDeleteIn,
    CustomerPriceListPublicationBulkDeleteOut,
    CustomerPriceListPublicationBulkIn,
    CustomerPriceListPublicationBulkOut,
    CustomerPriceListPublicationCandidateOut,
    CustomerPriceListPublicationPreviewIn,
    CustomerPriceListPublicationPreviewOut,
    CustomerPriceListPublicationRuleCreate,
    CustomerPriceListPublicationRuleOut,
    CustomerPriceListResponse,
    CustomerPriceListResponseShort,
    CustomerPriceListSourceCreate,
    CustomerPriceListSourceResponse,
    CustomerPriceListSourceUpdate,
    CustomerReclamationEmailCreate,
    CustomerReclamationEmailOut,
    CustomerResponse,
    CustomerResponseShort,
    CustomerUpdate,
    PaginatedCustomerPriceListExportRows,
    PaginatedCustomersResponse,
    PaginatedProvidersResponse,
    PriceListDeleteRequest,
    PriceListPaginationResponse,
    PriceListProcessStats,
    PriceListResponse,
    PriceListSummary,
    ProviderAbbreviationOut,
    ProviderCreate,
    ProviderExternalReferenceCreate,
    ProviderExternalReferenceOut,
    ProviderExternalReferenceUpdate,
    ProviderInventoryRoleRuleCreate,
    ProviderInventoryRoleRuleOut,
    ProviderInventoryRoleRuleUpdate,
    ProviderMergeRequest,
    ProviderMergeResponse,
    ProviderPageResponse,
    ProviderPricelistAnalysisResponse,
    ProviderPriceListConfigCreate,
    ProviderPriceListConfigOption,
    ProviderPriceListConfigOut,
    ProviderPriceListConfigUpdate,
    ProviderPricelistIntakeProblem,
    ProviderPricelistReviewApproveIn,
    ProviderPricelistReviewOut,
    ProviderPricelistReviewRejectIn,
    ProviderResponse,
    ProviderUpdate,
    SupplierResponseConfigCreate,
    SupplierResponseConfigOut,
    SupplierResponseConfigUpdate,
)
from dz_fastapi.schemas.pricelist_job import CustomerPricelistJobCreate
from dz_fastapi.services import publication_rules as publication_rules_service
from dz_fastapi.services.crosses import load_bidirectional_cross_members
from dz_fastapi.services.customer_pricelist_jobs import enqueue_job, get_job_state, job_response
from dz_fastapi.services.email_outbox import customer_pricelist_has_successful_delivery
from dz_fastapi.services.inventory_stock import ensure_default_warehouse
from dz_fastapi.services.monitoring import provider_config_intake_problems
from dz_fastapi.services.order_timing import get_today_order_windows_status
from dz_fastapi.services.pricelist_explorer import (
    ExplorerFilters,
    explore_pricelist,
    list_provider_pricelists,
    pricelist_brand_facets,
    resolve_pricelists,
)
from dz_fastapi.services.pricelist_review_queue import (
    mark_pricelist_review_notifications_read as _mark_pricelist_review_notifications_read,
)
from dz_fastapi.services.pricelist_review_queue import (
    pricelist_review_file_path as _pricelist_review_file_path,
)
from dz_fastapi.services.process import (
    CUSTOMER_PRICELIST_ARTIFACT_ROOT,
    canonical_provider_filter_brand,
    check_start_and_finish_date,
    customer_pricelist_sends_email,
    load_provider_filter_brand_aliases,
    parse_exclude_positions_file,
    process_customer_pricelist,
    process_provider_pricelist,
    send_pricelist,
)
from dz_fastapi.services.supplier_order_responses import (
    classify_supplier_response_message,
    list_supplier_response_import_errors,
    list_supplier_response_messages_for_config,
    process_supplier_response_messages,
    retry_supplier_response_import_errors_for_config,
    retry_supplier_response_message_for_config,
)

logger = logging.getLogger("dz_fastapi")


async def _canonicalize_pricelist_exclude_positions(
    session: AsyncSession,
    positions: list[dict] | None,
) -> list[dict[str, str]]:
    """Resolve exclusions to real catalogue cards and canonical names."""
    raw_positions = [item for item in positions or [] if isinstance(item, dict)]
    if not raw_positions:
        return []

    requested_ids: set[int] = set()
    requested_oems: set[str] = set()
    for item in raw_positions:
        try:
            requested_ids.add(int(item.get("autopart_id")))
        except (TypeError, ValueError):
            pass
        normalized_oem = preprocess_oem_number(str(item.get("oem") or ""))
        if normalized_oem:
            requested_oems.add(normalized_oem)

    conditions = []
    if requested_ids:
        conditions.append(AutoPart.id.in_(requested_ids))
    if requested_oems:
        conditions.append(AutoPart.oem_number.in_(requested_oems))
    if not conditions:
        raise HTTPException(
            status_code=422,
            detail="Для исключения выберите позицию из справочника",
        )

    rows = (
        await session.execute(
            select(
                AutoPart.id,
                AutoPart.oem_number,
                AutoPart.name,
                Brand.name.label("brand_name"),
            )
            .join(Brand, Brand.id == AutoPart.brand_id)
            .where(or_(*conditions))
        )
    ).all()
    rows_by_id = {int(row.id): row for row in rows}
    rows_by_oem: dict[str, list] = {}
    for row in rows:
        rows_by_oem.setdefault(str(row.oem_number), []).append(row)

    aliases = await load_provider_filter_brand_aliases(session)
    result: list[dict[str, str]] = []
    seen: set[int] = set()
    for item in raw_positions:
        selected = None
        try:
            selected = rows_by_id.get(int(item.get("autopart_id")))
        except (TypeError, ValueError):
            pass
        if selected is None:
            normalized_oem = preprocess_oem_number(str(item.get("oem") or ""))
            requested_brand = canonical_provider_filter_brand(
                item.get("brand"), aliases
            )
            for candidate in rows_by_oem.get(normalized_oem, []):
                candidate_brand = canonical_provider_filter_brand(
                    candidate.brand_name,
                    aliases,
                )
                if candidate_brand == requested_brand:
                    selected = candidate
                    break
        if selected is None:
            brand = str(item.get("brand") or "").strip()
            oem = str(item.get("oem") or "").strip()
            raise HTTPException(
                status_code=422,
                detail=(
                    f"Позиция {brand} {oem} не найдена в справочнике. "
                    "Выберите её из подсказок по артикулу."
                ),
            )
        if int(selected.id) in seen:
            continue
        seen.add(int(selected.id))
        result.append(
            {
                "autopart_id": str(int(selected.id)),
                "brand": str(selected.brand_name),
                "oem": str(selected.oem_number),
                "name": str(selected.name or ""),
            }
        )
    return result


async def _clear_order_insights_config_selection(
    session: AsyncSession,
    *,
    exclude_config_id: int | None = None,
    provider_id: int | None = None,
) -> None:
    stmt = select(ProviderPriceListConfig).where(
        ProviderPriceListConfig.use_for_order_insights.is_(True)
    )
    if exclude_config_id is not None:
        stmt = stmt.where(ProviderPriceListConfig.id != exclude_config_id)
    if provider_id is not None:
        stmt = stmt.where(ProviderPriceListConfig.provider_id == provider_id)
    configs = list((await session.execute(stmt)).scalars().all())
    for config in configs:
        config.use_for_order_insights = False
        session.add(config)
    if configs:
        await session.flush()


def _validate_order_insights_config_selection(
    *,
    provider: Provider,
    use_for_order_insights: bool,
    is_active: bool,
) -> None:
    if not use_for_order_insights:
        return
    if not provider.is_own_price:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=("Эту настройку можно включить только у поставщика " "с флагом 'Наш прайс'."),
        )
    if not is_active:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=("Конфигурация для сводки заказа должна быть активной."),
        )


router = APIRouter()


async def _client_role(session: AsyncSession, client_id: int) -> str:
    """Return a user-facing role for a shared client/provider identity."""

    is_provider = (
        await session.scalar(select(Provider.id).where(Provider.id == client_id))
        is not None
    )
    is_customer = (
        await session.scalar(select(Customer.id).where(Customer.id == client_id))
        is not None
    )
    if is_provider and is_customer:
        return "клиент и поставщик"
    if is_provider:
        return "поставщик"
    if is_customer:
        return "клиент"
    return "контрагент"


async def _find_client_field_conflict(
    session: AsyncSession,
    *,
    field: str,
    value: str | None,
    exclude_client_id: int | None = None,
) -> Client | None:
    normalized = str(value or "").strip()
    if not normalized:
        return None
    column = getattr(Client, field)
    conditions = [func.lower(func.trim(column)) == normalized.casefold()]
    if exclude_client_id is not None:
        conditions.append(Client.id != exclude_client_id)
    return (
        await session.execute(select(Client).where(*conditions).limit(1))
    ).scalar_one_or_none()


async def _find_customer_outgoing_email_conflict(
    session: AsyncSession,
    *,
    value: str | None,
    exclude_customer_id: int | None = None,
) -> Customer | None:
    normalized = str(value or "").strip()
    if not normalized:
        return None
    conditions = [
        func.lower(func.trim(Customer.email_outgoing_price))
        == normalized.casefold()
    ]
    if exclude_customer_id is not None:
        conditions.append(Customer.id != exclude_customer_id)
    return (
        await session.execute(select(Customer).where(*conditions).limit(1))
    ).scalar_one_or_none()


async def _validate_customer_unique_fields(
    session: AsyncSession,
    values: dict,
    *,
    exclude_customer_id: int | None = None,
) -> None:
    """Raise a structured conflict that the UI can show next to the field."""

    checks = (
        ("name", "Название", "CLIENT_NAME_CONFLICT"),
        ("email_contact", "Контактный email", "CLIENT_EMAIL_CONFLICT"),
    )
    for field, label, code in checks:
        if field not in values:
            continue
        conflict = await _find_client_field_conflict(
            session,
            field=field,
            value=values.get(field),
            exclude_client_id=exclude_customer_id,
        )
        if conflict is None:
            continue
        role = await _client_role(session, conflict.id)
        value = str(values.get(field) or "").strip()
        advice = (
            " Используйте различимые внутренние названия, например "
            "«ЭЛЕМЕНТ (клиент)» и «ЭЛЕМЕНТ (поставщик)»."
            if field == "name"
            else " Укажите другой адрес или объедините дубли карточек."
        )
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": code,
                "field": field,
                "value": value,
                "message": (
                    f"{label} «{value}» уже используется: {role} "
                    f"#{conflict.id} «{conflict.name}».{advice}"
                ),
                "conflict": {
                    "id": conflict.id,
                    "name": conflict.name,
                    "role": role,
                },
            },
        )

    if "email_outgoing_price" not in values:
        return
    conflict = await _find_customer_outgoing_email_conflict(
        session,
        value=values.get("email_outgoing_price"),
        exclude_customer_id=exclude_customer_id,
    )
    if conflict is None:
        return
    value = str(values.get("email_outgoing_price") or "").strip()
    raise HTTPException(
        status_code=status.HTTP_409_CONFLICT,
        detail={
            "code": "CUSTOMER_PRICE_EMAIL_CONFLICT",
            "field": "email_outgoing_price",
            "value": value,
            "message": (
                f"Email исходящих прайсов «{value}» уже используется клиентом "
                f"#{conflict.id} «{conflict.name}». Укажите другой адрес или "
                "объедините дубли карточек."
            ),
            "conflict": {
                "id": conflict.id,
                "name": conflict.name,
                "role": "клиент",
            },
        },
    )


_PUBLICATION_PRICE_SOURCE_LOAD = (
    selectinload(CustomerPriceListPublicationRule.price_source)
    .selectinload(CustomerPriceListSource.provider_config)
    .selectinload(ProviderPriceListConfig.provider)
)


def _publication_price_source_name(source) -> str | None:
    return publication_rules_service.source_label(source)


def _publication_rule_response(
    rule: CustomerPriceListPublicationRule,
) -> CustomerPriceListPublicationRuleOut:
    source = rule.source_autopart
    target = rule.target_autopart
    targets = [
        {
            "autopart_id": item.target_autopart_id,
            "brand": (
                item.target_autopart.brand.name
                if item.target_autopart and item.target_autopart.brand
                else None
            ),
            "oem": item.target_autopart.oem_number if item.target_autopart else None,
            "name": item.target_autopart.name if item.target_autopart else None,
        }
        for item in (rule.targets or [])
        if item.target_autopart is not None
    ]
    if not targets and target is not None:
        targets = [
            {
                "autopart_id": target.id,
                "brand": target.brand.name if target.brand else None,
                "oem": target.oem_number,
                "name": target.name,
            }
        ]
    return CustomerPriceListPublicationRuleOut(
        id=rule.id,
        config_id=rule.config_id,
        source_autopart_id=rule.source_autopart_id,
        source_brand=source.brand.name if source and source.brand else None,
        source_oem=source.oem_number if source else None,
        source_name=source.name if source else None,
        target_autopart_id=rule.target_autopart_id,
        target_brand=target.brand.name if target and target.brand else None,
        target_oem=target.oem_number if target else None,
        target_name=target.name if target else None,
        targets=targets,
        fixed_price=rule.fixed_price,
        price_mode=rule.price_mode or "default",
        price_percent=rule.price_percent,
        price_source_id=rule.price_source_id,
        price_source_name=_publication_price_source_name(rule.price_source),
        price_rounding_step=rule.price_rounding_step,
        valid_from=rule.valid_from,
        valid_to=rule.valid_to,
        mode=rule.mode,
        is_active=rule.is_active,
        created_at=rule.created_at,
        updated_at=rule.updated_at,
        created_by_name=(rule.created_by_user.name if rule.created_by_user else None),
        updated_by_name=(rule.updated_by_user.name if rule.updated_by_user else None),
    )


def _customer_pricelist_draft_response(
    pricelist: CustomerPriceList,
) -> CustomerPriceListDraftOut:
    return CustomerPriceListDraftOut(
        id=pricelist.id,
        customer_id=pricelist.customer_id,
        customer_config_id=pricelist.customer_config_id,
        date=pricelist.date,
        generation_status=pricelist.generation_status,
        generated_at=pricelist.generated_at,
        sent_at=pricelist.sent_at,
        artifact_filename=pricelist.artifact_filename,
        positions_count=pricelist.positions_count or 0,
        generation_summary=pricelist.generation_summary or {},
        approved_at=pricelist.approved_at,
        approved_by_name=(pricelist.approved_by_user.name if pricelist.approved_by_user else None),
        rejected_at=pricelist.rejected_at,
        rejected_by_name=(pricelist.rejected_by_user.name if pricelist.rejected_by_user else None),
        decision_reason=pricelist.decision_reason,
        send_error=pricelist.send_error,
    )


async def _load_customer_pricelist_draft(
    session: AsyncSession,
    pricelist_id: int,
) -> CustomerPriceList | None:
    return (
        (
            await session.execute(
                select(CustomerPriceList)
                .options(
                    raiseload("*"),
                    selectinload(CustomerPriceList.approved_by_user),
                    selectinload(CustomerPriceList.rejected_by_user),
                )
                .where(CustomerPriceList.id == pricelist_id)
            )
        )
        .scalars()
        .first()
    )


async def _load_publication_rule(
    session: AsyncSession,
    *,
    config_id: int,
    rule_id: int,
) -> CustomerPriceListPublicationRule | None:
    return (
        await session.execute(
            select(CustomerPriceListPublicationRule)
            .options(
                selectinload(CustomerPriceListPublicationRule.source_autopart).selectinload(
                    AutoPart.brand
                ),
                selectinload(CustomerPriceListPublicationRule.target_autopart).selectinload(
                    AutoPart.brand
                ),
                selectinload(CustomerPriceListPublicationRule.targets)
                .selectinload(CustomerPriceListPublicationRuleTarget.target_autopart)
                .selectinload(AutoPart.brand),
                selectinload(CustomerPriceListPublicationRule.created_by_user),
                selectinload(CustomerPriceListPublicationRule.updated_by_user),
                _PUBLICATION_PRICE_SOURCE_LOAD,
            )
            .execution_options(populate_existing=True)
            .where(
                CustomerPriceListPublicationRule.id == rule_id,
                CustomerPriceListPublicationRule.config_id == config_id,
            )
        )
    ).scalar_one_or_none()


async def _validate_incoming_price_mailbox(session: AsyncSession, mailbox_id: int | None):
    if mailbox_id is None:
        return
    mailbox = await crud_email_account.get(session, mailbox_id)
    if not mailbox:
        raise HTTPException(
            status_code=400,
            detail="Selected mailbox for incoming pricelists not found",
        )
    purposes = [str(p).lower() for p in (mailbox.purposes or [])]
    if "prices_in" not in purposes:
        raise HTTPException(
            status_code=400,
            detail="Selected mailbox must have purpose prices_in",
        )


async def _validate_outgoing_price_mailbox(session: AsyncSession, mailbox_id: int | None):
    if mailbox_id is None:
        return
    mailbox = await crud_email_account.get(session, mailbox_id)
    if not mailbox:
        raise HTTPException(
            status_code=400,
            detail="Selected mailbox for outgoing pricelists not found",
        )
    purposes = [str(p).lower() for p in (mailbox.purposes or [])]
    allowed_purposes = {"prices_out", "orders_out", "orders_in"}
    if not any(purpose in allowed_purposes for purpose in purposes):
        raise HTTPException(
            status_code=400,
            detail=("Selected mailbox must have purpose " "prices_out, orders_out or orders_in"),
        )


async def _validate_outgoing_price_mailboxes(
    session: AsyncSession,
    mailbox_ids: list[int] | None,
) -> None:
    for mailbox_id in mailbox_ids or []:
        await _validate_outgoing_price_mailbox(session, mailbox_id)


async def _validate_supplier_response_mailbox(session: AsyncSession, mailbox_id: int | None):
    if mailbox_id is None:
        return
    mailbox = await crud_email_account.get(session, mailbox_id)
    if not mailbox:
        raise HTTPException(
            status_code=400,
            detail="Selected mailbox for supplier responses not found",
        )
    if not mailbox.is_active:
        raise HTTPException(
            status_code=400,
            detail="Selected mailbox for supplier responses is inactive",
        )


@router.post(
    "/providers/",
    tags=["providers"],
    status_code=status.HTTP_201_CREATED,
    summary="Создание поставщика",
    response_model=ProviderResponse,
)
async def create_provider(
    provider_in: ProviderCreate,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(get_current_user),
):
    if provider_in.order_schedule_enabled and not provider_in.order_schedule_times:
        raise HTTPException(status_code=400, detail="Укажите время отправки поставщику")
    if any((
        provider_in.one_c_contract_name,
        provider_in.one_c_contract_number,
        provider_in.one_c_contract_date,
        provider_in.one_c_contract_guid,
    )) and current_user.role != UserRole.ADMIN:
        raise HTTPException(
            status_code=403, detail="Договор 1С может задавать только администратор"
        )
    if (
        provider_in.inventory_policy.value != "original_goods" or provider_in.inventory_policy_note
    ) and current_user.role != UserRole.ADMIN:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Admin access required for inventory policy",
        )
    new_name = await change_brand_name(brand_name=provider_in.name)

    if not new_name or not new_name.strip():
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Name became empty after normalization. "
            "Please use Latin letters, numbers, spaces and .,_&()-",
        )
    provider_in.name = new_name
    existing_provider = await crud_provider.get_provider_or_none(
        provider=provider_in.name, session=session
    )
    if existing_provider:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Provider with name {provider_in.name} already exists.",
        )
    if provider_in.default_warehouse_id is None:
        default_warehouse = await ensure_default_warehouse(session)
        provider_in.default_warehouse_id = default_warehouse.id
    else:
        warehouse = await crud_warehouse.get_by_id(
            provider_in.default_warehouse_id,
            session,
        )
        if warehouse is None:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Default warehouse not found",
            )

    provider = await crud_provider.create(obj_in=provider_in, session=session)
    return ProviderResponse.model_validate(provider)


@router.get(
    "/providers/",
    tags=["providers"],
    status_code=status.HTTP_200_OK,
    summary="Список поставщиков",
    response_model=PaginatedProvidersResponse,
)
async def get_all_providers(
    session: AsyncSession = Depends(get_session),
    page: int = Query(1, ge=1, description="Номер страницы"),
    page_size: int = Query(10, ge=1, le=100, description="Количество элементов на странице"),
    search: Optional[str] = Query(None, description="Поиск по названию поставщика"),
    has_pricelist_config: Optional[bool] = Query(
        None, description="Фильтр: есть конфигурация прайса"
    ),
    has_active_pricelists: Optional[bool] = Query(
        None, description="Фильтр: есть активные прайс-листы"
    ),
    is_virtual: Optional[bool] = Query(None, description="Фильтр: виртуальный поставщик"),
    problem_only: bool = Query(False, description="Только с проблемными прайсами"),
    sort_by: Optional[str] = Query(
        None,
        description="Сортировка: price_activity, name или id",
    ),
    sort_dir: Optional[str] = Query(None, description="Направление сортировки: asc или desc"),
):
    """
    Получить список всех поставщиков с пагинацией и поиском.

    :param session:
    :param page: номер страницы (начинается с 1)
    :param page_size: количество поставщиков на странице (1-100)
    :param search: поиск по названию поставщика (необязательно)
    :return:
        - items: список поставщиков
        - page: текущая страница
        - page_size: размер страницы
        - total: общее количество поставщиков
        - pages: общее количество страниц
    """

    providers = await crud_provider.get_all(
        session=session,
        page=page,
        page_size=page_size,
        search=search,
        has_pricelist_config=has_pricelist_config,
        has_active_pricelists=has_active_pricelists,
        is_virtual=is_virtual,
        problem_only=problem_only,
        sort_by=sort_by,
        sort_dir=sort_dir,
    )
    return providers


@router.get(
    "/providers/{provider_id}/",
    tags=["providers"],
    status_code=status.HTTP_200_OK,
    summary="Поставщик по id",
    response_model=ProviderResponse,
)
async def get_provider(provider_id: int, session: AsyncSession = Depends(get_session)):
    provider = await crud_provider.get_by_id(provider_id=provider_id, session=session)
    if not provider:
        raise HTTPException(status_code=404, detail="Provider not found")
    return ProviderResponse.model_validate(provider)


@router.get(
    "/providers/{provider_id}/external-references",
    tags=["providers"],
    status_code=status.HTTP_200_OK,
    summary="Внешние связки поставщика",
    response_model=List[ProviderExternalReferenceOut],
)
async def list_provider_external_references(
    provider_id: int,
    session: AsyncSession = Depends(get_session),
):
    provider = await crud_provider.get_by_id(provider_id=provider_id, session=session)
    if not provider:
        raise HTTPException(status_code=404, detail="Provider not found")
    refs = await crud_provider.list_external_references(
        provider_id=provider_id,
        session=session,
    )
    return [ProviderExternalReferenceOut.model_validate(reference) for reference in refs]


@router.post(
    "/providers/{provider_id}/external-references",
    tags=["providers"],
    status_code=status.HTTP_201_CREATED,
    summary="Создать или обновить внешнюю связку поставщика",
    response_model=ProviderExternalReferenceOut,
)
async def upsert_provider_external_reference(
    provider_id: int,
    payload: ProviderExternalReferenceCreate,
    session: AsyncSession = Depends(get_session),
):
    provider = await crud_provider.get_by_id(provider_id=provider_id, session=session)
    if not provider:
        raise HTTPException(status_code=404, detail="Provider not found")
    try:
        reference = await crud_provider.upsert_external_reference(
            provider_id=provider_id,
            obj_in=payload,
            session=session,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except IntegrityError as exc:
        raise HTTPException(
            status_code=400,
            detail=(
                "Такая внешняя связка уже занята другим поставщиком. "
                "Проверьте supplier_id/supplier_name."
            ),
        ) from exc
    return ProviderExternalReferenceOut.model_validate(reference)


@router.patch(
    "/providers/{provider_id}/external-references/{reference_id}",
    tags=["providers"],
    status_code=status.HTTP_200_OK,
    summary="Обновить внешнюю связку поставщика",
    response_model=ProviderExternalReferenceOut,
)
async def update_provider_external_reference(
    provider_id: int,
    reference_id: int,
    payload: ProviderExternalReferenceUpdate,
    session: AsyncSession = Depends(get_session),
):
    provider = await crud_provider.get_by_id(provider_id=provider_id, session=session)
    if not provider:
        raise HTTPException(status_code=404, detail="Provider not found")
    try:
        reference = await crud_provider.update_external_reference(
            provider_id=provider_id,
            external_reference_id=reference_id,
            obj_in=payload,
            session=session,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except IntegrityError as exc:
        raise HTTPException(
            status_code=400,
            detail=(
                "Такая внешняя связка уже занята другим поставщиком. "
                "Проверьте supplier_id/supplier_name."
            ),
        ) from exc
    if reference is None:
        raise HTTPException(status_code=404, detail="Reference not found")
    return ProviderExternalReferenceOut.model_validate(reference)


@router.delete(
    "/providers/{provider_id}/external-references/{reference_id}",
    tags=["providers"],
    status_code=status.HTTP_200_OK,
    summary="Удалить внешнюю связку поставщика",
)
async def delete_provider_external_reference(
    provider_id: int,
    reference_id: int,
    session: AsyncSession = Depends(get_session),
):
    deleted = await crud_provider.delete_external_reference(
        provider_id=provider_id,
        external_reference_id=reference_id,
        session=session,
    )
    if not deleted:
        raise HTTPException(status_code=404, detail="Reference not found")
    return {"deleted": True}


@router.post(
    "/providers/{provider_id}/merge",
    tags=["providers"],
    status_code=status.HTTP_200_OK,
    summary="Объединить дубль поставщика с текущим",
    response_model=ProviderMergeResponse,
)
async def merge_provider_into_target(
    provider_id: int,
    payload: ProviderMergeRequest,
    session: AsyncSession = Depends(get_session),
):
    target = await crud_provider.get_by_id(provider_id=provider_id, session=session)
    if not target:
        raise HTTPException(status_code=404, detail="Target provider not found")
    source = await crud_provider.get_by_id(provider_id=payload.source_provider_id, session=session)
    if not source:
        raise HTTPException(status_code=404, detail="Source provider not found")
    try:
        merged = await crud_provider.merge_providers(
            source_provider_id=payload.source_provider_id,
            target_provider_id=provider_id,
            session=session,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return ProviderMergeResponse(
        merged=bool(merged),
        source_provider_id=payload.source_provider_id,
        target_provider_id=provider_id,
    )


@router.post(
    "/customers/{customer_id}/merge",
    tags=["customers"],
    status_code=status.HTTP_200_OK,
    summary="Объединить дубль клиента с текущим",
    response_model=CustomerMergeResponse,
)
async def merge_customer_into_target(
    customer_id: int,
    payload: CustomerMergeRequest,
    session: AsyncSession = Depends(get_session),
):
    """Объединяет дубль клиента с основной карточкой.

    Дубли появляются оттого, что карточку заводят руками и она же
    приезжает с сайта. Связанные записи переносятся на основную
    карточку, пустые её поля заполняются из дубля, дубль удаляется.
    """
    target = await crud_customer.get(session=session, obj_id=customer_id)
    if not target:
        raise HTTPException(status_code=404, detail="Клиент не найден")
    source = await crud_customer.get(session=session, obj_id=payload.source_customer_id)
    if not source:
        raise HTTPException(status_code=404, detail="Дубль клиента не найден")
    try:
        merged = await crud_customer.merge_customers(
            source_customer_id=payload.source_customer_id,
            target_customer_id=customer_id,
            session=session,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return CustomerMergeResponse(
        merged=bool(merged),
        source_customer_id=payload.source_customer_id,
        target_customer_id=customer_id,
    )


@router.get(
    "/providers/{provider_id}/full",
    tags=["providers"],
    status_code=status.HTTP_200_OK,
    summary="Поставщик по id",
    response_model=ProviderPageResponse,
)
async def get_provider_full(provider_id: int, session: AsyncSession = Depends(get_session)):
    result = await crud_provider.get_full_by_id(provider_id=provider_id, session=session)
    if result is None:
        raise HTTPException(status_code=404, detail="Provider not found")
    return result


@router.get(
    "/provider-configs/",
    tags=["providers"],
    status_code=status.HTTP_200_OK,
    summary="Список всех конфигураций прайсов поставщиков",
    response_model=List[ProviderPriceListConfigOption],
)
async def get_provider_config_options(
    session: AsyncSession = Depends(get_session),
):
    stmt = (
        select(ProviderPriceListConfig, Provider)
        .join(Provider, Provider.id == ProviderPriceListConfig.provider_id)
        .order_by(Provider.name.asc(), ProviderPriceListConfig.id.asc())
    )
    rows = (await session.execute(stmt)).all()
    return [
        ProviderPriceListConfigOption(
            id=config.id,
            provider_id=provider.id,
            provider_name=provider.name,
            name_price=config.name_price,
            is_own_price=bool(provider.is_own_price),
            autopurchase_blocked=bool(config.autopurchase_blocked),
        )
        for config, provider in rows
    ]


@router.delete(
    "/providers/{provider_id}/",
    tags=["providers"],
    summary="Удаление поставщика",
    status_code=status.HTTP_200_OK,
    response_model=ProviderResponse,
)
async def delete_provider(provider_id: int, session: AsyncSession = Depends(get_session)):
    provider = await crud_provider.get_by_id(provider_id=provider_id, session=session)
    if not provider:
        raise HTTPException(status_code=404, detail="Provider not found")

    return await crud_provider.remove(provider, session, commit=True)


@router.patch(
    "/providers/{provider_id}/",
    tags=["providers"],
    summary="Обновление поставщика",
    status_code=status.HTTP_200_OK,
    response_model=ProviderResponse,
)
async def update_provider(
    provider_id: int,
    provider_in: ProviderUpdate = Body(...),
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(get_current_user),
):
    if {"order_schedule_enabled", "order_schedule_times"} & provider_in.model_fields_set:
        existing_schedule_provider = await crud_provider.get_by_id(
            provider_id=provider_id, session=session
        )
        if existing_schedule_provider is not None:
            enabled = (
                provider_in.order_schedule_enabled
                if "order_schedule_enabled" in provider_in.model_fields_set
                else existing_schedule_provider.order_schedule_enabled
            )
            times = (
                provider_in.order_schedule_times
                if "order_schedule_times" in provider_in.model_fields_set
                else existing_schedule_provider.order_schedule_times
            )
            if enabled and not times:
                raise HTTPException(status_code=400, detail="Укажите время отправки поставщику")
    if (
        {"order_stub_enabled", "order_stub_email"} & provider_in.model_fields_set
        and current_user.role != UserRole.ADMIN
    ):
        raise HTTPException(
            status_code=403,
            detail="Заглушку отправки заказов может менять только администратор",
        )
    one_c_contract_fields = {
        "one_c_contract_name", "one_c_contract_number",
        "one_c_contract_date", "one_c_contract_guid",
    }
    if one_c_contract_fields & provider_in.model_fields_set and current_user.role != UserRole.ADMIN:
        raise HTTPException(
            status_code=403, detail="Договор 1С может задавать только администратор"
        )
    inventory_policy_fields = {
        "inventory_policy",
        "inventory_policy_note",
    }
    if (
        inventory_policy_fields.intersection(provider_in.model_fields_set)
        and current_user.role != UserRole.ADMIN
    ):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Admin access required for inventory policy",
        )
    if provider_in.default_warehouse_id is not None:
        warehouse = await crud_warehouse.get_by_id(
            provider_in.default_warehouse_id,
            session,
        )
        if warehouse is None:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Default warehouse not found",
            )
    updated_provider = await crud_provider.update_provider(
        provider_id=provider_id, obj_in=provider_in, session=session
    )
    if "is_own_price" in provider_in.model_fields_set and not bool(updated_provider.is_own_price):
        await _clear_order_insights_config_selection(
            session,
            provider_id=provider_id,
        )
        await session.commit()
        updated_provider = await crud_provider.get_by_id(
            provider_id=provider_id,
            session=session,
        )
    return ProviderResponse.model_validate(updated_provider)


def _provider_inventory_rule_options():
    return (
        joinedload(ProviderInventoryRoleRule.autopart).joinedload(AutoPart.brand),
        joinedload(ProviderInventoryRoleRule.created_by_user),
        joinedload(ProviderInventoryRoleRule.updated_by_user),
    )


def _serialize_provider_inventory_rule(
    rule: ProviderInventoryRoleRule,
) -> ProviderInventoryRoleRuleOut:
    autopart = rule.autopart
    brand = getattr(autopart, "brand", None)
    return ProviderInventoryRoleRuleOut(
        id=rule.id,
        provider_id=rule.provider_id,
        autopart_id=rule.autopart_id,
        autopart_oem=autopart.oem_number,
        autopart_brand=getattr(brand, "name", None),
        autopart_name=autopart.name,
        inventory_role=rule.inventory_role,
        reason=rule.reason,
        is_active=rule.is_active,
        created_by_name=getattr(rule.created_by_user, "name", None),
        updated_by_name=getattr(rule.updated_by_user, "name", None),
        created_at=rule.created_at,
        updated_at=rule.updated_at,
    )


async def _get_provider_inventory_rule(
    session: AsyncSession,
    *,
    provider_id: int,
    rule_id: int,
) -> ProviderInventoryRoleRule:
    stmt = (
        select(ProviderInventoryRoleRule)
        .where(
            ProviderInventoryRoleRule.id == rule_id,
            ProviderInventoryRoleRule.provider_id == provider_id,
        )
        .options(*_provider_inventory_rule_options())
    )
    rule = (await session.execute(stmt)).scalar_one_or_none()
    if rule is None:
        raise HTTPException(status_code=404, detail="Inventory role rule not found")
    return rule


@router.get(
    "/providers/{provider_id}/inventory-role-rules",
    tags=["providers"],
    response_model=list[ProviderInventoryRoleRuleOut],
)
async def list_provider_inventory_role_rules(
    provider_id: int,
    session: AsyncSession = Depends(get_session),
    _current_user: User = Depends(get_current_user),
):
    if await session.get(Provider, provider_id) is None:
        raise HTTPException(status_code=404, detail="Provider not found")
    stmt = (
        select(ProviderInventoryRoleRule)
        .where(ProviderInventoryRoleRule.provider_id == provider_id)
        .options(*_provider_inventory_rule_options())
        .order_by(
            ProviderInventoryRoleRule.is_active.desc(),
            ProviderInventoryRoleRule.updated_at.desc(),
        )
    )
    rules = (await session.execute(stmt)).scalars().unique().all()
    return [_serialize_provider_inventory_rule(rule) for rule in rules]


@router.post(
    "/providers/{provider_id}/inventory-role-rules",
    tags=["providers"],
    response_model=ProviderInventoryRoleRuleOut,
    status_code=status.HTTP_201_CREATED,
)
async def create_provider_inventory_role_rule(
    provider_id: int,
    payload: ProviderInventoryRoleRuleCreate,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(require_admin),
):
    if await session.get(Provider, provider_id) is None:
        raise HTTPException(status_code=404, detail="Provider not found")
    if await session.get(AutoPart, payload.autopart_id) is None:
        raise HTTPException(status_code=404, detail="AutoPart not found")
    duplicate = (
        await session.execute(
            select(ProviderInventoryRoleRule.id).where(
                ProviderInventoryRoleRule.provider_id == provider_id,
                ProviderInventoryRoleRule.autopart_id == payload.autopart_id,
            )
        )
    ).scalar_one_or_none()
    if duplicate is not None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Для этой номенклатуры уже существует правило",
        )
    rule = ProviderInventoryRoleRule(
        provider_id=provider_id,
        created_by_user_id=current_user.id,
        updated_by_user_id=current_user.id,
        **payload.model_dump(),
    )
    session.add(rule)
    try:
        await session.commit()
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Для этой номенклатуры уже существует правило",
        ) from exc
    rule = await _get_provider_inventory_rule(
        session,
        provider_id=provider_id,
        rule_id=rule.id,
    )
    return _serialize_provider_inventory_rule(rule)


@router.patch(
    "/providers/{provider_id}/inventory-role-rules/{rule_id}",
    tags=["providers"],
    response_model=ProviderInventoryRoleRuleOut,
)
async def update_provider_inventory_role_rule(
    provider_id: int,
    rule_id: int,
    payload: ProviderInventoryRoleRuleUpdate,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(require_admin),
):
    rule = await _get_provider_inventory_rule(
        session,
        provider_id=provider_id,
        rule_id=rule_id,
    )
    for field, value in payload.model_dump(exclude_unset=True).items():
        setattr(rule, field, value)
    rule.updated_by_user_id = current_user.id
    rule.updated_at = now_moscow()
    await session.commit()
    rule = await _get_provider_inventory_rule(
        session,
        provider_id=provider_id,
        rule_id=rule_id,
    )
    return _serialize_provider_inventory_rule(rule)


@router.delete(
    "/providers/{provider_id}/inventory-role-rules/{rule_id}",
    tags=["providers"],
    status_code=status.HTTP_204_NO_CONTENT,
)
async def delete_provider_inventory_role_rule(
    provider_id: int,
    rule_id: int,
    session: AsyncSession = Depends(get_session),
    _current_user: User = Depends(require_admin),
):
    rule = await _get_provider_inventory_rule(
        session,
        provider_id=provider_id,
        rule_id=rule_id,
    )
    await session.delete(rule)
    await session.commit()


@router.post(
    "/customers/",
    tags=["customers"],
    status_code=status.HTTP_201_CREATED,
    summary="Создание покупателя",
    response_model=CustomerResponse,
)
async def create_customer(
    customer_in: CustomerCreate, session: AsyncSession = Depends(get_session)
):
    normalized_name = await change_customer_name(customer_in.name)
    if not normalized_name or not normalized_name.strip():
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Name must not be empty after normalization.",
        )
    customer_in.name = normalized_name
    await _validate_customer_unique_fields(session, customer_in.model_dump())
    try:
        customer = await crud_customer.create(obj_in=customer_in, session=session)
    except IntegrityError as e:
        await session.rollback()
        error_message = str(e.orig)
        if ("duplicate key value violates " 'unique constraint "client_name_key"') in error_message:
            await _validate_customer_unique_fields(
                session,
                {"name": customer_in.name},
            )
        elif (
            "duplicate key value violates " 'unique constraint "ix_client_email_contact"'
        ) in error_message:
            await _validate_customer_unique_fields(
                session,
                {"email_contact": customer_in.email_contact},
            )
        elif (
            "duplicate key value violates " 'unique constraint "ix_customer_email_outgoing_price"'
        ) in error_message:
            await _validate_customer_unique_fields(
                session,
                {"email_outgoing_price": customer_in.email_outgoing_price},
            )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail={
                "code": "CUSTOMER_SAVE_DATABASE_ERROR",
                "message": (
                    "База данных отклонила сохранение клиента. "
                    "Проверьте уникальность названия и email."
                ),
            },
        ) from e
    return CustomerResponse(
        id=customer.id,
        name=customer.name,
        legal_name=customer.legal_name,
        description=customer.description,
        email_contact=customer.email_contact,
        comment=customer.comment,
        label_name=customer.label_name,
        email_outgoing_price=customer.email_outgoing_price,
        type_prices=customer.type_prices,
        customer_price_lists=[],
        pricelist_configs=[],
    )


@router.get(
    "/customers/summary/",
    tags=["customers"],
    status_code=status.HTTP_200_OK,
    summary="Список покупателей (кратко)",
    response_model=PaginatedCustomersResponse,
)
async def get_customers_summary(
    page: int = Query(1, ge=1, description="Номер страницы"),
    page_size: int = Query(20, ge=1, le=200, description="Количество элементов на странице"),
    search: Optional[str] = Query(None, description="Поиск по имени клиента"),
    type_prices: Optional[TYPE_PRICES] = Query(None, description="Фильтр по типу цен"),
    customer_group: Optional[Literal["wholesale", "retail"]] = Query(
        None, description="Группа клиентов: retail включает Retail и Cash"
    ),
    has_price_lists: Optional[bool] = Query(None, description="Фильтр: есть прайс-листы"),
    has_pricelist_configs: Optional[bool] = Query(
        None, description="Фильтр: есть конфигурации прайс-листов"
    ),
    include_counts: bool = Query(
        True,
        description=(
            "Добавлять счётчики прайс-листов, конфигураций и источников. "
            "Отключение ускоряет справочники выбора клиента."
        ),
    ),
    sort_by: Optional[str] = Query(
        None,
        description=(
            "Сортировка: name, id, price_lists_count, "
            "pricelist_configs_count, pricelist_sources_count"
        ),
    ),
    sort_dir: Optional[str] = Query(None, description="Направление сортировки: asc или desc"),
    session: AsyncSession = Depends(get_session),
):
    counts_required = (
        include_counts
        or has_price_lists is not None
        or has_pricelist_configs is not None
        or sort_by in {
            "price_lists_count",
            "pricelist_configs_count",
            "pricelist_sources_count",
        }
    )

    base_columns = (
        Customer.id.label("id"),
        Customer.name.label("name"),
        Customer.email_outgoing_price.label("email_outgoing_price"),
        Customer.email_contact.label("email_contact"),
        Customer.type_prices.label("type_prices"),
    )
    price_lists_count = None
    configs_count = None
    sources_count = None

    if counts_required:
        pricelist_counts = (
            select(
                CustomerPriceList.customer_id.label("customer_id"),
                func.count(CustomerPriceList.id).label("price_lists_count"),
            )
            .group_by(CustomerPriceList.customer_id)
            .subquery()
        )
        config_counts = (
            select(
                CustomerPriceListConfig.customer_id.label("customer_id"),
                func.count(CustomerPriceListConfig.id).label("configs_count"),
            )
            .group_by(CustomerPriceListConfig.customer_id)
            .subquery()
        )
        source_counts = (
            select(
                CustomerPriceListConfig.customer_id.label("customer_id"),
                func.count(CustomerPriceListSource.id).label("sources_count"),
            )
            .join(
                CustomerPriceListSource,
                CustomerPriceListSource.customer_config_id == CustomerPriceListConfig.id,
                isouter=True,
            )
            .group_by(CustomerPriceListConfig.customer_id)
            .subquery()
        )
        price_lists_count = func.coalesce(pricelist_counts.c.price_lists_count, 0)
        configs_count = func.coalesce(config_counts.c.configs_count, 0)
        sources_count = func.coalesce(source_counts.c.sources_count, 0)
        stmt = (
            select(
                *base_columns,
                price_lists_count.label("price_lists_count"),
                configs_count.label("pricelist_configs_count"),
                sources_count.label("pricelist_sources_count"),
            )
            .outerjoin(pricelist_counts, pricelist_counts.c.customer_id == Customer.id)
            .outerjoin(config_counts, config_counts.c.customer_id == Customer.id)
            .outerjoin(source_counts, source_counts.c.customer_id == Customer.id)
        )
    else:
        stmt = select(*base_columns)

    if search:
        stmt = stmt.where(Customer.name.ilike(f"%{search}%"))
    if customer_group == "wholesale":
        stmt = stmt.where(Customer.type_prices == TYPE_PRICES.WHOLESALE)
    elif customer_group == "retail":
        stmt = stmt.where(
            Customer.type_prices.in_((TYPE_PRICES.RETAIL, TYPE_PRICES.CASH))
        )
    elif type_prices:
        stmt = stmt.where(Customer.type_prices == type_prices)
    if has_price_lists is not None and price_lists_count is not None:
        if has_price_lists:
            stmt = stmt.where(price_lists_count > 0)
        else:
            stmt = stmt.where(price_lists_count == 0)
    if has_pricelist_configs is not None and configs_count is not None:
        if has_pricelist_configs:
            stmt = stmt.where(configs_count > 0)
        else:
            stmt = stmt.where(configs_count == 0)

    count_stmt = select(func.count()).select_from(stmt.subquery())
    total = (await session.execute(count_stmt)).scalar_one()
    if total == 0:
        return PaginatedCustomersResponse(
            items=[], page=page, page_size=page_size, total=0, pages=0
        )

    sort_map = {
        "name": Customer.name,
        "id": Customer.id,
    }
    if counts_required:
        sort_map.update({
            "price_lists_count": price_lists_count,
            "pricelist_configs_count": configs_count,
            "pricelist_sources_count": sources_count,
        })
    sort_column = sort_map.get(sort_by) or Customer.name
    sort_direction = (sort_dir or "asc").lower()
    order_clause = sort_column.asc() if sort_direction != "desc" else sort_column.desc()

    stmt = stmt.order_by(order_clause)
    stmt = stmt.offset((page - 1) * page_size).limit(page_size)
    result = await session.execute(stmt)
    rows = result.mappings().all()
    items = [CustomerListSummary(**row) for row in rows]
    pages = ceil(total / page_size)

    return PaginatedCustomersResponse(
        items=items,
        page=page,
        page_size=page_size,
        total=total,
        pages=pages,
    )


@router.get(
    "/customers/",
    tags=["customers"],
    status_code=status.HTTP_200_OK,
    summary="Список покупатель",
    response_model=List[CustomerResponse],
)
async def get_all_customer(session: AsyncSession = Depends(get_session)):
    """Список клиентов без позиций прайс-листов.

    Раньше сюда подгружались все позиции всех прайс-листов каждого клиента
    (сотни тысяч строк): один такой запрос занимал единственный рабочий
    процесс на минуты, и вставали все страницы. Теперь у прайс-листа
    ``autoparts`` пустой; позиции отдаёт запрос конкретного клиента.
    """
    result = await session.execute(
        select(Customer).options(
            selectinload(Customer.customer_price_lists),
            selectinload(Customer.pricelist_configs).selectinload(CustomerPriceListConfig.sources),
        )
    )
    customers = result.scalars().all()
    customer_responses = []

    for customer in customers:
        customer_price_lists = [
            CustomerPriceListResponse(
                id=cpl.id,
                date=cpl.date,
                customer_id=cpl.customer_id,
                autoparts=[],
            )
            for cpl in customer.customer_price_lists
        ]

        # Create CustomerResponse instance
        customer_data = CustomerResponse(
            id=customer.id,
            name=customer.name,
            legal_name=customer.legal_name,
            description=customer.description,
            email_contact=customer.email_contact,
            comment=customer.comment,
            label_name=customer.label_name,
            email_outgoing_price=customer.email_outgoing_price,
            type_prices=customer.type_prices,
            customer_price_lists=customer_price_lists,
            pricelist_configs=[
                CustomerPriceListConfigSummary(
                    id=config.id,
                    name=config.name,
                    sources_count=len(config.sources or []),
                    schedule_days=config.schedule_days or [],
                    schedule_times=config.schedule_times or [],
                    is_active=bool(config.is_active),
                )
                for config in (customer.pricelist_configs or [])
            ],
        )
        customer_responses.append(customer_data)
    return customer_responses


def build_customer_response_short(customer: Customer) -> CustomerResponseShort:
    customer_price_lists_short = [
        CustomerPriceListResponseShort(
            id=cpl.id,
            date=cpl.date,
            autoparts_count=len(cpl.autopart_associations),
        )
        for cpl in customer.customer_price_lists
    ]

    return CustomerResponseShort(
        order_reply_mode=getattr(customer, "order_reply_mode", None),
        dispatch_calendar=getattr(customer, "dispatch_calendar", None),
        id=customer.id,
        name=customer.name,
        legal_name=customer.legal_name,
        inn=customer.inn,
        kpp=customer.kpp,
        legal_address=customer.legal_address,
        postal_address=customer.postal_address,
        company_type=customer.company_type,
        phone=customer.phone,
        additional_phone=customer.additional_phone,
        vat_rate=customer.vat_rate,
        bank_bik=customer.bank_bik,
        bank_name=customer.bank_name,
        bank_city=customer.bank_city,
        bank_account=customer.bank_account,
        correspondent_account=customer.correspondent_account,
        registration_source=customer.registration_source,
        description=customer.description,
        email_contact=customer.email_contact,
        comment=customer.comment,
        label_name=customer.label_name,
        email_outgoing_price=customer.email_outgoing_price,
        type_prices=customer.type_prices,
        credit_control_mode=customer.credit_control_mode or "off",
        credit_limit=customer.credit_limit,
        payment_terms_days=customer.payment_terms_days or 0,
        return_window_days=customer.return_window_days,
        company_profile_id=customer.company_profile_id,
        external_references=[
            CustomerExternalReferenceOut.model_validate(reference)
            for reference in (customer.external_references or [])
        ],
        customer_price_lists=customer_price_lists_short,
    )


CUSTOMER_PRICE_LIST_COUNT_LIMIT = 10


async def build_customer_response_short_aggregated(
    customer: Customer, session: AsyncSession
) -> CustomerResponseShort:
    # Прайсы клиента ежедневные и по ~90 тысяч строк каждый: считать строки
    # во всех сразу — десятки миллионов записей, из-за чего карточка клиента
    # не загружалась и не сохранялась (таймаут). Количество считаем только
    # для самых свежих прайсов.
    price_list_rows = (
        await session.execute(
            select(CustomerPriceList.id, CustomerPriceList.date)
            .where(CustomerPriceList.customer_id == customer.id)
            .order_by(CustomerPriceList.date.desc(), CustomerPriceList.id.desc())
        )
    ).all()
    counted_ids = [row.id for row in price_list_rows[:CUSTOMER_PRICE_LIST_COUNT_LIMIT]]
    counts_by_id: dict[int, int] = {}
    if counted_ids:
        counts_by_id = dict(
            (
                await session.execute(
                    select(
                        CustomerPriceListAutoPartAssociation.customerpricelist_id,
                        func.count(),
                    )
                    .where(
                        CustomerPriceListAutoPartAssociation.customerpricelist_id.in_(
                            counted_ids
                        )
                    )
                    .group_by(CustomerPriceListAutoPartAssociation.customerpricelist_id)
                )
            ).all()
        )

    customer_price_lists_short = [
        CustomerPriceListResponseShort(
            id=row.id,
            date=row.date,
            autoparts_count=(
                int(counts_by_id.get(row.id, 0)) if row.id in counted_ids else None
            ),
        )
        for row in price_list_rows
    ]

    return CustomerResponseShort(
        order_reply_mode=getattr(customer, "order_reply_mode", None),
        dispatch_calendar=getattr(customer, "dispatch_calendar", None),
        id=customer.id,
        name=customer.name,
        legal_name=customer.legal_name,
        inn=customer.inn,
        kpp=customer.kpp,
        legal_address=customer.legal_address,
        postal_address=customer.postal_address,
        company_type=customer.company_type,
        phone=customer.phone,
        additional_phone=customer.additional_phone,
        vat_rate=customer.vat_rate,
        bank_bik=customer.bank_bik,
        bank_name=customer.bank_name,
        bank_city=customer.bank_city,
        bank_account=customer.bank_account,
        correspondent_account=customer.correspondent_account,
        registration_source=customer.registration_source,
        description=customer.description,
        email_contact=customer.email_contact,
        comment=customer.comment,
        label_name=customer.label_name,
        email_outgoing_price=customer.email_outgoing_price,
        type_prices=customer.type_prices,
        credit_control_mode=customer.credit_control_mode or "off",
        credit_limit=customer.credit_limit,
        payment_terms_days=customer.payment_terms_days or 0,
        return_window_days=customer.return_window_days,
        company_profile_id=customer.company_profile_id,
        external_references=[
            CustomerExternalReferenceOut.model_validate(reference)
            for reference in (customer.external_references or [])
        ],
        customer_price_lists=customer_price_lists_short,
    )


def build_customer_source_response(
    source,
) -> CustomerPriceListSourceResponse:
    provider_config = getattr(source, "provider_config", None)
    provider = getattr(provider_config, "provider", None) if provider_config else None

    return CustomerPriceListSourceResponse(
        id=source.id,
        provider_config_id=source.provider_config_id,
        provider_id=getattr(provider, "id", None),
        provider_name=getattr(provider, "name", None),
        provider_config_name=getattr(provider_config, "name_price", None),
        provider_mailing_included_brands=(
            getattr(provider_config, "mailing_included_brands", None) or []
        ),
        is_own_price=bool(getattr(provider, "is_own_price", False)),
        enabled=bool(source.enabled),
        markup=source.markup,
        mask_price_quantity=bool(getattr(source, "mask_price_quantity", False)),
        brand_markups=source.brand_markups or {},
        brand_filters=source.brand_filters or {},
        position_filters=source.position_filters or {},
        min_price=source.min_price,
        max_price=source.max_price,
        min_quantity=source.min_quantity,
        max_quantity=source.max_quantity,
        additional_filters=source.additional_filters or {},
    )


@router.get(
    "/customers/{customer_id}/",
    tags=["customers"],
    status_code=status.HTTP_200_OK,
    summary="Покупатель по id",
    response_model=CustomerResponseShort,
)
async def get_customer(customer_id: int, session: AsyncSession = Depends(get_session)):
    result = await session.execute(
        select(Customer)
        .options(selectinload(Customer.external_references))
        .where(Customer.id == customer_id)
    )
    customer = result.scalars().first()
    if not customer:
        raise HTTPException(status_code=404, detail="Customer not found")

    return await build_customer_response_short_aggregated(customer, session)


@router.delete(
    "/customers/{customer_id}/",
    tags=["customers"],
    summary="Удаление покупателя",
    status_code=status.HTTP_200_OK,
    response_model=CustomerResponse,
)
async def delete_customer(customer_id: int, session: AsyncSession = Depends(get_session)):
    customer = await crud_customer.get_by_id(customer_id=customer_id, session=session)
    if not customer:
        raise HTTPException(status_code=404, detail="Customer not found")

    return await crud_customer.remove(customer, session, commit=True)


@router.patch(
    "/customers/{customer_id}/",
    tags=["customers"],
    summary="Обновление покупателя",
    status_code=status.HTTP_200_OK,
    response_model=CustomerResponseShort,
)
async def update_customer(
    customer_id: int,
    customer_in: CustomerUpdate = Body(...),
    session: AsyncSession = Depends(get_session),
):
    customer_db = await crud_customer.get_by_id(customer_id=customer_id, session=session)
    if not customer_db:
        raise HTTPException(status_code=404, detail="Customer not found")

    update_data = customer_in.model_dump(exclude_unset=True)

    if not update_data:
        raise HTTPException(status_code=404, detail="No data customer to update.")

    await _validate_customer_unique_fields(
        session,
        update_data,
        exclude_customer_id=customer_id,
    )

    try:
        updated_customer = await crud_customer.update(
            db_obj=customer_db, obj_in=update_data, session=session
        )
    except IntegrityError as e:
        await session.rollback()
        error_message = str(e.orig)
        if ("duplicate key value violates " 'unique constraint "client_name_key"') in error_message:
            await _validate_customer_unique_fields(
                session,
                {"name": update_data.get("name")},
                exclude_customer_id=customer_id,
            )
        if (
            "duplicate key value violates " 'unique constraint "ix_client_email_contact"'
        ) in error_message:
            await _validate_customer_unique_fields(
                session,
                {"email_contact": update_data.get("email_contact")},
                exclude_customer_id=customer_id,
            )
        if (
            "duplicate key value violates " 'unique constraint "ix_customer_email_outgoing_price"'
        ) in error_message:
            await _validate_customer_unique_fields(
                session,
                {"email_outgoing_price": update_data.get("email_outgoing_price")},
                exclude_customer_id=customer_id,
            )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail={
                "code": "CUSTOMER_SAVE_DATABASE_ERROR",
                "message": (
                    "База данных отклонила сохранение клиента. "
                    "Проверьте уникальность названия и email."
                ),
            },
        ) from e
    await session.commit()
    result = await session.execute(select(Customer).where(Customer.id == customer_id))
    updated_customer = result.scalars().first()
    if not updated_customer:
        raise HTTPException(status_code=404, detail="Customer not found after update.")

    return await build_customer_response_short_aggregated(updated_customer, session)


@router.post(
    "/providers/{provider_id}/pricelist-config/",
    tags=["providers", "pricelist-config"],
    status_code=status.HTTP_201_CREATED,
    summary="Create new price list parsing parameters for a provider",
    response_model=ProviderPriceListConfigOut,
)
async def set_provider_pricelist_config(
    provider_id: int,
    config_in: ProviderPriceListConfigCreate,
    session: AsyncSession = Depends(get_session),
):
    # Проверяем, что провайдер существует
    provider = await crud_provider.get_by_id(provider_id=provider_id, session=session)
    if not provider:
        raise HTTPException(status_code=404, detail="Provider not found")
    _validate_order_insights_config_selection(
        provider=provider,
        use_for_order_insights=bool(config_in.use_for_order_insights),
        is_active=bool(config_in.is_active),
    )
    await _validate_incoming_price_mailbox(session, config_in.incoming_email_account_id)
    create_payload = config_in.model_dump()
    create_payload["exclude_positions"] = await _canonicalize_pricelist_exclude_positions(
        session,
        create_payload.get("exclude_positions"),
    )
    config_in = ProviderPriceListConfigCreate.model_validate(create_payload)

    new_config = await crud_provider_pricelist_config.create(
        provider_id=provider_id, config_in=config_in, session=session
    )
    if new_config.use_for_order_insights:
        await _clear_order_insights_config_selection(
            session,
            exclude_config_id=new_config.id,
        )
        await session.commit()
        await session.refresh(new_config)
    return ProviderPriceListConfigOut.model_validate(new_config)


@router.patch(
    "/providers/{provider_id}/pricelist-config/{config_id}/",
    tags=["providers", "pricelist-config"],
    status_code=status.HTTP_200_OK,
    summary="Update price list parsing parameters for a provider by config id",
    response_model=ProviderPriceListConfigOut,
)
async def update_provider_pricelist_config(
    provider_id: int,
    config_id: int,
    config_in: ProviderPriceListConfigUpdate,
    session: AsyncSession = Depends(get_session),
):
    # Проверяем, что провайдер существует
    provider = await crud_provider.get_by_id(provider_id=provider_id, session=session)
    if not provider:
        raise HTTPException(status_code=404, detail="Provider not found")
    provider_config = await crud_provider_pricelist_config.get_by_id(
        config_id=config_id, session=session
    )
    if not provider_config:
        raise HTTPException(
            status_code=404,
            detail=f"Config for provider {provider.name} not found",
        )
    if (
        "incoming_email_account_id" in config_in.model_fields_set
        and config_in.incoming_email_account_id is not None
    ):
        await _validate_incoming_price_mailbox(session, config_in.incoming_email_account_id)
    previous_mailbox_id = provider_config.incoming_email_account_id
    should_reset_last_uid = (
        "incoming_email_account_id" in config_in.model_fields_set
        and config_in.incoming_email_account_id != previous_mailbox_id
    )
    update_payload = config_in.model_dump(exclude_unset=True)
    if "exclude_positions" in update_payload:
        update_payload["exclude_positions"] = (
            await _canonicalize_pricelist_exclude_positions(
                session,
                update_payload.get("exclude_positions"),
            )
        )
    if update_payload.get("is_active") is False:
        update_payload["use_for_order_insights"] = False
    next_use_for_order_insights = bool(
        update_payload.get(
            "use_for_order_insights",
            provider_config.use_for_order_insights,
        )
    )
    next_is_active = bool(update_payload.get("is_active", provider_config.is_active))
    _validate_order_insights_config_selection(
        provider=provider,
        use_for_order_insights=next_use_for_order_insights,
        is_active=next_is_active,
    )
    update_config = await crud_provider_pricelist_config.update(
        db_obj=provider_config, obj_in=update_payload, session=session
    )
    if should_reset_last_uid:
        await set_last_uid(
            provider_id=provider_id,
            last_uid=0,
            session=session,
            provider_config_id=config_id,
        )
        logger.info(
            "Reset last_uid for provider_config_id=%s after mailbox change " "%s -> %s",
            config_id,
            previous_mailbox_id,
            config_in.incoming_email_account_id,
        )
    if update_config.use_for_order_insights:
        await _clear_order_insights_config_selection(
            session,
            exclude_config_id=update_config.id,
        )
        await session.commit()
        await session.refresh(update_config)
    return ProviderPriceListConfigOut.model_validate(update_config)


@router.post(
    "/providers/pricelist-config/exclude-positions/parse",
    tags=["providers", "pricelist-config"],
    status_code=status.HTTP_200_OK,
    summary="Parse exclude positions file for provider pricelist config",
)
async def parse_provider_pricelist_excludes(
    file: UploadFile = File(...),
    session: AsyncSession = Depends(get_session),
):
    filename = file.filename or ""
    if "." not in filename:
        raise HTTPException(status_code=400, detail="File extension is required")
    extension = filename.rsplit(".", 1)[-1].lower()
    file_content = await file.read()
    try:
        items = await asyncio.to_thread(parse_exclude_positions_file, extension, file_content)
        items = await _canonicalize_pricelist_exclude_positions(session, items)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid exclude file.")
    return {"items": items}


@router.get(
    "/providers/{provider_id}/pricelist-config/",
    tags=["providers", "pricelist-config"],
    status_code=status.HTTP_200_OK,
    summary="Get list with price lists parsing parameters for provider",
    response_model=List[ProviderPriceListConfigOut],
)
async def get_provider_pricelist_configs(
    provider_id: int, session: AsyncSession = Depends(get_session)
):
    # Check if the provider exists
    provider = await crud_provider.get_by_id(provider_id=provider_id, session=session)
    if not provider:
        raise HTTPException(status_code=404, detail="Provider not found")

    # Check if a config already exists
    existing_configs = await crud_provider_pricelist_config.get_configs(
        provider_id=provider_id, session=session
    )

    if not existing_configs:
        raise HTTPException(status_code=404, detail="Config provider not found")
    return [
        ProviderPriceListConfigOut.model_validate(existing_config)
        for existing_config in existing_configs
    ]


@router.get(
    "/providers/{provider_id}/pricelist-intake-problems/",
    tags=["providers", "pricelist-config"],
    status_code=status.HTTP_200_OK,
    summary="Почему конфигурации поставщика остались без прайса",
    response_model=List[ProviderPricelistIntakeProblem],
)
async def get_provider_pricelist_intake_problems(
    provider_id: int,
    session: AsyncSession = Depends(get_session),
):
    provider = await crud_provider.get_by_id(provider_id=provider_id, session=session)
    if not provider:
        raise HTTPException(status_code=404, detail="Provider not found")
    rows = await provider_config_intake_problems(session, provider_id)
    return [ProviderPricelistIntakeProblem.model_validate(row) for row in rows]


@router.get(
    "/providers/{provider_id}/pricelist-config/{config_id}/",
    tags=["providers", "pricelist-config"],
    status_code=status.HTTP_200_OK,
    summary="Get price list parsing parameters for provider",
    response_model=ProviderPriceListConfigOut,
)
async def get_provider_pricelist_config(
    provider_id: int,
    config_id: int,
    session: AsyncSession = Depends(get_session),
):
    provider = await crud_provider.get_by_id(provider_id=provider_id, session=session)
    if not provider:
        raise HTTPException(status_code=404, detail=f"Provider not found for id {provider_id}")
    provider_config = await crud_provider_pricelist_config.get_by_id(
        config_id=config_id, session=session
    )
    if not provider_config:
        raise HTTPException(
            status_code=404,
            detail=f"Configuration for provider {provider.name} " f"not found",
        )
    return ProviderPriceListConfigOut.model_validate(provider_config)


@router.post(
    "/providers/{provider_id}/supplier-response-config/",
    tags=["providers", "supplier-response-config"],
    status_code=status.HTTP_201_CREATED,
    summary="Create supplier response configuration",
    response_model=SupplierResponseConfigOut,
)
async def create_supplier_response_config(
    provider_id: int,
    config_in: SupplierResponseConfigCreate,
    session: AsyncSession = Depends(get_session),
):
    provider = await crud_provider.get_by_id(
        provider_id=provider_id,
        session=session,
    )
    if not provider:
        raise HTTPException(status_code=404, detail="Provider not found")
    await _validate_supplier_response_mailbox(
        session,
        config_in.inbox_email_account_id,
    )
    created = await crud_supplier_response_config.create(
        provider_id=provider_id,
        config_in=config_in,
        session=session,
    )
    return SupplierResponseConfigOut.model_validate(created)


@router.patch(
    "/providers/{provider_id}/supplier-response-config/{config_id}/",
    tags=["providers", "supplier-response-config"],
    status_code=status.HTTP_200_OK,
    summary="Update supplier response configuration",
    response_model=SupplierResponseConfigOut,
)
async def update_supplier_response_config(
    provider_id: int,
    config_id: int,
    config_in: SupplierResponseConfigUpdate,
    session: AsyncSession = Depends(get_session),
):
    provider = await crud_provider.get_by_id(
        provider_id=provider_id,
        session=session,
    )
    if not provider:
        raise HTTPException(status_code=404, detail="Provider not found")
    config = await crud_supplier_response_config.get_by_id(config_id, session)
    if not config or config.provider_id != provider_id:
        raise HTTPException(
            status_code=404,
            detail="Supplier response configuration not found for provider",
        )
    if (
        "inbox_email_account_id" in config_in.model_fields_set
        and config_in.inbox_email_account_id is not None
    ):
        await _validate_supplier_response_mailbox(
            session,
            config_in.inbox_email_account_id,
        )
    updated = await crud_supplier_response_config.update(
        db_obj=config,
        obj_in=config_in,
        session=session,
    )
    return SupplierResponseConfigOut.model_validate(updated)


@router.get(
    "/providers/{provider_id}/supplier-response-config/",
    tags=["providers", "supplier-response-config"],
    status_code=status.HTTP_200_OK,
    summary="List supplier response configurations for provider",
    response_model=List[SupplierResponseConfigOut],
)
async def list_supplier_response_configs(
    provider_id: int,
    session: AsyncSession = Depends(get_session),
):
    provider = await crud_provider.get_by_id(
        provider_id=provider_id,
        session=session,
    )
    if not provider:
        raise HTTPException(status_code=404, detail="Provider not found")
    configs = await crud_supplier_response_config.get_configs(
        provider_id=provider_id,
        session=session,
    )
    return [SupplierResponseConfigOut.model_validate(cfg) for cfg in configs]


@router.get(
    "/providers/{provider_id}/supplier-response-config/{config_id}/",
    tags=["providers", "supplier-response-config"],
    status_code=status.HTTP_200_OK,
    summary="Get supplier response configuration by id",
    response_model=SupplierResponseConfigOut,
)
async def get_supplier_response_config(
    provider_id: int,
    config_id: int,
    session: AsyncSession = Depends(get_session),
):
    provider = await crud_provider.get_by_id(
        provider_id=provider_id,
        session=session,
    )
    if not provider:
        raise HTTPException(status_code=404, detail="Provider not found")
    config = await crud_supplier_response_config.get_by_id(config_id, session)
    if not config or config.provider_id != provider_id:
        raise HTTPException(
            status_code=404,
            detail="Supplier response configuration not found for provider",
        )
    return SupplierResponseConfigOut.model_validate(config)


@router.post(
    "/providers/{provider_id}/supplier-response-config/{config_id}/check-now",
    tags=["providers", "supplier-response-config"],
    status_code=status.HTTP_200_OK,
    summary="Process inbox for selected supplier response configuration",
    response_model=SupplierResponseProcessResult,
)
async def check_supplier_response_config_now(
    provider_id: int,
    config_id: int,
    date_from: Optional[date] = None,
    date_to: Optional[date] = None,
    session: AsyncSession = Depends(get_session),
):
    logger.info(
        (
            "Manual supplier response check requested: "
            "provider_id=%s config_id=%s date_from=%s date_to=%s"
        ),
        provider_id,
        config_id,
        date_from,
        date_to,
    )
    provider = await crud_provider.get_by_id(
        provider_id=provider_id,
        session=session,
    )
    if not provider:
        raise HTTPException(status_code=404, detail="Provider not found")
    config = await crud_supplier_response_config.get_by_id(config_id, session)
    if not config or config.provider_id != provider_id:
        raise HTTPException(
            status_code=404,
            detail="Supplier response configuration not found for provider",
        )
    result = await process_supplier_response_messages(
        session=session,
        provider_id=provider_id,
        supplier_response_config_id=config_id,
        date_from=date_from,
        date_to=date_to,
    )
    logger.info(
        (
            "Manual supplier response check finished: "
            "provider_id=%s config_id=%s fetched=%s processed=%s "
            "recognized=%s unresolved=%s created_receipts=%s "
            "updated_receipts=%s posted_receipts=%s"
        ),
        provider_id,
        config_id,
        result.get("fetched_messages", 0),
        result.get("processed_messages", 0),
        result.get("recognized_positions", 0),
        result.get("unresolved_positions", 0),
        result.get("created_receipts", 0),
        result.get("updated_receipts", 0),
        result.get("posted_receipts", 0),
    )
    return SupplierResponseProcessResult(**result)


@router.get(
    ("/providers/{provider_id}/supplier-response-config/" "{config_id}/import-errors"),
    tags=["providers", "supplier-response-config"],
    status_code=status.HTTP_200_OK,
    summary="List supplier response import errors for selected configuration",
    response_model=List[SupplierResponseImportErrorItem],
)
async def list_supplier_response_config_import_errors(
    provider_id: int,
    config_id: int,
    limit: int = Query(50, ge=1, le=200),
    session: AsyncSession = Depends(get_session),
):
    provider = await crud_provider.get_by_id(
        provider_id=provider_id,
        session=session,
    )
    if not provider:
        raise HTTPException(status_code=404, detail="Provider not found")
    config = await crud_supplier_response_config.get_by_id(config_id, session)
    if not config or config.provider_id != provider_id:
        raise HTTPException(
            status_code=404,
            detail="Supplier response configuration not found for provider",
        )
    rows = await list_supplier_response_import_errors(
        session=session,
        provider_id=provider_id,
        supplier_response_config_id=config_id,
        limit=limit,
    )
    return [SupplierResponseImportErrorItem(**row) for row in rows]


@router.post(
    ("/providers/{provider_id}/supplier-response-config/" "{config_id}/retry-errors"),
    tags=["providers", "supplier-response-config"],
    status_code=status.HTTP_200_OK,
    summary="Retry supplier response import errors for selected configuration",
    response_model=SupplierResponseRetryErrorsResult,
)
async def retry_supplier_response_config_import_errors(
    provider_id: int,
    config_id: int,
    session: AsyncSession = Depends(get_session),
):
    provider = await crud_provider.get_by_id(
        provider_id=provider_id,
        session=session,
    )
    if not provider:
        raise HTTPException(status_code=404, detail="Provider not found")
    config = await crud_supplier_response_config.get_by_id(config_id, session)
    if not config or config.provider_id != provider_id:
        raise HTTPException(
            status_code=404,
            detail="Supplier response configuration not found for provider",
        )
    result = await retry_supplier_response_import_errors_for_config(
        session=session,
        provider_id=provider_id,
        supplier_response_config_id=config_id,
    )
    return SupplierResponseRetryErrorsResult(**result)


@router.get(
    "/providers/{provider_id}/supplier-response-config/{config_id}/messages",
    tags=["providers", "supplier-response-config"],
    status_code=status.HTTP_200_OK,
    summary="List processed supplier response messages for configuration",
    response_model=List[SupplierResponseInboxMessageItem],
)
async def list_supplier_response_config_messages(
    provider_id: int,
    config_id: int,
    limit: int = Query(100, ge=1, le=300),
    message_type: Optional[str] = Query(
        None,
        description="Optional message_type filter",
    ),
    session: AsyncSession = Depends(get_session),
):
    provider = await crud_provider.get_by_id(
        provider_id=provider_id,
        session=session,
    )
    if not provider:
        raise HTTPException(status_code=404, detail="Provider not found")
    config = await crud_supplier_response_config.get_by_id(config_id, session)
    if not config or config.provider_id != provider_id:
        raise HTTPException(
            status_code=404,
            detail="Supplier response configuration not found for provider",
        )
    rows = await list_supplier_response_messages_for_config(
        session=session,
        provider_id=provider_id,
        supplier_response_config_id=config_id,
        limit=limit,
        message_type=message_type,
    )
    return [SupplierResponseInboxMessageItem(**row) for row in rows]


@router.patch(
    (
        "/providers/{provider_id}/supplier-response-config/"
        "{config_id}/messages/{message_id}/classify"
    ),
    tags=["providers", "supplier-response-config"],
    status_code=status.HTTP_200_OK,
    summary="Manually classify supplier response message",
    response_model=SupplierResponseMessageActionResult,
)
async def classify_supplier_response_config_message(
    provider_id: int,
    config_id: int,
    message_id: int,
    payload: SupplierResponseMessageClassifyIn,
    session: AsyncSession = Depends(get_session),
):
    provider = await crud_provider.get_by_id(
        provider_id=provider_id,
        session=session,
    )
    if not provider:
        raise HTTPException(status_code=404, detail="Provider not found")
    config = await crud_supplier_response_config.get_by_id(config_id, session)
    if not config or config.provider_id != provider_id:
        raise HTTPException(
            status_code=404,
            detail="Supplier response configuration not found for provider",
        )
    try:
        result = await classify_supplier_response_message(
            session=session,
            provider_id=provider_id,
            supplier_response_config_id=config_id,
            message_id=message_id,
            message_type=payload.message_type,
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return SupplierResponseMessageActionResult(**result)


@router.post(
    (
        "/providers/{provider_id}/supplier-response-config/"
        "{config_id}/messages/{message_id}/retry"
    ),
    tags=["providers", "supplier-response-config"],
    status_code=status.HTTP_200_OK,
    summary="Retry single supplier response message",
    response_model=SupplierResponseRetryMessageResult,
)
async def retry_supplier_response_config_message(
    provider_id: int,
    config_id: int,
    message_id: int,
    session: AsyncSession = Depends(get_session),
):
    provider = await crud_provider.get_by_id(
        provider_id=provider_id,
        session=session,
    )
    if not provider:
        raise HTTPException(status_code=404, detail="Provider not found")
    config = await crud_supplier_response_config.get_by_id(config_id, session)
    if not config or config.provider_id != provider_id:
        raise HTTPException(
            status_code=404,
            detail="Supplier response configuration not found for provider",
        )
    try:
        result = await retry_supplier_response_message_for_config(
            session=session,
            provider_id=provider_id,
            supplier_response_config_id=config_id,
            message_id=message_id,
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return SupplierResponseRetryMessageResult(**result)


# @router.post(
#     '/providers/{provider_id}/pricelists/',
#     tags=['providers', 'pricelists'],
#     status_code=status.HTTP_201_CREATED,
#     summary='Create provider\'s pricelist',
#     response_model=PriceListResponse,
# )
# async def create_provider_pricelist(
#     provider_id: int,
#     pricelist_in_base: PriceListUpdate,
#     session: AsyncSession = Depends(get_session),
# ):
#     pricelist_in = PriceListCreate(
#         **pricelist_in_base.model_dump(exclude_unset=True),
#         provider_id=provider_id,
#     )
#     try:
#         # Get id provider
#         provider = await crud_provider.get_by_id(
#             provider_id=provider_id, session=session
#         )
#         if not provider:
#             raise HTTPException(status_code=404, detail='Provider not found')
#
#         pricelist = await crud_pricelist.create(
#             obj_in=pricelist_in, session=session
#         )
#         return PriceListResponse.model_validate(pricelist)
#     except HTTPException as e:
#         raise e
#     except Exception as e:
#         logger.error(
#             f'Unexpected error occurred while creating PriceList: {e}'
#         )
#         raise HTTPException(
#             status_code=500,
#             detail='Unexpected error during PriceList creation',
#         )


@router.post(
    "/providers/{provider_id}/pricelists/{provider_list_conf_id}/upload/",
    tags=["providers", "pricelists"],
    status_code=status.HTTP_201_CREATED,
    summary="Upload and create price list from file",
    response_model=PriceListResponse,
)
async def upload_provider_pricelist(
    provider_id: int,
    provider_list_conf_id: int,
    file: UploadFile = File(...),
    use_stored_params: bool = Form(True),
    start_row: Optional[int] = Form(None, description="Row number where data starts (0-indexed)"),
    oem_col: Optional[int] = Form(None, description="Column number for OEM number (0-indexed)"),
    brand_col: Optional[int] = Form(None, description="Column number for brand (0-indexed)"),
    name_col: Optional[int] = Form(None, description="Column number for name (0-indexed)"),
    multiplicity_col: Optional[int] = Form(
        None, description="Column number for multiplicity (0-indexed)"
    ),
    qty_col: Optional[int] = Form(None, description="Column number for quantity (0-indexed)"),
    price_col: Optional[int] = Form(None, description="Column number for price (0-indexed)"),
    session: AsyncSession = Depends(get_session),
):
    # Read the file content
    content = await file.read()
    # Get the file extension
    file_extension = file.filename.split(".")[-1].lower()
    provider = await crud_provider.get_by_id(provider_id=provider_id, session=session)
    if not provider:
        raise HTTPException(status_code=404, detail=f"Not found provider_id: {provider_id}")
    logger.debug(f"Filename={file.filename}, size={len(content)} bytes")
    logger.debug(f"Extension={file_extension}")
    provider_conf_obj = await crud_provider_pricelist_config.get_by_id(
        config_id=provider_list_conf_id, session=session
    )
    if not provider_conf_obj:
        raise HTTPException(status_code=404, detail="Provider configuration not found")
    pricelist, stats = await process_provider_pricelist(
        provider=provider,
        file_content=content,
        file_extension=file_extension,
        provider_list_conf=provider_conf_obj,
        use_stored_params=use_stored_params,
        start_row=start_row,
        oem_col=oem_col,
        brand_col=brand_col,
        name_col=name_col,
        multiplicity_col=multiplicity_col,
        qty_col=qty_col,
        price_col=price_col,
        session=session,
        return_stats=True,
        include_autoparts_response=False,
        enforce_anomaly_guard=False,
        source_filename=file.filename,
    )

    return PriceListResponse.model_validate(pricelist).model_copy(
        update={"stats": PriceListProcessStats(**stats)}
    )


@router.get(
    "/providers/{provider_id}/pricelists/",
    tags=["providers", "pricelists"],
    status_code=status.HTTP_200_OK,
    summary="Получить список прайс-листов для поставщика",
    response_model=PriceListPaginationResponse,
)
async def get_provider_pricelists(
    provider_id: int,
    skip: int = Query(0, ge=0, description="Сколько записей пропустить"),
    limit: int = Query(10, ge=1, description="Максимальное количество записей для возврата"),
    session: AsyncSession = Depends(get_session),
):
    try:
        # Проверяем существование поставщика
        provider = await crud_provider.get_by_id(provider_id=provider_id, session=session)
        if not provider:
            raise HTTPException(status_code=404, detail="Поставщик не найден")
        total_count = await crud_pricelist.count_by_provider_id(
            provider_id=provider_id, session=session
        )

        if skip >= total_count:
            return PriceListPaginationResponse(
                total_count=total_count, skip=skip, limit=limit, pricelists=[]
            )

        pricelists = await crud_pricelist.get_by_provider_paginated(
            provider_id=provider_id, skip=skip, limit=limit, session=session
        )
        pricelist_summaries = []
        for pl in pricelists:
            summary = PriceListSummary(
                id=pl.id,
                date=pl.date,
                num_positions=pl.num_positions,
                provider_config_id=pl.provider_config_id,
            )
            pricelist_summaries.append(summary)

        return PriceListPaginationResponse(
            total_count=total_count,
            skip=skip,
            limit=limit,
            pricelists=pricelist_summaries,
        )
    except Exception as e:
        logger.error(f"Ошибка при получении прайс-листов: {e}")
        raise HTTPException(status_code=500, detail="Внутренняя ошибка сервера")


@router.delete(
    "/providers/{provider_id}/pricelists/",
    tags=["providers", "pricelists"],
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Delete multiple price lists for a provider",
)
async def delete_provider_pricelists(
    provider_id: int,
    request: PriceListDeleteRequest,
    session: AsyncSession = Depends(get_session),
):
    try:
        # Проверяем существование поставщика
        provider = await crud_provider.get_by_id(provider_id=provider_id, session=session)
        if not provider:
            raise HTTPException(status_code=404, detail="Provider not found")

        pricelist_ids = request.pricelist_ids

        if not pricelist_ids:
            raise HTTPException(status_code=400, detail="No PriceList IDs provided")

        # Получаем прайс-листы, которые нужно удалить,
        # и проверяем принадлежность поставщику
        stmt = select(PriceList).where(
            PriceList.id.in_(pricelist_ids),
            PriceList.provider_id == provider_id,
        )
        result = await session.execute(stmt)
        pricelists_to_delete = result.scalars().all()

        if not pricelists_to_delete:
            raise HTTPException(status_code=404, detail="No PriceLists found for deletion")

        # Удаляем прайс-листы
        for pricelist in pricelists_to_delete:
            await session.delete(pricelist)

        await session.commit()
        return Response(status_code=status.HTTP_204_NO_CONTENT)
    except HTTPException as e:
        raise e
    except SQLAlchemyError as e:
        logger.error(f"Database error occurred while deleting PriceLists: {e}")
        await session.rollback()
        raise HTTPException(status_code=500, detail="Database error during PriceList deletion")
    except Exception as e:
        logger.error(f"Unexpected error occurred while deleting PriceLists: {e}")
        await session.rollback()
        raise HTTPException(
            status_code=500,
            detail="Unexpected error during PriceList deletion",
        )


async def _validate_emex_printer(session, printer_id, code, current_user):
    from dz_fastapi.models.printing import PrintDevice

    await require_admin(current_user)
    if printer_id is None:
        return
    printer = await session.get(PrintDevice, printer_id)
    if not code or not printer or not printer.active:
        raise HTTPException(422, "Для автопечати Emex укажите код и активный принтер Windows")


@router.post(
    "/customers/{customer_id}/pricelist-configs/",
    tags=["customers"],
    status_code=status.HTTP_201_CREATED,
    summary="Create a pricelist configuration for a customer",
    response_model=CustomerPriceListConfigResponse,
)
async def create_customer_pricelist_config(
    customer_id: int,
    config_in: CustomerPriceListConfigCreate,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(get_current_user),
):
    if config_in.emex_sticker_printer_id:
        await _validate_emex_printer(
            session, config_in.emex_sticker_printer_id,
            config_in.emex_price_list_code, current_user,
        )
    # Check if the customer exists
    customer = await crud_customer.get_by_id(customer_id=customer_id, session=session)
    if not customer:
        raise HTTPException(status_code=404, detail="Customer not found")
    await _validate_outgoing_price_mailboxes(
        session,
        config_in.outgoing_email_account_ids,
    )

    try:
        # Вызываем метод из CRUD-класса для создания конфигурации
        new_config = await crud_customer_pricelist_config.create_config(
            customer_id=customer_id, config_in=config_in, session=session
        )
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(409, "Конфигурация или код прайса Emex уже используется") from exc
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    base = CustomerPriceListConfigResponse.model_validate(new_config)
    return base.model_copy(update={"sources": []})


@router.post(
    "/customers/{customer_id}/pricelist-configs/{config_id}/copy",
    tags=["customers"],
    status_code=status.HTTP_201_CREATED,
    summary="Copy a customer pricelist configuration",
    response_model=CustomerPriceListConfigCopyResponse,
)
async def copy_customer_pricelist_config(
    customer_id: int,
    config_id: int,
    payload: CustomerPriceListConfigCopyRequest,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(get_current_user),
):
    """Create an independent deep copy of a customer pricelist config.

    Delivery history, generated pricelists and runtime locks deliberately stay
    with the source config. All editable settings, supplier sources and manual
    publication rules are copied in one transaction.
    """

    source_config = (
        await session.execute(
            select(CustomerPriceListConfig)
            .options(
                selectinload(CustomerPriceListConfig.sources),
                selectinload(CustomerPriceListConfig.publication_rules).selectinload(
                    CustomerPriceListPublicationRule.targets
                ),
            )
            .where(
                CustomerPriceListConfig.id == config_id,
                CustomerPriceListConfig.customer_id == customer_id,
            )
        )
    ).scalar_one_or_none()
    if source_config is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Исходная конфигурация прайс-листа не найдена",
        )

    target_customer = await session.get(Customer, payload.target_customer_id)
    if target_customer is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Клиент для новой конфигурации не найден",
        )

    name_conflict = await session.scalar(
        select(CustomerPriceListConfig.id).where(
            func.lower(func.trim(CustomerPriceListConfig.name))
            == payload.name.casefold()
        )
    )
    if name_conflict is not None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                f"Конфигурация с названием «{payload.name}» уже существует. "
                "Укажите другое название для копии."
            ),
        )

    config_fields = (
        "general_markup",
        "own_price_list_markup",
        "third_party_markup",
        "individual_markups",
        "brand_filters",
        "category_filter",
        "price_intervals",
        "position_filters",
        "supplier_quantity_filters",
        "additional_filters",
        "default_filters",
        "own_filters",
        "other_filters",
        "supplier_filters",
        "schedule_days",
        "schedule_times",
        "max_source_age_business_days",
        "block_stale_sources",
        "emails",
        "export_file_name",
        "export_file_format",
        "export_file_extension",
        "collapse_duplicates_by_min_price",
        "outgoing_email_account_id",
        "outgoing_email_account_ids",
    )
    source_fields = (
        "provider_config_id",
        "enabled",
        "markup",
        "mask_price_quantity",
        "brand_markups",
        "brand_filters",
        "position_filters",
        "min_price",
        "max_price",
        "min_quantity",
        "max_quantity",
        "additional_filters",
    )
    publication_rule_count = len(source_config.publication_rules)

    copied_config = CustomerPriceListConfig(
        customer_id=target_customer.id,
        name=payload.name,
        is_active=payload.is_active,
        **{
            field: deepcopy(getattr(source_config, field))
            for field in config_fields
        },
    )
    session.add(copied_config)

    try:
        await session.flush()
        copied_source_by_old_id: dict[int, CustomerPriceListSource] = {}
        for source in source_config.sources:
            copied_source = CustomerPriceListSource(
                customer_config_id=copied_config.id,
                **{
                    field: deepcopy(getattr(source, field))
                    for field in source_fields
                },
            )
            copied_source_by_old_id[source.id] = copied_source
            session.add(copied_source)
        await session.flush()

        publication_target_count = 0
        for rule in source_config.publication_rules:
            copied_rule = CustomerPriceListPublicationRule(
                config_id=copied_config.id,
                source_autopart_id=rule.source_autopart_id,
                target_autopart_id=rule.target_autopart_id,
                fixed_price=rule.fixed_price,
                price_mode=rule.price_mode,
                price_percent=rule.price_percent,
                price_rounding_step=rule.price_rounding_step,
                valid_from=rule.valid_from,
                valid_to=rule.valid_to,
                price_source_id=(
                    copied_source_by_old_id[rule.price_source_id].id
                    if rule.price_source_id in copied_source_by_old_id
                    else None
                ),
                mode=rule.mode,
                is_active=rule.is_active,
                created_by_user_id=current_user.id,
                updated_by_user_id=current_user.id,
                targets=[
                    CustomerPriceListPublicationRuleTarget(
                        target_autopart_id=target.target_autopart_id
                    )
                    for target in rule.targets
                ],
            )
            publication_target_count += len(copied_rule.targets)
            session.add(copied_rule)

        await session.commit()
    except IntegrityError as error:
        await session.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                "Не удалось создать копию: её название уже используется "
                "или настройки конфликтуют с существующей конфигурацией."
            ),
        ) from error
    except Exception:
        await session.rollback()
        raise

    await session.refresh(copied_config)
    copied_sources = await crud_customer_pricelist_source.get_by_config_id(
        config_id=copied_config.id,
        session=session,
    )
    response = CustomerPriceListConfigResponse.model_validate(copied_config).model_copy(
        update={
            "sources": [
                build_customer_source_response(source)
                for source in copied_sources
            ]
        }
    )
    return CustomerPriceListConfigCopyResponse(
        config=response,
        copied_sources=len(copied_sources),
        copied_publication_rules=publication_rule_count,
        copied_publication_targets=publication_target_count,
    )


@router.patch(
    "/customers/{customer_id}/pricelist-configs/{config_id}",
    tags=["customers"],
    status_code=status.HTTP_200_OK,
    summary="Update a pricelist configuration for a customer",
    response_model=CustomerPriceListConfigResponse,
)
async def update_customer_pricelist_config(
    customer_id: int,
    config_id: int,
    config_in: CustomerPriceListConfigUpdate,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(get_current_user),
):
    # This endpoint only needs the selected config. Loading the full customer also
    # loads its complete pricelist history and makes a small PATCH unnecessarily slow.
    config_result = await session.execute(
        select(CustomerPriceListConfig)
        .options(
            noload(CustomerPriceListConfig.sources),
            noload(CustomerPriceListConfig.outgoing_email_account),
        )
        .where(
            CustomerPriceListConfig.id == config_id,
            CustomerPriceListConfig.customer_id == customer_id,
        )
    )
    config = config_result.scalar_one_or_none()
    if not config:
        raise HTTPException(status_code=404, detail="Configuration not found for this customer")
    update_data = config_in.model_dump(exclude_unset=True)
    if ("emex_sticker_printer_id" in update_data
            and update_data["emex_sticker_printer_id"] != config.emex_sticker_printer_id):
        await _validate_emex_printer(
            session, update_data["emex_sticker_printer_id"],
            update_data.get("emex_price_list_code", config.emex_price_list_code), current_user,
        )
    if "outgoing_email_account_ids" in config_in.model_fields_set:
        account_ids = list(config_in.outgoing_email_account_ids or [])
        await _validate_outgoing_price_mailboxes(session, account_ids)
        update_data["outgoing_email_account_ids"] = account_ids
        update_data["outgoing_email_account_id"] = account_ids[0] if account_ids else None
    elif "outgoing_email_account_id" in config_in.model_fields_set:
        account_id = config_in.outgoing_email_account_id
        await _validate_outgoing_price_mailbox(session, account_id)
        update_data["outgoing_email_account_ids"] = [account_id] if account_id else []

    # Handle nested data if necessary
    for field, value in update_data.items():
        setattr(config, field, value)

    session.add(config)
    try:
        await session.commit()
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(409, "Конфигурация или код прайса Emex уже используется") from exc
    sources = await crud_customer_pricelist_source.get_by_config_id(
        config_id=config.id, session=session
    )
    base = CustomerPriceListConfigResponse.model_validate(config)
    return base.model_copy(update={"sources": [build_customer_source_response(s) for s in sources]})


@router.delete(
    "/customers/{customer_id}/pricelist-configs/{config_id}",
    tags=["customers"],
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Delete a pricelist configuration for a customer",
)
async def delete_customer_pricelist_config(
    customer_id: int,
    config_id: int,
    session: AsyncSession = Depends(get_session),
):
    customer = await crud_customer.get_by_id(customer_id=customer_id, session=session)
    if not customer:
        raise HTTPException(status_code=404, detail="Customer not found")

    config = await crud_customer_pricelist_config.get_by_id(
        session=session, customer_id=customer_id, config_id=config_id
    )
    if not config or config.customer_id != customer_id:
        raise HTTPException(status_code=404, detail="Configuration not found for this customer")

    await session.delete(config)
    await session.commit()


@router.get(
    "/customers/{customer_id}/pricelist-configs/",
    tags=["customers"],
    status_code=status.HTTP_200_OK,
    summary="Get all pricelist configurations for a customer",
    response_model=List[CustomerPriceListConfigResponse],
)
async def get_customer_pricelist_configs(
    customer_id: int, session: AsyncSession = Depends(get_session)
):
    # Retrieve configurations
    configs = await crud_customer_pricelist_config.get_by_customer_id(
        session=session, customer_id=customer_id
    )
    responses = []
    for config in configs:
        sources = await crud_customer_pricelist_source.get_by_config_id(
            config_id=config.id, session=session
        )
        base = CustomerPriceListConfigResponse.model_validate(config)
        responses.append(
            base.model_copy(
                update={"sources": [build_customer_source_response(s) for s in sources]}
            )
        )
    return responses


@router.get(
    "/customers/{customer_id}/pricelist-configs/{config_id}/sources/",
    tags=["customers"],
    status_code=status.HTTP_200_OK,
    summary="Get all sources for a customer pricelist configuration",
    response_model=List[CustomerPriceListSourceResponse],
)
async def get_customer_pricelist_sources(
    customer_id: int,
    config_id: int,
    session: AsyncSession = Depends(get_session),
):
    config = await crud_customer_pricelist_config.get_by_id(
        session=session, customer_id=customer_id, config_id=config_id
    )
    if not config:
        raise HTTPException(status_code=404, detail="Configuration not found for this customer")
    sources = await crud_customer_pricelist_source.get_by_config_id(
        config_id=config_id, session=session
    )
    return [build_customer_source_response(s) for s in sources]


@router.post(
    "/customers/{customer_id}/pricelist-configs/{config_id}/sources/",
    tags=["customers"],
    status_code=status.HTTP_201_CREATED,
    summary="Create a source for a customer pricelist configuration",
    response_model=CustomerPriceListSourceResponse,
)
async def create_customer_pricelist_source(
    customer_id: int,
    config_id: int,
    source_in: CustomerPriceListSourceCreate,
    session: AsyncSession = Depends(get_session),
):
    config = await crud_customer_pricelist_config.get_by_id(
        session=session, customer_id=customer_id, config_id=config_id
    )
    if not config:
        raise HTTPException(status_code=404, detail="Configuration not found for this customer")
    provider_config = await crud_provider_pricelist_config.get_by_id(
        config_id=source_in.provider_config_id, session=session
    )
    if not provider_config:
        raise HTTPException(status_code=404, detail="Provider config not found")
    existing_source = await crud_customer_pricelist_source.get_by_config_and_provider_config(
        config_id=config_id,
        provider_config_id=source_in.provider_config_id,
        session=session,
    )
    if existing_source:
        raise HTTPException(
            status_code=409,
            detail="This source is already added to the customer pricelist",
        )

    new_source = await crud_customer_pricelist_source.create_source(
        config_id=config_id, source_in=source_in, session=session
    )
    source_full = await crud_customer_pricelist_source.get_by_id(
        source_id=new_source.id, session=session
    )
    return build_customer_source_response(source_full)


@router.patch(
    "/customers/{" "customer_id" "}/pricelist-configs/{config_id}/sources/{source_id}",
    tags=["customers"],
    status_code=status.HTTP_200_OK,
    summary="Update a source for a customer pricelist configuration",
    response_model=CustomerPriceListSourceResponse,
)
async def update_customer_pricelist_source(
    customer_id: int,
    config_id: int,
    source_id: int,
    source_in: CustomerPriceListSourceUpdate,
    session: AsyncSession = Depends(get_session),
):
    config = await crud_customer_pricelist_config.get_by_id(
        session=session, customer_id=customer_id, config_id=config_id
    )
    if not config:
        raise HTTPException(status_code=404, detail="Configuration not found for this customer")

    source = await crud_customer_pricelist_source.get_by_id(source_id=source_id, session=session)
    if not source or source.customer_config_id != config_id:
        raise HTTPException(status_code=404, detail="Source not found")

    if source_in.provider_config_id is not None:
        provider_config = await crud_provider_pricelist_config.get_by_id(
            config_id=source_in.provider_config_id, session=session
        )
        if not provider_config:
            raise HTTPException(status_code=404, detail="Provider config not found")
        existing_source = await crud_customer_pricelist_source.get_by_config_and_provider_config(
            config_id=config_id,
            provider_config_id=source_in.provider_config_id,
            session=session,
        )
        if existing_source and existing_source.id != source.id:
            raise HTTPException(
                status_code=409,
                detail=("This source is already added to the customer pricelist"),
            )

    updated = await crud_customer_pricelist_source.update_source(
        db_obj=source, obj_in=source_in, session=session
    )
    updated_full = await crud_customer_pricelist_source.get_by_id(
        source_id=updated.id, session=session
    )
    return build_customer_source_response(updated_full)


@router.delete(
    "/customers/{" "customer_id" "}/pricelist-configs/{config_id}/sources/{source_id}",
    tags=["customers"],
    status_code=status.HTTP_200_OK,
    summary="Delete a source for a customer pricelist configuration",
)
async def delete_customer_pricelist_source(
    customer_id: int,
    config_id: int,
    source_id: int,
    session: AsyncSession = Depends(get_session),
):
    config = await crud_customer_pricelist_config.get_by_id(
        session=session, customer_id=customer_id, config_id=config_id
    )
    if not config:
        raise HTTPException(status_code=404, detail="Configuration not found for this customer")

    source = await crud_customer_pricelist_source.get_by_id(source_id=source_id, session=session)
    if not source or source.customer_config_id != config_id:
        raise HTTPException(status_code=404, detail="Source not found")

    await session.delete(source)
    await session.commit()
    return {"detail": "Source deleted"}


@router.post(
    "/customers/{customer_id}/pricelist-configs/{config_id}/jobs",
    tags=["customers", "pricelists"], status_code=202,
)
async def enqueue_customer_pricelist_job(
    customer_id: int,
    config_id: int,
    payload: CustomerPricelistJobCreate,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(require_admin),
):
    job = await enqueue_job(
        session, customer_id=customer_id, config_id=config_id,
        action=payload.action, pricelist_id=payload.pricelist_id, user_id=current_user.id,
    )
    return job_response(job)


@router.get(
    "/customers/{customer_id}/pricelist-configs/{config_id}/jobs",
    tags=["customers", "pricelists"],
)
async def customer_pricelist_job_state(
    customer_id: int,
    config_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    return await get_job_state(session, customer_id, config_id)


@router.post(
    "/customers/{customer_id}/pricelist-configs/{config_id}/send-now",
    tags=["customers"],
    status_code=status.HTTP_200_OK,
    summary="Send customer pricelist immediately",
    response_model=CustomerPriceListResponse,
)
async def send_customer_pricelist_now(
    customer_id: int,
    config_id: int,
    session: AsyncSession = Depends(get_session),
):
    customer = await crud_customer.get_by_id(
        customer_id=customer_id, session=session, load_relations=False
    )
    if not customer:
        raise HTTPException(status_code=404, detail="Customer not found")

    config = await crud_customer_pricelist_config.get_by_id(
        session=session, customer_id=customer_id, config_id=config_id,
        load_relations=False,
    )
    if not config:
        raise HTTPException(status_code=404, detail="Configuration not found for this customer")

    request = CustomerPriceListCreate(
        customer_id=customer.id,
        config_id=config.id,
        items=[],
    )
    # Сокращённый ответ: список autoparts на 100к+ позиций — это десятки
    # мегабайт JSON и лишний SELECT; фронту достаточно id и счётчика.
    try:
        response = await process_customer_pricelist(
            customer=customer,
            request=request,
            session=session,
            include_autoparts_response=False,
            delivery_mode="send",
        )
    except ValueError as error:
        # Незаполненный получатель и подобное — это ошибка настройки, а не
        # сбой сервера. Без явного текста кнопка выглядит нерабочей: до
        # человека доходил только пустой 500.
        raise HTTPException(status_code=400, detail=str(error))
    return response


@router.post(
    "/customers/{customer_id}/pricelist-configs/{config_id}/build-file",
    tags=["customers", "pricelists"],
    summary="Build customer pricelist and return the file",
)
async def build_customer_pricelist_file(
    customer_id: int,
    config_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    """Собирает прайс и отдаёт файл, никому его не отправляя.

    Нужен, чтобы посмотреть, что уедет клиенту, до отправки: раньше для
    этого приходилось отправлять письмо себе.
    """
    customer = await crud_customer.get_by_id(
        customer_id=customer_id, session=session, load_relations=False
    )
    if not customer:
        raise HTTPException(status_code=404, detail="Customer not found")
    config = await crud_customer_pricelist_config.get_by_id(
        session=session, customer_id=customer_id, config_id=config_id,
        load_relations=False,
    )
    if not config:
        raise HTTPException(status_code=404, detail="Configuration not found for this customer")

    try:
        response = await process_customer_pricelist(
            customer=customer,
            request=CustomerPriceListCreate(customer_id=customer.id, config_id=config.id, items=[]),
            session=session,
            include_autoparts_response=False,
            delivery_mode="draft",
        )
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error))
    except HTTPException:
        raise
    except Exception as error:
        logger.exception(
            "Failed to build customer pricelist file: customer_id=%s config_id=%s",
            customer_id,
            config_id,
        )
        error_text = str(error).strip()
        detail = "Не удалось сформировать файл прайса из-за внутренней ошибки"
        if error_text:
            detail += f": {error_text[:500]}"
        raise HTTPException(status_code=500, detail=detail) from error

    pricelist = await _load_customer_pricelist_draft(session, response.id)
    if pricelist is None or not pricelist.artifact_path:
        raise HTTPException(status_code=404, detail="Файл прайса не сформирован")
    path = Path(pricelist.artifact_path).resolve()
    artifact_root = CUSTOMER_PRICELIST_ARTIFACT_ROOT.resolve()
    if artifact_root not in path.parents or not path.is_file():
        raise HTTPException(status_code=404, detail="Файл прайса не найден на диске")
    return FileResponse(
        path,
        media_type=pricelist.artifact_content_type,
        filename=pricelist.artifact_filename,
    )


@router.get(
    "/customers/{customer_id}/pricelist-configs/{config_id}/publication-rules",
    tags=["customers", "pricelists"],
    response_model=List[CustomerPriceListPublicationRuleOut],
)
async def list_customer_pricelist_publication_rules(
    customer_id: int,
    config_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    config = await crud_customer_pricelist_config.get_by_id(
        session=session, customer_id=customer_id, config_id=config_id
    )
    if not config:
        raise HTTPException(status_code=404, detail="Configuration not found")
    rules = list(
        (
            await session.execute(
                select(CustomerPriceListPublicationRule)
                .options(
                    selectinload(CustomerPriceListPublicationRule.source_autopart).selectinload(
                        AutoPart.brand
                    ),
                    selectinload(CustomerPriceListPublicationRule.target_autopart).selectinload(
                        AutoPart.brand
                    ),
                    selectinload(CustomerPriceListPublicationRule.targets)
                    .selectinload(CustomerPriceListPublicationRuleTarget.target_autopart)
                    .selectinload(AutoPart.brand),
                    selectinload(CustomerPriceListPublicationRule.created_by_user),
                    selectinload(CustomerPriceListPublicationRule.updated_by_user),
                    _PUBLICATION_PRICE_SOURCE_LOAD,
                )
                .where(CustomerPriceListPublicationRule.config_id == config_id)
                .order_by(CustomerPriceListPublicationRule.updated_at.desc())
            )
        )
        .scalars()
        .all()
    )
    return [_publication_rule_response(rule) for rule in rules]


@router.post(
    "/customers/{customer_id}/pricelist-configs/{config_id}/publication-rules",
    tags=["customers", "pricelists"],
    response_model=CustomerPriceListPublicationRuleOut,
)
async def save_customer_pricelist_publication_rule(
    customer_id: int,
    config_id: int,
    payload: CustomerPriceListPublicationRuleCreate,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(require_admin),
):
    config = await crud_customer_pricelist_config.get_by_id(
        session=session, customer_id=customer_id, config_id=config_id
    )
    if not config:
        raise HTTPException(status_code=404, detail="Configuration not found")
    source = await session.get(AutoPart, payload.source_autopart_id)
    if source is None:
        raise HTTPException(status_code=404, detail="Source autopart not found")
    target_ids = [] if payload.mode == "hide" else payload.target_autopart_ids
    if payload.mode not in {"hide", "price_only"}:
        if payload.source_autopart_id in target_ids:
            raise HTTPException(
                status_code=400,
                detail="Фактическая позиция и выбранный кросс совпадают",
            )
        members = await load_bidirectional_cross_members(
            session, seed_autopart_ids=[payload.source_autopart_id]
        )
        member_ids = {item.autopart_id for item in members}
        invalid_target_ids = sorted(set(target_ids) - member_ids)
        if invalid_target_ids:
            raise HTTPException(
                status_code=400,
                detail=(
                    "Можно выбрать только подтверждённые двусторонние кроссы. "
                    f"Не прошли проверку: {invalid_target_ids}"
                ),
            )
    existing = (
        await session.execute(
            select(CustomerPriceListPublicationRule).where(
                CustomerPriceListPublicationRule.config_id == config_id,
                CustomerPriceListPublicationRule.source_autopart_id == payload.source_autopart_id,
            )
        )
    ).scalar_one_or_none()
    if existing is None:
        existing = CustomerPriceListPublicationRule(
            config_id=config_id,
            source_autopart_id=payload.source_autopart_id,
            created_by_user_id=current_user.id,
        )
    existing.target_autopart_id = target_ids[0] if target_ids else None
    if payload.price_source_id is not None:
        price_source = await session.get(CustomerPriceListSource, payload.price_source_id)
        if price_source is None or price_source.customer_config_id != config_id:
            raise HTTPException(
                status_code=400,
                detail="Прайс для расчёта цены должен быть источником этой конфигурации",
            )
    existing.fixed_price = payload.fixed_price
    existing.price_mode = payload.price_mode
    existing.price_percent = payload.price_percent
    existing.price_source_id = payload.price_source_id
    existing.price_rounding_step = payload.price_rounding_step
    existing.valid_from = payload.valid_from
    existing.valid_to = payload.valid_to
    existing.mode = payload.mode
    existing.is_active = payload.is_active
    existing.updated_by_user_id = current_user.id
    existing.updated_at = now_moscow()
    session.add(existing)

    # Flush orphan deletions before inserting the replacement collection.
    # Otherwise a target kept during editing is inserted before its old row is
    # deleted and violates uq_customer_pricelist_publication_rule_target.
    if existing.id is not None and existing.targets:
        existing.targets.clear()
        await session.flush()
    existing.targets = [
        CustomerPriceListPublicationRuleTarget(target_autopart_id=target_id)
        for target_id in target_ids
    ]
    await session.commit()
    loaded = await _load_publication_rule(session, config_id=config_id, rule_id=existing.id)
    return _publication_rule_response(loaded)


async def _get_config_or_404(session: AsyncSession, customer_id: int, config_id: int):
    config = await crud_customer_pricelist_config.get_by_id(
        session=session, customer_id=customer_id, config_id=config_id
    )
    if not config:
        raise HTTPException(status_code=404, detail="Configuration not found")
    return config


@router.post(
    "/customers/{customer_id}/pricelist-configs/{config_id}/publication-rules/preview",
    tags=["customers", "pricelists"],
    response_model=CustomerPriceListPublicationPreviewOut,
)
async def preview_customer_pricelist_publication_rule_price(
    customer_id: int,
    config_id: int,
    payload: CustomerPriceListPublicationPreviewIn,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    """Цена позиции сейчас и после правила — по свежим прайсам источников."""
    await _get_config_or_404(session, customer_id, config_id)
    sources = await publication_rules_service.load_config_sources(session, config_id)
    prices = await publication_rules_service.source_prices_for_autopart(
        session, sources, payload.source_autopart_id
    )
    if not prices:
        return CustomerPriceListPublicationPreviewOut(
            note="Позиции нет в свежих прайсах источников этой конфигурации"
        )
    current = min(item["price_with_markup"] for item in prices)
    base = current
    note = None
    if payload.price_mode == "percent" and payload.price_source_id is not None:
        chosen = next(
            (item for item in prices if item["source_id"] == payload.price_source_id), None
        )
        if chosen is None:
            note = "В выбранном прайсе нет этой позиции — цена считается от итоговой"
        else:
            base = chosen["price_with_markup"]
    result = publication_rules_service.compute_rule_price(
        base_price=base,
        price_mode=payload.price_mode,
        fixed_price=payload.fixed_price,
        price_percent=payload.price_percent,
        rounding_step=payload.price_rounding_step,
    )
    return CustomerPriceListPublicationPreviewOut(
        current_price=current,
        base_price=base,
        result_price=result,
        note=note or "Ориентир: цены источников с их наценкой, без брендовых наценок и фильтров",
        source_prices=prices,
    )


@router.post(
    "/customers/{customer_id}/pricelist-configs/{config_id}/publication-rules/bulk",
    tags=["customers", "pricelists"],
    response_model=CustomerPriceListPublicationBulkOut,
)
async def bulk_save_customer_pricelist_publication_rules(
    customer_id: int,
    config_id: int,
    payload: CustomerPriceListPublicationBulkIn,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(require_admin),
):
    """Скрыть или переоценить сразу несколько позиций либо весь бренд."""
    await _get_config_or_404(session, customer_id, config_id)
    sources = await publication_rules_service.load_config_sources(session, config_id)
    if payload.price_source_id is not None and payload.price_source_id not in {
        item.id for item in sources
    }:
        raise HTTPException(
            status_code=400,
            detail="Прайс для расчёта цены должен быть источником этой конфигурации",
        )
    autopart_ids = list(payload.autopart_ids)
    if payload.brand_id is not None:
        autopart_ids += await publication_rules_service.brand_positions_in_sources(
            session, sources, payload.brand_id
        )
        autopart_ids = list(dict.fromkeys(autopart_ids))
    if len(autopart_ids) > publication_rules_service.BULK_POSITIONS_LIMIT:
        raise HTTPException(
            status_code=400,
            detail=(
                "Слишком много позиций для одного действия (больше "
                f"{publication_rules_service.BULK_POSITIONS_LIMIT}). Сузьте выбор."
            ),
        )
    if not autopart_ids:
        raise HTTPException(
            status_code=400, detail="Не найдено позиций для создания правил"
        )
    spec = publication_rules_service.SimpleRuleSpec(
        mode=payload.mode,
        price_mode=payload.price_mode,
        fixed_price=payload.fixed_price,
        price_percent=payload.price_percent,
        price_source_id=payload.price_source_id,
        price_rounding_step=payload.price_rounding_step,
        valid_from=payload.valid_from,
        valid_to=payload.valid_to,
        is_active=payload.is_active,
    )
    report = publication_rules_service.BulkReport()
    for autopart_id in autopart_ids:
        outcome = await publication_rules_service.upsert_simple_rule(
            session,
            config_id=config_id,
            autopart_id=autopart_id,
            spec=spec,
            user_id=current_user.id,
            overwrite_cross_rules=payload.overwrite_cross_rules,
        )
        setattr(report, outcome, getattr(report, outcome) + 1)
    await session.commit()
    return CustomerPriceListPublicationBulkOut(**report.as_dict())


@router.post(
    "/customers/{customer_id}/pricelist-configs/{config_id}/publication-rules/bulk-delete",
    tags=["customers", "pricelists"],
    response_model=CustomerPriceListPublicationBulkDeleteOut,
)
async def bulk_delete_customer_pricelist_publication_rules(
    customer_id: int,
    config_id: int,
    payload: CustomerPriceListPublicationBulkDeleteIn,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    """Удаляет выбранные правила этой конфигурации; чужие id игнорируются."""
    await _get_config_or_404(session, customer_id, config_id)
    rules = (
        await session.execute(
            select(CustomerPriceListPublicationRule).where(
                CustomerPriceListPublicationRule.config_id == config_id,
                CustomerPriceListPublicationRule.id.in_(payload.rule_ids),
            )
        )
    ).scalars().all()
    for rule in rules:
        await session.delete(rule)
    await session.commit()
    return CustomerPriceListPublicationBulkDeleteOut(deleted=len(rules))


@router.post(
    "/customers/{customer_id}/pricelist-configs/{config_id}/publication-rules/import",
    tags=["customers", "pricelists"],
    response_model=CustomerPriceListPublicationBulkOut,
)
async def import_customer_pricelist_publication_rules(
    customer_id: int,
    config_id: int,
    file: UploadFile = File(...),
    overwrite_cross_rules: bool = Form(False),
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(require_admin),
):
    """Импорт простых правил (скрыть / цена) из Excel."""
    await _get_config_or_404(session, customer_id, config_id)
    try:
        report = await publication_rules_service.import_rules_from_excel(
            session,
            config_id=config_id,
            content=await file.read(),
            user_id=current_user.id,
            overwrite_cross_rules=overwrite_cross_rules,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return CustomerPriceListPublicationBulkOut(**report.as_dict())


@router.get(
    "/customers/{customer_id}/pricelist-configs/{config_id}/publication-rules/import-template",
    tags=["customers", "pricelists"],
)
async def download_publication_rules_import_template(
    customer_id: int,
    config_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    await _get_config_or_404(session, customer_id, config_id)
    return RawResponse(
        content=publication_rules_service.build_import_template(),
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": 'attachment; filename="publication_rules_template.xlsx"'},
    )


@router.delete(
    "/customers/{customer_id}/pricelist-configs/{config_id}/publication-rules/{rule_id}",
    tags=["customers", "pricelists"],
    status_code=status.HTTP_204_NO_CONTENT,
)
async def delete_customer_pricelist_publication_rule(
    customer_id: int,
    config_id: int,
    rule_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    config = await crud_customer_pricelist_config.get_by_id(
        session=session, customer_id=customer_id, config_id=config_id
    )
    if not config:
        raise HTTPException(status_code=404, detail="Configuration not found")
    rule = await session.get(CustomerPriceListPublicationRule, rule_id)
    if rule is None or rule.config_id != config_id:
        raise HTTPException(status_code=404, detail="Publication rule not found")
    await session.delete(rule)
    await session.commit()


def _latest_own_pricelist_ids_query():
    return (
        select(func.max(PriceList.id))
        .join(Provider, Provider.id == PriceList.provider_id)
        .where(
            Provider.is_own_price.is_(True),
            PriceList.is_active.is_(True),
        )
        .group_by(PriceList.provider_config_id)
    )


@router.get(
    "/customers/{customer_id}/pricelist-configs/{config_id}/publication-candidates",
    tags=["customers", "pricelists"],
    response_model=List[CustomerPriceListPublicationCandidateOut],
)
async def search_customer_pricelist_publication_candidates(
    customer_id: int,
    config_id: int,
    search: str = Query(..., min_length=2, max_length=100),
    limit: int = Query(30, ge=1, le=100),
    provider_config_id: Optional[int] = Query(default=None, gt=0),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    config = await crud_customer_pricelist_config.get_by_id(
        session=session, customer_id=customer_id, config_id=config_id
    )
    if not config:
        raise HTTPException(status_code=404, detail="Configuration not found")
    latest_pricelist_ids = _latest_own_pricelist_ids_query()
    restrict_to_selected_source = provider_config_id is not None
    if provider_config_id is not None:
        configured_sources = await crud_customer_pricelist_source.get_by_config_id(
            config_id=config_id,
            session=session,
        )
        if provider_config_id not in {
            int(source.provider_config_id) for source in configured_sources
        }:
            raise HTTPException(
                status_code=400,
                detail="Источник не подключён к выбранной конфигурации клиента",
            )
        latest_pricelist_ids = select(func.max(PriceList.id)).where(
            PriceList.provider_config_id == provider_config_id,
            PriceList.is_active.is_(True),
        )
    current_prices = (
        select(
            PriceListAutoPartAssociation.autopart_id.label("autopart_id"),
            func.max(PriceListAutoPartAssociation.quantity).label("quantity"),
            func.min(PriceListAutoPartAssociation.price).label("price"),
        )
        .where(PriceListAutoPartAssociation.pricelist_id.in_(latest_pricelist_ids))
        .group_by(PriceListAutoPartAssociation.autopart_id)
        .subquery()
    )
    normalized = preprocess_oem_number(search)
    pattern = f"%{str(search).strip()}%"
    stmt = (
        select(
            AutoPart.id,
            Brand.name,
            AutoPart.oem_number,
            AutoPart.name,
            current_prices.c.quantity,
            current_prices.c.price,
            current_prices.c.autopart_id.is_not(None),
        )
        .join(Brand, Brand.id == AutoPart.brand_id)
        .outerjoin(current_prices, current_prices.c.autopart_id == AutoPart.id)
        .where(
            or_(
                AutoPart.oem_number.ilike(f"%{normalized}%"),
                AutoPart.name.ilike(pattern),
                Brand.name.ilike(pattern),
            )
        )
        .order_by(
            current_prices.c.autopart_id.is_(None),
            Brand.name.asc(),
            AutoPart.oem_number.asc(),
        )
        .limit(limit)
    )
    if restrict_to_selected_source:
        stmt = stmt.where(current_prices.c.autopart_id.is_not(None))
    rows = (await session.execute(stmt)).all()
    return [
        CustomerPriceListPublicationCandidateOut(
            autopart_id=row[0],
            brand=row[1],
            oem=row[2],
            name=row[3],
            quantity=int(row[4] or 0),
            price=float(row[5]) if row[5] is not None else None,
            in_current_price=bool(row[6]),
        )
        for row in rows
    ]


@router.get(
    "/customers/{customer_id}/pricelist-configs/{config_id}"
    "/publication-candidates/{autopart_id}/crosses",
    tags=["customers", "pricelists"],
    response_model=List[CustomerPriceListPublicationCandidateOut],
)
async def list_customer_pricelist_publication_crosses(
    customer_id: int,
    config_id: int,
    autopart_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    config = await crud_customer_pricelist_config.get_by_id(
        session=session, customer_id=customer_id, config_id=config_id
    )
    if not config:
        raise HTTPException(status_code=404, detail="Configuration not found")
    members = await load_bidirectional_cross_members(session, seed_autopart_ids=[autopart_id])
    members = [item for item in members if item.autopart_id != autopart_id]
    return [
        CustomerPriceListPublicationCandidateOut(
            autopart_id=item.autopart_id,
            brand=item.brand_name or "",
            oem=item.oem_number,
            name=item.name,
            quantity=0,
            price=None,
            in_current_price=False,
        )
        for item in members
    ]


@router.post(
    "/customers/{customer_id}/pricelist-configs/{config_id}/drafts",
    tags=["customers", "pricelists"],
    response_model=CustomerPriceListDraftOut,
)
async def build_customer_pricelist_draft(
    customer_id: int,
    config_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    customer = await crud_customer.get_by_id(
        customer_id=customer_id, session=session, load_relations=False
    )
    if not customer:
        raise HTTPException(status_code=404, detail="Customer not found")
    config = await crud_customer_pricelist_config.get_by_id(
        session=session, customer_id=customer_id, config_id=config_id,
        load_relations=False,
    )
    if not config:
        raise HTTPException(status_code=404, detail="Configuration not found")
    response = await process_customer_pricelist(
        customer=customer,
        request=CustomerPriceListCreate(customer_id=customer_id, config_id=config_id, items=[]),
        session=session,
        include_autoparts_response=False,
        delivery_mode="draft",
    )
    pricelist = await _load_customer_pricelist_draft(session, response.id)
    if pricelist is None:
        raise HTTPException(status_code=500, detail="Generated pricelist was not found")
    return _customer_pricelist_draft_response(pricelist)


@router.get(
    "/customers/{customer_id}/pricelist-configs/{config_id}/drafts",
    tags=["customers", "pricelists"],
    response_model=List[CustomerPriceListDraftOut],
)
async def list_customer_pricelist_drafts(
    customer_id: int,
    config_id: int,
    limit: int = Query(20, ge=1, le=100),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    rows = list(
        (
            await session.execute(
                select(CustomerPriceList)
                .options(
                    raiseload("*"),
                    selectinload(CustomerPriceList.approved_by_user),
                    selectinload(CustomerPriceList.rejected_by_user),
                )
                .where(
                    CustomerPriceList.customer_id == customer_id,
                    CustomerPriceList.customer_config_id == config_id,
                )
                .order_by(CustomerPriceList.id.desc())
                .limit(limit)
            )
        )
        .scalars()
        .all()
    )
    return [_customer_pricelist_draft_response(row) for row in rows]


@router.get(
    "/customers/{customer_id}/pricelist-configs/{config_id}/drafts/{pricelist_id}/rows",
    tags=["customers", "pricelists"],
    response_model=PaginatedCustomerPriceListExportRows,
)
async def list_customer_pricelist_draft_rows(
    customer_id: int,
    config_id: int,
    pricelist_id: int,
    search: Optional[str] = Query(default=None, max_length=100),
    row_type: Optional[str] = Query(default=None, max_length=32),
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=200),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    pricelist = await _load_customer_pricelist_draft(session, pricelist_id)
    if (
        pricelist is None
        or pricelist.customer_id != customer_id
        or pricelist.customer_config_id != config_id
    ):
        raise HTTPException(status_code=404, detail="Pricelist draft not found")
    filters = [CustomerPriceListExportRow.customer_pricelist_id == pricelist_id]
    if search:
        normalized = preprocess_oem_number(search)
        pattern = f"%{search.strip()}%"
        filters.append(
            or_(
                CustomerPriceListExportRow.normalized_oem.ilike(f"%{normalized}%"),
                CustomerPriceListExportRow.advertised_brand.ilike(pattern),
                CustomerPriceListExportRow.advertised_name.ilike(pattern),
            )
        )
    if row_type:
        filters.append(CustomerPriceListExportRow.row_type == row_type)
    total = int(
        (
            await session.execute(select(func.count(CustomerPriceListExportRow.id)).where(*filters))
        ).scalar_one()
    )
    rows = (
        await session.execute(
            select(CustomerPriceListExportRow, AutoPart, Brand)
            .outerjoin(
                AutoPart,
                AutoPart.id == CustomerPriceListExportRow.source_autopart_id,
            )
            .outerjoin(Brand, Brand.id == AutoPart.brand_id)
            .where(*filters)
            .order_by(
                CustomerPriceListExportRow.advertised_brand.asc(),
                CustomerPriceListExportRow.advertised_oem.asc(),
                CustomerPriceListExportRow.id.asc(),
            )
            .offset((page - 1) * page_size)
            .limit(page_size)
        )
    ).all()
    return PaginatedCustomerPriceListExportRows(
        items=[
            CustomerPriceListExportRowOut(
                id=export_row.id,
                source_autopart_id=export_row.source_autopart_id,
                advertised_brand=export_row.advertised_brand,
                advertised_oem=export_row.advertised_oem,
                advertised_name=export_row.advertised_name,
                quantity=export_row.quantity,
                multiplicity=export_row.multiplicity,
                price=float(export_row.price),
                row_type=export_row.row_type,
                publication_rule_id=export_row.publication_rule_id,
                actual_brand=brand.name if brand else None,
                actual_oem=autopart.oem_number if autopart else None,
                actual_name=autopart.name if autopart else None,
            )
            for export_row, autopart, brand in rows
        ],
        page=page,
        page_size=page_size,
        total=total,
    )


@router.get(
    "/customers/{customer_id}/pricelist-configs/{config_id}" "/drafts/{pricelist_id}/diagnostics",
    tags=["customers", "pricelists"],
)
async def diagnose_customer_pricelist_position(
    customer_id: int,
    config_id: int,
    pricelist_id: int,
    search: str = Query(..., min_length=2, max_length=100),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    pricelist = await _load_customer_pricelist_draft(session, pricelist_id)
    if (
        pricelist is None
        or pricelist.customer_id != customer_id
        or pricelist.customer_config_id != config_id
    ):
        raise HTTPException(status_code=404, detail="Pricelist draft not found")

    normalized = preprocess_oem_number(search).upper()
    published_rows = list(
        (
            await session.execute(
                select(CustomerPriceListExportRow)
                .where(
                    CustomerPriceListExportRow.customer_pricelist_id == pricelist_id,
                    CustomerPriceListExportRow.normalized_oem.ilike(f"%{normalized}%"),
                )
                .order_by(CustomerPriceListExportRow.price.asc())
                .limit(20)
            )
        )
        .scalars()
        .all()
    )
    if published_rows:
        return {
            "status": "published",
            "message": "Позиция присутствует в сохранённой версии.",
            "items": [
                {
                    "stage": "result",
                    "status": "published",
                    "brand": row.advertised_brand,
                    "oem": row.advertised_oem,
                    "name": row.advertised_name,
                    "quantity": row.quantity,
                    "price": float(row.price),
                    "reason": None,
                }
                for row in published_rows
            ],
        }

    summary = pricelist.generation_summary or {}
    final_filter_examples = (summary.get("final_filters") or {}).get("examples") or []
    source_pricelist_ids = [
        int(value) for value in summary.get("source_pricelist_ids", []) if str(value).isdigit()
    ]
    sources = await crud_customer_pricelist_source.get_by_config_id(
        config_id=config_id,
        session=session,
    )
    source_by_provider_config = {int(row.provider_config_id): row for row in sources}
    for source in sources:
        latest = await crud_pricelist.get_latest_pricelist_by_config(
            session=session,
            provider_config_id=source.provider_config_id,
        )
        if latest is not None and int(latest.id) not in source_pricelist_ids:
            source_pricelist_ids.append(int(latest.id))

    normalized_oem_expr = func.upper(
        func.replace(
            func.replace(
                func.replace(func.replace(AutoPart.oem_number, "-", ""), " ", ""),
                "/",
                "",
            ),
            ".",
            "",
        )
    )

    candidate_rows = (
        await session.execute(
            select(
                PriceList.id,
                PriceList.provider_config_id,
                AutoPart.id,
                Brand.id,
                Brand.name,
                AutoPart.oem_number,
                AutoPart.name,
                PriceListAutoPartAssociation.quantity,
                PriceListAutoPartAssociation.price,
            )
            .join(
                PriceListAutoPartAssociation,
                PriceListAutoPartAssociation.pricelist_id == PriceList.id,
            )
            .join(AutoPart, AutoPart.id == PriceListAutoPartAssociation.autopart_id)
            .join(Brand, Brand.id == AutoPart.brand_id)
            .where(
                PriceList.id.in_(source_pricelist_ids or [-1]),
                normalized_oem_expr.like(f"%{normalized}%"),
            )
            .order_by(PriceList.id.desc(), PriceListAutoPartAssociation.price.asc())
            .limit(50)
        )
    ).all()
    candidate_autopart_ids = {int(row[2]) for row in candidate_rows if row[2] is not None}
    published_by_source: dict[int, list[CustomerPriceListExportRow]] = {}
    if candidate_autopart_ids:
        source_exports = list(
            (
                await session.execute(
                    select(CustomerPriceListExportRow).where(
                        CustomerPriceListExportRow.customer_pricelist_id == pricelist_id,
                        CustomerPriceListExportRow.source_autopart_id.in_(candidate_autopart_ids),
                    )
                )
            )
            .scalars()
            .all()
        )
        for export_row in source_exports:
            published_by_source.setdefault(int(export_row.source_autopart_id), []).append(
                export_row
            )

    items = []
    for (
        source_pricelist_id,
        provider_config_id,
        autopart_id,
        brand_id,
        brand_name,
        oem_number,
        name,
        quantity,
        price,
    ) in candidate_rows:
        source = source_by_provider_config.get(int(provider_config_id or 0))
        reason = "Позиция не дошла до итогового файла."
        status_value = "excluded"
        published_variants = published_by_source.get(int(autopart_id), [])
        if published_variants:
            status_value = "transformed"
            preview = ", ".join(
                f"{row.advertised_brand} {row.advertised_oem}" for row in published_variants[:5]
            )
            reason = f"Исходная позиция преобразована и опубликована как: {preview}."
        elif source is None:
            reason = "Прайс поставщика не подключён к этой конфигурации."
        elif not source.enabled:
            reason = "Источник выключен."
        else:
            brand_filter = source.brand_filters or {}
            position_filter = source.position_filters or {}
            source_settings = source.additional_filters or {}
            dragonzap_mode = str(source_settings.get("DRAGONZAP_MODE") or "normal").lower()
            brand_ids = {
                int(value) for value in brand_filter.get("brands", []) if str(value).isdigit()
            }
            filter_type = str(brand_filter.get("type") or "").lower()
            position_ids = {
                int(value) for value in position_filter.get("autoparts", []) if str(value).isdigit()
            }
            position_filter_type = str(position_filter.get("type") or "").lower()
            final_example = next(
                (
                    item
                    for item in final_filter_examples
                    if int(item.get("source_autopart_id") or 0) == int(autopart_id)
                ),
                None,
            )
            if final_example is not None:
                reason = (
                    "Позиция исключена финальным фильтром: "
                    f"{final_example.get('reason') or 'совпало правило фильтрации'}."
                )
            elif position_filter_type == "exclude" and int(autopart_id) in position_ids:
                reason = "Позиция исключена точечным фильтром источника."
            elif (
                position_filter_type == "include"
                and position_ids
                and int(autopart_id) not in position_ids
            ):
                reason = "Позиция не входит в разрешённый список источника."
            elif filter_type == "exclude" and int(brand_id) in brand_ids:
                if str(brand_name or "").upper() == "DRAGONZAP" and dragonzap_mode in {
                    "transform_only",
                    "auto",
                }:
                    reason = (
                        "Исходная строка DragonZap используется только для "
                        "преобразования; она не публикуется под брендом DragonZap."
                    )
                else:
                    reason = "Бренд исключён фильтром источника."
            elif filter_type == "include" and brand_ids and int(brand_id) not in brand_ids:
                reason = "Бренд не входит в разрешённый список источника."
            elif source.min_price is not None and float(price) < float(source.min_price):
                reason = "Цена ниже минимального ограничения источника."
            elif source.max_price is not None and float(price) > float(source.max_price):
                reason = "Цена выше максимального ограничения источника."
            elif source.min_quantity is not None and int(quantity) < int(source.min_quantity):
                reason = "Остаток ниже минимального ограничения источника."
            elif source.max_quantity is not None and int(quantity) > int(source.max_quantity):
                reason = "Остаток выше максимального ограничения источника."
            else:
                brand_rules = source_settings.get("BRAND_FILTER_RULES", [])
                if not isinstance(brand_rules, list):
                    brand_rules = []
                for rule in brand_rules:
                    if not isinstance(rule, dict):
                        continue
                    rule_brand_ids = {
                        int(value) for value in rule.get("brand_ids", []) if str(value).isdigit()
                    }
                    if int(brand_id) not in rule_brand_ids:
                        continue
                    inside_limits = True
                    if rule.get("min_price") is not None:
                        inside_limits &= float(price) >= float(rule["min_price"])
                    if rule.get("max_price") is not None:
                        inside_limits &= float(price) <= float(rule["max_price"])
                    if rule.get("min_quantity") is not None:
                        inside_limits &= int(quantity) >= int(rule["min_quantity"])
                    if rule.get("max_quantity") is not None:
                        inside_limits &= int(quantity) <= int(rule["max_quantity"])
                    action = str(rule.get("action") or "include").lower()
                    if (action == "exclude" and inside_limits) or (
                        action != "exclude" and not inside_limits
                    ):
                        reason = "Позиция исключена отдельным правилом бренда."
                        break
                else:
                    reason = (
                        "Позиция прошла фильтры источника, но была удалена "
                        "при преобразовании, ручном правиле или сворачивании дублей."
                    )
        items.append(
            {
                "stage": "source_filters",
                "status": status_value,
                "source_pricelist_id": source_pricelist_id,
                "provider_config_id": provider_config_id,
                "autopart_id": autopart_id,
                "brand": brand_name,
                "oem": oem_number,
                "name": name,
                "quantity": quantity,
                "price": float(price),
                "reason": reason,
            }
        )
    has_transformed = any(item["status"] == "transformed" for item in items)
    return {
        "status": "transformed" if has_transformed else ("excluded" if items else "not_found"),
        "message": (
            "Исходная позиция опубликована после преобразования."
            if has_transformed
            else (
                "Найдены исходные предложения, которые не попали в версию."
                if items
                else "Позиция не найдена ни в версии, ни в использованных источниках."
            )
        ),
        "items": items,
    }


@router.get(
    "/customers/{customer_id}/pricelist-configs/{config_id}/drafts/{pricelist_id}/download",
    tags=["customers", "pricelists"],
)
async def download_customer_pricelist_draft(
    customer_id: int,
    config_id: int,
    pricelist_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    pricelist = await _load_customer_pricelist_draft(session, pricelist_id)
    if (
        pricelist is None
        or pricelist.customer_id != customer_id
        or pricelist.customer_config_id != config_id
        or not pricelist.artifact_path
    ):
        raise HTTPException(status_code=404, detail="Pricelist artifact not found")
    path = Path(pricelist.artifact_path).resolve()
    artifact_root = CUSTOMER_PRICELIST_ARTIFACT_ROOT.resolve()
    if artifact_root not in path.parents or not path.is_file():
        raise HTTPException(status_code=404, detail="Pricelist artifact not found")
    return FileResponse(
        path,
        media_type=pricelist.artifact_content_type,
        filename=pricelist.artifact_filename,
    )


@router.post(
    "/customers/{customer_id}/pricelist-configs/{config_id}/drafts/{pricelist_id}/approve",
    tags=["customers", "pricelists"],
    response_model=CustomerPriceListDraftOut,
)
async def approve_customer_pricelist_draft(
    customer_id: int,
    config_id: int,
    pricelist_id: int,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(require_admin),
):
    customer = await crud_customer.get_by_id(
        customer_id=customer_id, session=session, load_relations=False
    )
    config = await crud_customer_pricelist_config.get_by_id(
        session=session, customer_id=customer_id, config_id=config_id,
        load_relations=False,
    )
    pricelist = await _load_customer_pricelist_draft(session, pricelist_id)
    if not customer or not config or not pricelist:
        raise HTTPException(status_code=404, detail="Pricelist draft not found")
    if pricelist.customer_id != customer_id or pricelist.customer_config_id != config_id:
        raise HTTPException(status_code=404, detail="Pricelist draft not found")
    if pricelist.generation_status == "sent":
        return _customer_pricelist_draft_response(pricelist)
    if pricelist.generation_status == "rejected":
        raise HTTPException(status_code=409, detail="Черновик уже отклонён")
    quality_control = (pricelist.generation_summary or {}).get("quality_control") or {}
    if bool(quality_control.get("enabled")) and quality_control.get("status") == "failed":
        failed_checks = [
            str(check.get("message") or check.get("key") or "Неизвестная проверка")
            for check in quality_control.get("checks", [])
            if check.get("status") == "failed"
        ]
        detail = "Контроль качества не пройден"
        if failed_checks:
            detail = f"{detail}: {'; '.join(failed_checks)}"
        raise HTTPException(status_code=409, detail=detail)
    if config.emex_price_list_code:
        from dz_fastapi.services.customer_pricelist_jobs import enqueue_job

        if pricelist.generation_status != "queued":
            await enqueue_job(
                session, customer_id=customer_id, config_id=config_id, action="send",
                pricelist_id=pricelist_id, user_id=current_user.id,
            )
        return _customer_pricelist_draft_response(pricelist)
    if not customer_pricelist_sends_email(config):
        # Рассылка клиенту выключена: подтверждение только делает прайс
        # действующим (по нему считаются заказы), письмо не уходит.
        # Отправить вручную можно кнопкой «Отправить прайс получателям».
        approved_at = now_moscow()
        if pricelist.published_at is None:
            pricelist.published_at = approved_at
        pricelist.approved_at = pricelist.approved_at or approved_at
        pricelist.approved_by_user_id = pricelist.approved_by_user_id or current_user.id
        pricelist.send_error = None
        session.add(pricelist)
        await session.commit()
        pricelist = await _load_customer_pricelist_draft(session, pricelist_id)
        if pricelist is None:
            raise HTTPException(status_code=500, detail="Approved pricelist was not found")
        return _customer_pricelist_draft_response(pricelist)
    path = Path(pricelist.artifact_path or "").resolve()
    artifact_root = CUSTOMER_PRICELIST_ARTIFACT_ROOT.resolve()
    if artifact_root not in path.parents or not path.is_file():
        raise HTTPException(status_code=404, detail="Pricelist artifact not found")
    recipients = config.emails or (
        [customer.email_outgoing_price] if customer.email_outgoing_price else []
    )
    if not any(str(email or "").strip() for email in recipients):
        raise HTTPException(
            status_code=400,
            detail=(
                "Не указан получатель прайс-листа. Заполните поле «Получатели» "
                "или исходящий email в карточке клиента."
            ),
        )
    try:
        delivery_result = await send_pricelist(
            session=session,
            customer=customer,
            config=config,
            to_emails=recipients,
            df_excel=None,
            attachment_bytes=await asyncio.to_thread(path.read_bytes),
            attachment_filename=pricelist.artifact_filename,
            attachment_local_path=str(path),
            attachment_content_type=pricelist.artifact_content_type,
            customer_pricelist_id=pricelist.id,
            subject=f"Прайс лист {pricelist.date}",
            body="Добрый день, высылаем Вам наш прайс-лист",
        )
    except Exception as exc:
        await session.refresh(pricelist)
        pricelist.generation_status = (
            "partially_sent"
            if customer_pricelist_has_successful_delivery(pricelist)
            else "send_failed"
        )
        pricelist.send_error = str(exc)
        session.add(pricelist)
        await session.commit()
        raise HTTPException(status_code=502, detail=str(exc))
    sent_at = now_moscow()
    if delivery_result in {"queued", "partially_sent"}:
        pricelist.generation_status = delivery_result
        pricelist.sent_at = None
    else:
        pricelist.generation_status = "sent"
        pricelist.sent_at = sent_at
        pricelist.published_at = sent_at
        config.last_sent_at = sent_at
    pricelist.approved_at = sent_at
    pricelist.approved_by_user_id = current_user.id
    pricelist.send_error = None
    session.add(pricelist)
    session.add(config)
    await session.commit()
    pricelist = await _load_customer_pricelist_draft(session, pricelist_id)
    if pricelist is None:
        raise HTTPException(status_code=500, detail="Sent pricelist was not found")
    return _customer_pricelist_draft_response(pricelist)


@router.post(
    "/customers/{customer_id}/pricelist-configs/{config_id}/drafts/{pricelist_id}/reject",
    tags=["customers", "pricelists"],
    response_model=CustomerPriceListDraftOut,
)
async def reject_customer_pricelist_draft(
    customer_id: int,
    config_id: int,
    pricelist_id: int,
    payload: CustomerPriceListDraftRejectIn,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(require_admin),
):
    pricelist = await _load_customer_pricelist_draft(session, pricelist_id)
    if (
        pricelist is None
        or pricelist.customer_id != customer_id
        or pricelist.customer_config_id != config_id
    ):
        raise HTTPException(status_code=404, detail="Pricelist draft not found")
    if pricelist.generation_status == "sent":
        raise HTTPException(status_code=409, detail="Отправленный прайс отклонить нельзя")
    pricelist.generation_status = "rejected"
    pricelist.rejected_at = now_moscow()
    pricelist.rejected_by_user_id = current_user.id
    pricelist.decision_reason = payload.reason.strip()
    session.add(pricelist)
    await session.commit()
    pricelist = await _load_customer_pricelist_draft(session, pricelist_id)
    if pricelist is None:
        raise HTTPException(status_code=500, detail="Rejected pricelist was not found")
    return _customer_pricelist_draft_response(pricelist)


@router.post(
    "/customers/{customer_id}/pricelists/",
    tags=["customers", "pricelists"],
    status_code=status.HTTP_201_CREATED,
    summary="Create a pricelist for a customer",
    response_model=CustomerPriceListResponse,
)
async def create_customer_pricelist(
    customer_id: int,
    request: CustomerPriceListCreate,
    session: AsyncSession = Depends(get_session),
):
    logger.info(f"Incoming request: customer_id={customer_id}" f", body={request.model_dump()}")

    # customer = await crud_customer.get_by_id(
    #     customer_id=customer_id,
    #     session=session
    # )
    # if not customer:
    #     logger.error(f'Customer with id {customer_id} not found.')
    #     raise HTTPException(
    #         status_code=404,
    #         detail='Customer not found'
    #     )
    #
    # config = await crud_customer_pricelist_config.get_by_id(
    #     config_id=request.config_id,
    #     customer_id=customer_id,
    #     session=session
    # )
    # if not config:
    #     raise HTTPException(
    #         status_code=400,
    #         detail='No pricelist configuration found for the customer'
    #     )
    #
    # combined_data = []
    #
    # for pricelist_id in request.items:
    #     associations = await crud_pricelist.fetch_pricelist_data(
    #         pricelist_id,
    #         session
    #     )
    #     if not associations:
    #         continue
    #
    #     df = await crud_pricelist.transform_to_dataframe(
    #         associations=associations,
    #         session=session
    #     )
    #     logger.debug(f'Transform file to dataframe {df}')
    #
    #     df = crud_customer_pricelist.apply_coefficient(df, config)
    #     combined_data.append(df)
    #
    # if combined_data:
    #     final_df = pd.concat(combined_data, ignore_index=True)
    #
    #     # Deduplicate: keep the lowest price for each autopart
    #     final_df = final_df.sort_values(
    #         by=['oem_number', 'brand', 'price']
    #     ).drop_duplicates(subset=['oem_number', 'brand'], keep='first')
    # else:
    #     final_df = pd.DataFrame()
    #
    # logger.debug(
    # f'Final DataFrame before creating associations:\n{final_df}'
    # )
    # # Apply exclusions
    #
    # if not final_df.empty:
    #     if request.excluded_supplier_positions:
    #         for provider_id,
    #         excluded_autoparts
    #         in request.excluded_supplier_positions.items():
    #             final_df = position_exclude(
    #                 provider_id=provider_id,
    #                 excluded_autoparts=excluded_autoparts,
    #                 df=final_df
    #             )
    #     customer_autoparts_data = final_df.to_dict('records')
    # else:
    #     raise HTTPException(
    #         status_code=400,
    #         detail='No autoparts to include in the pricelist'
    #     )
    #
    # customer_pricelist = CustomerPriceList(
    #     customer=customer,
    #     date=request.date or date.today(),
    #     is_active=True
    # )
    # session.add(customer_pricelist)
    # await session.flush()
    #
    # associations = await crud_customer_pricelist.create_associations(
    #     customer_pricelist_id=customer_pricelist.id,
    #     autoparts_data=customer_autoparts_data,
    #     session=session
    # )
    #
    # # Prepare data for Excel file
    # df_excel = prepare_excel_data(associations=associations)
    #
    # if config.additional_filters.get('ZZAP'):
    #     logger.debug(f'Зашел в get additional_filters')
    #     df_excel =
    #     await dz_fastapi.services.process.add_origin_brand_from_dz(
    #         price_zzap=df_excel,
    #         session=session
    #     )
    # logger.debug(f'Измененный файл для ZZAP: {df}')
    # await session.commit()
    #
    # await send_pricelist(
    #     customer=customer,
    #     df_excel=df_excel,
    #     subject=f'Прайс лист {customer_pricelist.date}',
    #     body='Добрый день, высылаем Вам наш прайс-лист',
    #     attachment_filename=f'zzap_kross.xlsx'
    # )
    #
    # autoparts_response = []
    # for assoc in associations:
    #     autopart = AutoPartResponse.model_validate(
    #     assoc.autopart,
    #     from_attributes=True
    #     )
    #     autopart_in_pricelist = AutoPartInPricelist(
    #         autopart_id=assoc.autopart_id,
    #         quantity=assoc.quantity,
    #         price=float(assoc.price),
    #         autopart=autopart
    #     )
    #     autoparts_response.append(autopart_in_pricelist)
    #
    # response = CustomerPriceListResponse(
    #     id=customer_pricelist.id,
    #     date=customer_pricelist.date,
    #     customer_id=customer_id,
    #     autoparts=autoparts_response
    # )
    customer = await crud_customer.get_by_id(customer_id=customer_id, session=session)
    if not customer:
        logger.error(f"Customer with id {customer_id} not found.")
        raise HTTPException(status_code=404, detail="Customer not found")

    # Этот ручной эндпоинт сохраняет полный ответ с позициями —
    # на него завязаны интеграционные проверки наценок и фильтров.
    response = await process_customer_pricelist(customer=customer, request=request, session=session)
    return response


@router.get(
    "/customers/{customer_id}/pricelists/",
    tags=["customers", "pricelists"],
    status_code=status.HTTP_200_OK,
    summary="Get all pricelists for a customer",
    response_model=List[CustomerAllPriceListResponse],
)
async def get_customer_pricelists(customer_id: int, session: AsyncSession = Depends(get_session)):
    customer = await crud_customer.get_by_id(customer_id=customer_id, session=session)
    if not customer:
        raise HTTPException(status_code=404, detail="Customer not found")

    pricelists = await crud_customer_pricelist.get_all_pricelist(
        session=session, customer_id=customer_id
    )

    if not pricelists:
        raise HTTPException(status_code=404, detail="No pricelists found for the customer")

    response = []
    for pricelist in pricelists:
        items = []
        for assoc in pricelist.autopart_associations:
            autopart = AutoPartResponse.model_validate(assoc.autopart)

            item = CustomerPriceListItem(
                autopart=autopart,
                quantity=assoc.quantity,
                price=float(assoc.price),
            )
            items.append(item)

        pricelist_response = CustomerAllPriceListResponse(
            id=pricelist.id,
            date=pricelist.date,
            customer_id=pricelist.customer_id,
            items=items,
        )
        response.append(pricelist_response)
    return response


@router.delete(
    "/customers/{customer_id}/pricelists/{pricelist_id}",
    tags=["customers", "pricelists"],
    status_code=status.HTTP_200_OK,
    summary="Delete all pricelists for a customer",
)
async def delete_customer_pricelists(
    customer_id: int,
    pricelist_id: int,
    session: AsyncSession = Depends(get_session),
):
    customer = await crud_customer.get_by_id(customer_id=customer_id, session=session)
    if not customer:
        raise HTTPException(status_code=404, detail="Customer not found")

    pricelist = await crud_customer_pricelist.get_by_id(
        session=session, customer_id=customer_id, pricelist_id=pricelist_id
    )

    if not pricelist:
        raise HTTPException(status_code=404, detail="No pricelist found for the customer")
    await session.delete(pricelist)
    await session.commit()
    return {"detail": (f"Deleted {pricelist_id} pricelist for customer {customer_id}")}


@router.post(
    "/providers/{provider_id}/download",
    tags=["providers", "pricelists"],
    status_code=status.HTTP_200_OK,
    summary="Download pricelist from email",
)
async def download_provider_pricelist(
    provider_id: int,
    provider_price_config_id: int,
):
    """Скачать прайс из почты и обработать.

    Работа идёт в фоне. Если за ~45 секунд не закончилась, отвечаем 202
    («идёт в фоне»), а ход виден в ``GET /providers/{id}/download/status``.
    """
    from fastapi.responses import JSONResponse

    from dz_fastapi.services.pricelist_download_jobs import WAIT_SECONDS, start_job

    job, started = start_job(provider_id, provider_price_config_id)
    try:
        await asyncio.wait_for(asyncio.shield(job.task), timeout=WAIT_SECONDS)
    except asyncio.TimeoutError:
        return JSONResponse(
            status_code=status.HTTP_202_ACCEPTED,
            content={
                "status": "running",
                "detail": (
                    "Загрузка прайса идёт в фоне и занимает до нескольких минут. "
                    "Ошибки нет: обновите страницу через 1-2 минуты. "
                    + ("" if started else "(Эта загрузка уже была запущена ранее.)")
                ).strip(),
                "started_at": job.started_at.isoformat(),
            },
        )
    if job.status == "error":
        raise HTTPException(status_code=job.error_status, detail=job.error)
    return job.result


@router.get(
    "/providers/{provider_id}/download/status",
    tags=["providers", "pricelists"],
    summary="Состояние загрузки прайса из почты",
)
async def download_provider_pricelist_status(
    provider_id: int,
    provider_price_config_id: int,
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.services.pricelist_download_jobs import get_job

    latest = await crud_pricelist.get_latest_pricelist_by_config(
        session=session, provider_config_id=provider_price_config_id
    )
    job = get_job(provider_id, provider_price_config_id)
    return {
        "job": job.as_dict() if job else None,
        "latest_pricelist": (
            {"id": latest.id, "date": str(latest.date)} if latest is not None else None
        ),
    }


def _pricelist_review_out(
    review: ProviderPricelistReview,
) -> ProviderPricelistReviewOut:
    return ProviderPricelistReviewOut.model_validate(review).model_copy(
        update={
            "decided_by_name": (
                getattr(review.decided_by, "name", None)
                or getattr(review.decided_by, "email", None)
            ),
            "config_name": (
                getattr(review.provider_config, "name_price", None)
                or f"Конфигурация #{review.provider_config_id}"
            ),
        }
    )


async def _get_pricelist_review(
    session: AsyncSession,
    *,
    provider_id: int,
    review_id: int,
    for_update: bool = False,
) -> ProviderPricelistReview:
    statement = (
        select(ProviderPricelistReview)
        .where(
            ProviderPricelistReview.id == review_id,
            ProviderPricelistReview.provider_id == provider_id,
        )
        .options(
            selectinload(ProviderPricelistReview.provider_config),
            selectinload(ProviderPricelistReview.decided_by),
        )
        .execution_options(populate_existing=True)
    )
    if for_update:
        statement = statement.with_for_update(of=ProviderPricelistReview)
    review = (await session.execute(statement)).scalar_one_or_none()
    if review is None:
        raise HTTPException(
            status_code=404,
            detail="Проверяемый прайс не найден",
        )
    return review


@router.get(
    "/providers/{provider_id}/pricelist-reviews",
    response_model=List[ProviderPricelistReviewOut],
    summary="Прайсы поставщика, ожидающие проверки, и история решений",
)
async def list_provider_pricelist_reviews(
    provider_id: int,
    limit: int = Query(default=50, ge=1, le=100),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    reviews = (
        (
            await session.execute(
                select(ProviderPricelistReview)
                .where(ProviderPricelistReview.provider_id == provider_id)
                .options(
                    selectinload(ProviderPricelistReview.provider_config),
                    selectinload(ProviderPricelistReview.decided_by),
                )
                .order_by(
                    ProviderPricelistReview.created_at.desc(),
                    ProviderPricelistReview.id.desc(),
                )
                .limit(limit)
            )
        )
        .scalars()
        .all()
    )
    return [_pricelist_review_out(review) for review in reviews]


@router.get(
    "/providers/{provider_id}/pricelist-reviews/{review_id}/download",
    summary="Скачать заблокированный прайс без публикации",
)
async def download_provider_pricelist_review(
    provider_id: int,
    review_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    review = await _get_pricelist_review(
        session,
        provider_id=provider_id,
        review_id=review_id,
    )
    return FileResponse(
        _pricelist_review_file_path(review),
        filename=review.source_filename,
        media_type="application/octet-stream",
    )


@router.post(
    "/providers/{provider_id}/pricelist-reviews/{review_id}/reject",
    response_model=ProviderPricelistReviewOut,
    summary="Отклонить подозрительное обновление прайса",
)
async def reject_provider_pricelist_review(
    provider_id: int,
    review_id: int,
    payload: ProviderPricelistReviewRejectIn,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(require_admin),
):
    review = await _get_pricelist_review(
        session,
        provider_id=provider_id,
        review_id=review_id,
        for_update=True,
    )
    if review.status != "pending":
        raise HTTPException(
            status_code=409,
            detail="По этому прайсу решение уже принято",
        )
    review.status = "rejected"
    review.decision_reason = payload.reason
    review.decided_at = now_moscow()
    review.decided_by_user_id = current_user.id
    review.processing_error = None
    session.add(review)
    await _mark_pricelist_review_notifications_read(session, review)
    await session.commit()
    return _pricelist_review_out(
        await _get_pricelist_review(
            session,
            provider_id=provider_id,
            review_id=review_id,
        )
    )


@router.post(
    "/providers/{provider_id}/pricelist-reviews/{review_id}/approve",
    response_model=ProviderPricelistReviewOut,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Принять и опубликовать заблокированный прайс",
)
async def approve_provider_pricelist_review(
    provider_id: int,
    review_id: int,
    payload: ProviderPricelistReviewApproveIn,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(require_admin),
):
    review = await _get_pricelist_review(
        session,
        provider_id=provider_id,
        review_id=review_id,
        for_update=True,
    )
    if review.status != "pending":
        raise HTTPException(
            status_code=409,
            detail="По этому прайсу решение уже принято или он обрабатывается",
        )
    # Файл проверяем сразу, а тяжёлый импорт выполняет отдельный scheduler.
    _pricelist_review_file_path(review)
    review.status = "queued"
    review.processing_error = None
    review.decision_reason = payload.reason or "Изменение проверено и подтверждено"
    review.decided_at = now_moscow()
    review.decided_by_user_id = current_user.id
    session.add(review)
    await session.commit()
    return _pricelist_review_out(
        await _get_pricelist_review(
            session,
            provider_id=provider_id,
            review_id=review_id,
        )
    )


@router.get(
    "/providers/{provider_id}/pricelist-analytics",
    tags=["providers", "analytic"],
    status_code=status.HTTP_200_OK,
    summary="Сводный анализ последних прайсов поставщика",
    response_model=List[ProviderPricelistAnalysisResponse],
)
async def get_provider_pricelist_analytics(
    provider_id: int,
    top_n: int = Query(
        20,
        ge=1,
        le=100,
        description="Количество позиций в каждом блоке анализа",
    ),
    session: AsyncSession = Depends(get_session),
):
    provider_page = await crud_provider.get_full_by_id(
        provider_id=provider_id,
        session=session,
    )
    if provider_page is None:
        raise HTTPException(status_code=404, detail="Provider not found")

    analyses: list[ProviderPricelistAnalysisResponse] = []
    for config in provider_page.pricelist_configs:
        summary = await get_pricelist_change_summary(
            session=session,
            provider_id=provider_id,
            provider_config_id=config.id,
            top_n=top_n,
        )
        analyses.append(
            ProviderPricelistAnalysisResponse(
                config_id=config.id,
                config_name=config.name_price,
                **summary,
            )
        )

    analyses.sort(key=lambda item: (item.config_name is None, item.config_name or ""))
    return analyses


def _explorer_filters(
    brand_ids: List[int] = Query(default_factory=list),
    q: Optional[str] = None,
    price_min: Optional[float] = None,
    price_max: Optional[float] = None,
    qty_min: Optional[int] = None,
    qty_max: Optional[int] = None,
    in_stock: Optional[bool] = None,
    price_change: Optional[str] = Query(None, pattern="^(up|down|any|new|unchanged)$"),
    price_change_min_pct: Optional[float] = None,
    quantity_change: Optional[str] = Query(None, pattern="^(up|down|appeared|disappeared)$"),
    sold_30d_min: Optional[int] = None,
    score_min: Optional[float] = None,
    top_only: bool = False,
    market_only: bool = False,
    demand: Optional[str] = Query(None, pattern="^(with|without)$"),
    vs_market_min_pct: Optional[float] = None,
    vs_market_max_pct: Optional[float] = None,
) -> ExplorerFilters:
    return ExplorerFilters(
        brand_ids=brand_ids,
        q=q,
        price_min=price_min,
        price_max=price_max,
        qty_min=qty_min,
        qty_max=qty_max,
        in_stock=in_stock,
        price_change=price_change,
        price_change_min_pct=price_change_min_pct,
        quantity_change=quantity_change,
        sold_30d_min=sold_30d_min,
        score_min=score_min,
        top_only=top_only,
        market_only=market_only,
        demand=demand,
        vs_market_min_pct=vs_market_min_pct,
        vs_market_max_pct=vs_market_max_pct,
    )


def _pricelist_meta(pricelist) -> Optional[dict]:
    if pricelist is None:
        return None
    return {
        "id": pricelist.id,
        "date": pricelist.date.isoformat() if pricelist.date else None,
        "config_id": pricelist.provider_config_id,
    }


@router.get(
    "/providers/{provider_id}/pricelist-explorer/pricelists/",
    tags=["providers", "analytic"],
    summary="Загруженные прайсы поставщика (для выбора в анализе)",
)
async def explorer_pricelists(provider_id: int, session: AsyncSession = Depends(get_session)):
    return await list_provider_pricelists(session, provider_id)


@router.get(
    "/providers/{provider_id}/pricelist-explorer/brands/",
    tags=["providers", "analytic"],
    summary="Бренды выбранного прайса с числом позиций",
)
async def explorer_brands(
    provider_id: int,
    config_id: Optional[int] = None,
    pricelist_id: Optional[int] = None,
    session: AsyncSession = Depends(get_session),
):
    current, _ = await resolve_pricelists(
        session, provider_id, config_id=config_id, pricelist_id=pricelist_id, compare_to=None
    )
    if current is None:
        return []
    return await pricelist_brand_facets(session, current.id)


@router.get(
    "/providers/{provider_id}/pricelist-explorer/",
    tags=["providers", "analytic"],
    summary="Позиции загруженного прайса с фильтрами и аналитикой",
)
async def explorer_rows(
    provider_id: int,
    config_id: Optional[int] = None,
    pricelist_id: Optional[int] = None,
    compare_to: Optional[int] = None,
    filters: ExplorerFilters = Depends(_explorer_filters),
    sort_by: str = "stock_value",
    sort_dir: str = Query("desc", pattern="^(asc|desc)$"),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    session: AsyncSession = Depends(get_session),
):
    if await crud_provider.get_by_id(provider_id=provider_id, session=session) is None:
        raise HTTPException(status_code=404, detail="Provider not found")
    current, previous = await resolve_pricelists(
        session,
        provider_id,
        config_id=config_id,
        pricelist_id=pricelist_id,
        compare_to=compare_to,
    )
    if current is None:
        return {"pricelist": None, "compared_with": None, "total": 0, "rows": [], "summary": None}
    result = await explore_pricelist(
        session,
        current=current,
        previous=previous,
        filters=filters,
        sort_by=sort_by,
        sort_dir=sort_dir,
        limit=limit,
        offset=offset,
    )
    return {
        "pricelist": _pricelist_meta(current),
        "compared_with": _pricelist_meta(previous),
        **result,
    }


@router.get(
    "/providers/{provider_id}/pricelist-explorer/price-history/",
    tags=["providers", "analytic"],
    summary="История цены позиции у поставщика (для графика при наведении)",
)
async def explorer_price_history(
    provider_id: int,
    autopart_id: int,
    config_id: Optional[int] = None,
    limit: int = Query(40, ge=2, le=200),
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.models.autopart import AutoPartPriceHistory

    stmt = select(
        AutoPartPriceHistory.pricelist_id,
        AutoPartPriceHistory.created_at,
        AutoPartPriceHistory.price,
    ).where(
        AutoPartPriceHistory.provider_id == provider_id,
        AutoPartPriceHistory.autopart_id == autopart_id,
    )
    if config_id:
        stmt = stmt.where(AutoPartPriceHistory.provider_config_id == config_id)
    rows = (
        await session.execute(stmt.order_by(AutoPartPriceHistory.created_at.desc()).limit(limit))
    ).all()
    # Одна точка на прайс; по возрастанию даты — так рисуется график
    seen: set[int] = set()
    points = []
    for pricelist_id, created_at, price in rows:
        if pricelist_id in seen:
            continue
        seen.add(pricelist_id)
        points.append({"date": created_at.date().isoformat(), "price": float(price)})
    points.reverse()
    return {"points": points}


@router.get(
    "/providers/{provider_id}/pricelist-explorer/export/",
    tags=["providers", "analytic"],
    summary="Выгрузка отфильтрованных позиций прайса в Excel",
)
async def explorer_export(
    provider_id: int,
    config_id: Optional[int] = None,
    pricelist_id: Optional[int] = None,
    compare_to: Optional[int] = None,
    filters: ExplorerFilters = Depends(_explorer_filters),
    sort_by: str = "stock_value",
    sort_dir: str = Query("desc", pattern="^(asc|desc)$"),
    session: AsyncSession = Depends(get_session),
):
    import io

    import pandas as pd
    from fastapi.responses import StreamingResponse

    current, previous = await resolve_pricelists(
        session,
        provider_id,
        config_id=config_id,
        pricelist_id=pricelist_id,
        compare_to=compare_to,
    )
    if current is None:
        raise HTTPException(status_code=404, detail="Прайс не найден")
    result = await explore_pricelist(
        session,
        current=current,
        previous=previous,
        filters=filters,
        sort_by=sort_by,
        sort_dir=sort_dir,
        limit=50000,
        offset=0,
    )
    columns = {
        "oem_number": "Артикул",
        "brand_name": "Бренд",
        "name": "Наименование",
        "price": "Цена",
        "prev_price": "Цена в прошлом прайсе",
        "price_change_pct": "Изменение цены, %",
        "quantity": "Остаток",
        "prev_quantity": "Остаток в прошлом прайсе",
        "multiplicity": "Кратность",
        "stock_value": "Сумма остатка",
        "sold_qty_30d": "Продано за 30 дн.",
        "sold_qty_90d": "Продано за 90 дн.",
        "recommendation_score": "Оценка рекомендации",
        "market_min_price": "Мин. цена рынка",
        "vs_market_pct": "К мин. цене рынка, %",
        "supplier_count": "Поставщиков",
    }
    frame = pd.DataFrame(result["rows"]).reindex(columns=list(columns)).rename(columns=columns)
    for col in frame.select_dtypes(include=["object"]).columns:
        frame[col] = frame[col].map(lambda v: float(v) if hasattr(v, "as_tuple") else v)
    buffer = io.BytesIO()
    frame.to_excel(buffer, index=False, sheet_name="Прайс")
    buffer.seek(0)
    date_part = current.date.isoformat() if current.date else str(current.id)
    return StreamingResponse(
        buffer,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={
            "Content-Disposition": (
                f'attachment; filename="pricelist_{provider_id}_{date_part}.xlsx"'
            )
        },
    )


@router.get(
    "/providers/{provider_id}/popularity/",
    tags=["providers", "analytic"],
    status_code=status.HTTP_200_OK,
    summary="Get analytic autoparts for provider",
)
async def get_autopart_popularity(
    provider_id: Optional[int],
    date_start: Optional[str] = Query(default=None, description="Start date in format YYYY-MM-DD"),
    date_finish: Optional[str] = Query(default=None, description="End date in format YYYY-MM-DD"),
    session: AsyncSession = Depends(get_session),
):
    start_dt, finish_dt = check_start_and_finish_date(date_start, date_finish)

    df = await analyze_autopart_popularity(
        provider_id=provider_id,
        session=session,
        date_start=start_dt,
        date_finish=finish_dt,
    )
    top_df = df.head(20).copy()
    items = []
    for row in top_df.to_dict(orient="records"):
        row["last_seen"] = (
            row["last_seen"].isoformat()
            if getattr(row.get("last_seen"), "isoformat", None)
            else row.get("last_seen")
        )
        items.append(row)

    return {
        "provider_id": provider_id,
        "date_start": start_dt.date().isoformat(),
        "date_finish": finish_dt.date().isoformat(),
        "items": items,
    }


@router.post(
    "/providers/{provider_id}/abbreviations",
    tags=["providers", "abbreviations"],
    response_model=ProviderAbbreviationOut,
    status_code=status.HTTP_201_CREATED,
    summary="Добавить аббревиатуру",
)
async def add_abbreviation(
    provider_id: int,
    abbreviation_name: str = Body(..., embed=True),
    session: AsyncSession = Depends(get_session),
):
    abbr = await crud_provider_abbreviation.add_abbreviation(
        session=session,
        provider_id=provider_id,
        abbreviation=abbreviation_name,
    )
    return abbr


@router.patch(
    "/providers/{provider_id}/abbreviations/{abbr_id}",
    tags=["providers", "abbreviations"],
    response_model=ProviderAbbreviationOut,
    status_code=status.HTTP_200_OK,
    summary="Обновить аббревиатуру",
)
async def update_abbreviation(
    provider_id: int,
    abbr_id: int,
    new_abbreviation: str = Body(..., embed=True),
    session: AsyncSession = Depends(get_session),
):
    provider = crud_provider.get_by_id(provider_id=provider_id, session=session)
    if provider is None:
        raise HTTPException(status_code=404, detail="Provider not found")
    abbr = await crud_provider_abbreviation.update_abbreviation(
        session=session,
        abbreviation_id=abbr_id,
        new_abbreviation=new_abbreviation,
    )
    if provider_id != abbr.provider_id:
        raise HTTPException(status_code=404, detail="Provider have not this abbreviation")
    return abbr


@router.delete(
    "/providers/{provider_id}/abbreviations/{abbr_id}",
    tags=["providers", "abbreviations"],
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Обновить аббревиатуру",
)
async def delete_abbreviation(
    provider_id: int,
    abbr_id: int,
    session: AsyncSession = Depends(get_session),
):
    provider = await crud_provider.get_by_id(provider_id=provider_id, session=session)
    if provider is None:
        raise HTTPException(status_code=404, detail="Provider not found")
    await crud_provider_abbreviation.delete_abbreviation(session=session, abbreviation_id=abbr_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.delete(
    "/providers/{provider_id}/pricelist-config/{config_id}/",
    tags=["providers", "pricelist-config"],
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Delete price list configuration",
)
async def delete_provider_pricelist_config(
    provider_id: int,
    config_id: int,
    session: AsyncSession = Depends(get_session),
):
    """Удалить конфигурацию прайс-листа поставщика"""
    provider = await crud_provider.get_by_id(provider_id=provider_id, session=session)
    if not provider:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Provider not found")
    config = await crud_provider_pricelist_config.get_by_id(config_id=config_id, session=session)
    if not config or config.provider_id != provider_id:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Configuration not found for this provider",
        )
    await session.delete(config)
    await session.commit()

    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.delete(
    "/providers/{provider_id}/supplier-response-config/{config_id}/",
    tags=["providers", "supplier-response-config"],
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Delete supplier response configuration",
)
async def delete_supplier_response_config(
    provider_id: int,
    config_id: int,
    session: AsyncSession = Depends(get_session),
):
    provider = await crud_provider.get_by_id(
        provider_id=provider_id,
        session=session,
    )
    if not provider:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Provider not found",
        )
    config = await crud_supplier_response_config.get_by_id(config_id, session)
    if not config or config.provider_id != provider_id:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Supplier response configuration not found for provider",
        )
    await session.delete(config)
    await session.commit()


@router.get(
    "/admin/order-windows/today",
    tags=["admin", "order-windows"],
    summary="Today order arrival windows per customer",
)
async def get_today_order_windows(
    session: AsyncSession = Depends(get_session),
):
    """
    Returns today's expected order arrival windows for all customers
    that have enough historical data, along with their current status.
    """
    data = await get_today_order_windows_status(session)
    from dz_fastapi.core.time import now_moscow as _now

    return {
        "generated_at": _now().isoformat(),
        "windows": data,
    }
    return Response(status_code=status.HTTP_204_NO_CONTENT)


# ── Почты клиента для рекламаций ─────────────────────────────────────────


@router.get(
    "/customers/{customer_id}/reclamation-emails",
    response_model=List[CustomerReclamationEmailOut],
    tags=["customer", "reclamation"],
    summary="Список почт клиента для рекламаций",
)
async def list_customer_reclamation_emails(
    customer_id: int,
    session: AsyncSession = Depends(get_session),
):
    rows = (
        (
            await session.execute(
                select(CustomerReclamationEmail)
                .where(CustomerReclamationEmail.customer_id == customer_id)
                .order_by(CustomerReclamationEmail.id.asc())
            )
        )
        .scalars()
        .all()
    )
    return [CustomerReclamationEmailOut.model_validate(row) for row in rows]


@router.post(
    "/customers/{customer_id}/reclamation-emails",
    response_model=CustomerReclamationEmailOut,
    status_code=status.HTTP_201_CREATED,
    tags=["customer", "reclamation"],
    summary="Добавить почту клиента для рекламаций",
)
async def add_customer_reclamation_email(
    customer_id: int,
    payload: CustomerReclamationEmailCreate,
    session: AsyncSession = Depends(get_session),
):
    customer = await session.get(Customer, customer_id)
    if customer is None:
        raise HTTPException(status_code=404, detail="Клиент не найден")
    normalized = str(payload.email).strip().lower()
    existing = (
        await session.execute(
            select(CustomerReclamationEmail).where(
                CustomerReclamationEmail.customer_id == customer_id,
                CustomerReclamationEmail.email == normalized,
            )
        )
    ).scalar_one_or_none()
    if existing is not None:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Этот адрес уже добавлен этому клиенту",
        )
    row = CustomerReclamationEmail(
        customer_id=customer_id,
        email=normalized,
        comment=(payload.comment or None),
    )
    session.add(row)
    await session.commit()
    await session.refresh(row)
    return CustomerReclamationEmailOut.model_validate(row)


@router.delete(
    "/customers/{customer_id}/reclamation-emails/{email_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    tags=["customer", "reclamation"],
    summary="Удалить почту клиента для рекламаций",
)
async def delete_customer_reclamation_email(
    customer_id: int,
    email_id: int,
    session: AsyncSession = Depends(get_session),
):
    row = await session.get(CustomerReclamationEmail, email_id)
    if row is None or row.customer_id != customer_id:
        raise HTTPException(status_code=404, detail="Адрес не найден")
    await session.delete(row)
    await session.commit()
    return Response(status_code=status.HTTP_204_NO_CONTENT)

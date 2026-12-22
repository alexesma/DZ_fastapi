import io
import logging
import zipfile
from functools import lru_cache
from io import StringIO
from pathlib import Path
from typing import List, Optional
from uuid import uuid4

import aiofiles
import pandas as pd
import plotly.graph_objects as go
import rarfile
from fastapi import (
    APIRouter,
    BackgroundTasks,
    Body,
    Depends,
    File,
    Form,
    HTTPException,
    Query,
    UploadFile,
    status,
)
from PIL import Image, ImageDraw, ImageOps
from plotly.colors import qualitative
from plotly.subplots import make_subplots
from pydantic import BaseModel, Field, conint
from sqlalchemy import case, func, or_
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select
from sqlalchemy.orm import selectinload
from starlette.responses import HTMLResponse

from dz_fastapi.analytics.price_history import (
    analyze_autopart_allprices,
    prepare_price_history_plot_data,
)
from dz_fastapi.analytics.restock_logic import (
    get_autoparts_below_min_balance,
    process_restock_pipeline,
)
from dz_fastapi.api.deps import get_current_user, require_admin
from dz_fastapi.api.validators import change_storage_name
from dz_fastapi.core.constants import (
    get_autopart_photo_watermark_path,
    get_max_file_size,
    get_upload_dir,
)
from dz_fastapi.core.db import get_session
from dz_fastapi.crud.autopart import crud_autopart, crud_category, crud_storage, crud_warehouse
from dz_fastapi.crud.brand import brand_crud, brand_exists
from dz_fastapi.models.autopart import (
    AutoPart,
    AutoPartTurnoverSummary,
    Category,
    Photo,
    StorageLocation,
    preprocess_oem_number,
)
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.cross import AutoPartCross
from dz_fastapi.models.inventory import StockByLocation, Warehouse
from dz_fastapi.models.nomenclature import (
    ApplicabilityNode,
    HonestSignCategory,
    autopart_applicability_association,
    autopart_honest_sign_association,
)
from dz_fastapi.models.partner import (
    PriceList,
    PriceListAutoPartAssociation,
    Provider,
    ProviderPriceListConfig,
)
from dz_fastapi.schemas.autopart import (
    ApplicabilityNodeCreate,
    ApplicabilityNodeFlatOut,
    ApplicabilityNodeOut,
    AutopartAvailabilityItem,
    AutopartAvailabilityOffer,
    AutopartAvailabilityResponse,
    AutoPartCatalogItem,
    AutoPartCatalogResponse,
    AutoPartCreate,
    AutopartDeleteCheck,
    AutoPartDetailResponse,
    AutoPartLookupItem,
    AutopartOfferRow,
    AutopartOffersResponse,
    AutopartOrderRequest,
    AutopartOwnStockRow,
    AutoPartPhotoOut,
    AutoPartResponse,
    AutopartTurnoverReportItem,
    AutopartTurnoverReportResponse,
    AutopartTurnoverSummaryOut,
    AutoPartUpdate,
    AutopartUsageRow,
    BulkUpdateResponse,
    CategoryCreate,
    CategoryResponse,
    CategoryUpdate,
    CrossCreate,
    CrossOut,
    HonestSignCategoryCreate,
    HonestSignCategoryOut,
    HonestSignCategoryUpdate,
    OwnStockByOemsRequest,
    OwnStockByOemsResponse,
    PartPhotoLookupRequest,
    PartPhotoLookupResponse,
    PartPhotoLookupRow,
    StorageLocationCreate,
    StorageLocationOut,
    StorageLocationResponse,
    StorageLocationUpdate,
    TurnoverFlagOut,
    TurnoverFlagsRequest,
    TurnoverFlagsResponse,
)
from dz_fastapi.schemas.inventory import WarehouseCreate, WarehouseOut, WarehouseUpdate
from dz_fastapi.services.autopart_delete import (
    autopart_delete_check,
    delete_autopart,
    describe_blockers,
)
from dz_fastapi.services.crosses import (
    delete_cross_relation,
    get_cross_row,
    load_bidirectional_cross_members,
    save_cross_relation,
)
from dz_fastapi.services.inventory_stock import ensure_default_warehouse
from dz_fastapi.services.lykmc import merge_offers, with_prefixed_oems
from dz_fastapi.services.ozon_auto_stock import own_price
from dz_fastapi.services.process import (
    assign_brand,
    check_start_and_finish_date,
    write_error_for_bulk,
)
from dz_fastapi.services.site_photos import fetch_site_photos, photo_quality, sort_photo_urls

logging.basicConfig(level=logging.DEBUG)
logger = logging.getLogger(__name__)

# Все эндпоинты каталога требуют авторизации: здесь закупочные цены
# поставщиков и управление кроссами.
router = APIRouter(dependencies=[Depends(get_current_user)])


def _enum_text(value) -> Optional[str]:
    if value is None:
        return None
    return str(getattr(value, "value", value))


def _effective_vat_rate(vat_rate, is_vat_payer) -> float:
    """Ставка НДС в цене поставщика, %: 0 — НДС в цене нет."""
    if not is_vat_payer:
        return 0.0
    rate = float(vat_rate) if vat_rate is not None else 0.0
    return rate if rate > 0 else 22.0


def _warehouse_to_out(warehouse: Warehouse) -> WarehouseOut:
    locations = list(getattr(warehouse, "locations", None) or [])
    locations_count = sum(1 for loc in locations if loc.system_code is None)
    return WarehouseOut(
        id=warehouse.id,
        name=warehouse.name,
        comment=warehouse.comment,
        is_active=bool(warehouse.is_active),
        locations_count=locations_count,
    )


def _storage_to_response(
    storage: StorageLocation,
    *,
    include_autoparts: bool = True,
) -> StorageLocationResponse:
    warehouse = getattr(storage, "warehouse", None)
    return StorageLocationResponse(
        id=storage.id,
        name=storage.name,
        location_type=storage.location_type,
        capacity=storage.capacity,
        warehouse_id=storage.warehouse_id,
        warehouse_name=warehouse.name if warehouse is not None else None,
        system_code=storage.system_code,
        is_system=bool(storage.system_code),
        autoparts=(list(getattr(storage, "autoparts", None) or []) if include_autoparts else []),
    )


class SitePresenceItem(BaseModel):
    brand: str = ""
    oem: str = ""


class SitePresenceRequest(BaseModel):
    items: list[SitePresenceItem] = Field(default_factory=list, max_length=500)


@router.post(
    "/autoparts/site-offers/presence",
    tags=["autopart", "offer"],
    summary="Есть ли позиции из предложений сайта в номенклатуре",
)
async def site_offers_presence(
    payload: SitePresenceRequest,
    session: AsyncSession = Depends(get_session),
):
    """Для каждой пары «бренд + артикул» с сайта: есть ли карточка у нас.

    Бренд сайта сопоставляется с нашим по имени и по синонимам. В ответе
    ``autopart_id`` (если карточка есть) и ``brand_id`` (наш бренд с таким
    именем, если он есть: им предзаполняется создание карточки).
    """
    oems = {preprocess_oem_number(item.oem) for item in payload.items if item.oem}
    names = {str(item.brand or "").strip().upper() for item in payload.items if item.brand}
    brands = {}
    if names:
        rows = (
            await session.execute(select(Brand).where(func.upper(Brand.name).in_(names)))
        ).scalars().all()
        brands = {str(row.name).strip().upper(): row for row in rows}
    parts: dict[str, list[tuple[int, int]]] = {}
    if oems:
        rows = (
            await session.execute(
                select(AutoPart.id, AutoPart.brand_id, AutoPart.oem_number).where(
                    AutoPart.oem_number.in_(oems)
                )
            )
        ).all()
        for part_id, brand_id, oem_number in rows:
            parts.setdefault(str(oem_number), []).append((int(part_id), int(brand_id)))
    family_cache: dict[int, set[int]] = {}

    async def family(brand: Brand) -> set[int]:
        if brand.id not in family_cache:
            related = await brand_crud.get_all_synonyms_bi_directional(
                brand=brand, session=session
            )
            family_cache[brand.id] = {int(brand.id)} | {int(item.id) for item in related}
        return family_cache[brand.id]

    results = []
    for item in payload.items:
        oem = preprocess_oem_number(item.oem) if item.oem else ""
        brand = brands.get(str(item.brand or "").strip().upper())
        found = None
        if oem and brand is not None:
            allowed = await family(brand)
            for part_id, part_brand_id in parts.get(oem, []):
                if part_brand_id in allowed:
                    found = part_id
                    break
        results.append(
            {
                "brand": item.brand,
                "oem": item.oem,
                "autopart_id": found,
                "brand_id": int(brand.id) if brand is not None else None,
            }
        )
    return {"results": results}


@router.post(
    "/autoparts/",
    tags=["autopart"],
    status_code=status.HTTP_201_CREATED,
    summary="Создание автозапчасти",
    response_model=AutoPartResponse,
)
async def create_autopart_endpoint(
    autopart: AutoPartCreate, session: AsyncSession = Depends(get_session)
):
    brand_db = await brand_exists(autopart.brand_id, session)
    autopart = await crud_autopart.create_autopart(autopart, brand_db, session)
    return await crud_autopart.get_autopart_by_id(session=session, autopart_id=autopart.id)


@router.get(
    "/autoparts/offers/",
    tags=["autopart", "offer"],
    summary="Предложения из прайс-листов по OEM",
    response_model=AutopartOffersResponse,
)
async def get_autopart_offers(
    oem: str = Query(..., description="OEM номер запчасти"),
    partial: bool = Query(False, description="Искать по части OEM номера"),
    session: AsyncSession = Depends(get_session),
):
    normalized_oem = preprocess_oem_number(oem)
    if not normalized_oem:
        return AutopartOffersResponse(
            oem_number=normalized_oem,
            offers=[],
            historical_offers=[],
        )
    startswith_pattern = f"{normalized_oem}%"
    contains_pattern = f"%{normalized_oem}%"
    oem_filter = (
        AutoPart.oem_number.ilike(contains_pattern)
        if partial
        else AutoPart.oem_number.in_(with_prefixed_oems([normalized_oem]))
    )
    oem_rank = case(
        (AutoPart.oem_number == normalized_oem, 0),
        (AutoPart.oem_number.ilike(startswith_pattern), 1),
        else_=2,
    )

    partition_key = func.coalesce(PriceList.provider_config_id, PriceList.provider_id).label(
        "partition_key"
    )
    latest_pricelist_rank = (
        func.row_number()
        .over(
            partition_by=partition_key,
            order_by=(PriceList.date.desc(), PriceList.id.desc()),
        )
        .label("latest_rn")
    )

    latest_pricelists = (
        select(
            PriceList.id.label("pricelist_id"),
            partition_key,
            PriceList.date.label("pricelist_date"),
            latest_pricelist_rank,
        )
        .select_from(PriceList)
        .where(PriceList.is_active.is_(True))
        .subquery()
    )

    current_stmt = (
        select(
            AutoPart.id.label("autopart_id"),
            AutoPart.oem_number.label("oem_number"),
            AutoPart.name.label("autopart_name"),
            Brand.name.label("brand_name"),
            Provider.id.label("provider_id"),
            Provider.name.label("provider_name"),
            Provider.is_own_price.label("is_own_price"),
            Provider.vat_rate.label("provider_vat_rate"),
            Provider.is_vat_payer.label("provider_is_vat_payer"),
            Provider.type_prices.label("provider_type_prices"),
            Provider.default_delivery_method.label("provider_delivery_method"),
            ProviderPriceListConfig.id.label("provider_config_id"),
            ProviderPriceListConfig.name_price.label("provider_config_name"),
            PriceListAutoPartAssociation.price.label("price"),
            PriceListAutoPartAssociation.quantity.label("quantity"),
            case(
                (
                    or_(
                        Provider.is_own_price.is_(True),
                        ProviderPriceListConfig.multiplicity_col.is_(None),
                    ),
                    AutoPart.multiplicity,
                ),
                else_=PriceListAutoPartAssociation.multiplicity,
            ).label("multiplicity"),
            ProviderPriceListConfig.min_delivery_day.label("min_delivery_day"),
            ProviderPriceListConfig.max_delivery_day.label("max_delivery_day"),
            PriceList.id.label("pricelist_id"),
            PriceList.date.label("pricelist_date"),
            latest_pricelists.c.partition_key.label("partition_key"),
        )
        .select_from(latest_pricelists)
        .join(PriceList, PriceList.id == latest_pricelists.c.pricelist_id)
        .join(
            PriceListAutoPartAssociation,
            PriceListAutoPartAssociation.pricelist_id == PriceList.id,
        )
        .join(
            AutoPart,
            AutoPart.id == PriceListAutoPartAssociation.autopart_id,
        )
        .join(Brand, Brand.id == AutoPart.brand_id)
        .join(Provider, Provider.id == PriceList.provider_id)
        .outerjoin(
            ProviderPriceListConfig,
            ProviderPriceListConfig.id == PriceList.provider_config_id,
        )
        .where(latest_pricelists.c.latest_rn == 1)
        .where(oem_filter)
        .order_by(
            oem_rank,
            AutoPart.oem_number.asc(),
            Provider.name.asc(),
            ProviderPriceListConfig.name_price.asc().nullslast(),
            PriceListAutoPartAssociation.price.asc(),
        )
    )
    current_rows = (await session.execute(current_stmt)).mappings().all()
    current_offer_keys = {
        (row["partition_key"], row["oem_number"])
        for row in current_rows
        if row.get("partition_key") is not None
    }

    history_rank = (
        func.row_number()
        .over(
            partition_by=(
                PriceListAutoPartAssociation.autopart_id,
                func.coalesce(PriceList.provider_config_id, PriceList.provider_id),
            ),
            order_by=(PriceList.date.desc(), PriceList.id.desc()),
        )
        .label("history_rn")
    )

    historical_subq = (
        select(
            AutoPart.id.label("autopart_id"),
            AutoPart.oem_number.label("oem_number"),
            AutoPart.name.label("autopart_name"),
            Brand.name.label("brand_name"),
            Provider.id.label("provider_id"),
            Provider.name.label("provider_name"),
            Provider.is_own_price.label("is_own_price"),
            Provider.vat_rate.label("provider_vat_rate"),
            Provider.is_vat_payer.label("provider_is_vat_payer"),
            Provider.type_prices.label("provider_type_prices"),
            Provider.default_delivery_method.label("provider_delivery_method"),
            ProviderPriceListConfig.id.label("provider_config_id"),
            ProviderPriceListConfig.name_price.label("provider_config_name"),
            PriceListAutoPartAssociation.price.label("price"),
            PriceListAutoPartAssociation.quantity.label("quantity"),
            case(
                (
                    or_(
                        Provider.is_own_price.is_(True),
                        ProviderPriceListConfig.multiplicity_col.is_(None),
                    ),
                    AutoPart.multiplicity,
                ),
                else_=PriceListAutoPartAssociation.multiplicity,
            ).label("multiplicity"),
            ProviderPriceListConfig.min_delivery_day.label("min_delivery_day"),
            ProviderPriceListConfig.max_delivery_day.label("max_delivery_day"),
            PriceList.id.label("pricelist_id"),
            PriceList.date.label("pricelist_date"),
            func.coalesce(PriceList.provider_config_id, PriceList.provider_id).label(
                "partition_key"
            ),
            history_rank,
        )
        .select_from(PriceListAutoPartAssociation)
        .join(
            PriceList,
            PriceList.id == PriceListAutoPartAssociation.pricelist_id,
        )
        .join(
            AutoPart,
            AutoPart.id == PriceListAutoPartAssociation.autopart_id,
        )
        .join(Brand, Brand.id == AutoPart.brand_id)
        .join(Provider, Provider.id == PriceList.provider_id)
        .outerjoin(
            ProviderPriceListConfig,
            ProviderPriceListConfig.id == PriceList.provider_config_id,
        )
        .where(PriceList.is_active.is_(True))
        .where(oem_filter)
        .subquery()
    )

    history_stmt = (
        select(historical_subq)
        .where(historical_subq.c.history_rn == 1)
        .order_by(
            case(
                (historical_subq.c.oem_number == normalized_oem, 0),
                (
                    historical_subq.c.oem_number.ilike(startswith_pattern),
                    1,
                ),
                else_=2,
            ),
            historical_subq.c.oem_number.asc(),
            historical_subq.c.provider_name.asc(),
            historical_subq.c.provider_config_name.asc().nullslast(),
            historical_subq.c.pricelist_date.desc(),
            historical_subq.c.price.asc(),
        )
    )
    historical_rows = (await session.execute(history_stmt)).mappings().all()

    offers = []
    for row in current_rows:
        price_value = row.get("price")
        offers.append(
            AutopartOfferRow(
                autopart_id=row["autopart_id"],
                oem_number=row["oem_number"],
                brand_name=row.get("brand_name"),
                name=row.get("autopart_name"),
                provider_id=row["provider_id"],
                provider_name=row["provider_name"],
                provider_config_id=row.get("provider_config_id"),
                provider_config_name=row.get("provider_config_name"),
                price=float(price_value) if price_value is not None else 0.0,
                quantity=row.get("quantity") or 0,
                multiplicity=max(int(row.get("multiplicity") or 1), 1),
                min_delivery_day=row.get("min_delivery_day"),
                max_delivery_day=row.get("max_delivery_day"),
                pricelist_id=row["pricelist_id"],
                pricelist_date=row.get("pricelist_date"),
                is_own_price=bool(row.get("is_own_price")),
                provider_vat_rate=_effective_vat_rate(
                    row.get("provider_vat_rate"),
                    row.get("provider_is_vat_payer")
                    or _enum_text(row.get("provider_type_prices")) == "Wholesale",
                ),
                provider_type_prices=_enum_text(row.get("provider_type_prices")),
                provider_delivery_method=_enum_text(
                    row.get("provider_delivery_method")
                ),
            )
        )

    historical_offers = []
    for row in historical_rows:
        if (
            row.get("partition_key"),
            row.get("oem_number"),
        ) in current_offer_keys:
            continue
        price_value = row.get("price")
        historical_offers.append(
            AutopartOfferRow(
                autopart_id=row["autopart_id"],
                oem_number=row["oem_number"],
                brand_name=row.get("brand_name"),
                name=row.get("autopart_name"),
                provider_id=row["provider_id"],
                provider_name=row["provider_name"],
                provider_config_id=row.get("provider_config_id"),
                provider_config_name=row.get("provider_config_name"),
                price=float(price_value) if price_value is not None else 0.0,
                quantity=row.get("quantity") or 0,
                multiplicity=max(int(row.get("multiplicity") or 1), 1),
                min_delivery_day=row.get("min_delivery_day"),
                max_delivery_day=row.get("max_delivery_day"),
                pricelist_id=row["pricelist_id"],
                pricelist_date=row.get("pricelist_date"),
                is_own_price=bool(row.get("is_own_price")),
                provider_vat_rate=_effective_vat_rate(
                    row.get("provider_vat_rate"),
                    row.get("provider_is_vat_payer")
                    or _enum_text(row.get("provider_type_prices")) == "Wholesale",
                ),
                provider_type_prices=_enum_text(row.get("provider_type_prices")),
                provider_delivery_method=_enum_text(
                    row.get("provider_delivery_method")
                ),
            )
        )

    offers = merge_offers(offers)
    historical_offers = merge_offers(historical_offers)

    # ── Check nomenclature ──────────────────────────────────────────────────
    in_nomenclature = False
    nomenclature_autopart_id = None
    nomenclature_brand_name = None
    nomenclature_name = None

    if not partial:
        nom_stmt = (
            select(AutoPart, Brand.name.label("brand_name"))
            .join(Brand, Brand.id == AutoPart.brand_id)
            .where(AutoPart.oem_number == normalized_oem)
            .limit(1)
        )
        nom_result = (await session.execute(nom_stmt)).mappings().first()
        if nom_result:
            in_nomenclature = True
            nomenclature_autopart_id = nom_result["AutoPart"].id
            nomenclature_brand_name = nom_result["brand_name"]
            nomenclature_name = nom_result["AutoPart"].name

    our_stock_rows: list[AutopartOwnStockRow] = []
    if normalized_oem:
        exact_autopart_rows = (
            (
                await session.execute(
                    select(AutoPart.id).where(AutoPart.oem_number == normalized_oem)
                )
            )
            .scalars()
            .all()
        )
        exact_ids = set(int(row_id) for row_id in exact_autopart_rows)
        stock_autopart_ids = set(exact_ids)
        # Собираем кроссы искомой позиции в ЛЮБОМ направлении и независимо
        # от is_bidirectional: как случай «искомый номер — это кросс-сторона»
        # (cross_oem_number совпал), так и «искомая позиция — источник кросса»
        # (source_autopart_id/cross_autopart_id указывают на неё). Иначе
        # односторонние кроссы нашего прайса не попадали бы в наличие.
        cross_conditions = [AutoPartCross.cross_oem_number == normalized_oem]
        if exact_ids:
            exact_id_list = list(exact_ids)
            cross_conditions.append(AutoPartCross.source_autopart_id.in_(exact_id_list))
            cross_conditions.append(AutoPartCross.cross_autopart_id.in_(exact_id_list))
        cross_seed_rows = (
            await session.execute(
                select(
                    AutoPartCross.source_autopart_id,
                    AutoPartCross.cross_autopart_id,
                ).where(or_(*cross_conditions))
            )
        ).all()
        for source_id, cross_autopart_id in cross_seed_rows:
            if source_id is not None:
                stock_autopart_ids.add(int(source_id))
            if cross_autopart_id is not None:
                stock_autopart_ids.add(int(cross_autopart_id))

        if stock_autopart_ids:
            cross_items = await load_bidirectional_cross_members(
                session,
                seed_autopart_ids=stock_autopart_ids,
            )
            stock_autopart_ids.update(int(item.autopart_id) for item in cross_items)

        if stock_autopart_ids:
            own_partition_key = func.coalesce(
                PriceList.provider_config_id, PriceList.provider_id
            ).label("own_partition_key")
            latest_own_pricelists = (
                select(
                    PriceList.id.label("pricelist_id"),
                    func.row_number()
                    .over(
                        partition_by=own_partition_key,
                        order_by=(PriceList.date.desc(), PriceList.id.desc()),
                    )
                    .label("latest_rn"),
                )
                .select_from(PriceList)
                .join(Provider, Provider.id == PriceList.provider_id)
                .where(
                    PriceList.is_active.is_(True),
                    Provider.is_own_price.is_(True),
                )
                .subquery()
            )

            own_stock_stmt = (
                select(
                    AutoPart.id.label("autopart_id"),
                    AutoPart.oem_number.label("oem_number"),
                    AutoPart.name.label("autopart_name"),
                    Brand.name.label("brand_name"),
                    PriceListAutoPartAssociation.price.label("price"),
                    PriceListAutoPartAssociation.quantity.label("quantity"),
                    PriceList.id.label("pricelist_id"),
                    PriceList.date.label("pricelist_date"),
                )
                .select_from(latest_own_pricelists)
                .join(
                    PriceList,
                    PriceList.id == latest_own_pricelists.c.pricelist_id,
                )
                .join(Provider, Provider.id == PriceList.provider_id)
                .join(
                    PriceListAutoPartAssociation,
                    PriceListAutoPartAssociation.pricelist_id == PriceList.id,
                )
                .join(
                    AutoPart,
                    AutoPart.id == PriceListAutoPartAssociation.autopart_id,
                )
                .join(Brand, Brand.id == AutoPart.brand_id)
                .where(latest_own_pricelists.c.latest_rn == 1)
                .where(Provider.is_own_price.is_(True))
                .where(AutoPart.id.in_(stock_autopart_ids))
                .order_by(
                    case(
                        (AutoPart.oem_number == normalized_oem, 0),
                        (
                            or_(
                                AutoPart.id.in_([int(row_id) for row_id in exact_autopart_rows]),
                                AutoPart.oem_number == normalized_oem,
                            ),
                            1,
                        ),
                        else_=2,
                    ),
                    Brand.name.asc(),
                    AutoPart.oem_number.asc(),
                    PriceListAutoPartAssociation.quantity.desc(),
                    PriceListAutoPartAssociation.price.asc(),
                )
            )
            for row in (await session.execute(own_stock_stmt)).mappings().all():
                price_value = row.get("price")
                our_stock_rows.append(
                    AutopartOwnStockRow(
                        autopart_id=row["autopart_id"],
                        oem_number=row["oem_number"],
                        brand_name=row.get("brand_name"),
                        name=row.get("autopart_name"),
                        price=(float(price_value) if price_value is not None else 0.0),
                        quantity=int(row.get("quantity") or 0),
                        pricelist_id=row["pricelist_id"],
                        pricelist_date=row.get("pricelist_date"),
                        is_requested_oem=row["oem_number"] == normalized_oem,
                    )
                )

    return AutopartOffersResponse(
        oem_number=normalized_oem,
        offers=offers,
        historical_offers=historical_offers,
        our_stock_rows=our_stock_rows,
        in_nomenclature=in_nomenclature,
        nomenclature_autopart_id=nomenclature_autopart_id,
        nomenclature_brand_name=nomenclature_brand_name,
        nomenclature_name=nomenclature_name,
    )


@router.post(
    "/autoparts/turnover-flags/",
    tags=["autopart", "catalog"],
    summary="Флаги «топ» и «рыночная возможность» по списку позиций",
    response_model=TurnoverFlagsResponse,
)
async def get_turnover_flags(
    payload: TurnoverFlagsRequest,
    session: AsyncSession = Depends(get_session),
):
    """Чтобы значок в таблицах был виден сразу, а не после наведения."""
    ids = sorted({i for i in payload.ids if i})
    if not ids:
        return TurnoverFlagsResponse(flags=[])
    rows = await session.execute(
        select(
            AutoPartTurnoverSummary.autopart_id,
            AutoPartTurnoverSummary.is_top,
            AutoPartTurnoverSummary.is_market_opportunity,
        ).where(
            AutoPartTurnoverSummary.autopart_id.in_(ids),
            or_(
                AutoPartTurnoverSummary.is_top.is_(True),
                AutoPartTurnoverSummary.is_market_opportunity.is_(True),
            ),
        )
    )
    return TurnoverFlagsResponse(
        flags=[
            TurnoverFlagOut(
                autopart_id=aid,
                is_top=bool(top),
                is_market_opportunity=bool(market),
            )
            for aid, top, market in rows.all()
        ]
    )


@router.post(
    "/autoparts/photos/lookup/",
    tags=["autopart"],
    summary="Фото и названия номенклатуры по списку (бренд, артикул)",
    response_model=PartPhotoLookupResponse,
)
async def lookup_autopart_photos(
    payload: PartPhotoLookupRequest,
    session: AsyncSession = Depends(get_session),
):
    """Для ярлычков «фото детали»: по парам бренд+артикул отдаёт название
    и фотографии из каталога. Бренд необязателен — без него берём
    совпадения по артикулу, где есть фото."""
    keys: dict[str, set[str]] = {}
    for item in payload.items:
        oem = preprocess_oem_number(item.oem or "")
        if oem:
            keys.setdefault(oem, set()).add((item.brand or "").strip().lower())
    if not keys:
        return PartPhotoLookupResponse(rows=[])
    stmt = (
        select(AutoPart)
        .options(selectinload(AutoPart.photos))
        .options(selectinload(AutoPart.brand))
        .where(AutoPart.oem_number.in_(list(keys)))
    )
    found = (await session.execute(stmt)).scalars().all()
    rows = []
    for ap in found:
        brand_name = ap.brand.name if ap.brand else None
        wanted = keys.get(ap.oem_number, set())
        brand_key = (brand_name or "").strip().lower()
        if "" not in wanted and brand_key not in wanted:
            continue
        rows.append(
            PartPhotoLookupRow(
                brand=brand_name,
                oem=ap.oem_number,
                autopart_id=ap.id,
                name=ap.name,
                photos=sort_photo_urls([p.url for p in (ap.photos or []) if p.url]),
            )
        )
    if payload.site:
        rows = await _add_site_photos(payload, rows)
    return PartPhotoLookupResponse(rows=rows)


SITE_PHOTO_LOOKUPS_PER_REQUEST = 30


async def _add_site_photos(
    payload: PartPhotoLookupRequest, rows: list[PartPhotoLookupRow]
) -> list[PartPhotoLookupRow]:
    """Дополняет отсутствующие и старые миниатюры лучшим фото Parts-Soft."""
    with_good_photos = {
        (row.brand or "").strip().lower() + "|" + row.oem
        for row in rows
        if any(photo_quality(url) > 1 for url in row.photos)
    }
    wanted: list[tuple[str, str]] = []
    for item in payload.items:
        brand = (item.brand or "").strip()
        oem = preprocess_oem_number(item.oem or "")
        if brand and oem and f"{brand.lower()}|{oem}" not in with_good_photos:
            if (brand, oem) not in wanted:
                wanted.append((brand, oem))
    found = await fetch_site_photos(wanted[:SITE_PHOTO_LOOKUPS_PER_REQUEST])
    by_key = {(r.brand or "").strip().lower() + "|" + r.oem: r for r in rows}
    for brand, oem in wanted:
        url = found.get((brand.lower(), oem))
        if not url:
            continue
        row = by_key.get(f"{brand.lower()}|{oem}")
        if row is None:
            row = PartPhotoLookupRow(brand=brand, oem=oem)
            rows.append(row)
        row.photos = sort_photo_urls([*row.photos, url])
    return rows


@router.post(
    "/autoparts/own-stock/by-oems/",
    tags=["autopart", "offer"],
    summary="Наличие в нашем прайсе по списку OEM (для сайтовых кроссов)",
    response_model=OwnStockByOemsResponse,
)
async def get_own_stock_by_oems(
    payload: OwnStockByOemsRequest,
    session: AsyncSession = Depends(get_session),
):
    """Возвращает позиции нашего прайса (is_own_price) по точному совпадению
    OEM-номеров. Используется, чтобы подмешать в «Наше наличие» кроссы,
    найденные на сайте (их нет в нашей таблице кроссов), с пометкой
    «кросс не проверен»."""
    normalized_oems = {
        preprocess_oem_number(value)
        for value in (payload.oems or [])
        if value and preprocess_oem_number(value)
    }
    if not normalized_oems:
        return OwnStockByOemsResponse(rows=[])

    own_partition_key = func.coalesce(PriceList.provider_config_id, PriceList.provider_id).label(
        "own_partition_key"
    )
    latest_own_pricelists = (
        select(
            PriceList.id.label("pricelist_id"),
            func.row_number()
            .over(
                partition_by=own_partition_key,
                order_by=(PriceList.date.desc(), PriceList.id.desc()),
            )
            .label("latest_rn"),
        )
        .select_from(PriceList)
        .join(Provider, Provider.id == PriceList.provider_id)
        .where(
            PriceList.is_active.is_(True),
            Provider.is_own_price.is_(True),
        )
        .subquery()
    )
    stock_stmt = (
        select(
            AutoPart.id.label("autopart_id"),
            AutoPart.oem_number.label("oem_number"),
            AutoPart.name.label("autopart_name"),
            Brand.name.label("brand_name"),
            PriceListAutoPartAssociation.price.label("price"),
            PriceListAutoPartAssociation.quantity.label("quantity"),
            PriceList.id.label("pricelist_id"),
            PriceList.date.label("pricelist_date"),
        )
        .select_from(latest_own_pricelists)
        .join(
            PriceList,
            PriceList.id == latest_own_pricelists.c.pricelist_id,
        )
        .join(Provider, Provider.id == PriceList.provider_id)
        .join(
            PriceListAutoPartAssociation,
            PriceListAutoPartAssociation.pricelist_id == PriceList.id,
        )
        .join(
            AutoPart,
            AutoPart.id == PriceListAutoPartAssociation.autopart_id,
        )
        .join(Brand, Brand.id == AutoPart.brand_id)
        .where(latest_own_pricelists.c.latest_rn == 1)
        .where(Provider.is_own_price.is_(True))
        .where(AutoPart.oem_number.in_(normalized_oems))
        .order_by(
            Brand.name.asc(),
            AutoPart.oem_number.asc(),
            PriceListAutoPartAssociation.quantity.desc(),
            PriceListAutoPartAssociation.price.asc(),
        )
    )
    rows: list[AutopartOwnStockRow] = []
    for row in (await session.execute(stock_stmt)).mappings().all():
        price_value = row.get("price")
        rows.append(
            AutopartOwnStockRow(
                autopart_id=row["autopart_id"],
                oem_number=row["oem_number"],
                brand_name=row.get("brand_name"),
                name=row.get("autopart_name"),
                price=float(price_value) if price_value is not None else 0.0,
                quantity=int(row.get("quantity") or 0),
                pricelist_id=row["pricelist_id"],
                pricelist_date=row.get("pricelist_date"),
                is_requested_oem=False,
                unverified_cross=True,
            )
        )
    return OwnStockByOemsResponse(rows=rows)


@router.get(
    "/autoparts/lookup/",
    tags=["autopart"],
    summary="Поиск автозапчастей по OEM",
    response_model=list[AutoPartLookupItem],
)
async def lookup_autoparts_by_oem(
    oem: str = Query(..., description="OEM номер запчасти"),
    limit: conint(ge=1, le=100) = 50,
    session: AsyncSession = Depends(get_session),
):
    normalized_oem = preprocess_oem_number(oem)
    stmt = (
        select(
            AutoPart.id.label("id"),
            AutoPart.oem_number.label("oem_number"),
            Brand.id.label("brand_id"),
            Brand.name.label("brand"),
            AutoPart.name.label("name"),
        )
        .select_from(AutoPart)
        .join(Brand, Brand.id == AutoPart.brand_id)
        .where(AutoPart.oem_number == normalized_oem)
        .order_by(Brand.name.asc(), AutoPart.name.asc().nullslast())
        .limit(limit)
    )
    result = await session.execute(stmt)
    rows = result.mappings().all()
    return [AutoPartLookupItem(**row) for row in rows]


@router.get(
    "/autoparts/search/",
    tags=["autopart"],
    summary="Поиск автозапчастей по артикулу",
    response_model=list[AutoPartLookupItem],
)
async def search_autoparts_by_oem(
    q: str = Query(..., min_length=1, description="Часть артикула OEM"),
    limit: conint(ge=1, le=100) = 50,
    session: AsyncSession = Depends(get_session),
):
    normalized_oem = preprocess_oem_number(q)
    if not normalized_oem:
        return []

    startswith_pattern = f"{normalized_oem}%"
    contains_pattern = f"%{normalized_oem}%"
    stmt = (
        select(
            AutoPart.id.label("id"),
            AutoPart.oem_number.label("oem_number"),
            Brand.id.label("brand_id"),
            Brand.name.label("brand"),
            AutoPart.name.label("name"),
        )
        .select_from(AutoPart)
        .join(Brand, Brand.id == AutoPart.brand_id)
        .where(AutoPart.oem_number.ilike(contains_pattern))
        .order_by(
            case(
                (AutoPart.oem_number == normalized_oem, 0),
                (AutoPart.oem_number.ilike(startswith_pattern), 1),
                else_=2,
            ),
            AutoPart.oem_number.asc(),
            Brand.name.asc(),
            AutoPart.id.asc(),
        )
        .limit(limit)
    )
    result = await session.execute(stmt)
    rows = result.mappings().all()
    return [AutoPartLookupItem(**row) for row in rows]


@router.get(
    "/autoparts/{autopart_id:int}/",
    tags=["autopart"],
    summary="Получение автозапчасти по ID",
    response_model=AutoPartResponse,
)
async def get_autopart_endpoint(autopart_id: int, session: AsyncSession = Depends(get_session)):
    autopart = await crud_autopart.get_autopart_by_id(autopart_id=autopart_id, session=session)
    if not autopart:
        raise HTTPException(status_code=404, detail="Autopart not found")
    return autopart


@router.get(
    "/autoparts/",
    tags=["autopart"],
    summary="Получение всех автозапчастей",
    response_model=List[AutoPartResponse],
)
async def get_all_autoparts(
    skip: int = 0,
    limit: int = 100,
    oem: Optional[str] = Query(None, description="OEM код запчасти"),
    brand: Optional[str] = Query(None, description="Имя бренда"),
    session: AsyncSession = Depends(get_session),
):
    return await crud_autopart.get_filtered(
        session=session, oem=oem, brand=brand, skip=skip, limit=limit
    )


@router.patch(
    "/autoparts/bulk/",
    tags=["autoparts"],
    summary="Массовая обновления автозапчастей",
    response_model=BulkUpdateResponse,
    status_code=status.HTTP_200_OK,
)
async def bulk_update_autoparts(
    oem_number_col: int = Form(...),
    start_row: int = Form(...),
    file: UploadFile = File(...),
    brand_col: Optional[int] = Form(None),
    multiplicity_col: Optional[int] = Form(None),
    barcode_col: Optional[int] = Form(None),
    storage_locations_col: Optional[int] = Form(None),
    categories_col: Optional[int] = Form(None),
    min_balance_user_col: Optional[int] = Form(None),
    session: AsyncSession = Depends(get_session),
):
    """
    Обновляет автозапчасти в пакетном режиме по данным из Excel-файла.
    Ожидается, что Excel-файл содержит как минимум следующие столбцы:
      - oem_number
      - brand
      - new_storage_location
    """
    try:
        logger.debug(
            f"brand_col = {brand_col}|"
            f" storage_locations_col = {storage_locations_col}|"
            f" oem_number_col = {oem_number_col}"
        )
        file_content = await file.read()
        file_extension = file.filename.split(".")[-1].lower()
        columns = {
            "brand": brand_col,
            "oem_number": oem_number_col,
            "multiplicity": multiplicity_col,
            "barcode": barcode_col,
            "storage_locations": storage_locations_col,
            "categories": categories_col,
            "min_balance_user": min_balance_user_col,
        }
        temp_columns = []
        for name, user_col in columns.items():
            if user_col is None:
                continue
            if user_col < 1:
                raise HTTPException(
                    status_code=400,
                    detail=f"Invalid number column for {name}, got {user_col}",
                )
            zero_based_col = user_col - 1
            temp_columns.append((name, zero_based_col))

        temp_columns.sort(key=lambda x: x[1])

        usecols_list = [col_index for _, col_index in temp_columns]
        col_names = [col_name for col_name, _ in temp_columns]
        try:
            if file_extension == "zip":
                with zipfile.ZipFile(io.BytesIO(file_content)) as zip:
                    zip_list = zip.namelist()
                    if not zip_list:
                        raise HTTPException(status_code=400, detail="Zip archive is empty")

                    file_in_zip = zip_list[0]
                    with zip.open(file_in_zip) as inner_file:
                        file_content = inner_file.read()
                        file_extension = file_in_zip.split(".")[-1].lower()

            if file_extension == "rar":
                with rarfile.RarFile(io.BytesIO(file_content)) as rar:
                    rar_list = rar.namelist()
                    if not rar_list:
                        raise HTTPException(status_code=400, detail="Rar archive is empty")
                    file_in_rar = rar_list[0]
                    with rar.open(file_in_rar) as inner_file:
                        file_content = inner_file.read()
                        file_extension = file_in_rar.split(".")[-1].lower()

            if file_extension in ["xls", "xlsx"]:
                df = pd.read_excel(
                    io.BytesIO(file_content),
                    header=start_row - 1,
                    usecols=usecols_list,
                )
            elif file_extension == "csv":
                df = pd.read_csv(
                    io.StringIO(file_content.decode("utf-8")),
                    header=start_row - 1,
                    sep=None,
                    engine="python",
                    usecols=usecols_list,
                )
            else:
                raise HTTPException(status_code=400, detail="Unsupported file type")
            df.columns = col_names
            logger.debug(f"DataFrame:\n{df.head()}")
        except Exception as e:
            raise HTTPException(status_code=400, detail=f"Invalid format file:{e}")

        updated_ids = []
        not_found = []
        records = df.to_dict(orient="records")
        # Освобождаем DataFrame сразу после конвертации: pandas/NumPy
        # не возвращает C-память ОС автоматически, поэтому явный del
        # и gc.collect() снижают накопление RSS при повторных загрузках.
        del df
        import gc

        gc.collect()
        for record in records:
            try:
                oem_number = preprocess_oem_number(str(record["oem_number"]))
                if brand_col is None:
                    brand_name = assign_brand(oem_original=oem_number)[0]
                else:
                    brand_name = record["brand"]
                    logger.debug(f"Extracted brand from file: {brand_name}")
            except Exception as e:
                write_error_for_bulk(
                    problem_items=record,
                    not_found=not_found,
                    error=str(e),
                    error_message="Cannot extract oem/brand",
                )
                continue
            brand_obj = await brand_crud.get_brand_by_name_or_none(
                brand_name=brand_name, session=session
            )
            logger.debug(f"Name brand = {brand_obj.name if brand_obj else None}")
            if not oem_number or not brand_obj:
                write_error_for_bulk(
                    problem_items=record,
                    not_found=not_found,
                    error_message="Missing OEM number or brand not found",
                )
                continue

            autopart = await crud_autopart.get_autopart_by_oem_brand_or_none(
                oem_number=oem_number, brand_id=brand_obj.id, session=session
            )
            if not autopart:
                logger.debug(f"Autoparts not found {oem_number}, {brand_obj.name}")
                write_error_for_bulk(
                    problem_items=record,
                    not_found=not_found,
                    error_message="AutoPart not found",
                )
                continue
            logger.debug(f"Autoparts found = {autopart.name} {autopart.oem_number}")
            update_fields = {}
            relationship_updated = False
            if multiplicity_col is not None:
                multiplicity = record.get("multiplicity")
                if multiplicity not in (None, "", "null"):
                    update_fields["multiplicity"] = multiplicity
            if barcode_col is not None:
                barcode = record.get("barcode")
                if barcode not in (None, "", "null"):
                    update_fields["barcode"] = barcode
            if storage_locations_col is not None:
                storage_locations = record.get("storage_locations")
                if storage_locations not in (None, "", "null"):
                    storage_obj = await crud_storage.get_storage_location_id_by_name(
                        storage_location_name=storage_locations,
                        session=session,
                    )
                    logger.debug(
                        f"Storage location = " f"{storage_obj.name if storage_obj else None}"
                    )
                    if storage_obj is None:
                        write_error_for_bulk(
                            problem_items=record,
                            not_found=not_found,
                            error_message="Storage location not found",
                            error=str(storage_locations),
                        )
                    else:
                        if storage_obj not in autopart.storage_locations:
                            autopart.storage_locations.append(storage_obj)
                            relationship_updated = True
            if categories_col is not None:
                categories = record.get("categories")
                if categories not in (None, "", "null"):
                    category_obj = await crud_category.get_category_id_by_name(
                        category_name=categories, session=session
                    )
                    if category_obj is None:
                        write_error_for_bulk(
                            problem_items=record,
                            not_found=not_found,
                            error_message="Categories not found",
                            error=str(categories),
                        )
                    else:
                        if category_obj not in autopart.categories:
                            autopart.categories.append(category_obj)
                            relationship_updated = True

            if update_fields or relationship_updated:
                logger.debug(f"update_fields = {update_fields}")
                for field, value in update_fields.items():
                    setattr(autopart, field, value)
                updated_ids.append(autopart.id)
            else:
                logger.debug("update_fields not found")
                not_found.append(
                    {
                        "record": {
                            "oem_number": oem_number,
                            "brand": brand_name,
                        },
                        "error": "No update fields provided",
                    }
                )
        try:
            logger.debug("Try commit")
            await session.commit()
            logger.debug("Try successfull")
        except Exception as e:
            logger.exception("Error during bulk update")
            await session.rollback()
            raise HTTPException(status_code=500, detail=f"Error during bulk update: {e}")
        return BulkUpdateResponse(updated_count=len(updated_ids), not_found_parts=not_found)
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Unexpected error in bulk update")
        raise HTTPException(status_code=500, detail=f"Unexpected error: {e}")


@router.patch(
    "/autoparts/{autopart_id:int}/",
    tags=["autopart"],
    summary="Обновление автозапчасти",
    response_model=AutoPartResponse,
)
async def update_autopart(
    autopart_id: int,
    autopart: AutoPartUpdate = Body(...),
    session: AsyncSession = Depends(get_session),
):
    autopart_db = await crud_autopart.get_autopart_by_id(autopart_id=autopart_id, session=session)
    update_data = autopart.model_dump(exclude_unset=True)
    if autopart_db is None:
        raise HTTPException(status_code=404, detail="AutoPart not found")
    if "brand_id" not in update_data or update_data["brand_id"] is None:
        update_data["brand_id"] = autopart_db.brand_id
    else:
        await brand_exists(update_data["brand_id"], session)
    if "name" not in update_data or update_data["name"] is None:
        update_data["name"] = autopart_db.name

    if "oem_number" not in update_data or update_data["oem_number"] is None:
        update_data["oem_number"] = autopart_db.oem_number
    updated_autopart = await crud_autopart.update(
        db_obj=autopart_db, obj_in=autopart, session=session
    )
    return updated_autopart


@router.post(
    "/categories/",
    tags=["category"],
    summary="Создание категории",
    response_model=CategoryResponse,
    status_code=status.HTTP_201_CREATED,
)
async def create_category(
    category_in: CategoryCreate, session: AsyncSession = Depends(get_session)
):
    try:
        result = await session.execute(select(Category).where(Category.name == category_in.name))
        existing_category = result.scalar_one_or_none()

        if existing_category:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=(f"Category with name {category_in.name} already exists."),
            )
        new_category = Category(**category_in.model_dump())
        session.add(new_category)
        await session.commit()
        await session.refresh(new_category)
        result = await session.execute(
            select(Category)
            .options(selectinload(Category.children))
            .where(Category.id == new_category.id)
        )
        category = result.scalar_one()
        return category
    except SQLAlchemyError as error:
        await session.rollback()
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="An error occurred while creating the category.",
        ) from error


@router.get(
    "/categories/",
    tags=["category"],
    summary="Получение всех категорий",
    response_model=list[CategoryResponse],
)
async def get_categories(
    skip: conint(ge=0) = 0,
    limit: conint(ge=1) = 100,
    session: AsyncSession = Depends(get_session),
):
    categories = await crud_category.get_multi(session, skip=skip, limit=limit)
    return categories


@router.get(
    "/categories/{category_id}/",
    tags=["category"],
    summary="Получение категории по ID",
    response_model=CategoryResponse,
)
async def get_category(category_id: int, session: AsyncSession = Depends(get_session)):
    category = await crud_category.get_category_by_id(category_id=category_id, session=session)
    if not category:
        raise HTTPException(status_code=404, detail="Category not found")
    return category


@router.patch(
    "/categories/{category_id}/",
    tags=["category"],
    summary="Обновление категории",
    response_model=CategoryResponse,
)
async def update_category(
    category_id: int,
    category_in: CategoryUpdate,
    session: AsyncSession = Depends(get_session),
):
    category_old = await crud_category.get_category_by_id(category_id=category_id, session=session)
    if not category_old:
        raise HTTPException(status_code=404, detail="Category not found")
    try:
        updated_category = await crud_category.update(
            db_obj=category_old, obj_in=category_in, session=session
        )
    except IntegrityError as e:
        await session.rollback()
        raise HTTPException(
            status_code=400,
            detail=f"Category with name {category_in.name} already exists.",
        ) from e
    return updated_category


@router.post(
    "/categories/bulk/",
    tags=["category"],
    summary="Массовая вставка категорий автозапчастей",
    status_code=status.HTTP_200_OK,
    response_model=List[CategoryResponse],
)
async def create_categories_bulk(
    categories_data: List[CategoryCreate],
    session: AsyncSession = Depends(get_session),
):
    created_cats = await crud_category.create_many(category_data=categories_data, session=session)
    return [CategoryResponse.from_orm(cat) for cat in created_cats]


@router.post(
    "/warehouses/",
    status_code=status.HTTP_201_CREATED,
    summary="Создание склада",
    tags=["warehouse"],
    response_model=WarehouseOut,
)
async def create_warehouse(
    warehouse_in: WarehouseCreate,
    session: AsyncSession = Depends(get_session),
):
    payload = warehouse_in.model_dump(exclude_unset=True)
    payload["name"] = str(payload.get("name") or "").strip()
    if not payload["name"]:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Название склада не может быть пустым",
        )
    existing = (
        await session.execute(select(Warehouse).where(Warehouse.name == payload["name"]))
    ).scalar_one_or_none()
    if existing is not None:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f'Склад с названием {payload["name"]} уже существует.',
        )
    warehouse = Warehouse(**payload)
    session.add(warehouse)
    await session.commit()
    await session.refresh(warehouse)
    return _warehouse_to_out(warehouse)


@router.get(
    "/warehouses/",
    summary="Получение всех складов",
    tags=["warehouse"],
    status_code=status.HTTP_200_OK,
    response_model=List[WarehouseOut],
)
async def list_warehouses(
    include_inactive: bool = Query(False),
    session: AsyncSession = Depends(get_session),
):
    warehouses = await crud_warehouse.get_multi(
        session,
        include_inactive=include_inactive,
    )
    return [_warehouse_to_out(warehouse) for warehouse in warehouses]


@router.get(
    "/warehouses/{warehouse_id}/",
    summary="Получение склада по ID",
    tags=["warehouse"],
    status_code=status.HTTP_200_OK,
    response_model=WarehouseOut,
)
async def get_warehouse(
    warehouse_id: int,
    session: AsyncSession = Depends(get_session),
):
    warehouse = await crud_warehouse.get_by_id(warehouse_id, session)
    if warehouse is None:
        raise HTTPException(status_code=404, detail="Склад не найден")
    return _warehouse_to_out(warehouse)


@router.patch(
    "/warehouses/{warehouse_id}/",
    summary="Обновление склада",
    tags=["warehouse"],
    status_code=status.HTTP_200_OK,
    response_model=WarehouseOut,
)
async def update_warehouse(
    warehouse_id: int,
    warehouse_in: WarehouseUpdate,
    session: AsyncSession = Depends(get_session),
):
    warehouse = await crud_warehouse.get_by_id(warehouse_id, session)
    if warehouse is None:
        raise HTTPException(status_code=404, detail="Склад не найден")
    if warehouse_in.name is not None:
        new_name = str(warehouse_in.name).strip()
        if not new_name:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Название склада не может быть пустым",
            )
        exists = (
            await session.execute(
                select(Warehouse).where(
                    Warehouse.name == new_name,
                    Warehouse.id != warehouse_id,
                )
            )
        ).scalar_one_or_none()
        if exists is not None:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Склад с названием {new_name} уже существует.",
            )
        warehouse.name = new_name
    if warehouse_in.comment is not None:
        warehouse.comment = warehouse_in.comment
    if warehouse_in.is_active is not None:
        warehouse.is_active = warehouse_in.is_active
    await session.commit()
    await session.refresh(warehouse)
    return _warehouse_to_out(warehouse)


@router.post(
    "/storage/",
    status_code=status.HTTP_201_CREATED,
    summary="Создание местохранения",
    tags=["storage"],
    response_model=StorageLocationResponse,
)
async def create_storage_location(
    storage_in: StorageLocationCreate,
    session: AsyncSession = Depends(get_session),
):
    storage_in.name = await change_storage_name(storage_in.name)
    if storage_in.warehouse_id is None:
        default_warehouse = await ensure_default_warehouse(session)
        storage_in.warehouse_id = default_warehouse.id
    else:
        warehouse = await crud_warehouse.get_by_id(storage_in.warehouse_id, session)
        if warehouse is None:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Склад для места хранения не найден",
            )
    logger.debug(f"Processed storage name: {storage_in.name}")
    if len(storage_in.name) <= 2:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Storage's name ({storage_in.name}) is short",
        )
    try:
        result = await session.execute(
            select(StorageLocation).where(StorageLocation.name == storage_in.name)
        )
        existing_storage = result.scalar_one_or_none()

        if existing_storage:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=(f"Storage with name {storage_in.name} already exists."),
            )
        storage = await crud_storage.create(storage_in, session)
        storage = await crud_storage.get_storage_location_by_id(
            storage.id,
            session,
        )
        return _storage_to_response(storage)
    except IntegrityError as error:
        await session.rollback()
        if "unique constraint" in str(error):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=(f"Storage with name {storage_in.name} already exists."),
            ) from error
        elif "check constraint" in str(error):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Storage name violates database constraints.",
            ) from error
        else:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="An error occurred while creating the storage.",
            ) from error


@router.get(
    "/storage/",
    summary="Получение всех местохранений",
    tags=["storage"],
    status_code=status.HTTP_200_OK,
    response_model=list[StorageLocationResponse],
)
async def get_storage_locations(
    session: AsyncSession = Depends(get_session),
    skip: int = 0,
    limit: int = 100,
    warehouse_id: Optional[int] = Query(default=None),
    include_system: bool = Query(default=False),
    # Тяжёлый путь — грузит каждую запчасть в каждом месте вместе с
    # категориями и обратной связью мест. Тот же класс мины, что
    # /customers/: безопасно только пока все вызовы явно просят true.
    # Не рискуем — по умолчанию выключено, включают осознанно.
    include_autoparts: bool = Query(default=False),
):
    storages = await crud_storage.get_multi(
        session,
        skip=skip,
        limit=limit,
        warehouse_id=warehouse_id,
        include_system=include_system,
        include_autoparts=include_autoparts,
    )
    return [
        _storage_to_response(storage, include_autoparts=include_autoparts) for storage in storages
    ]


@router.get(
    "/storage/{storage_id}/",
    summary="Получение местохранения по ID",
    status_code=status.HTTP_200_OK,
    tags=["storage"],
    response_model=StorageLocationResponse,
)
async def get_storage_location(storage_id: int, session: AsyncSession = Depends(get_session)):
    storage = await crud_storage.get_storage_location_by_id(
        storage_location_id=storage_id, session=session
    )
    if not storage:
        raise HTTPException(status_code=404, detail="Storage location not found")
    return _storage_to_response(storage)


@router.patch(
    "/storage/{storage_id}/",
    summary="Обновление местохранения",
    tags=["storage"],
    status_code=status.HTTP_200_OK,
    response_model=StorageLocationResponse,
)
async def update_storage_location(
    storage_id: int,
    storage_in: StorageLocationUpdate,
    session: AsyncSession = Depends(get_session),
):
    storage_old = await crud_storage.get_storage_location_by_id(
        storage_location_id=storage_id, session=session
    )
    if not storage_old:
        raise HTTPException(status_code=404, detail="Storage location not found")
    if storage_old.system_code:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Системное место хранения нельзя редактировать вручную.",
        )
    try:
        if storage_in.warehouse_id is not None:
            warehouse = await crud_warehouse.get_by_id(
                storage_in.warehouse_id,
                session,
            )
            if warehouse is None:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="Склад для места хранения не найден",
                )
        if storage_in.name is not None and len(storage_in.name) <= 2:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Storage's name ({storage_in.name}) is short",
            )
        updated_storage = await crud_storage.update(
            db_obj=storage_old, obj_in=storage_in, session=session
        )
        updated_storage = await crud_storage.get_storage_location_by_id(
            storage_id,
            session,
        )
    except IntegrityError as e:
        await session.rollback()
        raise HTTPException(
            status_code=400,
            detail=f"Storage with name {storage_in.name} already exists.",
        ) from e
    return _storage_to_response(updated_storage)


@router.post(
    "/storage/bulk/",
    summary="Массовое создание мест хранения",
    status_code=status.HTTP_200_OK,
    tags=["storage"],
    response_model=List[StorageLocationResponse],
)
async def create_storages_bulk(
    storages_data: List[StorageLocationCreate],
    session: AsyncSession = Depends(get_session),
):
    if storages_data:
        default_warehouse = await ensure_default_warehouse(session)
        for storage in storages_data:
            if storage.warehouse_id is None:
                storage.warehouse_id = default_warehouse.id
    created_locations = await crud_storage.create_locations(
        locations_data=storages_data, session=session
    )
    created_ids = [location.id for location in created_locations]
    reloaded_locations = []
    for location_id in created_ids:
        location = await crud_storage.get_storage_location_by_id(
            location_id,
            session,
        )
        if location is not None:
            reloaded_locations.append(location)
    return [_storage_to_response(location) for location in reloaded_locations]


@router.delete(
    "/storage/{storage_id}/",
    summary="Удалить место хранения (только если нет запчастей)",
    tags=["storage"],
    status_code=status.HTTP_204_NO_CONTENT,
)
async def delete_storage_location(
    storage_id: int,
    session: AsyncSession = Depends(get_session),
):
    result = await session.execute(
        select(StorageLocation)
        .where(StorageLocation.id == storage_id)
        .options(selectinload(StorageLocation.autoparts))
    )
    storage = result.scalar_one_or_none()
    if not storage:
        raise HTTPException(status_code=404, detail="Место хранения не найдено")
    if storage.system_code:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Системное место хранения нельзя удалить.",
        )
    # Проверяем реальный остаток, а не только метку членства: она могла
    # быть снята с карточки товара отдельно от движения (до правки эта
    # рассинхронизация была возможна) и не отражать, что на месте
    # физически ещё лежит товар. На storagelocation.id стоит ON DELETE
    # CASCADE у stockbylocation — без этой проверки удаление места
    # молча стирало бы остаток, минуя историю движений.
    stock_result = await session.execute(
        select(func.sum(StockByLocation.quantity)).where(
            StockByLocation.storage_location_id == storage_id,
            StockByLocation.quantity > 0,
        )
    )
    real_quantity = int(stock_result.scalar() or 0)
    if real_quantity:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                f"Нельзя удалить: в месте хранения «{storage.name}» "
                f"по факту {real_quantity} шт. Сначала переместите товар "
                "складским движением."
            ),
        )
    if storage.autoparts:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                f"Нельзя удалить: за местом хранения «{storage.name}» "
                f"числится {len(storage.autoparts)} запчасть(-ей) без "
                "остатка. Снимите метку в карточке товара."
            ),
        )
    await session.delete(storage)
    await session.commit()


@router.get(
    "/storage/{storage_id}/autoparts/",
    summary="Список запчастей в месте хранения (с количеством по ячейке)",
    tags=["storage"],
    status_code=status.HTTP_200_OK,
)
async def get_storage_autoparts(
    storage_id: int,
    session: AsyncSession = Depends(get_session),
):
    """Return StockByLocation records for the given storage location."""
    storage = await session.get(StorageLocation, storage_id)
    if not storage:
        raise HTTPException(status_code=404, detail="Место хранения не найдено")

    rows = (
        (
            await session.execute(
                select(StockByLocation)
                .where(StockByLocation.storage_location_id == storage_id)
                .options(
                    selectinload(StockByLocation.autopart).selectinload(AutoPart.brand),
                    selectinload(StockByLocation.storage_location),
                )
                .order_by(StockByLocation.autopart_id)
            )
        )
        .scalars()
        .all()
    )

    return [
        {
            "sbl_id": r.id,
            "autopart_id": r.autopart_id,
            "oem_number": r.autopart.oem_number if r.autopart else None,
            "name": r.autopart.name if r.autopart else None,
            "brand_name": (r.autopart.brand.name if (r.autopart and r.autopart.brand) else ""),
            "stock_quantity": r.quantity,
            "updated_at": r.updated_at.isoformat() if r.updated_at else None,
        }
        for r in rows
    ]


@router.get(
    "/autoparts/{oem_number}/price-history/plot/",
    summary="Анализ изменения цены/временя по поставщикам",
    status_code=status.HTTP_200_OK,
    tags=["autopart", "analytic"],
)
async def get_price_history_plot(
    oem_number: str,
    date_start: Optional[str] = Query(default=None, description="Start date in format YYYY-MM-DD"),
    date_finish: Optional[str] = Query(default=None, description="End date in format YYYY-MM-DD"),
    session: AsyncSession = Depends(get_session),
) -> HTMLResponse:
    # 1. Получаем запчасть по oem_number
    normalized_oem = preprocess_oem_number(oem_number)

    autoparts_for_analytic = await crud_autopart.get_autoparts_by_oem_or_none(
        oem_number=normalized_oem, session=session
    )
    if not autoparts_for_analytic:
        logger.debug(f"No autoparts found for OEM {normalized_oem}")
    else:
        names = ", ".join([autopart.name for autopart in autoparts_for_analytic])
        logger.debug(f"Autoparts found for OEM {oem_number}: {names}")

    start_dt, finish_dt = check_start_and_finish_date(date_start, date_finish)
    df = await analyze_autopart_allprices(
        session=session,
        autoparts=autoparts_for_analytic,
        date_start=start_dt,
        date_finish=finish_dt,
    )
    actual_df, step_df, stockout_df = prepare_price_history_plot_data(df, finish_dt)

    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.08,
        row_heights=[0.66, 0.34],
        subplot_titles=(
            "Цена по поставщикам",
            "Остаток по поставщикам",
        ),
    )

    palette = qualitative.Plotly
    provider_names = sorted(step_df["provider"].dropna().unique())
    stockout_legend_added = False

    for index, provider_name in enumerate(provider_names):
        color = palette[index % len(palette)]
        provider_step_df = step_df[step_df["provider"] == provider_name]
        provider_actual_df = actual_df[actual_df["provider"] == provider_name]
        provider_stockout_df = stockout_df[stockout_df["provider"] == provider_name]

        fig.add_trace(
            go.Scatter(
                x=provider_step_df["created_at"],
                y=provider_step_df["price"],
                mode="lines",
                name=provider_name,
                legendgroup=provider_name,
                line={
                    "color": color,
                    "width": 2.5,
                    "shape": "hv",
                },
                customdata=provider_step_df[["quantity"]].to_numpy(),
                hovertemplate=(
                    "<b>%{fullData.name}</b><br>"
                    "Дата: %{x|%d.%m.%Y %H:%M}<br>"
                    "Цена: %{y:.2f}<br>"
                    "Остаток: %{customdata[0]:.0f}<extra></extra>"
                ),
            ),
            row=1,
            col=1,
        )
        fig.add_trace(
            go.Scatter(
                x=provider_actual_df["created_at"],
                y=provider_actual_df["price"],
                mode="markers",
                name=provider_name,
                showlegend=False,
                legendgroup=provider_name,
                marker={
                    "color": color,
                    "size": 8,
                    "line": {"color": "#ffffff", "width": 1},
                },
                customdata=provider_actual_df[["quantity"]].to_numpy(),
                hovertemplate=(
                    "<b>%{fullData.name}</b><br>"
                    "Дата обновления: %{x|%d.%m.%Y %H:%M}<br>"
                    "Цена: %{y:.2f}<br>"
                    "Остаток: %{customdata[0]:.0f}<extra></extra>"
                ),
            ),
            row=1,
            col=1,
        )
        fig.add_trace(
            go.Scatter(
                x=provider_step_df["created_at"],
                y=provider_step_df["quantity"],
                mode="lines",
                showlegend=False,
                legendgroup=provider_name,
                line={
                    "color": color,
                    "width": 2,
                    "shape": "hv",
                },
                customdata=provider_step_df[["price"]].to_numpy(),
                hovertemplate=(
                    "<b>%{fullData.legendgroup}</b><br>"
                    "Дата: %{x|%d.%m.%Y %H:%M}<br>"
                    "Остаток: %{y:.0f}<br>"
                    "Цена: %{customdata[0]:.2f}<extra></extra>"
                ),
            ),
            row=2,
            col=1,
        )
        fig.add_trace(
            go.Scatter(
                x=provider_actual_df["created_at"],
                y=provider_actual_df["quantity"],
                mode="markers",
                name=provider_name,
                showlegend=False,
                legendgroup=provider_name,
                marker={
                    "color": color,
                    "size": 7,
                    "line": {"color": "#ffffff", "width": 1},
                },
                customdata=provider_actual_df[["price"]].to_numpy(),
                hovertemplate=(
                    "<b>%{fullData.name}</b><br>"
                    "Дата обновления: %{x|%d.%m.%Y %H:%M}<br>"
                    "Остаток: %{y:.0f}<br>"
                    "Цена: %{customdata[0]:.2f}<extra></extra>"
                ),
            ),
            row=2,
            col=1,
        )
        if not provider_stockout_df.empty:
            fig.add_trace(
                go.Scatter(
                    x=provider_stockout_df["created_at"],
                    y=provider_stockout_df["price"],
                    mode="markers",
                    name=provider_name,
                    showlegend=False,
                    legendgroup=provider_name,
                    marker={
                        "color": "#dc2626",
                        "size": 10,
                        "symbol": "x",
                        "line": {"width": 2},
                    },
                    hovertemplate=(
                        "<b>%{fullData.name}</b><br>"
                        "Дата: %{x|%d.%m.%Y %H:%M}<br>"
                        "Цена: %{y:.2f}<br>"
                        "Деталь закончилась<extra></extra>"
                    ),
                ),
                row=1,
                col=1,
            )
            fig.add_trace(
                go.Scatter(
                    x=provider_stockout_df["created_at"],
                    y=provider_stockout_df["quantity"],
                    mode="markers",
                    name="Нет в наличии",
                    showlegend=not stockout_legend_added,
                    marker={
                        "color": "#dc2626",
                        "size": 10,
                        "symbol": "x",
                        "line": {"width": 2},
                    },
                    hovertemplate=(
                        "<b>%{fullData.name}</b><br>"
                        "Дата: %{x|%d.%m.%Y %H:%M}<br>"
                        "Деталь закончилась<extra></extra>"
                    ),
                ),
                row=2,
                col=1,
            )
            stockout_legend_added = True

    fig.add_hline(
        y=0,
        line_width=1,
        line_dash="dot",
        line_color="#94a3b8",
        row=2,
        col=1,
    )
    fig.add_annotation(
        text=(
            "Горизонтальные линии показывают, что цена и остаток"
            " не менялись до следующего обновления."
        ),
        xref="paper",
        yref="paper",
        x=0,
        y=1.11,
        showarrow=False,
        font={"size": 12, "color": "#6b7280"},
        align="left",
    )
    fig.update_xaxes(
        showspikes=True,
        spikecolor="#94a3b8",
        spikethickness=1,
        spikesnap="cursor",
        spikemode="across",
    )
    fig.update_yaxes(title_text="Цена", row=1, col=1)
    fig.update_yaxes(title_text="Остаток", row=2, col=1)
    fig.update_layout(
        title=f"История цены и наличия по OEM {normalized_oem}",
        hovermode="x unified",
        template="plotly_white",
        height=760,
        legend_title_text="Поставщик",
        margin={"t": 110, "r": 24, "b": 40, "l": 56},
    )

    html_io = StringIO()
    fig.write_html(html_io, include_plotlyjs="include")
    html_io.seek(0)
    return HTMLResponse(content=html_io.getvalue())


@router.post(
    "/autoparts/restock/",
    summary="Анализ и формирование заказа",
    status_code=status.HTTP_200_OK,
    tags=["autopart", "restock"],
)
async def restock_autoparts(
    background_tasks: BackgroundTasks,
    request: AutopartOrderRequest = Body(default_factory=AutopartOrderRequest),
    session: AsyncSession = Depends(get_session),
):
    autoparts = request.autoparts
    if autoparts is None:
        autoparts = await get_autoparts_below_min_balance(
            threshold_percent=request.threshold_percent, session=session
        )
    background_tasks.add_task(
        process_restock_pipeline,
        session=session,
        budget_limit=request.budget_limit,
        months_back=request.months_back,
        email_to=request.email_to,
        telegram_chat_id=request.telegram_chat_id,
        autoparts=autoparts,
        threshold_percent=request.threshold_percent,
    )
    return {
        "status": "success",
        "message": "Отчет формируется и " "будет отправлен на указанные контакты.",
    }


# ═══════════════════════════════════════════════════════════════════════════════
# NOMENCLATURE CATALOG
# ═══════════════════════════════════════════════════════════════════════════════


@router.get(
    "/autoparts/catalog/",
    tags=["autopart", "catalog"],
    summary="Каталог номенклатуры (постраничный)",
    response_model=AutoPartCatalogResponse,
)
async def get_autoparts_catalog(
    q_oem: Optional[str] = Query(None, description="Поиск по OEM-номеру (от 3 символов)"),
    q_name: Optional[str] = Query(None, description="Поиск по наименованию (от 3 символов)"),
    q_brand: Optional[str] = Query(None, description="Поиск по бренду (от 3 символов)"),
    partssoft: Optional[bool] = Query(None, description="Фильтр по источнику Parts-Soft"),
    content: Optional[str] = Query(
        None,
        pattern="^(with_photo|with_description|complete|missing_content)$",
        description="Фильтр наполненности карточки",
    ),
    links: Optional[str] = Query(
        None,
        pattern=("^(with_applicability|without_applicability" "|with_crosses|without_crosses)$"),
        description="Фильтр по применимости и кроссам",
    ),
    turnover: Optional[str] = Query(
        None,
        pattern="^(top|market|needs_order)$",
        description="Фильтр по сигналу оборачиваемости",
    ),
    honest_sign_category_id: Optional[int] = Query(
        None,
        ge=1,
        description="Фильтр по категории Честного знака",
    ),
    offset: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=200),
    session: AsyncSession = Depends(get_session),
):
    items, total = await crud_autopart.list_for_catalog(
        session,
        q_oem=q_oem,
        q_name=q_name,
        q_brand=q_brand,
        partssoft=partssoft,
        content=content,
        links=links,
        turnover=turnover,
        honest_sign_category_id=honest_sign_category_id,
        offset=offset,
        limit=limit,
    )
    # Get own pricelist IDs for stock lookup
    own_pl_stmt = (
        select(PriceList.id)
        .join(Provider, Provider.id == PriceList.provider_id)
        .where(Provider.is_own_price.is_(True), PriceList.is_active.is_(True))
    )
    own_pl_ids = (await session.execute(own_pl_stmt)).scalars().all()

    # Fetch stock quantities for fetched autoparts
    stock_map: dict[int, int] = {}
    if own_pl_ids and items:
        ap_ids = [ap.id for ap in items]
        stock_stmt = (
            select(
                PriceListAutoPartAssociation.autopart_id,
                func.sum(PriceListAutoPartAssociation.quantity).label("qty"),
            )
            .where(
                PriceListAutoPartAssociation.pricelist_id.in_(own_pl_ids),
                PriceListAutoPartAssociation.autopart_id.in_(ap_ids),
            )
            .group_by(PriceListAutoPartAssociation.autopart_id)
        )
        for row in (await session.execute(stock_stmt)).mappings().all():
            stock_map[row["autopart_id"]] = row["qty"] or 0

    # Применимость и кроссы — двумя запросами на страницу, а не по
    # запросу на товар. Имён берём немного: в таблице видно число, а
    # полный перечень смотрят в карточке.
    applicability_names: dict[int, list[str]] = {}
    applicability_counts: dict[int, int] = {}
    cross_counts: dict[int, int] = {}
    if items:
        ap_ids = [ap.id for ap in items]
        node_stmt = (
            select(
                autopart_applicability_association.c.autopart_id,
                ApplicabilityNode.name,
            )
            .join(
                ApplicabilityNode,
                ApplicabilityNode.id == autopart_applicability_association.c.applicability_node_id,
            )
            .where(autopart_applicability_association.c.autopart_id.in_(ap_ids))
            .order_by(
                autopart_applicability_association.c.autopart_id.asc(),
                ApplicabilityNode.name.asc(),
            )
        )
        for row in (await session.execute(node_stmt)).all():
            autopart_id = int(row.autopart_id)
            applicability_counts[autopart_id] = applicability_counts.get(autopart_id, 0) + 1
            names = applicability_names.setdefault(autopart_id, [])
            if len(names) < 5:
                names.append(str(row.name))

        cross_stmt = (
            select(
                AutoPartCross.source_autopart_id,
                func.count().label("cross_count"),
            )
            .where(AutoPartCross.source_autopart_id.in_(ap_ids))
            .group_by(AutoPartCross.source_autopart_id)
        )
        for row in (await session.execute(cross_stmt)).all():
            cross_counts[int(row.source_autopart_id)] = int(row.cross_count or 0)

    # Места хранения — из фактического остатка (StockByLocation), а не
    # из метки в карточке товара. Метка снимается и ставится вручную и
    # не обязана совпадать с тем, где товар лежит на самом деле; менять
    # её отдельно от складского движения по одной этой позиции больше
    # нельзя (см. update_full), но старые карточки могли разойтись
    # раньше — показываем то, что подтверждено остатком.
    real_locations: dict[int, list[str]] = {}
    if items:
        location_stmt = (
            select(StockByLocation.autopart_id, StorageLocation.name)
            .join(
                StorageLocation,
                StorageLocation.id == StockByLocation.storage_location_id,
            )
            .where(
                StockByLocation.autopart_id.in_(ap_ids),
                StockByLocation.quantity > 0,
            )
            .order_by(StorageLocation.name.asc())
        )
        for row in (await session.execute(location_stmt)).all():
            real_locations.setdefault(int(row.autopart_id), []).append(row.name)

    turnover_map: dict[int, AutoPartTurnoverSummary] = {}
    if items:
        turnover_rows = await session.execute(
            select(AutoPartTurnoverSummary).where(
                AutoPartTurnoverSummary.autopart_id.in_([ap.id for ap in items])
            )
        )
        turnover_map = {int(row.autopart_id): row for row in turnover_rows.scalars().all()}

    catalog_items = []
    for ap in items:
        turnover_summary = turnover_map.get(int(ap.id))
        catalog_items.append(
            AutoPartCatalogItem(
                id=ap.id,
                brand_id=ap.brand_id,
                brand_name=ap.brand.name if ap.brand else None,
                oem_number=ap.oem_number,
                name=ap.name,
                purchase_price=(float(ap.purchase_price) if ap.purchase_price else None),
                retail_price=(float(ap.retail_price) if ap.retail_price else None),
                wholesale_price=(float(ap.wholesale_price) if ap.wholesale_price else None),
                minimum_balance=ap.minimum_balance,
                min_balance_auto=ap.min_balance_auto,
                barcode=ap.barcode,
                honest_sign_category=ap.honest_sign_category,
                tnved_code=ap.tnved_code,
                okpd2_code=ap.okpd2_code,
                certification_required=ap.certification_required,
                eac_cert_number=ap.eac_cert_number,
                eac_cert_url=ap.eac_cert_url,
                eac_cert_valid_until=ap.eac_cert_valid_until,
                regulatory_source=ap.regulatory_source,
                applicability=ap.applicability,
                partssoft_product_id=ap.partssoft_product_id,
                has_description=bool((ap.description or "").strip()),
                photo_count=len(ap.photos or []),
                primary_photo_url=(
                    sort_photo_urls([photo.url for photo in (ap.photos or [])])[0]
                    if ap.photos
                    else None
                ),
                applicability_count=applicability_counts.get(ap.id, 0),
                applicability_names=applicability_names.get(ap.id, []),
                cross_count=cross_counts.get(ap.id, 0),
                categories=ap.categories,
                storage_locations=real_locations.get(ap.id, []),
                stock_quantity=stock_map.get(ap.id, 0),
                is_turnover_top=bool(turnover_summary and turnover_summary.is_top),
                is_market_opportunity=bool(
                    turnover_summary and turnover_summary.is_market_opportunity
                ),
                turnover_score=(
                    float(turnover_summary.recommendation_score)
                    if turnover_summary is not None
                    else None
                ),
                recommended_order_qty=(
                    int(turnover_summary.recommended_order_qty or 0)
                    if turnover_summary is not None
                    else 0
                ),
            )
        )
    return AutoPartCatalogResponse(items=catalog_items, total=total, offset=offset, limit=limit)


def _latest_pricelists_subquery():
    """Свежий прайс каждого поставщика: по одному на конфигурацию.

    Поставщик присылает файл не раз в день, и старые прайсы остаются в
    базе. Без отбора последнего наличие считалось бы по всем загрузкам
    сразу и завышалось в разы.
    """
    partition_key = func.coalesce(PriceList.provider_config_id, PriceList.provider_id).label(
        "partition_key"
    )
    rank = (
        func.row_number()
        .over(
            partition_by=partition_key,
            order_by=(PriceList.date.desc(), PriceList.id.desc()),
        )
        .label("latest_rn")
    )
    return (
        select(
            PriceList.id.label("pricelist_id"),
            partition_key,
            PriceList.date.label("pricelist_date"),
            rank,
        )
        .select_from(PriceList)
        .where(PriceList.is_active.is_(True))
        .subquery()
    )


async def _availability_by_autopart(
    session: AsyncSession,
    autopart_ids: list[int],
) -> dict[int, dict]:
    """Сводка наличия у поставщиков по каждой позиции.

    Одним запросом на все нужные позиции: сколько поставщиков предлагают,
    сколько всего штук и по какой лучшей цене. Свой склад считается
    отдельно, потому что он приходит теми же прайсами, но от поставщика
    с признаком собственного прайса.
    """
    if not autopart_ids:
        return {}
    latest = _latest_pricelists_subquery()
    stmt = (
        select(
            PriceListAutoPartAssociation.autopart_id.label("autopart_id"),
            Provider.is_own_price.label("is_own_price"),
            func.count().label("suppliers_count"),
            func.sum(PriceListAutoPartAssociation.quantity).label("quantity"),
            func.min(PriceListAutoPartAssociation.price).label("best_price"),
        )
        .select_from(latest)
        .join(PriceList, PriceList.id == latest.c.pricelist_id)
        .join(
            PriceListAutoPartAssociation,
            PriceListAutoPartAssociation.pricelist_id == PriceList.id,
        )
        .join(Provider, Provider.id == PriceList.provider_id)
        .where(
            latest.c.latest_rn == 1,
            PriceListAutoPartAssociation.autopart_id.in_(autopart_ids),
            PriceListAutoPartAssociation.quantity > 0,
        )
        .group_by(
            PriceListAutoPartAssociation.autopart_id,
            Provider.is_own_price,
        )
    )
    сводка: dict[int, dict] = {}
    for row in (await session.execute(stmt)).mappings().all():
        запись = сводка.setdefault(
            int(row["autopart_id"]),
            {
                "own_quantity": 0,
                "suppliers_count": 0,
                "supplier_quantity": 0,
                "best_price": None,
            },
        )
        if row["is_own_price"]:
            запись["own_quantity"] += int(row["quantity"] or 0)
            continue
        запись["suppliers_count"] += int(row["suppliers_count"] or 0)
        запись["supplier_quantity"] += int(row["quantity"] or 0)
        цена = _to_float_or_none(row["best_price"])
        if цена is not None and (запись["best_price"] is None or цена < запись["best_price"]):
            запись["best_price"] = цена
    return сводка


async def _real_storage_locations(
    session: AsyncSession,
    autopart_ids: list[int],
) -> dict[int, list[str]]:
    """Места хранения по фактическому остатку, а не по метке в карточке.

    Метка (AutoPart.storage_locations) снимается и ставится вручную и
    может разойтись с тем, где товар лежит по факту — только это,
    подтверждённое остатком, и стоит показывать в сводке наличия.
    """
    if not autopart_ids:
        return {}
    stmt = (
        select(StockByLocation.autopart_id, StorageLocation.name)
        .join(
            StorageLocation,
            StorageLocation.id == StockByLocation.storage_location_id,
        )
        .where(
            StockByLocation.autopart_id.in_(autopart_ids),
            StockByLocation.quantity > 0,
        )
        .order_by(StorageLocation.name.asc())
    )
    result: dict[int, list[str]] = {}
    for row in (await session.execute(stmt)).all():
        result.setdefault(int(row.autopart_id), []).append(row.name)
    return result


def _to_float_or_none(value) -> Optional[float]:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


@router.get(
    "/autoparts/{autopart_id:int}/availability/",
    tags=["autopart", "catalog"],
    summary="Наличие позиции и её аналогов у нас и у поставщиков",
    response_model=AutopartAvailabilityResponse,
)
async def get_autopart_availability(
    autopart_id: int,
    session: AsyncSession = Depends(get_session),
):
    """Где есть позиция и её аналоги, по какой цене и сколько штук.

    Наличие аналога прежде можно было узнать только открыв его карточку
    по очереди, поэтому подбор замены занимал много кликов.
    """
    позиция = (
        await session.execute(
            select(AutoPart).options(selectinload(AutoPart.brand)).where(AutoPart.id == autopart_id)
        )
    ).scalar_one_or_none()
    if позиция is None:
        raise HTTPException(status_code=404, detail="Запчасть не найдена")

    crosses = (
        (
            await session.execute(
                select(AutoPartCross)
                .where(AutoPartCross.source_autopart_id == autopart_id)
                .options(
                    selectinload(AutoPartCross.cross_brand),
                    selectinload(AutoPartCross.cross_autopart),
                )
                .order_by(AutoPartCross.priority.asc())
            )
        )
        .scalars()
        .all()
    )

    нужные_позиции = [autopart_id]
    for cross in crosses:
        if cross.cross_autopart_id:
            нужные_позиции.append(int(cross.cross_autopart_id))
    наличие = await _availability_by_autopart(session, нужные_позиции)
    места = await _real_storage_locations(session, нужные_позиции)

    def собрать(
        ap: Optional[AutoPart],
        *,
        oem: str,
        brand: Optional[str],
        cross=None,
    ) -> AutopartAvailabilityItem:
        свод = наличие.get(int(ap.id)) if ap is not None else None
        return AutopartAvailabilityItem(
            autopart_id=int(ap.id) if ap is not None else None,
            brand_name=brand,
            oem_number=oem,
            name=ap.name if ap is not None else None,
            own_quantity=int((свод or {}).get("own_quantity") or 0),
            storage_locations=места.get(int(ap.id), []) if ap is not None else [],
            suppliers_count=int((свод or {}).get("suppliers_count") or 0),
            supplier_quantity=int((свод or {}).get("supplier_quantity") or 0),
            best_price=(свод or {}).get("best_price"),
            cross_id=int(cross.id) if cross is not None else None,
            is_bidirectional=(bool(cross.is_bidirectional) if cross is not None else None),
            priority=cross.priority if cross is not None else None,
        )

    latest = _latest_pricelists_subquery()
    offers_stmt = (
        select(
            Provider.id.label("provider_id"),
            Provider.name.label("provider_name"),
            Provider.is_own_price.label("is_own_price"),
            ProviderPriceListConfig.id.label("provider_config_id"),
            ProviderPriceListConfig.name_price.label("provider_config_name"),
            PriceListAutoPartAssociation.price.label("price"),
            PriceListAutoPartAssociation.quantity.label("quantity"),
            ProviderPriceListConfig.min_delivery_day.label("min_delivery_day"),
            ProviderPriceListConfig.max_delivery_day.label("max_delivery_day"),
            latest.c.pricelist_date.label("pricelist_date"),
        )
        .select_from(latest)
        .join(PriceList, PriceList.id == latest.c.pricelist_id)
        .join(
            PriceListAutoPartAssociation,
            PriceListAutoPartAssociation.pricelist_id == PriceList.id,
        )
        .join(Provider, Provider.id == PriceList.provider_id)
        .outerjoin(
            ProviderPriceListConfig,
            ProviderPriceListConfig.id == PriceList.provider_config_id,
        )
        .where(
            latest.c.latest_rn == 1,
            PriceListAutoPartAssociation.autopart_id == autopart_id,
            PriceListAutoPartAssociation.quantity > 0,
        )
        .order_by(PriceListAutoPartAssociation.price.asc())
    )
    offers = [
        AutopartAvailabilityOffer(
            provider_id=int(row["provider_id"]),
            provider_name=row["provider_name"],
            provider_config_id=row["provider_config_id"],
            provider_config_name=row["provider_config_name"],
            price=float(row["price"]),
            quantity=int(row["quantity"] or 0),
            min_delivery_day=row["min_delivery_day"],
            max_delivery_day=row["max_delivery_day"],
            pricelist_date=row["pricelist_date"],
            is_own_price=bool(row["is_own_price"]),
        )
        for row in (await session.execute(offers_stmt)).mappings().all()
    ]

    return AutopartAvailabilityResponse(
        item=собрать(
            позиция,
            oem=позиция.oem_number,
            brand=позиция.brand.name if позиция.brand else None,
        ),
        offers=offers,
        crosses=[
            собрать(
                cross.cross_autopart,
                oem=cross.cross_oem_number,
                brand=(cross.cross_brand.name if cross.cross_brand else None),
                cross=cross,
            )
            for cross in crosses
        ],
    )


@router.get(
    "/autoparts/{autopart_id:int}/turnover-summary/",
    tags=["autopart", "catalog"],
    summary="Сводка спроса: наши заказы + движение остатка у поставщиков",
    response_model=Optional[AutopartTurnoverSummaryOut],
)
async def get_autopart_turnover_summary(
    autopart_id: int,
    session: AsyncSession = Depends(get_session),
):
    """Готовая строка для тултипа в поиске — без live-агрегации.

    Считается ночной задачей (refresh_turnover_summary_task). Пустой
    ответ (null) значит, что по позиции ещё нет ни заказов, ни свежих
    предложений поставщиков — это не ошибка.
    """
    summary = (
        await session.execute(
            select(AutoPartTurnoverSummary).where(
                AutoPartTurnoverSummary.autopart_id == autopart_id
            )
        )
    ).scalar_one_or_none()
    if summary is None:
        return None
    return AutopartTurnoverSummaryOut.model_validate(summary)


@router.get(
    "/autoparts/turnover-report/",
    tags=["autopart", "catalog"],
    summary="Позиции с хорошей оборачиваемостью и текущей ценой",
    response_model=AutopartTurnoverReportResponse,
)
async def get_turnover_report(
    brand_id: Optional[int] = None,
    category_id: Optional[int] = None,
    signal: str = Query(default="all", pattern="^(all|demand|market)$"),
    only_top: bool = False,
    min_supplier_count: int = 0,
    min_score: float = Query(default=0, ge=0, le=100),
    only_declining: bool = False,
    needs_order: bool = False,
    sort_by: str = Query(
        default="score",
        pattern="^(score|demand|market|price|recommended_qty)$",
    ),
    sort_desc: bool = True,
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    session: AsyncSession = Depends(get_session),
):
    """Demand-backed and market-only purchase candidates with pagination."""
    stmt = (
        select(AutoPartTurnoverSummary, AutoPart, Brand.name)
        .join(AutoPart, AutoPart.id == AutoPartTurnoverSummary.autopart_id)
        .join(Brand, Brand.id == AutoPart.brand_id)
    )
    if brand_id is not None:
        stmt = stmt.where(AutoPart.brand_id == brand_id)
    if category_id is not None:
        stmt = stmt.where(AutoPartTurnoverSummary.category_id == category_id)
    if signal == "demand":
        stmt = stmt.where(AutoPartTurnoverSummary.daily_velocity_30d > 0)
    elif signal == "market":
        stmt = stmt.where(AutoPartTurnoverSummary.is_market_opportunity.is_(True))
    if only_top:
        stmt = stmt.where(AutoPartTurnoverSummary.is_top.is_(True))
    if min_supplier_count > 0:
        stmt = stmt.where(AutoPartTurnoverSummary.supplier_count >= min_supplier_count)
    if min_score > 0:
        stmt = stmt.where(AutoPartTurnoverSummary.recommendation_score >= min_score)
    if only_declining:
        stmt = stmt.where(AutoPartTurnoverSummary.declining_supplier_count > 0)
    if needs_order:
        stmt = stmt.where(AutoPartTurnoverSummary.recommended_order_qty > 0)

    count_stmt = select(func.count()).select_from(stmt.order_by(None).subquery())
    total = int((await session.execute(count_stmt)).scalar_one() or 0)

    sort_columns = {
        "score": AutoPartTurnoverSummary.recommendation_score,
        "demand": AutoPartTurnoverSummary.demand_score,
        "market": AutoPartTurnoverSummary.market_score,
        "price": AutoPartTurnoverSummary.price_score,
        "recommended_qty": AutoPartTurnoverSummary.recommended_order_qty,
    }
    sort_column = sort_columns[sort_by]
    ordering = sort_column.desc() if sort_desc else sort_column.asc()
    stmt = (
        stmt.order_by(
            ordering,
            AutoPartTurnoverSummary.recommendation_score.desc(),
            AutoPart.id.asc(),
        )
        .offset(offset)
        .limit(limit)
    )
    rows = (await session.execute(stmt)).all()
    items = [
        AutopartTurnoverReportItem(
            autopart_id=summary.autopart_id,
            oem_number=autopart.oem_number,
            brand_name=brand_name,
            name=autopart.name,
            sold_qty_30d=summary.sold_qty_30d,
            sold_qty_90d=summary.sold_qty_90d,
            daily_velocity_30d=summary.daily_velocity_30d,
            daily_velocity_90d=summary.daily_velocity_90d,
            order_count_30d=summary.order_count_30d,
            active_weeks_90d=summary.active_weeks_90d,
            supplier_count=summary.supplier_count,
            min_purchase_price=(
                float(summary.min_purchase_price)
                if summary.min_purchase_price is not None
                else None
            ),
            avg_purchase_price=(
                float(summary.avg_purchase_price)
                if summary.avg_purchase_price is not None
                else None
            ),
            median_purchase_price=(
                float(summary.median_purchase_price)
                if summary.median_purchase_price is not None
                else None
            ),
            min_price_provider_name=summary.min_price_provider_name,
            min_price_pricelist_date=summary.min_price_pricelist_date,
            price_vs_90d_pct=summary.price_vs_90d_pct,
            supplier_qty_trend_30d=summary.supplier_qty_trend_30d,
            trend_supplier_count=summary.trend_supplier_count,
            declining_supplier_count=summary.declining_supplier_count,
            current_stock_qty=summary.current_stock_qty,
            reserved_qty=summary.reserved_qty,
            free_stock_qty=summary.free_stock_qty,
            in_transit_qty=summary.in_transit_qty,
            open_backlog_qty=summary.open_backlog_qty,
            multiplicity=summary.multiplicity,
            lead_time_days=summary.lead_time_days,
            target_stock_qty=summary.target_stock_qty,
            recommended_order_qty=summary.recommended_order_qty,
            category_id=summary.category_id,
            category_name=summary.category_name,
            demand_score=summary.demand_score,
            market_score=summary.market_score,
            price_score=summary.price_score,
            recommendation_score=summary.recommendation_score,
            is_market_opportunity=summary.is_market_opportunity,
            turnover_percentile=summary.turnover_percentile,
            is_top=summary.is_top,
        )
        for summary, autopart, brand_name in rows
    ]
    updated_at = (
        await session.execute(select(func.max(AutoPartTurnoverSummary.updated_at)))
    ).scalar_one_or_none()
    return AutopartTurnoverReportResponse(
        items=items,
        total=total,
        offset=offset,
        limit=limit,
        updated_at=updated_at,
    )


@router.post(
    "/autoparts/turnover-report/refresh/",
    tags=["autopart", "catalog"],
    summary="Пересчитать аналитику оборачиваемости вручную",
)
async def refresh_turnover_report(
    session: AsyncSession = Depends(get_session),
):
    from dz_fastapi.analytics.turnover import refresh_turnover_summary

    affected = await refresh_turnover_summary(session)
    return {"updated_rows": affected}


@router.get(
    "/autoparts/{autopart_id:int}/detail/",
    tags=["autopart", "catalog"],
    summary="Полная карточка запчасти с кросс-номерами",
    response_model=AutoPartDetailResponse,
)
async def get_autopart_detail(
    autopart_id: int,
    session: AsyncSession = Depends(get_session),
):
    ap = await crud_autopart.get_detail_with_crosses(session, autopart_id)
    if not ap:
        raise HTTPException(status_code=404, detail="Запчасть не найдена")

    crosses_stmt = (
        select(AutoPartCross)
        .where(AutoPartCross.source_autopart_id == autopart_id)
        .options(selectinload(AutoPartCross.cross_brand))
        .order_by(AutoPartCross.priority.asc())
    )
    crosses_result = await session.execute(crosses_stmt)
    crosses_raw = crosses_result.scalars().all()
    crosses = [
        CrossOut(
            id=c.id,
            cross_brand_id=c.cross_brand_id,
            cross_brand_name=c.cross_brand.name if c.cross_brand else None,
            cross_oem_number=c.cross_oem_number,
            cross_autopart_id=c.cross_autopart_id,
            is_bidirectional=bool(c.is_bidirectional),
            priority=c.priority,
            comment=c.comment,
        )
        for c in crosses_raw
    ]

    return AutoPartDetailResponse(
        id=ap.id,
        brand_id=ap.brand_id,
        brand_name=ap.brand.name if ap.brand else None,
        oem_number=ap.oem_number,
        name=ap.name,
        description=ap.description,
        width=ap.width,
        height=ap.height,
        length=ap.length,
        weight=ap.weight,
        purchase_price=float(ap.purchase_price) if ap.purchase_price else None,
        retail_price=float(ap.retail_price) if ap.retail_price else None,
        wholesale_price=(float(ap.wholesale_price) if ap.wholesale_price else None),
        # в карточке цену не ведут — показываем из нашего прайса
        wholesale_price_pricelist=(
            None if ap.wholesale_price else await own_price(session, ap.id)
        ),
        multiplicity=ap.multiplicity,
        minimum_balance=ap.minimum_balance,
        min_balance_auto=ap.min_balance_auto,
        min_balance_user=ap.min_balance_user,
        comment=ap.comment,
        barcode=ap.barcode,
        honest_sign_category=ap.honest_sign_category,
        tnved_code=ap.tnved_code,
        okpd2_code=ap.okpd2_code,
        certification_required=ap.certification_required,
        eac_cert_number=ap.eac_cert_number,
        eac_cert_url=ap.eac_cert_url,
        eac_cert_valid_until=ap.eac_cert_valid_until,
        regulatory_source=ap.regulatory_source,
        applicability=ap.applicability,
        partssoft_product_id=ap.partssoft_product_id,
        partssoft_product_updated_at=ap.partssoft_product_updated_at,
        partssoft_synced_at=ap.partssoft_synced_at,
        partssoft_payload=ap.partssoft_payload or {},
        photo_urls=sort_photo_urls([photo.url for photo in (ap.photos or [])]),
        photos=sorted(
            [AutoPartPhotoOut.model_validate(photo) for photo in (ap.photos or [])],
            key=lambda photo: photo_quality(photo.url),
            reverse=True,
        ),
        categories=ap.categories,
        storage_locations=ap.storage_locations,
        crosses=crosses,
        honest_sign_categories=[
            HonestSignCategoryOut.model_validate(h) for h in (ap.honest_sign_categories or [])
        ],
        applicability_nodes=[
            ApplicabilityNodeFlatOut.model_validate(n) for n in (ap.applicability_nodes or [])
        ],
    )


async def _save_autopart_photo_file(
    autopart_id: int,
    file: UploadFile,
    *,
    max_file_size: int,
    upload_dir: str,
    watermark_path: str,
) -> str:
    if file.content_type not in {"image/jpeg", "image/png", "image/webp"}:
        raise HTTPException(status_code=400, detail="Разрешены изображения JPEG, PNG и WebP")
    contents = await file.read()
    if not contents or len(contents) > max_file_size:
        raise HTTPException(
            status_code=400,
            detail="Файл пустой или превышает допустимый размер",
        )
    try:
        with Image.open(io.BytesIO(contents)) as source:
            image_format = (source.format or "").lower()
            source.verify()
    except (OSError, SyntaxError, ValueError) as exc:
        raise HTTPException(
            status_code=400,
            detail="Файл не является корректным изображением",
        ) from exc
    extension = {"jpeg": ".jpg", "png": ".png", "webp": ".webp"}.get(image_format)
    if extension is None:
        raise HTTPException(status_code=400, detail="Формат изображения не поддерживается")
    try:
        logo = _load_watermark_logo(watermark_path)
        with Image.open(io.BytesIO(contents)) as source:
            image = ImageOps.exif_transpose(source)
            image.load()
            processed = _apply_autopart_photo_watermark(image, logo)
            encoded = _encode_autopart_photo(processed, image_format)
    except (OSError, ValueError) as exc:
        logger.exception("Не удалось применить логотип к фотографии номенклатуры")
        raise HTTPException(
            status_code=500,
            detail="Не удалось добавить логотип к фотографии",
        ) from exc
    relative_dir = Path("autoparts") / str(autopart_id)
    destination_dir = Path(upload_dir) / relative_dir
    destination_dir.mkdir(parents=True, exist_ok=True)
    filename = f"{uuid4().hex}{extension}"
    async with aiofiles.open(destination_dir / filename, "wb") as target:
        await target.write(encoded)
    return f"/uploads/{relative_dir.as_posix()}/{filename}"


@lru_cache(maxsize=4)
def _load_watermark_logo(path: str) -> Image.Image:
    with Image.open(path) as logo:
        logo.load()
        return logo.convert("RGBA")


def _apply_autopart_photo_watermark(
    image: Image.Image,
    logo: Image.Image,
) -> Image.Image:
    """Add the Dragonzap logo in a readable corner without covering the product."""

    base = image.convert("RGBA")
    width, height = base.size
    if width <= 0 or height <= 0:
        raise ValueError("Изображение имеет некорректный размер")

    overlay = Image.new("RGBA", base.size, (0, 0, 0, 0))
    draw = ImageDraw.Draw(overlay)
    margin = max(4, round(min(width, height) * 0.02))
    box_padding = max(3, round(min(width, height) * 0.012))
    available_width = max(1, width - 2 * (margin + box_padding))
    target_width = min(320, max(70, round(width * 0.22)), available_width)
    target_height = max(1, round(logo.height * target_width / logo.width))
    max_height = max(1, round(height * 0.14))
    if target_height > max_height:
        target_height = max_height
        target_width = max(1, round(logo.width * target_height / logo.height))
    resized_logo = logo.resize((target_width, target_height), Image.Resampling.LANCZOS)

    x = max(margin + box_padding, width - target_width - margin - box_padding)
    y = max(margin + box_padding, height - target_height - margin - box_padding)
    draw.rounded_rectangle(
        (
            max(0, x - box_padding),
            max(0, y - box_padding),
            min(width, x + target_width + box_padding),
            min(height, y + target_height + box_padding),
        ),
        radius=max(2, box_padding),
        fill=(255, 255, 255, 205),
    )
    overlay.alpha_composite(resized_logo, (x, y))
    return Image.alpha_composite(base, overlay)


def _encode_autopart_photo(image: Image.Image, image_format: str) -> bytes:
    output = io.BytesIO()
    if image_format == "jpeg":
        image.convert("RGB").save(output, format="JPEG", quality=92, optimize=True)
    elif image_format == "png":
        image.save(output, format="PNG", optimize=True)
    elif image_format == "webp":
        image.save(output, format="WEBP", quality=92, method=4)
    else:
        raise ValueError("Формат изображения не поддерживается")
    return output.getvalue()


def _suppress_partssoft_photo(autopart: AutoPart, url: str) -> None:
    if not autopart.partssoft_product_id or url.startswith("/uploads/"):
        return
    payload = dict(autopart.partssoft_payload or {})
    hidden = set(payload.get("_local_hidden_photo_urls") or [])
    hidden.add(url)
    payload["_local_hidden_photo_urls"] = sorted(hidden)
    autopart.partssoft_payload = payload


def _delete_local_photo_file(url: str, upload_dir: str) -> None:
    prefix = "/uploads/autoparts/"
    if not url.startswith(prefix):
        return
    relative = url.removeprefix("/uploads/")
    path = (Path(upload_dir) / relative).resolve()
    root = (Path(upload_dir) / "autoparts").resolve()
    if root in path.parents:
        path.unlink(missing_ok=True)


@router.post("/autoparts/{autopart_id:int}/photos/", response_model=AutoPartPhotoOut)
async def upload_autopart_photo(
    autopart_id: int,
    file: UploadFile = File(...),
    session: AsyncSession = Depends(get_session),
    max_file_size: int = Depends(get_max_file_size),
    upload_dir: str = Depends(get_upload_dir),
    watermark_path: str = Depends(get_autopart_photo_watermark_path),
):
    autopart = await session.get(AutoPart, autopart_id)
    if autopart is None:
        raise HTTPException(status_code=404, detail="Запчасть не найдена")
    url = await _save_autopart_photo_file(
        autopart_id,
        file,
        max_file_size=max_file_size,
        upload_dir=upload_dir,
        watermark_path=watermark_path,
    )
    photo = Photo(autopart_id=autopart_id, url=url)
    session.add(photo)
    await session.commit()
    await session.refresh(photo)
    return photo


@router.put("/autoparts/{autopart_id:int}/photos/{photo_id:int}", response_model=AutoPartPhotoOut)
async def replace_autopart_photo(
    autopart_id: int,
    photo_id: int,
    file: UploadFile = File(...),
    session: AsyncSession = Depends(get_session),
    max_file_size: int = Depends(get_max_file_size),
    upload_dir: str = Depends(get_upload_dir),
    watermark_path: str = Depends(get_autopart_photo_watermark_path),
):
    autopart = await session.get(AutoPart, autopart_id)
    photo = await session.get(Photo, photo_id)
    if autopart is None or photo is None or photo.autopart_id != autopart_id:
        raise HTTPException(status_code=404, detail="Фотография не найдена")
    old_url = photo.url
    photo.url = await _save_autopart_photo_file(
        autopart_id,
        file,
        max_file_size=max_file_size,
        upload_dir=upload_dir,
        watermark_path=watermark_path,
    )
    _suppress_partssoft_photo(autopart, old_url)
    await session.commit()
    _delete_local_photo_file(old_url, upload_dir)
    await session.refresh(photo)
    return photo


@router.get(
    "/autoparts/{autopart_id:int}/delete-check/",
    tags=["autopart", "catalog"],
    summary="Можно ли удалить позицию и что удалится вместе с ней",
    response_model=AutopartDeleteCheck,
)
async def check_autopart_delete(
    autopart_id: int,
    session: AsyncSession = Depends(get_session),
):
    if await session.get(AutoPart, autopart_id) is None:
        raise HTTPException(status_code=404, detail="Запчасть не найдена")
    blockers, owned = await autopart_delete_check(session, autopart_id)
    return AutopartDeleteCheck(
        can_delete=not blockers,
        blockers=[AutopartUsageRow(label=r.label, count=r.count) for r in blockers],
        will_remove=[AutopartUsageRow(label=r.label, count=r.count) for r in owned],
    )


@router.delete(
    "/autoparts/{autopart_id:int}/",
    tags=["autopart", "catalog"],
    summary="Удалить позицию номенклатуры (если на неё нет документов и остатков)",
    dependencies=[Depends(require_admin)],
)
async def delete_autopart_endpoint(
    autopart_id: int,
    session: AsyncSession = Depends(get_session),
    upload_dir: str = Depends(get_upload_dir),
):
    autopart = await session.get(AutoPart, autopart_id)
    if autopart is None:
        raise HTTPException(status_code=404, detail="Запчасть не найдена")
    blockers, _owned = await autopart_delete_check(session, autopart_id)
    if blockers:
        raise HTTPException(
            status_code=409,
            detail=(
                "Позицию нельзя удалить, на неё есть ссылки ("
                + describe_blockers(blockers)
                + ")."
            ),
        )
    try:
        photo_urls = await delete_autopart(session, autopart)
        await session.commit()
    except IntegrityError:
        await session.rollback()
        logger.exception("Не удалось удалить позицию %s", autopart_id)
        raise HTTPException(
            status_code=409,
            detail="Позицию нельзя удалить: на неё остались связанные данные.",
        )
    for url in photo_urls:
        _delete_local_photo_file(url, upload_dir)
    return {"deleted": True}


@router.delete("/autoparts/{autopart_id:int}/photos/{photo_id:int}")
async def delete_autopart_photo(
    autopart_id: int,
    photo_id: int,
    session: AsyncSession = Depends(get_session),
    upload_dir: str = Depends(get_upload_dir),
):
    autopart = await session.get(AutoPart, autopart_id)
    photo = await session.get(Photo, photo_id)
    if autopart is None or photo is None or photo.autopart_id != autopart_id:
        raise HTTPException(status_code=404, detail="Фотография не найдена")
    url = photo.url
    _suppress_partssoft_photo(autopart, url)
    await session.delete(photo)
    await session.commit()
    _delete_local_photo_file(url, upload_dir)
    return {"deleted": True}


@router.patch(
    "/autoparts/{autopart_id:int}/update/",
    tags=["autopart", "catalog"],
    summary="Обновление карточки запчасти",
    response_model=AutoPartDetailResponse,
)
async def update_autopart_catalog(
    autopart_id: int,
    payload: AutoPartUpdate,
    session: AsyncSession = Depends(get_session),
):
    ap = await crud_autopart.get_autopart_by_id(session=session, autopart_id=autopart_id)
    if not ap:
        raise HTTPException(status_code=404, detail="Запчасть не найдена")
    data = payload.model_dump(exclude_unset=True)
    ap = await crud_autopart.update_full(session, ap, data)
    # Re-fetch full detail
    return await get_autopart_detail(autopart_id=ap.id, session=session)


@router.post(
    "/autoparts/",
    tags=["autopart", "catalog"],
    summary="Создание запчасти через каталог",
    response_model=AutoPartDetailResponse,
    status_code=status.HTTP_201_CREATED,
    include_in_schema=False,
    # already exists as create_autopart_endpoint above
)
async def create_autopart_catalog(
    payload: AutoPartCreate,
    session: AsyncSession = Depends(get_session),
):
    """Duplicate of POST /autoparts/ that returns detail + crosses."""
    brand_db = await brand_exists(payload.brand_id, session)
    ap = await crud_autopart.create_autopart(payload, brand_db, session)
    return await get_autopart_detail(autopart_id=ap.id, session=session)


# ─── Cross-numbers endpoints ────────────────────────────────────────────────


@router.get(
    "/autoparts/{autopart_id:int}/crosses/",
    tags=["autopart", "catalog"],
    summary="Список кросс-номеров запчасти",
    response_model=list[CrossOut],
)
async def list_autopart_crosses(
    autopart_id: int,
    session: AsyncSession = Depends(get_session),
):
    stmt = (
        select(AutoPartCross)
        .where(AutoPartCross.source_autopart_id == autopart_id)
        .options(selectinload(AutoPartCross.cross_brand))
        .order_by(AutoPartCross.priority.asc())
    )
    result = await session.execute(stmt)
    crosses = result.scalars().all()
    return [
        CrossOut(
            id=c.id,
            cross_brand_id=c.cross_brand_id,
            cross_brand_name=c.cross_brand.name if c.cross_brand else None,
            cross_oem_number=c.cross_oem_number,
            cross_autopart_id=c.cross_autopart_id,
            is_bidirectional=bool(c.is_bidirectional),
            priority=c.priority,
            comment=c.comment,
        )
        for c in crosses
    ]


@router.post(
    "/autoparts/{autopart_id:int}/crosses/",
    tags=["autopart", "catalog"],
    summary="Добавить кросс-номер",
    response_model=CrossOut,
    status_code=status.HTTP_201_CREATED,
)
async def add_autopart_cross(
    autopart_id: int,
    payload: CrossCreate,
    session: AsyncSession = Depends(get_session),
):
    # Check autopart exists
    ap = await session.get(AutoPart, autopart_id)
    if not ap:
        raise HTTPException(status_code=404, detail="Запчасть не найдена")
    existing_cross = await get_cross_row(
        session,
        source_autopart_id=autopart_id,
        cross_brand_id=payload.cross_brand_id,
        cross_oem_number=payload.cross_oem_number,
    )
    if existing_cross is not None:
        raise HTTPException(status_code=409, detail="Такой кросс-номер уже существует")
    try:
        cross, _created = await save_cross_relation(
            session,
            source_autopart=ap,
            cross_brand_id=payload.cross_brand_id,
            cross_oem_number=payload.cross_oem_number,
            is_bidirectional=payload.is_bidirectional,
            priority=payload.priority,
            comment=payload.comment,
            overwrite_comment=True,
            upgrade_existing_bidirectional=True,
        )
        await session.commit()
        await session.refresh(cross)
    except IntegrityError:
        await session.rollback()
        raise HTTPException(status_code=409, detail="Такой кросс-номер уже существует")
    brand_result = await session.get(Brand, cross.cross_brand_id)
    return CrossOut(
        id=cross.id,
        cross_brand_id=cross.cross_brand_id,
        cross_brand_name=brand_result.name if brand_result else None,
        cross_oem_number=cross.cross_oem_number,
        cross_autopart_id=cross.cross_autopart_id,
        is_bidirectional=bool(cross.is_bidirectional),
        priority=cross.priority,
        comment=cross.comment,
    )


@router.delete(
    "/autoparts/crosses/{cross_id:int}",
    tags=["autopart", "catalog"],
    summary="Удалить кросс-номер",
    status_code=status.HTTP_204_NO_CONTENT,
)
async def delete_autopart_cross(
    cross_id: int,
    session: AsyncSession = Depends(get_session),
):
    cross = await session.get(AutoPartCross, cross_id)
    if not cross:
        raise HTTPException(status_code=404, detail="Кросс-номер не найден")
    source_autopart = await session.get(AutoPart, cross.source_autopart_id)
    await delete_cross_relation(
        session,
        cross=cross,
        source_brand_id=(source_autopart.brand_id if source_autopart is not None else 0),
        source_oem_number=(source_autopart.oem_number if source_autopart is not None else ""),
    )
    await session.commit()


@router.get(
    "/autoparts/storage-locations/",
    tags=["autopart", "catalog"],
    summary="Список мест хранения",
    response_model=list[StorageLocationOut],
)
async def list_storage_locations(
    session: AsyncSession = Depends(get_session),
):
    result = await session.execute(select(StorageLocation).order_by(StorageLocation.name))
    return [StorageLocationOut(id=s.id, name=s.name) for s in result.scalars().all()]


# ═══════════════════════════════════════════════════════════════════════════════
# ЧЕСТНЫЙ ЗНАК (HonestSignCategory)
# ═══════════════════════════════════════════════════════════════════════════════


def _normalize_honest_sign_category_values(
    *,
    name: str | None = None,
    code: str | None = None,
    description: str | None = None,
) -> tuple[str | None, str | None, str | None]:
    normalized_name = " ".join(str(name or "").split()) or None
    normalized_code = " ".join(str(code or "").split()) or None
    normalized_description = str(description or "").strip() or None
    return normalized_name, normalized_code, normalized_description


async def _honest_sign_category_usage_count(
    session: AsyncSession,
    category_id: int,
) -> int:
    return int(
        (
            await session.execute(
                select(func.count())
                .select_from(autopart_honest_sign_association)
                .where(
                    autopart_honest_sign_association.c.honest_sign_category_id
                    == category_id
                )
            )
        ).scalar_one()
        or 0
    )


async def _sync_autopart_honest_sign_cache(
    session: AsyncSession,
    autopart_ids: list[int],
) -> None:
    if not autopart_ids:
        return
    parts = list(
        (
            await session.execute(
                select(AutoPart)
                .where(AutoPart.id.in_(autopart_ids))
                .options(selectinload(AutoPart.honest_sign_categories))
            )
        )
        .scalars()
        .unique()
        .all()
    )
    for part in parts:
        joined = ", ".join(
            sorted(
                category.name
                for category in (part.honest_sign_categories or [])
                if category.name
            )
        )
        part.honest_sign_category = joined[:100] or None


@router.get(
    "/honest-sign-categories/",
    tags=["nomenclature"],
    summary="Список категорий Честного знака",
    response_model=list[HonestSignCategoryOut],
)
async def list_honest_sign_categories(
    session: AsyncSession = Depends(get_session),
):
    rows = (
        await session.execute(
            select(
                HonestSignCategory,
                func.count(autopart_honest_sign_association.c.autopart_id).label(
                    "autopart_count"
                ),
            )
            .outerjoin(
                autopart_honest_sign_association,
                autopart_honest_sign_association.c.honest_sign_category_id
                == HonestSignCategory.id,
            )
            .group_by(HonestSignCategory.id)
            .order_by(HonestSignCategory.name)
        )
    ).all()
    return [
        HonestSignCategoryOut.model_validate(category).model_copy(
            update={"autopart_count": int(autopart_count or 0)}
        )
        for category, autopart_count in rows
    ]


@router.post(
    "/honest-sign-categories/",
    tags=["nomenclature"],
    summary="Создать категорию Честного знака",
    response_model=HonestSignCategoryOut,
    status_code=status.HTTP_201_CREATED,
)
async def create_honest_sign_category(
    payload: HonestSignCategoryCreate,
    session: AsyncSession = Depends(get_session),
):
    name, code, description = _normalize_honest_sign_category_values(
        name=payload.name,
        code=payload.code,
        description=payload.description,
    )
    if not name:
        raise HTTPException(status_code=422, detail="Введите название категории")
    existing = (
        await session.execute(
            select(HonestSignCategory).where(func.lower(HonestSignCategory.name) == name.lower())
        )
    ).scalar_one_or_none()
    if existing:
        raise HTTPException(
            status_code=409,
            detail=f"Категория «{name}» уже существует",
        )
    if code:
        existing_code = (
            await session.execute(
                select(HonestSignCategory).where(
                    func.lower(HonestSignCategory.code) == code.lower()
                )
            )
        ).scalar_one_or_none()
        if existing_code:
            raise HTTPException(
                status_code=409,
                detail=f"Код «{code}» уже используется категорией «{existing_code.name}»",
            )
    obj = HonestSignCategory(name=name, code=code, description=description)
    session.add(obj)
    try:
        await session.commit()
    except IntegrityError as error:
        await session.rollback()
        raise HTTPException(
            status_code=409,
            detail="Категория с таким названием или кодом уже существует",
        ) from error
    await session.refresh(obj)
    return obj


@router.patch(
    "/honest-sign-categories/{category_id:int}/",
    tags=["nomenclature"],
    summary="Изменить категорию Честного знака",
    response_model=HonestSignCategoryOut,
    dependencies=[Depends(require_admin)],
)
async def update_honest_sign_category(
    category_id: int,
    payload: HonestSignCategoryUpdate,
    session: AsyncSession = Depends(get_session),
):
    category = await session.get(HonestSignCategory, category_id)
    if not category:
        raise HTTPException(status_code=404, detail="Категория Честного знака не найдена")

    changes = payload.model_dump(exclude_unset=True)
    name, code, description = _normalize_honest_sign_category_values(
        name=changes.get("name", category.name),
        code=changes.get("code", category.code),
        description=changes.get("description", category.description),
    )
    if not name:
        raise HTTPException(status_code=422, detail="Название категории не может быть пустым")

    duplicate_name = (
        await session.execute(
            select(HonestSignCategory).where(
                HonestSignCategory.id != category_id,
                func.lower(HonestSignCategory.name) == name.lower(),
            )
        )
    ).scalar_one_or_none()
    if duplicate_name:
        raise HTTPException(status_code=409, detail=f"Категория «{name}» уже существует")
    if code:
        duplicate_code = (
            await session.execute(
                select(HonestSignCategory).where(
                    HonestSignCategory.id != category_id,
                    func.lower(HonestSignCategory.code) == code.lower(),
                )
            )
        ).scalar_one_or_none()
        if duplicate_code:
            raise HTTPException(
                status_code=409,
                detail=f"Код «{code}» уже используется категорией «{duplicate_code.name}»",
            )

    autopart_ids = list(
        (
            await session.execute(
                select(autopart_honest_sign_association.c.autopart_id).where(
                    autopart_honest_sign_association.c.honest_sign_category_id
                    == category_id
                )
            )
        ).scalars()
    )
    category.name = name
    category.code = code
    category.description = description
    try:
        await session.flush()
        await _sync_autopart_honest_sign_cache(session, autopart_ids)
        await session.commit()
    except IntegrityError as error:
        await session.rollback()
        raise HTTPException(
            status_code=409,
            detail="Категория с таким названием или кодом уже существует",
        ) from error
    await session.refresh(category)
    return HonestSignCategoryOut.model_validate(category).model_copy(
        update={"autopart_count": len(autopart_ids)}
    )


@router.delete(
    "/honest-sign-categories/{category_id:int}/",
    tags=["nomenclature"],
    summary="Удалить пустую категорию Честного знака",
    status_code=status.HTTP_204_NO_CONTENT,
    dependencies=[Depends(require_admin)],
)
async def delete_honest_sign_category(
    category_id: int,
    session: AsyncSession = Depends(get_session),
):
    category = await session.get(HonestSignCategory, category_id)
    if not category:
        raise HTTPException(status_code=404, detail="Категория Честного знака не найдена")
    usage_count = await _honest_sign_category_usage_count(session, category_id)
    if usage_count:
        raise HTTPException(
            status_code=409,
            detail=(
                f"Нельзя удалить категорию «{category.name}»: к ней привязано "
                f"позиций — {usage_count}. Сначала перенесите или снимите категорию "
                "в карточках номенклатуры."
            ),
        )
    await session.delete(category)
    await session.commit()
    return None


@router.post(
    "/autoparts/{autopart_id:int}/honest-sign-categories/",
    tags=["nomenclature"],
    summary="Назначить категории ЧЗ для запчасти",
    response_model=list[HonestSignCategoryOut],
)
async def assign_honest_sign_categories(
    autopart_id: int,
    category_ids: List[int] = Body(..., description="Список ID категорий ЧЗ"),
    session: AsyncSession = Depends(get_session),
):
    # Load ap with the honest_sign_categories relationship already populated
    ap_result = await session.execute(
        select(AutoPart)
        .where(AutoPart.id == autopart_id)
        .options(selectinload(AutoPart.honest_sign_categories))
    )
    ap = ap_result.scalar_one_or_none()
    if not ap:
        raise HTTPException(status_code=404, detail="Запчасть не найдена")
    cats = list(
        (
            await session.execute(
                select(HonestSignCategory).where(HonestSignCategory.id.in_(category_ids))
            )
        )
        .scalars()
        .all()
    )
    ap.honest_sign_categories = cats
    # Выгрузка прайса читает текстовое поле, а интерфейс пишет в связь.
    # Держим поле кэшем выбранных категорий, иначе выбранная в карточке
    # категория до клиента не доедет.
    joined = ", ".join(sorted(item.name for item in cats if item.name))
    ap.honest_sign_category = joined[:100] or None
    session.add(ap)
    await session.commit()
    # Return cats we already have — avoids post-commit lazy-load
    return [HonestSignCategoryOut.model_validate(c) for c in cats]


# ═══════════════════════════════════════════════════════════════════════════════
# ПРИМЕНИМОСТЬ (ApplicabilityNode)
# ═══════════════════════════════════════════════════════════════════════════════


@router.get(
    "/applicability-nodes/",
    tags=["nomenclature"],
    summary="Дерево применимости (только корневые узлы с детьми)",
    response_model=list[ApplicabilityNodeOut],
)
async def list_applicability_nodes(
    parent_id: Optional[int] = Query(None, description="ID родительского узла (None = корень)"),
    session: AsyncSession = Depends(get_session),
):
    stmt = (
        select(ApplicabilityNode)
        .where(
            ApplicabilityNode.parent_id == parent_id
            if parent_id is not None
            else ApplicabilityNode.parent_id.is_(None)
        )
        .options(selectinload(ApplicabilityNode.children))
        .order_by(ApplicabilityNode.name)
    )
    result = await session.execute(stmt)
    return result.scalars().all()


@router.get(
    "/applicability-nodes/all/",
    tags=["nomenclature"],
    summary="Все узлы применимости плоским списком "
    "(с parent_id для построения дерева на фронте)",
    response_model=list[ApplicabilityNodeFlatOut],
)
async def list_all_applicability_nodes(
    session: AsyncSession = Depends(get_session),
):
    result = await session.execute(
        select(ApplicabilityNode).order_by(
            ApplicabilityNode.parent_id.asc().nullsfirst(),
            ApplicabilityNode.name,
        )
    )
    return [ApplicabilityNodeFlatOut.model_validate(n) for n in result.scalars().all()]


@router.post(
    "/applicability-nodes/",
    tags=["nomenclature"],
    summary="Создать узел применимости",
    response_model=ApplicabilityNodeFlatOut,
    status_code=status.HTTP_201_CREATED,
)
async def create_applicability_node(
    payload: ApplicabilityNodeCreate,
    session: AsyncSession = Depends(get_session),
):
    if payload.parent_id is not None:
        parent = await session.get(ApplicabilityNode, payload.parent_id)
        if not parent:
            raise HTTPException(
                status_code=404,
                detail=f"Родительский узел #{payload.parent_id} не найден",
            )
    obj = ApplicabilityNode(**payload.model_dump())
    session.add(obj)
    await session.commit()
    await session.refresh(obj)
    return ApplicabilityNodeFlatOut.model_validate(obj)


@router.post(
    "/autoparts/{autopart_id:int}/applicability-nodes/",
    tags=["nomenclature"],
    summary="Назначить узлы применимости для запчасти",
    response_model=list[ApplicabilityNodeFlatOut],
)
async def assign_applicability_nodes(
    autopart_id: int,
    node_ids: List[int] = Body(..., description="Список ID узлов применимости"),
    session: AsyncSession = Depends(get_session),
):
    # Load ap with the applicability_nodes relationship already populated
    ap_result = await session.execute(
        select(AutoPart)
        .where(AutoPart.id == autopart_id)
        .options(selectinload(AutoPart.applicability_nodes))
    )
    ap = ap_result.scalar_one_or_none()
    if not ap:
        raise HTTPException(status_code=404, detail="Запчасть не найдена")
    nodes = list(
        (await session.execute(select(ApplicabilityNode).where(ApplicabilityNode.id.in_(node_ids))))
        .scalars()
        .all()
    )
    ap.applicability_nodes = nodes
    await session.commit()
    # Return nodes we already have — avoids post-commit lazy-load
    return [ApplicabilityNodeFlatOut.model_validate(n) for n in nodes]

import os
from datetime import date, datetime
from typing import Annotated, Dict, List, Optional, Tuple

from pydantic import BaseModel, ConfigDict, EmailStr, Field, StringConstraints, field_validator

from dz_fastapi.core.constants import (
    DEPTH_MONTHS_HISTORY_PRICE_FOR_ORDER,
    LIMIT_ORDER,
    MAX_LIGHT_NAME_LOCATION,
    MAX_NAME_CATEGORY,
    PERCENT_MIN_BALANS_FOR_ORDER,
)

EMAIL_NAME_ORDER = os.getenv("EMAIL_NAME_ANALYTIC")
TELEGRAM_TO = os.getenv("TELEGRAM_TO")


class AutoPartBase(BaseModel):
    brand_id: int
    oem_number: str
    name: str
    description: Optional[str] = None
    width: Optional[float] = None
    height: Optional[float] = None
    length: Optional[float] = None
    weight: Optional[float] = None
    purchase_price: Optional[float] = None
    retail_price: Optional[float] = None
    wholesale_price: Optional[float] = None
    multiplicity: int = Field(default=1, ge=1)
    minimum_balance: Optional[int] = None
    min_balance_auto: Optional[bool] = None
    min_balance_user: Optional[bool] = None
    comment: Optional[str] = None
    barcode: Optional[str] = None
    honest_sign_category: Optional[str] = None
    tnved_code: Optional[str] = None
    okpd2_code: Optional[str] = None
    certification_required: Optional[bool] = None
    eac_cert_number: Optional[str] = None
    eac_cert_url: Optional[str] = None
    eac_cert_valid_until: Optional[date] = None
    regulatory_source: Optional[str] = None
    applicability: Optional[str] = None


class AutoPartResponse(BaseModel):
    id: int
    brand_id: int
    oem_number: Optional[str]
    name: Optional[str]
    description: Optional[str] = None
    width: Optional[float] = None
    height: Optional[float] = None
    length: Optional[float] = None
    weight: Optional[float] = None
    purchase_price: Optional[float] = None
    retail_price: Optional[float] = None
    wholesale_price: Optional[float] = None
    multiplicity: int = Field(default=1, ge=1)
    minimum_balance: Optional[int] = None
    min_balance_auto: Optional[bool] = None
    min_balance_user: Optional[bool] = None
    comment: Optional[str] = None
    barcode: Optional[str] = None
    honest_sign_category: Optional[str] = None
    tnved_code: Optional[str] = None
    okpd2_code: Optional[str] = None
    certification_required: Optional[bool] = None
    eac_cert_number: Optional[str] = None
    eac_cert_url: Optional[str] = None
    eac_cert_valid_until: Optional[date] = None
    regulatory_source: Optional[str] = None
    applicability: Optional[str] = None
    partssoft_product_id: Optional[int] = None
    partssoft_product_updated_at: Optional[datetime] = None
    partssoft_synced_at: Optional[datetime] = None
    partssoft_payload: Dict = Field(default_factory=dict)
    photo_urls: List[str] = Field(default_factory=list)
    categories: List[str] = Field(default_factory=list)
    storage_locations: List[str] = Field(default_factory=list)

    model_config = ConfigDict(from_attributes=True)

    @field_validator("categories", mode="before")
    def get_category_names(cls, v):
        if v:
            return [category.name for category in v]
        return []

    @field_validator("storage_locations", mode="before")
    def get_storage_location_names(cls, v):
        if v:
            return [storage_location.name for storage_location in v]
        return []


class AutoPartLookupItem(BaseModel):
    id: int
    oem_number: str
    brand_id: int
    brand: str
    name: Optional[str] = None

    model_config = ConfigDict(from_attributes=True)


class AutoPartCreate(BaseModel):
    brand_id: int
    oem_number: str
    name: str
    description: Optional[str] = None
    width: Optional[float] = None
    height: Optional[float] = None
    length: Optional[float] = None
    weight: Optional[float] = None
    purchase_price: Optional[float] = None
    retail_price: Optional[float] = None
    wholesale_price: Optional[float] = None
    multiplicity: int = Field(default=1, ge=1)
    minimum_balance: Optional[int] = None
    min_balance_auto: Optional[bool] = None
    min_balance_user: Optional[bool] = None
    comment: Optional[str] = None
    barcode: Optional[str] = None
    honest_sign_category: Optional[str] = None
    tnved_code: Optional[str] = None
    okpd2_code: Optional[str] = None
    certification_required: Optional[bool] = None
    eac_cert_number: Optional[str] = None
    eac_cert_url: Optional[str] = None
    eac_cert_valid_until: Optional[date] = None
    regulatory_source: Optional[str] = None
    applicability: Optional[str] = None
    category_name: Optional[str] = None
    storage_location_name: Optional[str] = None
    # IDs-based M2M (используется в catalog API)
    category_ids: Optional[List[int]] = None
    storage_location_ids: Optional[List[int]] = None


class AutoPartCreatePriceList(BaseModel):
    oem_number: str
    brand: Optional[str] = None
    name: Optional[str] = None
    multiplicity: int = Field(default=1, ge=1)
    purchase_price: Optional[float] = None
    retail_price: Optional[float] = None
    wholesale_price: Optional[float] = None
    comment: Optional[str] = None
    model_config = ConfigDict(from_attributes=True)


class AutoPartCreateInDB(AutoPartBase):
    pass


class AutoPartUpdate(BaseModel):
    brand_id: Optional[int] = None
    name: Optional[str] = None
    oem_number: Optional[str] = None
    description: Optional[str] = None
    width: Optional[float] = None
    height: Optional[float] = None
    length: Optional[float] = None
    weight: Optional[float] = None
    purchase_price: Optional[float] = None
    retail_price: Optional[float] = None
    wholesale_price: Optional[float] = None
    multiplicity: Optional[int] = Field(default=None, ge=1)
    minimum_balance: Optional[int] = None
    min_balance_auto: Optional[bool] = None
    min_balance_user: Optional[bool] = None
    comment: Optional[str] = None
    barcode: Optional[str] = None
    honest_sign_category: Optional[str] = None
    tnved_code: Optional[str] = None
    okpd2_code: Optional[str] = None
    certification_required: Optional[bool] = None
    eac_cert_number: Optional[str] = None
    eac_cert_url: Optional[str] = None
    eac_cert_valid_until: Optional[date] = None
    regulatory_source: Optional[str] = None
    applicability: Optional[str] = None
    category_name: Optional[str] = None
    storage_location_name: Optional[str] = None
    # IDs-based M2M (используется в catalog API — заменяют весь список)
    category_ids: Optional[List[int]] = None
    storage_location_ids: Optional[List[int]] = None


class AutoPartUpdateInDB(AutoPartBase):
    pass


class AutoPartPricelist(BaseModel):
    brand: Optional[str] = None
    oem_number: str
    name: Optional[str] = None
    multiplicity: int = Field(default=1, ge=1)
    purchase_price: Optional[float] = None
    retail_price: Optional[float] = None
    wholesale_price: Optional[float] = None
    comment: Optional[str] = None
    model_config = ConfigDict(from_attributes=True)


class NotFoundPartResponse(BaseModel):
    record: Dict[str, str]
    error: str


class BulkUpdateResponse(BaseModel):
    updated_count: int
    not_found_parts: List[NotFoundPartResponse]


class AutopartOfferRow(BaseModel):
    autopart_id: int
    oem_number: str
    brand_name: Optional[str] = None
    name: Optional[str] = None
    provider_id: int
    provider_name: str
    provider_config_id: Optional[int] = None
    provider_config_name: Optional[str] = None
    price: float
    quantity: int
    multiplicity: int = Field(default=1, ge=1)
    min_delivery_day: Optional[int] = None
    max_delivery_day: Optional[int] = None
    pricelist_id: int
    pricelist_date: Optional[date] = None
    is_own_price: bool = False
    # Ставка НДС поставщика, %: 0 — без НДС.
    provider_vat_rate: float = 0.0
    # Тип цены поставщика (Wholesale/Retail/Cash) и способ доставки по умолчанию.
    provider_type_prices: Optional[str] = None
    provider_delivery_method: Optional[str] = None


class AutopartOwnStockRow(BaseModel):
    autopart_id: int
    oem_number: str
    brand_name: Optional[str] = None
    name: Optional[str] = None
    price: float
    quantity: int
    pricelist_id: int
    pricelist_date: Optional[date] = None
    is_requested_oem: bool = False
    # Кросс найден по данным сайта (не подтверждён в нашей системе кроссов)
    unverified_cross: bool = False


class OwnStockByOemsRequest(BaseModel):
    oems: List[str] = Field(default_factory=list)


class OwnStockByOemsResponse(BaseModel):
    rows: List[AutopartOwnStockRow] = Field(default_factory=list)


class PartPhotoLookupKey(BaseModel):
    brand: Optional[str] = None
    oem: str


class PartPhotoLookupRequest(BaseModel):
    items: List[PartPhotoLookupKey] = Field(default_factory=list, max_length=200)
    # Для позиций без фото в каталоге спросить фото у сайта (Parts-Soft)
    site: bool = False


class PartPhotoLookupRow(BaseModel):
    brand: Optional[str] = None
    oem: str
    autopart_id: Optional[int] = None
    name: Optional[str] = None
    photos: List[str] = Field(default_factory=list)


class PartPhotoLookupResponse(BaseModel):
    rows: List[PartPhotoLookupRow] = Field(default_factory=list)


class TurnoverFlagsRequest(BaseModel):
    ids: List[int] = Field(default_factory=list, max_length=500)


class TurnoverFlagOut(BaseModel):
    autopart_id: int
    is_top: bool = False
    is_market_opportunity: bool = False


class TurnoverFlagsResponse(BaseModel):
    flags: List[TurnoverFlagOut] = Field(default_factory=list)


class AutopartOffersResponse(BaseModel):
    oem_number: str
    offers: List[AutopartOfferRow] = Field(default_factory=list)
    historical_offers: List[AutopartOfferRow] = Field(default_factory=list)
    our_stock_rows: List[AutopartOwnStockRow] = Field(default_factory=list)
    # Есть ли позиция в нашей номенклатуре
    in_nomenclature: bool = False
    nomenclature_autopart_id: Optional[int] = None
    nomenclature_brand_name: Optional[str] = None
    nomenclature_name: Optional[str] = None


# ─── HonestSignCategory ─────────────────────────────────────────────────────


class HonestSignCategoryCreate(BaseModel):
    name: str = Field(min_length=1, max_length=200)
    code: Optional[str] = None
    description: Optional[str] = None


class HonestSignCategoryUpdate(BaseModel):
    name: Optional[str] = Field(default=None, min_length=1, max_length=200)
    code: Optional[str] = Field(default=None, max_length=50)
    description: Optional[str] = None


class HonestSignCategoryOut(BaseModel):
    id: int
    name: str
    code: Optional[str] = None
    description: Optional[str] = None
    autopart_count: int = 0
    model_config = ConfigDict(from_attributes=True)


# ─── ApplicabilityNode ───────────────────────────────────────────────────────


class ApplicabilityNodeCreate(BaseModel):
    name: str
    node_type: str = "other"  # vehicle | part | other
    parent_id: Optional[int] = None
    description: Optional[str] = None


class ApplicabilityNodeFlatOut(BaseModel):
    """Плоский (без детей) вариант — для flat-list и ответов assign."""

    id: int
    name: str
    node_type: str
    parent_id: Optional[int] = None
    description: Optional[str] = None
    model_config = ConfigDict(from_attributes=True)


class ApplicabilityNodeOut(ApplicabilityNodeFlatOut):
    """С рекурсивными детьми — используется
    только когда явно загружены selectinload."""

    children: List["ApplicabilityNodeOut"] = Field(default_factory=list)

    @field_validator("children", mode="before")
    def set_children(cls, v):
        if v is None:
            return []
        # If ORM returned an unloaded InstrumentedList — treat as empty
        try:
            return list(v)
        except Exception:
            return []


ApplicabilityNodeOut.model_rebuild()


# ─── Cross-numbers ──────────────────────────────────────────────────────────


class CrossCreate(BaseModel):
    cross_brand_id: int
    cross_oem_number: str
    is_bidirectional: bool = True
    priority: int = 100
    comment: Optional[str] = None


class CrossOut(BaseModel):
    id: int
    cross_brand_id: int
    cross_brand_name: Optional[str] = None
    cross_oem_number: str
    cross_autopart_id: Optional[int] = None
    is_bidirectional: bool = True
    priority: int = 100
    comment: Optional[str] = None
    model_config = ConfigDict(from_attributes=True)


class CrossAdminCreate(BaseModel):
    source_autopart_id: int
    cross_autopart_id: Optional[int] = None
    cross_brand_id: Optional[int] = None
    cross_oem_number: Optional[str] = None
    is_bidirectional: bool = True
    priority: int = 100
    comment: Optional[str] = None


class CrossAdminUpdate(BaseModel):
    source_autopart_id: Optional[int] = None
    cross_autopart_id: Optional[int] = None
    cross_brand_id: Optional[int] = None
    cross_oem_number: Optional[str] = None
    is_bidirectional: Optional[bool] = None
    priority: Optional[int] = None
    comment: Optional[str] = None


class CrossAdminOut(BaseModel):
    id: int
    source_autopart_id: int
    source_brand_id: Optional[int] = None
    source_brand_name: Optional[str] = None
    source_oem_number: str
    source_name: Optional[str] = None
    cross_brand_id: int
    cross_brand_name: Optional[str] = None
    cross_oem_number: str
    cross_autopart_id: Optional[int] = None
    cross_autopart_name: Optional[str] = None
    is_bidirectional: bool = True
    priority: int = 100
    comment: Optional[str] = None


class CrossGroupItemOut(BaseModel):
    autopart_id: int
    brand_id: int
    brand_name: Optional[str] = None
    oem_number: str
    name: Optional[str] = None


class CrossGroupOut(BaseModel):
    anchor_autopart_id: int
    anchor_brand_id: int
    anchor_brand_name: Optional[str] = None
    anchor_oem_number: str
    anchor_name: Optional[str] = None
    member_count: int = 0
    members: List[CrossGroupItemOut] = Field(default_factory=list)


class CrossImportResult(BaseModel):
    dry_run: bool = True
    total_groups: int = 0
    groups_with_pair: int = 0
    groups_linked: int = 0
    total_numbers: int = 0
    matched_numbers: int = 0
    unmatched_numbers: int = 0
    crosses_created: int = 0
    crosses_already_existed: int = 0
    crosses_skipped_invalid: int = 0
    unmatched_sample: List[str] = Field(default_factory=list)


class InvalidCrossCreate(BaseModel):
    invalid_autopart_id: Optional[int] = None
    invalid_brand_id: Optional[int] = None
    invalid_brand_name: Optional[str] = None
    invalid_oem_number: Optional[str] = None
    comment: Optional[str] = None


class InvalidCrossOut(BaseModel):
    id: int
    invalid_brand_id: Optional[int] = None
    invalid_brand_name: Optional[str] = None
    invalid_oem_number: str
    invalid_autopart_id: Optional[int] = None
    comment: Optional[str] = None
    model_config = ConfigDict(from_attributes=True)


class InvalidCrossAdminCreate(BaseModel):
    source_autopart_id: int
    invalid_brand_id: Optional[int] = None
    invalid_brand_name: Optional[str] = None
    invalid_oem_number: Optional[str] = None
    comment: Optional[str] = None


class InvalidCrossAdminUpdate(BaseModel):
    source_autopart_id: Optional[int] = None
    invalid_brand_id: Optional[int] = None
    invalid_brand_name: Optional[str] = None
    invalid_oem_number: Optional[str] = None
    comment: Optional[str] = None


class InvalidCrossAdminOut(BaseModel):
    id: int
    source_autopart_id: int
    source_brand_id: Optional[int] = None
    source_brand_name: Optional[str] = None
    source_oem_number: str
    source_name: Optional[str] = None
    invalid_brand_id: Optional[int] = None
    invalid_brand_name: Optional[str] = None
    invalid_oem_number: str
    invalid_autopart_id: Optional[int] = None
    invalid_autopart_name: Optional[str] = None
    comment: Optional[str] = None


# ─── Catalog list item (lighter than full response) ──────────────────────────


class AutoPartCatalogItem(BaseModel):
    id: int
    brand_id: int
    brand_name: Optional[str] = None
    oem_number: str
    name: str
    purchase_price: Optional[float] = None
    retail_price: Optional[float] = None
    wholesale_price: Optional[float] = None
    minimum_balance: Optional[int] = None
    min_balance_auto: Optional[bool] = None
    barcode: Optional[str] = None
    honest_sign_category: Optional[str] = None
    tnved_code: Optional[str] = None
    okpd2_code: Optional[str] = None
    certification_required: Optional[bool] = None
    eac_cert_number: Optional[str] = None
    eac_cert_url: Optional[str] = None
    eac_cert_valid_until: Optional[date] = None
    regulatory_source: Optional[str] = None
    applicability: Optional[str] = None
    partssoft_product_id: Optional[int] = None
    has_description: bool = False
    photo_count: int = 0
    primary_photo_url: Optional[str] = None
    # Наполненность карточки: сколько узлов применимости привязано и
    # сколько кроссов заведено. Имена узлов — первые несколько, для
    # подсказки: полный список смотрят в карточке товара.
    applicability_count: int = 0
    applicability_names: List[str] = Field(default_factory=list)
    cross_count: int = 0
    categories: List[str] = Field(default_factory=list)
    storage_locations: List[str] = Field(default_factory=list)
    stock_quantity: int = 0
    is_turnover_top: bool = False
    is_market_opportunity: bool = False
    turnover_score: Optional[float] = None
    recommended_order_qty: int = 0
    model_config = ConfigDict(from_attributes=True)

    @field_validator("categories", mode="before")
    def get_category_names(cls, v):
        if v:
            return [c.name for c in v]
        return []

    @field_validator("storage_locations", mode="before")
    def get_storage_location_names(cls, v):
        # Каталог собирает имена сам (из фактического остатка), поэтому
        # сюда приходит уже готовый список строк; объекты StorageLocation
        # принимаем тоже — для совместимости с прежними вызовами.
        if v:
            return [item if isinstance(item, str) else item.name for item in v]
        return []


class AutoPartCatalogResponse(BaseModel):
    items: List[AutoPartCatalogItem]
    total: int
    offset: int
    limit: int


class AutoPartPhotoOut(BaseModel):
    id: int
    url: str
    model_config = ConfigDict(from_attributes=True)


# ─── Full detail (with crosses) ─────────────────────────────────────────────


class AutopartAvailabilityOffer(BaseModel):
    """Одно предложение из свежего прайса поставщика."""

    provider_id: int
    provider_name: str
    provider_config_id: Optional[int] = None
    provider_config_name: Optional[str] = None
    price: float
    quantity: int
    min_delivery_day: Optional[int] = None
    max_delivery_day: Optional[int] = None
    pricelist_date: Optional[date] = None
    is_own_price: bool = False


class AutopartAvailabilityItem(BaseModel):
    """Сводка наличия по позиции: у нас и у поставщиков.

    Используется и для самой позиции, и для каждого её аналога, чтобы в
    одной табличке было видно, где товар есть и почём.
    """

    autopart_id: Optional[int] = None
    brand_name: Optional[str] = None
    oem_number: str
    name: Optional[str] = None
    own_quantity: int = 0
    storage_locations: List[str] = Field(default_factory=list)
    suppliers_count: int = 0
    supplier_quantity: int = 0
    best_price: Optional[float] = None
    # Заполняется только у аналогов.
    cross_id: Optional[int] = None
    is_bidirectional: Optional[bool] = None
    priority: Optional[int] = None


class AutopartTurnoverSummaryOut(BaseModel):
    """Сводка спроса: принятые строки заказов + движение остатка у
    поставщиков. Фактические отгрузки хранятся отдельно и будут заполнены,
    когда складской контур станет источником факта.
    """

    autopart_id: int
    sold_qty_30d: int = 0
    sold_qty_90d: int = 0
    daily_velocity_30d: float = 0.0
    daily_velocity_90d: float = 0.0
    order_count_30d: int = 0
    customer_count_90d: int = 0
    active_weeks_90d: int = 0
    shipped_qty_30d: Optional[int] = None
    shipped_qty_90d: Optional[int] = None
    shipments_data_available: bool = False
    supplier_count: int = 0
    min_purchase_price: Optional[float] = None
    avg_purchase_price: Optional[float] = None
    median_purchase_price: Optional[float] = None
    min_price_provider_id: Optional[int] = None
    min_price_provider_name: Optional[str] = None
    min_price_pricelist_date: Optional[date] = None
    price_vs_90d_pct: Optional[float] = None
    supplier_qty_trend_30d: Optional[float] = None
    trend_supplier_count: int = 0
    declining_supplier_count: int = 0
    supplier_trends: List[dict] = Field(default_factory=list)
    current_stock_qty: int = 0
    reserved_qty: int = 0
    free_stock_qty: int = 0
    in_transit_qty: int = 0
    open_backlog_qty: int = 0
    multiplicity: int = 1
    lead_time_days: Optional[float] = None
    safety_stock_days: int = 7
    target_stock_qty: int = 0
    recommended_order_qty: int = 0
    category_id: Optional[int] = None
    category_name: Optional[str] = None
    demand_score: float = 0.0
    market_score: float = 0.0
    price_score: float = 0.0
    recommendation_score: float = 0.0
    is_market_opportunity: bool = False
    turnover_percentile: Optional[float] = None
    is_top: bool = False
    updated_at: Optional[datetime] = None

    model_config = ConfigDict(from_attributes=True)


class AutopartTurnoverReportItem(BaseModel):
    """Строка отчёта «спрос + рынок + выгодная цена»."""

    autopart_id: int
    oem_number: str
    brand_name: Optional[str] = None
    name: Optional[str] = None
    sold_qty_30d: int = 0
    sold_qty_90d: int = 0
    daily_velocity_30d: float = 0.0
    daily_velocity_90d: float = 0.0
    order_count_30d: int = 0
    active_weeks_90d: int = 0
    supplier_count: int = 0
    min_purchase_price: Optional[float] = None
    avg_purchase_price: Optional[float] = None
    median_purchase_price: Optional[float] = None
    min_price_provider_name: Optional[str] = None
    min_price_pricelist_date: Optional[date] = None
    price_vs_90d_pct: Optional[float] = None
    supplier_qty_trend_30d: Optional[float] = None
    trend_supplier_count: int = 0
    declining_supplier_count: int = 0
    current_stock_qty: int = 0
    reserved_qty: int = 0
    free_stock_qty: int = 0
    in_transit_qty: int = 0
    open_backlog_qty: int = 0
    multiplicity: int = 1
    lead_time_days: Optional[float] = None
    target_stock_qty: int = 0
    recommended_order_qty: int = 0
    category_id: Optional[int] = None
    category_name: Optional[str] = None
    demand_score: float = 0.0
    market_score: float = 0.0
    price_score: float = 0.0
    recommendation_score: float = 0.0
    is_market_opportunity: bool = False
    turnover_percentile: Optional[float] = None
    is_top: bool = False


class AutopartTurnoverReportResponse(BaseModel):
    items: List[AutopartTurnoverReportItem] = Field(default_factory=list)
    total: int = 0
    offset: int = 0
    limit: int = 100
    updated_at: Optional[datetime] = None


class AutopartAvailabilityResponse(BaseModel):
    """Наличие позиции и её аналогов одним запросом.

    Закрывает два места: раскрывающуюся строку в списке номенклатуры и
    колонки наличия в таблице кросс-номеров карточки товара.
    """

    item: AutopartAvailabilityItem
    offers: List[AutopartAvailabilityOffer] = Field(default_factory=list)
    crosses: List[AutopartAvailabilityItem] = Field(default_factory=list)


class AutoPartDetailResponse(AutoPartResponse):
    brand_name: Optional[str] = None
    wholesale_price_pricelist: Optional[float] = None
    photos: List[AutoPartPhotoOut] = Field(default_factory=list)
    crosses: List[CrossOut] = Field(default_factory=list)
    honest_sign_categories: List[HonestSignCategoryOut] = Field(default_factory=list)
    applicability_nodes: List[ApplicabilityNodeFlatOut] = Field(default_factory=list)

    @field_validator("brand_name", mode="before")
    def get_brand_name(cls, v):
        if v is None:
            return None
        if hasattr(v, "name"):
            return v.name
        return str(v)


# ─── Storage location list item ─────────────────────────────────────────────


class StorageLocationOut(BaseModel):
    id: int
    name: str
    model_config = ConfigDict(from_attributes=True)


# Base schema with shared fields
class CategoryBase(BaseModel):
    name: str = Field(..., max_length=MAX_NAME_CATEGORY)
    comment: Optional[str] = None


# Schema for creating a new category
class CategoryCreate(CategoryBase):
    parent_id: Optional[int] = None


# Schema for updating an existing category
class CategoryUpdate(BaseModel):
    name: Optional[str] = Field(None, min_length=1, max_length=MAX_NAME_CATEGORY)
    comment: Optional[str] = None
    parent_id: Optional[int] = None


# Response schema
class CategoryResponse(CategoryBase):
    id: int
    name: str
    parent_id: Optional[int] = None
    children: Optional[List["CategoryResponse"]] = Field(default_factory=list)
    # autoparts: List['AutoPartResponse'] = Field(default_factory=list)

    model_config = ConfigDict(from_attributes=True)

    @field_validator("children", mode="before")
    def set_children(cls, v):
        if v is None:
            return []
        elif isinstance(v, list):
            return v
        else:
            return [v]


CategoryResponse.model_rebuild()

# StorageLocation Schemas


class StorageLocationBase(BaseModel):
    name: Annotated[
        str,
        StringConstraints(pattern="^[A-Z0-9 /]+$", max_length=MAX_LIGHT_NAME_LOCATION),
    ]
    location_type: Optional[str] = None  # shelf / pallet / bin / floor / other
    capacity: Optional[int] = None  # max SKUs (None = unlimited)
    warehouse_id: Optional[int] = None


class StorageLocationCreate(StorageLocationBase):
    pass


class StorageLocationUpdate(BaseModel):
    name: Annotated[
        Optional[str],
        StringConstraints(pattern="^[A-Z0-9 /]+$", max_length=MAX_LIGHT_NAME_LOCATION),
    ] = None
    location_type: Optional[str] = None
    capacity: Optional[int] = None
    warehouse_id: Optional[int] = None


class StorageLocationResponse(StorageLocationBase):
    id: int
    name: str
    location_type: Optional[str] = None
    capacity: Optional[int] = None
    warehouse_id: Optional[int] = None
    warehouse_name: Optional[str] = None
    system_code: Optional[str] = None
    is_system: bool = False
    autoparts: List[AutoPartResponse] = Field(default_factory=list)

    model_config = ConfigDict(from_attributes=True)


StorageLocationResponse.model_rebuild()
AutoPartResponse.model_rebuild()


class AutopartOrderRequest(BaseModel):
    budget_limit: int = Field(
        default=LIMIT_ORDER, gt=0, description="Максимальный бюджет для заказа"
    )
    months_back: int = Field(
        default=DEPTH_MONTHS_HISTORY_PRICE_FOR_ORDER,
        ge=1,
        description="Глубина поиска минимальной цены (в месяцах)",
    )
    email_to: EmailStr = Field(default=EMAIL_NAME_ORDER, description="Email получателя отчета")
    telegram_chat_id: str = Field(
        default=TELEGRAM_TO, description="Telegram чат для отправки отчета"
    )
    autoparts: Optional[Dict[int, Tuple[float, float]]] = Field(
        None,
        description="Автозапчасти с минимальным " "балансом и количеством для заказа",
    )
    threshold_percent: float = Field(
        default=PERCENT_MIN_BALANS_FOR_ORDER,
        gt=0,
        lt=1,
        description="Пороговый процент остатка для формирования заказа",
    )


class ConfirmedOffer(BaseModel):
    autoparts_id: int = Field(..., description="ID автозапчасти")
    supplier_id: int = Field(..., description="ID поставщика")
    supplier_name: str = Field(..., description="Название постащика")
    quantity: int = Field(..., gt=0, description="Заказываемое количество")
    price: float = Field(..., gt=0, description="Цена за единицу товара")
    total_cost: float = Field(..., gt=0, description="Общая стоимость позиции")
    historical_min_price: int = Field(..., gt=0, description="Исторически минимальная цена")


class AutopartUsageRow(BaseModel):
    label: str
    count: int


class AutopartDeleteCheck(BaseModel):
    can_delete: bool
    blockers: List[AutopartUsageRow] = Field(default_factory=list)
    will_remove: List[AutopartUsageRow] = Field(default_factory=list)

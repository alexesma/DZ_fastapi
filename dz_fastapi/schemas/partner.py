import re
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from typing import Any, Dict, List, Literal, Optional
from uuid import UUID

from pydantic import BaseModel, ConfigDict, EmailStr, Field, field_validator, model_validator

from dz_fastapi.models.inventory import StockLotRole
from dz_fastapi.schemas.autopart import AutoPartPricelist, AutoPartResponse
from dz_fastapi.services.dispatch_calendar import DispatchCalendar


def _split_order_emails(value):
    """Адреса, записанные в одном элементе через запятую или «;», разбиваем на отдельные."""
    if value is None or not isinstance(value, (list, tuple)):
        return value
    result: list[str] = []
    for item in value:
        if isinstance(item, str):
            parts = [part.strip() for part in re.split(r"[,;\s]+", item) if part.strip()]
            result.extend(parts)
        else:
            result.append(item)
    return result


class TypePrices(str, Enum):
    WHOLESALE = "Wholesale"
    RETAIL = "Retail"
    CASH = "Cash"


class ProviderDeliveryMethod(str, Enum):
    DELIVERED = "Delivered"
    SELF_PICKUP = "Self pickup"
    COURIER_FOOT = "Courier foot"
    COURIER_CAR = "Courier car"


class ProviderInventoryPolicy(str, Enum):
    ORIGINAL_GOODS = "original_goods"
    DRAGONZAP_MATERIAL = "dragonzap_material"
    MIXED = "mixed"


class SupplierResponseType(str, Enum):
    FILE = "file"
    TEXT = "text"


class SupplierResponseFileFormat(str, Enum):
    EXCEL = "excel"
    CSV = "csv"


class SupplierResponseFilePayloadType(str, Enum):
    RESPONSE = "response"
    DOCUMENT = "document"


class SupplierResponseValueAfterArticleType(str, Enum):
    NUMBER = "number"
    TEXT = "text"
    BOTH = "both"


class ClientBase(BaseModel):
    name: str
    type_prices: TypePrices = TypePrices.WHOLESALE
    email_contact: Optional[EmailStr] = None
    description: Optional[str] = None
    comment: Optional[str] = None
    label_name: Optional[str] = Field(default=None, max_length=255)

    @field_validator("label_name", mode="before")
    def blank_label_name_to_none(cls, v):
        if isinstance(v, str):
            v = v.strip()
        return v or None

    @field_validator("name", mode="before")
    def name_must_not_be_empty(cls, v):
        if not v.strip():
            raise ValueError("Name must not be empty")
        return v

    @field_validator("email_contact", mode="before")
    def validate_email_contact(cls, v):
        if v == "":
            return None
        return v


class ProviderBase(ClientBase):
    default_warehouse_id: Optional[int] = None
    email_incoming_price: Optional[EmailStr] = None
    inn: Optional[str] = Field(default=None, max_length=32)
    kpp: Optional[str] = Field(default=None, max_length=32)
    legal_name: Optional[str] = Field(default=None, max_length=512)
    legal_address: Optional[str] = None
    postal_address: Optional[str] = None
    company_type: Optional[str] = Field(default=None, max_length=128)
    phone: Optional[str] = Field(default=None, max_length=64)
    additional_phone: Optional[str] = Field(default=None, max_length=64)
    vat_rate: Optional[Decimal] = None
    bank_bik: Optional[str] = Field(default=None, max_length=32)
    bank_name: Optional[str] = Field(default=None, max_length=255)
    bank_city: Optional[str] = Field(default=None, max_length=255)
    bank_account: Optional[str] = Field(default=None, max_length=64)
    correspondent_account: Optional[str] = Field(default=None, max_length=64)
    credit_limit: Optional[Decimal] = None
    one_c_contract_name: Optional[str] = Field(default=None, max_length=255)
    one_c_contract_number: Optional[str] = Field(default=None, max_length=100)
    one_c_contract_date: Optional[date] = None
    one_c_contract_guid: Optional[str] = Field(default=None, max_length=36)
    is_own_price: Optional[bool] = False
    is_vat_payer: Optional[bool] = False
    autopurchase_blocked: Optional[bool] = False
    autopurchase_block_reason: Optional[str] = None
    inventory_policy: ProviderInventoryPolicy = ProviderInventoryPolicy.ORIGINAL_GOODS
    inventory_policy_note: Optional[str] = None
    order_schedule_days: Optional[List[str]] = None
    order_schedule_times: Optional[List[str]] = None
    order_schedule_enabled: Optional[bool] = None
    order_stub_enabled: bool = True
    order_stub_email: Optional[str] = Field(default=None, max_length=255)
    split_orders_by_pricelist: bool = False
    supplier_response_allow_shipping_docs: Optional[bool] = True
    supplier_response_allow_response_files: Optional[bool] = True
    supplier_response_allow_text_status: Optional[bool] = True
    supplier_response_filename_pattern: Optional[str] = None
    supplier_shipping_doc_filename_pattern: Optional[str] = None
    supplier_response_start_row: int = Field(default=1, ge=1)
    supplier_response_oem_col: Optional[int] = Field(default=None, ge=1)
    supplier_response_brand_col: Optional[int] = Field(default=None, ge=1)
    supplier_response_qty_col: Optional[int] = Field(default=None, ge=1)
    supplier_response_price_col: Optional[int] = Field(default=None, ge=1)
    supplier_response_comment_col: Optional[int] = Field(default=None, ge=1)
    supplier_response_status_col: Optional[int] = Field(default=None, ge=1)
    default_delivery_method: Optional[ProviderDeliveryMethod] = ProviderDeliveryMethod.DELIVERED
    # Рекламации/возвраты поставщику
    return_allowed: Optional[bool] = True
    return_window_days: Optional[int] = Field(default=None, ge=0)
    return_blocked_brands: Optional[List[str]] = None
    return_request_email: Optional[str] = None

    @field_validator("inn", "kpp", mode="before")
    def normalize_provider_tax_fields(cls, v):
        if v is None:
            return None
        value = str(v).strip()
        return value or None

    @field_validator("one_c_contract_guid", mode="before")
    @classmethod
    def normalize_one_c_contract_guid(cls, v):
        return str(UUID(str(v))) if v else None

    @field_validator("email_incoming_price", mode="before")
    def validate_email_incoming_price(cls, v):
        if v == "":
            return None
        return v

    @field_validator(
        "supplier_response_filename_pattern",
        "supplier_shipping_doc_filename_pattern",
        mode="before",
    )
    def normalize_supplier_response_patterns(cls, v):
        if v is None:
            return None
        value = str(v).strip()
        return value or None

    model_config = ConfigDict(from_attributes=True, validate_assignment=True)


class ProviderCreate(ProviderBase):
    pass


class ProviderUpdate(BaseModel):
    name: Optional[str] = None
    type_prices: Optional[TypePrices] = None
    default_warehouse_id: Optional[int] = None
    email_contact: Optional[EmailStr] = None
    description: Optional[str] = None
    comment: Optional[str] = None
    label_name: Optional[str] = Field(default=None, max_length=255)

    @field_validator("label_name", mode="before")
    def blank_label_name_to_none(cls, v):
        if isinstance(v, str):
            v = v.strip()
        return v or None
    email_incoming_price: Optional[EmailStr] = None
    inn: Optional[str] = Field(default=None, max_length=32)
    kpp: Optional[str] = Field(default=None, max_length=32)
    legal_name: Optional[str] = Field(default=None, max_length=512)
    legal_address: Optional[str] = None
    postal_address: Optional[str] = None
    company_type: Optional[str] = Field(default=None, max_length=128)
    phone: Optional[str] = Field(default=None, max_length=64)
    additional_phone: Optional[str] = Field(default=None, max_length=64)
    vat_rate: Optional[Decimal] = None
    bank_bik: Optional[str] = Field(default=None, max_length=32)
    bank_name: Optional[str] = Field(default=None, max_length=255)
    bank_city: Optional[str] = Field(default=None, max_length=255)
    bank_account: Optional[str] = Field(default=None, max_length=64)
    correspondent_account: Optional[str] = Field(default=None, max_length=64)
    credit_limit: Optional[Decimal] = None
    one_c_contract_name: Optional[str] = Field(default=None, max_length=255)
    one_c_contract_number: Optional[str] = Field(default=None, max_length=100)
    one_c_contract_date: Optional[date] = None
    one_c_contract_guid: Optional[str] = Field(default=None, max_length=36)

    @field_validator("one_c_contract_guid", mode="before")
    @classmethod
    def normalize_one_c_contract_guid(cls, v):
        return str(UUID(str(v))) if v else None
    is_virtual: Optional[bool] = None
    is_own_price: Optional[bool] = None
    is_vat_payer: Optional[bool] = None
    autopurchase_blocked: Optional[bool] = None
    autopurchase_block_reason: Optional[str] = None
    inventory_policy: Optional[ProviderInventoryPolicy] = None
    inventory_policy_note: Optional[str] = None
    order_schedule_days: Optional[List[str]] = None
    order_schedule_times: Optional[List[str]] = None
    order_schedule_enabled: Optional[bool] = None
    order_stub_enabled: Optional[bool] = None
    order_stub_email: Optional[str] = Field(default=None, max_length=255)
    split_orders_by_pricelist: Optional[bool] = None
    supplier_response_allow_shipping_docs: Optional[bool] = None
    supplier_response_allow_response_files: Optional[bool] = None
    supplier_response_allow_text_status: Optional[bool] = None
    supplier_response_filename_pattern: Optional[str] = None
    supplier_shipping_doc_filename_pattern: Optional[str] = None
    supplier_response_start_row: Optional[int] = Field(default=None, ge=1)
    supplier_response_oem_col: Optional[int] = Field(default=None, ge=1)
    supplier_response_brand_col: Optional[int] = Field(default=None, ge=1)
    supplier_response_qty_col: Optional[int] = Field(default=None, ge=1)
    supplier_response_price_col: Optional[int] = Field(default=None, ge=1)
    supplier_response_comment_col: Optional[int] = Field(default=None, ge=1)
    supplier_response_status_col: Optional[int] = Field(default=None, ge=1)
    default_delivery_method: Optional[ProviderDeliveryMethod] = None
    return_allowed: Optional[bool] = None
    return_window_days: Optional[int] = Field(default=None, ge=0)
    return_blocked_brands: Optional[List[str]] = None
    return_request_email: Optional[str] = None

    @field_validator("email_contact", "email_incoming_price", mode="before")
    def empty_to_none(cls, v):
        if v == "":
            return None
        return v

    @field_validator("inn", "kpp", mode="before")
    def normalize_update_provider_tax_fields(cls, v):
        if v is None:
            return None
        value = str(v).strip()
        return value or None

    @field_validator(
        "supplier_response_filename_pattern",
        "supplier_shipping_doc_filename_pattern",
        mode="before",
    )
    def normalize_update_supplier_response_patterns(cls, v):
        if v is None:
            return None
        value = str(v).strip()
        return value or None


class CustomerBase(ClientBase):
    order_reply_mode: Optional[Literal["standard", "received", "manual"]] = None
    dispatch_calendar: Optional[DispatchCalendar] = None
    company_profile_id: Optional[int] = None
    legal_name: Optional[str] = Field(default=None, max_length=512)
    one_c_contract_name: Optional[str] = Field(default=None, max_length=255)
    one_c_contract_number: Optional[str] = Field(default=None, max_length=100)
    one_c_contract_date: Optional[date] = None
    one_c_contract_guid: Optional[str] = Field(default=None, max_length=36)

    @field_validator("one_c_contract_guid", mode="before")
    @classmethod
    def normalize_customer_contract_guid(cls, v):
        return str(UUID(str(v))) if v else None

    @field_validator(
        "one_c_contract_name",
        "one_c_contract_number",
        "one_c_contract_date",
        mode="before",
    )
    @classmethod
    def blank_customer_contract_field(cls, v):
        # Пустое поле формы — «не задано», а не ошибка разбора даты.
        return None if isinstance(v, str) and not v.strip() else v

    email_outgoing_price: Optional[EmailStr] = None
    inn: Optional[str] = Field(default=None, max_length=32)
    kpp: Optional[str] = Field(default=None, max_length=32)
    legal_address: Optional[str] = None
    postal_address: Optional[str] = None
    company_type: Optional[str] = Field(default=None, max_length=128)
    phone: Optional[str] = Field(default=None, max_length=64)
    additional_phone: Optional[str] = Field(default=None, max_length=64)
    vat_rate: Optional[Decimal] = Field(default=None, ge=0)
    bank_bik: Optional[str] = Field(default=None, max_length=32)
    bank_name: Optional[str] = Field(default=None, max_length=255)
    bank_city: Optional[str] = Field(default=None, max_length=255)
    bank_account: Optional[str] = Field(default=None, max_length=64)
    correspondent_account: Optional[str] = Field(default=None, max_length=64)
    registration_source: Optional[str] = Field(default=None, max_length=128)
    credit_control_mode: str = Field(default="off")
    credit_limit: Optional[Decimal] = Field(default=None, ge=0)
    payment_terms_days: int = Field(default=0, ge=0)
    # Рекламации: наш срок приёма возврата от клиента (дней от отгрузки)
    return_window_days: Optional[int] = Field(default=None, ge=0)

    @field_validator("email_outgoing_price", mode="before")
    def validate_email_outgoing_price(cls, v):
        if v == "":
            return None
        return v

    @field_validator("inn", "kpp", mode="before")
    def normalize_customer_tax_fields(cls, v):
        if v is None:
            return None
        value = str(v).strip()
        return value or None

    @field_validator(
        "legal_name",
        "legal_address",
        "postal_address",
        "company_type",
        "phone",
        "additional_phone",
        "bank_bik",
        "bank_name",
        "bank_city",
        "bank_account",
        "correspondent_account",
        "registration_source",
        mode="before",
    )
    def normalize_customer_address_fields(cls, v):
        if v is None:
            return None
        value = str(v).strip()
        return value or None

    @field_validator("credit_control_mode", mode="before")
    def normalize_credit_control_mode(cls, v):
        value = str(v or "off").strip().lower()
        if value not in {"off", "warn", "block"}:
            raise ValueError("credit_control_mode must be off, warn or block")
        return value

    model_config = ConfigDict(from_attributes=True, validate_assignment=True)


class CustomerCreate(CustomerBase):
    pass


class CustomerUpdate(CustomerBase):
    pass


class PriceListAutoPartAssociationResponse(BaseModel):
    autopart: AutoPartResponse
    quantity: int
    price: float
    multiplicity: int = 1
    tnved_code: Optional[str] = None
    okpd2_code: Optional[str] = None
    certification_required: Optional[bool] = None
    eac_cert_number: Optional[str] = None
    eac_cert_url: Optional[str] = None
    model_config = ConfigDict(from_attributes=True)


class PriceListAutoPartAssociationCreate(BaseModel):
    autopart: AutoPartPricelist
    quantity: int
    price: float
    multiplicity: int = 1
    tnved_code: Optional[str] = None
    okpd2_code: Optional[str] = None
    certification_required: Optional[bool] = None
    eac_cert_number: Optional[str] = None
    eac_cert_url: Optional[str] = None
    model_config = ConfigDict(from_attributes=True)


class CustomerPriceListAutoPartAssociationResponse(PriceListAutoPartAssociationResponse):
    pass


class PriceListBase(BaseModel):
    date: Optional[date] = None
    provider_id: int
    provider_config_id: Optional[int] = None
    is_active: bool = True


class PriceListCreate(PriceListBase):
    provider_id: int
    provider_config_id: int
    autoparts: List[PriceListAutoPartAssociationCreate] = []


class PriceListUpdate(PriceListBase):
    provider_id: Optional[int] = None
    provider_config_id: Optional[int] = None
    autoparts: Optional[List[PriceListAutoPartAssociationCreate]] = None


class PriceListDeleteRequest(BaseModel):
    pricelist_ids: List[int]


class ProviderMinimalResponse(BaseModel):
    id: int
    name: str
    model_config = ConfigDict(from_attributes=True)


class PriceListResponse(BaseModel):
    id: int
    date: Optional[date]
    provider: ProviderMinimalResponse
    provider_config_id: Optional[int]
    autoparts: List[PriceListAutoPartAssociationResponse] = Field(default_factory=list)
    stats: Optional["PriceListProcessStats"] = None
    model_config = ConfigDict(from_attributes=True)


class PriceListProcessStats(BaseModel):
    rows_total: int
    rows_clean: int
    rows_deduplicated: int
    rows_removed: int
    rows_dedup_removed: int
    # Округлённые остатки: единичные — норма, массовые означают, что у
    # поставщика перепутаны колонки цены и количества.
    rows_quantity_rounded: int = 0
    quantity_rows_checked: int = 0
    quantity_rounded_share: float = 0.0


class ProviderPricelistIntakeProblem(BaseModel):
    """Почему конфигурация поставщика осталась без прайса.

    Собирается из журнала запусков, чтобы сотрудник видел причину в
    карточке поставщика, а не искал её запросами к базе.
    """

    provider_config_id: int
    config_name: Optional[str] = None
    outcome: str
    message: str
    detected_at: Optional[datetime] = None
    emails_seen: int = 0
    emails_matched: int = 0
    skipped_old_uid: int = 0
    filename_pattern: Optional[str] = None
    subject_pattern: Optional[str] = None
    rounding_warning: Optional[str] = None
    rounding_detected_at: Optional[datetime] = None


class PriceListSummary(BaseModel):
    id: int
    date: date
    num_positions: int
    provider_config_id: Optional[int] = None
    model_config = ConfigDict(from_attributes=True)


class PriceListPaginationResponse(BaseModel):
    total_count: int
    skip: int
    limit: int
    pricelists: List[PriceListSummary]


class CustomerPriceListBase(BaseModel):
    date: Optional[date] = None
    customer_id: int
    is_active: bool = True


class CustomerPriceListUpdate(BaseModel):
    date: Optional[date] = None
    is_active: Optional[bool] = None
    autoparts: Optional[List[CustomerPriceListAutoPartAssociationResponse]] = None


class CustomerMinimalResponse(BaseModel):
    id: int
    name: str
    model_config = ConfigDict(from_attributes=True)


class CustomerPriceListResponse(CustomerPriceListBase):
    id: int
    date: date
    customer_id: int
    autoparts: List["AutoPartInPricelist"]
    # Итоговое число позиций: позволяет не возвращать весь список
    # autoparts (на больших прайсах это десятки мегабайт JSON).
    positions_count: Optional[int] = None
    generation_status: Optional[str] = None
    generated_at: Optional[datetime] = None
    artifact_filename: Optional[str] = None
    generation_summary: Dict[str, Any] = Field(default_factory=dict)
    model_config = ConfigDict(from_attributes=True)


class ProviderResponse(ProviderBase):
    id: int
    default_warehouse_name: Optional[str] = None
    price_lists: List[PriceListResponse] = []
    model_config = ConfigDict(from_attributes=True)


class ProviderInventoryRoleRuleBase(BaseModel):
    autopart_id: int = Field(gt=0)
    inventory_role: StockLotRole
    reason: Optional[str] = Field(default=None, max_length=1000)
    is_active: bool = True

    @field_validator("inventory_role")
    @classmethod
    def validate_inventory_role(cls, value: StockLotRole) -> StockLotRole:
        if value == StockLotRole.DRAGONZAP_FINISHED:
            raise ValueError("Готовая продукция DragonZap создаётся только выпуском")
        return value

    @field_validator("reason", mode="before")
    @classmethod
    def normalize_reason(cls, value):
        normalized = str(value or "").strip()
        return normalized or None


class ProviderInventoryRoleRuleCreate(ProviderInventoryRoleRuleBase):
    pass


class ProviderInventoryRoleRuleUpdate(BaseModel):
    inventory_role: Optional[StockLotRole] = None
    reason: Optional[str] = Field(default=None, max_length=1000)
    is_active: Optional[bool] = None

    @field_validator("inventory_role")
    @classmethod
    def validate_inventory_role(cls, value: Optional[StockLotRole]):
        if value == StockLotRole.DRAGONZAP_FINISHED:
            raise ValueError("Готовая продукция DragonZap создаётся только выпуском")
        return value

    @field_validator("reason", mode="before")
    @classmethod
    def normalize_reason(cls, value):
        if value is None:
            return None
        return str(value).strip() or None


class ProviderInventoryRoleRuleOut(ProviderInventoryRoleRuleBase):
    id: int
    provider_id: int
    autopart_oem: str
    autopart_brand: Optional[str] = None
    autopart_name: Optional[str] = None
    created_by_name: Optional[str] = None
    updated_by_name: Optional[str] = None
    created_at: datetime
    updated_at: datetime

    model_config = ConfigDict(from_attributes=True)


class ProviderExternalReferenceBase(BaseModel):
    source_system: str
    external_supplier_id: Optional[int] = None
    external_supplier_name: Optional[str] = None
    is_active: bool = True


class ProviderExternalReferenceCreate(ProviderExternalReferenceBase):
    pass


class ProviderExternalReferenceUpdate(BaseModel):
    source_system: Optional[str] = None
    external_supplier_id: Optional[int] = None
    external_supplier_name: Optional[str] = None
    is_active: Optional[bool] = None


class ProviderExternalReferenceOut(ProviderExternalReferenceBase):
    id: int
    provider_id: int
    last_synced_at: Optional[datetime] = None
    created_at: datetime
    updated_at: datetime

    model_config = ConfigDict(from_attributes=True)


class CustomerExternalReferenceBase(BaseModel):
    source_system: str
    external_customer_id: Optional[int] = None
    external_customer_name: Optional[str] = None
    external_classification: Dict[str, Any] = Field(default_factory=dict)
    external_payload: Dict[str, Any] = Field(default_factory=dict)
    last_synced_at: Optional[datetime] = None
    is_active: bool = True
    is_verified: bool = True
    match_basis: Optional[str] = None


class CustomerExternalReferenceCreate(CustomerExternalReferenceBase):
    pass


class CustomerExternalReferenceUpdate(BaseModel):
    source_system: Optional[str] = None
    external_customer_id: Optional[int] = None
    external_customer_name: Optional[str] = None
    is_active: Optional[bool] = None
    is_verified: Optional[bool] = None
    match_basis: Optional[str] = None


class CustomerExternalReferenceOut(CustomerExternalReferenceBase):
    id: int
    customer_id: int
    created_at: datetime
    updated_at: datetime

    model_config = ConfigDict(from_attributes=True)


class CustomerReclamationEmailCreate(BaseModel):
    email: EmailStr
    comment: Optional[str] = Field(default=None, max_length=255)


class CustomerReclamationEmailOut(BaseModel):
    id: int
    customer_id: int
    email: str
    comment: Optional[str] = None

    model_config = ConfigDict(from_attributes=True)


class CustomerResponse(CustomerBase):
    id: int
    customer_price_lists: List[CustomerPriceListResponse] = []
    pricelist_configs: List["CustomerPriceListConfigSummary"] = Field(default_factory=list)
    model_config = ConfigDict(from_attributes=True)

    @field_validator("pricelist_configs", mode="before")
    def normalize_pricelist_configs(cls, v):
        if v is None:
            return []
        return v


class ProviderMergeRequest(BaseModel):
    source_provider_id: int


class ProviderMergeResponse(BaseModel):
    merged: bool
    source_provider_id: int
    target_provider_id: int


class CustomerMergeRequest(BaseModel):
    source_customer_id: int


class CustomerMergeResponse(BaseModel):
    merged: bool
    source_customer_id: int
    target_customer_id: int


class CustomerPriceListResponseShort(BaseModel):
    id: int
    date: date
    # None — количество не считалось (старые прайсы)
    autoparts_count: Optional[int] = None
    model_config = ConfigDict(from_attributes=True)


class CustomerResponseShort(BaseModel):
    order_reply_mode: Optional[Literal["standard", "received", "manual"]] = None
    dispatch_calendar: Optional[DispatchCalendar] = None
    id: int
    name: str
    legal_name: Optional[str] = None
    email_outgoing_price: Optional[EmailStr] = None
    inn: Optional[str] = None
    kpp: Optional[str] = None
    legal_address: Optional[str] = None
    postal_address: Optional[str] = None
    company_type: Optional[str] = None
    phone: Optional[str] = None
    additional_phone: Optional[str] = None
    vat_rate: Optional[Decimal] = None
    bank_bik: Optional[str] = None
    bank_name: Optional[str] = None
    bank_city: Optional[str] = None
    bank_account: Optional[str] = None
    correspondent_account: Optional[str] = None
    registration_source: Optional[str] = None
    type_prices: TypePrices = TypePrices.WHOLESALE
    email_contact: Optional[EmailStr] = None
    description: Optional[str] = None
    comment: Optional[str] = None
    label_name: Optional[str] = None
    credit_control_mode: str = "off"
    credit_limit: Optional[Decimal] = None
    payment_terms_days: int = 0
    return_window_days: Optional[int] = None
    external_references: List[CustomerExternalReferenceOut] = Field(default_factory=list)
    customer_price_lists: List[CustomerPriceListResponseShort] = []

    @field_validator("name", mode="before")
    def name_must_not_be_empty(cls, v):
        if not v.strip():
            raise ValueError("Name must not be empty")
        return v

    @field_validator("email_contact", mode="before")
    def validate_email_contact(cls, v):
        if v == "":
            return None
        return v

    @field_validator("email_outgoing_price", mode="before")
    def validate_email_outgoing_price(cls, v):
        if v == "":
            return None
        return v

    model_config = ConfigDict(from_attributes=True)


class CustomerListSummary(BaseModel):
    id: int
    name: str
    email_outgoing_price: Optional[EmailStr] = None
    inn: Optional[str] = None
    kpp: Optional[str] = None
    type_prices: TypePrices = TypePrices.WHOLESALE
    email_contact: Optional[EmailStr] = None
    price_lists_count: int = 0
    pricelist_configs_count: int = 0
    pricelist_sources_count: int = 0

    model_config = ConfigDict(from_attributes=True)


class PaginatedCustomersResponse(BaseModel):
    items: List[CustomerListSummary]
    page: int
    page_size: int
    total: int
    pages: int


class ProviderPriceListExcludePosition(BaseModel):
    """Catalogue position excluded from a provider price list.

    The browser uses a numeric catalogue id in its Select control, while
    historical JSON rows store that id as a string.  Accept both forms; the
    endpoint canonicalises the value before persisting it.
    """

    autopart_id: Optional[int | str] = None
    brand: str = ""
    oem: str = ""
    name: str = ""


class ProviderPriceListConfigBase(BaseModel):
    incoming_email_account_id: Optional[int] = Field(default=None, ge=1)
    start_row: int
    oem_col: int
    name_col: Optional[int] = None
    brand_col: Optional[int] = None
    multiplicity_col: Optional[int] = None
    qty_col: int
    price_col: int
    # Обязательные реквизиты прайса: их передают не все поставщики,
    # поэтому колонки необязательные и без них приём не меняется.
    tnved_col: Optional[int] = None
    okpd2_col: Optional[int] = None
    honest_sign_col: Optional[int] = None
    eac_cert_col: Optional[int] = None
    eac_cert_url_col: Optional[int] = None
    filename_pattern: Optional[str] = None
    name_price: Optional[str] = None
    name_mail: Optional[str] = None
    file_url: Optional[str] = None
    order_email_subject: Optional[str] = Field(default=None, max_length=255)
    order_email_to: Optional[str] = Field(default=None, max_length=500)
    order_emails: List[EmailStr] = Field(default_factory=list)

    @field_validator("order_emails", mode="before")
    @classmethod
    def _split_emails(cls, value):
        return _split_order_emails(value)
    min_price: Optional[float] = None
    max_price: Optional[float] = None
    min_quantity: Optional[int] = None
    max_quantity: Optional[int] = None
    exclude_positions: List[ProviderPriceListExcludePosition] = Field(
        default_factory=list
    )
    excluded_brands: List[str] = Field(default_factory=list)
    mailing_included_brands: List[str] = Field(default_factory=list)
    max_days_without_update: Optional[int] = Field(default=3, ge=0)
    min_delivery_day: Optional[int] = Field(default=1, ge=0)
    max_delivery_day: Optional[int] = Field(default=3, ge=0)
    is_active: bool = True
    use_for_order_insights: bool = False
    autopurchase_blocked: bool = False
    autopurchase_block_reason: Optional[str] = None


class ProviderPriceListConfigCreate(ProviderPriceListConfigBase):
    pass


class ProviderPriceListConfigUpdate(BaseModel):
    incoming_email_account_id: Optional[int] = Field(default=None, ge=1)
    start_row: Optional[int] = Field(default=None, ge=0)
    oem_col: Optional[int] = Field(default=None, ge=0)
    name_col: Optional[int] = Field(default=None, ge=0)
    brand_col: Optional[int] = Field(default=None, ge=0)
    multiplicity_col: Optional[int] = Field(default=None, ge=0)
    qty_col: Optional[int] = Field(default=None, ge=0)
    price_col: Optional[int] = Field(default=None, ge=0)
    tnved_col: Optional[int] = Field(default=None, ge=0)
    okpd2_col: Optional[int] = Field(default=None, ge=0)
    honest_sign_col: Optional[int] = Field(default=None, ge=0)
    eac_cert_col: Optional[int] = Field(default=None, ge=0)
    eac_cert_url_col: Optional[int] = Field(default=None, ge=0)
    filename_pattern: Optional[str] = None
    name_price: Optional[str] = None
    name_mail: Optional[str] = None
    file_url: Optional[str] = None
    order_email_subject: Optional[str] = Field(default=None, max_length=255)
    order_email_to: Optional[str] = Field(default=None, max_length=500)
    order_emails: Optional[List[EmailStr]] = None

    @field_validator("order_emails", mode="before")
    @classmethod
    def _split_emails(cls, value):
        return _split_order_emails(value)
    min_price: Optional[float] = None
    max_price: Optional[float] = None
    min_quantity: Optional[int] = None
    max_quantity: Optional[int] = None
    exclude_positions: Optional[List[ProviderPriceListExcludePosition]] = None
    excluded_brands: Optional[List[str]] = None
    mailing_included_brands: Optional[List[str]] = None
    max_days_without_update: Optional[int] = Field(default=None, ge=0)
    min_delivery_day: Optional[int] = Field(default=None, ge=0)
    max_delivery_day: Optional[int] = Field(default=None, ge=0)
    is_active: Optional[bool] = None
    use_for_order_insights: Optional[bool] = None
    autopurchase_blocked: Optional[bool] = None
    autopurchase_block_reason: Optional[str] = None


class ProviderPriceListConfigResponse(ProviderPriceListConfigBase):
    id: int
    provider_id: int
    stale_override_until: Optional[datetime] = None
    model_config = ConfigDict(from_attributes=True)


def _normalize_email_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        raw_values = [value]
    elif isinstance(value, (list, tuple, set)):
        raw_values = list(value)
    else:
        raw_values = [value]
    result: list[str] = []
    seen: set[str] = set()
    for raw in raw_values:
        for item in str(raw or "").split(","):
            cleaned = item.strip().lower()
            if not cleaned or cleaned in seen:
                continue
            seen.add(cleaned)
            result.append(cleaned)
    return result


def _normalize_string_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        raw_values = [value]
    elif isinstance(value, (list, tuple, set)):
        raw_values = list(value)
    else:
        raw_values = [value]
    result: list[str] = []
    seen: set[str] = set()
    for raw in raw_values:
        for item in str(raw or "").split(","):
            cleaned = item.strip()
            if not cleaned:
                continue
            marker = cleaned.casefold()
            if marker in seen:
                continue
            seen.add(marker)
            result.append(cleaned)
    return result


_CELL_REF_RE = re.compile(r"^\s*([A-Za-z]+)\s*([0-9]+)\s*$")


def _normalize_cell_reference(value: Any) -> Optional[str]:
    if value is None:
        return None
    text = str(value).strip().upper()
    if not text:
        return None
    match = _CELL_REF_RE.fullmatch(text)
    if match is None:
        raise ValueError("Cell reference must be in A1 format (for example: A1, B3, AA12)")
    return f"{match.group(1)}{int(match.group(2))}"


class SupplierResponseConfigBase(BaseModel):
    name: str = Field(min_length=1, max_length=255)
    is_active: bool = True
    inbox_email_account_id: Optional[int] = Field(default=None, ge=1)
    sender_emails: List[str] = Field(default_factory=list)
    response_type: SupplierResponseType = SupplierResponseType.FILE
    process_shipping_docs: bool = True
    auto_confirm_unmentioned_items: bool = False
    auto_confirm_after_minutes: Optional[int] = Field(default=None, ge=1)
    auto_confirm_grace_minutes: Optional[int] = Field(default=None, ge=0)
    file_format: Optional[SupplierResponseFileFormat] = None
    file_payload_type: SupplierResponseFilePayloadType = SupplierResponseFilePayloadType.RESPONSE
    subject_pattern: Optional[str] = None
    filename_pattern: Optional[str] = None
    shipping_doc_filename_pattern: Optional[str] = None
    start_row: int = Field(default=1, ge=1)
    oem_col: Optional[int] = Field(default=None, ge=1)
    oem_col_regex: Optional[str] = None
    brand_col: Optional[int] = Field(default=None, ge=1)
    name_col: Optional[int] = Field(default=None, ge=1)
    fixed_brand_name: Optional[str] = None
    brand_priority_list: List[str] = Field(default_factory=list)
    brand_from_name_regex: Optional[str] = None
    qty_col: Optional[int] = Field(default=None, ge=1)
    status_col: Optional[int] = Field(default=None, ge=1)
    comment_col: Optional[int] = Field(default=None, ge=1)
    price_col: Optional[int] = Field(default=None, ge=1)
    document_number_col: Optional[int] = Field(default=None, ge=1)
    document_date_col: Optional[int] = Field(default=None, ge=1)
    document_number_cell: Optional[str] = None
    document_date_cell: Optional[str] = None
    document_meta_cell: Optional[str] = None
    gtd_col: Optional[int] = Field(default=None, ge=1)
    country_code_col: Optional[int] = Field(default=None, ge=1)
    country_name_col: Optional[int] = Field(default=None, ge=1)
    total_price_with_vat_col: Optional[int] = Field(default=None, ge=1)
    confirm_keywords: List[str] = Field(
        default_factory=lambda: [
            "в наличии",
            "есть",
            "отгружаем",
            "собрали",
            "да",
        ]
    )
    reject_keywords: List[str] = Field(
        default_factory=lambda: [
            "нет",
            "0",
            "отсутствует",
            "не можем",
            "снято с производства",
        ]
    )
    value_after_article_type: SupplierResponseValueAfterArticleType = (
        SupplierResponseValueAfterArticleType.BOTH
    )

    @field_validator(
        "subject_pattern",
        "filename_pattern",
        "shipping_doc_filename_pattern",
        "brand_from_name_regex",
        mode="before",
    )
    def normalize_patterns(cls, v):
        if v is None:
            return None
        value = str(v).strip()
        return value or None

    @field_validator("name", mode="before")
    def normalize_name(cls, v):
        return str(v or "").strip()

    @field_validator("sender_emails", mode="before")
    def normalize_sender_emails(cls, v):
        return _normalize_email_list(v)

    @field_validator("confirm_keywords", "reject_keywords", mode="before")
    def normalize_keyword_lists(cls, v):
        return _normalize_string_list(v)

    @field_validator("brand_priority_list", mode="before")
    def normalize_brand_priority_list(cls, v):
        return _normalize_string_list(v)

    @field_validator("fixed_brand_name", mode="before")
    def normalize_fixed_brand_name(cls, v):
        if v is None:
            return None
        value = str(v).strip()
        return value or None

    @field_validator(
        "document_number_cell",
        "document_date_cell",
        "document_meta_cell",
        mode="before",
    )
    def normalize_document_cell_refs(cls, v):
        return _normalize_cell_reference(v)

    @field_validator("brand_from_name_regex")
    def validate_brand_from_name_regex(cls, v):
        if v is None:
            return None
        try:
            re.compile(v)
        except re.error as exc:
            raise ValueError(f"Invalid brand_from_name_regex: {exc}") from exc
        return v


class SupplierResponseConfigCreate(SupplierResponseConfigBase):
    pass


class SupplierResponseConfigUpdate(BaseModel):
    name: Optional[str] = Field(default=None, min_length=1, max_length=255)
    is_active: Optional[bool] = None
    inbox_email_account_id: Optional[int] = Field(default=None, ge=1)
    sender_emails: Optional[List[str]] = None
    response_type: Optional[SupplierResponseType] = None
    process_shipping_docs: Optional[bool] = None
    auto_confirm_unmentioned_items: Optional[bool] = None
    auto_confirm_after_minutes: Optional[int] = Field(default=None, ge=1)
    auto_confirm_grace_minutes: Optional[int] = Field(default=None, ge=0)
    file_format: Optional[SupplierResponseFileFormat] = None
    file_payload_type: Optional[SupplierResponseFilePayloadType] = None
    subject_pattern: Optional[str] = None
    filename_pattern: Optional[str] = None
    shipping_doc_filename_pattern: Optional[str] = None
    start_row: Optional[int] = Field(default=None, ge=1)
    oem_col: Optional[int] = Field(default=None, ge=1)
    oem_col_regex: Optional[str] = None
    brand_col: Optional[int] = Field(default=None, ge=1)
    name_col: Optional[int] = Field(default=None, ge=1)
    fixed_brand_name: Optional[str] = None
    brand_priority_list: Optional[List[str]] = None
    brand_from_name_regex: Optional[str] = None
    qty_col: Optional[int] = Field(default=None, ge=1)
    status_col: Optional[int] = Field(default=None, ge=1)
    comment_col: Optional[int] = Field(default=None, ge=1)
    price_col: Optional[int] = Field(default=None, ge=1)
    document_number_col: Optional[int] = Field(default=None, ge=1)
    document_date_col: Optional[int] = Field(default=None, ge=1)
    document_number_cell: Optional[str] = None
    document_date_cell: Optional[str] = None
    document_meta_cell: Optional[str] = None
    gtd_col: Optional[int] = Field(default=None, ge=1)
    country_code_col: Optional[int] = Field(default=None, ge=1)
    country_name_col: Optional[int] = Field(default=None, ge=1)
    total_price_with_vat_col: Optional[int] = Field(default=None, ge=1)
    confirm_keywords: Optional[List[str]] = None
    reject_keywords: Optional[List[str]] = None
    value_after_article_type: Optional[SupplierResponseValueAfterArticleType] = None

    @field_validator("name", mode="before")
    def normalize_update_name(cls, v):
        if v is None:
            return None
        value = str(v).strip()
        return value or None

    @field_validator(
        "subject_pattern",
        "filename_pattern",
        "shipping_doc_filename_pattern",
        "brand_from_name_regex",
        mode="before",
    )
    def normalize_update_patterns(cls, v):
        if v is None:
            return None
        value = str(v).strip()
        return value or None

    @field_validator("sender_emails", mode="before")
    def normalize_update_sender_emails(cls, v):
        if v is None:
            return None
        return _normalize_email_list(v)

    @field_validator("confirm_keywords", "reject_keywords", mode="before")
    def normalize_update_keyword_lists(cls, v):
        if v is None:
            return None
        return _normalize_string_list(v)

    @field_validator("brand_priority_list", mode="before")
    def normalize_update_brand_priority_list(cls, v):
        if v is None:
            return None
        return _normalize_string_list(v)

    @field_validator("fixed_brand_name", mode="before")
    def normalize_update_fixed_brand_name(cls, v):
        if v is None:
            return None
        value = str(v).strip()
        return value or None

    @field_validator(
        "document_number_cell",
        "document_date_cell",
        "document_meta_cell",
        mode="before",
    )
    def normalize_update_document_cell_refs(cls, v):
        return _normalize_cell_reference(v)

    @field_validator("brand_from_name_regex")
    def validate_update_brand_from_name_regex(cls, v):
        if v is None:
            return None
        try:
            re.compile(v)
        except re.error as exc:
            raise ValueError(f"Invalid brand_from_name_regex: {exc}") from exc
        return v


class SupplierResponseConfigOut(BaseModel):
    id: int
    provider_id: int
    name: str
    is_active: bool = True
    inbox_email_account_id: Optional[int] = None
    inbox_email_account_name: Optional[str] = None
    inbox_email_account_email: Optional[str] = None
    sender_emails: List[str] = Field(default_factory=list)
    response_type: SupplierResponseType = SupplierResponseType.FILE
    process_shipping_docs: bool = True
    auto_confirm_unmentioned_items: bool = False
    auto_confirm_after_minutes: Optional[int] = None
    auto_confirm_grace_minutes: Optional[int] = None
    file_format: Optional[SupplierResponseFileFormat] = None
    file_payload_type: SupplierResponseFilePayloadType = SupplierResponseFilePayloadType.RESPONSE
    subject_pattern: Optional[str] = None
    filename_pattern: Optional[str] = None
    shipping_doc_filename_pattern: Optional[str] = None
    start_row: int = 1
    oem_col: Optional[int] = None
    oem_col_regex: Optional[str] = None
    brand_col: Optional[int] = None
    name_col: Optional[int] = None
    fixed_brand_name: Optional[str] = None
    brand_priority_list: List[str] = Field(default_factory=list)
    brand_from_name_regex: Optional[str] = None
    qty_col: Optional[int] = None
    status_col: Optional[int] = None
    comment_col: Optional[int] = None
    price_col: Optional[int] = None
    document_number_col: Optional[int] = None
    document_date_col: Optional[int] = None
    document_number_cell: Optional[str] = None
    document_date_cell: Optional[str] = None
    document_meta_cell: Optional[str] = None
    gtd_col: Optional[int] = None
    country_code_col: Optional[int] = None
    country_name_col: Optional[int] = None
    total_price_with_vat_col: Optional[int] = None
    confirm_keywords: List[str] = Field(default_factory=list)
    reject_keywords: List[str] = Field(default_factory=list)
    value_after_article_type: SupplierResponseValueAfterArticleType = (
        SupplierResponseValueAfterArticleType.BOTH
    )
    model_config = ConfigDict(from_attributes=True)

    @field_validator(
        "sender_emails",
        "brand_priority_list",
        "confirm_keywords",
        "reject_keywords",
        mode="before",
    )
    def normalize_out_lists(cls, v):
        if v is None:
            return []
        return _normalize_string_list(v)


class CustomerPriceListItem(BaseModel):
    autopart: AutoPartResponse
    quantity: int
    price: float


class CustomerPriceListCreate(BaseModel):
    customer_id: int
    config_id: int
    items: List[int] = Field(default_factory=list)
    excluded_own_positions: Optional[List[int]] = Field(default_factory=list)
    excluded_supplier_positions: Optional[Dict[int, List[int]] | List[int]] = Field(
        default_factory=dict
    )
    date: Optional[date]

    @model_validator(mode="before")
    def set_default_date(cls, values):
        if "date" not in values or values["date"] is None:
            values["date"] = date.today()
        return values

    @field_validator("excluded_supplier_positions", mode="before")
    def normalize_excluded_supplier_positions(cls, v):
        if v is None:
            return {}
        if isinstance(v, list):
            return {}
        return v


class PriceIntervalMarkup(BaseModel):
    min_price: Decimal
    max_price: Decimal
    coefficient: float


class SupplierQuantityFilter(BaseModel):
    provider_id: int
    min_quantity: int
    max_quantity: int


def _normalize_outgoing_email_account_ids(value: Any) -> List[int]:
    if value in (None, ""):
        return []
    if not isinstance(value, (list, tuple, set)):
        value = [value]
    normalized: List[int] = []
    seen: set[int] = set()
    for raw_value in value:
        try:
            account_id = int(raw_value)
        except (TypeError, ValueError) as exc:
            raise ValueError("outgoing_email_account_ids must contain positive ids") from exc
        if account_id <= 0:
            raise ValueError("outgoing_email_account_ids must contain positive ids")
        if account_id not in seen:
            seen.add(account_id)
            normalized.append(account_id)
    if len(normalized) > 10:
        raise ValueError("Можно выбрать не более 10 почтовых ящиков")
    return normalized


class CustomerPriceListConfigBase(BaseModel):
    name: str = Field(..., description="Name or identifier for the configuration")
    general_markup: float = Field(0.0, description="General markup percentage")
    own_price_list_markup: float = Field(0.0, description="Markup percentage for own price lists")
    third_party_markup: float = Field(
        0.0, description="Markup percentage for third-party price lists"
    )
    individual_markups: Optional[Dict[int, float]] = Field(
        default_factory=dict,
        description="Individual markups per supplier (provider_id: markup)",
    )
    brand_filters: Optional[List[int]] = Field(
        default_factory=list,
        description="List of brand IDs to include/exclude",
    )
    category_filter: Optional[List[int]] = Field(
        default_factory=list,
        description="List of category IDs to include/exclude",
    )
    price_intervals: Optional[List[PriceIntervalMarkup]] = Field(
        default_factory=list,
        description="List of price intervals with associated coefficients",
    )
    position_filters: Optional[List[int]] = Field(
        default_factory=list,
        description="List of position IDs (autopart IDs) to include/exclude",
    )
    supplier_quantity_filters: Optional[List[SupplierQuantityFilter]] = Field(
        default_factory=list, description="Supplier-specific quantity filters"
    )
    additional_filters: Optional[Dict[str, Any]] = Field(
        default_factory=dict, description="Other custom filters"
    )
    default_filters: Optional[Dict[str, Any]] = Field(
        default_factory=dict,
        description="Default filters (fallback for all suppliers)",
    )
    own_filters: Optional[Dict[str, Any]] = Field(
        default_factory=dict,
        description="Filters for own price list",
    )
    other_filters: Optional[Dict[str, Any]] = Field(
        default_factory=dict,
        description="Filters for all other suppliers",
    )
    supplier_filters: Optional[Dict[str, Any]] = Field(
        default_factory=dict,
        description="Per-supplier filters (provider_id -> filters)",
    )
    export_file_name: Optional[str] = Field(
        default=None, description="Base file name for exported pricelist"
    )
    export_file_format: str = Field(
        default="xlsx", description="Export format for sent pricelist file"
    )
    export_file_extension: Optional[str] = Field(
        default=None, description="File extension for exported pricelist"
    )
    collapse_duplicates_by_min_price: bool = Field(
        default=True,
        description="Collapse duplicate OEM+brand rows by minimum price",
    )
    schedule_days: Optional[List[str]] = Field(default_factory=list)
    schedule_times: Optional[List[str]] = Field(default_factory=list)
    max_source_age_business_days: int = Field(default=1, ge=0, le=30)
    block_stale_sources: bool = Field(
        default=True,
        description="Exclude stale sources from delivery while keeping fresh sources active",
    )
    emex_sticker_printer_id: Optional[int] = Field(default=None, ge=1)
    emex_price_list_code: Optional[str] = None
    emex_import_orders: bool = False
    emex_auto_publish: bool = False
    emails: Optional[List[EmailStr]] = Field(default_factory=list)
    outgoing_email_account_id: Optional[int] = Field(default=None, ge=1)
    outgoing_email_account_ids: List[int] = Field(default_factory=list)
    is_active: Optional[bool] = True

    @field_validator("emex_price_list_code", mode="before")
    @classmethod
    def normalize_emex_code(cls, value):
        code = str(value or "").strip().upper()
        if code and not re.fullmatch(r"[A-Z]{4}", code):
            raise ValueError("Код Emex должен состоять из четырёх латинских букв")
        return code or None

    @field_validator("outgoing_email_account_ids", mode="before")
    def normalize_outgoing_email_account_ids(cls, value):
        return _normalize_outgoing_email_account_ids(value)

    @model_validator(mode="after")
    def sync_outgoing_email_accounts(self):
        if self.outgoing_email_account_ids:
            self.outgoing_email_account_id = self.outgoing_email_account_ids[0]
        elif self.outgoing_email_account_id:
            self.outgoing_email_account_ids = [self.outgoing_email_account_id]
        return self

    @field_validator("export_file_name", mode="before")
    def normalize_export_file_name(cls, value):
        if value in (None, ""):
            return None
        return str(value).strip() or None

    @field_validator("export_file_format", mode="before")
    def normalize_export_file_format(cls, value):
        normalized = str(value or "xlsx").strip().lower()
        if normalized not in {"xlsx", "csv"}:
            raise ValueError("export_file_format must be xlsx or csv")
        return normalized

    @field_validator("export_file_extension", mode="before")
    def normalize_export_file_extension(cls, value):
        if value in (None, ""):
            return None
        normalized = str(value).strip().lstrip(".").lower()
        if not normalized:
            return None
        if not normalized.replace("_", "").isalnum():
            raise ValueError(
                "export_file_extension must contain only letters, " "digits or underscore"
            )
        return normalized


class CustomerPriceListConfigCreate(CustomerPriceListConfigBase):
    general_markup: float = Field(default=1.0, description="Коэффициент по умолчанию равен 1")
    own_price_list_markup: float = Field(
        default=1.0, description="Коэффициент по умолчанию равен 1"
    )
    third_party_markup: float = Field(default=1.0, description="Коэффициент по умолчанию равен 1")


class CustomerPriceListConfigUpdate(BaseModel):
    name: str | None = None
    general_markup: float | None = None
    own_price_list_markup: float | None = None
    third_party_markup: float | None = None
    individual_markups: Optional[Dict[int, float]] = None
    brand_filters: Optional[List[int]] = None
    category_filter: Optional[List[int]] = None
    price_intervals: Optional[List[PriceIntervalMarkup]] = None
    position_filters: Optional[List[int]] = None
    supplier_quantity_filters: Optional[List[SupplierQuantityFilter]] = None
    additional_filters: Optional[Dict[str, Any]] = None
    default_filters: Optional[Dict[str, Any]] = None
    own_filters: Optional[Dict[str, Any]] = None
    other_filters: Optional[Dict[str, Any]] = None
    supplier_filters: Optional[Dict[str, Any]] = None
    export_file_name: Optional[str] = None
    export_file_format: Optional[str] = None
    export_file_extension: Optional[str] = None
    collapse_duplicates_by_min_price: Optional[bool] = None
    schedule_days: Optional[List[str]] = None
    schedule_times: Optional[List[str]] = None
    max_source_age_business_days: Optional[int] = Field(default=None, ge=0, le=30)
    block_stale_sources: Optional[bool] = None
    emex_sticker_printer_id: Optional[int] = Field(default=None, ge=1)
    emex_price_list_code: Optional[str] = None
    emex_import_orders: Optional[bool] = None
    emex_auto_publish: Optional[bool] = None
    emails: Optional[List[EmailStr]] = None
    outgoing_email_account_id: Optional[int] = Field(default=None, ge=1)
    outgoing_email_account_ids: Optional[List[int]] = None
    is_active: Optional[bool] = None

    @field_validator("emex_price_list_code", mode="before")
    @classmethod
    def normalize_emex_code(cls, value):
        code = str(value or "").strip().upper()
        if code and not re.fullmatch(r"[A-Z]{4}", code):
            raise ValueError("Код Emex должен состоять из четырёх латинских букв")
        return code or None

    @field_validator("outgoing_email_account_ids", mode="before")
    def normalize_outgoing_email_account_ids(cls, value):
        return _normalize_outgoing_email_account_ids(value)

    @field_validator("export_file_name", mode="before")
    def normalize_export_file_name(cls, value):
        if value in (None, ""):
            return None
        return str(value).strip() or None

    @field_validator("export_file_format", mode="before")
    def normalize_export_file_format(cls, value):
        if value in (None, ""):
            return None
        normalized = str(value).strip().lower()
        if normalized not in {"xlsx", "csv"}:
            raise ValueError("export_file_format must be xlsx or csv")
        return normalized

    @field_validator("export_file_extension", mode="before")
    def normalize_export_file_extension(cls, value):
        if value in (None, ""):
            return None
        normalized = str(value).strip().lstrip(".").lower()
        if not normalized:
            return None
        if not normalized.replace("_", "").isalnum():
            raise ValueError(
                "export_file_extension must contain only letters, " "digits or underscore"
            )
        return normalized


class CustomerPriceListConfigCopyRequest(BaseModel):
    target_customer_id: int = Field(gt=0)
    name: str = Field(min_length=1, max_length=255)
    is_active: bool = False

    @field_validator("name", mode="before")
    @classmethod
    def normalize_name(cls, value):
        return str(value or "").strip()


class CustomerPriceListSourceBase(BaseModel):
    provider_config_id: int
    enabled: bool = True
    markup: float = 1.0
    mask_price_quantity: bool = False
    brand_markups: Optional[Dict[str, float]] = Field(default_factory=dict)
    brand_filters: Optional[Dict[str, Any]] = Field(default_factory=dict)
    position_filters: Optional[Dict[str, Any]] = Field(default_factory=dict)
    min_price: Optional[Decimal] = None
    max_price: Optional[Decimal] = None
    min_quantity: Optional[int] = None
    max_quantity: Optional[int] = None
    additional_filters: Optional[Dict[str, Any]] = Field(default_factory=dict)

    @field_validator("min_price", "max_price", mode="before")
    def normalize_optional_positive_decimal(cls, value):
        if value in (None, ""):
            return None
        try:
            numeric = Decimal(str(value))
        except Exception:
            return value
        if numeric <= 0:
            return None
        return numeric

    @field_validator("min_quantity", "max_quantity", mode="before")
    def normalize_optional_positive_int(cls, value):
        if value in (None, ""):
            return None
        try:
            numeric = int(value)
        except Exception:
            return value
        if numeric <= 0:
            return None
        return numeric

    @field_validator("brand_markups", mode="before")
    def normalize_brand_markups(cls, value):
        if value in (None, ""):
            return {}
        if not isinstance(value, dict):
            return {}
        normalized: Dict[str, float] = {}
        for raw_brand, raw_markup in value.items():
            brand_name = str(raw_brand or "").strip()
            if not brand_name:
                continue
            try:
                markup_value = float(raw_markup)
            except (TypeError, ValueError):
                continue
            if markup_value <= 0:
                continue
            normalized[brand_name.upper()] = markup_value
        return normalized


class CustomerPriceListSourceCreate(CustomerPriceListSourceBase):
    pass


class CustomerPriceListSourceUpdate(BaseModel):
    provider_config_id: Optional[int] = None
    enabled: Optional[bool] = None
    markup: Optional[float] = None
    mask_price_quantity: Optional[bool] = None
    brand_markups: Optional[Dict[str, float]] = None
    brand_filters: Optional[Dict[str, Any]] = None
    position_filters: Optional[Dict[str, Any]] = None
    min_price: Optional[Decimal] = None
    max_price: Optional[Decimal] = None
    min_quantity: Optional[int] = None
    max_quantity: Optional[int] = None
    additional_filters: Optional[Dict[str, Any]] = None

    @field_validator("min_price", "max_price", mode="before")
    def normalize_optional_positive_decimal(cls, value):
        if value in (None, ""):
            return None
        try:
            numeric = Decimal(str(value))
        except Exception:
            return value
        if numeric <= 0:
            return None
        return numeric

    @field_validator("min_quantity", "max_quantity", mode="before")
    def normalize_optional_positive_int(cls, value):
        if value in (None, ""):
            return None
        try:
            numeric = int(value)
        except Exception:
            return value
        if numeric <= 0:
            return None
        return numeric

    @field_validator("brand_markups", mode="before")
    def normalize_brand_markups(cls, value):
        if value in (None, ""):
            return {}
        if not isinstance(value, dict):
            return {}
        normalized: Dict[str, float] = {}
        for raw_brand, raw_markup in value.items():
            brand_name = str(raw_brand or "").strip()
            if not brand_name:
                continue
            try:
                markup_value = float(raw_markup)
            except (TypeError, ValueError):
                continue
            if markup_value <= 0:
                continue
            normalized[brand_name.upper()] = markup_value
        return normalized


class CustomerPriceListSourceResponse(CustomerPriceListSourceBase):
    id: int
    provider_id: Optional[int] = None
    provider_name: Optional[str] = None
    provider_config_name: Optional[str] = None
    provider_mailing_included_brands: List[str] = Field(default_factory=list)
    is_own_price: bool = False
    model_config = ConfigDict(from_attributes=True)


class CustomerPriceListConfigResponse(CustomerPriceListConfigBase):
    id: int
    customer_id: int
    last_sent_at: Optional[datetime] = None
    sources: List[CustomerPriceListSourceResponse] = []
    model_config = ConfigDict(from_attributes=True)


class CustomerPriceListConfigCopyResponse(BaseModel):
    config: CustomerPriceListConfigResponse
    copied_sources: int = 0
    copied_publication_rules: int = 0
    copied_publication_targets: int = 0


class CustomerPriceListConfigSummary(BaseModel):
    id: int
    name: str
    sources_count: int = 0
    schedule_days: Optional[List[str]] = Field(default_factory=list)
    schedule_times: Optional[List[str]] = Field(default_factory=list)
    is_active: Optional[bool] = True
    model_config = ConfigDict(from_attributes=True)


class CustomerPriceListPublicationRuleCreate(BaseModel):
    source_autopart_id: int = Field(gt=0)
    target_autopart_id: Optional[int] = Field(default=None, gt=0)
    target_autopart_ids: List[int] = Field(default_factory=list)
    fixed_price: Optional[float] = Field(default=None, gt=0, le=99_999_999.99)
    price_mode: Optional[str] = None
    price_percent: Optional[float] = Field(default=None, gt=0, le=1000)
    price_source_id: Optional[int] = Field(default=None, gt=0)
    price_rounding_step: Optional[int] = Field(default=None, gt=0, le=1000)
    valid_from: Optional[date] = None
    valid_to: Optional[date] = None
    mode: str = "only_cross"
    is_active: bool = True

    @field_validator("mode")
    @classmethod
    def validate_mode(cls, value: str) -> str:
        normalized = str(value or "").strip().lower()
        if normalized not in {"add_cross", "only_cross", "hide", "price_only"}:
            raise ValueError("mode must be add_cross, only_cross, hide or price_only")
        return normalized

    @field_validator("price_mode")
    @classmethod
    def validate_price_mode(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        normalized = str(value).strip().lower()
        if normalized not in {"default", "fixed", "percent"}:
            raise ValueError("price_mode must be default, fixed or percent")
        return normalized

    @model_validator(mode="after")
    def validate_price(self):
        # Клиенты, которые шлют только fixed_price, продолжают работать.
        if self.price_mode is None:
            self.price_mode = "fixed" if self.fixed_price is not None else "default"
        if self.price_mode == "fixed":
            if self.fixed_price is None:
                raise ValueError("fixed_price is required for fixed price mode")
            self.price_percent = None
            self.price_source_id = None
        elif self.price_mode == "percent":
            if self.price_percent is None:
                raise ValueError("price_percent is required for percent price mode")
            self.fixed_price = None
        else:
            self.fixed_price = None
            self.price_percent = None
            self.price_source_id = None
        if self.price_mode != "percent":
            self.price_rounding_step = None
        if (
            self.valid_from is not None
            and self.valid_to is not None
            and self.valid_to < self.valid_from
        ):
            raise ValueError("valid_to must not be earlier than valid_from")
        return self

    @model_validator(mode="after")
    def validate_target(self):
        target_ids = [int(value) for value in self.target_autopart_ids if int(value) > 0]
        if self.target_autopart_id is not None:
            target_ids.append(int(self.target_autopart_id))
        self.target_autopart_ids = list(dict.fromkeys(target_ids))
        if self.mode == "price_only":
            if self.price_mode == "default":
                raise ValueError("price_only rule needs a fixed or percent price")
            self.target_autopart_id = None
            self.target_autopart_ids = []
        elif self.mode != "hide" and not self.target_autopart_ids:
            raise ValueError("at least one target autopart is required for cross rules")
        if self.mode == "hide":
            self.target_autopart_id = None
            self.target_autopart_ids = []
            self.fixed_price = None
            self.price_mode = "default"
            self.price_percent = None
            self.price_source_id = None
            self.price_rounding_step = None
        return self


class PublicationRulePricingIn(BaseModel):
    """Цена правила; общая часть предпросмотра и массового задания."""

    price_mode: str = "fixed"
    fixed_price: Optional[float] = Field(default=None, gt=0, le=99_999_999.99)
    price_percent: Optional[float] = Field(default=None, gt=0, le=1000)
    price_source_id: Optional[int] = Field(default=None, gt=0)
    price_rounding_step: Optional[int] = Field(default=None, gt=0, le=1000)

    @field_validator("price_mode")
    @classmethod
    def validate_pricing_mode(cls, value: str) -> str:
        normalized = str(value or "").strip().lower()
        if normalized not in {"default", "fixed", "percent"}:
            raise ValueError("price_mode must be default, fixed or percent")
        return normalized


class CustomerPriceListPublicationPreviewIn(PublicationRulePricingIn):
    source_autopart_id: int = Field(gt=0)


class CustomerPriceListPublicationPreviewSourcePrice(BaseModel):
    source_id: int
    source_name: Optional[str] = None
    price: float
    price_with_markup: float


class CustomerPriceListPublicationPreviewOut(BaseModel):
    current_price: Optional[float] = None
    base_price: Optional[float] = None
    result_price: Optional[float] = None
    note: Optional[str] = None
    source_prices: List[CustomerPriceListPublicationPreviewSourcePrice] = Field(
        default_factory=list
    )


class CustomerPriceListPublicationBulkIn(PublicationRulePricingIn):
    """Простое правило сразу для нескольких позиций или всего бренда."""

    mode: str = "price_only"
    autopart_ids: List[int] = Field(default_factory=list)
    brand_id: Optional[int] = Field(default=None, gt=0)
    valid_from: Optional[date] = None
    valid_to: Optional[date] = None
    is_active: bool = True
    overwrite_cross_rules: bool = False

    @field_validator("mode")
    @classmethod
    def validate_bulk_mode(cls, value: str) -> str:
        normalized = str(value or "").strip().lower()
        if normalized not in {"hide", "price_only"}:
            raise ValueError("mode must be hide or price_only")
        return normalized

    @model_validator(mode="after")
    def validate_bulk(self):
        self.autopart_ids = list(
            dict.fromkeys(int(item) for item in self.autopart_ids if int(item) > 0)
        )
        if not self.autopart_ids and self.brand_id is None:
            raise ValueError("autopart_ids or brand_id is required")
        if self.valid_from and self.valid_to and self.valid_to < self.valid_from:
            raise ValueError("valid_to must not be earlier than valid_from")
        if self.mode == "price_only":
            if self.price_mode == "fixed" and self.fixed_price is None:
                raise ValueError("fixed_price is required for fixed price mode")
            if self.price_mode == "percent" and self.price_percent is None:
                raise ValueError("price_percent is required for percent price mode")
            if self.price_mode == "default":
                raise ValueError("price_only rule needs a fixed or percent price")
        return self


class CustomerPriceListPublicationBulkDeleteIn(BaseModel):
    rule_ids: List[int] = Field(min_length=1, max_length=5000)

    @field_validator("rule_ids")
    @classmethod
    def unique_positive_ids(cls, value: List[int]) -> List[int]:
        return list(dict.fromkeys(int(item) for item in value if int(item) > 0))


class CustomerPriceListPublicationBulkDeleteOut(BaseModel):
    deleted: int = 0


class CustomerPriceListPublicationBulkError(BaseModel):
    row: Optional[int] = None
    message: str


class CustomerPriceListPublicationBulkOut(BaseModel):
    created: int = 0
    updated: int = 0
    skipped: int = 0
    errors: List[CustomerPriceListPublicationBulkError] = Field(default_factory=list)


class CustomerPriceListPublicationTargetOut(BaseModel):
    autopart_id: int
    brand: Optional[str] = None
    oem: Optional[str] = None
    name: Optional[str] = None


class CustomerPriceListPublicationRuleOut(BaseModel):
    id: int
    config_id: int
    source_autopart_id: int
    source_brand: Optional[str] = None
    source_oem: Optional[str] = None
    source_name: Optional[str] = None
    target_autopart_id: Optional[int] = None
    target_brand: Optional[str] = None
    target_oem: Optional[str] = None
    target_name: Optional[str] = None
    targets: List[CustomerPriceListPublicationTargetOut] = Field(default_factory=list)
    fixed_price: Optional[float] = None
    price_mode: str = "default"
    price_percent: Optional[float] = None
    price_source_id: Optional[int] = None
    price_source_name: Optional[str] = None
    price_rounding_step: Optional[int] = None
    valid_from: Optional[date] = None
    valid_to: Optional[date] = None
    mode: str
    is_active: bool
    created_at: datetime
    updated_at: datetime
    created_by_name: Optional[str] = None
    updated_by_name: Optional[str] = None


class CustomerPriceListPublicationCandidateOut(BaseModel):
    autopart_id: int
    brand: str
    oem: str
    name: Optional[str] = None
    quantity: int = 0
    price: Optional[float] = None
    in_current_price: bool = False


class CustomerPriceListDraftOut(BaseModel):
    id: int
    customer_id: int
    customer_config_id: Optional[int] = None
    date: date
    generation_status: str
    generated_at: Optional[datetime] = None
    sent_at: Optional[datetime] = None
    artifact_filename: Optional[str] = None
    positions_count: int = 0
    generation_summary: Dict[str, Any] = Field(default_factory=dict)
    approved_at: Optional[datetime] = None
    approved_by_name: Optional[str] = None
    rejected_at: Optional[datetime] = None
    rejected_by_name: Optional[str] = None
    decision_reason: Optional[str] = None
    send_error: Optional[str] = None


class CustomerPriceListExportRowOut(BaseModel):
    id: int
    source_autopart_id: Optional[int] = None
    advertised_brand: str
    advertised_oem: str
    advertised_name: Optional[str] = None
    quantity: int
    multiplicity: int = 1
    price: float
    row_type: str
    publication_rule_id: Optional[int] = None
    actual_brand: Optional[str] = None
    actual_oem: Optional[str] = None
    actual_name: Optional[str] = None


class PaginatedCustomerPriceListExportRows(BaseModel):
    items: List[CustomerPriceListExportRowOut]
    page: int
    page_size: int
    total: int


class CustomerPriceListDraftRejectIn(BaseModel):
    reason: str = Field(min_length=2, max_length=1000)


class AutoPartInPricelist(BaseModel):
    autopart_id: int
    quantity: int
    price: float
    autopart: Optional[AutoPartResponse]
    model_config = {"from_attributes": True}


class CustomerAllPriceListResponse(BaseModel):
    id: int
    date: date
    customer_id: int
    items: List[CustomerPriceListItem]


class PaginatedProvidersResponse(BaseModel):
    items: List[Dict[str, Any]]
    page: int
    page_size: int
    total: int
    pages: int


class ProviderLastUIDOut(BaseModel):
    uid: int
    updated_at: Optional[datetime]
    model_config = ConfigDict(from_attributes=True)


class ProviderAbbreviationOut(BaseModel):
    id: int
    abbreviation: str
    model_config = ConfigDict(from_attributes=True)


class ProviderAbbreviationCreate(BaseModel):
    provider_id: int
    abbreviation: str


class ProviderAbbreviationUpdate(BaseModel):
    abbreviation: Optional[str] = None


class ProviderCoreOut(ProviderBase):
    id: int
    is_virtual: Optional[bool] = False
    is_vat_payer: Optional[bool] = False
    default_warehouse_name: Optional[str] = None
    last_email_uid: Optional[ProviderLastUIDOut] = None
    model_config = ConfigDict(from_attributes=True)


class PriceListShort(BaseModel):
    id: int
    date: Optional[date]
    is_active: bool
    model_config = ConfigDict(from_attributes=True)


class PricelistTurnoverItem(BaseModel):
    autopart_id: int
    oem_number: Optional[str] = None
    brand: Optional[str] = None
    name: Optional[str] = None
    old_quantity: int
    new_quantity: int
    quantity_drop: int
    old_price: float
    new_price: float


class PricelistPriceChangeItem(BaseModel):
    autopart_id: int
    oem_number: Optional[str] = None
    brand: Optional[str] = None
    name: Optional[str] = None
    old_price: float
    new_price: float
    price_diff: float
    price_diff_pct: float
    old_quantity: int
    new_quantity: int


class ProviderPricelistAnalysisResponse(BaseModel):
    config_id: int
    config_name: Optional[str] = None
    ready: bool
    note: Optional[str] = None
    latest_pricelist_id: Optional[int] = None
    latest_pricelist_date: Optional[date] = None
    previous_pricelist_id: Optional[int] = None
    previous_pricelist_date: Optional[date] = None
    latest_positions_count: int = 0
    previous_positions_count: int = 0
    new_positions_count: int = 0
    removed_positions_count: int = 0
    changed_price_count: int = 0
    changed_quantity_count: int = 0
    top_turnover_positions: List[PricelistTurnoverItem] = Field(default_factory=list)
    sharpest_price_changes: List[PricelistPriceChangeItem] = Field(default_factory=list)


class ProviderPriceListConfigOut(BaseModel):
    id: int
    incoming_email_account_id: int | None = None
    filename_pattern: str | None = None
    name_price: str | None = None
    name_mail: str | None = None
    file_url: str | None = None
    order_email_subject: str | None = None
    order_email_to: str | None = None
    order_emails: List[EmailStr] = Field(default_factory=list)

    @field_validator("order_emails", mode="before")
    @classmethod
    def _split_emails(cls, value):
        return _split_order_emails(value)
    start_row: int
    oem_col: int
    name_col: int | None = None
    brand_col: int | None = None
    multiplicity_col: int | None = None
    qty_col: int
    price_col: int
    tnved_col: int | None = None
    okpd2_col: int | None = None
    honest_sign_col: int | None = None
    eac_cert_col: int | None = None
    eac_cert_url_col: int | None = None
    min_price: float | None = None
    max_price: float | None = None
    min_quantity: int | None = None
    max_quantity: int | None = None
    exclude_positions: List[Dict[str, str]] = Field(default_factory=list)
    excluded_brands: List[str] = Field(default_factory=list)
    mailing_included_brands: List[str] = Field(default_factory=list)
    max_days_without_update: int | None = 3
    stale_override_until: datetime | None = None
    min_delivery_day: int | None = 1
    max_delivery_day: int | None = 3
    is_active: bool = True
    use_for_order_insights: bool = False
    autopurchase_blocked: bool = False
    autopurchase_block_reason: str | None = None
    latest_pricelist: Optional[PriceListShort] = None

    model_config = ConfigDict(from_attributes=True)


class ProviderPricelistReviewRejectIn(BaseModel):
    reason: str = Field(min_length=3, max_length=4000)

    @field_validator("reason")
    @classmethod
    def strip_reason(cls, value: str) -> str:
        return value.strip()


class ProviderPricelistReviewApproveIn(BaseModel):
    reason: Optional[str] = Field(default=None, max_length=4000)

    @field_validator("reason")
    @classmethod
    def strip_optional_reason(cls, value: Optional[str]) -> Optional[str]:
        normalized = str(value or "").strip()
        return normalized or None


class ProviderPricelistReviewOut(BaseModel):
    id: int
    provider_id: int
    provider_config_id: int
    previous_pricelist_id: Optional[int] = None
    published_pricelist_id: Optional[int] = None
    source_filename: str
    file_sha256: str
    status: str
    reasons: List[str] = Field(default_factory=list)
    metrics: Dict[str, Any] = Field(default_factory=dict)
    examples: List[Dict[str, Any]] = Field(default_factory=list)
    decision_reason: Optional[str] = None
    processing_error: Optional[str] = None
    created_at: datetime
    decided_at: Optional[datetime] = None
    decided_by_user_id: Optional[int] = None
    decided_by_name: Optional[str] = None
    config_name: Optional[str] = None

    model_config = ConfigDict(from_attributes=True)


class ProviderPriceListConfigOption(BaseModel):
    id: int
    provider_id: int
    provider_name: str
    name_price: Optional[str] = None
    is_own_price: bool = False
    autopurchase_blocked: bool = False


class ProviderCustomerPriceListSourceUsageOut(BaseModel):
    source_id: int
    customer_id: int
    customer_name: Optional[str] = None
    customer_config_id: int
    customer_config_name: Optional[str] = None
    provider_config_id: int
    provider_config_name: Optional[str] = None
    enabled: bool = True
    markup: float = 1.0
    mask_price_quantity: bool = False
    brand_markups: Optional[Dict[str, float]] = Field(default_factory=dict)
    brand_filters: Optional[Dict[str, Any]] = Field(default_factory=dict)
    position_filters: Optional[Dict[str, Any]] = Field(default_factory=dict)
    min_price: Optional[Decimal] = None
    max_price: Optional[Decimal] = None
    min_quantity: Optional[int] = None
    max_quantity: Optional[int] = None
    additional_filters: Optional[Dict[str, Any]] = Field(default_factory=dict)


CustomerResponse.model_rebuild()
PriceListResponse.model_rebuild()


class ProviderPageResponse(BaseModel):
    provider: ProviderCoreOut
    abbreviations: List[ProviderAbbreviationOut] = Field(default_factory=list)
    external_references: List[ProviderExternalReferenceOut] = Field(default_factory=list)
    pricelist_configs: List[ProviderPriceListConfigOut] = Field(default_factory=list)
    supplier_response_configs: List[SupplierResponseConfigOut] = Field(default_factory=list)
    customer_pricelist_sources_usage: List[ProviderCustomerPriceListSourceUsageOut] = Field(
        default_factory=list
    )

import logging
import re
from enum import StrEnum, unique
from hashlib import sha1
from uuid import uuid4

from sqlalchemy import DECIMAL, JSON, Boolean, CheckConstraint, Column, Date, DateTime
from sqlalchemy import Enum as SAEnum
from sqlalchemy import (
    Float,
    ForeignKey,
    Index,
    Integer,
    PrimaryKeyConstraint,
    String,
    Table,
    Text,
    UniqueConstraint,
    event,
    inspect,
    select,
)
from sqlalchemy.orm import relationship

from dz_fastapi.core.base import Base
from dz_fastapi.core.constants import (
    MAX_LEN_WEBSITE,
    MAX_LIGHT_BARCODE,
    MAX_LIGHT_NAME_LOCATION,
    MAX_LIGHT_OEM,
    MAX_NAME_CATEGORY,
)
from dz_fastapi.core.time import now_moscow

logger = logging.getLogger("dz_fastapi")


def _build_autopart_barcode(connection, target, brand_name: str) -> str:
    base = f"{brand_name}{target.oem_number}"
    candidate = _truncate_if_needed(base, MAX_LIGHT_BARCODE, "barcode")
    collision = connection.execute(
        select(AutoPart.id).where(AutoPart.barcode == candidate).limit(1)
    ).first()
    if collision is None:
        return candidate

    digest = sha1(f"{target.brand_id}:{target.oem_number}".encode("utf-8")).hexdigest()[:10]
    suffix = f"~{target.brand_id:x}-{digest}"
    return f"{base[:MAX_LIGHT_BARCODE - len(suffix)]}{suffix}"


@unique
class TYPE_RESTOCK_DECISION_STATUS(StrEnum):
    """
    Типы статусов для решения о необходимости пополнения конкретной детали
    """

    NEW = "New"
    IN_PROGRESS = "In Progress"
    FULFILLED = "Fulfilled"
    CANCELLED = "Cancelled"


@unique
class TYPE_SUPPLIER_DECISION_STATUS(StrEnum):
    """
    Типы статусов для решения для конкретного поставщика
    """

    NEW = "New"
    SEND = "Send"
    CONFIRMED = "Confirmed"
    REJECTED = "Rejected"
    FULFILLED = "Fulfilled"
    ERROR = "Error"


@unique
class TYPE_SEND_METHOD(StrEnum):
    """
    Типы способов отправки заказов поставщику
    """

    API = "API"
    MAIL = "E-mail"


# Cyrillic abbreviations stay upper case, proper names keep a capital letter.
_NAME_ABBREVIATIONS = {
    "абс", "акб", "акпп", "ат", "ваз", "всм", "гбо", "гбц", "гтц", "гур", "гцс",
    "гцт", "грм", "двс", "дмрв", "дпдз", "дтож", "камаз", "кп", "кпп", "мк", "мкпп", "мт", "оем",
    "птф", "рти", "рхх", "рцс", "срс", "тнвд", "тсу", "уаз", "цс", "шрус", "эбу", "эур",
}
# "ГАЗ" is a car maker, "газ" is gas: only the written case tells them apart.
_NAME_UPPER_IF_WRITTEN = {"ГАЗ"}
_NAME_PROPER = {
    "веста", "газель", "германия", "гранта", "калина", "китай", "корея", "лада",
    "ларгус", "нива", "патриот", "приора", "россия", "соболь", "япония",
}
_NAME_WORD_RE = re.compile(r"[A-Za-zА-Яа-яЁё]+")
_NAME_RUN_RE = re.compile(r"[A-Za-z]+|[А-Яа-яЁё]+")


def _name_token(token: str) -> str:
    latin = sum(char.isascii() for char in token)
    if latin * 2 >= len(token):
        return token.upper()
    lower = token.lower()
    if lower in _NAME_ABBREVIATIONS or token in _NAME_UPPER_IF_WRITTEN:
        return lower.upper()
    if lower.startswith("шрус") and len(lower) <= 6:
        return "ШРУС" + lower[4:]
    if lower in _NAME_PROPER:
        return lower.capitalize()
    return lower


def _name_word(match: re.Match) -> str:
    word = match.group(0)
    runs = _NAME_RUN_RE.findall(word)
    # Glued words ("Передняяdongfeng") are cased part by part; a single
    # look-alike letter from another alphabet follows the rest of the word.
    if len(runs) > 1 and all(len(run) > 1 for run in runs):
        return "".join(_name_token(run) for run in runs)
    return _name_token(word)


def change_string(old_string: str) -> str:
    """
    Функция для изменения строки преобразования
    "АВТОЗАПЧАСТЬ ДЛЯ Haval f7" в "Автозапчасть для HAVAL F7"
    """
    text = _NAME_WORD_RE.sub(_name_word, old_string)
    first = _NAME_WORD_RE.search(text)
    if first:
        start = first.start()
        text = text[:start] + text[start].upper() + text[start + 1:]
    return text


def preprocess_oem_number(oem_number: str) -> str:
    """
    Функция для предварительного обработки отправляемого номера запчасти.
    Удаляет все символы, кроме латинских букв и цифр.
    Переводит все символы в верхний регистр.
    Обрабатывает отправляемые номера запчасти таким образом,
    чтобы они были уникальными.
    :param oem_number:
    :return:
    """
    return re.sub(r"[^a-zA-Z0-9]", "", oem_number).upper()


def _truncate_if_needed(
    value: str | None,
    max_len: int,
    field_name: str,
) -> str | None:
    if value is None:
        return None
    if len(value) <= max_len:
        return value
    logger.warning(
        "AutoPart %s too long (%s > %s), truncating",
        field_name,
        len(value),
        max_len,
    )
    return value[:max_len]


class AutoPart(Base):
    """
    Модель Автозапчасть
    """

    brand_id = Column(Integer, ForeignKey("brand.id"), nullable=False)
    brand = relationship("Brand", back_populates="autoparts")
    oem_number = Column(String(MAX_LIGHT_OEM), nullable=False, index=True)
    name = Column(String(MAX_LIGHT_OEM), nullable=False)
    description = Column(Text, nullable=True)
    width = Column(Float, nullable=True)
    height = Column(Float, nullable=True)
    length = Column(Float, nullable=True)
    weight = Column(Float, nullable=True)
    photos = relationship("Photo", back_populates="autopart")
    purchase_price = Column(DECIMAL(10, 2), default=0)
    retail_price = Column(DECIMAL(10, 2), default=0)
    wholesale_price = Column(DECIMAL(10, 2), default=0)
    multiplicity = Column(
        Integer,
        default=1,
        server_default="1",
        nullable=False,
    )
    minimum_balance = Column(Integer, default=0)
    min_balance_auto = Column(Boolean, default=False)
    min_balance_user = Column(Boolean, default=False)
    comment = Column(Text, nullable=True, default="")
    barcode = Column(String(MAX_LIGHT_BARCODE), nullable=False, unique=True)
    # Категория «Честный знак» (маркировка РФ)
    honest_sign_category = Column(String(100), nullable=True)
    # Применение: на какие автомобили подходит запчасть
    applicability = Column(Text, nullable=True)
    # Карточка товара, созданная в Parts-Soft. Отдельный внешний ID не даёт
    # создать дубликат при повторной синхронизации, а исходный payload
    # сохраняет свойства и SEO-поля, для которых пока нет отдельных колонок.
    partssoft_product_id = Column(Integer, nullable=True, unique=True, index=True)
    partssoft_product_updated_at = Column(DateTime(timezone=True), nullable=True)
    partssoft_synced_at = Column(DateTime(timezone=True), nullable=True)
    partssoft_payload = Column(JSON, nullable=False, default=dict)

    # ── Обязательные реквизиты прайса ───────────────────────────────────────
    # Код ТН ВЭД ЕАЭС (10 знаков). Эталонный источник — графа 33 ГТД или УПД
    # поставщика; проставленный «по смыслу» код лучше помечать как ручной.
    tnved_code = Column(String(20), nullable=True, index=True)
    # ОКПД 2. Выводится из ТН ВЭД по переходным ключам, но соответствие
    # один-ко-многим и не исчерпывающее — итоговый выбор подтверждает человек.
    okpd2_code = Column(String(20), nullable=True)
    # None — не определено, False — не требует оценки соответствия,
    # True — требует. Разделено с номером, чтобы «Не требует сертификации»
    # можно было искать и считать, а не хранить строкой в поле номера.
    certification_required = Column(Boolean, nullable=True)
    eac_cert_number = Column(String(150), nullable=True)
    eac_cert_url = Column(String(500), nullable=True)
    eac_cert_valid_until = Column(Date, nullable=True)
    # Откуда взято значение: gtd | supplier_doc | registry | manual | rule
    regulatory_source = Column(String(32), nullable=True)
    __table_args__ = (
        UniqueConstraint("brand_id", "oem_number", name="uq_brand_oem_number"),
        CheckConstraint("width > 0", name="check_width_positive"),
        CheckConstraint("height > 0", name="check_height_positive"),
        CheckConstraint("length > 0", name="check_length_positive"),
        CheckConstraint("weight > 0", name="check_weight_positive"),
        CheckConstraint("purchase_price >= 0", name="check_purchase_price_non_negative"),
        CheckConstraint("retail_price >= 0", name="check_retail_price_non_negative"),
        CheckConstraint("wholesale_price >= 0", name="check_wholesale_price_non_negative"),
    )
    categories = relationship(
        "Category",
        secondary="autopart_category_association",
        back_populates="autoparts",
        lazy="selectin",
    )
    storage_locations = relationship(
        "StorageLocation",
        secondary="autopart_storage_association",
        back_populates="autoparts",
        lazy="selectin",
    )
    # Честный знак (M2M)
    honest_sign_categories = relationship(
        "HonestSignCategory",
        secondary="autopart_honest_sign_association",
        back_populates="autoparts",
        lazy="selectin",
    )
    # Применимость (M2M, дерево узлов)
    applicability_nodes = relationship(
        "ApplicabilityNode",
        secondary="autopart_applicability_association",
        back_populates="autoparts",
        lazy="selectin",
    )
    price_list_associations = relationship(
        "PriceListAutoPartAssociation",
        back_populates="autopart",
        cascade="all, delete-orphan",
    )
    customer_price_list_associations = relationship(
        "CustomerPriceListAutoPartAssociation",
        back_populates="autopart",
        cascade="all, delete-orphan",
    )
    # Сертификаты (M2M). Поля eac_cert_* выше — кэш действующего документа
    # для быстрой выгрузки прайса, источник истины здесь.
    certificates = relationship(
        "Certificate",
        secondary="autopart_certificate_association",
        back_populates="autoparts",
        lazy="selectin",
    )
    __mapper_args__ = {"polymorphic_identity": "autopart"}


@event.listens_for(AutoPart, "before_insert")
def preprocess_auto_part(mapper, connection, target):
    try:
        from dz_fastapi.models.brand import Brand

        # Преобразовать oem_number в верхний регистр
        # и удалить специальные символы
        target.oem_number = preprocess_oem_number(target.oem_number)
        target.oem_number = _truncate_if_needed(
            target.oem_number,
            MAX_LIGHT_OEM,
            "oem_number",
        )

        # Обработка имени
        target.name = change_string(target.name)
        target.name = _truncate_if_needed(
            target.name,
            MAX_LIGHT_OEM,
            "name",
        )

        # Обработка описания
        if target.description:
            target.description = change_string(target.description)

        if target.brand_id:
            brand_name_result = connection.execute(
                select(Brand.name).where(Brand.id == target.brand_id)
            ).fetchone()
            if brand_name_result:
                brand_name = brand_name_result[0]
                target.barcode = _build_autopart_barcode(
                    connection,
                    target,
                    brand_name,
                )
            else:
                raise ValueError("Brand not found")
        else:
            raise ValueError("Cannot create AutoPart without a brand")
    except Exception as e:
        logger.exception(f"Error in preprocess_auto_part: {e}")
        raise


@event.listens_for(AutoPart, "before_update")
def preprocess_auto_part_update(mapper, connection, target):
    state = inspect(target)

    if state.attrs.oem_number.history.has_changes():
        target.oem_number = preprocess_oem_number(target.oem_number)
    target.oem_number = _truncate_if_needed(
        target.oem_number,
        MAX_LIGHT_OEM,
        "oem_number",
    )

    if state.attrs.name.history.has_changes():
        target.name = change_string(target.name)
    target.name = _truncate_if_needed(
        target.name,
        MAX_LIGHT_OEM,
        "name",
    )

    if state.attrs.description.history.has_changes() and target.description:
        target.description = change_string(target.description)

    if state.attrs.brand_id.history.has_changes() or state.attrs.oem_number.history.has_changes():
        if not target.brand:
            raise ValueError("Нельзя изменить автозапчасть без указания бренда.")
        target.barcode = f"{target.brand.name}{target.oem_number}"
    target.barcode = _truncate_if_needed(
        target.barcode,
        MAX_LIGHT_BARCODE,
        "barcode",
    )


class Category(Base):
    """
    Модель Категория запчасти или детали автомобиля.
    """

    name = Column(String(MAX_NAME_CATEGORY), nullable=False, unique=True)
    parent_id = Column(Integer, ForeignKey("category.id"), nullable=True)
    children = relationship("Category", back_populates="parent", lazy="selectin")
    parent = relationship(
        "Category",
        remote_side=lambda: [Category.id],
        back_populates="children",
        lazy="selectin",
    )
    comment = Column(Text, nullable=True, default="")
    # Обратная связь «все запчасти категории/места/сертификата» не должна
    # подгружаться сама: при загрузке любой запчасти она тянула весь каталог
    # (гигабайты памяти и OOM). Нужна — грузим явно selectinload(...).
    autoparts = relationship(
        "AutoPart",
        secondary="autopart_category_association",
        lazy="noload",
        back_populates="categories",
    )


@event.listens_for(Category, "before_insert")
def preprocess_category(mapper, connection, target):
    """
    Преобразовать имя категории и удалить специальные символы
    :param mapper:
    :param connection:
    :param target:
    :return:
    """
    target.name = re.sub(r'[^\w\s\-\*\(\)""]', "", target.name)


@unique
class LocationType(StrEnum):
    SHELF = "shelf"  # стеллаж
    PALLET = "pallet"  # паллет
    BIN = "bin"  # ящик/корзина
    FLOOR = "floor"  # пол (напольное хранение)
    OTHER = "other"  # прочее


class StorageLocation(Base):
    """
    Модель Складское месторасположение запчасти.
    """

    name = Column(String(MAX_LIGHT_NAME_LOCATION), nullable=False, unique=True)
    warehouse_id = Column(
        Integer,
        ForeignKey("warehouse.id", ondelete="RESTRICT"),
        nullable=True,
        index=True,
    )
    location_type = Column(
        SAEnum(
            LocationType,
            name="locationtype",
            values_callable=lambda e: [x.value for x in e],
        ),
        nullable=True,
    )
    capacity = Column(Integer, nullable=True)  # max SKUs (None = unlimited)
    system_code = Column(String(50), nullable=True)
    # Обратная связь «все запчасти категории/места/сертификата» не должна
    # подгружаться сама: при загрузке любой запчасти она тянула весь каталог
    # (гигабайты памяти и OOM). Нужна — грузим явно selectinload(...).
    autoparts = relationship(
        "AutoPart",
        secondary="autopart_storage_association",
        back_populates="storage_locations",
        lazy="noload",
        cascade="all, delete",
    )
    warehouse = relationship(
        "Warehouse",
        back_populates="locations",
        lazy="joined",
    )
    __table_args__ = (
        CheckConstraint("name ~ '^[A-Z0-9 /-]+$'", name="latin_characters_only"),
        UniqueConstraint(
            "warehouse_id",
            "system_code",
            name="uq_storagelocation_warehouse_system_code",
        ),
    )

    @property
    def warehouse_name(self) -> str | None:
        warehouse = getattr(self, "warehouse", None)
        return warehouse.name if warehouse is not None else None

    @property
    def is_system(self) -> bool:
        return bool(self.system_code)


class Photo(Base):
    """
    Модель Фотография запчасти.
    """

    url = Column(String(MAX_LEN_WEBSITE), nullable=False, unique=True)
    autopart_id = Column(Integer, ForeignKey("autopart.id"))
    autopart = relationship("AutoPart", back_populates="photos")
    __table_args__ = (
        UniqueConstraint("url", "autopart_id", name="unique_photo"),
        {"extend_existing": True},
    )


autopart_storage_association = Table(
    "autopart_storage_association",
    Base.metadata,
    Column(
        "autopart_id",
        ForeignKey("autopart.id"),
        nullable=False,
    ),
    Column(
        "storage_location_id",
        ForeignKey("storagelocation.id"),
        nullable=False,
    ),
    UniqueConstraint(
        "autopart_id",
        "storage_location_id",
        name="unique_autopart_storage_location",
    ),
)

autopart_category_association = Table(
    "autopart_category_association",
    Base.metadata,
    Column(
        "autopart_id",
        ForeignKey("autopart.id"),
        nullable=False,
    ),
    Column(
        "category_id",
        ForeignKey("category.id"),
        nullable=False,
    ),
    PrimaryKeyConstraint("autopart_id", "category_id"),
    UniqueConstraint("autopart_id", "category_id", name="unique_autopart_category"),
)


class AutoPartPriceHistory(Base):
    """
    Модель для хранения истории по запчасти.
    """

    autopart_id = Column(Integer, ForeignKey("autopart.id"), nullable=False)
    provider_id = Column(Integer, ForeignKey("provider.id"), nullable=False)
    provider_config_id = Column(Integer, ForeignKey("providerpricelistconfig.id"), nullable=True)
    pricelist_id = Column(Integer, nullable=False, index=True)

    created_at = Column(
        DateTime(timezone=True),
        default=now_moscow,
        nullable=False,
    )
    price = Column(DECIMAL(10, 2), nullable=False)
    quantity = Column(Integer, nullable=False)

    autopart = relationship("AutoPart")
    provider = relationship("Provider")

    __table_args__ = (
        Index(
            "ix_autopartpricehistory_created_at",
            "created_at",
            postgresql_using="brin",
        ),
        Index(
            "idx_autopart_price_history_autopart_provider_created_at",
            "autopart_id",
            "provider_id",
            "provider_config_id",
            "created_at",
        ),
    )


class AutoPartRestockDecision(Base):
    autopart_id = Column(Integer, ForeignKey("autopart.id"), index=True)
    required_quantity = Column(Integer, nullable=False)
    decision_date = Column(DateTime, default=now_moscow)
    status = Column(
        SAEnum(
            TYPE_RESTOCK_DECISION_STATUS,
            values_callable=lambda enum: [e.name for e in enum],
            native_enum=True,
        ),
        default=TYPE_RESTOCK_DECISION_STATUS.NEW,
    )

    autopart = relationship("AutoPart")
    suppliers = relationship(
        "AutoPartRestockDecisionSupplier",
        cascade="all,delete-orphan",
        lazy="selectin",
        back_populates="restock_decision",
    )


class AutoPartRestockDecisionSupplier(Base):
    restock_decision_id = Column(Integer, ForeignKey("autopartrestockdecision.id"))
    supplier_id = Column(Integer, ForeignKey("provider.id"))
    status = Column(
        SAEnum(
            TYPE_SUPPLIER_DECISION_STATUS,
            values_callable=lambda enum: [e.name for e in enum],
            native_enum=True,
        ),
        default=TYPE_SUPPLIER_DECISION_STATUS.NEW,
    )

    send_method = Column(
        SAEnum(
            TYPE_SEND_METHOD,
            values_callable=lambda enum: [e.name for e in enum],
            native_enum=True,
        ),
        default=TYPE_SEND_METHOD.MAIL,
    )
    send_date = Column(DateTime, nullable=True)
    price = Column(DECIMAL(10, 2))
    quantity = Column(Integer, nullable=True)
    hash_key = Column(String(255), nullable=True, index=True)
    system_hash = Column(String(255), nullable=True, index=True)
    restock_decision = relationship("AutoPartRestockDecision", back_populates="suppliers")
    brand_name = Column(String)
    min_delivery_day = Column(Integer, default=1)
    max_delivery_day = Column(Integer, default=3)
    supplier = relationship("Provider")
    order_items = relationship("OrderItem", back_populates="restock_supplier")
    tracking_uuid = Column(String(36), default=lambda: str(uuid4()), unique=True, index=True)


class AutoPurchaseRun(Base):
    provider_config_id = Column(
        Integer, ForeignKey("providerpricelistconfig.id"), nullable=False, index=True
    )
    provider_id = Column(Integer, ForeignKey("provider.id"), nullable=False, index=True)
    initiated_by_user_id = Column(Integer, ForeignKey("app_user.id"), nullable=True, index=True)
    started_at = Column(DateTime(timezone=True), default=now_moscow, nullable=False)
    finished_at = Column(DateTime(timezone=True), nullable=True)
    status = Column(String(32), nullable=False, default="completed", index=True)
    mode = Column(String(32), nullable=False, default="draft_only", index=True)
    trigger_source = Column(String(32), nullable=False, default="manual")
    used_local_prices_only = Column(Boolean, default=False, nullable=False)
    settings_snapshot = Column(JSON, default=dict, nullable=False)
    summary_snapshot = Column(JSON, default=dict, nullable=False)

    items = relationship(
        "AutoPurchaseRunItem",
        cascade="all,delete-orphan",
        lazy="selectin",
        back_populates="run",
    )


class AutoPurchaseRunItem(Base):
    run_id = Column(Integer, ForeignKey("autopurchaserun.id"), nullable=False, index=True)
    autopart_id = Column(Integer, ForeignKey("autopart.id"), nullable=True, index=True)
    selected_supplier_id = Column(Integer, ForeignKey("provider.id"), nullable=True, index=True)
    sent_order_id = Column(Integer, ForeignKey("order.id"), nullable=True, index=True)
    sent_customer_id = Column(Integer, ForeignKey("customer.id"), nullable=True, index=True)

    oem_number = Column(String(MAX_LIGHT_OEM), nullable=False, index=True)
    brand_name = Column(String(MAX_LIGHT_NAME_LOCATION), nullable=True, index=True)
    autopart_name = Column(String(MAX_LIGHT_NAME_LOCATION), nullable=True)

    current_quantity = Column(Integer, default=0, nullable=False)
    latest_price = Column(DECIMAL(10, 2), nullable=True)
    minimum_balance = Column(Integer, default=0, nullable=False)
    multiplicity = Column(Integer, default=1, nullable=False)
    in_transit_qty = Column(Integer, default=0, nullable=False)
    sold_last_30_days = Column(Integer, default=0, nullable=False)
    sold_last_90_days = Column(Integer, default=0, nullable=False)

    avg_daily_30 = Column(DECIMAL(10, 2), nullable=True)
    avg_daily_90 = Column(DECIMAL(10, 2), nullable=True)
    avg_daily_blended = Column(DECIMAL(10, 2), nullable=True)
    estimated_days_left_30_days = Column(Integer, nullable=True)
    average_actual_lead_days = Column(DECIMAL(10, 2), nullable=True)
    lead_time_days_used = Column(DECIMAL(10, 2), nullable=True)
    safety_stock_days = Column(Integer, nullable=True)
    safety_stock_qty = Column(DECIMAL(10, 2), nullable=True)
    reorder_point = Column(DECIMAL(10, 2), nullable=True)
    target_stock = Column(Integer, nullable=True)
    recommended_order_qty = Column(Integer, default=0, nullable=False)

    decision_status = Column(String(32), nullable=False, index=True)
    autopurchase_mode = Column(String(32), nullable=False, index=True)
    missing_in_latest_pricelist = Column(Boolean, default=False, nullable=False)

    reason_codes = Column(JSON, default=list, nullable=False)
    reason_titles = Column(JSON, default=list, nullable=False)
    reasons = Column(JSON, default=list, nullable=False)
    abc_xyz = Column(JSON, default=dict, nullable=True)
    best_supplier_by_price = Column(JSON, default=dict, nullable=True)
    best_supplier_by_lead_time = Column(JSON, default=dict, nullable=True)
    recommended_supplier = Column(JSON, default=dict, nullable=True)
    draft_purchase_order = Column(JSON, default=dict, nullable=True)
    # Топ-10 предложений сайта (по цене): менеджер может вручную выбрать
    # другое предложение или распределить количество на несколько.
    top_site_offers = Column(JSON, default=list, nullable=True)
    # Сводное наличие Dragonzap по кросс-артикулам бренда Dragonzap.
    cross_group = Column(JSON, default=dict, nullable=True)
    sent_to_site_at = Column(DateTime(timezone=True), nullable=True)
    sent_order_number = Column(String(36), nullable=True)
    send_result_snapshot = Column(JSON, default=dict, nullable=True)

    run = relationship("AutoPurchaseRun", back_populates="items")
    autopart = relationship("AutoPart")
    selected_supplier = relationship("Provider")
    sent_order = relationship("Order")
    sent_customer = relationship("Customer")


class AutoPurchaseForecastSnapshot(Base):
    """Снимок решения автозаказа для контура «план vs факт».

    Пишется при завершении расчёта (строки с потребностью), через
    AUTOPURCHASE_FEEDBACK_DAYS сверяется с фактическим спросом.
    Отдельная лёгкая таблица: сами запуски хранятся только 3 последних.
    """

    __tablename__ = "autopurchaseforecastsnapshot"

    created_at = Column(
        DateTime(timezone=True),
        default=now_moscow,
        nullable=False,
        index=True,
    )
    run_id = Column(Integer, nullable=True, index=True)
    autopart_id = Column(Integer, ForeignKey("autopart.id"), nullable=True, index=True)
    oem_number = Column(String(MAX_LIGHT_OEM), nullable=False, index=True)
    brand_name = Column(String(MAX_LIGHT_NAME_LOCATION), nullable=True)

    # План на момент расчёта.
    forecast_avg_daily = Column(DECIMAL(10, 2), nullable=True)
    recommended_qty = Column(Integer, default=0, nullable=False)
    proposed_qty = Column(Integer, nullable=True)
    sent_qty = Column(Integer, nullable=True)
    purchase_price = Column(DECIMAL(10, 2), nullable=True)
    current_quantity_at_run = Column(Integer, default=0, nullable=False)
    target_stock = Column(Integer, nullable=True)

    # Факт после оценки.
    evaluated_at = Column(DateTime(timezone=True), nullable=True, index=True)
    actual_sold_qty = Column(Integer, nullable=True)
    actual_avg_daily = Column(DECIMAL(10, 2), nullable=True)
    forecast_error_pct = Column(DECIMAL(10, 2), nullable=True)
    current_quantity_at_eval = Column(Integer, nullable=True)
    outcome = Column(String(32), nullable=True, index=True)


class AutoPurchaseTopItem(Base):
    source = Column(String(32), nullable=False, default="file", index=True)
    autopart_id = Column(Integer, ForeignKey("autopart.id"), nullable=True, index=True)
    oem_number = Column(String(MAX_LIGHT_OEM), nullable=False, index=True)
    brand_name = Column(String(MAX_LIGHT_NAME_LOCATION), nullable=True, index=True)
    autopart_name = Column(String(MAX_LIGHT_OEM), nullable=True)
    rank = Column(Integer, nullable=False, default=0, index=True)
    sold_qty = Column(Integer, nullable=False, default=0)
    target_stock_qty = Column(Integer, nullable=False, default=0)
    is_active = Column(Boolean, nullable=False, default=True, index=True)
    note = Column(Text, nullable=True)
    imported_at = Column(DateTime(timezone=True), default=now_moscow, nullable=False)
    updated_at = Column(
        DateTime(timezone=True),
        default=now_moscow,
        onupdate=now_moscow,
        nullable=False,
    )
    raw_payload = Column(JSON, default=dict, nullable=False)

    autopart = relationship("AutoPart")

    __table_args__ = (
        UniqueConstraint(
            "source",
            "oem_number",
            "brand_name",
            name="uq_autopurchasetopitem_source_oem_brand",
        ),
    )


class AutoPurchaseExcludedItem(Base):
    autopart_id = Column(Integer, ForeignKey("autopart.id"), nullable=True, index=True)
    oem_number = Column(String(MAX_LIGHT_OEM), nullable=False, index=True)
    brand_name = Column(
        String(MAX_LIGHT_NAME_LOCATION),
        nullable=False,
        default="",
        index=True,
    )
    autopart_name = Column(String(MAX_LIGHT_OEM), nullable=True)
    reason = Column(Text, nullable=True)
    is_active = Column(Boolean, nullable=False, default=True, index=True)
    created_at = Column(DateTime(timezone=True), default=now_moscow, nullable=False)
    updated_at = Column(
        DateTime(timezone=True),
        default=now_moscow,
        onupdate=now_moscow,
        nullable=False,
    )

    autopart = relationship("AutoPart")

    __table_args__ = (
        UniqueConstraint(
            "oem_number",
            "brand_name",
            name="uq_autopurchaseexcludeditem_oem_brand",
        ),
    )


class AutoPartTurnoverSummary(Base):
    """Сводка по обороту позиции — считается ночной задачей, не вручную.

    Два независимых сигнала под одной крышей: скорость спроса по принятым
    заказам клиентов и скорость истощения остатка у
    поставщиков (из истории их прайсов) — сигнал спроса на рынке, а не
    у нас. Процентиль оборота считается внутри бренда: абсолютные цифры
    у шин и масляных фильтров несравнимы.
    """

    autopart_id = Column(
        Integer,
        ForeignKey("autopart.id", ondelete="CASCADE"),
        nullable=False,
    )
    sold_qty_30d = Column(Integer, nullable=False, default=0)
    sold_qty_90d = Column(Integer, nullable=False, default=0)
    daily_velocity_30d = Column(Float, nullable=False, default=0.0)
    daily_velocity_90d = Column(Float, nullable=False, default=0.0)
    order_count_30d = Column(Integer, nullable=False, default=0)
    customer_count_90d = Column(Integer, nullable=False, default=0)
    active_weeks_90d = Column(Integer, nullable=False, default=0)

    # Поля уже заложены отдельно от спроса по заказам. Пока фактические
    # отгрузки в системе ведутся не полностью, значения остаются NULL, а
    # интерфейс честно показывает, что источник факта ещё не подключён.
    shipped_qty_30d = Column(Integer, nullable=True)
    shipped_qty_90d = Column(Integer, nullable=True)
    shipments_data_available = Column(Boolean, nullable=False, default=False)

    supplier_count = Column(Integer, nullable=False, default=0)
    min_purchase_price = Column(DECIMAL(10, 2), nullable=True)
    avg_purchase_price = Column(DECIMAL(10, 2), nullable=True)
    median_purchase_price = Column(DECIMAL(10, 2), nullable=True)
    min_price_provider_id = Column(Integer, ForeignKey("provider.id"), nullable=True)
    min_price_provider_name = Column(String(255), nullable=True)
    min_price_pricelist_date = Column(Date, nullable=True)
    price_vs_90d_pct = Column(Float, nullable=True)

    # Средний наклон остатка у поставщиков за 30 дней (шт/день).
    # Отрицательное значение — остаток стабильно тает (высокий спрос
    # на рынке), положительное — накапливается.
    supplier_qty_trend_30d = Column(Float, nullable=True)
    trend_supplier_count = Column(Integer, nullable=False, default=0)
    declining_supplier_count = Column(Integer, nullable=False, default=0)
    supplier_trends = Column(JSON, nullable=False, default=list)

    # Складской и закупочный контекст. Эти показатели превращают отчёт из
    # списка популярности в объяснимую рекомендацию к заказу.
    current_stock_qty = Column(Integer, nullable=False, default=0)
    reserved_qty = Column(Integer, nullable=False, default=0)
    free_stock_qty = Column(Integer, nullable=False, default=0)
    in_transit_qty = Column(Integer, nullable=False, default=0)
    open_backlog_qty = Column(Integer, nullable=False, default=0)
    multiplicity = Column(Integer, nullable=False, default=1)
    lead_time_days = Column(Float, nullable=True)
    safety_stock_days = Column(Integer, nullable=False, default=7)
    target_stock_qty = Column(Integer, nullable=False, default=0)
    recommended_order_qty = Column(Integer, nullable=False, default=0)

    category_id = Column(Integer, ForeignKey("category.id"), nullable=True)
    category_name = Column(String(255), nullable=True)
    demand_score = Column(Float, nullable=False, default=0.0)
    market_score = Column(Float, nullable=False, default=0.0)
    price_score = Column(Float, nullable=False, default=0.0)
    recommendation_score = Column(Float, nullable=False, default=0.0, index=True)
    is_market_opportunity = Column(Boolean, nullable=False, default=False, index=True)

    turnover_percentile = Column(Float, nullable=True, index=True)
    is_top = Column(Boolean, nullable=False, default=False, index=True)

    updated_at = Column(
        DateTime(timezone=True),
        default=now_moscow,
        onupdate=now_moscow,
        nullable=False,
    )

    autopart = relationship("AutoPart")

    __table_args__ = (
        UniqueConstraint(
            "autopart_id",
            name="uq_autopartturnoversummary_autopart_id",
        ),
    )


class ScannedCodeAlias(Base):
    """Штрихкод, привязанный вручную к товару (оригинальные коды запчастей)."""

    code = Column(String(128), nullable=False, unique=True, index=True)
    autopart_id = Column(
        Integer, ForeignKey("autopart.id", ondelete="CASCADE"),
        nullable=False, index=True,
    )
    created_at = Column(DateTime(timezone=True), nullable=False, default=now_moscow)
    created_by_user_id = Column(
        Integer, ForeignKey("app_user.id", ondelete="SET NULL"), nullable=True,
    )

    autopart = relationship("AutoPart")


class ScanLog(Base):
    """Журнал сканов: что сканировали и нашлось ли (для настройки разбора кодов)."""

    code = Column(String(128), nullable=False, index=True)
    kind = Column(String(40), nullable=True)
    found = Column(Boolean, nullable=False, default=False)
    source = Column(String(20), nullable=False, default="server")
    context = Column(String(60), nullable=True)
    user_id = Column(
        Integer, ForeignKey("app_user.id", ondelete="SET NULL"),
        nullable=True, index=True,
    )
    created_at = Column(
        DateTime(timezone=True), nullable=False, default=now_moscow, index=True,
    )

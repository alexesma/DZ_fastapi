"""Реализации по исходящим УПД Диадока, оформленным вне системы.

Реализации оформляют в 1С, а УПД уходит клиенту через Диадок. Чтобы такие
продажи были видны в системе (список реализаций, анализ), по УПД создаётся
``ShipmentDocument`` со статусом ``IMPORTED``. Он не списывает остатки, не
уходит в 1С и не попадает в конвейер ЭДО: те отбирают только DRAFT/POSTED.

Защита от дублей: один УПД — одна реализация (``source_diadoc_document_id``),
а если в системе уже есть наша реализация того же клиента с той же суммой
в пределах нескольких дней, УПД считается её отправкой и не импортируется.
"""

from __future__ import annotations

import logging
import os
import re
from datetime import date, datetime, time, timedelta
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Optional

from sqlalchemy import delete, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from dz_fastapi.core.time import MOSCOW_TZ, now_moscow
from dz_fastapi.crud.brand import brand_crud
from dz_fastapi.models.autopart import AutoPart, preprocess_oem_number
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.diadoc import DiadocOutgoingDocument
from dz_fastapi.models.inventory import (
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
    StockLot,
    SyncStatus,
)
from dz_fastapi.models.partner import Customer, CustomerOrder, CustomerOrderItem
from dz_fastapi.services.diadoc_direction import get_our_inn
from dz_fastapi.services.upd_xml import UpdXmlDocument, extract_document_parties, parse_upd_xml

logger = logging.getLogger("dz_fastapi")

UPD_TYPE = "UniversalTransferDocument"
DUPLICATE_WINDOW_DAYS = 3
KNOWN_VAT_RATES = (Decimal("0"), Decimal("10"), Decimal("20"), Decimal("22"))
DEFAULT_VAT = Decimal("22")


def _q2(value: Decimal) -> Decimal:
    return value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def _vat_rate(net_price: Optional[float], total: Optional[float], qty: Optional[int]) -> Decimal:
    """Ставка НДС по строке: брутто / нетто, привязанная к известным ставкам."""
    if not net_price or not total or not qty:
        return DEFAULT_VAT
    ratio = Decimal(str(total)) / (Decimal(str(net_price)) * Decimal(qty))
    percent = (ratio - 1) * 100
    return min(KNOWN_VAT_RATES, key=lambda rate: abs(rate - percent))


async def _find_customer(
    session: AsyncSession, outgoing: DiadocOutgoingDocument, buyer_inn: Optional[str]
) -> Optional[Customer]:
    if outgoing.customer_id:
        return await session.get(Customer, outgoing.customer_id)
    if buyer_inn:
        return (
            (await session.execute(select(Customer).where(Customer.inn == buyer_inn)))
            .scalars()
            .first()
        )
    return None


_WORD_RE = re.compile(r"[0-9a-zа-яё]{3,}", re.IGNORECASE)
_BRAND_CLEAN_RE = re.compile(r"[^0-9a-zа-яё]+", re.IGNORECASE)
MIN_BRAND_LEN = 3


def _brand_key(value: Optional[str]) -> str:
    return _BRAND_CLEAN_RE.sub("", (value or "").lower().replace("ё", "е"))


class BrandIndex:
    """Бренды с синонимами: ключ названия -> канонический бренд."""

    def __init__(self, brands: list[Brand]):
        canonical = brand_crud.build_canonical_brand_map(brands)
        self.canonical_id: dict[int, int] = {b.id: canonical.get(b.id, b).id for b in brands}
        self.id_by_key: dict[str, int] = {}
        for brand in brands:
            key = _brand_key(brand.name)
            if len(key) >= MIN_BRAND_LEN:
                self.id_by_key[key] = self.canonical_id[brand.id]

    def canonical(self, brand_id: Optional[int]) -> Optional[int]:
        if brand_id is None:
            return None
        return self.canonical_id.get(brand_id, brand_id)

    def brands_in_text(self, text: Optional[str]) -> set[int]:
        """Канонические бренды, названия которых встречаются в тексте строки УПД."""
        words = {_brand_key(w) for w in _WORD_RE.findall(text or "")}
        found = {self.id_by_key[w] for w in words if w in self.id_by_key}
        compact = _brand_key(text)
        for key, brand_id in self.id_by_key.items():
            if len(key) >= 4 and key in compact:
                found.add(brand_id)
        return found


async def load_brand_index(session: AsyncSession) -> BrandIndex:
    return BrandIndex(await brand_crud.get_multi_with_synonyms(session))


def _name_tokens(value: Optional[str]) -> set[str]:
    return {w.lower().replace("ё", "е") for w in _WORD_RE.findall(value or "")}


OWN_BRAND_KEY = "dragonzap"
OWN_ARTICLE_PREFIX = "DZ"


async def _pick_group_by_stock_or_name(
    session: AsyncSession,
    groups: dict[Optional[int], list[AutoPart]],
    name: Optional[str],
    article: Optional[str] = None,
    brands: Optional["BrandIndex"] = None,
) -> Optional[list[AutoPart]]:
    """Выбор среди нескольких брендов одного артикула, когда бренд в строке не назван.

    Сначала берём тот, у которого были партии на складе (продавали со склада).
    Если партий нет нигде, артикул с префиксом DZ — собственный бренд DRAGONZAP.
    Затем, если вариантов несколько, — тот, чьё название ближе к строке УПД; при
    равенстве названий — собственный бренд DRAGONZAP. Иначе привязку не делаем.
    """
    part_ids = [p.id for group in groups.values() for p in group]
    lots = dict(
        (
            await session.execute(
                select(StockLot.autopart_id, func.count(StockLot.id))
                .where(StockLot.autopart_id.in_(part_ids))
                .group_by(StockLot.autopart_id)
            )
        ).all()
    )
    scored = {key: sum(lots.get(p.id, 0) for p in group) for key, group in groups.items()}
    best = max(scored.values())
    if best > 0:
        leaders = [key for key, value in scored.items() if value == best]
        if len(leaders) == 1:
            return groups[leaders[0]]
    else:
        leaders = list(groups)
        own_id = brands.id_by_key.get(OWN_BRAND_KEY) if brands is not None else None
        if (
            own_id in leaders
            and (article or "").strip().upper().startswith(OWN_ARTICLE_PREFIX)
        ):
            return groups[own_id]
    wanted = _name_tokens(name)
    similarity = {
        key: max(
            (len(wanted & _name_tokens(p.name)) for p in groups[key]),
            default=0,
        )
        for key in leaders
    }
    top = max(similarity.values())
    winners = [key for key, value in similarity.items() if value == top]
    if top > 0 and len(winners) == 1:
        return groups[winners[0]]
    # Название не различило бренды (у каталожных копий одно и то же имя): среди
    # равных предпочитаем собственный бренд, под которым мы и торгуем.
    own_id = brands.id_by_key.get(OWN_BRAND_KEY) if brands is not None else None
    if top > 0 and own_id is not None and own_id in winners:
        return groups[own_id]
    return None


def _is_non_working_day(day: date) -> bool:
    if day.weekday() >= 5:
        return True
    try:
        import holidays

        return day in holidays.country_holidays("RU")
    except Exception:  # noqa: BLE001 - календарь не должен ломать импорт
        return False


def previous_working_day(day: date) -> date:
    """Ближайший рабочий день перед указанным (с учётом выходных и праздников)."""
    current = day - timedelta(days=1)
    for _ in range(14):
        if not _is_non_working_day(current):
            return current
        current -= timedelta(days=1)
    return day - timedelta(days=1)


def order_lookback_days(moment: datetime) -> int:
    """Глубина поиска заказов клиента в днях до даты реализации.

    Окно начинается с предыдущего рабочего дня: со вторника по пятницу это вчера
    и сегодня, в понедельник — пятница, суббота, воскресенье и понедельник; после
    праздников — последний рабочий день перед ними.
    """
    day = moment.date()
    return (day - previous_working_day(day)).days


async def load_recent_order_parts(
    session: AsyncSession, customer_id: Optional[int], moment: datetime
) -> dict[str, set[int]]:
    """Номенклатура из свежих заказов клиента: нормализованный артикул -> id позиций.

    Реализации почти всегда рождаются из заказов клиентов, а в позиции заказа
    уже определена фактическая номенклатура (бренд и артикул). Это самый
    надёжный признак, когда бренд в строке УПД не назван.
    """
    if customer_id is None:
        return {}
    since = datetime.combine(
        (moment - timedelta(days=order_lookback_days(moment))).date(), time.min, tzinfo=MOSCOW_TZ
    )
    until = datetime.combine((moment + timedelta(days=1)).date(), time.min, tzinfo=MOSCOW_TZ)
    rows = (
        await session.execute(
            select(
                CustomerOrderItem.oem,
                CustomerOrderItem.actual_oem,
                CustomerOrderItem.autopart_id,
            )
            .join(CustomerOrder, CustomerOrder.id == CustomerOrderItem.order_id)
            .where(
                CustomerOrder.customer_id == customer_id,
                CustomerOrder.received_at >= since,
                CustomerOrder.received_at < until,
                CustomerOrderItem.autopart_id.is_not(None),
                func.coalesce(CustomerOrderItem.ship_qty, 0) > 0,
            )
        )
    ).all()
    index: dict[str, set[int]] = {}
    for oem, actual_oem, autopart_id in rows:
        for raw in (oem, actual_oem):
            key = preprocess_oem_number(str(raw)) if raw else None
            if key:
                index.setdefault(key, set()).add(int(autopart_id))
    return index


async def _find_autopart(
    session: AsyncSession,
    article: Optional[str],
    name: Optional[str],
    brands: BrandIndex,
    order_parts: Optional[dict[str, set[int]]] = None,
) -> tuple[Optional[int], Optional[str]]:
    """Номенклатура по артикулу и бренду (с учётом синонимов брендов).

    Название строки не сопоставляется: оно в 1С свободное. В УПД бренда нет
    отдельным полем, поэтому ищем его упоминание в тексте строки. Если у
    артикула один бренд (или все бренды — синонимы друг друга), берём его.
    Если брендов несколько, сначала смотрим номенклатуру из свежих заказов этого
    клиента (если она однозначна); если же в строке бренд не назван, выбираем
    тот, у которого были партии на складе, затем ближайший по названию; если и это не помогло,
    привязку не делаем: ошибочная связь хуже, чем строка «на сопоставление».
    """
    if not article:
        return None, None
    normalized = preprocess_oem_number(str(article))
    if not normalized:
        return None, None
    parts = (
        (
            await session.execute(
                select(AutoPart).where(AutoPart.oem_number == normalized).order_by(AutoPart.id)
            )
        )
        .scalars()
        .all()
    )
    if not parts:
        return None, None
    groups: dict[Optional[int], list[AutoPart]] = {}
    for part in parts:
        groups.setdefault(brands.canonical(part.brand_id), []).append(part)
    if len(groups) > 1 and order_parts:
        # Заказы этого клиента за последние дни называют фактическую номенклатуру.
        ordered = order_parts.get(normalized, set()) & {int(p.id) for p in parts}
        if len(ordered) == 1:
            return next(iter(ordered)), "order"
    if len(groups) > 1:
        mentioned = brands.brands_in_text(name) & set(groups)
        if len(mentioned) == 1:
            group = groups[next(iter(mentioned))]
        else:
            group = await _pick_group_by_stock_or_name(
                session, groups, name, article=article, brands=brands
            )
            if group is None:
                return None, None
    else:
        group = next(iter(groups.values()))
    return int(group[0].id), "exact"


def _document_datetime(upd: UpdXmlDocument, outgoing: DiadocOutgoingDocument) -> datetime:
    day: Optional[date] = upd.shipment_date or upd.document_date or outgoing.document_date
    if day is None:
        return now_moscow()
    return datetime(day.year, day.month, day.day, 12, 0, tzinfo=MOSCOW_TZ)


async def _duplicate_of_system_shipment(
    session: AsyncSession,
    *,
    customer_id: Optional[int],
    total: Decimal,
    moment: datetime,
) -> Optional[int]:
    """Наша собственная реализация того же клиента на ту же сумму рядом по дате."""
    if customer_id is None or total <= 0:
        return None
    rows = (
        (
            await session.execute(
                select(ShipmentDocument).where(
                    ShipmentDocument.customer_id == customer_id,
                    ShipmentDocument.status.in_(
                        [ShipmentDocumentStatus.DRAFT, ShipmentDocumentStatus.POSTED]
                    ),
                    ShipmentDocument.doc_date >= moment - timedelta(days=DUPLICATE_WINDOW_DAYS),
                    ShipmentDocument.doc_date <= moment + timedelta(days=DUPLICATE_WINDOW_DAYS),
                )
            )
        )
        .scalars()
        .all()
    )
    for shipment in rows:
        shipment_total = sum(
            (Decimal(str(item.price or 0)) * item.quantity for item in shipment.items),
            Decimal("0"),
        )
        if abs(_q2(shipment_total) - total) <= Decimal("1.00"):
            return int(shipment.id)
    return None


def _mark(outgoing: DiadocOutgoingDocument, **info: Any) -> None:
    outgoing.metadata_json = {**(outgoing.metadata_json or {}), "shipment_import": info}


async def _maybe_apply_stock(
    session: AsyncSession, document: ShipmentDocument, environment: Optional[str]
) -> None:
    """Проводит импортную реализацию по остаткам, если включено и дата не раньше старта."""
    from dz_fastapi.services.diadoc_shipment_posting import (
        apply_imported_shipment_stock,
        stock_start_date,
    )

    start = await stock_start_date(session, environment)
    if start is None or document.doc_date.date() < start:
        return
    try:
        async with session.begin_nested():
            await apply_imported_shipment_stock(session, document.id)
    except Exception as exc:  # noqa: BLE001 - импорт накладной не должен падать из-за остатков
        logger.exception("Imported shipment %s: stock not applied", document.id)
        document.notes = "\n".join(
            filter(None, [document.notes, f"Списание остатков не выполнено: {exc}"[:300]])
        )


async def import_shipment_from_outgoing_upd(
    session: AsyncSession,
    outgoing: DiadocOutgoingDocument,
    *,
    our_inn: Optional[str] = None,
    brand_index: Optional[BrandIndex] = None,
) -> dict[str, Any]:
    """Создаёт импортную реализацию по одному исходящему УПД."""
    existing = await session.scalar(
        select(ShipmentDocument.id).where(ShipmentDocument.source_diadoc_document_id == outgoing.id)
    )
    if existing is not None:
        return {"created": False, "reason": "already_imported", "shipment_id": existing}
    if outgoing.type_named_id != UPD_TYPE:
        return {"created": False, "reason": "not_upd"}
    if outgoing.status in ("revoked", "rejected"):
        _mark(outgoing, skipped="revoked")
        session.add(outgoing)
        return {"created": False, "reason": "revoked"}
    path = os.path.abspath(outgoing.local_file_path) if outgoing.local_file_path else None
    if not path or not os.path.exists(path):
        return {"created": False, "reason": "no_file"}

    with open(path, "rb") as fh:
        payload = fh.read()
    try:
        upd = parse_upd_xml(payload)
    except ValueError as exc:
        _mark(outgoing, skipped="unparsable", error=str(exc)[:200])
        session.add(outgoing)
        return {"created": False, "reason": "unparsable"}
    parties = extract_document_parties(payload)
    if our_inn and parties and parties.seller_inn and parties.seller_inn != our_inn:
        _mark(outgoing, skipped="seller_is_not_us")
        session.add(outgoing)
        return {"created": False, "reason": "seller_is_not_us"}
    if not upd.items:
        _mark(outgoing, skipped="no_items")
        session.add(outgoing)
        return {"created": False, "reason": "no_items"}

    customer = await _find_customer(session, outgoing, parties.buyer_inn if parties else None)
    moment = _document_datetime(upd, outgoing)
    total = _q2(Decimal(str(upd.total_with_vat or 0)))
    duplicate_id = await _duplicate_of_system_shipment(
        session,
        customer_id=customer.id if customer else None,
        total=total,
        moment=moment,
    )
    if duplicate_id is not None:
        _mark(outgoing, skipped="system_shipment_exists", shipment_id=duplicate_id)
        session.add(outgoing)
        return {"created": False, "reason": "system_shipment_exists", "shipment_id": duplicate_id}

    number = upd.document_number or outgoing.document_number
    document = ShipmentDocument(
        doc_number=str(number) if number else None,
        doc_date=moment,
        status=ShipmentDocumentStatus.IMPORTED,
        customer_id=customer.id if customer else None,
        reason=f"Импорт из Диадока: УПД № {number or '—'} от {moment:%d.%m.%Y}",
        sync_status=SyncStatus.SYNCED,
        source_diadoc_document_id=outgoing.id,
    )
    session.add(document)
    await session.flush()

    matched = 0
    review: list[dict[str, Any]] = []
    if brand_index is None:
        brand_index = await load_brand_index(session)
    order_parts = await load_recent_order_parts(
        session, customer.id if customer else None, moment
    )
    order_items = await load_recent_order_items(session, customer.id if customer else None, moment)
    order_lines = await load_order_lines_by_article(
        session, customer.id if customer else None, moment
    )
    linked_order_items: set[int] = set()
    for line in upd.items:
        if not line.quantity or line.quantity <= 0:
            continue
        ordered = await pick_order_line_for_article(
            session, order_lines, line.oem_number, int(line.quantity), linked_order_items
        )
        if ordered is not None and ordered["autopart_id"] is not None:
            autopart_id, match = ordered["autopart_id"], "order"
        else:
            autopart_id, match = await _find_autopart(
                session, line.oem_number, line.name, brand_index, order_parts
            )
        gross_unit = (
            _q2(Decimal(str(line.total_with_vat)) / line.quantity)
            if line.total_with_vat
            else _q2(Decimal(str(line.price or 0)))
        )
        vat_rate = _vat_rate(line.price, line.total_with_vat, line.quantity)
        vat_amount = None
        if line.price and line.total_with_vat:
            vat_amount = _q2(
                Decimal(str(line.total_with_vat)) - Decimal(str(line.price)) * line.quantity
            )
        elif line.total_with_vat:
            # В строке нет цены без НДС: считаем НДС из суммы по ставке.
            total_line = Decimal(str(line.total_with_vat))
            vat_amount = _q2(total_line - total_line / (1 + vat_rate / 100))
        details = {
            "import_article": line.oem_number,
            "import_gtd_number": line.gtd_code,
            "import_country_code": line.country_code,
            "import_country_name": line.country_name,
            "import_marking_codes": list(line.marking_codes or []) or None,
            "import_vat_amount": vat_amount,
        }
        if autopart_id is None:
            review.append(
                {
                    "line": line.line_number,
                    "article": line.oem_number,
                    "name": line.name,
                    "quantity": line.quantity,
                    "price": str(gross_unit),
                    "vat_rate": str(vat_rate),
                    "vat_amount": str(vat_amount) if vat_amount is not None else None,
                    "gtd": line.gtd_code,
                    "country_code": line.country_code,
                    "country_name": line.country_name,
                    "marking_codes": list(line.marking_codes or []),
                }
            )
            continue
        order_item_id = (
            ordered["item_id"]
            if ordered is not None
            else await pick_order_item(
                session,
                order_items.get(int(autopart_id), []),
                int(line.quantity),
                linked_order_items,
            )
        )
        if order_item_id is not None:
            linked_order_items.add(order_item_id)
        session.add(
            ShipmentDocumentItem(
                document_id=document.id,
                autopart_id=autopart_id,
                customer_order_item_id=order_item_id,
                customer_oem=line.oem_number,
                customer_name=(line.name or "")[:512] or None,
                quantity=line.quantity,
                price=gross_unit,
                vat_rate=vat_rate,
                import_match=match,
                **details,
            )
        )
        matched += 1
    document.import_review = review or None
    notes = [f"Сумма УПД с НДС: {total}. Строк в УПД: {len(upd.items)}, сопоставлено: {matched}."]
    if review:
        notes.append(
            f"На сопоставление: {len(review)} (артикул не найден или бренд не определён)."
        )
    if customer is None:
        notes.append("Клиент не определён по ящику и ИНН покупателя.")
    document.notes = "\n".join(notes)
    _mark(outgoing, shipment_id=document.id, matched=matched, unmatched=len(review))
    session.add_all([document, outgoing])
    await session.flush()
    await _maybe_apply_stock(session, document, outgoing.environment)
    return {
        "created": True,
        "reason": "created",
        "shipment_id": document.id,
        "matched": matched,
        "unmatched": len(review),
    }


async def apply_import_gtd_to_lots(
    session: AsyncSession, *, autopart_ids: Optional[list[int]] = None
) -> dict[str, int]:
    """Записывает ГТД из импортных УПД в остатки без ГТД.

    ГТД из старой системы — единственный источник данных по партиям, которые
    уже оприходованы. Для каждой позиции берётся ГТД самой свежей по дате
    УПД (остаток обычно из последних партий), заполняются только пустые
    поля активных партий; уже записанные ГТД не перезаписываются.
    """
    query = (
        select(
            ShipmentDocumentItem.autopart_id,
            ShipmentDocumentItem.import_gtd_number,
            ShipmentDocumentItem.import_country_code,
            ShipmentDocumentItem.import_country_name,
        )
        .join(ShipmentDocument, ShipmentDocument.id == ShipmentDocumentItem.document_id)
        .where(
            ShipmentDocument.status == ShipmentDocumentStatus.IMPORTED,
            ShipmentDocumentItem.autopart_id.is_not(None),
            ShipmentDocumentItem.import_gtd_number.is_not(None),
            ShipmentDocumentItem.import_gtd_number != "",
        )
        .order_by(ShipmentDocument.doc_date, ShipmentDocumentItem.id)
    )
    if autopart_ids is not None:
        if not autopart_ids:
            return {"positions": 0, "lots": 0}
        query = query.where(ShipmentDocumentItem.autopart_id.in_(autopart_ids))
    latest: dict[int, tuple[str, Optional[str], Optional[str]]] = {}
    for autopart_id, gtd, country_code, country_name in (await session.execute(query)).all():
        latest[int(autopart_id)] = (gtd.strip()[:64], country_code, country_name)
    lots_updated = 0
    positions = 0
    for autopart_id, (gtd, country_code, country_name) in latest.items():
        lots = (
            (
                await session.execute(
                    select(StockLot).where(
                        StockLot.autopart_id == autopart_id,
                        StockLot.remaining_quantity > 0,
                        or_(StockLot.gtd_number.is_(None), StockLot.gtd_number == ""),
                    )
                )
            )
            .scalars()
            .all()
        )
        if not lots:
            continue
        positions += 1
        for lot in lots:
            lot.gtd_number = gtd
            if not lot.country_code and country_code:
                lot.country_code = country_code[:16]
            if not lot.country_name and country_name:
                lot.country_name = country_name[:120]
            lots_updated += 1
    return {"positions": positions, "lots": lots_updated}


async def import_pending_upd_shipments(
    session: AsyncSession, *, environment: str, limit: int = 200
) -> dict[str, Any]:
    """Реализации по ещё не обработанным внешним исходящим УПД."""
    our_inn = await get_our_inn(session, environment)
    rows = (
        (
            await session.execute(
                select(DiadocOutgoingDocument)
                .outerjoin(
                    ShipmentDocument,
                    ShipmentDocument.source_diadoc_document_id == DiadocOutgoingDocument.id,
                )
                .where(
                    DiadocOutgoingDocument.environment == environment,
                    DiadocOutgoingDocument.source_type == "diadoc_external",
                    DiadocOutgoingDocument.type_named_id == UPD_TYPE,
                    ShipmentDocument.id.is_(None),
                    DiadocOutgoingDocument.metadata_json[("shipment_import", "skipped")]
                    .as_string()
                    .is_(None),
                )
                .order_by(DiadocOutgoingDocument.id)
                .limit(max(1, int(limit)))
            )
        )
        .scalars()
        .all()
    )
    result: dict[str, Any] = {"checked": 0, "created": 0, "skipped": {}, "errors": []}
    brand_index = await load_brand_index(session)
    for outgoing in rows:
        result["checked"] += 1
        try:
            async with session.begin_nested():
                item = await import_shipment_from_outgoing_upd(
                    session, outgoing, our_inn=our_inn, brand_index=brand_index
                )
        except Exception as exc:  # noqa: BLE001
            logger.exception("Shipment import failed for diadoc doc %s", outgoing.id)
            result["errors"].append(f"{outgoing.id}: {exc}"[:300])
            continue
        if item["created"]:
            result["created"] += 1
        else:
            reason = item["reason"]
            result["skipped"][reason] = result["skipped"].get(reason, 0) + 1
    await session.flush()
    result["gtd"] = await apply_import_gtd_to_lots(session)
    await session.commit()
    return result


async def resolve_review_line(
    session: AsyncSession,
    shipment: ShipmentDocument,
    *,
    index: int,
    autopart_id: int,
    match: str = "manual",
    order_item_id: Optional[int] = None,
) -> ShipmentDocumentItem:
    """Сопоставляет строку «на сопоставление» с номенклатурой (по умолчанию вручную)."""
    if shipment.status != ShipmentDocumentStatus.IMPORTED:
        raise ValueError("Сопоставление доступно только для импортных реализаций")
    lines = list(shipment.import_review or [])
    if not 0 <= index < len(lines):
        raise ValueError("Строка не найдена")
    if await session.get(AutoPart, autopart_id) is None:
        raise ValueError("Номенклатура не найдена")
    line = lines.pop(index)
    item = ShipmentDocumentItem(
        document_id=shipment.id,
        autopart_id=autopart_id,
        customer_oem=line.get("article"),
        customer_name=(line.get("name") or "")[:512] or None,
        quantity=int(line["quantity"]),
        price=Decimal(str(line.get("price") or 0)),
        vat_rate=Decimal(str(line.get("vat_rate") or DEFAULT_VAT)),
        import_article=line.get("article"),
        import_match=match,
        import_gtd_number=line.get("gtd"),
        import_country_code=line.get("country_code"),
        import_country_name=line.get("country_name"),
        import_marking_codes=line.get("marking_codes") or None,
        import_vat_amount=(
            Decimal(str(line["vat_amount"])) if line.get("vat_amount") is not None else None
        ),
    )
    order_items = await load_recent_order_items(session, shipment.customer_id, shipment.doc_date)
    taken = {
        int(value)
        for value in (
            await session.execute(
                select(ShipmentDocumentItem.customer_order_item_id).where(
                    ShipmentDocumentItem.document_id == shipment.id,
                    ShipmentDocumentItem.customer_order_item_id.is_not(None),
                )
            )
        )
        .scalars()
        .all()
    }
    item.customer_order_item_id = (
        order_item_id
        if order_item_id is not None
        else await pick_order_item(
            session, order_items.get(int(autopart_id), []), int(item.quantity), taken
        )
    )
    session.add(item)
    shipment.import_review = lines or None
    session.add(shipment)
    await session.flush()
    await apply_import_gtd_to_lots(session, autopart_ids=[autopart_id])
    if shipment.stock_applied_at is not None:
        from dz_fastapi.services.diadoc_shipment_posting import apply_item_stock

        await apply_item_stock(session, shipment, item)
    return item


async def create_part_for_review_line(
    session: AsyncSession,
    shipment: ShipmentDocument,
    *,
    index: int,
    brand_id: int,
    name: Optional[str] = None,
    oem_number: Optional[str] = None,
) -> AutoPart:
    """Создаёт позицию номенклатуры по строке «на сопоставление» и связывает с ней.

    Артикул и название берутся из строки УПД (их можно переопределить). Если
    такая пара «бренд + артикул» уже есть, новая карточка не создаётся.
    """
    lines = list(shipment.import_review or [])
    if not 0 <= index < len(lines):
        raise ValueError("Строка не найдена")
    if await session.get(Brand, brand_id) is None:
        raise ValueError("Бренд не найден")
    line = lines[index]
    article = preprocess_oem_number(oem_number or line.get("article") or "")
    if not article:
        raise ValueError("В строке нет артикула: укажите его вручную")
    title = (name or line.get("name") or article).strip().strip('"').strip()[:255] or article
    part = (
        await session.execute(
            select(AutoPart).where(AutoPart.brand_id == brand_id, AutoPart.oem_number == article)
        )
    ).scalar_one_or_none()
    if part is None:
        part = AutoPart(brand_id=brand_id, oem_number=article, name=title)
        session.add(part)
        await session.flush()
    return part


async def load_recent_order_items(
    session: AsyncSession, customer_id: Optional[int], moment: datetime
) -> dict[int, list[dict[str, Any]]]:
    """Позиции свежих заказов клиента по номенклатуре (для постоянной связи строки)."""
    if customer_id is None:
        return {}
    since = datetime.combine(
        (moment - timedelta(days=order_lookback_days(moment))).date(), time.min, tzinfo=MOSCOW_TZ
    )
    until = datetime.combine((moment + timedelta(days=1)).date(), time.min, tzinfo=MOSCOW_TZ)
    rows = (
        await session.execute(
            select(
                CustomerOrderItem.id,
                CustomerOrderItem.autopart_id,
                CustomerOrderItem.ship_qty,
                CustomerOrder.id,
                CustomerOrder.received_at,
            )
            .join(CustomerOrder, CustomerOrder.id == CustomerOrderItem.order_id)
            .where(
                CustomerOrder.customer_id == customer_id,
                CustomerOrder.received_at >= since,
                CustomerOrder.received_at < until,
                CustomerOrderItem.autopart_id.is_not(None),
                func.coalesce(CustomerOrderItem.ship_qty, 0) > 0,
            )
            .order_by(CustomerOrder.received_at, CustomerOrderItem.id)
        )
    ).all()
    index: dict[int, list[dict[str, Any]]] = {}
    for item_id, autopart_id, ship_qty, order_id, received_at in rows:
        index.setdefault(int(autopart_id), []).append(
            {
                "item_id": int(item_id),
                "order_id": int(order_id),
                "ship_qty": int(ship_qty or 0),
                "received_at": received_at,
            }
        )
    return index


async def load_order_lines_by_article(
    session: AsyncSession, customer_id: Optional[int], moment: datetime
) -> dict[str, list[dict[str, Any]]]:
    """Позиции свежих заказов клиента по артикулу клиента (и по фактическому артикулу).

    Заказ клиента приходит до вечера и отгружается в тот же день целиком, так что
    артикул из УПД надёжнее всего искать среди его заказов: там уже определена
    фактическая номенклатура, даже если её артикул другой (замена, свой бренд).
    Строки заказа без номенклатуры (заказ у поставщика) тоже берутся: по ним
    находится поставщик для технического прихода.
    """
    if customer_id is None:
        return {}
    since = datetime.combine(
        (moment - timedelta(days=order_lookback_days(moment))).date(), time.min, tzinfo=MOSCOW_TZ
    )
    until = datetime.combine((moment + timedelta(days=1)).date(), time.min, tzinfo=MOSCOW_TZ)
    rows = (
        await session.execute(
            select(
                CustomerOrderItem.id,
                CustomerOrderItem.oem,
                CustomerOrderItem.actual_oem,
                CustomerOrderItem.autopart_id,
                CustomerOrderItem.ship_qty,
                CustomerOrder.id,
                CustomerOrder.received_at,
            )
            .join(CustomerOrder, CustomerOrder.id == CustomerOrderItem.order_id)
            .where(
                CustomerOrder.customer_id == customer_id,
                CustomerOrder.received_at >= since,
                CustomerOrder.received_at < until,
                func.coalesce(CustomerOrderItem.ship_qty, 0) > 0,
            )
            .order_by(CustomerOrder.received_at, CustomerOrderItem.id)
        )
    ).all()
    index: dict[str, list[dict[str, Any]]] = {}
    for item_id, oem, actual_oem, autopart_id, ship_qty, order_id, received_at in rows:
        entry = {
            "item_id": int(item_id),
            "order_id": int(order_id),
            "autopart_id": int(autopart_id) if autopart_id is not None else None,
            "ship_qty": int(ship_qty or 0),
            "received_at": received_at,
        }
        for key in {preprocess_oem_number(str(raw)) for raw in (oem, actual_oem) if raw}:
            if key:
                index.setdefault(key, []).append(entry)
    return index


async def pick_order_line_for_article(
    session: AsyncSession,
    index: dict[str, list[dict[str, Any]]],
    article: Optional[str],
    quantity: int,
    taken: set[int],
) -> Optional[dict[str, Any]]:
    """Позиция заказа клиента для строки УПД по артикулу: ещё не отгруженная, по количеству."""
    key = preprocess_oem_number(str(article)) if article else None
    candidates = index.get(key or "", [])
    if not candidates:
        return None
    ids = [c["item_id"] for c in candidates]
    shipped = set(
        (
            await session.execute(
                select(ShipmentDocumentItem.customer_order_item_id).where(
                    ShipmentDocumentItem.customer_order_item_id.in_(ids)
                )
            )
        )
        .scalars()
        .all()
    )
    free = [c for c in candidates if c["item_id"] not in shipped and c["item_id"] not in taken]
    if len(free) == 1:
        return free[0]
    exact = [c for c in free if c["ship_qty"] == quantity]
    if exact:
        return exact[0]  # самый ранний из неотгруженных
    combo = _combine_order_lines(free, quantity)
    if combo:
        taken.update(c["item_id"] for c in combo[1:])
        return combo[0]
    return None


def _combine_order_lines(
    free: list[dict[str, Any]], quantity: int
) -> Optional[list[dict[str, Any]]]:
    """Несколько позиций заказа с одной номенклатурой, дающие нужное количество.

    Строка УПД может объединять несколько позиций заказа (2 шт. и 1 шт. дают 3 шт.).
    Берём самые ранние позиции, номенклатура которых одинакова.
    """
    if quantity <= 0:
        return None
    pool = [c for c in free if 0 < c["ship_qty"] < quantity][:12]

    def search(start: int, left: int, chosen: list[dict[str, Any]]):
        if left == 0:
            return chosen
        for index in range(start, len(pool)):
            candidate = pool[index]
            if candidate["ship_qty"] > left:
                continue
            if chosen and candidate["autopart_id"] != chosen[0]["autopart_id"]:
                continue
            found = search(index + 1, left - candidate["ship_qty"], chosen + [candidate])
            if found:
                return found
        return None

    return search(0, quantity, [])


async def pick_order_item(
    session: AsyncSession,
    candidates: list[dict[str, Any]],
    quantity: int,
    taken: set[int],
) -> Optional[int]:
    """Строка заказа для позиции УПД: единственная, иначе подходящая по количеству.

    Строки заказа, уже связанные с другими реализациями, не берём: одна позиция
    заказа отгружается один раз.
    """
    if not candidates:
        return None
    ids = [c["item_id"] for c in candidates]
    shipped = set(
        (
            await session.execute(
                select(ShipmentDocumentItem.customer_order_item_id).where(
                    ShipmentDocumentItem.customer_order_item_id.in_(ids)
                )
            )
        )
        .scalars()
        .all()
    )
    free = [c for c in candidates if c["item_id"] not in shipped and c["item_id"] not in taken]
    if len(free) == 1:
        return free[0]["item_id"]
    exact = [c for c in free if c["ship_qty"] == quantity]
    if exact:
        return exact[0]["item_id"]
    return None


async def shipment_item_orders(
    session: AsyncSession, shipment: ShipmentDocument
) -> dict[int, list[dict[str, Any]]]:
    """Заказы клиентов по каждой позиции реализации: id позиции -> список заказов.

    Сначала берётся прямая связь строки с позицией заказа. Если её нет (в
    реализации, загруженной из УПД, связи не бывает), ищем заказы того же
    клиента с той же номенклатурой с предыдущего рабочего дня (вчера и сегодня,
    в понедельник с пятницы, после праздников с последнего рабочего дня).
    """
    items = list(shipment.items or [])
    if not items:
        return {}
    direct: dict[int, int] = {}
    for item in items:
        link = getattr(item, "customer_order_item", None)
        if link is not None:
            direct[int(item.id)] = int(link.order_id)
    derived: dict[int, set[int]] = {}
    unlinked = [i for i in items if int(i.id) not in direct and i.autopart_id]
    if unlinked and shipment.customer_id is not None and shipment.doc_date is not None:
        moment = shipment.doc_date
        since = datetime.combine(
            (moment - timedelta(days=order_lookback_days(moment))).date(),
            time.min,
            tzinfo=MOSCOW_TZ,
        )
        until = datetime.combine((moment + timedelta(days=1)).date(), time.min, tzinfo=MOSCOW_TZ)
        wanted = {int(i.autopart_id) for i in unlinked}
        rows = (
            await session.execute(
                select(CustomerOrderItem.autopart_id, CustomerOrder.id)
                .join(CustomerOrder, CustomerOrder.id == CustomerOrderItem.order_id)
                .where(
                    CustomerOrder.customer_id == shipment.customer_id,
                    CustomerOrder.received_at >= since,
                    CustomerOrder.received_at < until,
                    CustomerOrderItem.autopart_id.in_(wanted),
                    func.coalesce(CustomerOrderItem.ship_qty, 0) > 0,
                )
            )
        ).all()
        by_part: dict[int, set[int]] = {}
        for autopart_id, order_id in rows:
            by_part.setdefault(int(autopart_id), set()).add(int(order_id))
        for item in unlinked:
            if int(item.autopart_id) in by_part:
                derived[int(item.id)] = by_part[int(item.autopart_id)]
    order_ids = set(direct.values()).union(*derived.values()) if (direct or derived) else set()
    if not order_ids:
        return {}
    orders = {
        int(o.id): o
        for o in (
            await session.execute(select(CustomerOrder).where(CustomerOrder.id.in_(order_ids)))
        )
        .scalars()
        .all()
    }

    def ref(order_id: int, matched_by: str) -> Optional[dict[str, Any]]:
        order = orders.get(order_id)
        if order is None:
            return None
        return {
            "id": order_id,
            "number": order.order_number,
            "status": getattr(order.status, "name", None) or str(order.status or ""),
            "received_at": order.received_at,
            "matched_by": matched_by,
        }

    result: dict[int, list[dict[str, Any]]] = {}
    for item_id, order_id in direct.items():
        found = ref(order_id, "document")
        if found:
            result[item_id] = [found]
    for item_id, ids in derived.items():
        refs = [ref(oid, "recent") for oid in sorted(ids)]
        refs = [r for r in refs if r]
        if refs:
            result[item_id] = refs
    return result


async def rematch_review_lines(
    session: AsyncSession,
    shipment: ShipmentDocument,
    *,
    brand_index: Optional[BrandIndex] = None,
) -> int:
    """Повторно сопоставляет строки «на сопоставление» по текущим правилам и заказам.

    Возвращает число привязанных строк. Ничего не угадывает: строки, которые
    правило не разрешает однозначно, остаются на ручное сопоставление.
    """
    lines = list(shipment.import_review or [])
    if not lines or shipment.status != ShipmentDocumentStatus.IMPORTED:
        return 0
    brand_index = brand_index or await load_brand_index(session)
    order_parts = await load_recent_order_parts(session, shipment.customer_id, shipment.doc_date)
    order_lines = await load_order_lines_by_article(
        session, shipment.customer_id, shipment.doc_date
    )
    taken: set[int] = set()
    matched = 0
    for index in range(len(lines) - 1, -1, -1):
        line = lines[index]
        ordered = await pick_order_line_for_article(
            session, order_lines, line.get("article"), int(line.get("quantity") or 0), taken
        )
        if ordered is not None and ordered["autopart_id"] is not None:
            autopart_id, match = ordered["autopart_id"], "order"
            taken.add(ordered["item_id"])
        else:
            autopart_id, match = await _find_autopart(
                session, line.get("article"), line.get("name"), brand_index, order_parts
            )
        if autopart_id is None:
            continue
        await resolve_review_line(
            session,
            shipment,
            index=index,
            autopart_id=autopart_id,
            match=match or "auto",
            order_item_id=ordered["item_id"] if ordered is not None else None,
        )
        matched += 1
    return matched


async def relink_shipment_lines(
    session: AsyncSession,
    shipment: ShipmentDocument,
    *,
    brand_index: Optional[BrandIndex] = None,
    keep_parts: bool = False,
) -> int:
    """Привязывает строки реализации без связи к позициям заказов клиента.

    Артикул строки ищется среди свежих заказов клиента; номенклатура берётся из
    заказа (фактическая замена, свой бренд), а при его отсутствии определяется по
    обычным правилам. Строки с уже существующей связью не трогаем.
    """
    items = [i for i in (shipment.items or []) if i.customer_order_item_id is None]
    if not items or shipment.customer_id is None or shipment.doc_date is None:
        return 0
    brand_index = brand_index or await load_brand_index(session)
    order_parts = await load_recent_order_parts(session, shipment.customer_id, shipment.doc_date)
    order_lines = await load_order_lines_by_article(
        session, shipment.customer_id, shipment.doc_date
    )
    taken = {
        int(i.customer_order_item_id)
        for i in (shipment.items or [])
        if i.customer_order_item_id is not None
    }
    linked = 0
    for item in sorted(items, key=lambda i: i.id):
        article = item.import_article or item.customer_oem
        ordered = await pick_order_line_for_article(
            session, order_lines, article, int(item.quantity or 0), taken
        )
        if ordered is None:
            continue
        autopart_id = ordered["autopart_id"]
        if autopart_id is None:
            autopart_id, _ = await _find_autopart(
                session, article, item.customer_name, brand_index, order_parts
            )
        taken.add(ordered["item_id"])
        item.customer_order_item_id = ordered["item_id"]
        if autopart_id is not None and not (keep_parts and item.autopart_id):
            if item.autopart_id != autopart_id:
                item.reserve_id = None
            item.autopart_id = int(autopart_id)
            item.import_match = "order"
        linked += 1
    await session.flush()
    return linked


async def relink_recent_shipments(session: AsyncSession, *, days: int = 30) -> int:
    """Довязывает недавние реализации к заказам клиентов.

    При загрузке УПД заказ может быть ещё не обработан, а без связи с заказом
    отгруженное выглядит неотгруженным. Номенклатуру строк не меняем.
    """
    shipments = (
        await session.scalars(
            select(ShipmentDocument)
            .options(selectinload(ShipmentDocument.items))
            .where(
                ShipmentDocument.status == ShipmentDocumentStatus.IMPORTED,
                ShipmentDocument.customer_id.is_not(None),
                ShipmentDocument.doc_date >= now_moscow() - timedelta(days=days),
                ShipmentDocument.items.any(
                    ShipmentDocumentItem.customer_order_item_id.is_(None)
                ),
            )
            .order_by(ShipmentDocument.doc_date, ShipmentDocument.id)
        )
    ).all()
    if not shipments:
        return 0
    brand_index = await load_brand_index(session)
    linked = 0
    for shipment in shipments:
        linked += await relink_shipment_lines(
            session, shipment, brand_index=brand_index, keep_parts=True
        )
    await session.commit()
    return linked


async def rematch_all_imported(session: AsyncSession, *, limit: int = 500) -> dict[str, int]:
    """Повторное сопоставление всех импортных реализаций, где остались строки."""
    shipments = (
        (
            await session.execute(
                select(ShipmentDocument)
                .where(
                    ShipmentDocument.status == ShipmentDocumentStatus.IMPORTED,
                    ShipmentDocument.import_review.is_not(None),
                )
                .order_by(ShipmentDocument.id.desc())
                .limit(max(1, int(limit)))
            )
        )
        .scalars()
        .all()
    )
    brand_index = await load_brand_index(session)
    lines = 0
    documents = 0
    for shipment in shipments:
        matched = await rematch_review_lines(session, shipment, brand_index=brand_index)
        if matched:
            documents += 1
            lines += matched
    return {"checked": len(shipments), "documents": documents, "lines": lines}


async def rebuild_imported_shipments(session: AsyncSession, *, environment: str) -> int:
    """Удаляет импортные реализации и очищает отметки, чтобы собрать заново.

    Нужно после улучшения разбора. Затрагивает только статус IMPORTED: наши
    собственные реализации не трогаются. Возвращает число удалённых.
    """
    ids = (
        (
            await session.execute(
                select(ShipmentDocument.id).where(
                    ShipmentDocument.status == ShipmentDocumentStatus.IMPORTED
                )
            )
        )
        .scalars()
        .all()
    )
    if ids:
        await session.execute(
            delete(ShipmentDocumentItem).where(ShipmentDocumentItem.document_id.in_(ids))
        )
        await session.execute(delete(ShipmentDocument).where(ShipmentDocument.id.in_(ids)))
    outgoing = (
        (
            await session.execute(
                select(DiadocOutgoingDocument).where(
                    DiadocOutgoingDocument.environment == environment,
                    DiadocOutgoingDocument.source_type == "diadoc_external",
                )
            )
        )
        .scalars()
        .all()
    )
    for item in outgoing:
        meta = dict(item.metadata_json or {})
        if meta.pop("shipment_import", None) is not None:
            item.metadata_json = meta
            session.add(item)
    await session.commit()
    return len(ids)

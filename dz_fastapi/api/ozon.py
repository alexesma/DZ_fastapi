import asyncio
import logging
from collections import defaultdict
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Literal
from uuid import uuid4

from fastapi import APIRouter, Depends, File, HTTPException, Query, Response, UploadFile
from pydantic import BaseModel, Field, model_validator
from sqlalchemy import (
    JSON,
    BigInteger,
    DateTime,
    case,
    cast,
    column,
    exists,
    func,
    literal,
    select,
    true,
)
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from dz_fastapi.api.deps import require_admin
from dz_fastapi.core.config import settings
from dz_fastapi.core.db import get_session
from dz_fastapi.models.autopart import AutoPart, Photo
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.finance import BankAccount, BankStatement, BankTransaction, BankTxnDirection
from dz_fastapi.models.inventory import ShipmentPackage, Warehouse
from dz_fastapi.models.ozon import (
    AutoPartKitComponent,
    OzonFulfillment,
    OzonOfferLink,
    OzonPackagePosting,
    OzonPayoutLink,
    OzonPriceConfig,
    OzonRecord,
    OzonReturnLink,
    OzonStockConfig,
)
from dz_fastapi.models.partner import (
    Client,
    Customer,
    CustomerPriceList,
    CustomerPriceListConfig,
    ProviderPriceListConfig,
)
from dz_fastapi.models.settings import CompanyProfile
from dz_fastapi.models.user import User
from dz_fastapi.services.ozon_auto_stock import (
    cross_group,
    group_stock,
    incoming_price,
    invalidate_stock_publication,
    kit_stock_view,
    own_price,
    stock_donor,
    stock_source,
    wholesale_price,
)
from dz_fastapi.services.ozon_automation import auto_fbs_ready
from dz_fastapi.services.ozon_catalog import build_item, draft, find_types
from dz_fastapi.services.ozon_fulfillment import (
    create_return,
    get_fulfillment,
    get_record,
    get_shipment,
    import_posting,
    make_draft,
)
from dz_fastapi.services.ozon_kits import (
    clear_components,
    create_kit_card,
    kit_components,
    set_components,
)
from dz_fastapi.services.ozon_offers import auto_map_offers, offer_names, suggest_parts
from dz_fastapi.services.ozon_operations import (
    assemble_fbs,
    close_cancelled_fbs,
    confirm_fbs,
    refresh_split_fbs,
    workflow_data,
)
from dz_fastapi.services.ozon_order_money import order_money, typical_logistics
from dz_fastapi.services.ozon_payout import bank_exchange, payout_amount, payout_plan
from dz_fastapi.services.ozon_price_workbook import (
    MAX_FILE_BYTES,
    build_price_workbook,
    read_price_workbook,
)
from dz_fastapi.services.ozon_prices import import_current_prices, price_preview, publish_and_record
from dz_fastapi.services.ozon_seller import MOSCOW, Dataset, OzonError, compact_record, objects
from dz_fastapi.services.ozon_split import package_postings
from dz_fastapi.services.ozon_sync import (
    OzonBusy,
    configured,
    lock,
    open_seller,
    scope,
    sync_dataset,
)

router = APIRouter(prefix="/ozon", tags=["Ozon Seller"], dependencies=[Depends(require_admin)])

logger = logging.getLogger("dz_fastapi")


def account_id() -> str:
    if not configured():
        raise HTTPException(503, "Укажите Client ID и API-ключ Ozon на сервере.")
    return settings.ozon_client_id.strip()


@contextmanager
def translate_ozon_errors():
    try:
        yield
    except OzonBusy as exc:
        raise HTTPException(409, str(exc)) from None
    except TimeoutError:
        raise HTTPException(
            504,
            "Ozon не ответил вовремя. Сократите период загрузки.",
        ) from None
    except OzonError as exc:
        raise HTTPException(502, str(exc)) from None


class SyncPeriod(BaseModel):
    date_from: date | None = None
    date_to: date | None = None

    def bounds(self, dataset: Dataset) -> tuple[date, date]:
        today = datetime.now(MOSCOW).date()
        end = self.date_to or today
        start = self.date_from or end - timedelta(days=0 if dataset == Dataset.FINANCE else 6)
        maximum = 7 if dataset == Dataset.FINANCE else 31
        if start > end or end > today or (end - start).days >= maximum:
            raise HTTPException(422, f"Укажите период до {maximum} дней, не позднее сегодня.")
        return start, end


class StockChange(BaseModel):
    offer_id: str = Field(min_length=1, max_length=255)
    warehouse_id: int = Field(gt=0, le=2**63 - 1)
    stock: int = Field(ge=0, le=2**31 - 1, strict=True)


@router.get("/status")
async def status():
    return {
        "configured": configured(),
        "stock_writes": settings.ozon_allow_stock_writes,
        "auto_sync": settings.ozon_auto_sync,
        "auto_fbs_requested": settings.ozon_auto_fbs,
        "auto_fbs_ready": auto_fbs_ready(),
        "fbs_assembly": settings.ozon_allow_fbs_assembly,
        "product_writes": settings.ozon_allow_product_writes,
        "fbo_writes": settings.ozon_allow_fbo_writes,
        "warehouse_writes": settings.ozon_allow_warehouse_writes,
    }


@router.post("/check")
async def check():
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            return await client.check_access()


def not_found_first(dataset: Dataset) -> list:
    """Отменённые «не нашли» за неделю держатся вверху списка FBS."""
    if dataset != Dataset.FBS:
        return []
    week_ago = (datetime.now(timezone.utc) - timedelta(days=7)).isoformat()
    return [exists().where(
        OzonFulfillment.record_id == OzonRecord.id,
        OzonFulfillment.package_snapshot["not_found"].as_string() >= week_ago,
    ).desc()]


def record_date_columns(dataset: Dataset) -> dict:
    def timestamp(key: str):
        return func.nullif(OzonRecord.payload[key].as_string(), "")

    columns = {"updated": OzonRecord.synced_at}
    if dataset in {Dataset.FBS, Dataset.FBO}:
        columns["created"] = cast(
            func.coalesce(timestamp("created_at"), timestamp("in_process_at")),
            DateTime(timezone=True),
        )
        columns["shipment"] = cast(timestamp("shipment_date"), DateTime(timezone=True))
    elif dataset == Dataset.RETURNS:
        columns["status_changed"] = cast(timestamp("status_changed_at"), DateTime(timezone=True))
    return columns


def daily_accruals(entries: list[dict]) -> dict:
    by_currency = {}
    for entry in entries:
        amount = entry.get("amount")
        currency = "RUB"
        if isinstance(amount, dict):
            currency = amount.get("currency_code") or amount.get("currency") or currency
            amount = amount.get("amount")
        try:
            value = Decimal(str(amount))
        except InvalidOperation:
            continue
        if not value.is_finite():
            continue
        totals = by_currency.setdefault(currency, {"credits": Decimal(0), "debits": Decimal(0)})
        totals["credits" if value >= 0 else "debits"] += value
    return {
        "count": len(entries),
        "totals": [
            {
                "currency": currency,
                "credits": str(totals["credits"]),
                "debits": str(totals["debits"]),
                "net": str(totals["credits"] + totals["debits"]),
            }
            for currency, totals in sorted(by_currency.items())
        ],
    }


STOCK_SCHEMES = ("fbo", "fbs")
StockFilter = Literal["in_stock", "out_of_stock", "unknown"]


def product_stock_totals():
    raw = OzonRecord.payload["stocks"]
    safe_array = case((func.json_typeof(raw) == "array", raw), else_=cast(literal("[]"), JSON))
    entry = func.json_array_elements(safe_array).table_valued(column("value", JSON)).alias("stock")
    scheme = func.lower(func.coalesce(
        func.nullif(func.btrim(entry.c.value["type"].as_string()), ""),
        func.btrim(entry.c.value["source"].as_string()),
    ))

    def quantity(key):
        value = entry.c.value[key].as_string()
        return case((value.op("~")(r"^-?[0-9]{1,18}$"), cast(value, BigInteger)))

    present = quantity("present")
    reserved = func.coalesce(quantity("reserved"), 0)
    totals = []
    for name in STOCK_SCHEMES:
        matches = (scheme == name) & present.is_not(None)
        totals.extend([
            func.sum(present).filter(matches).label(f"{name}_present"),
            func.sum(reserved).filter(matches).label(f"{name}_reserved"),
        ])
    return select(*totals).select_from(entry).correlate(OzonRecord).lateral("product_stock")


@router.get("/records/{dataset}")
async def records(
    dataset: Dataset,
    q: str = Query("", max_length=255),
    exact: bool = False,
    status_filter: str = Query("", alias="status", max_length=128),
    date_field: Literal["created", "shipment", "status_changed", "updated"] | None = None,
    date_from: date | None = None,
    date_to: date | None = None,
    sort: Literal[
        "created", "shipment", "status_changed", "updated", "status", "stock_fbo", "stock_fbs"
    ] | None = None,
    stock_fbo: StockFilter | None = None,
    stock_fbs: StockFilter | None = None,
    direction: Literal["asc", "desc"] = "desc",
    limit: int = Query(25, ge=1, le=100),
    offset: int = Query(0, ge=0),
    session: AsyncSession = Depends(get_session),
):
    account = account_id()
    filters = list(scope(account, dataset))
    columns = record_date_columns(dataset)
    if date_field is not None and date_field not in columns:
        raise HTTPException(422, "Эта дата недоступна на выбранной вкладке.")
    if date_from and date_to and date_from > date_to:
        raise HTTPException(422, "Начало периода должно предшествовать концу.")
    date_column = columns[date_field or ("created" if "created" in columns else "updated")]
    if date_from:
        filters.append(date_column >= datetime.combine(date_from, datetime.min.time(), MOSCOW))
    if date_to and date_to < date.max:
        until = datetime.combine(date_to + timedelta(days=1), datetime.min.time(), MOSCOW)
        filters.append(date_column < until)
    if q and exact:
        filters.append(OzonRecord.external_id == q)
    elif q:
        matches = OzonRecord.external_id.icontains(q, autoescape=True)
        if dataset == Dataset.WAREHOUSES:
            matches |= OzonRecord.payload["name"].as_string().icontains(q, autoescape=True)
        filters.append(matches)
    if status_filter:
        filters.append(OzonRecord.status == status_filter)
    order_columns = {**columns, "status": OzonRecord.status}
    result_query = select(OzonRecord)
    count_query = select(func.count()).select_from(OzonRecord)
    stock_totals = None
    if dataset == Dataset.PRODUCTS:
        stock_totals = product_stock_totals()
        result_query = result_query.add_columns(*stock_totals.c).join(stock_totals, true())
        if stock_fbo or stock_fbs:
            count_query = count_query.join(stock_totals, true())
        for scheme, selected in zip(STOCK_SCHEMES, (stock_fbo, stock_fbs), strict=True):
            present = stock_totals.c[f"{scheme}_present"]
            reserved = stock_totals.c[f"{scheme}_reserved"]
            available = case((present.is_not(None), func.greatest(present - reserved, 0)))
            order_columns[f"stock_{scheme}"] = available
            if selected == "in_stock":
                filters.append(available > 0)
            elif selected == "out_of_stock":
                filters.append(available == 0)
            elif selected == "unknown":
                filters.append(available.is_(None))
    elif stock_fbo or stock_fbs:
        raise HTTPException(422, "Фильтры остатков доступны на вкладке товаров.")
    if sort is not None and sort not in order_columns:
        raise HTTPException(422, "Эта сортировка недоступна на выбранной вкладке.")
    total = await session.scalar(count_query.where(*filters))
    order_column = order_columns.get(sort)
    if order_column is None:
        order_column = columns.get("created", OzonRecord.external_id)
        if dataset == Dataset.STOCK:
            order_column = OzonRecord.synced_at
    order_by = order_column.asc() if direction == "asc" else order_column.desc()
    statuses = []
    if not exact:
        statuses = list(await session.scalars(
            select(OzonRecord.status).distinct()
            .where(*scope(account, dataset), OzonRecord.status != "")
            .order_by(OzonRecord.status)
        ))
    records_page = (
        await session.execute(
            result_query.where(*filters)
            .order_by(*not_found_first(dataset), order_by.nulls_last(), OzonRecord.id.desc())
            .offset(offset)
            .limit(limit)
        )
    ).all()
    rows = [item[0] for item in records_page]
    stock_by_record = {}
    if stock_totals is not None:
        for record, *values in records_page:
            totals = {}
            for index, scheme in enumerate(STOCK_SCHEMES):
                present, reserved = values[index * 2:index * 2 + 2]
                if present is not None:
                    totals[scheme] = {
                        "present": int(present), "reserved": int(reserved),
                        "available": int(max(0, present - reserved)),
                    }
            stock_by_record[record.id] = totals
    links = await record_links(session, account, dataset, rows)
    names = {}
    if dataset in {Dataset.FBS, Dataset.FBO}:
        names = await offer_names(
            session,
            account_id(),
            sorted(
                {
                    product["offer_id"]
                    for row in rows
                    for product in row.payload.get("products") or []
                    if product.get("offer_id")
                }
            ),
        )
    return {
        "offers": names,
        "statuses": statuses,
        "total": total,
        "items": [
            {
                "id": row.external_id,
                "status": row.status,
                "synced_at": row.synced_at,
                "data": (
                    daily_accruals(row.payload["accruals"])
                    if dataset == Dataset.FINANCE
                    else {**row.payload, "stock_by_scheme": stock_by_record[row.id]}
                    if row.id in stock_by_record
                    else row.payload
                ),
                "workflow": links.get(row.id),
                "workflow_checked_at": row.workflow_checked_at,
                "workflow_error": row.workflow_error,
                **({"local_price": row.local_price,
                    "local_price_updated_at": row.local_price_updated_at}
                   if dataset == Dataset.PRODUCTS else {}),
            }
            for row in rows
        ],
    }


async def record_links(session, account, dataset, rows):
    ids = [row.id for row in rows]
    if not ids:
        return {}
    if dataset == Dataset.FBS:
        links = (
            await session.scalars(
                select(OzonFulfillment).where(
                    OzonFulfillment.record_id.in_(ids),
                )
            )
        ).all()
        by_link = defaultdict(list)
        boxes = (
            await session.execute(
                select(OzonPackagePosting, ShipmentPackage.number)
                .join(ShipmentPackage, ShipmentPackage.id == OzonPackagePosting.package_id)
                .where(OzonPackagePosting.fulfillment_id.in_([link.id for link in links]))
                .order_by(ShipmentPackage.number)
            )
        ).all()
        for box, number in boxes:
            by_link[box.fulfillment_id].append(
                {
                    "id": box.package_id,
                    "number": number,
                    "posting_number": box.posting_number,
                }
            )
        return {
            link.record_id: {
                **workflow_data(link),
                "not_found": bool((link.package_snapshot or {}).get("not_found")),
                "split": bool(link.split_numbers),
                "boxes": by_link[link.id],
            }
            for link in links
        }
    if dataset == Dataset.RETURNS:
        links = (
            await session.scalars(
                select(OzonReturnLink).where(
                    OzonReturnLink.record_id.in_(ids),
                )
            )
        ).all()
        return {link.record_id: {"return_id": link.return_id} for link in links}
    if dataset == Dataset.PRODUCTS:
        by_offer = {
            link.offer_id: (link, brand, oem, name)
            for link, brand, oem, name in (
                await session.execute(
                    select(OzonOfferLink, Brand.name, AutoPart.oem_number, AutoPart.name)
                    .join(AutoPart, AutoPart.id == OzonOfferLink.autopart_id)
                    .join(Brand, Brand.id == AutoPart.brand_id)
                    .where(
                        OzonOfferLink.account_id == account,
                        OzonOfferLink.offer_id.in_([row.external_id for row in rows]),
                    )
                )
            ).all()
        }
        kit_rows = (
            await session.execute(
                select(
                    AutoPartKitComponent.kit_autopart_id,
                    AutoPartKitComponent.quantity,
                    AutoPart.id,
                    AutoPart.oem_number,
                    AutoPart.name,
                    Brand.name,
                )
                .join(AutoPart, AutoPart.id == AutoPartKitComponent.component_autopart_id)
                .join(Brand, Brand.id == AutoPart.brand_id)
                .where(
                    AutoPartKitComponent.kit_autopart_id.in_(
                        [found[0].autopart_id for found in by_offer.values()]
                    )
                )
                .order_by(AutoPartKitComponent.id)
            )
        ).all()
        kits = defaultdict(list)
        for kit_id, quantity, part_id, oem, part_name, part_brand in kit_rows:
            kits[kit_id].append(
                {
                    "id": part_id,
                    "quantity": quantity,
                    "brand": part_brand,
                    "oem": oem,
                    "name": part_name,
                }
            )
        return {
            row.id: {
                "kit": kits.get(link.autopart_id, []),
                "autopart_id": link.autopart_id,
                "vat_rate": str(link.vat_rate),
                "published_stock": link.published_stock,
                "stock_error": link.stock_error,
                "brand": brand,
                "oem": oem,
                "name": name,
            }
            for row in rows
            if (found := by_offer.get(row.external_id)) is not None
            for link, brand, oem, name in [found]
        }
    if dataset == Dataset.CASH_FLOW:
        links = (
            await session.scalars(
                select(OzonPayoutLink).where(
                    OzonPayoutLink.record_id.in_(ids),
                )
            )
        ).all()
        results = {}
        by_id = {row.id: row for row in rows}
        for link in links:
            payments = by_id[link.record_id].payload.get("payments") or []
            changed = not (
                link.payment_index < len(payments)
                and payments[link.payment_index] == link.payment_snapshot
            )
            results.setdefault(link.record_id, {})[link.payment_index] = {
                "transaction_id": link.transaction_id,
                "changed": changed,
            }
        return results
    return {}


@router.get("/finance/{day}")
async def finance(day: date, session: AsyncSession = Depends(get_session)):
    record = await session.scalar(
        select(OzonRecord).where(
            *scope(account_id(), Dataset.FINANCE),
            OzonRecord.external_id == str(day),
        )
    )
    if record is None:
        raise HTTPException(404, "Начисления за выбранный день ещё не загружены.")
    return {"items": record.payload["accruals"], **daily_accruals(record.payload["accruals"])}


async def _money_sources(session, account):
    """Начисления по дням и все отправления, по которым их можно разложить."""
    days = [
        (row.external_id, row.payload.get("accruals") or [])
        for row in await session.scalars(
            select(OzonRecord).where(*scope(account, Dataset.FINANCE))
        )
    ]
    postings = []
    for dataset in (Dataset.FBS, Dataset.FBO):
        postings += (await session.execute(
            select(OzonRecord.external_id, OzonRecord.payload).where(*scope(account, dataset))
        )).all()
    return days, postings


@router.get("/money/orders")
async def money_by_order(
    date_from: date, date_to: date, session: AsyncSession = Depends(get_session)
):
    """Начисления Ozon по позициям отправлений, оформленных за период."""
    if not date_from <= date_to <= date_from + timedelta(days=92):
        raise HTTPException(422, "Выберите период не длиннее трёх месяцев.")
    days, postings = await _money_sources(session, account_id())
    loaded = sorted(day for day, _ in days)
    return {
        "items": order_money(postings, days, date_from, date_to, datetime.now(MOSCOW).date()),
        "loaded_from": loaded[0] if loaded else None,
        "loaded_to": loaded[-1] if loaded else None,
        "missing_days": [
            str(date_from + timedelta(days=offset))
            for offset in range((min(date_to, datetime.now(MOSCOW).date() - timedelta(days=1))
                                 - date_from).days + 1)
            if str(date_from + timedelta(days=offset)) not in loaded
        ],
    }


@router.post("/sync/{dataset}")
async def sync(
    dataset: Dataset,
    period: SyncPeriod,
    session: AsyncSession = Depends(get_session),
):
    if dataset in {Dataset.STOCK, Dataset.CARRIAGES}:
        raise HTTPException(422, "Этот журнал формируется при работе интеграции.")
    account = account_id()
    start, end = period.bounds(dataset)
    with translate_ozon_errors():
        try:
            result = await sync_dataset(session, account, dataset, start, end)
        except (HTTPException, OzonError, TimeoutError):
            raise
        except Exception as exc:
            logger.exception("Ozon sync %s failed", dataset)
            raise HTTPException(
                500,
                f"Ошибка обработки ответа Ozon ({type(exc).__name__}: {str(exc)[:200]}).",
            ) from None
    if dataset == Dataset.PRODUCTS:
        result["offers"] = await auto_map_offers(session, account)
    return result


class StockSourceChange(BaseModel):
    mode: Literal["warehouse", "pricelist"]
    provider_config_id: int | None = Field(default=None, gt=0)
    offer_ids: list[str] = Field(max_length=2000)
    all_offers: bool = False

    @model_validator(mode="after")
    def validate_source(self):
        if self.mode == "pricelist" and self.provider_config_id is None:
            raise ValueError("Выберите входящий прайс")
        if len(set(self.offer_ids)) != len(self.offer_ids) or any(
            not offer.strip() or offer != offer.strip() or len(offer) > 255
            for offer in self.offer_ids
        ):
            raise ValueError("Артикулы должны быть уникальными и непустыми")
        return self


@router.get("/stock/config")
async def get_stock_config(session: AsyncSession = Depends(get_session)):
    source = await stock_source(session, account_id())
    return {
        "mode": source.mode, "provider_config_id": source.provider_config_id,
        "offer_ids": sorted(source.offers), "all_offers": source.all_offers,
        "stock_buffer": settings.ozon_stock_buffer,
        "automatic": auto_fbs_ready() and settings.ozon_allow_stock_writes,
    }


@router.get("/stock/sources")
async def get_stock_sources(session: AsyncSession = Depends(get_session)):
    account_id()
    rows = (await session.execute(select(
        ProviderPriceListConfig.id, ProviderPriceListConfig.name_price, Client.name,
    ).join(Client, Client.id == ProviderPriceListConfig.provider_id)
        .where(ProviderPriceListConfig.is_active.is_(True))
        .order_by(Client.name, ProviderPriceListConfig.name_price))).all()
    return [{"id": key, "name": label, "provider": name} for key, label, name in rows]


@router.put("/stock/config")
async def set_stock_config(data: StockSourceChange, session: AsyncSession = Depends(get_session)):
    account = account_id()
    with translate_ozon_errors():
        await lock(session, account, Dataset.STOCK)
    provider_config_id = data.provider_config_id if data.mode == "pricelist" else None
    if data.mode == "pricelist":
        config, latest, error = await incoming_price(session, provider_config_id)
        if config is None or latest is None or error:
            raise HTTPException(422, error or "В выбранном источнике нет загруженного прайса")
    # в режиме «все товары» список не действует и может быть длинным
    if data.offer_ids and not data.all_offers:
        mapped = set((await session.scalars(select(OzonOfferLink.offer_id).where(
            OzonOfferLink.account_id == account, OzonOfferLink.offer_id.in_(data.offer_ids),
        ))).all())
        missing = [offer for offer in data.offer_ids if offer not in mapped]
        if missing:
            raise HTTPException(422, f"Сначала сопоставьте артикулы Ozon: {', '.join(missing[:5])}")
    stmt = insert(OzonStockConfig).values(
        account_id=account, mode=data.mode,
        provider_config_id=provider_config_id, offer_ids=data.offer_ids,
        all_offers=data.all_offers,
    )
    await session.execute(stmt.on_conflict_do_update(
        index_elements=[OzonStockConfig.account_id],
        set_={
            "mode": stmt.excluded.mode, "provider_config_id": stmt.excluded.provider_config_id,
            "offer_ids": stmt.excluded.offer_ids, "all_offers": stmt.excluded.all_offers,
        },
    ))
    await session.commit()
    return await get_stock_config(session)


@router.post("/stock")
async def update_stock(
    change: StockChange,
    user: User = Depends(require_admin),
    session: AsyncSession = Depends(get_session),
):
    if not settings.ozon_allow_stock_writes:
        raise HTTPException(403, "Обновление остатков Ozon отключено на сервере.")
    account = account_id()
    lookups = (
        (Dataset.PRODUCTS, change.offer_id),
        (Dataset.WAREHOUSES, str(change.warehouse_id)),
    )
    for dataset, key in lookups:
        record = await session.scalar(
            select(OzonRecord).where(
                *scope(account, dataset),
                OzonRecord.external_id == key,
            )
        )
        if record is None or record.payload.get("is_archived"):
            raise HTTPException(422, "Проверьте товар и склад. Обновите данные из Ozon.")
    operation = OzonRecord(
        account_id=account,
        dataset=Dataset.STOCK.value,
        external_id=str(uuid4()),
        status="pending",
        payload={
            **change.model_dump(),
            "warehouse_id": str(change.warehouse_id),
            "user_id": user.id,
        },
        synced_at=datetime.now(timezone.utc),
    )
    session.add(operation)
    await session.commit()
    try:
        with translate_ozon_errors():
            await lock(session, account, Dataset.STOCK)
    except HTTPException:
        operation.status = "blocked"
        await session.commit()
        raise
    try:
        with translate_ozon_errors():
            await invalidate_stock_publication(session, account, change.offer_id)
            async with open_seller(account) as client:
                await client.set_stock(change.offer_id, change.warehouse_id, change.stock)
    except HTTPException:
        operation.status = "unconfirmed"
        await session.commit()
        raise
    operation.status = "updated"
    await session.commit()
    return {"updated": True}


class OfferMapping(BaseModel):
    autopart_id: int = Field(gt=0)
    vat_rate: Decimal = Field(ge=0, le=100, decimal_places=2)


class PostingImport(BaseModel):
    customer_id: int = Field(gt=0)
    warehouse_id: int = Field(gt=0)


class PayoutMatch(BaseModel):
    transaction_id: int = Field(gt=0)
    payer_inn: str = Field(pattern=r"^(?:[0-9]{10}|[0-9]{12})$")


@contextmanager
def workflow_errors():
    with translate_ozon_errors():
        try:
            yield
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from None


@router.get("/setup")
async def setup(
    q: str = Query("", max_length=100),
    session: AsyncSession = Depends(get_session),
):
    account_id()
    warehouses = (
        await session.execute(
            select(Warehouse.id, Warehouse.name)
            .where(Warehouse.is_active.is_(True))
            .order_by(Warehouse.name)
        )
    ).all()
    customers = (
        await session.execute(
            select(Customer.id, Customer.name)
            .where(Customer.name.icontains(q, autoescape=True))
            .order_by(Customer.name)
            .limit(30)
        )
    ).all()
    return {
        "warehouses": [{"id": key, "name": name} for key, name in warehouses],
        "customers": [{"id": key, "name": name} for key, name in customers],
    }


class AttributeValue(BaseModel):
    dictionary_value_id: int | None = None
    value: str = Field(default="", max_length=500)


class ProductAttribute(BaseModel):
    id: int = Field(gt=0)
    values: list[AttributeValue] = Field(min_length=1, max_length=50)


class NewProduct(BaseModel):
    offer_id: str = Field(min_length=1, max_length=255)
    name: str = Field(min_length=1, max_length=500)
    price: Decimal = Field(gt=0)
    old_price: Decimal | None = Field(default=None, gt=0)
    vat_rate: Decimal = Field(ge=0, le=100)
    category_id: int = Field(gt=0)
    type_id: int = Field(gt=0)
    images: list[str] = Field(min_length=1, max_length=15)
    length: int = Field(gt=0, le=1_000_000)
    width: int = Field(gt=0, le=1_000_000)
    height: int = Field(gt=0, le=1_000_000)
    weight_kg: float = Field(gt=0, le=100_000)
    attributes: list[ProductAttribute] = Field(max_length=100)


@router.get("/catalog/types")
async def catalog_types(q: str = Query("", max_length=100)):
    account = account_id()
    with translate_ozon_errors():
        async with open_seller(account) as client:
            return {"items": await find_types(client, account, q)}


@router.get("/catalog/attributes")
async def catalog_attributes(category_id: int = Query(gt=0), type_id: int = Query(gt=0)):
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            rows = await client.category_attributes(category_id, type_id)
    return {
        "items": [
            {
                key: row.get(key)
                for key in (
                    "id", "name", "description", "type", "is_required",
                    "is_collection", "dictionary_id",
                )
            }
            for row in rows
        ]
    }


@router.get("/catalog/values")
async def catalog_values(
    category_id: int = Query(gt=0),
    type_id: int = Query(gt=0),
    attribute_id: int = Query(gt=0),
    q: str = Query("", max_length=100),
):
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            rows = await client.attribute_values(category_id, type_id, attribute_id, q)
    return {"items": [{"id": row.get("id"), "value": row.get("value")} for row in rows]}


@router.get("/products/draft/{autopart_id}")
async def product_draft(autopart_id: int, session: AsyncSession = Depends(get_session)):
    try:
        return await draft(session, account_id(), autopart_id)
    except ValueError as exc:
        raise HTTPException(404, str(exc)) from None


@router.post("/products/create")
async def create_product(product: NewProduct):
    if not settings.ozon_allow_product_writes:
        raise HTTPException(403, "Создание товаров Ozon отключено на сервере.")
    try:
        item = build_item(product.model_dump())
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from None
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            return {"task_id": await client.import_products([item])}


@router.get("/products/import/{task_id}")
async def import_status(task_id: int):
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            rows = await client.import_status(task_id)
    return {
        "items": [
            {
                "offer_id": row.get("offer_id"),
                "product_id": row.get("product_id"),
                "status": row.get("status"),
                "errors": [
                    {
                        "code": err.get("code"),
                        "message": err.get("description") or err.get("message"),
                    }
                    for err in row.get("errors") or []
                ],
            }
            for row in rows
        ]
    }


class AutoMapRequest(BaseModel):
    vat_rate: Decimal | None = Field(default=None, ge=0, le=100)


@router.post("/offers-auto-map")
async def auto_map(
    request: AutoMapRequest,
    session: AsyncSession = Depends(get_session),
):
    return await auto_map_offers(session, account_id(), request.vat_rate)


@router.get("/offer-suggestions")
async def offer_suggestions(
    offer_id: str = Query(min_length=1, max_length=255),
    session: AsyncSession = Depends(get_session),
):
    return {"items": await suggest_parts(session, offer_id)}


class LegalEntity(BaseModel):
    is_individual_entrepreneur: bool = True
    short_name: str = Field(min_length=1, max_length=255)
    full_name: str | None = Field(default=None, max_length=512)
    inn: str = Field(pattern=r"^(?:[0-9]{10}|[0-9]{12})$")
    kpp: str | None = Field(default=None, pattern=r"^[0-9]{9}$")
    ogrn: str | None = Field(default=None, pattern=r"^(?:[0-9]{13}|[0-9]{15})$")
    vat_payer: bool = False


def legal_entity_data(row: CompanyProfile | None) -> dict | None:
    if row is None:
        return None
    return {
        key: getattr(row, key)
        for key in (
            "is_individual_entrepreneur", "short_name", "full_name", "inn", "kpp", "ogrn",
            "vat_payer",
        )
    }


@router.get("/legal-entity")
async def get_legal_entity(session: AsyncSession = Depends(get_session)):
    """Юрлицо (ИП), от имени которого идут продажи Ozon и выгружаются документы в 1С."""
    row = await session.scalar(
        select(CompanyProfile).where(CompanyProfile.ozon_account_id == account_id())
    )
    return {"legal_entity": legal_entity_data(row)}


@router.put("/legal-entity")
async def put_legal_entity(
    entity: LegalEntity, session: AsyncSession = Depends(get_session)
):
    account = account_id()
    main = await session.scalar(
        select(CompanyProfile.id).where(CompanyProfile.ozon_account_id.is_(None)).limit(1)
    )
    if main is None:
        raise HTTPException(422, "Сначала заполните реквизиты основной организации.")
    row = await session.scalar(
        select(CompanyProfile).where(CompanyProfile.ozon_account_id == account)
    )
    if row is None:
        row = CompanyProfile(ozon_account_id=account)
        session.add(row)
    for key, value in entity.model_dump().items():
        setattr(row, key, value)
    await session.commit()
    return {"legal_entity": legal_entity_data(row)}


class PriceChange(BaseModel):
    offer_id: str = Field(min_length=1, max_length=255)
    price: Decimal = Field(gt=0, lt=10**9)
    old_price: Decimal | None = Field(default=None, ge=0, lt=10**9)
    min_price: Decimal | None = Field(default=None, gt=0, lt=10**9)


class PricePreviewRequest(BaseModel):
    pricelist_id: int | None = Field(default=None, gt=0)
    offer_ids: list[str] = Field(min_length=1, max_length=100)

    @model_validator(mode="after")
    def validate_offers(self):
        if len(set(self.offer_ids)) != len(self.offer_ids) or any(
            not offer.strip() or len(offer) > 255 for offer in self.offer_ids
        ):
            raise ValueError("Артикулы должны быть уникальными и непустыми")
        return self


class ReviewedOzonPrice(BaseModel):
    offer_id: str = Field(min_length=1, max_length=255)
    current_price: Decimal = Field(gt=0, lt=10**9, decimal_places=2)
    new_price: Decimal = Field(gt=0, lt=10**9, decimal_places=2)


class PricePublishRequest(BaseModel):
    pricelist_id: int | None = Field(default=None, gt=0)
    items: list[ReviewedOzonPrice] = Field(min_length=1, max_length=100)


def price_sources():
    return (
        select(
            CustomerPriceList.id, CustomerPriceListConfig.name,
            CustomerPriceList.published_at, CustomerPriceList.positions_count,
        )
        .join(
            CustomerPriceListConfig,
            CustomerPriceListConfig.id == CustomerPriceList.customer_config_id,
        )
        .where(
            CustomerPriceList.published_at.is_not(None),
            CustomerPriceList.positions_count > 0,
            CustomerPriceListConfig.is_active.is_(True),
        )
    )


@router.get("/prices/sources")
async def list_price_sources(session: AsyncSession = Depends(get_session)):
    account_id()
    latest = price_sources().distinct(CustomerPriceListConfig.id).order_by(
        CustomerPriceListConfig.id, CustomerPriceList.published_at.desc(),
        CustomerPriceList.id.desc(),
    ).subquery()
    rows = (await session.execute(select(latest).order_by(latest.c.published_at.desc()))).mappings()
    return [dict(row) for row in rows]


async def ensure_price_source(session, pricelist_id):
    if pricelist_id is None:
        return
    if not await session.scalar(price_sources().where(CustomerPriceList.id == pricelist_id)):
        raise HTTPException(404, "Опубликованная версия прайса не найдена")


class LocalOzonPrice(BaseModel):
    offer_id: str = Field(min_length=1, max_length=255)
    price: Decimal = Field(gt=0, lt=10**9, decimal_places=2)


@router.put("/prices/local")
async def set_local_price(data: LocalOzonPrice, session: AsyncSession = Depends(get_session)):
    account = account_id()
    with translate_ozon_errors():
        await lock(session, account, Dataset.PRODUCTS)
        record = await get_record(session, account, Dataset.PRODUCTS, data.offer_id)
        record.local_price = data.price
        record.local_price_updated_at = datetime.now(timezone.utc)
        await session.commit()
    return {"price": record.local_price, "updated_at": record.local_price_updated_at}


@router.post("/prices/import-current")
async def load_current_prices(session: AsyncSession = Depends(get_session)):
    account = account_id()
    with translate_ozon_errors():
        await lock(session, account, Dataset.PRODUCTS)
        async with open_seller(account) as client:
            result = await import_current_prices(session, client, account)
        await session.commit()
    return result


async def donor_prices(session, rows):
    """Оптовую цену берём у детали, чей остаток предлагаем за эту карточку."""
    warehouse_id = settings.ozon_fbs_warehouse_id
    result = []
    for brand, offer, name, stock, price, local, autopart_id in rows:
        if autopart_id is not None and warehouse_id:
            donor_id, _ = await stock_donor(session, autopart_id, warehouse_id)
            if donor_id != autopart_id:
                price = await session.scalar(
                    select(AutoPart.wholesale_price).where(AutoPart.id == donor_id)
                )
            if not price:
                price = await own_price(session, donor_id)
        result.append((brand, offer, name, stock, price, local))
    return result


async def kit_donor(session, account, autopart_id, kit, warehouse_id):
    """Набор на складе отдельным товаром не лежит: показываем его состав."""
    view = await kit_stock_view(session, account, autopart_id, kit, warehouse_id)
    variants = []
    for part_id, free, per_kit in view["components"]:
        row = (await session.execute(
            select(AutoPart.id, AutoPart.oem_number, Brand.name.label("brand"))
            .join(Brand, Brand.id == AutoPart.brand_id).where(AutoPart.id == part_id)
        )).mappings().one()
        variants.append({
            **row, "free": free, "per_kit": per_kit,
            "own_price": await own_price(session, part_id),
        })
    return {
        "id": autopart_id, "kit": True, "source": view["source"], "error": view["error"],
        "total": view["total"], "variants": variants,
    }


@router.get("/stock-donor")
async def get_stock_donor(
    autopart_id: int = Query(gt=0), session: AsyncSession = Depends(get_session),
):
    account = account_id()
    warehouse_id = settings.ozon_fbs_warehouse_id
    kit = await kit_components(session, autopart_id)
    if kit:
        return await kit_donor(session, account, autopart_id, kit, warehouse_id)
    donor_id, free = autopart_id, None
    if warehouse_id:
        donor_id, free = await stock_donor(session, autopart_id, warehouse_id)
    part = (await session.execute(
        select(
            AutoPart.id, AutoPart.oem_number, Brand.name.label("brand"),
            AutoPart.retail_price, AutoPart.wholesale_price,
        ).join(Brand, Brand.id == AutoPart.brand_id).where(AutoPart.id == donor_id)
    )).mappings().first()
    if part is None:
        raise HTTPException(404, "Карточка не найдена")
    stock = dict(
        await group_stock(session, autopart_id, warehouse_id) if warehouse_id else []
    )
    variants = []
    for row in (await session.execute(
        select(
            AutoPart.id, AutoPart.oem_number, Brand.name.label("brand"),
            AutoPart.retail_price, AutoPart.wholesale_price,
        ).join(Brand, Brand.id == AutoPart.brand_id)
        .where(AutoPart.id.in_(await cross_group(session, autopart_id)))
    )).mappings().all():
        price = await own_price(session, row["id"])
        if stock.get(row["id"]) or price:
            variants.append({**row, "free": stock.get(row["id"], 0), "own_price": price})
    variants.sort(key=lambda item: (-item["free"], item["oem_number"]))
    return {
        **part, "free": free, "own_price": await own_price(session, donor_id),
        "variants": variants, "total": sum(stock.values()),
    }


@router.get("/prices/excel")
async def export_ozon_prices_excel(session: AsyncSession = Depends(get_session)):
    account = account_id()
    stock = product_stock_totals()
    rows = (await session.execute(
        select(
            Brand.name, OzonRecord.external_id,
            func.coalesce(AutoPart.name, OzonRecord.payload["name"].as_string()),
            case((stock.c.fbs_present.is_not(None),
                  func.greatest(stock.c.fbs_present - stock.c.fbs_reserved, 0))),
            AutoPart.wholesale_price, OzonRecord.local_price, AutoPart.id,
        )
        .select_from(OzonRecord)
        .outerjoin(OzonOfferLink, (OzonOfferLink.account_id == OzonRecord.account_id)
                   & (OzonOfferLink.offer_id == OzonRecord.external_id))
        .outerjoin(AutoPart, AutoPart.id == OzonOfferLink.autopart_id)
        .outerjoin(Brand, Brand.id == AutoPart.brand_id)
        .join(stock, true())
        .where(*scope(account, Dataset.PRODUCTS))
        .order_by(Brand.name.nulls_last(), OzonRecord.external_id)
    )).all()
    content = await asyncio.to_thread(build_price_workbook, await donor_prices(session, rows))
    return Response(
        content, media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": 'attachment; filename="ozon-products.xlsx"'},
    )


@router.post("/prices/excel")
async def import_ozon_prices_excel(
    file: UploadFile = File(...), session: AsyncSession = Depends(get_session),
):
    account = account_id()
    content = await file.read(MAX_FILE_BYTES + 1)
    if len(content) > MAX_FILE_BYTES:
        raise HTTPException(413, "Файл Excel превышает 5 МБ")
    try:
        prices = await asyncio.to_thread(read_price_workbook, content)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    if not prices:
        return {"updated": 0, "unchanged": 0}
    with translate_ozon_errors():
        await lock(session, account, Dataset.PRODUCTS)
        records = {row.external_id: row for row in (await session.scalars(
            select(OzonRecord).where(
                *scope(account, Dataset.PRODUCTS), OzonRecord.external_id.in_(list(prices)),
            )
        )).all()}
        unknown = prices.keys() - records.keys()
        if unknown:
            examples = ", ".join(sorted(unknown)[:5])
            raise HTTPException(422, f"Артикулы отсутствуют в каталоге Ozon: {examples}")
        now = datetime.now(timezone.utc)
        updated = 0
        for offer, price in prices.items():
            record = records[offer]
            if record.local_price != price:
                record.local_price = price
                record.local_price_updated_at = now
                updated += 1
        await session.commit()
    return {"updated": updated, "unchanged": len(prices) - updated}


class AutoPriceChange(BaseModel):
    enabled: bool


@router.get("/prices/auto")
async def get_auto_prices(session: AsyncSession = Depends(get_session)):
    account = account_id()
    config = await session.get(OzonPriceConfig, account)
    saved = await session.scalar(select(func.count()).select_from(OzonRecord).where(
        *scope(account, Dataset.PRODUCTS), OzonRecord.local_price.is_not(None),
    ))
    return {
        "enabled": bool(config and config.enabled),
        "writes": settings.ozon_allow_product_writes,
        "saved_prices": saved,
        "last_run_at": config.last_run_at if config else None,
        "last_result": config.last_result if config else None,
    }


@router.put("/prices/auto")
async def set_auto_prices(data: AutoPriceChange, session: AsyncSession = Depends(get_session)):
    account = account_id()
    stmt = insert(OzonPriceConfig).values(account_id=account, enabled=data.enabled)
    await session.execute(stmt.on_conflict_do_update(
        index_elements=[OzonPriceConfig.account_id], set_={"enabled": data.enabled},
    ))
    await session.commit()
    return await get_auto_prices(session)


@router.post("/prices/auto/run")
async def run_auto_prices(session: AsyncSession = Depends(get_session)):
    if not settings.ozon_allow_product_writes:
        raise HTTPException(403, "Изменение цен Ozon отключено на сервере.")
    account = account_id()
    config = await session.get(OzonPriceConfig, account)
    if config is None:
        config = OzonPriceConfig(account_id=account, enabled=False)
        session.add(config)
    with translate_ozon_errors():
        await publish_and_record(session, config)
    await session.commit()
    return await get_auto_prices(session)


@router.post("/prices/preview")
async def preview_prices(data: PricePreviewRequest, session: AsyncSession = Depends(get_session)):
    account = account_id()
    await ensure_price_source(session, data.pricelist_id)
    with translate_ozon_errors():
        async with open_seller(account) as client:
            return await price_preview(session, client, account, data.pricelist_id, data.offer_ids)


@router.post("/prices/publish")
async def publish_prices(data: PricePublishRequest, session: AsyncSession = Depends(get_session)):
    if not settings.ozon_allow_product_writes:
        raise HTTPException(403, "Изменение цен Ozon отключено на сервере.")
    account = account_id()
    reviewed = {row.offer_id: row for row in data.items}
    if len(reviewed) != len(data.items):
        raise HTTPException(422, "Артикулы должны быть уникальными")
    await ensure_price_source(session, data.pricelist_id)
    with translate_ozon_errors():
        await lock(session, account, Dataset.PRODUCTS)
        async with open_seller(account) as client:
            fresh = await price_preview(session, client, account, data.pricelist_id, list(reviewed))
            for row in fresh:
                offer = reviewed[row["offer_id"]]
                if (row["status"] != "ready" or row["current_price"] != offer.current_price
                        or row["new_price"] != offer.new_price):
                    raise HTTPException(
                        409, "Цены или сопоставления изменились. Обновите предпросмотр.",
                    )
            updates = await client.set_prices([{
                "offer_id": item.offer_id, "currency_code": "RUB",
                "price": str(item.new_price.quantize(Decimal("0.01"))),
                "auto_action_enabled": "UNKNOWN", "price_strategy_enabled": "UNKNOWN",
            } for item in data.items])
    results = {row.get("offer_id"): row for row in updates}
    return [
        {"offer_id": offer, "updated": results.get(offer, {}).get("updated") is True,
         "errors": results[offer].get("errors") or [] if offer in results
         else [{"message": "Ozon не вернул результат для артикула"}]}
        for offer in reviewed
    ]


@router.get("/fbs/{number}/money")
async def posting_money(number: str, session: AsyncSession = Depends(get_session)):
    """Цена продажи, расчётные удержания Ozon и наша оптовая цена по отправлению."""
    account = account_id()
    record = await get_record(session, account, Dataset.FBS, number)
    products = record.payload.get("products") or []
    offers = [str(product.get("offer_id")) for product in products if product.get("offer_id")]
    if not offers:
        return {"items": []}
    with translate_ozon_errors():
        async with open_seller(account) as client:
            tariffs = {row.get("offer_id"): row for row in await client.product_prices(offers)}
    links = dict((await session.execute(
        select(OzonOfferLink.offer_id, OzonOfferLink.autopart_id).where(
            OzonOfferLink.account_id == account, OzonOfferLink.offer_id.in_(offers),
        )
    )).all())
    today = datetime.now(MOSCOW).date()
    days, postings = await _money_sources(session, account)
    history = order_money(postings, days, date.min, today, today)
    items = []
    for product in products:
        offer = product.get("offer_id")
        price = product.get("price")
        currency = product.get("currency_code")
        if isinstance(price, dict):
            price, currency = price.get("amount"), price.get("currency") or currency
        our, our_oem = None, None
        if offer in links:
            kit = await kit_components(session, links[offer])
            found = [
                (*await wholesale_price(session, part_id, settings.ozon_fbs_warehouse_id), count)
                for part_id, count in kit or [(links[offer], 1)]
            ]
            if all(value for value, _, _ in found):
                our = sum(value * count for value, _, count in found)
                our_oem = " + ".join(oem for _, oem, _ in found)
        items.append({
            "offer_id": offer,
            "name": product.get("name"),
            "quantity": product.get("quantity"),
            "price": price,
            "currency_code": currency,
            "our_price": our,
            "our_price_oem": our_oem,
            **usual_payout(ozon_deductions(price, tariffs.get(offer)),
                           typical_logistics(history, offer)),
        })
    return {"items": items}


def usual_payout(estimate: dict, usual: dict) -> dict:
    """К вилке по тарифу добавляем, сколько получим при обычной доставке."""
    result = {**estimate, **usual, "usual_payout_min": None, "usual_payout_max": None}
    if usual["usual_count"] and estimate.get("payout_min") is not None:
        base = estimate["payout_max"] + estimate["logistics_min"]
        result["usual_payout_min"] = round(base - usual["usual_max"], 2)
        result["usual_payout_max"] = round(base - usual["usual_min"], 2)
    return result


def ozon_deductions(price, tariff: dict | None) -> dict:
    """Оценка на одну штуку по тарифам Ozon; фактические удержания видны в начислениях."""
    commissions = (tariff or {}).get("commissions") or {}
    percent = commissions.get("sales_percent_fbs")
    if price is None or percent is None:
        return {"commission_percent": None, "payout_min": None, "payout_max": None}

    def money(value):
        return Decimal(str(value or 0))

    price = money(price)
    commission = (price * money(percent) / 100).quantize(Decimal("0.01"))
    fixed = money(commissions.get("fbs_deliv_to_customer_amount"))
    acquiring = money(tariff.get("acquiring"))
    logistics = [
        fixed + money(commissions.get(f"fbs_first_mile_{edge}_amount"))
        + money(commissions.get(f"fbs_direct_flow_trans_{edge}_amount"))
        for edge in ("min", "max")
    ]
    return {
        "commission_percent": float(percent),
        "commission": float(commission),
        "acquiring": float(acquiring),
        "logistics_min": float(logistics[0]),
        "logistics_max": float(logistics[1]),
        "payout_min": float(price - commission - acquiring - logistics[1]),
        "payout_max": float(price - commission - acquiring - logistics[0]),
    }


@router.get("/prices")
async def current_prices(offer_ids: list[str] = Query(min_length=1, max_length=100)):
    """Текущие цены в Ozon и наши розничные цены для сравнения."""
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            rows = await client.product_prices(offer_ids)
    return {
        "items": [
            {
                "offer_id": row.get("offer_id"),
                "product_id": row.get("product_id"),
                "price": (row.get("price") or {}).get("price"),
                "old_price": (row.get("price") or {}).get("old_price"),
                "min_price": (row.get("price") or {}).get("min_price"),
                "net_price": (row.get("price") or {}).get("net_price"),
                "currency_code": (row.get("price") or {}).get("currency_code"),
            }
            for row in rows
        ]
    }


@router.post("/prices")
async def change_price(change: PriceChange, session: AsyncSession = Depends(get_session)):
    if not settings.ozon_allow_product_writes:
        raise HTTPException(403, "Изменение цен Ozon отключено на сервере.")
    account = account_id()
    await get_record(session, account, Dataset.PRODUCTS, change.offer_id)
    cents = Decimal("0.01")
    item = {
        "offer_id": change.offer_id,
        "currency_code": "RUB",
        "price": str(change.price.quantize(cents)),
        "old_price": str((change.old_price or Decimal(0)).quantize(cents)),
        "auto_action_enabled": "UNKNOWN",
        "price_strategy_enabled": "UNKNOWN",
    }
    if change.min_price is not None:
        item["min_price"] = str(change.min_price.quantize(cents))
    with translate_ozon_errors():
        await lock(session, account, Dataset.PRODUCTS)
        async with open_seller(account) as client:
            rows = await client.set_prices([item])
    if not rows or not rows[0].get("updated"):
        errors = (rows[0].get("errors") if rows else None) or []
        text = "; ".join(str(e.get("message") or e.get("code")) for e in errors)
        raise HTTPException(422, f"Ozon не принял цену. {text}".strip())
    return {"updated": True}


class PostingCancel(BaseModel):
    reason_id: int = Field(gt=0)
    message: str = Field(default="", max_length=255)


@router.get("/cancel-reasons")
async def cancel_reasons():
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            rows = await client.cancel_reasons()
    return {
        "items": [
            {"id": row.get("id"), "title": row.get("title")}
            for row in rows
            if row.get("is_available_for_cancellation", True)
        ]
    }


@router.post("/fbs/{number}/cancel")
async def cancel_posting(
    number: str,
    cancel: PostingCancel,
    session: AsyncSession = Depends(get_session),
):
    """Отмена отправления в Ozon продавцом. Остаётся вне нашей складской цепочки."""
    if not settings.ozon_allow_fbs_assembly:
        raise HTTPException(403, "Операции FBS в Ozon отключены на сервере.")
    account = account_id()
    record = await get_record(session, account, Dataset.FBS, number)
    if record.status not in {"awaiting_packaging", "awaiting_deliver"}:
        raise HTTPException(409, "В этом статусе отправление нельзя отменить.")
    with translate_ozon_errors():
        async with open_seller(account) as client:
            await client.cancel_posting(number, cancel.reason_id, cancel.message)
            remote = await client.posting_detail(number)
    if isinstance(remote.get("status"), str):
        _, record.status, updated = compact_record(Dataset.FBS, remote)
        record.payload = {**record.payload, "status": record.status}
        if updated.get("cancellation"):
            record.payload["cancellation"] = updated["cancellation"]
        record.synced_at = datetime.now(timezone.utc)
    await session.commit()
    return {"status": record.status}


@router.get("/reports/transactions", deprecated=True)
async def report_transactions():
    raise HTTPException(
        410, "Ozon отключил прежний отчёт по транзакциям. Используйте вкладку «Начисления»."
    )


class RealizationFileRequest(BaseModel):
    number: str = Field(min_length=1, max_length=255)
    kind: Literal["realization", "postings"]


@router.get("/reports/realization/numbers")
async def realization_numbers(start: date, end: date):
    if not start <= end <= start + timedelta(days=30):
        raise HTTPException(422, "Выберите период не длиннее одного календарного месяца.")
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            response = await client.post(
                "/v1/report/finance/realization/list",
                {"from": start.isoformat(), "to": end.isoformat()},
            )
        return {
            "items": [
                {"number": row["number"], "from": row.get("from"), "to": row.get("to")}
                for row in objects(response.get("reports") or [])
                if isinstance(row.get("number"), str) and row["number"]
            ]
        }


@router.post("/reports/realization/files")
async def request_realization_file(body: RealizationFileRequest):
    paths = {
        "realization": "/v1/report/finance/realization/number/create",
        "postings": "/v1/report/finance/realization/number/posting/create",
    }
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            response = await client.post(paths[body.kind], {"number": body.number})
        if not response:
            return {"status": "unavailable"}
        code = response.get("code")
        if not isinstance(code, str) or not code:
            raise OzonError("Ozon не вернул идентификатор файла отчёта.")
        return {"code": code, "status": "waiting"}


@router.get("/reports/realization")
async def report_realization(month: int = Query(ge=1, le=12), year: int = Query(ge=2020, le=2100)):
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            data = await client.realization(month, year)
    return {
        "header": data["header"],
        "items": [
            {
                "row_number": row.get("row_number"),
                "name": (row.get("item") or {}).get("name"),
                "offer_id": (row.get("item") or {}).get("offer_id"),
                "sku": (row.get("item") or {}).get("sku"),
                "price": row.get("seller_price_per_instance"),
                "sale": row.get("delivery_commission"),
                "return": row.get("return_commission"),
            }
            for row in data["rows"]
        ],
    }


def sku_number(item: dict) -> int | None:
    value = str(item.get("sku") or "")
    return int(value) if value.isdigit() else None


@router.get("/reports/turnover")
async def report_turnover(
    offset: int = Query(0, ge=0), session: AsyncSession = Depends(get_session)
):
    """Остатки и оборачиваемость Ozon по SKU загруженных товаров."""
    account = account_id()
    rows = (
        await session.scalars(
            select(OzonRecord)
            .where(*scope(account, Dataset.PRODUCTS))
            .order_by(OzonRecord.external_id)
        )
    ).all()
    skus = {}
    for row in rows:
        for stock in row.payload.get("stocks") or []:
            sku = stock.get("sku")
            if str(sku or "").isdigit():
                skus[int(sku)] = row.external_id
    if not skus:
        raise HTTPException(409, "Сначала загрузите товары на вкладке «Товары и остатки».")
    end = offset + 100
    chosen = list(skus)[offset:end]
    items = []
    if chosen:
        with translate_ozon_errors():
            async with open_seller(account) as client:
                items = await client.analytics_stocks(chosen)
    return {
        "total_skus": len(skus),
        "offset": offset,
        "loaded_skus": len(chosen),
        "items": [
            {
                "sku": item.get("sku"),
                "offer_id": item.get("offer_id") or skus.get(sku_number(item)),
                "name": item.get("name"),
                "warehouse": item.get("warehouse_name"),
                "available": item.get("available_stock_count"),
                "transit": item.get("transit_stock_count"),
                "ads": item.get("ads"),
                "idc": item.get("idc"),
                "turnover_grade": item.get("turnover_grade"),
            }
            for item in items
        ],
    }


def require_catalog_writes() -> None:
    if not settings.ozon_allow_product_writes:
        raise HTTPException(403, "Изменение каталога Ozon отключено на сервере.")


async def product_id_of(session: AsyncSession, account: str, offer_id: str) -> int:
    record = await get_record(session, account, Dataset.PRODUCTS, offer_id)
    value = str(record.payload.get("product_id") or "")
    if not value.isdigit():
        raise HTTPException(409, "У товара нет идентификатора Ozon. Загрузите товары заново.")
    return int(value)


class ArchiveChange(BaseModel):
    archive: bool = True


@router.post("/products/{offer_id:path}/archive")
async def archive_product(
    offer_id: str, change: ArchiveChange, session: AsyncSession = Depends(get_session)
):
    require_catalog_writes()
    account = account_id()
    product_id = await product_id_of(session, account, offer_id)
    with translate_ozon_errors():
        async with open_seller(account) as client:
            await client.archive_products([product_id], change.archive)
    return {"archived": change.archive}


@router.get("/photos/{offer_id:path}")
async def product_photos(offer_id: str):
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            response = await client.post("/v3/product/info/list", {"offer_id": [offer_id]})
        items = objects(response, "items")
    urls = []
    for item in items:
        for key in ("primary_image", "images"):
            value = item.get(key)
            urls.extend(value if isinstance(value, list) else [value])
    return {"items": list(dict.fromkeys(
        url for url in urls if isinstance(url, str) and url.startswith(("https://", "http://"))
    ))}


@router.post("/photos/{offer_id:path}")
async def send_photos(offer_id: str, session: AsyncSession = Depends(get_session)):
    """Заменяет фото товара в Ozon фотографиями привязанной карточки DragonZap."""
    require_catalog_writes()
    account = account_id()
    product_id = await product_id_of(session, account, offer_id)
    link = await session.scalar(
        select(OzonOfferLink).where(
            OzonOfferLink.account_id == account, OzonOfferLink.offer_id == offer_id
        )
    )
    if link is None:
        raise HTTPException(409, "Сначала сопоставьте товар с номенклатурой DragonZap.")
    urls = (
        await session.scalars(
            select(Photo.url).where(Photo.autopart_id == link.autopart_id).order_by(Photo.id)
        )
    ).all()
    urls = [
        url if url.startswith("http") else f"https://dragonzap.online/{url.lstrip('/')}"
        for url in urls
        if url
    ][:15]
    if not urls:
        raise HTTPException(409, "У карточки DragonZap нет фотографий.")
    with translate_ozon_errors():
        async with open_seller(account) as client:
            pictures = await client.set_pictures(product_id, urls)
    return {"sent": len(urls), "pictures": len(pictures)}


class ContentChange(BaseModel):
    name: str | None = Field(None, max_length=500)
    description: str | None = Field(None, max_length=6000)


@router.get("/content-rating")
async def content_rating(session: AsyncSession = Depends(get_session)):
    """Рейтинг контента карточек Ozon (первые 100 SKU)."""
    account = account_id()
    rows = (
        await session.scalars(
            select(OzonRecord)
            .where(*scope(account, Dataset.PRODUCTS))
            .order_by(OzonRecord.external_id)
        )
    ).all()
    skus = {}
    for row in rows:
        for stock in row.payload.get("stocks") or []:
            if str(stock.get("sku") or "").isdigit():
                skus[int(stock["sku"])] = row.external_id
    chosen = list(skus)[:100]
    if not chosen:
        raise HTTPException(409, "Сначала загрузите товары на вкладке «Товары и остатки».")
    with translate_ozon_errors():
        async with open_seller(account) as client:
            items = await client.content_rating(chosen)
    return {
        "items": [
            {
                "sku": item.get("sku"),
                "offer_id": skus.get(sku_number(item)),
                "rating": item.get("rating"),
                "groups": [
                    {"name": group.get("name"), "rating": group.get("rating")}
                    for group in item.get("groups") or []
                    if isinstance(group, dict)
                ],
            }
            for item in items
        ]
    }


@router.post("/content/{offer_id:path}")
async def update_content(
    offer_id: str, change: ContentChange, session: AsyncSession = Depends(get_session)
):
    """Меняет название и/или описание товара в Ozon. Остальные характеристики не трогает."""
    require_catalog_writes()
    account = account_id()
    await get_record(session, account, Dataset.PRODUCTS, offer_id)
    with translate_ozon_errors():
        async with open_seller(account) as client:
            task_id = await client.update_content(offer_id, change.name, change.description)
    return {"task_id": task_id}


@router.post("/barcodes/{offer_id:path}")
async def generate_barcode(offer_id: str, session: AsyncSession = Depends(get_session)):
    """Просит Ozon сгенерировать штрихкод для товара."""
    require_catalog_writes()
    account = account_id()
    product_id = await product_id_of(session, account, offer_id)
    with translate_ozon_errors():
        async with open_seller(account) as client:
            errors = await client.generate_barcodes([product_id])
    if errors:
        raise HTTPException(
            422, str(errors[0].get("error") or "Ozon не сгенерировал штрихкод.")
        )
    return {"generated": True}


@router.get("/seller-rating")
async def seller_rating():
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            groups = await client.seller_rating()
    return {
        "groups": [
            {
                "name": group.get("group_name"),
                "items": [
                    {
                        key: item.get(key)
                        for key in ("name", "rating", "current_value", "past_value", "status")
                    }
                    for item in group.get("items") or []
                    if isinstance(item, dict)
                ],
            }
            for group in groups
        ]
    }


class WarehouseRename(BaseModel):
    name: str = Field(min_length=1, max_length=255)


@router.post("/warehouses/{warehouse_id}/rename")
async def rename_warehouse(warehouse_id: int, body: WarehouseRename):
    if not settings.ozon_allow_warehouse_writes:
        raise HTTPException(403, "Изменение складов Ozon отключено на сервере.")
    name = body.name.strip()
    if not name:
        raise HTTPException(422, "Укажите название склада.")
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            response = await client.post("/v2/warehouse/list", {
                "warehouse_ids": [str(warehouse_id)], "limit": 1,
            })
            data = next(
                (row for row in objects(response, "warehouses")
                 if str(row.get("warehouse_id")) == str(warehouse_id)),
                None,
            )
            if data is None:
                raise HTTPException(404, "Ozon не нашёл склад.")
            if data.get("is_rfbs") is True or (
                data.get("is_rfbs") is not False
                and str(data.get("warehouse_type", "")).lower() != "fbs"
            ):
                raise HTTPException(422, "В DragonZap переименование доступно для склада FBS.")
            status = str(data.get("status", "")).lower()
            if data.get("is_archived") or status in {"archive", "archived"}:
                raise HTTPException(422, "Склад находится в архиве.")
            address = data.get("address_info") or {}
            try:
                latitude, longitude = float(address["latitude"]), float(address["longitude"])
            except (TypeError, ValueError, KeyError):
                raise HTTPException(422, "Ozon не вернул координаты склада.") from None
            if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
                raise HTTPException(422, "Ozon вернул некорректные координаты склада.")
            response = await client.post("/v1/warehouse/fbs/update", {
                "warehouse_id": warehouse_id,
                "name": name,
                "address_coordinates": {"latitude": latitude, "longitude": longitude},
            })
        operation = response.get("operation_id")
        if not isinstance(operation, str) or not operation:
            raise OzonError("Ozon не вернул номер операции изменения склада.")
    return {"operation_id": operation}


@router.get("/warehouses/operation-status")
async def warehouse_operation_status(operation_id: str = Query(min_length=1, max_length=255)):
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            response = await client.post("/v1/warehouse/operation/status", {
                "operation_id": operation_id,
            })
    return {"status": response.get("status"), "error": response.get("error")}


@router.get("/delivery-methods")
async def delivery_methods(warehouse_id: str | None = Query(None, pattern=r"^[0-9]{1,19}$")):
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            rows = await client.delivery_methods(warehouse_id)
    return {
        "items": [
            {
                key: (
                    str(row[key])
                    if key.endswith("id") and row.get(key) is not None
                    else row.get(key)
                )
                for key in ("id", "name", "status", "warehouse_id", "company_id", "provider_id",
                            "tpl_integration_type", "cutoff")
            }
            for row in rows
        ]
    }


@router.get("/labels")
async def download_labels(numbers: list[str] = Query(..., max_length=20)):
    """Одна PDF с этикетками нескольких отправлений (до 20)."""
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            data = await client.labels(numbers)
    return Response(
        data,
        media_type="application/pdf",
        headers={
            "Content-Disposition": 'attachment; filename="ozon-labels.pdf"',
            "Cache-Control": "no-store",
        },
    )


class ReportRequest(BaseModel):
    kind: str = Field(pattern="^(products|postings|marked)$")
    start: date | None = None
    end: date | None = None


@router.post("/reports/create")
async def create_report(request: ReportRequest):
    """Запускает формирование отчёта в Ozon. Готовый файл появится в списке."""
    if request.kind == "marked" and not request.start:
        raise HTTPException(422, "Для отчёта по маркировке укажите месяц.")
    if request.kind == "postings" and not (request.start and request.end):
        raise HTTPException(422, "Для отчёта по отправлениям укажите период.")
    if request.start and request.end and (
        request.end < request.start or (request.end - request.start).days > 92
    ):
        raise HTTPException(422, "Период отчёта: от начала до конца, не больше 92 дней.")
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            code = await client.create_report(request.kind, request.start, request.end)
    return {"code": code}


@router.get("/reports/files")
async def report_files():
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            rows = await client.report_list()
    return {
        "items": [
            {
                key: row.get(key)
                for key in ("code", "report_type", "status", "created_at", "file", "error")
            }
            for row in rows
        ]
    }


@router.get("/reports/files/{code}")
async def report_file(code: str):
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            row = await client.report_info(code)
    return {key: row.get(key) for key in ("code", "status", "file", "error", "expires_at")}


class RfbsAction(BaseModel):
    id: int
    comment: str = Field("", max_length=1000)
    rejection_reason_id: int | None = Field(None, gt=0)
    compensation_amount: Decimal | None = Field(None, gt=0, lt=10**10)


@router.get("/rfbs-returns")
async def rfbs_returns(
    last_id: int | None = Query(None, gt=0), limit: int = Query(50, ge=1, le=50)
):
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            rows = await client.rfbs_returns(last_id, limit)
    return {
        "next_id": (
            str(rows[-1]["return_id"]) if len(rows) == limit and rows[-1].get("return_id") else None
        ),
        "items": [
            {
                "id": str(row["return_id"]),
                "number": row.get("return_number"),
                "posting_number": row.get("posting_number"),
                "state": (
                    (row.get("state") or {}).get("state_name")
                    if isinstance(row.get("state"), dict)
                    else row.get("state")
                ),
                "created_at": row.get("created_at"),
                "product": (
                    (row.get("product") or {}).get("name")
                    if isinstance(row.get("product"), dict)
                    else None
                ),
            }
            for row in rows
            if row.get("return_id")
        ],
    }


@router.get("/rfbs-returns/{return_id}")
async def rfbs_return(return_id: int):
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            return await client.rfbs_return(return_id)


@router.post("/rfbs-returns/{return_id}/action")
async def rfbs_return_action(return_id: int, body: RfbsAction):
    require_catalog_writes()
    payload: dict = {"id": body.id}
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            details = await client.rfbs_return(return_id)
            if not any(action["id"] == body.id for action in details["actions"]):
                raise HTTPException(409, "Действие больше недоступно для этого возврата.")
            if body.id in {-1, -10}:
                if not any(
                    reason.get("id") == body.rejection_reason_id for reason in details["reasons"]
                ):
                    raise HTTPException(422, "Выберите причину отклонения из списка Ozon.")
                if not body.comment.strip():
                    raise HTTPException(422, "Укажите комментарий к отклонению.")
                payload["rejection_reason_id"] = body.rejection_reason_id
            if body.id == 1020:
                amount = body.compensation_amount
                if amount is None or amount != amount.quantize(Decimal("0.01")):
                    raise HTTPException(
                        422, "Укажите сумму частичной компенсации с точностью до копейки."
                    )
                payload["compensation_amount"] = float(amount)
            if body.comment.strip():
                payload["comment"] = body.comment.strip()
            await client.rfbs_action(return_id, payload)
    return {"done": body.id}


class TextBody(BaseModel):
    text: str = Field(min_length=1, max_length=4000)
    sku: int | None = None


async def premium_list(method: str, keys: tuple[str, ...]) -> dict:
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            rows = await getattr(client, method)()
    return {
        "items": [
            {
                key: (
                    str(row[key])
                    if key in {"id", "sku"} and row.get(key) is not None
                    else row.get(key)
                )
                for key in keys
            }
            for row in rows
        ]
    }


@router.get("/chats")
async def chats():
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            rows = await client.chats()
    items = []
    for row in rows:
        chat = row.get("chat") if isinstance(row.get("chat"), dict) else row
        items.append(
            {
                "chat_id": chat.get("chat_id"),
                "chat_status": chat.get("chat_status"),
                "chat_type": chat.get("chat_type"),
                "created_at": chat.get("created_at"),
                "unread_count": row.get("unread_count"),
            }
        )
    return {"items": items}


@router.get("/chats/{chat_id}/history")
async def chat_history(chat_id: str):
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            rows = await client.chat_history(chat_id)
    return {
        "items": [
            {
                "id": str(row.get("message_id")),
                "at": row.get("created_at"),
                "user": (row.get("user") or {}).get("type") if isinstance(row.get("user"), dict)
                else None,
                "text": "\n".join(str(x) for x in row.get("data") or [])
                if isinstance(row.get("data"), list)
                else row.get("data"),
            }
            for row in rows
        ]
    }


@router.post("/chats/{chat_id}/send")
async def send_chat(chat_id: str, body: TextBody):
    require_catalog_writes()
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            await client.send_chat_message(chat_id, body.text.strip())
    return {"sent": True}


@router.get("/reviews")
async def reviews():
    return await premium_list(
        "reviews",
        ("id", "sku", "text", "rating", "status", "published_at", "comments_amount"),
    )


@router.post("/reviews/{review_id}/answer")
async def answer_review(review_id: str, body: TextBody):
    require_catalog_writes()
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            await client.answer_review(review_id, body.text.strip())
    return {"sent": True}


@router.get("/questions")
async def questions():
    return await premium_list(
        "questions", ("id", "sku", "text", "status", "published_at", "answers_count")
    )


@router.post("/questions/{question_id}/answer")
async def answer_question(question_id: str, body: TextBody):
    require_catalog_writes()
    if body.sku is None:
        raise HTTPException(422, "Не указан SKU товара.")
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            await client.answer_question(question_id, body.sku, body.text.strip())
    return {"sent": True}


@router.get("/passes")
async def passes():
    return await premium_list(
        "passes", ("id", "driver_name", "car_number", "arrival_time", "status")
    )


class ArbitrationBody(BaseModel):
    numbers: list[str] = Field(min_length=1, max_length=50)


@router.post("/arbitration")
async def arbitration(body: ArbitrationBody):
    """Открывает арбитраж по отправлениям, не принятым на складе Ozon."""
    require_catalog_writes()
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            await client.arbitration(body.numbers)
    return {"opened": len(body.numbers)}


async def raw_section(path: str, body: dict, fallbacks: tuple[str, ...] = ()) -> dict:
    """Ответ Ozon как есть. Пробует запасные пути при 404 и дожидается готового отчёта."""
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            for candidate in (path, *fallbacks):
                try:
                    data = await client.raw(candidate, body)
                    break
                except OzonError as exc:
                    text = str(exc)
                    if "HTTP 404" not in text:
                        raise
                    if "notfound" in text.lower().replace(" ", ""):
                        raise OzonError("Ozon: за выбранный период документа нет.") from None
            else:
                raise OzonError("Ozon не поддерживает этот метод для вашего аккаунта (HTTP 404).")
            if isinstance(data, dict) and list(data) == ["code"]:
                for _ in range(4):
                    info = await client.report_info(data["code"])
                    if info.get("file") or info.get("error"):
                        break
                    await asyncio.sleep(1.5)
                data = {
                    "code": data["code"],
                    "status": info.get("status"),
                    "file": info.get("file"),
                    "error": info.get("error"),
                }
            return {"data": data}


def period_body(start: date, end: date) -> dict:
    if end < start or (end - start).days > 92:
        raise HTTPException(422, "Период: от начала до конца, не больше 92 дней.")
    return {"date_from": start.isoformat(), "date_to": end.isoformat()}


@router.get("/balance")
async def finance_balance(start: date, end: date):
    return await raw_section("/v1/finance/balance", period_body(start, end))


@router.get("/buyout")
async def finance_buyout(start: date, end: date):
    return await raw_section("/v1/finance/products/buyout", period_body(start, end))


@router.get("/settlement")
async def finance_settlement(month: str = Query(pattern=r"^\d{4}-\d{2}$")):
    return await raw_section("/v1/finance/mutual-settlement", {"date": month})


@router.get("/realization-postings")
async def realization_postings(
    month: int = Query(ge=1, le=12), year: int = Query(ge=2020, le=2100)
):
    return await raw_section(
        "/v1/finance/realization/posting", {"month": month, "year": year}
    )


@router.get("/seller-info")
async def seller_info():
    return await raw_section("/v1/seller/info", {})


@router.get("/fbo-warehouses")
async def fbo_warehouses(search: str = Query("", max_length=100)):
    """Склады Ozon для FBO (поиск по названию или адресу)."""
    if len(search.strip()) < 4:
        raise HTTPException(422, "Введите не менее 4 символов названия склада.")
    body = {
        "filter_by_supply_type": ["CREATE_TYPE_DIRECT", "CREATE_TYPE_CROSSDOCK"],
        "search": search.strip(),
    }
    return {"data": await fbo_request("/v1/warehouse/fbo/list", body)}


@router.get("/compensation")
async def finance_compensation(month: str = Query(pattern=r"^\d{4}-\d{2}$")):
    return await raw_section("/v1/finance/compensation", {"date": month, "language": "DEFAULT"})


@router.get("/decompensation")
async def finance_decompensation(month: str = Query(pattern=r"^\d{4}-\d{2}$")):
    return await raw_section(
        "/v1/finance/decompensation", {"date": month, "language": "DEFAULT"}
    )


@router.get("/product-limits")
async def product_limits():
    return await raw_section("/v4/product/info/limit", {}, ("/v1/product/info/limit",))


class Decision(BaseModel):
    comment: str = Field("", max_length=1000)
    price: Decimal | None = None
    quantity_min: int | None = Field(None, ge=1)
    quantity_max: int | None = Field(None, ge=1)


@router.get("/discount-requests")
async def discount_requests():
    """Заявки покупателей на скидку (статус «новые»)."""
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            rows = await client.discount_requests()
    # Идентификаторы заявок длиннее безопасного целого JavaScript, отдаём строкой.
    return {"items": [{**row, "id": str(row.get("id"))} for row in rows]}


@router.post("/discount-requests/{task_id}/{decision}")
async def discount_decision(task_id: int, decision: str, body: Decision):
    require_catalog_writes()
    if decision not in {"approve", "decline"}:
        raise HTTPException(404, "Неизвестное решение.")
    task: dict = {"id": task_id, "seller_comment": body.comment.strip()}
    if decision == "approve":
        if body.price is None:
            raise HTTPException(422, "Укажите цену, которую вы согласны установить.")
        task["approved_price"] = float(body.price.quantize(Decimal("0.01")))
        if body.quantity_min:
            task["approved_quantity_min"] = body.quantity_min
        if body.quantity_max:
            task["approved_quantity_max"] = body.quantity_max
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            await client.discount_decision(decision == "approve", task)
    return {"done": decision}


@router.get("/cancellations")
async def cancellations():
    """Заявки на условную отмену rFBS."""
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            rows = await client.cancellations()
    return {"items": rows}


@router.post("/cancellations/{cancellation_id}/{decision}")
async def cancellation_decision(cancellation_id: int, decision: str, body: Decision):
    require_catalog_writes()
    if decision not in {"approve", "reject"}:
        raise HTTPException(404, "Неизвестное решение.")
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            await client.cancellation_decision(
                decision == "approve", cancellation_id, body.comment.strip()
            )
    return {"done": decision}


@router.get("/supplies")
async def supplies():
    """Заявки на поставку FBO (чтение)."""
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            orders = await client.supply_orders()
    return {
        "items": [
            {
                "id": str(order["order_id"]),
                "number": order.get("order_number"),
                "state": order.get("state"),
                "created": order.get("created_date"),
                "supplies": len(order.get("supplies") or []),
                "warehouse": ((order.get("drop_off_warehouse") or {}).get("name")),
            }
            for order in orders
            if order.get("order_id")
        ]
    }


class FboItem(BaseModel):
    sku: int = Field(gt=0, le=2**63 - 1)
    quantity: int = Field(gt=0, le=2**31 - 1)


class FboDropoff(BaseModel):
    warehouse_id: int = Field(gt=0, le=2**63 - 1)
    warehouse_type: Literal[
        "DELIVERY_POINT",
        "SORTING_CENTER",
        "CROSS_DOCK",
        "ORDERS_RECEIVING_POINT",
        "FULL_FILLMENT",
    ]


class FboDraft(BaseModel):
    cluster_id: int = Field(gt=0, le=2**63 - 1)
    items: list[FboItem] = Field(min_length=1, max_length=5000)
    dropoff: FboDropoff | None = None


class FboPlacement(BaseModel):
    supply_type: Literal["DIRECT", "CROSSDOCK"]
    cluster_id: int = Field(gt=0, le=2**63 - 1)
    warehouse_id: int = Field(ge=0, le=2**63 - 1)

    def upstream(self, draft_id: int) -> dict:
        if self.supply_type == "DIRECT" and not self.warehouse_id:
            raise HTTPException(422, "Для прямой поставки выберите склад размещения.")
        return {
            "draft_id": draft_id,
            "supply_type": self.supply_type,
            "selected_cluster_warehouses": [
                {
                    "macrolocal_cluster_id": self.cluster_id,
                    "storage_warehouse_id": self.warehouse_id,
                }
            ],
        }


class FboSlotQuery(FboPlacement):
    date_from: date
    date_to: date


class FboBooking(FboPlacement):
    from_in_timezone: datetime
    to_in_timezone: datetime


def require_fbo_writes():
    if not settings.ozon_allow_fbo_writes:
        raise HTTPException(403, "Создание поставок и согласование актов FBO отключены.")


def fbo_response(value):
    """Preserve Ozon's int64 identifiers across the browser JSON boundary."""
    if isinstance(value, dict):
        return {key: fbo_response(item) for key, item in value.items()}
    if isinstance(value, list):
        return [fbo_response(item) for item in value]
    if type(value) is int and abs(value) >= 2**53:
        return str(value)
    return value


async def fbo_request(path: str, body: dict):
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            return fbo_response(await client.post(path, body))


@router.get("/fbo/clusters")
async def fbo_clusters():
    return await fbo_request("/v1/cluster/list", {"cluster_type": "CLUSTER_TYPE_OZON"})


@router.post("/fbo/drafts")
async def create_fbo_draft(body: FboDraft):
    require_fbo_writes()
    if len({item.sku for item in body.items}) != len(body.items):
        raise HTTPException(422, "Каждый SKU можно добавить в поставку один раз.")
    payload = {
        "cluster_info": {
            "macrolocal_cluster_id": body.cluster_id,
            "items": [item.model_dump() for item in body.items],
        },
        "deletion_sku_mode": "FULL",
    }
    if body.dropoff:
        payload["delivery_info"] = {
            "type": "DROPOFF",
            "drop_off_warehouse": body.dropoff.model_dump(),
        }
    path = "/v1/draft/crossdock/create" if body.dropoff else "/v1/draft/direct/create"
    return await fbo_request(path, payload)


@router.get("/fbo/drafts/{draft_id}")
async def fbo_draft_info(draft_id: int):
    return await fbo_request("/v2/draft/create/info", {"draft_id": draft_id})


@router.post("/fbo/drafts/{draft_id}/slots")
async def fbo_draft_slots(draft_id: int, body: FboSlotQuery):
    today = datetime.now(MOSCOW).date()
    if not today <= body.date_from <= body.date_to <= today + timedelta(days=28):
        raise HTTPException(422, "Укажите даты в пределах ближайших 28 дней.")
    return await fbo_request(
        "/v2/draft/timeslot/info",
        {
            **body.upstream(draft_id),
            "date_from": body.date_from.isoformat(),
            "date_to": body.date_to.isoformat(),
        },
    )


@router.post("/fbo/drafts/{draft_id}/book")
async def book_fbo_draft(draft_id: int, body: FboBooking):
    require_fbo_writes()
    if (body.from_in_timezone.utcoffset() is None) != (
        body.to_in_timezone.utcoffset() is None
    ) or body.from_in_timezone >= body.to_in_timezone:
        raise HTTPException(422, "Начало таймслота должно предшествовать концу.")
    return await fbo_request(
        "/v2/draft/supply/create",
        {
            **body.upstream(draft_id),
            "timeslot": {
                "from_in_timezone": body.from_in_timezone.isoformat(),
                "to_in_timezone": body.to_in_timezone.isoformat(),
            },
        },
    )


@router.get("/fbo/drafts/{draft_id}/booking")
async def fbo_booking_status(draft_id: int):
    return await fbo_request("/v2/draft/supply/create/status", {"draft_id": draft_id})


@router.get("/fbo/bundle")
async def fbo_bundle(
    bundle_id: str = Query(min_length=1, max_length=255),
    last_id: str | None = Query(None, max_length=255),
):
    return await fbo_request(
        "/v1/supply-order/bundle",
        {"bundle_ids": [bundle_id], "last_id": last_id or "", "limit": 100},
    )


@router.get("/fbo/orders/{order_id}/acts")
async def fbo_order_acts(order_id: int):
    return await fbo_request("/v1/supply-order/act/summary/get", {"order_id": order_id})


@router.get("/fbo/supplies/{supply_id}/acts")
async def fbo_act_products(supply_id: int):
    return await fbo_request("/v1/supply-order/act/product/get", {"supply_id": supply_id})


@router.post("/fbo/orders/{order_id}/acts/{act_id}/approve")
async def approve_fbo_act(order_id: int, act_id: int):
    require_fbo_writes()
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            summary = await client.post(
                "/v1/supply-order/act/summary/get", {"order_id": order_id}
            )
            pending = any(
                act.get("act_id") == act_id
                and act.get("act_state") == "AWAITING_APPROVAL_BY_SELLER"
                for supply in summary.get("supplies_acts") or []
                for act in supply.get("supply_acts") or []
            )
            if not pending:
                raise HTTPException(409, "Акт этой заявки больше не ожидает согласования.")
            return await client.post("/v1/supply-order/act/accept", {"act_id": act_id})


@router.get("/fbo/acts/approval")
async def fbo_approval_status(operation_id: str = Query(min_length=1, max_length=255)):
    return await fbo_request("/v1/supply-order/act/accept/status", {"operation_id": operation_id})


@router.get("/actions")
async def actions():
    with translate_ozon_errors():
        async with open_seller(account_id()) as client:
            rows = await client.actions()
    return {
        "items": [
            {
                key: row.get(key)
                for key in (
                    "id", "title", "action_type", "date_start", "date_end",
                    "potential_products_count", "participating_products_count", "is_participating",
                )
            }
            for row in rows
        ]
    }


@router.get("/actions/{action_id}/products")
async def action_products(
    action_id: int,
    candidates: bool = False,
    session: AsyncSession = Depends(get_session),
):
    account = account_id()
    with translate_ozon_errors():
        async with open_seller(account) as client:
            rows = await client.action_products(action_id, candidates)
    offers = {
        str(record.payload.get("product_id")): record.external_id
        for record in (
            await session.scalars(select(OzonRecord).where(*scope(account, Dataset.PRODUCTS)))
        ).all()
    }
    return {"items": [{**row, "offer_id": offers.get(str(row.get("id")))} for row in rows]}


class ActionProduct(BaseModel):
    offer_id: str = Field(min_length=1, max_length=255)
    price: Decimal | None = Field(default=None, gt=0, lt=10**9)
    stock: int = Field(default=0, ge=0, le=2**31 - 1)


@router.post("/actions/{action_id}/activate")
async def activate_action(
    action_id: int, item: ActionProduct, session: AsyncSession = Depends(get_session)
):
    require_catalog_writes()
    if item.price is None:
        raise HTTPException(422, "Укажите цену по акции.")
    account = account_id()
    product_id = await product_id_of(session, account, item.offer_id)
    with translate_ozon_errors():
        async with open_seller(account) as client:
            result = await client.activate_action_product(
                action_id, product_id, str(item.price.quantize(Decimal("0.01"))), item.stock
            )
    if product_id not in (result.get("product_ids") or []):
        reasons = "; ".join(
            str(row.get("reason")) for row in result.get("rejected") or [] if isinstance(row, dict)
        )
        raise HTTPException(422, f"Ozon не добавил товар в акцию. {reasons}".strip())
    return {"activated": True}


@router.post("/actions/{action_id}/deactivate")
async def deactivate_action(
    action_id: int, item: ActionProduct, session: AsyncSession = Depends(get_session)
):
    require_catalog_writes()
    account = account_id()
    product_id = await product_id_of(session, account, item.offer_id)
    with translate_ozon_errors():
        async with open_seller(account) as client:
            result = await client.deactivate_action_product(action_id, product_id)
    if product_id not in (result.get("product_ids") or []):
        raise HTTPException(422, "Ozon не убрал товар из акции.")
    return {"deactivated": True}


class KitComponent(BaseModel):
    autopart_id: int = Field(gt=0)
    quantity: int = Field(gt=0, le=1000)


class KitComposition(BaseModel):
    components: list[KitComponent] = Field(min_length=1, max_length=50)


class OfferCard(KitComposition):
    offer_id: str = Field(min_length=1, max_length=255)


@router.get("/kits/{autopart_id}")
async def get_kit(autopart_id: int, session: AsyncSession = Depends(get_session)):
    """Состав набора и сколько наборов можно собрать из свободных остатков."""
    rows = await kit_components(session, autopart_id)
    if not rows:
        return {"components": [], "available": None}
    parts = {
        part.id: part
        for part in (
            await session.scalars(
                select(AutoPart)
                .options(selectinload(AutoPart.brand))
                .where(AutoPart.id.in_([part for part, _ in rows]))
            )
        ).all()
    }
    warehouse_id = settings.ozon_fbs_warehouse_id
    components = []
    for part_id, quantity in rows:
        part = parts.get(part_id)
        free = (
            (await stock_donor(session, part_id, warehouse_id))[1] if warehouse_id else None
        )
        components.append(
            {
                "autopart_id": part_id,
                "quantity": quantity,
                "brand": part.brand.name if part and part.brand else None,
                "oem": part.oem_number if part else None,
                "name": part.name if part else None,
                "free": free,
                "kits": (free or 0) // quantity,
            }
        )
    return {
        "components": components,
        "available": min(item["kits"] for item in components) if warehouse_id else None,
    }


@router.delete("/kits/{autopart_id}")
async def delete_kit(autopart_id: int, session: AsyncSession = Depends(get_session)):
    """Убирает состав: карточка снова обычная деталь."""
    await clear_components(session, autopart_id)
    await session.commit()
    return {"cleared": True}


@router.put("/kits/{autopart_id}")
async def put_kit(
    autopart_id: int,
    composition: KitComposition,
    session: AsyncSession = Depends(get_session),
):
    try:
        await set_components(
            session,
            autopart_id,
            [(item.autopart_id, item.quantity) for item in composition.components],
        )
    except ValueError as exc:
        await session.rollback()
        raise HTTPException(422, str(exc)) from None
    await session.commit()
    return {"saved": True}


@router.post("/offer-cards")
async def offer_card(card: OfferCard, session: AsyncSession = Depends(get_session)):
    """Создаёт карточку комплекта в номенклатуре по карточке Ozon и привязывает артикул."""
    account = account_id()
    await get_record(session, account, Dataset.PRODUCTS, card.offer_id)
    try:
        with translate_ozon_errors():
            async with open_seller(account) as client:
                return await create_kit_card(
                    session,
                    client,
                    account,
                    card.offer_id,
                    [(item.autopart_id, item.quantity) for item in card.components],
                )
    except ValueError as exc:
        await session.rollback()
        raise HTTPException(422, str(exc)) from None


@router.put("/offers/{offer_id:path}")
async def map_offer(
    offer_id: str,
    mapping: OfferMapping,
    session: AsyncSession = Depends(get_session),
):
    account = account_id()
    with workflow_errors():
        await get_record(session, account, Dataset.PRODUCTS, offer_id, locked=True)
        if await session.get(AutoPart, mapping.autopart_id) is None:
            raise ValueError("Номенклатура DragonZap не найдена")
        statement = insert(OzonOfferLink).values(
            account_id=account,
            offer_id=offer_id,
            **mapping.model_dump(),
        )
        await session.execute(
            statement.on_conflict_do_update(
                constraint="uq_ozon_offer_link",
                set_=mapping.model_dump(),
            )
        )
        await session.commit()
    return {"mapped": True}


@router.post("/fbs/{number}/import")
async def start_fulfillment(
    number: str,
    data: PostingImport,
    session: AsyncSession = Depends(get_session),
):
    with workflow_errors():
        record = await get_record(session, account_id(), Dataset.FBS, number, locked=True)
        link = await import_posting(session, record, data.customer_id, data.warehouse_id)
        await session.commit()
        return workflow_data(link)


@router.post("/fbs/{number}/draft")
async def draft_fulfillment(number: str, session: AsyncSession = Depends(get_session)):
    with workflow_errors():
        record = await get_record(session, account_id(), Dataset.FBS, number, locked=True)
        link = await get_fulfillment(session, record)
        await make_draft(session, record, link)
        await session.commit()
        return workflow_data(link)


@router.post("/fbs/{number}/assemble")
async def send_assembly(number: str, session: AsyncSession = Depends(get_session)):
    if not settings.ozon_allow_fbs_assembly:
        raise HTTPException(403, "Отправка сборки в Ozon отключена на сервере.")
    with workflow_errors():
        return await assemble_fbs(session, account_id(), number)


@router.post("/fbs/{number}/confirm")
async def confirm_fulfillment(number: str, session: AsyncSession = Depends(get_session)):
    with workflow_errors():
        return await confirm_fbs(session, account_id(), number)


@router.post("/fbs/{number}/refresh")
async def refresh_fulfillment(number: str, session: AsyncSession = Depends(get_session)):
    account = account_id()
    with workflow_errors():
        record = await get_record(session, account, Dataset.FBS, number, locked=True)
        link = await session.scalar(
            select(OzonFulfillment)
            .where(
                OzonFulfillment.record_id == record.id,
            )
            .with_for_update()
        )
        if link and link.split_numbers:
            return {"status": await refresh_split_fbs(session, account, record, link)}
        async with open_seller(account) as client:
            remote = await client.posting_detail(number)
        _, record.status, record.payload = compact_record(Dataset.FBS, remote)
        record.synced_at = datetime.now(timezone.utc)
        await session.commit()
        return {"status": record.status}


@router.post("/fbs/{number}/reopen")
async def reopen_assembly(number: str, session: AsyncSession = Depends(get_session)):
    account = account_id()
    with workflow_errors():
        record = await get_record(session, account, Dataset.FBS, number, locked=True)
        link = await get_fulfillment(session, record)
        if link.assembly_state not in {"marks_pending", "pending"}:
            raise ValueError("Для отправления нет незавершённой команды")
        await get_shipment(session, link)
        async with open_seller(account) as client:
            remote = await client.posting_detail(number)
            if remote.get("status") != "awaiting_packaging":
                raise ValueError("Отправление больше не ожидает сборки")
            if link.assembly_state == "pending":
                failed = remote.get("substatus") == "ship_failed"
            else:
                result = await client.exemplars(number, check=True)
                failed = result.get("status") == "ship_not_available"
        if not failed:
            raise ValueError("Ozon ещё не подтвердил ошибку предыдущей команды")
        if link.split_numbers and (
            link.split_numbers.get("numbers")
            or (remote.get("related_postings") or {}).get("related_posting_numbers")
        ):
            raise ValueError("Ozon уже создал отдельные отправления. Проверьте разделение")
        link.split_numbers = None
        link.assembly_state = "new"
        link.package_snapshot = None
        await session.commit()
        return workflow_data(link)


@router.post("/fbs/{number}/cancel-local")
async def close_cancelled_posting(number: str, session: AsyncSession = Depends(get_session)):
    with workflow_errors():
        return await close_cancelled_fbs(session, account_id(), number)


@router.get("/fbs/{number}/label")
async def download_label(
    number: str,
    box_id: int | None = Query(None, gt=0),
    session: AsyncSession = Depends(get_session),
):
    account = account_id()
    with workflow_errors():
        record = await get_record(session, account, Dataset.FBS, number)
        link = await session.scalar(
            select(OzonFulfillment).where(
                OzonFulfillment.record_id == record.id,
            )
        )
        target = number
        if link and link.split_numbers:
            boxes = await package_postings(session, link.id)
            box = next((row for row, _ in boxes if row.package_id == box_id), None)
            if box is None:
                raise ValueError("Сверьте номера отправлений Ozon и выберите коробку")
            target = box.posting_number
        elif box_id is not None:
            raise ValueError("Отдельная коробка не найдена")
        async with open_seller(account) as client:
            data = await client.label(target)
    return Response(
        data,
        media_type="application/pdf",
        headers={
            "Content-Disposition": 'attachment; filename="ozon-label.pdf"',
            "Cache-Control": "no-store",
        },
    )


@router.get("/carriages/{key}/document")
async def download_carriage_document(key: str, session: AsyncSession = Depends(get_session)):
    account = account_id()
    with workflow_errors():
        record = await get_record(session, account, Dataset.CARRIAGES, key)
        carriage_id = record.payload.get("carriage_id")
        if not carriage_id or record.status not in {"approving", "submitted"}:
            raise ValueError("Перевозка ещё не подтверждена")
        async with open_seller(account) as client:
            data = await client.carriage_document(int(carriage_id))
    return Response(
        data,
        media_type="application/pdf",
        headers={
            "Content-Disposition": 'attachment; filename="ozon-carriage.pdf"',
            "Cache-Control": "no-store",
        },
    )


@router.post("/returns/{number}/draft")
async def draft_return(
    number: str,
    session: AsyncSession = Depends(get_session),
    user: User = Depends(require_admin),
):
    with workflow_errors():
        record = await get_record(session, account_id(), Dataset.RETURNS, number, locked=True)
        return_id = await create_return(session, record, user.id)
        await session.commit()
        return {"return_id": return_id}


@router.post("/payout/{period}/{index}/match")
async def match_payout(
    period: str,
    index: int,
    data: PayoutMatch,
    session: AsyncSession = Depends(get_session),
    user: User = Depends(require_admin),
):
    with workflow_errors():
        record = await get_record(session, account_id(), Dataset.CASH_FLOW, period, locked=True)
        payments = record.payload.get("payments") or []
        if not 0 <= index < len(payments):
            raise ValueError("В отчёте Ozon нет такой выплаты")
        payment = payments[index]
        previous = await session.scalar(
            select(OzonPayoutLink).where(
                OzonPayoutLink.record_id == record.id,
                OzonPayoutLink.payment_index == index,
            )
        )
        if previous is not None:
            if (
                previous.transaction_id != data.transaction_id
                or previous.payment_snapshot != payment
            ):
                raise ValueError("Выплата уже сверена. Проверьте сохранённую связь")
            return {"transaction_id": previous.transaction_id}
        txn = await session.scalar(
            select(BankTransaction)
            .where(
                BankTransaction.id == data.transaction_id,
            )
            .with_for_update(of=BankTransaction)
        )
        if (
            txn is None
            or txn.direction != BankTxnDirection.INCOMING
            or (
                txn.counterparty_inn != data.payer_inn
                or txn.currency != payment.get("currency_code")
                or txn.amount != payout_amount(payment.get("payment"))
            )
        ):
            raise ValueError("Поступление должно совпадать с выплатой по ИНН, валюте и сумме")
        if await session.scalar(
            select(OzonPayoutLink.id).where(
                OzonPayoutLink.transaction_id == txn.id,
            )
        ):
            raise ValueError("Это поступление уже связано с другой выплатой")
        session.add(
            OzonPayoutLink(
                record_id=record.id,
                payment_index=index,
                transaction_id=txn.id,
                payment_snapshot=payment,
                user_id=user.id,
            )
        )
        await session.commit()
        return {"transaction_id": txn.id}


@router.delete("/payout/{period}/{index}/match")
async def clear_changed_payout(
    period: str,
    index: int,
    transaction_id: int = Query(gt=0),
    session: AsyncSession = Depends(get_session),
):
    with workflow_errors():
        record = await get_record(session, account_id(), Dataset.CASH_FLOW, period, locked=True)
        link = await session.scalar(
            select(OzonPayoutLink).where(
                OzonPayoutLink.record_id == record.id,
                OzonPayoutLink.payment_index == index,
            )
        )
        if link is None:
            return {"cleared": False}
        payments = record.payload.get("payments") or []
        if link.transaction_id != transaction_id or (
            0 <= index < len(payments) and payments[index] == link.payment_snapshot
        ):
            raise ValueError("Связь актуальна или изменилась. Обновите период сверки.")
        await session.delete(link)
        await session.commit()
        return {"cleared": True}


@router.get("/payout/{period}/{index}/candidates")
async def payout_candidates(
    period: str,
    index: int,
    payer_inn: str = Query(pattern=r"^(?:[0-9]{10}|[0-9]{12})$"),
    session: AsyncSession = Depends(get_session),
):
    with workflow_errors():
        record = await get_record(session, account_id(), Dataset.CASH_FLOW, period)
        payments = record.payload.get("payments") or []
        if not 0 <= index < len(payments):
            raise ValueError("В отчёте Ozon нет такой выплаты")
        payment = payments[index]
        rows = (
            await session.scalars(
                select(BankTransaction)
                .where(
                    BankTransaction.direction == BankTxnDirection.INCOMING,
                    BankTransaction.counterparty_inn == payer_inn,
                    BankTransaction.currency == payment.get("currency_code"),
                    BankTransaction.amount == payout_amount(payment.get("payment")),
                    ~select(OzonPayoutLink.id)
                    .where(OzonPayoutLink.transaction_id == BankTransaction.id)
                    .exists(),
                )
                .order_by(BankTransaction.value_date.desc(), BankTransaction.id.desc())
                .limit(30)
            )
        ).all()
        return [
            {
                "id": row.id,
                "date": row.value_date,
                "number": row.doc_number,
                "counterparty": row.counterparty_name,
                "purpose": (row.purpose or "")[:180],
            }
            for row in rows
        ]


class PayoutPlanRequest(BaseModel):
    bank_account_id: int = Field(gt=0)
    payer_inn: str = Field(pattern=r"^(?:[0-9]{10}|[0-9]{12})$")
    start: date
    end: date


class PayoutPlanLine(BaseModel):
    payment_index: int = Field(ge=0)
    transaction_id: int = Field(gt=0)


class PayoutApplyRequest(PayoutPlanRequest):
    matches: list[PayoutPlanLine] = Field(min_length=1, max_length=1000)


@router.get("/payout/bank-accounts")
async def payout_bank_accounts(session: AsyncSession = Depends(get_session)):
    rows = (
        await session.scalars(
            select(BankAccount)
            .where(BankAccount.is_active.is_(True))
            .order_by(BankAccount.bank_name)
        )
    ).all()
    return [{"id": row.id, "name": row.bank_name, "number": row.account_number} for row in rows]


@router.post("/payout/{period}/plan")
async def preview_payout_plan(
    period: str, body: PayoutPlanRequest, session: AsyncSession = Depends(get_session)
):
    if not body.start <= body.end <= body.start + timedelta(days=62):
        raise HTTPException(422, "Выберите период выписки продолжительностью не больше 63 дней.")
    with workflow_errors():
        record = await get_record(session, account_id(), Dataset.CASH_FLOW, period)
        return await payout_plan(
            session, record, body.bank_account_id, body.payer_inn, body.start, body.end
        )


@router.post("/payout/{period}/apply")
async def apply_payout_plan(
    period: str,
    body: PayoutApplyRequest,
    session: AsyncSession = Depends(get_session),
    user: User = Depends(require_admin),
):
    if not body.start <= body.end <= body.start + timedelta(days=62):
        raise HTTPException(422, "Выберите период выписки продолжительностью не больше 63 дней.")
    with workflow_errors():
        record = await get_record(session, account_id(), Dataset.CASH_FLOW, period, locked=True)
        plan = await payout_plan(
            session,
            record,
            body.bank_account_id,
            body.payer_inn,
            body.start,
            body.end,
            lock_transactions=True,
        )
        ready = {
            (row["payment_index"], row["transaction_id"])
            for row in plan
            if row["status"] == "ready"
        }
        payments = record.payload.get("payments") or []
        reviewed = {(row.payment_index, row.transaction_id) for row in body.matches}
        saved = {
            (row.payment_index, row.transaction_id)
            for row in await session.scalars(
                select(OzonPayoutLink).where(OzonPayoutLink.record_id == record.id)
            )
            if row.payment_index < len(payments)
            and payments[row.payment_index] == row.payment_snapshot
        }
        if len(reviewed) != len(body.matches) or not reviewed <= (ready | saved):
            raise ValueError("Состав совпадений изменился. Повторите предварительную сверку.")
        session.add_all(
            [
                OzonPayoutLink(
                    record_id=record.id,
                    payment_index=index,
                    transaction_id=txn,
                    user_id=user.id,
                    payment_snapshot=payments[index],
                )
                for index, txn in reviewed - saved
            ]
        )
        await session.commit()
        return {"matched": len(reviewed)}


@router.get("/payout/{period}/bank-export")
async def payout_bank_export(
    period: str,
    bank_account_id: int = Query(gt=0),
    session: AsyncSession = Depends(get_session),
):
    with workflow_errors():
        account = account_id()
        record = await get_record(session, account, Dataset.CASH_FLOW, period)
        bank = await session.get(BankAccount, bank_account_id)
        company = await session.scalar(
            select(CompanyProfile).where(CompanyProfile.ozon_account_id == account)
        )
        if (
            not bank
            or bank.currency != "RUB"
            or not company
            or not company.inn
            or (company.bank_account and company.bank_account != bank.account_number)
        ):
            raise ValueError(
                "Для выгрузки укажите рублёвый счёт и заполните реквизиты юрлица Ozon."
            )
        rows = (
            await session.execute(
                select(OzonPayoutLink, BankTransaction)
                .join(BankTransaction, OzonPayoutLink.transaction_id == BankTransaction.id)
                .join(BankStatement, BankTransaction.statement_id == BankStatement.id)
                .where(
                    OzonPayoutLink.record_id == record.id,
                    BankStatement.bank_account_id == bank_account_id,
                    BankTransaction.currency == "RUB",
                    BankTransaction.direction == BankTxnDirection.INCOMING,
                )
                .order_by(BankTransaction.value_date, BankTransaction.id)
            )
        ).all()
        payments = record.payload.get("payments") or []
        if not rows:
            raise ValueError("На выбранном счёте нет сверенных выплат за этот период.")
        if any(
            link.payment_index >= len(payments)
            or payments[link.payment_index] != link.payment_snapshot
            or txn.amount != payout_amount(link.payment_snapshot.get("payment"))
            for link, txn in rows
        ):
            raise ValueError(
                "Сверенная выплата изменилась. Проверьте отчёт и банковскую выписку."
            )
        content = bank_exchange(bank, company, [txn for _, txn in rows])
    return Response(
        content,
        media_type="application/octet-stream",
        headers={"Content-Disposition": 'attachment; filename="ozon-payouts-1c.txt"'},
    )

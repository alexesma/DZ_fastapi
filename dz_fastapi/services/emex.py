"""Emex supplier API and publication of a generated customer price list."""

import json
import logging
import os
from collections.abc import Iterator
from functools import partial
from tempfile import SpooledTemporaryFile
from uuid import UUID

import httpx
from sqlalchemy import select
from sqlalchemy.orm import raiseload

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.partner import (
    CustomerPriceList,
    CustomerPriceListConfig,
    CustomerPriceListExportRow,
)

EMEX_URL = "https://supplier-api.emex.ru/api/v1"
ACTIVE_UPLOAD_STATES = ("starting", "queued", "processing")
logger = logging.getLogger("dz_fastapi")


class EmexError(ValueError):
    def __init__(self, message, *, status=None, payload=None):
        super().__init__(message)
        self.status = status
        self.payload = payload or {}


def emex_token(config_id: int) -> str:
    name = f"EMEX_API_TOKEN_{config_id}"
    token = os.environ.get(name, "").strip()
    if not token:
        raise EmexError(f"Добавьте токен {name} в окружение сервера")
    return token


def emex_client(config_id: int) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        base_url=EMEX_URL, headers={"Authorization": f"Bearer {emex_token(config_id)}"},
        timeout=httpx.Timeout(45, connect=10), follow_redirects=False,
    )


async def request(client, method, path, *, params=None, payload=None, content=None, pdf=False):
    kwargs = {"params": params}
    if payload is not None:
        kwargs["json"] = payload
    if content is not None:
        kwargs.update(content=content, headers={"Content-Type": "application/json"})
    try:
        response = await client.request(method, path, **kwargs)
    except httpx.RequestError as exc:
        raise EmexError("Emex не ответил. Проверьте состояние операции перед повтором") from exc
    if response.is_success and pdf:
        if not response.content.startswith(b"%PDF-"):
            raise EmexError("Emex не вернул файл PDF")
        return response.content
    if response.is_success and not response.content:
        return {}
    try:
        result = response.json()
    except ValueError as exc:
        hint = " Слишком большой блок прайса" if response.status_code == 413 else ""
        raise EmexError(f"Emex вернул ответ без JSON (HTTP {response.status_code}).{hint}",
                        status=response.status_code) from exc
    if not isinstance(result, dict):
        raise EmexError("Неожиданный формат ответа Emex")
    if not response.is_success:
        # Keep the error code and structured row errors; do not log headers or tokens.
        code = str(result.get("error") or "REQUEST_FAILED")[:100]
        raise EmexError(f"Emex: HTTP {response.status_code} ({code})",
                        status=response.status_code, payload=result)
    return result


def offer_rows(rows, *, in_stock: bool, seen=None) -> Iterator[dict]:
    if seen is None:
        seen = set()
    for row in rows:
        brand, oem = row.advertised_brand.strip(), row.advertised_oem.strip()
        if row.quantity == 0:
            continue
        key = (" ".join(brand.casefold().split()), "".join(c for c in oem.upper() if c.isalnum()))
        label = f"{brand} {oem}"
        if not key[0] or not key[1] or len(brand) > 50 or len(key[1]) > 20:
            raise EmexError(f"Недопустимый бренд или артикул Emex: {label}")
        if key in seen:
            raise EmexError(f"В прайсе Emex повторяется позиция {label}")
        seen.add(key)
        if not row.price.is_finite() or row.price <= 0 or row.quantity < 0:
            raise EmexError(f"Недопустимая цена или остаток Emex: {label}")
        if in_stock and row.quantity > 32766:
            raise EmexError(f"Остаток Emex превышает 32766: {label}")
        if not 1 <= row.multiplicity <= 9998:
            raise EmexError(f"Недопустимое количество в упаковке Emex: {label}")
        yield {
            "makeName": brand, "detailNumber": oem, "price": float(row.price),
            "quantity": row.quantity if in_stock else None, "pack": row.multiplicity,
            "partDescription": (row.advertised_name or "")[:50] or None,
        }


# Шлюз Emex отвечает HTTP 413 на тела порядка мегабайта, поэтому блоки небольшие.
def encode_parts(offers, *, max_rows=5_000, max_bytes=512 * 1024):
    part, rows, size = 1, [], 0
    for offer in offers:
        encoded = json.dumps(offer, ensure_ascii=False, separators=(",", ":")).encode()
        extra = len(encoded) + 1
        if extra + 64 > max_bytes:
            raise EmexError("Одна строка превышает размер блока Emex")
        if rows and (len(rows) >= max_rows or size + extra + 64 > max_bytes):
            yield part, rows
            part, rows, size = part + 1, [], 0
        rows.append(encoded)
        size += extra
    if rows:
        yield part, rows


def _set_delivery(pricelist, meta):
    pricelist.generation_summary = {**(pricelist.generation_summary or {}), "emex": meta}


def pending_price_filter():
    return CustomerPriceList.generation_summary["emex"]["status"].as_string().in_(
        ACTIVE_UPLOAD_STATES
    )


def _code_path(code):
    if len(code) != 4 or not code.isascii() or not code.isalpha() or code != code.upper():
        raise EmexError("Код прайс-листа Emex должен состоять из четырёх латинских букв")
    return f"/pricelists/{code}"


async def _start(client, path):
    try:
        return await request(client, "POST", f"{path}/start")
    except EmexError as exc:
        if exc.status == 409 and exc.payload.get("error") == "SESSION_ALREADY_STARTED":
            return await request(client, "GET", path)
        raise


async def publish_pricelist(session, config, pricelist_id) -> str:
    pricelist = await session.scalar(
        select(CustomerPriceList).options(raiseload("*")).where(
            CustomerPriceList.id == pricelist_id,
            CustomerPriceList.customer_config_id == config.id,
            CustomerPriceList.customer_id == config.customer_id,
        )
    )
    if pricelist is None:
        raise EmexError("Для API Emex нужна сохранённая версия прайса")
    snapshot = pricelist.generation_summary or {}
    previous = snapshot.get("emex") or {}
    if previous.get("code") == config.emex_price_list_code:
        if previous.get("status") in ACTIVE_UPLOAD_STATES:
            return "queued"
        if pricelist.generation_status == "sent" and previous.get("status") == "completed":
            return "sent"
    if await session.scalar(select(CustomerPriceList.id).where(
        CustomerPriceList.customer_config_id == config.id, pending_price_filter(),
    ).limit(1)):
        raise EmexError("Предыдущая загрузка Emex ещё обрабатывается")
    if any(row.get("excluded_from_delivery") for row in snapshot.get("source_freshness", [])):
        raise EmexError("Полная замена в Emex остановлена: есть исключённые устаревшие источники")
    code = config.emex_price_list_code
    path = _code_path(code)
    async with emex_client(config.id) as client:
        card = await request(client, "GET", path)
        settings = card.get("priceList") if isinstance(card.get("priceList"), dict) else card
        if settings.get("isEnabled") is not True:
            raise EmexError(f"Прайс-лист Emex {code} выключен")
        if settings.get("currencyCode") not in {"RUR", "RUB"}:
            raise EmexError("Для этого экспорта прайс-лист Emex должен быть в рублях")
        in_stock = settings.get("isProductsInStock")
        if not isinstance(in_stock, bool):
            raise EmexError("Emex не вернул настройку наличия прайс-листа")
        columns = CustomerPriceListExportRow
        # Validate a stable snapshot before opening the replacement session, spilling
        # large snapshots to disk to avoid retaining multiple copies of the price list.
        with SpooledTemporaryFile(max_size=4 * 1024 * 1024) as spool:
            stream = await session.stream(select(
                columns.advertised_brand, columns.advertised_oem, columns.advertised_name,
                columns.price, columns.quantity, columns.multiplicity,
            ).where(columns.customer_pricelist_id == pricelist_id).order_by(columns.id))
            seen = set()
            try:
                async for batch in stream.partitions(5000):
                    for offer in offer_rows(batch, in_stock=in_stock, seen=seen):
                        spool.write(json.dumps(offer, ensure_ascii=False).encode() + b"\n")
            finally:
                await stream.close()
            del seen
            if not spool.tell():
                raise EmexError("Пустой прайс не передаётся на полную замену в Emex")
            spool.seek(0)
            created = await request(client, "POST", f"{path}/replace")
            try:
                session_id = str(UUID(str(created["sessionId"])))
            except (ValueError, KeyError) as exc:
                raise EmexError("Emex не вернул идентификатор загрузки") from exc
            session_path = f"{path}/sessions/{session_id}"
            count = 0
            for part, block in encode_parts(json.loads(line) for line in spool):
                content = (f'{{"partNumber":{part},"rows":['.encode() + b",".join(block) + b"]}")
                send = partial(request, client, "POST", f"{session_path}/parts", content=content)
                try:
                    reply = await send()
                except EmexError as exc:
                    if exc.status is not None and exc.status not in {500, 502, 503, 504}:
                        raise
                    reply = await send()  # The identical numbered block is idempotent.
                count += len(block)
                if (reply.get("receivedPartRows") != len(block)
                        or reply.get("receivedTotalRows") != count):
                    raise EmexError("Emex принял другое количество строк. Публикация не запущена")
        _set_delivery(pricelist, {
            "code": code, "session_id": session_id, "status": "starting", "rows": count,
        })
        pricelist.generation_status = "queued"
        await session.commit()
        try:
            await _start(client, session_path)
        except EmexError as exc:
            if exc.status is not None and exc.status < 500 and exc.status != 429:
                _set_delivery(pricelist, {
                    **pricelist.generation_summary["emex"], "status": "failed",
                })
                await session.commit()
                raise
            # Poll the persisted session after ambiguous transmission.
        return "queued"


async def refresh_pending_prices(session_factory, *, limit=20):
    async with session_factory() as session:
        ids = (await session.scalars(
            select(CustomerPriceList.id).where(pending_price_filter())
            .order_by(CustomerPriceList.id).limit(limit)
        )).all()
    for pricelist_id in ids:
        async with session_factory() as session:
            row = await session.scalar(
                select(CustomerPriceList).options(raiseload("*"))
                .where(CustomerPriceList.id == pricelist_id, pending_price_filter())
                .with_for_update(of=CustomerPriceList, skip_locked=True)
            )
            if row is None:
                continue
            meta = row.generation_summary["emex"]
            code = meta["code"]
            path = f"{_code_path(code)}/sessions/{meta['session_id']}"
            try:
                async with emex_client(row.customer_config_id) as client:
                    result = await request(client, "GET", path)
                    if result.get("status") == "collecting" and meta["status"] == "starting":
                        if result.get("receivedRows") != meta["rows"]:
                            raise EmexError("Количество строк сессии изменилось")
                        result = await _start(client, path)
                    status = result.get("status")
                    if status not in {"queued", "processing", "completed", "failed"}:
                        raise EmexError("Неизвестный статус обработки прайса Emex")
                    errors = []
                    rejected = result.get("rejectedRows")
                    unknown = result.get("unknownBrandsCount")
                    if status == "completed" and (
                        type(rejected) is not int or type(unknown) is not int
                        or min(rejected, unknown) < 0 or result.get("receivedRows") != meta["rows"]
                    ):
                        raise EmexError("Счётчики загрузки Emex не совпадают с отправкой")
                    rejected = rejected or 0
                    unknown = unknown or 0
                    if rejected:
                        try:
                            detail = await request(client, "GET", f"{path}/errors/rows",
                                                   params={"page": 0, "pageSize": 20})
                            errors = detail.get("items") or []
                        except EmexError:
                            logger.warning("Emex row errors unavailable for pricelist %s", row.id)
            except EmexError as exc:
                row.send_error = str(exc)
                await session.commit()
                continue
            _set_delivery(row, {
                **meta, "status": status, "rejectedRows": rejected,
                "unknownBrandsCount": unknown, "errors": errors,
            })
            if status == "completed":
                # Emex применил прайс. Отклонённые строки — предупреждение в истории
                # публикаций (поле warning), а не отказ всей публикации.
                row.generation_status = "sent"
                row.sent_at = row.published_at = now_moscow()
                config = await session.get(CustomerPriceListConfig, row.customer_config_id)
                if config and config.emex_price_list_code == code:
                    config.last_sent_at = row.sent_at
                row.send_error = None
            elif status == "failed":
                row.generation_status = "send_failed"
                row.send_error = (
                    f"Emex {code}: {status}, ошибок строк {rejected}, неизвестных брендов {unknown}"
                )
            else:
                row.send_error = None
            await session.commit()

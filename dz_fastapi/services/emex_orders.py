"""Supplier order positions imported into the existing customer order workflow."""

import logging
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.orm import selectinload

from dz_fastapi.models.partner import (
    CUSTOMER_ORDER_STATUS,
    CustomerOrder,
    CustomerOrderConfig,
    CustomerOrderItem,
    CustomerPriceListConfig,
)
from dz_fastapi.services.customer_order_identity import (
    emex_item_key,
    emex_number,
    lock_customer_order_identity,
)
from dz_fastapi.services.emex import EmexError, emex_client, request

logger = logging.getLogger("dz_fastapi")
SOURCE = "emex"
PAGE_SIZE = 200


def identifiers(row):
    return {
        key: str(row[key]) for key in ("orderDetailSubId", "globalId")
        if type(row.get(key)) is int and row[key] > 0
    }


async def fetch_orders(client, date_from, date_to, status=None):
    rows = []
    for page in range(250):
        params = {
            "dateFrom": date_from.isoformat(), "dateTo": date_to.isoformat(),
            "page": page, "pageSize": PAGE_SIZE,
        }
        if status:
            params["status"] = status
        result = await request(client, "GET", "/orders", params=params)
        items = result.get("items")
        if not isinstance(items, list):
            raise EmexError("Emex не вернул список позиций заказа")
        rows.extend(items)
        total = (result.get("filters") or {}).get("totalCount")
        if len(items) < PAGE_SIZE or (isinstance(total, int) and len(rows) >= total):
            return rows
    raise EmexError("Слишком много заказов Emex. Сократите период поиска")


def _remote_snapshot(order, remote):
    data = dict(order.external_payload or {})
    bounds = data.get("response") or {}
    quantity = remote.get("confirmedQuantity")
    if bounds.get("state") in {"sending", "unknown"} and quantity == bounds["quantity"]:
        bounds = {**bounds, "state": "applied"}
    order.external_payload = {**data, "remote": remote, "response": bounds}


def _new_order(config, remote, key):
    try:
        quantity = remote["orderedQuantity"]
        if type(quantity) is not int or quantity <= 0:
            raise ValueError("quantity")
        price = Decimal(str(remote["unitPriceRur"]))
        if not price.is_finite() or not 0 < price < Decimal("100000000"):
            raise ValueError("price")
        received = datetime.fromisoformat(remote["orderDate"].replace("Z", "+00:00"))
        if received.tzinfo is None:
            raise ValueError("date")
        brand, oem = remote["makeName"].strip(), remote["detailNumber"].strip()
        if not brand or not oem or max(len(brand), len(oem)) > 255:
            raise ValueError("brand/oem")
    except (AttributeError, KeyError, TypeError, ValueError, InvalidOperation) as exc:
        raise EmexError(f"В позиции Emex {key} отсутствуют корректные данные заказа") from exc
    return CustomerOrder(
        customer_id=config.customer_id, external_source=SOURCE, external_order_id=key,
        order_number=f"EMEX-{key}", received_at=received, order_date=received.date(),
        import_origin="emex_api", status=CUSTOMER_ORDER_STATUS.NEW,
        items=[CustomerOrderItem(
            row_index=1, brand=brand, oem=oem, name=str(remote.get("detailName") or "")[:512],
            requested_qty=quantity, requested_price=price,
        )],
    )


async def close_held_emails(session, config_id, orders):
    held = (await session.scalars(select(CustomerOrder).where(
        CustomerOrder.processing_state == "EMEX_EMAIL_REVIEW",
        CustomerOrder.external_payload["emex_config_id"].as_integer() == config_id,
        CustomerOrder.deleted_at.is_(None),
    ))).all()
    by_id = {}
    for order in orders:
        remote = order.external_payload["remote"]
        for value in identifiers(remote).values():
            by_id.setdefault(value, []).append(order)
    for email in held:
        data = email.external_payload
        matched = {
            order for order in by_id.get(emex_number(email.order_number), [])
            if email_matches(
                order.external_payload["remote"], email.order_number, data["emex_rows"],
            )
        }
        if len(matched) == 1:
            email.processing_state = "EMEX_EMAIL_DUPLICATE"
            email.deleted_at = datetime.now(timezone.utc)
            email.external_payload = {**data, "duplicate_of": matched.pop().id}


def email_matches(remote, number, item_keys):
    return (
        emex_number(number) in identifiers(remote).values()
        and item_keys == [emex_item_key({
            "oem": remote.get("detailNumber"), "brand": remote.get("makeName"),
            "quantity": remote.get("orderedQuantity"),
        })]
    )


async def matching_email_order(session, config, number, rows):
    if not emex_number(number) or len(rows) != 1:
        return None
    orders = (await session.scalars(select(CustomerOrder).where(
        CustomerOrder.customer_id == config.customer_id,
        CustomerOrder.external_source == SOURCE,
        CustomerOrder.deleted_at.is_(None),
        CustomerOrder.external_payload["config_id"].as_integer() == config.id,
    ))).all()
    keys = [emex_item_key(rows[0])]
    matches = [
        order for order in orders
        if email_matches(order.external_payload["remote"], number, keys)
    ]
    return matches[0] if len(matches) == 1 else None


async def processed_email_orders(session, config, date_from, date_to):
    orders = (await session.scalars(select(CustomerOrder).join(
        CustomerOrderConfig, CustomerOrder.order_config_id == CustomerOrderConfig.id,
    ).where(
        CustomerOrder.customer_id == config.customer_id,
        CustomerOrder.deleted_at.is_(None),
        CustomerOrder.source_email.is_not(None),
        CustomerOrder.external_source.is_(None),
        CustomerOrder.status.in_([CUSTOMER_ORDER_STATUS.PROCESSED, CUSTOMER_ORDER_STATUS.SENT]),
        CustomerOrder.received_at >= datetime.combine(
            date_from - timedelta(days=1), datetime.min.time(), timezone.utc,
        ),
        CustomerOrder.received_at < datetime.combine(
            date_to + timedelta(days=2), datetime.min.time(), timezone.utc,
        ),
        CustomerOrderConfig.pricelist_config_id == config.id,
    ).options(selectinload(CustomerOrder.items)))).all()
    result = {}
    for order in orders:
        if len(order.items) == 1 and emex_number(order.order_number):
            result.setdefault(emex_number(order.order_number), []).append(order)
    return result


async def import_orders(session, config_id, date_from, date_to, status=None, *, auto_codes=()):
    config = await session.get(CustomerPriceListConfig, config_id)
    if not config or not config.emex_price_list_code:
        raise EmexError("Укажите код Emex в конфигурации прайса")
    async with emex_client(config_id) as client:
        rows = await fetch_orders(client, date_from, date_to, status)
    code = config.emex_price_list_code
    await lock_customer_order_identity(session, config.customer_id)
    config = await session.scalar(select(CustomerPriceListConfig)
                                  .where(CustomerPriceListConfig.id == config_id)
                                  .execution_options(populate_existing=True)
                                  .with_for_update(of=CustomerPriceListConfig))
    if config is None or config.emex_price_list_code != code:
        raise EmexError("Настройка Emex изменилась во время загрузки")
    existing = (await session.scalars(select(CustomerOrder).where(
        CustomerOrder.customer_id == config.customer_id,
        CustomerOrder.external_source == SOURCE,
        CustomerOrder.deleted_at.is_(None),
        CustomerOrder.external_payload["config_id"].as_integer() == config_id,
    ).with_for_update(of=CustomerOrder))).all()
    by_id = {}
    for order in existing:
        for key, value in identifiers(order.external_payload.get("remote") or {}).items():
            by_id[(key, value)] = order
    email_orders = await processed_email_orders(session, config, date_from, date_to)
    created = updated = skipped = 0
    observed_orders = set()
    for remote in rows:
        if remote.get("priceListCode") != code:
            continue
        ids = identifiers(remote)
        if not ids:
            skipped += 1
            continue
        matches = {by_id[k] for k in ids.items() if k in by_id}
        if len(matches) > 1:
            raise EmexError("Идентификаторы Emex указывают на разные локальные заказы")
        order = next(iter(matches), None)
        if order:
            updated += 1
        else:
            candidates = {
                email for number in ids.values() for email in email_orders.get(number, [])
                if not email.external_source and email_matches(
                    remote, email.order_number, [emex_item_key(email.items[0])],
                )
            }
            if len(candidates) > 1:
                logger.warning("Несколько обработанных писем для позиции Emex config=%s", config_id)
                skipped += 1
                continue
            kind, value = next(iter(ids.items()))
            key = f"{config_id}-{kind}-{value}"
            if candidates:
                order = candidates.pop()
                order.external_source = SOURCE
                order.external_order_id = key
                updated += 1
            elif remote.get("status") == "new":
                order = _new_order(config, remote, key)
                session.add(order)
                created += 1
            else:
                skipped += 1
                continue
            order.external_payload = {**(order.external_payload or {}), "config_id": config_id}
        _remote_snapshot(order, remote)
        observed_orders.add(order)
        for key in ids.items():
            by_id[key] = order
    await session.flush()
    await close_held_emails(session, config_id, set(by_id.values()))
    auto_order_ids = [
        order.id for order in sorted(observed_orders, key=lambda row: (row.received_at, row.id))
        if order.status == CUSTOMER_ORDER_STATUS.NEW
        and order.import_origin == "emex_api"
        and order.external_payload["remote"].get("status") == "new"
        and order.external_payload["remote"].get("confirmedQuantity") is None
    ] if code in auto_codes else []
    await session.commit()
    if auto_order_ids:
        from dz_fastapi.services.customer_orders import process_manual_customer_order

        for order_id in auto_order_ids:
            try:
                await process_manual_customer_order(session, order_id, automatic_emex_code=code)
            except ValueError as exc:
                await session.rollback()
                logger.warning("Emex: заказ %s ожидает подбора источника: %s", order_id, exc)
            except Exception:
                await session.rollback()
                logger.exception("Emex: не удалось подобрать источник для заказа %s", order_id)
    return {"created": created, "updated": updated, "skipped": skipped}


def order_payload(order):
    data = order.external_payload or {}
    return {"id": order.id, "number": order.order_number, "status": order.status,
            "remote": data.get("remote") or {}, "response": data.get("response") or {}}


async def respond_orders(session, config_id, quantities):
    config = await session.get(CustomerPriceListConfig, config_id)
    if not config or not config.emex_price_list_code:
        raise EmexError("Укажите код Emex в конфигурации прайса")
    orders = (await session.scalars(select(CustomerOrder).where(
        CustomerOrder.id.in_(quantities), CustomerOrder.customer_id == config.customer_id,
        CustomerOrder.external_source == SOURCE, CustomerOrder.deleted_at.is_(None),
        CustomerOrder.external_payload["config_id"].as_integer() == config_id,
    ).order_by(CustomerOrder.id).with_for_update(of=CustomerOrder)
        .options(selectinload(CustomerOrder.items)))).all()
    if len(orders) != len(quantities):
        raise EmexError("Часть заказов не принадлежит этой конфигурации Emex")
    items, index = [], {}
    attempt = uuid4().hex
    for order in orders:
        data = order.external_payload
        remote = data["remote"]
        latest = data.get("response") or {}
        qty = quantities[order.id]
        current = remote.get("confirmedQuantity")
        if remote.get("priceListCode") != config.emex_price_list_code:
            raise EmexError(f"Код прайса заказа №{order.id} больше не совпадает с настройкой")
        if latest.get("state") in {"sending", "unknown"}:
            raise EmexError(f"Сначала сверьте ответ по заказу №{order.id} с Emex")
        if remote.get("status") not in {"new", "confirmed"} or current == qty:
            raise EmexError(f"Заказ №{order.id} уже имеет этот ответ или недоступен для ответа")
        maximum = remote["orderedQuantity"] if current is None else current
        if not 0 <= qty <= maximum:
            raise EmexError(f"Количество для заказа №{order.id} должно быть от 0 до {maximum}")
        prepared = sum(item.ship_qty or 0 for item in order.items)
        if qty != prepared:
            raise EmexError(
                f"В DragonZap к отгрузке по заказу №{order.id}: {prepared}. "
                "Сначала согласуйте количество в карточке заказа"
            )
        ids = identifiers(remote)
        if not ids:
            raise EmexError(f"У заказа №{order.id} нет идентификатора Emex")
        key, value = next(iter(ids.items()))
        items.append({key: int(value), "quantity": qty})
        for identity in ids.items():
            index[identity] = order.id
        order.external_payload = {**data, "response": {
            "state": "sending", "quantity": qty, "attempt": attempt,
        }}
    # Save the claim before a potentially non-idempotent request.
    async with emex_client(config_id) as client:
        await session.commit()
        try:
            result = await request(client, "POST", "/orders/responsed", payload={"items": items})
        except EmexError as exc:
            result = exc.payload
            if exc.status in {400, 401, 403, 404, 422, 429}:
                failure = "rejected"
            else:
                failure = "unknown"
            result = {**result, "request_error": str(exc)}
        else:
            failure = "unknown"
        orders = (await session.scalars(
            select(CustomerOrder).where(CustomerOrder.id.in_(quantities))
            .order_by(CustomerOrder.id).with_for_update(of=CustomerOrder)
            .execution_options(populate_existing=True)
        )).all()
        current = {
            order.id: order for order in orders
            if (order.external_payload.get("response") or {}).get("attempt") == attempt
        }
        applied = set()
        for row in result.get("items") or []:
            target_id = next((index[x] for x in identifiers(row).items() if x in index), None)
            target = current.get(target_id)
            if target and row.get("confirmedQuantity") == quantities[target.id]:
                applied.add(target.id)
                _remote_snapshot(target, row)
        for order in current.values():
            response = order.external_payload["response"]
            if response["state"] != "applied":
                order.external_payload = {
                    **order.external_payload, "response": {**response, "state": failure},
                }
            else:
                applied.add(order.id)
        await session.commit()
    return {"applied": len(applied), "errors": result.get("errors") or [],
            "request_error": result.get("request_error"),
            "orders": [order_payload(row) for row in orders]}


async def scheduled_import(session_factory):
    auto_codes = {
        code.strip().upper() for code in os.getenv("EMEX_AUTO_PROCESS_CODES", "").split(",")
        if code.strip()
    }
    async with session_factory() as session:
        config_ids = (await session.scalars(select(CustomerPriceListConfig.id).where(
            CustomerPriceListConfig.is_active.is_(True),
            CustomerPriceListConfig.emex_import_orders.is_(True),
            CustomerPriceListConfig.emex_price_list_code.is_not(None),
        ))).all()
    today = datetime.now(timezone.utc).date()
    for config_id in config_ids:
        async with session_factory() as session:
            try:
                await import_orders(
                    session, config_id, today - timedelta(days=7), today, auto_codes=auto_codes,
                )
            except Exception:
                logger.warning("Не удалось импортировать заказы Emex config=%s", config_id,
                               exc_info=True)

"""Поставщики с API (Froza, All4car, Forum-Auto, Ivers): доступы, отправка заказов и их статусы."""

import json
import logging
from datetime import timedelta

from cryptography.fernet import InvalidToken
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.partner import SUPPLIER_ORDER_STATUS, SupplierOrder
from dz_fastapi.models.settings import ApiServiceSetting
from dz_fastapi.services import all4car, forum_auto, froza, ivers, tiss
from dz_fastapi.services.order_status_mapping import normalize_external_status_text
from dz_fastapi.services.supplier_order_state import set_supplier_item_decision
from dz_fastapi.services.supplier_soap import SupplierApiError
from dz_fastapi.services.tiss_orders import choose_offer, clean

logger = logging.getLogger("dz_fastapi")

CLIENTS = {"froza": froza, "all4car": all4car, "forum_auto": forum_auto,
           "ivers": ivers}
TRACKING_PERIOD = timedelta(days=60)
FINISHED = "выполнен"


async def get_setting(session: AsyncSession, service: str):
    return await session.scalar(
        select(ApiServiceSetting).where(ApiServiceSetting.service == service)
    )


async def load_credentials(session: AsyncSession, service: str) -> dict | None:
    row = await get_setting(session, service)
    if row is None:
        return None
    try:
        return json.loads(tiss._cipher().decrypt(row.secret.encode()))
    except InvalidToken:
        # сменился секрет приложения: доступы нужно ввести заново
        return None


async def save_credentials(
    session: AsyncSession, service: str, login: str, password: str,
) -> None:
    """Сохраняет только доступы, которые поставщик принял."""
    creds = {"login": login, "password": password}
    await CLIENTS[service].check(creds)
    row = await get_setting(session, service)
    if row is None:
        row = ApiServiceSetting(service=service)
        session.add(row)
    row.secret = tiss._cipher().encrypt(json.dumps(creds).encode()).decode()
    await session.commit()


async def service_of(session: AsyncSession, provider_id: int) -> str | None:
    """По чьему API уходят заказы этому поставщику."""
    return await session.scalar(
        select(ApiServiceSetting.service).where(
            ApiServiceSetting.provider_id == provider_id,
            ApiServiceSetting.service.in_(list(CLIENTS)),
        ).limit(1)
    )


async def send_order(session: AsyncSession, service: str, order: SupplierOrder) -> str | None:
    """Отправить заказ по API. Возвращает текст о строках, не попавших в заказ."""
    client = CLIENTS[service]
    creds = await load_credentials(session, service)
    if not creds:
        raise SupplierApiError(f"Не заданы доступы {client.TITLE}")
    lines = []
    for item in order.items:
        offers = await client.search_rows(creds, item.oem_number)
        offer = choose_offer(offers, item, SupplierApiError)
        lines.append((f"DZ{item.id}", item, offer))
    failed, numbers = await client.place(creds, lines)
    if len(failed) == len(lines):
        raise SupplierApiError(f"{client.TITLE}: " + "; ".join(failed.values()))
    # после двоеточия — номера заказов поставщика, по ним ищутся завершённые
    order.external_request_id = f"DZ{order.id}:{','.join(numbers)}"[:64].rstrip(":,")
    problems = []
    for reference, item, _ in lines:
        if reference in failed:
            # эта строка у поставщика не заказана
            set_supplier_item_decision(item, confirmed_quantity=0, source="supplier")
            problems.append(f"{item.oem_number}: {failed[reference]}")
    return "; ".join(problems)[:2000] or None


def apply_statuses(order: SupplierOrder, title: str, rows: list) -> None:
    by_reference = {row["reference"]: row for row in rows if row["reference"]}
    # если поставщик не хранит номер нашей строки — по его заказу и детали
    numbers = (order.external_request_id or "").partition(":")[2].split(",")
    by_position = {
        (row["did"], clean(row["oem"]), clean(row["brand"])): row
        for row in rows if not row["reference"] and row["did"] in numbers
    }
    found = [
        (item, by_reference.get(f"DZ{item.id}") or next((
            row for (_, oem, brand), row in by_position.items()
            if (oem, brand) == (clean(item.oem_number), clean(item.brand_name))
        ), None))
        for item in order.items
    ]
    found = [(item, row) for item, row in found if row]
    if not found:
        return
    now = now_moscow()
    pending = [row for _, row in found if not row["final"]]
    if pending or len(found) < len(order.items):
        label = f"{title}: {(pending or [found[0][1]])[0]['status']}"
    else:
        label = f"{title}: {FINISHED}"
    order.response_status_raw = label[:255]
    order.response_status_normalized = normalize_external_status_text(label)
    order.response_status_synced_at = now
    for item, row in found:
        if row["confirmed"] is None:
            continue
        quantity = min(row["confirmed"], item.quantity)
        if item.confirmed_quantity != quantity:
            set_supplier_item_decision(item, confirmed_quantity=quantity, source="supplier")
        if row["price"]:
            item.response_price = row["price"]
        item.response_status_raw = f"{title}: {row['status']}"[:255]
        item.response_status_normalized = normalize_external_status_text(item.response_status_raw)
        item.response_status_synced_at = now


async def sync_statuses(session: AsyncSession) -> dict:
    checked = errors = 0
    for service, client in CLIENTS.items():
        row = await get_setting(session, service)
        creds = await load_credentials(session, service)
        if not creds or not row.provider_id:
            continue
        finished = normalize_external_status_text(f"{client.TITLE}: {FINISHED}")
        orders = (await session.scalars(
            select(SupplierOrder)
            .where(
                SupplierOrder.provider_id == row.provider_id,
                SupplierOrder.external_request_id.like("DZ%"),
                SupplierOrder.status == SUPPLIER_ORDER_STATUS.SENT,
                SupplierOrder.sent_at >= now_moscow() - TRACKING_PERIOD,
                or_(
                    SupplierOrder.response_status_normalized.is_(None),
                    SupplierOrder.response_status_normalized != finished,
                ),
            )
            .options(selectinload(SupplierOrder.items))
        )).all()
        if not orders:
            continue
        checked += len(orders)
        try:
            records = await client.tracked_rows(
                creds,
                [f"DZ{item.id}" for order in orders for item in order.items],
                [
                    did for order in orders
                    for did in order.external_request_id.partition(":")[2].split(",") if did
                ],
                min(order.sent_at for order in orders).date(),
            )
        except SupplierApiError as error:
            errors += 1
            logger.warning("%s order statuses: %s", client.TITLE, error)
            continue
        for order in orders:
            apply_statuses(order, client.TITLE, records)
    await session.commit()
    return {"checked": checked, "errors": errors}

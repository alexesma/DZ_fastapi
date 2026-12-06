"""Периодическое обновление загруженных заказов Parts-Soft.

Заказ забирается один раз в момент создания, а дальше Parts-Soft сам ведёт
его: меняются статус, количества (заказано, подтверждено, принято, пришло),
сроки, отказы. Здесь мы подтягиваем это состояние в строки наших заказов и
определяем поставщика по номеру прайса.
"""

from __future__ import annotations

import logging
from collections import Counter
from typing import Any

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from dz_fastapi.core.base import CustomerOrder
from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.partner import CUSTOMER_ORDER_ITEM_STATUS
from dz_fastapi.models.partssoft import PartsSoftPriceSupplier
from dz_fastapi.services.partssoft_order_reconciliation import _fetch_orders, _integer, _text
from dz_fastapi.services.partssoft_reconciliation import PARTS_SOFT_SOURCE

logger = logging.getLogger("dz_fastapi")

REFRESH_DAYS = 10
# Статусы строк заказа в Parts-Soft (справочник «Статусы заказов» админки).
PARTSSOFT_ITEM_STATUS_NAMES = {
    1: "Заказан",
    3: "Выдано",
    4: "Отказ",
    5: "Снят",
    17: "Подтвержден",
    52: "Принят к обработке",
    58: "Пришло на склад",
    59: "В работе",
    60: "Размещено у поставщика",
    61: "В пути",
    63: "Товар к выдаче",
    64: "Обрабатывается менеджером",
    65: "Ожидает оплаты",
    66: "Оприходовано на складе",
}
_STATE_KEYS = (
    "status_id",
    "supplier_status_name",
    "qnt",
    "qnt_ordered",
    "qnt_confirmed",
    "qnt_accept",
    "qnt_income",
    "supplier_order_item_id",
    "inwork_at",
    "min_delivery_day",
    "max_delivery_day",
    "first_cost",
    "cost",
    "price_id",
    "updated_at",
)


def extract_item_state(remote_item: dict[str, Any]) -> dict[str, Any]:
    """Оставляет только значимые поля состояния строки из ответа Parts-Soft."""
    state = {key: remote_item.get(key) for key in _STATE_KEYS}
    status_id = _integer(remote_item.get("status_id"))
    state["status_name"] = PARTSSOFT_ITEM_STATUS_NAMES.get(status_id) if status_id else None
    sys_info = remote_item.get("sys_info")
    if isinstance(sys_info, dict):
        state["visible_sup_logo"] = sys_info.get("visible_sup_logo")
    return state


async def load_price_suppliers(session: AsyncSession) -> dict[int, int]:
    rows = (
        await session.execute(
            select(PartsSoftPriceSupplier.price_id, PartsSoftPriceSupplier.provider_id).where(
                PartsSoftPriceSupplier.provider_id.is_not(None)
            )
        )
    ).all()
    return {int(price_id): int(provider_id) for price_id, provider_id in rows}


async def register_seen_prices(
    session: AsyncSession, seen: dict[int, str | None]
) -> int:
    """Заводит записи для прайсов, которых ещё нет в соответствии."""
    if not seen:
        return 0
    known = set(
        (
            await session.scalars(
                select(PartsSoftPriceSupplier.price_id).where(
                    PartsSoftPriceSupplier.price_id.in_(list(seen))
                )
            )
        ).all()
    )
    created = 0
    for price_id, name in seen.items():
        if price_id in known:
            continue
        session.add(PartsSoftPriceSupplier(price_id=price_id, price_name=name or None))
        created += 1
    if created:
        await session.flush()
    return created


async def refresh_partssoft_orders(
    session: AsyncSession, *, days: int = REFRESH_DAYS
) -> dict[str, Any]:
    """Обновляет состояние строк уже загруженных заказов и их поставщика."""
    start, end, remote_orders = await _fetch_orders(max(1, int(days)), region_id=None)
    remote_by_id = {_text(order.get("id")): order for order in remote_orders if order.get("id")}
    counts: Counter[str] = Counter()
    if not remote_by_id:
        return {"remote_orders_total": 0, "counts": {}}

    seen_prices: dict[int, str | None] = {}
    for order in remote_orders:
        for item in order.get("order_items") or []:
            price_id = _integer(item.get("price_id"))
            if price_id is not None and price_id not in seen_prices:
                seen_prices[price_id] = _text(item.get("price_name")) or None
    counts["new_prices"] += await register_seen_prices(session, seen_prices)
    await autofill_price_suppliers(session)
    price_suppliers = await load_price_suppliers(session)

    local_orders = (
        (
            await session.scalars(
                select(CustomerOrder)
                .options(selectinload(CustomerOrder.items))
                .where(
                    CustomerOrder.external_source == PARTS_SOFT_SOURCE,
                    CustomerOrder.external_order_id.in_(list(remote_by_id)),
                    CustomerOrder.deleted_at.is_(None),
                    # Оптовые заказы, которые мы обрабатываем сами, Parts-Soft не ведёт.
                    or_(
                        CustomerOrder.processing_owner.is_(None),
                        CustomerOrder.processing_owner != "LOCAL",
                    ),
                )
            )
        )
        .unique()
        .all()
    )
    now = now_moscow()
    for local in local_orders:
        remote = remote_by_id.get(_text(local.external_order_id))
        if remote is None:
            continue
        remote_items = {
            _text(item.get("id")): item
            for item in remote.get("order_items") or []
            if item.get("id") is not None
        }
        changed = False
        for item in local.items or []:
            if item.source_resolution_status == "local_workflow":
                continue
            remote_item = remote_items.get(_text(item.external_order_item_id))
            if remote_item is None:
                counts["items_not_found"] += 1
                continue
            state = extract_item_state(remote_item)
            if item.external_state != state:
                item.external_state = state
                changed = True
                counts["items_updated"] += 1
            item.external_state_synced_at = now
            price_id = _integer(remote_item.get("price_id"))
            provider_id = price_suppliers.get(price_id) if price_id is not None else None
            is_supplier_item = item.status == CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER
            if provider_id is not None and item.supplier_id is None and is_supplier_item:
                item.supplier_id = provider_id
                changed = True
                counts["supplier_assigned"] += 1
            elif (
                price_id is not None
                and provider_id is None
                and item.supplier_id is None
                and is_supplier_item
            ):
                counts["supplier_unknown"] += 1
            session.add(item)
        if changed:
            local.external_payload = remote
            session.add(local)
        counts["orders_checked"] += 1
    await session.commit()
    return {
        "days": days,
        "date_from": start.isoformat(),
        "date_to": end.isoformat(),
        "remote_orders_total": len(remote_orders),
        "counts": dict(sorted(counts.items())),
    }


async def autofill_price_suppliers(session: AsyncSession) -> dict[str, Any]:
    """Сопоставляет прайсы Parts-Soft с нашими поставщиками без ручного выбора.

    Поставщик Parts-Soft определяется по снимку из админки, наш поставщик — по
    внешней ссылке (ProviderExternalReference), а при её отсутствии — по точному
    совпадению названия. Уже выбранные вручную значения не меняются.
    """
    from dz_fastapi.models.partner import Provider, ProviderExternalReference
    from dz_fastapi.services.partssoft_price_seed import PARTSSOFT_PRICE_SUPPLIERS

    refs = {
        int(ref.external_supplier_id): int(ref.provider_id)
        for ref in (
            await session.scalars(
                select(ProviderExternalReference).where(
                    ProviderExternalReference.source_system == PARTS_SOFT_SOURCE,
                    ProviderExternalReference.external_supplier_id.is_not(None),
                    ProviderExternalReference.is_active.is_(True),
                )
            )
        ).all()
    }
    names: dict[str, list[int]] = {}
    for provider_id, name in (await session.execute(select(Provider.id, Provider.name))).all():
        names.setdefault(_text(name).casefold(), []).append(int(provider_id))
    rows = {
        int(row.price_id): row
        for row in (await session.scalars(select(PartsSoftPriceSupplier))).all()
    }
    counts: Counter[str] = Counter()
    unresolved: list[str] = []
    for price_id, (supplier_name, external_id) in PARTSSOFT_PRICE_SUPPLIERS.items():
        row = rows.get(price_id)
        if row is None:
            row = PartsSoftPriceSupplier(price_id=price_id)
            session.add(row)
            rows[price_id] = row
            counts["created"] += 1
        if not row.price_name:
            row.price_name = supplier_name
        if row.provider_id is not None:
            continue
        provider_id = refs.get(external_id)
        if provider_id is None:
            same_name = names.get(_text(supplier_name).casefold(), [])
            provider_id = same_name[0] if len(same_name) == 1 else None
        if provider_id is None:
            counts["unresolved"] += 1
            unresolved.append(f"{price_id}: {supplier_name} ({external_id})")
            continue
        row.provider_id = provider_id
        counts["assigned"] += 1
    await session.commit()
    return {"counts": dict(sorted(counts.items())), "unresolved": unresolved}

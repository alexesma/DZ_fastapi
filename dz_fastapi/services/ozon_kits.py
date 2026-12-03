"""Комплекты (KIT): состав, остаток и создание карточки комплекта из карточки Ozon."""

from __future__ import annotations

from decimal import Decimal

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.models.autopart import AutoPart, Photo, preprocess_oem_number
from dz_fastapi.models.ozon import AutoPartKitComponent, OzonOfferLink
from dz_fastapi.services.diadoc_shipment_import import load_brand_index
from dz_fastapi.services.ozon_offers import DEFAULT_VAT_RATE, KIT_SUFFIX, offer_candidates
from dz_fastapi.services.ozon_seller import OzonSeller

_UNITS_MM = {"mm": 1, "cm": 10, "m": 1000}
_UNITS_KG = {"g": Decimal("0.001"), "kg": 1}


async def kit_components(session: AsyncSession, kit_id: int) -> list[tuple[int, int]]:
    """Состав комплекта: пары (id детали, количество в комплекте). Пусто — не комплект."""
    rows = (
        await session.execute(
            select(
                AutoPartKitComponent.component_autopart_id, AutoPartKitComponent.quantity
            )
            .where(AutoPartKitComponent.kit_autopart_id == kit_id)
            .order_by(AutoPartKitComponent.id)
        )
    ).all()
    return [(part_id, int(quantity)) for part_id, quantity in rows]


async def clear_components(session: AsyncSession, kit_id: int) -> None:
    await session.execute(
        delete(AutoPartKitComponent).where(AutoPartKitComponent.kit_autopart_id == kit_id)
    )


async def set_components(
    session: AsyncSession, kit_id: int, items: list[tuple[int, int]]
) -> None:
    merged: dict[int, int] = {}
    for part_id, quantity in items:
        if quantity <= 0:
            raise ValueError("Количество детали в комплекте должно быть больше нуля.")
        merged[part_id] = merged.get(part_id, 0) + quantity
    if not merged:
        raise ValueError("Добавьте в комплект хотя бы одну деталь.")
    if kit_id in merged:
        raise ValueError("Комплект не может содержать сам себя.")
    found = set(
        (await session.scalars(select(AutoPart.id).where(AutoPart.id.in_(list(merged))))).all()
    )
    if found != set(merged):
        raise ValueError("Деталь комплекта не найдена в номенклатуре.")
    nested = (
        await session.scalars(
            select(AutoPartKitComponent.kit_autopart_id).where(
                AutoPartKitComponent.kit_autopart_id.in_(list(merged))
            )
        )
    ).all()
    if nested:
        raise ValueError("Деталь комплекта сама является комплектом.")
    is_component = await session.scalar(
        select(AutoPartKitComponent.id)
        .where(AutoPartKitComponent.component_autopart_id == kit_id)
        .limit(1)
    )
    if is_component:
        raise ValueError("Этот комплект входит в состав другого комплекта.")
    await session.execute(
        delete(AutoPartKitComponent).where(AutoPartKitComponent.kit_autopart_id == kit_id)
    )
    session.add_all(
        AutoPartKitComponent(
            kit_autopart_id=kit_id, component_autopart_id=part_id, quantity=quantity
        )
        for part_id, quantity in merged.items()
    )
    await session.flush()


def _size(card: dict, key: str) -> float | None:
    value = card.get(key)
    factor = _UNITS_MM.get(str(card.get("dimension_unit") or "mm").lower())
    return float(Decimal(str(value)) * factor) if value and factor else None


def _weight(card: dict) -> float | None:
    value = card.get("weight")
    factor = _UNITS_KG.get(str(card.get("weight_unit") or "g").lower())
    return float(Decimal(str(value)) * Decimal(factor)) if value and factor else None


async def create_kit_card(
    session: AsyncSession,
    client: OzonSeller,
    account: str,
    offer_id: str,
    components: list[tuple[int, int]],
) -> dict:
    """Создаёт карточку комплекта в номенклатуре по карточке Ozon и привязывает артикул."""
    text = preprocess_oem_number(offer_id)
    base = text[: -len(KIT_SUFFIX)] if text.endswith(KIT_SUFFIX) else text
    brands = await load_brand_index(session)
    candidates = offer_candidates(base, brands)
    if not candidates:
        raise ValueError("Не удалось определить бренд по артикулу Ozon.")
    brand_id, oem = candidates[0]
    oem_number = f"{oem}{KIT_SUFFIX}"
    existing = await session.scalar(
        select(AutoPart).where(AutoPart.brand_id == brand_id, AutoPart.oem_number == oem_number)
    )
    card = await client.product_card(offer_id)
    if existing is None:
        part = AutoPart(
            brand_id=brand_id,
            oem_number=oem_number,
            name=str(card.get("name") or f"Комплект {oem}")[:255],
            length=_size(card, "depth"),
            width=_size(card, "width"),
            height=_size(card, "height"),
            weight=_weight(card),
        )
        session.add(part)
        await session.flush()
        urls = []
        for key in ("primary_image", "images"):
            raw = card.get(key)
            urls.extend(raw if isinstance(raw, list) else [raw])
        for url in dict.fromkeys(u for u in urls if isinstance(u, str) and u.startswith("http")):
            if await session.scalar(select(Photo.id).where(Photo.url == url)) is None:
                session.add(Photo(autopart_id=part.id, url=url))
    else:
        part = existing
    await set_components(session, part.id, components)
    link = await session.scalar(
        select(OzonOfferLink).where(
            OzonOfferLink.account_id == account, OzonOfferLink.offer_id == offer_id
        )
    )
    if link is None:
        session.add(
            OzonOfferLink(
                account_id=account,
                offer_id=offer_id,
                autopart_id=part.id,
                vat_rate=DEFAULT_VAT_RATE,
            )
        )
    else:
        link.autopart_id = part.id
    await session.commit()
    return {"autopart_id": part.id, "created": existing is None, "oem_number": oem_number}


__all__ = ["create_kit_card", "kit_components", "set_components"]

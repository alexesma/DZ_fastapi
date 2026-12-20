"""LYKMC: их «L + артикул» — это аналог оригинального артикула.

Сотрудник и клиент видят артикул без префикса под маркой автомобиля,
поставщику уходит артикул с L (иначе откажет), а приходуется деталь как
наша DZ + артикул.
"""

from __future__ import annotations

from typing import Iterable

import pandas as pd
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.partner import CustomerOrderItem, SupplierReceiptItem

LYKMC_BRAND = "LYKMC"
PREFIX = "L"
_NOT_ORIGINAL = {LYKMC_BRAND, "DRAGONZAP"}


def public_oem(brand: object, oem: object) -> str | None:
    """Артикул без префикса, если это префиксная позиция LYKMC."""
    if str(brand or "").strip().upper() != LYKMC_BRAND:
        return None
    text = str(oem or "").strip().upper()
    rest = text[len(PREFIX):]
    if not text.startswith(PREFIX) or len(rest) < 5 or not any(c.isdigit() for c in rest):
        return None
    return rest


def with_prefixed_oems(oems: Iterable[str]) -> set[str]:
    """Добавляет префиксные варианты, чтобы найти позиции LYKMC в прайсах."""
    values = {oem for oem in oems if oem}
    return values | {f"{PREFIX}{oem}" for oem in values}


def original_brands(oem: str, known: Iterable[object]) -> list[str]:
    """Марки, под которыми показываем позицию.

    Если рядом есть предложения этого артикула под маркой автомобиля —
    берём их, тогда дорогой дубль схлопнется с дешёвой позицией LYKMC.
    """
    brands = sorted({
        name for value in known
        if (name := str(value or "").strip()) and name.upper() not in _NOT_ORIGINAL
    })
    if brands:
        return brands
    from dz_fastapi.services.process import assign_brand

    return list(assign_brand(oem)) or [LYKMC_BRAND]


def rename_lykmc_rows(df: pd.DataFrame) -> pd.DataFrame:
    """Строки прайса L+артикул превращает в предложения оригинального артикула."""
    if df.empty or not {"brand", "oem_number"}.issubset(df.columns):
        return df
    records = df.to_dict("records")
    renamed = [(row, public_oem(row.get("brand"), row.get("oem_number"))) for row in records]
    if not any(oem for _, oem in renamed):
        return df
    known: dict[str, set[str]] = {}
    for row in records:
        known.setdefault(str(row.get("oem_number") or "").upper(), set()).add(row.get("brand"))
    result = []
    for row, oem in renamed:
        if not oem:
            result.append(row)
            continue
        for brand in original_brands(oem, known.get(oem, ())):
            result.append({
                **row,
                "oem_number": oem,
                "brand": brand,
                "__lykmc": True,
                "__source_oem": row.get("oem_number"),
            })
    return pd.DataFrame(result)


def merge_offers(offers: list) -> list:
    """Выдача поиска: L-позиции под обычным артикулом, без дорогого дубля."""
    renamed = [(offer, public_oem(offer.brand_name, offer.oem_number)) for offer in offers]
    if not any(oem for _, oem in renamed):
        return offers
    known: dict[str, set[str]] = {}
    for offer in offers:
        known.setdefault(offer.oem_number.upper(), set()).add(offer.brand_name)
    cheapest: dict[tuple, float] = {}
    for offer, oem in renamed:
        if oem:
            offer.oem_number = oem
            offer.brand_name = original_brands(oem, known.get(oem, ()))[0]
            key = (offer.provider_id, offer.provider_config_id, oem)
            cheapest[key] = min(offer.price, cheapest.get(key, offer.price))
    return [
        offer for offer, oem in renamed
        if oem or offer.price < cheapest.get(
            (offer.provider_id, offer.provider_config_id, offer.oem_number), float("inf")
        )
    ]


async def _dragonzap_part(session: AsyncSession, source: AutoPart, oem: str) -> AutoPart | None:
    brand_id = await session.scalar(select(Brand.id).where(Brand.name == "DRAGONZAP"))
    if brand_id is None:
        return None
    number = f"DZ{oem}"
    part = await session.scalar(
        select(AutoPart).where(AutoPart.brand_id == brand_id, AutoPart.oem_number == number)
    )
    if part is None:
        part = AutoPart(brand_id=brand_id, oem_number=number, name=source.name)
        session.add(part)
        await session.flush()
    return part


async def relabel_receipt_items(session: AsyncSession, receipt_id: int) -> None:
    """Позиции поступления LYKMC приходуем как нашу деталь DZ + артикул."""
    rows = (
        await session.execute(
            select(SupplierReceiptItem, AutoPart)
            .join(AutoPart, AutoPart.id == SupplierReceiptItem.autopart_id)
            .join(Brand, Brand.id == AutoPart.brand_id)
            .where(
                SupplierReceiptItem.receipt_id == receipt_id,
                Brand.name == LYKMC_BRAND,
            )
        )
    ).all()
    for item, source in rows:
        oem = public_oem(LYKMC_BRAND, source.oem_number)
        if not oem:
            continue
        part = await _dragonzap_part(session, source, oem)
        if part is None:
            continue
        item.autopart_id = part.id
        item.oem_number = part.oem_number
        item.brand_name = "DRAGONZAP"
        if item.customer_order_item_id:
            line = await session.get(CustomerOrderItem, item.customer_order_item_id)
            if line is not None and line.autopart_id == source.id:
                # Сборка ищет остаток по этой ссылке — деталь теперь наша.
                line.autopart_id = part.id
    if rows:
        await session.flush()

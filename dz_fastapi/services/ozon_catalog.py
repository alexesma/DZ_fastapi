"""Создание новых карточек товаров в Ozon из номенклатуры DragonZap."""

from __future__ import annotations

import time
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.models.autopart import AutoPart, Photo
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.ozon import OzonOfferLink
from dz_fastapi.services.ozon_offers import DEFAULT_VAT_RATE, offer_id_for
from dz_fastapi.services.ozon_seller import OzonSeller

SITE_URL = "https://dragonzap.online"
TREE_TTL = 3600
_tree_cache: dict[str, tuple[float, list[dict]]] = {}
OZON_VAT = {
    Decimal("0"): "0",
    Decimal("5"): "0.05",
    Decimal("7"): "0.07",
    Decimal("10"): "0.1",
    Decimal("20"): "0.2",
    Decimal("22"): "0.22",
}


def flatten_tree(nodes: list[dict], path: tuple[str, ...] = (), category_id: int | None = None):
    """Листья дерева категорий Ozon: пара (категория, тип товара) и читаемый путь."""
    result = []
    for node in nodes:
        if node.get("disabled"):
            continue
        current = node.get("description_category_id", category_id)
        name = node.get("category_name") or node.get("type_name") or ""
        if node.get("type_id") is not None:
            result.append(
                {
                    "category_id": category_id,
                    "type_id": node["type_id"],
                    "name": node.get("type_name") or name,
                    "path": " / ".join(path),
                }
            )
        children = node.get("children") or []
        if children:
            result.extend(flatten_tree(children, (*path, name), current))
    return result


async def find_types(client: OzonSeller, account: str, query: str) -> list[dict]:
    cached = _tree_cache.get(account)
    if cached is None or time.monotonic() - cached[0] > TREE_TTL:
        cached = (time.monotonic(), flatten_tree(await client.category_tree()))
        _tree_cache[account] = cached
    words = query.lower().split()
    found = [
        item
        for item in cached[1]
        if all(word in f"{item['path']} {item['name']}".lower() for word in words)
    ]
    return found[:50]


def absolute_url(url: str) -> str:
    return url if url.startswith("http") else f"{SITE_URL}/{url.lstrip('/')}"


async def draft(session: AsyncSession, account: str, autopart_id: int) -> dict:
    row = (
        await session.execute(
            select(AutoPart, Brand.name)
            .join(Brand, Brand.id == AutoPart.brand_id)
            .where(AutoPart.id == autopart_id)
        )
    ).first()
    if row is None:
        raise ValueError("Номенклатура DragonZap не найдена.")
    part, brand = row
    photos = (
        await session.scalars(
            select(Photo.url).where(Photo.autopart_id == part.id).order_by(Photo.id)
        )
    ).all()
    rates = (
        await session.scalars(
            select(OzonOfferLink.vat_rate).where(OzonOfferLink.account_id == account)
        )
    ).all()
    vat = max(set(rates), key=rates.count) if rates else DEFAULT_VAT_RATE
    return {
        "autopart_id": part.id,
        "brand": brand,
        "offer_id": offer_id_for(brand, part.oem_number),
        "name": f"{part.name} {brand} {part.oem_number}"[:500],
        "price": str(part.retail_price or ""),
        "vat_rate": str(vat),
        "width": part.width,
        "height": part.height,
        "length": part.length,
        "weight_kg": part.weight,
        "images": [absolute_url(url) for url in photos if url][:15],
    }


def build_item(data: dict) -> dict:
    """Позиция запроса /v3/product/import. Размеры у нас в мм, вес в кг."""
    vat = OZON_VAT.get(Decimal(str(data["vat_rate"])).normalize())
    if vat is None:
        raise ValueError("Ozon не принимает такую ставку НДС.")
    item = {
        "offer_id": data["offer_id"],
        "name": data["name"],
        "price": str(data["price"]),
        "currency_code": "RUB",
        "vat": vat,
        "description_category_id": data["category_id"],
        "type_id": data["type_id"],
        "images": data["images"],
        "depth": int(data["length"]),
        "width": int(data["width"]),
        "height": int(data["height"]),
        "dimension_unit": "mm",
        "weight": int(round(float(data["weight_kg"]) * 1000)),
        "weight_unit": "g",
        "attributes": [
            {
                "id": attribute["id"],
                "complex_id": 0,
                "values": [
                    {key: value for key, value in entry.items() if value not in (None, "")}
                    for entry in attribute["values"]
                ],
            }
            for attribute in data["attributes"]
        ],
    }
    if data.get("old_price"):
        item["old_price"] = str(data["old_price"])
    return item

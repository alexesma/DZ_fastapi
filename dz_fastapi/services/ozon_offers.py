"""Сопоставление артикулов Ozon (offer_id) с номенклатурой DragonZap.

На Ozon артикул продавца собирается как «БРЕНД + артикул без пробелов»:
TOYOTALEXUS9034112023 — это TOYOTA 9034112023, DRAGONZAPB1301150 — это
DRAGONZAP B1301150. Бренд узнаём по названиям брендов и их синонимам
(в том числе составным, как TOYOTALEXUS), остаток строки — артикул.
"""

from __future__ import annotations

from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.models.autopart import AutoPart, preprocess_oem_number
from dz_fastapi.models.brand import Brand
from dz_fastapi.models.ozon import OzonOfferLink, OzonRecord
from dz_fastapi.services.diadoc_shipment_import import BrandIndex, _brand_key, load_brand_index
from dz_fastapi.services.ozon_seller import Dataset

# Продажи на Ozon ведёт юрлицо без НДС: по умолчанию ставка 0 («без НДС»).
DEFAULT_VAT_RATE = Decimal("0.00")
# Как бренд записан в артикулах Ozon -> как он называется у нас. Toyota на Ozon
# идёт как TOYOTALEXUS (так заведена почти вся номенклатура), а у нас бренд TOYOTA.
OZON_BRAND_ALIASES = {"toyotalexus": "toyota"}


def offer_id_for(brand_name: str, oem_number: str) -> str:
    """Артикул Ozon для новой позиции: бренд и артикул слитно, как на уже созданных."""
    brand = _brand_key(brand_name)
    for alias, target in OZON_BRAND_ALIASES.items():
        if brand == target:
            brand = alias
    return f"{brand.upper()}{preprocess_oem_number(oem_number)}"


def offer_candidates(offer_id: str, brands: BrandIndex) -> list[tuple[int, str]]:
    """Варианты «канонический бренд, артикул» для артикула Ozon, длинные бренды первыми."""
    text = preprocess_oem_number(offer_id or "")
    known = dict(brands.id_by_key)
    for alias, target in OZON_BRAND_ALIASES.items():
        if target in known:
            known[alias] = known[target]
    prefixes = sorted(
        ((key, brand_id) for key, brand_id in known.items() if text.startswith(key.upper())),
        key=lambda item: -len(item[0]),
    )
    found: list[tuple[int, str]] = []
    for key, brand_id in prefixes:
        rest = text[len(key):]
        if rest:
            found.append((brand_id, rest))
        # TOYOTA + LEXUS + 9034112023: второй бренд тоже не часть артикула
        for second, second_id in prefixes:
            tail = rest[len(second):] if rest.startswith(second.upper()) else ""
            if tail and second != key:
                found.append((brands.canonical(second_id) or second_id, tail))
                found.append((brand_id, tail))
    return found


async def match_offer(session: AsyncSession, offer_id: str, brands: BrandIndex) -> int | None:
    """id номенклатуры для артикула Ozon или None, если однозначно не нашли."""
    for brand_id, oem in offer_candidates(offer_id, brands):
        rows = (
            await session.scalars(select(AutoPart).where(AutoPart.oem_number == oem))
        ).all()
        parts = [part for part in rows if brands.canonical(part.brand_id) == brand_id]
        if len(parts) == 1:
            return parts[0].id
        if parts:
            # дубли карточки внутри одного бренда: берём ту, что завели первой
            return min(part.id for part in parts)
    return None


async def auto_map_offers(
    session: AsyncSession, account: str, vat_rate: Decimal | None = None
) -> dict:
    """Привязывает товары Ozon без привязки к номенклатуре по схеме БРЕНД+артикул."""
    offers = (
        await session.scalars(
            select(OzonRecord.external_id).where(
                OzonRecord.account_id == account,
                OzonRecord.dataset == Dataset.PRODUCTS.value,
            )
        )
    ).all()
    linked = set(
        (
            await session.scalars(
                select(OzonOfferLink.offer_id).where(OzonOfferLink.account_id == account)
            )
        ).all()
    )
    if vat_rate is None:
        vat_rate = DEFAULT_VAT_RATE
    brands = await load_brand_index(session)
    mapped, unmatched = [], []
    for offer in offers:
        if offer in linked:
            continue
        autopart_id = await match_offer(session, offer, brands)
        if autopart_id is None:
            unmatched.append(offer)
            continue
        statement = insert(OzonOfferLink).values(
            account_id=account, offer_id=offer, autopart_id=autopart_id, vat_rate=vat_rate
        )
        await session.execute(
            statement.on_conflict_do_nothing(constraint="uq_ozon_offer_link")
        )
        mapped.append(offer)
    await session.commit()
    return {"mapped": len(mapped), "unmatched": unmatched, "vat_rate": str(vat_rate)}


async def offer_names(session: AsyncSession, account: str, offers: list[str]) -> dict[str, dict]:
    """Привязанная номенклатура по артикулам Ozon (для списков заказов)."""
    if not offers:
        return {}
    rows = (
        await session.execute(
            select(
                OzonOfferLink.offer_id, AutoPart.id, AutoPart.oem_number, Brand.name, AutoPart.name
            )
            .join(AutoPart, AutoPart.id == OzonOfferLink.autopart_id)
            .join(Brand, Brand.id == AutoPart.brand_id)
            .where(OzonOfferLink.account_id == account, OzonOfferLink.offer_id.in_(offers))
        )
    ).all()
    return {
        offer: {"autopart_id": part_id, "oem": oem, "brand": brand, "name": name}
        for offer, part_id, oem, brand, name in rows
    }


KIT_SUFFIX = "KIT"


async def suggest_parts(session: AsyncSession, offer_id: str, limit: int = 10) -> list[dict]:
    """Кандидаты номенклатуры для ручного сопоставления артикула Ozon.

    Перебирает бренд+артикул и тот же артикул без суффикса KIT (комплект).
    """
    brands = await load_brand_index(session)
    variants = [offer_id]
    if preprocess_oem_number(offer_id).endswith(KIT_SUFFIX):
        variants.append(preprocess_oem_number(offer_id)[: -len(KIT_SUFFIX)])
    found: dict[int, dict] = {}
    for variant in variants:
        for brand_id, oem in offer_candidates(variant, brands):
            rows = (
                await session.execute(
                    select(
                        AutoPart.id,
                        AutoPart.oem_number,
                        AutoPart.name,
                        Brand.name,
                        AutoPart.brand_id,
                    )
                    .join(Brand, Brand.id == AutoPart.brand_id)
                    .where(AutoPart.oem_number == oem)
                )
            ).all()
            for part_id, oem_number, name, brand, part_brand in rows:
                found.setdefault(
                    part_id,
                    {
                        "id": part_id,
                        "oem_number": oem_number,
                        "name": name,
                        "brand": brand,
                        "exact": brands.canonical(part_brand) == brand_id
                        and variant == offer_id,
                    },
                )
    # Сам комплект (артикул с суффиксом KIT) не может быть своей же деталью.
    parts = [item for item in found.values() if not item["oem_number"].upper().endswith(KIT_SUFFIX)]
    return sorted(parts, key=lambda item: not item["exact"])[:limit]

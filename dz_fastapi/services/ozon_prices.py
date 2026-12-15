from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

from sqlalchemy import select

from dz_fastapi.models.ozon import OzonOfferLink, OzonRecord
from dz_fastapi.models.partner import CustomerPriceListExportRow
from dz_fastapi.services.ozon_seller import Dataset
from dz_fastapi.services.ozon_sync import scope

CENT = Decimal("0.01")


def rubles(value) -> Decimal | None:
    try:
        amount = Decimal(str(value))
        if amount.is_finite() and 0 < amount < 10**9:
            return amount.quantize(CENT) or None
    except InvalidOperation:
        pass
    return None


async def import_current_prices(session, client, account):
    rows = (await session.scalars(select(OzonRecord).where(
        *scope(account, Dataset.PRODUCTS), OzonRecord.local_price.is_(None),
    ).order_by(OzonRecord.id))).all()
    copied = 0
    for offset in range(0, len(rows), 100):
        batch = rows[offset:offset + 100]
        prices = await current_price_by_offer(client, [row.external_id for row in batch])
        now = datetime.now(timezone.utc)
        for row in batch:
            remote = prices.get(row.external_id, {})
            amount = rubles(remote.get("price"))
            if amount is not None and remote.get("currency_code") == "RUB":
                row.local_price = amount
                row.local_price_updated_at = now
                copied += 1
    return {"imported": copied, "unavailable": len(rows) - copied}


async def current_price_by_offer(client, offer_ids):
    return {
        row["offer_id"]: row.get("price") or {}
        for row in await client.product_prices(offer_ids)
        if row.get("offer_id")
    } if offer_ids else {}


async def price_preview(session, client, account, pricelist_id, offer_ids):
    if pricelist_id is None:
        local = dict((await session.execute(select(
            OzonRecord.external_id, OzonRecord.local_price,
        ).where(
            *scope(account, Dataset.PRODUCTS), OzonRecord.external_id.in_(offer_ids),
        ))).all())
        links = {offer: offer for offer in local}
        prices = {offer: {value} for offer, value in local.items()}
    else:
        links, prices = await customer_list_prices(session, account, pricelist_id, offer_ids)
    remote = await current_price_by_offer(client, list(links))
    result = []
    for offer in offer_ids:
        candidates = prices.get(links.get(offer), set())
        proposed = next(iter(candidates)) if len(candidates) == 1 else None
        current = rubles(remote.get(offer, {}).get("price"))
        currency = remote.get(offer, {}).get("currency_code")
        status = "ready"
        if offer not in links:
            status = "unmapped"
        elif len(candidates) > 1:
            status = "ambiguous"
        elif proposed is None:
            status = "no_source_price"
        elif current is None or currency != "RUB":
            status = "unavailable"
        elif current == proposed:
            status = "unchanged"
        result.append({
            "offer_id": offer, "current_price": current, "new_price": proposed,
            "status": status,
        })
    return result


async def customer_list_prices(session, account, pricelist_id, offer_ids):
    links = dict((await session.execute(select(
        OzonOfferLink.offer_id, OzonOfferLink.autopart_id,
    ).where(
        OzonOfferLink.account_id == account, OzonOfferLink.offer_id.in_(offer_ids),
    ))).all())
    prices = defaultdict(set)
    if links:
        rows = await session.execute(select(
            CustomerPriceListExportRow.source_autopart_id, CustomerPriceListExportRow.price,
        ).where(
            CustomerPriceListExportRow.customer_pricelist_id == pricelist_id,
            CustomerPriceListExportRow.source_autopart_id.in_(set(links.values())),
            CustomerPriceListExportRow.row_type == "direct",
        ).distinct())
        for part_id, price in rows:
            prices[part_id].add(rubles(price))
    return links, prices

from collections import defaultdict
from decimal import Decimal, InvalidOperation

from sqlalchemy import select

from dz_fastapi.models.ozon import OzonOfferLink
from dz_fastapi.models.partner import CustomerPriceListExportRow

CENT = Decimal("0.01")


def rubles(value) -> Decimal | None:
    try:
        amount = Decimal(str(value))
        if amount.is_finite() and 0 < amount < 10**9:
            return amount.quantize(CENT)
    except InvalidOperation:
        pass
    return None


async def price_preview(session, client, account, pricelist_id, offer_ids):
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
    remote = {
        row["offer_id"]: row.get("price") or {}
        for row in await client.product_prices(list(links))
        if row.get("offer_id")
    } if links else {}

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

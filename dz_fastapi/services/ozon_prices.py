from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

from sqlalchemy import select

from dz_fastapi.core.config import settings
from dz_fastapi.models.ozon import OzonOfferLink, OzonPriceConfig, OzonRecord
from dz_fastapi.models.partner import CustomerPriceListExportRow
from dz_fastapi.services.notifications import notify_admin_all
from dz_fastapi.services.ozon_seller import Dataset, OzonError
from dz_fastapi.services.ozon_sync import OzonBusy, lock, open_seller, scope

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


# Большой скачок чаще всего ошибка в цене, а не переоценка.
MAX_PRICE_JUMP = Decimal("0.2")


async def publish_saved_prices(session, client, account) -> dict:
    """Отправить «Цену для Ozon» там, где она отличается от цены в Ozon."""
    rows = (await session.execute(select(
        OzonRecord.external_id, OzonRecord.local_price,
    ).where(
        *scope(account, Dataset.PRODUCTS), OzonRecord.local_price.is_not(None),
    ).order_by(OzonRecord.id))).all()
    result = {"total": len(rows), "sent": 0, "unchanged": 0, "held": [], "failed": []}
    for offset in range(0, len(rows), 100):
        batch = dict(rows[offset:offset + 100])
        remote = await current_price_by_offer(client, list(batch))
        items = []
        for offer, price in batch.items():
            price = rubles(price)
            current = rubles(remote.get(offer, {}).get("price"))
            if current is None or remote[offer].get("currency_code") != "RUB":
                result["failed"].append({"offer_id": offer, "error": "нет цены в Ozon"})
            elif current == price:
                result["unchanged"] += 1
            elif abs(price - current) > current * MAX_PRICE_JUMP:
                result["held"].append(
                    {"offer_id": offer, "current": str(current), "new": str(price)}
                )
            else:
                items.append({
                    "offer_id": offer, "currency_code": "RUB", "price": str(price),
                    "auto_action_enabled": "UNKNOWN", "price_strategy_enabled": "UNKNOWN",
                })
        if not items:
            continue
        replies = {row.get("offer_id"): row for row in await client.set_prices(items)}
        for item in items:
            reply = replies.get(item["offer_id"], {})
            if reply.get("updated") is True:
                result["sent"] += 1
                continue
            errors = reply.get("errors") or []
            text = "; ".join(str(e.get("message") or e.get("code")) for e in errors)
            result["failed"].append(
                {"offer_id": item["offer_id"], "error": text or "Ozon не принял цену"}
            )
    return result


async def publish_and_record(session, config) -> dict:
    """Отправить цены и запомнить итог: и по расписанию, и по кнопке."""
    account = config.account_id
    await lock(session, account, Dataset.PRODUCTS)
    async with open_seller(account) as client:
        result = await publish_saved_prices(session, client, account)
    config.last_run_at = datetime.now(timezone.utc)
    config.last_result = result
    return result


async def run_ozon_price_task(app) -> None:
    account = settings.ozon_client_id.strip()
    if not account or not settings.ozon_allow_product_writes:
        return
    async with app.state.session_factory() as session:
        config = await session.get(OzonPriceConfig, account)
        if config is None or not config.enabled:
            return
        try:
            result = await publish_and_record(session, config)
        except (OzonBusy, OzonError, TimeoutError) as exc:
            result = {"error": str(exc)[:300] or "Ozon не ответил вовремя"}
            config.last_run_at = datetime.now(timezone.utc)
            config.last_result = result
        problems = [row["offer_id"] for row in result.get("held", []) + result.get("failed", [])]
        if problems or result.get("error"):
            await notify_admin_all(
                session, title="Ozon: не все цены отправлены",
                message=result.get("error") or (
                    f"Не отправлено: {len(problems)} — {', '.join(problems[:5])}. "
                    "Скачок больше 20% отправляйте вручную из карточки товара."
                ),
                level="warning", link="/ozon", commit=False,
            )
        await session.commit()

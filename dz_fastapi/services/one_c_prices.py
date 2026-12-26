"""Цены из нашего прайса для товаров в наличии уходят в УНФ по кнопке."""

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.inventory import StockByLocation
from dz_fastapi.models.one_c import OneCPriceExport
from dz_fastapi.models.partner import PriceListAutoPartAssociation
from dz_fastapi.services.one_c_enterprise_dispatch import _company
from dz_fastapi.services.one_c_odata_reconcile import resolve_payload_catalogs
from dz_fastapi.services.one_c_odata_write import _missing_cards
from dz_fastapi.services.one_c_outbox import _item_autopart_payload
from dz_fastapi.services.ozon_price_receipt import _own_pricelists

BATCH = 500
# 1С принимает эти цены в вид цен с таким названием
PRICE_KIND = "Оптовая цена"


def serialize_export(export: OneCPriceExport | None) -> dict:
    if export is None:
        return {"status": None}
    return {
        "id": export.id, "status": export.status, "total": export.total,
        "processed": export.processed, "written": export.written, "error": export.error,
        "requested_at": export.requested_at.isoformat(),
    }


async def latest_export(session: AsyncSession) -> OneCPriceExport | None:
    return await session.scalar(
        select(OneCPriceExport).order_by(OneCPriceExport.id.desc()).limit(1)
    )


async def _prices_in_stock(session: AsyncSession) -> dict[int, float]:
    latest = _own_pricelists()
    association = PriceListAutoPartAssociation
    in_stock = (
        select(StockByLocation.autopart_id)
        .group_by(StockByLocation.autopart_id)
        .having(func.sum(StockByLocation.quantity) > 0)
    )
    rows = await session.execute(
        select(association.autopart_id, association.price)
        .join(latest, latest.c.pricelist_id == association.pricelist_id)
        .where(latest.c.rank == 1, association.price > 0,
               association.autopart_id.in_(in_stock))
        .order_by(association.pricelist_id)
    )
    return {autopart_id: float(price) for autopart_id, price in rows}


async def request_export(session: AsyncSession) -> OneCPriceExport:
    current = await latest_export(session)
    if current is not None and current.status == "pending":
        raise ValueError("Выгрузка цен уже идёт")
    prices = await _prices_in_stock(session)
    if not prices:
        raise ValueError("Нет товаров в наличии с ценой из нашего прайса")
    parts = (await session.scalars(
        select(AutoPart).options(selectinload(AutoPart.brand))
        .where(AutoPart.id.in_(prices))
    )).all()
    company = await _company(session)
    lines = []
    for start in range(0, len(parts), BATCH):
        items = [{"autopart": _item_autopart_payload(part)}
                 for part in parts[start:start + BATCH]]
        payload = await resolve_payload_catalogs(session, {"items": items}, company)
        # карточка, о которой 1С ещё не сообщала, имеет наш постоянный идентификатор
        _missing_cards(payload, None)
        for item in payload["items"]:
            product = item["autopart"]
            if product.get("_odata_ref"):
                lines.append({"ref": product["_odata_ref"],
                              "price": prices[product["autopart_id"]]})
    export = OneCPriceExport(lines=lines, total=len(lines), processed=0, written=0,
                             status="pending")
    session.add(export)
    await session.flush()
    return export


async def price_jobs(session: AsyncSession) -> list[dict]:
    export = await latest_export(session)
    if export is None or export.status != "pending":
        return []
    return [{
        "id": export.id, "offset": export.processed, "kind": PRICE_KIND,
        "lines": export.lines[export.processed:export.processed + BATCH],
    }]


async def apply_price_result(session: AsyncSession, result: dict) -> None:
    export = await session.get(OneCPriceExport, result["id"])
    if export is None or export.status != "pending" or result["offset"] != export.processed:
        return
    if result.get("error"):
        export.status, export.error = "error", str(result["error"])[:500]
    else:
        export.processed = min(export.total, export.processed + BATCH)
        export.written += result["written"]
        if export.processed >= export.total:
            export.status = "done"
    await session.flush()

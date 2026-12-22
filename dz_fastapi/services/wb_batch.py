"""Сборка Wildberries: общая сборка маркетплейсов + поставки и стикеры WB."""

from functools import partial

from sqlalchemy import select

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.wb import WbCard, WbOrder, WbSettings
from dz_fastapi.services import marketplace_batch, wb_market


async def _warehouse_id(session) -> int | None:
    return await session.scalar(select(WbSettings.warehouse_id).limit(1))


async def _images(session) -> dict:
    return dict((await session.execute(
        select(WbCard.vendor_code, WbCard.image).where(WbCard.image.is_not(None))
    )).all())


def _product(order: WbOrder, offer_id: str) -> tuple:
    # название берём из номенклатуры; задание — всегда одна штука
    return None, 1


def _supply_key(payload: dict) -> tuple:
    """В одну поставку WB кладёт только задания с одинаковыми признаками."""
    return (
        payload.get("warehouseId"), payload.get("cargoType"), payload.get("crossBorderType"),
        bool((payload.get("options") or {}).get("isB2b")),
    )


async def _open_supply(session, key: str, record: WbOrder) -> str:
    """Незакрытая поставка с подходящими признаками или новая."""
    candidates = (await session.scalars(
        select(WbOrder).where(
            WbOrder.supply_id.is_not(None), WbOrder.supplier_status == "confirm",
        ).order_by(WbOrder.order_id.desc())
    )).all()
    checked = set()
    for other in candidates:
        if other.supply_id in checked or _supply_key(other.payload) != _supply_key(record.payload):
            continue
        checked.add(other.supply_id)
        if not (await wb_market.supply(key, other.supply_id)).get("done"):
            return other.supply_id
    return await wb_market.create_supply(key, f"DragonZap {now_moscow():%d.%m.%Y %H:%M}")


async def _confirm(session, record: WbOrder, codes: dict) -> None:
    """Добавить задание в поставку, передать коды маркировки, взять номер стикера."""
    key = wb_market.load_key(await wb_market.get_settings(session))
    if not record.supply_id:
        supply_id = await _open_supply(session, key, record)
        await wb_market.add_to_supply(key, supply_id, [record.order_id])
        record.supply_id, record.supplier_status = supply_id, "confirm"
        await session.flush()
    marks = [code for values in codes.values() for code in values]
    if marks:
        await wb_market.set_marks(key, record.order_id, marks)
    record.assembled = True
    try:
        for sticker in await wb_market.stickers(key, [record.order_id]):
            record.sticker = f"{sticker.get('partA', '')} {sticker.get('partB', '')}".strip()
    except wb_market.WbError:
        # номер только для листа сборки: стикер напечатаем позже
        pass


async def _without_order(session) -> list[str]:
    rows = (await session.scalars(select(WbOrder.order_id).where(
        WbOrder.supplier_status.in_(("new", "confirm")), WbOrder.customer_order_id.is_(None),
    ))).all()
    return [str(row) for row in rows]


MARKET = marketplace_batch.Market(
    title="WB",
    reason="Сборка WB",
    notes="Заказы Wildberries, собранные одним запуском",
    model=WbOrder,
    status=WbOrder.supplier_status,
    open_statuses=("new", "confirm"),
    handed_over=("complete",),
    error=wb_market.WbError,
    sort_by=lambda: (WbOrder.payload["createdAt"].as_string(),),
    warehouse_id=_warehouse_id,
    images=_images,
    product=_product,
    assembled=lambda order: order.assembled,
    requires_code=lambda order: (
        "sgtin" in (order.payload.get("requiredMeta") or [])
        or bool(order.payload.get("needKiz"))
    ),
    confirm=_confirm,
    without_order=_without_order,
    waits=lambda order: True,
)

batch_list = partial(marketplace_batch.batch_list, market=MARKET)
list_runs = partial(marketplace_batch.list_runs, market=MARKET)
post_accepted = partial(marketplace_batch.post_accepted, market=MARKET)
cancel_order = marketplace_batch.cancel_order


async def retry_confirm(session, order_id: int) -> None:
    await marketplace_batch.retry_confirm(session, MARKET, order_id)


async def batch_scan(session, user_id: int, **what) -> dict:
    return await marketplace_batch.batch_scan(session, MARKET, user_id, **what)


async def print_run(session, user_id: int) -> dict:
    return await marketplace_batch.print_run(session, MARKET, user_id)


async def run_sheet(session, document_id: int) -> dict:
    data = await marketplace_batch.run_sheet(session, MARKET, document_id)
    numbers = [int(row["posting_number"]) for row in data["sheet"]]
    found = {
        str(order_id): (sticker, assembled)
        for order_id, sticker, assembled in (await session.execute(
            select(WbOrder.order_id, WbOrder.sticker, WbOrder.assembled)
            .where(WbOrder.order_id.in_(numbers))
        )).all()
    }
    for row in data["sheet"]:
        row["sticker"] = found.get(row["posting_number"], (None, False))[0]
    return data


async def report_not_found(session, number: int) -> None:
    """Деталь не нашли: отменить задание на WB и убрать из реализации."""
    record = await marketplace_batch._order(session, MARKET, number)
    if record.supplier_status not in ("new", "confirm"):
        raise ValueError("В этом статусе заказ нельзя отменить")
    key = wb_market.load_key(await wb_market.get_settings(session))
    await wb_market.cancel(key, record.order_id)
    record.supplier_status = "cancel"
    if not await cancel_order(session, record):
        record.error = "Реализация уже проведена: оформите возврат вручную"
    await session.commit()

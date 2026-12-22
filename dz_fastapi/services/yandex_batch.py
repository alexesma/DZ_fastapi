"""Сборка заказов Яндекс Маркета: общая сборка + особенности Маркета."""

from functools import partial

from sqlalchemy import select

from dz_fastapi.models.partner import CustomerOrderItem
from dz_fastapi.models.yandex import YandexOffer, YandexOrder, YandexSettings
from dz_fastapi.services import marketplace_batch, yandex_market

OUR_STOCK_MODELS = ("FBS", "EXPRESS", "DBS")


async def _warehouse_id(session) -> int | None:
    return await session.scalar(select(YandexSettings.warehouse_id).limit(1))


async def _images(session) -> dict:
    return dict((await session.execute(
        select(YandexOffer.offer_id, YandexOffer.image).where(YandexOffer.image.is_not(None))
    )).all())


def _product(order: YandexOrder, offer_id: str) -> tuple:
    item = next((
        value for value in order.payload.get("items") or []
        if str(value.get("offerId"))[:128] == offer_id
    ), {})
    return item.get("offerName"), item.get("count")


async def _confirm(session, record: YandexOrder, codes: dict) -> None:
    """Коробка с кодами маркировки и статус «готов к отгрузке»."""
    if record.program_type == "DBS" and not codes:
        return
    key = yandex_market.load_key(await yandex_market.get_settings(session))
    items = record.payload.get("items") or []
    marks = await _marks_by_item(session, record, codes)
    for item in items:
        if marks.get(item["id"]) and len(marks[item["id"]]) != item["count"]:
            raise ValueError("Коды маркированного комплекта передайте в кабинете Маркета")
    await yandex_market.set_boxes(key, record.campaign_id, record.order_id, items, marks)
    if record.program_type != "DBS":
        await yandex_market.set_status(
            key, record.campaign_id, record.order_id, "PROCESSING", "READY_TO_SHIP",
        )
        record.substatus = "READY_TO_SHIP"


async def _marks_by_item(session, record: YandexOrder, codes: dict) -> dict:
    """Коды по товарам Маркета: строк заказа на один товар может быть несколько."""
    if not codes:
        return {}
    rows = (await session.execute(
        select(CustomerOrderItem.id, CustomerOrderItem.source_payload)
        .where(CustomerOrderItem.id.in_(codes))
    )).all()
    marks: dict = {}
    for item_id, payload in rows:
        marks.setdefault(payload["yandex_item_id"], []).extend(codes[item_id])
    return marks


async def _without_order(session) -> list[str]:
    rows = (await session.scalars(select(YandexOrder).where(
        YandexOrder.status == "PROCESSING",
        YandexOrder.customer_order_id.is_(None),
        YandexOrder.program_type.in_(OUR_STOCK_MODELS),
    ))).all()
    return [str(row.order_id) for row in rows if not row.payload.get("fake")]


MARKET = marketplace_batch.Market(
    title="Маркета",
    reason="Сборка Яндекс",
    notes="Заказы Яндекс Маркета, собранные одним запуском",
    model=YandexOrder,
    status=YandexOrder.status,
    open_statuses=("PROCESSING",),
    handed_over=("DELIVERY", "PICKUP", "DELIVERED"),
    error=yandex_market.YandexError,
    sort_by=lambda: (YandexOrder.payload["delivery"]["shipment"]["shipmentDate"].as_string(),),
    warehouse_id=_warehouse_id,
    images=_images,
    product=_product,
    assembled=lambda order: order.substatus == "READY_TO_SHIP",
    requires_code=lambda order: False,
    confirm=_confirm,
    without_order=_without_order,
    waits=lambda order: order.program_type != "DBS",
)

batch_list = partial(marketplace_batch.batch_list, market=MARKET)
list_runs = partial(marketplace_batch.list_runs, market=MARKET)
post_accepted = partial(marketplace_batch.post_accepted, market=MARKET)
cancel_order = marketplace_batch.cancel_order


async def retry_confirm(session, order_id: int) -> None:
    await marketplace_batch.retry_confirm(session, MARKET, order_id)


async def batch_scan(session, user_id: int, **what) -> dict:
    return await marketplace_batch.batch_scan(session, MARKET, user_id, **what)


async def print_run(session, user_id: int, **options) -> dict:
    return await marketplace_batch.print_run(session, MARKET, user_id, **options)


async def run_sheet(session, document_id: int) -> dict:
    return await marketplace_batch.run_sheet(session, MARKET, document_id)


async def confirm_assembled(session, record: YandexOrder) -> None:
    await marketplace_batch.confirm_assembled(session, MARKET, record)


async def report_not_found(session, number: int) -> None:
    """Деталь не нашли: отменить заказ на Маркете и убрать из реализации."""
    record = await marketplace_batch._order(session, MARKET, number)
    if record.status != "PROCESSING":
        raise ValueError("В этом статусе заказ нельзя отменить")
    key = yandex_market.load_key(await yandex_market.get_settings(session))
    await yandex_market.set_status(
        key, record.campaign_id, record.order_id, "CANCELLED", "SHOP_FAILED",
    )
    record.status, record.substatus = "CANCELLED", "SHOP_FAILED"
    if not await cancel_order(session, record):
        record.error = "Реализация уже проведена: оформите возврат вручную"
    await session.commit()

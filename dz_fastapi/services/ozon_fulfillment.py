import logging
from collections import Counter
from decimal import Decimal, InvalidOperation
from hashlib import sha256

from sqlalchemy import delete, func, select, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from dz_fastapi.core.config import settings
from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.inventory import (
    CustomerOrderPickLabel,
    ProductMarkingCode,
    ReserveStatus,
    ReturnDocumentStatus,
    ReturnFromCustomer,
    ReturnItem,
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
    ShipmentMarkingScan,
    ShipmentPackage,
    ShipmentPackageItem,
    StockReserve,
    Warehouse,
)
from dz_fastapi.models.ozon import (
    OzonFulfillment,
    OzonOfferLink,
    OzonPackagePosting,
    OzonRecord,
    OzonReturnLink,
)
from dz_fastapi.models.partner import (
    CUSTOMER_ORDER_ITEM_STATUS,
    CUSTOMER_ORDER_STATUS,
    STOCK_ORDER_STATUS,
    Customer,
    CustomerOrder,
    CustomerOrderItem,
    StockOrder,
    StockOrderItem,
)
from dz_fastapi.services.customer_assembly import (
    create_realization_draft,
    validate_assembly_packing,
)
from dz_fastapi.services.marking_code_parse import fix_russian_layout, parse_marking_code
from dz_fastapi.services.ozon_auto_stock import allocate_stock, stock_donor
from dz_fastapi.services.ozon_kits import kit_components
from dz_fastapi.services.ozon_seller import Dataset

HANDOFF_STATUSES = {"delivering", "delivered"}
# Ozon может подтверждать сборку сам, и отправление приходит сразу «ожидает отгрузки».
AWAITING_STATUSES = ("awaiting_packaging", "awaiting_deliver")

logger = logging.getLogger("dz_fastapi")


def positive_int(value, label) -> int:
    text = str(value)
    if not text.isascii() or not text.isdecimal() or len(text) > 19 or int(text) < 1:
        raise ValueError(f"Ozon не передал корректное значение «{label}»")
    return int(text)


def decimal_amount(value) -> Decimal:
    try:
        result = Decimal(str(value))
    except InvalidOperation:
        raise ValueError("Ozon не передал корректную денежную сумму") from None
    if not result.is_finite() or result < 0:
        raise ValueError("Ozon не передал корректную денежную сумму")
    return result


async def get_record(session, account, dataset, number, *, locked=False):
    stmt = select(OzonRecord).where(
        OzonRecord.account_id == account,
        OzonRecord.dataset == dataset,
        OzonRecord.external_id == number,
    )
    row = await session.scalar(stmt.with_for_update() if locked else stmt)
    if row is None:
        raise ValueError("Сначала загрузите запись из Ozon")
    return row


async def import_posting(
    session: AsyncSession,
    record: OzonRecord,
    customer_id: int,
    warehouse_id: int,
) -> OzonFulfillment:
    link = await session.scalar(
        select(OzonFulfillment).where(
            OzonFulfillment.record_id == record.id,
        )
    )
    if link:
        order = await session.get(CustomerOrder, link.order_id)
        if (
            order.deleted_at
            or customer_id != order.customer_id
            or warehouse_id != link.warehouse_id
        ):
            raise ValueError("Отправление уже связано с заказом, покупателем и складом")
        return link
    if await session.scalar(
        select(OzonPackagePosting.id).where(
            OzonPackagePosting.account_id == record.account_id,
            OzonPackagePosting.posting_number == record.external_id,
        )
    ):
        raise ValueError("Эта коробка уже входит в складской заказ Ozon")
    parent = record.payload.get("parent_posting_number")
    if parent and await session.scalar(
        select(OzonFulfillment.id)
        .join(
            OzonRecord,
            OzonRecord.id == OzonFulfillment.record_id,
        )
        .where(
            OzonRecord.account_id == record.account_id,
            OzonRecord.dataset == Dataset.FBS,
            OzonRecord.external_id == parent,
            OzonFulfillment.split_numbers["warehouse_id"].as_string().is_not(None),
        )
    ):
        raise ValueError("Эта коробка относится к разделённому отправлению DragonZap")
    if record.status not in AWAITING_STATUSES:
        raise ValueError("Импортируйте FBS-отправление, которое ожидает сборки или отгрузки")
    if await session.get(Customer, customer_id) is None:
        raise ValueError("Выберите контрагента для заказов Ozon")
    warehouse = await session.get(Warehouse, warehouse_id)
    if warehouse is None or not warehouse.is_active:
        raise ValueError("Выберите действующий склад DragonZap")
    products = record.payload.get("products") or []
    if not products:
        raise ValueError("В отправлении Ozon нет товаров")
    mappings = {
        mapping.offer_id: mapping
        for mapping in (
            await session.scalars(
                select(OzonOfferLink).where(
                    OzonOfferLink.account_id == record.account_id,
                    OzonOfferLink.offer_id.in_([product.get("offer_id") for product in products]),
                )
            )
        ).all()
    }
    order = CustomerOrder(
        customer_id=customer_id,
        external_source="ozon",
        import_origin="ozon_fbs",
        external_order_id=sha256(f"{record.account_id}:{record.external_id}".encode()).hexdigest(),
        order_number=record.external_id,
        processing_owner="LOCAL",
        status=CUSTOMER_ORDER_STATUS.PROCESSED,
    )
    stock_order = StockOrder(
        customer_id=customer_id,
        status=STOCK_ORDER_STATUS.NEW,
        packing_required=True,
    )
    for product in products:
        offer = product.get("offer_id")
        mapping = mappings.get(offer)
        if mapping is None:
            raise ValueError(
                f"Сопоставьте артикул Ozon «{offer or 'без артикула'}» с номенклатурой"
            )
        sku = positive_int(product.get("sku"), "SKU")
        qty = positive_int(product.get("quantity"), "Количество")
        price = decimal_amount(product.get("price"))
        if product.get("currency_code") != "RUB" or qty > 2**31 - 1 or price >= 10**8:
            raise ValueError("Заказ содержит неподдерживаемую валюту, цену или количество")
        parts = [(mapping.autopart_id, 1)]
        kit = await kit_components(session, mapping.autopart_id)
        if kit:
            parts = kit
        units = sum(per_kit for _, per_kit in parts)
        for position, (part_id, per_kit) in enumerate(parts):
            line_qty = qty * per_kit
            if line_qty > 2**31 - 1:
                raise ValueError("Заказ содержит неподдерживаемое количество")
            # Ozon получил остаток с кроссами — их и отгружаем. Деталь комплекта
            # берётся одним артикулом: на этом держится подсчёт коробок.
            if kit:
                donor_id, free = await stock_donor(session, part_id, warehouse.id)
                if free is None or free + settings.ozon_stock_buffer < line_qty:
                    donor_id = part_id
                allocation = [(donor_id, line_qty)]
            else:
                allocation = await allocate_stock(session, part_id, line_qty, warehouse.id)
            for donor_id, ship_qty in allocation:
                part, shipped = [
                    await session.scalar(
                        select(AutoPart)
                        .options(selectinload(AutoPart.brand))
                        .where(AutoPart.id == wanted)
                    )
                    for wanted in (part_id, donor_id)
                ]
                payload = {"ozon_sku": str(sku), "offer_id": offer, "vat": str(mapping.vat_rate)}
                if kit:
                    # Комплект раскрыт в детали: цена комплекта делится поровну на штуки.
                    payload.update(kit_offer=True, kit_per_unit=per_kit, kit_primary=position == 0)
                item = CustomerOrderItem(
                    order=order,
                    row_index=len(order.items) + 1,
                    external_order_item_id=str(len(order.items) + 1),
                    external_offer_id=offer[:128],
                    autopart_id=shipped.id,
                    oem=part.oem_number,
                    brand=part.brand.name,
                    name=part.name,
                    actual_oem=shipped.oem_number,
                    actual_brand=shipped.brand.name,
                    actual_name=shipped.name,
                    requested_qty=ship_qty,
                    ship_qty=ship_qty,
                    reject_qty=0,
                    requested_price=(price / units).quantize(Decimal("0.01")) if kit else price,
                    status=CUSTOMER_ORDER_ITEM_STATUS.OWN_STOCK,
                    source_payload=payload,
                )
                stock_order.items.append(
                    StockOrderItem(
                        customer_order_item=item,
                        autopart_id=shipped.id,
                        quantity=ship_qty,
                    )
                )
    session.add_all([order, stock_order])
    await session.flush()
    link = OzonFulfillment(record_id=record.id, order_id=order.id, warehouse_id=warehouse.id)
    session.add(link)
    await session.flush()
    await _cover_order(session, stock_order.items, warehouse.id)
    return link


async def _cover_order(session, items, warehouse_id: int) -> None:
    """Приход по прайсу не должен срывать загрузку заказа."""
    from dz_fastapi.services.ozon_price_receipt import cover_from_pricelist

    try:
        async with session.begin_nested():
            for item in items:
                await cover_from_pricelist(session, item, warehouse_id)
    except (ValueError, LookupError, SQLAlchemyError):
        logger.exception("Ozon: receipt from the pricelist failed")


async def get_fulfillment(session, record):
    link = await session.scalar(
        select(OzonFulfillment)
        .where(
            OzonFulfillment.record_id == record.id,
        )
        .with_for_update()
    )
    if link is None:
        raise ValueError("Сначала создайте складской заказ по отправлению")
    return link


async def make_draft(session, record, link):
    if link.shipment_id:
        return link.shipment_id
    if record.status not in AWAITING_STATUSES:
        raise ValueError("Отправление уже не ожидает сборки или отгрузки")
    items = (
        await session.scalars(
            select(CustomerOrderItem).where(CustomerOrderItem.order_id == link.order_id)
        )
    ).all()
    draft = await create_realization_draft(
        session,
        [link.order_id],
        warehouse_id=link.warehouse_id,
        vat_by_item={
            item.id: Decimal(item.source_payload["vat"])
            for item in items
            if "vat" in item.source_payload
        },
    )
    quantities = (
        await session.execute(
            select(
                ShipmentDocumentItem.customer_order_item_id,
                func.sum(ShipmentDocumentItem.quantity),
            )
            .where(ShipmentDocumentItem.document_id == draft.id)
            .group_by(ShipmentDocumentItem.customer_order_item_id)
        )
    ).all()
    expected = {item.id: item.requested_qty for item in items}
    if dict(quantities) != expected:
        raise ValueError("Соберите все позиции отправления на выбранном складе")
    stock_order = await session.scalar(
        select(StockOrder)
        .join(StockOrderItem, StockOrderItem.stock_order_id == StockOrder.id)
        .join(CustomerOrderItem, CustomerOrderItem.id == StockOrderItem.customer_order_item_id)
        .where(CustomerOrderItem.order_id == link.order_id)
        .limit(1)
    )
    if stock_order is not None:
        stock_order.shipment_document_id = draft.id
    link.shipment_id = draft.id
    return draft.id


def products_counter(products) -> Counter:
    counter = Counter()
    for product in products:
        counter[positive_int(product.get("sku"), "SKU")] += positive_int(
            product.get("quantity"),
            "Количество",
        )
    return counter


async def packing_snapshot(session, shipment, link):
    await validate_assembly_packing(session, shipment)
    rows = (
        await session.execute(
            select(ShipmentDocumentItem, CustomerOrderItem, AutoPart)
            .join(
                CustomerOrderItem,
                CustomerOrderItem.id == ShipmentDocumentItem.customer_order_item_id,
            )
            .join(AutoPart, AutoPart.id == ShipmentDocumentItem.autopart_id)
            .where(ShipmentDocumentItem.document_id == shipment.id)
        )
    ).all()
    packages = (
        await session.scalars(
            select(ShipmentPackage)
            .where(ShipmentPackage.document_id == shipment.id)
            .order_by(ShipmentPackage.number)
            .options(selectinload(ShipmentPackage.items))
        )
    ).all()
    # Общая реализация запуска держит несколько отправлений: берём только своё.
    foreign = {line.id for line, item, _ in rows if item.order_id != link.order_id}
    if foreign and shipment.customer_order_id is not None:
        raise ValueError("В накладной есть строка другого заказа или товара")
    rows = [row for row in rows if row[0].id not in foreign]
    packages = [
        package for package in packages
        if not package.items or any(row.shipment_item_id not in foreign for row in package.items)
    ]
    by_id = {}
    marked = False
    for line, item, part in rows:
        if item.autopart_id != line.autopart_id:
            raise ValueError("В накладной есть строка другого заказа или товара")
        by_id[line.id] = (
            positive_int(item.source_payload.get("ozon_sku"), "SKU"),
            item.source_payload,
        )
        marked |= bool(part.honest_sign_category or part.honest_sign_categories)
    scans = (
        await session.execute(
            select(
                ShipmentMarkingScan.shipment_document_item_id,
                ShipmentMarkingScan.marking_code_id,
            )
            .where(ShipmentMarkingScan.shipment_document_id == shipment.id)
            .order_by(ShipmentMarkingScan.marking_code_id)
        )
    ).all()
    result = []
    total = Counter()
    for package in packages:
        contents = Counter()
        for row in package.items:
            if row.shipment_item_id not in by_id:
                raise ValueError("В коробке есть строка без соответствия Ozon")
            sku, payload = by_id[row.shipment_item_id]
            if payload.get("kit_offer"):
                # Комплект в Ozon — одна позиция: считаем по первой детали состава.
                if payload.get("kit_primary"):
                    contents[sku] += row.quantity // int(payload.get("kit_per_unit") or 1)
            else:
                contents[sku] += row.quantity
        if not contents:
            raise ValueError("Уберите пустые коробки")
        total.update(contents)
        result.append(
            {
                "products": [
                    {"product_id": sku, "quantity": qty} for sku, qty in sorted(contents.items())
                ]
            }
        )
    snapshot = {
        "packages": result,
        "scans": [list(scan) for scan in scans],
        "lines": sorted(
            [
                [
                    line.id,
                    line.quantity,
                    str(line.price),
                    str(line.vat_rate),
                    line.storage_location_id,
                ]
                for line, _, _ in rows
            ]
        ),
    }
    if len(packages) > 1:
        snapshot["box_ids"] = [package.id for package in packages]
        snapshot["box_lines"] = [
            sorted([[row.shipment_item_id, row.quantity] for row in package.items])
            for package in packages
        ]
    return snapshot, total, marked or bool(scans)


async def get_shipment(session, link):
    shipment = await session.scalar(
        select(ShipmentDocument)
        .where(
            ShipmentDocument.id == link.shipment_id,
        )
        .with_for_update(of=ShipmentDocument)
    )
    if shipment is None or shipment.status != ShipmentDocumentStatus.DRAFT:
        raise ValueError("Нужен черновик реализации Ozon")
    if shipment.warehouse_id != link.warehouse_id:
        raise ValueError("Склад реализации отличается от склада заказа")
    return shipment


async def create_return(session, record, user_id, *, warehouse_id=None):
    existing = await session.scalar(
        select(OzonReturnLink).where(
            OzonReturnLink.record_id == record.id,
        )
    )
    if existing is not None:
        return existing.return_id
    posting = record.payload.get("posting_number")
    if not posting or str(record.payload.get("schema", "")).lower() != "fbs":
        raise ValueError("Нужен возврат FBS с номером исходного отправления")
    package_posting = await session.scalar(
        select(OzonPackagePosting).where(
            OzonPackagePosting.account_id == record.account_id,
            OzonPackagePosting.posting_number == posting,
        )
    )
    if package_posting is None:
        original = await get_record(session, record.account_id, Dataset.FBS, posting)
        fulfillment = await get_fulfillment(session, original)
        if (fulfillment.package_snapshot or {}).get("box_ids"):
            raise ValueError("Для возврата укажите номер отправления конкретной коробки")
    else:
        fulfillment = await session.scalar(
            select(OzonFulfillment)
            .where(
                OzonFulfillment.id == package_posting.fulfillment_id,
            )
            .with_for_update()
        )
    if warehouse_id is not None and fulfillment.warehouse_id != warehouse_id:
        raise ValueError("Исходная отгрузка относится к другому складу DragonZap")
    shipment = await session.scalar(
        select(ShipmentDocument)
        .where(
            ShipmentDocument.id == fulfillment.shipment_id,
        )
        .with_for_update(of=ShipmentDocument)
    )
    if shipment is None or shipment.status != ShipmentDocumentStatus.POSTED:
        raise ValueError("Сначала найдите и проведите исходную реализацию")
    product = record.payload.get("product") or {}
    sku = positive_int(product.get("sku"), "SKU возврата")
    remaining = positive_int(product.get("quantity"), "Количество возврата")
    lines = (
        await session.execute(
            select(ShipmentDocumentItem, CustomerOrderItem)
            .join(
                CustomerOrderItem,
                CustomerOrderItem.id == ShipmentDocumentItem.customer_order_item_id,
            )
            .where(
                ShipmentDocumentItem.document_id == shipment.id,
                CustomerOrderItem.order_id == fulfillment.order_id,
            )
            .order_by(ShipmentDocumentItem.id)
        )
    ).all()
    box_quantities = {}
    if package_posting:
        box_quantities = dict(
            (
                await session.execute(
                    select(
                        ShipmentPackageItem.shipment_item_id,
                        ShipmentPackageItem.quantity,
                    ).where(ShipmentPackageItem.package_id == package_posting.package_id)
                )
            ).all()
        )
    document = ReturnFromCustomer(
        doc_number=f"OZON-R-{record.external_id}"[:100],
        customer_id=shipment.customer_id,
        shipment_document_id=shipment.id,
        warehouse_id=shipment.warehouse_id,
        external_document_number=record.external_id[:120],
        source_kind="ozon_fbs",
        created_by_user_id=user_id,
        reason=str(record.payload.get("return_reason_name") or "")[:255],
    )
    session.add(document)
    await session.flush()
    kit_lines = [
        (line, order_item)
        for line, order_item in lines
        if order_item.source_payload.get("ozon_sku") == str(sku)
        and order_item.source_payload.get("kit_offer")
    ]
    for line, order_item in kit_lines:
        # Возврат комплекта возвращает каждую деталь состава: комплектов × штук в комплекте.
        need = remaining * int(order_item.source_payload.get("kit_per_unit") or 1)
        used = await session.scalar(
            select(func.coalesce(func.sum(ReturnItem.quantity), 0))
            .join(ReturnFromCustomer, ReturnFromCustomer.id == ReturnItem.return_from_customer_id)
            .where(
                ReturnItem.shipment_item_id == line.id,
                ReturnFromCustomer.status != ReturnDocumentStatus.REJECTED,
            )
        )
        if line.quantity - used < need:
            raise ValueError("Количество возврата превышает доступное по исходной реализации")
        session.add(
            ReturnItem(
                return_from_customer_id=document.id,
                shipment_item_id=line.id,
                customer_order_item_id=order_item.id,
                autopart_id=line.autopart_id,
                quantity=need,
                price=line.price,
                vat_rate=line.vat_rate,
                oem_number=line.customer_oem,
                brand_name=line.customer_brand,
                autopart_name=line.customer_name,
            )
        )
    if kit_lines:
        remaining = 0
    for line, order_item in lines:
        if order_item.source_payload.get("kit_offer"):
            continue
        if remaining == 0:
            break
        if order_item.source_payload.get("ozon_sku") != str(sku):
            continue
        consumed = await session.scalar(
            select(func.coalesce(func.sum(ReturnItem.quantity), 0))
            .join(ReturnFromCustomer, ReturnFromCustomer.id == ReturnItem.return_from_customer_id)
            .where(
                ReturnItem.shipment_item_id == line.id,
                ReturnFromCustomer.status != ReturnDocumentStatus.REJECTED,
            )
        )
        qty = min(remaining, max(0, line.quantity - consumed))
        if package_posting:
            returned_from_box = await session.scalar(
                select(func.coalesce(func.sum(ReturnItem.quantity), 0))
                .join(
                    ReturnFromCustomer, ReturnFromCustomer.id == ReturnItem.return_from_customer_id
                )
                .join(OzonReturnLink, OzonReturnLink.return_id == ReturnFromCustomer.id)
                .where(
                    ReturnItem.shipment_item_id == line.id,
                    ReturnFromCustomer.status != ReturnDocumentStatus.REJECTED,
                    OzonReturnLink.package_posting_id == package_posting.id,
                )
            )
            qty = min(qty, max(0, box_quantities.get(line.id, 0) - returned_from_box))
        if not qty:
            continue
        session.add(
            ReturnItem(
                return_from_customer_id=document.id,
                shipment_item_id=line.id,
                customer_order_item_id=order_item.id,
                autopart_id=line.autopart_id,
                quantity=qty,
                price=line.price,
                vat_rate=line.vat_rate,
                oem_number=line.customer_oem,
                brand_name=line.customer_brand,
                autopart_name=line.customer_name,
            )
        )
        remaining -= qty
        if not remaining:
            break
    if remaining:
        raise ValueError("Количество возврата превышает доступное по исходной реализации")
    session.add(
        OzonReturnLink(
            record_id=record.id,
            return_id=document.id,
            package_posting_id=package_posting.id if package_posting else None,
        )
    )
    return document.id


async def assert_ozon_post_allowed(session, document):
    order_ids = (
        select(CustomerOrderItem.order_id)
        .join(
            ShipmentDocumentItem,
            ShipmentDocumentItem.customer_order_item_id == CustomerOrderItem.id,
        )
        .where(ShipmentDocumentItem.document_id == document.id)
    )
    fulfillments = (
        await session.scalars(
            select(OzonFulfillment).where(
                (OzonFulfillment.order_id == document.customer_order_id)
                | OzonFulfillment.order_id.in_(order_ids)
                | (OzonFulfillment.shipment_id == document.id)
            )
        )
    ).all()
    if any(
        link.shipment_id != document.id or link.assembly_state != "handoff" for link in fulfillments
    ):
        raise ValueError("Подтвердите передачу этого отправления в разделе Ozon Seller")
    return bool(fulfillments)


def remote_marks(remote):
    marks = Counter()
    for product in (remote.get("product_exemplars") or {}).get("products") or []:
        sku = positive_int(product.get("product_id") or product.get("sku"), "SKU маркировки")
        for unit in product.get("exemplars") or []:
            code = unit.get("mandatory_mark") or next(
                (
                    mark.get("mark")
                    for mark in unit.get("marks") or []
                    if mark.get("mark_type") == "mandatory_mark"
                ),
                None,
            )
            if code:
                parsed = parse_marking_code(code)
                if parsed is None:
                    raise ValueError("Ozon вернул код маркировки неизвестного формата")
                marks[sku, parsed.ki] += 1
    return marks


async def validate_ozon_marking(session, shipment, remote):
    local = Counter()
    scans = (
        await session.execute(
            select(ShipmentMarkingScan.code, CustomerOrderItem.source_payload)
            .join(
                ShipmentDocumentItem,
                ShipmentDocumentItem.id == ShipmentMarkingScan.shipment_document_item_id,
            )
            .join(
                CustomerOrderItem,
                CustomerOrderItem.id == ShipmentDocumentItem.customer_order_item_id,
            )
            .where(ShipmentMarkingScan.shipment_document_id == shipment.id)
        )
    ).all()
    for code, payload in scans:
        local[int(payload["ozon_sku"]), code] += 1
    external = remote_marks(remote)
    if local != external:
        raise ValueError("Коды маркировки в Ozon и в сканах реализации не совпадают")
    rows = (
        await session.execute(
            select(
                ShipmentDocumentItem.quantity,
                CustomerOrderItem.source_payload,
                AutoPart,
            )
            .join(
                CustomerOrderItem,
                CustomerOrderItem.id == ShipmentDocumentItem.customer_order_item_id,
            )
            .join(AutoPart, AutoPart.id == ShipmentDocumentItem.autopart_id)
            .where(ShipmentDocumentItem.document_id == shipment.id)
        )
    ).all()
    expected = Counter()
    for qty, payload, part in rows:
        if part.honest_sign_category or part.honest_sign_categories:
            expected[int(payload["ozon_sku"])] += qty
    for sku, qty in expected.items():
        if sum(count for (mark_sku, _), count in local.items() if mark_sku == sku) != qty:
            raise ValueError("Отсканируйте все маркированные единицы по отправлению Ozon")


async def shares_shipment(session, link) -> bool:
    return bool(await session.scalar(
        select(OzonFulfillment.id).where(
            OzonFulfillment.shipment_id == link.shipment_id,
            OzonFulfillment.id != link.id,
        ).limit(1)
    ))


async def shipment_waits_for_others(session, link) -> bool:
    """Общая реализация проводится, когда приняты все её отправления."""
    return bool(await session.scalar(
        select(OzonFulfillment.id).where(
            OzonFulfillment.shipment_id == link.shipment_id,
            OzonFulfillment.id != link.id,
            OzonFulfillment.assembly_state.notin_(["handoff", "cancelled"]),
        ).limit(1)
    ))


async def leave_shared_shipment(session, link) -> None:
    """Убрать отменённое отправление из общей реализации."""
    shipment = await get_shipment(session, link)
    lines = select(ShipmentDocumentItem.id).join(
        CustomerOrderItem,
        CustomerOrderItem.id == ShipmentDocumentItem.customer_order_item_id,
    ).where(
        ShipmentDocumentItem.document_id == shipment.id,
        CustomerOrderItem.order_id == link.order_id,
    )
    line_ids = list((await session.scalars(lines)).all())
    box_ids = list((await session.scalars(
        select(ShipmentPackageItem.package_id)
        .where(ShipmentPackageItem.shipment_item_id.in_(line_ids))
    )).all())
    await session.execute(
        delete(ShipmentPackageItem).where(ShipmentPackageItem.shipment_item_id.in_(line_ids))
    )
    await session.execute(delete(ShipmentPackage).where(ShipmentPackage.id.in_(box_ids)))
    await session.execute(
        delete(ShipmentDocumentItem).where(ShipmentDocumentItem.id.in_(line_ids))
    )
    await session.execute(
        update(StockOrder)
        .where(StockOrder.id.in_(
            select(StockOrderItem.stock_order_id)
            .join(CustomerOrderItem,
                  CustomerOrderItem.id == StockOrderItem.customer_order_item_id)
            .where(CustomerOrderItem.order_id == link.order_id)
        ))
        .values(shipment_document_id=None)
    )
    link.shipment_id = None
    await session.flush()
    session.expire(shipment)


async def cancel_fulfillment(session, link):
    shared_id = None
    if link.shipment_id and await shares_shipment(session, link):
        shared_id = link.shipment_id
        await leave_shared_shipment(session, link)
    elif link.shipment_id:
        shipment = await get_shipment(session, link)
        shipment.status = ShipmentDocumentStatus.CANCELLED
        await session.execute(
            delete(ShipmentMarkingScan).where(
                ShipmentMarkingScan.shipment_document_id == shipment.id,
            )
        )

    order = await session.scalar(
        select(CustomerOrder)
        .where(
            CustomerOrder.id == link.order_id,
        )
        .with_for_update()
    )
    stock_items = (
        await session.execute(
            select(StockOrderItem.id, StockOrderItem.stock_order_id)
            .join(CustomerOrderItem, CustomerOrderItem.id == StockOrderItem.customer_order_item_id)
            .where(CustomerOrderItem.order_id == order.id)
        )
    ).all()
    labels = (
        await session.scalars(
            select(CustomerOrderPickLabel)
            .where(
                CustomerOrderPickLabel.stock_order_item_id.in_([item.id for item in stock_items]),
                CustomerOrderPickLabel.cancelled_at.is_(None),
            )
            .with_for_update()
        )
    ).all()
    now = now_moscow()
    for label in labels:
        label.cancelled_at = now
        reserve = await session.get(StockReserve, label.reserve_id) if label.reserve_id else None
        if reserve is not None and reserve.status == ReserveStatus.ACTIVE:
            reserve.status = ReserveStatus.RELEASED
            reserve.released_at = now
    for stock_order_id in {item.stock_order_id for item in stock_items}:
        stock_order = await session.get(StockOrder, stock_order_id)
        stock_order.status = STOCK_ORDER_STATUS.ERROR
    order.deleted_at = now
    link.assembly_state = "cancelled"
    if shared_id:
        await post_if_all_accepted(session, shared_id)


async def post_if_all_accepted(session, shipment_id: int) -> None:
    """Отменили последнее ожидавшее отправление — остальные можно проводить."""
    states = list((await session.scalars(
        select(OzonFulfillment.assembly_state)
        .where(OzonFulfillment.shipment_id == shipment_id)
    )).all())
    if not states or set(states) != {"handoff"}:
        return
    from dz_fastapi.services.inventory_stock import post_shipment_document

    try:
        async with session.begin_nested():
            await post_shipment_document(session, shipment_id)
    except ValueError:
        logger.exception("Общая реализация Ozon %s не проведена", shipment_id)


def full_mark(value):
    text = str(value or "").strip()
    if text.startswith(("]d2", "]C1", "]Q3")):
        text = text[3:]
    text, _ = fix_russian_layout(text)
    parsed = parse_marking_code(text)
    if parsed is None or not parsed.has_crypto_tail or not text.isascii():
        raise ValueError("Повторно отсканируйте полный Data Matrix с криптохвостом")
    return text, parsed.ki


async def marking_payload(session, shipment, quantities, info, required):
    rows = (
        await session.execute(
            select(ProductMarkingCode, CustomerOrderItem.source_payload)
            .join(ShipmentMarkingScan, ShipmentMarkingScan.marking_code_id == ProductMarkingCode.id)
            .join(
                ShipmentDocumentItem,
                ShipmentDocumentItem.id == ShipmentMarkingScan.shipment_document_item_id,
            )
            .join(
                CustomerOrderItem,
                CustomerOrderItem.id == ShipmentDocumentItem.customer_order_item_id,
            )
            .where(ShipmentMarkingScan.shipment_document_id == shipment.id)
            .order_by(ProductMarkingCode.id)
        )
    ).all()
    codes = {}
    for mark, payload in rows:
        code, ki = full_mark((mark.raw_payload or {}).get("full_code"))
        if ki != mark.code:
            raise ValueError("Полный Data Matrix не соответствует скану в реализации")
        sku = int(payload["ozon_sku"])
        codes.setdefault(sku, []).append(code)
    sku_required = {positive_int(value, "SKU маркировки") for value in required}
    products = []
    for product in info.get("products") or []:
        sku = positive_int(product.get("product_id"), "SKU маркировки")
        if product.get("is_mandatory_mark_needed"):
            sku_required.add(sku)
        if sku not in sku_required and sku not in codes:
            continue
        if not product.get("is_mandatory_mark_needed") and not product.get(
            "is_mandatory_mark_possible"
        ):
            raise ValueError("Ozon не разрешает передать маркировку для одного из товаров")
        if any(
            product.get(key)
            for key in (
                "has_imei",
                "is_gtd_needed",
                "is_jw_uin_needed",
                "is_rnpt_needed",
                "is_weight_needed",
            )
        ):
            raise ValueError("Оформите дополнительные реквизиты экземпляров в кабинете Ozon")
        exemplars = product.get("exemplars") or []
        scans = codes.get(sku, [])
        if (
            sku not in quantities
            or len(exemplars) != quantities[sku]
            or len(scans) != len(exemplars)
        ):
            raise ValueError("Количество сканов должно совпадать с количеством экземпляров Ozon")
        units = []
        for exemplar, code in zip(exemplars, scans, strict=True):
            if exemplar.get("marks") or exemplar.get("gtd") or exemplar.get("rnpt"):
                raise ValueError("В Ozon уже заполнены экземпляры. Проверьте данные в кабинете")
            units.append(
                {
                    "exemplar_id": positive_int(exemplar.get("exemplar_id"), "Экземпляр"),
                    "marks": [{"mark": code, "mark_type": "mandatory_mark"}],
                }
            )
        products.append({"product_id": sku, "exemplars": units})
    if (
        not products
        or {product["product_id"] for product in products} != sku_required | codes.keys()
    ):
        raise ValueError("Ozon не вернул все экземпляры для маркировки")
    return products

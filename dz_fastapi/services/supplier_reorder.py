"""Manager-approved replacement of an explicitly refused supplier quantity."""

from sqlalchemy import func, or_, select

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.inventory import (
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentStatus,
)
from dz_fastapi.models.partner import (
    CUSTOMER_ORDER_ITEM_STATUS,
    CUSTOMER_ORDER_STATUS,
    SUPPLIER_ORDER_STATUS,
    CustomerOrder,
    CustomerOrderItem,
    PriceList,
    PriceListAutoPartAssociation,
    Provider,
    ProviderPriceListConfig,
    SupplierOrder,
    SupplierOrderItem,
    SupplierReceiptItem,
)
from dz_fastapi.services.credit_control import assert_customer_credit_available
from dz_fastapi.services.customer_orders import _link_customer_item_to_supplier


async def _offers(session, source, part_id, qty):
    latest = (
        select(
            PriceList.id.label("id"),
            func.row_number()
            .over(
                partition_by=(PriceList.provider_id, PriceList.provider_config_id),
                order_by=(PriceList.date.desc().nullslast(), PriceList.id.desc()),
            )
            .label("rank"),
        )
        .where(PriceList.is_active.is_(True))
        .subquery()
    )
    line = PriceListAutoPartAssociation
    stmt = (
        select(
            PriceList.id,
            PriceList.date,
            PriceList.provider_id,
            Provider.name,
            PriceList.provider_config_id,
            line.quantity,
            line.price,
            line.multiplicity,
        )
        .select_from(PriceList)
        .join(latest, latest.c.id == PriceList.id)
        .join(line, line.pricelist_id == PriceList.id)
        .join(Provider, Provider.id == PriceList.provider_id)
        .outerjoin(
            ProviderPriceListConfig, ProviderPriceListConfig.id == PriceList.provider_config_id
        )
        .where(
            latest.c.rank == 1,
            line.autopart_id == part_id,
            PriceList.provider_id != source,
            line.quantity >= qty,
            line.price > 0,
            Provider.is_own_price.is_not(True),
            Provider.is_virtual.is_not(True),
            Provider.autopurchase_blocked.is_(False),
            or_(
                PriceList.provider_config_id.is_(None),
                (
                    ProviderPriceListConfig.is_active.is_(True)
                    & (ProviderPriceListConfig.provider_id == PriceList.provider_id)
                ),
            ),
        )
        .order_by(line.price, PriceList.id)
    )
    return [
        dict(
            pricelist_id=r.id,
            date=r.date,
            provider_id=r.provider_id,
            provider_name=r.name,
            config_id=r.provider_config_id,
            available=r.quantity,
            price=r.price,
        )
        for r in await session.execute(stmt)
        if qty % max(1, r.multiplicity or 1) == 0
    ]


async def supplier_reorder(session, line_id, *, approval=None, user_id=None):
    stmt = (
        select(SupplierOrderItem, SupplierOrder, CustomerOrderItem, CustomerOrder)
        .select_from(SupplierOrderItem)
        .join(SupplierOrder, SupplierOrder.id == SupplierOrderItem.supplier_order_id)
        .join(
            CustomerOrderItem, CustomerOrderItem.id == SupplierOrderItem.customer_order_item_id
        )
        .join(CustomerOrder, CustomerOrder.id == CustomerOrderItem.order_id)
        .where(SupplierOrderItem.id == line_id)
    )
    if approval:
        stmt = stmt.with_for_update(of=[SupplierOrderItem, CustomerOrderItem, CustomerOrder])
    data = (await session.execute(stmt.execution_options(populate_existing=True))).first()
    if not data:
        raise ValueError("Не найдена связанная позиция клиента")
    line, supplier, item, order = data
    history = (item.source_payload or {}).get("approved_reorders", {})
    if str(line_id) in history:
        raise ValueError("Перезаказ уже согласован")
    if (order.deleted_at or order.status == CUSTOMER_ORDER_STATUS.SENT
            or order.reply_state in ("sending", "sent", "failed")):
        raise ValueError("Заказ удалён или требуется проверить отправку ответа клиенту")
    if (
        supplier.status != SUPPLIER_ORDER_STATUS.SENT
        or line.confirmed_quantity is None
        or line.response_status_raw == "автоотказ по документу"
        or item.status != CUSTOMER_ORDER_ITEM_STATUS.SUPPLIER
        or item.supplier_id != supplier.provider_id
        or not item.autopart_id
        or line.autopart_id != item.autopart_id
    ):
        raise ValueError("Проверьте отказ, поставщика и связь с товаром клиента")
    covered = max(0, line.confirmed_quantity, line.received_quantity or 0)
    qty = line.quantity - covered
    if qty <= 0 or item.ship_qty != line.quantity or item.requested_qty < line.quantity:
        raise ValueError("Нет отказанного количества или количество заказа изменилось")
    linked = await session.scalar(
        select(func.sum(SupplierReceiptItem.received_quantity)).where(
            SupplierReceiptItem.supplier_order_item_id == line.id,
        )
    )
    shipped = await session.scalar(
        select(func.sum(ShipmentDocumentItem.quantity))
        .join(ShipmentDocument)
        .where(
            ShipmentDocumentItem.customer_order_item_id == item.id,
            ShipmentDocument.status != ShipmentDocumentStatus.CANCELLED,
        )
    )
    if max(linked or 0, shipped or 0) > covered:
        raise ValueError("Отказанное количество уже есть в поступлении или реализации")
    offers = await _offers(session, supplier.provider_id, item.autopart_id, qty)
    if not approval:
        return dict(
            quantity=qty,
            original_price=line.price,
            sale_price=item.requested_price,
            customer_order_id=order.id,
            offers=offers,
        )
    offer = next((r for r in offers if r["pricelist_id"] == approval.pricelist_id), None)
    if (
        not offer
        or offer["price"] != approval.price
        or qty != approval.quantity
        or item.requested_price != approval.sale_price
        or not user_id
    ):
        raise ValueError("Предложение или заказ изменились. Откройте согласование заново")
    await assert_customer_credit_available(session, customer_id=order.customer_id)
    replacement = SupplierOrder(
        provider_id=offer["provider_id"],
        provider_config_id=offer["config_id"],
        created_by_user_id=user_id,
        status=SUPPLIER_ORDER_STATUS.NEW,
    )
    session.add(replacement)
    await session.flush()
    target = item
    if covered:
        item.requested_qty -= qty
        item.ship_qty -= qty
        target = CustomerOrderItem(
            order_id=order.id,
            row_index=item.row_index,
            oem=item.oem,
            brand=item.brand,
            name=item.name,
            requested_price=item.requested_price,
            requested_qty=qty,
            actual_oem=item.actual_oem,
            actual_brand=item.actual_brand,
            actual_name=item.actual_name,
            match_type=item.match_type,
            source_payload={"split_from": item.id},
        )
        session.add(target)
        await session.flush()
    new_line = SupplierOrderItem(
        supplier_order_id=replacement.id,
        customer_order_item_id=target.id,
        autopart_id=item.autopart_id,
        oem_number=line.oem_number or item.actual_oem or item.oem,
        brand_name=line.brand_name or item.actual_brand or item.brand,
        autopart_name=line.autopart_name or item.name,
        quantity=qty,
        price=offer["price"],
    )
    session.add(new_line)
    _link_customer_item_to_supplier(
        target,
        order=replacement,
        supplier_item=new_line,
        provider_config_id=offer["config_id"],
    )
    item.source_payload = {
        **(item.source_payload or {}),
        "approved_reorders": {
            **history,
            str(line_id): {
                "order_id": replacement.id,
                "user_id": user_id,
                "quantity": qty,
                "approved_at": now_moscow().isoformat(),
                "pricelist_id": offer["pricelist_id"],
                "price": str(offer["price"]),
                "full": not covered,
            },
        },
    }
    await session.flush()
    return {"order_id": replacement.id, "quantity": qty}

"""Generate an editable Emex invoice from a posted DragonZap shipment."""

from collections import defaultdict
from decimal import ROUND_HALF_UP, Decimal

from sqlalchemy import select
from sqlalchemy.orm import selectinload

from dz_fastapi.models.inventory import (
    ShipmentDocument,
    ShipmentDocumentItem,
    ShipmentDocumentItemLotAllocation,
    ShipmentDocumentStatus,
)
from dz_fastapi.models.partner import CustomerOrderItem
from dz_fastapi.services.emex import EmexError
from dz_fastapi.services.emex_orders import SOURCE

CENT = Decimal("0.01")


def _money(value):
    return value.quantize(CENT, rounding=ROUND_HALF_UP)


async def invoice_from_shipment(session, config, shipment_id: int) -> dict:
    shipment = await session.scalar(
        select(ShipmentDocument).where(
            ShipmentDocument.id == shipment_id, ShipmentDocument.customer_id == config.customer_id,
        ).options(
            selectinload(ShipmentDocument.items)
            .selectinload(ShipmentDocumentItem.allocations)
            .selectinload(ShipmentDocumentItemLotAllocation.stock_lot),
            selectinload(ShipmentDocument.items)
            .selectinload(ShipmentDocumentItem.customer_order_item)
            .selectinload(CustomerOrderItem.order),
        )
    )
    if shipment is None or shipment.status != ShipmentDocumentStatus.POSTED:
        raise EmexError("Выберите проведённую реализацию этого клиента")
    if not shipment.items or not shipment.doc_number:
        raise EmexError("В реализации отсутствуют строки или номер документа")
    warnings, details = [], []
    requested = defaultdict(int)
    limits = {}
    for line in shipment.items:
        label = f"Строка №{line.id}"
        order_item = line.customer_order_item
        order = order_item.order if order_item else None
        data = (order.external_payload or {}) if order else {}
        remote = data.get("remote", {})
        if not order or order.external_source != SOURCE or data.get("config_id") != config.id:
            warnings.append(f"{label}. Нет связи с заказом этого аккаунта Emex")
            continue
        sub_id = remote.get("orderDetailSubId")
        confirmed = remote.get("confirmedQuantity") or 0
        if not sub_id:
            warnings.append(f"{label}. Для инвойса требуется SubId. GlobalId недостаточен")
            continue
        limits[sub_id] = confirmed - (remote.get("invoicedQuantity") or 0)
        requested[sub_id] += line.quantity
        physical = line.autopart
        price = line.price
        rate = line.vat_rate
        brand = remote.get("makeName")
        if not price or rate not in {0, 5, 7, 22} or not brand or len(brand) > 20:
            warnings.append(f"{label}. Проверьте цену, ставку НДС и марку Emex до 20 символов")
            continue
        if not physical or not physical.weight or physical.weight <= 0:
            warnings.append(f"{label}. Заполните вес единицы")
        allocations = line.allocations
        if not allocations or sum(row.quantity for row in allocations) != line.quantity:
            warnings.append(f"{label}. Нет подтверждённых партий списания на всё количество")
            continue
        quantities = defaultdict(int)
        for allocation in allocations:
            lot = allocation.stock_lot
            country = str(lot.country_code or "").strip() if lot else ""
            if len(country) != 3 or not country.isascii() or not country.isdigit():
                warnings.append(f"{label}. В партии отсутствует трёхзначный код страны")
                country = None
            gtd = lot.gtd_number if lot else None
            quantities[country, gtd] += allocation.quantity
        for (country, gtd), quantity in quantities.items():
            total = _money(price * quantity)
            tax = _money(total * rate / (100 + rate))
            detail = remote.get("detailNumber") or order_item.oem
            details.append({
                "orderDetailSubId": sub_id,
                "detailNumber": detail,
                "substNumber": (
                    physical.oem_number
                    if physical and physical.oem_number.casefold() != detail.casefold() else None
                ),
                "quantity": quantity, "unitPrice": float(price), "amount": float(total),
                "amountWithoutTax": float(total - tax), "taxRate": float(rate),
                "taxAmount": float(tax), "fullPrice": float(total),
                "countryCode": int(country) if country else None,
                "gtd": gtd, "codeTnved": getattr(physical, "tnved_code", None),
                "weight": physical.weight if physical else None, "makeName": brand,
            })
    for sub_id, quantity in requested.items():
        if quantity > limits[sub_id]:
            warnings.append(
                f"SubId {sub_id}. В реализации {quantity}, доступно для инвойса {limits[sub_id]}"
            )
    return {
        "body": {
            "invoiceNumber": shipment.doc_number,
            "invoiceDate": shipment.doc_date.date().isoformat(),
            "documentNumber": shipment.doc_number,
            "stickerType": "notStickered",
            "details": details,
        },
        "warnings": list(dict.fromkeys(warnings)),
    }

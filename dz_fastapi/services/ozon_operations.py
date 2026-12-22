from datetime import datetime, timezone

from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.services.inventory_stock import post_shipment_document
from dz_fastapi.services.ozon_fulfillment import (
    HANDOFF_STATUSES,
    cancel_fulfillment,
    get_fulfillment,
    get_record,
    get_shipment,
    marking_payload,
    packing_snapshot,
    products_counter,
    shipment_waits_for_others,
    validate_ozon_marking,
)
from dz_fastapi.services.ozon_seller import Dataset, compact_record
from dz_fastapi.services.ozon_split import (
    MAX_BOXES,
    group_status,
    validate_box_identity,
    verify_split,
)
from dz_fastapi.services.ozon_sync import open_seller


def workflow_data(link):
    return {
        "order_id": link.order_id,
        "shipment_id": link.shipment_id,
        "state": link.assembly_state,
    }


def check_packing(remote, snapshot, quantities, marked):
    if (
        remote.get("status") != "awaiting_packaging"
        or remote.get("substatus") == "ship_in_progress"
    ):
        raise ValueError("Ozon сейчас не принимает сборку этого отправления")
    if remote.get("tpl_integration_type") != "ozon":
        raise ValueError("Через DragonZap собираются отправления с доставкой Ozon")
    if products_counter(remote.get("products") or []) != quantities:
        raise ValueError("Содержимое коробок отличается от актуального заказа Ozon")
    if remote.get("is_multibox") or (remote.get("multi_box_qty") or 0) > 1:
        raise ValueError("Товар из нескольких грузовых мест оформляется отдельно от разделения FBS")
    if len(snapshot["packages"]) > MAX_BOXES:
        raise ValueError(f"Ozon поддерживает до {MAX_BOXES} коробок в этом сценарии")
    requirements = remote.get("requirements") or {}
    if any(
        value for key, value in requirements.items() if key != "products_requiring_mandatory_mark"
    ) or any(
        item.get("has_imei") or item.get("is_weight_needed") or item.get("is_blr_traceable")
        for item in remote["products"]
    ):
        raise ValueError("Оформите дополнительные реквизиты в кабинете Ozon")
    required = requirements.get("products_requiring_mandatory_mark") or []
    if snapshot.get("box_ids"):
        if marked or required:
            raise ValueError("Маркированные товары в нескольких коробках оформите в кабинете Ozon")
        validate_box_identity(snapshot)
    return required


async def assemble_fbs(session: AsyncSession, account: str, number: str, *, remote=None):
    record = await get_record(session, account, Dataset.FBS, number, locked=True)
    link = await get_fulfillment(session, record)
    if link.assembly_state not in {"new", "marks_pending", "pending"}:
        return workflow_data(link)
    shipment = await get_shipment(session, link)
    snapshot, quantities, marked = await packing_snapshot(session, shipment, link)
    async with open_seller(account) as client:
        if remote is None:
            remote = await client.posting_detail(number)
        if link.package_snapshot and link.package_snapshot != snapshot:
            raise ValueError("Состав коробок изменился после передачи данных в Ozon")
        if link.assembly_state == "pending":
            raise ValueError("Команда уже отправлена. Проверьте статус отправления")
        required = check_packing(remote, snapshot, quantities, marked)
        if marked or required:
            if link.assembly_state == "new":
                info = await client.exemplars(number)
                marks = await marking_payload(session, shipment, quantities, info, required)
                link.package_snapshot = snapshot
                link.assembly_state = "marks_pending"
                await session.commit()
                await client.set_marks(number, marks)
                return workflow_data(link)
            verification = await client.exemplars(number, check=True)
            if verification.get("status") != "ship_available":
                raise ValueError("Ozon пока не принял маркировку. Проверьте экземпляры в кабинете")
            await validate_ozon_marking(
                session,
                shipment,
                {"product_exemplars": verification},
            )
    if snapshot.get("box_ids"):
        delivery = remote.get("delivery_method") or {}
        if not delivery.get("warehouse_id") or not delivery.get("id"):
            raise ValueError("Ozon не передал склад или способ доставки для разделения")
        link.split_numbers = {
            "warehouse_id": str(delivery["warehouse_id"]),
            "delivery_method_id": str(delivery["id"]),
            "numbers": [],
        }
    link.package_snapshot = snapshot
    link.assembly_state = "pending"
    await session.commit()
    async with open_seller(account) as client:
        numbers = await client.assemble(number, snapshot["packages"])
    if snapshot.get("box_ids") and len(numbers) == len(snapshot["box_ids"]):
        link.split_numbers = {**link.split_numbers, "numbers": numbers}
        await session.commit()
    return workflow_data(link)


async def confirm_fbs(session: AsyncSession, account: str, number: str, *, remote=None):
    record = await get_record(session, account, Dataset.FBS, number, locked=True)
    link = await get_fulfillment(session, record)
    if link.assembly_state == "handoff":
        return workflow_data(link)
    shipment = await get_shipment(session, link)
    snapshot, quantities, _ = await packing_snapshot(session, shipment, link)
    if link.assembly_state == "cancelled":
        raise ValueError("Ozon ещё не подтвердил приёмку отправления")
    if link.package_snapshot and link.package_snapshot != snapshot:
        raise ValueError("Коробки или коды изменились после отправки сборки")
    if snapshot.get("box_ids"):
        async with open_seller(account) as client:
            details = await verify_split(session, client, link, record, root=remote)
        status = group_status(details)
        if status not in HANDOFF_STATUSES:
            raise ValueError("Ozon ещё не подтвердил приёмку каждой коробки")
    else:
        if remote is None:
            async with open_seller(account) as client:
                remote = await client.posting_detail(number)
        status = remote.get("status")
        if status not in HANDOFF_STATUSES:
            raise ValueError("Ozon ещё не подтвердил приёмку отправления")
        if products_counter(remote.get("products") or []) != quantities:
            raise ValueError("Состав реализации отличается от переданного в Ozon отправления")
        await validate_ozon_marking(session, shipment, remote)
    link.assembly_state = "handoff"
    await session.flush()
    if not await shipment_waits_for_others(session, link):
        await post_shipment_document(session, shipment.id)
    record.status = status
    record.payload = {**record.payload, "status": status}
    await session.commit()
    return workflow_data(link)


async def close_cancelled_fbs(session: AsyncSession, account: str, number: str, *, remote=None):
    record = await get_record(session, account, Dataset.FBS, number, locked=True)
    link = await get_fulfillment(session, record)
    if link.assembly_state == "cancelled":
        return workflow_data(link)
    if link.assembly_state == "handoff":
        raise ValueError("По проведённой отгрузке оформите возврат или корректировку")
    if link.split_numbers:
        raise ValueError("Проверьте отмену каждой коробки. Снятие всех резервов заблокировано")
    if remote is None:
        async with open_seller(account) as client:
            remote = await client.posting_detail(number)
    if remote.get("status") != "cancelled":
        raise ValueError("Ozon ещё не подтвердил отмену отправления")
    await cancel_fulfillment(session, link)
    _, record.status, record.payload = compact_record(Dataset.FBS, remote)
    record.synced_at = datetime.now(timezone.utc)
    await session.commit()
    return workflow_data(link)


async def refresh_split_fbs(session, account, record, link):
    if link.assembly_state != "handoff":
        shipment = await get_shipment(session, link)
        snapshot, _, _ = await packing_snapshot(session, shipment, link)
        if snapshot != link.package_snapshot:
            raise ValueError("Коробки или коды изменились после передачи сборки")
    async with open_seller(account) as client:
        details = await verify_split(session, client, link, record)
    status = group_status(details)
    record.status = status
    record.payload = {
        **record.payload,
        "status": status,
        "warehouse_id": link.split_numbers["warehouse_id"],
        "delivery_method_id": link.split_numbers["delivery_method_id"],
    }
    record.synced_at = datetime.now(timezone.utc)
    await session.commit()
    return status

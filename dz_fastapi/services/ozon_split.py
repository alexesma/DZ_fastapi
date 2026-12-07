from collections import defaultdict

from sqlalchemy import select

from dz_fastapi.models.inventory import ShipmentPackage
from dz_fastapi.models.ozon import OzonFulfillment, OzonPackagePosting, OzonRecord
from dz_fastapi.services.ozon_fulfillment import HANDOFF_STATUSES, products_counter, remote_marks
from dz_fastapi.services.ozon_seller import Dataset

MAX_BOXES = 20
READY_STATUSES = HANDOFF_STATUSES | {"awaiting_deliver", "acceptance_in_progress"}


def package_signature(products):
    return tuple(sorted((item["product_id"], item["quantity"]) for item in products))


def validate_box_identity(snapshot):
    contents = {}
    for package, lines in zip(snapshot["packages"], snapshot["box_lines"], strict=True):
        signature = package_signature(package["products"])
        if signature in contents and contents[signature] != lines:
            raise ValueError("Одинаковые коробки из разных строк реализации требуют ручной сверки")
        contents[signature] = lines


async def package_postings(session, fulfillment_id):
    return (
        await session.execute(
            select(OzonPackagePosting, ShipmentPackage.number)
            .join(ShipmentPackage, ShipmentPackage.id == OzonPackagePosting.package_id)
            .where(OzonPackagePosting.fulfillment_id == fulfillment_id)
            .order_by(ShipmentPackage.number)
        )
    ).all()


def split_candidates(number, root, metadata, size):
    numbers = metadata.get("numbers") or []
    if not numbers:
        related = (root.get("related_postings") or {}).get("related_posting_numbers") or []
        if not isinstance(related, list):
            raise ValueError("Ozon ещё не подтвердил номера отдельных коробок")
        numbers = related
        if number not in numbers and len(numbers) == size - 1 and number == root["posting_number"]:
            numbers = [*numbers, number]
    if (
        len(numbers) != size
        or any(not isinstance(item, str) or not item or len(item) > 255 for item in numbers)
        or len(set(numbers)) != size
    ):
        raise ValueError("Ozon ещё не подтвердил номера отдельных коробок")
    return sorted(numbers)


async def verify_split(session, client, link, record, *, root=None):
    snapshot = link.package_snapshot
    ids = snapshot["box_ids"]
    contents = snapshot["packages"]
    metadata = link.split_numbers
    if not metadata:
        raise ValueError("Для нескольких коробок нужна подтверждённая команда сборки")
    existing = await package_postings(session, link.id)
    if existing:
        numbers = [posting.posting_number for posting, _ in existing]
    else:
        if root is None and not metadata.get("numbers"):
            root = await client.posting_detail(record.external_id)
        numbers = split_candidates(record.external_id, root or {}, metadata, len(ids))

    expected = defaultdict(list)
    for box_id, package in zip(ids, contents, strict=True):
        expected[package_signature(package["products"])].append(box_id)
    matches = {}
    details = {}
    for number in numbers:
        detail = (
            root
            if root and root.get("posting_number") == number
            else (await client.posting_detail(number))
        )
        delivery = detail.get("delivery_method") or {}
        if (
            str(delivery.get("warehouse_id")) != metadata["warehouse_id"]
            or str(delivery.get("id")) != metadata["delivery_method_id"]
            or detail.get("tpl_integration_type") != "ozon"
        ):
            raise ValueError("Коробка относится к другому складу или способу доставки Ozon")
        if detail.get("status") in {"cancelled", "not_accepted", "cancelled_from_split_pending"}:
            raise ValueError("Коробка отменена или не принята Ozon. Проверьте разделение вручную")
        if detail.get("status") not in READY_STATUSES:
            raise ValueError("Ozon ещё не подготовил все коробки к отгрузке")
        if not metadata.get("numbers") and number != record.external_id:
            if detail.get("parent_posting_number") != record.external_id:
                raise ValueError("Ozon не подтвердил родительское отправление для одной из коробок")
        if remote_marks(detail):
            raise ValueError("Ozon вернул маркированный товар в разделённой коробке")
        signature = tuple(sorted(products_counter(detail.get("products") or []).items()))
        boxes = expected.get(signature)
        if not boxes:
            raise ValueError("Состав коробок в Ozon отличается от реализации")
        matches[number] = boxes.pop(0)
        details[number] = detail
    if len(matches) != len(ids) or any(expected.values()):
        raise ValueError("Ozon ещё не подтвердил все коробки")
    if existing and any(matches[row.posting_number] != row.package_id for row, _ in existing):
        raise ValueError("Изменилось соответствие коробок отправлениям Ozon")
    if not existing:
        conflicts = await session.scalar(
            select(OzonFulfillment.id)
            .join(
                OzonRecord,
                OzonRecord.id == OzonFulfillment.record_id,
            )
            .where(
                OzonFulfillment.id != link.id,
                OzonRecord.account_id == record.account_id,
                OzonRecord.dataset == Dataset.FBS,
                OzonRecord.external_id.in_(numbers),
            )
            .limit(1)
        )
        if conflicts:
            raise ValueError("Одна из коробок уже импортирована отдельным заказом")
        session.add_all(
            [
                OzonPackagePosting(
                    account_id=record.account_id,
                    fulfillment_id=link.id,
                    package_id=box_id,
                    posting_number=number,
                )
                for number, box_id in matches.items()
            ]
        )
    if not metadata.get("numbers"):
        link.split_numbers = {**metadata, "numbers": numbers}
    return details


def group_status(details):
    statuses = {detail["status"] for detail in details.values()}
    if statuses == {"delivered"}:
        return "delivered"
    if statuses <= HANDOFF_STATUSES:
        return "delivering"
    return "awaiting_deliver" if statuses == {"awaiting_deliver"} else "acceptance_in_progress"

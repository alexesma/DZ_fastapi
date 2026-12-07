"""Цепочка одной реализации: DragonZap → документ УНФ → УПД в Диадоке.

Связь хранится в ключах, а не в отдельной таблице: событие обмена привязано к
реализации (``entity_id``) и даёт устойчивую ссылку документа УНФ, а исходящий
УПД — к ней же через ``source_type``/``source_id``. Повторная отправка той же
реализации поэтому использует тот же документ УНФ и тот же УПД. Здесь цепочка
собирается вместе и сверяется: строки, суммы, коды и отсутствие дублей.
"""

from __future__ import annotations

import os
from decimal import Decimal
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from dz_fastapi.models.diadoc import DiadocOutgoingDocument
from dz_fastapi.models.inventory import ShipmentDocument
from dz_fastapi.models.one_c import OneCExchangeEvent
from dz_fastapi.services.one_c_document_map import event_stage
from dz_fastapi.services.one_c_enterprise_data_export import (
    event_document_number,
    event_document_ref,
)
from dz_fastapi.services.upd_xml import UpdXmlDocument, parse_upd_xml

SOURCE_SHIPMENT = "shipment_document"
LINE_TOLERANCE = Decimal("0.02")
TOTAL_TOLERANCE = Decimal("0.05")


def compare_shipment_with_upd(
    lines: list[dict[str, Any]], upd: UpdXmlDocument
) -> list[dict[str, Any]]:
    """Сверка строк реализации с УПД по порядку: количество и сумма с НДС.

    ``lines`` — словари с ключами ``quantity`` и ``price`` (цена с НДС за единицу).
    """
    problems: list[dict[str, Any]] = []

    def add(field: str, message: str, line: int | None = None) -> None:
        problems.append({"severity": "error", "field": field, "message": message, "line": line})

    if len(lines) != len(upd.items):
        add("lines", f"В реализации {len(lines)} строк, в УПД {len(upd.items)}")
    expected_total = Decimal("0")
    for number, (line, item) in enumerate(zip(lines, upd.items), start=1):
        quantity = int(line["quantity"] or 0)
        amount = Decimal(str(line["price"] or 0)) * quantity
        expected_total += amount
        if int(item.quantity or 0) != quantity:
            add("quantity", f"Количество {quantity} в реализации, {item.quantity} в УПД", number)
        if item.total_with_vat is not None and abs(
            Decimal(str(item.total_with_vat)) - amount
        ) > LINE_TOLERANCE * max(quantity, 1):
            add("amount", f"Сумма {amount:.2f} в реализации, {item.total_with_vat} в УПД", number)
    if upd.total_with_vat is not None and len(lines) == len(upd.items):
        if abs(Decimal(str(upd.total_with_vat)) - expected_total) > TOTAL_TOLERANCE:
            add(
                "total",
                f"Итог {expected_total:.2f} в реализации, {upd.total_with_vat} в УПД",
            )
    return problems


async def shipment_chain(session: AsyncSession, shipment_id: int) -> dict[str, Any]:
    shipment = (
        await session.execute(
            select(ShipmentDocument)
            .where(ShipmentDocument.id == shipment_id)
            .options(selectinload(ShipmentDocument.items))
        )
    ).scalar_one_or_none()
    if shipment is None:
        raise LookupError("Реализация не найдена")
    problems: list[dict[str, Any]] = []

    events = (
        (
            await session.execute(
                select(OneCExchangeEvent)
                .where(
                    OneCExchangeEvent.entity_type == "shipment",
                    OneCExchangeEvent.entity_id == shipment_id,
                )
                .order_by(OneCExchangeEvent.id)
            )
        )
        .scalars()
        .all()
    )
    posted_events = [event for event in events if event.event_type == "posted"]
    if len(posted_events) > 1:
        problems.append(
            {
                "severity": "error",
                "field": "unf_duplicate",
                "message": f"Событий проведения в УНФ {len(posted_events)}, должно быть одно",
                "line": None,
            }
        )
    unf = None
    if events:
        latest = events[-1]
        unf = {
            "event_id": latest.id,
            "document_ref": event_document_ref("shipment", shipment_id, latest.payload or {}),
            "document_number": event_document_number(shipment_id),
            "unf_number": latest.ed_unf_number,
            "stages": event_stage(latest),
            "error": latest.ed_last_error,
        }
    else:
        problems.append(
            {
                "severity": "warning",
                "field": "unf",
                "message": "Для реализации нет события обмена с УНФ",
                "line": None,
            }
        )

    outgoing_rows = (
        (
            await session.execute(
                select(DiadocOutgoingDocument)
                .where(
                    DiadocOutgoingDocument.source_type == SOURCE_SHIPMENT,
                    DiadocOutgoingDocument.source_id == shipment_id,
                )
                .order_by(DiadocOutgoingDocument.id)
            )
        )
        .scalars()
        .all()
    )
    if len({(row.environment, row.source_version) for row in outgoing_rows}) < len(outgoing_rows):
        problems.append(
            {
                "severity": "error",
                "field": "upd_duplicate",
                "message": "У реализации несколько УПД с одной версией",
                "line": None,
            }
        )
    upd_info = None
    if outgoing_rows:
        outgoing = outgoing_rows[-1]
        upd_info = {
            "id": outgoing.id,
            "document_number": outgoing.document_number,
            "status": outgoing.status,
            "is_draft": outgoing.is_draft,
            "message_id": outgoing.message_id,
            "entity_id": outgoing.entity_id,
        }
        path = os.path.abspath(outgoing.local_file_path) if outgoing.local_file_path else None
        if path and os.path.exists(path):
            try:
                with open(path, "rb") as handle:
                    upd = parse_upd_xml(handle.read())
            except ValueError as exc:
                problems.append(
                    {
                        "severity": "error",
                        "field": "upd_file",
                        "message": f"Файл УПД не читается: {exc}",
                        "line": None,
                    }
                )
            else:
                lines = [
                    {"quantity": item.quantity, "price": item.price}
                    for item in shipment.items or []
                    if int(item.quantity or 0) > 0
                ]
                problems += compare_shipment_with_upd(lines, upd)
        else:
            problems.append(
                {
                    "severity": "warning",
                    "field": "upd_file",
                    "message": "Файл УПД недоступен для сверки",
                    "line": None,
                }
            )
    marking = None
    if outgoing_rows and shipment.items:
        marking = await _marking_problem(session, shipment_id, outgoing_rows[-1])
        if marking:
            problems.append(marking)
    return {
        "shipment_id": shipment_id,
        "document_number": shipment.doc_number,
        "status": str(getattr(shipment.status, "value", shipment.status)),
        "lines": len(shipment.items or []),
        "unf": unf,
        "upd": upd_info,
        "upd_count": len(outgoing_rows),
        "problems": problems,
        "consistent": not any(p["severity"] == "error" for p in problems),
    }


async def _marking_problem(
    session: AsyncSession, shipment_id: int, outgoing: DiadocOutgoingDocument
) -> dict[str, Any] | None:
    from dz_fastapi.services.marking_shipment_check import (
        ShipmentMarkingBlocked,
        validate_shipment_upd_marking,
    )

    path = os.path.abspath(outgoing.local_file_path) if outgoing.local_file_path else None
    if not path or not os.path.exists(path):
        return None
    with open(path, "rb") as handle:
        content = handle.read()
    try:
        await validate_shipment_upd_marking(session, shipment_id, content)
    except ShipmentMarkingBlocked as exc:
        return {"severity": "error", "field": "marking", "message": str(exc), "line": None}
    return None


async def duplicate_chains(session: AsyncSession, *, limit: int = 100) -> dict[str, Any]:
    """Реализации, у которых больше одного события проведения или УПД одной версии."""
    events = (
        await session.execute(
            select(OneCExchangeEvent.entity_id, func.count())
            .where(
                OneCExchangeEvent.entity_type == "shipment",
                OneCExchangeEvent.event_type == "posted",
            )
            .group_by(OneCExchangeEvent.entity_id)
            .having(func.count() > 1)
            .limit(limit)
        )
    ).all()
    upd = (
        await session.execute(
            select(DiadocOutgoingDocument.source_id, func.count())
            .where(DiadocOutgoingDocument.source_type == SOURCE_SHIPMENT)
            .group_by(
                DiadocOutgoingDocument.source_id,
                DiadocOutgoingDocument.environment,
                DiadocOutgoingDocument.source_version,
            )
            .having(func.count() > 1)
            .limit(limit)
        )
    ).all()
    return {
        "unf_duplicates": [{"shipment_id": row[0], "events": row[1]} for row in events],
        "upd_duplicates": [{"shipment_id": row[0], "documents": row[1]} for row in upd],
    }

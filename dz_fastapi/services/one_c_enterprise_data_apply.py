"""Сохранение номеров и статусов УНФ в событиях обмена."""

from __future__ import annotations

import asyncio
import logging
import re
from datetime import datetime
from typing import Any, Optional

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.diadoc import DiadocOutgoingDocument
from dz_fastapi.models.inventory import (
    ReturnFromCustomer,
    ReturnToSupplier,
    ShipmentDocument,
    StockDocument,
    SyncStatus,
)
from dz_fastapi.models.one_c import OneCExchangeEvent, OneCForeignDocument
from dz_fastapi.models.partner import SupplierReceipt
from dz_fastapi.services.one_c_enterprise_data import read_inbox
from dz_fastapi.services.one_c_enterprise_data_export import (
    event_document_number,
    event_document_ref,
)

logger = logging.getLogger("dz_fastapi")

_ENTITY_BY_OBJECT = {
    "Документ.РеализацияТоваровУслуг": "shipment",
    "Документ.ПоступлениеТоваровУслуг": "supplier_receipt",
    "Документ.ЗаказКлиента": "customer_order",
    "Документ.ЗаказПоставщику": "supplier_order",
    "Документ.ВозвратТоваровОтПокупателя": "customer_return",
    "Документ.ВозвратТоваровПоставщику": "supplier_return",
    "Документ.ОприходованиеТоваров": "stock_document",
    "Документ.СписаниеТоваров": "stock_document",
    "Документ.СписаниеЗапасов": "stock_document",
}


# УНФ хранит продажи, приходы и возвраты одним видом документа (накладная) и при
# его изменении присылает «удаление» другого вида с тем же идентификатором.
_INVOICE_KINDS = {
    "РеализацияТоваровУслуг": "shipment",
    "ПоступлениеТоваровУслуг": "supplier_receipt",
    "ВозвратТоваровОтПокупателя": "customer_return",
    "ВозвратТоваровПоставщику": "supplier_return",
}
_DELETED_REF = re.compile(r":(\w+)Ссылка>([0-9a-fA-F-]{36})<")


async def _is_paired_deletion(session: AsyncSession, document: dict, cache: dict) -> bool:
    if document.get("object_type") != "УдалениеОбъекта":
        return False
    found = _DELETED_REF.findall(document.get("xml") or "")
    for object_name, ref in found:
        own = _INVOICE_KINDS.get(object_name)
        if own is None:
            return False
        # Парное — это ссылка на наш документ другого вида; удаление
        # документа того вида, что назван в уведомлении, настоящее.
        for entity_type in _INVOICE_KINDS.values():
            if entity_type == own:
                continue
            if entity_type not in cache:
                events = (await session.scalars(select(OneCExchangeEvent).where(
                    OneCExchangeEvent.entity_type == entity_type,
                ))).all()
                by_ref, _ = _key_maps(events, entity_type)
                cache[entity_type] = set(by_ref) | {e.ed_unf_ref for e in events if e.ed_unf_ref}
            if ref in cache[entity_type]:
                break
        else:
            return False
    return bool(found)


def _parse_date(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=now_moscow().tzinfo)


async def _sent_events(session: AsyncSession, entity_type: str) -> list[OneCExchangeEvent]:
    rows = await session.execute(
        select(OneCExchangeEvent)
        .where(
            OneCExchangeEvent.entity_type == entity_type,
            or_(OneCExchangeEvent.ed_message_no.is_not(None),
                OneCExchangeEvent.payload["unf_origin"].as_boolean().is_(True)),
        )
        .order_by(OneCExchangeEvent.id.desc())
    )
    return list(rows.scalars())


def _key_maps(
    events: list[OneCExchangeEvent],
    entity_type: str,
) -> tuple[dict[str, OneCExchangeEvent], dict[str, OneCExchangeEvent]]:
    by_ref: dict[str, OneCExchangeEvent] = {}
    by_number: dict[str, OneCExchangeEvent] = {}
    for event in events:  # от новых к старым: у документа побеждает последнее состояние
        document_id = (event.payload or {}).get("document_id")
        if document_id is None:
            continue
        try:
            by_ref.setdefault(
                event_document_ref(entity_type, document_id, event.payload or {}),
                event,
            )
            if event.ed_unf_ref:
                by_ref.setdefault(event.ed_unf_ref, event)
            if not (event.payload or {}).get("unf_numbering"):
                by_number.setdefault(event_document_number(document_id), event)
        except ValueError:
            continue
    return by_ref, by_number


async def apply_inbox(
    session: AsyncSession,
    directory: Optional[str] = None,
) -> dict[str, Any]:
    """Переносит принятые от УНФ номера и статусы в события и очищает очередь.

    Вызывающий делает commit и затем
    ``drop_inbox(outcome["acknowledge_messages"])``: при сбое между ними
    повтор запишет те же значения. Документы, которых нет среди наших событий,
    обмен не останавливают: они записываются в журнал посторонних документов.
    """
    inbox = await asyncio.to_thread(read_inbox, directory)
    outcome: dict[str, Any] = {
        "messages": len(inbox),
        "acknowledge_messages": 0,
        "matched": 0,
        "unmatched": [],
        "foreign": 0,
    }
    if not inbox:
        return outcome

    # Serialize feedback from FTP and OData with dispatch so an observation
    # cannot race with a changed message number or an inbox update.
    from dz_fastapi.services.one_c_enterprise_dispatch import lock_enterprise_dispatch

    await lock_enterprise_dispatch(session)
    maps: dict[str, tuple[dict, dict]] = {}
    for entity_type in set(_ENTITY_BY_OBJECT.values()):
        maps[entity_type] = _key_maps(await _sent_events(session, entity_type), entity_type)

    received = now_moscow()
    paired: dict[str, set] = {}
    for entry in inbox:
        for document in entry.get("foreign") or []:
            if await _is_paired_deletion(session, document, paired):
                continue
            outcome["foreign"] += await _journal_foreign(
                session, entry, document, document.get("reason") or "unknown_type"
            )
        for document in entry.get("documents") or []:
            entity_type = _ENTITY_BY_OBJECT.get(document.get("object_type"))
            if entity_type is None:
                continue
            by_ref, by_number = maps[entity_type]
            ref = document.get("ref")
            event = by_ref.get(ref) if ref else None
            if event is None:
                legacy = by_number.get(document.get("number") or "")
                if legacy is not None and (not legacy.ed_unf_ref or legacy.ed_unf_ref == ref):
                    event = legacy
            if event is None:
                outcome["foreign"] += await _journal_foreign(
                    session, entry, document, "not_ours"
                )
                outcome["unmatched"].append(
                    {
                        "message_no": entry.get("message_no"),
                        "object_type": document.get("object_type"),
                        "ref": document.get("ref"),
                        "number": document.get("number"),
                    }
                )
                continue
            if (event.payload or {}).get("unf_origin"):
                if (document.get("deleted") or document.get("posted") is False
                        or document.get("number") != event.payload.get("document_number")):
                    event.ed_last_error = "Документ изменён в УНФ после импорта; требуется сверка"
                if document.get("posted") is not None or document.get("deleted"):
                    event.ed_unf_posted = bool(
                        document.get("posted") and not document.get("deleted")
                    )
                event.ed_unf_received_at = received
                outcome["matched"] += 1
                continue
            event.ed_unf_ref = document.get("ref")
            event.ed_unf_number = document.get("number")
            event.ed_unf_date = _parse_date(document.get("date"))
            if document.get("deleted"):
                event.ed_unf_posted = False
            elif document.get("posted") is not None:
                event.ed_unf_posted = document["posted"]
            event.ed_unf_received_at = received
            await _apply_source_result(session, event, document, received)
            outcome["matched"] += 1
        outcome["acknowledge_messages"] += 1
    await session.flush()
    if outcome["foreign"]:
        from dz_fastapi.models.notification import AppNotificationLevel
        from dz_fastapi.services.notifications import create_admin_notifications

        await create_admin_notifications(
            session,
            title="УНФ прислала посторонние документы",
            message=(
                f"Документов, которых нет в DragonZap: {outcome['foreign']}. "
                "Обмен продолжается, документы записаны в журнал — их нужно "
                "разобрать вручную."
            ),
            level=AppNotificationLevel.WARNING,
            link="/documents/1c",
            commit=False,
        )
    return outcome


async def _journal_foreign(
    session: AsyncSession,
    entry: dict[str, Any],
    document: dict[str, Any],
    reason: str,
) -> int:
    """Записывает посторонний документ; повтор того же сообщения не дублирует."""
    message_no = int(entry.get("message_no") or 0)
    same = select(OneCForeignDocument.id).where(
        OneCForeignDocument.message_no == message_no,
        OneCForeignDocument.object_type == str(document.get("object_type") or ""),
    )
    for column, key in (
        (OneCForeignDocument.ref, "ref"),
        (OneCForeignDocument.number, "number"),
    ):
        value = document.get(key)
        same = same.where(column.is_(None) if value is None else column == value)
    if await session.scalar(same.limit(1)) is not None:
        return 0
    session.add(
        OneCForeignDocument(
            message_no=message_no,
            object_type=str(document.get("object_type") or "")[:160],
            reason=reason,
            ref=(document.get("ref") or None),
            number=(document.get("number") or None),
            document_date=(document.get("date") or None),
            posted=document.get("posted"),
            deleted=document.get("deleted"),
            comment=document.get("comment"),
            archive_file=entry.get("archive_file"),
            source_xml=document.get("xml"),
        )
    )
    await session.flush()
    logger.warning("UNF document without DragonZap event journaled: %s", document.get("ref"))
    return 1


async def _apply_source_result(
    session: AsyncSession,
    event: OneCExchangeEvent,
    document: dict[str, Any],
    received_at: datetime,
) -> None:
    """Отражает результат УНФ на исходном документе DragonZap.

    Для поступления номер поставщика менять нельзя. Для реализации учётный
    номер УНФ становится номером документа после первого успешного ответа.
    """
    deleted = bool(document.get("deleted"))
    posted = False if deleted else document.get("posted")
    if posted is None:
        # Ответ без признака проведения не отменяет прежнее подтверждение.
        posted = event.ed_unf_posted
    expected_posted = event.event_type == "posted"
    synced = posted is expected_posted if posted is not None else False
    source_error: str | None = None
    if expected_posted and (event.payload or {}).get("unf_numbering") and posted is True:
        number = str(document.get("number") or "").strip()
        if not number or number == event_document_number(event.entity_id) or len(number) > 11:
            synced = False
            posted = False
            source_error = "УНФ не присвоила собственный номер; требуется проверка правил загрузки"

    if event.entity_type == "shipment":
        source = await session.get(ShipmentDocument, event.entity_id)
        if source is None:
            return
        source.external_id = document.get("ref") or source.external_id
        source.sync_status = SyncStatus.SYNCED if synced else SyncStatus.ERROR
        if expected_posted and posted is True and str(document.get("number") or "").strip():
            unf_number = str(document["number"]).strip()
            existing_diadoc = await session.scalar(
                select(DiadocOutgoingDocument.id).where(
                    DiadocOutgoingDocument.source_type == "shipment_document",
                    DiadocOutgoingDocument.source_id == source.id,
                    DiadocOutgoingDocument.document_number.is_not(None),
                    DiadocOutgoingDocument.document_number != unf_number,
                ).limit(1)
            )
            if source.number_assigned_at is not None:
                # Номер выдан нашей серией и мог уже уйти клиенту в УПД.
                if unf_number != str(source.doc_number or "").strip():
                    source.sync_status = SyncStatus.ERROR
                    source_error = (
                        f"В УНФ номер документа изменён на {unf_number}, а в DragonZap "
                        f"он {source.doc_number}. Номер в DragonZap не меняется."
                    )
            elif existing_diadoc is not None:
                source.sync_status = SyncStatus.ERROR
                source_error = (
                    "УНФ вернула номер после формирования документа Диадока с другим номером. "
                    "Автоматическая замена запрещена; документ нужно сверить вручную."
                )
            else:
                source.doc_number = unf_number
                if (event.payload or {}).get("unf_numbering"):
                    source.number_assigned_at = received_at
        session.add(source)
    elif event.entity_type == "supplier_receipt":
        # SupplierReceipt.document_number — номер накладной поставщика. Он не
        # должен заменяться внутренним номером УНФ; результат хранится в событии.
        source = await session.get(SupplierReceipt, event.entity_id)
        if source is not None:
            session.add(source)
    elif event.entity_type in {"customer_return", "supplier_return", "stock_document"}:
        model = {
            "customer_return": ReturnFromCustomer,
            "supplier_return": ReturnToSupplier,
            "stock_document": StockDocument,
        }[event.entity_type]
        source = await session.get(model, event.entity_id)
        if source is not None:
            source.external_id = document.get("ref") or source.external_id
            source.sync_status = SyncStatus.SYNCED if synced else SyncStatus.ERROR
            unf_number = str(document.get("number") or "").strip()
            if expected_posted and posted is True and unf_number:
                diadoc_source_type = {
                    "customer_return": "return_from_customer",
                    "supplier_return": "return_to_supplier",
                    "stock_document": None,
                }[event.entity_type]
                existing_diadoc = None
                if diadoc_source_type:
                    existing_diadoc = await session.scalar(
                        select(DiadocOutgoingDocument.id)
                        .where(
                            DiadocOutgoingDocument.source_type == diadoc_source_type,
                            DiadocOutgoingDocument.source_id == source.id,
                            DiadocOutgoingDocument.document_number.is_not(None),
                            DiadocOutgoingDocument.document_number != unf_number,
                        )
                        .limit(1)
                    )
                if ((event.payload or {}).get("unf_numbering")
                        and event.payload.get("accounting_number")
                        and event.payload["accounting_number"] != unf_number):
                    source.sync_status = SyncStatus.ERROR
                    source_error = "УНФ изменила ранее подтверждённый номер возврата"
                elif existing_diadoc is not None:
                    source.sync_status = SyncStatus.ERROR
                    source_error = (
                        "УНФ вернула номер после формирования документа Диадока с другим "
                        "номером. Автоматическая замена запрещена."
                    )
                elif event.entity_type == "stock_document":
                    source.document_number = unf_number
                else:
                    source.doc_number = unf_number
            session.add(source)

    if ((event.payload or {}).get("unf_numbering") and expected_posted
            and synced and not source_error):
        event.payload = {**event.payload, "accounting_number": str(document["number"]).strip(),
                         "_unf_ref": document.get("ref")}
    if source_error:
        event.ed_last_error = source_error
    elif posted is not None and not synced:
        event.ed_last_error = (
            "УНФ вернула состояние, не соответствующее операции DragonZap: "
            f"ожидалось {'проведено' if expected_posted else 'не проведено'}, "
            f"получено {'проведено' if posted else 'не проведено'}"
        )
    else:
        event.ed_last_error = None
    event.ed_unf_received_at = received_at

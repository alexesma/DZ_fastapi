"""Карта документов: где создаётся, куда уходит и чем подтверждается.

Статические описания собраны по коду экспорта EnterpriseData и конвейера
Диадока. Живые счётчики показывают, на какой стадии находятся документы,
чтобы «обмен прошёл успешно» не скрывал документы, застрявшие по дороге.

Стадии документа в обмене с УНФ (по последнему событию документа):

* ``queued`` — событие создано, но ещё не отправлено;
* ``error`` — отправка не удалась, есть причина;
* ``quarantine`` — документ исключён из обмена вручную или проверкой;
* ``sent`` — сообщение с документом лежит на FTP, УНФ его ещё не прочитала;
* ``read`` — УНФ прочитала сообщение (ReceivedNo), но ничего не сообщила о
  документе: создан ли он и проведён ли, не подтверждено;
* ``created`` — УНФ вернула номер или ссылку, признака проведения нет;
* ``posted`` — УНФ сообщила, что документ проведён;
* ``unposted`` — УНФ сообщила, что документ не проведён.

Стадия ``read`` — не доказательство, что документ создан в УНФ: штатный обмен
подтверждает только приём сообщения.
"""

from __future__ import annotations

from typing import Any

from sqlalchemy import and_, case, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.models.inventory import ReturnDocumentStatus, ReturnToSupplier, ShipmentDocument
from dz_fastapi.models.one_c import OneCExchangeEvent
from dz_fastapi.models.partner import SupplierReceipt
from dz_fastapi.services.diadoc_shipment_posting import exchangeable_shipment
from dz_fastapi.services.one_c_enterprise_data_export import _EVENT_OBJECT_TYPES
from dz_fastapi.services.one_c_outbox import (
    ENTITY_RECEIPT,
    ENTITY_SHIPMENT,
    ENTITY_SUPPLIER_RETURN,
    EVENT_POSTED,
)

STAGES = ("queued", "error", "quarantine", "sent", "read", "created", "posted", "unposted")

STAGE_TITLES = {
    "queued": "Ждёт отправки",
    "error": "Ошибка отправки",
    "quarantine": "Исключён из обмена",
    "sent": "Отправлен, УНФ не прочитала",
    "read": "Прочитан УНФ, создание не подтверждено",
    "created": "УНФ вернула номер, проведение не подтверждено",
    "posted": "Проведён в УНФ",
    "unposted": "УНФ сообщила: не проведён",
}

DOCUMENT_MAP: list[dict[str, Any]] = [
    {
        "key": "shipment",
        "title": "Реализация",
        "entity_types": ["shipment"],
        "created_in": (
            "DragonZap: сборка и проведение реализации; либо импорт УПД из Диадока "
            "(статус «Импортирована», только после списания остатков)"
        ),
        "to_unf": "Документ.РеализацияТоваровУслуг (переключатель «реализации»)",
        "to_diadoc": "Исходящий УПД из проведённой реализации (источник shipment_document)",
        "to_gis_mt": "Коды маркировки строк уходят в УПД; вывод из оборота — отдельным заявлением",
        "confirmed_by": (
            "УНФ: номер и признак проведения в ответном сообщении; "
            "Диадок: статус документооборота, подпись покупателя"
        ),
        "gaps": [
            "УНФ может не возвращать документ обратно: тогда «создан» и «проведён» не подтверждены",
            "Не проводится в УНФ без остатка («Не хватает запасов»)",
        ],
    },
    {
        "key": "shipment_correction",
        "title": "Корректировка реализации",
        "entity_types": ["shipment_correction"],
        "created_in": "DragonZap: корректировка проведённой реализации",
        "to_unf": "Нет: выгрузка EnterpriseData для корректировок не реализована",
        "to_diadoc": "Исходящий УКД",
        "to_gis_mt": "Для маркированных строк — точные наборы кодов до и после",
        "confirmed_by": "Диадок: статус документооборота УКД",
        "gaps": [
            "Корректировка не доходит до УНФ: бухгалтерский учёт остаётся по исходной реализации",
        ],
    },
    {
        "key": "supplier_receipt",
        "title": "Поступление",
        "entity_types": ["supplier_receipt"],
        "created_in": (
            "DragonZap: черновик из входящего УПД Диадока или из ответа поставщика, "
            "проведение менеджером или автоматически по документу"
        ),
        "to_unf": "Документ.ПоступлениеТоваровУслуг (переключатель «поступления»)",
        "to_diadoc": "Входящий УПД: титул покупателя подписывается после проведения поступления",
        "to_gis_mt": "Коды из УПД поставщика регистрируются при проведении",
        "confirmed_by": "УНФ: номер и проведение; Диадок: подписанный титул",
        "gaps": [
            "Приход без договора, цены или единицы измерения не принимается УНФ",
            "Технический приход под реализацию в УНФ не уходит, пока не заменён настоящим",
        ],
    },
    {
        "key": "supplier_receipt_correction",
        "title": "Корректировка поступления (УКД поставщика)",
        "entity_types": [],
        "created_in": "Диадок: входящий УКД поставщика → корректировка поступления",
        "to_unf": "Нет: событие для УНФ не создаётся",
        "to_diadoc": "Входящий УКД: принять или отказать",
        "to_gis_mt": "Уменьшение поступления с кодами — только вручную",
        "confirmed_by": "Диадок: статус документооборота",
        "gaps": ["Изменение прихода не доходит до УНФ"],
    },
    {
        "key": "stock_document",
        "title": "Оприходование и списание",
        "entity_types": ["stock_document"],
        "created_in": "DragonZap: ручное оприходование или списание, инвентаризация",
        "to_unf": "Документ.ОприходованиеТоваров / Документ.СписаниеЗапасов",
        "to_diadoc": "Не передаётся: ЭДО для внутренних операций нет",
        "to_gis_mt": "Нет автоматической передачи; по маркированному товару — вручную",
        "confirmed_by": "УНФ: номер и проведение",
        "gaps": ["Перемещения между складами и производство в УНФ не передаются"],
    },
    {
        "key": "customer_return",
        "title": "Возврат от покупателя",
        "entity_types": ["customer_return"],
        "created_in": "DragonZap: возврат клиента с приёмкой на склад",
        "to_unf": "Документ.ВозвратТоваровОтПокупателя (переключатель «возвраты»)",
        "to_diadoc": "Исходящий УКД на строку исходной отгрузки",
        "to_gis_mt": "Коды возвращаются в учёт по скану конкретного экземпляра",
        "confirmed_by": "УНФ: проведение; Диадок: УКД подписан покупателем",
        "gaps": [],
    },
    {
        "key": "supplier_return",
        "title": "Возврат поставщику",
        "entity_types": ["supplier_return"],
        "created_in": "DragonZap: возврат поставщику со склада",
        "to_unf": "Документ.ВозвратТоваровПоставщику (переключатель «возвраты»)",
        "to_diadoc": (
            "Немаркированный — свой документ; маркированный — УКД должен прийти от поставщика"
        ),
        "to_gis_mt": "Коды списываются по строке исходного поступления",
        "confirmed_by": "УНФ: проведение; Диадок: ответ поставщика",
        "gaps": ["Маркированный возврат поставщику своим УКД не отправляется"],
    },
    {
        "key": "customer_order",
        "title": "Заказ клиента",
        "entity_types": ["customer_order"],
        "created_in": "DragonZap: импорт заказа из почты, Part-Soft или вручную",
        "to_unf": "Документ.ЗаказКлиента (переключатель «заказы клиентов»)",
        "to_diadoc": "Нет",
        "to_gis_mt": "Нет",
        "confirmed_by": "УНФ: проведение",
        "gaps": [],
    },
    {
        "key": "supplier_order",
        "title": "Заказ поставщику",
        "entity_types": ["supplier_order"],
        "created_in": "DragonZap: автоматическое формирование и отправка по отсечкам",
        "to_unf": "Документ.ЗаказПоставщику (переключатель «заказы поставщикам»)",
        "to_diadoc": "Нет",
        "to_gis_mt": "Нет",
        "confirmed_by": "УНФ: проведение",
        "gaps": [],
    },
]

_EXPORTABLE = tuple(_EVENT_OBJECT_TYPES) + ("stock_document",)


def current_unf_answer():
    return and_(
        OneCExchangeEvent.ed_unf_received_at.is_not(None),
        or_(
            OneCExchangeEvent.ed_sent_at.is_(None),
            OneCExchangeEvent.ed_unf_received_at >= OneCExchangeEvent.ed_sent_at,
        ),
    )


def _stage_expression():
    return case(
        (OneCExchangeEvent.ed_excluded_at.is_not(None), "quarantine"),
        (
            and_(
                OneCExchangeEvent.ed_message_no.is_(None),
                OneCExchangeEvent.ed_last_error.is_not(None),
            ),
            "error",
        ),
        (OneCExchangeEvent.ed_message_no.is_(None), "queued"),
        (OneCExchangeEvent.ed_transport_confirmed_at.is_(None), "sent"),
        (~current_unf_answer(), "read"),
        (OneCExchangeEvent.ed_unf_posted.is_(True), "posted"),
        (OneCExchangeEvent.ed_unf_posted.is_(False), "unposted"),
        (OneCExchangeEvent.ed_unf_received_at.is_not(None), "created"),
        else_="read",
    )


def event_stage(event: OneCExchangeEvent) -> dict[str, Any]:
    """Стадии одного события: доставлен, создан, проведён — каждая отдельно.

    ``None`` значит «не подтверждено»: УНФ приняла сообщение, но о документе
    ничего не сообщила.
    """
    delivered = event.ed_transport_confirmed_at is not None
    answered = delivered and event.ed_unf_received_at is not None and (
        event.ed_sent_at is None or event.ed_unf_received_at >= event.ed_sent_at
    )
    if event.ed_excluded_at is not None:
        name = "quarantine"
    elif event.ed_message_no is None:
        name = "error" if event.ed_last_error else "queued"
    elif event.ed_transport_confirmed_at is None:
        name = "sent"
    elif not answered:
        name = "read"
    elif event.ed_unf_posted is True:
        name = "posted"
    elif event.ed_unf_posted is False:
        name = "unposted"
    else:
        name = "created"
    return {
        "stage": name,
        "title": STAGE_TITLES[name],
        "delivered": delivered,
        "created": True if answered else (None if delivered else False),
        "posted": event.ed_unf_posted if answered else (None if delivered else False),
    }


async def stage_counts(session: AsyncSession) -> dict[str, dict[str, int]]:
    """Число документов по стадиям: по последнему событию каждого документа."""
    latest = (
        select(func.max(OneCExchangeEvent.id))
        .where(
            OneCExchangeEvent.event_type.in_(("posted", "cancelled")),
            OneCExchangeEvent.entity_type.in_(_EXPORTABLE),
        )
        .group_by(OneCExchangeEvent.entity_type, OneCExchangeEvent.entity_id)
    )
    stage = _stage_expression().label("stage")
    rows = (
        await session.execute(
            select(OneCExchangeEvent.entity_type, stage, func.count())
            .where(OneCExchangeEvent.id.in_(latest))
            .group_by(OneCExchangeEvent.entity_type, stage)
        )
    ).all()
    result: dict[str, dict[str, int]] = {}
    for entity_type, stage_name, count in rows:
        result.setdefault(entity_type, {name: 0 for name in STAGES})[stage_name] = int(count)
    return result


async def documents_without_event(session: AsyncSession) -> dict[str, int]:
    """Проведённые документы, для которых в обмене нет события вообще."""

    async def missing(model: Any, entity_type: str, ready: Any) -> int:
        has_event = and_(
            OneCExchangeEvent.entity_type == entity_type,
            OneCExchangeEvent.entity_id == model.id,
            OneCExchangeEvent.event_type == EVENT_POSTED,
        )
        return int(
            await session.scalar(
                select(func.count(model.id))
                .outerjoin(OneCExchangeEvent, has_event)
                .where(ready, OneCExchangeEvent.id.is_(None))
            )
            or 0
        )

    return {
        ENTITY_RECEIPT: await missing(
            SupplierReceipt, ENTITY_RECEIPT, SupplierReceipt.posted_at.is_not(None)
        ),
        ENTITY_SHIPMENT: await missing(ShipmentDocument, ENTITY_SHIPMENT, exchangeable_shipment()),
        ENTITY_SUPPLIER_RETURN: await missing(
            ReturnToSupplier,
            ENTITY_SUPPLIER_RETURN,
            ReturnToSupplier.status.in_(
                (ReturnDocumentStatus.SHIPPED, ReturnDocumentStatus.CONFIRMED)
            ),
        ),
    }


async def build_document_map(session: AsyncSession) -> dict[str, Any]:
    counts = await stage_counts(session)
    missing = await documents_without_event(session)
    items = []
    for entry in DOCUMENT_MAP:
        stages = {name: 0 for name in STAGES}
        without_event = 0
        for entity_type in entry["entity_types"]:
            for name, value in counts.get(entity_type, {}).items():
                stages[name] += value
            without_event += missing.get(entity_type, 0)
        items.append(
            {
                **entry,
                "stages": stages,
                "without_event": without_event,
                "exportable": bool(set(entry["entity_types"]) & set(_EXPORTABLE)),
            }
        )
    return {"stage_titles": STAGE_TITLES, "items": items}

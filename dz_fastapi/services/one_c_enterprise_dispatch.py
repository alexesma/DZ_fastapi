"""Conservative automatic EnterpriseData dispatch and transport tracking.

The UNF ``ReceivedNo`` proves only that a message was read.  Posting is a
separate accounting result and must never be inferred from that number.
"""

from __future__ import annotations

import asyncio
import logging
import re
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any
from xml.etree import ElementTree as ET

from sqlalchemy import and_, case, exists, func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.inventory import (
    LotSourceType,
    ReturnDocumentStatus,
    ReturnFromCustomer,
    ReturnToSupplier,
    ShipmentDocument,
    StockDocument,
    StockDocumentItem,
    StockLot,
    StockMovement,
)
from dz_fastapi.models.one_c import OneCEnterpriseConfig, OneCExchangeEvent
from dz_fastapi.models.ozon import OzonFulfillment, OzonRecord
from dz_fastapi.models.partner import (
    CUSTOMER_ORDER_STATUS,
    SUPPLIER_ORDER_STATUS,
    ClientContract,
    Customer,
    CustomerOrder,
    Provider,
    SupplierOrder,
    SupplierOrderItem,
    SupplierReceipt,
    SupplierReceiptItem,
)
from dz_fastapi.models.settings import CompanyProfile
from dz_fastapi.services.diadoc_shipment_posting import (
    exchangeable_shipment,
    is_exchangeable_shipment,
)
from dz_fastapi.services.one_c_enterprise_data import get_exchange_status, send_body_message
from dz_fastapi.services.one_c_enterprise_data_export import DATA_NS, event_body_objects
from dz_fastapi.services.one_c_mapping_check import (
    check_payload,
    check_purchase_cost,
    format_errors,
    summarize,
)
from dz_fastapi.services.one_c_odata_reconcile import (
    existing_customer_contract,
    expected_from_objects,
    resolve_payload_catalogs,
)
from dz_fastapi.services.one_c_odata_revision import (
    UNF_ERROR_PREFIX,
    document_collection,
    queue_revision,
    revision_filter,
    revisions_enabled,
)
from dz_fastapi.services.one_c_odata_write import odata_write_filter
from dz_fastapi.services.one_c_opening_balance import OPENING_REASON
from dz_fastapi.services.one_c_outbox import (
    ENTITY_CUSTOMER_ORDER,
    ENTITY_CUSTOMER_RETURN,
    ENTITY_RECEIPT,
    ENTITY_SHIPMENT,
    ENTITY_STOCK_DOCUMENT,
    ENTITY_SUPPLIER_ORDER,
    ENTITY_SUPPLIER_RETURN,
    EVENT_CANCELLED,
    EVENT_POSTED,
    build_customer_order_snapshot,
    build_receipt_snapshot,
    build_return_snapshot,
    build_shipment_snapshot,
    build_stock_document_snapshot,
    build_supplier_order_snapshot,
    enqueue_one_c_event,
    event_can_be_rebuilt,
    latest_exchange_event,
    resolve_snapshot_nomenclature,
)
from dz_fastapi.services.one_c_production_dependencies import (
    outstanding_production_dependencies,
    production_wait_reason,
)
from dz_fastapi.services.one_c_technical_receipts import (
    current_technical_payload,
    sync_technical_receipts,
    technical_receipt_id,
)

logger = logging.getLogger("dz_fastapi")
_EVENT_ID_RE = re.compile(r"\bevent(?:\s+|:)(\d+)\s*$")
_LOST_LOOKBACK = timedelta(days=7)
_EVENT_IDS_RE = re.compile(r"\bevents:([0-9,]+)\s*$")
_DISPATCH_LOCK_KEY = 148_271_002
_MAX_BATCH_SIZE = 50
_MAX_CANDIDATE_SCAN = 500
ACTIVATION_MODES = {"new", "resume", "history"}

PLACEHOLDER_CONTRACT_PREFIX = "ТЕСТОВЫЙ договор DragonZap — заменить"
PLACEHOLDER_CONTRACT_DATE = date(2020, 1, 1)
FULLY_REJECTED_ORDER_REASON = "Все позиции заказа отклонены; к исполнению ничего не принято"


class FullyRejectedOrder(ValueError):
    """A rejected order has no accounting document to export."""


async def customer_contract_data(session: AsyncSession, customer: Customer) -> dict:
    data = {
        "name": customer.one_c_contract_name,
        "number": customer.one_c_contract_number,
        "date": customer.one_c_contract_date,
        "guid": customer.one_c_contract_guid,
    }
    if data["guid"] or data["name"] or data["number"]:
        return data
    contracts = (await session.scalars(
        select(ClientContract).where(
            ClientContract.client_id == customer.id, ClientContract.role == "customer",
            ClientContract.is_active.is_(True), ClientContract.is_main.is_(True),
        ).limit(2)
    )).all()
    if len(contracts) != 1:
        return data
    contract = contracts[0]
    return {
        "name": contract.name or contract.label,
        "number": contract.number,
        "date": contract.contract_date,
        "guid": contract.one_c_guid,
    }


def has_one_c_contract(provider: Provider) -> bool:
    return bool(
        provider.one_c_contract_guid
        or (
            provider.one_c_contract_name
            and provider.one_c_contract_number
            and provider.one_c_contract_date
        )
    )


def ensure_provider_contract(provider: Provider) -> bool:
    """Поставщику без договора УНФ ставит договор-заглушку.

    Поставщики, заведённые автоматически (из прайсов и писем), договора не
    имеют, и документ по ним в УНФ не уйдёт. Заглушка снимает блокировку на
    время тестов; в отчёте обмена такие поставщики подсвечены «заменить», и до
    боевого режима договор нужно заменить настоящим. Возвращает True, если
    заглушка поставлена сейчас.
    """
    if has_one_c_contract(provider):
        return False
    provider.one_c_contract_name = f"{PLACEHOLDER_CONTRACT_PREFIX} ({provider.name})"[:255]
    provider.one_c_contract_number = f"TEST-DZ-2020-{provider.id}"
    provider.one_c_contract_date = PLACEHOLDER_CONTRACT_DATE
    logger.warning(
        "Provider %s (%s) had no UNF contract: placeholder contract assigned",
        provider.id,
        provider.name,
    )
    return True


def config_data(config: OneCEnterpriseConfig | None) -> dict[str, Any]:
    return {
        "enabled": bool(config.enabled) if config else False,
        "send_receipts": bool(config.send_receipts) if config else True,
        "send_shipments": bool(config.send_shipments) if config else False,
        "send_customer_orders": bool(config.send_customer_orders) if config else False,
        "send_supplier_orders": bool(config.send_supplier_orders) if config else False,
        "send_returns": bool(config.send_returns) if config else False,
        "send_stock_documents": bool(config.send_stock_documents) if config else False,
        "batch_size": config.batch_size if config else 1,
        "first_event_id": config.first_event_id if config else None,
        "activation_mode": config.activation_mode if config else "new",
    }


async def set_config(
    session: AsyncSession,
    *,
    enabled: bool,
    send_receipts: bool,
    send_shipments: bool,
    send_customer_orders: bool = False,
    send_supplier_orders: bool = False,
    send_returns: bool = False,
    send_stock_documents: bool = False,
    include_history: bool = False,
    activation_mode: str | None = None,
    batch_size: int | None = None,
) -> OneCEnterpriseConfig:
    """Configure dispatch with an explicit, repeatable activation boundary."""
    if batch_size is not None and not 1 <= batch_size <= _MAX_BATCH_SIZE:
        raise ValueError("Размер партии EnterpriseData должен быть от 1 до 50")
    mode = activation_mode or ("history" if include_history else "new")
    if mode not in ACTIVATION_MODES:
        raise ValueError("Режим запуска должен быть new, resume или history")
    config = await session.get(OneCEnterpriseConfig, 1, with_for_update=True)
    if config is None:
        config = OneCEnterpriseConfig(id=1)
        session.add(config)
    if enabled and not config.enabled:
        if mode in {"history", "resume"}:
            audit = await history_audit(session)
            selected_gaps = []
            if send_receipts:
                if audit["posted_receipts"]["without_event"]:
                    selected_gaps.append("не подготовлены все поступления")
                if audit["providers_missing_contract"]:
                    selected_gaps.append("не заполнены договоры поставщиков")
                if audit["suspicious_auto_receipt_count"]:
                    selected_gaps.append("есть поступления с аномальным количеством")
                if audit["missing_price_receipt_count"]:
                    selected_gaps.append("есть поступления без цены")
            if send_shipments and audit["posted_shipments"]["without_event"]:
                selected_gaps.append("не подготовлены все реализации")
            additional = audit["additional_documents"]
            if send_customer_orders and additional["customer_orders"]["without_event"]:
                selected_gaps.append("не подготовлены все заказы клиентов")
            if send_supplier_orders and additional["supplier_orders"]["without_event"]:
                selected_gaps.append("не подготовлены все заказы поставщикам")
            if send_returns and (
                additional["customer_returns"]["without_event"]
                or additional["supplier_returns"]["without_event"]
            ):
                selected_gaps.append("не подготовлены все возвраты")
            if send_stock_documents and additional["stock_documents"]["without_event"]:
                selected_gaps.append("не подготовлены все складские документы")
            if selected_gaps:
                raise ValueError("История не готова: " + "; ".join(selected_gaps))
        if mode == "history":
            config.first_event_id = 1
        elif mode == "new":
            last_id = await session.scalar(select(func.max(OneCExchangeEvent.id))) or 0
            config.first_event_id = last_id + 1
            if send_stock_documents:
                # Неотправленные начальные остатки должны уйти первыми.
                pending_opening = await session.scalar(
                    select(func.min(OneCExchangeEvent.id))
                    .join(
                        StockDocument,
                        and_(
                            StockDocument.id == OneCExchangeEvent.entity_id,
                            OneCExchangeEvent.entity_type == ENTITY_STOCK_DOCUMENT,
                        ),
                    )
                    .where(
                        StockDocument.reason == OPENING_REASON,
                        OneCExchangeEvent.ed_message_no.is_(None),
                    )
                )
                if pending_opening:
                    config.first_event_id = min(config.first_event_id, pending_opening)
        elif config.first_event_id is None:
            last_id = await session.scalar(select(func.max(OneCExchangeEvent.id))) or 0
            config.first_event_id = last_id + 1
    config.enabled = enabled
    config.send_receipts = send_receipts
    config.send_shipments = send_shipments
    config.send_customer_orders = send_customer_orders
    config.send_supplier_orders = send_supplier_orders
    config.send_returns = send_returns
    config.send_stock_documents = send_stock_documents
    config.activation_mode = mode
    if batch_size is not None:
        config.batch_size = batch_size
    config.updated_at = now_moscow()
    await session.flush()
    return config


def _event_ids(body: dict[str, Any] | None) -> list[int]:
    if not body:
        return []
    description = str(body.get("description") or "")
    batch = _EVENT_IDS_RE.search(description)
    if batch:
        return [int(value) for value in batch.group(1).split(",") if value]
    match = _EVENT_ID_RE.search(description)
    return [int(match.group(1))] if match else []


async def reconcile_transport(
    session: AsyncSession,
    transport: dict[str, Any],
) -> list[int]:
    """Recover DB tracking even after a crash between FTP write and DB commit."""
    changed: list[int] = []
    for field_name, confirmed in (("pending_body", False), ("last_confirmed_body", True)):
        body = transport.get(field_name)
        event_ids = _event_ids(body)
        if not event_ids:
            continue
        message_no = int(body["message_no"])
        for event_id in event_ids:
            event = await session.get(OneCExchangeEvent, event_id)
            if event is None:
                logger.error("EnterpriseData message refers to missing event %s", event_id)
                continue
            if revisions_enabled() and (event.payload or {}).get("unf_revision"):
                continue
            if event.ed_message_no is not None and event.ed_message_no != message_no:
                logger.error(
                    "EnterpriseData event %s has message %s, FTP says %s",
                    event_id,
                    event.ed_message_no,
                    message_no,
                )
                continue
            event.ed_message_no = message_no
            if event.ed_sent_at is None and body.get("sent_at"):
                event.ed_sent_at = datetime.fromisoformat(body["sent_at"])
            if confirmed and event.ed_transport_confirmed_at is None:
                event.ed_transport_confirmed_at = datetime.fromisoformat(
                    body.get("transport_confirmed_at") or now_moscow().isoformat()
                )
            event.ed_last_error = None
            if event_id not in changed:
                changed.append(event_id)
    await session.flush()
    return changed


def _company_payload(profile: CompanyProfile) -> dict[str, Any]:
    return {
        "short_name": profile.short_name,
        "full_name": profile.full_name,
        "inn": profile.inn,
        "kpp": profile.kpp,
        "is_individual_entrepreneur": profile.is_individual_entrepreneur,
        "vat_payer": profile.vat_payer,
    }


async def _company(session: AsyncSession, profile_id: int | None = None) -> dict[str, Any]:
    """Реквизиты организации: основной или дополнительной (ИП продавца Ozon)."""
    query = select(CompanyProfile)
    if profile_id is None:
        query = query.where(CompanyProfile.ozon_account_id.is_(None))
    else:
        query = query.where(CompanyProfile.id == profile_id)
    profile = (await session.execute(query.order_by(CompanyProfile.id))).scalars().first()
    if profile is None:
        raise ValueError("Не заполнены реквизиты организации")
    return _company_payload(profile)


async def event_company_id(session: AsyncSession, event: OneCExchangeEvent) -> int | None:
    """id организации документа: ИП для Ozon и клиентов ИП, иначе None (основная)."""
    shipment_id = None
    order_id = None
    if event.entity_type == ENTITY_SHIPMENT:
        shipment_id = event.entity_id
    elif event.entity_type == ENTITY_CUSTOMER_ORDER:
        order_id = event.entity_id
    elif event.entity_type == ENTITY_CUSTOMER_RETURN:
        shipment_id = await session.scalar(
            select(ReturnFromCustomer.shipment_document_id).where(
                ReturnFromCustomer.id == event.entity_id
            )
        )
    else:
        return None
    link = select(OzonRecord.account_id).join(
        OzonFulfillment, OzonFulfillment.record_id == OzonRecord.id
    )
    if shipment_id is not None:
        link = link.where(OzonFulfillment.shipment_id == shipment_id)
    else:
        link = link.where(OzonFulfillment.order_id == order_id)
    account = await session.scalar(link.limit(1))
    if account is not None:
        return await session.scalar(
            select(CompanyProfile.id).where(CompanyProfile.ozon_account_id == account)
        )
    model = ShipmentDocument if shipment_id is not None else CustomerOrder
    return await session.scalar(
        select(Customer.company_profile_id)
        .join(model, model.customer_id == Customer.id)
        .where(model.id == (shipment_id if shipment_id is not None else order_id))
    )


async def _shipment_payload(
    session: AsyncSession,
    event: OneCExchangeEvent,
    shipment: ShipmentDocument,
) -> dict:
    """Реализация с текущим договором клиента и ссылкой на его заказ в УНФ."""
    payload = dict(event.payload)
    if shipment.source_diadoc_document_id is not None:
        if shipment.import_review:
            raise ValueError("В реализации есть несопоставленные строки УПД")
        # Старые pending-события не содержат фактических кодов из складских списаний.
        if event_can_be_rebuilt(event):
            payload = await build_shipment_snapshot(session, shipment.id)
    if (event.payload or {}).get("unf_numbering"):
        payload["unf_numbering"] = True
        payload["accounting_number"] = event.payload.get("accounting_number")
        if event.ed_unf_ref:
            payload["_unf_ref"] = event.ed_unf_ref
    elif shipment.number_assigned_at is not None:
        payload["accounting_number"] = shipment.doc_number
    party = dict(payload.get("customer") or {})
    customer = await session.get(Customer, party.get("id")) if party.get("id") else None
    if customer is not None:
        party["one_c_contract"] = await customer_contract_data(session, customer)
        payload["customer"] = party
    # На заказ ссылаемся, только если он уже ушёл в УНФ: иначе документ
    # сослался бы на объект, которого там нет.
    if shipment.customer_order_id:
        order_event = await session.scalar(
            select(OneCExchangeEvent)
            .where(
                OneCExchangeEvent.entity_type == ENTITY_CUSTOMER_ORDER,
                OneCExchangeEvent.entity_id == shipment.customer_order_id,
                OneCExchangeEvent.event_type == EVENT_POSTED,
                or_(OneCExchangeEvent.ed_message_no.is_not(None),
                    OneCExchangeEvent.payload["unf_origin"].as_boolean().is_(True)),
            )
            .order_by(OneCExchangeEvent.id.desc())
            .limit(1)
        )
        if order_event is not None:
            order_payload = order_event.payload or {}
            payload["customer_order"] = {
                "document_id": shipment.customer_order_id,
                "_unf_ref": order_event.ed_unf_ref,
                "accounting_number": order_event.ed_unf_number,
                "document_date": order_payload.get("document_date")
                or order_payload.get("created_at"),
            }
    return payload


async def _build_current_payload(
    session: AsyncSession,
    event: OneCExchangeEvent,
    *,
    repair_receipt: bool = True,
) -> dict:
    if event.entity_type == ENTITY_RECEIPT:
        receipt = await session.get(SupplierReceipt, event.entity_id)
        if receipt is None:
            raise ValueError("Поступление удалено")
        if event.event_type == EVENT_POSTED and receipt.posted_at is None:
            raise ValueError("Поступление больше не проведено")
        if event.event_type == EVENT_CANCELLED:
            return event.payload
        if receipt.supplier_order_id and (receipt.comment or "").startswith(
            "Авто-черновик поступления из ответа поставщика"
        ):
            ordered_qty = await session.scalar(
                select(func.sum(SupplierOrderItem.quantity)).where(
                    SupplierOrderItem.supplier_order_id == receipt.supplier_order_id
                )
            )
            received_qty = sum(
                Decimal(str(item.get("quantity") or 0)) for item in event.payload.get("items") or []
            )
            if ordered_qty and received_qty > 10 * ordered_qty:
                raise ValueError(
                    f"Поступление №{receipt.id}: {received_qty} шт. против "
                    f"{ordered_qty} шт. в заказе поставщику №{receipt.supplier_order_id}; "
                    "проверьте авто-черновик и исходное письмо"
                )
        party = event.payload.get("provider") or {}
        provider = await session.get(Provider, receipt.provider_id) if receipt.provider_id else None
        if provider is None:
            raise ValueError("Поставщик поступления не найден")
        if receipt.contract_id is not None:
            contract = await session.get(ClientContract, receipt.contract_id)
            if contract is None or contract.client_id != provider.id or contract.role != "supplier":
                raise ValueError(f"В поступлении №{receipt.id} указан договор другого контрагента")
            matches_main = (
                contract.number == provider.one_c_contract_number
                and contract.contract_date == provider.one_c_contract_date
            )
            contract_data = {
                "id": contract.id,
                "name": contract.name or contract.label,
                "number": contract.number,
                "date": contract.contract_date,
                "guid": contract.one_c_guid
                or (provider.one_c_contract_guid if matches_main else None),
            }
        else:
            if ensure_provider_contract(provider):
                session.add(provider)
                await session.flush()
            contract_data = {
                "name": provider.one_c_contract_name,
                "number": provider.one_c_contract_number,
                "date": provider.one_c_contract_date,
                "guid": provider.one_c_contract_guid,
            }
        if repair_receipt:
            from dz_fastapi.services.inventory_stock import ensure_posted_receipt_stock

            await ensure_posted_receipt_stock(session, receipt_id=int(receipt.id))
            await session.flush()
        current = await build_receipt_snapshot(session, int(receipt.id))
        # Supplier documents may include rejected lines with zero received quantity.
        # They do not represent a warehouse receipt; negative quantities still fail validation.
        accepted_items = [item for item in current["items"] if item["quantity"] != 0]
        if current["items"] and not accepted_items:
            raise ValueError(f"Поступление №{receipt.id}: нет фактически принятых товаров")
        current["items"] = accepted_items
        current = await resolve_snapshot_nomenclature(session, current)
        return {
            **current,
            "provider": {
                **(current.get("provider") or party),
                "one_c_contract": contract_data,
            },
        }
    if event.entity_type == ENTITY_SHIPMENT:
        shipment = await session.get(ShipmentDocument, event.entity_id)
        if shipment is None:
            raise ValueError("Реализация удалена")
        if event.event_type == EVENT_POSTED and not is_exchangeable_shipment(shipment):
            raise ValueError("Реализация больше не проведена")
        if event.event_type == EVENT_CANCELLED:
            return event.payload
        return await _shipment_payload(session, event, shipment)
    if event.entity_type == ENTITY_CUSTOMER_ORDER:
        if event.event_type == EVENT_CANCELLED:
            return event.payload
        order = await session.get(CustomerOrder, event.entity_id)
        if (order is not None and order.deleted_at is not None
                and event.ed_sent_at is None and event.ed_unf_ref is None):
            # Удалён раньше, чем ушёл в УНФ, — отправлять нечего.
            raise FullyRejectedOrder("Заказ клиента удалён до первой отправки в УНФ")
        if order is None or order.deleted_at is not None or order.status not in {
            CUSTOMER_ORDER_STATUS.PROCESSED,
            CUSTOMER_ORDER_STATUS.SENT,
        }:
            raise ValueError("Заказ клиента не готов к передаче в УНФ")
        customer = await session.get(Customer, order.customer_id)
        if customer is None:
            raise ValueError(f"Покупатель заказа №{order.id} не найден")
        current = await build_customer_order_snapshot(session, order.id, accepted_only=True)
        if current["fully_rejected"]:
            raise FullyRejectedOrder(FULLY_REJECTED_ORDER_REASON)
        current = await resolve_snapshot_nomenclature(session, current)
        contract = await customer_contract_data(session, customer)
        if not (contract["guid"] or contract["name"] or contract["number"]):
            try:
                company = await _company(session, await event_company_id(session, event))
            except ValueError:
                company = None
            if company:
                contract = await existing_customer_contract(session, current["customer"], company)
            if not (contract.get("guid") or contract.get("name") or contract.get("number")):
                raise ValueError(
                    f"У покупателя заказа №{order.id} не задан основной договор для УНФ"
                )
        return {
            **event.payload,
            "items": current.get("items") or [],
            "customer": {
                **current["customer"],
                "one_c_contract": contract,
            },
        }
    if event.entity_type == ENTITY_SUPPLIER_ORDER:
        if event.event_type == EVENT_CANCELLED:
            return event.payload
        order = await session.get(SupplierOrder, event.entity_id)
        if order is None or order.status != SUPPLIER_ORDER_STATUS.SENT:
            raise ValueError("Заказ поставщику не отправлен")
        provider = await session.get(Provider, order.provider_id)
        if provider is None:
            raise ValueError("Поставщик заказа не найден")
        if ensure_provider_contract(provider):
            session.add(provider)
            await session.flush()
        return await resolve_snapshot_nomenclature(session, {
            **event.payload,
            "provider": {
                **(event.payload.get("provider") or {}),
                "one_c_contract": {
                    "name": provider.one_c_contract_name,
                    "number": provider.one_c_contract_number,
                    "date": provider.one_c_contract_date,
                    "guid": provider.one_c_contract_guid,
                },
            },
        })
    if event.entity_type in {ENTITY_CUSTOMER_RETURN, ENTITY_SUPPLIER_RETURN}:
        if event.event_type == EVENT_CANCELLED:
            return event.payload
        model = (
            ReturnFromCustomer if event.entity_type == ENTITY_CUSTOMER_RETURN else ReturnToSupplier
        )
        document = await session.get(model, event.entity_id)
        if document is not None and document.source_one_c:
            raise ValueError("Возврат создан в УНФ и уже зарегистрирован там")
        if document is None or document.status not in {
            ReturnDocumentStatus.SHIPPED,
            ReturnDocumentStatus.CONFIRMED,
        }:
            raise ValueError("Возврат ещё не отгружен/принят")
        if (event.entity_type == ENTITY_CUSTOMER_RETURN
                and document.source_kind == "ozon_fbs"
                and document.status != ReturnDocumentStatus.CONFIRMED):
            raise ValueError("Возврат Ozon ещё не принят на склад")
        payload = dict(event.payload)
        if event.entity_type == ENTITY_CUSTOMER_RETURN:
            customer = await session.get(Customer, document.customer_id)
            if customer is not None:
                payload["customer"] = {**payload.get("customer", {}),
                                       "one_c_contract": await customer_contract_data(
                                           session, customer
                                       )}
        else:
            provider = await session.get(Provider, document.provider_id)
            if provider is not None:
                if ensure_provider_contract(provider):
                    await session.flush()
                payload["provider"] = {**payload.get("provider", {}), "one_c_contract": {
                    "name": provider.one_c_contract_name, "number": provider.one_c_contract_number,
                    "date": provider.one_c_contract_date, "guid": provider.one_c_contract_guid,
                }}
        return payload
    if event.entity_type == ENTITY_STOCK_DOCUMENT:
        receipt_id = technical_receipt_id(event.entity_type, event.entity_id)
        if receipt_id is not None:
            return await current_technical_payload(session, event, receipt_id)
        document = await session.get(StockDocument, event.entity_id)
        if document is None:
            raise ValueError("Складской документ удалён")
        if event.event_type == EVENT_POSTED and document.status != "posted":
            raise ValueError("Складской документ больше не проведён")
        return event.payload
    raise ValueError("Тип документа не поддерживается EnterpriseData")


async def _current_payload(
    session: AsyncSession, event: OneCExchangeEvent, *, repair_receipt: bool = True
) -> dict:
    if (event.payload or {}).get("unf_origin"):
        raise ValueError("Документ создан в УНФ и уже зарегистрирован там")
    payload = await _build_current_payload(session, event, repair_receipt=repair_receipt)
    if (event.payload or {}).get("unf_numbering"):
        payload = {**payload, "unf_numbering": True,
                   "accounting_number": event.payload.get("accounting_number"),
                   "_unf_ref": event.payload.get("_unf_ref")}
        if event.event_type == EVENT_CANCELLED and not payload["accounting_number"]:
            raise ValueError("Для отмены сначала требуется номер документа из УНФ")
    if (event.payload or {}).get("barter_marker"):
        payload = {**payload, "barter_marker": event.payload["barter_marker"]}
    if event.ed_unf_ref:
        payload = {**payload, "_unf_ref": event.ed_unf_ref}
    return payload


def _ready_customer_return():
    return and_(ReturnFromCustomer.source_one_c.is_(False), or_(
        ReturnFromCustomer.status == ReturnDocumentStatus.CONFIRMED,
        and_(
            ReturnFromCustomer.status == ReturnDocumentStatus.SHIPPED,
            ReturnFromCustomer.source_kind.is_distinct_from("ozon_fbs"),
        ),
    ))


async def current_event_payload(
    session: AsyncSession,
    event: OneCExchangeEvent,
    *,
    repair_receipt: bool = True,
) -> dict:
    """Build the current EnterpriseData payload for manual and automatic sends.

    Preview callers can disable receipt repair to validate XML without changing
    stock. A real send keeps repair enabled so historical document-only rows are
    linked to catalogue cards exactly once before export.
    """
    return await _current_payload(
        session,
        event,
        repair_receipt=repair_receipt,
    )


async def recheck_enterprise_preparation_errors(
    session: AsyncSession, *, after_id: int = 0, limit: int = 50, apply: bool = False,
    retry_before: datetime | None = None, entity_types: list[str] | None = None,
    first_event_id: int = 1, event_id: int | None = None,
) -> dict[str, Any]:
    """Revalidate only previously blocked and never sent documents."""
    retry_scope = [OneCExchangeEvent.id >= first_event_id, latest_exchange_event()]
    if event_id is not None:
        retry_scope.append(OneCExchangeEvent.id == event_id)
    elif revisions_enabled():
        # UNF refused the change: repeating it unattended would unpost and repost in a loop.
        retry_scope.append(~and_(
            revision_filter(),
            func.coalesce(OneCExchangeEvent.ed_last_error, "").startswith(UNF_ERROR_PREFIX),
        ))
    if retry_before is not None:
        retry_scope.append(OneCExchangeEvent.updated_at <= retry_before)
    ordering = (OneCExchangeEvent.updated_at, OneCExchangeEvent.id) if retry_before else (
        OneCExchangeEvent.id,
    )
    if entity_types is None:
        entity_types = [ENTITY_CUSTOMER_ORDER, ENTITY_RECEIPT]
    events = (await session.scalars(
        select(OneCExchangeEvent)
        .where(
            *retry_scope,
            OneCExchangeEvent.id > after_id,
            OneCExchangeEvent.entity_type.in_(entity_types),
            OneCExchangeEvent.event_type.in_((EVENT_POSTED, EVENT_CANCELLED)),
            OneCExchangeEvent.ed_last_error.is_not(None),
            OneCExchangeEvent.ed_message_no.is_(None),
            OneCExchangeEvent.ed_sent_at.is_(None),
            OneCExchangeEvent.ed_transport_confirmed_at.is_(None),
            OneCExchangeEvent.ed_excluded_at.is_(None),
        )
        .order_by(*ordering)
        .limit(limit)
        .with_for_update(of=OneCExchangeEvent, skip_locked=True)
    )).all()
    result: dict[str, Any] = {
        "checked": len(events), "requeued": 0, "excluded": 0, "still_blocked": 0,
        "next_id": events[-1].id if events else None,
    }
    for event in events:
        # Mapping previews may populate legacy provider metadata. Roll those
        # writes back, and persist only the outcome of validation.
        savepoint = await session.begin_nested()
        excluded = False
        error = None
        try:
            company = await _company(session, await event_company_id(session, event))
            payload = await current_event_payload(session, event, repair_receipt=False)
            payload = await resolve_payload_catalogs(session, payload, company)
            provider_contract = (payload.get("provider") or {}).get("one_c_contract") or {}
            if str(provider_contract.get("name") or "").startswith(PLACEHOLDER_CONTRACT_PREFIX):
                raise ValueError(
                    "У поставщика указан тестовый договор УНФ; нужен действующий договор"
                )
            problems = check_payload(event.entity_type, event.event_type, payload, company)
            problems += await check_purchase_cost(session, event.entity_type, payload)
            error = format_errors(problems)
            if not error:
                event_body_objects(event.entity_type, event.event_type, payload, company)
        except FullyRejectedOrder as exc:
            # An order already in UNF is unposted there instead of being excluded.
            if not await session.scalar(select(OneCExchangeEvent.id).where(
                OneCExchangeEvent.id == event.id, revision_filter()
            )):
                excluded, error = True, str(exc)
        except (KeyError, LookupError, TypeError, ValueError) as exc:
            error = str(exc)
        finally:
            await savepoint.rollback()
        if excluded:
            result["excluded"] += 1
            if apply:
                event.ed_excluded_at = now_moscow()
                event.ed_exclusion_reason = error
                event.ed_last_error = None
        elif error:
            result["still_blocked"] += 1
            if apply:
                event.ed_last_error = error
        else:
            result["requeued"] += 1
            if apply:
                event.ed_last_error = None
        if apply:
            event.updated_at = now_moscow()
            await session.flush()
    return result


async def _ensure_configured_events(
    session: AsyncSession, config: OneCEnterpriseConfig, *, limit: int = 100
) -> list[int]:
    """Подхватывает готовые документы, даже если переход создал старый код."""
    specs: list[tuple[Any, str, Any, Any, Any]] = []
    if config.send_customer_orders:
        specs.append(
            (
                CustomerOrder,
                ENTITY_CUSTOMER_ORDER,
                CustomerOrder.received_at,
                CustomerOrder.status.in_(
                    (
                        CUSTOMER_ORDER_STATUS.PROCESSED,
                        CUSTOMER_ORDER_STATUS.SENT,
                    )
                ),
                build_customer_order_snapshot,
            )
        )
    if config.send_supplier_orders:
        specs.append(
            (
                SupplierOrder,
                ENTITY_SUPPLIER_ORDER,
                SupplierOrder.sent_at,
                SupplierOrder.status == SUPPLIER_ORDER_STATUS.SENT,
                build_supplier_order_snapshot,
            )
        )
    if config.send_returns:
        ready_return = ReturnDocumentStatus.SHIPPED, ReturnDocumentStatus.CONFIRMED
        specs.extend(
            (
                (
                    ReturnFromCustomer,
                    ENTITY_CUSTOMER_RETURN,
                    ReturnFromCustomer.doc_date,
                    _ready_customer_return(),
                    lambda current_session, document_id: build_return_snapshot(
                        current_session, return_id=document_id, to_supplier=False
                    ),
                ),
                (
                    ReturnToSupplier,
                    ENTITY_SUPPLIER_RETURN,
                    ReturnToSupplier.doc_date,
                    and_(ReturnToSupplier.source_one_c.is_(False),
                         ReturnToSupplier.status.in_(ready_return)),
                    lambda current_session, document_id: build_return_snapshot(
                        current_session, return_id=document_id, to_supplier=True
                    ),
                ),
            )
        )
    if config.send_stock_documents:
        # Всё, что оприходовано раньше документа начальных остатков, уже в нём.
        opening_cutoff = await session.scalar(
            select(func.min(StockDocument.document_date)).where(
                StockDocument.reason == OPENING_REASON
            )
        )
        stock_ready = StockDocument.status == "posted"
        if opening_cutoff is not None:
            stock_ready = and_(stock_ready, StockDocument.document_date >= opening_cutoff)
        specs.append(
            (
                StockDocument,
                ENTITY_STOCK_DOCUMENT,
                StockDocument.document_date,
                stock_ready,
                build_stock_document_snapshot,
            )
        )
    created: list[int] = []
    if config.send_stock_documents:
        created += await sync_technical_receipts(session)
    for model, entity_type, date_field, ready_filter, builder in specs:
        if len(created) >= limit:
            break
        existing = and_(
            OneCExchangeEvent.entity_type == entity_type,
            OneCExchangeEvent.entity_id == model.id,
            OneCExchangeEvent.event_type == EVENT_POSTED,
        )
        ids = (
            (
                await session.execute(
                    select(model.id)
                    .outerjoin(OneCExchangeEvent, existing)
                    .where(ready_filter, OneCExchangeEvent.id.is_(None))
                    .order_by(date_field, model.id)
                    .limit(limit - len(created))
                )
            )
            .scalars()
            .all()
        )
        for document_id in ids:
            event = await enqueue_one_c_event(
                session,
                entity_type=entity_type,
                entity_id=document_id,
                event_type=EVENT_POSTED,
                payload=await builder(session, document_id),
                ed_only=True,
            )
            created.append(event.id)
    cancellation_specs = []
    if config.send_customer_orders:
        cancellation_specs.append(
            (CustomerOrder, ENTITY_CUSTOMER_ORDER, CustomerOrder.deleted_at.is_not(None))
        )
    if config.send_supplier_orders:
        cancellation_specs.append(
            (
                SupplierOrder,
                ENTITY_SUPPLIER_ORDER,
                SupplierOrder.status == SUPPLIER_ORDER_STATUS.REMOVED,
            )
        )
    if config.send_returns:
        cancellation_specs.extend(
            (
                (
                    ReturnFromCustomer,
                    ENTITY_CUSTOMER_RETURN,
                    ReturnFromCustomer.status == ReturnDocumentStatus.REJECTED,
                ),
                (
                    ReturnToSupplier,
                    ENTITY_SUPPLIER_RETURN,
                    ReturnToSupplier.status == ReturnDocumentStatus.REJECTED,
                ),
            )
        )
    for model, entity_type, cancelled_filter in cancellation_specs:
        if len(created) >= limit:
            break
        has_posted = exists(
            select(OneCExchangeEvent.id).where(
                OneCExchangeEvent.entity_type == entity_type,
                OneCExchangeEvent.entity_id == model.id,
                OneCExchangeEvent.event_type == EVENT_POSTED,
            )
        )
        latest_event_id = (
            select(func.max(OneCExchangeEvent.id))
            .where(
                OneCExchangeEvent.entity_type == entity_type,
                OneCExchangeEvent.entity_id == model.id,
            )
            .correlate(model)
            .scalar_subquery()
        )
        latest_is_cancelled = exists(
            select(OneCExchangeEvent.id).where(
                OneCExchangeEvent.id == latest_event_id,
                OneCExchangeEvent.event_type == EVENT_CANCELLED,
            )
        )
        ids = (
            await session.execute(
                select(model.id)
                .where(cancelled_filter, has_posted, ~latest_is_cancelled)
                .order_by(model.id)
                .limit(limit - len(created))
            )
        ).scalars().all()
        for document_id in ids:
            latest_event = await session.scalar(
                select(OneCExchangeEvent)
                .where(
                    OneCExchangeEvent.entity_type == entity_type,
                    OneCExchangeEvent.entity_id == document_id,
                )
                .order_by(OneCExchangeEvent.id.desc())
                .limit(1)
            )
            if latest_event is not None and latest_event.event_type == EVENT_CANCELLED:
                continue
            posted_event = await session.scalar(
                select(OneCExchangeEvent)
                .where(
                    OneCExchangeEvent.entity_type == entity_type,
                    OneCExchangeEvent.entity_id == document_id,
                    OneCExchangeEvent.event_type == EVENT_POSTED,
                )
                .order_by(OneCExchangeEvent.id.desc())
                .limit(1)
            )
            if posted_event is None:
                continue
            event = await enqueue_one_c_event(
                session,
                entity_type=entity_type,
                entity_id=document_id,
                event_type=EVENT_CANCELLED,
                payload=posted_event.payload,
                ed_only=True,
            )
            created.append(event.id)
    return created


async def lock_enterprise_dispatch(session: AsyncSession) -> None:
    if session.get_bind().dialect.name == "postgresql":
        await session.execute(
            text("SELECT pg_advisory_xact_lock(:key)"), {"key": _DISPATCH_LOCK_KEY}
        )


def enabled_enterprise_entities(config: OneCEnterpriseConfig) -> list[str]:
    configured = (
        (config.send_receipts, (ENTITY_RECEIPT,)),
        (config.send_shipments, (ENTITY_SHIPMENT,)),
        (config.send_customer_orders, (ENTITY_CUSTOMER_ORDER,)),
        (config.send_supplier_orders, (ENTITY_SUPPLIER_ORDER,)),
        (config.send_returns, (ENTITY_CUSTOMER_RETURN, ENTITY_SUPPLIER_RETURN)),
        (config.send_stock_documents, (ENTITY_STOCK_DOCUMENT,)),
    )
    return [entity for enabled, entities in configured if enabled for entity in entities]


async def requeue_lost_events(
    session: AsyncSession, transport: dict[str, Any]
) -> list[int]:
    """Send again the documents whose message was replaced before UNF read it.

    UNF confirms a message by its number, so a confirmed number proves nothing
    about a document that was only in an earlier file under the same number.
    """
    confirmed_no = int(transport.get("peer_confirmed_our_no") or 0)
    if confirmed_no <= 0:
        return []
    in_flight = set(_event_ids(transport.get("pending_body")))
    in_flight |= set(_event_ids(transport.get("last_confirmed_body")))
    events = (await session.scalars(
        select(OneCExchangeEvent).where(
            OneCExchangeEvent.ed_message_no > 0,
            OneCExchangeEvent.ed_message_no <= confirmed_no,
            OneCExchangeEvent.ed_transport_confirmed_at.is_(None),
            OneCExchangeEvent.ed_unf_received_at.is_(None),
            OneCExchangeEvent.ed_excluded_at.is_(None),
            OneCExchangeEvent.ed_sent_at > now_moscow() - _LOST_LOOKBACK,
            ~revision_filter(),
        ).with_for_update(of=OneCExchangeEvent, skip_locked=True)
    )).all()
    lost = [event for event in events if event.id not in in_flight]
    for event in lost:
        event.ed_message_no = None
        event.ed_sent_at = None
        event.ed_last_error = None
    if lost:
        logger.warning("EnterpriseData: documents lost by UNF are queued again: %s",
                       [event.id for event in lost])
        await session.flush()
    return [event.id for event in lost]


async def dispatch_next(
    session: AsyncSession, *, replace_unread: bool = False, skip_confirmed: bool = False
) -> dict[str, Any]:
    """Send one bounded message, after reconciling any prior FTP confirmation."""
    await lock_enterprise_dispatch(session)
    transport = await asyncio.to_thread(get_exchange_status)
    # При замене непрочитанного сообщения его старый файл не сверяем с очередью:
    # иначе события заново привяжутся к устаревшему файлу и пересборки не будет.
    reconcile_view = dict(transport, pending_body=None) if replace_unread else transport
    if skip_confirmed:
        # Уже подтверждённый документ уходит заново: не привязываем его к старому файлу.
        reconcile_view = dict(reconcile_view, last_confirmed_body=None)
    reconciled = await reconcile_transport(session, reconcile_view)
    config = await session.get(OneCEnterpriseConfig, 1)
    result: dict[str, Any] = {
        "reconciled": reconciled,
        "sent_event_id": None,
        "sent_event_ids": [],
    }
    if config is None or not config.enabled:
        result["note"] = "Автоотправка выключена"
        return result
    result["created_event_ids"] = await _ensure_configured_events(session, config)
    result["requeued_event_ids"] = await requeue_lost_events(session, transport)
    if transport["incoming_files"]:
        result["note"] = "Сначала нужно обработать входящее сообщение УНФ"
        return result
    if transport["pending_body"] and not replace_unread:
        result["note"] = "Ожидаем чтения предыдущего сообщения УНФ"
        return result
    entity_types = enabled_enterprise_entities(config)
    if not entity_types:
        result["note"] = "Не выбран ни один тип документа"
        return result

    # Revalidate a bounded rotation of blocked documents once a new package can
    # be prepared. Persistent errors are checked again after the cooldown.
    result["rechecked"] = await recheck_enterprise_preparation_errors(
        session, limit=25, apply=True, retry_before=now_moscow() - timedelta(minutes=15),
        entity_types=entity_types, first_event_id=config.first_event_id or 1,
    )
    batch_size = min(max(config.batch_size or 1, 1), _MAX_BATCH_SIZE)
    dependencies = outstanding_production_dependencies()
    waiting_for_production = exists(
        select(1).where(
            dependencies.c.entity_type == OneCExchangeEvent.entity_type,
            dependencies.c.entity_id == OneCExchangeEvent.entity_id,
        )
    )
    # Historical operational orders should not delay accounting documents.
    # Keep customer orders linked to a shipment in the same chronological tier,
    # so their references can be available when exporting that shipment.
    linked_customer_order = and_(
        OneCExchangeEvent.entity_type == ENTITY_CUSTOMER_ORDER,
        exists(
            select(1).where(
                ShipmentDocument.customer_order_id == OneCExchangeEvent.entity_id,
                exchangeable_shipment(),
            )
        ),
    )
    accounting_priority = case(
        (
            or_(
                OneCExchangeEvent.entity_type.not_in(
                    (ENTITY_CUSTOMER_ORDER, ENTITY_SUPPLIER_ORDER)
                ),
                linked_customer_order,
            ),
            0,
        ),
        else_=1,
    )
    candidates = (
        (
            await session.execute(
                select(OneCExchangeEvent)
                .where(
                    OneCExchangeEvent.id >= (config.first_event_id or 1),
                    OneCExchangeEvent.entity_type.in_(entity_types),
                    OneCExchangeEvent.event_type.in_((EVENT_POSTED, EVENT_CANCELLED)),
                    OneCExchangeEvent.ed_message_no.is_(None),
                    OneCExchangeEvent.ed_last_error.is_(None),
                    OneCExchangeEvent.ed_excluded_at.is_(None),
                    or_(OneCExchangeEvent.event_type != EVENT_POSTED, ~waiting_for_production),
                    ~odata_write_filter(),
                    ~revision_filter(),
                )
                .order_by(
                    accounting_priority,
                    OneCExchangeEvent.payload["document_date"].as_string(),
                    case((OneCExchangeEvent.entity_type == ENTITY_RECEIPT, 0), else_=1),
                    OneCExchangeEvent.id,
                )
                .limit(_MAX_CANDIDATE_SCAN)
                .with_for_update(of=OneCExchangeEvent, skip_locked=True)
            )
        )
        .scalars()
        .all()
    )
    if not candidates:
        blocked = await session.scalar(
            select(OneCExchangeEvent.id)
            .where(
                OneCExchangeEvent.id >= (config.first_event_id or 1),
                OneCExchangeEvent.entity_type.in_(entity_types),
                OneCExchangeEvent.event_type == EVENT_POSTED,
                OneCExchangeEvent.ed_message_no.is_(None),
                OneCExchangeEvent.ed_excluded_at.is_(None),
                waiting_for_production,
            )
            .limit(1)
        )
        result["note"] = (
            "Ожидается подтверждение проведения документов выпуска в УНФ"
            if blocked else "Документов для отправки нет"
        )
        return result
    # В одно сообщение попадают документы одной организации: следующие уйдут отдельным.
    company_ids = {event.id: await event_company_id(session, event) for event in candidates}
    batch_company_id = company_ids[candidates[0].id]
    candidates = [event for event in candidates if company_ids[event.id] == batch_company_id]
    try:
        company = await (
            _company(session) if batch_company_id is None else _company(session, batch_company_id)
        )
    except ValueError as exc:
        result["note"] = str(exc)
        return result
    references: list[ET.Element] = []
    documents: list[ET.Element] = []
    seen_references: set[tuple[str, str | bytes]] = set()
    events: list[OneCExchangeEvent] = []
    expected_by_event = {}
    blocked_event_ids: list[int] = []
    excluded_event_ids: list[int] = []
    # A full replay (including a resumed replay) must not create stock for old receipts.
    repair_receipt = config.activation_mode != "history" and config.first_event_id != 1
    for event in candidates:
        if len(events) >= batch_size:
            break
        try:
            payload = await _current_payload(session, event, repair_receipt=repair_receipt)
            payload = await resolve_payload_catalogs(session, payload, company)
            problems = check_payload(event.entity_type, event.event_type, payload, company)
            problems += await check_purchase_cost(session, event.entity_type, payload)
            blocking = format_errors(problems)
            if blocking:
                raise ValueError(blocking)
            body_objects = event_body_objects(event.entity_type, event.event_type, payload, company)
            expected = expected_from_objects(body_objects)
            if expected is not None and payload.get("basis_entity_id"):
                basis = await session.scalar(select(OneCExchangeEvent.ed_unf_ref).where(
                    OneCExchangeEvent.entity_type == payload.get("basis_entity_type"),
                    OneCExchangeEvent.entity_id == payload["basis_entity_id"],
                    OneCExchangeEvent.ed_unf_posted.is_(True),
                    OneCExchangeEvent.ed_unf_ref.is_not(None),
                ).order_by(OneCExchangeEvent.id.desc()).limit(1))
                expected["basis_ref"] = basis
                expected["basis_required"] = True
            expected_by_event[event.id] = expected
        except FullyRejectedOrder as exc:
            event.ed_excluded_at = now_moscow()
            event.ed_exclusion_reason = str(exc)
            event.ed_last_error = None
            excluded_event_ids.append(event.id)
            continue
        except (KeyError, TypeError, ValueError) as exc:
            event.ed_last_error = str(exc)
            blocked_event_ids.append(event.id)
            continue
        events.append(event)
        for obj in body_objects:
            if obj.tag.rsplit("}", 1)[-1].startswith("Справочник."):
                ref = obj.find(f"{{{DATA_NS}}}КлючевыеСвойства/{{{DATA_NS}}}Ссылка")
                identity = ref.text if ref is not None and ref.text else ET.tostring(obj)
                marker = (obj.tag, identity)
                if marker not in seen_references:
                    seen_references.add(marker)
                    references.append(obj)
            else:
                documents.append(obj)
    await session.flush()
    result["blocked_event_ids"] = blocked_event_ids
    result["excluded_event_ids"] = excluded_event_ids
    if not events:
        result["note"] = (
            "Подходящие документы заблокированы ошибками подготовки"
            if blocked_event_ids
            else "Документов для отправки нет"
        )
        return result
    event_ids = [event.id for event in events]
    description = (
        f"{events[0].entity_type}:{events[0].entity_id} event:{event_ids[0]}"
        if len(events) == 1
        else "batch events:" + ",".join(map(str, event_ids))
    )
    try:
        sent = await asyncio.to_thread(
            send_body_message,
            references + documents,
            description=description,
            **({"replace_unread": True} if replace_unread else {}),
        )
    except (KeyError, TypeError, ValueError) as exc:
        result["note"] = str(exc)
        return result
    sent_at = now_moscow()
    for event in events:
        event.ed_message_no = sent["message_no"]
        event.ed_sent_at = sent_at
        event.ed_odata_expected = expected_by_event[event.id]
        event.ed_odata_audit = None
        event.ed_odata_checked_at = None
        event.ed_last_error = None
    await session.flush()
    result.update(
        {
            "sent_event_id": event_ids[0],
            "sent_event_ids": event_ids,
            "message_no": sent["message_no"],
        }
    )
    return result


async def history_audit(session: AsyncSession) -> dict[str, Any]:
    """Read-only inventory of the historical transfer before activation."""
    receipt_events = and_(
        OneCExchangeEvent.entity_type == ENTITY_RECEIPT,
        OneCExchangeEvent.entity_id == SupplierReceipt.id,
        OneCExchangeEvent.event_type == EVENT_POSTED,
    )
    shipment_events = and_(
        OneCExchangeEvent.entity_type == ENTITY_SHIPMENT,
        OneCExchangeEvent.entity_id == ShipmentDocument.id,
        OneCExchangeEvent.event_type == EVENT_POSTED,
    )
    receipts = (
        await session.execute(
            select(
                func.count(SupplierReceipt.id),
                func.min(SupplierReceipt.document_date),
                func.max(SupplierReceipt.document_date),
            ).where(SupplierReceipt.posted_at.is_not(None))
        )
    ).one()
    shipments = (
        await session.execute(
            select(
                func.count(ShipmentDocument.id),
                func.min(ShipmentDocument.doc_date),
                func.max(ShipmentDocument.doc_date),
            ).where(exchangeable_shipment())
        )
    ).one()

    async def _document_stats(
        model: Any,
        *,
        entity_type: str,
        date_field: Any,
        ready_filter: Any,
    ) -> dict[str, Any]:
        event_join = and_(
            OneCExchangeEvent.entity_type == entity_type,
            OneCExchangeEvent.entity_id == model.id,
            OneCExchangeEvent.event_type == EVENT_POSTED,
        )
        totals = (
            await session.execute(
                select(func.count(model.id), func.min(date_field), func.max(date_field)).where(
                    ready_filter
                )
            )
        ).one()
        missing = await session.scalar(
            select(func.count(model.id))
            .outerjoin(OneCExchangeEvent, event_join)
            .where(ready_filter, OneCExchangeEvent.id.is_(None))
        )
        return {
            "count": totals[0],
            "first_date": totals[1],
            "last_date": totals[2],
            "without_event": missing or 0,
        }

    additional_documents = {
        "customer_orders": await _document_stats(
            CustomerOrder,
            entity_type=ENTITY_CUSTOMER_ORDER,
            date_field=CustomerOrder.received_at,
            ready_filter=CustomerOrder.status.in_(
                (CUSTOMER_ORDER_STATUS.PROCESSED, CUSTOMER_ORDER_STATUS.SENT)
            ),
        ),
        "supplier_orders": await _document_stats(
            SupplierOrder,
            entity_type=ENTITY_SUPPLIER_ORDER,
            date_field=SupplierOrder.sent_at,
            ready_filter=SupplierOrder.status == SUPPLIER_ORDER_STATUS.SENT,
        ),
        "customer_returns": await _document_stats(
            ReturnFromCustomer,
            entity_type=ENTITY_CUSTOMER_RETURN,
            date_field=ReturnFromCustomer.doc_date,
            ready_filter=_ready_customer_return(),
        ),
        "supplier_returns": await _document_stats(
            ReturnToSupplier,
            entity_type=ENTITY_SUPPLIER_RETURN,
            date_field=ReturnToSupplier.doc_date,
            ready_filter=ReturnToSupplier.status.in_(
                (ReturnDocumentStatus.SHIPPED, ReturnDocumentStatus.CONFIRMED)
            ),
        ),
        "stock_documents": await _document_stats(
            StockDocument,
            entity_type=ENTITY_STOCK_DOCUMENT,
            date_field=StockDocument.document_date,
            ready_filter=StockDocument.status == "posted",
        ),
    }
    receipt_missing = await session.scalar(
        select(func.count(SupplierReceipt.id))
        .outerjoin(OneCExchangeEvent, receipt_events)
        .where(SupplierReceipt.posted_at.is_not(None), OneCExchangeEvent.id.is_(None))
    )
    shipment_missing = await session.scalar(
        select(func.count(ShipmentDocument.id))
        .outerjoin(OneCExchangeEvent, shipment_events)
        .where(
            exchangeable_shipment(),
            OneCExchangeEvent.id.is_(None),
        )
    )
    missing_contracts = (
        await session.execute(
            select(
                Provider.id,
                Provider.name,
                func.count(SupplierReceipt.id),
            )
            .join(SupplierReceipt, SupplierReceipt.provider_id == Provider.id)
            .where(
                SupplierReceipt.posted_at.is_not(None),
                (Provider.one_c_contract_guid.is_(None) | (Provider.one_c_contract_guid == "")),
                (
                    Provider.one_c_contract_name.is_(None)
                    | Provider.one_c_contract_number.is_(None)
                    | Provider.one_c_contract_date.is_(None)
                ),
            )
            .group_by(Provider.id, Provider.name)
            .order_by(func.count(SupplierReceipt.id).desc())
            .limit(100)
        )
    ).all()
    placeholder_contracts = (
        await session.execute(
            select(Provider.id, Provider.name, Provider.one_c_contract_number)
            .where(Provider.one_c_contract_name.like(f"{PLACEHOLDER_CONTRACT_PREFIX}%"))
            .order_by(Provider.name)
            .limit(200)
        )
    ).all()
    lots = (
        await session.execute(
            select(
                StockLot.source_type,
                func.count(StockLot.id),
                func.coalesce(func.sum(StockLot.initial_quantity), 0),
                func.coalesce(func.sum(StockLot.remaining_quantity), 0),
            ).group_by(StockLot.source_type)
        )
    ).all()
    movements = (
        await session.execute(
            select(StockMovement.movement_type, func.count(StockMovement.id)).group_by(
                StockMovement.movement_type
            )
        )
    ).all()
    other_lots = (
        await session.execute(
            select(
                StockLot.id,
                StockLot.autopart_id,
                StockLot.source_type,
                StockLot.initial_quantity,
                StockLot.remaining_quantity,
                StockLot.cost_price,
                StockLot.received_at,
                StockDocument.id,
                StockDocument.status,
            )
            .outerjoin(
                StockDocumentItem,
                StockDocumentItem.id == StockLot.source_document_item_id,
            )
            .outerjoin(StockDocument, StockDocument.id == StockDocumentItem.document_id)
            .where(StockLot.source_type != LotSourceType.RECEIPT)
            .order_by(StockLot.received_at, StockLot.id)
            .limit(100)
        )
    ).all()
    ordered_quantities = (
        select(
            SupplierOrderItem.supplier_order_id.label("order_id"),
            func.sum(SupplierOrderItem.quantity).label("quantity"),
        )
        .group_by(SupplierOrderItem.supplier_order_id)
        .subquery()
    )
    receipt_quantities = (
        select(
            SupplierReceiptItem.receipt_id.label("receipt_id"),
            func.sum(SupplierReceiptItem.received_quantity).label("quantity"),
        )
        .group_by(SupplierReceiptItem.receipt_id)
        .subquery()
    )
    excluded_problem = exists(
        select(OneCExchangeEvent.id).where(
            OneCExchangeEvent.entity_type == ENTITY_RECEIPT,
            OneCExchangeEvent.entity_id == SupplierReceipt.id,
            OneCExchangeEvent.event_type == EVENT_POSTED,
            OneCExchangeEvent.ed_excluded_at.is_not(None),
        )
    )
    suspicious_query = (
        select(
            SupplierReceipt.id,
            Provider.name,
            SupplierReceipt.supplier_order_id,
            receipt_quantities.c.quantity,
            ordered_quantities.c.quantity,
        )
        .join(Provider, Provider.id == SupplierReceipt.provider_id)
        .join(receipt_quantities, receipt_quantities.c.receipt_id == SupplierReceipt.id)
        .join(
            ordered_quantities,
            ordered_quantities.c.order_id == SupplierReceipt.supplier_order_id,
        )
        .where(
            SupplierReceipt.posted_at.is_not(None),
            SupplierReceipt.comment.like("Авто-черновик поступления из ответа поставщика%"),
            ordered_quantities.c.quantity > 0,
            receipt_quantities.c.quantity > 10 * ordered_quantities.c.quantity,
            ~excluded_problem,
        )
    )
    suspicious_count = await session.scalar(
        select(func.count()).select_from(suspicious_query.subquery())
    )
    suspicious_auto_receipts = (
        await session.execute(suspicious_query.order_by(SupplierReceipt.id).limit(100))
    ).all()
    missing_price_query = (
        select(SupplierReceipt.id, Provider.name, func.count(SupplierReceiptItem.id))
        .join(Provider, Provider.id == SupplierReceipt.provider_id)
        .join(SupplierReceiptItem, SupplierReceiptItem.receipt_id == SupplierReceipt.id)
        .where(
            SupplierReceipt.posted_at.is_not(None),
            SupplierReceiptItem.received_quantity > 0,
            (SupplierReceiptItem.price.is_(None) | (SupplierReceiptItem.price <= 0)),
            ~excluded_problem,
        )
        .group_by(SupplierReceipt.id, Provider.name)
    )
    missing_price_count = await session.scalar(
        select(func.count()).select_from(missing_price_query.subquery())
    )
    missing_price_receipts = (
        await session.execute(missing_price_query.order_by(SupplierReceipt.id).limit(100))
    ).all()
    return {
        "posted_receipts": {
            "count": receipts[0],
            "first_date": receipts[1],
            "last_date": receipts[2],
            "without_event": receipt_missing,
            "without_date": await session.scalar(
                select(func.count(SupplierReceipt.id)).where(
                    SupplierReceipt.posted_at.is_not(None),
                    SupplierReceipt.document_date.is_(None),
                )
            ),
        },
        "posted_shipments": {
            "count": shipments[0],
            "first_date": shipments[1],
            "last_date": shipments[2],
            "without_event": shipment_missing,
        },
        "additional_documents": additional_documents,
        "providers_missing_contract": [
            {"id": row[0], "name": row[1], "posted_receipts": row[2]} for row in missing_contracts
        ],
        "providers_placeholder_contract": [
            {"id": row[0], "name": row[1], "number": row[2]} for row in placeholder_contracts
        ],
        "suspicious_auto_receipts": [
            {
                "receipt_id": row[0],
                "provider": row[1],
                "supplier_order_id": row[2],
                "received_quantity": row[3],
                "ordered_quantity": row[4],
            }
            for row in suspicious_auto_receipts
        ],
        "suspicious_auto_receipt_count": suspicious_count or 0,
        "missing_price_receipts": [
            {"receipt_id": row[0], "provider": row[1], "items": row[2]}
            for row in missing_price_receipts
        ],
        "missing_price_receipt_count": missing_price_count or 0,
        "quarantined_event_count": await session.scalar(
            select(func.count(OneCExchangeEvent.id)).where(
                OneCExchangeEvent.ed_excluded_at.is_not(None)
            )
        )
        or 0,
        "stock_lots_by_source": [
            {
                "source": str(row[0]),
                "lots": row[1],
                "initial_quantity": row[2],
                "remaining_quantity": row[3],
            }
            for row in lots
        ],
        "non_receipt_lots": [
            {
                "id": row[0],
                "autopart_id": row[1],
                "source": str(row[2]),
                "initial_quantity": row[3],
                "remaining_quantity": row[4],
                "cost_price": row[5],
                "received_at": row[6],
                "stock_document_id": row[7],
                "stock_document_status": str(row[8]) if row[8] is not None else None,
            }
            for row in other_lots
        ],
        "movements_by_type": [{"type": str(row[0]), "count": row[1]} for row in movements],
    }


async def quarantine_history_problems(session: AsyncSession) -> dict[str, Any]:
    """Put known invalid historical receipts in a reversible EnterpriseData quarantine."""
    ordered_quantities = (
        select(
            SupplierOrderItem.supplier_order_id.label("order_id"),
            func.sum(SupplierOrderItem.quantity).label("quantity"),
        )
        .group_by(SupplierOrderItem.supplier_order_id)
        .subquery()
    )
    receipt_quantities = (
        select(
            SupplierReceiptItem.receipt_id.label("receipt_id"),
            func.sum(SupplierReceiptItem.received_quantity).label("quantity"),
        )
        .group_by(SupplierReceiptItem.receipt_id)
        .subquery()
    )
    suspicious_ids = set(
        (
            await session.execute(
                select(SupplierReceipt.id)
                .join(receipt_quantities, receipt_quantities.c.receipt_id == SupplierReceipt.id)
                .join(
                    ordered_quantities,
                    ordered_quantities.c.order_id == SupplierReceipt.supplier_order_id,
                )
                .where(
                    SupplierReceipt.posted_at.is_not(None),
                    SupplierReceipt.comment.like(
                        "Авто-черновик поступления из ответа поставщика%"
                    ),
                    ordered_quantities.c.quantity > 0,
                    receipt_quantities.c.quantity > 10 * ordered_quantities.c.quantity,
                )
            )
        )
        .scalars()
        .all()
    )
    missing_price_ids = set(
        (
            await session.execute(
                select(SupplierReceipt.id)
                .join(
                    SupplierReceiptItem,
                    SupplierReceiptItem.receipt_id == SupplierReceipt.id,
                )
                .where(
                    SupplierReceipt.posted_at.is_not(None),
                    SupplierReceiptItem.received_quantity > 0,
                    (
                        SupplierReceiptItem.price.is_(None)
                        | (SupplierReceiptItem.price <= 0)
                    ),
                )
                .distinct()
            )
        )
        .scalars()
        .all()
    )
    quarantined: list[int] = []
    event_ids: list[int] = []
    for receipt_id in sorted(suspicious_ids | missing_price_ids):
        event = await session.scalar(
            select(OneCExchangeEvent).where(
                OneCExchangeEvent.entity_type == ENTITY_RECEIPT,
                OneCExchangeEvent.entity_id == receipt_id,
                OneCExchangeEvent.event_type == EVENT_POSTED,
            )
        )
        if event is None:
            event = await enqueue_one_c_event(
                session,
                entity_type=ENTITY_RECEIPT,
                entity_id=receipt_id,
                event_type=EVENT_POSTED,
                payload=await build_receipt_snapshot(session, receipt_id),
                ed_only=True,
            )
        reasons = []
        if receipt_id in suspicious_ids:
            reasons.append("аномальное количество относительно заказа поставщику")
        if receipt_id in missing_price_ids:
            reasons.append("нулевая или отсутствующая цена поставщика")
        event.ed_excluded_at = now_moscow()
        event.ed_exclusion_reason = "; ".join(reasons)
        quarantined.append(receipt_id)
        event_ids.append(event.id)
    await session.flush()
    return {
        "quarantined_receipt_ids": quarantined,
        "event_ids": event_ids,
        "count": len(quarantined),
        "suspicious_count": len(suspicious_ids),
        "missing_price_count": len(missing_price_ids),
    }


async def backfill_history_step(session: AsyncSession, *, limit: int = 100) -> dict:
    """Create EnterpriseData-only snapshots; never feed historical rows to CommerceML."""
    if not 1 <= limit <= 100:
        raise ValueError("За один проход можно подготовить от 1 до 100 документов")
    if session.get_bind().dialect.name == "postgresql":
        await session.execute(
            text("SELECT pg_advisory_xact_lock(:key)"), {"key": _DISPATCH_LOCK_KEY}
        )
    config = await session.get(OneCEnterpriseConfig, 1)
    if config is not None and config.enabled:
        raise ValueError("На время подготовки истории выключите автоотправку")
    created: list[int] = []
    for model, entity_type, date_field, builder in (
        (SupplierReceipt, ENTITY_RECEIPT, SupplierReceipt.document_date, build_receipt_snapshot),
        (ShipmentDocument, ENTITY_SHIPMENT, ShipmentDocument.doc_date, build_shipment_snapshot),
    ):
        if len(created) >= limit:
            break
        event_join = and_(
            OneCExchangeEvent.entity_type == entity_type,
            OneCExchangeEvent.entity_id == model.id,
            OneCExchangeEvent.event_type == EVENT_POSTED,
        )
        posted_filter = (
            model.posted_at.is_not(None)
            if entity_type == ENTITY_RECEIPT
            else exchangeable_shipment()
        )
        ids = (
            (
                await session.execute(
                    select(model.id)
                    .outerjoin(OneCExchangeEvent, event_join)
                    .where(posted_filter, OneCExchangeEvent.id.is_(None))
                    .order_by(date_field, model.id)
                    .limit(limit - len(created))
                )
            )
            .scalars()
            .all()
        )
        for document_id in ids:
            payload = await builder(session, document_id)
            event = await enqueue_one_c_event(
                session,
                entity_type=entity_type,
                entity_id=document_id,
                event_type=EVENT_POSTED,
                payload=payload,
                ed_only=True,
            )
            created.append(event.id)
    extra_specs = (
        (
            CustomerOrder,
            ENTITY_CUSTOMER_ORDER,
            CustomerOrder.received_at,
            CustomerOrder.status.in_(
                (
                    CUSTOMER_ORDER_STATUS.PROCESSED,
                    CUSTOMER_ORDER_STATUS.SENT,
                )
            ),
            build_customer_order_snapshot,
        ),
        (
            SupplierOrder,
            ENTITY_SUPPLIER_ORDER,
            SupplierOrder.sent_at,
            SupplierOrder.status == SUPPLIER_ORDER_STATUS.SENT,
            build_supplier_order_snapshot,
        ),
        (
            ReturnFromCustomer,
            ENTITY_CUSTOMER_RETURN,
            ReturnFromCustomer.doc_date,
            _ready_customer_return(),
            lambda current_session, document_id: build_return_snapshot(
                current_session, return_id=document_id, to_supplier=False
            ),
        ),
        (
            ReturnToSupplier,
            ENTITY_SUPPLIER_RETURN,
            ReturnToSupplier.doc_date,
            and_(ReturnToSupplier.source_one_c.is_(False), ReturnToSupplier.status.in_(
                (ReturnDocumentStatus.SHIPPED, ReturnDocumentStatus.CONFIRMED)
            )),
            lambda current_session, document_id: build_return_snapshot(
                current_session, return_id=document_id, to_supplier=True
            ),
        ),
        (
            StockDocument,
            ENTITY_STOCK_DOCUMENT,
            StockDocument.document_date,
            StockDocument.status == "posted",
            build_stock_document_snapshot,
        ),
    )
    for model, entity_type, date_field, ready_filter, builder in extra_specs:
        if len(created) >= limit:
            break
        event_join = and_(
            OneCExchangeEvent.entity_type == entity_type,
            OneCExchangeEvent.entity_id == model.id,
            OneCExchangeEvent.event_type == EVENT_POSTED,
        )
        ids = (
            (
                await session.execute(
                    select(model.id)
                    .outerjoin(OneCExchangeEvent, event_join)
                    .where(ready_filter, OneCExchangeEvent.id.is_(None))
                    .order_by(date_field, model.id)
                    .limit(limit - len(created))
                )
            )
            .scalars()
            .all()
        )
        for document_id in ids:
            event = await enqueue_one_c_event(
                session,
                entity_type=entity_type,
                entity_id=document_id,
                event_type=EVENT_POSTED,
                payload=await builder(session, document_id),
                ed_only=True,
            )
            created.append(event.id)
    return {"created_event_ids": created, "count": len(created)}


async def resend_unread_event(
    session: AsyncSession, event_id: int, *, as_new_message: bool = False
) -> dict[str, Any]:
    """Повторно собрать и отправить сообщение, которое УНФ не смогла прочитать.

    Нужно после исправления формата документа: номер сообщения сохраняется,
    файл обмена заменяется свежим. С ``as_new_message`` уже подтверждённый
    документ уходит новым сообщением с очередным номером: УНФ обновит его
    по тому же идентификатору (например, после исправления цен).
    """
    await lock_enterprise_dispatch(session)
    event = await session.get(OneCExchangeEvent, event_id, with_for_update=True)
    if event is None:
        raise LookupError("Событие не найдено")
    if event.ed_message_no is None:
        raise ValueError("Событие ещё не отправлялось")
    if reason := await production_wait_reason(session, event):
        raise ValueError(reason)
    transport = await asyncio.to_thread(get_exchange_status)
    confirmed = int(event.ed_message_no) <= int(transport.get("peer_confirmed_our_no") or 0)
    if confirmed and not as_new_message:
        raise ValueError("УНФ уже подтвердила чтение этого сообщения")
    if (confirmed and revisions_enabled()
            and document_collection(event.entity_type, event.payload)):
        # UNF ignores a repeated file for a document it already has.
        await queue_revision(session, event)
        return {
            "sent_event_id": None,
            "sent_event_ids": [],
            "revision_event_id": event.id,
            "note": "Изменение будет внесено в документ УНФ через OData",
        }
    event.ed_message_no = None
    event.ed_sent_at = None
    event.ed_last_error = None
    if confirmed:
        event.ed_transport_confirmed_at = None
    await session.flush()
    return await dispatch_next(
        session, replace_unread=not confirmed, skip_confirmed=confirmed
    )


async def mapping_report(session: AsyncSession, event: OneCExchangeEvent) -> dict[str, Any]:
    """Все проблемы сопоставления события: что УНФ не примет и по какому полю."""
    company_id = await event_company_id(session, event)
    try:
        company = await (_company(session) if company_id is None else _company(session, company_id))
        payload = await _current_payload(session, event, repair_receipt=False)
        payload = await resolve_payload_catalogs(session, payload, company)
    except (KeyError, TypeError, ValueError, LookupError) as exc:
        return {
            "event_id": event.id,
            "entity_type": event.entity_type,
            "entity_id": event.entity_id,
            **summarize(
                [
                    {
                        "severity": "error",
                        "field": "document",
                        "field_title": "Документ",
                        "message": str(exc),
                        "line": None,
                        "document": event.entity_id,
                    }
                ]
            ),
        }
    problems = check_payload(event.entity_type, event.event_type, payload, company)
    problems += await check_purchase_cost(session, event.entity_type, payload)
    return {
        "event_id": event.id,
        "entity_type": event.entity_type,
        "entity_id": event.entity_id,
        "document_number": payload.get("document_number"),
        **summarize(problems),
    }


async def pending_mapping_reports(session: AsyncSession, *, limit: int = 50) -> dict[str, Any]:
    """Отчёт по документам, которые ещё не ушли в УНФ: только с проблемами."""
    config = await session.get(OneCEnterpriseConfig, 1)
    entity_types = enabled_enterprise_entities(config) if config else []
    events = (
        (
            await session.execute(
                select(OneCExchangeEvent)
                .where(
                    OneCExchangeEvent.entity_type.in_(entity_types),
                    OneCExchangeEvent.event_type.in_((EVENT_POSTED, EVENT_CANCELLED)),
                    OneCExchangeEvent.ed_message_no.is_(None),
                    OneCExchangeEvent.ed_excluded_at.is_(None),
                )
                .order_by(OneCExchangeEvent.id)
                .limit(limit)
            )
        )
        .scalars()
        .all()
    )
    reports = [await mapping_report(session, event) for event in events]
    with_problems = [report for report in reports if report["problems"]]
    return {
        "checked": len(reports),
        "with_errors": sum(1 for report in reports if not report["ok"]),
        "items": with_problems,
    }

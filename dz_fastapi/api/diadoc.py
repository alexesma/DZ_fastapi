import hashlib
import logging
from datetime import date
from typing import Any
from urllib.parse import quote

from fastapi import APIRouter, Body, Depends, HTTPException, Query, status
from fastapi.responses import HTMLResponse, Response
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.api.deps import require_admin
from dz_fastapi.core.config import settings
from dz_fastapi.core.db import get_session
from dz_fastapi.core.time import now_moscow
from dz_fastapi.crud.partner import crud_customer, crud_provider
from dz_fastapi.crud.settings import crud_diadoc_integration_settings
from dz_fastapi.http.diadoc_client import DiadocApiError, DiadocClient
from dz_fastapi.models.diadoc import (
    DiadocCloudSignTask,
    DiadocIncomingDocument,
    DiadocOutgoingDocument,
)
from dz_fastapi.models.inventory import ReturnFromCustomer, ReturnToSupplier
from dz_fastapi.models.partner import Customer, Provider, SupplierReceiptCorrection
from dz_fastapi.models.shipment_correction import ShipmentCorrection
from dz_fastapi.models.user import User
from dz_fastapi.schemas.diadoc import (
    DiadocAcceptanceOut,
    DiadocCloudSignConfirmIn,
    DiadocCloudSignTaskOut,
    DiadocCounteragentListOut,
    DiadocCounteragentOut,
    DiadocCustomerBindingIn,
    DiadocDocumentListItem,
    DiadocDocumentListOut,
    DiadocEnvironment,
    DiadocInboundDocumentOut,
    DiadocInboundDocumentProcessIn,
    DiadocInboundDocumentProcessResult,
    DiadocInboundDocumentRegisterIn,
    DiadocInboundDocumentRegisterResult,
    DiadocInboundSignStartIn,
    DiadocInboundSyncRequest,
    DiadocInboundSyncResult,
    DiadocMismatchResolveIn,
    DiadocMismatchResolveOut,
    DiadocOAuthInitRequest,
    DiadocOAuthInitResponse,
    DiadocOrganizationOut,
    DiadocOutboundStatusSyncResult,
    DiadocOutgoingDocumentCreateIn,
    DiadocOutgoingDocumentOut,
    DiadocProviderBindingIn,
    DiadocReturnFormalizedReadinessOut,
    DiadocReturnOutboundCreateIn,
    DiadocRevokeStartIn,
    DiadocSettingsUpdate,
    DiadocShipmentFormalizedReadinessOut,
    DiadocShipmentOutboundCreateIn,
    DiadocStatusOut,
)
from dz_fastapi.schemas.partner import (
    CustomerExternalReferenceCreate,
    CustomerExternalReferenceOut,
    ProviderExternalReferenceCreate,
    ProviderExternalReferenceOut,
)
from dz_fastapi.services.diadoc_acceptance import ReceiptAcceptanceBlocked, acceptance_summary
from dz_fastapi.services.diadoc_boxes import flatten_counteragent
from dz_fastapi.services.diadoc_cloud_sign import (
    confirm_cloud_sign_task,
    start_incoming_sign_task,
    start_reject_incoming_task,
    start_revoke_outgoing_task,
    start_send_outgoing_task,
)
from dz_fastapi.services.diadoc_documents import (
    ensure_diadoc_document_content,
    get_diadoc_incoming_document,
    list_diadoc_incoming_documents,
    process_diadoc_incoming_document,
    register_diadoc_document_as_supplier_message,
    resolve_provider_by_diadoc_counteragent_box,
    sync_diadoc_incoming_documents,
)
from dz_fastapi.services.diadoc_events import event_queue_summary, retry_failed_events
from dz_fastapi.services.diadoc_integration import (
    DiadocNotConnectedError,
    get_diadoc_client_for_session,
    save_diadoc_authorization,
)
from dz_fastapi.services.diadoc_marking_status import gis_receipts
from dz_fastapi.services.diadoc_oauth import (
    build_diadoc_auth_url,
    exchange_diadoc_code_for_tokens,
    normalize_diadoc_environment,
    parse_diadoc_oauth_state,
)
from dz_fastapi.services.diadoc_outgoing import (
    build_customer_return_formalized_readiness,
    build_diadoc_payload_from_shipment,
    build_formalized_diadoc_payload_from_customer_return,
    build_formalized_diadoc_payload_from_shipment,
    build_formalized_diadoc_payload_from_shipment_correction,
    build_formalized_diadoc_payload_from_supplier_return,
    build_shipment_correction_formalized_readiness,
    build_shipment_formalized_readiness,
    build_shipments_formalized_readiness,
    build_supplier_return_formalized_readiness,
    list_diadoc_outgoing_documents,
    post_diadoc_outgoing_document,
    resolve_customer_by_diadoc_counteragent_box,
    resolve_diadoc_box_for_customer,
    resolve_diadoc_box_for_provider,
)
from dz_fastapi.services.diadoc_status import (
    refresh_diadoc_outgoing_statuses,
    refresh_outgoing_document_status,
)
from dz_fastapi.services.marking_shipment_check import ShipmentMarkingBlocked
from dz_fastapi.services.supplier_document_dedup import (
    acknowledge_mismatch,
    effective_category,
    resolve_amount_mismatch,
)

logger = logging.getLogger("dz_fastapi")

router = APIRouter(prefix="/diadoc", tags=["diadoc"])


def _integration_to_status(
    integration,
) -> DiadocStatusOut:
    configured = bool(
        settings.diadoc_client_id
        and settings.diadoc_client_secret
        and settings.diadoc_oauth_redirect_uri
    )
    connected = bool(integration.refresh_token and integration.connected_at)
    return DiadocStatusOut(
        id=integration.id,
        configured=configured,
        connected=connected,
        environment=DiadocEnvironment(normalize_diadoc_environment(integration.environment)),
        organization_id=integration.organization_id,
        organization_name=integration.organization_name,
        organization_inn=integration.organization_inn,
        organization_kpp=integration.organization_kpp,
        seller_legal_address=integration.seller_legal_address,
        seller_postal_address=integration.seller_postal_address,
        signer_full_name=integration.signer_full_name,
        signer_position=integration.signer_position,
        signer_basis=integration.signer_basis,
        formalized_default_function=(integration.formalized_default_function or "ДОП"),
        box_id=integration.box_id,
        box_id_guid=integration.box_id_guid,
        connected_user_id=integration.connected_user_id,
        connected_user_name=integration.connected_user_name,
        connected_at=integration.connected_at,
        inbound_sync_enabled=bool(integration.inbound_sync_enabled),
        inbound_sync_count=int(integration.inbound_sync_count or 50),
        inbound_download_content=bool(integration.inbound_download_content),
        inbound_process_enabled=bool(integration.inbound_process_enabled),
        inbound_process_from=integration.inbound_process_from,
        outbound_auto_draft_enabled=bool(integration.outbound_auto_draft_enabled),
        outbound_auto_draft_from=integration.outbound_auto_draft_from,
        outbound_upd_email_enabled=bool(integration.outbound_upd_email_enabled),
        outbound_upd_email_from=integration.outbound_upd_email_from,
        etrn_enabled=bool(integration.etrn_enabled),
        etrn_t6_enabled=bool(integration.etrn_t6_enabled),
        access_token_expires_at=integration.access_token_expires_at,
        last_sync_at=integration.last_sync_at,
        last_error=integration.last_error,
        inbound_last_sync_at=integration.inbound_last_sync_at,
        inbound_last_error=integration.inbound_last_error,
        inbound_continuation_index_key=(integration.inbound_continuation_index_key),
        outbound_last_sync_at=integration.outbound_last_sync_at,
        outbound_last_error=integration.outbound_last_error,
    )


_DECISION_STATUSES = {
    "amount_mismatch",
    "direction_unknown",
    "service_act",
    "other_doc",
    "possible_return",
}


def _needs_decision(document: DiadocIncomingDocument, correction_statuses: dict[int, str]) -> bool:
    if document.status in _DECISION_STATUSES:
        return True
    details = document.parsed_details or {}
    if document.status == "discrepancy_act":
        reclamation_id = details.get("reclamation_id")
        if reclamation_id is None:
            return True
        # рекламация пока не принята/отклонена/закрыта
        return correction_statuses.get(f"r{int(reclamation_id)}", "recognized") in {
            "new",
            "recognized",
            "checked",
            "waiting_docs",
            "waiting_supplier",
        }
    mismatch = document.amount_mismatch_status
    if mismatch == "pending":
        return True
    if mismatch in {"applied", "correction_required", "dismissed"}:
        if document.mismatch_acknowledged_at is None:
            return True
    correction_id = details.get("correction_id")
    if correction_id is not None:
        return correction_statuses.get(int(correction_id), "draft") == "draft"
    return False


async def _correction_statuses(session: AsyncSession, rows: list[DiadocIncomingDocument]) -> dict:
    ids = {
        int(row.parsed_details["correction_id"])
        for row in rows
        if isinstance(row.parsed_details, dict)
        and row.parsed_details.get("correction_id") is not None
    }
    result: dict = {}
    if ids:
        found = await session.execute(
            select(SupplierReceiptCorrection.id, SupplierReceiptCorrection.status).where(
                SupplierReceiptCorrection.id.in_(ids)
            )
        )
        result.update({int(i): str(st) for i, st in found.all()})
    reclamation_ids = {
        int(row.parsed_details["reclamation_id"])
        for row in rows
        if isinstance(row.parsed_details, dict)
        and row.parsed_details.get("reclamation_id") is not None
    }
    if reclamation_ids:
        from dz_fastapi.models.partner import Reclamation

        found = await session.execute(
            select(Reclamation.id, Reclamation.status).where(Reclamation.id.in_(reclamation_ids))
        )
        result.update({f"r{int(i)}": str(getattr(st, "value", st)) for i, st in found.all()})
    return result


_ATTENTION_SCAN_LIMIT = 1000


def _inbound_stage_and_attention(
    document: DiadocIncomingDocument,
    *,
    needs_decision: bool,
    process_from: date | None = None,
) -> tuple[str | None, str | None]:
    """Шаг документа на пути «получен → подписан» и причина внимания.

    Шаг есть только у товарных документов поставщика (УПД): остальные
    (счета, акты, документы клиентов) в поступления не превращаются.
    ``process_from`` — дата начала автообработки: более ранние документы
    не считаются незавершёнными, их вели до подключения обмена.
    """
    status_value = str(document.status or "").lower()
    attention: str | None = None
    if status_value in ("error", "technical_error"):
        attention = str(document.import_error_details or "").strip()[:300] or (
            "Ошибка обработки документа"
        )
    elif needs_decision:
        attention = "Требует решения"
    is_goods_flow = (
        effective_category(document) == "upd"
        and document.direction != "customer"
        and not document.duplicate_kind
        and not document.duplicate_of_document_id
        and status_value not in ("skipped", "customer_doc", "duplicate")
    )
    if not is_goods_flow:
        return None, attention
    if document.rejected_at is not None:
        return "rejected", attention
    supplier_message = getattr(document, "supplier_order_message", None)
    receipts = list(getattr(supplier_message, "receipts", []) or [])
    posted = bool(receipts) and all(
        getattr(receipt, "posted_at", None) is not None for receipt in receipts
    )
    signed = document.signed_at is not None or "withrecipientsignature" in str(
        document.recipient_response_status or ""
    ).lower()
    recognized = bool(document.provider_id) and document.direction == "supplier"
    if signed:
        stage = "signed"
    elif posted:
        stage = "posted"
    elif receipts:
        stage = "receipt"
    elif recognized:
        stage = "recognized"
    else:
        stage = "received"
    reference = document.document_date or (
        document.delivery_at.date() if document.delivery_at else None
    )
    before_start = bool(process_from and reference and reference < process_from)
    if attention is None and not signed and not before_start:
        if document.direction in (None, "unknown"):
            attention = "Не определено направление документа"
        elif not document.provider_id:
            attention = "Контрагент не сопоставлен с поставщиком"
        elif not receipts:
            attention = "Поступление не создано"
        elif not posted:
            attention = "Поступление не проведено"
        else:
            attention = "Проведён, ждёт подписи"
    return stage, attention


def _incoming_document_to_out(
    document: DiadocIncomingDocument,
    correction_statuses: dict[int, str] | None = None,
    process_from: date | None = None,
) -> DiadocInboundDocumentOut:
    provider = getattr(document, "provider", None)
    supplier_message = getattr(document, "supplier_order_message", None)
    receipt_ids = sorted(
        int(receipt.id)
        for receipt in getattr(supplier_message, "receipts", []) or []
        if getattr(receipt, "id", None) is not None
    )
    sign_block_reason = _incoming_sign_block_reason(document, correction_statuses or {})
    needs_decision = _needs_decision(document, correction_statuses or {})
    stage, attention_reason = _inbound_stage_and_attention(
        document, needs_decision=needs_decision, process_from=process_from
    )
    return DiadocInboundDocumentOut(
        id=int(document.id),
        environment=DiadocEnvironment(normalize_diadoc_environment(document.environment)),
        box_id_guid=document.box_id_guid,
        message_id=document.message_id,
        entity_id=document.entity_id,
        index_key=document.index_key,
        counteragent_box_id=document.counteragent_box_id,
        file_name=document.file_name,
        document_number=document.document_number,
        document_date=document.document_date,
        delivery_at=document.delivery_at,
        sent_at=document.sent_at,
        provider_id=document.provider_id,
        provider_name=(
            str(getattr(provider, "name", "") or "").strip() if provider is not None else None
        ),
        supplier_order_message_id=document.supplier_order_message_id,
        local_file_path=document.local_file_path,
        status=document.status,
        import_error_details=document.import_error_details,
        synced_at=document.synced_at,
        registered_at=document.registered_at,
        signed_at=document.signed_at,
        rejected_at=document.rejected_at,
        docflow_is_finished=document.docflow_is_finished,
        docflow_status_severity=document.docflow_status_severity,
        docflow_status_text=document.docflow_status_text,
        recipient_response_status=document.recipient_response_status,
        revocation_status=document.revocation_status,
        gis_mt_receipts=gis_receipts(document.last_docflow_payload),
        docflow_checked_at=document.docflow_checked_at,
        can_register_supplier_message=bool(
            (document.provider_id or 0) > 0 and document.local_file_path
        ),
        can_process_supplier_message=bool(
            (document.provider_id or 0) > 0
            and document.local_file_path
            and document.direction != "customer"
        ),
        can_sign_incoming=sign_block_reason is None,
        sign_block_reason=sign_block_reason,
        supplier_receipt_ids=receipt_ids,
        direction=document.direction,
        parsed_details=dict(document.parsed_details or {}),
        needs_decision=needs_decision,
        stage=stage,
        attention_reason=attention_reason,
        customer_id=document.customer_id,
        customer_name=(
            str(getattr(document.customer, "name", "") or "").strip() or None
            if document.customer is not None
            else None
        ),
        document_kind=document.document_kind,
        total_amount=(float(document.total_amount) if document.total_amount is not None else None),
        duplicate_kind=document.duplicate_kind,
        matched_message_id=document.matched_message_id,
        duplicate_of_document_id=document.duplicate_of_document_id,
        amount_mismatch_status=document.amount_mismatch_status,
        mismatch_message_id=document.mismatch_message_id,
        mismatch_other_total=(
            float(document.mismatch_other_total)
            if document.mismatch_other_total is not None
            else None
        ),
        mismatch_resolved_at=document.mismatch_resolved_at,
        mismatch_acknowledged_at=document.mismatch_acknowledged_at,
        mismatch_log=list(document.mismatch_log or []),
    )


def _incoming_sign_block_reason(
    document: DiadocIncomingDocument,
    correction_statuses: dict[int, str] | None = None,
) -> str | None:
    """Объясняет, почему входящий УПД пока нельзя юридически принять."""
    if document.signed_at is not None:
        return "Документ уже подписан"
    if document.rejected_at is not None:
        return "По документу уже отправлен отказ в подписи"
    category = effective_category(document)
    if category not in {"upd", "ukd"}:
        return "Подписание титула покупателя доступно только для УПД и УКД"
    if document.direction == "customer":
        return "Документ относится к клиенту, а не к поставщику"
    if document.direction in (None, "unknown"):
        return "Сначала определите направление документа"
    if not document.provider_id:
        return "Сначала сопоставьте контрагента с поставщиком"
    if document.duplicate_of_document_id or document.duplicate_kind:
        return "Нельзя подписать документ, распознанный как дубль"
    if document.amount_mismatch_status in ("pending", "correction_required"):
        return "Сначала разрешите расхождение суммы документа"
    if str(document.status or "").lower() in ("error", "technical_error"):
        return "Сначала исправьте ошибку обработки документа"
    if category == "ukd":
        correction_id = (document.parsed_details or {}).get("correction_id")
        if not correction_id:
            return "Сначала распознайте УКД и создайте корректировку поступления"
        correction_state = (document.parsed_details or {}).get("state")
        if correction_state in {"receipt_not_found", "receipt_ambiguous", "not_parsed"}:
            return "Сначала сопоставьте УКД с исходным поступлением и его строками"
        status = (correction_statuses or {}).get(int(correction_id))
        if status != "posted":
            return "Сначала проверьте и проведите корректировку поступления"
        return None
    supplier_message = getattr(document, "supplier_order_message", None)
    receipts = list(getattr(supplier_message, "receipts", []) or [])
    if not receipts:
        return "Сначала обработайте УПД и создайте поступление"
    if any(getattr(receipt, "posted_at", None) is None for receipt in receipts):
        return "Сначала проверьте и проведите связанное поступление"
    return None


def _raise_diadoc_http_error(exc: Exception) -> None:
    if isinstance(exc, DiadocApiError):
        raise HTTPException(
            status_code=exc.status_code,
            detail=f"Diadoc API error: {exc.detail}",
        ) from exc
    if isinstance(exc, DiadocNotConnectedError):
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    raise HTTPException(status_code=400, detail=str(exc)) from exc


def _extract_counteragent_box_id(payload: dict[str, Any]) -> str | None:
    for key in ("CounteragentBoxId", "BoxIdGuid", "BoxId"):
        value = payload.get(key)
        if value:
            return str(value)
    info = payload.get("CounteragentInfo")
    if isinstance(info, dict):
        value = info.get("CounteragentBoxId")
        if value:
            return str(value)
    current_status = payload.get("CurrentStatus")
    if isinstance(current_status, dict):
        value = current_status.get("CounteragentBoxId")
        if value:
            return str(value)
    return None


def _normalize_counteragent_status(payload: dict[str, Any]) -> str | None:
    for key in ("CurrentStatusNamedId", "StatusNamedId", "Status"):
        value = payload.get(key)
        if value:
            return str(value)
    info = payload.get("CounteragentInfo")
    if isinstance(info, dict):
        value = info.get("Status")
        if value:
            return str(value)
    return None


def _outgoing_document_to_out(
    document: DiadocOutgoingDocument,
) -> DiadocOutgoingDocumentOut:
    customer = getattr(document, "customer", None)
    provider = getattr(document, "provider", None)
    return DiadocOutgoingDocumentOut(
        id=int(document.id),
        environment=DiadocEnvironment(normalize_diadoc_environment(document.environment)),
        from_box_id_guid=document.from_box_id_guid,
        to_box_id_guid=document.to_box_id_guid,
        customer_id=document.customer_id,
        customer_name=(
            str(getattr(customer, "name", "") or "").strip() if customer is not None else None
        ),
        provider_id=document.provider_id,
        provider_name=(
            str(getattr(provider, "name", "") or "").strip() if provider is not None else None
        ),
        source_type=document.source_type,
        source_id=document.source_id,
        source_version=int(document.source_version or 1),
        type_named_id=document.type_named_id,
        document_function=document.document_function,
        document_version=document.document_version,
        file_name=document.file_name,
        document_number=document.document_number,
        document_date=document.document_date,
        local_file_path=document.local_file_path,
        content_sha256=document.content_sha256,
        comment=document.comment,
        need_recipient_signature=bool(document.need_recipient_signature),
        need_receipt=bool(document.need_receipt),
        is_draft=bool(document.is_draft),
        message_id=document.message_id,
        entity_id=document.entity_id,
        status=document.status,
        docflow_is_finished=document.docflow_is_finished,
        docflow_status_severity=document.docflow_status_severity,
        docflow_status_text=document.docflow_status_text,
        recipient_response_status=document.recipient_response_status,
        revocation_status=document.revocation_status,
        delivered_at=document.delivered_at,
        gis_mt_receipts=gis_receipts(document.last_status_payload),
        status_checked_at=document.status_checked_at,
        error_details=document.error_details,
        metadata=document.metadata_json or {},
        raw_response=document.raw_response or {},
        created_at=document.created_at,
        sent_at=document.sent_at,
    )


def _normalize_organizations(payload: dict[str, Any]) -> list[DiadocOrganizationOut]:
    organizations = []
    for item in payload.get("Organizations") or []:
        boxes = []
        for box in item.get("Boxes") or []:
            boxes.append(
                {
                    "box_id": box.get("BoxId"),
                    "box_id_guid": box.get("BoxIdGuid"),
                    "title": box.get("Title"),
                    "invoice_format_version": box.get("InvoiceFormatVersion"),
                    "encrypted_documents_allowed": box.get("EncryptedDocumentsAllowed"),
                }
            )
        organizations.append(
            DiadocOrganizationOut(
                org_id=item.get("OrgIdGuid") or item.get("OrgId"),
                inn=item.get("Inn"),
                kpp=item.get("Kpp"),
                full_name=item.get("FullName"),
                short_name=item.get("ShortName"),
                is_active=item.get("IsActive"),
                is_test=item.get("IsTest"),
                boxes=boxes,
            )
        )
    return organizations


def _normalize_documents(payload: dict[str, Any]) -> DiadocDocumentListOut:
    documents = []
    for item in payload.get("Documents") or []:
        documents.append(
            DiadocDocumentListItem(
                message_id=str(item.get("MessageId") or ""),
                entity_id=str(item.get("EntityId") or ""),
                index_key=item.get("IndexKey"),
                file_name=item.get("FileName"),
                document_date=item.get("DocumentDate"),
                document_number=item.get("DocumentNumber"),
                counteragent_box_id=item.get("CounteragentBoxId"),
                delivery_timestamp_ticks=item.get("DeliveryTimestampTicks"),
                send_timestamp_ticks=item.get("SendTimestampTicks"),
                raw=item,
            )
        )
    return DiadocDocumentListOut(
        total_count=int(payload.get("TotalCount") or 0),
        has_more_results=bool(payload.get("HasMoreResults")),
        documents=documents,
    )


def _resolve_box_id_guid(integration, override_box_id_guid: str | None) -> str:
    box_id_guid = override_box_id_guid or integration.box_id_guid
    if not box_id_guid:
        raise HTTPException(
            status_code=400,
            detail=("Diadoc box is not selected. " "Select a box via /diadoc/settings first."),
        )
    return box_id_guid


@router.get(
    "/status",
    response_model=DiadocStatusOut,
    status_code=status.HTTP_200_OK,
)
async def get_diadoc_status(
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    integration = await crud_diadoc_integration_settings.get_or_create(session)
    result = _integration_to_status(integration)
    queue = await event_queue_summary(
        session,
        environment=normalize_diadoc_environment(integration.environment),
        box_id_guid=integration.box_id_guid,
    )
    result.event_feed_initialized = queue["initialized"]
    result.event_feed_last_polled_at = queue["last_polled_at"]
    result.events_pending = queue["pending"]
    result.events_retrying = queue["error"]
    result.events_failed = queue["failed"]
    result.events_failed_examples = queue["failed_examples"]
    return result


@router.post(
    "/events/retry-failed",
    status_code=status.HTTP_200_OK,
)
async def retry_failed_diadoc_events(
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    """Возвращает в очередь события, остановленные после предела повторов."""
    integration = await crud_diadoc_integration_settings.get_or_create(session)
    if not integration.box_id_guid:
        raise HTTPException(status_code=400, detail="Ящик Диадока не выбран")
    count = await retry_failed_events(
        session,
        environment=normalize_diadoc_environment(integration.environment),
        box_id_guid=integration.box_id_guid,
    )
    await session.commit()
    return {"requeued": count}


@router.post(
    "/oauth/init",
    response_model=DiadocOAuthInitResponse,
    status_code=status.HTTP_200_OK,
)
async def init_diadoc_oauth(
    payload: DiadocOAuthInitRequest | None = Body(default=None),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    integration = await crud_diadoc_integration_settings.get_or_create(session)
    if payload and payload.environment:
        integration = await crud_diadoc_integration_settings.update(
            session,
            {"environment": payload.environment.value},
        )
    try:
        auth_url = build_diadoc_auth_url(integration.environment)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return DiadocOAuthInitResponse(auth_url=auth_url)


@router.get(
    "/oauth/callback",
    include_in_schema=False,
)
async def diadoc_oauth_callback(
    code: str | None = Query(default=None),
    state: str | None = Query(default=None),
    error: str | None = Query(default=None),
    session: AsyncSession = Depends(get_session),
):
    if error:
        return HTMLResponse(
            f"<h3>Diadoc OAuth error</h3><p>{error}</p>",
            status_code=400,
        )
    if not code or not state:
        return HTMLResponse(
            "<h3>Diadoc OAuth error</h3>" "<p>Missing code or state.</p>",
            status_code=400,
        )
    environment = parse_diadoc_oauth_state(state)
    if not environment:
        return HTMLResponse(
            "<h3>Diadoc OAuth error</h3><p>Invalid state.</p>",
            status_code=400,
        )
    integration = await crud_diadoc_integration_settings.get_or_create(session)
    try:
        tokens = await exchange_diadoc_code_for_tokens(code)
        access_token = str(tokens.get("access_token") or "").strip()
        if not access_token:
            raise RuntimeError("Diadoc access token not returned")
        client = DiadocClient(access_token=access_token)
        user_payload = await client.get_my_user()
        organizations_payload = await client.get_my_organizations(auto_register=False)
        await save_diadoc_authorization(
            session=session,
            integration=integration,
            tokens=tokens,
            environment=environment,
            user_payload=user_payload,
            organizations_payload=organizations_payload,
        )
    except Exception as exc:
        logger.error("Diadoc OAuth exchange failed: %s", exc)
        return HTMLResponse(
            "<h3>Diadoc OAuth error</h3>" "<p>Token exchange failed.</p>",
            status_code=400,
        )
    return HTMLResponse("<h3>Диадок подключен</h3>" "<p>Можно закрыть это окно.</p>")


@router.post(
    "/disconnect",
    response_model=DiadocStatusOut,
    status_code=status.HTTP_200_OK,
)
async def disconnect_diadoc(
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    integration = await crud_diadoc_integration_settings.clear_connection(session)
    return _integration_to_status(integration)


@router.put(
    "/settings",
    response_model=DiadocStatusOut,
    status_code=status.HTTP_200_OK,
)
async def update_diadoc_settings(
    payload: DiadocSettingsUpdate,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    integration = await crud_diadoc_integration_settings.get_or_create(session)
    data = payload.model_dump(exclude_unset=True)
    environment = data.get("environment")
    if environment is not None:
        environment_value = environment.value
        if normalize_diadoc_environment(integration.environment) != environment_value:
            integration.refresh_token = None
            integration.access_token = None
            integration.token_type = None
            integration.token_scope = None
            integration.access_token_expires_at = None
            integration.connected_user_id = None
            integration.connected_user_name = None
            integration.connected_at = None
            integration.organization_id = None
            integration.organization_name = None
            integration.organization_inn = None
            integration.organization_kpp = None
            integration.box_id = None
            integration.box_id_guid = None
        integration.environment = environment_value
        data.pop("environment", None)
    if data.get("outbound_auto_draft_enabled") and not integration.outbound_auto_draft_enabled:
        # Конвейер берёт только реализации, проведённые после включения.
        integration.outbound_auto_draft_from = now_moscow()
    if data.get("outbound_upd_email_enabled") and not integration.outbound_upd_email_enabled:
        integration.outbound_upd_email_from = now_moscow()
    for key, value in data.items():
        setattr(integration, key, value)
    integration.last_error = None
    session.add(integration)
    await session.commit()
    await session.refresh(integration)
    return _integration_to_status(integration)


@router.get(
    "/organizations",
    response_model=list[DiadocOrganizationOut],
    status_code=status.HTTP_200_OK,
)
async def list_diadoc_organizations(
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        integration, client = await get_diadoc_client_for_session(session)
        payload = await client.get_my_organizations(auto_register=False)
        integration.last_sync_at = now_moscow()
        session.add(integration)
        await session.commit()
        return _normalize_organizations(payload)
    except Exception as exc:
        _raise_diadoc_http_error(exc)


async def _fill_counteragent_inn_suggestions(
    session: AsyncSession,
    items: list[DiadocCounteragentOut],
) -> None:
    """Подсказки привязки по ИНН для контрагентов без явной привязки.

    Один запрос по поставщикам и один по клиентам на весь список.
    """
    inns = sorted(
        {
            str(item.inn or "").strip()
            for item in items
            if str(item.inn or "").strip()
            and (item.mapped_provider_id is None or item.mapped_customer_id is None)
        }
    )
    if not inns:
        return
    provider_rows = (
        await session.execute(
            select(Provider.id, Provider.name, Provider.inn).where(Provider.inn.in_(inns))
        )
    ).all()
    customer_rows = (
        await session.execute(
            select(Customer.id, Customer.name, Customer.inn).where(Customer.inn.in_(inns))
        )
    ).all()
    providers_by_inn: dict[str, tuple[int, str]] = {}
    for provider_id, name, inn in provider_rows:
        providers_by_inn.setdefault(str(inn).strip(), (int(provider_id), str(name or "")))
    customers_by_inn: dict[str, tuple[int, str]] = {}
    for customer_id, name, inn in customer_rows:
        customers_by_inn.setdefault(str(inn).strip(), (int(customer_id), str(name or "")))
    for item in items:
        inn = str(item.inn or "").strip()
        if not inn:
            continue
        if item.mapped_provider_id is None and inn in providers_by_inn:
            item.suggested_provider_id, item.suggested_provider_name = providers_by_inn[inn]
        if item.mapped_customer_id is None and inn in customers_by_inn:
            item.suggested_customer_id, item.suggested_customer_name = customers_by_inn[inn]


@router.get(
    "/counteragents",
    response_model=DiadocCounteragentListOut,
    status_code=status.HTTP_200_OK,
)
async def list_diadoc_counteragents(
    query: str | None = Query(default=None),
    counteragent_status: str | None = Query(default=None),
    after_index_key: str | None = Query(default=None),
    page_size: int = Query(default=100, ge=1, le=100),
    box_id_guid: str | None = Query(default=None),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        integration, client = await get_diadoc_client_for_session(session)
        selected_box_id_guid = _resolve_box_id_guid(integration, box_id_guid)
        payload = await client.get_counteragents(
            my_box_id_guid=selected_box_id_guid,
            counteragent_status=counteragent_status,
            after_index_key=after_index_key,
            query=query,
            page_size=page_size,
        )
        items: list[DiadocCounteragentOut] = []
        for raw_row in payload.get("Counteragents") or []:
            row = flatten_counteragent(raw_row)
            box_ref = _extract_counteragent_box_id(row)
            provider_id = None
            provider_name = None
            customer_id = None
            customer_name = None
            if box_ref:
                provider_id = await resolve_provider_by_diadoc_counteragent_box(
                    session,
                    counteragent_box_id=box_ref,
                )
                if provider_id is not None:
                    provider = await crud_provider.get_by_id(
                        provider_id=provider_id,
                        session=session,
                    )
                    if provider is not None:
                        provider_name = provider.name
                customer = await resolve_customer_by_diadoc_counteragent_box(
                    session,
                    counteragent_box_id=box_ref,
                )
                if customer is not None:
                    customer_id = int(customer.id)
                    customer_name = customer.name
            items.append(
                DiadocCounteragentOut(
                    box_id_guid=box_ref or "",
                    box_id=str(row.get("BoxId") or "") or None,
                    full_name=(str(row.get("FullName") or "").strip() or None),
                    short_name=(str(row.get("ShortName") or "").strip() or None),
                    inn=str(row.get("Inn") or "").strip() or None,
                    kpp=str(row.get("Kpp") or "").strip() or None,
                    status=_normalize_counteragent_status(row),
                    event_timestamp_ticks=(
                        int(
                            row.get("EventTimestampTicks")
                            or ((row.get("CounteragentInfo") or {}).get("EventTimestampTicks"))
                            or 0
                        )
                        or None
                    ),
                    last_event_comment=(
                        str(
                            row.get("LastEventComment")
                            or ((row.get("CounteragentInfo") or {}).get("LastEventComment"))
                            or ""
                        ).strip()
                        or None
                    ),
                    message_from_counteragent=(
                        str(
                            row.get("MessageFromCounteragent")
                            or ((row.get("CounteragentInfo") or {}).get("MessageFromCounteragent"))
                            or ""
                        ).strip()
                        or None
                    ),
                    message_to_counteragent=(
                        str(
                            row.get("MessageToCounteragent")
                            or ((row.get("CounteragentInfo") or {}).get("MessageToCounteragent"))
                            or ""
                        ).strip()
                        or None
                    ),
                    mapped_provider_id=provider_id,
                    mapped_provider_name=provider_name,
                    mapped_customer_id=customer_id,
                    mapped_customer_name=customer_name,
                    raw=raw_row,
                )
            )
        await _fill_counteragent_inn_suggestions(session, items)
        integration.last_sync_at = now_moscow()
        integration.last_error = None
        session.add(integration)
        await session.commit()
        raw_rows = payload.get("Counteragents") or []
        total_count = int(payload.get("TotalCount") or len(items))
        # Диадок не возвращает ключ продолжения для контрагентов: следующая
        # страница начинается после IndexKey последней записи.
        after_index_key = payload.get("AfterIndexKey")
        if not after_index_key and len(raw_rows) >= page_size and total_count > len(raw_rows):
            after_index_key = (raw_rows[-1] or {}).get("IndexKey")
        return DiadocCounteragentListOut(
            total_count=total_count,
            has_more_results=bool(payload.get("HasMoreResults") or after_index_key),
            after_index_key=after_index_key,
            counteragents=items,
        )
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.post(
    "/providers/{provider_id}/bind-counteragent",
    response_model=ProviderExternalReferenceOut,
    status_code=status.HTTP_200_OK,
)
async def bind_provider_to_diadoc_counteragent(
    provider_id: int,
    payload: DiadocProviderBindingIn,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        reference = await crud_provider.upsert_external_reference(
            provider_id=provider_id,
            obj_in=ProviderExternalReferenceCreate(
                source_system=payload.source_system,
                external_supplier_name=payload.counteragent_box_id,
                is_active=payload.is_active,
            ),
            session=session,
        )
        return ProviderExternalReferenceOut.model_validate(reference)
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.post(
    "/customers/{customer_id}/bind-counteragent",
    response_model=CustomerExternalReferenceOut,
    status_code=status.HTTP_200_OK,
)
async def bind_customer_to_diadoc_counteragent(
    customer_id: int,
    payload: DiadocCustomerBindingIn,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        reference = await crud_customer.upsert_external_reference(
            customer_id=customer_id,
            obj_in=CustomerExternalReferenceCreate(
                source_system=payload.source_system,
                external_customer_name=payload.counteragent_box_id,
                is_active=payload.is_active,
            ),
            session=session,
        )
        return CustomerExternalReferenceOut.model_validate(reference)
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.get(
    "/documents",
    response_model=DiadocDocumentListOut,
    status_code=status.HTTP_200_OK,
)
async def list_diadoc_documents(
    box_id_guid: str | None = Query(default=None),
    filter_category: str = Query(default="Any.Inbound"),
    count: int = Query(default=50, ge=1, le=100),
    after_index_key: str | None = Query(default=None),
    counteragent_box_id: str | None = Query(default=None),
    document_number: str | None = Query(default=None),
    from_document_date: date | None = Query(default=None),
    to_document_date: date | None = Query(default=None),
    sort_direction: str = Query(
        default="Descending",
        pattern="^(Ascending|Descending)$",
    ),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        integration, client = await get_diadoc_client_for_session(session)
        selected_box_id_guid = _resolve_box_id_guid(integration, box_id_guid)
        payload = await client.get_documents(
            box_id_guid=selected_box_id_guid,
            filter_category=filter_category,
            count=count,
            after_index_key=after_index_key,
            counteragent_box_id=counteragent_box_id,
            document_number=document_number,
            from_document_date=from_document_date,
            to_document_date=to_document_date,
            sort_direction=sort_direction,
        )
        integration.last_sync_at = now_moscow()
        session.add(integration)
        await session.commit()
        return _normalize_documents(payload)
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.post(
    "/sync/inbound",
    response_model=DiadocInboundSyncResult,
    status_code=status.HTTP_200_OK,
)
async def sync_diadoc_inbound_documents(
    payload: DiadocInboundSyncRequest,
    box_id_guid: str | None = Query(default=None),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        integration, client = await get_diadoc_client_for_session(session)
        selected_box_id_guid = _resolve_box_id_guid(integration, box_id_guid)
        result = await sync_diadoc_incoming_documents(
            session=session,
            client=client,
            environment=normalize_diadoc_environment(integration.environment),
            box_id_guid=selected_box_id_guid,
            filter_category=payload.filter_category,
            count=min(payload.count, 100),
            after_index_key=payload.after_index_key,
            counteragent_box_id=payload.counteragent_box_id,
            document_number=payload.document_number,
            from_document_date=payload.from_document_date,
            to_document_date=payload.to_document_date,
            sort_direction=payload.sort_direction,
            download_content=payload.download_content,
            register_supplier_message=payload.register_supplier_message,
            process_supplier_message=payload.process_supplier_message,
            process_not_before=(
                None
                if payload.ignore_process_from
                else integration.inbound_process_from
            ),
        )
        integration.last_sync_at = now_moscow()
        integration.inbound_last_sync_at = integration.last_sync_at
        integration.inbound_last_error = (
            "; ".join(str(item) for item in result.get("errors", [])[:5])[:2000] or None
        )
        integration.last_error = integration.inbound_last_error
        session.add(integration)
        await session.commit()
        return DiadocInboundSyncResult(**result)
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.get(
    "/inbound-documents",
    response_model=list[DiadocInboundDocumentOut],
    status_code=status.HTTP_200_OK,
)
async def list_diadoc_inbound_documents_endpoint(
    document_id: int | None = Query(default=None),
    provider_id: int | None = Query(default=None),
    registered_only: bool | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=300),
    attention_only: bool = Query(
        default=False,
        description="Только документы, требующие внимания сотрудника",
    ),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    rows = await list_diadoc_incoming_documents(
        session,
        document_id=document_id,
        provider_id=provider_id,
        registered_only=registered_only,
        # Признак вычисляется по связанным данным, поэтому отбираем из
        # более широкой выборки последних документов.
        limit=_ATTENTION_SCAN_LIMIT if attention_only else limit,
    )
    statuses = await _correction_statuses(session, rows)
    integration = await crud_diadoc_integration_settings.get_or_create(session)
    process_from = integration.inbound_process_from
    result = [_incoming_document_to_out(row, statuses, process_from) for row in rows]
    if attention_only:
        result = [row for row in result if row.attention_reason][:limit]
    return result


@router.post(
    "/merge-duplicate-receipts",
    status_code=status.HTTP_200_OK,
)
async def merge_duplicate_receipts_endpoint(
    apply: bool = Query(default=False),
    document_id: int | None = Query(default=None),
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(require_admin),
):
    """Дубли поступлений: документ пришёл по почте и через Диадок.

    По умолчанию только предпросмотр; apply=true распроводит и удаляет
    дубль из Диадока, оставляя более раннее поступление из письма."""
    from dz_fastapi.services.supplier_document_dedup import (
        find_diadoc_documents_with_duplicate_receipts,
        merge_diadoc_duplicate_receipt,
    )

    ids = (
        [document_id]
        if document_id is not None
        else await find_diadoc_documents_with_duplicate_receipts(session)
    )
    results = []
    # id читаем до цикла: после commit/expire_all объект пользователя
    # устаревает, и обращение к его атрибутам вне greenlet падает.
    acting_user_id = int(current_user.id)
    for doc_id in ids:
        outcome = await merge_diadoc_duplicate_receipt(
            session,
            document_id=doc_id,
            user_id=acting_user_id,
            apply=apply,
        )
        if outcome["status"] != "none":
            results.append(outcome)
    return {"applied": apply, "found": len(results), "items": results}


@router.post(
    "/inbound-documents/{document_id}/register",
    response_model=DiadocInboundDocumentRegisterResult,
    status_code=status.HTTP_200_OK,
)
async def register_diadoc_inbound_document(
    document_id: int,
    payload: DiadocInboundDocumentRegisterIn,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    document = await get_diadoc_incoming_document(
        session,
        document_id=document_id,
    )
    if document is None:
        raise HTTPException(status_code=404, detail="Document not found")
    try:
        if payload.download_content_if_missing and not document.local_file_path:
            integration, client = await get_diadoc_client_for_session(session)
            if normalize_diadoc_environment(
                integration.environment
            ) != normalize_diadoc_environment(document.environment):
                raise HTTPException(
                    status_code=400,
                    detail=(
                        "Document environment does not match current "
                        "Diadoc integration environment"
                    ),
                )
            await ensure_diadoc_document_content(
                session,
                client=client,
                document=document,
            )
        message_row = await register_diadoc_document_as_supplier_message(
            session,
            document=document,
            provider_id=payload.provider_id,
            response_config_id=payload.response_config_id,
        )
        return DiadocInboundDocumentRegisterResult(
            document_id=int(document.id),
            provider_id=int(message_row.provider_id),
            supplier_order_message_id=int(message_row.id),
            response_config_id=message_row.response_config_id,
            detail=("Диадок-документ зарегистрирован во входящих " "документах поставщика"),
        )
    except HTTPException:
        raise
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.post(
    "/inbound-documents/{document_id}/resolve-mismatch",
    response_model=DiadocMismatchResolveOut,
    status_code=status.HTTP_200_OK,
)
async def resolve_diadoc_inbound_mismatch_endpoint(
    document_id: int,
    payload: DiadocMismatchResolveIn,
    session: AsyncSession = Depends(get_session),
    user: User = Depends(require_admin),
):
    try:
        result = await resolve_amount_mismatch(
            session,
            document_id=document_id,
            action=payload.action,
            user_id=getattr(user, "id", None),
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    outcome = result.get("status")
    details = {
        "applied": "Данные Диадок применены, поступление пересоздано",
        "dismissed": "Оставлена версия из письма; Диадок-документ привязан",
        "correction_required": (
            "Поступление уже проведено: остатки не менялись, создана КСФ " "для корректировки"
        ),
    }
    return DiadocMismatchResolveOut(
        document_id=document_id,
        status=str(outcome),
        receipt_ids=[int(i) for i in (result.get("receipt_ids") or [])],
        correction_id=result.get("correction_id"),
        detail=details.get(str(outcome), str(outcome)),
    )


@router.post(
    "/inbound-documents/{document_id}/acknowledge-mismatch",
    response_model=DiadocInboundDocumentOut,
    status_code=status.HTTP_200_OK,
)
async def acknowledge_diadoc_inbound_mismatch_endpoint(
    document_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        await acknowledge_mismatch(session, document_id=document_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    document = await get_diadoc_incoming_document(session, document_id=document_id)
    return _incoming_document_to_out(document, await _correction_statuses(session, [document]))


@router.post(
    "/inbound-documents/{document_id}/process",
    response_model=DiadocInboundDocumentProcessResult,
    status_code=status.HTTP_200_OK,
)
async def process_diadoc_inbound_document_endpoint(
    document_id: int,
    payload: DiadocInboundDocumentProcessIn,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    document = await get_diadoc_incoming_document(
        session,
        document_id=document_id,
    )
    if document is None:
        raise HTTPException(status_code=404, detail="Document not found")
    try:
        client = None
        if payload.download_content_if_missing and not document.local_file_path:
            integration, client = await get_diadoc_client_for_session(session)
            if normalize_diadoc_environment(
                integration.environment
            ) != normalize_diadoc_environment(document.environment):
                raise HTTPException(
                    status_code=400,
                    detail=(
                        "Document environment does not match current "
                        "Diadoc integration environment"
                    ),
                )
        result = await process_diadoc_incoming_document(
            session,
            document=document,
            provider_id=payload.provider_id,
            response_config_id=payload.response_config_id,
            download_content_if_missing=payload.download_content_if_missing,
            register_if_needed=payload.register_if_needed,
            client=client,
            reprocess_draft=payload.reprocess_draft,
        )
        dedup_details = {
            "linked": "Тот же документ уже получен по почте — привязан к "
            "существующему поступлению, дубль не создан",
            "duplicate": "Дубль уже загруженного документа — не обработан",
            "applied": "Сумма отличалась от письма — применены данные " "Диадока (Диадок главнее)",
            "mismatch": "Расхождение по сумме — нужно решение администратора",
            "customer": "Документ по нашей продаже клиенту — поступление " "не создаётся",
            "unknown": "Направление документа не определено — нужно " "решение вручную",
            "skipped": "Не поступление (счёт на оплату и т.п.) — пропущено",
        }
        detail = (
            dedup_details[result["dedup_action"]]
            if result.get("dedup_action") in dedup_details
            else (
                "КСФ зарегистрирована; сопоставьте строки с исходным приходом"
                if result.get("correction_id")
                else (
                    "Диадок-документ уже был обработан ранее"
                    if result.get("already_processed")
                    else "Диадок-документ обработан и передан в поступления"
                )
            )
        )
        return DiadocInboundDocumentProcessResult(
            document_id=int(document.id),
            provider_id=int(result.get("provider_id") or 0),
            supplier_order_message_id=int(result.get("message_id") or 0),
            response_config_id=(
                int(result["response_config_id"])
                if result.get("response_config_id") is not None
                else None
            ),
            receipt_ids=[int(receipt_id) for receipt_id in (result.get("receipt_ids") or [])],
            correction_id=(int(result["correction_id"]) if result.get("correction_id") else None),
            already_processed=bool(result.get("already_processed")),
            processed_messages=int(result.get("processed_messages") or 0),
            parsed_response_files=int(result.get("parsed_response_files") or 0),
            recognized_positions=int(result.get("recognized_positions") or 0),
            unresolved_positions=int(result.get("unresolved_positions") or 0),
            unresolved_examples=[str(item) for item in (result.get("unresolved_examples") or [])],
            created_receipts=int(result.get("created_receipts") or 0),
            updated_receipts=int(result.get("updated_receipts") or 0),
            posted_receipts=int(result.get("posted_receipts") or 0),
            receipt_items_added=int(result.get("receipt_items_added") or 0),
            updated_items=int(result.get("updated_items") or 0),
            skipped_messages=int(result.get("skipped_messages") or 0),
            message_type=(
                str(result.get("message_type")) if result.get("message_type") is not None else None
            ),
            import_error_details=(
                str(result.get("import_error_details"))
                if result.get("import_error_details") is not None
                else None
            ),
            detail=detail,
        )
    except HTTPException:
        raise
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.get(
    "/outbound-documents",
    response_model=list[DiadocOutgoingDocumentOut],
    status_code=status.HTTP_200_OK,
)
async def list_diadoc_outbound_documents_endpoint(
    document_id: int | None = Query(default=None),
    customer_id: int | None = Query(default=None),
    provider_id: int | None = Query(default=None),
    source_type: str | None = Query(default=None),
    source_id: int | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=300),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    rows = await list_diadoc_outgoing_documents(
        session,
        document_id=document_id,
        customer_id=customer_id,
        provider_id=provider_id,
        source_type=source_type,
        source_id=source_id,
        limit=limit,
    )
    return [_outgoing_document_to_out(row) for row in rows]


@router.post(
    "/sync/outbound-documents",
    status_code=status.HTTP_200_OK,
    summary="Загрузить исходящие документы, отправленные не из системы",
)
async def sync_diadoc_external_outbound_documents(
    days: int = Query(default=30, ge=1, le=730),
    download_content: bool = Query(default=True),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    """История исходящих из Диадока (веб, 1С): заводит те, которых у нас нет."""
    from datetime import timedelta

    from dz_fastapi.services.diadoc_outbound_import import sync_external_outgoing_documents

    try:
        integration, client = await get_diadoc_client_for_session(session)
        if not integration.box_id_guid:
            raise HTTPException(status_code=400, detail="Ящик Диадока не выбран")
        return await sync_external_outgoing_documents(
            session,
            client=client,
            environment=normalize_diadoc_environment(integration.environment),
            box_id_guid=str(integration.box_id_guid),
            from_document_date=now_moscow().date() - timedelta(days=days),
            download_content=download_content,
        )
    except HTTPException:
        raise
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.post(
    "/sync/outbound-shipments",
    status_code=status.HTTP_200_OK,
    summary="Создать реализации по внешним исходящим УПД",
)
async def sync_diadoc_outbound_shipments(
    limit: int = Query(default=200, ge=1, le=1000),
    rebuild: bool = Query(
        default=False,
        description="Сначала удалить импортные реализации и собрать заново",
    ),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    """Импортные реализации (статус «imported») по УПД, отправленным вне системы."""
    from dz_fastapi.services.diadoc_shipment_import import (
        import_pending_upd_shipments,
        rebuild_imported_shipments,
    )

    try:
        integration, _client = await get_diadoc_client_for_session(session)
        environment = normalize_diadoc_environment(integration.environment)
        removed = None
        if rebuild:
            removed = await rebuild_imported_shipments(session, environment=environment)
        result = await import_pending_upd_shipments(session, environment=environment, limit=limit)
        if removed is not None:
            result["removed"] = removed
        return result
    except HTTPException:
        raise
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.post(
    "/sync/outbound-status",
    response_model=DiadocOutboundStatusSyncResult,
    status_code=status.HTTP_200_OK,
    summary="Обновить статусы незавершённых исходящих документов",
)
async def sync_diadoc_outbound_statuses(
    limit: int = Query(default=100, ge=1, le=300),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        integration, client = await get_diadoc_client_for_session(session)
        result = await refresh_diadoc_outgoing_statuses(
            session,
            client=client,
            environment=normalize_diadoc_environment(integration.environment),
            limit=limit,
        )
        integration.last_sync_at = now_moscow()
        integration.outbound_last_sync_at = integration.last_sync_at
        integration.outbound_last_error = (
            "; ".join(str(item) for item in result.get("errors", [])[:5])[:2000] or None
        )
        integration.last_error = integration.outbound_last_error
        session.add(integration)
        await session.commit()
        return DiadocOutboundStatusSyncResult(**result)
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.post(
    "/outbound-documents/{document_id}/refresh-status",
    response_model=DiadocOutgoingDocumentOut,
    status_code=status.HTTP_200_OK,
    summary="Обновить статус одного исходящего документа",
)
async def refresh_diadoc_outbound_document_status(
    document_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    document = await session.get(DiadocOutgoingDocument, document_id)
    if document is None:
        raise HTTPException(status_code=404, detail="Document not found")
    try:
        integration, client = await get_diadoc_client_for_session(session)
        if normalize_diadoc_environment(integration.environment) != normalize_diadoc_environment(
            document.environment
        ):
            raise HTTPException(
                status_code=400,
                detail=(
                    "Document environment does not match current " "Diadoc integration environment"
                ),
            )
        document = await refresh_outgoing_document_status(
            session,
            client=client,
            document=document,
        )
        return _outgoing_document_to_out(document)
    except HTTPException:
        raise
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.get(
    "/inbound-documents/{document_id}/acceptance",
    response_model=DiadocAcceptanceOut,
    summary="Сверка входящего УПД с проведённой приёмкой перед подписью",
)
async def get_inbound_document_acceptance(
    document_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    document = await get_diadoc_incoming_document(session, document_id=document_id)
    if document is None:
        raise HTTPException(status_code=404, detail="Document not found")
    sign_block_reason = _incoming_sign_block_reason(
        document,
        await _correction_statuses(session, [document]),
    )
    summary: dict[str, Any] = {}
    if effective_category(document) == "upd":
        summary = await acceptance_summary(session, document)
        if not summary["checked"]:
            sign_block_reason = sign_block_reason or summary["reason"]
    return DiadocAcceptanceOut(
        **summary,
        can_sign_incoming=sign_block_reason is None,
        sign_block_reason=sign_block_reason,
    )


@router.post(
    "/inbound-documents/{document_id}/sign/start",
    response_model=DiadocCloudSignTaskOut,
    status_code=status.HTTP_200_OK,
    summary="Подписать входящий УПД или УКД облачной подписью (шаг 1: SMS)",
)
async def start_sign_inbound_document(
    document_id: int,
    payload: DiadocInboundSignStartIn | None = Body(default=None),
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(require_admin),
):
    # Читаем до запросов: после commit объект пользователя устаревает.
    initiated_by_user_id = int(current_user.id)
    initiated_by = str(getattr(current_user, "email", "") or "")
    document = await get_diadoc_incoming_document(session, document_id=document_id)
    if document is None:
        raise HTTPException(status_code=404, detail="Document not found")
    sign_block_reason = _incoming_sign_block_reason(
        document,
        await _correction_statuses(session, [document]),
    )
    if sign_block_reason is not None:
        raise HTTPException(status_code=409, detail=sign_block_reason)
    options = payload or DiadocInboundSignStartIn()
    try:
        integration, client = await get_diadoc_client_for_session(session)
        if normalize_diadoc_environment(integration.environment) != normalize_diadoc_environment(
            document.environment
        ):
            raise HTTPException(
                status_code=400,
                detail=(
                    "Document environment does not match current " "Diadoc integration environment"
                ),
            )
        task = await start_incoming_sign_task(
            session,
            client=client,
            integration=integration,
            document=document,
            include_receipt=options.include_receipt,
            total_code=options.total_code,
            audit={
                "initiated_by_user_id": initiated_by_user_id,
                "initiated_by": initiated_by,
            },
        )
        return DiadocCloudSignTaskOut.model_validate(task)
    except ReceiptAcceptanceBlocked as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except HTTPException:
        raise
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.post(
    "/outbound-documents/{document_id}/revoke/start",
    response_model=DiadocCloudSignTaskOut,
    status_code=status.HTTP_200_OK,
    summary="Запросить аннулирование документа (шаг 1: SMS)",
)
async def start_revoke_outbound_document(
    document_id: int,
    payload: DiadocRevokeStartIn | None = Body(default=None),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    document = await session.get(DiadocOutgoingDocument, document_id)
    if document is None:
        raise HTTPException(status_code=404, detail="Document not found")
    try:
        integration, client = await get_diadoc_client_for_session(session)
        task = await start_revoke_outgoing_task(
            session,
            client=client,
            integration=integration,
            document=document,
            comment=(payload.comment if payload else None),
        )
        return DiadocCloudSignTaskOut.model_validate(task)
    except HTTPException:
        raise
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.post(
    "/outbound-documents/send-signed-batch/start",
    response_model=DiadocCloudSignTaskOut,
    status_code=status.HTTP_200_OK,
    summary="Подписать и отправить несколько черновиков одной SMS (шаг 1)",
)
async def start_send_signed_outbound_batch(
    document_ids: list[int] = Body(..., embed=True, min_length=1),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from dz_fastapi.services.diadoc_cloud_sign import start_send_outgoing_batch_task

    unique_ids = list(dict.fromkeys(int(value) for value in document_ids))
    documents = []
    for document_id in unique_ids:
        document = await session.get(DiadocOutgoingDocument, document_id)
        if document is None:
            raise HTTPException(status_code=404, detail=f"Document {document_id} not found")
        documents.append(document)
    try:
        integration, client = await get_diadoc_client_for_session(session)
        task = await start_send_outgoing_batch_task(
            session, client=client, documents=documents
        )
        return DiadocCloudSignTaskOut.model_validate(task)
    except HTTPException:
        raise
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.post(
    "/outbound-documents/{document_id}/send-signed/start",
    response_model=DiadocCloudSignTaskOut,
    status_code=status.HTTP_200_OK,
    summary="Подписать и отправить черновик (шаг 1: SMS)",
)
async def start_send_signed_outbound_document(
    document_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    document = await session.get(DiadocOutgoingDocument, document_id)
    if document is None:
        raise HTTPException(status_code=404, detail="Document not found")
    try:
        integration, client = await get_diadoc_client_for_session(session)
        task = await start_send_outgoing_task(
            session,
            client=client,
            document=document,
        )
        return DiadocCloudSignTaskOut.model_validate(task)
    except HTTPException:
        raise
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.post(
    "/cloud-sign-tasks/{task_id}/confirm",
    response_model=DiadocCloudSignTaskOut,
    status_code=status.HTTP_200_OK,
    summary="Подтвердить облачную подпись SMS-кодом (шаг 2)",
)
async def confirm_cloud_sign_task_endpoint(
    task_id: int,
    payload: DiadocCloudSignConfirmIn,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    task = await session.get(DiadocCloudSignTask, task_id)
    if task is None:
        raise HTTPException(status_code=404, detail="Task not found")
    try:
        integration, client = await get_diadoc_client_for_session(session)
        task = await confirm_cloud_sign_task(
            session,
            client=client,
            task=task,
            confirmation_code=payload.code,
        )
        return DiadocCloudSignTaskOut.model_validate(task)
    except (ShipmentMarkingBlocked, ReceiptAcceptanceBlocked) as exc:
        raise HTTPException(
            status_code=409,
            detail=f"{exc}. После устранения причины запросите новый код из SMS.",
            headers={"X-Cloud-Sign-State": "error"},
        ) from exc
    except HTTPException:
        raise
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.get(
    "/cloud-sign-tasks/{task_id}",
    response_model=DiadocCloudSignTaskOut,
    status_code=status.HTTP_200_OK,
)
async def get_cloud_sign_task(
    task_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    task = await session.get(DiadocCloudSignTask, task_id)
    if task is None:
        raise HTTPException(status_code=404, detail="Task not found")
    return DiadocCloudSignTaskOut.model_validate(task)


@router.post(
    "/inbound-documents/{document_id}/reject/start",
    response_model=DiadocCloudSignTaskOut,
    status_code=status.HTTP_200_OK,
    summary="Отказать в подписи входящего документа (шаг 1: SMS)",
)
async def start_reject_inbound_document(
    document_id: int,
    payload: DiadocRevokeStartIn,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    document = await get_diadoc_incoming_document(session, document_id=document_id)
    if document is None:
        raise HTTPException(status_code=404, detail="Document not found")
    try:
        integration, client = await get_diadoc_client_for_session(session)
        task = await start_reject_incoming_task(
            session,
            client=client,
            integration=integration,
            document=document,
            comment=str(payload.comment or ""),
        )
        return DiadocCloudSignTaskOut.model_validate(task)
    except HTTPException:
        raise
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.get(
    "/print-form",
    summary="Печатная форма документа (PDF)",
)
async def diadoc_print_form(
    message_id: str = Query(...),
    entity_id: str = Query(...),
    box_id_guid: str | None = Query(default=None),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        integration, client = await get_diadoc_client_for_session(session)
        selected_box_id_guid = _resolve_box_id_guid(integration, box_id_guid)
        content = await client.generate_print_form(
            box_id_guid=selected_box_id_guid,
            message_id=message_id,
            document_id=entity_id,
        )
        filename = quote(f"diadoc_{message_id[:8]}_{entity_id[:8]}.pdf")
        return Response(
            content=content,
            media_type="application/pdf",
            headers={"Content-Disposition": (f"attachment; filename*=UTF-8''{filename}")},
        )
    except HTTPException:
        raise
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.post(
    "/outbound-documents",
    response_model=DiadocOutgoingDocumentOut,
    status_code=status.HTTP_200_OK,
)
async def create_diadoc_outbound_document(
    payload: DiadocOutgoingDocumentCreateIn,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        integration, client = await get_diadoc_client_for_session(session)
        from_box_id_guid = _resolve_box_id_guid(integration, None)
        to_box_id_guid = str(payload.to_box_id_guid or "").strip() or None
        if not to_box_id_guid and payload.customer_id is not None:
            to_box_id_guid = await resolve_diadoc_box_for_customer(
                session,
                customer_id=int(payload.customer_id),
            )
        if not to_box_id_guid and payload.provider_id is not None:
            to_box_id_guid = await resolve_diadoc_box_for_provider(
                session,
                provider_id=int(payload.provider_id),
            )
        if not to_box_id_guid:
            raise HTTPException(
                status_code=400,
                detail=(
                    "Recipient Diadoc box is not resolved. "
                    "Pass to_box_id_guid or bind provider/customer to "
                    "counteragent box."
                ),
            )
        outgoing = await post_diadoc_outgoing_document(
            session,
            client=client,
            environment=normalize_diadoc_environment(integration.environment),
            from_box_id_guid=from_box_id_guid,
            to_box_id_guid=to_box_id_guid,
            customer_id=payload.customer_id,
            provider_id=payload.provider_id,
            file_name=payload.file_name,
            content_base64=payload.content_base64,
            signature_base64=payload.signature_base64,
            comment=payload.comment,
            need_recipient_signature=payload.need_recipient_signature,
            need_receipt=payload.need_receipt,
            send_mode=payload.send_mode.value,
            type_named_id=payload.type_named_id,
            document_function=payload.document_function,
            document_version=payload.document_version,
            document_number=payload.document_number,
            document_date=payload.document_date,
            metadata=payload.metadata,
            source_type=payload.source_type,
            source_id=payload.source_id,
        )
        integration.last_sync_at = now_moscow()
        integration.last_error = None
        session.add(integration)
        await session.commit()
        return _outgoing_document_to_out(outgoing)
    except HTTPException:
        raise
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.get(
    "/outbound-readiness/shipment/{shipment_id}",
    response_model=DiadocShipmentFormalizedReadinessOut,
    status_code=status.HTTP_200_OK,
)
async def get_diadoc_outbound_readiness_for_shipment(
    shipment_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    integration = await crud_diadoc_integration_settings.get_or_create(session)
    try:
        result = await build_shipment_formalized_readiness(
            session,
            shipment_id=shipment_id,
            integration=integration,
        )
        return DiadocShipmentFormalizedReadinessOut(**result)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.post(
    "/outbound-readiness/shipment/{shipment_id}/marking-check",
    status_code=status.HTTP_200_OK,
    summary="Проверить КИЗ отгрузки (в т.ч. по ГИС МТ, если выполнен вход)",
)
async def check_diadoc_shipment_marking(
    shipment_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from dz_fastapi.services.diadoc_outgoing import _load_shipment_document
    from dz_fastapi.services.marking_shipment_check import check_shipment_marking

    document = await _load_shipment_document(session, shipment_id=shipment_id)
    if document is None:
        raise HTTPException(status_code=404, detail="Shipment document not found")
    return await check_shipment_marking(session, document, use_gis=True)


@router.get(
    "/outbound-readiness/shipments",
    response_model=list[DiadocShipmentFormalizedReadinessOut],
    status_code=status.HTTP_200_OK,
)
async def get_diadoc_outbound_readiness_for_shipments(
    shipment_ids: list[int] = Query(default_factory=list),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    if not shipment_ids:
        return []
    integration = await crud_diadoc_integration_settings.get_or_create(session)
    rows = await build_shipments_formalized_readiness(
        session,
        shipment_ids=shipment_ids,
        integration=integration,
    )
    return [DiadocShipmentFormalizedReadinessOut(**row) for row in rows]


@router.get(
    "/outbound-queue",
    summary="Очередь УПД к подписи и реализации, по которым УПД не создался",
)
async def diadoc_outbound_queue(
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from dz_fastapi.services.diadoc_outgoing_pipeline import signing_queue

    integration = await crud_diadoc_integration_settings.get_or_create(session)
    queue = await signing_queue(session)
    return {
        "enabled": bool(integration.outbound_auto_draft_enabled),
        "since": integration.outbound_auto_draft_from,
        "email_enabled": bool(integration.outbound_upd_email_enabled),
        **queue,
    }


@router.post(
    "/outbound-queue/run",
    summary="Создать черновики УПД по проведённым реализациям сейчас",
)
async def diadoc_outbound_queue_run(
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    from dz_fastapi.services.diadoc_outgoing_pipeline import auto_draft_posted_shipments

    try:
        integration, client = await get_diadoc_client_for_session(session)
        return await auto_draft_posted_shipments(
            session, client=client, integration=integration
        )
    except HTTPException:
        raise
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.post(
    "/outbound-documents/from-shipment/{shipment_id}",
    response_model=DiadocOutgoingDocumentOut,
    status_code=status.HTTP_200_OK,
)
async def create_diadoc_outbound_document_from_shipment(
    shipment_id: int,
    payload: DiadocShipmentOutboundCreateIn,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        integration, client = await get_diadoc_client_for_session(session)
        from_box_id_guid = _resolve_box_id_guid(integration, None)
        to_box_id_guid = str(payload.to_box_id_guid or "").strip() or None
        if not to_box_id_guid and payload.document_format.value == "nonformalized":
            preview_payload = await build_diadoc_payload_from_shipment(
                session,
                shipment_id=shipment_id,
                customer_id=payload.customer_id,
            )
            to_box_id_guid = await resolve_diadoc_box_for_customer(
                session,
                customer_id=int(preview_payload["customer_id"]),
            )
        if payload.document_format.value == "formalized_utd":
            readiness = await build_shipment_formalized_readiness(
                session,
                shipment_id=shipment_id,
                integration=integration,
            )
            if not readiness["ready_formalized"]:
                detail = "; ".join(readiness["missing_required_fields"]) or (
                    "Shipment is not ready for formalized UTD"
                )
                raise HTTPException(status_code=400, detail=detail)
            shipment_payload = await build_formalized_diadoc_payload_from_shipment(
                session,
                client=client,
                integration=integration,
                shipment_id=shipment_id,
                customer_id=payload.customer_id,
                to_box_id_guid=to_box_id_guid,
            )
            to_box_id_guid = str(shipment_payload.get("to_box_id_guid") or "").strip() or None
        else:
            shipment_payload = await build_diadoc_payload_from_shipment(
                session,
                shipment_id=shipment_id,
                customer_id=payload.customer_id,
            )
            if not to_box_id_guid:
                to_box_id_guid = await resolve_diadoc_box_for_customer(
                    session,
                    customer_id=int(shipment_payload["customer_id"]),
                )
        if not to_box_id_guid:
            raise HTTPException(
                status_code=400,
                detail=(
                    "Recipient Diadoc box is not resolved for shipment "
                    "customer. Pass to_box_id_guid or bind customer to "
                    "counteragent box."
                ),
            )
        outgoing = await post_diadoc_outgoing_document(
            session,
            client=client,
            environment=normalize_diadoc_environment(integration.environment),
            from_box_id_guid=from_box_id_guid,
            to_box_id_guid=to_box_id_guid,
            customer_id=int(shipment_payload["customer_id"]),
            file_name=str(shipment_payload["file_name"]),
            content_base64=str(shipment_payload["content_base64"]),
            signature_base64=payload.signature_base64,
            comment=payload.comment,
            need_recipient_signature=payload.need_recipient_signature,
            need_receipt=payload.need_receipt,
            send_mode=payload.send_mode.value,
            type_named_id=(
                str(shipment_payload.get("type_named_id") or "").strip() or payload.type_named_id
            ),
            document_function=(shipment_payload.get("document_function")),
            document_version=(shipment_payload.get("document_version")),
            document_number=shipment_payload.get("document_number"),
            document_date=shipment_payload.get("document_date"),
            metadata=shipment_payload.get("metadata"),
            source_type=str(shipment_payload["source_type"]),
            source_id=int(shipment_payload["source_id"]),
        )
        integration.last_sync_at = now_moscow()
        integration.last_error = None
        session.add(integration)
        await session.commit()
        return _outgoing_document_to_out(outgoing)
    except HTTPException:
        raise
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.get(
    "/outbound-readiness/shipment-correction/{correction_id}",
)
async def get_diadoc_outbound_readiness_for_shipment_correction(
    correction_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        integration = await crud_diadoc_integration_settings.get_or_create(session)
        return await build_shipment_correction_formalized_readiness(
            session, correction_id=correction_id, integration=integration
        )
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.post(
    "/outbound-documents/from-shipment-correction/{correction_id}",
    response_model=DiadocOutgoingDocumentOut,
)
async def create_diadoc_outbound_document_from_shipment_correction(
    correction_id: int,
    payload: DiadocReturnOutboundCreateIn,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        doc = await session.scalar(
            select(ShipmentCorrection)
            .where(ShipmentCorrection.id == correction_id)
            .with_for_update(of=ShipmentCorrection)
            .execution_options(populate_existing=True)
        )
        if doc is None:
            raise HTTPException(status_code=404, detail="Корректировка не найдена")
        if doc.diadoc_outgoing_document_id:
            existing = await session.get(DiadocOutgoingDocument, doc.diadoc_outgoing_document_id)
            if existing is not None:
                return _outgoing_document_to_out(existing)
        existing = await session.scalar(
            select(DiadocOutgoingDocument)
            .where(
                DiadocOutgoingDocument.source_type == "shipment_correction",
                DiadocOutgoingDocument.source_id == correction_id,
            )
            .order_by(DiadocOutgoingDocument.id.desc())
            .limit(1)
        )
        if existing is not None:
            doc.diadoc_outgoing_document_id = existing.id
            await session.commit()
            return _outgoing_document_to_out(existing)
        integration, client = await get_diadoc_client_for_session(session)
        number = await session.scalar(
            select(ShipmentCorrection.doc_number).where(ShipmentCorrection.id == correction_id)
        )
        if number == "б/н":
            raise ValueError("Номер УКД ещё не получен из 1С: повторите через минуту")
        correction_payload = await build_formalized_diadoc_payload_from_shipment_correction(
            session,
            client=client,
            integration=integration,
            correction_id=correction_id,
        )
        outgoing = await post_diadoc_outgoing_document(
            session,
            client=client,
            environment=normalize_diadoc_environment(integration.environment),
            from_box_id_guid=_resolve_box_id_guid(integration, None),
            to_box_id_guid=correction_payload["to_box_id_guid"],
            customer_id=correction_payload["customer_id"],
            file_name=correction_payload["file_name"],
            content_base64=correction_payload["content_base64"],
            signature_base64=payload.signature_base64,
            comment=payload.comment,
            need_recipient_signature=payload.need_recipient_signature,
            need_receipt=payload.need_receipt,
            send_mode=payload.send_mode.value,
            type_named_id=correction_payload["type_named_id"],
            document_function=correction_payload["document_function"],
            document_version=correction_payload["document_version"],
            document_number=correction_payload["document_number"],
            document_date=correction_payload["document_date"],
            metadata=correction_payload["metadata"],
            source_type=correction_payload["source_type"],
            source_id=correction_payload["source_id"],
            operation_id_override=(
                hashlib.md5(
                    f"shipment-correction-{correction_id}-{payload.send_mode.value}".encode()
                ).hexdigest()
            ),
            commit=False,
        )
        doc.diadoc_outgoing_document_id = outgoing.id
        integration.last_sync_at = now_moscow()
        integration.last_error = None
        await session.commit()
        return _outgoing_document_to_out(outgoing)
    except HTTPException:
        raise
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.get(
    "/outbound-readiness/customer-return/{return_id}",
    response_model=DiadocReturnFormalizedReadinessOut,
    status_code=status.HTTP_200_OK,
)
async def get_diadoc_outbound_readiness_for_customer_return(
    return_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    integration = await crud_diadoc_integration_settings.get_or_create(session)
    try:
        result = await build_customer_return_formalized_readiness(
            session,
            return_id=return_id,
            integration=integration,
        )
        return DiadocReturnFormalizedReadinessOut(**result)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.get(
    "/outbound-readiness/supplier-return/{return_id}",
    response_model=DiadocReturnFormalizedReadinessOut,
    status_code=status.HTTP_200_OK,
)
async def get_diadoc_outbound_readiness_for_supplier_return(
    return_id: int,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    integration = await crud_diadoc_integration_settings.get_or_create(session)
    try:
        result = await build_supplier_return_formalized_readiness(
            session,
            return_id=return_id,
            integration=integration,
        )
        return DiadocReturnFormalizedReadinessOut(**result)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.post(
    "/outbound-documents/from-customer-return/{return_id}",
    response_model=DiadocOutgoingDocumentOut,
    status_code=status.HTTP_200_OK,
)
async def create_diadoc_outbound_document_from_customer_return(
    return_id: int,
    payload: DiadocReturnOutboundCreateIn,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        integration, client = await get_diadoc_client_for_session(session)
        from_box_id_guid = _resolve_box_id_guid(integration, None)
        to_box_id_guid = str(payload.to_box_id_guid or "").strip() or None
        readiness = await build_customer_return_formalized_readiness(
            session,
            return_id=return_id,
            integration=integration,
        )
        if not readiness["ready_formalized"]:
            detail = "; ".join(readiness["missing_required_fields"]) or (
                "Customer return is not ready for formalized UKD"
            )
            raise HTTPException(status_code=400, detail=detail)
        return_payload = await build_formalized_diadoc_payload_from_customer_return(
            session,
            client=client,
            integration=integration,
            return_id=return_id,
            customer_id=payload.customer_id,
            to_box_id_guid=to_box_id_guid,
        )
        to_box_id_guid = str(return_payload.get("to_box_id_guid") or "").strip() or None
        if not to_box_id_guid:
            raise HTTPException(
                status_code=400,
                detail=(
                    "Recipient Diadoc box is not resolved for customer "
                    "return. Pass to_box_id_guid or bind customer to "
                    "counteragent box."
                ),
            )
        outgoing = await post_diadoc_outgoing_document(
            session,
            client=client,
            environment=normalize_diadoc_environment(integration.environment),
            from_box_id_guid=from_box_id_guid,
            to_box_id_guid=to_box_id_guid,
            customer_id=int(return_payload["customer_id"]),
            file_name=str(return_payload["file_name"]),
            content_base64=str(return_payload["content_base64"]),
            signature_base64=payload.signature_base64,
            comment=payload.comment,
            need_recipient_signature=payload.need_recipient_signature,
            need_receipt=payload.need_receipt,
            send_mode=payload.send_mode.value,
            type_named_id=str(return_payload["type_named_id"]),
            document_function=return_payload.get("document_function"),
            document_version=return_payload.get("document_version"),
            document_number=return_payload.get("document_number"),
            document_date=return_payload.get("document_date"),
            metadata=return_payload.get("metadata"),
            source_type=str(return_payload["source_type"]),
            source_id=int(return_payload["source_id"]),
        )
        return_document = await session.get(ReturnFromCustomer, return_id)
        if return_document is not None:
            return_document.diadoc_outgoing_document_id = outgoing.id
            session.add(return_document)
        integration.last_sync_at = now_moscow()
        integration.last_error = None
        session.add(integration)
        await session.commit()
        return _outgoing_document_to_out(outgoing)
    except HTTPException:
        raise
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.post(
    "/outbound-documents/from-supplier-return/{return_id}",
    response_model=DiadocOutgoingDocumentOut,
    status_code=status.HTTP_200_OK,
)
async def create_diadoc_outbound_document_from_supplier_return(
    return_id: int,
    payload: DiadocReturnOutboundCreateIn,
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        integration, client = await get_diadoc_client_for_session(session)
        from_box_id_guid = _resolve_box_id_guid(integration, None)
        to_box_id_guid = str(payload.to_box_id_guid or "").strip() or None
        readiness = await build_supplier_return_formalized_readiness(
            session,
            return_id=return_id,
            integration=integration,
        )
        if not readiness["ready_formalized"]:
            detail = "; ".join(readiness["missing_required_fields"]) or (
                "Supplier return is not ready for formalized UKD"
            )
            raise HTTPException(status_code=400, detail=detail)
        return_payload = await build_formalized_diadoc_payload_from_supplier_return(
            session,
            client=client,
            integration=integration,
            return_id=return_id,
            provider_id=payload.provider_id,
            to_box_id_guid=to_box_id_guid,
        )
        to_box_id_guid = str(return_payload.get("to_box_id_guid") or "").strip() or None
        if not to_box_id_guid:
            raise HTTPException(
                status_code=400,
                detail=(
                    "Recipient Diadoc box is not resolved for supplier "
                    "return. Pass to_box_id_guid or bind provider to "
                    "counteragent box."
                ),
            )
        outgoing = await post_diadoc_outgoing_document(
            session,
            client=client,
            environment=normalize_diadoc_environment(integration.environment),
            from_box_id_guid=from_box_id_guid,
            to_box_id_guid=to_box_id_guid,
            provider_id=int(return_payload["provider_id"]),
            file_name=str(return_payload["file_name"]),
            content_base64=str(return_payload["content_base64"]),
            signature_base64=payload.signature_base64,
            comment=payload.comment,
            need_recipient_signature=payload.need_recipient_signature,
            need_receipt=payload.need_receipt,
            send_mode=payload.send_mode.value,
            type_named_id=str(return_payload["type_named_id"]),
            document_function=return_payload.get("document_function"),
            document_version=return_payload.get("document_version"),
            document_number=return_payload.get("document_number"),
            document_date=return_payload.get("document_date"),
            metadata=return_payload.get("metadata"),
            source_type=str(return_payload["source_type"]),
            source_id=int(return_payload["source_id"]),
        )
        return_document = await session.get(ReturnToSupplier, return_id)
        if return_document is not None:
            return_document.diadoc_outgoing_document_id = outgoing.id
            session.add(return_document)
        integration.last_sync_at = now_moscow()
        integration.last_error = None
        session.add(integration)
        await session.commit()
        return _outgoing_document_to_out(outgoing)
    except HTTPException:
        raise
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.get(
    "/documents/{message_id}/{entity_id}",
    response_model=dict[str, Any],
    status_code=status.HTTP_200_OK,
)
async def get_diadoc_document(
    message_id: str,
    entity_id: str,
    box_id_guid: str | None = Query(default=None),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        integration, client = await get_diadoc_client_for_session(session)
        selected_box_id_guid = _resolve_box_id_guid(integration, box_id_guid)
        payload = await client.get_document(
            box_id_guid=selected_box_id_guid,
            message_id=message_id,
            entity_id=entity_id,
            inject_entity_content=False,
        )
        integration.last_sync_at = now_moscow()
        integration.last_error = None
        session.add(integration)
        await session.commit()
        return payload
    except Exception as exc:
        _raise_diadoc_http_error(exc)


@router.get(
    "/documents/{message_id}/{entity_id}/content",
    status_code=status.HTTP_200_OK,
)
async def download_diadoc_document_content(
    message_id: str,
    entity_id: str,
    box_id_guid: str | None = Query(default=None),
    filename: str | None = Query(default=None),
    session: AsyncSession = Depends(get_session),
    _: User = Depends(require_admin),
):
    try:
        integration, client = await get_diadoc_client_for_session(session)
        selected_box_id_guid = _resolve_box_id_guid(integration, box_id_guid)
        resolved_filename = filename
        if not resolved_filename:
            metadata = await client.get_document(
                box_id_guid=selected_box_id_guid,
                message_id=message_id,
                entity_id=entity_id,
                inject_entity_content=False,
            )
            resolved_filename = (
                metadata.get("FileName") or metadata.get("DocumentNumber") or f"{entity_id}.bin"
            )
        content = await client.get_entity_content(
            box_id_guid=selected_box_id_guid,
            message_id=message_id,
            entity_id=entity_id,
        )
        integration.last_sync_at = now_moscow()
        integration.last_error = None
        session.add(integration)
        await session.commit()
        quoted_name = quote(str(resolved_filename))
        return Response(
            content=content,
            media_type="application/octet-stream",
            headers={"Content-Disposition": (f"attachment; filename*=UTF-8''{quoted_name}")},
        )
    except Exception as exc:
        _raise_diadoc_http_error(exc)

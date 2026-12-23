"""Workspace authentication is separate from the employee's own 1C credentials."""

import hashlib
import os
from uuid import UUID

from sqlalchemy import delete, select

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.one_c import OneCExchangeEvent
from dz_fastapi.models.one_c_workspace import OneCWorkspaceSession
from dz_fastapi.models.user import User, UserStatus

PUBLICATION = "/1R104480/1R104480_UNF30_qwfnkms98e"
CLIENT_PATH = PUBLICATION + "/ru_RU/"
START_PATH = CLIENT_PATH + "_dz/start"
WORKSPACE_COOKIE = "__Host-dz-onec"
DOCUMENT_TYPES = {
    "shipment": "РасходнаяНакладная",
    "supplier_receipt": "ПриходнаяНакладная",
    "customer_order": "ЗаказПокупателя",
    "supplier_order": "ЗаказПоставщику",
    "customer_return": "ПриходнаяНакладная",
    "supplier_return": "РасходнаяНакладная",
}


def workspace_origin():
    return os.getenv("ONE_C_WORKSPACE_ORIGIN", "").rstrip("/")


def token_hash(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def navigation_reference(value: str) -> str:
    a, b, c, d, e = str(UUID(value)).split("-")
    return d + e + c + b + a


async def document_target(session, entity_type: str, entity_id: int) -> str:
    if entity_type not in (*DOCUMENT_TYPES, "stock_document"):
        raise ValueError("Документ этого вида не поддерживается")
    event = await session.scalar(select(OneCExchangeEvent).where(
        OneCExchangeEvent.entity_type == entity_type,
        OneCExchangeEvent.entity_id == entity_id,
        OneCExchangeEvent.ed_unf_ref.is_not(None),
    ).order_by(OneCExchangeEvent.id.desc()).limit(1))
    if not event:
        raise LookupError("1С ещё не вернула ссылку на документ. Дождитесь обмена.")
    metadata = DOCUMENT_TYPES.get(entity_type)
    if entity_type == "stock_document":
        metadata = {
            "manual_receipt": "ОприходованиеЗапасов",
            "manual_writeoff": "СписаниеЗапасов",
        }.get((event.payload or {}).get("document_type"))
    if not metadata:
        raise ValueError("Не определён вид документа в УНФ")
    ref = navigation_reference(event.ed_unf_ref)
    return CLIENT_PATH + f"#e1cib/data/Документ.{metadata}?ref={ref}"


async def active_workspace(session, cookie):
    if not cookie or len(cookie) > 128:
        return None
    return await session.scalar(select(OneCWorkspaceSession).join(
        User, User.id == OneCWorkspaceSession.user_id,
    ).where(
        OneCWorkspaceSession.session_hash == token_hash(cookie),
        OneCWorkspaceSession.expires_at > now_moscow(),
        User.status == UserStatus.ACTIVE,
    ))


async def revoke_login_workspaces(session, login_token):
    if login_token:
        await session.execute(delete(OneCWorkspaceSession).where(
            OneCWorkspaceSession.login_hash == token_hash(login_token)
        ))

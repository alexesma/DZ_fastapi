"""Authenticated gateway for the employee-facing 1C web client."""

import html
import secrets
from datetime import datetime, timedelta, timezone
from typing import Optional
from urllib.parse import urlsplit

from fastapi import APIRouter, Depends, Form, HTTPException, Request, Response
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.api.deps import get_current_user
from dz_fastapi.core.config import settings
from dz_fastapi.core.db import get_session
from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.one_c_workspace import OneCWorkspaceSession
from dz_fastapi.models.user import User, UserStatus
from dz_fastapi.services.auth import decode_access_token
from dz_fastapi.services.one_c_workspace import (
    CLIENT_PATH,
    PUBLICATION,
    START_PATH,
    WORKSPACE_COOKIE,
    active_workspace,
    document_target,
    token_hash,
    workspace_origin,
)

router = APIRouter(prefix="/1c/workspace", tags=["1c workspace"])
PORTAL_ORIGINS = {"https://dragonzap.online", "https://www.dragonzap.online"}


class LaunchRequest(BaseModel):
    entity_type: Optional[str] = None
    entity_id: Optional[int] = Field(default=None, gt=0)


def require_portal_origin(request: Request):
    origin = request.headers.get("origin")
    if origin and origin not in PORTAL_ORIGINS:
        raise HTTPException(403, "Недопустимый источник запроса")


def require_gateway_host(request: Request):
    origin = workspace_origin()
    if not origin or request.url.hostname != urlsplit(origin).hostname:
        raise HTTPException(404, "Рабочее место 1С недоступно")


@router.post("/launch")
async def launch_workspace(
    data: LaunchRequest,
    request: Request,
    response: Response,
    session: AsyncSession = Depends(get_session),
    user: User = Depends(get_current_user),
):
    require_portal_origin(request)
    origin = workspace_origin()
    if not origin.startswith("https://"):
        raise HTTPException(503, "Защищённое рабочее место 1С ещё не опубликовано")
    target = CLIENT_PATH
    if data.entity_type or data.entity_id:
        if not data.entity_type or not data.entity_id:
            raise HTTPException(422, "Не указан тип или ID документа")
        try:
            target = await document_target(session, data.entity_type, data.entity_id)
        except LookupError as exc:
            raise HTTPException(409, str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
    login_token = request.cookies.get(settings.auth_cookie_name, "")
    claims = decode_access_token(login_token) or {}
    if not claims.get("exp"):
        raise HTTPException(401, "Сессия истекла")
    now = now_moscow()
    expires = min(datetime.fromtimestamp(claims["exp"], timezone.utc), now + timedelta(hours=8))
    ticket = secrets.token_urlsafe(32)
    await session.execute(
        delete(OneCWorkspaceSession).where(OneCWorkspaceSession.expires_at <= now)
    )
    session.add(OneCWorkspaceSession(
        user_id=user.id, login_hash=token_hash(login_token), ticket_hash=token_hash(ticket),
        ticket_expires_at=now + timedelta(seconds=90), expires_at=expires, target=target,
    ))
    await session.commit()
    response.headers["Cache-Control"] = "no-store"
    return {"start_url": origin + START_PATH, "ticket": ticket, "expires_at": expires}


@router.post("/gateway-start")
async def gateway_start(
    request: Request,
    ticket: str = Form(max_length=128),
    session: AsyncSession = Depends(get_session),
):
    require_gateway_host(request)
    if request.headers.get("origin") not in PORTAL_ORIGINS:
        raise HTTPException(403, "Недопустимый источник запуска")
    now = now_moscow()
    grant = await session.scalar(select(OneCWorkspaceSession).join(
        User, User.id == OneCWorkspaceSession.user_id,
    ).where(
        OneCWorkspaceSession.ticket_hash == token_hash(ticket),
        OneCWorkspaceSession.consumed_at.is_(None),
        OneCWorkspaceSession.ticket_expires_at > now,
        OneCWorkspaceSession.expires_at > now,
        User.status == UserStatus.ACTIVE,
    ).with_for_update(of=OneCWorkspaceSession))
    if not grant:
        raise HTTPException(
            401, "Ссылка запуска истекла. Откройте рабочее место из DragonZap."
        )
    previous = await active_workspace(session, request.cookies.get(WORKSPACE_COOKIE))
    reuse = bool(previous and previous.login_hash == grant.login_hash
                 and previous.user_id == grant.user_id)
    grant.consumed_at = now
    session_token = request.cookies.get(WORKSPACE_COOKIE) if reuse else secrets.token_urlsafe(32)
    if not reuse:
        if previous:
            previous.session_hash = None
        grant.session_hash = token_hash(session_token)
    await session.commit()
    target = html.escape(grant.target, quote=True)
    nonce = secrets.token_urlsafe(18)
    cleanup = "" if reuse else """
      try { localStorage.clear(); sessionStorage.clear(); } catch (_) {}
      try {
        if (indexedDB.databases) {
          for (const db of await indexedDB.databases()) {
            if (db.name) indexedDB.deleteDatabase(db.name);
          }
        }
        if (navigator.serviceWorker) {
          for (const reg of await navigator.serviceWorker.getRegistrations()) {
            await reg.unregister();
          }
        }
        if (window.caches) for (const key of await caches.keys()) await caches.delete(key);
      } catch (_) {}
    """
    response = HTMLResponse(
        f'<!doctype html><meta charset="utf-8"><title>1С</title>'
        f'<span id="target" data-url="{target}">Открываем 1С…</span>'
        f'<script nonce="{nonce}">(async()=>{{{cleanup}'
        'location.replace(document.getElementById("target").dataset.url)})()</script>',
        headers={"Cache-Control": "no-store", "Referrer-Policy": "no-referrer",
                 "Content-Security-Policy": f"default-src 'none'; script-src 'nonce-{nonce}'; "
                 "frame-ancestors https://dragonzap.online https://www.dragonzap.online"},
    )
    if not reuse:
        # Browser cookies scoped to the publication are included in this start request.
        for name in request.cookies:
            if name == WORKSPACE_COOKIE:
                continue
            for path in ("/", PUBLICATION, PUBLICATION + "/", CLIENT_PATH,
                         PUBLICATION + "/en_GB/"):
                response.delete_cookie(name, path=path, secure=True)
        response.set_cookie(WORKSPACE_COOKIE, session_token, secure=True, httponly=True,
                            samesite="lax", path="/",
                            max_age=int((grant.expires_at - now).total_seconds()))
    return response


@router.get("/gateway-auth")
async def gateway_auth(request: Request, session: AsyncSession = Depends(get_session)):
    require_gateway_host(request)
    if not await active_workspace(session, request.cookies.get(WORKSPACE_COOKIE)):
        raise HTTPException(401, "Требуется вход через DragonZap")
    # Never pass the gateway login cookie or DragonZap auth cookie to the 1C server.
    cookie = "; ".join(part.strip() for part in request.headers.get("cookie", "").split(";")
                       if "=" in part and part.strip().split("=", 1)[0] not in {
                           WORKSPACE_COOKIE, settings.auth_cookie_name,
                       })
    return Response(status_code=204, headers={"X-OneC-Upstream-Cookie": cookie})


@router.post("/close")
async def close_workspace(
    request: Request, session: AsyncSession = Depends(get_session),
    _: User = Depends(get_current_user),
):
    require_portal_origin(request)
    from dz_fastapi.services.one_c_workspace import revoke_login_workspaces

    await revoke_login_workspaces(session, request.cookies.get(settings.auth_cookie_name))
    await session.commit()
    return {"closed": True}

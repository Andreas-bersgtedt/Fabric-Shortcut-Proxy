"""System update endpoints; scripts and browsers use the same operator permissions."""
from __future__ import annotations

import asyncio

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field

from fabric_shortcut_proxy.observability.logging import get_logger
from fabric_shortcut_proxy.security.authorization import (
    authenticate_request,
    bearer_token,
)
from fabric_shortcut_proxy.security.operator_auth import require_same_origin
from fabric_shortcut_proxy.updates.github import GitHubUnavailable
from fabric_shortcut_proxy.updates.service import ACTIVE, OPERATION_KEY, Updates

router = APIRouter(prefix="/api/updates")
log = get_logger(__name__)


class Approval(BaseModel):
    model_config = ConfigDict(extra="forbid")
    review_id: str = Field(pattern=r"^[a-f0-9]{32}$")
    confirmation: str = Field(min_length=8, max_length=150)
    backup_confirmed: bool


class Operation(BaseModel):
    model_config = ConfigDict(extra="forbid")
    operation_id: str = Field(pattern=r"^[a-f0-9]{32}$")


def operator(request: Request, *, mutation: bool = False):
    user = getattr(request.state, "user", None) or authenticate_request(
        "", request.cookies.get("fsp_session", ""),
        bearer_token(request.headers.get("authorization", "")),
    )
    if user is None:
        raise HTTPException(401, "administrator authentication required")
    if not user.can("system.admin"):
        raise HTTPException(403, "system administrator permission required")
    if mutation:
        require_same_origin(request)
        if request.headers.get("x-fsp-operation") != "software-upgrade":
            raise HTTPException(400, "X-FSP-Operation: software-upgrade is required")
    return user


def service(request: Request) -> Updates:
    instance = getattr(request.app.state, "software_updates", None)
    if instance is None:
        from fabric_shortcut_proxy.runtime.artifact_store import get_default_store

        instance = Updates(get_default_store())
        request.app.state.software_updates = instance
    return instance


@router.get("")
async def status(request: Request) -> dict:
    operator(request)
    return await service(request).status()


@router.post("/check")
async def check(request: Request) -> dict:
    operator(request, mutation=True)
    return await service(request).check()


@router.post("/operations", status_code=202)
async def start(request: Request, approval: Approval) -> dict:
    user = operator(request, mutation=True)
    try:
        return await service(request).start(
            approval.review_id, approval.confirmation, user.user_id,
            backup_confirmed=approval.backup_confirmed,
        )
    except GitHubUnavailable as exc:
        log.warning("upgrade_integration_unavailable", reason=str(exc))
        raise HTTPException(503, str(exc)) from exc


@router.post("/quiesce")
async def quiesce(request: Request, command: Operation) -> dict:
    operator(request, mutation=True)
    updates = service(request)
    updates._leader()
    _, active = updates.read(OPERATION_KEY)
    if active.get("id") != command.operation_id or active.get("action") != "upgrade" or active.get("status") not in ACTIVE:
        raise HTTPException(409, "upgrade does not own the maintenance lock")
    lifecycle = getattr(request.app.state, "materializer_lifecycle", None)
    if lifecycle is None:
        raise HTTPException(409, "materializer lifecycle control must be enabled for an AKS upgrade")
    updates._save_operation(active, phase="preflight", status="draining")
    try:
        await lifecycle.quiesce_for_upgrade(command.operation_id)
    except TimeoutError as exc:
        raise HTTPException(504, "timed out draining materializers; deployment must not continue") from exc
    except asyncio.CancelledError:
        log.warning("upgrade_quiesce_interrupted", operation_id=command.operation_id)
        raise
    return {"ok": True, "operation_id": command.operation_id}

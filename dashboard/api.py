"""FastAPI routes for Hermes Gemini Bridge dashboard & Extension Bridge (/api/plugins/gemini-bridge/)."""
from __future__ import annotations

from pathlib import Path
import sys
from typing import Any

from fastapi import APIRouter, Header, HTTPException, Query
from pydantic import BaseModel, Field

_ROOT = str(Path(__file__).resolve().parent.parent)
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

import bridge_core as core

router = APIRouter()


class DispatchTaskBody(BaseModel):
    prompt: str = Field(..., min_length=1)
    target_session_id: str = ""
    expected_format: str = "markdown"
    push_adapter: str | None = None
    correlation_id: str = ""
    parent_task_id: str = ""
    hop_count: int | None = None
    max_hops: int | None = None
    idempotency_key: str | None = None
    priority: int = 0
    trigger_push: bool = False


class BrowserActionBody(BaseModel):
    action: str = Field(..., min_length=1)
    adapter: str | None = None
    target_session_id: str = ""
    payload: dict[str, Any] = Field(default_factory=dict)


class CircuitBreakerBody(BaseModel):
    tripped: bool
    reason: str = ""
    actor: str = "dashboard"


class SessionSyncBody(BaseModel):
    source: str = "extension_bridge"
    sessions: list[dict[str, Any]] = Field(default_factory=list)


class BridgeRegisterBody(BaseModel):
    client_id: str = Field(..., min_length=1)
    client_name: str = ""
    adapter: str = "extension_bridge"
    version: str = ""
    capabilities: list[str] = Field(default_factory=list)


class BridgeHeartbeatBody(BaseModel):
    client_id: str = Field(..., min_length=1)


class BridgeCommandAckBody(BaseModel):
    client_id: str = Field(..., min_length=1)
    status: str = "done"
    result: Any = None
    error: str = ""


class ReapStaleBody(BaseModel):
    timeout_sec: int | None = None


def _require_bridge_auth(
    authorization: str | None = Header(default=None),
    x_bridge_token: str | None = Header(default=None),
) -> None:
    presented = ""
    if authorization and authorization.lower().startswith("bearer "):
        presented = authorization[7:].strip()
    elif x_bridge_token:
        presented = x_bridge_token.strip()
    if not core.verify_bridge_token(presented):
        raise HTTPException(status_code=401, detail="invalid_or_missing_bridge_token")


# --- Dashboard UI endpoints (called via Hermes ctx.rest) ---


@router.get("/status")
def get_status() -> dict[str, Any]:
    return core.get_bridge_status()


@router.get("/adapters")
def get_adapters() -> dict[str, Any]:
    return {"ok": True, "adapters": core.get_adapters_health()}


@router.get("/sessions")
def get_sessions(limit: int = Query(default=50, ge=1, le=200), source: str = "") -> dict[str, Any]:
    return {"ok": True, "sessions": core.list_sessions(limit=limit, source=source)}


@router.post("/sessions/sync")
def post_sessions_sync(body: SessionSyncBody) -> dict[str, Any]:
    return core.sync_sessions(body.sessions, source=body.source, actor="dashboard")


@router.get("/tasks")
def get_tasks(
    status: str = "",
    correlation_id: str = "",
    limit: int = Query(default=50, ge=1, le=200),
) -> dict[str, Any]:
    return {"ok": True, "tasks": core.list_tasks(status=status, correlation_id=correlation_id, limit=limit)}


@router.post("/tasks")
def post_task(body: DispatchTaskBody) -> dict[str, Any]:
    res = core.dispatch_task(
        prompt=body.prompt,
        target_session_id=body.target_session_id,
        expected_format=body.expected_format,
        push_adapter=body.push_adapter,
        correlation_id=body.correlation_id,
        parent_task_id=body.parent_task_id,
        hop_count=body.hop_count,
        max_hops=body.max_hops,
        idempotency_key=body.idempotency_key,
        priority=body.priority,
        actor="dashboard",
        trigger_push=body.trigger_push,
    )
    if not res.get("ok"):
        code = 423 if res.get("error") == "circuit_breaker_tripped" else 400
        raise HTTPException(status_code=code, detail=res)
    return res


@router.get("/tasks/{task_id}")
def get_task_detail(task_id: str) -> dict[str, Any]:
    task = core.get_task(task_id)
    if not task:
        raise HTTPException(status_code=404, detail="task_not_found")
    return {"ok": True, "task": task}


@router.post("/tasks/{task_id}/cancel")
def post_task_cancel(task_id: str) -> dict[str, Any]:
    res = core.cancel_task(task_id, actor="dashboard")
    if not res.get("ok"):
        code = 404 if res.get("error") == "task_not_found" else 400
        raise HTTPException(status_code=code, detail=res)
    return res


@router.post("/tasks/{task_id}/retry")
def post_task_retry(task_id: str) -> dict[str, Any]:
    res = core.retry_task(task_id, actor="dashboard")
    if not res.get("ok"):
        err = res.get("error")
        code = 423 if err == "circuit_breaker_tripped" else (404 if err == "task_not_found" else 400)
        raise HTTPException(status_code=code, detail=res)
    return res


@router.post("/browser/action")
def post_browser_action(body: BrowserActionBody) -> dict[str, Any]:
    res = core.execute_browser_action(
        action=body.action,
        adapter=body.adapter,
        target_session_id=body.target_session_id,
        payload=body.payload,
        actor="dashboard",
    )
    if not res.get("ok"):
        code = 423 if res.get("error") == "circuit_breaker_tripped" else 400
        raise HTTPException(status_code=code, detail=res)
    return res


@router.get("/commands")
def get_commands(limit: int = Query(default=30, ge=1, le=200)) -> dict[str, Any]:
    return {"ok": True, "commands": core.list_browser_commands(limit=limit)}


@router.post("/circuit-breaker")
def post_circuit_breaker(body: CircuitBreakerBody) -> dict[str, Any]:
    return core.set_circuit_breaker(tripped=body.tripped, reason=body.reason, actor=body.actor)


@router.get("/audit")
def get_audit(limit: int = Query(default=50, ge=1, le=200), correlation_id: str = "") -> dict[str, Any]:
    return {"ok": True, "events": core.list_audit_log(limit=limit, correlation_id=correlation_id)}


@router.post("/reap-stale")
def post_reap_stale(body: ReapStaleBody | None = None) -> dict[str, Any]:
    timeout_sec = body.timeout_sec if body else None
    return core.reap_stale_claims(timeout_sec=timeout_sec, actor="dashboard")


# --- Authenticated Extension Bridge endpoints (for Chrome Extension / Remote Push Clients) ---


@router.post("/bridge/register")
def post_bridge_register(
    body: BridgeRegisterBody,
    authorization: str | None = Header(default=None),
    x_bridge_token: str | None = Header(default=None),
) -> dict[str, Any]:
    _require_bridge_auth(authorization, x_bridge_token)
    return core.register_bridge_client(
        client_id=body.client_id,
        client_name=body.client_name,
        adapter=body.adapter,
        version=body.version,
        capabilities=body.capabilities,
    )


@router.post("/bridge/heartbeat")
def post_bridge_heartbeat(
    body: BridgeHeartbeatBody,
    authorization: str | None = Header(default=None),
    x_bridge_token: str | None = Header(default=None),
) -> dict[str, Any]:
    _require_bridge_auth(authorization, x_bridge_token)
    return core.heartbeat_bridge_client(body.client_id)


@router.post("/bridge/sessions/sync")
def post_bridge_sessions_sync(
    body: SessionSyncBody,
    authorization: str | None = Header(default=None),
    x_bridge_token: str | None = Header(default=None),
) -> dict[str, Any]:
    _require_bridge_auth(authorization, x_bridge_token)
    return core.sync_sessions(body.sessions, source=body.source, actor="extension_bridge")


@router.get("/bridge/commands/poll")
def get_bridge_commands_poll(
    client_id: str = Query(..., min_length=1),
    adapter: str = "extension_bridge",
    limit: int = Query(default=5, ge=1, le=20),
    authorization: str | None = Header(default=None),
    x_bridge_token: str | None = Header(default=None),
) -> dict[str, Any]:
    _require_bridge_auth(authorization, x_bridge_token)
    core.heartbeat_bridge_client(client_id)
    return {"ok": True, "commands": core.poll_browser_commands(client_id=client_id, adapter=adapter, limit=limit)}


@router.post("/bridge/commands/{command_id}/ack")
def post_bridge_command_ack(
    command_id: str,
    body: BridgeCommandAckBody,
    authorization: str | None = Header(default=None),
    x_bridge_token: str | None = Header(default=None),
) -> dict[str, Any]:
    _require_bridge_auth(authorization, x_bridge_token)
    res = core.ack_browser_command(
        command_id=command_id,
        client_id=body.client_id,
        status=body.status,
        result=body.result,
        error=body.error,
    )
    if not res.get("ok"):
        code = 404 if res.get("error") == "command_not_found" else 400
        raise HTTPException(status_code=code, detail=res)
    return res

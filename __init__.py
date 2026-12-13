"""Hermes Agent standalone plugin for hybrid cyclic Gemini Web / Spark orchestration."""
from __future__ import annotations

import json
from pathlib import Path
import sys
from typing import Any

_ROOT = str(Path(__file__).resolve().parent)
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

import bridge_core as core


def register(ctx: Any) -> None:
    core.configure(
        state_dir=ctx.get_config("state_dir", "~/.hermes/state/gemini-bridge"),
        default_max_hops=int(ctx.get_config("default_max_hops", core.DEFAULT_MAX_HOPS) or core.DEFAULT_MAX_HOPS),
        default_push_adapter=str(ctx.get_config("default_push_adapter", "extension_bridge") or "extension_bridge"),
        macbook_cua_url=str(ctx.get_config("macbook_cua_url", "") or ""),
        macbook_cua_token_env=str(ctx.get_config("macbook_cua_token_env", "MACBOOK_CUA_TOKEN") or "MACBOOK_CUA_TOKEN"),
        vps_cdp_url=str(ctx.get_config("vps_cdp_url", "http://127.0.0.1:9222") or "http://127.0.0.1:9222"),
        bridge_token_env=str(ctx.get_config("bridge_token_env", "GEMINI_BRIDGE_TOKEN") or "GEMINI_BRIDGE_TOKEN"),
        stale_claim_timeout_sec=int(
            ctx.get_config("stale_claim_timeout_sec", core.DEFAULT_STALE_TIMEOUT_SEC) or core.DEFAULT_STALE_TIMEOUT_SEC
        ),
    )

    def tool_status(_args: dict[str, Any], **_kw: Any) -> str:
        return json.dumps(core.get_bridge_status(), ensure_ascii=False, indent=2)

    def tool_list_sessions(args: dict[str, Any], **_kw: Any) -> str:
        limit = int(args.get("limit") or 50)
        source = str(args.get("source") or "")
        return json.dumps(
            {"ok": True, "sessions": core.list_sessions(limit=limit, source=source)},
            ensure_ascii=False,
            indent=2,
        )

    def tool_dispatch_task(args: dict[str, Any], **_kw: Any) -> str:
        res = core.dispatch_task(
            prompt=str(args.get("prompt") or ""),
            target_session_id=str(args.get("target_session_id") or ""),
            expected_format=str(args.get("expected_format") or "markdown"),
            push_adapter=args.get("push_adapter"),
            correlation_id=str(args.get("correlation_id") or ""),
            parent_task_id=str(args.get("parent_task_id") or ""),
            hop_count=args.get("hop_count"),
            max_hops=args.get("max_hops"),
            idempotency_key=args.get("idempotency_key"),
            priority=int(args.get("priority") or 0),
            actor=str(args.get("actor") or "hermes"),
            trigger_push=bool(args.get("trigger_push", False)),
        )
        return json.dumps(res, ensure_ascii=False, indent=2)

    def tool_read_result(args: dict[str, Any], **_kw: Any) -> str:
        task_id = str(args.get("task_id") or "").strip()
        if task_id:
            task = core.get_task(task_id)
            if not task:
                return json.dumps({"ok": False, "error": "task_not_found", "task_id": task_id}, ensure_ascii=False)
            return json.dumps({"ok": True, "task": task}, ensure_ascii=False, indent=2)
        status = str(args.get("status") or "")
        correlation_id = str(args.get("correlation_id") or "")
        limit = int(args.get("limit") or 20)
        return json.dumps(
            {"ok": True, "tasks": core.list_tasks(status=status, correlation_id=correlation_id, limit=limit)},
            ensure_ascii=False,
            indent=2,
        )

    def tool_browser_action(args: dict[str, Any], **_kw: Any) -> str:
        res = core.execute_browser_action(
            action=str(args.get("action") or ""),
            adapter=args.get("adapter"),
            target_session_id=str(args.get("target_session_id") or ""),
            payload=args.get("payload") if isinstance(args.get("payload"), dict) else {},
            actor=str(args.get("actor") or "hermes"),
        )
        return json.dumps(res, ensure_ascii=False, indent=2)

    def tool_circuit_breaker(args: dict[str, Any], **_kw: Any) -> str:
        if "tripped" not in args:
            return json.dumps({"ok": True, "circuit_breaker": core.get_circuit_breaker()}, ensure_ascii=False, indent=2)
        res = core.set_circuit_breaker(
            tripped=bool(args.get("tripped")),
            reason=str(args.get("reason") or ""),
            actor=str(args.get("actor") or "hermes"),
        )
        return json.dumps(res, ensure_ascii=False, indent=2)

    ctx.register_tool(
        name="gemini_bridge_status",
        toolset="gemini_bridge",
        schema={
            "name": "gemini_bridge_status",
            "description": "Get Gemini Bridge cyclic queue counts, push adapter health, and circuit breaker state.",
            "parameters": {"type": "object", "properties": {}},
        },
        handler=tool_status,
    )
    ctx.register_tool(
        name="gemini_list_sessions",
        toolset="gemini_bridge",
        schema={
            "name": "gemini_list_sessions",
            "description": "List synced Gemini Web / Spark sessions.",
            "parameters": {
                "type": "object",
                "properties": {
                    "limit": {"type": "integer"},
                    "source": {"type": "string"},
                },
            },
        },
        handler=tool_list_sessions,
    )
    ctx.register_tool(
        name="gemini_dispatch_task",
        toolset="gemini_bridge",
        schema={
            "name": "gemini_dispatch_task",
            "description": "Enqueue a task for Gemini / Spark with loop-prevention hop tracking and optional Push trigger.",
            "parameters": {
                "type": "object",
                "properties": {
                    "prompt": {"type": "string"},
                    "target_session_id": {"type": "string"},
                    "expected_format": {"type": "string"},
                    "push_adapter": {"type": "string", "enum": list(core.VALID_ADAPTERS)},
                    "correlation_id": {"type": "string"},
                    "parent_task_id": {"type": "string"},
                    "max_hops": {"type": "integer"},
                    "idempotency_key": {"type": "string"},
                    "priority": {"type": "integer"},
                    "trigger_push": {"type": "boolean"},
                },
                "required": ["prompt"],
            },
        },
        handler=tool_dispatch_task,
    )
    ctx.register_tool(
        name="gemini_read_result",
        toolset="gemini_bridge",
        schema={
            "name": "gemini_read_result",
            "description": "Read a specific Gemini Bridge task result by task_id or list tasks filtered by status or correlation_id.",
            "parameters": {
                "type": "object",
                "properties": {
                    "task_id": {"type": "string"},
                    "status": {"type": "string"},
                    "correlation_id": {"type": "string"},
                    "limit": {"type": "integer"},
                },
            },
        },
        handler=tool_read_result,
    )
    ctx.register_tool(
        name="gemini_browser_action",
        toolset="gemini_bridge",
        schema={
            "name": "gemini_browser_action",
            "description": "Send a live browser push action (open_session, send_prompt, snapshot, focus_tab, sync_sessions, navigate_spa) via the selected push adapter.",
            "parameters": {
                "type": "object",
                "properties": {
                    "action": {"type": "string", "enum": list(core.VALID_BROWSER_ACTIONS)},
                    "adapter": {"type": "string", "enum": list(core.VALID_ADAPTERS)},
                    "target_session_id": {"type": "string"},
                    "payload": {"type": "object"},
                },
                "required": ["action"],
            },
        },
        handler=tool_browser_action,
    )
    ctx.register_tool(
        name="gemini_circuit_breaker",
        toolset="gemini_bridge",
        schema={
            "name": "gemini_circuit_breaker",
            "description": "Inspect, trip (emergency stop), or reset the Gemini Bridge cyclic loop circuit breaker.",
            "parameters": {
                "type": "object",
                "properties": {
                    "tripped": {"type": "boolean"},
                    "reason": {"type": "string"},
                },
            },
        },
        handler=tool_circuit_breaker,
    )

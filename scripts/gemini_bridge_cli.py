#!/usr/bin/env python3
"""CLI helper for Gemini / Spark (via gemini-workspace MCP) to interact with the Gemini Bridge cyclic bus."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Any

_ROOT = str(Path(__file__).resolve().parent.parent)
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

import bridge_core as core


def _dump(payload: Any) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Gemini Bridge MCP Cyclic Bus CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("status", help="Show bridge status, queue counts, adapters, and circuit breaker")

    p_claim = sub.add_parser("claim", help="Atomically claim the next queued task")
    p_claim.add_argument("--worker", required=True, help="Worker identifier (e.g. gemini-session-abc)")
    p_claim.add_argument("--session", default="", help="Optional target_session_id filter")

    p_done = sub.add_parser("complete", help="Mark a task as done with JSON result")
    p_done.add_argument("--task-id", required=True)
    p_done.add_argument("--result-json", default="{}", help="JSON string result payload")
    p_done.add_argument("--actor", default="gemini-mcp")

    p_fail = sub.add_parser("fail", help="Mark a task as failed with an error message")
    p_fail.add_argument("--task-id", required=True)
    p_fail.add_argument("--error", required=True)
    p_fail.add_argument("--actor", default="gemini-mcp")

    p_sync = sub.add_parser("sync-sessions", help="Upsert Gemini session snapshots from JSON array")
    p_sync.add_argument("--json", required=True, dest="sessions_json", help="JSON array of session objects")
    p_sync.add_argument("--source", default="gemini_mcp")

    p_enq = sub.add_parser("enqueue", help="Enqueue a new or follow-up cyclic task")
    p_enq.add_argument("--prompt", required=True)
    p_enq.add_argument("--session", default="")
    p_enq.add_argument("--parent-task-id", default="")
    p_enq.add_argument("--correlation-id", default="")
    p_enq.add_argument("--max-hops", type=int, default=None)
    p_enq.add_argument("--adapter", default="pull_only", choices=list(core.VALID_ADAPTERS))
    p_enq.add_argument("--actor", default="gemini-mcp")

    p_audit = sub.add_parser("audit", help="List recent audit log events")
    p_audit.add_argument("--limit", type=int, default=20)
    p_audit.add_argument("--correlation-id", default="")

    p_reap = sub.add_parser("reap-stale", help="Requeue stale claimed tasks")
    p_reap.add_argument("--timeout-sec", type=int, default=None)

    args = parser.parse_args(argv)

    if args.cmd == "status":
        _dump(core.get_bridge_status())
        return 0
    if args.cmd == "claim":
        res = core.claim_next_task(worker_id=args.worker, target_session_id=args.session)
        _dump(res)
        return 0 if res.get("ok") else 1
    if args.cmd == "complete":
        try:
            parsed = json.loads(args.result_json)
        except json.JSONDecodeError:
            parsed = {"raw": args.result_json}
        res = core.complete_task(task_id=args.task_id, result=parsed, status="done", actor=args.actor)
        _dump(res)
        return 0 if res.get("ok") else 1
    if args.cmd == "fail":
        res = core.complete_task(task_id=args.task_id, status="failed", error=args.error, actor=args.actor)
        _dump(res)
        return 0 if res.get("ok") else 1
    if args.cmd == "sync-sessions":
        try:
            items = json.loads(args.sessions_json)
        except json.JSONDecodeError as exc:
            _dump({"ok": False, "error": f"invalid_json: {exc}"})
            return 1
        res = core.sync_sessions(items, source=args.source, actor="gemini-mcp")
        _dump(res)
        return 0 if res.get("ok") else 1
    if args.cmd == "enqueue":
        res = core.dispatch_task(
            prompt=args.prompt,
            target_session_id=args.session,
            parent_task_id=args.parent_task_id,
            correlation_id=args.correlation_id,
            max_hops=args.max_hops,
            push_adapter=args.adapter,
            actor=args.actor,
        )
        _dump(res)
        return 0 if res.get("ok") else 1
    if args.cmd == "audit":
        _dump({"ok": True, "events": core.list_audit_log(limit=args.limit, correlation_id=args.correlation_id)})
        return 0
    if args.cmd == "reap-stale":
        _dump(core.reap_stale_claims(timeout_sec=args.timeout_sec, actor="cli"))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())

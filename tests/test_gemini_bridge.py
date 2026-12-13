"""Comprehensive tests for hermes-plugin-gemini-bridge (Phases 1, 2, and 3)."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import bridge_core as core
import __init__ as plugin_entry


@pytest.fixture(autouse=True)
def isolated_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    db_file = tmp_path / "bridge.db"
    monkeypatch.setenv("GEMINI_BRIDGE_DB", str(db_file))
    monkeypatch.setenv("GEMINI_BRIDGE_TOKEN", "test-secret-bridge-token-12345")
    core.configure(
        state_dir=str(tmp_path),
        default_max_hops=3,
        default_push_adapter="extension_bridge",
        macbook_cua_url="",
        vps_cdp_url="http://127.0.0.1:9222",
        stale_claim_timeout_sec=300,
    )
    return db_file


# ---------------------------------------------------------------------------
# Phase 1: Cyclic MCP Queue, Sessions, Idempotency, Loop Guards, Stale Reap
# ---------------------------------------------------------------------------


def test_session_sync_and_upsert() -> None:
    res = core.sync_sessions(
        [
            {"session_id": "abc123", "title": "Initial Title", "last_message_preview": "hello"},
            {"session_id": "def456", "title": "Second"},
        ],
        source="extension_bridge",
    )
    assert res["ok"] is True
    assert res["synced"] == 2

    # Upsert with blank title preserves existing title
    core.sync_sessions([{"session_id": "abc123", "title": "", "status": "idle"}], source="extension_bridge")
    sessions = {s["session_id"]: s for s in core.list_sessions()}
    assert sessions["abc123"]["title"] == "Initial Title"
    assert sessions["abc123"]["status"] == "idle"
    assert sessions["def456"]["url"] == "https://gemini.google.com/app/def456"


def test_task_lifecycle_and_idempotency() -> None:
    first = core.dispatch_task(prompt="Check status", idempotency_key="idem-1", push_adapter="pull_only")
    assert first["ok"] is True
    assert first["deduplicated"] is False
    task_id = first["task"]["task_id"]

    dup = core.dispatch_task(prompt="Check status", idempotency_key="idem-1", push_adapter="pull_only")
    assert dup["ok"] is True
    assert dup["deduplicated"] is True
    assert dup["task"]["task_id"] == task_id

    claimed = core.claim_next_task(worker_id="gemini-worker-1")
    assert claimed["ok"] is True
    assert claimed["task"]["task_id"] == task_id
    assert claimed["task"]["status"] == "claimed"

    # Second claim returns None since queue is empty
    empty = core.claim_next_task(worker_id="gemini-worker-2")
    assert empty["ok"] is True
    assert empty["task"] is None

    done = core.complete_task(task_id=task_id, result={"ok": True, "summary": "All green"})
    assert done["ok"] is True
    assert done["task"]["status"] == "done"
    assert done["task"]["result"]["summary"] == "All green"


def test_cyclic_hop_limit_blocks_infinite_loops() -> None:
    t0 = core.dispatch_task(prompt="Root task", max_hops=2, push_adapter="pull_only")
    assert t0["ok"] is True
    assert t0["task"]["hop_count"] == 0

    t1 = core.dispatch_task(prompt="Hop 1", parent_task_id=t0["task"]["task_id"], push_adapter="pull_only")
    assert t1["ok"] is True
    assert t1["task"]["hop_count"] == 1
    assert t1["task"]["correlation_id"] == t0["task"]["correlation_id"]

    t2 = core.dispatch_task(prompt="Hop 2", parent_task_id=t1["task"]["task_id"], push_adapter="pull_only")
    assert t2["ok"] is True
    assert t2["task"]["hop_count"] == 2

    # Hop 3 exceeds max_hops=2 and must be blocked
    t3 = core.dispatch_task(prompt="Hop 3 (loop)", parent_task_id=t2["task"]["task_id"], push_adapter="pull_only")
    assert t3["ok"] is False
    assert t3["error"] == "max_hops_exceeded"
    assert t3["hop_count"] == 3

    audit = core.list_audit_log(correlation_id=t0["task"]["correlation_id"])
    assert any(ev["event_type"] == "hop_limit_blocked" for ev in audit)


def test_stale_claim_reaper(isolated_db: Path) -> None:
    t = core.dispatch_task(prompt="Stuck task", push_adapter="pull_only")
    tid = t["task"]["task_id"]
    core.claim_next_task(worker_id="worker-dead")

    old_ts = (datetime.now(timezone.utc) - timedelta(seconds=600)).isoformat(timespec="seconds")
    conn = sqlite3.connect(str(isolated_db))
    conn.execute("UPDATE tasks SET claimed_at = ? WHERE task_id = ?", (old_ts, tid))
    conn.commit()
    conn.close()

    reaped = core.reap_stale_claims(timeout_sec=120)
    assert reaped["ok"] is True
    assert tid in reaped["requeued_task_ids"]
    refreshed = core.get_task(tid)
    assert refreshed is not None
    assert refreshed["status"] == "queued"


# ---------------------------------------------------------------------------
# Phase 2: Push Adapters (Extension Bridge, VPS CDP, MacBook CUA, Pull-Only)
# ---------------------------------------------------------------------------


def test_extension_bridge_poll_and_ack() -> None:
    reg = core.register_bridge_client(
        client_id="ext-chrome-1",
        client_name="Gemini Gravity in Chrome",
        version="4.2.0",
        capabilities=["sync_sessions", "send_prompt"],
    )
    assert reg["ok"] is True

    act = core.execute_browser_action(
        action="send_prompt",
        adapter="extension_bridge",
        target_session_id="sess1",
        payload={"prompt": "ping"},
    )
    assert act["ok"] is True
    assert act["online_clients"] == 1
    cmd_id = act["command"]["command_id"]

    polled = core.poll_browser_commands(client_id="ext-chrome-1")
    assert len(polled) == 1
    assert polled[0]["command_id"] == cmd_id
    assert polled[0]["status"] == "claimed"

    acked = core.ack_browser_command(
        command_id=cmd_id,
        client_id="ext-chrome-1",
        status="done",
        result={"sent": True},
    )
    assert acked["ok"] is True
    assert acked["command"]["status"] == "done"


def test_vps_cdp_adapter_syncs_gemini_tabs() -> None:
    fake_tabs = json.dumps(
        [
            {"id": "TAB1", "title": "My Gemini Session", "url": "https://gemini.google.com/app/xyz987", "type": "page"},
            {"id": "TAB2", "title": "Other", "url": "https://example.com", "type": "page"},
        ]
    ).encode("utf-8")

    mock_resp = MagicMock()
    mock_resp.read.return_value = fake_tabs
    mock_resp.__enter__.return_value = mock_resp

    with patch("urllib.request.urlopen", return_value=mock_resp):
        res = core.execute_browser_action(action="sync_sessions", adapter="vps_cdp")
    assert res["ok"] is True
    assert len(res["result"]["gemini_tabs"]) == 1
    sessions = {s["session_id"]: s for s in core.list_sessions()}
    assert "xyz987" in sessions
    assert sessions["xyz987"]["source"] == "vps_cdp"


def test_macbook_cua_adapter_unconfigured_and_mocked() -> None:
    res_unconf = core.execute_browser_action(action="snapshot", adapter="macbook_cua")
    assert res_unconf["ok"] is False
    assert res_unconf["error"] == "macbook_cua_url_not_configured"

    core.configure(macbook_cua_url="https://mac-cua.example.test/mcp")
    mock_resp = MagicMock()
    mock_resp.read.return_value = json.dumps({"jsonrpc": "2.0", "result": {"ok": True}}).encode("utf-8")
    mock_resp.__enter__.return_value = mock_resp
    with patch("urllib.request.urlopen", return_value=mock_resp):
        res_ok = core.execute_browser_action(action="snapshot", adapter="macbook_cua")
    assert res_ok["ok"] is True


# ---------------------------------------------------------------------------
# Phase 3: Circuit Breaker, Hermes Plugin Registration, FastAPI API & CLI
# ---------------------------------------------------------------------------


def test_circuit_breaker_blocks_dispatch_and_push() -> None:
    cb = core.set_circuit_breaker(tripped=True, reason="Runaway loop test", actor="test")
    assert cb["ok"] is True
    assert cb["circuit_breaker"]["tripped"] is True

    d = core.dispatch_task(prompt="Should block", push_adapter="pull_only")
    assert d["ok"] is False
    assert d["error"] == "circuit_breaker_tripped"

    b = core.execute_browser_action(action="snapshot", adapter="extension_bridge")
    assert b["ok"] is False
    assert b["error"] == "circuit_breaker_tripped"

    core.set_circuit_breaker(tripped=False, actor="test")
    d2 = core.dispatch_task(prompt="Allowed again", push_adapter="pull_only")
    assert d2["ok"] is True


def test_hermes_plugin_registration() -> None:
    registered: dict[str, Any] = {}

    class FakeCtx:
        def get_config(self, _k: str, default: Any = None) -> Any:
            return default

        def register_tool(self, *, name: str, toolset: str, schema: dict[str, Any], handler: Any) -> None:
            registered[name] = {"toolset": toolset, "schema": schema, "handler": handler}

    plugin_entry.register(FakeCtx())
    expected_tools = {
        "gemini_bridge_status",
        "gemini_list_sessions",
        "gemini_dispatch_task",
        "gemini_read_result",
        "gemini_browser_action",
        "gemini_circuit_breaker",
    }
    assert expected_tools == set(registered.keys())

    status_out = json.loads(registered["gemini_bridge_status"]["handler"]({}))
    assert status_out["ok"] is True


def test_fastapi_dashboard_and_bridge_auth() -> None:
    fastapi = pytest.importorskip("fastapi")
    testclient = pytest.importorskip("fastapi.testclient")
    from dashboard.api import router

    app = fastapi.FastAPI()
    app.include_router(router, prefix="/api/plugins/gemini-bridge")
    client = testclient.TestClient(app)

    r_status = client.get("/api/plugins/gemini-bridge/status")
    assert r_status.status_code == 200
    assert r_status.json()["ok"] is True

    # Unauthenticated bridge register must fail with 401
    r_unauth = client.post("/api/plugins/gemini-bridge/bridge/register", json={"client_id": "c1"})
    assert r_unauth.status_code == 401

    headers = {"Authorization": "Bearer test-secret-bridge-token-12345"}
    r_auth = client.post(
        "/api/plugins/gemini-bridge/bridge/register",
        json={"client_id": "c1", "client_name": "Chrome Ext"},
        headers=headers,
    )
    assert r_auth.status_code == 200
    assert r_auth.json()["ok"] is True

    # Dispatch -> cancel -> retry via dashboard API
    r_post = client.post(
        "/api/plugins/gemini-bridge/tasks",
        json={"prompt": "API task", "push_adapter": "pull_only"},
    )
    assert r_post.status_code == 200
    tid = r_post.json()["task"]["task_id"]

    assert client.post(f"/api/plugins/gemini-bridge/tasks/{tid}/cancel").status_code == 200
    assert client.post(f"/api/plugins/gemini-bridge/tasks/{tid}/retry").status_code == 200


def test_cli_end_to_end(isolated_db: Path) -> None:
    cli = ROOT / "scripts" / "gemini_bridge_cli.py"
    env = dict(os.environ, GEMINI_BRIDGE_DB=str(isolated_db))

    enq = subprocess.run(
        [sys.executable, str(cli), "enqueue", "--prompt", "CLI cyclic task", "--adapter", "pull_only"],
        capture_output=True,
        text=True,
        env=env,
        check=True,
    )
    tid = json.loads(enq.stdout)["task"]["task_id"]

    claim = subprocess.run(
        [sys.executable, str(cli), "claim", "--worker", "gemini-mcp-1"],
        capture_output=True,
        text=True,
        env=env,
        check=True,
    )
    assert json.loads(claim.stdout)["task"]["task_id"] == tid

    comp = subprocess.run(
        [sys.executable, str(cli), "complete", "--task-id", tid, "--result-json", '{"answer": 42}'],
        capture_output=True,
        text=True,
        env=env,
        check=True,
    )
    assert json.loads(comp.stdout)["task"]["status"] == "done"


def test_negative_hop_count_rejected_and_retry_404() -> None:
    bad = core.dispatch_task(prompt="Invalid hop", hop_count=-1, push_adapter="pull_only")
    assert bad["ok"] is False
    assert bad["error"] == "invalid_hop_count"

    fastapi = pytest.importorskip("fastapi")
    testclient = pytest.importorskip("fastapi.testclient")
    from dashboard.api import router

    app = fastapi.FastAPI()
    app.include_router(router, prefix="/api/plugins/gemini-bridge")
    client = testclient.TestClient(app)
    assert client.post("/api/plugins/gemini-bridge/tasks/nonexistent/retry").status_code == 404

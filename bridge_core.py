"""Core state machine, cyclic MCP queue, safety guards, and push adapters for gemini-bridge."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hmac
import json
import os
from pathlib import Path
import secrets
import sqlite3
import threading
from typing import Any, Iterator
import urllib.error
import urllib.request
import uuid

HARD_MAX_HOPS = 10
DEFAULT_MAX_HOPS = 3
DEFAULT_STALE_TIMEOUT_SEC = 300
CLIENT_ONLINE_WINDOW_SEC = 90

VALID_ADAPTERS = ("extension_bridge", "macbook_cua", "vps_cdp", "pull_only")
VALID_TASK_STATUSES = ("queued", "claimed", "running", "done", "failed", "cancelled")
VALID_BROWSER_ACTIONS = (
    "open_session",
    "send_prompt",
    "snapshot",
    "focus_tab",
    "sync_sessions",
    "navigate_spa",
)

_LOCK = threading.RLock()
_RUNTIME_CONFIG: dict[str, Any] = {
    "state_dir": "~/.hermes/state/gemini-bridge",
    "default_max_hops": DEFAULT_MAX_HOPS,
    "default_push_adapter": "extension_bridge",
    "macbook_cua_url": "",
    "macbook_cua_token_env": "MACBOOK_CUA_TOKEN",
    "vps_cdp_url": "http://127.0.0.1:9222",
    "bridge_token_env": "GEMINI_BRIDGE_TOKEN",
    "stale_claim_timeout_sec": DEFAULT_STALE_TIMEOUT_SEC,
}


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _iso_now() -> str:
    return _utc_now().isoformat(timespec="seconds")


def _parse_iso(ts: str | None) -> datetime | None:
    if not ts:
        return None
    try:
        dt = datetime.fromisoformat(ts)
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def configure(**kwargs: Any) -> dict[str, Any]:
    """Apply runtime configuration overrides from Hermes plugin.yaml."""
    with _LOCK:
        for key, value in kwargs.items():
            if key in _RUNTIME_CONFIG and value is not None:
                _RUNTIME_CONFIG[key] = value
        return dict(_RUNTIME_CONFIG)


def get_runtime_config() -> dict[str, Any]:
    with _LOCK:
        return dict(_RUNTIME_CONFIG)


def get_db_path() -> Path:
    env_db = os.environ.get("GEMINI_BRIDGE_DB", "").strip()
    if env_db:
        path = Path(env_db).expanduser()
        path.parent.mkdir(parents=True, exist_ok=True)
        return path
    state_dir = Path(str(_RUNTIME_CONFIG.get("state_dir") or "~/.hermes/state/gemini-bridge")).expanduser()
    state_dir.mkdir(parents=True, exist_ok=True)
    return state_dir / "bridge.db"


def get_bridge_token() -> str:
    """Return configured or auto-generated Bearer token for Extension Bridge clients."""
    env_name = str(_RUNTIME_CONFIG.get("bridge_token_env") or "GEMINI_BRIDGE_TOKEN").strip()
    env_token = os.environ.get(env_name, "").strip()
    if env_token:
        return env_token
    token_path = get_db_path().parent / "bridge_token"
    with _LOCK:
        if token_path.exists():
            stored = token_path.read_text(encoding="utf-8").strip()
            if stored:
                return stored
        token = secrets.token_hex(32)
        token_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(token_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            os.write(fd, (token + "\n").encode("utf-8"))
        finally:
            os.close(fd)
        return token


def verify_bridge_token(presented: str | None) -> bool:
    if not presented:
        return False
    expected = get_bridge_token()
    return hmac.compare_digest(presented.strip(), expected)


@contextmanager
def _connect(*, immediate: bool = False) -> Iterator[sqlite3.Connection]:
    db_path = get_db_path()
    conn = sqlite3.connect(str(db_path), timeout=10.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=5000")
        conn.execute("PRAGMA foreign_keys=ON")
        _init_schema(conn)
        if immediate:
            conn.execute("BEGIN IMMEDIATE")
        else:
            conn.execute("BEGIN")
        yield conn
        conn.execute("COMMIT")
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


def _init_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS sessions (
            session_id TEXT PRIMARY KEY,
            title TEXT NOT NULL DEFAULT '',
            url TEXT NOT NULL DEFAULT '',
            source TEXT NOT NULL DEFAULT 'unknown',
            status TEXT NOT NULL DEFAULT 'active',
            active_tab_id TEXT NOT NULL DEFAULT '',
            last_message_preview TEXT NOT NULL DEFAULT '',
            metadata_json TEXT NOT NULL DEFAULT '{}',
            last_seen_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS tasks (
            task_id TEXT PRIMARY KEY,
            correlation_id TEXT NOT NULL,
            parent_task_id TEXT NOT NULL DEFAULT '',
            hop_count INTEGER NOT NULL DEFAULT 0,
            max_hops INTEGER NOT NULL DEFAULT 3,
            target_session_id TEXT NOT NULL DEFAULT '',
            prompt TEXT NOT NULL,
            expected_format TEXT NOT NULL DEFAULT 'markdown',
            push_adapter TEXT NOT NULL DEFAULT 'pull_only',
            status TEXT NOT NULL DEFAULT 'queued',
            claimed_by TEXT NOT NULL DEFAULT '',
            claimed_at TEXT NOT NULL DEFAULT '',
            result_json TEXT NOT NULL DEFAULT '',
            error TEXT NOT NULL DEFAULT '',
            idempotency_key TEXT UNIQUE,
            priority INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            completed_at TEXT NOT NULL DEFAULT ''
        );

        CREATE INDEX IF NOT EXISTS idx_tasks_status_prio
            ON tasks (status, priority DESC, created_at ASC);
        CREATE INDEX IF NOT EXISTS idx_tasks_correlation
            ON tasks (correlation_id);

        CREATE TABLE IF NOT EXISTS browser_commands (
            command_id TEXT PRIMARY KEY,
            adapter TEXT NOT NULL,
            action TEXT NOT NULL,
            target_session_id TEXT NOT NULL DEFAULT '',
            payload_json TEXT NOT NULL DEFAULT '{}',
            status TEXT NOT NULL DEFAULT 'queued',
            client_id TEXT NOT NULL DEFAULT '',
            result_json TEXT NOT NULL DEFAULT '',
            error TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            completed_at TEXT NOT NULL DEFAULT ''
        );

        CREATE INDEX IF NOT EXISTS idx_browser_commands_status
            ON browser_commands (adapter, status, created_at ASC);

        CREATE TABLE IF NOT EXISTS bridge_clients (
            client_id TEXT PRIMARY KEY,
            client_name TEXT NOT NULL DEFAULT '',
            adapter TEXT NOT NULL DEFAULT 'extension_bridge',
            version TEXT NOT NULL DEFAULT '',
            capabilities_json TEXT NOT NULL DEFAULT '[]',
            last_heartbeat_at TEXT NOT NULL,
            registered_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS audit_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_type TEXT NOT NULL,
            actor TEXT NOT NULL DEFAULT 'system',
            correlation_id TEXT NOT NULL DEFAULT '',
            task_id TEXT NOT NULL DEFAULT '',
            detail_json TEXT NOT NULL DEFAULT '{}',
            created_at TEXT NOT NULL
        );
        """
    )


def _record_audit(
    conn: sqlite3.Connection,
    event_type: str,
    *,
    actor: str = "system",
    correlation_id: str = "",
    task_id: str = "",
    detail: dict[str, Any] | None = None,
) -> None:
    conn.execute(
        """
        INSERT INTO audit_log (event_type, actor, correlation_id, task_id, detail_json, created_at)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        (
            event_type,
            actor,
            correlation_id,
            task_id,
            json.dumps(detail or {}, ensure_ascii=False),
            _iso_now(),
        ),
    )


def _row_to_task(row: sqlite3.Row) -> dict[str, Any]:
    result_raw = row["result_json"]
    parsed_result: Any = None
    if result_raw:
        try:
            parsed_result = json.loads(result_raw)
        except json.JSONDecodeError:
            parsed_result = result_raw
    return {
        "task_id": row["task_id"],
        "correlation_id": row["correlation_id"],
        "parent_task_id": row["parent_task_id"],
        "hop_count": row["hop_count"],
        "max_hops": row["max_hops"],
        "target_session_id": row["target_session_id"],
        "prompt": row["prompt"],
        "expected_format": row["expected_format"],
        "push_adapter": row["push_adapter"],
        "status": row["status"],
        "claimed_by": row["claimed_by"],
        "claimed_at": row["claimed_at"],
        "result": parsed_result,
        "error": row["error"],
        "idempotency_key": row["idempotency_key"],
        "priority": row["priority"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
        "completed_at": row["completed_at"],
    }


def _row_to_session(row: sqlite3.Row) -> dict[str, Any]:
    meta: dict[str, Any] = {}
    try:
        meta = json.loads(row["metadata_json"] or "{}")
    except json.JSONDecodeError:
        meta = {}
    return {
        "session_id": row["session_id"],
        "title": row["title"],
        "url": row["url"],
        "source": row["source"],
        "status": row["status"],
        "active_tab_id": row["active_tab_id"],
        "last_message_preview": row["last_message_preview"],
        "metadata": meta,
        "last_seen_at": row["last_seen_at"],
        "updated_at": row["updated_at"],
    }


def _row_to_command(row: sqlite3.Row) -> dict[str, Any]:
    payload: Any = {}
    result: Any = None
    try:
        payload = json.loads(row["payload_json"] or "{}")
    except json.JSONDecodeError:
        payload = {}
    if row["result_json"]:
        try:
            result = json.loads(row["result_json"])
        except json.JSONDecodeError:
            result = row["result_json"]
    return {
        "command_id": row["command_id"],
        "adapter": row["adapter"],
        "action": row["action"],
        "target_session_id": row["target_session_id"],
        "payload": payload,
        "status": row["status"],
        "client_id": row["client_id"],
        "result": result,
        "error": row["error"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
        "completed_at": row["completed_at"],
    }


def _get_circuit_breaker_in_tx(conn: sqlite3.Connection) -> dict[str, Any]:
    row = conn.execute("SELECT value FROM settings WHERE key = 'circuit_breaker'").fetchone()
    if not row:
        return {"tripped": False, "reason": "", "tripped_at": "", "tripped_by": ""}
    try:
        data = json.loads(row["value"])
        if isinstance(data, dict):
            return {
                "tripped": bool(data.get("tripped", False)),
                "reason": str(data.get("reason") or ""),
                "tripped_at": str(data.get("tripped_at") or ""),
                "tripped_by": str(data.get("tripped_by") or ""),
            }
    except json.JSONDecodeError:
        pass
    return {"tripped": False, "reason": "", "tripped_at": "", "tripped_by": ""}


def get_circuit_breaker() -> dict[str, Any]:
    with _connect() as conn:
        return _get_circuit_breaker_in_tx(conn)


def set_circuit_breaker(*, tripped: bool, reason: str = "", actor: str = "operator") -> dict[str, Any]:
    now = _iso_now()
    state = {
        "tripped": bool(tripped),
        "reason": reason.strip() if tripped else "",
        "tripped_at": now if tripped else "",
        "tripped_by": actor if tripped else "",
    }
    with _connect(immediate=True) as conn:
        conn.execute(
            """
            INSERT INTO settings (key, value, updated_at)
            VALUES ('circuit_breaker', ?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
            """,
            (json.dumps(state, ensure_ascii=False), now),
        )
        _record_audit(
            conn,
            "circuit_breaker_tripped" if tripped else "circuit_breaker_reset",
            actor=actor,
            detail=state,
        )
    return {"ok": True, "circuit_breaker": state}


# ---------------------------------------------------------------------------
# Phase 1: Session registry & Cyclic MCP Task Queue
# ---------------------------------------------------------------------------


def sync_sessions(sessions: list[dict[str, Any]], *, source: str = "unknown", actor: str = "bridge") -> dict[str, Any]:
    if not isinstance(sessions, list):
        return {"ok": False, "error": "sessions_must_be_list"}
    now = _iso_now()
    upserted = 0
    with _connect(immediate=True) as conn:
        for item in sessions:
            if not isinstance(item, dict):
                continue
            sid = str(item.get("session_id") or "").strip()
            if not sid:
                continue
            title = str(item.get("title") or "").strip()
            url = str(item.get("url") or f"https://gemini.google.com/app/{sid}").strip()
            item_source = str(item.get("source") or source or "unknown").strip()
            status = str(item.get("status") or "active").strip()
            active_tab_id = str(item.get("active_tab_id") or "").strip()
            preview = str(item.get("last_message_preview") or "").strip()[:500]
            meta = item.get("metadata") if isinstance(item.get("metadata"), dict) else {}
            last_seen = str(item.get("last_seen_at") or now).strip()
            conn.execute(
                """
                INSERT INTO sessions (
                    session_id, title, url, source, status, active_tab_id,
                    last_message_preview, metadata_json, last_seen_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(session_id) DO UPDATE SET
                    title = CASE WHEN excluded.title != '' THEN excluded.title ELSE sessions.title END,
                    url = CASE WHEN excluded.url != '' THEN excluded.url ELSE sessions.url END,
                    source = excluded.source,
                    status = excluded.status,
                    active_tab_id = CASE WHEN excluded.active_tab_id != '' THEN excluded.active_tab_id ELSE sessions.active_tab_id END,
                    last_message_preview = CASE WHEN excluded.last_message_preview != '' THEN excluded.last_message_preview ELSE sessions.last_message_preview END,
                    metadata_json = excluded.metadata_json,
                    last_seen_at = excluded.last_seen_at,
                    updated_at = excluded.updated_at
                """,
                (
                    sid,
                    title,
                    url,
                    item_source,
                    status,
                    active_tab_id,
                    preview,
                    json.dumps(meta, ensure_ascii=False),
                    last_seen,
                    now,
                ),
            )
            upserted += 1
        _record_audit(conn, "sessions_synced", actor=actor, detail={"source": source, "count": upserted})
    return {"ok": True, "synced": upserted}


def list_sessions(*, limit: int = 50, source: str = "") -> list[dict[str, Any]]:
    capped = max(1, min(int(limit), 200))
    with _connect() as conn:
        if source.strip():
            rows = conn.execute(
                "SELECT * FROM sessions WHERE source = ? ORDER BY last_seen_at DESC LIMIT ?",
                (source.strip(), capped),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM sessions ORDER BY last_seen_at DESC LIMIT ?",
                (capped,),
            ).fetchall()
    return [_row_to_session(r) for r in rows]


def dispatch_task(
    *,
    prompt: str,
    target_session_id: str = "",
    expected_format: str = "markdown",
    push_adapter: str | None = None,
    correlation_id: str = "",
    parent_task_id: str = "",
    hop_count: int | None = None,
    max_hops: int | None = None,
    idempotency_key: str | None = None,
    priority: int = 0,
    actor: str = "hermes",
    trigger_push: bool = False,
) -> dict[str, Any]:
    clean_prompt = (prompt or "").strip()
    if not clean_prompt:
        return {"ok": False, "error": "prompt_required"}

    cfg = get_runtime_config()
    adapter = (push_adapter or cfg.get("default_push_adapter") or "pull_only").strip()
    if adapter not in VALID_ADAPTERS:
        return {"ok": False, "error": "invalid_push_adapter", "valid_adapters": list(VALID_ADAPTERS)}

    resolved_max_hops = int(max_hops if max_hops is not None else cfg.get("default_max_hops", DEFAULT_MAX_HOPS))
    if resolved_max_hops < 1 or resolved_max_hops > HARD_MAX_HOPS:
        return {
            "ok": False,
            "error": "invalid_max_hops",
            "detail": f"max_hops must be between 1 and {HARD_MAX_HOPS}",
        }

    idem = idempotency_key.strip() if isinstance(idempotency_key, str) and idempotency_key.strip() else None

    with _connect(immediate=True) as conn:
        cb = _get_circuit_breaker_in_tx(conn)
        if cb["tripped"]:
            _record_audit(
                conn,
                "dispatch_blocked_circuit_breaker",
                actor=actor,
                correlation_id=correlation_id,
                detail={"reason": cb["reason"]},
            )
            return {"ok": False, "error": "circuit_breaker_tripped", "circuit_breaker": cb}

        if idem:
            existing = conn.execute("SELECT * FROM tasks WHERE idempotency_key = ?", (idem,)).fetchone()
            if existing:
                return {"ok": True, "deduplicated": True, "task": _row_to_task(existing)}

        resolved_corr = correlation_id.strip()
        resolved_hop = 0 if hop_count is None else int(hop_count)
        if resolved_hop < 0:
            return {"ok": False, "error": "invalid_hop_count", "detail": "hop_count must be >= 0"}
        if parent_task_id.strip():
            parent = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (parent_task_id.strip(),)).fetchone()
            if not parent:
                return {"ok": False, "error": "parent_task_not_found", "parent_task_id": parent_task_id}
            if not resolved_corr:
                resolved_corr = parent["correlation_id"]
            inherited_hop = int(parent["hop_count"]) + 1
            resolved_hop = max(resolved_hop, inherited_hop)
            resolved_max_hops = min(resolved_max_hops, int(parent["max_hops"]))

        if not resolved_corr:
            resolved_corr = f"corr_{uuid.uuid4().hex[:12]}"

        if resolved_hop > resolved_max_hops:
            _record_audit(
                conn,
                "hop_limit_blocked",
                actor=actor,
                correlation_id=resolved_corr,
                detail={
                    "parent_task_id": parent_task_id,
                    "hop_count": resolved_hop,
                    "max_hops": resolved_max_hops,
                },
            )
            return {
                "ok": False,
                "error": "max_hops_exceeded",
                "correlation_id": resolved_corr,
                "hop_count": resolved_hop,
                "max_hops": resolved_max_hops,
            }

        now = _iso_now()
        task_id = f"gtask_{uuid.uuid4().hex[:12]}"
        conn.execute(
            """
            INSERT INTO tasks (
                task_id, correlation_id, parent_task_id, hop_count, max_hops,
                target_session_id, prompt, expected_format, push_adapter, status,
                idempotency_key, priority, created_at, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'queued', ?, ?, ?, ?)
            """,
            (
                task_id,
                resolved_corr,
                parent_task_id.strip(),
                resolved_hop,
                resolved_max_hops,
                target_session_id.strip(),
                clean_prompt,
                (expected_format or "markdown").strip(),
                adapter,
                idem,
                int(priority),
                now,
                now,
            ),
        )
        _record_audit(
            conn,
            "task_dispatched",
            actor=actor,
            correlation_id=resolved_corr,
            task_id=task_id,
            detail={
                "hop_count": resolved_hop,
                "max_hops": resolved_max_hops,
                "push_adapter": adapter,
                "target_session_id": target_session_id.strip(),
            },
        )
        row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
        task = _row_to_task(row)

    push_result: dict[str, Any] | None = None
    if trigger_push and adapter != "pull_only":
        push_result = execute_browser_action(
            action="send_prompt",
            adapter=adapter,
            target_session_id=target_session_id.strip(),
            payload={
                "task_id": task["task_id"],
                "correlation_id": task["correlation_id"],
                "prompt": clean_prompt,
            },
            actor=actor,
        )

    out: dict[str, Any] = {"ok": True, "deduplicated": False, "task": task}
    if push_result is not None:
        out["push"] = push_result
    return out


def claim_next_task(*, worker_id: str, target_session_id: str = "") -> dict[str, Any]:
    clean_worker = (worker_id or "").strip()
    if not clean_worker:
        return {"ok": False, "error": "worker_id_required"}

    with _connect(immediate=True) as conn:
        cb = _get_circuit_breaker_in_tx(conn)
        if cb["tripped"]:
            return {"ok": False, "error": "circuit_breaker_tripped", "circuit_breaker": cb}

        if target_session_id.strip():
            row = conn.execute(
                """
                SELECT * FROM tasks
                WHERE status = 'queued' AND (target_session_id = ? OR target_session_id = '')
                ORDER BY priority DESC, created_at ASC
                LIMIT 1
                """,
                (target_session_id.strip(),),
            ).fetchone()
        else:
            row = conn.execute(
                """
                SELECT * FROM tasks
                WHERE status = 'queued'
                ORDER BY priority DESC, created_at ASC
                LIMIT 1
                """
            ).fetchone()

        if not row:
            return {"ok": True, "task": None}

        now = _iso_now()
        conn.execute(
            """
            UPDATE tasks
            SET status = 'claimed', claimed_by = ?, claimed_at = ?, updated_at = ?
            WHERE task_id = ? AND status = 'queued'
            """,
            (clean_worker, now, now, row["task_id"]),
        )
        updated = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (row["task_id"],)).fetchone()
        _record_audit(
            conn,
            "task_claimed",
            actor=clean_worker,
            correlation_id=row["correlation_id"],
            task_id=row["task_id"],
        )
        return {"ok": True, "task": _row_to_task(updated)}


def complete_task(
    *,
    task_id: str,
    result: Any = None,
    status: str = "done",
    error: str = "",
    actor: str = "gemini",
) -> dict[str, Any]:
    if status not in ("done", "failed"):
        return {"ok": False, "error": "invalid_completion_status"}
    with _connect(immediate=True) as conn:
        row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id.strip(),)).fetchone()
        if not row:
            return {"ok": False, "error": "task_not_found", "task_id": task_id}
        if row["status"] in ("done", "cancelled"):
            return {"ok": False, "error": "task_already_terminal", "status": row["status"]}

        now = _iso_now()
        result_str = json.dumps(result, ensure_ascii=False) if result is not None else ""
        conn.execute(
            """
            UPDATE tasks
            SET status = ?, result_json = ?, error = ?, updated_at = ?, completed_at = ?
            WHERE task_id = ?
            """,
            (status, result_str, error.strip(), now, now, row["task_id"]),
        )
        updated = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (row["task_id"],)).fetchone()
        _record_audit(
            conn,
            f"task_{status}",
            actor=actor,
            correlation_id=row["correlation_id"],
            task_id=row["task_id"],
            detail={"error": error.strip()} if error.strip() else {},
        )
        return {"ok": True, "task": _row_to_task(updated)}


def cancel_task(task_id: str, *, actor: str = "operator") -> dict[str, Any]:
    with _connect(immediate=True) as conn:
        row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id.strip(),)).fetchone()
        if not row:
            return {"ok": False, "error": "task_not_found", "task_id": task_id}
        if row["status"] in ("done", "cancelled"):
            return {"ok": False, "error": "task_already_terminal", "status": row["status"]}
        now = _iso_now()
        conn.execute(
            "UPDATE tasks SET status = 'cancelled', updated_at = ?, completed_at = ? WHERE task_id = ?",
            (now, now, row["task_id"]),
        )
        updated = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (row["task_id"],)).fetchone()
        _record_audit(
            conn,
            "task_cancelled",
            actor=actor,
            correlation_id=row["correlation_id"],
            task_id=row["task_id"],
        )
        return {"ok": True, "task": _row_to_task(updated)}


def retry_task(task_id: str, *, actor: str = "operator") -> dict[str, Any]:
    with _connect(immediate=True) as conn:
        cb = _get_circuit_breaker_in_tx(conn)
        if cb["tripped"]:
            return {"ok": False, "error": "circuit_breaker_tripped", "circuit_breaker": cb}
        row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id.strip(),)).fetchone()
        if not row:
            return {"ok": False, "error": "task_not_found", "task_id": task_id}
        if row["status"] not in ("failed", "cancelled", "claimed"):
            return {"ok": False, "error": "task_not_retryable", "status": row["status"]}
        now = _iso_now()
        conn.execute(
            """
            UPDATE tasks
            SET status = 'queued', claimed_by = '', claimed_at = '', error = '', completed_at = '', updated_at = ?
            WHERE task_id = ?
            """,
            (now, row["task_id"]),
        )
        updated = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (row["task_id"],)).fetchone()
        _record_audit(
            conn,
            "task_retried",
            actor=actor,
            correlation_id=row["correlation_id"],
            task_id=row["task_id"],
        )
        return {"ok": True, "task": _row_to_task(updated)}


def get_task(task_id: str) -> dict[str, Any] | None:
    with _connect() as conn:
        row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id.strip(),)).fetchone()
        return _row_to_task(row) if row else None


def list_tasks(*, status: str = "", correlation_id: str = "", limit: int = 50) -> list[dict[str, Any]]:
    capped = max(1, min(int(limit), 200))
    clauses: list[str] = []
    params: list[Any] = []
    if status.strip():
        clauses.append("status = ?")
        params.append(status.strip())
    if correlation_id.strip():
        clauses.append("correlation_id = ?")
        params.append(correlation_id.strip())
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    params.append(capped)
    with _connect() as conn:
        rows = conn.execute(
            f"SELECT * FROM tasks {where} ORDER BY created_at DESC LIMIT ?",
            params,
        ).fetchall()
    return [_row_to_task(r) for r in rows]


def reap_stale_claims(*, timeout_sec: int | None = None, actor: str = "reaper") -> dict[str, Any]:
    cfg = get_runtime_config()
    sec = int(timeout_sec if timeout_sec is not None else cfg.get("stale_claim_timeout_sec", DEFAULT_STALE_TIMEOUT_SEC))
    cutoff = (_utc_now() - timedelta(seconds=max(1, sec))).isoformat(timespec="seconds")
    requeued: list[str] = []
    with _connect(immediate=True) as conn:
        rows = conn.execute(
            """
            SELECT task_id, correlation_id, claimed_by, claimed_at
            FROM tasks
            WHERE status IN ('claimed', 'running') AND claimed_at != '' AND claimed_at <= ?
            """,
            (cutoff,),
        ).fetchall()
        now = _iso_now()
        for row in rows:
            conn.execute(
                """
                UPDATE tasks
                SET status = 'queued', claimed_by = '', claimed_at = '', updated_at = ?,
                    error = 'requeued_after_stale_claim'
                WHERE task_id = ?
                """,
                (now, row["task_id"]),
            )
            requeued.append(row["task_id"])
            _record_audit(
                conn,
                "stale_claim_requeued",
                actor=actor,
                correlation_id=row["correlation_id"],
                task_id=row["task_id"],
                detail={"previous_worker": row["claimed_by"], "claimed_at": row["claimed_at"]},
            )
    return {"ok": True, "requeued_count": len(requeued), "requeued_task_ids": requeued}


# ---------------------------------------------------------------------------
# Phase 2: Push Adapters (Extension Bridge, MacBook CUA, VPS CDP, Pull-Only)
# ---------------------------------------------------------------------------


def register_bridge_client(
    *,
    client_id: str,
    client_name: str = "",
    adapter: str = "extension_bridge",
    version: str = "",
    capabilities: list[str] | None = None,
) -> dict[str, Any]:
    cid = (client_id or "").strip()
    if not cid:
        return {"ok": False, "error": "client_id_required"}
    now = _iso_now()
    caps = capabilities if isinstance(capabilities, list) else []
    with _connect(immediate=True) as conn:
        conn.execute(
            """
            INSERT INTO bridge_clients (
                client_id, client_name, adapter, version, capabilities_json,
                last_heartbeat_at, registered_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(client_id) DO UPDATE SET
                client_name = CASE WHEN excluded.client_name != '' THEN excluded.client_name ELSE bridge_clients.client_name END,
                adapter = excluded.adapter,
                version = excluded.version,
                capabilities_json = excluded.capabilities_json,
                last_heartbeat_at = excluded.last_heartbeat_at
            """,
            (cid, client_name.strip(), adapter.strip(), version.strip(), json.dumps(caps), now, now),
        )
        _record_audit(conn, "bridge_client_registered", actor=cid, detail={"name": client_name, "version": version})
    return {"ok": True, "client_id": cid, "last_heartbeat_at": now}


def heartbeat_bridge_client(client_id: str) -> dict[str, Any]:
    cid = (client_id or "").strip()
    if not cid:
        return {"ok": False, "error": "client_id_required"}
    now = _iso_now()
    with _connect(immediate=True) as conn:
        cur = conn.execute(
            "UPDATE bridge_clients SET last_heartbeat_at = ? WHERE client_id = ?",
            (now, cid),
        )
        if cur.rowcount == 0:
            conn.execute(
                """
                INSERT INTO bridge_clients (
                    client_id, client_name, adapter, version, capabilities_json,
                    last_heartbeat_at, registered_at
                )
                VALUES (?, ?, 'extension_bridge', '', '[]', ?, ?)
                """,
                (cid, cid, now, now),
            )
    return {"ok": True, "client_id": cid, "last_heartbeat_at": now}


def list_bridge_clients() -> list[dict[str, Any]]:
    now = _utc_now()
    with _connect() as conn:
        rows = conn.execute("SELECT * FROM bridge_clients ORDER BY last_heartbeat_at DESC").fetchall()
    out: list[dict[str, Any]] = []
    for row in rows:
        hb = _parse_iso(row["last_heartbeat_at"])
        online = bool(hb and (now - hb).total_seconds() <= CLIENT_ONLINE_WINDOW_SEC)
        try:
            caps = json.loads(row["capabilities_json"] or "[]")
        except json.JSONDecodeError:
            caps = []
        out.append(
            {
                "client_id": row["client_id"],
                "client_name": row["client_name"],
                "adapter": row["adapter"],
                "version": row["version"],
                "capabilities": caps,
                "last_heartbeat_at": row["last_heartbeat_at"],
                "registered_at": row["registered_at"],
                "online": online,
            }
        )
    return out


def poll_browser_commands(*, client_id: str, adapter: str = "extension_bridge", limit: int = 5) -> list[dict[str, Any]]:
    cid = (client_id or "").strip()
    if not cid:
        return []
    capped = max(1, min(int(limit), 20))
    now = _iso_now()
    with _connect(immediate=True) as conn:
        cb = _get_circuit_breaker_in_tx(conn)
        if cb["tripped"]:
            return []
        rows = conn.execute(
            """
            SELECT * FROM browser_commands
            WHERE adapter = ? AND status = 'queued'
            ORDER BY created_at ASC
            LIMIT ?
            """,
            (adapter.strip(), capped),
        ).fetchall()
        claimed: list[dict[str, Any]] = []
        for row in rows:
            conn.execute(
                """
                UPDATE browser_commands
                SET status = 'claimed', client_id = ?, updated_at = ?
                WHERE command_id = ? AND status = 'queued'
                """,
                (cid, now, row["command_id"]),
            )
            updated = conn.execute(
                "SELECT * FROM browser_commands WHERE command_id = ?",
                (row["command_id"],),
            ).fetchone()
            claimed.append(_row_to_command(updated))
    return claimed


def ack_browser_command(
    *,
    command_id: str,
    client_id: str,
    status: str = "done",
    result: Any = None,
    error: str = "",
) -> dict[str, Any]:
    if status not in ("done", "failed"):
        return {"ok": False, "error": "invalid_command_status"}
    now = _iso_now()
    with _connect(immediate=True) as conn:
        row = conn.execute("SELECT * FROM browser_commands WHERE command_id = ?", (command_id.strip(),)).fetchone()
        if not row:
            return {"ok": False, "error": "command_not_found", "command_id": command_id}
        result_str = json.dumps(result, ensure_ascii=False) if result is not None else ""
        conn.execute(
            """
            UPDATE browser_commands
            SET status = ?, client_id = ?, result_json = ?, error = ?, updated_at = ?, completed_at = ?
            WHERE command_id = ?
            """,
            (status, client_id.strip(), result_str, error.strip(), now, now, row["command_id"]),
        )
        updated = conn.execute("SELECT * FROM browser_commands WHERE command_id = ?", (row["command_id"],)).fetchone()
        _record_audit(
            conn,
            f"browser_command_{status}",
            actor=client_id.strip() or "bridge_client",
            detail={"command_id": row["command_id"], "action": row["action"], "error": error.strip()},
        )
        return {"ok": True, "command": _row_to_command(updated)}


def list_browser_commands(*, limit: int = 30) -> list[dict[str, Any]]:
    capped = max(1, min(int(limit), 200))
    with _connect() as conn:
        rows = conn.execute(
            "SELECT * FROM browser_commands ORDER BY created_at DESC LIMIT ?",
            (capped,),
        ).fetchall()
    return [_row_to_command(r) for r in rows]


def _probe_vps_cdp(cdp_url: str, timeout: float = 2.0) -> dict[str, Any]:
    base = cdp_url.rstrip("/")
    try:
        req = urllib.request.Request(f"{base}/json/list", method="GET")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
        tabs = json.loads(raw)
        gemini_tabs = [
            {
                "id": t.get("id", ""),
                "title": t.get("title", ""),
                "url": t.get("url", ""),
                "type": t.get("type", ""),
            }
            for t in tabs
            if isinstance(t, dict) and "gemini.google.com" in str(t.get("url", ""))
        ]
        return {"reachable": True, "total_tabs": len(tabs), "gemini_tabs": gemini_tabs}
    except Exception as exc:
        return {"reachable": False, "error": str(exc), "gemini_tabs": []}


def _call_macbook_cua(
    *,
    action: str,
    target_session_id: str,
    payload: dict[str, Any],
    timeout: float = 10.0,
) -> dict[str, Any]:
    cfg = get_runtime_config()
    url = str(cfg.get("macbook_cua_url") or os.environ.get("MACBOOK_CUA_URL", "")).strip()
    if not url:
        return {"ok": False, "error": "macbook_cua_url_not_configured"}
    token_env = str(cfg.get("macbook_cua_token_env") or "MACBOOK_CUA_TOKEN").strip()
    token = os.environ.get(token_env, "").strip()
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    body = json.dumps(
        {
            "jsonrpc": "2.0",
            "id": uuid.uuid4().hex[:8],
            "method": "tools/call",
            "params": {
                "name": "gemini_bridge_action",
                "arguments": {
                    "action": action,
                    "target_session_id": target_session_id,
                    "payload": payload,
                },
            },
        }
    ).encode("utf-8")
    try:
        req = urllib.request.Request(url, data=body, headers=headers, method="POST")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
        return {"ok": True, "adapter": "macbook_cua", "response": json.loads(raw) if raw else {}}
    except urllib.error.HTTPError as exc:
        return {"ok": False, "adapter": "macbook_cua", "error": f"http_{exc.code}", "detail": exc.reason}
    except Exception as exc:
        return {"ok": False, "adapter": "macbook_cua", "error": str(exc)}


def execute_browser_action(
    *,
    action: str,
    adapter: str | None = None,
    target_session_id: str = "",
    payload: dict[str, Any] | None = None,
    actor: str = "hermes",
) -> dict[str, Any]:
    clean_action = (action or "").strip()
    if clean_action not in VALID_BROWSER_ACTIONS:
        return {"ok": False, "error": "invalid_browser_action", "valid_actions": list(VALID_BROWSER_ACTIONS)}

    cfg = get_runtime_config()
    chosen_adapter = (adapter or cfg.get("default_push_adapter") or "extension_bridge").strip()
    if chosen_adapter not in VALID_ADAPTERS:
        return {"ok": False, "error": "invalid_push_adapter", "valid_adapters": list(VALID_ADAPTERS)}

    data = payload if isinstance(payload, dict) else {}
    now = _iso_now()

    with _connect(immediate=True) as conn:
        cb = _get_circuit_breaker_in_tx(conn)
        if cb["tripped"]:
            return {"ok": False, "error": "circuit_breaker_tripped", "circuit_breaker": cb}

        command_id = f"gcmd_{uuid.uuid4().hex[:12]}"
        initial_status = "queued" if chosen_adapter == "extension_bridge" else "running"
        conn.execute(
            """
            INSERT INTO browser_commands (
                command_id, adapter, action, target_session_id, payload_json,
                status, created_at, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                command_id,
                chosen_adapter,
                clean_action,
                target_session_id.strip(),
                json.dumps(data, ensure_ascii=False),
                initial_status,
                now,
                now,
            ),
        )
        _record_audit(
            conn,
            "browser_action_enqueued",
            actor=actor,
            detail={
                "command_id": command_id,
                "adapter": chosen_adapter,
                "action": clean_action,
                "target_session_id": target_session_id.strip(),
            },
        )
        row = conn.execute("SELECT * FROM browser_commands WHERE command_id = ?", (command_id,)).fetchone()
        cmd = _row_to_command(row)

    if chosen_adapter == "extension_bridge":
        clients = list_bridge_clients()
        online_count = sum(1 for c in clients if c["online"])
        return {
            "ok": True,
            "dispatched": "queued_for_extension_bridge",
            "online_clients": online_count,
            "command": cmd,
        }

    if chosen_adapter == "pull_only":
        ack_browser_command(
            command_id=cmd["command_id"],
            client_id="pull_only",
            status="done",
            result={"mode": "pull_only", "note": "No push executed; Gemini will pull via gemini-workspace MCP."},
        )
        return {"ok": True, "dispatched": "pull_only", "command_id": cmd["command_id"]}

    if chosen_adapter == "vps_cdp":
        cdp_url = str(cfg.get("vps_cdp_url") or "http://127.0.0.1:9222")
        probe = _probe_vps_cdp(cdp_url)
        if not probe.get("reachable"):
            ack_browser_command(
                command_id=cmd["command_id"],
                client_id="vps_cdp",
                status="failed",
                error=str(probe.get("error") or "cdp_unreachable"),
            )
            return {"ok": False, "adapter": "vps_cdp", "error": "cdp_unreachable", "detail": probe}
        if clean_action in ("sync_sessions", "snapshot"):
            synced_items = [
                {
                    "session_id": t["url"].rstrip("/").split("/")[-1],
                    "title": t["title"],
                    "url": t["url"],
                    "source": "vps_cdp",
                    "active_tab_id": t["id"],
                }
                for t in probe.get("gemini_tabs", [])
                if "/app/" in t.get("url", "")
            ]
            if synced_items:
                sync_sessions(synced_items, source="vps_cdp", actor="vps_cdp")
        ack_browser_command(
            command_id=cmd["command_id"],
            client_id="vps_cdp",
            status="done",
            result=probe,
        )
        return {"ok": True, "adapter": "vps_cdp", "command_id": cmd["command_id"], "result": probe}

    # macbook_cua
    cua_res = _call_macbook_cua(action=clean_action, target_session_id=target_session_id.strip(), payload=data)
    ack_browser_command(
        command_id=cmd["command_id"],
        client_id="macbook_cua",
        status="done" if cua_res.get("ok") else "failed",
        result=cua_res if cua_res.get("ok") else None,
        error="" if cua_res.get("ok") else str(cua_res.get("error") or "macbook_cua_failed"),
    )
    return {**cua_res, "command_id": cmd["command_id"]}


def get_adapters_health() -> dict[str, Any]:
    cfg = get_runtime_config()
    clients = list_bridge_clients()
    online_clients = [c for c in clients if c["online"]]
    cua_url = str(cfg.get("macbook_cua_url") or os.environ.get("MACBOOK_CUA_URL", "")).strip()
    cdp_url = str(cfg.get("vps_cdp_url") or "http://127.0.0.1:9222").strip()
    cdp_probe = _probe_vps_cdp(cdp_url, timeout=1.0)
    return {
        "extension_bridge": {
            "status": "online" if online_clients else "waiting_for_client",
            "online_clients": len(online_clients),
            "registered_clients": len(clients),
            "clients": clients,
        },
        "macbook_cua": {
            "status": "configured" if cua_url else "unconfigured",
            "configured": bool(cua_url),
        },
        "vps_cdp": {
            "status": "online" if cdp_probe.get("reachable") else "offline",
            "url": cdp_url,
            "gemini_tabs": len(cdp_probe.get("gemini_tabs", [])),
        },
        "pull_only": {
            "status": "online",
            "note": "Always available via gemini-workspace MCP + scripts/gemini_bridge_cli.py",
        },
    }


def list_audit_log(*, limit: int = 50, correlation_id: str = "") -> list[dict[str, Any]]:
    capped = max(1, min(int(limit), 200))
    with _connect() as conn:
        if correlation_id.strip():
            rows = conn.execute(
                "SELECT * FROM audit_log WHERE correlation_id = ? ORDER BY id DESC LIMIT ?",
                (correlation_id.strip(), capped),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM audit_log ORDER BY id DESC LIMIT ?",
                (capped,),
            ).fetchall()
    out: list[dict[str, Any]] = []
    for row in rows:
        try:
            detail = json.loads(row["detail_json"] or "{}")
        except json.JSONDecodeError:
            detail = {}
        out.append(
            {
                "id": row["id"],
                "event_type": row["event_type"],
                "actor": row["actor"],
                "correlation_id": row["correlation_id"],
                "task_id": row["task_id"],
                "detail": detail,
                "created_at": row["created_at"],
            }
        )
    return out


def get_bridge_status() -> dict[str, Any]:
    with _connect() as conn:
        cb = _get_circuit_breaker_in_tx(conn)
        task_counts = {
            row["status"]: row["cnt"]
            for row in conn.execute("SELECT status, COUNT(*) AS cnt FROM tasks GROUP BY status").fetchall()
        }
        session_count = conn.execute("SELECT COUNT(*) AS cnt FROM sessions").fetchone()["cnt"]
        pending_cmds = conn.execute(
            "SELECT COUNT(*) AS cnt FROM browser_commands WHERE status IN ('queued', 'claimed')"
        ).fetchone()["cnt"]
    token = get_bridge_token()
    masked = f"{token[:6]}...{token[-4:]}" if len(token) >= 12 else "***"
    return {
        "ok": True,
        "version": "0.1.0",
        "db_path": str(get_db_path()),
        "bridge_token_hint": masked,
        "circuit_breaker": cb,
        "counts": {
            "sessions": session_count,
            "tasks": {s: int(task_counts.get(s, 0)) for s in VALID_TASK_STATUSES},
            "pending_browser_commands": pending_cmds,
        },
        "adapters": get_adapters_health(),
        "config": {
            "default_max_hops": get_runtime_config().get("default_max_hops", DEFAULT_MAX_HOPS),
            "hard_max_hops": HARD_MAX_HOPS,
            "default_push_adapter": get_runtime_config().get("default_push_adapter", "extension_bridge"),
            "stale_claim_timeout_sec": get_runtime_config().get("stale_claim_timeout_sec", DEFAULT_STALE_TIMEOUT_SEC),
        },
    }

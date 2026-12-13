import {
  Badge,
  Button,
  PALETTE_AREA,
  ROUTES_AREA,
  SIDEBAR_NAV_AREA,
  host,
} from "@hermes/plugin-sdk";
import { createElement as h, useCallback, useEffect, useMemo, useState } from "react";

const ID = "gemini-bridge";
const PATH = "/gemini-bridge";

const ADAPTER_OPTIONS = [
  { id: "extension_bridge", label: "Extension Bridge (Chrome拡張)" },
  { id: "macbook_cua", label: "MacBook CUA / CDP" },
  { id: "vps_cdp", label: "VPS Local CDP" },
  { id: "pull_only", label: "Pull Only (MCP循環のみ)" },
];

const BROWSER_ACTIONS = [
  { id: "sync_sessions", label: "セッション同期 (sync_sessions)" },
  { id: "focus_tab", label: "タブにフォーカス (focus_tab)" },
  { id: "navigate_spa", label: "SPA遷移 (navigate_spa)" },
  { id: "send_prompt", label: "プロンプト送信 (send_prompt)" },
  { id: "snapshot", label: "スナップショット (snapshot)" },
  { id: "open_session", label: "セッションを開く (open_session)" },
];

const S = {
  root: {
    padding: "20px 24px",
    maxWidth: "1240px",
    margin: "0 auto",
    display: "flex",
    flexDirection: "column",
    gap: "16px",
    fontFamily: "var(--ui-font-sans, system-ui, -apple-system, sans-serif)",
  },
  card: {
    background: "var(--ui-bg-secondary, rgba(128,128,128,0.06))",
    border: "1px solid var(--ui-stroke-tertiary, rgba(128,128,128,0.22))",
    borderRadius: "10px",
    padding: "14px 16px",
  },
  row: { display: "flex", alignItems: "center", gap: "10px", flexWrap: "wrap" },
  between: { display: "flex", alignItems: "center", justifyContent: "space-between", gap: "12px", flexWrap: "wrap" },
  grid4: { display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(220px, 1fr))", gap: "10px" },
  input: {
    background: "var(--ui-bg-primary, transparent)",
    color: "inherit",
    border: "1px solid var(--ui-stroke-tertiary, rgba(128,128,128,0.3))",
    borderRadius: "6px",
    padding: "7px 10px",
    fontSize: "13px",
  },
  textarea: {
    width: "100%",
    minHeight: "76px",
    background: "var(--ui-bg-primary, transparent)",
    color: "inherit",
    border: "1px solid var(--ui-stroke-tertiary, rgba(128,128,128,0.3))",
    borderRadius: "6px",
    padding: "8px 10px",
    fontSize: "13px",
    fontFamily: "var(--ui-font-mono, monospace)",
    resize: "vertical",
    boxSizing: "border-box",
  },
  mono: { fontFamily: "var(--ui-font-mono, monospace)", fontSize: "12px" },
  muted: { fontSize: "12px", opacity: 0.7 },
  table: { width: "100%", borderCollapse: "collapse", fontSize: "13px" },
  th: {
    textAlign: "left",
    padding: "8px 10px",
    borderBottom: "1px solid var(--ui-stroke-tertiary, rgba(128,128,128,0.22))",
    fontSize: "12px",
    opacity: 0.75,
  },
  td: {
    padding: "8px 10px",
    borderBottom: "1px solid var(--ui-stroke-tertiary, rgba(128,128,128,0.12))",
    verticalAlign: "top",
  },
};

function statusTone(status) {
  if (status === "online" || status === "done" || status === "active") return "success";
  if (status === "tripped" || status === "failed" || status === "offline") return "danger";
  if (status === "claimed" || status === "running" || status === "queued" || status === "waiting_for_client") {
    return "warning";
  }
  return "neutral";
}

function GeminiBridgePage({ ctx }) {
  const [tab, setTab] = useState("tasks");
  const [loading, setLoading] = useState(true);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");

  const [statusData, setStatusData] = useState(null);
  const [sessions, setSessions] = useState([]);
  const [tasks, setTasks] = useState([]);
  const [commands, setCommands] = useState([]);
  const [audit, setAudit] = useState([]);

  const [statusFilter, setStatusFilter] = useState("");
  const [cbReason, setCbReason] = useState("");

  // Task dispatch form
  const [prompt, setPrompt] = useState("");
  const [targetSession, setTargetSession] = useState("");
  const [pushAdapter, setPushAdapter] = useState("extension_bridge");
  const [maxHops, setMaxHops] = useState(3);
  const [triggerPush, setTriggerPush] = useState(false);

  // Browser action form
  const [browserAction, setBrowserAction] = useState("sync_sessions");
  const [browserAdapter, setBrowserAdapter] = useState("extension_bridge");
  const [browserSession, setBrowserSession] = useState("");
  const [browserPayload, setBrowserPayload] = useState("{}");

  const loadAll = useCallback(async () => {
    setError("");
    try {
      const [st, ss, ts, cs, au] = await Promise.all([
        ctx.rest("/status", { timeoutMs: 15000 }),
        ctx.rest("/sessions?limit=100", { timeoutMs: 15000 }),
        ctx.rest(`/tasks?limit=100${statusFilter ? `&status=${encodeURIComponent(statusFilter)}` : ""}`, {
          timeoutMs: 15000,
        }),
        ctx.rest("/commands?limit=50", { timeoutMs: 15000 }),
        ctx.rest("/audit?limit=80", { timeoutMs: 15000 }),
      ]);
      setStatusData(st);
      setSessions(Array.isArray(ss?.sessions) ? ss.sessions : []);
      setTasks(Array.isArray(ts?.tasks) ? ts.tasks : []);
      setCommands(Array.isArray(cs?.commands) ? cs.commands : []);
      setAudit(Array.isArray(au?.events) ? au.events : []);
    } catch (e) {
      setError(String(e?.message || e || "Failed to load Gemini Bridge status"));
    } finally {
      setLoading(false);
    }
  }, [ctx, statusFilter]);

  useEffect(() => {
    loadAll();
    const timer = setInterval(loadAll, 15000);
    return () => clearInterval(timer);
  }, [loadAll]);

  const cbTripped = Boolean(statusData?.circuit_breaker?.tripped);
  const adapters = statusData?.adapters || {};

  const handleCircuitBreaker = async (tripped) => {
    setBusy(true);
    setError("");
    setNotice("");
    try {
      await ctx.rest("/circuit-breaker", {
        method: "POST",
        body: { tripped, reason: tripped ? cbReason || "Manual emergency stop from dashboard" : "" },
      });
      setNotice(tripped ? "サーキットブレーカーを発動しました（新規投入を停止）" : "サーキットブレーカーを解除しました");
      setCbReason("");
      await loadAll();
    } catch (e) {
      setError(String(e?.message || e));
    } finally {
      setBusy(false);
    }
  };

  const handleDispatch = async (e) => {
    e.preventDefault();
    if (!prompt.trim()) return;
    setBusy(true);
    setError("");
    setNotice("");
    try {
      const res = await ctx.rest("/tasks", {
        method: "POST",
        body: {
          prompt: prompt.trim(),
          target_session_id: targetSession.trim(),
          push_adapter: pushAdapter,
          max_hops: Number(maxHops) || 3,
          trigger_push: triggerPush,
        },
      });
      setNotice(`タスクを投入しました: ${res?.task?.task_id || "ok"}`);
      setPrompt("");
      await loadAll();
    } catch (err) {
      setError(String(err?.message || err));
    } finally {
      setBusy(false);
    }
  };

  const handleTaskAction = async (taskId, op) => {
    setBusy(true);
    setError("");
    try {
      await ctx.rest(`/tasks/${encodeURIComponent(taskId)}/${op}`, { method: "POST" });
      await loadAll();
    } catch (err) {
      setError(String(err?.message || err));
    } finally {
      setBusy(false);
    }
  };

  const handleReapStale = async () => {
    setBusy(true);
    setError("");
    try {
      const res = await ctx.rest("/reap-stale", { method: "POST", body: {} });
      setNotice(`タイムアウト回収: ${res?.requeued_count ?? 0} 件を再キュー化しました`);
      await loadAll();
    } catch (err) {
      setError(String(err?.message || err));
    } finally {
      setBusy(false);
    }
  };

  const handleBrowserAction = async (e) => {
    e.preventDefault();
    setBusy(true);
    setError("");
    setNotice("");
    let parsed = {};
    try {
      parsed = browserPayload.trim() ? JSON.parse(browserPayload) : {};
    } catch (parseErr) {
      setError(`Payload JSON エラー: ${parseErr.message}`);
      setBusy(false);
      return;
    }
    try {
      const res = await ctx.rest("/browser/action", {
        method: "POST",
        body: {
          action: browserAction,
          adapter: browserAdapter,
          target_session_id: browserSession.trim(),
          payload: parsed,
        },
      });
      setNotice(`ブラウザアクション実行: ${res?.dispatched || res?.adapter || "ok"}`);
      await loadAll();
    } catch (err) {
      setError(String(err?.message || err));
    } finally {
      setBusy(false);
    }
  };

  const counts = statusData?.counts?.tasks || {};
  const tabDefs = useMemo(
    () => [
      { id: "tasks", label: `Tasks (${tasks.length})` },
      { id: "sessions", label: `Sessions (${sessions.length})` },
      { id: "browser", label: `Browser Push (${commands.length})` },
      { id: "audit", label: `Audit Log (${audit.length})` },
    ],
    [tasks.length, sessions.length, commands.length, audit.length]
  );

  return h(
    "div",
    { style: S.root },
    // Header & Circuit Breaker
    h(
      "div",
      { style: S.card },
      h(
        "div",
        { style: S.between },
        h(
          "div",
          null,
          h("h2", { style: { margin: 0, fontSize: "18px" } }, "Gemini Bridge (MCP Cyclic + Push)"),
          h(
            "div",
            { style: { ...S.muted, marginTop: "4px" } },
            `Queued: ${counts.queued ?? 0} / Claimed: ${counts.claimed ?? 0} / Done: ${counts.done ?? 0} / Failed: ${counts.failed ?? 0}`,
            statusData?.bridge_token_hint ? ` · Bridge Token: ${statusData.bridge_token_hint}` : ""
          )
        ),
        h(
          "div",
          { style: S.row },
          h(Badge, { variant: cbTripped ? "danger" : "success" }, cbTripped ? "CIRCUIT BREAKER: TRIPPED" : "ACTIVE"),
          h(Button, { size: "sm", disabled: busy, onClick: loadAll }, "更新"),
          h(Button, { size: "sm", disabled: busy, onClick: handleReapStale }, "滞留タスク回収")
        )
      ),
      h(
        "div",
        { style: { ...S.row, marginTop: "12px" } },
        cbTripped
          ? h(
              "div",
              { style: { ...S.row, width: "100%", justifyContent: "space-between" } },
              h(
                "span",
                { style: { fontSize: "13px" } },
                `停止理由: ${statusData?.circuit_breaker?.reason || "(none)"} (${statusData?.circuit_breaker?.tripped_at || ""})`
              ),
              h(Button, { size: "sm", disabled: busy, onClick: () => handleCircuitBreaker(false) }, "サーキットブレーカー解除")
            )
          : h(
              "div",
              { style: { ...S.row, width: "100%" } },
              h("input", {
                style: { ...S.input, flex: 1, minWidth: "220px" },
                placeholder: "緊急停止理由（任意）",
                value: cbReason,
                onChange: (e) => setCbReason(e.target.value),
              }),
              h(Button, { size: "sm", disabled: busy, onClick: () => handleCircuitBreaker(true) }, "緊急停止 (Trip)")
            )
      )
    ),

    error ? h("div", { style: { ...S.card, borderColor: "rgba(220,38,38,0.5)", color: "#ef4444" } }, error) : null,
    notice ? h("div", { style: { ...S.card, borderColor: "rgba(34,197,94,0.45)" } }, notice) : null,

    // Adapter Health Strip
    h(
      "div",
      { style: S.grid4 },
      Object.entries(adapters).map(([name, info]) =>
        h(
          "div",
          { key: name, style: S.card },
          h(
            "div",
            { style: S.between },
            h("strong", { style: { fontSize: "13px" } }, name),
            h(Badge, { variant: statusTone(info?.status) }, String(info?.status || "unknown"))
          ),
          h(
            "div",
            { style: { ...S.muted, marginTop: "6px" } },
            name === "extension_bridge"
              ? `オンライン拡張: ${info?.online_clients ?? 0} / 登録済: ${info?.registered_clients ?? 0}`
              : name === "vps_cdp"
                ? `Geminiタブ: ${info?.gemini_tabs ?? 0} (${info?.url || ""})`
                : name === "macbook_cua"
                  ? info?.configured
                    ? "エンドポイント設定済"
                    : "未設定 (MACBOOK_CUA_URL)"
                  : info?.note || "MCP循環常時待機"
          )
        )
      )
    ),

    // Tabs
    h(
      "div",
      { style: S.row },
      tabDefs.map((t) =>
        h(
          Button,
          {
            key: t.id,
            size: "sm",
            variant: tab === t.id ? "primary" : "secondary",
            onClick: () => setTab(t.id),
          },
          t.label
        )
      )
    ),

    loading
      ? h("div", { style: S.card }, "読み込み中...")
      : tab === "tasks"
        ? h(
            "div",
            { style: { display: "flex", flexDirection: "column", gap: "14px" } },
            h(
              "form",
              { style: S.card, onSubmit: handleDispatch },
              h("div", { style: { fontWeight: 600, marginBottom: "8px", fontSize: "14px" } }, "新規タスク投入 (Hermes → Gemini)"),
              h("textarea", {
                style: S.textarea,
                placeholder: "Gemini / Spark に実行させるプロンプトを入力...",
                value: prompt,
                onChange: (e) => setPrompt(e.target.value),
              }),
              h(
                "div",
                { style: { ...S.row, marginTop: "10px" } },
                h("input", {
                  style: { ...S.input, minWidth: "200px" },
                  placeholder: "対象セッションID (任意)",
                  value: targetSession,
                  onChange: (e) => setTargetSession(e.target.value),
                }),
                h(
                  "select",
                  { style: S.input, value: pushAdapter, onChange: (e) => setPushAdapter(e.target.value) },
                  ADAPTER_OPTIONS.map((opt) => h("option", { key: opt.id, value: opt.id }, opt.label))
                ),
                h("input", {
                  type: "number",
                  min: 1,
                  max: 10,
                  style: { ...S.input, width: "90px" },
                  value: maxHops,
                  onChange: (e) => setMaxHops(e.target.value),
                  title: "最大循環ホップ数",
                }),
                h(
                  "label",
                  { style: { ...S.row, fontSize: "12px", cursor: "pointer" } },
                  h("input", {
                    type: "checkbox",
                    checked: triggerPush,
                    onChange: (e) => setTriggerPush(e.target.checked),
                  }),
                  "同時にPush送信"
                ),
                h(Button, { type: "submit", size: "sm", disabled: busy || cbTripped || !prompt.trim() }, "キュー投入")
              )
            ),
            h(
              "div",
              { style: S.card },
              h(
                "div",
                { style: { ...S.between, marginBottom: "10px" } },
                h("strong", { style: { fontSize: "14px" } }, "タスクキュー一覧"),
                h(
                  "select",
                  { style: S.input, value: statusFilter, onChange: (e) => setStatusFilter(e.target.value) },
                  h("option", { value: "" }, "すべて"),
                  ["queued", "claimed", "running", "done", "failed", "cancelled"].map((st) =>
                    h("option", { key: st, value: st }, st)
                  )
                )
              ),
              h(
                "table",
                { style: S.table },
                h(
                  "thead",
                  null,
                  h(
                    "tr",
                    null,
                    h("th", { style: S.th }, "Task / Correlation"),
                    h("th", { style: S.th }, "Status / Hops"),
                    h("th", { style: S.th }, "Prompt / Result"),
                    h("th", { style: S.th }, "操作")
                  )
                ),
                h(
                  "tbody",
                  null,
                  tasks.length === 0
                    ? h("tr", null, h("td", { colSpan: 4, style: S.td }, "タスクはありません"))
                    : tasks.map((tk) =>
                        h(
                          "tr",
                          { key: tk.task_id },
                          h(
                            "td",
                            { style: S.td },
                            h("div", { style: S.mono }, tk.task_id),
                            h("div", { style: S.muted }, `corr: ${tk.correlation_id}`),
                            tk.target_session_id ? h("div", { style: S.muted }, `session: ${tk.target_session_id}`) : null
                          ),
                          h(
                            "td",
                            { style: S.td },
                            h(Badge, { variant: statusTone(tk.status) }, tk.status),
                            h("div", { style: { ...S.muted, marginTop: "4px" } }, `hop ${tk.hop_count}/${tk.max_hops}`),
                            h("div", { style: S.muted }, tk.push_adapter)
                          ),
                          h(
                            "td",
                            { style: S.td },
                            h("div", { style: { whiteSpace: "pre-wrap", maxWidth: "460px" } }, tk.prompt),
                            tk.result
                              ? h(
                                  "pre",
                                  { style: { ...S.mono, marginTop: "6px", opacity: 0.85, whiteSpace: "pre-wrap" } },
                                  typeof tk.result === "string" ? tk.result : JSON.stringify(tk.result, null, 2)
                                )
                              : null,
                            tk.error ? h("div", { style: { color: "#ef4444", fontSize: "12px", marginTop: "4px" } }, tk.error) : null
                          ),
                          h(
                            "td",
                            { style: S.td },
                            h(
                              "div",
                              { style: S.row },
                              ["queued", "claimed", "running"].includes(tk.status)
                                ? h(Button, { size: "sm", disabled: busy, onClick: () => handleTaskAction(tk.task_id, "cancel") }, "停止")
                                : null,
                              ["failed", "cancelled", "claimed"].includes(tk.status)
                                ? h(Button, { size: "sm", disabled: busy, onClick: () => handleTaskAction(tk.task_id, "retry") }, "再試行")
                                : null
                            )
                          )
                        )
                      )
                )
              )
            )
          )
        : tab === "sessions"
          ? h(
              "div",
              { style: S.card },
              h("strong", { style: { fontSize: "14px" } }, "同期済み Gemini セッション"),
              h(
                "table",
                { style: { ...S.table, marginTop: "10px" } },
                h(
                  "thead",
                  null,
                  h(
                    "tr",
                    null,
                    h("th", { style: S.th }, "Session ID / Title"),
                    h("th", { style: S.th }, "Source"),
                    h("th", { style: S.th }, "Last Seen"),
                    h("th", { style: S.th }, "操作")
                  )
                ),
                h(
                  "tbody",
                  null,
                  sessions.length === 0
                    ? h("tr", null, h("td", { colSpan: 4, style: S.td }, "同期済みセッションはありません"))
                    : sessions.map((s) =>
                        h(
                          "tr",
                          { key: s.session_id },
                          h(
                            "td",
                            { style: S.td },
                            h("div", { style: { fontWeight: 600 } }, s.title || s.session_id),
                            h("div", { style: S.mono }, s.session_id),
                            s.last_message_preview ? h("div", { style: S.muted }, s.last_message_preview) : null
                          ),
                          h("td", { style: S.td }, h(Badge, null, s.source)),
                          h("td", { style: S.td }, h("span", { style: S.mono }, s.last_seen_at)),
                          h(
                            "td",
                            { style: S.td },
                            h(
                              Button,
                              {
                                size: "sm",
                                onClick: () => {
                                  setTargetSession(s.session_id);
                                  setTab("tasks");
                                },
                              },
                              "タスク投入"
                            )
                          )
                        )
                      )
                )
              )
            )
          : tab === "browser"
            ? h(
                "div",
                { style: { display: "flex", flexDirection: "column", gap: "14px" } },
                h(
                  "form",
                  { style: S.card, onSubmit: handleBrowserAction },
                  h("div", { style: { fontWeight: 600, marginBottom: "8px", fontSize: "14px" } }, "ブラウザ Push アクション送信"),
                  h(
                    "div",
                    { style: S.row },
                    h(
                      "select",
                      { style: S.input, value: browserAction, onChange: (e) => setBrowserAction(e.target.value) },
                      BROWSER_ACTIONS.map((a) => h("option", { key: a.id, value: a.id }, a.label))
                    ),
                    h(
                      "select",
                      { style: S.input, value: browserAdapter, onChange: (e) => setBrowserAdapter(e.target.value) },
                      ADAPTER_OPTIONS.map((opt) => h("option", { key: opt.id, value: opt.id }, opt.label))
                    ),
                    h("input", {
                      style: { ...S.input, minWidth: "200px" },
                      placeholder: "Session ID (任意)",
                      value: browserSession,
                      onChange: (e) => setBrowserSession(e.target.value),
                    })
                  ),
                  h("textarea", {
                    style: { ...S.textarea, marginTop: "8px" },
                    value: browserPayload,
                    onChange: (e) => setBrowserPayload(e.target.value),
                    placeholder: '{"prompt": "..."}',
                  }),
                  h(
                    "div",
                    { style: { marginTop: "8px" } },
                    h(Button, { type: "submit", size: "sm", disabled: busy || cbTripped }, "Push 実行")
                  )
                ),
                h(
                  "div",
                  { style: S.card },
                  h("strong", { style: { fontSize: "14px" } }, "直近のブラウザコマンド履歴"),
                  h(
                    "table",
                    { style: { ...S.table, marginTop: "10px" } },
                    h(
                      "thead",
                      null,
                      h(
                        "tr",
                        null,
                        h("th", { style: S.th }, "Command ID"),
                        h("th", { style: S.th }, "Adapter / Action"),
                        h("th", { style: S.th }, "Status"),
                        h("th", { style: S.th }, "Result / Error")
                      )
                    ),
                    h(
                      "tbody",
                      null,
                      commands.length === 0
                        ? h("tr", null, h("td", { colSpan: 4, style: S.td }, "履歴はありません"))
                        : commands.map((c) =>
                            h(
                              "tr",
                              { key: c.command_id },
                              h("td", { style: { ...S.td, ...S.mono } }, c.command_id),
                              h("td", { style: S.td }, `${c.adapter} / ${c.action}`),
                              h("td", { style: S.td }, h(Badge, { variant: statusTone(c.status) }, c.status)),
                              h(
                                "td",
                                { style: { ...S.td, ...S.mono } },
                                c.error || (c.result ? JSON.stringify(c.result) : "-")
                              )
                            )
                          )
                    )
                  )
                )
              )
            : h(
                "div",
                { style: S.card },
                h("strong", { style: { fontSize: "14px" } }, "監査ログ (ホップ制御・サーキットブレーカー・同期履歴)"),
                h(
                  "table",
                  { style: { ...S.table, marginTop: "10px" } },
                  h(
                    "thead",
                    null,
                    h(
                      "tr",
                      null,
                      h("th", { style: S.th }, "Time"),
                      h("th", { style: S.th }, "Event"),
                      h("th", { style: S.th }, "Actor / Correlation"),
                      h("th", { style: S.th }, "Detail")
                    )
                  ),
                  h(
                    "tbody",
                    null,
                    audit.length === 0
                      ? h("tr", null, h("td", { colSpan: 4, style: S.td }, "ログはありません"))
                      : audit.map((ev) =>
                          h(
                            "tr",
                            { key: ev.id },
                            h("td", { style: { ...S.td, ...S.mono } }, ev.created_at),
                            h("td", { style: S.td }, h(Badge, null, ev.event_type)),
                            h(
                              "td",
                              { style: S.td },
                              h("div", null, ev.actor),
                              ev.correlation_id ? h("div", { style: S.muted }, ev.correlation_id) : null
                            ),
                            h("td", { style: { ...S.td, ...S.mono } }, JSON.stringify(ev.detail))
                          )
                        )
                  )
                )
              )
  );
}

export default {
  id: ID,
  name: "Gemini Bridge",
  description: "Hybrid cyclic orchestration bridge for Gemini Web / Spark sessions, MCP task queue, and Push adapters",
  defaultEnabled: true,
  register(ctx) {
    ctx.registerMany([
      {
        id: "page",
        area: ROUTES_AREA,
        data: { path: PATH },
        render: () => h("div", { style: { height: "100%", width: "100%" } }, h(GeminiBridgePage, { ctx })),
      },
      {
        id: "nav",
        area: SIDEBAR_NAV_AREA,
        data: { path: PATH, label: "Gemini Bridge", codicon: "sparkle" },
      },
      {
        id: "cmd",
        area: PALETTE_AREA,
        data: { label: "Open Gemini Bridge", run: () => host.navigate(PATH) },
      },
    ]);
  },
};

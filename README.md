# hermes-plugin-gemini-bridge

Hybrid cyclic orchestration plugin for **Hermes Agent** (`v0.23.2+`) that lets Hermes manage **Gemini Web / Spark** sessions and tasks through a two-plane architecture:

1. **Phase 1 — MCP Cyclic Bus (Pull / Data Plane)**:
   - WAL-mode SQLite queue & session store (`~/.hermes/state/gemini-bridge/bridge.db`) shared between Hermes tools and `gemini-workspace` MCP (`scripts/gemini_bridge_cli.py`).
   - Atomic `BEGIN IMMEDIATE` task claiming, idempotency keys, stale-claim reaping, and full audit logging.
2. **Phase 2 — Pluggable Push Adapters (Wake / UI Control Plane)**:
   - `extension_bridge`: Authenticated REST protocol (`/api/plugins/gemini-bridge/bridge/*`) for Chrome extensions (such as `Gemini Gravity in Chrome`) to register, heartbeat, sync sessions, poll browser commands, and ACK results without touching extension branches directly.
   - `macbook_cua`: Optional JSON-RPC HTTP forwarder to a MacBook CUA / local Chrome CDP bridge.
   - `vps_cdp`: Local Chromium CDP HTTP probe & Gemini tab discovery (`http://127.0.0.1:9222`).
   - `pull_only`: Pure MCP cyclic mode with zero browser dependency.
3. **Phase 3 — Hermes Webapp Dashboard & Safety Guards (`#/gemini-bridge`)**:
   - Standalone ESM plugin (`dashboard/webapp-plugin.js` → `~/.hermes/desktop-plugins/gemini-bridge/plugin.js`, `defaultEnabled: true`).
   - **Loop Prevention**: Inherited `correlation_id` + `hop_count` tracking with per-chain `max_hops` (hard ceiling: `10`).
   - **Circuit Breaker**: One-click emergency stop / resume persisted in SQLite, blocking new task dispatches and browser pushes immediately.

## Installation on Hermes Host (Ubuntu VPS)

```bash
git clone https://github.com/kamihicouki/hermes-plugin-gemini-bridge.git ~/.hermes/plugins/gemini-bridge
mkdir -p ~/.hermes/desktop-plugins/gemini-bridge
cp ~/.hermes/plugins/gemini-bridge/dashboard/webapp-plugin.js ~/.hermes/desktop-plugins/gemini-bridge/plugin.js
```

## Gemini Workspace MCP Usage (`scripts/gemini_bridge_cli.py`)

From a Gemini Web / Spark session connected to `gemini-workspace`:

```bash
# Check bridge health & queue
python3 ~/.hermes/plugins/gemini-bridge/scripts/gemini_bridge_cli.py status

# Claim next queued task atomically
python3 ~/.hermes/plugins/gemini-bridge/scripts/gemini_bridge_cli.py claim --worker gemini-spark-1

# Report completion back to Hermes
python3 ~/.hermes/plugins/gemini-bridge/scripts/gemini_bridge_cli.py complete \
  --task-id gtask_xxxxxxxxxxxx \
  --result-json '{"summary": "Completed check"}'
```

## Development & Testing

```bash
pip install -e ".[dev]"
pytest -v
node --check dashboard/webapp-plugin.js
```

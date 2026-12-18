# Relay Adapters

`relay` keeps all state, coordination, delivery classification (`DeliveryClass`), and async execution in the Rust daemon. Harness and orchestrator adapters are thin, replaceable glue:

## 1. Paseo Bridge (`adapters/paseo-relay/`) — Wakes ALL Paseo Agents

One Paseo plugin covers **every harness launched inside Paseo** (Antigravity, Pi, Claude, Codex):
- Injects `RELAY_AGENT_ID`, `RELAY_NODE_URL`, `mcpServers.relay` (with `X-Relay-Agent` header), and a concise `appendSystemPrompt` on `agent.open.before`.
- Syncs harness ground-truth runtime state (`turn_state`, `last_turn_at`, `pending_permission`, `last_activity`, workspace aliases) over bidirectional `ws://127.0.0.1:7421/ws/events?adapter=paseo-relay` (never overwriting agent-owned `name` or checked-in `cwd`).
- Obeys `event.delivery` (`wake` / `interrupt`) to wake sleeping or running agents via `paseo.agents.ref(agentId).send(..., { activeTurnBehavior: "steer" })`, sends `wake_receipt` / `ack_wake` frames back over WS, replays missed wakeups on reconnect, fulfills `notify_on_idle` asks, and renders live background wait indicators in Paseo's UI.

Install locally:
```sh
cd adapters/paseo-relay
npm install && npm run typecheck
paseo plugin install "$(pwd)" --id paseo-relay
paseo plugin ls
```

## 2. Antigravity Plugin (`adapters/antigravity/`)

Native Antigravity plugin (`plugin.json` + `hooks.json` + `rules/AGENTS.md`):
- **`SessionStart`**: Auto-registers with `relay` (`/api/peer`) and injects active peers + `WORKSPACE_BUSY` warnings via `injectSteps`.
- **`PreInvocation`**: Drains `/api/alerts/{agent_id}` before every model step so live messages arrive between tool calls.
- **`PreToolUse` (`run_command`)**: Redirects native `run_command` to `relay`'s non-blocking `job_act` (fails open if `relay node` is down, or set `RELAY_ALLOW_NATIVE_CMD=1`).

Install by symlinking into `~/.gemini/config/plugins/relay`:
```sh
mkdir -p ~/.gemini/config/plugins
ln -s "$(pwd)/adapters/antigravity" ~/.gemini/config/plugins/relay
```

When Antigravity runs inside Paseo, `paseo-relay` wakes it automatically when idle. When run standalone (`agy`), `SessionStart` + `PreInvocation` + `wait_events` still work with zero extra setup.

## 3. Standalone Pi Extension (`adapters/pi/relay-extension.ts`)

Replaces `pi-intercom` for standalone Pi sessions (outside Paseo):
- Connects to `ws://127.0.0.1:7421/ws/events` and delivers wakeable events (`delivery === "wake" | "interrupt"`) via `pi.sendUserMessage(..., { deliverAs: "steer" | "followUp" })`.
- Blocks Pi's native blocking `bash` tool in favor of MCP `job_act` (override with `RELAY_ALLOW_NATIVE_CMD=1`).

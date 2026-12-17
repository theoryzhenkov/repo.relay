# Relay Adapters

`relay` keeps all state, coordination, and async execution in the Rust daemon. Harness and orchestrator adapters are thin, replaceable glue:

## 1. Paseo Bridge (`adapters/paseo-relay/`) — Wakes ALL Paseo Agents

One server-only Paseo plugin covers **every harness launched inside Paseo** (Antigravity, Pi, Claude, Codex):
- Injects `RELAY_AGENT_ID`, `RELAY_NODE_URL`, `mcpServers.relay` (with `X-Relay-Agent` header), and a 1-line `appendSystemPrompt` on `agent.open.before`.
- Subscribes to `ws://127.0.0.1:7421/ws/events` and wakes sleeping agents via `paseo.agents.ref(agentId).send(..., { activeTurnBehavior: "queue" })`.

Install locally once Paseo plugins are enabled:
```sh
cd adapters/paseo-relay
npm install && npm run typecheck
paseo plugin install /Users/theor/local/infra/prj.relay/repo.relay/adapters/paseo-relay
paseo plugin ls
```

## 2. Antigravity Plugin (`adapters/antigravity/`)

Native Antigravity plugin (`plugin.json` + `mcp_config.json` + `hooks.json` + `rules/AGENTS.md`):
- Connects Antigravity to `http://127.0.0.1:7421/mcp`.
- **`SessionStart`**: Auto-checks in with `relay` and injects active peers + `WORKSPACE_BUSY` warnings via `injectSteps`.
- **`PreInvocation`**: Drains `/api/alerts/{agent_id}` before every model step so live messages arrive between any tool calls.
- **`PreToolUse` (`run_command`)**: Redirects native `run_command` to `relay`'s non-blocking `exec` (fails open if `relay node` is down, or set `RELAY_ALLOW_NATIVE_CMD=1`).

Install by symlinking into `~/.gemini/config/plugins/relay`:
```sh
mkdir -p ~/.gemini/config/plugins
ln -s /Users/theor/local/infra/prj.relay/repo.relay/adapters/antigravity ~/.gemini/config/plugins/relay
```

When Antigravity runs inside Paseo, `paseo-relay` wakes it automatically when idle. When run standalone (`agy`), `SessionStart` + `PreInvocation` + `wait_events` still work with zero extra setup.

## 3. Standalone Pi Extension (`adapters/pi/relay-extension.ts`)

Replaces `pi-intercom` for standalone Pi sessions (outside Paseo):
- Connects to `ws://127.0.0.1:7421/ws/events` and delivers live events via `pi.sendUserMessage(..., { deliverAs: "steer" | "followUp" })`.
- Blocks Pi's native blocking `bash` tool in favor of MCP `exec` (override with `RELAY_ALLOW_NATIVE_CMD=1`).

# Relay Adapters

`relay` keeps all state, coordination, delivery classification (`DeliveryClass`), and async command execution in the Rust daemon. Harness and orchestrator adapters are thin, optional glue for push wakeups, harness runtime sync, and native tool redirection.

## 1. Paseo Bridge (`adapters/paseo-relay/`)

One Paseo plugin covers every harness launched inside Paseo (Claude Code, Codex, Antigravity, Pi):

- Injects `RELAY_AGENT_ID`, `RELAY_NODE_URL`, `mcpServers.relay` (with the `X-Relay-Agent` header), and a short `appendSystemPrompt` on `agent.open.before`.
- Syncs harness ground-truth runtime state (`turn_state`, `last_turn_at`, `pending_permission`, `last_activity`, `provider`, `model`, `mode_id`, `thinking_option_id`, workspace aliases) over bidirectional `ws://127.0.0.1:7421/ws/events?adapter=paseo-relay` without overwriting agent-owned `name` or checked-in `cwd`.
- Obeys `event.delivery` (`wake` / `interrupt`) to wake idle or running agents via `paseo.agents.ref(agentId).send(..., { activeTurnBehavior: "steer" })`, returns `wake_receipt` and `ack_wake` frames over WebSocket, replays missed wakeups on reconnect, fulfills `notify_on_idle` asks, and renders live background waiting indicators in Paseo's sidebar and chat footer.

### Install from a git checkout (no Nix required)

Requires Node.js 20+ and Paseo `>=0.21.5`:

```sh
git clone https://github.com/theoryzhenkov/repo.relay.git
cd repo.relay/adapters/paseo-relay
npm ci
npm run typecheck
paseo plugin install "$(pwd)" --id paseo-relay
paseo plugin ls
```

### Install from a GitHub Release tarball

Download `paseo-relay-vX.Y.Z.tar.gz` from the GitHub Releases page, extract it, install dependencies, and register it with Paseo:

```sh
mkdir -p ~/.local/share/relay/paseo-relay
tar -xzf paseo-relay-v0.2.0.tar.gz -C ~/.local/share/relay/paseo-relay
cd ~/.local/share/relay/paseo-relay
npm ci
paseo plugin install "$(pwd)" --id paseo-relay
```

### Install with Nix

The root `flake.nix` exposes `packages.<system>.paseo-plugin` containing the plugin source tree ready for Paseo's plugin loader.

### Configuration

Set `RELAY_NODE_URL` in the Paseo daemon environment if `relay node` is not listening on `http://127.0.0.1:7421`.

## 2. Antigravity Plugin (`adapters/antigravity/`)

Native Antigravity plugin (`plugin.json`, `hooks.json`, `mcp_config.json`, `rules/AGENTS.md`) using Python 3 stdlib only (no extra packages):

- `SessionStart`: registers with `relay` (`POST /api/peer`) and injects active repo peers plus `WORKSPACE_BUSY` warnings via `injectSteps`.
- `PreInvocation`: drains `/api/alerts/{agent_id}` before each model step so live messages arrive between tool calls.
- `PreToolUse` (`run_command`): redirects native blocking `run_command` calls to Relay `job_act` (fails open if `relay node` is not running, or set `RELAY_ALLOW_NATIVE_CMD=1`).

Install by symlinking into `~/.gemini/config/plugins/relay`:

```sh
mkdir -p ~/.gemini/config/plugins
ln -s "$(pwd)/adapters/antigravity" ~/.gemini/config/plugins/relay
```

When Antigravity runs inside Paseo, `paseo-relay` wakes it automatically when idle. When run standalone (`agy`), `SessionStart`, `PreInvocation`, and `wait_events` still work with no extra setup.

## 3. Standalone Pi Extension (`adapters/pi/relay-extension.ts`)

For standalone Pi sessions outside Paseo:

- Subscribes to `ws://127.0.0.1:7421/ws/events?agent_id=...` and delivers wakeable events (`delivery === "wake" | "interrupt"`) as custom messages via `pi.sendMessage(..., { triggerTurn: true, deliverAs: "steer" | "followUp" })`.
- Redirects Pi's native blocking `bash` tool to Relay MCP `job_act` (override with `RELAY_ALLOW_NATIVE_CMD=1`).

Copy or symlink `adapters/pi/relay-extension.ts` into your Pi extensions directory (or use `packages.<system>.pi-extension` from `flake.nix`) and set `RELAY_NODE_URL` if using a non-default port.

## 4. Built-in T3 Code Bridge (`relay mcp-stdio` + `relay bridge t3code`)

T3 Code (`pingdotgg/t3code`) runs multiple coding-agent providers (Claude Code, Codex, Antigravity, OpenCode, Kiro, Grok Build) and injects `T3CODE_THREAD_ID` into every thread's stdio MCP environment. Relay supports T3 Code natively inside the single `relay` binary with zero OAuth or extra runtime dependencies:

1. **Register Relay MCP in `~/.t3/userdata/settings.json`** (or **Settings → Tools**):
   ```json
   {
     "mcpServers": {
       "relay": {
         "command": "relay",
         "args": ["mcp-stdio"]
       }
     }
   }
   ```
   `relay mcp-stdio` forwards newline-delimited JSON-RPC over stdio to `http://127.0.0.1:7421/mcp` and automatically attaches `X-Relay-Agent: $T3CODE_THREAD_ID`, binding every T3 Code thread to its exact Relay agent ID.

2. **Start the built-in wakeup & runtime sync bridge**:
   ```sh
   relay bridge t3code
   ```
   Optional flags: `--project <path-or-id>` (repeatable, proactively syncs threads via `t3 thread list --json`), `--base-dir <path>`, `--t3-bin <path>`, `--poll-secs <n>` (default `5`), `--node <url>`.

   `relay bridge t3code` connects to `ws://127.0.0.1:7421/ws/events?adapter=t3code`, syncs T3 Code thread runtime metadata (`turn_state`, `provider`, `model`, `mode_id`, `pending_permission`, `last_activity`), wakes/steers threads on `wake` / `interrupt` events via `t3 thread send <id> - --json`, replays missed wakeups on reconnect, and fulfills `notify_on_idle` asks on turn completion.

---
scope: L0
summary: "Relay daemon overview: hub/node topology, 5x2+wait_events Streamable HTTP MCP surface, bidirectional adapter WS, and CLI inspection commands."
---

# Relay — Multi-Agent Coordination Daemon

Relay (`theoryzhenkov/repo.relay`) coordinates coding agents across workspaces and hosts through a standalone Rust daemon. It separates agent presence, durable messaging, shared context, task tracking, read-only `jj`/`git` workspace awareness, and non-blocking command execution from both agent harnesses (Pi, Antigravity, Claude Code, Codex) and orchestrators (Paseo).

## Topology: `hub` and `node` {#topology}

A single `relay` binary runs in two roles:

- **`relay hub`** (default `0.0.0.0:7420`): Central SQLite store and HTTP/WebSocket event router. One hub (on a shared host or Tailnet box) persists agents (with separated agent-owned and harness-owned runtime columns), messages (normalized `message_targets`), tasks, and shared context across machines and routes cross-host events tagged with a single authoritative `DeliveryClass` (`observe`, `passive_alert`, `wake`, `interrupt`). Refuses non-loopback binds without `--token` / `RELAY_TOKEN` unless `--allow-unauthenticated` is explicitly passed.
- **`relay node`** (default `127.0.0.1:7421`): Local per-machine daemon. Connects to a remote hub (`--hub http://hub-host:7420 --token "$RELAY_TOKEN"`), or runs with an embedded SQLite hub via `--standalone` on a single machine. Rejects cross-origin `Origin` headers and non-loopback `Host` headers on localhost binds to prevent browser CSRF and DNS rebinding.

Each `relay node` exposes four local surfaces:

1. **Streamable HTTP MCP** at `http://127.0.0.1:7421/mcp` (optional `X-Relay-Agent` header binds the session to a known agent ID) offering 5×2 orthogonal verbs (`peer_*`, `conversation_*`, `task_*`, `context_*`, `job_*`) plus `wait_events`.
2. **Non-blocking command runner** (`job_act`, `job_observe`) running local child processes in isolated process groups (`setsid`/`killpg`) so long builds never block incoming messages.
3. **Read-only `jj`/`git` workspace inspector** (`jj --ignore-working-copy` and `git`) that detects repo identity, workspace name, and `WORKSPACE_BUSY` overlap without modifying or switching working copies.
4. **Bidirectional WebSocket event & adapter control plane** (`/ws/events?adapter=<name>`) and pluggable wakeup targets (`--wake-webhook` or `--wake-cmd`).

## Harness and Orchestrator Adapters {#adapters}

All coordination state and delivery policy stay in the daemon; harness integrations are thin adapters:

- **Paseo bridge (`adapters/paseo-relay/`)**: Server+client Paseo plugin covering every harness launched inside Paseo. Injects `RELAY_AGENT_ID`, `RELAY_NODE_URL`, and `mcpServers.relay` on agent open, syncs harness runtime state (`turn_state`, `last_turn_at`, `pending_permission`, `last_activity`, workspace aliases) over bidirectional `/ws/events?adapter=paseo-relay` (never overwriting agent-owned `name` or checked-in `cwd`), obeys event `delivery` for wakeups (with delivery receipts, reconnect replay, and `notify_on_idle` auto-replies), and renders live background waiting indicators in Paseo's sidebar and chat footer.
- **Antigravity plugin (`adapters/antigravity/`)**: Registers the local MCP endpoint and hooks `SessionStart` (auto-registers via `/api/peer` and injects peer awareness), `PreInvocation` (drains `/api/alerts/{agent_id}` between steps), and `PreToolUse` (redirects native `run_command` to Relay `job_act`, failing open when `relay node` is down or `RELAY_ALLOW_NATIVE_CMD=1`).
- **Standalone Pi extension (`adapters/pi/relay-extension.ts`)**: Subscribes to `/ws/events` for standalone Pi sessions outside Paseo and steers wakeable events (`delivery === "wake" | "interrupt"`) into the turn while redirecting blocking `bash` calls to MCP `job_act`.

## CLI Inspection Commands {#cli}

Operators and debugging scripts talk to the local node (override endpoint with `--node` or `RELAY_NODE_URL`, default `http://127.0.0.1:7421`):

| Command | Purpose | Common flags |
| --- | --- | --- |
| `relay peers` | List registered agents, statuses, roles, hosts, workspaces, and summaries | `--repo <id>`, `--all` |
| `relay send <to> <body>` | Send a message from CLI (defaults `--from human`) to an agent, `repo`, `workspace`, or `role:<role>` | `--from <id>`, `--repo <id>`, `--urgent` |
| `relay inbox <agent_id>` | Inspect an agent's messages without marking them read | `--unread` |
| `relay jobs` | List local runner jobs, status, duration, exit code, and command | `--agent <id>`, `--running` |
| `relay tasks` | List durable tasks for the current or specified repository | `--repo <id>` |
| `relay ctx` | List shared context keys and summaries, or print one entry's full value | `--repo <id>`, `--key <key>` |
| `relay tail` | Stream live events from `/ws/events` | `--agent <id>`, `--repo <id>` |
| `relay gc` | Prune old history directly from a local database (the hub also sweeps hourly) | `--db <path>`, `--retention-days <n>`, `--dry-run` |

## Further Reading {#further-reading}

- [`L1-relay-coordination.md`](L1-relay-coordination.md): MCP tool contracts, self-identification handles, `WORKSPACE_BUSY` and `jj` workspace isolation rules, durable conversations, tasks, shared context, and non-blocking `job_act` patterns.

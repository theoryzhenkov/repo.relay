# relay

Harness- and orchestrator-agnostic coordination daemon for coding agents.

`relay` separates agent communication, shared context, durable tasks, read-only `jj`/`git` workspace awareness, and non-blocking command execution from both your agent harnesses (Pi, Antigravity, Claude Code, Codex) and your orchestrator (Paseo).

## Architecture

Single binary, two roles:

- **`relay hub`**: Central SQLite store + HTTP/WebSocket event router (designed to run on one Tailnet host such as `cortana`).
- **`relay node`**: Local daemon per machine exposing:
  - **Streamable HTTP MCP** at `http://127.0.0.1:7421/mcp` (5×2 orthogonal verbs: `peer_*`, `conversation_*`, `task_*`, `context_*`, `job_*` + `wait_events`)
  - **Primary non-blocking command runner** (`job_act`, `job_observe`) with process-group cleanup and urgent-event interruption
  - **Read-only `jj`/`git` workspace awareness** (warns `WORKSPACE_BUSY` when peers share `(host, workspace_root)`, never mutates workspaces behind an agent's back)
  - **Bidirectional WebSocket event & adapter control plane** (`/ws/events`) + pluggable wakeup adapters (webhook / command)
  - **`--standalone` mode** (embeds the Hub in-process with local SQLite)

## Quick Start

### Standalone (single machine)

```sh
cargo run -- node --standalone --bind 127.0.0.1:7421
```

### Multi-host over Tailnet

On the hub host (e.g. `cortana`):

```sh
relay hub --bind 0.0.0.0:7420 --token "$RELAY_TOKEN"
```

On each dev host (e.g. `astra`, `cortana`):

```sh
relay node --bind 127.0.0.1:7421 --hub http://cortana:7420 --token "$RELAY_TOKEN"
```

### Register as an MCP Server

Point Pi, Claude Code, Codex, or Antigravity at the local Streamable HTTP endpoint:

```json
{
  "relay": {
    "type": "http",
    "url": "http://127.0.0.1:7421/mcp"
  }
}
```

### CLI Inspection

```sh
relay peers
relay send worker-1 "Rebased main, please pull" --urgent
relay inbox worker-1 --unread
relay jobs --running
relay tasks
relay ctx
relay tail
```

See [docs/architecture.md](docs/architecture.md) and [adapters/README.md](adapters/README.md) for the protocol and wakeup adapter contract.

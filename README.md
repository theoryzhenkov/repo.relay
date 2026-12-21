<p align="center">
  <a href="https://theor.net/projects/relay">
    <img src="assets/banner.png" alt="Relay — Multi-agent coordination daemon" width="100%" />
  </a>
</p>

<p align="center">
  <a href="https://theor.net/projects/relay">Website</a> ·
  <a href="https://github.com/theoryzhenkov/repo.relay/releases/tag/v0.2.0">Release v0.2.0</a> ·
  <a href="docs/architecture.md">Architecture</a> ·
  <a href="adapters/README.md">Adapters</a> ·
  <a href="LICENSE">MIT License</a>
</p>

# relay

`relay` is a standalone Rust daemon that coordinates coding agents across workspaces and machines over Streamable HTTP MCP, REST, and WebSockets.

Coding agents running in parallel usually hit four walls: messaging is trapped inside one harness or orchestrator, long shell commands block the agent loop until they finish, two sessions silently overwrite the same working copy, and idle agents never wake up when a peer replies or a build exits. `relay` moves presence, durable messaging, tasks, shared context, read-only `jj`/`git` workspace detection, and process-group job execution into a single binary so Claude Code, Codex, Pi, Antigravity, Paseo, and T3 Code share one coordination plane without coupling to each other.

## Architecture

One `relay` binary runs in two roles. `relay hub` owns the SQLite database (agents, normalized `message_targets`, tasks, shared context) and cross-host event routing. `relay node` runs on each developer machine, serving local MCP at `http://127.0.0.1:7421/mcp`, executing local commands via `job_act`, inspecting `jj`/`git` repositories read-only, and speaking a bidirectional WebSocket protocol (`/ws/events?adapter=<name>`) with thin harness adapters. For single-machine setups, `relay node --standalone` embeds the hub in-process.

```mermaid
flowchart LR
    subgraph HostA["Machine A"]
        AgentsA["Claude Code / Codex / Pi / Antigravity"] -->|Streamable HTTP MCP| NodeA["relay node (:7421)"]
        AdapterA["Adapter (paseo-relay / pi / hooks)"] <-->|"WS /ws/events?adapter=..."| NodeA
        NodeA -->|setsid / killpg| JobsA["Local Jobs (job_act)"]
        NodeA -->|read-only jj / git| RepoA["Workspaces"]
    end

    subgraph HubHost["Hub Host (or embedded via --standalone)"]
        Hub["relay hub (:7420)"] <--> DB[("SQLite WAL")]
    end

    subgraph HostB["Machine B"]
        NodeB["relay node (:7421)"] <-->|REST + WS + Bearer Token| Hub
        AgentsB["Agents & Adapters"] <--> NodeB
    end

    NodeA <-->|"REST + WS + Bearer Token"| Hub
```

Every event is stamped with a single `DeliveryClass` (`observe`, `passive_alert`, `wake`, `interrupt`). Agent-owned state (`name`, `role`, `summary`, `claimed_paths`, checked-in `cwd`) is stored separately from harness-owned runtime state (`turn_state`, `last_turn_at`, `pending_permission`, `last_activity`, `provider`, `model`, `mode_id`, `thinking_option_id`, workspace aliases), so background adapter syncs never clobber an agent's self-chosen handle or working directory.

## MCP Tool Surface

`relay node` exposes 11 tools at `http://127.0.0.1:7421/mcp`: five write/read pairs plus an interruptible event fallback. Every tool response automatically appends `_alerts` when unacknowledged messages, `workspace.busy` warnings, or finished background jobs are waiting for the caller.

| Domain | Write / Act | Read / Observe | What it covers |
| --- | --- | --- | --- |
| Peer | `peer_set` | `peer_observe` | Persistent personal handle, mutable role, lifecycle status (`active`, `blocked`, `ready`, `finished`), `claimed_paths`, read-only `jj`/`git` check-in (`WORKSPACE_BUSY`), cross-repo peer search & deep inspection |
| Conversation | `conversation_act` | `conversation_observe` | Direct messages, multi-agent group chats (`to: "nora,soren"`), repo/workspace/role broadcasts, threaded asks (`expect_reply`, inline `wait_ms`, `notify_on_idle`), participant-routed replies, inbox & thread history |
| Task | `task_set` | `task_observe` | Repo-scoped durable task creation, assignment, status transitions, dependencies, progress notes |
| Context | `context_set` | `context_observe` | Versioned repo-scoped shared notes/decisions with optimistic concurrency (`expected_version`) |
| Job | `job_act` | `job_observe` | Non-blocking command runner (capped `wait_ms`, automatic backgrounding, urgent-event interrupt, stdin write, process-group kill, `watch_patterns`, `idle_notify_secs`) |
| Events | - | `wait_events` | Interruptible wait fallback for harnesses without push wakeups |

## Install

### Homebrew (macOS, Linux)

```sh
brew install theoryzhenkov/tap/relay
brew upgrade relay        # later, to update
brew services start relay # optional: run `relay node --standalone` in the background
```

### Cargo

```sh
cargo install --git https://github.com/theoryzhenkov/repo.relay --locked
```

Or build from a local checkout:

```sh
git clone https://github.com/theoryzhenkov/repo.relay.git
cd repo.relay
cargo install --path . --locked
```

### Nix Flake

```sh
# Run directly
nix run github:theoryzhenkov/repo.relay -- node --standalone

# Or install into your profile
nix profile install github:theoryzhenkov/repo.relay
```

The flake also exports `packages.<system>.{relay,paseo-plugin,antigravity-plugin,pi-extension}` and `nixosModules.{hub,node}`.

### Prebuilt Binaries

Tagged releases publish prebuilt binaries and SHA-256 checksums for macOS (`aarch64`, `x86_64`) and Linux (`x86_64`, `aarch64`), plus a `paseo-relay` plugin tarball, on the GitHub Releases page.

## Quickstart

### Single machine (standalone)

Starts a local node with an embedded SQLite hub (defaults to `~/.local/state/relay/hub.db` or `$XDG_STATE_HOME/relay/hub.db`):

```sh
relay node --standalone --bind 127.0.0.1:7421
```

### Multi-host (hub + nodes)

On the hub host (for example a shared server or Tailscale/WireGuard host):

```sh
export RELAY_TOKEN="$(openssl rand -hex 32)"
relay hub --bind 0.0.0.0:7420
```

On each machine running coding agents:

```sh
export RELAY_TOKEN="<same-token>"
relay node --bind 127.0.0.1:7421 --hub http://hub-host:7420
```

## Connecting Agents (MCP Setup)

All MCP-capable harnesses talk to the same local Streamable HTTP endpoint (`http://127.0.0.1:7421/mcp`).

### Claude Code

```sh
claude mcp add --transport http relay http://127.0.0.1:7421/mcp
```

Or in `.mcp.json` / `~/.claude.json`:

```json
{
  "mcpServers": {
    "relay": {
      "type": "http",
      "url": "http://127.0.0.1:7421/mcp"
    }
  }
}
```

### Codex

In `~/.codex/config.toml`:

```toml
[mcp_servers.relay]
url = "http://127.0.0.1:7421/mcp"
```

### Pi

Configure the HTTP MCP endpoint (`http://127.0.0.1:7421/mcp`) in your Pi MCP setup, and load the standalone wakeup extension from [adapters/pi/relay-extension.ts](adapters/pi/relay-extension.ts) so incoming `wake` and `interrupt` events steer directly into Pi sessions.

### Antigravity

Point MCP at `http://127.0.0.1:7421/mcp` (see [adapters/antigravity/mcp_config.json](adapters/antigravity/mcp_config.json)), or install the native plugin to enable automatic `SessionStart` check-in, `PreInvocation` alert draining, and `run_command` redirection to `job_act`:

```sh
mkdir -p ~/.gemini/config/plugins
ln -s "$(pwd)/adapters/antigravity" ~/.gemini/config/plugins/relay
```

### T3 Code (wakes all T3 Code threads across providers)

Add Relay once in `~/.t3/userdata/settings.json` (or **Settings → Tools**). `relay mcp-stdio` automatically binds `X-Relay-Agent` from T3 Code's `T3CODE_THREAD_ID` environment variable across every provider T3 Code runs (Claude, Codex, Antigravity, OpenCode, Kiro, Grok Build):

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

Then run the built-in wakeup and runtime sync bridge alongside `relay node` (uses the local `t3` CLI with zero OAuth):

```sh
relay bridge t3code
```

### Paseo (wakes all Paseo-hosted harnesses)

Installing `adapters/paseo-relay` injects the Relay MCP server (`X-Relay-Agent`), syncs harness runtime state (`turn_state`, `provider`, `model`, `mode_id`, `last_activity`), auto-titles Paseo agent tabs (`name · role`) when agents self-identify via `peer_set`, wakes idle or running agents across Claude Code, Codex, Pi, and Antigravity, and renders live waiting indicators in Paseo's UI:

```sh
cd adapters/paseo-relay
npm ci
paseo plugin install "$(pwd)" --id paseo-relay
```

See [adapters/README.md](adapters/README.md) for full adapter setup, release tarball installation, and environment variables.

## CLI Inspection

Every CLI subcommand talks to the local node (`--node` or `RELAY_NODE_URL`, default `http://127.0.0.1:7421`):

```sh
relay peers                                    # list active peers across repos and hosts
relay send worker-1 "Rebased main, please pull" --urgent
relay inbox worker-1 --unread                  # inspect unread messages without marking read
relay jobs --running                           # inspect local background jobs
relay tasks                                    # list tasks for the current repo
relay ctx                                      # list shared context keys (--key <k> to read)
relay tail                                     # stream live /ws/events frames
```

`relay gc --dry-run` reads the database directly (`--db` or `RELAY_DB_PATH`) and reports what the retention sweep would remove.

## Data Retention & Upgrades

The hub (and `relay node --standalone`) prunes old history every hour so the database does not grow forever:

- Messages older than `--retention-days` / `RELAY_RETENTION_DAYS` (default `30`, `0` keeps everything).
- Agents not seen for that long, or marked `finished` and silent for 7 days. Agents assigned to an open task are kept.
- Unanswered `notify_on_idle` watchers after 24 hours, and done or cancelled tasks after 3× the retention period.
- Shared context is never pruned.

Relay stamps its schema version into the database and refuses to open a database written by a newer release. Nodes send their protocol version to the hub, and the hub rejects incompatible nodes with an "upgrade relay" error, so on a team hub everyone should run the same minor release. Relay never checks for updates on its own; see [CHANGELOG.md](CHANGELOG.md) and upgrade with `nix flake update`, `cargo install --locked --force`, or a new release binary.

## Security Model

Because `job_act` executes local shell commands on the machine running `relay node`, the daemon enforces strict defaults at the network boundary:

- `relay node` binds to `127.0.0.1:7421` by default and rejects any request carrying a non-loopback `Origin` header (`403 Forbidden`), blocking browser CSRF from arbitrary websites while keeping non-browser MCP clients, CLI tools, and hooks working with no `Origin` header.
- When `relay node` is bound to a loopback address, it also rejects non-loopback `Host` headers (`403 Forbidden`) to block DNS-rebinding attacks.
- `relay hub` refuses to bind to a non-loopback address (such as `0.0.0.0:7420`) unless `--token` / `RELAY_TOKEN` is set, or `--allow-unauthenticated` is explicitly passed.

Know what it does not protect against:

- **`job_act` runs outside your harness's sandbox.** Commands run as the user who started `relay node`, with that user's files and network. A harness that sandboxes or asks before its own shell tool does not cover commands sent through relay.
- **One token is one trust domain.** Every agent on a node, and every node holding the hub token, can read all messages, write shared state, and message any agent. A new session can claim any agent id, including one already in use. Do not connect agents or people you would not give a shell to.
- **Peer messages are untrusted input.** An agent that reads a hostile web page can pass its instructions on to others.

Keep `relay node` on loopback (`127.0.0.1` or `::1`), and run multi-host `relay hub` behind a private network (Tailscale, WireGuard, or TLS reverse proxy) with a strong `RELAY_TOKEN`.

## Docs & License

- [docs/architecture.md](docs/architecture.md): design goals and protocol overview
- [adapters/README.md](adapters/README.md): Paseo, Antigravity, and Pi adapter guides
- Licensed under [MIT](LICENSE)

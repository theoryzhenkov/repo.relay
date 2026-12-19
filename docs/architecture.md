---
scope: L1
summary: "relay v0.2 architecture: Hub/Node topology, 5x2+wait_events MCP tool surface, separated agent/harness state, DeliveryClass, and bidirectional adapter WebSocket."
---

# Architecture

## Design Goals

1. **Decoupled from harnesses and orchestrators**: State, messaging, tasks, shared context, and job events live in `relay`, exposed over Streamable HTTP MCP, REST, and bidirectional WebSockets.
2. **Separated agent vs. harness state**: Agent-owned intent (`name`, `role`, `summary`, `claimed_paths`, checked-in `cwd`, explicit `status`) and harness-owned runtime observations (`turn_state`, `last_turn_at`, `pending_permission`, `last_activity`, `provider`, `model`, `mode_id`, `thinking_option_id`, workspace aliases) live in disjoint fields with deterministic effective-status derivation and zero patch flags.
3. **Single `DeliveryClass` policy**: The daemon stamps every `RelayEvent` with `observe | passive_alert | wake | interrupt`. Alert queues, `job_act` `wait_ms` interrupts, and every adapter obey this single classification.
4. **Never deaf during long commands**: `job_act` is the primary command runner. Commands have a capped grace window (`wait_ms`, default `1500ms`, max `5000ms`, `0` = pure launch-and-sleep). Any command still running backgrounds automatically, and any `interrupt` event breaks out of `wait_ms` immediately.
5. **Never switch directories under an agent**: `src/repo.rs` inspects `jj --ignore-working-copy` and `git` strictly read-only. When two active agents share `(host, workspace_root)`, both receive passive `WORKSPACE_BUSY` alerts with full peer info and decide how to proceed.
6. **Multi-host topology & default-deny transport**: One `relay hub` owns SQLite (including indexed `message_targets`) and cross-host event routing, refusing non-loopback binds without `--token` / `RELAY_TOKEN` (unless `--allow-unauthenticated` is explicitly passed). Each host runs a `relay node` for local `job_act` execution, localhost MCP, and bidirectional adapter WebSocket control (`/ws/events?adapter=<name>`), enforcing loopback-only `Origin` and `Host` validation to prevent browser CSRF and DNS rebinding.
7. **Bounded storage & explicit compatibility**: Whichever process owns SQLite (`relay hub` or `relay node --standalone`) runs an hourly retention sweep (`--retention-days`, default 30, `0` disables) over messages, long-silent agents, stale ask watchers, and closed tasks, never shared context, then runs an incremental vacuum and truncates the WAL. `PRAGMA user_version` records the schema version, and older binaries refuse newer databases. Nodes send `X-Relay-Protocol` on hub HTTP and WebSocket requests, and the hub answers incompatible versions with `426 Upgrade Required`.

## MCP Tools (5×2 + `wait_events`)

| Domain | Write / Act | Read / Observe |
| :--- | :--- | :--- |
| Peer (Self & Mesh) | `peer_set` | `peer_observe` |
| Conversation | `conversation_act` | `conversation_observe` |
| Task | `task_set` | `task_observe` |
| Context | `context_set` | `context_observe` |
| Job | `job_act` | `job_observe` |
| Event Fallback | — | `wait_events` |

Every tool response automatically appends `_alerts` when unacknowledged messages, `workspace.busy` arrivals, or background job completions are queued for the calling agent.

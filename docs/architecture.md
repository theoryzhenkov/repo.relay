---
scope: L1
summary: "relay v1 architecture: Hub/Node topology, MCP tool surface, non-blocking exec, and workspace-busy signaling."
---

# Architecture

## Design Goals

1. **Decoupled from harnesses and orchestrators**: State, messaging, tasks, shared context, and job events live in `relay`, exposed over Streamable HTTP MCP, REST, and WebSockets.
2. **Never deaf during long commands**: `exec` is the primary command tool. Commands have an optional capped grace window (`wait_ms`, default `1500ms`, max `5000ms`, `0` = pure launch-and-sleep). Any command still running backgrounds automatically, and any urgent incoming message interrupts the grace window immediately.
3. **Never switch directories under an agent**: `src/repo.rs` inspects `jj --ignore-working-copy` and `git` strictly read-only. When two active agents share `(host, workspace_root)`, both receive `WORKSPACE_BUSY` warnings with full peer info and decide how to proceed per `agents.files`.
4. **Multi-host over Tailnet**: One `relay hub` owns SQLite and cross-host event routing; each host runs a `relay node` for local `exec` execution, localhost MCP, and local wakeup adapters.

## MCP Tools

| Category | Tools |
| :--- | :--- |
| Presence & Discovery | `checkin`, `peers_list`, `peer_inspect`, `status_set` |
| Messaging | `msg_send`, `msg_ask`, `msg_reply`, `msg_list` |
| Durable Tasks | `task_create`, `task_update`, `task_list` |
| Shared Context | `ctx_set`, `ctx_get`, `ctx_list` |
| Non-Blocking Exec | `exec`, `job_logs`, `job_input`, `job_kill` |
| Event Fallback | `wait_events` |

Every tool response automatically appends `_alerts` when unacknowledged messages, `workspace.busy` arrivals, or background job completions are queued for the calling agent.

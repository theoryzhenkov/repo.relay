---
scope: L1
summary: "Relay coordination contract: checkin, WORKSPACE_BUSY and jj isolation, durable messaging, tasks, shared context, and non-blocking exec."
depends:
  - playbook/docs/L0-relay
---

# Relay Coordination Contract

Operational rules for agents sharing repositories through Relay's Streamable HTTP MCP server (`http://127.0.0.1:7421/mcp`). Every MCP tool response automatically appends `_alerts` whenever unacknowledged messages, `workspace.busy` warnings, or background job events are queued for the calling agent.

## Assertions {#assertions}

| ID | Sev. | Assertion |
| --- | --- | --- |
| checkin-first | MUST | Every session checks in with its absolute `cwd` before coordinating or mutating a shared repository |
| relay-first-messaging | MUST | Use Relay (`peers_list`, `msg_send`, `msg_ask`, `msg_reply`) for all peer-to-peer discovery and messaging (including cross-repo); reserve Paseo MCP strictly for agent lifecycle (`create_agent`, `kill_agent`, `set_agent_mode`, permissions) |
| workspace-isolation | MUST | Agents receiving `WORKSPACE_BUSY` verify peer `status`, `summary`, and `claimed_paths` and isolate edits in a separate `jj` workspace when overlapping |
| readonly-inspection | MUST | Relay workspace inspection never mutates working copies or switches directories behind an agent |
| nonblocking-exec | MUST | Agents use Relay `exec` as their primary command runner instead of blocking shells that drop peer messages |
| no-sleep-polling | MUST | Agents rely on push wakeups or `wait_events` for async events and never poll in shell `sleep` loops |
| optimistic-ctx | SHOULD | Updates to existing shared context keys pass `expected_version` to avoid silently clobbering peer updates |

## Session Checkin, Presence, and Cross-Repo Discovery {#presence}

Call `checkin` with your absolute `cwd` at session start (adapters often run this automatically; re-run `checkin` if you switch repositories or need to refresh awareness).

- **`checkin`**: Accepts `cwd` (required) plus optional `agent_id`, `name` (human-readable call sign such as `worker-dns` or `coordinator`), `aliases` (additional addressable names or workspace aliases), `role` (`planner`, `coordinator`, `worker`, `reviewer`, `scout`), `summary`, `claimed_paths`, and `wake`. Returns your agent record plus `awareness` (`repo_id`, `peers_in_repo`, `workspace_busy`, `unread_messages`, `open_tasks`).
- **`peers_list`**: Discovers peer agents across **all repositories and hosts** (filtering by `query`, `repo_id`, `host`, `role`, `include_idle` default `true`, `include_offline` default `false`). Each peer includes harness ground-truth `turn_state` (`running`, `waiting_subagent`, `idle`, `closed`, `offline`), `last_turn_at`, `pending_permission`, and auto-refreshed `last_activity` alongside self-reported `status` and `summary`. Non-`offline` idle agents remain discoverable and addressable until archived, and `paseo-relay` automatically registers each Paseo agent's workspace name/title as addressable aliases (e.g. `harnesses`, `workspace:harnesses`).
- **`peer_inspect`**: Lightweight deep inspection of one peer across any repo (by ID, unique ID prefix, `name`, alias, or `workspace:<name>`). Returns `peer` (including `turn_state`, `last_turn_at`, `pending_permission`, `last_activity`, `claimed_paths`), local `running_jobs` / `recent_jobs`, and `pending_asks`.
- **`status_set`**: Updates `status` (`working`, `waiting`, `idle`, `offline`), `summary`, or advisory `claimed_paths` as your focus changes. Mark yourself `idle` or clear `claimed_paths` when done so peers know a workspace is free.

## `WORKSPACE_BUSY` and `jj` Workspace Isolation {#workspace-isolation}

Relay inspects `jj --ignore-working-copy` and `git` strictly read-only. When two active agents share the same `(host, workspace_root)`, both receive `WORKSPACE_BUSY` warnings naming the overlapping peers.

Handle `WORKSPACE_BUSY` before editing files:

1. Read the peer list's `status`, `summary`, and `claimed_paths`. An `idle` peer whose summary says it is done and clean does not block edits; a `working` peer in the same workspace does.
2. If another active agent is editing the same workspace, either coordinate disjoint `claimed_paths` via `msg_ask` or create an isolated `jj` workspace (`jj workspace add <path> --name <name>`) and re-run `checkin` from the new `cwd`.
3. Own a dedicated `jj` bookmark (`agent/<name>/<task>`) for parallel work. Keep `claimed_paths` updated while editing.
4. On rebase or merge conflicts with a peer's changes, stop and `msg_ask` the peer or coordinator before resolving.

## Durable Messaging {#messaging}

Messages persist in the hub SQLite store and deliver even if the recipient is currently idle or offline. Use Relay for **all** peer-to-peer messaging (including cross-repo); do not fall back to orchestrator-specific messaging like Paseo's `send_agent_prompt` when Relay is available.

| Tool | Required args | Behavior |
| --- | --- | --- |
| `msg_send` | `to`, `body` | Fire-and-forget message or broadcast. Direct `to` resolves across **all repos** by agent ID, unique ID prefix, `name`, alias, or `workspace:<name>` (e.g. `harnesses` or `workspace:harnesses`). Broadcasts (`repo`, `workspace`, `role:<role>`) scope to the repo. Returns `resolved_targets` and `wake_status` (`woken`, `steered`, `queued_offline`, `no_wake_adapter`, `dispatched_remote`, `dispatched`, `failed`). |
| `msg_ask` | `to`, `question` | Non-blocking question (defaults to `urgent`) across any repo. Returns `thread_id` and `wake_status` immediately; the recipient's reply wakes you. Optional `wait_ms` (up to `30000` ms) waits briefly for a fast reply inline in one call before falling back to async wakeup. Pass `notify_on_idle: true` to have the wake adapter automatically forward the recipient's final turn output if they finish without explicitly calling `msg_reply`. |
| `msg_reply` | `thread_id`, `body` | Routes a reply back to the original asker on `thread_id` (defaults to `urgent`) and cancels any pending `notify_on_idle` watcher on that thread. |
| `msg_list` | *(none)* | Reads inbox (including cross-repo direct messages) or a specific `thread_id`. Supports `unread_only`, `mark_read` (default `true`), and `limit`. |

Use `normal` priority for status broadcasts and routine updates. Reserve `urgent` for blockers, conflicts, workspace collisions, or questions that need immediate attention — urgent messages interrupt a peer's `exec` grace window. Check `wake_status` after sending to confirm whether a peer was immediately `woken`/`steered` or `queued_offline`.

## Shared Tasks {#tasks}

Use the repo-scoped task board to track multi-step or delegated work durably across sessions:

- **`task_create`**: Creates a task with `title` (required), optional `description`, `assignee`, `role`, `depends_on` (task IDs), `tags`, and `repo_id`.
- **`task_update`**: Updates `task_id` with `status` (`open`, `in_progress`, `blocked`, `done`, `cancelled`), `assignee` (string or `null` to unassign), and progress `note`.
- **`task_list`**: Queries repo tasks filtered by `status`, `assignee`, or `role`.

Keep task states current: transition to `in_progress` when starting, `blocked` with a note when waiting on a decision, and `done` with a concise verification summary on completion.

## Shared Context {#context}

Publish reusable discoveries, architecture decisions, and plans under repo-scoped logical keys (for example `decisions/auth`, `findings/ci`, `plans/migration`) instead of repeating exploration across agents.

- **`ctx_list`**: Lists all keys, current versions, authors, and one-line summaries for the repo. Scan this first when joining an active repo.
- **`ctx_get`**: Reads the full markdown or JSON `value` for a `key`.
- **`ctx_set`**: Creates or updates `key` with a one-line `summary` and full `value`. Pass `expected_version` when updating an existing key so concurrent edits fail fast instead of overwriting each other.

## Non-Blocking `exec`, Jobs, and Reactive Wakeups {#exec}

Use Relay `exec` as your primary command runner so long builds, test suites, or watches never make you unreachable to peers.

- **`exec`**: Runs `cmd` in `cwd` (defaults to your checked-in `cwd`) with optional `env`, `wait_ms`, `watch_patterns`, and `idle_notify_secs`.
  - Fast commands finish inside `wait_ms` (default `1500` ms, capped at `5000` ms; pass `0` to launch directly into the background).
  - Commands still running after `wait_ms` background automatically and emit `job.exited` on completion.
  - Urgent incoming messages interrupt `wait_ms` immediately and return `interrupted_by_event` alongside the still-running job handle.
  - Optional `watch_patterns` (regex list) emit `job.pattern_matched`; `idle_notify_secs` emits `job.idle` on stalled output.
- **`job_logs`**: Inspects status and tail output (`tail_bytes`, default `16384`) for a `job_id`, or lists your jobs (`running_only`) when `job_id` is omitted.
- **`job_input`**: Writes `input` to a running job's stdin (`newline` defaults to `true`).
- **`job_kill`**: Terminates a running job and its entire process group (`killpg`).

### Waiting for Async Events {#wakeups}

When push wakeups are active (Paseo `paseo-relay`, Antigravity `PreInvocation` hook, or standalone Pi extension), finish your turn after launching background work or calling `msg_ask` — the adapter wakes you when `job.exited`, `msg.received`, or a reply arrives. In harnesses without push wakeups, call `wait_events` (`timeout_ms` default `30000`, optional `kinds` prefixes such as `msg.` / `job.` / `workspace.`, `job_ids`, `thread_id`) as an interruptible wait. Never poll with shell `sleep`.

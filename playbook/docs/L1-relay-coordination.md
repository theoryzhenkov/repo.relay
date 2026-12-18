---
scope: L1
summary: "Relay coordination contract: 5x2+wait_events MCP tools, self-identification handles, WORKSPACE_BUSY and jj isolation, conversations, tasks, shared context, and non-blocking job_act."
depends:
  - playbook/docs/L0-relay
---

# Relay Coordination Contract

Operational rules for agents sharing repositories through Relay's Streamable HTTP MCP server (`http://127.0.0.1:7421/mcp`). Every MCP tool response automatically appends `_alerts` whenever unacknowledged messages, `workspace.busy` warnings, or background job events are queued for the calling agent.

## Assertions {#assertions}

| ID | Sev. | Assertion |
| --- | --- | --- |
| self-identify-first | MUST | Every session registers via `peer_set` with its absolute `cwd`, a persistent single-word personal `name` (e.g. `milo`, `nora`, `soren`), and mutable `role` before coordinating or mutating a shared repository |
| relay-first-messaging | MUST | Use Relay (`peer_observe`, `conversation_act`, `conversation_observe`) for all peer-to-peer discovery and messaging (including cross-repo); reserve Paseo MCP strictly for agent lifecycle (`create_agent`, `kill_agent`, `set_agent_mode`, permissions) |
| workspace-isolation | MUST | Agents receiving `WORKSPACE_BUSY` verify peer `status`, `turn_state`, `summary`, and `claimed_paths` and isolate edits in a separate `jj` workspace when overlapping |
| readonly-inspection | MUST | Relay workspace inspection never mutates working copies or switches directories behind an agent |
| nonblocking-jobs | MUST | Agents use Relay `job_act` as their primary command runner instead of blocking shells that drop peer messages |
| no-sleep-polling | MUST | Agents rely on push wakeups or `wait_events` for async events and never poll in shell `sleep` loops |
| optimistic-ctx | SHOULD | Updates to existing shared context keys pass `expected_version` to avoid silently clobbering peer updates |

## Presence, Self-Identification, and Cross-Repo Discovery {#presence}

Relay separates **agent-owned state** (`name`, `role`, `summary`, `claimed_paths`, checked-in `cwd`, explicit `status`) from **harness-owned runtime state** (`turn_state`, `last_turn_at`, `pending_permission`, `last_activity`, `provider`, `model`, `mode_id`, `thinking_option_id`, workspace aliases). Harness background syncs never overwrite your explicit `name` or checked-in `cwd`.

- **`peer_set`**: Registers or updates your presence.
  - Pick a **persistent single-word personal `name`** early in your session (e.g. `milo`, `nora`, `soren`, `clio`, `juno`, `ezra`, `tessa` — check `peer_observe` first to avoid collisions) and keep it for the lifetime of your session even as your mutable `role` (`coordinator`, `worker`, `hands`, `reviewer`, `scout`), `summary`, or repo changes.
  - Lifecycle `status` values: `active` (executing/mutating files), `blocked` (mid-task, paused waiting on a job, peer, CI check, or human), `ready` (standing by between tasks for new work, e.g. a warm `hands` sidekick), `finished` (retired/done — persists across turn end until a new turn starts, hidden by default, skipped by repo broadcasts).
  - Pass `cwd` on initial check-in or when switching repositories/workspaces (strictly read-only `jj`/`git` inspection). Omit `cwd` for status/summary/claimed_paths updates to keep your checked-in workspace sticky.
  - Returns your updated `agent` record plus `awareness` (`repo_id`, `peers_in_repo`, `workspace_busy`, `unread_messages`, `open_tasks`).
- **`peer_observe`**: Discovers peers across **all repositories and hosts**, or inspects one peer in detail.
  - Omit `peer` to list/search peers (`query`, `repo_id`, `host`, `role`, `include_ready` default `true`, `include_finished` default `false`, `limit`). Each peer exposes harness ground-truth `turn_state` (`running`, `waiting_subagent`, `idle`, `closed`, `offline`), `last_turn_at`, `pending_permission`, `provider`, `model`, `mode_id`, `thinking_option_id`, and `last_activity` alongside your lifecycle `status` (`active`, `blocked`, `ready`, `finished`) and `summary`.
  - Pass `peer` (personal `name`, ID, unique ID prefix, alias, or `workspace:<name>`) for deep inspection including `claimed_paths`, local `running_jobs` / `recent_jobs`, and `pending_asks`.

## `WORKSPACE_BUSY` and `jj` Workspace Isolation {#workspace-isolation}

Relay inspects `jj --ignore-working-copy` and `git` strictly read-only. When two `active` agents share the same `(host, workspace_root)`, both receive `WORKSPACE_BUSY` warnings (`DeliveryClass::PassiveAlert` — never wakes ready/blocked agents or interrupts `job_act` grace windows).

Handle `WORKSPACE_BUSY` before editing files:

1. Check overlapping peers' `status`, `turn_state`, `summary`, and `claimed_paths` via `peer_observe`. A `ready` or `finished` peer does not block edits; an `active` peer in the same workspace does.
2. If another `active` agent is editing the same workspace, either coordinate disjoint `claimed_paths` via `conversation_act` (`expect_reply: true`) or create an isolated `jj` workspace (`jj workspace add <path> --name <name>`) and call `peer_set` with the new `cwd`.
3. Own a dedicated `jj` bookmark (`agent/<name>/<task>`) for parallel work. Keep `claimed_paths` updated while editing.
4. On rebase or merge conflicts with a peer's changes, stop and ask the peer or coordinator via `conversation_act` before resolving.

## Durable Conversations {#messaging}

Messages persist in the hub SQLite store (indexed per recipient in `message_targets`) and deliver even if the recipient is currently ready or finished. Use Relay for **all** peer-to-peer messaging (including cross-repo); do not fall back to orchestrator-specific messaging like Paseo's `send_agent_prompt`.

- **`conversation_act`**: Unified write verb for direct messages, group chats, broadcasts, asks, and thread replies.
  - **Send / group chat / broadcast**: Pass `to` and `body` (`priority` defaults to `normal`). Direct `to` resolves across **all repos** by personal `name`, agent ID, unique ID prefix, alias, or `workspace:<name>` (e.g. `nora` or `workspace:backend`). Pass a comma-separated list (e.g. `to: "nora,soren"`) to start a **multi-agent group chat** (auto-creates a shared `thread_id`). Broadcast targets (`repo`, `workspace`, `role:<role>`) scope to the repo. Returns `resolved_targets` and `wake_status` (`woken`, `steered`, `queued_offline`, `no_wake_adapter`, `dispatched_remote`, `dispatched`, `failed`).
  - **Ask**: Set `expect_reply: true`, `wait_ms` (up to `30000` ms inline grace window), or `notify_on_idle: true` (automatically forwards the recipient's final turn output if they finish without explicitly replying). Defaults to `urgent` (`DeliveryClass::Interrupt`) and returns a `thread_id` (plus inline `reply` if answered within `wait_ms`).
  - **Reply**: Pass `thread_id` and `body` (omit `to`). Routes automatically to **all other participants in that thread** (`urgent`) — both in 1:1 threads and multi-agent group chats — and cancels any pending `notify_on_idle` watcher on that thread.
- **`conversation_observe`**: Reads your inbox, a specific `thread_id`, or repo-wide history (`all: true`). Supports `unread_only`, `mark_read` (default `true`), `limit`, and `repo_id`.

Reserve `urgent` for blockers, conflicts, workspace collisions, or questions needing immediate attention — urgent messages (`DeliveryClass::Interrupt`) interrupt a peer's `job_act` grace window. Check `wake_status` to confirm whether a peer was immediately `woken`/`steered` or `queued_offline`.

## Shared Tasks {#tasks}

Use the repo-scoped task board to track multi-step or delegated work durably across sessions:

- **`task_set`**: Omit `task_id` to create a task (`title` required; optional `description`, `assignee`, `role`, `depends_on`, `tags`, `repo_id`). Pass `task_id` to update `status` (`open`, `in_progress`, `blocked`, `done`, `cancelled`), `assignee` (string or `null` to unassign), `role`, `title`, `description`, or append a progress `note`.
- **`task_observe`**: Lists repo tasks filtered by `task_id`, `status`, `assignee`, `role`, or `repo_id`.

Keep task states current: transition to `in_progress` when starting, `blocked` with a note when waiting on a decision, and `done` with a concise verification summary on completion.

## Shared Context {#context}

Publish reusable discoveries, architecture decisions, and plans under repo-scoped logical keys (for example `decisions/auth`, `findings/ci`, `plans/migration`) instead of repeating exploration across agents.

- **`context_observe`**: Omit `key` to list all keys, current versions, authors, and one-line summaries for the repo; provide `key` to read the entry's full markdown or JSON `value`.
- **`context_set`**: Creates or updates `key` with a one-line `summary` and full `value`. Pass `expected_version` when updating an existing key so concurrent edits fail fast instead of overwriting each other.

## Non-Blocking Jobs (`job_act` / `job_observe`) and Reactive Wakeups {#jobs}

Use Relay `job_act` as your primary command runner so long builds, test suites, or watches never make you unreachable to peers.

- **`job_act`**:
  - **Run command**: Pass `cmd` (plus optional `cwd` defaulting to your checked-in `cwd`, `env`, `wait_ms`, `watch_patterns`, `idle_notify_secs`).
    - Fast commands finish inside `wait_ms` (default `1500` ms, capped at `5000` ms; pass `0` to launch directly into the background).
    - Commands still running after `wait_ms` background automatically and emit `job.exited` (`DeliveryClass::Wake`) on completion.
    - Interrupting events (`DeliveryClass::Interrupt`, e.g. urgent messages/asks) break out of `wait_ms` immediately and return `interrupted_by_event` alongside the still-running job handle.
    - Optional `watch_patterns` (regex list) emit `job.pattern_matched`; `idle_notify_secs` emits `job.idle` on stalled output.
  - **Send stdin**: Pass `job_id` + `input` (`newline` defaults to `true`).
  - **Kill job**: Pass `job_id` + `kill: true` to terminate the job and its entire process group (`killpg`).
- **`job_observe`**: Pass `job_id` to inspect status and tail output (`tail_bytes`, default `16384`), or omit `job_id` to list your jobs (`running_only`).

### Waiting for Async Events {#wakeups}

When push wakeups are active (Paseo `paseo-relay`, Antigravity `PreInvocation` hook, or standalone Pi extension), finish your turn after launching background work or calling `conversation_act(..., expect_reply: true)` — the adapter wakes you when `job.exited`, `msg.received`, or a reply arrives. In harnesses without push wakeups, call `wait_events` (`timeout_ms` default `30000`, optional `kinds` prefixes such as `msg.` / `job.` / `workspace.`, `job_ids`, `thread_id`) as an interruptible wait. Never poll with shell `sleep`.

## Persistent System-1 ("Hands") Sidekick Pattern {#hands-sidekick}

To avoid burning high-reasoning System-2 ("Brain") limits or polluting Brain's context with raw build/test logs, pair Brain with **one long-lived fast/cheap worker** over Relay rather than spawning ephemeral subagents for iterative mechanical work:

1. **Register with a predictable call sign:** The fast/cheap worker calls `peer_set(name="hands")` (or `hands-<project>` across multi-repo sessions) with its `cwd` and summary so Brain can address it cleanly and keep its KV cache warm across turns.
2. **Inspect model/effort before spawning:** Call `peer_observe` to check whether a warm fast-model peer already exists (`provider`, `model`, `mode_id`, `thinking_option_id` are published on every peer record) before creating a new one.
3. **Delegate mechanical loops via `conversation_act`:** Send build/test/lint loops, server restarts, or CSS/mechanical edits with `conversation_act(to="hands", body="...", expect_reply=true, wait_ms=30000)` (or `notify_on_idle: true` to forward the worker's final turn summary automatically). Brain receives only concise summaries and diffs.
4. **Keep writes single-owner:** If Brain and Hands share a workspace, keep Brain read-only (planning, tough debugging, diff review) while Hands owns edits and `claimed_paths`, or give parallel writers isolated `jj` workspaces.

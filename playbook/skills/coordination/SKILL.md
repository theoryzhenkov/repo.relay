---
name: coordination
description: Multi-agent coordination over Relay. Use when participating in or orchestrating parallel agent work across jj workspaces, sharing tasks or context, handling WORKSPACE_BUSY, or running non-blocking commands.
---

# Coordination

Read `{{AGENT_HOME}}/docs/relay/L0-relay.md` and `{{AGENT_HOME}}/docs/relay/L1-relay-coordination.md` before starting multi-agent work.

## Startup Routine

1. Call `peer_set` with your repo's absolute `cwd`, a persistent single-word personal `name` (e.g. `milo`, `nora`, `soren`, `clio`, `juno` — check `peer_observe` first to avoid collisions), your mutable `role`, and `summary`. Keep your personal `name` even if your `role` or repo changes.
2. Check the `awareness` response:
   - Read unread messages with `conversation_observe` (`unread_only: true`).
   - Scan shared findings and decisions with `context_observe` before re-exploring the codebase.
   - Review open work with `task_observe`.
3. If `WORKSPACE_BUSY` is set, inspect active peers' `status`, `turn_state`, `summary`, and `claimed_paths` via `peer_observe`. Do not edit overlapping files in a shared working copy without explicit coordination; create an isolated `jj` workspace (`jj workspace add <path> --name <name>`) and call `peer_set` with the new `cwd`.

## Worker Workflow

1. **Isolate and claim**:
   - Work in your assigned `jj` workspace on a dedicated bookmark `agent/<name>/<task>`.
   - Call `peer_set` with `status: "active"`, a concise `summary`, and advisory `claimed_paths`.
   - Move your assigned task to `in_progress` via `task_set(task_id=..., status="in_progress")`.
2. **Sync before starting**:
   - Run `jj git fetch` and `jj rebase -d main` through Relay `job_act`.
3. **Coordinate while working**:
   - Run shell commands via Relay `job_act` so urgent messages interrupt long waits and long commands background cleanly.
   - Publish reusable discoveries or design decisions via `context_set` (pass `expected_version` when updating existing keys).
   - Send milestone updates with `conversation_act` (`priority: "normal"`) and raise blockers or ambiguities with `conversation_act(..., expect_reply: true)`.
   - When waiting on a reply or a background job, end your turn for push wakeup (or use `wait_events` if push wakeups are unavailable). Never poll with `sleep`.
4. **On conflicts**:
   - Stop immediately.
   - Call `conversation_act(to=..., body=..., expect_reply: true)` targeting the overlapping peer or coordinator.
   - Resolve only after alignment.
5. **Before reporting done**:
   - Rebase onto `main` (`jj git fetch && jj rebase -d main`) and run verification tests via `job_act`.
   - Update your task to `done` with `task_set(task_id=..., status="done", note=...)`.
   - Call `peer_set(status="ready", claimed_paths=[])` if standing by for follow-ups (or `status="finished"` if this one-shot worker is done permanently) and report the bookmark name and summary via `conversation_act`.

## Coordinator Workflow

1. Use `peer_observe` to discover existing peers across all repositories and hosts (addressable by call-sign `name`, ID, unique prefix, alias, or `workspace:<name>`). Route all peer-to-peer messaging through Relay (`conversation_act`, `conversation_observe`), reserving Paseo MCP strictly for agent lifecycle (`create_agent`, `kill_agent`, `set_agent_mode`, permissions).
2. Publish shared scope, interfaces, or plans with `context_set` so workers do not duplicate discovery.
3. Create bounded tasks with `task_set` (explicit dependencies via `depends_on`, clear boundaries, and bookmarks).
4. Ensure each writer has a dedicated `jj` workspace or strictly disjoint `claimed_paths`.
5. Use `conversation_act` (`to: "repo"` or `to: "role:worker"`) for broadcasts; pass `expect_reply: true` (optionally with `wait_ms` or `notify_on_idle: true` for delegated turns) when you need a response, and inspect `wake_status` to confirm live delivery.
6. Verify completed work (directly or by assigning a `reviewer` task), integrate approved bookmarks onto `main`, and notify peers via `conversation_act` so they can rebase.

## Call Signs and Roles

- `coordinator` / `planner` — owns `main`, decomposes tasks, integrates approved bookmarks.
- `hands` / `hands-<project>` — persistent warm System-1 worker (fast/cheap model) paired with a high-reasoning System-2 peer to absorb mechanical loops (builds, tests, restarts, lint/CSS fixes) and return concise summaries.
- `worker-<name>` — owns one bounded task, workspace, and bookmark.
- `reviewer-<task>` — validates completed work against specs and tests before integration.
- `scout-<topic>` — read-only exploration; publishes findings to `context_set`.

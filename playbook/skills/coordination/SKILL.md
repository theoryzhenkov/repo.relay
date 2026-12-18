---
name: coordination
description: Multi-agent coordination over Relay. Use when participating in or orchestrating parallel agent work across jj workspaces, sharing tasks or context, handling WORKSPACE_BUSY, or running non-blocking commands.
---

# Coordination

Read `{{AGENT_HOME}}/docs/relay/L0-relay.md` and `{{AGENT_HOME}}/docs/relay/L1-relay-coordination.md` before starting multi-agent work.

## Startup Routine

1. Confirm you are checked in with `checkin` at your repo's absolute `cwd`, with a clear `name`, `role`, and `summary`.
2. Check the `awareness` response:
   - Read unread messages with `msg_list` (`unread_only: true`).
   - Scan shared findings and decisions with `ctx_list` before re-exploring the codebase.
   - Review open work with `task_list`.
3. If `WORKSPACE_BUSY` is set, inspect active peers' `status`, `summary`, and `claimed_paths`. Do not edit overlapping files in a shared working copy without explicit coordination; create an isolated `jj` workspace (`jj workspace add <path> --name <name>`) and re-run `checkin` in it.

## Worker Workflow

1. **Isolate and claim**:
   - Work in your assigned `jj` workspace on a dedicated bookmark `agent/<name>/<task>`.
   - Call `status_set` with `status: "working"`, a concise `summary`, and advisory `claimed_paths`.
   - Move your assigned task to `in_progress` via `task_update`.
2. **Sync before starting**:
   - Run `jj git fetch` and `jj rebase -d main` through Relay `exec`.
3. **Coordinate while working**:
   - Run shell commands via Relay `exec` so urgent messages interrupt long waits and long commands background cleanly.
   - Publish reusable discoveries or design decisions via `ctx_set` (pass `expected_version` when updating existing keys).
   - Send milestone updates with `msg_send` (`normal` priority) and raise blockers or ambiguities with `msg_ask`.
   - When waiting on a `msg_ask` reply or a background job, end your turn for push wakeup (or use `wait_events` if push wakeups are unavailable). Never poll with `sleep`.
4. **On conflicts**:
   - Stop immediately.
   - Call `msg_ask` targeting the overlapping peer or coordinator.
   - Resolve only after alignment.
5. **Before reporting done**:
   - Rebase onto `main` (`jj git fetch && jj rebase -d main`) and run verification tests via `exec`.
   - Update your task to `done` with `task_update` and a short verification note.
   - Call `status_set` (`status: "idle"`, empty `claimed_paths`) and report the bookmark name and summary via `msg_send` or `msg_reply`.

## Coordinator Workflow

1. Use `peers_list` to discover existing peers across all repositories and hosts (addressable by ID, name, alias, or `workspace:<name>`). Route all peer-to-peer messaging through Relay (`msg_send`, `msg_ask`, `msg_reply`), reserving Paseo MCP strictly for agent lifecycle (`create_agent`, `kill_agent`, `set_agent_mode`, permissions).
2. Publish shared scope, interfaces, or plans with `ctx_set` so workers do not duplicate discovery.
3. Create bounded tasks with `task_create` (explicit dependencies via `depends_on`, clear boundaries, and bookmarks).
4. Ensure each writer has a dedicated `jj` workspace or strictly disjoint `claimed_paths`.
5. Use `msg_send` (`to: "repo"` or `to: "role:worker"`) for broadcasts; use `msg_ask` (optionally with `notify_on_idle: true` for delegated turns) when you need a response, and inspect `wake_status` to confirm live delivery.
6. Verify completed work (directly or by assigning a `reviewer` task), integrate approved bookmarks onto `main`, and notify peers via `msg_send` so they can rebase.

## Call Signs and Roles

- `coordinator` / `planner` — owns `main`, decomposes tasks, integrates approved bookmarks.
- `worker-<name>` — owns one bounded task, workspace, and bookmark.
- `reviewer-<task>` — validates completed work against specs and tests before integration.
- `scout-<topic>` — read-only exploration; publishes findings to `ctx_set`.

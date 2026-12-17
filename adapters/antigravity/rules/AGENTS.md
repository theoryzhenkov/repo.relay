# Relay Coordination

This session is connected to the `relay` MCP server (`checkin`, `status_set`, `msg_send`, `msg_ask`, `msg_reply`, `msg_list`, `task_*`, `ctx_*`, `exec`, `job_*`, `wait_events`).

- You are automatically checked in at session start. If a `WORKSPACE_BUSY` warning or active repo peers are reported, follow your coordination protocol in `agents.files` to decide how to coordinate (or create a separate `jj` workspace).
- Use `relay`'s `exec` tool as your primary command runner. Long commands background automatically and wake you when they finish; you stay reachable for peer messages while they run.
- Publish reusable discoveries or decisions to shared context (`ctx_set`) rather than repeating work across agents.

# Relay Coordination

This session is connected to the `relay` MCP server (`checkin`, `peers_list`, `peer_inspect`, `status_set`, `msg_send`, `msg_ask`, `msg_reply`, `msg_list`, `task_*`, `ctx_*`, `exec`, `job_*`, `wait_events`).

- You are automatically checked in at session start. If a `WORKSPACE_BUSY` warning or active repo peers are reported, follow your coordination protocol in `L1-relay-coordination.md` to decide how to coordinate (or create a separate `jj` workspace).
- Use Relay (`peers_list`, `peer_inspect`, `msg_send`, `msg_ask`, `msg_reply`) for **all agent-to-agent discovery, inspection, and messaging**, including across repositories (address peers by ID, name, alias, or `workspace:<name>`). Reserve Paseo MCP tools strictly for agent lifecycle (`create_agent`, `kill_agent`, `set_agent_mode`, permissions) rather than `send_agent_prompt`.
- Use `relay`'s `exec` tool as your primary command runner. Long commands background automatically and wake you when they finish; you stay reachable for peer messages while they run.
- Publish reusable discoveries or decisions to shared context (`ctx_set`) rather than repeating work across agents.

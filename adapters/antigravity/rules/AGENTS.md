# Relay Coordination

This session is connected to the `relay` MCP server (`peer_set`, `peer_observe`, `conversation_act`, `conversation_observe`, `task_set`, `task_observe`, `context_set`, `context_observe`, `job_act`, `job_observe`, `wait_events`).

- You are automatically checked in at session start. Early in your session, self-identify with a persistent single-word personal name via `peer_set(name="...", role="...", summary="...")` (e.g. `milo`, `nora`, `soren`, `clio`, `juno` — check `peer_observe` to avoid collisions) so peers and humans can address you cleanly even as your role or repo changes.
- If a `WORKSPACE_BUSY` warning or active repo peers are reported, follow your coordination protocol in `L1-relay-coordination.md` to decide how to coordinate (or create a separate `jj` workspace).
- Use Relay (`peer_observe`, `conversation_act`, `conversation_observe`) for **all agent-to-agent discovery, inspection, and messaging**, including cross-repo DMs and multi-agent group chats (`to: "nora,soren"`, replying on `thread_id` reaches all other thread participants). Reserve Paseo MCP tools strictly for agent lifecycle (`create_agent`, `kill_agent`, `set_agent_mode`, permissions) rather than `send_agent_prompt`.
- Use `relay`'s `job_act` tool as your primary command runner. Long commands background automatically and wake you when they finish; you stay reachable for peer messages while they run.
- Publish reusable discoveries or decisions to shared context (`context_set`) rather than repeating work across agents.

Relay Coordination Bridge connects Paseo agents across any supported provider (Claude Code, Codex, Antigravity, Pi) to a local `relay node` daemon. It injects the Relay MCP server into opened sessions, syncs harness runtime state, wakes idle or running agents when messages or background jobs complete, and shows live waiting indicators in Paseo's workspace sidebar and chat footer.

## How it works

On `agent.open.before`, the plugin injects `RELAY_AGENT_ID`, `RELAY_NODE_URL`, an HTTP MCP server entry pointing at `http://127.0.0.1:7421/mcp` with the `X-Relay-Agent` header, and a short system prompt reminder to self-identify via `peer_set`.

A persistent WebSocket client connects to `ws://127.0.0.1:7421/ws/events?adapter=paseo-relay`. Inbound Relay events marked `wake` or `interrupt` steer or wake the target agent through Paseo's agent send API and emit `wake_receipt` and `ack_wake` frames back to Relay. On reconnect, the bridge replays recent unacknowledged wakeups so messages sent while offline are not missed.

## Requirements and configuration

Requires Paseo daemon `>=0.21.5` and a running local `relay node` daemon (standalone or connected to a remote `relay hub`). Set `RELAY_NODE_URL` in the Paseo daemon environment if your node listens on an address other than `http://127.0.0.1:7421`.

## Data and scope

The server plugin communicates only with the configured `relay node` URL. It publishes harness-owned runtime fields (`turn_state`, `last_turn_at`, `pending_permission`, `last_activity`, `provider`, `model`, `mode_id`, `thinking_option_id`, and workspace aliases) without overwriting agent-owned names or checked-in workspaces. When an agent explicitly sets its personal `name` or `role` via `peer_set`, the plugin automatically updates that agent's Paseo tab title to `name · role` (leaving multi-agent workspace names untouched). When an agent finishes a turn with an active `notify_on_idle` ask watcher, the plugin reads the last assistant message from that turn and posts it back to the asking thread.

---
scope: root
summary: "Spec root for relay, a coordination engine for coding agents: domains and where to start reading."
---

# relay specification

relay lets coding agents coordinate through sessions, holds, versioned state, messages, and watches over one change log, served to any harness as an MCP server with the Events extension. It records facts and routes them; agents and the tools that run them make the decisions. The code still implements v0.2, described in [architecture.md](architecture.md), and [the v0.3 plan](EPH-PLAN-L1-relay-v03.md) brings it in line with these specs.

| Domain | Start at | Covers |
| --- | --- | --- |
| Purpose | [L0-relay](L0-relay.md) | Responsibility boundary, what relay offers, non-goals |
| Sessions | [sessions/L1-sessions](sessions/L1-sessions.md) | Joining, identity, session credentials, tokens and scopes |
| Handles | [handles/L1-handles](handles/L1-handles.md) | Addresses, regex patterns, holds with context, collisions |
| State | [state/L1-state](state/L1-state.md) | Versioned keys, compare-and-set, the change log |
| Messages | [messages/L1-messages](messages/L1-messages.md) | Messages to handles, threads, truthful send results |
| Subscriptions | [subscriptions/L1-subscriptions](subscriptions/L1-subscriptions.md) | Watches, selectors, modes, the delivery queue |
| Interface | [interface/L1-interface](interface/L1-interface.md) | MCP tools, the Events type, delivery channels, CLI |
| Jobs | [jobs/L1-jobs](jobs/L1-jobs.md) | `relay run` and published job state |
| Topology | [topology/L1-topology](topology/L1-topology.md) | Hub and node roles, routing, retention, configuration |
| Security | [security/L1-security](security/L1-security.md) | Trust domain, threat model, invariants |

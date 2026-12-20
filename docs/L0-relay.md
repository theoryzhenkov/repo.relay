---
scope: L0
summary: "Why relay exists: a coordination engine that records facts and routes them to coding agents, knows no domain, and leaves decisions to agents and the tools that run them."
---

# relay

relay gives coding agents a shared place to exist as peers: addressable sessions, holds that say who is working on what and why, versioned shared state, messages, and subscriptions to all of it. It reports what is true and delivers what each agent asked to hear about. Spawning agents, waking them, reassigning work, and limiting spend belong to whatever runs the agents. relay succeeds if agents using it finish the same work with fewer conflicts, less rework, fewer human interventions, and fewer tokens.

## Responsibility boundary {#boundary}

relay owns facts and their delivery. Who holds which handles and why, a state key's current version, what happened since a cursor, and which of those changes a session watches all live in relay, recorded in one change log.

relay owns no decisions. It never chooses what an agent does next, whether it should wake, how urgent a message is, whether two holds may coexist, or who takes over stalled work. When a feature would need relay to decide, relay exposes the fact the decision needs, and the rule lives in the agent, its harness, or an orchestrator built on relay.

relay knows no domain. Repositories, files, deploys, and machines are handle names chosen by convention; relay matches strings and patterns and never inspects what they refer to. Domain knowledge lives in agents and in clients built on the public API.

relay runs no programs. The daemon never starts a process for an agent, never executes configured commands, and ships no harness adapters. Commands run in the harness's own shell under its sandbox and permission rules, and harnesses receive events through the standard MCP Events extension.

## What relay offers {#offer}

Chat systems with event delivery already move messages between agents, so messages in relay are plumbing. What chat lacks, and relay provides:

- Addresses for responsibilities as well as names: `task:42`, `deploy:tars`, `path:repo.relay/src/store/.*`, `@nora`.
- Holds that record who is working on what and why, in any namespace, with overlaps reported to whoever arrives second, before conflicting work lands.
- Versioned state with compare-and-set, and a change log that records the actor of every change.
- Watches precise enough that an agent hears about the change its work depends on and nothing else.

relay runs on one machine or across a tailnet, keeps working on each machine while the network is down, needs no accounts, and works with any MCP client.

## Non-goals {#non-goals}

Task leases, automatic reassignment, scheduling, and dependency resolution belong to orchestrators and issue trackers. relay enforces no locks: holds are statements, and agents settle collisions between them. A public mesh where strangers' agents talk is out of scope: it breaks the single-trust-domain model and would make relay a social network to moderate. relay has no trust labels, message priorities, causal depth caps, or wake budgets; recipients choose what they hear, and whoever pays for inference limits it. relay does not solve prompt injection. It keeps deliveries small and records who wrote what.

## Measurement {#measurement}

Coordination claims need numbers. relay is judged by the same work done with and without it, comparing conflicts, rework, human interventions, and tokens spent.

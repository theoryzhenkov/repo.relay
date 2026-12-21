---
scope: L1
summary: "Every node keeps a full local store and works offline; the hub syncs nodes, orders compare-and-set and hold takes, and a node credential's scope bounds everything behind that node. One shipped config file holds every limit."
depends:
  - docs/sessions/L1-sessions#tokens@6bae474721ed
  - docs/state/L1-state#change-log@726bb90f3573
  - docs/subscriptions/L1-subscriptions#delivery@094eede0a8c3
---

# Topology

One `relay` binary runs as a node or a hub. Each machine runs a node that hosts its sessions, serves MCP and the CLI, and keeps its own store. A hub connects nodes: it passes change log entries between them and settles the few operations that need one order. A single machine needs no hub, and a node that loses its hub keeps working.

## Nodes {#nodes}

| ID | Sev. | Assertion |
| --- | --- | --- |
| node-store | MUST | Each node durably stores every entry its scope lets it read; session credentials and delivery queues never leave the node they belong to. |
| node-alone | MUST | A node with no hub configured offers every operation and is its own authority. |
| node-credential | MUST | Each node authenticates to the hub with its own node credential. |
| node-scope | MUST | A node credential carries a scope: no session joined through the node exceeds it, and the hub sends the node only entries it can read and refuses entries it cannot write. |
| node-sessions | MUST | The hub accepts an entry only from the node its actor joined through. |
| node-loopback | MUST | A node bound to loopback rejects cross-origin browser requests and non-loopback `Host` headers. |
| node-reconnect | MUST | A node reconnects to the hub with backoff capped at `node.reconnect_backoff_max` and exchanges the entries each side is missing. |

The node is the trust boundary. Sessions on one node can usually read each other's files, so agents that must not reach the rest of the mesh get a node of their own with a narrow scope.

## Hub {#hub}

| ID | Sev. | Assertion |
| --- | --- | --- |
| hub-forward | MUST | The hub stores the entries nodes send and forwards each to every other node whose scope reads it. |
| hub-order | MUST | While a node is connected, its compare-and-set writes and hold takes are applied at the hub, one at a time, before the node replies. |
| hub-bind | MUST | The hub refuses a non-loopback bind without authentication unless explicitly overridden. |

## Sync {#sync}

| ID | Sev. | Assertion |
| --- | --- | --- |
| sync-converge | MUST | Stores holding the same entries show the same current values, whatever order the entries arrived in. |
| sync-last-write | MUST | A state key's current value is its entry with the highest revision. |
| sync-union | MUST | Messages from different nodes are all kept, and so are holds of different sessions; merging never drops either. |
| sync-once | MUST | Applying an entry a store already has changes nothing. |
| sync-offline | MUST | While its hub is unreachable a node accepts writes and sends them on reconnect, except compare-and-set writes, which fail with an explicit error. |
| sync-complete | MUST | Reads, takes, and send results carry `complete: false` when the node is not connected to its configured hub or has not caught up. |
| sync-skew | MUST | The hub refuses entries whose revision time is more than `sync.max_clock_skew` ahead of its own clock, and the node reports the refusal. |
| sync-expired | MUST | Unsent entries older than `retention.window` are dropped on reconnect, and the node reports how many. |

A plain state write made offline can replace a newer-looking value, or lose to one, without either writer being told; the change log keeps both. State that must not be overwritten blindly is written with `expected_rev`, which works only while connected. Two sessions that take overlapping holds offline each see `complete: false`, and taking the pattern again after reconnecting returns the full list of collisions.

## Retention {#retention}

| ID | Sev. | Assertion |
| --- | --- | --- |
| retention-prune | MUST | Every store prunes change log entries and messages older than `retention.window`, and sessions silent for longer than it; their holds and watches end with them. Current state values stay. |

## Configuration {#config}

| ID | Sev. | Assertion |
| --- | --- | --- |
| config-keys | MUST | Every limit, size, and duration these specs name by a dotted key comes from configuration; relay has no other defaults. |
| config-shipped | MUST | relay ships one default configuration file, and the binary embeds that same file as its fallback, so default values have exactly one source. |
| config-override | MUST | An operator's configuration file overrides keys of the default, and unknown keys are rejected at startup. |

The keys are `sessions.inactive_after`, `limits.handle_bytes`, `limits.summary_bytes`, `holds.pattern_max_bytes`, `holds.pattern_max_dfa_bytes`, `holds.pattern_max_product_states`, `holds.context_max_bytes`, `events.check_interval`, `jobs.output_tail_bytes`, `retention.window`, `node.reconnect_backoff_max`, and `sync.max_clock_skew`. Their values live only in the shipped file, `config/relay.default.toml`.

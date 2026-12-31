---
scope: L1
summary: "Hub and node roles, sync and its ordering, node credentials, version refusal, retention, and the config file that holds every limit."
depends:
  - docs/sessions/L1-sessions#tokens@e9d3e0d8bac7
  - docs/state/L1-state#change-log@08d94c81af9e
  - docs/subscriptions/L1-subscriptions#delivery@3a9e0266dfdd
code:
  - src/node.rs
  - src/link.rs
  - src/version.rs
  - src/config.rs
  - src/store/sync.rs
  - src/store/retention.rs
  - config/relay.default.toml
  - tests/sync.rs
  - tests/versions.rs
  - tests/common/mesh.rs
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
| node-id | MUST | The hub accepts a node id in a revision only from the node credential it first stored an entry with that id from, and never its own; it refuses the id from any other credential and says why. |
| node-revoke | MUST | The hub refuses a revoked node credential from then on, including in an exchange already waiting there. The node reports that its credential was revoked, keeps its data, and works on alone with `complete: false`. |
| node-revoke-sessions | MUST | Revoking a node credential ends the sessions that joined through that node, at the hub and at every other node, and nothing the revoked node's state directory holds brings them back. |
| node-loopback | MUST | A node bound to loopback rejects cross-origin browser requests and non-loopback `Host` headers. |
| node-reconnect | MUST | A node reconnects to the hub with backoff capped at `node.reconnect_backoff_max` and exchanges the entries each side is missing. |

The node is the trust boundary. Sessions on one node can usually read each other's files, so agents that must not reach the rest of the mesh get a node of their own with a narrow scope. The credential's text names its scope, which lets a node keep to it before it first reaches the hub. The hub checks every request against its own record of the credential and never against that text.

A state directory belongs to the credential it was first used with, because its node id and its sessions do. One credential may use several state directories in turn, as when one is reset. A node started with a new credential on an old state directory has its entries refused: they stay unsent, results say `complete: false`, and the node's error tells the operator to start it with the earlier credential or with a new state directory. A new state directory starts without the old one's sessions and unsent entries. After a revocation only a new state directory works, and agents there join as new sessions.

The hub ends a revoked node's sessions by writing the entries their expiry would have written. Other nodes see their holds and watches end, while the state and messages they wrote stay.

## Hub {#hub}

| ID | Sev. | Assertion |
| --- | --- | --- |
| hub-forward | MUST | The hub stores the entries nodes send and forwards each to every other node whose scope reads it. |
| hub-order | MUST | While a node is connected, its compare-and-set writes and hold takes are applied at the hub, one at a time, before the node replies. |
| hub-bind | MUST | The hub answers no request without a valid node credential or token, whatever address it is bound to, except that it refuses v0.3 nodes by naming the version mismatch. |
| hub-cas-scope | MUST | The hub checks that a node may write a key before it compares revisions, so a compare-and-set write to any other key is refused alike whether or not the key exists. |
| hub-repeat | MUST | A compare-and-set write the hub already applied is answered as accepted when the exchange carrying it is repeated. If its answer was lost, the node reports the outcome as unknown, and an applied write reaches it like any other entry. |

## Sync {#sync}

| ID | Sev. | Assertion |
| --- | --- | --- |
| sync-converge | MUST | Stores holding the same entries show the same current values, whatever order the entries arrived in. |
| sync-last-write | MUST | A state key's current value is its entry with the highest revision. |
| sync-union | MUST | Messages from different nodes are all kept, and so are holds of different sessions; merging never drops either. |
| sync-once | MUST | Applying an entry a store already has changes nothing. |
| sync-offline | MUST | While its hub is unreachable a node accepts writes and sends them on reconnect, except compare-and-set writes, which fail with an explicit error. |
| sync-complete | MUST | Reads, takes, and send results carry `complete: false` when the node is not connected to its configured hub or has not caught up, or while the hub refuses an entry of the node for clock skew or its node id, or refuses the node itself for its credential or sync version. `complete: true` covers only what the node's scope lets it read. |
| sync-incomplete | MUST | Every result with `complete: false` says why in `incomplete`. |
| sync-batch | MUST | One exchange carries at most `sync.batch_bytes` of entries, except that a larger entry travels alone. |
| sync-last-seen | MUST | Exchanges carry each session's `last_seen`, so other nodes show it up to half of `sync.max_silence` late. |
| sync-skew | MUST | The hub refuses entries whose revision time is more than `sync.max_clock_skew` ahead of its own clock, and the node reports the refusal. |
| sync-expired | MUST | Unsent entries older than `retention.window` are dropped, except current values, and on reconnect the node reports how many. |
| sync-forgotten | MUST | When a node was away for so long that the hub has forgotten what ended meanwhile, the hub sends the revisions of its current values, and the node drops every value in its scope that the hub had sent or acknowledged and no longer has. What the node's own live sessions hold and watch stays, and a new or rolled-back hub store makes no node drop anything. |

A node treats its hub as unreachable after `sync.max_silence` without an answer, and an idle hub answers after half of that. Entries refused for clock skew stay at the node, which sends them again until the hub's clock has caught up.

A key deleted elsewhere can come back only through a write that a node made while disconnected and had not sent.

A plain state write made offline can replace a newer-looking value, or lose to one, without either writer being told; the change log keeps both. State that must not be overwritten blindly is written with `expected_rev`, which works only while connected. Two sessions that take overlapping holds offline each see `complete: false`, and taking the pattern again after reconnecting returns the full list of neighbours.

## Versions {#versions}

| ID | Sev. | Assertion |
| --- | --- | --- |
| version-equal | MUST | Every release has a sync version, and a node and hub exchange entries only if theirs are equal. |
| version-first | MUST | Neither side stores an entry from the other, or sends it one, before it knows that the versions are equal. |
| version-refusal | MUST | On a mismatch the node and the hub each log an error that names both releases, as far as the other side reveals its own, and says which side to update. |
| version-old-node | MUST | A v0.3 node gets the hub's refusal as an error in the form v0.3 logs, whether or not the hub knows its credential. If it does not, the error also says that the node needs a new one. |
| version-alone | MUST | A refused node works on alone, keeps its unsent entries, and goes on trying, so it recovers without a restart once the versions are equal and the hub knows its credential. |
| version-store | MUST | The store's file name carries the version of its format: `relay-<n>.db`. A release opens only the file of its own format, creates it if there is none, and never reads, changes, or deletes another. |
| version-token | MUST | A new store accepts the mesh token already in the state directory. |

The sync version changes only when the exchange itself does, so most updates need no coordination. When it changes, all machines of a mesh are updated together. relay converts no data between formats: a release with a new one starts empty, and the previous release still finds its own file. What was only in the old store is gone from view, including sessions, so agents join again, and the node credentials a hub had minted, so the operator mints new ones. A hub that is asked with a credential it does not know says that this may be why. The mesh token carries over because clients read it from its file.

An operator reads the log, but an agent sees only results, so the reason is in them too:

```json
{"complete": false,
 "incomplete": "version mismatch: this node runs relay 0.4.0, its hub 0.3 or older; update relay on the hub"}
```

## Retention {#retention}

| ID | Sev. | Assertion |
| --- | --- | --- |
| retention-prune | MUST | Every store prunes change log entries and messages older than `retention.window`, and sessions silent for longer than it; their holds and watches end with them. Current state values stay until a session deletes them. |

Stores remember for the same window that a value ended, so that an older entry arriving late does not bring it back. The node a session joined through records its end. Other stores drop a session when they have not heard of it for the window; if its node was only cut off, it sends the session again.

## Configuration {#config}

| ID | Sev. | Assertion |
| --- | --- | --- |
| config-keys | MUST | Every limit, size, and duration these specs name by a dotted key comes from configuration; relay has no other defaults. |
| config-shipped | MUST | relay ships one default configuration file, and the binary embeds that same file as its fallback, so default values have exactly one source. |
| config-override | MUST | An operator's configuration file overrides keys of the default, and unknown keys are rejected at startup. |

The keys are `guide.enabled`, `guide.file`, `sessions.inactive_after`, `limits.handle_bytes`, `limits.summary_bytes`, `limits.refs`, `limits.meta_bytes`, `holds.pattern_max_bytes`, `holds.pattern_max_dfa_bytes`, `holds.pattern_max_product_states`, `holds.context_max_bytes`, `events.check_interval`, `jobs.output_tail_bytes`, `jobs.publish_interval`, `jobs.publish_timeout`, `jobs.publish_retry`, `jobs.kill_grace`, `jobs.keep`, `jobs.keep_bytes`, `retention.window`, `node.reconnect_backoff_max`, `sync.max_clock_skew`, `sync.max_silence`, and `sync.batch_bytes`. Their values live only in the shipped file, `config/relay.default.toml`.

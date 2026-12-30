---
scope: L1
summary: "State keys with revisions and compare-and-set, and the change log every write goes through: ids, refs, metadata, and actor."
depends:
  - docs/sessions/L1-sessions#identity@67c37dc73aa6
  - docs/sessions/L1-sessions#tokens@e9d3e0d8bac7
code:
  - src/store/mod.rs
  - src/store/state.rs
  - src/store/schema.sql
  - src/rev.rs
  - tests/state.rs
  - tests/revisions.rs
---

# State and the change log

Shared state is a set of keys that sessions read and write within their scope. Every write in relay, to state or anything else, lands in the change log in the same transaction as the write. Watches, Events cursors, audit, and [sync between machines](../topology/L1-topology.md#sync) all read that log.

## State {#state}

| ID | Sev. | Assertion |
| --- | --- | --- |
| state-rev | MUST | Every value is returned with the `id` of the change that wrote it, which is its revision and what `expected_rev` compares. |
| state-cas | MUST | A write with `expected_rev` changes nothing and fails when the key's current revision differs; an empty `expected_rev` requires that the key does not exist. |
| state-cas-read | MUST | The failure names the key's current revision only to a session that can read the key; one that can only write it learns just that the revision differs. |
| state-read-pos | MUST | Every read returns the change log position it reflects. |
| state-summary | MUST | Each entry carries a one-line summary of at most `limits.summary_bytes` bytes alongside its value, written by the caller; a write without one, or with a longer one, is rejected. |
| state-delete | MUST | Deleting a key is a logged write with its own revision. |

Keys are strings that relay does not interpret, and values are text or JSON. Namespacing is convention, usually by repository or project first. Tasks are a convention on top of state: a task is a key such as `tasks/repo.relay/42` holding status and description, and whoever works on it holds `task:repo.relay/42`. relay has no task subsystem.

## Change log {#change-log}

| ID | Sev. | Assertion |
| --- | --- | --- |
| log-every-write | MUST | Every write to sessions, holds, state, inboxes, and watches appends one change log entry in the same transaction. |
| log-rev | MUST | Each entry has a unique revision made of a hybrid logical clock time and the id of the node that wrote it; revisions order the same everywhere, and a node's new revision is higher than every one it has seen. |
| log-pos | MUST | Each store numbers entries in the order they arrive; that position is local to the store. |
| log-fields | MUST | Each entry records collection, key (or, for `inbox`, its list of target keys), revision, actor session, `refs`, `meta`, and a line of at most `limits.summary_bytes` bytes that deliveries show. |
| log-seen | MUST | Each entry records the actor's delivery cursor at the time of the write. |
| log-retention | MUST | Entries older than `retention.window` are pruned, and cursors older than the oldest entry are reported as gaps. |

Revisions identify writes and decide which one is current. Positions say what a store had already seen, so cursors and `since` use positions: an entry written offline yesterday has an old revision but a new position when it arrives, and no watcher misses it.

relay cannot see when a turn starts, so it does not guess which delivery prompted a write. The recorded delivery cursor shows what the writer had been told, which is enough to reconstruct reaction chains afterwards.

## Changes {#changes}

| ID | Sev. | Assertion |
| --- | --- | --- |
| change-id | MUST | Every change has an `id`, which is the revision of its entry. A message is one entry, however many targets it has. |
| change-id-shown | MUST | Writes, reads, and deliveries return the id of every change they report. |
| change-fields | MUST | Reads return every change with its `id`, `actor`, `time`, `refs`, and `meta`, under those names. |
| change-set-by-relay | MUST | relay sets `id`, `actor`, and `time`; a request that supplies one is rejected. |
| refs-optional | MUST | Messages, state writes, and hold takes accept `refs`, a list of at most `limits.refs` ids, empty by default. |
| refs-checked | MUST | A write is rejected if a ref is not the id of a change that this node stores and that the session may read or made itself. The error is the same whether the change is missing or not readable. |
| refs-sync | MUST | Entries that arrive from another node are accepted whatever their refs. |
| refs-no-routing | MUST | Refs never affect who receives a change. |

`refs` holds the ids of the messages or changes that this one responds to. A ref can only name a change that already exists, so refs form a directed acyclic graph. relay records the links and does not say what they mean.

A ref can point at something a store no longer has, because retention pruned it, or does not have yet, because it is still syncing. Whoever draws the graph has to allow for both.

## Metadata {#metadata}

| ID | Sev. | Assertion |
| --- | --- | --- |
| meta-where | MUST | `join`, messages, state writes, and hold takes accept `meta`, a map of names to strings of at most `limits.meta_bytes` bytes in total, empty by default. |
| meta-opaque | MUST | relay stores, syncs, and returns `meta` and never acts on it, except to evaluate [conditions](../subscriptions/L1-subscriptions.md#conditions) that name it. |
| meta-separate | MUST | relay never copies a session's `meta` to its changes. |

A session's `meta` says where and what it is: its harness, model, worktree, or terminal pane. A change's `meta` holds what varies from one change to the next, such as the commit. Readers find the rest through `actor`.

A client can fill in both from the user's own script. relay cannot, because it runs no commands and does not know the agent's directory. The values are the writer's claim, unlike `actor` and `time`, and every node that may read the change gets a copy, so secrets do not belong there.

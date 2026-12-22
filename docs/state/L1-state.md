---
scope: L1
summary: "State keys with revisions and compare-and-set, and the change log every write goes through, recording actor, explicit cause, and the writer's delivery cursor."
depends:
  - docs/sessions/L1-sessions#identity@67c37dc73aa6
---

# State and the change log

Shared state is a set of keys that sessions read and write within their scope. Every write in relay, to state or anything else, lands in the change log in the same transaction as the write. Watches, Events cursors, audit, and [sync between machines](../topology/L1-topology.md#sync) all read that log.

## State {#state}

| ID | Sev. | Assertion |
| --- | --- | --- |
| state-rev | MUST | Every value is returned with the revision of the entry that wrote it. |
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
| log-fields | MUST | Each entry records collection, key, revision, actor session, and a summary of at most `limits.summary_bytes` bytes. |
| log-cause | MUST | An entry records a `cause` when the writer supplies one, and a reply records the message it answers as its cause. |
| log-seen | MUST | Each entry records the actor's delivery cursor at the time of the write. |
| log-retention | MUST | Entries older than `retention.window` are pruned, and cursors older than the oldest entry are reported as gaps. |

Revisions identify writes and decide which one is current. Positions say what a store had already seen, so cursors and `since` use positions: an entry written offline yesterday has an old revision but a new position when it arrives, and no watcher misses it.

relay records cause only where it is a fact. It cannot see when a turn starts, so it does not guess which delivery prompted a write; the recorded delivery cursor shows what the writer had been told, which is enough to reconstruct reaction chains afterwards. There is no limit on causal depth.

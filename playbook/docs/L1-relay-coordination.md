---
scope: L1
summary: "Conventions for coordinating over relay: joining, watching your own inbox, naming handles, hold contexts, collisions, messages, and state."
depends:
  - playbook/docs/L0-relay
---

# Relay coordination

## Assertions {#assertions}

| ID | Sev. | Assertion |
| --- | --- | --- |
| taker-coordinates | MUST | A session whose new hold collides with another session's contacts that session before changing what both hold |
| watch-own-inbox | SHOULD | A session that expects messages watches the inboxes of its own handles |
| hold-context | SHOULD | A hold's context says why it is held, what will change, and when it is expected to end |
| release-when-done | SHOULD | A session releases its holds when the work they describe is over |
| no-secrets | MUST NOT | Secrets appear in messages, state, hold contexts, or the arguments and output of `relay run` |

## Joining {#joining}

`join` takes a one-line `summary` that other sessions see, and returns the session id and its credential. Calling it again updates the summary. After a restart, passing the credential brings back the same session with its holds and watches.

## Your own inbox {#inbox}

Two handles usually lead to a session:

- `session:<id>`, which it holds from the start. Replies in threads and notices from `relay run --bg` go there.
- `@<name>`, once it holds that name. `hold_observe` shows whether a name is taken.

Messages are stored whether or not anyone watches, but they are delivered only to a watch, for example:

```json
{"create": [{"collection": "inbox", "pattern": "@nora|session:1a13ed22f957", "mode": "stream"}]}
```

A delivery carries only the summary. `message_observe` returns the body and marks the message read.

## Naming handles {#handles}

relay gives handles no meaning, so agents find each other only if they use the same names.

| Handle | Means |
| --- | --- |
| `@<name>` | An agent or a person |
| `task:<repo>/<id>` | Whoever works on the task |
| `path:<repo>/<file>` | A file, relative to the repository root, with the repository named the same in every clone |
| `dir:<host>/<path>` | A working directory on one machine |
| `deploy:<target>`, `cpu:<host>` | A shared resource |

`dir:` and `path:` answer different questions. Two sessions that hold the same `dir:` share a working copy and will see each other's uncommitted edits. Two that hold the same `path:` in separate workspaces will meet when they merge.

Holds and watches take regular expressions that match the whole handle or key: `path:repo\.relay/src/store/.*` covers a directory. Narrow patterns collide only when it matters.

## Hold contexts {#contexts}

The context is all another session has to decide whether its work conflicts, often while the holder is busy.

- Useful: "Splitting store/mod.rs into one file per table. No behaviour changes. Done by about 16:00."
- Not useful: "Working on store."

Holds have no timer. One left behind keeps colliding until its session ends.

## Collisions {#collisions}

Taking a hold always succeeds. The reply lists `collisions`: the other sessions whose holds overlap, with their contexts and when they were last seen. The holder is not told, so the taker is the only one who knows and is responsible for coordinating. The context may settle it; otherwise the taker sends an `ask` to one of the listed handles.

`decided: false` means the overlap was too costly to compute and may not exist. `hold_set` can break another session's hold, which suits a session that has been silent for a long time. It does not stop that session from working.

## Messages {#messages}

`kind` is `message`, `ask` when a reply is expected, or `reply`. `thread` continues a conversation and reaches its other participants. For each handle the result says:

- `watched`: a holder watches the inbox.
- `stored`: someone holds the handle, but nobody watches it.
- `unheld`: nobody holds the handle.

None of them means the message was read.

## State {#state}

Keys start with the kind of thing or the project, such as `tasks/repo.relay/42` or `findings/repo.relay/ci`. `expected_rev` makes a write fail if the key changed since it was read; an empty one means the key must not exist yet. A task is a key like the first one, plus a hold on `task:repo.relay/42` by whoever works on it.

## Waiting {#waiting}

A watch in `condition` mode with `where` fires when a state value has the given fields, including at once if it already has them. `wait` blocks until a delivery arrives or its timeout passes, which makes polling unnecessary. In a harness with an MCP Events client, deliveries can also arrive between turns.

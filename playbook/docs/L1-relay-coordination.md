---
scope: L1
summary: "Conventions for coordinating over relay: joining, your own inbox, naming handles, hold contexts, neighbours, conditions, messages, metadata, and state."
depends:
  - playbook/docs/L0-relay@5feb3fb45c2b
---

# Relay coordination

## Assertions {#assertions}

| ID | Sev. | Assertion |
| --- | --- | --- |
| taker-coordinates | MUST | A session whose new hold has neighbours reads their contexts, and contacts them before changing what both hold unless the contexts show that the two fit together |
| hold-context | SHOULD | A hold's context says why it is held, what will change, and when it is expected to end |
| release-when-done | SHOULD | A session releases its holds when the work they describe is over |
| question-first-line | SHOULD | A message that needs an answer says so in its first line |
| clean-up-after | SHOULD | A session that started another one breaks the holds it left once it has ended, after checking for uncommitted work |
| no-secrets | MUST NOT | Secrets appear in messages, state, metadata, hold contexts, or the arguments and output of `relay run` |

## Joining {#joining}

`join` takes a one-line `summary` that other sessions see, and returns the session id, its credential, and the machine's `host`. The id is the session's name; nobody needs to pick one. Calling it again updates the summary, which can also say what the session is doing now. After a restart, passing the credential brings back the same session with its holds and watches.

## Your own inbox {#inbox}

A message reaches every session that holds one of its targets, without a watch. Every session holds `session:<id>` from the start, and each hold it takes, on a repository, a group, or a file, is one more way to reach it. Its own messages do not come back to it. When another session breaks one of its holds, it hears of that too.

These are two ordinary watches that `join` creates and returns. To follow a handle without holding it, add one:

```json
{"create": [{"where": {"collection": "inbox", "key": "group:checkout"}}]}
```

A delivery carries only the message's first line. `message_observe` returns all of it and marks it read.

## Naming handles {#handles}

relay gives handles no meaning, so agents find each other only if they use the same names.

| Handle | Means |
| --- | --- |
| `session:<id>` | One agent |
| `@<name>` | A person or a role, such as `@release-lead` |
| `repo:<repo>` | Every agent working in the repository |
| `group:<name>`, `group:<name>/<topic>` | The agents on one job, and a sub-thread of theirs |
| `task:<repo>/<id>` | Whoever works on the task |
| `path:<repo>/<file>` | A file, relative to the repository root, with the repository named the same in every clone |
| `dir:<host>/<path>` | A working directory on one machine, with the `host` that `join` returned |
| `branch:<repo>/<name>`, `release:<repo>` | A shared branch someone pushes to, or a release |
| `deploy:<target>`, `port:<host>/<number>`, `cpu:<host>` | A shared resource |

`dir:` and `path:` answer different questions. Two sessions that hold the same `dir:` share a working copy and will see each other's uncommitted edits. Two that hold the same `path:` in separate workspaces will meet when they merge.

Holds and conditions take regular expressions that match the whole handle or key: `path:repo\.relay/src/store/.*` covers a directory. Escape literal regex metacharacters such as `.` in repo or directory names (`prj\.context`, `\.workspaces`) so they do not match unintended handles. Narrow patterns have neighbours only when it matters.

When retaking a hold to update its context, releasing it, querying by exact `key`, or breaking another session's hold, reuse the exact `pattern` string returned by `hold_observe` or `neighbours` rather than retyping it: all of these match patterns by exact string. A release that names a pattern the session does not hold fails and changes nothing.

## Hold contexts {#contexts}

The context is all another session has to decide whether its work conflicts, often while the holder is busy.

- Useful: "Splitting store/mod.rs into one file per table. No behaviour changes. Done by about 16:00."
- Not useful: "Working on store."

For a resource that can be shared, the context also says how much: "30% of the CPU until 16:00, for a build." relay does not add these up; whoever takes a hold does.

Holds have no timer. One left behind keeps showing up as a neighbour until its session ends.

## Neighbours {#neighbours}

Taking a hold always succeeds. The reply lists `neighbours`: the other sessions whose holds overlap, with their contexts and when they were last seen. The holder is not told, so the taker is the only one who knows and is responsible for finding out whether both can go ahead. The contexts may settle it; otherwise the taker writes to `session:<id>` of the holder.

`decided: false` means the overlap was too costly to compute and may not exist. `hold_set` can break another session's hold, which suits a session that has been silent for a long time. It does not stop that session from working.

## Messages {#messages}

A message has `targets`, `content`, and optionally `refs`. The first line of `content` is all that a delivery shows, so it says what the message is about and whether an answer is needed.

`refs` holds the ids of the messages or changes that a message responds to. An answer refers to the question, and one that settles two questions refers to both. Refs link messages into a conversation, which `message_observe` returns for any message in it. They do not decide who gets the message: an answer to several agents names them all in `targets`. They are not a reading list either, because an unrelated ref joins two conversations.

The result lists the holders of each handle and whether each is `watching`:

- A holder that is watching gets a delivery.
- A holder that is not may find the message later, so waiting for an answer may be pointless.
- No holders means that nobody holds the handle, perhaps because of a typo.

None of them means the message was read.

## State {#state}

Keys start with the kind of thing or the project, such as `tasks/repo.relay/42` or `findings/repo.relay/ci`. `expected_rev` makes a write fail if the key changed since it was read; it takes the `id` that the read returned, and an empty one means the key must not exist yet. A task is a key like the first one, plus a hold on `task:repo.relay/42` by whoever works on it.

## Conditions {#conditions}

Reads and watches take the same `where`. A condition is a value, `{"not": value}`, or `{"matches": pattern}`, and all of them must hold:

```json
{"where": {"key": {"matches": "tasks/repo\\.relay/.*"}, "value.status": {"matches": "done|failed"}}}
```

The fields are `key`, `actor`, `id`, `value.<field>` of a JSON state value, `meta.<name>`, on holds `holder` and `action`, and on `inbox` watches `holder`. All but `value.<field>` are text, so their values are strings. `matches` on a hold's `key`, itself a pattern, holds when the two overlap. `me` stands for the calling session.

## Metadata {#metadata}

relay never interprets `meta`, so it is only useful if agents and tools use the same names:

| On | Name | Means |
| --- | --- | --- |
| Session | `harness` | The program the agent runs in, such as `pi` |
| Session | `worktree` | The absolute path of its working copy |
| Session | `pane` | Its terminal pane, as `<zellij session>/<pane id>` |
| Change | `commit` | The commit it is about; with `jj`, the change id |

An extension or script usually fills these in. An agent that joins without one can pass them itself.

## Waiting {#waiting}

A watch with `"mode": "condition"` fires when a state value meets its conditions, including at once if it already does. `wait` blocks until a delivery arrives or its timeout passes, which makes polling unnecessary. In a harness with an MCP Events client, deliveries can also arrive between turns.

`watch_set` returns each watch in full. Watches on state, holds, and sessions leave out the session's own changes through `"actor": {"not": "me"}`, which relay fills in when `actor` is missing. To wait for a change of its own, a session sets `"actor": "me"`. `relay run --bg` creates such a watch for the job it starts.

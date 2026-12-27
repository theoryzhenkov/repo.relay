---
scope: L1
type: RFC
lifecycle: ephemeral
status: draft
summary: "Proposed v0.4 interface: one id and checked refs on every change, messages reduced to targets, refs and content, one `where` for reads and watches, neighbours instead of collisions, client metadata, and a clear refusal between versions."
depends:
  - docs/L0-relay#boundary@c9445b3b6e5b
  - docs/sessions/L1-sessions#joining@58c64b278141
  - docs/handles/L1-handles#holds@502223a78c21
  - docs/state/L1-state@aff621eda3b3
  - docs/messages/L1-messages@7c338d1be97a
  - docs/subscriptions/L1-subscriptions#watches@9ba013dea244
  - docs/interface/L1-interface#tools@d19097d02d4b
  - docs/topology/L1-topology#nodes@eef02187c5ee
  - docs/topology/L1-topology#sync@f18f6f3f0b79
---

# relay v0.4: fewer concepts

v0.3 has several ways to say the same thing: threads and causes, kinds and causes, a different filter for every read. This RFC replaces them with fields that mean the same everywhere. The rules below are what the L1 specs will say once it is accepted; until then those specs describe v0.3. The change breaks the v0.3 interface.

## Changes {#changes}

| ID | Sev. | Assertion |
| --- | --- | --- |
| change-id | MUST | Every change has an `id`. The entries of one message share an id; the id of any other change is its revision. |
| change-id-shown | MUST | Writes, reads, and deliveries return the id of every change they report. |
| change-fields | MUST | Every change is returned with its `id`, `actor`, `time`, `refs`, and `meta`, under those names. |
| change-set-by-relay | MUST | relay sets `id`, `actor`, and `time`; a request that supplies one is rejected. |
| refs-optional | MUST | Messages, state writes, and hold takes accept `refs`, a list of at most `limits.refs` ids, empty by default. |
| refs-checked | MUST | A write is rejected if a ref is not the id of a change that this node stores and the session may read. The error is the same in both cases. |
| refs-sync | MUST | Entries that arrive from another node are accepted whatever their refs. |
| refs-no-routing | MUST | refs never affect who receives a change. |

The limits are `limits.refs`, 8, and `limits.meta_bytes`, 1024.

`refs` holds the ids of the messages or changes that this one responds to. It replaces `cause`, which took any text, so no tool could rely on it. A ref can only name a change that already exists, so refs form a directed acyclic graph. relay records the links and does not say what they mean.

A ref can point at something a store no longer has, because retention pruned it, or does not have yet, because it is still syncing. Whoever draws the graph has to allow for both.

## Metadata {#metadata}

| ID | Sev. | Assertion |
| --- | --- | --- |
| meta-where | MUST | `join`, messages, state writes, and hold takes accept `meta`, a map of names to strings of at most `limits.meta_bytes` bytes in total, empty by default. |
| meta-opaque | MUST | relay stores, syncs, and returns `meta` and never acts on it, except to evaluate conditions that name it. |
| meta-session | MUST | A session's `meta` ends with the session. Joining again with `meta` replaces it, and without `meta` keeps it. |
| meta-separate | MUST | relay never copies a session's `meta` to its changes. |

A session's `meta` says where and what it is: its harness, model, worktree, or terminal pane. A change's `meta` holds what varies from one change to the next, such as the commit. Readers find the rest through `actor`.

A client can fill in both from the user's own script. relay cannot, because it runs no commands and does not know the agent's directory. The values are the writer's claim, unlike `actor` and `time`, and every node that may read the change gets a copy, so secrets do not belong there.

## Messages {#messages}

| ID | Sev. | Assertion |
| --- | --- | --- |
| msg-fields | MUST | A message is `targets`, `refs`, `content`, and `meta`; it has no thread, kind, or summary. |
| msg-targets-required | MUST | Every message names one or more handles in `targets`, and goes to those handles only. |
| msg-first-line | MUST | `content` is not blank. A delivery shows its first non-blank line, cut to `limits.summary_bytes`. |
| msg-conversation | MUST | `message_observe` with `conversation: <id>` returns every message connected to that one by refs between messages, in either direction, that the session may read. |
| result-holders | MUST | The send result lists, for each target, its holders and whether each is `watching`: whether one of its watches matches the message. |

A reply is a message with refs. One that answers two conversations joins them. Refs to other changes, such as a state write, do not connect conversations, or everything said about one task would become one conversation.

The holder list replaces `watched`, `stored`, and `unheld`. An empty list means that nobody holds the handle. With several holders it also shows which of them will be notified, which one status could not.

## Conditions {#conditions}

| ID | Sev. | Assertion |
| --- | --- | --- |
| where-form | MUST | `where` maps field names to conditions, and a change matches when all of them hold. |
| where-operators | MUST | A condition is a value the field must equal, `{"not": <value>}`, or `{"matches": <pattern>}`. |
| where-pattern | MUST | `matches` uses the pattern language and limits of holds, and must match the whole string. On a hold's `key` it holds when the two patterns overlap. |
| where-absent | MUST | A field that is absent fails equality and `matches`, and satisfies `not`. |
| where-fields | MUST | Conditions apply to `collection`, which takes only a plain value; to `key`, `actor`, and `id`; to `holder` and `action` on holds; to `value.<field>` for top-level fields of a JSON state value; and to `meta.<field>` everywhere. An unknown field is rejected. |
| where-me | MUST | In `actor` and `holder`, `me` stands for the calling session. |
| where-reads | MUST | `session_observe`, `hold_observe`, `state_observe`, and `message_observe` take the same `where`, without `collection`, and relay adds no conditions to it. |

`matches` also covers "or" within a field: `{"value.status": {"matches": "done|failed"}}`. There is no "or" across fields, no counting, and no comparison of numbers; an agent that needs one of two things creates two watches.

## Watches {#watches}

| ID | Sev. | Assertion |
| --- | --- | --- |
| watch-where | MUST | A watch is a `where`, a `mode`, and `once`. Its `where` must name one `collection` and have a condition on `key`. |
| watch-default-actor | MUST | If the `where` of a watch on sessions, holds, or state has no condition on `actor`, relay adds `{"not": "me"}`. |
| watch-default-mode | MUST | `mode` defaults to `stream`, and `once` to false. |
| watch-returned | MUST | `watch_set` and `watch_observe` return each watch in full, including the values relay filled in, in the form that `watch_set` accepts. |
| watch-no-hidden | MUST | A change that matches the returned watch is delivered according to its `mode` and `once`; only read scope can keep it back. |

An agent asks for changes to tasks:

```json
{"where": {"collection": "state", "key": {"matches": "tasks/.*"}}}
```

and relay answers with the watch it created:

```json
{"watch": "5f0c1b2a9d3e",
 "where": {"collection": "state", "key": {"matches": "tasks/.*"}, "actor": {"not": "me"}},
 "mode": "stream", "once": false}
```

In v0.3 a session's own changes were left out by a rule that the agent could not see or change. Now it is a condition in the reply. `"actor": "me"` hears only the session's own changes, such as a job it started with `relay run`, and `"actor": {"matches": ".*"}` hears everyone's. Watches on `inbox` get no such condition, because a message a session sends to itself is meant to arrive.

`collection` and `key` have no default: leaving them out would mean every change in the mesh.

## Sessions and holds {#sessions-holds}

| ID | Sev. | Assertion |
| --- | --- | --- |
| join-summary | MUST | `join` takes one free-text `summary`; there is no `status`. |
| hold-neighbours | MUST | A take returns `neighbours`, with the content that `collisions` has in v0.3. |

An overlap is not a conflict. Two sessions that each hold `cpu:astra` for 30% of the machine are neighbours, and only their contexts say whether they fit together. relay still computes overlaps, because comparing patterns by eye is unreliable, and returns them with the take, because two sessions that look first and take afterwards can miss each other.

## Versions in a mesh {#versions}

| ID | Sev. | Assertion |
| --- | --- | --- |
| version-equal | MUST | Every release has a sync version, and a node and hub exchange entries only if theirs are equal. |
| version-first | MUST | Neither side stores an entry from the other, or sends it one, before it knows that the versions are equal. |
| version-refusal | MUST | On a mismatch the node and the hub each log an error that names both releases, as far as the other side reveals its own, and says which side to update. |
| version-old-node | MUST | A v0.3 node gets the hub's refusal as an error in the form v0.3 logs. |
| version-alone | MUST | A refused node works on alone, keeps its unsent entries, and goes on trying, so it recovers without a restart once the other side is updated. |
| incomplete-reason | MUST | Every result with `complete: false` says why in `incomplete`, whether the cause is the version, an unreachable hub, a revoked credential, or a refused entry. |

An operator reads the log, but an agent sees only results. In v0.3 it learned that something was missing and not what, so a machine left behind by an update looked like one that was briefly offline. A mismatch now reads like this in every reply:

```json
{"complete": false,
 "incomplete": "version mismatch: this node runs relay 0.4.0, its hub 0.3 or older; update relay on the hub"}
```

Patch releases keep the sync version, so machines need the same one only when the exchange itself changes.

## Unchanged {#unchanged}

Holds never block and nobody is told about a take. State keeps its keys, its one-line summary, `expected_rev`, and deletion. Watch modes, `since`, the delivery queue, tokens, and `relay run` stay as they are, and so does sync between equal versions.

## What it replaces {#replaces}

| v0.3 | v0.4 |
| --- | --- |
| Message `to`, `body`, `from`, `at` | `targets`, `content`, `actor`, `time` |
| `cause` | `refs` |
| `thread` | `refs`, read with `conversation` |
| `kind` | Nothing; a question says so in its first line |
| Message `summary` | First line of `content` |
| `watched`, `stored`, `unheld` | `holders`, each with `watching` |
| `collisions` | `neighbours` |
| Session `summary` and `status` | `summary` |
| `complete: false` without a reason | `incomplete` gives the reason |
| Watch `collection` and `pattern` | Conditions in `where` |
| The rule against hearing one's own changes | `"actor": {"not": "me"}`, shown in the reply |
| `prefix`, `handle`, `session`, and `pattern` on reads | `where` |

Two things are lost. An agent can no longer filter its inbox for questions, and replying to a conversation no longer reaches its other participants without naming them.

## Compatibility {#compatibility}

| ID | Sev. | Assertion |
| --- | --- | --- |
| compat-store | MUST | A v0.4 node opens a v0.3 store and keeps its sessions, holds, state, messages, and watches. |

Old messages keep their text, with the summary as first line. A message's cause becomes its ref; one in a thread without a cause gets a ref to the message before it, so that the thread stays one conversation. Old watches become a `where`. The machines of one mesh have to be updated together; until then they refuse each other as described [above](#versions).

The coordination docs and skill in `playbook/` and any script that calls `relay send` or `relay watch` need changes.

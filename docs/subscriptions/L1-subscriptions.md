---
scope: L1
summary: "Conditions shared by reads and watches, watch modes and defaults, and the per-session delivery queue."
depends:
  - docs/state/L1-state#change-log@08d94c81af9e
  - docs/state/L1-state#changes@c67e751b4ecf
  - docs/handles/L1-handles#patterns@f17da799af36
  - docs/sessions/L1-sessions#joining@dd873c9edc3e
  - docs/sessions/L1-sessions#tokens@e9d3e0d8bac7
code:
  - src/store/conditions.rs
  - src/store/watches.rs
  - src/store/deliveries.rs
  - tests/conditions.rs
  - tests/watches.rs
---

# Subscriptions

A watch is a session's request to hear about changes that match its conditions. Matches enter the session's delivery queue, and relay hands each delivery to the session once, through whichever channel reaches it first. relay decides what matches; the client hosting the agent decides whether a delivery starts a turn, joins the current one, or waits.

## Conditions {#conditions}

| ID | Sev. | Assertion |
| --- | --- | --- |
| where-form | MUST | `where` maps field names to conditions, and a change matches when all of them hold. |
| where-operators | MUST | Every field is a set of values: usually one, none when the field is absent, and several for the `key` and `holder` of a message. A `value.<field>` is one value, even when it is an array. A plain value holds when the set contains it, `{"not": <value>}` when the set does not contain it, and `{"matches": <pattern>}` when at least one member matches the pattern. |
| where-pattern | MUST | `matches` uses the [pattern language and limits](../handles/L1-handles.md#patterns) of holds and must match the whole string. On a hold's `key`, which is a pattern itself, it holds when the two overlap. |
| where-absent | MUST | A field that is absent is the empty set: it fails equality and `matches`, and satisfies `not`. |
| where-fields | MUST | Conditions apply to `collection`, which takes only a plain value; to `key`, `actor`, and `id`; to `holder` and `action` on holds; to `holder` on `inbox` watches; to `value.<field>` for top-level fields of a JSON state value; and to `meta.<field>` everywhere. An unknown field is rejected, and so is a value that is not text for any field but `value.<field>`. |
| where-me | MUST | In `actor` and `holder`, `me` stands for the calling session. |
| where-reads | MUST | `session_observe`, `hold_observe`, `state_observe`, and `message_observe` take the same `where`, without `collection`, and relay adds no conditions to it. |

Collections are `session`, `hold`, `state`, and `inbox`. A key is the session's id, the hold's pattern, the state key, or the set of handles a message went to. On `inbox` watches, `holder` is the sessions that hold any of those handles at the time relay matches the message against the watch: when the message arrives, or when a watch with `since` is created. The change log has the earlier holds, but watches do not use them: a session that has just taken a hold can read back what was said to it before. It is meant to be used with `"me"`. `matches` also covers "or" within a field: `{"value.status": {"matches": "done|failed"}}`. Conditions stop there on purpose: "or" across fields, joins across keys, counts, comparisons of numbers, and time windows belong to the watcher or to an orchestrator reading the change log. An agent that needs one of two things creates two watches.

## Watches {#watches}

| ID | Sev. | Assertion |
| --- | --- | --- |
| watch-owner | MUST | A watch belongs to the session that created it and ends when cancelled, when that session ends, or after its first delivery if it is `once`. |
| watch-where | MUST | A watch is a `where`, a `mode`, and `once`. Its `where` must name one `collection` and have a condition on `key` or, for `hold` and `inbox`, on `holder`. |
| watch-default-actor | MUST | If the `where` of a watch on sessions, holds, or state has no condition on `actor`, relay adds `{"not": "me"}`. |
| watch-default-mode | MUST | `mode` defaults to `stream`, and `once` to false. |
| watch-returned | MUST | `watch_set` and `watch_observe` return each watch in full, including the values relay filled in, in the form that `watch_set` accepts, plus its id. |
| watch-modes | MUST | A watch is `stream` (every match), `state` (the latest match per key), or `condition` (fires when one key's current value meets the conditions). Watches on `inbox` allow only `stream` (with or without `once`). |
| watch-condition-now | MUST | A `condition` watch whose conditions already hold when it is created fires immediately. |
| watch-since | MUST | A watch created with `since: <position>` matches every entry the node stored after that position. |
| watch-no-hidden | MUST | A change that matches the returned watch is delivered according to its `mode` and `once`; only read scope can keep it back. |
| watch-scope | MUST | A watch delivers only entries within the session's read scope. |
| watch-no-policy | MUST | A watch has no priority, urgency, trust, or wake setting. |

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

Any default is visible in that reply, so an agent need not know it beforehand. A session's own changes are left out because the response to its request already told it, and an agent that reacts to its own writes can go on for ever. `"actor": "me"` hears only the session's own changes, such as a job it started with `relay run`, and `"actor": {"matches": ".*"}` hears everyone's. Watches on `inbox` get no such condition unless they ask for it, as the one that `join` creates does: a message that a session sends to a handle it follows on purpose is meant to arrive. `collection` and `key` (or `holder` on `hold` and `inbox`) have no default: leaving them out would mean every change in the mesh.

Typical watches: a newly joined session already receives messages to anything it holds and notices when one of its holds is broken ([joining](../sessions/L1-sessions.md#joining)). To follow a handle without holding it, it creates a watch on `inbox` with that `key`. An agent blocked on another task sets a `once` `condition` watch on `state` key `tasks/repo.relay/41` with `value.status` equal to `done`. An agent that read `api-schema/repo.relay` at position 18233 sets a `state` watch with `since: 18233`, so no update between the read and the watch is lost. An agent waiting for a deploy to finish sets a `once` watch on `hold` whose key matches the other session's pattern, with `action` not equal to `take`, which covers a release and a break alike.

## Delivery queue {#delivery}

| ID | Sev. | Assertion |
| --- | --- | --- |
| queue-session | MUST | A change that arrives produces at most one delivery per local session, with a unique delivery id, listing every watch of that session that matched. A new watch that reads past entries (`since`, or a `condition` already true) may produce a separate delivery for a change the session was already told about. |
| queue-coalesce | MUST | When a `state` watch matches a newer change for a key, it removes itself from any undelivered delivery for that key; an undelivered delivery with no watches left is removed. |
| queue-once | MUST | Once any channel hands a delivery out, no other channel hands it out again. |
| queue-replay | MUST | An Events client resuming from its cursor receives the deliveries after that cursor again, with the same delivery ids. |
| queue-payload | MUST | A delivery carries the matching `watches` (list of watch ids), `collection`, `key` (for a message, its list of targets), `change` id, `actor`, and a line of at most `limits.summary_bytes` bytes, never a full value or message. |
| queue-gap | MUST | When retention prunes entries a `stream` watch has not received, the queue gets one gap delivery with the number missed; `state` and `condition` watches receive the current value instead. |
| queue-no-wake | MUST | relay never starts a turn, runs a command, or calls a webhook to deliver. |

A session receives deliveries through four channels ([interface](../interface/L1-interface.md#channels)): the `relay.delivery` event over Events poll or push, deliveries attached to its next relay tool response, the `wait` tool, and stderr of `relay` CLI commands run with its credential. A harness with Events support gets them pushed; one without sees them on its next relay call.

Waking an idle or closed agent belongs to the client that hosts it. An orchestrator that can resume sessions consumes `relay.delivery` on their behalf and decides when a delivery is worth a turn.

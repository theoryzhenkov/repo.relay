---
scope: L1
summary: "Watches: recipient-owned regex selectors over the change log with stream, state, and condition modes, feeding a per-session delivery queue that hands each delivery out once."
depends:
  - docs/state/L1-state#change-log@726bb90f3573
  - docs/handles/L1-handles#patterns@e25fc9ae7127
  - docs/sessions/L1-sessions#joining@58c64b278141
  - docs/sessions/L1-sessions#tokens@e9d3e0d8bac7
---

# Subscriptions

A watch is a session's request to hear about changes that match a selector. Matches enter the session's delivery queue, and relay hands each delivery to the session once, through whichever channel reaches it first. relay decides what matches; the client hosting the agent decides whether a delivery starts a turn, joins the current one, or waits.

## Watches {#watches}

| ID | Sev. | Assertion |
| --- | --- | --- |
| watch-owner | MUST | A watch belongs to the session that created it and ends when cancelled, when that session ends, or after its first delivery if it is `once`. |
| watch-selector | MUST | A selector names a collection, a pattern over keys, and optional equality conditions on top-level fields of the entry's content. |
| watch-match | MUST | A watch matches an entry whose key its pattern matches; for `hold` entries, whose keys are patterns, it matches when the two patterns overlap. |
| watch-modes | MUST | A watch is `stream` (every match), `state` (the latest match per key), or `condition` (fires when one key's current value meets the conditions). |
| watch-condition-now | MUST | A `condition` watch whose conditions already hold when it is created fires immediately. |
| watch-since | MUST | A watch created with `since: <position>` matches every entry the node stored after that position. |
| watch-own | MUST | A watch never delivers changes made by the watching session, except messages addressed to that session. |
| watch-scope | MUST | A watch delivers only entries within the session's read scope. |
| watch-no-policy | MUST | A watch has no priority, urgency, trust, or wake setting. |

Collections are `session`, `hold`, `state`, and `inbox`. Selectors stop at patterns and equality on purpose: joins across keys, counts, and time windows belong to the watcher or to an orchestrator reading the change log. A session's own changes are left out because the response to its request already told it; a message it addressed to itself is a note to self and arrives like any other.

Typical watches: a session listening to its name keeps a `stream` watch on `inbox` with pattern `@nora`. An agent blocked on another task sets a `once` `condition` watch on `state` key `tasks/repo.relay/41` with `status = done`. An agent that read `api-schema/repo.relay` at position 18233 sets a `state` watch with `since: 18233`, so no update between the read and the watch is lost. An agent waiting for a deploy to finish sets a `once` `stream` watch on `hold` with the other session's pattern and continues when the release arrives.

## Delivery queue {#delivery}

| ID | Sev. | Assertion |
| --- | --- | --- |
| queue-session | MUST | Each match becomes a delivery in the watching session's queue with a unique delivery id. |
| queue-coalesce | MUST | For a `state` watch, an undelivered delivery for a key is replaced by a newer one for the same key. |
| queue-once | MUST | Once any channel hands a delivery out, no other channel hands it out again. |
| queue-replay | MUST | An Events client resuming from its cursor receives the deliveries after that cursor again, with the same delivery ids. |
| queue-payload | MUST | A delivery carries the watch id, collection, key, revision, actor, and a summary of at most `limits.summary_bytes` bytes, never a full value or message body. |
| queue-gap | MUST | When retention prunes entries a `stream` watch has not received, the queue gets one gap delivery with the number missed; `state` and `condition` watches receive the current value instead. |
| queue-no-wake | MUST | relay never starts a turn, runs a command, or calls a webhook to deliver. |

A session receives deliveries through four channels ([interface](../interface/L1-interface.md#channels)): the `relay.delivery` event over Events poll or push, deliveries attached to its next relay tool response, the `wait` tool, and stderr of `relay` CLI commands run with its credential. A harness with Events support gets them pushed; one without sees them on its next relay call.

Waking an idle or closed agent belongs to the client that hosts it. An orchestrator that can resume sessions consumes `relay.delivery` on their behalf and decides when a delivery is worth a turn.

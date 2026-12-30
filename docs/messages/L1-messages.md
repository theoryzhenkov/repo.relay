---
scope: L1
summary: "Messages posted to handles: durable inboxes, conversations linked by refs, and the per-target send result."
depends:
  - docs/handles/L1-handles#handles@2452372043cc
  - docs/handles/L1-handles#patterns@f17da799af36
  - docs/subscriptions/L1-subscriptions#watches@81856ccec4e3
  - docs/state/L1-state#changes@c67e751b4ecf
code:
  - src/store/messages.rs
  - tests/messages.rs
---

# Messages

A message is posted to handles and appears in the inbox of each, whether or not anyone holds or watches it. The sender is always the posting session. The send result says exactly what happened, so a sender never mistakes stored for seen.

## Sending {#sending}

| ID | Sev. | Assertion |
| --- | --- | --- |
| msg-fields | MUST | A message is `targets`, `content`, and optionally [`refs`](../state/L1-state.md#changes) and [`meta`](../state/L1-state.md#metadata). |
| msg-targets | MUST | Every message names one or more handles in `targets`, never patterns, and goes to those handles only. |
| msg-inbox | MUST | A message is stored as one change log entry in collection `inbox` carrying all of its `targets`; sending requires write scope on every target. |
| msg-sender | MUST | The sender is the acting session; no request field can set it. |
| msg-first-line | MUST | `content` is not blank. A delivery shows its first non-blank line, cut to `limits.summary_bytes`. |
| msg-no-priority | MUST | Messages carry no priority or urgency; how one reaches a recipient depends only on the recipient's watches. |
| msg-no-proxy | MUST | relay never posts a message on a session's behalf. |

A handle's holders are the sessions holding a pattern that matches it. A sender that wants an answer says so in the first line, which is all a delivery shows.

## Send result {#send-result}

| ID | Sev. | Assertion |
| --- | --- | --- |
| result-holders | MUST | The send result lists, for each target, its holders and whether each is `watching`: whether one of its watches matches the message. |
| result-no-read-claim | MUST | relay reports a message as read only after a recipient has read it. |

The result describes what the sender's node knows, and is marked incomplete while that node is [offline](../topology/L1-topology.md#sync). An empty list means that nobody holds the handle. `watching` means a delivery is or will be queued at the recipient's node, not that a model has read it; the recipient's client decides when that happens. `read_by` is local to a node: it lists only the readers on the node asked, so it can omit a reader elsewhere but never names one that did not read.

## Reading {#reading}

| ID | Sev. | Assertion |
| --- | --- | --- |
| read-scope | MUST | Reading returns only messages with at least one target in the session's read scope, and messages it sent; a returned message shows all of its `targets`. |
| read-select | MUST | `message_observe` takes a `where` with a condition on `key`, or a `conversation`. |
| msg-conversation | MUST | `conversation: <id>` returns the message with that id and every message connected to it by refs between messages, in either direction. |
| read-per-session | MUST | Reading marks a message read for the reader only. |

A reply is a message with refs, and one that answers two conversations joins them. Refs to other changes, such as a state write, do not connect conversations, or everything said about one task would become one conversation. Reading needs a key or a conversation because it marks what it returns as read. A condition on `key` matches any of a message's targets. A session with a narrow scope, or a node with one, gets a message if it may read any target, and then sees all of them.

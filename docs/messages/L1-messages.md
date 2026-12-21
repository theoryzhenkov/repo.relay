---
scope: L1
summary: "Messages posted to handles: durable inboxes, threads and asks, sender fixed by credential, no priority, and a truthful per-target send result."
depends:
  - docs/handles/L1-handles#handles@2452372043cc
  - docs/handles/L1-handles#patterns@e25fc9ae7127
  - docs/subscriptions/L1-subscriptions#watches@9ba013dea244
---

# Messages

A message is posted to handles and stored in each handle's inbox whether or not anyone holds or watches it. The sender is always the posting session. The send result says exactly what happened, so a sender never mistakes stored for seen.

## Sending {#sending}

| ID | Sev. | Assertion |
| --- | --- | --- |
| msg-targets | MUST | A message targets one or more handles, never patterns, or an existing thread. |
| msg-inbox | MUST | A message is stored in each target's inbox as a change log entry in collection `inbox` keyed by the handle. |
| msg-sender | MUST | The sender is the acting session; no request field can set it. |
| msg-summary | MUST | Every message carries a one-line summary of at most `limits.summary_bytes` bytes, written by the sender; a message without one, or with a longer one, is rejected. |
| msg-kinds | MUST | A message is a `message`, an `ask` (the sender expects a reply), or a `reply`. |
| msg-thread | MUST | Every message belongs to a thread; a reply to a thread goes to the inboxes of the thread's other participants. |
| msg-no-priority | MUST | Messages carry no priority or urgency; how one reaches a recipient depends only on the recipient's watches. |
| msg-no-proxy | MUST | relay never posts a message on a session's behalf. |

A handle's holders are the sessions holding a pattern that matches it. An ask's sender usually also sets a `once` stream watch on the thread, so the reply reaches it ([subscriptions](../subscriptions/L1-subscriptions.md#watches)).

## Send result {#send-result}

| ID | Sev. | Assertion |
| --- | --- | --- |
| result-targets | MUST | The send result gives each target's holders and one status: `watched` (a holder watches the inbox), `stored` (held, nobody watching), or `unheld` (nobody holds it). |
| result-no-read-claim | MUST | relay reports a message as read only after a recipient has read it. |

The result describes what the sender's node knows, and is marked incomplete while that node is [offline](../topology/L1-topology.md#sync). `watched` means a delivery is or will be queued at the recipient's node, not that a model has read it; the recipient's client decides when that happens. `read_by` is local to a node: it lists only the readers on the node asked, so it can omit a reader elsewhere but never names one that did not read.

## Reading {#reading}

| ID | Sev. | Assertion |
| --- | --- | --- |
| read-scope | MUST | Reading an inbox or thread requires read scope on it. |
| read-per-session | MUST | Reading marks a message read for the reader only. |

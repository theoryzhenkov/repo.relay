---
scope: L1
summary: "Handles and holds: string addresses, regex patterns, required hold contexts, and how a take always succeeds and returns its neighbours."
depends:
  - docs/sessions/L1-sessions#joining@d0b56f14e6da
  - docs/sessions/L1-sessions#tokens@e9d3e0d8bac7
code:
  - src/pattern.rs
  - src/store/holds.rs
  - tests/holds.rs
---

# Handles

A handle is an address: a session such as `session:frivolous-young-martin`, a role such as `@release-lead`, a responsibility such as `task:42`, a file such as `path:repo.relay/src/hub.rs`, or a resource such as `deploy:tars`. relay gives handles no meaning. A hold is a session's statement that it is working on every handle a pattern matches, with a context saying why. Taking a hold always succeeds and returns the other sessions' overlapping holds, and coordinating with them is the taker's job.

## Handles {#handles}

| ID | Sev. | Assertion |
| --- | --- | --- |
| handle-string | MUST | A handle is a string of at most `limits.handle_bytes` bytes, and relay interprets no part of it. |
| handle-implicit | MUST | A handle exists as soon as it is held or addressed; there is no creation step. |
| handle-session | MUST | Every session holds `session:<id>` for its whole life; that hold cannot be released or broken. |

Naming is convention: `@<name>` for a person or a role, `task:<id>` for whoever works on a task, `path:<repo>/<file>` with the repository named the same in every clone, `dir:<host>/<path>` for a working directory, `deploy:<target>`, `host:<host>/<resource>` for something of a machine, such as `host:astra/cpu`. A session needs no chosen name, because its id is one. Working copies need nothing more: a session working in a directory holds its `dir:` handle, and before editing an area it holds the matching `path:` pattern.

## Patterns {#patterns}

| ID | Sev. | Assertion |
| --- | --- | --- |
| pattern-regex | MUST | A pattern is a regular expression that must match a whole string; a hold covers exactly the handles its pattern matches. |
| pattern-regular | MUST | Patterns using backreferences, lookaround, or word boundaries are rejected. |
| pattern-size | MUST | Patterns longer than `holds.pattern_max_bytes` are rejected. |
| pattern-complexity | MUST | Patterns that compile to an automaton larger than `holds.pattern_max_dfa_bytes` are rejected. |
| pattern-overlap | MUST | Two patterns overlap when at least one string matches both, and relay decides this exactly unless the comparison reaches its limit. |
| pattern-work | MUST | A comparison of two patterns stops at `holds.pattern_max_product_states` states and is then undecided: it counts as an overlap, and never as one pattern lying inside another. |

relay decides overlap by walking both patterns' automata together; the walk yields an example string both match. The cost can reach the product of their sizes, which short patterns with large repeat counts make huge, so the walk has a limit. Ordinary patterns stay far below it, and an undecided comparison errs towards reporting a neighbour and refusing a scope. A literal such as `deploy:tars` covers only itself, so a hold meant to cover what lies below it says so: `deploy:tars(/.*)?`. [Conditions](../subscriptions/L1-subscriptions.md#conditions) and token scopes use the same patterns.

## Holds {#holds}

| ID | Sev. | Assertion |
| --- | --- | --- |
| hold-context | MUST | Every hold carries a context of 1 to `holds.context_max_bytes` bytes, written by the taker, except a session's hold on its own `session:<id>` handle, whose context relay writes. |
| hold-take | MUST | Taking a hold always succeeds. |
| hold-neighbours | MUST | A take returns `neighbours`: each other session holding a pattern that overlaps a new one, with its id, handles, summary, and `last_seen`, and each overlapping hold's pattern, context, take time, `refs`, `meta`, whether the overlap was `decided`, and an example handle both cover. The example is left out when the overlap is undecided or the example is longer than `limits.handle_bytes`. |
| hold-complete | MUST | The reply to a take says whether its neighbours are complete, which they are only when the node was [connected and caught up](../topology/L1-topology.md#sync). Complete neighbours still leave out holds outside the node's scope. |
| hold-retake | MUST | Taking a pattern the session already holds replaces its context, `refs`, and `meta` and returns the current neighbours. |
| hold-no-notify | MUST | relay tells no other session about a take. |
| hold-release | MUST | A release names a pattern and ends only the caller's hold with that exact pattern. If any pattern in a release list is not held by the caller, the call fails and changes nothing. |
| hold-break | MUST | A session with write scope can end another session's hold by naming that session and the pattern; the reply carries the broken hold's context. |
| hold-no-expiry | MUST | Holds never expire on a timer; they end when released, broken, or when the holding session ends. |
| hold-logged | MUST | Every take, release, and break is a change log entry in collection `hold`, keyed by the pattern and naming the actor. |
| hold-no-watch | MUST | Taking a hold creates no watch. |
| hold-no-transfer | MUST | There is no transfer operation. |

The context says why the session holds the pattern, what it intends, and when it expects to release. Being neighbours is not a conflict: two sessions that each hold `host:astra/cpu` for 30% of the machine may fit together, and only their contexts say so. The taker is responsible for finding out: it reads the other holders' contexts and decides whether to message them, wait, narrow its own hold, or go ahead. Existing holders hear from the taker, or see the overlap when they look. relay enforces nothing, so a second session can hold `@release-lead`; it learns about the first when it takes the handle, and if it keeps it, messages to `@release-lead` reach both. A holder that goes silent keeps its holds, and its `last_seen` among the neighbours tells the next agent whether breaking them is reasonable.

relay computes overlaps itself because comparing patterns by eye is unreliable. It returns them with the take because two sessions that look first and take afterwards can miss each other.

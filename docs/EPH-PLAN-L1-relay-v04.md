---
scope: L1
type: PLAN
lifecycle: ephemeral
status: in-progress
summary: "Move relay from v0.3 to the v0.4 specs: checked refs and metadata on every change, one `where` for reads and watches, smaller messages, refusal between sync versions, a store file per format, and cleanup of old jobs."
depends:
  - docs/L0-relay#boundary@c9445b3b6e5b
  - docs/sessions/L1-sessions@3a5649107318
  - docs/handles/L1-handles@e8dba3da335b
  - docs/state/L1-state@2a488c521146
  - docs/messages/L1-messages@0384a2713c0c
  - docs/subscriptions/L1-subscriptions@0aeee19547b7
  - docs/interface/L1-interface@9f2b6ab55d9e
  - docs/topology/L1-topology@44f03857a111
  - docs/jobs/L1-jobs#run@8f7cf87d4550
satisfies:
  - docs/handles/L1-handles#hold-neighbours
  - docs/handles/L1-handles#hold-complete
  - docs/handles/L1-handles#hold-retake
  - docs/interface/L1-interface#events-small
  - docs/interface/L1-interface#cli-where
  - docs/interface/L1-interface#cli-version
  - docs/jobs/L1-jobs#run-prune
  - docs/jobs/L1-jobs#run-prune-running
  - docs/jobs/L1-jobs#run-prune-quiet
  - docs/messages/L1-messages#msg-fields
  - docs/messages/L1-messages#msg-targets
  - docs/messages/L1-messages#msg-first-line
  - docs/messages/L1-messages#result-holders
  - docs/messages/L1-messages#read-scope
  - docs/messages/L1-messages#read-select
  - docs/messages/L1-messages#msg-conversation
  - docs/sessions/L1-sessions#join-records
  - docs/sessions/L1-sessions#join-meta
  - docs/state/L1-state#state-rev
  - docs/state/L1-state#log-fields
  - docs/state/L1-state#change-id
  - docs/state/L1-state#change-id-shown
  - docs/state/L1-state#change-fields
  - docs/state/L1-state#change-set-by-relay
  - docs/state/L1-state#refs-optional
  - docs/state/L1-state#refs-checked
  - docs/state/L1-state#refs-sync
  - docs/state/L1-state#refs-no-routing
  - docs/state/L1-state#meta-where
  - docs/state/L1-state#meta-opaque
  - docs/state/L1-state#meta-separate
  - docs/subscriptions/L1-subscriptions#where-form
  - docs/subscriptions/L1-subscriptions#where-operators
  - docs/subscriptions/L1-subscriptions#where-pattern
  - docs/subscriptions/L1-subscriptions#where-absent
  - docs/subscriptions/L1-subscriptions#where-fields
  - docs/subscriptions/L1-subscriptions#where-me
  - docs/subscriptions/L1-subscriptions#where-reads
  - docs/subscriptions/L1-subscriptions#watch-where
  - docs/subscriptions/L1-subscriptions#watch-default-actor
  - docs/subscriptions/L1-subscriptions#watch-default-mode
  - docs/subscriptions/L1-subscriptions#watch-returned
  - docs/subscriptions/L1-subscriptions#watch-no-hidden
  - docs/subscriptions/L1-subscriptions#queue-payload
  - docs/topology/L1-topology#sync-complete
  - docs/topology/L1-topology#sync-incomplete
  - docs/topology/L1-topology#version-equal
  - docs/topology/L1-topology#version-first
  - docs/topology/L1-topology#version-refusal
  - docs/topology/L1-topology#version-old-node
  - docs/topology/L1-topology#version-alone
  - docs/topology/L1-topology#version-store
  - docs/topology/L1-topology#version-token
  - docs/topology/L1-topology#retention-prune
---

# Plan: relay v0.4

This plan takes the code from v0.3 to these specs. v0.4 replaces overlapping concepts with fields that mean the same everywhere, and it makes a version mismatch in a mesh visible. It breaks every MCP tool that sends, reads, or watches, and the exchange between node and hub, so it ships as one release. `satisfies` lists the assertions that are new or whose text changed; all others must keep passing.

## What changes for callers {#replaces}

| v0.3 | v0.4 |
| --- | --- |
| Message `to`, `body`, `from`, `at` | `targets`, `content`, `actor`, `time` |
| `cause` | `refs`, checked |
| `thread` | `refs`, read with `conversation` |
| `kind` | Nothing; a question says so in its first line |
| Message `summary` | First line of `content` |
| `watched`, `stored`, `unheld` | `holders`, each with `watching` |
| `collisions` | `neighbours` |
| Session `summary` and `status` | `summary` |
| Watch `collection`, `pattern`, and `where` | Conditions in `where`; state fields become `value.<field>` |
| The rule against hearing one's own changes | `"actor": {"not": "me"}`, shown in the reply |
| `prefix`, `handle`, `session`, and `pattern` on reads | `where` |
| `rev` in replies | `id` |
| `relay.db` | `relay-4.db`, which starts empty |
| `complete: false` without a reason | `incomplete` gives the reason |

Two things are lost. An agent can no longer filter its inbox for questions, and answering a conversation no longer reaches its other participants without naming them.

## Phase 1: changes and the store {#phase-1}

Give every entry `refs` and `meta`, replace `cause`, and return `id`, `actor`, and `time` under those names. Add `limits.refs = 8` and `limits.meta_bytes = 1024` to the shipped configuration. Check refs when a session writes, never when an entry arrives by sync.

Name the store `relay-4.db` and remove the code that moves the v0.2 database aside. Nothing is imported from v0.3: its store holds little that outlives a few weeks. When the file is new and the state directory has a `token`, register that token instead of minting one, so harness configurations keep working and v0.3 can still be started on its own file.

## Phase 2: conditions {#phase-2}

Write one evaluator for `where` and use it for the four reads, for routing to watches, and for `watching`. Reads must not load every entry to filter it: turn an equality or literal prefix on `key` into a query, and evaluate the rest on what that returns. Patterns keep their limits, and one `where` has at most one condition per field, so its cost is bounded.

Then rebuild `watch_set` and `watch_observe` around it, with the defaults filled in before the watch is stored. A test sends every returned watch back and expects the same watch.

## Phase 3: messages, sessions, and holds {#phase-3}

Rebuild `message_send` and `message_observe`, including `conversation`, which follows refs in both directions and needs an index from a change to those that refer to it. Merge the session fields, add its `meta`, and rename collisions. Tool descriptions say what a field is for in one sentence; `refs` reads "Ids of the messages or changes this responds to".

## Phase 4: versions {#phase-4}

Nodes exchange entries at a new path, with the sync version and release in every request and reply. A v0.3 hub does not have that path and answers 404 before it stores anything, which the node reports as "0.3 or older". The hub keeps the old path only to answer v0.3 nodes with the refusal, which they log. Replies to agents carry the link's trouble as `incomplete`.

Test four pairs: both v0.4, v0.4 with another sync version, a v0.4 node with the released v0.3.0 hub, and the released v0.3.0 node with a v0.4 hub. In the last three, check that neither store gained an entry, and that updating the older side brings them back together without restarting the other.

## Phase 5: command line {#phase-5}

Add `--where`, move `send`, `messages`, `watch`, `hold`, and `state` to the new fields, and add the release warning. `relay run` publishes and reports as before, and its warning must not delay the command.

Let the helper process of `relay run` delete old finished jobs after it has published an end and told the owner. Add `jobs.keep = "30d"` and `jobs.keep_bytes = 5242880`, about a thousand jobs with full output, to the shipped configuration.

## Phase 6: release {#phase-6}

Rewrite the README with an upgrade table, the changelog, `AGENTS.md`, and the coordination docs and skill in `playbook/`, whose rule that a collision makes the taker responsible becomes one about neighbours. Name the `meta` fields that clients agree on there, starting with `harness`, `worktree`, and `pane`, since relay itself prescribes none. Check that the Pi Events client still shows deliveries. Search other repositories for scripts that call `relay`.

The upgrade table says that v0.4 starts empty, that agents join again, that a hub's node credentials are minted anew, and that `relay.db` can be deleted once nobody needs v0.3.

Then update the hub and all nodes together. The order does not matter: a machine that is behind works on alone and says why.

## Carried over from v0.3 {#carried-over}

- Publishing to crates.io waits until rust-sdk PR #1489 is merged; bring relay's experience to SEP-3415 open questions 1 and 3.
- Count how often models write patterns that miss what they meant, and compare the same multi-agent task with and without holds.
- Deferred: guest tokens for a collaborator's agents, an event type with conditions for clients that keep their own cursors, a helper that turns diffs into holds, holds that last only while a command runs, watches on SPECial sections, and a bridge to an issue tracker.

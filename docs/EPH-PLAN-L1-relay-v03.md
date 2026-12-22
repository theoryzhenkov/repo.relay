---
scope: L1
type: PLAN
lifecycle: ephemeral
status: accepted
summary: "Move relay from v0.2 to the v0.3 specs: a v0.2.2 security patch, a local-first core on rmcp and MCP Events, hub sync, relay run, removals, and Events clients outside the repo."
depends:
  - docs/L0-relay@3f364fd417bc
  - docs/sessions/L1-sessions@016201852312
  - docs/handles/L1-handles@4449f4156c3c
  - docs/state/L1-state@aff621eda3b3
  - docs/messages/L1-messages@7c338d1be97a
  - docs/subscriptions/L1-subscriptions@cf0e173daaa4
  - docs/interface/L1-interface@78cecf07ce09
  - docs/jobs/L1-jobs@aa0c8ff1a9f7
  - docs/topology/L1-topology@81718aae2ecb
  - docs/security/L1-security@18a5ffca692b
satisfies:
  - docs/handles/L1-handles#handle-string
  - docs/handles/L1-handles#handle-implicit
  - docs/handles/L1-handles#handle-session
  - docs/handles/L1-handles#pattern-regex
  - docs/handles/L1-handles#pattern-regular
  - docs/handles/L1-handles#pattern-size
  - docs/handles/L1-handles#pattern-complexity
  - docs/handles/L1-handles#pattern-overlap
  - docs/handles/L1-handles#pattern-work
  - docs/handles/L1-handles#hold-context
  - docs/handles/L1-handles#hold-take
  - docs/handles/L1-handles#hold-collisions
  - docs/handles/L1-handles#hold-complete
  - docs/handles/L1-handles#hold-retake
  - docs/handles/L1-handles#hold-no-notify
  - docs/handles/L1-handles#hold-release
  - docs/handles/L1-handles#hold-break
  - docs/handles/L1-handles#hold-no-expiry
  - docs/handles/L1-handles#hold-logged
  - docs/handles/L1-handles#hold-no-watch
  - docs/handles/L1-handles#hold-no-transfer
  - docs/interface/L1-interface#mcp-revisions
  - docs/interface/L1-interface#events-revision
  - docs/interface/L1-interface#tools-set
  - docs/interface/L1-interface#tools-neutral
  - docs/interface/L1-interface#tools-pos
  - docs/interface/L1-interface#events-modes
  - docs/interface/L1-interface#events-delivery
  - docs/interface/L1-interface#events-not-joined
  - docs/interface/L1-interface#events-truncated
  - docs/interface/L1-interface#events-small
  - docs/interface/L1-interface#channel-attach
  - docs/interface/L1-interface#channel-keep
  - docs/interface/L1-interface#channel-wait
  - docs/interface/L1-interface#channel-cli
  - docs/jobs/L1-jobs#run-child
  - docs/jobs/L1-jobs#run-direct
  - docs/jobs/L1-jobs#run-outlive
  - docs/jobs/L1-jobs#run-terminal
  - docs/jobs/L1-jobs#run-no-delay
  - docs/jobs/L1-jobs#run-publish
  - docs/jobs/L1-jobs#run-foreground
  - docs/jobs/L1-jobs#run-bg
  - docs/jobs/L1-jobs#run-kill
  - docs/jobs/L1-jobs#run-kill-refuse
  - docs/jobs/L1-jobs#run-fail-open
  - docs/jobs/L1-jobs#run-optional
  - docs/jobs/L1-jobs#job-fields
  - docs/jobs/L1-jobs#job-status
  - docs/jobs/L1-jobs#jobs-list
  - docs/messages/L1-messages#msg-targets
  - docs/messages/L1-messages#msg-inbox
  - docs/messages/L1-messages#msg-sender
  - docs/messages/L1-messages#msg-summary
  - docs/messages/L1-messages#msg-kinds
  - docs/messages/L1-messages#msg-thread
  - docs/messages/L1-messages#msg-no-priority
  - docs/messages/L1-messages#msg-no-proxy
  - docs/messages/L1-messages#result-targets
  - docs/messages/L1-messages#result-no-read-claim
  - docs/messages/L1-messages#read-scope
  - docs/messages/L1-messages#read-per-session
  - docs/security/L1-security#sec-no-exec
  - docs/security/L1-security#sec-no-config
  - docs/security/L1-security#sec-actor
  - docs/security/L1-security#sec-peer-data
  - docs/security/L1-security#sec-scope
  - docs/security/L1-security#sec-revoke
  - docs/security/L1-security#sec-files
  - docs/security/L1-security#sec-domain-doc
  - docs/security/L1-security#sec-sandbox-doc
  - docs/sessions/L1-sessions#join-explicit
  - docs/sessions/L1-sessions#join-records
  - docs/sessions/L1-sessions#join-idempotent
  - docs/sessions/L1-sessions#join-no-watch
  - docs/sessions/L1-sessions#leave-ends
  - docs/sessions/L1-sessions#last-seen
  - docs/sessions/L1-sessions#id-credential
  - docs/sessions/L1-sessions#id-arg-rejected
  - docs/sessions/L1-sessions#credential-secret
  - docs/sessions/L1-sessions#credential-bind
  - docs/sessions/L1-sessions#connection-secret
  - docs/sessions/L1-sessions#credential-resume
  - docs/sessions/L1-sessions#credential-node
  - docs/sessions/L1-sessions#token-join
  - docs/sessions/L1-sessions#token-mesh
  - docs/sessions/L1-sessions#token-scoped
  - docs/sessions/L1-sessions#token-mint
  - docs/sessions/L1-sessions#token-hold
  - docs/sessions/L1-sessions#token-list
  - docs/sessions/L1-sessions#token-revoke
  - docs/sessions/L1-sessions#token-revoke-minted
  - docs/sessions/L1-sessions#token-reach
  - docs/sessions/L1-sessions#token-own-mesh
  - docs/state/L1-state#state-rev
  - docs/state/L1-state#state-cas
  - docs/state/L1-state#state-cas-read
  - docs/state/L1-state#state-read-pos
  - docs/state/L1-state#state-summary
  - docs/state/L1-state#state-delete
  - docs/state/L1-state#log-every-write
  - docs/state/L1-state#log-rev
  - docs/state/L1-state#log-pos
  - docs/state/L1-state#log-fields
  - docs/state/L1-state#log-cause
  - docs/state/L1-state#log-seen
  - docs/state/L1-state#log-retention
  - docs/subscriptions/L1-subscriptions#watch-owner
  - docs/subscriptions/L1-subscriptions#watch-selector
  - docs/subscriptions/L1-subscriptions#watch-match
  - docs/subscriptions/L1-subscriptions#watch-modes
  - docs/subscriptions/L1-subscriptions#watch-condition-now
  - docs/subscriptions/L1-subscriptions#watch-since
  - docs/subscriptions/L1-subscriptions#watch-own
  - docs/subscriptions/L1-subscriptions#watch-scope
  - docs/subscriptions/L1-subscriptions#watch-no-policy
  - docs/subscriptions/L1-subscriptions#queue-session
  - docs/subscriptions/L1-subscriptions#queue-coalesce
  - docs/subscriptions/L1-subscriptions#queue-once
  - docs/subscriptions/L1-subscriptions#queue-replay
  - docs/subscriptions/L1-subscriptions#queue-payload
  - docs/subscriptions/L1-subscriptions#queue-gap
  - docs/subscriptions/L1-subscriptions#queue-no-wake
  - docs/topology/L1-topology#node-store
  - docs/topology/L1-topology#node-alone
  - docs/topology/L1-topology#node-credential
  - docs/topology/L1-topology#node-scope
  - docs/topology/L1-topology#node-sessions
  - docs/topology/L1-topology#node-id
  - docs/topology/L1-topology#node-revoke
  - docs/topology/L1-topology#node-revoke-sessions
  - docs/topology/L1-topology#node-loopback
  - docs/topology/L1-topology#node-reconnect
  - docs/topology/L1-topology#hub-forward
  - docs/topology/L1-topology#hub-order
  - docs/topology/L1-topology#hub-bind
  - docs/topology/L1-topology#hub-cas-scope
  - docs/topology/L1-topology#hub-repeat
  - docs/topology/L1-topology#sync-converge
  - docs/topology/L1-topology#sync-last-write
  - docs/topology/L1-topology#sync-union
  - docs/topology/L1-topology#sync-once
  - docs/topology/L1-topology#sync-offline
  - docs/topology/L1-topology#sync-complete
  - docs/topology/L1-topology#sync-batch
  - docs/topology/L1-topology#sync-last-seen
  - docs/topology/L1-topology#sync-skew
  - docs/topology/L1-topology#sync-expired
  - docs/topology/L1-topology#sync-forgotten
  - docs/topology/L1-topology#retention-prune
  - docs/topology/L1-topology#config-keys
  - docs/topology/L1-topology#config-shipped
  - docs/topology/L1-topology#config-override
---

# Plan: relay v0.3

This plan takes the code from v0.2 to the design in these specs. A small security release ships first on the current code. The core is then rebuilt around one change log and served through MCP Events, and everything that made relay decide, execute, or know a domain on an agent's behalf is removed. v0.3.0 breaks the hub-node protocol and every MCP tool, so it ships as one release together with the Events clients that replace today's adapters.

## Phase 0: v0.2.2 security patch {#phase-0}

On the current code, as a patch release:

- Ignore `agent_id` arguments once an MCP session is bound to an agent.
- Remove `wake` from MCP `peer_set`, so wake targets come only from node flags.
- Reject ambiguous names instead of choosing the most recently seen agent.
- Deliver Pi wakeups with `pi.sendMessage` and a custom type instead of `sendUserMessage`.
- Add to the README security section that `job_act` runs outside harness sandboxes and that one token is one trust domain.

## Phase 1: core model on one node {#phase-1}

Replace the hand-written MCP layer with `rmcp`, pinned to the git revision of rust-sdk PR #1489 with only the `events` feature until that PR merges; publishing to crates.io waits for the merge. Add `config/relay.default.toml`, embedded in the binary, as the only source of limits. Build the node store (sessions and credentials, holds, state, inboxes, watches, delivery queues, change log) on a fresh database, with hybrid logical clock revisions and local positions from the start, because changing the revision format later would mean a migration. Archive the v0.2 `hub.db` next to it; nothing is imported. Implement patterns on `regex-automata`: full-match compilation, rejection of non-regular features, the overlap walk with an example string, and containment for scoped tokens. Implement mesh and scoped tokens, `join`, `leave`, `session_observe`, the hold tools with contexts and collisions, the state tools, and the message tools.

## Phase 2: watches and delivery {#phase-2}

Implement watches with pattern selectors and the three modes, and delivery queues with coalescing, gaps, scope filtering, and once-only hand-out. Add the attach, `wait`, and CLI channels, and serve `relay.delivery` over Events poll and push.

## Phase 3: sync {#phase-3}

Build the hub on the same store: node credentials with scopes, entry exchange after a reconnect, filtered forwarding, ordered compare-and-set and hold takes, and clock skew refusal. This replaces the broadcast WebSocket and the embedded hub mode. Test convergence with generated histories: random writes on several nodes, random disconnects and delivery orders, then equal current values everywhere and no lost message or hold.

## Phase 4: jobs {#phase-4}

Build `relay run` with `--bg`, `--kill`, the completion message to the owning session, fail-open behavior, and `relay jobs`.

Open point, to settle before release: retention keeps current state values, so every job leaves a key of up to about 5 kB for ever.

## Phase 5: removals {#phase-5}

Delete from the repository and binary:

- `adapters/`: the Antigravity hooks (including the subagent blocker and the `run_command` redirect), the Pi extension, and the `paseo-relay` plugin.
- The T3 Code bridge (`src/t3code.rs`, `relay bridge t3code`).
- Wake targets (`--wake-cmd`, `--wake-webhook`, `peer_set.wake`, `src/wake.rs`), the adapter WebSocket protocol, and the `/api/adapter/*`, `/api/alerts`, and `/api/wake` endpoints.
- Harness runtime fields: `turn_state`, `last_turn_at`, `pending_permission`, `last_activity`, `provider`, `model`, `mode_id`, `thinking_option_id`.
- `DeliveryClass`, message priority, `notify_on_idle`, ask watchers, and the unread-wakeup replay window.
- Working-copy inspection and repository identity (`src/repo.rs`), the `WORKSPACE_BUSY` event, `claimed_paths`, `cwd`, repository scoping by `repo_id`, aliases, and `role:` and `workspace:` targets.
- The task subsystem: `task_set`, `task_observe`, and the `tasks` table.
- `job_act`, `job_observe`, the node's process runner (`src/runner.rs`), `watch_patterns`, and `idle_notify_secs`.
- Hardcoded limits and defaults in the code, and naming and workflow conventions in the MCP server instructions.

## Phase 6: release {#phase-6}

Outside this repository, build MCP Events clients that work with any Events server, each inside the harness it serves so that nothing types into a terminal: a Pi extension that delivers with `pi.sendMessage` and `triggerTurn`, then an Antigravity plugin. v0.3.0 ships only once the Pi extension works, since it replaces how agents here are woken today. No Paseo client is planned. Rewrite the coordination skill around joining, watching your own inbox, handle naming conventions (`dir:`, `path:`, `task:`), writing hold contexts, and the rule that a collision makes the taker responsible for coordinating. Rewrite the README, the agent docs and `prompt_rule` under `playbook/`, `AGENTS.md`, and the website copy around the new positioning, and delete `docs/architecture.md` with its `ignore` entry. Every assertion listed in `satisfies` needs a linked test.

## Upstream {#upstream}

Review and test rust-sdk #1489 from relay's use: server-owned cursors backed by durable storage, argument-filtered subscriptions, and truncation. Bring relay's experience to the Tasks and Events Working Group on SEP-3415 open questions 1 (how clients hand events to agents) and 3 (one cursor across several event names).

## Validation {#validation}

During Phase 1, give a dozen hold scenarios to the models agents use here and count patterns that miss what the agent meant; if agents often forget to cover what lies below a literal handle, make holds cover it automatically. Keep a log of coordination failures in real work before and after v0.3: conflicts, rework, duplicated exploration, human interventions, stale holds, and unneeded wakes. Then run the same multi-agent task with and without holds and compare conflicts, rework, interventions, and tokens.

## Deferred {#deferred}

Guest tokens for a collaborator's agents, with messages from outside the trust domain marked, tried with one real collaborator first. A selector-based `relay.changed` event type for clients that keep their own cursors, once something needs it. A helper that turns VCS diffs into holds, if declared holds go stale. Holds that last only while a command runs. Watches addressed by SPECial sections, and a shared principles doc for the theor.net tools. A bridge to an external issue tracker.


---
scope: L1
summary: "Joining, identity from session credentials, resuming after restarts, and mesh and scoped tokens."
depends:
  - docs/L0-relay#boundary@c9445b3b6e5b
code:
  - src/store/sessions.rs
  - src/store/tokens.rs
  - tests/sessions.rs
  - tests/permissions.rs
---

# Sessions

A session is one running agent that has joined relay. Joining is the agent's own call; no hook, plugin, or harness sync registers agents. A session's identity comes only from the credential it presents, and what it may read and write comes from the token it joined with.

## Joining {#joining}

| ID | Sev. | Assertion |
| --- | --- | --- |
| join-explicit | MUST | A session exists only after the agent calls `join`; nothing else creates sessions. |
| join-records | MUST | `join` records the session's host and optionally a one-line `summary` and [`meta`](../state/L1-state.md#metadata); relay interprets none of them. |
| join-meta | MUST | Joining again with `meta` replaces the session's `meta`, and without it keeps it. It ends with the session. |
| join-idempotent | MUST | Calling `join` with an existing session credential updates that session instead of creating another; if that changes nothing, no entry is written. |
| join-no-watch | MUST | Joining creates no watches; a session receives no deliveries until it creates one. |
| leave-ends | MUST | `leave` ends the session, releases its holds, and cancels its watches. |
| last-seen | MUST | Every request updates the session's `last_seen`; sessions silent for longer than `sessions.inactive_after` are listed as inactive and nothing else changes. |

An open Events stream counts as requests for `last_seen`: it means the client is alive and reachable, which is what someone deciding whether to break a hold needs to know.

An agent that never joins is simply absent, which is a normal state. A joined session without watches is present and addressable: messages to it are stored, and the send result shows that it is not watching. Each session's public id doubles as the handle `session:<id>` ([handles](../handles/L1-handles.md#handles)). A session ends when it leaves or when retention prunes it after long silence.

## Identity {#identity}

| ID | Sev. | Assertion |
| --- | --- | --- |
| id-credential | MUST | relay determines the acting session only from the session credential presented with a request. |
| id-arg-rejected | MUST | A request field naming a different acting session is rejected; it never changes who acts. |
| credential-secret | MUST | A session credential is a random secret returned only to the joining session; listings show only the public session id. |
| credential-bind | MUST | A connection is identified by the secret the client sends in the `Relay-Connection` header; `join` binds the session to it, and every request carrying it acts as that session until the session ends. |
| connection-secret | MUST | relay never lists or logs a `Relay-Connection` value and stores only its hash. |
| credential-resume | MUST | Calling `join` with a known session credential after a reconnect or harness restart resumes that session with its holds and watches. |
| credential-node | MUST | A session credential works only at the node that issued it. |

The client generates the `Relay-Connection` value at random and sends it with every request, tool calls and Events subscriptions alike, so all of them act as one session. Bindings survive a node restart, and a client that resumes with the same value carries on without joining again.

`join` returns the credential, so it stays in the agent's own transcript. When the client comes back with a different `Relay-Connection` value, the agent calls `join` with the credential and carries on; if it does not, it returns as a new session without its holds and watches. The `relay` CLI reads the credential from `RELAY_SESSION`.

## Tokens and scopes {#tokens}

| ID | Sev. | Assertion |
| --- | --- | --- |
| token-join | MUST | `join` requires a token, given in the call or configured on the connection, and the session's authority for its whole life is that token's scope within the [node's scope](../topology/L1-topology.md#nodes). |
| token-mesh | MUST | A mesh token grants read and write on everything in the mesh. |
| token-scoped | MUST | A scoped token lists read and write patterns over `<collection>/<key>`, in the hold pattern language; requests for keys they do not match fail. |
| token-mint | MUST | A token can mint only tokens whose patterns match nothing its own patterns do not; an [undecided](../handles/L1-handles.md#patterns) comparison refuses the mint. |
| token-hold | MUST | Taking or breaking a hold requires write patterns that match every handle the hold's pattern matches; an undecided comparison refuses it. |
| token-list | MUST | `relay token list` shows each token and node credential that has not been revoked by a short id, with its kind, scope, and mint time, and never its secret; minting prints the id too. |
| token-revoke | MUST | `relay token revoke <id>` takes effect at once: the token can no longer join, mint, or use operator endpoints, and the sessions that joined with it end as if they had expired. |
| token-revoke-minted | MUST | relay records which token minted each token and node credential, and revoking a token revokes everything it minted, directly or indirectly. |
| token-reach | MUST | A token lists and revokes only what it minted, directly or indirectly. The mesh token in the state directory covers every token there. |
| token-own-mesh | MUST | The mesh token in the state directory cannot be revoked; the error says how to replace it. |

To replace the mesh token, the operator deletes the `token` file in the state directory and restarts the node or hub, which writes a new one. The earlier mesh token works until the new one revokes it, and that also revokes everything the earlier one minted, including node credentials.

Scope checks against concrete keys are plain matches. Checks that one pattern lies inside another, needed only for minting and for holds under a scoped token, compare automata, with the same limit on work as overlap checks.

One mesh is one trust domain. Sessions with the mesh token can read each other's messages and state, and relay offers no privacy between them, because those agents can already read the same user's files. Isolation comes from scoped tokens. A sandboxed reviewer could join with

```
read:  inbox/@pr-review, state/review/.*
write: inbox/@milo, state/review/.*
```

and reach nothing else through relay. Whoever launches an agent (an orchestrator, an Events client, or a person running `relay token mint`) mints its token, and the agent cannot widen it.

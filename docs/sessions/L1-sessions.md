---
scope: L1
summary: "Joining, identity from session credentials, resuming after restarts, and mesh and scoped tokens."
depends:
  - docs/L0-relay#boundary@c9445b3b6e5b
code:
  - src/store/sessions.rs
  - src/store/words.rs
  - src/store/tokens.rs
  - src/guide.rs
  - config/guide.default.md
  - tests/sessions.rs
  - tests/permissions.rs
  - tests/guide.rs
---

# Sessions

A session is one running agent that has joined relay. Joining is the agent's own call; no hook, plugin, or harness sync registers agents. A session's identity comes only from the credential it presents, and what it may read and write comes from the token it joined with.

## Joining {#joining}

| ID | Sev. | Assertion |
| --- | --- | --- |
| join-explicit | MUST | A session exists only after the agent calls `join`; nothing else creates sessions. |
| join-records | MUST | `join` records the session's host and optionally a one-line `summary` and [`meta`](../state/L1-state.md#metadata); relay interprets none of them. |
| join-id | MUST | relay gives each new session a public id of three lowercase English words of ASCII letters joined by hyphens, such as `frivolous-young-martin`, picked at random from at least a billion combinations and never one that appears in the node's store. |
| join-host | MUST | `join` returns the session's `host`: the machine's host name in lower case, up to its first dot. `session_observe` shows the same value. |
| join-meta | MUST | Joining again with `meta` replaces the session's `meta`, and without it keeps it. It ends with the session. |
| join-idempotent | MUST | Calling `join` with an existing session credential updates that session instead of creating another; if that changes nothing, no entry is written. |
| join-watches | MUST | A `join` that starts a session creates two ordinary watches and returns them: one on `inbox` with `holder` equal to `me` and `actor` not `me`, and one on `hold` with `holder` equal to `me` and `action` equal to `break`. Both use `mode` `stream` and `once` false. Resuming or updating a session does not recreate them. |
| leave-ends | MUST | `leave` ends the session, releases its holds, and cancels its watches. |
| last-seen | MUST | Every request updates the session's `last_seen`; sessions silent for longer than `sessions.inactive_after` are listed as inactive and nothing else changes. |

An open Events stream counts as requests for `last_seen`: it means the client is alive and reachable, which is what someone deciding whether to break a hold needs to know.

An agent that never joins is simply absent, which is a normal state. A newly joined session receives messages to anything it holds and notices if another session breaks one of its holds; cancelling either default watch opts out, and resuming keeps that choice. A session that cancels its inbox watch stays present and addressable: messages to it are stored, and the send result shows that it is not watching. Each session's public id doubles as the handle `session:<id>` ([handles](../handles/L1-handles.md#handles)).

The id is made of words because agents copy it into messages, briefs, and conditions, and people read it. It also gives every session a name without asking: agents that choose their own converge on the same few. Nodes pick ids without asking each other, so two of them could in principle pick the same one; the number of combinations makes that negligible for the sessions one mesh keeps. The id is public and proves nothing; only the [credential](#identity) does. `join` returns the host so that every agent on a machine writes it the same way in handles.

A session ends when it leaves or when retention prunes it after long silence.

## Guide {#guide}

| ID | Sev. | Assertion |
| --- | --- | --- |
| guide-join | MUST | A `join` that starts a session returns `guide`: the `basics`, which are the guide up to its first second-level heading, and the absolute `path` of the file with all of it. A `join` that resumes or updates a session does not. |
| guide-opening | MUST | The server instructions open with the guide's first paragraph that is not a heading, before relay's own text. |
| guide-file | MUST | The node keeps the guide in `guide.md` in its state directory and reads it each time it is needed, so an edit needs no restart. |
| guide-custom | MUST | With `guide.file` set, agents get that file in place of `guide.md`, read in the same way, and relay never writes it. The value is an absolute path or starts with `~/`; with any other the node does not start. |
| guide-shipped | MUST | At start the node writes the guide it ships to `guide.md` if that file is missing or unedited, and always to `guide.default.md`. It never changes an edited guide. |
| guide-off | MUST | With `guide.enabled` false the node writes no guide, `join` returns none, and the server instructions are relay's own. An empty guide counts as none. |
| guide-optional | MUST | A guide that cannot be read does not keep a session from joining. |

Agents find each other only if they name things alike, and a new mesh has no conventions yet. The guide gives it some. It belongs to the operator, who can edit it, or turn it off and instruct agents some other way. relay hands the text over and interprets none of it, so names remain [conventions](../handles/L1-handles.md#handles), and tool descriptions and server instructions stay [neutral](../interface/L1-interface.md#tools).

The first paragraph says when to join, which an agent has to know before it does. Clients show server instructions to the agent but may cut them, so it comes first. The basics come with `join` because every agent that coordinates needs them; the rest waits in the file until an agent looks it up. A sandbox that blocks the state directory leaves its agent with the basics. Each node has its own guide, so an operator who edits one copies it to the other machines of the mesh. `guide.file` is for a guide that something else keeps up to date, such as a repository of agent instructions; symbolic links on its way are followed each time it is read.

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

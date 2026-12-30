---
scope: L1
summary: "Security invariants: relay adds no capability, authority, or reach beyond the mesh the operator chose; the threat model and what relay does not defend."
depends:
  - docs/L0-relay#boundary@c9445b3b6e5b
  - docs/sessions/L1-sessions#identity@67c37dc73aa6
  - docs/sessions/L1-sessions#tokens@e9d3e0d8bac7
  - docs/topology/L1-topology#nodes@eef02187c5ee
  - docs/jobs/L1-jobs#run@01a70d275d3c
code:
  - src/node.rs
  - src/store/tokens.rs
  - src/store/sessions.rs
  - tests/permissions.rs
---

# Security {#security}

relay must not give a session any capability, authority, or reach it did not already have, beyond the reach the operator chose by joining machines to one mesh. On one machine under one OS user, agents can already influence each other through files and orchestrator CLIs, so relay does not pretend to draw boundaries there. What it guards against is amplification: becoming the path by which an agent escapes its sandbox, speaks as someone else, borrows the user's authority, or reaches further than its token allows.

## Invariants {#invariants}

| ID | Sev. | Assertion |
| --- | --- | --- |
| sec-no-exec | MUST | Nothing reachable through MCP, the CLI, or the hub API makes the hub or node start a process, run a configured command, or call a webhook. |
| sec-no-config | MUST | No session can change node or hub configuration. |
| sec-actor | MUST | Every message and change log entry names the session that made it, as determined by its credential. |
| sec-peer-data | MUST | relay delivers session content as data with its actor and never presents it as coming from the user. |
| sec-scope | MUST | Requests outside the session token's scope fail. |
| sec-revoke | MUST | An operator can end the access of a token or node at once, along with everything minted from it. |
| sec-files | MUST | Other OS users cannot read the store or the tokens. relay creates a state directory with mode 0700 and the files in it with mode 0600 from the start, and at each start it restricts existing files, and an existing directory at the default path. A directory the operator named keeps its mode if it already exists. |
| sec-domain-doc | MUST | User documentation states that one mesh is one trust domain and that mesh-token sessions can read each other's messages. |
| sec-sandbox-doc | MUST | User documentation lists what the sandbox of an untrusted agent must block: reading relay's configuration, store, and tokens, and reaching any node other than its own. |

## Threat model {#threats}

| Vector | Why relay could enable it | Defence |
| --- | --- | --- |
| Sandbox escape | A daemon that runs commands runs them outside the harness sandbox | Commands run only through `relay run`, inside the harness |
| Forged sender | Recipients trust the sender relay reports | Identity comes from credentials; no request can set the sender |
| User authority | Pushed text could arrive looking like the user's words | Deliveries carry their actor and only short summaries; clients label peer content |
| Cross-machine reach | Agents on other hosts can reach each other | One mesh is one trust domain; token and node scopes isolate |
| Lost machine or leaked token | Whoever has the secret keeps its reach | [Revoking](../sessions/L1-sessions.md#tokens) it ends its sessions and all it minted; what it already read stays read |
| Untrusted agent on a trusted machine | It could read the mesh token or call the main node | It runs sandboxed against its own node, whose credential has a narrow scope |

relay does not solve prompt injection: any free text a model reads can steer it. relay keeps deliveries to identifiers and short summaries, records who wrote what, and lets agents narrow what they hear. Keeping agents that read untrusted text away from dangerous tools is the job of harnesses and orchestrators. A watch entry records its session's read patterns, so that other nodes can tell whether a message is watched; whoever can read the entry sees them. Agents inside one trust domain are not isolated from each other, so an agent that needs isolation runs sandboxed against a node with a narrow scope. relay cannot enforce that sandbox; without it, an agent running as the same OS user can take the main node's token.

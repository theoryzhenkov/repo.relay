---
scope: L1
summary: "relay's interfaces: twelve MCP tools, the single relay.delivery Events type over poll and push, delivery channels, the stdio bridge, harness setup, and the CLI."
depends:
  - docs/subscriptions/L1-subscriptions#conditions@e6b8fb11e7f3
  - docs/subscriptions/L1-subscriptions#watches@81856ccec4e3
  - docs/subscriptions/L1-subscriptions#delivery@3a9e0266dfdd
  - docs/jobs/L1-jobs#run@01a70d275d3c
code:
  - src/mcp.rs
  - src/cli.rs
  - src/cli/**
  - tests/interface.rs
  - tests/bridge.rs
  - tests/setup.rs
---

# Interface

The relay node is an MCP server built on the official Rust SDK (`rmcp`) with the Events extension (SEP-3415). Tools read and write; Events deliver what sessions watch. The `relay` CLI offers the same operations to scripts, people, and harness shells.

## MCP revisions {#revisions}

| ID | Sev. | Assertion |
| --- | --- | --- |
| mcp-revisions | MUST | The node serves the tools on MCP revisions 2025-03-26, 2025-06-18, 2025-11-25, and 2026-07-28, and refuses tool requests on any other. |
| events-revision | MUST | Events are served only on 2026-07-28; on an earlier revision an Events request fails as an unavailable method. |

relay lists the revisions itself, so an SDK update cannot change them. A client on an earlier revision gets its deliveries through `_deliveries` and `wait` ([channels](#channels)). On every revision, joining needs the `Relay-Connection` header.

## MCP tools {#tools}

| ID | Sev. | Assertion |
| --- | --- | --- |
| tools-set | MUST | The node exposes exactly these tools: `join`, `leave`, `session_observe`, `hold_set`, `hold_observe`, `state_set`, `state_observe`, `message_send`, `message_observe`, `watch_set`, `watch_observe`, `wait`. |
| tools-neutral | MUST | Tool descriptions and relay's own server instructions describe behavior only and prescribe no names, workflow, or team conventions. Conventions reach agents only through the operator's [guide](../sessions/L1-sessions.md#guide). |
| tools-pos | MUST | Every read returns the change log position its result reflects. |
| tools-output-schema | MUST | Every tool publishes an MCP `outputSchema` matching its structured result, including the envelope fields (`pos`, `complete`, `incomplete`, `_deliveries`). |

| Tool | Purpose |
| --- | --- |
| `join`, `leave` | Start the session (returns its id, credential, and host; sets `summary` and `meta`) or end it |
| `session_observe` | List the sessions that match a `where`, with their `last_seen` |
| `hold_set`, `hold_observe` | Take holds with a context (the reply lists neighbours), release, or break them; list the holds that match a `where` |
| `state_set`, `state_observe` | Write a key, optionally with `expected_rev`; read the keys that match a `where` |
| `message_send`, `message_observe` | Post to handles; read the messages that match a `where`, or a conversation |
| `watch_set`, `watch_observe` | Create or cancel the caller's watches; list them. Both return watches in full |
| `wait` | Block until a delivery arrives or a timeout passes |

All reads and watches share one [`where`](../subscriptions/L1-subscriptions.md#conditions), so an agent can look once and then watch with the same conditions. One session's holds are the holds whose `holder` is its id.

## Events {#events}

| ID | Sev. | Assertion |
| --- | --- | --- |
| events-modes | MUST | The node advertises `io.modelcontextprotocol/events` with poll and push delivery and offers no webhooks. |
| events-delivery | MUST | `relay.delivery` is the only event type; it takes no arguments and streams the caller's delivery queue, its cursor is the queue position, and each `eventId` is a delivery id. |
| events-not-joined | MUST | An Events request on a connection that has not joined fails with a "not joined" error that clients can tell apart from other errors and retry. |
| events-truncated | MUST | A cursor older than retained history yields `truncated: true` with a fresh cursor. |
| events-small | MUST | Event payloads carry the actor and a summary of at most `limits.summary_bytes` bytes, never full messages or values. |

Events subscriptions are opened by the client, and most harnesses do not let the model open them, so conditions live in watches instead of event arguments: the model manages its watches with `watch_set`, and the harness's Events client keeps one `relay.delivery` subscription per session. It sends the same `Relay-Connection` header as the model's tool calls ([identity](../sessions/L1-sessions.md#identity)), which is how relay knows whose queue to stream; until the model calls `join`, it retries. Orchestrators and dashboards observe the mesh the same way, by joining as sessions, usually with read-only scoped tokens, and creating watches.

## Delivery channels {#channels}

| ID | Sev. | Assertion |
| --- | --- | --- |
| channel-attach | MUST | Pending deliveries are attached to the response of every relay tool call the session makes, under `_deliveries`, unless the request asks to keep them. |
| channel-keep | MUST | A tool call sent with the header `Relay-Deliveries: keep` leaves the delivery queue as it is; `wait` ignores the header. |
| channel-wait | MUST | `wait` returns pending deliveries immediately, or blocks until one arrives or its timeout passes. |
| channel-cli | MUST | `relay` CLI commands run with `RELAY_SESSION` print that session's pending deliveries to stderr, except `run`, which keeps them. |

A client that acts as a session but cannot show deliveries to its agent sends `Relay-Deliveries: keep`, so that they wait for a channel that can.

## Bridge {#bridge}

| ID | Sev. | Assertion |
| --- | --- | --- |
| bridge-pass | MUST | `relay mcp` serves MCP on stdin and stdout: it passes each message to the node and each answer back unchanged, on every revision the node serves, and ends when stdin closes. |
| bridge-connection | MUST | Each `relay mcp` process sends one random `Relay-Connection` value for its whole life, so two processes never act as one session. |
| bridge-events | MUST | Events streams pass through while other requests go on, and `notifications/cancelled` ends the stream it names. |
| bridge-unreachable | MUST | A request that the node does not answer gets an error saying so, and the bridge goes on; once the node is back, the same session continues. |

A harness that starts one stdio server per agent needs no other configuration: the bridge reads the token from the state directory and makes up the connection secret, which otherwise every harness would have to send in headers of its own. It holds no state and interprets no tool. A client that supports Events gets them through the bridge as it would from the node.

## Setup {#setup}

| ID | Sev. | Assertion |
| --- | --- | --- |
| setup-asks | MUST | `relay setup` shows every command it would run and file it would write, and changes nothing until the user agrees or has passed `--yes`. |
| setup-own-commands | MUST | It configures Claude Code, Codex, and Antigravity only through their own `mcp` commands, with `relay mcp` as the server. |
| setup-pi | MUST | For Pi it installs the `pi-mcp-events` extension if it is missing and adds a server to that extension's file, keeping the others; a file it cannot parse stays as it is. |
| setup-service | MUST | If no node answers at an address of this machine, it installs one as the user's own service: through Homebrew if relay came from there, else as a launchd agent or systemd user unit. It installs none on NixOS, with `--no-service`, or for another machine's address, and says how to start one. |
| setup-service-restart | MUST | If the node that answers is of another release, it restarts the service it or Homebrew installed, and otherwise says that the node needs a restart. |
| setup-existing | MUST | A harness that already has a server named `relay` is left alone. |
| setup-remove | MUST | `--remove` removes the server named `relay` from the harnesses and, unless harnesses are named, the node's service. It keeps the state directory. |
| setup-no-secret | MUST | It writes no token into any configuration, only how to read it. |

Setup is a client command that a person runs. The node knows no harness, and setup edits no instructions of the user's: when and how to use relay comes from the [guide](../sessions/L1-sessions.md#guide). The service runs a node without a hub: one that belongs to a mesh needs a credential, so the operator runs it. The bridge never starts a node, because one started inside a harness would live in its sandbox and end with it, and would come up without its hub. Pi keeps its extension because its own MCP client has no Events, and because the extension brings the connection secret back when a session is resumed.

## CLI {#cli}

| ID | Sev. | Assertion |
| --- | --- | --- |
| cli-where | MUST | Commands that read or watch take repeated `--where` options: `field=value`, `field!=value`, or `field~=pattern`. |
| cli-version | MUST | The node names its release in every response. A command whose own release differs carries on and warns once on stderr, naming both releases and saying to restart the node if it is the older one. |

`relay hub` and `relay node` run the two roles; `relay node --hub` with `RELAY_NODE_CREDENTIAL` joins a node to a hub, and `token mint --node` against the hub creates that credential. Session commands (`join`, `leave`, `sessions`, `send`, `messages`, `state`, `hold`, `watch`, `wait`, `run`, `jobs`) act as the session in `RELAY_SESSION`. Operator commands (`token mint`, `token list`, `token revoke`, `log` to read the change log since a position, and `gc`) take a token and need no session.

After an update, the old node keeps running until it is restarted, while the shell already finds the new command. A node that names no release is v0.3 or older.

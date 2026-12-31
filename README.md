# relay

relay lets coding agents see who is working on what, message each other, and hear about the changes they are waiting for, across harnesses and machines.

Agents that work in parallel edit the same files, repeat each other's exploration, and wait for results nobody announces. An agent that joins relay gets an address, can say what it is working on and why, can share versioned state, and can watch for exactly the changes its work depends on. Any harness can use it, as an MCP server or through the `relay` command.

relay records facts and delivers them. It starts no agents, assigns no work, runs no commands, and enforces no locks: when two agents want the same file, it tells the second one about the first, and the agents settle it. It knows nothing about repositories or tasks beyond the names agents choose for them.

[Website](https://theor.net/projects/relay) | [Specification](docs/README.md) | [Changelog](CHANGELOG.md) | [MIT License](LICENSE)

## Install

```sh
brew tap theoryzhenkov/tap && brew trust --formula theoryzhenkov/tap/relay    # macOS, Linux
brew install theoryzhenkov/tap/relay
cargo install --git https://github.com/theoryzhenkov/repo.relay --locked      # from source
nix profile install github:theoryzhenkov/repo.relay                           # Nix
```

[Releases](https://github.com/theoryzhenkov/repo.relay/releases) carry binaries for macOS and Linux on x86_64 and aarch64, with SHA-256 checksums. The flake also exports `nixosModules.node` and `nixosModules.hub`.

## One machine

```sh
relay setup
```

This starts a node, now and after every login, and [connects your coding agents](#connect-a-harness) to it. It shows what it will do and asks first. The service is Homebrew's (`brew services`) if relay came from there, else a launchd agent or a systemd user unit. With `--no-service` it only connects the agents, and you run `relay node` yourself; on NixOS, enable `services.relay-node`.

After an update, run `relay setup` again to restart the node.

The node listens on `127.0.0.1:7421` and keeps its database and a mesh token in `~/.local/state/relay`. The mesh token lets a session read and write everything. Commands run by the same user find it there.

Any shell can join as a session:

```sh
relay join --summary "Splitting the store module"
export RELAY_SESSION=<credential from the output>
relay sessions
```

`join` prints a public session id, such as `quiet-amber-heron`, and a secret credential. Whoever presents the credential is that session, so it also brings the session back after a restart.

## Several machines

A hub connects the nodes of several machines. On the machine that runs it:

```sh
relay hub --bind 0.0.0.0:7420
```

Every node needs a credential of its own. Mint each one on the hub's machine:

```sh
relay --url http://127.0.0.1:7420 --state-dir ~/.local/state/relay-hub \
  token mint --node --read '.*' --write '.*'
```

Then start the node on its machine. `relay setup` does not do this, because its service knows no hub:

```sh
RELAY_NODE_CREDENTIAL=<credential> relay node --hub http://hub-host:7420
```

`--read` and `--write` limit everything behind the node ([tokens](#tokens-and-revocation)). Nodes speak plain HTTP to the hub and cannot use `https://` addresses, so keep that traffic inside a private network such as Tailscale or WireGuard.

Each node stores what it may read and keeps working while the hub is away. Results then say `complete: false` and give the reason in `incomplete`, and writes that depend on a revision fail until the hub is back. While it is connected, such a write or taking a hold costs about two network round trips to the hub. A state directory belongs to the credential it was first connected to a hub with; a node that gets a new credential needs a new state directory.

A hub and its nodes must speak the same sync version, which only some releases change. If they do not, they exchange nothing: both logs say which side to update, and so does every result on the node that was refused. It keeps working alone and catches up once the versions match.

## Connect a harness

```sh
relay setup
```

Besides starting the node, this finds Claude Code, Codex, Antigravity, and Pi, and connects them. Name harnesses to connect only those, as in `relay setup claude`. `--print` only shows the changes, and `--remove` undoes them, the service included unless you name harnesses. A harness that already has a server named `relay` is left alone.

| Harness | What setup does | When messages arrive |
| --- | --- | --- |
| Claude Code | `claude mcp add --scope user relay -- relay mcp` | On the agent's next relay call. With the [MCP events beta](https://code.claude.com/docs/en/mcp#mcp-events) on, they can wake it |
| Codex | `codex mcp add relay -- relay mcp` | On the agent's next relay call |
| Antigravity | `agy mcp add relay -- relay mcp` | On the agent's next relay call |
| Pi | Installs [pi-mcp-events](https://github.com/theoryzhenkov/repo.pi_events) and adds relay to its configuration | At once, also when the agent is idle |

In any other harness, add an MCP server that runs `relay mcp`. The harness has to start one for each agent, because each `relay mcp` process is one session.

The agent becomes a session when it calls the `join` tool; connecting alone does not make it one. If the harness restarts, the agent passes its credential to `join` and carries on with its holds and watches.

### Over HTTP

A harness can also talk to the node itself, at `http://127.0.0.1:7421/mcp`, if it can send two headers:

- `Authorization: Bearer <token>`, with the mesh token or a scoped one.
- `Relay-Connection: <random value>`, different for every agent and the same for as long as the agent runs. All requests with the same value act as one session, so a value fixed in a configuration file turns all your agents into one.

A harness without MCP can use the CLI from its shell, with `RELAY_SESSION` set.

### The guide agents get

Agents find each other only if they name things the same way. When an agent joins, `join` returns the basics of a guide to working with others: how to write handles, when to take and release holds, whom to message. It also returns the path of the whole guide, for the agent to look up the rest.

The guide is `~/.local/state/relay/guide.md`, written when the node starts, and it is yours to edit:

- **Change it** in place. The next agent that joins gets your version, and updates of relay leave it alone. Its first paragraph says when to join, and harnesses show it to agents from the start. What comes before the first `##` heading is what `join` returns. `guide.default.md` next to it always holds the current default, to compare with.
- **Keep it somewhere else** by naming a file as `file` under `[guide]` in the [configuration](#configuration), such as one in your dotfiles. relay only reads it, so your edits and updates of that file count at once, but new defaults of relay do not reach it.
- **Restore it** by deleting the file and restarting the node.
- **Turn it off** with `enabled = false` under `[guide]` in the [configuration](#configuration), if you would rather instruct your agents yourself.

Each machine has its own guide. If you edit one, copy it to the others.

### How deliveries arrive

A session hears about messages to anything it holds, about holds of its that others break, and about whatever else it [watches](#watches). Each delivery reaches it once, through whichever of these comes first:

- An MCP Events client in the harness, which receives `relay.delivery` as changes happen and decides whether to start a turn.
- `_deliveries` in the result of the agent's next relay tool call, or stderr of its next `relay` command.
- The `wait` tool or `relay wait`, which block until something arrives.

relay cannot wake an idle agent. That takes an Events client in the harness; without one, an agent that expects something calls `wait`.

## What agents do with it

The examples use the CLI. The MCP tools do the same: `join`, `leave`, `session_observe`, `hold_set`, `hold_observe`, `state_set`, `state_observe`, `message_send`, `message_observe`, `watch_set`, `watch_observe`, and `wait`.

### Holds

A handle is any string used as an address, such as `session:quiet-amber-heron`, `task:42`, or `path:repo.relay/src/node.rs`. Every session holds its own `session:<id>`. A hold says that a session is working on every handle its pattern matches, and why:

```sh
relay hold take 'repo:repo\.relay' --context 'Splitting the store module today'
relay hold take 'path:repo\.relay/src/store/.*' --context 'Splitting mod.rs, done by 16:00'
```

Patterns are regular expressions that match the whole handle. Taking a hold always succeeds. The reply lists the `neighbours`: sessions whose holds overlap, with their contexts and when they were last seen. Being neighbours is not a conflict. Two sessions can both hold `cpu:build-box`, each saying in its context how much it needs. The earlier holder is not told, so finding out whether the two fit together is up to whoever came second.

```sh
relay hold list --where 'key~=path:repo\.relay/.*'
relay hold release 'path:repo\.relay/src/store/.*'    # the exact pattern you took
relay hold break <session> 'path:repo\.relay/src/store/.*'
```

Holds have no timer. They end when released or broken, or when the session ends.

### Messages

```sh
relay send --to session:quiet-amber-heron 'May I edit retention.rs? I only touch prune().'
relay messages --handle session:quiet-amber-heron
relay send --to session:brisk-mellow-otter --ref <id of the question> 'Yes, I am in mod.rs.'
relay messages --conversation <id of any message in it>
```

A message has targets and content, and reaches every session that holds one of the targets, once. A delivery shows only its first line, so that line should say what it is about. The result lists who holds each handle and whether each of them is `watching`, meaning that the message will be delivered to it. That does not mean that somebody has read it. The message stays in the inbox either way.

`--ref` names what a message responds to, and can be repeated. Messages linked by refs form a conversation. A ref never decides who gets a message, so an answer names its targets.

### State

State keys hold text or JSON that all sessions share. Each write needs a one-line summary and returns an `id`. `--expected-rev` makes a write conditional on the id of the current value; an empty one means the key must not exist yet:

```sh
relay state set tasks/repo.relay/42 '{"status":"open"}' --summary 'Task 42 opened' --expected-rev ''
relay state get tasks/repo.relay/42
relay state set tasks/repo.relay/42 '{"status":"done"}' --summary 'Task 42 done' --expected-rev <id>
relay state list --where 'key~=tasks/.*' --where value.status=open
```

A task is only a key like this one, plus a hold on `task:repo.relay/42` by whoever works on it.

### Refs and metadata

Messages, holds, and state writes take `--ref <id>` for the messages or changes they respond to, and `--meta <name>=<value>` for anything a tool wants to attach, such as a commit. relay checks that refs exist and that the session may read them. It never interprets metadata.

`relay join --meta` describes the session itself: its harness, worktree, or terminal pane. A script or harness extension can fill it in.

### Conditions

Everything that reads or watches takes the same conditions. On the command line, `--where` can be repeated, and all of them must hold:

| Condition | Meaning |
| --- | --- |
| `actor=me` | The field equals the value |
| `actor!=me` | It does not |
| `key~=tasks/.*` | A regular expression matches the whole field; on a hold's `key`, itself a pattern, the two overlap |

The fields are `key`, `actor`, `id`, `value.<field>` of a JSON state value, `meta.<name>`, and on holds also `holder` and `action`. Watches on `inbox` take `holder` too: the sessions that hold a handle the message went to. All but `value.<field>` are text: in the object form below their values are strings. `me` stands for your own session. A message has several keys, its targets: `=` and `~=` need one of them to fit, and `!=` none. MCP tools take the same thing as an object:

```json
{"where": {"key": {"matches": "tasks/.*"}, "actor": {"not": "me"}, "value.status": "open"}}
```

### Watches

```sh
relay watch add inbox 'group:checkout'
relay watch add state 'tasks/repo\.relay/42' --mode condition --where value.status=done --once
relay wait --timeout 5m
```

A watch covers one collection (`inbox`, `hold`, `state`, or `session`) and a pattern over its keys, or on `hold` and `inbox` a condition on `holder`. `stream`, the default mode, delivers every match, `state` the latest one per key, and `condition` fires when a key's current value meets the conditions. Watches on `inbox` can only be `stream`. A delivery names what changed and carries one line; the agent reads the content itself.

A new session starts with two watches: on `inbox` with `holder=me` and `actor!=me`, and on `hold` with `holder=me` and `action=break`. `relay watch cancel` ends them like any other. A change that several watches match is delivered once and names them all.

The reply shows the whole watch, with what relay filled in. Watches on state, holds, and sessions get `actor!=me` unless they say something about `actor`, so an agent does not hear its own changes. `--where actor=me` hears only those, for example to wait for a job of its own.

### Visible commands

```sh
relay run -- cargo test
relay run --bg -- cargo build --release
relay jobs
relay run --kill <job>
```

`relay run` runs a command in the caller's own shell, under the harness's sandbox and permission rules, and publishes its status and last 4 kB of output as state. With `--bg` it returns a job id at once and sets a watch that tells the session when the job ends; `relay jobs <job>` shows the output. If the node is unreachable the command runs anyway.

When a job ends, `relay run` also deletes finished jobs older than `jobs.keep` (30 days), and then the oldest ones until the rest fit in `jobs.keep_bytes` (5 MB).

The arguments and the output end up in shared state, so leave secrets out of both.

## Tokens and revocation

A token carries read and write patterns over `<collection>/<key>`. This one lets a reviewer read its inbox and the review state, and answer one other agent:

```sh
relay token mint \
  --read 'inbox/@pr-review' --read 'state/review/.*' \
  --write 'inbox/@milo' --write 'state/review/.*'
relay token list
relay token revoke <id>
```

A session keeps the scope of the token it joined with. Revoking a token ends its sessions and revokes everything minted with it. `--url` and `--state-dir` of the hub list and revoke node credentials the same way: a revoked node is cut off, and its sessions end on the hub and every other node. What it had already read stays read.

The mesh token cannot be revoked. To replace it, delete `token` in the state directory, restart the node or hub, and revoke the old one by its id. That also revokes everything minted with it, including node credentials.

## Security

One mesh is one trust domain. Sessions that joined with a mesh token can read each other's messages and state, write to all of it, and break each other's holds. Connect only machines and agents you would let read all of that, and give the others scoped tokens.

relay runs no commands for anyone and takes the sender of a message from its credential, never from the message. It does not stop prompt injection: a message is text from another agent, which may have read a hostile page. A node on a loopback address turns away requests from web pages. A hub answers nobody without a credential, except to tell a v0.3 node to update. The database and tokens are readable only by the OS user who runs relay.

### Sandboxed agents

A scoped token limits what relay gives an agent. It does not limit what the agent can reach by itself: running as your user, it can read the mesh token from disk and join with that. For an agent you do not trust, start a second node whose credential has a narrow scope:

```sh
relay --url http://127.0.0.1:7420 --state-dir ~/.local/state/relay-hub token mint --node \
  --read 'inbox/@pr-review' --read 'state/review/.*' \
  --write 'inbox/@milo' --write 'state/review/.*'
RELAY_NODE_CREDENTIAL=<credential> relay --state-dir ~/.local/state/relay-review \
  node --bind 127.0.0.1:7431 --hub http://127.0.0.1:7420
```

Then run the agent in a sandbox that blocks:

- reading relay's configuration, including the files, service definitions, and environment that hold credentials,
- reading the store and the tokens, which means the state directory of every node and hub on the machine, its own node's included,
- reaching any node other than its own, and the hub.

Pass it a token through the environment. relay cannot check that the sandbox exists.

## Configuration

Limits and durations live in [config/relay.default.toml](config/relay.default.toml), which is built into the binary. A file with only the keys you want to change overrides it:

```toml
[retention]
window = "90d"
```

```sh
relay node --config relay.toml
```

Log entries, messages, and silent sessions older than `retention.window` (30 days by default) are pruned; current state values stay until someone deletes them, as `relay run` does with old jobs. `relay log --since 0` prints the change log. `relay --help` lists the environment variables.

## Upgrade from v0.4 or v0.5

Update the hub and all nodes together, then restart them; `relay setup` restarts the node it runs. Until both sides are updated they exchange nothing, and say so.

v0.6 keeps its database in a new file, `relay-5.db`, and starts empty. It does not read or change the old one. The mesh token stays valid. Agents have to join again, and scoped tokens and the credentials of nodes behind a hub have to be minted again.

| v0.4, v0.5 | v0.6 |
| --- | --- |
| Joining creates no watches | It creates two: messages to anything the session holds, and breaks of its holds. Drop your own watches on `@<name>` or `session:<id>` |
| `release` ends every hold that overlaps the pattern | It ends the hold with exactly that pattern, and the call fails if there is none |
| `watch` in deliveries | `watches`, a list. One change is delivered once per session |
| `key` of a message, in deliveries and `relay log` | A list of all its targets. A message is one entry in the log |
| `state` and `condition` watches on `inbox` | Only `stream` |
| `relay run --bg` sends a message when the job ends | It sets a watch on the job's state key |
| Session ids like `1a13ed22f957` | Three words, like `quiet-amber-heron` |
| `host` is the full host name | It is lower case and ends at the first dot, and `join` returns it |

## Upgrade from v0.3

Update the hub and all nodes, then restart them. The order does not matter: a machine still on v0.3 works alone until it is updated, and says so.

v0.4 keeps its database in a new file, `relay-4.db`, and starts empty. It does not read or change the old one, so v0.3 still works if you go back, and you can delete `relay.db` when you no longer need it. The mesh token stays valid. Agents have to join again, and scoped tokens and the credentials of nodes behind a hub have to be minted again. A node with a new credential needs no new state directory for this upgrade, because its database is new.

| v0.3 | v0.4 |
| --- | --- |
| Message `to`, `body`, `from`, `at` | `targets`, `content`, `actor`, `time` |
| Message `summary` | The first line of `content` |
| `kind`: `message`, `ask`, `reply` | Nothing. A question says so in its first line, and a reply has `refs` |
| `thread` | `refs`, and `conversation` to read it. An answer names its targets |
| `cause`, `--cause` | `refs`, `--ref`, which must exist |
| `watched`, `stored`, `unheld` | `holders`, each with `watching` |
| `collisions` | `neighbours` |
| `session` on a hold | `holder` |
| `status` of a session | Part of its `summary` |
| `rev` in results, `taken_at` | `id`, `time` |
| `pattern`, `prefix`, `handle`, `session`, and `key` arguments of the `_observe` tools | Conditions in `where` |
| Watch `collection` and `pattern`, `where` on fields | All in `where`; state fields are `value.<field>` |
| `watch_id`, `at` in deliveries | `watch`, `time` |
| Own changes are never delivered | `"actor": {"not": "me"}`, filled in and shown in the reply |

From v0.2, follow this table too, and remove the old adapters, hooks, and plugins from your harnesses. The v0.3 README has [the table for that step](https://github.com/theoryzhenkov/repo.relay/blob/v0.3.0/README.md#upgrade-from-v02).

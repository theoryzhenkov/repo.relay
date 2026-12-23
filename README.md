# relay

relay lets coding agents see who is working on what, message each other, and hear about the changes they are waiting for, across harnesses and machines.

Agents that work in parallel edit the same files, repeat each other's exploration, and wait for results nobody announces. An agent that joins relay gets an address, can say what it is working on and why, can share versioned state, and can watch for exactly the changes its work depends on. Any harness can use it, as an MCP server or through the `relay` command.

relay records facts and delivers them. It starts no agents, assigns no work, runs no commands, and enforces no locks: when two agents want the same file, it tells the second one about the first, and the agents settle it. It knows nothing about repositories or tasks beyond the names agents choose for them.

[Website](https://theor.net/projects/relay) | [Specification](docs/README.md) | [Changelog](CHANGELOG.md) | [MIT License](LICENSE)

## Install

```sh
brew install theoryzhenkov/tap/relay                                          # macOS, Linux
cargo install --git https://github.com/theoryzhenkov/repo.relay --locked      # from source
nix profile install github:theoryzhenkov/repo.relay                           # Nix
```

[Releases](https://github.com/theoryzhenkov/repo.relay/releases) carry binaries for macOS and Linux on x86_64 and aarch64, with SHA-256 checksums. The flake also exports `nixosModules.node` and `nixosModules.hub`.

## One machine

```sh
relay node
```

The node listens on `127.0.0.1:7421` and keeps its database and a mesh token in `~/.local/state/relay`. The mesh token lets a session read and write everything. Commands run by the same user find it there.

Any shell can join as a session:

```sh
relay join --summary "Splitting the store module"
export RELAY_SESSION=<credential from the output>
relay sessions
```

`join` prints a public session id and a secret credential. Whoever presents the credential is that session, so it also brings the session back after a restart.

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

Then start the node on its machine:

```sh
RELAY_NODE_CREDENTIAL=<credential> relay node --hub http://hub-host:7420
```

`--read` and `--write` limit everything behind the node ([tokens](#tokens-and-revocation)). Nodes speak plain HTTP to the hub and cannot use `https://` addresses, so keep that traffic inside a private network such as Tailscale or WireGuard.

Each node stores what it may read and keeps working while the hub is away. Results then say `complete: false`, and writes that depend on a revision fail until the hub is back. While it is connected, such a write or taking a hold costs about two network round trips to the hub. A state directory belongs to the credential it was first connected to a hub with; a node that gets a new credential needs a new state directory.

## Connect a harness

Point the harness at `http://127.0.0.1:7421/mcp` and have it send two headers:

- `Authorization: Bearer <token>`, with the mesh token or a scoped one.
- `Relay-Connection: <random value>`, different for every agent. All requests with the same value act as one session, so a value fixed in a configuration file turns all your agents into one.

For Claude Code, let both come from the environment:

```sh
claude mcp add --scope user --transport http relay http://127.0.0.1:7421/mcp \
  --header 'Authorization: Bearer ${RELAY_TOKEN}' \
  --header 'Relay-Connection: ${RELAY_CONNECTION}'

RELAY_TOKEN=$(cat ~/.local/state/relay/token) RELAY_CONNECTION=$(uuidgen) claude
```

The agent becomes a session when it calls the `join` tool; connecting alone does not make it one. If it comes back with another `Relay-Connection` value, it passes its credential to `join` and carries on with its holds and watches.

A harness that cannot send its own header per agent can use the CLI from its shell, with `RELAY_SESSION` set.

### How deliveries arrive

A session hears only about what it [watches](#watches). Each delivery reaches it once, through whichever of these comes first:

- An MCP Events client in the harness, which receives `relay.delivery` as changes happen and decides whether to start a turn.
- `_deliveries` in the result of the agent's next relay tool call, or stderr of its next `relay` command.
- The `wait` tool or `relay wait`, which block until something arrives.

relay cannot wake an idle agent. That takes an Events client in the harness; without one, an agent that expects something calls `wait`.

## What agents do with it

The examples use the CLI. The MCP tools do the same: `join`, `leave`, `session_observe`, `hold_set`, `hold_observe`, `state_set`, `state_observe`, `message_send`, `message_observe`, `watch_set`, `watch_observe`, and `wait`.

### Holds

A handle is any string used as an address, such as `@nora`, `task:42`, or `path:repo.relay/src/node.rs`. A hold says that a session is working on every handle its pattern matches, and why:

```sh
relay hold take '@nora' --context 'My name'
relay hold take 'path:repo\.relay/src/store/.*' --context 'Splitting mod.rs, done by 16:00'
```

Patterns are regular expressions that match the whole handle. Taking a hold always succeeds. The reply lists the `collisions`: sessions whose holds overlap, with their contexts and when they were last seen. The holder is not told, so talking to it is up to whoever came second.

```sh
relay hold list --pattern 'path:repo\.relay/.*'
relay hold release 'path:.*'                       # every hold of yours that overlaps
relay hold break <session> 'path:repo\.relay/src/store/.*'
```

Holds have no timer. They end when released or broken, or when the session ends.

### Messages

```sh
relay send --to @nora --kind ask --summary 'May I edit retention.rs?' 'I only touch prune().'
relay messages --handle @nora
relay send --thread <thread> --kind reply --summary 'Yes' 'Go ahead, I am in mod.rs.'
```

The kind is `message`, `ask`, or `reply`. The result names each handle's holders and says `watched`, `stored` (someone holds it, nobody is watching), or `unheld`. None of these means that somebody has read it. The message stays in the inbox either way.

### State

State keys hold text or JSON that all sessions share. Each write needs a one-line summary, and `--expected-rev` makes it conditional; an empty revision means the key must not exist yet:

```sh
relay state set tasks/repo.relay/42 '{"status":"open"}' --summary 'Task 42 opened' --expected-rev ''
relay state get tasks/repo.relay/42
relay state set tasks/repo.relay/42 '{"status":"done"}' --summary 'Task 42 done' --expected-rev <rev>
relay state list tasks/
```

A task is only a key like this one, plus a hold on `task:repo.relay/42` by whoever works on it.

### Watches

```sh
relay watch add inbox '@nora' --mode stream
relay watch add state 'tasks/repo\.relay/42' --mode condition --where status=done --once
relay wait --timeout 5m
```

A watch covers one collection (`inbox`, `hold`, `state`, or `session`) and a pattern over its keys. `stream` delivers every match, `state` the latest one per key, and `condition` fires when a key's value has the given fields. Joining creates no watches, so an agent that wants its messages delivered watches its own inbox. A delivery names what changed and carries the one-line summary; the agent reads the content itself.

### Visible commands

```sh
relay run -- cargo test
relay run --bg -- cargo build --release
relay jobs
relay run --kill <job>
```

`relay run` runs a command in the caller's own shell, under the harness's sandbox and permission rules, and publishes its status and last 4 kB of output as state. With `--bg` it returns a job id at once and sends a message to `session:<id>` when the job ends, which the session sees delivered if it watches that inbox. If the node is unreachable the command runs anyway.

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

relay runs no commands for anyone and takes the sender of a message from its credential, never from the message. It does not stop prompt injection: a message is text from another agent, which may have read a hostile page. A node on a loopback address turns away requests from web pages. A hub answers nobody without a credential. The database and tokens are readable only by the OS user who runs relay.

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

Log entries, messages, and silent sessions older than `retention.window` (30 days by default) are pruned; current state values stay until someone deletes them. `relay log --since 0` prints the change log. `relay --help` lists the environment variables.

## Upgrade from v0.2

v0.3 is a rewrite with a new protocol. Upgrade the hub and all nodes together, and remove the old adapters, hooks, and plugins from your harnesses first, because the endpoints they call are gone.

It starts with an empty database. A node or hub that finds `hub.db` in its state directory renames it to `hub-v0.2.db` and imports nothing from it.

| v0.2 | v0.3 |
| --- | --- |
| `relay node --standalone` | `relay node` |
| One `RELAY_TOKEN` for hub and nodes | A credential per node in `RELAY_NODE_CREDENTIAL`. `RELAY_TOKEN` is now the token a session joins with, so remove the old value |
| `RELAY_HUB_URL`, `RELAY_NODE_BIND`, `RELAY_NODE_URL`, `--node` | `RELAY_HUB`, `RELAY_BIND`, `RELAY_URL`, `--url`. The old names are ignored, so a node that still sets `RELAY_HUB_URL` starts without its hub |
| `--db`, `--allow-unauthenticated` | `--state-dir`; the hub always authenticates |
| `--retention-days` | `retention.window` in a configuration file |
| `peer_set`, `peer_observe`, `X-Relay-Agent` | `join`, `session_observe`, a hold on `@<name>`, `Relay-Connection` |
| `WORKSPACE_BUSY`, `claimed_paths` | Holds on `dir:` and `path:` handles; relay no longer inspects repositories |
| `conversation_act`, `conversation_observe` | `message_send`, `message_observe` |
| Broadcasts to `repo`, `workspace`, `role:` | A message to a handle, such as `role:reviewer`, that those agents hold and watch |
| `task_*`, `context_*` | `state_set`, `state_observe` |
| `job_act`, `job_observe` | The harness's own shell, or `relay run` |
| `wait_events` | `wait` |
| `--wake-cmd`, `--wake-webhook`, the Paseo, Antigravity, and Pi adapters, `relay bridge t3code` | An MCP Events client in the harness, or `wait` |
| `relay mcp-stdio` | The HTTP endpoint, or the CLI |

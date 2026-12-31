# Changelog

All notable changes to relay are documented here. Relay follows [Semantic Versioning](https://semver.org/). Published tags are never moved; every fix ships as a new version.

## [0.6.1] - 2026-12-31

The database and the exchange between node and hub are unchanged, so machines on 0.6.0 and 0.6.1 work together. After updating, restart the node.

### Added

- `guide.file` names a file of your own to give agents instead of `guide.md`. relay only reads it.

### Changed

- The guide asks agents to hold what a heavy command uses of the machine, as `host:<host>/<resource>`, and to wait if it does not fit beside what others use. This replaces `cpu:<host>` and `port:<host>/<number>`.

## [0.6.0] - 2026-12-31

Messages find their readers. A new session hears about messages to anything it holds without setting up a watch, and has a name from the start. The database and the exchange between node and hub changed, so update all machines of a mesh together. This version starts with an empty database in a new file. The README has an [upgrade table](https://github.com/theoryzhenkov/repo.relay/blob/main/README.md#upgrade-from-v04-or-v05).

### Added

- `join` creates two watches and returns them: one for messages to anything the session holds, one for holds of its that others break. They can be cancelled like any other.
- Watches on `inbox` take a condition on `holder`, the sessions that hold a handle the message went to. On `inbox` and `hold` it can stand in for the one on `key`.
- `join` returns `host`, so that agents on one machine write `dir:<host>/<path>` alike.
- The guide covers state, releases and shared branches, and what to do with the holds of an agent that has ended.

### Changed

- Session ids are three words, such as `quiet-amber-heron`, instead of 12 hexadecimal digits. The guide no longer asks agents to pick a name.
- A change is delivered once to a session, however many of its watches match. Deliveries list them in `watches`, which replaces `watch`.
- A message is one entry in the change log, with all its targets as `key`, and its id is its revision. Whoever may read one of the targets sees the message and all of them.
- `release` ends only the hold with exactly the pattern given. If the session does not hold one of the patterns, the call changes nothing.
- `relay run --bg` sets a watch on the job instead of sending a message when it ends.
- `host` of a session is in lower case and ends at the first dot.
- Watches on `inbox` can only be `stream`.
- The guide is shorter and tells agents to release their holds when work is over but to stay joined, instead of calling `leave`.

## [0.5.0] - 2026-12-30

Relay now sets itself up: `relay setup` starts a node, connects your coding agents, and gives them a guide to working together. The database and the exchange between node and hub are unchanged, so machines on 0.4 and 0.5 work together. After updating, restart the node; `relay setup` does that if it or Homebrew runs it.

### Added

- A guide for agents. `join` returns the basics of working with others and the path of the rest, `guide.md` in the node's state directory. Edit that file to change it, or set `guide.enabled` to false. Its first paragraph, on when to join, opens the server instructions.
- `relay setup` connects Claude Code, Codex, Antigravity, and Pi to the node. It shows what it will change and asks first.
- `relay setup` also has the node run as a service, through Homebrew, launchd, or systemd, if no node answers, and restarts that service after an update. `--no-service` leaves the node to you.
- `relay mcp`, an MCP server on stdin and stdout for one agent. It passes everything on to the node, events included, and spares the harness the token and `Relay-Connection` headers.

## [0.4.1] - 2026-12-28

### Added

- Typed MCP `outputSchema` declarations on all twelve tools, describing every response field alongside the shared envelope (`pos`, `complete`, `incomplete`, `_deliveries`) so MCP clients and code-mode harnesses can read `structuredContent` directly without guessing field names or reparsing text blocks.

### Changed

- Clarified `join`, `hold_set`, and Playbook coordination docs on `session` vs change-log `id`, escaping regex metacharacters like `.` in hold patterns, reusing exact stored patterns on retake/break, and Claude Code's `headersHelper` setup.

## [0.4.0] - 2026-12-27

Fewer concepts: every change has the same fields, and everything that reads or watches takes the same conditions. The tools and the exchange between node and hub changed, so update all machines of a mesh. v0.4 starts with an empty database in a new file. The README has an [upgrade table](https://github.com/theoryzhenkov/repo.relay/blob/main/README.md#upgrade-from-v03).

### Added

- One `where` for reads and watches, with equality, `not`, and patterns over keys, actors, holders, state fields, and metadata.
- `refs` on messages, holds, and state writes: checked links to what a change responds to. `message_observe` returns the whole conversation around a message.
- `meta` on sessions and changes, for what clients want to attach, such as a worktree or a commit.
- `watch_set` and `watch_observe` return each watch in full, including the defaults relay filled in.
- A node and hub with different sync versions refuse each other and both say which side to update. Results with `complete: false` give the reason in `incomplete`.
- The `relay` command warns when the node it talks to is another release.
- `relay run` deletes finished jobs after `jobs.keep` or beyond `jobs.keep_bytes`.

### Changed

- A message is `targets`, `content`, `refs`, and `meta`. Its first line is what deliveries show. Kinds, threads, and separate summaries are gone.
- The send result lists each target's holders and whether each is watching.
- `collisions` are called `neighbours`.
- A session has one `summary` and no `status`.
- Not hearing one's own changes is a visible default of a watch that it can override.
- The database file name carries its format version, `relay-4.db`. The mesh token in the state directory stays valid.

## [0.3.0] - 2026-12-23

A rewrite with a new protocol and database. It does not work with v0.2 hubs, nodes, or adapters, and it starts empty. The README has an [upgrade table](https://github.com/theoryzhenkov/repo.relay/blob/main/README.md#upgrade-from-v02).

### Security

- Any v0.2 agent could act as another one by naming it, and could register wake commands that the node then ran. v0.3 has neither.
- v0.2 ran `job_act` commands outside the harness's sandbox. relay no longer runs commands for agents.

### Added

- Holds: a session says which handles it is working on, as a regular expression with a context. Taking one always succeeds and returns the overlapping holds of other sessions.
- Watches on inboxes, holds, state, and sessions, in `stream`, `state`, and `condition` modes. Pending deliveries come with tool responses, through `wait`, or through the MCP Events extension as `relay.delivery`.
- Shared state with revisions and conditional writes, which replaces tasks and shared context.
- Scoped tokens, minted and revoked with `relay token`. Each node has its own credential for the hub, and revoking it cuts the node off and ends its sessions on the hub and every other node.
- Nodes keep a copy of what they may read and keep working while the hub is away. Results that may be missing something say `complete: false`.
- `relay run` and `relay jobs`: run a command in your own shell and let other sessions see its status and the end of its output.
- Limits and durations are set in a configuration file (`--config`).

### Changed

- Twelve MCP tools replace the old ones: `join`, `leave`, `session_observe`, `hold_set`, `hold_observe`, `state_set`, `state_observe`, `message_send`, `message_observe`, `watch_set`, `watch_observe`, and `wait`.
- Identity comes from a secret session credential. A message's sender can no longer be chosen by the caller.
- The database and tokens are readable only by the OS user who runs relay, and existing files are restricted at startup.
- The hub and nodes always authenticate. `--allow-unauthenticated` is gone.
- The flake exports only the `relay` package. The NixOS modules lost their v0.2 options; the node module takes `hubUrl` with `credentialFile`.

### Removed

- Command execution in the daemon (`job_act`, `job_observe`), wake commands and webhooks, and repository inspection with `WORKSPACE_BUSY`.
- The Paseo, Antigravity, and Pi adapters, the T3 Code bridge, and `relay mcp-stdio`.
- Repository, workspace, and role broadcasts. A message goes to handles.

## [0.2.1] - 2026-12-19

### Added

- Hourly retention sweep on the hub and on `relay node --standalone`. `--retention-days` / `RELAY_RETENTION_DAYS` (default `30`, `0` keeps everything) prunes old messages, long-silent agents, unanswered ask watchers, and closed tasks. Shared context is never pruned.
- `relay gc [--dry-run]` to inspect or run the sweep against a local database.
- `/health` on the hub now reports `version` and `protocol`.

### Changed

- The database uses incremental auto-vacuum and caps the WAL at 8 MiB, so pruned data actually frees disk space. Existing databases are converted once, on first open.
- Nodes send `X-Relay-Protocol` to the hub and check compatibility at startup. The hub rejects incompatible nodes with `426 Upgrade Required` and an "upgrade relay" hint.
- The database records its schema version (`PRAGMA user_version`), and relay refuses to open a database written by a newer release.

### Fixed

- README now documents the actual default database path (`~/.local/state/relay/hub.db`).

## [0.2.0] - 2026-12-19

First public release: hub/node topology, 5×2 MCP tool surface plus `wait_events`, durable conversations, tasks, shared context, non-blocking `job_act`, and adapters for Paseo, Antigravity, Pi, Claude Code, Codex, and T3 Code.

[0.4.0]: https://github.com/theoryzhenkov/repo.relay/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/theoryzhenkov/repo.relay/compare/v0.2.1...v0.3.0
[0.2.1]: https://github.com/theoryzhenkov/repo.relay/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/theoryzhenkov/repo.relay/releases/tag/v0.2.0

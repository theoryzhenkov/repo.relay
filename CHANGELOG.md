# Changelog

All notable changes to relay are documented here. Relay follows [Semantic Versioning](https://semver.org/). Published tags are never moved; every fix ships as a new version.

## [0.2.2] - 2026-12-22

### Security

- An MCP session's identity is fixed once the harness sets it (`X-Relay-Agent`) or the agent claims it with `agent_id` on an early call. Later `agent_id` arguments are ignored, so an agent can no longer act as another one by naming it in a tool call.
- Agents can no longer register wake commands or webhooks. `wake` is gone from `peer_set` and `/api/peer`, and `/api/wake/{agent_id}` is removed; wake targets come only from the node's `--wake-*` flags.
- The README states what relay does not protect against: `job_act` runs outside harness sandboxes, and everyone holding the token shares one trust domain.

### Changed

- A name, id prefix, or alias that matches several agents is now an error listing the candidates. Relay used to pick the most recently seen one.
- An exact name match wins over an id prefix match.
- The Pi extension delivers wakeups as custom messages (`pi.sendMessage`), so they no longer look like something the user typed.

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

[0.2.2]: https://github.com/theoryzhenkov/repo.relay/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/theoryzhenkov/repo.relay/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/theoryzhenkov/repo.relay/releases/tag/v0.2.0

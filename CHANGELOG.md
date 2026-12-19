# Changelog

All notable changes to relay are documented here. Relay follows [Semantic Versioning](https://semver.org/). Published tags are never moved; every fix ships as a new version.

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

[0.2.1]: https://github.com/theoryzhenkov/repo.relay/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/theoryzhenkov/repo.relay/releases/tag/v0.2.0

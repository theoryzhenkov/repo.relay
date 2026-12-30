# Agent Instructions

## Project

`relay` is a coordination service for coding agents that works with any harness. Sessions take holds on handles, message each other, share versioned state, and watch for changes. `docs/L0-relay.md` says what relay is and is not; the L1 specs next to it define the behaviour.

## Architecture principles

- **relay runs nothing.** The daemon starts no process and executes no configured command. `relay run` is a client: it runs the command in the caller's own shell and only publishes the result.
- **relay interprets nothing.** Handles, state keys, and statuses are strings. Repositories and tasks are conventions, not features.
- **Holds never block.** Taking a hold always succeeds and returns the neighbours; the taker coordinates.
- **Every change has the same fields.** `id`, `actor`, `time`, `refs`, and `meta` mean the same on messages, holds, state, and sessions, and reads and watches share one `where`.
- **No hidden defaults.** What relay fills in for a caller is in its reply.
- **Every change goes through one log.** Holds, messages, state, and sessions are entries in the change log, and watches and sync read from it.
- **One binary, two roles.** `relay node` serves agents on one machine. `relay hub` connects nodes and serves no agents.
- **The node knows no harness.** Harnesses connect through MCP, the MCP Events extension, or the CLI. `relay setup` writes their configuration, and nothing else may name one.

## Layout

- `src/store/`: the SQLite store and all rules about sessions, holds, messages, state, watches, and tokens.
- `src/node.rs`, `src/mcp.rs`, `src/link.rs`: the servers, the MCP surface, and the connection to the hub.
- `src/cli.rs`, `src/cli/`: the commands, including `relay run`, `relay mcp`, and `relay setup`.
- `config/relay.default.toml`: every limit and duration. New ones belong there, not in the code.
- `playbook/`: what agents elsewhere are told about relay.
- `theornet/`: the page at theor.net/projects/relay. Pushing it to `main` publishes it; `just site` previews it.

## Conventions

- Use `jj` for version control.
- Use `just` for common tasks (`just test`, `just lint`, `just fmt`). `just dev-node` and `just dev-mesh` run servers with their own state and ports; do not test against the node on port 7421.
- Documentation follows SPECial (`special.conf.toml`). A test links to the section it covers, followed by the assertion ID, in a comment above it: `// @special: docs/<area>/L1-<area>#<section> <assertion-id>`.
- Commands in the README are meant to run as written.

# Agent Instructions

## Project

`relay` is a standalone, harness- and orchestrator-agnostic coordination service for coding agents. It provides live messaging, durable tasks, repo-scoped shared context, read-only `jj`/`git` workspace awareness, and a non-blocking primary command runner (`exec`).

## Architecture Principles

- **Never mutate workspaces behind an agent's back**: `src/repo.rs` is strictly read-only. Warn agents when a workspace is busy; let agents follow their coordination protocol (`agents.files`) to decide what to do.
- **Never block the agent loop**: `exec` enforces a capped grace window (`wait_ms`, default `1500ms`, max `5000ms`, `0` for immediate launch-and-sleep) and interrupts early if an urgent event arrives.
- **Single binary, two roles**: `relay hub` (central SQLite + event router, tailnet-ready) and `relay node` (local Streamable HTTP MCP + local job runner + wakeup adapters + optional `--standalone` embedded hub).
- **Thin harness adapters**: Keep business logic in `relay`, not in Paseo/Pi/Antigravity glue.

## Conventions

- Use `jj` for version control.
- Use `just` for common tasks (`just test`, `just check`, `just lint`).
- Documentation follows SPECial (`special.conf.toml`).

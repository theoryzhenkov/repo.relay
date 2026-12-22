---
name: coordination
description: Conventions for working alongside other agents over relay. Use when several agents work in parallel, when a hold collides, or when messaging, handing work to, or waiting for another agent.
---

# Coordination

The full conventions are in `{{AGENT_HOME}}/docs/relay/L1-relay-coordination.md`; `{{AGENT_HOME}}/docs/relay/L0-relay.md` explains the concepts.

- **Joining:** `join` with a one-line summary makes the agent visible and returns the credential that resumes its session.
- **Inbox:** joining creates no watches. Messages are delivered only to a session that watches its own handles, `session:<id>` and any `@<name>` it holds.
- **Handles:** `dir:<host>/<path>` for a working copy, `path:<repo>/<file>` for files, `task:<repo>/<id>` for a task, `@<name>` for an agent or person. Patterns are regular expressions over the whole handle.
- **Hold contexts:** why it is held, what will change, and when it should end.
- **Collisions:** a hold never blocks anyone and the holder is not told about an overlap. The session that took the later hold coordinates, before changing what both hold.
- **Messages:** `ask` expects a `reply`. `watched`, `stored`, and `unheld` describe who may see a message, not whether it was read.
- **Shared results:** findings and task status live in state keys such as `tasks/<repo>/<id>`, where others can watch them.
- **Waiting:** a watch plus `wait` replaces polling.

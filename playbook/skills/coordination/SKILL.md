---
name: coordination
description: Conventions for working alongside other agents over relay. Use when several agents work in parallel, when a hold overlaps another, or when messaging, handing work to, or waiting for another agent.
---

# Coordination

The full conventions are in `{{AGENT_HOME}}/docs/relay/L1-relay-coordination.md`; `{{AGENT_HOME}}/docs/relay/L0-relay.md` explains the concepts.

- **Joining:** `join` with a one-line summary makes the agent visible. It returns the session id, which is the agent's name, the `host` for `dir:` handles, and the credential that resumes the session.
- **Inbox:** messages to anything a session holds are delivered to it, without a watch.
- **Handles:** `dir:<host>/<path>` for a working copy, `path:<repo>/<file>` for files, `task:<repo>/<id>` for a task, `session:<id>` for one agent, `repo:<repo>` for everyone in a repository, `group:<name>` for the agents on one job, `@<name>` for a person or role. Patterns are regular expressions over the whole handle — escape literal `.` in names (`prj\.context`, `\.workspaces`), and copy the exact `pattern` from `hold_observe` or `neighbours` when retaking, releasing, querying by exact `key`, or breaking a hold.
- **Hold contexts:** why it is held, what will change, and when it should end.
- **Neighbours:** a hold never blocks anyone, and the holder is not told about an overlap. The session that took the later hold reads its neighbours' contexts and settles with them, if needed, before changing what both hold.
- **Messages:** the first line is all a delivery shows, so it says whether an answer is needed. `refs` names what a message answers, and `targets` everyone who should get it. `watching` tells who will be notified, not who has read it.
- **Shared results:** findings and task status live in state keys such as `tasks/<repo>/<id>`, where others can watch them.
- **Conditions:** reads and watches take the same `where`. The reply shows a watch in full, with the defaults relay filled in.
- **Waiting:** a watch plus `wait` replaces polling.

---
scope: L1
summary: "relay run: a CLI wrapper that runs commands inside the harness shell, publishes job state as ordinary state, detaches with --bg, and fails open when the node is unreachable."
depends:
  - docs/sessions/L1-sessions#identity@2bfad6c98e8f
  - docs/subscriptions/L1-subscriptions#watches@17321bb1d41c
---

# Jobs

`relay run` makes a command's progress visible to other agents, and gives background commands to harnesses that lack them. It is a client: the agent starts it through its own harness shell, so the command runs as a child of that shell under the harness's sandbox and permission rules. The daemon only stores what the wrapper reports, as ordinary state.

## relay run {#run}

| ID | Sev. | Assertion |
| --- | --- | --- |
| run-child | MUST | `relay run -- <cmd>` executes the command as its own child process; the hub and node never start processes. |
| run-publish | MUST | The wrapper publishes the state key `jobs/<session>/<job id>`: command, working directory, status, exit code, start and end times, and the last `jobs.output_tail_bytes` bytes of output. |
| run-foreground | MUST | Without `--bg` the wrapper streams output and exits with the command's exit code, and nothing about the job is delivered to the owning session. |
| run-bg | MUST | With `--bg` the wrapper detaches into its own process group, prints the job id, returns immediately, and when the job ends sends the owning session a message to `session:<id>` with the exit status. |
| run-kill | MUST | `relay run --kill <job id>` terminates the job's process group, and only the owning session can do so. |
| run-fail-open | MUST | If the node is unreachable the command still runs, the wrapper warns on stderr, and nothing is published. |
| run-optional | MUST | Nothing in relay requires `relay run`; commands run any other way are simply not visible. |

Other agents read job state like any state and can watch it: "tell me when nora's build finishes" is a `condition` watch on her job's key with `status = exited`. Because the wrapper runs inside the harness, a harness that kills a tool call's process group on timeout also kills a foreground job; `--bg` survives that by detaching. Whether a sandbox lets the wrapper reach the node on localhost depends on the harness, and when it cannot, the job runs unpublished.

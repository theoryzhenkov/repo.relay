---
scope: L1
summary: "relay run: running a command in the caller's shell, publishing job state, detaching with --bg, failing open, and pruning finished jobs."
depends:
  - docs/sessions/L1-sessions#identity@67c37dc73aa6
  - docs/subscriptions/L1-subscriptions#watches@81856ccec4e3
code:
  - src/cli/run.rs
  - src/cli/process.rs
  - src/cli/publish.rs
  - src/cli/prune.rs
  - tests/jobs.rs
---

# Jobs

`relay run` makes a command's progress visible to other agents, and gives background commands to harnesses that lack them. It is a client: the agent starts it through its own harness shell, so the command runs as a child of that shell under the harness's sandbox and permission rules. The daemon only stores what the wrapper reports, as ordinary state.

## relay run {#run}

| ID | Sev. | Assertion |
| --- | --- | --- |
| run-child | MUST | `relay run -- <cmd>` executes the command as its own child process; the hub and node never start processes. |
| run-direct | MUST | The command behaves as if run directly: same arguments, environment, stdin, exit code or ending signal, and signals; everything it wrote before ending reaches the caller, in order per stream, before the wrapper exits. |
| run-outlive | MUST | A child that outlives the command does not hold up the wrapper and can go on writing to the command's output. |
| run-terminal | MUST | A stdout or stderr that is a terminal is handed to the command untouched, and its output is not captured. |
| run-no-delay | MUST | No answer from the node, and no lack of one, delays the command's output or exit. |
| run-publish | MUST | The wrapper publishes the [job value](#value) under the state key `jobs/<session>/<job id>` when the command starts, at most every `jobs.publish_interval` while its output changes, and when it ends. |
| run-foreground | MUST | Without `--bg` the wrapper stays in the caller's process group, streams output and exits with the command's exit code, and nothing about the job is delivered to the owning session. |
| run-bg | MUST | With `--bg` the wrapper detaches from the caller's process group and terminal, prints the job id, and returns once the node has answered or `jobs.publish_timeout` has passed. |
| run-bg-notify | MUST | With `--bg` the wrapper creates a watch for the owning session that tells it when the job ends: `once`, `condition`, on the state key `jobs/<session>/<job id>`, with `actor` equal to `me` and `value.status` not `running`. It sends no message. |
| run-kill | MUST | `relay run --kill <job id>` ends the process group of a `--bg` job with SIGTERM, and with SIGKILL what is left after `jobs.kill_grace`. Only the owning session can do so, and only on the machine the job runs on. |
| run-kill-refuse | MUST | `--kill` signals nothing and fails when the job runs in the foreground, has ended, was last written by another session, runs on another machine, or when its process id now belongs to a different process. |
| run-fail-open | MUST | If the job cannot be published, because the node is unreachable, it refuses the write, or `RELAY_SESSION` is not set, the command runs all the same. The wrapper warns once on stderr if it knows by the time the command ends; with `--bg` the warning names the process to signal. Once an unreachable node answers, the job is published. |
| run-prune | MUST | After publishing a job's end, `relay run` deletes finished jobs that ended longer than `jobs.keep` ago, and then the oldest finished ones until the values of the rest take at most `jobs.keep_bytes`. It considers every job its session can read and write, whichever session ran it. |
| run-prune-running | MUST | It never deletes the job that just ended or one that may still be running. A `running` job counts as finished if it ran on this host since the last boot and its wrapper is gone. One from this host before its last boot is deleted only for its age, and a `running` job of another host never. |
| run-prune-quiet | MUST | Deleting jobs does not delay the command or publishing its end, and a failure to delete is not reported. |
| run-optional | MUST | Nothing in relay requires `relay run`; commands run any other way are simply not visible. |

Other agents read job state like any state and can watch it: "tell me when nora's build finishes" is a `condition` watch on her job's key with `value.status` equal to `exited`. A session that watches its own job adds `"actor": "me"`.

A foreground command keeps the caller's process group so that terminal job control works and a harness that kills a tool call's group kills the command too. It has no group of its own, so `--kill` refuses it. `--bg` survives the end of the tool call, shell, or terminal by detaching. Its stdin is empty and its output goes only to the published tail, so a command whose whole output matters should write it to a file. Whether a sandbox lets the wrapper reach the node on localhost depends on the harness.

A detached helper process copies the output and does all publishing. It outlives the wrapper for as long as it takes to publish the end, or for `jobs.publish_retry`. The owning session hears of the end through its watch, so a retried publish cannot tell it twice. The delivery carries one line, and `relay jobs <job id>` shows the output.

State has no expiry, so without this every job would leave its value behind for ever. `relay run` does the cleaning because it knows what a job is and the node does not. Jobs therefore go only when another one ends, and with no new jobs the old ones stay, within the budget. A job's age counts from the last change to its key. Watches on `jobs/` keys hear about the deletions unless they ask for `value.status`.

The wrapper asks the node to [keep deliveries](../interface/L1-interface.md#channels), because it cannot show them to the agent. Its requests count as activity of the session, like any others. It sends none while the output does not change, so a session that only waits for a silent job is listed as inactive.

## Job value {#value}

| ID | Sev. | Assertion |
| --- | --- | --- |
| job-fields | MUST | The value holds `command`, `cwd`, `status`, `exit_code`, `signal`, `started_at`, `ended_at`, `background`, `output` (the last `jobs.output_tail_bytes` bytes, with invalid UTF-8 replaced), and the wrapper's `host`, `pid`, `pid_started`, and `boot`. |
| job-status | MUST | `status` is `running`; `exited`, with either `exit_code` or the `signal` that ended the command; or `lost` when the wrapper was killed and the result is unknown. |
| jobs-list | MUST | `relay jobs` lists the jobs the session can read, without their output, and `relay jobs <job id>` shows one with it. A `running` job of this machine whose wrapper is gone is shown as `lost`. |

A job stays `running` in the store when nothing could publish its end: the machine stopped, the node stayed away for longer than `jobs.publish_retry`, or the session ended first. The command itself goes on in the last two cases.

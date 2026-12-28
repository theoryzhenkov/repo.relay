//! `relay run` as its callers see it: the compiled binary around real commands.

mod common;

use std::{
    io::{Read, Write},
    os::{
        fd::{FromRawFd, OwnedFd},
        unix::process::{CommandExt, ExitStatusExt},
    },
    process::{Command, Output, Stdio},
    ptr::null_mut,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use axum::{
    Router,
    http::{HeaderMap, Uri},
};
use common::{Client, TestNode};
use serde_json::{Value, json};
use tempfile::TempDir;

const LIMITS: &str = r#"
[jobs]
publish_interval = "100ms"
publish_timeout = "1s"
publish_retry = "10s"
kill_grace = "500ms"
"#;

/// An agent: a session, and the environment its shell commands run in.
struct Agent {
    session: String,
    credential: String,
    url: String,
    client: Client,
    /// Another session that looks at the jobs. Every response hands over what
    /// is queued, so looking as the agent would take its deliveries.
    observer: Client,
    dir: TempDir,
}

impl Agent {
    async fn join(node: &TestNode) -> Self {
        Self::join_with(node, json!({})).await
    }

    async fn join_with(node: &TestNode, args: Value) -> Self {
        let client = node.client(&uuid::Uuid::new_v4().to_string());
        let joined = client.ok("join", args.clone()).await;
        let observer = node.client(&uuid::Uuid::new_v4().to_string());
        observer.ok("join", args).await;
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("relay.toml"), LIMITS).unwrap();
        Self {
            session: joined["session"].as_str().unwrap().to_owned(),
            credential: joined["credential"].as_str().unwrap().to_owned(),
            url: node.url.clone(),
            client,
            observer,
            dir,
        }
    }

    fn relay(&self, args: &[&str]) -> Command {
        let mut command = self.command(env!("CARGO_BIN_EXE_relay"));
        command.args(args);
        command
    }

    fn command(&self, program: &str) -> Command {
        let mut command = Command::new(program);
        command
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("RELAY_URL", &self.url)
            .env("RELAY_SESSION", &self.credential)
            .env("RELAY_STATE_DIR", self.dir.path())
            .env("RELAY_CONFIG", self.dir.path().join("relay.toml"))
            .current_dir(self.dir.path())
            .stdin(Stdio::null());
        command
    }

    fn sh(&self, script: &str) -> Command {
        self.relay(&["run", "--", "sh", "-c", script])
    }

    /// Starts a detached job and returns its id and what was warned.
    fn background(&self, script: &str) -> (String, String) {
        let mut run = self.relay(&["run", "--bg", "--", "sh", "-c", script]);
        let output = run.output().unwrap();
        assert!(output.status.success(), "{output:?}");
        (text(&output.stdout).trim().to_owned(), text(&output.stderr))
    }

    async fn jobs(&self) -> Vec<Value> {
        let mine = json!({"matches": format!("jobs/{}/.*", self.session)});
        let mine = json!({"where": {"key": mine}});
        let read = self.observer.ok("state_observe", mine).await;
        let values = read["values"].as_array().unwrap().iter();
        values.map(|entry| entry["value"].clone()).collect()
    }

    /// The only job of this session, once it has this status.
    async fn job(&self, status: &str) -> Value {
        eventually(async || {
            let jobs = self.jobs().await;
            assert!(jobs.len() < 2, "{jobs:?}");
            jobs.into_iter().find(|job| job["status"] == status)
        })
        .await
    }

    async fn watch_inbox(&self) {
        let inbox = format!("session:{}", self.session);
        let watch =
            json!({"where": {"collection": "inbox", "key": {"matches": inbox}}, "mode": "stream"});
        self.client
            .ok("watch_set", json!({"create": [watch]}))
            .await;
    }

    /// Writes a job as the session itself.
    async fn write_job(&self, id: &str, job: &Value) {
        let key = format!("jobs/{}/{id}", self.session);
        let set = json!({"key": key, "value": job, "summary": "s"});
        self.client.ok("state_set", set).await;
    }

    fn file(&self, name: &str) -> Option<String> {
        std::fs::read_to_string(self.dir.path().join(name))
            .ok()
            .filter(|text| text.ends_with('\n'))
    }
}

async fn eventually<T>(mut look: impl AsyncFnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(found) = look().await {
            return found;
        }
        assert!(Instant::now() < deadline, "it never happened");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn is_alive(pid: &str) -> bool {
    let ps = Command::new("ps").args(["-o", "stat=", "-p", pid]).output();
    let state = text(&ps.unwrap().stdout);
    !state.trim().is_empty() && !state.trim().starts_with('Z')
}

fn kill(signal: &str, target: &str) {
    let mut kill = Command::new("kill");
    let status = kill.args([signal, "--", target]).status().unwrap();
    assert!(status.success());
}

// @special: docs/jobs/L1-jobs#run run-child
// @special: docs/jobs/L1-jobs#run run-direct
// @special: docs/jobs/L1-jobs#run run-publish
// @special: docs/jobs/L1-jobs#run run-foreground
// @special: docs/jobs/L1-jobs#value job-fields
#[tokio::test(flavor = "multi_thread")]
async fn a_command_behaves_as_if_run_directly_and_is_published() {
    let node = TestNode::start().await;
    let nora = Agent::join(&node).await;
    nora.watch_inbox().await;
    let watch =
        json!({"where": {"collection": "state", "key": {"matches": "jobs/.*"}}, "mode": "stream"});
    nora.client
        .ok("watch_set", json!({"create": [watch]}))
        .await;

    let mut run = nora.sh("cat; printf 'b\\377d' >&2; echo $PPID > ppid; exit 7");
    let mut run = run
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    run.stdin.take().unwrap().write_all(b"in\xfe\0").unwrap();
    let pid = run.id();
    let output = run.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(7));
    assert_eq!(output.stdout, b"in\xfe\0");
    assert_eq!(output.stderr, b"b\xffd");
    assert_eq!(nora.file("ppid").unwrap().trim(), pid.to_string());

    let job = nora.job("exited").await;
    assert_eq!(job["exit_code"], 7);
    assert_eq!(job["signal"], Value::Null);
    assert_eq!(job["background"], false);
    assert_eq!(job["command"].as_array().unwrap()[..2], ["sh", "-c"]);
    let cwd = nora.dir.path().canonicalize().unwrap();
    assert_eq!(job["cwd"], json!(cwd));
    assert_eq!(job["pid"], pid);
    assert!(job["started_at"].as_str() <= job["ended_at"].as_str());
    let output = job["output"].as_str().unwrap();
    assert!(output.contains("in\u{fffd}\0") && output.contains("b\u{fffd}d"));
    // Nothing about it reaches the owner, not even as something it watches.
    let waited = nora.client.ok("wait", json!({"timeout_ms": 200})).await;
    assert_eq!(waited["timed_out"], true, "{waited}");
}

// @special: docs/jobs/L1-jobs#run run-direct
// @special: docs/jobs/L1-jobs#value job-status
#[tokio::test(flavor = "multi_thread")]
async fn signals_reach_the_command_and_its_end_by_one_reaches_the_caller() {
    let node = TestNode::start().await;
    let nora = Agent::join(&node).await;
    let killed = nora.sh("kill -9 $$").output().unwrap();
    assert_eq!(killed.status.signal(), Some(9));
    let job = nora.job("exited").await;
    assert_eq!(
        (&job["signal"], &job["exit_code"]),
        (&json!(9), &json!(null))
    );

    let milo = Agent::join(&node).await;
    let script = "trap 'echo told; exit 3' TERM; echo ready > ready; while :; do sleep 0.02; done";
    let run = milo.sh(script).stdout(Stdio::piped()).spawn().unwrap();
    eventually(async || milo.file("ready")).await;
    kill("-TERM", &run.id().to_string());
    let output = run.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(3));
    assert_eq!(output.stdout, b"told\n");

    let missing = milo.relay(&["run", "--", "no-such-command"]).output();
    assert_eq!(missing.unwrap().status.code(), Some(127));
}

// @special: docs/jobs/L1-jobs#run run-direct
// @special: docs/jobs/L1-jobs#run run-no-delay
#[tokio::test(flavor = "multi_thread")]
async fn a_stuck_node_delays_neither_a_flood_of_output_nor_the_exit() {
    let node = TestNode::start().await;
    let mut nora = Agent::join(&node).await;
    // Accepts connections into its backlog and never answers.
    let stuck = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    nora.url = format!("http://{}", stuck.local_addr().unwrap());
    let long = LIMITS.replace("publish_timeout = \"1s\"", "publish_timeout = \"30s\"");
    std::fs::write(nora.dir.path().join("relay.toml"), long).unwrap();
    let started = Instant::now();
    let mut run = nora.sh("head -c 50000000 /dev/zero; echo end");
    let output = run.output().unwrap();
    assert!(started.elapsed() < Duration::from_secs(20));
    assert_eq!(output.stdout.len(), 50_000_004);
    assert!(output.stdout.ends_with(b"end\n"));
    assert_eq!(text(&output.stderr), "");
}

// @special: docs/jobs/L1-jobs#run run-publish
// @special: docs/jobs/L1-jobs#value job-status
#[tokio::test(flavor = "multi_thread")]
async fn output_faster_than_publishing_is_published_as_its_tail() {
    let node = TestNode::start().await;
    let nora = Agent::join(&node).await;
    let mut run = nora.sh("echo $$ > pid; exec yes");
    let mut run = run.stdout(Stdio::null()).spawn().unwrap();
    let job = eventually(async || {
        let job = nora.jobs().await.pop()?;
        (job["output"].as_str()?.len() == 4096).then_some(job)
    })
    .await;
    assert_eq!(job["status"], "running");
    kill("-KILL", &run.id().to_string());
    run.wait().unwrap();
    // Nobody learned how the command ended; it is in fact still running.
    nora.job("lost").await;
    kill("-TERM", nora.file("pid").unwrap().trim());
}

// @special: docs/jobs/L1-jobs#run run-outlive
#[tokio::test(flavor = "multi_thread")]
async fn a_child_outliving_the_command_neither_delays_it_nor_loses_its_output() {
    let node = TestNode::start().await;
    let nora = Agent::join(&node).await;
    let script = "(while [ ! -e go ]; do sleep 0.02; done; echo late; echo ok > ok) & echo early";
    let mut run = nora.sh(script).stdout(Stdio::piped()).spawn().unwrap();
    assert!(run.wait().unwrap().success());
    std::fs::write(nora.dir.path().join("go"), "").unwrap();
    let mut output = String::new();
    run.stdout.unwrap().read_to_string(&mut output).unwrap();
    assert_eq!(output, "early\nlate\n");
    eventually(async || nora.file("ok")).await;
}

// @special: docs/jobs/L1-jobs#run run-direct
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_that_stops_reading_ends_the_command() {
    let node = TestNode::start().await;
    let nora = Agent::join(&node).await;
    let mut run = nora.relay(&["run", "--", "yes"]);
    let mut run = run.stdout(Stdio::piped()).spawn().unwrap();
    drop(run.stdout.take());
    assert_eq!(run.wait().unwrap().signal(), Some(13));
}

// @special: docs/jobs/L1-jobs#run run-direct
#[tokio::test(flavor = "multi_thread")]
async fn streams_stay_apart_or_in_order_like_the_callers() {
    let node = TestNode::start().await;
    let nora = Agent::join(&node).await;
    let script = "for i in 1 2 3 4 5 6 7 8 9; do echo o$i; echo e$i >&2; done";
    let expected: String = (1..10).map(|i| format!("o{i}\ne{i}\n")).collect();
    let (mut reader, writer) = std::io::pipe().unwrap();
    let mut run = nora.sh(script);
    run.stdout(writer.try_clone().unwrap()).stderr(writer);
    assert!(run.status().unwrap().success());
    drop(run);
    let mut output = String::new();
    reader.read_to_string(&mut output).unwrap();
    assert_eq!(output, expected);

    // Some harnesses give a command sockets instead of pipes.
    let (mut out, out_end) = std::os::unix::net::UnixStream::pair().unwrap();
    let (mut err, err_end) = std::os::unix::net::UnixStream::pair().unwrap();
    let mut run = nora.sh("echo out; echo err >&2");
    run.stdout(OwnedFd::from(out_end))
        .stderr(OwnedFd::from(err_end));
    assert!(run.status().unwrap().success());
    drop(run);
    let (mut stdout, mut stderr) = (String::new(), String::new());
    out.read_to_string(&mut stdout).unwrap();
    err.read_to_string(&mut stderr).unwrap();
    assert_eq!((stdout.as_str(), stderr.as_str()), ("out\n", "err\n"));
}

// @special: docs/jobs/L1-jobs#run run-terminal
// @special: docs/jobs/L1-jobs#run run-foreground
#[tokio::test(flavor = "multi_thread")]
async fn a_terminal_goes_to_the_command_untouched() {
    let node = TestNode::start().await;
    let nora = Agent::join(&node).await;
    let (mut ours, mut theirs) = (0, 0);
    // SAFETY: both descriptors are written on success and owned once.
    let (mut ours, theirs) = unsafe {
        assert_eq!(
            libc::openpty(&mut ours, &mut theirs, null_mut(), null_mut(), null_mut()),
            0
        );
        (
            std::fs::File::from_raw_fd(ours),
            OwnedFd::from_raw_fd(theirs),
        )
    };
    // Counts interrupts: Ctrl-C must arrive once, not once more from relay.
    let script = "test -t 0 && test -t 1 && test -t 2 || exit 9
        n=0; trap 'n=$((n+1))' INT; echo ready > ready
        while [ $n = 0 ]; do sleep 0.02; done; sleep 0.3; sleep 0.3; echo visible; exit $n";
    let mut run = nora.sh(script);
    run.stdin(theirs.try_clone().unwrap())
        .stdout(theirs.try_clone().unwrap())
        .stderr(theirs);
    // SAFETY: only async-signal-safe calls.
    unsafe {
        run.pre_exec(|| {
            libc::setsid();
            libc::ioctl(0, libc::TIOCSCTTY as _, 0);
            Ok(())
        });
    }
    let mut child = run.spawn().unwrap();
    drop(run);
    eventually(async || nora.file("ready")).await;
    ours.write_all(b"\x03").unwrap();
    // Read first: a terminal can hold up the exit until its output is read.
    let mut shown = Vec::new();
    while !text(&shown).contains("visible") {
        let mut some = [0; 256];
        let read = ours.read(&mut some).unwrap();
        shown.extend(&some[..read]);
    }
    assert_eq!(child.wait().unwrap().code(), Some(1));
    assert_eq!(nora.job("exited").await["output"], "");
}

// @special: docs/jobs/L1-jobs#run run-bg
// @special: docs/interface/L1-interface#channels channel-cli
#[tokio::test(flavor = "multi_thread")]
async fn the_end_of_a_background_job_reaches_a_waiting_session() {
    let node = TestNode::start().await;
    let nora = Agent::join(&node).await;
    nora.watch_inbox().await;
    let script = "echo hello; while [ ! -e go ]; do sleep 0.02; done; exit 4";
    let finish = || std::fs::write(nora.dir.path().join("go"), "").unwrap();

    // Through a blocked `relay wait`.
    let mut wait = nora.relay(&["wait", "--timeout", "20s"]);
    let wait = wait.stderr(Stdio::piped()).stdout(Stdio::piped());
    let waiting = wait.spawn().unwrap();
    let (id, warned) = nora.background(script);
    assert_eq!(warned, "");
    let job = nora.job("running").await;
    assert_eq!(job["background"], true);
    finish();
    let Output { stderr, .. } = waiting.wait_with_output().unwrap();
    let delivery: Value = serde_json::from_slice(&stderr).unwrap();
    assert_eq!(delivery["summary"], format!("job {id} exited with 4"));

    let inbox = json!({"where": {"key": format!("session:{}", nora.session)}});
    let messages = nora.client.ok("message_observe", inbox).await;
    let messages = messages["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1);
    let content = messages[0]["content"].as_str().unwrap();
    assert!(content.starts_with(&format!("job {id} exited with 4\n")));
    assert!(content.ends_with("hello\n"));
    // It refers to the job's published end.
    let key = json!({"where": {"key": format!("jobs/{}/{id}", nora.session)}});
    let ended = nora.observer.ok("state_observe", key).await;
    assert_eq!(messages[0]["refs"], json!([ended["values"][0]["id"]]));
    assert_eq!(nora.job("exited").await["exit_code"], 4);

    // Through an open Events stream.
    std::fs::remove_file(nora.dir.path().join("go")).unwrap();
    let mut frames = nora.client.stream(None).await;
    frames.next("notifications/events/active").await;
    let (id, _) = nora.background(script);
    finish();
    let expected = format!("job {id} exited with 4");
    loop {
        let event = frames.next("notifications/events/event").await;
        if event["data"]["summary"] == expected {
            break;
        }
    }
}

// @special: docs/jobs/L1-jobs#run run-bg
#[tokio::test(flavor = "multi_thread")]
async fn a_background_job_survives_its_shell_being_killed() {
    let node = TestNode::start().await;
    let nora = Agent::join(&node).await;
    let relay = env!("CARGO_BIN_EXE_relay");
    let script = "echo $$ > pid; while [ ! -e go ]; do sleep 0.02; done; echo done > done";
    let mut shell = nora.command("sh");
    let mut shell = shell
        .args([
            "-c",
            "\"$0\" run --bg -- sh -c \"$1\"; echo started > started; sleep 300",
        ])
        .args([relay, script])
        .process_group(0)
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    eventually(async || nora.file("started")).await;
    kill("-KILL", &format!("-{}", shell.id()));
    shell.wait().unwrap();
    std::fs::write(nora.dir.path().join("go"), "").unwrap();
    eventually(async || nora.file("done")).await;
    assert_eq!(nora.job("exited").await["exit_code"], 0);
}

// @special: docs/jobs/L1-jobs#run run-kill
#[tokio::test(flavor = "multi_thread")]
async fn kill_ends_the_whole_group_even_what_ignores_sigterm() {
    let node = TestNode::start().await;
    let nora = Agent::join(&node).await;
    let script = "sleep 300 & echo $! > polite
        (trap '' TERM; sleep 300 & echo $! > stubborn; wait) & wait";
    let (id, _) = nora.background(script);
    let polite = eventually(async || nora.file("polite")).await;
    let stubborn = eventually(async || nora.file("stubborn")).await;
    let killed = nora.relay(&["run", "--kill", &id]).output().unwrap();
    assert!(killed.status.success(), "{killed:?}");
    for pid in [polite, stubborn] {
        eventually(async || (!is_alive(pid.trim())).then_some(())).await;
    }
    assert_eq!(nora.job("exited").await["signal"], 15);
    let again = nora.relay(&["run", "--kill", &id]).output().unwrap();
    assert!(!again.status.success());
    assert!(text(&again.stderr).contains("already ended"), "{again:?}");
}

// @special: docs/jobs/L1-jobs#run run-kill
// @special: docs/jobs/L1-jobs#run run-kill-refuse
// @special: docs/jobs/L1-jobs#value jobs-list
#[tokio::test(flavor = "multi_thread")]
async fn kill_refuses_every_process_it_cannot_be_sure_of() {
    let node = TestNode::start().await;
    let nora = Agent::join(&node).await;
    let milo = Agent::join(&node).await;
    let refused = |agent: &Agent, id: &str, why: &str| {
        let output = agent.relay(&["run", "--kill", id]).output().unwrap();
        let stderr = text(&output.stderr);
        assert!(!output.status.success() && stderr.contains(why), "{stderr}");
    };
    let (id, _) = nora.background("sleep 300");
    let job = nora.job("running").await;
    refused(&milo, &id, "no published job");

    // The same process, seen from another machine, an earlier boot, or after
    // its id went to another process.
    let edited = |changes: Value| {
        let mut job = job.clone();
        for (name, value) in changes.as_object().unwrap() {
            job[name] = value.clone();
        }
        job
    };
    for (changes, why) in [
        (json!({"background": false}), "runs in the foreground"),
        (json!({"boot": "x", "host": "far"}), "runs on \"far\""),
        (json!({"boot": "x"}), "ended when this machine restarted"),
        (json!({"pid_started": "x"}), "already ended"),
        (json!({"pid": 1}), "already ended"),
        (json!({"pid": -1}), "already ended"),
        (json!({"pid": "x"}), "already ended"),
    ] {
        nora.write_job("other", &edited(changes)).await;
        refused(&nora, "other", why);
    }
    nora.write_job("other", &edited(json!({"pid_started": "x"})))
        .await;
    let listed = nora.relay(&["jobs"]).output().unwrap();
    let listed: Value = serde_json::from_slice(&listed.stdout).unwrap();
    let status = |id: &str| {
        let jobs = listed["jobs"].as_array().unwrap();
        let job = jobs.iter().find(|job| job["job"] == id).unwrap();
        assert_eq!(job.get("output"), None);
        job["status"].clone()
    };
    assert_eq!(
        (status("other"), status(&id)),
        (json!("lost"), json!("running"))
    );
    let shown = milo.relay(&["jobs", &id]).output().unwrap();
    let shown: Value = serde_json::from_slice(&shown.stdout).unwrap();
    assert_eq!(shown["jobs"][0]["output"], "");
    assert_eq!(shown["jobs"][0]["session"], json!(nora.session));

    // Another session names a process for nora to end.
    let key = format!("jobs/{}/{id}", nora.session);
    let forged = json!({"key": key, "value": job, "summary": "s"});
    milo.client.ok("state_set", forged).await;
    refused(&nora, &id, "last written by another session");
    assert!(is_alive(&job["pid"].to_string()));

    nora.write_job(&id, &job).await;
    let killed = nora.relay(&["run", "--kill", &id]).status().unwrap();
    assert!(killed.success());
}

// @special: docs/jobs/L1-jobs#run run-fail-open
#[tokio::test(flavor = "multi_thread")]
async fn an_unpublishable_job_runs_with_one_warning() {
    let node = TestNode::start().await;
    let script = "sleep 0.5; echo out; exit 5";
    let check = |mut run: Command, why: &str| {
        let output = run.output().unwrap();
        let stderr = text(&output.stderr);
        assert_eq!(output.status.code(), Some(5));
        assert_eq!(output.stdout, b"out\n");
        assert_eq!(stderr.matches("relay: ").count(), 1, "{stderr}");
        assert!(stderr.contains(why), "{stderr}");
    };
    let nora = Agent::join(&node).await;
    let mut run = nora.sh(script);
    run.env_remove("RELAY_SESSION");
    check(run, "RELAY_SESSION is not set");

    let token = node.client("").token;
    let mint = reqwest::Client::new()
        .post(format!("{}/api/token", node.url))
        .bearer_auth(token)
        .json(&json!({"read": [".*"], "write": ["inbox/.*"]}));
    let minted: Value = mint.send().await.unwrap().json().await.unwrap();
    let scoped = Agent::join_with(&node, json!({"token": minted["token"]})).await;
    check(scoped.sh(script), "cannot write `state/jobs/");
    assert!(scoped.jobs().await.is_empty());

    let mut run = nora.sh(script);
    std::fs::write(nora.dir.path().join("bad.toml"), "[jobs]\nx = 1").unwrap();
    run.env("RELAY_CONFIG", nora.dir.path().join("bad.toml"));
    check(run, "using the default limits");
    nora.job("exited").await;

    let stopped = node.stop().await;
    check(nora.sh(script), "cannot reach the node");
    let (_, warned) = nora.background("echo ran > ran; sleep 300");
    eventually(async || nora.file("ran")).await;
    let pid = warned.trim().rsplit(' ').next().unwrap().to_owned();
    assert!(is_alive(&pid), "{warned}");
    kill("-TERM", &pid);
    eventually(async || (!is_alive(&pid)).then_some(())).await;
    drop(stopped);
}

// @special: docs/jobs/L1-jobs#run run-fail-open
// @special: docs/jobs/L1-jobs#run run-bg
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_comes_back_gets_the_job_and_its_end() {
    let node = TestNode::start().await;
    let nora = Agent::join(&node).await;
    nora.watch_inbox().await;
    let stopped = node.stop().await;
    let (id, warned) = nora.background("while [ ! -e go ]; do sleep 0.02; done; exit 6");
    assert!(warned.contains("cannot reach the node"), "{warned}");
    let node = TestNode::start_again(stopped).await;
    nora.job("running").await;

    let stopped = node.stop().await;
    std::fs::write(nora.dir.path().join("go"), "").unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let _node = TestNode::start_again(stopped).await;
    assert_eq!(nora.job("exited").await["exit_code"], 6);
    let waited = nora.client.ok("wait", json!({"timeout_ms": 10_000})).await;
    let delivery = &waited["_deliveries"][0];
    assert_eq!(delivery["summary"], format!("job {id} exited with 6"));
    assert!(delivery["time"].is_string() && delivery.get("at").is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_outlives_its_session() {
    let node = TestNode::start().await;
    let nora = Agent::join(&node).await;
    let milo = Agent::join(&node).await;
    let script = "echo $$ > pid; while [ ! -e go ]; do sleep 0.02; done; echo done; exit 8";
    let run = nora.sh(script).stdout(Stdio::piped()).spawn().unwrap();
    nora.job("running").await;
    nora.client.ok("leave", json!({})).await;
    std::fs::write(nora.dir.path().join("go"), "").unwrap();
    let output = run.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(8));
    assert_eq!(output.stdout, b"done\n");
    // Nobody can publish the end; `relay jobs` sees that the wrapper is gone.
    let listed = milo.relay(&["jobs"]).output().unwrap();
    let listed: Value = serde_json::from_slice(&listed.stdout).unwrap();
    assert_eq!(listed["jobs"][0]["status"], "lost");
}

/// A finished job value with this much output.
fn done(output: usize) -> Value {
    json!({"status": "exited", "exit_code": 0, "output": "x".repeat(output)})
}

impl Agent {
    /// The ids of the jobs of every session, sorted.
    async fn all_jobs(&self) -> Vec<String> {
        let every = json!({"where": {"key": {"matches": "jobs/.*"}}});
        let read = self.observer.ok("state_observe", every).await;
        let values = read["values"].as_array().unwrap().iter();
        let id = |entry: &Value| {
            entry["key"]
                .as_str()
                .unwrap()
                .rsplit('/')
                .next()
                .unwrap()
                .into()
        };
        let mut ids: Vec<String> = values.map(id).collect();
        ids.sort();
        ids
    }

    fn limit(&self, limits: &str) {
        let config = format!("{LIMITS}{limits}\n");
        std::fs::write(self.dir.path().join("relay.toml"), config).unwrap();
    }

    /// Runs a job that ends at once and returns its id.
    async fn run_job(&self) -> String {
        let before = self.all_jobs().await;
        assert!(self.sh("true").status().unwrap().success());
        eventually(async || {
            let now = self.all_jobs().await;
            now.into_iter().find(|id| !before.contains(id))
        })
        .await
    }
}

async fn left(agent: &Agent, expected: &[&str]) {
    let mut expected: Vec<_> = expected.iter().map(|id| (*id).to_owned()).collect();
    expected.sort();
    let deadline = Instant::now() + Duration::from_secs(10);
    while agent.all_jobs().await != expected {
        let now = agent.all_jobs().await;
        assert!(Instant::now() < deadline, "{now:?}, not {expected:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

// @special: docs/jobs/L1-jobs#run run-prune
// @special: docs/jobs/L1-jobs#run run-prune-running
#[tokio::test(flavor = "multi_thread")]
async fn an_ending_job_deletes_old_finished_jobs_of_every_session() {
    let node = TestNode::start().await;
    let nora = Agent::join(&node).await;
    let milo = Agent::join(&node).await;
    nora.limit("keep = \"2s\"");
    let host = hostname::get().unwrap().to_string_lossy().into_owned();
    let running = |boot: &str, host: &str| json!({"status": "running", "boot": boot, "host": host, "pid": 1, "pid_started": "x"});
    nora.write_job("mine", &done(1)).await;
    milo.write_job("theirs", &done(1)).await;
    nora.write_job("rebooted", &running("earlier", &host)).await;
    nora.write_job("far", &running("earlier", "far")).await;
    nora.write_job("odd", &json!("not a job")).await;
    let this_boot = nora.run_job().await;
    // The boot a real wrapper recorded, not one of the made-up ones.
    let jobs = nora.jobs().await;
    let real = jobs.iter().find(|job| job.get("command").is_some());
    let boot = real.unwrap()["boot"].as_str().unwrap();
    milo.write_job("lost", &running(boot, &host)).await;
    // A container can share the boot, but its processes cannot be seen here.
    milo.write_job("container", &running(boot, "container"))
        .await;
    tokio::time::sleep(Duration::from_millis(2200)).await;
    milo.write_job("young", &done(1)).await;
    let just = nora.run_job().await;
    assert_ne!(just, this_boot);
    left(&nora, &["container", "far", "odd", "young", &just]).await;
}

// @special: docs/jobs/L1-jobs#run run-prune
#[tokio::test(flavor = "multi_thread")]
async fn the_oldest_finished_jobs_go_until_the_rest_fit() {
    let node = TestNode::start().await;
    let nora = Agent::join(&node).await;
    nora.limit("keep_bytes = 25000");
    let host = json!({"status": "running", "output": "x".repeat(30_000)});
    nora.write_job("running", &host).await;
    for id in ["first", "second", "third"] {
        nora.write_job(id, &done(10_000)).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let just = nora.run_job().await;
    left(&nora, &["running", "second", "third", &just]).await;
}

// @special: docs/jobs/L1-jobs#run run-prune
// @special: docs/jobs/L1-jobs#run run-prune-quiet
#[tokio::test(flavor = "multi_thread")]
async fn a_job_the_session_cannot_delete_neither_counts_nor_is_reported() {
    let node = TestNode::start().await;
    let other = Agent::join(&node).await;
    other.write_job("theirs", &done(30_000)).await;
    // Writes the ids relay gives its jobs, and `mine...`, but not `theirs`.
    let write = "state/jobs/[^/]+/([0-9a-f]{8}|mine.*)";
    let scope = json!({"read": ["state/.*"], "write": [write]});
    let request = reqwest::Client::new()
        .post(format!("{}/api/token", node.url))
        .bearer_auth(node.client("").token)
        .json(&scope);
    let minted: Value = request.send().await.unwrap().json().await.unwrap();
    let mut nora = Agent::join_with(&node, json!({"token": minted["token"]})).await;
    nora.observer = other.observer.clone();
    nora.limit("keep_bytes = 25000");
    for (id, size) in [("mine-old", 20_000), ("mine", 10_000)] {
        nora.write_job(id, &done(size)).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let output = nora.sh("true").output().unwrap();
    assert!(output.status.success());
    assert_eq!(text(&output.stderr), "");
    eventually(async || {
        let ids = nora.all_jobs().await;
        (ids.len() == 3 && !ids.contains(&"mine-old".to_owned())).then_some(())
    })
    .await;
    let ids = nora.all_jobs().await;
    assert!(
        ids.contains(&"theirs".into()) && ids.contains(&"mine".into()),
        "{ids:?}"
    );
}

/// A way to the node that never answers the read of every job, and counts them.
async fn stalling(node: &str) -> (String, Arc<AtomicUsize>) {
    let stalled = Arc::new(AtomicUsize::new(0));
    let (counted, node) = (stalled.clone(), node.to_owned());
    let proxy = async move |uri: Uri, headers: HeaderMap, body: String| {
        if body.contains("state_observe") && body.contains("jobs/.*") {
            counted.fetch_add(1, Ordering::Relaxed);
            std::future::pending::<()>().await;
        }
        let request = reqwest::Client::new().post(format!("{node}{uri}"));
        let response = request.headers(headers).body(body).send().await.unwrap();
        let (status, headers) = (response.status(), response.headers().clone());
        (status, headers, response.bytes().await.unwrap())
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let router = Router::new().fallback(proxy);
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (url, stalled)
}

// @special: docs/jobs/L1-jobs#run run-prune-quiet
#[tokio::test(flavor = "multi_thread")]
async fn cleaning_up_delays_neither_the_command_nor_the_message_to_its_owner() {
    let node = TestNode::start().await;
    let mut nora = Agent::join(&node).await;
    nora.watch_inbox().await;
    let (url, stalled) = stalling(&node.url).await;
    nora.url = url;
    let long = LIMITS.replace("publish_timeout = \"1s\"", "publish_timeout = \"60s\"");
    std::fs::write(nora.dir.path().join("relay.toml"), long).unwrap();

    let started = Instant::now();
    let output = nora.sh("echo out").output().unwrap();
    assert_eq!(output.stdout, b"out\n");
    assert_eq!(text(&output.stderr), "");
    let (id, warned) = nora.background("true");
    assert_eq!(warned, "");
    let waited = nora.client.ok("wait", json!({"timeout_ms": 10_000})).await;
    let summary = &waited["_deliveries"][0]["summary"];
    assert_eq!(summary, &json!(format!("job {id} exited with 0")));
    assert!(started.elapsed() < Duration::from_secs(30));
    // Both helpers did get as far as cleaning up, and are still waiting there.
    eventually(async || (stalled.load(Ordering::Relaxed) == 2).then_some(())).await;
}

//! `relay run`: runs a command as if the caller had, while a helper process
//! copies its output and publishes the job.

use std::{
    ffi::OsString,
    fs::File,
    io::{self, BufRead, IsTerminal, PipeWriter, Read, Write},
    os::{
        fd::{AsFd, AsRawFd, OwnedFd},
        unix::{
            fs::MetadataExt,
            net::UnixStream,
            process::{CommandExt, ExitStatusExt},
        },
    },
    path::PathBuf,
    process::{Child, Command, ExitStatus, Stdio, exit},
    sync::Mutex,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use clap::{Args, Subcommand};
use relay::config::Config;
use serde_json::{Value, json};

use super::{
    Client, Target,
    process::{self, FORWARDED},
    publish::{self, Capture, End, Start},
};

/// How often to look whether processes that are not our children have ended.
const LOOK: Duration = Duration::from_millis(20);

#[derive(Subcommand)]
pub enum Wrapper {
    /// Run a command and publish its progress for other sessions.
    Run(Run),
    #[command(hide = true)]
    RunDetached(Detached),
    #[command(hide = true)]
    RunPublisher {
        captures: Vec<Capture>,
        #[arg(long, env = "RELAY_CONFIG")]
        config: Option<PathBuf>,
    },
}

#[derive(Args)]
pub struct Run {
    /// Detach the command, print its job id, and get a delivery when it ends.
    #[arg(long)]
    bg: bool,
    /// End a job of this session that was started with --bg.
    #[arg(long, value_name = "JOB", conflicts_with_all = ["bg", "command"])]
    kill: Option<String>,
    /// File overriding keys of the default configuration.
    #[arg(long, env = "RELAY_CONFIG")]
    config: Option<PathBuf>,
    #[arg(last = true, required_unless_present = "kill")]
    command: Vec<OsString>,
}

#[derive(Args)]
pub struct Detached {
    id: String,
    #[arg(long, env = "RELAY_CONFIG")]
    config: Option<PathBuf>,
    #[arg(last = true, required = true)]
    command: Vec<OsString>,
}

impl Wrapper {
    pub fn run(self, target: Target) -> Result<()> {
        match self {
            Self::Run(Run {
                kill: Some(id),
                config,
                ..
            }) => {
                let limits = Config::load(config.as_deref())?.jobs;
                let patience = limits.kill_grace + limits.publish_timeout;
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?
                    .block_on(kill(target, &id, patience))
            }
            Self::Run(run) if run.bg => background(run, &target),
            Self::Run(run) => foreground(&run, target),
            Self::RunDetached(detached) => run_detached(detached),
            Self::RunPublisher { captures, config } => publish::run(&captures, config),
        }
    }
}

fn new_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..8].to_owned()
}

fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// Runs the command in the caller's process group and exits as it does.
fn foreground(run: &Run, target: Target) -> Result<()> {
    let mut command = Command::new(&run.command[0]);
    command.args(&run.command[1..]);
    let helper = Helper::start(false, run.config.as_ref(), &mut command)
        .inspect_err(|error| eprintln!("relay: this job is not published: {error:#}"))
        .ok();
    // Signals wait until there is a command to pass them on to.
    let mask = process::block(FORWARDED);
    process::with_mask(&mut command, mask);
    let spawned = command.spawn();
    // It holds the pipes' write ends, which only the command may keep open.
    drop(command);
    let mut child = match spawned {
        Ok(child) => child,
        Err(error) => {
            process::restore(&mask);
            exit(not_started(&run.command, &error));
        }
    };
    let pid = child.id() as i32;
    process::forward_to(pid);
    process::restore(&mask);
    let helper = helper.map(|helper| helper.publish(target, new_id(), &run.command, false));

    process::await_end(pid);
    let status = child.wait()?;
    if let Some(helper) = helper {
        helper.finish(status);
    }
    match status.signal() {
        Some(signal) => process::die_by(signal),
        None => exit(status.code().unwrap_or_default()),
    }
}

/// Reports a command that did not start, with the exit code a shell would use.
fn not_started(command: &[OsString], error: &io::Error) -> i32 {
    eprintln!("relay: {}: {error}", command[0].display());
    match error.kind() {
        io::ErrorKind::NotFound => 127,
        _ => 126,
    }
}

/// Starts `run_detached`, prints the job id, and passes on its warnings.
fn background(run: Run, target: &Target) -> Result<()> {
    let id = new_id();
    let mut command = Command::new(std::env::current_exe()?);
    command.args(["run-detached", &id]);
    if let Some(config) = &run.config {
        command.arg("--config").arg(config);
    }
    command.arg("--").args(&run.command);
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    process::detach(&mut command, Vec::new());
    let mut wrapper = command.spawn().context("cannot start the wrapper")?;
    let (Some(mut stdin), Some(mut stdout), Some(mut stderr)) = (
        wrapper.stdin.take(),
        wrapper.stdout.take(),
        wrapper.stderr.take(),
    ) else {
        unreachable!("all three are piped")
    };
    writeln!(stdin, "{}", json!([target.url, target.session]))?;
    drop(stdin);
    let mut started = String::new();
    stdout.read_to_string(&mut started)?;
    if !started.is_empty() {
        println!("{id}");
        io::stdout().flush()?;
    }
    // Ends once the node has answered, or has not for long enough.
    io::copy(&mut stderr, &mut io::stderr())?;
    if started.is_empty() {
        exit(wrapper.wait()?.code().unwrap_or(126));
    }
    Ok(())
}

/// What a detached wrapper and the thread that kills its job agree on.
#[derive(PartialEq)]
enum Phase {
    Running,
    Killing,
    Ended,
}

/// Runs the command in a process group of its own, and ends that group when
/// told to by SIGTERM.
fn run_detached(run: Detached) -> Result<()> {
    let mut line = String::new();
    io::stdin().lock().read_line(&mut line)?;
    let (url, session) = serde_json::from_str(&line)?;
    let target = Target {
        url,
        session,
        token: None,
    };
    // The helper reports a config that does not load.
    let limits = Config::load(run.config.as_deref()).or_else(|_| Config::load(None))?;

    let mut command = Command::new(&run.command[0]);
    command
        .args(&run.command[1..])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0);
    let helper = Helper::start(true, run.config.as_ref(), &mut command)
        .inspect_err(|error| {
            let pid = std::process::id();
            eprintln!(
                "relay: this job is not published: {error:#}; to stop it, signal process {pid}"
            );
        })
        .ok();
    let mask = process::block(&[libc::SIGTERM]);
    process::with_mask(&mut command, mask);
    let spawned = command.spawn();
    drop(command);
    let child = match spawned {
        Ok(child) => child,
        Err(error) => exit(not_started(&run.command, &error)),
    };
    println!("started");
    process::drop_stdio()?;
    let helper = helper.map(|helper| helper.publish(target, run.id, &run.command, true));
    let status = wait_or_kill(child, limits.jobs.kill_grace)?;
    if let Some(helper) = helper {
        helper.finish(status);
    }
    Ok(())
}

/// Waits for the job. On SIGTERM it ends the job's whole group before returning.
fn wait_or_kill(mut child: Child, grace: Duration) -> io::Result<ExitStatus> {
    let group = -(child.id() as i32);
    static PHASE: Mutex<Phase> = Mutex::new(Phase::Running);
    let lock = || PHASE.lock().unwrap_or_else(|error| error.into_inner());
    let killer = std::thread::spawn(move || {
        process::await_signal(libc::SIGTERM);
        let mut now = lock();
        if *now == Phase::Ended {
            return;
        }
        // The command has not been reaped, so the group's id is still its own.
        *now = Phase::Killing;
        let _ = process::signal(group, libc::SIGTERM);
        drop(now);
        let deadline = Instant::now() + grace;
        // The id stays taken for as long as the group has members.
        while !is_gone(group) {
            if Instant::now() >= deadline {
                let _ = process::signal(group, libc::SIGKILL);
                return;
            }
            std::thread::sleep(LOOK);
        }
    });
    process::await_end(-group);
    let mut now = lock();
    let killing = *now == Phase::Killing;
    if !killing {
        *now = Phase::Ended;
    }
    let status = child.wait()?;
    drop(now);
    if killing {
        let _ = killer.join();
    }
    Ok(status)
}

fn is_gone(group: i32) -> bool {
    process::signal(group, 0).is_err_and(|error| error.raw_os_error() == Some(libc::ESRCH))
}

/// The process that copies the output and publishes the job.
struct Helper {
    control: UnixStream,
}

impl Helper {
    /// Starts it and points the command's output at it, except for a terminal.
    fn start(background: bool, config: Option<&PathBuf>, command: &mut Command) -> Result<Self> {
        let (control, theirs) = UnixStream::pair()?;
        let mut sources = Vec::new();
        let mut capture = |to| -> io::Result<PipeWriter> {
            let (from, writer) = io::pipe()?;
            sources.push((to, from));
            Ok(writer)
        };
        let (mut stdout, mut stderr) = (None, None);
        if background || !io::stdout().is_terminal() {
            stdout = Some(capture(1)?);
        }
        if let Some(stdout) = &stdout
            && (background || are_same(&io::stdout(), &io::stderr())?)
        {
            // One pipe for both keeps their output in order.
            stderr = Some(stdout.try_clone()?);
        } else if !io::stderr().is_terminal() {
            stderr = Some(capture(2)?);
        }

        let mut helper = Command::new(std::env::current_exe()?);
        helper.arg("run-publisher").stdin(OwnedFd::from(theirs));
        if background {
            helper.stdout(Stdio::null());
        }
        if let Some(config) = config {
            helper.arg("--config").arg(config);
        }
        for (to, from) in &sources {
            helper.arg(format!("{to}={}", from.as_raw_fd()));
        }
        let inherit = sources.iter().map(|(_, from)| from.as_raw_fd()).collect();
        process::detach(&mut helper, inherit);
        helper.spawn().context("cannot start the helper")?;
        if let Some(stdout) = stdout {
            command.stdout(stdout);
        }
        if let Some(stderr) = stderr {
            command.stderr(stderr);
        }
        Ok(Self { control })
    }

    fn publish(self, target: Target, id: String, command: &[OsString], background: bool) -> Self {
        let command: Vec<_> = command.iter().map(|arg| arg.to_string_lossy()).collect();
        let cwd = std::env::current_dir().ok();
        let host = hostname::get().ok();
        let pid = std::process::id();
        self.say(&Start {
            url: target.url,
            session: target.session,
            id,
            job: json!({
                "command": command,
                "cwd": cwd.map(|cwd| cwd.to_string_lossy().into_owned()),
                "status": "running", "exit_code": null, "signal": null,
                "started_at": now(), "ended_at": null, "background": background,
                "host": host.map(|host| host.to_string_lossy().into_owned()),
                "pid": pid, "pid_started": process::started(pid as i32), "boot": process::boot(),
            }),
        });
        self
    }

    /// Returns once the command's output has reached the caller.
    fn finish(mut self, status: ExitStatus) {
        self.say(&End {
            exit_code: status.code(),
            signal: status.signal(),
            ended_at: now(),
        });
        let _ = self.control.read(&mut [0]);
    }

    /// Without its helper the command runs on, so failures are ignored here.
    fn say(&self, message: &impl serde::Serialize) {
        if let Ok(line) = serde_json::to_string(message) {
            let _ = writeln!(&self.control, "{line}");
        }
    }
}

/// Whether both write to the same file, pipe, or socket.
fn are_same(one: &impl AsFd, other: &impl AsFd) -> io::Result<bool> {
    let identity = |fd: OwnedFd| -> io::Result<(u64, u64)> {
        let file = File::from(fd).metadata()?;
        Ok((file.dev(), file.ino()))
    };
    let one = identity(one.as_fd().try_clone_to_owned()?)?;
    let other = identity(other.as_fd().try_clone_to_owned()?)?;
    // Some systems give sockets no number.
    Ok(one == other && one.1 != 0)
}

async fn kill(target: Target, id: &str, patience: Duration) -> Result<()> {
    let client = Client {
        target,
        state_dir: PathBuf::new(),
        keep_deliveries: false,
        other_release: Default::default(),
    };
    let me = client.own_session(client.credential()?).await?;
    let key = format!("jobs/{me}/{id}");
    let read = json!({"where": {"key": key}});
    let read = client.tool("state_observe", read).await?;
    let entry = &read["values"][0];
    let job = &entry["value"];
    if job.is_null() {
        bail!("this session has no published job `{id}`");
    }
    // Any session can write the key, and could name any process in it.
    if entry["actor"] != json!(me) {
        bail!("job `{id}` was last written by another session, so its process is not trusted");
    }
    if job["background"] != true {
        bail!("job `{id}` runs in the foreground; stop it where it was started");
    }
    if job["status"] != "running" {
        bail!("job `{id}` has already ended");
    }
    let Some(boot) = process::boot() else {
        bail!("cannot tell whether job `{id}` runs on this machine");
    };
    let host = hostname::get()?;
    if job["boot"] != json!(boot) {
        if job["host"] == json!(host.to_string_lossy()) {
            bail!("job `{id}` ended when this machine restarted");
        }
        bail!("job `{id}` runs on {}, not on this machine", job["host"]);
    }
    let pid = job["pid"].as_i64().and_then(|pid| i32::try_from(pid).ok());
    let Some(pid) = pid.filter(|pid| *pid > 1 && is_running(job)) else {
        bail!("job `{id}` has already ended");
    };
    process::signal(pid, libc::SIGTERM).with_context(|| format!("cannot signal process {pid}"))?;
    let deadline = Instant::now() + patience;
    while is_running(job) {
        if Instant::now() >= deadline {
            bail!("job `{id}` was told to end, but its wrapper, process {pid}, still runs");
        }
        tokio::time::sleep(LOOK).await;
    }
    println!("{:#}", json!({"ended": id}));
    Ok(())
}

/// Whether the wrapper of a job of this boot is alive.
fn is_running(job: &Value) -> bool {
    let pid = job["pid"].as_i64().and_then(|pid| i32::try_from(pid).ok());
    let started = pid.and_then(process::started);
    started.is_some_and(|started| job["pid_started"] == json!(started))
}

/// Whether a job of this boot says it is running although its wrapper is gone.
pub(super) fn is_lost(job: &Value) -> bool {
    job["status"] == "running" && job["boot"] == json!(process::boot()) && !is_running(job)
}

/// The jobs in a `state_observe` result: one with its output, or all without.
pub fn jobs(mut read: Value, id: Option<&str>) -> Result<Value> {
    let mut jobs = Vec::new();
    for entry in read["values"].as_array().into_iter().flatten() {
        let mut key = entry["key"]
            .as_str()
            .unwrap_or_default()
            .splitn(3, '/')
            .skip(1);
        let (Some(session), Some(job)) = (key.next(), key.next()) else {
            continue;
        };
        let mut value = entry["value"].clone();
        if !value.is_object() || id.is_some_and(|id| id != job) {
            continue;
        }
        if is_lost(&value) {
            value["status"] = json!("lost");
        }
        if id.is_none() {
            value.as_object_mut().map(|value| value.remove("output"));
        }
        value["session"] = json!(session);
        value["job"] = json!(job);
        jobs.push(value);
    }
    if let (Some(id), true) = (id, jobs.is_empty()) {
        bail!("no job `{id}` that this session can read");
    }
    if let Some(read) = read.as_object_mut() {
        read.remove("values");
        read.insert("jobs".into(), json!(jobs));
    }
    Ok(read)
}

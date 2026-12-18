use crate::config::{DEFAULT_WAIT_MS, MAX_WAIT_MS};
use crate::model::{DeliveryClass, ExecRequest, JobSnapshot, JobStatus, RelayEvent};
use anyhow::{Result, bail};
use chrono::{DateTime, Utc};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{ChildStdin, Command};
use tokio::sync::{broadcast, oneshot};
use uuid::Uuid;

const MAX_LOG_BYTES: usize = 512 * 1024;
const MAX_FINISHED_JOBS: usize = 200;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecResult {
    pub job: JobSnapshot,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interrupted_by_event: Option<RelayEvent>,
}

struct JobState {
    job_id: String,
    agent_id: String,
    repo_id: String,
    cmd: String,
    cwd: String,
    status: JobStatus,
    backgrounded: bool,
    exit_code: Option<i32>,
    started_at: DateTime<Utc>,
    finished_at: Option<DateTime<Utc>>,
    last_output_at: DateTime<Utc>,
    output: Vec<u8>,
}

impl JobState {
    fn append_output(&mut self, bytes: &[u8]) {
        self.last_output_at = Utc::now();
        self.output.extend_from_slice(bytes);
        if self.output.len() > MAX_LOG_BYTES {
            let drain = self.output.len() - MAX_LOG_BYTES;
            self.output.drain(0..drain);
        }
    }

    fn snapshot(&self, tail_bytes: usize) -> JobSnapshot {
        let now = self.finished_at.unwrap_or_else(Utc::now);
        let duration_ms = (now - self.started_at).num_milliseconds().max(0);
        let tail = if tail_bytes == 0 || self.output.is_empty() {
            None
        } else {
            let start = self.output.len().saturating_sub(tail_bytes);
            Some(String::from_utf8_lossy(&self.output[start..]).to_string())
        };
        JobSnapshot {
            job_id: self.job_id.clone(),
            agent_id: self.agent_id.clone(),
            cmd: self.cmd.clone(),
            cwd: self.cwd.clone(),
            status: self.status.clone(),
            exit_code: self.exit_code,
            started_at: self.started_at,
            finished_at: self.finished_at,
            duration_ms,
            output_bytes: self.output.len(),
            tail,
        }
    }
}

struct ManagedJob {
    state: Arc<Mutex<JobState>>,
    stdin: Arc<tokio::sync::Mutex<Option<ChildStdin>>>,
    kill_tx: Mutex<Option<oneshot::Sender<()>>>,
}

#[derive(Clone)]
pub struct JobRunner {
    jobs: Arc<Mutex<HashMap<String, Arc<ManagedJob>>>>,
    event_tx: broadcast::Sender<RelayEvent>,
}

impl JobRunner {
    pub fn new(event_tx: broadcast::Sender<RelayEvent>) -> Self {
        Self {
            jobs: Arc::new(Mutex::new(HashMap::new())),
            event_tx,
        }
    }

    pub async fn exec(&self, req: ExecRequest, repo_id: String) -> Result<ExecResult> {
        let wait_ms = req.wait_ms.unwrap_or(DEFAULT_WAIT_MS).min(MAX_WAIT_MS);
        let compiled_patterns: Vec<(String, Regex)> = req
            .watch_patterns
            .iter()
            .filter_map(|p| Regex::new(p).ok().map(|r| (p.clone(), r)))
            .collect();

        let job_id = format!("job_{}", &Uuid::new_v4().simple().to_string()[..10]);
        let mut cmd = Command::new("/bin/sh");
        cmd.arg("-c")
            .arg(&req.cmd)
            .current_dir(&req.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .envs(&req.env);

        // Fallback SSH agent auto-discovery when daemon wasn't launched with SSH_AUTH_SOCK.
        if !req.env.contains_key("SSH_AUTH_SOCK")
            && std::env::var_os("SSH_AUTH_SOCK").is_none()
            && let Some(sock) = discover_ssh_auth_sock()
        {
            cmd.env("SSH_AUTH_SOCK", sock);
        }

        // Place child in its own session / process group so killpg terminates the whole tree.
        unsafe {
            cmd.pre_exec(|| {
                if libc::setsid() == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }

        let mut child = cmd
            .spawn()
            .map_err(|e| anyhow::anyhow!("failed to spawn command in '{}': {}", req.cwd, e))?;
        let pid = child.id();
        let child_stdin = child.stdin.take();
        let child_stdout = child.stdout.take();
        let child_stderr = child.stderr.take();

        let now = Utc::now();
        let state = Arc::new(Mutex::new(JobState {
            job_id: job_id.clone(),
            agent_id: req.agent_id.clone(),
            repo_id: repo_id.clone(),
            cmd: req.cmd.clone(),
            cwd: req.cwd.clone(),
            status: JobStatus::Running,
            backgrounded: false,
            exit_code: None,
            started_at: now,
            finished_at: None,
            last_output_at: now,
            output: Vec::new(),
        }));

        let (kill_tx, mut kill_rx) = oneshot::channel::<()>();
        let (done_tx, done_rx) = oneshot::channel::<()>();
        let managed = Arc::new(ManagedJob {
            state: state.clone(),
            stdin: Arc::new(tokio::sync::Mutex::new(child_stdin)),
            kill_tx: Mutex::new(Some(kill_tx)),
        });

        {
            let mut jobs = self.jobs.lock().expect("jobs lock");
            jobs.insert(job_id.clone(), managed.clone());
            prune_finished_jobs(&mut jobs);
        }

        // Subscribe before waiting so we don't miss urgent events arriving during grace window.
        let mut urgent_rx = self.event_tx.subscribe();

        // Spawn stdout & stderr readers and retain handles so pipe FDs are always closed on exit.
        let patterns = Arc::new(compiled_patterns);
        let stdout_handle = child_stdout.map(|stdout| {
            spawn_reader(
                stdout,
                state.clone(),
                patterns.clone(),
                self.event_tx.clone(),
            )
        });
        let stderr_handle = child_stderr.map(|stderr| {
            spawn_reader(
                stderr,
                state.clone(),
                patterns.clone(),
                self.event_tx.clone(),
            )
        });

        // Optional idle output monitor
        if let Some(idle_secs) = req.idle_notify_secs.filter(|s| *s > 0) {
            let st = state.clone();
            let tx = self.event_tx.clone();
            tokio::spawn(async move {
                let mut notified = false;
                loop {
                    tokio::time::sleep(Duration::from_secs(idle_secs.clamp(1, 5))).await;
                    let (running, elapsed, jid, aid, rid, cmd_s) = {
                        let g = st.lock().expect("job state lock");
                        (
                            g.status == JobStatus::Running,
                            (Utc::now() - g.last_output_at).num_seconds(),
                            g.job_id.clone(),
                            g.agent_id.clone(),
                            g.repo_id.clone(),
                            g.cmd.clone(),
                        )
                    };
                    if !running {
                        break;
                    }
                    if elapsed >= idle_secs as i64 && !notified {
                        notified = true;
                        let _ = tx.send(RelayEvent {
                            id: format!("evt_{}", &Uuid::new_v4().simple().to_string()[..10]),
                            kind: "job.idle".to_string(),
                            delivery: DeliveryClass::Wake,
                            repo_id: rid,
                            source_agent: Some(aid.clone()),
                            target_agents: vec![aid],
                            urgent: false,
                            summary: format!(
                                "Job {} produced no output for {}s: {}",
                                jid, elapsed, cmd_s
                            ),
                            payload: serde_json::json!({ "job_id": jid, "idle_secs": elapsed }),
                            timestamp: Utc::now(),
                        });
                    } else if elapsed < idle_secs as i64 {
                        notified = false;
                    }
                }
            });
        }

        // Spawn supervisor task for child exit or kill
        let sup_state = state.clone();
        let sup_managed = managed.clone();
        let sup_tx = self.event_tx.clone();
        tokio::spawn(async move {
            let mut killed = false;
            let exit_status = tokio::select! {
                res = child.wait() => res.ok(),
                _ = &mut kill_rx => {
                    killed = true;
                    if let Some(p) = pid {
                        unsafe {
                            libc::kill(-(p as libc::pid_t), libc::SIGTERM);
                        }
                    }
                    match tokio::time::timeout(Duration::from_millis(800), child.wait()).await {
                        Ok(res) => res.ok(),
                        Err(_) => {
                            if let Some(p) = pid {
                                unsafe {
                                    libc::kill(-(p as libc::pid_t), libc::SIGKILL);
                                }
                            }
                            let _ = child.kill().await;
                            child.wait().await.ok()
                        }
                    }
                }
            };

            // Explicitly close stdin pipe FD and drop kill channel as soon as the child exits
            // so completed jobs never retain OS pipe file descriptors.
            *sup_managed.stdin.lock().await = None;
            let _ = sup_managed.kill_tx.lock().expect("kill lock").take();

            // Drain stdout/stderr readers briefly, then abort if a detached grandchild holds the
            // write end open so this daemon never leaks read-end pipe FDs.
            for handle in [stdout_handle, stderr_handle].into_iter().flatten() {
                let mut handle = handle;
                if tokio::time::timeout(Duration::from_millis(200), &mut handle)
                    .await
                    .is_err()
                {
                    handle.abort();
                }
            }

            let (should_emit, jid, aid, rid, cmd_s, exit_code, tail) = {
                let mut g = sup_state.lock().expect("job state lock");
                g.status = if killed {
                    JobStatus::Killed
                } else {
                    JobStatus::Exited
                };
                g.exit_code = exit_status.and_then(|s| s.code());
                g.finished_at = Some(Utc::now());
                let snap = g.snapshot(4096);
                // Only emit job.exited if the job was actually backgrounded (not returned inline
                // inside `exec()`'s grace window) and wasn't explicitly killed by the caller.
                let emit = g.backgrounded && !killed;
                (
                    emit,
                    g.job_id.clone(),
                    g.agent_id.clone(),
                    g.repo_id.clone(),
                    g.cmd.clone(),
                    g.exit_code,
                    snap.tail.unwrap_or_default(),
                )
            };

            let _ = done_tx.send(());

            if should_emit {
                let _ = sup_tx.send(RelayEvent {
                    id: format!("evt_{}", &Uuid::new_v4().simple().to_string()[..10]),
                    kind: "job.exited".to_string(),
                    delivery: DeliveryClass::Wake,
                    repo_id: rid,
                    source_agent: Some(aid.clone()),
                    target_agents: vec![aid],
                    urgent: exit_code.unwrap_or(0) != 0,
                    summary: format!(
                        "Job {} exited (code {}): {}",
                        jid,
                        exit_code
                            .map(|c| c.to_string())
                            .unwrap_or_else(|| "signal".to_string()),
                        cmd_s
                    ),
                    payload: serde_json::json!({
                        "job_id": jid,
                        "status": "job.exited",
                        "exit_code": exit_code,
                        "tail": tail,
                    }),
                    timestamp: Utc::now(),
                });
            }
        });

        // Grace window: 0 means immediate launch-and-sleep.
        let mut interrupted_by_event = None;
        if wait_ms > 0 {
            let sleep = tokio::time::sleep(Duration::from_millis(wait_ms));
            tokio::pin!(sleep);
            tokio::pin!(done_rx);

            loop {
                tokio::select! {
                    _ = &mut done_rx => {
                        // Brief yield so reader tasks flush final stdout bytes
                        tokio::time::sleep(Duration::from_millis(15)).await;
                        break;
                    }
                    _ = &mut sleep => {
                        break;
                    }
                    evt = urgent_rx.recv() => {
                        if let Ok(e) = evt
                            && e.delivery.interrupts() && e.matches_agent(&req.agent_id, &repo_id) {
                                interrupted_by_event = Some(e);
                                break;
                            }
                    }
                }
            }
        }

        // Atomically transition to backgrounded if still running; if it already exited within
        // the grace window, return it inline and suppress any duplicate job.exited event.
        let (snap, just_backgrounded) = {
            let mut g = state.lock().expect("job state lock");
            let bg = if g.status == JobStatus::Running {
                g.backgrounded = true;
                true
            } else {
                false
            };
            (g.snapshot(16_384), bg)
        };
        if just_backgrounded {
            let _ = self.event_tx.send(RelayEvent {
                id: format!("evt_{}", &Uuid::new_v4().simple().to_string()[..10]),
                kind: "job.started".to_string(),
                delivery: DeliveryClass::Observe,
                repo_id,
                source_agent: Some(req.agent_id.clone()),
                target_agents: vec![req.agent_id],
                urgent: false,
                summary: format!("Job {} backgrounded: {}", snap.job_id, snap.cmd),
                payload: serde_json::json!({
                    "job_id": snap.job_id,
                    "cmd": snap.cmd,
                    "started_at_ms": snap.started_at.timestamp_millis(),
                }),
                timestamp: Utc::now(),
            });
        }
        Ok(ExecResult {
            job: snap,
            interrupted_by_event,
        })
    }

    pub fn get_job(&self, job_id: &str, tail_bytes: usize) -> Result<JobSnapshot> {
        let managed = self
            .jobs
            .lock()
            .expect("jobs lock")
            .get(job_id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("job '{}' not found", job_id))?;
        let snap = managed
            .state
            .lock()
            .expect("job state lock")
            .snapshot(tail_bytes);
        Ok(snap)
    }

    pub fn list_jobs(&self, agent_id: Option<&str>, running_only: bool) -> Vec<JobSnapshot> {
        let list: Vec<Arc<ManagedJob>> = self
            .jobs
            .lock()
            .expect("jobs lock")
            .values()
            .cloned()
            .collect();
        let mut snaps: Vec<JobSnapshot> = list
            .into_iter()
            .filter_map(|m| {
                let g = m.state.lock().expect("job state lock");
                if let Some(aid) = agent_id
                    && g.agent_id != aid
                {
                    return None;
                }
                if running_only && g.status != JobStatus::Running {
                    return None;
                }
                Some(g.snapshot(512))
            })
            .collect();
        snaps.sort_by_key(|a| std::cmp::Reverse(a.started_at));
        snaps
    }

    pub fn active_job_summaries(&self, agent_id: &str) -> Vec<String> {
        self.list_jobs(Some(agent_id), true)
            .into_iter()
            .map(|j| format!("{}: {} ({}s)", j.job_id, j.cmd, j.duration_ms / 1000))
            .collect()
    }

    pub async fn send_input(&self, job_id: &str, input: &str, append_newline: bool) -> Result<()> {
        let managed = self
            .jobs
            .lock()
            .expect("jobs lock")
            .get(job_id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("job '{}' not found", job_id))?;
        let mut stdin_guard = managed.stdin.lock().await;
        let stdin = stdin_guard
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("stdin is closed for job '{}'", job_id))?;
        stdin.write_all(input.as_bytes()).await?;
        if append_newline {
            stdin.write_all(b"\n").await?;
        }
        stdin.flush().await?;
        Ok(())
    }

    pub fn kill_job(&self, job_id: &str) -> Result<JobSnapshot> {
        let managed = self
            .jobs
            .lock()
            .expect("jobs lock")
            .get(job_id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("job '{}' not found", job_id))?;
        if let Some(tx) = managed.kill_tx.lock().expect("kill lock").take() {
            let _ = tx.send(());
        } else {
            let st = managed.state.lock().expect("job state lock");
            if st.status != JobStatus::Running {
                return Ok(st.snapshot(1024));
            }
            bail!("kill already requested for job '{}'", job_id);
        }
        Ok(managed.state.lock().expect("job state lock").snapshot(1024))
    }
}

fn spawn_reader<R>(
    reader: R,
    state: Arc<Mutex<JobState>>,
    patterns: Arc<Vec<(String, Regex)>>,
    event_tx: broadcast::Sender<RelayEvent>,
) -> tokio::task::JoinHandle<()>
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut lines = BufReader::new(reader).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let mut with_nl = line.as_bytes().to_vec();
            with_nl.push(b'\n');
            let (jid, aid, rid) = {
                let mut g = state.lock().expect("job state lock");
                g.append_output(&with_nl);
                (g.job_id.clone(), g.agent_id.clone(), g.repo_id.clone())
            };
            for (pat_str, re) in patterns.iter() {
                if re.is_match(&line) {
                    let _ = event_tx.send(RelayEvent {
                        id: format!("evt_{}", &Uuid::new_v4().simple().to_string()[..10]),
                        kind: "job.pattern_matched".to_string(),
                        delivery: DeliveryClass::Wake,
                        repo_id: rid.clone(),
                        source_agent: Some(aid.clone()),
                        target_agents: vec![aid.clone()],
                        urgent: false,
                        summary: format!("Job {} matched /{}/: {}", jid, pat_str, line),
                        payload: serde_json::json!({
                            "job_id": jid,
                            "pattern": pat_str,
                            "line": line,
                        }),
                        timestamp: Utc::now(),
                    });
                }
            }
        }
    })
}

fn discover_ssh_auth_sock() -> Option<std::path::PathBuf> {
    let home = std::env::var_os("HOME").map(std::path::PathBuf::from)?;
    let candidates = [
        home.join("Library/Group Containers/2BUA8C4S2C.com.1password/t/agent.sock"),
        home.join(".1password/agent.sock"),
    ];
    candidates.into_iter().find(|p| p.exists())
}

fn prune_finished_jobs(jobs: &mut HashMap<String, Arc<ManagedJob>>) {
    let mut finished: Vec<(String, DateTime<Utc>)> = jobs
        .iter()
        .filter_map(|(id, m)| {
            let g = m.state.lock().expect("job state lock");
            if g.status != JobStatus::Running {
                Some((id.clone(), g.finished_at.unwrap_or(g.started_at)))
            } else {
                None
            }
        })
        .collect();
    if finished.len() <= MAX_FINISHED_JOBS {
        return;
    }
    finished.sort_by_key(|(_, ts)| *ts);
    let to_remove = finished.len() - MAX_FINISHED_JOBS;
    for (id, _) in finished.into_iter().take(to_remove) {
        jobs.remove(&id);
    }
}

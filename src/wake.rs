use crate::model::{AlertItem, RelayEvent, WakeTarget};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::sync::broadcast;
use tracing::{debug, warn};

const MAX_ALERTS_PER_AGENT: usize = 32;
const WAKE_COALESCE_WINDOW: Duration = Duration::from_millis(200);

#[derive(Clone)]
pub struct WakeManager {
    targets: Arc<Mutex<HashMap<String, WakeTarget>>>,
    default_target: WakeTarget,
    /// Per-agent unacknowledged alert queue (piggybacked on MCP tool responses).
    alerts: Arc<Mutex<HashMap<String, VecDeque<AlertItem>>>>,
    last_wake: Arc<Mutex<HashMap<String, Instant>>>,
    http: reqwest::Client,
}

impl WakeManager {
    pub fn new(default_target: WakeTarget) -> Self {
        Self {
            targets: Arc::new(Mutex::new(HashMap::new())),
            default_target,
            alerts: Arc::new(Mutex::new(HashMap::new())),
            last_wake: Arc::new(Mutex::new(HashMap::new())),
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .expect("reqwest client"),
        }
    }

    pub fn set_target(&self, agent_id: &str, target: WakeTarget) {
        self.targets
            .lock()
            .expect("wake targets lock")
            .insert(agent_id.to_string(), target);
    }

    pub fn has_target_for(&self, agent_id: &str) -> bool {
        let map = self.targets.lock().expect("wake targets lock");
        let target = map.get(agent_id).unwrap_or(&self.default_target);
        *target != WakeTarget::None
    }

    pub fn push_alert(&self, agent_id: &str, alert: AlertItem) {
        let mut map = self.alerts.lock().expect("alerts lock");
        let q = map.entry(agent_id.to_string()).or_default();
        if q.len() >= MAX_ALERTS_PER_AGENT {
            q.pop_front();
        }
        q.push_back(alert);
    }

    pub fn drain_alerts(&self, agent_id: &str) -> Vec<AlertItem> {
        let mut map = self.alerts.lock().expect("alerts lock");
        map.remove(agent_id)
            .map(|q| q.into_iter().collect())
            .unwrap_or_default()
    }

    /// Background listener that records alerts and triggers push wakeups for local agents.
    pub fn spawn_dispatcher(
        &self,
        mut event_rx: broadcast::Receiver<RelayEvent>,
        local_agents: Arc<Mutex<HashMap<String, String>>>, // agent_id -> repo_id
    ) {
        let mgr = self.clone();
        tokio::spawn(async move {
            loop {
                match event_rx.recv().await {
                    Ok(evt) => {
                        let recipients: Vec<String> = {
                            let map = local_agents.lock().expect("local_agents lock");
                            map.iter()
                                .filter(|(aid, rid)| evt.matches_agent(aid, rid))
                                .map(|(aid, _)| aid.clone())
                                .collect()
                        };

                        for aid in recipients {
                            if !is_actionable_alert(&evt, &aid) {
                                continue;
                            }
                            mgr.push_alert(
                                &aid,
                                AlertItem {
                                    kind: evt.kind.clone(),
                                    summary: evt.summary.clone(),
                                    ref_id: evt
                                        .payload
                                        .get("job_id")
                                        .or_else(|| evt.payload.get("thread_id"))
                                        .or_else(|| evt.payload.get("id"))
                                        .and_then(|v| v.as_str())
                                        .map(|s| s.to_string()),
                                },
                            );
                            // `workspace.busy` is passive-only (piggybacked in `_alerts`),
                            // never an active push-wake that interrupts idle or waiting agents.
                            if evt.kind != "workspace.busy" {
                                mgr.trigger_wake(&aid, &evt);
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        warn!("wake dispatcher lagged by {} events", n);
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        });
    }

    fn trigger_wake(&self, agent_id: &str, event: &RelayEvent) {
        let target = {
            let map = self.targets.lock().expect("wake targets lock");
            map.get(agent_id)
                .cloned()
                .unwrap_or_else(|| self.default_target.clone())
        };
        if target == WakeTarget::None {
            return;
        }

        // Coalesce bursty wakeups per agent (urgent events bypass coalescing).
        if !event.urgent {
            let mut lw = self.last_wake.lock().expect("last_wake lock");
            let now = Instant::now();
            if let Some(prev) = lw.get(agent_id)
                && now.duration_since(*prev) < WAKE_COALESCE_WINDOW
            {
                debug!("coalesced wakeup for {}", agent_id);
                return;
            }
            lw.insert(agent_id.to_string(), now);
        }

        let aid = agent_id.to_string();
        let evt = event.clone();
        let http = self.http.clone();

        tokio::spawn(async move {
            match target {
                WakeTarget::None => {}
                WakeTarget::Webhook { url, bearer_token } => {
                    let mut req = http.post(&url).json(&serde_json::json!({
                        "agent_id": aid,
                        "event": evt,
                    }));
                    if let Some(tok) = bearer_token {
                        req = req.bearer_auth(tok);
                    }
                    if let Err(err) = req.send().await {
                        warn!("wake webhook failed for {}: {}", aid, err);
                    }
                }
                WakeTarget::Command { program, args } => {
                    let expanded_args: Vec<String> = args
                        .into_iter()
                        .map(|a| {
                            a.replace("{agent_id}", &aid)
                                .replace("{event_kind}", &evt.kind)
                                .replace("{summary}", &evt.summary)
                        })
                        .collect();
                    let payload = serde_json::to_string(&serde_json::json!({
                        "agent_id": aid,
                        "event": evt,
                    }))
                    .unwrap_or_default();

                    match Command::new(&program)
                        .args(&expanded_args)
                        .env("RELAY_AGENT_ID", &aid)
                        .env("RELAY_EVENT_KIND", &evt.kind)
                        .env("RELAY_EVENT_SUMMARY", &evt.summary)
                        .stdin(std::process::Stdio::piped())
                        .stdout(std::process::Stdio::null())
                        .stderr(std::process::Stdio::null())
                        .spawn()
                    {
                        Ok(mut child) => {
                            if let Some(mut stdin) = child.stdin.take() {
                                let _ = stdin.write_all(payload.as_bytes()).await;
                            }
                            let _ = child.wait().await;
                        }
                        Err(err) => {
                            warn!("wake command '{}' failed for {}: {}", program, aid, err);
                        }
                    }
                }
            }
        });
    }
}

/// Only actionable events belong in an agent's alert/wakeup queue.
/// Passive status chatter (`peer.status`, `peer.checkin`, `ctx.updated`, `job.started`,
/// `wait.updated`, unassigned `task.*`) stays on `/ws/events` for CLI & UI without waking agents.
pub fn is_actionable_alert(evt: &RelayEvent, agent_id: &str) -> bool {
    if evt.kind.starts_with("msg.") || evt.kind == "workspace.busy" {
        return true;
    }
    if matches!(
        evt.kind.as_str(),
        "job.exited" | "job.pattern_matched" | "job.idle"
    ) {
        return true;
    }
    if evt.kind == "task.created" && evt.target_agents.iter().any(|t| t == agent_id) {
        return true;
    }
    false
}

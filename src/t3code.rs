use crate::model::{
    AdapterWsFrame, AskWatcherRecord, DeliveryClass, MessageKind, MessagePriority, RelayEvent,
    UnreadWakeup, WakeReceiptRequest, WakeStatus,
};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use std::collections::{HashMap, HashSet, VecDeque};
use std::process::Stdio;
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message as WsMsg;
use tracing::{debug, info, warn};

const MAX_DELIVERED_CACHE: usize = 500;
const NEGATIVE_CACHE_TTL: Duration = Duration::from_secs(300);

#[derive(Debug, Clone)]
pub struct T3CodeBridgeConfig {
    pub node_url: String,
    pub t3_bin: String,
    pub base_dir: Option<String>,
    pub projects: Vec<String>,
    pub poll_interval: Duration,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct T3ThreadListItem {
    thread_id: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct T3ThreadShowResponse {
    thread: T3ThreadDetail,
    #[serde(default)]
    messages: Vec<T3ThreadMessage>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct T3ThreadDetail {
    #[serde(default)]
    title: String,
    #[serde(default)]
    status: String,
    #[serde(default)]
    provider_instance_id: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    runtime_mode: Option<String>,
    #[serde(default)]
    worktree_path: Option<String>,
    #[serde(default)]
    pending_request_count: u64,
    #[serde(default)]
    archived: bool,
    #[serde(default)]
    blocked_on_thread_wait: Option<bool>,
    #[serde(default)]
    updated_at: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct T3ThreadMessage {
    #[serde(default)]
    role: String,
    #[serde(default)]
    text: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct T3SendResponse {
    #[serde(default)]
    delivery: Option<String>,
}

#[derive(Default)]
struct DeliveredCache {
    set: HashSet<String>,
    order: VecDeque<String>,
}

impl DeliveredCache {
    fn remember(&mut self, key: String) -> bool {
        if self.set.contains(&key) {
            return false;
        }
        if self.order.len() >= MAX_DELIVERED_CACHE
            && let Some(old) = self.order.pop_front()
        {
            self.set.remove(&old);
        }
        self.order.push_back(key.clone());
        self.set.insert(key);
        true
    }
}

struct BridgeState {
    cfg: T3CodeBridgeConfig,
    http: reqwest::Client,
    known_threads: HashSet<String>,
    thread_project_cwd: HashMap<String, String>,
    not_t3_threads: HashMap<String, Instant>,
    last_turn_state: HashMap<String, String>,
    delivered: DeliveredCache,
}

impl BridgeState {
    fn new(cfg: T3CodeBridgeConfig) -> Self {
        Self {
            cfg,
            http: reqwest::Client::new(),
            known_threads: HashSet::new(),
            thread_project_cwd: HashMap::new(),
            not_t3_threads: HashMap::new(),
            last_turn_state: HashMap::new(),
            delivered: DeliveredCache::default(),
        }
    }

    fn base_url(&self) -> &str {
        self.cfg.node_url.trim_end_matches('/')
    }

    fn ws_url(&self) -> String {
        let base = self.base_url();
        let ws_base = if let Some(rest) = base.strip_prefix("https://") {
            format!("wss://{}", rest)
        } else if let Some(rest) = base.strip_prefix("http://") {
            format!("ws://{}", rest)
        } else {
            format!("ws://{}", base)
        };
        format!("{}/ws/events?adapter=t3code", ws_base)
    }

    fn is_negatively_cached(&mut self, id: &str) -> bool {
        if let Some(ts) = self.not_t3_threads.get(id) {
            if ts.elapsed() < NEGATIVE_CACHE_TTL {
                return true;
            }
            self.not_t3_threads.remove(id);
        }
        false
    }

    fn t3_cmd(&self) -> Command {
        let mut cmd = Command::new(&self.cfg.t3_bin);
        if let Some(ref base_dir) = self.cfg.base_dir {
            cmd.arg("--base-dir").arg(base_dir);
        }
        cmd.stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        cmd
    }

    async fn fetch_thread_show(
        &self,
        thread_id: &str,
        messages: usize,
    ) -> Option<T3ThreadShowResponse> {
        let mut cmd = self.t3_cmd();
        cmd.args([
            "thread",
            "show",
            thread_id,
            "--messages",
            &messages.to_string(),
            "--json",
        ]);
        let out = tokio::time::timeout(Duration::from_secs(10), cmd.output())
            .await
            .ok()?
            .ok()?;
        if !out.status.success() {
            return None;
        }
        serde_json::from_slice::<T3ThreadShowResponse>(&out.stdout).ok()
    }

    async fn fetch_project_threads(&self, project: &str) -> Vec<T3ThreadListItem> {
        let mut cmd = self.t3_cmd();
        cmd.args(["thread", "list", "--project", project, "--json"]);
        let Ok(Ok(out)) = tokio::time::timeout(Duration::from_secs(10), cmd.output()).await else {
            return Vec::new();
        };
        if !out.status.success() {
            return Vec::new();
        }
        serde_json::from_slice::<Vec<T3ThreadListItem>>(&out.stdout).unwrap_or_default()
    }

    async fn send_thread_message(&self, thread_id: &str, prompt: &str) -> Result<WakeStatus> {
        let mut cmd = self.t3_cmd();
        cmd.args(["thread", "send", thread_id, "-", "--json"])
            .stdin(Stdio::piped());
        let mut child = cmd
            .spawn()
            .with_context(|| format!("failed to spawn '{}'", self.cfg.t3_bin))?;
        if let Some(mut stdin) = child.stdin.take() {
            stdin.write_all(prompt.as_bytes()).await?;
            stdin.shutdown().await?;
        }
        let out = tokio::time::timeout(Duration::from_secs(15), child.wait_with_output())
            .await
            .context("timed out running t3 thread send")??;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
            let stdout = String::from_utf8_lossy(&out.stdout).trim().to_string();
            let detail = if !stderr.is_empty() { stderr } else { stdout };
            anyhow::bail!("t3 thread send failed ({}): {}", out.status, detail);
        }
        let parsed = serde_json::from_slice::<T3SendResponse>(&out.stdout).ok();
        let status = match parsed.and_then(|p| p.delivery).as_deref() {
            Some("queued") => WakeStatus::Steered,
            _ => WakeStatus::Woken,
        };
        Ok(status)
    }

    async fn is_t3_thread(&mut self, agent_id: &str) -> bool {
        if self.known_threads.contains(agent_id) {
            return true;
        }
        if self.is_negatively_cached(agent_id) {
            return false;
        }
        if self.fetch_thread_show(agent_id, 0).await.is_some() {
            self.known_threads.insert(agent_id.to_string());
            true
        } else {
            self.not_t3_threads
                .insert(agent_id.to_string(), Instant::now());
            false
        }
    }

    async fn drain_alerts(&self, agent_id: &str) {
        let url = format!("{}/api/alerts/{}", self.base_url(), agent_id);
        let _ = self
            .http
            .get(&url)
            .timeout(Duration::from_secs(2))
            .send()
            .await;
    }

    async fn fulfill_ask_watchers(&self, agent_id: &str, latest_text: Option<&str>) {
        let url = format!("{}/api/adapter/ask-watchers/{}", self.base_url(), agent_id);
        let Ok(resp) = self
            .http
            .get(&url)
            .timeout(Duration::from_secs(2))
            .send()
            .await
        else {
            return;
        };
        if !resp.status().is_success() {
            return;
        }
        let Ok(watchers) = resp.json::<Vec<AskWatcherRecord>>().await else {
            return;
        };
        if watchers.is_empty() {
            return;
        }

        let body_text = latest_text
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("(agent finished turn without a text response)");
        let truncated: String = body_text.chars().take(8000).collect();

        for w in watchers {
            let consume_url = format!(
                "{}/api/adapter/ask-watchers/{}/consume",
                self.base_url(),
                w.thread_id
            );
            let Ok(cresp) = self
                .http
                .post(&consume_url)
                .json(&serde_json::json!({ "target_agent": agent_id }))
                .timeout(Duration::from_secs(2))
                .send()
                .await
            else {
                continue;
            };
            let consumed = cresp
                .json::<serde_json::Value>()
                .await
                .ok()
                .and_then(|v| v.get("consumed").and_then(|b| b.as_bool()))
                .unwrap_or(false);
            if !consumed {
                continue;
            }
            let reply_url = format!("{}/api/threads/{}/reply", self.base_url(), w.thread_id);
            let _ = self
                .http
                .post(&reply_url)
                .json(&serde_json::json!({
                    "from_agent": agent_id,
                    "body": format!("[auto-reply on turn end]\n\n{}", truncated),
                    "priority": "urgent",
                }))
                .timeout(Duration::from_secs(3))
                .send()
                .await;
        }
    }

    async fn sync_threads_to_ws(&mut self, frames_out: &mut Vec<AdapterWsFrame>) {
        // 1. Discover threads from configured --project roots (single source of state transitions below).
        let projects = self.cfg.projects.clone();
        for proj in projects {
            for item in self.fetch_project_threads(&proj).await {
                self.known_threads.insert(item.thread_id.clone());
                self.thread_project_cwd
                    .entry(item.thread_id)
                    .or_insert_with(|| proj.clone());
            }
        }

        // 2. Refresh detailed state for every tracked thread and detect turn completion.
        let tracked: Vec<String> = self.known_threads.iter().cloned().collect();
        for tid in tracked {
            let Some(detail_resp) = self.fetch_thread_show(&tid, 3).await else {
                continue;
            };
            let t = detail_resp.thread;
            let turn_state = map_t3_turn_state(
                &t.status,
                t.archived,
                t.blocked_on_thread_wait.unwrap_or(false),
            );
            let prev = self.last_turn_state.insert(tid.clone(), turn_state.clone());
            let turn_started = prev.as_deref() != Some("running") && turn_state == "running";
            let turn_ended = prev.as_deref() == Some("running") && turn_state == "idle";

            let latest_assistant = detail_resp
                .messages
                .iter()
                .rev()
                .find(|m| m.role == "assistant" && !m.text.trim().is_empty())
                .map(|m| m.text.trim().to_string());
            let last_activity = latest_assistant.as_deref().map(summarize_activity);
            let aliases = build_t3_aliases(&t.title, &tid);
            let default_cwd = t
                .worktree_path
                .and_then(|s| non_empty(&s))
                .or_else(|| self.thread_project_cwd.get(&tid).cloned());

            frames_out.push(AdapterWsFrame::RuntimeUpdate {
                agent_id: tid.clone(),
                default_name: non_empty(&t.title),
                workspace_aliases: if aliases.is_empty() {
                    None
                } else {
                    Some(aliases)
                },
                default_cwd,
                turn_state: Some(turn_state),
                last_turn_at: t.updated_at.as_deref().and_then(parse_iso_dt),
                pending_permission: Some(t.pending_request_count > 0),
                last_activity,
                provider: t.provider_instance_id.and_then(|s| non_empty(&s)),
                model: t.model.and_then(|s| non_empty(&s)),
                mode_id: t.runtime_mode.and_then(|s| non_empty(&s)),
                thinking_option_id: None,
                turn_started,
            });

            if turn_ended {
                self.fulfill_ask_watchers(&tid, latest_assistant.as_deref())
                    .await;
            }
        }
    }

    async fn replay_unread_wakeups(&mut self, frames_out: &mut Vec<AdapterWsFrame>) {
        let url = format!(
            "{}/api/adapter/unread-wakeups?since_secs=600",
            self.base_url()
        );
        let Ok(resp) = self
            .http
            .get(&url)
            .timeout(Duration::from_secs(3))
            .send()
            .await
        else {
            return;
        };
        if !resp.status().is_success() {
            return;
        }
        let Ok(wakeups) = resp.json::<Vec<UnreadWakeup>>().await else {
            return;
        };
        for item in wakeups {
            let msg = item.message;
            let kind = match msg.kind {
                MessageKind::Ask => "msg.ask",
                MessageKind::Reply => "msg.reply",
                _ => "msg.received",
            };
            let preview: String = msg.body.chars().take(120).collect();
            let urgent = msg.priority == MessagePriority::Urgent
                || matches!(msg.kind, MessageKind::Ask | MessageKind::Reply);
            let synthetic = RelayEvent {
                id: format!("replay_{}", msg.id),
                kind: kind.to_string(),
                delivery: if urgent {
                    DeliveryClass::Interrupt
                } else {
                    DeliveryClass::Wake
                },
                repo_id: msg.repo_id.clone(),
                source_agent: Some(msg.from_agent.clone()),
                target_agents: item.target_agents.clone(),
                urgent,
                summary: format!(
                    "Message from {} to {}: {}",
                    msg.from_agent, msg.to_target, preview
                ),
                payload: serde_json::to_value(&msg).unwrap_or_default(),
                timestamp: msg.created_at,
            };
            let prompt = format_event_prompt(&synthetic);
            for target_id in &item.target_agents {
                if target_id == &msg.from_agent {
                    continue;
                }
                if !self.is_t3_thread(target_id).await {
                    continue;
                }
                if !self.delivered.remember(format!("{}:{}", msg.id, target_id)) {
                    continue;
                }
                self.drain_alerts(target_id).await;
                match self.send_thread_message(target_id, &prompt).await {
                    Ok(_) => {
                        frames_out.push(AdapterWsFrame::AckWake {
                            message_id: msg.id.clone(),
                            agent_id: target_id.clone(),
                        });
                    }
                    Err(err) => {
                        warn!(thread_id = %target_id, error = %err, "t3code replay wakeup failed");
                    }
                }
            }
        }
    }

    async fn handle_event(&mut self, event: RelayEvent, frames_out: &mut Vec<AdapterWsFrame>) {
        // Track peers checking in from T3 Code threads automatically.
        if matches!(event.kind.as_str(), "peer.checkin" | "peer.status")
            && event.payload.get("source").and_then(|v| v.as_str()) == Some("peer_set")
            && let Some(peer_id) = event
                .payload
                .get("peer")
                .and_then(|p| p.get("id"))
                .and_then(|v| v.as_str())
        {
            let _ = self.is_t3_thread(peer_id).await;
        }

        if !event.delivery.wakes() {
            return;
        }

        let msg_id = if event.kind.starts_with("msg.") {
            event
                .payload
                .get("id")
                .and_then(|v| v.as_str())
                .map(str::to_string)
        } else {
            None
        };
        let prompt = format_event_prompt(&event);

        for target_id in &event.target_agents {
            if !event.kind.starts_with("job.") && event.source_agent.as_deref() == Some(target_id) {
                continue;
            }
            if !self.is_t3_thread(target_id).await {
                continue;
            }
            if let Some(ref mid) = msg_id
                && !self.delivered.remember(format!("{}:{}", mid, target_id))
            {
                continue;
            }

            self.drain_alerts(target_id).await;
            match self.send_thread_message(target_id, &prompt).await {
                Ok(status) => {
                    if let Some(ref mid) = msg_id {
                        frames_out.push(AdapterWsFrame::AckWake {
                            message_id: mid.clone(),
                            agent_id: target_id.clone(),
                        });
                    }
                    frames_out.push(AdapterWsFrame::WakeReceipt(WakeReceiptRequest {
                        event_id: event.id.clone(),
                        agent_id: target_id.clone(),
                        status,
                        detail: Some("delivered via t3 thread send".to_string()),
                    }));
                }
                Err(err) => {
                    warn!(thread_id = %target_id, error = %err, "t3code wake delivery failed");
                    frames_out.push(AdapterWsFrame::WakeReceipt(WakeReceiptRequest {
                        event_id: event.id.clone(),
                        agent_id: target_id.clone(),
                        status: WakeStatus::Failed,
                        detail: Some(err.to_string()),
                    }));
                }
            }
        }
    }
}

pub async fn run_t3code_bridge(cfg: T3CodeBridgeConfig) -> Result<()> {
    let (_tx, rx) = watch::channel(false);
    run_t3code_bridge_until(cfg, rx).await
}

pub async fn run_t3code_bridge_until(
    cfg: T3CodeBridgeConfig,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut state = BridgeState::new(cfg);
    let mut backoff = Duration::from_millis(250);

    loop {
        if *shutdown.borrow() {
            return Ok(());
        }

        let ws_url = state.ws_url();
        match tokio_tungstenite::connect_async(&ws_url).await {
            Ok((ws_stream, _)) => {
                info!(ws_url = %ws_url, "connected t3code bridge to relay node");
                backoff = Duration::from_millis(250);
                let (mut ws_write, mut ws_read) = ws_stream.split();

                let mut initial_frames = Vec::new();
                state.sync_threads_to_ws(&mut initial_frames).await;
                state.replay_unread_wakeups(&mut initial_frames).await;
                if send_ws_frames(&mut ws_write, &initial_frames)
                    .await
                    .is_err()
                {
                    continue;
                }

                let mut ticker = tokio::time::interval(state.cfg.poll_interval);
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                ticker.tick().await; // consume immediate first tick

                loop {
                    tokio::select! {
                        changed = shutdown.changed() => {
                            if changed.is_err() || *shutdown.borrow() {
                                let _ = ws_write.close().await;
                                return Ok(());
                            }
                        }
                        _ = ticker.tick() => {
                            let mut frames = Vec::new();
                            state.sync_threads_to_ws(&mut frames).await;
                            if send_ws_frames(&mut ws_write, &frames).await.is_err() {
                                break;
                            }
                        }
                        msg = ws_read.next() => {
                            match msg {
                                Some(Ok(WsMsg::Text(txt))) => {
                                    if let Ok(evt) = serde_json::from_str::<RelayEvent>(&txt) {
                                        let mut frames = Vec::new();
                                        state.handle_event(evt, &mut frames).await;
                                        if send_ws_frames(&mut ws_write, &frames).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                                Some(Ok(WsMsg::Ping(data))) => {
                                    if ws_write.send(WsMsg::Pong(data)).await.is_err() {
                                        break;
                                    }
                                }
                                Some(Ok(WsMsg::Close(_))) | None => {
                                    debug!("relay node websocket closed; reconnecting");
                                    break;
                                }
                                Some(Err(err)) => {
                                    warn!(error = %err, "relay node websocket read error; reconnecting");
                                    break;
                                }
                                _ => {}
                            }
                        }
                    }
                }
            }
            Err(err) => {
                warn!(ws_url = %ws_url, error = %err, "t3code bridge connect failed; retrying");
            }
        }

        tokio::select! {
            _ = tokio::time::sleep(backoff) => {}
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
            }
        }
        backoff = (backoff * 2).min(Duration::from_secs(5));
    }
}

async fn send_ws_frames<S>(ws_write: &mut S, frames: &[AdapterWsFrame]) -> Result<()>
where
    S: SinkExt<WsMsg> + Unpin,
    S::Error: std::fmt::Display,
{
    for frame in frames {
        let json = serde_json::to_string(frame)?;
        ws_write
            .send(WsMsg::Text(json.into()))
            .await
            .map_err(|e| anyhow::anyhow!("ws send error: {}", e))?;
    }
    Ok(())
}

fn map_t3_turn_state(status: &str, archived: bool, blocked_on_wait: bool) -> String {
    if archived {
        return "offline".to_string();
    }
    if blocked_on_wait {
        return "waiting_subagent".to_string();
    }
    match status.to_ascii_lowercase().as_str() {
        "running" | "active" | "streaming" | "starting" => "running".to_string(),
        "archived" => "offline".to_string(),
        _ => "idle".to_string(),
    }
}

fn build_t3_aliases(title: &str, thread_id: &str) -> Vec<String> {
    let trimmed = title.trim();
    if trimmed.is_empty() || trimmed == thread_id || trimmed.len() > 48 {
        return Vec::new();
    }
    vec![trimmed.to_string()]
}

fn non_empty(s: &str) -> Option<String> {
    let t = s.trim();
    if t.is_empty() {
        None
    } else {
        Some(t.to_string())
    }
}

fn parse_iso_dt(s: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|dt| dt.with_timezone(&Utc))
}

fn summarize_activity(text: &str) -> String {
    let single_line: String = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if single_line.chars().count() <= 220 {
        single_line
    } else {
        let head: String = single_line.chars().take(217).collect();
        format!("{}...", head)
    }
}

fn format_event_prompt(event: &RelayEvent) -> String {
    let header = format!("[relay:{}] {}", event.kind, event.summary);
    if event.kind == "job.exited" || event.kind == "job.killed" {
        let tail = event
            .payload
            .get("tail")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .unwrap_or("");
        if !tail.is_empty() {
            let trimmed: String = tail
                .chars()
                .rev()
                .take(2000)
                .collect::<String>()
                .chars()
                .rev()
                .collect();
            return format!("{}\n\nOutput tail:\n```\n{}\n```", header, trimmed);
        }
    }
    if event.kind.starts_with("msg.") {
        let body = event
            .payload
            .get("body")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let thread = event
            .payload
            .get("thread_id")
            .and_then(|v| v.as_str())
            .map(|t| format!(" (thread: {})", t))
            .unwrap_or_default();
        if !body.is_empty() {
            return format!("{}{}\n\n{}", header, thread, body);
        }
    }
    header
}

use crate::hub::HubCore;
use crate::mcp;
use crate::model::{
    AgentRecord, AgentStatus, AgentWaitState, AskWatcherRecord, CheckinRequest, CheckinResponse,
    ContextEntry, ContextSummary, CreateTaskRequest, ExecRequest, HubSendMessageResult,
    JobSnapshot, JobStatus, ListMessagesQuery, ListTasksQuery, MessagePriority, MessageRecord,
    PeerInspectResponse, PeersListQuery, PendingAsk, RelayEvent, SendMessageRequest,
    SendMessageResponse, SetContextRequest, SituationalAwareness, StatusUpdateRequest, TaskRecord,
    UnreadWakeup, UpdateTaskRequest, WaitingJob, WakeReceiptRequest, WakeStatus, WakeTarget,
};
use crate::repo;
use crate::runner::{ExecResult, JobRunner};
use crate::wake::WakeManager;
use anyhow::{Context, Result, bail};
use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post};
use axum::{Json, Router};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tower_http::cors::CorsLayer;
use tracing::{info, warn};

#[derive(Clone)]
pub enum HubBackend {
    Embedded(Arc<HubCore>),
    Remote {
        base_url: String,
        token: Option<String>,
        http: reqwest::Client,
    },
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct PersistedNodeState {
    #[serde(default)]
    sessions: HashMap<String, String>,
    #[serde(default)]
    local_agents: HashMap<String, String>,
    #[serde(default)]
    agent_cwds: HashMap<String, String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct NodeCheckinInput {
    pub agent_id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub aliases: Option<Vec<String>>,
    #[serde(default)]
    pub preserve_existing_name: bool,
    #[serde(default)]
    pub preserve_existing_workspace: bool,
    #[serde(default)]
    pub merge_aliases: bool,
    #[serde(default)]
    pub role: Option<String>,
    pub cwd: String,
    #[serde(default)]
    pub status: Option<AgentStatus>,
    #[serde(default)]
    pub turn_state: Option<String>,
    #[serde(default)]
    pub last_turn_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default)]
    pub pending_permission: Option<bool>,
    #[serde(default)]
    pub last_activity: Option<String>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub claimed_paths: Option<Vec<String>>,
    #[serde(default)]
    pub wake: Option<WakeTarget>,
}

#[derive(Clone)]
pub struct NodeState {
    pub host: String,
    pub hub: HubBackend,
    pub runner: JobRunner,
    pub wake: WakeManager,
    pub event_tx: broadcast::Sender<RelayEvent>,
    /// Live wake-delivery receipts posted by connected wake adapters (e.g. paseo-relay).
    pub receipt_tx: broadcast::Sender<WakeReceiptRequest>,
    /// Number of currently connected wake adapters on `/ws/events?adapter=...`.
    pub connected_wake_adapters: Arc<AtomicUsize>,
    /// MCP session_id -> agent_id
    pub sessions: Arc<Mutex<HashMap<String, String>>>,
    /// Local agent_id -> repo_id (for event routing & wakeups)
    pub local_agents: Arc<Mutex<HashMap<String, String>>>,
    /// Local agent_id -> last known cwd
    pub agent_cwds: Arc<Mutex<HashMap<String, String>>>,
    /// Per-agent turn-start cutoff: unanswered asks older than this no longer show as "waiting".
    pub asks_cleared_at: Arc<Mutex<HashMap<String, chrono::DateTime<chrono::Utc>>>>,
    /// Optional path for persisting MCP session/agent bindings across node restarts.
    state_file: Option<PathBuf>,
}

impl NodeState {
    pub fn new(host: String, hub: HubBackend, default_wake: WakeTarget) -> Self {
        Self::new_with_state_file(host, hub, default_wake, None)
    }

    pub fn new_with_state_file(
        host: String,
        hub: HubBackend,
        default_wake: WakeTarget,
        state_file: Option<PathBuf>,
    ) -> Self {
        let loaded: PersistedNodeState = state_file
            .as_ref()
            .and_then(|p| std::fs::read_to_string(p).ok())
            .and_then(|txt| serde_json::from_str(&txt).ok())
            .unwrap_or_default();

        let (event_tx, _) = broadcast::channel(1024);
        let (receipt_tx, _) = broadcast::channel(256);
        let runner = JobRunner::new(event_tx.clone());
        let wake = WakeManager::new(default_wake);
        let local_agents = Arc::new(Mutex::new(loaded.local_agents));

        // Start local wakeup & alert dispatcher
        wake.spawn_dispatcher(event_tx.subscribe(), local_agents.clone());

        // Bridge Hub events into Node's unified event_tx
        match &hub {
            HubBackend::Embedded(core) => {
                let mut rx = core.subscribe();
                let tx = event_tx.clone();
                tokio::spawn(async move {
                    loop {
                        match rx.recv().await {
                            Ok(evt) => {
                                let _ = tx.send(evt);
                            }
                            Err(broadcast::error::RecvError::Lagged(n)) => {
                                warn!("embedded hub bridge lagged {} events", n);
                            }
                            Err(broadcast::error::RecvError::Closed) => break,
                        }
                    }
                });
            }
            HubBackend::Remote {
                base_url, token, ..
            } => {
                spawn_remote_ws_bridge(base_url.clone(), token.clone(), event_tx.clone());
            }
        }

        Self {
            host,
            hub,
            runner,
            wake,
            event_tx,
            receipt_tx,
            connected_wake_adapters: Arc::new(AtomicUsize::new(0)),
            sessions: Arc::new(Mutex::new(loaded.sessions)),
            local_agents,
            agent_cwds: Arc::new(Mutex::new(loaded.agent_cwds)),
            asks_cleared_at: Arc::new(Mutex::new(HashMap::new())),
            state_file,
        }
    }

    pub fn bind_session(&self, session_id: &str, agent_id: &str) {
        self.sessions
            .lock()
            .expect("sessions lock")
            .insert(session_id.to_string(), agent_id.to_string());
        self.persist_state();
    }

    pub fn ensure_local_agent(&self, agent_id: &str, repo_id: Option<&str>, cwd: Option<&str>) {
        let mut changed = false;
        if let Some(r) = repo_id {
            let mut map = self.local_agents.lock().expect("local_agents lock");
            if map.get(agent_id).map(|s| s.as_str()) != Some(r) {
                map.insert(agent_id.to_string(), r.to_string());
                changed = true;
            }
        } else {
            let mut map = self.local_agents.lock().expect("local_agents lock");
            if !map.contains_key(agent_id) {
                map.insert(agent_id.to_string(), String::new());
                changed = true;
            }
        }
        if let Some(c) = cwd {
            let mut cwds = self.agent_cwds.lock().expect("agent_cwds lock");
            if cwds.get(agent_id).map(|s| s.as_str()) != Some(c) {
                cwds.insert(agent_id.to_string(), c.to_string());
                changed = true;
            }
        }
        if changed {
            self.persist_state();
        }
    }

    pub fn persist_state(&self) {
        let Some(ref path) = self.state_file else {
            return;
        };
        let snapshot = PersistedNodeState {
            sessions: self.sessions.lock().expect("sessions lock").clone(),
            local_agents: self.local_agents.lock().expect("local_agents lock").clone(),
            agent_cwds: self.agent_cwds.lock().expect("agent_cwds lock").clone(),
        };
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            let _ = std::fs::create_dir_all(parent);
        }
        if let Ok(json) = serde_json::to_string_pretty(&snapshot) {
            let tmp = path.with_extension("json.tmp");
            if std::fs::write(&tmp, json).is_ok() {
                let _ = std::fs::rename(&tmp, path);
            }
        }
    }

    pub async fn checkin(&self, input: NodeCheckinInput) -> Result<CheckinResponse> {
        let ws = repo::inspect_workspace(&input.cwd, &self.host).await;
        let active_jobs = self.runner.active_job_summaries(&input.agent_id);
        let agent_id = input.agent_id.clone();
        let req = CheckinRequest {
            id: input.agent_id,
            name: input.name,
            aliases: input.aliases,
            preserve_existing_name: input.preserve_existing_name,
            preserve_existing_workspace: input.preserve_existing_workspace,
            merge_aliases: input.merge_aliases,
            role: input.role,
            workspace: ws,
            status: input.status,
            turn_state: input.turn_state,
            last_turn_at: input.last_turn_at,
            pending_permission: input.pending_permission,
            last_activity: input.last_activity,
            summary: input.summary,
            claimed_paths: input.claimed_paths,
            active_jobs: Some(active_jobs),
        };

        let resp = match &self.hub {
            HubBackend::Embedded(core) => core.checkin(req)?,
            HubBackend::Remote {
                base_url,
                token,
                http,
            } => remote_post(http, base_url, token.as_deref(), "/api/checkin", &req).await?,
        };

        // Use the persisted agent's effective repo_id and cwd (honoring preserve_existing_workspace).
        self.ensure_local_agent(&agent_id, Some(&resp.agent.repo_id), Some(&resp.agent.cwd));
        if let Some(wt) = input.wake {
            self.wake.set_target(&agent_id, wt);
        }

        Ok(resp)
    }

    pub async fn get_agent(&self, identifier: &str) -> Result<Option<AgentRecord>> {
        match &self.hub {
            HubBackend::Embedded(core) => core.get_agent(identifier),
            HubBackend::Remote {
                base_url,
                token,
                http,
            } => {
                let url = format!(
                    "{}/api/agents/{}",
                    base_url.trim_end_matches('/'),
                    url_encode(identifier)
                );
                let mut builder = http.get(&url);
                if let Some(tok) = token.as_deref() {
                    builder = builder.bearer_auth(tok);
                }
                let resp = builder.send().await?;
                if resp.status() == reqwest::StatusCode::NOT_FOUND {
                    return Ok(None);
                }
                Ok(Some(parse_response(resp).await?))
            }
        }
    }

    pub async fn inspect_peer(&self, identifier: &str) -> Result<PeerInspectResponse> {
        let peer = self
            .get_agent(identifier)
            .await?
            .ok_or_else(|| anyhow::anyhow!("peer '{}' not found", identifier))?;
        let all_jobs = self.runner.list_jobs(Some(&peer.id), false);
        let mut running_jobs = Vec::new();
        let mut recent_jobs = Vec::new();
        for j in all_jobs {
            if j.status == JobStatus::Running {
                running_jobs.push(j);
            } else {
                recent_jobs.push(j);
            }
        }
        recent_jobs.truncate(5);
        let pending_asks = self.list_pending_asks(&peer.id).await.unwrap_or_default();
        Ok(PeerInspectResponse {
            peer,
            running_jobs,
            recent_jobs,
            pending_asks,
        })
    }

    pub async fn ask_with_grace(
        &self,
        req: SendMessageRequest,
        wait_ms: u64,
    ) -> Result<(SendMessageResponse, Option<MessageRecord>)> {
        let capped = wait_ms.min(30_000);
        if capped == 0 {
            let res = self.send_message(req).await?;
            return Ok((res, None));
        }

        let from_agent = req.from_agent.clone();
        let mut rx = self.event_tx.subscribe();
        let res = self.send_message(req).await?;
        let Some(ref thread_id) = res.message.thread_id else {
            return Ok((res, None));
        };

        let deadline = tokio::time::sleep(Duration::from_millis(capped));
        tokio::pin!(deadline);
        loop {
            tokio::select! {
                _ = &mut deadline => return Ok((res, None)),
                evt = rx.recv() => {
                    match evt {
                        Ok(e) if e.kind == "msg.reply" => {
                            let et = e.payload.get("thread_id").and_then(|v| v.as_str());
                            let from_other = e.source_agent.as_deref() != Some(from_agent.as_str());
                            if et == Some(thread_id.as_str()) && from_other
                                && let Ok(reply_msg) = serde_json::from_value::<MessageRecord>(e.payload)
                            {
                                // Drain the duplicate alert for this reply since we're returning it inline.
                                let _ = self.wake.drain_alerts(&from_agent);
                                return Ok((res, Some(reply_msg)));
                            }
                        }
                        Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => return Ok((res, None)),
                    }
                }
            }
        }
    }

    pub async fn update_status(&self, mut req: StatusUpdateRequest) -> Result<AgentRecord> {
        if req.active_jobs.is_none() {
            req.active_jobs = Some(self.runner.active_job_summaries(&req.agent_id));
        }
        match &self.hub {
            HubBackend::Embedded(core) => core.update_status(req),
            HubBackend::Remote {
                base_url,
                token,
                http,
            } => remote_post(http, base_url, token.as_deref(), "/api/status", &req).await,
        }
    }

    pub async fn list_agents(
        &self,
        repo_id: Option<&str>,
        active_only: bool,
    ) -> Result<Vec<AgentRecord>> {
        match &self.hub {
            HubBackend::Embedded(core) => core.list_agents(repo_id, active_only),
            HubBackend::Remote {
                base_url,
                token,
                http,
            } => {
                let mut url = format!(
                    "{}/api/agents?active_only={}",
                    base_url.trim_end_matches('/'),
                    active_only
                );
                if let Some(r) = repo_id {
                    url.push_str(&format!("&repo_id={}", url_encode(r)));
                }
                remote_get_url(http, &url, token.as_deref()).await
            }
        }
    }

    pub async fn query_agents(&self, q: &PeersListQuery) -> Result<Vec<AgentRecord>> {
        match &self.hub {
            HubBackend::Embedded(core) => core.query_agents(q),
            HubBackend::Remote {
                base_url,
                token,
                http,
            } => remote_post(http, base_url, token.as_deref(), "/api/agents/query", q).await,
        }
    }

    pub async fn get_awareness(&self, agent_id: &str) -> Result<SituationalAwareness> {
        match &self.hub {
            HubBackend::Embedded(core) => core.get_awareness(agent_id),
            HubBackend::Remote {
                base_url,
                token,
                http,
            } => {
                let url = format!(
                    "{}/api/awareness/{}",
                    base_url.trim_end_matches('/'),
                    url_encode(agent_id)
                );
                remote_get_url(http, &url, token.as_deref()).await
            }
        }
    }

    pub async fn send_message(&self, req: SendMessageRequest) -> Result<SendMessageResponse> {
        let receipt_rx = self.receipt_tx.subscribe();
        let hub_res: HubSendMessageResult = match &self.hub {
            HubBackend::Embedded(core) => core.send_message(req)?,
            HubBackend::Remote {
                base_url,
                token,
                http,
            } => remote_post(http, base_url, token.as_deref(), "/api/messages", &req).await?,
        };
        Ok(self.finalize_send_response(hub_res, receipt_rx).await)
    }

    pub async fn reply_thread(
        &self,
        thread_id: &str,
        from_agent: &str,
        body: &str,
        priority: MessagePriority,
    ) -> Result<SendMessageResponse> {
        let receipt_rx = self.receipt_tx.subscribe();
        let hub_res: HubSendMessageResult = match &self.hub {
            HubBackend::Embedded(core) => {
                core.reply_thread(thread_id, from_agent, body, priority)?
            }
            HubBackend::Remote {
                base_url,
                token,
                http,
            } => {
                let path = format!("/api/threads/{}/reply", url_encode(thread_id));
                let payload = serde_json::json!({
                    "from_agent": from_agent,
                    "body": body,
                    "priority": priority,
                });
                remote_post(http, base_url, token.as_deref(), &path, &payload).await?
            }
        };
        Ok(self.finalize_send_response(hub_res, receipt_rx).await)
    }

    async fn finalize_send_response(
        &self,
        hub_res: HubSendMessageResult,
        mut receipt_rx: broadcast::Receiver<WakeReceiptRequest>,
    ) -> SendMessageResponse {
        let targets = hub_res.resolved_targets.clone();
        if targets.is_empty() {
            return SendMessageResponse {
                message: hub_res.message,
                resolved_targets: targets,
                wake_status: WakeStatus::QueuedOffline,
                wake_detail: Some("no active target matched".to_string()),
            };
        }

        // Look up target records across all repos (including offline) to determine host & status.
        let all_agents = self
            .query_agents(&PeersListQuery {
                include_idle: Some(true),
                include_offline: Some(true),
                limit: Some(500),
                ..Default::default()
            })
            .await
            .unwrap_or_default();
        let by_id: HashMap<&str, &AgentRecord> =
            all_agents.iter().map(|a| (a.id.as_str(), a)).collect();

        let mut any_online_local = false;
        let mut any_online_remote = false;
        let mut any_known_offline = false;
        let mut any_unknown = false;
        for tid in &targets {
            match by_id.get(tid.as_str()) {
                Some(a) if a.status == AgentStatus::Offline => {
                    any_known_offline = true;
                }
                Some(a) if a.host == self.host => {
                    any_online_local = true;
                }
                Some(_) => {
                    any_online_remote = true;
                }
                None => {
                    any_unknown = true;
                }
            }
        }

        if !any_online_local && !any_online_remote {
            let detail = if any_known_offline {
                Some("target agent is offline; stored durably for when it returns".to_string())
            } else if any_unknown {
                Some("target agent not registered yet; stored durably".to_string())
            } else {
                None
            };
            return SendMessageResponse {
                message: hub_res.message,
                resolved_targets: targets,
                wake_status: WakeStatus::QueuedOffline,
                wake_detail: detail,
            };
        }

        if !any_online_local && any_online_remote {
            return SendMessageResponse {
                message: hub_res.message,
                resolved_targets: targets,
                wake_status: WakeStatus::DispatchedRemote,
                wake_detail: Some("target is on a remote host; dispatched via hub".to_string()),
            };
        }

        let adapters = self.connected_wake_adapters.load(Ordering::Relaxed);
        let has_hook_wake = targets.iter().any(|t| self.wake.has_target_for(t));

        if adapters == 0 && !has_hook_wake {
            return SendMessageResponse {
                message: hub_res.message,
                resolved_targets: targets,
                wake_status: WakeStatus::NoWakeAdapter,
                wake_detail: Some(
                    "stored in hub, but no local wake adapter is connected on /ws/events"
                        .to_string(),
                ),
            };
        }

        if adapters > 0 && !hub_res.event_id.is_empty() {
            let deadline = tokio::time::sleep(Duration::from_millis(450));
            tokio::pin!(deadline);
            loop {
                tokio::select! {
                    _ = &mut deadline => {
                        return SendMessageResponse {
                            message: hub_res.message,
                            resolved_targets: targets,
                            wake_status: WakeStatus::Dispatched,
                            wake_detail: Some("dispatched to local wake adapter; receipt timed out".to_string()),
                        };
                    }
                    res = receipt_rx.recv() => {
                        match res {
                            Ok(r) if r.event_id == hub_res.event_id => {
                                return SendMessageResponse {
                                    message: hub_res.message,
                                    resolved_targets: targets,
                                    wake_status: r.status,
                                    wake_detail: r.detail,
                                };
                            }
                            Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => continue,
                            Err(broadcast::error::RecvError::Closed) => break,
                        }
                    }
                }
            }
        }

        SendMessageResponse {
            message: hub_res.message,
            resolved_targets: targets,
            wake_status: WakeStatus::Dispatched,
            wake_detail: Some("dispatched via configured wake target".to_string()),
        }
    }

    pub async fn ack_message_wake(&self, message_id: &str, agent_id: &str) -> Result<()> {
        match &self.hub {
            HubBackend::Embedded(core) => core.ack_message_wake(message_id, agent_id),
            HubBackend::Remote {
                base_url,
                token,
                http,
            } => {
                let path = format!("/api/messages/{}/ack-wake", url_encode(message_id));
                let _: serde_json::Value = remote_post(
                    http,
                    base_url,
                    token.as_deref(),
                    &path,
                    &serde_json::json!({ "agent_id": agent_id }),
                )
                .await?;
                Ok(())
            }
        }
    }

    pub async fn list_recent_unread_wakeups(&self, since_secs: i64) -> Result<Vec<UnreadWakeup>> {
        match &self.hub {
            HubBackend::Embedded(core) => core.list_recent_unread_wakeups(since_secs),
            HubBackend::Remote {
                base_url,
                token,
                http,
            } => {
                let url = format!(
                    "{}/api/unread-wakeups?since_secs={}",
                    base_url.trim_end_matches('/'),
                    since_secs
                );
                remote_get_url(http, &url, token.as_deref()).await
            }
        }
    }

    pub async fn list_pending_ask_watchers(
        &self,
        target_agent: &str,
    ) -> Result<Vec<AskWatcherRecord>> {
        match &self.hub {
            HubBackend::Embedded(core) => core.list_pending_ask_watchers(target_agent),
            HubBackend::Remote {
                base_url,
                token,
                http,
            } => {
                let url = format!(
                    "{}/api/ask-watchers/{}",
                    base_url.trim_end_matches('/'),
                    url_encode(target_agent)
                );
                remote_get_url(http, &url, token.as_deref()).await
            }
        }
    }

    pub async fn consume_ask_watcher(&self, thread_id: &str, target_agent: &str) -> Result<bool> {
        match &self.hub {
            HubBackend::Embedded(core) => core.consume_ask_watcher(thread_id, target_agent),
            HubBackend::Remote {
                base_url,
                token,
                http,
            } => {
                let path = format!("/api/ask-watchers/{}/consume", url_encode(thread_id));
                let val: serde_json::Value = remote_post(
                    http,
                    base_url,
                    token.as_deref(),
                    &path,
                    &serde_json::json!({ "target_agent": target_agent }),
                )
                .await?;
                Ok(val
                    .get("consumed")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false))
            }
        }
    }

    pub async fn list_messages(&self, q: &ListMessagesQuery) -> Result<Vec<MessageRecord>> {
        match &self.hub {
            HubBackend::Embedded(core) => core.list_messages(q),
            HubBackend::Remote {
                base_url,
                token,
                http,
            } => remote_post(http, base_url, token.as_deref(), "/api/messages/query", q).await,
        }
    }

    pub async fn list_pending_asks(&self, agent_id: &str) -> Result<Vec<PendingAsk>> {
        let since = self
            .asks_cleared_at
            .lock()
            .expect("asks_cleared_at lock")
            .get(agent_id)
            .copied();
        match &self.hub {
            HubBackend::Embedded(core) => core.list_pending_asks(agent_id, since),
            HubBackend::Remote {
                base_url,
                token,
                http,
            } => {
                let mut url = format!(
                    "{}/api/pending-asks/{}",
                    base_url.trim_end_matches('/'),
                    url_encode(agent_id)
                );
                if let Some(s) = since {
                    url.push_str(&format!("?since_ms={}", s.timestamp_millis()));
                }
                remote_get_url(http, &url, token.as_deref()).await
            }
        }
    }

    pub fn mark_turn_started(&self, agent_id: &str) {
        self.asks_cleared_at
            .lock()
            .expect("asks_cleared_at lock")
            .insert(agent_id.to_string(), chrono::Utc::now());
        let repo_id = self.resolve_repo_for_agent(agent_id).unwrap_or_default();
        let _ = self.event_tx.send(RelayEvent {
            id: format!("evt_{}", &uuid::Uuid::new_v4().simple().to_string()[..10]),
            kind: "wait.updated".to_string(),
            repo_id,
            source_agent: Some(agent_id.to_string()),
            target_agents: vec![agent_id.to_string()],
            urgent: false,
            summary: format!("Turn started for {}", agent_id),
            payload: serde_json::json!({ "agent_id": agent_id }),
            timestamp: chrono::Utc::now(),
        });
    }

    pub async fn compute_wait_states(&self) -> Result<HashMap<String, AgentWaitState>> {
        let mut agent_ids: std::collections::HashSet<String> = self
            .local_agents
            .lock()
            .expect("local_agents lock")
            .keys()
            .cloned()
            .collect();

        // Include agents with running local jobs even if they haven't called checkin yet.
        let running = self.runner.list_jobs(None, true);
        let mut jobs_by_agent: HashMap<String, Vec<WaitingJob>> = HashMap::new();
        for j in running {
            agent_ids.insert(j.agent_id.clone());
            jobs_by_agent
                .entry(j.agent_id.clone())
                .or_default()
                .push(WaitingJob {
                    job_id: j.job_id,
                    cmd: j.cmd,
                    started_at_ms: j.started_at.timestamp_millis(),
                });
        }

        // Also include active hub agents on this host so explicit `waiting` status is reflected.
        let hub_agents: HashMap<String, AgentRecord> = self
            .list_agents(None, true)
            .await
            .unwrap_or_default()
            .into_iter()
            .filter(|a| a.host == self.host)
            .map(|a| {
                agent_ids.insert(a.id.clone());
                (a.id.clone(), a)
            })
            .collect();

        let mut out = HashMap::new();
        for aid in agent_ids {
            let running_jobs = jobs_by_agent.remove(&aid).unwrap_or_default();
            let pending_asks = self.list_pending_asks(&aid).await.unwrap_or_default();
            let hub_rec = hub_agents.get(&aid);
            let explicit_waiting = hub_rec
                .map(|a| a.status == AgentStatus::Waiting)
                .unwrap_or(false);
            let note = if explicit_waiting {
                hub_rec.and_then(|a| a.summary.clone())
            } else {
                None
            };
            let waiting = !running_jobs.is_empty() || !pending_asks.is_empty() || explicit_waiting;
            if waiting {
                out.insert(
                    aid.clone(),
                    AgentWaitState {
                        agent_id: aid,
                        waiting,
                        running_jobs,
                        pending_asks,
                        explicit_waiting,
                        note,
                    },
                );
            }
        }
        Ok(out)
    }

    pub async fn create_task(&self, req: CreateTaskRequest) -> Result<TaskRecord> {
        match &self.hub {
            HubBackend::Embedded(core) => core.create_task(req),
            HubBackend::Remote {
                base_url,
                token,
                http,
            } => remote_post(http, base_url, token.as_deref(), "/api/tasks", &req).await,
        }
    }

    pub async fn update_task(&self, task_id: &str, req: UpdateTaskRequest) -> Result<TaskRecord> {
        match &self.hub {
            HubBackend::Embedded(core) => core.update_task(task_id, req),
            HubBackend::Remote {
                base_url,
                token,
                http,
            } => {
                let url = format!(
                    "{}/api/tasks/{}",
                    base_url.trim_end_matches('/'),
                    url_encode(task_id)
                );
                let mut builder = http.patch(&url).json(&req);
                if let Some(tok) = token.as_deref() {
                    builder = builder.bearer_auth(tok);
                }
                parse_response(builder.send().await?).await
            }
        }
    }

    pub async fn list_tasks(&self, q: &ListTasksQuery) -> Result<Vec<TaskRecord>> {
        match &self.hub {
            HubBackend::Embedded(core) => core.list_tasks(q),
            HubBackend::Remote {
                base_url,
                token,
                http,
            } => remote_post(http, base_url, token.as_deref(), "/api/tasks/query", q).await,
        }
    }

    pub async fn set_context(&self, req: SetContextRequest) -> Result<ContextEntry> {
        match &self.hub {
            HubBackend::Embedded(core) => core.set_context(req),
            HubBackend::Remote {
                base_url,
                token,
                http,
            } => remote_post(http, base_url, token.as_deref(), "/api/context", &req).await,
        }
    }

    pub async fn get_context(&self, repo_id: &str, key: &str) -> Result<Option<ContextEntry>> {
        match &self.hub {
            HubBackend::Embedded(core) => core.get_context(repo_id, key),
            HubBackend::Remote {
                base_url,
                token,
                http,
            } => {
                let url = format!(
                    "{}/api/context?repo_id={}&key={}",
                    base_url.trim_end_matches('/'),
                    url_encode(repo_id),
                    url_encode(key)
                );
                let mut builder = http.get(&url);
                if let Some(tok) = token.as_deref() {
                    builder = builder.bearer_auth(tok);
                }
                let resp = builder.send().await?;
                if resp.status() == reqwest::StatusCode::NOT_FOUND {
                    return Ok(None);
                }
                Ok(Some(parse_response(resp).await?))
            }
        }
    }

    pub async fn list_context(&self, repo_id: &str) -> Result<Vec<ContextSummary>> {
        match &self.hub {
            HubBackend::Embedded(core) => core.list_context(repo_id),
            HubBackend::Remote {
                base_url,
                token,
                http,
            } => {
                let url = format!(
                    "{}/api/context/list?repo_id={}",
                    base_url.trim_end_matches('/'),
                    url_encode(repo_id)
                );
                remote_get_url(http, &url, token.as_deref()).await
            }
        }
    }

    pub async fn exec_cmd(&self, req: ExecRequest) -> Result<ExecResult> {
        self.ensure_local_agent(&req.agent_id, None, Some(&req.cwd));
        let repo_id = self
            .local_agents
            .lock()
            .expect("local_agents lock")
            .get(&req.agent_id)
            .cloned()
            .filter(|r| !r.is_empty())
            .unwrap_or_else(|| format!("dir:{}", req.cwd));
        let agent_id = req.agent_id.clone();
        let res = self.runner.exec(req, repo_id).await?;

        // Best-effort sync active_jobs summary to Hub so peers see running builds/tests.
        let active_jobs = self.runner.active_job_summaries(&agent_id);
        let _ = self
            .update_status(StatusUpdateRequest {
                agent_id,
                status: None,
                only_if_working: false,
                turn_state: None,
                last_turn_at: None,
                pending_permission: None,
                last_activity: None,
                summary: None,
                claimed_paths: None,
                active_jobs: Some(active_jobs),
            })
            .await;

        Ok(res)
    }

    pub async fn wait_events(
        &self,
        agent_id: &str,
        timeout_ms: u64,
        kinds: Option<Vec<String>>,
        job_ids: Option<Vec<String>>,
        thread_id: Option<String>,
    ) -> Vec<RelayEvent> {
        let repo_id = self
            .local_agents
            .lock()
            .expect("local_agents lock")
            .get(agent_id)
            .cloned()
            .unwrap_or_default();

        // Fast-path: if waiting on specific job_ids that have already finished, return immediately.
        if let Some(ref jids) = job_ids {
            for jid in jids {
                if let Ok(snap) = self.runner.get_job(jid, 4096)
                    && snap.status != crate::model::JobStatus::Running
                {
                    return vec![RelayEvent {
                        id: format!("evt_{}", &uuid::Uuid::new_v4().simple().to_string()[..10]),
                        kind: "job.exited".to_string(),
                        repo_id,
                        source_agent: Some(agent_id.to_string()),
                        target_agents: vec![agent_id.to_string()],
                        urgent: snap.exit_code.unwrap_or(0) != 0,
                        summary: format!(
                            "Job {} exited (code {}): {}",
                            snap.job_id,
                            snap.exit_code
                                .map(|c| c.to_string())
                                .unwrap_or_else(|| "signal".to_string()),
                            snap.cmd
                        ),
                        payload: serde_json::json!({
                            "job_id": snap.job_id,
                            "status": snap.status,
                            "exit_code": snap.exit_code,
                            "tail": snap.tail,
                        }),
                        timestamp: snap.finished_at.unwrap_or_else(chrono::Utc::now),
                    }];
                }
            }
        }

        let mut rx = self.event_tx.subscribe();
        let deadline = tokio::time::sleep(Duration::from_millis(timeout_ms.min(120_000)));
        tokio::pin!(deadline);

        loop {
            tokio::select! {
                _ = &mut deadline => return vec![],
                evt = rx.recv() => {
                    match evt {
                        Ok(e) => {
                            if !e.matches_agent(agent_id, &repo_id) {
                                continue;
                            }
                            if let Some(ref ks) = kinds
                                && !ks.is_empty() && !ks.iter().any(|k| k == &e.kind || e.kind.starts_with(k)) {
                                    continue;
                                }
                            if let Some(ref jids) = job_ids
                                && e.kind.starts_with("job.") {
                                    let ej = e.payload.get("job_id").and_then(|v| v.as_str()).unwrap_or("");
                                    if !jids.is_empty() && !jids.iter().any(|id| id == ej) {
                                        continue;
                                    }
                                }
                            if let Some(ref tid) = thread_id
                                && e.kind.starts_with("msg.") {
                                    let et = e.payload.get("thread_id").and_then(|v| v.as_str());
                                    if et != Some(tid.as_str()) {
                                        continue;
                                    }
                                }
                            return vec![e];
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => return vec![],
                    }
                }
            }
        }
    }

    pub fn resolve_repo_for_agent(&self, agent_id: &str) -> Option<String> {
        self.local_agents
            .lock()
            .expect("local_agents lock")
            .get(agent_id)
            .cloned()
    }

    pub fn resolve_cwd_for_agent(&self, agent_id: &str) -> Option<String> {
        self.agent_cwds
            .lock()
            .expect("agent_cwds lock")
            .get(agent_id)
            .cloned()
    }
}

pub fn build_node_router(state: Arc<NodeState>) -> Router {
    Router::new()
        .route("/health", get(node_health))
        .route(
            "/mcp",
            post(mcp::handle_mcp_post).delete(mcp::handle_mcp_delete),
        )
        .route("/ws/events", get(node_ws_events))
        // Local convenience endpoints for CLI & adapters
        .route("/api/checkin", post(node_checkin))
        .route("/api/status", post(node_status))
        .route("/api/alerts/{agent_id}", get(node_drain_alerts))
        .route("/api/wait-states", get(node_wait_states))
        .route("/api/agents/{agent_id}/turn-start", post(node_turn_start))
        .route("/api/agents", get(node_list_agents))
        .route("/api/agents/query", post(node_query_agents))
        .route("/api/peers/{identifier}/inspect", get(node_inspect_peer))
        .route("/api/messages", post(node_send_message))
        .route("/api/messages/query", post(node_list_messages))
        .route("/api/messages/{message_id}/ack-wake", post(node_ack_wake))
        .route("/api/unread-wakeups", get(node_unread_wakeups))
        .route("/api/wake-receipt", post(node_wake_receipt))
        .route("/api/ask-watchers/{agent_id}", get(node_list_ask_watchers))
        .route(
            "/api/ask-watchers/{thread_id}/consume",
            post(node_consume_ask_watcher),
        )
        .route("/api/threads/{thread_id}/reply", post(node_reply_thread))
        .route("/api/tasks", post(node_create_task))
        .route("/api/tasks/{task_id}", patch(node_update_task))
        .route("/api/tasks/query", post(node_list_tasks))
        .route("/api/context", post(node_set_context).get(node_get_context))
        .route("/api/context/list", get(node_list_context))
        .route("/api/jobs", get(node_list_jobs))
        .route("/api/jobs/{job_id}", get(node_get_job))
        .route("/api/jobs/{job_id}/kill", post(node_kill_job))
        .route(
            "/api/wake/{agent_id}",
            post(node_set_wake).delete(node_clear_wake),
        )
        .layer(CorsLayer::permissive())
        .with_state(state)
}

pub async fn serve_node(state: Arc<NodeState>, bind: SocketAddr) -> Result<()> {
    let app = build_node_router(state);
    let listener = tokio::net::TcpListener::bind(bind).await?;
    info!(
        "relay node listening on http://{} (MCP at /mcp)",
        listener.local_addr()?
    );
    axum::serve(listener, app).await?;
    Ok(())
}

fn spawn_remote_ws_bridge(
    base_url: String,
    token: Option<String>,
    event_tx: broadcast::Sender<RelayEvent>,
) {
    tokio::spawn(async move {
        let mut backoff = Duration::from_secs(1);
        loop {
            let ws_url = base_url
                .trim_end_matches('/')
                .replacen("https://", "wss://", 1)
                .replacen("http://", "ws://", 1)
                + "/ws/events";

            let req_res = ws_url.clone().into_client_request().map(|mut req| {
                if let Some(ref tok) = token
                    && let Ok(val) = HeaderValue::from_str(&format!("Bearer {}", tok))
                {
                    req.headers_mut().insert("Authorization", val);
                }
                req
            });

            match req_res {
                Ok(req) => match tokio_tungstenite::connect_async(req).await {
                    Ok((ws_stream, _)) => {
                        info!("connected to hub event stream at {}", ws_url);
                        backoff = Duration::from_secs(1);
                        let (_, mut read) = ws_stream.split();
                        while let Some(msg) = read.next().await {
                            match msg {
                                Ok(tokio_tungstenite::tungstenite::Message::Text(txt)) => {
                                    if let Ok(evt) = serde_json::from_str::<RelayEvent>(&txt) {
                                        let _ = event_tx.send(evt);
                                    }
                                }
                                Ok(_) => {}
                                Err(e) => {
                                    warn!("hub ws error: {}", e);
                                    break;
                                }
                            }
                        }
                    }
                    Err(e) => {
                        warn!("failed to connect to hub ws {}: {}", ws_url, e);
                    }
                },
                Err(e) => {
                    warn!("invalid hub ws url {}: {}", ws_url, e);
                }
            }

            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(15));
        }
    });
}

// --- Node HTTP Handlers ---

async fn node_health(State(st): State<Arc<NodeState>>) -> impl IntoResponse {
    let mode = match st.hub {
        HubBackend::Embedded(_) => "standalone",
        HubBackend::Remote { .. } => "remote_hub",
    };
    Json(serde_json::json!({
        "status": "ok",
        "role": "node",
        "host": st.host,
        "mode": mode,
        "wake_adapters": st.connected_wake_adapters.load(Ordering::Relaxed),
    }))
}

#[derive(Deserialize)]
struct WsFilterQuery {
    agent_id: Option<String>,
    repo_id: Option<String>,
    adapter: Option<String>,
}

struct WakeAdapterGuard(Arc<AtomicUsize>);

impl Drop for WakeAdapterGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

async fn node_ws_events(
    State(st): State<Arc<NodeState>>,
    Query(q): Query<WsFilterQuery>,
    ws: WebSocketUpgrade,
) -> Response {
    ws.on_upgrade(move |socket| handle_node_ws(socket, st, q))
}

async fn handle_node_ws(mut socket: WebSocket, st: Arc<NodeState>, q: WsFilterQuery) {
    let _adapter_guard = q
        .adapter
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .map(|name| {
            st.connected_wake_adapters.fetch_add(1, Ordering::Relaxed);
            info!("wake adapter '{}' connected on /ws/events", name);
            WakeAdapterGuard(st.connected_wake_adapters.clone())
        });

    let mut rx = st.event_tx.subscribe();
    loop {
        tokio::select! {
            evt = rx.recv() => {
                match evt {
                    Ok(evt) => {
                        if let Some(ref aid) = q.agent_id {
                            let repo_id = q
                                .repo_id
                                .clone()
                                .or_else(|| st.resolve_repo_for_agent(aid))
                                .unwrap_or_default();
                            if !evt.matches_agent(aid, &repo_id) {
                                continue;
                            }
                        } else if let Some(ref rid) = q.repo_id
                            && &evt.repo_id != rid
                        {
                            continue;
                        }
                        if let Ok(txt) = serde_json::to_string(&evt)
                            && socket.send(WsMessage::Text(txt.into())).await.is_err()
                        {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(WsMessage::Close(_))) | None | Some(Err(_)) => break,
                    Some(Ok(WsMessage::Ping(p))) => {
                        if socket.send(WsMessage::Pong(p)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(_)) => {}
                }
            }
        }
    }
}

fn err_resp(err: anyhow::Error) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({ "error": format!("{:#}", err) })),
    )
        .into_response()
}

async fn node_checkin(
    State(st): State<Arc<NodeState>>,
    Json(req): Json<NodeCheckinInput>,
) -> Response {
    match st.checkin(req).await {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn node_inspect_peer(
    State(st): State<Arc<NodeState>>,
    Path(identifier): Path<String>,
) -> Response {
    match st.inspect_peer(&identifier).await {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn node_status(
    State(st): State<Arc<NodeState>>,
    Json(req): Json<StatusUpdateRequest>,
) -> Response {
    match st.update_status(req).await {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn node_drain_alerts(
    State(st): State<Arc<NodeState>>,
    Path(agent_id): Path<String>,
) -> impl IntoResponse {
    let alerts = st.wake.drain_alerts(&agent_id);
    Json(serde_json::json!({ "alerts": alerts }))
}

async fn node_wait_states(State(st): State<Arc<NodeState>>) -> Response {
    match st.compute_wait_states().await {
        Ok(states) => Json(serde_json::json!({ "states": states })).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn node_turn_start(
    State(st): State<Arc<NodeState>>,
    Path(agent_id): Path<String>,
) -> impl IntoResponse {
    st.mark_turn_started(&agent_id);
    Json(serde_json::json!({ "ok": true }))
}

#[derive(Deserialize)]
struct AgentsQuery {
    repo_id: Option<String>,
    active_only: Option<bool>,
}

async fn node_list_agents(
    State(st): State<Arc<NodeState>>,
    Query(q): Query<AgentsQuery>,
) -> Response {
    match st
        .list_agents(q.repo_id.as_deref(), q.active_only.unwrap_or(true))
        .await
    {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn node_query_agents(
    State(st): State<Arc<NodeState>>,
    Json(q): Json<PeersListQuery>,
) -> Response {
    match st.query_agents(&q).await {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn node_send_message(
    State(st): State<Arc<NodeState>>,
    Json(req): Json<SendMessageRequest>,
) -> Response {
    match st.send_message(req).await {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

#[derive(Deserialize)]
struct NodeReplyBody {
    from_agent: String,
    body: String,
    #[serde(default)]
    priority: MessagePriority,
}

async fn node_reply_thread(
    State(st): State<Arc<NodeState>>,
    Path(thread_id): Path<String>,
    Json(req): Json<NodeReplyBody>,
) -> Response {
    match st
        .reply_thread(&thread_id, &req.from_agent, &req.body, req.priority)
        .await
    {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn node_wake_receipt(
    State(st): State<Arc<NodeState>>,
    Json(req): Json<WakeReceiptRequest>,
) -> impl IntoResponse {
    let _ = st.receipt_tx.send(req);
    Json(serde_json::json!({ "ok": true }))
}

#[derive(Deserialize)]
struct AckWakeBody {
    agent_id: String,
}

async fn node_ack_wake(
    State(st): State<Arc<NodeState>>,
    Path(message_id): Path<String>,
    Json(req): Json<AckWakeBody>,
) -> Response {
    match st.ack_message_wake(&message_id, &req.agent_id).await {
        Ok(()) => Json(serde_json::json!({ "ok": true })).into_response(),
        Err(e) => err_resp(e),
    }
}

#[derive(Deserialize)]
struct UnreadWakeupsQuery {
    since_secs: Option<i64>,
}

async fn node_unread_wakeups(
    State(st): State<Arc<NodeState>>,
    Query(q): Query<UnreadWakeupsQuery>,
) -> Response {
    match st
        .list_recent_unread_wakeups(q.since_secs.unwrap_or(600))
        .await
    {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn node_list_ask_watchers(
    State(st): State<Arc<NodeState>>,
    Path(agent_id): Path<String>,
) -> Response {
    match st.list_pending_ask_watchers(&agent_id).await {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

#[derive(Deserialize)]
struct ConsumeWatcherBody {
    target_agent: String,
}

async fn node_consume_ask_watcher(
    State(st): State<Arc<NodeState>>,
    Path(thread_id): Path<String>,
    Json(req): Json<ConsumeWatcherBody>,
) -> Response {
    match st.consume_ask_watcher(&thread_id, &req.target_agent).await {
        Ok(consumed) => Json(serde_json::json!({ "consumed": consumed })).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn node_list_messages(
    State(st): State<Arc<NodeState>>,
    Json(q): Json<ListMessagesQuery>,
) -> Response {
    match st.list_messages(&q).await {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn node_create_task(
    State(st): State<Arc<NodeState>>,
    Json(req): Json<CreateTaskRequest>,
) -> Response {
    match st.create_task(req).await {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn node_update_task(
    State(st): State<Arc<NodeState>>,
    Path(task_id): Path<String>,
    Json(req): Json<UpdateTaskRequest>,
) -> Response {
    match st.update_task(&task_id, req).await {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn node_list_tasks(
    State(st): State<Arc<NodeState>>,
    Json(q): Json<ListTasksQuery>,
) -> Response {
    match st.list_tasks(&q).await {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn node_set_context(
    State(st): State<Arc<NodeState>>,
    Json(req): Json<SetContextRequest>,
) -> Response {
    match st.set_context(req).await {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

#[derive(Deserialize)]
struct CtxGetQuery {
    repo_id: String,
    key: String,
}

async fn node_get_context(
    State(st): State<Arc<NodeState>>,
    Query(q): Query<CtxGetQuery>,
) -> Response {
    match st.get_context(&q.repo_id, &q.key).await {
        Ok(Some(res)) => Json(res).into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "context key not found" })),
        )
            .into_response(),
        Err(e) => err_resp(e),
    }
}

#[derive(Deserialize)]
struct CtxListQuery {
    repo_id: String,
}

async fn node_list_context(
    State(st): State<Arc<NodeState>>,
    Query(q): Query<CtxListQuery>,
) -> Response {
    match st.list_context(&q.repo_id).await {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

#[derive(Deserialize)]
struct JobsQuery {
    agent_id: Option<String>,
    running_only: Option<bool>,
}

async fn node_list_jobs(
    State(st): State<Arc<NodeState>>,
    Query(q): Query<JobsQuery>,
) -> Json<Vec<JobSnapshot>> {
    Json(
        st.runner
            .list_jobs(q.agent_id.as_deref(), q.running_only.unwrap_or(false)),
    )
}

async fn node_get_job(State(st): State<Arc<NodeState>>, Path(job_id): Path<String>) -> Response {
    match st.runner.get_job(&job_id, 32_768) {
        Ok(snap) => Json(snap).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn node_kill_job(State(st): State<Arc<NodeState>>, Path(job_id): Path<String>) -> Response {
    match st.runner.kill_job(&job_id) {
        Ok(snap) => Json(snap).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn node_set_wake(
    State(st): State<Arc<NodeState>>,
    Path(agent_id): Path<String>,
    Json(target): Json<WakeTarget>,
) -> impl IntoResponse {
    st.wake.set_target(&agent_id, target);
    Json(serde_json::json!({ "ok": true }))
}

async fn node_clear_wake(
    State(st): State<Arc<NodeState>>,
    Path(agent_id): Path<String>,
) -> impl IntoResponse {
    st.wake.set_target(&agent_id, WakeTarget::None);
    Json(serde_json::json!({ "ok": true }))
}

// --- Remote Hub HTTP Helpers ---

async fn remote_post<Req: serde::Serialize, Res: serde::de::DeserializeOwned>(
    http: &reqwest::Client,
    base_url: &str,
    token: Option<&str>,
    path: &str,
    body: &Req,
) -> Result<Res> {
    let url = format!("{}{}", base_url.trim_end_matches('/'), path);
    let mut builder = http.post(&url).json(body);
    if let Some(tok) = token {
        builder = builder.bearer_auth(tok);
    }
    let resp = builder
        .send()
        .await
        .with_context(|| format!("POST {} failed", url))?;
    parse_response(resp).await
}

async fn remote_get_url<Res: serde::de::DeserializeOwned>(
    http: &reqwest::Client,
    url: &str,
    token: Option<&str>,
) -> Result<Res> {
    let mut builder = http.get(url);
    if let Some(tok) = token {
        builder = builder.bearer_auth(tok);
    }
    let resp = builder
        .send()
        .await
        .with_context(|| format!("GET {} failed", url))?;
    parse_response(resp).await
}

async fn parse_response<Res: serde::de::DeserializeOwned>(resp: reqwest::Response) -> Result<Res> {
    let status = resp.status();
    let text = resp.text().await?;
    if !status.is_success() {
        bail!("hub returned {}: {}", status, text);
    }
    serde_json::from_str(&text).with_context(|| format!("invalid JSON from hub: {}", text))
}

fn url_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            _ => {
                out.push_str(&format!("%{:02X}", b));
            }
        }
    }
    out
}

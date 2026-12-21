pub use crate::client::HubBackend;
use crate::mcp;
use crate::model::{
    AdapterWsFrame, AgentRecord, AgentStatus, AgentWaitState, AskWatcherRecord, ContextEntry,
    ContextSummary, CreateTaskRequest, DeliveryClass, ExecRequest, HarnessRuntimeUpdate,
    HubSendMessageResult, JobSnapshot, JobStatus, ListMessagesQuery, ListTasksQuery,
    MessagePriority, MessageRecord, PeerInspectResponse, PeerSetRequest, PeerSetResponse,
    PeersListQuery, PendingAsk, RelayEvent, SendMessageRequest, SendMessageResponse,
    SetContextRequest, SituationalAwareness, TaskRecord, UnreadWakeup, UpdateTaskRequest,
    WaitingJob, WakeReceiptRequest, WakeStatus, WakeTarget,
};
use crate::repo;
use crate::runner::{ExecResult, JobRunner};
use crate::wake::WakeManager;
use anyhow::Result;
use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, Request, State};
use axum::http::{HeaderMap, HeaderValue as AxumHeaderValue, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue as WsHeaderValue;
use tracing::{info, warn};

#[derive(Debug, Default, Serialize, Deserialize)]
struct PersistedNodeState {
    #[serde(default)]
    sessions: HashMap<String, String>,
    #[serde(default)]
    claimed_sessions: HashSet<String>,
    #[serde(default)]
    local_agents: HashMap<String, String>,
    #[serde(default)]
    agent_cwds: HashMap<String, String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct NodePeerSetInput {
    pub agent_id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub aliases: Option<Vec<String>>,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub status: Option<AgentStatus>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub claimed_paths: Option<Vec<String>>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct NodeRuntimeInput {
    pub agent_id: String,
    #[serde(default)]
    pub default_name: Option<String>,
    #[serde(default)]
    pub workspace_aliases: Option<Vec<String>>,
    #[serde(default)]
    pub default_cwd: Option<String>,
    #[serde(default)]
    pub turn_state: Option<String>,
    #[serde(default)]
    pub last_turn_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub pending_permission: Option<bool>,
    #[serde(default)]
    pub last_activity: Option<String>,
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub mode_id: Option<String>,
    #[serde(default)]
    pub thinking_option_id: Option<String>,
    #[serde(default)]
    pub turn_started: bool,
}

#[derive(Clone)]
pub struct NodeState {
    pub host: String,
    pub hub: HubBackend,
    pub runner: JobRunner,
    pub wake: WakeManager,
    pub event_tx: broadcast::Sender<RelayEvent>,
    /// Live wake-delivery receipts posted by connected wake adapters (over WS or HTTP).
    pub receipt_tx: broadcast::Sender<WakeReceiptRequest>,
    /// Number of currently connected wake adapters on `/ws/events?adapter=...`.
    pub connected_wake_adapters: Arc<AtomicUsize>,
    /// MCP session_id -> agent_id
    sessions: Arc<Mutex<HashMap<String, String>>>,
    /// Sessions whose identity is final, because the harness set it or the agent
    /// claimed it. The others still act as a generated placeholder.
    claimed_sessions: Arc<Mutex<HashSet<String>>>,
    /// Local agent_id -> repo_id (for event routing & wakeups)
    pub local_agents: Arc<Mutex<HashMap<String, String>>>,
    /// Local agent_id -> last known cwd
    pub agent_cwds: Arc<Mutex<HashMap<String, String>>>,
    /// Per-agent turn-start cutoff: unanswered asks older than this clear from the waiting badge.
    pub asks_cleared_at: Arc<Mutex<HashMap<String, DateTime<Utc>>>>,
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

        wake.spawn_dispatcher(event_tx.subscribe(), local_agents.clone());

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
            claimed_sessions: Arc::new(Mutex::new(loaded.claimed_sessions)),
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

    /// Bind a session to an identity that later `agent_id` arguments cannot change.
    pub fn claim_session(&self, session_id: &str, agent_id: &str) {
        self.claimed_sessions
            .lock()
            .expect("claimed_sessions lock")
            .insert(session_id.to_string());
        self.bind_session(session_id, agent_id);
    }

    /// The agent a session acts as, and whether that identity is final.
    pub fn session_binding(&self, session_id: &str) -> Option<(String, bool)> {
        let agent_id = self
            .sessions
            .lock()
            .expect("sessions lock")
            .get(session_id)
            .cloned()?;
        let claimed = self
            .claimed_sessions
            .lock()
            .expect("claimed_sessions lock")
            .contains(session_id);
        Some((agent_id, claimed))
    }

    pub fn unbind_session(&self, session_id: &str) -> Option<String> {
        self.claimed_sessions
            .lock()
            .expect("claimed_sessions lock")
            .remove(session_id);
        self.sessions
            .lock()
            .expect("sessions lock")
            .remove(session_id)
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
            claimed_sessions: self
                .claimed_sessions
                .lock()
                .expect("claimed_sessions lock")
                .clone(),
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

    pub async fn peer_set(&self, input: NodePeerSetInput) -> Result<PeerSetResponse> {
        let workspace = match input.cwd {
            Some(ref cwd) => Some(repo::inspect_workspace(cwd, &self.host).await),
            None => None,
        };
        let active_jobs = self.runner.active_job_summaries(&input.agent_id);
        let agent_id = input.agent_id.clone();
        let req = PeerSetRequest {
            id: input.agent_id,
            name: input.name,
            aliases: input.aliases,
            role: input.role,
            workspace,
            status: input.status,
            summary: input.summary,
            claimed_paths: input.claimed_paths,
            active_jobs: Some(active_jobs),
        };
        let resp = self.hub.peer_set(req).await?;
        self.ensure_local_agent(&agent_id, Some(&resp.agent.repo_id), Some(&resp.agent.cwd));
        Ok(resp)
    }

    pub async fn update_harness_runtime(&self, input: NodeRuntimeInput) -> Result<AgentRecord> {
        if input.turn_started {
            self.mark_turn_started(&input.agent_id);
        }
        let default_workspace = match input.default_cwd {
            Some(ref cwd) => Some(repo::inspect_workspace(cwd, &self.host).await),
            None => None,
        };
        let agent_id = input.agent_id.clone();
        let rec = self
            .hub
            .update_harness_runtime(HarnessRuntimeUpdate {
                agent_id: input.agent_id,
                default_name: input.default_name,
                workspace_aliases: input.workspace_aliases,
                default_workspace,
                turn_state: input.turn_state,
                last_turn_at: input.last_turn_at,
                pending_permission: input.pending_permission,
                last_activity: input.last_activity,
                provider: input.provider,
                model: input.model,
                mode_id: input.mode_id,
                thinking_option_id: input.thinking_option_id,
                turn_started: input.turn_started,
            })
            .await?;
        self.ensure_local_agent(&agent_id, Some(&rec.repo_id), Some(&rec.cwd));
        Ok(rec)
    }

    pub async fn list_agents(
        &self,
        repo_id: Option<&str>,
        active_only: bool,
    ) -> Result<Vec<AgentRecord>> {
        self.hub.list_agents(repo_id, active_only).await
    }

    pub async fn query_agents(&self, q: &PeersListQuery) -> Result<Vec<AgentRecord>> {
        self.hub.query_agents(q).await
    }

    pub async fn get_agent(&self, identifier: &str) -> Result<Option<AgentRecord>> {
        self.hub.get_agent(identifier).await
    }

    pub async fn get_awareness(&self, agent_id: &str) -> Result<SituationalAwareness> {
        self.hub.get_awareness(agent_id).await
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

    pub async fn send_message(&self, req: SendMessageRequest) -> Result<SendMessageResponse> {
        let receipt_rx = self.receipt_tx.subscribe();
        let hub_res = self.hub.send_message(req).await?;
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
        let hub_res = self
            .hub
            .reply_thread(thread_id, from_agent, body, priority)
            .await?;
        Ok(self.finalize_send_response(hub_res, receipt_rx).await)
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

        let all_agents = self
            .query_agents(&PeersListQuery {
                include_ready: Some(true),
                include_finished: Some(true),
                limit: Some(500),
                ..Default::default()
            })
            .await
            .unwrap_or_default();
        let by_id: HashMap<&str, &AgentRecord> =
            all_agents.iter().map(|a| (a.id.as_str(), a)).collect();

        let mut any_online_local = false;
        let mut any_online_remote = false;
        let mut any_known_finished = false;
        let mut any_unknown = false;
        for tid in &targets {
            match by_id.get(tid.as_str()) {
                Some(a) if a.status == AgentStatus::Finished => any_known_finished = true,
                Some(a) if a.host == self.host => any_online_local = true,
                Some(_) => any_online_remote = true,
                None => any_unknown = true,
            }
        }

        if !any_online_local && !any_online_remote {
            let detail = if any_known_finished {
                Some("target agent is finished; stored durably for when it returns".to_string())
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
        let has_hook_wake = self.wake.has_target();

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

    pub async fn list_messages(&self, q: &ListMessagesQuery) -> Result<Vec<MessageRecord>> {
        self.hub.list_messages(q).await
    }

    pub async fn ack_message_wake(&self, message_id: &str, agent_id: &str) -> Result<()> {
        self.hub.ack_message_wake(message_id, agent_id).await
    }

    pub async fn list_recent_unread_wakeups(&self, since_secs: i64) -> Result<Vec<UnreadWakeup>> {
        self.hub.list_recent_unread_wakeups(since_secs).await
    }

    pub async fn list_pending_asks(&self, agent_id: &str) -> Result<Vec<PendingAsk>> {
        let since = self
            .asks_cleared_at
            .lock()
            .expect("asks_cleared_at lock")
            .get(agent_id)
            .copied();
        self.hub.list_pending_asks(agent_id, since).await
    }

    pub async fn list_pending_ask_watchers(
        &self,
        target_agent: &str,
    ) -> Result<Vec<AskWatcherRecord>> {
        self.hub.list_pending_ask_watchers(target_agent).await
    }

    pub async fn consume_ask_watcher(&self, thread_id: &str, target_agent: &str) -> Result<bool> {
        self.hub.consume_ask_watcher(thread_id, target_agent).await
    }

    pub fn mark_turn_started(&self, agent_id: &str) {
        self.asks_cleared_at
            .lock()
            .expect("asks_cleared_at lock")
            .insert(agent_id.to_string(), Utc::now());
        let repo_id = self.resolve_repo_for_agent(agent_id).unwrap_or_default();
        let _ = self.event_tx.send(RelayEvent {
            id: format!("evt_{}", &uuid::Uuid::new_v4().simple().to_string()[..10]),
            kind: "wait.updated".to_string(),
            delivery: DeliveryClass::Observe,
            repo_id,
            source_agent: Some(agent_id.to_string()),
            target_agents: vec![agent_id.to_string()],
            urgent: false,
            summary: format!("Turn started for {}", agent_id),
            payload: serde_json::json!({ "agent_id": agent_id }),
            timestamp: Utc::now(),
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
                .map(|a| a.status == AgentStatus::Blocked)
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
        self.hub.create_task(req).await
    }

    pub async fn update_task(&self, task_id: &str, req: UpdateTaskRequest) -> Result<TaskRecord> {
        self.hub.update_task(task_id, req).await
    }

    pub async fn list_tasks(&self, q: &ListTasksQuery) -> Result<Vec<TaskRecord>> {
        self.hub.list_tasks(q).await
    }

    pub async fn set_context(&self, req: SetContextRequest) -> Result<ContextEntry> {
        self.hub.set_context(req).await
    }

    pub async fn get_context(&self, repo_id: &str, key: &str) -> Result<Option<ContextEntry>> {
        self.hub.get_context(repo_id, key).await
    }

    pub async fn list_context(&self, repo_id: &str) -> Result<Vec<ContextSummary>> {
        self.hub.list_context(repo_id).await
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

        let active_jobs = self.runner.active_job_summaries(&agent_id);
        let _ = self
            .hub
            .peer_set(PeerSetRequest {
                id: agent_id,
                active_jobs: Some(active_jobs),
                ..Default::default()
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

        if let Some(ref jids) = job_ids {
            for jid in jids {
                if let Ok(snap) = self.runner.get_job(jid, 4096)
                    && snap.status != JobStatus::Running
                {
                    return vec![RelayEvent {
                        id: format!("evt_{}", &uuid::Uuid::new_v4().simple().to_string()[..10]),
                        kind: "job.exited".to_string(),
                        delivery: DeliveryClass::Wake,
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
                        timestamp: snap.finished_at.unwrap_or_else(Utc::now),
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

    async fn handle_adapter_frame(&self, frame: AdapterWsFrame) {
        match frame {
            AdapterWsFrame::WakeReceipt(r) => {
                let _ = self.receipt_tx.send(r);
            }
            AdapterWsFrame::AckWake {
                message_id,
                agent_id,
            } => {
                let _ = self.ack_message_wake(&message_id, &agent_id).await;
            }
            AdapterWsFrame::RuntimeUpdate {
                agent_id,
                default_name,
                workspace_aliases,
                default_cwd,
                turn_state,
                last_turn_at,
                pending_permission,
                last_activity,
                provider,
                model,
                mode_id,
                thinking_option_id,
                turn_started,
            } => {
                let _ = self
                    .update_harness_runtime(NodeRuntimeInput {
                        agent_id,
                        default_name,
                        workspace_aliases,
                        default_cwd,
                        turn_state,
                        last_turn_at,
                        pending_permission,
                        last_activity,
                        provider,
                        model,
                        mode_id,
                        thinking_option_id,
                        turn_started,
                    })
                    .await;
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct NodeSecurityPolicy {
    /// When false (default for loopback binds), reject non-loopback `Host` headers to prevent DNS rebinding.
    pub allow_non_loopback_host: bool,
}

impl NodeSecurityPolicy {
    pub fn loopback_only() -> Self {
        Self {
            allow_non_loopback_host: false,
        }
    }

    pub fn for_bind(bind: SocketAddr) -> Self {
        Self {
            allow_non_loopback_host: !bind.ip().is_loopback(),
        }
    }
}

pub fn build_node_router(state: Arc<NodeState>) -> Router {
    build_node_router_with_policy(state, NodeSecurityPolicy::loopback_only())
}

pub fn build_node_router_with_policy(state: Arc<NodeState>, policy: NodeSecurityPolicy) -> Router {
    Router::new()
        .route("/health", get(node_health))
        .route(
            "/mcp",
            post(mcp::handle_mcp_post).delete(mcp::handle_mcp_delete),
        )
        .route("/ws/events", get(node_ws_events))
        // Agent & CLI surface
        .route("/api/peer", post(node_peer_set))
        .route("/api/agents", get(node_list_agents))
        .route("/api/agents/query", post(node_query_agents))
        .route("/api/peers/{identifier}/inspect", get(node_inspect_peer))
        .route("/api/messages", post(node_send_message))
        .route("/api/messages/query", post(node_list_messages))
        .route("/api/threads/{thread_id}/reply", post(node_reply_thread))
        .route("/api/tasks", post(node_create_task))
        .route("/api/tasks/{task_id}", patch(node_update_task))
        .route("/api/tasks/query", post(node_list_tasks))
        .route("/api/context", post(node_set_context).get(node_get_context))
        .route("/api/context/list", get(node_list_context))
        .route("/api/jobs", get(node_list_jobs))
        .route("/api/jobs/{job_id}", get(node_get_job))
        .route("/api/jobs/{job_id}/kill", post(node_kill_job))
        // Unified Adapter control plane (also supported bidirectionally over /ws/events)
        .route("/api/adapter/runtime", post(node_adapter_runtime))
        .route("/api/adapter/wake-receipt", post(node_wake_receipt))
        .route("/api/adapter/ack-wake", post(node_ack_wake))
        .route("/api/adapter/unread-wakeups", get(node_unread_wakeups))
        .route(
            "/api/adapter/ask-watchers/{agent_id}",
            get(node_list_ask_watchers),
        )
        .route(
            "/api/adapter/ask-watchers/{thread_id}/consume",
            post(node_consume_ask_watcher),
        )
        .route("/api/alerts/{agent_id}", get(node_drain_alerts))
        .route("/api/wait-states", get(node_wait_states))
        .layer(middleware::from_fn_with_state(
            policy,
            node_security_middleware,
        ))
        .with_state(state)
}

pub async fn serve_node(state: Arc<NodeState>, bind: SocketAddr) -> Result<()> {
    let policy = NodeSecurityPolicy::for_bind(bind);
    if policy.allow_non_loopback_host {
        warn!(
            "relay node binding to non-loopback address {} — job_act executes local shell commands; ensure network access is restricted",
            bind
        );
    }
    let app = build_node_router_with_policy(state, policy);
    let listener = tokio::net::TcpListener::bind(bind).await?;
    info!(
        "relay node listening on http://{} (MCP at /mcp)",
        listener.local_addr()?
    );
    axum::serve(listener, app).await?;
    Ok(())
}

fn forbidden_resp(msg: &str) -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(serde_json::json!({ "error": msg })),
    )
        .into_response()
}

fn is_loopback_authority(raw: &str) -> bool {
    if raw.is_empty()
        || raw
            .bytes()
            .any(|b| b.is_ascii_whitespace() || matches!(b, b'/' | b'@' | b'?' | b'#' | b'\\'))
    {
        return false;
    }
    if let Some(rest) = raw.strip_prefix('[') {
        let Some((host, after_bracket)) = rest.split_once(']') else {
            return false;
        };
        let valid_port = match after_bracket {
            "" => true,
            s => s.strip_prefix(':').is_some_and(|p| {
                !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()) && p.parse::<u16>().is_ok()
            }),
        };
        if !valid_port {
            return false;
        }
        return host.parse::<Ipv6Addr>().is_ok_and(|ip| ip.is_loopback());
    }

    let mut parts = raw.split(':');
    let host = parts.next().unwrap_or("");
    let port = parts.next();
    if parts.next().is_some() {
        return false;
    }
    if let Some(p) = port
        && (p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit()) || p.parse::<u16>().is_err())
    {
        return false;
    }
    host.eq_ignore_ascii_case("localhost")
        || host.parse::<Ipv4Addr>().is_ok_and(|ip| ip.is_loopback())
}

fn is_loopback_origin(raw: &str) -> bool {
    let rest = if let Some(prefix) = raw.as_bytes().get(..7)
        && prefix.eq_ignore_ascii_case(b"http://")
    {
        &raw[7..]
    } else if let Some(prefix) = raw.as_bytes().get(..8)
        && prefix.eq_ignore_ascii_case(b"https://")
    {
        &raw[8..]
    } else {
        return false;
    };
    is_loopback_authority(rest)
}

fn apply_loopback_cors_headers(headers: &mut HeaderMap, origin: &AxumHeaderValue) {
    headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin.clone());
    headers.insert(header::VARY, AxumHeaderValue::from_static("Origin"));
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        AxumHeaderValue::from_static("GET, POST, PATCH, DELETE, OPTIONS"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        AxumHeaderValue::from_static("content-type, authorization, mcp-session-id, x-relay-agent"),
    );
    headers.insert(
        header::ACCESS_CONTROL_EXPOSE_HEADERS,
        AxumHeaderValue::from_static("mcp-session-id"),
    );
}

async fn node_security_middleware(
    State(policy): State<NodeSecurityPolicy>,
    req: Request,
    next: Next,
) -> Response {
    if !policy.allow_non_loopback_host {
        let mut host_iter = req.headers().get_all(header::HOST).iter();
        if let Some(first_host) = host_iter.next() {
            if host_iter.next().is_some() {
                return forbidden_resp("forbidden: multiple Host headers");
            }
            if !first_host.to_str().ok().is_some_and(is_loopback_authority) {
                return forbidden_resp("forbidden: non-loopback Host header rejected");
            }
        }
        if let Some(auth) = req.uri().authority()
            && !is_loopback_authority(auth.as_str())
        {
            return forbidden_resp("forbidden: non-loopback URI authority rejected");
        }
    }

    let mut origin_iter = req.headers().get_all(header::ORIGIN).iter();
    let validated_origin = match origin_iter.next() {
        None => None,
        Some(first_origin) => {
            if origin_iter.next().is_some() {
                return forbidden_resp("forbidden: multiple Origin headers");
            }
            if !first_origin.to_str().ok().is_some_and(is_loopback_origin) {
                return forbidden_resp("forbidden: cross-origin request rejected");
            }
            Some(first_origin.clone())
        }
    };

    if req.method() == Method::OPTIONS
        && let Some(ref origin) = validated_origin
    {
        let mut resp = StatusCode::NO_CONTENT.into_response();
        apply_loopback_cors_headers(resp.headers_mut(), origin);
        return resp;
    }

    let mut resp = next.run(req).await;
    if let Some(ref origin) = validated_origin {
        apply_loopback_cors_headers(resp.headers_mut(), origin);
    }
    resp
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
                    && let Ok(val) = WsHeaderValue::from_str(&format!("Bearer {}", tok))
                {
                    req.headers_mut().insert("Authorization", val);
                }
                req.headers_mut().insert(
                    crate::config::PROTOCOL_HEADER,
                    WsHeaderValue::from(crate::config::PROTOCOL_VERSION),
                );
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
                    Err(e) => warn!("failed to connect to hub ws {}: {}", ws_url, e),
                },
                Err(e) => warn!("invalid hub ws url {}: {}", ws_url, e),
            }

            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(15));
        }
    });
}

// --- Node HTTP Handlers ---

async fn node_health(State(st): State<Arc<NodeState>>) -> impl IntoResponse {
    Json(serde_json::json!({
        "status": "ok",
        "role": "node",
        "host": st.host,
        "mode": st.hub.mode_str(),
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
                    Some(Ok(WsMessage::Text(txt))) => {
                        if let Ok(frame) = serde_json::from_str::<AdapterWsFrame>(&txt) {
                            let st_clone = st.clone();
                            tokio::spawn(async move {
                                st_clone.handle_adapter_frame(frame).await;
                            });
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

async fn node_peer_set(
    State(st): State<Arc<NodeState>>,
    Json(req): Json<NodePeerSetInput>,
) -> Response {
    match st.peer_set(req).await {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn node_adapter_runtime(
    State(st): State<Arc<NodeState>>,
    Json(req): Json<NodeRuntimeInput>,
) -> Response {
    match st.update_harness_runtime(req).await {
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
    message_id: String,
    agent_id: String,
}

async fn node_ack_wake(State(st): State<Arc<NodeState>>, Json(req): Json<AckWakeBody>) -> Response {
    match st.ack_message_wake(&req.message_id, &req.agent_id).await {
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

#[cfg(test)]
mod tests {
    use super::{is_loopback_authority, is_loopback_origin};

    #[test]
    fn loopback_origin_validation_blocks_csrf_bypasses() {
        for ok in [
            "http://127.0.0.1",
            "http://127.0.0.1:7421",
            "https://127.0.0.1:3000",
            "http://localhost",
            "http://localhost:5173",
            "HTTP://LOCALHOST:3000",
            "http://[::1]",
            "http://[::1]:7421",
            "https://[::1]:8443",
        ] {
            assert!(is_loopback_origin(ok), "expected loopback origin: {ok}");
        }

        for bad in [
            "",
            "null",
            "https://evil.example",
            "http://evil.example:7421",
            "http://localhost.evil.example",
            "http://127.0.0.1.evil.example",
            "http://127.0.0.1@evil.example",
            "http://127.0.0.1/mcp",
            "http://[::2]:7421",
            "file://localhost",
            "ws://127.0.0.1:7421",
            "http://127.0.0.1:99999",
            "http://127.0.0.1:",
            "http://127.0.0.1:+80",
            "🔥🔥🔥",
        ] {
            assert!(!is_loopback_origin(bad), "expected rejected origin: {bad}");
        }
    }

    #[test]
    fn loopback_host_validation_blocks_dns_rebinding() {
        for ok in [
            "127.0.0.1",
            "127.0.0.1:7421",
            "localhost",
            "localhost:7421",
            "LOCALHOST:7421",
            "[::1]",
            "[::1]:7421",
        ] {
            assert!(is_loopback_authority(ok), "expected loopback host: {ok}");
        }

        for bad in [
            "",
            "evil.example",
            "evil.example:7421",
            "localhost.evil.example:7421",
            "127.0.0.1@evil.example",
            "127.0.0.1:7421/path",
            "::1",
            "[::2]:7421",
            "0.0.0.0:7421",
        ] {
            assert!(!is_loopback_authority(bad), "expected rejected host: {bad}");
        }
    }
}

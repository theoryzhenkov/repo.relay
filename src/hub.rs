use crate::config::{PROTOCOL_HEADER, PROTOCOL_VERSION, RETENTION_SWEEP_SECS};
use crate::model::{
    AgentRecord, AgentStatus, AskWatcherRecord, ContextEntry, ContextSummary, CreateTaskRequest,
    DeliveryClass, HarnessRuntimeUpdate, HubSendMessageResult, ListMessagesQuery, ListTasksQuery,
    MessageKind, MessagePriority, MessageRecord, PeerSetRequest, PeerSetResponse, PeersListQuery,
    PendingAsk, RelayEvent, SendMessageRequest, SetContextRequest, SituationalAwareness,
    TaskRecord, UnreadWakeup, UpdateTaskRequest,
};
use crate::store::{RetentionPolicy, Store, is_umbrella_dir, paths_disjoint};
use anyhow::Result;
use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post};
use axum::{Json, Router};
use chrono::Utc;
use serde::Deserialize;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::broadcast;
use tracing::{info, warn};
use uuid::Uuid;

#[derive(Clone)]
pub struct HubCore {
    pub store: Store,
    pub event_tx: broadcast::Sender<RelayEvent>,
    pub token: Option<String>,
}

impl HubCore {
    pub fn new(store: Store, token: Option<String>) -> Self {
        let (event_tx, _) = broadcast::channel(1024);
        Self {
            store,
            event_tx,
            token,
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<RelayEvent> {
        self.event_tx.subscribe()
    }

    /// Run the retention sweep now and then every `RETENTION_SWEEP_SECS` in the background.
    pub fn spawn_retention(self: &Arc<Self>, policy: RetentionPolicy) {
        if !policy.enabled() {
            info!("relay retention disabled (--retention-days 0); keeping all history");
            return;
        }
        let core = Arc::clone(self);
        tokio::spawn(async move {
            let mut ticker =
                tokio::time::interval(std::time::Duration::from_secs(RETENTION_SWEEP_SECS));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                let store = core.store.clone();
                match tokio::task::spawn_blocking(move || store.gc(&policy, false)).await {
                    Ok(Ok(report)) if report.total() > 0 => info!(
                        messages = report.messages,
                        message_targets = report.message_targets,
                        agents = report.agents,
                        ask_watchers = report.ask_watchers,
                        tasks = report.tasks,
                        "relay retention sweep pruned rows older than {} days",
                        policy.retention_days
                    ),
                    Ok(Ok(_)) => {}
                    Ok(Err(err)) => warn!(error = %err, "relay retention sweep failed"),
                    Err(err) => warn!(error = %err, "relay retention sweep panicked"),
                }
            }
        });
    }

    fn emit(&self, event: RelayEvent) {
        let _ = self.event_tx.send(event);
    }

    pub fn peer_set(&self, req: PeerSetRequest) -> Result<PeerSetResponse> {
        let had_workspace = req.workspace.is_some();
        let identity_updated = req.name.is_some() || req.role.is_some();
        let agent = self.store.peer_set(req)?;
        let has_explicit_name = self.store.has_explicit_name(&agent.id);
        let awareness = self.store.situational_awareness(&agent)?;

        let umbrella = is_umbrella_dir(&agent.repo_id, &agent.workspace_root);
        let same_ws_peers: Vec<String> = if umbrella || !had_workspace {
            Vec::new()
        } else {
            awareness
                .peers_in_repo
                .iter()
                .filter(|p| {
                    p.same_workspace
                        && p.status == AgentStatus::Active
                        && !paths_disjoint(&agent.claimed_paths, &p.claimed_paths)
                })
                .map(|p| p.id.clone())
                .collect()
        };

        let event_payload = serde_json::json!({
            "peer": &agent,
            "source": "peer_set",
            "identity_updated": identity_updated,
            "has_explicit_name": has_explicit_name,
        });

        if agent.status == AgentStatus::Active && !same_ws_peers.is_empty() {
            self.emit(RelayEvent {
                id: new_evt_id(),
                kind: "workspace.busy".to_string(),
                delivery: DeliveryClass::PassiveAlert,
                repo_id: agent.repo_id.clone(),
                source_agent: Some(agent.id.clone()),
                target_agents: same_ws_peers,
                urgent: false,
                summary: format!(
                    "WORKSPACE_BUSY: '{}' checked into your workspace ({}) — {}",
                    agent.name,
                    agent
                        .workspace_name
                        .as_deref()
                        .unwrap_or(&agent.workspace_root),
                    agent.summary.as_deref().unwrap_or("no summary yet")
                ),
                payload: event_payload,
                timestamp: Utc::now(),
            });
        } else {
            let kind = if had_workspace {
                "peer.checkin"
            } else {
                "peer.status"
            };
            self.emit(RelayEvent {
                id: new_evt_id(),
                kind: kind.to_string(),
                delivery: DeliveryClass::Observe,
                repo_id: agent.repo_id.clone(),
                source_agent: Some(agent.id.clone()),
                target_agents: vec![],
                urgent: false,
                summary: format!(
                    "Peer '{}' status {:?}: {}",
                    agent.name,
                    agent.status,
                    agent.summary.as_deref().unwrap_or("")
                ),
                payload: event_payload,
                timestamp: Utc::now(),
            });
        }

        Ok(PeerSetResponse { agent, awareness })
    }

    pub fn update_harness_runtime(&self, req: HarnessRuntimeUpdate) -> Result<AgentRecord> {
        let agent = self.store.update_harness_runtime(req)?;
        self.emit(RelayEvent {
            id: new_evt_id(),
            kind: "peer.status".to_string(),
            delivery: DeliveryClass::Observe,
            repo_id: agent.repo_id.clone(),
            source_agent: Some(agent.id.clone()),
            target_agents: vec![],
            urgent: false,
            summary: format!(
                "Peer '{}' runtime {:?} (turn_state={:?})",
                agent.name, agent.status, agent.turn_state
            ),
            payload: serde_json::json!({ "peer": &agent, "source": "harness" }),
            timestamp: Utc::now(),
        });
        Ok(agent)
    }

    pub fn list_agents(
        &self,
        repo_id: Option<&str>,
        active_only: bool,
    ) -> Result<Vec<AgentRecord>> {
        self.store.list_agents(repo_id, active_only)
    }

    pub fn query_agents(&self, q: &PeersListQuery) -> Result<Vec<AgentRecord>> {
        self.store.query_agents(q)
    }

    pub fn get_agent(&self, identifier: &str) -> Result<Option<AgentRecord>> {
        self.store.get_agent(identifier)
    }

    pub fn get_awareness(&self, agent_id: &str) -> Result<SituationalAwareness> {
        let agent = self
            .store
            .get_agent(agent_id)?
            .ok_or_else(|| anyhow::anyhow!("agent '{}' not registered", agent_id))?;
        self.store.situational_awareness(&agent)
    }

    pub fn send_message(&self, req: SendMessageRequest) -> Result<HubSendMessageResult> {
        let sender_label = self
            .store
            .get_agent(&req.from_agent)
            .ok()
            .flatten()
            .map(|a| {
                let short_id: String = a.id.chars().take(8).collect();
                if a.name != a.id {
                    format!("{} ({})", a.name, short_id)
                } else {
                    short_id
                }
            })
            .unwrap_or_else(|| req.from_agent.clone());
        let (msg, targets) = self.store.create_message(req)?;
        let urgent = matches!(msg.priority, MessagePriority::Urgent)
            || matches!(msg.kind, MessageKind::Ask | MessageKind::Reply);
        let kind = match msg.kind {
            MessageKind::Ask => "msg.ask",
            MessageKind::Reply => "msg.reply",
            _ => "msg.received",
        };
        let delivery = DeliveryClass::for_event(kind, urgent, !targets.is_empty());
        let preview: String = msg.body.chars().take(120).collect();
        let event_id = new_evt_id();
        let mut payload = serde_json::to_value(&msg)?;
        if let Some(obj) = payload.as_object_mut() {
            obj.insert("from_label".to_string(), serde_json::json!(sender_label));
        }
        self.emit(RelayEvent {
            id: event_id.clone(),
            kind: kind.to_string(),
            delivery,
            repo_id: msg.repo_id.clone(),
            source_agent: Some(msg.from_agent.clone()),
            target_agents: targets.clone(),
            urgent,
            summary: format!(
                "Message from {} to {}: {}",
                sender_label, msg.to_target, preview
            ),
            payload,
            timestamp: Utc::now(),
        });
        Ok(HubSendMessageResult {
            message: msg,
            resolved_targets: targets,
            event_id,
        })
    }

    pub fn reply_thread(
        &self,
        thread_id: &str,
        from_agent: &str,
        body: &str,
        priority: MessagePriority,
    ) -> Result<HubSendMessageResult> {
        let (repo_id, participants) = self
            .store
            .resolve_thread_participants(thread_id)?
            .ok_or_else(|| anyhow::anyhow!("thread '{}' not found", thread_id))?;
        let recipients: Vec<String> = participants
            .into_iter()
            .filter(|id| id != from_agent)
            .collect();
        if recipients.is_empty() {
            anyhow::bail!(
                "thread '{}' has no other participants to reply to; pass explicit 'to'",
                thread_id
            );
        }
        let to_target = recipients.join(",");
        self.send_message(SendMessageRequest {
            repo_id,
            from_agent: from_agent.to_string(),
            to_target,
            kind: MessageKind::Reply,
            priority,
            thread_id: Some(thread_id.to_string()),
            body: body.to_string(),
            notify_on_idle: None,
        })
    }

    pub fn ack_message_wake(&self, message_id: &str, agent_id: &str) -> Result<()> {
        self.store.ack_message_wake(message_id, agent_id)
    }

    pub fn list_recent_unread_wakeups(&self, since_secs: i64) -> Result<Vec<UnreadWakeup>> {
        self.store.list_recent_unread_wakeups(since_secs)
    }

    pub fn list_pending_ask_watchers(&self, target_agent: &str) -> Result<Vec<AskWatcherRecord>> {
        self.store.list_pending_ask_watchers(target_agent)
    }

    pub fn consume_ask_watcher(&self, thread_id: &str, target_agent: &str) -> Result<bool> {
        self.store.consume_ask_watcher(thread_id, target_agent)
    }

    pub fn list_messages(&self, q: &ListMessagesQuery) -> Result<Vec<MessageRecord>> {
        self.store.list_messages(q)
    }

    pub fn list_pending_asks(
        &self,
        agent_id: &str,
        since: Option<chrono::DateTime<Utc>>,
    ) -> Result<Vec<PendingAsk>> {
        self.store.list_pending_asks(agent_id, since, 900)
    }

    pub fn create_task(&self, req: CreateTaskRequest) -> Result<TaskRecord> {
        let task = self.store.create_task(req)?;
        let targets = match &task.assignee {
            Some(a) => vec![a.clone()],
            None => vec![],
        };
        let delivery = DeliveryClass::for_event("task.created", false, !targets.is_empty());
        self.emit(RelayEvent {
            id: new_evt_id(),
            kind: "task.created".to_string(),
            delivery,
            repo_id: task.repo_id.clone(),
            source_agent: Some(task.created_by.clone()),
            target_agents: targets,
            urgent: task.assignee.is_some(),
            summary: format!("Task {} created: {}", task.id, task.title),
            payload: serde_json::to_value(&task)?,
            timestamp: Utc::now(),
        });
        Ok(task)
    }

    pub fn update_task(&self, task_id: &str, req: UpdateTaskRequest) -> Result<TaskRecord> {
        let actor = req.agent_id.clone();
        let task = self.store.update_task(task_id, req)?;
        self.emit(RelayEvent {
            id: new_evt_id(),
            kind: "task.updated".to_string(),
            delivery: DeliveryClass::Observe,
            repo_id: task.repo_id.clone(),
            source_agent: Some(actor),
            target_agents: vec![],
            urgent: false,
            summary: format!("Task {} -> {:?}: {}", task.id, task.status, task.title),
            payload: serde_json::to_value(&task)?,
            timestamp: Utc::now(),
        });
        Ok(task)
    }

    pub fn list_tasks(&self, q: &ListTasksQuery) -> Result<Vec<TaskRecord>> {
        self.store.list_tasks(q)
    }

    pub fn set_context(&self, req: SetContextRequest) -> Result<ContextEntry> {
        let entry = self.store.set_context(req)?;
        self.emit(RelayEvent {
            id: new_evt_id(),
            kind: "ctx.updated".to_string(),
            delivery: DeliveryClass::Observe,
            repo_id: entry.repo_id.clone(),
            source_agent: Some(entry.updated_by.clone()),
            target_agents: vec![],
            urgent: false,
            summary: format!(
                "Context '{}' v{} updated by {}: {}",
                entry.key, entry.version, entry.updated_by, entry.summary
            ),
            payload: serde_json::json!({
                "key": &entry.key,
                "version": entry.version,
                "summary": &entry.summary,
                "updated_by": &entry.updated_by,
            }),
            timestamp: Utc::now(),
        });
        Ok(entry)
    }

    pub fn get_context(&self, repo_id: &str, key: &str) -> Result<Option<ContextEntry>> {
        self.store.get_context(repo_id, key)
    }

    pub fn list_context(&self, repo_id: &str) -> Result<Vec<ContextSummary>> {
        self.store.list_context(repo_id)
    }
}

pub fn build_hub_router(core: Arc<HubCore>) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/api/peer", post(api_peer_set))
        .route("/api/adapter/runtime", post(api_adapter_runtime))
        .route("/api/adapter/ack-wake", post(api_ack_wake))
        .route("/api/adapter/unread-wakeups", get(api_unread_wakeups))
        .route(
            "/api/adapter/ask-watchers/{agent_id}",
            get(api_list_ask_watchers),
        )
        .route(
            "/api/adapter/ask-watchers/{thread_id}/consume",
            post(api_consume_ask_watcher),
        )
        .route("/api/agents", get(api_list_agents))
        .route("/api/agents/query", post(api_query_agents))
        .route("/api/agents/{agent_id}", get(api_get_agent))
        .route("/api/awareness/{agent_id}", get(api_awareness))
        .route("/api/messages", post(api_send_message))
        .route("/api/messages/query", post(api_list_messages))
        .route("/api/pending-asks/{agent_id}", get(api_pending_asks))
        .route("/api/threads/{thread_id}/reply", post(api_reply_thread))
        .route("/api/tasks", post(api_create_task))
        .route("/api/tasks/{task_id}", patch(api_update_task))
        .route("/api/tasks/query", post(api_list_tasks))
        .route("/api/context", post(api_set_context).get(api_get_context))
        .route("/api/context/list", get(api_list_context))
        .route("/ws/events", get(ws_events))
        .layer(middleware::from_fn(require_compatible_protocol))
        .with_state(core)
}

/// Reject nodes that announce an incompatible wire protocol with a clear upgrade message.
/// Requests without the header (older nodes, CLI tools, curl) are allowed through.
async fn require_compatible_protocol(req: Request, next: Next) -> Response {
    if let Some(raw) = req
        .headers()
        .get(PROTOCOL_HEADER)
        .and_then(|v| v.to_str().ok())
    {
        let compatible = raw.trim().parse::<u32>().ok() == Some(PROTOCOL_VERSION);
        if !compatible {
            return (
                StatusCode::UPGRADE_REQUIRED,
                Json(serde_json::json!({
                    "error": "incompatible_protocol",
                    "hub_protocol": PROTOCOL_VERSION,
                    "hub_version": env!("CARGO_PKG_VERSION"),
                    "node_protocol": raw,
                    "hint": "relay node and relay hub speak different protocol versions; upgrade both to the same relay release",
                })),
            )
                .into_response();
        }
    }
    next.run(req).await
}

pub fn validate_hub_bind(
    bind: SocketAddr,
    token: Option<&str>,
    allow_unauthenticated: bool,
) -> Result<()> {
    let has_token = token.is_some_and(|t| !t.trim().is_empty());
    if !bind.ip().is_loopback() && !has_token && !allow_unauthenticated {
        anyhow::bail!(
            "refusing to bind relay hub to non-loopback address {} without --token / RELAY_TOKEN (pass --allow-unauthenticated to override)",
            bind
        );
    }
    Ok(())
}

pub async fn serve_hub(core: Arc<HubCore>, bind: SocketAddr) -> Result<()> {
    serve_hub_with_options(core, bind, false).await
}

pub async fn serve_hub_with_options(
    core: Arc<HubCore>,
    bind: SocketAddr,
    allow_unauthenticated: bool,
) -> Result<()> {
    validate_hub_bind(bind, core.token.as_deref(), allow_unauthenticated)?;
    if !bind.ip().is_loopback() && core.token.is_none() {
        warn!(
            "relay hub binding to non-loopback address {} WITHOUT authentication (--allow-unauthenticated)",
            bind
        );
    }
    let app = build_hub_router(core);
    let listener = tokio::net::TcpListener::bind(bind).await?;
    info!("relay hub listening on http://{}", listener.local_addr()?);
    axum::serve(listener, app).await?;
    Ok(())
}

fn check_auth(
    core: &HubCore,
    headers: &HeaderMap,
    query_token: Option<&str>,
) -> Result<(), Response> {
    let Some(ref expected) = core.token else {
        return Ok(());
    };
    if let Some(val) = headers.get("authorization").and_then(|v| v.to_str().ok())
        && let Some(bearer) = val.strip_prefix("Bearer ")
        && bearer == expected
    {
        return Ok(());
    }
    if query_token == Some(expected.as_str()) {
        return Ok(());
    }
    Err((
        StatusCode::UNAUTHORIZED,
        Json(serde_json::json!({ "error": "unauthorized" })),
    )
        .into_response())
}

fn err_resp(err: anyhow::Error) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({ "error": format!("{:#}", err) })),
    )
        .into_response()
}

async fn health() -> impl IntoResponse {
    Json(serde_json::json!({
        "status": "ok",
        "role": "hub",
        "version": env!("CARGO_PKG_VERSION"),
        "protocol": PROTOCOL_VERSION,
    }))
}

async fn api_peer_set(
    State(core): State<Arc<HubCore>>,
    headers: HeaderMap,
    Json(req): Json<PeerSetRequest>,
) -> Response {
    if let Err(r) = check_auth(&core, &headers, None) {
        return r;
    }
    match core.peer_set(req) {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn api_adapter_runtime(
    State(core): State<Arc<HubCore>>,
    headers: HeaderMap,
    Json(req): Json<HarnessRuntimeUpdate>,
) -> Response {
    if let Err(r) = check_auth(&core, &headers, None) {
        return r;
    }
    match core.update_harness_runtime(req) {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

#[derive(Deserialize)]
struct AgentsQuery {
    repo_id: Option<String>,
    active_only: Option<bool>,
}

async fn api_list_agents(
    State(core): State<Arc<HubCore>>,
    headers: HeaderMap,
    Query(q): Query<AgentsQuery>,
) -> Response {
    if let Err(r) = check_auth(&core, &headers, None) {
        return r;
    }
    match core.list_agents(q.repo_id.as_deref(), q.active_only.unwrap_or(true)) {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn api_query_agents(
    State(core): State<Arc<HubCore>>,
    headers: HeaderMap,
    Json(q): Json<PeersListQuery>,
) -> Response {
    if let Err(r) = check_auth(&core, &headers, None) {
        return r;
    }
    match core.query_agents(&q) {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn api_get_agent(
    State(core): State<Arc<HubCore>>,
    headers: HeaderMap,
    Path(agent_id): Path<String>,
) -> Response {
    if let Err(r) = check_auth(&core, &headers, None) {
        return r;
    }
    match core.get_agent(&agent_id) {
        Ok(Some(res)) => Json(res).into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "agent not found" })),
        )
            .into_response(),
        Err(e) => err_resp(e),
    }
}

#[derive(Deserialize)]
struct AckWakeBody {
    message_id: String,
    agent_id: String,
}

async fn api_ack_wake(
    State(core): State<Arc<HubCore>>,
    headers: HeaderMap,
    Json(req): Json<AckWakeBody>,
) -> Response {
    if let Err(r) = check_auth(&core, &headers, None) {
        return r;
    }
    match core.ack_message_wake(&req.message_id, &req.agent_id) {
        Ok(()) => Json(serde_json::json!({ "ok": true })).into_response(),
        Err(e) => err_resp(e),
    }
}

#[derive(Deserialize)]
struct UnreadWakeupsQuery {
    since_secs: Option<i64>,
}

async fn api_unread_wakeups(
    State(core): State<Arc<HubCore>>,
    headers: HeaderMap,
    Query(q): Query<UnreadWakeupsQuery>,
) -> Response {
    if let Err(r) = check_auth(&core, &headers, None) {
        return r;
    }
    match core.list_recent_unread_wakeups(q.since_secs.unwrap_or(600)) {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn api_list_ask_watchers(
    State(core): State<Arc<HubCore>>,
    headers: HeaderMap,
    Path(agent_id): Path<String>,
) -> Response {
    if let Err(r) = check_auth(&core, &headers, None) {
        return r;
    }
    match core.list_pending_ask_watchers(&agent_id) {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

#[derive(Deserialize)]
struct ConsumeWatcherBody {
    target_agent: String,
}

async fn api_consume_ask_watcher(
    State(core): State<Arc<HubCore>>,
    headers: HeaderMap,
    Path(thread_id): Path<String>,
    Json(req): Json<ConsumeWatcherBody>,
) -> Response {
    if let Err(r) = check_auth(&core, &headers, None) {
        return r;
    }
    match core.consume_ask_watcher(&thread_id, &req.target_agent) {
        Ok(consumed) => Json(serde_json::json!({ "consumed": consumed })).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn api_awareness(
    State(core): State<Arc<HubCore>>,
    headers: HeaderMap,
    Path(agent_id): Path<String>,
) -> Response {
    if let Err(r) = check_auth(&core, &headers, None) {
        return r;
    }
    match core.get_awareness(&agent_id) {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn api_send_message(
    State(core): State<Arc<HubCore>>,
    headers: HeaderMap,
    Json(req): Json<SendMessageRequest>,
) -> Response {
    if let Err(r) = check_auth(&core, &headers, None) {
        return r;
    }
    match core.send_message(req) {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

#[derive(Deserialize)]
struct ReplyBody {
    from_agent: String,
    body: String,
    #[serde(default)]
    priority: MessagePriority,
}

async fn api_reply_thread(
    State(core): State<Arc<HubCore>>,
    headers: HeaderMap,
    Path(thread_id): Path<String>,
    Json(req): Json<ReplyBody>,
) -> Response {
    if let Err(r) = check_auth(&core, &headers, None) {
        return r;
    }
    match core.reply_thread(&thread_id, &req.from_agent, &req.body, req.priority) {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn api_list_messages(
    State(core): State<Arc<HubCore>>,
    headers: HeaderMap,
    Json(q): Json<ListMessagesQuery>,
) -> Response {
    if let Err(r) = check_auth(&core, &headers, None) {
        return r;
    }
    match core.list_messages(&q) {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

#[derive(Deserialize)]
struct PendingAsksQuery {
    since_ms: Option<i64>,
}

async fn api_pending_asks(
    State(core): State<Arc<HubCore>>,
    headers: HeaderMap,
    Path(agent_id): Path<String>,
    Query(q): Query<PendingAsksQuery>,
) -> Response {
    if let Err(r) = check_auth(&core, &headers, None) {
        return r;
    }
    let since = q
        .since_ms
        .and_then(chrono::DateTime::<Utc>::from_timestamp_millis);
    match core.list_pending_asks(&agent_id, since) {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn api_create_task(
    State(core): State<Arc<HubCore>>,
    headers: HeaderMap,
    Json(req): Json<CreateTaskRequest>,
) -> Response {
    if let Err(r) = check_auth(&core, &headers, None) {
        return r;
    }
    match core.create_task(req) {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn api_update_task(
    State(core): State<Arc<HubCore>>,
    headers: HeaderMap,
    Path(task_id): Path<String>,
    Json(req): Json<UpdateTaskRequest>,
) -> Response {
    if let Err(r) = check_auth(&core, &headers, None) {
        return r;
    }
    match core.update_task(&task_id, req) {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn api_list_tasks(
    State(core): State<Arc<HubCore>>,
    headers: HeaderMap,
    Json(q): Json<ListTasksQuery>,
) -> Response {
    if let Err(r) = check_auth(&core, &headers, None) {
        return r;
    }
    match core.list_tasks(&q) {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

async fn api_set_context(
    State(core): State<Arc<HubCore>>,
    headers: HeaderMap,
    Json(req): Json<SetContextRequest>,
) -> Response {
    if let Err(r) = check_auth(&core, &headers, None) {
        return r;
    }
    match core.set_context(req) {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

#[derive(Deserialize)]
struct ContextGetQuery {
    repo_id: String,
    key: String,
}

async fn api_get_context(
    State(core): State<Arc<HubCore>>,
    headers: HeaderMap,
    Query(q): Query<ContextGetQuery>,
) -> Response {
    if let Err(r) = check_auth(&core, &headers, None) {
        return r;
    }
    match core.get_context(&q.repo_id, &q.key) {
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
struct ContextListQuery {
    repo_id: String,
}

async fn api_list_context(
    State(core): State<Arc<HubCore>>,
    headers: HeaderMap,
    Query(q): Query<ContextListQuery>,
) -> Response {
    if let Err(r) = check_auth(&core, &headers, None) {
        return r;
    }
    match core.list_context(&q.repo_id) {
        Ok(res) => Json(res).into_response(),
        Err(e) => err_resp(e),
    }
}

#[derive(Deserialize)]
struct WsQuery {
    token: Option<String>,
}

async fn ws_events(
    State(core): State<Arc<HubCore>>,
    headers: HeaderMap,
    Query(q): Query<WsQuery>,
    ws: WebSocketUpgrade,
) -> Response {
    if let Err(r) = check_auth(&core, &headers, q.token.as_deref()) {
        return r;
    }
    ws.on_upgrade(move |socket| handle_ws_client(socket, core))
}

async fn handle_ws_client(mut socket: WebSocket, core: Arc<HubCore>) {
    let mut rx = core.subscribe();
    loop {
        match rx.recv().await {
            Ok(evt) => {
                if let Ok(text) = serde_json::to_string(&evt)
                    && socket.send(WsMessage::Text(text.into())).await.is_err()
                {
                    break;
                }
            }
            Err(broadcast::error::RecvError::Lagged(n)) => {
                warn!("hub ws client lagged {} events", n);
            }
            Err(broadcast::error::RecvError::Closed) => break,
        }
    }
}

fn new_evt_id() -> String {
    format!("evt_{}", &Uuid::new_v4().simple().to_string()[..10])
}

#[cfg(test)]
mod tests {
    use super::validate_hub_bind;
    use std::net::SocketAddr;

    #[test]
    fn hub_bind_requires_token_on_non_loopback_unless_overridden() {
        let public_v4: SocketAddr = "0.0.0.0:7420".parse().unwrap();
        let public_v6: SocketAddr = "[::]:7420".parse().unwrap();
        let loopback_v4: SocketAddr = "127.0.0.1:7420".parse().unwrap();
        let loopback_v6: SocketAddr = "[::1]:7420".parse().unwrap();

        assert!(validate_hub_bind(public_v4, None, false).is_err());
        assert!(validate_hub_bind(public_v4, Some(""), false).is_err());
        assert!(validate_hub_bind(public_v4, Some("   "), false).is_err());
        assert!(validate_hub_bind(public_v6, None, false).is_err());

        assert!(validate_hub_bind(public_v4, Some("secret-token"), false).is_ok());
        assert!(validate_hub_bind(public_v4, None, true).is_ok());
        assert!(validate_hub_bind(loopback_v4, None, false).is_ok());
        assert!(validate_hub_bind(loopback_v6, None, false).is_ok());
    }
}

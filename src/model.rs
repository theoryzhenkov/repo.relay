use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum AgentStatus {
    /// Currently executing or mutating files in a workspace.
    #[default]
    #[serde(alias = "working")]
    Active,
    /// Mid-task, paused waiting on a job, peer, CI check, or human input.
    #[serde(alias = "waiting")]
    Blocked,
    /// Between tasks and standing by for new work (warm sidekick / project lead).
    #[serde(alias = "idle")]
    Ready,
    /// Retired, done, or archived; hidden by default and excluded from repo broadcasts.
    #[serde(alias = "offline")]
    Finished,
}

/// Declarative event delivery policy shared by the daemon, runner, wake hooks, and WS adapters.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryClass {
    /// WebSocket stream / UI / CLI only; never alerts, never wakes, never interrupts.
    #[default]
    Observe,
    /// Passive alert queue only (piggybacked on MCP `_alerts` / PreInvocation); never wakes or interrupts.
    PassiveAlert,
    /// Alert + push-wake via adapter; does not interrupt an active `job_act` grace window.
    Wake,
    /// Alert + push-wake + interrupts an active `job_act` `wait_ms` grace window.
    Interrupt,
}

impl DeliveryClass {
    pub fn alerts(self) -> bool {
        matches!(self, Self::PassiveAlert | Self::Wake | Self::Interrupt)
    }

    pub fn wakes(self) -> bool {
        matches!(self, Self::Wake | Self::Interrupt)
    }

    pub fn interrupts(self) -> bool {
        matches!(self, Self::Interrupt)
    }

    pub fn for_event(kind: &str, urgent: bool, has_explicit_targets: bool) -> Self {
        if kind.starts_with("msg.") {
            return if urgent { Self::Interrupt } else { Self::Wake };
        }
        if kind == "workspace.busy" {
            return Self::PassiveAlert;
        }
        if matches!(kind, "job.exited" | "job.pattern_matched" | "job.idle") {
            return Self::Wake;
        }
        if kind == "task.created" && has_explicit_targets {
            return Self::Wake;
        }
        Self::Observe
    }
}

/// Typed addressing target parsed once at the boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    BroadcastRepo,
    BroadcastWorkspace,
    BroadcastRole(String),
    Workspace(String),
    Direct(String),
    Group(Vec<Target>),
}

impl Target {
    pub fn parse(raw: &str) -> Self {
        let trimmed = raw.trim();
        if trimmed.contains(',') {
            let parts: Vec<Target> = trimmed
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(Self::parse_single)
                .collect();
            if parts.len() > 1 {
                return Self::Group(parts);
            }
            if let Some(only) = parts.into_iter().next() {
                return only;
            }
        }
        Self::parse_single(trimmed)
    }

    fn parse_single(trimmed: &str) -> Self {
        if trimmed.eq_ignore_ascii_case("repo") || trimmed.eq_ignore_ascii_case("all") {
            return Self::BroadcastRepo;
        }
        if trimmed.eq_ignore_ascii_case("workspace") {
            return Self::BroadcastWorkspace;
        }
        if let Some(role) = trimmed.strip_prefix("role:") {
            return Self::BroadcastRole(role.trim().to_string());
        }
        if let Some(ws) = trimmed.strip_prefix("workspace:") {
            return Self::Workspace(ws.trim().to_string());
        }
        Self::Direct(trimmed.to_string())
    }

    pub fn is_broadcast(&self) -> bool {
        matches!(
            self,
            Self::BroadcastRepo | Self::BroadcastWorkspace | Self::BroadcastRole(_)
        )
    }

    pub fn is_group(&self) -> bool {
        matches!(self, Self::Group(_))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
#[derive(Default)]
pub enum WakeTarget {
    #[default]
    None,
    Webhook {
        url: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bearer_token: Option<String>,
    },
    Command {
        program: String,
        #[serde(default)]
        args: Vec<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct WorkspaceInfo {
    pub host: String,
    pub repo_id: String,
    pub workspace_root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bookmark: Option<String>,
    pub cwd: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentRecord {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub aliases: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    pub host: String,
    pub repo_id: String,
    pub workspace_root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bookmark: Option<String>,
    pub cwd: String,
    /// Derived effective status from harness `turn_state` and agent-reported `explicit_status`.
    pub status: AgentStatus,
    /// Ground-truth harness turn lifecycle (`running`, `waiting_subagent`, `idle`, `closed`, `offline`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_turn_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub pending_permission: bool,
    /// Auto-refreshed snippet of the peer's latest harness turn (separate from agent-written `summary`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_activity: Option<String>,
    /// Harness-reported provider identifier (e.g. `claude`, `codex`, `antigravity`, `pi`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    /// Harness-reported model identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Harness-reported session mode identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode_id: Option<String>,
    /// Harness-reported thinking/reasoning option identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_option_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default)]
    pub claimed_paths: Vec<String>,
    #[serde(default)]
    pub active_jobs: Vec<String>,
    pub last_seen: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerSummary {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub aliases: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    pub host: String,
    pub workspace_root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bookmark: Option<String>,
    pub same_workspace: bool,
    pub status: AgentStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_turn_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub pending_permission: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_activity: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_option_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default)]
    pub claimed_paths: Vec<String>,
    #[serde(default)]
    pub active_jobs: Vec<String>,
    pub last_seen: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerInspectResponse {
    pub peer: AgentRecord,
    #[serde(default)]
    pub running_jobs: Vec<JobSnapshot>,
    #[serde(default)]
    pub recent_jobs: Vec<JobSnapshot>,
    #[serde(default)]
    pub pending_asks: Vec<PendingAsk>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SituationalAwareness {
    pub repo_id: String,
    pub your_workspace: WorkspaceInfo,
    pub workspace_busy: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warning: Option<String>,
    pub peers_in_repo: Vec<PeerSummary>,
    pub unread_messages: usize,
    pub open_tasks: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum MessagePriority {
    #[default]
    Normal,
    Urgent,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum MessageKind {
    #[default]
    Direct,
    Ask,
    Reply,
    Broadcast,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessageRecord {
    pub id: String,
    pub repo_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    pub from_agent: String,
    /// Target: agent id/prefix/name/alias, "workspace:<name>", "repo", "workspace", or "role:<role>"
    pub to_target: String,
    pub kind: MessageKind,
    pub priority: MessagePriority,
    pub body: String,
    pub read_by: Vec<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum TaskStatus {
    #[default]
    Open,
    InProgress,
    Blocked,
    Done,
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskRecord {
    pub id: String,
    pub repo_id: String,
    pub title: String,
    #[serde(default)]
    pub description: String,
    pub status: TaskStatus,
    pub created_by: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default)]
    pub depends_on: Vec<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextEntry {
    pub repo_id: String,
    pub key: String,
    pub summary: String,
    pub value: String,
    pub version: i64,
    pub updated_by: String,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextSummary {
    pub key: String,
    pub summary: String,
    pub version: i64,
    pub updated_by: String,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Running,
    Exited,
    Killed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobSnapshot {
    pub job_id: String,
    pub agent_id: String,
    pub cmd: String,
    pub cwd: String,
    pub status: JobStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    pub started_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<DateTime<Utc>>,
    pub duration_ms: i64,
    pub output_bytes: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tail: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecRequest {
    pub agent_id: String,
    pub cmd: String,
    pub cwd: String,
    /// Grace window in milliseconds (default 1500, capped at 5000; 0 = immediate background).
    #[serde(default)]
    pub wait_ms: Option<u64>,
    #[serde(default)]
    pub watch_patterns: Vec<String>,
    #[serde(default)]
    pub env: HashMap<String, String>,
    /// Optional idle output alert threshold in seconds while job is still alive.
    #[serde(default)]
    pub idle_notify_secs: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RelayEvent {
    pub id: String,
    pub kind: String,
    #[serde(default)]
    pub delivery: DeliveryClass,
    pub repo_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_agent: Option<String>,
    /// Target agent IDs this event should be delivered to (empty = repo broadcast).
    #[serde(default)]
    pub target_agents: Vec<String>,
    #[serde(default)]
    pub urgent: bool,
    pub summary: String,
    pub payload: serde_json::Value,
    pub timestamp: DateTime<Utc>,
}

impl RelayEvent {
    pub fn matches_agent(&self, agent_id: &str, agent_repo_id: &str) -> bool {
        if self.source_agent.as_deref() == Some(agent_id) && !self.kind.starts_with("job.") {
            return false;
        }
        if !self.target_agents.is_empty() {
            return self.target_agents.iter().any(|t| t == agent_id);
        }
        self.repo_id == agent_repo_id
    }
}

// --- Hub & Adapter API DTOs ---

/// Agent-owned presence write (`peer_set` / `POST /api/peer`).
/// Never touched by harness background syncs; `workspace` is optional for status-only updates.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PeerSetRequest {
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub aliases: Option<Vec<String>>,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub workspace: Option<WorkspaceInfo>,
    #[serde(default)]
    pub status: Option<AgentStatus>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub claimed_paths: Option<Vec<String>>,
    #[serde(default)]
    pub active_jobs: Option<Vec<String>>,
}

/// Harness/Adapter-owned runtime observation (`POST /api/adapter/runtime` or WS `runtime_update`).
/// Never overwrites an agent's explicit `name`, `summary`, or checked-in `workspace`.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct HarnessRuntimeUpdate {
    pub agent_id: String,
    #[serde(default)]
    pub default_name: Option<String>,
    #[serde(default)]
    pub workspace_aliases: Option<Vec<String>>,
    #[serde(default)]
    pub default_workspace: Option<WorkspaceInfo>,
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
    /// When true (e.g. new turn started), clear stale unanswered asks from the waiting badge.
    #[serde(default)]
    pub turn_started: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PeersListQuery {
    #[serde(default)]
    pub query: Option<String>,
    #[serde(default)]
    pub repo_id: Option<String>,
    #[serde(default)]
    pub host: Option<String>,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default, alias = "include_idle")]
    pub include_ready: Option<bool>,
    #[serde(default, alias = "include_offline")]
    pub include_finished: Option<bool>,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerSetResponse {
    pub agent: AgentRecord,
    pub awareness: SituationalAwareness,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SendMessageRequest {
    pub repo_id: String,
    pub from_agent: String,
    pub to_target: String,
    #[serde(default)]
    pub kind: MessageKind,
    #[serde(default)]
    pub priority: MessagePriority,
    #[serde(default)]
    pub thread_id: Option<String>,
    pub body: String,
    /// If true on an Ask, automatically forward the target's final turn output if they finish without replying.
    #[serde(default)]
    pub notify_on_idle: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WakeStatus {
    Woken,
    Steered,
    Queued,
    QueuedOffline,
    NoWakeAdapter,
    DispatchedRemote,
    Dispatched,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubSendMessageResult {
    #[serde(flatten)]
    pub message: MessageRecord,
    #[serde(default)]
    pub resolved_targets: Vec<String>,
    #[serde(default)]
    pub event_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SendMessageResponse {
    #[serde(flatten)]
    pub message: MessageRecord,
    #[serde(default)]
    pub resolved_targets: Vec<String>,
    pub wake_status: WakeStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake_detail: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WakeReceiptRequest {
    pub event_id: String,
    pub agent_id: String,
    pub status: WakeStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// Client-to-Node bidirectional WebSocket frames sent by wake adapters on `/ws/events?adapter=...`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AdapterWsFrame {
    WakeReceipt(WakeReceiptRequest),
    AckWake {
        message_id: String,
        agent_id: String,
    },
    RuntimeUpdate {
        agent_id: String,
        #[serde(default)]
        default_name: Option<String>,
        #[serde(default)]
        workspace_aliases: Option<Vec<String>>,
        #[serde(default)]
        default_cwd: Option<String>,
        #[serde(default)]
        turn_state: Option<String>,
        #[serde(default)]
        last_turn_at: Option<DateTime<Utc>>,
        #[serde(default)]
        pending_permission: Option<bool>,
        #[serde(default)]
        last_activity: Option<String>,
        #[serde(default)]
        provider: Option<String>,
        #[serde(default)]
        model: Option<String>,
        #[serde(default)]
        mode_id: Option<String>,
        #[serde(default)]
        thinking_option_id: Option<String>,
        #[serde(default)]
        turn_started: bool,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UnreadWakeup {
    pub message: MessageRecord,
    pub target_agents: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AskWatcherRecord {
    pub thread_id: String,
    pub repo_id: String,
    pub asker_agent: String,
    pub target_agent: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListMessagesQuery {
    pub agent_id: String,
    #[serde(default)]
    pub repo_id: Option<String>,
    #[serde(default)]
    pub thread_id: Option<String>,
    #[serde(default)]
    pub all: Option<bool>,
    #[serde(default)]
    pub unread_only: Option<bool>,
    #[serde(default)]
    pub mark_read: Option<bool>,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateTaskRequest {
    pub repo_id: String,
    pub created_by: String,
    pub title: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub assignee: Option<String>,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub depends_on: Vec<String>,
    #[serde(default)]
    pub tags: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateTaskRequest {
    pub agent_id: String,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub status: Option<TaskStatus>,
    #[serde(default)]
    pub assignee: Option<Option<String>>,
    #[serde(default)]
    pub role: Option<Option<String>>,
    #[serde(default)]
    pub note: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListTasksQuery {
    pub repo_id: String,
    #[serde(default)]
    pub task_id: Option<String>,
    #[serde(default)]
    pub status: Option<TaskStatus>,
    #[serde(default)]
    pub assignee: Option<String>,
    #[serde(default)]
    pub role: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetContextRequest {
    pub repo_id: String,
    pub key: String,
    pub summary: String,
    pub value: String,
    pub updated_by: String,
    #[serde(default)]
    pub expected_version: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlertItem {
    pub kind: String,
    #[serde(default)]
    pub delivery: DeliveryClass,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ref_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WaitingJob {
    pub job_id: String,
    pub cmd: String,
    pub started_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingAsk {
    pub thread_id: String,
    pub to_target: String,
    pub preview: String,
    pub created_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentWaitState {
    pub agent_id: String,
    pub waiting: bool,
    #[serde(default)]
    pub running_jobs: Vec<WaitingJob>,
    #[serde(default)]
    pub pending_asks: Vec<PendingAsk>,
    #[serde(default)]
    pub explicit_waiting: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

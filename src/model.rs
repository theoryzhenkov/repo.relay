use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum AgentStatus {
    #[default]
    Working,
    Waiting,
    Idle,
    Offline,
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
    pub status: AgentStatus,
    /// Ground-truth harness turn lifecycle (e.g. "running", "waiting_subagent", "idle", "closed", "offline").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_turn_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub pending_permission: bool,
    /// Auto-refreshed snippet/title of the peer's latest harness turn (separate from agent-written `summary`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_activity: Option<String>,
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
    /// Target: agent id/name, "repo", "workspace", or "role:<role>"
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

// --- Hub API Request DTOs ---

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckinRequest {
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub aliases: Option<Vec<String>>,
    /// If true, keep an existing non-UUID agent name instead of replacing it (used by background sync).
    #[serde(default)]
    pub preserve_existing_name: bool,
    /// If true, keep an existing checked-in workspace/cwd/repo_id instead of overwriting with orchestrator's initial cwd.
    #[serde(default)]
    pub preserve_existing_workspace: bool,
    /// If true, merge supplied aliases into existing aliases instead of replacing.
    #[serde(default)]
    pub merge_aliases: bool,
    #[serde(default)]
    pub role: Option<String>,
    pub workspace: WorkspaceInfo,
    #[serde(default)]
    pub status: Option<AgentStatus>,
    #[serde(default)]
    pub turn_state: Option<String>,
    #[serde(default)]
    pub last_turn_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub pending_permission: Option<bool>,
    #[serde(default)]
    pub last_activity: Option<String>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub claimed_paths: Option<Vec<String>>,
    #[serde(default)]
    pub active_jobs: Option<Vec<String>>,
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
    #[serde(default)]
    pub include_idle: Option<bool>,
    #[serde(default)]
    pub include_offline: Option<bool>,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckinResponse {
    pub agent: AgentRecord,
    pub awareness: SituationalAwareness,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatusUpdateRequest {
    pub agent_id: String,
    #[serde(default)]
    pub status: Option<AgentStatus>,
    /// If true, only apply `status` when the agent's current status is `Working` (preserves explicit `Waiting`/`Offline`).
    #[serde(default)]
    pub only_if_working: bool,
    #[serde(default)]
    pub turn_state: Option<String>,
    #[serde(default)]
    pub last_turn_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub pending_permission: Option<bool>,
    #[serde(default)]
    pub last_activity: Option<String>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub claimed_paths: Option<Vec<String>>,
    #[serde(default)]
    pub active_jobs: Option<Vec<String>>,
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
    /// If true on an Ask, automatically forward the target's final turn output if they finish without calling msg_reply.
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
    pub status: Option<TaskStatus>,
    #[serde(default)]
    pub assignee: Option<Option<String>>,
    #[serde(default)]
    pub note: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListTasksQuery {
    pub repo_id: String,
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

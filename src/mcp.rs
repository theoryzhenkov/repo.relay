use crate::model::{
    AgentStatus, CreateTaskRequest, ExecRequest, ListMessagesQuery, ListTasksQuery, MessageKind,
    MessagePriority, PeersListQuery, SendMessageRequest, SetContextRequest, StatusUpdateRequest,
    TaskStatus, UpdateTaskRequest, WakeTarget,
};
use crate::node::{NodeCheckinInput, NodeState};
use anyhow::{Result, bail};
use axum::Json;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use uuid::Uuid;

const MCP_PROTOCOL_VERSION: &str = "2025-03-26";

#[derive(Debug, Deserialize)]
pub struct JsonRpcRequest {
    #[allow(dead_code)]
    pub jsonrpc: Option<String>,
    #[serde(default)]
    pub id: Option<Value>,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

#[derive(Debug, Serialize)]
struct JsonRpcResponse {
    jsonrpc: &'static str,
    id: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<JsonRpcError>,
}

#[derive(Debug, Serialize)]
struct JsonRpcError {
    code: i32,
    message: String,
}

pub async fn handle_mcp_post(
    State(state): State<Arc<NodeState>>,
    headers: HeaderMap,
    Json(req): Json<JsonRpcRequest>,
) -> Response {
    // Notifications have no id -> return 202 Accepted per Streamable HTTP MCP spec.
    if req.id.is_none() || req.method.starts_with("notifications/") {
        return StatusCode::ACCEPTED.into_response();
    }

    let id = req.id.clone().unwrap_or(Value::Null);
    let session_id = headers
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    let header_agent = headers
        .get("x-relay-agent")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());

    match req.method.as_str() {
        "initialize" => {
            let new_session = session_id.unwrap_or_else(|| Uuid::new_v4().to_string());
            let initial_agent = header_agent.unwrap_or_else(|| {
                state
                    .sessions
                    .lock()
                    .expect("sessions lock")
                    .get(&new_session)
                    .cloned()
                    .unwrap_or_else(|| {
                        format!("agent-{}", &Uuid::new_v4().simple().to_string()[..8])
                    })
            });
            state.bind_session(&new_session, &initial_agent);
            state.ensure_local_agent(&initial_agent, None, None);

            let body = JsonRpcResponse {
                jsonrpc: "2.0",
                id,
                result: Some(json!({
                    "protocolVersion": MCP_PROTOCOL_VERSION,
                    "capabilities": {
                        "tools": { "listChanged": false }
                    },
                    "serverInfo": {
                        "name": "relay",
                        "version": env!("CARGO_PKG_VERSION")
                    },
                    "instructions": "Call `checkin` with your cwd first to receive repo peers and any WORKSPACE_BUSY warning. Use `exec` as your primary command tool so commands never block incoming messages."
                })),
                error: None,
            };

            let mut resp = Json(body).into_response();
            if let Ok(val) = HeaderValue::from_str(&new_session) {
                resp.headers_mut().insert("mcp-session-id", val);
            }
            resp
        }
        "ping" => Json(JsonRpcResponse {
            jsonrpc: "2.0",
            id,
            result: Some(json!({})),
            error: None,
        })
        .into_response(),
        "tools/list" => Json(JsonRpcResponse {
            jsonrpc: "2.0",
            id,
            result: Some(json!({ "tools": tool_definitions() })),
            error: None,
        })
        .into_response(),
        "tools/call" => {
            let tool_name = req
                .params
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let args = req
                .params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));

            let agent_id = resolve_agent_id(
                &state,
                session_id.as_deref(),
                header_agent.as_deref(),
                &args,
            );

            match dispatch_tool(&state, session_id.as_deref(), &agent_id, tool_name, args).await {
                Ok(mut payload) => {
                    // Piggyback unacknowledged alerts onto every tool response.
                    let alerts = state.wake.drain_alerts(&agent_id);
                    if !alerts.is_empty()
                        && let Some(obj) = payload.as_object_mut()
                    {
                        obj.insert("_alerts".to_string(), json!(alerts));
                    }
                    let text = serde_json::to_string_pretty(&payload).unwrap_or_default();
                    Json(JsonRpcResponse {
                        jsonrpc: "2.0",
                        id,
                        result: Some(json!({
                            "content": [{ "type": "text", "text": text }],
                            "isError": false
                        })),
                        error: None,
                    })
                    .into_response()
                }
                Err(err) => Json(JsonRpcResponse {
                    jsonrpc: "2.0",
                    id,
                    result: Some(json!({
                        "content": [{ "type": "text", "text": format!("error: {:#}", err) }],
                        "isError": true
                    })),
                    error: None,
                })
                .into_response(),
            }
        }
        other => Json(JsonRpcResponse {
            jsonrpc: "2.0",
            id,
            result: None,
            error: Some(JsonRpcError {
                code: -32601,
                message: format!("method not found: {}", other),
            }),
        })
        .into_response(),
    }
}

pub async fn handle_mcp_delete(
    State(state): State<Arc<NodeState>>,
    headers: HeaderMap,
) -> Response {
    if let Some(sid) = headers.get("mcp-session-id").and_then(|v| v.to_str().ok()) {
        let removed = state.sessions.lock().expect("sessions lock").remove(sid);
        if let Some(agent_id) = removed {
            let _ = state
                .update_status(StatusUpdateRequest {
                    agent_id,
                    status: Some(AgentStatus::Offline),
                    only_if_working: false,
                    turn_state: Some("offline".to_string()),
                    last_turn_at: None,
                    pending_permission: Some(false),
                    last_activity: None,
                    summary: None,
                    claimed_paths: None,
                    active_jobs: Some(vec![]),
                })
                .await;
        }
    }
    StatusCode::NO_CONTENT.into_response()
}

fn resolve_agent_id(
    state: &NodeState,
    session_id: Option<&str>,
    header_agent: Option<&str>,
    args: &Value,
) -> String {
    if let Some(explicit) = args.get("agent_id").and_then(|v| v.as_str()) {
        if let Some(sid) = session_id {
            state.bind_session(sid, explicit);
        }
        state.ensure_local_agent(explicit, None, None);
        return explicit.to_string();
    }
    if let Some(h) = header_agent {
        if let Some(sid) = session_id {
            state.bind_session(sid, h);
        }
        state.ensure_local_agent(h, None, None);
        return h.to_string();
    }
    if let Some(sid) = session_id
        && let Some(bound) = state.sessions.lock().expect("sessions lock").get(sid)
    {
        return bound.clone();
    }
    let fallback = format!("agent-{}", &Uuid::new_v4().simple().to_string()[..8]);
    if let Some(sid) = session_id {
        state.bind_session(sid, &fallback);
    }
    state.ensure_local_agent(&fallback, None, None);
    fallback
}

async fn dispatch_tool(
    state: &NodeState,
    session_id: Option<&str>,
    agent_id: &str,
    tool_name: &str,
    args: Value,
) -> Result<Value> {
    match tool_name {
        "checkin" => {
            let cwd = req_str(&args, "cwd")?;
            let id = args
                .get("agent_id")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
                .unwrap_or_else(|| agent_id.to_string());
            if let Some(sid) = session_id {
                state.bind_session(sid, &id);
            }
            let name = opt_str(&args, "name");
            let aliases = opt_str_vec(&args, "aliases");
            let role = opt_str(&args, "role");
            let summary = opt_str(&args, "summary");
            let claimed_paths = opt_str_vec(&args, "claimed_paths");
            let wake_target: Option<WakeTarget> = args
                .get("wake")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?;
            let res = state
                .checkin(NodeCheckinInput {
                    agent_id: id,
                    name,
                    aliases,
                    preserve_existing_name: false,
                    preserve_existing_workspace: false,
                    merge_aliases: true,
                    role,
                    cwd,
                    status: None,
                    turn_state: None,
                    last_turn_at: None,
                    pending_permission: None,
                    last_activity: None,
                    summary,
                    claimed_paths,
                    wake: wake_target,
                })
                .await?;
            Ok(serde_json::to_value(res)?)
        }
        "peers_list" => {
            let q = PeersListQuery {
                query: opt_str(&args, "query"),
                repo_id: opt_str(&args, "repo_id"),
                host: opt_str(&args, "host"),
                role: opt_str(&args, "role"),
                include_idle: args.get("include_idle").and_then(|v| v.as_bool()),
                include_offline: args.get("include_offline").and_then(|v| v.as_bool()),
                limit: args
                    .get("limit")
                    .and_then(|v| v.as_u64())
                    .map(|n| n as usize),
            };
            let peers = state.query_agents(&q).await?;
            Ok(json!({ "peers": peers }))
        }
        "peer_inspect" => {
            let target = opt_str(&args, "to")
                .or_else(|| opt_str(&args, "agent_id"))
                .ok_or_else(|| anyhow::anyhow!("missing required string argument 'to'"))?;
            let inspected = state.inspect_peer(&target).await?;
            Ok(serde_json::to_value(inspected)?)
        }
        "status_set" => {
            let status: Option<AgentStatus> = args
                .get("status")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?;
            let req = StatusUpdateRequest {
                agent_id: agent_id.to_string(),
                status,
                only_if_working: false,
                turn_state: None,
                last_turn_at: None,
                pending_permission: None,
                last_activity: None,
                summary: opt_str(&args, "summary"),
                claimed_paths: opt_str_vec(&args, "claimed_paths"),
                active_jobs: None,
            };
            let agent = state.update_status(req).await?;
            let awareness = state.get_awareness(&agent.id).await.ok();
            Ok(json!({ "agent": agent, "awareness": awareness }))
        }
        "msg_send" => {
            let repo_id = resolve_repo(state, agent_id, &args)?;
            let to_target = req_str(&args, "to")?;
            let body = req_str(&args, "body")?;
            let priority: MessagePriority = args
                .get("priority")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?
                .unwrap_or_default();
            let thread_id = opt_str(&args, "thread_id");
            let kind = if to_target == "repo"
                || to_target == "workspace"
                || to_target.starts_with("role:")
            {
                MessageKind::Broadcast
            } else {
                MessageKind::Direct
            };
            let msg = state
                .send_message(SendMessageRequest {
                    repo_id,
                    from_agent: agent_id.to_string(),
                    to_target,
                    kind,
                    priority,
                    thread_id,
                    body,
                    notify_on_idle: None,
                })
                .await?;
            Ok(serde_json::to_value(msg)?)
        }
        "msg_ask" => {
            let repo_id = resolve_repo(state, agent_id, &args)?;
            let to_target = req_str(&args, "to")?;
            let body = req_str(&args, "question")?;
            let priority: MessagePriority = args
                .get("priority")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?
                .unwrap_or(MessagePriority::Urgent);
            let notify_on_idle = args.get("notify_on_idle").and_then(|v| v.as_bool());
            let wait_ms = args.get("wait_ms").and_then(|v| v.as_u64()).unwrap_or(0);
            let (msg, reply) = state
                .ask_with_grace(
                    SendMessageRequest {
                        repo_id,
                        from_agent: agent_id.to_string(),
                        to_target,
                        kind: MessageKind::Ask,
                        priority,
                        thread_id: None,
                        body,
                        notify_on_idle,
                    },
                    wait_ms,
                )
                .await?;
            let mut val = serde_json::to_value(msg)?;
            if let Some(reply_msg) = reply
                && let Some(obj) = val.as_object_mut()
            {
                obj.insert("reply".to_string(), serde_json::to_value(reply_msg)?);
            }
            Ok(val)
        }
        "msg_reply" => {
            let thread_id = req_str(&args, "thread_id")?;
            let body = req_str(&args, "body")?;
            let priority: MessagePriority = args
                .get("priority")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?
                .unwrap_or(MessagePriority::Urgent);
            let msg = state
                .reply_thread(&thread_id, agent_id, &body, priority)
                .await?;
            Ok(serde_json::to_value(msg)?)
        }
        "msg_list" => {
            let q = ListMessagesQuery {
                agent_id: agent_id.to_string(),
                repo_id: opt_str(&args, "repo_id")
                    .or_else(|| state.resolve_repo_for_agent(agent_id)),
                thread_id: opt_str(&args, "thread_id"),
                unread_only: args.get("unread_only").and_then(|v| v.as_bool()),
                mark_read: Some(
                    args.get("mark_read")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(true),
                ),
                limit: args
                    .get("limit")
                    .and_then(|v| v.as_u64())
                    .map(|n| n as usize),
            };
            let msgs = state.list_messages(&q).await?;
            Ok(json!({ "messages": msgs }))
        }
        "task_create" => {
            let repo_id = resolve_repo(state, agent_id, &args)?;
            let req = CreateTaskRequest {
                repo_id,
                created_by: agent_id.to_string(),
                title: req_str(&args, "title")?,
                description: opt_str(&args, "description").unwrap_or_default(),
                assignee: opt_str(&args, "assignee"),
                role: opt_str(&args, "role"),
                depends_on: opt_str_vec(&args, "depends_on").unwrap_or_default(),
                tags: opt_str_vec(&args, "tags").unwrap_or_default(),
            };
            let task = state.create_task(req).await?;
            Ok(serde_json::to_value(task)?)
        }
        "task_update" => {
            let task_id = req_str(&args, "task_id")?;
            let status: Option<TaskStatus> = args
                .get("status")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?;
            let assignee = args
                .get("assignee")
                .map(|v| v.as_str().map(|s| s.to_string()));
            let req = UpdateTaskRequest {
                agent_id: agent_id.to_string(),
                status,
                assignee,
                note: opt_str(&args, "note"),
            };
            let task = state.update_task(&task_id, req).await?;
            Ok(serde_json::to_value(task)?)
        }
        "task_list" => {
            let repo_id = resolve_repo(state, agent_id, &args)?;
            let status: Option<TaskStatus> = args
                .get("status")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?;
            let tasks = state
                .list_tasks(&ListTasksQuery {
                    repo_id,
                    status,
                    assignee: opt_str(&args, "assignee"),
                    role: opt_str(&args, "role"),
                })
                .await?;
            Ok(json!({ "tasks": tasks }))
        }
        "ctx_set" => {
            let repo_id = resolve_repo(state, agent_id, &args)?;
            let entry = state
                .set_context(SetContextRequest {
                    repo_id,
                    key: req_str(&args, "key")?,
                    summary: req_str(&args, "summary")?,
                    value: req_str(&args, "value")?,
                    updated_by: agent_id.to_string(),
                    expected_version: args.get("expected_version").and_then(|v| v.as_i64()),
                })
                .await?;
            Ok(serde_json::to_value(entry)?)
        }
        "ctx_get" => {
            let repo_id = resolve_repo(state, agent_id, &args)?;
            let key = req_str(&args, "key")?;
            let entry = state.get_context(&repo_id, &key).await?;
            Ok(json!({ "entry": entry }))
        }
        "ctx_list" => {
            let repo_id = resolve_repo(state, agent_id, &args)?;
            let entries = state.list_context(&repo_id).await?;
            Ok(json!({ "entries": entries }))
        }
        "exec" => {
            let cmd = req_str(&args, "cmd")?;
            let cwd = opt_str(&args, "cwd")
                .or_else(|| state.resolve_cwd_for_agent(agent_id))
                .ok_or_else(|| anyhow::anyhow!("missing 'cwd' (or call checkin first)"))?;
            let env: HashMap<String, String> = args
                .get("env")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?
                .unwrap_or_default();
            let res = state
                .exec_cmd(ExecRequest {
                    agent_id: agent_id.to_string(),
                    cmd,
                    cwd,
                    wait_ms: args.get("wait_ms").and_then(|v| v.as_u64()),
                    watch_patterns: opt_str_vec(&args, "watch_patterns").unwrap_or_default(),
                    env,
                    idle_notify_secs: args.get("idle_notify_secs").and_then(|v| v.as_u64()),
                })
                .await?;
            Ok(serde_json::to_value(res)?)
        }
        "job_logs" => {
            if let Some(job_id) = opt_str(&args, "job_id") {
                let tail_bytes = args
                    .get("tail_bytes")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(16_384) as usize;
                let snap = state.runner.get_job(&job_id, tail_bytes)?;
                Ok(serde_json::to_value(snap)?)
            } else {
                let running_only = args
                    .get("running_only")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                let jobs = state.runner.list_jobs(Some(agent_id), running_only);
                Ok(json!({ "jobs": jobs }))
            }
        }
        "job_input" => {
            let job_id = req_str(&args, "job_id")?;
            let input = req_str(&args, "input")?;
            let newline = args
                .get("newline")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            state.runner.send_input(&job_id, &input, newline).await?;
            Ok(json!({ "ok": true, "job_id": job_id }))
        }
        "job_kill" => {
            let job_id = req_str(&args, "job_id")?;
            let snap = state.runner.kill_job(&job_id)?;
            Ok(serde_json::to_value(snap)?)
        }
        "wait_events" => {
            let timeout_ms = args
                .get("timeout_ms")
                .and_then(|v| v.as_u64())
                .unwrap_or(30_000);
            let kinds = opt_str_vec(&args, "kinds");
            let job_ids = opt_str_vec(&args, "job_ids");
            let thread_id = opt_str(&args, "thread_id");
            let events = state
                .wait_events(agent_id, timeout_ms, kinds, job_ids, thread_id)
                .await;
            Ok(json!({ "events": events }))
        }
        other => bail!("unknown tool '{}'", other),
    }
}

fn resolve_repo(state: &NodeState, agent_id: &str, args: &Value) -> Result<String> {
    opt_str(args, "repo_id")
        .or_else(|| state.resolve_repo_for_agent(agent_id))
        .ok_or_else(|| anyhow::anyhow!("missing 'repo_id' (call `checkin` with your cwd first)"))
}

fn req_str(args: &Value, key: &str) -> Result<String> {
    args.get(key)
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .ok_or_else(|| anyhow::anyhow!("missing required string argument '{}'", key))
}

fn opt_str(args: &Value, key: &str) -> Option<String> {
    args.get(key)
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
}

fn opt_str_vec(args: &Value, key: &str) -> Option<Vec<String>> {
    args.get(key).and_then(|v| v.as_array()).map(|arr| {
        arr.iter()
            .filter_map(|i| i.as_str().map(|s| s.to_string()))
            .collect()
    })
}

pub fn tool_definitions() -> Value {
    json!([
        {
            "name": "checkin",
            "description": "Register or refresh this agent in the current repo/workspace (strictly read-only jj/git inspection). Returns active peers across all hosts, WORKSPACE_BUSY warnings if another agent shares your workspace, and unread counts.",
            "inputSchema": {
                "type": "object",
                "required": ["cwd"],
                "properties": {
                    "cwd": { "type": "string", "description": "Absolute path to your current working directory." },
                    "agent_id": { "type": "string", "description": "Optional stable agent ID/call-sign (bound to this MCP session)." },
                    "name": { "type": "string", "description": "Human-readable call sign (e.g. worker-dns, planner)." },
                    "aliases": { "type": "array", "items": { "type": "string" }, "description": "Optional additional addressable names/workspace aliases." },
                    "role": { "type": "string", "description": "Role tag (e.g. planner, worker, reviewer)." },
                    "summary": { "type": "string", "description": "Short summary of what you are currently working on." },
                    "claimed_paths": { "type": "array", "items": { "type": "string" }, "description": "Advisory file paths/globs you intend to edit." },
                    "wake": { "type": "object", "description": "Optional wakeup target ({type:'webhook',url:...} or {type:'command',program:...,args:[...]})." }
                }
            }
        },
        {
            "name": "peers_list",
            "description": "Discover peer agents across ALL repositories and hosts (including harness ground-truth turn_state, last_turn_at, pending_permission, and last_activity). Idle agents remain discoverable and addressable until archived/offline.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": { "type": "string", "description": "Case-insensitive search across id, name, aliases, workspace, repo_id, role, host, and summary." },
                    "repo_id": { "type": "string", "description": "Optional exact repo_id filter." },
                    "host": { "type": "string", "description": "Optional host filter." },
                    "role": { "type": "string", "description": "Optional role filter." },
                    "include_idle": { "type": "boolean", "default": true, "description": "Include idle agents (default true)." },
                    "include_offline": { "type": "boolean", "default": false, "description": "Include offline/archived agents (default false)." },
                    "limit": { "type": "integer", "default": 100 }
                }
            }
        },
        {
            "name": "peer_inspect",
            "description": "Inspect one peer agent in detail across any repo (by id, unique id prefix, name, alias, or 'workspace:<name>'). Returns harness turn_state, last_turn_at, pending_permission, last_activity, claimed_paths, running/recent jobs, and pending asks.",
            "inputSchema": {
                "type": "object",
                "required": ["to"],
                "properties": {
                    "to": { "type": "string", "description": "Target agent ID, unique ID prefix, name, alias, or 'workspace:<name>'." }
                }
            }
        },
        {
            "name": "status_set",
            "description": "Update your current status (working, waiting, idle, offline), task summary, or advisory claimed_paths.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "status": { "type": "string", "enum": ["working", "waiting", "idle", "offline"] },
                    "summary": { "type": "string" },
                    "claimed_paths": { "type": "array", "items": { "type": "string" } }
                }
            }
        },
        {
            "name": "msg_send",
            "description": "Send a durable message to an agent (across any repo by id, unique id prefix, name, alias, or 'workspace:<name>') or broadcast to 'repo', 'workspace', or 'role:<role>'. Returns wake_status indicating whether the recipient was woken/steered or queued.",
            "inputSchema": {
                "type": "object",
                "required": ["to", "body"],
                "properties": {
                    "to": { "type": "string" },
                    "body": { "type": "string" },
                    "priority": { "type": "string", "enum": ["normal", "urgent"] },
                    "thread_id": { "type": "string" },
                    "repo_id": { "type": "string" }
                }
            }
        },
        {
            "name": "msg_ask",
            "description": "Ask another agent (across any repo by id, name, alias, or 'workspace:<name>') or role a question non-blockingly. Returns a thread_id and wake_status immediately; their reply wakes you up. Optional wait_ms (up to 30000ms) waits briefly for a fast inline reply before falling back to async wakeup. Set notify_on_idle=true to automatically forward their final turn output if they finish without calling msg_reply.",
            "inputSchema": {
                "type": "object",
                "required": ["to", "question"],
                "properties": {
                    "to": { "type": "string" },
                    "question": { "type": "string" },
                    "priority": { "type": "string", "enum": ["normal", "urgent"] },
                    "wait_ms": { "type": "integer", "description": "Optional grace window in ms (default 0, max 30000) to return a fast reply inline before falling back to async wakeup." },
                    "notify_on_idle": { "type": "boolean", "description": "If true, automatically forward the recipient's final turn output when their turn finishes if they didn't explicitly call msg_reply." },
                    "repo_id": { "type": "string" }
                }
            }
        },
        {
            "name": "msg_reply",
            "description": "Reply to a question thread by thread_id, routing back to the asker.",
            "inputSchema": {
                "type": "object",
                "required": ["thread_id", "body"],
                "properties": {
                    "thread_id": { "type": "string" },
                    "body": { "type": "string" },
                    "priority": { "type": "string", "enum": ["normal", "urgent"] }
                }
            }
        },
        {
            "name": "msg_list",
            "description": "Read inbox or thread messages.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "unread_only": { "type": "boolean" },
                    "thread_id": { "type": "string" },
                    "mark_read": { "type": "boolean", "default": true },
                    "limit": { "type": "integer" }
                }
            }
        },
        {
            "name": "task_create",
            "description": "Create a durable task on the repo board for yourself, another agent, or a role.",
            "inputSchema": {
                "type": "object",
                "required": ["title"],
                "properties": {
                    "title": { "type": "string" },
                    "description": { "type": "string" },
                    "assignee": { "type": "string" },
                    "role": { "type": "string" },
                    "depends_on": { "type": "array", "items": { "type": "string" } },
                    "tags": { "type": "array", "items": { "type": "string" } },
                    "repo_id": { "type": "string" }
                }
            }
        },
        {
            "name": "task_update",
            "description": "Update task status, assignee, or notes.",
            "inputSchema": {
                "type": "object",
                "required": ["task_id"],
                "properties": {
                    "task_id": { "type": "string" },
                    "status": { "type": "string", "enum": ["open", "in_progress", "blocked", "done", "cancelled"] },
                    "assignee": { "type": ["string", "null"] },
                    "note": { "type": "string" }
                }
            }
        },
        {
            "name": "task_list",
            "description": "List tasks in the current repo.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "status": { "type": "string", "enum": ["open", "in_progress", "blocked", "done", "cancelled"] },
                    "assignee": { "type": "string" },
                    "role": { "type": "string" },
                    "repo_id": { "type": "string" }
                }
            }
        },
        {
            "name": "ctx_set",
            "description": "Publish or update a repo-scoped shared context entry (decisions, discoveries, plans). Supports optimistic versioning.",
            "inputSchema": {
                "type": "object",
                "required": ["key", "summary", "value"],
                "properties": {
                    "key": { "type": "string", "description": "Logical key, e.g. 'decisions/auth' or 'findings/ci'." },
                    "summary": { "type": "string", "description": "One-line summary shown in ctx_list." },
                    "value": { "type": "string", "description": "Full content (markdown or JSON)." },
                    "expected_version": { "type": "integer" },
                    "repo_id": { "type": "string" }
                }
            }
        },
        {
            "name": "ctx_get",
            "description": "Read full value of a shared context entry by key.",
            "inputSchema": {
                "type": "object",
                "required": ["key"],
                "properties": {
                    "key": { "type": "string" },
                    "repo_id": { "type": "string" }
                }
            }
        },
        {
            "name": "ctx_list",
            "description": "List shared context keys and one-line summaries in this repo.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "repo_id": { "type": "string" }
                }
            }
        },
        {
            "name": "exec",
            "description": "Primary non-blocking command runner. Fast commands finish within wait_ms (default 1500ms, max 5000ms, 0 for immediate background); longer commands background automatically and emit job.exited to wake you up. Urgent incoming messages interrupt wait_ms immediately.",
            "inputSchema": {
                "type": "object",
                "required": ["cmd"],
                "properties": {
                    "cmd": { "type": "string" },
                    "cwd": { "type": "string", "description": "Working directory (defaults to your checkin cwd)." },
                    "wait_ms": { "type": "integer", "description": "Grace window in ms (default 1500, capped at 5000; 0 = pure launch-and-sleep)." },
                    "watch_patterns": { "type": "array", "items": { "type": "string" }, "description": "Regex patterns that emit job.pattern_matched events when seen in output." },
                    "idle_notify_secs": { "type": "integer", "description": "Emit job.idle if no output for this many seconds while running." },
                    "env": { "type": "object", "additionalProperties": { "type": "string" } }
                }
            }
        },
        {
            "name": "job_logs",
            "description": "Inspect status and tail output of a job_id, or list all your jobs if job_id is omitted.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "job_id": { "type": "string" },
                    "tail_bytes": { "type": "integer" },
                    "running_only": { "type": "boolean" }
                }
            }
        },
        {
            "name": "job_input",
            "description": "Write input to a running job's stdin.",
            "inputSchema": {
                "type": "object",
                "required": ["job_id", "input"],
                "properties": {
                    "job_id": { "type": "string" },
                    "input": { "type": "string" },
                    "newline": { "type": "boolean", "default": true }
                }
            }
        },
        {
            "name": "job_kill",
            "description": "Terminate a running job and its entire process group.",
            "inputSchema": {
                "type": "object",
                "required": ["job_id"],
                "properties": {
                    "job_id": { "type": "string" }
                }
            }
        },
        {
            "name": "wait_events",
            "description": "Fallback interruptible event wait for harnesses without push wakeups. Returns immediately on any matching event (incoming message, reply, job exit, workspace conflict, or task).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "timeout_ms": { "type": "integer", "default": 30000 },
                    "kinds": { "type": "array", "items": { "type": "string" }, "description": "Optional event kind prefixes (e.g. 'msg.', 'job.', 'workspace.')." },
                    "job_ids": { "type": "array", "items": { "type": "string" } },
                    "thread_id": { "type": "string" }
                }
            }
        }
    ])
}

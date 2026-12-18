use crate::model::{
    AgentStatus, CreateTaskRequest, ExecRequest, ListMessagesQuery, ListTasksQuery, MessageKind,
    MessagePriority, PeersListQuery, SendMessageRequest, SetContextRequest, Target, TaskStatus,
    UpdateTaskRequest, WakeTarget,
};
use crate::node::{NodePeerSetInput, NodeState};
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
                    "instructions": "Call `peer_set` with your `cwd`, a persistent single-word personal `name` (e.g. `milo`, `nora`, `soren`, `clio`, `juno`), your current `role`, and `summary` so peers can reference you cleanly even if your role changes. Use `job_act` as your primary command runner so long commands never block incoming messages, and use `peer_observe` / `conversation_act` (supporting DMs, comma-separated group chats like `nora,soren`, and broadcasts) for all peer coordination."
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
        if let Some(agent_id) = removed
            && state.get_agent(&agent_id).await.ok().flatten().is_some()
        {
            let _ = state
                .peer_set(NodePeerSetInput {
                    agent_id,
                    status: Some(AgentStatus::Finished),
                    ..Default::default()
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
        "peer_set" => {
            let id = args
                .get("agent_id")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
                .unwrap_or_else(|| agent_id.to_string());
            if let Some(sid) = session_id {
                state.bind_session(sid, &id);
            }
            let status: Option<AgentStatus> = args
                .get("status")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?;
            let wake: Option<WakeTarget> = args
                .get("wake")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?;
            let res = state
                .peer_set(NodePeerSetInput {
                    agent_id: id,
                    name: opt_str(&args, "name"),
                    aliases: opt_str_vec(&args, "aliases"),
                    role: opt_str(&args, "role"),
                    cwd: opt_str(&args, "cwd"),
                    status,
                    summary: opt_str(&args, "summary"),
                    claimed_paths: opt_str_vec(&args, "claimed_paths"),
                    wake,
                })
                .await?;
            Ok(serde_json::to_value(res)?)
        }
        "peer_observe" => {
            if let Some(peer) = opt_str(&args, "peer") {
                let inspected = state.inspect_peer(&peer).await?;
                return Ok(serde_json::to_value(inspected)?);
            }
            let q = PeersListQuery {
                query: opt_str(&args, "query"),
                repo_id: opt_str(&args, "repo_id"),
                host: opt_str(&args, "host"),
                role: opt_str(&args, "role"),
                include_ready: args
                    .get("include_ready")
                    .or_else(|| args.get("include_idle"))
                    .and_then(|v| v.as_bool()),
                include_finished: args
                    .get("include_finished")
                    .or_else(|| args.get("include_offline"))
                    .and_then(|v| v.as_bool()),
                limit: args
                    .get("limit")
                    .and_then(|v| v.as_u64())
                    .map(|n| n as usize),
            };
            let peers = state.query_agents(&q).await?;
            Ok(json!({ "peers": peers }))
        }
        "conversation_act" => {
            let body = req_str(&args, "body")?;
            let to = opt_target(&args, "to");
            let thread_id = opt_str(&args, "thread_id");
            let expect_reply = args
                .get("expect_reply")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let wait_ms = args.get("wait_ms").and_then(|v| v.as_u64()).unwrap_or(0);
            let notify_on_idle = args.get("notify_on_idle").and_then(|v| v.as_bool());
            let explicit_priority: Option<MessagePriority> = args
                .get("priority")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?;

            // Replying to an existing thread (thread_id provided without `to`).
            if let Some(ref tid) = thread_id
                && to.is_none()
            {
                let priority = explicit_priority.unwrap_or(MessagePriority::Urgent);
                let msg = state.reply_thread(tid, agent_id, &body, priority).await?;
                return Ok(serde_json::to_value(msg)?);
            }

            let to_target = to.ok_or_else(|| {
                anyhow::anyhow!(
                    "conversation_act requires 'to' (peer/workspace/broadcast) or 'thread_id' (to reply)"
                )
            })?;
            let repo_id = resolve_repo(state, agent_id, &args)?;
            let is_ask = expect_reply || wait_ms > 0 || notify_on_idle.unwrap_or(false);
            if is_ask {
                let priority = explicit_priority.unwrap_or(MessagePriority::Urgent);
                let (msg, reply) = state
                    .ask_with_grace(
                        SendMessageRequest {
                            repo_id,
                            from_agent: agent_id.to_string(),
                            to_target,
                            kind: MessageKind::Ask,
                            priority,
                            thread_id,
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
                return Ok(val);
            }

            let target = Target::parse(&to_target);
            let kind = if target.is_broadcast() {
                MessageKind::Broadcast
            } else {
                MessageKind::Direct
            };
            let priority = explicit_priority.unwrap_or_default();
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
        "conversation_observe" => {
            let q = ListMessagesQuery {
                agent_id: agent_id.to_string(),
                repo_id: opt_str(&args, "repo_id")
                    .or_else(|| state.resolve_repo_for_agent(agent_id)),
                thread_id: opt_str(&args, "thread_id"),
                all: args.get("all").and_then(|v| v.as_bool()),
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
        "task_set" => {
            if let Some(task_id) = opt_str(&args, "task_id") {
                let status: Option<TaskStatus> = args
                    .get("status")
                    .cloned()
                    .map(serde_json::from_value)
                    .transpose()?;
                let assignee = args
                    .get("assignee")
                    .map(|v| v.as_str().map(|s| s.to_string()));
                let role = args.get("role").map(|v| v.as_str().map(|s| s.to_string()));
                let req = UpdateTaskRequest {
                    agent_id: agent_id.to_string(),
                    title: opt_str(&args, "title"),
                    description: opt_str(&args, "description"),
                    status,
                    assignee,
                    role,
                    note: opt_str(&args, "note"),
                };
                let task = state.update_task(&task_id, req).await?;
                return Ok(serde_json::to_value(task)?);
            }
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
        "task_observe" => {
            let repo_id = resolve_repo(state, agent_id, &args)?;
            let status: Option<TaskStatus> = args
                .get("status")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?;
            let task_id = opt_str(&args, "task_id");
            let tasks = state
                .list_tasks(&ListTasksQuery {
                    repo_id,
                    task_id: task_id.clone(),
                    status,
                    assignee: opt_str(&args, "assignee"),
                    role: opt_str(&args, "role"),
                })
                .await?;
            if task_id.is_some() {
                let task = tasks.first().cloned();
                Ok(json!({ "task": task, "tasks": tasks }))
            } else {
                Ok(json!({ "tasks": tasks }))
            }
        }
        "context_set" => {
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
        "context_observe" => {
            let repo_id = resolve_repo(state, agent_id, &args)?;
            if let Some(key) = opt_str(&args, "key") {
                let entry = state.get_context(&repo_id, &key).await?;
                Ok(json!({ "entry": entry }))
            } else {
                let entries = state.list_context(&repo_id).await?;
                Ok(json!({ "entries": entries }))
            }
        }
        "job_act" => {
            if let Some(cmd) = opt_str(&args, "cmd") {
                let cwd = opt_str(&args, "cwd")
                    .or_else(|| state.resolve_cwd_for_agent(agent_id))
                    .ok_or_else(|| anyhow::anyhow!("missing 'cwd' (or call peer_set first)"))?;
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
                return Ok(serde_json::to_value(res)?);
            }
            let job_id = req_str(&args, "job_id")?;
            if args.get("kill").and_then(|v| v.as_bool()).unwrap_or(false) {
                let snap = state.runner.kill_job(&job_id)?;
                return Ok(serde_json::to_value(snap)?);
            }
            if let Some(input) = opt_str(&args, "input") {
                let newline = args
                    .get("newline")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(true);
                state.runner.send_input(&job_id, &input, newline).await?;
                return Ok(json!({ "ok": true, "job_id": job_id }));
            }
            bail!("job_act requires 'cmd' to start a job, or 'job_id' with 'input' or 'kill: true'")
        }
        "job_observe" => {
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
        .ok_or_else(|| anyhow::anyhow!("missing 'repo_id' (call `peer_set` with your cwd first)"))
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

fn opt_target(args: &Value, key: &str) -> Option<String> {
    match args.get(key)? {
        Value::String(s) => {
            let t = s.trim();
            if t.is_empty() {
                None
            } else {
                Some(t.to_string())
            }
        }
        Value::Array(arr) => {
            let joined: Vec<&str> = arr
                .iter()
                .filter_map(|v| v.as_str().map(str::trim))
                .filter(|s| !s.is_empty())
                .collect();
            if joined.is_empty() {
                None
            } else {
                Some(joined.join(","))
            }
        }
        _ => None,
    }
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
            "name": "peer_set",
            "description": "Register or update your presence in Relay (check-in, persistent name, mutable role, status, summary, claimed_paths, or workspace cwd). Pick a persistent single-word personal `name` (e.g. `milo`, `nora`, `soren`, `clio`, `juno` — check `peer_observe` to avoid collisions) and keep it even if your `role` or repo changes. Passing `cwd` inspects jj/git strictly read-only and returns repo peers, WORKSPACE_BUSY warnings, and unread counts.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "cwd": { "type": "string", "description": "Absolute path to your working directory (inspects jj/git strictly read-only; omit to keep your current workspace)." },
                    "agent_id": { "type": "string", "description": "Optional stable agent ID (normally bound automatically by your session)." },
                    "name": { "type": "string", "description": "Persistent single-word personal name (e.g. `milo`, `nora`, `soren`, `clio`, `juno`) kept across role changes." },
                    "aliases": { "type": "array", "items": { "type": "string" }, "description": "Optional additional addressable aliases." },
                    "role": { "type": "string", "description": "Mutable role tag describing your current hat (e.g. coordinator, worker, hands, reviewer, scout)." },
                    "status": { "type": "string", "enum": ["active", "blocked", "ready", "finished"], "description": "Agent lifecycle status: `active` (working/editing), `blocked` (waiting on job/peer/CI/human), `ready` (standing by for work), `finished` (retired/done — persists across turn end until a new turn starts)." },
                    "summary": { "type": "string", "description": "Short one-line summary of what you are currently working on." },
                    "claimed_paths": { "type": "array", "items": { "type": "string" }, "description": "Advisory file paths/globs you intend to edit." },
                    "wake": { "type": "object", "description": "Optional wakeup target ({type:'webhook',url:...} or {type:'command',program:...,args:[...]})." }
                }
            }
        },
        {
            "name": "peer_observe",
            "description": "Discover peer agents across all repositories and hosts, or inspect one peer in detail. Omit `peer` to list/search peers (including harness turn_state, last_turn_at, pending_permission, provider, model, mode_id, and last_activity); pass `peer` (ID, unique prefix, name, alias, or `workspace:<name>`) for full detail including claimed_paths, running/recent jobs, and pending asks.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "peer": { "type": "string", "description": "Inspect one specific peer by ID, unique ID prefix, name, alias, or `workspace:<name>`." },
                    "query": { "type": "string", "description": "Case-insensitive search across id, name, aliases, workspace, repo_id, role, host, provider, model, and summary." },
                    "repo_id": { "type": "string", "description": "Optional exact repo_id filter." },
                    "host": { "type": "string", "description": "Optional host filter." },
                    "role": { "type": "string", "description": "Optional role filter." },
                    "include_ready": { "type": "boolean", "description": "Include ready (standing-by) agents (default true)." },
                    "include_finished": { "type": "boolean", "description": "Include finished/archived agents (default false)." },
                    "limit": { "type": "integer", "description": "Max peers to return." }
                }
            }
        },
        {
            "name": "conversation_act",
            "description": "Send a DM, group chat, ask, broadcast, or thread reply. Provide `to` (peer name/ID/prefix/alias/`workspace:<name>`, comma-separated group list like `nora,soren` which auto-creates a shared `thread_id`, or broadcast `repo`/`workspace`/`role:<role>`) and `body`. Set `expect_reply=true`, `wait_ms` (up to 30000ms), or `notify_on_idle=true` to ask with wakeup semantics. Provide `thread_id` without `to` to reply to all other participants in that thread.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "to": { "type": "string", "description": "Target peer (name, ID, unique prefix, alias, `workspace:<name>`), comma-separated group chat (`nora,soren`), or broadcast (`repo`, `workspace`, `role:<role>`). Omit when replying to `thread_id`." },
                    "thread_id": { "type": "string", "description": "Existing thread_id to reply on (omit `to` to route automatically to all other thread participants)." },
                    "body": { "type": "string", "description": "Message, question, or reply content." },
                    "expect_reply": { "type": "boolean", "description": "Mark as an ask expecting a reply on a tracked thread_id." },
                    "wait_ms": { "type": "integer", "description": "Optional grace window in ms (up to 30000) to wait inline for a fast reply before falling back to async wakeup (implies expect_reply)." },
                    "notify_on_idle": { "type": "boolean", "description": "Automatically forward the recipient's final turn output if they finish without explicitly replying (implies expect_reply)." },
                    "priority": { "type": "string", "enum": ["normal", "urgent"], "description": "Delivery priority (defaults to `normal` for messages, `urgent` for asks/replies)." },
                    "repo_id": { "type": "string", "description": "Optional repo_id override." }
                },
                "required": ["body"]
            }
        },
        {
            "name": "conversation_observe",
            "description": "Read inbox, thread, or repo-wide conversation history.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "thread_id": { "type": "string", "description": "Read all messages in a specific thread." },
                    "all": { "type": "boolean", "description": "When true, return all messages in the repo (or across repos if no repo_id) rather than only your inbox." },
                    "unread_only": { "type": "boolean", "description": "Return only unread messages in your inbox." },
                    "mark_read": { "type": "boolean", "description": "Mark returned messages as read for you (default true)." },
                    "limit": { "type": "integer", "description": "Maximum messages to return (default 50, max 500)." },
                    "repo_id": { "type": "string", "description": "Optional repo_id filter." }
                }
            }
        },
        {
            "name": "task_set",
            "description": "Create or update a durable task on the repo board. Omit `task_id` to create a new task (requires `title`); pass `task_id` to update its status, assignee, role, title, description, or append a note.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "task_id": { "type": "string", "description": "Existing task ID to update. Omit to create a new task." },
                    "title": { "type": "string", "description": "Task title (required when creating)." },
                    "description": { "type": "string", "description": "Task description." },
                    "status": { "type": "string", "enum": ["open", "in_progress", "blocked", "done", "cancelled"] },
                    "assignee": { "type": ["string", "null"], "description": "Assigned peer handle/ID (pass null on update to unassign)." },
                    "role": { "type": ["string", "null"], "description": "Role tag for unassigned queue routing." },
                    "depends_on": { "type": "array", "items": { "type": "string" }, "description": "Task IDs this task depends on (creation only)." },
                    "tags": { "type": "array", "items": { "type": "string" }, "description": "Tags (creation only)." },
                    "note": { "type": "string", "description": "Progress note to append when updating." },
                    "repo_id": { "type": "string", "description": "Optional repo_id override." }
                }
            }
        },
        {
            "name": "task_observe",
            "description": "List tasks on the repo board or inspect a single task by `task_id`.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "task_id": { "type": "string", "description": "Optional specific task ID to inspect." },
                    "status": { "type": "string", "enum": ["open", "in_progress", "blocked", "done", "cancelled"] },
                    "assignee": { "type": "string" },
                    "role": { "type": "string" },
                    "repo_id": { "type": "string" }
                }
            }
        },
        {
            "name": "context_set",
            "description": "Publish or update a repo-scoped shared context entry (decisions, discoveries, plans). Supports optimistic concurrency via `expected_version`.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "key": { "type": "string", "description": "Logical key, e.g. 'decisions/auth' or 'findings/ci'." },
                    "summary": { "type": "string", "description": "One-line summary shown when listing context." },
                    "value": { "type": "string", "description": "Full content (markdown or JSON)." },
                    "expected_version": { "type": "integer" },
                    "repo_id": { "type": "string" }
                },
                "required": ["key", "summary", "value"]
            }
        },
        {
            "name": "context_observe",
            "description": "List shared context summaries in this repo (omit `key`), or read the full content of one entry (provide `key`).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "key": { "type": "string", "description": "Specific key to read in full. Omit to list all keys and summaries." },
                    "repo_id": { "type": "string" }
                }
            }
        },
        {
            "name": "job_act",
            "description": "Primary non-blocking command runner and job controller. Pass `cmd` to run a shell command (fast commands return inline within `wait_ms`, default 1500ms / max 5000ms / 0 for immediate background; longer commands background automatically and emit `job.exited` to wake you up). Or pass `job_id` with `input` to write to stdin, or `kill: true` to terminate the job and its process group.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "cmd": { "type": "string", "description": "Shell command to run." },
                    "cwd": { "type": "string", "description": "Working directory (defaults to your checked-in cwd)." },
                    "wait_ms": { "type": "integer", "description": "Grace window in ms (default 1500, capped at 5000; 0 = pure launch-and-sleep)." },
                    "watch_patterns": { "type": "array", "items": { "type": "string" }, "description": "Regex patterns that emit `job.pattern_matched` events when seen in output." },
                    "idle_notify_secs": { "type": "integer", "description": "Emit `job.idle` if no output for this many seconds while running." },
                    "env": { "type": "object", "additionalProperties": { "type": "string" } },
                    "job_id": { "type": "string", "description": "Existing job ID to control (when sending `input` or `kill: true`)." },
                    "input": { "type": "string", "description": "Text to write to a running job's stdin." },
                    "newline": { "type": "boolean", "description": "Append newline after `input` (default true)." },
                    "kill": { "type": "boolean", "description": "Set true to terminate `job_id` and its process group." }
                }
            }
        },
        {
            "name": "job_observe",
            "description": "Inspect status and tail output of a specific `job_id`, or list your jobs when `job_id` is omitted.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "job_id": { "type": "string", "description": "Specific job ID to inspect. Omit to list jobs." },
                    "running_only": { "type": "boolean", "description": "Only list currently running jobs (when `job_id` is omitted)." },
                    "tail_bytes": { "type": "integer", "description": "Maximum tail bytes of output to return (default 16384)." }
                }
            }
        },
        {
            "name": "wait_events",
            "description": "Fallback interruptible event wait for harnesses without push wakeups. Returns immediately on any matching event (incoming message, reply, job exit, workspace conflict, or task).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "timeout_ms": { "type": "integer" },
                    "kinds": { "type": "array", "items": { "type": "string" }, "description": "Optional event kind prefixes (e.g. 'msg.', 'job.', 'workspace.')." },
                    "job_ids": { "type": "array", "items": { "type": "string" } },
                    "thread_id": { "type": "string" }
                }
            }
        }
    ])
}

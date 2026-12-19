use crate::hub::HubCore;
use crate::model::{
    AgentRecord, AskWatcherRecord, ContextEntry, ContextSummary, CreateTaskRequest,
    HarnessRuntimeUpdate, HubSendMessageResult, ListMessagesQuery, ListTasksQuery, MessagePriority,
    MessageRecord, PeerSetRequest, PeerSetResponse, PeersListQuery, PendingAsk, SendMessageRequest,
    SetContextRequest, SituationalAwareness, TaskRecord, UnreadWakeup, UpdateTaskRequest,
};
use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use std::sync::Arc;

#[derive(Clone)]
pub enum HubBackend {
    Embedded(Arc<HubCore>),
    Remote {
        base_url: String,
        token: Option<String>,
        http: reqwest::Client,
    },
}

/// HTTP client for node -> hub calls. Announces the wire protocol so an incompatible hub can
/// refuse with a clear "upgrade relay" error instead of failing on a mismatched payload.
pub fn hub_http_client() -> reqwest::Client {
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(
        crate::config::PROTOCOL_HEADER,
        reqwest::header::HeaderValue::from(crate::config::PROTOCOL_VERSION),
    );
    reqwest::Client::builder()
        .default_headers(headers)
        .user_agent(concat!("relay/", env!("CARGO_PKG_VERSION")))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new())
}

/// Fail fast when a remote hub speaks a different wire protocol. An unreachable hub is not an
/// error here: the node keeps retrying, so the hub may simply start later.
pub async fn check_hub_compat(
    http: &reqwest::Client,
    base_url: &str,
    token: Option<&str>,
) -> Result<()> {
    let url = format!("{}/health", base_url.trim_end_matches('/'));
    let mut builder = http.get(&url);
    if let Some(tok) = token {
        builder = builder.bearer_auth(tok);
    }
    let Ok(resp) = builder.send().await else {
        tracing::warn!(
            "relay hub at {} is unreachable; will keep retrying",
            base_url
        );
        return Ok(());
    };
    let Ok(body) = resp.json::<serde_json::Value>().await else {
        return Ok(());
    };
    let hub_version = body
        .get("version")
        .and_then(|v| v.as_str())
        .unwrap_or("< 0.2.1");
    match body.get("protocol").and_then(|v| v.as_u64()) {
        Some(p) if p == u64::from(crate::config::PROTOCOL_VERSION) => Ok(()),
        Some(p) => bail!(
            "relay hub at {} runs relay {} (protocol {}), but this node runs relay {} (protocol {}); \
             upgrade both to the same relay release",
            base_url,
            hub_version,
            p,
            env!("CARGO_PKG_VERSION"),
            crate::config::PROTOCOL_VERSION
        ),
        None => {
            tracing::warn!(
                "relay hub at {} predates protocol versioning ({}); upgrade it to relay {}",
                base_url,
                hub_version,
                env!("CARGO_PKG_VERSION")
            );
            Ok(())
        }
    }
}

impl HubBackend {
    pub fn mode_str(&self) -> &'static str {
        match self {
            Self::Embedded(_) => "standalone",
            Self::Remote { .. } => "remote_hub",
        }
    }

    pub async fn peer_set(&self, req: PeerSetRequest) -> Result<PeerSetResponse> {
        match self {
            Self::Embedded(core) => core.peer_set(req),
            Self::Remote {
                base_url,
                token,
                http,
            } => remote_post(http, base_url, token.as_deref(), "/api/peer", &req).await,
        }
    }

    pub async fn update_harness_runtime(&self, req: HarnessRuntimeUpdate) -> Result<AgentRecord> {
        match self {
            Self::Embedded(core) => core.update_harness_runtime(req),
            Self::Remote {
                base_url,
                token,
                http,
            } => {
                remote_post(
                    http,
                    base_url,
                    token.as_deref(),
                    "/api/adapter/runtime",
                    &req,
                )
                .await
            }
        }
    }

    pub async fn list_agents(
        &self,
        repo_id: Option<&str>,
        active_only: bool,
    ) -> Result<Vec<AgentRecord>> {
        match self {
            Self::Embedded(core) => core.list_agents(repo_id, active_only),
            Self::Remote {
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
        match self {
            Self::Embedded(core) => core.query_agents(q),
            Self::Remote {
                base_url,
                token,
                http,
            } => remote_post(http, base_url, token.as_deref(), "/api/agents/query", q).await,
        }
    }

    pub async fn get_agent(&self, identifier: &str) -> Result<Option<AgentRecord>> {
        match self {
            Self::Embedded(core) => core.get_agent(identifier),
            Self::Remote {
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

    pub async fn get_awareness(&self, agent_id: &str) -> Result<SituationalAwareness> {
        match self {
            Self::Embedded(core) => core.get_awareness(agent_id),
            Self::Remote {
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

    pub async fn send_message(&self, req: SendMessageRequest) -> Result<HubSendMessageResult> {
        match self {
            Self::Embedded(core) => core.send_message(req),
            Self::Remote {
                base_url,
                token,
                http,
            } => remote_post(http, base_url, token.as_deref(), "/api/messages", &req).await,
        }
    }

    pub async fn reply_thread(
        &self,
        thread_id: &str,
        from_agent: &str,
        body: &str,
        priority: MessagePriority,
    ) -> Result<HubSendMessageResult> {
        match self {
            Self::Embedded(core) => core.reply_thread(thread_id, from_agent, body, priority),
            Self::Remote {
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
                remote_post(http, base_url, token.as_deref(), &path, &payload).await
            }
        }
    }

    pub async fn list_messages(&self, q: &ListMessagesQuery) -> Result<Vec<MessageRecord>> {
        match self {
            Self::Embedded(core) => core.list_messages(q),
            Self::Remote {
                base_url,
                token,
                http,
            } => remote_post(http, base_url, token.as_deref(), "/api/messages/query", q).await,
        }
    }

    pub async fn ack_message_wake(&self, message_id: &str, agent_id: &str) -> Result<()> {
        match self {
            Self::Embedded(core) => core.ack_message_wake(message_id, agent_id),
            Self::Remote {
                base_url,
                token,
                http,
            } => {
                let _: serde_json::Value = remote_post(
                    http,
                    base_url,
                    token.as_deref(),
                    "/api/adapter/ack-wake",
                    &serde_json::json!({ "message_id": message_id, "agent_id": agent_id }),
                )
                .await?;
                Ok(())
            }
        }
    }

    pub async fn list_recent_unread_wakeups(&self, since_secs: i64) -> Result<Vec<UnreadWakeup>> {
        match self {
            Self::Embedded(core) => core.list_recent_unread_wakeups(since_secs),
            Self::Remote {
                base_url,
                token,
                http,
            } => {
                let url = format!(
                    "{}/api/adapter/unread-wakeups?since_secs={}",
                    base_url.trim_end_matches('/'),
                    since_secs
                );
                remote_get_url(http, &url, token.as_deref()).await
            }
        }
    }

    pub async fn list_pending_asks(
        &self,
        agent_id: &str,
        since: Option<DateTime<Utc>>,
    ) -> Result<Vec<PendingAsk>> {
        match self {
            Self::Embedded(core) => core.list_pending_asks(agent_id, since),
            Self::Remote {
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

    pub async fn list_pending_ask_watchers(
        &self,
        target_agent: &str,
    ) -> Result<Vec<AskWatcherRecord>> {
        match self {
            Self::Embedded(core) => core.list_pending_ask_watchers(target_agent),
            Self::Remote {
                base_url,
                token,
                http,
            } => {
                let url = format!(
                    "{}/api/adapter/ask-watchers/{}",
                    base_url.trim_end_matches('/'),
                    url_encode(target_agent)
                );
                remote_get_url(http, &url, token.as_deref()).await
            }
        }
    }

    pub async fn consume_ask_watcher(&self, thread_id: &str, target_agent: &str) -> Result<bool> {
        match self {
            Self::Embedded(core) => core.consume_ask_watcher(thread_id, target_agent),
            Self::Remote {
                base_url,
                token,
                http,
            } => {
                let path = format!(
                    "/api/adapter/ask-watchers/{}/consume",
                    url_encode(thread_id)
                );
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

    pub async fn create_task(&self, req: CreateTaskRequest) -> Result<TaskRecord> {
        match self {
            Self::Embedded(core) => core.create_task(req),
            Self::Remote {
                base_url,
                token,
                http,
            } => remote_post(http, base_url, token.as_deref(), "/api/tasks", &req).await,
        }
    }

    pub async fn update_task(&self, task_id: &str, req: UpdateTaskRequest) -> Result<TaskRecord> {
        match self {
            Self::Embedded(core) => core.update_task(task_id, req),
            Self::Remote {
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
        match self {
            Self::Embedded(core) => core.list_tasks(q),
            Self::Remote {
                base_url,
                token,
                http,
            } => remote_post(http, base_url, token.as_deref(), "/api/tasks/query", q).await,
        }
    }

    pub async fn set_context(&self, req: SetContextRequest) -> Result<ContextEntry> {
        match self {
            Self::Embedded(core) => core.set_context(req),
            Self::Remote {
                base_url,
                token,
                http,
            } => remote_post(http, base_url, token.as_deref(), "/api/context", &req).await,
        }
    }

    pub async fn get_context(&self, repo_id: &str, key: &str) -> Result<Option<ContextEntry>> {
        match self {
            Self::Embedded(core) => core.get_context(repo_id, key),
            Self::Remote {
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
        match self {
            Self::Embedded(core) => core.list_context(repo_id),
            Self::Remote {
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
}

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

pub(crate) fn url_encode(s: &str) -> String {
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

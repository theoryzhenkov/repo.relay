use crate::model::{
    AgentRecord, ContextEntry, ContextSummary, JobSnapshot, ListMessagesQuery, ListTasksQuery,
    MessageKind, MessagePriority, MessageRecord, PeersListQuery, RelayEvent, SendMessageRequest,
    SendMessageResponse, TaskRecord,
};
use crate::repo;
use anyhow::{Context, Result, bail};
use futures_util::StreamExt;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

pub struct CliClient {
    node_url: String,
    http: reqwest::Client,
}

impl CliClient {
    pub fn new(node_url: String) -> Self {
        Self {
            node_url: node_url.trim_end_matches('/').to_string(),
            http: reqwest::Client::new(),
        }
    }

    pub async fn peers(&self, repo_id: Option<&str>, all: bool) -> Result<()> {
        let q = PeersListQuery {
            repo_id: repo_id.map(|s| s.to_string()),
            include_ready: Some(true),
            include_finished: Some(all),
            ..Default::default()
        };
        let agents: Vec<AgentRecord> = self
            .post_json(&format!("{}/api/agents/query", self.node_url), &q)
            .await?;
        if agents.is_empty() {
            println!("No active agents.");
            return Ok(());
        }
        for a in agents {
            let ws = a.workspace_name.as_deref().unwrap_or(&a.workspace_root);
            let role = a.role.as_deref().unwrap_or("-");
            let summary = a.summary.as_deref().unwrap_or("");
            println!(
                "{:<16} {:<10} {:<10} {:<14} {:<16} {}",
                a.name,
                format!("{:?}", a.status).to_lowercase(),
                role,
                a.host,
                ws,
                summary
            );
        }
        Ok(())
    }

    pub async fn send(
        &self,
        from: &str,
        to: &str,
        body: &str,
        repo_id: Option<String>,
        urgent: bool,
    ) -> Result<()> {
        let repo_id = match repo_id {
            Some(r) => r,
            None => {
                let cwd = std::env::current_dir()?.to_string_lossy().to_string();
                repo::inspect_workspace(&cwd, "cli").await.repo_id
            }
        };
        let req = SendMessageRequest {
            repo_id,
            from_agent: from.to_string(),
            to_target: to.to_string(),
            kind: if to == "repo" || to == "workspace" || to.starts_with("role:") {
                MessageKind::Broadcast
            } else {
                MessageKind::Direct
            },
            priority: if urgent {
                MessagePriority::Urgent
            } else {
                MessagePriority::Normal
            },
            thread_id: None,
            body: body.to_string(),
            notify_on_idle: None,
        };
        let res: SendMessageResponse = self
            .post_json(&format!("{}/api/messages", self.node_url), &req)
            .await?;
        println!(
            "Sent {} -> {} ({:?}): {}",
            res.message.id, res.message.to_target, res.wake_status, res.message.body
        );
        Ok(())
    }

    pub async fn inbox(&self, agent_id: &str, unread_only: bool) -> Result<()> {
        let q = ListMessagesQuery {
            agent_id: agent_id.to_string(),
            repo_id: None,
            thread_id: None,
            all: Some(false),
            unread_only: Some(unread_only),
            mark_read: Some(false),
            limit: Some(50),
        };
        let msgs: Vec<MessageRecord> = self
            .post_json(&format!("{}/api/messages/query", self.node_url), &q)
            .await?;
        if msgs.is_empty() {
            println!("Inbox empty.");
            return Ok(());
        }
        for m in msgs {
            let thr = m
                .thread_id
                .as_deref()
                .map(|t| format!(" [{}]", t))
                .unwrap_or_default();
            println!(
                "{} {} -> {}{} ({:?}): {}",
                m.created_at.format("%H:%M:%S"),
                m.from_agent,
                m.to_target,
                thr,
                m.priority,
                m.body
            );
        }
        Ok(())
    }

    pub async fn jobs(&self, agent_id: Option<&str>, running_only: bool) -> Result<()> {
        let mut url = format!("{}/api/jobs?running_only={}", self.node_url, running_only);
        if let Some(aid) = agent_id {
            url.push_str(&format!("&agent_id={}", aid));
        }
        let jobs: Vec<JobSnapshot> = self.get_json(&url).await?;
        if jobs.is_empty() {
            println!("No jobs.");
            return Ok(());
        }
        for j in jobs {
            println!(
                "{:<14} {:<12} {:<8} {:>6}ms  code={:<4}  {}",
                j.job_id,
                j.agent_id,
                format!("{:?}", j.status).to_lowercase(),
                j.duration_ms,
                j.exit_code
                    .map(|c| c.to_string())
                    .unwrap_or_else(|| "-".to_string()),
                j.cmd
            );
        }
        Ok(())
    }

    pub async fn tasks(&self, repo_id: Option<String>) -> Result<()> {
        let repo_id = match repo_id {
            Some(r) => r,
            None => {
                let cwd = std::env::current_dir()?.to_string_lossy().to_string();
                repo::inspect_workspace(&cwd, "cli").await.repo_id
            }
        };
        let tasks: Vec<TaskRecord> = self
            .post_json(
                &format!("{}/api/tasks/query", self.node_url),
                &ListTasksQuery {
                    repo_id,
                    task_id: None,
                    status: None,
                    assignee: None,
                    role: None,
                },
            )
            .await?;
        if tasks.is_empty() {
            println!("No tasks.");
            return Ok(());
        }
        for t in tasks {
            println!(
                "{:<14} {:<12} {:<14} {}",
                t.id,
                format!("{:?}", t.status).to_lowercase(),
                t.assignee.as_deref().or(t.role.as_deref()).unwrap_or("-"),
                t.title
            );
        }
        Ok(())
    }

    pub async fn ctx(&self, repo_id: Option<String>, key: Option<String>) -> Result<()> {
        let repo_id = match repo_id {
            Some(r) => r,
            None => {
                let cwd = std::env::current_dir()?.to_string_lossy().to_string();
                repo::inspect_workspace(&cwd, "cli").await.repo_id
            }
        };
        if let Some(k) = key {
            let url = format!(
                "{}/api/context?repo_id={}&key={}",
                self.node_url, repo_id, k
            );
            let entry: ContextEntry = self.get_json(&url).await?;
            println!(
                "# {} (v{} by {})",
                entry.key, entry.version, entry.updated_by
            );
            println!("{}\n\n{}", entry.summary, entry.value);
        } else {
            let url = format!("{}/api/context/list?repo_id={}", self.node_url, repo_id);
            let entries: Vec<ContextSummary> = self.get_json(&url).await?;
            if entries.is_empty() {
                println!("No shared context entries.");
                return Ok(());
            }
            for e in entries {
                println!(
                    "{:<28} v{:<3} {:<14} {}",
                    e.key, e.version, e.updated_by, e.summary
                );
            }
        }
        Ok(())
    }

    pub async fn tail(&self, agent_id: Option<&str>, repo_id: Option<&str>) -> Result<()> {
        let mut ws_url = self
            .node_url
            .replacen("https://", "wss://", 1)
            .replacen("http://", "ws://", 1)
            + "/ws/events";
        let mut params = Vec::new();
        if let Some(a) = agent_id {
            params.push(format!("agent_id={}", a));
        }
        if let Some(r) = repo_id {
            params.push(format!("repo_id={}", r));
        }
        if !params.is_empty() {
            ws_url.push('?');
            ws_url.push_str(&params.join("&"));
        }

        let req = ws_url.clone().into_client_request()?;
        let (ws_stream, _) = tokio_tungstenite::connect_async(req)
            .await
            .with_context(|| format!("failed to connect to {}", ws_url))?;
        eprintln!("Tailing events from {} ...", ws_url);
        let (_, mut read) = ws_stream.split();
        while let Some(msg) = read.next().await {
            if let Ok(tokio_tungstenite::tungstenite::Message::Text(txt)) = msg
                && let Ok(evt) = serde_json::from_str::<RelayEvent>(&txt)
            {
                println!(
                    "{} [{:<18}] {}",
                    evt.timestamp.format("%H:%M:%S"),
                    evt.kind,
                    evt.summary
                );
            }
        }
        Ok(())
    }

    async fn get_json<T: serde::de::DeserializeOwned>(&self, url: &str) -> Result<T> {
        let resp = self.http.get(url).send().await?;
        let status = resp.status();
        let txt = resp.text().await?;
        if !status.is_success() {
            bail!("HTTP {}: {}", status, txt);
        }
        Ok(serde_json::from_str(&txt)?)
    }

    async fn post_json<Req: serde::Serialize, Res: serde::de::DeserializeOwned>(
        &self,
        url: &str,
        body: &Req,
    ) -> Result<Res> {
        let resp = self.http.post(url).json(body).send().await?;
        let status = resp.status();
        let txt = resp.text().await?;
        if !status.is_success() {
            bail!("HTTP {}: {}", status, txt);
        }
        Ok(serde_json::from_str(&txt)?)
    }
}

use crate::config::PEER_ACTIVE_TTL_SECS;
use crate::model::{
    AgentRecord, AgentStatus, CheckinRequest, ContextEntry, ContextSummary, CreateTaskRequest,
    ListMessagesQuery, ListTasksQuery, MessageKind, MessageRecord, PeerSummary, PendingAsk,
    SendMessageRequest, SetContextRequest, SituationalAwareness, StatusUpdateRequest, TaskRecord,
    TaskStatus, UpdateTaskRequest, WorkspaceInfo,
};
use anyhow::{Context, Result, bail};
use chrono::{DateTime, Duration, Utc};
use rusqlite::{Connection, OptionalExtension, params};
use std::path::Path;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

#[derive(Clone)]
pub struct Store {
    conn: Arc<Mutex<Connection>>,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed to create db dir {}", parent.display()))?;
        }
        let conn = Connection::open(path)
            .with_context(|| format!("failed to open sqlite db at {}", path.display()))?;
        Self::init_conn(conn)
    }

    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        Self::init_conn(conn)
    }

    fn init_conn(conn: Connection) -> Result<Self> {
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "busy_timeout", 5000)?;
        conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS agents (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                role TEXT,
                host TEXT NOT NULL,
                repo_id TEXT NOT NULL,
                workspace_root TEXT NOT NULL,
                workspace_name TEXT,
                bookmark TEXT,
                cwd TEXT NOT NULL,
                status TEXT NOT NULL,
                summary TEXT,
                claimed_paths TEXT NOT NULL DEFAULT '[]',
                active_jobs TEXT NOT NULL DEFAULT '[]',
                last_seen TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_agents_repo ON agents(repo_id);
            CREATE INDEX IF NOT EXISTS idx_agents_ws ON agents(host, workspace_root);

            CREATE TABLE IF NOT EXISTS messages (
                id TEXT PRIMARY KEY,
                repo_id TEXT NOT NULL,
                thread_id TEXT,
                from_agent TEXT NOT NULL,
                to_target TEXT NOT NULL,
                kind TEXT NOT NULL,
                priority TEXT NOT NULL,
                body TEXT NOT NULL,
                read_by TEXT NOT NULL DEFAULT '[]',
                created_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_messages_repo ON messages(repo_id, created_at);
            CREATE INDEX IF NOT EXISTS idx_messages_thread ON messages(thread_id, created_at);

            CREATE TABLE IF NOT EXISTS tasks (
                id TEXT PRIMARY KEY,
                repo_id TEXT NOT NULL,
                title TEXT NOT NULL,
                description TEXT NOT NULL,
                status TEXT NOT NULL,
                created_by TEXT NOT NULL,
                assignee TEXT,
                role TEXT,
                depends_on TEXT NOT NULL DEFAULT '[]',
                tags TEXT NOT NULL DEFAULT '[]',
                note TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_tasks_repo ON tasks(repo_id, status);

            CREATE TABLE IF NOT EXISTS context_entries (
                repo_id TEXT NOT NULL,
                key TEXT NOT NULL,
                summary TEXT NOT NULL,
                value TEXT NOT NULL,
                version INTEGER NOT NULL,
                updated_by TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (repo_id, key)
            );
            "#,
        )?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    pub fn upsert_agent(&self, req: CheckinRequest) -> Result<AgentRecord> {
        let now = Utc::now();
        let conn = self.conn.lock().expect("store lock poisoned");
        let existing: Option<AgentRecord> = conn
            .query_row(
                "SELECT id, name, role, host, repo_id, workspace_root, workspace_name, bookmark, cwd, status, summary, claimed_paths, active_jobs, last_seen, created_at FROM agents WHERE id = ?1",
                params![&req.id],
                row_to_agent,
            )
            .optional()?;

        let name = req
            .name
            .or_else(|| existing.as_ref().map(|a| a.name.clone()))
            .unwrap_or_else(|| req.id.clone());
        let role = req
            .role
            .or_else(|| existing.as_ref().and_then(|a| a.role.clone()));
        let status = req
            .status
            .or_else(|| existing.as_ref().map(|a| a.status.clone()))
            .unwrap_or(AgentStatus::Working);
        let summary = req
            .summary
            .or_else(|| existing.as_ref().and_then(|a| a.summary.clone()));
        let claimed_paths = req
            .claimed_paths
            .or_else(|| existing.as_ref().map(|a| a.claimed_paths.clone()))
            .unwrap_or_default();
        let active_jobs = req
            .active_jobs
            .or_else(|| existing.as_ref().map(|a| a.active_jobs.clone()))
            .unwrap_or_default();
        let created_at = existing.as_ref().map(|a| a.created_at).unwrap_or(now);

        let record = AgentRecord {
            id: req.id,
            name,
            role,
            host: req.workspace.host,
            repo_id: req.workspace.repo_id,
            workspace_root: req.workspace.workspace_root,
            workspace_name: req.workspace.workspace_name,
            bookmark: req.workspace.bookmark,
            cwd: req.workspace.cwd,
            status,
            summary,
            claimed_paths,
            active_jobs,
            last_seen: now,
            created_at,
        };

        conn.execute(
            r#"
            INSERT INTO agents (
                id, name, role, host, repo_id, workspace_root, workspace_name, bookmark,
                cwd, status, summary, claimed_paths, active_jobs, last_seen, created_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)
            ON CONFLICT(id) DO UPDATE SET
                name = excluded.name,
                role = excluded.role,
                host = excluded.host,
                repo_id = excluded.repo_id,
                workspace_root = excluded.workspace_root,
                workspace_name = excluded.workspace_name,
                bookmark = excluded.bookmark,
                cwd = excluded.cwd,
                status = excluded.status,
                summary = excluded.summary,
                claimed_paths = excluded.claimed_paths,
                active_jobs = excluded.active_jobs,
                last_seen = excluded.last_seen
            "#,
            params![
                &record.id,
                &record.name,
                &record.role,
                &record.host,
                &record.repo_id,
                &record.workspace_root,
                &record.workspace_name,
                &record.bookmark,
                &record.cwd,
                enum_to_str(&record.status),
                &record.summary,
                serde_json::to_string(&record.claimed_paths)?,
                serde_json::to_string(&record.active_jobs)?,
                record.last_seen.to_rfc3339(),
                record.created_at.to_rfc3339(),
            ],
        )?;

        Ok(record)
    }

    pub fn update_agent_status(&self, req: StatusUpdateRequest) -> Result<AgentRecord> {
        let now = Utc::now();
        let conn = self.conn.lock().expect("store lock poisoned");
        let mut agent: AgentRecord = conn
            .query_row(
                "SELECT id, name, role, host, repo_id, workspace_root, workspace_name, bookmark, cwd, status, summary, claimed_paths, active_jobs, last_seen, created_at FROM agents WHERE id = ?1",
                params![&req.agent_id],
                row_to_agent,
            )
            .optional()?
            .ok_or_else(|| anyhow::anyhow!("agent '{}' not found; call checkin first", req.agent_id))?;

        if let Some(status) = req.status {
            agent.status = status;
        }
        if let Some(summary) = req.summary {
            agent.summary = Some(summary);
        }
        if let Some(claimed_paths) = req.claimed_paths {
            agent.claimed_paths = claimed_paths;
        }
        if let Some(active_jobs) = req.active_jobs {
            agent.active_jobs = active_jobs;
        }
        agent.last_seen = now;

        conn.execute(
            r#"
            UPDATE agents SET
                status = ?2,
                summary = ?3,
                claimed_paths = ?4,
                active_jobs = ?5,
                last_seen = ?6
            WHERE id = ?1
            "#,
            params![
                &agent.id,
                enum_to_str(&agent.status),
                &agent.summary,
                serde_json::to_string(&agent.claimed_paths)?,
                serde_json::to_string(&agent.active_jobs)?,
                agent.last_seen.to_rfc3339(),
            ],
        )?;

        Ok(agent)
    }

    pub fn get_agent(&self, agent_id: &str) -> Result<Option<AgentRecord>> {
        let conn = self.conn.lock().expect("store lock poisoned");
        let agent = conn
            .query_row(
                "SELECT id, name, role, host, repo_id, workspace_root, workspace_name, bookmark, cwd, status, summary, claimed_paths, active_jobs, last_seen, created_at FROM agents WHERE id = ?1 OR name = ?1",
                params![agent_id],
                row_to_agent,
            )
            .optional()?;
        Ok(agent)
    }

    pub fn list_agents(
        &self,
        repo_id: Option<&str>,
        active_only: bool,
    ) -> Result<Vec<AgentRecord>> {
        let conn = self.conn.lock().expect("store lock poisoned");
        let cutoff = Utc::now() - Duration::seconds(PEER_ACTIVE_TTL_SECS);
        let mut stmt = match repo_id {
            Some(_) => conn.prepare(
                "SELECT id, name, role, host, repo_id, workspace_root, workspace_name, bookmark, cwd, status, summary, claimed_paths, active_jobs, last_seen, created_at FROM agents WHERE repo_id = ?1 ORDER BY last_seen DESC",
            )?,
            None => conn.prepare(
                "SELECT id, name, role, host, repo_id, workspace_root, workspace_name, bookmark, cwd, status, summary, claimed_paths, active_jobs, last_seen, created_at FROM agents ORDER BY last_seen DESC",
            )?,
        };
        let rows = match repo_id {
            Some(r) => stmt.query_map(params![r], row_to_agent)?,
            None => stmt.query_map([], row_to_agent)?,
        };
        let mut out = Vec::new();
        for row in rows {
            let a = row?;
            if active_only && (a.status == AgentStatus::Offline || a.last_seen < cutoff) {
                continue;
            }
            out.push(a);
        }
        Ok(out)
    }

    pub fn situational_awareness(&self, agent: &AgentRecord) -> Result<SituationalAwareness> {
        let peers_raw = self.list_agents(Some(&agent.repo_id), true)?;
        let mut peers_in_repo = Vec::new();
        let mut same_ws_names = Vec::new();

        for p in peers_raw {
            if p.id == agent.id {
                continue;
            }
            let same_workspace = p.host == agent.host && p.workspace_root == agent.workspace_root;
            if same_workspace {
                same_ws_names.push(p.name.clone());
            }
            peers_in_repo.push(PeerSummary {
                id: p.id,
                name: p.name,
                role: p.role,
                host: p.host,
                workspace_root: p.workspace_root,
                workspace_name: p.workspace_name,
                bookmark: p.bookmark,
                same_workspace,
                status: p.status,
                summary: p.summary,
                claimed_paths: p.claimed_paths,
                active_jobs: p.active_jobs,
                last_seen: p.last_seen,
            });
        }

        let workspace_busy = !same_ws_names.is_empty();
        let warning = if workspace_busy {
            Some(format!(
                "WORKSPACE_BUSY: {} other active agent(s) in this exact workspace ({}): {}",
                same_ws_names.len(),
                agent
                    .workspace_name
                    .as_deref()
                    .unwrap_or(&agent.workspace_root),
                same_ws_names.join(", ")
            ))
        } else {
            None
        };

        let unread_messages = self
            .list_messages(&ListMessagesQuery {
                agent_id: agent.id.clone(),
                repo_id: Some(agent.repo_id.clone()),
                thread_id: None,
                unread_only: Some(true),
                mark_read: Some(false),
                limit: Some(100),
            })?
            .len();

        let open_tasks = self
            .list_tasks(&ListTasksQuery {
                repo_id: agent.repo_id.clone(),
                status: Some(TaskStatus::Open),
                assignee: None,
                role: None,
            })?
            .len();

        Ok(SituationalAwareness {
            repo_id: agent.repo_id.clone(),
            your_workspace: WorkspaceInfo {
                host: agent.host.clone(),
                repo_id: agent.repo_id.clone(),
                workspace_root: agent.workspace_root.clone(),
                workspace_name: agent.workspace_name.clone(),
                bookmark: agent.bookmark.clone(),
                cwd: agent.cwd.clone(),
            },
            workspace_busy,
            warning,
            peers_in_repo,
            unread_messages,
            open_tasks,
        })
    }

    pub fn create_message(&self, req: SendMessageRequest) -> Result<(MessageRecord, Vec<String>)> {
        let now = Utc::now();
        let id = format!("msg_{}", &Uuid::new_v4().simple().to_string()[..12]);
        let thread_id = match (&req.kind, req.thread_id) {
            (_, Some(t)) => Some(t),
            (MessageKind::Ask, None) => Some(format!(
                "thr_{}",
                &Uuid::new_v4().simple().to_string()[..10]
            )),
            _ => None,
        };

        // Resolve target agent IDs for live push routing.
        let targets = self.resolve_targets(&req.repo_id, &req.from_agent, &req.to_target)?;

        let rec = MessageRecord {
            id,
            repo_id: req.repo_id,
            thread_id,
            from_agent: req.from_agent.clone(),
            to_target: req.to_target,
            kind: req.kind,
            priority: req.priority,
            body: req.body,
            read_by: vec![req.from_agent],
            created_at: now,
        };

        let conn = self.conn.lock().expect("store lock poisoned");
        conn.execute(
            r#"
            INSERT INTO messages (
                id, repo_id, thread_id, from_agent, to_target, kind, priority, body, read_by, created_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
            "#,
            params![
                &rec.id,
                &rec.repo_id,
                &rec.thread_id,
                &rec.from_agent,
                &rec.to_target,
                enum_to_str(&rec.kind),
                enum_to_str(&rec.priority),
                &rec.body,
                serde_json::to_string(&rec.read_by)?,
                rec.created_at.to_rfc3339(),
            ],
        )?;

        Ok((rec, targets))
    }

    pub fn resolve_thread_origin(&self, thread_id: &str) -> Result<Option<(String, String)>> {
        let conn = self.conn.lock().expect("store lock poisoned");
        let row = conn
            .query_row(
                "SELECT repo_id, from_agent FROM messages WHERE thread_id = ?1 ORDER BY created_at ASC LIMIT 1",
                params![thread_id],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            )
            .optional()?;
        Ok(row)
    }

    pub fn list_pending_asks(
        &self,
        agent_id: &str,
        since: Option<DateTime<Utc>>,
        max_age_secs: i64,
    ) -> Result<Vec<PendingAsk>> {
        let ttl_cutoff = Utc::now() - Duration::seconds(max_age_secs);
        let cutoff = match since {
            Some(s) if s > ttl_cutoff => s,
            _ => ttl_cutoff,
        };
        let conn = self.conn.lock().expect("store lock poisoned");
        let mut stmt = conn.prepare(
            r#"
            SELECT m.thread_id, m.to_target, m.body, m.created_at
            FROM messages m
            WHERE m.from_agent = ?1
              AND m.kind = 'ask'
              AND m.thread_id IS NOT NULL
              AND NOT EXISTS (
                  SELECT 1 FROM messages r
                  WHERE r.thread_id = m.thread_id
                    AND r.kind = 'reply'
                    AND r.from_agent != m.from_agent
              )
            ORDER BY m.created_at DESC
            LIMIT 20
            "#,
        )?;
        let rows = stmt.query_map(params![agent_id], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (thread_id, to_target, body, created_raw) = row?;
            let created_at = parse_dt(&created_raw);
            if created_at < cutoff {
                continue;
            }
            let preview: String = body.chars().take(100).collect();
            out.push(PendingAsk {
                thread_id,
                to_target,
                preview,
                created_at_ms: created_at.timestamp_millis(),
            });
        }
        Ok(out)
    }

    pub fn list_messages(&self, q: &ListMessagesQuery) -> Result<Vec<MessageRecord>> {
        let agent = self.get_agent(&q.agent_id)?;
        let agent_name = agent.as_ref().map(|a| a.name.clone());
        let agent_role = agent.as_ref().and_then(|a| a.role.clone());
        let agent_ws = agent
            .as_ref()
            .map(|a| (a.host.clone(), a.workspace_root.clone()));
        let effective_repo = q
            .repo_id
            .clone()
            .or_else(|| agent.as_ref().map(|a| a.repo_id.clone()));

        let conn = self.conn.lock().expect("store lock poisoned");
        let mut stmt = conn.prepare(
            "SELECT id, repo_id, thread_id, from_agent, to_target, kind, priority, body, read_by, created_at FROM messages ORDER BY created_at DESC LIMIT 500",
        )?;
        let rows = stmt.query_map([], row_to_message)?;

        // Map sender workspace if needed for "workspace" broadcasts
        let mut sender_ws_cache: std::collections::HashMap<String, (String, String)> =
            std::collections::HashMap::new();

        let unread_only = q.unread_only.unwrap_or(false);
        let limit = q.limit.unwrap_or(50);
        let mut matched = Vec::new();

        for r in rows {
            let msg = r?;
            if let Some(ref tid) = q.thread_id {
                if msg.thread_id.as_deref() != Some(tid.as_str()) {
                    continue;
                }
            } else {
                if let Some(ref repo) = effective_repo
                    && &msg.repo_id != repo
                {
                    continue;
                }
                let targeted = msg.to_target == q.agent_id
                    || agent_name.as_deref() == Some(msg.to_target.as_str())
                    || msg.to_target == "repo"
                    || msg.to_target == "all"
                    || msg.from_agent == q.agent_id
                    || (msg.to_target.starts_with("role:")
                        && agent_role.as_deref() == msg.to_target.strip_prefix("role:"))
                    || (msg.to_target == "workspace" && {
                        if let Some(ref my_ws) = agent_ws {
                            let sws = sender_ws_cache
                                .entry(msg.from_agent.clone())
                                .or_insert_with(|| {
                                    conn.query_row(
                                        "SELECT host, workspace_root FROM agents WHERE id = ?1",
                                        params![&msg.from_agent],
                                        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
                                    )
                                    .optional()
                                    .ok()
                                    .flatten()
                                    .unwrap_or_default()
                                });
                            sws == my_ws
                        } else {
                            false
                        }
                    });
                if !targeted {
                    continue;
                }
            }

            if unread_only && msg.read_by.iter().any(|r| r == &q.agent_id) {
                continue;
            }
            matched.push(msg);
            if matched.len() >= limit {
                break;
            }
        }

        if q.mark_read.unwrap_or(false) {
            for m in &mut matched {
                if !m.read_by.iter().any(|r| r == &q.agent_id) {
                    m.read_by.push(q.agent_id.clone());
                    conn.execute(
                        "UPDATE messages SET read_by = ?2 WHERE id = ?1",
                        params![&m.id, serde_json::to_string(&m.read_by)?],
                    )?;
                }
            }
        }

        matched.reverse(); // chronological order
        Ok(matched)
    }

    fn resolve_targets(
        &self,
        repo_id: &str,
        from_agent: &str,
        to_target: &str,
    ) -> Result<Vec<String>> {
        let agents = self.list_agents(Some(repo_id), true)?;
        if to_target == "repo" || to_target == "all" {
            return Ok(agents
                .into_iter()
                .filter(|a| a.id != from_agent)
                .map(|a| a.id)
                .collect());
        }
        if to_target == "workspace" {
            let sender = agents.iter().find(|a| a.id == from_agent).cloned();
            if let Some(s) = sender {
                return Ok(agents
                    .into_iter()
                    .filter(|a| {
                        a.id != from_agent
                            && a.host == s.host
                            && a.workspace_root == s.workspace_root
                    })
                    .map(|a| a.id)
                    .collect());
            }
            return Ok(vec![]);
        }
        if let Some(role) = to_target.strip_prefix("role:") {
            return Ok(agents
                .into_iter()
                .filter(|a| a.id != from_agent && a.role.as_deref() == Some(role))
                .map(|a| a.id)
                .collect());
        }
        // Direct target by id or name (fall back to raw to_target even if agent isn't online yet)
        if let Some(found) = agents
            .into_iter()
            .find(|a| a.id == to_target || a.name == to_target)
        {
            return Ok(vec![found.id]);
        }
        Ok(vec![to_target.to_string()])
    }

    pub fn create_task(&self, req: CreateTaskRequest) -> Result<TaskRecord> {
        let now = Utc::now();
        let rec = TaskRecord {
            id: format!("tsk_{}", &Uuid::new_v4().simple().to_string()[..10]),
            repo_id: req.repo_id,
            title: req.title,
            description: req.description,
            status: TaskStatus::Open,
            created_by: req.created_by,
            assignee: req.assignee,
            role: req.role,
            depends_on: req.depends_on,
            tags: req.tags,
            note: None,
            created_at: now,
            updated_at: now,
        };
        let conn = self.conn.lock().expect("store lock poisoned");
        conn.execute(
            r#"
            INSERT INTO tasks (
                id, repo_id, title, description, status, created_by, assignee, role,
                depends_on, tags, note, created_at, updated_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
            "#,
            params![
                &rec.id,
                &rec.repo_id,
                &rec.title,
                &rec.description,
                enum_to_str(&rec.status),
                &rec.created_by,
                &rec.assignee,
                &rec.role,
                serde_json::to_string(&rec.depends_on)?,
                serde_json::to_string(&rec.tags)?,
                &rec.note,
                rec.created_at.to_rfc3339(),
                rec.updated_at.to_rfc3339(),
            ],
        )?;
        Ok(rec)
    }

    pub fn update_task(&self, task_id: &str, req: UpdateTaskRequest) -> Result<TaskRecord> {
        let now = Utc::now();
        let conn = self.conn.lock().expect("store lock poisoned");
        let mut task: TaskRecord = conn
            .query_row(
                "SELECT id, repo_id, title, description, status, created_by, assignee, role, depends_on, tags, note, created_at, updated_at FROM tasks WHERE id = ?1",
                params![task_id],
                row_to_task,
            )
            .optional()?
            .ok_or_else(|| anyhow::anyhow!("task '{}' not found", task_id))?;

        if let Some(status) = req.status {
            task.status = status;
        }
        if let Some(assignee) = req.assignee {
            task.assignee = assignee;
        }
        if let Some(note) = req.note {
            task.note = Some(note);
        }
        task.updated_at = now;

        conn.execute(
            "UPDATE tasks SET status = ?2, assignee = ?3, note = ?4, updated_at = ?5 WHERE id = ?1",
            params![
                &task.id,
                enum_to_str(&task.status),
                &task.assignee,
                &task.note,
                task.updated_at.to_rfc3339(),
            ],
        )?;
        Ok(task)
    }

    pub fn list_tasks(&self, q: &ListTasksQuery) -> Result<Vec<TaskRecord>> {
        let conn = self.conn.lock().expect("store lock poisoned");
        let mut stmt = conn.prepare(
            "SELECT id, repo_id, title, description, status, created_by, assignee, role, depends_on, tags, note, created_at, updated_at FROM tasks WHERE repo_id = ?1 ORDER BY created_at ASC",
        )?;
        let rows = stmt.query_map(params![&q.repo_id], row_to_task)?;
        let mut out = Vec::new();
        for r in rows {
            let t = r?;
            if let Some(ref st) = q.status
                && &t.status != st
            {
                continue;
            }
            if let Some(ref a) = q.assignee
                && t.assignee.as_deref() != Some(a.as_str())
            {
                continue;
            }
            if let Some(ref role) = q.role
                && t.role.as_deref() != Some(role.as_str())
            {
                continue;
            }
            out.push(t);
        }
        Ok(out)
    }

    pub fn set_context(&self, req: SetContextRequest) -> Result<ContextEntry> {
        let now = Utc::now();
        let conn = self.conn.lock().expect("store lock poisoned");
        let existing: Option<i64> = conn
            .query_row(
                "SELECT version FROM context_entries WHERE repo_id = ?1 AND key = ?2",
                params![&req.repo_id, &req.key],
                |r| r.get(0),
            )
            .optional()?;

        if let Some(expected) = req.expected_version {
            let current = existing.unwrap_or(0);
            if current != expected {
                bail!(
                    "context version conflict for '{}': expected version {}, current version {}",
                    req.key,
                    expected,
                    current
                );
            }
        }

        let next_version = existing.unwrap_or(0) + 1;
        let entry = ContextEntry {
            repo_id: req.repo_id,
            key: req.key,
            summary: req.summary,
            value: req.value,
            version: next_version,
            updated_by: req.updated_by,
            updated_at: now,
        };

        conn.execute(
            r#"
            INSERT INTO context_entries (repo_id, key, summary, value, version, updated_by, updated_at)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
            ON CONFLICT(repo_id, key) DO UPDATE SET
                summary = excluded.summary,
                value = excluded.value,
                version = excluded.version,
                updated_by = excluded.updated_by,
                updated_at = excluded.updated_at
            "#,
            params![
                &entry.repo_id,
                &entry.key,
                &entry.summary,
                &entry.value,
                entry.version,
                &entry.updated_by,
                entry.updated_at.to_rfc3339(),
            ],
        )?;
        Ok(entry)
    }

    pub fn get_context(&self, repo_id: &str, key: &str) -> Result<Option<ContextEntry>> {
        let conn = self.conn.lock().expect("store lock poisoned");
        let row = conn
            .query_row(
                "SELECT repo_id, key, summary, value, version, updated_by, updated_at FROM context_entries WHERE repo_id = ?1 AND key = ?2",
                params![repo_id, key],
                |r| {
                    Ok(ContextEntry {
                        repo_id: r.get(0)?,
                        key: r.get(1)?,
                        summary: r.get(2)?,
                        value: r.get(3)?,
                        version: r.get(4)?,
                        updated_by: r.get(5)?,
                        updated_at: parse_dt(&r.get::<_, String>(6)?),
                    })
                },
            )
            .optional()?;
        Ok(row)
    }

    pub fn list_context(&self, repo_id: &str) -> Result<Vec<ContextSummary>> {
        let conn = self.conn.lock().expect("store lock poisoned");
        let mut stmt = conn.prepare(
            "SELECT key, summary, version, updated_by, updated_at FROM context_entries WHERE repo_id = ?1 ORDER BY updated_at DESC",
        )?;
        let rows = stmt.query_map(params![repo_id], |r| {
            Ok(ContextSummary {
                key: r.get(0)?,
                summary: r.get(1)?,
                version: r.get(2)?,
                updated_by: r.get(3)?,
                updated_at: parse_dt(&r.get::<_, String>(4)?),
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }
}

fn enum_to_str<T: serde::Serialize>(val: &T) -> String {
    serde_json::to_string(val)
        .unwrap_or_default()
        .trim_matches('"')
        .to_string()
}

fn str_to_enum<T: serde::de::DeserializeOwned + Default>(s: &str) -> T {
    serde_json::from_str(&format!("\"{}\"", s)).unwrap_or_default()
}

fn parse_dt(s: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(s)
        .map(|d| d.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now())
}

fn row_to_agent(r: &rusqlite::Row<'_>) -> rusqlite::Result<AgentRecord> {
    Ok(AgentRecord {
        id: r.get(0)?,
        name: r.get(1)?,
        role: r.get(2)?,
        host: r.get(3)?,
        repo_id: r.get(4)?,
        workspace_root: r.get(5)?,
        workspace_name: r.get(6)?,
        bookmark: r.get(7)?,
        cwd: r.get(8)?,
        status: str_to_enum(&r.get::<_, String>(9)?),
        summary: r.get(10)?,
        claimed_paths: serde_json::from_str(&r.get::<_, String>(11)?).unwrap_or_default(),
        active_jobs: serde_json::from_str(&r.get::<_, String>(12)?).unwrap_or_default(),
        last_seen: parse_dt(&r.get::<_, String>(13)?),
        created_at: parse_dt(&r.get::<_, String>(14)?),
    })
}

fn row_to_message(r: &rusqlite::Row<'_>) -> rusqlite::Result<MessageRecord> {
    Ok(MessageRecord {
        id: r.get(0)?,
        repo_id: r.get(1)?,
        thread_id: r.get(2)?,
        from_agent: r.get(3)?,
        to_target: r.get(4)?,
        kind: str_to_enum(&r.get::<_, String>(5)?),
        priority: str_to_enum(&r.get::<_, String>(6)?),
        body: r.get(7)?,
        read_by: serde_json::from_str(&r.get::<_, String>(8)?).unwrap_or_default(),
        created_at: parse_dt(&r.get::<_, String>(9)?),
    })
}

fn row_to_task(r: &rusqlite::Row<'_>) -> rusqlite::Result<TaskRecord> {
    Ok(TaskRecord {
        id: r.get(0)?,
        repo_id: r.get(1)?,
        title: r.get(2)?,
        description: r.get(3)?,
        status: str_to_enum(&r.get::<_, String>(4)?),
        created_by: r.get(5)?,
        assignee: r.get(6)?,
        role: r.get(7)?,
        depends_on: serde_json::from_str(&r.get::<_, String>(8)?).unwrap_or_default(),
        tags: serde_json::from_str(&r.get::<_, String>(9)?).unwrap_or_default(),
        note: r.get(10)?,
        created_at: parse_dt(&r.get::<_, String>(11)?),
        updated_at: parse_dt(&r.get::<_, String>(12)?),
    })
}

use crate::config::PEER_ACTIVE_TTL_SECS;
use crate::model::{
    AgentRecord, AgentStatus, AskWatcherRecord, CheckinRequest, ContextEntry, ContextSummary,
    CreateTaskRequest, ListMessagesQuery, ListTasksQuery, MessageKind, MessageRecord, PeerSummary,
    PeersListQuery, PendingAsk, SendMessageRequest, SetContextRequest, SituationalAwareness,
    StatusUpdateRequest, TaskRecord, TaskStatus, UnreadWakeup, UpdateTaskRequest, WorkspaceInfo,
};
use anyhow::{Context, Result, bail};
use chrono::{DateTime, Duration, Utc};
use rusqlite::{Connection, OptionalExtension, params};
use std::path::Path;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

const AGENT_COLS: &str = "id, name, aliases, role, host, repo_id, workspace_root, workspace_name, bookmark, cwd, status, turn_state, last_turn_at, pending_permission, last_activity, summary, claimed_paths, active_jobs, last_seen, created_at";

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
                aliases TEXT NOT NULL DEFAULT '[]',
                role TEXT,
                host TEXT NOT NULL,
                repo_id TEXT NOT NULL,
                workspace_root TEXT NOT NULL,
                workspace_name TEXT,
                bookmark TEXT,
                cwd TEXT NOT NULL,
                status TEXT NOT NULL,
                turn_state TEXT,
                last_turn_at TEXT,
                pending_permission INTEGER NOT NULL DEFAULT 0,
                last_activity TEXT,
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
                resolved_targets TEXT NOT NULL DEFAULT '[]',
                delivered_to TEXT NOT NULL DEFAULT '[]',
                created_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_messages_repo ON messages(repo_id, created_at);
            CREATE INDEX IF NOT EXISTS idx_messages_thread ON messages(thread_id, created_at);

            CREATE TABLE IF NOT EXISTS ask_watchers (
                thread_id TEXT NOT NULL,
                repo_id TEXT NOT NULL,
                asker_agent TEXT NOT NULL,
                target_agent TEXT NOT NULL,
                notified INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL,
                PRIMARY KEY (thread_id, target_agent)
            );
            CREATE INDEX IF NOT EXISTS idx_ask_watchers_target ON ask_watchers(target_agent, notified);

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
        // Forward-compatible migrations for existing SQLite databases.
        let _ = conn.execute(
            "ALTER TABLE agents ADD COLUMN aliases TEXT NOT NULL DEFAULT '[]'",
            [],
        );
        let _ = conn.execute("ALTER TABLE agents ADD COLUMN turn_state TEXT", []);
        let _ = conn.execute("ALTER TABLE agents ADD COLUMN last_turn_at TEXT", []);
        let _ = conn.execute(
            "ALTER TABLE agents ADD COLUMN pending_permission INTEGER NOT NULL DEFAULT 0",
            [],
        );
        let _ = conn.execute("ALTER TABLE agents ADD COLUMN last_activity TEXT", []);
        let _ = conn.execute(
            "ALTER TABLE messages ADD COLUMN resolved_targets TEXT NOT NULL DEFAULT '[]'",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE messages ADD COLUMN delivered_to TEXT NOT NULL DEFAULT '[]'",
            [],
        );
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    pub fn upsert_agent(&self, req: CheckinRequest) -> Result<AgentRecord> {
        let now = Utc::now();
        let conn = self.conn.lock().expect("store lock poisoned");
        let existing: Option<AgentRecord> = conn
            .query_row(
                &format!("SELECT {} FROM agents WHERE id = ?1", AGENT_COLS),
                params![&req.id],
                row_to_agent,
            )
            .optional()?;

        let name = if req.preserve_existing_name {
            existing
                .as_ref()
                .map(|a| a.name.clone())
                .filter(|n| !n.is_empty() && n != &req.id)
                .or(req.name)
                .unwrap_or_else(|| req.id.clone())
        } else {
            req.name
                .or_else(|| existing.as_ref().map(|a| a.name.clone()))
                .unwrap_or_else(|| req.id.clone())
        };
        let aliases = match (req.aliases, existing.as_ref()) {
            (Some(new_aliases), Some(prev)) if req.merge_aliases => {
                let mut combined = prev.aliases.clone();
                combined.extend(new_aliases);
                normalize_aliases(combined)
            }
            (Some(new_aliases), _) => normalize_aliases(new_aliases),
            (None, Some(prev)) => prev.aliases.clone(),
            (None, None) => Vec::new(),
        };
        let role = req
            .role
            .or_else(|| existing.as_ref().and_then(|a| a.role.clone()));
        let status = req
            .status
            .or_else(|| existing.as_ref().map(|a| a.status.clone()))
            .unwrap_or(AgentStatus::Working);
        let turn_state = req
            .turn_state
            .or_else(|| existing.as_ref().and_then(|a| a.turn_state.clone()));
        let last_turn_at = req
            .last_turn_at
            .or_else(|| existing.as_ref().and_then(|a| a.last_turn_at));
        let pending_permission = req
            .pending_permission
            .or_else(|| existing.as_ref().map(|a| a.pending_permission))
            .unwrap_or(false);
        let last_activity = req
            .last_activity
            .or_else(|| existing.as_ref().and_then(|a| a.last_activity.clone()));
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

        let (host, repo_id, workspace_root, workspace_name, bookmark, cwd) = if req
            .preserve_existing_workspace
            && let Some(prev) = existing.as_ref()
            && !prev.cwd.is_empty()
        {
            (
                prev.host.clone(),
                prev.repo_id.clone(),
                prev.workspace_root.clone(),
                prev.workspace_name.clone(),
                prev.bookmark.clone(),
                prev.cwd.clone(),
            )
        } else {
            (
                req.workspace.host,
                req.workspace.repo_id,
                req.workspace.workspace_root,
                req.workspace.workspace_name,
                req.workspace.bookmark,
                req.workspace.cwd,
            )
        };

        let record = AgentRecord {
            id: req.id,
            name,
            aliases,
            role,
            host,
            repo_id,
            workspace_root,
            workspace_name,
            bookmark,
            cwd,
            status,
            turn_state,
            last_turn_at,
            pending_permission,
            last_activity,
            summary,
            claimed_paths,
            active_jobs,
            last_seen: now,
            created_at,
        };

        conn.execute(
            r#"
            INSERT INTO agents (
                id, name, aliases, role, host, repo_id, workspace_root, workspace_name, bookmark,
                cwd, status, turn_state, last_turn_at, pending_permission, last_activity,
                summary, claimed_paths, active_jobs, last_seen, created_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20)
            ON CONFLICT(id) DO UPDATE SET
                name = excluded.name,
                aliases = excluded.aliases,
                role = excluded.role,
                host = excluded.host,
                repo_id = excluded.repo_id,
                workspace_root = excluded.workspace_root,
                workspace_name = excluded.workspace_name,
                bookmark = excluded.bookmark,
                cwd = excluded.cwd,
                status = excluded.status,
                turn_state = excluded.turn_state,
                last_turn_at = excluded.last_turn_at,
                pending_permission = excluded.pending_permission,
                last_activity = excluded.last_activity,
                summary = excluded.summary,
                claimed_paths = excluded.claimed_paths,
                active_jobs = excluded.active_jobs,
                last_seen = excluded.last_seen
            "#,
            params![
                &record.id,
                &record.name,
                serde_json::to_string(&record.aliases)?,
                &record.role,
                &record.host,
                &record.repo_id,
                &record.workspace_root,
                &record.workspace_name,
                &record.bookmark,
                &record.cwd,
                enum_to_str(&record.status),
                &record.turn_state,
                record.last_turn_at.map(|d| d.to_rfc3339()),
                if record.pending_permission { 1 } else { 0 },
                &record.last_activity,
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
                &format!("SELECT {} FROM agents WHERE id = ?1", AGENT_COLS),
                params![&req.agent_id],
                row_to_agent,
            )
            .optional()?
            .ok_or_else(|| {
                anyhow::anyhow!("agent '{}' not found; call checkin first", req.agent_id)
            })?;

        if let Some(status) = req.status
            && (!req.only_if_working || agent.status == AgentStatus::Working)
        {
            agent.status = status;
        }
        if let Some(turn_state) = req.turn_state {
            agent.turn_state = Some(turn_state);
        }
        if let Some(last_turn_at) = req.last_turn_at {
            agent.last_turn_at = Some(last_turn_at);
        }
        if let Some(pending_permission) = req.pending_permission {
            agent.pending_permission = pending_permission;
        }
        if let Some(last_activity) = req.last_activity {
            agent.last_activity = Some(last_activity);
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
                turn_state = ?3,
                last_turn_at = ?4,
                pending_permission = ?5,
                last_activity = ?6,
                summary = ?7,
                claimed_paths = ?8,
                active_jobs = ?9,
                last_seen = ?10
            WHERE id = ?1
            "#,
            params![
                &agent.id,
                enum_to_str(&agent.status),
                &agent.turn_state,
                agent.last_turn_at.map(|d| d.to_rfc3339()),
                if agent.pending_permission { 1 } else { 0 },
                &agent.last_activity,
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
        let exact = conn
            .query_row(
                &format!("SELECT {} FROM agents WHERE id = ?1", AGENT_COLS),
                params![agent_id],
                row_to_agent,
            )
            .optional()?;
        if exact.is_some() {
            return Ok(exact);
        }
        // Fallback: match by name, alias, or workspace:<name> across all agents (prefer non-offline).
        let mut stmt = conn.prepare(&format!(
            "SELECT {} FROM agents ORDER BY CASE WHEN status = 'offline' THEN 1 ELSE 0 END, last_seen DESC",
            AGENT_COLS
        ))?;
        let rows = stmt.query_map([], row_to_agent)?;
        let mut all = Vec::new();
        for row in rows {
            all.push(row?);
        }
        if agent_id.len() >= 6 {
            let prefix_matches: Vec<&AgentRecord> =
                all.iter().filter(|a| a.id.starts_with(agent_id)).collect();
            if prefix_matches.len() == 1 {
                return Ok(Some(prefix_matches[0].clone()));
            }
        }
        if let Some(found) = all.iter().find(|a| a.name.eq_ignore_ascii_case(agent_id)) {
            return Ok(Some(found.clone()));
        }
        if let Some(found) = all
            .iter()
            .find(|a| agent_matches_direct_target(a, agent_id))
        {
            return Ok(Some(found.clone()));
        }
        Ok(None)
    }

    pub fn list_agents(
        &self,
        repo_id: Option<&str>,
        active_only: bool,
    ) -> Result<Vec<AgentRecord>> {
        let conn = self.conn.lock().expect("store lock poisoned");
        let cutoff = Utc::now() - Duration::seconds(PEER_ACTIVE_TTL_SECS);
        let mut stmt = match repo_id {
            Some(_) => conn.prepare(&format!(
                "SELECT {} FROM agents WHERE repo_id = ?1 ORDER BY last_seen DESC",
                AGENT_COLS
            ))?,
            None => conn.prepare(&format!(
                "SELECT {} FROM agents ORDER BY last_seen DESC",
                AGENT_COLS
            ))?,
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

    /// Cross-repo peer discovery that keeps non-Offline idle agents discoverable and addressable.
    pub fn query_agents(&self, q: &PeersListQuery) -> Result<Vec<AgentRecord>> {
        let conn = self.conn.lock().expect("store lock poisoned");
        let mut stmt = conn.prepare(&format!(
            "SELECT {} FROM agents ORDER BY last_seen DESC",
            AGENT_COLS
        ))?;
        let rows = stmt.query_map([], row_to_agent)?;

        let include_idle = q.include_idle.unwrap_or(true);
        let include_offline = q.include_offline.unwrap_or(false);
        let limit = q.limit.unwrap_or(100);
        let needle = q
            .query
            .as_deref()
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty());

        let mut out = Vec::new();
        for row in rows {
            let a = row?;
            if !include_offline && a.status == AgentStatus::Offline {
                continue;
            }
            if !include_idle && a.status == AgentStatus::Idle {
                continue;
            }
            if let Some(ref repo) = q.repo_id
                && !a.repo_id.eq_ignore_ascii_case(repo)
            {
                continue;
            }
            if let Some(ref host) = q.host
                && !a.host.eq_ignore_ascii_case(host)
            {
                continue;
            }
            if let Some(ref role) = q.role
                && a.role
                    .as_deref()
                    .map(|r| !r.eq_ignore_ascii_case(role))
                    .unwrap_or(true)
            {
                continue;
            }
            if let Some(ref n) = needle {
                let matches = a.id.to_ascii_lowercase().contains(n)
                    || a.name.to_ascii_lowercase().contains(n)
                    || a.aliases
                        .iter()
                        .any(|al| al.to_ascii_lowercase().contains(n))
                    || a.repo_id.to_ascii_lowercase().contains(n)
                    || a.host.to_ascii_lowercase().contains(n)
                    || a.workspace_root.to_ascii_lowercase().contains(n)
                    || a.workspace_name
                        .as_deref()
                        .map(|w| w.to_ascii_lowercase().contains(n))
                        .unwrap_or(false)
                    || a.role
                        .as_deref()
                        .map(|r| r.to_ascii_lowercase().contains(n))
                        .unwrap_or(false)
                    || a.bookmark
                        .as_deref()
                        .map(|b| b.to_ascii_lowercase().contains(n))
                        .unwrap_or(false)
                    || a.summary
                        .as_deref()
                        .map(|s| s.to_ascii_lowercase().contains(n))
                        .unwrap_or(false);
                if !matches {
                    continue;
                }
            }
            out.push(a);
            if out.len() >= limit {
                break;
            }
        }
        Ok(out)
    }

    pub fn situational_awareness(&self, agent: &AgentRecord) -> Result<SituationalAwareness> {
        let peers_raw = self.list_agents(Some(&agent.repo_id), true)?;
        let umbrella = is_umbrella_dir(&agent.repo_id, &agent.workspace_root);
        let mut peers_in_repo = Vec::new();
        let mut same_ws_names = Vec::new();

        for p in peers_raw {
            if p.id == agent.id {
                continue;
            }
            let same_workspace = p.host == agent.host && p.workspace_root == agent.workspace_root;
            let overlapping = same_workspace
                && !umbrella
                && p.status == AgentStatus::Working
                && !paths_disjoint(&agent.claimed_paths, &p.claimed_paths);
            if overlapping {
                same_ws_names.push(p.name.clone());
            }
            peers_in_repo.push(PeerSummary {
                id: p.id,
                name: p.name,
                aliases: p.aliases,
                role: p.role,
                host: p.host,
                workspace_root: p.workspace_root,
                workspace_name: p.workspace_name,
                bookmark: p.bookmark,
                same_workspace,
                status: p.status,
                turn_state: p.turn_state,
                last_turn_at: p.last_turn_at,
                pending_permission: p.pending_permission,
                last_activity: p.last_activity,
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
        let notify_on_idle = req.notify_on_idle.unwrap_or(false);

        // Resolve target agent IDs for live push routing (cross-repo for direct/alias/workspace:<name>).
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
                id, repo_id, thread_id, from_agent, to_target, kind, priority, body, read_by, resolved_targets, delivered_to, created_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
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
                serde_json::to_string(&targets)?,
                "[]",
                rec.created_at.to_rfc3339(),
            ],
        )?;

        if rec.kind == MessageKind::Ask
            && notify_on_idle
            && let Some(ref tid) = rec.thread_id
        {
            for target in &targets {
                if target != &rec.from_agent {
                    conn.execute(
                        r#"
                        INSERT OR REPLACE INTO ask_watchers (
                            thread_id, repo_id, asker_agent, target_agent, notified, created_at
                        ) VALUES (?1, ?2, ?3, ?4, 0, ?5)
                        "#,
                        params![
                            tid,
                            &rec.repo_id,
                            &rec.from_agent,
                            target,
                            rec.created_at.to_rfc3339(),
                        ],
                    )?;
                }
            }
        } else if rec.kind == MessageKind::Reply
            && let Some(ref tid) = rec.thread_id
        {
            // Explicit reply cancels any pending notify_on_idle watcher for this thread.
            let _ = conn.execute(
                "UPDATE ask_watchers SET notified = 1 WHERE thread_id = ?1",
                params![tid],
            );
        }

        Ok((rec, targets))
    }

    pub fn ack_message_wake(&self, message_id: &str, agent_id: &str) -> Result<()> {
        let conn = self.conn.lock().expect("store lock poisoned");
        let existing: Option<String> = conn
            .query_row(
                "SELECT delivered_to FROM messages WHERE id = ?1",
                params![message_id],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(raw) = existing {
            let mut delivered: Vec<String> = serde_json::from_str(&raw).unwrap_or_default();
            if !delivered.iter().any(|a| a == agent_id) {
                delivered.push(agent_id.to_string());
                conn.execute(
                    "UPDATE messages SET delivered_to = ?2 WHERE id = ?1",
                    params![message_id, serde_json::to_string(&delivered)?],
                )?;
            }
        }
        Ok(())
    }

    pub fn list_recent_unread_wakeups(&self, since_secs: i64) -> Result<Vec<UnreadWakeup>> {
        let cutoff = Utc::now() - Duration::seconds(since_secs.clamp(10, 86_400));
        let conn = self.conn.lock().expect("store lock poisoned");
        let mut stmt = conn.prepare(
            "SELECT id, repo_id, thread_id, from_agent, to_target, kind, priority, body, read_by, created_at, resolved_targets, delivered_to FROM messages ORDER BY created_at DESC LIMIT 200",
        )?;
        let rows = stmt.query_map([], |r| {
            let msg = row_to_message(r)?;
            let resolved: Vec<String> =
                serde_json::from_str(&r.get::<_, String>(10)?).unwrap_or_default();
            let delivered: Vec<String> =
                serde_json::from_str(&r.get::<_, String>(11)?).unwrap_or_default();
            Ok((msg, resolved, delivered))
        })?;

        let mut out = Vec::new();
        for row in rows {
            let (msg, resolved, delivered) = row?;
            if msg.created_at < cutoff {
                break;
            }
            let pending_targets: Vec<String> = resolved
                .into_iter()
                .filter(|t| {
                    t != &msg.from_agent
                        && !msg.read_by.iter().any(|r| r == t)
                        && !delivered.iter().any(|d| d == t)
                })
                .collect();
            if !pending_targets.is_empty() {
                out.push(UnreadWakeup {
                    message: msg,
                    target_agents: pending_targets,
                });
            }
        }
        out.reverse();
        Ok(out)
    }

    pub fn list_pending_ask_watchers(&self, target_agent: &str) -> Result<Vec<AskWatcherRecord>> {
        let cutoff = Utc::now() - Duration::seconds(3600);
        let conn = self.conn.lock().expect("store lock poisoned");
        let mut stmt = conn.prepare(
            "SELECT thread_id, repo_id, asker_agent, target_agent, created_at FROM ask_watchers WHERE target_agent = ?1 AND notified = 0 ORDER BY created_at ASC",
        )?;
        let rows = stmt.query_map(params![target_agent], |r| {
            Ok(AskWatcherRecord {
                thread_id: r.get(0)?,
                repo_id: r.get(1)?,
                asker_agent: r.get(2)?,
                target_agent: r.get(3)?,
                created_at: parse_dt(&r.get::<_, String>(4)?),
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            let w = r?;
            if w.created_at >= cutoff {
                out.push(w);
            }
        }
        Ok(out)
    }

    pub fn consume_ask_watcher(&self, thread_id: &str, target_agent: &str) -> Result<bool> {
        let conn = self.conn.lock().expect("store lock poisoned");
        let updated = conn.execute(
            "UPDATE ask_watchers SET notified = 1 WHERE thread_id = ?1 AND target_agent = ?2 AND notified = 0",
            params![thread_id, target_agent],
        )?;
        Ok(updated > 0)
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
            "SELECT id, repo_id, thread_id, from_agent, to_target, kind, priority, body, read_by, created_at, resolved_targets FROM messages ORDER BY created_at DESC LIMIT 500",
        )?;
        let rows = stmt.query_map([], |r| {
            let msg = row_to_message(r)?;
            let resolved: Vec<String> =
                serde_json::from_str(&r.get::<_, String>(10)?).unwrap_or_default();
            Ok((msg, resolved))
        })?;

        // Map sender workspace if needed for "workspace" broadcasts
        let mut sender_ws_cache: std::collections::HashMap<String, (String, String)> =
            std::collections::HashMap::new();

        let unread_only = q.unread_only.unwrap_or(false);
        let limit = q.limit.unwrap_or(50);
        let mut matched = Vec::new();

        for r in rows {
            let (msg, resolved_targets) = r?;
            if let Some(ref tid) = q.thread_id {
                if msg.thread_id.as_deref() != Some(tid.as_str()) {
                    continue;
                }
            } else {
                let direct_match = msg.to_target == q.agent_id
                    || msg.from_agent == q.agent_id
                    || resolved_targets.iter().any(|t| t == &q.agent_id)
                    || agent
                        .as_ref()
                        .map(|a| agent_matches_direct_target(a, &msg.to_target))
                        .unwrap_or(false);

                if !direct_match {
                    if let Some(ref repo) = effective_repo
                        && &msg.repo_id != repo
                    {
                        continue;
                    }
                    let broadcast_match = msg.to_target == "repo"
                        || msg.to_target == "all"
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
                                            |r| {
                                                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                                            },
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
                    if !broadcast_match {
                        continue;
                    }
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
        if to_target == "repo" || to_target == "all" {
            let repo_agents = self.query_agents(&PeersListQuery {
                repo_id: Some(repo_id.to_string()),
                include_idle: Some(true),
                include_offline: Some(false),
                ..Default::default()
            })?;
            return Ok(repo_agents
                .into_iter()
                .filter(|a| a.id != from_agent)
                .map(|a| a.id)
                .collect());
        }
        if to_target == "workspace" {
            let repo_agents = self.query_agents(&PeersListQuery {
                repo_id: Some(repo_id.to_string()),
                include_idle: Some(true),
                include_offline: Some(false),
                ..Default::default()
            })?;
            let sender = repo_agents.iter().find(|a| a.id == from_agent).cloned();
            if let Some(s) = sender {
                return Ok(repo_agents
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
            let repo_agents = self.query_agents(&PeersListQuery {
                repo_id: Some(repo_id.to_string()),
                role: Some(role.to_string()),
                include_idle: Some(true),
                include_offline: Some(false),
                ..Default::default()
            })?;
            return Ok(repo_agents
                .into_iter()
                .filter(|a| a.id != from_agent)
                .map(|a| a.id)
                .collect());
        }

        // Cross-repo resolution for workspace:<name> and direct agent targets (id, prefix, name, alias).
        let all_agents = self.query_agents(&PeersListQuery {
            include_idle: Some(true),
            include_offline: Some(true),
            limit: Some(500),
            ..Default::default()
        })?;
        let non_offline: Vec<&AgentRecord> = all_agents
            .iter()
            .filter(|a| a.status != AgentStatus::Offline)
            .collect();

        if let Some(ws) = to_target.strip_prefix("workspace:") {
            let ws_matches: Vec<String> = non_offline
                .iter()
                .filter(|a| a.id != from_agent && agent_matches_workspace(a, ws))
                .map(|a| a.id.clone())
                .collect();
            if !ws_matches.is_empty() {
                return Ok(ws_matches);
            }
        }

        // 1. Exact ID match (prefer non-offline, fallback to offline so wake_status reports queued_offline)
        if let Some(found) = non_offline.iter().find(|a| a.id == to_target) {
            return Ok(vec![found.id.clone()]);
        }
        // 2. Unique ID prefix match (>= 6 chars) among non-offline
        if to_target.len() >= 6 {
            let prefix_matches: Vec<&AgentRecord> = non_offline
                .iter()
                .copied()
                .filter(|a| a.id.starts_with(to_target))
                .collect();
            if prefix_matches.len() == 1 {
                return Ok(vec![prefix_matches[0].id.clone()]);
            }
        }
        // 3. Exact case-insensitive name match among non-offline
        if let Some(found) = non_offline
            .iter()
            .find(|a| a.name.eq_ignore_ascii_case(to_target))
        {
            return Ok(vec![found.id.clone()]);
        }
        // 4. Alias or workspace_name match among non-offline
        if let Some(found) = non_offline
            .iter()
            .find(|a| a.id != from_agent && agent_matches_direct_target(a, to_target))
        {
            return Ok(vec![found.id.clone()]);
        }
        // 5. Fallback to offline agents so message is stored with their real ID and wake_status is queued_offline
        if let Some(found) = all_agents.iter().find(|a| {
            a.id == to_target
                || a.name.eq_ignore_ascii_case(to_target)
                || agent_matches_direct_target(a, to_target)
        }) {
            return Ok(vec![found.id.clone()]);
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

fn normalize_aliases(raw: Vec<String>) -> Vec<String> {
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::new();
    for item in raw {
        let trimmed = item.trim();
        if trimmed.is_empty() {
            continue;
        }
        let key = trimmed.to_ascii_lowercase();
        if seen.insert(key) {
            out.push(trimmed.to_string());
        }
    }
    out
}

fn agent_matches_workspace(a: &AgentRecord, ws: &str) -> bool {
    let ws_prefixed = format!("workspace:{}", ws);
    a.workspace_name
        .as_deref()
        .map(|w| w.eq_ignore_ascii_case(ws))
        .unwrap_or(false)
        || a.aliases
            .iter()
            .any(|al| al.eq_ignore_ascii_case(ws) || al.eq_ignore_ascii_case(&ws_prefixed))
}

fn agent_matches_direct_target(a: &AgentRecord, target: &str) -> bool {
    if a.id == target || a.name.eq_ignore_ascii_case(target) {
        return true;
    }
    if let Some(ws) = target.strip_prefix("workspace:") {
        return agent_matches_workspace(a, ws);
    }
    let ws_prefixed = format!("workspace:{}", target);
    a.aliases
        .iter()
        .any(|al| al.eq_ignore_ascii_case(target) || al.eq_ignore_ascii_case(&ws_prefixed))
        || a.workspace_name
            .as_deref()
            .map(|w| w.eq_ignore_ascii_case(target))
            .unwrap_or(false)
}

pub fn paths_disjoint(a: &[String], b: &[String]) -> bool {
    if a.is_empty() || b.is_empty() {
        return false;
    }
    let norm = |raw: &str| -> Option<String> {
        let mut s = raw.trim().replace('\\', "/");
        while let Some(rest) = s.strip_prefix("./") {
            s = rest.to_string();
        }
        loop {
            if let Some(rest) = s.strip_suffix("/**") {
                s = rest.to_string();
            } else if let Some(rest) = s.strip_suffix("/*") {
                s = rest.to_string();
            } else if let Some(rest) = s.strip_suffix('/') {
                s = rest.to_string();
            } else {
                break;
            }
        }
        if s.is_empty() || s == "." || s == "*" || s == "**" {
            None
        } else {
            Some(s)
        }
    };
    let na: Vec<Option<String>> = a.iter().map(|p| norm(p)).collect();
    let nb: Vec<Option<String>> = b.iter().map(|p| norm(p)).collect();
    if na.iter().any(|p| p.is_none()) || nb.iter().any(|p| p.is_none()) {
        return false;
    }
    for pa in na.iter().flatten() {
        for pb in nb.iter().flatten() {
            if pa == pb
                || pa
                    .strip_prefix(pb.as_str())
                    .map(|r| r.starts_with('/'))
                    .unwrap_or(false)
                || pb
                    .strip_prefix(pa.as_str())
                    .map(|r| r.starts_with('/'))
                    .unwrap_or(false)
            {
                return false;
            }
        }
    }
    true
}

/// Detect non-git/non-jj container directories (e.g. `~/local`) holding multiple projects/repos.
pub fn is_umbrella_dir(repo_id: &str, workspace_root: &str) -> bool {
    if !repo_id.starts_with("dir:") {
        return false;
    }
    let Ok(entries) = std::fs::read_dir(workspace_root) else {
        return false;
    };
    for entry in entries.flatten().take(40) {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        if let Some(name) = path.file_name().and_then(|n| n.to_str())
            && (name.starts_with("prj.") || name.starts_with("repo."))
        {
            return true;
        }
        if path.join(".git").exists() || path.join(".jj").exists() {
            return true;
        }
    }
    false
}

fn row_to_agent(r: &rusqlite::Row<'_>) -> rusqlite::Result<AgentRecord> {
    let last_turn_raw: Option<String> = r.get(12)?;
    let pending_perm_int: i64 = r.get(13)?;
    Ok(AgentRecord {
        id: r.get(0)?,
        name: r.get(1)?,
        aliases: serde_json::from_str(&r.get::<_, String>(2)?).unwrap_or_default(),
        role: r.get(3)?,
        host: r.get(4)?,
        repo_id: r.get(5)?,
        workspace_root: r.get(6)?,
        workspace_name: r.get(7)?,
        bookmark: r.get(8)?,
        cwd: r.get(9)?,
        status: str_to_enum(&r.get::<_, String>(10)?),
        turn_state: r.get(11)?,
        last_turn_at: last_turn_raw.as_deref().map(parse_dt),
        pending_permission: pending_perm_int != 0,
        last_activity: r.get(14)?,
        summary: r.get(15)?,
        claimed_paths: serde_json::from_str(&r.get::<_, String>(16)?).unwrap_or_default(),
        active_jobs: serde_json::from_str(&r.get::<_, String>(17)?).unwrap_or_default(),
        last_seen: parse_dt(&r.get::<_, String>(18)?),
        created_at: parse_dt(&r.get::<_, String>(19)?),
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

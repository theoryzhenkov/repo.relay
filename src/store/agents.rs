use super::{Store, enum_to_str, parse_dt, str_to_enum};
use crate::config::PEER_ACTIVE_TTL_SECS;
use crate::model::{
    AgentRecord, AgentStatus, HarnessRuntimeUpdate, ListMessagesQuery, ListTasksQuery,
    PeerSetRequest, PeerSummary, PeersListQuery, SituationalAwareness, Target, TaskStatus,
    WorkspaceInfo,
};
use anyhow::{Result, bail};
use chrono::{Duration, Utc};
use rusqlite::{OptionalExtension, params};

pub(crate) const AGENT_COLS: &str = "id, name, aliases, role, host, repo_id, workspace_root, workspace_name, bookmark, cwd, status, has_explicit_checkin, harness_name, harness_aliases, turn_state, last_turn_at, pending_permission, last_activity, provider, model, mode_id, thinking_option_id, summary, claimed_paths, active_jobs, last_seen, created_at";

struct RawAgentRow {
    id: String,
    explicit_name: String,
    agent_aliases: Vec<String>,
    role: Option<String>,
    host: String,
    repo_id: String,
    workspace_root: String,
    workspace_name: Option<String>,
    bookmark: Option<String>,
    cwd: String,
    explicit_status: AgentStatus,
    has_explicit_checkin: bool,
    harness_name: Option<String>,
    harness_aliases: Vec<String>,
    turn_state: Option<String>,
    last_turn_at: Option<chrono::DateTime<Utc>>,
    pending_permission: bool,
    last_activity: Option<String>,
    provider: Option<String>,
    model: Option<String>,
    mode_id: Option<String>,
    thinking_option_id: Option<String>,
    summary: Option<String>,
    claimed_paths: Vec<String>,
    active_jobs: Vec<String>,
    last_seen: chrono::DateTime<Utc>,
    created_at: chrono::DateTime<Utc>,
}

impl RawAgentRow {
    fn into_record(self) -> AgentRecord {
        let explicit_is_opaque_id = self.explicit_name == self.id && is_opaque_agent_id(&self.id);
        let name = if !self.explicit_name.is_empty() && !explicit_is_opaque_id {
            self.explicit_name
        } else if let Some(hn) = self.harness_name.filter(|s| !s.is_empty() && s.len() <= 32) {
            hn
        } else if let Some(slug) = derive_repo_slug(&self.repo_id, &self.workspace_root) {
            slug
        } else {
            self.id.clone()
        };
        let mut combined_aliases = self.agent_aliases;
        combined_aliases.extend(self.harness_aliases);
        let aliases = normalize_aliases(combined_aliases);
        let status = derive_effective_status(self.turn_state.as_deref(), self.explicit_status);

        AgentRecord {
            id: self.id,
            name,
            aliases,
            role: self.role,
            host: self.host,
            repo_id: self.repo_id,
            workspace_root: self.workspace_root,
            workspace_name: self.workspace_name,
            bookmark: self.bookmark,
            cwd: self.cwd,
            status,
            turn_state: self.turn_state,
            last_turn_at: self.last_turn_at,
            pending_permission: self.pending_permission,
            last_activity: self.last_activity,
            provider: self.provider,
            model: self.model,
            mode_id: self.mode_id,
            thinking_option_id: self.thinking_option_id,
            summary: self.summary,
            claimed_paths: self.claimed_paths,
            active_jobs: self.active_jobs,
            last_seen: self.last_seen,
            created_at: self.created_at,
        }
    }
}

/// Derive effective agent lifecycle status from harness turn_state + agent self-reported status.
fn derive_effective_status(turn_state: Option<&str>, explicit_status: AgentStatus) -> AgentStatus {
    match turn_state {
        Some("offline") => AgentStatus::Finished,
        Some("running") => AgentStatus::Active,
        Some("waiting_subagent") => AgentStatus::Blocked,
        Some("idle") | Some("closed") => match explicit_status {
            AgentStatus::Blocked => AgentStatus::Blocked,
            AgentStatus::Finished => AgentStatus::Finished,
            _ => AgentStatus::Ready,
        },
        _ => explicit_status,
    }
}

impl Store {
    /// Agent-owned presence write (`peer_set`). Never clobbers harness-owned fields.
    pub fn peer_set(&self, req: PeerSetRequest) -> Result<AgentRecord> {
        let now = Utc::now();
        let conn = self.conn.lock().expect("store lock poisoned");
        let existing: Option<RawAgentRow> = conn
            .query_row(
                &format!("SELECT {} FROM agents WHERE id = ?1", AGENT_COLS),
                params![&req.id],
                row_to_raw_agent,
            )
            .optional()?;

        if existing.is_none() && req.workspace.is_none() {
            bail!(
                "agent '{}' has not checked in yet; pass 'cwd' on your first peer_set call",
                req.id
            );
        }

        let explicit_name = req
            .name
            .or_else(|| existing.as_ref().map(|a| a.explicit_name.clone()))
            .unwrap_or_default();
        let agent_aliases = match (req.aliases, existing.as_ref()) {
            (Some(new_al), Some(prev)) => {
                let mut combined = prev.agent_aliases.clone();
                combined.extend(new_al);
                normalize_aliases(combined)
            }
            (Some(new_al), None) => normalize_aliases(new_al),
            (None, Some(prev)) => prev.agent_aliases.clone(),
            (None, None) => Vec::new(),
        };
        let role = req
            .role
            .or_else(|| existing.as_ref().and_then(|a| a.role.clone()));
        let explicit_status = req
            .status
            .clone()
            .or_else(|| existing.as_ref().map(|a| a.explicit_status.clone()))
            .unwrap_or(AgentStatus::Active);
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

        let (host, repo_id, workspace_root, workspace_name, bookmark, cwd, has_explicit_checkin) =
            if let Some(ws) = req.workspace {
                (
                    ws.host,
                    ws.repo_id,
                    ws.workspace_root,
                    ws.workspace_name,
                    ws.bookmark,
                    ws.cwd,
                    true,
                )
            } else {
                let prev = existing.as_ref().expect("checked above");
                (
                    prev.host.clone(),
                    prev.repo_id.clone(),
                    prev.workspace_root.clone(),
                    prev.workspace_name.clone(),
                    prev.bookmark.clone(),
                    prev.cwd.clone(),
                    prev.has_explicit_checkin,
                )
            };

        let harness_name = existing.as_ref().and_then(|a| a.harness_name.clone());
        let harness_aliases = existing
            .as_ref()
            .map(|a| a.harness_aliases.clone())
            .unwrap_or_default();
        // If agent explicitly sets offline/idle/working/waiting without an overriding harness turn_state,
        // keep harness turn_state untouched EXCEPT clear stale "offline" if agent actively calls peer_set.
        let mut turn_state = existing.as_ref().and_then(|a| a.turn_state.clone());
        if req.status == Some(AgentStatus::Finished) {
            turn_state = Some("offline".to_string());
        } else if turn_state.as_deref() == Some("offline") {
            turn_state = None;
        }
        let last_turn_at = existing.as_ref().and_then(|a| a.last_turn_at);
        let pending_permission = existing
            .as_ref()
            .map(|a| a.pending_permission)
            .unwrap_or(false);
        let last_activity = existing.as_ref().and_then(|a| a.last_activity.clone());
        let provider = existing.as_ref().and_then(|a| a.provider.clone());
        let model = existing.as_ref().and_then(|a| a.model.clone());
        let mode_id = existing.as_ref().and_then(|a| a.mode_id.clone());
        let thinking_option_id = existing.as_ref().and_then(|a| a.thinking_option_id.clone());
        let created_at = existing.as_ref().map(|a| a.created_at).unwrap_or(now);

        let raw = RawAgentRow {
            id: req.id,
            explicit_name,
            agent_aliases,
            role,
            host,
            repo_id,
            workspace_root,
            workspace_name,
            bookmark,
            cwd,
            explicit_status,
            has_explicit_checkin,
            harness_name,
            harness_aliases,
            turn_state,
            last_turn_at,
            pending_permission,
            last_activity,
            provider,
            model,
            mode_id,
            thinking_option_id,
            summary,
            claimed_paths,
            active_jobs,
            last_seen: now,
            created_at,
        };

        write_raw_agent(&conn, &raw)?;
        Ok(raw.into_record())
    }

    /// Returns true if the agent has explicitly set a non-opaque `name` via `peer_set`.
    pub fn has_explicit_name(&self, agent_id: &str) -> bool {
        let conn = self.conn.lock().expect("store lock poisoned");
        let name: Option<String> = conn
            .query_row(
                "SELECT name FROM agents WHERE id = ?1",
                params![agent_id],
                |r| r.get(0),
            )
            .optional()
            .ok()
            .flatten();
        match name {
            Some(n) => !n.is_empty() && !(n == agent_id && is_opaque_agent_id(agent_id)),
            None => false,
        }
    }

    /// Harness/Adapter-owned runtime observation (`POST /api/adapter/runtime` or WS frame).
    /// Never overwrites an agent's explicit `name`, `summary`, `claimed_paths`, or checked-in `workspace`.
    pub fn update_harness_runtime(&self, req: HarnessRuntimeUpdate) -> Result<AgentRecord> {
        let now = Utc::now();
        let conn = self.conn.lock().expect("store lock poisoned");
        let existing: Option<RawAgentRow> = conn
            .query_row(
                &format!("SELECT {} FROM agents WHERE id = ?1", AGENT_COLS),
                params![&req.agent_id],
                row_to_raw_agent,
            )
            .optional()?;

        if existing.is_none() && req.default_workspace.is_none() {
            bail!(
                "agent '{}' not registered; include default_workspace/default_cwd on initial runtime sync",
                req.agent_id
            );
        }

        let has_explicit_checkin = existing
            .as_ref()
            .map(|a| a.has_explicit_checkin)
            .unwrap_or(false);

        let (host, repo_id, workspace_root, workspace_name, bookmark, cwd) = if has_explicit_checkin
        {
            let prev = existing
                .as_ref()
                .expect("has_explicit_checkin implies existing");
            (
                prev.host.clone(),
                prev.repo_id.clone(),
                prev.workspace_root.clone(),
                prev.workspace_name.clone(),
                prev.bookmark.clone(),
                prev.cwd.clone(),
            )
        } else if let Some(ws) = req.default_workspace {
            (
                ws.host,
                ws.repo_id,
                ws.workspace_root,
                ws.workspace_name,
                ws.bookmark,
                ws.cwd,
            )
        } else {
            let prev = existing.as_ref().expect("checked above");
            (
                prev.host.clone(),
                prev.repo_id.clone(),
                prev.workspace_root.clone(),
                prev.workspace_name.clone(),
                prev.bookmark.clone(),
                prev.cwd.clone(),
            )
        };

        let explicit_name = existing
            .as_ref()
            .map(|a| a.explicit_name.clone())
            .unwrap_or_else(|| req.agent_id.clone());
        let agent_aliases = existing
            .as_ref()
            .map(|a| a.agent_aliases.clone())
            .unwrap_or_default();
        let role = existing.as_ref().and_then(|a| a.role.clone());
        let mut explicit_status = existing
            .as_ref()
            .map(|a| a.explicit_status.clone())
            .unwrap_or(AgentStatus::Ready);
        // When a user or wake starts a brand-new turn on a previously-finished agent, clear the
        // sticky finished flag so it returns to normal active/ready lifecycle unless it opts out again.
        if req.turn_started && explicit_status == AgentStatus::Finished {
            explicit_status = AgentStatus::Active;
        }
        let summary = existing.as_ref().and_then(|a| a.summary.clone());
        let claimed_paths = existing
            .as_ref()
            .map(|a| a.claimed_paths.clone())
            .unwrap_or_default();
        let active_jobs = existing
            .as_ref()
            .map(|a| a.active_jobs.clone())
            .unwrap_or_default();
        let created_at = existing.as_ref().map(|a| a.created_at).unwrap_or(now);

        let harness_name = req
            .default_name
            .or_else(|| existing.as_ref().and_then(|a| a.harness_name.clone()));
        let harness_aliases = req
            .workspace_aliases
            .map(normalize_aliases)
            .or_else(|| existing.as_ref().map(|a| a.harness_aliases.clone()))
            .unwrap_or_default();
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
        let provider = req
            .provider
            .filter(|s| !s.trim().is_empty())
            .or_else(|| existing.as_ref().and_then(|a| a.provider.clone()));
        let model = req
            .model
            .filter(|s| !s.trim().is_empty())
            .or_else(|| existing.as_ref().and_then(|a| a.model.clone()));
        let mode_id = req
            .mode_id
            .filter(|s| !s.trim().is_empty())
            .or_else(|| existing.as_ref().and_then(|a| a.mode_id.clone()));
        let thinking_option_id = req
            .thinking_option_id
            .filter(|s| !s.trim().is_empty())
            .or_else(|| existing.as_ref().and_then(|a| a.thinking_option_id.clone()));

        let raw = RawAgentRow {
            id: req.agent_id,
            explicit_name,
            agent_aliases,
            role,
            host,
            repo_id,
            workspace_root,
            workspace_name,
            bookmark,
            cwd,
            explicit_status,
            has_explicit_checkin,
            harness_name,
            harness_aliases,
            turn_state,
            last_turn_at,
            pending_permission,
            last_activity,
            provider,
            model,
            mode_id,
            thinking_option_id,
            summary,
            claimed_paths,
            active_jobs,
            last_seen: now,
            created_at,
        };

        write_raw_agent(&conn, &raw)?;
        Ok(raw.into_record())
    }

    pub fn get_agent(&self, identifier: &str) -> Result<Option<AgentRecord>> {
        let conn = self.conn.lock().expect("store lock poisoned");
        let exact = conn
            .query_row(
                &format!("SELECT {} FROM agents WHERE id = ?1", AGENT_COLS),
                params![identifier],
                row_to_agent,
            )
            .optional()?;
        if exact.is_some() {
            return Ok(exact);
        }
        let all = load_all_agents_ordered(&conn)?;
        let target = Target::parse(identifier);
        match_single_agent(&all, &target)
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
            if active_only && (a.status == AgentStatus::Finished || a.last_seen < cutoff) {
                continue;
            }
            out.push(a);
        }
        Ok(out)
    }

    /// Cross-repo peer discovery keeping non-Finished (ready/blocked/active) agents discoverable and addressable.
    pub fn query_agents(&self, q: &PeersListQuery) -> Result<Vec<AgentRecord>> {
        let conn = self.conn.lock().expect("store lock poisoned");
        let mut stmt = conn.prepare(&format!(
            "SELECT {} FROM agents ORDER BY last_seen DESC",
            AGENT_COLS
        ))?;
        let rows = stmt.query_map([], row_to_agent)?;

        let include_ready = q.include_ready.unwrap_or(true);
        let include_finished = q.include_finished.unwrap_or(false);
        let limit = q.limit.unwrap_or(100);
        let needle = q
            .query
            .as_deref()
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty());

        let mut out = Vec::new();
        for row in rows {
            let a = row?;
            if !include_finished && a.status == AgentStatus::Finished {
                continue;
            }
            if !include_ready && a.status == AgentStatus::Ready {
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
                        .unwrap_or(false)
                    || a.last_activity
                        .as_deref()
                        .map(|s| s.to_ascii_lowercase().contains(n))
                        .unwrap_or(false)
                    || a.provider
                        .as_deref()
                        .map(|s| s.to_ascii_lowercase().contains(n))
                        .unwrap_or(false)
                    || a.model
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
                && p.status == AgentStatus::Active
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
                provider: p.provider,
                model: p.model,
                mode_id: p.mode_id,
                thinking_option_id: p.thinking_option_id,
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
                all: Some(false),
                unread_only: Some(true),
                mark_read: Some(false),
                limit: Some(100),
            })?
            .len();

        let open_tasks = self
            .list_tasks(&ListTasksQuery {
                repo_id: agent.repo_id.clone(),
                task_id: None,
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

    /// Single canonical target resolver used by messaging and inspection (supports comma-separated groups).
    pub(crate) fn resolve_targets(
        &self,
        repo_id: &str,
        from_agent: &str,
        raw_target: &str,
    ) -> Result<Vec<String>> {
        let target = Target::parse(raw_target);
        self.resolve_parsed_target(repo_id, from_agent, &target, raw_target)
    }

    fn resolve_parsed_target(
        &self,
        repo_id: &str,
        from_agent: &str,
        target: &Target,
        raw_target: &str,
    ) -> Result<Vec<String>> {
        match target {
            Target::Group(items) => {
                let mut seen = std::collections::HashSet::new();
                let mut out = Vec::new();
                for sub in items {
                    let sub_raw = match sub {
                        Target::Direct(s) | Target::Workspace(s) | Target::BroadcastRole(s) => {
                            s.as_str()
                        }
                        _ => raw_target,
                    };
                    for id in self.resolve_parsed_target(repo_id, from_agent, sub, sub_raw)? {
                        if id != from_agent && seen.insert(id.clone()) {
                            out.push(id);
                        }
                    }
                }
                Ok(out)
            }
            Target::BroadcastRepo => {
                let repo_agents = self.query_agents(&PeersListQuery {
                    repo_id: Some(repo_id.to_string()),
                    include_ready: Some(true),
                    include_finished: Some(false),
                    ..Default::default()
                })?;
                Ok(repo_agents
                    .into_iter()
                    .filter(|a| a.id != from_agent)
                    .map(|a| a.id)
                    .collect())
            }
            Target::BroadcastWorkspace => {
                let repo_agents = self.query_agents(&PeersListQuery {
                    repo_id: Some(repo_id.to_string()),
                    include_ready: Some(true),
                    include_finished: Some(false),
                    ..Default::default()
                })?;
                let Some(sender) = repo_agents.iter().find(|a| a.id == from_agent).cloned() else {
                    return Ok(vec![]);
                };
                Ok(repo_agents
                    .into_iter()
                    .filter(|a| {
                        a.id != from_agent
                            && a.host == sender.host
                            && a.workspace_root == sender.workspace_root
                    })
                    .map(|a| a.id)
                    .collect())
            }
            Target::BroadcastRole(role) => {
                let repo_agents = self.query_agents(&PeersListQuery {
                    repo_id: Some(repo_id.to_string()),
                    role: Some(role.clone()),
                    include_ready: Some(true),
                    include_finished: Some(false),
                    ..Default::default()
                })?;
                Ok(repo_agents
                    .into_iter()
                    .filter(|a| a.id != from_agent)
                    .map(|a| a.id)
                    .collect())
            }
            Target::Workspace(ws) => {
                let conn = self.conn.lock().expect("store lock poisoned");
                let all = load_all_agents_ordered(&conn)?;
                let matches: Vec<String> = all
                    .iter()
                    .filter(|a| {
                        a.status != AgentStatus::Finished
                            && a.id != from_agent
                            && agent_matches_workspace(a, ws)
                    })
                    .map(|a| a.id.clone())
                    .collect();
                if !matches.is_empty() {
                    return Ok(matches);
                }
                if let Some(found) = match_single_agent(&all, target)? {
                    return Ok(vec![found.id]);
                }
                Ok(vec![raw_target.to_string()])
            }
            Target::Direct(needle) => {
                let conn = self.conn.lock().expect("store lock poisoned");
                let all = load_all_agents_ordered(&conn)?;
                if let Some(found) = match_single_agent(&all, target)? {
                    return Ok(vec![found.id]);
                }
                Ok(vec![needle.clone()])
            }
        }
    }
}

fn write_raw_agent(conn: &rusqlite::Connection, raw: &RawAgentRow) -> Result<()> {
    conn.execute(
        r#"
        INSERT INTO agents (
            id, name, aliases, role, host, repo_id, workspace_root, workspace_name, bookmark,
            cwd, status, has_explicit_checkin, harness_name, harness_aliases,
            turn_state, last_turn_at, pending_permission, last_activity,
            provider, model, mode_id, thinking_option_id,
            summary, claimed_paths, active_jobs, last_seen, created_at
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27)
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
            has_explicit_checkin = excluded.has_explicit_checkin,
            harness_name = excluded.harness_name,
            harness_aliases = excluded.harness_aliases,
            turn_state = excluded.turn_state,
            last_turn_at = excluded.last_turn_at,
            pending_permission = excluded.pending_permission,
            last_activity = excluded.last_activity,
            provider = excluded.provider,
            model = excluded.model,
            mode_id = excluded.mode_id,
            thinking_option_id = excluded.thinking_option_id,
            summary = excluded.summary,
            claimed_paths = excluded.claimed_paths,
            active_jobs = excluded.active_jobs,
            last_seen = excluded.last_seen
        "#,
        params![
            &raw.id,
            &raw.explicit_name,
            serde_json::to_string(&raw.agent_aliases)?,
            &raw.role,
            &raw.host,
            &raw.repo_id,
            &raw.workspace_root,
            &raw.workspace_name,
            &raw.bookmark,
            &raw.cwd,
            enum_to_str(&raw.explicit_status),
            if raw.has_explicit_checkin { 1 } else { 0 },
            &raw.harness_name,
            serde_json::to_string(&raw.harness_aliases)?,
            &raw.turn_state,
            raw.last_turn_at.map(|d| d.to_rfc3339()),
            if raw.pending_permission { 1 } else { 0 },
            &raw.last_activity,
            &raw.provider,
            &raw.model,
            &raw.mode_id,
            &raw.thinking_option_id,
            &raw.summary,
            serde_json::to_string(&raw.claimed_paths)?,
            serde_json::to_string(&raw.active_jobs)?,
            raw.last_seen.to_rfc3339(),
            raw.created_at.to_rfc3339(),
        ],
    )?;
    Ok(())
}

fn load_all_agents_ordered(conn: &rusqlite::Connection) -> Result<Vec<AgentRecord>> {
    let mut stmt = conn.prepare(&format!(
        "SELECT {} FROM agents ORDER BY last_seen DESC",
        AGENT_COLS
    ))?;
    let rows = stmt.query_map([], row_to_agent)?;
    let mut all = Vec::new();
    for r in rows {
        all.push(r?);
    }
    Ok(all)
}

/// Prefer non-finished agents first, then fall back to finished agents so `wake_status` reports `queued_offline`.
/// Find the one agent a target names, preferring agents that have not finished.
/// A target that names several is an error, because picking one would deliver to
/// whichever happened to be seen last.
fn match_single_agent(all: &[AgentRecord], target: &Target) -> Result<Option<AgentRecord>> {
    let non_finished: Vec<&AgentRecord> = all
        .iter()
        .filter(|a| a.status != AgentStatus::Finished)
        .collect();
    if let Some(found) = match_in_slice(&non_finished, target)? {
        return Ok(Some(found.clone()));
    }
    let refs: Vec<&AgentRecord> = all.iter().collect();
    Ok(match_in_slice(&refs, target)?.cloned())
}

fn match_in_slice<'a>(
    agents: &[&'a AgentRecord],
    target: &Target,
) -> Result<Option<&'a AgentRecord>> {
    let only = |needle: &str, matches: &dyn Fn(&AgentRecord) -> bool| {
        let found: Vec<&'a AgentRecord> = agents.iter().copied().filter(|a| matches(a)).collect();
        match found.as_slice() {
            [] => Ok(None),
            [one] => Ok(Some(*one)),
            several => Err(ambiguous_target(needle, several)),
        }
    };
    match target {
        Target::Workspace(ws) => only(ws, &|a| agent_matches_workspace(a, ws)),
        Target::Direct(needle) => {
            if let Some(a) = agents.iter().copied().find(|a| a.id == *needle) {
                return Ok(Some(a));
            }
            if let Some(a) = only(needle, &|a| a.name.eq_ignore_ascii_case(needle))? {
                return Ok(Some(a));
            }
            if needle.len() >= 6
                && let Some(a) = only(needle, &|a| a.id.starts_with(needle.as_str()))?
            {
                return Ok(Some(a));
            }
            only(needle, &|a| agent_matches_workspace(a, needle))
        }
        _ => Ok(None),
    }
}

fn ambiguous_target(needle: &str, found: &[&AgentRecord]) -> anyhow::Error {
    let candidates: Vec<String> = found
        .iter()
        .take(5)
        .map(|a| {
            format!(
                "{} ({} on {}, {}, last seen {})",
                a.id,
                a.name,
                a.host,
                a.workspace_root,
                a.last_seen.format("%Y-%m-%d %H:%M UTC")
            )
        })
        .collect();
    anyhow::anyhow!(
        "'{}' matches {} agents; use an agent id instead: {}",
        needle,
        found.len(),
        candidates.join("; ")
    )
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

fn derive_repo_slug(repo_id: &str, workspace_root: &str) -> Option<String> {
    let raw = repo_id
        .rsplit('/')
        .next()
        .filter(|s| !s.is_empty() && *s != ".git")
        .or_else(|| workspace_root.rsplit('/').next())?;
    let trimmed = raw
        .trim_end_matches(".git")
        .strip_prefix("repo.")
        .unwrap_or(raw.trim_end_matches(".git"))
        .strip_prefix("prj.")
        .unwrap_or(
            raw.trim_end_matches(".git")
                .strip_prefix("repo.")
                .unwrap_or(raw.trim_end_matches(".git")),
        );
    if trimmed.is_empty() || trimmed.starts_with('.') {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn is_opaque_agent_id(id: &str) -> bool {
    uuid::Uuid::parse_str(id).is_ok()
        || id.starts_with("agent-")
        || id.starts_with("agy-")
        || id.starts_with("pi-")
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

fn row_to_raw_agent(r: &rusqlite::Row<'_>) -> rusqlite::Result<RawAgentRow> {
    let has_exp_int: i64 = r.get(11)?;
    let last_turn_raw: Option<String> = r.get(15)?;
    let pending_perm_int: i64 = r.get(16)?;
    Ok(RawAgentRow {
        id: r.get(0)?,
        explicit_name: r.get(1)?,
        agent_aliases: serde_json::from_str(&r.get::<_, String>(2)?).unwrap_or_default(),
        role: r.get(3)?,
        host: r.get(4)?,
        repo_id: r.get(5)?,
        workspace_root: r.get(6)?,
        workspace_name: r.get(7)?,
        bookmark: r.get(8)?,
        cwd: r.get(9)?,
        explicit_status: str_to_enum(&r.get::<_, String>(10)?),
        has_explicit_checkin: has_exp_int != 0,
        harness_name: r.get(12)?,
        harness_aliases: serde_json::from_str(&r.get::<_, String>(13)?).unwrap_or_default(),
        turn_state: r.get(14)?,
        last_turn_at: last_turn_raw.as_deref().map(parse_dt),
        pending_permission: pending_perm_int != 0,
        last_activity: r.get(17)?,
        provider: r.get(18)?,
        model: r.get(19)?,
        mode_id: r.get(20)?,
        thinking_option_id: r.get(21)?,
        summary: r.get(22)?,
        claimed_paths: serde_json::from_str(&r.get::<_, String>(23)?).unwrap_or_default(),
        active_jobs: serde_json::from_str(&r.get::<_, String>(24)?).unwrap_or_default(),
        last_seen: parse_dt(&r.get::<_, String>(25)?),
        created_at: parse_dt(&r.get::<_, String>(26)?),
    })
}

fn row_to_agent(r: &rusqlite::Row<'_>) -> rusqlite::Result<AgentRecord> {
    Ok(row_to_raw_agent(r)?.into_record())
}

use super::{Store, enum_to_str, parse_dt, str_to_enum};
use crate::model::{
    AskWatcherRecord, ListMessagesQuery, MessageKind, MessageRecord, PendingAsk,
    SendMessageRequest, Target, UnreadWakeup,
};
use anyhow::Result;
use chrono::{DateTime, Duration, Utc};
use rusqlite::{Connection, OptionalExtension, params};
use uuid::Uuid;

/// Backfill normalized `message_targets` rows for databases upgraded from v0.1 JSON arrays.
pub(crate) fn backfill_message_targets(conn: &Connection) -> Result<()> {
    let mut stmt = conn.prepare(
        r#"
        SELECT m.id, m.from_agent, m.to_target, m.read_by, m.resolved_targets, m.delivered_to, m.created_at
        FROM messages m
        WHERE NOT EXISTS (SELECT 1 FROM message_targets mt WHERE mt.message_id = m.id)
        "#,
    )?;
    let rows: Vec<(String, String, String, String, String, String, String)> = stmt
        .query_map([], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
            ))
        })?
        .collect::<std::result::Result<_, _>>()?;
    drop(stmt);

    for (msg_id, from_agent, to_target, read_raw, resolved_raw, delivered_raw, created_at) in rows {
        let read_by: Vec<String> = serde_json::from_str(&read_raw).unwrap_or_default();
        let mut resolved: Vec<String> = serde_json::from_str(&resolved_raw).unwrap_or_default();
        let delivered: Vec<String> = serde_json::from_str(&delivered_raw).unwrap_or_default();
        if resolved.is_empty()
            && !matches!(to_target.as_str(), "repo" | "all" | "workspace")
            && !to_target.starts_with("role:")
        {
            resolved.push(to_target);
        }
        // Always record sender as having read their own message.
        let _ = conn.execute(
            "INSERT OR IGNORE INTO message_targets (message_id, agent_id, delivered_at, read_at) VALUES (?1, ?2, ?3, ?3)",
            params![&msg_id, &from_agent, &created_at],
        );
        for target in resolved {
            let deliv = if delivered.iter().any(|d| d == &target) {
                Some(created_at.as_str())
            } else {
                None
            };
            let read = if read_by.iter().any(|r| r == &target) {
                Some(created_at.as_str())
            } else {
                None
            };
            let _ = conn.execute(
                "INSERT OR IGNORE INTO message_targets (message_id, agent_id, delivered_at, read_at) VALUES (?1, ?2, ?3, ?4)",
                params![&msg_id, &target, deliv, read],
            );
        }
    }
    Ok(())
}

impl Store {
    pub fn create_message(&self, req: SendMessageRequest) -> Result<(MessageRecord, Vec<String>)> {
        let now = Utc::now();
        let now_str = now.to_rfc3339();
        let id = format!("msg_{}", &Uuid::new_v4().simple().to_string()[..12]);
        let is_group = Target::parse(&req.to_target).is_group();
        let thread_id = match (&req.kind, req.thread_id) {
            (_, Some(t)) => Some(t),
            (MessageKind::Ask, None) => Some(format!(
                "thr_{}",
                &Uuid::new_v4().simple().to_string()[..10]
            )),
            (_, None) if is_group => Some(format!(
                "thr_{}",
                &Uuid::new_v4().simple().to_string()[..10]
            )),
            _ => None,
        };
        let notify_on_idle = req.notify_on_idle.unwrap_or(false);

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
            read_by: vec![req.from_agent.clone()],
            created_at: now,
        };

        let conn = self.conn.lock().expect("store lock poisoned");
        conn.execute(
            r#"
            INSERT INTO messages (
                id, repo_id, thread_id, from_agent, to_target, kind, priority, body, read_by, resolved_targets, delivered_to, created_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, '[]', ?11)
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
                &now_str,
            ],
        )?;

        // Sender row (marked delivered & read).
        conn.execute(
            "INSERT OR IGNORE INTO message_targets (message_id, agent_id, delivered_at, read_at) VALUES (?1, ?2, ?3, ?3)",
            params![&rec.id, &rec.from_agent, &now_str],
        )?;
        // Recipient rows (pending delivery & unread).
        for target in &targets {
            if target != &rec.from_agent {
                conn.execute(
                    "INSERT OR IGNORE INTO message_targets (message_id, agent_id, delivered_at, read_at) VALUES (?1, ?2, NULL, NULL)",
                    params![&rec.id, target],
                )?;
            }
        }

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
                        params![tid, &rec.repo_id, &rec.from_agent, target, &now_str],
                    )?;
                }
            }
        } else if rec.kind == MessageKind::Reply
            && let Some(ref tid) = rec.thread_id
        {
            let _ = conn.execute(
                "UPDATE ask_watchers SET notified = 1 WHERE thread_id = ?1",
                params![tid],
            );
        }

        Ok((rec, targets))
    }

    pub fn ack_message_wake(&self, message_id: &str, agent_id: &str) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        let conn = self.conn.lock().expect("store lock poisoned");
        conn.execute(
            "UPDATE message_targets SET delivered_at = COALESCE(delivered_at, ?3) WHERE message_id = ?1 AND agent_id = ?2",
            params![message_id, agent_id, &now],
        )?;
        Ok(())
    }

    pub fn list_recent_unread_wakeups(&self, since_secs: i64) -> Result<Vec<UnreadWakeup>> {
        let cutoff = (Utc::now() - Duration::seconds(since_secs.clamp(10, 86_400))).to_rfc3339();
        let conn = self.conn.lock().expect("store lock poisoned");
        let mut stmt = conn.prepare(
            r#"
            SELECT m.id, m.repo_id, m.thread_id, m.from_agent, m.to_target, m.kind, m.priority, m.body, m.created_at, mt.agent_id
            FROM messages m
            INNER JOIN message_targets mt ON mt.message_id = m.id
            WHERE mt.delivered_at IS NULL
              AND mt.read_at IS NULL
              AND mt.agent_id != m.from_agent
              AND m.created_at >= ?1
            ORDER BY m.created_at ASC
            LIMIT 200
            "#,
        )?;
        let rows = stmt.query_map(params![&cutoff], |r| {
            let msg = MessageRecord {
                id: r.get(0)?,
                repo_id: r.get(1)?,
                thread_id: r.get(2)?,
                from_agent: r.get(3)?,
                to_target: r.get(4)?,
                kind: str_to_enum(&r.get::<_, String>(5)?),
                priority: str_to_enum(&r.get::<_, String>(6)?),
                body: r.get(7)?,
                read_by: Vec::new(),
                created_at: parse_dt(&r.get::<_, String>(8)?),
            };
            let target_agent: String = r.get(9)?;
            Ok((msg, target_agent))
        })?;

        let mut grouped: Vec<UnreadWakeup> = Vec::new();
        for row in rows {
            let (msg, target) = row?;
            if let Some(last) = grouped.last_mut()
                && last.message.id == msg.id
            {
                if !last.target_agents.iter().any(|t| t == &target) {
                    last.target_agents.push(target);
                }
            } else {
                grouped.push(UnreadWakeup {
                    message: msg,
                    target_agents: vec![target],
                });
            }
        }
        Ok(grouped)
    }

    pub fn list_pending_ask_watchers(&self, target_agent: &str) -> Result<Vec<AskWatcherRecord>> {
        let cutoff = (Utc::now() - Duration::seconds(3600)).to_rfc3339();
        let conn = self.conn.lock().expect("store lock poisoned");
        let mut stmt = conn.prepare(
            "SELECT thread_id, repo_id, asker_agent, target_agent, created_at FROM ask_watchers WHERE target_agent = ?1 AND notified = 0 AND created_at >= ?2 ORDER BY created_at ASC",
        )?;
        let rows = stmt.query_map(params![target_agent, &cutoff], |r| {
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
            out.push(r?);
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

    /// Resolve a thread's repo_id and all distinct participant agent IDs (senders + resolved targets).
    pub fn resolve_thread_participants(
        &self,
        thread_id: &str,
    ) -> Result<Option<(String, Vec<String>)>> {
        let conn = self.conn.lock().expect("store lock poisoned");
        let root_repo: Option<String> = conn
            .query_row(
                "SELECT repo_id FROM messages WHERE thread_id = ?1 ORDER BY created_at ASC LIMIT 1",
                params![thread_id],
                |r| r.get::<_, String>(0),
            )
            .optional()?;
        let Some(repo_id) = root_repo else {
            return Ok(None);
        };

        let mut seen = std::collections::HashSet::new();
        let mut participants = Vec::new();
        let mut stmt = conn.prepare(
            r#"
            SELECT agent_id FROM (
                SELECT from_agent AS agent_id, created_at AS ts
                FROM messages
                WHERE thread_id = ?1
                UNION ALL
                SELECT mt.agent_id AS agent_id, m.created_at AS ts
                FROM messages m
                INNER JOIN message_targets mt ON mt.message_id = m.id
                WHERE m.thread_id = ?1
            )
            ORDER BY ts ASC
            "#,
        )?;
        let rows = stmt.query_map(params![thread_id], |r| r.get::<_, String>(0))?;
        for r in rows {
            let aid = r?;
            if !aid.is_empty() && seen.insert(aid.clone()) {
                participants.push(aid);
            }
        }
        Ok(Some((repo_id, participants)))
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
              AND m.created_at >= ?2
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
        let rows = stmt.query_map(params![agent_id, cutoff.to_rfc3339()], |r| {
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

    /// Indexed SQL query over `messages` + `message_targets` (no global 500-row cap, atomic read marking).
    pub fn list_messages(&self, q: &ListMessagesQuery) -> Result<Vec<MessageRecord>> {
        let agent = self.get_agent(&q.agent_id)?;
        let effective_repo = q
            .repo_id
            .clone()
            .or_else(|| agent.as_ref().map(|a| a.repo_id.clone()));
        let show_all = q.all.unwrap_or(false);
        let unread_only = q.unread_only.unwrap_or(false);
        let limit = q.limit.unwrap_or(50).min(500) as i64;

        let conn = self.conn.lock().expect("store lock poisoned");
        let mut matched: Vec<MessageRecord> = if let Some(ref tid) = q.thread_id {
            let mut stmt = conn.prepare(
                r#"
                SELECT m.id, m.repo_id, m.thread_id, m.from_agent, m.to_target, m.kind, m.priority, m.body, m.created_at
                FROM messages m
                LEFT JOIN message_targets mt ON mt.message_id = m.id AND mt.agent_id = ?2
                WHERE m.thread_id = ?1
                  AND (?3 = 0 OR (mt.read_at IS NULL AND m.from_agent != ?2))
                ORDER BY m.created_at DESC
                LIMIT ?4
                "#,
            )?;
            stmt.query_map(
                params![tid, &q.agent_id, if unread_only { 1 } else { 0 }, limit],
                row_to_message_base,
            )?
            .collect::<std::result::Result<_, _>>()?
        } else if show_all {
            // `all: true`: observe all messages across repos (or filtered by explicit `q.repo_id`).
            let mut stmt = conn.prepare(
                r#"
                SELECT m.id, m.repo_id, m.thread_id, m.from_agent, m.to_target, m.kind, m.priority, m.body, m.created_at
                FROM messages m
                LEFT JOIN message_targets mt ON mt.message_id = m.id AND mt.agent_id = ?1
                WHERE (?2 IS NULL OR m.repo_id = ?2)
                  AND (?3 = 0 OR (mt.read_at IS NULL AND m.from_agent != ?1))
                ORDER BY m.created_at DESC
                LIMIT ?4
                "#,
            )?;
            stmt.query_map(
                params![
                    &q.agent_id,
                    q.repo_id.as_deref(),
                    if unread_only { 1 } else { 0 },
                    limit
                ],
                row_to_message_base,
            )?
            .collect::<std::result::Result<_, _>>()?
        } else {
            // Standard inbox: all direct/targeted messages across ANY repo + repo broadcasts for caller's repo.
            let mut stmt = conn.prepare(
                r#"
                SELECT DISTINCT m.id, m.repo_id, m.thread_id, m.from_agent, m.to_target, m.kind, m.priority, m.body, m.created_at
                FROM messages m
                LEFT JOIN message_targets mt ON mt.message_id = m.id AND mt.agent_id = ?1
                WHERE (
                    mt.agent_id = ?1
                    OR m.from_agent = ?1
                    OR m.to_target = ?1
                    OR (m.to_target IN ('repo', 'all') AND (?2 IS NULL OR m.repo_id = ?2))
                )
                  AND (?3 = 0 OR (mt.read_at IS NULL AND m.from_agent != ?1))
                ORDER BY m.created_at DESC
                LIMIT ?4
                "#,
            )?;
            stmt.query_map(
                params![
                    &q.agent_id,
                    effective_repo.as_deref(),
                    if unread_only { 1 } else { 0 },
                    limit
                ],
                row_to_message_base,
            )?
            .collect::<std::result::Result<_, _>>()?
        };

        let mark_read = q.mark_read.unwrap_or(!show_all);
        let now_str = Utc::now().to_rfc3339();
        if mark_read {
            for m in &matched {
                conn.execute(
                    r#"
                    INSERT INTO message_targets (message_id, agent_id, delivered_at, read_at)
                    VALUES (?1, ?2, ?3, ?3)
                    ON CONFLICT(message_id, agent_id) DO UPDATE SET
                        delivered_at = COALESCE(delivered_at, excluded.delivered_at),
                        read_at = COALESCE(read_at, excluded.read_at)
                    "#,
                    params![&m.id, &q.agent_id, &now_str],
                )?;
            }
        }

        // Populate `read_by` from `message_targets` cleanly.
        let mut read_stmt = conn.prepare(
            "SELECT agent_id FROM message_targets WHERE message_id = ?1 AND read_at IS NOT NULL",
        )?;
        for m in &mut matched {
            m.read_by = read_stmt
                .query_map(params![&m.id], |r| r.get::<_, String>(0))?
                .collect::<std::result::Result<Vec<_>, _>>()?;
        }

        matched.reverse(); // chronological order
        Ok(matched)
    }
}

fn row_to_message_base(r: &rusqlite::Row<'_>) -> rusqlite::Result<MessageRecord> {
    Ok(MessageRecord {
        id: r.get(0)?,
        repo_id: r.get(1)?,
        thread_id: r.get(2)?,
        from_agent: r.get(3)?,
        to_target: r.get(4)?,
        kind: str_to_enum(&r.get::<_, String>(5)?),
        priority: str_to_enum(&r.get::<_, String>(6)?),
        body: r.get(7)?,
        read_by: Vec::new(),
        created_at: parse_dt(&r.get::<_, String>(8)?),
    })
}

use super::Store;
use anyhow::Result;
use chrono::{Duration, Utc};
use rusqlite::{Connection, params};
use serde::Serialize;

/// Agents explicitly marked `finished` are dropped after this many days of silence.
const FINISHED_AGENT_GRACE_DAYS: i64 = 7;
/// Unanswered `notify_on_idle` watchers older than this are dropped.
const ASK_WATCHER_MAX_AGE_HOURS: i64 = 24;
/// Done/cancelled tasks are kept this many times longer than messages.
const CLOSED_TASK_RETENTION_FACTOR: i64 = 3;

/// What the retention sweep removes. Shared context is never pruned: agents write it on purpose.
#[derive(Debug, Clone, Copy)]
pub struct RetentionPolicy {
    /// Messages and long-silent agents older than this are pruned. `0` keeps everything.
    pub retention_days: i64,
}

impl RetentionPolicy {
    pub fn new(retention_days: i64) -> Self {
        Self {
            retention_days: retention_days.max(0),
        }
    }

    pub fn enabled(&self) -> bool {
        self.retention_days > 0
    }
}

#[derive(Debug, Clone, Default, Serialize, PartialEq, Eq)]
pub struct GcReport {
    pub dry_run: bool,
    pub retention_days: i64,
    pub messages: usize,
    pub message_targets: usize,
    pub agents: usize,
    pub ask_watchers: usize,
    pub tasks: usize,
}

impl GcReport {
    pub fn total(&self) -> usize {
        self.messages + self.message_targets + self.agents + self.ask_watchers + self.tasks
    }
}

struct Cutoffs {
    messages: String,
    stale_agents: String,
    finished_agents: String,
    ask_watchers: String,
    closed_tasks: String,
}

impl Cutoffs {
    fn new(policy: &RetentionPolicy) -> Self {
        let now = Utc::now();
        let days = policy.retention_days;
        Self {
            messages: (now - Duration::days(days)).to_rfc3339(),
            stale_agents: (now - Duration::days(days)).to_rfc3339(),
            finished_agents: (now - Duration::days(FINISHED_AGENT_GRACE_DAYS.min(days)))
                .to_rfc3339(),
            ask_watchers: (now - Duration::hours(ASK_WATCHER_MAX_AGE_HOURS)).to_rfc3339(),
            closed_tasks: (now - Duration::days(days * CLOSED_TASK_RETENTION_FACTOR)).to_rfc3339(),
        }
    }
}

const OLD_MESSAGES: &str = "SELECT id FROM messages WHERE created_at < ?1";

/// Agents silent past `stale` (or `finished` and silent past `finished`), excluding any agent
/// still assigned to an open task. Placeholders are passed in so the query can be embedded.
fn prunable_agents(stale: &str, finished: &str) -> String {
    format!(
        "SELECT id FROM agents
         WHERE (last_seen < {stale} OR (status = 'finished' AND last_seen < {finished}))
           AND id NOT IN (
             SELECT assignee FROM tasks
             WHERE assignee IS NOT NULL AND status NOT IN ('done', 'cancelled')
           )
           AND name NOT IN (
             SELECT assignee FROM tasks
             WHERE assignee IS NOT NULL AND status NOT IN ('done', 'cancelled')
           )"
    )
}

fn count(conn: &Connection, sql: &str, args: impl rusqlite::Params) -> Result<usize> {
    let n: i64 = conn.query_row(sql, args, |r| r.get(0))?;
    Ok(n as usize)
}

impl Store {
    /// Prune old messages, long-silent agents, stale ask watchers, and closed tasks.
    /// With `dry_run`, only counts what would be removed.
    pub fn gc(&self, policy: &RetentionPolicy, dry_run: bool) -> Result<GcReport> {
        let mut report = GcReport {
            dry_run,
            retention_days: policy.retention_days,
            ..GcReport::default()
        };
        if !policy.enabled() {
            return Ok(report);
        }
        let c = Cutoffs::new(policy);
        let mut conn = self.conn.lock().expect("store lock poisoned");

        report.messages = count(
            &conn,
            &format!("SELECT count(*) FROM ({OLD_MESSAGES})"),
            params![c.messages],
        )?;
        report.agents = count(
            &conn,
            &format!("SELECT count(*) FROM ({})", prunable_agents("?1", "?2")),
            params![c.stale_agents, c.finished_agents],
        )?;
        report.message_targets = count(
            &conn,
            &format!(
                "SELECT count(*) FROM message_targets
                 WHERE message_id IN ({OLD_MESSAGES})
                    OR agent_id IN ({})",
                prunable_agents("?2", "?3")
            ),
            params![c.messages, c.stale_agents, c.finished_agents],
        )?;
        report.ask_watchers = count(
            &conn,
            "SELECT count(*) FROM ask_watchers WHERE created_at < ?1",
            params![c.ask_watchers],
        )?;
        report.tasks = count(
            &conn,
            "SELECT count(*) FROM tasks WHERE status IN ('done', 'cancelled') AND updated_at < ?1",
            params![c.closed_tasks],
        )?;

        if dry_run || report.total() == 0 {
            return Ok(report);
        }

        let tx = conn.transaction()?;
        tx.execute(
            &format!("DELETE FROM message_targets WHERE message_id IN ({OLD_MESSAGES})"),
            params![c.messages],
        )?;
        tx.execute(
            "DELETE FROM messages WHERE created_at < ?1",
            params![c.messages],
        )?;
        tx.execute(
            &format!(
                "CREATE TEMP TABLE gc_agents AS {}",
                prunable_agents("?1", "?2")
            ),
            params![c.stale_agents, c.finished_agents],
        )?;
        tx.execute(
            "DELETE FROM message_targets WHERE agent_id IN (SELECT id FROM gc_agents)",
            [],
        )?;
        tx.execute(
            "DELETE FROM ask_watchers
             WHERE target_agent IN (SELECT id FROM gc_agents)
                OR asker_agent IN (SELECT id FROM gc_agents)",
            [],
        )?;
        tx.execute(
            "DELETE FROM agents WHERE id IN (SELECT id FROM gc_agents)",
            [],
        )?;
        tx.execute("DROP TABLE gc_agents", [])?;
        tx.execute(
            "DELETE FROM ask_watchers WHERE created_at < ?1",
            params![c.ask_watchers],
        )?;
        tx.execute(
            "DELETE FROM tasks WHERE status IN ('done', 'cancelled') AND updated_at < ?1",
            params![c.closed_tasks],
        )?;
        tx.commit()?;

        // Return freed pages to the OS and shrink the WAL back down.
        let _ = conn.execute_batch("PRAGMA incremental_vacuum;");
        let _ = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()));
        Ok(report)
    }
}

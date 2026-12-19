mod agents;
mod context;
mod messages;
mod retention;
mod tasks;

pub use agents::{is_umbrella_dir, paths_disjoint};
pub use retention::{GcReport, RetentionPolicy};

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use rusqlite::Connection;
use std::path::Path;
use std::sync::{Arc, Mutex};

/// On-disk schema version stored in `PRAGMA user_version`. Bump when the schema changes so an
/// older binary refuses to open a newer database instead of silently misreading it.
pub const SCHEMA_VERSION: i64 = 1;
/// Cap the WAL file at 8 MiB after checkpoints so it never grows without bound.
const JOURNAL_SIZE_LIMIT_BYTES: i64 = 8 * 1024 * 1024;

#[derive(Clone)]
pub struct Store {
    pub(crate) conn: Arc<Mutex<Connection>>,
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
        let on_disk_version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if on_disk_version > SCHEMA_VERSION {
            bail!(
                "this relay database uses schema version {on_disk_version}, but this relay binary \
                 only understands up to {SCHEMA_VERSION}; upgrade relay (or point --db at a \
                 different file)"
            );
        }

        // Enable incremental auto-vacuum so pruned rows shrink the file. Switching an existing
        // database requires a one-time VACUUM, which must run before WAL mode is enabled.
        let auto_vacuum: i64 = conn.query_row("PRAGMA auto_vacuum", [], |r| r.get(0))?;
        if auto_vacuum != 2 {
            conn.execute_batch("PRAGMA auto_vacuum = INCREMENTAL; VACUUM;")?;
        }
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "busy_timeout", 5000)?;
        conn.pragma_update(None, "journal_size_limit", JOURNAL_SIZE_LIMIT_BYTES)?;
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
                has_explicit_checkin INTEGER NOT NULL DEFAULT 0,
                harness_name TEXT,
                harness_aliases TEXT NOT NULL DEFAULT '[]',
                turn_state TEXT,
                last_turn_at TEXT,
                pending_permission INTEGER NOT NULL DEFAULT 0,
                last_activity TEXT,
                provider TEXT,
                model TEXT,
                mode_id TEXT,
                thinking_option_id TEXT,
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

            CREATE TABLE IF NOT EXISTS message_targets (
                message_id TEXT NOT NULL,
                agent_id TEXT NOT NULL,
                delivered_at TEXT,
                read_at TEXT,
                PRIMARY KEY (message_id, agent_id)
            );
            CREATE INDEX IF NOT EXISTS idx_msg_targets_agent_read ON message_targets(agent_id, read_at);
            CREATE INDEX IF NOT EXISTS idx_msg_targets_agent_deliv ON message_targets(agent_id, delivered_at);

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

        // Forward-compatible column migrations for existing SQLite databases.
        let migrations = [
            "ALTER TABLE agents ADD COLUMN aliases TEXT NOT NULL DEFAULT '[]'",
            "ALTER TABLE agents ADD COLUMN has_explicit_checkin INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE agents ADD COLUMN harness_name TEXT",
            "ALTER TABLE agents ADD COLUMN harness_aliases TEXT NOT NULL DEFAULT '[]'",
            "ALTER TABLE agents ADD COLUMN turn_state TEXT",
            "ALTER TABLE agents ADD COLUMN last_turn_at TEXT",
            "ALTER TABLE agents ADD COLUMN pending_permission INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE agents ADD COLUMN last_activity TEXT",
            "ALTER TABLE agents ADD COLUMN provider TEXT",
            "ALTER TABLE agents ADD COLUMN model TEXT",
            "ALTER TABLE agents ADD COLUMN mode_id TEXT",
            "ALTER TABLE agents ADD COLUMN thinking_option_id TEXT",
            "ALTER TABLE messages ADD COLUMN resolved_targets TEXT NOT NULL DEFAULT '[]'",
            "ALTER TABLE messages ADD COLUMN delivered_to TEXT NOT NULL DEFAULT '[]'",
        ];
        for sql in migrations {
            let _ = conn.execute(sql, []);
        }

        // Normalize legacy status values to active / blocked / ready / finished.
        for (old, new) in [
            ("working", "active"),
            ("waiting", "blocked"),
            ("idle", "ready"),
            ("offline", "finished"),
        ] {
            let _ = conn.execute(
                "UPDATE agents SET status = ?2 WHERE status = ?1",
                rusqlite::params![old, new],
            );
        }

        messages::backfill_message_targets(&conn)?;
        conn.pragma_update(None, "user_version", SCHEMA_VERSION)?;

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }
}

pub(crate) fn enum_to_str<T: serde::Serialize>(val: &T) -> String {
    serde_json::to_string(val)
        .unwrap_or_default()
        .trim_matches('"')
        .to_string()
}

pub(crate) fn str_to_enum<T: serde::de::DeserializeOwned + Default>(s: &str) -> T {
    serde_json::from_str(&format!("\"{}\"", s)).unwrap_or_default()
}

pub(crate) fn parse_dt(s: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(s)
        .map(|d| d.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now())
}

use super::{Store, parse_dt};
use crate::model::{ContextEntry, ContextSummary, SetContextRequest};
use anyhow::{Result, bail};
use chrono::Utc;
use rusqlite::{OptionalExtension, params};

impl Store {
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

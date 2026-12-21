//! Pruning: what is older than the retention window goes, and watchers are told.

use rusqlite::params;

use super::{
    Entry, Result, Tx,
    watches::{Mode, Watch},
};
use crate::rev;

struct Overdue {
    seq: i64,
    watch: Watch,
    collection: String,
    key: Option<String>,
    gap: Option<i64>,
}

impl Tx<'_> {
    /// Runs at the start of every transaction, so nothing expired is ever read.
    /// Usually nothing has expired, so every query here must find that out from
    /// an index. The unary `+` keeps SQLite from walking a table by row id instead.
    pub(super) fn prune(&mut self) -> Result<()> {
        let window = self.config.retention.window.as_millis() as u64;
        let floor = self.now.saturating_sub(window);

        // A node hears about other nodes' sessions only from its hub, so while
        // that is away their silence says nothing.
        let hub_at: u64 = match self.node_scope {
            Some(_) => self
                .db
                .query_row("SELECT hub_at FROM meta", [], |row| row.get(0))?,
            None => self.now,
        };
        let mut statement = self.db.prepare_cached(
            "SELECT id, scope IS NOT NULL FROM sessions
             WHERE last_seen < ?1 AND (scope IS NOT NULL OR last_seen < ?2)",
        )?;
        let silent: Vec<(String, bool)> = statement
            .query_map([floor, hub_at.saturating_sub(window)], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
        drop(statement);
        for (session, is_local) in silent {
            if is_local {
                self.end_session(&session, "expire")?;
            } else {
                // Only its own node writes entries for a session.
                self.forget_session(&session)?;
            }
        }

        for overdue in self.overdue(floor)? {
            self.replace(overdue)?;
        }
        self.db.execute(
            "UPDATE sessions SET pruned_seq = max(pruned_seq, coalesce(
               (SELECT max(seq) FROM deliveries
                WHERE session = sessions.id AND handed = 'events' AND at < ?1), 0))
             WHERE id IN (SELECT session FROM deliveries WHERE at < ?1)",
            [floor],
        )?;
        self.db
            .execute("DELETE FROM deliveries WHERE at < ?", [floor])?;

        let floor_rev = rev::floor(floor);
        self.db.execute(
            "UPDATE meta SET pruned_pos =
               max(pruned_pos, coalesce((SELECT max(+pos) FROM log WHERE rev < ?), 0))",
            [&floor_rev],
        )?;
        if self.node_scope.is_some() {
            // Current values are still sent, however old they are.
            self.db.execute(
                "UPDATE meta SET dropped = dropped + (
                   SELECT count(*) FROM log WHERE rev < ? AND pos > meta.sent_pos
                   AND substr(rev, -8) = meta.node
                   AND NOT EXISTS (SELECT 1 FROM current WHERE pos = log.pos AND NOT ended))",
                [&floor_rev],
            )?;
        }
        self.db
            .execute("DELETE FROM log WHERE rev < ?", [&floor_rev])?;
        self.db.execute(
            "UPDATE meta SET forgotten_pos = max(forgotten_pos, coalesce(
               (SELECT max(+pos) FROM current INDEXED BY current_ended WHERE ended AND rev < ?), 0))",
            [&floor_rev],
        )?;
        self.db.execute(
            "DELETE FROM current INDEXED BY current_ended WHERE ended AND rev < ?",
            [&floor_rev],
        )?;
        self.db.execute(
            "DELETE FROM homes WHERE at < ? AND session NOT IN (SELECT id FROM sessions)",
            [floor],
        )?;
        self.db.execute("DELETE FROM reads WHERE at < ?", [floor])?;
        Ok(())
    }

    /// Drops a session of another node, with its holds and watches.
    fn forget_session(&mut self, id: &str) -> Result<()> {
        self.db.execute(
            "DELETE FROM current WHERE collection = 'session' AND key = ?",
            [id],
        )?;
        self.db.execute(
            "DELETE FROM current WHERE collection IN ('hold', 'watch') AND holder = ?",
            [id],
        )?;
        self.db.execute("DELETE FROM sessions WHERE id = ?", [id])?;
        self.patterns.clear();
        Ok(())
    }

    /// Deliveries that waited longer than the retention window.
    fn overdue(&self, floor: u64) -> Result<Vec<Overdue>> {
        let mut statement = self.db.prepare_cached(
            "SELECT seq, watch, session, definition, collection, key, gap FROM deliveries
             WHERE at < ? AND handed IS NULL ORDER BY +seq",
        )?;
        let rows = statement.query_map(params![floor], |row| {
            Ok(Overdue {
                seq: row.get(0)?,
                watch: Watch::new(row.get(1)?, row.get(2)?, row.get(3)?).map_err(|error| {
                    rusqlite::Error::FromSqlConversionFailure(
                        3,
                        rusqlite::types::Type::Text,
                        error.into(),
                    )
                })?,
                collection: row.get(4)?,
                key: row.get(5)?,
                gap: row.get(6)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Puts the current value, or else a gap, in place of an overdue delivery.
    fn replace(&mut self, overdue: Overdue) -> Result<()> {
        self.db
            .execute("DELETE FROM deliveries WHERE seq = ?", [overdue.seq])?;
        let Overdue {
            watch,
            collection,
            key,
            gap,
            ..
        } = overdue;
        if watch.selector.mode != Mode::Stream
            && let Some(key) = key
        {
            let newest: Option<Entry> = self
                .current(&collection)?
                .into_iter()
                .rfind(|entry| entry.key == key);
            if let Some(entry) = newest
                && self.matches(&watch, &entry)?
            {
                return self.insert_match(&watch, &entry);
            }
        }
        self.insert_gap(&watch, gap.unwrap_or(1))
    }
}

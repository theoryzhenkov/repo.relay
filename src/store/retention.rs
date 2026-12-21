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

        let mut statement = self
            .db
            .prepare_cached("SELECT id FROM sessions WHERE last_seen < ?")?;
        let silent: Vec<String> = statement
            .query_map([floor], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        drop(statement);
        for session in silent {
            self.end_session(&session, "expire")?;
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
        self.db
            .execute("DELETE FROM log WHERE rev < ?", [&floor_rev])?;
        self.db.execute(
            "DELETE FROM current INDEXED BY current_deleted
             WHERE collection = 'state' AND rev < ?
             AND json_extract(data, '$.action') = 'delete'",
            [&floor_rev],
        )?;
        self.db.execute("DELETE FROM reads WHERE at < ?", [floor])?;
        Ok(())
    }

    /// Deliveries that waited longer than the retention window.
    fn overdue(&self, floor: u64) -> Result<Vec<Overdue>> {
        let mut statement = self.db.prepare_cached(
            "SELECT seq, watch, session, selector, collection, key, gap FROM deliveries
             WHERE at < ? AND handed IS NULL ORDER BY +seq",
        )?;
        let rows = statement.query_map(params![floor], |row| {
            let selector: String = row.get(3)?;
            Ok(Overdue {
                seq: row.get(0)?,
                watch: Watch {
                    id: row.get(1)?,
                    session: row.get(2)?,
                    selector: serde_json::from_str(&selector).map_err(|error| {
                        rusqlite::Error::FromSqlConversionFailure(
                            3,
                            rusqlite::types::Type::Text,
                            error.into(),
                        )
                    })?,
                },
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
            let scope = self.scope_of(&watch.session)?;
            let newest: Option<Entry> = self
                .current(&collection)?
                .into_iter()
                .rfind(|entry| entry.key == key);
            if let Some(entry) = newest
                && self.matches(&watch, &scope, &entry)?
            {
                return self.insert_match(&watch, &entry);
            }
        }
        self.insert_gap(&watch, gap.unwrap_or(1))
    }
}

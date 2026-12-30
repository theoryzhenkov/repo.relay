//! Pruning: what is older than the retention window goes, and watchers are told.

use rusqlite::params;
use serde_json::Value;

use super::{
    Key, Result, Tx,
    deliveries::key_column,
    watches::{Mode, Watch},
};
use crate::rev;

struct Overdue {
    seq: i64,
    session: String,
    collection: String,
    key: Option<Key>,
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
            "SELECT seq, session, collection, key, gap FROM deliveries
             WHERE at < ? AND handed IS NULL ORDER BY +seq",
        )?;
        let rows = statement.query_map(params![floor], |row| {
            Ok(Overdue {
                seq: row.get(0)?,
                session: row.get(1)?,
                collection: row.get(2)?,
                key: key_column(row, 3)?,
                gap: row.get(4)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// The watches a delivery is for. None if the delivery is gone.
    fn watches_behind(&self, overdue: &Overdue) -> Result<Vec<Watch>> {
        let mut statement = self.db.prepare_cached(
            "SELECT watch, definition FROM delivery_watches WHERE seq = ? ORDER BY id",
        )?;
        let rows: Vec<(String, Value)> = statement
            .query_map([overdue.seq], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        rows.into_iter()
            .map(|(id, definition)| Ok(Watch::new(id, overdue.session.clone(), definition)?))
            .collect()
    }

    /// Puts the current value, for watches that want it, and a gap, for the
    /// others, in place of an overdue delivery.
    fn replace(&mut self, overdue: Overdue) -> Result<()> {
        let watches = self.watches_behind(&overdue)?;
        self.db
            .execute("DELETE FROM deliveries WHERE seq = ?", [overdue.seq])?;
        let newest = match &overdue.key {
            Some(Key::One(key)) if watches.iter().any(|it| it.selector.mode != Mode::Stream) => {
                let current = self.current(&overdue.collection)?;
                current.into_iter().rfind(|entry| entry.key == *key)
            }
            _ => None,
        };
        let (mut told, mut missed) = (Vec::new(), Vec::new());
        for watch in watches {
            if let Some(entry) = &newest
                && watch.selector.mode != Mode::Stream
                && self.matches(&watch, entry)?
            {
                // One that is not overdue yet may tell of the same value.
                self.withdraw(&watch, &entry.shown_key())?;
                told.push(watch);
            } else {
                missed.push(watch);
            }
        }
        if let Some(entry) = &newest {
            self.insert_match(&told, entry)?;
        }
        self.insert_gap(&missed, overdue.gap.unwrap_or(1))
    }
}

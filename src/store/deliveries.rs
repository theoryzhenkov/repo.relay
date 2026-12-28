//! Each session's delivery queue, handed out once over whichever channel comes first.

use rusqlite::{Row, params};
use schemars::JsonSchema;
use serde::Serialize;
use serde_json::json;
use uuid::Uuid;

use super::{
    Entry, Note, Result, Store, Tx, iso,
    watches::{Mode, Watch},
};

/// A change one of the session's watches matched. Bodies and values are never
/// included; read them with the matching `_observe` tool.
#[derive(Clone, Debug, JsonSchema, Serialize)]
pub struct Delivery {
    #[serde(skip)]
    pub seq: i64,
    /// Delivery id. Events carry it as `eventId` instead.
    #[serde(skip)]
    pub id: String,
    /// RFC 3339 time the delivery was queued.
    #[serde(skip)]
    pub time: String,
    pub watch: String,
    pub collection: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// The change's id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub change: Option<String>,
    /// Session that made the change; null for a gap.
    pub actor: Option<String>,
    /// One line written by the actor.
    pub summary: String,
    /// Number of changes that retention pruned before they could be delivered.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gap: Option<i64>,
}

/// A delivery attached to a tool result under `_deliveries`.
#[derive(Clone, Debug, JsonSchema, Serialize)]
pub struct ToolDelivery {
    /// Delivery id.
    pub id: String,
    /// RFC 3339 time the delivery was queued.
    pub time: String,
    #[serde(flatten)]
    pub delivery: Delivery,
}

impl From<Delivery> for ToolDelivery {
    fn from(delivery: Delivery) -> Self {
        Self {
            id: delivery.id.clone(),
            time: delivery.time.clone(),
            delivery,
        }
    }
}

const DELIVERY: &str = "seq, id, at, watch, collection, key, change, actor, summary, gap";

impl Delivery {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            seq: row.get(0)?,
            id: row.get(1)?,
            time: iso(row.get(2)?),
            watch: row.get(3)?,
            collection: row.get(4)?,
            key: row.get(5)?,
            change: row.get(6)?,
            actor: row.get(7)?,
            summary: row.get(8)?,
            gap: row.get(9)?,
        })
    }
}

/// Deliveries for an Events client reading from a cursor.
pub struct Batch {
    /// Set when the cursor is too old: a fresh one to continue from.
    pub restart: Option<i64>,
    pub deliveries: Vec<Delivery>,
    pub end: i64,
    pub has_more: bool,
}

impl Store {
    /// Reads the queue for an Events client. Without a cursor it only says where
    /// to start: just before the first delivery no channel has handed out.
    pub fn events(
        &self,
        connection: Option<&str>,
        cursor: Option<&str>,
        not_before: u64,
        max: usize,
    ) -> Result<Batch> {
        self.transact(|tx| {
            let session = tx.session_on(connection)?.id;
            tx.touch(&session)?;
            let head = tx.last_id("deliveries")?;
            let position =
                |deliveries: Vec<Delivery>| deliveries.first().map_or(head, |d| d.seq - 1);
            let at = |end| Batch {
                restart: None,
                deliveries: Vec::new(),
                end,
                has_more: false,
            };
            let Some(cursor) = cursor else {
                let pending = tx.deliveries(&session, "handed IS NULL AND seq > ?", 0, 1)?;
                return Ok(at(position(pending)));
            };
            let pruned: i64 = tx.db.query_row(
                "SELECT pruned_seq FROM sessions WHERE id = ?",
                [&session],
                |row| row.get(0),
            )?;
            const REPLAYABLE: &str = "(handed IS NULL OR handed = 'events') AND seq > ?";
            let cursor = match cursor.parse::<i64>() {
                Ok(cursor) if (pruned..=head).contains(&cursor) => cursor,
                _ => {
                    let retained = tx.deliveries(&session, REPLAYABLE, pruned, 1)?;
                    return Ok(Batch {
                        restart: Some(position(retained)),
                        ..at(head)
                    });
                }
            };
            let skipped: Option<i64> = tx.db.query_row(
                "SELECT max(seq) FROM deliveries WHERE session = ? AND seq > ? AND at < ?",
                params![session, cursor, not_before],
                |row| row.get(0),
            )?;
            if skipped.is_some() {
                return Ok(Batch {
                    restart: skipped,
                    ..at(head)
                });
            }
            let mut deliveries = tx.deliveries(&session, REPLAYABLE, cursor, max + 1)?;
            let has_more = deliveries.len() > max;
            deliveries.truncate(max);
            tx.hand_out(&session, &deliveries, "events")?;
            Ok(Batch {
                restart: None,
                end: match deliveries.last() {
                    Some(last) if has_more => last.seq,
                    _ => head,
                },
                deliveries,
                has_more,
            })
        })
    }
}

impl Tx<'_> {
    /// Hands out everything pending to a tool response.
    pub(super) fn take_pending(&mut self, session: &str) -> Result<Vec<Delivery>> {
        let pending =
            self.deliveries(session, "handed IS NULL AND seq > ?", 0, i64::MAX as usize)?;
        self.hand_out(session, &pending, "direct")?;
        Ok(pending)
    }

    fn deliveries(
        &self,
        session: &str,
        filter: &str,
        after: i64,
        max: usize,
    ) -> Result<Vec<Delivery>> {
        let mut statement = self.db.prepare_cached(&format!(
            "SELECT {DELIVERY} FROM deliveries WHERE {filter} AND session = ? ORDER BY seq LIMIT ?"
        ))?;
        let rows = statement.query_map(params![after, session, max as i64], Delivery::from_row)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    fn hand_out(&self, session: &str, deliveries: &[Delivery], channel: &str) -> Result<()> {
        let mut statement = self
            .db
            .prepare_cached("UPDATE deliveries SET handed = ? WHERE seq = ? AND handed IS NULL")?;
        for delivery in deliveries {
            statement.execute(params![channel, delivery.seq])?;
        }
        if let Some(last) = deliveries.last() {
            self.db.execute(
                "UPDATE sessions SET seen = max(seen, ?) WHERE id = ?",
                params![last.seq, session],
            )?;
        }
        Ok(())
    }

    /// Queues a match. A `once` watch ends with it.
    pub(super) fn enqueue(&mut self, watch: &Watch, entry: &Entry) -> Result<()> {
        if watch.selector.mode == Mode::State {
            self.db.execute(
                "DELETE FROM deliveries WHERE watch = ? AND key = ? AND handed IS NULL",
                [&watch.id, &entry.key],
            )?;
        }
        self.insert_match(watch, entry)?;
        self.end_once(watch)
    }

    pub(super) fn insert_match(&mut self, watch: &Watch, entry: &Entry) -> Result<()> {
        self.insert(watch, &entry.summary, Some(entry), None)
    }

    /// Queues one gap for a watch, absorbing a gap that is still pending.
    pub(super) fn insert_gap(&mut self, watch: &Watch, missed: i64) -> Result<()> {
        const PENDING_GAP: &str =
            "FROM deliveries WHERE watch = ? AND gap IS NOT NULL AND handed IS NULL";
        let pending: i64 = self.db.query_row(
            &format!("SELECT coalesce(sum(gap), 0) {PENDING_GAP}"),
            [&watch.id],
            |row| row.get(0),
        )?;
        self.db
            .execute(&format!("DELETE {PENDING_GAP}"), [&watch.id])?;
        let summary = "changes were pruned before they could be delivered";
        self.insert(watch, summary, None, Some(pending + missed))
    }

    fn insert(
        &mut self,
        watch: &Watch,
        summary: &str,
        entry: Option<&Entry>,
        gap: Option<i64>,
    ) -> Result<()> {
        self.db.execute(
            "INSERT INTO deliveries
             (id, session, watch, definition, collection, key, change, actor, summary, gap, at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            params![
                Uuid::new_v4().simple().to_string(),
                watch.session,
                watch.id,
                watch.definition(),
                watch.collection.name(),
                entry.map(|entry| &entry.key),
                entry.map(|entry| &entry.id),
                entry.map(|entry| &entry.actor),
                summary,
                gap,
                self.now
            ],
        )?;
        self.queued = true;
        Ok(())
    }

    pub(super) fn end_once(&mut self, watch: &Watch) -> Result<()> {
        if watch.selector.once {
            let data = json!({"action": "end"});
            self.write(
                &watch.session,
                "watch",
                &watch.id,
                "end",
                Note::default(),
                data,
            )?;
        }
        Ok(())
    }
}

//! Watches: which changes a session wants to hear about.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use uuid::Uuid;

use super::{Entry, Error, Meta, Note, Result, Session, Tx};

#[derive(Clone, Copy, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Collection {
    Session,
    Hold,
    State,
    Inbox,
}

impl Collection {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Session => "session",
            Self::Hold => "hold",
            Self::State => "state",
            Self::Inbox => "inbox",
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    /// Every match.
    Stream,
    /// The latest match for each key.
    State,
    /// Fires when a key's current value meets the conditions, including right away.
    Condition,
}

#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WatchSet {
    #[serde(default)]
    pub create: Vec<NewWatch>,
    /// Ids of this session's watches to cancel.
    #[serde(default)]
    pub cancel: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, Serialize)]
#[serde(deny_unknown_fields)]
pub struct NewWatch {
    pub collection: Collection,
    /// Regular expression that must match a whole key. Hold keys are patterns, and match when the two overlap.
    pub pattern: String,
    /// Values that top-level fields of the entry must equal. For state, the fields of a JSON object value.
    #[serde(default, rename = "where")]
    pub where_: Map<String, Value>,
    pub mode: Mode,
    /// End the watch after its first delivery.
    #[serde(default)]
    pub once: bool,
    /// Also match every entry stored after this change log position.
    #[serde(default, skip_serializing)]
    pub since: Option<i64>,
}

pub(super) struct Watch {
    pub id: String,
    pub session: String,
    pub selector: NewWatch,
    /// Pattern sets that must all match what the watch delivers: what the
    /// session and its node may read. They are in the entry so that every node
    /// can tell which messages the watch hears about.
    pub read: Vec<Vec<String>>,
}

impl Watch {
    /// `definition` has the form that `definition()` returns.
    pub(super) fn new(id: String, session: String, definition: Value) -> serde_json::Result<Self> {
        Ok(Self {
            id,
            session,
            selector: NewWatch::deserialize(&definition["selector"])?,
            read: Vec::deserialize(&definition["read"])?,
        })
    }

    pub(super) fn from_entry(entry: Entry) -> serde_json::Result<Self> {
        Self::new(entry.key, entry.actor, entry.data)
    }

    pub(super) fn definition(&self) -> Value {
        json!({"action": "create", "selector": self.selector, "read": self.read})
    }
}

impl Entry {
    /// The fields a selector's conditions apply to.
    fn field(&self, name: &str) -> Option<&Value> {
        match self.collection.as_str() {
            "state" => self.data["value"].get(name),
            _ => self.data.get(name),
        }
    }
}

impl Tx<'_> {
    pub fn watch_set(&mut self, me: &Session, args: WatchSet) -> Result<Value> {
        for id in &args.cancel {
            if !self.watches_of(&me.id)?.iter().any(|watch| watch.id == *id) {
                return Err(Error::Refused("this session has no such watch".into()));
            }
            self.write(
                &me.id,
                "watch",
                id,
                "cancel",
                Note::default(),
                json!({"action": "cancel"}),
            )?;
        }
        let mut created = Vec::new();
        for selector in args.create {
            self.compile(&selector.pattern)?;
            let since = selector.since;
            let watch = Watch {
                id: Uuid::new_v4().simple().to_string()[..12].to_owned(),
                session: me.id.clone(),
                selector,
                read: std::iter::once(&me.scope)
                    .chain(self.node_scope)
                    .map(|scope| scope.read.clone())
                    .collect(),
            };
            self.write(
                &me.id,
                "watch",
                &watch.id,
                "create",
                Note::default(),
                watch.definition(),
            )?;
            created.push(watch.id.clone());
            self.catch_up(&watch, since)?;
        }
        Ok(json!({"created": created, "canceled": args.cancel}))
    }

    pub fn watch_observe(&mut self, me: &Session) -> Result<Value> {
        let watches: Vec<_> = self
            .watches_of(&me.id)?
            .into_iter()
            .map(|watch| json!({"watch_id": watch.id, "selector": watch.selector}))
            .collect();
        Ok(json!({"watches": watches}))
    }

    /// Queues what a new watch already matches.
    fn catch_up(&mut self, watch: &Watch, since: Option<i64>) -> Result<()> {
        let mut entries = Vec::new();
        if watch.selector.mode == Mode::Condition {
            entries = self.current(watch.selector.collection.name())?;
        } else if let Some(since) = since {
            let pruned = self.pruned_pos()?;
            if since < pruned && watch.selector.mode == Mode::Stream {
                // Whether the pruned entries matched is no longer known. Entries
                // that arrived late were pruned before others with lower positions.
                let kept: i64 = self.db.query_row(
                    "SELECT count(*) FROM log WHERE pos > ? AND pos <= ?",
                    [since, pruned],
                    |row| row.get(0),
                )?;
                self.insert_gap(watch, pruned - since - kept)?;
                if watch.selector.once {
                    return self.end_once(watch);
                }
            } else if since < pruned {
                entries = self.entries(
                    "FROM current WHERE collection = ? AND pos > ? AND NOT ended
                     AND NOT EXISTS (SELECT 1 FROM log WHERE log.pos = current.pos) ORDER BY pos",
                    (watch.selector.collection.name(), since),
                )?;
            }
            entries.extend(self.entries(
                "FROM log WHERE collection = ? AND pos > ? ORDER BY pos",
                (watch.selector.collection.name(), since),
            )?);
            if watch.selector.mode == Mode::State && watch.selector.collection != Collection::Inbox
            {
                // The latest match is the one with the highest revision.
                entries.sort_by(|a, b| a.rev.cmp(&b.rev));
            }
        }
        for entry in entries {
            if self.matches(watch, &entry)? {
                self.enqueue(watch, &entry)?;
                if watch.selector.once {
                    break;
                }
            }
        }
        Ok(())
    }

    /// Queues an entry for every watch of this node's sessions that it matches.
    /// One that arrived after a newer entry for its key matters only to `stream`.
    pub(super) fn route(&mut self, entry: &Entry, is_current: bool) -> Result<()> {
        if entry.collection == "watch" {
            return Ok(());
        }
        for session in self.local_sessions()? {
            for watch in self.watches_of(&session)? {
                if (is_current || watch.selector.mode == Mode::Stream)
                    && self.matches(&watch, entry)?
                {
                    self.enqueue(&watch, entry)?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn matches(&mut self, watch: &Watch, entry: &Entry) -> Result<bool> {
        let selector = &watch.selector;
        if selector.collection.name() != entry.collection
            || (selector.mode == Mode::Condition && !entry.sets_value())
            || !selector
                .where_
                .iter()
                .all(|(name, value)| entry.field(name) == Some(value))
        {
            return Ok(false);
        }
        let pattern = self.stored(std::slice::from_ref(&selector.pattern))?;
        let covered = if entry.collection == "hold" {
            self.overlap(&pattern, &entry.key)?.possible()
        } else {
            pattern.matches(&entry.key)
        };
        let mut readable = covered;
        for read in &watch.read {
            readable = readable
                && self
                    .stored(read)?
                    .matches(&format!("{}/{}", entry.collection, entry.key));
        }
        // A session already knows what it did itself, but may write to its own inbox.
        Ok(readable
            && (entry.actor != watch.session
                || (entry.collection == "inbox"
                    && self.holds_handle(&watch.session, &entry.key)?)))
    }

    /// Whether any of `holders` watches for a message with `data` to `handle`.
    pub(super) fn is_watched(
        &mut self,
        holders: &[String],
        sender: &str,
        handle: &str,
        data: &Value,
    ) -> Result<bool> {
        let message = Entry {
            pos: 0,
            rev: String::new(),
            id: String::new(),
            collection: "inbox".into(),
            key: handle.to_owned(),
            actor: sender.to_owned(),
            summary: String::new(),
            refs: Vec::new(),
            meta: Meta::new(),
            seen: 0,
            data: data.clone(),
        };
        for holder in holders {
            for watch in self.watches_of(holder)? {
                if self.matches(&watch, &message)? {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    pub(super) fn watches_of(&self, session: &str) -> Result<Vec<Watch>> {
        self.entries(
            "FROM current WHERE collection = 'watch' AND holder = ? AND NOT ended ORDER BY pos",
            [session],
        )?
        .into_iter()
        .map(|entry| Ok(Watch::from_entry(entry)?))
        .collect()
    }
}

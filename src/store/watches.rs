//! Watches: which changes a session wants to hear about.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize, de::Error as _};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{Condition, Entry, Error, Note, Result, Session, Tx, Where};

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

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    /// Every match.
    #[default]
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
    /// Conditions by field name; all must hold. Needs `collection` (a plain value: session, hold, state, or inbox) and a condition on `key` (session id, hold pattern, state key, or for a message the handles it went to) or, for hold and inbox, on `holder`. Other fields: `actor`, `id`, and `meta.<name>` (on a session, the session's); on holds `holder` and `action` (take, release, or break); on inbox `holder`, the sessions that hold a handle the message went to; on state also `value.<name>`, a top-level field of a JSON value. `me` as `actor` or `holder` stands for this session. Without a condition on `actor`, a watch on session, hold, or state gets `"actor": {"not": "me"}`.
    #[serde(rename = "where")]
    pub where_: Where,
    /// On inbox only `stream`.
    #[serde(default)]
    pub mode: Mode,
    /// End the watch after its first delivery.
    #[serde(default)]
    pub once: bool,
    /// Also match every entry stored after this change log position.
    #[serde(default, skip_serializing)]
    pub since: Option<i64>,
}

/// A watch shown in full, with its id and any defaults relay filled in.
#[derive(Debug, JsonSchema, Serialize)]
pub struct WatchRecord {
    /// Watch id.
    pub watch: String,
    /// Conditions of the watch, including defaults filled in.
    #[serde(rename = "where")]
    pub where_: Where,
    pub mode: Mode,
    /// Whether the watch ends after its first delivery.
    pub once: bool,
}

/// Result of `watch_set`.
#[derive(Debug, JsonSchema, Serialize)]
pub struct WatchSetResult {
    /// Watches created, shown in full with defaults filled in.
    pub created: Vec<WatchRecord>,
    /// Ids of watches canceled.
    pub canceled: Vec<String>,
}

/// Result of `watch_observe`.
#[derive(Debug, JsonSchema, Serialize)]
pub struct WatchObserveResult {
    pub watches: Vec<WatchRecord>,
}

pub(super) struct Watch {
    pub id: String,
    pub session: String,
    pub selector: NewWatch,
    /// The collection the selector names.
    pub collection: Collection,
    /// Pattern sets that must all match what the watch delivers: what the
    /// session and its node may read. They are in the entry so that every node
    /// can tell which messages the watch hears about.
    pub read: Vec<Vec<String>>,
}

impl Watch {
    /// `definition` has the form that `definition()` returns.
    pub(super) fn new(id: String, session: String, definition: Value) -> serde_json::Result<Self> {
        let selector = NewWatch::deserialize(&definition["selector"])?;
        Ok(Self {
            id,
            session,
            collection: selector
                .where_
                .collection()
                .map_err(serde_json::Error::custom)?,
            selector,
            read: Vec::deserialize(&definition["read"])?,
        })
    }

    pub(super) fn from_entry(entry: Entry) -> serde_json::Result<Self> {
        Self::new(entry.key, entry.actor, entry.data)
    }

    pub(super) fn definition(&self) -> Value {
        json!({"action": "create", "selector": self.selector, "read": self.read})
    }

    /// The watch in the form `watch_set` accepts, plus its id.
    fn shown(&self) -> WatchRecord {
        WatchRecord {
            watch: self.id.clone(),
            where_: self.selector.where_.clone(),
            mode: self.selector.mode,
            once: self.selector.once,
        }
    }
}

/// What a session hears about unless it cancels these: messages to anything it
/// holds, and holds of its that others break.
pub(super) fn default_watches() -> serde_json::Result<Vec<NewWatch>> {
    serde_json::from_value(json!([
        {"where": {"collection": "inbox", "holder": "me", "actor": {"not": "me"}}},
        {"where": {"collection": "hold", "holder": "me", "action": "break"}},
    ]))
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
            created.push(self.create_watch(me, selector)?);
        }
        Ok(serde_json::to_value(WatchSetResult {
            created,
            canceled: args.cancel,
        })?)
    }

    pub(super) fn create_watch(
        &mut self,
        me: &Session,
        mut selector: NewWatch,
    ) -> Result<WatchRecord> {
        let collection = self.check_watch(&selector)?;
        // A session already knows what it did itself, but may write to its own inbox.
        if collection != Collection::Inbox {
            let not_me = Condition::Not(json!("me"));
            selector.where_.set_default("actor", not_me);
        }
        let since = selector.since;
        let watch = Watch {
            id: Uuid::new_v4().simple().to_string()[..12].to_owned(),
            session: me.id.clone(),
            selector,
            collection,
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
        self.catch_up(&watch, since)?;
        Ok(watch.shown())
    }

    /// The collection of a watch that is acceptable.
    pub(super) fn check_watch(&mut self, selector: &NewWatch) -> Result<Collection> {
        let conditions = &selector.where_;
        let collection = conditions.collection()?;
        self.check_fields(conditions, collection, true)?;
        self.prepare(conditions, true)?;
        let has_holder = matches!(collection, Collection::Hold | Collection::Inbox);
        if conditions.get("key").is_none() && !(has_holder && conditions.get("holder").is_some()) {
            let or_holder = if has_holder { " or `holder`" } else { "" };
            return Err(Error::Refused(format!(
                "`where` of a watch on {} needs a condition on `key`{or_holder}",
                collection.name()
            )));
        }
        if collection == Collection::Inbox && selector.mode != Mode::Stream {
            return Err(Error::Refused(
                "a watch on inbox can only have mode `stream`: a message has no current value"
                    .into(),
            ));
        }
        Ok(collection)
    }

    pub fn watch_observe(&mut self, me: &Session) -> Result<Value> {
        let watches = self.watches_of(&me.id)?.iter().map(Watch::shown).collect();
        Ok(serde_json::to_value(WatchObserveResult { watches })?)
    }

    /// Queues what a new watch already matches.
    fn catch_up(&mut self, watch: &Watch, since: Option<i64>) -> Result<()> {
        let collection = watch.collection.name();
        let mut entries = Vec::new();
        if watch.selector.mode == Mode::Condition {
            entries = self.current(collection)?;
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
                self.insert_gap(std::slice::from_ref(watch), pruned - since - kept)?;
                if watch.selector.once {
                    return self.end_once(watch);
                }
            } else if since < pruned {
                entries = self.entries(
                    "FROM current WHERE collection = ? AND pos > ? AND NOT ended
                     AND NOT EXISTS (SELECT 1 FROM log WHERE log.pos = current.pos) ORDER BY pos",
                    (collection, since),
                )?;
            }
            entries.extend(self.entries(
                "FROM log WHERE collection = ? AND pos > ? ORDER BY pos",
                (collection, since),
            )?);
            if watch.selector.mode == Mode::State {
                // The latest match is the one with the highest revision.
                entries.sort_by(|a, b| a.rev.cmp(&b.rev));
            }
        }
        for entry in entries {
            if self.matches(watch, &entry)? {
                self.enqueue(std::slice::from_ref(watch), &entry)?;
                if watch.selector.once {
                    break;
                }
            }
        }
        Ok(())
    }

    /// Queues an entry once for every session of this node that has watches it
    /// matches. One that arrived after a newer entry for its key matters only to `stream`.
    pub(super) fn route(&mut self, entry: &Entry, is_current: bool) -> Result<()> {
        if entry.collection == "watch" {
            return Ok(());
        }
        for session in self.local_sessions()? {
            let mut matching = Vec::new();
            for watch in self.watches_of(&session)? {
                if (is_current || watch.selector.mode == Mode::Stream)
                    && self.matches(&watch, entry)?
                {
                    matching.push(watch);
                }
            }
            self.enqueue(&matching, entry)?;
        }
        Ok(())
    }

    pub(super) fn matches(&mut self, watch: &Watch, entry: &Entry) -> Result<bool> {
        if watch.selector.mode == Mode::Condition && !entry.sets_value() {
            return Ok(false);
        }
        let prepared = self.prepare(&watch.selector.where_, true)?;
        if !self.satisfies(&prepared, entry, &watch.session)? {
            return Ok(false);
        }
        let mut readable = entry.names();
        for read in &watch.read {
            let read = self.stored(read)?;
            readable.retain(|name| read.matches(name));
        }
        Ok(!readable.is_empty())
    }

    /// Whether one of the session's watches matches an entry.
    pub(super) fn is_watching(&mut self, session: &str, entry: &Entry) -> Result<bool> {
        for watch in self.watches_of(session)? {
            if self.matches(&watch, entry)? {
                return Ok(true);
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

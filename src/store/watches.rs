//! Watches: which changes a session wants to hear about.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use uuid::Uuid;

use super::{Entry, Error, Result, Session, Tx, sessions::Scope};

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
}

impl Watch {
    fn from_entry(entry: Entry) -> Result<Self> {
        Ok(Self {
            id: entry.key,
            session: entry.actor,
            selector: serde_json::from_value(entry.data["selector"].clone())?,
        })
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
                return Err(Error::Refused(format!("this session has no watch `{id}`")));
            }
            self.write(
                &me.id,
                "watch",
                id,
                "cancel",
                None,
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
            };
            let data = json!({"action": "create", "selector": watch.selector});
            self.write(&me.id, "watch", &watch.id, "create", None, data)?;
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
                // Whether the pruned entries matched is no longer known.
                self.insert_gap(watch, pruned - since)?;
                if watch.selector.once {
                    return self.end_once(watch);
                }
            } else if since < pruned {
                entries = self.current(watch.selector.collection.name())?;
                entries.retain(|entry| entry.pos > since && entry.pos <= pruned);
            }
            entries.extend(self.entries(
                "FROM log WHERE collection = ? AND pos > ? ORDER BY pos",
                (watch.selector.collection.name(), since),
            )?);
        }
        let scope = self.scope_of(&watch.session)?;
        for entry in entries {
            if self.matches(watch, &scope, &entry)? {
                self.enqueue(watch, &entry)?;
                if watch.selector.once {
                    break;
                }
            }
        }
        Ok(())
    }

    /// Queues an entry for every watch it matches.
    pub(super) fn route(&mut self, entry: &Entry) -> Result<()> {
        if entry.collection == "watch" {
            return Ok(());
        }
        for session in self.session_ids()? {
            let scope = self.scope_of(&session)?;
            for watch in self.watches_of(&session)? {
                if self.matches(&watch, &scope, entry)? {
                    self.enqueue(&watch, entry)?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn matches(&mut self, watch: &Watch, scope: &Scope, entry: &Entry) -> Result<bool> {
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
            pattern
                .overlap(&*self.stored(std::slice::from_ref(&entry.key))?)
                .is_some()
        } else {
            pattern.matches(&entry.key)
        };
        // A session already knows what it did itself, but may write to its own inbox.
        Ok(covered
            && self.may_read(scope, &entry.collection, &entry.key)?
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
            collection: "inbox".into(),
            key: handle.to_owned(),
            actor: sender.to_owned(),
            summary: String::new(),
            cause: None,
            seen: 0,
            data: data.clone(),
        };
        for holder in holders {
            let scope = self.scope_of(holder)?;
            for watch in self.watches_of(holder)? {
                if self.matches(&watch, &scope, &message)? {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    pub(super) fn watches_of(&self, session: &str) -> Result<Vec<Watch>> {
        self.entries(
            "FROM current WHERE collection = 'watch' AND holder = ? ORDER BY pos",
            [session],
        )?
        .into_iter()
        .map(Watch::from_entry)
        .collect()
    }

    pub(super) fn scope_of(&self, session: &str) -> Result<Scope> {
        let scope: String = self.db.query_row(
            "SELECT scope FROM sessions WHERE id = ?",
            [session],
            |row| row.get(0),
        )?;
        Ok(serde_json::from_str(&scope)?)
    }
}

//! State keys with revisions and compare-and-set.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{Collection, Entry, Error, Meta, Result, Session, Tx, Where};

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StateSet {
    pub key: String,
    /// Text or JSON. Omit it only together with `delete`.
    pub value: Option<Value>,
    /// Delete the key.
    #[serde(default)]
    pub delete: bool,
    /// One line describing the change, shown to sessions watching the key.
    pub summary: String,
    /// Write only if this is the id of the key's current value; empty means the key must not exist.
    pub expected_rev: Option<String>,
    /// Ids of the messages or changes this responds to.
    #[serde(default)]
    pub refs: Vec<String>,
    /// Names and values to attach, such as the commit it is about. relay does not interpret them.
    #[serde(default)]
    pub meta: Meta,
}

/// Result of `state_set`.
#[derive(Debug, JsonSchema, Serialize)]
pub struct StateSetResult {
    /// State key written or deleted.
    pub key: String,
    /// Change log id (revision) of the write.
    pub id: String,
}

/// One state entry returned by `state_observe`.
#[derive(Debug, JsonSchema, Serialize)]
pub struct StateRecord {
    /// State key.
    pub key: String,
    /// Current JSON or text value of the key.
    pub value: Value,
    /// Change log id (revision) of this value.
    pub id: String,
    /// Public id of the session that wrote this value.
    pub actor: String,
    /// One-line summary of the write.
    pub summary: String,
    /// RFC 3339 time of the write.
    pub time: String,
    /// Change ids this write refers to.
    pub refs: Vec<String>,
    /// Key-value metadata attached to the write.
    pub meta: Meta,
}

/// Result of `state_observe`.
#[derive(Debug, JsonSchema, Serialize)]
pub struct StateObserveResult {
    pub values: Vec<StateRecord>,
}

impl Tx<'_> {
    pub fn state_set(&mut self, me: &Session, args: StateSet) -> Result<Value> {
        let expected = args.expected_rev.clone();
        let entry = self.state_draft(me, args)?;
        if let Some(expected) = expected {
            let may_read = self.may_read(&me.scope, "state", &entry.key)?;
            self.require_rev(&entry.key, &expected, may_read)?;
        }
        self.appended = true;
        let entry = self.apply(entry)?;
        Ok(serde_json::to_value(StateSetResult {
            key: entry.key,
            id: entry.id,
        })?)
    }

    /// The entry a write would store, once everything but `expected_rev` is checked.
    pub(crate) fn state_draft(&mut self, me: &Session, args: StateSet) -> Result<Entry> {
        self.handle("key", &args.key)?;
        self.summary(&args.summary)?;
        self.require_write(&me.scope, "state", &args.key)?;
        let data = match (args.value, args.delete) {
            (Some(value), false) => json!({"value": value}),
            (None, true) => json!({"action": "delete"}),
            _ => {
                return Err(Error::Refused(
                    "give either `value` or `delete: true`".into(),
                ));
            }
        };
        let note = self.note(me, args.refs, args.meta)?;
        self.draft(&me.id, "state", &args.key, &args.summary, note, data)
    }

    /// Refuses unless the key is at this revision, or does not exist if it is empty.
    /// Only a writer that may read the key learns its revision.
    pub(super) fn require_rev(&self, key: &str, expected: &str, may_read: bool) -> Result<()> {
        let current = self.state(key)?.map_or(String::new(), |entry| entry.rev);
        if expected != current {
            let found = if may_read {
                format!("is at revision `{current}`, not `{expected}`")
            } else {
                format!("is not at revision `{expected}`")
            };
            return Err(Error::Refused(format!(
                "`{key}` {found}; nothing was written"
            )));
        }
        Ok(())
    }

    pub fn state_observe(&mut self, me: &Session, conditions: &Where) -> Result<Value> {
        let values = self
            .select(me, Collection::State, conditions)?
            .into_iter()
            .map(|entry| StateRecord {
                time: entry.time(),
                key: entry.key,
                value: entry.data["value"].clone(),
                id: entry.id,
                actor: entry.actor,
                summary: entry.summary,
                refs: entry.refs,
                meta: entry.meta,
            })
            .collect();
        Ok(serde_json::to_value(StateObserveResult { values })?)
    }

    fn state(&self, key: &str) -> Result<Option<Entry>> {
        let entries = self.entries(
            "FROM current WHERE collection = 'state' AND key = ? AND NOT ended",
            [key],
        )?;
        Ok(entries.into_iter().next())
    }
}

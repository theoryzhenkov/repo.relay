//! State keys with revisions and compare-and-set.

use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};

use super::{Entry, Error, Result, Session, Tx};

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
    /// Write only if this is the key's current revision; empty means the key must not exist.
    pub expected_rev: Option<String>,
    /// What prompted the write, such as a message id or revision.
    pub cause: Option<String>,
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
        Ok(json!({"key": entry.key, "rev": entry.rev}))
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
        let cause = args.cause.as_deref();
        self.draft(&me.id, "state", &args.key, &args.summary, cause, data)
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

    pub fn state_observe(
        &mut self,
        me: &Session,
        key: Option<&str>,
        prefix: Option<&str>,
    ) -> Result<Value> {
        let entries = match (key, prefix) {
            (Some(key), None) => {
                self.require_read(&me.scope, "state", key)?;
                self.state(key)?.into_iter().collect()
            }
            (None, Some(prefix)) => {
                let mut readable = Vec::new();
                for entry in self.current("state")? {
                    if entry.key.starts_with(prefix)
                        && self.may_read(&me.scope, "state", &entry.key)?
                    {
                        readable.push(entry);
                    }
                }
                readable
            }
            _ => return Err(Error::Refused("give either `key` or `prefix`".into())),
        };
        let values: Vec<_> = entries
            .iter()
            .map(|entry| {
                json!({
                    "key": entry.key, "value": entry.data["value"], "rev": entry.rev,
                    "actor": entry.actor, "summary": entry.summary, "at": entry.time(),
                })
            })
            .collect();
        Ok(json!({"values": values}))
    }

    fn state(&self, key: &str) -> Result<Option<Entry>> {
        let entries = self.entries(
            "FROM current WHERE collection = 'state' AND key = ? AND NOT ended",
            [key],
        )?;
        Ok(entries.into_iter().next())
    }
}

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
        if let Some(expected) = &args.expected_rev {
            let current = self
                .state(&args.key)?
                .map_or(String::new(), |entry| entry.rev);
            if *expected != current {
                return Err(Error::Refused(format!(
                    "`{}` is at revision `{current}`, not `{expected}`; nothing was written",
                    args.key
                )));
            }
        }
        let cause = args.cause.as_deref();
        let entry = self.write(&me.id, "state", &args.key, &args.summary, cause, data)?;
        Ok(json!({"key": entry.key, "rev": entry.rev}))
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
        let entries = self.entries("FROM current WHERE collection = 'state' AND key = ?", [key])?;
        Ok(entries.into_iter().find(Entry::sets_value))
    }
}

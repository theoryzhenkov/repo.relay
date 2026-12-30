//! `where`: conditions over the fields of a change, shared by reads and watches.
//! [`Tx::satisfies`] is the only place that evaluates them.

use std::{borrow::Cow, collections::BTreeMap, sync::Arc};

use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{Collection, Entry, Error, Result, Session, Tx};
use crate::pattern::{Pattern, literal_prefix};

const FORMS: &str = "a condition is a value the field must equal, {\"not\": <value>}, \
                     or {\"matches\": <pattern>}";

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(try_from = "Value", into = "Value")]
pub enum Condition {
    Equals(Value),
    Not(Value),
    Matches(String),
}

impl TryFrom<Value> for Condition {
    type Error = &'static str;

    fn try_from(value: Value) -> std::result::Result<Self, Self::Error> {
        let Value::Object(object) = value else {
            return Ok(Self::Equals(value));
        };
        let mut members = object.into_iter();
        let (Some((operator, operand)), None) = (members.next(), members.next()) else {
            return Err(FORMS);
        };
        match (operator.as_str(), operand) {
            ("not", operand) if !operand.is_object() => Ok(Self::Not(operand)),
            ("matches", Value::String(pattern)) => Ok(Self::Matches(pattern)),
            _ => Err(FORMS),
        }
    }
}

impl From<Condition> for Value {
    fn from(condition: Condition) -> Self {
        match condition {
            Condition::Equals(value) => value,
            Condition::Not(value) => json!({"not": value}),
            Condition::Matches(pattern) => json!({"matches": pattern}),
        }
    }
}

/// Field names and what each must meet; a change matches when all of them hold.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(transparent)]
pub struct Where(BTreeMap<String, Condition>);

impl JsonSchema for Where {
    // Inlined, so that each use can describe its own fields.
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> Cow<'static, str> {
        "Where".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "type": "object",
            "additionalProperties": {
                "description": "A value the field must have, {\"not\": value}, or {\"matches\": pattern}, where the pattern is a regular expression that must match the whole string. A message has several keys, its targets, and can have several holders: equality and `matches` need one of them to fit, and `not` needs none to. `key`, `actor`, `id`, `holder`, `action`, and `meta.<name>` are text, so their values are strings. On a hold's `key`, `matches` holds when the two patterns overlap.",
                "anyOf": [
                    {"type": ["string", "number", "boolean", "null", "array"]},
                    {
                        "type": "object",
                        "properties": {"not": {"type": ["string", "number", "boolean", "null", "array"]}},
                        "required": ["not"],
                        "additionalProperties": false
                    },
                    {
                        "type": "object",
                        "properties": {"matches": {"type": "string"}},
                        "required": ["matches"],
                        "additionalProperties": false
                    }
                ]
            }
        })
    }
}

impl Where {
    pub(super) fn get(&self, field: &str) -> Option<&Condition> {
        self.0.get(field)
    }

    pub(super) fn set_default(&mut self, field: &str, condition: Condition) {
        self.0.entry(field.to_owned()).or_insert(condition);
    }

    /// The one key the conditions allow, if they name it outright.
    fn only_key(&self) -> Option<&str> {
        match self.get("key") {
            Some(Condition::Equals(Value::String(key))) => Some(key),
            _ => None,
        }
    }

    /// The collection a watch names.
    pub(super) fn collection(&self) -> Result<Collection> {
        let named = match self.get("collection") {
            Some(Condition::Equals(name)) => Collection::deserialize(name).ok(),
            _ => None,
        };
        named.ok_or_else(|| {
            Error::Refused(
                "`where` needs `collection`: \"session\", \"hold\", \"state\", or \"inbox\"".into(),
            )
        })
    }
}

/// A `where` with its patterns compiled, ready to evaluate.
pub(super) struct Prepared<'a> {
    conditions: &'a Where,
    patterns: BTreeMap<&'a str, Arc<Pattern>>,
}

/// Fields whose values are strings, so that nothing else can ever equal them.
fn is_text(name: &str) -> bool {
    matches!(name, "key" | "actor" | "id" | "holder" | "action") || name.starts_with("meta.")
}

/// The fields conditions on a collection apply to; `<name>` stands for any.
fn fields(collection: Collection, is_watch: bool) -> &'static [&'static str] {
    match collection {
        // Who holds a message's targets changes, so only a watch can ask for it.
        Collection::Inbox if is_watch => &["key", "actor", "id", "holder", "meta.<name>"],
        Collection::Session | Collection::Inbox => &["key", "actor", "id", "meta.<name>"],
        Collection::Hold => &["key", "actor", "id", "holder", "action", "meta.<name>"],
        Collection::State => &["key", "actor", "id", "value.<name>", "meta.<name>"],
    }
}

fn is_field(allowed: &[&str], name: &str) -> bool {
    allowed
        .iter()
        .any(|field| match field.strip_suffix("<name>") {
            Some(prefix) => name.len() > prefix.len() && name.starts_with(prefix),
            None => name == *field,
        })
}

impl Entry {
    /// The values of a field: usually one, and none if the entry lacks it. A
    /// message's holders are not in its entry.
    fn field(&self, name: &str) -> Vec<Cow<'_, Value>> {
        let text = |text: &str| Cow::Owned(json!(text));
        let value = match name {
            "key" => return self.keys().into_iter().map(text).collect(),
            "collection" => Some(text(&self.collection)),
            "actor" => Some(text(&self.actor)),
            "id" => Some(text(&self.id)),
            "holder" => self.data.get("session").map(Cow::Borrowed),
            "action" => self.data.get("action").map(Cow::Borrowed),
            _ => match name.split_once('.') {
                Some(("value", field)) => self.data["value"].get(field).map(Cow::Borrowed),
                Some(("meta", field)) => self.meta.get(field).map(|value| text(value)),
                _ => None,
            },
        };
        value.into_iter().collect()
    }
}

impl Tx<'_> {
    /// Refuses conditions on fields the collection does not have, and values
    /// that a text field cannot have. Only a watch names its collection in them.
    pub(super) fn check_fields(
        &self,
        conditions: &Where,
        collection: Collection,
        is_watch: bool,
    ) -> Result<()> {
        let allowed = fields(collection, is_watch);
        for (name, condition) in &conditions.0 {
            if !(is_field(allowed, name) || is_watch && name == "collection") {
                let watch = if is_watch { "collection, " } else { "" };
                return Err(Error::Refused(format!(
                    "`where` has no field `{name}` here; the fields are {watch}{}",
                    allowed.join(", ")
                )));
            }
            if let Condition::Equals(value) | Condition::Not(value) = condition
                && is_text(name)
                && !value.is_string()
            {
                return Err(Error::Refused(format!(
                    "`{name}` is always text: give its value as a string, not {value}"
                )));
            }
        }
        Ok(())
    }

    /// Compiles the patterns, refusing those beyond the limits. Only a watch's
    /// are kept: a read's come from the caller and would pile up without end.
    pub(super) fn prepare<'a>(
        &mut self,
        conditions: &'a Where,
        keep: bool,
    ) -> Result<Prepared<'a>> {
        let mut patterns = BTreeMap::new();
        for condition in conditions.0.values() {
            if let Condition::Matches(source) = condition {
                let pattern = match keep {
                    true => self.stored(std::slice::from_ref(source))?,
                    false => Arc::new(self.compile(source)?),
                };
                patterns.insert(source.as_str(), pattern);
            }
        }
        Ok(Prepared {
            conditions,
            patterns,
        })
    }

    /// Whether an entry meets the conditions, with `me` as the session asking.
    pub(super) fn satisfies(
        &mut self,
        prepared: &Prepared<'_>,
        entry: &Entry,
        me: &str,
    ) -> Result<bool> {
        for (name, condition) in &prepared.conditions.0 {
            let is_me = matches!(name.as_str(), "actor" | "holder");
            let resolve = |wanted: &'_ Value| match wanted.as_str() {
                Some("me") if is_me => json!(me),
                _ => wanted.clone(),
            };
            let of_message = entry.collection == "inbox" && name == "holder";
            let field = entry.field(name);
            let met = match condition {
                Condition::Equals(value) | Condition::Not(value) => {
                    let value = resolve(value);
                    let has = match value.as_str() {
                        // Cheaper than finding every holder, and what most ask.
                        Some(session) if of_message => self.holds_any(session, &entry.keys())?,
                        _ => field.iter().any(|found| **found == value),
                    };
                    has == matches!(condition, Condition::Equals(_))
                }
                Condition::Matches(source) => {
                    let pattern = &prepared.patterns[source.as_str()];
                    let mut met = false;
                    if of_message {
                        for target in entry.keys() {
                            let mut holders = self.holders(target)?.into_iter();
                            met |= holders.any(|holder| pattern.matches(&holder));
                        }
                    }
                    for text in field.iter().filter_map(|found| found.as_str()) {
                        met |= match entry.collection == "hold" && name == "key" {
                            true => self.overlap(pattern, text)?.possible(),
                            false => pattern.matches(text),
                        };
                    }
                    met
                }
            };
            if !met {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// What a read of a collection returns, as far as the session may read it.
    /// A message is also visible to the session that sent it.
    pub(super) fn select(
        &mut self,
        me: &Session,
        collection: Collection,
        conditions: &Where,
    ) -> Result<Vec<Entry>> {
        self.check_fields(conditions, collection, false)?;
        let prepared = self.prepare(conditions, false)?;
        // Asking for one key that is out of reach is refused, not answered
        // with nothing.
        if let Some(key) = conditions.only_key() {
            if collection == Collection::Session {
                // The id stays out: the caller may have given a credential.
                if !self.may_read(&me.scope, "session", key)? {
                    let error = "this session's token cannot read that session";
                    return Err(Error::Refused(error.into()));
                }
            } else {
                self.require_read(&me.scope, collection.name(), key)?;
            }
        }
        let mut found = Vec::new();
        for entry in self.candidates(collection, conditions)? {
            let visible = (collection == Collection::Inbox && entry.actor == me.id)
                || self.may_read_entry(&me.scope, &entry)?;
            if visible && self.satisfies(&prepared, &entry, &me.id)? {
                found.push(entry);
            }
        }
        Ok(found)
    }

    /// Entries that can meet the conditions, narrowed by the one on `key` as far
    /// as an index can.
    fn candidates(&self, collection: Collection, conditions: &Where) -> Result<Vec<Entry>> {
        // `+pos` keeps SQLite from walking the whole table in order instead.
        let name = collection.name();
        if collection == Collection::Inbox {
            const SENT: &str = "FROM log WHERE pos IN (SELECT pos FROM targets WHERE";
            return match conditions.get("key") {
                Some(Condition::Equals(Value::String(key))) => {
                    self.entries(&format!("{SENT} target = ?) ORDER BY +pos"), [key])
                }
                Some(Condition::Matches(pattern)) => self.entries(
                    &format!(
                        "{SENT} target >= CAST(? AS TEXT) AND target < CAST(? AS TEXT)) ORDER BY +pos"
                    ),
                    prefix_range(pattern),
                ),
                _ => self.entries("FROM log WHERE collection = ? ORDER BY +pos", [name]),
            };
        }
        let from = "FROM current WHERE collection = ?1 AND NOT ended";
        match conditions.get("key") {
            Some(Condition::Equals(Value::String(key))) => {
                self.entries(&format!("{from} AND key = ?2 ORDER BY +pos"), (name, key))
            }
            Some(Condition::Matches(pattern)) if collection == Collection::State => {
                let (low, high) = prefix_range(pattern);
                self.entries(
                    &format!(
                        "{from} AND key >= CAST(?2 AS TEXT) AND key < CAST(?3 AS TEXT) ORDER BY +pos"
                    ),
                    (name, low, high),
                )
            }
            _ => self.entries(&format!("{from} ORDER BY +pos"), [name]),
        }
    }
}

/// The range of texts that start as every match of the pattern does.
fn prefix_range(pattern: &str) -> (Vec<u8>, Vec<u8>) {
    let low = literal_prefix(pattern);
    // No UTF-8 text has this byte, so it ends the range of the prefix.
    let high = [low.as_slice(), &[0xff]].concat();
    (low, high)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::Config,
        store::{Scope, Store, system_clock},
    };

    // @special: docs/subscriptions/L1-subscriptions#conditions where-pattern
    #[test]
    fn the_patterns_of_reads_are_not_kept_and_those_of_watches_are() {
        let dir = tempfile::TempDir::new().unwrap();
        let config = Config::load(None).unwrap();
        let store = Store::open(&dir.path().join("relay.db"), config, system_clock()).unwrap();
        let me = Session {
            id: "me".into(),
            scope: Scope::mesh(),
        };
        let matches = |source: &str| -> Where {
            serde_json::from_value(json!({"key": {"matches": source}})).unwrap()
        };
        store
            .transact(|tx| {
                let data = json!({"value": 1});
                tx.write("me", "state", "read", "s", Default::default(), data)?;
                for source in ["read", "r.*"] {
                    let found = tx.select(&me, Collection::State, &matches(source))?;
                    assert_eq!(found.len(), 1);
                    assert!(!tx.patterns.contains_key(&vec![source.to_owned()]));
                }
                tx.prepare(&matches("watched"), true)?;
                assert!(tx.patterns.contains_key(&vec!["watched".to_owned()]));
                Ok(())
            })
            .unwrap();
    }
}

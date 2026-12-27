//! `where`: conditions over the fields of a change, shared by reads and watches.
//! [`Tx::satisfies`] is the only place that evaluates them.

use std::{borrow::Cow, collections::BTreeMap};

use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{Collection, Entry, Error, Result, Session, Tx};
use crate::pattern::literal_prefix;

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
                "description": "A value the field must equal, {\"not\": value}, or {\"matches\": pattern}, where the pattern is a regular expression that must match the whole string. On a hold's `key`, `matches` holds when the two patterns overlap.",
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

/// The fields conditions on a collection apply to; `<name>` stands for any.
fn fields(collection: Collection) -> &'static [&'static str] {
    match collection {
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
    fn field(&self, name: &str) -> Option<Cow<'_, Value>> {
        let text = |text: &str| Some(Cow::Owned(json!(text)));
        match name {
            "collection" => text(&self.collection),
            "key" => text(&self.key),
            "actor" => text(&self.actor),
            "id" => text(&self.id),
            "holder" => self.data.get("session").map(Cow::Borrowed),
            "action" => self.data.get("action").map(Cow::Borrowed),
            _ => match name.split_once('.')? {
                ("value", field) => self.data["value"].get(field).map(Cow::Borrowed),
                ("meta", field) => self.meta.get(field).and_then(|value| text(value)),
                _ => None,
            },
        }
    }
}

impl Tx<'_> {
    /// Refuses conditions on fields the collection does not have, and patterns
    /// beyond the limits. Only a watch names its collection in them.
    pub(super) fn check_where(
        &mut self,
        conditions: &Where,
        collection: Collection,
        is_watch: bool,
    ) -> Result<()> {
        let allowed = fields(collection);
        for (name, condition) in &conditions.0 {
            if !(is_field(allowed, name) || is_watch && name == "collection") {
                let watch = if is_watch { "collection, " } else { "" };
                return Err(Error::Refused(format!(
                    "`where` has no field `{name}` here; the fields are {watch}{}",
                    allowed.join(", ")
                )));
            }
            if let Condition::Matches(pattern) = condition {
                self.stored(std::slice::from_ref(pattern))?;
            }
        }
        Ok(())
    }

    /// Whether an entry meets the conditions, with `me` as the session asking.
    pub(super) fn satisfies(
        &mut self,
        conditions: &Where,
        entry: &Entry,
        me: &str,
    ) -> Result<bool> {
        for (name, condition) in &conditions.0 {
            let field = entry.field(name);
            let is_me = matches!(name.as_str(), "actor" | "holder");
            let equals = |wanted: &Value| {
                field.as_deref().is_some_and(|found| match wanted.as_str() {
                    Some("me") if is_me => found == me,
                    _ => found == wanted,
                })
            };
            let met = match condition {
                Condition::Equals(wanted) => equals(wanted),
                Condition::Not(unwanted) => !equals(unwanted),
                Condition::Matches(source) => match field.as_deref() {
                    Some(Value::String(text)) => {
                        let pattern = self.stored(std::slice::from_ref(source))?;
                        match entry.collection == "hold" && name == "key" {
                            true => self.overlap(&pattern, text)?.possible(),
                            false => pattern.matches(text),
                        }
                    }
                    _ => false,
                },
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
        self.check_where(conditions, collection, false)?;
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
                || self.may_read(&me.scope, collection.name(), &entry.key)?;
            if visible && self.satisfies(conditions, &entry, &me.id)? {
                found.push(entry);
            }
        }
        Ok(found)
    }

    /// Entries that can meet the conditions, narrowed by the one on `key` as far
    /// as an index can.
    fn candidates(&self, collection: Collection, conditions: &Where) -> Result<Vec<Entry>> {
        let from = match collection {
            Collection::Inbox => "FROM log WHERE collection = ?1",
            _ => "FROM current WHERE collection = ?1 AND NOT ended",
        };
        // `+pos` keeps SQLite from walking the whole table in order instead.
        let name = collection.name();
        match conditions.get("key") {
            Some(Condition::Equals(Value::String(key))) => {
                self.entries(&format!("{from} AND key = ?2 ORDER BY +pos"), (name, key))
            }
            Some(Condition::Matches(pattern))
                if matches!(collection, Collection::State | Collection::Inbox) =>
            {
                let low = literal_prefix(pattern);
                // No UTF-8 text has this byte, so it ends the range of the prefix.
                let high = [low.as_slice(), &[0xff]].concat();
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

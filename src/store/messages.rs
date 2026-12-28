//! Messages: change log entries in the inboxes of the handles they address.

use std::collections::HashSet;

use rusqlite::params;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{Collection, Entry, Error, Meta, Result, Session, Tx, Where};

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Send {
    /// Handles whose inboxes receive the message.
    pub targets: Vec<String>,
    /// The message. Its first non-blank line is what a delivery shows.
    pub content: String,
    /// Ids of the messages or changes this responds to.
    #[serde(default)]
    pub refs: Vec<String>,
    /// Names and values to attach, such as the commit it is about. relay does not interpret them.
    #[serde(default)]
    pub meta: Meta,
}

/// The first non-blank line, trimmed and cut to `limit` bytes.
fn first_line(content: &str, limit: usize) -> Option<&str> {
    let mut lines = content.split(['\n', '\r']).map(str::trim);
    let line = lines.find(|line| !line.is_empty())?;
    let mut end = limit.min(line.len());
    while !line.is_char_boundary(end) {
        end -= 1;
    }
    Some(&line[..end])
}

/// A session holding a message's target handle.
#[derive(Debug, JsonSchema, Serialize)]
pub struct TargetHolder {
    /// Public id of a session holding this handle.
    pub session: String,
    /// Whether one of that session's watches matches this message.
    pub watching: bool,
}

/// Holders for one target handle addressed by `message_send`.
#[derive(Debug, JsonSchema, Serialize)]
pub struct MessageTarget {
    /// Target handle addressed.
    pub handle: String,
    /// Sessions holding this handle when the message was sent.
    pub holders: Vec<TargetHolder>,
}

/// Result of `message_send`.
#[derive(Debug, JsonSchema, Serialize)]
pub struct MessageSendResult {
    /// Change log id of the message.
    pub id: String,
    /// Holders and watch status for each target handle.
    pub targets: Vec<MessageTarget>,
}

/// One message returned by `message_observe`.
#[derive(Debug, JsonSchema, Serialize)]
pub struct MessageRecord {
    /// Change log id of the message.
    pub id: String,
    /// Public id of the sending session.
    pub actor: String,
    /// RFC 3339 time the message was sent.
    pub time: String,
    /// Change ids this message responds to.
    pub refs: Vec<String>,
    /// Key-value metadata attached to the message.
    pub meta: Meta,
    /// Handles the message was sent to.
    pub targets: Vec<String>,
    /// Full message body.
    pub content: String,
    /// Public ids of sessions that have read this message.
    pub read_by: Vec<String>,
    /// Change log position of this message.
    pub pos: i64,
}

/// Result of `message_observe`.
#[derive(Debug, JsonSchema, Serialize)]
pub struct MessageObserveResult {
    pub messages: Vec<MessageRecord>,
}

impl Tx<'_> {
    pub fn message_send(&mut self, me: &Session, args: Send) -> Result<Value> {
        let summary = first_line(&args.content, self.config.limits.summary_bytes)
            .ok_or_else(|| Error::Refused("`content` must not be blank".into()))?;
        let mut targets = args.targets;
        if targets.is_empty() {
            return Err(Error::Refused("`targets` needs at least one handle".into()));
        }
        let note = self.note(me, args.refs, args.meta)?;
        let mut seen = HashSet::new();
        targets.retain(|target| seen.insert(target.clone()));

        let message = Uuid::new_v4().simple().to_string();
        let data = json!({"content": args.content});
        let mut results = Vec::new();
        for target in &targets {
            self.handle("target", target)?;
            self.require_write(&me.scope, "inbox", target)?;
            let note = note.clone();
            let mut entry = self.draft(&me.id, "inbox", target, summary, note, data.clone())?;
            entry.id.clone_from(&message);
            // Looked up before the write, which ends a matching `once` watch.
            let mut holders = Vec::new();
            for session in self.holders(target)? {
                let watching = self.is_watching(&session, &entry)?;
                holders.push(TargetHolder { session, watching });
            }
            self.appended = true;
            self.apply(entry)?;
            results.push(MessageTarget {
                handle: target.clone(),
                holders,
            });
        }
        Ok(serde_json::to_value(MessageSendResult {
            id: message,
            targets: results,
        })?)
    }

    pub fn message_observe(
        &mut self,
        me: &Session,
        conditions: Option<&Where>,
        conversation: Option<&str>,
        since: Option<i64>,
    ) -> Result<Value> {
        let mut entries = match (conditions, conversation) {
            (Some(conditions), None) if conditions.get("key").is_some() => {
                self.select(me, Collection::Inbox, conditions)?
            }
            (None, Some(id)) => self.conversation(me, id)?,
            _ => {
                return Err(Error::Refused(
                    "give either a `where` with a condition on `key`, or a `conversation`".into(),
                ));
            }
        };
        entries.retain(|entry| since.is_none_or(|since| entry.pos > since));
        // A message to several handles is one message with several entries.
        let mut shown = HashSet::new();
        entries.retain(|entry| shown.insert(entry.id.clone()));
        let mut messages = Vec::new();
        for entry in entries {
            let id = &entry.id;
            if entry.actor != me.id {
                self.db.execute(
                    "INSERT INTO reads (message, session, at) VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
                    params![id, me.id, self.now],
                )?;
            }
            messages.push(MessageRecord {
                id: id.clone(),
                actor: entry.actor.clone(),
                time: entry.time(),
                refs: entry.refs.clone(),
                meta: entry.meta.clone(),
                targets: self.column(
                    "SELECT key FROM log WHERE collection = 'inbox' AND id = ? ORDER BY pos",
                    id,
                )?,
                content: entry.data["content"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                read_by: self.column(
                    "SELECT session FROM reads WHERE message = ? ORDER BY at",
                    id,
                )?,
                pos: entry.pos,
            });
        }
        Ok(serde_json::to_value(MessageObserveResult { messages })?)
    }

    /// The message with this id and all that refs between messages connect to
    /// it, as far as the session may see them. The walk goes through the others.
    fn conversation(&mut self, me: &Session, id: &str) -> Result<Vec<Entry>> {
        let mut found = Vec::new();
        let mut reached = HashSet::from([id.to_owned()]);
        let mut next = vec![id.to_owned()];
        while let Some(message) = next.pop() {
            let entries = self.entries(
                "FROM log WHERE id = ? AND collection = 'inbox' ORDER BY pos",
                [&message],
            )?;
            // Not a message here, so nothing is connected through it.
            let Some(first) = entries.first() else {
                continue;
            };
            let replies = self.column(
                "SELECT log.id FROM refs JOIN log ON log.pos = refs.pos
                 WHERE refs.ref = ? AND log.collection = 'inbox'",
                &message,
            )?;
            for linked in first.refs.iter().cloned().chain(replies) {
                if reached.insert(linked.clone()) {
                    next.push(linked);
                }
            }
            let mut visible = false;
            for entry in entries {
                if entry.actor == me.id || self.may_read(&me.scope, "inbox", &entry.key)? {
                    visible = true;
                    found.push(entry);
                }
            }
            // The same answer whether the message is missing or out of reach.
            if !visible && message == id {
                break;
            }
        }
        if !found.iter().any(|entry| entry.id == id) {
            return Err(Error::Refused(
                "no message with that id that this session can read".into(),
            ));
        }
        found.sort_by_key(|entry| entry.pos);
        Ok(found)
    }

    fn column(&self, query: &str, message: &str) -> Result<Vec<String>> {
        let mut statement = self.db.prepare_cached(query)?;
        let values = statement.query_map([message], |row| row.get(0))?;
        Ok(values.collect::<rusqlite::Result<_>>()?)
    }
}

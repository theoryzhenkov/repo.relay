//! Messages: change log entries in the inboxes of the handles they address.

use rusqlite::params;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use super::{Entry, Error, Result, Session, Tx, holds::own_handle};

#[derive(Clone, Copy, Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Message,
    /// The sender expects a reply.
    Ask,
    /// Answers the newest message another session posted to the thread.
    Reply,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Send {
    /// Handles whose inboxes receive the message; starts a new thread.
    #[serde(default)]
    pub to: Vec<String>,
    /// Existing thread to post to instead; reaches its other participants.
    pub thread: Option<String>,
    pub kind: Kind,
    /// One line shown to sessions watching the inbox; they read the body with `message_observe`.
    pub summary: String,
    pub body: String,
    /// What prompted the message, such as a message id or revision. A reply defaults to the message it answers.
    pub cause: Option<String>,
}

impl Tx<'_> {
    pub fn message_send(&mut self, me: &Session, args: Send) -> Result<Value> {
        self.summary(&args.summary)?;
        let mut cause = args.cause;
        let (thread, mut targets) = match (args.thread, args.to.is_empty()) {
            (None, false) => (Uuid::new_v4().simple().to_string(), args.to),
            (Some(thread), true) => {
                let posts = self.thread(me, &thread)?;
                if matches!(args.kind, Kind::Reply) {
                    let answered = posts.iter().rev().find(|post| post.actor != me.id);
                    cause = cause.or(answered
                        .and_then(|post| post.data["message"].as_str())
                        .map(str::to_owned));
                }
                (thread, self.others(me, &posts)?)
            }
            _ => return Err(Error::Refused("give either `to` or `thread`".into())),
        };
        if matches!(args.kind, Kind::Reply) && cause.is_none() {
            return Err(Error::Refused(
                "a reply needs a message to answer: give its `thread` or its id as `cause`".into(),
            ));
        }
        let mut seen = std::collections::HashSet::new();
        targets.retain(|target| seen.insert(target.clone()));

        let message = Uuid::new_v4().simple().to_string();
        let kind = match args.kind {
            Kind::Message => "message",
            Kind::Ask => "ask",
            Kind::Reply => "reply",
        };
        let data = json!({"message": message, "thread": thread, "kind": kind, "body": args.body});
        let mut results = Vec::new();
        for target in &targets {
            self.handle("target", target)?;
            self.require_write(&me.scope, "inbox", target)?;
            let holders = self.holders(target)?;
            // Looked up before the write, which ends a matching `once` watch.
            let watched = self.is_watched(&holders, &me.id, target, &data)?;
            let status = match (holders.is_empty(), watched) {
                (true, _) => "unheld",
                (false, true) => "watched",
                (false, false) => "stored",
            };
            self.write(
                &me.id,
                "inbox",
                target,
                &args.summary,
                cause.as_deref(),
                data.clone(),
            )?;
            results.push(json!({"handle": target, "status": status, "holders": holders}));
        }
        Ok(json!({"message": message, "thread": thread, "targets": results}))
    }

    /// Where a post to a thread goes: the handles it was addressed to and the
    /// sessions that posted, without the caller and without naming anyone twice.
    fn others(&mut self, me: &Session, posts: &[Entry]) -> Result<Vec<String>> {
        let mut handles: Vec<String> = Vec::new();
        for post in posts {
            if !handles.contains(&post.key) && !self.holds_handle(&me.id, &post.key)? {
                handles.push(post.key.clone());
            }
        }
        for post in posts {
            let mut covered = post.actor == me.id;
            for handle in &handles {
                covered = covered || self.holds_handle(&post.actor, handle)?;
            }
            if !covered {
                handles.push(own_handle(&post.actor));
            }
        }
        if handles.is_empty() {
            return Err(Error::Refused(
                "the thread has no other participants".into(),
            ));
        }
        Ok(handles)
    }

    /// The thread's entries that the session may read or wrote itself.
    fn thread(&mut self, me: &Session, thread: &str) -> Result<Vec<Entry>> {
        let mut readable = Vec::new();
        for entry in self.entries(
            "FROM log WHERE collection = 'inbox' AND json_extract(data, '$.thread') = ? ORDER BY pos",
            [thread],
        )? {
            if entry.actor == me.id || self.may_read(&me.scope, "inbox", &entry.key)? {
                readable.push(entry);
            }
        }
        if readable.is_empty() {
            return Err(Error::Refused(format!(
                "no thread `{thread}` that this session can read"
            )));
        }
        Ok(readable)
    }

    pub fn message_observe(
        &mut self,
        me: &Session,
        handle: Option<&str>,
        thread: Option<&str>,
        since: Option<i64>,
    ) -> Result<Value> {
        let mut entries = match (handle, thread) {
            (Some(handle), None) => {
                self.require_read(&me.scope, "inbox", handle)?;
                self.entries(
                    "FROM log WHERE collection = 'inbox' AND key = ? ORDER BY pos",
                    [handle],
                )?
            }
            (None, Some(thread)) => self.thread(me, thread)?,
            _ => return Err(Error::Refused("give either `handle` or `thread`".into())),
        };
        entries.retain(|entry| since.is_none_or(|since| entry.pos > since));
        let mut messages: Vec<Value> = Vec::new();
        for entry in entries {
            let id = &entry.data["message"];
            // A message to several handles is one message with several entries.
            if messages.iter().any(|message| message["message"] == *id) {
                continue;
            }
            if entry.actor != me.id {
                self.db.execute(
                    "INSERT INTO reads (message, session, at) VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
                    params![id.as_str(), me.id, self.now],
                )?;
            }
            messages.push(json!({
                "message": id, "thread": entry.data["thread"], "kind": entry.data["kind"],
                "from": entry.actor, "to": self.column(
                    "SELECT key FROM log WHERE collection = 'inbox'
                     AND json_extract(data, '$.message') = ? ORDER BY pos", id)?,
                "summary": entry.summary, "body": entry.data["body"], "cause": entry.cause,
                "at": entry.time(), "pos": entry.pos,
                "read_by": self.column("SELECT session FROM reads WHERE message = ? ORDER BY at", id)?,
            }));
        }
        Ok(json!({"messages": messages}))
    }

    fn column(&self, query: &str, message: &Value) -> Result<Vec<String>> {
        let mut statement = self.db.prepare_cached(query)?;
        let values = statement.query_map([message.as_str()], |row| row.get(0))?;
        Ok(values.collect::<rusqlite::Result<_>>()?)
    }
}

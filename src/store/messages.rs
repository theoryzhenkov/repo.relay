//! Messages: change log entries in the inboxes of the handles they address.

use rusqlite::params;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use super::{Entry, Error, Meta, Result, Session, Tx, holds::own_handle};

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
    /// Ids of the messages or changes this responds to. A reply defaults to the message it answers.
    #[serde(default)]
    pub refs: Vec<String>,
    /// Names and values to attach, such as the commit it is about. relay does not interpret them.
    #[serde(default)]
    pub meta: Meta,
}

impl Tx<'_> {
    pub fn message_send(&mut self, me: &Session, args: Send) -> Result<Value> {
        self.summary(&args.summary)?;
        let mut refs = args.refs;
        let (thread, mut targets) = match (args.thread, args.to.is_empty()) {
            (None, false) => (Uuid::new_v4().simple().to_string(), args.to),
            (Some(thread), true) => {
                let posts = self.thread(me, &thread)?;
                if matches!(args.kind, Kind::Reply) && refs.is_empty() {
                    let answered = posts.iter().rev().find(|post| post.actor != me.id);
                    refs.extend(answered.map(|post| post.id.clone()));
                }
                (thread, self.others(me, &posts)?)
            }
            _ => return Err(Error::Refused("give either `to` or `thread`".into())),
        };
        if matches!(args.kind, Kind::Reply) && refs.is_empty() {
            return Err(Error::Refused(
                "a reply needs a message to answer: give its `thread` or its id in `refs`".into(),
            ));
        }
        let note = self.note(me, refs, args.meta)?;
        let mut seen = std::collections::HashSet::new();
        targets.retain(|target| seen.insert(target.clone()));

        let message = Uuid::new_v4().simple().to_string();
        let kind = match args.kind {
            Kind::Message => "message",
            Kind::Ask => "ask",
            Kind::Reply => "reply",
        };
        let data = json!({"thread": thread, "kind": kind, "body": args.body});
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
            let note = note.clone();
            let mut entry =
                self.draft(&me.id, "inbox", target, &args.summary, note, data.clone())?;
            entry.id.clone_from(&message);
            self.appended = true;
            self.apply(entry)?;
            results.push(json!({"handle": target, "status": status, "holders": holders}));
        }
        Ok(json!({"id": message, "thread": thread, "targets": results}))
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
            let id = &entry.id;
            // A message to several handles is one message with several entries.
            if messages.iter().any(|message| message["id"] == **id) {
                continue;
            }
            if entry.actor != me.id {
                self.db.execute(
                    "INSERT INTO reads (message, session, at) VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
                    params![id, me.id, self.now],
                )?;
            }
            messages.push(json!({
                "id": id, "thread": entry.data["thread"], "kind": entry.data["kind"],
                "actor": entry.actor, "to": self.column(
                    "SELECT key FROM log WHERE collection = 'inbox' AND id = ? ORDER BY pos", id)?,
                "summary": entry.summary, "body": entry.data["body"], "refs": entry.refs, "meta": entry.meta,
                "time": entry.time(), "pos": entry.pos,
                "read_by": self.column("SELECT session FROM reads WHERE message = ? ORDER BY at", id)?,
            }));
        }
        Ok(json!({"messages": messages}))
    }

    fn column(&self, query: &str, message: &str) -> Result<Vec<String>> {
        let mut statement = self.db.prepare_cached(query)?;
        let values = statement.query_map([message], |row| row.get(0))?;
        Ok(values.collect::<rusqlite::Result<_>>()?)
    }
}

//! Sessions, the secrets that act as them, and token scopes.

use rusqlite::{OptionalExtension, params};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::guide::Guide;

use super::{
    Collection, Entry, Error, Meta, Note, Result, Tx, Where, hash,
    holds::{ReleasedHold, own_handle, released_hold},
    iso, secret,
    watches::{WatchRecord, default_watches},
    words,
};

/// Patterns over `<collection>/<key>` that a token may read and write.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    #[serde(default)]
    pub read: Vec<String>,
    #[serde(default)]
    pub write: Vec<String>,
}

impl Scope {
    pub fn mesh() -> Self {
        let everything = || vec!["(?s).*".to_owned()];
        Self {
            read: everything(),
            write: everything(),
        }
    }
}

/// The session a request acts as.
pub struct Session {
    pub id: String,
    pub scope: Scope,
}

#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Join {
    /// Token that sets what the session may read and write. Not needed when the connection carries one or when resuming.
    pub token: Option<String>,
    /// Credential from an earlier `join`, to resume that session.
    pub credential: Option<String>,
    /// One line shown to other sessions.
    pub summary: Option<String>,
    /// Names and values that say what and where the session is, such as its harness or worktree. Replaces the earlier ones. relay does not interpret them.
    pub meta: Option<Meta>,
}

/// Result of `join`.
#[derive(Debug, JsonSchema, Serialize)]
pub struct JoinResult {
    /// Public id of this session.
    pub session: String,
    /// Secret credential that resumes this session from another connection.
    pub credential: String,
    /// Whether an existing session was resumed.
    pub resumed: bool,
    /// This machine's name, the same for every session on it.
    pub host: String,
    /// Change log id of the session's current entry.
    pub id: Option<String>,
    /// The watches a new session starts with: one for messages to anything it holds, one for holds of its that others break.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub watches: Option<Vec<WatchRecord>>,
    /// The operator's guide for agents, given to a new session if there is one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub guide: Option<Guide>,
}

/// Result of `leave`.
#[derive(Debug, JsonSchema, Serialize)]
pub struct LeaveResult {
    /// Public id of the session that ended.
    pub left: String,
    /// Change log id of the leave entry.
    pub id: String,
    /// Holds released as the session ended.
    pub released: Vec<ReleasedHold>,
}

/// One active session returned by `session_observe`.
#[derive(Debug, JsonSchema, Serialize)]
pub struct SessionRecord {
    /// Public session id.
    pub session: String,
    /// Host the session joined on.
    pub host: String,
    /// One-line summary set by the session, or null.
    pub summary: Option<String>,
    /// Key-value metadata attached to the session.
    pub meta: Meta,
    /// RFC 3339 time the session first joined.
    pub joined_at: String,
    /// RFC 3339 time of the session's last request.
    pub last_seen: String,
    /// Whether the session was seen within the inactivity window.
    pub active: bool,
    /// Change log id of the session's latest entry.
    pub id: String,
    /// Public id of the session that wrote the entry.
    pub actor: String,
    /// RFC 3339 time of the entry.
    pub time: String,
    /// Change ids this entry refers to.
    pub refs: Vec<String>,
}

/// Result of `session_observe`.
#[derive(Debug, JsonSchema, Serialize)]
pub struct SessionObserveResult {
    pub sessions: Vec<SessionRecord>,
}

impl Tx<'_> {
    pub(super) fn join(
        &mut self,
        connection: Option<&str>,
        connection_token: Option<&str>,
        args: Join,
    ) -> Result<(Value, String)> {
        let connection = connection.ok_or_else(|| {
            Error::Refused("this client sent no `Relay-Connection` header; `join` needs one on every request, set to a random secret".into())
        })?;
        if let Some(summary) = &args.summary {
            self.summary(summary)?;
        }
        if let Some(meta) = &args.meta {
            self.check_meta(meta)?;
        }
        let existing = match &args.credential {
            Some(credential) => Some(self.session_with(credential)?.ok_or_else(|| {
                Error::Refused(
                    "unknown credential: that session ended or belongs to another node".into(),
                )
            })?),
            None => self.session_with(connection)?,
        };
        let (id, resumed) = match existing {
            Some(session) => (session.id, true),
            None => {
                let (token, scope) = self.token(args.token.as_deref().or(connection_token))?;
                let id = self.new_session_id()?;
                self.db.execute(
                    "INSERT INTO sessions (id, scope, token, last_seen) VALUES (?, ?, ?, ?)",
                    params![id, serde_json::to_string(&scope)?, token, self.now],
                )?;
                (id, false)
            }
        };
        self.touch(&id)?;
        self.bind(connection, &id)?;
        let credential = match args.credential {
            Some(credential) => credential,
            None => {
                let credential = secret();
                self.bind(&credential, &id)?;
                credential
            }
        };

        let entry = self.session_entry(&id)?;
        let (before, meta_before) = entry.map_or_else(Default::default, |it| (it.data, it.meta));
        let meta = args.meta.unwrap_or_else(|| meta_before.clone());
        let summary = match args.summary {
            Some(summary) => json!(summary),
            None => before["summary"].clone(),
        };
        let data = json!({
            "action": "join",
            "host": self.host,
            "summary": summary,
            "joined_at": match &before["joined_at"] {
                Value::Null => json!(iso(self.now)),
                joined_at => joined_at.clone(),
            },
        });
        if data != before || meta != meta_before {
            self.write(
                &id,
                "session",
                &id,
                summary.as_str().unwrap_or("join"),
                Note {
                    meta,
                    ..Note::default()
                },
                data,
            )?;
        }
        let mut watches = None;
        if !resumed {
            let data =
                json!({"action": "take", "session": id, "context": "this session's own handle"});
            self.write(&id, "hold", &own_handle(&id), "take", Note::default(), data)?;
            let me = self.session_on(Some(connection))?;
            let mut created = Vec::new();
            for selector in default_watches()? {
                created.push(self.create_watch(&me, selector)?);
            }
            watches = Some(created);
        }
        let change = self.session_entry(&id)?.map(|entry| entry.id);
        let result = JoinResult {
            session: id.clone(),
            credential,
            resumed,
            host: self.host.to_owned(),
            id: change,
            watches,
            guide: None,
        };
        Ok((serde_json::to_value(result)?, id))
    }

    /// An id made of words, which nothing in this store has ever been called.
    fn new_session_id(&self) -> Result<String> {
        loop {
            let id = words::pick();
            let is_known: bool = self.db.query_row(
                "SELECT EXISTS (SELECT 1 FROM sessions WHERE id = ?1)
                 OR EXISTS (SELECT 1 FROM log WHERE actor = ?1)
                 OR EXISTS (SELECT 1 FROM current WHERE actor = ?1 OR holder = ?1)
                 OR EXISTS (SELECT 1 FROM homes WHERE session = ?1)
                 OR EXISTS (SELECT 1 FROM reads WHERE session = ?1)",
                [&id],
                |row| row.get(0),
            )?;
            if !is_known {
                return Ok(id);
            }
        }
    }

    pub fn leave(&mut self, me: &Session) -> Result<Value> {
        let (left, released) = self.end_session(&me.id, "leave")?;
        Ok(serde_json::to_value(LeaveResult {
            left: me.id.clone(),
            id: left.id,
            released,
        })?)
    }

    /// Ends a session: its holds are released, and its watches, queue, and
    /// secrets go with it. Returns the entry that ended it and the releases.
    pub(super) fn end_session(
        &mut self,
        id: &str,
        action: &str,
    ) -> Result<(Entry, Vec<ReleasedHold>)> {
        for watch in self.watches_of(id)? {
            let data = json!({"action": "cancel"});
            self.write(id, "watch", &watch.id, "cancel", Note::default(), data)?;
        }
        let mut released = Vec::new();
        for hold in self.holds_of(id)? {
            let release = self.end_hold(id, id, &hold.key, "release")?;
            released.push(released_hold(release));
        }
        // The entry is the session's own, so it keeps the session's `meta` for
        // conditions that name it.
        let meta = self
            .session_entry(id)?
            .map(|entry| entry.meta)
            .unwrap_or_default();
        let note = Note {
            meta,
            ..Note::default()
        };
        let data = json!({"action": action});
        let ended = self.write(id, "session", id, action, note, data)?;
        self.db.execute("DELETE FROM sessions WHERE id = ?", [id])?;
        self.patterns.clear();
        Ok((ended, released))
    }

    pub fn session_observe(&mut self, me: &Session, conditions: &Where) -> Result<Value> {
        let sessions: Vec<_> = self
            .select(me, Collection::Session, conditions)?
            .iter()
            .map(|entry| self.describe(entry))
            .collect::<Result<_>>()?;
        Ok(serde_json::to_value(SessionObserveResult { sessions })?)
    }

    fn describe(&self, entry: &Entry) -> Result<SessionRecord> {
        let last_seen: u64 = self.db.query_row(
            "SELECT last_seen FROM sessions WHERE id = ?",
            [&entry.key],
            |row| row.get(0),
        )?;
        let silent = u128::from(self.now.saturating_sub(last_seen));
        Ok(SessionRecord {
            session: entry.key.clone(),
            host: entry.data["host"].as_str().unwrap_or_default().to_owned(),
            summary: entry.data["summary"].as_str().map(str::to_owned),
            meta: entry.meta.clone(),
            joined_at: entry.data["joined_at"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
            last_seen: iso(last_seen),
            active: silent <= self.config.sessions.inactive_after.as_millis(),
            id: entry.id.clone(),
            actor: entry.actor.clone(),
            time: entry.time(),
            refs: entry.refs.clone(),
        })
    }

    pub(super) fn session_data(&self, id: &str) -> Result<Value> {
        Ok(self
            .session_entry(id)?
            .map_or(Value::Null, |entry| entry.data))
    }

    fn session_entry(&self, id: &str) -> Result<Option<Entry>> {
        let entries = self.entries(
            "FROM current WHERE collection = 'session' AND key = ? AND NOT ended",
            [id],
        )?;
        Ok(entries.into_iter().next())
    }

    /// When the session last made a request, unless this node may not read it.
    pub(super) fn last_seen(&self, id: &str) -> Result<Option<String>> {
        let last_seen = self
            .db
            .query_row("SELECT last_seen FROM sessions WHERE id = ?", [id], |row| {
                row.get(0)
            })
            .optional()?;
        Ok(last_seen.map(iso))
    }

    /// Sessions that joined through this node.
    pub(super) fn local_sessions(&self) -> Result<Vec<String>> {
        let mut statement = self
            .db
            .prepare_cached("SELECT id FROM sessions WHERE scope IS NOT NULL ORDER BY rowid")?;
        let ids = statement.query_map([], |row| row.get(0))?;
        Ok(ids.collect::<rusqlite::Result<_>>()?)
    }

    pub(super) fn session_on(&self, connection: Option<&str>) -> Result<Session> {
        connection
            .map(|connection| self.session_with(connection))
            .transpose()?
            .flatten()
            .ok_or(Error::NotJoined)
    }

    fn session_with(&self, secret: &str) -> Result<Option<Session>> {
        let row: Option<(String, String)> = self
            .db
            .query_row(
                "SELECT id, scope FROM sessions
                 WHERE id = (SELECT session FROM connections WHERE hash = ?)",
                [hash(secret)],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        row.map(|(id, scope)| {
            Ok(Session {
                id,
                scope: serde_json::from_str(&scope)?,
            })
        })
        .transpose()
    }

    fn bind(&self, secret: &str, session: &str) -> Result<()> {
        self.db.execute(
            "INSERT OR REPLACE INTO connections (hash, session) VALUES (?, ?)",
            [&hash(secret), session],
        )?;
        Ok(())
    }

    pub(super) fn touch(&self, id: &str) -> Result<()> {
        self.db.execute(
            "UPDATE sessions SET last_seen = ? WHERE id = ?",
            params![self.now, id],
        )?;
        Ok(())
    }

    /// Refuses a scope that reaches beyond that of the token minting it.
    pub(super) fn require_narrower(&mut self, own: &Scope, scope: &Scope) -> Result<()> {
        for (what, own, new) in [
            ("read", &own.read, &scope.read),
            ("write", &own.write, &scope.write),
        ] {
            let wider = self.stored(own)?;
            // Compiled together too, because that is how requests will use them.
            self.stored(new)?;
            for source in new {
                let found = self
                    .compile(source)?
                    .escapes("", &wider, &self.config.holds);
                self.require_inside(
                    source,
                    "matches",
                    &format!("the minting token cannot {what}"),
                    found,
                )?;
            }
        }
        Ok(())
    }

    /// Whether the scope covers what the entry is about, or for a message one of
    /// the handles it went to.
    pub(crate) fn may_read_entry(&mut self, scope: &Scope, entry: &Entry) -> Result<bool> {
        for key in entry.keys() {
            if self.may_read(scope, &entry.collection, key)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(crate) fn may_read(&mut self, scope: &Scope, collection: &str, key: &str) -> Result<bool> {
        let name = format!("{collection}/{key}");
        let node = match self.node_scope {
            Some(node) => self.stored(&node.read)?.matches(&name),
            None => true,
        };
        Ok(node && self.stored(&scope.read)?.matches(&name))
    }

    /// The write patterns a session is bound by, and what each belongs to.
    pub(super) fn write_scopes(&self, scope: &Scope) -> Vec<(Vec<String>, &'static str)> {
        let session = (scope.write.clone(), "this session's token");
        let node = self
            .node_scope
            .map(|node| (node.write.clone(), "this node's credential"));
        std::iter::once(session).chain(node).collect()
    }

    pub(super) fn require_read(
        &mut self,
        scope: &Scope,
        collection: &str,
        key: &str,
    ) -> Result<()> {
        if self.may_read(scope, collection, key)? {
            return Ok(());
        }
        Err(Error::Refused(format!(
            "this session's token cannot read `{collection}/{key}`"
        )))
    }

    pub(super) fn require_write(
        &mut self,
        scope: &Scope,
        collection: &str,
        key: &str,
    ) -> Result<()> {
        let name = format!("{collection}/{key}");
        for (write, who) in self.write_scopes(scope) {
            if !self.stored(&write)?.matches(&name) {
                return Err(Error::Refused(format!("{who} cannot write `{name}`")));
            }
        }
        Ok(())
    }
}

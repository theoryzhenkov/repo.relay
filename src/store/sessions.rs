//! Sessions, the secrets that act as them, and token scopes.

use rusqlite::{OptionalExtension, params};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{Entry, Error, Meta, Note, Result, Tx, hash, holds::own_handle, iso, secret};

/// Like other errors about an id, it leaves the id out: the caller may have
/// given a credential by mistake.
const NO_SESSION: &str = "no such session";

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
    /// One line shown to other sessions; relay does not interpret it.
    pub status: Option<String>,
    /// Names and values that say what and where the session is, such as its harness or worktree. Replaces the earlier ones. relay does not interpret them.
    pub meta: Option<Meta>,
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
        for text in [&args.summary, &args.status].into_iter().flatten() {
            self.summary(text)?;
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
                let id = Uuid::new_v4().simple().to_string()[..12].to_owned();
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
        let keep = |new: Option<String>, field: &str| match new {
            Some(new) => json!(new),
            None => before[field].clone(),
        };
        let summary = keep(args.summary, "summary");
        let data = json!({
            "action": "join",
            "host": self.host,
            "summary": summary,
            "status": keep(args.status, "status"),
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
        if !resumed {
            let data =
                json!({"action": "take", "session": id, "context": "this session's own handle"});
            self.write(&id, "hold", &own_handle(&id), "take", Note::default(), data)?;
        }
        Ok((
            json!({"session": id, "credential": credential, "resumed": resumed}),
            id,
        ))
    }

    pub fn leave(&mut self, me: &Session) -> Result<Value> {
        let released = self.end_session(&me.id, "leave")?;
        Ok(json!({"left": me.id, "released": released}))
    }

    /// Ends a session: its holds are released, and its watches, queue, and
    /// secrets go with it.
    pub(super) fn end_session(&mut self, id: &str, action: &str) -> Result<Vec<String>> {
        for watch in self.watches_of(id)? {
            let data = json!({"action": "cancel"});
            self.write(id, "watch", &watch.id, "cancel", Note::default(), data)?;
        }
        let holds = self.holds_of(id)?;
        for hold in &holds {
            self.end_hold(id, id, &hold.key, "release")?;
        }
        let data = json!({"action": action});
        self.write(id, "session", id, action, Note::default(), data)?;
        self.db.execute("DELETE FROM sessions WHERE id = ?", [id])?;
        self.patterns.clear();
        Ok(holds.into_iter().map(|hold| hold.key).collect())
    }

    pub fn session_observe(&mut self, me: &Session, id: Option<&str>) -> Result<Value> {
        if let Some(id) = id {
            if !self.may_read(&me.scope, "session", id)? {
                let error = "this session's token cannot read that session";
                return Err(Error::Refused(error.into()));
            }
            let mut session = self.describe(id)?;
            session["holds"] = self
                .holds_of(id)?
                .iter()
                .map(super::holds::hold_json)
                .collect();
            return Ok(json!({"sessions": [session]}));
        }
        let mut sessions = Vec::new();
        for entry in self.current("session")? {
            if self.may_read(&me.scope, "session", &entry.key)? {
                sessions.push(self.describe(&entry.key)?);
            }
        }
        Ok(json!({"sessions": sessions}))
    }

    fn describe(&self, id: &str) -> Result<Value> {
        let last_seen: u64 = self
            .db
            .query_row("SELECT last_seen FROM sessions WHERE id = ?", [id], |row| {
                row.get(0)
            })
            .optional()?
            .ok_or_else(|| Error::Refused(NO_SESSION.into()))?;
        let Entry { data, meta, .. } = self
            .session_entry(id)?
            .ok_or_else(|| Error::Refused(NO_SESSION.into()))?;
        let silent = u128::from(self.now.saturating_sub(last_seen));
        Ok(json!({
            "session": id,
            "host": data["host"],
            "summary": data["summary"],
            "status": data["status"],
            "meta": meta,
            "joined_at": data["joined_at"],
            "last_seen": iso(last_seen),
            "active": silent <= self.config.sessions.inactive_after.as_millis(),
        }))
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

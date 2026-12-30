//! The node's durable store: one change log, and the tables derived from it.
//!
//! Every write becomes an [`Entry`]. [`Tx::write`] stamps it with a revision and
//! [`Tx::apply`] stores it, updates current values, and queues deliveries, all
//! in the transaction of the request that caused it.

mod conditions;
mod deliveries;
mod holds;
mod messages;
mod retention;
mod sessions;
mod state;
mod sync;
mod tokens;
mod watches;
mod words;

use std::{
    collections::{BTreeMap, HashMap},
    path::{Path, PathBuf},
    sync::Arc,
    sync::Mutex,
};

use rusqlite::{Connection, OptionalExtension, Row, Transaction, params};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::Notify;
use uuid::Uuid;

use crate::{
    config::Config,
    guide::{self, Guide},
    link::Upstream,
    pattern::Pattern,
    rev,
};

pub use conditions::{Condition, Where};
pub use deliveries::{Batch, Delivery, ToolDelivery};
pub use holds::{Break, HoldObserveResult, HoldSet, HoldSetResult, Take};
pub use messages::{MessageObserveResult, MessageSendResult, Send};
pub use sessions::{Join, JoinResult, LeaveResult, Scope, Session, SessionObserveResult};
pub use state::{StateObserveResult, StateSet, StateSetResult};
pub use sync::{Absorbed, Cas, Reply, Request, Verdict, credential_scope};
pub use tokens::Minted;
pub use watches::{Collection, Mode, NewWatch, WatchObserveResult, WatchSet, WatchSetResult};

const SCHEMA: &str = include_str!("schema.sql");

/// The store's file. The number changes with the format, so that each format has
/// a file of its own and no release touches another's.
pub const FILE: &str = "relay-5.db";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("not joined: this connection has no session; call `join` first")]
    NotJoined,
    /// The request is invalid or not allowed; the text is for the caller.
    #[error("{0}")]
    Refused(String),
    #[error("storage failure")]
    Storage(#[from] rusqlite::Error),
}

impl From<String> for Error {
    fn from(message: String) -> Self {
        Self::Refused(message)
    }
}

impl From<serde_json::Error> for Error {
    fn from(error: serde_json::Error) -> Self {
        Self::Storage(rusqlite::Error::ToSqlConversionFailure(error.into()))
    }
}

pub type Result<T> = std::result::Result<T, Error>;

pub type Clock = Arc<dyn Fn() -> u64 + std::marker::Send + Sync>;

pub fn system_clock() -> Clock {
    Arc::new(|| chrono::Utc::now().timestamp_millis().max(0) as u64)
}

pub struct Store {
    inner: Mutex<Inner>,
    config: Config,
    clock: Clock,
    host: String,
    /// The hub this node belongs to, if one is configured.
    upstream: Option<Upstream>,
    /// The file with the guide that joining agents get, if they get one.
    guide: Option<PathBuf>,
    /// Signalled after a transaction that queued a delivery.
    queued: Notify,
    /// Signalled after a transaction that stored what other stores should get.
    appended: Notify,
}

struct Inner {
    db: Connection,
    patterns: HashMap<Vec<String>, Arc<Pattern>>,
}

/// What a client attaches to a session or change.
pub type Meta = BTreeMap<String, String>;

/// What an actor says about a change beyond its content.
#[derive(Clone, Debug, Default)]
struct Note {
    refs: Vec<String>,
    meta: Meta,
}

/// One change log entry.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Entry {
    /// Where this store has it; every store numbers for itself.
    #[serde(skip)]
    pub pos: i64,
    pub rev: String,
    /// The change's id, which is its revision.
    pub id: String,
    pub collection: String,
    /// Empty for a message, which has targets instead; see [`Entry::keys`].
    pub key: String,
    pub actor: String,
    pub summary: String,
    /// Ids of the changes this one responds to.
    pub refs: Vec<String>,
    pub meta: Meta,
    /// The actor's delivery cursor when it wrote.
    pub seen: i64,
    pub data: Value,
}

const ENTRY: &str = "pos, rev, id, collection, key, actor, summary, refs, meta, seen, data";

impl Entry {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            pos: row.get(0)?,
            rev: row.get(1)?,
            id: row.get(2)?,
            collection: row.get(3)?,
            key: row.get(4)?,
            actor: row.get(5)?,
            summary: row.get(6)?,
            refs: json_column(row, 7)?,
            meta: json_column(row, 8)?,
            seen: row.get(9)?,
            data: row.get(10)?,
        })
    }

    fn time(&self) -> String {
        iso(rev::time_ms(&self.rev))
    }

    /// What the entry is about: its key, or the handles a message went to.
    fn keys(&self) -> Vec<&str> {
        if self.collection != "inbox" {
            return vec![&self.key];
        }
        let targets = self.data["targets"].as_array();
        let targets = targets.into_iter().flatten();
        targets.filter_map(Value::as_str).collect()
    }

    /// The names that read scopes apply to. Whoever may read one of them may
    /// read the entry.
    fn names(&self) -> Vec<String> {
        let keys = self.keys().into_iter();
        keys.map(|key| format!("{}/{key}", self.collection))
            .collect()
    }

    /// The key as clients see it.
    fn shown_key(&self) -> Key {
        match self.collection.as_str() {
            "inbox" => Key::Targets(self.keys().into_iter().map(str::to_owned).collect()),
            _ => Key::One(self.key.clone()),
        }
    }

    pub fn to_json(&self) -> Value {
        json!({
            "pos": self.pos, "id": self.id, "rev": self.rev, "collection": self.collection, "key": self.shown_key(),
            "actor": self.actor, "summary": self.summary, "refs": self.refs,
            "meta": self.meta, "seen": self.seen, "time": self.time(), "data": self.data,
        })
    }
}

/// What a change is about, as clients see it.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(untagged)]
pub enum Key {
    /// A session id, a hold's pattern, or a state key.
    One(String),
    /// The handles a message went to.
    Targets(Vec<String>),
}

fn json_column<T: serde::de::DeserializeOwned>(row: &Row<'_>, index: usize) -> rusqlite::Result<T> {
    let text: String = row.get(index)?;
    serde_json::from_str(&text).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(index, rusqlite::types::Type::Text, error.into())
    })
}

/// Who makes a request, and what becomes of its session's deliveries.
#[derive(Clone, Copy)]
pub struct Caller<'a> {
    /// The secret identifying the connection.
    pub connection: Option<&'a str>,
    /// Leave pending deliveries for another channel to hand out.
    pub keep_deliveries: bool,
}

/// Result of `wait`.
#[derive(Debug, JsonSchema, Serialize)]
pub struct WaitResult {
    /// Whether the timeout elapsed before a delivery arrived.
    pub timed_out: bool,
}

/// What a request gets back: its own result, plus what every response carries.
pub struct Response {
    pub result: Result<Value>,
    /// The change log position the result reflects.
    pub pos: Option<i64>,
    /// Why the store may not have had everything the hub had, as far as it
    /// may read.
    pub incomplete: Option<String>,
    pub deliveries: Vec<Delivery>,
}

impl Response {
    pub fn refused(error: Error) -> Self {
        Self {
            result: Err(error),
            pos: None,
            incomplete: None,
            deliveries: Vec::new(),
        }
    }
}

impl Store {
    pub fn open(path: &Path, config: Config, clock: Clock) -> anyhow::Result<Self> {
        let db = Connection::open(path)?;
        db.pragma_update(None, "journal_mode", "WAL")?;
        db.pragma_update(None, "synchronous", "NORMAL")?;
        db.pragma_update(None, "foreign_keys", true)?;
        db.execute_batch(SCHEMA)?;
        let node = &Uuid::new_v4().simple().to_string()[..8];
        db.execute(
            "INSERT INTO meta (id, node, rev) VALUES (0, ?, '') ON CONFLICT DO NOTHING",
            [node],
        )?;
        Ok(Self {
            inner: Mutex::new(Inner {
                db,
                patterns: HashMap::new(),
            }),
            config,
            clock,
            host: short_host(&hostname::get()?.to_string_lossy()),
            upstream: None,
            guide: None,
            queued: Notify::new(),
            appended: Notify::new(),
        })
    }

    /// Makes the store part of a mesh. Until the hub is reached it works alone
    /// and says that what it returns may be incomplete.
    pub fn behind(mut self, upstream: Upstream) -> Self {
        self.upstream = Some(upstream);
        self
    }

    /// Gives every session that joins the guide in this file.
    pub fn guided_by(mut self, guide: PathBuf) -> Self {
        self.guide = Some(guide);
        self
    }

    pub(crate) fn guide(&self) -> Option<Guide> {
        self.guide.as_deref().and_then(guide::read)
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub(crate) fn upstream(&self) -> Option<&Upstream> {
        self.upstream.as_ref()
    }

    /// Runs `work` in one transaction, after pruning what retention has expired.
    pub fn transact<T>(&self, work: impl FnOnce(&mut Tx<'_>) -> Result<T>) -> Result<T> {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Inner { db, patterns } = &mut *inner;
        let mut tx = Tx {
            db: db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?,
            patterns,
            config: &self.config,
            host: &self.host,
            node_scope: self.upstream.as_ref().map(|upstream| &upstream.scope),
            now: (self.clock)(),
            queued: false,
            appended: false,
        };
        tx.prune()?;
        let value = work(&mut tx)?;
        let (queued, appended) = (tx.queued, tx.appended);
        tx.db.commit()?;
        if appended {
            self.appended.notify_waiters();
        }
        if queued {
            self.queued.notify_waiters();
        }
        Ok(value)
    }

    /// Runs one request of the session bound to the connection. A refused request
    /// changes nothing, but still counts as activity and carries deliveries.
    pub fn request(
        &self,
        caller: Caller<'_>,
        work: impl FnOnce(&mut Tx<'_>, &Session) -> Result<Value>,
    ) -> Response {
        self.respond(caller, |tx| {
            let session = tx.session_on(caller.connection)?;
            tx.touch(&session.id)?;
            let result = tx.attempt(|tx| work(tx, &session))?;
            Ok((result, session.id))
        })
    }

    /// Like `request`, for the first part of a request that ends in another
    /// transaction: hands out no deliveries, so none are lost in between.
    pub(crate) fn begin<T>(
        &self,
        caller: Caller<'_>,
        work: impl FnOnce(&mut Tx<'_>, &Session) -> Result<T>,
    ) -> Result<T> {
        self.transact(|tx| {
            let session = tx.session_on(caller.connection)?;
            tx.touch(&session.id)?;
            tx.attempt(|tx| work(tx, &session))
        })?
    }

    pub fn join(&self, caller: Caller<'_>, token: Option<&str>, args: Join) -> Response {
        self.respond(caller, |tx| {
            let (mut value, id) = tx.join(caller.connection, token, args)?;
            if value["resumed"] == false
                && let Some(guide) = self.guide()
            {
                value["guide"] = json!(guide);
            }
            Ok((Ok(value), id))
        })
    }

    fn respond(
        &self,
        caller: Caller<'_>,
        work: impl FnOnce(&mut Tx<'_>) -> Result<(Result<Value>, String)>,
    ) -> Response {
        let incomplete = self.incomplete();
        self.transact(|tx| {
            let (result, session) = work(tx)?;
            Ok(Response {
                incomplete,
                result,
                deliveries: if caller.keep_deliveries {
                    Vec::new()
                } else {
                    tx.take_pending(&session)?
                },
                pos: Some(tx.head()?),
            })
        })
        .unwrap_or_else(Response::refused)
    }

    /// Waits until the session has pending deliveries or `timeout` passes, and
    /// hands them out whatever the caller asks for everywhere else.
    pub async fn wait(&self, caller: Caller<'_>, timeout: std::time::Duration) -> Response {
        let caller = Caller {
            keep_deliveries: false,
            ..caller
        };
        // No deadline when the timeout is too long to express.
        let deadline = tokio::time::Instant::now().checked_add(timeout);
        loop {
            // Listen before looking, so a delivery queued in between is not missed.
            let queued = self.queued.notified();
            tokio::pin!(queued);
            queued.as_mut().enable();
            let mut response = self.request(caller, |_, _| {
                Ok(serde_json::to_value(WaitResult { timed_out: false })?)
            });
            if response.result.is_err() || !response.deliveries.is_empty() {
                return response;
            }
            match deadline {
                None => queued.await,
                Some(deadline) => {
                    if tokio::time::timeout_at(deadline, queued).await.is_err() {
                        response.result = serde_json::to_value(WaitResult { timed_out: true })
                            .map_err(Into::into);
                        return response;
                    }
                }
            }
        }
    }

    /// The change log after `since`, as far as `token` may read it.
    pub fn log(&self, token: Option<&str>, since: i64) -> Result<Value> {
        let incomplete = self.incomplete();
        self.transact(|tx| {
            let (_, scope) = tx.token(token)?;
            let mut entries = tx.entries("FROM log WHERE pos > ? ORDER BY pos", [since])?;
            let mut readable = Vec::new();
            for entry in entries.drain(..) {
                if tx.may_read_entry(&scope, &entry)? {
                    readable.push(entry.to_json());
                }
            }
            let mut log = json!({
                "entries": readable, "pos": tx.head()?, "pruned_pos": tx.pruned_pos()?,
                "complete": incomplete.is_none(),
            });
            if let Some(why) = incomplete {
                log["incomplete"] = json!(why);
            }
            Ok(log)
        })
    }

    /// Prunes now instead of at the next request.
    pub fn gc(&self, token: Option<&str>) -> Result<Value> {
        self.transact(|tx| {
            tx.token(token)?;
            Ok(json!({"pos": tx.head()?, "pruned_pos": tx.pruned_pos()?}))
        })
    }
}

/// One transaction. Its methods are spread over this module's files by topic.
pub struct Tx<'a> {
    db: Transaction<'a>,
    patterns: &'a mut HashMap<Vec<String>, Arc<Pattern>>,
    config: &'a Config,
    host: &'a str,
    /// What the node's credential lets anything here read and write.
    node_scope: Option<&'a Scope>,
    now: u64,
    queued: bool,
    appended: bool,
}

impl Tx<'_> {
    /// Runs `work`, undoing its writes if the request is refused.
    fn attempt<T>(&mut self, work: impl FnOnce(&mut Self) -> Result<T>) -> Result<Result<T>> {
        self.db.execute_batch("SAVEPOINT request")?;
        let result = work(self);
        match result {
            Err(Error::Storage(error)) => return Err(error.into()),
            Err(_) => self
                .db
                .execute_batch("ROLLBACK TO request; RELEASE request")?,
            Ok(_) => self.db.execute_batch("RELEASE request")?,
        }
        Ok(result)
    }

    /// Records a change made by the session `actor`.
    fn write(
        &mut self,
        actor: &str,
        collection: &str,
        key: &str,
        summary: &str,
        note: Note,
        data: Value,
    ) -> Result<Entry> {
        let entry = self.draft(actor, collection, key, summary, note, data)?;
        self.appended = true;
        self.apply(entry)
    }

    /// A stamped entry that is not stored yet.
    fn draft(
        &mut self,
        actor: &str,
        collection: &str,
        key: &str,
        summary: &str,
        note: Note,
        data: Value,
    ) -> Result<Entry> {
        let seen = self
            .db
            .query_row("SELECT seen FROM sessions WHERE id = ?", [actor], |row| {
                row.get(0)
            })
            .optional()?;
        let rev = self.stamp()?;
        Ok(Entry {
            pos: 0,
            id: rev.clone(),
            rev,
            collection: collection.to_owned(),
            key: key.to_owned(),
            actor: actor.to_owned(),
            summary: summary.to_owned(),
            refs: note.refs,
            meta: note.meta,
            seen: seen.unwrap_or(0),
            data,
        })
    }

    /// A new revision, higher than every one this store has seen.
    fn stamp(&self) -> Result<String> {
        let (node, last): (String, String) =
            self.db.query_row("SELECT node, rev FROM meta", [], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?;
        let rev = rev::next(&last, self.now, &node);
        self.db.execute("UPDATE meta SET rev = ?", [&rev])?;
        Ok(rev)
    }

    /// Stores an entry, updates the current values it changes, and queues it
    /// for the watches it matches.
    fn apply(&mut self, mut entry: Entry) -> Result<Entry> {
        let refs = serde_json::to_string(&entry.refs)?;
        let meta = serde_json::to_string(&entry.meta)?;
        self.db.execute(
            "INSERT INTO log (rev, id, collection, key, actor, summary, refs, meta, seen, data)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            params![
                entry.rev,
                entry.id,
                entry.collection,
                entry.key,
                entry.actor,
                entry.summary,
                refs,
                meta,
                entry.seen,
                entry.data
            ],
        )?;
        entry.pos = self.db.last_insert_rowid();
        let mut referring = self
            .db
            .prepare_cached("INSERT OR IGNORE INTO refs (ref, pos) VALUES (?, ?)")?;
        for id in &entry.refs {
            referring.execute(params![id, entry.pos])?;
        }
        drop(referring);
        if entry.collection == "inbox" {
            let mut addressed = self
                .db
                .prepare_cached("INSERT OR IGNORE INTO targets (target, pos) VALUES (?, ?)")?;
            for target in entry.keys() {
                addressed.execute(params![target, entry.pos])?;
            }
        }
        self.db
            .execute("UPDATE meta SET rev = max(rev, ?)", [&entry.rev])?;
        let is_current = self.update_current(&entry)?;
        self.route(&entry, is_current)?;
        Ok(entry)
    }

    /// Makes the entry its key's current one unless that has a higher revision.
    fn update_current(&mut self, entry: &Entry) -> Result<bool> {
        let Some(holder) = entry.holder() else {
            return Ok(true);
        };
        let changed = self.db.execute(
            "INSERT INTO current (holder, pos, rev, id, collection, key, actor, summary, refs, meta, seen, data, ended)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT (collection, key, holder) DO UPDATE SET
               pos = excluded.pos, rev = excluded.rev, id = excluded.id, actor = excluded.actor,
               summary = excluded.summary, refs = excluded.refs, meta = excluded.meta, seen = excluded.seen,
               data = excluded.data, ended = excluded.ended
             WHERE excluded.rev > current.rev",
            params![
                holder,
                entry.pos,
                entry.rev,
                entry.id,
                entry.collection,
                entry.key,
                entry.actor,
                entry.summary,
                serde_json::to_string(&entry.refs)?,
                serde_json::to_string(&entry.meta)?,
                entry.seen,
                entry.data,
                !entry.sets_value()
            ],
        )?;
        let session = match entry.collection.as_str() {
            "session" => &entry.key,
            "hold" | "watch" => holder,
            _ => return Ok(changed > 0),
        };
        if changed > 0 && entry.sets_value() {
            // A session joined here has its row already. One known only by its
            // holds needs a row too, so that they end when it falls silent.
            self.db.execute(
                "INSERT INTO sessions (id, last_seen) VALUES (?, ?) ON CONFLICT DO NOTHING",
                params![session, rev::time_ms(&entry.rev)],
            )?;
        } else if changed > 0 && entry.collection == "session" {
            self.db
                .execute("DELETE FROM sessions WHERE id = ?", [session])?;
        }
        Ok(changed > 0)
    }

    /// Current values in a collection. Messages are never replaced, so an inbox
    /// has none.
    fn current(&self, collection: &str) -> Result<Vec<Entry>> {
        self.entries(
            "FROM current WHERE collection = ? AND NOT ended ORDER BY pos",
            [collection],
        )
    }

    fn entries(&self, tail: &str, params: impl rusqlite::Params) -> Result<Vec<Entry>> {
        let mut statement = self.db.prepare_cached(&format!("SELECT {ENTRY} {tail}"))?;
        let rows = statement.query_map(params, Entry::from_row)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    fn head(&self) -> Result<i64> {
        self.last_id("log")
    }

    /// The highest id a table ever assigned, whether or not that row remains.
    fn last_id(&self, table: &str) -> Result<i64> {
        Ok(self
            .db
            .query_row(
                "SELECT seq FROM sqlite_sequence WHERE name = ?",
                [table],
                |row| row.get(0),
            )
            .optional()?
            .unwrap_or(0))
    }

    fn pruned_pos(&self) -> Result<i64> {
        Ok(self
            .db
            .query_row("SELECT pruned_pos FROM meta", [], |row| row.get(0))?)
    }

    /// Compiles a pattern given in a request.
    fn compile(&self, source: &str) -> Result<Pattern> {
        Ok(Pattern::compile(&[source], &self.config.holds)?)
    }

    /// A stored pattern set, compiled once and kept while sessions use it.
    fn stored(&mut self, sources: &[String]) -> Result<Arc<Pattern>> {
        if let Some(pattern) = self.patterns.get(sources) {
            return Ok(pattern.clone());
        }
        let pattern = Arc::new(Pattern::compile(sources, &self.config.holds)?);
        self.patterns.insert(sources.to_vec(), pattern.clone());
        Ok(pattern)
    }

    fn summary(&self, summary: &str) -> Result<()> {
        let limit = self.config.limits.summary_bytes;
        if summary.trim().is_empty() || summary.contains(['\n', '\r']) {
            return Err(Error::Refused("summary must be one non-empty line".into()));
        }
        within("summary", summary, "limits.summary_bytes", limit)
    }

    /// Checks what an actor attaches to a change. The actor may not learn which
    /// changes exist that it cannot read, so every bad ref gets the same answer.
    fn note(&mut self, me: &Session, refs: Vec<String>, meta: Meta) -> Result<Note> {
        let limit = self.config.limits.refs;
        if refs.len() > limit {
            return Err(Error::Refused(format!(
                "{} refs; limits.refs is {limit}",
                refs.len()
            )));
        }
        for id in &refs {
            let known = match self.with_id(id)? {
                Some(entry) => entry.actor == me.id || self.may_read_entry(&me.scope, &entry)?,
                None => false,
            };
            if !known {
                return Err(Error::Refused(format!(
                    "`{id}` in refs is not the id of a change this session can read"
                )));
            }
        }
        self.check_meta(&meta)?;
        Ok(Note { refs, meta })
    }

    fn check_meta(&self, meta: &Meta) -> Result<()> {
        let bytes: usize = meta
            .iter()
            .map(|(name, value)| name.len() + value.len())
            .sum();
        let limit = self.config.limits.meta_bytes;
        if bytes > limit {
            return Err(Error::Refused(format!(
                "meta is {bytes} bytes; limits.meta_bytes is {limit}"
            )));
        }
        Ok(())
    }

    /// The entry of a change. A current value outlives its log entry.
    fn with_id(&self, id: &str) -> Result<Option<Entry>> {
        let mut entries = self.entries("FROM log WHERE id = ?", [id])?;
        if entries.is_empty() {
            entries = self.entries("FROM current WHERE id = ?", [id])?;
        }
        Ok(entries.pop())
    }

    fn handle(&self, what: &str, handle: &str) -> Result<()> {
        if handle.is_empty() {
            return Err(Error::Refused(format!("{what} must not be empty")));
        }
        within(
            what,
            handle,
            "limits.handle_bytes",
            self.config.limits.handle_bytes,
        )
    }
}

impl Entry {
    /// Whose value the entry sets, for keys that have a current value. Several
    /// sessions can hold the same pattern; every other key has one value.
    fn holder(&self) -> Option<&str> {
        match self.collection.as_str() {
            "hold" => Some(self.data["session"].as_str().unwrap_or_default()),
            "watch" => Some(&self.actor),
            "state" | "session" => Some(""),
            _ => None,
        }
    }

    /// Whether the entry gives its key a value rather than ending it.
    fn sets_value(&self) -> bool {
        match self.data["action"].as_str() {
            Some(action) => !matches!(
                action,
                "release" | "break" | "leave" | "expire" | "cancel" | "end" | "delete"
            ),
            None => true,
        }
    }
}

fn within(what: &str, text: &str, key: &str, limit: usize) -> Result<()> {
    if text.len() > limit {
        return Err(Error::Refused(format!(
            "{what} is {} bytes; {key} is {limit}",
            text.len()
        )));
    }
    Ok(())
}

/// A machine's name as handles use it, such as `astra` for `Astra.local`.
fn short_host(name: &str) -> String {
    let first = name.split('.').next().unwrap_or_default();
    first.to_lowercase()
}

fn iso(ms: u64) -> String {
    chrono::DateTime::from_timestamp_millis(ms as i64)
        .unwrap_or_default()
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// A fresh secret for a credential or token.
fn secret() -> String {
    format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple())
}

/// How secrets are stored: they are random, so a plain hash cannot be reversed.
fn hash(secret: &str) -> String {
    Sha256::digest(secret)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

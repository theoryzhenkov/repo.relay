//! What a node and its hub tell each other, and what each does with it.
//!
//! The node asks, the hub answers, and every exchange can be repeated: entries
//! are recognised by revision, and the cursors move only with the answer.

use std::collections::{BTreeMap, HashSet};

use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{Entry, Error, Result, Scope, Store, Tx, holds::own_handle, watches::Watch, within};
use crate::{pattern::Pattern, rev};

#[derive(Debug, Default, Deserialize, Serialize)]
pub struct Request {
    /// The hub store the cursor belongs to.
    pub hub: String,
    /// Hub position up to which the node has every entry it may read.
    pub after: i64,
    /// The hub's highest revision when it gave out that position.
    pub hub_rev: String,
    /// Entries of the node's sessions, oldest first.
    pub entries: Vec<Entry>,
    /// Whether these are all the node has left to send.
    pub done: bool,
    /// Asks the hub to check that it knows every session in `last_seen`.
    pub check: bool,
    /// Every session joined through the node, and when it last made a request.
    pub last_seen: BTreeMap<String, u64>,
    pub cas: Option<Cas>,
    /// How long the hub may wait for something to answer with.
    pub wait_ms: u64,
    /// The node's own position once these entries are dealt with.
    #[serde(skip)]
    pub upto: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Cas {
    pub entry: Entry,
    pub expected_rev: String,
    /// Whether the session writing it may read the key.
    pub may_read: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum Verdict {
    Applied,
    Refused(String),
    /// The key has a higher revision than the entry. A new stamp, higher than
    /// the `rev` of the reply, settles it.
    Behind,
}

#[derive(Debug, Default, Deserialize, Serialize)]
pub struct Reply {
    pub hub: String,
    /// The cursor means nothing to this store: both sides start from nothing.
    pub restart: bool,
    /// The hub has forgotten a session of the node, which must send all it has.
    pub resend: bool,
    /// How many of the entries the hub has dealt with.
    pub taken: usize,
    /// Why it will never store some of them.
    pub refused: Vec<String>,
    /// Why it does not store the rest yet.
    pub later: Option<String>,
    pub cas: Option<Verdict>,
    /// Sent when the node was away for so long that the hub no longer knows
    /// what ended meanwhile: the revision of every current value it may read.
    pub current: Option<Vec<String>>,
    pub entries: Vec<Entry>,
    /// The hub position the entries reach.
    pub pos: i64,
    pub more: bool,
    /// The highest revision the hub has seen.
    pub rev: String,
    pub last_seen: BTreeMap<String, u64>,
}

impl Reply {
    /// Whether there is nothing here the node waits for.
    fn is_idle(&self) -> bool {
        !self.restart && !self.resend && self.current.is_none() && self.entries.is_empty()
    }
}

/// What taking in a reply came to.
pub struct Absorbed {
    /// What the operator should know.
    pub reports: Vec<String>,
    /// Whether the node must read everything the hub has again.
    pub reread: bool,
}

/// Entries after a position, up to the size of one batch.
struct Page {
    entries: Vec<Entry>,
    pos: i64,
    more: bool,
}

fn is_content(content: &Value) -> bool {
    content.as_str().is_some_and(|text| !text.trim().is_empty())
}

/// Creates a node credential. It names its scope so that the node can keep to
/// it before it ever reaches the hub; the hub goes by its own record.
pub(super) fn credential(scope: &Scope) -> Result<String> {
    let scope: String = serde_json::to_string(scope)?
        .bytes()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    Ok(format!("{}.{scope}", super::secret()))
}

/// The scope a node credential names.
pub fn credential_scope(credential: &str) -> Option<Scope> {
    let (_, hex) = credential.split_once('.')?;
    let bytes: Option<Vec<u8>> = hex
        .as_bytes()
        .chunks(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok())
        .collect();
    serde_json::from_slice(&bytes?).ok()
}

impl Store {
    /// The id of the node credential. Refuses one the hub did not issue or
    /// has revoked.
    pub fn authenticate(&self, credential: Option<&str>) -> Result<String> {
        self.transact(|tx| Ok(tx.node(credential)?.0))
    }

    /// Answers a node, waiting up to `patience` for something to tell it.
    pub async fn answer(
        &self,
        credential: Option<&str>,
        mut request: Request,
        patience: std::time::Duration,
    ) -> Result<Reply> {
        let patience = patience.min(std::time::Duration::from_millis(request.wait_ms));
        let deadline = tokio::time::Instant::now() + patience;
        loop {
            // Listen before looking, so an entry stored in between is not missed.
            let appended = self.appended.notified();
            tokio::pin!(appended);
            appended.as_mut().enable();
            let reply = self.serve(credential, &request)?;
            if !reply.is_idle() || tokio::time::timeout_at(deadline, appended).await.is_err() {
                return Ok(reply);
            }
            request.after = reply.pos;
            request.hub_rev = reply.rev;
        }
    }

    /// The hub's side of one exchange.
    pub fn serve(&self, credential: Option<&str>, request: &Request) -> Result<Reply> {
        self.transact(|tx| {
            let (node, scope) = tx.node(credential)?;
            tx.serve(&node, &scope, request)
        })
    }

    /// What the node has to say to its hub now.
    pub fn outgoing(&self) -> Result<Request> {
        self.transact(|tx| tx.outgoing())
    }

    /// Takes in the hub's answer.
    pub fn absorb(&self, request: &Request, reply: Reply) -> Result<Absorbed> {
        self.transact(|tx| tx.absorb(request, reply))
    }

    /// Gives an entry that is not stored yet a higher revision.
    pub fn restamp(&self, entry: &mut Entry) -> Result<()> {
        entry.rev = self.transact(|tx| tx.stamp())?;
        // Only state is written this way, and its id is its revision.
        entry.id.clone_from(&entry.rev);
        Ok(())
    }

    pub(crate) fn appended(&self) -> tokio::sync::futures::Notified<'_> {
        self.appended.notified()
    }
}

impl Tx<'_> {
    fn serve(&mut self, node: &str, scope: &Scope, request: &Request) -> Result<Reply> {
        let mut reply = Reply {
            hub: self.meta("node")?,
            ..Reply::default()
        };
        if request.hub != reply.hub
            || request.after > self.head()?
            || !self.recalls(&request.hub_rev)?
        {
            reply.restart = true;
            return Ok(reply);
        }
        for entry in &request.entries {
            reply.later = match self.too_early(entry) {
                None => self.foreign(node, entry)?,
                early => early,
            };
            if reply.later.is_some() {
                break;
            }
            if let Err(reason) = self.admit(node, scope, entry)? {
                let names = entry.names().join(", ");
                let refused = format!("{names} by {}: {reason}", entry.actor);
                reply.refused.push(refused);
            }
            reply.taken += 1;
        }
        let sent_all = request.done && reply.later.is_none();
        for (session, at) in &request.last_seen {
            let known = self.hear_from(node, session, *at)?;
            reply.resend |= request.check && sent_all && !known;
        }
        if let Some(cas) = &request.cas {
            reply.cas = Some(match &reply.later {
                Some(reason) => Verdict::Refused(reason.clone()),
                None => self.compare_and_set(node, scope, cas)?,
            });
        }

        let read = self.stored(&scope.read)?;
        let readable = |entry: &Entry| entry.names().iter().any(|name| read.matches(name));
        let forgotten: i64 = self
            .db
            .query_row("SELECT forgotten_pos FROM meta", [], |row| row.get(0))?;
        // A node that starts from nothing has nothing the hub gave it.
        if request.after > 0 && request.after < forgotten {
            let mut current = self.entries("FROM current WHERE NOT ended", [])?;
            current.retain(readable);
            reply.current = Some(current.into_iter().map(|entry| entry.rev).collect());
        }
        let page = self.page(request.after, |entry| Ok(readable(entry)))?;
        reply.entries = page.entries;
        reply.pos = page.pos;
        reply.more = page.more;
        reply.rev = self.meta("rev")?;
        // A node that reads only a session's holds still needs to know when they end.
        let known: HashSet<String> = self
            .entries(
                "FROM current WHERE collection IN ('session', 'hold') AND NOT ended",
                [],
            )?
            .into_iter()
            .filter(readable)
            .filter_map(|entry| match entry.collection.as_str() {
                "session" => Some(entry.key),
                _ => entry.holder().map(str::to_owned),
            })
            .collect();
        reply.last_seen = self.last_seen_of("TRUE")?;
        reply.last_seen.retain(|session, _| known.contains(session));
        Ok(reply)
    }

    /// Stores an entry from a node, or says why it may not write it.
    fn admit(
        &mut self,
        node: &str,
        scope: &Scope,
        entry: &Entry,
    ) -> Result<std::result::Result<(), String>> {
        if self.has(entry)? {
            return Ok(Ok(()));
        }
        let checked = self.attempt(|tx| {
            tx.require_writable(node, scope, entry)?;
            tx.db.execute(
                "INSERT INTO origins (id, node) VALUES (?, ?) ON CONFLICT DO NOTHING",
                [rev::node(&entry.rev), node],
            )?;
            tx.db.execute(
                "INSERT INTO homes (session, node, at) VALUES (?1, ?2, ?3)
                 ON CONFLICT DO UPDATE SET at = ?3",
                params![entry.actor, node, tx.now],
            )?;
            tx.appended = true;
            tx.apply(entry.clone())
        })?;
        Ok(match checked {
            Ok(_) => Ok(()),
            Err(error) => Err(error.to_string()),
        })
    }

    /// Whether the store already has an entry, in the log or as a current value.
    fn has(&self, entry: &Entry) -> Result<bool> {
        Ok(self.db.query_row(
            "SELECT EXISTS (SELECT 1 FROM log WHERE rev = ?1)
             OR EXISTS (SELECT 1 FROM current
                        WHERE collection = ?2 AND key = ?3 AND holder = ?4 AND rev = ?1)",
            params![entry.rev, entry.collection, entry.key, entry.holder()],
            |row| row.get(0),
        )?)
    }

    /// Whether this store has seen a revision, as far as retention lets it know.
    fn recalls(&self, rev: &str) -> Result<bool> {
        let window = self.config.retention.window.as_millis() as u64;
        let found: bool = self.db.query_row(
            "SELECT EXISTS (SELECT 1 FROM log WHERE rev = ?)",
            [rev],
            |row| row.get(0),
        )?;
        Ok(found || rev < rev::floor(self.now.saturating_sub(window)).as_str())
    }

    fn too_early(&self, entry: &Entry) -> Option<String> {
        let skew = self.config.sync.max_clock_skew;
        (rev::time_ms(&entry.rev) > self.now.saturating_add(skew.as_millis() as u64)).then(|| {
            format!(
                "this node's clock is more than sync.max_clock_skew ({}) ahead of the hub's",
                humantime::format_duration(skew)
            )
        })
    }

    /// Why an entry's revision cannot come from this node, if its node id is
    /// another's. Storing it could make the other's entry with that revision
    /// look like a repeat.
    fn foreign(&self, node: &str, entry: &Entry) -> Result<Option<String>> {
        let id = rev::node(&entry.rev);
        let owner_revoked: Option<bool> = self
            .db
            .query_row(
                "SELECT revoked FROM origins JOIN tokens ON tokens.id = origins.node
                 WHERE origins.id = ?1 AND origins.node != ?2
                 UNION ALL SELECT 0 FROM meta WHERE node = ?1",
                [id, node],
                |row| row.get(0),
            )
            .optional()?;
        Ok(owner_revoked.map(|revoked| match revoked {
            false => format!(
                "node id `{id}` belongs to another node credential; start this node with \
                 the credential its state directory was first used with, or with a new \
                 state directory"
            ),
            true => format!(
                "node id `{id}` belongs to a node credential that was revoked; start this \
                 node with a new state directory"
            ),
        }))
    }

    /// Refuses what no session joined through the node could have written. What
    /// a session does to itself needs no scope, as when it does it.
    fn require_writable(&mut self, node: &str, scope: &Scope, entry: &Entry) -> Result<()> {
        let refuse = |reason: &str| Err(Error::Refused(reason.into()));
        if !rev::is_valid(&entry.rev) {
            return refuse("malformed revision");
        }
        if entry.id != entry.rev {
            return refuse("malformed id");
        }
        if self.home(&entry.actor)?.is_some_and(|home| home != node) {
            return refuse("its session joined through another node");
        }
        self.summary(&entry.summary)?;
        self.check_meta(&entry.meta)?;
        let action = entry.data["action"].as_str().unwrap_or_default();
        let its_own = entry.holder() == Some(&entry.actor);
        match (entry.collection.as_str(), action) {
            ("session", "join" | "leave" | "expire") if entry.key == entry.actor => Ok(()),
            ("watch", "create") => {
                let watch = Watch::from_entry(entry.clone())
                    .map_err(|_| Error::Refused("malformed watch".into()))?;
                self.check_watch(&watch.selector)?;
                for read in &watch.read {
                    self.stored(read)?;
                }
                Ok(())
            }
            ("watch", "cancel" | "end") => Ok(()),
            ("hold", "release") if its_own => Ok(()),
            ("hold", "take") if its_own && entry.key == own_handle(&entry.actor) => Ok(()),
            ("hold", "take" | "break") if its_own == (action == "take") => {
                let holder = entry.holder().unwrap_or_default();
                if action == "break" && entry.key == own_handle(holder) {
                    return refuse("a session's own handle cannot be broken");
                }
                let limit = self.config.holds.context_max_bytes;
                let context = entry.data["context"].as_str().unwrap_or_default();
                within("context", context, "holds.context_max_bytes", limit)?;
                let pattern: Pattern = self.compile(&entry.key)?;
                self.require_holdable(&entry.key, &pattern, &scope.write, "the node's credential")
            }
            ("state", "" | "delete") => self.require_node_write(scope, "key", "state", &entry.key),
            ("inbox", "") if is_content(&entry.data["content"]) => {
                let targets = entry.keys();
                let listed = entry.data["targets"].as_array().map_or(0, Vec::len);
                if targets.is_empty() || targets.len() != listed || !entry.key.is_empty() {
                    return refuse("malformed targets");
                }
                for target in targets {
                    self.require_node_write(scope, "target", "inbox", target)?;
                }
                Ok(())
            }
            _ => refuse("not an entry its session could have written"),
        }
    }

    fn require_node_write(
        &mut self,
        scope: &Scope,
        what: &str,
        collection: &str,
        key: &str,
    ) -> Result<()> {
        self.handle(what, key)?;
        let name = format!("{collection}/{key}");
        if self.stored(&scope.write)?.matches(&name) {
            return Ok(());
        }
        Err(Error::Refused(format!(
            "the node's credential cannot write `{name}`"
        )))
    }

    fn home(&self, session: &str) -> Result<Option<String>> {
        Ok(self
            .db
            .query_row(
                "SELECT node FROM homes WHERE session = ?",
                [session],
                |row| row.get(0),
            )
            .optional()?)
    }

    /// Notes when a session was last seen. False if the hub should know the
    /// session and does not.
    fn hear_from(&self, node: &str, session: &str, at: u64) -> Result<bool> {
        if self.home(session)?.is_some_and(|home| home != node) {
            return Ok(true);
        }
        self.db.execute(
            "UPDATE homes SET at = ? WHERE session = ?",
            params![self.now, session],
        )?;
        let updated = self.db.execute(
            "UPDATE sessions SET last_seen = max(last_seen, ?) WHERE id = ?",
            params![at.min(self.now), session],
        )?;
        Ok(updated > 0)
    }

    fn compare_and_set(&mut self, node: &str, scope: &Scope, cas: &Cas) -> Result<Verdict> {
        let Cas {
            entry,
            expected_rev,
            may_read,
        } = cas;
        if let Some(reason) = self.foreign(node, entry)? {
            return Ok(Verdict::Refused(reason));
        }
        // An exchange repeated after its answer was lost.
        if self.has(entry)? {
            return Ok(Verdict::Applied);
        }
        if let Some(reason) = self.too_early(entry) {
            return Ok(Verdict::Refused(reason));
        }
        if entry.collection != "state" {
            return Ok(Verdict::Refused("only state has expected revisions".into()));
        }
        // Scope first: the other answers tell what the key's revision is.
        let checked = self
            .require_writable(node, scope, entry)
            .and_then(|()| self.may_read(scope, "state", &entry.key))
            .and_then(|node_reads| {
                self.require_rev(&entry.key, expected_rev, *may_read && node_reads)
            });
        match checked {
            Err(Error::Refused(reason)) => return Ok(Verdict::Refused(reason)),
            other => other?,
        }
        let newer: bool = self.db.query_row(
            "SELECT EXISTS (SELECT 1 FROM current
                            WHERE collection = 'state' AND key = ? AND rev > ?)",
            [&entry.key, &entry.rev],
            |row| row.get(0),
        )?;
        if newer {
            return Ok(Verdict::Behind);
        }
        Ok(match self.admit(node, scope, entry)? {
            Ok(()) => Verdict::Applied,
            Err(reason) => Verdict::Refused(reason),
        })
    }

    fn outgoing(&mut self) -> Result<Request> {
        let node = self.meta("node")?;
        let (hub, after, hub_rev, sent) = self.db.query_row(
            "SELECT hub, hub_pos, hub_rev, sent_pos FROM meta",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )?;
        let page = self.page(sent, |entry| Ok(rev::node(&entry.rev) == node))?;
        Ok(Request {
            hub,
            after,
            hub_rev,
            entries: page.entries,
            done: !page.more,
            last_seen: self.last_seen_of("scope IS NOT NULL")?,
            upto: page.pos,
            ..Request::default()
        })
    }

    fn absorb(&mut self, request: &Request, reply: Reply) -> Result<Absorbed> {
        let mut reports = Vec::new();
        if reply.restart {
            self.db.execute(
                "UPDATE meta SET hub = ?, hub_pos = 0, hub_rev = '', sent_pos = 0, kept_pos = ?",
                params![reply.hub, self.head()?],
            )?;
            return Ok(Absorbed {
                reports,
                reread: true,
            });
        }
        if let Some(current) = reply.current {
            self.drop_missing(current)?;
        }
        let sent = if reply.taken == request.entries.len() {
            Some(request.upto)
        } else {
            let last = reply.taken.checked_sub(1);
            last.and_then(|last| request.entries.get(last))
                .map(|entry| entry.pos)
        };
        if let Some(sent) = sent {
            self.db.execute("UPDATE meta SET sent_pos = ?", [sent])?;
        }
        if reply.resend {
            self.db.execute("UPDATE meta SET sent_pos = 0", [])?;
        }
        for reason in reply.refused {
            reports.push(format!("the hub refused {reason}"));
        }

        let mut entries = reply.entries;
        if let (Some(cas), Some(Verdict::Applied)) = (&request.cas, &reply.cas) {
            entries.push(cas.entry.clone());
        }
        for entry in entries {
            if !self.has(&entry)? {
                self.apply(entry)?;
            }
        }
        for (session, at) in &reply.last_seen {
            self.db.execute(
                "UPDATE sessions SET last_seen = max(last_seen, ?)
                 WHERE id = ? AND scope IS NULL",
                params![at, session],
            )?;
        }
        self.db.execute(
            "UPDATE meta SET hub_pos = ?1, hub_rev = ?2, rev = max(rev, ?2), hub_at = ?3,
             kept_pos = iif(?4, kept_pos, 0)",
            params![reply.pos, reply.rev, self.now, reply.more],
        )?;

        let dropped: i64 = self
            .db
            .query_row("SELECT dropped FROM meta", [], |row| row.get(0))?;
        if dropped > 0 {
            reports.push(format!(
                "dropped {dropped} unsent entries older than retention.window"
            ));
            // They may have hidden what the hub has, so read all of that again.
            self.db
                .execute("UPDATE meta SET dropped = 0, hub_pos = 0", [])?;
        }
        Ok(Absorbed {
            reports,
            reread: dropped > 0,
        })
    }

    /// Drops values the hub had but no longer has. Those it never got stay, and
    /// so does what sessions living here hold and watch: the hub forgets a
    /// session it does not hear from, and the session's own node knows better.
    fn drop_missing(&mut self, revs: Vec<String>) -> Result<()> {
        let at_hub: HashSet<String> = revs.into_iter().collect();
        let local: HashSet<String> = self.local_sessions()?.into_iter().collect();
        let node = self.meta("node")?;
        let (sent, kept): (i64, i64) =
            self.db
                .query_row("SELECT sent_pos, kept_pos FROM meta", [], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })?;
        let scope = self.node_scope.cloned().unwrap_or_else(Scope::mesh);
        for entry in self.entries("FROM current WHERE NOT ended", [])? {
            let session = match entry.collection.as_str() {
                "session" => Some(entry.key.as_str()),
                _ => entry.holder(),
            };
            let unsent = rev::node(&entry.rev) == node && entry.pos > sent;
            if at_hub.contains(&entry.rev)
                || unsent
                || entry.pos <= kept
                || session.is_some_and(|session| local.contains(session))
                || !self.may_read(&scope, &entry.collection, &entry.key)?
            {
                continue;
            }
            self.db
                .execute("DELETE FROM current WHERE pos = ?", [entry.pos])?;
            self.db
                .execute("DELETE FROM log WHERE pos = ?", [entry.pos])?;
            if entry.collection == "session" {
                self.db
                    .execute("DELETE FROM sessions WHERE id = ?", [&entry.key])?;
            }
        }
        self.patterns.clear();
        Ok(())
    }

    /// Entries after a position: the log, and the current values it no longer has.
    fn page(&self, after: i64, wanted: impl Fn(&Entry) -> Result<bool>) -> Result<Page> {
        let mut statement = self.db.prepare_cached(&format!(
            "SELECT {columns} FROM log WHERE pos > ?1
             UNION ALL
             SELECT {columns} FROM current WHERE pos > ?1
             AND NOT EXISTS (SELECT 1 FROM log WHERE log.pos = current.pos)
             ORDER BY pos",
            columns = super::ENTRY
        ))?;
        let mut rows = statement.query([after])?;
        let mut page = Page {
            entries: Vec::new(),
            pos: after,
            more: false,
        };
        let mut bytes = 0;
        while let Some(row) = rows.next()? {
            let entry = Entry::from_row(row)?;
            if wanted(&entry)? {
                bytes += serde_json::to_string(&entry)?.len();
                if bytes > self.config.sync.batch_bytes && !page.entries.is_empty() {
                    page.more = true;
                    return Ok(page);
                }
                page.pos = entry.pos;
                page.entries.push(entry);
            }
        }
        page.pos = self.head()?;
        Ok(page)
    }

    fn last_seen_of(&self, which: &str) -> Result<BTreeMap<String, u64>> {
        let mut statement = self
            .db
            .prepare_cached(&format!("SELECT id, last_seen FROM sessions WHERE {which}"))?;
        let rows = statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    fn meta(&self, column: &str) -> Result<String> {
        Ok(self
            .db
            .query_row(&format!("SELECT {column} FROM meta"), [], |row| row.get(0))?)
    }
}

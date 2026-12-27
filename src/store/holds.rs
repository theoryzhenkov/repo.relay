//! Holds: patterns a session says it is working on, and who overlaps them.

use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};

use super::{Entry, Error, Meta, Note, Result, Session, Tx, within};
use crate::pattern::{Found, Pattern};

#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HoldSet {
    /// Holds to take. Overlaps never block a take; the reply lists other sessions' overlapping holds.
    #[serde(default)]
    pub take: Vec<Take>,
    /// Patterns to release: ends every hold of this session that overlaps one of them.
    #[serde(default)]
    pub release: Vec<String>,
    /// Holds of other sessions to end.
    #[serde(default, rename = "break")]
    pub break_: Vec<Break>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Take {
    /// Regular expression that must match a whole handle.
    pub pattern: String,
    /// Why the session holds it, what it intends, and when it expects to release.
    pub context: String,
    /// Ids of the messages or changes this responds to.
    #[serde(default)]
    pub refs: Vec<String>,
    /// Names and values to attach, such as the commit it is about. relay does not interpret them.
    #[serde(default)]
    pub meta: Meta,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Break {
    /// Session whose hold ends.
    pub session: String,
    /// The hold's exact pattern.
    pub pattern: String,
}

pub(super) fn hold_json(hold: &Entry) -> Value {
    json!({
        "session": hold.data["session"], "pattern": hold.key,
        "context": hold.data["context"], "id": hold.id, "actor": hold.actor,
        "time": hold.time(), "refs": hold.refs, "meta": hold.meta,
    })
}

/// The handle every session holds for as long as it exists.
pub(super) fn own_handle(session: &str) -> String {
    format!("session:{session}")
}

impl Tx<'_> {
    pub fn hold_set(&mut self, me: &Session, args: &HoldSet) -> Result<Value> {
        let mut released = Vec::new();
        for source in &args.release {
            let pattern = self.compile(source)?;
            for hold in self.holds_of(&me.id)? {
                // A session's own handle is held for as long as it exists.
                if hold.key != own_handle(&me.id) && self.overlap(&pattern, &hold.key)?.possible() {
                    self.end_hold(&me.id, &me.id, &hold.key, "release")?;
                    released.push(hold.key);
                }
            }
        }
        let mut broken = Vec::new();
        for target in &args.break_ {
            broken.push(self.break_hold(me, target)?);
        }
        for take in &args.take {
            self.take(me, take)?;
        }
        Ok(json!({"released": released, "broken": broken}))
    }

    /// What the reply says about each hold taken.
    pub fn taken(&mut self, me: &Session, take: &[Take], complete: bool) -> Result<Value> {
        let mut taken = Vec::new();
        for Take { pattern, .. } in take {
            let compiled = self.compile(pattern)?;
            let collisions = self.collisions(me, &compiled)?;
            let own = self.holds_of(&me.id)?;
            let id = own
                .iter()
                .find(|hold| hold.key == *pattern)
                .map(|hold| &hold.id);
            taken.push(json!({
                "pattern": pattern, "id": id, "collisions": collisions, "complete": complete,
            }));
        }
        Ok(json!(taken))
    }

    fn take(&mut self, me: &Session, take: &Take) -> Result<()> {
        let limit = self.config.holds.context_max_bytes;
        if take.context.trim().is_empty() {
            return Err(Error::Refused("a hold needs a context".into()));
        }
        within("context", &take.context, "holds.context_max_bytes", limit)?;
        let pattern = self.compile(&take.pattern)?;
        self.require_hold_scope(me, &take.pattern, &pattern)?;
        let data = json!({"action": "take", "session": me.id, "context": take.context});
        let note = self.note(me, take.refs.clone(), take.meta.clone())?;
        self.write(&me.id, "hold", &take.pattern, "take", note, data)?;
        Ok(())
    }

    fn break_hold(&mut self, me: &Session, target: &Break) -> Result<Value> {
        if target.session == me.id {
            return Err(Error::Refused(
                "that hold is this session's own; release it instead".into(),
            ));
        }
        if target.pattern == own_handle(&target.session) {
            return Err(Error::Refused(
                "a session's own handle cannot be broken".into(),
            ));
        }
        let pattern = self.compile(&target.pattern)?;
        self.require_hold_scope(me, &target.pattern, &pattern)?;
        let hold = self
            .holds_of(&target.session)?
            .into_iter()
            .find(|hold| hold.key == target.pattern)
            .ok_or_else(|| {
                Error::Refused(format!(
                    "that session holds no pattern `{}`",
                    target.pattern
                ))
            })?;
        self.end_hold(&me.id, &target.session, &target.pattern, "break")?;
        Ok(hold_json(&hold))
    }

    pub(super) fn end_hold(
        &mut self,
        actor: &str,
        holder: &str,
        pattern: &str,
        action: &str,
    ) -> Result<()> {
        let data = json!({"action": action, "session": holder});
        self.write(actor, "hold", pattern, action, Note::default(), data)?;
        Ok(())
    }

    pub(super) fn holds_of(&self, session: &str) -> Result<Vec<Entry>> {
        self.entries(
            "FROM current WHERE collection = 'hold' AND holder = ? AND NOT ended ORDER BY pos",
            [session],
        )
    }

    /// Sessions with holds, including those of which only the holds are readable.
    fn all_holders(&self) -> Result<Vec<String>> {
        let mut statement = self.db.prepare_cached(
            "SELECT holder FROM current WHERE collection = 'hold' AND NOT ended
             GROUP BY holder ORDER BY min(pos)",
        )?;
        let ids = statement.query_map([], |row| row.get(0))?;
        Ok(ids.collect::<rusqlite::Result<_>>()?)
    }

    fn require_hold_scope(&mut self, me: &Session, source: &str, pattern: &Pattern) -> Result<()> {
        for (scope, who) in self.write_scopes(&me.scope) {
            self.require_holdable(source, pattern, &scope, who)?;
        }
        Ok(())
    }

    /// Refuses a pattern covering a handle that `who` may not hold.
    pub(super) fn require_holdable(
        &mut self,
        source: &str,
        pattern: &Pattern,
        write: &[String],
        who: &str,
    ) -> Result<()> {
        let scope = self.stored(write)?;
        self.require_inside(
            source,
            "covers",
            &format!("{who} cannot hold"),
            pattern.escapes("hold/", &scope, &self.config.holds),
        )
    }

    /// Refuses unless `found` shows that nothing escapes the token.
    pub(super) fn require_inside(
        &self,
        source: &str,
        covers: &str,
        token_cannot: &str,
        found: Found,
    ) -> Result<()> {
        Err(Error::Refused(match found {
            Found::Nothing => return Ok(()),
            Found::Undecided => format!(
                "pattern `{source}` is too complex to compare with the token's; use a simpler one"
            ),
            Found::Example(example) if example.len() <= self.config.limits.handle_bytes => {
                format!("pattern `{source}` {covers} `{example}`, which {token_cannot}")
            }
            Found::Example(_) => format!("pattern `{source}` {covers} keys that {token_cannot}"),
        }))
    }

    /// Compares a pattern with a stored one.
    pub(super) fn overlap(&mut self, pattern: &Pattern, stored: &str) -> Result<Found> {
        let stored = self.stored(&[stored.to_owned()])?;
        Ok(pattern.overlap(&stored, &self.config.holds))
    }

    /// Other sessions with holds that overlap `pattern`.
    fn collisions(&mut self, me: &Session, pattern: &Pattern) -> Result<Vec<Value>> {
        let mut collisions = Vec::new();
        for session in self.all_holders()? {
            if session == me.id {
                continue;
            }
            let mut handles = Vec::new();
            let mut overlaps = Vec::new();
            for hold in self.holds_of(&session)? {
                let found = self.overlap(pattern, &hold.key)?;
                if found.possible() {
                    let mut overlap = json!({
                        "pattern": hold.key, "context": hold.data["context"],
                        "id": hold.id, "actor": hold.actor, "time": hold.time(),
                        "refs": hold.refs, "meta": hold.meta, "decided": found != Found::Undecided,
                    });
                    if let Found::Example(example) = found
                        && example.len() <= self.config.limits.handle_bytes
                    {
                        overlap["example"] = json!(example);
                    }
                    overlaps.push(overlap);
                }
                handles.push(hold.key);
            }
            if !overlaps.is_empty() {
                collisions.push(json!({
                    "session": session, "handles": handles,
                    "summary": self.session_data(&session)?["summary"],
                    "last_seen": self.last_seen(&session)?, "holds": overlaps,
                }));
            }
        }
        Ok(collisions)
    }

    pub fn hold_observe(
        &mut self,
        me: &Session,
        pattern: Option<&str>,
        session: Option<&str>,
    ) -> Result<Value> {
        let pattern = pattern.map(|source| self.compile(source)).transpose()?;
        let mut holds = Vec::new();
        for hold in self.current("hold")? {
            let wanted = session.is_none_or(|session| hold.data["session"] == session)
                && match &pattern {
                    Some(pattern) => self.overlap(pattern, &hold.key)?.possible(),
                    None => true,
                };
            if wanted && self.may_read(&me.scope, "hold", &hold.key)? {
                holds.push(hold_json(&hold));
            }
        }
        Ok(json!({"holds": holds}))
    }

    /// Sessions holding a pattern that matches `handle`.
    pub(super) fn holders(&mut self, handle: &str) -> Result<Vec<String>> {
        let mut holders = Vec::new();
        for session in self.all_holders()? {
            if self.holds_handle(&session, handle)? {
                holders.push(session);
            }
        }
        Ok(holders)
    }

    pub(super) fn holds_handle(&mut self, session: &str, handle: &str) -> Result<bool> {
        for hold in self.holds_of(session)? {
            if self.stored(&[hold.key])?.matches(handle) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

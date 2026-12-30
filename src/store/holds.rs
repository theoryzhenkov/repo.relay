//! Holds: patterns a session says it is working on, and who overlaps them.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{Collection, Entry, Error, Meta, Note, Result, Session, Tx, Where, within};
use crate::pattern::{Found, Pattern};

#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HoldSet {
    /// Holds to take. Overlaps never block a take; the reply lists other sessions' overlapping holds.
    #[serde(default)]
    pub take: Vec<Take>,
    /// Holds of this session to end, each by the exact pattern it was taken with. If this session does not hold one of them, the call changes nothing.
    #[serde(default)]
    pub release: Vec<String>,
    /// Holds of other sessions to end.
    #[serde(default, rename = "break")]
    pub break_: Vec<Break>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Take {
    /// Regular expression that must match a whole handle. Escape regex metacharacters such as `.` to match them literally.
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
    pub holder: String,
    /// The hold's exact stored pattern, as returned by `hold_observe` or `neighbours`.
    pub pattern: String,
}

/// A hold returned by `hold_observe` or inside a broken hold record.
#[derive(Debug, JsonSchema, Serialize)]
pub struct HoldRecord {
    /// Public id of the session holding this pattern.
    pub holder: String,
    /// Regular expression pattern of the hold.
    pub pattern: String,
    /// Context written by the holder.
    pub context: String,
    /// Change log id of the take entry.
    pub id: String,
    /// Public id of the session that wrote the entry.
    pub actor: String,
    /// RFC 3339 time of the take entry.
    pub time: String,
    /// Change ids this entry refers to.
    pub refs: Vec<String>,
    /// Key-value metadata attached to the hold.
    pub meta: Meta,
}

/// A hold that was released.
#[derive(Debug, JsonSchema, Serialize)]
pub struct ReleasedHold {
    /// Change log id of the release entry.
    pub id: String,
    /// Hold pattern that was released.
    pub pattern: String,
}

/// Another session's hold that was broken.
#[derive(Debug, JsonSchema, Serialize)]
pub struct BrokenHold {
    /// Change log id of the break entry.
    pub id: String,
    /// The hold that was ended.
    pub hold: HoldRecord,
}

/// One hold of a neighbour that overlaps a taken pattern.
#[derive(Debug, JsonSchema, Serialize)]
pub struct OverlapHold {
    /// Regular expression pattern of the overlapping hold.
    pub pattern: String,
    /// Context written by the holder.
    pub context: String,
    /// Change log id of the take entry.
    pub id: String,
    /// Public id of the session that wrote the entry.
    pub actor: String,
    /// RFC 3339 time of the take entry.
    pub time: String,
    /// Change ids this entry refers to.
    pub refs: Vec<String>,
    /// Key-value metadata attached to the hold.
    pub meta: Meta,
    /// False when overlap comparison reached its work limit.
    pub decided: bool,
    /// Example handle matched by both patterns, omitted when undecided or longer than the handle limit.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub example: Option<String>,
}

/// Another session holding a pattern overlapping a taken hold.
#[derive(Debug, JsonSchema, Serialize)]
pub struct Neighbour {
    /// Public id of the overlapping session.
    pub session: String,
    /// All hold patterns currently held by that session.
    pub handles: Vec<String>,
    /// One-line summary of that session, or null.
    pub summary: Option<String>,
    /// RFC 3339 time that session was last seen, or null.
    pub last_seen: Option<String>,
    /// Holds of that session overlapping the new hold.
    pub holds: Vec<OverlapHold>,
}

/// Result for one taken hold in `hold_set`.
#[derive(Debug, JsonSchema, Serialize)]
pub struct TakenHold {
    /// Hold pattern that was taken.
    pub pattern: String,
    /// Change log id of the take entry.
    pub id: Option<String>,
    /// Other sessions whose holds overlap this pattern.
    pub neighbours: Vec<Neighbour>,
    /// Whether `neighbours` reflects a node caught up with its hub.
    pub complete: bool,
    /// Why `neighbours` may be incomplete when `complete` is false.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incomplete: Option<String>,
}

/// Result of `hold_set`.
#[derive(Debug, JsonSchema, Serialize)]
pub struct HoldSetResult {
    /// Holds taken, with their overlapping neighbours.
    pub taken: Vec<TakenHold>,
    /// Holds of this session that were released.
    pub released: Vec<ReleasedHold>,
    /// Holds of other sessions that were broken.
    pub broken: Vec<BrokenHold>,
}

/// Result of `hold_observe`.
#[derive(Debug, JsonSchema, Serialize)]
pub struct HoldObserveResult {
    pub holds: Vec<HoldRecord>,
}

pub(super) fn hold_record(hold: &Entry) -> HoldRecord {
    HoldRecord {
        holder: hold.data["session"].as_str().unwrap_or_default().to_owned(),
        pattern: hold.key.clone(),
        context: hold.data["context"].as_str().unwrap_or_default().to_owned(),
        id: hold.id.clone(),
        actor: hold.actor.clone(),
        time: hold.time(),
        refs: hold.refs.clone(),
        meta: hold.meta.clone(),
    }
}

/// How a reply names a hold that a release ended.
pub(super) fn released_hold(release: Entry) -> ReleasedHold {
    ReleasedHold {
        id: release.id,
        pattern: release.key,
    }
}

/// The handle every session holds for as long as it exists.
pub(super) fn own_handle(session: &str) -> String {
    format!("session:{session}")
}

impl Tx<'_> {
    pub fn hold_set(
        &mut self,
        me: &Session,
        args: &HoldSet,
    ) -> Result<(Vec<ReleasedHold>, Vec<BrokenHold>)> {
        let mut released: Vec<ReleasedHold> = Vec::new();
        let held = self.holds_of(&me.id)?;
        for pattern in &args.release {
            if *pattern == own_handle(&me.id) {
                return Err(Error::Refused(
                    "a session's own handle cannot be released".into(),
                ));
            }
            if !held.iter().any(|hold| hold.key == *pattern) {
                return Err(Error::Refused(format!(
                    "this session holds no pattern `{pattern}`, so nothing was changed; give the exact pattern of a hold"
                )));
            }
            if released.iter().any(|hold| hold.pattern == *pattern) {
                continue;
            }
            let release = self.end_hold(&me.id, &me.id, pattern, "release")?;
            released.push(released_hold(release));
        }
        let mut broken = Vec::new();
        for target in &args.break_ {
            broken.push(self.break_hold(me, target)?);
        }
        for take in &args.take {
            self.take(me, take)?;
        }
        Ok((released, broken))
    }

    /// What the reply says about each hold taken.
    pub fn taken(
        &mut self,
        me: &Session,
        take: &[Take],
        incomplete: Option<String>,
    ) -> Result<Vec<TakenHold>> {
        let mut taken = Vec::new();
        for Take { pattern, .. } in take {
            let compiled = self.compile(pattern)?;
            let neighbours = self.neighbours(me, &compiled)?;
            let own = self.holds_of(&me.id)?;
            let id = own
                .iter()
                .find(|hold| hold.key == *pattern)
                .map(|hold| hold.id.clone());
            taken.push(TakenHold {
                pattern: pattern.clone(),
                id,
                neighbours,
                complete: incomplete.is_none(),
                incomplete: incomplete.clone(),
            });
        }
        Ok(taken)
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

    fn break_hold(&mut self, me: &Session, target: &Break) -> Result<BrokenHold> {
        if target.holder == me.id {
            return Err(Error::Refused(
                "that hold is this session's own; release it instead".into(),
            ));
        }
        if target.pattern == own_handle(&target.holder) {
            return Err(Error::Refused(
                "a session's own handle cannot be broken".into(),
            ));
        }
        let pattern = self.compile(&target.pattern)?;
        self.require_hold_scope(me, &target.pattern, &pattern)?;
        let hold = self
            .holds_of(&target.holder)?
            .into_iter()
            .find(|hold| hold.key == target.pattern)
            .ok_or_else(|| {
                Error::Refused(format!(
                    "that session holds no pattern `{}`",
                    target.pattern
                ))
            })?;
        let broken = self.end_hold(&me.id, &target.holder, &target.pattern, "break")?;
        Ok(BrokenHold {
            id: broken.id,
            hold: hold_record(&hold),
        })
    }

    pub(super) fn end_hold(
        &mut self,
        actor: &str,
        holder: &str,
        pattern: &str,
        action: &str,
    ) -> Result<Entry> {
        let data = json!({"action": action, "session": holder});
        self.write(actor, "hold", pattern, action, Note::default(), data)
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
    fn neighbours(&mut self, me: &Session, pattern: &Pattern) -> Result<Vec<Neighbour>> {
        let mut neighbours = Vec::new();
        for session in self.all_holders()? {
            if session == me.id {
                continue;
            }
            let mut handles = Vec::new();
            let mut overlaps = Vec::new();
            for hold in self.holds_of(&session)? {
                let found = self.overlap(pattern, &hold.key)?;
                if found.possible() {
                    let decided = found != Found::Undecided;
                    let example = match found {
                        Found::Example(example)
                            if example.len() <= self.config.limits.handle_bytes =>
                        {
                            Some(example)
                        }
                        _ => None,
                    };
                    let time = hold.time();
                    overlaps.push(OverlapHold {
                        pattern: hold.key.clone(),
                        context: hold.data["context"].as_str().unwrap_or_default().to_owned(),
                        id: hold.id,
                        actor: hold.actor,
                        time,
                        refs: hold.refs,
                        meta: hold.meta,
                        decided,
                        example,
                    });
                }
                handles.push(hold.key);
            }
            if !overlaps.is_empty() {
                neighbours.push(Neighbour {
                    handles,
                    summary: self.session_data(&session)?["summary"]
                        .as_str()
                        .map(str::to_owned),
                    last_seen: self.last_seen(&session)?,
                    session,
                    holds: overlaps,
                });
            }
        }
        Ok(neighbours)
    }

    pub fn hold_observe(&mut self, me: &Session, conditions: &Where) -> Result<Value> {
        let holds = self
            .select(me, Collection::Hold, conditions)?
            .iter()
            .map(hold_record)
            .collect();
        Ok(serde_json::to_value(HoldObserveResult { holds })?)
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

    fn holds_handle(&mut self, session: &str, handle: &str) -> Result<bool> {
        self.holds_any(session, &[handle])
    }

    /// Whether the session holds a pattern that matches one of the handles.
    pub(super) fn holds_any(&mut self, session: &str, handles: &[&str]) -> Result<bool> {
        for hold in self.holds_of(session)? {
            let pattern = self.stored(&[hold.key])?;
            if handles.iter().any(|handle| pattern.matches(handle)) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

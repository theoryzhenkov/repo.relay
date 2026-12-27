//! Tokens and node credentials: minting, listing and revoking them.

use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{Error, Result, Scope, Store, Tx, hash, iso, secret, sync::credential};

/// A new token or node credential. Only here is its secret ever shown.
pub struct Minted {
    pub id: String,
    pub secret: String,
}

/// The ids of a token and all it minted, directly or indirectly.
const MINTED: &str = "WITH RECURSIVE minted (id) AS (
    VALUES (?1) UNION
    SELECT tokens.id FROM tokens JOIN minted ON tokens.parent = minted.id)";

impl Store {
    pub fn mint(&self, token: Option<&str>, scope: Scope) -> Result<Minted> {
        self.mint_as(token, "token", scope)
    }

    pub fn mint_node(&self, token: Option<&str>, scope: Scope) -> Result<Minted> {
        self.mint_as(token, "node", scope)
    }

    fn mint_as(&self, token: Option<&str>, kind: &str, scope: Scope) -> Result<Minted> {
        self.transact(|tx| {
            let (own, own_scope) = tx.token(token)?;
            tx.require_narrower(&own_scope, &scope)?;
            tx.insert_token(kind, &scope, Some(&own))
        })
    }

    /// Creates the state directory's token, which can read and write everything.
    pub fn mint_mesh(&self) -> Result<String> {
        self.transact(|tx| Ok(tx.insert_token("mesh", &Scope::mesh(), None)?.secret))
    }

    /// Makes the state directory's token this store's own, if it has none yet.
    pub fn adopt_mesh(&self, secret: &str) -> anyhow::Result<()> {
        anyhow::ensure!(
            !secret.is_empty(),
            "the `token` file in the state directory is empty; delete it to get a new token"
        );
        Ok(self.transact(|tx| {
            if tx.mesh_token()?.is_none() {
                tx.store_token("mesh", &Scope::mesh(), None, secret)?;
            }
            Ok(())
        })?)
    }

    /// The id of a node credential the hub issued, and whether it was revoked.
    pub fn node_credential(&self, credential: Option<&str>) -> Result<Option<(String, bool)>> {
        self.transact(|tx| {
            Ok(tx
                .db
                .query_row(
                    "SELECT id, revoked FROM tokens WHERE hash = ? AND kind = 'node'",
                    [hash(credential.unwrap_or_default())],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?)
        })
    }

    /// The tokens and node credentials within a token's reach.
    pub fn tokens(&self, token: Option<&str>) -> Result<Value> {
        self.transact(|tx| {
            let (own, _) = tx.token(token)?;
            let mut statement = tx.db.prepare_cached(&format!(
                "{MINTED} SELECT id, kind, scope, minted_at FROM tokens
                 WHERE NOT revoked AND (?2 OR id != ?1 AND id IN (SELECT id FROM minted))
                 ORDER BY rowid"
            ))?;
            let covers_all = tx.mesh_token()? == Some(own.clone());
            let tokens = statement
                .query_map(params![own, covers_all], |row| {
                    let (scope, minted_at): (Value, u64) = (row.get(2)?, row.get(3)?);
                    Ok(json!({
                        "id": row.get::<_, String>(0)?, "kind": row.get::<_, String>(1)?,
                        "scope": scope, "minted_at": iso(minted_at),
                    }))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(json!({"tokens": tokens}))
        })
    }

    /// Ends a token or node credential, all it minted, and their sessions.
    pub fn revoke(&self, token: Option<&str>, id: &str) -> Result<Value> {
        self.transact(|tx| {
            let (own, _) = tx.token(token)?;
            tx.revoke(&own, id)
        })
    }
}

impl Tx<'_> {
    /// The id and scope of a token.
    pub(super) fn token(&self, token: Option<&str>) -> Result<(String, Scope)> {
        let token = token.ok_or_else(|| Error::Refused("a token is required".into()))?;
        self.secret_of("kind != 'node'", token)?
            .ok_or_else(|| Error::Refused("unknown token".into()))
    }

    /// The id and scope of a node credential.
    pub(super) fn node(&self, credential: Option<&str>) -> Result<(String, Scope)> {
        self.secret_of("kind = 'node'", credential.unwrap_or_default())?
            .ok_or_else(|| {
                Error::Refused(
                    "unknown node credential; a hub that started with a new store, as after \
                     an update from v0.3, knows no earlier credential, so mint a new one there"
                        .into(),
                )
            })
    }

    fn secret_of(&self, which: &str, secret: &str) -> Result<Option<(String, Scope)>> {
        let found: Option<(String, String, String, bool)> = self
            .db
            .query_row(
                &format!("SELECT id, scope, kind, revoked FROM tokens WHERE hash = ? AND {which}"),
                [hash(secret)],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()?;
        match found {
            Some((_, _, kind, true)) => Err(Error::Refused(
                match kind.as_str() {
                    "node" => {
                        "this node's credential was revoked; to rejoin the mesh, start the node \
                         with a new credential and a new state directory"
                    }
                    _ => "this token was revoked",
                }
                .into(),
            )),
            Some((id, scope, _, false)) => Ok(Some((id, serde_json::from_str(&scope)?))),
            None => Ok(None),
        }
    }

    fn insert_token(&mut self, kind: &str, scope: &Scope, parent: Option<&str>) -> Result<Minted> {
        let secret = match kind {
            "node" => credential(scope)?,
            _ => secret(),
        };
        let id = self.store_token(kind, scope, parent, &secret)?;
        Ok(Minted { id, secret })
    }

    fn store_token(
        &mut self,
        kind: &str,
        scope: &Scope,
        parent: Option<&str>,
        secret: &str,
    ) -> Result<String> {
        let id = Uuid::new_v4().simple().to_string()[..12].to_owned();
        self.db.execute(
            "INSERT INTO tokens (id, hash, kind, scope, parent, minted_at) VALUES (?, ?, ?, ?, ?, ?)",
            params![
                id,
                hash(secret),
                kind,
                serde_json::to_string(scope)?,
                parent,
                self.now
            ],
        )?;
        Ok(id)
    }

    /// The id of the token in the state directory, unless the store is new.
    fn mesh_token(&self) -> Result<Option<String>> {
        Ok(self
            .db
            .query_row(
                "SELECT id FROM tokens WHERE kind = 'mesh' ORDER BY rowid DESC LIMIT 1",
                [],
                |row| row.get(0),
            )
            .optional()?)
    }

    fn revoke(&mut self, own: &str, id: &str) -> Result<Value> {
        let mesh = self.mesh_token()?;
        let in_reach = mesh.as_deref() == Some(own)
            || (own != id && self.minted(own)?.iter().any(|it| it == id));
        let revoked = match in_reach {
            true => self.minted(id)?,
            false => Vec::new(),
        };
        if revoked.is_empty() {
            return Err(Error::Refused(
                "this token minted no such token that could be revoked; see `relay token list`"
                    .into(),
            ));
        }
        if mesh.as_deref() == Some(id) {
            return Err(Error::Refused(format!(
                "`{id}` is the mesh token in the state directory; to replace it, delete the \
                 `token` file there, restart, and then revoke `{id}`, which also revokes \
                 everything it minted"
            )));
        }
        let mut ended = Vec::new();
        for id in &revoked {
            self.db
                .execute("UPDATE tokens SET revoked = 1 WHERE id = ?", [id])?;
            for session in self.sessions_under(id)? {
                self.end_session(&session, "expire")?;
                ended.push(session);
            }
        }
        // Whoever waits has to notice, even if nothing was written.
        self.appended = true;
        self.queued = true;
        Ok(json!({"revoked": revoked, "ended": ended}))
    }

    /// A token and all it minted, without those already revoked.
    fn minted(&self, id: &str) -> Result<Vec<String>> {
        let mut statement = self.db.prepare_cached(&format!(
            "{MINTED} SELECT id FROM tokens
             WHERE NOT revoked AND id IN (SELECT id FROM minted) ORDER BY rowid"
        ))?;
        let ids = statement.query_map([id], |row| row.get(0))?;
        Ok(ids.collect::<rusqlite::Result<_>>()?)
    }

    /// Live sessions that joined with a token, or through a node with a credential.
    fn sessions_under(&self, id: &str) -> Result<Vec<String>> {
        let mut statement = self.db.prepare_cached(
            "SELECT id FROM sessions WHERE token = ?1
             OR id IN (SELECT session FROM homes WHERE node = ?1) ORDER BY rowid",
        )?;
        let ids = statement.query_map([id], |row| row.get(0))?;
        Ok(ids.collect::<rusqlite::Result<_>>()?)
    }
}

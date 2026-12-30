//! Stores with clocks the test sets, called through the tools: one alone, or
//! several behind a hub over a connection the test can cut.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

use relay::{
    config::Config,
    link::{Asks, Hub, Link, Upstream},
    mcp,
    store::{self, Caller, Entry, Reply, Request, Scope, Store, credential_scope},
};
use serde_json::{Value, json};
use tempfile::TempDir;

pub const MINUTE: u64 = 60_000;
pub const DAY: u64 = 24 * 60 * MINUTE;

pub fn caller(connection: &str) -> Caller<'_> {
    Caller {
        connection: Some(connection),
        keep_deliveries: false,
    }
}

pub struct Mesh {
    pub store: Arc<Store>,
    pub token: String,
    pub dir: TempDir,
    now: Arc<AtomicU64>,
}

impl Mesh {
    pub fn new() -> Self {
        Self::open_in(TempDir::new().unwrap(), |store| store)
    }

    fn open_in(dir: TempDir, finish: impl FnOnce(Store) -> Store) -> Self {
        let now = Arc::new(AtomicU64::new(1_800_000_000_000));
        let clock = now.clone();
        let store = Store::open(
            &dir.path().join(store::FILE),
            Config::load(None).unwrap(),
            Arc::new(move || clock.load(Ordering::Relaxed)),
        )
        .unwrap();
        let store = finish(store);
        let token = store.mint_mesh().unwrap();
        Self {
            store: Arc::new(store),
            token,
            dir,
            now,
        }
    }

    /// The store in a backup of another, with the other's token and clock.
    pub fn from_backup(backup: &std::path::Path, of: &Mesh) -> Self {
        let dir = TempDir::new().unwrap();
        std::fs::copy(backup, dir.path().join(store::FILE)).unwrap();
        let mut mesh = Self::open_in(dir, |store| store);
        mesh.token.clone_from(&of.token);
        mesh.set_clock(of);
        mesh
    }

    pub fn set_clock(&self, like: &Mesh) {
        let now = like.now.load(Ordering::Relaxed);
        self.now.store(now, Ordering::Relaxed);
    }

    /// Everything in the log, whatever the node may read.
    pub fn log_raw(&self) -> Vec<Entry> {
        let db = rusqlite::Connection::open(self.dir.path().join(store::FILE)).unwrap();
        let mut statement = db
            .prepare(
                "SELECT rev, id, collection, key, actor, summary, refs, meta, seen, data FROM log",
            )
            .unwrap();
        let rows = statement.query_map([], |row| {
            Ok(Entry {
                pos: 0,
                rev: row.get(0)?,
                id: row.get(1)?,
                collection: row.get(2)?,
                key: row.get(3)?,
                actor: row.get(4)?,
                summary: row.get(5)?,
                refs: serde_json::from_value(row.get(6)?).unwrap(),
                meta: serde_json::from_value(row.get(7)?).unwrap(),
                seen: row.get(8)?,
                data: row.get(9)?,
            })
        });
        rows.unwrap().collect::<Result<_, _>>().unwrap()
    }

    pub fn pass(&self, ms: u64) {
        self.now.fetch_add(ms, Ordering::Relaxed);
    }

    /// Every key's latest entry, ended ones included.
    pub fn current(&self) -> Vec<String> {
        let db = rusqlite::Connection::open(self.dir.path().join(store::FILE)).unwrap();
        let mut statement = db
            .prepare(
                "SELECT collection || '/' || key || ' ' || holder || ' ' || rev || ' ' || ended
                 || ' ' || data FROM current ORDER BY collection, key, holder",
            )
            .unwrap();
        let rows = statement.query_map([], |row| row.get(0)).unwrap();
        rows.collect::<Result<_, _>>().unwrap()
    }

    pub async fn value(&self, connection: &str, key: &str) -> Value {
        let read = self.ok(connection, "state_observe", json!({"where": {"key": key}}));
        read.await["values"][0]["value"].clone()
    }

    /// Calls a tool on a connection and returns its result, refused or not.
    pub async fn call(&self, connection: &str, tool: &str, args: Value) -> Value {
        mcp::call(
            &self.store,
            caller(connection),
            Some(&self.token),
            tool,
            args,
        )
        .await
        .expect("the tool exists")
        .structured_content
        .unwrap()
    }

    pub async fn ok(&self, connection: &str, tool: &str, args: Value) -> Value {
        let result = self.call(connection, tool, args.clone()).await;
        assert_eq!(result.get("error"), None, "{tool} {args}");
        result
    }

    /// Calls a tool that must be refused, and returns the reason.
    pub async fn refused(&self, connection: &str, tool: &str, args: Value) -> String {
        let result = self.call(connection, tool, args.clone()).await;
        let Some(error) = result["error"].as_str() else {
            panic!("{tool} {args} succeeded: {result}");
        };
        error.to_owned()
    }

    /// Starts a session on a connection and returns its public id.
    pub async fn join(&self, connection: &str) -> String {
        let joined = self.ok(connection, "join", json!({})).await;
        joined["session"].as_str().unwrap().to_owned()
    }

    /// Starts a session whose token has only this scope.
    pub async fn join_scoped(&self, connection: &str, read: &[&str], write: &[&str]) -> String {
        let scope = serde_json::from_value(json!({"read": read, "write": write})).unwrap();
        let token = self.store.mint(Some(&self.token), scope).unwrap().secret;
        let joined = self.ok(connection, "join", json!({"token": token})).await;
        joined["session"].as_str().unwrap().to_owned()
    }

    pub async fn hold(&self, connection: &str, pattern: &str) -> Value {
        let take = json!({"take": [{"pattern": pattern, "context": "testing"}]});
        self.ok(connection, "hold_set", take).await["taken"][0].clone()
    }

    pub async fn watch(&self, connection: &str, watch: Value) -> String {
        let created = self
            .ok(connection, "watch_set", json!({"create": [watch]}))
            .await;
        created["created"][0]["watch"].as_str().unwrap().to_owned()
    }

    /// Cancels every watch of the session, those from joining included.
    pub async fn unwatch(&self, connection: &str) {
        let watches = self.ok(connection, "watch_observe", json!({})).await;
        let watches = watches["watches"].as_array().unwrap().iter();
        let ids: Vec<_> = watches.map(|watch| &watch["watch"]).collect();
        self.ok(connection, "watch_set", json!({"cancel": ids}))
            .await;
    }

    pub async fn set(&self, connection: &str, key: &str, value: Value) -> String {
        let write = json!({"key": key, "value": value, "summary": format!("set {value}")});
        let written = self.ok(connection, "state_set", write).await;
        written["id"].as_str().unwrap().to_owned()
    }

    pub async fn send(&self, connection: &str, to: &str, content: &str) -> Value {
        let send = json!({"targets": [to], "content": content});
        self.ok(connection, "message_send", send).await
    }

    /// Takes the session's pending deliveries.
    pub async fn deliveries(&self, connection: &str) -> Vec<Value> {
        let result = self.ok(connection, "wait", json!({"timeout_ms": 0})).await;
        result["_deliveries"]
            .as_array()
            .cloned()
            .unwrap_or_default()
    }

    pub async fn summaries(&self, connection: &str) -> Vec<String> {
        let deliveries = self.deliveries(connection).await;
        let summary = |delivery: &Value| delivery["summary"].as_str().unwrap().to_owned();
        deliveries.iter().map(summary).collect()
    }

    /// The change log after a position.
    pub fn log(&self, since: i64) -> Vec<Value> {
        let log = self.store.log(Some(&self.token), since).unwrap();
        log["entries"].as_array().unwrap().clone()
    }

    pub fn head(&self) -> i64 {
        self.store.log(Some(&self.token), 0).unwrap()["pos"]
            .as_i64()
            .unwrap()
    }
}

/// A node's connection to a hub in the same process.
#[derive(Clone)]
pub struct Wire {
    pub hub: Arc<Store>,
    pub credential: String,
    /// The credential's id at the hub.
    pub id: String,
    pub up: Arc<AtomicBool>,
    /// Loses the answers to exchanges the hub has acted on.
    pub deaf: Arc<AtomicBool>,
    /// Delivers every request twice.
    pub twice: Arc<AtomicBool>,
    /// Keeps exchanges waiting, though the hub can be greeted.
    pub stalled: Arc<AtomicBool>,
    /// When the node tried to reach the hub.
    pub tries: Arc<Mutex<Vec<tokio::time::Instant>>>,
}

impl Hub for Wire {
    async fn greet(&self) -> Result<(), String> {
        self.tries.lock().unwrap().push(tokio::time::Instant::now());
        if !self.up.load(Ordering::Relaxed) {
            return Err("the hub cannot be reached".into());
        }
        let known = self.hub.authenticate(Some(&self.credential));
        known.map(|_| ()).map_err(|error| error.to_string())
    }

    async fn exchange(&self, request: &Request) -> Result<Reply, String> {
        while self.stalled.load(Ordering::Relaxed) {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        if !self.up.load(Ordering::Relaxed) {
            return Err("the hub cannot be reached".into());
        }
        // Through text, as over HTTP.
        let text = serde_json::to_string(request).unwrap();
        let request = || serde_json::from_str(&text).unwrap();
        let credential = Some(self.credential.as_str());
        if self.twice.load(Ordering::Relaxed) {
            let first = self.hub.serve(credential, &request());
            first.map_err(|error| error.to_string())?;
        }
        let patience = self.hub.config().sync.max_silence / 2;
        let reply = self.hub.answer(credential, request(), patience).await;
        if self.deaf.load(Ordering::Relaxed) || !self.up.load(Ordering::Relaxed) {
            return Err("the hub cannot be reached".into());
        }
        let text = serde_json::to_string(&reply.map_err(|error| error.to_string())?).unwrap();
        Ok(serde_json::from_str(&text).unwrap())
    }
}

/// A store behind a hub. Until `connect`, the test exchanges entries itself.
pub struct Member {
    pub mesh: Mesh,
    pub wire: Wire,
    asks: Option<Asks>,
    link: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for Member {
    fn drop(&mut self) {
        if let Some(link) = &self.link {
            link.abort();
        }
    }
}

impl std::ops::Deref for Member {
    type Target = Mesh;

    fn deref(&self) -> &Mesh {
        &self.mesh
    }
}

impl Member {
    pub fn new(hub: &Mesh, read: &[&str], write: &[&str]) -> Self {
        let scope: Scope = serde_json::from_value(json!({"read": read, "write": write})).unwrap();
        let minted = hub.store.mint_node(Some(&hub.token), scope).unwrap();
        let credential = minted.secret;
        let (upstream, asks) = Upstream::new(credential_scope(&credential).unwrap());
        let mesh = Mesh::open_in(TempDir::new().unwrap(), |store| store.behind(upstream));
        mesh.set_clock(hub);
        Self {
            mesh,
            asks: Some(asks),
            link: None,
            wire: Wire {
                hub: hub.store.clone(),
                credential,
                id: minted.id,
                up: Arc::new(AtomicBool::new(true)),
                deaf: Arc::default(),
                twice: Arc::default(),
                stalled: Arc::default(),
                tries: Arc::default(),
            },
        }
    }

    pub fn wide(hub: &Mesh) -> Self {
        Self::new(hub, &[".*"], &[".*"])
    }

    /// Runs the node's own link from here on.
    pub fn connect(&mut self) {
        let asks = self.asks.take().expect("connected once");
        let link = Link::new(self.mesh.store.clone(), self.wire.clone(), asks);
        self.link = Some(tokio::spawn(link.run()));
    }

    /// A connected node that is in step with the hub and has one session, `me`.
    pub async fn joined(hub: &Mesh) -> Self {
        let mut member = Self::wide(hub);
        member.connect();
        member.join("me").await;
        member.in_step().await;
        member
    }

    pub fn cut(&self, cut: bool) {
        self.wire.up.store(!cut, Ordering::Relaxed);
    }

    pub async fn is_complete(&self) -> bool {
        self.call("me", "session_observe", json!({})).await["complete"] == true
    }

    pub async fn in_step(&self) {
        for _ in 0..10_000 {
            if self.is_complete().await {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        panic!("never got in step with the hub");
    }

    /// Waits until a cut connection has been noticed.
    pub async fn settle_cut(&self) {
        while self.is_complete().await {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
    }

    /// Gives forwarded entries time to arrive.
    pub async fn settle(&self) {
        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
        self.in_step().await;
    }

    /// One exchange by hand.
    pub fn exchange(&self) -> (Request, Reply) {
        let request = self.store.outgoing().unwrap();
        let hub = &self.wire.hub;
        let reply = hub.serve(Some(&self.wire.credential), &request).unwrap();
        (request, reply)
    }

    /// Exchanges by hand until both sides have everything, and returns the reports.
    pub fn sync(&self) -> Vec<String> {
        let mut reports = Vec::new();
        let mut checked = false;
        loop {
            let mut request = self.store.outgoing().unwrap();
            request.check = request.done && !checked;
            checked |= request.check;
            let hub = &self.wire.hub;
            let reply = hub.serve(Some(&self.wire.credential), &request).unwrap();
            let last = request.done && !reply.more && !reply.restart && !reply.resend;
            let absorbed = self.store.absorb(&request, reply).unwrap();
            reports.extend(absorbed.reports);
            if last && !absorbed.reread {
                return reports;
            }
        }
    }
}

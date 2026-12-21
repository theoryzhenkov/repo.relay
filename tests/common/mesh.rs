//! One node's store with a clock the test sets, called through the tools.

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use relay::{config::Config, mcp, store::Store};
use serde_json::{Value, json};
use tempfile::TempDir;

pub const MINUTE: u64 = 60_000;
pub const DAY: u64 = 24 * 60 * MINUTE;

pub struct Mesh {
    pub store: Store,
    pub token: String,
    pub dir: TempDir,
    now: Arc<AtomicU64>,
}

impl Mesh {
    pub fn new() -> Self {
        let dir = TempDir::new().unwrap();
        let now = Arc::new(AtomicU64::new(1_800_000_000_000));
        let clock = now.clone();
        let store = Store::open(
            &dir.path().join("relay.db"),
            Config::load(None).unwrap(),
            Arc::new(move || clock.load(Ordering::Relaxed)),
        )
        .unwrap();
        let token = store.mint_mesh().unwrap();
        Self {
            store,
            token,
            dir,
            now,
        }
    }

    pub fn pass(&self, ms: u64) {
        self.now.fetch_add(ms, Ordering::Relaxed);
    }

    /// Calls a tool on a connection and returns its result, refused or not.
    pub async fn call(&self, connection: &str, tool: &str, args: Value) -> Value {
        mcp::call(&self.store, Some(connection), Some(&self.token), tool, args)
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
        let token = self.store.mint(Some(&self.token), scope).unwrap();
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
        created["created"][0].as_str().unwrap().to_owned()
    }

    pub async fn set(&self, connection: &str, key: &str, value: Value) -> String {
        let write = json!({"key": key, "value": value, "summary": format!("set {value}")});
        let written = self.ok(connection, "state_set", write).await;
        written["rev"].as_str().unwrap().to_owned()
    }

    pub async fn send(&self, connection: &str, to: &str, summary: &str) -> Value {
        let send = json!({"to": [to], "kind": "message", "summary": summary, "body": "body"});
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

//! A node on a free port with its own state directory, and raw clients for it.

// Each test binary uses a different part of this module.
#![allow(dead_code)]

pub mod mesh;

use std::{path::Path, time::Duration};

use futures_util::StreamExt;
use relay::{
    config::Config,
    node::{Hub, HubAddress, Node},
    version::Version,
};
use serde_json::{Value, json};
use tempfile::TempDir;

pub struct TestNode {
    pub url: String,
    pub token: String,
    pub dir: TempDir,
    task: tokio::task::JoinHandle<()>,
}

impl TestNode {
    pub async fn start() -> Self {
        Self::start_in(TempDir::new().unwrap()).await
    }

    pub async fn start_in(dir: TempDir) -> Self {
        Self::start_behind(dir, None).await
    }

    pub async fn start_behind(dir: TempDir, hub: Option<HubAddress>) -> Self {
        Self::start_on("127.0.0.1:0", dir, hub).await
    }

    /// A node behind a hub that names this version to it.
    pub async fn start_speaking(dir: TempDir, hub: HubAddress, version: Version) -> Self {
        Self::serve("127.0.0.1:0", dir, Some(hub), version).await
    }

    async fn start_on(address: &str, dir: TempDir, hub: Option<HubAddress>) -> Self {
        Self::serve(address, dir, hub, Version::current()).await
    }

    async fn serve(address: &str, dir: TempDir, hub: Option<HubAddress>, version: Version) -> Self {
        let node = Node::bind(
            address.parse().unwrap(),
            dir.path(),
            Config::load(None).unwrap(),
            hub,
        )
        .await
        .unwrap()
        .speaking(version);
        let url = format!("http://{}", node.address().unwrap());
        let token = std::fs::read_to_string(relay::node::token_path(dir.path())).unwrap();
        let task = tokio::spawn(async move { node.serve().await.unwrap() });
        Self {
            url,
            token,
            dir,
            task,
        }
    }

    /// Stops the node and starts another on the same state directory.
    pub async fn restart(self) -> Self {
        self.task.abort();
        let _ = self.task.await;
        Self::start_in(self.dir).await
    }

    /// Stops the node and returns its address and state directory.
    pub async fn stop(self) -> (String, TempDir) {
        self.task.abort();
        let _ = self.task.await;
        (self.url.replace("http://", ""), self.dir)
    }

    /// Starts a stopped node again.
    pub async fn start_again((address, dir): (String, TempDir)) -> Self {
        Self::start_on(&address, dir, None).await
    }

    /// A client whose connection has not joined yet.
    pub fn client(&self, connection: &str) -> Client {
        Client {
            url: format!("{}/mcp", self.url),
            token: self.token.clone(),
            connection: Some(connection.to_owned()),
            revision: "2026-07-28",
        }
    }

    pub async fn joined(&self, connection: &str) -> Client {
        let client = self.client(connection);
        client.ok("join", json!({})).await;
        client
    }

    pub fn database(&self) -> std::path::PathBuf {
        Path::new(self.dir.path()).join(relay::store::FILE)
    }
}

pub struct TestHub {
    pub url: String,
    pub token: String,
    pub dir: TempDir,
    task: tokio::task::JoinHandle<()>,
}

impl TestHub {
    pub async fn start() -> Self {
        Self::start_in(TempDir::new().unwrap(), "127.0.0.1:0").await
    }

    pub async fn start_in(dir: TempDir, address: &str) -> Self {
        Self::start_speaking(dir, address, Version::current()).await
    }

    pub async fn start_speaking(dir: TempDir, address: &str, version: Version) -> Self {
        let config = Config::load(None).unwrap();
        let hub = Hub::bind(address.parse().unwrap(), dir.path(), config)
            .await
            .unwrap()
            .speaking(version);
        let url = format!("http://{}", hub.address().unwrap());
        let token = std::fs::read_to_string(relay::node::token_path(dir.path())).unwrap();
        let task = tokio::spawn(async move { hub.serve().await.unwrap() });
        Self {
            url,
            token,
            dir,
            task,
        }
    }

    /// Stops answering and returns the state directory.
    pub async fn stop(self) -> TempDir {
        self.task.abort();
        let _ = self.task.await;
        self.dir
    }

    pub async fn mint(&self, scope: Value) -> String {
        let request = reqwest::Client::new()
            .post(format!("{}/api/node", self.url))
            .bearer_auth(&self.token)
            .json(&scope);
        let minted: Value = request.send().await.unwrap().json().await.unwrap();
        minted["credential"].as_str().unwrap().to_owned()
    }

    /// A new node behind this hub that reads and writes everything.
    pub async fn node(&self) -> TestNode {
        let credential = self.mint(json!({"read": [".*"], "write": [".*"]})).await;
        let url = self.url.clone();
        TestNode::start_behind(
            TempDir::new().unwrap(),
            Some(HubAddress { url, credential }),
        )
        .await
    }
}

#[derive(Clone)]
pub struct Client {
    pub url: String,
    pub token: String,
    pub connection: Option<String>,
    /// MCP revision the client speaks.
    pub revision: &'static str,
}

impl Client {
    pub fn post(&self, method: &str, mut params: Value) -> reqwest::RequestBuilder {
        // Earlier revisions say who the client is in `initialize` instead.
        if self.revision == "2026-07-28" {
            params["_meta"] = json!({
                "io.modelcontextprotocol/protocolVersion": self.revision,
                "io.modelcontextprotocol/clientInfo": {"name": "test", "version": "1"},
                "io.modelcontextprotocol/clientCapabilities": {},
            });
        }
        let mut request = reqwest::Client::new()
            .post(&self.url)
            .header("accept", "application/json, text/event-stream")
            .header("mcp-protocol-version", self.revision)
            .header("mcp-method", method)
            .bearer_auth(&self.token)
            .json(&json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}));
        if let Some(name) = params["name"].as_str() {
            request = request.header("mcp-name", name);
        }
        if let Some(connection) = &self.connection {
            request = request.header("relay-connection", connection);
        }
        request
    }

    /// Sends one request and returns the whole JSON-RPC response.
    pub async fn rpc(&self, method: &str, params: Value) -> Value {
        let response = self.post(method, params).send().await.unwrap();
        response.json().await.unwrap()
    }

    pub async fn call(&self, tool: &str, args: Value) -> Value {
        let response = self
            .rpc("tools/call", json!({"name": tool, "arguments": args}))
            .await;
        match response["result"]["structuredContent"].clone() {
            Value::Null => response["error"].clone(),
            result => result,
        }
    }

    /// Calls a tool that must succeed.
    pub async fn ok(&self, tool: &str, args: Value) -> Value {
        let result = self.call(tool, args.clone()).await;
        assert!(
            result.get("error").is_none() && result.get("code").is_none(),
            "{tool} {args}: {result}"
        );
        result
    }

    /// Opens a push stream and returns its frames as they arrive.
    pub async fn stream(&self, cursor: Option<&str>) -> Frames {
        let mut params = json!({"name": "relay.delivery"});
        if let Some(cursor) = cursor {
            params["cursor"] = json!(cursor);
        }
        let response = self.post("events/stream", params).send().await.unwrap();
        assert_eq!(response.status(), 200);
        Frames {
            body: Box::pin(response.bytes_stream()),
            buffer: String::new(),
        }
    }
}

pub struct Frames {
    body: std::pin::Pin<
        Box<dyn futures_util::Stream<Item = reqwest::Result<axum::body::Bytes>> + Send>,
    >,
    buffer: String,
}

impl Frames {
    /// The next notification with this method, skipping others.
    pub async fn next(&mut self, method: &str) -> Value {
        let find = async {
            loop {
                while let Some(end) = self.buffer.find('\n') {
                    let line: String = self.buffer.drain(..=end).collect();
                    if let Some(data) = line.strip_prefix("data:")
                        && let Ok(frame) = serde_json::from_str::<Value>(data.trim())
                        && frame["method"] == method
                    {
                        return frame["params"].clone();
                    }
                }
                let chunk = self.body.next().await.expect("stream ended").unwrap();
                self.buffer.push_str(std::str::from_utf8(&chunk).unwrap());
            }
        };
        tokio::time::timeout(Duration::from_secs(10), find)
            .await
            .unwrap_or_else(|_| panic!("no {method} frame"))
    }
}

//! Releases that do not go together: what a node and its hub refuse each other,
//! and what the command line says about a node of another release.

mod common;

use std::{
    io,
    process::{Command, Output},
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Json, Router,
    http::{Method, StatusCode, Uri},
    response::IntoResponse,
};
use common::{Client, TestHub, TestNode};
use relay::{
    config::Config,
    node::HubAddress,
    version::{RELEASE, RELEASE_HEADER, SYNC_HEADER, SYNC_VERSION, Version},
};
use serde_json::{Value, json};
use tempfile::TempDir;

/// What this test's servers log, as long as it lives.
#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl io::Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Logs {
    /// Captures on this thread, where a test's runtime runs its servers.
    fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
        let logs = Self::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish();
        (logs, tracing::subscriber::set_default(subscriber))
    }

    fn mismatches(&self, from: &str) -> Vec<String> {
        let text = String::from_utf8(self.0.lock().unwrap().clone()).unwrap();
        let lines = text.lines().filter(|line| line.contains(from));
        lines.map(str::to_owned).collect()
    }

    fn at_node(&self) -> Vec<String> {
        self.mismatches("out of step with the hub: version mismatch")
    }

    fn at_hub(&self) -> Vec<String> {
        self.mismatches("version mismatch: node ")
    }
}

fn speaking(sync: u32) -> Version {
    Version {
        sync,
        release: "9.0.0".into(),
    }
}

/// Every entry in a store, whatever anyone may read, as (actor, key).
fn entries(dir: &TempDir) -> Vec<(String, String)> {
    let db = rusqlite::Connection::open(dir.path().join(relay::store::FILE)).unwrap();
    let mut statement = db.prepare("SELECT actor, key FROM log").unwrap();
    let rows = statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?)));
    rows.unwrap().collect::<Result<_, _>>().unwrap()
}

fn has_key(dir: &TempDir, key: &str) -> bool {
    entries(dir).iter().any(|(_, stored)| stored == key)
}

async fn set(client: &Client, key: &str) {
    let write = json!({"key": key, "value": 1, "summary": "s"});
    client.ok("state_set", write).await;
}

async fn read(client: &Client) -> Value {
    client.ok("state_observe", json!({})).await
}

async fn eventually(what: &str, mut look: impl AsyncFnMut() -> bool) {
    for _ in 0..400 {
        if look().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("never: {what}");
}

async fn in_step(client: &Client) {
    eventually("in step", async || read(client).await["complete"] == true).await;
}

/// Waits until results give this reason, then long enough for several retries.
async fn refused_as(client: &Client, reason: &str) {
    eventually(reason, async || read(client).await["incomplete"] == reason).await;
    tokio::time::sleep(Duration::from_millis(1800)).await;
    let result = read(client).await;
    assert_eq!(
        (&result["complete"], &result["incomplete"]),
        (&json!(false), &json!(reason))
    );
}

async fn everything(hub: &TestHub) -> HubAddress {
    let credential = hub.mint(json!({"read": [".*"], "write": [".*"]})).await;
    HubAddress {
        url: hub.url.clone(),
        credential,
    }
}

fn copy(address: &HubAddress) -> HubAddress {
    HubAddress {
        url: address.url.clone(),
        credential: address.credential.clone(),
    }
}

fn address_of(url: &str) -> String {
    url.strip_prefix("http://").unwrap().to_owned()
}

// @special: docs/topology/L1-topology#versions version-equal
#[tokio::test]
async fn equal_versions_exchange_and_say_nothing() {
    let (logs, _guard) = Logs::capture();
    let hub = TestHub::start().await;
    let node = hub.node().await;
    let client = node.joined("nora").await;
    set(&client, "k").await;
    in_step(&client).await;
    eventually("at the hub", async || has_key(&hub.dir, "k")).await;
    assert_eq!(read(&client).await.get("incomplete"), None);
    assert!(logs.at_node().is_empty() && logs.at_hub().is_empty());
}

// @special: docs/topology/L1-topology#versions version-equal
// @special: docs/topology/L1-topology#versions version-first
// @special: docs/topology/L1-topology#versions version-refusal
// @special: docs/topology/L1-topology#versions version-alone
// @special: docs/topology/L1-topology#sync sync-complete
// @special: docs/topology/L1-topology#sync sync-incomplete
#[tokio::test]
async fn a_hub_of_another_sync_version_is_refused_until_it_is_replaced() {
    for (sync, behind) in [(SYNC_VERSION + 1, "this node"), (1, "the hub")] {
        let (logs, _guard) = Logs::capture();
        let dir = TempDir::new().unwrap();
        let hub = TestHub::start_speaking(dir, "127.0.0.1:0", speaking(sync)).await;
        let address = address_of(&hub.url);
        let credential = everything(&hub).await;
        let node = TestNode::start_behind(TempDir::new().unwrap(), Some(credential)).await;
        let client = node.joined("nora").await;
        set(&client, "unsent").await;
        let reason = format!(
            "version mismatch: this node runs relay {RELEASE}, its hub 9.0.0; \
             update relay on {behind}"
        );
        refused_as(&client, &reason).await;

        let take = json!({"take": [{"pattern": "file:a", "context": "c"}]});
        let taken = client.ok("hold_set", take).await;
        assert_eq!(taken["taken"][0]["incomplete"], reason);
        assert_eq!(entries(&hub.dir), []);
        let me = client.ok("join", json!({})).await["session"].clone();
        assert!(entries(&node.dir).iter().all(|(actor, _)| me == **actor));

        assert_eq!(logs.at_node().len(), 1, "{:?}", logs.at_node());
        assert!(logs.at_node()[0].ends_with(&reason));
        let at_hub = logs.at_hub();
        assert_eq!(at_hub.len(), 1, "{at_hub:?}");
        for named in [RELEASE, "9.0.0"] {
            assert!(at_hub[0].contains(named), "{at_hub:?}");
        }

        let dir = hub.stop().await;
        let hub = TestHub::start_in(dir, &address).await;
        in_step(&client).await;
        eventually("sent", async || has_key(&hub.dir, "unsent")).await;
    }
}

// @special: docs/topology/L1-topology#versions version-first
// @special: docs/topology/L1-topology#versions version-refusal
// @special: docs/topology/L1-topology#versions version-alone
#[tokio::test]
async fn a_node_of_another_sync_version_is_refused_until_it_is_replaced() {
    for (sync, behind) in [(SYNC_VERSION + 1, "the hub"), (1, "this node")] {
        let (logs, _guard) = Logs::capture();
        let hub = TestHub::start().await;
        let credential = everything(&hub).await;
        let node =
            TestNode::start_speaking(TempDir::new().unwrap(), copy(&credential), speaking(sync))
                .await;
        let client = node.joined("nora").await;
        set(&client, "unsent").await;
        let reason = format!(
            "version mismatch: this node runs relay 9.0.0, its hub {RELEASE}; \
             update relay on {behind}"
        );
        refused_as(&client, &reason).await;
        assert_eq!(entries(&hub.dir), []);
        assert_eq!(logs.at_node().len(), 1, "{:?}", logs.at_node());
        assert_eq!(logs.at_hub().len(), 1, "{:?}", logs.at_hub());

        let (_, dir) = node.stop().await;
        let _node = TestNode::start_behind(dir, Some(credential)).await;
        eventually("sent", async || has_key(&hub.dir, "unsent")).await;
    }
}

/// Sends the hub one request as a node of this version would.
async fn ask(
    hub: &TestHub,
    method: Method,
    path: &str,
    credential: &str,
    version: Option<&Version>,
    body: Value,
) -> reqwest::Response {
    let mut request = reqwest::Client::new()
        .request(method, format!("{}{path}", hub.url))
        .bearer_auth(credential)
        .json(&body);
    if let Some(version) = version {
        request = request
            .header(SYNC_HEADER, version.sync)
            .header(RELEASE_HEADER, &version.release);
    }
    request.send().await.unwrap()
}

fn entry(actor: &str) -> Value {
    let rev = relay::rev::next("", 1_800_000_000_000, "0000000f");
    json!({
        "rev": rev, "id": rev, "collection": "state", "key": "k", "actor": actor,
        "summary": "s", "refs": [], "meta": {}, "seen": 0, "data": {"value": 1},
    })
}

fn header(response: &reqwest::Response, name: &str) -> String {
    let value = response.headers().get(name);
    value.map_or_else(String::new, |value| value.to_str().unwrap().to_owned())
}

// @special: docs/topology/L1-topology#versions version-first
// @special: docs/topology/L1-topology#versions version-refusal
#[tokio::test]
async fn the_hub_checks_the_version_before_the_entries_and_logs_each_node_once() {
    let (logs, _guard) = Logs::capture();
    let hub = TestHub::start().await;
    let credential = everything(&hub).await.credential;
    let greet = async |version: &Version| {
        let response = ask(
            &hub,
            Method::GET,
            "/api/exchange",
            &credential,
            Some(version),
            json!(null),
        )
        .await;
        assert_eq!(response.status(), 200);
        assert_eq!(header(&response, SYNC_HEADER), SYNC_VERSION.to_string());
        assert_eq!(header(&response, RELEASE_HEADER), RELEASE);
        let body: Value = response.json().await.unwrap();
        assert_eq!(
            body,
            json!({"sync_version": SYNC_VERSION, "release": RELEASE})
        );
    };
    let mut newer = speaking(SYNC_VERSION + 1);
    let exchange = json!({
        "hub": "", "after": 0, "hub_rev": "", "entries": [entry("x")], "done": true,
        "check": false, "last_seen": {}, "cas": null, "wait_ms": 0,
    });
    for version in [Some(&newer), None] {
        let response = ask(
            &hub,
            Method::POST,
            "/api/exchange",
            &credential,
            version,
            exchange.clone(),
        )
        .await;
        assert_eq!(response.status(), 409);
        assert_eq!(header(&response, SYNC_HEADER), SYNC_VERSION.to_string());
        assert_eq!(header(&response, RELEASE_HEADER), RELEASE);
        let body: Value = response.json().await.unwrap();
        assert!(body["error"].as_str().unwrap().contains(RELEASE), "{body}");
    }
    assert_eq!(entries(&hub.dir), []);
    // One line for each of the two versions, however often they come.
    assert_eq!(logs.at_hub().len(), 2);
    greet(&newer).await;
    greet(&newer).await;
    assert_eq!(logs.at_hub().len(), 3);
    greet(&newer).await;
    assert_eq!(logs.at_hub().len(), 3);
    newer.release = "9.1.0".into();
    greet(&newer).await;
    assert_eq!(logs.at_hub().len(), 4);
    greet(&Version::current()).await;
    greet(&newer).await;
    assert_eq!(logs.at_hub().len(), 5);
}

// @special: docs/topology/L1-topology#versions version-old-node
// @special: docs/topology/L1-topology#versions version-first
#[tokio::test]
async fn a_v03_exchange_is_answered_with_an_error_it_logs_and_stores_nothing() {
    let (logs, _guard) = Logs::capture();
    let hub = TestHub::start().await;
    let credential = everything(&hub).await.credential;
    let rev = relay::rev::next("", 1_800_000_000_000, "0000000f");
    // As v0.3.0 sends it.
    let exchange = json!({
        "hub": "", "after": 0, "hub_rev": "", "done": true, "check": false,
        "last_seen": {}, "cas": null, "wait_ms": 0,
        "entries": [{
            "rev": rev, "collection": "state", "key": "k", "actor": "x",
            "summary": "s", "cause": null, "seen": 0, "data": {"value": 1},
        }],
    });
    for _ in 0..2 {
        let response = ask(
            &hub,
            Method::POST,
            "/api/sync",
            &credential,
            None,
            exchange.clone(),
        )
        .await;
        assert_eq!(response.status(), 409);
        let body: Value = response.json().await.unwrap();
        let expected = format!(
            "version mismatch: this node runs relay 0.3 or older, its hub {RELEASE}; \
             update relay on this node"
        );
        assert_eq!(body, json!({"error": expected}));
    }
    assert_eq!(entries(&hub.dir), []);
    assert_eq!(logs.at_hub().len(), 1, "{:?}", logs.at_hub());
    assert!(logs.at_hub()[0].contains("0.3 or older"));
}

// @special: docs/topology/L1-topology#versions version-old-node
// @special: docs/topology/L1-topology#versions version-refusal
#[tokio::test]
async fn a_v03_node_the_hub_does_not_know_is_told_of_the_versions_too() {
    let (logs, _guard) = Logs::capture();
    let hub = TestHub::start().await;
    let revoked = everything(&hub).await.credential;
    let listed = reqwest::Client::new()
        .get(format!("{}/api/token", hub.url))
        .bearer_auth(&hub.token);
    let listed: Value = listed.send().await.unwrap().json().await.unwrap();
    let tokens = listed["tokens"].as_array().unwrap();
    let id = tokens.iter().find(|token| token["kind"] == "node").unwrap()["id"]
        .as_str()
        .unwrap();
    let revoke = reqwest::Client::new()
        .delete(format!("{}/api/token/{id}", hub.url))
        .bearer_auth(&hub.token);
    assert!(revoke.send().await.unwrap().status().is_success());

    let expected = format!(
        "version mismatch: this node runs relay 0.3 or older, its hub {RELEASE}; \
         update relay on this node, and give it a new credential from the hub"
    );
    for credential in ["guess", "other", "", &revoked, &revoked] {
        let body = json!({"entries": [entry("x")]});
        let response = ask(&hub, Method::POST, "/api/sync", credential, None, body).await;
        assert_eq!(response.status(), 409);
        let body: Value = response.json().await.unwrap();
        assert_eq!(body, json!({"error": expected}), "{credential}");
    }
    assert_eq!(entries(&hub.dir), []);
    let lines = logs.at_hub();
    assert_eq!(lines.len(), 1, "{lines:?}");
    let unknown = logs.mismatches("a node with an unknown credential runs relay 0.3 or older");
    assert_eq!(unknown.len(), 1, "{unknown:?}");
    let named = logs.mismatches(&format!("version mismatch: node {id} runs relay 0.3"));
    assert_eq!(named.len(), 1, "{named:?}");
}

// @special: docs/topology/L1-topology#versions version-old-node
#[tokio::test]
async fn a_stranger_on_the_old_path_is_answered_without_its_whole_body_being_read() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let hub = TestHub::start().await;
    let batch = Config::load(None).unwrap().sync.batch_bytes;
    let mut stream = tokio::net::TcpStream::connect(address_of(&hub.url))
        .await
        .unwrap();
    // Announces far more than it sends: a hub that reads it all never answers.
    let head = format!(
        "POST /api/sync HTTP/1.1\r\nhost: hub\r\ncontent-length: {}\r\n\r\n",
        batch * 100
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(&vec![b' '; batch + 1]).await.unwrap();
    let mut answer = [0; 12];
    let read = stream.read_exact(&mut answer);
    let read = tokio::time::timeout(Duration::from_secs(5), read).await;
    read.expect("no answer").unwrap();
    assert_eq!(&answer, b"HTTP/1.1 409");
}

/// A server that gives every request the same answer and notes what was asked.
struct Stub {
    url: String,
    asked: Arc<Mutex<Vec<(Method, String)>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Stub {
    async fn start<R>(
        address: &str,
        answer: impl Fn(&Method) -> R + Clone + Send + Sync + 'static,
    ) -> Self
    where
        R: IntoResponse + 'static,
    {
        let asked = Arc::new(Mutex::new(Vec::new()));
        let notes = asked.clone();
        let router = Router::new().fallback(async move |method: Method, uri: Uri, _: String| {
            let path = uri.path().to_owned();
            notes.lock().unwrap().push((method.clone(), path));
            // So that no connection to this server outlives it.
            ([("connection", "close")], answer(&method))
        });
        let listener = tokio::net::TcpListener::bind(address).await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        Self { url, asked, task }
    }

    fn asked(&self, method: &Method) -> usize {
        let asked = self.asked.lock().unwrap();
        asked.iter().filter(|(asked, _)| asked == method).count()
    }

    async fn stop(self) {
        self.task.abort();
        let _ = self.task.await;
    }
}

// @special: docs/topology/L1-topology#versions version-first
// @special: docs/topology/L1-topology#versions version-refusal
// @special: docs/topology/L1-topology#versions version-alone
#[tokio::test]
async fn a_hub_without_the_path_is_v03_and_nothing_is_sent_to_it() {
    for status in [StatusCode::NOT_FOUND, StatusCode::METHOD_NOT_ALLOWED] {
        let (logs, _guard) = Logs::capture();
        // The real hub issues the credential, and is what the stub becomes.
        let hub = TestHub::start().await;
        let credential = everything(&hub).await;
        let address = address_of(&hub.url);
        let dir = hub.stop().await;
        let stub = Stub::start(&address, move |_| status).await;
        let node = TestNode::start_behind(TempDir::new().unwrap(), Some(credential)).await;
        let client = node.joined("nora").await;
        set(&client, "unsent").await;
        let reason = format!(
            "version mismatch: this node runs relay {RELEASE}, its hub 0.3 or older; \
             update relay on the hub"
        );
        refused_as(&client, &reason).await;
        assert!(stub.asked(&Method::GET) > 1, "it goes on trying");
        assert_eq!(stub.asked(&Method::POST), 0);
        assert!(
            stub.asked
                .lock()
                .unwrap()
                .iter()
                .all(|(_, path)| path == "/api/exchange")
        );
        assert_eq!(logs.at_node().len(), 1, "{:?}", logs.at_node());

        stub.stop().await;
        let hub = TestHub::start_in(dir, &address).await;
        in_step(&client).await;
        eventually("sent", async || has_key(&hub.dir, "unsent")).await;
    }
}

// @special: docs/topology/L1-topology#versions version-refusal
#[tokio::test]
async fn no_other_failure_passes_for_an_old_hub() {
    for status in [
        StatusCode::FORBIDDEN,
        StatusCode::INTERNAL_SERVER_ERROR,
        StatusCode::BAD_GATEWAY,
        StatusCode::OK,
    ] {
        let stub = Stub::start("127.0.0.1:0", move |_| status).await;
        let hub = TestHub::start().await;
        let mut address = everything(&hub).await;
        address.url.clone_from(&stub.url);
        let node = TestNode::start_behind(TempDir::new().unwrap(), Some(address)).await;
        let client = node.joined("nora").await;
        eventually("asked twice", async || stub.asked(&Method::GET) > 1).await;
        let why = read(&client).await["incomplete"].clone();
        let why = why.as_str().unwrap();
        assert!(why.starts_with("the hub"), "{why}");
        assert!(!why.contains("0.3"), "{why}");
        assert_eq!(stub.asked(&Method::POST), 0);
    }
}

// @special: docs/topology/L1-topology#versions version-first
#[tokio::test]
async fn a_node_stores_nothing_from_a_hub_that_changed_after_greeting() {
    let (logs, _guard) = Logs::capture();
    let other = entry("x");
    let stub = Stub::start("127.0.0.1:0", move |method| {
        let sync = match *method {
            Method::GET => SYNC_VERSION,
            _ => SYNC_VERSION + 1,
        };
        let reply = json!({
            "hub": "h", "restart": false, "resend": false, "taken": 0, "refused": [],
            "later": null, "cas": null, "current": null, "entries": [other.clone()],
            "pos": 1, "more": false, "rev": "", "last_seen": {},
        });
        let headers = [
            (SYNC_HEADER, sync.to_string()),
            (RELEASE_HEADER, "9.0.0".into()),
        ];
        (headers, Json(reply))
    })
    .await;
    let hub = TestHub::start().await;
    let mut address = everything(&hub).await;
    address.url.clone_from(&stub.url);
    let node = TestNode::start_behind(TempDir::new().unwrap(), Some(address)).await;
    eventually("tried twice", async || stub.asked(&Method::POST) > 1).await;
    assert_eq!(entries(&node.dir), []);
    assert_eq!(logs.at_node().len(), 1, "{:?}", logs.at_node());
}

// @special: docs/interface/L1-interface#cli cli-version
#[tokio::test]
async fn every_response_of_a_node_and_a_hub_names_the_release() {
    let hub = TestHub::start().await;
    let node = TestNode::start().await;
    let client = reqwest::Client::new();
    for url in [&node.url, &hub.url] {
        for (method, path, status) in [
            (Method::GET, "/api/log?since=0", 403),
            (Method::GET, "/nothing", 404),
            (Method::PUT, "/api/gc", 405),
            (Method::GET, "/api/log", 400),
        ] {
            let request = client.request(method, format!("{url}{path}"));
            let response = request.send().await.unwrap();
            assert_eq!(response.status().as_u16(), status, "{url}{path}");
            assert_eq!(header(&response, RELEASE_HEADER), RELEASE, "{url}{path}");
        }
    }
    let foreign = client.get(&node.url).header("host", "example.com");
    let foreign = foreign.send().await.unwrap();
    assert_eq!(foreign.status().as_u16(), 403);
    assert_eq!(header(&foreign, RELEASE_HEADER), RELEASE);
    let joined = node
        .client("nora")
        .post("tools/call", json!({"name": "join", "arguments": {}}));
    let joined = joined.send().await.unwrap();
    assert_eq!(header(&joined, RELEASE_HEADER), RELEASE);
}

/// A node that names this release, or none, and agrees to everything.
async fn stub_node(release: Option<&'static str>) -> Stub {
    Stub::start("127.0.0.1:0", move |_| {
        let content = json!({"session": "s", "id": "x", "values": []});
        let body = json!({"jsonrpc": "2.0", "id": 1, "result": {"structuredContent": content}});
        let mut response = Json(body).into_response();
        if let Some(release) = release {
            let release = release.parse().unwrap();
            response.headers_mut().insert(RELEASE_HEADER, release);
        }
        response
    })
    .await
}

/// Runs the command line with job limits that let its helper give up soon after
/// the test is over.
fn relay(url: &str, args: &[&str]) -> Output {
    let limits = TempDir::new().unwrap();
    let config = limits.path().join("relay.toml");
    let jobs = "[jobs]\npublish_interval = \"50ms\"\npublish_retry = \"200ms\"\n";
    std::fs::write(&config, jobs).unwrap();
    Command::new(env!("CARGO_BIN_EXE_relay"))
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .env("RELAY_URL", url)
        .env("RELAY_STATE_DIR", limits.path())
        .env("RELAY_CONFIG", config)
        .env("RELAY_SESSION", "credential")
        .args(args)
        .output()
        .unwrap()
}

// @special: docs/interface/L1-interface#cli cli-version
#[tokio::test(flavor = "multi_thread")]
async fn a_command_warns_once_about_a_node_of_another_release_and_carries_on() {
    let same = relay(&stub_node(Some(RELEASE)).await.url, &["state", "get", "k"]);
    assert!(same.status.success(), "{same:?}");
    assert_eq!(String::from_utf8_lossy(&same.stderr), "");

    for (release, named, restart) in [
        (None, "0.3 or older", true),
        (Some("0.0.9"), "0.0.9", true),
        // Before this release as text, after it as numbers.
        (Some("0.100.0"), "0.100.0", false),
    ] {
        let node = stub_node(release).await;
        let warned = |args: &[&str]| {
            let output = relay(&node.url, args);
            let stderr = String::from_utf8(output.stderr.clone()).unwrap();
            assert_eq!(stderr.matches("relay: the node").count(), 1, "{stderr}");
            assert!(
                stderr.contains(named) && stderr.contains(RELEASE),
                "{stderr}"
            );
            assert_eq!(stderr.contains("restart the node"), restart, "{stderr}");
            output
        };
        let got = warned(&["state", "get", "k"]);
        assert!(got.status.success());
        assert_eq!(got.stdout, same.stdout);
        // Two calls, one warning.
        warned(&["run", "--kill", "job"]);
        // The helper passes it on, though the command has nothing to publish it by.
        let ran = warned(&["run", "--", "sh", "-c", "sleep 0.5; echo out"]);
        assert_eq!(ran.stdout, b"out\n");
        let started = warned(&["run", "--bg", "--", "sleep", "0.5"]);
        assert!(started.status.success());
        assert_eq!(String::from_utf8_lossy(&started.stdout).trim().len(), 8);
    }
}

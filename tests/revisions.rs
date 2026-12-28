mod common;

use common::{Client, TestNode};
use serde_json::{Value, json};

const EARLIER: [&str; 3] = ["2025-03-26", "2025-06-18", "2025-11-25"];

fn speaking(node: &TestNode, connection: &str, revision: &'static str) -> Client {
    let mut client = node.client(connection);
    client.revision = revision;
    client
}

async fn initialize(client: &Client) -> Value {
    let hello = json!({
        "protocolVersion": client.revision,
        "capabilities": {},
        "clientInfo": {"name": "test", "version": "1"},
    });
    client.rpc("initialize", hello).await["result"].clone()
}

async fn check_revision(revision: &'static str) {
    let node = TestNode::start().await;
    let nora = speaking(&node, "nora", revision);
    let server = initialize(&nora).await;
    assert_eq!(server["protocolVersion"], revision);
    let initialized = reqwest::Client::new()
        .post(&nora.url)
        .header("accept", "application/json, text/event-stream")
        .header("mcp-protocol-version", revision)
        .json(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
    assert_eq!(initialized.send().await.unwrap().status(), 202);

    nora.ok("join", json!({})).await;
    let watch =
        json!({"where": {"collection": "state", "key": {"matches": "k"}}, "mode": "stream"});
    nora.ok("watch_set", json!({"create": [watch]})).await;
    let milo = speaking(&node, "milo", revision);
    milo.ok("join", json!({})).await;
    let write = async |summary: &str| {
        let write = json!({"key": "k", "value": 1, "summary": summary});
        milo.ok("state_set", write).await;
    };
    write("first").await;
    let attached = nora.ok("session_observe", json!({})).await;
    assert_eq!(attached["_deliveries"][0]["summary"], "first");
    write("second").await;
    let waited = nora.ok("wait", json!({"timeout_ms": 5000})).await;
    assert_eq!(waited["_deliveries"][0]["summary"], "second");
}

// @special: docs/interface/L1-interface#revisions mcp-revisions
#[tokio::test]
async fn revision_2025_03_26_works() {
    check_revision("2025-03-26").await;
}

// @special: docs/interface/L1-interface#revisions mcp-revisions
#[tokio::test]
async fn revision_2025_06_18_works() {
    check_revision("2025-06-18").await;
}

// @special: docs/interface/L1-interface#revisions mcp-revisions
#[tokio::test]
async fn revision_2025_11_25_works() {
    check_revision("2025-11-25").await;
}

// @special: docs/interface/L1-interface#revisions mcp-revisions
#[tokio::test]
async fn unlisted_revisions_are_refused() {
    let node = TestNode::start().await;
    // rmcp knows this one, so only relay's own list keeps it out.
    let old = speaking(&node, "old", "2024-11-05");
    for (method, params) in [
        ("tools/list", json!({})),
        ("tools/call", json!({"name": "join", "arguments": {}})),
    ] {
        let refused = old.rpc(method, params).await;
        assert_eq!(refused["error"]["code"], -32022, "{refused}");
        assert_eq!(
            refused["error"]["data"]["supported"],
            json!(["2025-03-26", "2025-06-18", "2025-11-25", "2026-07-28"])
        );
    }
    // `initialize` answers with a revision relay does serve, as MCP requires.
    assert_eq!(initialize(&old).await["protocolVersion"], "2025-11-25");

    let unknown = speaking(&node, "new", "2099-01-01");
    let refused = unknown.post("tools/list", json!({})).send().await.unwrap();
    assert_eq!(refused.status(), 400);
    assert!(refused.text().await.unwrap().contains("Unsupported"));
}

// @special: docs/interface/L1-interface#revisions events-revision
#[tokio::test]
async fn events_on_an_earlier_revision_are_an_unavailable_method() {
    let node = TestNode::start().await;
    for revision in EARLIER {
        let client = speaking(&node, revision, revision);
        let server = initialize(&client).await;
        assert!(!server["capabilities"].to_string().contains("events"));
        client.ok("join", json!({})).await;
        for method in ["events/list", "events/poll", "events/stream"] {
            let params = json!({"name": "relay.delivery"});
            let error = client.rpc(method, params).await["error"].clone();
            assert_eq!(error["code"], -32601, "{revision} {method} {error}");
            assert_eq!(error["message"], "Events method unavailable");
        }
    }
}

// @special: docs/sessions/L1-sessions#identity credential-bind
#[tokio::test]
async fn joining_without_the_header_names_it_on_every_revision() {
    let node = TestNode::start().await;
    for revision in EARLIER.into_iter().chain(["2026-07-28"]) {
        let mut client = speaking(&node, "", revision);
        client.connection = None;
        let refused = client.call("join", json!({})).await;
        let error = refused["error"].as_str().unwrap();
        assert!(error.contains("no `Relay-Connection` header"), "{error}");
    }
}

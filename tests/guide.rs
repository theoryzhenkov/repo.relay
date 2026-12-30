mod common;

use std::path::Path;

use common::TestNode;
use relay::{
    config::Config,
    guide::{DEFAULT_FILE, FILE, SHIPPED},
    node::Node,
};
use serde_json::{Value, json};

/// What the server instructions say before relay's own.
async fn opening(client: &common::Client) -> Option<String> {
    let server = client.rpc("server/discover", json!({})).await;
    let instructions = server["result"]["instructions"].as_str().unwrap();
    let (opening, own) = instructions.split_once("relay records what").unwrap();
    assert!(!own.is_empty());
    (!opening.is_empty()).then(|| opening.trim().to_owned())
}

async fn guide(node: &TestNode, connection: &str) -> Value {
    let joined = node.client(connection).ok("join", json!({})).await;
    joined["guide"].clone()
}

fn read(dir: &Path, file: &str) -> String {
    std::fs::read_to_string(dir.join(file)).unwrap()
}

// @special: docs/sessions/L1-sessions#guide guide-join
#[tokio::test]
async fn a_new_session_gets_the_basics_and_the_path_of_the_rest() {
    let node = TestNode::start().await;
    let client = node.client("nora");
    let first = client.ok("join", json!({})).await;
    let basics = first["guide"]["basics"].as_str().unwrap();
    assert!(SHIPPED.starts_with(basics));
    assert!(!basics.contains("\n## "));
    let path = Path::new(first["guide"]["path"].as_str().unwrap());
    assert!(path.is_absolute());
    assert_eq!(std::fs::read_to_string(path).unwrap(), SHIPPED);

    let update = client.ok("join", json!({"summary": "parser"})).await;
    assert!(update.get("guide").is_none(), "{update}");
    let resume = json!({"credential": first["credential"]});
    let resumed = node.client("later").ok("join", resume).await;
    assert!(resumed.get("guide").is_none(), "{resumed}");
}

// @special: docs/sessions/L1-sessions#guide guide-file
// @special: docs/sessions/L1-sessions#guide guide-opening
// @special: docs/sessions/L1-sessions#guide guide-shipped
#[tokio::test]
async fn an_edit_counts_at_once_and_survives_a_restart() {
    let node = TestNode::start().await;
    let file = node.dir.path().join(FILE);
    std::fs::write(&file, "Our rules.\n\n## More\nDetails.").unwrap();
    assert_eq!(guide(&node, "a").await["basics"], "Our rules.");
    let opens = opening(&node.client("a")).await;
    assert_eq!(opens.as_deref(), Some("Our rules."));

    let node = node.restart().await;
    assert_eq!(guide(&node, "b").await["basics"], "Our rules.");
    assert_eq!(read(node.dir.path(), DEFAULT_FILE), SHIPPED);

    std::fs::remove_file(&file).unwrap();
    let node = node.restart().await;
    assert_eq!(read(node.dir.path(), FILE), SHIPPED);
}

// @special: docs/sessions/L1-sessions#guide guide-shipped
#[tokio::test]
async fn an_unedited_guide_follows_the_release() {
    let node = TestNode::start().await;
    for file in [FILE, DEFAULT_FILE] {
        std::fs::write(node.dir.path().join(file), "An older default.").unwrap();
    }
    let node = node.restart().await;
    for file in [FILE, DEFAULT_FILE] {
        assert_eq!(read(node.dir.path(), file), SHIPPED);
    }
}

// @special: docs/sessions/L1-sessions#guide guide-off
// @special: docs/sessions/L1-sessions#guide guide-optional
#[tokio::test]
async fn an_empty_or_unreadable_guide_is_left_out() {
    let node = TestNode::start().await;
    let file = node.dir.path().join(FILE);
    std::fs::write(&file, "\n").unwrap();
    assert_eq!(guide(&node, "a").await, Value::Null);
    std::fs::remove_file(&file).unwrap();
    assert_eq!(guide(&node, "b").await, Value::Null);
}

// @special: docs/sessions/L1-sessions#guide guide-off
#[tokio::test]
async fn a_node_with_the_guide_off_writes_and_returns_none() {
    let dir = tempfile::TempDir::new().unwrap();
    let config = Config::with_overrides("[guide]\nenabled = false").unwrap();
    let address = "127.0.0.1:0".parse().unwrap();
    let node = Node::bind(address, dir.path(), config, None).await.unwrap();
    let url = format!("http://{}/mcp", node.address().unwrap());
    let serving = tokio::spawn(node.serve());
    let client = common::Client {
        url,
        token: read(dir.path(), "token"),
        connection: Some("nora".into()),
        revision: "2026-07-28",
    };
    let joined = client.ok("join", json!({})).await;
    assert!(joined.get("guide").is_none(), "{joined}");
    assert_eq!(opening(&client).await, None);
    for file in [FILE, DEFAULT_FILE] {
        assert!(!dir.path().join(file).exists());
    }
    serving.abort();
}

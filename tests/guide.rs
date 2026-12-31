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

/// A node with this configuration, and a client of it that has not joined.
async fn configured(
    dir: &Path,
    config: &str,
) -> anyhow::Result<(common::Client, tokio::task::JoinHandle<anyhow::Result<()>>)> {
    let config = Config::with_overrides(config)?;
    let node = Node::bind("127.0.0.1:0".parse()?, dir, config, None).await?;
    let url = format!("http://{}/mcp", node.address()?);
    let serving = tokio::spawn(node.serve());
    let client = common::Client {
        url,
        token: read(dir, "token"),
        connection: Some("nora".into()),
        revision: "2026-07-28",
    };
    Ok((client, serving))
}

// @special: docs/sessions/L1-sessions#guide guide-custom
#[tokio::test]
async fn a_named_file_replaces_the_guide_and_is_only_read() {
    let dir = tempfile::TempDir::new().unwrap();
    let elsewhere = tempfile::TempDir::new().unwrap();
    // Through a link, as tools that swap whole directories publish files.
    let (first, second) = (elsewhere.path().join("1"), elsewhere.path().join("2"));
    for (version, text) in [(&first, "Ours."), (&second, "Ours, revised.")] {
        std::fs::create_dir(version).unwrap();
        std::fs::write(version.join("relay.md"), text).unwrap();
    }
    let current = elsewhere.path().join("current");
    std::os::unix::fs::symlink(&first, &current).unwrap();
    let file = current.join("relay.md");

    let config = format!("[guide]\nfile = {:?}", file.to_str().unwrap());
    let (client, serving) = configured(dir.path(), &config).await.unwrap();
    let joined = client.ok("join", json!({})).await;
    assert_eq!(joined["guide"]["basics"], "Ours.");
    assert_eq!(joined["guide"]["path"], json!(file.to_str().unwrap()));
    assert_eq!(opening(&client).await.as_deref(), Some("Ours."));
    assert_eq!(read(dir.path(), FILE), SHIPPED);

    std::fs::remove_file(&current).unwrap();
    std::os::unix::fs::symlink(&second, &current).unwrap();
    assert_eq!(opening(&client).await.as_deref(), Some("Ours, revised."));

    // A missing file is no guide, and relay does not make one up.
    std::fs::remove_file(&current).unwrap();
    assert_eq!(opening(&client).await, None);
    assert!(!file.exists());
    serving.abort();
}

// @special: docs/sessions/L1-sessions#guide guide-custom
#[tokio::test]
async fn a_relative_guide_path_stops_the_node() {
    let dir = tempfile::TempDir::new().unwrap();
    let config = Config::with_overrides("[guide]\nfile = \"guide.md\"").unwrap();
    let address = "127.0.0.1:0".parse().unwrap();
    let error = Node::bind(address, dir.path(), config, None).await.err();
    let error = format!("{:#}", error.expect("the node must not start"));
    assert!(error.contains("guide.file"), "{error}");
    assert_eq!(
        relay::guide::named("~/a").unwrap().unwrap(),
        Path::new(&std::env::var_os("HOME").unwrap()).join("a")
    );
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

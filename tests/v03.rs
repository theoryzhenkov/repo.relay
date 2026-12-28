//! A mesh of this release and the released v0.3.0. Run with `--ignored` and
//! `RELAY_V03` naming that release's binary.

mod common;

use std::{
    path::Path,
    process::{Child, Command, Output, Stdio},
    time::Duration,
};

use common::{TestHub, TestNode};
use relay::{node::HubAddress, version::RELEASE};
use serde_json::{Value, json};
use tempfile::TempDir;

fn v03() -> Command {
    let binary = std::env::var_os("RELAY_V03")
        .expect("set RELAY_V03 to the binary of relay v0.3.0 to run these tests");
    let mut command = Command::new(binary);
    command
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap());
    command
}

/// A running v0.3.0 node or hub.
struct Server {
    child: Child,
    url: String,
    log: tempfile::NamedTempFile,
}

impl Server {
    async fn start(mut command: Command) -> Self {
        let log = tempfile::NamedTempFile::new().unwrap();
        let child = command
            .stderr(Stdio::from(log.reopen().unwrap()))
            .spawn()
            .unwrap();
        let mut server = Self {
            child,
            url: String::new(),
            log,
        };
        eventually("listening", async || {
            let text = server.log();
            let url = text.split_whitespace().find(|w| w.starts_with("http://"));
            server.url = url.unwrap_or_default().trim_end_matches("/mcp").to_owned();
            text.contains('\n')
        })
        .await;
        server
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.log.path()).unwrap()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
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

/// The keys in a server's change log, from its operator endpoint.
async fn keys(url: &str, dir: &Path) -> Vec<String> {
    let token = std::fs::read_to_string(dir.join("token")).unwrap();
    let request = reqwest::Client::new()
        .get(format!("{url}/api/log?since=0"))
        .bearer_auth(token);
    let log: Value = request.send().await.unwrap().json().await.unwrap();
    let entries = log["entries"].as_array().unwrap().iter();
    entries
        .map(|entry| entry["key"].as_str().unwrap().to_owned())
        .collect()
}

async fn mint(url: &str, dir: &Path) -> String {
    let token = std::fs::read_to_string(dir.join("token")).unwrap();
    let request = reqwest::Client::new()
        .post(format!("{url}/api/node"))
        .bearer_auth(token)
        .json(&json!({"read": [".*"], "write": [".*"]}));
    let minted: Value = request.send().await.unwrap().json().await.unwrap();
    minted["credential"].as_str().unwrap().to_owned()
}

// @special: docs/topology/L1-topology#versions version-first
// @special: docs/topology/L1-topology#versions version-refusal
// @special: docs/topology/L1-topology#versions version-alone
#[ignore = "needs RELAY_V03"]
#[tokio::test(flavor = "multi_thread")]
async fn a_node_with_a_v03_hub_works_alone_until_the_hub_is_updated() {
    let hub_dir = TempDir::new().unwrap();
    let mut command = v03();
    command
        .args(["hub", "--bind", "127.0.0.1:0", "--state-dir"])
        .arg(hub_dir.path());
    let old = Server::start(command).await;
    let address = old.url.replace("http://", "");
    let credential = HubAddress {
        url: old.url.clone(),
        credential: mint(&old.url, hub_dir.path()).await,
    };
    let node = TestNode::start_behind(TempDir::new().unwrap(), Some(credential)).await;
    let client = node.joined("nora").await;
    let write = json!({"key": "unsent", "value": 1, "summary": "s"});
    client.ok("state_set", write).await;
    let read = async || client.ok("state_observe", json!({})).await;
    let reason = format!(
        "version mismatch: this node runs relay {RELEASE}, its hub 0.3 or older; \
         update relay on the hub"
    );
    eventually("told", async || read().await["incomplete"] == reason).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(keys(&old.url, hub_dir.path()).await, [""; 0]);
    let own = keys(&node.url, node.dir.path()).await;
    assert_eq!(own.len(), 3, "join, its own handle, the write: {own:?}");

    drop(old);
    let hub = TestHub::start_in(hub_dir, &address).await;
    // The new hub's store is new, so it does not know the node's credential.
    eventually("the version no longer in the way", async || {
        let why = read().await["incomplete"].clone();
        why.as_str()
            .is_some_and(|why| why.contains("unknown node credential") && why.contains("mint"))
    })
    .await;
    assert_eq!(keys(&hub.url, hub.dir.path()).await, [""; 0]);

    let credential = HubAddress {
        url: hub.url.clone(),
        credential: mint(&hub.url, hub.dir.path()).await,
    };
    let (_, dir) = node.stop().await;
    let _node = TestNode::start_behind(dir, Some(credential)).await;
    eventually("sent", async || {
        keys(&hub.url, hub.dir.path())
            .await
            .contains(&"unsent".into())
    })
    .await;
}

// @special: docs/topology/L1-topology#versions version-old-node
// @special: docs/topology/L1-topology#versions version-first
// @special: docs/topology/L1-topology#versions version-alone
// @special: docs/interface/L1-interface#cli cli-version
#[ignore = "needs RELAY_V03"]
#[tokio::test(flavor = "multi_thread")]
async fn a_v03_node_logs_the_refusal_and_comes_back_once_updated() {
    let hub = TestHub::start().await;
    let credential = mint(&hub.url, hub.dir.path()).await;
    let dir = TempDir::new().unwrap();
    let mut command = v03();
    command
        .args(["node", "--bind", "127.0.0.1:0", "--hub", &hub.url])
        .arg("--state-dir")
        .arg(dir.path())
        .env("RELAY_NODE_CREDENTIAL", &credential);
    let old = Server::start(command).await;
    let cli = |mut command: Command, session: &str, args: &[&str]| -> Output {
        command
            .env("RELAY_URL", &old.url)
            .env("RELAY_STATE_DIR", dir.path())
            .env("RELAY_SESSION", session)
            .args(args)
            .output()
            .unwrap()
    };
    let mut join = v03();
    join.env("RELAY_URL", &old.url)
        .env("RELAY_STATE_DIR", dir.path())
        .arg("join");
    let joined: Value = serde_json::from_slice(&join.output().unwrap().stdout).unwrap();
    let session = joined["credential"].as_str().unwrap();
    let set = ["state", "set", "unsent", "1", "--summary", "s"];
    assert!(cli(v03(), session, &set).status.success());

    let line = format!(
        "out of step with the hub: the hub answered 409 Conflict: version mismatch: \
         this node runs relay 0.3 or older, its hub {RELEASE}; update relay on this node"
    );
    eventually("logged", async || old.log().contains(&line)).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(old.log().matches("out of step").count(), 1, "{}", old.log());
    assert_eq!(keys(&hub.url, hub.dir.path()).await, [""; 0]);
    assert_eq!(keys(&old.url, dir.path()).await.len(), 3);

    // The command line of this release says which node it talks to. It carries
    // on, with a command whose arguments both releases take.
    let new = Command::new(env!("CARGO_BIN_EXE_relay"));
    let got = cli(new, session, &["sessions"]);
    let warned = String::from_utf8_lossy(&got.stderr);
    assert!(got.status.success(), "{got:?}");
    assert!(
        warned.contains("0.3 or older") && warned.contains("restart the node"),
        "{warned}"
    );

    drop(old);
    let credential = HubAddress {
        url: hub.url.clone(),
        credential,
    };
    let node = TestNode::start_behind(dir, Some(credential)).await;
    let client = node.joined("nora").await;
    let write = json!({"key": "after", "value": 1, "summary": "s"});
    client.ok("state_set", write).await;
    eventually("sent", async || {
        keys(&hub.url, hub.dir.path())
            .await
            .contains(&"after".into())
    })
    .await;
}

// @special: docs/topology/L1-topology#versions version-old-node
#[ignore = "needs RELAY_V03"]
#[tokio::test(flavor = "multi_thread")]
async fn a_v03_node_the_hub_does_not_know_logs_the_mismatch() {
    // Another hub's credential is what a v0.3 node has once its hub moved on.
    let (hub, other) = (TestHub::start().await, TestHub::start().await);
    let credential = mint(&other.url, other.dir.path()).await;
    let dir = TempDir::new().unwrap();
    let mut command = v03();
    command
        .args(["node", "--bind", "127.0.0.1:0", "--hub", &hub.url])
        .arg("--state-dir")
        .arg(dir.path())
        .env("RELAY_NODE_CREDENTIAL", &credential);
    let old = Server::start(command).await;
    let line = format!(
        "out of step with the hub: the hub answered 409 Conflict: version mismatch: \
         this node runs relay 0.3 or older, its hub {RELEASE}; update relay on this node, \
         and give it a new credential from the hub"
    );
    eventually("logged", async || old.log().contains(&line)).await;
    assert_eq!(keys(&hub.url, hub.dir.path()).await, [""; 0]);
}

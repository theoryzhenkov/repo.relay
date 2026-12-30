//! `relay mcp` as a harness sees it: the compiled binary on stdin and stdout.

mod common;

use std::{process::Stdio, time::Duration};

use common::TestNode;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    process::{Child, ChildStdin, ChildStdout, Command},
};

const MODERN: &str = "2026-07-28";

struct Harness {
    child: Child,
    stdin: ChildStdin,
    lines: Lines<BufReader<ChildStdout>>,
    next_id: u64,
    /// Whether to name the revision in each message, as 2026-07-28 has it.
    modern: bool,
}

impl Harness {
    fn start(url: &str, state_dir: &std::path::Path) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_relay"))
            .args(["--url", url, "--state-dir"])
            .arg(state_dir)
            .arg("mcp")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        Self {
            stdin: child.stdin.take().unwrap(),
            lines: BufReader::new(child.stdout.take().unwrap()).lines(),
            child,
            next_id: 0,
            modern: true,
        }
    }

    fn of(node: &TestNode) -> Self {
        Self::start(&node.url, node.dir.path())
    }

    async fn write(&mut self, message: Value) {
        let line = format!("{message}\n");
        self.stdin.write_all(line.as_bytes()).await.unwrap();
    }

    async fn send(&mut self, method: &str, mut params: Value) -> u64 {
        if self.modern {
            params["_meta"] = json!({
                "io.modelcontextprotocol/protocolVersion": MODERN,
                "io.modelcontextprotocol/clientInfo": {"name": "test", "version": "1"},
                "io.modelcontextprotocol/clientCapabilities": {},
            });
        }
        self.next_id += 1;
        let id = self.next_id;
        self.write(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
            .await;
        id
    }

    /// The next message that satisfies `wanted`, skipping others.
    async fn until(&mut self, wanted: impl Fn(&Value) -> bool) -> Value {
        let read = async {
            loop {
                let line = self.lines.next_line().await.unwrap().expect("still open");
                let message: Value = serde_json::from_str(&line).unwrap();
                if wanted(&message) {
                    return message;
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(10), read)
            .await
            .expect("no such message")
    }

    async fn rpc(&mut self, method: &str, params: Value) -> Value {
        let id = self.send(method, params).await;
        self.until(|message| message["id"] == id).await
    }

    async fn ok(&mut self, tool: &str, args: Value) -> Value {
        let params = json!({"name": tool, "arguments": args});
        let answer = self.rpc("tools/call", params).await;
        assert_eq!(answer["result"]["isError"], false, "{tool}: {answer}");
        answer["result"]["structuredContent"].clone()
    }
}

// @special: docs/interface/L1-interface#bridge bridge-connection
#[tokio::test]
async fn each_bridge_is_one_session_of_its_own() {
    let node = TestNode::start().await;
    let (mut nora, mut milo) = (Harness::of(&node), Harness::of(&node));
    let first = nora.ok("join", json!({"summary": "nora"})).await;
    let other = milo.ok("join", json!({"summary": "milo"})).await;
    assert_ne!(first["session"], other["session"]);
    let again = nora.ok("join", json!({"summary": "still nora"})).await;
    assert_eq!(again["session"], first["session"]);
}

// @special: docs/interface/L1-interface#bridge bridge-pass
#[tokio::test]
async fn a_client_of_an_earlier_revision_can_initialize_and_call() {
    let node = TestNode::start().await;
    let mut nora = Harness::of(&node);
    nora.modern = false;
    let hello = json!({
        "protocolVersion": "2025-06-18", "capabilities": {},
        "clientInfo": {"name": "test", "version": "1"},
    });
    let answer = nora.rpc("initialize", hello).await;
    assert_eq!(
        answer["result"]["protocolVersion"], "2025-06-18",
        "{answer}"
    );
    let instructions = answer["result"]["instructions"].as_str().unwrap();
    assert!(instructions.starts_with("Join relay before"));
    nora.write(json!({"jsonrpc": "2.0", "method": "notifications/initialized"}))
        .await;
    let tools = nora.rpc("tools/list", json!({})).await;
    assert_eq!(tools["result"]["tools"].as_array().unwrap().len(), 12);
    nora.ok("join", json!({})).await;
}

// @special: docs/interface/L1-interface#bridge bridge-events
#[tokio::test]
async fn events_arrive_while_calls_go_on_until_cancelled() {
    let node = TestNode::start().await;
    let mut nora = Harness::of(&node);
    let events = json!({"name": "relay.delivery"});
    let early = nora.rpc("events/stream", events.clone()).await;
    assert_eq!(early["error"]["data"]["reason"], "not_joined", "{early}");

    nora.ok("join", json!({})).await;
    let watch = json!({"create": [{"where": {"collection": "inbox", "key": "@nora"}}]});
    nora.ok("watch_set", watch).await;
    let stream = nora.send("events/stream", events).await;
    nora.until(|it| it["method"] == "notifications/events/active")
        .await;

    let milo = node.joined("milo").await;
    let send = |text: &str| json!({"targets": ["@nora"], "content": text});
    milo.ok("message_send", send("review?")).await;
    let event = nora
        .until(|it| it["method"] == "notifications/events/event")
        .await;
    assert_eq!(event["params"]["data"]["summary"], "review?");
    // The open stream holds up nothing else.
    nora.ok("session_observe", json!({})).await;

    nora.write(json!({
        "jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": stream},
    }))
    .await;
    // Once the stream has gone, a delivery comes with the next call instead.
    tokio::time::sleep(Duration::from_secs(2)).await;
    milo.ok("message_send", send("still there?")).await;
    let next = nora.ok("session_observe", json!({})).await;
    assert_eq!(next["_deliveries"][0]["summary"], "still there?", "{next}");
}

// @special: docs/interface/L1-interface#bridge bridge-unreachable
#[tokio::test]
async fn a_missing_node_is_an_answer_and_not_the_end() {
    let node = TestNode::start().await;
    let mut nora = Harness::of(&node);
    let first = nora.ok("join", json!({})).await;
    let stream = nora
        .send("events/stream", json!({"name": "relay.delivery"}))
        .await;
    nora.until(|it| it["method"] == "notifications/events/active")
        .await;

    let stopped = node.stop().await;
    let mut failed = nora.rpc("tools/list", json!({})).await;
    // Connections of the stopped server may live a little longer.
    for _ in 0..50 {
        if failed.get("error").is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        failed = nora.rpc("tools/list", json!({})).await;
    }
    let _ = stream;
    let error = failed["error"]["message"].as_str().unwrap_or_default();
    assert!(error.contains("relay node"), "{failed}");

    let _node = TestNode::start_again(stopped).await;
    let again = nora.ok("join", json!({})).await;
    assert_eq!(again["session"], first["session"]);
}

// @special: docs/interface/L1-interface#bridge bridge-pass
#[tokio::test]
async fn it_ends_with_its_harness_and_survives_a_bad_line() {
    let node = TestNode::start().await;
    let mut nora = Harness::of(&node);
    nora.stdin.write_all(b"not json\n\n").await.unwrap();
    let error = nora.until(|it| it.get("error").is_some()).await;
    assert_eq!(error["error"]["code"], -32700);
    nora.ok("join", json!({})).await;

    let Harness {
        mut child, stdin, ..
    } = nora;
    drop(stdin);
    let ended = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;
    assert!(ended.expect("still running").unwrap().success());
}

mod common;

use std::process::Command;

use common::{TestNode, mesh::Mesh};
use serde_json::{Value, json};

// spec: docs/interface/L1-interface#tools-set
// spec: docs/interface/L1-interface#tools-neutral
// spec: docs/security/L1-security#sec-no-config
#[tokio::test]
async fn the_node_offers_twelve_tools_that_prescribe_nothing() {
    let node = TestNode::start().await;
    let client = node.client("nora");
    let listed = client.rpc("tools/list", json!({})).await;
    let tools = listed["result"]["tools"].as_array().unwrap();
    let names: Vec<_> = tools
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "join",
            "leave",
            "session_observe",
            "hold_set",
            "hold_observe",
            "state_set",
            "state_observe",
            "message_send",
            "message_observe",
            "watch_set",
            "watch_observe",
            "wait"
        ]
    );
    let server = client.rpc("server/discover", json!({})).await;
    let text = format!("{listed}{}", server["result"]["instructions"]).to_lowercase();
    assert!(text.contains("call `join` first"));
    // Conventions belong to the agents, not to these texts.
    for convention in [
        "@",
        "path:",
        "dir:",
        "task:",
        "should",
        "always",
        "please",
        "coordinat",
    ] {
        assert!(!text.contains(convention), "{convention}");
    }
}

// spec: docs/interface/L1-interface#tools-pos
// spec: docs/state/L1-state#state-read-pos
#[tokio::test]
async fn every_read_returns_the_position_it_reflects() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    for (tool, args) in [
        ("session_observe", json!({})),
        ("hold_observe", json!({})),
        ("state_observe", json!({"prefix": ""})),
        ("message_observe", json!({"handle": "a"})),
        ("watch_observe", json!({})),
        ("wait", json!({"timeout_ms": 0})),
    ] {
        mesh.set("milo", "k", json!(tool)).await;
        let read = mesh.ok("milo", tool, args).await;
        assert_eq!(read["pos"], mesh.head(), "{tool}");
    }
}

// spec: docs/interface/L1-interface#events-modes
#[tokio::test]
async fn the_node_advertises_one_event_type_over_poll_and_push() {
    let node = TestNode::start().await;
    let client = node.client("nora");
    let server = client.rpc("server/discover", json!({})).await;
    let capabilities = server["result"]["capabilities"].to_string();
    assert!(
        capabilities.contains("io.modelcontextprotocol/events"),
        "{server}"
    );
    let listed = client.rpc("events/list", json!({})).await;
    let events = listed["result"]["events"].as_array().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["name"], "relay.delivery");
    assert_eq!(events[0]["delivery"], json!(["poll", "push"]));
}

// spec: docs/interface/L1-interface#channel-keep
#[tokio::test]
async fn a_request_can_leave_deliveries_for_another_channel() {
    let node = TestNode::start().await;
    let nora = node.joined("nora").await;
    let milo = node.joined("milo").await;
    let watch = json!({"collection": "state", "pattern": "k", "mode": "stream"});
    nora.ok("watch_set", json!({"create": [watch]})).await;
    let set = json!({"key": "k", "value": 1, "summary": "news"});
    milo.ok("state_set", set).await;
    let keeping = async |tool: &str, args: Value| {
        let call = json!({"name": tool, "arguments": args});
        let request = nora.post("tools/call", call);
        let request = request.header("relay-deliveries", "keep");
        let response: Value = request.send().await.unwrap().json().await.unwrap();
        response["result"]["structuredContent"].clone()
    };
    let kept = keeping("state_observe", json!({"key": "k"})).await;
    assert_eq!(kept["values"][0]["value"], 1, "{kept}");
    assert_eq!(kept.get("_deliveries"), None);
    let waited = keeping("wait", json!({"timeout_ms": 0})).await;
    assert_eq!(waited["_deliveries"][0]["summary"], "news", "{waited}");
}

async fn poll(client: &common::Client, cursor: Value) -> Value {
    let mut params = json!({"name": "relay.delivery"});
    if !cursor.is_null() {
        params["cursor"] = cursor;
    }
    let response = client.rpc("events/poll", params).await;
    assert_eq!(response.get("error"), None);
    response["result"].clone()
}

// spec: docs/interface/L1-interface#events-truncated
#[tokio::test]
async fn an_unusable_cursor_is_answered_with_truncated_and_a_fresh_one() {
    let node = TestNode::start().await;
    let nora = node.joined("nora").await;
    let milo = node.joined("milo").await;
    let watch = json!({"collection": "state", "pattern": "k", "mode": "stream"});
    nora.ok("watch_set", json!({"create": [watch]})).await;
    for cursor in ["999", "garbage"] {
        let page = poll(&nora, json!(cursor)).await;
        assert_eq!(page["truncated"], true, "{page}");
        let set = json!({"key": "k", "value": 1, "summary": cursor});
        milo.ok("state_set", set).await;
        let next = poll(&nora, page["cursor"].clone()).await;
        // Everything retained is replayed, so the new change comes last.
        let events = next["events"].as_array().unwrap();
        assert_eq!(events.last().unwrap()["data"]["summary"], cursor);
        assert_ne!(next["truncated"], true);
    }
}

#[tokio::test]
async fn a_stream_ends_when_its_session_leaves() {
    let node = TestNode::start().await;
    let nora = node.joined("nora").await;
    let mut frames = nora.stream(None).await;
    frames.next("notifications/events/active").await;
    nora.ok("leave", json!({})).await;
    let ended = frames.next("notifications/events/terminated").await;
    assert_eq!(ended["error"]["data"]["reason"], "not_joined", "{ended}");
}

// spec: docs/topology/L1-topology#version-store
// spec: docs/topology/L1-topology#version-token
#[tokio::test]
async fn a_new_store_leaves_an_earlier_one_alone_and_keeps_the_token() {
    let dir = tempfile::TempDir::new().unwrap();
    std::fs::write(dir.path().join("relay.db"), "old").unwrap();
    std::fs::write(dir.path().join("token"), "known-to-clients\n").unwrap();
    let node = TestNode::start_in(dir).await;
    assert_eq!(node.token, "known-to-clients\n");
    let mut nora = node.client("nora");
    nora.token = "known-to-clients".into();
    let joined = nora.ok("join", json!({})).await;

    let node = node.restart().await;
    let old = std::fs::read_to_string(node.dir.path().join("relay.db")).unwrap();
    assert_eq!(old, "old");
    nora.url = format!("{}/mcp", node.url);
    let again = nora.ok("join", json!({})).await;
    assert_eq!(again["session"], joined["session"]);
}

// spec: docs/topology/L1-topology#node-loopback
#[tokio::test]
async fn a_loopback_node_refuses_web_pages_and_foreign_hosts() {
    let node = TestNode::start().await;
    let status = async |name: &str, value: &str| {
        let client = node.client("nora");
        let request = client.post("tools/list", json!({})).header(name, value);
        request.send().await.unwrap().status().as_u16()
    };
    assert_eq!(status("origin", "https://example.com").await, 403);
    assert_eq!(status("origin", "null").await, 403);
    assert_eq!(status("host", "example.com").await, 403);
    assert_eq!(status("host", "127.0.0.1.example.com").await, 403);
    assert_eq!(status("host", "localhost:1").await, 200);
    assert_eq!(status("origin", &node.url).await, 200);
}

// spec: docs/security/L1-security#sec-no-exec
// spec: docs/subscriptions/L1-subscriptions#queue-no-wake
// spec: docs/jobs/L1-jobs#run-child
// spec: docs/jobs/L1-jobs#run-optional
#[test]
fn the_node_has_no_code_that_starts_processes_or_calls_out() {
    let mut files = vec![std::path::PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/src"
    ))];
    while let Some(path) = files.pop() {
        if path.is_dir() {
            files.extend(
                std::fs::read_dir(path)
                    .unwrap()
                    .map(|entry| entry.unwrap().path()),
            );
        } else if ![
            "src/main.rs",
            "src/cli.rs",
            "src/cli/run.rs",
            "src/cli/process.rs",
            "src/cli/publish.rs",
        ]
        .iter()
        .any(|client| path.ends_with(client))
        {
            let source = std::fs::read_to_string(&path).unwrap();
            // Without `jobs/` the node cannot tell a job from any other state.
            for word in ["process::", "libc", "reqwest", "TcpStream", "jobs/"] {
                // A node calls its hub, whose address only the operator sets.
                if word == "reqwest" && path.ends_with("link.rs") {
                    assert_eq!(source.matches("reqwest::Client::builder").count(), 1);
                    assert_eq!(source.matches(".post(&self.url)").count(), 1);
                    continue;
                }
                assert!(!source.contains(word), "{word} in {}", path.display());
            }
        }
    }
}

fn relay(node: &TestNode, session: Option<&str>, args: &[&str]) -> (bool, Value, String) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_relay"));
    command
        .env_clear()
        .env("RELAY_URL", &node.url)
        .env("RELAY_STATE_DIR", node.dir.path())
        .args(args);
    if let Some(session) = session {
        command.env("RELAY_SESSION", session);
    }
    let output = command.output().unwrap();
    (
        output.status.success(),
        serde_json::from_slice(&output.stdout).unwrap_or_default(),
        String::from_utf8(output.stderr).unwrap(),
    )
}

// spec: docs/interface/L1-interface#channel-cli
// spec: docs/topology/L1-topology#node-alone
#[tokio::test(flavor = "multi_thread")]
async fn the_cli_acts_as_its_session_and_prints_deliveries_to_stderr() {
    let node = TestNode::start().await;
    let run = |session: Option<&str>, args: &[&str]| {
        let (ok, output, stderr) = relay(&node, session, args);
        assert!(ok, "{args:?}: {stderr}");
        (output, stderr)
    };
    let join = |name| {
        let (joined, _) = run(None, &["join", "--summary", name]);
        joined["credential"].as_str().unwrap().to_owned()
    };
    let (nora, milo) = (join("nora"), join("milo"));
    let (nora, milo) = (Some(nora.as_str()), Some(milo.as_str()));

    run(nora, &["hold", "take", "@nora", "--context", "my name"]);
    run(
        nora,
        &[
            "watch", "add", "inbox", "@nora", "--mode", "stream", "--where", "kind=ask",
        ],
    );
    let ask = [
        "send",
        "--to",
        "@nora",
        "--kind",
        "ask",
        "--summary",
        "review?",
        "the body",
    ];
    let (sent, _) = run(milo, &ask);
    assert_eq!(sent["targets"][0]["status"], "watched");

    let (holds, stderr) = run(nora, &["hold", "list", "--pattern", "@.*"]);
    assert_eq!(holds["holds"].as_array().unwrap().len(), 1);
    assert_eq!(holds.get("_deliveries"), None);
    let delivery: Value = serde_json::from_str(stderr.trim()).unwrap();
    assert_eq!(delivery["summary"], "review?");
    let (inbox, stderr) = run(nora, &["messages", "--handle", "@nora"]);
    assert_eq!(inbox["messages"][0]["body"], "the body");
    assert_eq!(stderr, "");

    run(
        milo,
        &[
            "state",
            "set",
            "k",
            "{\"a\":1}",
            "--summary",
            "s",
            "--expected-rev",
            "",
        ],
    );
    let (read, _) = run(nora, &["state", "get", "k"]);
    assert_eq!(read["values"][0]["value"], json!({"a": 1}));
    let (ok, _, stderr) = relay(
        &node,
        milo,
        &[
            "state",
            "delete",
            "k",
            "--summary",
            "s",
            "--expected-rev",
            "x",
        ],
    );
    assert!(!ok && stderr.contains("nothing was written"), "{stderr}");
    let (waited, _) = run(nora, &["wait", "--timeout", "1ms"]);
    assert_eq!(waited["timed_out"], true);

    let (minted, _) = run(None, &["token", "mint", "--read", "state/.*"]);
    let token = minted["token"].as_str().unwrap();
    let (log, _) = run(None, &["log", "--since", "0", "--token", token]);
    let entries = log["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1, "{log}");
    let id = minted["id"].as_str().unwrap();
    let (tokens, _) = run(None, &["token", "list"]);
    assert_eq!(tokens["tokens"][1]["id"], id, "{tokens}");
    let (revoked, _) = run(None, &["token", "revoke", id]);
    assert_eq!(revoked, json!({"revoked": [id], "ended": []}));
    let (ok, _, stderr) = relay(&node, None, &["log", "--since", "0", "--token", token]);
    assert!(!ok && stderr.contains("this token was revoked"), "{stderr}");
    run(None, &["gc"]);
    run(nora, &["leave"]);
    let (ok, _, stderr) = relay(&node, nora, &["sessions"]);
    assert!(!ok && stderr.contains("not joined"), "{stderr}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_cli_lists_sessions_and_shows_one_with_its_holds() {
    let node = TestNode::start().await;
    let run = |session: Option<&str>, args: &[&str]| {
        let (ok, output, stderr) = relay(&node, session, args);
        assert!(ok, "{args:?}: {stderr}");
        output
    };
    let nora = run(None, &["join", "--summary", "nora"]);
    let milo = run(None, &["join", "--summary", "milo"]);
    let id = |joined: &Value| joined["session"].as_str().unwrap().to_owned();
    let secret = nora["credential"].as_str().unwrap();

    let all = run(Some(secret), &["sessions"]);
    let listed: Vec<_> = all["sessions"].as_array().unwrap().iter().map(id).collect();
    assert_eq!(listed, [id(&nora), id(&milo)]);
    let one = run(Some(secret), &["sessions", &id(&milo)]);
    assert_eq!(one["sessions"][0]["summary"], "milo", "{one}");
    let own = format!("session:{}", id(&milo));
    assert_eq!(one["sessions"][0]["holds"][0]["pattern"], json!(own));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_cli_releases_breaks_and_cancels() {
    let node = TestNode::start().await;
    let run = |session: &str, args: &[&str]| {
        let (ok, output, stderr) = relay(&node, Some(session), args);
        assert!(ok, "{args:?}: {stderr}");
        output
    };
    let join = || {
        let (ok, joined, stderr) = relay(&node, None, &["join"]);
        assert!(ok, "{stderr}");
        let text = |name: &str| joined[name].as_str().unwrap().to_owned();
        (text("credential"), text("session"))
    };
    let ((nora, nora_id), (milo, _)) = (join(), join());

    run(&nora, &["hold", "take", "a", "--context", "c"]);
    run(&nora, &["hold", "take", "b", "--context", "c"]);
    let released = run(&nora, &["hold", "release", "a"]);
    assert_eq!(released["released"], json!(["a"]));
    let broken = run(&milo, &["hold", "break", &nora_id, "b"]);
    assert_eq!(broken["broken"][0]["pattern"], "b");
    let left = run(&milo, &["hold", "list", "--holder", &nora_id]);
    assert_eq!(left["holds"].as_array().unwrap().len(), 1, "{left}");

    run(&nora, &["state", "set", "k/1", "text", "--summary", "s"]);
    let listed = run(&milo, &["state", "list", "k/"]);
    assert_eq!(listed["values"][0]["value"], "text");
    run(&nora, &["state", "delete", "k/1", "--summary", "s"]);
    let listed = run(&milo, &["state", "list", "k/"]);
    assert_eq!(listed["values"], json!([]));

    let watch = ["watch", "add", "state", "k", "--mode", "stream"];
    let created = run(&nora, &watch)["created"][0].clone();
    let watches = run(&nora, &["watch", "list"]);
    assert_eq!(watches["watches"].as_array().unwrap().len(), 1, "{watches}");
    let canceled = run(&nora, &["watch", "cancel", created.as_str().unwrap()]);
    assert_eq!(canceled["canceled"], json!([created]));

    let to = format!("session:{nora_id}");
    let ask = ["--kind", "ask", "--summary", "s", "question"];
    let sent = run(&milo, &[&["send", "--to", &to][..], &ask].concat());
    let thread = sent["thread"].as_str().unwrap();
    let reply = ["--kind", "reply", "--summary", "s", "answer"];
    run(&nora, &[&["send", "--thread", thread][..], &reply].concat());
    let read = run(&milo, &["messages", "--thread", thread]);
    assert_eq!(read["messages"][1]["body"], "answer", "{read}");
}

#[tokio::test(flavor = "multi_thread")]
async fn errors_never_repeat_a_credential() {
    let node = TestNode::start().await;
    let (_, joined, _) = relay(&node, None, &["join"]);
    let nora = joined["credential"].as_str().unwrap();
    let scope = ["token", "mint", "--read", "state/.*"];
    let (_, minted, _) = relay(&node, None, &scope);
    let token = minted["token"].as_str().unwrap();
    let (_, joined, _) = relay(&node, None, &["join", "--token", token]);
    let scoped = joined["credential"].as_str().unwrap();
    // A credential of no session, and secrets given where an id belongs.
    let unknown = "f".repeat(64);
    for (session, args) in [
        (Some(unknown.as_str()), &["sessions"][..]),
        (Some(unknown.as_str()), &["join"]),
        (Some(nora), &["sessions", nora]),
        (Some(scoped), &["sessions", scoped]),
        (Some(nora), &["hold", "break", nora, "a"]),
        (Some(nora), &["watch", "cancel", nora]),
        (None, &["token", "revoke", token]),
        (None, &["token", "list", "--token", &unknown]),
        (
            None,
            &["token", "revoke", token, "--url", "http://127.0.0.1:1"],
        ),
    ] {
        let (ok, _, stderr) = relay(&node, session, args);
        assert!(!ok, "{args:?}");
        for secret in [nora, token, scoped, &unknown] {
            assert!(!stderr.contains(secret), "{args:?}: {stderr}");
        }
    }
}

/// A README section, without line breaks.
fn readme(section: &str) -> String {
    let readme = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/README.md"));
    let readme = readme.unwrap();
    let heading = format!("\n{section}\n");
    let (_, text) = readme.split_once(&heading).expect(section);
    let level = section.split_once(' ').unwrap().0;
    let end = text.find(&format!("\n{level} ")).unwrap_or(text.len());
    text[..end].split_whitespace().collect::<Vec<_>>().join(" ")
}

// spec: docs/security/L1-security#sec-domain-doc
#[test]
fn the_readme_says_that_a_mesh_is_one_trust_domain() {
    let security = readme("## Security");
    assert!(security.contains("One mesh is one trust domain."));
    assert!(
        security.contains("Sessions that joined with a mesh token can read each other's messages")
    );
}

// spec: docs/security/L1-security#sec-sandbox-doc
#[test]
fn the_readme_lists_what_a_sandbox_must_block() {
    let sandboxed = readme("### Sandboxed agents");
    let (_, blocked) = sandboxed.split_once("a sandbox that blocks:").unwrap();
    for item in [
        "- reading relay's configuration",
        "- reading the store and the tokens",
        "- reaching any node other than its own",
    ] {
        assert!(blocked.contains(item), "{item}");
    }
}

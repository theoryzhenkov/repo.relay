mod common;

use std::process::Command;

use common::{TestNode, mesh::Mesh};
use serde_json::{Value, json};

// @special: docs/interface/L1-interface#tools tools-set
// @special: docs/interface/L1-interface#tools tools-neutral
// @special: docs/security/L1-security#security sec-no-config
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
    // Only the guide's first paragraph, which is the operator's, comes before
    // relay's own instructions.
    let instructions = server["result"]["instructions"].as_str().unwrap();
    let (opening, own) = instructions.split_once("\n\n").unwrap();
    assert!(relay::guide::SHIPPED.contains(&format!("\n\n{opening}\n\n")));
    let text = format!("{listed}{own}").to_lowercase();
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

// @special: docs/subscriptions/L1-subscriptions#watches watch-default-actor
#[tokio::test]
async fn the_schema_of_where_describes_operators_fields_and_defaults() {
    let node = TestNode::start().await;
    let listed = node.client("nora").rpc("tools/list", json!({})).await;
    let tools = listed["result"]["tools"].as_array().unwrap();
    let schema = |name: &str| {
        let tool = tools.iter().find(|tool| tool["name"] == name).unwrap();
        tool["inputSchema"].to_string()
    };
    for (tool, fields) in [
        ("session_observe", &["`key`"][..]),
        ("hold_observe", &["`holder`", "`action`"]),
        ("state_observe", &["`value.<name>`"]),
        ("message_observe", &["`key`"]),
        ("watch_set", &["`collection`", "`holder`", "`value.<name>`"]),
    ] {
        let schema = schema(tool);
        for text in [r#"{\"not\": value}"#, r#"{\"matches\": pattern}"#, "`me`"]
            .iter()
            .chain(fields)
        {
            assert!(schema.contains(text), "{tool}: {text}: {schema}");
        }
    }
    assert!(schema("watch_set").contains(r#"\"actor\": {\"not\": \"me\"}"#));
}

// @special: docs/interface/L1-interface#tools tools-output-schema
#[tokio::test]
async fn every_tool_publishes_an_output_schema_matching_its_structured_result() {
    let node = TestNode::start().await;
    let client = node.client("nora");
    let listed = client.rpc("tools/list", json!({})).await;
    let tools = listed["result"]["tools"].as_array().unwrap();

    let expected_keys: &[(&str, &[&str])] = &[
        ("join", &["session", "credential", "resumed", "id", "guide"]),
        ("leave", &["left", "id", "released"]),
        ("session_observe", &["sessions"]),
        ("hold_set", &["taken", "released", "broken"]),
        ("hold_observe", &["holds"]),
        ("state_set", &["key", "id"]),
        ("state_observe", &["values"]),
        ("message_send", &["id", "targets"]),
        ("message_observe", &["messages"]),
        ("watch_set", &["created", "canceled"]),
        ("watch_observe", &["watches"]),
        ("wait", &["timed_out"]),
    ];

    let schema_of = |name: &str| {
        tools.iter().find(|tool| tool["name"] == name).unwrap()["outputSchema"].clone()
    };

    for (name, keys) in expected_keys {
        let schema = schema_of(name);
        assert_eq!(schema["type"], "object", "{name}: {schema}");
        let props = schema["properties"]
            .as_object()
            .unwrap_or_else(|| panic!("{name} outputSchema missing properties: {schema}"));
        for key in ["pos", "complete", "incomplete", "_deliveries"]
            .iter()
            .chain(*keys)
        {
            assert!(
                props.contains_key(*key),
                "{name}: missing `{key}` in {schema}"
            );
        }
    }

    // Call every tool and verify its structuredContent matches its outputSchema's keys.
    let assert_conforms = |name: &str, response: &Value| {
        let result = &response["result"];
        assert_ne!(result["isError"], true, "{name}: {response}");
        let body = result["structuredContent"]
            .as_object()
            .unwrap_or_else(|| panic!("{name}: missing structuredContent: {response}"));
        let schema = schema_of(name);
        let props = schema["properties"].as_object().unwrap();
        for key in body.keys() {
            assert!(
                props.contains_key(key),
                "{name}: undeclared key `{key}` in {schema}"
            );
        }
        if let Some(required) = schema["required"].as_array() {
            for key in required {
                let key = key.as_str().unwrap();
                assert!(
                    body.contains_key(key),
                    "{name}: missing required `{key}` in {body:?}"
                );
            }
        }
    };

    let call_raw = |name: &'static str, args: Value| {
        client.rpc("tools/call", json!({"name": name, "arguments": args}))
    };

    let joined = call_raw("join", json!({"summary": "testing schemas"})).await;
    assert_conforms("join", &joined);
    let session = joined["result"]["structuredContent"]["session"]
        .as_str()
        .unwrap()
        .to_owned();

    let calls = [
        ("session_observe", json!({})),
        (
            "hold_set",
            json!({"take": [{"pattern": "item:1", "context": "testing"}]}),
        ),
        ("hold_observe", json!({})),
        (
            "state_set",
            json!({"key": "k", "value": {"ok": true}, "summary": "set k"}),
        ),
        ("state_observe", json!({})),
        (
            "watch_set",
            json!({"create": [{"where": {"collection": "inbox", "key": format!("session:{session}")}}]}),
        ),
        ("watch_observe", json!({})),
        (
            "message_send",
            json!({"targets": [format!("session:{session}")], "content": "hello"}),
        ),
        (
            "message_observe",
            json!({"where": {"key": format!("session:{session}")}}),
        ),
        ("wait", json!({"timeout_ms": 0})),
        ("leave", json!({})),
    ];
    for (name, args) in calls {
        let response = call_raw(name, args).await;
        assert_conforms(name, &response);
    }
}

// @special: docs/interface/L1-interface#tools tools-pos
// @special: docs/state/L1-state#state state-read-pos
#[tokio::test]
async fn every_read_returns_the_position_it_reflects() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    for (tool, args) in [
        ("session_observe", json!({})),
        ("hold_observe", json!({})),
        ("state_observe", json!({})),
        ("message_observe", json!({"where": {"key": "a"}})),
        ("watch_observe", json!({})),
        ("wait", json!({"timeout_ms": 0})),
    ] {
        mesh.set("milo", "k", json!(tool)).await;
        let read = mesh.ok("milo", tool, args).await;
        assert_eq!(read["pos"], mesh.head(), "{tool}");
    }
}

// @special: docs/interface/L1-interface#events events-modes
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

// @special: docs/interface/L1-interface#channels channel-keep
#[tokio::test]
async fn a_request_can_leave_deliveries_for_another_channel() {
    let node = TestNode::start().await;
    let nora = node.joined("nora").await;
    let milo = node.joined("milo").await;
    let watch =
        json!({"where": {"collection": "state", "key": {"matches": "k"}}, "mode": "stream"});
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
    let kept = keeping("state_observe", json!({"where": {"key": "k"}})).await;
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

// @special: docs/interface/L1-interface#events events-truncated
#[tokio::test]
async fn an_unusable_cursor_is_answered_with_truncated_and_a_fresh_one() {
    let node = TestNode::start().await;
    let nora = node.joined("nora").await;
    let milo = node.joined("milo").await;
    let watch =
        json!({"where": {"collection": "state", "key": {"matches": "k"}}, "mode": "stream"});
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

// @special: docs/topology/L1-topology#versions version-store
// @special: docs/topology/L1-topology#versions version-token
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

// @special: docs/topology/L1-topology#nodes node-loopback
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

// @special: docs/security/L1-security#security sec-no-exec
// @special: docs/subscriptions/L1-subscriptions#delivery queue-no-wake
// @special: docs/jobs/L1-jobs#run run-child
// @special: docs/jobs/L1-jobs#run run-optional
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
            "src/cli/bridge.rs",
            "src/cli/service.rs",
            "src/cli/setup.rs",
            "src/cli/run.rs",
            "src/cli/process.rs",
            "src/cli/prune.rs",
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

// @special: docs/interface/L1-interface#channels channel-cli
// @special: docs/topology/L1-topology#nodes node-alone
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
        &["watch", "add", "inbox", "@nora", "--where", "meta.kind=ask"],
    );
    let ask = [
        "send",
        "--to",
        "@nora",
        "--meta",
        "kind=ask",
        "review?\nthe body",
    ];
    let (sent, _) = run(milo, &ask);
    assert_eq!(sent["targets"][0]["holders"][0]["watching"], true);

    let (holds, stderr) = run(nora, &["hold", "list", "--where", "key~=@.*"]);
    assert_eq!(holds["holds"].as_array().unwrap().len(), 1);
    assert_eq!(holds.get("_deliveries"), None);
    let delivery: Value = serde_json::from_str(stderr.trim()).unwrap();
    assert_eq!(delivery["summary"], "review?");
    let (inbox, stderr) = run(nora, &["messages", "--handle", "@nora"]);
    assert_eq!(inbox["messages"][0]["content"], "review?\nthe body");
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
async fn the_cli_lists_all_sessions_or_one() {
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
    assert_eq!(one["sessions"].as_array().unwrap().len(), 1, "{one}");
    assert_eq!(one["sessions"][0]["summary"], "milo", "{one}");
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
    assert_eq!(released["released"][0]["pattern"], "a");
    let broken = run(&milo, &["hold", "break", &nora_id, "b"]);
    assert_eq!(broken["broken"][0]["hold"]["pattern"], "b");
    let left = run(
        &milo,
        &["hold", "list", "--where", &format!("holder={nora_id}")],
    );
    assert_eq!(left["holds"].as_array().unwrap().len(), 1, "{left}");

    run(&nora, &["state", "set", "k/1", "text", "--summary", "s"]);
    let listed = run(&milo, &["state", "list", "--where", "key~=k/.*"]);
    assert_eq!(listed["values"][0]["value"], "text");
    run(&nora, &["state", "delete", "k/1", "--summary", "s"]);
    let listed = run(&milo, &["state", "list", "--where", "key~=k/.*"]);
    assert_eq!(listed["values"], json!([]));

    let watch = ["watch", "add", "state", "k", "--mode", "stream"];
    let created = run(&nora, &watch)["created"][0]["watch"].clone();
    let watches = run(&nora, &["watch", "list"]);
    assert_eq!(watches["watches"].as_array().unwrap().len(), 3, "{watches}");
    let canceled = run(&nora, &["watch", "cancel", created.as_str().unwrap()]);
    assert_eq!(canceled["canceled"], json!([created]));

    let to = format!("session:{nora_id}");
    let sent = run(&milo, &["send", "--to", &to, "question"]);
    let id = sent["id"].as_str().unwrap();
    run(&nora, &["send", "--to", &to, "--ref", id, "answer"]);
    let read = run(&milo, &["messages", "--conversation", id]);
    assert_eq!(read["messages"][1]["content"], "answer", "{read}");
}

// @special: docs/interface/L1-interface#cli cli-where
#[tokio::test(flavor = "multi_thread")]
async fn every_reading_command_takes_where_options() {
    let node = TestNode::start().await;
    let run = |session: Option<&str>, args: &[&str]| {
        let (ok, output, stderr) = relay(&node, session, args);
        assert!(ok, "{args:?}: {stderr}");
        output
    };
    let joined = run(None, &["join", "--summary", "s", "--meta", "n=3"]);
    let nora = Some(joined["credential"].as_str().unwrap());
    let id = joined["session"].as_str().unwrap();
    for (key, value) in [("a", "{\"n\":1,\"t\":\"x\"}"), ("2", "{\"n\":2}")] {
        run(nora, &["state", "set", key, value, "--summary", "s"]);
    }
    let found = |args: &[&str], list: &str, field: &str| -> Vec<Value> {
        let output = run(nora, args);
        let items = output[list].as_array().unwrap().iter();
        items.map(|item| item[field].clone()).collect()
    };
    for (conditions, keys) in [
        (&["value.n=1"][..], &["a"][..]),
        (&["value.t=x"], &["a"]),
        (&["value.n!=1"], &["2"]),
        (&["value.t~=x|y"], &["a"]),
        // A key is text, even one that looks like a number.
        (&["key=2"], &["2"]),
        (&["key~=a|2", "value.n=2"], &["2"]),
    ] {
        let mut args = vec!["state", "list"];
        for condition in conditions {
            args.extend(["--where", condition]);
        }
        assert_eq!(found(&args, "values", "key"), keys, "{conditions:?}");
    }
    let own = format!("session:{id}");
    for (args, list, field, expected) in [
        (
            &["sessions", "--where", "meta.n=3"][..],
            "sessions",
            "session",
            json!([id]),
        ),
        (
            &["sessions", "--where", "meta.n!=3"],
            "sessions",
            "session",
            json!([]),
        ),
        (
            &["sessions", "--where", "actor!=me"],
            "sessions",
            "session",
            json!([]),
        ),
        (&["sessions", id], "sessions", "session", json!([id])),
        (
            &["hold", "list", "--where", "holder=me"],
            "holds",
            "pattern",
            json!([own]),
        ),
    ] {
        assert_eq!(json!(found(args, list, field)), expected, "{args:?}");
    }
    run(nora, &["send", "--to", &own, "--meta", "t=x", "hello"]);
    for (conditions, count) in [("meta.t=x", 1), ("meta.t!=x", 0)] {
        let args = ["messages", "--handle", &own, "--where", conditions];
        assert_eq!(found(&args, "messages", "content").len(), count);
    }
    let watch = run(
        nora,
        &[
            "watch",
            "add",
            "state",
            "k.*",
            "--where",
            "value.n!=1",
            "--mode",
            "state",
            "--once",
        ],
    );
    assert_eq!(
        watch["created"][0]["where"],
        json!({
            "collection": "state", "key": {"matches": "k.*"},
            "value.n": {"not": 1}, "actor": {"not": "me"},
        })
    );
    let keyed = ["watch", "add", "hold", "--where", "key=a"];
    assert_eq!(run(nora, &keyed)["created"][0]["where"]["key"], "a");
    for args in [
        &["state", "list", "--where", "key"][..],
        &["state", "list", "--where", "key=a", "--where", "key=b"],
        &["messages", "--handle", "a", "--where", "key=b"],
        &["messages"],
    ] {
        assert!(!relay(&node, nora, args).0, "{args:?}");
    }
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
        (Some(nora), &["state", "get", "k", "--where", nora]),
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

// @special: docs/security/L1-security#security sec-domain-doc
#[test]
fn the_readme_says_that_a_mesh_is_one_trust_domain() {
    let security = readme("## Security");
    assert!(security.contains("One mesh is one trust domain."));
    assert!(
        security.contains("Sessions that joined with a mesh token can read each other's messages")
    );
}

// @special: docs/security/L1-security#security sec-sandbox-doc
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

mod common;

use std::sync::Arc;

use common::{
    TestNode,
    mesh::{DAY, MINUTE, Mesh},
};
use relay::{config::Config, store::Store};
use serde_json::{Value, json};

// spec: docs/sessions/L1-sessions#join-explicit
#[tokio::test]
async fn only_join_creates_a_session() {
    let mesh = Mesh::new();
    for tool in ["session_observe", "wait", "leave", "watch_observe"] {
        let args = if tool == "wait" {
            json!({"timeout_ms": 0})
        } else {
            json!({})
        };
        let error = mesh.refused("stranger", tool, args).await;
        assert!(error.contains("not joined"), "{error}");
    }
    assert_eq!(mesh.log(0), Vec::<Value>::new());
    mesh.join("stranger").await;
    let sessions = mesh.ok("stranger", "session_observe", json!({})).await;
    assert_eq!(sessions["sessions"].as_array().unwrap().len(), 1);
}

// spec: docs/sessions/L1-sessions#join-records
// spec: docs/sessions/L1-sessions#join-idempotent
#[tokio::test]
async fn join_records_what_it_is_told_and_updates_an_existing_session() {
    let mesh = Mesh::new();
    let first = mesh
        .ok("nora", "join", json!({"summary": "parser", "status": "??"}))
        .await;
    let again = json!({"credential": first["credential"], "status": "idle"});
    let again = mesh.ok("nora", "join", again).await;
    assert_eq!(again["session"], first["session"]);

    let sessions = mesh.ok("nora", "session_observe", json!({})).await;
    let sessions = sessions["sessions"].as_array().unwrap();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0]["summary"], "parser");
    assert_eq!(sessions[0]["status"], "idle");
    let host = hostname::get().unwrap().to_string_lossy().into_owned();
    assert_eq!(sessions[0]["host"], json!(host));
}

// spec: docs/sessions/L1-sessions#join-no-watch
#[tokio::test]
async fn a_session_without_watches_receives_nothing() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    mesh.join("milo").await;
    mesh.send("milo", &format!("session:{nora}"), "hello").await;
    assert!(mesh.deliveries("nora").await.is_empty());
    let watches = mesh.ok("nora", "watch_observe", json!({})).await;
    assert_eq!(watches["watches"], json!([]));
}

// spec: docs/sessions/L1-sessions#leave-ends
#[tokio::test]
async fn leaving_ends_the_session_its_holds_and_its_watches() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    mesh.hold("nora", "a").await;
    mesh.watch(
        "nora",
        json!({"collection": "state", "pattern": ".*", "mode": "stream"}),
    )
    .await;
    mesh.join("milo").await;
    let start = mesh.head();
    mesh.ok("nora", "leave", json!({})).await;

    let error = mesh.refused("nora", "session_observe", json!({})).await;
    assert!(error.contains("not joined"), "{error}");
    let sessions = mesh.ok("milo", "session_observe", json!({})).await;
    assert_eq!(sessions["sessions"].as_array().unwrap().len(), 1);
    let holds = mesh
        .ok("milo", "hold_observe", json!({"session": nora}))
        .await;
    assert_eq!(holds["holds"], json!([]));
    let ended: Vec<_> = mesh
        .log(start)
        .iter()
        .map(|entry| entry["data"]["action"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(ended, ["cancel", "release", "release", "leave"]);
}

// spec: docs/sessions/L1-sessions#last-seen
#[tokio::test]
async fn silence_only_marks_a_session_inactive() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    mesh.hold("nora", "a").await;
    mesh.join("milo").await;
    let nora_now = async || {
        let session = mesh
            .ok("milo", "session_observe", json!({"session": nora}))
            .await;
        session["sessions"][0].clone()
    };
    let before = nora_now().await;
    mesh.pass(15 * MINUTE);
    assert_eq!(nora_now().await["active"], true);
    mesh.pass(1);
    let silent = nora_now().await;
    assert_eq!(silent["active"], false);
    assert_eq!(silent["last_seen"], before["last_seen"]);
    assert_eq!(silent["holds"], before["holds"]);

    // Even a refused request is a sign of life.
    mesh.refused("nora", "hold_set", json!({"release": ["("]}))
        .await;
    let back = nora_now().await;
    assert_eq!(back["active"], true);
    assert_ne!(back["last_seen"], before["last_seen"]);
}

// spec: docs/sessions/L1-sessions#id-credential
// spec: docs/sessions/L1-sessions#id-arg-rejected
// spec: docs/messages/L1-messages#msg-sender
// spec: docs/security/L1-security#sec-actor
#[tokio::test]
async fn only_the_connection_decides_who_acts() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    let milo = mesh.join("milo").await;
    let start = mesh.head();
    for field in ["agent_id", "actor", "from", "sender", "session"] {
        let mut send = json!({"to": ["a"], "kind": "message", "summary": "s", "body": ""});
        send[field] = json!(nora);
        mesh.refused("milo", "message_send", send).await;
        let mut set = json!({"key": "k", "value": 1, "summary": "s"});
        set[field] = json!(nora);
        mesh.refused("milo", "state_set", set).await;
    }
    assert_eq!(mesh.head(), start);
    mesh.send("milo", "a", "s").await;
    mesh.set("milo", "k", json!(1)).await;
    mesh.hold("milo", "a").await;
    assert!(
        mesh.log(start)
            .iter()
            .all(|entry| entry["actor"] == json!(milo))
    );
}

// spec: docs/sessions/L1-sessions#credential-secret
// spec: docs/sessions/L1-sessions#connection-secret
#[tokio::test]
async fn secrets_are_neither_listed_nor_logged_nor_stored() {
    let mesh = Mesh::new();
    let connection = "connection-secret-value";
    let joined = mesh.ok(connection, "join", json!({})).await;
    let credential = joined["credential"].as_str().unwrap();
    let other = mesh.ok("other", "join", json!({})).await;
    assert_ne!(other["credential"], joined["credential"]);
    mesh.hold(connection, "a").await;

    let mut seen = json!(mesh.log(0)).to_string();
    let session = json!({"session": joined["session"]});
    for (tool, args) in [
        ("session_observe", json!({})),
        ("session_observe", session),
        ("hold_observe", json!({})),
    ] {
        seen += &mesh.ok("other", tool, args).await.to_string();
    }
    for secret in [connection, credential, &mesh.token] {
        assert!(!seen.contains(secret));
        for file in std::fs::read_dir(mesh.dir.path()).unwrap() {
            let bytes = std::fs::read(file.unwrap().path()).unwrap();
            let found = bytes
                .windows(secret.len())
                .any(|window| window == secret.as_bytes());
            assert!(!found, "a secret is on disk");
        }
    }
}

// spec: docs/sessions/L1-sessions#credential-bind
#[tokio::test]
async fn a_binding_survives_a_node_restart_and_ends_with_the_session() {
    let node = TestNode::start().await;
    let nora = node.client("nora");
    let joined = nora.ok("join", json!({})).await;

    let node = node.restart().await;
    let nora = node.client("nora");
    let sessions = nora.ok("session_observe", json!({})).await;
    assert_eq!(sessions["sessions"][0]["session"], joined["session"]);

    nora.ok("leave", json!({})).await;
    let error = nora.call("session_observe", json!({})).await;
    assert!(error["error"].as_str().unwrap().contains("not joined"));
    let again = nora.ok("join", json!({})).await;
    assert_ne!(again["session"], joined["session"]);

    let mut anonymous = node.client("");
    anonymous.connection = None;
    let error = anonymous.call("join", json!({})).await;
    assert!(
        error["error"]
            .as_str()
            .unwrap()
            .contains("Relay-Connection")
    );
}

// spec: docs/sessions/L1-sessions#credential-resume
#[tokio::test]
async fn a_credential_resumes_the_session_on_a_new_connection() {
    let mesh = Mesh::new();
    let joined = mesh.ok("before", "join", json!({})).await;
    mesh.hold("before", "a").await;
    let watch = json!({"collection": "state", "pattern": "k", "mode": "stream"});
    mesh.watch("before", watch).await;
    mesh.join("milo").await;
    mesh.set("milo", "k", json!(1)).await;

    let resume = json!({"credential": joined["credential"]});
    let resumed = mesh.ok("after", "join", resume).await;
    assert_eq!(resumed["session"], joined["session"]);
    assert_eq!(resumed["_deliveries"][0]["key"], "k");
    let holds = json!({"session": joined["session"], "pattern": "a"});
    let holds = mesh.ok("after", "hold_observe", holds).await;
    assert_eq!(holds["holds"].as_array().unwrap().len(), 1);
}

// spec: docs/sessions/L1-sessions#credential-node
#[tokio::test]
async fn a_credential_means_nothing_to_another_node() {
    let (here, there) = (Mesh::new(), Mesh::new());
    let joined = here.ok("nora", "join", json!({})).await;
    let resume = json!({"credential": joined["credential"]});
    there.refused("nora", "join", resume).await;
}

// spec: docs/sessions/L1-sessions#token-join
#[tokio::test]
async fn joining_needs_a_token_whose_scope_then_stays() {
    let mesh = Mesh::new();
    for token in [None, Some("wrong")] {
        let joined = relay::mcp::call(&mesh.store, Some("nora"), token, "join", json!({})).await;
        assert_eq!(joined.unwrap().is_error, Some(true));
    }
    mesh.join_scoped("nora", &["state/a"], &["state/a"]).await;
    // Joining again with a wider token widens nothing.
    mesh.ok("nora", "join", json!({"token": mesh.token})).await;
    let write = json!({"key": "b", "value": 1, "summary": "s"});
    mesh.refused("nora", "state_set", write).await;
}

// spec: docs/sessions/L1-sessions#token-mesh
// spec: docs/sessions/L1-sessions#token-scoped
// spec: docs/security/L1-security#sec-scope
// spec: docs/messages/L1-messages#read-scope
#[tokio::test]
async fn a_scoped_session_reaches_only_what_its_token_lists() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    for key in ["review/1", "secret"] {
        mesh.set("milo", key, json!(1)).await;
    }
    let sent = mesh.send("milo", "@nora", "private").await;
    mesh.join_scoped(
        "bot",
        &["inbox/@bot", "state/review/.*"],
        &["inbox/@milo", "state/review/.*"],
    )
    .await;

    mesh.set("bot", "review/2", json!(1)).await;
    mesh.send("bot", "@milo", "done").await;
    mesh.ok("bot", "state_observe", json!({"key": "review/1"}))
        .await;
    mesh.ok("bot", "message_observe", json!({"handle": "@bot"}))
        .await;
    let all = mesh.ok("bot", "state_observe", json!({"prefix": ""})).await;
    assert_eq!(all["values"].as_array().unwrap().len(), 2);

    for (tool, args) in [
        ("state_observe", json!({"key": "secret"})),
        (
            "state_set",
            json!({"key": "secret", "value": 1, "summary": "s"}),
        ),
        ("message_observe", json!({"handle": "@nora"})),
        ("message_observe", json!({"thread": sent["thread"]})),
        (
            "message_send",
            json!({"to": ["@nora"], "kind": "message", "summary": "s", "body": ""}),
        ),
    ] {
        mesh.refused("bot", tool, args).await;
    }
    let sessions = mesh.ok("bot", "session_observe", json!({})).await;
    assert_eq!(sessions["sessions"], json!([]));
}

// spec: docs/sessions/L1-sessions#token-mint
#[tokio::test]
async fn a_token_mints_only_narrower_tokens() {
    let mesh = Mesh::new();
    let mint = |token: &str, read: &str| {
        let scope = serde_json::from_value(json!({"read": [read]})).unwrap();
        mesh.store.mint(Some(token), scope)
    };
    let narrow = mint(&mesh.token, "state/a.*").unwrap();
    let narrower = mint(&narrow, "state/a[0-9]").unwrap();
    for (token, read) in [
        (&narrow, "state/.*"),
        (&narrow, "state/(a|b)"),
        (&narrower, "state/a.*"),
    ] {
        assert!(mint(token, read).is_err(), "{read}");
    }
    assert!(mint("unknown", "state/a").is_err());

    // Really inside, but too costly to show: a scope must never widen by doubt.
    let costly = mint(&mesh.token, "(a{2999})*a{0,2998}").unwrap();
    let error = mint(&costly, "(a{3000})*").unwrap_err().to_string();
    assert!(error.contains("too complex to compare"), "{error}");
}

// spec: docs/sessions/L1-sessions#token-hold
#[tokio::test]
async fn a_hold_must_lie_inside_the_tokens_write_patterns() {
    let mesh = Mesh::new();
    mesh.join_scoped("bot", &[], &["hold/path:src/.*"]).await;
    mesh.hold("bot", "path:src/[a-z]+").await;
    let wider = json!({"take": [{"pattern": "path:.*", "context": "c"}]});
    let error = mesh.refused("bot", "hold_set", wider).await;
    assert!(error.contains("cannot hold"), "{error}");

    let scope = ["hold/(a{2999})*a{0,2998}"];
    mesh.join_scoped("costly", &[], &scope).await;
    let undecided = json!({"take": [{"pattern": "(a{3000})*", "context": "c"}]});
    let error = mesh.refused("costly", "hold_set", undecided).await;
    assert!(error.contains("too complex to compare"), "{error}");
}

// spec: docs/topology/L1-topology#retention-prune
// spec: docs/state/L1-state#log-retention
#[tokio::test]
async fn retention_prunes_the_log_and_silent_sessions_but_not_state() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    mesh.hold("nora", "a").await;
    mesh.join("milo").await;
    mesh.set("milo", "k", json!("kept")).await;
    mesh.send("milo", "@nora", "old").await;
    let before = mesh.head();
    mesh.pass(20 * DAY);
    mesh.deliveries("milo").await;
    mesh.pass(11 * DAY);

    let value = mesh.ok("milo", "state_observe", json!({"key": "k"})).await;
    assert_eq!(value["values"][0]["value"], "kept");
    let inbox = json!({"handle": "@nora"});
    let inbox = mesh.ok("milo", "message_observe", inbox).await;
    assert_eq!(inbox["messages"], json!([]));
    mesh.refused("nora", "watch_observe", json!({})).await;
    let holds = mesh
        .ok("milo", "hold_observe", json!({"session": nora}))
        .await;
    assert_eq!(holds["holds"], json!([]));
    assert!(
        mesh.log(0)
            .iter()
            .all(|entry| entry["pos"].as_i64() > Some(before))
    );

    let watch = json!({"collection": "state", "pattern": "x", "mode": "stream", "since": 0});
    let created = mesh
        .ok("milo", "watch_set", json!({"create": [watch]}))
        .await;
    assert_eq!(created["_deliveries"][0]["gap"], before);
}

// spec: docs/topology/L1-topology#node-store
#[tokio::test]
async fn everything_survives_reopening_the_store() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    let watch = json!({"collection": "state", "pattern": "k", "mode": "stream"});
    mesh.watch("nora", watch).await;
    mesh.join("milo").await;
    mesh.set("milo", "k", json!(1)).await;
    let log = mesh.log(0);
    let Mesh {
        store, token, dir, ..
    } = mesh;
    drop(store);

    let path = dir.path().join("relay.db");
    let store = Store::open(
        &path,
        Config::load(None).unwrap(),
        Arc::new(|| 1_800_000_000_000),
    );
    let store = store.unwrap();
    assert_eq!(store.log(Some(&token), 0).unwrap()["entries"], json!(log));
    let wait = relay::mcp::call(&store, Some("nora"), None, "wait", json!({"timeout_ms": 0}));
    let wait = wait.await.unwrap().structured_content.unwrap();
    assert_eq!(wait["_deliveries"][0]["key"], "k");
}

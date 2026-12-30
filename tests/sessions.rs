mod common;

use std::sync::Arc;

use common::{
    TestNode,
    mesh::{DAY, MINUTE, Mesh, caller},
};
use relay::{config::Config, store::Store};
use serde_json::{Value, json};

// @special: docs/sessions/L1-sessions#joining join-explicit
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

// @special: docs/sessions/L1-sessions#joining join-records
// @special: docs/sessions/L1-sessions#joining join-host
// @special: docs/sessions/L1-sessions#joining join-idempotent
#[tokio::test]
async fn join_records_what_it_is_told_and_updates_an_existing_session() {
    let mesh = Mesh::new();
    let first = mesh
        .ok(
            "nora",
            "join",
            json!({"summary": "lexer", "meta": {"pane": "1"}}),
        )
        .await;
    let again = json!({"credential": first["credential"], "summary": "parser"});
    let again = mesh.ok("nora", "join", again).await;
    assert_eq!(again["session"], first["session"]);

    let sessions = mesh.ok("nora", "session_observe", json!({})).await;
    let sessions = sessions["sessions"].as_array().unwrap();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0]["summary"], "parser");
    assert_eq!(sessions[0]["meta"], json!({"pane": "1"}));
    let fields = sessions[0].as_object().unwrap().keys();
    let mut fields: Vec<_> = fields.map(String::as_str).collect();
    fields.sort_unstable();
    assert_eq!(
        fields,
        [
            "active",
            "actor",
            "host",
            "id",
            "joined_at",
            "last_seen",
            "meta",
            "refs",
            "session",
            "summary",
            "time"
        ]
    );
    assert_eq!(sessions[0]["id"], again["id"]);
    assert_ne!(again["id"], first["id"]);
    let host = hostname::get().unwrap().to_string_lossy().to_lowercase();
    let host = host.split('.').next().unwrap();
    assert_eq!(sessions[0]["host"], json!(host));
    assert_eq!(
        (&first["host"], &again["host"]),
        (&json!(host), &json!(host))
    );

    let head = mesh.head();
    let unchanged = json!({"credential": first["credential"], "summary": "parser"});
    let resumed = mesh.ok("nora", "join", unchanged).await;
    assert_eq!(resumed["session"], first["session"]);
    assert_eq!(resumed["id"], again["id"]);
    for field in ["status", "session"] {
        mesh.refused("nora", "join", json!({field: "x"})).await;
    }
    assert_eq!(mesh.head(), head);
}

// @special: docs/sessions/L1-sessions#joining join-id
#[tokio::test]
async fn a_session_id_is_three_words() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    let words: Vec<_> = nora.split('-').collect();
    assert_eq!(words.len(), 3, "{nora}");
    for word in words {
        assert!(!word.is_empty() && word.bytes().all(|byte| byte.is_ascii_lowercase()));
    }
    assert_ne!(mesh.join("milo").await, nora);
}

// @special: docs/sessions/L1-sessions#joining join-watches
#[tokio::test]
async fn a_new_session_hears_messages_to_its_holds_and_breaks_of_them() {
    let mesh = Mesh::new();
    let joined = mesh.ok("nora", "join", json!({})).await;
    let nora = joined["session"].as_str().unwrap();
    let not_me = json!({"not": "me"});
    let conditions: Vec<_> = joined["watches"].as_array().unwrap().iter().collect();
    let shown = |watch: &Value| {
        let mut watch = watch.clone();
        watch.as_object_mut().unwrap().remove("watch");
        watch
    };
    assert_eq!(
        json!([shown(conditions[0]), shown(conditions[1])]),
        json!([
            {"where": {"collection": "inbox", "holder": "me", "actor": not_me}, "mode": "stream", "once": false},
            {"where": {"collection": "hold", "holder": "me", "action": "break", "actor": not_me}, "mode": "stream", "once": false},
        ])
    );
    let observed = mesh.ok("nora", "watch_observe", json!({})).await;
    assert_eq!(observed["watches"], joined["watches"]);

    mesh.join("milo").await;
    mesh.hold("nora", "@nora").await;
    mesh.hold("nora", "file:.*").await;
    for handle in [&*format!("session:{nora}"), "@nora", "file:a", "@milo"] {
        mesh.send("milo", handle, handle).await;
    }
    let heard = mesh.summaries("nora").await;
    assert_eq!(heard, [&*format!("session:{nora}"), "@nora", "file:a"]);
    let own = mesh.send("nora", "@nora", "to myself").await;
    assert_eq!(own.get("_deliveries"), None);
    mesh.hold("milo", "file:a").await;
    let break_ = json!({"break": [{"holder": nora, "pattern": "file:.*"}]});
    mesh.ok("milo", "hold_set", break_).await;
    mesh.send("milo", "file:a", "too late").await;
    assert_eq!(mesh.summaries("nora").await, ["break"]);

    // Cancelling opts out, and coming back does not opt in again.
    mesh.unwatch("nora").await;
    let back = json!({"credential": joined["credential"]});
    for connection in ["nora", "elsewhere"] {
        let back = mesh.ok(connection, "join", back.clone()).await;
        assert_eq!(back.get("watches"), None);
    }
    mesh.send("milo", "@nora", "hello?").await;
    assert!(mesh.deliveries("nora").await.is_empty());
}

// @special: docs/sessions/L1-sessions#joining leave-ends
#[tokio::test]
async fn leaving_ends_the_session_its_holds_and_its_watches() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    mesh.hold("nora", "a").await;
    mesh.watch(
        "nora",
        json!({"where": {"collection": "state", "key": {"matches": ".*"}}, "mode": "stream"}),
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
        .ok("milo", "hold_observe", json!({"where": {"holder": nora}}))
        .await;
    assert_eq!(holds["holds"], json!([]));
    let ended: Vec<_> = mesh
        .log(start)
        .iter()
        .map(|entry| entry["data"]["action"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        ended,
        ["cancel", "cancel", "cancel", "release", "release", "leave"]
    );
}

// @special: docs/sessions/L1-sessions#joining last-seen
#[tokio::test]
async fn silence_only_marks_a_session_inactive() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    mesh.hold("nora", "a").await;
    mesh.join("milo").await;
    let nora_now = async || {
        let session = mesh
            .ok("milo", "session_observe", json!({"where": {"key": nora}}))
            .await;
        session["sessions"][0].clone()
    };
    let holds = async || {
        let held = json!({"where": {"holder": nora}});
        mesh.ok("milo", "hold_observe", held).await["holds"].clone()
    };
    let before = nora_now().await;
    let held = holds().await;
    mesh.pass(15 * MINUTE);
    assert_eq!(nora_now().await["active"], true);
    mesh.pass(1);
    let silent = nora_now().await;
    assert_eq!(silent["active"], false);
    assert_eq!(silent["last_seen"], before["last_seen"]);
    assert_eq!(holds().await, held);

    // Even a refused request is a sign of life.
    mesh.refused("nora", "hold_set", json!({"release": ["("]}))
        .await;
    let back = nora_now().await;
    assert_eq!(back["active"], true);
    assert_ne!(back["last_seen"], before["last_seen"]);

    // What it watches still queues for it, such as the end of a job.
    let inbox = format!("session:{nora}");
    mesh.pass(DAY);
    assert_eq!(nora_now().await["active"], false);
    mesh.send("milo", &inbox, "done").await;
    assert_eq!(mesh.summaries("nora").await, ["done"]);
}

// @special: docs/sessions/L1-sessions#identity id-credential
// @special: docs/sessions/L1-sessions#identity id-arg-rejected
// @special: docs/messages/L1-messages#sending msg-sender
// @special: docs/security/L1-security#security sec-actor
#[tokio::test]
async fn only_the_connection_decides_who_acts() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    let milo = mesh.join("milo").await;
    let start = mesh.head();
    for field in ["agent_id", "actor", "from", "sender", "session"] {
        let mut send = json!({"targets": ["a"], "content": "s"});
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

// @special: docs/sessions/L1-sessions#identity credential-secret
// @special: docs/sessions/L1-sessions#identity connection-secret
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
    let session = json!({"where": {"key": joined["session"]}});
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

// @special: docs/sessions/L1-sessions#identity credential-bind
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

// @special: docs/sessions/L1-sessions#identity credential-resume
#[tokio::test]
async fn a_credential_resumes_the_session_on_a_new_connection() {
    let mesh = Mesh::new();
    let joined = mesh.ok("before", "join", json!({})).await;
    mesh.hold("before", "a").await;
    let watch =
        json!({"where": {"collection": "state", "key": {"matches": "k"}}, "mode": "stream"});
    mesh.watch("before", watch).await;
    mesh.join("milo").await;
    mesh.set("milo", "k", json!(1)).await;

    let resume = json!({"credential": joined["credential"]});
    let resumed = mesh.ok("after", "join", resume).await;
    assert_eq!(resumed["session"], joined["session"]);
    assert_eq!(resumed["_deliveries"][0]["key"], "k");
    let holds = json!({"where": {"holder": joined["session"], "key": {"matches": "a"}}});
    let holds = mesh.ok("after", "hold_observe", holds).await;
    assert_eq!(holds["holds"].as_array().unwrap().len(), 1);
}

// @special: docs/sessions/L1-sessions#identity credential-node
#[tokio::test]
async fn a_credential_means_nothing_to_another_node() {
    let (here, there) = (Mesh::new(), Mesh::new());
    let joined = here.ok("nora", "join", json!({})).await;
    let resume = json!({"credential": joined["credential"]});
    there.refused("nora", "join", resume).await;
}

// @special: docs/sessions/L1-sessions#tokens token-join
#[tokio::test]
async fn joining_needs_a_token_whose_scope_then_stays() {
    let mesh = Mesh::new();
    for token in [None, Some("wrong")] {
        let joined = relay::mcp::call(&mesh.store, caller("nora"), token, "join", json!({})).await;
        assert_eq!(joined.unwrap().is_error, Some(true));
    }
    mesh.join_scoped("nora", &["state/a"], &["state/a"]).await;
    // Joining again with a wider token widens nothing.
    mesh.ok("nora", "join", json!({"token": mesh.token})).await;
    let write = json!({"key": "b", "value": 1, "summary": "s"});
    mesh.refused("nora", "state_set", write).await;
}

// @special: docs/sessions/L1-sessions#tokens token-mesh
// @special: docs/sessions/L1-sessions#tokens token-scoped
// @special: docs/security/L1-security#security sec-scope
// @special: docs/messages/L1-messages#reading read-scope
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
    mesh.ok(
        "bot",
        "state_observe",
        json!({"where": {"key": "review/1"}}),
    )
    .await;
    mesh.ok("bot", "message_observe", json!({"where": {"key": "@bot"}}))
        .await;
    let all = mesh.ok("bot", "state_observe", json!({})).await;
    assert_eq!(all["values"].as_array().unwrap().len(), 2);

    for (tool, args) in [
        ("state_observe", json!({"where": {"key": "secret"}})),
        (
            "state_set",
            json!({"key": "secret", "value": 1, "summary": "s"}),
        ),
        ("message_observe", json!({"where": {"key": "@nora"}})),
        ("message_observe", json!({"conversation": sent["id"]})),
        (
            "message_send",
            json!({"targets": ["@nora"], "content": "s"}),
        ),
    ] {
        mesh.refused("bot", tool, args).await;
    }
    let sessions = mesh.ok("bot", "session_observe", json!({})).await;
    assert_eq!(sessions["sessions"], json!([]));
}

// @special: docs/sessions/L1-sessions#tokens token-mint
#[tokio::test]
async fn a_token_mints_only_narrower_tokens() {
    let mesh = Mesh::new();
    let mint = |token: &str, read: &str| {
        let scope = serde_json::from_value(json!({"read": [read]})).unwrap();
        let minted = mesh.store.mint(Some(token), scope);
        minted.map(|minted| minted.secret)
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

// @special: docs/sessions/L1-sessions#tokens token-hold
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

// @special: docs/topology/L1-topology#retention retention-prune
// @special: docs/state/L1-state#change-log log-retention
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

    let value = mesh
        .ok("milo", "state_observe", json!({"where": {"key": "k"}}))
        .await;
    assert_eq!(value["values"][0]["value"], "kept");
    let inbox = json!({"where": {"key": "@nora"}});
    let inbox = mesh.ok("milo", "message_observe", inbox).await;
    assert_eq!(inbox["messages"], json!([]));
    mesh.refused("nora", "watch_observe", json!({})).await;
    let holds = mesh
        .ok("milo", "hold_observe", json!({"where": {"holder": nora}}))
        .await;
    assert_eq!(holds["holds"], json!([]));
    assert!(
        mesh.log(0)
            .iter()
            .all(|entry| entry["pos"].as_i64() > Some(before))
    );

    let watch = json!({"where": {"collection": "state", "key": {"matches": "x"}}, "mode": "stream", "since": 0});
    let created = mesh
        .ok("milo", "watch_set", json!({"create": [watch]}))
        .await;
    assert_eq!(created["_deliveries"][0]["gap"], before);
}

// @special: docs/topology/L1-topology#nodes node-store
#[tokio::test]
async fn everything_survives_reopening_the_store() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    let watch =
        json!({"where": {"collection": "state", "key": {"matches": "k"}}, "mode": "stream"});
    mesh.watch("nora", watch).await;
    mesh.join("milo").await;
    mesh.set("milo", "k", json!(1)).await;
    let log = mesh.log(0);
    let Mesh {
        store, token, dir, ..
    } = mesh;
    drop(store);

    let path = dir.path().join(relay::store::FILE);
    let store = Store::open(
        &path,
        Config::load(None).unwrap(),
        Arc::new(|| 1_800_000_000_000),
    );
    let store = store.unwrap();
    assert_eq!(store.log(Some(&token), 0).unwrap()["entries"], json!(log));
    let wait = relay::mcp::call(
        &store,
        caller("nora"),
        None,
        "wait",
        json!({"timeout_ms": 0}),
    );
    let wait = wait.await.unwrap().structured_content.unwrap();
    assert_eq!(wait["_deliveries"][0]["key"], "k");
}

/// The ids a token lists.
fn listed(mesh: &Mesh, token: &str) -> Vec<String> {
    let tokens = mesh.store.tokens(Some(token)).unwrap();
    let tokens = tokens["tokens"].as_array().unwrap().iter();
    tokens
        .map(|token| token["id"].as_str().unwrap().to_owned())
        .collect()
}

// @special: docs/sessions/L1-sessions#tokens token-list
// @special: docs/sessions/L1-sessions#tokens token-reach
#[tokio::test]
async fn a_token_lists_and_revokes_only_what_it_minted() {
    let mesh = Mesh::new();
    let scope = || serde_json::from_value(json!({"read": ["state/a"], "write": []})).unwrap();
    let mint = |by: &str| mesh.store.mint(Some(by), scope()).unwrap();
    let (parent, sibling) = (mint(&mesh.token), mint(&mesh.token));
    let child = mint(&parent.secret);
    let node = mesh.store.mint_node(Some(&child.secret), scope()).unwrap();

    let all = mesh.store.tokens(Some(&mesh.token)).unwrap();
    let kinds: Vec<_> = all["tokens"]
        .as_array()
        .unwrap()
        .iter()
        .map(|it| &it["kind"])
        .collect();
    assert_eq!(kinds, ["mesh", "token", "token", "token", "node"]);
    let shown = &all["tokens"][4];
    assert_eq!(shown["id"], *node.id);
    assert_eq!(shown["scope"], json!({"read": ["state/a"], "write": []}));
    assert_eq!(shown["minted_at"], "2027-01-15T08:00:00.000Z");
    for secret in [
        &mesh.token,
        &parent.secret,
        &sibling.secret,
        &child.secret,
        &node.secret,
    ] {
        assert!(!all.to_string().contains(&**secret));
    }

    assert_eq!(listed(&mesh, &parent.secret), [&*child.id, &*node.id]);
    assert_eq!(listed(&mesh, &child.secret), [&*node.id]);
    assert!(listed(&mesh, &sibling.secret).is_empty());
    let own = all["tokens"][0]["id"].as_str().unwrap();
    for id in [&*sibling.id, &*parent.id, own, "unknown"] {
        let refused = mesh.store.revoke(Some(&parent.secret), id).unwrap_err();
        assert!(refused.to_string().contains("minted no"), "{refused}");
    }
    assert!(mesh.store.tokens(Some(&node.secret)).is_err());
    mesh.store.revoke(Some(&parent.secret), &node.id).unwrap();
    assert_eq!(listed(&mesh, &parent.secret), [&*child.id]);
    assert!(mesh.store.revoke(Some(&mesh.token), &node.id).is_err());
}

// @special: docs/sessions/L1-sessions#tokens token-revoke
// @special: docs/sessions/L1-sessions#tokens token-revoke-minted
// @special: docs/security/L1-security#security sec-revoke
#[tokio::test]
async fn a_revoked_token_and_all_it_minted_end_at_once() {
    let mesh = Mesh::new();
    mesh.join("other").await;
    let mint = |by: &str| {
        mesh.store
            .mint(Some(by), relay::store::Scope::mesh())
            .unwrap()
    };
    let parent = mint(&mesh.token);
    let child = mint(&parent.secret);
    let mut credentials = Vec::new();
    for (name, token) in [("a", &parent), ("b", &child)] {
        let joined = mesh.ok(name, "join", json!({"token": token.secret})).await;
        credentials.push(joined["credential"].clone());
        mesh.hold(name, "file:a").await;
        mesh.set(name, name, json!(1)).await;
    }

    let store = mesh.store.clone();
    let day = std::time::Duration::from_secs(86_400);
    let waiting = tokio::spawn(async move { store.wait(caller("b"), day).await });
    tokio::task::yield_now().await;
    let revoked = mesh.store.revoke(Some(&mesh.token), &parent.id).unwrap();
    assert_eq!(revoked["revoked"], json!([parent.id, child.id]));
    assert_eq!(revoked["ended"].as_array().unwrap().len(), 2);
    let soon = std::time::Duration::from_secs(5);
    let waited = tokio::time::timeout(soon, waiting)
        .await
        .expect("the wait ends");
    assert!(waited.unwrap().result.is_err());

    for (name, token) in [("a", &parent), ("b", &child)] {
        mesh.refused(name, "session_observe", json!({})).await;
        let told = mesh
            .refused("new", "join", json!({"token": token.secret}))
            .await;
        assert!(told.contains("was revoked"), "{told}");
        let secret = Some(&*token.secret);
        assert!(mesh.store.mint(secret, Default::default()).is_err());
        assert!(mesh.store.mint_node(secret, Default::default()).is_err());
        assert!(mesh.store.log(secret, 0).is_err());
        assert!(mesh.store.gc(secret).is_err());
        assert!(mesh.store.tokens(secret).is_err());
        assert!(mesh.store.revoke(secret, &child.id).is_err());
    }
    for credential in credentials {
        mesh.refused("new", "join", json!({"credential": credential}))
            .await;
    }
    let holds = mesh
        .ok(
            "other",
            "hold_observe",
            json!({"where": {"key": {"matches": "file:a"}}}),
        )
        .await;
    assert_eq!(holds["holds"], json!([]));
    let sessions = mesh.ok("other", "session_observe", json!({})).await;
    assert_eq!(sessions["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(mesh.value("other", "a").await, 1);
}

// @special: docs/sessions/L1-sessions#tokens token-own-mesh
#[tokio::test]
async fn the_mesh_token_is_replaced_before_it_is_revoked() {
    let mesh = Mesh::new();
    let child = mesh
        .store
        .mint(Some(&mesh.token), Default::default())
        .unwrap();
    let first = listed(&mesh, &mesh.token)[0].clone();
    let refused = mesh
        .store
        .revoke(Some(&mesh.token), &first)
        .unwrap_err()
        .to_string();
    assert!(refused.contains("delete the `token` file"), "{refused}");

    // What a restart without the file does.
    let new = mesh.store.mint_mesh().unwrap();
    let second = listed(&mesh, &new)[2].clone();
    // The earlier token has lost its reach over the rest, and its successor.
    assert_eq!(listed(&mesh, &mesh.token), [&*child.id]);
    assert!(mesh.store.revoke(Some(&mesh.token), &second).is_err());
    let revoked = mesh.store.revoke(Some(&new), &first).unwrap();
    assert_eq!(revoked["revoked"], json!([first, child.id]));
    assert_eq!(listed(&mesh, &new), [second]);
}

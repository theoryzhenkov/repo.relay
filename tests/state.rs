mod common;

use common::mesh::{DAY, Mesh};
use serde_json::{Value, json};

// @special: docs/state/L1-state#state state-rev
// @special: docs/state/L1-state#state state-delete
#[tokio::test]
async fn a_value_carries_the_revision_of_the_write_that_made_it() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    mesh.set("milo", "k", json!(1)).await;
    let rev = mesh.set("milo", "k", json!({"a": 2})).await;
    let read = mesh
        .ok("milo", "state_observe", json!({"where": {"key": "k"}}))
        .await;
    assert_eq!(read["values"][0]["value"], json!({"a": 2}));
    assert_eq!(read["values"][0]["id"], json!(rev));

    let start = mesh.head();
    let delete = json!({"key": "k", "delete": true, "summary": "done with it"});
    let deleted = mesh.ok("milo", "state_set", delete).await;
    assert!(deleted["id"].as_str().unwrap() > rev.as_str());
    let read = mesh
        .ok("milo", "state_observe", json!({"where": {"key": "k"}}))
        .await;
    assert_eq!(read["values"], json!([]));
    let log = mesh.log(start);
    assert_eq!(log.len(), 1);
    assert_eq!(log[0]["rev"], deleted["id"]);
}

// @special: docs/state/L1-state#state state-cas
#[tokio::test]
async fn a_conditional_write_changes_nothing_unless_the_revision_matches() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    let write = |value: i64, expected: &str| json!({"key": "k", "value": value, "summary": "s", "expected_rev": expected});
    mesh.refused("milo", "state_set", write(1, "nope")).await;
    let first = mesh.ok("milo", "state_set", write(1, "")).await;
    let rev = first["id"].as_str().unwrap();
    let start = mesh.head();
    let error = mesh.refused("milo", "state_set", write(2, "")).await;
    assert!(error.contains(rev), "{error}");
    assert_eq!(mesh.head(), start);
    mesh.ok("milo", "state_set", write(2, rev)).await;
    mesh.refused("milo", "state_set", write(3, rev)).await;
    let read = mesh
        .ok("milo", "state_observe", json!({"where": {"key": "k"}}))
        .await;
    assert_eq!(read["values"][0]["value"], 2);

    // A deleted key does not exist.
    let delete = json!({"key": "k", "delete": true, "summary": "s"});
    mesh.ok("milo", "state_set", delete).await;
    mesh.ok("milo", "state_set", write(4, "")).await;
}

// @special: docs/state/L1-state#state state-summary
#[tokio::test]
async fn a_state_write_needs_a_one_line_summary_within_the_limit() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    for (summary, accepted) in [
        (json!("s".repeat(200)), true),
        (json!("s".repeat(201)), false),
        (json!(""), false),
        (json!("two\nlines"), false),
        (json!(null), false),
    ] {
        let state = json!({"key": "k", "value": 1, "summary": summary});
        let result = mesh.call("milo", "state_set", state).await;
        assert_eq!(
            result.get("error").is_none(),
            accepted,
            "{summary} {result}"
        );
    }
    let long = json!({"key": "k", "value": 1, "summary": "s".repeat(201)});
    let error = mesh.refused("milo", "state_set", long).await;
    assert!(error.contains("limits.summary_bytes is 200"), "{error}");
}

// @special: docs/state/L1-state#change-log log-every-write
// @special: docs/state/L1-state#change-log log-pos
// @special: docs/state/L1-state#change-log log-fields
#[tokio::test]
async fn every_kind_of_write_appends_one_numbered_entry() {
    let mesh = Mesh::new();
    let milo = mesh.join("milo").await;
    let start = mesh.head();
    mesh.ok("milo", "join", json!({"summary": "busy"})).await;
    mesh.hold("milo", "a").await;
    mesh.set("milo", "k", json!(1)).await;
    mesh.send("milo", "@nora", "hello").await;
    let watch =
        json!({"where": {"collection": "state", "key": {"matches": "k"}}, "mode": "stream"});
    let watch = mesh.watch("milo", watch).await;

    let log = mesh.log(start);
    let keys: Vec<_> = log
        .iter()
        .map(|entry| json!([entry["collection"], entry["key"]]))
        .collect();
    assert_eq!(
        json!(keys),
        json!([
            ["session", milo],
            ["hold", "a"],
            ["state", "k"],
            ["inbox", "@nora"],
            ["watch", watch]
        ])
    );
    for (entry, pos) in log.iter().zip(start + 1..) {
        assert_eq!(entry["pos"], pos);
        assert_eq!(entry["actor"], json!(milo));
        assert!(entry["rev"].is_string());
        assert_eq!((&entry["refs"], &entry["meta"]), (&json!([]), &json!({})));
        assert!(entry["summary"].as_str().unwrap().len() <= 200);
    }
    assert!(log.is_sorted_by_key(|entry| entry["rev"].as_str().unwrap().to_owned()));
}

// @special: docs/state/L1-state#changes change-id
// @special: docs/state/L1-state#changes change-fields
#[tokio::test]
async fn every_change_is_read_back_with_the_same_fields() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    let first = mesh.set("nora", "first", json!(1)).await;
    let note = |mut args: Value| {
        args["refs"] = json!([first]);
        args["meta"] = json!({"commit": "abc"});
        args
    };
    let start = mesh.head();
    let state = note(json!({"key": "k", "value": 1, "summary": "s"}));
    let state = mesh.ok("nora", "state_set", state).await;
    let take = json!({"take": [note(json!({"pattern": "a", "context": "c"}))]});
    let take = mesh.ok("nora", "hold_set", take).await;
    let send = json!({"targets": ["@a", "@b"], "content": "s"});
    let sent = mesh.ok("nora", "message_send", note(send)).await;

    let values = mesh
        .ok("nora", "state_observe", json!({"where": {"key": "k"}}))
        .await;
    let holds = mesh.ok(
        "nora",
        "hold_observe",
        json!({"where": {"key": {"matches": "a"}}}),
    );
    let inbox = mesh.ok("nora", "message_observe", json!({"where": {"key": "@b"}}));
    for (read, id) in [
        (&values["values"][0], &state["id"]),
        (&holds.await["holds"][0], &take["taken"][0]["id"]),
        (&inbox.await["messages"][0], &sent["id"]),
    ] {
        assert!(id.is_string());
        assert_eq!(&read["id"], id, "{read}");
        assert_eq!(read["actor"], json!(nora));
        assert!(read["time"].is_string());
        assert_eq!(read["refs"], json!([first]));
        assert_eq!(read["meta"], json!({"commit": "abc"}));
    }
    let log = mesh.log(start);
    assert_eq!(log[0]["id"], log[0]["rev"]);
    assert_eq!((&log[2]["id"], &log[3]["id"]), (&sent["id"], &sent["id"]));
    assert_ne!(log[2]["rev"], log[3]["rev"]);
}

// @special: docs/state/L1-state#changes change-set-by-relay
#[tokio::test]
async fn a_request_cannot_set_what_relay_sets() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    for field in ["id", "actor", "time"] {
        let mut state = json!({"key": "k", "value": 1, "summary": "s"});
        let mut take = json!({"pattern": "a", "context": "c"});
        let mut send = json!({"targets": ["a"], "content": "s"});
        for args in [&mut state, &mut take, &mut send] {
            args[field] = json!("mine");
        }
        mesh.refused("milo", "state_set", state).await;
        mesh.refused("milo", "hold_set", json!({"take": [take]}))
            .await;
        mesh.refused("milo", "message_send", send).await;
        mesh.refused("milo", "join", json!({field: "mine"})).await;
    }
}

// @special: docs/state/L1-state#changes refs-optional
// @special: docs/state/L1-state#changes refs-checked
#[tokio::test]
async fn refs_name_only_changes_the_session_can_see() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    let hidden = mesh.set("milo", "hidden", json!(1)).await;
    let open = mesh.set("milo", "open", json!(1)).await;
    mesh.join_scoped(
        "nora",
        &["state/open"],
        &["state/.*", "hold/.*", "inbox/.*"],
    )
    .await;
    let own = mesh.set("nora", "own", json!(1)).await;
    let write = |refs: Value| json!({"key": "k", "value": 1, "summary": "s", "refs": refs});

    mesh.ok("nora", "state_set", write(json!([open, own])))
        .await;
    mesh.ok("nora", "state_set", write(json!(vec![&open; 8])))
        .await;
    let error = mesh.refused("nora", "state_set", write(json!(vec![&open; 9])));
    assert!(error.await.contains("limits.refs is 8"));

    let start = mesh.head();
    let error = async |id: &str| {
        let error = mesh.refused("nora", "state_set", write(json!([id]))).await;
        error.replace(id, "<id>")
    };
    assert_eq!(error(&hidden).await, error("no such id").await);
    let take = json!({"take": [{"pattern": "a", "context": "c", "refs": [hidden]}]});
    mesh.refused("nora", "hold_set", take).await;
    let send = json!({"targets": ["a"], "content": "s", "refs": [hidden]});
    mesh.refused("nora", "message_send", send).await;
    assert_eq!(mesh.head(), start);
}

// @special: docs/state/L1-state#changes refs-checked
#[tokio::test]
async fn a_current_value_can_be_referred_to_after_its_log_entry_is_pruned() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    let old = mesh.set("milo", "old", json!(1)).await;
    let replaced = mesh.set("milo", "k", json!(1)).await;
    mesh.set("milo", "k", json!(2)).await;
    mesh.pass(31 * DAY);
    mesh.join("nora").await;
    let write = |id: &str| json!({"key": "n", "value": 1, "summary": "s", "refs": [id]});
    mesh.ok("nora", "state_set", write(&old)).await;
    mesh.refused("nora", "state_set", write(&replaced)).await;
}

// @special: docs/state/L1-state#changes refs-no-routing
#[tokio::test]
async fn a_ref_brings_nobody_into_the_conversation() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    mesh.hold("nora", "@nora").await;
    let watch =
        json!({"where": {"collection": "inbox", "key": {"matches": "@nora"}}, "mode": "stream"});
    mesh.watch("nora", watch).await;
    let asked = mesh.send("nora", "@milo", "ready?").await;
    mesh.join("milo").await;
    let send = json!({"targets": ["@iris"], "content": "s", "refs": [asked["id"]]});
    let sent = mesh.ok("milo", "message_send", send).await;
    assert_eq!(sent["targets"].as_array().unwrap().len(), 1);
    assert!(mesh.deliveries("nora").await.is_empty());
}

// @special: docs/state/L1-state#metadata meta-where
// @special: docs/state/L1-state#metadata meta-separate
// @special: docs/sessions/L1-sessions#joining join-meta
#[tokio::test]
async fn meta_belongs_to_what_it_was_given_with() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    let meta = async || {
        let read = mesh.ok("nora", "session_observe", json!({"where": {"key": nora}}));
        read.await["sessions"][0]["meta"].clone()
    };
    assert_eq!(meta().await, json!({}));
    let pane = json!({"harness": "pi", "pane": "dx/3"});
    mesh.ok("nora", "join", json!({"meta": pane})).await;
    let start = mesh.head();
    mesh.ok("nora", "join", json!({"meta": pane})).await;
    assert_eq!(mesh.head(), start, "nothing changed, so nothing is written");
    mesh.ok("nora", "join", json!({"summary": "busy"})).await;
    assert_eq!(meta().await, pane);
    mesh.set("nora", "k", json!(1)).await;
    let read = mesh
        .ok("nora", "state_observe", json!({"where": {"key": "k"}}))
        .await;
    assert_eq!(read["values"][0]["meta"], json!({}));
    mesh.ok("nora", "join", json!({"meta": {"pane": "dx/4"}}))
        .await;
    assert_eq!(meta().await, json!({"pane": "dx/4"}));

    for (value, accepted) in [("v".repeat(1023), true), ("v".repeat(1024), false)] {
        let meta = json!({"n": value});
        let state = json!({"key": "k", "value": 1, "summary": "s", "meta": meta});
        let take = json!({"take": [{"pattern": "a", "context": "c", "meta": meta}]});
        let send = json!({"targets": ["a"], "content": "s", "meta": meta});
        for (tool, args) in [
            ("state_set", state),
            ("hold_set", take),
            ("message_send", send),
            ("join", json!({"meta": meta})),
        ] {
            let result = mesh.call("nora", tool, args).await;
            assert_eq!(result.get("error").is_none(), accepted, "{tool} {result}");
        }
    }
    let nested = json!({"key": "k", "value": 1, "summary": "s", "meta": {"n": {"a": 1}}});
    mesh.refused("nora", "state_set", nested).await;
}

// @special: docs/state/L1-state#change-log log-seen
#[tokio::test]
async fn an_entry_records_what_its_actor_had_been_handed() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    let watch =
        json!({"where": {"collection": "state", "key": {"matches": "k"}}, "mode": "stream"});
    mesh.watch("nora", watch).await;
    mesh.join("milo").await;
    let start = mesh.head();
    mesh.set("nora", "mine", json!(0)).await;
    mesh.set("milo", "k", json!(1)).await;
    mesh.set("nora", "mine", json!(1)).await;
    mesh.set("nora", "mine", json!(2)).await;
    let seen: Vec<_> = mesh
        .log(start)
        .iter()
        .filter(|entry| entry["key"] == "mine")
        .map(|entry| entry["seen"].as_i64().unwrap())
        .collect();
    // The second write's response is what carried the delivery.
    assert_eq!(seen[0], seen[1]);
    assert!(seen[2] > seen[1]);
}

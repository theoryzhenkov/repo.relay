mod common;

use common::mesh::Mesh;
use serde_json::json;

// spec: docs/state/L1-state#state-rev
// spec: docs/state/L1-state#state-delete
#[tokio::test]
async fn a_value_carries_the_revision_of_the_write_that_made_it() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    mesh.set("milo", "k", json!(1)).await;
    let rev = mesh.set("milo", "k", json!({"a": 2})).await;
    let read = mesh.ok("milo", "state_observe", json!({"key": "k"})).await;
    assert_eq!(read["values"][0]["value"], json!({"a": 2}));
    assert_eq!(read["values"][0]["rev"], json!(rev));

    let start = mesh.head();
    let delete = json!({"key": "k", "delete": true, "summary": "done with it"});
    let deleted = mesh.ok("milo", "state_set", delete).await;
    assert!(deleted["rev"].as_str().unwrap() > rev.as_str());
    let read = mesh.ok("milo", "state_observe", json!({"key": "k"})).await;
    assert_eq!(read["values"], json!([]));
    let log = mesh.log(start);
    assert_eq!(log.len(), 1);
    assert_eq!(log[0]["rev"], deleted["rev"]);
}

// spec: docs/state/L1-state#state-cas
#[tokio::test]
async fn a_conditional_write_changes_nothing_unless_the_revision_matches() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    let write = |value: i64, expected: &str| json!({"key": "k", "value": value, "summary": "s", "expected_rev": expected});
    mesh.refused("milo", "state_set", write(1, "nope")).await;
    let first = mesh.ok("milo", "state_set", write(1, "")).await;
    let rev = first["rev"].as_str().unwrap();
    let start = mesh.head();
    let error = mesh.refused("milo", "state_set", write(2, "")).await;
    assert!(error.contains(rev), "{error}");
    assert_eq!(mesh.head(), start);
    mesh.ok("milo", "state_set", write(2, rev)).await;
    mesh.refused("milo", "state_set", write(3, rev)).await;
    let read = mesh.ok("milo", "state_observe", json!({"key": "k"})).await;
    assert_eq!(read["values"][0]["value"], 2);

    // A deleted key does not exist.
    let delete = json!({"key": "k", "delete": true, "summary": "s"});
    mesh.ok("milo", "state_set", delete).await;
    mesh.ok("milo", "state_set", write(4, "")).await;
}

// spec: docs/state/L1-state#state-summary
// spec: docs/messages/L1-messages#msg-summary
#[tokio::test]
async fn writes_and_messages_need_a_one_line_summary_within_the_limit() {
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
        let message = json!({"to": ["a"], "kind": "message", "summary": summary, "body": ""});
        for (tool, args) in [("state_set", state), ("message_send", message)] {
            let result = mesh.call("milo", tool, args).await;
            assert_eq!(
                result.get("error").is_none(),
                accepted,
                "{summary} {result}"
            );
        }
    }
    let long = json!({"key": "k", "value": 1, "summary": "s".repeat(201)});
    let error = mesh.refused("milo", "state_set", long).await;
    assert!(error.contains("limits.summary_bytes is 200"), "{error}");
}

// spec: docs/state/L1-state#log-every-write
// spec: docs/state/L1-state#log-pos
// spec: docs/state/L1-state#log-fields
#[tokio::test]
async fn every_kind_of_write_appends_one_numbered_entry() {
    let mesh = Mesh::new();
    let milo = mesh.join("milo").await;
    let start = mesh.head();
    mesh.ok("milo", "join", json!({"status": "busy"})).await;
    mesh.hold("milo", "a").await;
    mesh.set("milo", "k", json!(1)).await;
    mesh.send("milo", "@nora", "hello").await;
    let watch = json!({"collection": "state", "pattern": "k", "mode": "stream"});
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
        assert!(entry["summary"].as_str().unwrap().len() <= 200);
    }
    assert!(log.is_sorted_by_key(|entry| entry["rev"].as_str().unwrap().to_owned()));
}

// spec: docs/state/L1-state#log-cause
#[tokio::test]
async fn an_entry_records_its_cause_and_a_reply_what_it_answers() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    mesh.join("nora").await;
    mesh.hold("nora", "@nora").await;
    let ask = json!({"to": ["@nora"], "kind": "ask", "summary": "ok?", "body": ""});
    let ask = mesh.ok("milo", "message_send", ask).await;
    let start = mesh.head();
    let reply = json!({"thread": ask["thread"], "kind": "reply", "summary": "yes", "body": ""});
    mesh.ok("nora", "message_send", reply).await;
    let caused = json!({"key": "k", "value": 1, "summary": "s", "cause": ask["message"]});
    mesh.ok("nora", "state_set", caused).await;
    mesh.set("nora", "k", json!(2)).await;

    let causes: Vec<_> = mesh
        .log(start)
        .iter()
        .map(|entry| entry["cause"].clone())
        .collect();
    assert_eq!(
        causes,
        [ask["message"].clone(), ask["message"].clone(), json!(null)]
    );
}

// spec: docs/state/L1-state#log-seen
#[tokio::test]
async fn an_entry_records_what_its_actor_had_been_handed() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    let watch = json!({"collection": "state", "pattern": "k", "mode": "stream"});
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

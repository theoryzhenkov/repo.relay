mod common;

use common::mesh::{DAY, Mesh};
use serde_json::json;

// @special: docs/handles/L1-handles#handles handle-string
#[tokio::test]
async fn a_handle_is_any_string_up_to_the_limit() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    for handle in ["@nora", "path:/a b/ü\n?", "(", &"h".repeat(200)] {
        mesh.send("milo", handle, "hi").await;
    }
    let long = json!({"targets": ["h".repeat(201)], "content": "hi"});
    let error = mesh.refused("milo", "message_send", long).await;
    assert!(error.contains("limits.handle_bytes"), "{error}");
}

// @special: docs/handles/L1-handles#handles handle-implicit
#[tokio::test]
async fn a_handle_nobody_ever_held_receives_messages() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    mesh.send("milo", "@future", "for later").await;
    mesh.join("nora").await;
    mesh.hold("nora", "@future").await;
    let inbox = json!({"where": {"key": "@future"}});
    let inbox = mesh.ok("nora", "message_observe", inbox).await;
    assert_eq!(inbox["messages"][0]["content"], "for later");
}

// @special: docs/handles/L1-handles#handles handle-session
#[tokio::test]
async fn a_session_holds_its_own_handle_until_it_ends() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    mesh.join("milo").await;
    let own = format!("session:{nora}");

    mesh.refused("nora", "hold_set", json!({"release": [own]}))
        .await;
    let break_own = json!({"break": [{"holder": nora, "pattern": own}]});
    mesh.refused("milo", "hold_set", break_own).await;
    let sent = mesh.send("milo", &own, "still there?").await;
    assert_eq!(sent["targets"][0]["holders"][0]["session"], json!(nora));

    mesh.ok("nora", "leave", json!({})).await;
    let sent = mesh.send("milo", &own, "gone?").await;
    assert_eq!(sent["targets"][0]["holders"], json!([]));
}

// @special: docs/handles/L1-handles#holds hold-context
#[tokio::test]
async fn a_hold_needs_a_context_within_the_limit() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    for (context, accepted) in [
        (String::new(), false),
        ("c".repeat(500), true),
        ("c".repeat(501), false),
    ] {
        let take = json!({"take": [{"pattern": "a", "context": context}]});
        let result = mesh.call("milo", "hold_set", take).await;
        assert_eq!(result.get("error").is_none(), accepted, "{result}");
    }
    let missing = json!({"take": [{"pattern": "a"}]});
    mesh.refused("milo", "hold_set", missing).await;
}

// @special: docs/handles/L1-handles#holds hold-take
// @special: docs/handles/L1-handles#holds hold-neighbours
// @special: docs/handles/L1-handles#holds hold-complete
#[tokio::test]
async fn a_take_succeeds_and_returns_who_overlaps() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    mesh.ok("nora", "join", json!({"summary": "rewriting the parser"}))
        .await;
    mesh.hold("nora", "@nora").await;
    let take = json!({"take": [{"pattern": "path:src/.*", "context": "parser, until noon"}]});
    mesh.ok("nora", "hold_set", take).await;
    mesh.join("iris").await;
    mesh.hold("iris", "path:docs/.*").await;
    mesh.join("milo").await;

    let taken = mesh.hold("milo", "path:.*/main\\.rs").await;
    assert_eq!(taken["complete"], true);
    let neighbours = taken["neighbours"].as_array().unwrap();
    let from_nora = neighbours
        .iter()
        .find(|neighbour| neighbour["session"] == json!(nora))
        .unwrap();
    assert_eq!(from_nora["summary"], "rewriting the parser");
    assert_eq!(
        from_nora["handles"],
        json!([format!("session:{nora}"), "@nora", "path:src/.*"])
    );
    assert!(from_nora["last_seen"].is_string());
    let holds = from_nora["holds"].as_array().unwrap();
    assert_eq!(holds.len(), 1);
    assert_eq!(holds[0]["pattern"], "path:src/.*");
    assert_eq!(holds[0]["context"], "parser, until noon");
    assert_eq!(holds[0]["decided"], true);
    assert!(holds[0]["time"].is_string());
    let example = holds[0]["example"].as_str().unwrap();
    assert!(example.starts_with("path:src/") && example.ends_with("/main.rs"));

    let free = mesh.hold("milo", "path:tests/a").await;
    assert_eq!(free["neighbours"], json!([]));
}

// @special: docs/handles/L1-handles#patterns pattern-work
#[tokio::test]
async fn an_overlap_too_costly_to_settle_is_reported_as_undecided() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    mesh.hold("nora", "(a{3000})*a").await;
    mesh.join("milo").await;
    let taken = mesh.hold("milo", "(a{2999})*").await;
    let hold = &taken["neighbours"][0]["holds"][0];
    assert_eq!(hold["pattern"], "(a{3000})*a");
    assert_eq!(hold["decided"], false);
    assert_eq!(hold.get("example"), None);
}

// @special: docs/handles/L1-handles#holds hold-neighbours
#[tokio::test]
async fn an_example_longer_than_a_handle_is_left_out() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    mesh.hold("nora", "a{200}|b{201}").await;
    mesh.join("milo").await;
    for (pattern, has_example) in [("a+", true), ("b+", false)] {
        let taken = mesh.hold("milo", pattern).await;
        let hold = &taken["neighbours"][0]["holds"][0];
        assert_eq!(hold["decided"], true);
        assert_eq!(hold.get("example").is_some(), has_example, "{pattern}");
    }
}

// @special: docs/handles/L1-handles#holds hold-retake
#[tokio::test]
async fn taking_again_replaces_the_context_and_checks_again() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    mesh.join("nora").await;
    assert_eq!(mesh.hold("milo", "a").await["neighbours"], json!([]));
    mesh.hold("nora", "a").await;
    let again = json!({"take": [{"pattern": "a", "context": "second"}]});
    let again = mesh.ok("milo", "hold_set", again).await;
    assert_eq!(again["taken"][0]["neighbours"].as_array().unwrap().len(), 1);

    let milo = mesh.join("milo").await;
    let holds = mesh
        .ok(
            "milo",
            "hold_observe",
            json!({"where": {"holder": milo, "key": {"matches": "a"}}}),
        )
        .await;
    assert_eq!(holds["holds"].as_array().unwrap().len(), 1);
    assert_eq!(holds["holds"][0]["context"], "second");
}

// @special: docs/handles/L1-handles#holds hold-no-notify
// @special: docs/handles/L1-handles#holds hold-no-watch
#[tokio::test]
async fn a_take_tells_nobody_and_watches_nothing() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    mesh.hold("nora", "a").await;
    mesh.join("milo").await;
    mesh.hold("milo", "a").await;
    assert!(mesh.deliveries("nora").await.is_empty());

    let watches = async || mesh.ok("milo", "watch_observe", json!({})).await["watches"].clone();
    let before = watches().await;
    mesh.hold("milo", "b").await;
    assert_eq!(watches().await, before);
}

// @special: docs/handles/L1-handles#holds hold-release
#[tokio::test]
async fn a_release_ends_exactly_the_holds_it_names_or_none() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    mesh.hold("nora", "a/1").await;
    mesh.join("milo").await;
    for pattern in ["a/1", "a/[0-9]", "b"] {
        mesh.hold("milo", pattern).await;
    }
    // One it does not hold, though it overlaps, undoes the rest of the call too.
    let start = mesh.head();
    let take = json!([{"pattern": "c", "context": "c"}]);
    for pattern in ["a/.*", "a/2", "("] {
        let release = json!({"release": ["a/1", pattern], "take": take});
        let error = mesh.refused("milo", "hold_set", release).await;
        assert!(error.contains(pattern), "{error}");
    }
    assert_eq!(mesh.head(), start);
    let release = json!({"release": ["a/[0-9]", "a/[0-9]"]});
    let released = mesh.ok("milo", "hold_set", release).await;
    let released = released["released"].as_array().unwrap();
    let patterns: Vec<_> = released.iter().map(|hold| &hold["pattern"]).collect();
    assert_eq!(patterns, ["a/[0-9]"]);
    let left = mesh
        .ok(
            "milo",
            "hold_observe",
            json!({"where": {"key": {"matches": "a/1|b"}}}),
        )
        .await;
    assert_eq!(left["holds"].as_array().unwrap().len(), 3);
}

// @special: docs/handles/L1-handles#holds hold-break
#[tokio::test]
async fn breaking_ends_the_named_hold_and_returns_its_context() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    mesh.hold("nora", "a").await;
    mesh.join_scoped("reader", &[".*"], &["hold/b"]).await;
    let break_ = json!({"break": [{"holder": nora, "pattern": "a"}]});
    mesh.refused("reader", "hold_set", break_.clone()).await;

    mesh.join("milo").await;
    let wrong = json!({"break": [{"holder": nora, "pattern": "a|b"}]});
    mesh.refused("milo", "hold_set", wrong).await;
    let broken = mesh.ok("milo", "hold_set", break_).await;
    assert_eq!(broken["broken"][0]["hold"]["context"], "testing");
    assert_eq!(broken["broken"][0]["hold"]["holder"], json!(nora));
    let left = mesh
        .ok(
            "milo",
            "hold_observe",
            json!({"where": {"key": {"matches": "a"}}}),
        )
        .await;
    assert_eq!(left["holds"], json!([]));
}

// @special: docs/handles/L1-handles#holds hold-no-expiry
#[tokio::test]
async fn a_hold_outlives_the_retention_window_while_its_session_lives() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    mesh.hold("nora", "a").await;
    for _ in 0..4 {
        mesh.pass(20 * DAY);
        mesh.deliveries("nora").await;
    }
    let holds = mesh
        .ok(
            "nora",
            "hold_observe",
            json!({"where": {"key": {"matches": "a"}}}),
        )
        .await;
    assert_eq!(holds["holds"].as_array().unwrap().len(), 1);
}

// @special: docs/handles/L1-handles#holds hold-logged
#[tokio::test]
async fn takes_releases_and_breaks_are_logged_with_their_actor() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    let milo = mesh.join("milo").await;
    let start = mesh.head();
    mesh.hold("nora", "a").await;
    mesh.hold("nora", "b").await;
    mesh.ok("nora", "hold_set", json!({"release": ["a"]})).await;
    let break_ = json!({"break": [{"holder": nora, "pattern": "b"}]});
    mesh.ok("milo", "hold_set", break_).await;

    let log: Vec<_> = mesh
        .log(start)
        .iter()
        .map(|entry| {
            assert_eq!(entry["collection"], "hold");
            json!([entry["key"], entry["data"]["action"], entry["actor"]])
        })
        .collect();
    assert_eq!(
        json!(log),
        json!([
            ["a", "take", nora],
            ["b", "take", nora],
            ["a", "release", nora],
            ["b", "break", milo]
        ])
    );
}

// @special: docs/handles/L1-handles#holds hold-no-transfer
#[tokio::test]
async fn a_hold_cannot_be_given_to_another_session() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    mesh.join("milo").await;
    let transfer = json!({"transfer": [{"pattern": "a", "to": nora}]});
    mesh.refused("milo", "hold_set", transfer).await;
    let take_for = json!({"take": [{"pattern": "a", "context": "c", "session": nora}]});
    mesh.refused("milo", "hold_set", take_for).await;
}

// @special: docs/state/L1-state#changes change-id-shown
#[tokio::test]
async fn releases_breaks_and_leaving_name_their_changes() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    mesh.join("milo").await;
    let taken = mesh.hold("nora", "a").await;
    mesh.hold("nora", "b").await;
    mesh.hold("nora", "c").await;
    let start = mesh.head();
    let released = mesh.ok("nora", "hold_set", json!({"release": ["a"]})).await;
    let break_ = json!({"break": [{"holder": nora, "pattern": "b"}]});
    let broken = mesh.ok("milo", "hold_set", break_).await;
    let left = mesh.ok("nora", "leave", json!({})).await;
    let logged: Vec<_> = mesh.log(start).iter().map(|e| e["id"].clone()).collect();
    assert_eq!(released["released"][0]["id"], logged[0]);
    assert_eq!(broken["broken"][0]["id"], logged[1]);
    assert_ne!(broken["broken"][0]["hold"]["id"], logged[1]);
    assert!(taken["id"].is_string());
    // Leaving releases the other holds, and ends the session last.
    let last = logged.len() - 1;
    assert_eq!(left["released"][1]["id"], logged[last - 1]);
    assert_eq!(left["id"], *logged.last().unwrap());
}

mod common;

use common::mesh::{DAY, Mesh};
use serde_json::{Value, json};

fn state(pattern: &str, mode: &str) -> Value {
    json!({"collection": "state", "pattern": pattern, "mode": mode})
}

// spec: docs/subscriptions/L1-subscriptions#watch-owner
#[tokio::test]
async fn a_watch_is_its_creators_until_cancelled_or_used_up() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    mesh.join("milo").await;
    let watch = mesh.watch("nora", state("k", "stream")).await;
    mesh.refused("milo", "watch_set", json!({"cancel": [watch]}))
        .await;
    let mut once = state("k", "stream");
    once["once"] = json!(true);
    mesh.watch("nora", once).await;

    mesh.set("milo", "k", json!(1)).await;
    assert_eq!(mesh.deliveries("nora").await.len(), 2);
    mesh.set("milo", "k", json!(2)).await;
    let left = mesh.deliveries("nora").await;
    assert_eq!(left.len(), 1);
    assert_eq!(left[0]["watch_id"], json!(watch));
    mesh.ok("nora", "watch_set", json!({"cancel": [watch]}))
        .await;
    mesh.set("milo", "k", json!(3)).await;
    assert!(mesh.deliveries("nora").await.is_empty());
}

// spec: docs/subscriptions/L1-subscriptions#watch-selector
#[tokio::test]
async fn a_selector_combines_a_collection_a_pattern_and_equal_fields() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    mesh.join("milo").await;
    let mut watch = state("task/.*", "stream");
    watch["where"] = json!({"status": "done", "tries": 2});
    mesh.watch("nora", watch).await;
    for (key, value) in [
        ("task/1", json!({"status": "done", "tries": 1})),
        ("other", json!({"status": "done", "tries": 2})),
        ("task/2", json!("done")),
        (
            "task/3",
            json!({"status": "done", "tries": 2, "more": true}),
        ),
    ] {
        mesh.set("milo", key, value).await;
    }
    mesh.send("milo", "task/4", "s").await;
    let deliveries = mesh.deliveries("nora").await;
    assert_eq!(deliveries.len(), 1);
    assert_eq!(deliveries[0]["key"], "task/3");

    let unknown = json!({"create": [{"collection": "watch", "pattern": "a", "mode": "stream"}]});
    mesh.refused("nora", "watch_set", unknown).await;
}

// spec: docs/subscriptions/L1-subscriptions#watch-match
#[tokio::test]
async fn hold_watches_match_overlapping_patterns_and_others_whole_keys() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    mesh.join("milo").await;
    mesh.watch("nora", state("k", "stream")).await;
    mesh.set("milo", "kk", json!(1)).await;
    assert!(mesh.deliveries("nora").await.is_empty());

    let watch = json!({"collection": "hold", "pattern": "path:src/.*", "mode": "stream"});
    mesh.watch("nora", watch).await;
    mesh.hold("milo", "path:.*/main").await;
    mesh.hold("milo", "path:docs/.*").await;
    mesh.ok("milo", "hold_set", json!({"release": ["path:.*/main"]}))
        .await;
    let keys: Vec<_> = mesh
        .deliveries("nora")
        .await
        .iter()
        .map(|delivery| json!([delivery["key"], delivery["summary"]]))
        .collect();
    assert_eq!(
        json!(keys),
        json!([["path:.*/main", "take"], ["path:.*/main", "release"]])
    );
}

// spec: docs/subscriptions/L1-subscriptions#watch-modes
// spec: docs/subscriptions/L1-subscriptions#queue-coalesce
// spec: docs/subscriptions/L1-subscriptions#watch-condition-now
#[tokio::test]
async fn the_modes_deliver_all_the_latest_or_what_holds() {
    let mesh = Mesh::new();
    for name in ["every", "latest", "done", "milo"] {
        mesh.join(name).await;
    }
    let done = json!({"status": "done"});
    mesh.set("milo", "old", done.clone()).await;
    mesh.set("milo", "older", json!({"status": "open"})).await;
    mesh.watch("every", state(".*", "stream")).await;
    mesh.watch("latest", state(".*", "state")).await;
    let mut condition = state(".*", "condition");
    condition["where"] = done.clone();
    let created = mesh
        .ok("done", "watch_set", json!({"create": [condition]}))
        .await;
    let now = created["_deliveries"].as_array().unwrap();
    assert_eq!(now.len(), 1);
    assert_eq!(now[0]["key"], "old");

    mesh.set("milo", "a", json!(1)).await;
    mesh.set("milo", "b", json!(2)).await;
    mesh.set("milo", "a", json!(3)).await;
    mesh.set("milo", "older", done).await;
    assert_eq!(mesh.deliveries("every").await.len(), 4);
    let latest = mesh.summaries("latest").await;
    assert_eq!(latest[..2], ["set 2", "set 3"]);
    assert_eq!(latest.len(), 3);
    let fired = mesh.deliveries("done").await;
    assert_eq!(fired.len(), 1);
    assert_eq!(fired[0]["key"], "older");
}

// spec: docs/subscriptions/L1-subscriptions#watch-since
#[tokio::test]
async fn since_replays_what_was_stored_after_the_position() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    mesh.join("milo").await;
    mesh.set("milo", "k", json!(1)).await;
    let read = mesh.ok("nora", "state_observe", json!({"key": "k"})).await;
    mesh.set("milo", "k", json!(2)).await;
    mesh.set("milo", "k", json!(3)).await;
    for (mode, count) in [("stream", 2), ("state", 1)] {
        let mut watch = state("k", mode);
        watch["since"] = read["pos"].clone();
        let created = mesh
            .ok("nora", "watch_set", json!({"create": [watch]}))
            .await;
        assert_eq!(created["_deliveries"].as_array().unwrap().len(), count);
    }
}

// spec: docs/subscriptions/L1-subscriptions#watch-own
#[tokio::test]
async fn own_changes_are_left_out_except_messages_to_oneself() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    mesh.hold("nora", "@nora").await;
    mesh.watch("nora", state(".*", "stream")).await;
    let inbox = json!({"collection": "inbox", "pattern": ".*", "mode": "stream"});
    mesh.watch("nora", inbox).await;
    mesh.set("nora", "k", json!(1)).await;
    mesh.send("nora", "@milo", "to someone else").await;
    let sent = mesh.send("nora", "@nora", "note to self").await;
    let deliveries = sent["_deliveries"].as_array().unwrap();
    assert_eq!(deliveries.len(), 1);
    assert_eq!(deliveries[0]["summary"], "note to self");
}

// spec: docs/subscriptions/L1-subscriptions#watch-scope
#[tokio::test]
async fn a_watch_sees_only_what_its_session_may_read() {
    let mesh = Mesh::new();
    mesh.join_scoped("bot", &["state/open/.*"], &[]).await;
    mesh.join("milo").await;
    mesh.watch("bot", state(".*", "stream")).await;
    mesh.set("milo", "secret", json!(1)).await;
    mesh.set("milo", "open/a", json!(2)).await;
    let deliveries = mesh.deliveries("bot").await;
    assert_eq!(deliveries.len(), 1);
    assert_eq!(deliveries[0]["key"], "open/a");
}

// spec: docs/subscriptions/L1-subscriptions#queue-session
// spec: docs/subscriptions/L1-subscriptions#queue-once
// spec: docs/subscriptions/L1-subscriptions#queue-replay
#[tokio::test]
async fn one_channel_gets_each_delivery_and_events_can_replay_its_own() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    mesh.join("milo").await;
    mesh.watch("nora", state("k", "stream")).await;
    let read = |cursor: Option<&str>| mesh.store.events(Some("nora"), cursor, 0, 64).unwrap();
    let start = read(None).end.to_string();
    let ids = |cursor: &str| -> Vec<String> {
        let batch = read(Some(cursor));
        batch
            .deliveries
            .into_iter()
            .map(|delivery| delivery.id)
            .collect()
    };

    mesh.set("milo", "k", json!(1)).await;
    mesh.set("milo", "k", json!(2)).await;
    let pushed = ids(&start);
    assert_eq!(pushed.len(), 2);
    assert_ne!(pushed[0], pushed[1]);
    assert!(mesh.deliveries("nora").await.is_empty());

    mesh.set("milo", "k", json!(3)).await;
    assert_eq!(mesh.summaries("nora").await, ["set 3"]);
    // The tool response took the third, so a replay has only the first two.
    assert_eq!(ids(&start), pushed);
}

// spec: docs/subscriptions/L1-subscriptions#queue-gap
#[tokio::test]
async fn unread_deliveries_past_retention_become_a_gap_or_the_current_value() {
    let mesh = Mesh::new();
    for name in ["nora", "milo"] {
        mesh.join(name).await;
    }
    mesh.watch("nora", state("k", "stream")).await;
    let latest = mesh.watch("nora", state("k", "state")).await;
    mesh.set("milo", "k", json!(1)).await;
    mesh.set("milo", "k", json!(2)).await;
    // An open Events stream keeps the session alive without draining the queue.
    let keep_alive = || mesh.store.events(Some("nora"), None, 0, 1).unwrap();
    mesh.pass(16 * DAY);
    keep_alive();
    mesh.deliveries("milo").await;
    mesh.pass(16 * DAY);
    let deliveries = mesh.deliveries("nora").await;
    assert_eq!(deliveries.len(), 2, "{deliveries:?}");
    let (current, gaps): (Vec<_>, Vec<_>) = deliveries
        .iter()
        .partition(|delivery| delivery["watch_id"] == json!(latest));
    assert_eq!(current[0]["summary"], "set 2");
    assert_eq!(gaps[0]["gap"], 2);
    assert_eq!((gaps[0].get("key"), gaps[0].get("change")), (None, None));
}

// spec: docs/interface/L1-interface#events-truncated
#[tokio::test]
async fn a_cursor_older_than_the_retained_queue_restarts_after_what_was_lost() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    mesh.join("milo").await;
    mesh.watch("nora", state("k", "stream")).await;
    let read = |cursor: &str| {
        mesh.store
            .events(Some("nora"), Some(cursor), 0, 64)
            .unwrap()
    };
    mesh.set("milo", "k", json!(1)).await;
    assert_eq!(read("0").deliveries.len(), 1);
    mesh.pass(16 * DAY);
    mesh.set("milo", "k", json!(2)).await;
    assert_eq!(read("1").deliveries.len(), 1);
    mesh.pass(16 * DAY);

    let stale = read("0");
    assert!(stale.deliveries.is_empty());
    let fresh = stale.restart.unwrap().to_string();
    assert_eq!(read(&fresh).deliveries[0].summary, "set 2");
    assert!(read("1").restart.is_none());
}

// spec: docs/interface/L1-interface#channel-attach
// spec: docs/security/L1-security#sec-peer-data
#[tokio::test]
async fn any_response_even_a_refusal_carries_pending_deliveries_with_their_actor() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    let milo = mesh.join("milo").await;
    mesh.watch("nora", state("k", "stream")).await;
    for (tool, args) in [
        ("join", json!({})),
        ("session_observe", json!({})),
        ("hold_set", json!({})),
        ("state_observe", json!({"nonsense": 1})),
    ] {
        mesh.set("milo", "k", json!(tool)).await;
        let result = mesh.call("nora", tool, args).await;
        let deliveries = result["_deliveries"].as_array().unwrap();
        assert_eq!(deliveries.len(), 1, "{tool}");
        assert_eq!(deliveries[0]["actor"], json!(milo));
    }
}

// spec: docs/interface/L1-interface#channel-wait
#[tokio::test]
async fn wait_returns_at_once_or_blocks_until_a_delivery_or_the_timeout() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    mesh.join("milo").await;
    mesh.watch("nora", state("k", "stream")).await;
    // Longer than any clock can express, so only a delivery ends the wait.
    let forever = json!({"timeout_ms": u64::MAX});
    mesh.set("milo", "k", json!(1)).await;
    let pending = mesh.ok("nora", "wait", forever.clone()).await;
    assert_eq!(pending["_deliveries"][0]["summary"], "set 1");

    let (woken, ()) = tokio::join!(mesh.ok("nora", "wait", forever), async {
        tokio::task::yield_now().await;
        mesh.set("milo", "k", json!(2)).await;
    });
    assert_eq!(woken["_deliveries"][0]["summary"], "set 2");
    assert_eq!(woken["timed_out"], false);
    let idle = mesh.ok("nora", "wait", json!({"timeout_ms": 5})).await;
    assert_eq!(idle["timed_out"], true);
}

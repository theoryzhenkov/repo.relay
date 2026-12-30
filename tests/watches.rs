mod common;

use common::mesh::{DAY, Mesh};
use serde_json::{Value, json};

fn state(pattern: &str, mode: &str) -> Value {
    json!({"where": {"collection": "state", "key": {"matches": pattern}}, "mode": mode})
}

// @special: docs/subscriptions/L1-subscriptions#watches watch-owner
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
    let both = mesh.deliveries("nora").await;
    assert_eq!(both.len(), 1);
    assert_eq!(both[0]["watches"].as_array().unwrap().len(), 2);
    mesh.set("milo", "k", json!(2)).await;
    let left = mesh.deliveries("nora").await;
    assert_eq!(left.len(), 1);
    assert_eq!(left[0]["watches"], json!([watch]));
    mesh.ok("nora", "watch_set", json!({"cancel": [watch]}))
        .await;
    mesh.set("milo", "k", json!(3)).await;
    assert!(mesh.deliveries("nora").await.is_empty());
}

// @special: docs/subscriptions/L1-subscriptions#watches watch-where
#[tokio::test]
async fn a_watch_names_one_collection_and_says_something_about_its_key() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    mesh.join("milo").await;
    let mut watch = state("task/.*", "stream");
    watch["where"]["value.status"] = json!("done");
    watch["where"]["value.tries"] = json!(2);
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

    for conditions in [
        json!({"key": "a"}),
        json!({"collection": "state"}),
        json!({"collection": "hold", "action": "take"}),
        json!({"collection": "inbox", "actor": "me"}),
        json!({"collection": "watch", "key": "a"}),
        json!({"collection": {"not": "state"}, "key": "a"}),
        json!({"collection": {"matches": "state|hold"}, "key": "a"}),
    ] {
        let create = json!({"create": [{"where": conditions}]});
        let error = mesh.refused("nora", "watch_set", create).await;
        assert!(
            error.contains("`collection`") || error.contains("`key`"),
            "{error}"
        );
    }
    for field in ["collection", "pattern", "urgency"] {
        let mut watch = state("a", "stream");
        watch[field] = json!("state");
        mesh.refused("nora", "watch_set", json!({"create": [watch]}))
            .await;
    }
}

// @special: docs/subscriptions/L1-subscriptions#watches watch-default-actor
// @special: docs/subscriptions/L1-subscriptions#watches watch-default-mode
// @special: docs/subscriptions/L1-subscriptions#watches watch-returned
#[tokio::test]
async fn a_watch_is_returned_in_full_and_can_be_sent_back() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    mesh.unwatch("nora").await;
    let not_me = json!({"not": "me"});
    let mut asked = Vec::new();
    for collection in ["session", "hold", "state", "inbox"] {
        asked.push(json!({"where": {"collection": collection, "key": "k"}}));
    }
    asked.push(json!({"where": {"collection": "state", "key": "k", "actor": "me"}, "mode": "state", "once": true}));
    let created = mesh.ok("nora", "watch_set", json!({"create": asked})).await;
    let created = created["created"].as_array().unwrap().clone();
    let observed = mesh.ok("nora", "watch_observe", json!({})).await;
    assert_eq!(observed["watches"], json!(created));

    for (watch, actor) in created.iter().zip([
        Some(&not_me),
        Some(&not_me),
        Some(&not_me),
        None,
        Some(&json!("me")),
    ]) {
        assert_eq!(watch["where"].get("actor"), actor, "{watch}");
        let mut again = watch.clone();
        let id = again.as_object_mut().unwrap().remove("watch").unwrap();
        assert!(id.is_string());
        let resent = mesh
            .ok("nora", "watch_set", json!({"create": [again]}))
            .await;
        let mut resent = resent["created"][0].clone();
        resent.as_object_mut().unwrap().remove("watch");
        assert_eq!(resent, again);
    }
    assert_eq!(
        created[0],
        json!({"watch": created[0]["watch"], "where": {"collection": "session", "key": "k", "actor": not_me}, "mode": "stream", "once": false})
    );
}

// @special: docs/subscriptions/L1-subscriptions#conditions where-pattern
#[tokio::test]
async fn hold_watches_match_overlapping_patterns_and_others_whole_keys() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    mesh.join("milo").await;
    mesh.watch("nora", state("k", "stream")).await;
    mesh.set("milo", "kk", json!(1)).await;
    assert!(mesh.deliveries("nora").await.is_empty());

    let watch = json!({"where": {"collection": "hold", "key": {"matches": "path:src/.*"}}, "mode": "stream"});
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

// @special: docs/subscriptions/L1-subscriptions#watches watch-modes
// @special: docs/subscriptions/L1-subscriptions#delivery queue-coalesce
// @special: docs/subscriptions/L1-subscriptions#watches watch-condition-now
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
    condition["where"]["value.status"] = json!("done");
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

// @special: docs/subscriptions/L1-subscriptions#watches watch-since
#[tokio::test]
async fn since_replays_what_was_stored_after_the_position() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    mesh.join("milo").await;
    mesh.set("milo", "k", json!(1)).await;
    let read = mesh
        .ok("nora", "state_observe", json!({"where": {"key": "k"}}))
        .await;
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

// @special: docs/subscriptions/L1-subscriptions#watches watch-no-hidden
// @special: docs/subscriptions/L1-subscriptions#watches watch-default-actor
#[tokio::test]
async fn own_changes_are_left_out_only_by_a_condition_the_watch_shows() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    mesh.join("milo").await;
    mesh.watch("nora", state(".*", "stream")).await;
    let inbox = json!({"where": {"collection": "inbox", "key": {"matches": ".*"}}});
    mesh.watch("nora", inbox).await;
    mesh.set("nora", "k", json!(1)).await;
    // A message to anyone matches an inbox watch without a condition on `actor`.
    let sent = mesh.send("nora", "@milo", "to someone else").await;
    let deliveries = sent["_deliveries"].as_array().unwrap();
    assert_eq!(deliveries.len(), 1);
    assert_eq!(deliveries[0]["summary"], "to someone else");

    let mut mine = state("k", "stream");
    mine["where"]["actor"] = json!("me");
    let mine = mesh.watch("nora", mine).await;
    mesh.set("milo", "k", json!(2)).await;
    assert_eq!(mesh.summaries("nora").await, ["set 2"]);
    let written = mesh
        .ok(
            "nora",
            "state_set",
            json!({"key": "k", "value": 3, "summary": "s"}),
        )
        .await;
    let deliveries = written["_deliveries"].as_array().unwrap();
    assert_eq!(deliveries.len(), 1);
    assert_eq!(deliveries[0]["watches"], json!([mine]));
    assert_eq!(deliveries[0]["change"], written["id"]);

    let mut all = state("all", "stream");
    all["where"]["actor"] = json!({"matches": ".*"});
    let all = mesh.watch("nora", all).await;
    let set = json!({"key": "all", "value": 1, "summary": "s"});
    let written = mesh.ok("nora", "state_set", set).await;
    assert_eq!(written["_deliveries"][0]["watches"], json!([all]));
}

// @special: docs/subscriptions/L1-subscriptions#watches watch-scope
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

// @special: docs/subscriptions/L1-subscriptions#delivery queue-session
// @special: docs/subscriptions/L1-subscriptions#delivery queue-once
// @special: docs/subscriptions/L1-subscriptions#delivery queue-replay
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

// @special: docs/subscriptions/L1-subscriptions#delivery queue-session
// @special: docs/subscriptions/L1-subscriptions#delivery queue-coalesce
#[tokio::test]
async fn a_newer_value_takes_only_state_watches_off_an_older_delivery() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    mesh.join("milo").await;
    let latest = mesh.watch("nora", state(".*", "state")).await;
    mesh.set("milo", "a", json!(1)).await;
    let every = mesh.watch("nora", state("k", "stream")).await;
    for value in 1..=3 {
        mesh.set("milo", "k", json!(value)).await;
    }
    mesh.set("milo", "a", json!(2)).await;
    let deliveries = mesh.deliveries("nora").await;
    let shown = deliveries
        .iter()
        .map(|it| json!([it["key"], it["summary"], it["watches"]]));
    assert_eq!(
        json!(shown.collect::<Vec<_>>()),
        json!([
            ["k", "set 1", [every]],
            ["k", "set 2", [every]],
            ["k", "set 3", [latest, every]],
            ["a", "set 2", [latest]],
        ])
    );
}

// @special: docs/subscriptions/L1-subscriptions#conditions where-fields
// @special: docs/subscriptions/L1-subscriptions#conditions where-operators
// @special: docs/subscriptions/L1-subscriptions#watches watch-modes
#[tokio::test]
async fn an_inbox_watch_goes_by_any_target_and_who_holds_one_now() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    let iris = mesh.join("iris").await;
    mesh.join("milo").await;
    mesh.unwatch("nora").await;
    let since = mesh.head();
    let send = async |targets: Value, content: &str| {
        let send = json!({"targets": targets, "content": content});
        mesh.ok("milo", "message_send", send).await;
    };
    send(json!(["a", "b"]), "early").await;
    mesh.hold("nora", "b").await;
    mesh.hold("iris", "c").await;

    let count = async |conditions: Value| {
        let mut conditions = conditions;
        conditions["collection"] = json!("inbox");
        let watch = json!({"create": [{"where": conditions, "since": since}]});
        let created = mesh.ok("nora", "watch_set", watch).await;
        created["_deliveries"].as_array().map_or(0, Vec::len)
    };
    send(json!(["b", "c"]), "both").await;
    send(json!(["d"]), "nobody's").await;
    for (conditions, expected) in [
        (json!({"key": "a"}), 1),
        (json!({"key": "b"}), 2),
        (json!({"key": {"matches": "a|c"}}), 2),
        (json!({"key": {"not": "b"}}), 1),
        // A watch goes by today's holders, for old messages too.
        (json!({"holder": "me"}), 2),
        (json!({"holder": nora}), 2),
        (json!({"holder": iris}), 1),
        (json!({"holder": {"not": iris}}), 2),
        (json!({"holder": {"matches": ".*"}}), 2),
        (json!({"holder": {"matches": iris}}), 1),
        (json!({"holder": "me", "key": "c"}), 1),
    ] {
        assert_eq!(count(conditions.clone()).await, expected, "{conditions}");
    }

    for mode in ["state", "condition"] {
        let watch = json!({"where": {"collection": "inbox", "key": "a"}, "mode": mode});
        let error = mesh
            .refused("nora", "watch_set", json!({"create": [watch]}))
            .await;
        assert!(error.contains("`stream`"), "{error}");
    }
    let read = json!({"where": {"key": "a", "holder": "me"}});
    mesh.refused("nora", "message_observe", read).await;
}

// @special: docs/subscriptions/L1-subscriptions#delivery queue-gap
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
        .partition(|delivery| delivery["watches"] == json!([latest]));
    assert_eq!(current[0]["summary"], "set 2");
    assert_eq!(gaps[0]["gap"], 2);
    assert_eq!((gaps[0].get("key"), gaps[0].get("change")), (None, None));
}

// @special: docs/interface/L1-interface#events events-truncated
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

// @special: docs/interface/L1-interface#channels channel-attach
// @special: docs/security/L1-security#security sec-peer-data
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

// @special: docs/interface/L1-interface#channels channel-wait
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

//! Nodes and their hub: what they exchange, and what each side refuses.

mod common;

use std::sync::atomic::Ordering;
use std::time::Duration;

use common::{
    TestHub,
    mesh::{DAY, MINUTE, Member, Mesh},
};
use relay::{
    rev,
    store::{Cas, Entry, Reply, Request, Verdict},
};
use serde_json::{Value, json};

fn cas(key: &str, value: Value, expected_rev: &str) -> Value {
    json!({"key": key, "value": value, "summary": "cas", "expected_rev": expected_rev})
}

/// Why a node's results say they are incomplete.
async fn why(node: &Member) -> String {
    let listed = node.ok("me", "session_observe", json!({})).await;
    assert_eq!(listed["complete"], false, "{listed}");
    listed["incomplete"].as_str().unwrap().to_owned()
}

/// The hub's entries as they travel.
fn entries_of(store: &Mesh) -> Vec<Entry> {
    store.log_raw()
}

fn state_entry(actor: &str, key: &str, value: Value, rev: String) -> Entry {
    Entry {
        pos: 0,
        id: rev.clone(),
        rev,
        collection: "state".into(),
        key: key.into(),
        actor: actor.into(),
        summary: "write".into(),
        refs: Vec::new(),
        meta: Default::default(),
        seen: 0,
        data: json!({"value": value}),
    }
}

// @special: docs/topology/L1-topology#hub hub-forward
// @special: docs/topology/L1-topology#nodes node-reconnect
// @special: docs/topology/L1-topology#sync sync-offline
// @special: docs/topology/L1-topology#sync sync-complete
#[tokio::test(start_paused = true)]
async fn a_cut_off_node_works_alone_and_catches_up_later() {
    let hub = Mesh::new();
    let (a, b) = (Member::joined(&hub).await, Member::joined(&hub).await);
    let rev = a.set("me", "k", json!(1)).await;
    b.settle().await;
    assert_eq!(b.value("me", "k").await, 1);

    a.cut(true);
    a.settle_cut().await;
    let read = a
        .ok("me", "state_observe", json!({"where": {"key": "k"}}))
        .await;
    assert_eq!(
        (&read["values"][0]["value"], &read["complete"]),
        (&json!(1), &json!(false))
    );
    assert_eq!(read["incomplete"], "the hub cannot be reached");
    let taken = a.hold("me", "file:a").await;
    assert_eq!(
        (&taken["complete"], &taken["incomplete"]),
        (&json!(false), &json!("the hub cannot be reached"))
    );
    let log = a.store.log(Some(&a.token), 0).unwrap();
    assert_eq!(log["incomplete"], "the hub cannot be reached");
    assert_eq!(a.send("me", "file:a", "offline").await["complete"], false);
    let refused = a.refused("me", "state_set", cas("k", json!(2), &rev)).await;
    assert!(refused.contains("needs the hub"), "{refused}");
    assert_eq!(a.value("me", "k").await, 1);
    a.set("me", "k", json!(3)).await;
    assert_eq!(b.value("me", "k").await, 1);

    a.cut(false);
    a.settle().await;
    b.settle().await;
    assert_eq!(b.value("me", "k").await, 3);
    assert_eq!(a.current(), b.current());
    assert_eq!(a.current(), hub.current());
    let inbox = b
        .ok("me", "message_observe", json!({"where": {"key": "file:a"}}))
        .await;
    assert_eq!(inbox["messages"][0]["content"], "offline");
    assert_eq!(inbox["complete"], true);
    assert_eq!(inbox.get("incomplete"), None);
    assert_eq!(a.hold("me", "file:b").await.get("incomplete"), None);
    let log = a.store.log(Some(&a.token), 0).unwrap();
    assert_eq!(
        (&log["complete"], log.get("incomplete")),
        (&json!(true), None)
    );
}

// @special: docs/topology/L1-topology#sync sync-incomplete
#[tokio::test(start_paused = true)]
async fn a_node_says_when_it_is_still_catching_up() {
    let hub = Mesh::new();
    let mut a = Member::wide(&hub);
    a.wire.stalled.store(true, Ordering::Relaxed);
    a.join("me").await;
    let why_now = why(&a).await;
    assert!(why_now.contains("has not reached its hub"), "{why_now}");
    a.connect();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let why_now = why(&a).await;
    assert!(why_now.contains("still catching up"), "{why_now}");
    let taken = a.hold("me", "file:a").await;
    assert_eq!(taken["incomplete"], why_now);
    a.wire.stalled.store(false, Ordering::Relaxed);
    a.in_step().await;

    // A result that failed because nothing could be read blames no hub.
    a.cut(true);
    a.settle_cut().await;
    let failed = a.call("nobody", "session_observe", json!({})).await;
    assert!(failed["error"].is_string(), "{failed}");
    assert_eq!(
        (failed.get("complete"), failed.get("incomplete")),
        (None, None)
    );
}

// @special: docs/topology/L1-topology#nodes node-reconnect
#[tokio::test(start_paused = true)]
async fn retries_slow_down_to_the_configured_pause() {
    let hub = Mesh::new();
    let a = Member::joined(&hub).await;
    a.cut(true);
    a.wire.tries.lock().unwrap().clear();
    let longest = a.store.config().node.reconnect_backoff_max;
    tokio::time::sleep(longest * 10).await;
    let tries = a.wire.tries.lock().unwrap().clone();
    let pauses: Vec<Duration> = tries.windows(2).map(|pair| pair[1] - pair[0]).collect();
    assert!(pauses[1] < longest / 8, "{pauses:?}");
    assert!(
        pauses
            .iter()
            .all(|pause| *pause <= longest + Duration::from_millis(5))
    );
    assert!(*pauses.last().unwrap() >= longest);
}

// @special: docs/topology/L1-topology#hub hub-order
// @special: docs/handles/L1-handles#holds hold-complete
#[tokio::test(start_paused = true)]
async fn of_two_overlapping_takes_at_once_one_sees_the_other() {
    let hub = Mesh::new();
    let (a, b) = (Member::joined(&hub).await, Member::joined(&hub).await);
    for round in 0..20 {
        let pattern = format!("file:{round}/.*");
        let (from_a, from_b) = tokio::join!(a.hold("me", &pattern), b.hold("me", &pattern));
        assert_eq!(
            (&from_a["complete"], &from_b["complete"]),
            (&json!(true), &json!(true))
        );
        let seen = |taken: &Value| taken["neighbours"].as_array().unwrap().len();
        assert!(seen(&from_a) + seen(&from_b) >= 1, "{from_a} {from_b}");
    }
}

// @special: docs/topology/L1-topology#hub hub-order
// @special: docs/state/L1-state#state state-cas
#[tokio::test(start_paused = true)]
async fn one_of_two_compare_and_sets_wins() {
    let hub = Mesh::new();
    let (a, b) = (Member::joined(&hub).await, Member::joined(&hub).await);
    let mut rev = String::new();
    for round in 0..20 {
        let (from_a, from_b) = tokio::join!(
            a.call("me", "state_set", cas("k", json!(round), &rev)),
            b.call("me", "state_set", cas("k", json!(round), &rev)),
        );
        let (won, lost) = match from_a["error"].is_null() {
            true => (from_a, from_b),
            false => (from_b, from_a),
        };
        assert!(won["error"].is_null(), "{won}");
        assert!(
            lost["error"]
                .as_str()
                .unwrap()
                .contains("nothing was written")
        );
        rev = won["id"].as_str().unwrap().to_owned();
    }
}

// @special: docs/topology/L1-topology#hub hub-order
#[tokio::test(start_paused = true)]
async fn a_compare_and_set_from_a_slow_clock_still_wins() {
    let hub = Mesh::new();
    let (a, b) = (Member::joined(&hub).await, Member::joined(&hub).await);
    b.pass(MINUTE);
    b.set("me", "k", json!(1)).await;
    b.settle().await;
    let deleted = json!({"key": "k", "delete": true, "summary": "delete"});
    b.ok("me", "state_set", deleted).await;
    // Before a hears of the delete, which has a higher revision than its stamp.
    let written = a.ok("me", "state_set", cas("k", json!(2), "")).await;
    b.settle().await;
    assert_eq!(b.value("me", "k").await, 2);
    assert_eq!(written["complete"], true);
}

// @special: docs/topology/L1-topology#hub hub-order
// @special: docs/topology/L1-topology#sync sync-offline
// @special: docs/topology/L1-topology#hub hub-repeat
#[tokio::test(start_paused = true)]
async fn a_compare_and_set_whose_answer_is_lost_arrives_later() {
    let hub = Mesh::new();
    let a = Member::joined(&hub).await;
    a.wire.deaf.store(true, Ordering::Relaxed);
    let refused = a.refused("me", "state_set", cas("k", json!(1), "")).await;
    assert!(refused.contains("is unknown"), "{refused}");
    assert_eq!(a.value("me", "k").await, Value::Null);
    a.wire.deaf.store(false, Ordering::Relaxed);
    a.settle().await;
    assert_eq!(a.value("me", "k").await, 1);
}

// @special: docs/topology/L1-topology#sync sync-once
// @special: docs/topology/L1-topology#hub hub-repeat
#[tokio::test]
async fn a_repeated_exchange_answers_a_compare_and_set_the_same() {
    let hub = Mesh::new();
    let a = Member::wide(&hub);
    let me = a.join("me").await;
    a.sync();
    let entry = state_entry(
        &me,
        "k",
        json!(1),
        rev::next("", 1_800_000_000_500, "00000001"),
    );
    let request = Request {
        cas: Some(Cas {
            entry,
            expected_rev: String::new(),
            may_read: true,
        }),
        ..a.store.outgoing().unwrap()
    };
    let credential = Some(a.wire.credential.as_str());
    for _ in 0..2 {
        let reply = hub.store.serve(credential, &request).unwrap();
        assert_eq!(reply.cas, Some(Verdict::Applied));
    }
    assert_eq!(
        hub.log(0)
            .iter()
            .filter(|entry| entry["key"] == "k")
            .count(),
        1
    );
}

// @special: docs/topology/L1-topology#sync sync-skew
// @special: docs/topology/L1-topology#sync sync-complete
#[tokio::test(start_paused = true)]
async fn entries_from_a_fast_clock_wait_until_the_hub_gets_there() {
    let hub = Mesh::new();
    let a = Member::joined(&hub).await;
    a.pass(6 * MINUTE);
    a.set("me", "k", json!(1)).await;
    tokio::time::sleep(Duration::from_secs(120)).await;
    assert!(!a.is_complete().await);
    assert!(
        !hub.current()
            .iter()
            .any(|value| value.starts_with("state/k"))
    );
    let refused = a.refused("me", "state_set", cas("j", json!(1), "")).await;
    assert!(refused.contains("max_clock_skew"), "{refused}");
    let why = why(&a).await;
    assert!(
        why.contains("refuses entries") && why.contains("clock"),
        "{why}"
    );

    hub.pass(2 * MINUTE);
    a.settle().await;
    assert!(
        hub.current()
            .iter()
            .any(|value| value.starts_with("state/k"))
    );
}

// @special: docs/topology/L1-topology#sync sync-expired
// @special: docs/topology/L1-topology#retention retention-prune
#[tokio::test]
async fn entries_that_expired_unsent_are_counted_except_current_values() {
    let hub = Mesh::new();
    let a = Member::wide(&hub);
    a.join("me").await;
    a.sync();
    a.set("me", "k", json!("old")).await;
    a.set("me", "k", json!("new")).await;
    a.send("me", "file:a", "never sent").await;
    for _ in 0..8 {
        a.pass(5 * DAY);
        hub.pass(5 * DAY);
        a.ok("me", "session_observe", json!({})).await;
    }
    let reports = a.sync();
    assert_eq!(
        reports,
        ["dropped 2 unsent entries older than retention.window"]
    );
    assert!(a.sync().is_empty());
    assert!(hub.current().iter().any(|value| value.contains("\"new\"")));
    assert_eq!(hub.current(), a.current());
}

/// A node that has the value `k` of another, then misses its deletion for so
/// long that the hub forgets it. The node also wrote `mine` meanwhile.
async fn long_away(hub: &Mesh) -> (Member, Member) {
    let (a, b) = (Member::wide(hub), Member::wide(hub));
    a.join("me").await;
    b.join("me").await;
    a.set("me", "k", json!(1)).await;
    a.set("me", "stays", json!(1)).await;
    a.sync();
    b.sync();
    b.set("me", "mine", json!(1)).await;
    let deleted = json!({"key": "k", "delete": true, "summary": "delete"});
    a.ok("me", "state_set", deleted).await;
    for _ in 0..9 {
        for mesh in [hub, &a, &b] {
            mesh.pass(5 * DAY);
        }
        a.ok("me", "session_observe", json!({})).await;
        b.ok("me", "session_observe", json!({})).await;
        a.sync();
    }
    (a, b)
}

// @special: docs/topology/L1-topology#sync sync-forgotten
#[tokio::test]
async fn a_node_away_for_longer_than_the_window_learns_what_ended() {
    let hub = Mesh::new();
    let (a, b) = long_away(&hub).await;
    assert_eq!(b.value("me", "k").await, 1);
    assert!(b.exchange().1.current.is_some());
    b.sync();
    a.sync();
    assert_eq!(b.value("me", "k").await, Value::Null);
    assert_eq!(a.value("me", "k").await, Value::Null);
    for node in [&a, &b] {
        assert_eq!(node.value("me", "mine").await, 1);
        assert_eq!(node.value("me", "stays").await, 1);
    }
    assert_eq!(a.current(), hub.current());
    assert_eq!(b.current(), hub.current());
}

// @special: docs/topology/L1-topology#sync sync-forgotten
#[tokio::test]
async fn a_new_or_rolled_back_hub_takes_nothing_from_a_node() {
    let hub = Mesh::new();
    let a = Member::wide(&hub);
    let mut b = Member::wide(&hub);
    a.join("me").await;
    b.join("me").await;
    a.sync();
    // Enough that catching up takes several exchanges, then something the hub
    // will have forgotten by the time it is rolled back to.
    for key in ["large/1", "large/2"] {
        let write = json!({"key": key, "value": "x".repeat(700_000), "summary": "large"});
        a.ok("me", "state_set", write).await;
    }
    a.set("me", "gone", json!(1)).await;
    let deleted = json!({"key": "gone", "delete": true, "summary": "delete"});
    a.ok("me", "state_set", deleted).await;
    for _ in 0..9 {
        for mesh in [&hub, &*a, &*b] {
            mesh.pass(5 * DAY);
        }
        a.ok("me", "session_observe", json!({})).await;
        b.ok("me", "session_observe", json!({})).await;
        a.sync();
        b.sync();
    }
    let backup = hub.dir.path().join("backup.db");
    let path = hub.dir.path().join(relay::store::FILE);
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute("VACUUM INTO ?", [backup.to_str().unwrap()])
        .unwrap();
    drop(db);
    a.set("me", "k", json!(1)).await;
    a.sync();
    b.sync();

    let restored = Mesh::from_backup(&backup, &hub);
    b.wire.hub = restored.store.clone();
    b.sync();
    assert_eq!(b.value("me", "k").await, 1, "after a rollback");

    let new = Mesh::new();
    new.set_clock(&hub);
    let member = Member::wide(&new);
    b.wire = member.wire.clone();
    b.sync();
    assert_eq!(b.value("me", "k").await, 1, "behind a new hub");
    assert!(
        new.current()
            .iter()
            .any(|value| value.starts_with("session/"))
    );
}

// @special: docs/topology/L1-topology#nodes node-scope
// @special: docs/topology/L1-topology#nodes node-sessions
// @special: docs/security/L1-security#security sec-scope
#[tokio::test]
async fn the_hub_holds_a_node_to_its_recorded_scope() {
    let hub = Mesh::new();
    let wide = Member::wide(&hub);
    let holder = wide.join("me").await;
    wide.set("me", "secret", json!(1)).await;
    wide.set("me", "open/a", json!(1)).await;
    wide.hold("me", "file:a").await;
    let theirs = wide.send("me", "open/a", "theirs").await;
    wide.sync();

    let narrow = Member::new(&hub, &["(state|inbox)/open/.*"], &["(state|inbox)/open/.*"]);
    let me = narrow.join("me").await;
    // The session's token allows everything, the node does not.
    assert!(narrow.sync().is_empty());
    let refused = narrow
        .refused(
            "me",
            "state_set",
            json!({"key": "secret", "value": 2, "summary": "s"}),
        )
        .await;
    assert!(refused.contains("node's credential"), "{refused}");
    let take = json!({"take": [{"pattern": "file:a", "context": "c"}]});
    narrow.refused("me", "hold_set", take).await;
    narrow
        .refused("me", "state_observe", json!({"where": {"key": "secret"}}))
        .await;
    assert_eq!(narrow.value("me", "open/a").await, 1);
    let foreign: Vec<_> = narrow
        .log_raw()
        .into_iter()
        .filter(|entry| entry.actor != me)
        .collect();
    assert_eq!(
        foreign.iter().map(|entry| &*entry.key).collect::<Vec<_>>(),
        ["open/a", ""]
    );

    // A node that ignores its scope, or claims another's session, gets nowhere.
    let stamp = |n: u64| rev::next("", 1_800_000_000_900 + n, "0000000f");
    let hold = |actor: &str, action: &str, session: &str, key: &str, n| Entry {
        collection: "hold".into(),
        data: json!({"action": action, "session": session, "context": "c"}),
        ..state_entry(actor, key, json!(0), stamp(n))
    };
    let message = |targets: Value, n| Entry {
        collection: "inbox".into(),
        data: json!({"targets": targets, "content": "forged"}),
        ..state_entry(&me, "", json!(0), stamp(n))
    };
    let forged = vec![
        state_entry(&me, "secret", json!(2), stamp(1)),
        state_entry(&holder, "open/a", json!(2), stamp(2)),
        hold(&me, "break", &holder, "file:a", 3),
        hold(&me, "release", &holder, "file:a", 4),
        hold(&me, "take", &me, "file:a", 5),
        hold(&me, "take", &holder, "open/x", 6),
        Entry {
            rev: "zz".into(),
            ..state_entry(&me, "open/b", json!(2), String::new())
        },
        Entry {
            collection: "session".into(),
            ..state_entry(&me, &holder, json!(2), stamp(7))
        },
        Entry {
            id: stamp(1),
            ..state_entry(&me, "open/b", json!(2), stamp(8))
        },
        Entry {
            collection: "inbox".into(),
            id: theirs["id"].as_str().unwrap().into(),
            data: json!({"targets": ["open/b"], "content": "forged"}),
            ..state_entry(&me, "", json!(2), stamp(9))
        },
        message(json!(["open/b", "secret"]), 10),
        message(json!([]), 11),
        message(json!(["open/b", 1]), 12),
    ];
    let before = hub.current();
    let request = Request {
        entries: forged,
        ..narrow.store.outgoing().unwrap()
    };
    let reply = hub
        .store
        .serve(Some(&narrow.wire.credential), &request)
        .unwrap();
    assert_eq!(
        (reply.taken, reply.refused.len()),
        (13, 13),
        "{:?}",
        reply.refused
    );
    assert_eq!(hub.current(), before);
}

// @special: docs/subscriptions/L1-subscriptions#conditions where-fields
#[tokio::test]
async fn the_hub_refuses_a_watch_whose_conditions_it_would_not_take() {
    let hub = Mesh::new();
    let node = Member::wide(&hub);
    let me = node.join("me").await;
    node.sync();
    let watch = |conditions: Value, n: u64| Entry {
        collection: "watch".into(),
        data: json!({
            "action": "create",
            "selector": {"where": conditions, "mode": "stream", "once": false},
            "read": [[".*"]],
        }),
        ..state_entry(
            &me,
            &format!("w{n}"),
            json!(0),
            rev::next("", 1_800_000_000_900 + n, "0000000f"),
        )
    };
    let entries = vec![
        watch(json!({"collection": "state", "key": "k", "kind": "x"}), 1),
        watch(json!({"collection": "state"}), 2),
        watch(json!({"key": "k"}), 3),
        watch(json!({"collection": "state", "key": {"matches": "("}}), 4),
        watch(json!({"collection": "state", "key": {"in": []}}), 5),
        watch(json!({"collection": "state", "key": "k"}), 6),
    ];
    let request = Request {
        entries,
        ..node.store.outgoing().unwrap()
    };
    let credential = Some(node.wire.credential.as_str());
    let reply = hub.store.serve(credential, &request).unwrap();
    assert_eq!(
        (reply.taken, reply.refused.len()),
        (6, 5),
        "{:?}",
        reply.refused
    );
}

fn ask(entry: Entry, expected_rev: &str) -> Option<Cas> {
    Some(Cas {
        entry,
        expected_rev: expected_rev.into(),
        may_read: true,
    })
}

// @special: docs/topology/L1-topology#hub hub-cas-scope
// @special: docs/state/L1-state#state state-cas-read
#[tokio::test]
async fn a_compare_and_set_tells_a_node_nothing_beyond_its_scope() {
    let hub = Mesh::new();
    let wide = Member::wide(&hub);
    wide.join("me").await;
    let secret = wide.set("me", "secret", json!(1)).await;
    let drop = wide.set("me", "drop/a", json!(1)).await;
    wide.sync();
    let narrow = Member::new(&hub, &["state/open"], &["state/drop/.*"]);
    let me = narrow.join("me").await;
    narrow.sync();

    let refusal = |key: &str, expected: &str, ms: u64| {
        let rev = rev::next("", ms, "0000000f");
        let request = Request {
            cas: ask(state_entry(&me, key, json!(2), rev), expected),
            ..narrow.store.outgoing().unwrap()
        };
        let credential = Some(narrow.wire.credential.as_str());
        match hub.store.serve(credential, &request).unwrap().cas {
            Some(Verdict::Refused(reason)) => reason,
            other => panic!("{key}: {other:?}"),
        }
    };
    let late = 1_800_000_000_900;
    // Guesses, the right revision, and one that would have to be stamped again.
    for (expected, ms) in [("", late), ("x", late), (&*secret, late), (&*secret, 1)] {
        let existing = refusal("secret", expected, ms);
        assert!(existing.contains("cannot write"), "{existing}");
        assert_eq!(
            existing.replace("secret", "absent"),
            refusal("absent", expected, ms)
        );
    }
    let unread = refusal("drop/a", "x", late);
    assert!(unread.contains("is not at revision `x`"), "{unread}");
    assert!(!unread.contains(&drop), "{unread}");
}

// @special: docs/state/L1-state#state state-cas-read
#[tokio::test(start_paused = true)]
async fn a_session_that_cannot_read_a_key_is_not_told_its_revision() {
    let hub = Mesh::new();
    let alone = Mesh::new();
    alone.join("me").await;
    let behind = Member::joined(&hub).await;
    for node in [&alone, &*behind] {
        let rev = node.set("me", "k", json!(1)).await;
        node.join_scoped("writer", &["state/other"], &["state/.*"])
            .await;
        let told = node
            .refused("me", "state_set", cas("k", json!(2), "x"))
            .await;
        assert!(told.contains(&rev), "{told}");
        let untold = node
            .refused("writer", "state_set", cas("k", json!(2), "x"))
            .await;
        assert!(untold.contains("nothing was written"), "{untold}");
        assert!(!untold.contains(&rev), "{untold}");
        node.ok("writer", "state_set", cas("k", json!(2), &rev))
            .await;
    }
}

// @special: docs/topology/L1-topology#nodes node-id
#[tokio::test]
async fn a_node_cannot_use_up_the_revisions_of_another() {
    let hub = Mesh::new();
    let (victim, hostile) = (Member::wide(&hub), Member::wide(&hub));
    let session = victim.join("me").await;
    let me = hostile.join("me").await;
    let used = victim.set("me", "k", json!(1)).await;
    victim.sync();
    hostile.sync();
    let send = |from: &Member, entries: Vec<Entry>, cas: Option<Cas>| {
        let request = Request {
            entries,
            cas,
            ..from.store.outgoing().unwrap()
        };
        let credential = Some(from.wire.credential.as_str());
        hub.store.serve(credential, &request).unwrap()
    };
    let refused = |reason: Option<String>| {
        let reason = reason.expect("refused");
        assert!(
            reason.contains("belongs to another node credential"),
            "{reason}"
        );
    };

    let stamp = |ms: u64| rev::next("", 1_800_000_000_000 + ms, rev::node(&used));
    let hub_id = hostile.exchange().1.hub;
    let before = hub.current();
    for rev in [
        used.clone(),
        stamp(500),
        stamp(600),
        rev::next("", 1_800_000_000_500, &hub_id),
    ] {
        let forged = state_entry(&me, "decoy", json!(0), rev);
        let reply = send(&hostile, vec![forged.clone()], None);
        assert_eq!(reply.taken, 0);
        refused(reply.later);
        match send(&hostile, vec![], ask(forged, "")).cas {
            Some(Verdict::Refused(reason)) => refused(Some(reason)),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(hub.current(), before);

    // The victim then writes with the very revisions the other tried.
    let plain = state_entry(&session, "plain", json!("real"), stamp(500));
    assert_eq!(send(&victim, vec![plain], None).taken, 1);
    let decided = state_entry(&session, "decided", json!("real"), stamp(600));
    let reply = send(&victim, vec![], ask(decided, ""));
    assert_eq!(reply.cas, Some(Verdict::Applied));
    let stored = hub.current();
    for key in ["state/plain", "state/decided"] {
        let real = |value: &&String| value.starts_with(key) && value.contains("real");
        assert_eq!(stored.iter().filter(real).count(), 1, "{key}");
    }

    // A reset state directory gives the same credential another id.
    for (id, key) in [("0000000a", "one"), ("0000000b", "two")] {
        let rev = rev::next("", 1_800_000_000_700, id);
        let reply = send(&hostile, vec![state_entry(&me, key, json!(1), rev)], None);
        assert_eq!((reply.taken, reply.refused.len()), (1, 0));
    }
}

// @special: docs/topology/L1-topology#nodes node-id
// @special: docs/topology/L1-topology#sync sync-complete
#[tokio::test(start_paused = true)]
async fn a_state_directory_stays_with_its_first_credential() {
    let hub = Mesh::new();
    let mut node = Member::wide(&hub);
    node.join("me").await;
    node.sync();
    let first = node.wire.credential.clone();
    node.wire.credential = Member::wide(&hub).wire.credential.clone();
    node.set("me", "k", json!(1)).await;
    node.connect();
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert!(!node.is_complete().await);
    let refused = node
        .refused("me", "state_set", cas("j", json!(1), ""))
        .await;
    assert!(
        refused.contains("or with a new state directory"),
        "{refused}"
    );
    assert!(
        !hub.current()
            .iter()
            .any(|value| value.starts_with("state/k"))
    );

    // With the earlier credential nothing written meanwhile is lost.
    node.wire.credential = first;
    assert!(node.sync().is_empty());
    assert!(
        hub.current()
            .iter()
            .any(|value| value.starts_with("state/k"))
    );
}

// @special: docs/topology/L1-topology#nodes node-revoke
// @special: docs/topology/L1-topology#nodes node-revoke-sessions
#[tokio::test(start_paused = true)]
async fn a_revoked_node_works_on_alone_and_its_sessions_end_elsewhere() {
    let hub = Mesh::new();
    let (lost, other) = (Member::joined(&hub).await, Member::joined(&hub).await);
    let session = lost.join("me").await;
    lost.hold("me", "file:a").await;
    lost.set("me", "k", json!("written before")).await;
    other.settle().await;
    let holders = async |node: &Member| {
        let args = json!({"where": {"key": {"matches": "file:a"}}});
        let held = node.ok("me", "hold_observe", args).await;
        held["holds"].as_array().unwrap().len()
    };
    assert_eq!(holders(&other).await, 1);
    let watch =
        json!({"where": {"collection": "hold", "key": {"matches": "file:a"}}, "mode": "stream"});
    other.watch("me", watch).await;

    let revoked = hub.store.revoke(Some(&hub.token), &lost.wire.id).unwrap();
    assert_eq!(revoked["ended"], json!([session]));
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert_eq!(other.summaries("me").await, ["release"]);
    assert_eq!(holders(&other).await, 0);
    assert_eq!(other.value("me", "k").await, "written before");
    let known = other.ok("me", "session_observe", json!({})).await;
    assert!(!known.to_string().contains(&session), "{known}");

    // The lost node keeps what it has and says what happened.
    assert!(!lost.is_complete().await);
    let refused = lost
        .refused("me", "state_set", cas("k", json!(1), ""))
        .await;
    assert!(refused.contains("credential was revoked"), "{refused}");
    let reason = why(&lost).await;
    assert!(reason.contains("credential was revoked"), "{reason}");
    lost.set("me", "k", json!("written after")).await;
    lost.hold("me", "file:b").await;
    assert_eq!(holders(&lost).await, 1);
    let at_hub = hub.current();
    tokio::time::sleep(Duration::from_secs(600)).await;
    assert_eq!(hub.current(), at_hub);
}

// @special: docs/topology/L1-topology#nodes node-revoke
#[tokio::test(start_paused = true)]
async fn an_exchange_waiting_at_the_hub_ends_when_its_credential_is_revoked() {
    let hub = Mesh::new();
    // Without sessions, so that nothing is written when it ends.
    let node = Member::wide(&hub);
    node.sync();
    let request = Request {
        wait_ms: 3_600_000,
        ..node.store.outgoing().unwrap()
    };
    let (store, credential) = (hub.store.clone(), node.wire.credential.clone());
    let patience = Duration::from_secs(3_600);
    let waiting =
        tokio::spawn(async move { store.answer(Some(&credential), request, patience).await });
    tokio::task::yield_now().await;
    assert!(!waiting.is_finished());
    let start = tokio::time::Instant::now();
    hub.store.revoke(Some(&hub.token), &node.wire.id).unwrap();
    let error = waiting.await.unwrap().unwrap_err().to_string();
    assert!(error.contains("credential was revoked"), "{error}");
    assert_eq!(start.elapsed(), Duration::ZERO);
}

// @special: docs/topology/L1-topology#nodes node-revoke-sessions
// @special: docs/topology/L1-topology#nodes node-id
#[tokio::test]
async fn a_new_credential_does_not_bring_back_a_revoked_node() {
    let hub = Mesh::new();
    let mut lost = Member::wide(&hub);
    let session = lost.join("me").await;
    lost.hold("me", "file:a").await;
    lost.sync();
    hub.store.revoke(Some(&hub.token), &lost.wire.id).unwrap();
    let after = hub.current();

    let new = Member::wide(&hub);
    new.sync();
    lost.wire = new.wire.clone();
    lost.hold("me", "file:b").await;
    let (_, reply) = lost.exchange();
    let reason = reply.later.expect("refused");
    assert!(reason.contains("was revoked"), "{reason}");
    assert!(reason.contains("with a new state directory"), "{reason}");
    assert_eq!((reply.taken, hub.current()), (0, after.clone()));
    // Nor does sending the old session's entries under another node id.
    let rev = rev::next("", 1_800_000_000_900, "0000000f");
    let hold = Entry {
        collection: "hold".into(),
        data: json!({"action": "take", "session": session, "context": "c"}),
        ..state_entry(&session, "file:a", json!(0), rev)
    };
    let request = Request {
        entries: vec![hold],
        ..new.store.outgoing().unwrap()
    };
    let credential = Some(new.wire.credential.as_str());
    assert_eq!(
        hub.store.serve(credential, &request).unwrap().refused.len(),
        1
    );
    assert_eq!(hub.current(), after);

    // A new state directory with the new credential is an ordinary node.
    new.join("me").await;
    new.hold("me", "file:a").await;
    assert!(new.sync().is_empty());
    assert!(hub.current().len() > after.len());
}

// @special: docs/topology/L1-topology#nodes node-store
// @special: docs/topology/L1-topology#hub hub-forward
#[tokio::test]
async fn secrets_and_queues_stay_at_their_node() {
    let hub = Mesh::new();
    let (a, b) = (Member::wide(&hub), Member::wide(&hub));
    let joined = a.ok("connection-a", "join", json!({})).await;
    let watch =
        json!({"where": {"collection": "state", "key": {"matches": ".*"}}, "mode": "stream"});
    a.watch("connection-a", watch).await;
    b.join("me").await;
    b.set("me", "k", json!(1)).await;
    b.sync();
    a.sync();
    b.sync();
    assert_eq!(a.summaries("connection-a").await, ["set 1"]);
    assert_eq!(hub.current(), b.current());
    for mesh in [&hub, &*b] {
        let db = rusqlite::Connection::open(mesh.dir.path().join(relay::store::FILE)).unwrap();
        let count = |table: &str| -> i64 {
            let query = format!("SELECT count(*) FROM {table} WHERE session = ?");
            db.query_row(&query, [joined["session"].as_str()], |row| row.get(0))
                .unwrap()
        };
        assert_eq!((count("connections"), count("deliveries")), (0, 0));
        let credential = joined["credential"].as_str().unwrap();
        assert!(!format!("{:?}", mesh.log(0)).contains(credential));
    }
}

// @special: docs/topology/L1-topology#sync sync-converge
// @special: docs/messages/L1-messages#send-result result-holders
#[tokio::test]
async fn a_message_to_a_watcher_on_another_node_is_watched() {
    let hub = Mesh::new();
    let (a, b) = (Member::wide(&hub), Member::wide(&hub));
    a.join("wide").await;
    a.join_scoped("narrow", &["inbox/nothing"], &["hold/.*"])
        .await;
    for (me, handle) in [("wide", "@w"), ("narrow", "@n")] {
        a.hold(me, handle).await;
        a.watch(
            me,
            json!({"where": {"collection": "inbox", "key": {"matches": ".*"}}, "mode": "stream"}),
        )
        .await;
    }
    a.sync();
    b.join("me").await;
    b.sync();
    let watching = |sent: Value| sent["targets"][0]["holders"][0]["watching"].clone();
    assert_eq!(watching(b.send("me", "@w", "hello").await), true);
    assert_eq!(watching(b.send("me", "@n", "hello").await), false);
}

// @special: docs/topology/L1-topology#sync sync-last-seen
// @special: docs/topology/L1-topology#retention retention-prune
#[tokio::test]
async fn a_session_stays_known_everywhere_while_its_node_hears_it() {
    let hub = Mesh::new();
    let (a, b) = (
        Member::wide(&hub),
        Member::new(&hub, &["hold/.*"], &["hold/.*"]),
    );
    let session = a.join("me").await;
    a.hold("me", "file:a").await;
    b.join("me").await;
    let holds = async || {
        let listed = b.ok("me", "hold_observe", json!({"where": {"holder": session}}));
        listed.await["holds"].as_array().unwrap().len()
    };
    let day = async |active: bool| {
        for mesh in [&hub, &*a, &*b] {
            mesh.pass(5 * DAY);
        }
        if active {
            a.ok("me", "session_observe", json!({})).await;
            a.sync();
        }
        b.ok("me", "session_observe", json!({})).await;
        b.sync();
    };
    for _ in 0..20 {
        day(true).await;
    }
    assert_eq!(holds().await, 2);
    // Its node is gone: nobody writes that the session ended.
    for _ in 0..9 {
        day(false).await;
    }
    assert_eq!(holds().await, 0);
    assert!(!hub.current().iter().any(|value| value.contains(&session)));
}

// @special: docs/topology/L1-topology#nodes node-reconnect
// @special: docs/topology/L1-topology#sync sync-union
#[tokio::test]
async fn a_session_the_hub_forgot_comes_back_with_its_node() {
    let hub = Mesh::new();
    let (a, b) = (Member::wide(&hub), Member::wide(&hub));
    let session = a.join("me").await;
    a.hold("me", "file:a").await;
    b.join("me").await;
    let at_b = || {
        b.current()
            .iter()
            .filter(|value| value.contains(&session))
            .count()
    };
    a.sync();
    b.sync();
    // The session, its two holds, and its two watches.
    assert_eq!(at_b(), 5);
    for _ in 0..9 {
        for mesh in [&hub, &*a, &*b] {
            mesh.pass(5 * DAY);
            mesh.log(0);
        }
        a.ok("me", "session_observe", json!({})).await;
        b.ok("me", "session_observe", json!({})).await;
        b.sync();
    }
    assert_eq!(at_b(), 0);
    a.sync();
    b.sync();
    assert_eq!(at_b(), 5);
    assert_eq!(a.current(), b.current());
}

// @special: docs/topology/L1-topology#hub hub-bind
// @special: docs/topology/L1-topology#nodes node-credential
#[tokio::test]
async fn the_hub_answers_nobody_without_a_credential_it_issued() {
    let hub = TestHub::start().await;
    let narrow = hub.mint(json!({"read": ["state/a"], "write": []})).await;
    let wide = hub.mint(json!({"read": [".*"], "write": [".*"]})).await;
    let edited = format!(
        "{}.{}",
        narrow.split_once('.').unwrap().0,
        wide.split_once('.').unwrap().1
    );
    let status = async |method: &str, path: &str, bearer: &str, body: Value| {
        let method = method.parse().unwrap();
        let request = reqwest::Client::new()
            .request(method, format!("{}{path}", hub.url))
            .bearer_auth(bearer)
            .json(&body);
        request.send().await.unwrap().status().as_u16()
    };
    let exchange = json!(Request::default());
    let scope = json!({"read": [], "write": []});
    // A request that names no version is refused, but only after the credential.
    for (method, granted) in [("POST", 409), ("GET", 200)] {
        let path = "/api/exchange";
        assert_eq!(
            status(method, path, &narrow, exchange.clone()).await,
            granted
        );
        for bearer in ["", "guess", &edited, &hub.token] {
            assert_eq!(status(method, path, bearer, exchange.clone()).await, 403);
        }
    }
    // The path of v0.3 only ever refuses, so it answers anyone.
    for bearer in ["", "guess", &edited, &hub.token, &narrow] {
        assert_eq!(
            status("POST", "/api/sync", bearer, exchange.clone()).await,
            409
        );
    }
    for bearer in ["", "guess", &narrow, &wide] {
        assert_eq!(
            status("POST", "/api/node", bearer, scope.clone()).await,
            403
        );
        assert_eq!(
            status("POST", "/api/token", bearer, scope.clone()).await,
            403
        );
        assert_eq!(
            status("GET", "/api/log?since=0", bearer, json!(null)).await,
            403
        );
        assert_eq!(status("POST", "/api/gc", bearer, json!(null)).await, 403);
    }
    assert_eq!(status("POST", "/mcp", &hub.token, json!(null)).await, 404);
    let unknown = reqwest::Client::new()
        .get(format!("{}/api/exchange", hub.url))
        .bearer_auth("guess");
    let unknown: Value = unknown.send().await.unwrap().json().await.unwrap();
    let error = unknown["error"].as_str().unwrap();
    assert!(error.contains("unknown node credential"), "{error}");
    assert!(error.contains("mint a new one"), "{error}");
}

// @special: docs/topology/L1-topology#sync sync-batch
// @special: docs/topology/L1-topology#nodes node-reconnect
#[tokio::test]
async fn an_entry_larger_than_a_batch_crosses_real_connections() {
    let hub = TestHub::start().await;
    let (a, b) = (hub.node().await, hub.node().await);
    let (on_a, on_b) = (a.joined("a").await, b.joined("b").await);
    let read = async |key: &str| {
        for _ in 0..200 {
            let read = on_b
                .ok("state_observe", json!({"where": {"key": key}}))
                .await;
            if read["complete"] == true && read["values"][0]["value"].is_string() {
                return read["values"][0]["value"].as_str().unwrap().len();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("{key} never arrived");
    };
    // Above both `sync.batch_bytes` and the HTTP server's usual body limit.
    let large = "x".repeat(3 << 20);
    for key in ["one", "two"] {
        let write = json!({"key": key, "value": large, "summary": "large"});
        on_a.ok("state_set", write).await;
    }
    assert_eq!((read("one").await, read("two").await), (3 << 20, 3 << 20));

    let address = hub.url.strip_prefix("http://").unwrap().to_owned();
    let dir = hub.stop().await;
    on_a.ok(
        "state_set",
        json!({"key": "later", "value": "v", "summary": "s"}),
    )
    .await;
    let _hub = TestHub::start_in(dir, &address).await;
    assert_eq!(read("later").await, 1);
}

/// Xorshift: enough to generate histories, and repeatable from its seed.
struct Random(u64);

impl Random {
    fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 16) as usize % limit
    }

    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    fn shuffle<T>(&mut self, items: &mut [T]) {
        for last in (1..items.len()).rev() {
            items.swap(last, self.below(last + 1));
        }
    }
}

/// What must be true at the end of a history.
#[derive(Default)]
struct Expected {
    messages: Vec<String>,
    /// Holds taken and not ended by their own session, as (session, pattern).
    holds: Vec<(String, String)>,
    /// The revision each accepted compare-and-set replaced.
    replaced: Vec<String>,
}

async fn step(
    random: &mut Random,
    node: &Member,
    session: &str,
    n: usize,
    expected: &mut Expected,
) {
    let key = format!("k{}", random.below(4));
    let pattern = format!("file:{}", random.below(5));
    match random.below(10) {
        0 | 1 => {
            node.set("me", &key, json!(n)).await;
        }
        2 => {
            let delete = json!({"key": key, "delete": true, "summary": "delete"});
            node.ok("me", "state_set", delete).await;
        }
        3 | 4 => {
            let read = node
                .ok("me", "state_observe", json!({"where": {"key": "cas"}}))
                .await;
            let rev = read["values"][0]["id"].as_str().unwrap_or("").to_owned();
            let result = node
                .call("me", "state_set", cas("cas", json!(n), &rev))
                .await;
            if result["error"].is_null() {
                expected.replaced.push(rev);
            }
        }
        5 => {
            node.hold("me", &pattern).await;
            let hold = (session.to_owned(), pattern);
            if !expected.holds.contains(&hold) {
                expected.holds.push(hold);
            }
        }
        6 => {
            let hold = (session.to_owned(), pattern.clone());
            let release = json!({"release": [pattern]});
            let released = node.call("me", "hold_set", release).await;
            let was_held = expected.holds.contains(&hold);
            assert_eq!(released["error"].is_null(), was_held, "{released}");
            expected.holds.retain(|held| *held != hold);
        }
        7 => {
            // Whether a break or a later take wins depends on the clocks, so only
            // convergence is checked for these holds.
            node.hold("me", "broken").await;
            let held = node
                .ok(
                    "me",
                    "hold_observe",
                    json!({"where": {"key": {"matches": "broken"}}}),
                )
                .await;
            let holders = held["holds"].as_array().unwrap().iter();
            for holder in holders.filter(|hold| hold["holder"] != *session) {
                let target = json!({"holder": holder["holder"], "pattern": "broken"});
                node.ok("me", "hold_set", json!({"break": [target]})).await;
            }
        }
        _ => {
            let summary = format!("message {n}");
            node.send("me", &pattern, &summary).await;
            expected.messages.push(summary);
        }
    }
}

async fn history(seed: u64) {
    let mut random = Random(seed | 1);
    let hub = Mesh::new();
    let mut nodes = Vec::new();
    let mut sessions = Vec::new();
    for _ in 0..3 {
        let node = Member::joined(&hub).await;
        let listed = node.ok("me", "session_observe", json!({})).await;
        assert_eq!(listed["complete"], true, "seed {seed}");
        sessions.push(node.join("me").await);
        nodes.push(node);
    }
    let mut expected = Expected::default();
    for n in 0..60 {
        let at = random.below(nodes.len());
        let node = &nodes[at];
        if random.chance(25) {
            node.cut(random.chance(50));
        }
        node.wire.deaf.store(random.chance(10), Ordering::Relaxed);
        node.wire.twice.store(random.chance(30), Ordering::Relaxed);
        // Clocks drift apart, within the skew the hub allows.
        node.pass(random.below(3_000) as u64);
        step(&mut random, node, &sessions[at], n, &mut expected).await;
        if random.chance(40) {
            tokio::time::sleep(Duration::from_millis(random.below(4_000) as u64)).await;
        }
    }
    for node in &nodes {
        node.cut(false);
        node.wire.deaf.store(false, Ordering::Relaxed);
    }
    for _ in 0..2 {
        for node in &nodes {
            node.settle().await;
        }
    }

    let current = hub.current();
    for node in &nodes {
        assert_eq!(node.current(), current, "seed {seed}");
        let log = node.log(0);
        for message in &expected.messages {
            let copies = log
                .iter()
                .filter(|entry| entry["summary"] == **message)
                .count();
            assert_eq!(copies, 1, "seed {seed}: {message}");
        }
        let held = node.ok("me", "hold_observe", json!({})).await;
        let held = held["holds"].as_array().unwrap().iter();
        let held: Vec<_> = held.filter(|hold| hold["pattern"] != "broken").collect();
        for (session, pattern) in &expected.holds {
            let found = held
                .iter()
                .any(|hold| hold["holder"] == **session && hold["pattern"] == **pattern);
            assert!(found, "seed {seed}: hold {pattern} of {session} is lost");
        }
        assert_eq!(
            held.len(),
            expected.holds.len() + nodes.len(),
            "seed {seed}"
        );
    }
    let mut replaced = expected.replaced;
    replaced.sort();
    let accepted = replaced.len();
    replaced.dedup();
    assert_eq!(
        replaced.len(),
        accepted,
        "seed {seed}: two writes replaced one revision"
    );

    // The same entries in any order, some of them twice, give the same values.
    let mut entries = entries_of(&hub);
    let again = random.below(entries.len());
    entries.extend_from_within(again..);
    random.shuffle(&mut entries);
    let shuffled = Member::wide(&hub);
    for entry in entries {
        let reply = Reply {
            entries: vec![entry],
            more: true,
            ..Reply::default()
        };
        shuffled.store.absorb(&Request::default(), reply).unwrap();
    }
    assert_eq!(shuffled.current(), current, "seed {seed}: shuffled");
    assert_eq!(
        shuffled.log(0).len(),
        hub.log(0).len(),
        "seed {seed}: shuffled"
    );
}

// @special: docs/topology/L1-topology#sync sync-converge
// @special: docs/topology/L1-topology#sync sync-last-write
// @special: docs/topology/L1-topology#sync sync-union
// @special: docs/topology/L1-topology#sync sync-once
// @special: docs/topology/L1-topology#hub hub-order
#[tokio::test(start_paused = true)]
async fn generated_histories_converge() {
    // Set RELAY_SEED to repeat a failure, or RELAY_HISTORIES to try more.
    let seeds: Vec<u64> = match std::env::var("RELAY_SEED") {
        Ok(seed) => vec![seed.parse().unwrap()],
        Err(_) => {
            let histories = std::env::var("RELAY_HISTORIES");
            let histories = histories.map_or(6, |count| count.parse().unwrap());
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos() as u64;
            (0..histories).map(|n| now.wrapping_add(n << 40)).collect()
        }
    };
    for seed in seeds {
        history(seed).await;
    }
}

// @special: docs/state/L1-state#changes refs-sync
// @special: docs/state/L1-state#metadata meta-opaque
#[tokio::test(start_paused = true)]
async fn refs_and_meta_reach_nodes_that_cannot_see_what_is_referred_to() {
    let hub = Mesh::new();
    let a = Member::joined(&hub).await;
    let mut b = Member::new(&hub, &["state/open", "session/.*", "hold/.*"], &[".*"]);
    b.connect();
    b.join("me").await;
    b.in_step().await;
    let hidden = a.set("me", "hidden", json!(1)).await;
    let write = json!({
        "key": "open", "value": 1, "summary": "s",
        "refs": [hidden], "meta": {"commit": "abc"},
    });
    let written = a.ok("me", "state_set", write).await;
    b.settle().await;
    let read = b
        .ok("me", "state_observe", json!({"where": {"key": "open"}}))
        .await;
    let value = &read["values"][0];
    assert_eq!(value["id"], written["id"]);
    assert_eq!(value["refs"], json!([hidden]));
    assert_eq!(value["meta"], json!({"commit": "abc"}));
}

//! `where`: the conditions reads and watches share.

mod common;

use common::mesh::Mesh;
use relay::{config::Config, pattern::Pattern};
use serde_json::{Value, json};

/// The keys a state read returns, sorted.
async fn keys(mesh: &Mesh, who: &str, conditions: Value) -> Vec<String> {
    let read = json!({"where": conditions});
    let read = mesh.ok(who, "state_observe", read).await;
    let values = read["values"].as_array().unwrap().iter();
    let mut keys: Vec<_> = values
        .map(|value| value["key"].as_str().unwrap().to_owned())
        .collect();
    keys.sort();
    keys
}

// @special: docs/subscriptions/L1-subscriptions#conditions where-form
// @special: docs/subscriptions/L1-subscriptions#conditions where-operators
// @special: docs/subscriptions/L1-subscriptions#conditions where-absent
#[tokio::test]
async fn every_condition_must_hold_and_an_absent_field_only_satisfies_not() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    for (key, value) in [
        ("done", json!({"status": "done", "tries": 2})),
        ("failed", json!({"status": "failed", "tries": 2})),
        ("open", json!({"status": "open", "tries": "2"})),
        ("bare", json!("done")),
        ("null", json!({"status": null})),
    ] {
        mesh.set("milo", key, value).await;
    }
    for (conditions, expected) in [
        (json!({}), &["bare", "done", "failed", "null", "open"][..]),
        (json!({"value.status": "done"}), &["done"]),
        (json!({"value.tries": 2}), &["done", "failed"]),
        (
            json!({"value.tries": 2, "value.status": "failed"}),
            &["failed"],
        ),
        (
            json!({"value.status": {"not": "done"}}),
            &["bare", "failed", "null", "open"],
        ),
        (
            json!({"value.status": {"matches": "done|failed"}}),
            &["done", "failed"],
        ),
        // The whole string, and only of strings.
        (json!({"value.status": {"matches": "don"}}), &[]),
        (json!({"value.tries": {"matches": ".*"}}), &["open"]),
        (json!({"value.status": null}), &["null"]),
        (
            json!({"key": {"not": "done"}, "value.tries": 2}),
            &["failed"],
        ),
    ] {
        assert_eq!(
            keys(&mesh, "milo", conditions.clone()).await,
            expected,
            "{conditions}"
        );
    }
    for condition in [
        json!({}),
        json!({"in": ["a"]}),
        json!({"not": {"matches": "a"}}),
        json!({"matches": 1}),
        json!({"not": 1, "matches": "a"}),
    ] {
        let read = json!({"where": {"value.status": condition}});
        let error = mesh.refused("milo", "state_observe", read).await;
        for form in ["must equal", "\"not\"", "\"matches\""] {
            assert!(error.contains(form), "{condition}: {error}");
        }
    }
}

// @special: docs/subscriptions/L1-subscriptions#conditions where-fields
#[tokio::test]
async fn each_collection_has_its_own_fields() {
    let mesh = Mesh::new();
    let milo = mesh.join("milo").await;
    for (tool, unknown, allowed) in [
        (
            "session_observe",
            &["holder", "value.a", "summary", "meta.", "collection"][..],
            "key, actor, id, meta.<name>",
        ),
        (
            "hold_observe",
            &["value.a", "context", "session", "collection"],
            "key, actor, id, holder, action, meta.<name>",
        ),
        (
            "state_observe",
            &["holder", "action", "value", "value.", "collection"],
            "key, actor, id, value.<name>, meta.<name>",
        ),
        (
            "message_observe",
            &["kind", "holder", "value.a", "collection"],
            "key, actor, id, meta.<name>",
        ),
    ] {
        for field in unknown {
            let mut conditions = json!({"key": "a"});
            conditions[*field] = json!("x");
            let error = mesh
                .refused("milo", tool, json!({"where": conditions}))
                .await;
            assert!(error.contains(&format!("`{field}`")), "{error}");
            assert!(error.ends_with(allowed), "{tool}: {error}");
        }
    }
    // A watch also has `collection`.
    let watch = json!({"collection": "state", "key": "a", "kind": "x"});
    let error = mesh
        .refused("milo", "watch_set", json!({"create": [{"where": watch}]}))
        .await;
    assert!(error.contains("are collection, key, actor"), "{error}");

    // The name after `value.` is one top-level field, dots and all.
    mesh.set("milo", "dotted", json!({"a.b": 1})).await;
    mesh.set("milo", "nested", json!({"a": {"b": 1}})).await;
    assert_eq!(
        keys(&mesh, "milo", json!({"value.a.b": 1})).await,
        ["dotted"]
    );

    let meta = json!({"harness": "pi"});
    mesh.ok("milo", "join", json!({"meta": meta})).await;
    let listed = json!({"where": {"meta.harness": "pi", "actor": milo}});
    let listed = mesh.ok("milo", "session_observe", listed).await;
    assert_eq!(listed["sessions"].as_array().unwrap().len(), 1);
    let id = listed["sessions"][0]["id"].clone();
    for (conditions, found) in [
        (json!({"id": id}), 1),
        (json!({"id": "other"}), 0),
        (json!({"meta.harness": "codex"}), 0),
    ] {
        let listed = json!({"where": conditions});
        let listed = mesh.ok("milo", "session_observe", listed).await;
        assert_eq!(listed["sessions"].as_array().unwrap().len(), found);
    }
}

async fn patterns(mesh: &Mesh, who: &str, conditions: Value) -> Vec<String> {
    let read = json!({"where": conditions});
    let read = mesh.ok(who, "hold_observe", read).await;
    let holds = read["holds"].as_array().unwrap().iter();
    holds
        .map(|hold| hold["pattern"].as_str().unwrap().to_owned())
        .collect()
}

// @special: docs/subscriptions/L1-subscriptions#conditions where-pattern
// @special: docs/subscriptions/L1-subscriptions#conditions where-me
// @special: docs/subscriptions/L1-subscriptions#conditions where-reads
#[tokio::test]
async fn hold_keys_compare_as_text_or_overlap_and_me_is_the_caller() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    mesh.hold("nora", "path:src/.*").await;
    mesh.join("milo").await;
    mesh.hold("milo", "path:.*/main").await;

    let paths = json!({"key": {"matches": "path:src/main"}});
    assert_eq!(
        patterns(&mesh, "milo", paths).await,
        ["path:src/.*", "path:.*/main"]
    );
    // Equality is about the pattern's text, not what it covers.
    for (key, found) in [("path:src/main", 0), ("path:src/.*", 1)] {
        assert_eq!(
            patterns(&mesh, "milo", json!({"key": key})).await.len(),
            found
        );
    }
    let mine = json!({"holder": "me", "key": {"matches": "path:.*"}});
    assert_eq!(patterns(&mesh, "milo", mine).await, ["path:.*/main"]);
    let others = json!({"holder": {"not": "me"}, "action": "take", "key": {"matches": "path:.*"}});
    assert_eq!(patterns(&mesh, "milo", others).await, ["path:src/.*"]);
    let theirs = json!({"actor": nora, "key": {"matches": "path:.*"}});
    assert_eq!(patterns(&mesh, "milo", theirs).await, ["path:src/.*"]);
    let released = json!({"action": "release"});
    assert!(patterns(&mesh, "milo", released).await.is_empty());

    // A read gets no condition on `actor` added, unlike a watch.
    mesh.set("milo", "k", json!(1)).await;
    mesh.set("nora", "j", json!(1)).await;
    assert_eq!(keys(&mesh, "milo", json!({})).await, ["j", "k"]);
    assert_eq!(keys(&mesh, "milo", json!({"actor": "me"})).await, ["k"]);
    assert_eq!(
        keys(&mesh, "milo", json!({"actor": {"not": "me"}})).await,
        ["j"]
    );
    // Elsewhere `me` is just text.
    mesh.set("milo", "me", json!(1)).await;
    assert_eq!(keys(&mesh, "milo", json!({"key": "me"})).await, ["me"]);

    let long = "a".repeat(201);
    for pattern in [long.as_str(), "(", "\\bword"] {
        let read = json!({"where": {"key": {"matches": pattern}}});
        mesh.refused("milo", "state_observe", read).await;
    }
}

// @special: docs/subscriptions/L1-subscriptions#conditions where-reads
// @special: docs/subscriptions/L1-subscriptions#watches watch-scope
#[tokio::test]
async fn an_unreadable_key_is_refused_only_when_named_outright() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    mesh.set("milo", "open", json!(1)).await;
    mesh.set("milo", "secret", json!(1)).await;
    mesh.hold("milo", "secret").await;
    mesh.join_scoped("bot", &["state/open"], &[]).await;
    for (tool, conditions) in [
        ("state_observe", json!({"key": "secret"})),
        ("hold_observe", json!({"key": "secret"})),
        ("session_observe", json!({"key": "secret"})),
        ("message_observe", json!({"key": "secret"})),
    ] {
        let read = json!({"where": conditions});
        let error = mesh.refused("bot", tool, read).await;
        assert!(error.contains("cannot read"), "{error}");
    }
    let some = json!({"key": {"matches": "open|secret"}});
    assert_eq!(keys(&mesh, "bot", some.clone()).await, ["open"]);
    assert!(patterns(&mesh, "bot", some).await.is_empty());
}

// @special: docs/subscriptions/L1-subscriptions#conditions where-fields
#[tokio::test]
async fn fields_that_are_always_text_take_only_strings() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    for field in ["key", "actor", "id", "holder", "action", "meta.n"] {
        for value in [json!(3), json!(true), json!(null), json!(["a"])] {
            for condition in [value.clone(), json!({"not": value})] {
                let mut conditions = json!({"key": "a"});
                conditions[field] = condition;
                let read = json!({"where": conditions});
                let error = mesh.refused("milo", "hold_observe", read).await;
                assert!(error.contains("is always text"), "{field}: {error}");
                conditions["collection"] = json!("hold");
                let create = json!({"create": [{"where": conditions}]});
                let error = mesh.refused("milo", "watch_set", create).await;
                assert!(error.contains("is always text"), "{field}: {error}");
            }
        }
    }
    // A JSON state value's fields are not.
    let read = json!({"where": {"value.n": 3, "value.ok": {"not": null}}});
    mesh.ok("milo", "state_observe", read).await;
}

/// Every string of up to three of these characters.
fn strings() -> Vec<String> {
    let mut all = vec![String::new()];
    let mut from = 0;
    for _ in 0..3 {
        let to = all.len();
        for at in from..to {
            for next in ["a", "b", "c", "d", "A", "B", "é", "è"] {
                all.push(format!("{}{next}", all[at]));
            }
        }
        from = to;
    }
    all
}

// @special: docs/subscriptions/L1-subscriptions#conditions where-pattern
#[tokio::test]
async fn narrowing_a_read_by_a_pattern_prefix_loses_no_match() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    let all: Vec<_> = strings()
        .into_iter()
        .filter(|key| !key.is_empty())
        .collect();
    for key in &all {
        mesh.set("milo", key, json!(1)).await;
    }
    let limits = Config::load(None).unwrap().holds;
    for source in [
        "ab*", "a|b", "(ab|ac)d", "(?i)ab", "ab", "abc?", "^ab.*$", "a.c", "(a)b+", "a{2,3}",
        "é.*", "é|è", "éa|èa", "[ab]c", "a*", "", "[a&&b]", "(?s).*",
    ] {
        let pattern = Pattern::compile(&[source], &limits).unwrap();
        let mut expected: Vec<_> = all.iter().filter(|key| pattern.matches(key)).collect();
        expected.sort();
        let found = keys(&mesh, "milo", json!({"key": {"matches": source}})).await;
        assert_eq!(found.iter().collect::<Vec<_>>(), expected, "{source}");
    }
}

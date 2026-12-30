mod common;

use common::mesh::{DAY, Member, Mesh};
use relay::store::{Entry, Reply, Request};
use serde_json::{Value, json};

/// The messages a `message_observe` returns.
async fn messages(mesh: &Mesh, who: &str, args: Value) -> Vec<Value> {
    let read = mesh.ok(who, "message_observe", args).await;
    read["messages"].as_array().unwrap().clone()
}

async fn inbox(mesh: &Mesh, who: &str, handle: &str) -> Vec<Value> {
    messages(mesh, who, json!({"where": {"key": handle}})).await
}

fn contents(messages: &[Value]) -> Vec<&str> {
    let messages = messages.iter();
    messages
        .map(|message| message["content"].as_str().unwrap())
        .collect()
}

/// Sends a message that responds to `refs` and returns its id.
async fn post(mesh: &Mesh, who: &str, to: &str, content: &str, refs: &[&Value]) -> Value {
    let send = json!({"targets": [to], "content": content, "refs": refs});
    mesh.ok(who, "message_send", send).await["id"].clone()
}

async fn conversation(mesh: &Mesh, who: &str, id: &Value) -> Vec<Value> {
    messages(mesh, who, json!({"conversation": id})).await
}

// @special: docs/messages/L1-messages#sending msg-targets
// @special: docs/messages/L1-messages#sending msg-inbox
#[tokio::test]
async fn a_message_lands_in_each_targets_inbox() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    let start = mesh.head();
    let send = json!({"targets": ["@a", "@.*", "@a"], "content": "hi"});
    let sent = mesh.ok("milo", "message_send", send).await;
    let keys: Vec<_> = mesh
        .log(start)
        .iter()
        .map(|entry| json!([entry["collection"], entry["key"], entry["id"]]))
        .collect();
    // One entry. `@.*` is a handle here, not a pattern that also reaches `@a`.
    assert_eq!(json!(keys), json!([["inbox", ["@a", "@.*"], sent["id"]]]));
    assert!(inbox(&mesh, "milo", "@b").await.is_empty());
    let read = inbox(&mesh, "milo", "@a").await;
    assert_eq!(read[0]["id"], sent["id"]);
    assert_eq!(read[0]["content"], "hi");
    assert_eq!(read[0]["targets"], json!(["@a", "@.*"]));
    for args in [
        json!({"content": "hi"}),
        json!({"targets": [], "content": "hi"}),
    ] {
        mesh.refused("milo", "message_send", args).await;
    }
}

// @special: docs/messages/L1-messages#sending msg-fields
#[tokio::test]
async fn a_message_has_no_field_beyond_targets_content_refs_and_meta() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    for field in ["to", "body", "summary", "kind", "thread", "cause"] {
        let mut send = json!({"targets": ["a"], "content": "hi"});
        send[field] = json!("x");
        mesh.refused("milo", "message_send", send).await;
    }
    // A reply is whatever refers to another message; nothing is filled in.
    post(&mesh, "milo", "a", "first", &[]).await;
    assert_eq!(inbox(&mesh, "milo", "a").await[0]["refs"], json!([]));
}

// @special: docs/messages/L1-messages#sending msg-first-line
#[tokio::test]
async fn a_delivery_shows_the_first_line_cut_to_the_limit() {
    let mesh = Mesh::new();
    mesh.join("nora").await;
    mesh.join("milo").await;
    let watch = json!({"where": {"collection": "inbox", "key": "a"}});
    mesh.watch("nora", watch).await;
    // 199 bytes, then a character of two: the cut must not split it.
    let long = format!("{}é tail", "x".repeat(199));
    for (content, line) in [
        ("one".to_owned(), "one".to_owned()),
        (
            "\n  \r\n  first line \t\r\nsecond".into(),
            "first line".into(),
        ),
        (long, "x".repeat(199)),
        ("é".repeat(101), "é".repeat(100)),
    ] {
        post(&mesh, "milo", "a", &content, &[]).await;
        assert_eq!(mesh.summaries("nora").await, [line]);
        let read = inbox(&mesh, "milo", "a").await;
        assert_eq!(read.last().unwrap()["content"], json!(content));
    }
    for blank in ["", "  ", "\n\t\r\n"] {
        let send = json!({"targets": ["a"], "content": blank});
        let error = mesh.refused("milo", "message_send", send).await;
        assert!(error.contains("blank"), "{error}");
    }
}

// @special: docs/messages/L1-messages#sending msg-no-priority
// @special: docs/subscriptions/L1-subscriptions#watches watch-no-policy
#[tokio::test]
async fn neither_messages_nor_watches_take_an_urgency() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    for field in ["priority", "urgency", "trust", "wake"] {
        let mut send = json!({"targets": ["a"], "content": "hi"});
        send[field] = json!("high");
        mesh.refused("milo", "message_send", send).await;
        let mut watch = json!({"where": {"collection": "inbox", "key": "a"}});
        watch[field] = json!("high");
        mesh.refused("milo", "watch_set", json!({"create": [watch]}))
            .await;
    }
}

// @special: docs/messages/L1-messages#sending msg-no-proxy
#[tokio::test]
async fn only_message_send_puts_anything_in_an_inbox() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    mesh.join("milo").await;
    let start = mesh.head();
    mesh.hold("nora", "a").await;
    mesh.hold("milo", "a").await;
    let watch =
        json!({"where": {"collection": "state", "key": "k"}, "mode": "condition", "once": true});
    mesh.watch("nora", watch).await;
    mesh.set("milo", "k", json!(1)).await;
    let break_ = json!({"break": [{"holder": nora, "pattern": "a"}]});
    mesh.ok("milo", "hold_set", break_).await;
    mesh.ok("nora", "leave", json!({})).await;
    assert!(
        mesh.log(start)
            .iter()
            .all(|entry| entry["collection"] != "inbox")
    );
}

// @special: docs/messages/L1-messages#send-result result-holders
#[tokio::test]
async fn the_result_says_who_holds_each_target_and_whether_they_are_watching() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    mesh.hold("nora", "@nora").await;
    let iris = mesh.join("iris").await;
    mesh.hold("iris", "@n.*").await;
    mesh.join("milo").await;
    let holders = async |to: &str| mesh.send("milo", to, "hi").await["targets"][0].clone();
    let watching = |nora_is: bool, iris_is: bool| {
        json!({"handle": "@nora", "holders": [
            {"session": nora, "watching": nora_is},
            {"session": iris, "watching": iris_is},
        ]})
    };

    // Every session starts with a watch on what it holds.
    assert_eq!(holders("@nora").await, watching(true, true));
    for who in ["nora", "iris"] {
        mesh.unwatch(who).await;
    }
    assert_eq!(holders("@nora").await, watching(false, false));
    // A watch counts only if it matches this message.
    let tagged = json!({"where": {"collection": "inbox", "key": "@nora", "meta.tag": "ask"}});
    mesh.watch("nora", tagged).await;
    assert_eq!(holders("@nora").await, watching(false, false));
    let ask = json!({"targets": ["@nora"], "content": "hi", "meta": {"tag": "ask"}});
    let sent = mesh.ok("milo", "message_send", ask).await;
    assert_eq!(sent["targets"][0], watching(true, false));
    // The write uses up the watch, after `watching` was decided.
    let once = json!({"where": {"collection": "inbox", "key": "@nora"}, "once": true});
    mesh.watch("iris", once).await;
    assert_eq!(holders("@nora").await, watching(false, true));
    assert_eq!(holders("@nora").await, watching(false, false));
    assert_eq!(
        holders("@other").await,
        json!({"handle": "@other", "holders": []})
    );
}

// @special: docs/messages/L1-messages#send-result result-no-read-claim
// @special: docs/messages/L1-messages#reading read-per-session
#[tokio::test]
async fn a_message_is_read_only_by_the_sessions_that_read_it() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    let iris = mesh.join("iris").await;
    mesh.hold("nora", "@team").await;
    let watch = json!({"where": {"collection": "inbox", "key": "@team"}});
    mesh.watch("nora", watch).await;
    mesh.join("milo").await;
    mesh.send("milo", "@team", "hi").await;
    assert_eq!(mesh.deliveries("nora").await.len(), 1);

    let read = async |who: &str| inbox(&mesh, who, "@team").await[0]["read_by"].clone();
    // Neither the delivery nor the sender's own look counts.
    assert_eq!(read("milo").await, json!([]));
    assert_eq!(read("nora").await, json!([nora]));
    assert_eq!(read("milo").await, json!([nora]));
    mesh.pass(1);
    assert_eq!(read("iris").await, json!([nora, iris]));
}

// @special: docs/messages/L1-messages#reading read-select
// @special: docs/state/L1-state#changes change-fields
#[tokio::test]
async fn reading_needs_a_condition_on_the_key_or_a_conversation() {
    let mesh = Mesh::new();
    let milo = mesh.join("milo").await;
    mesh.join("nora").await;
    let first = post(&mesh, "milo", "team/a", "one", &[]).await;
    let start = mesh.head();
    let second = json!({"targets": ["team/b", "other"], "content": "two"});
    let second = mesh.ok("milo", "message_send", second).await["id"].clone();

    for args in [
        json!({}),
        json!({"where": {}}),
        json!({"where": {"actor": "me"}}),
        json!({"since": 0}),
        json!({"where": {"key": "team/a"}, "conversation": first}),
        json!({"handle": "team/a"}),
        json!({"thread": first}),
    ] {
        mesh.refused("nora", "message_observe", args).await;
    }
    let team = json!({"where": {"key": {"matches": "team/.*"}}});
    let read = messages(&mesh, "nora", team.clone()).await;
    assert_eq!(contents(&read), ["one", "two"]);
    let message = &read[0];
    assert_eq!(message["id"], first);
    assert_eq!(message["actor"], json!(milo));
    assert!(message["time"].is_string() && message["pos"].is_i64());
    assert_eq!(
        (&message["refs"], &message["meta"]),
        (&json!([]), &json!({}))
    );
    let fields = message.as_object().unwrap().keys();
    let mut fields: Vec<_> = fields.map(String::as_str).collect();
    fields.sort_unstable();
    assert_eq!(
        fields,
        [
            "actor", "content", "id", "meta", "pos", "read_by", "refs", "targets", "time"
        ]
    );

    let mut since = team;
    since["since"] = json!(start);
    assert_eq!(contents(&messages(&mesh, "nora", since).await), ["two"]);
    // One message with two targets appears once.
    let both = json!({"where": {"key": {"matches": "team/b|other"}}});
    let read = messages(&mesh, "nora", both).await;
    assert_eq!(read.len(), 1);
    assert_eq!(read[0]["id"], second);
}

// @special: docs/messages/L1-messages#reading read-scope
// @special: docs/messages/L1-messages#reading msg-conversation
#[tokio::test]
async fn a_session_reads_only_inboxes_it_may_and_what_it_sent() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    mesh.join_scoped("bot", &["inbox/open"], &["inbox/.*"])
        .await;
    let asked = post(&mesh, "milo", "open", "question", &[]).await;
    let hidden = post(&mesh, "milo", "hidden", "aside", &[&asked]).await;
    // The sender of a ref must see it, so milo ties the next one in.
    let last = post(&mesh, "milo", "open", "answer", &[&hidden]).await;
    let mine = post(&mesh, "bot", "hidden", "from the bot", &[]).await;

    let all = json!({"where": {"key": {"matches": ".*"}}});
    let read = messages(&mesh, "bot", all).await;
    assert_eq!(contents(&read), ["question", "answer", "from the bot"]);
    // The walk goes through the message it cannot read.
    for id in [&asked, &last] {
        let read = conversation(&mesh, "bot", id).await;
        assert_eq!(contents(&read), ["question", "answer"]);
    }
    assert_eq!(
        contents(&conversation(&mesh, "bot", &mine).await),
        ["from the bot"]
    );
    let state = mesh.set("milo", "k", json!(1)).await;
    let mut errors = Vec::new();
    for id in [&hidden, &json!("no such message"), &json!(state)] {
        errors.push(
            mesh.refused("bot", "message_observe", json!({"conversation": id}))
                .await,
        );
    }
    assert_eq!(errors[0], errors[1]);
    assert_eq!(errors[1], errors[2]);
    let error = mesh
        .refused(
            "bot",
            "message_observe",
            json!({"where": {"key": "hidden"}}),
        )
        .await;
    assert!(error.contains("cannot read"), "{error}");
}

// @special: docs/messages/L1-messages#sending msg-inbox
// @special: docs/messages/L1-messages#reading read-scope
#[tokio::test]
async fn a_message_to_several_handles_needs_scope_on_all_to_send_and_on_one_to_read() {
    let mesh = Mesh::new();
    let bot = mesh
        .join_scoped("bot", &["inbox/open"], &["inbox/open", "hold/.*"])
        .await;
    mesh.join("milo").await;
    let both = json!({"targets": ["hidden", "open"], "content": "hi"});
    let start = mesh.head();
    mesh.refused("bot", "message_send", both.clone()).await;
    assert_eq!(mesh.head(), start);

    mesh.hold("bot", "open").await;
    let sent = mesh.ok("milo", "message_send", both).await;
    let holder = json!([{"session": bot, "watching": true}]);
    assert_eq!(sent["targets"][1]["holders"], holder);
    let delivered = mesh.deliveries("bot").await;
    assert_eq!(delivered[0]["key"], json!(["hidden", "open"]));
    let read = inbox(&mesh, "bot", "open").await;
    assert_eq!(read[0]["targets"], json!(["hidden", "open"]));
}

// @special: docs/messages/L1-messages#reading msg-conversation
#[tokio::test]
async fn a_conversation_is_everything_refs_between_messages_connect() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    let state = json!(mesh.set("milo", "task", json!(1)).await);
    let root = post(&mesh, "milo", "a", "root", &[]).await;
    let other = post(&mesh, "milo", "b", "other", &[&state]).await;
    let left = post(&mesh, "milo", "c", "left", &[&root]).await;
    let right = post(&mesh, "milo", "d", "right", &[&root]).await;
    // Refs to a state write connect nothing, in either direction.
    post(&mesh, "milo", "e", "about the task", &[&state]).await;
    let write = json!({"key": "task", "value": 2, "summary": "s", "refs": [right]});
    let written = mesh.ok("milo", "state_set", write).await["id"].clone();
    post(&mesh, "milo", "f", "about the write", &[&written]).await;

    let expected = ["root", "left", "right"];
    for id in [&root, &left, &right] {
        let read = conversation(&mesh, "milo", id).await;
        assert_eq!(contents(&read), expected);
    }
    assert_eq!(
        contents(&conversation(&mesh, "milo", &other).await),
        ["other"]
    );
    // Answering both joins them, in log order.
    post(&mesh, "milo", "g", "joined", &[&left, &other]).await;
    let read = conversation(&mesh, "milo", &other).await;
    assert_eq!(
        contents(&read),
        ["root", "other", "left", "right", "joined"]
    );
}

fn refs_stored(mesh: &Mesh) -> i64 {
    let db = rusqlite::Connection::open(mesh.dir.path().join(relay::store::FILE)).unwrap();
    db.query_row("SELECT count(*) FROM refs", [], |row| row.get(0))
        .unwrap()
}

// @special: docs/messages/L1-messages#reading msg-conversation
// @special: docs/topology/L1-topology#retention retention-prune
#[tokio::test]
async fn a_pruned_message_takes_its_links_with_it() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    let root = post(&mesh, "milo", "a", "root", &[]).await;
    post(&mesh, "milo", "a", "reply", &[&root, &root]).await;
    assert_eq!(refs_stored(&mesh), 1);
    mesh.pass(31 * DAY);
    mesh.join("nora").await;
    assert_eq!(refs_stored(&mesh), 0);
}

// @special: docs/messages/L1-messages#reading msg-conversation
// @special: docs/state/L1-state#changes refs-sync
#[tokio::test]
async fn a_reply_that_arrives_first_is_connected_once_its_message_does() {
    let hub = Mesh::new();
    let a = Member::wide(&hub);
    a.join("me").await;
    let root = post(&a, "me", "x", "root", &[]).await;
    post(&a, "me", "y", "reply", &[&root]).await;
    let (asked, answered): (Vec<Entry>, Vec<Entry>) = a
        .log_raw()
        .into_iter()
        .filter(|entry| entry.collection == "inbox")
        .partition(|entry| entry.data["targets"][0] == "x");

    let b = Member::wide(&hub);
    b.join("me").await;
    for entries in [answered, asked] {
        let reply = Reply {
            entries,
            more: true,
            ..Reply::default()
        };
        b.store.absorb(&Request::default(), reply).unwrap();
    }
    let read = conversation(&b, "me", &root).await;
    assert_eq!(contents(&read), ["reply", "root"]);
}

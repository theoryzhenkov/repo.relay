mod common;

use common::mesh::Mesh;
use serde_json::{Value, json};

// spec: docs/messages/L1-messages#msg-targets
// spec: docs/messages/L1-messages#msg-inbox
#[tokio::test]
async fn a_message_lands_in_each_targets_inbox() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    let start = mesh.head();
    let send = json!({"to": ["@a", "@.*", "@a"], "kind": "message", "summary": "s", "body": "b"});
    let sent = mesh.ok("milo", "message_send", send).await;
    let keys: Vec<_> = mesh
        .log(start)
        .iter()
        .map(|entry| json!([entry["collection"], entry["key"]]))
        .collect();
    // `@.*` is a handle here, not a pattern that also reaches `@a`.
    assert_eq!(json!(keys), json!([["inbox", "@a"], ["inbox", "@.*"]]));
    let inbox = mesh
        .ok("milo", "message_observe", json!({"handle": "@a"}))
        .await;
    assert_eq!(inbox["messages"][0]["message"], sent["message"]);
    assert_eq!(inbox["messages"][0]["body"], "b");

    for args in [
        json!({"kind": "message", "summary": "s", "body": ""}),
        json!({"to": ["a"], "thread": sent["thread"], "kind": "message", "summary": "s", "body": ""}),
        json!({"thread": "unknown", "kind": "message", "summary": "s", "body": ""}),
    ] {
        mesh.refused("milo", "message_send", args).await;
    }
}

// spec: docs/messages/L1-messages#msg-kinds
#[tokio::test]
async fn a_message_is_one_of_three_kinds() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    let send = |kind: &str| json!({"to": ["a"], "kind": kind, "summary": "s", "body": ""});
    mesh.ok("milo", "message_send", send("message")).await;
    mesh.ok("milo", "message_send", send("ask")).await;
    // A reply has to answer something.
    mesh.refused("milo", "message_send", send("reply")).await;
    mesh.refused("milo", "message_send", send("order")).await;
    let inbox = mesh
        .ok("milo", "message_observe", json!({"handle": "a"}))
        .await;
    let kinds: Vec<_> = inbox["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|message| message["kind"].clone())
        .collect();
    assert_eq!(kinds, ["message", "ask"]);
}

// spec: docs/messages/L1-messages#msg-thread
#[tokio::test]
async fn a_thread_reply_reaches_the_other_participants() {
    let mesh = Mesh::new();
    let milo = mesh.join("milo").await;
    for name in ["nora", "iris"] {
        mesh.join(name).await;
        mesh.hold(name, &format!("@{name}")).await;
    }
    let ask = json!({"to": ["@nora", "@iris"], "kind": "ask", "summary": "s", "body": ""});
    let ask = mesh.ok("milo", "message_send", ask).await;
    let reply = json!({"thread": ask["thread"], "kind": "reply", "summary": "yes", "body": ""});
    let reply = mesh.ok("nora", "message_send", reply).await;
    assert_eq!(reply["thread"], ask["thread"]);
    let mut reached: Vec<_> = reply["targets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|target| target["handle"].as_str().unwrap().to_owned())
        .collect();
    reached.sort();
    assert_eq!(reached, ["@iris".to_owned(), format!("session:{milo}")]);

    let thread = mesh
        .ok("iris", "message_observe", json!({"thread": ask["thread"]}))
        .await;
    assert_eq!(thread["messages"].as_array().unwrap().len(), 2);
    assert_eq!(thread["messages"][1]["cause"], ask["message"]);
}

// spec: docs/messages/L1-messages#msg-no-priority
// spec: docs/subscriptions/L1-subscriptions#watch-no-policy
#[tokio::test]
async fn neither_messages_nor_watches_take_an_urgency() {
    let mesh = Mesh::new();
    mesh.join("milo").await;
    for field in ["priority", "urgency", "trust", "wake"] {
        let mut send = json!({"to": ["a"], "kind": "message", "summary": "s", "body": ""});
        send[field] = json!("high");
        mesh.refused("milo", "message_send", send).await;
        let mut watch = json!({"collection": "inbox", "pattern": "a", "mode": "stream"});
        watch[field] = json!("high");
        mesh.refused("milo", "watch_set", json!({"create": [watch]}))
            .await;
    }
}

// spec: docs/messages/L1-messages#msg-no-proxy
#[tokio::test]
async fn only_message_send_puts_anything_in_an_inbox() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    mesh.join("milo").await;
    let start = mesh.head();
    mesh.hold("nora", "a").await;
    mesh.hold("milo", "a").await;
    let watch = json!({"collection": "state", "pattern": "k", "mode": "condition", "once": true});
    mesh.watch("nora", watch).await;
    mesh.set("milo", "k", json!(1)).await;
    let break_ = json!({"break": [{"session": nora, "pattern": "a"}]});
    mesh.ok("milo", "hold_set", break_).await;
    mesh.ok("nora", "leave", json!({})).await;
    assert!(
        mesh.log(start)
            .iter()
            .all(|entry| entry["collection"] != "inbox")
    );
}

// spec: docs/messages/L1-messages#result-targets
#[tokio::test]
async fn the_result_says_who_holds_and_who_watches_each_target() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    mesh.hold("nora", "@nora").await;
    mesh.join("milo").await;
    let status = async |to: &str| mesh.send("milo", to, "s").await["targets"][0].clone();

    assert_eq!(
        status("@nora").await,
        json!({"handle": "@nora", "status": "stored", "holders": [nora]})
    );
    let asks = json!({"collection": "inbox", "pattern": "@nora", "mode": "stream", "where": {"kind": "ask"}});
    mesh.watch("nora", asks).await;
    // The watch does not match this kind of message.
    assert_eq!(status("@nora").await["status"], "stored");
    let once = json!({"collection": "inbox", "pattern": "@n.*", "mode": "stream", "once": true});
    mesh.watch("nora", once).await;
    assert_eq!(status("@nora").await["status"], "watched");
    assert_eq!(status("@nora").await["status"], "stored");
    assert_eq!(
        status("@nobody").await,
        json!({"handle": "@nobody", "status": "unheld", "holders": []})
    );
}

// spec: docs/messages/L1-messages#result-no-read-claim
// spec: docs/messages/L1-messages#read-per-session
#[tokio::test]
async fn a_message_is_read_only_by_the_sessions_that_read_it() {
    let mesh = Mesh::new();
    let nora = mesh.join("nora").await;
    let iris = mesh.join("iris").await;
    mesh.hold("nora", "@team").await;
    let watch = json!({"collection": "inbox", "pattern": "@team", "mode": "stream"});
    mesh.watch("nora", watch).await;
    mesh.join("milo").await;
    mesh.send("milo", "@team", "s").await;
    assert_eq!(mesh.deliveries("nora").await.len(), 1);

    let read = async |who: &str| -> Value {
        let inbox = mesh
            .ok(who, "message_observe", json!({"handle": "@team"}))
            .await;
        inbox["messages"][0]["read_by"].clone()
    };
    // Neither the delivery nor the sender's own look counts.
    assert_eq!(read("milo").await, json!([]));
    assert_eq!(read("nora").await, json!([nora]));
    assert_eq!(read("milo").await, json!([nora]));
    mesh.pass(1);
    assert_eq!(read("iris").await, json!([nora, iris]));
}

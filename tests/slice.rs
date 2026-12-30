mod common;

use common::TestNode;
use serde_json::json;

// @special: docs/interface/L1-interface#events events-delivery
// @special: docs/interface/L1-interface#events events-small
// @special: docs/subscriptions/L1-subscriptions#delivery queue-payload
#[tokio::test]
async fn a_watched_message_is_pushed_without_its_body() {
    let node = TestNode::start().await;
    let nora = node.joined("nora-connection").await;
    let milo = node.joined("milo-connection").await;
    let watch = nora
        .ok(
            "watch_set",
            json!({"create": [{"where": {"collection": "inbox", "key": {"matches": "@nora"}}, "mode": "stream"}]}),
        )
        .await;
    nora.ok(
        "hold_set",
        json!({"take": [{"pattern": "@nora", "context": "my name"}]}),
    )
    .await;

    let mut frames = nora.stream(None).await;
    let active = frames.next("notifications/events/active").await;
    assert!(active["cursor"].is_string(), "{active}");

    let sent = milo
        .ok(
            "message_send",
            json!({"targets": ["@nora"], "content": "review?\nlong secret body"}),
        )
        .await;
    assert_eq!(sent["targets"][0]["holders"][0]["watching"], true, "{sent}");

    let event = frames.next("notifications/events/event").await;
    let from = milo.ok("session_observe", json!({})).await;
    assert_eq!(event["name"], "relay.delivery", "{event}");
    let watches = event["data"]["watches"].as_array().unwrap();
    assert_eq!(watches.len(), 2, "{event}");
    assert!(watches.contains(&watch["created"][0]["watch"]));
    assert_eq!(event["data"]["key"], json!(["@nora"]));
    assert_eq!(event["data"]["summary"], "review?");
    assert_eq!(event["data"]["actor"], from["sessions"][1]["session"]);
    assert!(!event.to_string().contains("long secret body"));

    // Handed out over Events, so no tool response repeats it.
    let next = nora.ok("wait", json!({"timeout_ms": 1})).await;
    assert_eq!(next.get("_deliveries"), None, "{next}");
}

// @special: docs/interface/L1-interface#events events-not-joined
#[tokio::test]
async fn events_before_join_fail_with_a_distinct_error() {
    let node = TestNode::start().await;
    let client = node.client("early");
    for method in ["events/stream", "events/poll"] {
        let response = client
            .post(method, json!({"name": "relay.delivery"}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200, "{method}");
        assert_eq!(response.headers()["content-type"], "application/json");
        let body: serde_json::Value = response.json().await.unwrap();
        assert_eq!(body["error"]["code"], -32024, "{body}");
        assert_eq!(body["error"]["data"], json!({"reason": "not_joined"}));
    }
    client.ok("join", json!({})).await;
    client
        .stream(None)
        .await
        .next("notifications/events/active")
        .await;
}

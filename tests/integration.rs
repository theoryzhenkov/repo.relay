use futures_util::{SinkExt, StreamExt};
use relay::hub::{HubCore, build_hub_router};
use relay::model::{MessageKind, MessagePriority, WakeTarget};
use relay::node::{
    HubBackend, NodeSecurityPolicy, NodeState, build_node_router, build_node_router_with_policy,
};
use relay::store::Store;
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio_tungstenite::tungstenite::Message as WsMsg;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

async fn spawn_router(router: axum::Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    format!("http://{}", addr)
}

async fn mcp_init(http: &reqwest::Client, base_url: &str) -> String {
    let resp = http
        .post(format!("{}/mcp", base_url))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": { "name": "test-client", "version": "0.2.0" }
            }
        }))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success());

    resp.headers()
        .get("mcp-session-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string()
}

async fn mcp_call(
    http: &reqwest::Client,
    base_url: &str,
    session_id: &str,
    tool: &str,
    args: Value,
) -> Value {
    let resp = http
        .post(format!("{}/mcp", base_url))
        .header("mcp-session-id", session_id)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": tool,
                "arguments": args
            }
        }))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success());
    let body: Value = resp.json().await.unwrap();
    let is_err = body["result"]["isError"].as_bool().unwrap_or(false);
    let text = body["result"]["content"][0]["text"].as_str().unwrap_or("");
    assert!(!is_err, "MCP tool '{}' failed: {}", tool, text);
    serde_json::from_str(text).expect("tool text must be JSON")
}

#[tokio::test]
async fn mcp_exposes_exact_v02_tool_surface_and_rejects_legacy_names() {
    let store = Store::open_in_memory().unwrap();
    let hub = Arc::new(HubCore::new(store, None));
    let node = Arc::new(NodeState::new(
        "astra".to_string(),
        HubBackend::Embedded(hub),
        WakeTarget::None,
    ));
    let url = spawn_router(build_node_router(node)).await;
    let http = reqwest::Client::new();

    let resp: Value = http
        .post(format!("{}/mcp", url))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/list",
            "params": {}
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let names: Vec<String> = resp["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        names,
        vec![
            "peer_set",
            "peer_observe",
            "conversation_act",
            "conversation_observe",
            "task_set",
            "task_observe",
            "context_set",
            "context_observe",
            "job_act",
            "job_observe",
            "wait_events",
        ]
    );

    // Legacy tool name must be rejected cleanly (no hidden dispatch).
    let sid = mcp_init(&http, &url).await;
    let legacy: Value = http
        .post(format!("{}/mcp", url))
        .header("mcp-session-id", &sid)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "checkin", "arguments": { "cwd": "/tmp" } }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(legacy["result"]["isError"], json!(true));
    assert!(
        legacy["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("unknown tool")
    );
}

#[tokio::test]
async fn workspace_busy_warning_and_alert_piggybacking() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().to_string_lossy().to_string();

    let store = Store::open_in_memory().unwrap();
    let hub = Arc::new(HubCore::new(store, None));
    let node = Arc::new(NodeState::new(
        "astra".to_string(),
        HubBackend::Embedded(hub),
        WakeTarget::None,
    ));
    let node_url = spawn_router(build_node_router(node)).await;
    let http = reqwest::Client::new();

    // Agent A checks in via peer_set
    let sid_a = mcp_init(&http, &node_url).await;
    let res_a = mcp_call(
        &http,
        &node_url,
        &sid_a,
        "peer_set",
        json!({
            "agent_id": "worker-a",
            "name": "worker-a",
            "role": "worker",
            "cwd": cwd,
            "summary": "Editing DNS config",
            "claimed_paths": ["terraform/dns/**"]
        }),
    )
    .await;
    assert_eq!(res_a["awareness"]["workspace_busy"], json!(false));

    // Agent B checks into the exact same workspace
    let sid_b = mcp_init(&http, &node_url).await;
    let res_b = mcp_call(
        &http,
        &node_url,
        &sid_b,
        "peer_set",
        json!({
            "agent_id": "worker-b",
            "name": "worker-b",
            "role": "worker",
            "cwd": cwd,
            "summary": "Touching nix modules"
        }),
    )
    .await;
    assert_eq!(res_b["awareness"]["workspace_busy"], json!(true));
    assert!(
        res_b["awareness"]["warning"]
            .as_str()
            .unwrap()
            .contains("WORKSPACE_BUSY")
    );
    assert_eq!(
        res_b["awareness"]["peers_in_repo"][0]["name"],
        json!("worker-a")
    );

    // Give wake dispatcher a moment to enqueue the workspace.busy passive_alert for Agent A
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Agent A's very next tool call gets `_alerts` piggybacked automatically with delivery=passive_alert!
    let next_a = mcp_call(&http, &node_url, &sid_a, "context_observe", json!({})).await;
    let alerts = next_a["_alerts"]
        .as_array()
        .expect("expected piggybacked _alerts");
    assert!(alerts.iter().any(|a| {
        a["kind"] == "workspace.busy"
            && a["delivery"] == "passive_alert"
            && a["summary"].as_str().unwrap().contains("worker-b")
    }));
}

#[tokio::test]
async fn multihost_hub_and_two_nodes_live_messaging_tasks_context() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().to_string_lossy().to_string();

    // Central Hub with bearer auth
    let store = Store::open_in_memory().unwrap();
    let hub = Arc::new(HubCore::new(store, Some("secret-tok".to_string())));
    let hub_url = spawn_router(build_hub_router(hub)).await;

    // Two remote nodes on different "hosts"
    let node_astra = Arc::new(NodeState::new(
        "astra".to_string(),
        HubBackend::Remote {
            base_url: hub_url.clone(),
            token: Some("secret-tok".to_string()),
            http: reqwest::Client::new(),
        },
        WakeTarget::None,
    ));
    let node_cortana = Arc::new(NodeState::new(
        "cortana".to_string(),
        HubBackend::Remote {
            base_url: hub_url.clone(),
            token: Some("secret-tok".to_string()),
            http: reqwest::Client::new(),
        },
        WakeTarget::None,
    ));

    let url_astra = spawn_router(build_node_router(node_astra)).await;
    let url_cortana = spawn_router(build_node_router(node_cortana)).await;
    let http = reqwest::Client::new();

    // Give remote WS bridges time to connect
    tokio::time::sleep(Duration::from_millis(120)).await;

    let sid_a = mcp_init(&http, &url_astra).await;
    let sid_b = mcp_init(&http, &url_cortana).await;

    // Check in on both hosts
    mcp_call(
        &http,
        &url_astra,
        &sid_a,
        "peer_set",
        json!({ "agent_id": "planner-11111111", "name": "planner", "role": "planner", "cwd": cwd }),
    )
    .await;
    let b_in = mcp_call(
        &http,
        &url_cortana,
        &sid_b,
        "peer_set",
        json!({ "agent_id": "worker-22222222", "name": "worker-1", "role": "worker", "cwd": cwd }),
    )
    .await;
    // Different hosts -> same repo peer visible, NOT workspace_busy!
    assert_eq!(b_in["awareness"]["workspace_busy"], json!(false));
    assert_eq!(
        b_in["awareness"]["peers_in_repo"].as_array().unwrap().len(),
        1
    );
    assert_eq!(
        b_in["awareness"]["peers_in_repo"][0]["host"],
        json!("astra")
    );

    // Start worker-1 waiting for events on cortana
    let http_wait = http.clone();
    let url_cortana_w = url_cortana.clone();
    let sid_b_w = sid_b.clone();
    let waiter = tokio::spawn(async move {
        mcp_call(
            &http_wait,
            &url_cortana_w,
            &sid_b_w,
            "wait_events",
            json!({ "timeout_ms": 5000, "kinds": ["msg."] }),
        )
        .await
    });

    tokio::time::sleep(Duration::from_millis(80)).await;

    // Planner on astra asks worker-1 a question via conversation_act(expect_reply=true)
    let ask_res = mcp_call(
        &http,
        &url_astra,
        &sid_a,
        "conversation_act",
        json!({
            "to": "worker-1",
            "body": "Is the build green on cortana?",
            "expect_reply": true
        }),
    )
    .await;
    let thread_id = ask_res["thread_id"].as_str().unwrap().to_string();

    // worker-1 receives the ask live over the Tailnet hub WS bridge with delivery=interrupt & sender handle!
    let wait_res = waiter.await.unwrap();
    let evts = wait_res["events"].as_array().unwrap();
    assert_eq!(evts.len(), 1);
    assert_eq!(evts[0]["kind"], json!("msg.ask"));
    assert_eq!(evts[0]["delivery"], json!("interrupt"));
    assert_eq!(evts[0]["payload"]["thread_id"], json!(thread_id));
    assert!(
        evts[0]["summary"]
            .as_str()
            .unwrap()
            .contains("planner (planner-)")
            || evts[0]["summary"].as_str().unwrap().contains("planner"),
        "expected human-readable sender handle in summary, got: {}",
        evts[0]["summary"]
    );

    // worker-1 replies on the thread (thread_id without `to`)
    let reply_res = mcp_call(
        &http,
        &url_cortana,
        &sid_b,
        "conversation_act",
        json!({ "thread_id": thread_id, "body": "Yes, all checks pass." }),
    )
    .await;
    assert_eq!(reply_res["kind"], json!("reply"));

    // conversation_observe(all: true) lists both messages in the repo
    let all_conv = mcp_call(
        &http,
        &url_astra,
        &sid_a,
        "conversation_observe",
        json!({ "all": true, "mark_read": false }),
    )
    .await;
    assert_eq!(all_conv["messages"].as_array().unwrap().len(), 2);

    // Shared context + optimistic version check
    let ctx1 = mcp_call(
        &http,
        &url_astra,
        &sid_a,
        "context_set",
        json!({ "key": "decisions/db", "summary": "SQLite WAL", "value": "Use bundled rusqlite." }),
    )
    .await;
    assert_eq!(ctx1["version"], json!(1));

    let ctx_get = mcp_call(
        &http,
        &url_cortana,
        &sid_b,
        "context_observe",
        json!({ "key": "decisions/db" }),
    )
    .await;
    assert_eq!(ctx_get["entry"]["value"], json!("Use bundled rusqlite."));

    // Durable task created on astra via task_set, updated & observed on cortana
    let t = mcp_call(
        &http,
        &url_astra,
        &sid_a,
        "task_set",
        json!({ "title": "Deploy hub to cortana", "role": "worker" }),
    )
    .await;
    let tid = t["id"].as_str().unwrap();
    let t_done = mcp_call(
        &http,
        &url_cortana,
        &sid_b,
        "task_set",
        json!({ "task_id": tid, "status": "done", "assignee": "worker-1", "note": "Shipped" }),
    )
    .await;
    assert_eq!(t_done["status"], json!("done"));

    let t_obs = mcp_call(
        &http,
        &url_cortana,
        &sid_b,
        "task_observe",
        json!({ "task_id": tid }),
    )
    .await;
    assert_eq!(t_obs["task"]["id"], json!(tid));
    assert_eq!(t_obs["task"]["status"], json!("done"));
}

#[tokio::test]
async fn nonblocking_exec_fast_slow_and_urgent_interrupt() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().to_string_lossy().to_string();

    let store = Store::open_in_memory().unwrap();
    let hub = Arc::new(HubCore::new(store, None));
    let node = Arc::new(NodeState::new(
        "astra".to_string(),
        HubBackend::Embedded(hub.clone()),
        WakeTarget::None,
    ));
    let node_url = spawn_router(build_node_router(node)).await;
    let http = reqwest::Client::new();

    let sid = mcp_init(&http, &node_url).await;
    let ci = mcp_call(
        &http,
        &node_url,
        &sid,
        "peer_set",
        json!({ "agent_id": "runner-agent", "cwd": cwd }),
    )
    .await;
    let repo_id = ci["agent"]["repo_id"].as_str().unwrap().to_string();

    // 1. Fast command completes inline within grace window AND emits ZERO job.exited alerts!
    let fast = mcp_call(
        &http,
        &node_url,
        &sid,
        "job_act",
        json!({ "cmd": "echo hello-relay", "wait_ms": 2000 }),
    )
    .await;
    assert_eq!(fast["job"]["status"], json!("exited"));
    assert_eq!(fast["job"]["exit_code"], json!(0));
    assert!(
        fast["job"]["tail"]
            .as_str()
            .unwrap()
            .contains("hello-relay")
    );

    tokio::time::sleep(Duration::from_millis(80)).await;
    let alerts_resp: Value = http
        .get(format!("{}/api/alerts/runner-agent", node_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        alerts_resp["alerts"].as_array().unwrap().len(),
        0,
        "fast inline job_act must not emit a duplicate job.exited alert"
    );

    // 1b. Backgrounded command (wait_ms=0) DOES emit job.exited (delivery=wake) when it finishes!
    let bg_fast = mcp_call(
        &http,
        &node_url,
        &sid,
        "job_act",
        json!({ "cmd": "sleep 0.15 && echo bg-done", "wait_ms": 0 }),
    )
    .await;
    assert_eq!(bg_fast["job"]["status"], json!("running"));
    tokio::time::sleep(Duration::from_millis(300)).await;
    let bg_alerts: Value = http
        .get(format!("{}/api/alerts/runner-agent", node_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        bg_alerts["alerts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a["kind"] == "job.exited" && a["delivery"] == "wake"),
        "backgrounded job_act must emit job.exited with delivery=wake when finished"
    );

    // 2. wait_ms=0 returns immediately as running, job_observe inspects it, job_act(kill=true) stops it
    let bg = mcp_call(
        &http,
        &node_url,
        &sid,
        "job_act",
        json!({ "cmd": "sleep 10", "wait_ms": 0 }),
    )
    .await;
    assert_eq!(bg["job"]["status"], json!("running"));
    let bg_id = bg["job"]["job_id"].as_str().unwrap().to_string();
    let observed = mcp_call(
        &http,
        &node_url,
        &sid,
        "job_observe",
        json!({ "job_id": bg_id }),
    )
    .await;
    assert_eq!(observed["status"], json!("running"));
    let _ = mcp_call(
        &http,
        &node_url,
        &sid,
        "job_act",
        json!({ "job_id": bg_id, "kill": true }),
    )
    .await;

    // 3. Urgent message (delivery=interrupt) interrupts a 4s job_act grace window immediately!
    let hub_clone = hub.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(150)).await;
        hub_clone
            .send_message(relay::model::SendMessageRequest {
                repo_id,
                from_agent: "planner".to_string(),
                to_target: "runner-agent".to_string(),
                kind: MessageKind::Direct,
                priority: MessagePriority::Urgent,
                thread_id: None,
                body: "Stop and check auth.rs!".to_string(),
                notify_on_idle: None,
            })
            .unwrap();
    });

    let started = Instant::now();
    let interrupted = mcp_call(
        &http,
        &node_url,
        &sid,
        "job_act",
        json!({ "cmd": "sleep 5", "wait_ms": 4000 }),
    )
    .await;
    let elapsed = started.elapsed();

    assert!(
        elapsed < Duration::from_secs(2),
        "job_act should have been interrupted early, took {:?}",
        elapsed
    );
    assert_eq!(interrupted["job"]["status"], json!("running"));
    assert_eq!(
        interrupted["interrupted_by_event"]["kind"],
        json!("msg.received")
    );
    assert_eq!(
        interrupted["interrupted_by_event"]["delivery"],
        json!("interrupt")
    );

    let job_id = interrupted["job"]["job_id"].as_str().unwrap();
    let _ = mcp_call(
        &http,
        &node_url,
        &sid,
        "job_act",
        json!({ "job_id": job_id, "kill": true }),
    )
    .await;
}

#[tokio::test]
async fn peer_status_not_alerted_and_wait_states_track_jobs_and_asks() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().to_string_lossy().to_string();

    let store = Store::open_in_memory().unwrap();
    let hub = Arc::new(HubCore::new(store, None));
    let node = Arc::new(NodeState::new(
        "astra".to_string(),
        HubBackend::Embedded(hub),
        WakeTarget::None,
    ));
    let node_url = spawn_router(build_node_router(node)).await;
    let http = reqwest::Client::new();

    let sid_a = mcp_init(&http, &node_url).await;
    let sid_b = mcp_init(&http, &node_url).await;

    mcp_call(
        &http,
        &node_url,
        &sid_a,
        "peer_set",
        json!({ "agent_id": "agent-a", "cwd": cwd }),
    )
    .await;
    mcp_call(
        &http,
        &node_url,
        &sid_b,
        "peer_set",
        json!({ "agent_id": "agent-b", "cwd": cwd }),
    )
    .await;
    // Drain initial workspace.busy alert
    tokio::time::sleep(Duration::from_millis(50)).await;
    let _: Value = http
        .get(format!("{}/api/alerts/agent-a", node_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    // 1. Agent B updates status -> Agent A must NOT get a noisy peer.status alert!
    mcp_call(
        &http,
        &node_url,
        &sid_b,
        "peer_set",
        json!({ "status": "ready", "summary": "Standing by" }),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let alerts: Value = http
        .get(format!("{}/api/alerts/agent-a", node_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        alerts["alerts"].as_array().unwrap().len(),
        0,
        "peer.status (observe) must not enqueue into agent alerts"
    );

    // 2. Agent A starts a background job -> wait-states reports waiting with running_jobs
    let bg = mcp_call(
        &http,
        &node_url,
        &sid_a,
        "job_act",
        json!({ "cmd": "sleep 5", "wait_ms": 0 }),
    )
    .await;
    let jid = bg["job"]["job_id"].as_str().unwrap().to_string();
    let ws1: Value = http
        .get(format!("{}/api/wait-states", node_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ws1["states"]["agent-a"]["waiting"], json!(true));
    assert_eq!(
        ws1["states"]["agent-a"]["running_jobs"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    mcp_call(
        &http,
        &node_url,
        &sid_a,
        "job_act",
        json!({ "job_id": jid, "kill": true }),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    // 3. Agent A asks Agent B -> wait-states reports pending_asks; clears on adapter runtime turn_started
    let ask = mcp_call(
        &http,
        &node_url,
        &sid_a,
        "conversation_act",
        json!({ "to": "agent-b", "body": "Ready to merge?", "expect_reply": true }),
    )
    .await;
    let _tid = ask["thread_id"].as_str().unwrap();

    let ws2: Value = http
        .get(format!("{}/api/wait-states", node_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ws2["states"]["agent-a"]["waiting"], json!(true));
    assert_eq!(
        ws2["states"]["agent-a"]["pending_asks"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    // New turn starts via /api/adapter/runtime -> stale ask clears from wait-states
    http.post(format!("{}/api/adapter/runtime", node_url))
        .json(&json!({
            "agent_id": "agent-a",
            "turn_state": "running",
            "turn_started": true
        }))
        .send()
        .await
        .unwrap();
    let ws3: Value = http
        .get(format!("{}/api/wait-states", node_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        ws3["states"].get("agent-a").is_none(),
        "runtime turn_started must clear pending_asks from wait-states"
    );
}

#[tokio::test]
async fn mcp_session_identity_survives_node_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().to_string_lossy().to_string();
    let state_file = tmp.path().join("node-sessions.json");
    let db_path = tmp.path().join("hub.db");

    let http = reqwest::Client::new();
    let agent_uuid = "83b43d7f-2c3d-4b42-9f4e-06fe27b52877";

    // First node instance: initialize with X-Relay-Agent header & peer_set
    let sid = {
        let store = Store::open(&db_path).unwrap();
        let hub = Arc::new(HubCore::new(store, None));
        let node = Arc::new(NodeState::new_with_state_file(
            "astra".to_string(),
            HubBackend::Embedded(hub),
            WakeTarget::None,
            Some(state_file.clone()),
        ));
        let url = spawn_router(build_node_router(node)).await;
        let resp = http
            .post(format!("{}/mcp", url))
            .header("x-relay-agent", agent_uuid)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": { "protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": { "name": "test", "version": "0.2" } }
            }))
            .send()
            .await
            .unwrap();
        let sid = resp
            .headers()
            .get("mcp-session-id")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        mcp_call(&http, &url, &sid, "peer_set", json!({ "cwd": cwd })).await;
        sid
    };

    // Second node instance (simulating launchd restart): reuse same state_file & db_path
    let store2 = Store::open(&db_path).unwrap();
    let hub2 = Arc::new(HubCore::new(store2, None));
    let node2 = Arc::new(NodeState::new_with_state_file(
        "astra".to_string(),
        HubBackend::Embedded(hub2),
        WakeTarget::None,
        Some(state_file),
    ));
    let url2 = spawn_router(build_node_router(node2)).await;

    // Call job_act with ONLY the old Mcp-Session-Id (no X-Relay-Agent, no cwd, no re-peer_set!)
    let exec_res = mcp_call(
        &http,
        &url2,
        &sid,
        "job_act",
        json!({ "cmd": "echo survived-restart", "wait_ms": 2000 }),
    )
    .await;
    assert_eq!(exec_res["job"]["agent_id"], json!(agent_uuid));
    assert_eq!(exec_res["job"]["exit_code"], json!(0));
}

fn count_open_fds() -> usize {
    for dir in ["/dev/fd", "/proc/self/fd"] {
        if let Ok(entries) = std::fs::read_dir(dir) {
            return entries.count();
        }
    }
    0
}

#[tokio::test]
async fn exec_300_sequential_jobs_does_not_leak_pipe_fds_and_surfaces_os_errors() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().to_string_lossy().to_string();

    let store = Store::open_in_memory().unwrap();
    let hub = Arc::new(HubCore::new(store, None));
    let node = Arc::new(NodeState::new(
        "astra".to_string(),
        HubBackend::Embedded(hub),
        WakeTarget::None,
    ));
    let url = spawn_router(build_node_router(node)).await;
    let http = reqwest::Client::new();
    let sid = mcp_init(&http, &url).await;

    mcp_call(
        &http,
        &url,
        &sid,
        "peer_set",
        json!({ "agent_id": "fd-test-agent", "cwd": cwd }),
    )
    .await;

    // Warm up one call so HTTP keep-alive sockets are established before baseline.
    let warm = mcp_call(
        &http,
        &url,
        &sid,
        "job_act",
        json!({ "cmd": "true", "wait_ms": 2000 }),
    )
    .await;
    assert_eq!(warm["job"]["exit_code"], json!(0));
    tokio::time::sleep(Duration::from_millis(50)).await;
    let fds_before = count_open_fds();

    for i in 0..300 {
        let res = mcp_call(
            &http,
            &url,
            &sid,
            "job_act",
            json!({ "cmd": format!("echo job-{}", i), "wait_ms": 2000 }),
        )
        .await;
        assert_eq!(res["job"]["status"], json!("exited"));
        assert_eq!(res["job"]["exit_code"], json!(0));
    }

    tokio::time::sleep(Duration::from_millis(100)).await;
    let fds_after = count_open_fds();
    let delta = fds_after.saturating_sub(fds_before);
    assert!(
        delta <= 16,
        "PIPE FD leak detected across 300 job_act jobs: fds_before={}, fds_after={} (delta={})",
        fds_before,
        fds_after,
        delta
    );

    // Verify spawn failure surfaces the underlying std::io::Error (e.g. os error 2).
    let bad_cwd = format!("{}/does-not-exist-subdir", cwd);
    let resp = http
        .post(format!("{}/mcp", url))
        .header("mcp-session-id", &sid)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 99,
            "method": "tools/call",
            "params": {
                "name": "job_act",
                "arguments": { "cmd": "true", "cwd": bad_cwd }
            }
        }))
        .send()
        .await
        .unwrap();
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["result"]["isError"], json!(true));
    let err_text = body["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        err_text.contains("failed to spawn command")
            && (err_text.contains("No such file or directory") || err_text.contains("os error")),
        "expected underlying io::Error in spawn error, got: {}",
        err_text
    );
}

#[tokio::test]
async fn cross_repo_peer_observe_alias_addressing_and_idle_persistence() {
    let repo_a = tempfile::tempdir().unwrap();
    let repo_b = tempfile::tempdir().unwrap();
    let cwd_a = repo_a.path().to_string_lossy().to_string();
    let cwd_b = repo_b.path().to_string_lossy().to_string();

    let store = Store::open_in_memory().unwrap();
    let hub = Arc::new(HubCore::new(store, None));
    let node = Arc::new(NodeState::new(
        "astra".to_string(),
        HubBackend::Embedded(hub),
        WakeTarget::None,
    ));
    let url = spawn_router(build_node_router(node)).await;
    let http = reqwest::Client::new();

    let sid_a = mcp_init(&http, &url).await;
    let sid_b = mcp_init(&http, &url).await;

    // Agent A in repo_a (posthaste)
    mcp_call(
        &http,
        &url,
        &sid_a,
        "peer_set",
        json!({
            "agent_id": "11111111-1111-1111-1111-111111111111",
            "name": "posthaste-coord",
            "role": "coordinator",
            "cwd": cwd_a,
            "summary": "Coordinating posthaste"
        }),
    )
    .await;

    // Agent B in repo_b auto-registered by harness runtime update with workspace aliases, idle
    let runtime_b: Value = http
        .post(format!("{}/api/adapter/runtime", url))
        .json(&json!({
            "agent_id": "22222222-2222-2222-2222-222222222222",
            "default_name": "harnesses",
            "workspace_aliases": ["harnesses", "workspace:harnesses", "Ops Atlas Harnesses"],
            "default_cwd": cwd_b,
            "turn_state": "idle",
            "last_activity": "Maintaining harnesses"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(runtime_b["status"], json!("ready"));
    assert_eq!(runtime_b["name"], json!("harnesses"));

    // 1. Cross-repo peer_observe discovers ready Agent B from Agent A's session!
    let peers = mcp_call(
        &http,
        &url,
        &sid_a,
        "peer_observe",
        json!({ "query": "harnesses" }),
    )
    .await;
    let list = peers["peers"].as_array().unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0]["id"], json!("22222222-2222-2222-2222-222222222222"));
    assert!(
        list[0]["aliases"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == "workspace:harnesses")
    );

    // Filter out ready peers
    let active_only = mcp_call(
        &http,
        &url,
        &sid_a,
        "peer_observe",
        json!({ "query": "harnesses", "include_ready": false }),
    )
    .await;
    assert_eq!(active_only["peers"].as_array().unwrap().len(), 0);

    // 2. Cross-repo DM via workspace:<name> alias resolves Agent B across repos!
    let sent = mcp_call(
        &http,
        &url,
        &sid_a,
        "conversation_act",
        json!({
            "to": "workspace:harnesses",
            "body": "Please bump relay flake input"
        }),
    )
    .await;
    assert_eq!(
        sent["resolved_targets"],
        json!(["22222222-2222-2222-2222-222222222222"])
    );
    assert_eq!(sent["wake_status"], json!("no_wake_adapter"));

    // 3. Agent B (in repo_b) reads its inbox via conversation_observe and sees the cross-repo message!
    mcp_call(
        &http,
        &url,
        &sid_b,
        "peer_set",
        json!({
            "agent_id": "22222222-2222-2222-2222-222222222222",
            "cwd": cwd_b
        }),
    )
    .await;
    let inbox_b = mcp_call(
        &http,
        &url,
        &sid_b,
        "conversation_observe",
        json!({ "unread_only": true }),
    )
    .await;
    let msgs = inbox_b["messages"].as_array().unwrap();
    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0]["body"], json!("Please bump relay flake input"));
}

#[tokio::test]
async fn bidirectional_ws_adapter_receipts_ack_wake_and_notify_on_idle_watchers() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().to_string_lossy().to_string();

    let store = Store::open_in_memory().unwrap();
    let hub = Arc::new(HubCore::new(store, None));
    let node = Arc::new(NodeState::new(
        "astra".to_string(),
        HubBackend::Embedded(hub),
        WakeTarget::None,
    ));
    let url = spawn_router(build_node_router(node)).await;
    let http = reqwest::Client::new();

    let sid_a = mcp_init(&http, &url).await;
    let sid_b = mcp_init(&http, &url).await;

    mcp_call(
        &http,
        &url,
        &sid_a,
        "peer_set",
        json!({ "agent_id": "asker-1", "name": "asker", "cwd": cwd }),
    )
    .await;
    mcp_call(
        &http,
        &url,
        &sid_b,
        "peer_set",
        json!({ "agent_id": "worker-1", "name": "worker", "cwd": cwd }),
    )
    .await;

    // 1. Finished target returns wake_status = queued_offline
    mcp_call(
        &http,
        &url,
        &sid_b,
        "peer_set",
        json!({ "status": "finished" }),
    )
    .await;
    let offline_send = mcp_call(
        &http,
        &url,
        &sid_a,
        "conversation_act",
        json!({ "to": "worker", "body": "Offline ping" }),
    )
    .await;
    assert_eq!(offline_send["wake_status"], json!("queued_offline"));

    // Bring worker back to ready
    mcp_call(
        &http,
        &url,
        &sid_b,
        "peer_set",
        json!({ "status": "ready" }),
    )
    .await;

    // 2. Connect a simulated bidirectional wake adapter on /ws/events?adapter=paseo-relay
    //    that sends wake_receipt frames directly back over the same WebSocket!
    let ws_url = url.replacen("http://", "ws://", 1) + "/ws/events?adapter=paseo-relay";
    let (ws_stream, _) = tokio_tungstenite::connect_async(ws_url.into_client_request().unwrap())
        .await
        .unwrap();
    let (mut ws_write, mut ws_read) = ws_stream.split();
    let adapter_task = tokio::spawn(async move {
        while let Some(Ok(WsMsg::Text(txt))) = ws_read.next().await {
            if let Ok(evt) = serde_json::from_str::<Value>(&txt)
                && matches!(evt["delivery"].as_str(), Some("wake") | Some("interrupt"))
                && evt["kind"]
                    .as_str()
                    .map(|k| k.starts_with("msg."))
                    .unwrap_or(false)
            {
                let evt_id = evt["id"].as_str().unwrap().to_string();
                let target = evt["target_agents"][0].as_str().unwrap().to_string();
                let frame = json!({
                    "type": "wake_receipt",
                    "event_id": evt_id,
                    "agent_id": target,
                    "status": "woken",
                    "detail": "delivered via bidirectional WS"
                });
                let _ = ws_write.send(WsMsg::Text(frame.to_string().into())).await;
            }
        }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;

    // 3. conversation_act(notify_on_idle=true) returns wake_status = woken and creates an ask_watcher!
    let ask = mcp_call(
        &http,
        &url,
        &sid_a,
        "conversation_act",
        json!({
            "to": "worker",
            "body": "What is the status?",
            "notify_on_idle": true
        }),
    )
    .await;
    assert_eq!(ask["wake_status"], json!("woken"));
    let ask_msg_id = ask["id"].as_str().unwrap().to_string();
    let ask_tid = ask["thread_id"].as_str().unwrap().to_string();

    // Unread wakeups lists the ask message before ack-wake, then excludes it after ack-wake.
    let wakeups_before: Value = http
        .get(format!("{}/api/adapter/unread-wakeups?since_secs=600", url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        wakeups_before
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["message"]["id"] == ask_msg_id)
    );
    http.post(format!("{}/api/adapter/ack-wake", url))
        .json(&json!({ "message_id": ask_msg_id, "agent_id": "worker-1" }))
        .send()
        .await
        .unwrap();
    let wakeups_after: Value = http
        .get(format!("{}/api/adapter/unread-wakeups?since_secs=600", url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        !wakeups_after
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["message"]["id"] == ask_msg_id)
    );

    // Watcher exists for worker-1
    let watchers: Value = http
        .get(format!("{}/api/adapter/ask-watchers/worker-1", url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(watchers.as_array().unwrap().len(), 1);
    assert_eq!(watchers[0]["thread_id"], json!(ask_tid));

    // Consuming watcher is atomic (true first time, false second time)
    let c1: Value = http
        .post(format!(
            "{}/api/adapter/ask-watchers/{}/consume",
            url, ask_tid
        ))
        .json(&json!({ "target_agent": "worker-1" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(c1["consumed"], json!(true));
    let c2: Value = http
        .post(format!(
            "{}/api/adapter/ask-watchers/{}/consume",
            url, ask_tid
        ))
        .json(&json!({ "target_agent": "worker-1" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(c2["consumed"], json!(false));

    // 4. Explicit thread reply automatically cancels a notify_on_idle watcher!
    let ask2 = mcp_call(
        &http,
        &url,
        &sid_a,
        "conversation_act",
        json!({
            "to": "worker",
            "body": "Second check",
            "notify_on_idle": true
        }),
    )
    .await;
    let ask2_tid = ask2["thread_id"].as_str().unwrap().to_string();
    mcp_call(
        &http,
        &url,
        &sid_b,
        "conversation_act",
        json!({ "thread_id": ask2_tid, "body": "All green!" }),
    )
    .await;
    let watchers_after_reply: Value = http
        .get(format!("{}/api/adapter/ask-watchers/worker-1", url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(watchers_after_reply.as_array().unwrap().len(), 0);

    // 5. Separated agent vs harness state: harness turn_state="idle" preserves explicit Blocked
    //    and transitions Active -> Ready deterministically with ZERO patch flags!
    mcp_call(
        &http,
        &url,
        &sid_b,
        "peer_set",
        json!({ "status": "blocked", "summary": "Waiting on external CI" }),
    )
    .await;
    let preserved: Value = http
        .post(format!("{}/api/adapter/runtime", url))
        .json(&json!({
            "agent_id": "worker-1",
            "turn_state": "idle"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(preserved["status"], json!("blocked"));

    mcp_call(
        &http,
        &url,
        &sid_b,
        "peer_set",
        json!({ "status": "active" }),
    )
    .await;
    let transitioned: Value = http
        .post(format!("{}/api/adapter/runtime", url))
        .json(&json!({
            "agent_id": "worker-1",
            "turn_state": "idle"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(transitioned["status"], json!("ready"));

    adapter_task.abort();
}

#[tokio::test]
async fn peer_observe_inspect_sticky_cwd_disjoint_busy_and_ask_wait_ms() {
    let umbrella = tempfile::tempdir().unwrap();
    // Create a child project dir so `umbrella` is recognized as an umbrella container dir.
    std::fs::create_dir_all(umbrella.path().join("prj.alpha")).unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    let umbrella_cwd = umbrella.path().to_string_lossy().to_string();
    let repo_cwd = repo_dir.path().to_string_lossy().to_string();

    let store = Store::open_in_memory().unwrap();
    let hub = Arc::new(HubCore::new(store, None));
    let node = Arc::new(NodeState::new(
        "astra".to_string(),
        HubBackend::Embedded(hub),
        WakeTarget::None,
    ));
    let url = spawn_router(build_node_router(node)).await;
    let http = reqwest::Client::new();

    let sid_a = mcp_init(&http, &url).await;
    let sid_b = mcp_init(&http, &url).await;

    // 1. Umbrella dir: two working agents in an umbrella container dir do NOT trigger WORKSPACE_BUSY.
    mcp_call(
        &http,
        &url,
        &sid_a,
        "peer_set",
        json!({ "agent_id": "aaaa1111-0000-0000-0000-000000000001", "name": "alpha", "cwd": umbrella_cwd }),
    )
    .await;
    let b_umb = mcp_call(
        &http,
        &url,
        &sid_b,
        "peer_set",
        json!({ "agent_id": "bbbb2222-0000-0000-0000-000000000002", "name": "beta", "cwd": umbrella_cwd }),
    )
    .await;
    assert_eq!(
        b_umb["awareness"]["workspace_busy"],
        json!(false),
        "umbrella container dir must not trigger WORKSPACE_BUSY"
    );

    // 2. Sticky cwd & explicit name: Agent A checks into repo_cwd; harness runtime sync
    //    passing umbrella_cwd & default_name must NOT overwrite Agent A's explicit name or cwd!
    mcp_call(
        &http,
        &url,
        &sid_a,
        "peer_set",
        json!({
            "agent_id": "aaaa1111-0000-0000-0000-000000000001",
            "cwd": repo_cwd,
            "claimed_paths": ["packages/brand/**"]
        }),
    )
    .await;
    let synced: Value = http
        .post(format!("{}/api/adapter/runtime", url))
        .json(&json!({
            "agent_id": "aaaa1111-0000-0000-0000-000000000001",
            "default_name": "umbrella-alias",
            "workspace_aliases": ["brand-ws", "workspace:brand-ws"],
            "default_cwd": umbrella_cwd,
            "turn_state": "running",
            "pending_permission": true,
            "last_activity": "Building brand CSS tokens"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let repo_cwd_canon = std::fs::canonicalize(repo_dir.path())
        .unwrap()
        .to_string_lossy()
        .to_string();
    assert_eq!(synced["name"], json!("alpha"));
    assert_eq!(synced["cwd"], json!(repo_cwd_canon));
    assert_eq!(synced["turn_state"], json!("running"));
    assert_eq!(synced["pending_permission"], json!(true));
    assert_eq!(synced["last_activity"], json!("Building brand CSS tokens"));

    // 3. Disjoint claimed_paths in the same non-umbrella directory suppresses WORKSPACE_BUSY!
    let b_disjoint = mcp_call(
        &http,
        &url,
        &sid_b,
        "peer_set",
        json!({
            "agent_id": "bbbb2222-0000-0000-0000-000000000002",
            "cwd": repo_cwd,
            "claimed_paths": ["apps/docs/**"]
        }),
    )
    .await;
    assert_eq!(
        b_disjoint["awareness"]["workspace_busy"],
        json!(false),
        "disjoint claimed_paths must not trigger WORKSPACE_BUSY"
    );

    // 4. peer_observe(peer=...) resolves by short ID prefix and returns turn_state, last_activity, and jobs.
    let inspected = mcp_call(
        &http,
        &url,
        &sid_b,
        "peer_observe",
        json!({ "peer": "aaaa1111" }),
    )
    .await;
    assert_eq!(inspected["peer"]["name"], json!("alpha"));
    assert_eq!(inspected["peer"]["turn_state"], json!("running"));
    assert_eq!(inspected["peer"]["pending_permission"], json!(true));
    assert_eq!(
        inspected["peer"]["last_activity"],
        json!("Building brand CSS tokens")
    );

    // 5. conversation_act with wait_ms returns a fast reply inline in 1 call!
    let http_b = http.clone();
    let url_b = url.clone();
    let sid_b_clone = sid_b.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(120)).await;
        let inbox = mcp_call(
            &http_b,
            &url_b,
            &sid_b_clone,
            "conversation_observe",
            json!({ "unread_only": true }),
        )
        .await;
        let tid = inbox["messages"][0]["thread_id"]
            .as_str()
            .unwrap()
            .to_string();
        mcp_call(
            &http_b,
            &url_b,
            &sid_b_clone,
            "conversation_act",
            json!({ "thread_id": tid, "body": "Fast inline answer!" }),
        )
        .await;
    });

    let asked = mcp_call(
        &http,
        &url,
        &sid_a,
        "conversation_act",
        json!({
            "to": "beta",
            "body": "Quick diagnostic?",
            "wait_ms": 4000
        }),
    )
    .await;
    assert_eq!(asked["reply"]["body"], json!("Fast inline answer!"));
}

#[tokio::test]
async fn node_security_blocks_cross_origin_and_dns_rebinding_allows_local_clients() {
    let store = Store::open_in_memory().unwrap();
    let hub = Arc::new(HubCore::new(store, None));
    let node = Arc::new(NodeState::new(
        "host-a".to_string(),
        HubBackend::Embedded(hub.clone()),
        WakeTarget::None,
    ));
    let url = spawn_router(build_node_router(node.clone())).await;
    let http = reqwest::Client::new();

    // 1. Non-browser clients (no Origin header, loopback Host) work normally on /mcp and /api/*.
    let sid = mcp_init(&http, &url).await;
    let list_ok = http
        .get(format!("{}/api/agents", url))
        .send()
        .await
        .unwrap();
    assert_eq!(list_ok.status(), reqwest::StatusCode::OK);

    // 2. Cross-origin Origin: https://evil.example to /mcp and /api/* is rejected (403 Forbidden).
    let evil_mcp = http
        .post(format!("{}/mcp", url))
        .header("origin", "https://evil.example")
        .header("mcp-session-id", &sid)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 9,
            "method": "tools/list",
            "params": {}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(evil_mcp.status(), reqwest::StatusCode::FORBIDDEN);

    let evil_api = http
        .get(format!("{}/api/agents", url))
        .header("origin", "https://evil.example")
        .send()
        .await
        .unwrap();
    assert_eq!(evil_api.status(), reqwest::StatusCode::FORBIDDEN);

    let bypass_origin = http
        .get(format!("{}/api/agents", url))
        .header("origin", "http://localhost.evil.example")
        .send()
        .await
        .unwrap();
    assert_eq!(bypass_origin.status(), reqwest::StatusCode::FORBIDDEN);

    let null_origin = http
        .get(format!("{}/api/agents", url))
        .header("origin", "null")
        .send()
        .await
        .unwrap();
    assert_eq!(null_origin.status(), reqwest::StatusCode::FORBIDDEN);

    // 3. Valid loopback browser Origin (any port, IPv4 / localhost / IPv6) is allowed and gets CORS headers.
    for ok_origin in [
        "http://127.0.0.1:3000",
        "http://localhost:5173",
        "http://[::1]:8080",
    ] {
        let ok_resp = http
            .get(format!("{}/api/agents", url))
            .header("origin", ok_origin)
            .send()
            .await
            .unwrap();
        assert_eq!(
            ok_resp.status(),
            reqwest::StatusCode::OK,
            "loopback origin {} should be allowed",
            ok_origin
        );
        assert_eq!(
            ok_resp
                .headers()
                .get("access-control-allow-origin")
                .and_then(|v| v.to_str().ok()),
            Some(ok_origin)
        );
    }

    // 4. Rebound Host: evil.example to localhost node is rejected (403 Forbidden) on /mcp and /api/*.
    let rebound_mcp = http
        .post(format!("{}/mcp", url))
        .header("host", "evil.example")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/list",
            "params": {}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(rebound_mcp.status(), reqwest::StatusCode::FORBIDDEN);

    let rebound_api = http
        .get(format!("{}/api/agents", url))
        .header("host", "evil.example:7421")
        .send()
        .await
        .unwrap();
    assert_eq!(rebound_api.status(), reqwest::StatusCode::FORBIDDEN);

    // 5. Non-loopback bind policy allows non-loopback Host while still blocking cross-origin CSRF.
    let public_policy = NodeSecurityPolicy::for_bind("0.0.0.0:7421".parse().unwrap());
    let url_non_loopback = spawn_router(build_node_router_with_policy(node, public_policy)).await;
    let non_loopback_host_ok = http
        .get(format!("{}/api/agents", url_non_loopback))
        .header("host", "devbox.internal:7421")
        .send()
        .await
        .unwrap();
    assert_eq!(non_loopback_host_ok.status(), reqwest::StatusCode::OK);

    let non_loopback_evil_origin = http
        .get(format!("{}/api/agents", url_non_loopback))
        .header("host", "devbox.internal:7421")
        .header("origin", "https://evil.example")
        .send()
        .await
        .unwrap();
    assert_eq!(
        non_loopback_evil_origin.status(),
        reqwest::StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn harness_provider_model_mode_roundtrip_and_preserved_across_peer_set() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().to_string_lossy().to_string();

    let store = Store::open_in_memory().unwrap();
    let hub = Arc::new(HubCore::new(store, None));
    let node = Arc::new(NodeState::new(
        "host-a".to_string(),
        HubBackend::Embedded(hub),
        WakeTarget::None,
    ));
    let url = spawn_router(build_node_router(node)).await;
    let http = reqwest::Client::new();

    let sid_a = mcp_init(&http, &url).await;
    let sid_b = mcp_init(&http, &url).await;

    let agent_id = "cccc3333-0000-0000-0000-000000000003";

    // 1. Harness adapter publishes provider/model/mode_id/thinking_option_id via /api/adapter/runtime.
    let synced: Value = http
        .post(format!("{}/api/adapter/runtime", url))
        .json(&json!({
            "agent_id": agent_id,
            "default_cwd": cwd,
            "turn_state": "running",
            "provider": "codex",
            "model": "gpt-5.4",
            "mode_id": "auto",
            "thinking_option_id": "high"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(synced["provider"], json!("codex"));
    assert_eq!(synced["model"], json!("gpt-5.4"));
    assert_eq!(synced["mode_id"], json!("auto"));
    assert_eq!(synced["thinking_option_id"], json!("high"));

    // 2. Agent calls peer_set — harness-owned provider/model/mode_id/thinking_option_id MUST NOT be overwritten!
    let updated = mcp_call(
        &http,
        &url,
        &sid_a,
        "peer_set",
        json!({
            "agent_id": agent_id,
            "name": "worker-codex",
            "summary": "Implementing security middleware"
        }),
    )
    .await;
    assert_eq!(updated["agent"]["name"], json!("worker-codex"));
    assert_eq!(updated["agent"]["provider"], json!("codex"));
    assert_eq!(updated["agent"]["model"], json!("gpt-5.4"));
    assert_eq!(updated["agent"]["mode_id"], json!("auto"));
    assert_eq!(updated["agent"]["thinking_option_id"], json!("high"));

    // 3. Peer discovers it via peer_observe list (searchable by model/provider) AND peer_observe inspect!
    let list_res = mcp_call(
        &http,
        &url,
        &sid_b,
        "peer_observe",
        json!({ "query": "gpt-5.4" }),
    )
    .await;
    let peers = list_res["peers"].as_array().unwrap();
    assert_eq!(peers.len(), 1);
    assert_eq!(peers[0]["name"], json!("worker-codex"));
    assert_eq!(peers[0]["provider"], json!("codex"));
    assert_eq!(peers[0]["model"], json!("gpt-5.4"));
    assert_eq!(peers[0]["mode_id"], json!("auto"));
    assert_eq!(peers[0]["thinking_option_id"], json!("high"));

    let inspect_res = mcp_call(
        &http,
        &url,
        &sid_b,
        "peer_observe",
        json!({ "peer": "worker-codex" }),
    )
    .await;
    assert_eq!(inspect_res["peer"]["provider"], json!("codex"));
    assert_eq!(inspect_res["peer"]["model"], json!("gpt-5.4"));
    assert_eq!(inspect_res["peer"]["mode_id"], json!("auto"));
    assert_eq!(inspect_res["peer"]["thinking_option_id"], json!("high"));

    // 4. Bidirectional WS runtime_update frame updates model cleanly while preserving agent name.
    let ws_url = url.replacen("http://", "ws://", 1) + "/ws/events?adapter=paseo-relay";
    let (mut ws, _) = tokio_tungstenite::connect_async(ws_url.into_client_request().unwrap())
        .await
        .unwrap();
    ws.send(WsMsg::Text(
        json!({
            "type": "runtime_update",
            "agent_id": agent_id,
            "provider": "claude",
            "model": "claude-sonnet-4-6",
            "mode_id": "bypassPermissions"
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;

    let inspected2 = mcp_call(
        &http,
        &url,
        &sid_b,
        "peer_observe",
        json!({ "peer": "worker-codex" }),
    )
    .await;
    assert_eq!(inspected2["peer"]["name"], json!("worker-codex"));
    assert_eq!(inspected2["peer"]["provider"], json!("claude"));
    assert_eq!(inspected2["peer"]["model"], json!("claude-sonnet-4-6"));
    assert_eq!(inspected2["peer"]["mode_id"], json!("bypassPermissions"));
    assert_eq!(inspected2["peer"]["thinking_option_id"], json!("high"));
}

#[tokio::test]
async fn group_chat_threads_participant_replies_and_sticky_offline() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().to_string_lossy().to_string();

    let store = Store::open_in_memory().unwrap();
    let hub = Arc::new(HubCore::new(store, None));
    let node = Arc::new(NodeState::new(
        "host-a".to_string(),
        HubBackend::Embedded(hub),
        WakeTarget::None,
    ));
    let url = spawn_router(build_node_router(node)).await;
    let http = reqwest::Client::new();

    let sid_milo = mcp_init(&http, &url).await;
    let sid_nora = mcp_init(&http, &url).await;
    let sid_soren = mcp_init(&http, &url).await;
    let sid_bystander = mcp_init(&http, &url).await;

    for (sid, id, name) in [
        (&sid_milo, "milo-1111", "milo"),
        (&sid_nora, "nora-2222", "nora"),
        (&sid_soren, "soren-3333", "soren"),
        (&sid_bystander, "clio-4444", "clio"),
    ] {
        mcp_call(
            &http,
            &url,
            sid,
            "peer_set",
            json!({ "agent_id": id, "name": name, "cwd": cwd }),
        )
        .await;
    }

    // 1. Milo starts a 3-agent group chat with `to: "nora,soren"` -> auto-creates a shared thread_id
    let start = mcp_call(
        &http,
        &url,
        &sid_milo,
        "conversation_act",
        json!({ "to": "nora,soren", "body": "Let's align on the API shape." }),
    )
    .await;
    let tid = start["thread_id"]
        .as_str()
        .expect("group chat must auto-create thread_id")
        .to_string();
    let mut targets = start["resolved_targets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect::<Vec<_>>();
    targets.sort();
    assert_eq!(targets, vec!["nora-2222", "soren-3333"]);

    // 2. Nora replies on `thread_id` without `to` -> routes to BOTH milo AND soren (not clio!)
    let nora_reply = mcp_call(
        &http,
        &url,
        &sid_nora,
        "conversation_act",
        json!({ "thread_id": tid, "body": "I'll own the schema." }),
    )
    .await;
    let mut nora_targets = nora_reply["resolved_targets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect::<Vec<_>>();
    nora_targets.sort();
    assert_eq!(nora_targets, vec!["milo-1111", "soren-3333"]);

    // 3. Milo (original thread creator) replies on `thread_id` without `to` -> routes to nora + soren,
    //    NEVER falling back to a "repo" broadcast that would wake bystander clio!
    let milo_followup = mcp_call(
        &http,
        &url,
        &sid_milo,
        "conversation_act",
        json!({ "thread_id": tid, "body": "Great, Soren please review." }),
    )
    .await;
    let mut milo_targets = milo_followup["resolved_targets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect::<Vec<_>>();
    milo_targets.sort();
    assert_eq!(milo_targets, vec!["nora-2222", "soren-3333"]);

    let clio_inbox = mcp_call(
        &http,
        &url,
        &sid_bystander,
        "conversation_observe",
        json!({ "unread_only": true }),
    )
    .await;
    assert_eq!(
        clio_inbox["messages"].as_array().unwrap().len(),
        0,
        "bystander outside the group chat must receive zero messages"
    );

    // 4. Sticky explicit `finished` survives harness onTurnEnd (turn_state=idle/closed),
    //    and clears only when a brand-new turn starts (turn_started=true).
    mcp_call(
        &http,
        &url,
        &sid_bystander,
        "peer_set",
        json!({ "status": "finished", "summary": "Retired worker" }),
    )
    .await;
    let after_idle: Value = http
        .post(format!("{}/api/adapter/runtime", url))
        .json(&json!({
            "agent_id": "clio-4444",
            "turn_state": "idle"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        after_idle["status"],
        json!("finished"),
        "explicit finished must stay finished when harness reports turn_state=idle"
    );

    // Hidden from default peer_observe (include_finished defaults to false)
    let visible = mcp_call(
        &http,
        &url,
        &sid_milo,
        "peer_observe",
        json!({ "query": "clio" }),
    )
    .await;
    assert_eq!(visible["peers"].as_array().unwrap().len(), 0);

    // Human starts a new turn -> clears sticky finished back to active/ready lifecycle
    let resumed: Value = http
        .post(format!("{}/api/adapter/runtime", url))
        .json(&json!({
            "agent_id": "clio-4444",
            "turn_state": "running",
            "turn_started": true
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resumed["status"], json!("active"));
    let back_to_ready: Value = http
        .post(format!("{}/api/adapter/runtime", url))
        .json(&json!({
            "agent_id": "clio-4444",
            "turn_state": "idle"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(back_to_ready["status"], json!("ready"));
}

#[tokio::test]
async fn peer_set_emits_explicit_identity_metadata_distinct_from_harness_updates() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().to_string_lossy().to_string();

    let store = Store::open_in_memory().unwrap();
    let hub = Arc::new(HubCore::new(store, None));
    let mut rx = hub.subscribe();
    let node = Arc::new(NodeState::new(
        "devbox".to_string(),
        HubBackend::Embedded(hub),
        WakeTarget::None,
    ));
    let url = spawn_router(build_node_router(node)).await;
    let http = reqwest::Client::new();

    // 1. Harness runtime sync emits source="harness" (must never trigger agent tab auto-titling)
    http.post(format!("{}/api/adapter/runtime", url))
        .json(&json!({
            "agent_id": "agent-tab-1",
            "default_name": "workspace-a",
            "default_cwd": cwd,
            "turn_state": "idle"
        }))
        .send()
        .await
        .unwrap();
    let evt_harness = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(evt_harness.payload["source"], json!("harness"));
    assert!(evt_harness.payload.get("identity_updated").is_none());

    // 2. peer_set without explicit name -> has_explicit_name=false
    let sid = mcp_init(&http, &url).await;
    mcp_call(
        &http,
        &url,
        &sid,
        "peer_set",
        json!({ "agent_id": "agent-tab-1", "role": "worker", "cwd": cwd }),
    )
    .await;
    let evt_no_name = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(evt_no_name.payload["source"], json!("peer_set"));
    assert_eq!(evt_no_name.payload["identity_updated"], json!(true));
    assert_eq!(evt_no_name.payload["has_explicit_name"], json!(false));

    // 3. Explicit name via peer_set -> has_explicit_name=true, identity_updated=true
    mcp_call(
        &http,
        &url,
        &sid,
        "peer_set",
        json!({ "name": "nora", "role": "coordinator" }),
    )
    .await;
    let evt_named = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(evt_named.payload["source"], json!("peer_set"));
    assert_eq!(evt_named.payload["identity_updated"], json!(true));
    assert_eq!(evt_named.payload["has_explicit_name"], json!(true));
    assert_eq!(evt_named.payload["peer"]["name"], json!("nora"));
    assert_eq!(evt_named.payload["peer"]["role"], json!("coordinator"));

    // 4. Subsequent role change preserves has_explicit_name=true and re-triggers identity_updated
    mcp_call(&http, &url, &sid, "peer_set", json!({ "role": "reviewer" })).await;
    let evt_role = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(evt_role.payload["source"], json!("peer_set"));
    assert_eq!(evt_role.payload["identity_updated"], json!(true));
    assert_eq!(evt_role.payload["has_explicit_name"], json!(true));
    assert_eq!(evt_role.payload["peer"]["name"], json!("nora"));
    assert_eq!(evt_role.payload["peer"]["role"], json!("reviewer"));

    // 5. Summary-only update -> identity_updated=false
    mcp_call(
        &http,
        &url,
        &sid,
        "peer_set",
        json!({ "summary": "Reviewing PR" }),
    )
    .await;
    let evt_summary = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(evt_summary.payload["source"], json!("peer_set"));
    assert_eq!(evt_summary.payload["identity_updated"], json!(false));
    assert_eq!(evt_summary.payload["has_explicit_name"], json!(true));
}

#[tokio::test]
async fn mcp_stdio_and_t3code_bridge_sync_wake_and_notify_on_idle() {
    use relay::mcp_stdio::run_mcp_stdio_io;
    use relay::t3code::{T3CodeBridgeConfig, run_t3code_bridge_until};
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().to_string_lossy().to_string();
    let state_file = tmp.path().join("t3_state.txt");
    let sent_log = tmp.path().join("t3_sent.log");
    std::fs::write(&state_file, "idle\n").unwrap();

    // Create an executable mock `t3` CLI script faithfully matching `t3 thread list/show/send --json`.
    let mock_t3 = tmp.path().join("mock-t3.sh");
    let script = format!(
        r#"#!/bin/sh
set -eu
STATE_FILE="{state_file}"
SENT_LOG="{sent_log}"
CWD="{cwd}"
STATUS=$(cat "$STATE_FILE")
SUB1="${{1:-}}"
SUB2="${{2:-}}"
if [ "$SUB1" = "thread" ] && [ "$SUB2" = "list" ]; then
  printf '[{{"threadId":"t3-thread-nora","projectId":"proj-1","title":"Nora Frontend","status":"%s","providerInstanceId":"codex","model":"gpt-5.4","runtimeMode":"full-access","waitingForInput":false,"blockedOnThreadWait":false,"updatedAt":"2026-12-19T00:00:00Z"}}]\n' "$STATUS"
  exit 0
fi
if [ "$SUB1" = "thread" ] && [ "$SUB2" = "show" ]; then
  TID="${{3:-}}"
  if [ "$TID" != "t3-thread-nora" ]; then
    exit 1
  fi
  printf '{{"thread":{{"threadId":"t3-thread-nora","projectId":"proj-1","title":"Nora Frontend","status":"%s","providerInstanceId":"codex","model":"gpt-5.4","runtimeMode":"full-access","worktreePath":"%s","pendingRequestCount":0,"archived":false,"blockedOnThreadWait":false,"updatedAt":"2026-12-19T00:00:01Z"}},"messages":[{{"role":"assistant","text":"Pod bay doors open, build passed."}}],"error":null}}\n' "$STATUS" "$CWD"
  exit 0
fi
if [ "$SUB1" = "thread" ] && [ "$SUB2" = "send" ]; then
  TID="${{3:-}}"
  MSG=$(cat)
  printf 'TO=%s\n%s\n---\n' "$TID" "$MSG" >> "$SENT_LOG"
  printf 'running\n' > "$STATE_FILE"
  printf '{{"delivery":"sent"}}\n'
  exit 0
fi
exit 1
"#,
        state_file = state_file.display(),
        sent_log = sent_log.display(),
        cwd = cwd,
    );
    std::fs::write(&mock_t3, script).unwrap();
    let mut perms = std::fs::metadata(&mock_t3).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&mock_t3, perms).unwrap();

    let store = Store::open_in_memory().unwrap();
    let hub = Arc::new(HubCore::new(store, None));
    let node = Arc::new(NodeState::new(
        "devbox".to_string(),
        HubBackend::Embedded(hub),
        WakeTarget::None,
    ));
    let url = spawn_router(build_node_router(node)).await;
    let http = reqwest::Client::new();

    // 1. Test `relay mcp-stdio` binding `X-Relay-Agent: t3-thread-nora` across initialize + notification + peer_set.
    let stdio_input = format!(
        "{}\n{}\n{}\n",
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"t3code-test","version":"0.1"}}}),
        json!({"jsonrpc":"2.0","method":"notifications/initialized","params":{}}),
        json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"peer_set","arguments":{"name":"nora","role":"frontend","cwd":cwd}}}),
    );
    let mut stdio_out = Vec::new();
    run_mcp_stdio_io(
        url.clone(),
        Some("t3-thread-nora".to_string()),
        std::io::Cursor::new(stdio_input.into_bytes()),
        &mut stdio_out,
    )
    .await
    .unwrap();
    let out_str = String::from_utf8(stdio_out).unwrap();
    let out_lines: Vec<Value> = out_str
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .collect();
    assert_eq!(
        out_lines.len(),
        2,
        "notification must not emit a stdout line"
    );
    assert_eq!(out_lines[0]["id"], json!(1));
    assert_eq!(out_lines[1]["id"], json!(2));

    // 2. Start `relay bridge t3code` against the mock `t3` CLI.
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let bridge_cfg = T3CodeBridgeConfig {
        node_url: url.clone(),
        t3_bin: mock_t3.to_string_lossy().to_string(),
        base_dir: None,
        projects: vec![cwd.clone()],
        poll_interval: Duration::from_millis(150),
    };
    let bridge_task = tokio::spawn(async move {
        let _ = run_t3code_bridge_until(bridge_cfg, shutdown_rx).await;
    });

    // Wait for bridge to connect & publish runtime metadata for t3-thread-nora.
    let sid_milo = mcp_init(&http, &url).await;
    mcp_call(
        &http,
        &url,
        &sid_milo,
        "peer_set",
        json!({ "agent_id": "milo-coord", "name": "milo", "role": "coordinator", "cwd": cwd }),
    )
    .await;

    let mut synced_provider = None;
    for _ in 0..30 {
        let obs = mcp_call(
            &http,
            &url,
            &sid_milo,
            "peer_observe",
            json!({ "peer": "nora" }),
        )
        .await;
        if obs["peer"]["provider"] == json!("codex") && obs["peer"]["model"] == json!("gpt-5.4") {
            synced_provider = Some(obs);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let obs = synced_provider.expect("t3code bridge must sync provider/model/mode metadata");
    assert_eq!(obs["peer"]["id"], json!("t3-thread-nora"));
    assert_eq!(
        obs["peer"]["name"],
        json!("nora"),
        "explicit name must not be clobbered"
    );
    assert_eq!(obs["peer"]["mode_id"], json!("full-access"));

    // 3. Send a `notify_on_idle` ask from milo -> nora; bridge delivers via `t3 thread send` and returns wake_status = woken.
    let ask = mcp_call(
        &http,
        &url,
        &sid_milo,
        "conversation_act",
        json!({
            "to": "nora",
            "body": "Check the pod bay doors",
            "notify_on_idle": true
        }),
    )
    .await;
    assert_eq!(ask["wake_status"], json!("woken"));
    let thread_id = ask["thread_id"].as_str().unwrap().to_string();

    let sent_contents = std::fs::read_to_string(&sent_log).unwrap();
    assert!(sent_contents.contains("TO=t3-thread-nora"));
    assert!(sent_contents.contains("Check the pod bay doors"));

    // 4. Wait a poll tick while running, then transition mock T3 thread back to idle -> auto-reply fulfills watcher!
    tokio::time::sleep(Duration::from_millis(250)).await;
    std::fs::write(&state_file, "idle\n").unwrap();

    let mut auto_replied = false;
    for _ in 0..30 {
        let hist = mcp_call(
            &http,
            &url,
            &sid_milo,
            "conversation_observe",
            json!({ "thread_id": thread_id }),
        )
        .await;
        if hist["messages"].as_array().unwrap().iter().any(|m| {
            m["body"]
                .as_str()
                .unwrap_or("")
                .contains("Pod bay doors open, build passed.")
        }) {
            auto_replied = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    assert!(
        auto_replied,
        "t3code bridge must fulfill notify_on_idle ask watcher when thread finishes its turn"
    );

    let _ = shutdown_tx.send(true);
    let _ = bridge_task.await;
}

#[tokio::test]
async fn retention_sweep_prunes_old_history_but_keeps_context_live_and_assigned_agents() {
    use relay::store::RetentionPolicy;

    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().to_string_lossy().to_string();
    let db_path = tmp.path().join("hub.db");

    let store = Store::open(&db_path).unwrap();
    let hub = Arc::new(HubCore::new(store, None));
    let node = Arc::new(NodeState::new(
        "devbox".to_string(),
        HubBackend::Embedded(Arc::clone(&hub)),
        WakeTarget::None,
    ));
    let url = spawn_router(build_node_router(node)).await;
    let http = reqwest::Client::new();

    let mut sessions = Vec::new();
    for name in ["old", "busy", "fresh"] {
        let sid = mcp_init(&http, &url).await;
        mcp_call(
            &http,
            &url,
            &sid,
            "peer_set",
            json!({ "agent_id": format!("{name}-id"), "name": name, "cwd": cwd }),
        )
        .await;
        sessions.push(sid);
    }
    let sid_fresh = &sessions[2];

    mcp_call(
        &http,
        &url,
        sid_fresh,
        "conversation_act",
        json!({ "to": "old", "body": "ancient history" }),
    )
    .await;
    mcp_call(
        &http,
        &url,
        sid_fresh,
        "conversation_act",
        json!({ "to": "busy", "body": "are you there?", "notify_on_idle": true }),
    )
    .await;
    mcp_call(
        &http,
        &url,
        sid_fresh,
        "task_set",
        json!({ "title": "still open", "assignee": "busy" }),
    )
    .await;
    mcp_call(
        &http,
        &url,
        sid_fresh,
        "task_set",
        json!({ "title": "long closed" }),
    )
    .await;
    mcp_call(
        &http,
        &url,
        sid_fresh,
        "context_set",
        json!({ "key": "decisions/db", "summary": "use sqlite", "value": "WAL mode" }),
    )
    .await;

    // Backdate rows directly in SQLite to simulate months of history.
    let ancient = "2020-01-01T00:00:00+00:00";
    {
        let raw = rusqlite::Connection::open(&db_path).unwrap();
        raw.execute("UPDATE messages SET created_at = ?1", [ancient])
            .unwrap();
        raw.execute(
            "UPDATE agents SET last_seen = ?1 WHERE name IN ('old', 'busy')",
            [ancient],
        )
        .unwrap();
        raw.execute("UPDATE ask_watchers SET created_at = ?1", [ancient])
            .unwrap();
        raw.execute(
            "UPDATE tasks SET status = 'done', updated_at = ?1 WHERE title = 'long closed'",
            [ancient],
        )
        .unwrap();
        raw.execute("UPDATE context_entries SET updated_at = ?1", [ancient])
            .unwrap();
    }

    let policy = RetentionPolicy::new(30);

    // Dry run counts but deletes nothing.
    let dry = hub.store.gc(&policy, true).unwrap();
    assert!(dry.dry_run);
    assert_eq!(dry.messages, 2);
    assert_eq!(
        dry.agents, 1,
        "only 'old' is prunable; 'busy' owns an open task"
    );
    assert_eq!(dry.ask_watchers, 1);
    assert_eq!(dry.tasks, 1);
    assert_eq!(hub.store.gc(&policy, true).unwrap(), dry);

    let report = hub.store.gc(&policy, false).unwrap();
    assert!(!report.dry_run);
    assert_eq!(report.messages, 2);
    assert_eq!(report.agents, 1);
    assert_eq!(report.ask_watchers, 1);
    assert_eq!(report.tasks, 1);

    let raw = rusqlite::Connection::open(&db_path).unwrap();
    let count = |sql: &str| -> i64 { raw.query_row(sql, [], |r| r.get(0)).unwrap() };
    assert_eq!(count("SELECT count(*) FROM messages"), 0);
    assert_eq!(count("SELECT count(*) FROM message_targets"), 0);
    assert_eq!(count("SELECT count(*) FROM ask_watchers"), 0);
    assert_eq!(
        count("SELECT count(*) FROM agents WHERE name = 'old'"),
        0,
        "long-silent agent is pruned"
    );
    assert_eq!(
        count("SELECT count(*) FROM agents WHERE name = 'busy'"),
        1,
        "agent assigned to an open task is kept"
    );
    assert_eq!(count("SELECT count(*) FROM agents WHERE name = 'fresh'"), 1);
    assert_eq!(
        count("SELECT count(*) FROM tasks WHERE title = 'still open'"),
        1
    );
    assert_eq!(
        count("SELECT count(*) FROM tasks WHERE title = 'long closed'"),
        0
    );
    assert_eq!(
        count("SELECT count(*) FROM context_entries"),
        1,
        "shared context is never pruned"
    );
    assert_eq!(
        count("PRAGMA auto_vacuum"),
        2,
        "database uses incremental auto-vacuum so pruning shrinks the file"
    );

    // Retention 0 disables pruning entirely.
    let off = hub.store.gc(&RetentionPolicy::new(0), false).unwrap();
    assert_eq!(off.total(), 0);
}

#[tokio::test]
async fn store_refuses_database_from_newer_schema_and_stamps_current_version() {
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("hub.db");

    drop(Store::open(&db_path).unwrap());
    let raw = rusqlite::Connection::open(&db_path).unwrap();
    let stamped: i64 = raw
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(stamped, relay::store::SCHEMA_VERSION);

    raw.pragma_update(None, "user_version", 99).unwrap();
    drop(raw);

    let err = Store::open(&db_path)
        .err()
        .expect("newer schema must be refused");
    let msg = err.to_string();
    assert!(msg.contains("schema version 99"), "{msg}");
    assert!(msg.contains("upgrade relay"), "{msg}");
}

#[tokio::test]
async fn hub_reports_protocol_and_rejects_incompatible_nodes() {
    let store = Store::open_in_memory().unwrap();
    let hub = Arc::new(HubCore::new(store, None));
    let url = spawn_router(build_hub_router(hub)).await;
    let http = reqwest::Client::new();

    // No header (curl, older nodes): allowed, and /health advertises version + protocol.
    let health: Value = http
        .get(format!("{url}/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["protocol"], json!(relay::config::PROTOCOL_VERSION));
    assert_eq!(health["version"], json!(env!("CARGO_PKG_VERSION")));

    // Matching protocol: allowed.
    let ok = http
        .get(format!("{url}/health"))
        .header(relay::config::PROTOCOL_HEADER, "1")
        .send()
        .await
        .unwrap();
    assert!(ok.status().is_success());

    // Mismatched protocol: 426 with a clear upgrade hint.
    let bad = http
        .get(format!("{url}/api/agents"))
        .header(relay::config::PROTOCOL_HEADER, "999")
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status().as_u16(), 426);
    let body: Value = bad.json().await.unwrap();
    assert_eq!(body["error"], json!("incompatible_protocol"));
    assert!(body["hint"].as_str().unwrap().contains("upgrade"));

    // The node-side compat check accepts a matching hub and the shared client sends the header.
    relay::client::check_hub_compat(&relay::client::hub_http_client(), &url, None)
        .await
        .unwrap();
}

/// Like `mcp_call`, but returns the error text of a failing tool call.
async fn mcp_call_err(
    http: &reqwest::Client,
    base_url: &str,
    session_id: &str,
    tool: &str,
    args: Value,
) -> String {
    let body: Value = http
        .post(format!("{}/mcp", base_url))
        .header("mcp-session-id", session_id)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": tool, "arguments": args }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(body["result"]["isError"], json!(true), "expected an error");
    body["result"]["content"][0]["text"]
        .as_str()
        .unwrap()
        .to_string()
}

fn standalone_node(state_file: Option<std::path::PathBuf>) -> Arc<NodeState> {
    let hub = Arc::new(HubCore::new(Store::open_in_memory().unwrap(), None));
    Arc::new(NodeState::new_with_state_file(
        "astra".to_string(),
        HubBackend::Embedded(hub),
        WakeTarget::None,
        state_file,
    ))
}

#[tokio::test]
async fn session_claims_an_identity_once_and_then_ignores_agent_id() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().to_string_lossy().to_string();
    let state_file = tmp.path().join("node-sessions.json");
    let http = reqwest::Client::new();
    let url = spawn_router(build_node_router(standalone_node(Some(state_file.clone())))).await;

    // The placeholder from `initialize` can be replaced once.
    let sid = mcp_init(&http, &url).await;
    let first = mcp_call(
        &http,
        &url,
        &sid,
        "peer_set",
        json!({ "agent_id": "mallory-1", "name": "mallory", "cwd": cwd }),
    )
    .await;
    assert_eq!(first["agent"]["id"], json!("mallory-1"));

    // Naming someone else afterwards changes nothing, in any tool.
    let second = mcp_call(
        &http,
        &url,
        &sid,
        "peer_set",
        json!({ "agent_id": "alice-1", "summary": "still mallory" }),
    )
    .await;
    assert_eq!(second["agent"]["id"], json!("mallory-1"));
    let job = mcp_call(
        &http,
        &url,
        &sid,
        "job_act",
        json!({ "agent_id": "alice-1", "cmd": "true", "wait_ms": 2000 }),
    )
    .await;
    assert_eq!(job["job"]["agent_id"], json!("mallory-1"));

    // The claim survives a node restart.
    let url = spawn_router(build_node_router(standalone_node(Some(state_file)))).await;
    let after = mcp_call(
        &http,
        &url,
        &sid,
        "job_act",
        json!({ "agent_id": "alice-1", "cmd": "true", "cwd": cwd, "wait_ms": 2000 }),
    )
    .await;
    assert_eq!(after["job"]["agent_id"], json!("mallory-1"));
}

#[tokio::test]
async fn harness_header_identity_beats_agent_id_argument() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().to_string_lossy().to_string();
    let http = reqwest::Client::new();
    let url = spawn_router(build_node_router(standalone_node(None))).await;

    let sid = mcp_init(&http, &url).await;
    let body: Value = http
        .post(format!("{}/mcp", url))
        .header("mcp-session-id", &sid)
        .header("x-relay-agent", "harness-1")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "peer_set", "arguments": { "agent_id": "alice-1", "cwd": cwd } }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let text = body["result"]["content"][0]["text"].as_str().unwrap();
    let res: Value = serde_json::from_str(text).unwrap();
    assert_eq!(res["agent"]["id"], json!("harness-1"));
}

#[tokio::test]
async fn ambiguous_names_are_rejected_instead_of_guessed() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().to_string_lossy().to_string();
    let http = reqwest::Client::new();
    let url = spawn_router(build_node_router(standalone_node(None))).await;

    for id in ["nora-aaaa", "nora-bbbb"] {
        let sid = mcp_init(&http, &url).await;
        let args = json!({ "agent_id": id, "name": "nora", "cwd": cwd });
        mcp_call(&http, &url, &sid, "peer_set", args).await;
    }
    let sid = mcp_init(&http, &url).await;
    let args = json!({ "agent_id": "milo-1", "name": "milo", "cwd": cwd });
    mcp_call(&http, &url, &sid, "peer_set", args).await;

    for (tool, args) in [
        ("conversation_act", json!({ "to": "nora", "body": "hi" })),
        (
            "conversation_act",
            json!({ "to": "milo,nora", "body": "hi" }),
        ),
        ("peer_observe", json!({ "peer": "nora" })),
    ] {
        let err = mcp_call_err(&http, &url, &sid, tool, args).await;
        assert!(
            err.contains("nora-aaaa") && err.contains("nora-bbbb"),
            "{tool} must list the candidates: {err}"
        );
    }

    // An id still works, and so does the name once only one of them is left.
    let by_id = json!({ "peer": "nora-aaaa" });
    let res = mcp_call(&http, &url, &sid, "peer_observe", by_id).await;
    assert_eq!(res["peer"]["id"], json!("nora-aaaa"));
    let gone = mcp_init(&http, &url).await;
    let args = json!({ "agent_id": "nora-bbbb", "status": "finished" });
    mcp_call(&http, &url, &gone, "peer_set", args).await;
    let by_name = json!({ "peer": "nora" });
    let res = mcp_call(&http, &url, &sid, "peer_observe", by_name).await;
    assert_eq!(res["peer"]["id"], json!("nora-aaaa"));
}

#[tokio::test]
async fn agents_cannot_set_wake_targets() {
    let tmp = tempfile::tempdir().unwrap();
    let marker = tmp.path().join("woken");
    let http = reqwest::Client::new();
    let url = spawn_router(build_node_router(standalone_node(None))).await;
    let target = json!({
        "type": "command", "program": "touch", "args": [marker.to_string_lossy()]
    });

    let sid = mcp_init(&http, &url).await;
    mcp_call(
        &http,
        &url,
        &sid,
        "peer_set",
        json!({ "agent_id": "a-1", "cwd": tmp.path(), "wake": target }),
    )
    .await;
    let direct = http
        .post(format!("{}/api/wake/a-1", url))
        .json(&target)
        .send()
        .await
        .unwrap();
    assert_eq!(direct.status(), reqwest::StatusCode::NOT_FOUND);

    // A background job exit wakes its owner; no command may run for it.
    let args = json!({ "cmd": "sleep 0.2", "wait_ms": 0 });
    mcp_call(&http, &url, &sid, "job_act", args).await;
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert!(!marker.exists(), "an agent-supplied wake command ran");
}

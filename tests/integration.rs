use relay::hub::{HubCore, build_hub_router};
use relay::model::{MessageKind, MessagePriority, WakeTarget};
use relay::node::{HubBackend, NodeState, build_node_router};
use relay::store::Store;
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::{Duration, Instant};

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
                "clientInfo": { "name": "test-client", "version": "0.1.0" }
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

    // Agent A checks in
    let sid_a = mcp_init(&http, &node_url).await;
    let res_a = mcp_call(
        &http,
        &node_url,
        &sid_a,
        "checkin",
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
        "checkin",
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

    // Give wake dispatcher a moment to enqueue the workspace.busy alert for Agent A
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Agent A's very next tool call gets `_alerts` piggybacked automatically!
    let next_a = mcp_call(&http, &node_url, &sid_a, "ctx_list", json!({})).await;
    let alerts = next_a["_alerts"]
        .as_array()
        .expect("expected piggybacked _alerts");
    assert!(
        alerts.iter().any(|a| a["kind"] == "workspace.busy"
            && a["summary"].as_str().unwrap().contains("worker-b"))
    );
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
        "checkin",
        json!({ "agent_id": "planner", "name": "planner", "role": "planner", "cwd": cwd }),
    )
    .await;
    let b_in = mcp_call(
        &http,
        &url_cortana,
        &sid_b,
        "checkin",
        json!({ "agent_id": "worker-1", "name": "worker-1", "role": "worker", "cwd": cwd }),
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

    // Planner on astra asks worker-1 a question
    let ask_res = mcp_call(
        &http,
        &url_astra,
        &sid_a,
        "msg_ask",
        json!({ "to": "worker-1", "question": "Is the build green on cortana?" }),
    )
    .await;
    let thread_id = ask_res["thread_id"].as_str().unwrap().to_string();

    // worker-1 receives the ask live over the Tailnet hub WS bridge!
    let wait_res = waiter.await.unwrap();
    let evts = wait_res["events"].as_array().unwrap();
    assert_eq!(evts.len(), 1);
    assert_eq!(evts[0]["kind"], json!("msg.ask"));
    assert_eq!(evts[0]["payload"]["thread_id"], json!(thread_id));

    // worker-1 replies on the thread
    let reply_res = mcp_call(
        &http,
        &url_cortana,
        &sid_b,
        "msg_reply",
        json!({ "thread_id": thread_id, "body": "Yes, all checks pass." }),
    )
    .await;
    assert_eq!(reply_res["kind"], json!("reply"));

    // Shared context + optimistic version check
    let ctx1 = mcp_call(
        &http,
        &url_astra,
        &sid_a,
        "ctx_set",
        json!({ "key": "decisions/db", "summary": "SQLite WAL", "value": "Use bundled rusqlite." }),
    )
    .await;
    assert_eq!(ctx1["version"], json!(1));

    let ctx_get = mcp_call(
        &http,
        &url_cortana,
        &sid_b,
        "ctx_get",
        json!({ "key": "decisions/db" }),
    )
    .await;
    assert_eq!(ctx_get["entry"]["value"], json!("Use bundled rusqlite."));

    // Durable task created on astra, updated on cortana
    let t = mcp_call(
        &http,
        &url_astra,
        &sid_a,
        "task_create",
        json!({ "title": "Deploy hub to cortana", "role": "worker" }),
    )
    .await;
    let tid = t["id"].as_str().unwrap();
    let t_done = mcp_call(
        &http,
        &url_cortana,
        &sid_b,
        "task_update",
        json!({ "task_id": tid, "status": "done", "assignee": "worker-1", "note": "Shipped" }),
    )
    .await;
    assert_eq!(t_done["status"], json!("done"));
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
        "checkin",
        json!({ "agent_id": "runner-agent", "cwd": cwd }),
    )
    .await;
    let repo_id = ci["agent"]["repo_id"].as_str().unwrap().to_string();

    // 1. Fast command completes inline within grace window AND emits ZERO job.exited alerts!
    let fast = mcp_call(
        &http,
        &node_url,
        &sid,
        "exec",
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
        "fast inline exec must not emit a duplicate job.exited alert"
    );

    // 1b. Backgrounded command (wait_ms=0) DOES emit job.exited when it finishes!
    let bg_fast = mcp_call(
        &http,
        &node_url,
        &sid,
        "exec",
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
            .any(|a| a["kind"] == "job.exited"),
        "backgrounded exec must emit job.exited when finished"
    );

    // 2. wait_ms=0 returns immediately as running, and job_kill cleans it up
    let bg = mcp_call(
        &http,
        &node_url,
        &sid,
        "exec",
        json!({ "cmd": "sleep 10", "wait_ms": 0 }),
    )
    .await;
    assert_eq!(bg["job"]["status"], json!("running"));
    let bg_id = bg["job"]["job_id"].as_str().unwrap().to_string();
    let _ = mcp_call(
        &http,
        &node_url,
        &sid,
        "job_kill",
        json!({ "job_id": bg_id }),
    )
    .await;

    // 3. Urgent message interrupts a 4s exec grace window immediately!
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
        "exec",
        json!({ "cmd": "sleep 5", "wait_ms": 4000 }),
    )
    .await;
    let elapsed = started.elapsed();

    assert!(
        elapsed < Duration::from_secs(2),
        "exec should have been interrupted early, took {:?}",
        elapsed
    );
    assert_eq!(interrupted["job"]["status"], json!("running"));
    assert_eq!(
        interrupted["interrupted_by_event"]["kind"],
        json!("msg.received")
    );

    let job_id = interrupted["job"]["job_id"].as_str().unwrap();
    let _ = mcp_call(
        &http,
        &node_url,
        &sid,
        "job_kill",
        json!({ "job_id": job_id }),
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
        "checkin",
        json!({ "agent_id": "agent-a", "cwd": cwd }),
    )
    .await;
    mcp_call(
        &http,
        &node_url,
        &sid_b,
        "checkin",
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
        "status_set",
        json!({ "status": "idle", "summary": "Standing by" }),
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
        "peer.status must not enqueue into agent alerts"
    );

    // 2. Agent A starts a background job -> wait-states reports waiting with running_jobs
    let bg = mcp_call(
        &http,
        &node_url,
        &sid_a,
        "exec",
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
        "job_kill",
        json!({ "job_id": jid }),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    // 3. Agent A asks Agent B -> wait-states reports pending_asks; clears on turn-start
    let ask = mcp_call(
        &http,
        &node_url,
        &sid_a,
        "msg_ask",
        json!({ "to": "agent-b", "question": "Ready to merge?" }),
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

    // New turn starts -> stale ask clears from wait-states
    http.post(format!("{}/api/agents/agent-a/turn-start", node_url))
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
        "turn-start must clear pending_asks from wait-states"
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

    // First node instance: initialize with X-Relay-Agent header & checkin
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
                "params": { "protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": { "name": "test", "version": "0.1" } }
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
        mcp_call(&http, &url, &sid, "checkin", json!({ "cwd": cwd })).await;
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

    // Call exec with ONLY the old Mcp-Session-Id (no X-Relay-Agent, no cwd, no re-checkin!)
    let exec_res = mcp_call(
        &http,
        &url2,
        &sid,
        "exec",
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
        "checkin",
        json!({ "agent_id": "fd-test-agent", "cwd": cwd }),
    )
    .await;

    // Warm up one call so HTTP keep-alive sockets are established before baseline.
    let warm = mcp_call(
        &http,
        &url,
        &sid,
        "exec",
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
            "exec",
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
        "PIPE FD leak detected across 300 exec jobs: fds_before={}, fds_after={} (delta={})",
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
                "name": "exec",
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
async fn cross_repo_peers_list_alias_addressing_and_idle_persistence() {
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
        "checkin",
        json!({
            "agent_id": "11111111-1111-1111-1111-111111111111",
            "name": "posthaste-coord",
            "role": "coordinator",
            "cwd": cwd_a,
            "summary": "Coordinating posthaste"
        }),
    )
    .await;

    // Agent B in repo_b (ops_atlas) auto-registered with workspace aliases, then idle
    let checkin_b: Value = http
        .post(format!("{}/api/checkin", url))
        .json(&json!({
            "agent_id": "22222222-2222-2222-2222-222222222222",
            "name": "harnesses",
            "aliases": ["harnesses", "workspace:harnesses", "Ops Atlas Harnesses"],
            "preserve_existing_name": true,
            "merge_aliases": true,
            "role": "worker",
            "cwd": cwd_b,
            "status": "idle",
            "summary": "Maintaining harnesses"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(checkin_b["agent"]["status"], json!("idle"));

    // 1. Cross-repo peers_list discovers idle Agent B from Agent A's session!
    let peers = mcp_call(
        &http,
        &url,
        &sid_a,
        "peers_list",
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

    // Filter out idle peers
    let active_only = mcp_call(
        &http,
        &url,
        &sid_a,
        "peers_list",
        json!({ "query": "harnesses", "include_idle": false }),
    )
    .await;
    assert_eq!(active_only["peers"].as_array().unwrap().len(), 0);

    // 2. Cross-repo DM via workspace:<name> alias resolves Agent B across repos!
    let sent = mcp_call(
        &http,
        &url,
        &sid_a,
        "msg_send",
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

    // 3. Agent B (in repo_b) reads its inbox and sees the cross-repo message from repo_a!
    mcp_call(
        &http,
        &url,
        &sid_b,
        "checkin",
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
        "msg_list",
        json!({ "unread_only": true }),
    )
    .await;
    let msgs = inbox_b["messages"].as_array().unwrap();
    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0]["body"], json!("Please bump relay flake input"));
}

#[tokio::test]
async fn wake_status_receipts_reconnect_replay_and_notify_on_idle_watchers() {
    use futures_util::StreamExt;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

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
        "checkin",
        json!({ "agent_id": "asker-1", "name": "asker", "cwd": cwd }),
    )
    .await;
    mcp_call(
        &http,
        &url,
        &sid_b,
        "checkin",
        json!({ "agent_id": "worker-1", "name": "worker", "cwd": cwd }),
    )
    .await;

    // 1. Offline target returns wake_status = queued_offline
    mcp_call(
        &http,
        &url,
        &sid_b,
        "status_set",
        json!({ "status": "offline" }),
    )
    .await;
    let offline_send = mcp_call(
        &http,
        &url,
        &sid_a,
        "msg_send",
        json!({ "to": "worker", "body": "Offline ping" }),
    )
    .await;
    assert_eq!(offline_send["wake_status"], json!("queued_offline"));

    // Bring worker back to idle
    mcp_call(
        &http,
        &url,
        &sid_b,
        "status_set",
        json!({ "status": "idle" }),
    )
    .await;

    // 2. Connect a simulated wake adapter on /ws/events?adapter=paseo-relay that posts wake receipts!
    let ws_url = url.replacen("http://", "ws://", 1) + "/ws/events?adapter=paseo-relay";
    let (ws_stream, _) = tokio_tungstenite::connect_async(ws_url.into_client_request().unwrap())
        .await
        .unwrap();
    let (_, mut ws_read) = ws_stream.split();
    let http_receipt = http.clone();
    let url_receipt = url.clone();
    let adapter_task = tokio::spawn(async move {
        while let Some(Ok(tokio_tungstenite::tungstenite::Message::Text(txt))) =
            ws_read.next().await
        {
            if let Ok(evt) = serde_json::from_str::<Value>(&txt)
                && evt["kind"]
                    .as_str()
                    .map(|k| k.starts_with("msg."))
                    .unwrap_or(false)
            {
                let evt_id = evt["id"].as_str().unwrap().to_string();
                let target = evt["target_agents"][0].as_str().unwrap().to_string();
                let _ = http_receipt
                    .post(format!("{}/api/wake-receipt", url_receipt))
                    .json(&json!({
                        "event_id": evt_id,
                        "agent_id": target,
                        "status": "woken",
                        "detail": "delivered via test adapter"
                    }))
                    .send()
                    .await;
            }
        }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;

    // 3. msg_ask with notify_on_idle=true returns wake_status = woken and creates an ask_watcher!
    let ask = mcp_call(
        &http,
        &url,
        &sid_a,
        "msg_ask",
        json!({
            "to": "worker",
            "question": "What is the status?",
            "notify_on_idle": true
        }),
    )
    .await;
    assert_eq!(ask["wake_status"], json!("woken"));
    let ask_msg_id = ask["id"].as_str().unwrap().to_string();
    let ask_tid = ask["thread_id"].as_str().unwrap().to_string();

    // Unread wakeups lists the ask message before ack-wake, then excludes it after ack-wake.
    let wakeups_before: Value = http
        .get(format!("{}/api/unread-wakeups?since_secs=600", url))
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
    http.post(format!("{}/api/messages/{}/ack-wake", url, ask_msg_id))
        .json(&json!({ "agent_id": "worker-1" }))
        .send()
        .await
        .unwrap();
    let wakeups_after: Value = http
        .get(format!("{}/api/unread-wakeups?since_secs=600", url))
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
        .get(format!("{}/api/ask-watchers/worker-1", url))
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
        .post(format!("{}/api/ask-watchers/{}/consume", url, ask_tid))
        .json(&json!({ "target_agent": "worker-1" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(c1["consumed"], json!(true));
    let c2: Value = http
        .post(format!("{}/api/ask-watchers/{}/consume", url, ask_tid))
        .json(&json!({ "target_agent": "worker-1" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(c2["consumed"], json!(false));

    // 4. Explicit msg_reply automatically cancels a notify_on_idle watcher!
    let ask2 = mcp_call(
        &http,
        &url,
        &sid_a,
        "msg_ask",
        json!({
            "to": "worker",
            "question": "Second check",
            "notify_on_idle": true
        }),
    )
    .await;
    let ask2_tid = ask2["thread_id"].as_str().unwrap().to_string();
    mcp_call(
        &http,
        &url,
        &sid_b,
        "msg_reply",
        json!({ "thread_id": ask2_tid, "body": "All green!" }),
    )
    .await;
    let watchers_after_reply: Value = http
        .get(format!("{}/api/ask-watchers/worker-1", url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(watchers_after_reply.as_array().unwrap().len(), 0);

    // 5. only_if_working transitions Working -> Idle without clobbering explicit Waiting,
    // and an Idle peer does NOT trigger workspace_busy for a new peer checking in.
    mcp_call(
        &http,
        &url,
        &sid_b,
        "status_set",
        json!({ "status": "waiting", "summary": "Waiting on external CI" }),
    )
    .await;
    let preserved: Value = http
        .post(format!("{}/api/status", url))
        .json(&json!({
            "agent_id": "worker-1",
            "status": "idle",
            "only_if_working": true
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(preserved["status"], json!("waiting"));

    mcp_call(
        &http,
        &url,
        &sid_b,
        "status_set",
        json!({ "status": "working" }),
    )
    .await;
    let transitioned: Value = http
        .post(format!("{}/api/status", url))
        .json(&json!({
            "agent_id": "worker-1",
            "status": "idle",
            "only_if_working": true
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(transitioned["status"], json!("idle"));

    adapter_task.abort();
}

#[tokio::test]
async fn peer_inspect_turn_state_sticky_cwd_disjoint_busy_and_ask_wait_ms() {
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
        "checkin",
        json!({ "agent_id": "aaaa1111-0000-0000-0000-000000000001", "name": "alpha", "cwd": umbrella_cwd }),
    )
    .await;
    let b_umb = mcp_call(
        &http,
        &url,
        &sid_b,
        "checkin",
        json!({ "agent_id": "bbbb2222-0000-0000-0000-000000000002", "name": "beta", "cwd": umbrella_cwd }),
    )
    .await;
    assert_eq!(
        b_umb["awareness"]["workspace_busy"],
        json!(false),
        "umbrella container dir must not trigger WORKSPACE_BUSY"
    );

    // 2. Sticky cwd: Agent A checks into repo_cwd; background sync with preserve_existing_workspace=true
    // passing umbrella_cwd must NOT snap Agent A's cwd/repo_id back to umbrella_cwd!
    mcp_call(
        &http,
        &url,
        &sid_a,
        "checkin",
        json!({
            "agent_id": "aaaa1111-0000-0000-0000-000000000001",
            "cwd": repo_cwd,
            "claimed_paths": ["packages/brand/**"]
        }),
    )
    .await;
    let synced: Value = http
        .post(format!("{}/api/checkin", url))
        .json(&json!({
            "agent_id": "aaaa1111-0000-0000-0000-000000000001",
            "name": "umbrella-alias",
            "aliases": ["brand-ws", "workspace:brand-ws"],
            "preserve_existing_name": true,
            "preserve_existing_workspace": true,
            "merge_aliases": true,
            "cwd": umbrella_cwd,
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
    assert_eq!(synced["agent"]["cwd"], json!(repo_cwd_canon));
    assert_eq!(synced["agent"]["turn_state"], json!("running"));
    assert_eq!(synced["agent"]["pending_permission"], json!(true));
    assert_eq!(
        synced["agent"]["last_activity"],
        json!("Building brand CSS tokens")
    );

    // 3. Disjoint claimed_paths in the same non-umbrella directory suppresses WORKSPACE_BUSY!
    let b_disjoint = mcp_call(
        &http,
        &url,
        &sid_b,
        "checkin",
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

    // 4. peer_inspect resolves by short ID prefix and returns turn_state, last_activity, and jobs.
    let inspected = mcp_call(
        &http,
        &url,
        &sid_b,
        "peer_inspect",
        json!({ "to": "aaaa1111" }),
    )
    .await;
    assert_eq!(inspected["peer"]["name"], json!("alpha"));
    assert_eq!(inspected["peer"]["turn_state"], json!("running"));
    assert_eq!(inspected["peer"]["pending_permission"], json!(true));
    assert_eq!(
        inspected["peer"]["last_activity"],
        json!("Building brand CSS tokens")
    );

    // 5. msg_ask with wait_ms returns a fast reply inline in 1 call!
    let http_b = http.clone();
    let url_b = url.clone();
    let sid_b_clone = sid_b.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(120)).await;
        let inbox = mcp_call(
            &http_b,
            &url_b,
            &sid_b_clone,
            "msg_list",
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
            "msg_reply",
            json!({ "thread_id": tid, "body": "Fast inline answer!" }),
        )
        .await;
    });

    let asked = mcp_call(
        &http,
        &url,
        &sid_a,
        "msg_ask",
        json!({
            "to": "beta",
            "question": "Quick diagnostic?",
            "wait_ms": 4000
        }),
    )
    .await;
    assert_eq!(asked["reply"]["body"], json!("Fast inline answer!"));
}

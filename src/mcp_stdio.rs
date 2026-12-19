use anyhow::{Context, Result};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};

/// Resolve the default agent ID for stdio MCP sessions.
///
/// Priority:
/// 1. Explicit `--agent-id`
/// 2. `RELAY_AGENT_ID`
/// 3. `T3CODE_THREAD_ID` (injected automatically by T3 Code into every thread's stdio MCP servers)
pub fn resolve_stdio_agent_id(explicit: Option<String>) -> Option<String> {
    if let Some(id) = explicit
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
    {
        return Some(id);
    }
    for key in ["RELAY_AGENT_ID", "T3CODE_THREAD_ID"] {
        if let Ok(val) = std::env::var(key) {
            let trimmed = val.trim().to_string();
            if !trimmed.is_empty() {
                return Some(trimmed);
            }
        }
    }
    None
}

/// Bridge newline-delimited JSON-RPC MCP frames over stdin/stdout to a local `relay node`'s
/// Streamable HTTP `/mcp` endpoint, attaching `X-Relay-Agent` and persisting `Mcp-Session-Id`.
pub async fn run_mcp_stdio(node_url: String, agent_id: Option<String>) -> Result<()> {
    let resolved_agent = resolve_stdio_agent_id(agent_id);
    let stdin = BufReader::new(tokio::io::stdin());
    let stdout = tokio::io::stdout();
    run_mcp_stdio_io(node_url, resolved_agent, stdin, stdout).await
}

pub async fn run_mcp_stdio_io<R, W>(
    node_url: String,
    agent_id: Option<String>,
    mut reader: R,
    mut writer: W,
) -> Result<()>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let endpoint = format!("{}/mcp", node_url.trim_end_matches('/'));
    let http = reqwest::Client::new();
    let mut session_id: Option<String> = None;
    let mut line = String::new();

    loop {
        line.clear();
        let n = reader.read_line(&mut line).await?;
        if n == 0 {
            break;
        }
        let payload = line.trim();
        if payload.is_empty() {
            continue;
        }

        let mut req = http
            .post(&endpoint)
            .header("Content-Type", "application/json")
            .header("Accept", "application/json");
        if let Some(ref sid) = session_id {
            req = req.header("Mcp-Session-Id", sid);
        }
        if let Some(ref aid) = agent_id {
            req = req.header("X-Relay-Agent", aid);
        }

        let resp = req
            .body(payload.to_string())
            .send()
            .await
            .with_context(|| format!("failed to reach relay node MCP endpoint at {}", endpoint))?;

        if let Some(sid) = resp
            .headers()
            .get("mcp-session-id")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            session_id = Some(sid.to_string());
        }

        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if status.as_u16() == 202 || body.trim().is_empty() {
            continue;
        }

        // Keep newline-delimited framing intact even if a response body contains embedded newlines.
        let compact = match serde_json::from_str::<serde_json::Value>(&body) {
            Ok(v) => serde_json::to_string(&v).unwrap_or(body),
            Err(_) => body.replace('\n', " "),
        };
        writer.write_all(compact.as_bytes()).await?;
        writer.write_all(b"\n").await?;
        writer.flush().await?;
    }

    Ok(())
}

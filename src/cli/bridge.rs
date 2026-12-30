//! `relay mcp`: one agent's MCP connection over stdio. It passes every message
//! to the node as it is and only adds what a harness would have to send in
//! headers: the token, and a secret that tells this agent from the others.

use std::{
    collections::HashMap,
    sync::{Arc, OnceLock},
};

use anyhow::{Context, Result};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    sync::mpsc,
    task::AbortHandle,
};

use super::Client;

/// JSON-RPC's code for an error of the server's own.
const SERVER_ERROR: i64 = -32000;

struct Bridge {
    client: Client,
    http: reqwest::Client,
    /// The `Relay-Connection` value, the same for as long as the harness runs us.
    connection: String,
    /// The revision `initialize` settled on. Later revisions name it in every message.
    revision: OnceLock<String>,
    out: mpsc::UnboundedSender<Value>,
}

/// Serves until the harness closes stdin.
pub async fn serve(client: Client) -> Result<()> {
    let (out, mut messages) = mpsc::unbounded_channel::<Value>();
    let bridge = Arc::new(Bridge {
        client,
        http: reqwest::Client::new(),
        connection: uuid::Uuid::new_v4().to_string(),
        revision: OnceLock::new(),
        out,
    });
    let writer = tokio::spawn(async move {
        let mut stdout = tokio::io::stdout();
        while let Some(message) = messages.recv().await {
            stdout.write_all(format!("{message}\n").as_bytes()).await?;
            stdout.flush().await?;
        }
        std::io::Result::Ok(())
    });

    let mut requests: HashMap<String, AbortHandle> = HashMap::new();
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Some(line) = lines.next_line().await? {
        if line.trim().is_empty() {
            continue;
        }
        let Ok(message) = serde_json::from_str::<Value>(&line) else {
            let error = json!({"code": -32700, "message": "the message is not JSON"});
            let _ = bridge
                .out
                .send(json!({"jsonrpc": "2.0", "id": null, "error": error}));
            continue;
        };
        if writer.is_finished() {
            break;
        }
        requests.retain(|_, request| !request.is_finished());
        if message["method"] == "notifications/cancelled" {
            // Over HTTP a request is cancelled by hanging up.
            let id = message["params"]["requestId"].to_string();
            if let Some(request) = requests.remove(&id) {
                request.abort();
            }
            continue;
        }
        let id = message.get("id").map(Value::to_string);
        let task = tokio::spawn(bridge.clone().pass(message));
        if let Some(id) = id {
            requests.insert(id, task.abort_handle());
        }
    }
    Ok(())
}

impl Bridge {
    /// Passes one message on, and everything the node answers back.
    async fn pass(self: Arc<Self>, message: Value) {
        let id = message.get("id").filter(|id| !id.is_null());
        let failure = match self.exchange(&message).await {
            Ok(true) => return,
            Ok(false) => "the node closed the connection before it answered".to_owned(),
            Err(error) => format!("{error:#}"),
        };
        // A notification gets no answer, not even about a failure.
        if let Some(id) = id {
            let error = json!({"code": SERVER_ERROR, "message": failure});
            let _ = self
                .out
                .send(json!({"jsonrpc": "2.0", "id": id, "error": error}));
        }
    }

    /// Whether the message got its answer, or needs none.
    async fn exchange(&self, message: &Value) -> Result<bool> {
        let id = message.get("id").filter(|id| !id.is_null());
        let mut response = self.request(message)?.send().await.map_err(|error| {
            anyhow::anyhow!(
                "cannot reach the relay node at {}: {}. Start it with `relay node`",
                self.client.target.url,
                error.without_url()
            )
        })?;
        self.client.check_release(response.headers());
        let Some(id) = id else {
            return Ok(true);
        };
        let status = response.status();
        let streams = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .is_some_and(|kind| kind.as_bytes().starts_with(b"text/event-stream"));
        if !streams {
            let mut answer: Value = response
                .json()
                .await
                .with_context(|| format!("the node answered {status} without JSON"))?;
            if answer.get("result").is_none() && answer.get("error").is_none() {
                anyhow::bail!("the node answered {status}: {answer}");
            }
            if message["method"] == "initialize"
                && let Some(revision) = answer["result"]["protocolVersion"].as_str()
            {
                let _ = self.revision.set(revision.to_owned());
            }
            // An error about the HTTP request names no id.
            answer["id"] = id.clone();
            let _ = self.out.send(answer);
            return Ok(true);
        }

        let mut events = Events::default();
        let mut answered = false;
        while let Some(chunk) = response.chunk().await.context("lost the node")? {
            for message in events.read(&chunk) {
                answered |= message.get("id") == Some(id) && message.get("method").is_none();
                let _ = self.out.send(message);
            }
        }
        Ok(answered)
    }

    fn request(&self, message: &Value) -> Result<reqwest::RequestBuilder> {
        let mut request = self
            .http
            .post(format!("{}/mcp", self.client.target.url))
            .header("accept", "application/json, text/event-stream")
            .header(relay::mcp::CONNECTION, &self.connection)
            // Read each time: the node may write its first token after we start.
            .bearer_auth(self.client.token()?.trim())
            .json(message);
        let params = &message["params"];
        let named = params["_meta"]["io.modelcontextprotocol/protocolVersion"].as_str();
        if let Some(revision) = named.or(self.revision.get().map(String::as_str)) {
            request = request.header("mcp-protocol-version", revision);
        }
        if let Some(method) = message["method"].as_str() {
            request = request.header("mcp-method", method);
            // Tool calls, event requests, and resource reads need it; elsewhere
            // the node ignores it.
            let name = params["name"].as_str().or(params["uri"].as_str());
            if let Some(name) = name {
                request = request.header("mcp-name", name);
            }
        }
        Ok(request)
    }
}

/// Reads JSON-RPC messages from the body of an event stream.
#[derive(Default)]
struct Events {
    /// Bytes of a line that has not ended.
    line: Vec<u8>,
    data: String,
}

impl Events {
    fn read(&mut self, chunk: &[u8]) -> Vec<Value> {
        let mut messages = Vec::new();
        for &byte in chunk {
            if byte != b'\n' {
                self.line.push(byte);
                continue;
            }
            let line = String::from_utf8_lossy(&self.line).into_owned();
            self.line.clear();
            let line = line.strip_suffix('\r').unwrap_or(&line);
            if let Some(data) = line.strip_prefix("data:") {
                self.data.push_str(data.strip_prefix(' ').unwrap_or(data));
                self.data.push('\n');
            } else if line.is_empty() {
                // A frame without a message, such as a priming one, is skipped.
                messages.extend(serde_json::from_str::<Value>(&self.data));
                self.data.clear();
            }
        }
        messages
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_survive_any_split_of_the_stream() {
        let stream =
            "id: 0\ndata:\n\n: ping\n\ndata: {\"a\":\"ü\"}\r\n\r\ndata: {\"b\":\ndata: 2}\n\n";
        for size in 1..stream.len() {
            let mut events = Events::default();
            let read: Vec<_> = stream
                .as_bytes()
                .chunks(size)
                .flat_map(|chunk| events.read(chunk))
                .collect();
            assert_eq!(read, [json!({"a": "ü"}), json!({"b": 2})], "{size}");
        }
    }
}

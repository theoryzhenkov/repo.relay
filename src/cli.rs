//! Client commands: the node's tools and operator endpoints, over HTTP.

mod process;
mod publish;
pub mod run;

use std::{path::PathBuf, time::Duration};

use anyhow::{Context, Result};
use clap::{Args, Subcommand};
use relay::node::token_path;
use serde_json::{Map, Value, json};

/// The node understood the call and said no; trying again will not help.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct Refused(String);

const PROTOCOL: &str = "2026-07-28";

#[derive(Args)]
pub struct Target {
    /// Node to talk to.
    #[arg(
        long,
        env = "RELAY_URL",
        default_value = "http://127.0.0.1:7421",
        global = true
    )]
    url: String,
    /// Credential of the session to act as, printed by `join`.
    #[arg(long, env = "RELAY_SESSION", hide_env_values = true, global = true)]
    session: Option<String>,
    /// Token for `join` and operator commands [default: the node's mesh token in its state directory]
    #[arg(long, env = "RELAY_TOKEN", hide_env_values = true, global = true)]
    token: Option<String>,
}

#[derive(Subcommand)]
pub enum Command {
    /// Start a session, or update the one in RELAY_SESSION.
    Join {
        #[arg(long)]
        summary: Option<String>,
        #[arg(long)]
        status: Option<String>,
        /// Name and value that say what the session is, as <name>=<value>; repeatable.
        #[arg(long, value_parser = pair)]
        meta: Vec<(String, String)>,
    },
    /// End the session.
    Leave,
    /// List sessions, or show one with its holds.
    Sessions { id: Option<String> },
    /// Take, release, break, or list holds.
    #[command(subcommand)]
    Hold(Hold),
    /// Read or write state keys.
    #[command(subcommand)]
    State(State),
    /// Send a message to handles or to a thread.
    Send {
        #[arg(long, required_unless_present = "thread")]
        to: Vec<String>,
        #[arg(long, conflicts_with = "to")]
        thread: Option<String>,
        /// message, ask, or reply
        #[arg(long)]
        kind: String,
        #[arg(long)]
        summary: String,
        #[command(flatten)]
        note: Note,
        body: String,
    },
    /// Read an inbox or a thread.
    Messages {
        #[arg(long, required_unless_present = "thread")]
        handle: Option<String>,
        #[arg(long, conflicts_with = "handle")]
        thread: Option<String>,
        #[arg(long)]
        since: Option<i64>,
    },
    /// Create, cancel, or list watches.
    #[command(subcommand)]
    Watch(Watch),
    /// Block until a delivery arrives or the timeout passes.
    Wait {
        #[arg(long, value_parser = humantime::parse_duration)]
        timeout: Duration,
    },
    /// List jobs started with `relay run`, or show one with its output.
    Jobs { job: Option<String> },
    /// Manage tokens.
    #[command(subcommand)]
    Token(Token),
    /// Print the change log after a position.
    Log {
        #[arg(long)]
        since: i64,
    },
    /// Prune what the retention window has expired.
    Gc,
}

#[derive(Subcommand)]
pub enum Hold {
    Take {
        pattern: String,
        #[arg(long)]
        context: String,
        #[command(flatten)]
        note: Note,
    },
    Release {
        pattern: String,
    },
    Break {
        holder: String,
        pattern: String,
    },
    List {
        #[arg(long)]
        pattern: Option<String>,
        #[arg(long)]
        holder: Option<String>,
    },
}

#[derive(Subcommand)]
pub enum State {
    Get {
        key: String,
    },
    List {
        prefix: String,
    },
    /// Write a key. A value that parses as JSON is stored as JSON, any other as text.
    Set {
        key: String,
        value: String,
        #[command(flatten)]
        write: Write,
    },
    Delete {
        key: String,
        #[command(flatten)]
        write: Write,
    },
}

#[derive(Args)]
pub struct Write {
    #[arg(long)]
    summary: String,
    /// Write only at this revision; empty means the key must not exist.
    #[arg(long)]
    expected_rev: Option<String>,
    #[command(flatten)]
    note: Note,
}

#[derive(Args)]
pub struct Note {
    /// Id of a message or change this responds to; repeatable.
    #[arg(long = "ref")]
    refs: Vec<String>,
    /// Name and value to attach, as <name>=<value>; repeatable.
    #[arg(long, value_parser = pair)]
    meta: Vec<(String, String)>,
}

fn pair(text: &str) -> Result<(String, String), &'static str> {
    let (name, value) = text.split_once('=').ok_or("expected <name>=<value>")?;
    Ok((name.to_owned(), value.to_owned()))
}

fn meta(pairs: Vec<(String, String)>) -> std::collections::BTreeMap<String, String> {
    pairs.into_iter().collect()
}

#[derive(Subcommand)]
pub enum Watch {
    Add {
        /// session, hold, state, or inbox
        collection: String,
        pattern: String,
        /// stream, state, or condition
        #[arg(long)]
        mode: String,
        /// Field the entry must have, as <name>=<value>; repeatable.
        #[arg(long = "where", value_parser = field)]
        where_: Vec<(String, Value)>,
        #[arg(long)]
        once: bool,
        #[arg(long)]
        since: Option<i64>,
    },
    Cancel {
        id: String,
    },
    List,
}

#[derive(Subcommand)]
pub enum Token {
    /// Mint a token that can read and write keys matching these patterns over <collection>/<key>.
    Mint {
        /// Mint a node credential instead; --url names the hub.
        #[arg(long)]
        node: bool,
        #[arg(long)]
        read: Vec<String>,
        #[arg(long)]
        write: Vec<String>,
    },
    /// List the tokens and node credentials minted with this token, or all with the mesh token.
    List,
    /// End a token or node credential, everything minted with it, and their sessions.
    Revoke {
        /// Its id, as shown by `token list`.
        id: String,
    },
}

fn value(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or_else(|_| json!(text))
}

fn field(text: &str) -> Result<(String, Value), String> {
    let (name, text) = text.split_once('=').ok_or("expected <name>=<value>")?;
    Ok((name.to_owned(), value(text)))
}

impl Command {
    pub async fn run(self, target: Target, state_dir: PathBuf) -> Result<()> {
        let client = Client {
            target,
            state_dir,
            keep_deliveries: false,
        };
        let result = match self {
            Self::Token(Token::Mint { node, read, write }) => {
                let scope = json!({"read": read, "write": write});
                let kind = if node { "node" } else { "token" };
                client
                    .operator(|http, url| http.post(format!("{url}/api/{kind}")).json(&scope))
                    .await?
            }
            Self::Token(Token::List) => {
                client
                    .operator(|http, url| http.get(format!("{url}/api/token")))
                    .await?
            }
            Self::Token(Token::Revoke { id }) => {
                client
                    .operator(|http, url| http.delete(format!("{url}/api/token/{id}")))
                    .await?
            }
            Self::Log { since } => {
                client
                    .operator(|http, url| http.get(format!("{url}/api/log?since={since}")))
                    .await?
            }
            Self::Gc => {
                client
                    .operator(|http, url| http.post(format!("{url}/api/gc")))
                    .await?
            }
            Self::Jobs { job } => {
                let read = client.tool("state_observe", json!({"prefix": "jobs/"}));
                run::jobs(read.await?, job.as_deref())?
            }
            session => {
                let (tool, args) = session.tool();
                client.tool(tool, args).await?
            }
        };
        println!("{result:#}");
        Ok(())
    }

    fn tool(self) -> (&'static str, Value) {
        match self {
            Self::Join {
                summary,
                status,
                meta: pairs,
            } => {
                let mut args = json!({"summary": summary, "status": status});
                if !pairs.is_empty() {
                    args["meta"] = json!(meta(pairs));
                }
                ("join", args)
            }
            Self::Leave => ("leave", json!({})),
            Self::Sessions { id } => ("session_observe", json!({"session": id})),
            Self::Hold(Hold::Take {
                pattern,
                context,
                note,
            }) => (
                "hold_set",
                json!({"take": [{
                    "pattern": pattern, "context": context,
                    "refs": note.refs, "meta": meta(note.meta),
                }]}),
            ),
            Self::Hold(Hold::Release { pattern }) => ("hold_set", json!({"release": [pattern]})),
            Self::Hold(Hold::Break { holder, pattern }) => (
                "hold_set",
                json!({"break": [{"session": holder, "pattern": pattern}]}),
            ),
            Self::Hold(Hold::List { pattern, holder }) => (
                "hold_observe",
                json!({"pattern": pattern, "session": holder}),
            ),
            Self::State(State::Get { key }) => ("state_observe", json!({"key": key})),
            Self::State(State::List { prefix }) => ("state_observe", json!({"prefix": prefix})),
            Self::State(State::Set {
                key,
                value: text,
                write,
            }) => (
                "state_set",
                json!({
                    "key": key, "value": value(&text), "summary": write.summary,
                    "expected_rev": write.expected_rev,
                    "refs": write.note.refs, "meta": meta(write.note.meta),
                }),
            ),
            Self::State(State::Delete { key, write }) => (
                "state_set",
                json!({
                    "key": key, "delete": true, "summary": write.summary,
                    "expected_rev": write.expected_rev,
                    "refs": write.note.refs, "meta": meta(write.note.meta),
                }),
            ),
            Self::Send {
                to,
                thread,
                kind,
                summary,
                note,
                body,
            } => (
                "message_send",
                json!({
                    "to": to, "thread": thread, "kind": kind,
                    "summary": summary, "body": body,
                    "refs": note.refs, "meta": meta(note.meta),
                }),
            ),
            Self::Messages {
                handle,
                thread,
                since,
            } => (
                "message_observe",
                json!({"handle": handle, "thread": thread, "since": since}),
            ),
            Self::Watch(Watch::Add {
                collection,
                pattern,
                mode,
                where_,
                once,
                since,
            }) => (
                "watch_set",
                json!({"create": [{
                    "collection": collection, "pattern": pattern, "mode": mode,
                    "where": where_.into_iter().collect::<Map<_, _>>(),
                    "once": once, "since": since,
                }]}),
            ),
            Self::Watch(Watch::Cancel { id }) => ("watch_set", json!({"cancel": [id]})),
            Self::Watch(Watch::List) => ("watch_observe", json!({})),
            Self::Wait { timeout } => ("wait", json!({"timeout_ms": timeout.as_millis() as u64})),
            Self::Jobs { .. } | Self::Token(_) | Self::Log { .. } | Self::Gc => {
                unreachable!("these do more than call a tool")
            }
        }
    }
}

struct Client {
    target: Target,
    state_dir: PathBuf,
    /// Leave deliveries for a client that can show them to the agent.
    keep_deliveries: bool,
}

impl Client {
    fn credential(&self) -> Result<&str> {
        self.target
            .session
            .as_deref()
            .context("RELAY_SESSION is not set; run `relay join` and export its credential")
    }

    /// The id of the session with this credential.
    async fn own_session(&self, credential: &str) -> Result<String> {
        let joined = self.tool("join", json!({"credential": credential})).await?;
        let session = joined["session"].as_str();
        Ok(session.context("the node named no session")?.to_owned())
    }

    fn token(&self) -> Result<String> {
        if let Some(token) = &self.target.token {
            return Ok(token.clone());
        }
        let path = token_path(&self.state_dir);
        std::fs::read_to_string(&path)
            .with_context(|| format!("no --token, and cannot read {}", path.display()))
    }

    async fn operator(
        &self,
        request: impl FnOnce(&reqwest::Client, &str) -> reqwest::RequestBuilder,
    ) -> Result<Value> {
        let request = request(&reqwest::Client::new(), &self.target.url).bearer_auth(self.token()?);
        checked(self.send(request).await?)
    }

    async fn send(&self, request: reqwest::RequestBuilder) -> Result<Value> {
        let response = request
            .send()
            .await
            // The URL can hold an argument, and that can be a mistyped secret.
            .map_err(reqwest::Error::without_url)
            .with_context(|| format!("cannot reach the node at {}", self.target.url))?;
        let status = response.status();
        response
            .json()
            .await
            .with_context(|| format!("the node answered {status} without JSON"))
    }

    /// Calls a tool as the session, printing its pending deliveries to stderr.
    async fn tool(&self, tool: &str, args: Value) -> Result<Value> {
        // A credential identifies a connection as well as a bound header does.
        // Without one, `join` binds the session to a throwaway value and the
        // credential it prints is used from then on.
        let connection = match &self.target.session {
            None if tool == "join" => uuid::Uuid::new_v4().to_string(),
            _ => self.credential()?.to_owned(),
        };
        let mut request = reqwest::Client::new()
            .post(format!("{}/mcp", self.target.url))
            .header("accept", "application/json, text/event-stream")
            .header("mcp-protocol-version", PROTOCOL)
            .header("mcp-method", "tools/call")
            .header("mcp-name", tool)
            .header(relay::mcp::CONNECTION, connection)
            .json(
                &json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
                    "name": tool,
                    "arguments": args,
                    "_meta": {
                        "io.modelcontextprotocol/protocolVersion": PROTOCOL,
                        "io.modelcontextprotocol/clientInfo": {
                            "name": "relay-cli", "version": env!("CARGO_PKG_VERSION"),
                        },
                        "io.modelcontextprotocol/clientCapabilities": {},
                    },
                }}),
            );
        if tool == "join" && self.target.session.is_none() {
            request = request.bearer_auth(self.token()?);
        }
        if self.keep_deliveries {
            request = request.header(relay::mcp::DELIVERIES, relay::mcp::KEEP);
        }
        let mut response = self.send(request).await?;
        let mut body = response["result"]["structuredContent"].take();
        if body.is_null() {
            let error = &response["error"];
            return Err(Refused(format!("the node refused the call: {error}")).into());
        }
        if let Some(Value::Array(deliveries)) = body
            .as_object_mut()
            .and_then(|body| body.remove("_deliveries"))
        {
            for delivery in deliveries {
                eprintln!("{delivery}");
            }
        }
        checked(body)
    }
}

fn checked(body: Value) -> Result<Value> {
    match body["error"].as_str() {
        Some(error) => Err(Refused(error.to_owned()).into()),
        None => Ok(body),
    }
}

//! Client commands: the node's tools and operator endpoints, over HTTP.

mod bridge;
mod process;
mod prune;
mod publish;
pub mod run;
mod service;
pub mod setup;

use std::{path::PathBuf, sync::OnceLock, time::Duration};

use anyhow::{Context, Result};
use clap::{Args, Subcommand};
use relay::{
    node::token_path,
    version::{self, RELEASE, RELEASE_HEADER},
};
use serde_json::{Map, Value, json};

/// The node understood the call and said no; trying again will not help.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct Refused(String);

/// Where a node listens unless told otherwise.
const DEFAULT_URL: &str = "http://127.0.0.1:7421";

const PROTOCOL: &str = "2026-07-28";

#[derive(Args)]
pub struct Target {
    /// Node to talk to.
    #[arg(
        long,
        env = "RELAY_URL",
        default_value = DEFAULT_URL,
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
        /// Name and value that say what the session is, as <name>=<value>; repeatable.
        #[arg(long, value_parser = pair)]
        meta: Vec<(String, String)>,
    },
    /// End the session.
    Leave,
    /// List sessions.
    Sessions {
        /// Show only this session.
        id: Option<String>,
        #[command(flatten)]
        filter: Filter,
    },
    /// Take, release, break, or list holds.
    #[command(subcommand)]
    Hold(Hold),
    /// Read or write state keys.
    #[command(subcommand)]
    State(State),
    /// Send a message to handles.
    Send {
        /// Handle whose inbox gets the message; repeatable.
        #[arg(long, required = true)]
        to: Vec<String>,
        #[command(flatten)]
        note: Note,
        content: String,
    },
    /// Read inboxes or a conversation.
    Messages {
        /// Read this handle's inbox.
        #[arg(long)]
        handle: Option<String>,
        /// Read this message and every message connected to it by refs.
        #[arg(long)]
        conversation: Option<String>,
        #[command(flatten)]
        filter: Filter,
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
    /// Serve MCP to one agent on stdin and stdout, for a harness to start.
    Mcp,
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
    List(Filter),
}

#[derive(Subcommand)]
pub enum State {
    Get {
        key: String,
    },
    List(Filter),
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

#[derive(Args)]
pub struct Filter {
    /// Condition as <field>=<value>, <field>!=<value>, or <field>~=<pattern>; repeatable.
    #[arg(long = "where", value_parser = condition)]
    where_: Vec<(String, Value)>,
}

/// One `--where` option as the field and condition of a `where`.
fn condition(text: &str) -> Result<(String, Value), &'static str> {
    let (name, text) = text
        .split_once('=')
        .ok_or("expected <field>=<value>, <field>!=<value>, or <field>~=<pattern>")?;
    let (name, operator) = match (name.strip_suffix('!'), name.strip_suffix('~')) {
        (Some(name), _) => (name, Some("not")),
        (_, Some(name)) => (name, Some("matches")),
        _ => (name, None),
    };
    // These fields are strings, even one that looks like JSON.
    let is_text =
        matches!(name, "key" | "actor" | "holder" | "id" | "action") || name.starts_with("meta.");
    let value = match is_text || operator == Some("matches") {
        true => json!(text),
        false => value(text),
    };
    let condition = match operator {
        Some(operator) => json!({operator: value}),
        None => value,
    };
    Ok((name.to_owned(), condition))
}

/// The `where` of the options and positional arguments, if there is any.
fn conditions(
    filter: Filter,
    positional: impl IntoIterator<Item = (&'static str, Value)>,
) -> Result<Option<Value>> {
    let positional = positional.into_iter();
    let positional = positional.map(|(name, condition)| (name.to_owned(), condition));
    let mut conditions = Map::new();
    for (name, condition) in positional.chain(filter.where_) {
        if conditions.insert(name.clone(), condition).is_some() {
            anyhow::bail!("`{name}` has more than one condition");
        }
    }
    Ok((!conditions.is_empty()).then_some(Value::Object(conditions)))
}

/// The arguments of a tool that reads what matches a `where`.
fn reading(filter: Filter, key: Option<String>) -> Result<Value> {
    let key = key.map(|key| ("key", json!(key)));
    Ok(match conditions(filter, key)? {
        Some(conditions) => json!({"where": conditions}),
        None => json!({}),
    })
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
        /// Regular expression the key must match. On hold and inbox, `--where holder=me` can take its place.
        pattern: Option<String>,
        /// stream (the default), state, or condition; on inbox only stream
        #[arg(long)]
        mode: Option<String>,
        #[command(flatten)]
        filter: Filter,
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

impl Command {
    pub async fn run(self, target: Target, state_dir: PathBuf) -> Result<()> {
        let client = Client {
            target,
            state_dir,
            keep_deliveries: false,
            other_release: OnceLock::new(),
        };
        let result = match self {
            Self::Mcp => return bridge::serve(client).await,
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
                let jobs = json!({"where": {"key": {"matches": "jobs/.*"}}});
                let read = client.tool("state_observe", jobs);
                run::jobs(read.await?, job.as_deref())?
            }
            session => {
                let (tool, args) = session.tool()?;
                client.tool(tool, args).await?
            }
        };
        println!("{result:#}");
        Ok(())
    }

    fn tool(self) -> Result<(&'static str, Value)> {
        Ok(match self {
            Self::Join {
                summary,
                meta: pairs,
            } => {
                let mut args = json!({"summary": summary});
                if !pairs.is_empty() {
                    args["meta"] = json!(meta(pairs));
                }
                ("join", args)
            }
            Self::Leave => ("leave", json!({})),
            Self::Sessions { id, filter } => ("session_observe", reading(filter, id)?),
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
                json!({"break": [{"holder": holder, "pattern": pattern}]}),
            ),
            Self::Hold(Hold::List(filter)) => ("hold_observe", reading(filter, None)?),
            Self::State(State::Get { key }) => ("state_observe", json!({"where": {"key": key}})),
            Self::State(State::List(filter)) => ("state_observe", reading(filter, None)?),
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
            Self::Send { to, note, content } => (
                "message_send",
                json!({
                    "targets": to, "content": content,
                    "refs": note.refs, "meta": meta(note.meta),
                }),
            ),
            Self::Messages {
                handle,
                conversation,
                filter,
                since,
            } => {
                let mut args = reading(filter, handle)?;
                args["conversation"] = json!(conversation);
                args["since"] = json!(since);
                ("message_observe", args)
            }
            Self::Watch(Watch::Add {
                collection,
                pattern,
                mode,
                filter,
                once,
                since,
            }) => {
                let key = pattern.map(|pattern| ("key", json!({"matches": pattern})));
                let positional = [("collection", json!(collection))].into_iter().chain(key);
                let mut watch = json!({
                    "where": conditions(filter, positional)?, "once": once, "since": since,
                });
                if let Some(mode) = mode {
                    watch["mode"] = json!(mode);
                }
                ("watch_set", json!({"create": [watch]}))
            }
            Self::Watch(Watch::Cancel { id }) => ("watch_set", json!({"cancel": [id]})),
            Self::Watch(Watch::List) => ("watch_observe", json!({})),
            Self::Wait { timeout } => ("wait", json!({"timeout_ms": timeout.as_millis() as u64})),
            Self::Mcp | Self::Jobs { .. } | Self::Token(_) | Self::Log { .. } | Self::Gc => {
                unreachable!("these do more than call a tool")
            }
        })
    }
}

struct Client {
    target: Target,
    state_dir: PathBuf,
    /// Leave deliveries for a client that can show them to the agent.
    keep_deliveries: bool,
    /// The warning about a node of another release, once it has answered.
    other_release: OnceLock<String>,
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
        self.check_release(response.headers());
        response
            .json()
            .await
            .with_context(|| format!("the node answered {status} without JSON"))
    }

    /// Warns about a node of another release, once. A client that keeps
    /// deliveries has no stderr of its own and passes the warning on itself.
    fn check_release(&self, headers: &reqwest::header::HeaderMap) {
        let node = headers.get(RELEASE_HEADER);
        let node = node.map(|node| String::from_utf8_lossy(node.as_bytes()));
        if let Some(warning) = version::warning_about_node(node.as_deref(), RELEASE)
            && self.other_release.set(warning.clone()).is_ok()
            && !self.keep_deliveries
        {
            eprintln!("{warning}");
        }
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

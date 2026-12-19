use anyhow::{Result, bail};
use clap::{Parser, Subcommand};
use relay::cli::CliClient;
use relay::client::{check_hub_compat, hub_http_client};
use relay::config::{
    DEFAULT_HUB_PORT, DEFAULT_NODE_PORT, DEFAULT_RETENTION_DAYS, default_db_path,
    default_host_name, default_node_state_path,
};
use relay::hub::{HubCore, serve_hub_with_options, validate_hub_bind};
use relay::mcp_stdio::run_mcp_stdio;
use relay::model::WakeTarget;
use relay::node::{HubBackend, NodeState, serve_node};
use relay::store::{RetentionPolicy, Store};
use relay::t3code::{T3CodeBridgeConfig, run_t3code_bridge};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "relay",
    version,
    about = "Harness-agnostic multi-agent coordination daemon"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run the central coordination Hub (SQLite + HTTP/WS event router).
    Hub {
        #[arg(long, env = "RELAY_HUB_BIND", default_value_t = format!("0.0.0.0:{}", DEFAULT_HUB_PORT))]
        bind: String,
        #[arg(long, env = "RELAY_DB_PATH")]
        db: Option<PathBuf>,
        /// Bearer token required on all API/WS requests (required for non-loopback binds).
        #[arg(long, env = "RELAY_TOKEN")]
        token: Option<String>,
        /// Allow binding to a non-loopback address without --token / RELAY_TOKEN (insecure).
        #[arg(long, env = "RELAY_ALLOW_UNAUTHENTICATED")]
        allow_unauthenticated: bool,
        /// Prune messages and long-silent agents older than this many days (0 keeps everything).
        #[arg(long, env = "RELAY_RETENTION_DAYS", default_value_t = DEFAULT_RETENTION_DAYS)]
        retention_days: i64,
    },
    /// Run a local Node daemon (Streamable HTTP MCP + local job runner + wakeup adapters).
    Node {
        #[arg(long, env = "RELAY_NODE_BIND", default_value_t = format!("127.0.0.1:{}", DEFAULT_NODE_PORT))]
        bind: String,
        /// Remote Hub URL, e.g. http://hub-host:7420
        #[arg(long, env = "RELAY_HUB_URL")]
        hub: Option<String>,
        /// Run with an embedded local Hub (SQLite) instead of connecting to a remote Hub.
        #[arg(long)]
        standalone: bool,
        /// SQLite DB path when running in --standalone mode.
        #[arg(long, env = "RELAY_DB_PATH")]
        db: Option<PathBuf>,
        /// Bearer token for authenticating with the remote Hub.
        #[arg(long, env = "RELAY_TOKEN")]
        token: Option<String>,
        /// Override advertised host name (defaults to system hostname).
        #[arg(long, env = "RELAY_HOST")]
        host: Option<String>,
        /// Default wakeup webhook URL for agents without a custom wake target.
        #[arg(long, env = "RELAY_WAKE_WEBHOOK")]
        wake_webhook: Option<String>,
        /// Default wakeup command (e.g. a bridge script calling Paseo or Pi).
        #[arg(long, env = "RELAY_WAKE_CMD")]
        wake_cmd: Option<String>,
        /// Arguments passed to --wake-cmd (supports {agent_id}, {event_kind}, {summary}).
        #[arg(long)]
        wake_arg: Vec<String>,
        /// In --standalone mode, prune messages and long-silent agents older than this many days
        /// (0 keeps everything). Ignored when connected to a remote hub.
        #[arg(long, env = "RELAY_RETENTION_DAYS", default_value_t = DEFAULT_RETENTION_DAYS)]
        retention_days: i64,
    },
    /// Prune old history from a local relay database (the hub also does this hourly).
    Gc {
        #[arg(long, env = "RELAY_DB_PATH")]
        db: Option<PathBuf>,
        #[arg(long, env = "RELAY_RETENTION_DAYS", default_value_t = DEFAULT_RETENTION_DAYS)]
        retention_days: i64,
        /// Only report what would be removed.
        #[arg(long)]
        dry_run: bool,
    },
    /// List agents registered in the hub.
    Peers {
        #[arg(long, env = "RELAY_NODE_URL", default_value_t = format!("http://127.0.0.1:{}", DEFAULT_NODE_PORT))]
        node: String,
        #[arg(long)]
        repo: Option<String>,
        #[arg(long)]
        all: bool,
    },
    /// Send a message from the CLI (as human or an agent).
    Send {
        to: String,
        body: String,
        #[arg(long, default_value = "human")]
        from: String,
        #[arg(long)]
        repo: Option<String>,
        #[arg(long)]
        urgent: bool,
        #[arg(long, env = "RELAY_NODE_URL", default_value_t = format!("http://127.0.0.1:{}", DEFAULT_NODE_PORT))]
        node: String,
    },
    /// Inspect an agent's inbox.
    Inbox {
        agent_id: String,
        #[arg(long)]
        unread: bool,
        #[arg(long, env = "RELAY_NODE_URL", default_value_t = format!("http://127.0.0.1:{}", DEFAULT_NODE_PORT))]
        node: String,
    },
    /// List jobs on the local node.
    Jobs {
        #[arg(long)]
        agent: Option<String>,
        #[arg(long)]
        running: bool,
        #[arg(long, env = "RELAY_NODE_URL", default_value_t = format!("http://127.0.0.1:{}", DEFAULT_NODE_PORT))]
        node: String,
    },
    /// List tasks for the current (or specified) repo.
    Tasks {
        #[arg(long)]
        repo: Option<String>,
        #[arg(long, env = "RELAY_NODE_URL", default_value_t = format!("http://127.0.0.1:{}", DEFAULT_NODE_PORT))]
        node: String,
    },
    /// List or read shared context entries.
    Ctx {
        #[arg(long)]
        repo: Option<String>,
        #[arg(long)]
        key: Option<String>,
        #[arg(long, env = "RELAY_NODE_URL", default_value_t = format!("http://127.0.0.1:{}", DEFAULT_NODE_PORT))]
        node: String,
    },
    /// Stream live events from the local node WebSocket.
    Tail {
        #[arg(long)]
        agent: Option<String>,
        #[arg(long)]
        repo: Option<String>,
        #[arg(long, env = "RELAY_NODE_URL", default_value_t = format!("http://127.0.0.1:{}", DEFAULT_NODE_PORT))]
        node: String,
    },
    /// Run a newline-delimited JSON-RPC stdio proxy to the local node's /mcp endpoint.
    /// Auto-binds X-Relay-Agent from --agent-id, RELAY_AGENT_ID, or T3CODE_THREAD_ID.
    McpStdio {
        #[arg(long, env = "RELAY_NODE_URL", default_value_t = format!("http://127.0.0.1:{}", DEFAULT_NODE_PORT))]
        node: String,
        #[arg(long)]
        agent_id: Option<String>,
    },
    /// Run a built-in harness bridge adapter (e.g. `relay bridge t3code`).
    Bridge {
        #[command(subcommand)]
        adapter: BridgeAdapter,
    },
}

#[derive(Subcommand)]
enum BridgeAdapter {
    /// Bridge a local T3 Code server (`t3` CLI) to `relay node` over bidirectional WebSocket.
    T3code {
        #[arg(long, env = "RELAY_NODE_URL", default_value_t = format!("http://127.0.0.1:{}", DEFAULT_NODE_PORT))]
        node: String,
        /// Path to the `t3` CLI executable.
        #[arg(long, env = "T3_BIN", default_value = "t3")]
        t3_bin: String,
        /// Optional T3 Code `--base-dir` override.
        #[arg(long, env = "T3CODE_BASE_DIR")]
        base_dir: Option<String>,
        /// Optional project path(s) or ID(s) to proactively sync via `t3 thread list`.
        #[arg(long = "project")]
        projects: Vec<String>,
        /// Poll interval in seconds for T3 Code thread runtime sync & notify_on_idle completion.
        #[arg(long, default_value_t = 5)]
        poll_secs: u64,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("relay=info")),
        )
        .init();

    let cli = Cli::parse();
    match cli.command {
        Commands::Hub {
            bind,
            db,
            token,
            allow_unauthenticated,
            retention_days,
        } => {
            let addr: SocketAddr = bind.parse()?;
            let token = token.filter(|t| !t.trim().is_empty());
            validate_hub_bind(addr, token.as_deref(), allow_unauthenticated)?;
            let db_path = db.unwrap_or_else(default_db_path);
            let store = Store::open(&db_path)?;
            let core = Arc::new(HubCore::new(store, token));
            core.spawn_retention(RetentionPolicy::new(retention_days));
            serve_hub_with_options(core, addr, allow_unauthenticated).await?;
        }
        Commands::Node {
            bind,
            hub,
            standalone,
            db,
            token,
            host,
            wake_webhook,
            wake_cmd,
            wake_arg,
            retention_days,
        } => {
            let host = host.unwrap_or_else(default_host_name);
            let default_wake = if let Some(url) = wake_webhook {
                WakeTarget::Webhook {
                    url,
                    bearer_token: None,
                }
            } else if let Some(program) = wake_cmd {
                WakeTarget::Command {
                    program,
                    args: wake_arg,
                }
            } else {
                WakeTarget::None
            };

            let backend = match (standalone, hub) {
                (true, _) | (false, None) => {
                    let db_path = db.unwrap_or_else(default_db_path);
                    let store = Store::open(&db_path)?;
                    let core = Arc::new(HubCore::new(store, None));
                    core.spawn_retention(RetentionPolicy::new(retention_days));
                    HubBackend::Embedded(core)
                }
                (false, Some(base_url)) => {
                    if !base_url.starts_with("http://") && !base_url.starts_with("https://") {
                        bail!("--hub must start with http:// or https://");
                    }
                    let http = hub_http_client();
                    check_hub_compat(&http, &base_url, token.as_deref()).await?;
                    HubBackend::Remote {
                        base_url,
                        token,
                        http,
                    }
                }
            };

            let state = Arc::new(NodeState::new_with_state_file(
                host,
                backend,
                default_wake,
                Some(default_node_state_path()),
            ));
            let addr: SocketAddr = bind.parse()?;
            serve_node(state, addr).await?;
        }
        Commands::Peers { node, repo, all } => {
            CliClient::new(node).peers(repo.as_deref(), all).await?;
        }
        Commands::Gc {
            db,
            retention_days,
            dry_run,
        } => {
            let db_path = db.unwrap_or_else(default_db_path);
            let store = Store::open(&db_path)?;
            let report = store.gc(&RetentionPolicy::new(retention_days), dry_run)?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Commands::Send {
            to,
            body,
            from,
            repo,
            urgent,
            node,
        } => {
            CliClient::new(node)
                .send(&from, &to, &body, repo, urgent)
                .await?;
        }
        Commands::Inbox {
            agent_id,
            unread,
            node,
        } => {
            CliClient::new(node).inbox(&agent_id, unread).await?;
        }
        Commands::Jobs {
            agent,
            running,
            node,
        } => {
            CliClient::new(node).jobs(agent.as_deref(), running).await?;
        }
        Commands::Tasks { repo, node } => {
            CliClient::new(node).tasks(repo).await?;
        }
        Commands::Ctx { repo, key, node } => {
            CliClient::new(node).ctx(repo, key).await?;
        }
        Commands::Tail { agent, repo, node } => {
            CliClient::new(node)
                .tail(agent.as_deref(), repo.as_deref())
                .await?;
        }
        Commands::McpStdio { node, agent_id } => {
            run_mcp_stdio(node, agent_id).await?;
        }
        Commands::Bridge { adapter } => match adapter {
            BridgeAdapter::T3code {
                node,
                t3_bin,
                base_dir,
                projects,
                poll_secs,
            } => {
                run_t3code_bridge(T3CodeBridgeConfig {
                    node_url: node,
                    t3_bin,
                    base_dir,
                    projects,
                    poll_interval: Duration::from_secs(poll_secs.max(1)),
                })
                .await?;
            }
        },
    }

    Ok(())
}

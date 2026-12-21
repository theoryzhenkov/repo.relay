use std::{net::SocketAddr, path::PathBuf};

use anyhow::Result;
use clap::{Parser, Subcommand};
use relay::{config::Config, node::Node};

#[derive(Parser)]
#[command(version, about = "Coordination service for coding agents")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Serve this machine's sessions.
    Node {
        /// Address to listen on.
        #[arg(long, env = "RELAY_BIND", default_value = "127.0.0.1:7421")]
        bind: SocketAddr,
        /// Directory for the database and the operator's token.
        #[arg(long, env = "RELAY_STATE_DIR")]
        state_dir: Option<PathBuf>,
        /// File overriding keys of the default configuration.
        #[arg(long, env = "RELAY_CONFIG")]
        config: Option<PathBuf>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();
    match Cli::parse().command {
        Command::Node {
            bind,
            state_dir,
            config,
        } => {
            let config = Config::load(config.as_deref())?;
            let node = Node::bind(bind, &state_dir_or_default(state_dir)?, config).await?;
            eprintln!("relay node listening on http://{}/mcp", node.address()?);
            node.serve().await
        }
    }
}

fn state_dir_or_default(state_dir: Option<PathBuf>) -> Result<PathBuf> {
    match state_dir {
        Some(dir) => Ok(dir),
        None => {
            let home = std::env::var_os("HOME")
                .ok_or_else(|| anyhow::anyhow!("HOME is not set; pass --state-dir"))?;
            Ok(PathBuf::from(home).join(".local/state/relay"))
        }
    }
}

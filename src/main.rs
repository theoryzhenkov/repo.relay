mod cli;

use std::{net::SocketAddr, path::PathBuf};

use anyhow::Result;
use clap::{Parser, Subcommand};
use relay::{config::Config, node::Node};

#[derive(Parser)]
#[command(version, about = "Coordination service for coding agents")]
struct Cli {
    /// Directory for the node's database and mesh token [default: ~/.local/state/relay]
    #[arg(long, env = "RELAY_STATE_DIR", global = true)]
    state_dir: Option<PathBuf>,
    #[command(flatten)]
    target: cli::Target,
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
        /// File overriding keys of the default configuration.
        #[arg(long, env = "RELAY_CONFIG")]
        config: Option<PathBuf>,
    },
    #[command(flatten)]
    Client(cli::Command),
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();
    let cli = Cli::parse();
    let state_dir = match cli.state_dir {
        Some(dir) => dir,
        None => {
            let home = std::env::var_os("HOME")
                .ok_or_else(|| anyhow::anyhow!("HOME is not set; pass --state-dir"))?;
            PathBuf::from(home).join(".local/state/relay")
        }
    };
    match cli.command {
        Command::Node { bind, config } => {
            let node = Node::bind(bind, &state_dir, Config::load(config.as_deref())?).await?;
            eprintln!("relay node listening on http://{}/mcp", node.address()?);
            node.serve().await
        }
        Command::Client(command) => command.run(cli.target, state_dir).await,
    }
}

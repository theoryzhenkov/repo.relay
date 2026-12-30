mod cli;

use std::{net::SocketAddr, path::PathBuf};

use anyhow::Result;
use clap::{Parser, Subcommand};
use relay::{
    config::Config,
    node::{Hub, HubAddress, Node, claim_state_dir},
};

#[derive(Parser)]
#[command(version, about = "Coordination service for coding agents")]
struct Cli {
    /// Directory for the database and mesh token [default: ~/.local/state/relay, or relay-hub for a hub]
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
        /// Hub that connects this node to others, as http://<host>:<port>.
        #[arg(long, env = "RELAY_HUB", requires = "credential")]
        hub: Option<String>,
        /// This node's credential, minted at the hub with `token mint --node`.
        #[arg(long, env = "RELAY_NODE_CREDENTIAL", hide_env_values = true)]
        credential: Option<String>,
    },
    /// Connect the nodes of several machines.
    Hub {
        /// Address to listen on.
        #[arg(long, env = "RELAY_HUB_BIND")]
        bind: SocketAddr,
        /// File overriding keys of the default configuration.
        #[arg(long, env = "RELAY_CONFIG")]
        config: Option<PathBuf>,
    },
    /// Connect the coding agents on this machine to the node.
    Setup(cli::setup::Setup),
    #[command(flatten)]
    Wrapper(cli::run::Wrapper),
    #[command(flatten)]
    Client(cli::Command),
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();
    let cli = Cli::parse();
    match cli.command {
        // It handles signals and starts processes, before there are threads.
        Command::Wrapper(wrapper) => wrapper.run(cli.target),
        _ => serve_or_call(cli),
    }
}

#[tokio::main]
async fn serve_or_call(cli: Cli) -> Result<()> {
    let named_state_dir = cli.state_dir.is_some();
    let state_dir = match cli.state_dir {
        Some(dir) => dir,
        None => {
            let home = std::env::var_os("HOME")
                .ok_or_else(|| anyhow::anyhow!("HOME is not set; pass --state-dir"))?;
            let name = match cli.command {
                Command::Hub { .. } => "relay-hub",
                _ => "relay",
            };
            let dir = PathBuf::from(home).join(".local/state").join(name);
            if matches!(cli.command, Command::Node { .. } | Command::Hub { .. }) {
                claim_state_dir(&dir)?;
            }
            dir
        }
    };
    match cli.command {
        Command::Node {
            bind,
            config,
            hub,
            credential,
        } => {
            let hub = hub
                .zip(credential)
                .map(|(url, credential)| HubAddress { url, credential });
            let config = Config::load(config.as_deref())?;
            let node = Node::bind(bind, &state_dir, config, hub).await?;
            eprintln!("relay node listening on http://{}/mcp", node.address()?);
            node.serve().await
        }
        Command::Hub { bind, config } => {
            let hub = Hub::bind(bind, &state_dir, Config::load(config.as_deref())?).await?;
            eprintln!("relay hub listening on http://{}", hub.address()?);
            hub.serve().await
        }
        Command::Setup(setup) => setup.run(&cli.target, named_state_dir, &state_dir).await,
        Command::Client(command) => command.run(cli.target, state_dir).await,
        Command::Wrapper(_) => unreachable!("handled in main"),
    }
}

#[cfg(test)]
mod tests {
    use clap::{Args, Command, CommandFactory};

    /// clap merges arguments that share an id, so one named like a global
    /// option would receive that option's value, even a credential.
    #[test]
    fn no_command_reuses_the_id_of_a_global_option() {
        fn check(command: &Command, global: &[String]) {
            for sub in command.get_subcommands() {
                for arg in sub.get_arguments() {
                    let id = arg.get_id().to_string();
                    assert!(!global.contains(&id), "{} {id}", sub.get_name());
                }
                check(sub, global);
            }
        }
        let cli = super::Cli::command();
        let global: Vec<_> = cli
            .get_arguments()
            .filter(|arg| arg.is_global_set())
            .map(|arg| arg.get_id().to_string())
            .collect();
        let target = super::cli::Target::augment_args(Command::new("target"));
        assert_eq!(global.len(), target.get_arguments().count() + 1);
        check(&cli, &global);
    }
}

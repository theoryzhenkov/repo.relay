//! `relay setup`: has a node run on this machine and connects the harnesses to
//! it, through their own commands where they have them. It shows what it will do
//! first.

use std::{
    ffi::OsStr,
    io::{IsTerminal, Write},
    net::SocketAddr,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use clap::{Args, ValueEnum};
use relay::node::token_path;
use serde_json::{Value, json};

use super::{
    DEFAULT_URL, Target,
    service::{self, Plan},
};

/// The name the harnesses know the server by.
const SERVER: &str = "relay";

/// The extension that gives Pi its events, and the release setup was tested with.
const PI_EVENTS: &str = "git:github.com/theoryzhenkov/repo.pi_events";
const PI_EVENTS_RELEASE: &str = "v0.1.2";

#[derive(Args)]
pub struct Setup {
    /// Harnesses to connect [default: all that are installed]
    #[arg(value_enum)]
    harnesses: Vec<Harness>,
    /// Leave it to me to run the node.
    #[arg(long)]
    no_service: bool,
    /// Disconnect them instead, and without names also remove the node's service.
    #[arg(long)]
    remove: bool,
    /// Show what would change, and change nothing.
    #[arg(long, conflicts_with = "yes")]
    print: bool,
    /// Do not ask first.
    #[arg(long)]
    yes: bool,
}

#[derive(Clone, Copy, PartialEq, ValueEnum)]
enum Harness {
    Claude,
    Codex,
    Antigravity,
    Pi,
}

pub enum Step {
    Run(Vec<String>),
    /// Run, and again for a while if it fails.
    Retry(Vec<String>),
    Delete(PathBuf),
    /// Replace the file's content. The part that changes is shown.
    Write {
        path: PathBuf,
        content: String,
        change: String,
    },
}

/// How harnesses reach the node.
pub struct Node {
    pub url: String,
    pub state_dir: PathBuf,
    named_state_dir: bool,
    /// The command that harnesses start for each agent.
    bridge: Vec<String>,
}

impl Setup {
    pub async fn run(self, target: &Target, named_state_dir: bool, state_dir: &Path) -> Result<()> {
        let node = Node::new(target, named_state_dir, state_dir)?;
        let harnesses = if self.harnesses.is_empty() {
            let all = Harness::value_variants().iter().copied();
            all.filter(|harness| on_path(harness.program())).collect()
        } else {
            self.harnesses.clone()
        };
        let mut failed = false;

        // The node comes first, because harnesses connect to it as they start.
        let service = if self.no_service {
            Plan::Fine
        } else if !self.remove {
            service::plan_install(&node).await?
        } else if self.harnesses.is_empty() {
            Plan::Steps(service::plan_remove()?)
        } else {
            Plan::Fine
        };
        let (service, advice) = match service {
            Plan::Fine => (Vec::new(), None),
            Plan::Advice(advice) => (Vec::new(), Some(advice)),
            Plan::Steps(steps) => (steps, None),
        };
        if !service.is_empty() {
            println!("Node:");
            service.iter().for_each(Step::show);
        }

        let mut plans = Vec::new();
        for &harness in &harnesses {
            let name = harness.name();
            match harness.plan(&node, self.remove) {
                Ok(steps) if steps.is_empty() && self.remove => {
                    println!("{name}: has no server named `{SERVER}`");
                }
                Ok(steps) if steps.is_empty() => {
                    println!("{name}: already has a server named `{SERVER}`; leaving it alone");
                }
                Ok(steps) => {
                    println!("{name}:");
                    steps.iter().for_each(Step::show);
                    plans.push((harness, steps));
                }
                Err(error) => {
                    eprintln!("{name}: {error:#}");
                    failed = true;
                }
            }
        }

        if harnesses.is_empty() && !self.remove {
            eprintln!(
                "Found none of claude, codex, agy, and pi. In another harness, add an MCP server that runs `{}`",
                shown(&node.bridge)
            );
            failed = true;
        }

        if !self.print && !(plans.is_empty() && service.is_empty()) {
            if !self.yes && !confirmed()? {
                println!("Nothing changed.");
                return Ok(());
            }
            if !service.is_empty() {
                match self.change_service(&service, &node).await {
                    Ok(done) => println!("Node: {done}"),
                    Err(error) => {
                        eprintln!("Node: {error:#}");
                        failed = true;
                    }
                }
            }
            for (harness, steps) in plans {
                let name = harness.name();
                match steps.iter().try_for_each(Step::take) {
                    Ok(()) => {
                        let done = if self.remove {
                            "disconnected"
                        } else {
                            "connected"
                        };
                        println!("{name}: {done}. Restart its running sessions.");
                        if let Some(note) = harness.note(self.remove) {
                            println!("  {note}");
                        }
                    }
                    Err(error) => {
                        eprintln!("{name}: {error:#}");
                        failed = true;
                    }
                }
            }
        }
        if let Some(advice) = advice {
            println!("{advice}");
        }
        if failed {
            bail!("not everything could be set up");
        }
        Ok(())
    }

    async fn change_service(&self, steps: &[Step], node: &Node) -> Result<String> {
        steps.iter().try_for_each(Step::take)?;
        if self.remove {
            let data = node.state_dir.display();
            return Ok(format!("its service is gone. Its data stays in {data}."));
        }
        if !service::starts(&node.url).await {
            bail!("its service started, but nothing answers at {}", node.url);
        }
        Ok(format!("running at {}, and after every login.", node.url))
    }
}

impl Node {
    fn new(target: &Target, named_state_dir: bool, state_dir: &Path) -> Result<Self> {
        let state_dir = std::path::absolute(state_dir)?;
        // A bare name survives updates that move the binary.
        let program = if on_path("relay") {
            "relay".to_owned()
        } else {
            text(&std::env::current_exe()?)?
        };
        let mut bridge = vec![program];
        if target.url != DEFAULT_URL {
            bridge.extend(["--url".to_owned(), target.url.clone()]);
        }
        if named_state_dir {
            bridge.extend(["--state-dir".to_owned(), text(&state_dir)?]);
        }
        bridge.push("mcp".to_owned());
        Ok(Self {
            url: target.url.clone(),
            state_dir,
            named_state_dir,
            bridge,
        })
    }

    /// Whether a plain `relay node` is the one meant.
    pub fn is_default(&self) -> bool {
        self.url == DEFAULT_URL && !self.named_state_dir
    }

    /// The address to listen on, if it is one of this machine's own.
    pub fn loopback(&self) -> Option<String> {
        let address = self.url.strip_prefix("http://")?.trim_end_matches('/');
        let address = address.replace("localhost", "127.0.0.1");
        let parsed: SocketAddr = address.parse().ok()?;
        parsed.ip().is_loopback().then_some(address)
    }
}

impl Harness {
    fn name(self) -> &'static str {
        match self {
            Self::Claude => "Claude Code",
            Self::Codex => "Codex",
            Self::Antigravity => "Antigravity",
            Self::Pi => "Pi",
        }
    }

    fn program(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::Antigravity => "agy",
            Self::Pi => "pi",
        }
    }

    /// What is left to do; nothing if the harness is as asked already.
    fn plan(self, node: &Node, remove: bool) -> Result<Vec<Step>> {
        if !on_path(self.program()) {
            bail!("`{}` is not on the PATH", self.program());
        }
        if self == Self::Pi {
            return plan_pi(node, remove);
        }
        if self.has_server()? != remove {
            return Ok(Vec::new());
        }
        let mut command = vec![self.program(), "mcp", if remove { "remove" } else { "add" }];
        if self == Self::Claude {
            command.extend(["--scope", "user"]);
        }
        command.push(SERVER);
        if !remove {
            command.push("--");
            command.extend(node.bridge.iter().map(String::as_str));
        }
        Ok(vec![Step::Run(
            command.into_iter().map(str::to_owned).collect(),
        )])
    }

    fn has_server(self) -> Result<bool> {
        if self != Self::Antigravity {
            return Ok(output(self.program(), &["mcp", "get", SERVER])?.is_some());
        }
        // It has no `get`, and its `add` replaces an entry without a word.
        let list = output(self.program(), &["mcp", "list"])?
            .context("`agy mcp list` failed, so it is unknown what is configured")?;
        Ok(list
            .lines()
            .any(|line| line.split_whitespace().next() == Some(SERVER)))
    }

    fn note(self, remove: bool) -> Option<&'static str> {
        match (self, remove) {
            (Self::Claude, false) => Some(
                "Messages wait for the agent's next relay call. To let them wake an idle session, turn on the MCP events beta: https://code.claude.com/docs/en/mcp#mcp-events",
            ),
            (Self::Codex | Self::Antigravity, false) => {
                Some("Messages wait for the agent's next relay call.")
            }
            (Self::Pi, true) => Some("The pi-mcp-events extension stays installed."),
            _ => None,
        }
    }
}

/// Pi gets relay through an extension, because its own MCP client has no events.
fn plan_pi(node: &Node, remove: bool) -> Result<Vec<Step>> {
    let dir = match std::env::var_os("PI_CODING_AGENT_DIR") {
        Some(dir) => PathBuf::from(dir),
        None => home()?.join(".pi/agent"),
    };
    let path = dir.join("mcp-events.json");
    let mut config = read_json(&path)?;
    let configured = config["servers"].get(SERVER).is_some();
    if remove {
        let Some(servers) = config["servers"].as_object_mut().filter(|_| configured) else {
            return Ok(Vec::new());
        };
        servers.remove(SERVER);
        return Ok(vec![Step::Write {
            path,
            content: format!("{config:#}\n"),
            change: format!("without `servers.{SERVER}`"),
        }]);
    }
    if configured
        || read_json(&dir.join("mcp.json"))?["mcpServers"]
            .get(SERVER)
            .is_some()
    {
        return Ok(Vec::new());
    }

    let mut steps = Vec::new();
    let packages = output("pi", &["list"])?.unwrap_or_default();
    if !packages.contains("repo.pi_events") && !dir.join("extensions/mcp-events").exists() {
        let source = format!("{PI_EVENTS}@{PI_EVENTS_RELEASE}");
        steps.push(Step::Run(vec!["pi".into(), "install".into(), source]));
    }
    let token = quoted(&text(&token_path(&node.state_dir))?);
    let server = json!({
        "url": format!("{}/mcp", node.url),
        "headers": {"Authorization": format!("!echo Bearer $(cat {token})")},
        "connectionHeader": "Relay-Connection",
        "quietReasons": ["not_joined"],
        "events": [{"name": "relay.delivery"}],
    });
    let servers = config
        .as_object_mut()
        .map(|config| config.entry("servers").or_insert_with(|| json!({})));
    let servers = servers.and_then(Value::as_object_mut);
    servers
        .with_context(|| format!("{} does not hold an object of servers", path.display()))?
        .insert(SERVER.to_owned(), server.clone());
    steps.push(Step::Write {
        path,
        content: format!("{config:#}\n"),
        change: format!("with `servers.{SERVER}` set to {server}"),
    });
    Ok(steps)
}

impl Step {
    fn show(&self) {
        match self {
            Self::Run(command) | Self::Retry(command) => println!("  run    {}", shown(command)),
            Self::Delete(path) => println!("  delete {}", path.display()),
            Self::Write { path, change, .. } => println!("  write  {} {change}", path.display()),
        }
    }

    fn take(&self) -> Result<()> {
        match self {
            Self::Run(command) => {
                let status = Command::new(&command[0])
                    .args(&command[1..])
                    .stdin(Stdio::null())
                    .status()
                    .with_context(|| format!("cannot run `{}`", command[0]))?;
                if !status.success() {
                    bail!("`{}` failed: {status}", shown(command));
                }
            }
            Self::Retry(command) => {
                let started = Instant::now();
                while let Err(error) = Self::Run(command.clone()).take() {
                    if started.elapsed() > Duration::from_secs(5) {
                        return Err(error);
                    }
                    std::thread::sleep(Duration::from_millis(500));
                }
            }
            Self::Delete(path) => std::fs::remove_file(path)
                .with_context(|| format!("cannot delete {}", path.display()))?,
            Self::Write { path, content, .. } => {
                if let Some(dir) = path.parent() {
                    std::fs::create_dir_all(dir)?;
                }
                std::fs::write(path, content)
                    .with_context(|| format!("cannot write {}", path.display()))?;
            }
        }
        Ok(())
    }
}

fn confirmed() -> Result<bool> {
    if !std::io::stdin().is_terminal() {
        bail!("there is no terminal to ask on; pass --yes to make these changes");
    }
    print!("Make these changes? [y/N] ");
    std::io::stdout().flush()?;
    let mut answer = String::new();
    std::io::stdin().read_line(&mut answer)?;
    Ok(matches!(answer.trim(), "y" | "Y" | "yes"))
}

/// What a command prints, or nothing if it fails.
pub fn output(program: &str, args: &[&str]) -> Result<Option<String>> {
    let output = Command::new(program)
        .args(args)
        .stdin(Stdio::null())
        .output()
        .with_context(|| format!("cannot run `{program}`"))?;
    let text = String::from_utf8_lossy(&output.stdout).into_owned();
    Ok(output.status.success().then_some(text))
}

/// The JSON in a file; an empty object if there is no file.
fn read_json(path: &Path) -> Result<Value> {
    match std::fs::read_to_string(path) {
        Ok(text) => serde_json::from_str(&text)
            .with_context(|| format!("{} is not valid JSON", path.display())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(json!({})),
        Err(error) => Err(error).with_context(|| format!("cannot read {}", path.display())),
    }
}

pub fn on_path(program: impl AsRef<OsStr>) -> bool {
    use std::os::unix::fs::PermissionsExt;
    let program = program.as_ref();
    std::env::var_os("PATH").is_some_and(|path| {
        std::env::split_paths(&path).any(|dir| {
            dir.join(program)
                .metadata()
                .is_ok_and(|file| file.is_file() && file.permissions().mode() & 0o111 != 0)
        })
    })
}

pub fn home() -> Result<PathBuf> {
    let home = std::env::var_os("HOME").context("HOME is not set")?;
    Ok(home.into())
}

pub fn text(path: &Path) -> Result<String> {
    let text = path.to_str();
    Ok(text
        .with_context(|| format!("{} is not UTF-8", path.display()))?
        .to_owned())
}

/// A command as one could type it.
fn shown(command: &[String]) -> String {
    let words: Vec<_> = command.iter().map(|word| quoted(word)).collect();
    words.join(" ")
}

fn quoted(word: &str) -> String {
    let plain = |c: char| c.is_ascii_alphanumeric() || "-_./:@=".contains(c);
    if !word.is_empty() && word.chars().all(plain) {
        word.to_owned()
    } else {
        format!("'{}'", word.replace('\'', r"'\''"))
    }
}

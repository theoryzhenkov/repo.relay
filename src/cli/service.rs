//! The node as a service of the user's: Homebrew's, a launchd agent, or a
//! systemd user unit. `relay setup` offers it if no node answers.

use std::{
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result};
use relay::version::{RELEASE, RELEASE_HEADER};

use super::setup::{Node, Step, home, on_path, output, text};

const LAUNCHD_LABEL: &str = "net.theor.relay.node";
const SYSTEMD_UNIT: &str = "relay-node.service";

/// How long a node that was just started may take to answer.
const START: Duration = Duration::from_secs(10);

/// What runs services for this user.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Manager {
    Homebrew,
    Launchd,
    Systemd,
}

/// What setup should do about the node.
pub enum Plan {
    /// Nothing, and there is nothing to say.
    Fine,
    /// Nothing, for this reason.
    Advice(String),
    Steps(Vec<Step>),
}

/// The release of the node that answers at the address, if one does.
pub async fn release(url: &str) -> Option<String> {
    let http = reqwest::Client::builder().timeout(Duration::from_secs(1));
    let answer = http.build().ok()?.get(format!("{url}/mcp")).send().await;
    let headers = answer.ok()?.headers().clone();
    Some(
        headers
            .get(RELEASE_HEADER)
            .and_then(|release| release.to_str().ok())
            .unwrap_or("0.3 or older")
            .to_owned(),
    )
}

pub async fn starts(url: &str) -> bool {
    let started = tokio::time::Instant::now();
    while started.elapsed() < START {
        if release(url).await.is_some() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    false
}

/// Has a node run, if none does, or run this release, if another does.
pub async fn plan_install(node: &Node) -> Result<Plan> {
    let running = release(&node.url).await;
    if running.as_deref() == Some(RELEASE) {
        return Ok(Plan::Fine);
    }
    let installed = installed()?;
    if let Some(running) = running {
        return Ok(match installed {
            Some(manager) => Plan::Steps(restart(manager)?),
            None => Plan::Advice(format!(
                "The node at {} runs relay {running}, and this is {RELEASE}. Restart it to update it.",
                node.url
            )),
        });
    }
    let by_hand = format!(
        "No node answers at {}. Start one with `relay node`.",
        node.url
    );
    let Some(bind) = node.loopback() else {
        return Ok(Plan::Advice(by_hand));
    };
    if Path::new("/etc/NIXOS").exists() {
        return Ok(Plan::Advice(format!(
            "{by_hand} On NixOS, enable `services.relay-node` from relay's flake."
        )));
    }
    // One that was installed before stays with the manager it has.
    let manager = match installed {
        Some(manager) => manager,
        None => match available(node)? {
            Some(manager) => manager,
            None => return Ok(Plan::Advice(by_hand)),
        },
    };
    let mut command = vec![program()?, "node".to_owned()];
    if !node.is_default() {
        command.extend(["--bind".to_owned(), bind]);
        command.extend(["--state-dir".to_owned(), text(&node.state_dir)?]);
    }
    Ok(Plan::Steps(match manager {
        // `restart` starts a service that is stopped, too.
        Manager::Homebrew => restart(manager)?,
        Manager::Launchd => launchd(&command)?,
        Manager::Systemd => systemd(&command)?,
    }))
}

/// Stops the service and removes it, if setup or Homebrew installed one.
pub fn plan_remove() -> Result<Vec<Step>> {
    Ok(match installed()? {
        None => Vec::new(),
        Some(Manager::Homebrew) => vec![run(["brew", "services", "stop", "relay"])],
        Some(Manager::Launchd) => {
            let mut steps = Vec::new();
            if launchd_has_it()? {
                steps.push(run(["launchctl", "bootout", &launchd_target()]));
            }
            steps.push(Step::Delete(launchd_file()?));
            steps
        }
        Some(Manager::Systemd) => vec![
            run(["systemctl", "--user", "disable", "--now", SYSTEMD_UNIT]),
            Step::Delete(systemd_file()?),
            run(["systemctl", "--user", "daemon-reload"]),
        ],
    })
}

/// The manager that has a relay service already.
fn installed() -> Result<Option<Manager>> {
    let homebrew = [
        home()?.join("Library/LaunchAgents/homebrew.mxcl.relay.plist"),
        systemd_dir()?.join("homebrew.relay.service"),
    ];
    Ok(if homebrew.iter().any(|file| file.exists()) {
        Some(Manager::Homebrew)
    } else if cfg!(target_os = "macos") && launchd_file()?.exists() {
        Some(Manager::Launchd)
    } else if cfg!(target_os = "linux") && systemd_file()?.exists() {
        Some(Manager::Systemd)
    } else {
        None
    })
}

fn available(node: &Node) -> Result<Option<Manager>> {
    let binary = std::env::current_exe()?.canonicalize()?;
    let from_homebrew = binary.components().any(|part| part.as_os_str() == "Cellar");
    // Its service runs a plain `relay node`.
    Ok(if from_homebrew && node.is_default() && on_path("brew") {
        Some(Manager::Homebrew)
    } else if cfg!(target_os = "macos") && on_path("launchctl") {
        Some(Manager::Launchd)
    } else if cfg!(target_os = "linux") && on_path("systemctl") {
        Some(Manager::Systemd)
    } else {
        None
    })
}

fn restart(manager: Manager) -> Result<Vec<Step>> {
    Ok(vec![match manager {
        Manager::Homebrew => run(["brew", "services", "restart", "relay"]),
        Manager::Launchd => run(["launchctl", "kickstart", "-k", &launchd_target()]),
        Manager::Systemd => run(["systemctl", "--user", "restart", SYSTEMD_UNIT]),
    }])
}

fn launchd(command: &[String]) -> Result<Vec<Step>> {
    let file = launchd_file()?;
    let content = plist(
        command,
        &text(&home()?.join("Library/Logs/relay-node.log"))?,
    );
    let current = std::fs::read_to_string(&file).is_ok_and(|now| now == content);
    let loaded = launchd_has_it()?;
    if current && loaded {
        return restart(Manager::Launchd);
    }
    let mut steps = Vec::new();
    if loaded {
        steps.push(run(["launchctl", "bootout", &launchd_target()]));
    }
    if !current {
        steps.push(Step::Write {
            path: file.clone(),
            content,
            change: format!("as a launchd agent that runs `{}`", command.join(" ")),
        });
    }
    let bootstrap = ["launchctl", "bootstrap", &launchd_domain(), &text(&file)?];
    // launchd may still be ending the old one, and refuses until it has.
    steps.push(Step::Retry(bootstrap.map(str::to_owned).to_vec()));
    Ok(steps)
}

fn systemd(command: &[String]) -> Result<Vec<Step>> {
    let file = systemd_file()?;
    let content = unit(command);
    let mut steps = Vec::new();
    if !std::fs::read_to_string(&file).is_ok_and(|now| now == content) {
        steps.push(Step::Write {
            path: file,
            content,
            change: format!("as a systemd user unit that runs `{}`", command.join(" ")),
        });
    }
    steps.push(run(["systemctl", "--user", "daemon-reload"]));
    steps.push(run(["systemctl", "--user", "enable", SYSTEMD_UNIT]));
    steps.extend(restart(Manager::Systemd)?);
    Ok(steps)
}

fn plist(command: &[String], log: &str) -> String {
    let arguments: String = command
        .iter()
        .map(|word| format!("    <string>{}</string>\n", xml(word)))
        .collect();
    let log = xml(log);
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>{LAUNCHD_LABEL}</string>
  <key>ProgramArguments</key>
  <array>
{arguments}  </array>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>StandardOutPath</key>
  <string>{log}</string>
  <key>StandardErrorPath</key>
  <string>{log}</string>
</dict>
</plist>
"#
    )
}

fn xml(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn unit(command: &[String]) -> String {
    let words: Vec<_> = command.iter().map(|word| systemd_word(word)).collect();
    format!(
        "[Unit]
Description=relay node for this user's coding agents

[Service]
ExecStart={}
Restart=always
RestartSec=2

[Install]
WantedBy=default.target
",
        words.join(" ")
    )
}

/// Quotes a word against what systemd replaces in a command line.
fn systemd_word(word: &str) -> String {
    let word = word
        .replace('\\', r"\\")
        .replace('"', "\\\"")
        .replace('%', "%%")
        .replace('$', "$$");
    format!("\"{word}\"")
}

/// The path of `relay` that survives updates, which is where the PATH finds it.
fn program() -> Result<String> {
    let path = std::env::var_os("PATH").unwrap_or_default();
    let found = std::env::split_paths(&path)
        .map(|dir| dir.join("relay"))
        .find(|file| file.is_absolute() && file.is_file());
    match found {
        Some(file) => text(&file),
        None => text(&std::env::current_exe()?),
    }
}

fn launchd_domain() -> String {
    // SAFETY: getuid has no preconditions and cannot fail.
    format!("gui/{}", unsafe { libc::getuid() })
}

fn launchd_target() -> String {
    format!("{}/{LAUNCHD_LABEL}", launchd_domain())
}

fn launchd_has_it() -> Result<bool> {
    Ok(output("launchctl", &["print", &launchd_target()])?.is_some())
}

fn launchd_file() -> Result<PathBuf> {
    Ok(home()?.join(format!("Library/LaunchAgents/{LAUNCHD_LABEL}.plist")))
}

fn systemd_dir() -> Result<PathBuf> {
    let config = match std::env::var_os("XDG_CONFIG_HOME") {
        Some(dir) if Path::new(&dir).is_absolute() => PathBuf::from(dir),
        _ => home()
            .context("no configuration directory")?
            .join(".config"),
    };
    Ok(config.join("systemd/user"))
}

fn systemd_file() -> Result<PathBuf> {
    Ok(systemd_dir()?.join(SYSTEMD_UNIT))
}

fn run<const N: usize>(command: [&str; N]) -> Step {
    Step::Run(command.map(str::to_owned).to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unusual_paths_survive_in_both_kinds_of_file() {
        let command = ["/a b/re$l%ay\"\\".to_owned(), "node".to_owned()];
        let line = r#"ExecStart="/a b/re$$l%%ay\"\\" "node""#;
        assert!(unit(&command).lines().any(|it| it == line));
        let command = ["/a&b/<relay>".to_owned()];
        assert!(plist(&command, "/log").contains("<string>/a&amp;b/&lt;relay&gt;</string>"));
    }
}

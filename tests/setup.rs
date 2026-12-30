//! `relay setup` against stand-ins for the harnesses, which log how they are run.

use std::{
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Command, Output, Stdio},
};

use serde_json::{Value, json};
use tempfile::TempDir;

struct Machine {
    dir: TempDir,
}

impl Machine {
    /// Has these programs, each a shell script that also logs its arguments.
    fn with(programs: &[(&str, &str)]) -> Self {
        let dir = TempDir::new().unwrap();
        let bin = dir.path().join("bin");
        std::fs::create_dir(&bin).unwrap();
        let machine = Self { dir };
        for (name, script) in programs {
            machine.add(name, script);
        }
        machine
    }

    fn add(&self, name: &str, script: &str) {
        let log = self.dir.path().join("log");
        let script = format!(
            "#!/bin/sh\necho \"{name} $*\" >> '{}'\n{script}\n",
            log.display()
        );
        let file = self.dir.path().join("bin").join(name);
        std::fs::write(&file, script).unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    fn setup(&self, args: &[&str]) -> Output {
        // Nothing listens there, and no service manager is on the PATH.
        let node = ["--url", "http://127.0.0.1:1", "setup"];
        self.relay(&[&node, args].concat())
    }

    fn relay(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_relay"))
            .env_clear()
            .env("HOME", self.dir.path())
            .env("PATH", self.dir.path().join("bin"))
            .args(args)
            .stdin(Stdio::null())
            .output()
            .unwrap()
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.dir.path().join("log")).unwrap_or_default()
    }

    fn pi_config(&self) -> std::path::PathBuf {
        self.dir.path().join(".pi/agent/mcp-events.json")
    }
}

fn said(output: &Output) -> String {
    let both = [&output.stdout[..], &output.stderr[..]].concat();
    String::from_utf8(both).unwrap()
}

fn json_of(path: &Path) -> Value {
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

const UNKNOWN: &str = "[ \"$2\" != get ]";
const KNOWN: &str = "[ \"$2\" = list ] && echo 'relay  stdio  enabled  relay mcp'; exit 0";
const RELAY: (&str, &str) = ("relay", "");

// @special: docs/interface/L1-interface#setup setup-own-commands
#[test]
fn it_uses_the_commands_of_the_harnesses_it_finds() {
    let machine = Machine::with(&[RELAY, ("claude", UNKNOWN), ("codex", UNKNOWN), ("agy", "")]);
    let output = machine.setup(&["--yes"]);
    assert!(output.status.success(), "{}", said(&output));
    let log = machine.log();
    for command in [
        "claude mcp add --scope user relay -- relay --url http://127.0.0.1:1 mcp",
        "codex mcp add relay -- relay --url http://127.0.0.1:1 mcp",
        "agy mcp add relay -- relay --url http://127.0.0.1:1 mcp",
    ] {
        assert!(log.contains(command), "{command}\n{log}");
    }
    assert!(said(&output).contains("No node answers at http://127.0.0.1:1"));
}

// @special: docs/interface/L1-interface#setup setup-asks
#[test]
fn it_shows_the_plan_and_changes_nothing_unasked() {
    let machine = Machine::with(&[RELAY, ("claude", UNKNOWN), ("pi", "")]);
    for (args, succeeds) in [(&["--print"][..], true), (&[], false)] {
        let output = machine.setup(args);
        assert_eq!(output.status.success(), succeeds, "{}", said(&output));
        assert!(said(&output).contains("claude mcp add"));
        assert!(said(&output).contains("mcp-events.json"));
    }
    assert!(!machine.log().contains(" add "), "{}", machine.log());
    assert!(!machine.log().contains(" install "), "{}", machine.log());
    assert!(!machine.pi_config().exists());
}

// @special: docs/interface/L1-interface#setup setup-existing
// @special: docs/interface/L1-interface#setup setup-remove
#[test]
fn it_leaves_an_existing_server_alone_until_told_to_remove_it() {
    let machine = Machine::with(&[RELAY, ("claude", KNOWN), ("codex", KNOWN), ("agy", KNOWN)]);
    let output = machine.setup(&["--yes"]);
    assert!(output.status.success());
    assert_eq!(said(&output).matches("leaving it alone").count(), 3);
    assert!(!machine.log().contains(" add "), "{}", machine.log());

    assert!(machine.setup(&["--remove", "--yes"]).status.success());
    for command in [
        "claude mcp remove --scope user relay\n",
        "codex mcp remove relay\n",
        "agy mcp remove relay\n",
    ] {
        assert!(machine.log().contains(command), "{}", machine.log());
    }
}

// @special: docs/interface/L1-interface#setup setup-pi
// @special: docs/interface/L1-interface#setup setup-no-secret
#[test]
fn pi_gets_the_events_extension_and_keeps_its_other_servers() {
    let machine = Machine::with(&[RELAY, ("pi", "")]);
    let path = machine.pi_config();
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let before = json!({"servers": {"other": {"url": "http://other"}}});
    std::fs::write(&path, before.to_string()).unwrap();
    let state = machine.dir.path().join(".local/state/relay");
    std::fs::create_dir_all(&state).unwrap();
    std::fs::write(state.join("token"), "the-secret").unwrap();

    assert!(machine.setup(&["pi", "--yes"]).status.success());
    assert!(machine.log().contains("pi install git:"));
    let config = json_of(&path);
    assert_eq!(config["servers"]["other"], before["servers"]["other"]);
    let relay = &config["servers"]["relay"];
    assert_eq!(relay["url"], "http://127.0.0.1:1/mcp");
    assert_eq!(relay["connectionHeader"], "Relay-Connection");
    let authorization = relay["headers"]["Authorization"].as_str().unwrap();
    assert!(authorization.starts_with("!echo Bearer $(cat "));
    assert!(authorization.contains(".local/state/relay/token"));
    assert!(!config.to_string().contains("the-secret"));

    assert!(said(&machine.setup(&["pi", "--yes"])).contains("leaving it alone"));
    assert!(machine.setup(&["pi", "--remove", "--yes"]).status.success());
    assert_eq!(json_of(&path), before);
}

// @special: docs/interface/L1-interface#setup setup-pi
#[test]
fn a_broken_pi_configuration_is_not_replaced() {
    let machine = Machine::with(&[RELAY, ("pi", "")]);
    let path = machine.pi_config();
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, "{broken").unwrap();
    let output = machine.setup(&["--yes"]);
    assert!(!output.status.success());
    assert!(
        said(&output).contains("is not valid JSON"),
        "{}",
        said(&output)
    );
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "{broken");
}

// @special: docs/interface/L1-interface#setup setup-asks
#[test]
fn without_a_known_harness_it_says_what_to_configure() {
    let output = Machine::with(&[RELAY]).setup(&[]);
    assert!(!output.status.success());
    assert!(said(&output).contains("runs `relay --url http://127.0.0.1:1 mcp`"));
}

/// A machine whose service manager really starts a node, and the arguments
/// that make it the node in question.
struct Serviced {
    machine: Machine,
    url: String,
    state: String,
}

impl Serviced {
    fn new() -> Self {
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = free.local_addr().unwrap().to_string();
        drop(free);
        let machine = Machine::with(&[RELAY]);
        let root = machine.dir.path().to_str().unwrap().to_owned();
        let state = format!("{root}/state");
        let relay = env!("CARGO_BIN_EXE_relay");
        // Both managers know a service only once it has been started.
        let script = format!(
            "case \"$*\" in
               print*) [ -e '{root}/pid' ] ;;
               bootstrap*|*' restart '*)
                 '{relay}' --state-dir '{state}' node --bind {address} >/dev/null 2>&1 &
                 echo $! > '{root}/pid' ;;
               bootout*|*' disable '*) kill \"$(/bin/cat '{root}/pid')\"; /bin/rm '{root}/pid' ;;
             esac"
        );
        machine.add(MANAGER, &script);
        Self {
            machine,
            url: format!("http://{address}"),
            state,
        }
    }

    fn setup(&self, args: &[&str]) -> Output {
        let node = ["--url", &self.url, "--state-dir", &self.state];
        self.machine.relay(&[&node, &["setup"][..], args].concat())
    }

    fn file(&self) -> std::path::PathBuf {
        self.machine.dir.path().join(if cfg!(target_os = "macos") {
            "Library/LaunchAgents/net.theor.relay.node.plist"
        } else {
            ".config/systemd/user/relay-node.service"
        })
    }
}

impl Drop for Serviced {
    fn drop(&mut self) {
        if let Ok(pid) = std::fs::read_to_string(self.machine.dir.path().join("pid")) {
            let _ = Command::new("kill").arg(pid.trim()).status();
        }
    }
}

const MANAGER: &str = if cfg!(target_os = "macos") {
    "launchctl"
} else {
    "systemctl"
};

// @special: docs/interface/L1-interface#setup setup-service
// @special: docs/interface/L1-interface#setup setup-remove
#[test]
fn it_has_a_node_run_as_a_service_and_takes_it_away_again() {
    let at = Serviced::new();
    at.machine.add("claude", UNKNOWN);
    let plan = at.setup(&["--print"]);
    assert!(plan.status.success(), "{}", said(&plan));
    assert!(said(&plan).contains(at.file().to_str().unwrap()));
    assert!(!at.file().exists());

    let output = at.setup(&["--yes"]);
    assert!(output.status.success(), "{}", said(&output));
    assert!(said(&output).contains("Node: running at"));
    let service = std::fs::read_to_string(at.file()).unwrap();
    let relay = at.machine.dir.path().join("bin/relay");
    for word in [
        relay.to_str().unwrap(),
        "node",
        "--bind",
        at.url.strip_prefix("http://").unwrap(),
        &at.state,
    ] {
        assert!(service.contains(word), "{word}\n{service}");
    }

    // The node answers now, so there is nothing left to do for it.
    assert!(!said(&at.setup(&["--print"])).contains("Node:"));
    // Disconnecting one harness leaves it to the others.
    assert!(!said(&at.setup(&["claude", "--remove", "--print"])).contains("Node:"));

    let output = at.setup(&["--remove", "--yes"]);
    assert!(output.status.success(), "{}", said(&output));
    assert!(!at.file().exists());
    assert!(Path::new(&at.state).join("token").exists());
    assert!(!said(&at.setup(&["--remove", "--print"])).contains("Node:"));
}

// @special: docs/interface/L1-interface#setup setup-service
#[test]
fn it_starts_no_node_when_told_not_to_or_when_it_is_elsewhere() {
    let at = Serviced::new();
    at.machine.add("claude", UNKNOWN);
    assert!(at.setup(&["--yes", "--no-service"]).status.success());
    let elsewhere = ["--url", "http://192.0.2.1:7421", "setup", "--yes"];
    let output = at.machine.relay(&elsewhere);
    assert!(
        said(&output).contains("No node answers"),
        "{}",
        said(&output)
    );
    assert!(!at.file().exists());
    assert!(!at.machine.log().contains(MANAGER), "{}", at.machine.log());
}

// @special: docs/interface/L1-interface#setup setup-service-restart
#[test]
fn a_node_of_another_release_is_restarted_only_if_it_is_a_known_service() {
    let at = Serviced::new();
    at.machine.add("claude", UNKNOWN);
    let old = std::net::TcpListener::bind(at.url.strip_prefix("http://").unwrap()).unwrap();
    std::thread::spawn(move || {
        for mut stream in old.incoming().flatten() {
            use std::io::{Read, Write};
            let _ = stream.read(&mut [0; 4096]);
            let _ = stream.write_all(
                b"HTTP/1.1 405 No\r\nrelay-release: 0.0.1\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
            );
        }
    });
    let output = at.setup(&["--print"]);
    assert!(
        said(&output).contains("runs relay 0.0.1"),
        "{}",
        said(&output)
    );
    assert!(!said(&output).contains("Node:"));

    std::fs::create_dir_all(at.file().parent().unwrap()).unwrap();
    std::fs::write(at.file(), "").unwrap();
    let output = said(&at.setup(&["--print"]));
    let restart = if cfg!(target_os = "macos") {
        "launchctl kickstart -k gui/"
    } else {
        "systemctl --user restart relay-node.service"
    };
    assert!(output.contains(restart), "{output}");
}

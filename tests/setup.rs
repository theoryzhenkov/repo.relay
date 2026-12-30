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
        for (name, script) in programs {
            let log = dir.path().join("log");
            let script = format!(
                "#!/bin/sh\necho \"{name} $*\" >> '{}'\n{script}\n",
                log.display()
            );
            let file = bin.join(name);
            std::fs::write(&file, script).unwrap();
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        Self { dir }
    }

    fn setup(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_relay"))
            .env_clear()
            .env("HOME", self.dir.path())
            .env("PATH", self.dir.path().join("bin"))
            // Nothing listens there.
            .args(["--url", "http://127.0.0.1:1", "setup"])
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

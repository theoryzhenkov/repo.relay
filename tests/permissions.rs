//! Who else on the machine can read what relay stores.

use std::{
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Child, Command, Stdio},
};

use serde_json::Value;
use tempfile::TempDir;

fn mode(path: &Path) -> u32 {
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

fn set_mode(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

fn relay(home: &Path) -> Command {
    let mut command = Command::new("/bin/sh");
    // The most open umask, so that only relay's own choices count.
    command
        .args(["-c", "umask 000; exec \"$0\" \"$@\""])
        .arg(env!("CARGO_BIN_EXE_relay"))
        .env_clear()
        .env("HOME", home);
    command
}

struct Server {
    child: Child,
    url: String,
}

impl Server {
    fn start(home: &Path, args: &[&str]) -> Self {
        use std::io::BufRead;
        let mut command = relay(home);
        command.args(args).args(["--bind", "127.0.0.1:0"]);
        let mut child = command.stderr(Stdio::piped()).spawn().unwrap();
        let mut line = String::new();
        let mut stderr = std::io::BufReader::new(child.stderr.take().unwrap());
        stderr.read_line(&mut line).unwrap();
        let url = line.split_whitespace().last().unwrap_or_default();
        let url = url.trim_end_matches("/mcp").to_owned();
        assert!(url.starts_with("http://"), "{line}");
        Self { child, url }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Every file in the directory is private, and these are among them.
fn assert_private(dir: &Path, expected: &[&str]) {
    for name in expected {
        assert!(dir.join(name).exists(), "{name}");
    }
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        assert_eq!(mode(&path), 0o600, "{}", path.display());
    }
}

const FILES: [&str; 4] = ["relay.db", "relay.db-wal", "relay.db-shm", "token"];

// spec: docs/security/L1-security#sec-files
#[test]
fn other_users_can_read_nothing_a_new_node_or_hub_stores() {
    let home = TempDir::new().unwrap();
    let state = home.path().join(".local/state");
    let hub = Server::start(home.path(), &["hub"]);
    let mut mint = relay(home.path());
    mint.args(["token", "mint", "--node", "--read", ".*", "--write", ".*"])
        .args(["--url", &hub.url, "--state-dir"])
        .arg(state.join("relay-hub"));
    let minted: Value = serde_json::from_slice(&mint.output().unwrap().stdout).unwrap();
    let credential = minted["credential"].as_str().unwrap();
    let node = ["node", "--hub", &hub.url, "--credential", credential];
    let node = Server::start(home.path(), &node);
    let joined = relay(home.path())
        .args(["join", "--url", &node.url])
        .output()
        .unwrap();
    assert!(joined.status.success());
    for name in ["relay", "relay-hub"] {
        assert_eq!(mode(&state.join(name)), 0o700, "{name}");
        assert_private(&state.join(name), &FILES);
    }
}

// spec: docs/security/L1-security#sec-files
#[test]
fn open_files_from_an_earlier_version_are_closed() {
    let home = TempDir::new().unwrap();
    let dir = home.path().join(".local/state/relay");
    let mut node = Server::start(home.path(), &["node"]);
    // Killed, so that the write-ahead log stays behind.
    node.child.kill().unwrap();
    node.child.wait().unwrap();
    std::fs::write(dir.join("hub.db"), "old").unwrap();
    std::fs::write(dir.join("hub.db-wal"), "old").unwrap();
    for entry in std::fs::read_dir(&dir).unwrap() {
        set_mode(&entry.unwrap().path(), 0o644);
    }
    set_mode(&dir, 0o755);
    let _node = Server::start(home.path(), &["node"]);
    assert_eq!(mode(&dir), 0o700);
    assert_private(&dir, &FILES);
    assert_private(&dir, &["hub-v0.2.db", "hub-v0.2.db-wal"]);
}

// spec: docs/security/L1-security#sec-files
#[test]
fn a_directory_the_operator_made_keeps_its_mode_but_its_files_are_private() {
    let home = TempDir::new().unwrap();
    let dir = home.path().join("shared");
    std::fs::create_dir(&dir).unwrap();
    set_mode(&dir, 0o755);
    let path = dir.to_str().unwrap();
    let _node = Server::start(home.path(), &["node", "--state-dir", path]);
    assert_eq!(mode(&dir), 0o755);
    assert_private(&dir, &FILES);

    let new = home.path().join("new");
    let path = new.to_str().unwrap();
    let _other = Server::start(home.path(), &["node", "--state-dir", path]);
    assert_eq!(mode(&new), 0o700);
    assert_private(&new, &FILES);
}

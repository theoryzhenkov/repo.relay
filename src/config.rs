use std::path::PathBuf;

pub const DEFAULT_HUB_PORT: u16 = 7420;
pub const DEFAULT_NODE_PORT: u16 = 7421;
pub const DEFAULT_WAIT_MS: u64 = 1500;
pub const MAX_WAIT_MS: u64 = 5000;
/// Peers not seen for longer than this are excluded from WORKSPACE_BUSY warnings.
pub const PEER_ACTIVE_TTL_SECS: i64 = 900;

/// Hub <-> node wire protocol version. Bump only on incompatible REST/WS changes.
pub const PROTOCOL_VERSION: u32 = 1;
/// Header nodes send so a hub can reject incompatible peers with a clear error.
pub const PROTOCOL_HEADER: &str = "x-relay-protocol";
/// Default retention window for messages and stale agents (0 disables pruning).
pub const DEFAULT_RETENTION_DAYS: i64 = 30;
/// How often the hub runs its retention sweep.
pub const RETENTION_SWEEP_SECS: u64 = 3600;

pub fn default_host_name() -> String {
    hostname::get()
        .ok()
        .and_then(|s| s.into_string().ok())
        .map(|s| s.split('.').next().unwrap_or(&s).to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "localhost".to_string())
}

pub fn default_db_path() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_STATE_HOME") {
        return PathBuf::from(xdg).join("relay").join("hub.db");
    }
    if let Ok(home) = std::env::var("HOME") {
        return PathBuf::from(home)
            .join(".local")
            .join("state")
            .join("relay")
            .join("hub.db");
    }
    PathBuf::from("./relay-hub.db")
}

pub fn default_node_state_path() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_STATE_HOME") {
        return PathBuf::from(xdg).join("relay").join("node-sessions.json");
    }
    if let Ok(home) = std::env::var("HOME") {
        return PathBuf::from(home)
            .join(".local")
            .join("state")
            .join("relay")
            .join("node-sessions.json");
    }
    PathBuf::from("./relay-node-sessions.json")
}

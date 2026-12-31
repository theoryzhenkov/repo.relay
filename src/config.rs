//! Limits and durations. Their values live only in `config/relay.default.toml`.

use std::{path::Path, time::Duration};

use anyhow::{Context, Result};
use serde::{Deserialize, Deserializer};

const DEFAULT: &str = include_str!("../config/relay.default.toml");

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub guide: Guide,
    pub sessions: Sessions,
    pub limits: Limits,
    pub holds: Holds,
    pub events: Events,
    pub jobs: Jobs,
    pub retention: Retention,
    pub node: Node,
    pub sync: Sync,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Guide {
    pub enabled: bool,
    pub file: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sessions {
    #[serde(deserialize_with = "duration")]
    pub inactive_after: Duration,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    pub handle_bytes: usize,
    pub summary_bytes: usize,
    pub refs: usize,
    pub meta_bytes: usize,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Holds {
    pub pattern_max_bytes: usize,
    pub pattern_max_dfa_bytes: usize,
    pub pattern_max_product_states: usize,
    pub context_max_bytes: usize,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Events {
    #[serde(deserialize_with = "duration")]
    pub check_interval: Duration,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Jobs {
    pub output_tail_bytes: usize,
    #[serde(deserialize_with = "duration")]
    pub publish_interval: Duration,
    #[serde(deserialize_with = "duration")]
    pub publish_timeout: Duration,
    #[serde(deserialize_with = "duration")]
    pub publish_retry: Duration,
    #[serde(deserialize_with = "duration")]
    pub kill_grace: Duration,
    #[serde(deserialize_with = "duration")]
    pub keep: Duration,
    pub keep_bytes: usize,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Retention {
    #[serde(deserialize_with = "duration")]
    pub window: Duration,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Node {
    #[serde(deserialize_with = "duration")]
    pub reconnect_backoff_max: Duration,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sync {
    #[serde(deserialize_with = "duration")]
    pub max_clock_skew: Duration,
    #[serde(deserialize_with = "duration")]
    pub max_silence: Duration,
    pub batch_bytes: usize,
}

fn duration<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
    let text = String::deserialize(deserializer)?;
    humantime::parse_duration(&text).map_err(serde::de::Error::custom)
}

impl Config {
    /// The shipped defaults, with the keys of the operator's file laid over them.
    pub fn load(operator_file: Option<&Path>) -> Result<Self> {
        let overrides = match operator_file {
            Some(path) => std::fs::read_to_string(path)
                .with_context(|| format!("cannot read config {}", path.display()))?,
            None => String::new(),
        };
        Self::with_overrides(&overrides)
    }

    pub fn with_overrides(overrides: &str) -> Result<Self> {
        let mut merged: toml::Table = DEFAULT.parse().context("invalid default config")?;
        overlay(&mut merged, overrides.parse().context("invalid config")?);
        merged.try_into().context("invalid config")
    }
}

fn overlay(base: &mut toml::Table, over: toml::Table) {
    for (key, value) in over {
        match (base.get_mut(&key), value) {
            (Some(toml::Value::Table(base)), toml::Value::Table(over)) => overlay(base, over),
            (_, value) => {
                base.insert(key, value);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // @special: docs/topology/L1-topology#config config-override
    #[test]
    fn operator_file_overrides_single_keys_and_unknown_keys_fail() {
        let shipped = Config::load(None).unwrap();
        let config = Config::with_overrides("[limits]\nsummary_bytes = 7").unwrap();
        assert_eq!(config.limits.summary_bytes, 7);
        assert_eq!(config.limits.handle_bytes, shipped.limits.handle_bytes);
        for unknown in ["[limits]\nsumary_bytes = 7", "[limit]\nx = 1", "x = 1"] {
            assert!(Config::with_overrides(unknown).is_err(), "{unknown}");
        }
    }

    // @special: docs/topology/L1-topology#config config-keys
    // @special: docs/topology/L1-topology#config config-shipped
    #[test]
    fn every_key_comes_from_the_shipped_file() {
        // Removing any key from the shipped file must break loading: there is
        // no second default in the code.
        let shipped: toml::Table = DEFAULT.parse().unwrap();
        for (section, keys) in &shipped {
            for key in keys.as_table().unwrap().keys() {
                let mut without = shipped.clone();
                without[section].as_table_mut().unwrap().remove(key);
                assert!(without.try_into::<Config>().is_err(), "{section}.{key}");
            }
        }
        for key in [
            "guide.enabled",
            "guide.file",
            "sessions.inactive_after",
            "limits.handle_bytes",
            "limits.summary_bytes",
            "limits.refs",
            "limits.meta_bytes",
            "holds.pattern_max_bytes",
            "holds.pattern_max_dfa_bytes",
            "holds.pattern_max_product_states",
            "holds.context_max_bytes",
            "jobs.output_tail_bytes",
            "jobs.publish_interval",
            "jobs.publish_timeout",
            "jobs.publish_retry",
            "jobs.kill_grace",
            "jobs.keep",
            "jobs.keep_bytes",
            "retention.window",
            "node.reconnect_backoff_max",
            "sync.max_clock_skew",
            "sync.max_silence",
            "sync.batch_bytes",
        ] {
            let (section, key) = key.split_once('.').unwrap();
            assert!(shipped[section].get(key).is_some(), "{section}.{key}");
        }
    }
}

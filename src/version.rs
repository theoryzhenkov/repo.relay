//! Which releases a node, its hub, and the command line are, and what each says
//! when they do not go together.

use axum::http::{HeaderMap, HeaderValue};

/// The version of the exchange between node and hub. It changes only when the
/// exchange does. v0.3, which names none, counts as 1.
pub const SYNC_VERSION: u32 = 3;
const UNNAMED_SYNC_VERSION: u32 = 1;

pub const RELEASE: &str = env!("CARGO_PKG_VERSION");

/// Names the release of whoever sends an exchange or answers any request.
pub const RELEASE_HEADER: &str = "relay-release";
/// Names the sync version, on both sides of an exchange.
pub const SYNC_HEADER: &str = "relay-sync-version";

/// What one side of an exchange says about itself.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Version {
    pub sync: u32,
    pub release: String,
}

impl Version {
    pub fn current() -> Self {
        Self {
            sync: SYNC_VERSION,
            release: RELEASE.to_owned(),
        }
    }

    /// The version a request or answer names, unless it names none.
    pub fn named(headers: &HeaderMap) -> Option<Self> {
        let text = |name| headers.get(name)?.to_str().ok();
        Some(Self {
            sync: text(SYNC_HEADER)?.parse().ok()?,
            release: text(RELEASE_HEADER)?.to_owned(),
        })
    }

    pub fn name_in(&self, headers: &mut HeaderMap) {
        headers.insert(SYNC_HEADER, self.sync.into());
        if let Ok(release) = HeaderValue::from_str(&self.release) {
            headers.insert(RELEASE_HEADER, release);
        }
    }
}

/// Whether two sides may exchange entries. `None` is a v0.3 side.
pub fn can_exchange(one: Option<&Version>, other: Option<&Version>) -> bool {
    sync_of(one) == sync_of(other)
}

fn sync_of(version: Option<&Version>) -> u32 {
    version.map_or(UNNAMED_SYNC_VERSION, |version| version.sync)
}

fn release_of(version: Option<&Version>) -> &str {
    version.map_or("0.3 or older", |version| &version.release)
}

/// A mismatch in the words of the node: in its log, in its results, and in the
/// refusal a v0.3 node logs. The side with the lower sync version is behind.
pub fn told_to_node(node: Option<&Version>, hub: Option<&Version>) -> String {
    let behind = match sync_of(node) < sync_of(hub) {
        true => "this node",
        false => "the hub",
    };
    format!(
        "version mismatch: this node runs relay {}, its hub {}; update relay on {behind}",
        release_of(node),
        release_of(hub),
    )
}

/// The same mismatch in the words of the hub's log. `id` is that of the node's
/// credential, unless the hub does not know it.
pub fn logged_by_hub(id: Option<&str>, node: Option<&Version>, hub: &Version) -> String {
    let behind = match sync_of(node) < hub.sync {
        true => "that node",
        false => "this hub",
    };
    let who = id.map_or_else(
        || "a node with an unknown credential".into(),
        |id| format!("node {id}"),
    );
    format!(
        "version mismatch: {who} runs relay {}, this hub {}; update relay on {behind}",
        release_of(node),
        hub.release,
    )
}

/// What the command line says about a node of another release. `node` is the
/// release the node named, if it named one.
pub fn warning_about_node(node: Option<&str>, command: &str) -> Option<String> {
    if node == Some(command) {
        return None;
    }
    let is_older = node.is_none_or(|node| numbers(node) < numbers(command));
    let advice = if is_older { "; restart the node" } else { "" };
    let node = node.unwrap_or("0.3 or older");
    Some(format!(
        "relay: the node runs relay {node}, this command {command}{advice}"
    ))
}

/// The numbers of a release, so that 0.10 comes after 0.9.
fn numbers(release: &str) -> Vec<u64> {
    let number = |part: &str| {
        let digits = part.split(|c: char| !c.is_ascii_digit()).next();
        digits.and_then(|digits| digits.parse().ok()).unwrap_or(0)
    };
    release.split('.').map(number).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn version(sync: u32, release: &str) -> Version {
        Version {
            sync,
            release: release.into(),
        }
    }

    // @special: docs/topology/L1-topology#versions version-refusal
    #[test]
    fn a_mismatch_names_both_releases_and_the_side_to_update() {
        let (old, new) = (version(2, "0.4.0"), version(3, "0.5.0"));
        assert_eq!(
            told_to_node(Some(&old), None),
            "version mismatch: this node runs relay 0.4.0, its hub 0.3 or older; \
             update relay on the hub"
        );
        assert_eq!(
            told_to_node(None, Some(&old)),
            "version mismatch: this node runs relay 0.3 or older, its hub 0.4.0; \
             update relay on this node"
        );
        assert!(told_to_node(Some(&old), Some(&new)).ends_with("on this node"));
        assert!(told_to_node(Some(&new), Some(&old)).ends_with("on the hub"));
        assert_eq!(
            logged_by_hub(Some("abc"), Some(&old), &new),
            "version mismatch: node abc runs relay 0.4.0, this hub 0.5.0; \
             update relay on that node"
        );
        assert!(logged_by_hub(Some("abc"), Some(&new), &old).ends_with("on this hub"));
        assert!(logged_by_hub(None, None, &new).contains("a node with an unknown credential"));
    }

    // @special: docs/topology/L1-topology#versions version-equal
    #[test]
    fn only_equal_sync_versions_exchange_whatever_the_releases() {
        let (one, other) = (version(2, "0.4.0"), version(2, "0.9.0"));
        assert!(can_exchange(Some(&one), Some(&other)));
        assert!(!can_exchange(Some(&one), Some(&version(3, "0.4.0"))));
        assert!(!can_exchange(Some(&one), None));
    }

    // @special: docs/interface/L1-interface#cli cli-version
    #[test]
    fn releases_are_compared_as_numbers() {
        let warning = |node| warning_about_node(node, "0.9.0");
        assert_eq!(warning(Some("0.9.0")), None);
        assert!(warning(None).unwrap().contains("0.3 or older"));
        for older in [None, Some("0.8.12"), Some("0.3")] {
            assert!(warning(older).unwrap().ends_with("restart the node"));
        }
        for newer in ["0.10.0", "1.0.0"] {
            let warning = warning(Some(newer)).unwrap();
            assert!(warning.contains(newer) && warning.contains("0.9.0"));
            assert!(!warning.contains("restart"), "{warning}");
        }
    }
}

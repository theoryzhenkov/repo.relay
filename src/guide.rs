//! The guide that `join` hands to agents: a file in the state directory that
//! the operator may edit. relay never interprets what it says.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use schemars::JsonSchema;
use serde::Serialize;

pub const SHIPPED: &str = include_str!("../config/guide.default.md");

/// The file agents are given, and the operator's to edit.
pub const FILE: &str = "guide.md";

/// The default last written, which tells an edited guide from an untouched one.
pub const DEFAULT_FILE: &str = "guide.default.md";

/// The operator's guide for agents, as `join` returns it.
#[derive(Debug, JsonSchema, Serialize)]
pub struct Guide {
    /// The guide up to its first second-level heading.
    pub basics: String,
    /// File on the node's machine with the whole guide.
    pub path: String,
    /// Its first paragraph, which the server instructions open with.
    #[serde(skip)]
    pub opening: String,
}

/// The file the operator named to give agents instead of [`FILE`], if any.
pub fn named(file: &str) -> Result<Option<PathBuf>> {
    if file.is_empty() {
        return Ok(None);
    }
    let path = match file.strip_prefix("~/") {
        Some(rest) => {
            let home = std::env::var_os("HOME");
            Path::new(&home.context("guide.file starts with `~/`, but HOME is not set")?).join(rest)
        }
        None => PathBuf::from(file),
    };
    ensure!(
        path.is_absolute(),
        "guide.file must be an absolute path or start with `~/`, not `{file}`"
    );
    Ok(Some(path))
}

/// Writes the shipped guide into the state directory, unless the operator has
/// edited the one there. Returns its absolute path.
pub fn install(state_dir: &Path) -> Result<PathBuf> {
    let state_dir = state_dir
        .canonicalize()
        .with_context(|| format!("cannot find {}", state_dir.display()))?;
    let (guide, default) = (state_dir.join(FILE), state_dir.join(DEFAULT_FILE));
    let untouched =
        !guide.exists() || (default.exists() && std::fs::read(&guide)? == std::fs::read(&default)?);
    for (path, stale) in [(&guide, untouched), (&default, true)] {
        if stale {
            crate::node::replace_private(path, SHIPPED)
                .with_context(|| format!("cannot write {}", path.display()))?;
        }
    }
    Ok(guide)
}

/// Reads the guide anew, so that edits need no restart. An empty one is none,
/// and one that cannot be read must not keep an agent from joining.
pub fn read(path: &Path) -> Option<Guide> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) => {
            tracing::warn!(%error, "cannot read the guide {}", path.display());
            return None;
        }
    };
    let basics = basics(&text);
    (!basics.is_empty()).then(|| Guide {
        basics: basics.to_owned(),
        path: path.display().to_string(),
        opening: opening(basics).to_owned(),
    })
}

fn basics(text: &str) -> &str {
    let end = text.find("\n## ");
    text[..end.unwrap_or(text.len())].trim()
}

/// The first paragraph that is not a heading.
fn opening(basics: &str) -> &str {
    let mut paragraphs = basics.split("\n\n").map(str::trim);
    paragraphs
        .find(|paragraph| !paragraph.is_empty() && !paragraph.starts_with('#'))
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn basics_end_at_the_first_second_level_heading() {
        for (text, expected) in [
            ("# A\nb\n### c\n\n## D\ne", "# A\nb\n### c"),
            ("## A\nb\n## C\nd", "## A\nb"),
            ("only text\n", "only text"),
            (" \n", ""),
        ] {
            assert_eq!(basics(text), expected);
        }
        for (text, expected) in [("# A\n\nb\nc\n\nd", "b\nc"), ("b\n\nc", "b"), ("# A", "")] {
            assert_eq!(opening(text), expected);
        }
        assert!(basics(SHIPPED).len() < SHIPPED.len() / 2);
    }
}

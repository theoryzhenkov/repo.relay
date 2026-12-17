use crate::model::WorkspaceInfo;
use std::path::{Path, PathBuf};
use tokio::process::Command;

/// Strictly read-only inspection of `cwd` for `jj` and `git` metadata.
/// Never mutates workspaces, bookmarks, or working copy state.
pub async fn inspect_workspace(cwd: &str, host: &str) -> WorkspaceInfo {
    let canonical_cwd = canonicalize_or_keep(cwd);
    let cwd_str = canonical_cwd.to_string_lossy().to_string();

    // 1. Try Jujutsu (read-only: --ignore-working-copy ensures jj does NOT snapshot/mutate).
    let jj_root = run_readonly("jj", &["--ignore-working-copy", "root"], &canonical_cwd).await;
    let (workspace_root, workspace_name, bookmark) = if let Some(root) = jj_root {
        let root_path = canonicalize_or_keep(&root);
        let root_str = root_path.to_string_lossy().to_string();
        let ws_name = detect_jj_workspace_name(&root_path).await;
        let bm = run_readonly(
            "jj",
            &[
                "--ignore-working-copy",
                "log",
                "-r",
                "@",
                "--no-graph",
                "-T",
                "bookmarks",
            ],
            &root_path,
        )
        .await
        .filter(|s| !s.is_empty());
        (root_str, ws_name, bm)
    } else if let Some(git_root) =
        run_readonly("git", &["rev-parse", "--show-toplevel"], &canonical_cwd).await
    {
        let root_path = canonicalize_or_keep(&git_root);
        let root_str = root_path.to_string_lossy().to_string();
        let branch = run_readonly("git", &["rev-parse", "--abbrev-ref", "HEAD"], &root_path).await;
        (root_str, None, branch)
    } else {
        (cwd_str.clone(), None, None)
    };

    // 2. Determine canonical repo_id (prefer normalized Git remote so multi-host matches!).
    let repo_id = detect_repo_id(Path::new(&workspace_root)).await;

    WorkspaceInfo {
        host: host.to_string(),
        repo_id,
        workspace_root,
        workspace_name,
        bookmark,
        cwd: cwd_str,
    }
}

async fn detect_jj_workspace_name(root: &Path) -> Option<String> {
    // `jj workspace list` outputs lines like: `default: abcdef ...` or `worker-1: ...`
    // Using template `if(self.target().current_working_copy(), name)` finds the active workspace name cleanly.
    if let Some(out) = run_readonly(
        "jj",
        &[
            "--ignore-working-copy",
            "log",
            "-r",
            "@",
            "--no-graph",
            "-T",
            "working_copies",
        ],
        root,
    )
    .await
    {
        let trimmed = out.trim();
        if !trimmed.is_empty() {
            // Usually e.g. "default@" or "worker-1@"
            return Some(
                trimmed
                    .split_whitespace()
                    .next()
                    .unwrap_or(trimmed)
                    .to_string(),
            );
        }
    }
    None
}

async fn detect_repo_id(root: &Path) -> String {
    if let Some(remote) = run_readonly("git", &["remote", "get-url", "origin"], root).await {
        return normalize_git_remote(&remote);
    }
    // Fallback for local-only git repos with worktrees: use git-common-dir
    if let Some(common_dir) = run_readonly("git", &["rev-parse", "--git-common-dir"], root).await {
        let common_path = if Path::new(&common_dir).is_absolute() {
            PathBuf::from(&common_dir)
        } else {
            root.join(&common_dir)
        };
        let canon = canonicalize_or_keep(&common_path.to_string_lossy());
        return format!("local:{}", canon.to_string_lossy());
    }
    format!("dir:{}", root.to_string_lossy())
}

pub fn normalize_git_remote(raw: &str) -> String {
    let s = raw.trim().trim_end_matches(".git").trim_end_matches('/');
    // Handle SCP-style: git@github.com:owner/repo -> github.com/owner/repo
    if let Some(rest) = s.strip_prefix("git@")
        && let Some((host, path)) = rest.split_once(':')
    {
        return format!("{}/{}", host.to_lowercase(), path.trim_start_matches('/'));
    }
    // Handle ssh://git@host/path or https://host/path
    for scheme in ["https://", "http://", "ssh://", "git://"] {
        if let Some(rest) = s.strip_prefix(scheme) {
            let without_user = rest.split_once('@').map(|(_, r)| r).unwrap_or(rest);
            return without_user.to_string();
        }
    }
    s.to_string()
}

fn canonicalize_or_keep(p: &str) -> PathBuf {
    std::fs::canonicalize(p).unwrap_or_else(|_| PathBuf::from(p))
}

async fn run_readonly(program: &str, args: &[&str], cwd: &Path) -> Option<String> {
    let output = Command::new(program)
        .args(args)
        .current_dir(cwd)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .output()
        .await
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if text.is_empty() { None } else { Some(text) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_git_remotes_across_protocols() {
        assert_eq!(
            normalize_git_remote("git@github.com:theoryzhenkov/repo.atlas.git"),
            "github.com/theoryzhenkov/repo.atlas"
        );
        assert_eq!(
            normalize_git_remote("https://github.com/theoryzhenkov/repo.atlas.git"),
            "github.com/theoryzhenkov/repo.atlas"
        );
        assert_eq!(
            normalize_git_remote("ssh://git@github.com/theoryzhenkov/repo.atlas/"),
            "github.com/theoryzhenkov/repo.atlas"
        );
    }
}

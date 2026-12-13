//! Stage the previous turn's snapshot paths on the next root prompt.
//! Resolve server paths against the local worktree only at staging time.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

pub const STAGING_ATTEMPTS: usize = 3;
pub const STAGING_RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(500);

#[derive(Default)]
pub struct GitAddState {
    pending: HashSet<String>,
}

impl GitAddState {
    pub fn add(&mut self, rel: impl Into<String>) {
        self.pending.insert(rel.into());
    }

    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    pub fn pending(&self) -> &HashSet<String> {
        &self.pending
    }

    pub fn take(&mut self) -> HashSet<String> {
        std::mem::take(&mut self.pending)
    }

    pub fn restore(&mut self, paths: &HashSet<String>) {
        self.pending.extend(paths.iter().cloned());
    }
}

pub fn is_inside(dir: &Path, abs: &Path) -> bool {
    abs.starts_with(dir)
}

pub fn resolve_worktree(top: &Path, p: &str) -> Option<PathBuf> {
    if p.is_empty() {
        return None;
    }
    let raw = if Path::new(p).is_absolute() {
        PathBuf::from(p)
    } else {
        top.join(p)
    };
    let abs = normalize(&raw);
    is_inside(top, &abs).then_some(abs)
}

fn normalize(path: &Path) -> PathBuf {
    use std::path::Component;
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StagingOutcome {
    Staged,
    PrecheckFailed,
    Failed,
}

fn worktree_top(cwd: &Path) -> Option<PathBuf> {
    std::process::Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(["rev-parse", "--show-toplevel"])
        .output()
        .ok()
        .filter(|out| out.status.success())
        .and_then(|out| {
            let top = String::from_utf8_lossy(&out.stdout).trim().to_string();
            (!top.is_empty()).then(|| PathBuf::from(top))
        })
}

pub async fn stage_paths(cwd: &Path, files: &HashSet<String>) -> StagingOutcome {
    stage_paths_with_retry_delay(cwd, files, STAGING_RETRY_DELAY).await
}

async fn stage_paths_with_retry_delay(
    cwd: &Path,
    files: &HashSet<String>,
    retry_delay: std::time::Duration,
) -> StagingOutcome {
    let Some(top) = worktree_top(cwd) else {
        tracing::warn!(cwd = %cwd.display(), "zed-git-add: pre-check failed — cwd is not inside a git work tree");
        return StagingOutcome::PrecheckFailed;
    };
    let mut resolved: Vec<PathBuf> = Vec::with_capacity(files.len());
    let mut missing = HashSet::new();
    let mut skipped: Vec<String> = Vec::new();
    for f in files {
        match resolve_worktree(&top, f) {
            Some(abs) if is_inside(cwd, &abs) => {
                match std::fs::symlink_metadata(&abs) {
                    Ok(meta) if meta.is_dir() => {
                        skipped.push(format!("{} (is a directory)", abs.display()));
                    }
                    Ok(_) => resolved.push(abs),
                    Err(_) => {
                        missing.insert(abs.clone());
                        resolved.push(abs);
                    }
                }
            }
            Some(abs) => skipped.push(format!("{} (outside the session directory)", abs.display())),
            None => skipped.push(format!("{f:?} (unresolvable / outside the worktree top)")),
        }
    }
    if !missing.is_empty() {
        let tracked = std::process::Command::new("git")
            .arg("-C")
            .arg(&top)
            .args(["--literal-pathspecs", "ls-files", "-z", "--"])
            .args(&missing)
            .output();
        if let Ok(out) = tracked
            && out.status.success()
        {
            for path in out.stdout.split(|&byte| byte == 0) {
                if let Ok(name) = std::str::from_utf8(path) {
                    missing.remove(&top.join(name));
                }
            }
        }
        for path in missing {
            skipped.push(format!(
                "{} (missing locally, not confirmed tracked)",
                path.display()
            ));
        }
    }
    if !skipped.is_empty() {
        tracing::warn!(
            cwd = %cwd.display(),
            skipped = ?skipped,
            "zed-git-add: pre-check rejected path(s); NOTHING staged, retaining"
        );
        return StagingOutcome::PrecheckFailed;
    }
    for attempt in 1..=STAGING_ATTEMPTS {
        let run = std::process::Command::new("git")
            .arg("-C")
            .arg(cwd)
            .arg("--literal-pathspecs")
            .arg("add")
            .arg("--")
            .args(&resolved)
            .output();
        match run {
            Ok(out) if out.status.success() => return StagingOutcome::Staged,
            Ok(out) => {
                tracing::warn!(
                    cwd = %cwd.display(),
                    attempt,
                    stderr = %String::from_utf8_lossy(&out.stderr).trim(),
                    "zed-git-add: git add failed, retrying"
                );
            }
            Err(e) => {
                tracing::warn!(cwd = %cwd.display(), attempt, error = %e, "zed-git-add: git add could not be spawned, retrying");
            }
        }
        if attempt < STAGING_ATTEMPTS {
            tokio::time::sleep(retry_delay).await;
        }
    }
    StagingOutcome::Failed
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn scaffold(repo: bool) -> (tempdir_guard::TempDir, PathBuf) {
        let dir = tempdir_guard::TempDir::new("zed-git-add-test");
        if repo {
            let out = std::process::Command::new("git")
                .arg("init")
                .arg("-q")
                .arg(&dir.path)
                .output()
                .expect("git init runs in tests");
            assert!(out.status.success(), "git init failed");
        }
        let path = dir.path.clone();
        (dir, path)
    }

    #[test]
    fn resolve_worktree_resolves_relative_and_rejects_escapes() {
        let top = std::path::Path::new("/proj");
        assert_eq!(
            resolve_worktree(top, "notes.txt"),
            Some(PathBuf::from("/proj/notes.txt"))
        );
        assert_eq!(
            resolve_worktree(top, "sub/a.txt"),
            Some(PathBuf::from("/proj/sub/a.txt"))
        );
        assert_eq!(resolve_worktree(top, "../evil.txt"), None);
        assert_eq!(resolve_worktree(top, "/etc/passwd"), None);
        assert_eq!(resolve_worktree(top, "/proj/../proj2/evil.txt"), None);
        assert_eq!(
            resolve_worktree(top, "proj/../notes.txt"),
            Some(PathBuf::from("/proj/notes.txt"))
        );
        assert_eq!(resolve_worktree(top, ""), None);
    }

    #[tokio::test]
    async fn staging_resolves_raw_relative_paths_against_worktree_top() {
        let (_guard, repo) = scaffold(true);
        let sub = repo.join("sub");
        std::fs::create_dir(&sub).unwrap();
        std::fs::write(sub.join("a.txt"), "hello").unwrap();
        let mut state = GitAddState::default();
        state.add("sub/a.txt");
        let outcome = stage_paths(&sub, state.pending()).await;
        assert_eq!(outcome, StagingOutcome::Staged);
        assert_eq!(staged_files(&repo), vec!["sub/a.txt"]);
    }

    #[tokio::test]
    async fn staging_removes_deleted_tracked_files_and_adds_new_files_together() {
        let (_guard, repo) = scaffold(true);
        std::fs::write(repo.join("old.rs"), "old").unwrap();
        let mut state = GitAddState::default();
        state.add("old.rs");
        assert_eq!(
            stage_paths(&repo, state.pending()).await,
            StagingOutcome::Staged
        );
        assert_eq!(staged_files(&repo), vec!["old.rs"]);

        std::fs::remove_file(repo.join("old.rs")).unwrap();
        std::fs::write(repo.join("new.rs"), "new").unwrap();
        state.add("new.rs");
        assert_eq!(
            stage_paths(&repo, state.pending()).await,
            StagingOutcome::Staged
        );
        assert_eq!(staged_files(&repo), vec!["new.rs"]);
    }

    #[tokio::test]
    async fn staging_leaves_unrelated_files_unstaged() {
        let (_guard, repo) = scaffold(true);
        std::fs::write(repo.join("a[1].txt"), "hello").unwrap();
        std::fs::write(repo.join("a1.txt"), "user manual edit").unwrap();
        let mut state = GitAddState::default();
        state.add("a[1].txt");
        let outcome = stage_paths(&repo, state.pending()).await;
        assert_eq!(outcome, StagingOutcome::Staged);
        assert_eq!(staged_files(&repo), vec!["a[1].txt"]);
    }

    #[tokio::test]
    async fn precheck_rejects_non_worktrees_and_missing_paths() {
        let (_guard_dir, nonrepo) = scaffold(false);
        let mut state = GitAddState::default();
        state.add("no-such.txt");
        let outcome = stage_paths(&nonrepo, state.pending()).await;
        assert_eq!(outcome, StagingOutcome::PrecheckFailed);

        let (_guard_repo, repo) = scaffold(true);
        let mut state2 = GitAddState::default();
        state2.add("never-created.txt");
        let outcome = stage_paths(&repo, state2.pending()).await;
        assert_eq!(outcome, StagingOutcome::PrecheckFailed);

        let (_guard_repo2, repo2) = scaffold(true);
        std::fs::write(repo2.join("sibling.txt"), "x").unwrap();
        let sub = repo2.join("sub");
        std::fs::create_dir(&sub).unwrap();
        let mut state3 = GitAddState::default();
        state3.add("sibling.txt");
        let outcome = stage_paths(&sub, state3.pending()).await;
        assert_eq!(outcome, StagingOutcome::PrecheckFailed);
    }

    #[tokio::test]
    async fn precheck_rejects_paths_that_are_directories() {
        let (_guard, repo) = scaffold(true);
        std::fs::create_dir(repo.join("foo")).unwrap();
        std::fs::write(repo.join("foo/inner.txt"), "unrelated").unwrap();
        let mut state = GitAddState::default();
        state.add("foo");
        assert_eq!(
            stage_paths(&repo, state.pending()).await,
            StagingOutcome::PrecheckFailed
        );
        assert!(
            staged_files(&repo).is_empty(),
            "directory replacement must not pull in unrelated files"
        );
    }

    #[tokio::test]
    async fn precheck_rejects_worktree_dot_path() {
        let (_guard, repo) = scaffold(true);
        std::fs::write(repo.join("a.txt"), "hello").unwrap();
        let mut state = GitAddState::default();
        state.add(".");
        assert_eq!(
            stage_paths(&repo, state.pending()).await,
            StagingOutcome::PrecheckFailed
        );
        assert!(staged_files(&repo).is_empty());
    }

    #[tokio::test]
    async fn precheck_stages_symlink_itself_not_its_target_contents() {
        let (_guard, repo) = scaffold(true);
        std::fs::create_dir(repo.join("target")).unwrap();
        std::fs::write(repo.join("target/inner.txt"), "unrelated").unwrap();
        #[cfg(unix)]
        let created = std::os::unix::fs::symlink("target", repo.join("link")).is_ok();
        #[cfg(windows)]
        let created = std::os::windows::fs::symlink_dir("target", repo.join("link")).is_ok();
        if !created {
            // Creating symlinks needs privileges (Windows without Developer Mode); skip rather than fail.
            return;
        }
        let mut state = GitAddState::default();
        state.add("link");
        assert_eq!(
            stage_paths(&repo, state.pending()).await,
            StagingOutcome::Staged
        );
        assert_eq!(staged_files(&repo), vec!["link"]);
    }

    #[tokio::test]
    async fn git_add_failure_retries_and_then_recovers() {
        let (_guard, repo) = scaffold(true);
        std::fs::write(repo.join("a.txt"), "hello").unwrap();
        let mut state = GitAddState::default();
        state.add("a.txt");
        std::fs::write(repo.join(".git/index.lock"), "held by another process").unwrap();
        let retry_delay = std::time::Duration::from_millis(10);
        let started = std::time::Instant::now();
        let outcome = stage_paths_with_retry_delay(&repo, state.pending(), retry_delay).await;
        assert_eq!(outcome, StagingOutcome::Failed);
        assert!(
            started.elapsed() >= retry_delay * (STAGING_ATTEMPTS as u32 - 1),
            "retried with the configured delay"
        );
        std::fs::remove_file(repo.join(".git/index.lock")).unwrap();
        let outcome = stage_paths(&repo, state.pending()).await;
        assert_eq!(outcome, StagingOutcome::Staged);
    }

    pub(crate) fn staged_files(repo: &Path) -> Vec<String> {
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(repo)
            .args([
                "-c",
                "diff.renames=false",
                "diff",
                "--cached",
                "--name-only",
            ])
            .output()
            .expect("git diff runs in tests");
        assert!(out.status.success());
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .map(str::to_string)
            .collect()
    }
}

#[cfg(test)]
pub(crate) mod tempdir_guard {
    use std::path::PathBuf;

    pub struct TempDir {
        pub path: PathBuf,
    }

    impl TempDir {
        pub fn new(prefix: &str) -> Self {
            let base = std::env::temp_dir();
            let unique = format!(
                "{prefix}-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_nanos())
                    .unwrap_or(0)
            );
            let path = base.join(unique);
            std::fs::create_dir_all(&path).expect("create temp dir");
            TempDir { path }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}

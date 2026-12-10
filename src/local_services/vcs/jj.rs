//! Worktrees as colocated Jujutsu workspaces.
//!
//! In a colocated jj repository (`.jj` beside `.git`), a worktree made with
//! `jj workspace add --colocate` is also a git worktree. jj then tracks it as a
//! workspace, and everything else keeps running git inside it. Only creating
//! and forgetting the workspace goes through jj. Any jj failure leaves the
//! caller on the plain git path.
use std::path::{Path, PathBuf};
use std::process::{Output, Stdio};

/// `jj workspace add --colocate` registers a git worktree from this version on.
const MIN_VERSION: (u32, u32, u32) = (0, 46, 0);

// The git refs jj imports at the start of every command can otherwise abandon
// commits the user still wants.
const BASE_ARGS: [&str; 4] = [
    "--no-pager",
    "--color=never",
    "--config",
    "git.abandon-unreachable-commits=false",
];

const WORKSPACE_LIST_TEMPLATE: &str = r#"name ++ "\t" ++ root ++ "\n""#;

fn parse_version(output: &str) -> Option<(u32, u32, u32)> {
    let version = output.split_whitespace().nth(1)?;
    let mut parts = version
        .split(|c: char| !c.is_ascii_digit())
        .map(str::parse::<u32>);
    Some((
        parts.next()?.ok()?,
        parts.next()?.ok()?,
        parts.next()?.ok()?,
    ))
}

/// Workspaces from `jj workspace list` rendered with [`WORKSPACE_LIST_TEMPLATE`].
/// A workspace jj cannot locate renders an empty root and is skipped.
fn parse_workspace_list(output: &str) -> Vec<(String, PathBuf)> {
    output
        .lines()
        .filter_map(|line| line.split_once('\t'))
        .filter(|(name, root)| !name.is_empty() && !root.is_empty())
        .map(|(name, root)| (name.to_owned(), PathBuf::from(root)))
        .collect()
}

/// The root of the colocated jj repository whose git common dir is `common`.
pub(crate) fn colocated_root(common: &Path) -> Option<PathBuf> {
    let root = common
        .file_name()
        .is_some_and(|name| name == ".git")
        .then(|| common.parent())??;
    root.join(".jj").is_dir().then(|| root.to_path_buf())
}

// jj reports canonical roots. Resolve the parent, which still exists after the
// workspace folder itself was removed, so a symlinked worktrees folder matches.
fn canonical(path: &Path) -> PathBuf {
    match (path.parent(), path.file_name()) {
        (Some(parent), Some(name)) => parent
            .canonicalize()
            .map_or_else(|_| path.to_path_buf(), |parent| parent.join(name)),
        _ => path.to_path_buf(),
    }
}

fn run(cwd: &Path, args: &[&str]) -> std::io::Result<Output> {
    crate::login_shell::command("jj")
        .current_dir(cwd)
        .args(BASE_ARGS)
        .args(args)
        .stdin(Stdio::null())
        .output()
}

fn checked(cwd: &Path, args: &[&str]) -> Result<String, String> {
    let out = run(cwd, args).map_err(|e| format!("jj could not start: {e}"))?;
    if out.status.success() {
        return Ok(String::from_utf8_lossy(&out.stdout).into_owned());
    }
    // jj states the problem on its first `Error:` line.
    let stderr = String::from_utf8_lossy(&out.stderr);
    let line = stderr
        .lines()
        .find(|l| l.starts_with("Error:"))
        .or_else(|| stderr.lines().find(|l| !l.trim().is_empty()))
        .unwrap_or("jj exited with an error");
    Err(format!(
        "jj {}: {line}",
        args[..2.min(args.len())].join(" ")
    ))
}

/// Whether the installed jj can create colocated workspaces.
fn supported(root: &Path) -> bool {
    checked(root, &["--version"])
        .ok()
        .and_then(|out| parse_version(&out))
        .is_some_and(|version| version >= MIN_VERSION)
}

fn list(root: &Path) -> Result<Vec<(String, PathBuf)>, String> {
    checked(
        root,
        &[
            "--ignore-working-copy",
            "workspace",
            "list",
            "-T",
            WORKSPACE_LIST_TEMPLATE,
        ],
    )
    .map(|out| parse_workspace_list(&out))
}

fn forget(root: &Path, name: &str) -> Result<(), String> {
    checked(
        root,
        &["--ignore-working-copy", "workspace", "forget", "--", name],
    )
    .map(drop)
}

/// Forgets the jj workspace rooted at `path`, if the repository has one. Git
/// removes the folder first, so its dirty-tree checks still apply.
pub(crate) fn forget_at(root: &Path, path: &Path) -> Result<(), String> {
    let target = canonical(path);
    match list(root)?
        .into_iter()
        .find(|(_, r)| canonical(r) == target)
    {
        Some((name, _)) => forget(root, &name),
        None => Ok(()),
    }
}

/// Adds a colocated workspace at `path` checked out at `commit`, named after
/// the folder. Returns `Ok(false)` when this repository should use plain git
/// (no colocated jj, or a jj too old for colocated workspaces).
pub(crate) fn add(common: &Path, path: &Path, commit: &str) -> Result<bool, String> {
    let Some(root) = colocated_root(common) else {
        return Ok(false);
    };
    if !supported(&root) {
        return Ok(false);
    }
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or("the worktree path has no folder name")?;
    // A workspace of this name whose folder is gone, such as one removed with
    // plain `git worktree remove`, would block recreating it.
    let target = canonical(path);
    if !path.exists()
        && list(&root)?
            .iter()
            .any(|(n, r)| n == name && canonical(r) == target)
    {
        forget(&root, name)?;
    }
    // Unlike `git worktree add`, jj does not create missing parent folders.
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("could not create the worktree folder: {e}"))?;
    }
    let path = path.to_str().ok_or("the worktree path is not UTF-8")?;
    checked(
        &root,
        &[
            "workspace",
            "add",
            "--colocate",
            "--name",
            name,
            "--sparse-patterns",
            "full",
            "-r",
            commit,
            "--",
            path,
        ],
    )?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::super::worktree::{create, WorktreeSettings};
    use super::*;

    #[test]
    fn reads_the_version_from_jj_version() {
        assert_eq!(parse_version("jj 0.46.0\n"), Some((0, 46, 0)));
        assert_eq!(
            parse_version("jj 0.48.0-7c41378fabc3603d72c4b77fc3ab77cc0aab1412\n"),
            Some((0, 48, 0))
        );
        assert_eq!(parse_version("command not found"), None);
    }

    #[test]
    fn minimum_version_orders_numerically() {
        assert!((0, 45, 9) < MIN_VERSION);
        assert!((0, 100, 0) >= MIN_VERSION);
        assert!((1, 0, 0) >= MIN_VERSION);
    }

    #[test]
    fn lists_named_workspaces_and_skips_unlocated_ones() {
        assert_eq!(
            parse_workspace_list("default\t/repo\nt3-abc\t/wt/t3-abc\nlost\t\n"),
            vec![
                ("default".to_owned(), PathBuf::from("/repo")),
                ("t3-abc".to_owned(), PathBuf::from("/wt/t3-abc")),
            ]
        );
    }

    fn git(cwd: &Path, args: &[&str]) -> String {
        let out = std::process::Command::new("git")
            .current_dir(cwd)
            .args(["-c", "user.name=Test", "-c", "user.email=test@example.test"])
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    fn workspace_names(root: &Path) -> Vec<String> {
        list(root)
            .unwrap()
            .into_iter()
            .map(|(name, _)| name)
            .collect()
    }

    /// A colocated repository with one commit, or None when no supported jj is installed.
    fn colocated_repo(temp: &Path) -> Option<(PathBuf, PathBuf)> {
        let repo = temp.join("repo");
        std::fs::create_dir(&repo).unwrap();
        git(&repo, &["init", "-q"]);
        std::fs::write(repo.join("README.md"), "# test\n").unwrap();
        git(&repo, &["add", "."]);
        git(&repo, &["commit", "-qm", "initial"]);
        if !supported(&repo) {
            return None;
        }
        checked(&repo, &["git", "init", "--colocate"]).unwrap();
        let common = repo.join(".git").canonicalize().unwrap();
        Some((repo, common))
    }

    #[tokio::test]
    async fn worktrees_in_a_colocated_repo_are_jj_workspaces_until_removed() {
        let temp = tempfile::tempdir().unwrap();
        let Some((repo, common)) = colocated_repo(temp.path()) else {
            eprintln!("skipped: jj {MIN_VERSION:?} or newer is not installed");
            return;
        };
        let cwd = repo.to_str().unwrap();
        let path = temp.path().join("worktrees").join("t3-feature");
        let path_str = path.to_str().unwrap();

        create(
            cwd,
            "HEAD",
            Some("t3/feature"),
            path_str,
            &common,
            WorktreeSettings::default(),
        )
        .await
        .unwrap();

        assert_eq!(git(&path, &["branch", "--show-current"]), "t3/feature");
        assert!(git(&repo, &["worktree", "list"]).contains("t3-feature"));
        assert!(workspace_names(&repo).contains(&"t3-feature".to_owned()));

        // Git commits in the workspace land on the branch jj sees.
        std::fs::write(path.join("agent.txt"), "work\n").unwrap();
        git(&path, &["add", "agent.txt"]);
        git(&path, &["commit", "-qm", "agent work"]);
        let described = checked(
            &repo,
            &[
                "log",
                "--no-graph",
                "-r",
                "t3/feature",
                "-T",
                "description.first_line()",
            ],
        )
        .unwrap();
        assert_eq!(described.trim(), "agent work");

        super::super::removal::remove(cwd, path_str, false)
            .await
            .unwrap();

        assert!(!path.exists());
        assert!(!git(&repo, &["worktree", "list"]).contains("t3-feature"));
        assert!(!workspace_names(&repo).contains(&"t3-feature".to_owned()));
    }

    #[tokio::test]
    async fn recreates_a_workspace_that_git_removed_behind_jjs_back() {
        let temp = tempfile::tempdir().unwrap();
        let Some((repo, common)) = colocated_repo(temp.path()) else {
            eprintln!("skipped: jj {MIN_VERSION:?} or newer is not installed");
            return;
        };
        let cwd = repo.to_str().unwrap();
        let path = temp.path().join("worktrees").join("t3-resume");
        let path_str = path.to_str().unwrap();
        create(
            cwd,
            "HEAD",
            Some("t3/resume"),
            path_str,
            &common,
            WorktreeSettings::default(),
        )
        .await
        .unwrap();
        // Users and older cleanup remove worktrees with plain git.
        git(&repo, &["worktree", "remove", path_str]);
        assert!(workspace_names(&repo).contains(&"t3-resume".to_owned()));

        create(
            cwd,
            "t3/resume",
            None,
            path_str,
            &common,
            WorktreeSettings::default(),
        )
        .await
        .unwrap();

        assert_eq!(git(&path, &["branch", "--show-current"]), "t3/resume");
        assert!(workspace_names(&repo).contains(&"t3-resume".to_owned()));
    }

    #[tokio::test]
    async fn a_ref_that_is_not_a_local_branch_stays_a_plain_git_worktree() {
        let temp = tempfile::tempdir().unwrap();
        let Some((repo, common)) = colocated_repo(temp.path()) else {
            eprintln!("skipped: jj {MIN_VERSION:?} or newer is not installed");
            return;
        };
        let cwd = repo.to_str().unwrap();
        let path = temp.path().join("worktrees").join("detached");
        create(
            cwd,
            "HEAD",
            None,
            path.to_str().unwrap(),
            &common,
            WorktreeSettings::default(),
        )
        .await
        .unwrap();

        assert!(git(&repo, &["worktree", "list"]).contains("detached"));
        assert!(!path.join(".jj").exists());
        assert!(!workspace_names(&repo).contains(&"detached".to_owned()));
    }

    #[tokio::test]
    async fn without_the_setting_a_colocated_repo_gets_plain_git_worktrees() {
        let temp = tempfile::tempdir().unwrap();
        let Some((repo, common)) = colocated_repo(temp.path()) else {
            eprintln!("skipped: jj {MIN_VERSION:?} or newer is not installed");
            return;
        };
        let cwd = repo.to_str().unwrap();
        let path = temp.path().join("worktrees").join("t3-plain");
        let path_str = path.to_str().unwrap();
        let settings = serde_json::json!({"enableJujutsu": false});
        let off = WorktreeSettings::of(&settings);

        create(cwd, "HEAD", Some("t3/plain"), path_str, &common, off)
            .await
            .unwrap();

        assert_eq!(git(&path, &["branch", "--show-current"]), "t3/plain");
        assert!(git(&repo, &["worktree", "list"]).contains("t3-plain"));
        assert!(!path.join(".jj").exists());
        assert!(!workspace_names(&repo).contains(&"t3-plain".to_owned()));
    }

    #[test]
    fn colocated_root_needs_a_jj_folder_beside_git() {
        let temp = tempfile::tempdir().unwrap();
        let git = temp.path().join(".git");
        std::fs::create_dir(&git).unwrap();
        assert_eq!(colocated_root(&git), None);
        std::fs::create_dir(temp.path().join(".jj")).unwrap();
        assert_eq!(colocated_root(&git), Some(temp.path().to_path_buf()));
        // A bare or separate git dir is not colocated.
        assert_eq!(colocated_root(&temp.path().join("repo.git")), None);
    }
}

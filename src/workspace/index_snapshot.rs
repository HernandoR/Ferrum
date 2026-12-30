//! Keep Git's real index locked and untouched while restoring a task folder.
//! Git writes to a private index per worktree. Publish only after all the file
//! operations succeed, retaining the locks and originals through the last rename.
use super::local::{
    apply_git_tree, capture_indexed_tree, checkpoint_git, nested_exclusions, restore_git,
};
use super::{CheckpointTree, GitRestoreError, GIT_INDEX_LOCKED};
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

struct IndexLock {
    path: PathBuf,
    owner: String,
}

impl IndexLock {
    fn acquire(index: &Path) -> Result<Self, String> {
        let mut name = index.as_os_str().to_owned();
        name.push(".lock");
        let path = PathBuf::from(name);
        let mut file = File::create_new(&path).map_err(|e| {
            if e.kind() == io::ErrorKind::AlreadyExists {
                GIT_INDEX_LOCKED.to_owned()
            } else {
                e.to_string()
            }
        })?;
        // A stale-lock cleanup can remove our lock. Never release its replacement.
        let owner = crate::platform::uuid_v4().to_string();
        if let Err(error) = file.write_all(owner.as_bytes()) {
            drop(file);
            let _ = fs::remove_file(&path);
            return Err(error.to_string());
        }
        Ok(Self { path, owner })
    }

    fn held(&self) -> bool {
        fs::symlink_metadata(&self.path)
            .is_ok_and(|m| m.is_file() && m.len() == self.owner.len() as u64)
            && fs::read_to_string(&self.path).is_ok_and(|value| value == self.owner)
    }
}

impl Drop for IndexLock {
    fn drop(&mut self) {
        if self.held() {
            let _ = fs::remove_file(&self.path);
        }
    }
}

struct Restore {
    cwd: String,
    excluded: Vec<String>,
    tree: String,
    before: String,
    index: PathBuf,
    lock: IndexLock,
    directory: TempDir,
    original: Option<PathBuf>,
    working: PathBuf,
    files: PathBuf,
}

// Preserve the mtime Git uses for racily clean entries.
async fn copy_index(from: &Path, to: &Path) -> io::Result<()> {
    let modified = tokio::fs::metadata(from).await?.modified()?;
    tokio::fs::copy(from, to).await?;
    File::options().write(true).open(to)?.set_modified(modified)
}

// Preserve tracked paths (including forced ignored files and conflict stages), but
// discard stat, assume-unchanged and skip-worktree flags: restore can overwrite
// those files too. Pipe the NUL-delimited records directly between Git processes.
async fn seed_snapshot(
    cwd: &str,
    working: &Path,
    snapshot: &Path,
    excluded: &[String],
) -> io::Result<()> {
    use std::process::Stdio;
    let mut list = checkpoint_git(cwd)
        .args(["ls-files", "--full-name", "--stage", "-z", "--", "."])
        .args(
            excluded
                .iter()
                .map(|path| format!(":(exclude,literal){path}")),
        )
        .env("GIT_INDEX_FILE", working)
        .stdout(Stdio::piped())
        .spawn()?;
    let pipe: Stdio = list
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("Missing Git file list."))?
        .try_into()?;
    let mut seed = checkpoint_git(cwd)
        .args([
            "-c",
            "core.sparseCheckout=false",
            "-c",
            "core.ignoreStat=false",
            "update-index",
            "-z",
            "--index-info",
        ])
        .env("GIT_INDEX_FILE", snapshot)
        .stdin(pipe)
        .spawn()?;
    let (listed, seeded) = tokio::try_join!(list.wait(), seed.wait())?;
    if !listed.success() || !seeded.success() {
        return Err(io::Error::other(
            "Could not prepare a checkpoint file snapshot.",
        ));
    }
    Ok(())
}

// A target addition absent from our file snapshot can still exist on disk: it
// may be ignored. Reject collisions, including a parent symlink or a file/directory
// replacement. Never descend into a link or enumerate ignored directories.
fn vacant(cwd: &str, relative: &str) -> bool {
    use std::path::Component;
    let mut path = PathBuf::from(cwd);
    for part in Path::new(relative).components() {
        let Component::Normal(name) = part else {
            return false;
        };
        path.push(name);
        match fs::symlink_metadata(&path) {
            Err(e) => return e.kind() == io::ErrorKind::NotFound,
            Ok(meta) if meta.is_dir() && !meta.is_symlink() => {
                #[cfg(windows)]
                {
                    use std::os::windows::fs::MetadataExt;
                    if meta.file_attributes() & 0x400 != 0 {
                        return false; // FILE_ATTRIBUTE_REPARSE_POINT, including junctions.
                    }
                }
            }
            _ => return false,
        }
    }
    false
}

async fn check_additions(
    cwd: &str,
    files: &Path,
    before: &str,
    target: &str,
    excluded: &[String],
) -> io::Result<()> {
    use tokio::io::{AsyncBufReadExt, BufReader};
    let mut diff = checkpoint_git(cwd)
        .args([
            "diff-tree",
            "--relative",
            "--no-renames",
            "--diff-filter=A",
            "--name-only",
            "-r",
            "-z",
            before,
            target,
            "--",
            ".",
        ])
        .args(
            excluded
                .iter()
                .map(|path| format!(":(exclude,literal){path}")),
        )
        .env("GIT_INDEX_FILE", files)
        .stdout(std::process::Stdio::piped())
        .spawn()?;
    let out = diff
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("Missing checkpoint diff."))?;
    let mut entries = BufReader::new(out).split(0);
    while let Some(entry) = entries.next_segment().await? {
        if !std::str::from_utf8(&entry).is_ok_and(|path| vacant(cwd, path)) {
            return Err(io::Error::other(
                "A checkpoint path collides with a local file or directory.",
            ));
        }
    }
    if !diff.wait().await?.success() {
        return Err(io::Error::other("Could not check new checkpoint paths."));
    }
    Ok(())
}

// Git writers respect index.lock. Also refuse to replace an index edited behind our back.
fn unchanged(index: &Path, expected: Option<&Path>) -> io::Result<bool> {
    match fs::symlink_metadata(index) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(expected.is_none()),
        Ok(meta) if !meta.is_file() => return Ok(false),
        Err(e) => return Err(e),
        _ => {}
    }
    let Some(expected) = expected else {
        return Ok(false);
    };
    let (mut live, mut saved) = (File::open(index)?, File::open(expected)?);
    let (mut left, mut right) = ([0; 8192], [0; 8192]);
    loop {
        let n = live.read(&mut left)?;
        if n == 0 {
            return Ok(saved.read(&mut right)? == 0);
        }
        saved.read_exact(&mut right[..n])?;
        if left[..n] != right[..n] {
            return Ok(false);
        }
    }
}

impl Restore {
    async fn prepare(target: CheckpointTree) -> Result<Self, String> {
        let CheckpointTree { cwd, tree, nested } = target;
        let output = checkpoint_git(&cwd)
            .args(["rev-parse", "--path-format=absolute", "--git-path", "index"])
            .output()
            .await
            .map_err(|e| e.to_string())?;
        let path = std::str::from_utf8(&output.stdout).map_err(|e| e.to_string())?;
        let index = PathBuf::from(path.trim_end_matches(['\r', '\n']));
        if !output.status.success() || !index.is_absolute() {
            return Err("Could not locate the Git index before restoring a checkpoint.".into());
        }
        let lock = IndexLock::acquire(&index)?;
        let directory = tempfile::Builder::new()
            .prefix("t3-index-")
            .tempdir_in(index.parent().ok_or("Git index has no directory.")?)
            .map_err(|e| e.to_string())?;
        let working = directory.path().join("index");
        let tree = restore_git(
            &cwd,
            &working,
            &[
                "rev-parse".into(),
                "--verify".into(),
                "--quiet".into(),
                "--end-of-options".into(),
                format!("{tree}^{{tree}}"),
            ],
        )
        .await
        .map_err(|_| "Checkpoint ref is unavailable.")?
        .trim()
        .to_owned();
        if tree.is_empty() {
            return Err("Checkpoint ref is unavailable.".into());
        }
        let original = match fs::symlink_metadata(&index) {
            Ok(metadata) if metadata.is_file() => {
                let original = directory.path().join("original");
                copy_index(&index, &original)
                    .await
                    .map_err(|e| e.to_string())?;
                copy_index(&original, &working)
                    .await
                    .map_err(|e| e.to_string())?;
                // Convert only the scratch copy. The original split index stays intact.
                restore_git(
                    &cwd,
                    &working,
                    &["update-index".into(), "--no-split-index".into()],
                )
                .await?;
                Some(original)
            }
            Ok(_) => return Err("Expected a regular Git index file.".into()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                restore_git(&cwd, &working, &["read-tree".into(), "--empty".into()]).await?;
                None
            }
            Err(e) => return Err(e.to_string()),
        };
        let excluded = nested_exclusions(&cwd, &nested).await;
        let snapshot = directory.path().join("files");
        seed_snapshot(&cwd, &working, &snapshot, &excluded)
            .await
            .map_err(|e| e.to_string())?;
        let before = capture_indexed_tree(&cwd, &snapshot, &excluded, true)
            .await
            .ok_or("Could not capture the workspace before rollback.")?;
        check_additions(&cwd, &snapshot, &before, &tree, &excluded)
            .await
            .map_err(|e| e.to_string())?;
        Ok(Self {
            cwd,
            excluded,
            tree,
            before,
            index,
            lock,
            directory,
            original,
            working,
            files: snapshot,
        })
    }

    fn check(&self, expected: Option<&Path>) -> io::Result<()> {
        if !unchanged(&self.index, expected)? || !self.lock.held() {
            return Err(io::Error::other(
                "The Git index changed during checkpoint rollback.",
            ));
        }
        Ok(())
    }

    async fn apply(&self) -> Result<(), String> {
        apply_git_tree(
            &self.cwd,
            &self.files,
            &self.tree,
            &self.excluded,
            Some(&self.working),
        )
        .await
    }

    fn publish(&self) -> io::Result<()> {
        self.check(self.original.as_deref())?;
        fs::rename(self.directory.path().join("next"), &self.index)
    }

    fn unpublish(&self) -> io::Result<()> {
        self.check(Some(&self.working))?;
        match &self.original {
            Some(original) => fs::rename(original, &self.index),
            None => fs::remove_file(&self.index),
        }
    }
}

async fn compensate(
    plans: &mut [Restore],
    published: usize,
    mut failure: GitRestoreError,
) -> GitRestoreError {
    for (i, plan) in plans.iter_mut().enumerate().rev() {
        let restore = if i < published {
            plan.unpublish()
        } else {
            plan.check(plan.original.as_deref())
        };
        let result = match restore {
            Ok(()) => {
                apply_git_tree(&plan.cwd, &plan.files, &plan.before, &plan.excluded, None).await
            }
            Err(error) => Err(error.to_string()),
        };
        if let Err(error) = result {
            plan.directory.disable_cleanup(true);
            let backup = plan.directory.path();
            tracing::warn!(%error, cwd = %plan.cwd, tree = %plan.before, backup = %backup.display(), "Could not compensate checkpoint restore");
            failure = GitRestoreError::Stop(error);
        }
    }
    failure
}

async fn apply_all(
    mut plans: Vec<Restore>,
    cancel: CancellationToken,
) -> Result<(), GitRestoreError> {
    use GitRestoreError::{Retryable, Stop};
    for i in 0..plans.len() {
        let plan = &plans[i];
        if cancel.is_cancelled() || !plan.lock.held() {
            return Err(compensate(
                &mut plans[..i],
                0,
                Stop("Checkpoint restore interrupted.".into()),
            )
            .await);
        }
        if let Err(error) = plan.apply().await {
            return Err(compensate(&mut plans[..=i], 0, Retryable(error)).await);
        }
        let next = plan.directory.path().join("next");
        if let Err(error) = copy_index(&plan.working, &next).await {
            return Err(compensate(&mut plans[..=i], 0, Stop(error.to_string())).await);
        }
    }
    publish_all(&mut plans, cancel).await
}

// No await during publication. A later rename may fail even after preflight.
async fn publish_all(
    plans: &mut [Restore],
    cancel: CancellationToken,
) -> Result<(), GitRestoreError> {
    use GitRestoreError::Stop;
    for i in 0..plans.len() {
        if cancel.is_cancelled() {
            return Err(compensate(plans, i, Stop("Checkpoint restore cancelled.".into())).await);
        }
        if let Err(error) = plans[i].publish() {
            return Err(compensate(plans, i, Stop(error.to_string())).await);
        }
    }
    Ok(())
}

pub(super) async fn restore(targets: Vec<CheckpointTree>) -> Result<(), GitRestoreError> {
    let mut plans = Vec::with_capacity(targets.len());
    for target in targets {
        plans.push(
            Restore::prepare(target)
                .await
                .map_err(GitRestoreError::Retryable)?,
        );
    }
    // If a caller drops the future, finish the in-flight Git command and unwind under
    // the locks, rather than letting a stray child edit the worktree after unlock.
    let cancel = CancellationToken::new();
    let _guard = cancel.clone().drop_guard();
    tokio::spawn(apply_all(plans, cancel))
        .await
        .map_err(|e| GitRestoreError::Stop(e.to_string()))?
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::{Command, Output};

    struct Repo(TempDir);

    impl Repo {
        fn new() -> Self {
            let repo = Self(tempfile::tempdir().unwrap());
            repo.git(&["init", "-q"]);
            repo.write("file", "base");
            repo.write(".gitignore", "*.log\n");
            repo.git(&["add", "."]);
            repo.git(&["commit", "-qm", "base"]);
            repo.write("file", "staged");
            repo.git(&["add", "file"]);
            repo.write("file", "unstaged");
            repo
        }

        fn run(&self, args: &[&str]) -> Output {
            Command::new("git")
                .current_dir(self.0.path())
                .env_remove("GIT_INDEX_FILE")
                .env_remove("GIT_DIR")
                .env_remove("GIT_WORK_TREE")
                .args([
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=t@example.test",
                    "-c",
                    "commit.gpgSign=false",
                ])
                .args(args)
                .output()
                .unwrap()
        }

        fn git(&self, args: &[&str]) -> String {
            let out = self.run(args);
            assert!(
                out.status.success(),
                "{args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8(out.stdout).unwrap().trim().to_owned()
        }

        fn write(&self, path: &str, data: &str) {
            fs::write(self.0.path().join(path), data).unwrap();
        }

        fn target(&self) -> CheckpointTree {
            CheckpointTree {
                cwd: self.0.path().to_str().unwrap().to_owned(),
                tree: "HEAD".to_owned(),
                nested: vec![],
            }
        }

        fn target_with_file(&self, path: &str) -> CheckpointTree {
            let oid = self.git(&["rev-parse", "HEAD:file"]);
            self.git(&[
                "update-index",
                "--add",
                "--cacheinfo",
                &format!("100644,{oid},{path}"),
            ]);
            let tree = self.git(&["write-tree"]);
            self.git(&["update-index", "--force-remove", path]);
            CheckpointTree {
                tree,
                ..self.target()
            }
        }

        fn assert_private(&self, path: &str) {
            assert_eq!(
                fs::read_to_string(self.0.path().join(path)).unwrap(),
                "private local data"
            );
            let blob = self.git(&["hash-object", "--no-filters", "--", path]);
            assert!(!self.run(&["cat-file", "-e", &blob]).status.success());
        }

        fn assert_untouched(&self) {
            assert_eq!(self.git(&["show", ":file"]), "staged");
            assert_eq!(
                fs::read_to_string(self.0.path().join("file")).unwrap(),
                "unstaged"
            );
        }

        async fn ready(&self) -> Restore {
            let plan = Restore::prepare(self.target()).await.unwrap();
            plan.apply().await.unwrap();
            copy_index(&plan.working, &plan.directory.path().join("next"))
                .await
                .unwrap();
            plan
        }
    }

    #[tokio::test]
    async fn preflights_all_locks_and_refs_before_touching_files() {
        let (a, b) = (Repo::new(), Repo::new());
        let lock = b.0.path().join(".git/index.lock");
        fs::write(&lock, "other git").unwrap();
        let result = restore(vec![a.target(), b.target()]).await;
        assert!(
            matches!(result, Err(GitRestoreError::Retryable(error)) if error == GIT_INDEX_LOCKED)
        );
        assert_eq!(fs::read_to_string(&lock).unwrap(), "other git");
        fs::remove_file(lock).unwrap();
        let mut missing = b.target();
        missing.tree = "missing-ref".to_owned();
        assert!(restore(vec![a.target(), missing]).await.is_err());
        a.assert_untouched();
        b.assert_untouched();
        assert!(!a.0.path().join(".git/index.lock").exists());
        assert!(!b.0.path().join(".git/index.lock").exists());
    }

    #[tokio::test]
    async fn blocks_concurrent_staging_until_cancelled_files_are_restored() {
        let repo = Repo::new();
        let mut plans = [repo.ready().await];
        assert_eq!(repo.git(&["show", ":file"]), "staged");
        assert!(!repo.run(&["add", "file"]).status.success());
        let cancel = CancellationToken::new();
        cancel.cancel();
        assert!(matches!(
            publish_all(&mut plans, cancel).await,
            Err(GitRestoreError::Stop(_))
        ));
        repo.assert_untouched();
        assert!(!repo.run(&["add", "file"]).status.success());
        drop(plans);
        repo.git(&["add", "file"]);
        assert_eq!(repo.git(&["show", ":file"]), "unstaged");
    }

    #[tokio::test]
    async fn a_replaced_lock_never_overwrites_new_staging_or_unlocks_another_writer() {
        let repo = Repo::new();
        let mut plans = [repo.ready().await];
        let lock = plans[0].lock.path.clone();
        fs::remove_file(&lock).unwrap();
        repo.write("file", "external staging");
        repo.git(&["add", "file"]);
        fs::write(&lock, "other git").unwrap();
        assert!(matches!(
            publish_all(&mut plans, CancellationToken::new()).await,
            Err(GitRestoreError::Stop(_))
        ));
        drop(plans);
        assert_eq!(repo.git(&["show", ":file"]), "external staging");
        assert_eq!(fs::read_to_string(lock).unwrap(), "other git");
    }

    #[tokio::test]
    async fn removing_ignore_rules_never_cleans_or_captures_private_files() {
        let (a, b) = (Repo::new(), Repo::new());
        a.git(&["rm", "-q", "--cached", ".gitignore"]);
        let tree = a.git(&["write-tree"]);
        a.git(&["reset", "--quiet", "--", ".gitignore"]);
        a.write(".gitignore", ".env\nnode_modules/\n");
        fs::create_dir_all(a.0.path().join("mixed/node_modules")).unwrap();
        a.write("mixed/.env", "private local data");
        a.write("mixed/node_modules/asset", "private local data");
        a.write("mixed/remove", "untracked");
        let target = || CheckpointTree {
            tree: tree.clone(),
            ..a.target()
        };
        let first = Restore::prepare(target()).await.unwrap();
        let mut second = Restore::prepare(b.target()).await.unwrap();
        second.tree = "missing-tree".into();
        assert!(apply_all(vec![first, second], CancellationToken::new())
            .await
            .is_err());
        a.assert_untouched();
        a.assert_private("mixed/.env");
        assert_eq!(
            fs::read_to_string(a.0.path().join("mixed/remove")).unwrap(),
            "untracked"
        );
        restore(vec![target()]).await.unwrap();
        assert!(!a.0.path().join(".gitignore").exists());
        assert!(!a.0.path().join("mixed/remove").exists());
        a.assert_private("mixed/.env");
        a.assert_private("mixed/node_modules/asset");
    }

    #[tokio::test]
    async fn a_missing_blob_during_checkout_preserves_ignored_files_and_undoes_partial_writes() {
        let repo = Repo::new();
        repo.write(".gitignore", ".env\n");
        repo.write(".env", "private local data");
        // A valid tree, but the last blob is unavailable. Git may have removed
        // .gitignore and written the earlier file before it reports the failure.
        let blob = repo.git(&["rev-parse", "HEAD:file"]);
        let missing = "a".repeat(blob.len());
        repo.git(&["rm", "-q", "--cached", ".gitignore"]);
        for (path, oid) in [("added", blob), ("z-missing", missing)] {
            repo.git(&[
                "update-index",
                "--add",
                "--cacheinfo",
                &format!("100644,{oid},{path}"),
            ]);
        }
        let tree = repo.git(&["write-tree", "--missing-ok"]);
        repo.git(&["reset", "--quiet", "--", ".gitignore", "added", "z-missing"]);
        let index = repo.0.path().join(".git/index");
        let original = fs::read(&index).unwrap();
        let plan = Restore::prepare(CheckpointTree {
            tree,
            ..repo.target()
        })
        .await
        .unwrap();
        assert!(apply_all(vec![plan], CancellationToken::new())
            .await
            .is_err());
        assert_eq!(fs::read(index).unwrap(), original);
        repo.assert_untouched();
        repo.assert_private(".env");
        assert_eq!(
            fs::read_to_string(repo.0.path().join(".gitignore")).unwrap(),
            ".env\n"
        );
        assert!(!repo.0.path().join("added").exists());
        assert!(!repo.0.path().join("z-missing").exists());
    }

    #[tokio::test]
    async fn rejects_ignored_collisions_including_file_directory_swaps_before_mutation() {
        let repo = Repo::new();
        let targets = [".env", ".env/child", "private"].map(|path| repo.target_with_file(path));
        repo.write(".gitignore", ".env\nprivate/\n");
        repo.write(".env", "private local data");
        fs::create_dir(repo.0.path().join("private")).unwrap();
        repo.write("private/token", "private local data");
        for target in targets {
            assert!(restore(vec![target]).await.is_err());
            repo.assert_untouched();
            repo.assert_private(".env");
            repo.assert_private("private/token");
        }
    }

    #[tokio::test]
    async fn empty_subdirectory_scope_keeps_ignored_siblings_and_rejects_relative_collisions() {
        let repo = Repo::new();
        let mut collision = repo.target_with_file("part/.env");
        let mut sibling = repo.target_with_file("part/visible");
        let part = repo.0.path().join("part");
        fs::create_dir(&part).unwrap();
        repo.write(".gitignore", ".env\n");
        repo.write("part/.env", "private local data");
        collision.cwd = part.to_str().unwrap().into();
        sibling.cwd = collision.cwd.clone();
        assert!(restore(vec![collision]).await.is_err());
        restore(vec![sibling]).await.unwrap();
        repo.assert_private("part/.env");
        assert_eq!(fs::read_to_string(part.join("visible")).unwrap(), "base");
        repo.assert_untouched();
    }

    #[tokio::test]
    async fn undo_does_not_remove_a_private_replacement_for_a_staged_deletion() {
        let repo = Repo::new();
        repo.write(".env", "template");
        repo.git(&["add", ".env"]);
        repo.git(&["commit", "-qm", "tracked template"]);
        repo.git(&["rm", "-q", "--cached", ".env"]);
        repo.write(".gitignore", ".env\n");
        repo.write(".env", "private local data");
        let mut target = repo.target();
        target.tree = repo.git(&["write-tree"]);
        let plan = Restore::prepare(target).await.unwrap();
        plan.apply().await.unwrap();
        let cancel = CancellationToken::new();
        cancel.cancel();
        assert!(publish_all(&mut [plan], cancel).await.is_err());
        repo.assert_private(".env");
        assert!(!repo.run(&["show", ":.env"]).status.success());
    }

    #[tokio::test]
    async fn an_index_replaced_behind_the_lock_is_not_overwritten() {
        let repo = Repo::new();
        let index = repo.0.path().join(".git/index");
        let replacement = fs::read(&index).unwrap();
        repo.git(&["add", "file"]);
        let mut plans = [repo.ready().await];
        fs::write(&index, &replacement).unwrap();
        assert!(matches!(
            publish_all(&mut plans, CancellationToken::new()).await,
            Err(GitRestoreError::Stop(_))
        ));
        drop(plans);
        assert_eq!(fs::read(index).unwrap(), replacement);
        assert_eq!(repo.git(&["show", ":file"]), "staged");
    }

    #[tokio::test]
    async fn undo_captures_edits_hidden_by_index_flags_without_changing_the_flags() {
        let repo = Repo::new();
        repo.write("other", "staged");
        repo.git(&["add", "other"]);
        repo.write("other", "other edits");
        repo.git(&["update-index", "--skip-worktree", "file"]);
        repo.git(&["update-index", "--assume-unchanged", "other"]);
        let index = repo.0.path().join(".git/index");
        let original = fs::read(&index).unwrap();
        let mut plans = [repo.ready().await];
        let cancel = CancellationToken::new();
        cancel.cancel();
        assert!(publish_all(&mut plans, cancel).await.is_err());
        drop(plans);
        assert_eq!(fs::read(index).unwrap(), original);
        repo.assert_untouched();
        assert_eq!(
            fs::read_to_string(repo.0.path().join("other")).unwrap(),
            "other edits"
        );
    }

    #[tokio::test]
    async fn subdirectory_snapshot_uses_repository_paths_and_omits_nested_scopes() {
        let repo = Repo::new();
        let part = repo.0.path().join("part");
        let nested = part.join("nested");
        fs::create_dir_all(&nested).unwrap();
        repo.write("part/nested/kept", "nested");
        repo.write("part/work.log", "forced");
        repo.git(&["add", "-f", "part"]);
        repo.write("part/work.log", "edits");
        let plan = Restore::prepare(CheckpointTree {
            cwd: part.to_str().unwrap().into(),
            tree: "HEAD".into(),
            nested: vec![nested.to_str().unwrap().into()],
        })
        .await
        .unwrap();
        assert_eq!(
            repo.git(&["ls-tree", "-r", "--name-only", &plan.before]),
            "part/work.log"
        );
        assert_eq!(
            repo.git(&["show", &format!("{}:part/work.log", plan.before)]),
            "edits"
        );
    }

    #[tokio::test]
    async fn undo_preserves_unmerged_stages_and_worktree_resolution() {
        let repo = Repo::new();
        repo.git(&["commit", "-qm", "left"]);
        repo.write("file", "staged");
        let left = repo.git(&["rev-parse", "HEAD"]);
        repo.git(&["checkout", "-q", "--detach", "HEAD~1"]);
        repo.write("file", "right");
        repo.git(&["commit", "-qam", "right"]);
        assert!(!repo
            .run(&["-c", "rerere.enabled=false", "merge", &left])
            .status
            .success());
        let stages = repo.git(&["ls-files", "--unmerged"]);
        assert!(!stages.is_empty());
        repo.write("file", "manual resolution");
        let mut plans = [repo.ready().await];
        let cancel = CancellationToken::new();
        cancel.cancel();
        assert!(publish_all(&mut plans, cancel).await.is_err());
        drop(plans);
        assert_eq!(repo.git(&["ls-files", "--unmerged"]), stages);
        assert_eq!(
            fs::read_to_string(repo.0.path().join("file")).unwrap(),
            "manual resolution"
        );
    }

    #[tokio::test]
    async fn a_later_apply_failure_preserves_split_staging_and_ignored_worktree_edits() {
        let (a, b) = (Repo::new(), Repo::new());
        a.write("keep.log", "staged log");
        a.git(&["add", "-f", "keep.log"]);
        a.write("keep.log", "unstaged log");
        a.git(&["config", "core.splitIndex", "true"]);
        a.git(&["update-index", "--split-index"]);
        assert!(!a.git(&["rev-parse", "--shared-index-path"]).is_empty());
        let index = a.0.path().join(".git/index");
        let original = fs::read(&index).unwrap();
        let first = Restore::prepare(a.target()).await.unwrap();
        let mut second = Restore::prepare(b.target()).await.unwrap();
        second.tree = "missing-tree".into();
        assert!(matches!(
            apply_all(vec![first, second], CancellationToken::new()).await,
            Err(GitRestoreError::Retryable(_))
        ));
        assert_eq!(fs::read(index).unwrap(), original);
        a.assert_untouched();
        b.assert_untouched();
        assert_eq!(a.git(&["show", ":keep.log"]), "staged log");
        assert_eq!(
            fs::read_to_string(a.0.path().join("keep.log")).unwrap(),
            "unstaged log"
        );
    }

    #[tokio::test]
    async fn failed_second_publish_reverts_first_index_even_if_originally_absent_and_stops() {
        for missing in [false, true] {
            let (a, b) = (Repo::new(), Repo::new());
            let index = a.0.path().join(".git/index");
            if missing {
                fs::remove_file(&index).unwrap();
            }
            let original = fs::read(&index).ok();
            let mut plans = [a.ready().await, b.ready().await];
            fs::remove_file(plans[1].directory.path().join("next")).unwrap();
            assert!(matches!(
                publish_all(&mut plans, CancellationToken::new()).await,
                Err(GitRestoreError::Stop(_))
            ));
            drop(plans);
            assert_eq!(fs::read(&index).ok(), original);
            assert_eq!(
                fs::read_to_string(a.0.path().join("file")).unwrap(),
                "unstaged"
            );
            b.assert_untouched();
        }
    }

    #[tokio::test]
    async fn success_publishes_only_to_the_linked_worktree_index() {
        let main = Repo::new();
        let linked = Repo(tempfile::tempdir().unwrap());
        main.git(&[
            "worktree",
            "add",
            "-q",
            "--detach",
            &linked.target().cwd,
            "HEAD",
        ]);
        linked.write("file", "new staging");
        linked.git(&["add", "file"]);
        linked.write("file", "edits");
        restore(vec![linked.target()]).await.unwrap();
        assert_eq!(linked.git(&["show", ":file"]), "base");
        assert_eq!(
            fs::read_to_string(linked.0.path().join("file")).unwrap(),
            "base"
        );
        main.assert_untouched();
    }
}

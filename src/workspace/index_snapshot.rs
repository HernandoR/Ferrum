//! The checkpoint tree represents files on disk. Preserve the Git index separately
//! so that compensating a failed restore also restores staged and conflicted files.
use super::GIT_INDEX_LOCKED;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

pub struct SavedIndex {
    index: PathBuf,
    directory: TempDir,
}

fn lock_path(index: &Path) -> PathBuf {
    let mut path = index.as_os_str().to_owned();
    path.push(".lock");
    path.into()
}

impl SavedIndex {
    pub(super) async fn save(cwd: &str) -> Result<Option<Self>, String> {
        let output = crate::login_shell::tokio_command("git")
            .args([
                "-C",
                cwd,
                "rev-parse",
                "--git-path",
                "index",
                "--shared-index-path",
            ])
            .env_remove("GIT_INDEX_FILE")
            .output()
            .await
            .map_err(|e| e.to_string())?;
        if !output.status.success() {
            return Err("Could not locate the Git index before restoring a checkpoint.".into());
        }
        let locations = std::str::from_utf8(&output.stdout).map_err(|e| e.to_string())?;
        let mut lines = locations.lines();
        let path = lines
            .next()
            .filter(|s| !s.is_empty())
            .ok_or("Git returned an empty index path.")?;
        let index = Path::new(cwd).join(path);
        if tokio::fs::try_exists(lock_path(&index))
            .await
            .map_err(|e| e.to_string())?
        {
            return Err(GIT_INDEX_LOCKED.to_owned());
        }
        let metadata = match tokio::fs::symlink_metadata(&index).await {
            Ok(metadata) if metadata.is_file() => metadata,
            Ok(_) => return Err("Expected a regular Git index file.".into()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.to_string()),
        };
        let directory = tempfile::Builder::new()
            .prefix("t3-index-")
            .tempdir_in(index.parent().ok_or("Git index has no directory.")?)
            .map_err(|e| e.to_string())?;
        let copy = directory.path().join("index");
        tokio::fs::copy(&index, &copy)
            .await
            .map_err(|e| e.to_string())?;
        if lines.next().is_some_and(|s| !s.is_empty()) {
            // A split index refers to a shared file Git may prune during the rewind.
            let status = crate::login_shell::tokio_command("git")
                .args([
                    "-C",
                    cwd,
                    "-c",
                    "core.splitIndex=false",
                    "update-index",
                    "--no-split-index",
                ])
                .env("GIT_INDEX_FILE", &copy)
                .status()
                .await
                .map_err(|e| e.to_string())?;
            if !status.success() {
                return Err("Could not save a self-contained Git index.".into());
            }
        }
        // Git uses the index mtime to detect entries written in the same clock tick.
        let file = tokio::fs::OpenOptions::new()
            .write(true)
            .open(&copy)
            .await
            .map_err(|e| e.to_string())?;
        file.into_std()
            .await
            .set_modified(metadata.modified().map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?;
        Ok(Some(Self { index, directory }))
    }

    pub(crate) fn put_back(self) {
        if let Err(error) = self.replace() {
            // Leave a recoverable copy if a concurrent Git command acquired the lock.
            let saved = self.directory.keep();
            tracing::warn!(%error, index = %self.index.display(), backup = %saved.display(), "Could not put staging back after a failed checkpoint restore");
        }
    }

    fn replace(&self) -> std::io::Result<()> {
        let path = lock_path(&self.index);
        let lock = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        let result = std::fs::rename(self.directory.path().join("index"), &self.index);
        drop(lock);
        std::fs::remove_file(path)?;
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, process::Command};

    #[tokio::test]
    async fn restores_staging_without_touching_working_files_or_another_git_lock() {
        let root = tempfile::tempdir().unwrap();
        let cwd = root.path().to_str().unwrap();
        let git = |args: &[&str]| {
            let result = Command::new("git")
                .current_dir(root.path())
                .args(args)
                .output()
                .unwrap();
            assert!(
                result.status.success(),
                "{args:?} {}",
                String::from_utf8_lossy(&result.stderr)
            );
            result.stdout
        };
        git(&["init", "-q"]);
        let path = root.path().join("file");
        fs::write(&path, "staged").unwrap();
        git(&["add", "file"]);
        let saved = SavedIndex::save(cwd).await.unwrap().unwrap();
        fs::write(&path, "unstaged").unwrap();
        git(&["add", "file"]);
        saved.put_back();
        assert_eq!(git(&["show", ":file"]), b"staged");
        assert_eq!(fs::read_to_string(&path).unwrap(), "unstaged");
        let lock = root.path().join(".git/index.lock");
        fs::write(&lock, "someone else").unwrap();
        assert_eq!(
            SavedIndex::save(cwd).await.err().as_deref(),
            Some(GIT_INDEX_LOCKED)
        );
        assert_eq!(fs::read_to_string(lock).unwrap(), "someone else");
    }
}

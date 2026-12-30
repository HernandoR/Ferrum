//! The project editor and file transfer RPCs share path resolution and the
//! byte limit. The limit is applied before either UTF-8 or Base64 encoding.
use super::Reply;
use crate::config::ServerPaths;
use crate::local_services::vcs::lexical_path;
use base64::{engine::general_purpose, Engine};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{self, Read, Seek, Write},
    path::{Component, Path, PathBuf},
    sync::Mutex,
};

const READ_LIMIT: u64 = 1024 * 1024;
const COMPARE_LIMIT: u64 = 8 * READ_LIMIT;

pub(crate) async fn authorize_write(state: &crate::AppState, input: &Value) -> Result<(), Value> {
    let cwd = input["cwd"].as_str().unwrap_or_default().trim();
    if let Ok(root) = tokio::fs::canonicalize(workspace_root(cwd)).await {
        if crate::local_services::review::workspace::known_workspace(state, &root).await {
            return Ok(());
        }
    }
    let request = Request::new(input, true);
    Err(request.error("workspace_path_outside_root", None, "UnknownWorkspaceError",
        format!("'{cwd}' is not a registered project, a tracked folder, a managed worktree, or a thread's worktree.")))
}

fn workspace_root(cwd: &str) -> PathBuf {
    let path = crate::rpc::expand_user_path(cwd);
    lexical_path(&std::path::absolute(&path).unwrap_or(path))
}

pub(crate) async fn read_file(input: &Value, paths: &ServerPaths) -> Option<Reply> {
    run(input, paths, false).await
}

pub(crate) async fn write_file(input: &Value, paths: &ServerPaths) -> Option<Reply> {
    run(input, paths, true).await
}

async fn run(input: &Value, paths: &ServerPaths, write: bool) -> Option<Reply> {
    input.get("cwd")?;
    let request = Request::new(input, write);
    if let Err(error) = request.validate() {
        return Some(Err(error));
    }
    let root = workspace_root(request.cwd);
    let paths = paths.clone();
    let payload = input.clone();
    let operation = if write { "write-file" } else { "read" };
    let failure = |detail: &str| {
        request.operation(
            &root.join(request.relative),
            operation,
            "Error",
            detail.to_owned(),
        )
    };
    let task = async {
        // A stalled filesystem can outlive the client. Hold the permit in
        // the blocking worker, including when the RPC has timed out.
        static READS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);
        let permit = if write {
            None
        } else {
            READS.acquire().await.ok()
        };
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            Request::new(&payload, write).execute(&paths)
        })
        .await
        .map_err(|err| failure(&err.to_string()))?
    };
    Some(if write {
        task.await
    } else {
        tokio::time::timeout(std::time::Duration::from_secs(10), task)
            .await
            .unwrap_or_else(|_| Err(failure("Timed out reading workspace file.")))
    })
}

struct Request<'a> {
    input: &'a Value,
    cwd: &'a str,
    relative: &'a str,
    write: bool,
    base64: bool,
}

impl<'a> Request<'a> {
    fn new(input: &'a Value, write: bool) -> Self {
        Self {
            input,
            write,
            cwd: input["cwd"].as_str().unwrap_or_default().trim(),
            relative: input["relativePath"].as_str().unwrap_or_default(),
            base64: input["encoding"] == "base64",
        }
    }

    fn validate(&self) -> Result<(), Value> {
        let invalid = |key: &str, message: &str| crate::local_services::invalid(key, message);
        if self.cwd.is_empty() {
            return Err(invalid("cwd", "Expected a non-blank string"));
        }
        if self.relative.is_empty() {
            return Err(invalid("relativePath", "Expected a non-empty string"));
        }
        if self.relative.encode_utf16().count() > 4096 {
            return Err(invalid(
                "relativePath",
                "Expected a value with a length of at most 4096",
            ));
        }
        if self.write && !self.input["contents"].is_string() {
            return Err(invalid("contents", "Expected string"));
        }
        if !self.base64 && !self.input["encoding"].is_null() {
            return Err(invalid("encoding", r#"Expected "base64" | null"#));
        }
        if self.write
            && !self.input["ifRevisions"].is_null()
            && self.input["ifRevisions"]
                .as_array()
                .is_none_or(|items| items.iter().any(|v| !v.is_string()))
        {
            return Err(invalid("ifRevisions", "Expected an array of strings"));
        }
        Ok(())
    }

    fn error(&self, failure: &str, path: Option<&Path>, name: &str, message: String) -> Value {
        let (tag, verb) = if self.write {
            ("ProjectWriteFileError", "write")
        } else {
            ("ProjectReadFileError", "read")
        };
        let mut err =
            json!({"_tag":tag,"cwd":self.cwd,"relativePath":self.relative,"failure":failure});
        if let Some(path) = path {
            err["resolvedPath"] = json!(path);
        }
        err["message"] = json!(format!(
            "Failed to {verb} workspace file '{}' in '{}'.",
            self.relative, self.cwd
        ));
        err["cause"] = json!({"name":name,"message":message});
        err
    }

    fn operation(&self, path: &Path, operation: &str, name: &str, detail: String) -> Value {
        let target = path.display();
        let mut err = self.error("operation_failed",Some(path),"WorkspaceFileSystemOperationError",
            format!("Workspace file operation '{operation}' failed at '{target}' for resolved path '{target}' (requested as '{}' in '{}').",self.relative,self.cwd));
        err["operation"] = json!(operation);
        err["operationPath"] = json!(path);
        err["cause"]["cause"] = json!({"name":name,"message":detail});
        err
    }

    fn io_error(&self, path: &Path, operation: &str, error: io::Error) -> Value {
        let message =
            if error.kind() == io::ErrorKind::NotFound && operation.starts_with("realpath-") {
                format!(
                    "ENOENT: no such file or directory, realpath '{}'",
                    path.display()
                )
            } else {
                error.to_string()
            };
        self.operation(path, operation, "Error", message)
    }

    fn outside(&self) -> Value {
        self.error(
            "workspace_path_outside_root",
            None,
            "WorkspacePathOutsideRootError",
            format!(
                "Workspace file path must be relative to the project root: {}",
                self.relative
            ),
        )
    }

    fn absent(&self) -> Value {
        json!({"relativePath":self.relative,"contents":"","byteLength":0,"truncated":false,"exists":false})
    }

    fn execute(&self, paths: &ServerPaths) -> Reply {
        let missing_ok = !self.write && self.input["allowMissing"] == true;
        let root = workspace_root(self.cwd);
        let requested = Path::new(self.relative);
        let absolute = requested.is_absolute();
        let named = if absolute && !self.write {
            requested.to_owned()
        } else {
            if absolute
                || requested
                    .components()
                    .any(|part| matches!(part, Component::Prefix(_) | Component::RootDir))
            {
                return Err(self.outside());
            }
            let joined = lexical_path(&root.join(requested));
            if !joined.starts_with(&root) {
                return Err(self.outside());
            }
            joined
        };
        if network_path(&named) && !named.starts_with(&root) {
            return Err(self.outside());
        }
        let real_root = if absolute {
            root.clone()
        } else {
            match root.canonicalize() {
                Ok(root) => root,
                Err(err) if missing_ok && err.kind() == io::ErrorKind::NotFound => {
                    return Ok(self.absent())
                }
                Err(err) => return Err(self.io_error(&root, "realpath-workspace-root", err)),
            }
        };
        let (target, exists) = resolve_target(&named, missing_ok || self.write)
            .map_err(|err| self.io_error(&named, "realpath-target", err))?;
        if !exists && !self.write {
            return Ok(self.absent());
        }
        let outside = !target.starts_with(&real_root);
        if (outside && network_path(&target)) || internal_path(&target, paths) {
            return Err(self.outside());
        }
        if self.write {
            if outside || git_metadata(&target) || (target != named && git_metadata(&named)) {
                let mut err = self.error(
                    "resolved_path_outside_root",
                    Some(&target),
                    "WorkspaceFilePathEscapeError",
                    format!(
                        "Workspace file '{}' resolves outside workspace root '{}': {}",
                        self.relative,
                        real_root.display(),
                        target.display()
                    ),
                );
                err["resolvedWorkspaceRoot"] = json!(real_root);
                return Err(err);
            }
            return self.save(&real_root, &target);
        }
        let mut result = self.read(&target, READ_LIMIT)?;
        if outside && !absolute {
            result["readOnly"] = json!(true);
        }
        Ok(result)
    }

    fn read(&self, target: &Path, limit: u64) -> Reply {
        let not_file = || {
            self.error(
                "path_not_file",
                Some(target),
                "WorkspacePathNotFileError",
                format!(
                    "Workspace path '{}' in '{}' is not a file: {}",
                    self.relative,
                    self.cwd,
                    target.display()
                ),
            )
        };
        if fs::metadata(target).is_ok_and(|info| !info.is_file()) {
            return Err(not_file());
        }
        let mut options = fs::OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_NOCTTY);
        }
        let file = options
            .open(target)
            .map_err(|err| self.io_error(target, "open", err))?;
        let info = file
            .metadata()
            .map_err(|err| self.io_error(target, "stat", err))?;
        if !info.is_file() {
            return Err(not_file());
        }
        let truncated = info.len() > limit;
        let mut bytes = Vec::new();
        file.take(info.len().min(limit))
            .read_to_end(&mut bytes)
            .map_err(|err| self.io_error(target, "read", err))?;
        let length = if truncated {
            info.len()
        } else {
            bytes.len() as u64
        };
        let contents = if self.base64 {
            general_purpose::STANDARD.encode(bytes)
        } else {
            decode_text(&bytes,truncated).ok_or_else(|| self.error("binary_file",Some(target),"WorkspaceBinaryFileError",
                format!("Workspace file '{}' in '{}' is binary and cannot be previewed as text.", self.relative,self.cwd)))?.to_owned()
        };
        Ok(
            json!({"relativePath":self.relative,"contents":contents,"byteLength":length,"truncated":truncated}),
        )
    }

    fn save(&self, root: &Path, target: &Path) -> Reply {
        let contents = self.input["contents"].as_str().unwrap_or_default();
        // Serialize comparison and replacement of the same file. Use bounded
        // lock tables so opening arbitrary names never retains path entries.
        static PATHS: [Mutex<()>; 64] = [const { Mutex::new(()) }; 64];
        let _path = PATHS[bucket(target)].lock().unwrap();
        let info = fs::metadata(target).ok();
        #[cfg(unix)]
        let _inode = {
            use std::os::unix::fs::MetadataExt;
            static INODES: [Mutex<()>; 64] = [const { Mutex::new(()) }; 64];
            info.as_ref()
                .filter(|m| m.nlink() > 1)
                .map(|m| INODES[bucket((m.dev(), m.ino()))].lock().unwrap())
        };
        if let Some(accepted) = self.input["ifRevisions"].as_array() {
            let changed = || {
                self.error(
                    "changed_on_disk",
                    Some(target),
                    "WorkspaceFileChangedError",
                    format!(
                        "Workspace file '{}' in '{}' changed on disk and was not written: {}",
                        self.relative,
                        self.cwd,
                        target.display()
                    ),
                )
            };
            if info.is_none() {
                return Err(changed());
            }
            let current = self.read(target, COMPARE_LIMIT).map_err(|err| {
                if err["failure"] == "binary_file" {
                    changed()
                } else {
                    err
                }
            })?;
            let text = current["contents"].as_str().unwrap_or_default();
            if current["truncated"] == true
                || (text != contents && !accepted.contains(&json!(revision(text))))
            {
                return Err(changed());
            }
        }
        let mut bytes = if self.base64 {
            let engine = general_purpose::GeneralPurpose::new(
                &base64::alphabet::STANDARD,
                general_purpose::STANDARD
                    .config()
                    .with_decode_allow_trailing_bits(true),
            );
            engine.decode(contents).map_err(|_| {
                self.operation(
                    target,
                    "write-file",
                    "SchemaError",
                    "Expected a valid Base64 string".to_owned(),
                )
            })?
        } else {
            contents.as_bytes().to_vec()
        };
        let mut write = || -> io::Result<()> {
            let mut file = open_for_write(root, target)?;
            let meta = file.metadata()?;
            if !meta.is_file() {
                return Err(io::Error::other("Expected a regular file"));
            }
            if !self.base64 && !bytes.starts_with(b"\xef\xbb\xbf") && meta.len() >= 3 {
                let mut prefix = [0u8; 3];
                file.read_exact(&mut prefix)?;
                file.rewind()?;
                if &prefix == b"\xef\xbb\xbf" {
                    bytes.splice(..0, prefix);
                }
            }
            replace(&mut file, meta.len(), &bytes)
        };
        write().map_err(|err| self.io_error(target, "write-file", err))?;
        Ok(json!({"relativePath":self.relative}))
    }
}

fn bucket(value: impl std::hash::Hash) -> usize {
    use std::hash::Hasher;
    let mut hasher = std::hash::DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish() as usize % 64
}

fn revision(text: &str) -> String {
    format!(
        "{}:{:x}",
        text.encode_utf16().count(),
        Sha256::digest(text.as_bytes())
    )
}

fn decode_text(bytes: &[u8], truncated: bool) -> Option<&str> {
    if bytes.contains(&0) {
        return None;
    }
    let bytes = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
    match std::str::from_utf8(bytes) {
        Ok(text) => Some(text),
        Err(err) if truncated && err.error_len().is_none() => {
            std::str::from_utf8(&bytes[..err.valid_up_to()]).ok()
        }
        Err(_) => None,
    }
}

// Missing leaves are allowed for creation. Never skip an existing dangling
// link while resolving the nearest existing ancestor.
fn resolve_target(path: &Path, allow_missing: bool) -> io::Result<(PathBuf, bool)> {
    for parent in path.ancestors() {
        match fs::canonicalize(parent) {
            Ok(real) if parent == path => return Ok((real, true)),
            Ok(real) => return Ok((real.join(path.strip_prefix(parent).unwrap()), false)),
            Err(err)
                if allow_missing
                    && err.kind() == io::ErrorKind::NotFound
                    && fs::symlink_metadata(parent)
                        .is_err_and(|e| e.kind() == io::ErrorKind::NotFound) =>
            {
                continue
            }
            Err(err) => return Err(err),
        }
    }
    Err(io::ErrorKind::NotFound.into())
}

/// Applied to the resolved target of editor transfers and asset grants, including
/// assets issued before a database move. Leave project files and attachments alone.
pub(crate) fn internal_path(path: &Path, paths: &ServerPaths) -> bool {
    let real = |p: &Path| fs::canonicalize(p).unwrap_or_else(|_| p.to_owned());
    if path.starts_with("/dev/fd") || path.starts_with(real(&paths.secrets)) {
        return true;
    }
    if !path
        .file_name()
        .is_some_and(|n| n.to_string_lossy().to_ascii_lowercase().contains(".sqlite"))
    {
        return false;
    }
    let in_directory = |dir: &Path| path.parent() == Some(real(dir).as_path());
    in_directory(&paths.state_dir)
        || in_directory(&paths.database_dir)
        || path.starts_with(real(&paths.state_dir.join("backups")))
        || paths.live_backup_dir.as_deref().is_some_and(in_directory)
}

fn network_path(path: &Path) -> bool {
    #[cfg(windows)]
    if let Some(Component::Prefix(p)) = path.components().next() {
        return matches!(
            p.kind(),
            std::path::Prefix::UNC(..) | std::path::Prefix::VerbatimUNC(..)
        );
    }
    let _ = path;
    false
}

fn git_metadata(path: &Path) -> bool {
    if path.iter().any(|segment| {
        let raw = segment.to_string_lossy();
        let name = raw
            .split(':')
            .next()
            .unwrap_or_default()
            .trim_end_matches(['.', ' ']);
        name.eq_ignore_ascii_case(".git") || name.eq_ignore_ascii_case("git~1")
    }) {
        return true;
    }
    // Protect renamed bare repositories as well as linked worktrees.
    for dir in path.ancestors().skip(1) {
        let has = |key: &str| match fs::symlink_metadata(dir.join(key)) {
            Ok(_) => true,
            Err(err) => !matches!(
                err.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ),
        };
        if has("HEAD") && (has("commondir") || (has("objects") && has("refs"))) {
            return true;
        }
        if fs::symlink_metadata(dir.join(".git")).is_ok_and(|m| m.is_file()) {
            break;
        }
    }
    false
}

// Walk the resolved directory chain without following links swapped in
// after the containment check. Create missing parents relative to their fd.
#[cfg(unix)]
fn open_for_write(root: &Path, path: &Path) -> io::Result<File> {
    use rustix::fs::{mkdirat, open, openat, Mode, OFlags};
    let flags = OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK;
    let directory = flags | OFlags::RDONLY | OFlags::DIRECTORY;
    let mut fd = open(root, directory, Mode::empty())?;
    let relative = path
        .strip_prefix(root)
        .map_err(|_| io::ErrorKind::PermissionDenied)?;
    let Some(parent) = relative.parent() else {
        return Err(io::ErrorKind::InvalidInput.into());
    };
    for part in parent {
        fd = match openat(&fd, part, directory, Mode::empty()) {
            Err(rustix::io::Errno::NOENT) => {
                match mkdirat(&fd, part, Mode::from_raw_mode(0o777)) {
                    Ok(()) | Err(rustix::io::Errno::EXIST) => {}
                    Err(err) => return Err(err.into()),
                }
                openat(&fd, part, directory, Mode::empty())?
            }
            result => result?,
        };
    }
    Ok(File::from(openat(
        &fd,
        relative.file_name().ok_or(io::ErrorKind::InvalidInput)?,
        flags | OFlags::RDWR | OFlags::CREATE,
        Mode::from_raw_mode(0o666),
    )?))
}

#[cfg(not(unix))]
fn open_for_write(root: &Path, path: &Path) -> io::Result<File> {
    let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    fs::create_dir_all(parent)?;
    if !parent.canonicalize()?.starts_with(root)
        || fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_symlink())
    {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
}

// Keep permissions, hard links and the old bytes until the replacement succeeds.
fn replace(file: &mut File, size: u64, bytes: &[u8]) -> io::Result<()> {
    let mut previous = Vec::new();
    file.take(size.min(bytes.len() as u64))
        .read_to_end(&mut previous)?;
    file.rewind()?;
    if let Err(error) = file
        .write_all(bytes)
        .and_then(|()| file.set_len(bytes.len() as u64))
    {
        file.rewind()?;
        file.write_all(&previous)?;
        file.set_len(size)?;
        return Err(error);
    }
    Ok(())
}

#[cfg(test)]
mod tests;

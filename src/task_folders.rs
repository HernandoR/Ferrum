//! A task folder: the worktree a thread gets of a project whose folder holds several Git
//! repositories, as the reference's `TaskFolders` makes it (`workspaceStrategy.repositories`).
//!
//! The project folder's repositories are found as `WorkspaceFolders.discoverFolders` finds
//! them: direct children whose `.git` is a directory, and the children of a plain child that
//! are, skipping hidden wrappers, Mix dependencies, `node_modules`, a linked worktree or a
//! submodule, the root's `.gitmodules` paths and `t3.json` `ignoreRepositories`. A worktree
//! launch of such a project makes `<worktrees>/<project folder>/<branch>-<hash>`: the project
//! folder's other entries as links to the originals, and each selected repository as a worktree
//! at the same place, on the launch's branch, started at that repository's own branch.
//! The folder is recorded, so `workspace.taskFolder` names it.
//!
//! A project folder that is itself a repository gets its own worktree as the folder, with its
//! repositories' worktrees inside it (`projectIsWorktree`); one that is not gets links.
//! `.code-workspace` folders, tracked folders added by hand and `t3.json` `worktreeLayout`
//! commands are not covered yet.
use crate::local_services::vcs::worktree::WorktreeSettings;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

/// `TASK_FOLDER_DEFAULT_REPOSITORIES_MAX`: a launch that names no repositories takes them all,
/// unless there are more than this.
const DEFAULT_REPOSITORIES_MAX: usize = 8;

/// One repository of a task folder (`TaskFolderRepository`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Repository {
    pub repository_path: String,
    pub worktree_path: String,
    pub name: String,
}

/// A recorded task folder (`TaskFolder`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TaskFolder {
    pub root: String,
    pub project_id: String,
    pub project_root: String,
    pub anchor: String,
    pub project_path: String,
    pub project_is_worktree: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_branch: Option<String>,
    pub repositories: Vec<Repository>,
}

/// What a launch makes: the project's repositories, and the ones selected for worktrees.
#[derive(Clone, Debug)]
pub(crate) struct Plan {
    project_root: PathBuf,
    /// The project folder is a repository: its own worktree is the folder.
    project_is_repository: bool,
    /// Every repository found, selected or not: none of them is linked into the folder.
    tracked: Vec<PathBuf>,
    selected: Vec<PathBuf>,
}

fn hidden_or_skipped(name: &str) -> bool {
    name.starts_with('.') || name == "node_modules"
}

/// A separate Git directory can own history. A linked worktree shares its common directory.
fn owns_history(path: &Path) -> bool {
    let entry = path.join(".git");
    let Ok(meta) = entry.metadata() else {
        return false;
    };
    if meta.is_dir() {
        return true;
    }
    if !meta.is_file() || meta.len() > 1024 * 1024 {
        return false;
    }
    let Ok(file) = std::fs::read_to_string(entry) else {
        return false;
    };
    let Some(target) = file
        .trim_end_matches(['\r', '\n'])
        .strip_prefix("gitdir: ")
        .filter(|s| !s.is_empty())
    else {
        return false;
    };
    let dir = real_path(path).join(target);
    !dir.join("commondir").exists()
        && dir.join("HEAD").is_file()
        && dir.join("objects").is_dir()
        && dir.join("refs").is_dir()
}

fn sorted_children(dir: &Path) -> Vec<PathBuf> {
    let mut children: Vec<PathBuf> = std::fs::read_dir(dir)
        .map(|entries| entries.flatten().map(|e| e.path()).collect())
        .unwrap_or_default();
    // The reference sorts names as JavaScript does (UTF-16 code units); for the names a
    // project folder holds this is byte order.
    children.sort();
    children
}

/// The `.gitmodules` paths of the repository at `root`, as Git reads them.
async fn submodule_paths(root: &Path) -> BTreeSet<PathBuf> {
    gitmodules_paths(root).await.into_iter().collect()
}

/// [`submodule_paths`] in the order the file lists them.
async fn gitmodules_paths(root: &Path) -> Vec<PathBuf> {
    let file = root.join(".gitmodules");
    if !file.is_file() {
        return Vec::new();
    }
    let output = crate::login_shell::tokio_command("git")
        .args(["config", "--file"])
        .arg(&file)
        .args(["--get-regexp", r"^submodule\..*\.path$"])
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(std::process::Stdio::null())
        .output()
        .await;
    let Ok(output) = output else {
        return Vec::new();
    };
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| {
            line.split_once(' ')
                .map(|(_, path)| path.trim_end_matches('/'))
        })
        .map(|path| root.join(path))
        .collect()
}

/// The `.gitmodules` paths of the repository at `root`, relative and `/`-joined.
pub(crate) async fn submodule_relative_paths(root: &Path) -> BTreeSet<String> {
    submodule_paths(root)
        .await
        .into_iter()
        .filter_map(|path| {
            path.strip_prefix(root).ok().map(|relative| {
                relative
                    .components()
                    .map(|c| c.as_os_str().to_string_lossy())
                    .collect::<Vec<_>>()
                    .join("/")
            })
        })
        .collect()
}

/// `WorkspaceFolders.forThread`'s Git folders, then their `submodules`: a task folder's
/// worktrees when `worktree_path` lies in one, none for another worktree, and for a thread in
/// its project folder the Git folders the project holds and tracks; then the initialized
/// submodules inside the thread's folder and each of those, recursively.
pub(crate) async fn thread_repositories(
    data_dir: &Path,
    project_root: &str,
    tracked: &[Value],
    worktree_path: Option<&str>,
) -> Vec<crate::workspace::CheckpointRepository> {
    let folders: Vec<crate::workspace::CheckpointRepository> = match worktree_path {
        Some(worktree_path) => match find_containing(data_dir, worktree_path) {
            Some(folder) => {
                let since = checked_out_since(worktree_path, &folder, tracked).await;
                folder
                    .repositories
                    .into_iter()
                    .map(|repository| crate::workspace::CheckpointRepository {
                        cwd: repository.worktree_path,
                        label: repository.name,
                        repository_path: repository.repository_path,
                    })
                    .chain(since)
                    .collect()
            }
            None => Vec::new(),
        },
        None if project_root.is_empty() => Vec::new(),
        None => list(Path::new(project_root), tracked)
            .await
            .into_iter()
            .filter(|folder| folder["state"] == "git")
            .filter_map(|folder| {
                let path = folder["path"].as_str()?.to_owned();
                Some(crate::workspace::CheckpointRepository {
                    cwd: path.clone(),
                    label: folder["name"].as_str().unwrap_or_default().to_owned(),
                    repository_path: path,
                })
            })
            .collect(),
    };
    // A worktree can outlive its project; its submodules are then named by where they are.
    let own = worktree_path.unwrap_or(project_root);
    if own.is_empty() {
        return folders;
    }
    let identity = if project_root.is_empty() {
        own
    } else {
        project_root
    };
    let mut roots = vec![(PathBuf::from(own), PathBuf::from(identity))];
    roots.extend(folders.iter().map(|folder| {
        (
            PathBuf::from(&folder.cwd),
            PathBuf::from(&folder.repository_path),
        )
    }));
    let mut budget = Budget {
        left: THREAD_SUBMODULES_MAX,
        visited: roots.iter().map(|(path, _)| real_path(path)).collect(),
    };
    let mut found = Vec::new();
    for (path, identity) in &roots {
        submodules_below(path, identity, &mut budget, &mut found).await;
    }
    let taken: BTreeSet<String> = roots.iter().map(|(p, _)| p.display().to_string()).collect();
    found.retain(|folder| !taken.contains(&folder.cwd));
    let mut all = folders;
    all.extend(found);
    all
}

/// `checkedOutSince`: a repository of the project an agent checked out where the task folder
/// would have put it, after the folder was laid out. Only those inside the thread's own folder
/// count (they need no grant); the thread's folder itself does not.
async fn checked_out_since(
    worktree_path: &str,
    folder: &TaskFolder,
    tracked: &[Value],
) -> Vec<crate::workspace::CheckpointRepository> {
    if folder.project_root.is_empty() {
        return Vec::new();
    }
    let cwd = real_path(Path::new(worktree_path));
    let recorded: BTreeSet<&str> = folder
        .repositories
        .iter()
        .flat_map(|repository| {
            [
                repository.repository_path.as_str(),
                repository.worktree_path.as_str(),
            ]
        })
        .collect();
    let anchor = Path::new(&folder.anchor);
    let mut found = Vec::new();
    for entry in list(Path::new(&folder.project_root), tracked).await {
        let (Some(path), Some(name)) = (entry["path"].as_str(), entry["name"].as_str()) else {
            continue;
        };
        let Ok(relative) = Path::new(path).strip_prefix(anchor) else {
            continue;
        };
        if recorded.contains(path) {
            continue;
        }
        let checkout = Path::new(&folder.root).join(relative);
        let checkout_text = checkout.display().to_string();
        if recorded.contains(checkout_text.as_str()) || !checkout.join(".git").exists() {
            continue;
        }
        let real = real_path(&checkout);
        if real == cwd || !real.starts_with(&cwd) {
            continue;
        }
        found.push(crate::workspace::CheckpointRepository {
            cwd: checkout_text,
            label: name.to_owned(),
            repository_path: path.to_owned(),
        });
    }
    found
}

/// `THREAD_SUBMODULES_MAX`: each one costs a status per turn.
const THREAD_SUBMODULES_MAX: usize = 32;

/// One listing's room for submodules: a `.gitmodules` file is untrusted, and one that
/// repeats a path or leads back to its parent would otherwise be walked without end.
struct Budget {
    left: usize,
    visited: BTreeSet<PathBuf>,
}

/// `submodulesBelow`: the initialized submodules `root`'s `.gitmodules` lists, each followed by
/// its own, named after the same path under `identity` (the checkout `root` stands for).
fn submodules_below<'a>(
    root: &'a Path,
    identity: &'a Path,
    budget: &'a mut Budget,
    found: &'a mut Vec<crate::workspace::CheckpointRepository>,
) -> futures_util::future::BoxFuture<'a, ()> {
    Box::pin(async move {
        let mut relatives: Vec<String> = Vec::new();
        for path in gitmodules_paths(root).await {
            let Ok(relative) = path.strip_prefix(root) else {
                continue;
            };
            let relative = relative.display().to_string();
            if !relatives.contains(&relative) {
                relatives.push(relative);
            }
        }
        let real_root = real_path(root);
        for relative in relatives {
            let folder = crate::local_services::vcs::lexical_path(&root.join(&relative));
            let named = crate::local_services::vcs::lexical_path(&identity.join(&relative));
            if folder == root || !folder.starts_with(root) {
                continue;
            }
            // One that was never initialized is an empty folder.
            if budget.left == 0 || !folder.join(".git").exists() {
                continue;
            }
            // A committed link on the way must not lead out of the repository.
            let real = real_path(&folder);
            if !real.starts_with(&real_root) || budget.visited.contains(&real) {
                continue;
            }
            budget.visited.insert(real);
            budget.left -= 1;
            found.push(crate::workspace::CheckpointRepository {
                cwd: folder.display().to_string(),
                label: base_name(&folder),
                repository_path: named.display().to_string(),
            });
            submodules_below(&folder, &named, budget, found).await;
        }
    })
}

/// `t3.json`'s `ignoreRepositories`, as paths under the project folder.
fn ignored(root: &Path) -> Vec<PathBuf> {
    let Ok(text) = std::fs::read_to_string(root.join("t3.json")) else {
        return Vec::new();
    };
    let Ok(config) = serde_json::from_str::<Value>(&text) else {
        return Vec::new();
    };
    config["ignoreRepositories"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(|path| root.join(path.trim_end_matches('/')))
        .collect()
}

/// `PROJECT_TRACKED_FOLDERS_MAX`.
const TRACKED_FOLDERS_MAX: usize = 128;
/// What a folder name may hold (`ProjectTrackedFolder.name`).
const FOLDER_NAME_MAX: usize = 128;

/// `boundedName`: at most [`FOLDER_NAME_MAX`] UTF-16 units, trimmed.
fn bounded_name(name: &str) -> String {
    let mut out = String::new();
    let mut units = 0;
    for c in name.trim_start().chars() {
        units += c.len_utf16();
        if units > FOLDER_NAME_MAX {
            break;
        }
        out.push(c);
    }
    out.trim_end().to_owned()
}

fn base_name(path: &Path) -> String {
    path.file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// `isWithinRoot`: `candidate` is `root` or lies below it.
fn within_root(candidate: &Path, root: &Path) -> bool {
    candidate.starts_with(root)
}

fn real_path(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/// A folder a scan found (`WorkspaceScannedFolder`).
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ScannedFolder {
    pub(crate) path: String,
    pub(crate) name: String,
    pub(crate) is_git_repository: bool,
    pub(crate) source: &'static str,
}

/// `WorkspaceScanFoldersResult`.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Scan {
    pub(crate) workspace_root: String,
    pub(crate) is_git_repository: bool,
    pub(crate) code_workspace_file: Option<String>,
    pub(crate) folders: Vec<ScannedFolder>,
}

/// `readCodeWorkspaceFolders`: the folders a `.code-workspace` file lists, or `None` when it
/// cannot be read.
fn code_workspace_folders(root: &Path, file: &str) -> Option<Vec<(PathBuf, String)>> {
    let text = std::fs::read_to_string(root.join(file)).ok()?;
    let document = crate::provider_status::lenient_json(&text)?;
    if !document.is_object() {
        return None;
    }
    let folders = &document["folders"];
    if !folders.is_null() && !folders.is_array() {
        return None;
    }
    let mut out = Vec::new();
    for folder in folders.as_array().into_iter().flatten() {
        if !folder.is_object()
            || !(folder["path"].is_null() || folder["path"].is_string())
            || !(folder["name"].is_null() || folder["name"].is_string())
        {
            return None;
        }
        let Some(path) = folder["path"]
            .as_str()
            .map(str::trim)
            .filter(|p| !p.is_empty())
        else {
            continue;
        };
        let resolved = crate::local_services::vcs::lexical_path(&root.join(path));
        let named = bounded_name(folder["name"].as_str().unwrap_or_default().trim());
        let name = if named.is_empty() {
            bounded_name(&base_name(&resolved))
        } else {
            named
        };
        out.push((resolved, name));
    }
    Some(out)
}

/// `WorkspaceFolders.scan`: the repositories under `workspace_root` (a child with its own
/// history, or one inside a plain child) and the folders its `.code-workspace` file lists, less
/// submodules and the folder itself, at most `limit` of them.
pub(crate) async fn scan(workspace_root: &str, limit: usize) -> Result<Scan, String> {
    let expanded = crate::provider_status::expand_home(workspace_root.trim());
    let root = crate::local_services::vcs::lexical_path(
        &std::path::absolute(&expanded).unwrap_or_else(|_| PathBuf::from(&expanded)),
    );
    let mut names: Vec<String> = std::fs::read_dir(&root)
        .map_err(|_| format!("Could not read {}.", root.display()))?
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    let (code_workspace_file, listed) = names
        .iter()
        .filter(|name| name.ends_with(".code-workspace"))
        .find_map(|file| code_workspace_folders(&root, file).map(|folders| (file, folders)))
        .unzip();
    let mix = names.iter().any(|name| name == "mix.exs");
    let mut children: Vec<(PathBuf, String)> = Vec::new();
    for name in &names {
        if name == ".git" || name == "node_modules" || (mix && name == "deps") {
            continue;
        }
        let folder = root.join(name);
        if owns_history(&folder) {
            children.push((folder, bounded_name(name)));
        } else if !name.starts_with('.') && !folder.join(".git").exists() {
            for nested in sorted_children(&folder) {
                let nested_name = base_name(&nested);
                if !hidden_or_skipped(&nested_name) && owns_history(&nested) {
                    children.push((nested, bounded_name(&nested_name)));
                }
            }
        }
    }
    let submodules = submodule_paths(&root).await;
    let real_root = real_path(&root);
    let mut seen = BTreeSet::new();
    let mut folders = Vec::new();
    let candidates = listed
        .iter()
        .flatten()
        .map(|(path, name)| (path.clone(), name.clone(), "code-workspace"))
        .chain(
            children
                .into_iter()
                .map(|(path, name)| (path, name, "child")),
        );
    for (path, name, source) in candidates {
        let real = real_path(&path);
        // The scanned folder and its parents are never tracked, however a symlink names them.
        if seen.contains(&real) || within_root(&real_root, &real) {
            continue;
        }
        seen.insert(real);
        if submodules.contains(&path) {
            continue;
        }
        let is_git_repository = path.join(".git").exists();
        if !is_git_repository && !path.exists() {
            continue;
        }
        folders.push(ScannedFolder {
            path: path.display().to_string(),
            name,
            is_git_repository,
            source,
        });
    }
    folders.truncate(limit);
    Ok(Scan {
        workspace_root: root.display().to_string(),
        is_git_repository: root.join(".git").exists(),
        code_workspace_file: code_workspace_file.map(|file| root.join(file).display().to_string()),
        folders,
    })
}

/// `discoverFolders`: the repositories inside a project folder, as a scan finds them, less
/// those its `t3.json` leaves out, each with its name.
pub(crate) async fn discover_named(root: &Path) -> Vec<(PathBuf, String)> {
    let ignored = ignored(root);
    // Everything the scan could find would be dropped.
    if ignored.iter().any(|entry| within_root(root, entry)) {
        return Vec::new();
    }
    let Ok(scan) = scan(&root.display().to_string(), usize::MAX).await else {
        return Vec::new();
    };
    let real_root = real_path(Path::new(&scan.workspace_root));
    scan.folders
        .into_iter()
        .filter(|folder| folder.is_git_repository)
        .map(|folder| (PathBuf::from(folder.path), folder.name))
        .filter(|(path, _)| !ignored.iter().any(|entry| within_root(path, entry)))
        .filter(|(path, _)| {
            let real = real_path(path);
            owns_history(path) && real != real_root && within_root(&real, &real_root)
        })
        .collect()
}

/// The repositories' paths [`discover_named`] finds.
pub(crate) async fn discover(root: &Path) -> Vec<PathBuf> {
    discover_named(root)
        .await
        .into_iter()
        .map(|(path, _)| path)
        .collect()
}

/// `projectFolders`, classified (`WorkspaceFolders.list`): the repositories found inside the
/// project folder now, then the folders someone added (`trackedFolders`).
pub(crate) async fn list(root: &Path, tracked: &[Value]) -> Vec<Value> {
    let discovered = discover_named(root).await;
    let found: BTreeSet<String> = discovered
        .iter()
        .map(|(path, _)| path.display().to_string())
        .collect();
    let added: Vec<&Value> = tracked
        .iter()
        .filter(|folder| folder["discovered"] != true)
        .filter(|folder| !found.contains(folder["path"].as_str().unwrap_or_default()))
        .take(TRACKED_FOLDERS_MAX)
        .collect();
    let room = TRACKED_FOLDERS_MAX - added.len();
    let mut folders: Vec<Value> = discovered
        .into_iter()
        .take(room)
        .map(|(path, name)| json!({"path": path.display().to_string(), "name": name, "discovered": true}))
        .collect();
    folders.extend(added.into_iter().cloned());
    for folder in &mut folders {
        let path = PathBuf::from(folder["path"].as_str().unwrap_or_default());
        folder["state"] = json!(if path.join(".git").exists() {
            "git"
        } else if path.exists() {
            "plain"
        } else {
            "missing"
        });
    }
    folders
}

async fn git_ok(cwd: &Path, args: &[&str]) -> Option<String> {
    let output = crate::login_shell::tokio_command("git")
        .args(args)
        .current_dir(cwd)
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true)
        .output()
        .await
        .ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

async fn has_commit(repository: &Path, revision: &str) -> bool {
    git_ok(
        repository,
        &[
            "rev-parse",
            "--verify",
            "--quiet",
            &format!("{revision}^{{commit}}"),
        ],
    )
    .await
    .is_some()
}

/// `plan`: the task folder a worktree launch of `root` makes, or `None` for a plain worktree
/// (a project folder holding no repositories, with none named).
pub(crate) async fn plan(root: &str, strategy: &Value) -> Result<Option<Plan>, String> {
    let project_root = PathBuf::from(root);
    let project_is_repository = project_root.join(".git").exists();
    let tracked = discover(&project_root).await;
    let requested = strategy.get("repositories").and_then(Value::as_array);
    if tracked.is_empty() && requested.is_none_or(|r| r.is_empty()) {
        return Ok(None);
    }
    let mut selected: Vec<PathBuf> = match requested {
        // All of them, or none above the default limit (a task folder still).
        None if tracked.len() <= DEFAULT_REPOSITORIES_MAX => tracked.clone(),
        None => Vec::new(),
        Some(requested) => {
            let mut chosen = Vec::new();
            for entry in requested {
                let raw = entry["path"].as_str().unwrap_or_default().trim();
                let path = if Path::new(raw).is_absolute() {
                    PathBuf::from(raw)
                } else {
                    project_root.join(raw)
                };
                let real = std::fs::canonicalize(&path).unwrap_or_else(|_| path.clone());
                let found = tracked
                    .iter()
                    .find(|t| std::fs::canonicalize(t).is_ok_and(|r| r == real));
                match found {
                    Some(found) if !chosen.contains(found) => chosen.push(found.clone()),
                    Some(_) => {}
                    None => {
                        return Err(format!("{raw} is not one of this project's repositories."))
                    }
                }
            }
            chosen
        }
    };
    // A repository with no commit yet has nothing to check out.
    let mut with_commits = Vec::new();
    for repository in selected.drain(..) {
        if has_commit(&repository, "HEAD").await {
            with_commits.push(repository);
        }
    }
    Ok(Some(Plan {
        project_root,
        project_is_repository,
        tracked,
        selected: with_commits,
    }))
}

/// `allocateRoot`: `<parent>/<project folder>/<branch prefix>-<hash>`, the first that is free.
fn allocate_root(
    parent: &Path,
    project_id: &str,
    anchor: &Path,
    branch: &str,
) -> std::io::Result<PathBuf> {
    let hash = hex::encode(Sha256::digest(
        format!("{project_id}\0{}\0{branch}", anchor.display()).as_bytes(),
    ));
    let mut prefix = String::new();
    for c in branch.replace('/', "-").chars() {
        if prefix.len() + c.len_utf8() > 23 {
            break;
        }
        prefix.push(c);
    }
    let folder = anchor
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .filter(|n| !n.is_empty())
        .unwrap_or_else(|| "workspace".into());
    let dir = parent.join(folder);
    std::fs::create_dir_all(&dir)?;
    let base = format!("{prefix}-{}", &hash[..16]);
    let mut candidate = dir.join(&base);
    let mut suffix = 2;
    loop {
        match std::fs::create_dir(&candidate) {
            Ok(()) => return Ok(candidate),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                candidate = dir.join(format!("{base}-{suffix}"));
                suffix += 1;
            }
            Err(error) => return Err(error),
        }
    }
}

/// `linkFolder`: `destination` holds a link to each entry of `source` but `.git` and the
/// tracked repositories (a selected one becomes a worktree there; an unselected one is left
/// out); a folder that leads to a tracked repository is made, and looked into.
fn link_folder(
    source: &Path,
    destination: &Path,
    tracked: &[PathBuf],
    skip: Option<&std::ffi::OsStr>,
) -> std::io::Result<()> {
    std::fs::create_dir_all(destination)?;
    for entry in sorted_children(source) {
        let Some(name) = entry.file_name() else {
            continue;
        };
        if name == ".git" || Some(name) == skip || tracked.iter().any(|t| t == &entry) {
            continue;
        }
        let target = destination.join(name);
        if target.exists() || target.is_symlink() {
            continue;
        }
        if tracked.iter().any(|t| t.starts_with(&entry)) {
            link_folder(&entry, &target, tracked, None)?;
        } else {
            #[cfg(unix)]
            std::os::unix::fs::symlink(&entry, &target)?;
            #[cfg(not(unix))]
            return Err(std::io::Error::other("task folders need symbolic links"));
        }
    }
    Ok(())
}

/// `repositoryStart`: where a repository's worktree starts, and the base it records. The
/// launch's base names a branch here when the repository has it (locally or on `origin`);
/// otherwise the repository's own default branch, else its current one.
async fn repository_start(
    repository: &Path,
    base_ref: &str,
    from_origin: bool,
) -> (String, String) {
    let local = base_ref.strip_prefix("refs/heads/").unwrap_or(base_ref);
    let wanted = local.strip_prefix("origin/").unwrap_or(local);
    let exists = |name: String| async move { has_commit(repository, &name).await };
    let branch = if !wanted.is_empty()
        && wanted != "HEAD"
        && (exists(format!("refs/heads/{wanted}")).await
            || exists(format!("refs/remotes/origin/{wanted}")).await)
    {
        Some(wanted.to_owned())
    } else {
        match git_ok(
            repository,
            &[
                "symbolic-ref",
                "--quiet",
                "--short",
                "refs/remotes/origin/HEAD",
            ],
        )
        .await
        {
            Some(default) => Some(
                default
                    .strip_prefix("origin/")
                    .unwrap_or(&default)
                    .to_owned(),
            ),
            None => git_ok(repository, &["symbolic-ref", "--quiet", "--short", "HEAD"]).await,
        }
    };
    let start = match &branch {
        Some(b) if exists(format!("refs/heads/{b}")).await => b.clone(),
        Some(b) if exists(format!("refs/remotes/origin/{b}")).await => format!("origin/{b}"),
        _ => "HEAD".to_owned(),
    };
    if from_origin && start != "HEAD" {
        let name = start.strip_prefix("origin/").unwrap_or(&start).to_owned();
        if git_ok(
            repository,
            &["fetch", "--quiet", "--no-tags", "origin", &name],
        )
        .await
        .is_some()
        {
            if let Some(commit) = git_ok(
                repository,
                &["rev-parse", "--verify", "--quiet", "FETCH_HEAD^{commit}"],
            )
            .await
            {
                return (commit, format!("refs/remotes/origin/{name}"));
            }
        }
    }
    (start.clone(), start)
}

/// Whether `name` would collide with a branch of `repository`: the same, or one nested in it,
/// or one it nests in.
async fn collides(repository: &Path, name: &str) -> bool {
    if has_commit(repository, &format!("refs/heads/{name}")).await {
        return true;
    }
    let parts: Vec<&str> = name.split('/').collect();
    for depth in 1..parts.len() {
        if has_commit(
            repository,
            &format!("refs/heads/{}", parts[..depth].join("/")),
        )
        .await
        {
            return true;
        }
    }
    git_ok(
        repository,
        &[
            "for-each-ref",
            "--count=1",
            "--format=%(refname)",
            &format!("refs/heads/{name}/"),
        ],
    )
    .await
    .is_some_and(|found| !found.is_empty())
}

/// `freeBranchName`: `name`, else `name-2` … `name-50`, the first no repository has.
async fn free_branch_name(repositories: &[PathBuf], name: &str) -> String {
    for attempt in 1..=50 {
        let candidate = if attempt == 1 {
            name.to_owned()
        } else {
            format!("{name}-{attempt}")
        };
        let mut taken = false;
        for repository in repositories {
            if collides(repository, &candidate).await {
                taken = true;
                break;
            }
        }
        if !taken {
            return candidate;
        }
    }
    name.to_owned()
}

/// `create`: the task folder for `plan`, on `branch` (`temporary` when the launch named none,
/// which may then be flattened to `t3-<token>`). Returns the folder and the branch it used.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn create(
    plan: &Plan,
    project_id: &str,
    branch: &str,
    temporary: bool,
    base_ref: &str,
    from_origin: bool,
    project_start: (&str, &str),
    parent: &Path,
    settings: WorktreeSettings<'_>,
) -> Result<(TaskFolder, String), String> {
    let mut branch = branch.to_owned();
    if temporary && branch.contains('/') {
        let first = branch.split('/').next().unwrap_or_default().to_owned();
        let project = plan.project_is_repository.then_some(&plan.project_root);
        for repository in plan.selected.iter().chain(project) {
            if has_commit(repository, &format!("refs/heads/{first}")).await {
                branch = branch.replace('/', "-");
                break;
            }
        }
    }
    // A name the project folder already has is Git's to refuse, as for a single worktree.
    let branch = if plan.project_is_repository && collides(&plan.project_root, &branch).await {
        branch
    } else {
        let mut checked = plan.selected.clone();
        if plan.project_is_repository {
            checked.push(plan.project_root.clone());
        }
        free_branch_name(&checked, &branch).await
    };
    let anchor = plan.project_root.clone();
    let root = allocate_root(parent, project_id, &anchor, &branch)
        .map_err(|e| format!("Could not create the task folder: {e}"))?;
    let mut folder = TaskFolder {
        root: root.display().to_string(),
        project_id: project_id.to_owned(),
        project_root: plan.project_root.display().to_string(),
        anchor: anchor.display().to_string(),
        project_path: root.display().to_string(),
        project_is_worktree: plan.project_is_repository,
        base_branch: match base_ref.trim_ascii() {
            "" | "HEAD" => None,
            name => Some(name.to_owned()),
        },
        repositories: Vec::new(),
    };
    let made = async {
        if plan.project_is_repository {
            // The project's own worktree is the folder, from the launch's base.
            let (start, base) = project_start;
            crate::local_services::vcs::create_worktree_at(
                &plan.project_root.display().to_string(),
                start,
                &branch,
                base,
                &root.display().to_string(),
                settings,
            )
            .await
            .map_err(|error| {
                let detail = error["detail"]
                    .as_str()
                    .or(error["message"].as_str())
                    .unwrap_or("git worktree add failed");
                format!("Could not create the project worktree: {detail}")
            })?;
        } else {
            link_folder(&plan.project_root, &root, &plan.tracked, None)
                .map_err(|e| format!("Could not link the project folder: {e}"))?;
        }
        for repository in &plan.selected {
            let relative = repository.strip_prefix(&anchor).unwrap_or(repository);
            let worktree = root.join(relative);
            // The project's checkout already holds something there (it tracks that path).
            if worktree.is_symlink()
                || std::fs::read_dir(&worktree).is_ok_and(|mut entries| entries.next().is_some())
            {
                continue;
            }
            if let Some(dir) = worktree.parent() {
                std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
            }
            let (start, base) = repository_start(repository, base_ref, from_origin).await;
            let name = repository
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            crate::local_services::vcs::create_worktree_at(
                &repository.display().to_string(),
                &start,
                &branch,
                &base,
                &worktree.display().to_string(),
                settings,
            )
            .await
            .map_err(|error| {
                let detail = error["detail"]
                    .as_str()
                    .or(error["message"].as_str())
                    .unwrap_or("git worktree add failed");
                format!("Could not create the {name} worktree: {detail}")
            })?;
            folder.repositories.push(Repository {
                repository_path: repository.display().to_string(),
                worktree_path: worktree.display().to_string(),
                name,
            });
        }
        Ok::<_, String>(())
    }
    .await;
    if let Err(error) = made {
        // What was made goes again, so a failed launch leaves nothing behind.
        remove(&folder, true, Some(&branch), None).await;
        return Err(error);
    }
    Ok((folder, branch))
}

/// `occupied`: something other than an empty folder is at `target`.
fn occupied(target: &Path) -> bool {
    if !target.exists() {
        return false;
    }
    !target.is_dir()
        || std::fs::read_dir(target).map_or(true, |mut entries| entries.next().is_some())
}

/// `isSubmodule`: the nearest repository above `folder` lists it in its `.gitmodules`.
async fn is_submodule(folder: &Path) -> bool {
    let mut owner = folder.parent();
    while let Some(candidate) = owner {
        if is_repository(candidate) {
            return submodule_paths(candidate).await.contains(folder);
        }
        owner = candidate.parent();
    }
    false
}

/// `openLinkedPath`: makes room for a worktree at `relative` inside a linked folder: a link on
/// the way becomes a real folder linking its other entries. False when a link there leads
/// elsewhere.
fn open_linked_path(source: &Path, target: &Path, relative: &Path) -> std::io::Result<bool> {
    let segments: Vec<_> = relative.components().map(|c| c.as_os_str()).collect();
    let (mut source, mut target) = (source.to_path_buf(), target.to_path_buf());
    for (index, segment) in segments.iter().enumerate() {
        source.push(segment);
        target.push(segment);
        let last = index == segments.len() - 1;
        if let Ok(link) = std::fs::read_link(&target) {
            let resolved = target.parent().map_or(link.clone(), |dir| dir.join(&link));
            if crate::local_services::vcs::lexical_path(&resolved) != source {
                return Ok(false);
            }
            std::fs::remove_file(&target)?;
            if !last {
                link_folder(&source, &target, &[], Some(segments[index + 1]))?;
            }
        } else if !last {
            std::fs::create_dir_all(&target)?;
        }
    }
    Ok(true)
}

/// `TaskFolders.addRepository`: a worktree of one more of the project's repositories in the
/// thread's task folder, on its branch (checked out when the repository has it already).
/// `worktree` and `branch` are the thread's; `project_root` its project's folder.
pub(crate) async fn add_repository(
    data_dir: &Path,
    worktree: Option<&str>,
    branch: Option<&str>,
    project_root: Option<&str>,
    requested: &str,
    from_origin: bool,
    settings: WorktreeSettings<'_>,
) -> Result<TaskFolder, String> {
    let (Some(worktree), Some(recorded_branch)) = (worktree, branch) else {
        return Err("This thread does not work in a worktree.".into());
    };
    let Some(folder) = find_containing(data_dir, worktree) else {
        return Err(format!("\"{worktree}\" is not inside a task folder."));
    };
    // The thread's record lags a rename of its branch, so a checkout says which one it is.
    let checked_out = if folder.project_is_worktree {
        Some(folder.project_path.clone())
    } else {
        folder.repositories.first().map(|r| r.worktree_path.clone())
    };
    let mut branch = recorded_branch.to_owned();
    if let Some(checked_out) = checked_out {
        if let Some(current) = git_ok(
            Path::new(&checked_out),
            &["symbolic-ref", "--quiet", "--short", "HEAD"],
        )
        .await
        {
            branch = current;
        }
    }
    let project_root = PathBuf::from(project_root.unwrap_or(&folder.project_root));
    let repository = crate::local_services::vcs::lexical_path(
        &std::path::absolute(requested).unwrap_or_else(|_| PathBuf::from(requested)),
    );
    if !discover(&project_root).await.contains(&repository) {
        return Err(format!(
            "\"{requested}\" is not a tracked folder of the project."
        ));
    }
    let name = repository
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    if !is_repository(&repository) {
        return Err(format!("\"{requested}\" is not a Git repository."));
    }
    if is_submodule(&repository).await {
        return Err(format!(
            "{name} is a submodule, so it comes with its repository."
        ));
    }
    let repository_path = repository.display().to_string();
    if folder
        .repositories
        .iter()
        .any(|r| r.repository_path == repository_path)
    {
        return Err(format!("{name} already has a worktree in this thread."));
    }
    let anchor = Path::new(&folder.anchor);
    let Ok(relative) = repository.strip_prefix(anchor) else {
        return Err(format!("{name} lies outside the folders this thread's worktree was laid out for. Start a new worktree thread to include it."));
    };
    let worktree_path = Path::new(&folder.root).join(relative);
    let project = Path::new(&folder.project_root);
    let inside_linked_project =
        !folder.project_is_worktree && repository.starts_with(project) && repository != project;
    let was_linked = inside_linked_project && worktree_path.is_symlink();
    let opened = if inside_linked_project {
        open_linked_path(
            project,
            Path::new(&folder.project_path),
            repository.strip_prefix(project).unwrap_or(relative),
        )
        .map_err(|e| format!("Could not prepare the folder: {e}"))?
    } else {
        true
    };
    if !opened || occupied(&worktree_path) {
        return Err(format!(
            "{} already holds files, so no worktree can go there.",
            worktree_path.display()
        ));
    }
    // The link the worktree took the place of comes back when the worktree does not stay.
    let relink = || {
        if was_linked {
            let _ = std::fs::remove_dir(&worktree_path);
            #[cfg(unix)]
            let _ = std::os::unix::fs::symlink(&repository, &worktree_path);
        }
    };
    let existing = has_commit(&repository, &format!("refs/heads/{branch}")).await;
    let target = worktree_path.display().to_string();
    let created = async {
        if let Some(dir) = worktree_path.parent() {
            std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
        }
        if existing {
            // The thread's branch is already there, so it is checked out, not started again.
            crate::local_services::vcs::create_worktree_at(
                &repository_path,
                &branch,
                "",
                "",
                &target,
                settings,
            )
            .await
        } else {
            let (start, base) = repository_start(&repository, "HEAD", from_origin).await;
            crate::local_services::vcs::create_worktree_at(
                &repository_path,
                &start,
                &branch,
                &base,
                &target,
                settings,
            )
            .await
        }
        .map_err(|error| {
            error["detail"]
                .as_str()
                .or(error["message"].as_str())
                .unwrap_or("git worktree add failed")
                .to_owned()
        })
    }
    .await;
    if let Err(detail) = created {
        relink();
        return Err(format!("Could not create the {name} worktree: {detail}"));
    }
    let mut updated = folder.clone();
    updated.repositories.push(Repository {
        repository_path: repository_path.clone(),
        worktree_path: target.clone(),
        name,
    });
    if let Err(error) = put(data_dir, &updated) {
        let mut removal = Removal::default();
        let delete = (!existing).then_some(branch.as_str());
        remove_checkout(&repository_path, &target, true, delete, &mut removal).await;
        relink();
        return Err(format!("Could not record the task folder: {error}"));
    }
    Ok(updated)
}

/// What a removal took away, and what it kept with the reason (`TaskFolderRemoval`).
#[derive(Default)]
pub(crate) struct Removal {
    pub(crate) removed: Vec<String>,
    pub(crate) kept: Vec<(String, String)>,
}

fn depth(path: &str) -> usize {
    Path::new(path).components().count()
}

fn within(inner: &str, outer: &str) -> bool {
    Path::new(inner).starts_with(outer)
}

/// `removeCheckout` and `removeOne`: a checkout that is gone is pruned from its repository.
async fn remove_checkout(
    repository: &str,
    worktree: &str,
    force: bool,
    branch: Option<&str>,
    removal: &mut Removal,
) -> bool {
    if !Path::new(worktree).exists() {
        let _ = git_ok(Path::new(repository), &["worktree", "prune"]).await;
        return true;
    }
    match crate::local_services::vcs::remove_worktree(repository, worktree, force).await {
        Ok(_) => {
            if let Some(branch) = branch {
                let _ = git_ok(Path::new(repository), &["branch", "-D", branch]).await;
            }
            removal.removed.push(worktree.to_owned());
            true
        }
        Err(error) => {
            let reason = error["detail"]
                .as_str()
                .or(error["message"].as_str())
                .unwrap_or("git worktree remove failed");
            removal.kept.push((worktree.to_owned(), reason.to_owned()));
            false
        }
    }
}

/// `TaskFolders.remove`: the repositories' worktrees, deepest first, then the project's own
/// worktree or its links, then the folder. What fails is kept with its reason, and so is
/// whatever holds it. With `data_dir` the record follows the disk (`forget`).
pub(crate) async fn remove(
    folder: &TaskFolder,
    force: bool,
    branch: Option<&str>,
    data_dir: Option<&Path>,
) -> Removal {
    let mut removal = Removal::default();
    let mut remaining = folder.repositories.clone();
    let mut repositories = folder.repositories.clone();
    repositories.sort_by_key(|r| std::cmp::Reverse(depth(&r.worktree_path)));
    for repository in &repositories {
        if removal
            .kept
            .iter()
            .any(|(kept, _)| within(kept, &repository.worktree_path))
        {
            removal.kept.push((
                repository.worktree_path.clone(),
                "holds a repository that was kept".into(),
            ));
            continue;
        }
        let path = &repository.worktree_path;
        if !remove_checkout(
            &repository.repository_path,
            path,
            force,
            branch,
            &mut removal,
        )
        .await
        {
            continue;
        }
        remaining.retain(|r| &r.worktree_path != path);
        if let Some(data_dir) = data_dir {
            let _ = put(
                data_dir,
                &TaskFolder {
                    repositories: remaining.clone(),
                    ..folder.clone()
                },
            );
        }
    }
    let project = &folder.project_path;
    let holds_kept = removal.kept.iter().any(|(kept, _)| within(kept, project));
    if folder.project_is_worktree {
        if holds_kept {
            if Path::new(project).exists() {
                removal
                    .kept
                    .push((project.clone(), "holds a repository that was kept".into()));
            }
        } else {
            remove_checkout(&folder.project_root, project, force, branch, &mut removal).await;
        }
    } else if !holds_kept {
        let mut gone = holds_only_links(Path::new(project)) && remove_links(Path::new(project));
        if !gone && force {
            gone = std::fs::remove_dir_all(project).is_ok();
        }
        if gone {
            removal.removed.push(project.clone());
        } else {
            removal.kept.push((
                project.clone(),
                "has files that exist only in this folder".into(),
            ));
        }
    }
    if removal.kept.is_empty() {
        let root = Path::new(&folder.root);
        let mut gone = remove_links(root);
        if !gone && force {
            gone = std::fs::remove_dir_all(root).is_ok() || !root.exists();
        }
        if !gone {
            removal.kept.push((
                folder.root.clone(),
                "has files that exist only in this folder".into(),
            ));
        } else if let Some(data_dir) = data_dir {
            forget(data_dir, &folder.root);
        }
    }
    removal
}

fn is_repository(path: &Path) -> bool {
    path.join(".git").exists()
}

/// `holdsOnlyLinks`: only links and folders of links are inside.
fn holds_only_links(target: &Path) -> bool {
    if target.is_symlink() || !target.exists() {
        return true;
    }
    if !target.is_dir() || is_repository(target) {
        return false;
    }
    sorted_children(target)
        .iter()
        .all(|entry| holds_only_links(entry))
}

/// `removeLinks`: the links under `target`, and the folders left empty; whether nothing is left.
fn remove_links(target: &Path) -> bool {
    if target.is_symlink() {
        return std::fs::remove_file(target).is_ok();
    }
    if !target.exists() {
        return true;
    }
    if !target.is_dir() || is_repository(target) {
        return false;
    }
    let mut empty = true;
    for entry in sorted_children(target) {
        if !remove_links(&entry) {
            empty = false;
        }
    }
    empty && std::fs::remove_dir(target).is_ok()
}

/// The recorded task folders (`TaskFolderStore`), kept in the server's data folder.
fn store_path(data_dir: &Path) -> PathBuf {
    data_dir.join("task-folders.json")
}

fn read_all(data_dir: &Path) -> Vec<TaskFolder> {
    std::fs::read(store_path(data_dir))
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default()
}

/// Records `folder`, replacing one with its root.
pub(crate) fn put(data_dir: &Path, folder: &TaskFolder) -> std::io::Result<()> {
    let mut all = read_all(data_dir);
    all.retain(|f| f.root != folder.root);
    all.push(folder.clone());
    all.sort_by(|a, b| a.root.cmp(&b.root));
    let bytes = serde_json::to_vec_pretty(&all).map_err(std::io::Error::other)?;
    std::fs::write(store_path(data_dir), bytes)
}

/// Forgets the folder at `root`.
pub(crate) fn forget(data_dir: &Path, root: &str) {
    let mut all = read_all(data_dir);
    let before = all.len();
    all.retain(|f| f.root != root);
    if all.len() != before {
        if let Ok(bytes) = serde_json::to_vec_pretty(&all) {
            let _ = std::fs::write(store_path(data_dir), bytes);
        }
    }
}

/// `findContaining`: the recorded folder whose root is `path` or holds it, the deepest first.
pub(crate) fn find_containing(data_dir: &Path, path: &str) -> Option<TaskFolder> {
    let target = Path::new(path);
    if !target.is_absolute() {
        return None;
    }
    let real = std::fs::canonicalize(target).ok();
    let mut all = read_all(data_dir);
    all.sort_by_key(|f| std::cmp::Reverse(f.root.len()));
    all.into_iter().find(|folder| {
        let root = Path::new(&folder.root);
        let real_root = std::fs::canonicalize(root).ok();
        target.starts_with(root)
            || real.as_deref().is_some_and(|r| {
                r.starts_with(root) || real_root.as_deref().is_some_and(|rr| r.starts_with(rr))
            })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn repository(path: &Path) {
        std::fs::create_dir_all(path).unwrap();
        let git = |args: &[&str]| {
            assert!(
                std::process::Command::new("git") // parity-env: test repository, no server
                    .args(args)
                    .current_dir(path)
                    .env("GIT_CONFIG_GLOBAL", "/dev/null")
                    .env("GIT_CONFIG_NOSYSTEM", "1")
                    .output()
                    .unwrap()
                    .status
                    .success()
            );
        };
        git(&["init", "-qb", "main"]);
        std::fs::write(path.join("README.md"), "x\n").unwrap();
        git(&["add", "."]);
        git(&[
            "-c",
            "user.email=t@example.test",
            "-c",
            "user.name=T",
            "commit",
            "-qm",
            "x",
        ]);
    }

    #[tokio::test]
    async fn a_project_folders_repositories_are_found_as_the_reference_finds_them() {
        let root = std::env::temp_dir().join(format!("t3-tf-{}", crate::platform::uuid_v4()));
        for repo in ["a", "b", "services/api", ".hidden", "node_modules/x"] {
            repository(&root.join(repo));
        }
        // A linked worktree's `.git` is a file: skipped, and not looked into.
        std::fs::create_dir_all(root.join("linked")).unwrap();
        std::fs::write(root.join("linked/.git"), "gitdir: elsewhere\n").unwrap();
        repository(&root.join("vendored"));
        std::fs::write(
            root.join("t3.json"),
            r#"{"ignoreRepositories": ["vendored"]}"#,
        )
        .unwrap();
        std::fs::create_dir_all(root.join("notes")).unwrap();
        let found: Vec<String> = discover(&root)
            .await
            .iter()
            .map(|p| p.strip_prefix(&root).unwrap().display().to_string())
            .collect();
        assert_eq!(found, [".hidden", "a", "b", "services/api"]);
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn a_task_folders_root_is_named_by_its_branch_and_project() {
        let parent =
            std::env::temp_dir().join(format!("t3-tf-root-{}", crate::platform::uuid_v4()));
        let anchor = Path::new("/projects/app");
        let first = allocate_root(
            &parent,
            "project:p",
            anchor,
            "feature/very-long-branch-name-here",
        )
        .unwrap();
        let name = first.file_name().unwrap().to_string_lossy().into_owned();
        assert!(first.starts_with(parent.join("app")));
        assert!(name.starts_with("feature-very-long-branc-"), "{name}");
        assert_eq!(name.len(), "feature-very-long-branc-".len() + 16);
        // The same again is taken: the next is `-2`.
        let second = allocate_root(
            &parent,
            "project:p",
            anchor,
            "feature/very-long-branch-name-here",
        )
        .unwrap();
        assert_eq!(
            second.file_name().unwrap().to_string_lossy(),
            format!("{name}-2")
        );
        std::fs::remove_dir_all(&parent).ok();
    }
}

#[cfg(test)]
mod thread_repository_tests {
    use super::*;

    #[tokio::test]
    async fn a_project_folders_clone_is_a_thread_repository() {
        let root = std::env::temp_dir().join(format!("t3-repos-{}", crate::platform::uuid_v4()));
        let project = root.join("app");
        for repo in [project.clone(), project.join("vendor/lib")] {
            std::fs::create_dir_all(&repo).unwrap();
            let status = std::process::Command::new("git")
                .args(["init", "-q"])
                .arg(&repo)
                .status()
                .unwrap();
            assert!(status.success());
        }
        let found = thread_repositories(&root, &project.display().to_string(), &[], None).await;
        eprintln!("{found:?}");
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].label, "lib");
        std::fs::remove_dir_all(&root).ok();
    }
}

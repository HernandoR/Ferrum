//! Provider runtime mode limits for `server.getProviderRuntimeModeLimits`.
//!
//! This is a file-based discovery probe, not an emulation of the Claude SDK's
//! managed-policy merge engine or a guarantee that Claude will enter Auto.

use super::ProcessEnv;
use crate::{local_services::vcs::lexical_path, settings::schema::trim, AppState};
use serde_json::{json, Value};
use std::{
    ffi::OsStr,
    io::{self, Read},
    path::{Path, PathBuf},
};

const CLAUDE_DRIVER: &str = "claudeAgent";
/// A settings file is decoded in memory, so the probe bounds it; Git metadata
/// is a pointer or a short `gitdir:` line.
const MAX_SETTINGS_BYTES: u64 = 4 * 1024 * 1024;
const MAX_GIT_METADATA_BYTES: u64 = 64 * 1024;

/// Compute the disabled runtime modes for `instanceId` at `cwd`.
pub(crate) async fn runtime_mode_limits(state: &AppState, params: &Value) -> Value {
    let Some(instance_id) = params["instanceId"].as_str() else {
        return json!({ "limits": [] });
    };
    let Some(raw_cwd) = params["cwd"].as_str() else {
        return json!({ "limits": [] });
    };

    let Ok(settings) = state.settings.internal() else {
        return json!({ "limits": [] });
    };
    let entry = &settings["providerInstances"][instance_id];
    let driver = entry["driver"].as_str().or_else(|| {
        crate::server_config::DEFAULTS["providers"]
            .get(instance_id)
            .is_some()
            .then_some(instance_id)
    });
    if driver != Some(CLAUDE_DRIVER)
        || state
            .settings
            .policy
            .provider_denial(CLAUDE_DRIVER)
            .is_some()
    {
        return json!({ "limits": [] });
    }

    let mut env = super::base_env(&[]);
    let user_home = env_home_dir(&env);
    let inherited_config_dir = env.get("CLAUDE_CONFIG_DIR").cloned();
    for variable in entry["environment"].as_array().into_iter().flatten() {
        let (Some(name), Some(value)) = (variable["name"].as_str(), variable["value"].as_str())
        else {
            continue;
        };
        let value = if name == "CLAUDE_CONFIG_DIR" {
            expand_home_with(value, &user_home)
                .to_string_lossy()
                .into_owned()
        } else {
            value.to_owned()
        };
        env.insert(name.to_owned(), value);
    }
    let config = &entry["config"];
    let home_path = config["homePath"].as_str();
    let custom_home = home_path.is_some_and(|path| !trim(path).is_empty())
        || env.get("CLAUDE_CONFIG_DIR") != inherited_config_dir.as_ref();
    let config_dir = resolve_claude_home_dir(home_path, &env, &user_home);
    let scan_cwd = resolve_scan_cwd(state, &settings, raw_cwd, &user_home).await;
    let managed_files = default_managed_files(&env).await;
    let launch_args = config["launchArgs"].as_str().unwrap_or("");

    let reason = evaluate_claude_settings(
        &managed_files,
        &config_dir,
        custom_home,
        &user_home,
        Some(&scan_cwd),
        launch_args,
    )
    .await;

    match reason {
        Some(reason) => json!({ "limits": [{ "mode": "auto", "reason": reason }] }),
        None => json!({ "limits": [] }),
    }
}

/// Evaluate disabled auto mode precedence across Claude settings sources.
/// Precedence order:
/// 1. `managed-settings` (system managed files + `managed-settings.d/*.json` + `<config_dir>/remote-settings.json`)
/// 2. `user-settings` (`<config_dir>/settings.json` + `--settings` from `launchArgs`)
/// 3. `project-settings` (`<cwd>/.claude/settings.json` + `<cwd>/.claude/settings.local.json` + `<repo_root>/.claude/settings.local.json`)
async fn evaluate_claude_settings(
    managed_files: &[PathBuf],
    config_dir: &Path,
    custom_home: bool,
    user_home: &Path,
    scan_cwd: Option<&Path>,
    launch_args: &str,
) -> Option<&'static str> {
    // The reference explicitly decodes these inputs, outside the SDK's settings
    // resolver. A decode/read failure makes the probe inconclusive even if
    // another source would otherwise disable Auto.
    let remote = explicit_settings_file(&config_dir.join("remote-settings.json"), true).await?;
    let user = if custom_home {
        explicit_settings_file(&config_dir.join("settings.json"), true).await?
    } else {
        file_disables_auto_mode(&config_dir.join("settings.json")).await
    };
    let launch = launch_arg_disables_auto_mode(launch_args, user_home, scan_cwd).await?;
    for path in managed_files {
        if file_disables_auto_mode(path).await {
            return Some("managed-settings");
        }
    }
    if remote {
        return Some("managed-settings");
    }

    if user || launch {
        return Some("user-settings");
    }

    if let Some(cwd) = scan_cwd {
        if file_disables_auto_mode(&cwd.join(".claude").join("settings.json")).await {
            return Some("project-settings");
        }
        if file_disables_auto_mode(&cwd.join(".claude").join("settings.local.json")).await {
            return Some("project-settings");
        }
        if let Some(local_root) = find_claude_local_settings_root(cwd).await {
            if !same_path(&local_root, cwd).await
                && !same_path(&local_root, user_home).await
                && file_disables_auto_mode(&local_root.join(".claude").join("settings.local.json"))
                    .await
            {
                return Some("project-settings");
            }
        }
    }

    None
}

fn env_home_dir(env: &ProcessEnv) -> PathBuf {
    let name = if cfg!(windows) { "USERPROFILE" } else { "HOME" };
    env.get(name)
        .map(String::as_str)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(super::home_dir)
}

fn expand_home_with(raw: &str, home: &Path) -> PathBuf {
    if raw == "~" {
        return home.to_path_buf();
    }
    if let Some(rest) = raw.strip_prefix("~/").or_else(|| raw.strip_prefix("~\\")) {
        return home.join(rest);
    }
    PathBuf::from(raw)
}

fn make_absolute(path: &Path) -> PathBuf {
    let abs = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    lexical_path(&abs)
}

fn resolve_claude_home_dir(
    configured_home: Option<&str>,
    env: &ProcessEnv,
    user_home: &Path,
) -> PathBuf {
    if let Some(raw) = configured_home.map(trim).filter(|s| !s.is_empty()) {
        return make_absolute(&expand_home_with(raw, user_home));
    }
    if let Some(raw) = env
        .get("CLAUDE_CONFIG_DIR")
        .map(String::as_str)
        .map(trim)
        .filter(|s| !s.is_empty())
    {
        return make_absolute(Path::new(raw));
    }
    make_absolute(&user_home.join(".claude"))
}

async fn same_path(left: &Path, right: &Path) -> bool {
    let left_canon = tokio::fs::canonicalize(left)
        .await
        .unwrap_or_else(|_| make_absolute(left));
    let right_canon = tokio::fs::canonicalize(right)
        .await
        .unwrap_or_else(|_| make_absolute(right));
    left_canon == right_canon
}

fn managed_worktrees_directories(
    state: &AppState,
    settings: &Value,
    user_home: &Path,
) -> Vec<PathBuf> {
    let mut directories = vec![make_absolute(&state.paths.worktrees)];
    for raw in settings["worktreesDirectory"].as_str().into_iter().chain(
        settings["previousWorktreesDirectories"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str),
    ) {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let path = expand_home_with(trimmed, user_home);
        if path.is_absolute() {
            let normalized = make_absolute(&path);
            if normalized.parent().is_some() {
                directories.push(normalized);
            }
        }
    }
    directories
}

/// Like Git, resolve symlinks in the nearest existing ancestor of a missing
/// worktree. The reference requires exactly `managed-root/project/branch`.
async fn real_location(path: &Path) -> PathBuf {
    for ancestor in path.ancestors() {
        if let Ok(real) = tokio::fs::canonicalize(ancestor).await {
            return real.join(path.strip_prefix(ancestor).expect("path ancestor"));
        }
    }
    path.to_path_buf()
}

async fn is_managed_worktree(path: &Path, roots: &[PathBuf]) -> bool {
    if !path.is_absolute() || lexical_path(path).as_os_str() != path.as_os_str() {
        return false;
    }
    let real = real_location(path).await;
    for root in roots {
        let root = real_location(root).await;
        if root.parent().is_some()
            && real
                .strip_prefix(&root)
                .is_ok_and(|tail| tail.components().count() == 2)
        {
            return true;
        }
    }
    false
}

async fn resolve_scan_cwd(
    state: &AppState,
    settings: &Value,
    raw_cwd: &str,
    user_home: &Path,
) -> PathBuf {
    let candidate = PathBuf::from(raw_cwd);
    // Only a missing managed worktree with a matching branch can use its
    // project's root. An unrelated missing path stays the requested cwd.
    if !matches!(tokio::fs::try_exists(&candidate).await, Ok(false))
        || !is_managed_worktree(
            &candidate,
            &managed_worktrees_directories(state, settings, user_home),
        )
        .await
    {
        return candidate;
    }
    let workspace_root = {
        let store = state.store.read().await;
        let mut threads: Vec<_> = store.threads.values().collect();
        threads.sort_by(|a, b| (a.archived, &a.id).cmp(&(b.archived, &b.id)));
        threads
            .into_iter()
            .find(|thread| {
                let row = thread.stored_row();
                !store.deleted_thread_ids.contains(&thread.id)
                    && row["deletedAt"].is_null()
                    && !row["branch"].is_null()
                    && row["worktreePath"].as_str() == Some(raw_cwd)
            })
            .and_then(|thread| {
                store
                    .project_rows
                    .get(&thread.project_id)
                    .filter(|project| project["deletedAt"].is_null())
                    .and_then(|project| project["workspaceRoot"].as_str())
                    .map(PathBuf::from)
            })
    };
    workspace_root.unwrap_or(candidate)
}

async fn default_managed_files(env: &ProcessEnv) -> Vec<PathBuf> {
    collect_managed_files(
        super::claude_skills::managed_settings_paths(env),
        super::claude_skills::managed_directory(env),
    )
    .await
}

async fn collect_managed_files(
    base_paths: Vec<PathBuf>,
    managed_dir: Option<PathBuf>,
) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut drop_in_dirs = Vec::new();

    for path in base_paths {
        if let Some(parent) = path.parent() {
            let drop_in = parent.join("managed-settings.d");
            if !drop_in_dirs.contains(&drop_in) {
                drop_in_dirs.push(drop_in);
            }
        }
        if !files.contains(&path) {
            files.push(path);
        }
    }
    if let Some(dir) = managed_dir {
        let drop_in = dir.join("managed-settings.d");
        if !drop_in_dirs.contains(&drop_in) {
            drop_in_dirs.push(drop_in);
        }
    }

    for drop_in_dir in drop_in_dirs {
        let Ok(mut entries) = tokio::fs::read_dir(&drop_in_dir).await else {
            continue;
        };
        let mut drop_ins = Vec::new();
        while let Ok(Some(entry)) = entries.next_entry().await {
            let path = entry.path();
            if entry.file_name().to_string_lossy().starts_with('.')
                || path.extension().and_then(OsStr::to_str) != Some("json")
            {
                continue;
            }
            if tokio::fs::metadata(&path)
                .await
                .is_ok_and(|meta| meta.is_file())
            {
                drop_ins.push(path);
            }
        }
        drop_ins.sort();
        for path in drop_ins {
            if !files.contains(&path) {
                files.push(path);
            }
        }
    }

    files
}

fn parse_launch_settings_arg(launch_args: &str) -> Option<String> {
    let tokens = super::claude_skills::tokenize_cli_args(launch_args);
    let mut latest: Option<String> = None;
    let mut index = 0;
    while index < tokens.len() {
        let token = &tokens[index];
        if token == "--" {
            break;
        }
        if token == "--append-system-prompt" {
            index += if index + 1 < tokens.len() { 2 } else { 1 };
            continue;
        }
        if token == "--settings" {
            if let Some(value) = tokens.get(index + 1).filter(|v| !v.starts_with("--")) {
                latest = Some(value.clone());
                index += 2;
                continue;
            }
            latest = Some(String::new());
        } else if let Some(value) = token.strip_prefix("--settings=") {
            latest = Some(value.to_owned());
        }
        index += 1;
    }
    latest
}

async fn launch_arg_disables_auto_mode(
    launch_args: &str,
    user_home: &Path,
    scan_cwd: Option<&Path>,
) -> Option<bool> {
    let Some(raw) = parse_launch_settings_arg(launch_args) else {
        return Some(false);
    };
    let raw = trim(&raw);
    if raw.is_empty() {
        return None;
    }
    if raw.starts_with('{') {
        return decode_explicit_settings(raw);
    }
    let expanded = expand_home_with(raw, user_home);
    let resolved = if expanded.is_absolute() {
        expanded
    } else if let Some(cwd) = scan_cwd {
        cwd.join(expanded)
    } else {
        expanded
    };
    explicit_settings_file(&resolved, false).await
}

async fn find_claude_local_settings_root(cwd: &Path) -> Option<PathBuf> {
    if cfg!(windows) {
        return None;
    }
    for dir in cwd.ancestors() {
        let dot_git = dir.join(".git");
        let Ok(meta) = tokio::fs::metadata(&dot_git).await else {
            continue;
        };
        if meta.is_dir() {
            return Some(dir.to_path_buf());
        }
        if meta.is_file() {
            let Ok(text) = read_probe_file(dot_git, MAX_GIT_METADATA_BYTES).await else {
                return Some(dir.to_path_buf());
            };
            let gitdir_raw = text.lines().find_map(|line| {
                line.trim()
                    .strip_prefix("gitdir:")
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            });
            let Some(gitdir_raw) = gitdir_raw else {
                return Some(dir.to_path_buf());
            };
            let gitdir_path = Path::new(gitdir_raw);
            let gitdir = if gitdir_path.is_absolute() {
                gitdir_path.to_path_buf()
            } else {
                dir.join(gitdir_path)
            };
            if let Ok(common_text) =
                read_probe_file(gitdir.join("commondir"), MAX_GIT_METADATA_BYTES).await
            {
                let common_raw = common_text.trim();
                if !common_raw.is_empty() {
                    let common_path = Path::new(common_raw);
                    let resolved_common = lexical_path(&if common_path.is_absolute() {
                        common_path.to_path_buf()
                    } else {
                        gitdir.join(common_path)
                    });
                    if resolved_common.file_name() == Some(OsStr::new(".git")) {
                        if let Some(root) = resolved_common.parent() {
                            return Some(root.to_path_buf());
                        }
                    }
                }
            }
            return Some(dir.to_path_buf());
        }
    }
    None
}

/// Read a settings or Git metadata file for the probe. Links that resolve to a
/// regular file still work; a special entry (FIFO, socket, device) is rejected
/// without blocking, the opened handle is checked again, and the read stays
/// capped even if the file grows after the metadata check. Missing paths keep
/// `NotFound`, while every other rejection is `InvalidData`.
async fn read_probe_file(path: PathBuf, max_bytes: u64) -> io::Result<String> {
    tokio::task::spawn_blocking(move || {
        let unsupported = || io::Error::new(io::ErrorKind::InvalidData, "not a regular file");
        let oversized = || io::Error::new(io::ErrorKind::InvalidData, "probe file too large");
        // Resolve links first, so a symlinked settings file keeps working, then
        // open that resolved path without following a link swapped in after it.
        let path = std::fs::canonicalize(path)?;
        let mut options = std::fs::OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_NOCTTY);
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            // FILE_FLAG_OPEN_REPARSE_POINT: don't follow a link swapped in.
            options.custom_flags(0x0020_0000);
        }
        let meta = std::fs::symlink_metadata(&path)?;
        if !meta.is_file() {
            return Err(unsupported());
        }
        if meta.len() > max_bytes {
            return Err(oversized());
        }
        let file = options.open(&path)?;
        if !file.metadata()?.is_file() {
            return Err(unsupported());
        }
        let mut text = String::new();
        file.take(max_bytes + 1).read_to_string(&mut text)?;
        if text.len() as u64 > max_bytes {
            return Err(oversized());
        }
        Ok(text)
    })
    .await
    .map_err(io::Error::other)?
}

async fn file_disables_auto_mode(path: &Path) -> bool {
    let Ok(text) = read_probe_file(path.to_path_buf(), MAX_SETTINGS_BYTES).await else {
        return false;
    };
    json_disables_auto_mode(&text)
}

async fn explicit_settings_file(path: &Path, allow_missing: bool) -> Option<bool> {
    match read_probe_file(path.to_path_buf(), MAX_SETTINGS_BYTES).await {
        Ok(text) => decode_explicit_settings(&text),
        Err(error) if allow_missing && error.kind() == io::ErrorKind::NotFound => Some(false),
        Err(_) => None,
    }
}

fn json_disables_auto_mode(text: &str) -> bool {
    let stripped = text.strip_prefix('\u{feff}').unwrap_or(text);
    let Some(value) = super::lenient_json(stripped) else {
        return false;
    };
    is_auto_disabled(&value)
}

/// `ClaudeBypassSettings` allows unknown keys, but rejects invalid values of
/// the known fields (including malformed bypass settings).
fn decode_explicit_settings(text: &str) -> Option<bool> {
    fn valid(value: &Value, key: &str) -> bool {
        value
            .get(key)
            .is_none_or(|value| value == "disable" || value == false)
    }
    let value = super::lenient_json(text.strip_prefix('\u{feff}').unwrap_or(text))?;
    (value.is_object()
        && valid(&value, "disableAutoMode")
        && value.get("permissions").is_none_or(|permissions| {
            permissions.is_object()
                && valid(permissions, "disableAutoMode")
                && valid(permissions, "disableBypassPermissionsMode")
        }))
    .then(|| is_auto_disabled(&value))
}

fn is_auto_disabled(value: &Value) -> bool {
    value.get("disableAutoMode").and_then(Value::as_str) == Some("disable")
        || value
            .get("permissions")
            .and_then(|perms| perms.get("disableAutoMode"))
            .and_then(Value::as_str)
            == Some("disable")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{auth_service::Session, Project, Thread};
    use std::{fs, sync::Arc};
    use tempfile::TempDir;

    async fn evaluate_mode_limits(
        managed_files: &[PathBuf],
        config_dir: &Path,
        user_home: &Path,
        scan_cwd: Option<&Path>,
        launch_args: &str,
    ) -> Option<&'static str> {
        evaluate_claude_settings(
            managed_files,
            config_dir,
            true,
            user_home,
            scan_cwd,
            launch_args,
        )
        .await
    }

    fn write_file(path: &Path, contents: &str) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(path, contents).unwrap();
    }

    async fn test_app_state(root: &Path, settings_json: Value) -> Arc<AppState> {
        let data_dir = root.join("data");
        fs::create_dir_all(&data_dir).unwrap();
        fs::write(
            data_dir.join("settings.json"),
            serde_json::to_vec(&settings_json).unwrap(),
        )
        .unwrap();
        AppState::new(&data_dir, Vec::new()).await.unwrap()
    }

    #[test]
    fn resolves_claude_home_with_precedence_and_tilde() {
        let user_home = PathBuf::from("/tmp/user-home");
        let mut env = ProcessEnv::new();
        assert_eq!(
            resolve_claude_home_dir(None, &env, &user_home),
            PathBuf::from("/tmp/user-home/.claude")
        );

        env.insert(
            "CLAUDE_CONFIG_DIR".into(),
            " /tmp/env-claude-config ".into(),
        );
        assert_eq!(
            resolve_claude_home_dir(None, &env, &user_home),
            PathBuf::from("/tmp/env-claude-config")
        );

        // Literal `~` is kept in CLAUDE_CONFIG_DIR when relative paths resolve, while `homePath` expands `~`.
        assert_eq!(
            resolve_claude_home_dir(Some("~/.claude-work"), &env, &user_home),
            PathBuf::from("/tmp/user-home/.claude-work")
        );
    }

    #[tokio::test]
    async fn precedence_prefers_managed_then_user_then_project() {
        let tmp = TempDir::new().unwrap();
        let managed = tmp.path().join("etc/claude-code/managed-settings.json");
        let config_dir = tmp.path().join("claude-home");
        let user_home = tmp.path().join("user-home");
        let project = tmp.path().join("workspace");
        fs::create_dir_all(&config_dir).unwrap();
        fs::create_dir_all(&user_home).unwrap();
        fs::create_dir_all(&project).unwrap();

        write_file(
            &project.join(".claude/settings.json"),
            r#"{"disableAutoMode":"disable"}"#,
        );
        assert_eq!(
            evaluate_mode_limits(
                std::slice::from_ref(&managed),
                &config_dir,
                &user_home,
                Some(&project),
                ""
            )
            .await,
            Some("project-settings")
        );

        write_file(
            &config_dir.join("settings.json"),
            r#"{"permissions":{"disableAutoMode":"disable"}}"#,
        );
        assert_eq!(
            evaluate_mode_limits(
                std::slice::from_ref(&managed),
                &config_dir,
                &user_home,
                Some(&project),
                ""
            )
            .await,
            Some("user-settings")
        );

        write_file(
            &config_dir.join("remote-settings.json"),
            r#"{"disableAutoMode":"disable"}"#,
        );
        assert_eq!(
            evaluate_mode_limits(
                std::slice::from_ref(&managed),
                &config_dir,
                &user_home,
                Some(&project),
                ""
            )
            .await,
            Some("managed-settings")
        );

        fs::remove_file(config_dir.join("remote-settings.json")).unwrap();
        write_file(&managed, r#"{"disableAutoMode":"disable"}"#);
        assert_eq!(
            evaluate_mode_limits(&[managed], &config_dir, &user_home, Some(&project), "").await,
            Some("managed-settings")
        );
    }

    #[tokio::test]
    async fn custom_home_does_not_leak_ambient_user_home() {
        let tmp = TempDir::new().unwrap();
        let user_home = tmp.path().join("user-home");
        let custom_home = tmp.path().join("custom-claude");
        let project = tmp.path().join("workspace");
        fs::create_dir_all(&custom_home).unwrap();
        fs::create_dir_all(&project).unwrap();

        write_file(
            &user_home.join(".claude/settings.json"),
            r#"{"disableAutoMode":"disable"}"#,
        );
        write_file(&custom_home.join("settings.json"), r#"{}"#);

        assert_eq!(
            evaluate_mode_limits(&[], &custom_home, &user_home, Some(&project), "").await,
            None
        );

        write_file(
            &custom_home.join("settings.json"),
            r#"{"disableAutoMode":"disable"}"#,
        );
        assert_eq!(
            evaluate_mode_limits(&[], &custom_home, &user_home, Some(&project), "").await,
            Some("user-settings")
        );
    }

    #[tokio::test]
    async fn launch_args_settings_supports_inline_file_tilde_append_prompt_and_double_dash() {
        let tmp = TempDir::new().unwrap();
        let config_dir = tmp.path().join("claude-home");
        let user_home = tmp.path().join("user-home");
        let project = tmp.path().join("workspace");
        fs::create_dir_all(&config_dir).unwrap();
        fs::create_dir_all(&user_home).unwrap();
        fs::create_dir_all(&project).unwrap();

        assert_eq!(
            evaluate_mode_limits(
                &[],
                &config_dir,
                &user_home,
                Some(&project),
                r#"--settings '{"disableAutoMode":"disable"}'"#,
            )
            .await,
            Some("user-settings")
        );

        assert_eq!(
            evaluate_mode_limits(
                &[],
                &config_dir,
                &user_home,
                Some(&project),
                r#"--settings='{"permissions":{"disableAutoMode":"disable"}}'"#,
            )
            .await,
            Some("user-settings")
        );

        write_file(
            &project.join("custom/settings.json"),
            r#"{"disableAutoMode":"disable"}"#,
        );
        assert_eq!(
            evaluate_mode_limits(
                &[],
                &config_dir,
                &user_home,
                Some(&project),
                "--settings custom/settings.json",
            )
            .await,
            Some("user-settings")
        );

        write_file(
            &user_home.join("tilde-settings.json"),
            r#"{"disableAutoMode":"disable"}"#,
        );
        assert_eq!(
            evaluate_mode_limits(
                &[],
                &config_dir,
                &user_home,
                Some(&project),
                "--settings ~/tilde-settings.json",
            )
            .await,
            Some("user-settings")
        );

        // `--append-system-prompt` consumes the following token, and `--` stops flag scanning.
        assert_eq!(
            evaluate_mode_limits(
                &[],
                &config_dir,
                &user_home,
                Some(&project),
                "--append-system-prompt --settings -- --settings custom/settings.json",
            )
            .await,
            None
        );
    }

    #[tokio::test]
    async fn project_local_and_git_worktree_main_checkout_local_settings_are_checked() {
        let tmp = TempDir::new().unwrap();
        let config_dir = tmp.path().join("claude-home");
        let user_home = tmp.path().join("user-home");
        let main_repo = tmp.path().join("main-repo");
        let worktree = tmp.path().join("worktrees/feat-1");
        fs::create_dir_all(&config_dir).unwrap();
        fs::create_dir_all(&user_home).unwrap();
        fs::create_dir_all(main_repo.join(".git/worktrees/feat-1")).unwrap();
        fs::create_dir_all(&worktree).unwrap();
        write_file(
            &worktree.join(".git"),
            &format!(
                "gitdir: {}\n",
                main_repo.join(".git/worktrees/feat-1").display()
            ),
        );
        write_file(
            &main_repo.join(".git/worktrees/feat-1/commondir"),
            "../..\n",
        );

        write_file(
            &main_repo.join(".claude/settings.local.json"),
            r#"{"permissions":{"disableAutoMode":"disable"}}"#,
        );
        assert_eq!(
            evaluate_mode_limits(&[], &config_dir, &user_home, Some(&worktree), "").await,
            if cfg!(windows) {
                None
            } else {
                Some("project-settings")
            }
        );

        fs::remove_file(main_repo.join(".claude/settings.local.json")).unwrap();
        write_file(
            &worktree.join(".claude/settings.local.json"),
            r#"{"disableAutoMode":"disable"}"#,
        );
        assert_eq!(
            evaluate_mode_limits(&[], &config_dir, &user_home, Some(&worktree), "").await,
            Some("project-settings")
        );
    }

    #[tokio::test]
    async fn malformed_explicit_settings_make_the_probe_inconclusive() {
        let tmp = TempDir::new().unwrap();
        let config_dir = tmp.path().join("claude-home");
        let user_home = tmp.path().join("user-home");
        let project = tmp.path().join("workspace");
        write_file(
            &project.join(".claude/settings.json"),
            r#"{"disableAutoMode":"disable"}"#,
        );

        let evaluate =
            |args| evaluate_mode_limits(&[], &config_dir, &user_home, Some(&project), args);
        assert_eq!(evaluate("").await, Some("project-settings"));
        for (file, malformed) in [
            ("remote-settings.json", "{ invalid json !!!"),
            (
                "settings.json",
                r#"{"disableAutoMode":"disable","permissions":{"disableBypassPermissionsMode":true}}"#,
            ),
        ] {
            let path = config_dir.join(file);
            write_file(&path, malformed);
            assert_eq!(evaluate("").await, None, "{file}");
            fs::remove_file(path).unwrap();
        }
        write_file(
            &config_dir.join("remote-settings.json"),
            r#"{"disableAutoMode":false,"permissions":{"disableAutoMode":false}}"#,
        );
        assert_eq!(evaluate("").await, Some("project-settings"));
        for invalid in [
            "--settings missing.json",
            r#"--settings '{"disableAutoMode":true}'"#,
            r#"--settings '{"disableAutoMode":"disable"}' --settings --verbose"#,
        ] {
            assert_eq!(evaluate(invalid).await, None, "{invalid}");
        }
    }

    #[tokio::test]
    async fn unsupported_or_oversized_settings_keep_the_source_fallback_rules() {
        let tmp = TempDir::new().unwrap();
        let config_dir = tmp.path().join("claude-home");
        let project = tmp.path().join("workspace");
        let project_file = project.join(".claude/settings.json");
        let local_file = project.join(".claude/settings.local.json");
        let remote = config_dir.join("remote-settings.json");

        // An oversized project file is inconclusive for that file only.
        write_file(
            &project_file,
            &format!(
                r#"{{"disableAutoMode":"disable"}}{}"#,
                " ".repeat(MAX_SETTINGS_BYTES as usize)
            ),
        );
        let evaluate = || evaluate_mode_limits(&[], &config_dir, tmp.path(), Some(&project), "");
        assert_eq!(evaluate().await, None);
        write_file(&local_file, r#"{"disableAutoMode":"disable"}"#);
        assert_eq!(evaluate().await, Some("project-settings"));

        // An unsupported explicit source is a read failure, not a missing
        // optional file, and stays inconclusive over the project match.
        fs::create_dir_all(&remote).unwrap();
        assert_eq!(evaluate().await, None);
        fs::remove_dir(&remote).unwrap();
        fs::rename(&project_file, &remote).unwrap();
        assert_eq!(evaluate().await, None);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn probe_reads_regular_symlink_targets_and_rejects_special_entries() {
        use std::os::unix::ffi::OsStrExt;

        let tmp = TempDir::new().unwrap();
        let target = tmp.path().join("shared-settings.json");
        let link = tmp.path().join("linked.json");
        write_file(&target, "{}");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        assert_eq!(read_probe_file(link.clone(), 2).await.unwrap(), "{}");
        assert_eq!(
            read_probe_file(link, 1).await.unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );

        // A FIFO would block an ordinary open; the probe rejects it instead.
        let fifo = tmp.path().join("settings.fifo");
        let fifo_name = std::ffi::CString::new(fifo.as_os_str().as_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(fifo_name.as_ptr(), 0o600) }, 0);
        assert_eq!(
            read_probe_file(fifo, MAX_SETTINGS_BYTES)
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            read_probe_file(PathBuf::from("/dev/null"), MAX_SETTINGS_BYTES)
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );

        // The probe still follows a settings symlink that resolves to a file.
        let config_dir = tmp.path().join("claude-home");
        let project = tmp.path().join("workspace");
        write_file(&target, r#"{"disableAutoMode":"disable"}"#);
        fs::create_dir_all(project.join(".claude")).unwrap();
        std::os::unix::fs::symlink(&target, project.join(".claude/settings.json")).unwrap();
        assert_eq!(
            evaluate_mode_limits(&[], &config_dir, tmp.path(), Some(&project), "").await,
            Some("project-settings")
        );
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn oversized_git_metadata_keeps_the_worktree_local_settings_root() {
        let tmp = TempDir::new().unwrap();
        let main = tmp.path().join("main");
        let worktree = tmp.path().join("worktree");
        let gitdir = main.join(".git/worktrees/branch");
        let pointer = worktree.join(".git");
        let commondir = gitdir.join("commondir");
        let valid_pointer = format!("gitdir: {}\n", gitdir.display());
        write_file(&pointer, &valid_pointer);
        write_file(&commondir, "../..\n");
        assert_eq!(find_claude_local_settings_root(&worktree).await, Some(main));

        // Unreadable metadata falls back to the worktree itself, as an
        // unreadable `.git` pointer already does.
        write_file(
            &commondir,
            &format!("../..{}", " ".repeat(MAX_GIT_METADATA_BYTES as usize)),
        );
        assert_eq!(
            find_claude_local_settings_root(&worktree).await.as_deref(),
            Some(worktree.as_path())
        );
        write_file(&commondir, "../..\n");
        write_file(
            &pointer,
            &format!(
                "{valid_pointer}{}",
                " ".repeat(MAX_GIT_METADATA_BYTES as usize)
            ),
        );
        assert_eq!(
            find_claude_local_settings_root(&worktree).await,
            Some(worktree)
        );
    }

    #[tokio::test]
    async fn runtime_mode_limits_filters_drivers_and_resolves_custom_instance_and_scan_cwd() {
        let tmp = TempDir::new().unwrap();
        let custom_home = tmp.path().join("custom-claude");
        let project_root = tmp.path().join("repo");
        let missing_subdir = project_root.join("apps/missing");
        fs::create_dir_all(&custom_home).unwrap();
        fs::create_dir_all(&project_root).unwrap();

        write_file(
            &project_root.join(".claude/settings.json"),
            r#"{"disableAutoMode":"disable"}"#,
        );

        let state = test_app_state(
            tmp.path(),
            json!({
                "providerInstances": {
                    "claude-work": {
                        "id": "claude-work",
                        "driver": "claudeAgent",
                        "label": "Claude Work",
                        "enabled": true,
                        "config": {
                            "homePath": custom_home.to_string_lossy()
                        }
                    },
                    "claude-env": {
                        "id": "claude-env",
                        "driver": "claudeAgent",
                        "label": "Claude Env",
                        "enabled": true,
                        "environment": [
                            { "name": "CLAUDE_CONFIG_DIR", "value": custom_home.to_string_lossy() }
                        ]
                    },
                    "codex-work": {
                        "id": "codex-work",
                        "driver": "codex",
                        "label": "Codex Work",
                        "enabled": true
                    }
                }
            }),
        )
        .await;

        // Non-claude drivers and unknown instances always return `[]`.
        assert_eq!(
            runtime_mode_limits(
                &state,
                &json!({
                    "instanceId": "codex",
                    "cwd": project_root.to_string_lossy(),
                }),
            )
            .await,
            json!({ "limits": [] })
        );
        assert_eq!(
            runtime_mode_limits(
                &state,
                &json!({
                    "instanceId": "codex-work",
                    "cwd": project_root.to_string_lossy(),
                }),
            )
            .await,
            json!({ "limits": [] })
        );
        assert_eq!(
            runtime_mode_limits(
                &state,
                &json!({
                    "instanceId": "unknown-instance",
                    "cwd": project_root.to_string_lossy(),
                }),
            )
            .await,
            json!({ "limits": [] })
        );

        // A missing path outside the managed worktree directories keeps its cwd.
        assert_eq!(
            runtime_mode_limits(
                &state,
                &json!({
                    "instanceId": "claude-work",
                    "cwd": missing_subdir.to_string_lossy(),
                }),
            )
            .await,
            json!({ "limits": [] })
        );

        // Instance CLAUDE_CONFIG_DIR resolves user settings from custom_home.
        write_file(
            &custom_home.join("settings.json"),
            r#"{"disableAutoMode":"disable"}"#,
        );
        assert_eq!(
            runtime_mode_limits(
                &state,
                &json!({
                    "instanceId": "claude-env",
                    "cwd": project_root.to_string_lossy(),
                }),
            )
            .await,
            json!({ "limits": [{ "mode": "auto", "reason": "user-settings" }] })
        );
    }

    #[tokio::test]
    async fn runtime_mode_limits_maps_missing_managed_worktree_via_project_workspace_root() {
        let tmp = TempDir::new().unwrap();
        let project_root = tmp.path().join("main-project");
        fs::create_dir_all(&project_root).unwrap();
        write_file(
            &project_root.join(".claude/settings.json"),
            r#"{"disableAutoMode":"disable"}"#,
        );

        let custom_home = tmp.path().join("clean-claude-home");
        fs::create_dir_all(&custom_home).unwrap();
        let state = test_app_state(
            tmp.path(),
            json!({
                "providerInstances": {
                    "claude-clean": {
                        "id": "claude-clean",
                        "driver": "claudeAgent",
                        "label": "Claude Clean",
                        "enabled": true,
                        "config": {
                            "homePath": custom_home.to_string_lossy()
                        }
                    }
                }
            }),
        )
        .await;

        let missing_worktree = state.paths.worktrees.join("proj/missing-wt");
        {
            let mut store = state.store.write().await;
            let project_id = "proj-1".to_owned();
            store.projects.insert(
                project_id.clone(),
                Project {
                    id: project_id.clone(),
                    name: "demo".into(),
                    path: project_root.to_string_lossy().into_owned(),
                    created_at: 1,
                },
            );
            store.project_rows.insert(
                project_id.clone(),
                json!({
                    "id": project_id,
                    "title": "demo",
                    "workspaceRoot": project_root.to_string_lossy(),
                    "deletedAt": null
                }),
            );
            store.threads.insert(
                "thread-1".into(),
                Thread {
                    row: json!({
                        "id": "thread-1",
                        "projectId": "proj-1",
                        "branch": "feat/wt",
                        "worktreePath": missing_worktree.to_string_lossy(),
                        "deletedAt": null
                    }),
                    id: "thread-1".into(),
                    project_id: "proj-1".into(),
                    title: "t".into(),
                    cwd: missing_worktree.to_string_lossy().into_owned(),
                    status: "idle".into(),
                    messages: Vec::new(),
                    runs: Vec::new(),
                    created_at: 1,
                    archived: false,
                    settled: false,
                    snoozed_until: None,
                    pinned: false,
                    unread: false,
                    tags: Vec::new(),
                    checkpoints: Vec::new(),
                    repository_checkpoints: Vec::new(),
                    link_requests: Vec::new(),
                    context_handoffs: Vec::new(),
                    context_transfers: Vec::new(),
                    handoff_items: Vec::new(),
                    inherited_items: Vec::new(),
                    provider: Box::default(),
                    stored: None,
                    revision: 0,
                },
            );
        }

        assert_eq!(
            runtime_mode_limits(
                &state,
                &json!({
                    "instanceId": "claude-clean",
                    "cwd": missing_worktree.to_string_lossy(),
                }),
            )
            .await,
            json!({ "limits": [{ "mode": "auto", "reason": "project-settings" }] })
        );

        state
            .store
            .write()
            .await
            .threads
            .get_mut("thread-1")
            .unwrap()
            .row["branch"] = Value::Null;
        assert_eq!(
            runtime_mode_limits(
                &state,
                &json!({
                    "instanceId": "claude-clean",
                    "cwd": missing_worktree.to_string_lossy(),
                }),
            )
            .await,
            json!({ "limits": [] })
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn managed_worktree_paths_check_real_root_and_exact_depth() {
        let tmp = TempDir::new().unwrap();
        let managed = tmp.path().join("managed");
        fs::create_dir(&managed).unwrap();
        let alias = tmp.path().join("alias");
        std::os::unix::fs::symlink(&managed, &alias).unwrap();
        let roots = [managed];
        assert!(is_managed_worktree(&alias.join("repo/branch"), &roots).await);
        assert!(!is_managed_worktree(&alias.join("repo/branch/subdir"), &roots).await);
        assert!(!is_managed_worktree(&alias.join("other/../repo/branch"), &roots).await);
    }

    #[tokio::test]
    async fn managed_drop_in_files_disable_auto_mode() {
        let tmp = TempDir::new().unwrap();
        let managed_dir = tmp.path().join("etc/claude-code");
        let managed_file = managed_dir.join("managed-settings.json");
        let drop_in_dir = managed_dir.join("managed-settings.d");
        write_file(&drop_in_dir.join("00-readme.txt"), "not json");
        write_file(
            &drop_in_dir.join(".ignored.json"),
            r#"{"disableAutoMode":"disable"}"#,
        );
        write_file(&drop_in_dir.join("10-empty.json"), "{}");
        write_file(
            &drop_in_dir.join("20-disable.json"),
            r#"{"permissions":{"disableAutoMode":"disable"}}"#,
        );

        let files = collect_managed_files(vec![managed_file.clone()], Some(managed_dir)).await;
        assert_eq!(
            files,
            vec![
                managed_file,
                drop_in_dir.join("10-empty.json"),
                drop_in_dir.join("20-disable.json"),
            ]
        );

        assert_eq!(
            evaluate_mode_limits(
                &files,
                &tmp.path().join("claude-home"),
                &tmp.path().join("user-home"),
                None,
                "",
            )
            .await,
            Some("managed-settings")
        );
    }

    #[test]
    fn dispatch_validation_for_runtime_mode_limits() {
        let session: Session = serde_json::from_value(json!({
            "id": "s1",
            "permissions": ["orchestration:read"],
            "method": "bearer-access-token",
            "expires": i64::MAX,
            "owner": true
        }))
        .unwrap();

        assert_eq!(
            crate::dispatch::check(
                &session,
                "server.getProviderRuntimeModeLimits",
                &json!({"instanceId": "\u{feff}claude-work ", "cwd": " /tmp\u{feff}"})
            )
            .ok()
            .flatten(),
            Some(json!({"instanceId": "claude-work", "cwd": "/tmp"}))
        );

        for bad in [
            json!({"cwd": "/tmp"}),
            json!({"instanceId": "claudeAgent"}),
            json!({"instanceId": 42, "cwd": "/tmp"}),
            json!({"instanceId": "   ", "cwd": "/tmp"}),
            json!({"instanceId": "1bad", "cwd": "/tmp"}),
            json!({"instanceId": "bad/id", "cwd": "/tmp"}),
            json!({"instanceId": "a".repeat(65), "cwd": "/tmp"}),
            json!({"instanceId": "claudeAgent", "cwd": 123}),
            json!({"instanceId": "claudeAgent", "cwd": "   "}),
        ] {
            assert!(
                crate::dispatch::check(&session, "server.getProviderRuntimeModeLimits", &bad)
                    .is_err(),
                "expected invalid params to be rejected: {bad}"
            );
        }
    }
}

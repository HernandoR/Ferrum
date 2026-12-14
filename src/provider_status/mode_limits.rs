//! Provider runtime mode limits for `server.getProviderRuntimeModeLimits`.

use super::ProcessEnv;
use crate::AppState;
use serde_json::{json, Value};
use std::{
    ffi::OsStr,
    path::{Component, Path, PathBuf},
};

const CLAUDE_DRIVER: &str = "claudeAgent";

/// Compute the disabled runtime modes for `instanceId` at `cwd`.
pub(crate) async fn runtime_mode_limits(state: &AppState, params: &Value) -> Value {
    let Some(instance_id) = params["instanceId"]
        .as_str()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return json!({ "limits": [] });
    };
    let Some(raw_cwd) = params["cwd"]
        .as_str()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return json!({ "limits": [] });
    };

    let settings = state.settings.internal().unwrap_or_default();
    let entry = &settings["providerInstances"][instance_id];
    let driver = entry["driver"].as_str().or_else(|| {
        crate::server_config::DEFAULTS["providers"]
            .get(instance_id)
            .is_some()
            .then_some(instance_id)
    });
    if driver != Some(CLAUDE_DRIVER) {
        return json!({ "limits": [] });
    }

    let instance_env = instance_env_pairs(entry);
    let env = super::base_env(&instance_env);
    let user_home = env_home_dir(&env);
    let config = &entry["config"];
    let config_dir = resolve_claude_home_dir(config["homePath"].as_str(), &env, &user_home);
    let scan_cwd = resolve_scan_cwd(state, &settings, raw_cwd, &user_home).await;
    let managed_files = default_managed_files(&env).await;
    let launch_args = config["launchArgs"].as_str().unwrap_or("");

    let reason = evaluate_mode_limits(
        &managed_files,
        &config_dir,
        &user_home,
        scan_cwd.as_deref(),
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
async fn evaluate_mode_limits(
    managed_files: &[PathBuf],
    config_dir: &Path,
    user_home: &Path,
    scan_cwd: Option<&Path>,
    launch_args: &str,
) -> Option<&'static str> {
    for path in managed_files {
        if file_disables_auto_mode(path).await {
            return Some("managed-settings");
        }
    }
    if file_disables_auto_mode(&config_dir.join("remote-settings.json")).await {
        return Some("managed-settings");
    }

    if file_disables_auto_mode(&config_dir.join("settings.json")).await {
        return Some("user-settings");
    }
    if launch_arg_disables_auto_mode(launch_args, user_home, scan_cwd).await {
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

fn instance_env_pairs(entry: &Value) -> Vec<(String, String)> {
    if let Some(array) = entry["environment"].as_array() {
        return array
            .iter()
            .filter_map(|item| {
                let name = item["name"].as_str()?.trim();
                let value = item["value"].as_str()?;
                (!name.is_empty()).then(|| (name.to_owned(), value.to_owned()))
            })
            .collect();
    }
    if let Some(map) = entry["environment"].as_object() {
        return map
            .iter()
            .filter_map(|(name, value)| {
                let name = name.trim();
                let value = value.as_str()?;
                (!name.is_empty()).then(|| (name.to_owned(), value.to_owned()))
            })
            .collect();
    }
    Vec::new()
}

fn env_home_dir(env: &ProcessEnv) -> PathBuf {
    env.get("HOME")
        .map(String::as_str)
        .map(str::trim)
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
    lexical_normalize(&abs)
}

fn resolve_claude_home_dir(
    configured_home: Option<&str>,
    env: &ProcessEnv,
    user_home: &Path,
) -> PathBuf {
    if let Some(raw) = configured_home.map(str::trim).filter(|s| !s.is_empty()) {
        return make_absolute(&expand_home_with(raw, user_home));
    }
    if let Some(raw) = env
        .get("CLAUDE_CONFIG_DIR")
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return make_absolute(Path::new(raw));
    }
    make_absolute(&user_home.join(".claude"))
}

fn lexical_normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(prefix) => out.push(prefix.as_os_str()),
            Component::RootDir => out.push(component.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    out.push("..");
                }
            }
            Component::Normal(part) => out.push(part),
        }
    }
    out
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

async fn resolve_scan_cwd(
    state: &AppState,
    settings: &Value,
    raw_cwd: &str,
    user_home: &Path,
) -> Option<PathBuf> {
    let candidate = expand_home_with(raw_cwd, user_home);
    if tokio::fs::metadata(&candidate)
        .await
        .is_ok_and(|meta| meta.is_dir())
    {
        return Some(candidate);
    }

    let candidate_abs = candidate.is_absolute().then(|| make_absolute(&candidate));
    let managed_dirs = managed_worktrees_directories(state, settings, user_home);
    let is_managed_worktree = candidate_abs
        .as_ref()
        .is_some_and(|abs| managed_dirs.iter().any(|root| abs.starts_with(root)));

    let store_workspace_root = {
        let store = state.store.read().await;
        let matches_worktree = |row: &Value| {
            let Some(wt) = row["worktreePath"].as_str() else {
                return false;
            };
            if wt == raw_cwd {
                return true;
            }
            if let Some(ref abs) = candidate_abs {
                let wt_path = expand_home_with(wt, user_home);
                if wt_path.is_absolute() {
                    return make_absolute(&wt_path) == *abs;
                }
            }
            false
        };

        let mut fallback: Option<String> = None;
        let mut matched: Option<String> = None;
        for (thread_id, thread) in &store.threads {
            if store.deleted_thread_ids.contains(thread_id) {
                continue;
            }
            let row = thread.stored_row();
            if !row["deletedAt"].is_null() || !matches_worktree(&row) {
                continue;
            }
            let Some(project_row) = store
                .project_rows
                .get(&thread.project_id)
                .filter(|project| project["deletedAt"].is_null())
            else {
                continue;
            };
            let root = project_row["workspaceRoot"]
                .as_str()
                .or_else(|| {
                    store
                        .projects
                        .get(&thread.project_id)
                        .map(|project| project.path.as_str())
                })
                .map(str::trim)
                .filter(|path| !path.is_empty());
            let Some(root) = root else {
                continue;
            };
            if !row["branch"].is_null() {
                matched = Some(root.to_owned());
                break;
            }
            if fallback.is_none() {
                fallback = Some(root.to_owned());
            }
        }
        matched.or(fallback)
    };

    if let Some(root) = store_workspace_root {
        let root_path = expand_home_with(&root, user_home);
        if tokio::fs::metadata(&root_path)
            .await
            .is_ok_and(|meta| meta.is_dir())
        {
            return Some(root_path);
        }
    }

    if is_managed_worktree {
        return None;
    }

    if candidate.is_absolute() {
        let user_home_norm = make_absolute(user_home);
        for ancestor in candidate.ancestors().skip(1) {
            if ancestor.parent().is_none() {
                continue;
            }
            if make_absolute(ancestor) == user_home_norm {
                continue;
            }
            if tokio::fs::metadata(ancestor)
                .await
                .is_ok_and(|meta| meta.is_dir())
            {
                return Some(ancestor.to_path_buf());
            }
        }
    }

    None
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
            if path.extension().and_then(OsStr::to_str) != Some("json") {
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
            if let Some(value) = tokens.get(index + 1) {
                latest = Some(value.clone());
                index += 2;
                continue;
            }
        } else if let Some(value) = token.strip_prefix("--settings=") {
            latest = Some(value.to_owned());
        }
        index += 1;
    }
    latest
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

async fn launch_arg_disables_auto_mode(
    launch_args: &str,
    user_home: &Path,
    scan_cwd: Option<&Path>,
) -> bool {
    let Some(raw) = parse_launch_settings_arg(launch_args) else {
        return false;
    };
    if raw.starts_with('{') {
        return json_disables_auto_mode(&raw);
    }
    let expanded = expand_home_with(&raw, user_home);
    let resolved = if expanded.is_absolute() {
        expanded
    } else if let Some(cwd) = scan_cwd {
        cwd.join(expanded)
    } else {
        return false;
    };
    file_disables_auto_mode(&resolved).await
}

async fn find_claude_local_settings_root(cwd: &Path) -> Option<PathBuf> {
    for dir in cwd.ancestors() {
        let dot_git = dir.join(".git");
        let Ok(meta) = tokio::fs::metadata(&dot_git).await else {
            continue;
        };
        if meta.is_dir() {
            return Some(dir.to_path_buf());
        }
        if meta.is_file() {
            let Ok(text) = tokio::fs::read_to_string(&dot_git).await else {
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
            if let Ok(common_text) = tokio::fs::read_to_string(gitdir.join("commondir")).await {
                let common_raw = common_text.trim();
                if !common_raw.is_empty() {
                    let common_path = Path::new(common_raw);
                    let resolved_common = lexical_normalize(&if common_path.is_absolute() {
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

async fn file_disables_auto_mode(path: &Path) -> bool {
    let Ok(text) = tokio::fs::read_to_string(path).await else {
        return false;
    };
    json_disables_auto_mode(&text)
}

fn json_disables_auto_mode(text: &str) -> bool {
    let stripped = text.strip_prefix('\u{feff}').unwrap_or(text);
    let Some(value) = super::lenient_json(stripped) else {
        return false;
    };
    is_auto_disabled(&value)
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
            Some("project-settings")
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
    async fn ignores_malformed_unreadable_directory_and_false_settings() {
        let tmp = TempDir::new().unwrap();
        let config_dir = tmp.path().join("claude-home");
        let user_home = tmp.path().join("user-home");
        let project = tmp.path().join("workspace");
        fs::create_dir_all(config_dir.join("settings.json")).unwrap(); // Directory, not a file
        fs::create_dir_all(&user_home).unwrap();
        fs::create_dir_all(&project).unwrap();

        write_file(
            &config_dir.join("remote-settings.json"),
            "{ invalid json !!!",
        );
        write_file(
            &project.join(".claude/settings.json"),
            r#"{"disableAutoMode": false, "permissions": {"disableAutoMode": "enable"}}"#,
        );

        assert_eq!(
            evaluate_mode_limits(
                &[tmp.path().join("missing-managed.json")],
                &config_dir,
                &user_home,
                Some(&project),
                "--settings /nonexistent/settings.json",
            )
            .await,
            None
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

        // Missing subdir resolves via nearest existing ancestor to `project_root`.
        assert_eq!(
            runtime_mode_limits(
                &state,
                &json!({
                    "instanceId": "claude-work",
                    "cwd": missing_subdir.to_string_lossy(),
                }),
            )
            .await,
            json!({ "limits": [{ "mode": "auto", "reason": "project-settings" }] })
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
    }

    #[tokio::test]
    async fn managed_drop_in_files_disable_auto_mode() {
        let tmp = TempDir::new().unwrap();
        let managed_dir = tmp.path().join("etc/claude-code");
        let managed_file = managed_dir.join("managed-settings.json");
        let drop_in_dir = managed_dir.join("managed-settings.d");
        write_file(&drop_in_dir.join("00-readme.txt"), "not json");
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

        assert!(crate::dispatch::check(
            &session,
            "server.getProviderRuntimeModeLimits",
            &json!({"instanceId": "claude-work", "cwd": "/tmp"})
        )
        .is_ok());

        for bad in [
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

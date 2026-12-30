//! Thread handoff across linked environments, workspace moves, and HTML
//! preview theme subscriptions for T3 Code v0.1.15 parity.
//!
//! Platform-neutral types and validation compile on both native and `workers`
//! (wasm32) builds; native RPC handlers and git bundle helpers are gated behind
//! `#[cfg(feature = "native")]`.
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, LazyLock, Mutex,
};

/// Refusal message when a thread arrived over a limited (non-full-access) link
/// and has not yet been adopted by a user on this environment.
pub(crate) const STILL_FENCED: &str =
    "This thread arrived over a limited link. Its user here makes it a normal thread before it can move on.";

/// Refusal message when background subagents are still active in the thread.
pub(crate) const SUBAGENTS_STILL_WORK: &str =
    "Background subagents are still working in this thread. Move it once they finish, or stop them.";

/// Default continuation prompt when moving a thread with git work.
pub(crate) const DEFAULT_CONTINUATION: &str =
    "This thread was just moved here from another machine, with its conversation and its uncommitted work. Continue where it left off.";

/// Default continuation prompt when moving a conversation without git work.
#[cfg(feature = "native")]
const CONVERSATION_ONLY_CONTINUATION: &str =
    "This thread was moved here with its conversation. Continue where it left off.";

/// `OrchestrationV2ThreadHandoff` in the reference contracts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "lowercase")]
pub enum OrchestrationV2ThreadHandoff {
    #[serde(rename_all = "camelCase")]
    Pending {
        handoff_id: String,
        environment_id: String,
        label: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        project_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        continuation_prompt: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        accepted_at: Option<String>,
    },
    #[serde(rename_all = "camelCase")]
    Departing {
        handoff_id: String,
        environment_id: String,
        label: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        project_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        continuation_prompt: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        confirming_import: Option<bool>,
        /// Reuse this exact upload when confirming an import after a lost reply.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sent_scratch: Option<String>,
    },
    #[serde(rename_all = "camelCase")]
    Departed {
        handoff_id: String,
        environment_id: String,
        label: String,
        thread_id: String,
    },
    #[serde(rename_all = "camelCase")]
    Failed {
        handoff_id: String,
        environment_id: String,
        label: String,
        last_error: String,
    },
}

/// `ThreadHandoffError` in the reference contracts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ThreadHandoffError {
    pub reason: &'static str,
    pub message: String,
}

impl ThreadHandoffError {
    pub(crate) fn new(reason: &'static str, message: impl Into<String>) -> Self {
        Self {
            reason,
            message: message.into(),
        }
    }
    pub(crate) fn not_found() -> Self {
        Self::new("not_found", "The thread was not found.")
    }
    pub(crate) fn to_json(&self) -> Value {
        json!({
            "_tag": "ThreadHandoffError",
            "reason": self.reason,
            "message": self.message,
        })
    }
}

/// `linkOriginIsFenced`: a thread that arrived over a link below full-access
/// stays fenced until adopted by a user on this machine.
pub(crate) fn link_origin_is_fenced(origin: &Value) -> bool {
    origin.is_object()
        && origin["access"].as_str() != Some("full-access")
        && origin["adopted"] != true
}

/// `isMovedThreadId`: whether `thread_id` was created by importing a moved thread.
pub(crate) fn is_moved_thread_id(thread_id: &str) -> bool {
    thread_id.starts_with("thread:import:")
}

/// `threadMoveMessageId`: deterministic continuation message id for an imported thread.
pub(crate) fn thread_move_message_id(thread_id: &str) -> String {
    format!("{thread_id}:continue")
}

/// Deterministic thread id for an import (`ThreadImportService.importedThreadId`).
pub(crate) fn imported_thread_id(
    source_environment_id: &str,
    source_thread_id: &str,
    handoff_id: &str,
) -> String {
    let digest = Sha256::digest(
        format!("{source_environment_id}\n{source_thread_id}\n{handoff_id}").as_bytes(),
    );
    let encoded = hex::encode(digest);
    format!("thread:import:{}", &encoded[..32])
}

/// `HtmlPreviewTheme` in the reference contracts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HtmlPreviewTheme {
    pub appearance: String,
    pub colors: HashMap<String, String>,
}

/// Validates `{ threadId, theme }` for `subscribeHtmlPreviewTheme`.
pub(crate) fn validate_preview_theme_payload(
    params: &Value,
) -> Result<(String, HtmlPreviewTheme), String> {
    let thread_id = match params.get("threadId") {
        None => return Err("Missing key\n  at [\"threadId\"]".into()),
        Some(Value::String(s)) if !s.trim().is_empty() => s.trim().to_owned(),
        Some(_) => return Err("Expected a non-blank string\n  at [\"threadId\"]".into()),
    };
    let Some(theme_obj) = params.get("theme").and_then(Value::as_object) else {
        return Err(if params.get("theme").is_none() {
            "Missing key\n  at [\"theme\"]".into()
        } else {
            "Expected object\n  at [\"theme\"]".into()
        });
    };
    let appearance = match theme_obj.get("appearance").and_then(Value::as_str) {
        Some(a @ ("dark" | "light")) => a.to_owned(),
        _ => {
            return Err("Expected \"dark\" | \"light\"\n  at [\"theme\"][\"appearance\"]".into());
        }
    };
    let Some(colors_obj) = theme_obj.get("colors").and_then(Value::as_object) else {
        return Err(if theme_obj.get("colors").is_none() {
            "Missing key\n  at [\"theme\"][\"colors\"]".into()
        } else {
            "Expected object\n  at [\"theme\"][\"colors\"]".into()
        });
    };
    if colors_obj.len() > 48 {
        return Err("Expected at most 48 theme colors\n  at [\"theme\"][\"colors\"]".into());
    }
    static KEY_RE: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r"^--[a-z0-9-]{1,40}$").expect("regex"));
    static COLOR_RE: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(
            r"(?i)^(?:#[\da-f]{3,8}|[a-z]+|(?:rgba?|hsla?|oklch|oklab|lch|lab|hwb|color)\([a-z\d.,%+ /-]+\))$",
        )
        .expect("regex")
    });
    let mut colors = HashMap::with_capacity(colors_obj.len());
    for (key, value) in colors_obj {
        if !KEY_RE.is_match(key) {
            return Err(format!(
                "Expected a CSS custom property name\n  at [\"theme\"][\"colors\"][{key:?}]"
            ));
        }
        let Some(color) = value.as_str() else {
            return Err(format!(
                "Expected string\n  at [\"theme\"][\"colors\"][{key:?}]"
            ));
        };
        if color.len() > 96 || !COLOR_RE.is_match(color) {
            return Err(format!(
                "Expected a valid CSS color\n  at [\"theme\"][\"colors\"][{key:?}]"
            ));
        }
        colors.insert(key.clone(), color.to_owned());
    }
    Ok((thread_id, HtmlPreviewTheme { appearance, colors }))
}

/// Active viewer preview themes per thread (`ThreadViewers.previewThemes`).
/// Removing the newest viewer restores the previous viewer's palette.
#[derive(Default)]
pub(crate) struct PreviewThemes {
    next_id: AtomicU64,
    active: Mutex<HashMap<String, Vec<(u64, HtmlPreviewTheme)>>>,
}

impl PreviewThemes {
    pub(crate) fn watch(
        self: &Arc<Self>,
        thread_id: String,
        theme: HtmlPreviewTheme,
    ) -> PreviewThemeGuard {
        let token = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.active
            .lock()
            .expect("preview themes lock")
            .entry(thread_id.clone())
            .or_default()
            .push((token, theme));
        PreviewThemeGuard {
            registry: self.clone(),
            thread_id,
            token,
        }
    }

    pub(crate) fn current(&self, thread_id: &str) -> Option<HtmlPreviewTheme> {
        self.active
            .lock()
            .expect("preview themes lock")
            .get(thread_id)
            .and_then(|entries| entries.last().map(|(_, theme)| theme.clone()))
    }
}

/// Drops a viewer's theme entry when its `subscribeHtmlPreviewTheme` stream ends.
pub(crate) struct PreviewThemeGuard {
    registry: Arc<PreviewThemes>,
    thread_id: String,
    token: u64,
}

impl Drop for PreviewThemeGuard {
    fn drop(&mut self) {
        let mut guard = self.registry.active.lock().expect("preview themes lock");
        if let Some(entries) = guard.get_mut(&self.thread_id) {
            entries.retain(|(id, _)| *id != self.token);
            if entries.is_empty() {
                guard.remove(&self.thread_id);
            }
        }
    }
}

/// `ThreadWorkspaceDestination` in the reference contracts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum WorkspaceDestination {
    Project { project_id: String },
    Scratch,
    Directory { path: String },
    ProjectDirectory { path: String },
}

pub(crate) fn parse_workspace_destination(
    params: &Value,
) -> Result<(String, WorkspaceDestination), String> {
    let thread_id = match params.get("threadId") {
        None => return Err("Missing key\n  at [\"threadId\"]".into()),
        Some(Value::String(s)) if !s.trim().is_empty() => s.trim().to_owned(),
        Some(_) => return Err("Expected a non-blank string\n  at [\"threadId\"]".into()),
    };
    let Some(target) = params.get("target").and_then(Value::as_object) else {
        return Err(if params.get("target").is_none() {
            "Missing key\n  at [\"target\"]".into()
        } else {
            "Expected object\n  at [\"target\"]".into()
        });
    };
    let kind = target.get("type").and_then(Value::as_str);
    let destination = match kind {
        Some("scratch") => WorkspaceDestination::Scratch,
        Some("project") => match target.get("projectId").and_then(Value::as_str) {
            Some(id) if !id.trim().is_empty() => WorkspaceDestination::Project {
                project_id: id.trim().to_owned(),
            },
            _ => {
                return Err("Expected a non-blank string\n  at [\"target\"][\"projectId\"]".into());
            }
        },
        Some("directory") => match target.get("path").and_then(Value::as_str) {
            Some(path) if !path.trim().is_empty() => WorkspaceDestination::Directory {
                path: path.trim().to_owned(),
            },
            _ => return Err("Expected a non-blank string\n  at [\"target\"][\"path\"]".into()),
        },
        Some("project-directory") => match target.get("path").and_then(Value::as_str) {
            Some(path) if !path.trim().is_empty() => WorkspaceDestination::ProjectDirectory {
                path: path.trim().to_owned(),
            },
            _ => return Err("Expected a non-blank string\n  at [\"target\"][\"path\"]".into()),
        },
        _ => {
            return Err(
                "Expected { readonly \"type\": \"project\", ... } | { readonly \"type\": \"scratch\" } | { readonly \"type\": \"directory\", ... } | { readonly \"type\": \"project-directory\", ... }\n  at [\"target\"]"
                    .into(),
            );
        }
    };
    Ok((thread_id, destination))
}

/// Validates `source.handoffId` against path-traversal and git ref/option-injection characters.
pub(crate) fn validate_handoff_id(id: &str) -> Result<(), String> {
    if id.is_empty() || id.len() > 128 {
        return Err("Expected a non-blank handoffId (<= 128 bytes)".into());
    }
    if id == "."
        || id == ".."
        || id.starts_with('-')
        || id.starts_with('.')
        || id.ends_with('.')
        || id.contains("..")
        || id.contains("@{")
        || id.chars().any(|c| {
            c.is_control()
                || c.is_whitespace()
                || matches!(c, '/' | '\\' | ':' | '~' | '^' | '?' | '*' | '[' | '\x7f')
        })
    {
        return Err("handoffId contains unsafe path or git ref characters".into());
    }
    Ok(())
}

/// Validates a branch name against option injection, path traversal, and invalid git ref syntax.
pub(crate) fn validate_branch_name(branch: &str) -> Result<(), String> {
    if branch.is_empty() || branch.len() > 256 {
        return Err("Expected a non-blank branch name".into());
    }
    if branch == "@"
        || branch == "."
        || branch == ".."
        || branch.starts_with('-')
        || branch.starts_with('/')
        || branch.ends_with('/')
        || branch.starts_with('.')
        || branch.ends_with('.')
        || branch.contains("//")
        || branch.contains("..")
        || branch.contains("@{")
        || branch.contains("/.")
        || branch.contains(".lock/")
        || branch.ends_with(".lock")
        || branch.chars().any(|c| {
            c.is_control()
                || c.is_whitespace()
                || matches!(c, '\\' | ':' | '~' | '^' | '?' | '*' | '[' | '\x7f')
        })
    {
        return Err("Expected a valid git branch name".into());
    }
    #[cfg(feature = "native")]
    {
        let status = std::process::Command::new("git")
            .args(["check-ref-format", "--branch", branch])
            .env("GIT_TERMINAL_PROMPT", "0")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .map_err(|e| format!("git check-ref-format failed: {e}"))?;
        if !status.success() {
            return Err("Expected a valid git branch name".into());
        }
    }
    Ok(())
}

/// In-memory coordination state for in-flight handoffs and workspace moves.
#[derive(Default)]
pub(crate) struct HandoffRuntime {
    departing: Mutex<HashSet<String>>,
    recovering: Mutex<HashMap<String, String>>,
    workspace_moves: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    repo_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

impl HandoffRuntime {
    pub(crate) fn workspace_lock(&self, thread_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.workspace_moves
            .lock()
            .expect("workspace moves lock")
            .entry(thread_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    pub(crate) fn repo_lock(&self, common_dir: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.repo_locks
            .lock()
            .expect("repo locks lock")
            .entry(common_dir.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }
}

#[cfg(feature = "native")]
mod promotion;
#[cfg(feature = "native")]
mod scratch_archive;
#[cfg(feature = "native")]
pub(crate) use promotion::create_project_from_thread;
#[cfg(all(test, feature = "native"))]
pub(crate) use scratch_archive::pack as pack_scratch_fixture;

#[cfg(feature = "native")]
mod native {
    use super::*;
    use crate::rpc_protocol::Reply;
    use crate::{dispatch_orchestration_command, AppState};
    use std::path::{Path, PathBuf};

    pub(super) const MAX_HANDOFF_BUNDLE_BYTES: u64 = 50 * 1024 * 1024;
    const RUNTIME_MODES: [&str; 4] = [
        "approval-required",
        "auto-accept-edits",
        "auto",
        "full-access",
    ];

    fn runtime_mode_rank(mode: &str) -> Option<usize> {
        RUNTIME_MODES.iter().position(|m| *m == mode)
    }

    fn req_str(params: &Value, key: &str) -> Result<String, String> {
        match params.get(key) {
            None => Err(format!("Missing key\n  at [{key:?}]")),
            Some(Value::String(s)) if !s.trim().is_empty() => Ok(s.trim().to_owned()),
            Some(_) => Err(format!("Expected a non-blank string\n  at [{key:?}]")),
        }
    }

    fn opt_str(params: &Value, key: &str) -> Result<Option<String>, String> {
        match params.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(s)) if !s.trim().is_empty() => Ok(Some(s.trim().to_owned())),
            Some(_) => Err(format!("Expected a non-blank string\n  at [{key:?}]")),
        }
    }

    fn fail_handoff(err: ThreadHandoffError) -> Reply {
        Reply::Failure(json!({"_tag": "Fail", "error": err.to_json()}))
    }

    pub(super) fn fail_workspace(message: impl Into<String>) -> Reply {
        let message = message.into();
        Reply::Failure(json!({
            "_tag": "Fail",
            "error": {
                "_tag": "OrchestrationDispatchCommandError",
                "message": message,
                "cause": {"name":"ThreadWorkspaceError","message":message},
            }
        }))
    }

    fn dispatch_error_message(error: &Value, fallback: &str) -> String {
        error
            .get("cause")
            .and_then(|c| {
                c.get("cause")
                    .and_then(Value::as_str)
                    .or_else(|| c.get("message").and_then(Value::as_str))
            })
            .or_else(|| error.get("message").and_then(Value::as_str))
            .filter(|s| !s.is_empty())
            .unwrap_or(fallback)
            .to_owned()
    }

    fn expand_home_path(raw: &str) -> PathBuf {
        if raw == "~" || raw.starts_with("~/") {
            if let Ok(home) = std::env::var("HOME") {
                if raw == "~" {
                    return PathBuf::from(home);
                }
                return PathBuf::from(home).join(&raw[2..]);
            }
        }
        PathBuf::from(raw)
    }

    fn mode_within_link(state: &AppState, environment_id: &str, mode: &str) -> String {
        let Ok(Some(link)) = state.peer_links.get(environment_id) else {
            return mode.to_owned();
        };
        if link.access == "read-only" {
            return mode.to_owned();
        }
        match (runtime_mode_rank(mode), runtime_mode_rank(&link.access)) {
            (Some(a), Some(b)) if a > b => link.access,
            _ => mode.to_owned(),
        }
    }

    fn sender_header(state: &AppState, thread_id: &str, title: &str) -> String {
        let title: String = title.chars().take(200).collect();
        format!(
            "{}/{}/{}",
            crate::thread_projection::uri_component(&state.environment_id),
            crate::thread_projection::uri_component(thread_id),
            crate::thread_projection::uri_component(&title),
        )
    }

    #[cfg(test)]
    pub(super) fn sender_header_for_test(state: &AppState, thread_id: &str, title: &str) -> String {
        sender_header(state, thread_id, title)
    }

    #[cfg(test)]
    pub(super) fn pack_git_bundle_for_test(
        cwd: &Path,
        handoff_id: &str,
        out_dir: &Path,
    ) -> Result<PackedBundle, String> {
        pack_git_bundle(cwd, handoff_id, out_dir)
    }

    fn thread_limit(row: &Value) -> String {
        let rt = row["runtimeMode"].as_str().unwrap_or("full-access");
        let im = row["interactionMode"].as_str().unwrap_or("default");
        format!("{rt}/{im}")
    }

    struct RemoteProjectMatch {
        project_id: Option<String>,
        reason: Option<String>,
        project_selection_required: Option<bool>,
        project_choices: Option<Vec<Value>>,
    }

    async fn inspect_remote_project(
        state: &AppState,
        thread_id: &str,
        thread_title: &str,
        thread_row: &Value,
        environment_id: &str,
        local_workspace_root: Option<&str>,
    ) -> Result<RemoteProjectMatch, ThreadHandoffError> {
        let key = local_workspace_root
            .and_then(crate::repository_identity::resolve)
            .and_then(|id| id["canonicalKey"].as_str().map(str::to_owned));
        let Some(key) = key else {
            return Ok(RemoteProjectMatch {
                project_id: None,
                reason: Some("Choose the destination project for this thread.".into()),
                project_selection_required: Some(true),
                project_choices: None,
            });
        };
        let limit = thread_limit(thread_row);
        let sender = sender_header(state, thread_id, thread_title);
        let mut matches_by_id: HashMap<String, Value> = HashMap::new();
        let mut cursor: Option<u64> = Some(0);
        while let Some(c) = cursor {
            let page = state
                .peer_mcp
                .call(
                    &state.peer_links,
                    environment_id,
                    "t3_project_list",
                    json!({ "limit": 100, "cursor": c }),
                    &crate::mcp_oauth::PeerHeaders {
                        limit: limit.to_owned(),
                        sender: Some(sender.to_owned()),
                        question_cursor: None,
                    },
                )
                .await
                .map_err(|(_, message)| ThreadHandoffError::new("failed", message))?;
            for project in page["projects"].as_array().into_iter().flatten() {
                if project["repositoryIdentity"]["canonicalKey"].as_str() == Some(key.as_str()) {
                    if let Some(id) = project["id"].as_str() {
                        matches_by_id.insert(
                            id.to_owned(),
                            json!({
                                "id": id,
                                "title": project["title"],
                                "workspaceRoot": project["workspaceRoot"],
                            }),
                        );
                    }
                }
            }
            cursor = page["nextCursor"].as_u64();
        }
        let mut matches: Vec<Value> = matches_by_id.into_values().collect();
        matches.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
        if matches.len() == 1 {
            return Ok(RemoteProjectMatch {
                project_id: matches[0]["id"].as_str().map(str::to_owned),
                reason: None,
                project_selection_required: None,
                project_choices: None,
            });
        }
        if matches.is_empty() {
            Ok(RemoteProjectMatch {
                project_id: None,
                reason: Some(format!(
                    "No project there has this repository ({key}). Add it there first."
                )),
                project_selection_required: Some(true),
                project_choices: None,
            })
        } else {
            let titles: Vec<&str> = matches.iter().filter_map(|p| p["title"].as_str()).collect();
            Ok(RemoteProjectMatch {
                project_id: None,
                reason: Some(format!(
                    "Several projects there have this repository; pick one: {}.",
                    titles.join(", ")
                )),
                project_selection_required: Some(true),
                project_choices: Some(matches),
            })
        }
    }

    pub(super) async fn resolve_remote_project(
        state: &AppState,
        thread_id: &str,
        thread_title: &str,
        thread_row: &Value,
        environment_id: &str,
        local_workspace_root: Option<&str>,
        requested: Option<&str>,
    ) -> Result<Option<String>, ThreadHandoffError> {
        // A scratch folder that became a Git checkout still travels with its history.
        if let (Some(folder), Some(project_id)) = (
            thread_row["worktreePath"].as_str(),
            thread_row["projectId"].as_str(),
        ) {
            if crate::scratch::is_project(
                &*state.workspace,
                &state.paths.base_dir.join("scratch"),
                &state.control,
                project_id,
            )
            .await
            {
                let folder = PathBuf::from(folder);
                let has_commit = tokio::task::spawn_blocking(move || {
                    git_ok(&folder, &["rev-parse", "--verify", "HEAD"])
                })
                .await
                .map_err(|e| ThreadHandoffError::new("failed", e.to_string()))?;
                if !has_commit {
                    return Ok(None);
                }
            }
        }
        if let Some(requested) = requested {
            return Ok(Some(requested.to_owned()));
        }
        let found = inspect_remote_project(
            state,
            thread_id,
            thread_title,
            thread_row,
            environment_id,
            local_workspace_root,
        )
        .await?;
        if let Some(project_id) = found.project_id {
            return Ok(Some(project_id));
        }
        Err(ThreadHandoffError::new(
            "project_required",
            found
                .reason
                .unwrap_or_else(|| "Choose the destination project for this thread.".into()),
        ))
    }

    async fn set_handoff(
        state: &Arc<AppState>,
        thread_id: &str,
        expected: Option<&str>,
        handoff: Option<&OrchestrationV2ThreadHandoff>,
        step: &str,
        clearing: Option<&str>,
        accept_request_id: Option<&str>,
    ) -> Result<(), ThreadHandoffError> {
        let handoff_val = match handoff {
            Some(h) => serde_json::to_value(h)
                .map_err(|e| ThreadHandoffError::new("failed", e.to_string()))?,
            None => Value::Null,
        };
        let id_part = handoff_val["handoffId"]
            .as_str()
            .or(clearing)
            .unwrap_or("clear");
        let mut command = json!({
            "type": "thread.handoff.update",
            "commandId": format!("command:handoff:{thread_id}:{id_part}:{step}"),
            "threadId": thread_id,
            "expected": expected,
            "handoff": handoff_val,
        });
        if let Some(request_id) = accept_request_id {
            command["acceptRequestId"] = json!(request_id);
        }
        dispatch_orchestration_command(state.clone(), command)
            .await
            .map(|_| ())
            .map_err(|error| {
                ThreadHandoffError::new(
                    "refused",
                    dispatch_error_message(&error, "Could not update thread handoff state."),
                )
            })
    }

    async fn close_open_handoff_requests(state: &Arc<AppState>, thread_id: &str) {
        let pending: Vec<Value> = {
            let store = state.store.read().await;
            store
                .threads
                .get(thread_id)
                .map(|t| {
                    crate::orchestration::handoff_request_cards(t)
                        .into_iter()
                        .filter(|c| c["handoffStatus"] == "pending")
                        .collect()
                })
                .unwrap_or_default()
        };
        for card in pending {
            let Some(card_id) = card["id"].as_str() else {
                continue;
            };
            let command = json!({
                "type": "handoff_request.record",
                "commandId": format!("handoff-request:{card_id}:cancelled"),
                "threadId": thread_id,
                "runId": card["runId"],
                "nodeId": card["nodeId"],
                "turnItemId": card_id,
                "handoffStatus": "cancelled",
            });
            let _ = dispatch_orchestration_command(state.clone(), command).await;
        }
    }

    fn subagents_still_work(thread: &crate::Thread) -> bool {
        let shell = thread.shell();
        shell["pendingBackgroundTasks"]
            .as_array()
            .is_some_and(|tasks| tasks.iter().any(|t| t["kind"] == "subagent"))
    }

    pub(super) fn is_busy_run(run: &crate::Run) -> bool {
        matches!(
            run.status.as_str(),
            "running" | "starting" | "waiting" | "queued" | "preparing"
        )
    }

    fn is_live_run(run: &crate::Run) -> bool {
        matches!(
            run.status.as_str(),
            "running" | "starting" | "waiting" | "preparing"
        )
    }

    /// Collects the conversation messages to transfer (up to 2,000 messages and
    /// 4 MiB, newest kept, returned chronologically).
    fn collect_conversation(thread: &crate::Thread) -> Vec<Value> {
        let projection = thread.projection();
        let Some(messages) = projection["messages"].as_array() else {
            return Vec::new();
        };
        let mut kept = Vec::new();
        let mut bytes: usize = 0;
        for msg in messages.iter().rev() {
            if kept.len() >= 2_000 {
                break;
            }
            let role = msg["role"].as_str().unwrap_or_default();
            if !matches!(role, "user" | "assistant") {
                continue;
            }
            if msg["streaming"] == true
                || !msg["notification"].is_null()
                || !msg["delegatedCompletion"].is_null()
            {
                continue;
            }
            let text = msg["text"].as_str().unwrap_or_default();
            if text.trim().is_empty() {
                continue;
            }
            let truncated: String = text.chars().take(200_000).collect();
            let created_at = msg["createdAt"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| crate::thread_projection::iso(crate::now()));
            let imported = json!({
                "role": role,
                "text": truncated,
                "createdAt": created_at,
            });
            bytes += imported.to_string().len() + 1;
            if bytes > 4 * 1024 * 1024 {
                break;
            }
            kept.push(imported);
        }
        kept.reverse();
        kept
    }

    pub(super) struct PackedBundle {
        pub(super) bundle_path: PathBuf,
        bundle_bytes: u64,
        pub(super) branch: Option<String>,
        pub(super) tip: String,
        pub(super) snapshot: String,
    }

    const NO_HOOKS_ARGS: [&str; 4] = [
        "-c",
        "core.hooksPath=/dev/null",
        "-c",
        "submodule.recurse=false",
    ];

    const HANDOFF_IDENTITY: [(&str, &str); 4] = [
        ("GIT_AUTHOR_NAME", "T3 Code"),
        ("GIT_AUTHOR_EMAIL", "t3code@users.noreply.github.com"),
        ("GIT_COMMITTER_NAME", "T3 Code"),
        ("GIT_COMMITTER_EMAIL", "t3code@users.noreply.github.com"),
    ];

    fn handoff_ref(handoff_id: &str, name: &str) -> String {
        format!("refs/t3code/handoff/{handoff_id}/{name}")
    }

    fn git_run(
        cwd: &Path,
        args: &[&str],
        extra_env: &[(&str, &str)],
    ) -> Result<std::process::Output, String> {
        let mut cmd = std::process::Command::new("git");
        cmd.current_dir(cwd)
            .args(args)
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GCM_INTERACTIVE", "never")
            .env("GIT_LFS_SKIP_SMUDGE", "1")
            .env("GIT_ASKPASS", "")
            .env("SSH_ASKPASS", "")
            .env("SSH_ASKPASS_REQUIRE", "never");
        for (k, v) in extra_env {
            cmd.env(k, v);
        }
        cmd.output().map_err(|e| format!("git failed: {e}"))
    }

    fn git_output(cwd: &Path, args: &[&str]) -> Result<String, String> {
        let out = git_run(cwd, args, &[])?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
            return Err(if stderr.is_empty() {
                format!("git {} failed", args.first().copied().unwrap_or_default())
            } else {
                stderr
            });
        }
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
    }

    fn git_no_hooks_output(
        cwd: &Path,
        args: &[&str],
        extra_env: &[(&str, &str)],
    ) -> Result<String, String> {
        let mut full = Vec::with_capacity(NO_HOOKS_ARGS.len() + args.len());
        full.extend_from_slice(&NO_HOOKS_ARGS);
        full.extend_from_slice(args);
        let out = git_run(cwd, &full, extra_env)?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
            return Err(if stderr.is_empty() {
                format!("git {} failed", args.first().copied().unwrap_or_default())
            } else {
                stderr
            });
        }
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
    }

    pub(super) fn git_ok(cwd: &Path, args: &[&str]) -> bool {
        git_run(cwd, args, &[])
            .map(|o| o.status.success())
            .unwrap_or(false)
    }

    fn read_configured_remote(repo_root: &Path, branch: Option<&str>) -> Option<String> {
        let branch = branch?;
        let key = format!("branch.{branch}.remote");
        git_output(repo_root, &["config", "--get", &key])
            .ok()
            .filter(|s| !s.is_empty())
    }

    fn read_first_remote(repo_root: &Path, names: &[Option<&str>]) -> Option<String> {
        for name in names.iter().flatten() {
            if git_output(repo_root, &["remote", "get-url", name])
                .ok()
                .is_some_and(|u| !u.is_empty())
            {
                return Some((*name).to_owned());
            }
        }
        None
    }

    fn pack_git_bundle(
        cwd: &Path,
        handoff_id: &str,
        out_dir: &Path,
    ) -> Result<PackedBundle, String> {
        if !git_ok(cwd, &["rev-parse", "--verify", "HEAD"]) {
            return Err(format!(
                "{} is not a git checkout with a commit.",
                cwd.display()
            ));
        }
        let top_level = PathBuf::from(git_output(cwd, &["rev-parse", "--show-toplevel"])?);
        let tip = git_output(&top_level, &["rev-parse", "HEAD"])?;
        let branch = git_output(&top_level, &["symbolic-ref", "--quiet", "--short", "HEAD"]).ok();

        // Always create a snapshot commit on top of `tip` using a private index so
        // `rev-list --parents -n 1` strictly equals `<snapshot> <tip>` and the user's
        // staging area is never modified.
        let tmp_index = out_dir.join(format!("t3-handoff-index-{handoff_id}"));
        let tmp_index_str = tmp_index.to_string_lossy().into_owned();
        let mut idx_env: Vec<(&str, &str)> = vec![("GIT_INDEX_FILE", &tmp_index_str)];
        idx_env.extend_from_slice(&HANDOFF_IDENTITY);

        let snapshot = (|| -> Result<String, String> {
            git_no_hooks_output(&top_level, &["read-tree", "HEAD"], &idx_env)?;
            git_no_hooks_output(&top_level, &["add", "--all", "--", ":/"], &idx_env)?;
            let tree = git_no_hooks_output(&top_level, &["write-tree"], &idx_env)?;
            let msg = format!("T3 Code handoff {handoff_id}");
            git_no_hooks_output(
                &top_level,
                &["commit-tree", &tree, "-p", &tip, "-m", &msg],
                &idx_env,
            )
        })();
        let _ = std::fs::remove_file(&tmp_index);
        let _ = std::fs::remove_file(format!("{}.lock", tmp_index.display()));
        let snapshot = snapshot?;

        // Capture staged index content as a commit on `tip` when it differs from `tip^{tree}`.
        let staged_index = out_dir.join(format!("t3-handoff-index-{handoff_id}-staged"));
        let staged = (|| -> Option<String> {
            let user_index_raw = git_output(
                &top_level,
                &["rev-parse", "--path-format=absolute", "--git-path", "index"],
            )
            .or_else(|_| git_output(&top_level, &["rev-parse", "--git-path", "index"]))
            .ok()?;
            let user_index = {
                let p = PathBuf::from(&user_index_raw);
                if p.is_absolute() {
                    p
                } else {
                    top_level.join(p)
                }
            };
            std::fs::copy(&user_index, &staged_index).ok()?;
            let staged_str = staged_index.to_string_lossy().into_owned();
            let mut staged_env: Vec<(&str, &str)> = vec![("GIT_INDEX_FILE", &staged_str)];
            staged_env.extend_from_slice(&HANDOFF_IDENTITY);
            let staged_tree = git_no_hooks_output(&top_level, &["write-tree"], &staged_env).ok()?;
            let tip_tree =
                git_output(&top_level, &["rev-parse", &format!("{tip}^{{tree}}")]).ok()?;
            if staged_tree == tip_tree {
                return None;
            }
            git_no_hooks_output(
                &top_level,
                &[
                    "commit-tree",
                    &staged_tree,
                    "-p",
                    &tip,
                    "-m",
                    "T3 Code handoff index",
                ],
                &staged_env,
            )
            .ok()
        })();
        let _ = std::fs::remove_file(&staged_index);
        let _ = std::fs::remove_file(format!("{}.lock", staged_index.display()));

        let snapshot_ref = handoff_ref(handoff_id, "snapshot");
        let staged_ref = handoff_ref(handoff_id, "index");
        git_no_hooks_output(&top_level, &["update-ref", &snapshot_ref, &snapshot], &[])?;
        if let Some(staged_sha) = staged.as_deref() {
            if let Err(err) =
                git_no_hooks_output(&top_level, &["update-ref", &staged_ref, staged_sha], &[])
            {
                let _ = git_no_hooks_output(&top_level, &["update-ref", "-d", &snapshot_ref], &[]);
                return Err(err);
            }
        }

        let configured_remote = read_configured_remote(&top_level, branch.as_deref());
        let base_remote =
            read_first_remote(&top_level, &[Some("origin"), configured_remote.as_deref()]);
        let bundle_path = out_dir.join(format!("{handoff_id}.bundle"));
        let bundle_path_str = bundle_path.to_string_lossy().into_owned();
        let not_remotes_arg = base_remote.as_deref().map(|r| format!("--remotes={r}"));
        let mut bundle_args: Vec<&str> = vec!["bundle", "create", &bundle_path_str, &snapshot_ref];
        if staged.is_some() {
            bundle_args.push(&staged_ref);
        }
        if let Some(ref not_remotes) = not_remotes_arg {
            bundle_args.push("--not");
            bundle_args.push(not_remotes);
        }
        let bundle_result = git_no_hooks_output(&top_level, &bundle_args, &[]);
        let _ = git_no_hooks_output(&top_level, &["update-ref", "-d", &snapshot_ref], &[]);
        if staged.is_some() {
            let _ = git_no_hooks_output(&top_level, &["update-ref", "-d", &staged_ref], &[]);
        }
        bundle_result?;

        let bundle_bytes = std::fs::metadata(&bundle_path)
            .map_err(|e| format!("The bundle could not be read: {e}"))?
            .len();
        if bundle_bytes > MAX_HANDOFF_BUNDLE_BYTES {
            let _ = std::fs::remove_file(&bundle_path);
            let mib = bundle_bytes.div_ceil(1024 * 1024);
            let max_mib = MAX_HANDOFF_BUNDLE_BYTES / 1024 / 1024;
            return Err(format!(
                "The unpushed work is {mib} MiB, over the {max_mib} MiB a handoff carries. Push the branch, then hand off again."
            ));
        }

        Ok(PackedBundle {
            bundle_path,
            bundle_bytes,
            branch,
            tip,
            snapshot,
        })
    }

    struct Upload<'a> {
        path: &'a Path,
        bytes: u64,
        snapshot: Option<&'a str>,
    }

    async fn upload_bundle(
        state: &Arc<AppState>,
        environment_id: &str,
        headers: &crate::mcp_oauth::PeerHeaders,
        upload: Upload<'_>,
        replacement: Option<(&str, &DepartingHandoff)>,
    ) -> Result<String, ThreadHandoffError> {
        let (name, mime) = match upload.snapshot {
            Some(snapshot) => (
                format!("{}.bundle", snapshot.get(..12).unwrap_or(snapshot)),
                "application/x-git-bundle",
            ),
            None => ("scratch.tar".to_owned(), "application/x-tar"),
        };
        let prepared = state
            .peer_mcp
            .call(
                &state.peer_links,
                environment_id,
                "t3_attachment_prepare_upload",
                json!({
                    "upload": {
                        "type": "file",
                        "name": name,
                        "mimeType": mime,
                        "sizeBytes": upload.bytes,
                    }
                }),
                headers,
            )
            .await
            .map_err(|(_, msg)| ThreadHandoffError::new("failed", msg))?;
        let resolved = state
            .peer_links
            .resolve(environment_id)
            .await
            .map_err(|e| ThreadHandoffError::new("failed", e.message))?;
        let relative_url = prepared["relativeUrl"]
            .as_str()
            .ok_or_else(|| ThreadHandoffError::new("failed", "Upload URL was missing."))?;
        let attachment_id = prepared["attachmentId"]
            .as_str()
            .ok_or_else(|| ThreadHandoffError::new("failed", "Upload attachmentId was missing."))?
            .to_owned();
        let bytes = tokio::fs::read(upload.path)
            .await
            .map_err(|_| ThreadHandoffError::new("failed", "The bundle could not be read."))?;
        if let Some((thread_id, handoff)) = replacement {
            // The upload can be stored even if the response is lost.
            let confirmed = handoff.confirming(None, Some(attachment_id.clone()));
            set_handoff(
                state,
                thread_id,
                Some("departing"),
                Some(&confirmed),
                &format!("replace-scratch:{attachment_id}"),
                None,
                None,
            )
            .await?;
        }
        let response = state
            .peer_links
            .http()
            .post(format!("{}{}", resolved.url, relative_url))
            .header("content-type", mime)
            .body(bytes)
            .send()
            .await
            .map_err(|_| {
                ThreadHandoffError::new(
                    "failed",
                    "The linked environment stopped answering mid-upload.",
                )
            })?;
        if response.status().as_u16() != 204 {
            let status = response.status().as_u16();
            let detail = response.text().await.unwrap_or_default();
            let detail = detail.trim();
            let suffix = if detail.is_empty() {
                ".".to_owned()
            } else {
                format!(": {}", detail.chars().take(300).collect::<String>())
            };
            return Err(ThreadHandoffError::new(
                "failed",
                format!("The linked environment refused the upload (HTTP {status}){suffix}"),
            ));
        }
        Ok(attachment_id)
    }

    struct DepartingHandoff {
        handoff_id: String,
        environment_id: String,
        label: String,
        project_id: Option<String>,
        continuation_prompt: Option<String>,
        confirming_import: bool,
        sent_scratch: Option<String>,
    }

    impl DepartingHandoff {
        fn confirming(
            &self,
            project_id: Option<String>,
            sent_scratch: Option<String>,
        ) -> OrchestrationV2ThreadHandoff {
            OrchestrationV2ThreadHandoff::Departing {
                handoff_id: self.handoff_id.clone(),
                environment_id: self.environment_id.clone(),
                label: self.label.clone(),
                project_id,
                continuation_prompt: self.continuation_prompt.clone(),
                confirming_import: Some(true),
                sent_scratch,
            }
        }
    }

    async fn upload_scratch(
        state: &Arc<AppState>,
        handoff: &DepartingHandoff,
        headers: &crate::mcp_oauth::PeerHeaders,
        folder: Option<&str>,
        replace_for: Option<&str>,
    ) -> Result<String, ThreadHandoffError> {
        let root = state.paths.base_dir.join("scratch");
        let folder = PathBuf::from(folder.ok_or_else(|| {
            ThreadHandoffError::new("refused", "The No project folder is unavailable.")
        })?);
        let temp = tempfile::Builder::new()
            .prefix("t3-scratch-")
            .tempdir()
            .map_err(|_| ThreadHandoffError::new("failed", "No temp space for the move."))?;
        let out = temp.path().to_owned();
        let (path, bytes) =
            tokio::task::spawn_blocking(move || scratch_archive::pack(&root, &folder, &out))
                .await
                .map_err(|e| ThreadHandoffError::new("failed", e.to_string()))??;
        upload_bundle(
            state,
            &handoff.environment_id,
            headers,
            Upload {
                path: &path,
                bytes,
                snapshot: None,
            },
            replace_for.map(|thread_id| (thread_id, handoff)),
        )
        .await
    }

    async fn depart_once(
        state: &Arc<AppState>,
        thread_id: &str,
        handoff: &DepartingHandoff,
    ) -> Result<OrchestrationV2ThreadHandoff, ThreadHandoffError> {
        let handoff_id = handoff.handoff_id.as_str();
        let environment_id = handoff.environment_id.as_str();
        let label = handoff.label.as_str();
        let project_id_hint = handoff.project_id.as_deref();
        let continuation_prompt = handoff.continuation_prompt.as_deref();
        let confirming_import = handoff.confirming_import;
        let stop_recovering = |state: &AppState| {
            let mut rec = state.handoff.recovering.lock().expect("recovering lock");
            if rec.get(thread_id).map(String::as_str) == Some(handoff_id) {
                rec.remove(thread_id);
            }
        };
        let mut uncertain = confirming_import;
        if uncertain {
            state
                .handoff
                .recovering
                .lock()
                .expect("recovering lock")
                .insert(thread_id.to_owned(), handoff_id.to_owned());
        }

        let outcome: Result<Value, ThreadHandoffError> = async {
            let (thread_title, thread_row, local_cwd, local_project_root, messages) = {
                let store = state.store.read().await;
                let thread = store
                    .threads
                    .get(thread_id)
                    .ok_or_else(ThreadHandoffError::not_found)?;
                let row = thread.stored_row();
                let project_root = store
                    .projects
                    .get(&thread.project_id)
                    .map(|p| p.path.clone());
                let cwd = row["worktreePath"]
                    .as_str()
                    .map(str::to_owned)
                    .or_else(|| project_root.clone())
                    .filter(|s| !s.is_empty());
                let messages = collect_conversation(thread);
                (thread.title.clone(), row, cwd, project_root, messages)
            };

            let project_id = if handoff.sent_scratch.is_some() {
                None
            } else {
                resolve_remote_project(
                    state,
                    thread_id,
                    &thread_title,
                    &thread_row,
                    environment_id,
                    local_project_root.as_deref(),
                    project_id_hint,
                ).await?
            };
            let headers = crate::mcp_oauth::PeerHeaders {
                limit: thread_limit(&thread_row),
                sender: Some(sender_header(state, thread_id, &thread_title)),
                question_cursor: None,
            };
            let scratch = match (&project_id, &handoff.sent_scratch) {
                (None,None) => Some(upload_scratch(state,handoff,&headers,thread_row["worktreePath"].as_str(),None).await?),
                (_,saved) => saved.clone(),
            };

            let temp_dir = tempfile::Builder::new()
                .prefix("t3-handoff-")
                .tempdir()
                .map_err(|_| ThreadHandoffError::new("failed", "No temp space for the move."))?;

            let packed = match local_cwd.as_deref().filter(|_| scratch.is_none()) {
                None => None,
                Some(cwd) => {
                    let cwd_path = PathBuf::from(cwd);
                    let out_dir = temp_dir.path().to_path_buf();
                    let hid = handoff_id.to_owned();
                    let packed = tokio::task::spawn_blocking(move || {
                        pack_git_bundle(&cwd_path, &hid, &out_dir)
                    })
                    .await
                    .map_err(|e| ThreadHandoffError::new("failed", e.to_string()))?
                    .map_err(|msg| ThreadHandoffError::new("refused", msg))?;
                    Some(packed)
                }
            };

            let attachment_id = match packed.as_ref() {
                None => None,
                Some(bundle) => {
                    Some(upload_bundle(state, environment_id, &headers,
                        Upload{path:&bundle.bundle_path,bytes:bundle.bundle_bytes,snapshot:Some(&bundle.snapshot)},None).await?)
                }
            };

            let runtime_mode = mode_within_link(
                state,
                environment_id,
                thread_row["runtimeMode"].as_str().unwrap_or("full-access"),
            );
            let mut import_args = json!({
                "source": {
                    "environmentId": state.environment_id,
                    "threadId": thread_id,
                    "handoffId": handoff_id,
                },
                "title": thread_title,
                "modelSelection": thread_row["modelSelection"],
                "runtimeMode": runtime_mode,
                "interactionMode": thread_row["interactionMode"].as_str().unwrap_or("default"),
                "messages": messages,
                "continuationPrompt": continuation_prompt.unwrap_or(if packed.is_none() && scratch.is_none() {
                    CONVERSATION_ONLY_CONTINUATION
                } else {
                    DEFAULT_CONTINUATION
                }),
            });
            if let Some(id) = &scratch {
                import_args["scratch"] = json!(id);
            } else {
                import_args["projectId"] = json!(project_id);
            }
            if let (Some(packed), Some(attachment_id)) = (packed.as_ref(), attachment_id.as_ref()) {
                import_args["bundle"] = json!({
                    "attachmentId": attachment_id,
                    "branch": packed.branch,
                    "tip": packed.tip,
                    "snapshot": packed.snapshot,
                });
            }

            if !confirming_import {
                let confirming = handoff.confirming(project_id.clone(), scratch.clone());
                set_handoff(
                    state,
                    thread_id,
                    Some("departing"),
                    Some(&confirming),
                    "confirming-import",
                    None,
                    None,
                )
                .await?;
                state
                    .handoff
                    .recovering
                    .lock()
                    .expect("recovering lock")
                    .insert(thread_id.to_owned(), handoff_id.to_owned());
            }

            let import_there = |args| state.peer_mcp.call(
                &state.peer_links, environment_id, "t3_thread_import", args, &headers);
            let mut reply = import_there(import_args.clone()).await;
            if let (Some(previous),Err(("invalid_request" | "thread_not_found",message))) = (scratch.as_deref(),&reply) {
                // The receiver loses its pending-upload owners on restart. The
                // destination checks for a previously imported thread first.
                if message == "Only the caller that prepared a pending upload can import it." {
                    let receipt = format!("command:handoff:{thread_id}:{handoff_id}:replace-scratch:{previous}");
                    if !state.store.read().await.command_receipts.contains_key(&receipt) {
                        let replacement = upload_scratch(state,handoff,&headers,thread_row["worktreePath"].as_str(),Some(thread_id)).await?;
                        import_args["scratch"] = json!(replacement);
                        reply = import_there(import_args.clone()).await;
                    }
                }
            }
            match reply {
                Ok(reply) => Ok(reply),
                Err(("orchestration_error",message)) => {
                    uncertain = true;
                    import_there(import_args).await.map_err(|_|ThreadHandoffError::new("failed",message))
                }
                Err((code,message)) => {
                    uncertain = false;
                    let outdated = scratch.is_some() && code == "invalid_request"
                        && message.starts_with("Invalid parameters for tool 't3_thread_import': Unknown argument")
                        && message.contains(r#""scratch""#);
                    Err(ThreadHandoffError::new("failed", if outdated {
                        "Update T3 Code on the other machine before moving a No project thread.".to_owned()
                    } else { message }))
                }
            }
        }
        .await;

        match outcome {
            Err(err) => {
                if uncertain {
                    return Err(err);
                }
                let failed = OrchestrationV2ThreadHandoff::Failed {
                    handoff_id: handoff_id.to_owned(),
                    environment_id: environment_id.to_owned(),
                    label: label.to_owned(),
                    last_error: err.message.clone(),
                };
                let _ = set_handoff(
                    state,
                    thread_id,
                    Some("departing"),
                    Some(&failed),
                    "failed",
                    None,
                    None,
                )
                .await;
                stop_recovering(state);
                Err(err)
            }
            Ok(reply) => {
                let remote_thread_id = reply["threadId"].as_str().unwrap_or_default().to_owned();
                let departed = OrchestrationV2ThreadHandoff::Departed {
                    handoff_id: handoff_id.to_owned(),
                    environment_id: environment_id.to_owned(),
                    label: label.to_owned(),
                    thread_id: remote_thread_id,
                };
                set_handoff(
                    state,
                    thread_id,
                    Some("departing"),
                    Some(&departed),
                    "departed",
                    None,
                    None,
                )
                .await?;
                stop_recovering(state);
                Ok(departed)
            }
        }
    }

    async fn depart(
        state: &Arc<AppState>,
        thread_id: &str,
    ) -> Result<Option<OrchestrationV2ThreadHandoff>, ThreadHandoffError> {
        let current = {
            let store = state.store.read().await;
            let thread = store
                .threads
                .get(thread_id)
                .filter(|t| t.stored_row()["deletedAt"].is_null())
                .ok_or_else(ThreadHandoffError::not_found)?;
            thread
                .stored_row()
                .get("handoff")
                .cloned()
                .filter(Value::is_object)
                .and_then(|v| serde_json::from_value::<OrchestrationV2ThreadHandoff>(v).ok())
        };
        let Some(OrchestrationV2ThreadHandoff::Departing {
            handoff_id,
            environment_id,
            label,
            project_id,
            continuation_prompt,
            confirming_import,
            sent_scratch,
        }) = current
        else {
            state
                .handoff
                .recovering
                .lock()
                .expect("recovering lock")
                .remove(thread_id);
            return Ok(current);
        };
        {
            let mut departing = state.handoff.departing.lock().expect("departing lock");
            if !departing.insert(handoff_id.clone()) {
                return Ok(None);
            }
        }
        struct DepartGuard<'a>(&'a AppState, String);
        impl Drop for DepartGuard<'_> {
            fn drop(&mut self) {
                self.0
                    .handoff
                    .departing
                    .lock()
                    .expect("departing lock")
                    .remove(&self.1);
            }
        }
        let _guard = DepartGuard(state, handoff_id.clone());
        let departed = depart_once(
            state,
            thread_id,
            &DepartingHandoff {
                handoff_id,
                environment_id,
                label,
                project_id,
                continuation_prompt,
                confirming_import: confirming_import == Some(true),
                sent_scratch,
            },
        )
        .await?;
        Ok(Some(departed))
    }

    /// Settles a thread's pending or departing move once its active turn ends.
    pub(crate) async fn settle(state: Arc<AppState>, thread_id: String) {
        let pending_info = {
            let store = state.store.read().await;
            let Some(thread) = store.threads.get(&thread_id) else {
                return;
            };
            let row = thread.stored_row();
            let Some(handoff_val) = row.get("handoff").filter(|v| v.is_object()) else {
                return;
            };
            let Ok(handoff) =
                serde_json::from_value::<OrchestrationV2ThreadHandoff>(handoff_val.clone())
            else {
                return;
            };
            match handoff {
                OrchestrationV2ThreadHandoff::Pending {
                    handoff_id,
                    environment_id,
                    label,
                    project_id,
                    continuation_prompt,
                    accepted_at,
                } => {
                    if thread.runs.iter().any(is_live_run) {
                        return;
                    }
                    let asked_ms = accepted_at
                        .as_deref()
                        .and_then(|s| {
                            time::OffsetDateTime::parse(
                                s,
                                &time::format_description::well_known::Rfc3339,
                            )
                            .ok()
                        })
                        .map(|dt| (dt.unix_timestamp_nanos() / 1_000_000).max(0) as u64)
                        .or_else(|| thread.runs.last().map(|r| r.started_at));
                    let written_since = thread.messages.iter().any(|m| {
                        m.role == "user" && asked_ms.is_some_and(|asked| m.created_at > asked)
                    });
                    let has_queued = thread.runs.iter().any(|r| r.status == "queued");
                    let subagents_busy = subagents_still_work(thread);
                    Some((
                        handoff_id,
                        environment_id,
                        label,
                        project_id,
                        continuation_prompt,
                        written_since || has_queued,
                        subagents_busy,
                    ))
                }
                OrchestrationV2ThreadHandoff::Departing { .. } => None,
                _ => return,
            }
        };

        if let Some((
            handoff_id,
            environment_id,
            label,
            project_id,
            continuation_prompt,
            cancelled_by_user,
            subagents_busy,
        )) = pending_info
        {
            if cancelled_by_user {
                let _ = set_handoff(
                    &state,
                    &thread_id,
                    Some("pending"),
                    None,
                    "cancel-by-user",
                    Some(&handoff_id),
                    None,
                )
                .await;
                return;
            }
            if subagents_busy {
                let failed = OrchestrationV2ThreadHandoff::Failed {
                    handoff_id,
                    environment_id,
                    label,
                    last_error: SUBAGENTS_STILL_WORK.into(),
                };
                let _ = set_handoff(
                    &state,
                    &thread_id,
                    Some("pending"),
                    Some(&failed),
                    "failed",
                    None,
                    None,
                )
                .await;
                return;
            }
            let moving = OrchestrationV2ThreadHandoff::Departing {
                handoff_id,
                environment_id,
                label,
                project_id,
                continuation_prompt,
                confirming_import: None,
                sent_scratch: None,
            };
            if set_handoff(
                &state,
                &thread_id,
                Some("pending"),
                Some(&moving),
                "departing",
                None,
                None,
            )
            .await
            .is_err()
            {
                return;
            }
        }

        let is_departing = {
            let store = state.store.read().await;
            store
                .threads
                .get(&thread_id)
                .is_some_and(|t| t.stored_row()["handoff"]["state"] == "departing")
        };
        if is_departing {
            let _ = depart(&state, &thread_id).await;
        }
    }

    /// `threadHandoff.options`: lists linked environments and whether the thread
    /// can move to each.
    pub(crate) async fn options(state: &Arc<AppState>, params: &Value) -> Reply {
        let thread_id = match req_str(params, "threadId") {
            Ok(id) => id,
            Err(defect) => return Reply::defect(defect),
        };
        let (thread_title, thread_row, project_id, local_project_root) = {
            let store = state.store.read().await;
            let Some(thread) = store
                .threads
                .get(&thread_id)
                .filter(|t| t.stored_row()["deletedAt"].is_null())
            else {
                return fail_handoff(ThreadHandoffError::not_found());
            };
            let root = store
                .projects
                .get(&thread.project_id)
                .map(|p| p.path.clone());
            (
                thread.title.clone(),
                thread.stored_row(),
                thread.project_id.clone(),
                root,
            )
        };
        let listed = match state.peer_links.list().await {
            Ok(links) => links,
            Err(err) => return fail_handoff(ThreadHandoffError::new("failed", err.message)),
        };
        let worktree = thread_row["worktreePath"].as_str();
        let not_git = if let Some(cwd) = worktree.or(local_project_root.as_deref()) {
            let path = PathBuf::from(cwd);
            !tokio::task::spawn_blocking(move || git_ok(&path, &["rev-parse", "--verify", "HEAD"]))
                .await
                .unwrap_or(false)
        } else {
            false
        };
        let scratch = not_git
            && worktree.is_some()
            && crate::scratch::is_project(
                &*state.workspace,
                &state.paths.base_dir.join("scratch"),
                &state.control,
                &project_id,
            )
            .await;
        let mut results = Vec::with_capacity(listed.len());
        for (link, status) in listed {
            let env_id = link.environment_id;
            let label = link.label;
            let access = link.access.as_str();
            if status != "reachable" || access == "read-only" {
                let reason = if status == "expired" {
                    "The link expired."
                } else if status != "reachable" {
                    "Not answering right now."
                } else {
                    "This link is read-only, so nothing can be moved over it."
                };
                results.push(json!({
                    "environmentId": env_id,
                    "label": label,
                    "projectId": Value::Null,
                    "reason": reason,
                }));
                continue;
            }
            if not_git {
                let reason = (!scratch).then_some("This thread's folder is not a Git repository with a commit, so it cannot move.");
                results.push(json!({
                    "environmentId": env_id, "label": label, "projectId": null, "reason": reason,
                }));
                continue;
            }
            match inspect_remote_project(
                state,
                &thread_id,
                &thread_title,
                &thread_row,
                &env_id,
                local_project_root.as_deref(),
            )
            .await
            {
                Ok(found) => {
                    let mut entry = json!({
                        "environmentId": env_id,
                        "label": label,
                        "projectId": found.project_id,
                        "reason": found.reason,
                    });
                    if let Some(required) = found.project_selection_required {
                        entry["projectSelectionRequired"] = json!(required);
                    }
                    if let Some(choices) = found.project_choices {
                        entry["projectChoices"] = json!(choices);
                    }
                    results.push(entry);
                }
                Err(err) => {
                    results.push(json!({
                        "environmentId": env_id,
                        "label": label,
                        "projectId": Value::Null,
                        "reason": err.message,
                    }));
                }
            }
        }
        Reply::Success(json!({ "options": results, "scratch": scratch }))
    }

    /// `threadHandoff.start`: starts moving `threadId` to `environmentId` (or
    /// marks it `pending` if accepting an agent's card mid-turn).
    pub(crate) async fn start(state: &Arc<AppState>, params: &Value) -> Reply {
        let thread_id = match req_str(params, "threadId") {
            Ok(id) => id,
            Err(defect) => return Reply::defect(defect),
        };
        let environment_id = match req_str(params, "environmentId") {
            Ok(id) => id,
            Err(defect) => return Reply::defect(defect),
        };
        let requested_project = match opt_str(params, "projectId") {
            Ok(v) => v,
            Err(defect) => return Reply::defect(defect),
        };
        let turn_item_id = match opt_str(params, "turnItemId") {
            Ok(v) => v,
            Err(defect) => return Reply::defect(defect),
        };

        let (
            thread_title,
            thread_row,
            local_project_root,
            current_state,
            request_card,
            busy,
            subagents_busy,
        ) = {
            let store = state.store.read().await;
            let Some(thread) = store
                .threads
                .get(&thread_id)
                .filter(|t| t.stored_row()["deletedAt"].is_null())
            else {
                return fail_handoff(ThreadHandoffError::not_found());
            };
            let row = thread.stored_row();
            if !row["archivedAt"].is_null() {
                return fail_handoff(ThreadHandoffError::new(
                    "refused",
                    "Unarchive the thread to move it.",
                ));
            }
            if link_origin_is_fenced(&row["linkOrigin"]) {
                return fail_handoff(ThreadHandoffError::new("refused", STILL_FENCED));
            }
            let current_state = row
                .get("handoff")
                .and_then(|h| h["state"].as_str())
                .map(str::to_owned);
            if matches!(
                current_state.as_deref(),
                Some("pending" | "departing" | "departed")
            ) {
                return fail_handoff(ThreadHandoffError::new(
                    "refused",
                    format!(
                        "This thread's move is already {}.",
                        current_state.as_deref().unwrap_or_default()
                    ),
                ));
            }
            let request_card = match turn_item_id.as_deref() {
                None => None,
                Some(id) => {
                    let card = crate::orchestration::handoff_request_cards(thread)
                        .into_iter()
                        .find(|c| c["id"] == id);
                    if card
                        .as_ref()
                        .is_none_or(|c| c["handoffStatus"] != "pending")
                    {
                        return fail_handoff(ThreadHandoffError::new(
                            "refused",
                            "This request to move the thread was already answered.",
                        ));
                    }
                    card
                }
            };
            let busy = thread.runs.iter().any(is_busy_run);
            let subagents_busy = subagents_still_work(thread);
            let root = store
                .projects
                .get(&thread.project_id)
                .map(|p| p.path.clone());
            (
                thread.title.clone(),
                row,
                root,
                current_state,
                request_card,
                busy,
                subagents_busy,
            )
        };

        let link = match state.peer_links.get(&environment_id) {
            Ok(Some(link)) => link,
            _ => {
                return fail_handoff(ThreadHandoffError::new(
                    "refused",
                    "That environment is not linked.",
                ));
            }
        };

        let project_hint = requested_project.or_else(|| {
            request_card
                .as_ref()
                .filter(|c| c["environmentId"].as_str() == Some(environment_id.as_str()))
                .and_then(|c| c["projectId"].as_str().map(str::to_owned))
        });

        let project_id = match resolve_remote_project(
            state,
            &thread_id,
            &thread_title,
            &thread_row,
            &environment_id,
            local_project_root.as_deref(),
            project_hint.as_deref(),
        )
        .await
        {
            Ok(id) => id,
            Err(err) => return fail_handoff(err),
        };

        let handoff_id = crate::platform::uuid_v4().simple().to_string();
        let continuation_prompt = request_card
            .as_ref()
            .and_then(|c| c["continuationPrompt"].as_str().map(str::to_owned));
        let accept_request_id = request_card
            .as_ref()
            .and_then(|c| c["id"].as_str().map(str::to_owned));

        if busy {
            if request_card.is_none() {
                return fail_handoff(ThreadHandoffError::new(
                    "refused",
                    "The thread is running a turn. Stop it, then move it.",
                ));
            }
            let pending = OrchestrationV2ThreadHandoff::Pending {
                handoff_id,
                environment_id,
                label: link.label,
                project_id,
                continuation_prompt,
                accepted_at: Some(crate::thread_projection::iso(crate::now())),
            };
            let state_owned = state.clone();
            let thread_id_owned = thread_id.clone();
            let (tx, rx) = tokio::sync::oneshot::channel();
            tokio::spawn(async move {
                let result = async {
                    set_handoff(
                        &state_owned,
                        &thread_id_owned,
                        current_state.as_deref(),
                        Some(&pending),
                        "pending",
                        None,
                        accept_request_id.as_deref(),
                    )
                    .await?;
                    settle(state_owned.clone(), thread_id_owned.clone()).await;
                    let settled = {
                        let store = state_owned.store.read().await;
                        let Some(thread) = store.threads.get(&thread_id_owned) else {
                            return Err(ThreadHandoffError::not_found());
                        };
                        thread
                            .stored_row()
                            .get("handoff")
                            .cloned()
                            .filter(Value::is_object)
                    };
                    match settled {
                        Some(handoff) => Ok(handoff),
                        None => Err(ThreadHandoffError::new(
                            "refused",
                            "A message sent in the meantime keeps this thread here.",
                        )),
                    }
                }
                .await;
                let _ = tx.send(result);
            });
            return match rx.await {
                Ok(Ok(handoff)) => Reply::Success(handoff),
                Ok(Err(err)) => fail_handoff(err),
                Err(_) => fail_handoff(ThreadHandoffError::new(
                    "failed",
                    "The handoff task exited before reporting its result.",
                )),
            };
        }

        if subagents_busy {
            return fail_handoff(ThreadHandoffError::new("refused", SUBAGENTS_STILL_WORK));
        }
        let moving = OrchestrationV2ThreadHandoff::Departing {
            handoff_id,
            environment_id,
            label: link.label,
            project_id,
            continuation_prompt,
            confirming_import: None,
            sent_scratch: None,
        };
        // Detach the move onto a server-owned task so a WebSocket disconnect or
        // RPC Interrupt does not cancel the in-flight handoff mid-flight.
        let state_owned = state.clone();
        let thread_id_owned = thread_id.clone();
        let had_request_card = request_card.is_some();
        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let result = async {
                set_handoff(
                    &state_owned,
                    &thread_id_owned,
                    current_state.as_deref(),
                    Some(&moving),
                    "departing",
                    None,
                    accept_request_id.as_deref(),
                )
                .await?;
                if !had_request_card {
                    close_open_handoff_requests(&state_owned, &thread_id_owned).await;
                }
                match depart(&state_owned, &thread_id_owned).await? {
                    Some(final_state) => serde_json::to_value(final_state)
                        .map_err(|e| ThreadHandoffError::new("failed", e.to_string())),
                    None => serde_json::to_value(moving)
                        .map_err(|e| ThreadHandoffError::new("failed", e.to_string())),
                }
            }
            .await;
            let _ = tx.send(result);
        });
        match rx.await {
            Ok(Ok(val)) => Reply::Success(val),
            Ok(Err(err)) => fail_handoff(err),
            Err(_) => fail_handoff(ThreadHandoffError::new(
                "failed",
                "The handoff task exited before reporting its result.",
            )),
        }
    }

    /// `threadHandoff.cancel`: declines a pending move request card (when
    /// `turnItemId` is provided) or cancels a `pending` handoff waiting on its turn.
    pub(crate) async fn cancel(state: &Arc<AppState>, params: &Value) -> Reply {
        let thread_id = match req_str(params, "threadId") {
            Ok(id) => id,
            Err(defect) => return Reply::defect(defect),
        };
        let turn_item_id = match opt_str(params, "turnItemId") {
            Ok(v) => v,
            Err(defect) => return Reply::defect(defect),
        };

        if let Some(card_id) = turn_item_id {
            let card = {
                let store = state.store.read().await;
                let Some(thread) = store
                    .threads
                    .get(&thread_id)
                    .filter(|t| t.stored_row()["deletedAt"].is_null())
                else {
                    return fail_handoff(ThreadHandoffError::not_found());
                };
                crate::orchestration::handoff_request_cards(thread)
                    .into_iter()
                    .find(|c| c["id"] == card_id)
            };
            let Some(card) = card.filter(|c| c["handoffStatus"] == "pending") else {
                return fail_handoff(ThreadHandoffError::new(
                    "refused",
                    "This request to move the thread was already answered.",
                ));
            };
            let command = json!({
                "type": "handoff_request.record",
                "commandId": format!("handoff-request:{card_id}:declined"),
                "threadId": thread_id,
                "runId": card["runId"],
                "nodeId": card["nodeId"],
                "turnItemId": card_id,
                "handoffStatus": "declined",
            });
            return match dispatch_orchestration_command(state.clone(), command).await {
                Ok(_) => Reply::Success(json!({})),
                Err(error) => fail_handoff(ThreadHandoffError::new(
                    "refused",
                    dispatch_error_message(&error, "Could not decline the move request."),
                )),
            };
        }

        let handoff_id = {
            let store = state.store.read().await;
            let Some(thread) = store
                .threads
                .get(&thread_id)
                .filter(|t| t.stored_row()["deletedAt"].is_null())
            else {
                return fail_handoff(ThreadHandoffError::not_found());
            };
            let row = thread.stored_row();
            match row.get("handoff").filter(|h| h["state"] == "pending") {
                Some(h) => h["handoffId"].as_str().unwrap_or_default().to_owned(),
                None => {
                    return fail_handoff(ThreadHandoffError::new(
                        "refused",
                        "This thread has no move to cancel.",
                    ));
                }
            }
        };
        match set_handoff(
            state,
            &thread_id,
            Some("pending"),
            None,
            "cancel",
            Some(&handoff_id),
            None,
        )
        .await
        {
            Ok(()) => Reply::Success(json!({})),
            Err(err) => fail_handoff(err),
        }
    }

    /// `threadHandoff.adopt`: lifts the link fence from a thread moved here
    /// over a limited link so it becomes a normal thread of this environment.
    pub(crate) async fn adopt(state: &Arc<AppState>, params: &Value) -> Reply {
        let thread_id = match req_str(params, "threadId") {
            Ok(id) => id,
            Err(defect) => return Reply::defect(defect),
        };
        {
            let store = state.store.read().await;
            let Some(thread) = store
                .threads
                .get(&thread_id)
                .filter(|t| t.stored_row()["deletedAt"].is_null())
            else {
                return fail_handoff(ThreadHandoffError::not_found());
            };
            if !is_moved_thread_id(&thread.id) || !thread.stored_row()["linkOrigin"].is_object() {
                return fail_handoff(ThreadHandoffError::new(
                    "refused",
                    "This thread was not moved here from a linked environment.",
                ));
            }
        }
        let command = json!({
            "type": "thread.link-origin.adopt",
            "commandId": format!("command:handoff:{thread_id}:adopt"),
            "threadId": thread_id,
        });
        match dispatch_orchestration_command(state.clone(), command).await {
            Ok(_) => Reply::Success(json!({})),
            Err(error) => fail_handoff(ThreadHandoffError::new(
                "refused",
                dispatch_error_message(&error, "Could not adopt the thread."),
            )),
        }
    }

    /// `threads.moveWorkspace`: moves a thread to another project, scratch
    /// folder, explicit directory, or repairs its project's directory.
    pub(crate) async fn move_workspace(state: &Arc<AppState>, params: &Value) -> Reply {
        let (thread_id, target) = match parse_workspace_destination(params) {
            Ok(parsed) => parsed,
            Err(defect) => return Reply::defect(defect),
        };
        let lock = state.handoff.workspace_lock(&thread_id);
        let _guard = lock.lock().await;

        let (thread_project_id, thread_title, thread_worktree_path) = {
            let store = state.store.read().await;
            let Some(thread) = store.threads.get(&thread_id) else {
                return fail_workspace("Thread is unavailable.");
            };
            let row = thread.stored_row();
            if !row["deletedAt"].is_null() || !row["archivedAt"].is_null() {
                return fail_workspace("Thread is unavailable.");
            }
            if row["lineage"]["sideChat"] == true
                && matches!(
                    target,
                    WorkspaceDestination::Project { .. } | WorkspaceDestination::Scratch
                )
            {
                return fail_workspace("Side chats cannot change projects.");
            }
            let handoff_state = row.get("handoff").and_then(|h| h["state"].as_str());
            if row["lineage"]["relationshipToParent"] == "subagent"
                || matches!(handoff_state, Some("pending" | "departing" | "departed"))
            {
                return fail_workspace("This thread cannot change workspace.");
            }
            if thread.runs.iter().any(is_busy_run)
                || crate::orchestration::has_pending_runtime_request(thread)
            {
                return fail_workspace(
                    "Finish or stop the thread's current work before moving it.",
                );
            }
            if state
                .control
                .checkpoint_pending
                .lock()
                .expect("checkpoint_pending lock")
                .contains_key(&thread_id)
            {
                return fail_workspace(
                    "This thread is still saving a checkpoint. Try again after it finishes.",
                );
            }
            (
                thread.project_id.clone(),
                thread.title.clone(),
                row["worktreePath"].as_str().map(str::to_owned),
            )
        };

        let scratch_root = state.paths.base_dir.join("scratch");
        let project_id = match &target {
            WorkspaceDestination::Scratch => {
                match crate::scratch::ensure_project(
                    &*state.workspace,
                    &scratch_root,
                    &state.control,
                    &state.project_mutation_lock,
                    |event| async { state.commit(event).await.is_ok() },
                )
                .await
                {
                    Ok(id) => id,
                    Err(_) => return fail_workspace("Could not open No project."),
                }
            }
            WorkspaceDestination::Project { project_id } => project_id.clone(),
            WorkspaceDestination::Directory { .. }
            | WorkspaceDestination::ProjectDirectory { .. } => thread_project_id.clone(),
        };

        let project_root = {
            let store = state.store.read().await;
            let Some(project) = store.projects.get(&project_id) else {
                return fail_workspace("The destination project is unavailable.");
            };
            if let Some(row) = store.project_rows.get(&project_id) {
                if !row["deletedAt"].is_null() || !row["archivedAt"].is_null() {
                    return fail_workspace("The destination project is unavailable.");
                }
            }
            project.path.clone()
        };

        let is_scratch = crate::scratch::is_project(
            &*state.workspace,
            &scratch_root,
            &state.control,
            &project_id,
        )
        .await;

        let directory_target = match &target {
            WorkspaceDestination::Directory { path } => Some((false, expand_home_path(path))),
            WorkspaceDestination::ProjectDirectory { path } => Some((true, expand_home_path(path))),
            _ => None,
        };
        if let Some((_, dir_path)) = &directory_target {
            if !dir_path.is_absolute() {
                return fail_workspace("Enter an absolute path on the thread's machine.");
            }
        }

        if let Some((true, dir_path)) = &directory_target {
            if is_scratch || thread_worktree_path.is_some() {
                return fail_workspace("This thread does not use the project directory.");
            }
            let rooted: Vec<(String, String, bool)> = {
                let store = state.store.read().await;
                let pending = state
                    .control
                    .checkpoint_pending
                    .lock()
                    .expect("checkpoint_pending lock");
                let mut candidates = Vec::new();
                for candidate in store.threads.values() {
                    if candidate.project_id != project_id {
                        continue;
                    }
                    let crow = candidate.stored_row();
                    if !crow["deletedAt"].is_null()
                        || !crow["worktreePath"].is_null()
                        || crow["lineage"]["relationshipToParent"] == "subagent"
                    {
                        continue;
                    }
                    if candidate.id != thread_id {
                        if crow["archivedAt"].is_null()
                            && (candidate.runs.iter().any(is_busy_run)
                                || crate::orchestration::has_pending_runtime_request(candidate))
                        {
                            return fail_workspace(format!(
                                "\"{}\" is still working in this project. Finish or stop it first.",
                                candidate.title
                            ));
                        }
                        if pending.contains_key(&candidate.id) {
                            return fail_workspace(format!(
                                "\"{}\" is still saving a checkpoint. Try again after it finishes.",
                                candidate.title
                            ));
                        }
                    }
                    candidates.push((
                        candidate.id.clone(),
                        candidate.title.clone(),
                        !crow["archivedAt"].is_null(),
                    ));
                }
                candidates
            };
            let mutation = json!({
                "type": "project.update",
                "commandId": format!("repair-project-directory:{}", crate::platform::uuid_v4()),
                "projectId": project_id,
                "workspaceRoot": dir_path.to_string_lossy(),
                "expectedMissingWorkspaceRoot": project_root,
            });
            let repaired = match crate::projects::mutate_checked(state, &mutation).await {
                Ok(row) => row,
                Err((_, crate::projects::Refusal::Invalid(detail))) => {
                    return fail_workspace(detail);
                }
                Err(_) => return fail_workspace("Could not change the project folder."),
            };
            let repaired_root = repaired["workspaceRoot"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            for (candidate_id, _, archived) in rooted {
                if archived {
                    continue;
                }
                let cmd = json!({
                    "type": "thread.workspace.move",
                    "commandId": format!("repair-project-directory-session:{}", crate::platform::uuid_v4()),
                    "threadId": candidate_id,
                    "projectId": project_id,
                    "worktreePath": Value::Null,
                    "expectedProjectId": project_id,
                    "expectedWorktreePath": Value::Null,
                });
                let _ = dispatch_orchestration_command(state.clone(), cmd).await;
            }
            return Reply::Success(json!({
                "projectId": project_id,
                "cwd": repaired_root,
            }));
        }

        let worktree_path: Option<String> = match &directory_target {
            Some((false, dir_path)) => match state.workspace.canonicalize(dir_path).await {
                Ok(real) if state.workspace.is_dir(&real).await => {
                    Some(real.to_string_lossy().into_owned())
                }
                _ => {
                    return fail_workspace(format!(
                        "The destination directory is unavailable: {}",
                        dir_path.display()
                    ));
                }
            },
            _ if !is_scratch => None,
            _ => {
                let keep_existing = if thread_project_id == project_id {
                    if let Some(existing) = thread_worktree_path.as_deref() {
                        if state.workspace.is_dir(Path::new(existing)).await {
                            Some(existing.to_owned())
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                } else {
                    None
                };
                match keep_existing {
                    Some(path) => Some(path),
                    None => match crate::scratch::folder_for_thread(
                        &*state.workspace,
                        &scratch_root,
                        &thread_id,
                        &thread_title,
                    )
                    .await
                    {
                        Ok(folder) => Some(folder),
                        Err(_) => {
                            return fail_workspace("Could not create a No project folder.");
                        }
                    },
                }
            }
        };

        let command = json!({
            "type": "thread.workspace.move",
            "commandId": format!("thread-workspace-move:{}", crate::platform::uuid_v4()),
            "threadId": thread_id,
            "projectId": project_id,
            "worktreePath": worktree_path,
            "expectedProjectId": thread_project_id,
            "expectedWorktreePath": thread_worktree_path,
        });
        if let Err(error) = dispatch_orchestration_command(state.clone(), command).await {
            return fail_workspace(dispatch_error_message(
                &error,
                "Could not change the thread's workspace.",
            ));
        }

        if super::promotion::move_tasks(state, &[thread_id.as_str()], &project_id)
            .await
            .is_err()
        {
            return fail_workspace(
                "The thread moved, but its scheduled tasks could not be updated. Retry the move.",
            );
        }

        let cwd = worktree_path.unwrap_or(project_root);
        Reply::Success(json!({
            "projectId": project_id,
            "cwd": cwd,
        }))
    }

    /// Spawns startup settlement for `pending`/`departing` handoffs and a
    /// 30-second background recovery loop for uncertain (`recovering`) handoffs.
    pub(crate) fn spawn_background_recovery(state: Arc<AppState>) {
        tokio::spawn(async move {
            let initial: Vec<String> = {
                let store = state.store.read().await;
                store
                    .threads
                    .values()
                    .filter(|t| {
                        let row = t.stored_row();
                        row["deletedAt"].is_null()
                            && matches!(
                                row.get("handoff").and_then(|h| h["state"].as_str()),
                                Some("pending" | "departing")
                            )
                    })
                    .map(|t| t.id.clone())
                    .collect()
            };
            for thread_id in initial {
                settle(state.clone(), thread_id).await;
            }

            let mut closing = state.closing.subscribe();
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(30));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            // Consume the immediate first tick so we wait a full 30s after startup sweep.
            interval.tick().await;
            loop {
                let should_tick = tokio::select! {
                    _ = closing.wait_for(|c| *c) => false,
                    _ = interval.tick() => true,
                };
                if !should_tick {
                    break;
                }
                let recovering: Vec<String> = state
                    .handoff
                    .recovering
                    .lock()
                    .expect("recovering lock")
                    .keys()
                    .cloned()
                    .collect();
                for thread_id in recovering {
                    settle(state.clone(), thread_id).await;
                }
            }
        });
    }

    /// Validates that `worktree_path` is a registered git worktree of `workspace_root`.
    pub(crate) async fn validate_project_worktree(
        workspace_root: &str,
        worktree_path: &str,
    ) -> Result<String, String> {
        let root = workspace_root.to_owned();
        let requested = worktree_path.to_owned();
        tokio::task::spawn_blocking(move || {
            let refusal = || {
                "worktreePath must be one of the project's git worktrees. t3_worktree_list shows them."
                    .to_owned()
            };
            let wanted = std::fs::canonicalize(&requested).map_err(|_| refusal())?;
            let list = git_no_hooks_output(
                Path::new(&root),
                &["worktree", "list", "--porcelain"],
                &[],
            )
            .map_err(|_| refusal())?;
            for line in list.lines() {
                if let Some(wt) = line.strip_prefix("worktree ") {
                    if let Ok(canon) = std::fs::canonicalize(wt) {
                        if canon == wanted {
                            return Ok(wt.to_owned());
                        }
                    }
                }
            }
            Err(refusal())
        })
        .await
        .map_err(|e| e.to_string())?
    }

    /// Undoes a previously applied handoff bundle (worktree and branch update)
    /// when a later step such as `thread.import` fails, serialized under the
    /// repository's `git-common-dir` lock (`HandoffGit.ts`).
    pub(crate) async fn undo_bundle(
        state: &AppState,
        applied: crate::mcp_oauth::AppliedHandoffBundle,
    ) {
        let lock_key = if applied.common_dir.is_empty() {
            applied.repo_root.clone()
        } else {
            applied.common_dir.clone()
        };
        let repo_lock = state.handoff.repo_lock(&lock_key);
        let _guard = repo_lock.lock().await;
        let _ = tokio::task::spawn_blocking(move || {
            let repo = Path::new(&applied.repo_root);
            let _ = git_no_hooks_output(
                repo,
                &[
                    "worktree",
                    "remove",
                    "--force",
                    "--",
                    &applied.worktree_path,
                ],
                &[],
            );
            if let (Some(branch_ref), Some(branch_tip)) =
                (applied.branch_ref.as_deref(), applied.branch_tip.as_deref())
            {
                match applied.branch_prev.as_deref() {
                    Some(prev) => {
                        let _ = git_no_hooks_output(
                            repo,
                            &["update-ref", branch_ref, prev, branch_tip],
                            &[],
                        );
                    }
                    None => {
                        let _ = git_no_hooks_output(
                            repo,
                            &["update-ref", "-d", branch_ref, branch_tip],
                            &[],
                        );
                    }
                }
            }
        })
        .await;
    }

    pub(crate) async fn apply_scratch(
        state: &AppState,
        thread_id: String,
        title: String,
        attachment_id: String,
    ) -> Result<tempfile::TempDir, String> {
        let bundle = crate::asset_http::attachment_file(state, &attachment_id)
            .ok_or_else(|| "The upload was not found. Upload it again.".to_owned())?;
        let root = state.paths.base_dir.join("scratch");
        tokio::task::spawn_blocking(move || {
            let unavailable = "Could not create a No project folder.";
            let root = root.canonicalize().map_err(|_| unavailable)?;
            let iso = crate::auth_service::iso(crate::auth_service::now());
            let name = crate::scratch::thread_folder_name(&iso[..10], &title, &thread_id, false);
            let folder = tempfile::Builder::new()
                .prefix(&format!("{name}-"))
                .tempdir_in(root)
                .map_err(|_| unavailable)?;
            scratch_archive::unpack(&bundle, folder.path())?;
            Ok::<_, &'static str>(folder)
        })
        .await
        .map_err(|_| scratch_archive::INVALID.to_owned())?
        .map_err(str::to_owned)
    }

    /// Applies an uploaded git bundle attachment into a new worktree of
    /// `repo_root` (`HandoffImport.applyBundle` / `HandoffGit.apply`).
    pub(crate) async fn apply_bundle(
        state: &AppState,
        repo_root: &str,
        handoff_id: &str,
        bundle: &Value,
    ) -> crate::mcp_oauth::HandoffBundleResult {
        if let Err(reason) = validate_handoff_id(handoff_id) {
            return Err(("invalid_request", reason));
        }
        let attachment_id = bundle["attachmentId"].as_str().unwrap_or_default();
        if !attachment_id.starts_with("pending-") {
            return Err((
                "invalid_request",
                "The bundle must be a pending upload from t3_attachment_prepare_upload.".into(),
            ));
        }
        let branch_opt = bundle["branch"].as_str().map(str::trim).map(str::to_owned);
        if let Some(br) = branch_opt.as_deref() {
            if let Err(reason) = validate_branch_name(br) {
                return Err(("invalid_request", reason));
            }
        }
        let Some(bundle_path) = crate::asset_http::attachment_file(state, attachment_id) else {
            return Err((
                "invalid_request",
                "The bundle upload was not found. Upload it again.".into(),
            ));
        };
        let snapshot = bundle["snapshot"].as_str().unwrap_or_default().to_owned();
        let tip = bundle["tip"].as_str().unwrap_or_default().to_owned();
        let worktrees_setting = state
            .settings
            .internal()
            .ok()
            .and_then(|s| s["worktreesDirectory"].as_str().map(str::to_owned))
            .unwrap_or_default();
        let worktrees_root = crate::local_services::vcs::worktrees_parent(
            &state.paths.state_dir,
            &worktrees_setting,
        );
        let repo_name = Path::new(repo_root)
            .file_name()
            .and_then(|n| n.to_str())
            .filter(|n| !n.is_empty() && *n != "." && *n != "..")
            .unwrap_or("repo");
        let repo_worktrees_dir = worktrees_root.join(repo_name);
        let trimmed = branch_opt
            .as_deref()
            .unwrap_or_default()
            .replace(['/', '\\'], "-")
            .trim()
            .to_owned();
        let folder_name = if trimmed.is_empty()
            || trimmed == "."
            || trimmed == ".."
            || trimmed.contains(['/', '\\'])
            || trimmed.contains("..")
        {
            format!("handoff-{handoff_id}")
        } else {
            trimmed
        };
        let preferred = repo_worktrees_dir.join(&folder_name);
        let short_id: String = handoff_id.chars().take(8).collect();
        let fallback_name = format!("{folder_name}-{short_id}");

        // Resolve repository root and git-common-dir so all ref updates, path claims,
        // worktree creation, and rollbacks serialize per repository (`HandoffGit.repoLocks`).
        let repo_root_probe = repo_root.to_owned();
        let (repo, common_dir) =
            tokio::task::spawn_blocking(move || -> Result<(PathBuf, String), String> {
                let repo = PathBuf::from(git_output(
                    Path::new(&repo_root_probe),
                    &["rev-parse", "--show-toplevel"],
                )?);
                let common_raw = git_output(
                    &repo,
                    &["rev-parse", "--path-format=absolute", "--git-common-dir"],
                )
                .or_else(|_| git_output(&repo, &["rev-parse", "--git-common-dir"]))?;
                let common_path = {
                    let p = PathBuf::from(&common_raw);
                    if p.is_absolute() {
                        p
                    } else {
                        repo.join(p)
                    }
                };
                let common_dir = std::fs::canonicalize(&common_path)
                    .unwrap_or(common_path)
                    .to_string_lossy()
                    .into_owned();
                Ok((repo, common_dir))
            })
            .await
            .map_err(|e| ("invalid_request", e.to_string()))?
            .map_err(|msg| ("invalid_request", msg))?;

        let repo_lock = state.handoff.repo_lock(&common_dir);
        let _repo_guard = repo_lock.lock().await;

        let handoff_id_owned = handoff_id.to_owned();
        let branch_clone = branch_opt.clone();
        let common_dir_clone = common_dir.clone();
        let result = tokio::task::spawn_blocking(
            move || -> Result<crate::mcp_oauth::AppliedHandoffBundle, String> {
                let repo_str = repo.to_string_lossy().into_owned();
                let bundle_str = bundle_path.to_string_lossy().into_owned();

                // Pick worktree path under the per-repo lock so concurrent imports on the
                // same branch never claim the same directory, and enforce strict containment.
                let wt_clone = if preferred.exists() {
                    repo_worktrees_dir.join(&fallback_name)
                } else {
                    preferred
                };
                let valid_containment = wt_clone.parent() == Some(repo_worktrees_dir.as_path())
                    && wt_clone.starts_with(&repo_worktrees_dir)
                    && wt_clone
                        .file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| {
                            !n.is_empty() && n != "." && n != ".." && !n.contains(['/', '\\'])
                        });
                if !valid_containment {
                    return Err("Invalid worktree destination path.".into());
                }

                // Verify bundle prerequisites, fetching from remotes if missing.
                if !git_ok(&repo, &["bundle", "verify", &bundle_str]) {
                    let remotes: Vec<String> = git_output(&repo, &["remote"])
                        .unwrap_or_default()
                        .lines()
                        .filter(|l| !l.is_empty())
                        .map(str::to_owned)
                        .collect();
                    let configured = read_configured_remote(&repo, branch_clone.as_deref());
                    let mut candidates: Vec<String> = Vec::new();
                    for pref in [configured.as_deref(), Some("origin")]
                        .into_iter()
                        .flatten()
                    {
                        if remotes.iter().any(|r| r == pref)
                            && !candidates.iter().any(|c| c == pref)
                        {
                            candidates.push(pref.to_owned());
                        }
                    }
                    for r in remotes {
                        if !candidates.contains(&r) {
                            candidates.push(r);
                        }
                    }
                    let mut verified = false;
                    for name in candidates {
                        let _ = git_no_hooks_output(
                            &repo,
                            &["fetch", "--quiet", "--no-recurse-submodules", &name],
                            &[],
                        );
                        if git_ok(&repo, &["bundle", "verify", &bundle_str]) {
                            verified = true;
                            break;
                        }
                    }
                    if !verified {
                        return Err(
                            "This checkout lacks the commits the handoff builds on, even after fetching. Push the branch where it came from, then hand off again."
                                .into(),
                        );
                    }
                }

                let fetched = handoff_ref(&handoff_id_owned, "snapshot");
                let fetched_staged = handoff_ref(&handoff_id_owned, "index");
                let has_staged = git_output(
                    &repo,
                    &["bundle", "list-heads", &bundle_str, &fetched_staged],
                )
                .ok()
                .is_some_and(|s| !s.is_empty());

                let cleanup_refs = |repo: &Path| {
                    let _ = git_no_hooks_output(repo, &["update-ref", "-d", &fetched], &[]);
                    let _ = git_no_hooks_output(repo, &["update-ref", "-d", &fetched_staged], &[]);
                };

                let snap_spec = format!("+{fetched}:{fetched}");
                let staged_spec = format!("+{fetched_staged}:{fetched_staged}");
                let mut fetch_args = vec![
                    "fetch",
                    "--quiet",
                    "--no-tags",
                    "--no-recurse-submodules",
                    &bundle_str,
                    &snap_spec,
                ];
                if has_staged {
                    fetch_args.push(&staged_spec);
                }
                if let Err(err) = git_no_hooks_output(&repo, &fetch_args, &[]) {
                    cleanup_refs(&repo);
                    return Err(err);
                }

                // Verify snapshot commit and lineage against the sent metadata.
                let fetched_sha = match git_output(&repo, &["rev-parse", &fetched]) {
                    Ok(s) => s,
                    Err(e) => {
                        cleanup_refs(&repo);
                        return Err(e);
                    }
                };
                if fetched_sha != snapshot {
                    cleanup_refs(&repo);
                    return Err("The bundle does not hold the snapshot it was sent with.".into());
                }
                let lineage = git_output(&repo, &["rev-list", "--parents", "-n", "1", &fetched])
                    .unwrap_or_default();
                if lineage != format!("{snapshot} {tip}") {
                    cleanup_refs(&repo);
                    return Err("The snapshot was not made on the commit it was sent with.".into());
                }
                let staged_commit = if has_staged {
                    match git_output(&repo, &["rev-parse", &fetched_staged]) {
                        Ok(sc) => {
                            let sl =
                                git_output(&repo, &["rev-list", "--parents", "-n", "1", &sc])
                                    .unwrap_or_default();
                            if sl != format!("{sc} {tip}") {
                                cleanup_refs(&repo);
                                return Err(
                                    "The staged changes were not made on the commit they were sent with."
                                        .into(),
                                );
                            }
                            Some(sc)
                        }
                        Err(e) => {
                            cleanup_refs(&repo);
                            return Err(e);
                        }
                    }
                } else {
                    None
                };

                // Update or create the branch ref safely (fast-forward only, never clobber
                // checked-out or diverged local branches).
                let mut target_branch = branch_clone;
                let mut branch_ref_updated: Option<(String, Option<String>)> = None;
                if let Some(branch_name) = target_branch.clone() {
                    let ref_full = format!("refs/heads/{branch_name}");
                    let existing = git_output(&repo, &["rev-parse", "--verify", "--quiet", &ref_full]);
                    match existing {
                        Ok(current) => {
                            let wt_list = git_output(&repo, &["worktree", "list", "--porcelain"])
                                .unwrap_or_default();
                            let needle = format!("branch {ref_full}");
                            let checked_out = wt_list.lines().any(|l| l == needle);
                            if checked_out && current != tip {
                                cleanup_refs(&repo);
                                return Err(format!(
                                    "{branch_name} is checked out in another worktree here and differs. Switch that checkout off it, then hand off again."
                                ));
                            }
                            if current != tip {
                                if !git_ok(&repo, &["merge-base", "--is-ancestor", &current, &tip]) {
                                    cleanup_refs(&repo);
                                    return Err(format!(
                                        "{branch_name} here has commits the handed-off work lacks. Reconcile the branches, then hand off again."
                                    ));
                                }
                                if let Err(err) = git_no_hooks_output(
                                    &repo,
                                    &["update-ref", &ref_full, &tip, &current],
                                    &[],
                                ) {
                                    cleanup_refs(&repo);
                                    return Err(err);
                                }
                                branch_ref_updated = Some((ref_full, Some(current)));
                            }
                            if checked_out {
                                target_branch = None;
                            }
                        }
                        Err(_) => {
                            if let Err(err) =
                                git_no_hooks_output(&repo, &["update-ref", &ref_full, &tip, ""], &[])
                            {
                                cleanup_refs(&repo);
                                return Err(err);
                            }
                            branch_ref_updated = Some((ref_full, None));
                        }
                    }
                }

                let rollback_local = |repo: &Path,
                                      wt: Option<&Path>,
                                      branch_update: &Option<(String, Option<String>)>,
                                      tip: &str| {
                    if let Some(wt_path) = wt {
                        let _ = git_no_hooks_output(
                            repo,
                            &[
                                "worktree",
                                "remove",
                                "--force",
                                "--",
                                &wt_path.to_string_lossy(),
                            ],
                            &[],
                        );
                    }
                    if let Some((bref, prev)) = branch_update {
                        match prev {
                            Some(p) => {
                                let _ = git_no_hooks_output(
                                    repo,
                                    &["update-ref", bref, p, tip],
                                    &[],
                                );
                            }
                            None => {
                                let _ = git_no_hooks_output(
                                    repo,
                                    &["update-ref", "-d", bref, tip],
                                    &[],
                                );
                            }
                        }
                    }
                    cleanup_refs(repo);
                };

                if wt_clone.exists() {
                    rollback_local(&repo, None, &branch_ref_updated, &tip);
                    return Err("A checkout already sits where this one would go.".into());
                }
                if let Some(parent) = wt_clone.parent() {
                    if let Err(e) = std::fs::create_dir_all(parent) {
                        rollback_local(&repo, None, &branch_ref_updated, &tip);
                        return Err(format!("Could not create worktree directory: {e}"));
                    }
                }

                let wt_str = wt_clone.to_string_lossy().into_owned();
                let add_res = match target_branch.as_deref() {
                    None => git_no_hooks_output(
                        &repo,
                        &[
                            "worktree",
                            "add",
                            "--no-checkout",
                            "--detach",
                            "--",
                            &wt_str,
                            &tip,
                        ],
                        &[],
                    ),
                    Some(br) => git_no_hooks_output(
                        &repo,
                        &["worktree", "add", "--no-checkout", "--", &wt_str, br],
                        &[],
                    ),
                };
                if let Err(err) = add_res {
                    rollback_local(&repo, Some(&wt_clone), &branch_ref_updated, &tip);
                    return Err(err);
                }
                if git_output(&wt_clone, &["rev-parse", "HEAD"]).ok().as_deref()
                    != Some(tip.as_str())
                {
                    rollback_local(&repo, Some(&wt_clone), &branch_ref_updated, &tip);
                    return Err(
                        "The branch moved while the handed-off work was being checked out.".into(),
                    );
                }

                // Populate working tree from snapshot (no hooks, no submodules), then reset
                // index to the staged commit (or tip) so changes appear uncommitted.
                let snapshot_has_files = git_output(
                    &wt_clone,
                    &["ls-tree", "-z", "--name-only", &snapshot],
                )
                .ok()
                .is_some_and(|s| !s.is_empty());
                if snapshot_has_files {
                    if let Err(err) = git_no_hooks_output(
                        &wt_clone,
                        &[
                            "checkout",
                            "--no-overlay",
                            "--ignore-skip-worktree-bits",
                            &snapshot,
                            "--",
                            ".",
                        ],
                        &[],
                    ) {
                        rollback_local(&repo, Some(&wt_clone), &branch_ref_updated, &tip);
                        return Err(err);
                    }
                }
                let reset_target = staged_commit.as_deref().unwrap_or(&tip);
                let mut reset_args = Vec::new();
                if !snapshot_has_files {
                    reset_args.push("-c");
                    reset_args.push("core.sparseCheckout=false");
                }
                reset_args.extend_from_slice(&["reset", "--quiet", reset_target, "--", "."]);
                if let Err(err) = git_no_hooks_output(&wt_clone, &reset_args, &[]) {
                    rollback_local(&repo, Some(&wt_clone), &branch_ref_updated, &tip);
                    return Err(err);
                }

                cleanup_refs(&repo);
                let (branch_ref, branch_prev) = match branch_ref_updated {
                    Some((bref, prev)) => (Some(bref), prev),
                    None => (None, None),
                };
                Ok(crate::mcp_oauth::AppliedHandoffBundle {
                    worktree_path: wt_str,
                    branch: target_branch,
                    repo_root: repo_str,
                    common_dir: common_dir_clone,
                    branch_ref,
                    branch_prev,
                    branch_tip: Some(tip),
                })
            },
        )
        .await
        .map_err(|e| ("invalid_request", e.to_string()))?;

        crate::asset_http::delete_pending(state, attachment_id).await;
        result.map_err(|msg| ("invalid_request", msg))
    }
}

#[cfg(feature = "native")]
pub(crate) use native::{
    adopt, apply_bundle, apply_scratch, cancel, move_workspace, options, settle,
    spawn_background_recovery, start, undo_bundle, validate_project_worktree,
};

#[cfg(all(test, feature = "native"))]
mod tests {
    use super::*;
    use crate::rpc_protocol::Reply;
    use crate::{dispatch_orchestration_command, AppState, Event, Project};
    use std::path::{Path, PathBuf};

    async fn test_state() -> (tempfile::TempDir, Arc<AppState>) {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(dir.path(), Vec::new()).await.unwrap();
        (dir, state)
    }

    async fn add_project(state: &Arc<AppState>, id: &str, name: &str, path: &std::path::Path) {
        std::fs::create_dir_all(path).unwrap();
        let project = Project {
            id: id.into(),
            name: name.into(),
            path: path.to_string_lossy().into_owned(),
            created_at: crate::now(),
        };
        state.commit(Event::ProjectCreated(project)).await.unwrap();
    }

    async fn create_thread(state: &Arc<AppState>, thread_id: &str, project_id: &str, extra: Value) {
        let mut cmd = json!({
            "type": "thread.create",
            "commandId": format!("cmd:{thread_id}"),
            "threadId": thread_id,
            "projectId": project_id,
            "title": "Handoff test thread",
            "modelSelection": { "instanceId": "codex", "model": "gpt-5" },
            "runtimeMode": "full-access",
            "interactionMode": "default",
            "branch": null,
            "worktreePath": null,
            "createdBy": "user",
            "creationSource": "web",
        });
        if let Some(obj) = extra.as_object() {
            for (k, v) in obj {
                cmd[k] = v.clone();
            }
        }
        dispatch_orchestration_command(state.clone(), cmd)
            .await
            .unwrap();
    }

    async fn new_scratch_thread(state: &Arc<AppState>, id: &str) -> (String, PathBuf) {
        let project = crate::rpc::ensure_scratch_project(state).await.unwrap();
        let root = state.paths.base_dir.join("scratch");
        let folder = crate::scratch::folder_for_thread(&*state.workspace, &root, id, id)
            .await
            .unwrap();
        create_thread(
            state,
            id,
            &project,
            json!({"title":id,"worktreePath":folder}),
        )
        .await;
        (project, PathBuf::from(folder))
    }

    #[tokio::test]
    async fn scratch_promotion_keeps_files_and_moves_siblings_and_their_schedules_once() {
        let (_dir, state) = test_state().await;
        let (scratch, folder) = new_scratch_thread(&state, "main").await;
        std::fs::write(folder.join("keep.txt"), "untracked").unwrap();
        for id in ["archived", "side"] {
            create_thread(&state, id, &scratch, json!({"worktreePath":folder})).await;
        }
        new_scratch_thread(&state, "elsewhere").await;
        dispatch_orchestration_command(
            state.clone(),
            json!({
                "type":"thread.archive", "commandId":"archive", "threadId":"archived"
            }),
        )
        .await
        .unwrap();
        state
            .store
            .write()
            .await
            .threads
            .get_mut("side")
            .unwrap()
            .row["lineage"]["sideChat"] = json!(true);
        let at = crate::auth_service::iso(crate::platform::now_ms());
        for id in ["archived", "side", "elsewhere"] {
            state.scheduled_database.lock().await.save(&json!({
                "id":id,"threadId":id,"threadMode":"continue","title":"Weekly","prompt":"Check","enabled":true,
                "projectId":scratch,"schedule":{"type":"interval","everyMs":60_000},
                "workspaceStrategy":{"type":"root"},"modelSelection":{"instanceId":"codex","model":"fixture"},
                "runtimeMode":"auto","interactionMode":"default","createdBy":"user","creationSource":"web",
                "createdAt":at,"updatedAt":at,"nextRunAt":at,"lastRunStatus":"never","runCount":0
            })).unwrap();
        }
        let mut events = state.scheduled_task_events.subscribe();
        let params = json!({"threadId":"main"});
        let Reply::Success(created) =
            crate::rpc::dispatch(&state, "projects.createFromThread", &params).await
        else {
            panic!("promotion failed")
        };
        let project_id = created["projectId"].as_str().unwrap();
        assert_ne!(project_id, scratch);
        assert!(events.try_recv().is_ok());
        let Reply::Success(retry) = create_project_from_thread(&state, &params).await else {
            panic!("retry failed")
        };
        assert_eq!(retry, created);
        assert!(events.try_recv().is_err());
        let store = state.store.read().await;
        assert_eq!(store.projects.len(), 2);
        assert_eq!(store.projects[project_id].name, "main");
        assert_eq!(Path::new(&store.projects[project_id].path), folder);
        for id in ["main", "archived"] {
            let thread = &store.threads[id];
            assert_eq!(thread.project_id, project_id);
            assert_eq!(Path::new(&thread.cwd), folder);
            assert!(thread.stored_row()["worktreePath"].is_null());
        }
        assert!(store.threads["archived"].archived);
        for id in ["side", "elsewhere"] {
            assert_eq!(store.threads[id].project_id, scratch);
        }
        drop(store);
        let db = state.scheduled_database.lock().await;
        for (id, expected) in [
            ("archived", project_id),
            ("side", scratch.as_str()),
            ("elsewhere", scratch.as_str()),
        ] {
            let task = db.get(id).unwrap().unwrap();
            assert_eq!(task["projectId"], expected);
            assert_eq!(task["nextRunAt"], at);
        }
        assert_eq!(
            std::fs::read_to_string(folder.join("keep.txt")).unwrap(),
            "untracked"
        );
    }

    #[tokio::test]
    async fn scratch_promotion_refuses_shared_root_outside_folder_side_chat_and_busy_sibling() {
        let (dir, state) = test_state().await;
        let (project, folder) = new_scratch_thread(&state, "main").await;
        for (id, worktree) in [
            ("shared", Value::Null),
            ("outside", json!(dir.path())),
            ("side", json!(folder)),
            ("busy", json!(folder)),
        ] {
            create_thread(
                &state,
                id,
                &project,
                json!({"title":id,"worktreePath":worktree}),
            )
            .await;
        }
        {
            let mut store = state.store.write().await;
            store.threads.get_mut("side").unwrap().row["lineage"]["sideChat"] = json!(true);
            store.threads.get_mut("busy").unwrap().row["runtimeRequests"] =
                json!([{"status":"pending"}]);
        }
        for (id, message) in [
            (
                "shared",
                "Only a No project thread with its own folder can become a project.",
            ),
            (
                "outside",
                "Only a No project thread with its own folder can become a project.",
            ),
            ("side", "Side chats cannot change projects."),
            (
                "main",
                r#""busy" is still working. Finish or stop it first."#,
            ),
            ("missing", "Thread not found."),
        ] {
            let Reply::Failure(error) =
                create_project_from_thread(&state, &json!({"threadId":id})).await
            else {
                panic!("unexpected promotion of {id}")
            };
            assert_eq!(error["error"]["message"], message);
        }
        assert_eq!(state.store.read().await.projects.len(), 1);
    }

    #[tokio::test]
    async fn a_no_project_handoff_uses_the_folder_until_it_becomes_a_checkout() {
        let (_dir, state) = test_state().await;
        let (_, folder) = new_scratch_thread(&state, "scratch").await;
        let row = state.store.read().await.threads["scratch"].stored_row();
        for (checkout, expected) in [(false, None), (true, Some("target"))] {
            if checkout {
                assert!(native::git_ok(&folder, &["init"]));
                assert!(native::git_ok(
                    &folder,
                    &[
                        "-c",
                        "user.name=Fixture",
                        "-c",
                        "user.email=local@example.invalid",
                        "-c",
                        "commit.gpgSign=false",
                        "commit",
                        "--allow-empty",
                        "-m",
                        "root"
                    ]
                ));
            }
            let project = native::resolve_remote_project(
                &state,
                "scratch",
                "Title",
                &row,
                "env-target",
                folder.parent().unwrap().to_str(),
                Some("target"),
            )
            .await
            .unwrap();
            assert_eq!(project.as_deref(), expected);
            let Reply::Success(choices) = options(&state, &json!({"threadId":"scratch"})).await
            else {
                panic!("missing options")
            };
            assert_eq!(choices["scratch"], !checkout);
        }
        let marker = json!({"state":"departing","handoffId":"move","label":"Remote","environmentId":"env-target",
            "confirmingImport":true,"sentScratch":"pending-archive-tar"});
        let parsed: OrchestrationV2ThreadHandoff = serde_json::from_value(marker.clone()).unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap(), marker);
    }

    #[test]
    fn thread_handoff_serialization_omits_optional_fields() {
        let pending = OrchestrationV2ThreadHandoff::Pending {
            handoff_id: "h1".into(),
            environment_id: "env-2".into(),
            label: "VPS".into(),
            project_id: None,
            continuation_prompt: None,
            accepted_at: Some("2026-01-01T00:00:00.000Z".into()),
        };
        let encoded = serde_json::to_value(&pending).unwrap();
        assert_eq!(
            encoded,
            json!({
                "state": "pending",
                "handoffId": "h1",
                "environmentId": "env-2",
                "label": "VPS",
                "acceptedAt": "2026-01-01T00:00:00.000Z"
            })
        );
        assert!(encoded.get("projectId").is_none());
        assert!(encoded.get("continuationPrompt").is_none());
    }

    #[test]
    fn preview_theme_validation_and_stack_semantics() {
        let valid = json!({
            "threadId": "thread-1",
            "theme": {
                "appearance": "light",
                "colors": {
                    "--background": "#ffffff",
                    "--foreground": "oklch(0.2 0.01 250)"
                }
            }
        });
        let (tid, theme) = validate_preview_theme_payload(&valid).unwrap();
        assert_eq!(tid, "thread-1");
        assert_eq!(theme.appearance, "light");

        // Rejects invalid appearance, bad key, bad color.
        assert!(validate_preview_theme_payload(&json!({
            "threadId": "t",
            "theme": { "appearance": "sepia", "colors": {} }
        }))
        .is_err());
        assert!(validate_preview_theme_payload(&json!({
            "threadId": "t",
            "theme": { "appearance": "dark", "colors": { "bad-key": "#fff" } }
        }))
        .is_err());
        assert!(validate_preview_theme_payload(&json!({
            "threadId": "t",
            "theme": { "appearance": "dark", "colors": { "--bg": "url(javascript:alert(1))" } }
        }))
        .is_err());

        // LIFO viewer stack restores previous viewer theme on drop.
        let registry = Arc::new(PreviewThemes::default());
        assert!(registry.current("thread-1").is_none());
        let g1 = registry.watch(
            "thread-1".into(),
            HtmlPreviewTheme {
                appearance: "dark".into(),
                colors: HashMap::new(),
            },
        );
        assert_eq!(registry.current("thread-1").unwrap().appearance, "dark");
        let g2 = registry.watch("thread-1".into(), theme.clone());
        assert_eq!(registry.current("thread-1").unwrap().appearance, "light");
        drop(g2);
        assert_eq!(registry.current("thread-1").unwrap().appearance, "dark");
        drop(g1);
        assert!(registry.current("thread-1").is_none());
    }

    #[tokio::test]
    async fn thread_handoff_options_returns_empty_without_links_and_not_found_for_missing() {
        let (dir, state) = test_state().await;
        add_project(&state, "proj-1", "Demo", &dir.path().join("repo")).await;
        create_thread(&state, "t-1", "proj-1", json!({})).await;

        let missing = options(&state, &json!({ "threadId": "no-such-thread" })).await;
        let Reply::Failure(err) = missing else {
            panic!("expected failure");
        };
        assert_eq!(err["error"]["_tag"], "ThreadHandoffError");
        assert_eq!(err["error"]["reason"], "not_found");

        let ok = options(&state, &json!({ "threadId": "t-1" })).await;
        let Reply::Success(val) = ok else {
            panic!("expected success");
        };
        assert_eq!(val, json!({ "options": [], "scratch": false }));
    }

    #[tokio::test]
    async fn thread_handoff_start_cancel_and_projection_omit_handoff_when_absent() {
        let (dir, state) = test_state().await;
        add_project(&state, "proj-1", "Demo", &dir.path().join("repo")).await;
        create_thread(&state, "t-1", "proj-1", json!({})).await;

        // Thread without handoff omits "handoff" key in both app thread and shell.
        {
            let store = state.store.read().await;
            let thread = &store.threads["t-1"];
            assert!(thread.projection()["thread"].get("handoff").is_none());
            assert!(thread.shell().get("handoff").is_none());
        }

        // Start against unlinked env fails with refused.
        let unlinked = start(
            &state,
            &json!({ "threadId": "t-1", "environmentId": "env-missing" }),
        )
        .await;
        let Reply::Failure(err) = unlinked else {
            panic!("expected refusal");
        };
        assert_eq!(err["error"]["_tag"], "ThreadHandoffError");
        assert_eq!(err["error"]["reason"], "refused");

        // Setting handoff projects it onto both thread and shell, and cancel clears it cleanly.
        dispatch_orchestration_command(
            state.clone(),
            json!({
                "type": "thread.handoff.update",
                "commandId": "cmd:handoff:pending",
                "threadId": "t-1",
                "expected": null,
                "handoff": {
                    "state": "pending",
                    "handoffId": "hf-1",
                    "environmentId": "env-2",
                    "label": "Remote Box",
                    "acceptedAt": "2026-01-01T00:00:00.000Z"
                }
            }),
        )
        .await
        .unwrap();
        {
            let store = state.store.read().await;
            let thread = &store.threads["t-1"];
            assert_eq!(thread.projection()["thread"]["handoff"]["state"], "pending");
            assert_eq!(thread.shell()["handoff"]["handoffId"], "hf-1");
        }

        // Cancel clears pending handoff and removes key from projection & shell.
        let cancelled = cancel(&state, &json!({ "threadId": "t-1" })).await;
        assert!(matches!(cancelled, Reply::Success(v) if v == json!({})));
        {
            let store = state.store.read().await;
            let thread = &store.threads["t-1"];
            assert!(thread.projection()["thread"].get("handoff").is_none());
            assert!(thread.shell().get("handoff").is_none());
        }

        // Second cancel refuses with "This thread has no move to cancel."
        let second = cancel(&state, &json!({ "threadId": "t-1" })).await;
        let Reply::Failure(err) = second else {
            panic!("expected failure");
        };
        assert_eq!(err["error"]["reason"], "refused");
        assert_eq!(
            err["error"]["message"],
            "This thread has no move to cancel."
        );
    }

    #[tokio::test]
    async fn thread_handoff_adopt_lifts_fence_only_on_moved_threads() {
        let (dir, state) = test_state().await;
        add_project(&state, "proj-1", "Demo", &dir.path().join("repo")).await;
        create_thread(&state, "t-normal", "proj-1", json!({})).await;

        let refused = adopt(&state, &json!({ "threadId": "t-normal" })).await;
        let Reply::Failure(err) = refused else {
            panic!("expected failure");
        };
        assert_eq!(err["error"]["_tag"], "ThreadHandoffError");
        assert_eq!(err["error"]["reason"], "refused");

        let moved_id = imported_thread_id("env-remote", "t-src", "hf-1");
        create_thread(
            &state,
            &moved_id,
            "proj-1",
            json!({
                "linkOrigin": {
                    "sessionId": "sess-1",
                    "label": "Laptop",
                    "access": "auto"
                }
            }),
        )
        .await;
        {
            let store = state.store.read().await;
            assert!(link_origin_is_fenced(
                &store.threads[&moved_id].stored_row()["linkOrigin"]
            ));
        }

        let adopted = adopt(&state, &json!({ "threadId": moved_id })).await;
        assert!(matches!(adopted, Reply::Success(v) if v == json!({})));
        {
            let store = state.store.read().await;
            let origin = &store.threads[&moved_id].stored_row()["linkOrigin"];
            assert_eq!(origin["adopted"], true);
            assert!(!link_origin_is_fenced(origin));
        }
    }

    #[tokio::test]
    async fn threads_move_workspace_supports_project_directory_and_scratch_targets() {
        let (dir, state) = test_state().await;
        let repo_a = dir.path().join("repo-a");
        let repo_b = dir.path().join("repo-b");
        let custom_dir = dir.path().join("custom-dir");
        let repaired_dir = dir.path().join("repaired-dir");
        add_project(&state, "proj-a", "A", &repo_a).await;
        add_project(&state, "proj-b", "B", &repo_b).await;
        std::fs::create_dir_all(&custom_dir).unwrap();
        std::fs::create_dir_all(&repaired_dir).unwrap();
        create_thread(&state, "t-move", "proj-a", json!({})).await;

        // Move to another project.
        let moved = move_workspace(
            &state,
            &json!({
                "threadId": "t-move",
                "target": { "type": "project", "projectId": "proj-b" }
            }),
        )
        .await;
        let Reply::Success(val) = moved else {
            panic!("expected success, got {moved:?}");
        };
        assert_eq!(val["projectId"], "proj-b");
        assert_eq!(val["cwd"], repo_b.to_string_lossy().as_ref());

        // Move to an explicit directory.
        let moved_dir = move_workspace(
            &state,
            &json!({
                "threadId": "t-move",
                "target": { "type": "directory", "path": custom_dir.to_string_lossy() }
            }),
        )
        .await;
        let Reply::Success(val) = moved_dir else {
            panic!("expected success, got {moved_dir:?}");
        };
        assert_eq!(val["projectId"], "proj-b");
        let canon_custom = std::fs::canonicalize(&custom_dir).unwrap();
        assert_eq!(val["cwd"], canon_custom.to_string_lossy().as_ref());

        // Move to scratch ("No project").
        let moved_scratch = move_workspace(
            &state,
            &json!({
                "threadId": "t-move",
                "target": { "type": "scratch" }
            }),
        )
        .await;
        let Reply::Success(val) = moved_scratch else {
            panic!("expected success, got {moved_scratch:?}");
        };
        assert_ne!(val["projectId"], "proj-b");
        assert!(Path::new(val["cwd"].as_str().unwrap()).is_dir());

        // Repair project directory is refused while the original project directory still exists.
        create_thread(&state, "t-root", "proj-a", json!({})).await;
        let still_exists = move_workspace(
            &state,
            &json!({
                "threadId": "t-root",
                "target": { "type": "project-directory", "path": repaired_dir.to_string_lossy() }
            }),
        )
        .await;
        let Reply::Failure(err) = still_exists else {
            panic!("expected failure when project root still exists, got {still_exists:?}");
        };
        assert_eq!(
            err["error"]["message"],
            "The project directory is available. Reopen the thread and try again."
        );

        // Once the project directory is actually missing, project-directory repair succeeds.
        std::fs::remove_dir_all(&repo_a).unwrap();
        let repaired = move_workspace(
            &state,
            &json!({
                "threadId": "t-root",
                "target": { "type": "project-directory", "path": repaired_dir.to_string_lossy() }
            }),
        )
        .await;
        let Reply::Success(val) = repaired else {
            panic!("expected success, got {repaired:?}");
        };
        let canon_repaired = std::fs::canonicalize(&repaired_dir).unwrap();
        assert_eq!(val["projectId"], "proj-a");
        assert_eq!(val["cwd"], canon_repaired.to_string_lossy().as_ref());
        assert_eq!(
            state.store.read().await.threads["t-root"].cwd,
            canon_repaired.to_string_lossy()
        );

        // Relative directory path is refused.
        let rel = move_workspace(
            &state,
            &json!({
                "threadId": "t-root",
                "target": { "type": "directory", "path": "relative/path" }
            }),
        )
        .await;
        assert!(matches!(rel, Reply::Failure(_)));

        // Pending runtime request blocks workspace move.
        {
            let mut store = state.store.write().await;
            store.threads.get_mut("t-root").unwrap().row["runtimeRequests"] = json!([{
                "requestId": "req-1",
                "status": "pending",
                "kind": "approval",
            }]);
        }
        let blocked = move_workspace(
            &state,
            &json!({
                "threadId": "t-root",
                "target": { "type": "project", "projectId": "proj-b" }
            }),
        )
        .await;
        let Reply::Failure(err) = blocked else {
            panic!("expected refusal while runtime request is pending");
        };
        assert_eq!(
            err["error"]["message"],
            "Finish or stop the thread's current work before moving it."
        );
    }

    #[tokio::test]
    async fn departed_thread_refuses_new_messages_and_workspace_moves() {
        let (dir, state) = test_state().await;
        add_project(&state, "proj-1", "Demo", &dir.path().join("repo")).await;
        add_project(&state, "proj-2", "Other", &dir.path().join("repo-2")).await;
        create_thread(&state, "t-gone", "proj-1", json!({})).await;

        dispatch_orchestration_command(
            state.clone(),
            json!({
                "type": "thread.handoff.update",
                "commandId": "cmd:departing",
                "threadId": "t-gone",
                "expected": null,
                "handoff": {
                    "state": "departing",
                    "handoffId": "hf-9",
                    "environmentId": "env-2",
                    "label": "Remote"
                }
            }),
        )
        .await
        .unwrap();
        dispatch_orchestration_command(
            state.clone(),
            json!({
                "type": "thread.handoff.update",
                "commandId": "cmd:departed",
                "threadId": "t-gone",
                "expected": "departing",
                "handoff": {
                    "state": "departed",
                    "handoffId": "hf-9",
                    "environmentId": "env-2",
                    "label": "Remote",
                    "threadId": "thread:import:abc"
                }
            }),
        )
        .await
        .unwrap();

        let msg_err = dispatch_orchestration_command(
            state.clone(),
            json!({
                "type": "message.dispatch",
                "commandId": "cmd:msg:after-depart",
                "threadId": "t-gone",
                "messageId": "m-1",
                "text": "hello",
                "attachments": [],
                "modelSelection": { "instanceId": "codex", "model": "gpt-5" },
                "dispatchMode": { "type": "start_immediately" },
                "createdBy": "user",
                "creationSource": "web"
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(
            msg_err["cause"]["cause"],
            "This thread moved to Remote. Continue it there."
        );

        let resume_err = dispatch_orchestration_command(
            state.clone(),
            json!({
                "type": "queue.resume",
                "commandId": "cmd:resume:after-depart",
                "threadId": "t-gone"
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(
            resume_err["cause"]["cause"],
            "This thread moved to Remote. Continue it there."
        );

        let mv = move_workspace(
            &state,
            &json!({
                "threadId": "t-gone",
                "target": { "type": "project", "projectId": "proj-2" }
            }),
        )
        .await;
        assert!(matches!(mv, Reply::Failure(_)));
    }

    #[tokio::test]
    async fn sender_header_uses_percent_encoded_triple() {
        let (_dir, state) = test_state().await;
        let long_title = format!("fix/a b?c {}", "x".repeat(250));
        let header = native::sender_header_for_test(&state, "thread:1/2", &long_title);
        let parts: Vec<&str> = header.split('/').collect();
        assert_eq!(parts.len(), 3);
        assert_eq!(
            percent_encoding::percent_decode_str(parts[0])
                .decode_utf8()
                .unwrap(),
            state.environment_id
        );
        assert_eq!(
            percent_encoding::percent_decode_str(parts[1])
                .decode_utf8()
                .unwrap(),
            "thread:1/2"
        );
        let decoded_title = percent_encoding::percent_decode_str(parts[2])
            .decode_utf8()
            .unwrap();
        assert_eq!(decoded_title.chars().count(), 200);
        assert!(decoded_title.starts_with("fix/a b?c "));
    }

    #[tokio::test]
    async fn git_bundle_pack_apply_undo_and_worktree_validation_roundtrip() {
        let (dir, state) = test_state().await;
        let custom_wt_dir = dir.path().join("custom-worktrees");
        let _ = state.settings.update(
            &json!({ "patch": { "worktreesDirectory": custom_wt_dir.to_string_lossy() } }),
            false,
        );

        let src_repo = dir.path().join("src-repo");
        let dst_repo = dir.path().join("dst-repo");
        std::fs::create_dir_all(&src_repo).unwrap();

        let git = |cwd: &Path, args: &[&str]| {
            let out = std::process::Command::new("git")
                .current_dir(cwd)
                .args(args)
                .env("GIT_AUTHOR_NAME", "Test")
                .env("GIT_AUTHOR_EMAIL", "test@example.com")
                .env("GIT_COMMITTER_NAME", "Test")
                .env("GIT_COMMITTER_EMAIL", "test@example.com")
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };

        git(&src_repo, &["init", "-b", "main"]);
        std::fs::write(src_repo.join("base.txt"), "base\n").unwrap();
        git(&src_repo, &["add", "base.txt"]);
        git(&src_repo, &["commit", "-m", "initial"]);

        // Clone destination repo from src_repo so they share history.
        git(
            dir.path(),
            &[
                "clone",
                src_repo.to_str().unwrap(),
                dst_repo.to_str().unwrap(),
            ],
        );

        // Install a poisoned post-checkout hook in dst_repo to prove NO_HOOKS_ARGS prevents it.
        let hook_marker = dir.path().join("hook-ran");
        let hook_path = dst_repo.join(".git/hooks/post-checkout");
        std::fs::write(
            &hook_path,
            format!("#!/bin/sh\ntouch {}\n", hook_marker.display()),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&hook_path).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&hook_path, perms).unwrap();
        }

        // Make a new branch + commit + staged + unstaged + untracked changes in src_repo.
        git(&src_repo, &["checkout", "-b", "feat/handoff"]);
        std::fs::write(src_repo.join("base.txt"), "committed\n").unwrap();
        git(&src_repo, &["add", "base.txt"]);
        git(&src_repo, &["commit", "-m", "feat commit"]);
        std::fs::write(src_repo.join("staged.txt"), "staged\n").unwrap();
        git(&src_repo, &["add", "staged.txt"]);
        std::fs::write(src_repo.join("untracked.txt"), "untracked\n").unwrap();

        let out_dir = dir.path().join("bundles");
        std::fs::create_dir_all(&out_dir).unwrap();
        let packed = native::pack_git_bundle_for_test(&src_repo, "hf-pack-1", &out_dir).unwrap();
        assert_eq!(packed.branch.as_deref(), Some("feat/handoff"));
        assert_ne!(packed.snapshot, packed.tip);

        // Stage the bundle as a pending attachment on state using a valid pending-<uuid>-bundle id.
        let pending_id = format!("pending-{}-bundle", uuid::Uuid::new_v4());
        std::fs::create_dir_all(&state.paths.attachments).unwrap();
        std::fs::copy(
            &packed.bundle_path,
            state.paths.attachments.join(format!("{pending_id}.bundle")),
        )
        .unwrap();

        let applied = apply_bundle(
            &state,
            dst_repo.to_str().unwrap(),
            "hf-pack-1",
            &json!({
                "attachmentId": pending_id,
                "branch": packed.branch,
                "tip": packed.tip,
                "snapshot": packed.snapshot,
            }),
        )
        .await
        .expect("apply_bundle should succeed");

        assert!(
            !hook_marker.exists(),
            "post-checkout hook must never run during apply_bundle"
        );
        assert!(
            Path::new(&applied.worktree_path).starts_with(&custom_wt_dir),
            "worktree must respect worktreesDirectory setting"
        );
        assert_eq!(applied.branch.as_deref(), Some("feat/handoff"));
        assert_eq!(
            std::fs::read_to_string(Path::new(&applied.worktree_path).join("untracked.txt"))
                .unwrap(),
            "untracked\n"
        );
        assert_eq!(
            std::fs::read_to_string(Path::new(&applied.worktree_path).join("staged.txt")).unwrap(),
            "staged\n"
        );

        // validate_project_worktree accepts the created worktree and rejects arbitrary dirs.
        assert!(
            validate_project_worktree(dst_repo.to_str().unwrap(), &applied.worktree_path)
                .await
                .is_ok()
        );
        assert!(validate_project_worktree(
            dst_repo.to_str().unwrap(),
            dir.path().to_str().unwrap()
        )
        .await
        .is_err());

        // undo_bundle removes the worktree and deletes the newly created branch ref.
        let wt_path_check = PathBuf::from(&applied.worktree_path);
        undo_bundle(&state, applied).await;
        assert!(!wt_path_check.exists());
        let branch_check = std::process::Command::new("git")
            .current_dir(&dst_repo)
            .args(["rev-parse", "--verify", "refs/heads/feat/handoff"])
            .output()
            .unwrap();
        assert!(!branch_check.status.success());
    }

    #[tokio::test]
    async fn git_bundle_rejects_option_injection_and_path_traversal_and_handles_multibyte_handoff_id(
    ) {
        assert!(validate_branch_name("feat/handoff").is_ok());
        for bad_branch in [
            "",
            "--detach",
            "-f",
            "..",
            ".",
            "a\\b",
            "foo..bar",
            "bad\nbranch",
            "foo.lock",
        ] {
            assert!(
                validate_branch_name(bad_branch).is_err(),
                "branch {bad_branch:?} should be rejected"
            );
        }
        assert!(validate_handoff_id("hf-abc_123").is_ok());
        assert!(validate_handoff_id("hf-ééééééééé").is_ok());
        for bad_id in [
            "",
            "..",
            ".",
            "-flag",
            "../escape",
            "a/b",
            "a\\b",
            "a:b",
            "bad id",
            "bad\nid",
        ] {
            assert!(
                validate_handoff_id(bad_id).is_err(),
                "handoffId {bad_id:?} should be rejected"
            );
        }

        let (dir, state) = test_state().await;
        let repo = dir.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        let fake_pending = format!("pending-{}-bundle", uuid::Uuid::new_v4());
        std::fs::create_dir_all(&state.paths.attachments).unwrap();
        std::fs::write(
            state
                .paths
                .attachments
                .join(format!("{fake_pending}.bundle")),
            b"not-a-bundle",
        )
        .unwrap();

        let err_branch = apply_bundle(
            &state,
            repo.to_str().unwrap(),
            "hf-safe",
            &json!({
                "attachmentId": fake_pending,
                "branch": "--detach",
                "tip": "deadbeef",
                "snapshot": "cafebabe",
            }),
        )
        .await;
        assert!(matches!(err_branch, Err(("invalid_request", _))));

        let err_id = apply_bundle(
            &state,
            repo.to_str().unwrap(),
            "../escape",
            &json!({
                "attachmentId": fake_pending,
                "branch": "main",
                "tip": "deadbeef",
                "snapshot": "cafebabe",
            }),
        )
        .await;
        assert!(matches!(err_id, Err(("invalid_request", _))));
    }

    #[tokio::test]
    async fn concurrent_apply_bundle_serializes_per_repo_and_creates_distinct_worktrees() {
        let (dir, state) = test_state().await;
        let src_repo = dir.path().join("src-concurrent");
        let dst_repo = dir.path().join("dst-concurrent");
        std::fs::create_dir_all(&src_repo).unwrap();

        let git = |cwd: &Path, args: &[&str]| {
            let out = std::process::Command::new("git")
                .current_dir(cwd)
                .args(args)
                .env("GIT_AUTHOR_NAME", "Test")
                .env("GIT_AUTHOR_EMAIL", "test@example.com")
                .env("GIT_COMMITTER_NAME", "Test")
                .env("GIT_COMMITTER_EMAIL", "test@example.com")
                .output()
                .unwrap();
            assert!(out.status.success(), "git {:?} failed", args);
        };

        git(&src_repo, &["init", "-b", "main"]);
        std::fs::write(src_repo.join("base.txt"), "base\n").unwrap();
        git(&src_repo, &["add", "base.txt"]);
        git(&src_repo, &["commit", "-m", "initial"]);
        git(
            dir.path(),
            &[
                "clone",
                src_repo.to_str().unwrap(),
                dst_repo.to_str().unwrap(),
            ],
        );

        git(&src_repo, &["checkout", "-b", "feat/race"]);
        std::fs::write(src_repo.join("base.txt"), "race\n").unwrap();
        git(&src_repo, &["add", "base.txt"]);
        git(&src_repo, &["commit", "-m", "race commit"]);

        let out_dir = dir.path().join("bundles");
        std::fs::create_dir_all(&out_dir).unwrap();
        // Use a multibyte handoffId on the second call to verify safe char slicing too.
        let hid1 = "hf-race-11111111";
        let hid2 = "hf-éééééééé-2222";
        let p1 = native::pack_git_bundle_for_test(&src_repo, hid1, &out_dir).unwrap();
        let p2 = native::pack_git_bundle_for_test(&src_repo, hid2, &out_dir).unwrap();

        std::fs::create_dir_all(&state.paths.attachments).unwrap();
        let att1 = format!("pending-{}-bundle", uuid::Uuid::new_v4());
        let att2 = format!("pending-{}-bundle", uuid::Uuid::new_v4());
        std::fs::copy(
            &p1.bundle_path,
            state.paths.attachments.join(format!("{att1}.bundle")),
        )
        .unwrap();
        std::fs::copy(
            &p2.bundle_path,
            state.paths.attachments.join(format!("{att2}.bundle")),
        )
        .unwrap();

        let b1 = json!({
            "attachmentId": att1,
            "branch": p1.branch,
            "tip": p1.tip,
            "snapshot": p1.snapshot,
        });
        let b2 = json!({
            "attachmentId": att2,
            "branch": p2.branch,
            "tip": p2.tip,
            "snapshot": p2.snapshot,
        });
        let (r1, r2) = tokio::join!(
            apply_bundle(&state, dst_repo.to_str().unwrap(), hid1, &b1),
            apply_bundle(&state, dst_repo.to_str().unwrap(), hid2, &b2),
        );
        let a1 = r1.expect("first concurrent apply_bundle should succeed");
        let a2 = r2.expect("second concurrent apply_bundle should succeed");
        assert_ne!(a1.worktree_path, a2.worktree_path);
        assert!(Path::new(&a1.worktree_path).is_dir());
        assert!(Path::new(&a2.worktree_path).is_dir());
        // Exactly one got the branch and the other fell back to detached HEAD.
        assert_ne!(a1.branch.is_some(), a2.branch.is_some());
    }

    #[tokio::test]
    async fn workspace_move_clears_branch_on_change_preserves_on_repair_and_detaches_session_fresh()
    {
        let (dir, state) = test_state().await;
        let repo_a = dir.path().join("repo-a");
        let repo_b = dir.path().join("repo-b");
        let repaired_dir = dir.path().join("repaired-a");
        add_project(&state, "proj-a", "A", &repo_a).await;
        add_project(&state, "proj-b", "B", &repo_b).await;
        std::fs::create_dir_all(&repaired_dir).unwrap();

        create_thread(&state, "t-ws", "proj-a", json!({ "branch": "feat/old" })).await;
        // Seed a branchPullRequest and a completed historical run + resumable provider thread.
        let fixed_updated_at = "2025-01-01T00:00:00.000Z";
        {
            let mut store = state.store.write().await;
            let thread = store.threads.get_mut("t-ws").unwrap();
            thread.row["branch"] = json!("feat/old");
            thread.row["branchPullRequest"] =
                json!({ "number": 42, "url": "https://example.com/42" });
            thread.row["updatedAt"] = json!(fixed_updated_at);
            let hist_run = crate::Run {
                id: uuid::Uuid::new_v4(),
                thread_id: "t-ws".into(),
                provider: "codex".into(),
                status: "completed".into(),
                started_at: crate::now(),
                finished_at: Some(crate::now()),
                error: None,
                user_message_id: None,
                queue_held: false,
                restart_cut: None,
                restart_continuation_of: None,
                requeued_at: None,
                background_work: vec![],
                continuation: None,
                resend_owed: false,
                resends: 0,
                wire_id: None,
                driver: Some("codex".into()),
                model_selection: None,
                output_schema: None,
                fresh_context: false,
                ordinal: Some(1),
                cancelled_in_queue: false,
                steering_restarts: 0,
            };
            thread.runs.push(hist_run);
        }

        // In-place project-directory repair keeps branch, branchPullRequest, and updatedAt intact.
        std::fs::remove_dir_all(&repo_a).unwrap();
        let repaired = move_workspace(
            &state,
            &json!({
                "threadId": "t-ws",
                "target": { "type": "project-directory", "path": repaired_dir.to_string_lossy() }
            }),
        )
        .await;
        assert!(matches!(repaired, Reply::Success(_)));
        {
            let store = state.store.read().await;
            let row = store.threads["t-ws"].stored_row();
            assert_eq!(row["branch"], "feat/old");
            assert_eq!(row["branchPullRequest"]["number"], 42);
            assert_eq!(row["updatedAt"], fixed_updated_at);
        }

        // Moving to another project clears branch & branchPullRequest and bumps updatedAt,
        // without corrupting historical completed runs in provider.detached_runs.
        let moved = move_workspace(
            &state,
            &json!({
                "threadId": "t-ws",
                "target": { "type": "project", "projectId": "proj-b" }
            }),
        )
        .await;
        assert!(matches!(moved, Reply::Success(_)));
        {
            let store = state.store.read().await;
            let thread = &store.threads["t-ws"];
            let row = thread.stored_row();
            assert_eq!(row["branch"], Value::Null);
            assert_eq!(row["branchPullRequest"], Value::Null);
            assert_ne!(row["updatedAt"], fixed_updated_at);
            assert!(thread.provider.detached_runs.is_empty());
        }
    }

    #[tokio::test]
    async fn pending_handoff_request_card_survives_statev2_reload() {
        let (dir, state) = test_state().await;
        let repo = dir.path().join("repo");
        add_project(&state, "proj-1", "Demo", &repo).await;
        create_thread(&state, "t-reload", "proj-1", json!({})).await;

        let run = crate::Run {
            id: uuid::Uuid::new_v4(),
            thread_id: "t-reload".into(),
            provider: "codex".into(),
            status: "running".into(),
            started_at: crate::now(),
            finished_at: None,
            error: None,
            user_message_id: None,
            queue_held: false,
            restart_cut: None,
            restart_continuation_of: None,
            requeued_at: None,
            background_work: vec![],
            continuation: None,
            resend_owed: false,
            resends: 0,
            wire_id: Some("run:reload-1".into()),
            driver: Some("codex".into()),
            model_selection: None,
            output_schema: None,
            fresh_context: false,
            ordinal: Some(1),
            cancelled_in_queue: false,
            steering_restarts: 0,
        };
        state.commit(Event::RunStarted(run)).await.unwrap();
        let node_id = {
            let store = state.store.read().await;
            let t = &store.threads["t-reload"];
            t.starting_run_ids(&t.runs[0]).unwrap().root_node
        };

        dispatch_orchestration_command(
            state.clone(),
            json!({
                "type": "handoff_request.record",
                "commandId": "cmd:reload:card-1",
                "threadId": "t-reload",
                "runId": "run:reload-1",
                "nodeId": node_id,
                "turnItemId": "turn-item:handoff-request:reload-1",
                "handoffStatus": "pending",
                "environmentId": "env-remote",
                "label": "Remote Box",
            }),
        )
        .await
        .unwrap();

        // Simulate a server restart / statev2 reload where `link_requests` starts empty
        // and the pending handoff_request card lives only in `stored["turnItems"]`.
        let original_ordinal = {
            let mut store = state.store.write().await;
            let snapshot = store.threads["t-reload"].full_projection();
            let card_in_stored = snapshot["turnItems"]
                .as_array()
                .unwrap()
                .iter()
                .find(|i| i["id"] == "turn-item:handoff-request:reload-1")
                .expect("card persisted in projection turnItems");
            let ord = card_in_stored["ordinal"].as_u64().unwrap();
            let reloaded = crate::Thread::from_stored(snapshot, Some(repo.to_str().unwrap()));
            assert!(reloaded.link_requests.is_empty());
            store.threads.insert("t-reload".into(), reloaded);
            ord
        };

        // Declining the reloaded card via threadHandoff.cancel must find and update it.
        let declined = cancel(
            &state,
            &json!({
                "threadId": "t-reload",
                "turnItemId": "turn-item:handoff-request:reload-1"
            }),
        )
        .await;
        assert!(matches!(declined, Reply::Success(v) if v == json!({})));
        {
            let store = state.store.read().await;
            let cards = crate::orchestration::handoff_request_cards(&store.threads["t-reload"]);
            let card = cards
                .iter()
                .find(|c| c["id"] == "turn-item:handoff-request:reload-1")
                .expect("updated card present");
            assert_eq!(card["handoffStatus"], "declined");
            assert_eq!(card["ordinal"].as_u64(), Some(original_ordinal));
        }
    }

    #[test]
    fn rpc_scope_checks_cover_thread_moves_and_preview_methods() {
        let read_only: crate::auth_service::Session = serde_json::from_value(json!({
            "id": "s-read",
            "permissions": ["orchestration:read"],
            "method": "test",
            "expires": 0,
            "owner": false
        }))
        .unwrap();
        let empty: crate::auth_service::Session = serde_json::from_value(json!({
            "id": "s-none",
            "permissions": [],
            "method": "test",
            "expires": 0,
            "owner": false
        }))
        .unwrap();
        assert!(crate::dispatch::check(
            &read_only,
            "threadHandoff.options",
            &json!({"threadId": "thread-1"})
        )
        .is_ok());
        assert!(crate::dispatch::check(
            &read_only,
            "subscribeHtmlPreviewTheme",
            &json!({"threadId": "thread-1", "theme": "dark"})
        )
        .is_ok());
        assert!(crate::dispatch::check(
            &empty,
            "threadHandoff.options",
            &json!({"threadId": "thread-1"})
        )
        .is_err());
        assert!(crate::dispatch::check(
            &empty,
            "subscribeHtmlPreviewTheme",
            &json!({"threadId": "thread-1", "theme": "dark"})
        )
        .is_err());
        for (op, payload) in [
            (
                "threadHandoff.start",
                json!({"threadId": "thread-1", "environmentId": "env-1"}),
            ),
            ("threadHandoff.cancel", json!({"threadId": "thread-1"})),
            ("threadHandoff.adopt", json!({"threadId": "thread-1"})),
            ("projects.createFromThread", json!({"threadId": "thread-1"})),
            (
                "threads.moveWorkspace",
                json!({"threadId": "thread-1", "target": {"kind": "worktree"}}),
            ),
        ] {
            let err = crate::dispatch::check(&read_only, op, &payload).unwrap_err();
            let Reply::Failure(f) = err else {
                panic!("expected authorization failure for {op}");
            };
            assert_eq!(f["error"]["_tag"], "EnvironmentAuthorizationError");
            assert_eq!(f["error"]["requiredPermission"], "orchestration:operate");
        }
    }

    #[tokio::test]
    async fn subscribe_html_preview_theme_streams_true_and_clears_on_interrupt() {
        use futures_util::{SinkExt, StreamExt};
        use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Message};

        let dir = tempfile::tempdir().unwrap();
        let auth = crate::auth_service::AuthService::with_bootstrap("theme-test-cred");
        let state = AppState::with_auth(dir.path(), Vec::new(), auth)
            .await
            .unwrap();
        state.disable_provider_status_checks();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let server_state = state.clone();
        let server_task = tokio::spawn(crate::serve_bound(
            server_state,
            listener,
            None,
            async move {
                let _ = stop_rx.await;
            },
        ));

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{port}/api/auth/browser-session"))
            .json(&json!({ "credential": "theme-test-cred" }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let cookie = resp
            .headers()
            .get("set-cookie")
            .unwrap()
            .to_str()
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .to_owned();

        let mut req = format!("ws://127.0.0.1:{port}/ws?orchestrationProtocol=2")
            .into_client_request()
            .unwrap();
        req.headers_mut().insert("Cookie", cookie.parse().unwrap());
        let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();

        let subscribe = json!({
            "_tag": "Request",
            "id": "sub-1",
            "tag": "subscribeHtmlPreviewTheme",
            "payload": {
                "threadId": "thread-preview-1",
                "theme": {
                    "appearance": "light",
                    "colors": { "--background": "#fafafa" }
                }
            },
            "traceId": "d7141472973adbc5885c2090be332466",
            "spanId": "3b63c3eea503e7b0",
            "sampled": true,
            "headers": []
        });
        ws.send(Message::Text(subscribe.to_string())).await.unwrap();
        let frame_text = loop {
            match ws.next().await.unwrap().unwrap() {
                Message::Text(t) => break t,
                _ => continue,
            }
        };
        let frame: Value = serde_json::from_str(&frame_text).unwrap();
        assert_eq!(frame["_tag"], "Chunk");
        assert_eq!(frame["values"], json!([true]));

        // While subscribed, the preview theme is active on the server.
        let current = state.preview_themes.current("thread-preview-1").unwrap();
        assert_eq!(current.appearance, "light");
        assert_eq!(
            current.colors.get("--background").map(String::as_str),
            Some("#fafafa")
        );

        // Interrupting the stream drops the guard and clears the active preview theme.
        let interrupt = json!({ "_tag": "Interrupt", "requestId": "sub-1" });
        ws.send(Message::Text(interrupt.to_string())).await.unwrap();
        let exit_text = loop {
            match ws.next().await.unwrap().unwrap() {
                Message::Text(t) => break t,
                _ => continue,
            }
        };
        let exit: Value = serde_json::from_str(&exit_text).unwrap();
        assert_eq!(exit["_tag"], "Exit");
        assert!(state.preview_themes.current("thread-preview-1").is_none());

        let _ = ws.close(None).await;
        let _ = stop_tx.send(());
        let _ = server_task.await;
    }
}

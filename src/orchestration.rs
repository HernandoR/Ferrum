//! Orchestration commands (`orchestration.dispatchCommand`): checks, then the
//! events each command commits. Dispatch runs over the control state; what
//! it needs beyond that (policy, run execution, guest shares) comes from a
//! [`CommandHost`].
use super::{now, CommandReceipt, ConversationMessage, Event, Run, Thread};
use crate::control_state::ControlState;
use serde_json::{json, Value};
use std::{collections::HashMap, sync::Arc};
use tokio::sync::{oneshot, Mutex};
use uuid::Uuid;

mod feedback_request;
mod handoff;
pub(crate) use handoff::{handoff_request_cards, has_pending_runtime_request};
mod secret_request;
mod steer;

/// What command dispatch needs from the server beyond the control state.
pub(crate) trait CommandHost:
    std::ops::Deref<Target = ControlState> + crate::workspace::MaybeSendSync + Sized
{
    /// Held while a command checks and commits, so commands apply one at a time.
    fn mutation_lock(&self) -> &Mutex<()>;
    /// The managed policy's summary, when a policy applies.
    fn policy_summary(&self) -> Option<&Value>;
    fn runtime_denial(&self, mode: &str) -> Option<String>;
    fn provider_denial(&self, driver: &str) -> Option<String>;
    /// The effective settings.
    fn effective_settings(&self) -> anyhow::Result<Value>;
    fn workspace(&self) -> &dyn crate::workspace::Workspace;
    /// Running runs by id; resolving a sender stops its run.
    fn cancellations(&self) -> &Mutex<HashMap<Uuid, oneshot::Sender<()>>>;
    /// Execute `run` in the background until it ends or `cancel` resolves,
    /// recording a failure to start or run as the run's end.
    fn launch_run(
        self: Arc<Self>,
        run: Run,
        cwd: String,
        text: String,
        cancel: oneshot::Receiver<()>,
    );
    /// Mark `run`'s turn as stopped by a session detach, before its cancel
    /// fires: a driver whose session is the thread's own process (Claude)
    /// then ends that process instead of interrupting the turn, as the
    /// reference's detach does. Hosts without local provider turns ignore it.
    fn detach_turn(&self, _run: Uuid) {}
    /// Unload the detached thread's native Codex `thread` from `instance`'s
    /// shared app-server once its turn ended, or close its Claude session's
    /// CLI. Hosts without local provider turns ignore it.
    fn unload_provider_thread(&self, _instance: &str, _thread: &str) {}
    /// A queued run of `thread_id` was cancelled before it started: a host
    /// that opens provider continuations retires the wake of one that ends
    /// so (`onRunEndedWithoutStarting`). Hosts without them ignore it.
    fn queued_run_cancelled(self: Arc<Self>, _thread_id: String) {}
    /// Run a `thread-title.generate` effect in the background. Hosts that
    /// run no provider CLIs ignore it.
    fn generate_title(self: Arc<Self>, _effect: crate::title_generation::TitleEffect) {}
    /// A rollback after its dispatch (the reference's `provider-thread.rollback` effect): the
    /// files restored, then the conversation rewound. A host without it leaves both.
    fn restore_checkpoint_files(self: Arc<Self>, _effect: CheckpointRestore) {}
    /// Refresh a newly linked pull request after its link command commits.
    /// Hosts without a provider service leave the link unsynchronized.
    fn sync_pull_request_link(self: Arc<Self>, _thread_id: String, _target: Value) {}
    /// Settle a pending thread handoff after its active run ends.
    fn settle_handoff(self: Arc<Self>, _thread_id: String) {}
    /// Whether the host's runs call [`after_run`] and
    /// [`crate::turn::TurnHost::turn_stopped`] as they end, so work may wait
    /// for a run's end as the reference's reactors do: a wake queued behind
    /// a busy parent, a delivery settled when its wake ends, a stop's
    /// delegated tasks stopped once its turn ended. Without them a delivery
    /// waits for an idle parent and is accepted with its message.
    fn hooks_run_ends(&self) -> bool {
        false
    }
    fn close_guest_thread(&self, thread_id: &str) -> Result<(), String>;
    fn resolve_guest_message(
        &self,
        thread_id: &str,
        message_id: &str,
        outcome: &str,
    ) -> Result<(), String>;
}

// Match ProjectIconOverride. Drop extra fields rather than persisting an
// unchecked icon into a shell that every connected client must decode.
fn thread_group_icon(icon: &Value) -> Result<Value, String> {
    use regex::Regex;
    use std::sync::LazyLock;
    use unicode_segmentation::UnicodeSegmentation;

    static MONOGRAM: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^[\p{L}\p{N}][\p{L}\p{N}\p{M}\u200c\u200d]*$").unwrap());
    let field = |key: &str, max: usize| {
        icon[key]
            .as_str()
            .map(crate::settings::schema::trim)
            .filter(|s| !s.is_empty() && s.encode_utf16().count() <= max)
            .ok_or_else(|| format!("Invalid group icon {key}"))
    };
    let color = || match icon["color"].as_str() {
        Some(
            color @ ("gray" | "red" | "orange" | "amber" | "yellow" | "lime" | "green" | "emerald"
            | "teal" | "cyan" | "sky" | "blue" | "indigo" | "violet" | "purple"
            | "fuchsia" | "pink" | "rose"),
        ) => Ok(color),
        _ => Err("Invalid group icon color"),
    };
    match icon["kind"].as_str() {
        Some("emoji") => Ok(json!({"kind": "emoji", "emoji": field("emoji", 32)?})),
        Some("lucide") => {
            let name = field("name", 64)?;
            if !name.split('-').all(|part| {
                !part.is_empty()
                    && part
                        .bytes()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
            }) {
                return Err("Invalid group icon name".into());
            }
            Ok(json!({"kind": "lucide", "name": name, "color": color()?}))
        }
        Some("monogram") => {
            let text = field("text", 32)?;
            if !MONOGRAM.is_match(text) {
                return Err("Invalid group monogram".into());
            }
            if text.graphemes(true).count() > 2 {
                return Err("Group monograms must contain at most two characters.".into());
            }
            Ok(json!({"kind": "monogram", "text": text, "color": color()?}))
        }
        _ => Err("Invalid group icon kind".into()),
    }
}

pub(crate) fn validate_thread_group_at(
    value: &Value,
    parent: Option<&str>,
) -> Result<Value, String> {
    let path = |field: Option<&str>| match (parent, field) {
        (Some(p), Some(f)) => format!("[\"{p}\"][\"{f}\"]"),
        (Some(p), None) => format!("[\"{p}\"]"),
        (None, Some(f)) => format!("[\"{f}\"]"),
        (None, None) => String::new(),
    };
    let err = |msg: &str, field: Option<&str>| {
        let p = path(field);
        if p.is_empty() {
            msg.to_owned()
        } else {
            format!("{msg}\n  at {p}")
        }
    };
    let Some(obj) = value.as_object() else {
        return Err(err("Expected object", None));
    };
    let id_raw = match obj.get("id") {
        None => return Err(err("Missing key", Some("id"))),
        Some(v) => v
            .as_str()
            .ok_or_else(|| err("Expected string", Some("id")))?,
    };
    let id = crate::settings::schema::trim(id_raw);
    if id.is_empty() {
        return Err(err("Expected a non-blank string", Some("id")));
    }
    if id.encode_utf16().count() > 64 {
        return Err(err(
            "Expected a value with a length of at most 64",
            Some("id"),
        ));
    }
    if !id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(err(
            "Expected a string matching the RegExp ^[a-zA-Z0-9_-]+$",
            Some("id"),
        ));
    }
    let name_raw = match obj.get("name") {
        None => return Err(err("Missing key", Some("name"))),
        Some(v) => v
            .as_str()
            .ok_or_else(|| err("Expected string", Some("name")))?,
    };
    let name = crate::settings::schema::trim(name_raw);
    if name.is_empty() {
        return Err(err("Expected a non-blank string", Some("name")));
    }
    if name.encode_utf16().count() > 80 {
        return Err(err(
            "Expected a value with a length of at most 80",
            Some("name"),
        ));
    }
    if name.chars().any(char::is_control) {
        return Err(err(
            "Expected a string matching the RegExp ^[^\\p{Cc}]+$",
            Some("name"),
        ));
    }
    let mut group = json!({ "id": id, "name": name });
    if let Some(icon) = obj.get("icon") {
        group["icon"] = thread_group_icon(icon).map_err(|message| err(&message, Some("icon")))?;
    }
    Ok(group)
}

pub(crate) fn validate_thread_group(value: &Value) -> Result<Value, String> {
    validate_thread_group_at(value, None)
}

pub(crate) fn validate_thread_group_nullable_at(
    value: &Value,
    parent: Option<&str>,
) -> Result<Option<Value>, String> {
    if value.is_null() {
        return Ok(None);
    }
    validate_thread_group_at(value, parent).map(Some)
}

pub(crate) fn validate_thread_group_nullable(value: &Value) -> Result<Option<Value>, String> {
    validate_thread_group_nullable_at(value, None)
}

// The expectedGroup precondition guards membership and renames only. An
// unrelated icon change must not block moving a thread to a different group.
fn matches_expected_group(a: Option<&Value>, b: Option<&Value>) -> bool {
    fn norm(v: Option<&Value>) -> Option<(&str, &str)> {
        let obj = v.filter(|v| v.is_object())?;
        Some((obj.get("id")?.as_str()?, obj.get("name")?.as_str()?))
    }
    norm(a) == norm(b)
}

fn same_thread_group(a: Option<&Value>, b: Option<&Value>) -> bool {
    matches_expected_group(a, b) && a.and_then(|v| v.get("icon")) == b.and_then(|v| v.get("icon"))
}

pub(crate) fn new_group_for_thread(row: &Value) -> Option<Value> {
    let rel = row["lineage"]["relationshipToParent"].as_str();
    if rel == Some("subagent") || row["delegatedFrom"].is_object() {
        return None;
    }
    let title = row["title"].as_str().unwrap_or("");
    let mut collapsed = String::new();
    let mut in_space = false;
    for ch in title.chars() {
        if ch.is_control() || ch.is_whitespace() {
            if !collapsed.is_empty() {
                in_space = true;
            }
        } else {
            if in_space {
                collapsed.push(' ');
                in_space = false;
            }
            collapsed.push(ch);
        }
    }
    let mut name = String::new();
    for ch in collapsed.trim().chars() {
        if name.encode_utf16().count() + ch.len_utf16() > 80 {
            break;
        }
        name.push(ch);
    }
    let name = name.trim();
    let name = if name.is_empty() {
        "Thread group"
    } else {
        name
    };
    Some(json!({
        "id": crate::platform::uuid_v4().to_string(),
        "name": name,
    }))
}

pub(crate) async fn dispatch_orchestration_command<H: CommandHost>(
    state: Arc<H>,
    command: Value,
) -> Result<u64, Value> {
    dispatch_command(state, command, None).await
}

/// A rollback after its dispatch, for the rollback `request_id`: `thread_id`'s folder `cwd`
/// back to the checkpoint `tree` when files are restored, then the runs after `target` undone.
#[derive(Clone, Debug)]
pub(crate) struct CheckpointRestore {
    pub(crate) thread_id: String,
    pub(crate) request_id: String,
    /// The folder to restore; `None` rewinds the conversation only (`restoreFiles: false`).
    pub(crate) cwd: Option<String>,
    /// The checkpoint of the thread's own folder, `None` when it has none (missing).
    pub(crate) tree: Option<String>,
    /// The run whose checkpoint the thread goes back to (0: the thread's start).
    pub(crate) target: u64,
}

/// `repositoryRewindCheckpoint`: the checkpoint a repository goes back to for the rollback to
/// run `target`: its first usable one from the target on, unless that is a later run's own
/// (it holds that run's changes) or a run of its that left no tree lies before it.
pub(crate) fn rewind_checkpoint(
    checkpoints: &[&crate::RepositoryCheckpoint],
    target: u64,
) -> Option<String> {
    let first = checkpoints.iter().find(|checkpoint| {
        checkpoint.ordinal >= target && !checkpoint.missing && !checkpoint.stale
    })?;
    if first.ordinal != target && !first.baseline {
        return None;
    }
    let gap = checkpoints.iter().any(|checkpoint| {
        !checkpoint.baseline
            && checkpoint.missing
            && checkpoint.ordinal > target
            && checkpoint.ordinal < first.ordinal
    });
    (!gap).then(|| first.tree.clone())
}

/// `SHARED_WORKSPACE_RESTORE_MESSAGE`.
pub(crate) const SHARED_WORKSPACE_RESTORE_MESSAGE: &str = "File restore requires an isolated worktree. This workspace may contain changes from another thread or a side chat. Rewind the conversation without restoring files instead, or delete side chats you no longer need.";

/// `isCheckpointRestoreIsolated`: whether restoring `thread_id`'s files touches no folder
/// another thread works in. A thread without a worktree of its own never is; nor is one whose
/// checkpoint was taken elsewhere (`checkpoint_cwd`). Otherwise the restored folders (the
/// worktree and the thread's nested repositories) must neither hold nor lie inside a folder of
/// any other thread that is not deleted: its worktree, or its project folder when it has none,
/// and its checkpoint folders. An idle side chat on the same worktree that ran no command,
/// file change or dynamic tool does not count. The reference's exemption for finished
/// subagent children is not made yet: such a child refuses.
fn restore_isolated(
    store: &crate::Store,
    thread_id: &str,
    worktree: Option<&str>,
    checkpoint_cwd: &str,
) -> bool {
    let Some(worktree) = worktree else {
        return false;
    };
    let resolve =
        |path: &str| std::fs::canonicalize(path).unwrap_or_else(|_| std::path::PathBuf::from(path));
    let own = resolve(worktree);
    if resolve(checkpoint_cwd) != own {
        return false;
    }
    let mut restored = vec![own];
    if let Some(thread) = store.threads.get(thread_id) {
        restored.extend(
            thread
                .repository_checkpoints
                .iter()
                .map(|checkpoint| resolve(&checkpoint.cwd)),
        );
    }
    let overlaps = |other: &std::path::Path| {
        restored
            .iter()
            .any(|folder| folder.starts_with(other) || other.starts_with(folder))
    };
    for (id, other) in &store.threads {
        if id == thread_id || !other.row["deletedAt"].is_null() {
            continue;
        }
        // An idle side chat that only answered questions never touched the shared worktree.
        if other.row["lineage"]["sideChat"] == true
            && !other.runs.iter().any(|run| {
                matches!(
                    run.status.as_str(),
                    "preparing" | "starting" | "running" | "waiting" | "queued"
                )
            })
            && other.row["worktreePath"].as_str() == Some(worktree)
            && !other.full_projection()["turnItems"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|item| {
                    matches!(
                        item["type"].as_str(),
                        Some("command_execution" | "file_change" | "dynamic_tool")
                    )
                })
        {
            continue;
        }
        let mut paths: Vec<String> = Vec::new();
        match other.row["worktreePath"]
            .as_str()
            .filter(|path| !path.is_empty())
        {
            Some(path) => paths.push(path.to_owned()),
            None => {
                let root = store
                    .project_rows
                    .get(&other.project_id)
                    .and_then(|row| row["workspaceRoot"].as_str())
                    .map(str::to_owned)
                    .or_else(|| {
                        store
                            .projects
                            .get(&other.project_id)
                            .map(|p| p.path.clone())
                    });
                match root {
                    Some(root) => paths.push(root),
                    None => return false,
                }
            }
        }
        paths.extend(
            other
                .checkpoints
                .iter()
                .map(|checkpoint| checkpoint.cwd.clone()),
        );
        paths.extend(
            other
                .repository_checkpoints
                .iter()
                .map(|checkpoint| checkpoint.cwd.clone()),
        );
        // A folder that is gone holds nothing to protect.
        if paths
            .iter()
            .filter_map(|path| std::fs::canonicalize(path).ok())
            .any(|path| overlaps(&path))
        {
            return false;
        }
    }
    true
}

/// The reason a stop without one records: a person stopped the run
/// (`RunExecutionService.USER_STOP_REASON`).
pub(crate) const USER_STOP_REASON: &str = "Stopped by user";

/// Where a delegated delivery (`completion`) on `thread_id` steers: into the
/// running turn, when every task it carries wakes the parent always and that
/// turn's steering does not interrupt its tools, as the reference's
/// `dispatchMessage` decides; since #39528 that includes Claude turns. A
/// steer that reaches the CLI is delivered, even when its turn completes
/// before Claude takes it (Claude answers it next, as a wake); one whose
/// turn ended before it was sent is sent again as a run of its own
/// (`delegation::after_run`).
pub(crate) async fn delivery_steer_target<H: CommandHost>(
    state: &Arc<H>,
    thread_id: &str,
    completion: &Value,
) -> Option<steer::Target> {
    {
        let store = state.store.read().await;
        let thread = store.threads.get(thread_id)?;
        let tasks = thread.stored_row()["subagents"].clone();
        let always = completion["taskIds"].as_array().is_some_and(|ids| {
            ids.iter().all(|id| {
                tasks
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|task| task["id"] == *id && task["completionWake"] == "always")
            })
        });
        if !always {
            return None;
        }
    }
    notification_steer_target(state, thread_id).await
}

async fn notification_steer_target<H: CommandHost>(
    state: &Arc<H>,
    thread_id: &str,
) -> Option<steer::Target> {
    let running = {
        let store = state.store.read().await;
        let thread = store.threads.get(thread_id)?;
        let run = thread.runs.iter().find(|run| run.status == "running")?;
        let ids = thread.provider_run_ids(run)?;
        let capabilities: Value =
            serde_json::from_str(include_str!("provider_capabilities.json")).unwrap_or_default();
        let turns = &capabilities[ids.driver.as_str()]["turns"];
        (turns["supportsActiveSteering"] == true && turns["activeSteeringInterruptsTools"] != true)
            .then(|| run.wire_id())?
    };
    let mut steering = json!({"dispatchMode": {"type": "steer_active", "targetRunId": running}});
    steering["threadId"] = json!(thread_id);
    match steer::plan(state, thread_id, &steering).await {
        Ok(steer::SteerPlan::Steer(target)) => Some(target),
        _ => None,
    }
}

/// Dispatch the server's own `message.dispatch` that continues `source`, a
/// run a restart cut off, with the checks a client's message gets.
pub(crate) async fn dispatch_restart_continuation<H: CommandHost>(
    state: Arc<H>,
    command: Value,
    source: Uuid,
) -> Result<u64, Value> {
    dispatch_command(state, command, Some(source)).await
}

/// Why `thread.settle` may not settle `thread` now, as the reference's
/// orchestrator refuses it: another run arrived since the caller looked
/// (`expectedLatestRunId`), or the thread still waits on a question, runs, or
/// holds a message the user queued.
fn settle_blocker(thread: &crate::Thread, command: &Value) -> Option<String> {
    let projection = thread.full_projection();
    let runs = projection["runs"].as_array().cloned().unwrap_or_default();
    let id = &thread.id;
    if let Some(expected) = command.get("expectedLatestRunId").and_then(Value::as_str) {
        let latest = runs.iter().max_by_key(|run| run["ordinal"].as_u64());
        if latest.and_then(|run| run["id"].as_str()) != Some(expected) {
            return Some("The thread received another run before settlement.".into());
        }
    }
    let messages = projection["messages"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let automatic = |message_id: &Value| {
        messages.iter().any(|message| {
            message["id"] == *message_id
                && message["role"] == "user"
                && (message["createdBy"].as_str().is_some_and(|by| by != "user")
                    || !message["scheduledTaskId"].is_null()
                    || !message["notification"].is_null()
                    || !message["delegatedCompletion"].is_null())
        })
    };
    let running = runs.iter().any(|run| {
        matches!(
            run["status"].as_str(),
            Some("preparing" | "starting" | "running" | "waiting")
        )
    });
    let queued = runs
        .iter()
        .any(|run| run["status"] == "queued" && !automatic(&run["userMessageId"]));
    let blocking = projection["runtimeRequests"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|request| request["status"] == "pending")
        .any(|request| {
            request["kind"] != "user_input" || request["responseCapability"]["type"] != "message"
        });
    let blocker = if blocking {
        "is waiting on an approval or question. Answer it before settling."
    } else if running {
        "is still running. Stop it before settling."
    } else if queued {
        "has a queued message. Send it or remove it from the queue before settling."
    } else {
        return None;
    };
    Some(format!("Thread {id} {blocker}"))
}

async fn dispatch_command<H: CommandHost>(
    state: Arc<H>,
    command: Value,
    continuation_of: Option<Uuid>,
) -> Result<u64, Value> {
    let kind = command["type"].as_str().unwrap_or_default();
    let starts_work = kind == "message.dispatch"
        || (kind == "queued-message.promote-to-steer" && command["unattended"] == true);
    let command_id = command["commandId"].as_str().unwrap_or_default();
    let id = command["threadId"]
        .as_str()
        .or_else(|| {
            matches!(kind, "thread.fork" | "thread.merge_back")
                .then(|| command["targetThreadId"].as_str())
                .flatten()
        })
        .or_else(|| command["parentThreadId"].as_str())
        .unwrap_or_default();
    // Scheduled fresh-session deliveries detach an idle provider session
    // before their new run is accepted. A live run remains queued and keeps
    // its session until it ends.
    if kind == "message.dispatch"
        && command["freshContext"] == true
        && !thread_has_active_run(&state, id).await
    {
        detach_session(&state, id, FRESH_CONTEXT_DETACH_REASON, true)
            .await
            .map_err(|error| {
                json!({"_tag":"OrchestrationV2DispatchCommandError","commandId":command_id,"commandType":kind,"message":error.to_string()})
            })?;
    }
    let error = |detail: String, cause: Value| json!({"_tag":"OrchestrationV2DispatchCommandError","commandId":command_id,"commandType":kind,"message":detail,"detail":detail,"cause":cause});
    let dispatch_error = |detail: String| {
        error(
            detail.clone(),
            json!({"name":"OrchestratorDispatchError","message":format!("Failed to dispatch orchestration command {kind} ({command_id})."),"cause":detail}),
        )
    };
    let guard = state.mutation_lock().lock().await;
    #[cfg(feature = "native")]
    let stale_compaction = kind == "message.dispatch"
        && command["idleCompaction"] == "beforeCacheExpires"
        && command_id.starts_with("server:idle-compact:")
        && !crate::idle_compaction::still_due(&*state, id, command_id).await;
    let store = state.store.read().await;
    if let Some((prior_id, seq)) = store.command_receipts.get(command_id) {
        if id == prior_id {
            return Ok(*seq);
        }
        let msg = format!("Command {command_id} was already handled for thread {prior_id} and cannot be replayed for {id}.");
        return Err(error(
            msg.clone(),
            json!({"name":"OrchestratorCommandIdConflictError","message":msg}),
        ));
    }
    #[cfg(feature = "native")]
    if stale_compaction {
        return Err(dispatch_error(format!(
            "Thread {id} is no longer eligible for automatic compaction."
        )));
    }
    if matches!(kind, "thread.fork" | "delegated_task.request") {
        let target = command["targetThreadId"]
            .as_str()
            .or_else(|| command["childThreadId"].as_str())
            .unwrap_or_default();
        if !target.is_empty()
            && (store.threads.contains_key(target) || store.deleted_thread_ids.contains(target))
        {
            let msg = format!("Thread {target} already exists. Use a new thread id.");
            return Err(error(
                msg.clone(),
                json!({"name":"OrchestratorThreadAlreadyExistsError","message":msg}),
            ));
        }
    }
    if kind == "thread.create"
        && (store.threads.contains_key(id) || store.deleted_thread_ids.contains(id))
    {
        let msg = format!("Thread {id} already exists. Use a new thread id.");
        return Err(error(
            msg.clone(),
            json!({"name":"OrchestratorThreadAlreadyExistsError","message":msg}),
        ));
    }
    if let Some(id) = command["threadId"].as_str().filter(|_| {
        !matches!(
            kind,
            "thread.create" | "thread.import" | "thread.fork" | "delegated_task.request"
        )
    }) {
        if kind == "checkpoint.rollback"
            && !store.threads.contains_key(id)
            && store.deleted_thread_ids.contains(id)
        {
            return Err(dispatch_error(format!("Thread {id} is deleted.")));
        }
        let Some(thread) = store.threads.get(id) else {
            let msg = format!("No orchestration projection exists for thread {id}.");
            return Err(error(
                msg.clone(),
                json!({"name":"OrchestratorProjectionError","message":format!("Failed to load orchestration projection for thread {id}."),"cause":{"name":"ProjectionStoreThreadNotFoundError","message":msg}}),
            ));
        };
        if kind == "thread.archive" && thread.archived {
            return Err(dispatch_error(format!("Thread {id} is already archived.")));
        }
        if kind == "thread.unarchive" && !thread.archived {
            return Err(dispatch_error(format!("Thread {id} is not archived.")));
        }
        if kind == "thread.mark-unread" && !thread.runs.iter().any(|r| r.finished_at.is_some()) {
            return Err(dispatch_error(format!(
                "Thread {id} has no completed run to mark unread."
            )));
        }
        if thread.archived
            && matches!(
                kind,
                "thread.settle"
                    | "thread.auto-settle"
                    | "thread.unsettle"
                    | "thread.snooze"
                    | "thread.unsnooze"
                    | "thread.auto-settle.set"
                    | "thread.pin"
                    | "thread.unpin"
                    | "thread.pin.reorder"
                    | "thread.active.reorder"
                    | "queue.resume"
                    | "queued-message.promote-to-steer"
                    | "thread.pull-request-watch.sync"
                    | "thread.pull-request.sync"
            )
        {
            return Err(dispatch_error(format!("Thread {id} is archived.")));
        }
        if kind == "thread.auto-settle" {
            let row = thread.stored_row();
            let snapshot = crate::projection_shell::millis(&command["snapshotAt"]);
            let updated = crate::projection_shell::millis(&row["updatedAt"]);
            if !matches!((snapshot, updated), (Some(at), Some(changed)) if changed <= at)
                || !row["settledOverride"].is_null()
                || !row["autoSettleDisabledAt"].is_null()
                || thread.pinned
                || thread.settled
            {
                return Err(dispatch_error(format!(
                    "Thread {id} changed before automatic settlement."
                )));
            }
        }
        if matches!(kind, "thread.settle" | "thread.auto-settle") {
            if let Some(refusal) = settle_blocker(thread, &command) {
                return Err(dispatch_error(refusal));
            }
        }
        if starts_work && !store.projects.contains_key(&thread.project_id) {
            let runtime = json!({
                "name":"RuntimePolicyResolveError",
                "message":format!("Failed to resolve runtime policy for provider instance {} in project {}.", thread.row["providerInstanceId"].as_str().unwrap_or("codex"), thread.project_id),
                "cause":"Project not found."
            });
            let nested = json!({
                "name":"OrchestratorDispatchError",
                "message":format!("Failed to dispatch orchestration command {kind} ({command_id})."),
                "cause":runtime
            });
            return Err(error(
                "Project not found.".into(),
                json!({"name":"OrchestratorDispatchError","message":format!("Failed to dispatch orchestration command {kind} ({command_id})."),"cause":nested}),
            ));
        }
    }
    if let Some(summary) = state.policy_summary() {
        let row = store
            .threads
            .get(id)
            .map(Thread::stored_row)
            .unwrap_or(Value::Null);
        let sets_mode = matches!(
            kind,
            "thread.create" | "thread.import" | "thread.runtime-mode.set"
        );
        if sets_mode || starts_work {
            let mode = if sets_mode {
                &command["runtimeMode"]
            } else {
                &row["runtimeMode"]
            };
            if let Some(mut message) = mode.as_str().and_then(|mode| state.runtime_denial(mode)) {
                if starts_work {
                    message.push_str(" Switch this thread's mode to continue.");
                }
                return Err(error(
                    message.clone(),
                    json!({"name":"OrchestratorRuntimeModeAboveCeilingError","message":message}),
                ));
            }
        }
        if starts_work && summary["limits"]["providers"]["allowedDrivers"].is_array() {
            let id = command["modelSelection"]["instanceId"]
                .as_str()
                .or(row["providerInstanceId"].as_str())
                .unwrap_or("codex");
            let settings = state
                .effective_settings()
                .map_err(|e| dispatch_error(e.to_string()))?;
            let driver = settings["providerInstances"][id]["driver"]
                .as_str()
                .unwrap_or(id);
            if let Some(reason) = state.provider_denial(driver) {
                return Err(dispatch_error(reason));
            }
        }
    }
    // A message, or a metadata update that continues the thread, starts
    // work on a provider instance; the reference refuses a disabled one.
    let continues = kind == "thread.metadata.update" && !command["continuation"].is_null();
    if starts_work || continues {
        if let Some(thread) = store.threads.get(id) {
            let row = thread.stored_row();
            let instance = (!continues)
                .then(|| command["modelSelection"]["instanceId"].as_str())
                .flatten()
                .or(row["modelSelection"]["instanceId"].as_str())
                .or(row["providerInstanceId"].as_str())
                .unwrap_or("codex");
            let settings = state
                .effective_settings()
                .map_err(|e| dispatch_error(e.to_string()))?;
            let driver = settings["providerInstances"][instance]["driver"]
                .as_str()
                .unwrap_or(instance);
            if instance == "grok" || driver == "grok" {
                return Err(dispatch_error(
                    "The legacy Grok Build ACP integration was retired. Choose another provider to continue.".to_owned(),
                ));
            }
            if !provider_instance_enabled(&settings, &thread.project_id, instance) {
                return Err(dispatch_error(format!(
                    "Provider instance \"{instance}\" is disabled for project {}.",
                    thread.project_id
                )));
            }
        }
    }
    drop(store);
    let receipt = CommandReceipt {
        command_id: command_id.to_string(),
        thread_id: id.to_string(),
        command_type: kind.to_string(),
    };
    // Boxed: the command's future is large (hundreds of KB in a debug
    // build), and a caller that awaits it inline, such as an RPC on its
    // WebSocket task, would otherwise hold it on a worker's stack.
    let mut seq = Box::pin(apply_command(
        state.clone(),
        &command,
        &receipt,
        continuation_of,
    ))
    .await
    .map_err(|e| {
        if let Some(moved) = e.downcast_ref::<handoff::ThreadMovedError>() {
            let detail = moved.to_string();
            return error(
                detail.clone(),
                json!({
                    "name":"OrchestratorThreadMovedError", "state":moved.state, "label":moved.label,
                    "threadId":id, "commandId":command_id, "message":detail, "cause":detail
                }),
            );
        }
        dispatch_error(e.to_string())
    })?;
    if kind == "thread.pull-request.link" {
        state
            .clone()
            .sync_pull_request_link(id.to_owned(), command.clone());
    }
    // Stopping, settling or archiving a thread means the user is done with
    // its link cards; nobody is woken (`closePendingLinkRequests`).
    if matches!(
        kind,
        "thread.archive" | "thread.settle" | "thread.stop" | "run.interrupt"
    ) {
        if let Some(last) = close_pending_link_requests(&state, id).await {
            seq = last;
        }
    }
    drop(guard);
    // A thread's stop then stops its delegated tasks, as the reference's
    // effect after the interrupt does (`delegatedTasksStopEffect`).
    if kind == "thread.stop"
        && command["stopDelegatedTasks"] != false
        && !delegation::child_stop_deferred(id, command_id)
    {
        let _ = delegation::stop_delegated_tasks(
            state.clone(),
            id.to_owned(),
            command_id.to_owned(),
            command["reason"].as_str().map(str::to_owned),
        )
        .await;
    }
    Ok(seq)
}

/// Cancels `thread_id`'s link cards still waiting for the user; the sequence
/// of the last commit, if there was one.
async fn close_pending_link_requests<H: CommandHost>(
    state: &Arc<H>,
    thread_id: &str,
) -> Option<u64> {
    let waiting: Vec<Value> = state
        .store
        .read()
        .await
        .threads
        .get(thread_id)?
        .link_requests
        .iter()
        .filter(|card| card["linkStatus"] == "pending")
        .cloned()
        .collect();
    let at = crate::thread_projection::iso(now());
    let mut last = None;
    for mut card in waiting {
        card["status"] = json!("cancelled");
        card["linkStatus"] = json!("cancelled");
        card["completedAt"] = json!(at);
        card["updatedAt"] = json!(at);
        if let Ok(record) = state
            .commit(Event::LinkRequestRecorded {
                thread_id: thread_id.to_owned(),
                card,
            })
            .await
        {
            last = Some(record.id);
        }
    }
    last
}

/// Why the reference detaches the provider session for a thread change
/// (`provider-session.detached`), or `None` when the change keeps it.
const PROVIDER_CHANGED: &str = "Provider or model selection changed.";
const TOOLS_CHANGED: &str = "Tools changed.";

fn detach_reason(command_type: &str, command: &Value, row: &Value) -> Option<&'static str> {
    match command_type {
        "thread.archive" => Some("Thread archived."),
        "thread.settle" => Some("Thread settled."),
        "thread.metadata.update"
            if command.get("worktreePath").is_some()
                && command["worktreePath"] != row["worktreePath"] =>
        {
            Some("Workspace changed.")
        }
        // Only a driver that cannot switch runtime mode in its session
        // (`supportsRuntimeModeSwitchInSession`).
        "thread.runtime-mode.set" => {
            let instance = row["modelSelection"]["instanceId"]
                .as_str()
                .or(row["providerInstanceId"].as_str())
                .unwrap_or_default();
            let capabilities: Value =
                serde_json::from_str(include_str!("provider_capabilities.json"))
                    .unwrap_or_default();
            (capabilities[instance]["sessions"]["supportsRuntimeModeSwitchInSession"] == false)
                .then_some("Runtime mode changed.")
        }
        // A new provider instance releases the session (ProviderSwitchService).
        "thread.model-selection.set" | "provider.switch" => {
            let current = row["modelSelection"]["instanceId"]
                .as_str()
                .or(row["providerInstanceId"].as_str());
            let next = command["modelSelection"]["instanceId"].as_str();
            (next.is_some() && next != current).then_some(PROVIDER_CHANGED)
        }
        "thread.tool-overrides.set" => {
            let normalized = command
                .get("toolOverrides")
                .and_then(|v| crate::mcp_gateway::validate_tool_overrides(v).ok());
            (!crate::mcp_gateway::thread_tool_overrides_equal(
                row.get("toolOverrides"),
                normalized.as_ref().or_else(|| command.get("toolOverrides")),
            ))
            .then_some(TOOLS_CHANGED)
        }
        _ => None,
    }
}

/// Whether a run of the thread is preparing, starting, running or waiting.
async fn thread_has_active_run<H: CommandHost>(state: &Arc<H>, thread_id: &str) -> bool {
    state
        .store
        .read()
        .await
        .threads
        .get(thread_id)
        .is_some_and(|thread| {
            thread.runs.iter().any(|run| {
                matches!(
                    run.status.as_str(),
                    "preparing" | "starting" | "running" | "waiting"
                )
            })
        })
}

/// Matches `Orchestrator.ts::threadHasUnfinishedWork`: any non-terminal run
/// (including `"queued"`) or any pending runtime request blocks changing tools.
async fn thread_has_unfinished_work<H: CommandHost>(state: &Arc<H>, thread_id: &str) -> bool {
    state
        .store
        .read()
        .await
        .threads
        .get(thread_id)
        .is_some_and(|thread| {
            let projection = thread.projection();
            let unfinished_run = projection["runs"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|run| {
                    !matches!(
                        run["status"].as_str(),
                        Some("completed" | "failed" | "cancelled" | "interrupted" | "rolled_back")
                    )
                });
            let pending_request = projection["runtimeRequests"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|request| request["status"] == "pending");
            unfinished_run || pending_request
        })
}

pub(crate) const FORCE_STOP_REASON: &str = "Force-stopped by the user.";

#[derive(Debug)]
pub enum ForceStopError {
    NotFound,
    Superseded,
    Failed(String),
}

fn is_terminal_run_status(status: &str) -> bool {
    matches!(
        status,
        "completed" | "failed" | "cancelled" | "interrupted" | "rolled_back"
    )
}

fn is_active_run_status(status: &str) -> bool {
    !is_terminal_run_status(status) && status != "queued"
}

fn select_force_stop_target(runs: &[Value]) -> Option<Value> {
    let active = runs
        .iter()
        .filter(|run| run["status"].as_str().is_some_and(is_active_run_status))
        .max_by_key(|run| run["ordinal"].as_u64().unwrap_or(0))
        .cloned();
    if active.is_some() {
        return active;
    }
    runs.iter()
        .filter(|run| run["status"].as_str() != Some("queued"))
        .max_by_key(|run| run["ordinal"].as_u64().unwrap_or(0))
        .cloned()
}

fn collect_shared_live_threads(
    store: &crate::Store,
    thread_id: &str,
    own_sessions: &std::collections::HashSet<String>,
) -> Vec<String> {
    let mut shared_with = Vec::new();
    if own_sessions.is_empty() {
        return shared_with;
    }
    for (other_id, other) in &store.threads {
        if other_id == thread_id || !other.stored_row()["deletedAt"].is_null() {
            continue;
        }
        // Check slim in-memory runs and live session flag first so idle/lazy
        // threads are never hydrated during force-stop.
        let has_active_slim_run = other
            .runs
            .iter()
            .any(|run| is_active_run_status(&run.status));
        if !has_active_slim_run || !other.provider.session_live() {
            continue;
        }
        let other_proj = other.projection();
        let other_active = other_proj["runs"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|r| r["status"].as_str().is_some_and(is_active_run_status));
        if !other_active {
            continue;
        }
        let shares = other_proj["providerThreads"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|pt| pt["providerSessionId"].as_str())
            .any(|sid| own_sessions.contains(sid));
        if shares {
            shared_with.push(other_id.clone());
        }
    }
    shared_with
}

/// Shared, run-scoped `forceStopThread` implementation used by both RPC
/// (`orchestration.forceStopThread`) and MCP (`t3_thread_force_stop`), matching
/// `ThreadManagementService.forceStopThread`.
pub(crate) async fn force_stop_thread<H: CommandHost>(
    state: &Arc<H>,
    thread_id: &str,
    expected_run_id: Option<&str>,
) -> Result<Value, ForceStopError> {
    let (
        target,
        target_ordinal,
        running_provider_turn,
        mut through_run_ids,
        has_background_tasks,
        own_sessions,
    ) = {
        let _guard = state.mutation_lock().lock().await;
        let store = state.store.read().await;
        let Some(thread) = store
            .threads
            .get(thread_id)
            .filter(|t| t.stored_row()["deletedAt"].is_null())
        else {
            return Err(ForceStopError::NotFound);
        };
        let proj = thread.projection();
        let all_runs = proj["runs"].as_array().cloned().unwrap_or_default();
        let target = select_force_stop_target(&all_runs);
        if let Some(expected) = expected_run_id {
            if target.as_ref().and_then(|r| r["id"].as_str()) != Some(expected) {
                return Err(ForceStopError::Superseded);
            }
        }
        let target_ordinal = target
            .as_ref()
            .and_then(|r| r["ordinal"].as_u64())
            .unwrap_or(0);
        // Only non-queued runs with `ordinal <= target_ordinal` are in scope:
        // a queued run sitting earlier in `thread.runs` may later be promoted
        // with a higher ordinal and must never be cancelled by an older force-stop.
        let mut through_run_ids = std::collections::HashSet::new();
        if target_ordinal > 0 {
            let wire_in_scope: std::collections::HashSet<&str> = all_runs
                .iter()
                .filter(|r| {
                    r["status"].as_str() != Some("queued")
                        && r["ordinal"].as_u64().unwrap_or(u64::MAX) <= target_ordinal
                })
                .filter_map(|r| r["id"].as_str())
                .collect();
            for run in &thread.runs {
                if wire_in_scope.contains(run.wire_id().as_str()) {
                    through_run_ids.insert(run.id);
                }
            }
            for wire_id in wire_in_scope {
                through_run_ids.insert(Run::uuid_for(wire_id));
            }
        }
        let running_provider_turn = target.as_ref().and_then(|run| {
            let attempt_id = run["activeAttemptId"].as_str()?;
            let active = run["status"].as_str().is_some_and(is_active_run_status);
            proj["providerTurns"]
                .as_array()?
                .iter()
                .rfind(|turn| {
                    turn["runAttemptId"].as_str() == Some(attempt_id)
                        && (!active || turn["status"].as_str() == Some("running"))
                })
                .cloned()
        });
        let has_background_tasks = thread
            .provider
            .thread
            .as_ref()
            .is_some_and(|t| !t.background_tasks.is_empty());
        let own_sessions: std::collections::HashSet<String> = proj["providerThreads"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|pt| pt["appThreadId"].as_str() == Some(thread_id))
            .filter_map(|pt| pt["providerSessionId"].as_str().map(str::to_owned))
            .collect();
        (
            target,
            target_ordinal,
            running_provider_turn,
            through_run_ids,
            has_background_tasks,
            own_sessions,
        )
    };

    if let Some(run) = target.as_ref() {
        let run_id = run["id"].as_str().unwrap_or_default();
        let active = run["status"].as_str().is_some_and(is_active_run_status);
        let command_id = format!("server:force-stop:{run_id}:{}", crate::platform::now_ms());
        if active {
            dispatch_command(
                state.clone(),
                json!({
                    "type": "run.interrupt",
                    "commandId": command_id,
                    "threadId": thread_id,
                    "runId": run_id,
                    "reason": FORCE_STOP_REASON,
                    "allowAlreadySettled": true,
                }),
                None,
            )
            .await
            .map_err(|e| ForceStopError::Failed(e.to_string()))?;
        }
        if running_provider_turn.is_some() || has_background_tasks {
            let through_ids: Vec<String> = through_run_ids.iter().map(Uuid::to_string).collect();
            let mut settle_cmd = json!({
                "type": "thread.background-work.settle",
                "commandId": format!("{command_id}:bg"),
                "threadId": thread_id,
                "reason": FORCE_STOP_REASON,
            });
            if !through_ids.is_empty() {
                settle_cmd["throughRunIds"] = json!(through_ids);
            }
            if let Some(turn) = running_provider_turn.as_ref() {
                settle_cmd["providerThreadId"] = turn["providerThreadId"].clone();
                settle_cmd["providerTurnId"] = turn["id"].clone();
            }
            dispatch_command(state.clone(), settle_cmd, None)
                .await
                .map_err(|e| ForceStopError::Failed(e.to_string()))?;
        }
    }

    // Hold `mutation_lock()` across both the later-run/shared-session check and
    // scoped session teardown so ordinary dispatch cannot admit or promote a newer
    // run in between and have its turn cancelled by force stop.
    let shared_with = {
        let _guard = state.mutation_lock().lock().await;
        let (shared_with, later_run_active) = {
            let store = state.store.read().await;
            let shared = collect_shared_live_threads(&store, thread_id, &own_sessions);
            let later = store.threads.get(thread_id).is_some_and(|thread| {
                let current_runs = thread.projection()["runs"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                let mut promoted_wire_ids = std::collections::HashSet::new();
                let mut has_later = false;
                for run in &current_runs {
                    if run["ordinal"].as_u64().unwrap_or(0) > target_ordinal {
                        if let Some(wid) = run["id"].as_str() {
                            promoted_wire_ids.insert(wid.to_owned());
                        }
                        if run["status"].as_str().is_some_and(is_active_run_status) {
                            has_later = true;
                        }
                    }
                }
                if !promoted_wire_ids.is_empty() {
                    for run in &thread.runs {
                        if promoted_wire_ids.contains(&run.wire_id()) {
                            through_run_ids.remove(&run.id);
                        }
                    }
                }
                has_later
                    || thread.runs.iter().any(|run| {
                        !through_run_ids.contains(&run.id) && is_active_run_status(&run.status)
                    })
            });
            (shared, later)
        };
        if shared_with.is_empty() && !later_run_active {
            detach_session_scoped(
                state,
                thread_id,
                FORCE_STOP_REASON,
                false,
                Some(&through_run_ids),
            )
            .await
            .map_err(|e| ForceStopError::Failed(e.to_string()))?;
        }
        shared_with
    };

    let outcome = if !shared_with.is_empty() {
        "shared"
    } else {
        "released"
    };
    Ok(json!({
        "outcome": outcome,
        "sharedWithThreadIds": shared_with,
    }))
}

/// Detach the thread's live provider session, as the reference does for a
/// thread change: record it, then stop the turns it was running.
pub(crate) async fn detach_session<H: CommandHost>(
    state: &Arc<H>,
    thread_id: &str,
    reason: &str,
    fresh: bool,
) -> anyhow::Result<()> {
    detach_session_scoped(state, thread_id, reason, fresh, None).await
}

async fn detach_session_scoped<H: CommandHost>(
    state: &Arc<H>,
    thread_id: &str,
    reason: &str,
    fresh: bool,
    allowed_runs: Option<&std::collections::HashSet<Uuid>>,
) -> anyhow::Result<()> {
    let (live, run_ids, codex_thread) = {
        let store = state.store.read().await;
        let Some(thread) = store.threads.get(thread_id) else {
            return Ok(());
        };
        let mut run_ids = thread.runs_a_detach_stops();
        if let Some(allowed) = allowed_runs {
            run_ids.retain(|id| allowed.contains(id));
        }
        let row = thread.stored_row();
        let instance = row["modelSelection"]["instanceId"]
            .as_str()
            .or(row["providerInstanceId"].as_str())
            .unwrap_or(crate::workspace::provider::CODEX)
            .to_owned();
        // The native Codex thread or Claude session the thread's provider
        // process holds, which the detach unloads (Codex) or closes (Claude).
        let codex_thread = thread
            .provider
            .resume_for(crate::workspace::provider::CODEX)
            .or_else(|| {
                thread
                    .provider
                    .resume_for(crate::workspace::provider::CLAUDE_AGENT)
            })
            .or_else(|| thread.provider.resume_for(crate::workspace::provider::GROK))
            .or_else(|| {
                thread
                    .provider
                    .resume_for(crate::workspace::provider::ACP_REGISTRY)
            })
            .map(|native| (instance, native));
        (thread.provider.session_live(), run_ids, codex_thread)
    };
    // A fresh context leaves the thread's session behind even when no CLI
    // holds it open (after a restart, say): the next turn must not resume it.
    if !live && run_ids.is_empty() && !(fresh && codex_thread.is_some()) {
        return Ok(());
    }
    state
        .commit(Event::ProviderSessionDetached {
            thread_id: thread_id.to_owned(),
            run_ids: run_ids.clone(),
            reason: reason.to_owned(),
            fresh,
        })
        .await?;
    let mut cancellations = state.cancellations().lock().await;
    for run_id in run_ids {
        state.detach_turn(run_id);
        if let Some(cancel) = cancellations.remove(&run_id) {
            let _ = cancel.send(());
        }
    }
    drop(cancellations);
    if let Some((instance, native)) = codex_thread {
        state.unload_provider_thread(&instance, &native);
    }
    Ok(())
}

/// Drivers whose instances are off unless enabled, as the reference decodes
/// them.
const DEFAULT_DISABLED_DRIVERS: &[&str] = &[
    "cursor",
    "grok",
    "fx",
    "githubCopilot",
    "kiro",
    "muse",
    "pi",
    "opencode",
    "antigravity",
];

/// Whether `instance` may run in `project`: the project's override, else the
/// instance's own setting, else its driver's default. An instance that is
/// not configured is enabled only if it is a built-in default (`codex`,
/// `claudeAgent`). The reference's `resolveProjectProviderInstanceEnabled`.
pub(crate) fn provider_instance_enabled(settings: &Value, project: &str, instance: &str) -> bool {
    let overridden =
        &settings["projectSettingsOverrides"][project]["providerInstances"][instance]["enabled"];
    if let Some(enabled) = overridden.as_bool() {
        return enabled;
    }
    let Some(config) = settings["providerInstances"]
        .as_object()
        .and_then(|instances| instances.get(instance))
    else {
        return matches!(instance, "codex" | "claudeAgent");
    };
    let own = config["enabled"].as_bool();
    let nested = config["config"]["enabled"].as_bool();
    if own == Some(false) || nested == Some(false) {
        return false;
    }
    own.or(nested).unwrap_or_else(|| {
        let driver = config["driver"].as_str().unwrap_or(instance);
        !DEFAULT_DISABLED_DRIVERS.contains(&driver)
    })
}

pub(crate) mod delegation;
pub(crate) use delegation::{
    after_remote_complete, after_run, cancel_task, delegated_task_awaits_work,
    delegated_task_result_run, delegated_task_runs, follow_up_owner_run,
    recover as recover_delegated_tasks, subagent_result, task_node_id, task_thread_id,
    watch_run_end, RunEnd,
};

/// The CLI driver a thread's provider instance runs (`codex` or
/// `claudeAgent`), when it runs one this server drives.
fn cli_driver<H: CommandHost>(state: &H, row: &Value) -> Option<String> {
    let instance = row["modelSelection"]["instanceId"]
        .as_str()
        .or(row["providerInstanceId"].as_str())?;
    let settings = state.effective_settings().ok()?;
    let driver = settings["providerInstances"][instance]["driver"]
        .as_str()
        .unwrap_or(instance);
    crate::workspace::provider::runs_turns(driver).then(|| driver.to_owned())
}

/// A provider's continuation run (`isClaudeProviderContinuationTurn`): an
/// agent's message from the provider, which shows what the provider's CLI
/// did on its own rather than sending it a prompt.
pub(crate) fn is_provider_continuation(command: &Value) -> bool {
    // A continuation whose text is its message (`message_text`, a Codex subagent's result)
    // is the server's, with the notification naming what woke it.
    // (A restart's continuation is the server's too, with its own handling.)
    let server_wake = command["creationSource"] == "server"
        && command["notification"].is_object()
        && command["restartContinuationOfRunId"].is_null();
    command["createdBy"] == "agent"
        && (command["creationSource"] == "provider" || server_wake)
        && command["delegatedCompletion"].is_null()
}

/// Whether a message's run follows the thread's model pick when it starts
/// rather than a copy from now: a scheduled delivery or (#40373) a queued
/// message that names no model, unless it is a delegated completion, a
/// monitor notification or a provider's buffered notification.
fn follows_thread_selection(command: &Value, queued: bool, wire: Option<&Value>) -> bool {
    if !command["modelSelection"].is_null() {
        return false;
    }
    let delegated = wire.is_some_and(|w| w["delegatedCompletion"].is_object());
    let notification = command.get("notification").filter(|n| n.is_object());
    let buffered = command["createdBy"] == "agent"
        && command["creationSource"] == "provider"
        && notification.is_some()
        && !delegated;
    let monitor = notification.is_some_and(|n| n["source"]["kind"] == "monitor");
    command["scheduledTaskId"].is_string() || (queued && !delegated && !monitor && !buffered)
}

#[allow(clippy::too_many_arguments)]
async fn start_run<H: CommandHost>(
    state: Arc<H>,
    receipt: &CommandReceipt,
    thread_id: &str,
    text: String,
    message_id: &Value,
    queued: bool,
    continues: Option<Uuid>,
    creation_source: Option<String>,
    scheduled_task_id: Option<String>,
    follows_thread_selection: bool,
    notification: Option<Value>,
    wire: Option<Value>,
    deferred: bool,
    output_schema: Option<Value>,
    fresh: bool,
) -> anyhow::Result<u64> {
    let (cwd, baseline_ordinal, wire_id, row) = state
        .store
        .read()
        .await
        .threads
        .get(thread_id)
        .map(|t| {
            // The reference's id (`run:thread:<thread>:ordinal:<n>`), so a
            // run reads the same on both servers and sorts by ordinal there.
            let next_ordinal = t.next_run_ordinal();
            let wire_id = Some(Run::reference_id(thread_id, next_ordinal));
            let baseline_ordinal = t.checkpoints.is_empty().then_some(0u64);
            (t.cwd.clone(), baseline_ordinal, wire_id, t.stored_row())
        })
        .ok_or_else(|| anyhow::anyhow!("thread not found"))?;
    let driver = cli_driver(&*state, &row);
    let baseline = baseline_ordinal.map(|ordinal| (cwd.clone(), ordinal));
    // A run that continues one cut short still owes that run's result.
    let output_schema = match (output_schema, continues) {
        (Some(schema), _) => Some(schema),
        (None, Some(continued)) => state
            .store
            .read()
            .await
            .threads
            .get(thread_id)
            .and_then(|t| {
                t.runs
                    .iter()
                    .find(|run| run.id == continued)
                    .and_then(|run| run.output_schema.as_deref().cloned())
            }),
        (None, None) => None,
    };
    // A queued run starts when the run before it ends, unless the thread's
    // queue is held (a stop or a restart held it): then it waits with the
    // rest, as the reference queues (`queueHeld` when `queueIsHeld`). A
    // delegated wake or a provider continuation never waits on a hold.
    let wake = wire.as_ref().is_some_and(|wire| {
        wire["delegatedCompletion"].is_object() || is_provider_continuation(wire)
    });
    let queue_is_held = queued
        && !wake
        && state
            .store
            .read()
            .await
            .threads
            .get(thread_id)
            .is_some_and(|thread| {
                thread
                    .runs
                    .iter()
                    .any(|run| run.status == "queued" && run.queue_held)
            });
    let run = Run {
        id: wire_id
            .as_deref()
            .map_or_else(crate::platform::uuid_v4, Run::uuid_for),
        thread_id: thread_id.to_owned(),
        provider: "default".into(),
        status: if queued {
            "queued"
        } else if deferred {
            "preparing"
        } else {
            "running"
        }
        .into(),
        started_at: now(),
        finished_at: None,
        error: None,
        user_message_id: Some(message_id.as_str().unwrap_or_default().to_owned()),
        queue_held: queue_is_held,
        restart_cut: None,
        restart_continuation_of: continues,
        requeued_at: None,
        background_work: vec![],
        continuation: None,
        resend_owed: false,
        resends: 0,
        wire_id,
        driver,
        model_selection: row["modelSelection"]
            .is_object()
            .then(|| Box::new(row["modelSelection"].clone())),
        output_schema: output_schema.map(Box::new),
        fresh_context: fresh,
        ordinal: None,
        cancelled_in_queue: false,
        steering_restarts: 0,
    };
    let message = ConversationMessage {
        id: message_id.as_str().unwrap_or_default().to_owned(),
        // The prompt that continues a run shows as a notification.
        role: if continues.is_some() || notification.is_some() {
            crate::thread_projection::NOTIFICATION_ROLE
        } else {
            "user"
        }
        .into(),
        content: text.clone(),
        created_at: now(),
        creation_source: creation_source.filter(|_| continues.is_none()),
        scheduled_task_id: scheduled_task_id.filter(|_| continues.is_none()),
        follows_thread_selection,
        notification,
        steer: None,
        wire: wire.map(Box::new),
    };
    let seq = state
        .commit_receipted(
            Event::RunQueued {
                message,
                run: run.clone(),
            },
            Some(receipt.clone()),
        )
        .await?
        .id;
    if !deferred {
        if let Some((baseline_cwd, baseline_ordinal)) = baseline {
            // Without the repositories the thread checkpoints in their own scopes.
            let nested: Vec<String> =
                crate::turn::checkpoint_repositories(&state, state.workspace(), thread_id)
                    .await
                    .into_iter()
                    .map(|repository| repository.cwd)
                    .collect();
            if let Some(tree) = state
                .workspace()
                .capture_git_tree_excluding(&baseline_cwd, &nested)
                .await
            {
                let _ = state
                    .commit(Event::CheckpointCaptured {
                        thread_id: thread_id.to_owned(),
                        checkpoint: crate::CheckpointRecord {
                            turn_count: baseline_ordinal,
                            tree,
                            cwd: baseline_cwd,
                            captured_at: now(),
                            ready: true,
                            stale: false,
                            baseline: true,
                        },
                    })
                    .await;
            }
        }
    }
    if deferred {
        return Ok(seq);
    }
    if queued {
        // The run it queued behind may have ended after the queue was chosen
        // and before the run was recorded queued, when that run's end found
        // nothing queued to start: start it now, as the reference's run end
        // would have (`startNextQueuedRun`). A run still live keeps it queued.
        let after_end = CommandReceipt {
            command_id: format!("{}:after-run-end", receipt.command_id),
            thread_id: receipt.thread_id.clone(),
            command_type: receipt.command_type.clone(),
        };
        if let Err(error) = start_next_queued(&state, &after_end, thread_id).await {
            tracing::debug!(%error, thread_id, "a queued run's start went to its run end");
        }
        return Ok(seq);
    }
    let (tx, rx) = oneshot::channel();
    state.cancellations().lock().await.insert(run.id, tx);
    state.launch_run(run, cwd, text, rx);
    Ok(seq)
}

/// The reason a fresh context detaches the thread's provider session with.
const FRESH_CONTEXT_DETACH_REASON: &str = "Started a fresh session.";

/// The reason a restart stops the running turn with.
const RESTART_STOP_REASON: &str = "Stopped to send a new message";

/// Puts a restart's queued run (`message_id`'s) first in the queue and
/// stops the run it restarts; that run's end starts it.
async fn restart_run<H: CommandHost>(
    state: &Arc<H>,
    receipt: &CommandReceipt,
    thread_id: &str,
    message_id: &Value,
    target: &str,
) -> anyhow::Result<()> {
    let reorder = state
        .store
        .read()
        .await
        .threads
        .get(thread_id)
        .and_then(|thread| {
            let queued: Vec<&Run> = thread
                .runs
                .iter()
                .filter(|run| run.status == "queued")
                .collect();
            let own = queued
                .iter()
                .position(|run| run.user_message_id.as_deref() == message_id.as_str())?;
            (own > 0).then(|| (queued[own].id, queued[0].id))
        });
    if let Some((run_id, before)) = reorder {
        state
            .commit(Event::RunReordered {
                thread_id: thread_id.to_owned(),
                run_id,
                before_run_id: Some(before),
            })
            .await?;
    }
    let stop = json!({
        "type": "run.interrupt",
        "commandId": format!("{}:restart-stop", receipt.command_id),
        "threadId": thread_id,
        "runId": target,
        "reason": RESTART_STOP_REASON,
    });
    let stop_receipt = CommandReceipt {
        command_id: format!("{}:restart-stop", receipt.command_id),
        thread_id: thread_id.to_owned(),
        command_type: "run.interrupt".into(),
    };
    Box::pin(apply_command(state.clone(), &stop, &stop_receipt, None)).await?;
    Ok(())
}

/// A run that holds the thread: those after it queue (`isActiveRun`).
pub(crate) fn is_live(status: &str) -> bool {
    matches!(status, "preparing" | "starting" | "running" | "waiting")
}

/// The run that starts next on a thread with no live run: its first queued
/// run, in delivery order, that no hold keeps waiting (`nextQueuedRun`).
pub(crate) fn next_queued_run(thread: &Thread) -> Option<&Run> {
    if thread.runs.iter().any(|run| is_live(&run.status)) {
        return None;
    }
    if matches!(
        thread
            .stored_row()
            .get("handoff")
            .and_then(|h| h["state"].as_str()),
        Some("pending" | "departing" | "departed")
    ) {
        return None;
    }
    thread
        .runs
        .iter()
        .find(|run| run.status == "queued" && !run.queue_held)
}

/// Starts the thread's next queued run when nothing runs there, as the
/// reference does before a message starts or queues; its own receipt, so
/// the message keeps its own.
async fn start_next_queued<H: CommandHost>(
    state: &Arc<H>,
    receipt: &CommandReceipt,
    thread_id: &str,
) -> anyhow::Result<()> {
    let next = state
        .store
        .read()
        .await
        .threads
        .get(thread_id)
        .and_then(next_queued_run)
        .map(Run::wire_id);
    let Some(run_id) = next else {
        return Ok(());
    };
    let start = CommandReceipt {
        command_id: format!("{}:start-queued", receipt.command_id),
        thread_id: thread_id.to_owned(),
        command_type: receipt.command_type.clone(),
    };
    start_queued_run(state.clone(), &start, thread_id, &run_id).await?;
    Ok(())
}

async fn start_queued_run<H: CommandHost>(
    state: Arc<H>,
    receipt: &CommandReceipt,
    thread_id: &str,
    run_id: &str,
) -> anyhow::Result<u64> {
    start_existing_run(state, receipt, thread_id, run_id).await
}

async fn start_existing_run<H: CommandHost>(
    state: Arc<H>,
    receipt: &CommandReceipt,
    thread_id: &str,
    run_id: &str,
) -> anyhow::Result<u64> {
    let (mut run, cwd, text, renumbered) = {
        let store = state.store.read().await;
        let thread = store
            .threads
            .get(thread_id)
            .ok_or_else(|| anyhow::anyhow!("thread not found"))?;
        let run = thread
            .runs
            .iter()
            .find(|candidate| {
                candidate.wire_id() == run_id
                    && (candidate.status == "queued" || candidate.status == "preparing")
            })
            .cloned()
            .ok_or_else(|| anyhow::anyhow!(format!("Run {run_id} is not queued.")))?;
        if thread
            .runs
            .iter()
            .any(|candidate| candidate.status == "running")
        {
            return Err(anyhow::anyhow!(
                "A queued user message can only be sent now while the thread is stopped."
            ));
        }
        let message_id = run
            .user_message_id
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!(format!("Run {run_id} has no queued message.")))?;
        let text = thread
            .messages
            .iter()
            .find(|message| message.id == message_id)
            .map(|message| message.content.clone())
            .ok_or_else(|| anyhow::anyhow!(format!("Run {run_id} has no queued message.")))?;
        // A queued run that starts after a newer run started moves past it,
        // as the reference renumbers it, so the transcript keeps the order
        // the runs ran in.
        let index = thread
            .runs
            .iter()
            .position(|candidate| candidate.id == run.id);
        let own = index.map_or(0, |index| run.ordinal_at(index));
        let newer_started = thread.runs.iter().enumerate().any(|(at, other)| {
            other.id != run.id
                && other.ordinal_at(at) > own
                && other.status != "queued"
                && !thread.cancelled_before_start(other)
        });
        let renumbered = newer_started.then(|| thread.next_run_ordinal() as u32);
        (run, thread.cwd.clone(), text, renumbered)
    };
    // A fresh context queued behind a turn leaves its session once that
    // turn has ended, as the run starts (the reference's queued fresh start).
    if run.fresh_context {
        detach_session(&state, thread_id, FRESH_CONTEXT_DETACH_REASON, true).await?;
    }
    run.status = "running".into();
    run.queue_held = false;
    // It starts now, not when it was queued.
    run.started_at = now();
    if renumbered.is_some() {
        run.ordinal = renumbered;
    }
    let sequence = state
        .commit_receipted(Event::RunStarted(run.clone()), Some(receipt.clone()))
        .await?
        .id;
    let (tx, rx) = oneshot::channel();
    state.cancellations().lock().await.insert(run.id, tx);
    state.launch_run(run, cwd, text, rx);
    Ok(sequence)
}

/// Send again the prompt of `run_id`, a run whose provider never took a
/// scheduled prompt before a restart cut it off, as the reference's restart
/// resend (`provider-turn.start`) does.
pub(crate) async fn resend_run<H: CommandHost>(
    state: Arc<H>,
    thread_id: &str,
    run_id: Uuid,
) -> anyhow::Result<()> {
    let (mut run, cwd, text) = {
        let store = state.store.read().await;
        let thread = store
            .threads
            .get(thread_id)
            .ok_or_else(|| anyhow::anyhow!("thread not found"))?;
        let run = thread
            .runs
            .iter()
            .find(|candidate| candidate.id == run_id && candidate.resend_owed)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!(format!("Run {run_id} is not owed a resend.")))?;
        let text = thread
            .messages
            .iter()
            .find(|message| Some(&message.id) == run.user_message_id.as_ref())
            .map(|message| message.content.clone())
            .ok_or_else(|| anyhow::anyhow!(format!("Run {run_id} has no message.")))?;
        (run, thread.cwd.clone(), text)
    };
    run.status = "running".into();
    run.resend_owed = false;
    run.resends += 1;
    run.finished_at = None;
    state.commit(Event::RunStarted(run.clone())).await?;
    let (tx, rx) = oneshot::channel();
    state.cancellations().lock().await.insert(run.id, tx);
    state.launch_run(run, cwd, text, rx);
    Ok(())
}

async fn apply_command<H: CommandHost>(
    state: Arc<H>,
    command: &Value,
    receipt: &CommandReceipt,
    continues: Option<Uuid>,
) -> anyhow::Result<u64> {
    let command_type = command
        .get("type")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    let thread_id = command.get("threadId").and_then(serde_json::Value::as_str);
    match command_type {
        "link_request.record" => return record_link_request(state, command, receipt).await,
        "run.output.submit" => return submit_run_output(state, command, receipt).await,
        "secret_request.record" => return secret_request::record(state, command, receipt).await,
        "feedback_request.record" => {
            return feedback_request::record(state, command, receipt).await
        }
        "handoff_request.record" => {
            return handoff::record_handoff_request(state, command, receipt).await
        }
        "thread.handoff.update" => return handoff::update_handoff(state, command, receipt).await,
        "thread.link-origin.adopt" => {
            return handoff::adopt_link_origin(state, command, receipt).await
        }
        "thread.workspace.move" => return handoff::move_workspace(state, command, receipt).await,
        "thread.import" => return handoff::import_thread(state, command, receipt).await,
        "thread.create" => {
            let project_id = command
                .get("projectId")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
                .ok_or_else(|| anyhow::anyhow!("thread.create requires projectId"))?;
            let cwd = state
                .store
                .read()
                .await
                .projects
                .get(&project_id)
                .map(|project| project.path.clone())
                .unwrap_or_default();
            let id = receipt.thread_id.clone();
            let mut row = crate::thread_projection::created(
                command,
                &crate::auth_service::iso(crate::auth_service::now()),
            );
            // Clients hide groups while the setting is off. A thread one still asks to group starts ungrouped.
            if let Some(raw_group) = command.get("group").filter(|v| v.is_object()) {
                let groups_on = state
                    .effective_settings()
                    .is_ok_and(|s| s["threadGroupsEnabled"] == true);
                if groups_on {
                    if let Ok(group) = validate_thread_group(raw_group) {
                        row["group"] = group;
                    }
                }
            }
            // A first message that waits for its workspace records what it
            // waits for on its run (`workspacePreparation`), which the run's
            // preparation reads.
            let preparation = &command["initialMessage"]["workspaceStrategy"];
            if preparation.is_object() {
                row["runExtras"] = json!({
                    Run::reference_id(&id, 1): {"workspacePreparation": preparation}
                });
            }
            let thread = Thread {
                row,
                id,
                project_id,
                title: command
                    .get("title")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("New thread")
                    .to_owned(),
                cwd: command
                    .get("worktreePath")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or(&cwd)
                    .to_owned(),
                status: "idle".into(),
                messages: vec![],
                runs: vec![],
                created_at: now(),
                archived: false,
                settled: false,
                snoozed_until: None,
                pinned: false,
                unread: false,
                tags: vec![],
                checkpoints: vec![],
                repository_checkpoints: vec![],
                link_requests: Vec::new(),
                context_handoffs: Vec::new(),
                context_transfers: Vec::new(),
                handoff_items: Vec::new(),
                inherited_items: Vec::new(),
                provider: Default::default(),
                stored: None,
                revision: 0,
            };
            let sequence = state
                .commit_receipted(Event::ThreadCreated(thread), Some(receipt.clone()))
                .await?
                .id;
            // The first message starts the thread's run in the same command, so
            // no client sees it committed and idle (`threadCreateInitialMessage`).
            if let Some(initial) = command.get("initialMessage").filter(|m| m.is_object()) {
                let mut message = initial.clone();
                let strategy = message
                    .as_object_mut()
                    .and_then(|m| m.remove("workspaceStrategy"));
                message["type"] = json!("message.dispatch");
                message["commandId"] = command["commandId"].clone();
                message["threadId"] = command["threadId"].clone();
                message["modelSelection"] = command["modelSelection"].clone();
                message["dispatchMode"] = match strategy {
                    Some(strategy) if !strategy.is_null() => {
                        json!({"type": "defer_start", "workspaceStrategy": strategy})
                    }
                    _ => json!({"type": "start_immediately"}),
                };
                message["createdBy"] = command["createdBy"].clone();
                message["creationSource"] = command["creationSource"].clone();
                return Box::pin(apply_command(state.clone(), &message, receipt, None)).await;
            }
            return Ok(sequence);
        }
        "message.dispatch" => {
            let thread_id =
                thread_id.ok_or_else(|| anyhow::anyhow!("message.dispatch requires threadId"))?;
            {
                let store = state.store.read().await;
                if let Some(thread) = store.threads.get(thread_id) {
                    handoff::refuse_moved_thread(&thread.stored_row())?;
                }
            }
            let mut text = command
                .get("text")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let mut queue_steer = false;
            // A message asked for a result must be one the turn can answer
            // (`outputRequestProblem`), and never joins a running turn: the
            // result is asked of one whole turn.
            let asks_output = command.get("outputSchema").is_some_and(Value::is_object);
            if asks_output {
                let attachments = command["attachments"].as_array().map_or(0, Vec::len);
                if let Some(problem) =
                    crate::run_output::request_problem(&command["outputSchema"], &text, attachments)
                {
                    return Err(anyhow::anyhow!(problem));
                }
                if command["dispatchMode"]["type"] == "steer_active" {
                    queue_steer = true;
                }
            }
            // A send that beats the run-end reaction starts the next queued
            // run first, so it never overtakes messages queued before it
            // (`startNextQueuedRun` before a start or a queue).
            if continues.is_none()
                && matches!(
                    command["dispatchMode"]["type"].as_str(),
                    Some("start_immediately" | "queue_after_active" | "defer_start")
                )
            {
                start_next_queued(&state, receipt, thread_id).await?;
            }
            // A restart of a running turn stops it and runs the message
            // next, ahead of anything queued, as the reference does for a
            // provider that cannot restart a turn with new input (Claude's
            // `queuedRunStop`). A turn that already ended leaves the message
            // to start as a turn of its own.
            let mut restart_target = None;
            if command["dispatchMode"]["type"] == "restart_active" && !asks_output {
                let target = command["dispatchMode"]["targetRunId"]
                    .as_str()
                    .unwrap_or_default();
                let running =
                    state
                        .store
                        .read()
                        .await
                        .threads
                        .get(thread_id)
                        .is_some_and(|thread| {
                            thread
                                .runs
                                .iter()
                                .any(|run| run.wire_id() == target && run.status == "running")
                        });
                if running {
                    if let Some(sequence) =
                        steer::restart_in_place(&state, receipt, thread_id, command).await?
                    {
                        return Ok(sequence);
                    }
                    restart_target = Some(target.to_owned());
                    queue_steer = true;
                }
            }
            if command["dispatchMode"]["type"] == "steer_active" && !asks_output {
                match steer::plan(&state, thread_id, command).await {
                    Ok(steer::SteerPlan::Steer(target)) => {
                        return steer::steer(state.clone(), receipt, thread_id, command, target)
                            .await;
                    }
                    // A scheduled steer is best effort. The observed target
                    // may have ended or been replaced while awaiting the lock.
                    // Apply queue_after_active ordering to the current thread.
                    _ if command["scheduledTaskId"].is_string() => {
                        start_next_queued(&state, receipt, thread_id).await?;
                        queue_steer = true;
                    }
                    Ok(steer::SteerPlan::Start) => {}
                    Ok(steer::SteerPlan::Queue) => queue_steer = true,
                    Err(error) => return Err(error),
                }
            }
            // A delivery whose tasks all wake the parent steers into its
            // running turn when it can (see `delivery_steer_target`).
            let delivery_steer = match command.get("delegatedCompletion").filter(|c| c.is_object())
            {
                Some(completion) => delivery_steer_target(&state, thread_id, completion).await,
                None => None,
            };
            // A linked task asking a question is still running. Deliver the
            // notification without acknowledging a completion or waking twice.
            let notice = &command["notification"];
            if command["creationSource"] == "server"
                && notice["source"]["kind"] == "delegated_task"
                && notice["outcome"] == "updated"
            {
                if let Some(target) = notification_steer_target(&state, thread_id).await {
                    let delivery = steer::Delivery {
                        text: text.clone(),
                        notification: notice.clone(),
                        wire: json!({"createdBy":command["createdBy"],"creationSource":command["creationSource"],"notification":notice}),
                    };
                    return steer::steer_with(
                        state.clone(),
                        receipt,
                        thread_id,
                        command,
                        target,
                        Some(delivery),
                    )
                    .await;
                }
            }
            // A delegated task delivery says what each task found.
            let mut wire = None;
            let mut wake_started = None;
            if let Some(completion) = command.get("delegatedCompletion").filter(|c| c.is_object()) {
                let tasks = state
                    .store
                    .read()
                    .await
                    .threads
                    .get(thread_id)
                    .map(|t| t.stored_row()["subagents"].clone())
                    .and_then(|t| t.as_array().cloned())
                    .unwrap_or_default();
                let ids = completion["taskIds"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                text = delegation::wake_detail(&ids, &tasks);
                if let Some(target) = delivery_steer {
                    let delivery = steer::Delivery {
                        text: text.clone(),
                        notification: command["notification"].clone(),
                        wire: json!({
                            "createdBy": command["createdBy"],
                            "creationSource": command["creationSource"],
                            "delegatedCompletion": completion,
                        }),
                    };
                    let sequence = steer::steer_with(
                        state.clone(),
                        receipt,
                        thread_id,
                        command,
                        target,
                        Some(delivery),
                    )
                    .await?;
                    // The steered message accepts its delivery once sent
                    // (`notification.delivery.accept`); a wake run's settles
                    // when the run ends (`finalize_delivery`).
                    delegation::accept_delivery(&state, thread_id, completion).await?;
                    return Ok(sequence);
                }
                // A host whose runs settle no deliveries as they end accepts
                // one with its message.
                if !state.hooks_run_ends() {
                    delegation::accept_delivery(&state, thread_id, completion).await?;
                }
                wake_started = delegation::wake_work_started_at(&*state, thread_id).await;
                wire = Some(json!({
                    "createdBy": command["createdBy"],
                    "creationSource": command["creationSource"],
                    "delegatedCompletion": completion,
                }));
            }
            // A provider's continuation run is the agent's message, carrying
            // its notification, and continues the work before it
            // (`wakeWorkStartedAt`).
            if wire.is_none() && is_provider_continuation(command) {
                wake_started = delegation::wake_work_started_at(&*state, thread_id).await;
                wire = Some(json!({
                    "createdBy": command["createdBy"],
                    "creationSource": command["creationSource"],
                    "notification": command["notification"],
                }));
            }
            // An agent's message names the thread (or linked thread) that sent it.
            if wire.is_none()
                && command["createdBy"] == "agent"
                && (command["senderThreadId"].is_string() || command["linkedSender"].is_object())
            {
                let mut obj = json!({
                    "createdBy": command["createdBy"],
                    "creationSource": command["creationSource"],
                });
                if command["senderThreadId"].is_string() {
                    obj["senderThreadId"] = command["senderThreadId"].clone();
                }
                if command["linkedSender"].is_object() {
                    obj["linkedSender"] = command["linkedSender"].clone();
                }
                wire = Some(obj);
            }
            if let Some(context) = crate::composer_context::intake(command) {
                wire.get_or_insert_with(|| json!({}))["context"] = context;
            }
            // The message keeps its attachments, already claimed for this
            // thread (`ThreadMessageIntake`), on its row and turn item.
            if let Some(attachments) = command["attachments"]
                .as_array()
                .filter(|attachments| !attachments.is_empty())
            {
                let fields = wire.get_or_insert_with(|| json!({}));
                fields["attachments"] = json!(attachments);
            }
            // An idle compaction's `/compact` says why it was sent and who
            // sent it, on its row and turn item.
            if let Some(reason) = command["idleCompaction"]
                .as_str()
                .filter(|reason| matches!(*reason, "beforeCacheExpires" | "onReturn"))
            {
                let fields = wire.get_or_insert_with(|| json!({}));
                fields["idleCompaction"] = json!(reason);
                if fields["createdBy"].is_null() && command["createdBy"].is_string() {
                    fields["createdBy"] = command["createdBy"].clone();
                }
            }
            // An idle compaction's `/compact` says why it was sent and who
            // sent it, on its row and turn item.
            if let Some(reason) = command["idleCompaction"]
                .as_str()
                .filter(|reason| matches!(*reason, "beforeCacheExpires" | "onReturn"))
            {
                let fields = wire.get_or_insert_with(|| json!({}));
                fields["idleCompaction"] = json!(reason);
                if fields["createdBy"].is_null() && command["createdBy"].is_string() {
                    fields["createdBy"] = command["createdBy"].clone();
                }
            }
            let queued = (command["dispatchMode"]["type"] == "queue_after_active" || queue_steer)
                && state
                    .store
                    .read()
                    .await
                    .threads
                    .get(thread_id)
                    .is_some_and(|thread| {
                        // A run can finish after the check above and before this read.
                        // Its queued successors still precede this message.
                        thread.runs.iter().any(|run| {
                            is_live(&run.status) || (run.status == "queued" && !run.queue_held)
                        })
                    });
            let title_effect = state
                .store
                .read()
                .await
                .threads
                .get(thread_id)
                .filter(|thread| {
                    continues.is_none()
                        && crate::title_generation::initial_title_requested(
                            &thread.full_projection(),
                            command,
                        )
                })
                .map(|_| {
                    crate::title_generation::TitleEffect::new(
                        &receipt.command_id,
                        thread_id,
                        json!({"type": "initial", "messageId": command["messageId"]}),
                    )
                });
            // As the reference's orchestrator, the request is recorded
            // before the message's run.
            if let Some(effect) = &title_effect {
                let at = crate::auth_service::iso(crate::auth_service::now());
                state
                    .commit(Event::ThreadPatched {
                        thread_id: thread_id.to_owned(),
                        patch: crate::title_generation::initial_title_patch(command, effect, &at),
                    })
                    .await?;
            }
            if let Some(at) = wake_started {
                delegation::record_work_started_at(&*state, thread_id, at).await?;
            }
            // A message that picks another model switches the thread to it
            // before its run, as the reference's dispatch does
            // (`thread.model-selection-updated` / `thread.provider-switched`).
            if !queued && command["modelSelection"].is_object() {
                let current = state
                    .store
                    .read()
                    .await
                    .threads
                    .get(thread_id)
                    .map(|thread| thread.stored_row()["modelSelection"].clone())
                    .unwrap_or_default();
                if !crate::model_manifest::selections_equal(&current, &command["modelSelection"]) {
                    let selection = &command["modelSelection"];
                    let reason = detach_reason(
                        "thread.model-selection.set",
                        command,
                        &json!({"modelSelection": current}),
                    );
                    let at = crate::auth_service::iso(crate::auth_service::now());
                    let row = json!({"updatedAt": at, "modelSelection": selection,
                        "providerInstanceId": selection["instanceId"]});
                    state
                        .commit(Event::ThreadPatched {
                            thread_id: thread_id.to_owned(),
                            patch: json!({"row": row}),
                        })
                        .await?;
                    if let Some(reason) = reason {
                        detach_session(&state, thread_id, reason, false).await?;
                    }
                }
            }
            let sequence = start_run(
                state.clone(),
                receipt,
                thread_id,
                text,
                &command["messageId"],
                queued,
                continues,
                command["creationSource"]
                    .as_str()
                    .filter(|source| *source != "web")
                    .map(str::to_owned),
                command["scheduledTaskId"].as_str().map(str::to_owned),
                follows_thread_selection(command, queued, wire.as_ref()),
                // A delegated task delivery shows as its notification, and
                // so does a provider's continuation run.
                (wire.is_some() || is_provider_continuation(command))
                    .then(|| {
                        command
                            .get("notification")
                            .filter(|n| n.is_object())
                            .cloned()
                    })
                    .flatten(),
                wire,
                command["dispatchMode"]["type"] == "defer_start",
                command
                    .get("outputSchema")
                    .filter(|schema| schema.is_object())
                    .cloned(),
                command["freshContext"] == true,
            )
            .await?;
            // A message to a delegated child whose task finished starts a follow-up task.
            if let Some(target) = restart_target {
                restart_run(&state, receipt, thread_id, &command["messageId"], &target).await?;
            }
            delegation::record_followup(&state, thread_id, command).await?;
            // Its effect runs once the message it titles is recorded.
            if let Some(effect) = title_effect {
                state.clone().generate_title(effect);
            }
            return Ok(sequence);
        }
        "thread.stop" | "run.interrupt" | "subagent.stop" => {
            if command_type == "subagent.stop" {
                if let Some(sequence) = delegation::stop_app_owned(&state, command, receipt).await?
                {
                    return Ok(sequence);
                }
            }
            if let Some(thread_id) = thread_id {
                let wanted_run_id = (command_type == "run.interrupt")
                    .then(|| command["runId"].as_str())
                    .flatten();
                let (run_ids, wire_ids, preparing_ids) = state
                    .store
                    .read()
                    .await
                    .threads
                    .get(thread_id)
                    .map(|thread| {
                        let active = thread.runs.iter().filter(|run| {
                            is_active_run_status(&run.status)
                                && wanted_run_id.is_none_or(|wanted| run.wire_id() == wanted)
                        });
                        (
                            active.clone().map(|run| run.id).collect::<Vec<_>>(),
                            active.clone().map(|run| run.wire_id()).collect::<Vec<_>>(),
                            active
                                .filter(|run| run.status == "preparing")
                                .map(|run| run.id)
                                .collect::<Vec<_>>(),
                        )
                    })
                    .unwrap_or_default();
                if run_ids.is_empty()
                    && command_type == "run.interrupt"
                    && command["allowAlreadySettled"] == true
                {
                    let sequence = state
                        .commit_receipted(
                            Event::CommandDispatched {
                                command_id: receipt.command_id.clone(),
                                command_type: command_type.into(),
                                thread_id: Some(thread_id.to_owned()),
                                payload: command.clone(),
                            },
                            Some(receipt.clone()),
                        )
                        .await?
                        .id;
                    return Ok(sequence);
                }
                let requested: Vec<String> = run_ids.iter().map(Uuid::to_string).collect();
                // The request is recorded before the runs are told to stop, so
                // its card comes before what the stop ends, as the
                // reference's does.
                let mut sequence = state
                    .commit_receipted(
                        Event::ThreadPatched {
                            thread_id: thread_id.to_owned(),
                            // Clients stop without a reason; agents always give one.
                            patch: serde_json::json!({"status":"cancelled","interruptRequested":requested,
                                "interruptReason": command["reason"].as_str().unwrap_or(USER_STOP_REASON)}),
                        },
                        Some(receipt.clone()),
                    )
                    .await?
                    .id;
                // Preparing runs have no running provider task yet, so end them
                // immediately so `prepared-run.release` cannot launch them later.
                let has_running_provider_turn = run_ids.len() > preparing_ids.len();
                for prep_id in preparing_ids {
                    sequence = state
                        .commit(Event::RunFinished {
                            run_id: prep_id,
                            thread_id: thread_id.to_owned(),
                            status: "cancelled".into(),
                            error: None,
                        })
                        .await?
                        .id;
                }
                // The stopped runs' delegated results wake nobody.
                delegation::stop_cohorts(
                    &state,
                    thread_id,
                    &wire_ids,
                    command_type == "thread.stop",
                )
                .await?;
                // A stop's delegated tasks stop once its runs have ended,
                // where the host can wait for that. Only defer when an actual
                // running provider turn will deliver the run-end callback.
                if command_type == "thread.stop"
                    && command["stopDelegatedTasks"] != false
                    && has_running_provider_turn
                    && state.hooks_run_ends()
                {
                    delegation::defer_child_stop(
                        thread_id,
                        &receipt.command_id,
                        command["reason"].as_str().map(str::to_owned),
                    );
                }
                let mut cancellations = state.cancellations().lock().await;
                for run_id in run_ids {
                    if let Some(cancel) = cancellations.remove(&run_id) {
                        let _ = cancel.send(());
                    }
                }
                return Ok(sequence);
            }
        }
        "thread.pull-request-watch.checks-reopen" => {
            let id = thread_id.ok_or_else(|| anyhow::anyhow!("Missing thread id."))?;
            let store = state.store.read().await;
            let thread = store
                .threads
                .get(id)
                .ok_or_else(|| anyhow::anyhow!("thread not found"))?;
            let mut row = thread.stored_row();
            if let Some(links) = row["pullRequests"].as_array_mut() {
                for link in links {
                    if let Some(watch) = link.get_mut("watch").and_then(Value::as_object_mut) {
                        watch.remove("checksPending");
                    }
                }
            }
            drop(store);
            return Ok(state
                .commit_receipted(
                    Event::ThreadPatched {
                        thread_id: id.to_owned(),
                        patch: json!({"row":row}),
                    },
                    Some(receipt.clone()),
                )
                .await?
                .id);
        }
        "thread.pull-request-watch.sync" => {
            let id = thread_id.ok_or_else(|| anyhow::anyhow!("Missing thread id."))?;
            let store = state.store.read().await;
            let thread = store
                .threads
                .get(id)
                .ok_or_else(|| anyhow::anyhow!("thread not found"))?;
            let mut row = thread.stored_row();
            let host = command["host"].as_str().unwrap_or_default();
            let repository = command["repository"].as_str().unwrap_or_default();
            let number = command["number"].clone();
            let Some(link) = row["pullRequests"].as_array_mut().and_then(|links| {
                links.iter_mut().find(|link| {
                    link["host"]
                        .as_str()
                        .unwrap_or_default()
                        .eq_ignore_ascii_case(host)
                        && link["repository"]
                            .as_str()
                            .unwrap_or_default()
                            .eq_ignore_ascii_case(repository)
                        && link["number"] == number
                })
            }) else {
                drop(store);
                return Ok(state
                    .commit_receipted(
                        Event::CommandDispatched {
                            command_id: receipt.command_id.clone(),
                            command_type: command_type.into(),
                            thread_id: Some(id.to_owned()),
                            payload: command.clone(),
                        },
                        Some(receipt.clone()),
                    )
                    .await?
                    .id);
            };
            let existing_watch = link["watch"].clone();
            if existing_watch["startedAt"] != command["startedAt"] {
                drop(store);
                return Ok(state
                    .commit_receipted(
                        Event::CommandDispatched {
                            command_id: receipt.command_id.clone(),
                            command_type: command_type.into(),
                            thread_id: Some(id.to_owned()),
                            payload: command.clone(),
                        },
                        Some(receipt.clone()),
                    )
                    .await?
                    .id);
            }
            if command["watch"].is_null() {
                let ended = command
                    .get("endedWatch")
                    .cloned()
                    .or_else(|| (!existing_watch.is_null()).then_some(existing_watch));
                link.as_object_mut().unwrap().remove("watch");
                if let Some(ended) = ended {
                    link["endedWatch"] = ended;
                }
            } else {
                let mut watch = command["watch"].clone();
                if command.get("checksPendingBefore").is_none()
                    || existing_watch.get("checksPending").is_some()
                {
                    link["watch"] = watch;
                } else if let Some(object) = watch.as_object_mut() {
                    object.remove("checksPending");
                    link["watch"] = Value::Object(object.clone());
                }
                link.as_object_mut().unwrap().remove("endedWatch");
            }
            drop(store);
            return Ok(state
                .commit_receipted(
                    Event::ThreadPatched {
                        thread_id: id.to_owned(),
                        patch: json!({"row":row}),
                    },
                    Some(receipt.clone()),
                )
                .await?
                .id);
        }
        "thread.issue.link"
        | "thread.issue.unlink"
        | "thread.pull-request.link"
        | "thread.pull-request.unlink"
        | "thread.pull-request.watch"
        | "thread.pull-request.sync"
        | "thread.pull-request-link.sync" => {
            let id = &receipt.thread_id;
            let store = state.store.read().await;
            let thread = store
                .threads
                .get(id)
                .ok_or_else(|| anyhow::anyhow!("thread not found"))?;
            if command_type == "thread.pull-request-link.sync" {
                // A host read may have waited for the dispatch lock after the
                // thread moved or its link changed. Only background refreshes
                // carry these preconditions; explicit link commands are unchanged.
                if let Some(project_id) = command["expectedProjectId"].as_str() {
                    let current = crate::thread_projection::active_pull_request_link(
                        thread, project_id, command,
                    );
                    anyhow::ensure!(
                        current.is_some_and(|link| {
                            link["linkedAt"] == command["expectedLinkedAt"]
                                && link["snapshot"]["syncedAt"] == command["expectedSyncedAt"]
                        }),
                        "The pull request link changed while it was being refreshed."
                    );
                }
            }
            let at = crate::auth_service::iso(crate::auth_service::now());
            let row = if command_type == "thread.pull-request.watch" {
                crate::thread_projection::watch_patch(thread, command, &at)
            } else if command_type == "thread.pull-request.sync" {
                let mut row = thread.stored_row();
                row["branchPullRequest"] = command["branchPullRequest"].clone();
                if command.get("linkedPullRequest").is_some() {
                    row["linkedPullRequest"] = command["linkedPullRequest"].clone();
                }
                row
            } else {
                crate::thread_projection::link_patch(thread, command, &at)
            };
            drop(store);
            return Ok(state
                .commit_receipted(
                    Event::ThreadPatched {
                        thread_id: id.clone(),
                        patch: json!({"row":row}),
                    },
                    Some(receipt.clone()),
                )
                .await?
                .id);
        }
        "thread.guest-share.close" | "thread.guest-message.dismiss" => {
            let id = thread_id.ok_or_else(|| anyhow::anyhow!("Missing thread id."))?;
            if command_type == "thread.guest-share.close" {
                state.close_guest_thread(id)
            } else {
                state.resolve_guest_message(
                    id,
                    command["guestMessageId"].as_str().unwrap_or(""),
                    "dismissed",
                )
            }
            .map_err(anyhow::Error::msg)?;
        }
        "thread.guest-share.open" | "thread.guest-share.redeem" | "thread.guest-message.submit" => {
            let id = thread_id.ok_or_else(|| anyhow::anyhow!("Missing thread id."))?;
            let mut row = state
                .store
                .read()
                .await
                .threads
                .get(id)
                .ok_or_else(|| anyhow::anyhow!("thread not found"))?
                .stored_row();
            match command_type {
                "thread.guest-share.open" => {
                    row["guestShare"] = json!({"id":command["shareId"],"host":command["host"],"createdAt":crate::auth_service::iso(crate::auth_service::now()),"expiresAt":command["expiresAt"],"guestName":Value::Null,"messages":[]});
                }
                "thread.guest-share.redeem" => {
                    if !row["guestShare"].is_object() {
                        return Err(anyhow::anyhow!("Guest share is not open."));
                    }
                    row["guestShare"]["guestName"] = command["guestName"].clone();
                }
                _ => {
                    let mut messages = row["guestShare"]["messages"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default();
                    let mut message = json!({"id":command["guestMessageId"],"text":command["text"],"status":"pending","submittedAt":crate::auth_service::iso(crate::auth_service::now())});
                    if let Some(attachments) = command.get("attachments") {
                        message["attachments"] = attachments.clone();
                    }
                    messages.push(message);
                    row["guestShare"]["messages"] = json!(messages);
                }
            }
            return Ok(state
                .commit_receipted(
                    Event::ThreadPatched {
                        thread_id: id.to_owned(),
                        patch: json!({"row":row}),
                    },
                    Some(receipt.clone()),
                )
                .await?
                .id);
        }
        "thread.project.adopt-folder" => {
            let id = thread_id.ok_or_else(|| anyhow::anyhow!("Missing thread id."))?;
            let project_id = command["projectId"].as_str().unwrap_or_default();
            let store = state.store.read().await;
            let project = store
                .projects
                .get(project_id)
                .ok_or_else(|| anyhow::anyhow!(format!("Project {project_id} was not found.")))?;
            let thread = store
                .threads
                .get(id)
                .ok_or_else(|| anyhow::anyhow!("thread not found"))?;
            let mut row = thread.stored_row();
            if !row["deletedAt"].is_null() {
                anyhow::bail!("Thread {id} is deleted.");
            }
            if row["lineage"]["sideChat"] == true {
                anyhow::bail!("Thread {id} is a side chat and cannot change projects.");
            }
            if thread.runs.iter().any(handoff::is_active_or_queued_run)
                || handoff::has_pending_runtime_request(thread)
            {
                anyhow::bail!("Thread {id} still has work in progress. Finish or stop it first.");
            }
            if store
                .project_rows
                .get(project_id)
                .is_some_and(|p| !p["deletedAt"].is_null())
            {
                anyhow::bail!("Thread {id} cannot move to missing project {project_id}.");
            }
            if thread.cwd != project.path {
                return Err(anyhow::anyhow!(format!(
                    "Thread {id} does not work in {}.",
                    project.path
                )));
            }
            row["updatedAt"] = json!(crate::thread_projection::iso(crate::now()));
            row["projectId"] = json!(project_id);
            row["worktreePath"] = Value::Null;
            drop(store);
            return Ok(state
                .commit_receipted(
                    Event::ThreadPatched {
                        thread_id: id.to_owned(),
                        patch: json!({"row":row,"project_id":project_id}),
                    },
                    Some(receipt.clone()),
                )
                .await?
                .id);
        }
        "thread.archive"
        | "thread.unarchive"
        | "thread.auto-settle"
        | "thread.settle"
        | "thread.unsettle"
        | "thread.pin"
        | "thread.unpin"
        | "thread.mark-unread"
        | "thread.visit"
        | "thread.snooze"
        | "thread.unsnooze"
        | "thread.metadata.update"
        | "thread.title.regeneration.complete"
        | "thread.runtime-mode.set"
        | "thread.interaction-mode.set"
        | "thread.model-selection.set"
        | "thread.tool-overrides.set"
        | "thread.tag.set"
        | "thread.group.set"
        | "thread.auto-settle.set"
        | "thread.pin.reorder"
        | "thread.active.reorder"
        | "provider.switch" => {
            if let Some(thread_id) = thread_id {
                let current = state.store.read().await;
                let existing_thread = current.threads.get(thread_id);
                let existing_row = existing_thread
                    .map(|thread| thread.stored_row())
                    .unwrap_or_else(|| json!({}));
                if command_type == "thread.metadata.update" {
                    if !command["continuation"].is_null() {
                        handoff::refuse_moved_thread(&existing_row)?;
                    }
                    if let Some(expected) = command.get("expectedWorktreePath") {
                        if expected != &existing_row["worktreePath"] {
                            return Err(anyhow::anyhow!(format!(
                                "Thread {thread_id} worktree changed before the metadata update could be applied."
                            )));
                        }
                    }
                    if let Some(expected) = command.get("expectedBranch") {
                        if expected != &existing_row["branch"] {
                            return Err(anyhow::anyhow!(format!(
                                "Thread {thread_id} branch changed before the metadata update could be applied."
                            )));
                        }
                    }
                    if command["expectedEmpty"] == true
                        && existing_thread.is_some_and(|thread| {
                            !thread.messages.is_empty() || !thread.runs.is_empty()
                        })
                    {
                        return Err(anyhow::anyhow!(format!(
                            "Thread {thread_id} is no longer empty."
                        )));
                    }
                }
                drop(current);
                let mut patch = serde_json::Map::new();
                let at = json!(crate::auth_service::iso(crate::auth_service::now()));
                let existing_title_regeneration = state
                    .store
                    .read()
                    .await
                    .threads
                    .get(thread_id)
                    .map(|thread| thread.stored_row()["titleRegeneration"].clone())
                    .unwrap_or(Value::Null);
                let existing_row = state
                    .store
                    .read()
                    .await
                    .threads
                    .get(thread_id)
                    .map(|thread| thread.stored_row())
                    .unwrap_or_else(|| json!({}));
                let mut row = json!({"updatedAt":at});
                let mut title_effect = None;
                match command_type {
                    "thread.archive" => {
                        patch.insert("archived".into(), true.into());
                        row["archivedAt"] = at;
                        row["titleRegeneration"] = Value::Null;
                        row["guestShare"] = Value::Null;
                    }
                    "thread.unarchive" => {
                        patch.insert("archived".into(), false.into());
                        row["archivedAt"] = Value::Null;
                    }
                    "thread.auto-settle" => {
                        patch.insert("settled".into(), true.into());
                        patch.insert("pinned".into(), false.into());
                        row["settledOverride"] = "settled".into();
                        row["settledAt"] = command.get("settledAt").cloned().unwrap_or(at.clone());
                        row["unsettledAt"] = Value::Null;
                        row["pinnedAt"] = Value::Null;
                        row["pinOrderKey"] = Value::Null;
                        row["activeOrderKey"] = Value::Null;
                        row["activeOrderAt"] = Value::Null;
                        row["snoozedUntil"] = Value::Null;
                        row["snoozedAt"] = Value::Null;
                    }
                    "thread.settle" => {
                        patch.insert("settled".into(), true.into());
                        patch.insert("pinned".into(), false.into());
                        row["settledOverride"] = "settled".into();
                        row["settledAt"] = command.get("settledAt").cloned().unwrap_or(at);
                        for k in [
                            "unsettledAt",
                            "pinnedAt",
                            "pinOrderKey",
                            "activeOrderKey",
                            "activeOrderAt",
                            "snoozedUntil",
                            "snoozedAt",
                        ] {
                            row[k] = Value::Null;
                        }
                    }
                    "thread.unsettle" => {
                        patch.insert("settled".into(), false.into());
                        row["settledOverride"] = "active".into();
                        row["settledAt"] = Value::Null;
                        row["unsettledAt"] = at;
                    }
                    "thread.pin" => {
                        patch.insert("pinned".into(), true.into());
                        patch.insert("snoozed_until".into(), Value::Null);
                        // Pinning wakes a snoozed thread, as unsnoozing does.
                        if !existing_row["snoozedUntil"].is_null() {
                            row["lastSnoozeWakeAt"] = at.clone();
                        }
                        row["pinnedAt"] = at;
                        row["settledOverride"] = if existing_row["settledOverride"] == "settled" {
                            Value::String("active".into())
                        } else {
                            existing_row["settledOverride"].clone()
                        };
                        if row["settledOverride"] == "active" {
                            row["settledAt"] = Value::Null;
                            row["unsettledAt"] =
                                json!(crate::auth_service::iso(crate::auth_service::now()));
                        }
                        row["snoozedUntil"] = Value::Null;
                        row["snoozedAt"] = Value::Null;
                        if let Some(key) = command.get("orderKey") {
                            row["pinOrderKey"] = key.clone();
                        }
                    }
                    "thread.unpin" => {
                        patch.insert("pinned".into(), false.into());
                        row["pinnedAt"] = Value::Null;
                        row["pinOrderKey"] = Value::Null;
                    }
                    "thread.mark-unread" => {
                        patch.insert("unread".into(), true.into());
                        if let Some(completed) = state
                            .store
                            .read()
                            .await
                            .threads
                            .get(thread_id)
                            .and_then(|thread| {
                                thread.runs.iter().filter_map(|run| run.finished_at).max()
                            })
                        {
                            row["lastVisitedAt"] =
                                json!(crate::thread_projection::iso(completed.saturating_sub(1)));
                        }
                    }
                    "thread.snooze" => {
                        let snoozed_until =
                            command.get("snoozedUntil").cloned().unwrap_or(Value::Null);
                        patch.insert("snoozed_until".into(), snoozed_until.clone());
                        row["snoozedUntil"] = snoozed_until;
                        row["snoozedAt"] = at.clone();
                        // A snooze the user chose ends any snooze a usage limit asked for.
                        row["limitRecovery"] = match &existing_row["limitRecovery"] {
                            Value::Object(recovery) => {
                                let mut recovery = recovery.clone();
                                recovery.insert("snooze".into(), false.into());
                                Value::Object(recovery)
                            }
                            _ => Value::Null,
                        };
                    }
                    "thread.unsnooze" => {
                        patch.insert("snoozed_until".into(), serde_json::Value::Null);
                        if !existing_row["snoozedUntil"].is_null() {
                            row["lastSnoozeWakeAt"] = at.clone();
                        }
                        row["snoozedUntil"] = Value::Null;
                        row["snoozedAt"] = Value::Null;
                    }
                    "thread.visit" => {
                        if let Some(visited_at) = command.get("visitedAt") {
                            row["lastVisitedAt"] = visited_at.clone();
                        }
                        patch.insert("unread".into(), false.into());
                    }
                    "thread.title.regeneration.complete" => {
                        let request_id = command["requestId"].as_str().unwrap_or_default();
                        if existing_title_regeneration["requestId"] == request_id {
                            if let Some(title) = command.get("title") {
                                row["title"] = title.clone();
                                row["titleRenamed"] = false.into();
                                patch.insert("title".into(), title.clone());
                            } else if existing_row["titleRenamed"] != true {
                                // A settled seed can be replaced later, unlike a user title.
                                row["titleRenamed"] = false.into();
                            }
                            if let Some(outcome) = command.get("outcome") {
                                // `{...outcome, requestId, completedAt}`.
                                let mut last = outcome.as_object().cloned().unwrap_or_default();
                                last.insert("requestId".into(), json!(request_id));
                                last.insert("completedAt".into(), at.clone());
                                row["lastTitleRegeneration"] = Value::Object(last);
                            }
                            row["titleRegeneration"] = Value::Null;
                        }
                    }
                    "thread.metadata.update" => {
                        if let Some(title) = command.get("title") {
                            patch.insert("title".into(), title.clone());
                            row["title"] = title.clone();
                            row["titleRenamed"] = true.into();
                            row["titleRegeneration"] = Value::Null;
                        }
                        // Turns run in the thread's worktree, or its project's folder without one.
                        if let Some(path) = command.get("worktreePath") {
                            let cwd = match path.as_str() {
                                Some(path) => Some(path.to_owned()),
                                None => {
                                    let store = state.store.read().await;
                                    store
                                        .threads
                                        .get(thread_id)
                                        .and_then(|thread| store.projects.get(&thread.project_id))
                                        .map(|project| project.path.clone())
                                }
                            };
                            if let Some(cwd) = cwd {
                                patch.insert("cwd".into(), json!(cwd));
                            }
                        }
                        for field in ["branch", "worktreePath", "linkedPullRequest"] {
                            if let Some(value) = command.get(field) {
                                row[field] = value.clone();
                                if field == "linkedPullRequest" {
                                    patch.insert(field.into(), value.clone());
                                    let mut links = existing_row["pullRequests"]
                                        .as_array()
                                        .cloned()
                                        .unwrap_or_default();
                                    if value.is_null() {
                                        if let Some(previous) =
                                            existing_row["linkedPullRequest"].as_object()
                                        {
                                            let repository =
                                                previous["repository"].as_str().unwrap_or_default();
                                            let number =
                                                previous["number"].as_i64().unwrap_or_default();
                                            links.retain(|link| {
                                                link["repository"] != repository
                                                    || link["number"] != number
                                            });
                                        }
                                    } else if let Some(linked) = value.as_object() {
                                        let repository =
                                            linked["repository"].as_str().unwrap_or_default();
                                        let number = linked["number"].as_i64().unwrap_or_default();
                                        links.retain(|link| {
                                            link["repository"] != repository
                                                || link["number"] != number
                                        });
                                        let host = linked["url"]
                                            .as_str()
                                            .and_then(|url| url::Url::parse(url).ok())
                                            .and_then(|url| url.host_str().map(str::to_owned))
                                            .unwrap_or_else(|| "github.com".into());
                                        links.push(json!({
                                            "host":host,"repository":repository,"number":number,
                                            "url":linked["url"],"source":"manual","linkedAt":at,
                                            "snapshot":null,"stack":null
                                        }));
                                    }
                                    row["pullRequests"] = json!(links);
                                }
                            }
                        }
                        if command.get("regenerateTitle") == Some(&Value::Bool(true)) {
                            row["titleRegeneration"] = json!({
                                "requestId": command["commandId"],
                                "startedAt": at
                            });
                            let effect = crate::title_generation::TitleEffect::new(
                                &receipt.command_id,
                                thread_id,
                                json!({"type": "regenerate"}),
                            );
                            patch.insert("titleGeneration".into(), effect.patch_field());
                            title_effect = Some(effect);
                        } else if command.get("regenerateTitle") == Some(&Value::Bool(false)) {
                            row["titleRegeneration"] = Value::Null;
                        }
                    }
                    "thread.runtime-mode.set" => {
                        row["runtimeMode"] = command["runtimeMode"].clone()
                    }
                    "thread.interaction-mode.set" => {
                        row["interactionMode"] = command["interactionMode"].clone()
                    }
                    "thread.model-selection.set" | "provider.switch" => {
                        row["modelSelection"] = command["modelSelection"].clone();
                        row["providerInstanceId"] = command["modelSelection"]["instanceId"].clone();
                    }
                    "thread.auto-settle.set" => {
                        row["autoSettleDisabledAt"] = if command["enabled"] == true {
                            Value::Null
                        } else {
                            at
                        }
                    }
                    "thread.pin.reorder" => row["pinOrderKey"] = command["orderKey"].clone(),
                    "thread.active.reorder" => {
                        row["activeOrderKey"] = command["orderKey"].clone();
                        row["activeOrderAt"] = at;
                    }
                    "thread.tag.set" => {
                        let tag = command.get("tag").and_then(serde_json::Value::as_str);
                        let tagged = command
                            .get("tagged")
                            .and_then(serde_json::Value::as_bool)
                            .unwrap_or(false);
                        let mut tags = state
                            .store
                            .read()
                            .await
                            .threads
                            .get(thread_id)
                            .map(|thread| thread.tags.clone())
                            .unwrap_or_default();
                        if let Some(tag) = tag {
                            if tagged && !tags.iter().any(|value| value == tag) {
                                tags.push(tag.into());
                            }
                            if !tagged {
                                tags.retain(|value| value != tag);
                            }
                        }
                        row["tags"] = json!(tags);
                        patch.insert("tags".into(), serde_json::json!(tags));
                    }
                    "thread.group.set" => {
                        let groups_on = state
                            .effective_settings()
                            .is_ok_and(|s| s["threadGroupsEnabled"] == true);
                        if !groups_on {
                            return Err(anyhow::anyhow!(
                                "Thread groups is off on this machine. Turn it on in its Settings → Labs."
                            ));
                        }
                        let next_group = validate_thread_group_nullable(&command["group"])
                            .map_err(anyhow::Error::msg)?;
                        if let Some(expected_raw) = command.get("expectedGroup") {
                            let expected = validate_thread_group_nullable(expected_raw)
                                .map_err(anyhow::Error::msg)?;
                            if !matches_expected_group(expected.as_ref(), existing_row.get("group"))
                            {
                                return Err(anyhow::anyhow!(
                                    "The thread group changed. Review its membership and try again."
                                ));
                            }
                        }
                        if same_thread_group(next_group.as_ref(), existing_row.get("group")) {
                            return state.record_noop_receipt(receipt.clone()).await;
                        }
                        let mut inherited_snooze: Option<String> = None;
                        let now_ms = crate::auth_service::now();
                        let parse_iso_ms = |s: &str| {
                            time::OffsetDateTime::parse(
                                s,
                                &time::format_description::well_known::Rfc3339,
                            )
                            .ok()
                            .map(|dt| (dt.unix_timestamp_nanos() / 1_000_000) as i64)
                        };
                        if let Some(group) = next_group.as_ref() {
                            let next_group_id = group["id"].as_str();
                            let prev_group_id = existing_row["group"]["id"].as_str();
                            let eligible_joiner = next_group_id.is_some()
                                && next_group_id != prev_group_id
                                && existing_row["archivedAt"].is_null()
                                && existing_row["pinnedAt"].is_null()
                                && existing_row["settledOverride"].as_str() != Some("settled")
                                && existing_row["settledAt"].is_null()
                                && existing_row["snoozedUntil"]
                                    .as_str()
                                    .and_then(parse_iso_ms)
                                    .is_none_or(|until| until <= now_ms);
                            if eligible_joiner {
                                let store = state.store.read().await;
                                let mut member_snoozes: Vec<(i64, String)> = Vec::new();
                                let mut all_asleep = true;
                                for (other_id, other) in &store.threads {
                                    if other_id == thread_id {
                                        continue;
                                    }
                                    let m_row = other.stored_row();
                                    if !m_row["deletedAt"].is_null()
                                        || !m_row["archivedAt"].is_null()
                                        || m_row["settledOverride"].as_str() == Some("settled")
                                        || !m_row["settledAt"].is_null()
                                        || m_row["lineage"]["relationshipToParent"].as_str()
                                            == Some("subagent")
                                        || m_row["group"]["id"].as_str() != next_group_id
                                    {
                                        continue;
                                    }
                                    let snoozed_until_str =
                                        m_row["snoozedUntil"].as_str().map(str::to_owned);
                                    let snoozed_until_ms =
                                        snoozed_until_str.as_deref().and_then(parse_iso_ms);
                                    let snoozed_at_ms =
                                        m_row["snoozedAt"].as_str().and_then(parse_iso_ms);
                                    let m_proj = other.projection();
                                    let woken_by_bg = m_proj["providerThreads"]
                                        .as_array()
                                        .into_iter()
                                        .flatten()
                                        .flat_map(|pt| {
                                            pt["pendingBackgroundTasks"]
                                                .as_array()
                                                .into_iter()
                                                .flatten()
                                        })
                                        .any(|task| {
                                            task["needsUserAction"] == true
                                                && match (
                                                    snoozed_at_ms,
                                                    task["needsUserActionAt"]
                                                        .as_str()
                                                        .and_then(parse_iso_ms),
                                                ) {
                                                    (Some(s_at), Some(n_at)) => s_at < n_at,
                                                    _ => true,
                                                }
                                        });
                                    match (snoozed_until_str, snoozed_until_ms) {
                                        (Some(until_str), Some(until_ms))
                                            if until_ms > now_ms && !woken_by_bg =>
                                        {
                                            member_snoozes.push((until_ms, until_str));
                                        }
                                        _ => {
                                            all_asleep = false;
                                            break;
                                        }
                                    }
                                }
                                if all_asleep && !member_snoozes.is_empty() {
                                    let joiner_ok =
                                        store.threads.get(thread_id).is_some_and(|joiner| {
                                            let proj = joiner.projection();
                                            let pending_req = proj["runtimeRequests"]
                                                .as_array()
                                                .into_iter()
                                                .flatten()
                                                .any(|r| r["status"].as_str() == Some("pending"));
                                            let pending_guest = proj["thread"]
                                                ["pendingGuestMessageCount"]
                                                .as_u64()
                                                .unwrap_or(0)
                                                > 0;
                                            let bg_needs_user = proj["providerThreads"]
                                                .as_array()
                                                .into_iter()
                                                .flatten()
                                                .flat_map(|pt| {
                                                    pt["pendingBackgroundTasks"]
                                                        .as_array()
                                                        .into_iter()
                                                        .flatten()
                                                })
                                                .any(|task| task["needsUserAction"] == true);
                                            let failed =
                                                proj["thread"]["status"].as_str() == Some("failed");
                                            let active_run =
                                                proj["runs"].as_array().into_iter().flatten().any(
                                                    |r| {
                                                        r["status"]
                                                            .as_str()
                                                            .is_some_and(is_active_run_status)
                                                    },
                                                );
                                            let queued_user_run = {
                                                let user_msg_runs: std::collections::HashSet<&str> =
                                                    proj["messages"]
                                                        .as_array()
                                                        .into_iter()
                                                        .flatten()
                                                        .filter(|m| {
                                                            m["role"].as_str() == Some("user")
                                                                && m["notification"].is_null()
                                                                && m["delegatedCompletion"]
                                                                    .is_null()
                                                                && m["scheduledTaskId"].is_null()
                                                        })
                                                        .filter_map(|m| m["runId"].as_str())
                                                        .collect();
                                                proj["runs"].as_array().into_iter().flatten().any(
                                                    |r| {
                                                        r["status"].as_str() == Some("queued")
                                                            && r["id"].as_str().is_some_and(|id| {
                                                                user_msg_runs.contains(id)
                                                            })
                                                    },
                                                )
                                            };
                                            !pending_req
                                                && !pending_guest
                                                && !bg_needs_user
                                                && !failed
                                                && !active_run
                                                && !queued_user_run
                                        });
                                    if joiner_ok {
                                        inherited_snooze = member_snoozes
                                            .into_iter()
                                            .max_by_key(|(ms, _)| *ms)
                                            .map(|(_, s)| s);
                                    }
                                }
                            }
                        }
                        if let Some(obj) = row.as_object_mut() {
                            if let Some(snooze_until) = inherited_snooze {
                                obj.insert("snoozedUntil".into(), json!(snooze_until));
                                obj.insert("snoozedAt".into(), at.clone());
                                obj.insert("updatedAt".into(), at.clone());
                                if let Some(mut lr) = existing_row
                                    .get("limitRecovery")
                                    .filter(|v| v.is_object())
                                    .cloned()
                                {
                                    lr["snooze"] = json!(false);
                                    obj.insert("limitRecovery".into(), lr);
                                }
                            } else {
                                obj.shift_remove("updatedAt");
                            }
                            match next_group {
                                Some(group) => {
                                    obj.insert("group".into(), group);
                                }
                                None => {
                                    obj.insert("group".into(), Value::Null);
                                }
                            }
                        }
                    }
                    "thread.tool-overrides.set" => {
                        let overrides =
                            crate::mcp_gateway::validate_tool_overrides(&command["toolOverrides"])
                                .map_err(anyhow::Error::msg)?;
                        // Preserve `updatedAt` (matches Orchestrator.ts `thread.tool-overrides.set`).
                        if let Some(obj) = row.as_object_mut() {
                            obj.shift_remove("updatedAt");
                            obj.insert("toolOverrides".into(), overrides);
                        }
                    }
                    _ => {}
                }
                patch.insert("row".into(), row);
                let reason = detach_reason(command_type, command, &existing_row);
                if let Some(reason) = reason {
                    // Detaching a live session can leave its started turn without a terminal event.
                    let blocked = match command_type {
                        "thread.runtime-mode.set" => Some("change the runtime mode"),
                        "thread.metadata.update"
                            if command.get("expectedWorktreePath").is_none()
                                && command.get("continuation").is_none() =>
                        {
                            Some("switch worktrees")
                        }
                        _ => None,
                    };
                    if let Some(action) = blocked {
                        let store = state.store.read().await;
                        if store.threads.get(thread_id).is_some_and(|thread| {
                            thread.provider.session_live()
                                && thread.runs.iter().any(|run| {
                                    matches!(run.status.as_str(), "starting" | "running")
                                        && !thread.provider.terminals.contains_key(&run.id)
                                })
                        }) {
                            return Err(anyhow::anyhow!(
                                "Thread {thread_id} has an active turn. Stop the current turn to {action}."
                            ));
                        }
                    }
                    if reason == PROVIDER_CHANGED && thread_has_active_run(&state, thread_id).await
                    {
                        return Err(anyhow::anyhow!(format!(
                            "Thread {thread_id} has an active turn. Wait for it to finish, then retry the provider selection change."
                        )));
                    }
                    if reason == TOOLS_CHANGED
                        && thread_has_unfinished_work(&state, thread_id).await
                    {
                        return Err(anyhow::anyhow!(
                            "Tools can change once the thread's current work finishes."
                        ));
                    }
                }
                let sequence = state
                    .commit_receipted(
                        Event::ThreadPatched {
                            thread_id: thread_id.to_owned(),
                            patch: patch.into(),
                        },
                        Some(receipt.clone()),
                    )
                    .await?
                    .id;
                if let Some(reason) = reason {
                    detach_session(&state, thread_id, reason, false).await?;
                }
                if let Some(effect) = title_effect {
                    state.clone().generate_title(effect);
                }
                return Ok(sequence);
            }
        }
        "thread.delete" => {
            if let Some(thread_id) = thread_id {
                if command["onlyIfUnused"] == true {
                    let used =
                        state
                            .store
                            .read()
                            .await
                            .threads
                            .get(thread_id)
                            .is_some_and(|thread| {
                                !thread.messages.is_empty() || !thread.runs.is_empty()
                            });
                    if used {
                        return Ok(state
                            .commit_receipted(
                                Event::CommandDispatched {
                                    command_id: receipt.command_id.clone(),
                                    command_type: command_type.into(),
                                    thread_id: Some(thread_id.to_owned()),
                                    payload: command.clone(),
                                },
                                Some(receipt.clone()),
                            )
                            .await?
                            .id);
                    }
                }
                return Ok(state
                    .commit_receipted(
                        Event::ThreadDeleted {
                            thread_id: thread_id.to_owned(),
                        },
                        Some(receipt.clone()),
                    )
                    .await?
                    .id);
            }
        }
        "prepared-run.progress" => {
            let run_id = command["runId"].as_str().unwrap_or_default();
            let valid = state
                .store
                .read()
                .await
                .threads
                .get(thread_id.unwrap_or_default())
                .and_then(|thread| thread.runs.iter().find(|run| run.wire_id() == run_id))
                .is_some_and(|run| run.status == "preparing");
            if !valid {
                return Err(anyhow::anyhow!(format!(
                    "Run {run_id} is not awaiting workspace preparation."
                )));
            }
            return Ok(state
                .commit_receipted(
                    Event::CommandDispatched {
                        command_id: receipt.command_id.clone(),
                        command_type: command_type.into(),
                        thread_id: Some(thread_id.unwrap_or_default().to_owned()),
                        payload: command.clone(),
                    },
                    Some(receipt.clone()),
                )
                .await?
                .id);
        }
        "prepared-run.release" => {
            let run_id = command["runId"].as_str().unwrap_or_default();
            let valid = state
                .store
                .read()
                .await
                .threads
                .get(thread_id.unwrap_or_default())
                .and_then(|thread| thread.runs.iter().find(|run| run.wire_id() == run_id))
                .is_some_and(|run| run.status == "preparing");
            if !valid {
                return Err(anyhow::anyhow!(format!(
                    "Run {run_id} is not awaiting workspace preparation."
                )));
            }
            // A released run has started: like any other, it reads as
            // starting until its provider turn runs (the projection's
            // `starting`), and can be stopped, steered and restarted.
            return start_existing_run(state, receipt, thread_id.unwrap_or_default(), run_id).await;
        }
        "prepared-run.fail" => {
            let run_id = command["runId"].as_str().unwrap_or_default();
            let thread_id = thread_id.unwrap_or_default();
            let valid = state
                .store
                .read()
                .await
                .threads
                .get(thread_id)
                .and_then(|thread| thread.runs.iter().find(|run| run.wire_id() == run_id))
                .is_some_and(|run| run.status == "preparing");
            if !valid {
                return Err(anyhow::anyhow!(format!(
                    "Run {run_id} is not awaiting workspace preparation."
                )));
            }
            return Ok(state
                .commit_receipted(
                    Event::RunFinished {
                        run_id: Run::uuid_for(run_id),
                        thread_id: thread_id.to_owned(),
                        status: "failed".into(),
                        error: command["failure"]["message"].as_str().map(str::to_owned),
                    },
                    Some(receipt.clone()),
                )
                .await?
                .id);
        }
        "prepared-run.retry" => {
            let run_id = command["runId"].as_str().unwrap_or_default();
            let thread_id = thread_id.unwrap_or_default();
            let current = state
                .store
                .read()
                .await
                .threads
                .get(thread_id)
                .and_then(|thread| thread.runs.iter().find(|run| run.wire_id() == run_id))
                .cloned();
            let Some(mut run) = current else {
                return Err(anyhow::anyhow!(format!(
                    "Run {run_id} has no failed workspace preparation to retry."
                )));
            };
            if run.status != "failed" {
                return Err(anyhow::anyhow!(format!(
                    "Run {run_id} has no failed workspace preparation to retry."
                )));
            }
            run.status = "preparing".into();
            run.finished_at = None;
            run.error = None;
            return Ok(state
                .commit_receipted(Event::RunStarted(run), Some(receipt.clone()))
                .await?
                .id);
        }
        "provider-session.detach" => {
            let provider_session_id = command["providerSessionId"].as_str().unwrap_or_default();
            let thread_id = thread_id.unwrap_or_default();
            return Err(anyhow::anyhow!(format!(
                "Provider session {provider_session_id} does not belong to thread {thread_id}."
            )));
        }
        "queued-run.cancel" => {
            let run_id = command["runId"].as_str().unwrap_or_default();
            let valid = state
                .store
                .read()
                .await
                .threads
                .get(thread_id.unwrap_or_default())
                .and_then(|thread| thread.runs.iter().find(|run| run.wire_id() == run_id))
                .is_some_and(|run| run.status == "queued");
            if !valid {
                return Err(anyhow::anyhow!(format!("Run {run_id} is not queued.")));
            }
            let sequence = state
                .commit_receipted(
                    Event::RunFinished {
                        run_id: Run::uuid_for(run_id),
                        thread_id: thread_id.unwrap_or_default().to_owned(),
                        status: "cancelled".into(),
                        error: None,
                    },
                    Some(receipt.clone()),
                )
                .await?
                .id;
            state
                .clone()
                .queued_run_cancelled(thread_id.unwrap_or_default().to_owned());
            return Ok(sequence);
        }
        "queued-run.edit" => {
            let run_id = command["runId"].as_str().unwrap_or_default();
            let Some((message_id, thread_id, wire)) = state
                .store
                .read()
                .await
                .threads
                .get(thread_id.unwrap_or_default())
                .and_then(|thread| {
                    let run = thread
                        .runs
                        .iter()
                        .find(|run| run.wire_id() == run_id)
                        .filter(|run| run.status == "queued")?;
                    let message_id = run.user_message_id.clone()?;
                    let wire = thread
                        .messages
                        .iter()
                        .find(|message| message.id == message_id)
                        .and_then(|message| message.wire.as_deref().cloned());
                    Some((message_id, thread_id.unwrap_or_default().to_owned(), wire))
                })
            else {
                return Err(anyhow::anyhow!(format!("Run {run_id} is not queued.")));
            };
            // A guest's words are tied to the attribution already stored
            // with the message. An edit cannot replace either one.
            if wire
                .as_ref()
                .is_some_and(|fields| fields["context"].get("guest").is_some())
            {
                return Err(anyhow::anyhow!(
                    "A guest's message cannot be edited. Cancel it instead."
                ));
            }
            // An edit can replace either attachments or context independently.
            // Omitting one keeps it; an explicit empty list clears it.
            let context = crate::composer_context::intake(command);
            // Only omission preserves prior records. Never pair replacement
            // text with an old excerpt after rejecting its replacement.
            if command.get("context").is_some() && context.is_none() {
                return Err(anyhow::anyhow!("Invalid queued message context."));
            }
            let attachments = command.get("attachments").filter(|a| a.is_array());
            let wire = (context.is_some() || attachments.is_some()).then(|| {
                let mut wire = wire.unwrap_or_else(|| json!({}));
                if let Some(attachments) = attachments {
                    wire["attachments"] = attachments.clone();
                }
                if let Some(context) = context {
                    wire["context"] = context;
                }
                wire
            });
            return Ok(state
                .commit_receipted(
                    Event::MessageEdited {
                        thread_id,
                        message_id,
                        content: command["text"].as_str().unwrap_or_default().to_owned(),
                        wire,
                        notification: None,
                    },
                    Some(receipt.clone()),
                )
                .await?
                .id);
        }
        "queued-run.reorder" => {
            let run_id = command["runId"].as_str().unwrap_or_default();
            let thread_id = thread_id.unwrap_or_default();
            let valid = state
                .store
                .read()
                .await
                .threads
                .get(thread_id)
                .and_then(|thread| thread.runs.iter().find(|run| run.wire_id() == run_id))
                .is_some_and(|run| run.status == "queued");
            if !valid {
                return Err(anyhow::anyhow!(format!("Run {run_id} is not queued.")));
            }
            let before_run_id = match command.get("beforeRunId") {
                Some(Value::Null) | None => None,
                Some(value) => Some(Run::uuid_for(value.as_str().unwrap_or_default())),
            };
            return Ok(state
                .commit_receipted(
                    Event::RunReordered {
                        thread_id: thread_id.to_owned(),
                        run_id: Run::uuid_for(run_id),
                        before_run_id,
                    },
                    Some(receipt.clone()),
                )
                .await?
                .id);
        }
        "queued-run.start" => {
            let thread_id = thread_id.unwrap_or_default();
            {
                let store = state.store.read().await;
                if let Some(thread) = store.threads.get(thread_id) {
                    handoff::refuse_moved_thread(&thread.stored_row())?;
                }
            }
            let run_id = command["runId"].as_str().unwrap_or_default();
            return start_queued_run(state, receipt, thread_id, run_id).await;
        }
        "queue.resume" => {
            let thread_id = thread_id.unwrap_or_default();
            let (queued, next, active) = {
                let store = state.store.read().await;
                let thread = store
                    .threads
                    .get(thread_id)
                    .ok_or_else(|| anyhow::anyhow!("thread not found"))?;
                handoff::refuse_moved_thread(&thread.stored_row())?;
                let active = thread
                    .runs
                    .iter()
                    .any(|run| matches!(run.status.as_str(), "preparing" | "starting" | "running"));
                let queued = thread
                    .runs
                    .iter()
                    .filter(|run| run.status == "queued")
                    .cloned()
                    .collect::<Vec<_>>();
                let next = queued.first().cloned();
                (queued, next, active)
            };
            let held = queued
                .iter()
                .filter(|run| run.queue_held)
                .cloned()
                .collect::<Vec<_>>();
            let mut sequence = None;
            for (index, mut run) in held.into_iter().enumerate() {
                run.queue_held = false;
                sequence = Some(
                    state
                        .commit_receipted(
                            Event::RunUpdated(run),
                            (index + 1 == queued.iter().filter(|run| run.queue_held).count())
                                .then(|| receipt.clone()),
                        )
                        .await?
                        .id,
                );
            }
            if !active {
                if let Some(run) = next {
                    if queued.iter().all(|run| !run.queue_held) {
                        sequence = Some(
                            state
                                .commit_receipted(
                                    Event::CommandDispatched {
                                        command_id: receipt.command_id.clone(),
                                        command_type: command_type.into(),
                                        thread_id: Some(thread_id.to_owned()),
                                        payload: command.clone(),
                                    },
                                    Some(receipt.clone()),
                                )
                                .await?
                                .id,
                        );
                    }
                    start_existing_run(
                        state.clone(),
                        &CommandReceipt {
                            command_id: format!("{}:start", receipt.command_id),
                            thread_id: thread_id.to_owned(),
                            command_type: receipt.command_type.clone(),
                        },
                        thread_id,
                        &run.wire_id(),
                    )
                    .await?;
                }
            }
            if sequence.is_none() {
                sequence = Some(
                    state
                        .commit_receipted(
                            Event::CommandDispatched {
                                command_id: receipt.command_id.clone(),
                                command_type: command_type.into(),
                                thread_id: Some(thread_id.to_owned()),
                                payload: command.clone(),
                            },
                            Some(receipt.clone()),
                        )
                        .await?
                        .id,
                );
            }
            return Ok(sequence.unwrap_or(0));
        }
        "queued-message.promote-to-steer" => {
            let thread_id = thread_id.unwrap_or_default();
            let queued_run_id = command["queuedRunId"].as_str().unwrap_or_default();
            let target_run_id = command["targetRunId"].as_str().unwrap_or_default();
            let (queued_run, target_run, message) = {
                let store = state.store.read().await;
                let thread = store
                    .threads
                    .get(thread_id)
                    .ok_or_else(|| anyhow::anyhow!("thread not found"))?;
                handoff::refuse_moved_thread(&thread.stored_row())?;
                let queued_run = thread
                    .runs
                    .iter()
                    .find(|run| run.wire_id() == queued_run_id && run.status == "queued")
                    .cloned()
                    .ok_or_else(|| {
                        anyhow::anyhow!(format!("Queued run {queued_run_id} is not queued."))
                    })?;
                let target_run = thread
                    .runs
                    .iter()
                    .find(|run| run.wire_id() == target_run_id)
                    .cloned()
                    .ok_or_else(|| {
                        anyhow::anyhow!(format!("Target run {target_run_id} was not found."))
                    })?;
                let message_id = queued_run.user_message_id.as_deref().ok_or_else(|| {
                    anyhow::anyhow!(format!("Queued run {queued_run_id} has no queued message."))
                })?;
                let message = thread
                    .messages
                    .iter()
                    .find(|message| message.id == message_id)
                    .cloned()
                    .ok_or_else(|| {
                        anyhow::anyhow!(format!(
                            "Queued run {queued_run_id} has no queued message."
                        ))
                    })?;
                (queued_run, target_run, message)
            };
            if command["unattended"] == true {
                // An automatic promotion never interrupts or restarts an
                // active turn. Any refusal leaves the original queue intact.
                return steer::promote_scheduled(
                    state.clone(),
                    receipt,
                    thread_id,
                    &queued_run,
                    &target_run,
                    &message,
                    &command["expectedTask"],
                )
                .await;
            }
            if message.content.trim_start().starts_with("/goal") {
                return Err(anyhow::anyhow!(
                    "Goal commands must run as a separate turn. Queue it or wait for the active turn to finish."
                ));
            }
            if message.content.trim_start().starts_with("/compact") {
                return Err(anyhow::anyhow!(
                    "Context compaction must run as a separate turn. Queue it or wait for the active turn to finish."
                ));
            }
            if target_run.status == "running" {
                if let Some(cancel) = state.cancellations().lock().await.remove(&target_run.id) {
                    let _ = cancel.send(());
                }
            }
            let mut cancelled = queued_run;
            cancelled.status = "cancelled".into();
            cancelled.finished_at = Some(now());
            cancelled.queue_held = false;
            return Ok(state
                .commit_receipted(Event::RunUpdated(cancelled), Some(receipt.clone()))
                .await?
                .id);
        }
        "runtime-request.respond" => {
            let request_id = command["requestId"].as_str().unwrap_or_default();
            let thread_id = thread_id.unwrap_or_default();
            if let Some(sequence) =
                respond_provider_request(&state, thread_id, request_id, command, receipt).await?
            {
                return Ok(sequence);
            }
            let current = state
                .store
                .read()
                .await
                .threads
                .get(thread_id)
                .and_then(|thread| {
                    thread
                        .row
                        .get("runtimeRequests")
                        .and_then(Value::as_array)
                        .and_then(|requests| {
                            requests.iter().find(|request| request["id"] == request_id)
                        })
                })
                .cloned();
            let Some(request) = current else {
                return Err(anyhow::anyhow!(format!(
                    "Runtime request {request_id} was not found."
                )));
            };
            if request["status"]
                .as_str()
                .is_some_and(|status| status != "pending")
            {
                return Err(anyhow::anyhow!(format!(
                    "Runtime request {request_id} is {}.",
                    request["status"].as_str().unwrap_or("resolved")
                )));
            }
            let mut requests = state
                .store
                .read()
                .await
                .threads
                .get(thread_id)
                .and_then(|thread| thread.row["runtimeRequests"].as_array().cloned())
                .unwrap_or_default();
            if let Some(existing) = requests
                .iter_mut()
                .find(|candidate| candidate["id"] == request_id)
            {
                existing["status"] = json!("resolved");
                existing["decision"] = command.get("decision").cloned().unwrap_or(Value::Null);
                existing["feedback"] = command.get("feedback").cloned().unwrap_or(Value::Null);
                existing["answers"] = command.get("answers").cloned().unwrap_or(Value::Null);
            }
            return Ok(state
                .commit_receipted(
                    Event::ThreadPatched {
                        thread_id: thread_id.to_owned(),
                        patch: json!({"row":{"runtimeRequests":requests}}),
                    },
                    Some(receipt.clone()),
                )
                .await?
                .id);
        }
        "thread.user-input.dismiss" => {
            return Err(anyhow::anyhow!("This question has already been answered."));
        }
        "thread.fork" => {
            let source_thread_id = command["sourceThreadId"].as_str().unwrap_or_default();
            let source_point = command["sourcePoint"]["type"].as_str().unwrap_or_default();
            let target_thread_id = command["targetThreadId"].as_str().unwrap_or_default();
            let source = state
                .store
                .read()
                .await
                .threads
                .get(source_thread_id)
                .cloned();
            let Some(source) = source else {
                return Err(anyhow::anyhow!(format!(
                    "No orchestration projection exists for thread {source_thread_id}."
                )));
            };
            if command["sideChat"] == true {
                if source.row["lineage"]["sideChat"] == true {
                    anyhow::bail!("A side chat cannot start another side chat.");
                }
                if source.row["lineage"]["relationshipToParent"] == "subagent"
                    || source.row["delegatedFrom"].is_object()
                {
                    anyhow::bail!("A subagent cannot start a side chat.");
                }
            } else if source_point == "latest_stable"
                && !source.runs.iter().any(|run| run.status == "completed")
            {
                return Err(anyhow::anyhow!(
                    "No stable source run was found for fork source latest_stable."
                ));
            }
            let at = crate::auth_service::iso(crate::auth_service::now());
            let side_chat = command["sideChat"] == true;
            let projection = source.full_projection();
            let source_run =
                crate::thread_fork::source_run(&projection, &command["sourcePoint"]).cloned();
            let mut row = crate::thread_fork::thread_row(
                &source,
                source_run.as_ref(),
                target_thread_id,
                command["title"].as_str(),
                side_chat,
                &command["createdBy"],
                &command["creationSource"],
                &at,
            );
            let groups_fork = !side_chat
                && state
                    .effective_settings()
                    .is_ok_and(|s| s["threadGroupsEnabled"] == true);
            let source_group = source.row.get("group").filter(|v| v.is_object()).cloned();
            let made_group = if groups_fork && source_group.is_none() {
                new_group_for_thread(&source.row)
            } else {
                None
            };
            if groups_fork {
                if let Some(group) = source_group.or_else(|| made_group.clone()) {
                    row["group"] = group;
                }
            }
            let transfer = crate::thread_fork::pending_transfer(
                &source,
                &projection,
                source_run.as_ref(),
                target_thread_id,
                &command["createdBy"],
                &at,
            );
            let title = row["title"].as_str().unwrap_or(&source.title).to_owned();
            let inherited_items = crate::thread_fork::inherited_rows(
                &projection,
                source_run.as_ref(),
                target_thread_id,
                side_chat,
                &at,
            );
            let thread = Thread {
                row,
                id: target_thread_id.to_owned(),
                project_id: source.project_id,
                title,
                cwd: source.cwd,
                status: "idle".into(),
                messages: Vec::new(),
                runs: vec![],
                created_at: now(),
                archived: false,
                settled: false,
                snoozed_until: None,
                pinned: false,
                unread: false,
                tags: source.tags,
                checkpoints: vec![],
                repository_checkpoints: vec![],
                link_requests: Vec::new(),
                context_handoffs: Vec::new(),
                context_transfers: vec![transfer],
                handoff_items: Vec::new(),
                inherited_items,
                provider: Default::default(),
                stored: None,
                revision: 0,
            };
            let seq = state
                .commit_receipted(Event::ThreadCreated(thread), Some(receipt.clone()))
                .await?
                .id;
            if let Some(made_group) = made_group {
                let mut source_patch = serde_json::Map::new();
                source_patch.insert("row".into(), json!({ "group": made_group }));
                let _ = state
                    .commit(Event::ThreadPatched {
                        thread_id: source_thread_id.to_owned(),
                        patch: source_patch.into(),
                    })
                    .await;
            }
            return Ok(seq);
        }
        "thread.merge_back" => {
            // Records a pending `merge_back` transfer on the thread merged
            // into; its next run takes the fork's delta (`thread.merge_back`).
            let source_thread_id = command["sourceThreadId"].as_str().unwrap_or_default();
            let target_thread_id = command["targetThreadId"].as_str().unwrap_or_default();
            let store = state.store.read().await;
            let not_found = |id: &str| {
                anyhow::anyhow!(format!(
                    "No orchestration projection exists for thread {id}."
                ))
            };
            let source = store
                .threads
                .get(source_thread_id)
                .cloned()
                .ok_or_else(|| not_found(source_thread_id))?;
            let target = store
                .threads
                .get(target_thread_id)
                .cloned()
                .ok_or_else(|| not_found(target_thread_id))?;
            drop(store);
            if source.row["lineage"]["relationshipToParent"] != "fork"
                || source.row["lineage"]["parentThreadId"] != target_thread_id
            {
                return Err(anyhow::anyhow!(format!(
                    "Thread {source_thread_id} is not a fork of {target_thread_id}."
                )));
            }
            if !source.row["deletedAt"].is_null() {
                return Err(anyhow::anyhow!(format!(
                    "Thread {source_thread_id} was deleted."
                )));
            }
            if target.archived || !target.row["deletedAt"].is_null() {
                return Err(anyhow::anyhow!(format!(
                    "Thread {target_thread_id} is archived or deleted."
                )));
            }
            // Queued runs cannot take merge-back context.
            if target.runs.iter().any(|run| {
                matches!(
                    run.status.as_str(),
                    "queued" | "preparing" | "starting" | "running" | "waiting"
                )
            }) {
                return Err(anyhow::anyhow!(
                    "Finish or stop the target thread's active work and clear its queue before merging back."
                ));
            }
            if target.context_transfers.iter().any(|transfer| {
                transfer["type"] == "merge_back"
                    && transfer["status"] == "pending"
                    && transfer["sourceThreadId"] != source_thread_id
            }) {
                return Err(anyhow::anyhow!(format!(
                    "Thread {target_thread_id} already has pending context from another side chat or fork. Send a message there first."
                )));
            }
            let projection = source.full_projection();
            let Some(source_run) =
                crate::thread_fork::source_run(&projection, &command["sourcePoint"]).cloned()
            else {
                return Err(anyhow::anyhow!(format!(
                    "No stable source run was found for merge-back source {}.",
                    command["sourcePoint"]["type"].as_str().unwrap_or_default()
                )));
            };
            if !matches!(source_run["status"].as_str(), Some("completed" | "waiting")) {
                return Err(anyhow::anyhow!(format!(
                    "Merge-back source run {} is {}; only provider-finished runs are supported.",
                    source_run["id"].as_str().unwrap_or_default(),
                    source_run["status"].as_str().unwrap_or_default()
                )));
            }
            let Some(fork_transfer) = source.context_transfers.iter().rev().find(|transfer| {
                transfer["type"] == "fork"
                    && transfer["sourceThreadId"] == target_thread_id
                    && transfer["targetThreadId"] == source_thread_id
            }) else {
                return Err(anyhow::anyhow!(format!(
                    "No fork transfer exists between {target_thread_id} and {source_thread_id}."
                )));
            };
            let at = crate::auth_service::iso(crate::auth_service::now());
            let id = format!(
                "context-transfer:type:merge_back:source-thread:{}:target-thread:{}:{}",
                crate::thread_projection::uri_component(source_thread_id),
                crate::thread_projection::uri_component(target_thread_id),
                crate::platform::uuid_v4()
            );
            let has_provider_thread =
                crate::thread_fork::provider_thread_for_run(&projection, &source_run).is_some();
            // An earlier pending merge-back of the same fork is superseded.
            for pending in target.context_transfers.iter().filter(|transfer| {
                transfer["type"] == "merge_back"
                    && transfer["status"] == "pending"
                    && transfer["sourceThreadId"] == source_thread_id
            }) {
                let mut superseded = pending.clone();
                superseded["status"] = json!("superseded");
                superseded["error"] = json!(format!("Superseded by merge-back transfer {id}."));
                superseded["updatedAt"] = json!(at);
                state
                    .commit(Event::ContextHandoffUpdated {
                        thread_id: target_thread_id.to_owned(),
                        handoff: Value::Null,
                        transfer: Some(superseded),
                        turn_item: None,
                    })
                    .await?;
            }
            let transfer = json!({
                "id": id,
                "type": "merge_back",
                "sourceThreadId": source_thread_id,
                "targetThreadId": target_thread_id,
                "sourcePoint": crate::thread_fork::source_point_for_run(
                    source_thread_id, &projection, &source_run),
                "basePoint": fork_transfer["sourcePoint"],
                "sourceProviderInstanceId": source_run["providerInstanceId"],
                "targetProviderInstanceId": target.stored_row()["modelSelection"]["instanceId"],
                "targetRunId": Value::Null,
                "status": "pending",
                "resolution": Value::Null,
                "createdBy": command["createdBy"],
                "error": if has_provider_thread {
                    Value::Null
                } else {
                    json!("Source merge-back run has no provider thread.")
                },
                "createdAt": at,
                "updatedAt": at,
                "consumedAt": Value::Null,
            });
            state
                .commit(Event::ContextHandoffUpdated {
                    thread_id: target_thread_id.to_owned(),
                    handoff: Value::Null,
                    transfer: Some(transfer),
                    turn_item: None,
                })
                .await?;
            let sequence = state
                .commit_receipted(
                    Event::CommandDispatched {
                        command_id: receipt.command_id.clone(),
                        command_type: command_type.into(),
                        thread_id: Some(target_thread_id.to_owned()),
                        payload: command.clone(),
                    },
                    Some(receipt.clone()),
                )
                .await?
                .id;
            return Ok(sequence);
        }
        "delegated_task.request" => {
            return delegation::request(state, command, receipt).await;
        }
        "delegated_task.wake-policy"
        | "delegated_task.completion-delivery.acknowledge"
        | "delegated_task.completion-delivery.dispose" => {
            let parent_thread_id = command["parentThreadId"].as_str().unwrap_or_default();
            let task_id = command["taskId"].as_str().unwrap_or_default();
            let mut subagents = state
                .store
                .read()
                .await
                .threads
                .get(parent_thread_id)
                .and_then(|thread| thread.row["subagents"].as_array().cloned())
                .unwrap_or_default();
            let Some(task) = subagents.iter_mut().find(|task| task["id"] == task_id) else {
                return Err(anyhow::anyhow!(format!(
                    "Delegated task {task_id} is not an app-owned task of thread {parent_thread_id}."
                )));
            };
            if command_type == "delegated_task.wake-policy" {
                let wake = command["completionWake"].as_str().unwrap_or_default();
                if task["completionWake"].as_str() == Some(wake) {
                    return Err(anyhow::anyhow!(format!(
                        "Delegated task {task_id} already wakes the parent with completionWake {wake}."
                    )));
                }
                task["completionWake"] = json!(wake);
            } else {
                let delivery_state = if command_type.ends_with("acknowledge") {
                    "acknowledged"
                } else {
                    "disposed"
                };
                let current = task["completionDelivery"]["state"].as_str();
                if current == Some(delivery_state)
                    || (delivery_state == "acknowledged" && current == Some("disposed"))
                {
                    return Ok(state
                        .commit_receipted(
                            Event::ThreadPatched {
                                thread_id: parent_thread_id.to_owned(),
                                patch: json!({"row":{"subagents":subagents}}),
                            },
                            Some(receipt.clone()),
                        )
                        .await?
                        .id);
                }
                task["completionDelivery"] = json!({
                    "state": delivery_state,
                    "observedByRunId": command.get("observedByRunId").cloned().unwrap_or(Value::Null)
                });
                // A resolved task leaves the delivery that carried it.
                let (task_id, task_run) = (task["id"].clone(), task["runId"].clone());
                let resolved = delegation::resolve_delivery_task(
                    &*state,
                    parent_thread_id,
                    &task_id,
                    &task_run,
                )
                .await;
                if let Some((extras, follow_up)) = resolved {
                    let sequence = state
                        .commit_receipted(
                            Event::ThreadPatched {
                                thread_id: parent_thread_id.to_owned(),
                                patch: json!({"row":{"subagents":subagents,"runExtras":extras}}),
                            },
                            Some(receipt.clone()),
                        )
                        .await?
                        .id;
                    delegation::follow_up_delivery(
                        &*state,
                        parent_thread_id,
                        follow_up,
                        &subagents,
                    )
                    .await?;
                    return Ok(sequence);
                }
            }
            return Ok(state
                .commit_receipted(
                    Event::ThreadPatched {
                        thread_id: parent_thread_id.to_owned(),
                        patch: json!({"row":{"subagents":subagents}}),
                    },
                    Some(receipt.clone()),
                )
                .await?
                .id);
        }
        "delegated_task.remote.request" => {
            return delegation::remote_request(state, command, receipt).await;
        }
        // The follower that reported it then settles the parent (`after_remote_complete`).
        "delegated_task.remote.complete" => {
            return delegation::remote_complete(state, command, receipt).await;
        }
        "delegated_task.remote.stop" => {
            let parent_thread_id = command["parentThreadId"].as_str().unwrap_or_default();
            let task_id = command["taskId"].as_str().unwrap_or_default();
            let mut subagents = state
                .store
                .read()
                .await
                .threads
                .get(parent_thread_id)
                .map(|thread| {
                    thread.row["subagents"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default()
                })
                .ok_or_else(|| {
                    anyhow::anyhow!(format!(
                        "No orchestration projection exists for thread {parent_thread_id}."
                    ))
                })?;
            let task = subagents
                .iter_mut()
                .find(|task| task["id"] == task_id)
                .ok_or_else(|| {
                    anyhow::anyhow!(format!("Delegated task {task_id} was not found."))
                })?;
            if command_type == "delegated_task.remote.complete" {
                if task["result"].is_null() {
                    task["status"] = command["status"].clone();
                    task["result"] = command["result"].clone();
                    task["completedAt"] =
                        json!(crate::auth_service::iso(crate::auth_service::now()));
                }
                if let Some(stopped) = command.get("stoppedThere") {
                    task["remoteChild"]["stoppedThere"] = json!(stopped == "stopped");
                }
            } else {
                let count = task["remoteChild"]["stopCount"].as_u64().unwrap_or(0) + 1;
                task["remoteChild"]["stopCount"] = json!(count);
            }
            return Ok(state
                .commit_receipted(
                    Event::ThreadPatched {
                        thread_id: parent_thread_id.to_owned(),
                        patch: json!({"row":{"subagents":subagents}}),
                    },
                    Some(receipt.clone()),
                )
                .await?
                .id);
        }
        "checkpoint.rollback.fail" => {
            let id = thread_id.unwrap_or_default();
            let row = state
                .store
                .read()
                .await
                .threads
                .get(id)
                .map(|t| t.stored_row())
                .ok_or_else(|| anyhow::anyhow!("thread not found"))?;
            if row["rollbackRequestId"].as_str() != command["requestId"].as_str() {
                return Err(anyhow::anyhow!(format!(
                    "Rollback {} is no longer the thread's current rollback.",
                    command["requestId"].as_str().unwrap_or_default()
                )));
            }
            let mut next = row;
            next["rollbackFailure"] =
                json!({"requestId":command["requestId"],"message":command["message"]});
            return Ok(state
                .commit_receipted(
                    Event::ThreadPatched {
                        thread_id: id.to_owned(),
                        patch: json!({"row":next}),
                    },
                    Some(receipt.clone()),
                )
                .await?
                .id);
        }
        "runtime-request.delivery.fail" => {
            let id = thread_id.unwrap_or_default();
            let mut row = state
                .store
                .read()
                .await
                .threads
                .get(id)
                .map(|t| t.stored_row())
                .ok_or_else(|| anyhow::anyhow!("thread not found"))?;
            let request_id = command["requestId"].as_str().unwrap_or_default();
            if let Some(request) = row["runtimeRequests"]
                .as_array_mut()
                .and_then(|items| items.iter_mut().find(|item| item["id"] == request_id))
            {
                request["deliveryError"] = json!(true);
            }
            return Ok(state
                .commit_receipted(
                    Event::ThreadPatched {
                        thread_id: id.to_owned(),
                        patch: json!({"row":row}),
                    },
                    Some(receipt.clone()),
                )
                .await?
                .id);
        }
        "thread.interrupt.unresponsive" => {
            let id = thread_id.unwrap_or_default();
            return Ok(state.commit_receipted(Event::ThreadPatched {thread_id:id.to_owned(),patch:json!({"row":{"interruptUnresponsive":true,"providerThreadId":command["providerThreadId"],"providerTurnId":command["providerTurnId"]}})},Some(receipt.clone())).await?.id);
        }
        "thread.background-work.settle" => {
            let id = thread_id.unwrap_or_default();
            let mut patch = json!({
                "settleBackgroundTasks": true,
                "row": {
                    "backgroundWorkSettled": true,
                    "backgroundWorkSettleReason": command.get("reason").cloned().unwrap_or(Value::Null),
                }
            });
            if let Some(through) = command.get("throughRunIds").filter(|v| v.is_array()) {
                patch["throughRunIds"] = through.clone();
            }
            return Ok(state
                .commit_receipted(
                    Event::ThreadPatched {
                        thread_id: id.to_owned(),
                        patch,
                    },
                    Some(receipt.clone()),
                )
                .await?
                .id);
        }
        "notification.delivery.accept" => {
            let thread_id = thread_id.unwrap_or_default();
            let message_id = command["messageId"].as_str().unwrap_or_default();
            let exists = state
                .store
                .read()
                .await
                .threads
                .get(thread_id)
                .is_some_and(|thread| {
                    thread
                        .messages
                        .iter()
                        .any(|message| message.id == message_id)
                });
            if !exists {
                return Err(anyhow::anyhow!(format!(
                    "Notification message {message_id} was not found."
                )));
            }
            return Ok(state
                .commit_receipted(
                    Event::CommandDispatched {
                        command_id: receipt.command_id.clone(),
                        command_type: command_type.into(),
                        thread_id: Some(thread_id.to_owned()),
                        payload: command.clone(),
                    },
                    Some(receipt.clone()),
                )
                .await?
                .id);
        }
        "checkpoint.rollback" => {
            let thread_id = thread_id.unwrap_or_default();
            let checkpoint_id = command["checkpointId"].as_str().unwrap_or_default();
            let target = state
                .store
                .read()
                .await
                .threads
                .get(thread_id)
                .and_then(|thread| {
                    thread.checkpoints.iter().find(|checkpoint| {
                        crate::thread_projection::checkpoint_id(thread_id, checkpoint.turn_count)
                            == checkpoint_id
                    })
                })
                .cloned();
            let Some(target) = target else {
                // A nested repository's checkpoint is rolled back with the thread's own.
                let repository_scope =
                    state
                        .store
                        .read()
                        .await
                        .threads
                        .get(thread_id)
                        .and_then(|thread| {
                            thread.repository_checkpoints.iter().find_map(|checkpoint| {
                                let scope = crate::thread_projection::repository_scope_id(
                                    thread_id,
                                    &checkpoint.repository_path,
                                );
                                (crate::thread_projection::scope_checkpoint_id(
                                    &scope,
                                    checkpoint.ordinal,
                                ) == checkpoint_id)
                                    .then_some(scope)
                            })
                        });
                return Err(anyhow::anyhow!(match repository_scope {
                    Some(scope) if command["scopeId"].as_str() != Some(scope.as_str()) => format!(
                        "Checkpoint {checkpoint_id} belongs to scope {scope}, not {}.",
                        command["scopeId"].as_str().unwrap_or_default()
                    ),
                    Some(_) => format!(
                        "Checkpoint {checkpoint_id} belongs to a tracked repository; roll back to the thread's own checkpoint instead."
                    ),
                    None => format!("Checkpoint {checkpoint_id} was not found."),
                }));
            };
            // A thread folder with no snapshot (a linked project folder) still rolls back when
            // one of its repositories has a checkpoint to go back to.
            let repository_target =
                state
                    .store
                    .read()
                    .await
                    .threads
                    .get(thread_id)
                    .is_some_and(|thread| {
                        let mut paths: Vec<&str> = thread
                            .repository_checkpoints
                            .iter()
                            .map(|checkpoint| checkpoint.repository_path.as_str())
                            .collect();
                        paths.sort_unstable();
                        paths.dedup();
                        paths.into_iter().any(|path| {
                            let mut checkpoints: Vec<&crate::RepositoryCheckpoint> = thread
                                .repository_checkpoints
                                .iter()
                                .filter(|checkpoint| checkpoint.repository_path == path)
                                .collect();
                            checkpoints.sort_by_key(|checkpoint| checkpoint.ordinal);
                            rewind_checkpoint(&checkpoints, target.turn_count).is_some()
                        })
                    });
            let expected_scope = crate::thread_projection::checkpoint_scope_id(thread_id);
            if command["scopeId"].as_str() != Some(expected_scope.as_str()) {
                return Err(anyhow::anyhow!(format!(
                    "Checkpoint {checkpoint_id} belongs to scope {expected_scope}, not {}.",
                    command["scopeId"].as_str().unwrap_or_default()
                )));
            }
            let restore_files = command.get("restoreFiles").and_then(Value::as_bool) != Some(false);
            // Intermediate baseline (`ordinalWithinScope > 0`, `baseline: true`):
            // only conversation-only rewinds backed by an inline handoff are allowed
            // (`Orchestrator.ts:16003-16028`).
            if target.baseline && target.turn_count > 0 {
                if restore_files {
                    return Err(anyhow::anyhow!(
                        "The preceding run has no file checkpoint. Rewind the conversation and keep file changes."
                    ));
                }
                let has_inline_handoff = {
                    let store = state.store.read().await;
                    store.threads.get(thread_id).is_some_and(|thread| {
                        let source_idx = target.turn_count.saturating_sub(1) as usize;
                        let source_failed = thread
                            .runs
                            .get(source_idx)
                            .is_some_and(|r| r.status == "failed");
                        let dest_wire_id = thread
                            .runs
                            .get(target.turn_count as usize)
                            .map(crate::Run::wire_id);
                        source_failed
                            && dest_wire_id.is_some_and(|dest_id| {
                                let stored_handoffs = thread
                                    .stored
                                    .as_ref()
                                    .and_then(|s| s.get()["contextHandoffs"].as_array());
                                thread
                                    .context_handoffs
                                    .iter()
                                    .chain(stored_handoffs.into_iter().flatten())
                                    .any(|handoff| {
                                        handoff["targetRunId"].as_str() == Some(dest_id.as_str())
                                            && handoff["delivery"]["status"].as_str()
                                                == Some("inline")
                                    })
                            })
                    })
                };
                if !has_inline_handoff {
                    return Err(anyhow::anyhow!(
                        "The provider conversation cannot be restored to the start of this handoff."
                    ));
                }
            } else if !target.ready && !repository_target && restore_files {
                return Err(anyhow::anyhow!(format!(
                    "Checkpoint {checkpoint_id} is missing and cannot be restored."
                )));
            }
            // A thread in its project folder shares it with everyone else's changes: its files
            // are never restored (`isCheckpointRestoreIsolated`).
            let folder = {
                let store = state.store.read().await;
                store.threads.get(thread_id).map(|thread| {
                    let root = store
                        .project_rows
                        .get(&thread.project_id)
                        .and_then(|row| row["workspaceRoot"].as_str())
                        .map(str::to_owned)
                        .or_else(|| {
                            store
                                .projects
                                .get(&thread.project_id)
                                .map(|p| p.path.clone())
                        })
                        .unwrap_or_default();
                    thread.row["worktreePath"]
                        .as_str()
                        .filter(|path| !path.is_empty())
                        .filter(|path| {
                            std::path::Path::new(path.trim_end_matches('/'))
                                != std::path::Path::new(root.trim_end_matches('/'))
                        })
                        .map(str::to_owned)
                })
            };
            let worktree = folder.flatten();
            if restore_files
                && !restore_isolated(
                    &*state.store.read().await,
                    thread_id,
                    worktree.as_deref(),
                    &target.cwd,
                )
            {
                return Err(anyhow::anyhow!(SHARED_WORKSPACE_RESTORE_MESSAGE));
            }
            let second = state
                .commit_receipted(
                    Event::ThreadPatched {
                        thread_id: thread_id.to_owned(),
                        patch: json!({"row":{
                            "rollbackRequestId":receipt.command_id,
                            "rollbackFailure":Value::Null,
                            "rollbackUnrestored":Value::Null,
                        }}),
                    },
                    Some(receipt.clone()),
                )
                .await?;
            state.clone().restore_checkpoint_files(CheckpointRestore {
                thread_id: thread_id.to_owned(),
                request_id: receipt.command_id.clone(),
                cwd: worktree.filter(|_| restore_files),
                tree: target.ready.then(|| target.tree.clone()),
                target: target.turn_count,
            });
            return Ok(second.id);
        }
        "thread.created.record" => {
            let parent_thread_id = command["parentThreadId"].as_str().unwrap_or_default();
            let target_thread_id = command["targetThreadId"].as_str().unwrap_or_default();
            let store = state.store.read().await;
            let parent = store.threads.get(parent_thread_id).ok_or_else(|| {
                anyhow::anyhow!(format!(
                    "No orchestration projection exists for thread {parent_thread_id}."
                ))
            })?;
            let target = store.threads.get(target_thread_id).ok_or_else(|| {
                anyhow::anyhow!(format!(
                    "No orchestration projection exists for thread {target_thread_id}."
                ))
            })?;
            if parent.project_id != target.project_id {
                return Err(anyhow::anyhow!(format!(
                    "Target thread {target_thread_id} belongs to another project."
                )));
            }
            let parent_run_id = command["parentRunId"].as_str().unwrap_or_default();
            if !parent.runs.iter().any(|run| run.wire_id() == parent_run_id) {
                return Err(anyhow::anyhow!(format!(
                    "Parent node {} is not the root of run {parent_run_id}.",
                    command["parentNodeId"].as_str().unwrap_or_default()
                )));
            }
            if let Some(target_run_id) = command["targetRunId"].as_str() {
                if !target.runs.iter().any(|run| run.wire_id() == target_run_id) {
                    return Err(anyhow::anyhow!(format!(
                        "Target run {target_run_id} does not belong to thread {target_thread_id}."
                    )));
                }
            }
            drop(store);
            return delegation::record_created_thread(state, command, receipt).await;
        }
        // Every command discriminator has a registered wire contract. Commands
        // whose provider-specific state is not available locally still need a
        // durable receipt so retries remain idempotent and clients observe the
        // same dispatch sequence shape as the reference server.
        _ => {}
    }
    Ok(state
        .commit_receipted(
            Event::CommandDispatched {
                command_id: receipt.command_id.clone(),
                command_type: command_type.into(),
                thread_id: thread_id.map(str::to_owned),
                payload: command.clone(),
            },
            Some(receipt.clone()),
        )
        .await?
        .id)
}

/// Answer a runtime request a provider turn waits on, as the reference's
/// `runtime-request.respond` does: check it can be answered, record the
/// answer, then hand it to the turn. `None` when the thread's provider turns
/// made no request `request_id`.
async fn respond_provider_request<H: CommandHost>(
    state: &Arc<H>,
    thread_id: &str,
    request_id: &str,
    command: &Value,
    receipt: &crate::CommandReceipt,
) -> anyhow::Result<Option<u64>> {
    let found = {
        let store = state.store.read().await;
        let Some(thread) = store.threads.get(thread_id) else {
            return Ok(None);
        };
        let records = thread.provider_records();
        let Some(record) = records
            .runtime_requests
            .into_iter()
            .find(|record| record["id"] == request_id)
        else {
            return Ok(None);
        };
        let question_item = records
            .items
            .into_iter()
            .map(|(_, item)| item)
            .find(|item| item["type"] == "user_input_request" && item["requestId"] == request_id);
        let uuid = request_id.rsplit(':').next().unwrap_or_default().to_owned();
        let Some((run_id, _)) = thread.provider.request(&uuid) else {
            return Ok(None);
        };
        let run_wire = thread
            .runs
            .iter()
            .find(|r| r.id == run_id)
            .map(|r| r.wire_id());
        let after_message = thread.projection()["messages"]
            .as_array()
            .and_then(|messages| messages.last())
            .map(|message| message["id"].clone())
            .unwrap_or(Value::Null);
        let run_index = thread.runs.iter().position(|r| r.id == run_id).unwrap_or(0);
        let after_slot = thread
            .provider_records()
            .items
            .iter()
            .filter(|(i, _)| *i == run_index)
            .count();
        (
            record,
            question_item,
            uuid,
            run_id,
            run_wire,
            after_message,
            after_slot,
        )
    };
    let (record, question_item, uuid, run_id, run_wire, after_message, after_slot) = found;
    let status = record["status"].as_str().unwrap_or("resolved");
    if status != "pending" {
        anyhow::bail!("Runtime request {request_id} is {status}.");
    }
    let capability = &record["responseCapability"];
    if capability["type"] == "not_resumable" {
        anyhow::bail!(
            "{}",
            capability["reason"]
                .as_str()
                .unwrap_or("This request cannot be answered.")
        );
    }
    let decision = command["decision"].as_str().map(str::to_owned);
    let feedback = command["feedback"].as_str().map(str::to_owned);
    if feedback.is_some()
        && (capability["type"] != "live"
            || capability["supportsFeedback"] != true
            || record["kind"] == "user_input"
            || decision.as_deref() != Some("decline")
            || feedback.as_deref().is_some_and(|f| f.trim().is_empty()))
    {
        anyhow::bail!("Feedback requires a live approval that supports it and a decline decision.");
    }
    if capability["type"] == "message" {
        // The CLI that asked is gone; the reference sends the answers as a
        // new message, which this server does not do yet.
        anyhow::bail!("This question can only be answered with a new message.");
    }
    // Each answer as its plain value, as the reference decodes them.
    let answers = command
        .get("answers")
        .filter(|a| !a.is_null())
        .map(|answers| {
            let flat: serde_json::Map<String, Value> = answers
                .as_object()
                .into_iter()
                .flatten()
                .map(|(id, answer)| {
                    let value = answer
                        .get("answers")
                        .cloned()
                        .unwrap_or_else(|| answer.clone());
                    (id.clone(), value)
                })
                .collect();
            Value::Object(flat)
        });
    // Record a live question's stamped answer as a user steer message for clients
    // (`Orchestrator.ts` `userReply` on `runtime-request.respond`).
    if capability["type"] == "live"
        && record["kind"] == "user_input"
        && !matches!(decision.as_deref(), Some("decline" | "cancel"))
    {
        if let (Some(created_by), Some(answer_map), Some(q_item), Some(run_wire_id)) = (
            command["createdBy"].as_str(),
            answers.as_ref().and_then(Value::as_object),
            question_item.as_ref(),
            run_wire.as_deref(),
        ) {
            let mut replies = Vec::new();
            for q in q_item["questions"].as_array().into_iter().flatten() {
                let Some(qid) = q["id"].as_str() else {
                    continue;
                };
                let Some(ans) = answer_map.get(qid) else {
                    continue;
                };
                let text = match ans {
                    Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_owned()),
                    Value::Array(items) => {
                        let joined: Vec<&str> = items
                            .iter()
                            .filter_map(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .collect();
                        (!joined.is_empty()).then(|| joined.join(", "))
                    }
                    _ => None,
                };
                if let Some(text) = text {
                    let question_text = q["question"].as_str().unwrap_or_default();
                    replies.push(format!("{question_text}\n{text}"));
                }
            }
            if !replies.is_empty() {
                let creation_source = command["creationSource"].as_str().unwrap_or("server");
                let message = ConversationMessage {
                    id: format!("async-answer:{request_id}"),
                    role: "user".into(),
                    content: replies.join("\n\n"),
                    created_at: now(),
                    creation_source: Some(creation_source.to_owned()),
                    steer: Some(Box::new(json!({
                        "runId": run_wire_id,
                        crate::thread_projection::LINK_CARD_POSITION: after_slot,
                        "nodeId": record["nodeId"],
                        "providerThreadId": q_item["providerThreadId"],
                        "providerTurnId": record["providerTurnId"],
                        "afterMessageId": after_message,
                        "status": "completed",
                    }))),
                    wire: Some(Box::new(json!({
                        "createdBy": created_by,
                        "creationSource": creation_source,
                        "attachments": [],
                    }))),
                    ..Default::default()
                };
                let _ = state
                    .commit(Event::MessageAdded {
                        thread_id: thread_id.to_owned(),
                        message,
                    })
                    .await;
            }
        }
    }
    let sequence = state
        .commit_receipted(
            Event::RunProvider {
                visible_text: None,
                run_id,
                thread_id: thread_id.to_owned(),
                event: crate::workspace::ProviderEvent::RuntimeRequestAnswered {
                    id: uuid.clone(),
                    confirmed: false,
                    decision: decision.clone(),
                    feedback: feedback.clone(),
                    answers: answers.clone(),
                },
                position: None,
            },
            Some(receipt.clone()),
        )
        .await?
        .id;
    let delivered = state
        .workspace()
        .respond_turn(
            &run_id.to_string(),
            crate::workspace::provider::RuntimeResponse {
                id: uuid.clone(),
                decision,
                feedback,
                answers,
                steer: None,
            },
        )
        .await;
    if !delivered {
        let _ = state
            .commit(Event::RunProvider {
                visible_text: None,
                run_id,
                thread_id: thread_id.to_owned(),
                event: crate::workspace::ProviderEvent::RuntimeRequestDeliveryFailed {
                    id: uuid,
                    refused: false,
                },
                position: None,
            })
            .await;
    }
    Ok(Some(sequence))
}

/// Whether a newer link to the machine `linked` names answers `card`, an
/// older card asking for it with the same access (`askedForLinkedMachine`).
fn asked_for_linked_machine(card: &Value, linked: &Value) -> bool {
    if card["requestedAccess"] != linked["requestedAccess"] {
        return false;
    }
    if !card["environmentId"].is_null() {
        return card["environmentId"] == linked["linkedEnvironmentId"];
    }
    if let Some(url) = card["url"].as_str() {
        return linked["url"].as_str() == Some(url);
    }
    let normal = |v: &Value| v.as_str().unwrap_or_default().trim().to_lowercase();
    let hint = normal(&card["hint"]);
    !hint.is_empty() && hint == normal(&linked["hint"]) && hint == normal(&linked["linkedLabel"])
}

/// `run.output.submit`, internal to the server: keeps the result an agent
/// submitted, already checked against its run's schema, on the run
/// (`dispatchRunOutputSubmit`, `run.output-submitted`). A run takes it while
/// active, or once completed while it still owes it.
async fn submit_run_output<H: CommandHost>(
    state: Arc<H>,
    command: &Value,
    receipt: &CommandReceipt,
) -> anyhow::Result<u64> {
    let thread_id = command["threadId"].as_str().unwrap_or_default().to_owned();
    let run_id = command["runId"].as_str().unwrap_or_default();
    let extras = {
        let store = state.store.read().await;
        let thread = store
            .threads
            .get(&thread_id)
            .ok_or_else(|| anyhow::anyhow!("thread not found"))?;
        let run = thread
            .runs
            .iter()
            .find(|run| run.wire_id() == run_id)
            .filter(|run| run.output_schema.is_some())
            .ok_or_else(|| anyhow::anyhow!("Run {run_id} was not asked for a result."))?;
        let mut extras = thread.stored_row()["runExtras"].clone();
        if !extras.is_object() {
            extras = json!({});
        }
        let status = thread.projected_run_status(run).0;
        let active = matches!(status, "preparing" | "starting" | "running" | "waiting");
        let owes = status == "completed" && extras[run_id]["output"].is_null();
        if !active && !owes {
            anyhow::bail!("Run {run_id} is {status} and takes no result.");
        }
        if !extras[run_id].is_object() {
            extras[run_id] = json!({});
        }
        extras[run_id]["output"] = json!({
            "value": command["value"],
            "submittedAt": crate::auth_service::iso(crate::auth_service::now()),
        });
        extras
    };
    Ok(state
        .commit_receipted(
            Event::ThreadPatched {
                thread_id,
                patch: json!({"row": {"runExtras": extras}}),
            },
            Some(receipt.clone()),
        )
        .await?
        .id)
}

/// `link_request.record`, internal to the server: records or updates a card
/// in which an agent asked the user to link another machine, and wakes the
/// agent with how it ended (`dispatchLinkRequestRecord` in the reference).
async fn record_link_request<H: CommandHost>(
    state: Arc<H>,
    command: &Value,
    receipt: &CommandReceipt,
) -> anyhow::Result<u64> {
    let thread_id = command["threadId"].as_str().unwrap_or_default().to_owned();
    let run_id = command["runId"].as_str().unwrap_or_default().to_owned();
    let card_id = command["turnItemId"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    let pending = command["linkStatus"] == "pending";
    let (card, closed, wake_allowed, unsnooze) = {
        let store = state.store.read().await;
        let thread = store
            .threads
            .get(&thread_id)
            .ok_or_else(|| anyhow::anyhow!("thread not found"))?;
        let run = thread
            .runs
            .iter()
            .find(|run| run.id.to_string() == run_id)
            .ok_or_else(|| anyhow::anyhow!("Run {run_id} was not found."))?;
        let existing = thread
            .link_requests
            .iter()
            .find(|c| c["id"] == card_id.as_str());
        if existing.is_some_and(|c| c["runId"] != run_id.as_str()) {
            anyhow::bail!("Link request {card_id} belongs to another run.");
        }
        if existing.is_none() && run.status != "running" {
            anyhow::bail!("Run {run_id} is not active.");
        }
        // A request is answered once, and a retry finds its card as it was asked.
        let unchanged = existing.is_some_and(|c| c["linkStatus"] != "pending" || pending);
        let at = crate::thread_projection::iso(now());
        let card = if unchanged {
            None
        } else {
            let mut card = serde_json::Map::new();
            for key in [
                "threadId",
                "runId",
                "nodeId",
                "url",
                "reason",
                "environmentId",
                "label",
                "hint",
                "requestedAccess",
                "linkStatus",
                "linkedEnvironmentId",
                "linkedLabel",
                "linkedAccess",
                "failure",
            ] {
                if let Some(value) = command.get(key).filter(|v| !v.is_null()) {
                    card.insert(key.into(), value.clone());
                }
            }
            let mut card = Value::Object(card);
            card["id"] = json!(card_id);
            // An update keeps where the card was asked, even after a restart.
            match existing {
                Some(existing) => {
                    for key in ["nodeId", "providerThreadId", "providerTurnId", "startedAt"] {
                        card[key] = existing[key].clone();
                    }
                }
                None => {
                    let ids = thread.provider_run_ids(run);
                    card["providerThreadId"] =
                        json!(ids.as_ref().map(|ids| ids.provider_thread.clone()));
                    card["providerTurnId"] =
                        json!(ids.as_ref().map(|ids| ids.provider_turn.clone()));
                    if let Some(ids) = &ids {
                        card["nodeId"] = json!(ids.root_node);
                    }
                    card["startedAt"] = json!(at);
                }
            }
            // Where the card sits among its run's items: after those it had
            // when it was asked, which an answer keeps.
            card[crate::thread_projection::LINK_CARD_POSITION] = match existing {
                Some(existing) => existing[crate::thread_projection::LINK_CARD_POSITION].clone(),
                None => {
                    let index = thread.runs.iter().position(|r| r.id == run.id).unwrap_or(0);
                    json!(thread
                        .provider_records()
                        .items
                        .iter()
                        .filter(|(i, _)| *i == index)
                        .count())
                }
            };
            card["nativeItemRef"] = Value::Null;
            card["parentItemId"] = Value::Null;
            card["status"] = json!(match command["linkStatus"].as_str() {
                Some("pending") => "waiting",
                Some("linked") => "completed",
                Some("failed") => "failed",
                _ => "cancelled",
            });
            card["title"] = command["label"]
                .as_str()
                .or(command["url"].as_str())
                .map_or(json!("Link an environment"), |t| json!(t));
            card["completedAt"] = if pending { Value::Null } else { json!(at) };
            card["updatedAt"] = json!(at);
            card["type"] = json!("link_request");
            Some(card)
        };
        // The link answers older cards that asked for the same machine and
        // access; a card still being answered stays open for its own answer.
        let answering: Vec<&str> = command["answeringTurnItemIds"]
            .as_array()
            .map(|ids| ids.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        let position = |id: &str| thread.link_requests.iter().position(|c| c["id"] == id);
        let own = position(&card_id).unwrap_or(thread.link_requests.len());
        let closed: Vec<Value> = match &card {
            Some(card) if command["linkStatus"] == "linked" => thread
                .link_requests
                .iter()
                .enumerate()
                .filter(|(index, older)| {
                    *index < own
                        && older["linkStatus"] == "pending"
                        && !answering.contains(&older["id"].as_str().unwrap_or_default())
                        && asked_for_linked_machine(older, card)
                })
                .map(|(_, older)| {
                    let mut older = older.clone();
                    older["status"] = json!("cancelled");
                    older["linkStatus"] = json!("cancelled");
                    older["completedAt"] = json!(at);
                    older["updatedAt"] = json!(at);
                    older
                })
                .collect(),
            _ => Vec::new(),
        };
        let deleted = thread.stored_row()["deletedAt"].is_string();
        // A link wakes a snoozed thread, as the reference's `thread.unsnoozed`.
        let unsnooze = card.is_some()
            && command["linkStatus"] == "linked"
            && !thread.stored_row()["snoozedUntil"].is_null();
        (
            card,
            closed,
            !unchanged && !thread.archived && !deleted,
            unsnooze,
        )
    };
    if unsnooze {
        let at = json!(crate::auth_service::iso(crate::auth_service::now()));
        state
            .commit(Event::ThreadPatched {
                thread_id: thread_id.clone(),
                patch: json!({
                    "snoozed_until": null,
                    "row": {"updatedAt": at, "snoozedUntil": null, "snoozedAt": null},
                }),
            })
            .await?;
    }
    let mut seq = match card {
        Some(card) => {
            state
                .commit_receipted(
                    Event::LinkRequestRecorded {
                        thread_id: thread_id.clone(),
                        card,
                    },
                    Some(receipt.clone()),
                )
                .await?
                .id
        }
        None => {
            state
                .commit_receipted(
                    Event::CommandDispatched {
                        command_id: receipt.command_id.clone(),
                        command_type: "link_request.record".into(),
                        thread_id: Some(thread_id.clone()),
                        payload: command.clone(),
                    },
                    Some(receipt.clone()),
                )
                .await?
                .id
        }
    };
    for older in closed {
        seq = state
            .commit(Event::LinkRequestRecorded {
                thread_id: thread_id.clone(),
                card: older,
            })
            .await?
            .id;
    }
    // The agent asked without waiting, so the answer reaches it as a
    // notification: it starts a turn, or follows the one running.
    let wake = &command["wake"];
    if wake.is_object() && wake_allowed {
        let queued = state
            .store
            .read()
            .await
            .threads
            .get(&thread_id)
            .is_some_and(|thread| thread.runs.iter().any(|run| run.status == "running"));
        seq = start_run(
            state.clone(),
            receipt,
            &thread_id,
            wake["text"].as_str().unwrap_or_default().to_owned(),
            &wake["messageId"],
            queued,
            None,
            Some("server".into()),
            None,
            false,
            Some(wake["notification"].clone()),
            None,
            false,
            None,
            false,
        )
        .await?;
    }
    Ok(seq)
}

#[cfg(test)]
mod tests {
    use super::provider_instance_enabled;
    use serde_json::json;

    #[test]
    fn thread_group_icons_round_trip_and_icon_only_edits_are_not_noops() {
        let original = json!({"id": "g", "name": "Work"});
        for icon in [
            json!({"kind":"emoji", "emoji":"👩‍🔧"}),
            json!({"kind":"lucide", "name":"git-pull-request", "color":"violet"}),
            json!({"kind":"monogram", "text":"a\u{301}字", "color":"sky"}),
        ] {
            let mut group = original.clone();
            group["icon"] = icon;
            let mut input = group.clone();
            input["icon"]["extra"] = json!("unexpected");
            let decoded = super::validate_thread_group(&input).unwrap();
            assert_eq!(decoded, group);
            assert!(super::same_thread_group(Some(&decoded), Some(&group)));
            assert!(!super::same_thread_group(Some(&decoded), Some(&original)));
            assert!(!super::same_thread_group(Some(&original), Some(&decoded)));
            assert!(super::matches_expected_group(
                Some(&original),
                Some(&decoded)
            ));
            assert!(!super::matches_expected_group(None, Some(&decoded)));
            group["name"] = json!("Renamed");
            assert!(!super::matches_expected_group(Some(&group), Some(&decoded)));
        }
    }

    #[test]
    fn thread_group_rejects_malformed_icons_before_projecting_them() {
        for icon in [
            json!(null),
            json!({"kind":"emoji", "emoji":"   "}),
            json!({"kind":"emoji", "emoji":"🚀".repeat(17)}),
            json!({"kind":"lucide", "name":"git--branch", "color":"blue"}),
            json!({"kind":"lucide", "name":"bug", "color":"unknown"}),
            json!({"kind":"monogram", "text":"ABC", "color":"red"}),
            json!({"kind":"monogram", "text":"?", "color":"green"}),
            json!({"kind":"url", "url":"file:///unexpected"}),
        ] {
            let error = super::validate_thread_group_at(
                &json!({"id":"g", "name":"Work", "icon":icon}),
                Some("group"),
            )
            .unwrap_err();
            assert!(error.contains(r#"["group"]["icon"]"#), "{error}");
        }
    }

    #[test]
    fn provider_instances_are_enabled_as_the_reference_resolves_them() {
        let settings = json!({
            "providerInstances": {
                "codex": {"driver": "codex"},
                "work": {"driver": "codex", "enabled": false},
                "nested": {"driver": "claudeAgent", "config": {"enabled": false}},
                "cursor": {"driver": "cursor"},
                "cursorOn": {"driver": "cursor", "enabled": true}
            },
            "projectSettingsOverrides": {
                "p2": {"providerInstances": {"codex": {"enabled": false}, "work": {"enabled": true}}}
            }
        });
        let enabled =
            |project: &str, instance: &str| provider_instance_enabled(&settings, project, instance);
        assert!(enabled("p1", "codex"));
        assert!(!enabled("p1", "work"));
        assert!(!enabled("p1", "nested"));
        assert!(!enabled("p1", "cursor"));
        assert!(enabled("p1", "cursorOn"));
        // Unconfigured: only the built-in defaults.
        assert!(enabled("p1", "claudeAgent"));
        assert!(!enabled("p1", "parity-absent"));
        // A project's override wins.
        assert!(!enabled("p2", "codex"));
        assert!(enabled("p2", "work"));
    }
}

#[cfg(test)]
mod detach_tests {
    use super::*;

    #[test]
    fn thread_changes_detach_the_session_as_the_reference_does() {
        let codex =
            json!({"modelSelection": {"instanceId": "codex", "model": "m"}, "worktreePath": null});
        let claude = json!({"modelSelection": {"instanceId": "claudeAgent", "model": "m"}, "worktreePath": null});
        assert_eq!(
            detach_reason("thread.archive", &json!({}), &codex),
            Some("Thread archived.")
        );
        assert_eq!(
            detach_reason("thread.settle", &json!({}), &codex),
            Some("Thread settled.")
        );
        // Codex switches runtime mode in its session; Claude cannot.
        let mode = json!({"runtimeMode": "approval-required"});
        assert_eq!(
            detach_reason("thread.runtime-mode.set", &mode, &codex),
            None
        );
        assert_eq!(
            detach_reason("thread.runtime-mode.set", &mode, &claude),
            Some("Runtime mode changed.")
        );
        // Only a new provider instance releases the session.
        let same = json!({"modelSelection": {"instanceId": "codex", "model": "other"}});
        let other = json!({"modelSelection": {"instanceId": "claudeAgent", "model": "m"}});
        assert_eq!(
            detach_reason("thread.model-selection.set", &same, &codex),
            None
        );
        assert_eq!(
            detach_reason("thread.model-selection.set", &other, &codex),
            Some(PROVIDER_CHANGED)
        );
        // A new workspace does; a title change does not.
        assert_eq!(
            detach_reason(
                "thread.metadata.update",
                &json!({"worktreePath": "/w"}),
                &codex
            ),
            Some("Workspace changed.")
        );
        assert_eq!(
            detach_reason("thread.metadata.update", &json!({"title": "T"}), &codex),
            None
        );
    }
}

#[cfg(test)]
mod queue_race_tests {
    use super::*;

    /// A command host whose started runs record their launch and do nothing
    /// else: a run's end is committed by the test.
    struct Host {
        control: crate::control_state::ControlState,
        lock: Mutex<()>,
        cancellations: Mutex<HashMap<Uuid, oneshot::Sender<()>>>,
        workspace: crate::workspace::RemoteWorkspace,
        launched: std::sync::Mutex<Vec<Uuid>>,
    }

    impl std::ops::Deref for Host {
        type Target = crate::control_state::ControlState;
        fn deref(&self) -> &Self::Target {
            &self.control
        }
    }

    impl CommandHost for Host {
        fn mutation_lock(&self) -> &Mutex<()> {
            &self.lock
        }
        fn policy_summary(&self) -> Option<&Value> {
            None
        }
        fn runtime_denial(&self, _: &str) -> Option<String> {
            None
        }
        fn provider_denial(&self, _: &str) -> Option<String> {
            None
        }
        fn effective_settings(&self) -> anyhow::Result<Value> {
            Ok(json!({}))
        }
        fn workspace(&self) -> &dyn crate::workspace::Workspace {
            &self.workspace
        }
        fn cancellations(&self) -> &Mutex<HashMap<Uuid, oneshot::Sender<()>>> {
            &self.cancellations
        }
        fn launch_run(self: Arc<Self>, run: Run, _: String, _: String, _: oneshot::Receiver<()>) {
            self.launched.lock().unwrap().push(run.id);
        }
        fn close_guest_thread(&self, _: &str) -> Result<(), String> {
            Ok(())
        }
        fn resolve_guest_message(&self, _: &str, _: &str, _: &str) -> Result<(), String> {
            Ok(())
        }
    }

    fn host() -> Arc<Host> {
        let documents = Arc::new(crate::persistence::MemoryStore::new());
        let dir = std::path::Path::new("/state");
        let auth = crate::auth_service::AuthService::with_bootstrap("secret")
            .open_in(documents.clone(), dir)
            .unwrap();
        let control = crate::control_state::ControlState::open(
            auth,
            documents,
            Box::new(crate::event_log::MemoryLog::default()),
            dir,
        )
        .unwrap();
        Arc::new(Host {
            control,
            lock: Default::default(),
            cancellations: Default::default(),
            workspace: Default::default(),
            launched: Default::default(),
        })
    }

    async fn dispatch(host: &Arc<Host>, command: Value) {
        if let Err(error) = dispatch_orchestration_command(host.clone(), command.clone()).await {
            panic!("{} failed: {error}", command["type"]);
        }
    }

    fn statuses(host: &Host, thread: &str) -> Vec<String> {
        host.store_now().threads[thread]
            .runs
            .iter()
            .map(|run| run.status.clone())
            .collect()
    }

    #[tokio::test]
    async fn queued_logout_edits_pin_inherited_attachments_and_replay_an_accepted_receipt() {
        let host = host();
        let folder = tempfile::tempdir().unwrap();
        host.commit(Event::ProjectCreated(crate::store::Project {
            id: "p".into(),
            name: "Test".into(),
            path: folder.path().display().to_string(),
            created_at: 1,
        }))
        .await
        .unwrap();
        let method = "orchestration.dispatchCommand";
        let mut principal: crate::auth_service::Session = serde_json::from_value(json!({
            "id":"s","permissions":["orchestration:operate"],"method":"bearer-access-token",
            "expires":i64::MAX,"owner":false,
        }))
        .unwrap();
        dispatch(&host, json!({"type":"thread.create","commandId":"create","projectId":"p",
            "threadId":"t","title":"Test","modelSelection":{"instanceId":"codex","model":"fixture"},
            "runtimeMode":"full-access","interactionMode":"default","createdBy":"user","creationSource":"web"})).await;
        for (message, mode) in [
            ("first", "start_immediately"),
            ("second", "queue_after_active"),
        ] {
            dispatch(
                &host,
                json!({"type":"message.dispatch","commandId":message,"threadId":"t",
                "messageId":message,"text":"Question","attachments":[],
                "createdBy":"user","creationSource":"web","dispatchMode":{"type":mode}}),
            )
            .await;
        }
        let run_id = host.store_now().threads["t"]
            .runs
            .iter()
            .find(|r| r.status == "queued")
            .unwrap()
            .wire_id();
        let command = json!({"type":"queued-run.edit","threadId":"t","commandId":"edit","runId":run_id,"text":" /Logout "});
        let checked =
            |principal| crate::dispatch::check_with_state(&host, principal, method, &command);
        let Err(crate::rpc_protocol::Reply::Failure(failure)) = checked(&principal).await else {
            panic!("editing a message without attachments must require provider management");
        };
        assert_eq!(failure["error"]["requiredPermission"], "providers:manage");
        let files = json!([{"id":"file","name":"note.txt","kind":"file"}]);
        let set_files = |id: &str, files: Value| {
            json!({"type":"queued-run.edit","threadId":"t",
            "commandId":id,"runId":run_id,"text":"Question","attachments":files})
        };
        dispatch(&host, set_files("add", files.clone())).await;
        let guarded = checked(&principal).await.unwrap().unwrap();
        assert_eq!(guarded["attachments"], files);
        dispatch(&host, set_files("remove", json!([]))).await;
        assert!(checked(&principal).await.is_err());
        dispatch(&host, guarded).await;
        assert_eq!(
            host.store_now().threads["t"]
                .messages
                .iter()
                .find(|m| m.id == "second")
                .unwrap()
                .wire
                .as_ref()
                .unwrap()["attachments"],
            files
        );
        dispatch(&host, set_files("remove-again", json!([]))).await;
        assert!(checked(&principal).await.unwrap().is_none());
        principal.permissions.push("providers:manage".into());
        let mut other = command;
        other["commandId"] = json!("other");
        assert!(
            crate::dispatch::check_with_state(&host, &principal, method, &other)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn automatic_settlement_preserves_a_new_pin_and_manual_reopening() {
        let host = host();
        dispatch(&host, json!({"type":"thread.create","commandId":"create","projectId":"p",
            "threadId":"t","title":"Test","modelSelection":{"instanceId":"codex","model":"fixture"},
            "runtimeMode":"full-access","interactionMode":"default","createdBy":"user","creationSource":"web"})).await;
        let snapshot = || host.store_now().threads["t"].shell()["updatedAt"].clone();
        let auto = |id: &str, at: Value| json!({"type":"thread.auto-settle","commandId":id,"threadId":"t","snapshotAt":at});
        assert!(dispatch_orchestration_command(
            host.clone(),
            auto("old", json!("2000-01-01T00:00:00Z"))
        )
        .await
        .is_err());
        dispatch(&host, auto("first", snapshot())).await;
        assert!(host.store_now().threads["t"].settled);
        dispatch(
            &host,
            json!({"type":"thread.unsettle","commandId":"manual","threadId":"t","reason":"user"}),
        )
        .await;
        assert!(
            dispatch_orchestration_command(host.clone(), auto("again", snapshot()))
                .await
                .is_err()
        );
        dispatch(
            &host,
            json!({"type":"thread.pin","commandId":"pin","threadId":"t"}),
        )
        .await;
        assert!(
            dispatch_orchestration_command(host.clone(), auto("pinned", snapshot()))
                .await
                .is_err()
        );
        assert!(host.store_now().threads["t"].pinned);
    }

    /// A message queued behind a live run whose end came before the queued
    /// run was recorded (so that end found nothing to start) still starts:
    /// a delegated task's delivery queued while its parent's turn ended
    /// otherwise stayed queued for good.
    #[tokio::test]
    async fn a_run_queued_as_the_active_one_ended_still_starts() {
        let host = host();
        let folder = tempfile::tempdir().unwrap();
        host.commit(Event::ProjectCreated(crate::store::Project {
            id: "project:q".into(),
            name: "Q".into(),
            path: folder.path().display().to_string(),
            created_at: 1,
        }))
        .await
        .unwrap();
        dispatch(
            &host,
            json!({"type": "thread.create", "commandId": "c:create", "threadId": "thread:q",
                "projectId": "project:q", "title": "Q",
                "modelSelection": {"instanceId": "codex", "model": "fixture"},
                "runtimeMode": "full-access", "interactionMode": "default", "branch": null,
                "worktreePath": null, "createdBy": "user", "creationSource": "web"}),
        )
        .await;
        dispatch(
            &host,
            json!({"type": "message.dispatch", "commandId": "c:first", "threadId": "thread:q",
                "messageId": "message:first", "text": "First", "attachments": [],
                "createdBy": "user", "creationSource": "web",
                "dispatchMode": {"type": "start_immediately"}}),
        )
        .await;
        assert_eq!(host.launched.lock().unwrap().len(), 1);
        let first = host.store_now().threads["thread:q"].runs[0].id;
        // The delivery chose to queue while the first run was live; that run
        // then ended, and its end found nothing queued.
        host.commit(Event::RunFinished {
            run_id: first,
            thread_id: "thread:q".into(),
            status: "completed".into(),
            error: None,
        })
        .await
        .unwrap();
        let receipt = CommandReceipt {
            command_id: "c:delivery".into(),
            thread_id: "thread:q".into(),
            command_type: "message.dispatch".into(),
        };
        start_run(
            host.clone(),
            &receipt,
            "thread:q",
            "Background task completed.".into(),
            &json!("message:delivery"),
            true,
            None,
            Some("server".into()),
            None,
            false,
            None,
            None,
            false,
            None,
            false,
        )
        .await
        .unwrap();
        // The queued run started rather than waiting for a run end that
        // already happened.
        assert_eq!(host.launched.lock().unwrap().len(), 2);
        assert_ne!(statuses(&host, "thread:q")[1], "queued");
    }

    #[tokio::test]
    async fn force_stop_cancels_preparing_run_settles_bg_work_and_scopes_detach() {
        let host = host();
        let folder = tempfile::tempdir().unwrap();
        host.commit(Event::ProjectCreated(crate::store::Project {
            id: "project:fs".into(),
            name: "FS".into(),
            path: folder.path().display().to_string(),
            created_at: 1,
        }))
        .await
        .unwrap();
        dispatch(
            &host,
            json!({"type": "thread.create", "commandId": "c:fs:create", "threadId": "thread:fs",
                "projectId": "project:fs", "title": "FS",
                "modelSelection": {"instanceId": "codex", "model": "fixture"},
                "runtimeMode": "full-access", "interactionMode": "default", "branch": null,
                "worktreePath": null, "createdBy": "user", "creationSource": "web"}),
        )
        .await;
        // 1. A deferred ("preparing") run must be cancelled by force_stop_thread so
        // `prepared-run.release` cannot launch it afterwards.
        dispatch(
            &host,
            json!({"type": "message.dispatch", "commandId": "c:fs:prep", "threadId": "thread:fs",
                "messageId": "message:prep", "text": "Prepare", "attachments": [],
                "createdBy": "user", "creationSource": "web",
                "dispatchMode": {"type": "defer_start"}}),
        )
        .await;
        assert_eq!(statuses(&host, "thread:fs"), vec!["preparing"]);
        let prep_wire_id = host.store_now().threads["thread:fs"].runs[0].wire_id();
        let stopped = force_stop_thread(&host, "thread:fs", Some(&prep_wire_id))
            .await
            .unwrap();
        assert_eq!(stopped["outcome"], "released");
        assert_eq!(statuses(&host, "thread:fs"), vec!["cancelled"]);
        let release_err = super::dispatch_command(
            host.clone(),
            json!({"type": "prepared-run.release", "commandId": "c:fs:rel", "threadId": "thread:fs",
                "runId": prep_wire_id}),
            None,
        )
        .await;
        assert!(
            release_err.is_err(),
            "prepared-run.release must refuse a force-stopped preparing run"
        );

        // 2. Force stop clears pending background work on the provider thread.
        dispatch(
            &host,
            json!({"type": "message.dispatch", "commandId": "c:fs:run2", "threadId": "thread:fs",
                "messageId": "message:run2", "text": "Run 2", "attachments": [],
                "createdBy": "user", "creationSource": "web",
                "dispatchMode": {"type": "start_immediately"}}),
        )
        .await;
        let run2_id = host.store_now().threads["thread:fs"].runs[1].id;
        let run2_wire = host.store_now().threads["thread:fs"].runs[1].wire_id();
        {
            let mut store = host.store.write().await;
            let thread = store.threads.get_mut("thread:fs").unwrap();
            thread.provider.thread = Some(crate::provider_state::ThreadRecord {
                stored_id: None,
                first_run: run2_id,
                driver: "claudeAgent".into(),
                native_id: Some("native-1".into()),
                status: "active",
                created_at: 1,
                updated_at: 1,
                conversation_head: None,
                background_tasks: vec![(
                    json!({"taskId": "bg-1", "kind": "background_task", "runId": run2_wire}),
                    run2_id,
                )],
                opencode2: None,
                native_title: None,
                attachment_budget: None,
                delivered_instructions: None,
                native_updated_at: None,
                context_usage: None,
            });
        }
        force_stop_thread(&host, "thread:fs", Some(&run2_wire))
            .await
            .unwrap();
        assert!(
            host.store_now().threads["thread:fs"]
                .provider
                .thread
                .as_ref()
                .unwrap()
                .background_tasks
                .is_empty(),
            "force_stop_thread must settle pending background tasks"
        );

        // 3. Scoped detach for an earlier run must never cancel a newer running run.
        host.commit(Event::RunFinished {
            run_id: run2_id,
            thread_id: "thread:fs".into(),
            status: "cancelled".into(),
            error: None,
        })
        .await
        .unwrap();
        dispatch(
            &host,
            json!({"type": "message.dispatch", "commandId": "c:fs:run3", "threadId": "thread:fs",
                "messageId": "message:run3", "text": "Newer", "attachments": [],
                "createdBy": "user", "creationSource": "web",
                "dispatchMode": {"type": "start_immediately"}}),
        )
        .await;
        let newer_id = host.store_now().threads["thread:fs"].runs[2].id;
        let (tx_newer, mut rx_newer) = tokio::sync::oneshot::channel();
        {
            let mut store = host.store.write().await;
            store
                .threads
                .get_mut("thread:fs")
                .unwrap()
                .provider
                .session_detached_at = None;
        }
        host.cancellations().lock().await.insert(newer_id, tx_newer);
        let allowed: std::collections::HashSet<Uuid> = [run2_id].into_iter().collect();
        detach_session_scoped(&host, "thread:fs", FORCE_STOP_REASON, false, Some(&allowed))
            .await
            .unwrap();
        assert!(
            rx_newer.try_recv().is_err(),
            "scoped detach must not cancel a newer run outside allowed_runs"
        );
    }
}

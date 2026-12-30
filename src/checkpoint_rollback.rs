//! A rollback's file restore (the reference's `CheckpointRollbackService` for the thread's own
//! folder): after `checkpoint.rollback` is dispatched, the thread's worktree goes back to the
//! checkpoint. A failed attempt is tried again (5 attempts, 100 ms doubling between them, as
//! the reference's effect worker does); the last failure is recorded on the thread
//! (`checkpoint.rollback.fail`) with the message a client shows.
use crate::orchestration::{CheckpointRestore, CommandHost};
use crate::server::AppState;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

/// `ROLLBACK_FAILED_MESSAGE`.
const ROLLBACK_FAILED_MESSAGE: &str = "The provider could not roll back this conversation. Try again; if it keeps failing, check the provider and server logs.";
/// `maxAttempts` of the reference's effect worker.
const ATTEMPTS: u32 = 5;

pub(crate) async fn execute(state: Arc<AppState>, effect: CheckpointRestore) {
    // The provider's conversation first, then the files (the reference's order).
    let rewound = match rewind_provider(&state, &effect).await {
        Ok(rewound) => rewound,
        Err(error) => {
            tracing::warn!(thread = %effect.thread_id, %error, "provider conversation rollback failed");
            fail(&state, &effect, ROLLBACK_FAILED_MESSAGE.to_owned()).await;
            return;
        }
    };
    let mut unrestorable = Vec::new();
    if let Some(cwd) = &effect.cwd {
        match restore_files(&state, &effect, cwd).await {
            Some(left) => unrestorable = left,
            None => return,
        }
    }
    // The rewind's records (the reference's final write): first the repositories it left as
    // they were, then the runs after the target and the checkpoints taken after it.
    if !unrestorable.is_empty() {
        let _ = state
            .commit(crate::Event::ThreadPatched {
                thread_id: effect.thread_id.clone(),
                patch: json!({"row": {"rollbackUnrestored": {
                    "requestId": effect.request_id,
                    "repositories": unrestorable,
                }}}),
            })
            .await;
    }
    let _ = state
        .commit(crate::Event::ConversationRolledBack {
            thread_id: effect.thread_id.clone(),
            target: effect.target,
            at: crate::now(),
            native_thread: rewound.native_thread,
            provider_head: rewound.head.map(|head| crate::ProviderHead { head }),
        })
        .await;
}

/// The provider turns the rollback drops: those of the runs after the target that ended on the
/// thread's current provider thread with a native turn of their own.
fn turns_to_drop(thread: &crate::Thread, target: u64, native_thread: &str) -> u32 {
    thread
        .runs
        .iter()
        .enumerate()
        .filter(|(index, run)| {
            *index as u64 + 1 > target
                && matches!(
                    run.status.as_str(),
                    "completed" | "interrupted" | "failed" | "cancelled"
                )
        })
        .filter(|(_, run)| {
            thread.provider.runs.get(&run.id).is_some_and(|record| {
                record.native_turn_id.is_some()
                    && record
                        .native_thread_id
                        .as_deref()
                        .is_none_or(|id| id == native_thread)
            })
        })
        .count() as u32
}

/// The native turn id of the target run on the thread's current Codex thread (`keptNativeTurnId`).
fn codex_target_turn_id(
    thread: &crate::Thread,
    target: u64,
    native_thread: &str,
) -> Option<String> {
    let run = thread
        .runs
        .get(usize::try_from(target).ok()?.checked_sub(1)?)?;
    let record = thread.provider.runs.get(&run.id)?;
    if record
        .native_thread_id
        .as_deref()
        .is_some_and(|id| id != native_thread)
    {
        return None;
    }
    record
        .native_turn_ref
        .as_ref()
        .and_then(|reference| reference["nativeId"].as_str())
        .or(record.native_turn_id.as_deref())
        .map(str::to_owned)
}

/// The native turn ids of the rolled-back Codex turns (`nativeTurnIds`).
fn codex_later_turn_ids(
    thread: &crate::Thread,
    target: u64,
    native_thread: &str,
) -> Vec<Option<String>> {
    thread
        .runs
        .iter()
        .enumerate()
        .filter(|(index, run)| {
            *index as u64 + 1 > target
                && matches!(
                    run.status.as_str(),
                    "completed" | "interrupted" | "failed" | "cancelled"
                )
        })
        .filter_map(|(_, run)| thread.provider.runs.get(&run.id))
        .filter(|record| {
            record
                .native_thread_id
                .as_deref()
                .is_none_or(|id| id == native_thread)
        })
        .filter_map(|record| {
            record
                .native_turn_ref
                .as_ref()
                .and_then(|reference| reference["nativeId"].as_str())
                .or(record.native_turn_id.as_deref())
                .map(|id| Some(id.to_owned()))
        })
        .collect()
}

/// The native turn an OpenCode conversation is cut before (`openCodeBoundaryAfterProviderTurn`):
/// the first run after the target, on the thread's current native session, whose turn has a
/// native ref.
fn opencode_boundary(thread: &crate::Thread, target: u64, native_thread: &str) -> Option<String> {
    thread
        .runs
        .iter()
        .enumerate()
        .filter(|(index, _)| *index as u64 + 1 > target)
        .filter_map(|(_, run)| thread.provider.runs.get(&run.id))
        .filter(|record| {
            record
                .native_thread_id
                .as_deref()
                .is_none_or(|id| id == native_thread)
        })
        .find_map(|record| {
            record
                .native_turn_ref
                .as_ref()
                .and_then(|reference| reference["nativeId"].as_str())
                .map(str::to_owned)
        })
}

/// The native refs of the turns after the target on the thread's current native session, in
/// order (OpenCode 2's `boundaryAfter` reads them): `None` for a turn without one.
fn later_turn_refs(
    thread: &crate::Thread,
    target: u64,
    native_thread: &str,
) -> Vec<Option<String>> {
    thread
        .runs
        .iter()
        .enumerate()
        .filter(|(index, _)| *index as u64 + 1 > target)
        .filter_map(|(_, run)| thread.provider.runs.get(&run.id))
        .filter(|record| {
            record
                .native_thread_id
                .as_deref()
                .is_none_or(|id| id == native_thread)
        })
        .map(|record| {
            record
                .native_turn_ref
                .as_ref()
                .and_then(|reference| reference["nativeId"].as_str())
                .map(str::to_owned)
        })
        .collect()
}

/// The entry a Pi session is forked before (`piForkBoundary`): the first run after the target
/// whose provider turn has a native ref. Only the common case is ported: that ref is the prompt's
/// entry (strong), and that turn and the target ran in the thread's current session file. A
/// rollback that would switch session files, or find an uncaptured prompt in the session's tree,
/// fails instead of rewinding part of the conversation.
fn pi_boundary(
    thread: &crate::Thread,
    target: u64,
    current_file: &str,
    is_intermediate_baseline: bool,
) -> Result<Option<String>, String> {
    let file_of = |index: usize| {
        thread
            .runs
            .get(index)
            .and_then(|run| thread.provider.runs.get(&run.id))
            .and_then(|record| record.native_thread_id.clone())
    };
    let later = thread
        .runs
        .iter()
        .enumerate()
        .filter(|(index, _)| *index as u64 + 1 > target)
        .find_map(|(index, run)| {
            let record = thread.provider.runs.get(&run.id)?;
            let reference = record.native_turn_ref.as_ref().filter(|r| !r.is_null())?;
            Some((index, reference.clone()))
        });
    let Some((index, reference)) = later else {
        return Ok(None);
    };
    let unsupported = |what: &str| {
        Err(format!(
            "Rolling back this Pi conversation needs {what}, which is not supported yet."
        ))
    };
    let (Some(entry), true) = (
        reference["nativeId"].as_str(),
        reference["strength"] == "strong",
    ) else {
        return unsupported("its session tree read for an uncaptured prompt");
    };
    let target_file = if is_intermediate_baseline {
        None
    } else {
        usize::try_from(target)
            .ok()
            .and_then(|target| target.checked_sub(1))
            .and_then(file_of)
    };
    if file_of(index).is_some_and(|file| file != current_file)
        || target_file.is_some_and(|file| file != current_file)
    {
        return unsupported("a switch to an earlier session file");
    }
    Ok(Some(entry.to_owned()))
}

/// The native ref of the target run's provider turn: the conversation's head after the rewind.
fn target_turn_ref(thread: &crate::Thread, target: u64) -> Option<String> {
    let run = thread
        .runs
        .get(usize::try_from(target).ok()?.checked_sub(1)?)?;
    thread
        .provider
        .runs
        .get(&run.id)?
        .native_turn_ref
        .as_ref()?["nativeId"]
        .as_str()
        .map(str::to_owned)
}

/// Whether any run after the target ended: the rollback has turns to drop (`runsToRollback`).
fn runs_to_roll_back(thread: &crate::Thread, target: u64) -> bool {
    thread.runs.iter().enumerate().any(|(index, run)| {
        index as u64 + 1 > target
            && matches!(
                run.status.as_str(),
                "completed" | "interrupted" | "failed" | "cancelled"
            )
    })
}

/// Rewinds the provider's own conversation to the target (`session.rollbackThread`), tried
/// [`ATTEMPTS`] times: Codex reverts its thread's dropped turns, and OpenCode 1.x forks its
/// session before them. Nothing is sent when no turn goes. Returns the native thread the
/// conversation goes on in, when the rewind moved it.
async fn rewind_provider(
    state: &Arc<AppState>,
    effect: &CheckpointRestore,
) -> Result<crate::workspace::ProviderRewound, String> {
    let settings = state.settings.internal().map_err(|e| e.to_string())?;
    let mcp_tools = state.settings.mcp_tools_settings().map_err(|error| {
        tracing::warn!(%error, "could not read MCP tools for a rollback");
        error.to_string()
    });
    let (spec, rewind) = {
        let store = state.store.read().await;
        let Some(thread) = store.threads.get(&effect.thread_id) else {
            return Ok(crate::workspace::ProviderRewound::default());
        };
        let holds = |name: &str, transport: &serde_json::Value| {
            state.mcp_gateway.holds_token(name, transport)
        };
        let mcp = mcp_tools
            .as_ref()
            .ok()
            .map(|tools| crate::provider_state::ProviderMcpRoute {
                tools,
                holds_token: &holds,
            });
        let Ok(Some((provider, env))) = crate::provider_state::thread_provider_turn_with_mcp(
            &settings,
            &crate::model_manifest::BUNDLED,
            &store,
            &effect.thread_id,
            &state.oauth,
            state.mcp_endpoint.get().map(String::as_str),
            mcp,
        ) else {
            return Ok(crate::workspace::ProviderRewound::default());
        };
        let native = provider.resume.clone().unwrap_or_default();
        // Intermediate baselines (`baseline: true && turn_count > 0`) target the
        // start of the active provider thread (`type: "thread_start"`, `appRunOrdinal: 0`).
        let is_intermediate_baseline = thread
            .checkpoints
            .iter()
            .find(|checkpoint| checkpoint.turn_count == effect.target)
            .is_some_and(|checkpoint| checkpoint.baseline && checkpoint.turn_count > 0);
        let rewind = match provider.driver.as_str() {
            crate::workspace::provider::CODEX => crate::workspace::ProviderRewind {
                turns: turns_to_drop(thread, effect.target, &native),
                target_ref: if is_intermediate_baseline {
                    None
                } else {
                    codex_target_turn_id(thread, effect.target, &native)
                },
                later: codex_later_turn_ids(thread, effect.target, &native),
                ..Default::default()
            },
            crate::workspace::provider::COPILOT if runs_to_roll_back(thread, effect.target) => {
                crate::workspace::ProviderRewind {
                    turns: turns_to_drop(thread, effect.target, &native),
                    later: later_turn_refs(thread, effect.target, &native),
                    ..Default::default()
                }
            }
            crate::workspace::provider::OPENCODE if runs_to_roll_back(thread, effect.target) => {
                crate::workspace::ProviderRewind {
                    // The turns to drop: something to send.
                    turns: 1,
                    boundary: opencode_boundary(thread, effect.target, &native),
                    thread_start: effect.target == 0 || is_intermediate_baseline,
                    target_ref: if is_intermediate_baseline {
                        None
                    } else {
                        target_turn_ref(thread, effect.target)
                    },
                    later: later_turn_refs(thread, effect.target, &native),
                }
            }
            // Claude: from a turn on (the thread's start, a new session, is not ported yet).
            crate::workspace::provider::CLAUDE_AGENT
                if effect.target > 0
                    && !is_intermediate_baseline
                    && runs_to_roll_back(thread, effect.target) =>
            {
                crate::workspace::ProviderRewind {
                    turns: 1,
                    target_ref: target_turn_ref(thread, effect.target),
                    ..Default::default()
                }
            }
            crate::workspace::provider::PI if runs_to_roll_back(thread, effect.target) => {
                match pi_boundary(thread, effect.target, &native, is_intermediate_baseline)? {
                    Some(entry) => crate::workspace::ProviderRewind {
                        turns: 1,
                        boundary: Some(entry),
                        thread_start: is_intermediate_baseline,
                        ..Default::default()
                    },
                    // No later turn names where the session goes on: nothing to fork.
                    None => return Ok(crate::workspace::ProviderRewound::default()),
                }
            }
            _ => return Ok(crate::workspace::ProviderRewound::default()),
        };
        let env_remove = if state.settings.policy.summary().is_some() {
            vec!["T3CODE_CODEX_LAUNCH_ARGS".into()]
        } else {
            vec![]
        };
        let spec = crate::workspace::TurnSpec {
            cwd: thread.cwd.clone(),
            env,
            env_remove,
            provider: Some(provider),
            ..Default::default()
        };
        (spec, rewind)
    };
    if rewind.turns == 0 {
        return Ok(crate::workspace::ProviderRewound::default());
    }
    let mut last = String::new();
    for attempt in 0..ATTEMPTS {
        if attempt > 0 {
            tokio::time::sleep(Duration::from_millis(100 << (attempt - 1))).await;
        }
        match CommandHost::workspace(&**state)
            .rollback_provider_thread(spec.clone(), rewind.clone())
            .await
        {
            Ok(rewound) => return Ok(rewound),
            Err(error) => last = error,
        }
    }
    Err(last)
}

/// Records the rollback's failure on the thread (`checkpoint.rollback.fail`).
async fn fail(state: &Arc<AppState>, effect: &CheckpointRestore, message: String) {
    let _ = crate::orchestration::dispatch_orchestration_command(
        state.clone(),
        json!({
            "type": "checkpoint.rollback.fail",
            "commandId": format!("{}:rollback-failed", effect.request_id),
            "threadId": effect.thread_id,
            "requestId": effect.request_id,
            "message": message,
        }),
    )
    .await;
}

/// A folder a rollback restores: to `tree`, leaving out the repositories at `nested`.
struct Target {
    cwd: String,
    tree: String,
    nested: Vec<String>,
}

/// What the rollback restores: the thread's folder, then, for a thread in a task folder, each
/// repository it checkpoints that has a checkpoint to go back to (in their order); and the
/// names of those it leaves as they are although a later run recorded them.
async fn targets(
    state: &Arc<AppState>,
    effect: &CheckpointRestore,
    cwd: &str,
) -> (Vec<Target>, Vec<String>) {
    let repositories = crate::turn::checkpoint_repositories(
        state,
        CommandHost::workspace(&**state),
        &effect.thread_id,
    )
    .await;
    let others = |own: &str| -> Vec<String> {
        repositories
            .iter()
            .filter(|repository| repository.cwd != own)
            .map(|repository| repository.cwd.clone())
            .collect()
    };
    // A thread's folder whose checkpoint is missing (a linked project folder) is left as is.
    let mut targets: Vec<Target> = effect
        .tree
        .iter()
        .map(|tree| Target {
            cwd: cwd.to_owned(),
            tree: tree.clone(),
            nested: others(cwd),
        })
        .collect();
    let mut unrestorable = Vec::new();
    // Only a task folder's repositories are the thread's own to restore.
    if crate::task_folders::find_containing(&state.local.data_dir, cwd).is_none() {
        return (targets, unrestorable);
    }
    let store = state.store.read().await;
    let Some(thread) = store.threads.get(&effect.thread_id) else {
        return (targets, unrestorable);
    };
    for repository in &repositories {
        let mut checkpoints: Vec<&crate::RepositoryCheckpoint> = thread
            .repository_checkpoints
            .iter()
            .filter(|checkpoint| checkpoint.repository_path == repository.repository_path)
            .collect();
        checkpoints.sort_by_key(|checkpoint| checkpoint.ordinal);
        match crate::orchestration::rewind_checkpoint(&checkpoints, effect.target) {
            Some(tree) => targets.push(Target {
                cwd: repository.cwd.clone(),
                tree,
                nested: others(&repository.cwd),
            }),
            None => {
                if checkpoints.iter().any(|checkpoint| {
                    checkpoint.ordinal > effect.target
                        && !checkpoint.stale
                        && (!checkpoint.missing || !checkpoint.baseline)
                }) {
                    unrestorable.push(repository.label.clone());
                }
            }
        }
    }
    (targets, unrestorable)
}

/// Restores every target in order, all or none: a folder already restored when a later one
/// fails is put back from the snapshot taken just before it.
async fn restore_all(state: &Arc<AppState>, targets: &[Target]) -> Result<(), String> {
    let workspace = CommandHost::workspace(&**state);
    // Preflight every repository before changing the first one. Git's index
    // holds staged content and conflict stages that the file snapshot lacks.
    let mut saved = Vec::with_capacity(targets.len());
    for target in targets {
        let index = workspace.save_git_index(&target.cwd).await?;
        let snapshot = workspace
            .capture_git_tree_excluding(&target.cwd, &target.nested)
            .await
            .ok_or("Could not capture the workspace before rollback.")?;
        saved.push((target, snapshot, index));
    }
    for (position, target) in targets.iter().enumerate() {
        if let Err(error) = workspace
            .restore_git_tree(&target.cwd, &target.tree, &target.nested)
            .await
        {
            // restore_git_tree itself puts the failed target's files back.
            // Compensate earlier targets in reverse order, including staging.
            saved.truncate(position + 1);
            for (i, (restored, snapshot, index)) in saved.into_iter().enumerate().rev() {
                if i != position {
                    if let Err(cause) = workspace
                        .restore_git_tree(&restored.cwd, &snapshot, &restored.nested)
                        .await
                    {
                        tracing::warn!(%cause, cwd = %restored.cwd, tree = %snapshot, "Could not restore pre-rollback files");
                    }
                }
                if let Some(index) = index {
                    index.put_back();
                }
            }
            return Err(error);
        }
    }
    Ok(())
}

/// The thread's folders back to the checkpoint, tried [`ATTEMPTS`] times: the repositories it
/// left as they were, or `None` (with the failure recorded on the thread) when every attempt
/// failed.
async fn restore_files(
    state: &Arc<AppState>,
    effect: &CheckpointRestore,
    cwd: &str,
) -> Option<Vec<String>> {
    let mut last = String::new();
    for attempt in 0..ATTEMPTS {
        if attempt > 0 {
            tokio::time::sleep(Duration::from_millis(100 << (attempt - 1))).await;
        }
        let (targets, unrestorable) = targets(state, effect, cwd).await;
        match restore_all(state, &targets).await {
            Ok(()) => return Some(unrestorable),
            Err(error) => last = error,
        }
    }
    tracing::warn!(thread = %effect.thread_id, error = %last, "checkpoint file restore failed");
    let message = if last == crate::workspace::GIT_INDEX_LOCKED {
        last
    } else {
        ROLLBACK_FAILED_MESSAGE.to_owned()
    };
    fail(state, effect, message).await;
    None
}

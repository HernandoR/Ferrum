//! Turn a managed No project folder into a project in place. The folder and
//! its files stay put, so the provider session can keep its working directory.
use super::native::{fail_workspace, is_busy_run};
use crate::{dispatch_orchestration_command, rpc_protocol::Reply, AppState};
use serde_json::{json, Value};
use std::{path::Path, sync::Arc};

const NOT_OWN_FOLDER: &str = "Only a No project thread with its own folder can become a project.";

pub(super) async fn move_tasks(
    state: &AppState,
    ids: &[&str],
    project_id: &str,
) -> anyhow::Result<()> {
    let changed = state
        .scheduled_database
        .lock()
        .await
        .move_thread_tasks(ids, project_id)
        .inspect_err(
            |error| tracing::warn!(%error, project_id, "could not move scheduled tasks"),
        )?;
    if changed {
        let _ = state.scheduled_task_events.send(());
    }
    Ok(())
}

pub(crate) async fn create_project_from_thread(state: &Arc<AppState>, params: &Value) -> Reply {
    let Some(id) = params["threadId"]
        .as_str()
        .map(str::trim)
        .filter(|id| !id.is_empty())
    else {
        return Reply::defect("Expected a non-blank string\n  at [\"threadId\"]".into());
    };
    let (title, folder, source_project, source_root) = {
        let store = state.store.read().await;
        let Some(thread) = store.threads.get(id) else {
            return fail_workspace("Thread not found.");
        };
        let row = thread.stored_row();
        if !row["deletedAt"].is_null() {
            return fail_workspace("Thread not found.");
        }
        if row["lineage"]["sideChat"] == true {
            return fail_workspace("Side chats cannot change projects.");
        }
        let Some(project) = store.projects.get(&thread.project_id) else {
            return fail_workspace(NOT_OWN_FOLDER);
        };
        (
            thread.title.clone(),
            row["worktreePath"]
                .as_str()
                .unwrap_or(&project.path)
                .to_owned(),
            project.id.clone(),
            project.path.clone(),
        )
    };

    // A symlink to an unrelated workspace must never turn it into a managed project.
    let root = state.paths.base_dir.join("scratch");
    let (Ok(root), Ok(canonical)) = (
        state.workspace.canonicalize(&root).await,
        state.workspace.canonicalize(Path::new(&folder)).await,
    ) else {
        return fail_workspace(NOT_OWN_FOLDER);
    };
    if canonical.parent() != Some(root.as_path())
        || canonical != Path::new(&folder)
        || !state.workspace.is_dir(&canonical).await
    {
        return fail_workspace(NOT_OWN_FOLDER);
    }
    let scratch =
        crate::scratch::is_project(&*state.workspace, &root, &state.control, &source_project).await;
    // Retrying from the first adopted thread finishes a partial promotion.
    if !scratch && source_root != folder {
        return fail_workspace(NOT_OWN_FOLDER);
    }

    let mut candidates = {
        let store = state.store.read().await;
        store
            .threads
            .values()
            .filter_map(|thread| {
                let row = thread.stored_row();
                let project = store.projects.get(&thread.project_id)?;
                (row["deletedAt"].is_null()
                    && row["lineage"]["sideChat"] != true
                    && row["worktreePath"] == folder
                    && (Path::new(&project.path) == root
                        || (scratch && project.id == source_project)))
                    .then(|| thread.id.clone())
            })
            .collect::<Vec<_>>()
    };
    // Serialize overlapping promotions and workspace moves in a common order.
    candidates.push(id.to_owned());
    candidates.sort();
    candidates.dedup();
    let mut guards = Vec::with_capacity(candidates.len());
    for candidate in &candidates {
        guards.push(state.handoff.workspace_lock(candidate).lock_owned().await);
    }
    let mut to_move = Vec::new();
    {
        let store = state.store.read().await;
        for candidate in &candidates {
            let Some(thread) = store.threads.get(candidate) else {
                return fail_workspace("The thread's workspace changed. Try again.");
            };
            let row = thread.stored_row();
            if !row["deletedAt"].is_null()
                || row["lineage"]["sideChat"] == true
                || thread.cwd != folder
            {
                return fail_workspace("The thread's workspace changed. Try again.");
            }
            if row["worktreePath"].is_null()
                && store
                    .projects
                    .get(&thread.project_id)
                    .is_some_and(|p| p.path == folder)
            {
                continue;
            }
            if row["worktreePath"] != folder
                || !store.projects.get(&thread.project_id).is_some_and(|p| {
                    Path::new(&p.path) == root || (scratch && p.id == source_project)
                })
            {
                return fail_workspace("The thread's workspace changed. Try again.");
            }
            if thread.runs.iter().any(is_busy_run)
                || crate::orchestration::has_pending_runtime_request(thread)
            {
                return fail_workspace(format!(
                    "\"{}\" is still working. Finish or stop it first.",
                    thread.title
                ));
            }
            to_move.push((thread.id.clone(), thread.title.clone()));
        }
    }

    let project_id = crate::platform::uuid_v4().to_string();
    let create = json!({
        "type":"project.create", "commandId":format!("scratch-promotion-project:{project_id}"),
        "projectId":project_id, "title":title, "workspaceRoot":folder,
    });
    let project_id = match crate::projects::mutate_checked(state, &create).await {
        Ok(_) => project_id,
        Err((_, crate::projects::Refusal::Conflict)) => {
            let store = state.store.read().await;
            let Some(project) = store.projects.values().find(|p| {
                p.path == folder
                    && store
                        .project_rows
                        .get(&p.id)
                        .is_none_or(|row| row["deletedAt"].is_null())
            }) else {
                return fail_workspace("Could not create the project.");
            };
            project.id.clone()
        }
        Err(_) => return fail_workspace("Could not create the project."),
    };
    // Retarget the schedules first, so a retry can resume from the remaining
    // scratch threads without losing the tasks of an already adopted sibling.
    let ids = to_move
        .iter()
        .map(|(id, _)| id.as_str())
        .collect::<Vec<_>>();
    if move_tasks(state, &ids, &project_id).await.is_err() {
        return fail_workspace("Could not move the thread's scheduled tasks.");
    }
    for (thread_id, title) in to_move {
        let command = json!({
            "type":"thread.project.adopt-folder",
            "commandId":format!("scratch-promotion:{}",crate::platform::uuid_v4()),
            "threadId":thread_id,"projectId":project_id,
        });
        if dispatch_orchestration_command(state.clone(), command)
            .await
            .is_err()
        {
            return fail_workspace(format!("Could not move \"{title}\". Try again."));
        }
    }
    Reply::Success(json!({"projectId":project_id}))
}

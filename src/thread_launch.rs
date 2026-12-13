//! The desktop's first send launches a thread over the orchestration WebSocket.
use crate::{mcp_oauth::McpHost, rpc_protocol::Reply};
use serde_json::{json, Value};
use std::sync::Arc;

pub(crate) fn failure(params: &Value, cause: Value) -> Reply {
    let message = cause["message"]
        .as_str()
        .or_else(|| cause.as_str())
        .unwrap_or("Failed to launch thread.");
    Reply::Failure(json!({"_tag":"Fail","error":{
        "_tag":"OrchestrationV2ThreadLaunchError","commandId":params["commandId"],
        "projectId":params["projectId"],"message":message,"cause":cause
    }}))
}

pub(crate) async fn launch<H: McpHost>(host: &Arc<H>, params: &Value) -> Reply {
    let command_id = params["commandId"].as_str().unwrap_or_default();
    let project_id = params["projectId"].as_str().unwrap_or_default();
    let _launch = host.control_state().thread_launch.lock().await;
    let store = host.control_state().store.read().await;
    let Some(project) = store.projects.get(project_id) else {
        return failure(
            params,
            json!(format!("Project {project_id} was not found.")),
        );
    };
    let root = project.path.clone();
    let receipt = store
        .command_receipts
        .get(command_id)
        .map(|(id, _)| id.as_str());
    let requested = params["threadId"]
        .as_str()
        .filter(|id| !id.trim().is_empty());
    if requested.is_some() && receipt.is_some() && requested != receipt {
        return failure(
            params,
            json!("Launch command already belongs to another thread."),
        );
    }
    let thread_id = requested
        .or(receipt)
        .map(str::to_owned)
        .unwrap_or_else(|| format!("thread:{}", crate::platform::uuid_v4()));
    let existing = store.threads.get(&thread_id);
    let resumed = existing.is_some();
    if existing.is_some_and(|thread| thread.project_id != project_id) {
        return failure(params, json!("The thread belongs to another project."));
    }
    if resumed && receipt.is_none() && params["reuseExistingThread"] != true {
        return failure(
            params,
            json!(format!(
                "Thread {thread_id} already exists. Use a new thread id."
            )),
        );
    }
    if params["reuseExistingThread"] == true && !resumed {
        return failure(params, json!("The thread to reuse does not exist."));
    }
    drop(store);

    let source = params["creationSource"].as_str().unwrap_or("web");
    // A new worktree, as the desktop's "new worktree" send asks: the thread's first run waits
    // while its worktree is made (`defer_start`), then starts there (`ThreadLaunchService`).
    let strategy = &params["workspaceStrategy"];
    let initial = params.get("initialMessage").filter(|m| m.is_object());
    if !resumed && strategy["type"] == "worktree" && host.prepares_worktrees() {
        if let Some(initial) = initial {
            return launch_in_worktree(host, params, &thread_id, &root, source, initial).await;
        }
    }
    if !resumed {
        // A root launch that names no branch records the project checkout's
        // (`launchBranch`).
        let branch = if strategy["type"] == "root" && strategy.get("branch").is_none() {
            json!(host.checkout_branch(root.clone()).await)
        } else {
            strategy["branch"].clone()
        };
        let path = match strategy["type"].as_str() {
            Some("root") if host.is_scratch_project(project_id).await => {
                let seed = params["initialMessage"]["text"]
                    .as_str()
                    .or_else(|| params["title"].as_str())
                    .unwrap_or_default();
                match host.scratch_thread_folder(&thread_id, seed).await {
                    Ok(folder) => folder.unwrap_or(root),
                    Err(message) => return failure(params, json!(message)),
                }
            }
            Some("root") => root,
            Some("existing_worktree") => match strategy["worktreePath"].as_str() {
                Some(path) => path.to_owned(),
                None => return failure(params, json!("The existing worktree path is required.")),
            },
            // The native server accepts a prepared worktree path at this point.
            Some("worktree") => strategy["path"].as_str().map(str::to_owned).unwrap_or(root),
            _ => return failure(params, json!("Unknown workspace strategy.")),
        };
        let mut create = json!({
            "type":"thread.create","commandId":command_id,"threadId":thread_id,
            "projectId":project_id,"title":params["title"],"modelSelection":params["modelSelection"],
            "runtimeMode":params["runtimeMode"],"interactionMode":params["interactionMode"],
            "createdBy":"user","creationSource":source,"branch":branch,"worktreePath":path
        });
        if let Some(group) = params.get("group").filter(|g| g.is_object()) {
            create["group"] = group.clone();
        }
        if let Err(error) = host.dispatch(create).await {
            return failure(params, error);
        }
    }

    let mut sequence = None;
    if let Some(initial) = initial {
        let message_id = initial["messageId"]
            .as_str()
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("{command_id}:initial-message"));
        let mut message = json!({
            "type":"message.dispatch","commandId":format!("{command_id}:initial-message"),
            "threadId":thread_id,"messageId":message_id,"text":initial["text"],
            "attachments":initial.get("attachments").cloned().unwrap_or_else(|| json!([])),
            "modelSelection":params["modelSelection"],"runtimeMode":params["runtimeMode"],
            "interactionMode":params["interactionMode"],"createdBy":"user","creationSource":source
        });
        if let Some(context) = initial.get("context") {
            message["context"] = context.clone();
        }
        match host.dispatch(message).await {
            Ok(n) => sequence = Some(n),
            Err(error) => return failure(params, error),
        }
    }
    launched(host, params, &thread_id, resumed, sequence).await
}

/// The launch's answer: the thread and the sequence its first message committed at.
async fn launched<H: McpHost>(
    host: &Arc<H>,
    params: &Value,
    thread_id: &str,
    resumed: bool,
    sequence: Option<u64>,
) -> Reply {
    let store = host.control_state().store.read().await;
    let Some(thread) = store.threads.get(thread_id) else {
        return failure(params, json!("Thread was not created."));
    };
    let mut result =
        json!({"threadId":thread_id,"projection":thread.projection(),"resumed":resumed});
    if let Some(n) = sequence {
        result["sequence"] = json!(n);
    }
    Reply::Success(result)
}

/// The reference's error for a launch `checkWorktreeBase` refuses.
fn refusal_name(message: &str) -> &'static str {
    if message.starts_with("Base ref ") {
        "ThreadLaunchBaseRefError"
    } else if message.contains(" already exists in project ") {
        "ThreadLaunchBranchExistsError"
    } else if message.contains(" cannot be created in project ") {
        "ThreadLaunchBranchConflictError"
    } else if message.ends_with(" is not a Git repository.") {
        "ThreadLaunchNotRepositoryError"
    } else {
        "ThreadLaunchError"
    }
}

/// A new thread whose first run waits for a new worktree of its project: refused before any
/// thread exists when the base cannot be used (`checkWorktreeBase`); otherwise the thread is
/// created with its first message, whose run records the strategy as given
/// (`workspacePreparation`) and starts once the worktree is made. Its path and branch are
/// recorded then.
async fn launch_in_worktree<H: McpHost>(
    host: &Arc<H>,
    params: &Value,
    thread_id: &str,
    root: &str,
    source: &str,
    initial: &Value,
) -> Reply {
    let command_id = params["commandId"].as_str().unwrap_or_default().to_owned();
    let strategy = params["workspaceStrategy"].clone();
    let title = {
        let store = host.control_state().store.read().await;
        store
            .project_rows
            .get(params["projectId"].as_str().unwrap_or_default())
            .and_then(|row| row["title"].as_str())
            .unwrap_or_default()
            .to_owned()
    };
    // The client gets the refusal itself (the MCP tool adds its hint).
    if let Err((message, _hint)) = host
        .check_worktree_base(root.to_owned(), title, strategy.clone())
        .await
    {
        return failure(
            params,
            json!({"name": refusal_name(&message), "message": message}),
        );
    }
    let message_id = initial["messageId"]
        .as_str()
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("{command_id}:initial-message"));
    let mut message = json!({
        "messageId": message_id,
        "text": initial["text"],
        "attachments": initial.get("attachments").cloned().unwrap_or_else(|| json!([])),
        "workspaceStrategy": strategy,
    });
    if let Some(context) = initial.get("context") {
        message["context"] = context.clone();
    }
    let mut create = json!({
        "type":"thread.create","commandId":command_id,"threadId":thread_id,
        "projectId":params["projectId"],"title":params["title"],"modelSelection":params["modelSelection"],
        "runtimeMode":params["runtimeMode"],"interactionMode":params["interactionMode"],
        "createdBy":"user","creationSource":source,"branch":null,"worktreePath":null,
        "initialMessage":message
    });
    if let Some(group) = params.get("group").filter(|g| g.is_object()) {
        create["group"] = group.clone();
    }
    let sequence = match host.dispatch(create).await {
        Ok(n) => n,
        Err(error) => return failure(params, error),
    };
    // Its worktree is made in the background, and the run starts there.
    let preparing = {
        let store = host.control_state().store.read().await;
        store.threads.get(thread_id).and_then(|thread| {
            thread
                .runs
                .iter()
                .find(|run| run.status == "preparing")
                .map(|run| run.wire_id())
        })
    };
    if let Some(run_id) = preparing {
        host.prepare_delegated_run(command_id, thread_id.to_owned(), run_id);
    }
    launched(host, params, thread_id, false, Some(sequence)).await
}

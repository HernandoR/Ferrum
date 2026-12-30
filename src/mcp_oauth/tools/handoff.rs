//! MCP tool handlers for cross-environment thread handoff:
//! - `t3_thread_handoff`: agent proposes moving its thread to a linked environment.
//! - `t3_thread_import`: receiving half called over a peer link to create a
//!   moved thread with its history and optional continuation turn.
use super::*;
use crate::thread_handoff::{
    imported_thread_id, link_origin_is_fenced, thread_move_message_id, validate_branch_name,
    validate_handoff_id, STILL_FENCED,
};

fn check_allowed_keys(name: &str, args: &Value, allowed: &[&str]) -> Result<(), Refusal> {
    let Some(object) = args.as_object() else {
        return Ok(());
    };
    let unknown: Vec<&String> = object
        .keys()
        .filter(|k| !allowed.contains(&k.as_str()))
        .collect();
    if unknown.is_empty() {
        return Ok(());
    }
    let named: Vec<String> = unknown
        .iter()
        .take(5)
        .map(|k| Value::String((*k).clone()).to_string())
        .collect();
    Err(Refusal::Rpc(
        -32602,
        format!(
            "Invalid parameters for tool '{name}': Unknown argument{} {}. Accepted arguments: {}.",
            if unknown.len() == 1 { "" } else { "s" },
            named.join(", "),
            allowed.join(", ")
        ),
    ))
}

fn opt_non_empty_str<'a>(
    args: &'a Value,
    key: &str,
    tool: &str,
) -> Result<Option<&'a str>, Refusal> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) if !s.trim().is_empty() => Ok(Some(s.trim())),
        Some(_) => Err(Refusal::Rpc(
            -32602,
            format!(
                "Invalid parameters for tool '{tool}': Expected a non-blank string\n  at [{key:?}]"
            ),
        )),
    }
}

fn req_non_empty_str<'a>(args: &'a Value, key: &str, tool: &str) -> Result<&'a str, Refusal> {
    match args.get(key) {
        None => Err(Refusal::Rpc(
            -32602,
            format!("Invalid parameters for tool '{tool}': Missing key\n  at [{key:?}]"),
        )),
        Some(Value::String(s)) if !s.trim().is_empty() => Ok(s.trim()),
        Some(_) => Err(Refusal::Rpc(
            -32602,
            format!(
                "Invalid parameters for tool '{tool}': Expected a non-blank string\n  at [{key:?}]"
            ),
        )),
    }
}

fn validate_bundle_param(bundle: &Value) -> Result<(), Refusal> {
    let Some(obj) = bundle.as_object() else {
        return Err(Refusal::Rpc(
            -32602,
            "Invalid parameters for tool 't3_thread_import': Expected object\n  at [\"bundle\"]"
                .into(),
        ));
    };
    const ALLOWED: &[&str] = &["attachmentId", "branch", "tip", "snapshot"];
    let unknown: Vec<&String> = obj
        .keys()
        .filter(|k| !ALLOWED.contains(&k.as_str()))
        .collect();
    if !unknown.is_empty() {
        let named: Vec<String> = unknown
            .iter()
            .take(5)
            .map(|k| Value::String((*k).clone()).to_string())
            .collect();
        return Err(Refusal::Rpc(
            -32602,
            format!(
                "Invalid parameters for tool 't3_thread_import': Unknown bundle argument{} {}. Accepted arguments: {}.",
                if unknown.len() == 1 { "" } else { "s" },
                named.join(", "),
                ALLOWED.join(", ")
            ),
        ));
    }
    match obj.get("attachmentId").and_then(Value::as_str) {
        Some(s) if !s.trim().is_empty() && s.trim().len() <= 256 => {}
        _ => {
            return Err(Refusal::Rpc(
                -32602,
                "Invalid parameters for tool 't3_thread_import': Expected a non-blank string (<= 256 chars)\n  at [\"bundle\"][\"attachmentId\"]".into(),
            ));
        }
    }
    match obj.get("branch") {
        Some(Value::Null) => {}
        Some(Value::String(s)) if !s.trim().is_empty() => {
            if let Err(reason) = validate_branch_name(s.trim()) {
                return Err(Refusal::Rpc(
                    -32602,
                    format!(
                        "Invalid parameters for tool 't3_thread_import': {reason}\n  at [\"bundle\"][\"branch\"]"
                    ),
                ));
            }
        }
        _ => {
            return Err(Refusal::Rpc(
                -32602,
                "Invalid parameters for tool 't3_thread_import': Expected null or a non-blank string\n  at [\"bundle\"][\"branch\"]".into(),
            ));
        }
    }
    for key in ["tip", "snapshot"] {
        match obj.get(key).and_then(Value::as_str) {
            Some(s) if !s.trim().is_empty() && s.trim().len() <= 64 => {}
            _ => {
                return Err(Refusal::Rpc(
                    -32602,
                    format!(
                        "Invalid parameters for tool 't3_thread_import': Expected a non-blank string (<= 64 chars)\n  at [\"bundle\"][{key:?}]"
                    ),
                ));
            }
        }
    }
    Ok(())
}

/// `t3_thread_handoff`: shows a move confirmation card in the calling agent's
/// thread (`ThreadHandoff.propose`).
pub(super) async fn thread_handoff<S: McpHost>(
    host: &Arc<S>,
    caller: &Caller,
    a: &Value,
) -> Outcome {
    check_allowed_keys(
        "t3_thread_handoff",
        a,
        &["environmentId", "projectId", "continuationPrompt"],
    )?;
    let environment_id = opt_non_empty_str(a, "environmentId", "t3_thread_handoff")?;
    let project_id = opt_non_empty_str(a, "projectId", "t3_thread_handoff")?;
    let continuation_prompt = match a.get("continuationPrompt") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if !s.trim().is_empty() && s.len() <= 120_000 => Some(s.as_str()),
        Some(_) => {
            return Err(Refusal::Rpc(
                -32602,
                "Invalid parameters for tool 't3_thread_handoff': Expected a non-blank string\n  at [\"continuationPrompt\"]".into(),
            ));
        }
    };

    if !host.linked_environments_enabled() {
        let message = host
            .linked_environments_denial()
            .unwrap_or_else(|| LINKS_OFF_HERE.to_owned());
        return Err(failure("capability_denied", message));
    }
    threads::writing_caller(&**host, caller).await?;
    let (Some(thread_caller), Some(scope)) = (&caller.thread, &caller.granted.thread) else {
        return Err(failure(
            "invalid_request",
            "Only an agent running in a T3 thread can ask to move it.",
        ));
    };

    let (run_id, node_id, open_cards) = {
        let store = host.control_state().store.read().await;
        let thread = find_thread(&store, &thread_caller.id)?;
        let row = thread.stored_row();
        if !row["archivedAt"].is_null() {
            return Err(failure(
                "invalid_request",
                "Unarchive the thread to move it.",
            ));
        }
        if link_origin_is_fenced(&row["linkOrigin"]) {
            return Err(failure("invalid_request", STILL_FENCED));
        }
        if let Some(state) = row.get("handoff").and_then(|h| h["state"].as_str()) {
            if matches!(state, "pending" | "departing" | "departed") {
                return Err(failure(
                    "invalid_request",
                    format!("This thread's move is already {state}."),
                ));
            }
        }
        let active_run = thread
            .runs
            .iter()
            .rev()
            .find(|run| {
                matches!(
                    run.status.as_str(),
                    "running" | "starting" | "waiting" | "preparing"
                )
            })
            .filter(|run| {
                let run_provider = run
                    .model_selection
                    .as_deref()
                    .and_then(|s| s["instanceId"].as_str())
                    .or_else(|| (!run.provider.is_empty()).then_some(run.provider.as_str()))
                    .or_else(|| row["providerInstanceId"].as_str())
                    .unwrap_or(&thread_caller.provider_instance_id);
                run_provider == scope.provider_instance_id.as_str()
            })
            .and_then(|run| {
                let ids = thread.provider_run_ids(run);
                let node_id = ids
                    .map(|i| i.root_node)
                    .or_else(|| thread.starting_run_ids(run).map(|i| i.root_node))
                    .or_else(|| thread.queued_run_ids(run).map(|i| i.root_node))?;
                Some((run.wire_id(), node_id))
            });
        let Some((run_id, node_id)) = active_run else {
            return Err(failure(
                "invalid_request",
                "Asking to move a thread requires an active run of that thread's own agent.",
            ));
        };
        let open_cards: Vec<Value> = crate::orchestration::handoff_request_cards(thread)
            .into_iter()
            .filter(|c| c["handoffStatus"] == "pending")
            .collect();
        (run_id, node_id, open_cards)
    };

    let suggested_label = environment_id
        .and_then(|id| host.peer_link(id))
        .map(|link| link.label);

    // Close any previous open handoff request cards on this thread.
    for card in open_cards {
        let Some(card_id) = card["id"].as_str() else {
            continue;
        };
        let close_cmd = json!({
            "type": "handoff_request.record",
            "commandId": format!("handoff-request:{card_id}:cancelled"),
            "threadId": thread_caller.id,
            "runId": card["runId"],
            "nodeId": card["nodeId"],
            "turnItemId": card_id,
            "handoffStatus": "cancelled",
        });
        host.dispatch(close_cmd)
            .await
            .map_err(|error| failure("invalid_request", dispatch_message(&error)))?;
    }

    let card_id = format!(
        "turn-item:handoff-request:{}",
        crate::platform::uuid_v4().simple()
    );
    let mut record = json!({
        "type": "handoff_request.record",
        "commandId": format!("handoff-request:{card_id}:pending"),
        "threadId": thread_caller.id,
        "runId": run_id,
        "nodeId": node_id,
        "turnItemId": card_id,
        "handoffStatus": "pending",
    });
    if let Some(env_id) = environment_id {
        record["environmentId"] = json!(env_id);
        if let Some(label) = &suggested_label {
            record["label"] = json!(label);
        }
        if let Some(proj_id) = project_id {
            record["projectId"] = json!(proj_id);
        }
    }
    if let Some(prompt) = continuation_prompt {
        record["continuationPrompt"] = json!(prompt);
    }
    host.dispatch(record)
        .await
        .map_err(|error| failure("invalid_request", dispatch_message(&error)))?;

    let to_label = match &suggested_label {
        Some(label) => format!(" to {label}"),
        None => String::new(),
    };
    Ok(json!({
        "state": "proposed",
        "environmentId": environment_id,
        "label": suggested_label,
        "message": format!(
            "The user was asked to confirm the move{to_label} in a card. End your turn: the thread moves if they accept and stays here if they decline. Do not ask again."
        ),
    }))
}

/// `t3_thread_import`: receiving half of a thread move over a peer link
/// (`ThreadImportService.importThread`).
pub(super) async fn thread_import<S: McpHost>(
    host: &Arc<S>,
    caller: &Caller,
    a: &Value,
) -> Outcome {
    check_allowed_keys(
        "t3_thread_import",
        a,
        &[
            "source",
            "projectId",
            "title",
            "modelSelection",
            "runtimeMode",
            "interactionMode",
            "worktreePath",
            "branch",
            "bundle",
            "scratch",
            "messages",
            "continuationPrompt",
        ],
    )?;

    if !caller.granted.peer_link {
        return Err(failure(
            "capability_denied",
            "Only a linked environment moving a thread here can import one.",
        ));
    }
    caller.refuse_read_only()?;

    // Validate `source`
    let Some(source) = a.get("source").and_then(Value::as_object) else {
        return Err(Refusal::Rpc(
            -32602,
            "Invalid parameters for tool 't3_thread_import': Missing or invalid key\n  at [\"source\"]".into(),
        ));
    };
    let source_env_id = match source.get("environmentId").and_then(Value::as_str) {
        Some(s) if !s.trim().is_empty() => s.trim(),
        _ => {
            return Err(Refusal::Rpc(
                -32602,
                "Invalid parameters for tool 't3_thread_import': Expected a non-blank string\n  at [\"source\"][\"environmentId\"]".into(),
            ));
        }
    };
    let source_thread_id = match source.get("threadId").and_then(Value::as_str) {
        Some(s) if !s.trim().is_empty() => s.trim(),
        _ => {
            return Err(Refusal::Rpc(
                -32602,
                "Invalid parameters for tool 't3_thread_import': Expected a non-blank string\n  at [\"source\"][\"threadId\"]".into(),
            ));
        }
    };
    let handoff_id = match source.get("handoffId").and_then(Value::as_str) {
        Some(s) if !s.trim().is_empty() && s.trim().len() <= 128 => {
            let trimmed = s.trim();
            if let Err(reason) = validate_handoff_id(trimmed) {
                return Err(Refusal::Rpc(
                    -32602,
                    format!(
                        "Invalid parameters for tool 't3_thread_import': {reason}\n  at [\"source\"][\"handoffId\"]"
                    ),
                ));
            }
            trimmed
        }
        _ => {
            return Err(Refusal::Rpc(
                -32602,
                "Invalid parameters for tool 't3_thread_import': Expected a non-blank string\n  at [\"source\"][\"handoffId\"]".into(),
            ));
        }
    };

    let requested_project = opt_non_empty_str(a, "projectId", "t3_thread_import")?;
    let scratch = opt_non_empty_str(a, "scratch", "t3_thread_import")?;
    if scratch.is_some_and(|id| id.len() > 256) {
        return Err(invalid_arguments());
    }
    let title = req_non_empty_str(a, "title", "t3_thread_import")?;
    if title.len() > 512 {
        return Err(Refusal::Rpc(
            -32602,
            "Invalid parameters for tool 't3_thread_import': Title exceeds 512 characters\n  at [\"title\"]".into(),
        ));
    }

    // Validate `modelSelection`
    let selection = match a.get("modelSelection") {
        Some(sel) if sel.is_object() => {
            let Some(model) = sel
                .get("model")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return Err(Refusal::Rpc(
                    -32602,
                    "Invalid parameters for tool 't3_thread_import': Expected a non-blank string\n  at [\"modelSelection\"][\"model\"]".into(),
                ));
            };
            let instance_id = match sel.get("instanceId") {
                Some(Value::String(s)) if !s.trim().is_empty() => s.trim().to_owned(),
                None | Some(Value::Null) => sel
                    .get("provider")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .ok_or_else(|| {
                        Refusal::Rpc(
                            -32602,
                            "Invalid parameters for tool 't3_thread_import': Expected a non-blank string\n  at [\"modelSelection\"][\"instanceId\"]".into(),
                        )
                    })?,
                Some(_) => {
                    return Err(Refusal::Rpc(
                        -32602,
                        "Invalid parameters for tool 't3_thread_import': Expected a non-blank string\n  at [\"modelSelection\"][\"instanceId\"]".into(),
                    ));
                }
            };
            let mut sel = sel.clone();
            sel["model"] = json!(model);
            sel["instanceId"] = json!(instance_id);
            if let Some(obj) = sel.as_object_mut() {
                obj.remove("provider");
            }
            sel
        }
        _ => {
            return Err(Refusal::Rpc(
                -32602,
                "Invalid parameters for tool 't3_thread_import': Expected modelSelection\n  at [\"modelSelection\"]".into(),
            ));
        }
    };

    // Enforce caller's runtime & interaction mode ceilings (`startsThreads`).
    let ceiling = caller
        .ceiling()
        .ok_or_else(|| {
            failure(
                "capability_denied",
                "This tool changes the environment, and this MCP client was approved for read-only access.",
            )
        })?
        .to_owned();
    let runtime_mode = match opt_non_empty_str(a, "runtimeMode", "t3_thread_import")? {
        Some(mode) => {
            let wanted = rank(mode).ok_or_else(invalid_arguments)?;
            if wanted > rank(&ceiling).unwrap_or(0) {
                return Err(failure(
                    "runtime_mode_escalation_denied",
                    format!("Child runtime mode {mode} is broader than parent mode {ceiling}."),
                ));
            }
            mode.to_owned()
        }
        None => ceiling,
    };
    let interaction_mode = match opt_non_empty_str(a, "interactionMode", "t3_thread_import")? {
        Some("plan") => "plan",
        Some("default") if caller.interaction() == "plan" => {
            return Err(failure(
                "interaction_mode_escalation_denied",
                "Child interaction mode default is broader than parent mode plan.",
            ));
        }
        Some("default") => "default",
        Some(_) => return Err(invalid_arguments()),
        None => caller.interaction(),
    };

    let worktree_path = opt_non_empty_str(a, "worktreePath", "t3_thread_import")?;
    let branch = opt_non_empty_str(a, "branch", "t3_thread_import")?;
    if let Some(br) = branch {
        if let Err(reason) = validate_branch_name(br) {
            return Err(Refusal::Rpc(
                -32602,
                format!(
                    "Invalid parameters for tool 't3_thread_import': {reason}\n  at [\"branch\"]"
                ),
            ));
        }
    }
    let bundle = match a.get("bundle") {
        None | Some(Value::Null) => None,
        Some(bundle) => {
            validate_bundle_param(bundle)?;
            Some(bundle)
        }
    };
    if worktree_path.is_some() && bundle.is_some() {
        return Err(failure(
            "invalid_request",
            "A bundle lands in a new worktree; omit worktreePath.",
        ));
    }

    let Some(messages) = a.get("messages").and_then(Value::as_array) else {
        return Err(Refusal::Rpc(
            -32602,
            "Invalid parameters for tool 't3_thread_import': Expected array\n  at [\"messages\"]"
                .into(),
        ));
    };
    if messages.len() > 2_000 {
        return Err(Refusal::Rpc(
            -32602,
            "Invalid parameters for tool 't3_thread_import': Too many messages\n  at [\"messages\"]".into(),
        ));
    }
    for msg in messages {
        if !matches!(msg["role"].as_str(), Some("user" | "assistant")) || !msg["text"].is_string() {
            return Err(Refusal::Rpc(
                -32602,
                "Invalid parameters for tool 't3_thread_import': Invalid message entry\n  at [\"messages\"]".into(),
            ));
        }
        let created_ok = msg["createdAt"].as_str().is_some_and(|s| {
            time::OffsetDateTime::parse(s, &time::format_description::well_known::Rfc3339).is_ok()
        });
        if !created_ok {
            return Err(failure(
                "invalid_request",
                "Every message needs a createdAt that is a date.",
            ));
        }
    }

    let continuation_prompt = match a.get("continuationPrompt") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if !s.trim().is_empty() && s.len() <= 120_000 => Some(s.as_str()),
        Some(_) => {
            return Err(Refusal::Rpc(
                -32602,
                "Invalid parameters for tool 't3_thread_import': Expected a non-blank string\n  at [\"continuationPrompt\"]".into(),
            ));
        }
    };

    let project_id = match (requested_project, scratch) {
        (Some(id), None) => id.to_owned(),
        (None, None) => {
            return Err(failure(
                "invalid_request",
                "A move needs a project or a No project folder.",
            ))
        }
        (None, Some(_)) if bundle.is_none() && branch.is_none() && worktree_path.is_none() => host
            .ensure_scratch_project()
            .await
            .map_err(|msg| failure("invalid_request", msg))?,
        _ => {
            return Err(failure(
                "invalid_request",
                "A No project move picks its own folder and cannot include a Git checkout.",
            ))
        }
    };
    // Look up destination project & compute link origin.
    let (project_root, link_origin) = {
        let store = host.control_state().store.read().await;
        let project = store
            .projects
            .get(&project_id)
            .filter(|_| {
                store
                    .project_rows
                    .get(&project_id)
                    .is_none_or(|r| r["deletedAt"].is_null())
            })
            .ok_or_else(|| failure("invalid_request", "The project was not found."))?;
        let origin = threads::caller_link_origin(&store, caller);
        (project.path.clone(), origin)
    };

    let validated_worktree = match worktree_path {
        None => None,
        Some(wt) => Some(
            host.validate_project_worktree(project_root.clone(), wt.to_owned())
                .await
                .map_err(|msg| failure("invalid_request", msg))?,
        ),
    };

    let thread_id = imported_thread_id(source_env_id, source_thread_id, handoff_id);

    // Serialize check-apply-create per imported `thread_id` (`ThreadImportService.imports.withLock`).
    let import_lock = host.control_state().thread_import_lock(&thread_id);
    let created = {
        let _import_guard = import_lock.lock().await;

        // Check idempotent retry against an already-imported thread.
        let existing = {
            let store = host.control_state().store.read().await;
            store
                .threads
                .get(&thread_id)
                .map(|t| (t.project_id.clone(), t.stored_row()["linkOrigin"].clone()))
        };

        if let Some((existing_project_id, existing_origin)) = existing {
            if existing_project_id != project_id {
                return Err(failure(
                    "invalid_request",
                    format!(
                        "This handoff was already imported into another project ({existing_project_id})."
                    ),
                ));
            }
            let caller_session = link_origin.as_ref().and_then(|o| o["sessionId"].as_str());
            let existing_session = existing_origin["sessionId"].as_str();
            if existing_session != caller_session {
                return Err(failure(
                    "invalid_request",
                    "This handoff was already imported over another link.",
                ));
            }
            false
        } else {
            let mut applied_for_undo: Option<crate::mcp_oauth::AppliedHandoffBundle> = None;
            let mut scratch_folder = None;
            if let Some(id) = scratch.or_else(|| bundle.and_then(|b| b["attachmentId"].as_str())) {
                if !id.starts_with("pending-") {
                    return Err(failure(
                        "invalid_request",
                        "The file must be a pending upload from t3_attachment_prepare_upload.",
                    ));
                }
                if !attachments::owns_upload(caller, id) {
                    return Err(failure(
                        "invalid_request",
                        "Only the caller that prepared a pending upload can import it.",
                    ));
                }
            }
            let (final_worktree, final_branch) = if let Some(id) = scratch {
                let applied = host
                    .apply_scratch_handoff(thread_id.clone(), title.to_owned(), id.to_owned())
                    .await;
                let _ = host
                    .attachment_store("discard", json!({"attachmentId":id}))
                    .await;
                attachments::forget_upload(id);
                let folder = applied.map_err(|msg| failure("invalid_request", msg))?;
                let path = folder.path().to_string_lossy().into_owned();
                scratch_folder = Some(folder);
                (Some(path), None)
            } else if let Some(bundle) = bundle {
                let attachment_id = bundle["attachmentId"].as_str().unwrap_or_default();
                let applied = host
                    .apply_handoff_bundle(
                        project_root.clone(),
                        handoff_id.to_owned(),
                        bundle.clone(),
                    )
                    .await;
                attachments::forget_upload(attachment_id);
                let applied = applied.map_err(|(code, msg)| failure(code, msg))?;
                let wt = applied.worktree_path.clone();
                let br = applied.branch.clone();
                applied_for_undo = Some(applied);
                (Some(wt), br)
            } else {
                (validated_worktree, branch.map(str::to_owned))
            };

            let mut import_cmd = json!({
                "type": "thread.import",
                "commandId": format!("thread-import:v1:thread:{thread_id}:created"),
                "threadId": thread_id,
                "projectId": project_id,
                "title": title,
                "modelSelection": selection,
                "runtimeMode": runtime_mode,
                "interactionMode": interaction_mode,
                "branch": final_branch,
                "worktreePath": final_worktree,
                "createdBy": "agent",
                "creationSource": "mcp",
                "messages": messages,
            });
            if let Some(origin) = &link_origin {
                import_cmd["linkOrigin"] = origin.clone();
            }
            if let Err(error) = host.dispatch(import_cmd).await {
                if let Some(applied) = applied_for_undo {
                    host.undo_handoff_bundle(applied).await;
                }
                return Err(failure("orchestration_error", dispatch_message(&error)));
            }
            if let Some(folder) = scratch_folder {
                let _ = folder.keep();
            }
            true
        }
    };

    // Start the continuation turn once if requested; a retry replays the same commandId.
    // Enforce DispatchModeLimit { runtimeMode, interactionMode } against the thread's
    // current modes in case the user on this machine raised them since import.
    let run_id = if let Some(prompt) = continuation_prompt {
        let within_mode_limit = {
            let store = host.control_state().store.read().await;
            store.threads.get(&thread_id).is_some_and(|t| {
                let row = t.stored_row();
                let cur_rt = row["runtimeMode"].as_str().unwrap_or("full-access");
                let cur_im = row["interactionMode"].as_str().unwrap_or("default");
                let rt_ok = rank(cur_rt).unwrap_or(usize::MAX) <= rank(&runtime_mode).unwrap_or(0);
                let im_ok = !(interaction_mode == "plan" && cur_im != "plan");
                rt_ok && im_ok
            })
        };
        if !within_mode_limit {
            tracing::warn!(
                thread_id,
                runtime_mode,
                interaction_mode,
                "thread-import continuation refused: thread modes exceed DispatchModeLimit"
            );
            None
        } else {
            let move_msg_id = thread_move_message_id(&thread_id);
            let dispatch_cmd = json!({
                "type": "message.dispatch",
                "commandId": format!("command:thread-import:{thread_id}:continue"),
                "threadId": thread_id,
                "messageId": move_msg_id,
                "linkedSender": {
                    "environmentId": source_env_id,
                    "threadId": source_thread_id,
                    "title": title,
                },
                "text": prompt,
                "attachments": [],
                "modelSelection": selection,
                "dispatchMode": { "type": "start_immediately" },
                "createdBy": "agent",
                "creationSource": "mcp",
            });
            match host.dispatch(dispatch_cmd).await {
                Ok(_) => {
                    let store = host.control_state().store.read().await;
                    store.threads.get(&thread_id).and_then(|t| {
                        t.runs
                            .iter()
                            .find(|r| r.user_message_id.as_deref() == Some(move_msg_id.as_str()))
                            .map(|r| r.wire_id())
                    })
                }
                Err(error) => {
                    tracing::warn!(%error, thread_id, "thread-import continuation failed");
                    None
                }
            }
        }
    } else {
        None
    };

    Ok(json!({
        "threadId": thread_id,
        "projectId": project_id,
        "created": created,
        "runId": run_id,
    }))
}

#[cfg(all(test, feature = "native"))]
mod tests {
    use super::*;
    use crate::{dispatch_orchestration_command, AppState, Event, Project, Run};

    async fn setup() -> (tempfile::TempDir, Arc<AppState>) {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(dir.path(), Vec::new()).await.unwrap();
        // Linked environments are enabled by default unless restricted by managed policy.
        let _ = state.settings.update(&json!({ "patch": {} }), false);
        let repo = dir.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        state
            .commit(Event::ProjectCreated(Project {
                id: "proj-1".into(),
                name: "Demo".into(),
                path: repo.to_string_lossy().into_owned(),
                created_at: crate::now(),
            }))
            .await
            .unwrap();
        (dir, state)
    }

    fn linked_caller(session_id: &str, access: &str) -> Caller {
        Caller {
            granted: crate::mcp_oauth::McpAccess {
                access: access.into(),
                peer_link: true,
                session_id: session_id.into(),
                label: "Remote Laptop".into(),
                thread: None,
                link_expires_ms: None,
            },
            runtime_limit: None,
            plan_only: false,
            thread: None,
            origin: None,
            question_cursor: None,
            tool_exposure: super::ToolExposureMode::Full,
        }
    }

    fn thread_caller(thread_id: &str, project_id: &str) -> Caller {
        Caller {
            granted: crate::mcp_oauth::McpAccess {
                access: "full-access".into(),
                peer_link: false,
                session_id: "sess-thread".into(),
                label: "thread".into(),
                thread: Some(crate::mcp_oauth::ThreadScope {
                    thread_id: thread_id.into(),
                    provider_session_id: "ps-1".into(),
                    provider_instance_id: "codex".into(),
                }),
                link_expires_ms: None,
            },
            runtime_limit: None,
            plan_only: false,
            thread: Some(ThreadCaller {
                id: thread_id.into(),
                title: "My Thread".into(),
                project_id: project_id.into(),
                runtime_mode: "full-access".into(),
                interaction_mode: "default".into(),
                provider_instance_id: "codex".into(),
                model: "gpt-5".into(),
                model_options: json!([]),
            }),
            origin: None,
            question_cursor: None,
            tool_exposure: super::ToolExposureMode::Full,
        }
    }

    async fn create_active_thread(state: &Arc<AppState>, thread_id: &str) {
        dispatch_orchestration_command(
            state.clone(),
            json!({
                "type": "thread.create",
                "commandId": format!("cmd:create:{thread_id}"),
                "threadId": thread_id,
                "projectId": "proj-1",
                "title": "My Thread",
                "modelSelection": { "instanceId": "codex", "model": "gpt-5" },
                "runtimeMode": "full-access",
                "interactionMode": "default",
                "branch": null,
                "worktreePath": null,
                "createdBy": "user",
                "creationSource": "web",
            }),
        )
        .await
        .unwrap();
        let run = Run {
            id: uuid::Uuid::new_v4(),
            thread_id: thread_id.into(),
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
            wire_id: None,
            driver: Some("codex".into()),
            model_selection: None,
            output_schema: None,
            fresh_context: false,
            ordinal: Some(1),
            cancelled_in_queue: false,
            steering_restarts: 0,
        };
        state.commit(Event::RunStarted(run)).await.unwrap();
    }

    #[tokio::test]
    async fn t3_thread_handoff_proposes_card_and_replaces_previous_pending_card() {
        let (_dir, state) = setup().await;
        create_active_thread(&state, "t-agent").await;

        // Outside client (no thread credential) is refused.
        let outside = linked_caller("s1", "full-access");
        let err = call(&state, &outside, "t3_thread_handoff", &json!({})).await;
        assert!(matches!(err, Err(Refusal::Failure("invalid_request", _))));

        // Active thread agent proposes handoff to an unlinked/suggested environment.
        let caller = thread_caller("t-agent", "proj-1");
        let first = call(
            &state,
            &caller,
            "t3_thread_handoff",
            &json!({
                "environmentId": "env-vps",
                "continuationPrompt": "Finish running tests."
            }),
        )
        .await
        .unwrap_or_else(|_| panic!("first t3_thread_handoff failed"));
        assert_eq!(first["state"], "proposed");
        assert_eq!(first["environmentId"], "env-vps");
        assert_eq!(first["label"], Value::Null);
        assert!(first["message"].as_str().unwrap().contains("End your turn"));

        // Second proposal cancels the first pending card and records a new pending card.
        let second = call(
            &state,
            &caller,
            "t3_thread_handoff",
            &json!({ "continuationPrompt": "Updated plan." }),
        )
        .await
        .unwrap_or_else(|_| panic!("second t3_thread_handoff failed"));
        assert_eq!(second["state"], "proposed");
        assert_eq!(second["environmentId"], Value::Null);

        let store = state.store.read().await;
        let cards: Vec<&Value> = store.threads["t-agent"]
            .link_requests
            .iter()
            .filter(|c| c["type"] == "handoff_request")
            .collect();
        assert_eq!(cards.len(), 2);
        assert_eq!(cards[0]["handoffStatus"], "cancelled");
        assert_eq!(cards[1]["handoffStatus"], "pending");
        assert_eq!(cards[1]["continuationPrompt"], "Updated plan.");

        // Declining the card via threadHandoff.cancel sets handoffStatus to declined.
        let card_id = cards[1]["id"].as_str().unwrap().to_owned();
        drop(store);
        let declined = crate::thread_handoff::cancel(
            &state,
            &json!({ "threadId": "t-agent", "turnItemId": card_id }),
        )
        .await;
        assert!(matches!(
            declined,
            crate::rpc_protocol::Reply::Success(v) if v == json!({})
        ));
        let store = state.store.read().await;
        assert_eq!(
            store.threads["t-agent"]
                .link_requests
                .iter()
                .find(|c| c["id"] == card_id)
                .unwrap()["handoffStatus"],
            "declined"
        );
    }

    async fn pending_scratch(state: &Arc<AppState>, caller: &Caller, archive: &[u8]) -> String {
        let result = call(state,caller,"t3_attachment_prepare_upload",&json!({"upload":{
            "type":"file","name":"scratch.tar","mimeType":"application/x-tar","sizeBytes":archive.len()
        }})).await.unwrap_or_else(|_|panic!("upload preparation failed"));
        let id = result["attachmentId"].as_str().unwrap().to_owned();
        std::fs::create_dir_all(&state.paths.attachments).unwrap();
        std::fs::write(state.paths.attachments.join(format!("{id}.tar")), archive).unwrap();
        id
    }

    #[tokio::test]
    async fn scratch_import_checks_the_owner_and_replays_after_removing_the_original_folder() {
        let (dir, state) = setup().await;
        let root = dir.path().canonicalize().unwrap().join("source");
        let folder = root.join("thread");
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join("work.txt"), "in progress").unwrap();
        std::fs::write(root.join("not-shared"), "private").unwrap();
        let (tar, _) =
            crate::thread_handoff::pack_scratch_fixture(&root, &folder, dir.path()).unwrap();
        let caller = linked_caller("scratch-link", "auto");
        let id = pending_scratch(&state, &caller, &std::fs::read(tar).unwrap()).await;
        let payload = json!({
            "source":{"environmentId":"source","threadId":"unbound","handoffId":"hf-scratch"},
            "scratch":id,"title":"Moved","modelSelection":{"instanceId":"codex","model":"gpt-5"},
            "runtimeMode":"auto","interactionMode":"default","messages":[]
        });
        let mut conflicting = payload.clone();
        conflicting["projectId"] = json!("proj-1");
        assert!(
            matches!(call(&state,&caller,"t3_thread_import",&conflicting).await,
            Err(Refusal::Failure("invalid_request",msg)) if msg.contains("picks its own folder"))
        );
        let stranger = linked_caller("other-link", "auto");
        assert!(
            matches!(call(&state,&stranger,"t3_thread_import",&payload).await,
            Err(Refusal::Failure("invalid_request",msg)) if msg.contains("Only the caller"))
        );
        let first = call(&state, &caller, "t3_thread_import", &payload)
            .await
            .unwrap_or_else(|_| panic!("scratch import failed"));
        assert_eq!(first["created"], true);
        assert!(crate::asset_http::attachment_file(&state, &id).is_none());
        assert!(!attachments::owns_upload(&caller, &id));
        let thread_id = first["threadId"].as_str().unwrap();
        let target = {
            let store = state.store.read().await;
            let thread = &store.threads[thread_id];
            assert_eq!(thread.project_id, first["projectId"]);
            assert_eq!(thread.stored_row()["worktreePath"], thread.cwd);
            std::path::PathBuf::from(&thread.cwd)
        };
        assert_eq!(
            target.parent().unwrap(),
            state.paths.base_dir.join("scratch").canonicalize().unwrap()
        );
        assert_eq!(
            std::fs::read_to_string(target.join("work.txt")).unwrap(),
            "in progress"
        );
        assert!(!target.join("not-shared").exists());
        // Import committed but its caller missed the reply. Neither the input
        // folder nor the original upload needs to exist to confirm it.
        std::fs::remove_dir_all(&folder).unwrap();
        let retry = call(&state, &caller, "t3_thread_import", &payload)
            .await
            .unwrap_or_else(|_| panic!("retry failed"));
        assert_eq!(retry["created"], false);
        assert_eq!(retry["threadId"], first["threadId"]);
        assert_eq!(
            std::fs::read_dir(target.parent().unwrap()).unwrap().count(),
            1
        );
        assert!(call(&state, &stranger, "t3_thread_import", &payload)
            .await
            .is_err());
        let broken = pending_scratch(&state, &caller, b"not a tar archive").await;
        let mut invalid = payload;
        invalid["source"]["handoffId"] = json!("hf-broken");
        invalid["scratch"] = json!(broken);
        assert!(
            matches!(call(&state,&caller,"t3_thread_import",&invalid).await,
            Err(Refusal::Failure("invalid_request",msg)) if msg.contains("unpacked safely"))
        );
        assert!(crate::asset_http::attachment_file(&state, &broken).is_none());
        assert_eq!(
            std::fs::read_dir(target.parent().unwrap()).unwrap().count(),
            1
        );
    }

    #[tokio::test]
    async fn t3_thread_import_creates_idempotent_imported_thread_and_checks_guards() {
        let (dir, state) = setup().await;
        let repo2 = dir.path().join("repo-2");
        std::fs::create_dir_all(&repo2).unwrap();
        state
            .commit(Event::ProjectCreated(Project {
                id: "proj-2".into(),
                name: "Other".into(),
                path: repo2.to_string_lossy().into_owned(),
                created_at: crate::now(),
            }))
            .await
            .unwrap();

        let payload = json!({
            "source": {
                "environmentId": "env-src",
                "threadId": "t-origin",
                "handoffId": "hf-abc123"
            },
            "projectId": "proj-1",
            "title": "Moved conversation",
            "modelSelection": { "instanceId": "codex", "model": "gpt-5" },
            "runtimeMode": "auto",
            "interactionMode": "default",
            "messages": [
                { "role": "user", "text": "Hello", "createdAt": "2026-01-01T00:00:00.000Z" },
                { "role": "assistant", "text": "Hi there!", "createdAt": "2026-01-01T00:00:05.000Z" }
            ]
        });

        // Non-linked caller is refused with capability_denied.
        let non_linked = Caller {
            granted: crate::mcp_oauth::McpAccess {
                access: "full-access".into(),
                peer_link: false,
                session_id: "local".into(),
                label: "local".into(),
                thread: None,
                link_expires_ms: None,
            },
            runtime_limit: None,
            plan_only: false,
            thread: None,
            origin: None,
            question_cursor: None,
            tool_exposure: super::ToolExposureMode::Full,
        };
        let denied = call(&state, &non_linked, "t3_thread_import", &payload).await;
        assert!(matches!(
            denied,
            Err(Refusal::Failure("capability_denied", _))
        ));

        // Linked caller imports successfully.
        let caller = linked_caller("link-sess-1", "auto");
        let imported = call(&state, &caller, "t3_thread_import", &payload)
            .await
            .unwrap_or_else(|_| panic!("import failed"));
        let expected_id = imported_thread_id("env-src", "t-origin", "hf-abc123");
        assert_eq!(imported["threadId"], expected_id);
        assert_eq!(imported["projectId"], "proj-1");
        assert_eq!(imported["created"], true);
        assert_eq!(imported["runId"], Value::Null);

        // Verify imported thread history, historyOrigin, message ids/creationSource, and linkOrigin.
        {
            let store = state.store.read().await;
            let thread = &store.threads[&expected_id];
            assert_eq!(thread.messages.len(), 2);
            assert_eq!(thread.messages[0].id, format!("{expected_id}:000000"));
            assert_eq!(thread.messages[1].id, format!("{expected_id}:000001"));
            assert_eq!(
                thread.messages[0].wire.as_deref().unwrap()["creationSource"],
                "server",
                "imported history messages must record creationSource: server"
            );
            assert_eq!(thread.stored_row()["historyOrigin"], "v1_import");
            assert_eq!(
                thread.stored_row()["linkOrigin"]["sessionId"],
                "link-sess-1"
            );
            assert_eq!(thread.stored_row()["linkOrigin"]["access"], "auto");
        }

        // Idempotent retry returns same thread with created: false.
        let retry = call(&state, &caller, "t3_thread_import", &payload)
            .await
            .unwrap_or_else(|_| panic!("retry failed"));
        assert_eq!(retry["threadId"], expected_id);
        assert_eq!(retry["created"], false);

        // Retry with another project fails with invalid_request.
        let mut wrong_project = payload.clone();
        wrong_project["projectId"] = json!("proj-2");
        let mismatch = call(&state, &caller, "t3_thread_import", &wrong_project).await;
        assert!(matches!(
            mismatch,
            Err(Refusal::Failure("invalid_request", _))
        ));

        // Retry over a different link session fails with invalid_request.
        let other_link = linked_caller("link-sess-2", "auto");
        let other_err = call(&state, &other_link, "t3_thread_import", &payload).await;
        assert!(matches!(
            other_err,
            Err(Refusal::Failure("invalid_request", _))
        ));

        // Invalid message createdAt is rejected.
        let mut bad_date = payload.clone();
        bad_date["messages"][0]["createdAt"] = json!("not-a-date");
        let date_err = call(&state, &caller, "t3_thread_import", &bad_date).await;
        assert!(matches!(
            date_err,
            Err(Refusal::Failure("invalid_request", _))
        ));

        // Malformed or unknown-key bundle returns JSON-RPC -32602.
        let mut bad_bundle = payload.clone();
        bad_bundle["source"]["handoffId"] = json!("hf-bad-bundle");
        bad_bundle["bundle"] = json!({
            "attachmentId": "pending-1",
            "branch": "main",
            "tip": "abc",
            "snapshot": "def",
            "extra": true
        });
        assert!(matches!(
            call(&state, &caller, "t3_thread_import", &bad_bundle).await,
            Err(Refusal::Rpc(-32602, _))
        ));

        let mut missing_tip = payload.clone();
        missing_tip["source"]["handoffId"] = json!("hf-missing-tip");
        missing_tip["bundle"] = json!({
            "attachmentId": "pending-1",
            "branch": null,
            "snapshot": "def"
        });
        assert!(matches!(
            call(&state, &caller, "t3_thread_import", &missing_tip).await,
            Err(Refusal::Rpc(-32602, _))
        ));

        // Arbitrary worktreePath outside the project's git worktrees is refused.
        let mut bad_wt = payload.clone();
        bad_wt["source"]["handoffId"] = json!("hf-bad-wt");
        bad_wt["worktreePath"] = json!("/tmp/not-a-registered-worktree");
        assert!(matches!(
            call(&state, &caller, "t3_thread_import", &bad_wt).await,
            Err(Refusal::Failure("invalid_request", _))
        ));

        // Passing both bundle and worktreePath is rejected.
        let mut both = payload.clone();
        both["worktreePath"] = json!("/tmp/wt");
        both["bundle"] = json!({
            "attachmentId": "pending-1",
            "branch": "main",
            "tip": "abc",
            "snapshot": "def"
        });
        let both_err = call(&state, &caller, "t3_thread_import", &both).await;
        assert!(matches!(
            both_err,
            Err(Refusal::Failure("invalid_request", _))
        ));

        // Importing with a continuationPrompt starts the first run and preserves linkedSender.
        let mut with_prompt = payload.clone();
        with_prompt["source"]["handoffId"] = json!("hf-continue-1");
        with_prompt["continuationPrompt"] = json!("Pick up from the failing test.");
        let continued = call(&state, &caller, "t3_thread_import", &with_prompt)
            .await
            .unwrap_or_else(|_| panic!("import with continuation failed"));
        assert_eq!(continued["created"], true);
        assert!(continued["runId"].is_string());
        {
            let continued_id = continued["threadId"].as_str().unwrap();
            let store = state.store.read().await;
            let thread = &store.threads[continued_id];
            let move_msg = thread
                .messages
                .iter()
                .find(|m| m.id == thread_move_message_id(continued_id))
                .expect("continuation message");
            let move_wire = move_msg.wire.as_deref().unwrap();
            assert_eq!(move_wire["linkedSender"]["environmentId"], "env-src");
            assert_eq!(move_wire["linkedSender"]["threadId"], "t-origin");
            assert_eq!(move_wire["linkedSender"]["title"], "Moved conversation");
        }

        // Fencing clears after threadHandoff.adopt so adopted threads are no longer fenced.
        {
            let store = state.store.read().await;
            let mut moved_caller = thread_caller(&expected_id, "proj-1");
            moved_caller.origin = None;
            assert!(threads::fencing_origin(&store, &moved_caller).is_some());
        }
        let adopted =
            crate::thread_handoff::adopt(&state, &json!({ "threadId": expected_id })).await;
        assert!(matches!(
            adopted,
            crate::rpc_protocol::Reply::Success(v) if v == json!({})
        ));
        {
            let store = state.store.read().await;
            let moved_caller = thread_caller(&expected_id, "proj-1");
            assert!(threads::fencing_origin(&store, &moved_caller).is_none());
        }

        // `linked_target` must not route `t3_thread_handoff` or `t3_thread_import` away.
        assert!(matches!(
            linked_target(
                &*state,
                "t3_thread_handoff",
                &json!({ "environmentId": "env-other" }),
            ),
            Ok(None)
        ));
        assert!(matches!(
            linked_target(
                &*state,
                "t3_thread_import",
                &json!({ "environmentId": "env-other" }),
            ),
            Ok(None)
        ));
    }

    #[tokio::test]
    async fn t3_thread_handoff_checks_active_run_provider_and_uses_wire_id() {
        let (_dir, state) = setup().await;
        // Thread's current modelSelection is "claudeAgent", while the active run belongs to "codex".
        dispatch_orchestration_command(
            state.clone(),
            json!({
                "type": "thread.create",
                "commandId": "cmd:create:t-wire",
                "threadId": "t-wire",
                "projectId": "proj-1",
                "title": "Wire Run Thread",
                "modelSelection": { "instanceId": "claudeAgent", "model": "claude-opus-4-6" },
                "runtimeMode": "full-access",
                "interactionMode": "default",
                "branch": null,
                "worktreePath": null,
                "createdBy": "user",
                "creationSource": "web",
            }),
        )
        .await
        .unwrap();
        let codex_run = Run {
            id: uuid::Uuid::new_v4(),
            thread_id: "t-wire".into(),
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
            wire_id: Some("run:codex-1".into()),
            driver: Some("codex".into()),
            model_selection: Some(Box::new(json!({
                "instanceId": "codex",
                "model": "gpt-5"
            }))),
            output_schema: None,
            fresh_context: false,
            ordinal: Some(1),
            cancelled_in_queue: false,
            steering_restarts: 0,
        };
        state.commit(Event::RunStarted(codex_run)).await.unwrap();

        let mut claude_caller = thread_caller("t-wire", "proj-1");
        claude_caller
            .granted
            .thread
            .as_mut()
            .unwrap()
            .provider_instance_id = "claudeAgent".into();
        claude_caller.thread.as_mut().unwrap().provider_instance_id = "claudeAgent".into();

        // Even though the thread's default provider is "claudeAgent", the active run belongs to
        // "codex", so the "claudeAgent" caller must be rejected.
        let denied = call(&state, &claude_caller, "t3_thread_handoff", &json!({})).await;
        assert!(matches!(
            denied,
            Err(Refusal::Failure("invalid_request", _))
        ));

        // Now start a newer active run owned by "claudeAgent" with a custom wire_id.
        let claude_run = Run {
            id: uuid::Uuid::new_v4(),
            thread_id: "t-wire".into(),
            provider: "claudeAgent".into(),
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
            wire_id: Some("run:custom-wire-123".into()),
            driver: Some("claudeAgent".into()),
            model_selection: Some(Box::new(json!({
                "instanceId": "claudeAgent",
                "model": "claude-opus-4-6"
            }))),
            output_schema: None,
            fresh_context: false,
            ordinal: Some(2),
            cancelled_in_queue: false,
            steering_restarts: 0,
        };
        state.commit(Event::RunStarted(claude_run)).await.unwrap();

        let ok = call(&state, &claude_caller, "t3_thread_handoff", &json!({}))
            .await
            .unwrap_or_else(|e| match e {
                Refusal::Failure(c, m) => panic!("matching provider failed: {c}: {m}"),
                Refusal::Rpc(c, m) => panic!("matching provider rpc error: {c}: {m}"),
                Refusal::Text(m) | Refusal::Tagged(_, m) => {
                    panic!("matching provider text error: {m}")
                }
            });
        assert_eq!(ok["state"], "proposed");
        let store = state.store.read().await;
        let card = store.threads["t-wire"]
            .link_requests
            .iter()
            .find(|c| c["type"] == "handoff_request")
            .expect("handoff card");
        assert_eq!(card["runId"], "run:custom-wire-123");
    }

    #[tokio::test]
    async fn t3_thread_import_validates_inputs_serializes_concurrent_calls_and_enforces_mode_limit()
    {
        let (_dir, state) = setup().await;
        let caller = linked_caller("link-sess-r2", "auto");
        let base_payload = json!({
            "source": {
                "environmentId": "env-src",
                "threadId": "t-r2",
                "handoffId": "hf-r2-valid"
            },
            "projectId": "proj-1",
            "title": "Round 2 test",
            "modelSelection": { "instanceId": "codex", "model": "gpt-5" },
            "runtimeMode": "auto",
            "interactionMode": "default",
            "messages": [
                { "role": "user", "text": "hi", "createdAt": "2026-01-01T00:00:00.000Z" }
            ]
        });

        // Blank model, blank instanceId, and non-string instanceId return -32602.
        for bad_sel in [
            json!({ "instanceId": "codex", "model": "   " }),
            json!({ "instanceId": "   ", "model": "gpt-5" }),
            json!({ "instanceId": 123, "model": "gpt-5" }),
            json!({ "instanceId": null, "provider": "  ", "model": "gpt-5" }),
        ] {
            let mut p = base_payload.clone();
            p["modelSelection"] = bad_sel;
            assert!(matches!(
                call(&state, &caller, "t3_thread_import", &p).await,
                Err(Refusal::Rpc(-32602, _))
            ));
        }

        // Unsafe branch and handoffId return -32602.
        for bad_branch in ["--detach", "-f", "..", "a\\b"] {
            let mut p = base_payload.clone();
            p["branch"] = json!(bad_branch);
            assert!(matches!(
                call(&state, &caller, "t3_thread_import", &p).await,
                Err(Refusal::Rpc(-32602, _))
            ));
            let mut pb = base_payload.clone();
            pb["bundle"] = json!({
                "attachmentId": "pending-1",
                "branch": bad_branch,
                "tip": "abc",
                "snapshot": "def"
            });
            assert!(matches!(
                call(&state, &caller, "t3_thread_import", &pb).await,
                Err(Refusal::Rpc(-32602, _))
            ));
        }
        let mut bad_hid = base_payload.clone();
        bad_hid["source"]["handoffId"] = json!("../escape");
        assert!(matches!(
            call(&state, &caller, "t3_thread_import", &bad_hid).await,
            Err(Refusal::Rpc(-32602, _))
        ));

        // Two concurrent t3_thread_import calls for the same handoff serialize: exactly one
        // creates the thread (`created: true`) and the other observes the existing thread (`created: false`).
        let (res_a, res_b) = tokio::join!(
            call(&state, &caller, "t3_thread_import", &base_payload),
            call(&state, &caller, "t3_thread_import", &base_payload),
        );
        let a = res_a.unwrap_or_else(|_| panic!("concurrent import A failed"));
        let b = res_b.unwrap_or_else(|_| panic!("concurrent import B failed"));
        assert_eq!(a["threadId"], b["threadId"]);
        assert_ne!(a["created"], b["created"]);

        // If the destination user raises the thread's runtimeMode above the caller's DispatchModeLimit
        // before a retry with continuationPrompt, continuation dispatch is refused (runId: null).
        let tid = a["threadId"].as_str().unwrap().to_owned();
        {
            let mut store = state.store.write().await;
            store.threads.get_mut(&tid).unwrap().row["runtimeMode"] = json!("full-access");
        }
        let mut retry_cont = base_payload.clone();
        retry_cont["continuationPrompt"] = json!("Should not run above ceiling.");
        let retried = call(&state, &caller, "t3_thread_import", &retry_cont)
            .await
            .unwrap_or_else(|_| panic!("retry should still confirm the import"));
        assert_eq!(retried["created"], false);
        assert_eq!(retried["runId"], Value::Null);
        {
            let store = state.store.read().await;
            assert!(store.threads[&tid].runs.is_empty());
        }
    }

    #[tokio::test]
    async fn linked_callers_only_and_tool_search_forge_filtering_are_enforced() {
        let (_dir, state) = setup().await;
        let non_linked = thread_caller("t-1", "proj-1");
        let linked = linked_caller("link-sess-check", "auto");

        // Non-linked callers cannot invoke t3_thread_import even before schema/key validation.
        assert!(matches!(
            super::super::callable(&*state, &non_linked, "t3_thread_import"),
            Err(Refusal::Rpc(-32602, msg)) if msg.contains("t3_thread_import")
        ));
        assert!(super::super::callable(&*state, &linked, "t3_thread_import").is_ok());

        // tool_search respects hiddenWithoutForge.
        let without_forge = super::super::session::tool_search(
            &*state,
            &non_linked,
            &json!({"query": "pull_request_read"}),
            ToolExposureMode::DeferredProxy,
            false,
        )
        .unwrap_or_else(|_| panic!("tool_search without forge failed"));
        let names_without: Vec<&str> = without_forge["tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|t| t["name"].as_str())
            .collect();
        assert!(
            !names_without.contains(&"pull_request_read"),
            "unexpected forge tool without forge: {names_without:?}"
        );

        let with_forge = super::super::session::tool_search(
            &*state,
            &non_linked,
            &json!({"query": "pull_request_read"}),
            ToolExposureMode::DeferredProxy,
            true,
        )
        .unwrap_or_else(|_| panic!("tool_search with forge failed"));
        let names_with: Vec<&str> = with_forge["tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|t| t["name"].as_str())
            .collect();
        assert!(
            names_with.contains(&"pull_request_read"),
            "expected pull_request_read with forge: {names_with:?}"
        );
    }
}

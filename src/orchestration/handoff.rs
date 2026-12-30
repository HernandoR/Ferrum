//! Internal orchestration commands for thread handoffs, link-origin adoption,
//! workspace moves, and thread imports.
//!
//! Mirrors the reference's `Orchestrator.ts` handlers for:
//! - `handoff_request.record`
//! - `thread.handoff.update`
//! - `thread.link-origin.adopt`
//! - `thread.workspace.move`
//! - `thread.import`
use super::CommandHost;
use crate::{CommandReceipt, ConversationMessage, Event, Thread};
use serde_json::{json, Value};
use std::sync::Arc;

/// Keep the refusal tied to the command that observed the handoff. A later
/// read of the thread can see a different phase, or even a cancelled move.
#[derive(Debug)]
pub(super) struct ThreadMovedError {
    pub(super) state: &'static str,
    pub(super) label: String,
}

impl std::fmt::Display for ThreadMovedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let label = &self.label;
        if self.state == "departed" {
            write!(f, "This thread moved to {label}. Continue it there.")
        } else {
            write!(f, "This thread is moving to {label}.")
        }
    }
}

impl std::error::Error for ThreadMovedError {}

/// Refuses commands that mutate a thread while it is `departing` or after it
/// has `departed` to another environment (`refuseMovedThread` in the reference).
pub(super) fn refuse_moved_thread(row: &Value) -> Result<(), ThreadMovedError> {
    let state = match row["handoff"]["state"].as_str() {
        Some("departing") => "departing",
        Some("departed") => "departed",
        _ => return Ok(()),
    };
    let label = row["handoff"]["label"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or("another environment");
    Err(ThreadMovedError {
        state,
        label: label.to_owned(),
    })
}

pub(super) fn is_active_or_queued_run(run: &crate::Run) -> bool {
    matches!(
        run.status.as_str(),
        "preparing" | "queued" | "starting" | "running" | "waiting"
    )
}

pub(crate) fn has_pending_runtime_request(thread: &Thread) -> bool {
    let from_row = thread
        .stored_row()
        .get("runtimeRequests")
        .and_then(Value::as_array)
        .is_some_and(|reqs| reqs.iter().any(|r| r["status"] == "pending"));
    if from_row {
        return true;
    }
    thread
        .projection()
        .get("runtimeRequests")
        .and_then(Value::as_array)
        .is_some_and(|reqs| reqs.iter().any(|r| r["status"] == "pending"))
}

/// Returns all `handoff_request` turn items on `thread`, merging persisted
/// `statev2` turn items with any newer in-memory `link_requests` updates.
pub(crate) fn handoff_request_cards(thread: &Thread) -> Vec<Value> {
    let mut cards: Vec<Value> = thread.with_stored_turn_items(|items| {
        items
            .iter()
            .filter(|item| item["type"] == "handoff_request")
            .cloned()
            .collect()
    });
    for card in &thread.link_requests {
        if card["type"] != "handoff_request" {
            continue;
        }
        match cards
            .iter_mut()
            .find(|existing| existing["id"] == card["id"])
        {
            Some(existing) => *existing = card.clone(),
            None => cards.push(card.clone()),
        }
    }
    cards
}

/// `handoff_request.record`, internal to the server: records or updates a
/// `handoff_request` card in a thread (`dispatchHandoffRequestRecord`).
pub(super) async fn record_handoff_request<H: CommandHost>(
    state: Arc<H>,
    command: &Value,
    receipt: &CommandReceipt,
) -> anyhow::Result<u64> {
    let thread_id = command["threadId"].as_str().unwrap_or_default().to_owned();
    let run_id = command["runId"].as_str().unwrap_or_default();
    let card_id = command["turnItemId"].as_str().unwrap_or_default();
    let status = command["handoffStatus"].as_str().unwrap_or_default();
    let pending = status == "pending";
    let card = {
        let store = state.store.read().await;
        let thread = store
            .threads
            .get(&thread_id)
            .ok_or_else(|| anyhow::anyhow!("thread not found"))?;
        let existing_cards = handoff_request_cards(thread);
        let existing = existing_cards.iter().find(|c| c["id"] == card_id);
        if existing.is_some_and(|c| c["type"] != "handoff_request" || c["runId"] != run_id) {
            anyhow::bail!("Turn item {card_id} is not a move request of run {run_id}.");
        }
        if let Some(existing) = existing {
            if existing["handoffStatus"] != "pending" {
                if status == "declined" {
                    anyhow::bail!("This request to move the thread was already answered.");
                }
                None
            } else if pending {
                None
            } else {
                Some(build_handoff_card(
                    thread,
                    command,
                    Some(existing),
                    &thread_id,
                    run_id,
                    card_id,
                    status,
                )?)
            }
        } else {
            Some(build_handoff_card(
                thread, command, None, &thread_id, run_id, card_id, status,
            )?)
        }
    };
    let event = match card {
        Some(card) => Event::LinkRequestRecorded {
            thread_id: thread_id.clone(),
            card,
        },
        None => Event::CommandDispatched {
            command_id: receipt.command_id.clone(),
            command_type: "handoff_request.record".into(),
            thread_id: Some(thread_id.clone()),
            payload: command.clone(),
        },
    };
    Ok(state
        .commit_receipted(event, Some(receipt.clone()))
        .await?
        .id)
}

fn build_handoff_card(
    thread: &Thread,
    command: &Value,
    existing: Option<&Value>,
    thread_id: &str,
    run_id: &str,
    card_id: &str,
    status: &str,
) -> anyhow::Result<Value> {
    let run = thread
        .runs
        .iter()
        .find(|run| run.id.to_string() == run_id || run.wire_id() == run_id)
        .ok_or_else(|| anyhow::anyhow!("Run {run_id} does not exist."))?;
    let ids = thread.provider_run_ids(run);
    let expected_root = ids.as_ref().map(|ids| ids.root_node.as_str());
    let supplied_node = command["nodeId"].as_str();
    if existing.is_none() && expected_root.is_some() && expected_root != supplied_node {
        anyhow::bail!(
            "Node {} is not the root of run {run_id}.",
            supplied_node.unwrap_or_default()
        );
    }
    let pending = status == "pending";
    let at = crate::thread_projection::iso(crate::now());
    let keep = |key: &str, fallback: Value| existing.map_or(fallback, |c| c[key].clone());
    let mut card = json!({
        "id": card_id,
        "threadId": thread_id,
        "runId": run_id,
        "nodeId": keep("nodeId", command["nodeId"].clone()),
        "providerThreadId": keep("providerThreadId", json!(ids.as_ref().map(|i| i.provider_thread.clone()))),
        "providerTurnId": keep("providerTurnId", json!(ids.as_ref().map(|i| i.provider_turn.clone()))),
        "nativeItemRef": null,
        "parentItemId": null,
        "status": match status {
            "pending" => "waiting",
            "accepted" => "completed",
            _ => "cancelled",
        },
        "title": "Move this thread",
        "startedAt": keep("startedAt", json!(at)),
        "completedAt": if pending { Value::Null } else { json!(at) },
        "updatedAt": at,
        "type": "handoff_request",
        "handoffStatus": status,
    });
    for field in [
        "environmentId",
        "label",
        "projectId",
        "continuationPrompt",
        "acceptedEnvironmentId",
        "acceptedLabel",
    ] {
        if let Some(value) = command.get(field).filter(|v| !v.is_null()) {
            card[field] = value.clone();
        } else if let Some(value) = existing.and_then(|c| c.get(field)).filter(|v| !v.is_null()) {
            card[field] = value.clone();
        }
    }
    if let Some(ordinal) = existing
        .and_then(|c| c.get("ordinal"))
        .filter(|v| v.is_u64())
    {
        card["ordinal"] = ordinal.clone();
    }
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
    Ok(card)
}

/// `thread.handoff.update`, internal to the server: transitions a thread's
/// `handoff` state with optimistic concurrency on `expected`
/// (`dispatchThreadHandoffUpdate`).
pub(super) async fn update_handoff<H: CommandHost>(
    state: Arc<H>,
    command: &Value,
    receipt: &CommandReceipt,
) -> anyhow::Result<u64> {
    let thread_id = command["threadId"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("Missing thread id."))?
        .to_owned();
    let expected = command.get("expected").and_then(Value::as_str);
    let next_handoff = command.get("handoff").filter(|v| !v.is_null());
    let next_state = next_handoff.and_then(|h| h["state"].as_str());
    let accept_request_id = command.get("acceptRequestId").and_then(Value::as_str);
    let now_iso = crate::thread_projection::iso(crate::now());

    let (accepted_card, patched_row) = {
        let store = state.store.read().await;
        let thread = store
            .threads
            .get(&thread_id)
            .ok_or_else(|| anyhow::anyhow!("thread not found"))?;
        let mut row = thread.stored_row();
        if !row["deletedAt"].is_null() {
            anyhow::bail!("Thread {thread_id} is deleted.");
        }
        let current = row.get("handoff").and_then(|h| h["state"].as_str());
        if current != expected {
            match current {
                None => anyhow::bail!("This thread is not being moved."),
                Some(state_name) => anyhow::bail!(
                    "This thread's move is {state_name}, not {}.",
                    expected.unwrap_or("absent")
                ),
            }
        }
        if next_state == Some("departing") && thread.runs.iter().any(is_active_or_queued_run) {
            anyhow::bail!("A thread moves only while no turn runs or waits on it.");
        }
        let accepted_card = if let Some(request_id) = accept_request_id {
            if !matches!(next_state, Some("pending" | "departing")) {
                anyhow::bail!("A move request can only be accepted when starting a move.");
            }
            let cards = handoff_request_cards(thread);
            let request = cards
                .iter()
                .find(|c| c["id"] == request_id)
                .filter(|c| c["type"] == "handoff_request" && c["handoffStatus"] == "pending")
                .ok_or_else(|| {
                    anyhow::anyhow!("This request to move the thread was already answered.")
                })?;
            let run_id = request["runId"].as_str().unwrap_or_default();
            if !thread
                .runs
                .iter()
                .any(|run| run.id.to_string() == run_id || run.wire_id() == run_id)
            {
                anyhow::bail!("The move request's run no longer exists.");
            }
            let mut card = request.clone();
            card["handoffStatus"] = json!("accepted");
            card["status"] = json!("completed");
            card["completedAt"] = json!(now_iso);
            card["updatedAt"] = json!(now_iso);
            if let Some(h) = next_handoff {
                card["acceptedEnvironmentId"] = h["environmentId"].clone();
                card["acceptedLabel"] = h["label"].clone();
            }
            Some(card)
        } else {
            None
        };

        match next_handoff {
            Some(handoff) => row["handoff"] = handoff.clone(),
            None => row["handoff"] = Value::Null,
        }
        row["updatedAt"] = json!(now_iso);
        (accepted_card, row)
    };

    if let Some(card) = accepted_card {
        state
            .commit(Event::LinkRequestRecorded {
                thread_id: thread_id.clone(),
                card,
            })
            .await?;
    }
    let seq = state
        .commit_receipted(
            Event::ThreadPatched {
                thread_id: thread_id.clone(),
                patch: json!({"row": patched_row}),
            },
            Some(receipt.clone()),
        )
        .await?
        .id;

    // Resuming from a cancelled/failed pending handoff releases any queued runs held behind it.
    if expected == Some("pending") && matches!(next_state, None | Some("failed")) {
        let _ = super::start_next_queued(&state, receipt, &thread_id).await;
    }
    Ok(seq)
}

/// `thread.link-origin.adopt`, internal to the server: lifts the link fence
/// from a thread moved here over a limited link (`dispatchThreadLinkOriginAdopt`).
pub(super) async fn adopt_link_origin<H: CommandHost>(
    state: Arc<H>,
    command: &Value,
    receipt: &CommandReceipt,
) -> anyhow::Result<u64> {
    let thread_id = command["threadId"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("Missing thread id."))?
        .to_owned();
    let patch_row = {
        let store = state.store.read().await;
        let thread = store
            .threads
            .get(&thread_id)
            .ok_or_else(|| anyhow::anyhow!("thread not found"))?;
        let mut row = thread.stored_row();
        if !row["deletedAt"].is_null() {
            anyhow::bail!("Thread {thread_id} is deleted.");
        }
        if !row["linkOrigin"].is_object() || row["linkOrigin"]["adopted"] == true {
            None
        } else {
            row["linkOrigin"]["adopted"] = json!(true);
            row["updatedAt"] = json!(crate::thread_projection::iso(crate::now()));
            Some(row)
        }
    };
    let event = match patch_row {
        Some(row) => Event::ThreadPatched {
            thread_id,
            patch: json!({"row": row}),
        },
        None => Event::CommandDispatched {
            command_id: receipt.command_id.clone(),
            command_type: "thread.link-origin.adopt".into(),
            thread_id: Some(thread_id),
            payload: command.clone(),
        },
    };
    Ok(state
        .commit_receipted(event, Some(receipt.clone()))
        .await?
        .id)
}

/// `thread.workspace.move`, internal to the server: moves a thread to another
/// project/worktree directory and detaches its provider session so the next
/// turn starts in the new working directory.
pub(super) async fn move_workspace<H: CommandHost>(
    state: Arc<H>,
    command: &Value,
    receipt: &CommandReceipt,
) -> anyhow::Result<u64> {
    let thread_id = command["threadId"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("Missing thread id."))?
        .to_owned();
    let project_id = command["projectId"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("Missing projectId."))?
        .to_owned();
    let worktree_path = command
        .get("worktreePath")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let expected_project_id = command
        .get("expectedProjectId")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("Missing expectedProjectId."))?;
    let expected_worktree_path = command.get("expectedWorktreePath").and_then(Value::as_str);

    let (patched_row, new_cwd) = {
        let store = state.store.read().await;
        let thread = store
            .threads
            .get(&thread_id)
            .ok_or_else(|| anyhow::anyhow!("Thread is unavailable."))?;
        let mut row = thread.stored_row();
        if !row["deletedAt"].is_null() {
            anyhow::bail!("Thread is unavailable.");
        }
        refuse_moved_thread(&row)?;
        if row["lineage"]["sideChat"] == true && thread.project_id != project_id {
            anyhow::bail!("Side chats cannot change projects.");
        }
        let current_worktree = row["worktreePath"].as_str();
        if thread.project_id != expected_project_id || current_worktree != expected_worktree_path {
            anyhow::bail!("The thread's workspace changed. Try again.");
        }
        if !row["archivedAt"].is_null() || row["lineage"]["relationshipToParent"] == "subagent" {
            anyhow::bail!("Only active threads outside a subagent session can change workspace.");
        }
        if row.get("handoff").and_then(|h| h["state"].as_str()) == Some("pending") {
            anyhow::bail!("Cancel the current machine move before changing workspace.");
        }
        if thread.runs.iter().any(is_active_or_queued_run) || has_pending_runtime_request(thread) {
            anyhow::bail!("Finish or stop the thread's current work before moving it.");
        }
        if state
            .checkpoint_pending
            .lock()
            .unwrap()
            .contains_key(&thread_id)
        {
            anyhow::bail!("This thread is still saving a checkpoint. Try again after it finishes.");
        }
        let target_project = store
            .projects
            .get(&project_id)
            .ok_or_else(|| anyhow::anyhow!("The destination project is unavailable."))?;
        if let Some(proj_row) = store.project_rows.get(&project_id) {
            if !proj_row["deletedAt"].is_null() || !proj_row["archivedAt"].is_null() {
                anyhow::bail!("The destination project is unavailable.");
            }
        }
        let new_cwd = worktree_path
            .clone()
            .unwrap_or_else(|| target_project.path.clone());
        #[cfg(feature = "native")]
        if !std::path::Path::new(&new_cwd).is_dir() {
            anyhow::bail!("The destination directory is unavailable: {new_cwd}");
        }
        let workspace_changed =
            project_id != thread.project_id || worktree_path.as_deref() != current_worktree;
        if workspace_changed {
            let at = crate::thread_projection::iso(crate::now());
            row["projectId"] = json!(project_id);
            row["worktreePath"] = match &worktree_path {
                Some(path) => json!(path),
                None => Value::Null,
            };
            row["branch"] = Value::Null;
            row["branchPullRequest"] = Value::Null;
            row["updatedAt"] = json!(at);
        }
        (row, new_cwd)
    };

    super::detach_session(&state, &thread_id, "Workspace changed.", true).await?;

    Ok(state
        .commit_receipted(
            Event::ThreadPatched {
                thread_id,
                patch: json!({
                    "project_id": project_id,
                    "cwd": new_cwd,
                    "row": patched_row,
                }),
            },
            Some(receipt.clone()),
        )
        .await?
        .id)
}

/// `thread.import`, internal to the server: atomically creates an imported
/// thread with its run-less conversation history (`historyOrigin: "v1_import"`).
pub(super) async fn import_thread<H: CommandHost>(
    state: Arc<H>,
    command: &Value,
    receipt: &CommandReceipt,
) -> anyhow::Result<u64> {
    let thread_id = command["threadId"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("thread.import requires threadId"))?
        .to_owned();
    let project_id = command["projectId"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("thread.import requires projectId"))?
        .to_owned();
    let title = command["title"]
        .as_str()
        .unwrap_or("Imported thread")
        .to_owned();
    let cwd = {
        let store = state.store.read().await;
        if store.threads.contains_key(&thread_id) {
            return Ok(state
                .commit_receipted(
                    Event::CommandDispatched {
                        command_id: receipt.command_id.clone(),
                        command_type: "thread.import".into(),
                        thread_id: Some(thread_id),
                        payload: command.clone(),
                    },
                    Some(receipt.clone()),
                )
                .await?
                .id);
        }
        let project_cwd = store
            .projects
            .get(&project_id)
            .map(|p| p.path.clone())
            .unwrap_or_default();
        command
            .get("worktreePath")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or(project_cwd)
    };
    let at_ms = crate::now();
    let at_iso = crate::thread_projection::iso(at_ms);
    let mut row = crate::thread_projection::created(command, &at_iso);
    row["historyOrigin"] = json!("v1_import");

    let mut messages = Vec::new();
    for (index, msg) in command["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        let role = msg["role"].as_str().unwrap_or("user");
        let text = msg["text"].as_str().unwrap_or_default();
        let created_iso = msg["createdAt"].as_str().unwrap_or(&at_iso);
        let created_ms = time::OffsetDateTime::parse(
            created_iso,
            &time::format_description::well_known::Rfc3339,
        )
        .ok()
        .map(|dt| (dt.unix_timestamp_nanos() / 1_000_000).max(0) as u64)
        .unwrap_or(at_ms);
        messages.push(ConversationMessage {
            id: format!("{thread_id}:{index:06}"),
            role: role.to_owned(),
            content: text.to_owned(),
            created_at: created_ms,
            creation_source: Some("server".to_owned()),
            scheduled_task_id: None,
            follows_thread_selection: false,
            notification: None,
            steer: None,
            wire: Some(Box::new(json!({
                "createdBy": if role == "user" { "user" } else { "agent" },
                "creationSource": "server",
                "createdAt": created_iso,
                "updatedAt": created_iso,
            }))),
        });
    }

    let thread = Thread {
        row,
        id: thread_id,
        project_id,
        title,
        cwd,
        status: "idle".into(),
        messages,
        runs: vec![],
        created_at: at_ms,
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
    Ok(state
        .commit_receipted(Event::ThreadCreated(thread), Some(receipt.clone()))
        .await?
        .id)
}

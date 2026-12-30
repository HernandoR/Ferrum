use crate::{auth_service, Store, Thread};
use serde_json::{json, Map, Value};

pub(crate) const APP_FIELDS: &[&str] =
    include!(concat!(env!("OUT_DIR"), "/OrchestrationV2AppThread.rs"));
const SHELL_FIELDS: &[&str] = include!(concat!(env!("OUT_DIR"), "/OrchestrationV2ThreadShell.rs"));

/// Orders `OrchestrationV2AppThread` fields, omitting optional object fields
/// (`group`, `toolOverrides`) when null or absent.
fn ordered_app_thread(row: &Value) -> Value {
    let mut out = Map::new();
    for &k in APP_FIELDS {
        if let Some(v) = row.get(k) {
            if matches!(k, "group" | "toolOverrides") && !v.is_object() {
                continue;
            }
            out.insert(k.to_string(), v.clone());
        }
    }
    Value::Object(out)
}

/// `withMessageSenderNote`: `text` as the provider reads it, after a line
/// saying who sent `message` (a projected message row) when a person did not
/// type it. Only this provider copy expands the composer references.
/// Text starting with a slash command or a skill mention such as
/// `$deploy` stays as sent, since providers parse those from the start.
pub(crate) fn with_message_sender_note(message: &Value, text: &str) -> String {
    use std::sync::LazyLock;
    static LEADING_COMMAND: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(r"^\s*(?:/|\p{Sc}[a-zA-Z0-9:_-]*[a-zA-Z])").expect("pattern")
    });
    let text = crate::composer_context::project(text, &message["context"]);
    let quoted = |value: &Value| serde_json::to_string(value).unwrap_or_default();
    let agent = message["createdBy"] == "agent";
    let linked = &message["linkedSender"];
    let note = if agent && linked.is_object() {
        Some(format!(
            "[T3 Code: the agent in T3 thread {} on linked environment {} sent this message, not the user.]",
            quoted(&linked["threadId"]),
            quoted(&linked["environmentId"])
        ))
    } else if agent && message["senderThreadId"].is_string() {
        Some(format!(
            "[T3 Code: the agent in T3 thread {} sent this message, not the user.]",
            quoted(&message["senderThreadId"])
        ))
    } else if message["scheduledTaskId"].is_string() {
        Some(format!(
            "[T3 Code: scheduled task {} sent this prompt, not the user typing in this chat.]",
            quoted(&message["scheduledTaskId"])
        ))
    } else if agent && message["creationSource"] == "mcp" {
        Some("[T3 Code: this message came through T3 Code's tools, not from the user typing in this chat.]".to_owned())
    } else {
        None
    };
    match note {
        Some(note) if !LEADING_COMMAND.is_match(&text) => {
            if text.is_empty() {
                note
            } else {
                format!("{note}\n\n{text}")
            }
        }
        _ => text.into_owned(),
    }
}

/// The attachments a message carries, as its wire fields keep them.
pub(crate) fn message_attachments(message: &crate::ConversationMessage) -> Value {
    message
        .wire
        .as_ref()
        .and_then(|wire| wire.get("attachments"))
        .filter(|attachments| attachments.is_array())
        .cloned()
        .unwrap_or_else(|| json!([]))
}

/// An event time (milliseconds since the epoch) as the reference writes it:
/// ISO 8601 with three digits of milliseconds and `Z`, as Effect's
/// `DateTime.formatIso` gives.
pub(crate) fn iso(millis: u64) -> String {
    auth_service::iso(i64::try_from(millis).unwrap_or(i64::MAX))
}

/// JavaScript's encodeURIComponent, which the reference uses to nest ids in ids.
pub(crate) fn uri_component(value: &str) -> String {
    const RESERVED: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
        .remove(b'-')
        .remove(b'_')
        .remove(b'.')
        .remove(b'!')
        .remove(b'~')
        .remove(b'*')
        .remove(b'\'')
        .remove(b'(')
        .remove(b')');
    percent_encoding::utf8_percent_encode(value, RESERVED).to_string()
}

fn merge(target: &mut Value, fields: Value) {
    if let (Some(target), Value::Object(fields)) = (target.as_object_mut(), fields) {
        target.extend(fields);
    }
}

/// A queued run, whose message waits to be sent out of the timeline.
fn queued(run: &crate::Run) -> bool {
    run.status == "queued"
}

/// The role of a message the server sent as a notification: the prompt that
/// continues a run a restart cut off.
pub(crate) const NOTIFICATION_ROLE: &str = "notification";
/// How many of its run's provider items a link card was asked after, kept on
/// the stored card and left out of the projection.
pub(crate) const LINK_CARD_POSITION: &str = "afterProviderItems";

/// The reference's run statuses; older stores can hold others.
pub(crate) fn run_status(status: &str) -> &'static str {
    match status {
        "preparing" => "preparing",
        "queued" => "queued",
        "starting" => "starting",
        "running" => "running",
        "waiting" => "waiting",
        "completed" => "completed",
        "interrupted" => "interrupted",
        "cancelled" => "cancelled",
        "rolled_back" => "rolled_back",
        _ => "failed",
    }
}

/// Drops from `projection` each delegated or provider wake's message (a Codex subagent's
/// `message_text` wake is the server's) whose run has ended, as the reference's snapshot window reads only the messages its
/// turn items name and those of live runs.
fn window_messages(projection: &mut Value) {
    let live: std::collections::HashSet<String> = projection["runs"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|run| {
            matches!(
                run["status"].as_str(),
                Some("queued" | "preparing" | "starting" | "running" | "waiting")
            )
        })
        .filter_map(|run| run["id"].as_str().map(str::to_owned))
        .collect();
    if let Some(messages) = projection["messages"].as_array_mut() {
        messages.retain(|message| {
            let wake = message["delegatedCompletion"].is_object()
                || (message["role"] == "user"
                    && message["createdBy"] == "agent"
                    && matches!(
                        message["creationSource"].as_str(),
                        Some("provider" | "server")
                    )
                    && message["notification"].is_object());
            !wake
                || message["runId"]
                    .as_str()
                    .is_some_and(|run| live.contains(run))
        });
    }
}

/// Whether `message` delivers delegated tasks' results to their parent.
pub(crate) fn delegated_delivery(message: &crate::ConversationMessage) -> bool {
    message
        .wire
        .as_ref()
        .is_some_and(|wire| wire["delegatedCompletion"].is_object())
}

/// A provider's continuation run's message (`creationSource: "provider"`),
/// which the reference records as the agent's user message carrying its
/// notification.
pub(crate) fn provider_continuation(message: &crate::ConversationMessage) -> bool {
    message.role == NOTIFICATION_ROLE && message.creation_source.as_deref() == Some("provider")
}

/// A continuation whose text is its message (`message_text`, a Codex subagent's result that
/// wakes its idle parent): the server's (`creationSource: "server"`), sent as the agent's
/// message with the notification naming what woke it, which the reference records as the
/// agent's user message too. A link request's answer, the server's as well, sends no agent
/// message.
pub(crate) fn server_continuation(message: &crate::ConversationMessage) -> bool {
    message.role == NOTIFICATION_ROLE
        && message.creation_source.as_deref() == Some("server")
        && message
            .wire
            .as_ref()
            .is_some_and(|wire| wire["createdBy"] == "agent" && wire["notification"].is_object())
}

/// A notification the reference also records as the agent's message: a
/// delegated task's delivery or a provider's continuation.
pub(crate) fn agent_notification(message: &crate::ConversationMessage) -> bool {
    delegated_delivery(message) || provider_continuation(message) || server_continuation(message)
}

fn message_role(role: &str) -> &'static str {
    match role {
        "assistant" => "assistant",
        "system" => "system",
        _ => "user",
    }
}

/// The thread's model selection; rows from before selections were stored name no model.
fn model_selection(row: &Value) -> Value {
    if row["modelSelection"]["instanceId"].is_string() && row["modelSelection"]["model"].is_string()
    {
        return row["modelSelection"].clone();
    }
    json!({"instanceId":row["providerInstanceId"].as_str().unwrap_or("codex"),"model":"default"})
}

/// The reference's dedupeSnapshotBodies: a message item repeats its message's text, so the
/// item carries `textOmitted` instead and the client restores the text from the message;
/// a subagent item likewise drops the prompt and result its task carries.
fn dedupe_bodies(projection: &mut Value) {
    let texts: std::collections::HashMap<String, String> = projection["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|m| Some((m["id"].as_str()?.to_owned(), m["text"].as_str()?.to_owned())))
        .collect();
    let subagents: std::collections::HashMap<String, Value> = projection["subagents"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|t| Some((t["id"].as_str()?.to_owned(), t.clone())))
        .collect();
    let dedupe = |item: &mut Value| {
        // `dedupeSubagentBodies`: a prompt or result its task record repeats.
        if item["type"] == "subagent" {
            let Some(task) = item["subagentId"].as_str().and_then(|id| subagents.get(id)) else {
                return;
            };
            if item["prompt"].as_str().is_some_and(|p| !p.is_empty())
                && task["prompt"] == item["prompt"]
            {
                item["prompt"] = json!("");
                item["promptOmitted"] = json!(true);
            }
            if !item["result"].is_null() && task["result"] == item["result"] {
                item["result"] = Value::Null;
                item["resultOmitted"] = json!(true);
            }
            return;
        }
        if !matches!(
            item["type"].as_str(),
            Some("user_message" | "assistant_message")
        ) {
            return;
        }
        let text = item["text"].as_str().unwrap_or_default();
        if !text.is_empty()
            && item["messageId"]
                .as_str()
                .and_then(|id| texts.get(id))
                .map(String::as_str)
                == Some(text)
        {
            item["text"] = json!("");
            item["textOmitted"] = json!(true);
        }
    };
    if let Some(items) = projection["turnItems"].as_array_mut() {
        items.iter_mut().for_each(dedupe);
    }
    if let Some(rows) = projection["visibleTurnItems"].as_array_mut() {
        rows.iter_mut().for_each(|row| dedupe(&mut row["item"]));
    }
}

/// The id of a thread's root checkpoint scope, as the reference names it.
pub(crate) fn checkpoint_scope_id(thread_id: &str) -> String {
    format!(
        "checkpoint-scope:thread:{}:name:root",
        uri_component(thread_id)
    )
}

/// The id of the checkpoint scope of a repository the thread works in (`repository:<path>`).
pub(crate) fn repository_scope_id(thread_id: &str, repository_path: &str) -> String {
    format!(
        "checkpoint-scope:thread:{}:name:{}",
        uri_component(thread_id),
        uri_component(&format!("repository:{repository_path}"))
    )
}

/// The id of a scope's checkpoint at `ordinal`.
pub(crate) fn scope_checkpoint_id(scope_id: &str, ordinal: u64) -> String {
    format!(
        "checkpoint:scope:{}:name:{ordinal}",
        uri_component(scope_id)
    )
}

/// The prefix of the Git refs the reference keeps a checkpoint scope's
/// snapshots under, one per ordinal (`checkpointRefForScopeOrdinal`).
pub(crate) fn scope_checkpoint_ref_prefix(scope_id: &str) -> String {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
    use sha2::{Digest as _, Sha256};
    let key = hex::encode(&Sha256::digest(scope_id)[..16]);
    format!(
        "refs/t3/orchestration-v2/checkpoints/{}/ordinal/",
        URL_SAFE_NO_PAD.encode(key)
    )
}

/// A checkpoint's `ref`: its snapshot tree, or, when nothing was captured (a
/// folder that is no Git repository), the ref the reference names it by. The
/// contract's `CheckpointRef` is never empty, and a client refuses a thread
/// whose projection holds an empty one.
fn checkpoint_ref(tree: &str, scope_id: &str, ordinal: u64) -> String {
    if tree.is_empty() {
        format!("{}{ordinal}", scope_checkpoint_ref_prefix(scope_id))
    } else {
        tree.to_owned()
    }
}

/// The snapshot tree a stored checkpoint names: none for a missing one, whose
/// `ref` is only the reference's ref name (`checkpoint_ref`).
fn stored_checkpoint_tree(checkpoint: &Value) -> String {
    if checkpoint["status"] == "missing" {
        return String::new();
    }
    checkpoint["ref"].as_str().unwrap_or_default().to_owned()
}

/// The id of a thread's checkpoint after `turn_count` turns.
pub(crate) fn checkpoint_id(thread_id: &str, turn_count: u64) -> String {
    format!(
        "checkpoint:scope:{}:name:{turn_count}",
        uri_component(&checkpoint_scope_id(thread_id))
    )
}

pub(crate) fn created(command: &Value, at: &str) -> Value {
    let mut row = json!({"createdBy":command["createdBy"],"creationSource":command["creationSource"],
        "id":command["threadId"],"projectId":command["projectId"],"title":command["title"],
        "providerInstanceId":command["modelSelection"]["instanceId"],"modelSelection":command["modelSelection"],
        "runtimeMode":command["runtimeMode"],"interactionMode":command["interactionMode"],
        "branch":command["branch"],"worktreePath":command["worktreePath"],
        "pullRequests":[],
        "activeProviderThreadId":null,"lineage":{"parentThreadId":null,"relationshipToParent":null,"rootThreadId":command["threadId"]},
        "forkedFrom":null,"createdAt":at,"updatedAt":at,"archivedAt":null,"settledOverride":null,
        "settledAt":null,"snoozedUntil":null,"snoozedAt":null,"lastVisitedAt":null,"deletedAt":null});
    // Work a link started carries that link (`linkOrigin`), and with it where a
    // link's delegation or workflow run came from; without one those are dropped.
    if command["linkOrigin"].is_object() {
        for key in ["linkOrigin", "delegatedFrom", "workflowRun"] {
            if command[key].is_object() {
                row[key] = command[key].clone();
            }
        }
    }
    if let Some(raw_overrides) = command.get("toolOverrides") {
        if let Ok(normalized) = crate::mcp_gateway::validate_tool_overrides(raw_overrides) {
            row["toolOverrides"] = normalized;
        }
    }
    row
}

/// A prompt's item fields, with who sent it.
#[inline(never)]
fn user_message_fields(message: &crate::ConversationMessage) -> Value {
    let mut fields = json!({
        "type": "user_message",
        "createdBy": "user",
        "creationSource": message.creation_source.as_deref().unwrap_or("web"),
        "messageId": message.id,
        "inputIntent": "turn_start",
        "text": message.content,
        "attachments": message_attachments(message)
    });
    sent_by(&mut fields, message);
    fields
}

/// Who sent a user message, on its item: an agent's message names itself and
/// the thread it came from, as the reference's item records them.
fn sent_by(fields: &mut Value, message: &crate::ConversationMessage) {
    let Some(wire) = message.wire.as_deref() else {
        return;
    };
    if wire["createdBy"].is_string() {
        fields["createdBy"] = wire["createdBy"].clone();
    }
    for key in [
        "senderThreadId",
        "linkedSender",
        "idleCompaction",
        "context",
    ] {
        if !wire[key].is_null() {
            fields[key] = wire[key].clone();
        }
    }
}

impl Thread {
    /// The ordinal the thread's next run takes: one past its highest
    /// (`nextRunOrdinal`), so a run's number is never reused.
    pub(crate) fn next_run_ordinal(&self) -> usize {
        self.runs
            .iter()
            .enumerate()
            .map(|(index, run)| run.ordinal_at(index))
            .max()
            .unwrap_or(0) as usize
            + 1
    }

    /// A run cancelled while it waited in the queue (`cancelledBeforeStart`):
    /// it has no start, and a snapshot leaves it out.
    pub(crate) fn cancelled_before_start(&self, run: &crate::Run) -> bool {
        run.status == "cancelled" && run.cancelled_in_queue
    }
    /// Each run as `OrchestrationV2Run`. Runs have no provider records here, so the ids of
    /// those (provider thread, root node, attempt, checkpoint) are null.
    fn run_rows(&self, row: &Value) -> Vec<Value> {
        let selection = model_selection(row);
        let instance = row["providerInstanceId"]
            .as_str()
            .or(selection["instanceId"].as_str())
            .unwrap_or("codex")
            .to_owned();
        let mut queue_position = 0;
        self.runs
            .iter()
            .enumerate()
            .map(|(index, run)| {
                let (status, ended_at) = self.projected_run_status(run);
                let waiting = matches!(status, "queued" | "preparing" | "starting");
                let requested_at = self
                    .messages
                    .iter()
                    .find(|message| Some(&message.id) == run.user_message_id.as_ref())
                    .map_or(run.started_at, |message| message.created_at);
                let mut out = json!({
                    "id": run.wire_id(),
                    "threadId": self.id,
                    "ordinal": run.ordinal_at(index),
                    // Each run names the instance it ran on (a switch changes it).
                    "providerInstanceId": run
                        .model_selection
                        .as_deref()
                        .and_then(|selection| selection["instanceId"].as_str())
                        .unwrap_or(&instance),
                    "modelSelection": run.model_selection.as_deref().unwrap_or(&selection),
                    "providerThreadId": null,
                    "userMessageId": run.user_message_id.clone().filter(|id| !id.trim().is_empty()).unwrap_or_else(|| run.wire_id()),
                    "rootNodeId": null,
                    "activeAttemptId": null,
                    "status": status,
                    "queuePosition": null,
                    "requestedAt": iso(requested_at),
                    "startedAt": if waiting || self.cancelled_before_start(run) || self.failed_before_turn(run.id) {
                        Value::Null
                    } else {
                        iso(run.started_at).into()
                    },
                    "completedAt": ended_at.map(iso),
                    "checkpointId": null,
                    "contextHandoffId": null
                });
                // A merge-back's delta, or a provider switch's handoff, is
                // the run's handoff.
                if let Some(handoff) = self
                    .context_handoffs
                    .iter()
                    .find(|handoff| handoff["targetRunId"] == out["id"] && run_handoff(handoff))
                {
                    out["contextHandoffId"] = handoff["id"].clone();
                }
                let turn_count = index as u64 + 1;
                if self
                    .checkpoints
                    .iter()
                    .any(|c| !c.is_baseline() && c.turn_count == turn_count)
                {
                    out["checkpointId"] = json!(checkpoint_id(&self.id, turn_count));
                }
                // A steering restart's message is what the run runs now.
                if let Some(attempt) = self
                    .provider
                    .superseded
                    .get(&run.id)
                    .and_then(|attempts| attempts.last())
                {
                    out["userMessageId"] = json!(attempt.next_message_id);
                }
                if let Some(ids) = self.provider_run_ids(run) {
                    out["providerThreadId"] = json!(ids.provider_thread);
                    out["rootNodeId"] = json!(ids.root_node);
                    out["activeAttemptId"] = json!(ids.attempt);
                } else if let Some(ids) = self
                    .queued_run_ids(run)
                    .or_else(|| self.starting_run_ids(run))
                {
                    out["providerThreadId"] = json!(ids.provider_thread);
                    out["rootNodeId"] = json!(ids.root_node);
                    out["activeAttemptId"] = json!(ids.attempt);
                }
                if let Some(source) = run.restart_continuation_of {
                    let source_wire_id = self
                        .runs
                        .iter()
                        .find(|r| r.id == source)
                        .map(|r| r.wire_id())
                        .unwrap_or_else(|| source.to_string());
                    out["restartContinuationOfRunId"] = json!(source_wire_id);
                    out["workStartedAt"] = json!(iso(self.work_started_at(run)));
                }
                if let Some(schema) = &run.output_schema {
                    out["outputSchema"] = (**schema).clone();
                }
                if run.fresh_context {
                    out["freshContext"] = json!(true);
                }
                if !run.background_work.is_empty() {
                    out["restartCancelledBackgroundWork"] = json!(run.background_work);
                }
                // Fields the orchestrator records on a run itself, such as a
                // delegated task cohort (`delegatedCompletion`).
                for (key, value) in row["runExtras"][run.wire_id()]
                    .as_object()
                    .into_iter()
                    .flatten()
                    // A queued wake takes its work's start when it leaves
                    // the queue, as the reference's dispatch sets it then.
                    .filter(|(key, _)| !(key.as_str() == "workStartedAt" && status == "queued"))
                {
                    out[key] = value.clone();
                }
                if status == "queued" {
                    queue_position += 1;
                    out["queuePosition"] = json!(queue_position);
                    out["queueHeld"] = json!(run.queue_held);
                }
                out
            })
            .collect()
    }

    /// A provider turn settles its run and root node before its checkpoint is captured.
    pub(crate) fn projected_run_status(&self, run: &crate::Run) -> (&'static str, Option<u64>) {
        use crate::workspace::provider::TurnStatus;
        let status = run_status(&run.status);
        let turn = self
            .provider
            .terminals
            .get(&run.id)
            .map(|terminal| terminal.status);
        let turn_end = || {
            self.provider
                .runs
                .get(&run.id)
                .map(|record| record.ended_at.unwrap_or(record.started_at))
        };
        match (status, turn) {
            ("running", None) if self.starting(run) => ("starting", None),
            ("running", Some(TurnStatus::Completed)) => ("completed", turn_end()),
            ("running", Some(TurnStatus::Interrupted)) => ("interrupted", turn_end()),
            ("running", Some(TurnStatus::Failed)) => ("failed", turn_end()),
            ("completed", Some(TurnStatus::Completed))
            | ("interrupted", Some(TurnStatus::Interrupted))
            | ("failed", Some(TurnStatus::Failed)) => (status, turn_end().or(run.finished_at)),
            _ => (status, run.finished_at),
        }
    }

    /// When the work `run` continues began: the start of the first run of
    /// its chain of restart continuations.
    fn work_started_at(&self, run: &crate::Run) -> u64 {
        let mut current = run;
        for _ in 0..self.runs.len() {
            let Some(source) = current
                .restart_continuation_of
                .and_then(|id| self.runs.iter().find(|r| r.id == id))
            else {
                break;
            };
            current = source;
        }
        current.started_at
    }

    fn run_of(&self, message_id: &str) -> Option<(usize, &crate::Run)> {
        self.runs
            .iter()
            .enumerate()
            .find(|(_, run)| run.user_message_id.as_deref() == Some(message_id))
    }

    /// Each message as `OrchestrationV2ConversationMessage`.
    fn message_rows(&self) -> Vec<Value> {
        self.messages
            .iter()
            // A notification shows as its turn item only, except a delegated
            // task's delivery or a provider's continuation, which the
            // reference also records as the agent's user message.
            .filter(|message| message.role != NOTIFICATION_ROLE || agent_notification(message))
            .map(|message| {
                let at = iso(message.created_at);
                let pending_ids = self
                    .run_of(&message.id)
                    .filter(|(_, run)| matches!(run.status.as_str(), "queued" | "preparing"))
                    .and_then(|(_, run)| self.queued_run_ids(run));
                let mut row = json!({
                    "createdBy": if message.role == "user" { "user" } else { "agent" },
                    "creationSource": if message.role == "user" { message.creation_source.as_deref().unwrap_or("web") } else { "provider" },
                    "id": message.id,
                    "threadId": self.id,
                    "runId": self.run_of(&message.id).map(|(_, run)| run.wire_id()),
                    "nodeId": pending_ids
                        .as_ref()
                        .map_or(Value::Null, |ids| json!(ids.root_node)),
                    "role": message_role(&message.role),
                    "text": message.content,
                    "attachments": [],
                    "streaming": false,
                    "createdAt": at,
                    "updatedAt": at
                });
                if let Some(task) = &message.scheduled_task_id {
                    row["scheduledTaskId"] = json!(task);
                }
                if message.follows_thread_selection {
                    row["followsThreadSelection"] = json!(true);
                }
                // A delegated wake's message stays on its run's root node.
                if pending_ids.is_none() && agent_notification(message) {
                    if let Some(ids) = self.run_of(&message.id).and_then(|(_, run)| {
                        self.provider_run_ids(run)
                            .or_else(|| self.starting_run_ids(run))
                    }) {
                        row["nodeId"] = json!(ids.root_node);
                    }
                }
                // A steer belongs to the run it joined.
                if let Some(steer) = &message.steer {
                    row["runId"] = steer["runId"].clone();
                    row["nodeId"] = steer["nodeId"].clone();
                }
                for (key, value) in message.wire.iter().flat_map(|w| w.as_object()).flatten() {
                    row[key] = value.clone();
                }
                row
            })
            .collect()
    }

    /// The timeline as `OrchestrationV2TurnItem`s: each message, then its run's failure,
    /// then the `provider` items (by run index) the run's provider turn reported.
    /// Ordinals follow the reference's TurnItemPositionStore: a run's items start after
    /// `ordinal * 1_000_000`, so items stay ordered when earlier runs gain items later;
    /// each provider item takes the next free slot of its run.
    fn turn_items_with(&self, provider: Vec<(usize, Value)>) -> Vec<Value> {
        let mut items = Vec::new();
        let mut steers: Vec<(usize, u64, Value)> = Vec::new();
        let mut ordinal: u64 = 0;
        // The next free ordinal of each run's slot: a message takes its run's,
        // whenever it was sent, so a prompt queued early and run late still
        // sits with its run.
        let mut slots: std::collections::HashMap<usize, u64> = std::collections::HashMap::new();
        for message in &self.messages {
            // A steer takes the next free slot of the run it joined, as a
            // link card does (`nextTurnItemOrdinal`).
            if let Some(steer) = &message.steer {
                let Some(index) = self
                    .runs
                    .iter()
                    .position(|run| steer["runId"] == run.wire_id().as_str())
                else {
                    continue;
                };
                let at = iso(message.created_at);
                // The CLI's account of the steer (`steer.updated`): pending until
                // it takes it, as the reference shows it.
                let status = steer["status"].as_str().unwrap_or("completed");
                let changed = steer["statusAt"]
                    .as_u64()
                    .map(iso)
                    .unwrap_or_else(|| at.clone());
                let completed_at = if status == "pending" {
                    Value::Null
                } else {
                    json!(changed)
                };
                let item = json!({
                    "id": format!("turn-item:message:{}", uri_component(&message.id)),
                    "threadId": self.id,
                    "runId": steer["runId"],
                    "nodeId": steer["nodeId"],
                    "providerThreadId": steer["providerThreadId"],
                    "providerTurnId": steer["providerTurnId"],
                    "nativeItemRef": null,
                    "parentItemId": null,
                    "ordinal": 0,
                    "status": status,
                    "title": null,
                    "startedAt": at,
                    "completedAt": completed_at,
                    "updatedAt": changed,
                    "type": "user_message",
                    "createdBy": message
                        .wire
                        .as_deref()
                        .and_then(|w| w["createdBy"].as_str())
                        .unwrap_or("user"),
                    "creationSource": message.creation_source.as_deref().unwrap_or("web"),
                    "messageId": message.id,
                    "inputIntent": steer["inputIntent"].as_str().unwrap_or("steer"),
                    "text": message.content,
                    "attachments": message_attachments(message)
                });
                // A steered notification, such as a delegated task's delivery,
                // shows as its card (`notificationTurnItem`).
                let mut item = item;
                if let Some(task) = &message.scheduled_task_id {
                    item["scheduledTaskId"] = json!(task);
                }
                if message.role == NOTIFICATION_ROLE {
                    if let (Some(fields), Some(notification)) =
                        (item.as_object_mut(), message.notification.as_ref())
                    {
                        for key in [
                            "type",
                            "messageId",
                            "inputIntent",
                            "text",
                            "attachments",
                            "createdBy",
                            "creationSource",
                        ] {
                            fields.remove(key);
                        }
                        fields.insert("type".into(), json!("notification"));
                        for (key, value) in notification.as_object().into_iter().flatten() {
                            fields.insert(key.clone(), value.clone());
                        }
                    }
                } else {
                    sent_by(&mut item, message);
                }
                let after = steer[LINK_CARD_POSITION].as_u64().unwrap_or(0);
                steers.push((index, after, item));
                if let Some(notice_at) = steer["unreadNoticeAt"].as_u64() {
                    let run_id_str = steer["runId"].as_str().unwrap_or_default();
                    let notice_iso = iso(notice_at);
                    let notice = json!({
                        "id": format!(
                            "turn-item:run:{}:signal:{}",
                            uri_component(run_id_str),
                            uri_component(&format!("unread-steer:{}", message.id))
                        ),
                        "threadId": self.id,
                        "runId": steer["runId"],
                        "nodeId": steer["nodeId"],
                        "providerThreadId": steer["providerThreadId"],
                        "providerTurnId": steer["providerTurnId"],
                        "nativeItemRef": null,
                        "parentItemId": null,
                        "ordinal": 0,
                        "status": "completed",
                        "title": "Steer delivery not confirmed",
                        "startedAt": notice_iso,
                        "completedAt": notice_iso,
                        "updatedAt": notice_iso,
                        "type": "system_notice",
                        "message": format!(
                            "The agent did not confirm reading your steer before Stop. It may not have been delivered. Resend it if needed: \"{}\"",
                            message.content
                        ),
                    });
                    let notice_after = steer["unreadNoticeAfter"].as_u64().unwrap_or(u64::MAX);
                    steers.push((index, notice_after, notice));
                }
                continue;
            }
            let run = self.run_of(&message.id);
            // A prompt cancelled in the queue never reached the timeline.
            if run.is_some_and(|(_, run)| {
                self.cancelled_before_start(run)
                    && run.user_message_id.as_deref() == Some(message.id.as_str())
            }) {
                continue;
            }
            ordinal = match run {
                Some((index, _)) => {
                    let slot = slots.entry(index).or_insert((index as u64 + 1) * 1_000_000);
                    *slot += 1;
                    *slot
                }
                None => ordinal + 1,
            };
            // A handoff recorded at its run's start (a resume fallback's
            // recovered context) sits ahead of the run's prompt, as the
            // reference's `run_start` placement puts it.
            if let Some((index, run)) = run.filter(|_| message.role == "user") {
                let start = (index as u64 + 1) * 1_000_000;
                let run_id = run.wire_id();
                for handoff in self
                    .handoff_items
                    .iter()
                    .filter(|item| item["runId"] == run_id.as_str())
                {
                    let mut handoff = handoff.clone();
                    if ordinal == start + 1 && !items.iter().any(|i: &Value| i["ordinal"] == start)
                    {
                        handoff["ordinal"] = json!(start);
                    } else {
                        handoff["ordinal"] = json!(ordinal);
                        ordinal += 1;
                    }
                    items.push(handoff);
                }
            }
            // A handoff placed ahead of the prompt takes a slot of its run.
            if let Some((index, _)) = run {
                slots.insert(index, ordinal);
            }
            let run_id = run.map(|(_, run)| run.wire_id());
            let at = iso(message.created_at);
            let base = |id: String,
                        ordinal: u64,
                        status: &str,
                        title: Value,
                        started: &str,
                        completed: Value,
                        updated: &str| {
                json!({
                    "id": id,
                    "threadId": self.id,
                    "runId": run_id,
                    "nodeId": null,
                    "providerThreadId": null,
                    "providerTurnId": null,
                    "nativeItemRef": null,
                    "parentItemId": null,
                    "ordinal": ordinal,
                    "status": status,
                    "title": title,
                    "startedAt": started,
                    "completedAt": completed,
                    "updatedAt": updated
                })
            };
            let mut item = base(
                format!("turn-item:message:{}", uri_component(&message.id)),
                ordinal,
                "completed",
                Value::Null,
                &at,
                at.clone().into(),
                &at,
            );
            if let Some((_, pending_run)) =
                run.filter(|(_, run)| matches!(run.status.as_str(), "queued" | "preparing"))
            {
                if let Some(ids) = self.queued_run_ids(pending_run) {
                    item["nodeId"] = json!(ids.root_node);
                    item["providerThreadId"] = json!(ids.provider_thread);
                }
            } else if let Some((_, started)) = run.filter(|_| message.role == "user") {
                // A prompt stays on its run's root node and provider thread
                // once the run starts, as the reference writes it.
                if let Some(ids) = self
                    .provider_run_ids(started)
                    .or_else(|| self.starting_run_ids(started))
                    .filter(|ids| !ids.provider_thread.is_empty())
                {
                    // On its first attempt's, after a steering restart.
                    let root = if started.steering_restarts > 0 {
                        self.saved_or_new_attempt_ids(&started.wire_id(), 1).1
                    } else {
                        ids.root_node
                    };
                    item["nodeId"] = json!(root);
                    item["providerThreadId"] = json!(ids.provider_thread);
                }
            }
            let fields = match message.role.as_str() {
                "user" => user_message_fields(message),
                "assistant" => json!({
                    "type": "assistant_message",
                    "messageId": message.id,
                    "text": message.content,
                    "streaming": false
                }),
                // The prompt that continues a run a restart cut off.
                NOTIFICATION_ROLE => {
                    let delivery = agent_notification(message);
                    // A delegated delivery's card waits with its queued run,
                    // as the reference writes it when the run leaves the queue.
                    if delivery && run.is_some_and(|(_, run)| queued(run)) {
                        continue;
                    }
                    let ids = run.and_then(|(_, run)| {
                        self.provider_run_ids(run).or_else(|| {
                            // The reference's card names its run's node and
                            // provider thread from the start.
                            delivery
                                .then(|| {
                                    self.queued_run_ids(run)
                                        .or_else(|| self.starting_run_ids(run))
                                })
                                .flatten()
                        })
                    });
                    if let Some(ids) = ids {
                        item["nodeId"] = json!(ids.root_node);
                        item["providerThreadId"] = json!(ids.provider_thread);
                    }
                    // A notification the server sent, such as the answer to a link card.
                    if let Some(notification) = &message.notification {
                        let mut fields = json!({"type": "notification"});
                        merge(&mut fields, notification.clone());
                        fields
                    } else {
                        json!({
                            "type": "notification",
                            "source": {"kind": "system"},
                            "outcome": "updated",
                            "summary": crate::runtime_recovery::continuation_summary(&message.content),
                            "detail": message.content
                        })
                    }
                }
                _ => continue,
            };
            merge(&mut item, fields);
            if message.role == "user" {
                if let Some(switch) = run
                    .filter(|(_, run)| !queued(run))
                    .and_then(|(index, run)| self.model_switch(index, run))
                {
                    item["modelSwitch"] = switch;
                }
            }
            if let Some(task) = message
                .scheduled_task_id
                .as_ref()
                .filter(|_| message.role == "user")
            {
                item["scheduledTaskId"] = json!(task);
            }
            // A queued message is pending input on its run, which snapshots
            // leave out until the run starts (the reference's queued input).
            if message.role == "user" {
                if let Some((_, queued_run)) = run.filter(|(_, run)| queued(run)) {
                    item["status"] = json!("pending");
                    item["inputIntent"] = json!("queued_turn");
                    item["startedAt"] = Value::Null;
                    item["completedAt"] = Value::Null;
                    if let Some(ids) = self
                        .provider_run_ids(queued_run)
                        .or_else(|| self.queued_run_ids(queued_run))
                    {
                        item["nodeId"] = json!(ids.root_node);
                        item["providerThreadId"] = json!(ids.provider_thread);
                    }
                    items.push(item);
                    continue;
                }
            }
            items.push(item);
            let Some((_, run)) = run else { continue };
            // A provider turn's end adds its own items.
            if self.provider.terminals.contains_key(&run.id) {
                continue;
            }
            // So does a provider turn a restart cut off.
            if let Some(restart) = &run.restart_cut {
                if !self.provider.runs.contains_key(&run.id) {
                    ordinal += 1;
                    let mut notice = self.restart_notice(run, restart, None);
                    notice["ordinal"] = json!(ordinal);
                    items.push(notice);
                }
                continue;
            }
            let Some(error) = run
                .error
                .as_deref()
                .map(str::trim)
                .filter(|e| !e.is_empty())
            else {
                continue;
            };
            ordinal += 1;
            let failed_at = iso(run.finished_at.unwrap_or(run.started_at));
            let mut failure = base(
                format!(
                    "turn-item:run:{}:signal:provider-failure",
                    uri_component(&run.wire_id())
                ),
                ordinal,
                "failed",
                json!("Provider failed"),
                &failed_at,
                failed_at.clone().into(),
                &failed_at,
            );
            merge(
                &mut failure,
                json!({"type":"error","failure":{
                    "class":"provider_error",
                    "message": error.chars().take(4096).collect::<String>().trim_end(),
                    "code":null,
                    "retryable":null
                }}),
            );
            items.push(failure);
        }
        // A link card takes the next free slot of its run when it is asked, as
        // the reference's `nextTurnItemOrdinal`: after the provider items its
        // run had then (`afterProviderItems`), before the ones that came later.
        // Items the orchestrator records itself, such as a delegated task's
        // card, sit the same way.
        let app_items = self.stored_row()["appTurnItems"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let mut cards: Vec<(usize, u64, Value)> = self
            .link_requests
            .iter()
            .chain(app_items.iter())
            .filter_map(|card| {
                let index = self.runs.iter().position(|run| {
                    card["runId"] == run.id.to_string().as_str()
                        || card["runId"] == run.wire_id().as_str()
                })?;
                let after = card[LINK_CARD_POSITION].as_u64().unwrap_or(0);
                let mut card = card.clone();
                if let Some(fields) = card.as_object_mut() {
                    fields.remove(LINK_CARD_POSITION);
                }
                Some((index, after, card))
            })
            .chain(steers)
            .collect();
        let next_slot = |items: &[Value], index: usize| {
            let lower = (index as u64 + 1) * 1_000_000;
            let upper = lower + 999_999;
            items
                .iter()
                .filter_map(|i| i["ordinal"].as_u64())
                .filter(|o| (lower..=upper).contains(o))
                .max()
                .unwrap_or(lower)
                + 1
        };
        let mut seen: std::collections::HashMap<usize, u64> = std::collections::HashMap::new();
        let mut place_cards = |items: &mut Vec<Value>, index: usize, upto: u64| {
            let mut position = 0;
            while position < cards.len() {
                if cards[position].0 == index && cards[position].1 <= upto {
                    let (_, _, mut card) = cards.remove(position);
                    let keep_stored_ordinal = card["type"] == "handoff_request"
                        && card
                            .get("ordinal")
                            .and_then(Value::as_u64)
                            .is_some_and(|o| o > 0);
                    if !keep_stored_ordinal {
                        card["ordinal"] = json!(next_slot(items, index));
                    }
                    items.push(card);
                } else {
                    position += 1;
                }
            }
        };
        for (index, mut item) in provider {
            let count = *seen.get(&index).unwrap_or(&0);
            place_cards(&mut items, index, count);
            item["ordinal"] = json!(next_slot(&items, index));
            items.push(item);
            seen.insert(index, count + 1);
        }
        // Cards asked after the run's last provider item, or in a run with none.
        for index in 0..self.runs.len() {
            place_cards(&mut items, index, u64::MAX);
        }
        items.retain(|item| item.get(crate::provider_projection::HIDDEN_ITEM).is_none());
        items.sort_by(|a, b| {
            (a["ordinal"].as_u64(), a["id"].as_str())
                .cmp(&(b["ordinal"].as_u64(), b["id"].as_str()))
        });
        items
    }

    pub(crate) fn stored_row(&self) -> Value {
        if self.row.get("id").is_some() {
            return self.row.clone();
        }
        // A thread logged without its row; a patch may since have set a few
        // fields on it, which win over the defaults.
        let at = iso(self.created_at);
        let mut row = self.default_row(&at);
        if let (Some(row), Some(set)) = (row.as_object_mut(), self.row.as_object()) {
            for (key, value) in set {
                row.insert(key.clone(), value.clone());
            }
        }
        row
    }

    fn default_row(&self, at: &str) -> Value {
        created(
            &json!({"createdBy":"user","creationSource":"web","threadId":self.id,"projectId":self.project_id,
            "title":self.title,"modelSelection":null,"runtimeMode":"full-access","interactionMode":"default","worktreePath":self.cwd}),
            at,
        )
    }

    /// `OrchestrationV2ThreadProjection`, as the reference's getThreadProjection returns it.
    /// The model change run `index` brings (`modelSwitchSince`): from the
    /// model of the latest earlier run the timeline shows by its prompt, when
    /// that differs from the run's own.
    fn model_switch(&self, index: usize, run: &crate::Run) -> Option<Value> {
        // A run with a handoff shows the switch by its handoff item.
        let run_id = run.wire_id();
        if self
            .context_handoffs
            .iter()
            .any(|handoff| handoff["targetRunId"] == run_id.as_str() && run_handoff(handoff))
        {
            return None;
        }
        let to = run.model_selection.as_deref()?;
        let previous = self.runs[..index].iter().rev().find(|earlier| {
            !matches!(earlier.status.as_str(), "rolled_back" | "queued")
                && earlier.user_message_id.as_deref().is_some_and(|id| {
                    self.messages.iter().any(|message| {
                        message.id == id
                            && message.role == "user"
                            && !message.id.starts_with("async-answer:")
                            && !(message.content.trim().eq_ignore_ascii_case("/compact")
                                && message_attachments(message)
                                    .as_array()
                                    .is_none_or(Vec::is_empty))
                    })
                })
        })?;
        let from = previous.model_selection.as_deref()?;
        (!crate::model_manifest::selections_equal(from, to))
            .then(|| json!({"from": from, "to": to}))
    }

    pub(crate) fn projection(&self) -> Value {
        self.projection_with(true)
    }

    /// The thread's runs as its projection holds them, without reading a
    /// stored thread's whole projection (`Stored::runs`).
    pub(crate) fn run_records(&self) -> Vec<Value> {
        match &self.stored {
            Some(stored) => {
                let runs = match stored.runs() {
                    Value::Array(runs) => runs,
                    _ => Vec::new(),
                };
                #[cfg(debug_assertions)]
                if !stored.needs_read() {
                    debug_assert_eq!(
                        Some(&runs),
                        self.projection()["runs"].as_array(),
                        "a stored thread's runs are its projection's"
                    );
                }
                runs
            }
            None => self.projection()["runs"]
                .as_array()
                .cloned()
                .unwrap_or_default(),
        }
    }

    /// The projection a snapshot gives (`getThreadSnapshotWindow`): a
    /// delegated wake's or a provider continuation's message shows only
    /// while its run is live, since no turn item names it (its card is a
    /// notification).
    pub(crate) fn snapshot_projection(&self) -> Value {
        self.snapshot_projection_of(self.projection())
    }

    /// [`Thread::snapshot_projection`] from `projection`, this thread's
    /// [`Thread::projection`], which the caller already built.
    pub(crate) fn snapshot_projection_of(&self, projection: Value) -> Value {
        let mut projection = projection;
        window_messages(&mut projection);
        // A run cancelled in the queue has nothing in the window: no prompt
        // reached the timeline.
        let never_started: Vec<String> = self
            .runs
            .iter()
            .filter(|run| self.cancelled_before_start(run))
            .map(crate::Run::wire_id)
            .collect();
        if let Some(runs) = projection["runs"].as_array_mut() {
            runs.retain(|run| {
                !run["id"]
                    .as_str()
                    .is_some_and(|id| never_started.iter().any(|gone| gone == id))
            });
        }
        projection
    }

    /// A turn item with everything it holds, bounded for transport, as
    /// `orchestration.getTurnItem` returns it.
    pub(crate) fn turn_item_detail(&self, item_id: &str) -> Option<Value> {
        self.projection_with(false)["turnItems"]
            .as_array()?
            .iter()
            .find(|item| item["id"] == item_id)
            .map(crate::wire_items::detail_item)
    }

    /// The projection; with `wire`, its turn items as snapshots and events
    /// carry them (output omitted).
    fn projection_with(&self, wire: bool) -> Value {
        if let Some(stored) = &self.stored {
            return stored_projection(&self.id, stored.get(), wire, None);
        }
        self.computed_projection(wire)
    }

    /// `read` of every one of the thread's turn items as stored, shown or not (a window's
    /// rules read hidden ones too: `thread_history::Kept`).
    pub(crate) fn with_stored_turn_items<R>(&self, read: impl FnOnce(&[Value]) -> R) -> R {
        match &self.stored {
            Some(stored) => read(
                stored.get()["turnItems"]
                    .as_array()
                    .map_or(&[], Vec::as_slice),
            ),
            None => read(
                self.computed_projection(false)["turnItems"]
                    .as_array()
                    .map_or(&[], Vec::as_slice),
            ),
        }
    }

    /// The projection as `statev2.sqlite` holds it: every record in full.
    pub(crate) fn full_projection(&self) -> Value {
        self.projection_with(false)
    }

    /// The projection this server's own state gives, in full, ignoring any
    /// records read from `statev2.sqlite`.
    pub(crate) fn computed_full_projection(&self) -> Value {
        self.computed_projection(false)
    }

    fn computed_projection(&self, wire: bool) -> Value {
        let row = self.stored_row();
        let array = |key: &str| {
            row.get(key)
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default()
        };
        // The root scope and each checkpoint hang off the run they belong to
        // (the first run for the scope and the baseline), as in the reference.
        let scope_id = checkpoint_scope_id(&self.id);
        let run_ids = |turn_count: u64| {
            let index = turn_count.max(1) as usize - 1;
            self.runs.get(index).map(|run| {
                let ids = self
                    .provider_run_ids(run)
                    .or_else(|| self.queued_run_ids(run))
                    .or_else(|| self.starting_run_ids(run));
                (run.wire_id(), ids)
            })
        };
        let node_of = |turn_count: u64| {
            run_ids(turn_count)
                .and_then(|(_, ids)| ids.map(|ids| ids.root_node))
                .unwrap_or_else(|| format!("node:{}", self.id))
        };
        // The scope exists from the thread's first provider run once it is
        // sent to start, as the reference creates it then (not while the
        // run waits in the queue or for its workspace); else from the
        // baseline checkpoint.
        let first_run = self.runs.first().filter(|run| {
            run.driver.is_some() && !matches!(run.status.as_str(), "queued" | "preparing")
        });
        // Each later run the thread dispatches prepares the scope again
        // (`prepareRootRunScope`), so it belongs to the latest one, queued
        // or not, but not to one still waiting for its workspace.
        let scope_turn = first_run.map_or(1, |_| {
            self.runs
                .iter()
                .rposition(|run| run.driver.is_some() && run.status != "preparing")
                .map_or(1, |index| index as u64 + 1)
        });
        let scope_from = self
            .checkpoints
            .first()
            .map(|checkpoint| (checkpoint.cwd.clone(), checkpoint.captured_at))
            .or_else(|| first_run.map(|_| (self.cwd.clone(), 0)))
            .map(|(cwd, at)| {
                let scope_run = first_run.and(self.runs.get(scope_turn as usize - 1));
                // Prepared when its run was dispatched (`prepareRootRunScope`): a queued run
                // that starts later keeps the time it was requested.
                let requested = |run: &crate::Run| {
                    self.messages
                        .iter()
                        .find(|message| Some(&message.id) == run.user_message_id.as_ref())
                        .map_or(run.started_at, |message| {
                            message.created_at.min(run.started_at)
                        })
                };
                (cwd, scope_run.map_or(at, requested))
            });
        let checkpoint_scopes = scope_from
            .map(|(cwd, created_at)| {
                let first = run_ids(scope_turn);
                vec![json!({
                    "id":scope_id,
                    "threadId":self.id,
                    "runId":first.as_ref().map(|(id, _)| id.clone()),
                    "nodeId":node_of(scope_turn),
                    "parentScopeId":null,
                    "providerThreadId":first.and_then(|(_, ids)| ids.map(|ids| ids.provider_thread)),
                    "kind":"root_run",
                    "ordinalWithinParent":0,
                    "advancesAppRunCount":true,
                    "cwd":cwd,
                    "createdAt":iso(created_at)
                })]
            })
            .unwrap_or_default();
        // The reference records the baseline with the first turn's checkpoint,
        // when a run ends; until then only the scope exists.
        let captured_turn = self.checkpoints.iter().any(|c| !c.is_baseline());
        let checkpoints = self.checkpoints.iter().enumerate()
            .filter(|(_, checkpoint)| captured_turn || !checkpoint.is_baseline())
            .map(|(position, checkpoint)| {
                let is_baseline = checkpoint.is_baseline();
                json!({
                    "id":checkpoint_id(&self.id, checkpoint.turn_count),
                    "threadId":self.id,
                    "scopeId":scope_id,
                    "runId":if is_baseline { None } else { run_ids(checkpoint.turn_count).map(|(id, _)| id) },
                    "nodeId":if is_baseline && checkpoint.turn_count > 0 { node_of(checkpoint.turn_count + 1) } else { node_of(checkpoint.turn_count) },
                    "parentCheckpointId":if is_baseline {
                        None
                    } else {
                        position.checked_sub(1)
                            .map(|previous| checkpoint_id(&self.id, self.checkpoints[previous].turn_count))
                    },
                    "ordinalWithinScope":checkpoint.turn_count,
                    "appRunOrdinal":if is_baseline {Value::Null} else {json!(checkpoint.turn_count)},
                    "ref":checkpoint_ref(&checkpoint.tree, &scope_id, checkpoint.turn_count),
                    "status":if checkpoint.stale {"stale"} else if checkpoint.ready {"ready"} else {"missing"},
                    "files":[],
                    "capturedAt":iso(checkpoint.captured_at)
                })
            }).collect::<Vec<_>>();
        let (checkpoint_scopes, mut checkpoints) = self.with_repository_checkpoints(
            checkpoint_scopes,
            checkpoints,
            &|ordinal| run_ids(ordinal).map(|(id, _)| id),
            &node_of,
        );
        if wire {
            for checkpoint in &mut checkpoints {
                project_wire_checkpoint(checkpoint);
            }
        }
        let mut provider = self.provider_records();
        // A provider turn that captured a checkpoint ends with its item.
        for checkpoint in self.checkpoints.iter().filter(|c| !c.is_baseline()) {
            let index = checkpoint.turn_count as usize - 1;
            let Some(ids) = self.runs.get(index).and_then(|run| {
                self.provider_run_ids(run)
                    .or_else(|| self.queued_run_ids(run))
            }) else {
                continue;
            };
            let id = checkpoint_id(&self.id, checkpoint.turn_count);
            let at = iso(checkpoint.captured_at);
            provider.items.push((
                index,
                json!({
                    "id": format!(
                        "turn-item:provider:{}:native-item:{}",
                        uri_component(&ids.driver),
                        uri_component(&format!("checkpoint:{id}"))
                    ),
                    "threadId": self.id,
                    "runId": ids.run,
                    "nodeId": ids.root_node,
                    "providerThreadId": ids.provider_thread,
                    "providerTurnId": null,
                    "nativeItemRef": null,
                    "parentItemId": null,
                    "ordinal": 0,
                    "status": "completed",
                    "title": null,
                    "startedAt": at,
                    "completedAt": at,
                    "updatedAt": at,
                    "type": "checkpoint",
                    "checkpointId": id,
                    "scopeId": scope_id,
                    "files": []
                }),
            ));
        }
        let mut turn_items = self.turn_items_with(provider.items);
        // What a native subagent's child thread holds outside any run: its prompt.
        turn_items.splice(0..0, array("nativeTurnItems"));
        if wire {
            // As snapshots serve them: without input still waiting in the
            // queue (the database keeps it), nor the items of runs a rollback
            // undid (`visibleTurnItems`).
            let rolled_back: Vec<String> = self
                .runs
                .iter()
                .filter(|run| run.status == "rolled_back")
                .map(|run| run.wire_id())
                .collect();
            turn_items = turn_items
                .iter()
                .filter(|item| {
                    !(item["type"] == "user_message" && item["inputIntent"] == "queued_turn")
                })
                .filter(|item| {
                    item["runId"]
                        .as_str()
                        .is_none_or(|run| !rolled_back.iter().any(|id| id == run))
                })
                .map(crate::wire_items::wire_item)
                .collect();
        }
        let mut app = ordered_app_thread(&row);
        if let Some(handoff) = row.get("handoff").filter(|v| v.is_object()) {
            app["handoff"] = handoff.clone();
        }
        if let Some(id) = self.provider_thread_id() {
            app["activeProviderThreadId"] = json!(id);
        }
        let with = |key: &str, extra: Vec<Value>| {
            let mut records = array(key);
            records.extend(extra);
            Value::Array(records)
        };
        let mut messages = array("nativeMessages");
        messages.extend(self.message_rows());
        messages.extend(provider.messages);
        // The reference lists messages by creation time: each run's prompt,
        // then what its provider said, run after run. A message without a
        // run stays with the one before it.
        let mut position = 0;
        let mut keyed: Vec<(usize, Value)> = messages
            .into_iter()
            .map(|message| {
                if let Some(index) = message["runId"]
                    .as_str()
                    .and_then(|id| self.runs.iter().position(|run| run.wire_id() == id))
                {
                    position = index;
                }
                (position, message)
            })
            .collect();
        keyed.sort_by_key(|(index, _)| *index);
        let mut messages: Vec<Value> = keyed.into_iter().map(|(_, message)| message).collect();
        // Message times can tie (older logs hold whole seconds), so a steer
        // goes right after the message that was last when it arrived.
        for message in self.messages.iter().filter(|m| m.steer.is_some()) {
            let Some(from) = messages.iter().position(|m| m["id"] == message.id.as_str()) else {
                continue;
            };
            let row = messages.remove(from);
            let after = message.steer.as_ref().map(|s| &s["afterMessageId"]);
            let at = after
                .and_then(|after| messages.iter().position(|m| &m["id"] == after))
                .map_or(messages.len(), |index| index + 1);
            messages.insert(at, row);
        }
        // A fork shows its source's conversation up to the fork, then its
        // marker, ahead of its own items (`buildVisibleTurnItems`).
        let visible = self
            .inherited_items
            .iter()
            .map(|row| {
                let mut row = row.clone();
                if wire {
                    row["item"] = crate::wire_items::wire_item(&row["item"]);
                }
                row
            })
            .chain(turn_items.iter().map(|item| {
                json!({"visibility":"local","sourceThreadId":self.id,
                    "sourceItemId":item["id"],"item":item})
            }))
            .enumerate()
            .map(|(position, mut row)| {
                row["position"] = json!(position);
                row
            })
            .collect::<Vec<_>>();
        let context_handoffs: Vec<Value> = if wire {
            self.context_handoffs
                .iter()
                .map(crate::context_handoff::project_for_wire)
                .collect()
        } else {
            self.context_handoffs.clone()
        };
        // Transfers this server recorded, after those the stored thread had.
        let mut context_transfers = array("contextTransfers");
        for transfer in &self.context_transfers {
            if !context_transfers.iter().any(|t| t["id"] == transfer["id"]) {
                context_transfers.push(transfer.clone());
            }
        }
        let mut projection = json!({"thread":app,"runs":self.run_rows(&row),"attempts":with("attempts",provider.attempts),"nodes":with("nodes",provider.nodes),"subagents":with("subagents",provider.subagents),
            "providerSessions":with("providerSessions",provider.provider_sessions),"providerThreads":with("providerThreads",provider.provider_threads),"providerTurns":with("providerTurns",provider.provider_turns),"runtimeRequests":with("runtimeRequests",provider.runtime_requests),
            "messages":messages,"plans":provider.plans,"turnItems":turn_items,"checkpointScopes":checkpoint_scopes,"checkpoints":checkpoints,
            "contextHandoffs":context_handoffs,"contextTransfers":context_transfers,"visibleTurnItems":visible,"updatedAt":row["updatedAt"]});
        sort_messages_by_turn_item_order(&mut projection, None);
        projection
    }

    /// The thread's whole timeline as `OrchestrationV2ThreadTranscript` items.
    pub(crate) fn transcript(&self) -> Value {
        let row = self.stored_row();
        json!({"threadId":self.id,"title":self.title,"updatedAt":row["updatedAt"],
            "items":self.projection()["visibleTurnItems"]})
    }

    /// One `snapshot` item of `orchestration.subscribeThread`, shaped by the options the
    /// client sent as the reference's ThreadStream shapes it. A bounded snapshot holds only the
    /// newest window of the timeline and a cursor to the turns before it.
    pub(crate) fn stream_snapshot(&self, sequence: u64, options: &Value) -> Value {
        self.stream_snapshot_of(self.projection(), false, sequence, options)
    }

    /// [`Thread::stream_snapshot`] from `projection`, this thread's
    /// [`Thread::projection`], which the caller already built, or with
    /// `windowed`, only its bounded snapshot's window, which the database chose
    /// (`ControlState::detached_projection`).
    pub(crate) fn stream_snapshot_of(
        &self,
        projection: Value,
        windowed: bool,
        sequence: u64,
        options: &Value,
    ) -> Value {
        let mut projection = projection;
        window_messages(&mut projection);
        if options["acceptBoundedSnapshot"] != true {
            return json!({"kind":"snapshot","snapshotSequence":sequence,"projection":projection});
        }
        // A message waiting in the queue keeps its place in the timeline.
        let queued = self
            .runs
            .iter()
            .enumerate()
            .filter(|(_, run)| queued(run))
            .map(|(index, _)| (index as u64 + 1) * 1_000_000 + 1);
        let latest_local_turn_ordinal = projection["turnItems"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|item| item["ordinal"].as_u64())
            .chain(queued)
            .max();
        // Only the newest window of the timeline, with a cursor to the turns before it, as the
        // reference's getThreadSnapshotWindow and buildBoundedThreadProjection give it.
        let defer = options["acceptDeferredWork"] == true;
        let (bounded, history_cursor, has_more_history, gap) = if options["acceptHistoryGap"]
            == true
        {
            if windowed {
                crate::thread_history::snapshot_with_gap(&projection, true, sequence, &[], defer)
            } else {
                self.with_stored_turn_items(|items| {
                    crate::thread_history::snapshot_with_gap(
                        &projection,
                        false,
                        sequence,
                        items,
                        defer,
                    )
                })
            }
        } else {
            let (bounded, cursor, more) = if windowed {
                crate::thread_history::bounded_snapshot_of_window(&projection, sequence)
            } else {
                self.with_stored_turn_items(|items| {
                    crate::thread_history::bounded_snapshot(&projection, sequence, items, defer)
                })
            };
            (bounded, cursor, more, None)
        };
        projection = bounded;
        if options["acceptCompactItemBodies"] == true {
            crate::thread_wire::compact_projection(&mut projection);
        }
        if options["acceptDedupedBodies"] == true {
            dedupe_bodies(&mut projection);
        }
        let mut omitted = false;
        if options["acceptCompactTurnItems"] == true {
            // Every turn item is a local visible row, so the rows alone restore them.
            let rows = projection["visibleTurnItems"]
                .as_array()
                .map_or(0, Vec::len);
            if rows > 0 {
                let items = projection["turnItems"].as_array_mut().expect("turn items");
                items.drain(..rows.min(items.len()));
                omitted = true;
            }
        }
        // The reference's field order (ThreadStream.boundedSnapshotResponseFields).
        let mut item = json!({"kind":"snapshot","snapshotSequence":sequence,"projection":projection,
            "historyCursor":history_cursor,"hasMoreHistory":has_more_history,"latestLocalTurnOrdinal":latest_local_turn_ordinal});
        if let Some(cursor) = gap {
            item["historyGapCursor"] = json!(cursor);
        }
        if omitted {
            item["turnItemsOmitLocalVisible"] = json!(true);
        }
        if options["acceptCompactIds"] == true {
            crate::compact_ids::with_id_table(&mut item, Some("projection"));
        }
        item
    }

    /// The thread's `OrchestrationV2ThreadShell` row, derived from its
    /// projection as the reference's `threadShellFromProjection` derives it,
    /// so a thread lists the same on both servers.
    pub(crate) fn shell(&self) -> Value {
        if let Some(shell) = self.stored.as_ref().and_then(|s| s.slim_shell()) {
            return shell;
        }
        crate::projection_shell::shell(&self.projection(), SHELL_FIELDS)
    }
}

fn field<'a>(row: &'a Value, key: &str) -> &'a str {
    row[key].as_str().unwrap_or_default().trim()
}

/// The snapshot fields a summary read gives a link.
pub(crate) const SNAPSHOT_FIELDS: [&str; 16] = [
    "state",
    "title",
    "headBranch",
    "baseBranch",
    "isDraft",
    "updatedAt",
    "closedAt",
    "mergedAt",
    "author",
    "additions",
    "deletions",
    "changedFiles",
    "reviewDecision",
    "checksState",
    "mergeability",
    "rebaseRequired",
];

pub(crate) fn pull_request_snapshot(summary: &Value) -> Value {
    let mut snapshot: Map<String, Value> = SNAPSHOT_FIELDS
        .iter()
        .filter_map(|&k| summary.get(k).map(|v| (k.to_owned(), v.clone())))
        .collect();
    snapshot.insert(
        "syncedAt".into(),
        json!(auth_service::iso(auth_service::now())),
    );
    Value::Object(snapshot)
}

/// Only a complete native stack belongs on a thread. Summary membership
/// badges and provider-only fields are not part of ThreadPullRequestStack.
pub(crate) fn pull_request_stack(stack: &Value) -> Option<Value> {
    if stack.is_null() {
        return Some(Value::Null);
    }
    let nonempty = |v: &Value| {
        v.as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };
    let positive = |v: &Value| v.as_u64().filter(|n| *n > 0);
    let mut layers = Vec::new();
    for layer in stack["layers"].as_array()? {
        let state = layer["state"].as_str()?;
        if !matches!(state, "open" | "closed" | "merged") {
            return None;
        }
        layers.push(json!({
            "number":positive(&layer["number"])?,
            "headBranch":nonempty(&layer["headBranch"])?,
            "state":state
        }));
    }
    Some(json!({
        "kind":"native",
        "id":nonempty(&stack["id"])?,
        "number":positive(&stack["number"])?,
        "url":nonempty(&stack["url"])?,
        "base":nonempty(&stack["base"])?,
        "layers":layers
    }))
}

/// A refresh is bound to the visible link in the project whose credentials
/// were used to read it. A dismissal stays hidden until an explicit relink.
pub(crate) fn active_pull_request_link<'a>(
    thread: &'a Thread,
    project_id: &str,
    target: &Value,
) -> Option<&'a Value> {
    if thread.archived || thread.project_id != project_id {
        return None;
    }
    thread.row["pullRequests"]
        .as_array()?
        .iter()
        .find(|link| link["source"] != "stack-dismissed" && same_link(link, target, false))
}

pub(crate) fn same_link(a: &Value, b: &Value, issue: bool) -> bool {
    field(a, "host").eq_ignore_ascii_case(field(b, "host"))
        && if issue {
            a["tracker"] == b["tracker"]
                && field(a, "scope").eq_ignore_ascii_case(field(b, "scope"))
                && field(a, "key") == field(b, "key")
        } else {
            field(a, "repository").eq_ignore_ascii_case(field(b, "repository"))
                && a["number"] == b["number"]
        }
}

pub(crate) fn link_patch(thread: &Thread, cmd: &Value, at: &str) -> Value {
    let kind = field(cmd, "type");
    let issue = kind.starts_with("thread.issue.");
    let key = if issue { "issues" } else { "pullRequests" };
    let mut links = thread.row[key].as_array().cloned().unwrap_or_default();
    let i = links.iter().position(|l| same_link(l, cmd, issue));
    if kind.ends_with(".unlink") {
        let Some(i) = i else {
            return json!({});
        };
        if issue {
            links.remove(i);
        } else {
            // Keep every dismissal, including manually linked PRs. Stack and
            // branch discovery must not silently relink a PR the user removed.
            let link = &mut links[i];
            link["source"] = "stack-dismissed".into();
            link["snapshot"] = Value::Null;
            link["stack"] = Value::Null;
            let object = link.as_object_mut().unwrap();
            object.shift_remove("reviewTarget");
            if let Some(watch) = object.shift_remove("watch") {
                object.insert("endedWatch".into(), watch);
            }
        }
    } else if kind == "thread.pull-request-link.sync" {
        let Some(i) = i else {
            return json!({});
        };
        links[i]["snapshot"] = cmd["snapshot"].clone();
        links[i]["stack"] = cmd["stack"].clone();
    } else if let Some(i) = i {
        if issue
            || links[i]["source"] != "stack-dismissed"
            || matches!(field(cmd, "source"), "stack" | "stack-dismissed")
        {
            return json!({});
        }
        let mut link = links.remove(i);
        link["source"] = cmd["source"].clone();
        link["url"] = cmd["url"].clone();
        link["linkedAt"] = json!(at);
        if let Some(url) = cmd.get("repositoryWebUrl") {
            link["repositoryWebUrl"] = url.clone();
        }
        links.push(link);
    } else if issue {
        links.push(json!({"tracker":cmd["tracker"],"host":field(cmd,"host").to_lowercase(),
            "scope":field(cmd,"scope"),"key":field(cmd,"key"),"projectId":cmd["projectId"],
            "url":cmd["url"],"source":cmd["source"],"linkedAt":at,"displayKey":cmd["displayKey"],"title":cmd["title"]}));
    } else {
        let mut link = json!({"host":field(cmd,"host").to_lowercase(),"repository":field(cmd,"repository").to_lowercase(),"number":cmd["number"],"url":cmd["url"]});
        if let Some(url) = cmd.get("repositoryWebUrl") {
            link["repositoryWebUrl"] = url.clone();
        }
        link["source"] = cmd["source"].clone();
        link["linkedAt"] = json!(at);
        link["snapshot"] = Value::Null;
        link["stack"] = Value::Null;
        links.push(link);
    }
    let mut patch = Map::new();
    patch.insert(key.into(), Value::Array(links));
    if !issue {
        patch.insert("linkedPullRequest".into(), Value::Null);
    }
    if !kind.ends_with(".sync") {
        patch.insert("updatedAt".into(), json!(at));
    }
    Value::Object(patch)
}

pub(crate) fn watch_patch(thread: &Thread, cmd: &Value, at: &str) -> Value {
    let mut links = thread.row["pullRequests"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let host = field(cmd, "host");
    let repository = field(cmd, "repository");
    let number = cmd["number"].clone();
    let matches = |link: &Value| {
        field(link, "host").eq_ignore_ascii_case(host)
            && field(link, "repository").eq_ignore_ascii_case(repository)
            && link["number"] == number
            && link["source"] != "stack-dismissed"
    };
    let key_matches = |link: &Value| {
        field(link, "host").eq_ignore_ascii_case(host)
            && field(link, "repository").eq_ignore_ascii_case(repository)
            && link["number"] == number
    };
    let mut index = links.iter().position(matches);
    if cmd["watching"] == true {
        if index.is_none() {
            let Some(link) = cmd.get("link").cloned() else {
                return json!({});
            };
            let ended_watch = links
                .iter()
                .find(|candidate| {
                    key_matches(candidate) && candidate["source"] == "stack-dismissed"
                })
                .and_then(|candidate| candidate.get("endedWatch").cloned());
            links.retain(|candidate| !key_matches(candidate));
            let mut created = json!({
                "host": host.to_lowercase(),
                "repository": repository.to_lowercase(),
                "number": number,
                "url": link["url"],
                "source": link["source"],
                "linkedAt": at,
                "snapshot": Value::Null,
                "stack": Value::Null
            });
            if let Some(repository_web_url) = link.get("repositoryWebUrl") {
                created["repositoryWebUrl"] = repository_web_url.clone();
            }
            if let Some(ended_watch) = ended_watch {
                created["endedWatch"] = ended_watch;
            }
            links.push(created);
            index = Some(links.len() - 1);
        }
        let index = index.expect("watch link index exists");
        if links[index].get("watch").is_some() {
            return json!({});
        }
        let previous = links[index].get("endedWatch").cloned();
        let mut watch = previous.unwrap_or_else(|| {
            json!({
                "startedAt": at,
                "awaitingBaseline": "all",
                "headSha": Value::Null,
                "failedChecks": [],
                "passed": false,
                "passedChecks": [],
                "remarksThrough": at,
                "remarkIds": [],
                "conflicting": false,
                "wakes": 0
            })
        });
        watch["startedAt"] = json!(at);
        watch["remarksThrough"] = json!(at);
        watch["remarkIds"] = json!([]);
        watch["wakes"] = json!(0);
        let pending = cmd["checksPending"].as_bool().unwrap_or_else(|| {
            links[index]["snapshot"]["checksState"] == "pending" || watch["checksPending"] == true
        });
        if pending {
            watch["checksPending"] = json!(true);
        } else {
            watch.as_object_mut().unwrap().remove("checksPending");
        }
        if let Some(object) = links[index].as_object_mut() {
            object.remove("endedWatch");
            object.insert("watch".into(), watch);
        }
    } else if let Some(index) = index {
        let Some(link) = links[index].as_object_mut() else {
            return json!({});
        };
        let Some(previous) = link.remove("watch") else {
            return json!({});
        };
        link.insert("endedWatch".into(), previous);
    } else {
        return json!({});
    }
    json!({"pullRequests":links,"updatedAt":at})
}

pub(crate) fn linked(store: &Store, input: &Value, issue: bool) -> Value {
    let key = if issue { "issues" } else { "pullRequests" };
    let mut rows: Vec<_> = store
        .threads
        .values()
        .filter(|t| {
            t.row["lineage"]["sideChat"] != true
                && t.row[key]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|l| l["source"] != "stack-dismissed" && same_link(l, input, issue))
        })
        .collect();
    rows.sort_by(|a, b| {
        field(&b.row, "updatedAt")
            .cmp(field(&a.row, "updatedAt"))
            .then_with(|| a.id.cmp(&b.id))
    });
    json!({"threads":rows.into_iter().map(|t|json!({"id":t.id,"projectId":t.project_id,"title":t.title,"archivedAt":t.row["archivedAt"],"settled":t.settled})).collect::<Vec<_>>()})
}

/// The projection of a thread read from `statev2.sqlite`: its stored records,
/// with turn items as snapshots carry them when `wire`, and each turn item a
/// local visible row, as Rust's own projections are.
/// The projection `statev2.sqlite` holds for `stored` (a thread's stored
/// records, whole or cut down to a commit's change), as
/// [`Thread::full_projection`] gives it for a stored thread.
pub(crate) fn database_projection(thread_id: &str, stored: &Value) -> Value {
    stored_projection(thread_id, stored, false, None)
}

/// The projection subscribers get for `stored`, as [`Thread::projection`]
/// gives it for a stored thread.
pub(crate) fn wire_projection(thread_id: &str, stored: &Value) -> Value {
    stored_projection(thread_id, stored, true, None)
}

/// [`wire_projection`] of stored records the caller no longer needs: they
/// become the projection, not copied into it.
pub(crate) fn wire_projection_of(thread_id: &str, stored: Value) -> Value {
    stored_projection_owned(thread_id, stored, true, None)
}

/// [`wire_projection_of`] of a window the database chose (`statev2::read::thread_window`): its
/// timeline is the window's rows, and its turn items those rows' and the pending request cards
/// outside them.
pub(crate) fn wire_window_of(
    thread_id: &str,
    records: crate::stored_projection::WindowRecords,
) -> Value {
    let mut projection = stored_projection_owned(
        thread_id,
        records.projection,
        true,
        Some(&records.message_ordinals),
    );
    if let Some(items) = projection["turnItems"].as_array_mut() {
        items.extend(records.cards.iter().map(crate::wire_items::wire_item));
    }
    projection[crate::thread_history::KEPT_FIELD] = records.kept.to_value();
    if let Some((prompt, earlier)) = records.prompt {
        projection[crate::thread_history::KEPT_FIELD]["prompt"] =
            json!({"item":crate::wire_items::wire_item(&prompt),"earlier":earlier});
    }
    projection
}

fn stored_projection(
    thread_id: &str,
    stored: &Value,
    wire: bool,
    message_ordinals: Option<&std::collections::HashMap<String, i64>>,
) -> Value {
    stored_projection_owned(thread_id, stored.clone(), wire, message_ordinals)
}

fn stored_projection_owned(
    thread_id: &str,
    stored: Value,
    wire: bool,
    message_ordinals: Option<&std::collections::HashMap<String, i64>>,
) -> Value {
    let mut projection = stored;
    // The thread's fields in the contract's order, as the reference encodes
    // it; a change made here adds its fields at the end of the stored record.
    let mut thread = ordered_app_thread(&projection["thread"]);
    if let Some(handoff) = projection["thread"]
        .get("handoff")
        .filter(|v| v.is_object())
    {
        thread["handoff"] = handoff.clone();
    }
    projection["thread"] = thread;
    // In ordinal order, as the database reads them: a commit adds the records
    // it creates after the stored ones, such as a resume fallback's handoff,
    // which sits ahead of its run's prompt.
    if let Some(items) = projection["turnItems"].as_array_mut() {
        let ordinal = |item: &Value| item["ordinal"].as_i64();
        if !items.is_sorted_by_key(ordinal) {
            items.sort_by_key(ordinal);
        }
    }
    if wire {
        // The session schema supplies an empty list when compact storage omits it.
        if let Some(sessions) = projection["providerSessions"].as_array_mut() {
            for session in sessions.iter_mut().filter_map(Value::as_object_mut) {
                session
                    .entry("extensionStatuses")
                    .or_insert_with(|| json!([]));
            }
        }
        // As the reference's snapshot window reads them: without a rolled
        // back run's items or input still waiting in the queue. (Only when
        // serving: the full projection is what the database holds.)
        let items: Vec<Value> = crate::projection_shell::visible_turn_items(&projection)
            .into_iter()
            .map(crate::wire_items::wire_item)
            .collect();
        projection["turnItems"] = Value::Array(items);
        if let Some(checkpoints) = projection["checkpoints"].as_array_mut() {
            for checkpoint in checkpoints {
                project_wire_checkpoint(checkpoint);
            }
        }
        if let Some(handoffs) = projection["contextHandoffs"].as_array() {
            projection["contextHandoffs"] = Value::Array(
                handoffs
                    .iter()
                    .map(crate::context_handoff::project_for_wire)
                    .collect(),
            );
        }
    }
    // Served, by the items a snapshot shows: a message still waiting in the
    // queue sorts last, as `Thread::projection` and the reference serve it.
    sort_messages_by_turn_item_order(&mut projection, message_ordinals);
    let visible = crate::projection_shell::visible_turn_items(&projection)
        .into_iter()
        .enumerate()
        .map(|(position, item)| {
            json!({"position":position,"visibility":"local","sourceThreadId":thread_id,
                "sourceItemId":item["id"],"item":item})
        })
        .collect::<Vec<_>>();
    // As the reference reads it: the thread's own `updatedAt`.
    let updated_at = projection["thread"]["updatedAt"].clone();
    if let Some(object) = projection.as_object_mut() {
        // The reference's field order (OrchestrationV2ThreadProjection).
        object.remove("updatedAt");
        object.insert("visibleTurnItems".into(), Value::Array(visible));
        object.insert("updatedAt".into(), updated_at);
    }
    projection
}

/// `projectRewindCheckpoint` in `WireProjection.ts`: mark an intermediate
/// runless baseline (`ordinalWithinScope > 0`) as `conversationOnly: true` on
/// wire projections.
fn project_wire_checkpoint(checkpoint: &mut Value) {
    let is_intermediate_baseline = checkpoint["appRunOrdinal"].is_null()
        && checkpoint["runId"].is_null()
        && checkpoint["ordinalWithinScope"]
            .as_u64()
            .is_some_and(|ordinal| ordinal > 0);
    if is_intermediate_baseline && checkpoint.get("conversationOnly") != Some(&Value::Bool(true)) {
        if let Some(object) = checkpoint.as_object_mut() {
            object.insert("conversationOnly".into(), Value::Bool(true));
        }
    }
}

/// The shell row of a thread whose slim records alone are loaded
/// (`stored_projection::Slim`): derived from them as from the whole
/// projection, since they hold every record the shell looks at, with its
/// item counts adding the turn items they leave out. Those are never hidden
/// by the visibility rule except as a rolled-back run's (the slim records
/// hold every queued input and stop result).
pub(crate) fn slim_shell(thread_id: &str, slim: &crate::stored_projection::SlimView<'_>) -> Value {
    let projection = stored_projection(
        thread_id,
        slim.projection,
        true,
        Some(slim.message_ordinals),
    );
    let mut shell = crate::projection_shell::shell(&projection, SHELL_FIELDS);
    let mut rolled_back = std::collections::HashSet::new();
    for run in projection["runs"].as_array().into_iter().flatten() {
        let id = run["id"].as_str().unwrap_or_default();
        if run["status"] == "rolled_back" {
            rolled_back.insert(id);
        } else {
            rolled_back.remove(id);
        }
    }
    let unloaded: u64 = slim
        .unloaded_items
        .iter()
        .filter(|(run, _)| !run.as_deref().is_some_and(|run| rolled_back.contains(run)))
        .map(|(_, count)| count)
        .sum();
    for key in ["itemCount", "visibleItemCount"] {
        if let Some(count) = shell[key].as_u64() {
            shell[key] = json!(count + unloaded);
        }
    }
    shell
}

/// Milliseconds since the epoch of an ISO timestamp, 0 when it does not
/// parse.
pub(crate) fn iso_millis(value: &Value) -> u64 {
    value
        .as_str()
        .and_then(|text| {
            time::OffsetDateTime::parse(text, &time::format_description::well_known::Rfc3339).ok()
        })
        .map_or(0, |at| {
            (at.unix_timestamp_nanos() / 1_000_000).max(0) as u64
        })
}

impl Thread {
    /// The root scope and its checkpoints, then each nested repository's scope (after the root,
    /// by id) and checkpoints, with every checkpoint ordered by scope id and ordinal as the
    /// reference lists them (`repository%3A...` before `root`).
    fn with_repository_checkpoints(
        &self,
        mut scopes: Vec<Value>,
        mut checkpoints: Vec<Value>,
        run_id: &dyn Fn(u64) -> Option<String>,
        node_of: &dyn Fn(u64) -> String,
    ) -> (Vec<Value>, Vec<Value>) {
        let Some(root) = scopes.first().cloned() else {
            return (scopes, checkpoints);
        };
        if self.repository_checkpoints.is_empty() {
            return (scopes, checkpoints);
        }
        let mut repositories: Vec<Value> = Vec::new();
        for checkpoint in &self.repository_checkpoints {
            let id = repository_scope_id(&self.id, &checkpoint.repository_path);
            let scope = json!({
                "id": id,
                "threadId": self.id,
                "runId": root["runId"],
                "nodeId": root["nodeId"],
                "parentScopeId": root["id"],
                "providerThreadId": root["providerThreadId"],
                "kind": "manual",
                "ordinalWithinParent": 1,
                "advancesAppRunCount": false,
                "cwd": checkpoint.cwd,
                "label": checkpoint.label,
                "repositoryPath": checkpoint.repository_path,
                "createdAt": root["createdAt"],
            });
            match repositories.iter_mut().find(|known| known["id"] == id) {
                // A later record's folder and name are the scope's.
                Some(known) => {
                    known["cwd"] = json!(checkpoint.cwd);
                    known["label"] = json!(checkpoint.label);
                }
                None => repositories.push(scope),
            }
            checkpoints.push(json!({
                "id": scope_checkpoint_id(&id, checkpoint.ordinal),
                "threadId": self.id,
                "scopeId": id,
                "runId": if checkpoint.baseline { None } else { run_id(checkpoint.run_ordinal) },
                "nodeId": node_of(checkpoint.run_ordinal),
                "parentCheckpointId": checkpoint.ordinal.checked_sub(1)
                    .map(|previous| scope_checkpoint_id(&id, previous)),
                "ordinalWithinScope": checkpoint.ordinal,
                "appRunOrdinal": null,
                "ref": checkpoint_ref(&checkpoint.tree, &id, checkpoint.ordinal),
                "status": if checkpoint.stale {
                    "stale"
                } else if checkpoint.missing {
                    "missing"
                } else {
                    "ready"
                },
                "files": checkpoint.files,
                "capturedAt": iso(checkpoint.captured_at),
            }));
        }
        repositories.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
        scopes.extend(repositories);
        checkpoints.sort_by(|a, b| {
            (a["scopeId"].as_str(), a["ordinalWithinScope"].as_u64())
                .cmp(&(b["scopeId"].as_str(), b["ordinalWithinScope"].as_u64()))
        });
        (scopes, checkpoints)
    }
    /// A thread read from `statev2.sqlite` (`projection` as
    /// `statev2::read::thread_projection` returns it). Its snapshots serve the
    /// stored records; the typed fields hold what listing and commands read.
    pub(crate) fn from_stored(projection: Value, project_root: Option<&str>) -> Thread {
        let mut thread = Self::typed_from_stored(&projection, project_root);
        thread.stored = Some(crate::stored_projection::Stored::whole(projection));
        thread
    }

    /// A thread read from `statev2.sqlite` whose slim records alone are
    /// loaded (`statev2::read::slim_projections`): the typed state comes from
    /// its small collections, which the slim records hold whole; the whole
    /// projection is read from `source` when first needed.
    pub(crate) fn from_slim(
        slim: crate::stored_projection::Slim,
        project_root: Option<&str>,
        source: std::sync::Arc<dyn crate::stored_projection::Hydrate>,
    ) -> Thread {
        let mut thread = Self::typed_from_stored(&slim.projection, project_root);
        let mut slim = slim;
        slim.keep_only_shell_records();
        thread.stored = Some(crate::stored_projection::Stored::lazy(
            thread.id.clone(),
            slim,
            source,
        ));
        thread
    }

    /// The typed state of a thread read from `statev2.sqlite`. It reads no
    /// nodes or turn items.
    fn typed_from_stored(projection: &Value, project_root: Option<&str>) -> Thread {
        let row = projection["thread"].clone();
        let text = |key: &str| row[key].as_str().map(str::to_owned);
        let active = projection["runs"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|run| {
                matches!(
                    run["status"].as_str(),
                    Some("preparing" | "starting" | "running" | "waiting")
                )
            });
        // As this server keeps its own threads' messages: what was sent to
        // the thread (users' messages, and the notifications that continue a
        // run). Provider messages are the provider turns' records.
        let messages = projection["messages"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|message| message["role"] == "user")
            .map(|message| crate::ConversationMessage {
                id: message["id"].as_str().unwrap_or_default().to_owned(),
                role: if message["notification"].is_object() {
                    NOTIFICATION_ROLE
                } else {
                    "user"
                }
                .to_owned(),
                content: message["text"].as_str().unwrap_or_default().to_owned(),
                created_at: iso_millis(&message["createdAt"]),
                creation_source: message["creationSource"].as_str().map(str::to_owned),
                scheduled_task_id: message["scheduledTaskId"].as_str().map(str::to_owned),
                follows_thread_selection: message["followsThreadSelection"] == true,
                notification: None,
                steer: None,
                wire: message
                    .get("context")
                    .map(|context| Box::new(json!({"context":context}))),
            })
            .collect();
        let thread_id = text("id").unwrap_or_default();
        let runs = stored_runs(&thread_id, projection);
        let checkpoints = stored_checkpoints(projection);
        let context_handoffs = projection["contextHandoffs"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let provider = Box::new(stored_provider(&thread_id, &row, projection));
        Thread {
            id: thread_id,
            project_id: text("projectId").unwrap_or_default(),
            title: text("title").unwrap_or_default(),
            cwd: text("worktreePath")
                .or_else(|| project_root.map(str::to_owned))
                .unwrap_or_default(),
            status: if active { "running" } else { "idle" }.into(),
            messages,
            runs,
            created_at: iso_millis(&row["createdAt"]),
            archived: !row["archivedAt"].is_null(),
            settled: !row["settledAt"].is_null(),
            snoozed_until: text("snoozedUntil"),
            pinned: !row["pinnedAt"].is_null(),
            unread: false,
            tags: row["tags"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|tag| tag.as_str().map(str::to_owned))
                .collect(),
            checkpoints,
            repository_checkpoints: stored_repository_checkpoints(projection),
            link_requests: Vec::new(),
            context_handoffs,
            context_transfers: Vec::new(),
            handoff_items: Vec::new(),
            inherited_items: Vec::new(),
            provider,
            stored: None,
            revision: 0,
            row,
        }
    }
}

/// The typed runs of a thread read from the shared database, in ordinal
/// order, each keeping its wire id, so this server can queue, start,
/// continue and stop runs on it as on its own threads.
fn stored_runs(thread_id: &str, projection: &Value) -> Vec<crate::Run> {
    let id_of = |wire: &str| crate::Run::uuid_for(wire);
    projection["runs"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|run| {
            let wire = run["id"].as_str()?.to_owned();
            let started = if run["startedAt"].is_null() {
                &run["requestedAt"]
            } else {
                &run["startedAt"]
            };
            Some(crate::Run {
                id: id_of(&wire),
                thread_id: thread_id.to_owned(),
                provider: "default".into(),
                status: run["status"].as_str().unwrap_or("failed").to_owned(),
                started_at: iso_millis(started),
                finished_at: (!run["completedAt"].is_null())
                    .then(|| iso_millis(&run["completedAt"])),
                error: None,
                user_message_id: run["userMessageId"].as_str().map(str::to_owned),
                queue_held: run["queueHeld"] == true,
                restart_cut: None,
                restart_continuation_of: run["restartContinuationOfRunId"].as_str().map(id_of),
                requeued_at: None,
                background_work: run["restartCancelledBackgroundWork"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default(),
                continuation: None,
                resend_owed: false,
                resends: 0,
                // A run this server made keeps its own (UUID) id.
                wire_id: uuid::Uuid::parse_str(&wire).is_err().then_some(wire),
                driver: None,
                model_selection: None,
                output_schema: run["outputSchema"]
                    .is_object()
                    .then(|| Box::new(run["outputSchema"].clone())),
                fresh_context: run["freshContext"] == true,
                ordinal: run["ordinal"]
                    .as_u64()
                    .map(|ordinal| ordinal as u32)
                    .filter(|ordinal| {
                        run["id"].as_str().and_then(crate::Run::id_ordinal) != Some(*ordinal)
                    }),
                cancelled_in_queue: run["status"] == "cancelled" && run["startedAt"].is_null(),
                steering_restarts: 0,
            })
        })
        .collect()
}

/// The checkpoints of a thread read from the shared database.
fn stored_checkpoints(projection: &Value) -> Vec<crate::CheckpointRecord> {
    let scopes = projection["checkpointScopes"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let root = |checkpoint: &&Value| {
        scopes
            .iter()
            .find(|scope| scope["id"] == checkpoint["scopeId"])
            .is_none_or(|scope| !scope["repositoryPath"].is_string())
    };
    projection["checkpoints"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(root)
        .map(|checkpoint| {
            let is_baseline =
                checkpoint["appRunOrdinal"].is_null() && checkpoint["runId"].is_null();
            crate::CheckpointRecord {
                turn_count: checkpoint["appRunOrdinal"]
                    .as_u64()
                    .or_else(|| checkpoint["ordinalWithinScope"].as_u64())
                    .unwrap_or(0),
                tree: stored_checkpoint_tree(checkpoint),
                cwd: scopes
                    .iter()
                    .find(|scope| scope["id"] == checkpoint["scopeId"])
                    .and_then(|scope| scope["cwd"].as_str())
                    .unwrap_or_default()
                    .to_owned(),
                captured_at: iso_millis(&checkpoint["capturedAt"]),
                // A stale checkpoint was ready before a rollback undid its turn.
                ready: matches!(checkpoint["status"].as_str(), Some("ready" | "stale")),
                stale: checkpoint["status"] == "stale",
                baseline: is_baseline,
            }
        })
        .collect()
}

/// The run ordinal an id names (`...ordinal:<n>`, or encoded inside a node id).
fn named_ordinal(id: &str) -> Option<u64> {
    let at = id
        .rfind("ordinal%3A")
        .map(|at| at + "ordinal%3A".len())
        .or_else(|| id.rfind("ordinal:").map(|at| at + "ordinal:".len()))?;
    let digits: String = id[at..].chars().take_while(char::is_ascii_digit).collect();
    digits.parse().ok()
}

/// The nested repositories' checkpoints of a thread read from the shared database.
fn stored_repository_checkpoints(projection: &Value) -> Vec<crate::RepositoryCheckpoint> {
    let scopes = projection["checkpointScopes"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    projection["checkpoints"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|checkpoint| {
            let scope = scopes
                .iter()
                .find(|scope| scope["id"] == checkpoint["scopeId"])?;
            let repository_path = scope["repositoryPath"].as_str()?;
            let run = checkpoint["runId"]
                .as_str()
                .or(checkpoint["nodeId"].as_str());
            Some(crate::RepositoryCheckpoint {
                repository_path: repository_path.to_owned(),
                cwd: scope["cwd"].as_str().unwrap_or(repository_path).to_owned(),
                label: scope["label"].as_str().unwrap_or_default().to_owned(),
                ordinal: checkpoint["ordinalWithinScope"].as_u64().unwrap_or(0),
                run_ordinal: run.and_then(named_ordinal).unwrap_or(0),
                baseline: checkpoint["runId"].is_null(),
                missing: checkpoint["status"] == "missing",
                tree: stored_checkpoint_tree(checkpoint),
                files: checkpoint["files"].as_array().cloned().unwrap_or_default(),
                captured_at: iso_millis(&checkpoint["capturedAt"]),
                stale: checkpoint["status"] == "stale",
            })
        })
        .collect()
}

/// The runs whose provider took the prompt, as the shared database records
/// it: a provider turn ran in one of the run's attempts. The slim records a
/// thread starts with hold the attempts and provider turns, not the agent's
/// messages, so this reads only those.
fn stored_turn_runs(projection: &Value) -> std::collections::HashSet<uuid::Uuid> {
    let list = |key: &str| projection[key].as_array().into_iter().flatten();
    let turn_attempts: std::collections::HashSet<&str> = list("providerTurns")
        .filter_map(|turn| turn["runAttemptId"].as_str())
        .collect();
    list("attempts")
        .filter(|attempt| {
            !attempt["providerTurnId"].is_null()
                || attempt["id"]
                    .as_str()
                    .is_some_and(|id| turn_attempts.contains(id))
        })
        .filter_map(|attempt| attempt["runId"].as_str())
        .map(crate::Run::uuid_for)
        .collect()
}

/// What a thread read from the shared database tells the provider runtime:
/// its provider thread record (named after the run that first used it) and
/// the native thread the next turn resumes.
fn stored_provider(
    thread_id: &str,
    row: &Value,
    projection: &Value,
) -> crate::provider_state::ProviderState {
    let mut state = crate::provider_state::ProviderState {
        stored_turn_runs: stored_turn_runs(projection),
        ..Default::default()
    };
    let threads = projection["providerThreads"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let record = threads
        .iter()
        .find(|t| t["id"] == row["activeProviderThreadId"])
        .or_else(|| {
            threads
                .iter()
                .filter(|t| t["appThreadId"] == thread_id && t["ownerNodeId"].is_null())
                .max_by_key(|t| iso_millis(&t["updatedAt"]))
        });
    let Some(record) = record else {
        return state;
    };
    let driver = record["driver"].as_str().unwrap_or("codex").to_owned();
    let native = &record["nativeThreadRef"];
    let native_id = native["nativeId"].as_str().map(str::to_owned);
    if let Some(id) = native_id.clone().filter(|_| native["strength"] == "strong") {
        state.native_thread = Some(crate::provider_state::NativeThread {
            driver: driver.clone(),
            id,
        });
    }
    // Older ids embed the opening run. Compact ids use the persisted ordinal.
    let first_run = record["id"]
        .as_str()
        .and_then(|id| id.split_once(":native-thread:"))
        .map(|(_, rest)| {
            percent_encoding::percent_decode_str(rest)
                .decode_utf8_lossy()
                .into_owned()
        })
        .and_then(|rest| rest.strip_prefix("pending:").map(str::to_owned))
        .or_else(|| {
            let ordinal = record["firstRunOrdinal"].as_u64()?;
            projection["runs"]
                .as_array()?
                .iter()
                .find(|run| run["ordinal"] == ordinal)?["id"]
                .as_str()
                .map(str::to_owned)
        });
    let turns = projection["providerTurns"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|turn| turn["providerThreadId"] == record["id"])
        .filter_map(|turn| turn["ordinal"].as_u64())
        .max()
        .unwrap_or(0) as usize;
    if let Some(first) = record["firstRunOrdinal"].as_u64() {
        state.prior_turns = Some((turns, first as usize));
    }
    let instance = row["providerInstanceId"].clone();
    let session = projection["providerSessions"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|session| session["providerInstanceId"] == instance)
        .max_by_key(|session| iso_millis(&session["updatedAt"]));
    state.prior_session_id = session.and_then(|session| session["id"].as_str().map(str::to_owned));
    // No session of the thread is live when the database holds none, or its
    // latest is stopped: a restart then has none to stop, as the reference's
    // recovery selects only threads with a live session.
    match session {
        Some(session) if session["status"] == "stopped" => {
            state.session_stopped_at = Some(iso_millis(&session["updatedAt"]));
        }
        None => state.session_stopped_at = Some(iso_millis(&record["updatedAt"])),
        Some(_) => {}
    }
    state.prior_usage = projection["providerTurns"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|turn| turn["providerThreadId"] == record["id"])
        .max_by_key(|turn| turn["ordinal"].as_u64())
        .and_then(|turn| {
            let usage = &turn["tokenUsage"];
            Some((
                record["nativeThreadRef"]["nativeId"]
                    .as_str()
                    .map(str::to_owned),
                usage["usedTokens"].as_u64()?,
                usage["maxTokens"].as_u64(),
            ))
        });
    let budget = &record["nativeMetadata"]["claudeAttachmentBudget"];
    if let (Some(bytes), Some(pages)) = (budget["bytesUsed"].as_u64(), budget["pagesUsed"].as_u64())
    {
        state.attachment_budget = Some((bytes, pages));
    }
    // Only an OpenCode 2 thread's record names the session's model.
    let opencode2 = (driver == crate::workspace::provider::OPENCODE
        && record["nativeMetadata"]["modelSelection"].is_object())
    .then(|| crate::workspace::provider::OpenCode2Thread {
        version: String::new(),
        model_selection: record["nativeMetadata"]["modelSelection"].clone(),
    });
    // fx's turns are the ones whose sessions report these (Rust's other ACP
    // flavors do not read them yet).
    let fx = driver == crate::workspace::provider::FX;
    if let Some(first_run) = first_run {
        state.thread = Some(crate::provider_state::ThreadRecord {
            opencode2,
            delivered_instructions: serde_json::from_value::<
                crate::workspace::provider::AcpInstructionDelivery,
            >(
                record["nativeMetadata"]["deliveredInstructions"].clone()
            )
            .ok()
            .filter(|delivery| native_id.as_ref() == Some(&delivery.native_thread_id)),
            // An ACP agent's session title (`nativeMetadata.title`).
            native_title: record["nativeMetadata"]["title"]
                .as_str()
                .map(str::to_owned),
            // And what fx itself reported of its session: when it changed
            // it, and its context usage (its `usage_update`).
            native_updated_at: fx
                .then(|| record["nativeMetadata"]["updatedAt"].as_str())
                .flatten()
                .map(str::to_owned),
            context_usage: fx
                .then(|| {
                    Some(crate::workspace::provider::ContextUsage {
                        used_tokens: record["contextUsage"]["usedTokens"].as_u64()?,
                        max_tokens: record["contextUsage"]["maxTokens"].as_u64(),
                    })
                })
                .flatten(),
            driver,
            stored_id: record["id"].as_str().map(str::to_owned),
            first_run: crate::Run::uuid_for(&first_run),
            created_at: iso_millis(&record["createdAt"]),
            updated_at: iso_millis(&record["updatedAt"]),
            native_id,
            conversation_head: record["nativeConversationHeadRef"]["nativeId"]
                .as_str()
                .map(str::to_owned),
            background_tasks: record["pendingBackgroundTasks"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|task| {
                    let owner = crate::Run::uuid_for(task["runId"].as_str()?);
                    let mut task = task.clone();
                    let fields = task.as_object_mut()?;
                    for key in ["runId", "itemId", "sourceThreadId"] {
                        fields.remove(key);
                    }
                    Some((task, owner))
                })
                .collect(),
            status: match record["status"].as_str() {
                Some("active") => "active",
                Some("idle") => "idle",
                Some("error") => "error",
                _ => "not_loaded",
            },
            attachment_budget: None,
        });
    }
    state
}

/// The reference's `sortMessagesByTurnItemOrder`: messages in the order of
/// the first user or assistant turn item that shows each, then by creation
/// time and id.
fn sort_messages_by_turn_item_order(
    projection: &mut Value,
    known: Option<&std::collections::HashMap<String, i64>>,
) {
    let mut ordinals: std::collections::HashMap<String, i64> = std::collections::HashMap::new();
    if let Some(known) = known {
        ordinals.clone_from(known);
    }
    for item in projection["turnItems"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|_| known.is_none())
    {
        if !matches!(
            item["type"].as_str(),
            Some("user_message" | "assistant_message")
        ) {
            continue;
        }
        let (Some(message), Some(ordinal)) = (item["messageId"].as_str(), item["ordinal"].as_i64())
        else {
            continue;
        };
        let entry = ordinals.entry(message.to_owned()).or_insert(ordinal);
        *entry = (*entry).min(ordinal);
    }
    let millis = |value: &Value| {
        value
            .as_str()
            .and_then(|text| {
                time::OffsetDateTime::parse(text, &time::format_description::well_known::Rfc3339)
                    .ok()
            })
            .map_or(0, |at| at.unix_timestamp_nanos() / 1_000_000)
    };
    if let Some(messages) = projection["messages"].as_array_mut() {
        messages.sort_by(|left, right| {
            let ordinal = |m: &Value| {
                m["id"]
                    .as_str()
                    .and_then(|id| ordinals.get(id))
                    .copied()
                    .unwrap_or(i64::MAX)
            };
            ordinal(left)
                .cmp(&ordinal(right))
                // Rust stores message times at second precision. Keep the
                // recorded order for equal timestamps, as the reference's
                // millisecond timestamps do for messages created together.
                .then_with(|| millis(&left["createdAt"]).cmp(&millis(&right["createdAt"])))
        });
    }
}

/// Whether `handoff` is the one its target run names (`contextHandoffId`):
/// a merge-back's delta or a provider switch's handoff, prepared for the run.
fn run_handoff(handoff: &Value) -> bool {
    handoff["strategy"] == "fork_delta_summary"
        || handoff["transferId"]
            .as_str()
            .is_some_and(|id| id.starts_with("context-transfer:type:provider_handoff:"))
}

#[cfg(test)]
mod pull_request_tests {
    use super::*;

    #[test]
    fn thread_stacks_require_complete_layers_and_discard_provider_extras() {
        let badge = json!({"number":5,"position":2,"size":2,"base":"main"});
        assert!(pull_request_stack(&badge).is_none());
        assert_eq!(pull_request_stack(&Value::Null), Some(Value::Null));
        let mut stack = json!({
            "number":5,"id":"n5","url":"https://github.com/o/r/stack/5","base":"main",
            "layers":[{"number":8,"headBranch":"a","state":"merged","title":"private"},
                      {"number":9,"headBranch":"b","state":"open","headSha":"abc"}]
        });
        let stored = pull_request_stack(&stack).unwrap();
        assert_eq!(stored["kind"], "native");
        assert_eq!(
            stored["layers"],
            json!([
                {"number":8,"headBranch":"a","state":"merged"},
                {"number":9,"headBranch":"b","state":"open"}
            ])
        );
        stack["layers"][0]["number"] = json!(0);
        assert!(pull_request_stack(&stack).is_none());
    }

    #[test]
    fn unlink_keeps_a_dismissal_and_watch_history_until_explicit_relink() {
        let mut thread = Thread::from_stored(
            json!({"thread": {"id": "t", "projectId": "p", "title": "T"}}),
            Some("/tmp"),
        );
        let mut command = json!({
            "type":"thread.pull-request.link","host":"github.com","repository":"Example/Repo",
            "number":3,"url":"https://github.com/Example/Repo/pull/3","source":"agent"
        });
        thread.row = link_patch(&thread, &command, "first");
        command["watching"] = json!(true);
        thread.row = watch_patch(&thread, &command, "watch");
        let watch = thread.row["pullRequests"][0]["watch"].clone();
        assert_eq!(watch["awaitingBaseline"], "all");
        thread.row["pullRequests"][0]["snapshot"] = json!({"state":"open"});
        thread.row["pullRequests"][0]["reviewTarget"] = json!({"head":"abc"});
        command["type"] = json!("thread.pull-request.unlink");
        thread.row = link_patch(&thread, &command, "unlink");
        let hidden = &thread.row["pullRequests"][0];
        assert_eq!(hidden["source"], "stack-dismissed");
        assert_eq!(hidden["endedWatch"], watch);
        assert!(hidden.get("watch").is_none());
        assert!(hidden.get("reviewTarget").is_none());
        assert_eq!(hidden.get("snapshot"), Some(&Value::Null));
        assert_eq!(hidden.get("stack"), Some(&Value::Null));

        command["type"] = json!("thread.pull-request.link");
        command["source"] = json!("stack");
        assert_eq!(link_patch(&thread, &command, "auto"), json!({}));
        command["source"] = json!("manual");
        let links = link_patch(&thread, &command, "again")["pullRequests"].clone();
        assert_eq!(links.as_array().unwrap().len(), 1);
        assert_eq!(links[0]["source"], "manual");
        assert_eq!(links[0]["linkedAt"], "again");
        assert_eq!(links[0]["endedWatch"], watch);
    }
}

#[cfg(test)]
mod stored_tests {
    use super::*;

    /// Serves `thread` as a restart does: from the records the database
    /// holds of it, not from its typed state.
    fn served_from_records(thread: &Thread) -> Value {
        wire_projection(&thread.id, &thread.full_projection())
    }

    fn timeline(projection: &Value) -> Vec<(u64, String, i64)> {
        projection["visibleTurnItems"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                (
                    row["position"].as_u64().unwrap(),
                    row["item"]["id"].as_str().unwrap().to_owned(),
                    row["item"]["ordinal"].as_i64().unwrap(),
                )
            })
            .collect()
    }

    fn message_ids(projection: &Value) -> Vec<String> {
        projection["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|message| message["id"].as_str().unwrap().to_owned())
            .collect()
    }

    /// A thread whose first run a restart cut off, with a message queued
    /// behind it, held, and the cut-off run's continuation after it, each
    /// run with its provider's answer.
    fn restarted_with_a_queued_message() -> Thread {
        const FIRST: &str = "6f1c1a52-8c4a-4d3e-9a0e-2b8f3c1d7e01";
        const QUEUED: &str = "7a2d2b63-9d5b-4e4f-8b1f-3c9f4d2e8f12";
        const CONTINUATION: &str = "8b3e3c74-ae6c-4f50-9c20-4da05e3f9023";
        let mut store = crate::Store::default();
        let mut id = 0;
        let mut apply = |event: Value| {
            id += 1;
            let record: crate::ServerEvent = serde_json::from_value(
                json!({"id": id, "at": 1_700_000_000_000u64 + id * 1000, "event": event}),
            )
            .unwrap();
            store.apply_record(&record);
        };
        let message = |id: &str, text: &str| json!({"id": id, "role": "user", "content": text, "created_at": 1_700_000_000_000u64});
        let run = |id: &str, status: &str, message: &str| {
            json!({"type": "RunStarted", "data": {"id": id, "thread_id": "t", "provider": "default",
                "status": status, "started_at": 1_700_000_001_000u64, "finished_at": null,
                "error": null, "user_message_id": message, "driver": "codex"}})
        };
        let answer = |run: &str, item: &str, text: &str| {
            json!({"type": "RunProvider", "data": {"run_id": run, "thread_id": "t",
                "event": {"type": "turn_item.updated", "item": {"id": item,
                    "type": "assistant_message", "status": "completed", "text": text}}}})
        };
        apply(json!({"type": "ThreadCreated", "data": {
            "id": "t", "project_id": "p", "title": "T", "cwd": "/tmp", "status": "idle",
            "messages": [], "runs": [], "created_at": 1_700_000_000_000u64, "archived": false,
            "settled": false, "snoozed_until": null, "pinned": false, "unread": false, "tags": []}}));
        apply(
            json!({"type": "MessageAdded", "data": {"thread_id": "t", "message": message("m1", "first")}}),
        );
        apply(run(FIRST, "running", "m1"));
        apply(answer(FIRST, "a1", "working on it"));
        apply(
            json!({"type": "MessageAdded", "data": {"thread_id": "t", "message": message("m2", "and then this")}}),
        );
        apply(run(QUEUED, "queued", "m2"));
        apply(
            json!({"type": "RunFinished", "data": {"run_id": FIRST, "thread_id": "t",
            "status": "cancelled", "error": null}}),
        );
        apply(
            json!({"type": "MessageAdded", "data": {"thread_id": "t", "message": message("m3", "continue")}}),
        );
        apply(run(CONTINUATION, "running", "m3"));
        apply(answer(CONTINUATION, "a2", "done"));
        store.threads.remove("t").unwrap()
    }

    #[test]
    fn a_restarted_thread_serves_its_held_queued_message_last() {
        let thread = restarted_with_a_queued_message();
        let before = thread.projection();
        let after = served_from_records(&thread);
        let messages = message_ids(&before);
        assert_eq!(
            messages.last().map(String::as_str),
            Some("m2"),
            "{messages:?}"
        );
        assert_eq!(message_ids(&after), messages);
        assert_eq!(timeline(&after), timeline(&before));
    }

    #[test]
    fn a_stored_threads_items_are_served_in_ordinal_order() {
        let mut stored = restarted_with_a_queued_message().full_projection();
        let before = timeline(&wire_projection("t", &stored));
        // A commit adds the records it creates after the stored ones: here
        // an item that sits ahead of its run's prompt.
        let items = stored["turnItems"].as_array_mut().unwrap();
        let first = items.remove(0);
        items.push(first);
        assert_eq!(timeline(&wire_projection("t", &stored)), before);
    }

    #[test]
    fn a_stored_thread_gets_the_typed_state_to_run_and_continue_turns() {
        let pending =
            "provider-thread:provider:codex:native-thread:pending%3Arun%3Athread%3At%3Aordinal%3A1";
        let projection = json!({
            "thread": {"id": "t", "projectId": "p", "title": "T", "providerInstanceId": "codex",
                "activeProviderThreadId": pending, "createdAt": "2026-01-01T00:00:00.000Z", "archivedAt": null},
            "runs": [{"id": "run:thread:t:ordinal:1", "status": "cancelled", "requestedAt": "2026-01-01T00:00:01.000Z",
                "startedAt": "2026-01-01T00:00:01.000Z", "completedAt": "2026-01-01T00:00:05.000Z", "userMessageId": "m1"}],
            "messages": [
                {"id": "m1", "role": "user", "text": "hi", "createdAt": "2026-01-01T00:00:01.000Z"},
                {"id": "m2", "role": "assistant", "text": "hello", "createdAt": "2026-01-01T00:00:02.000Z"}],
            "providerThreads": [{"id": pending, "driver": "codex", "appThreadId": "t", "ownerNodeId": null,
                "nativeThreadRef": {"driver": "codex", "nativeId": "native-1", "strength": "strong"},
                "status": "idle", "firstRunOrdinal": 1, "createdAt": "2026-01-01T00:00:01.000Z", "updatedAt": "2026-01-01T00:00:05.000Z"}],
            "providerTurns": [{"id": "turn-1", "providerThreadId": pending, "ordinal": 1,
                "tokenUsage": {"usedTokens": 100, "maxTokens": 1000}}],
            "providerSessions": [{"id": "provider-session:provider-instance:codex:shared", "providerInstanceId": "codex",
                "updatedAt": "2026-01-01T00:00:05.000Z"}],
            "checkpoints": [], "checkpointScopes": [], "turnItems": []
        });
        assert_eq!(
            wire_projection("t", &projection)["providerSessions"][0]["extensionStatuses"],
            json!([])
        );
        let mut compact = projection.clone();
        let saved = "provider-thread:WhVBxFxPhFGF0RT1qjsZtU";
        compact["runs"][0]["ordinal"] = json!(1);
        compact["thread"]["activeProviderThreadId"] = json!(saved);
        compact["providerThreads"][0]["id"] = json!(saved);
        compact["providerTurns"][0]["providerThreadId"] = json!(saved);
        let resumed = Thread::from_stored(compact, Some("/work"));
        assert_eq!(resumed.provider_thread_id().as_deref(), Some(saved));
        assert_eq!(resumed.provider.prior_turns, Some((1, 1)));
        let thread = Thread::from_stored(projection, Some("/work"));
        assert_eq!(thread.runs.len(), 1);
        assert_eq!(thread.runs[0].wire_id(), "run:thread:t:ordinal:1");
        assert_eq!(
            thread.runs[0].id,
            crate::Run::uuid_for("run:thread:t:ordinal:1")
        );
        assert_eq!(thread.runs[0].status, "cancelled");
        // Only what was sent to the thread; provider messages are provider records.
        assert_eq!(thread.messages.len(), 1);
        let provider = &thread.provider;
        assert_eq!(
            provider.native_thread.as_ref().map(|n| n.id.as_str()),
            Some("native-1")
        );
        assert_eq!(
            provider.thread.as_ref().map(|t| t.first_run),
            Some(thread.runs[0].id)
        );
        assert_eq!(provider.prior_turns, Some((1, 1)));
        assert_eq!(
            provider.prior_session_id.as_deref(),
            Some("provider-session:provider-instance:codex:shared")
        );
        assert_eq!(
            provider.prior_usage,
            Some((Some("native-1".into()), 100, Some(1000)))
        );
        // The provider thread record keeps the reference's id.
        assert_eq!(thread.provider_thread_id().as_deref(), Some(pending));
    }
}

#[cfg(test)]
mod sender_note_tests {
    use super::*;

    #[test]
    fn a_queued_runs_scope_keeps_the_time_its_run_was_requested() {
        let (first, queued) = (uuid::Uuid::new_v4(), uuid::Uuid::new_v4());
        let at = |seconds: u64| 1_795_000_000_000u64 + seconds * 1_000;
        let mut thread: crate::Thread = serde_json::from_value(json!({
            "id": "t1", "project_id": "p1", "title": "T", "cwd": "/w",
            "status": "running", "created_at": at(1),
            "archived": false, "settled": false, "snoozed_until": null,
            "pinned": false, "unread": false, "tags": [],
            "messages": [
                {"id": "m1", "role": "user", "content": "hi", "created_at": at(1)},
                {"id": "m2", "role": "user", "content": "next", "created_at": at(2)}],
            "runs": [
                {"id": first, "thread_id": "t1", "provider": "default", "status": "completed",
                 "started_at": at(1), "finished_at": at(2), "error": null, "user_message_id": "m1",
                 "driver": "claudeAgent"},
                // Queued at 2 s, it started when the first run's checkpoint was in, at 5 s.
                {"id": queued, "thread_id": "t1", "provider": "default", "status": "running",
                 "started_at": at(5), "finished_at": null, "error": null, "user_message_id": "m2",
                 "driver": "claudeAgent"}]
        }))
        .expect("a thread");
        thread.checkpoints = vec![crate::CheckpointRecord {
            turn_count: 0,
            tree: "x".into(),
            cwd: "/w".into(),
            captured_at: at(0),
            ready: true,
            stale: false,
            baseline: true,
        }];
        let projection = thread.full_projection();
        assert_eq!(projection["checkpointScopes"][0]["createdAt"], iso(at(2)));
    }

    #[test]
    fn a_checkpoint_never_captured_names_the_references_ref_and_reads_back_without_a_tree() {
        let at = |seconds: u64| 1_795_000_000_000u64 + seconds * 1_000;
        let run = uuid::Uuid::new_v4();
        // A "No project" thread works in a scratch folder that is no Git repository.
        let mut thread: crate::Thread = serde_json::from_value(json!({
            "id": "t1", "project_id": "p1", "title": "T", "cwd": "/scratch/t1",
            "status": "idle", "created_at": at(1),
            "archived": false, "settled": false, "snoozed_until": null,
            "pinned": false, "unread": false, "tags": [],
            "messages": [{"id": "m1", "role": "user", "content": "hi", "created_at": at(1)}],
            "runs": [{"id": run, "thread_id": "t1", "provider": "default", "status": "completed",
                 "started_at": at(1), "finished_at": at(2), "error": null, "user_message_id": "m1",
                 "driver": "claudeAgent"}]
        }))
        .expect("a thread");
        let missing = |turn_count: u64| crate::CheckpointRecord {
            turn_count,
            tree: String::new(),
            cwd: "/scratch/t1".into(),
            captured_at: at(turn_count + 1),
            ready: false,
            stale: false,
            baseline: turn_count == 0,
        };
        thread.checkpoints = vec![missing(0), missing(1)];
        let projection = thread.full_projection();
        let checkpoints = projection["checkpoints"].as_array().expect("checkpoints");
        assert_eq!(checkpoints.len(), 2);
        let prefix = scope_checkpoint_ref_prefix(&checkpoint_scope_id("t1"));
        for (ordinal, checkpoint) in checkpoints.iter().enumerate() {
            assert_eq!(checkpoint["status"], "missing");
            assert_eq!(checkpoint["ref"], format!("{prefix}{ordinal}"));
        }
        // Read back, the ref name is not taken for a snapshot tree.
        let stored = stored_checkpoints(&projection);
        assert_eq!(stored.len(), 2);
        assert!(stored.iter().all(|c| c.tree.is_empty() && !c.ready));

        // Same for a missing repository-scope baseline checkpoint.
        thread.repository_checkpoints = vec![crate::RepositoryCheckpoint {
            repository_path: "/scratch/t1/repo".into(),
            cwd: "/scratch/t1/repo".into(),
            label: "repo".into(),
            ordinal: 0,
            run_ordinal: 0,
            baseline: true,
            missing: true,
            tree: String::new(),
            files: vec![],
            captured_at: at(2),
            stale: false,
        }];
        let projection = thread.full_projection();
        let repo_scope_id = repository_scope_id("t1", "/scratch/t1/repo");
        let repo_cp = projection["checkpoints"]
            .as_array()
            .expect("checkpoints")
            .iter()
            .find(|c| c["scopeId"] == repo_scope_id)
            .expect("repository checkpoint");
        assert_eq!(repo_cp["status"], "missing");
        assert_eq!(
            repo_cp["ref"],
            format!("{}0", scope_checkpoint_ref_prefix(&repo_scope_id))
        );
        let stored_repo = stored_repository_checkpoints(&projection);
        assert_eq!(stored_repo.len(), 1);
        assert!(stored_repo[0].missing && stored_repo[0].tree.is_empty());
    }

    #[test]
    fn a_codex_subagents_wake_is_the_agents_message_and_a_link_answer_is_not() {
        let notification = json!({"source": {"kind": "subagent"}, "outcome": "completed"});
        let wake = crate::ConversationMessage {
            role: NOTIFICATION_ROLE.into(),
            creation_source: Some("server".into()),
            notification: Some(notification.clone()),
            wire: Some(Box::new(
                json!({"createdBy": "agent", "creationSource": "server",
                "notification": notification}),
            )),
            ..Default::default()
        };
        assert!(server_continuation(&wake) && agent_notification(&wake));
        // A link request's answer starts a run the server's way too, but sends no agent message.
        let link = crate::ConversationMessage {
            wire: None,
            ..wake.clone()
        };
        assert!(!agent_notification(&link));
        // Once its run has ended, the snapshot window drops the wake's message.
        let mut projection = json!({"runs": [{"id": "r2", "status": "completed"}],
            "messages": [{"id": "m", "role": "user", "createdBy": "agent", "creationSource": "server",
                "notification": {"outcome": "completed"}, "runId": "r2"}]});
        window_messages(&mut projection);
        assert_eq!(projection["messages"], json!([]));
    }

    #[test]
    fn a_message_nobody_typed_says_who_sent_it() {
        let agent =
            json!({"createdBy": "agent", "creationSource": "mcp", "senderThreadId": "thread:a"});
        assert_eq!(
            with_message_sender_note(&agent, "Hi"),
            "[T3 Code: the agent in T3 thread \"thread:a\" sent this message, not the user.]\n\nHi"
        );
        let tool = json!({"createdBy": "agent", "creationSource": "mcp"});
        assert!(
            with_message_sender_note(&tool, "").starts_with("[T3 Code: this message came through")
        );
        let scheduled = json!({"createdBy": "user", "scheduledTaskId": "task:1"});
        assert!(with_message_sender_note(&scheduled, "Go")
            .starts_with("[T3 Code: scheduled task \"task:1\""));
        // Commands and skill mentions stay as sent, and a person's text is unchanged.
        assert_eq!(with_message_sender_note(&agent, " /compact"), " /compact");
        assert_eq!(
            with_message_sender_note(&agent, "$deploy now"),
            "$deploy now"
        );
        assert_eq!(
            with_message_sender_note(&json!({"createdBy": "user"}), "Hi"),
            "Hi"
        );
    }

    #[test]
    fn app_turn_items_with_placeholder_zero_ordinal_still_sort_after_user_message() {
        let run_id = uuid::Uuid::new_v4();
        let run = crate::Run {
            id: run_id,
            thread_id: "thread:fork".into(),
            provider: "claudeAgent".into(),
            status: "completed".into(),
            started_at: 10,
            finished_at: Some(20),
            error: None,
            user_message_id: Some("msg:1".into()),
            queue_held: false,
            restart_cut: None,
            restart_continuation_of: None,
            requeued_at: None,
            background_work: vec![],
            continuation: None,
            resend_owed: false,
            resends: 0,
            wire_id: Some("run:1".into()),
            driver: Some("claudeAgent".into()),
            model_selection: None,
            output_schema: None,
            fresh_context: false,
            ordinal: Some(1),
            cancelled_in_queue: false,
            steering_restarts: 0,
        };
        let mut thread = Thread {
            id: "thread:fork".into(),
            project_id: "proj:1".into(),
            title: "Fork".into(),
            cwd: "/tmp".into(),
            status: "idle".into(),
            messages: vec![crate::ConversationMessage {
                id: "msg:1".into(),
                role: "user".into(),
                content: "Continue on the fork".into(),
                created_at: 10,
                ..Default::default()
            }],
            runs: vec![run],
            created_at: 10,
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
            row: json!({
                "id": "thread:fork",
                "projectId": "proj:1",
                "title": "Fork",
                "appTurnItems": [{
                    "id": "turn-item:notice",
                    "threadId": "thread:fork",
                    "runId": "run:1",
                    "nodeId": "node:1",
                    "ordinal": 0,
                    "status": "completed",
                    "title": "Native fork failed",
                    "type": "system_notice",
                    "message": "fallback",
                }],
            }),
        };
        thread.link_requests.push(json!({
            "id": "turn-item:handoff",
            "threadId": "thread:fork",
            "runId": "run:1",
            "nodeId": "node:1",
            "ordinal": 1_000_042,
            "status": "waiting",
            "title": "Move this thread",
            "type": "handoff_request",
            "handoffStatus": "pending",
        }));
        let projection = thread.computed_full_projection();
        let items = projection["turnItems"].as_array().unwrap();
        let user_ord = items.iter().find(|i| i["type"] == "user_message").unwrap()["ordinal"]
            .as_u64()
            .unwrap();
        let notice_ord = items
            .iter()
            .find(|i| i["id"] == "turn-item:notice")
            .unwrap()["ordinal"]
            .as_u64()
            .unwrap();
        let handoff_ord = items
            .iter()
            .find(|i| i["id"] == "turn-item:handoff")
            .unwrap()["ordinal"]
            .as_u64()
            .unwrap();
        assert!(
            notice_ord > user_ord,
            "placeholder ordinal 0 on system_notice must be assigned after user_message ({notice_ord} > {user_ord})"
        );
        assert_eq!(handoff_ord, 1_000_042);
    }

    #[test]
    fn only_runs_with_a_provider_turn_count_as_started() {
        let attempt = |run: &str| format!("run-attempt:{run}:attempt:1");
        let projection = json!({
            "attempts": [
                {"id": attempt("run:t:1"), "runId": "run:t:1", "providerTurnId": null},
                {"id": attempt("run:t:2"), "runId": "run:t:2", "providerTurnId": null},
                {"id": attempt("run:t:3"), "runId": "run:t:3", "providerTurnId": "provider-turn:3"}
            ],
            "providerTurns": [{"id": "provider-turn:1", "runAttemptId": attempt("run:t:1")}]
        });
        let started = super::stored_turn_runs(&projection);
        let expected: std::collections::HashSet<_> = ["run:t:1", "run:t:3"]
            .into_iter()
            .map(crate::Run::uuid_for)
            .collect();
        assert_eq!(started, expected);
    }
    #[test]
    fn restart_continuation_projects_source_wire_id_matching_run_id() {
        let mut thread = Thread::from_stored(
            json!({"thread": {"id": "thread:cont", "projectId": "project:1", "title": "Cont"}}),
            Some("/tmp"),
        );
        let run1_id = uuid::Uuid::new_v4();
        let run2_id = uuid::Uuid::new_v4();
        let run1_wire = "run:thread:thread%3Acont:ordinal:1";
        let run2_wire = "run:thread:thread%3Acont:ordinal:2";
        let mk_run = |id: uuid::Uuid,
                      wire: &str,
                      status: &str,
                      ordinal: u64,
                      cont_of: Option<uuid::Uuid>| crate::Run {
            id,
            thread_id: "thread:cont".into(),
            provider: "codex".into(),
            status: status.into(),
            started_at: ordinal * 1_000,
            finished_at: Some(ordinal * 1_000 + 500),
            error: None,
            user_message_id: Some(format!("m{ordinal}")),
            queue_held: false,
            restart_cut: None,
            restart_continuation_of: cont_of,
            requeued_at: None,
            background_work: vec![],
            continuation: None,
            resend_owed: false,
            resends: 0,
            wire_id: Some(wire.into()),
            driver: Some("codex".into()),
            model_selection: None,
            output_schema: None,
            fresh_context: false,
            ordinal: Some(ordinal as u32),
            cancelled_in_queue: false,
            steering_restarts: 0,
        };
        thread
            .runs
            .push(mk_run(run1_id, run1_wire, "cancelled", 1, None));
        thread
            .runs
            .push(mk_run(run2_id, run2_wire, "completed", 2, Some(run1_id)));

        let projection = thread.computed_full_projection();
        let runs = projection["runs"].as_array().unwrap();
        assert_eq!(runs[0]["id"], run1_wire);
        assert_eq!(runs[1]["id"], run2_wire);
        assert_eq!(
            runs[1]["restartContinuationOfRunId"], run1_wire,
            "restartContinuationOfRunId must use the source run's wire_id, not its internal UUID"
        );
    }
}

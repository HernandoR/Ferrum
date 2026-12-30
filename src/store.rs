//! The orchestration event model and its in-memory projection. Platform
//! neutral: compiled for the native server and the workers control plane.
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use uuid::Uuid;

/// Milliseconds since the epoch, from the platform clock: the time an event
/// commits at, as the reference's `DateTime.now` keeps it. Logs written
/// before carry whole seconds, which read as milliseconds ([`millis`]).
pub(crate) fn now() -> u64 {
    crate::platform::now_ms().max(0) as u64
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Project {
    pub id: String,
    pub name: String,
    pub path: String,
    /// When the project was created, in milliseconds since the epoch, as
    /// the reference stores it, so projects created within one second keep
    /// their order. Logs written before carry whole seconds, which read as
    /// milliseconds too ([`millis`]).
    #[serde(deserialize_with = "millis")]
    pub created_at: u64,
}

/// Below this, a logged time is whole seconds (until the year 5138); at or
/// above it, milliseconds (since March 1973).
const MILLIS_FROM: u64 = 100_000_000_000;

/// A logged time in milliseconds, from either unit: logs written before
/// event times moved to milliseconds hold whole seconds.
pub(crate) fn as_millis(value: u64) -> u64 {
    if value < MILLIS_FROM {
        value.saturating_mul(1000)
    } else {
        value
    }
}

/// Deserializes a logged time in milliseconds, from either unit ([`as_millis`]).
pub(crate) fn millis<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    u64::deserialize(deserializer).map(as_millis)
}

/// As [`millis`], for a time that may be absent.
pub(crate) fn option_millis<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<u64>, D::Error> {
    Option::<u64>::deserialize(deserializer).map(|value| value.map(as_millis))
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ConversationMessage {
    pub id: String,
    pub role: String,
    pub content: String,
    /// Milliseconds since the epoch (whole seconds in older logs).
    #[serde(deserialize_with = "millis")]
    pub created_at: u64,
    /// Where a user's message came from (`creationSource`), when not the
    /// web client.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub creation_source: Option<String>,
    /// The scheduled task that sent the message (`scheduledTaskId`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheduled_task_id: Option<String>,
    /// A scheduled delivery that named no model, so it runs on the thread's
    /// selection when it starts (`followsThreadSelection`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub follows_thread_selection: bool,
    /// What a server-sent notification says (`notification`: source,
    /// outcome, summary), for a message in the notification role.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notification: Option<serde_json::Value>,
    /// A user's message that steered a running run: `{runId,
    /// afterProviderItems, nodeId, providerThreadId, providerTurnId}`, with
    /// the run's wire id and how many provider items it had then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub steer: Option<Box<serde_json::Value>>,
    /// The message's own wire fields where they differ from what its role
    /// implies, such as an agent's `createdBy`, its `senderThreadId`, or a
    /// delegated task's `delegatedCompletion`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wire: Option<Box<serde_json::Value>>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Run {
    pub id: Uuid,
    pub thread_id: String,
    pub provider: String,
    pub status: String,
    /// Milliseconds since the epoch (whole seconds in older logs), as are
    /// the run's other times.
    #[serde(deserialize_with = "millis")]
    pub started_at: u64,
    #[serde(default, deserialize_with = "option_millis")]
    pub finished_at: Option<u64>,
    pub error: Option<String>,
    #[serde(default)]
    pub user_message_id: Option<String>,
    #[serde(default)]
    pub queue_held: bool,
    /// How a server restart cut the run off, when one did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restart_cut: Option<RestartCut>,
    /// The run a restart cut off that this run continues.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restart_continuation_of: Option<Uuid>,
    /// When a restart put the run back in the queue, because its provider
    /// never took its prompt.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "option_millis"
    )]
    pub requeued_at: Option<u64>,
    /// Background work a restart cut off that the run's next turn is told
    /// about (`restartCancelledBackgroundWork`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub background_work: Vec<serde_json::Value>,
    /// A restart continuation is owed to this settled run, with the lost
    /// processes it counts (the reference's `processLossCount`). A run a
    /// restart cut off keeps it in [`RestartCut::continuation`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continuation: Option<u32>,
    /// A restart owes the run its prompt again: nobody reviews a scheduled
    /// prompt its provider never took, so it is sent again rather than held
    /// (the reference's `provider-turn.start` restart resend).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub resend_owed: bool,
    /// How many times a restart sent the run's prompt again.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub resends: u32,
    /// The run's id on the wire and in the shared database, when it is not
    /// [`Run::id`]: a run read from `statev2.sqlite`, or a new run on a thread
    /// read from there, has the reference's `run:thread:…:ordinal:…` id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wire_id: Option<String>,
    /// The CLI driver (`codex`, `claudeAgent`) the run's provider instance
    /// ran when it was sent, when it runs one: such a run has the
    /// reference's pending attempt, root node and provider thread from its
    /// dispatch, before the CLI reports its thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub driver: Option<String>,
    /// The thread's model selection when the run was sent: the reference's
    /// run, and the provider session it opens, keep it when the thread's
    /// selection changes during the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_selection: Option<Box<serde_json::Value>>,
    /// The JSON Schema of the result the run was asked to return as data
    /// (`outputSchema`), which `t3_submit_output` checks a submission against.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<Box<serde_json::Value>>,
    /// The message asked for a fresh context: the run starts a new provider
    /// session, without the thread's earlier conversation (`freshContext`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub fresh_context: bool,
    /// The run's ordinal when it is not its id's: a queued run that started
    /// after a newer run moves past it (`nextRunOrdinal`), as the reference
    /// renumbers it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ordinal: Option<u32>,
    /// Cancelled while it waited in the queue, so it never started
    /// (`cancelledBeforeStart`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cancelled_in_queue: bool,
    /// How many times a steering restart started the run over as a new
    /// attempt (`steering_restart`): its attempt ordinal is one more.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub steering_restarts: u32,
}

fn is_zero(value: &u32) -> bool {
    *value == 0
}

impl Run {
    /// The run's id as clients and the shared database know it.
    pub(crate) fn wire_id(&self) -> String {
        self.wire_id.clone().unwrap_or_else(|| self.id.to_string())
    }

    /// The internal id for a run known by `wire_id`: stable, so a run read
    /// from the shared database keeps its id across restarts.
    pub(crate) fn uuid_for(wire_id: &str) -> Uuid {
        if let Ok(id) = Uuid::parse_str(wire_id) {
            return id;
        }
        use sha2::Digest;
        let digest = sha2::Sha256::digest(wire_id.as_bytes());
        let mut bytes = [0u8; 16];
        bytes.copy_from_slice(&digest[..16]);
        uuid::Builder::from_custom_bytes(bytes).into_uuid()
    }

    /// The reference's id for the `ordinal`th run of `thread_id`.
    /// The ordinal a reference run id names (`run:thread:<thread>:ordinal:<n>`).
    pub(crate) fn id_ordinal(id: &str) -> Option<u32> {
        id.rsplit_once(":ordinal:")?.1.parse().ok()
    }
    /// The run's ordinal: as it was renumbered, else its id's, else its
    /// place in the thread (a run from before reference ids).
    pub(crate) fn ordinal_at(&self, index: usize) -> u64 {
        self.ordinal
            .or_else(|| self.wire_id.as_deref().and_then(Self::id_ordinal))
            .map_or(index as u64 + 1, u64::from)
    }
    pub(crate) fn reference_id(thread_id: &str, ordinal: usize) -> String {
        format!(
            "run:thread:{}:ordinal:{ordinal}",
            crate::thread_projection::uri_component(thread_id)
        )
    }
    /// The continuation a restart owes the run, with its lost processes.
    pub(crate) fn owed_continuation(&self) -> Option<u32> {
        self.continuation
            .or_else(|| self.restart_cut.as_ref()?.continuation)
    }
}

/// A run that a server restart cut off, as the reference's
/// ProviderRuntimeRecoveryService reconciles it.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct RestartCut {
    /// The reconcile's trigger: `shutdown` (the server stopped) or `startup`
    /// (it started again after stopping without one).
    pub trigger: String,
    /// When it was cut off (milliseconds; whole seconds in older logs).
    #[serde(deserialize_with = "millis")]
    pub at: u64,
    /// When the run's turn should continue after the restart: how many
    /// processes in a row ended under it (the reference's
    /// `processLossCount`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continuation: Option<u32>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CheckpointRecord {
    pub turn_count: u64,
    pub tree: String,
    pub cwd: String,
    #[serde(deserialize_with = "millis")]
    pub captured_at: u64,
    #[serde(default)]
    pub ready: bool,
    /// A later rollback undid the turn it was taken after (`status: "stale"`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stale: bool,
    /// A baseline materialized before a run (`runId: null`, `appRunOrdinal: null`),
    /// including an intermediate baseline (`ordinalWithinScope > 0`) when earlier runs
    /// captured no checkpoint.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub baseline: bool,
}

impl CheckpointRecord {
    pub(crate) fn is_baseline(&self) -> bool {
        self.baseline || self.turn_count == 0
    }
}
/// A provider thread's conversation head after a rollback (see
/// [`Event::ConversationRolledBack`]).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ProviderHead {
    pub head: Option<String>,
}

/// A checkpoint of one of the repositories a thread works in besides its own folder (the
/// reference's `manual` checkpoint scope with a `repositoryPath`), recorded only for runs that
/// changed it.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct RepositoryCheckpoint {
    /// The repository the scope stands for (`repositoryPath`).
    pub repository_path: String,
    /// Where it was captured (the scope's `cwd`).
    pub cwd: String,
    pub label: String,
    /// `ordinalWithinScope`.
    pub ordinal: u64,
    /// The ordinal of the run that recorded it.
    pub run_ordinal: u64,
    /// The state the run started from (no run of its own).
    #[serde(default)]
    pub baseline: bool,
    /// A baseline whose state is unknown (`status: "missing"`): the repository appeared during
    /// the run, so there is no tree to start from.
    #[serde(default)]
    pub missing: bool,
    pub tree: String,
    #[serde(default)]
    pub files: Vec<serde_json::Value>,
    #[serde(deserialize_with = "millis")]
    pub captured_at: u64,
    /// A later rollback undid the turn it was taken after.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stale: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Thread {
    #[serde(default)]
    pub(crate) row: serde_json::Value,
    pub id: String,
    pub project_id: String,
    pub title: String,
    pub cwd: String,
    pub status: String,
    pub messages: Vec<ConversationMessage>,
    pub runs: Vec<Run>,
    /// Milliseconds since the epoch (whole seconds in older logs).
    #[serde(deserialize_with = "millis")]
    pub created_at: u64,
    pub archived: bool,
    pub settled: bool,
    pub snoozed_until: Option<String>,
    pub pinned: bool,
    pub unread: bool,
    pub tags: Vec<String>,
    #[serde(default)]
    pub checkpoints: Vec<CheckpointRecord>,
    /// The nested repositories' checkpoints, in the order recorded.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repository_checkpoints: Vec<RepositoryCheckpoint>,
    /// The cards in which the thread's agent asked the user to link another
    /// machine or for a secret (`link_request` and `secret_request` turn
    /// items), as last recorded, in the order they were first asked. Each
    /// holds every field but its ordinal.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub link_requests: Vec<serde_json::Value>,
    /// Context handoffs prepared for this thread (`OrchestrationV2ContextHandoff`),
    /// in creation order, holding full `summaryText`, `history`, and `delivery`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub context_handoffs: Vec<serde_json::Value>,
    /// Context transfers this server recorded for the thread
    /// (`OrchestrationV2ContextTransfer`), such as a resume fallback's.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub context_transfers: Vec<serde_json::Value>,
    /// The `handoff` turn items this server recorded for the thread (a resume
    /// fallback's "Recovered context"), each ahead of its run's prompt.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub handoff_items: Vec<serde_json::Value>,
    /// A fork's view of its source's conversation up to the fork
    /// (`visibleTurnItems` rows with `visibility` inherited, then the
    /// synthetic fork marker), taken when it was forked.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inherited_items: Vec<serde_json::Value>,
    /// What provider turns left behind; rebuilt from the log.
    #[serde(skip)]
    pub(crate) provider: Box<crate::provider_state::ProviderState>,
    /// The thread's projection as `statev2.sqlite` holds it, when it was read
    /// from there rather than built by this server's events
    /// (docs/shared-store.md). Read lazily at start-up: see
    /// `stored_projection`.
    #[serde(skip)]
    pub(crate) stored: Option<crate::stored_projection::Stored>,
    /// Counts the commits to this thread (`Store::apply_record`): live
    /// subscribers tell what they have seen by it (`thread_events::token`),
    /// instead of hashing the whole projection.
    #[serde(skip)]
    pub(crate) revision: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", content = "data")]
pub enum Event {
    ProjectCreated(Project),
    ProjectCommitted {
        project: Project,
        row: serde_json::Value,
        command_id: String,
        command_type: String,
        removed_threads: Vec<String>,
    },
    ThreadCreated(Thread),
    /// A link or secret card asked or answered (`link_request.record`,
    /// `secret_request.record`): it replaces the card with its id, or is
    /// added after the others.
    LinkRequestRecorded {
        thread_id: String,
        card: serde_json::Value,
    },
    /// A context handoff was created or its delivery state changed
    /// (`context-handoff.updated`).
    ContextHandoffUpdated {
        thread_id: String,
        handoff: serde_json::Value,
        /// The context transfer the handoff resolves, written with it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        transfer: Option<serde_json::Value>,
        /// The `handoff` turn item that shows it on the thread.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_item: Option<serde_json::Value>,
    },
    MessageAdded {
        thread_id: String,
        message: ConversationMessage,
    },
    /// Move an existing queued message into a live turn in one commit.
    /// The pending run is cancelled without stopping the target turn.
    QueuedMessageSteered {
        thread_id: String,
        queued_run: Uuid,
        message_id: String,
        steer: serde_json::Value,
    },
    MessageEdited {
        thread_id: String,
        message_id: String,
        content: String,
        /// The message's new wire fields, for a queued delegated wake whose
        /// tasks changed.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        wire: Option<serde_json::Value>,
        /// Its new notification card, likewise.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        notification: Option<serde_json::Value>,
    },
    RunReordered {
        thread_id: String,
        run_id: Uuid,
        before_run_id: Option<Uuid>,
    },
    RunStarted(Run),
    RunUpdated(Run),
    RunQueued {
        message: ConversationMessage,
        run: Run,
    },
    RunOutput {
        run_id: Uuid,
        thread_id: String,
        stream: String,
        text: String,
        /// Where the output sits in the workspace's stream for the turn,
        /// when the workspace tracks positions. A restarted server resumes
        /// the turn after the last one recorded.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        position: Option<crate::workspace::StreamPosition>,
    },
    /// A provider turn's event, as the workspace reported it.
    RunProvider {
        run_id: Uuid,
        thread_id: String,
        event: crate::workspace::ProviderEvent,
        /// Text shown by the response streaming filter. The source event stays intact.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        visible_text: Option<String>,
        /// As [`Event::RunOutput`]'s.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        position: Option<crate::workspace::StreamPosition>,
    },
    RunFinished {
        run_id: Uuid,
        thread_id: String,
        status: String,
        error: Option<String>,
    },
    /// A steering restart started the running run over with `message_id`
    /// as its next attempt, on a provider that restarts a turn with new
    /// input (`interrupt_restart`): the attempt that ran is superseded.
    RunRestarted {
        run_id: Uuid,
        thread_id: String,
        message_id: String,
    },
    CheckpointCaptured {
        thread_id: String,
        checkpoint: CheckpointRecord,
    },
    /// A rollback to the checkpoint after run `target` undid the runs after it: each that
    /// ended is `rolled_back` (ended at `at`), and the checkpoints taken after it are stale.
    ConversationRolledBack {
        thread_id: String,
        target: u64,
        at: u64,
        /// The native thread the provider's conversation went on in, when its rollback moved
        /// it (OpenCode forks its session at the rewind boundary).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        native_thread: Option<String>,
        /// The conversation's head after it (`nativeConversationHeadRef`), when the provider's
        /// rewind named one (`head: None` clears it).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provider_head: Option<ProviderHead>,
    },
    /// A nested repository's checkpoint (see [`RepositoryCheckpoint`]).
    RepositoryCheckpointCaptured {
        thread_id: String,
        checkpoint: RepositoryCheckpoint,
    },
    CommandDispatched {
        command_id: String,
        command_type: String,
        thread_id: Option<String>,
        payload: serde_json::Value,
    },
    ThreadPatched {
        thread_id: String,
        patch: serde_json::Value,
    },
    ThreadDeleted {
        thread_id: String,
    },
    /// A server restart's reconciliation of a thread's provider runtime: the
    /// running runs it cut off end cancelled, the queued ones wait to be
    /// sent, and the provider session stops.
    /// The one-time import of this server's own threads and projects into
    /// the shared database (docs/shared-store.md, 2.3): they are written
    /// there whole. Nothing changes here but the commit they were last
    /// written at.
    Imported {
        thread_ids: Vec<String>,
        project_ids: Vec<String>,
    },
    /// A thread change detached the thread's provider session, stopping
    /// `run_ids` mid-turn (the reference's `provider-session.detached`).
    ProviderSessionDetached {
        thread_id: String,
        run_ids: Vec<Uuid>,
        reason: String,
        /// A fresh context detached it: the next turn starts a new session.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        fresh: bool,
    },
    ProviderRuntimeReconciled {
        thread_id: String,
        cut: Vec<(Uuid, RestartCut)>,
        #[serde(default)]
        held: Vec<Uuid>,
        /// Runs whose provider never took the prompt, back in the queue.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        requeued: Vec<Uuid>,
        /// Runs whose provider never took a scheduled prompt, to be sent
        /// again once the server is up.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        resent: Vec<Uuid>,
        /// Items of earlier turns still running in the background (run,
        /// native item id), cancelled.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        stale_items: Vec<(Uuid, String)>,
        /// The background work cancelled, on the run whose next turn is told.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        background: Vec<(Uuid, Vec<serde_json::Value>)>,
        /// A settled run owed a continuation, with its lost processes.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        continued: Option<(Uuid, u32)>,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ServerEvent {
    pub id: u64,
    /// When the event committed, in milliseconds since the epoch. Logs
    /// written before carry whole seconds, which read as milliseconds.
    #[serde(deserialize_with = "millis")]
    pub at: u64,
    pub event: Event,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) receipt: Option<CommandReceipt>,
    /// The domain events a live thread subscriber gets for this commit. The
    /// commit takes one sequence number per event, ending at `id`. Not
    /// logged: a subscriber that resumes later gets a snapshot.
    #[serde(skip)]
    pub(crate) thread_events: Option<std::sync::Arc<crate::thread_events::ThreadEvents>>,
}

impl Event {
    /// The thread whose projection this event can change.
    pub(crate) fn thread_id(&self) -> Option<&str> {
        match self {
            Event::ThreadCreated(thread) => Some(&thread.id),
            Event::MessageAdded { thread_id, .. }
            | Event::QueuedMessageSteered { thread_id, .. }
            | Event::MessageEdited { thread_id, .. }
            | Event::RunReordered { thread_id, .. }
            | Event::RunProvider { thread_id, .. }
            | Event::RunFinished { thread_id, .. }
            | Event::RunRestarted { thread_id, .. }
            | Event::CheckpointCaptured { thread_id, .. }
            | Event::RepositoryCheckpointCaptured { thread_id, .. }
            | Event::ConversationRolledBack { thread_id, .. }
            | Event::ThreadPatched { thread_id, .. }
            | Event::LinkRequestRecorded { thread_id, .. }
            | Event::ContextHandoffUpdated { thread_id, .. }
            | Event::ProviderRuntimeReconciled { thread_id, .. }
            | Event::ProviderSessionDetached { thread_id, .. } => Some(thread_id),
            Event::RunStarted(run) | Event::RunUpdated(run) | Event::RunQueued { run, .. } => {
                Some(&run.thread_id)
            }
            Event::CommandDispatched { thread_id, .. } => thread_id.as_deref(),
            // Output lines are not part of the projection.
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct CommandReceipt {
    pub(crate) command_id: String,
    pub(crate) thread_id: String,
    /// The command's `type`, for the shared database's receipt row.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub(crate) command_type: String,
}

#[derive(Default)]
pub struct Store {
    pub projects: HashMap<String, Project>,
    pub(crate) project_rows: indexmap::IndexMap<String, serde_json::Value>,
    /// Projects read from `statev2.sqlite` rather than committed here. The
    /// reference already folded their settings into `settings.json` when it
    /// migrated, so `server.getSettings` does not fold them again.
    pub(crate) stored_project_ids: std::collections::HashSet<String>,
    /// The sequence of the last commit that touched each thread and project,
    /// to tell at start-up whether the shared database changed it since.
    pub(crate) thread_sequences: HashMap<String, u64>,
    pub(crate) project_sequences: HashMap<String, u64>,
    pub(crate) project_receipts: HashMap<String, (String, String)>,
    pub(crate) deleted_thread_ids: std::collections::HashSet<String>,
    pub(crate) command_receipts: HashMap<String, (String, u64)>,
    pub threads: HashMap<String, Thread>,
    /// The last recorded workspace stream position of each running run.
    pub(crate) turn_positions: HashMap<Uuid, crate::workspace::StreamPosition>,
    /// Reads stored threads' records again, for a projection released while
    /// idle (`projection_eviction`). Set when threads are read lazily.
    pub(crate) stored_source: Option<std::sync::Arc<dyn crate::stored_projection::Hydrate>>,
}
impl Store {
    pub(crate) fn codex_turn_trigger(
        &self,
        run: &crate::Run,
        message: Option<&serde_json::Value>,
    ) -> Option<String> {
        if let Some(source) = run.restart_continuation_of {
            return crate::runtime_recovery::is_note_continuation(
                self.threads.get(&run.thread_id)?,
                source,
            )
            .then(|| "automation".into());
        }
        crate::provider_state::codex_turn_trigger(message?)
    }

    /// `run`'s message as the thread's projection shows it.
    pub(crate) fn run_message(&self, run: &crate::Run) -> Option<serde_json::Value> {
        let message_id = run.user_message_id.as_deref()?;
        let thread = self.threads.get(&run.thread_id)?;
        thread.projection()["messages"]
            .as_array()?
            .iter()
            .find(|message| message["id"] == message_id)
            .cloned()
    }

    /// `threadWorkspaceRoot`: the directory a thread works in (its worktree,
    /// else its project's root), or `None` when the thread or project is gone.
    pub(crate) fn thread_workspace_root(&self, thread_id: &str) -> Option<String> {
        let thread = self.threads.get(thread_id)?;
        let row = thread.stored_row();
        if let Some(worktree) = row["worktreePath"].as_str().filter(|path| !path.is_empty()) {
            return Some(worktree.to_owned());
        }
        self.project_rows
            .get(&thread.project_id)
            .filter(|project| project["deletedAt"].is_null())
            .and_then(|project| project["workspaceRoot"].as_str())
            .map(str::to_owned)
    }
    /// The project rows whose fields fold into the settings clients read:
    /// those committed here. The reference already folded the ones read from
    /// `statev2.sqlite` into `settings.json` when it migrated its settings.
    pub(crate) fn settings_project_rows(&self) -> indexmap::IndexMap<String, serde_json::Value> {
        self.project_rows
            .iter()
            .filter(|(id, _)| !self.stored_project_ids.contains(*id))
            .map(|(id, row)| (id.clone(), row.clone()))
            .collect()
    }

    pub(crate) fn apply_record(&mut self, record: &ServerEvent) {
        match &record.event {
            Event::ProjectCreated(project) => {
                self.project_sequences.insert(project.id.clone(), record.id);
            }
            Event::ProjectCommitted {
                project,
                removed_threads,
                ..
            } => {
                self.project_sequences.insert(project.id.clone(), record.id);
                for id in removed_threads {
                    self.thread_sequences.insert(id.clone(), record.id);
                }
            }
            Event::ThreadDeleted { thread_id } | Event::RunOutput { thread_id, .. } => {
                self.thread_sequences.insert(thread_id.clone(), record.id);
            }
            Event::Imported {
                thread_ids,
                project_ids,
            } => {
                for id in thread_ids {
                    self.thread_sequences.insert(id.clone(), record.id);
                }
                for id in project_ids {
                    self.project_sequences.insert(id.clone(), record.id);
                }
            }
            event => {
                if let Some(id) = event.thread_id() {
                    self.thread_sequences.insert(id.to_owned(), record.id);
                }
            }
        }
        // A restart's reconciliation and a detached session write events only when they change
        // the thread (a session stopped, a turn cut off): then they move its updatedAt too.
        let unchanged = matches!(
            record.event,
            Event::ProviderRuntimeReconciled { .. } | Event::ProviderSessionDetached { .. }
        )
        .then(|| {
            let id = record.event.thread_id()?;
            Some((
                id.to_owned(),
                self.threads.get(id)?.computed_full_projection(),
            ))
        })
        .flatten();
        self.apply_at(&record.event, record.at);
        if let Some((id, before)) = unchanged {
            if let Some(thread) = self.threads.get_mut(&id) {
                if thread.computed_full_projection() != before {
                    if !thread.row.is_object() {
                        thread.row = serde_json::json!({});
                    }
                    thread.row["updatedAt"] =
                        serde_json::json!(crate::thread_projection::iso(record.at));
                }
            }
        }
        // Every event the reference writes on a thread moves its updatedAt to
        // when it was committed (`applyToProjection`): the records that
        // always change the thread's projection. A patch sets the row's
        // updatedAt itself when it changes it; provider output is not in the
        // projection; a command receipt may write no event at all, and a detached
        // session or a restart's reconciliation is handled above.
        if matches!(
            record.event,
            Event::MessageAdded { .. }
                | Event::QueuedMessageSteered { .. }
                | Event::MessageEdited { .. }
                | Event::RunReordered { .. }
                | Event::RunStarted(_)
                | Event::RunUpdated(_)
                | Event::RunQueued { .. }
                | Event::RunProvider { .. }
                | Event::RunFinished { .. }
                | Event::RunRestarted { .. }
                | Event::CheckpointCaptured { .. }
                | Event::RepositoryCheckpointCaptured { .. }
                | Event::ConversationRolledBack { .. }
                | Event::LinkRequestRecorded { .. }
                | Event::ContextHandoffUpdated { .. }
        ) {
            if let Some(thread) = record
                .event
                .thread_id()
                .and_then(|id| self.threads.get_mut(id))
            {
                if !thread.row.is_object() {
                    thread.row = serde_json::json!({});
                }
                thread.row["updatedAt"] =
                    serde_json::json!(crate::thread_projection::iso(record.at));
            }
        }
        // Every commit to a thread moves its revision on (live subscribers
        // follow it, `thread_events::token`), except provider output, which
        // is not part of the projection and which they skip. A plane rebuilt
        // from its log replays these, so it reaches the same revisions.
        if !matches!(record.event, Event::RunOutput { .. }) {
            if let Some(thread) = record
                .event
                .thread_id()
                .and_then(|id| self.threads.get_mut(id))
            {
                thread.revision += 1;
            }
        }
        if let Some(receipt) = &record.receipt {
            self.command_receipts.insert(
                receipt.command_id.clone(),
                (receipt.thread_id.clone(), record.id),
            );
        }
    }

    /// Apply `event`, committed at `at` (milliseconds).
    fn apply_at(&mut self, event: &Event, at: u64) {
        match event {
            Event::ProjectCreated(p) => {
                self.project_rows.insert(p.id.clone(), wire_project(p));
                self.projects.insert(p.id.clone(), p.clone());
            }
            Event::ProjectCommitted {
                project,
                row,
                command_id,
                command_type,
                removed_threads,
            } => {
                self.project_rows.insert(project.id.clone(), row.clone());
                self.project_receipts.insert(
                    command_id.clone(),
                    (project.id.clone(), command_type.clone()),
                );
                if row["deletedAt"].is_null() {
                    self.projects.insert(project.id.clone(), project.clone());
                } else {
                    self.projects.remove(&project.id);
                }
                for id in removed_threads {
                    self.threads.remove(id);
                    self.deleted_thread_ids.insert(id.clone());
                }
            }
            Event::ThreadCreated(t) => {
                self.threads.insert(t.id.clone(), t.clone());
            }
            Event::MessageAdded { thread_id, message } => {
                if let Some(t) = self.threads.get_mut(thread_id) {
                    t.messages.push(message.clone());
                }
            }
            Event::QueuedMessageSteered {
                thread_id,
                queued_run,
                message_id,
                steer,
            } => {
                if let Some(thread) = self.threads.get_mut(thread_id) {
                    let run = thread.runs.iter_mut().find(|run| {
                        run.id == *queued_run
                            && run.status == "queued"
                            && run.user_message_id.as_ref() == Some(message_id)
                    });
                    let message = thread.messages.iter_mut().find(|m| m.id == *message_id);
                    if let (Some(run), Some(message)) = (run, message) {
                        run.status = "cancelled".into();
                        run.finished_at = Some(at);
                        run.cancelled_in_queue = true;
                        run.queue_held = false;
                        message.steer = Some(Box::new(steer.clone()));
                    }
                }
            }
            Event::LinkRequestRecorded { thread_id, card } => {
                if let Some(t) = self.threads.get_mut(thread_id) {
                    match t.link_requests.iter_mut().find(|c| c["id"] == card["id"]) {
                        Some(existing) => *existing = card.clone(),
                        None => t.link_requests.push(card.clone()),
                    }
                }
            }
            Event::ContextHandoffUpdated {
                thread_id,
                handoff,
                transfer,
                turn_item,
            } => {
                if let Some(t) = self.threads.get_mut(thread_id) {
                    if !handoff.is_null() {
                        upsert_by_id(&mut t.context_handoffs, handoff);
                    }
                    if let Some(transfer) = transfer {
                        upsert_by_id(&mut t.context_transfers, transfer);
                    }
                    if let Some(item) = turn_item {
                        upsert_by_id(&mut t.handoff_items, item);
                    }
                }
            }
            Event::MessageEdited {
                thread_id,
                message_id,
                content,
                wire,
                notification,
            } => {
                if let Some(t) = self.threads.get_mut(thread_id) {
                    if let Some(message) = t.messages.iter_mut().find(|m| m.id == *message_id) {
                        message.content = content.clone();
                        if let Some(wire) = wire {
                            message.wire = Some(Box::new(wire.clone()));
                        }
                        if let Some(notification) = notification {
                            message.notification = Some(notification.clone());
                        }
                    }
                }
            }
            Event::RunQueued { message, run } => {
                if let Some(thread) = self.threads.get_mut(&run.thread_id) {
                    if let Some(existing) = thread.messages.iter_mut().find(|m| m.id == message.id)
                    {
                        *existing = message.clone();
                    } else {
                        thread.messages.push(message.clone());
                    }
                    thread.status = if run.status == "preparing" {
                        "preparing"
                    } else {
                        "running"
                    }
                    .into();
                    thread.runs.push(run.clone());
                }
            }
            Event::RunStarted(run) => {
                if let Some(t) = self.threads.get_mut(&run.thread_id) {
                    t.status = "running".into();
                    if let Some(existing) =
                        t.runs.iter_mut().find(|candidate| candidate.id == run.id)
                    {
                        // A queued run leaving the queue takes its provider thread not loaded
                        // until its turn reports it (`startNextQueuedRun`), unless it errored.
                        // A fresh context runs on a new provider thread, leaving this one.
                        if existing.status == "queued" && !run.fresh_context {
                            if let Some(thread) = t.provider.thread.as_mut() {
                                if thread.status != "error" {
                                    thread.status = "not_loaded";
                                    thread.updated_at = run.started_at;
                                }
                            }
                        }
                        *existing = run.clone();
                    } else {
                        t.runs.push(run.clone());
                    }
                }
            }
            Event::RunUpdated(run) => {
                if let Some(t) = self.threads.get_mut(&run.thread_id) {
                    if let Some(existing) =
                        t.runs.iter_mut().find(|candidate| candidate.id == run.id)
                    {
                        let unstarted = existing.status == "queued" && run.status == "cancelled";
                        *existing = run.clone();
                        existing.cancelled_in_queue |= unstarted;
                    } else {
                        t.runs.push(run.clone());
                    }
                    t.status = match run.status.as_str() {
                        "completed" => "idle".into(),
                        "queued" => "running".into(),
                        status => status.into(),
                    };
                }
            }
            Event::RunReordered {
                thread_id,
                run_id,
                before_run_id,
            } => {
                if let Some(t) = self.threads.get_mut(thread_id) {
                    let Some(index) = t.runs.iter().position(|run| run.id == *run_id) else {
                        return;
                    };
                    let run = t.runs.remove(index);
                    let target = before_run_id
                        .and_then(|id| t.runs.iter().position(|candidate| candidate.id == id))
                        .unwrap_or(t.runs.len());
                    t.runs.insert(target, run);
                }
            }
            Event::RunOutput {
                run_id, position, ..
            } => {
                if let Some(position) = position {
                    self.turn_positions.insert(*run_id, *position);
                }
            }
            Event::RunRestarted {
                run_id,
                thread_id,
                message_id,
            } => {
                if let Some(thread) = self.threads.get_mut(thread_id) {
                    thread.restart_run(*run_id, message_id, at);
                }
            }
            Event::RunProvider {
                run_id,
                thread_id,
                event,
                visible_text,
                position,
            } => {
                if let Some(position) = position {
                    self.turn_positions.insert(*run_id, *position);
                }
                if let Some(thread) = self.threads.get_mut(thread_id) {
                    thread
                        .provider
                        .apply_snapshot(*run_id, event, at, visible_text.as_deref());
                    // Startup may fail before the provider accepts the attempt.
                    if let Some(attempt) = thread.provider.runs.get_mut(run_id).filter(|attempt| {
                        attempt.native_thread_id.is_some() || attempt.turn_started
                    }) {
                        attempt.started_modes.get_or_insert_with(|| serde_json::json!({
                            "runtimeMode": thread.row["runtimeMode"].as_str().unwrap_or("full-access"),
                            "interactionMode": thread.row["interactionMode"].as_str().unwrap_or("default"),
                        }));
                    }
                    // A steer's status, on its message (its turn item).
                    if let crate::workspace::ProviderEvent::SteerUpdated {
                        message_id,
                        status,
                        untaken,
                        unread_notice_after,
                    } = event
                    {
                        if let Some(message) = thread
                            .messages
                            .iter_mut()
                            .find(|message| &message.id == message_id)
                        {
                            if let Some(steer) = message.steer.as_mut() {
                                if steer["status"].as_str() != Some(status.as_str()) {
                                    steer["status"] = serde_json::json!(status);
                                    steer["statusAt"] = serde_json::json!(at);
                                }
                                if *untaken {
                                    steer["untaken"] = serde_json::json!(true);
                                }
                                if let Some(after) = unread_notice_after {
                                    steer["unreadNoticeAt"] = serde_json::json!(at);
                                    steer["unreadNoticeAfter"] = serde_json::json!(after);
                                }
                            }
                        }
                    }
                    if let crate::workspace::ProviderEvent::ProviderThread { driver, .. } = event {
                        // As the turn starts (its session opening), not
                        // when the CLI reports its session later on.
                        if driver == crate::workspace::provider::CLAUDE_AGENT
                            && thread.provider.session_title_run != Some(*run_id)
                        {
                            thread.provider.session_title = Some(thread.title.clone());
                            thread.provider.session_title_run = Some(*run_id);
                        }
                    }
                }
            }
            Event::RunFinished {
                run_id,
                thread_id,
                status,
                error,
            } => {
                self.turn_positions.remove(run_id);
                if let Some(t) = self.threads.get_mut(thread_id) {
                    t.status = if status == "completed" {
                        "idle".into()
                    } else {
                        status.clone()
                    };
                    if let Some(run) = t.runs.iter_mut().find(|r| r.id == *run_id) {
                        if run.status == "queued" && status == "cancelled" {
                            run.cancelled_in_queue = true;
                        }
                        run.status = status.clone();
                        run.error = error.clone();
                        run.finished_at = Some(at);
                    }
                }
            }
            Event::CheckpointCaptured {
                thread_id,
                checkpoint,
            } => {
                if let Some(thread) = self.threads.get_mut(thread_id) {
                    if !thread.checkpoints.iter().any(|candidate| {
                        candidate.turn_count == checkpoint.turn_count
                            && candidate.tree == checkpoint.tree
                    }) {
                        thread.checkpoints.push(checkpoint.clone());
                        thread
                            .checkpoints
                            .sort_by_key(|candidate| candidate.turn_count);
                    }
                }
            }
            Event::RepositoryCheckpointCaptured {
                thread_id,
                checkpoint,
            } => {
                if let Some(thread) = self.threads.get_mut(thread_id) {
                    if !thread.repository_checkpoints.iter().any(|candidate| {
                        candidate.repository_path == checkpoint.repository_path
                            && candidate.ordinal == checkpoint.ordinal
                    }) {
                        thread.repository_checkpoints.push(checkpoint.clone());
                    }
                }
            }
            Event::ConversationRolledBack {
                thread_id,
                target,
                at,
                native_thread,
                provider_head,
            } => {
                if let Some(thread) = self.threads.get_mut(thread_id) {
                    // Later turns resume the conversation the rollback left.
                    if let Some(native) = native_thread {
                        if let Some(current) = thread.provider.native_thread.as_mut() {
                            current.id = native.clone();
                        }
                        if let Some(record) = thread.provider.thread.as_mut() {
                            record.native_id = Some(native.clone());
                        }
                    }
                    if let (Some(provider_head), Some(record)) =
                        (provider_head, thread.provider.thread.as_mut())
                    {
                        record.conversation_head = provider_head.head.clone();
                    }
                    for (index, run) in thread.runs.iter_mut().enumerate() {
                        if index as u64 + 1 > *target
                            && matches!(
                                run.status.as_str(),
                                "completed" | "interrupted" | "failed" | "cancelled"
                            )
                        {
                            run.status = "rolled_back".into();
                            run.finished_at = Some(*at);
                        }
                    }
                    for checkpoint in &mut thread.checkpoints {
                        if checkpoint.turn_count > *target && checkpoint.ready {
                            checkpoint.stale = true;
                        }
                    }
                    for checkpoint in &mut thread.repository_checkpoints {
                        if checkpoint.ordinal > *target && !checkpoint.missing {
                            checkpoint.stale = true;
                        }
                    }
                }
            }
            Event::CommandDispatched { .. } => {}
            Event::ThreadPatched { thread_id, patch } => {
                if let Some(thread) = self.threads.get_mut(thread_id) {
                    if let Some(fields) = patch["row"].as_object() {
                        let mut row = thread.stored_row();
                        let target = row.as_object_mut().unwrap();
                        for (key, value) in fields {
                            if key == "handoff" && value.is_null() {
                                target.remove(key);
                            } else {
                                target.insert(key.clone(), value.clone());
                            }
                        }
                        thread.row = row;
                    }
                    if let Some(value) = patch.get("title").and_then(serde_json::Value::as_str) {
                        thread.title = value.to_owned();
                    }
                    if let Some(value) = patch.get("project_id").and_then(serde_json::Value::as_str)
                    {
                        thread.project_id = value.to_owned();
                    }
                    // The folder its turns run in, when its workspace changes.
                    if let Some(value) = patch.get("cwd").and_then(serde_json::Value::as_str) {
                        thread.cwd = value.to_owned();
                    }
                    if let Some(value) = patch.get("archived").and_then(serde_json::Value::as_bool)
                    {
                        thread.archived = value;
                    }
                    if let Some(value) = patch.get("settled").and_then(serde_json::Value::as_bool) {
                        thread.settled = value;
                    }
                    if let Some(value) = patch.get("pinned").and_then(serde_json::Value::as_bool) {
                        thread.pinned = value;
                    }
                    if let Some(value) = patch.get("unread").and_then(serde_json::Value::as_bool) {
                        thread.unread = value;
                    }
                    if let Some(value) = patch.get("status").and_then(serde_json::Value::as_str) {
                        thread.status = value.to_owned();
                    }
                    // The runs a stop or interrupt asked to end, as of then.
                    for run in patch["interruptRequested"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|run| run.as_str()?.parse::<Uuid>().ok())
                    {
                        let slot = thread.provider.runs.get(&run).map_or(0, |r| r.items.len());
                        thread
                            .provider
                            .interrupt_requests
                            .entry(run)
                            .or_insert((at, slot));
                        if let Some(reason) = patch["interruptReason"].as_str() {
                            thread
                                .provider
                                .interrupt_reasons
                                .entry(run)
                                .or_insert_with(|| reason.to_owned());
                        }
                    }
                    if patch["settleBackgroundTasks"] == true {
                        let through: Option<std::collections::HashSet<Uuid>> = patch
                            .get("throughRunIds")
                            .and_then(serde_json::Value::as_array)
                            .map(|ids| {
                                ids.iter()
                                    .filter_map(|v| v.as_str()?.parse::<Uuid>().ok())
                                    .collect()
                            });
                        thread.provider.settle_background_work(at, through.as_ref());
                    }
                    if let Some(value) = patch.get("snoozed_until") {
                        thread.snoozed_until = value.as_str().map(str::to_owned);
                    }
                    if let Some(values) = patch.get("tags").and_then(serde_json::Value::as_array) {
                        thread.tags = values
                            .iter()
                            .filter_map(serde_json::Value::as_str)
                            .map(str::to_owned)
                            .collect();
                    }
                }
            }
            Event::ThreadDeleted { thread_id } => {
                self.threads.remove(thread_id);
                self.deleted_thread_ids.insert(thread_id.clone());
            }
            Event::Imported { .. } => {}
            Event::ProviderSessionDetached {
                thread_id,
                run_ids,
                fresh,
                ..
            } => {
                if let Some(thread) = self.threads.get_mut(thread_id) {
                    thread.provider.detach_session(at, run_ids, *fresh);
                }
            }
            Event::ProviderRuntimeReconciled {
                thread_id,
                cut,
                held,
                requeued,
                resent,
                stale_items,
                background,
                continued,
            } => {
                for (run_id, _) in cut {
                    self.turn_positions.remove(run_id);
                }
                if let Some(thread) = self.threads.get_mut(thread_id) {
                    for (run_id, restart) in cut {
                        if let Some(run) = thread.runs.iter_mut().find(|r| r.id == *run_id) {
                            run.status = "cancelled".into();
                            run.finished_at = Some(restart.at);
                            run.restart_cut = Some(restart.clone());
                        }
                    }
                    for run in thread.runs.iter_mut().filter(|r| held.contains(&r.id)) {
                        run.queue_held = true;
                    }
                    for run in thread.runs.iter_mut().filter(|r| requeued.contains(&r.id)) {
                        run.status = "queued".into();
                        run.queue_held = true;
                        run.requeued_at = Some(at);
                        run.finished_at = None;
                    }
                    for run in thread.runs.iter_mut().filter(|r| resent.contains(&r.id)) {
                        run.resend_owed = true;
                    }
                    // A blocking wait dies with its turn: an app-owned
                    // subagent the cut run waited on wakes its parent's
                    // continuation when it finishes, as an async task.
                    let cut_ids: Vec<String> = cut.iter().map(|(id, _)| id.to_string()).collect();
                    if let Some(tasks) = thread.row["subagents"].as_array_mut() {
                        for task in tasks.iter_mut().filter(|task| {
                            task["origin"] == "app_owned"
                                && task["completionWake"] == "settled_only"
                                && task["runId"]
                                    .as_str()
                                    .is_some_and(|id| cut_ids.iter().any(|c| c == id))
                                && matches!(
                                    task["status"].as_str(),
                                    Some("pending" | "running" | "waiting")
                                )
                        }) {
                            task["completionWake"] = serde_json::json!("always");
                            task["updatedAt"] =
                                serde_json::json!(crate::thread_projection::iso(at));
                        }
                    }
                    for (run, item) in stale_items {
                        thread
                            .provider
                            .cancelled_items
                            .insert((*run, item.clone()), at);
                    }
                    for (run_id, work) in background {
                        if let Some(run) = thread.runs.iter_mut().find(|r| r.id == *run_id) {
                            run.background_work =
                                crate::runtime_recovery::merge_work(&run.background_work, work);
                        }
                    }
                    if let Some((run_id, losses)) = continued {
                        if let Some(run) = thread.runs.iter_mut().find(|r| r.id == *run_id) {
                            run.continuation = Some(*losses);
                        }
                    }
                    if !cut.is_empty() {
                        thread.status = "cancelled".into();
                    }
                    thread.provider.stop_session(at);
                }
            }
        }
    }
}

pub(crate) fn iso(time: time::OffsetDateTime) -> String {
    time.format(time::macros::format_description!(
        "[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:3]Z"
    ))
    .expect("valid project timestamp")
}
pub(crate) fn wire_project(p: &Project) -> serde_json::Value {
    let at = iso(time::OffsetDateTime::from_unix_timestamp_nanos(
        i128::from(p.created_at) * 1_000_000,
    )
    .unwrap_or(time::OffsetDateTime::UNIX_EPOCH));
    serde_json::json!({"id":p.id,"title":p.name,"hasCustomTitle":false,"workspaceRoot":p.path,"repositoryIdentity":null,"faviconPath":null,"projectIcon":null,"defaultModelSelection":null,"defaultThreadEnvMode":null,"autoPull":false,"scripts":[],"trackedFolders":[],"pinnedAt":null,"archivedAt":null,"createdAt":at,"updatedAt":at,"deletedAt":null})
}

/// `orchestration.getOlderSettledThreads`: settled threads older than
/// `params.before`, newest first, with each project's count, as of `sequence`.
pub(crate) fn older_settled_threads(
    store: &Store,
    sequence: u64,
    params: &serde_json::Value,
) -> serde_json::Value {
    use serde_json::json;
    let before = params["before"]["settledAt"].as_str().unwrap_or_default();
    let after_id = params["before"]["threadId"].as_str();
    let project_ids = params["projectIds"].as_array();
    let in_projects = |thread: &&crate::Thread| {
        project_ids.is_none_or(|ids| {
            ids.iter()
                .any(|id| id.as_str() == Some(thread.project_id.as_str()))
        })
    };
    let mut older: Vec<&crate::Thread> = store
        .threads
        .values()
        .filter(|thread| {
            thread.settled
                && !thread.archived
                && in_projects(thread)
                && thread.row["settledAt"].as_str().is_some_and(|at| {
                    at < before
                        || (at == before && after_id.is_some_and(|id| thread.id.as_str() > id))
                })
        })
        .collect();
    older.sort_by(|a, b| {
        b.row["settledAt"]
            .as_str()
            .unwrap_or_default()
            .cmp(a.row["settledAt"].as_str().unwrap_or_default())
            .then_with(|| a.id.cmp(&b.id))
    });
    let mut counts = std::collections::BTreeMap::<String, usize>::new();
    for thread in &older {
        *counts.entry(thread.project_id.clone()).or_default() += 1;
    }
    let limit = params["limit"].as_i64().unwrap_or(0).clamp(0, 50) as usize;
    let threads = if limit == 0 {
        Vec::new()
    } else {
        older.into_iter().take(limit).map(|t| t.shell()).collect()
    };
    json!({"snapshotSequence":sequence,"threads":threads,"counts":counts.into_iter().map(|(project_id,count)|json!({"projectId":project_id,"count":count})).collect::<Vec<_>>()})
}

/// Replace the record of `records` with `record`'s id, or add it.
fn upsert_by_id(records: &mut Vec<serde_json::Value>, record: &serde_json::Value) {
    match records
        .iter_mut()
        .find(|existing| existing["id"] == record["id"])
    {
        Some(existing) => *existing = record.clone(),
        None => records.push(record.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_project_logged_in_whole_seconds_reads_in_milliseconds() {
        let read = |created_at: u64| {
            serde_json::from_value::<Project>(
                json!({"id": "p", "name": "P", "path": "/p", "created_at": created_at}),
            )
            .unwrap()
            .created_at
        };
        // A log from before milliseconds.
        assert_eq!(read(1_795_000_000), 1_795_000_000_000);
        assert_eq!(read(1_795_000_000_123), 1_795_000_000_123);
        let project = Project {
            id: "p".into(),
            name: "P".into(),
            path: "/p".into(),
            created_at: 1_795_000_000_123,
        };
        assert_eq!(
            wire_project(&project)["createdAt"],
            "2026-11-18T11:06:40.123Z"
        );
    }

    #[test]
    fn a_log_written_in_whole_seconds_reads_in_milliseconds() {
        // Records from before event times moved to milliseconds: every time
        // they hold is whole seconds.
        let run_id = Uuid::new_v4();
        let old_run = json!({
            "id": run_id, "thread_id": "t1", "provider": "codex",
            "status": "cancelled", "started_at": 1_795_000_000,
            "finished_at": 1_795_000_002, "error": null,
            "requeued_at": 1_795_000_003,
            "restart_cut": {"trigger": "shutdown", "at": 1_795_000_004}
        });
        let old_thread = json!({
            "id": "t1", "project_id": "p1", "title": "T", "cwd": "/w",
            "status": "idle", "runs": [old_run], "created_at": 1_795_000_000,
            "messages": [{"id": "m1", "role": "user", "content": "hi",
                          "created_at": 1_795_000_001}],
            "archived": false, "settled": false, "snoozed_until": null,
            "pinned": false, "unread": false, "tags": [],
            "checkpoints": [{"turn_count": 1, "tree": "x", "cwd": "/w",
                             "captured_at": 1_795_000_005}]
        });
        let line = json!({"id": 1, "at": 1_795_000_006,
                          "event": {"type": "ThreadCreated", "data": old_thread}});
        let records = crate::event_log::parse_ndjson(&line.to_string());
        let [record] = records.as_slice() else {
            panic!("one record: {records:?}");
        };
        assert_eq!(record.at, 1_795_000_006_000);
        let Event::ThreadCreated(thread) = &record.event else {
            panic!("a thread");
        };
        assert_eq!(thread.created_at, 1_795_000_000_000);
        assert_eq!(thread.messages[0].created_at, 1_795_000_001_000);
        assert_eq!(thread.checkpoints[0].captured_at, 1_795_000_005_000);
        let run = &thread.runs[0];
        assert_eq!(run.started_at, 1_795_000_000_000);
        assert_eq!(run.finished_at, Some(1_795_000_002_000));
        assert_eq!(run.requeued_at, Some(1_795_000_003_000));
        assert_eq!(
            run.restart_cut.as_ref().map(|cut| cut.at),
            Some(1_795_000_004_000)
        );
        // A run not finished, logged without the optional times.
        let open: Run = serde_json::from_value(json!({
            "id": run_id, "thread_id": "t1", "provider": "codex",
            "status": "running", "started_at": 1_795_000_000_123u64, "error": null
        }))
        .unwrap();
        assert_eq!(
            (open.started_at, open.finished_at),
            (1_795_000_000_123, None)
        );
        assert_eq!(open.requeued_at, None);
        // A record written now keeps its milliseconds through the log.
        let mut written = record.clone();
        written.at = 1_795_000_006_789;
        let line = serde_json::to_string(&written).unwrap();
        assert_eq!(
            crate::event_log::parse_ndjson(&line)[0].at,
            1_795_000_006_789
        );
        assert_eq!(
            crate::thread_projection::iso(written.at),
            "2026-11-18T11:06:46.789Z"
        );
    }

    #[test]
    fn a_finished_run_ends_when_its_record_was_committed() {
        // Live subscribers are sent what a commit changes, worked out on a
        // copy of the thread before the store applies it; and a restart
        // replays the log. Both need the record alone to decide the run's
        // end, not the clock when it is applied.
        let run_id = Uuid::new_v4();
        let mut store = Store::default();
        store.threads.insert(
            "t1".into(),
            Thread {
                row: json!({}),
                id: "t1".into(),
                project_id: "p1".into(),
                title: "T".into(),
                cwd: "/w".into(),
                status: "running".into(),
                messages: vec![],
                runs: vec![serde_json::from_value(json!({
                    "id": run_id,
                    "thread_id": "t1",
                    "provider": "codex",
                    "status": "running",
                    "started_at": 1,
                    "finished_at": null,
                    "error": null,
                }))
                .expect("a run")],
                created_at: 1,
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
                provider: Box::default(),
                stored: None,
                revision: 0,
            },
        );
        store.apply_record(&ServerEvent {
            id: 1,
            at: 7,
            event: Event::RunFinished {
                run_id,
                thread_id: "t1".into(),
                status: "completed".into(),
                error: None,
            },
            receipt: None,
            thread_events: None,
        });
        assert_eq!(store.threads["t1"].runs[0].finished_at, Some(7));
    }

    #[test]
    fn a_queued_run_that_starts_takes_its_provider_thread_not_loaded() {
        let (first, queued) = (Uuid::new_v4(), Uuid::new_v4());
        let run = |id: Uuid, status: &str, started_at: u64| -> Run {
            serde_json::from_value(json!({"id": id, "thread_id": "t1", "provider": "default",
                "status": status, "started_at": started_at, "finished_at": null, "error": null}))
            .expect("a run")
        };
        let commit = |store: &mut Store, at: u64, event: Event| {
            store.apply_record(&ServerEvent {
                id: at,
                at,
                event,
                receipt: None,
                thread_events: None,
            });
        };
        // A thread whose first run opened a provider thread, with a second run queued.
        let store_with_queue = || {
            let mut store = Store::default();
            let mut thread: Thread = serde_json::from_value(json!({
                "id": "t1", "project_id": "p1", "title": "T", "cwd": "/w",
                "status": "running", "messages": [], "runs": [], "created_at": 1,
                "archived": false, "settled": false, "snoozed_until": null,
                "pinned": false, "unread": false, "tags": []
            }))
            .expect("a thread");
            thread.runs = vec![run(first, "completed", 1), run(queued, "queued", 1)];
            store.threads.insert("t1".into(), thread);
            commit(
                &mut store,
                2,
                Event::RunProvider {
                    visible_text: None,
                    run_id: first,
                    thread_id: "t1".into(),
                    event: crate::workspace::ProviderEvent::ProviderThread {
                        driver: crate::workspace::provider::CLAUDE_AGENT.into(),
                        native_thread_id: "s1".into(),
                        resumed: false,
                        model: None,
                        opencode2: None,
                        native_title: None,
                        native_updated_at: None,
                        context_usage: None,
                        session_started: None,
                    },
                    position: None,
                },
            );
            store
        };
        let status = |store: &Store| {
            store.threads["t1"]
                .provider
                .thread
                .as_ref()
                .map(|t| t.status)
        };
        let mut store = store_with_queue();
        assert_ne!(status(&store), Some("not_loaded"));
        // A run started again in place (a resend) leaves it as it is.
        commit(&mut store, 3, Event::RunStarted(run(first, "running", 3)));
        assert_ne!(status(&store), Some("not_loaded"));
        commit(&mut store, 4, Event::RunStarted(run(queued, "running", 4)));
        assert_eq!(status(&store), Some("not_loaded"));
        // A fresh context runs on a new provider thread, leaving this one as it was.
        let mut fresh_store = store_with_queue();
        let mut fresh = run(queued, "running", 4);
        fresh.fresh_context = true;
        commit(&mut fresh_store, 4, Event::RunStarted(fresh));
        assert_ne!(status(&fresh_store), Some("not_loaded"));
    }

    #[test]
    fn a_claude_session_keeps_the_title_its_turn_started_with() {
        // The reference names a Claude session as its turn starts; a title
        // generated meanwhile reaches the session only on its next turn.
        let run_id = Uuid::new_v4();
        let mut store = Store::default();
        store.threads.insert(
            "t1".into(),
            serde_json::from_value(json!({
                "id": "t1", "project_id": "p1", "title": "Seed", "cwd": "/w",
                "status": "running", "messages": [], "runs": [], "created_at": 1,
                "archived": false, "settled": false, "snoozed_until": null,
                "pinned": false, "unread": false, "tags": []
            }))
            .expect("a thread"),
        );
        let thread_event = |at| ServerEvent {
            id: at,
            at,
            event: Event::RunProvider {
                visible_text: None,
                run_id,
                thread_id: "t1".into(),
                event: crate::workspace::ProviderEvent::ProviderThread {
                    driver: crate::workspace::provider::CLAUDE_AGENT.into(),
                    native_thread_id: "s1".into(),
                    resumed: false,
                    model: None,

                    opencode2: None,
                    native_title: None,
                    native_updated_at: None,
                    context_usage: None,
                    session_started: None,
                },
                position: None,
            },
            receipt: None,
            thread_events: None,
        };
        store.apply_record(&thread_event(1));
        store.threads.get_mut("t1").unwrap().title = "Generated".into();
        // The CLI reports its session again once it is up.
        store.apply_record(&thread_event(2));
        assert_eq!(
            store.threads["t1"].provider.session_title.as_deref(),
            Some("Seed")
        );
    }
}

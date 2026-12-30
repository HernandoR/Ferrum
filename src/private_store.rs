//! `ferrum-private.sqlite`: what this server keeps about its threads that
//! `statev2.sqlite` does not hold (docs/shared-store.md, 2.2).
//!
//! `statev2.sqlite` holds every thread's projection, and its schema must stay
//! the reference's. This server's typed model of a thread (its runs and what
//! was sent to it, as commands read them) holds more than the projection
//! does: restart cut-offs, owed resends and continuations, each message's
//! steer and notification, the provider session a fresh context left. The
//! private store keeps that, one row per thread, with the V2 sequence of the
//! last commit it reflects. It keeps no projection records: a thread's turn
//! items, nodes and messages stay in `statev2.sqlite` only.
//!
//! At start-up every thread is read from `statev2.sqlite`
//! (`statev2::load_into`), then [`PrivateStore::restore`] lays each thread's
//! private state over it. Each commit writes the database first and the
//! private store after it, on a writer thread, so a crash can leave a row
//! behind the database. A row behind it is laid over the thread only when it
//! agrees with the thread's records ([`ThreadState::agrees_with`]): a lost
//! provider stream changes nothing private, and a lost commit that did, or
//! another server's, shows in the records; the thread is then rebuilt from
//! its rows.
//!
//! A home with only the old journal (`events.jsonl`) replays it once, then
//! publishes a private store from the result and renames the journal to
//! `events.jsonl.migrated` ([`PrivateStore::publish`]). Storage cleanup removes
//! the renamed journal a week later ([`remove_retired_journals`]).
use crate::event_log::EventLog;
use crate::provider_state::ThreadRecord;
use crate::{
    CheckpointRecord, ConversationMessage, Event, RepositoryCheckpoint, Run, ServerEvent, Store,
    Thread,
};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::borrow::Cow;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use uuid::Uuid;

pub const FILE_NAME: &str = "ferrum-private.sqlite";
/// The journal a home kept before the private store.
pub const LEGACY_LOG: &str = "events.jsonl";
const MIGRATED_LOG: &str = "events.jsonl.migrated";
/// How long a renamed journal is kept after its last write: the time to go back to a build
/// from before the private store. Nothing reads it once the private store exists.
pub const RETIRED_JOURNAL_GRACE: std::time::Duration =
    std::time::Duration::from_secs(7 * 24 * 60 * 60);
/// Parity fixtures only: a fresh home started with this set keeps the
/// journal as builds before the private store did and never publishes one,
/// so a test can make a home from before it.
const LEGACY_LOG_ENV: &str = "T3CODE_TEST_LEGACY_EVENT_LOG";

/// Where [`PrivateStore::create`] builds a store before publishing it:
/// `<prefix><pid>-<random>`.
const STAGED_PREFIX: &str = ".ferrum-private-create-";

/// `PRAGMA user_version` of the schema below. A later version adds its
/// changes as a step from the one before, in [`Database::migrate`].
const SCHEMA_VERSION: i64 = 1;
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS private_threads (
    thread_id TEXT PRIMARY KEY,
    sequence INTEGER NOT NULL,
    deleted INTEGER NOT NULL DEFAULT 0,
    state_json TEXT
);
CREATE TABLE IF NOT EXISTS private_projects (
    project_id TEXT PRIMARY KEY,
    sequence INTEGER NOT NULL
);";

/// Keys of a thread's row that hold projection records rather than the
/// thread's own fields: a native subagent's child thread keeps its turn items,
/// messages and nodes there (`native_subagents`), and a thread read from an
/// older store its provider records. `statev2.sqlite` holds them as records,
/// so the private store leaves them out.
const PROJECTION_ROW_KEYS: [&str; 9] = [
    "nodes",
    "nativeTurnItems",
    "nativeMessages",
    "attempts",
    "providerSessions",
    "providerThreads",
    "providerTurns",
    "runtimeRequests",
    "contextTransfers",
];

/// A thread's private state, as `private_threads.state_json` holds it: its
/// typed fields, without those that hold projection records (forks' inherited
/// items, handoff items and context handoffs, which `statev2.sqlite` holds
/// and `Thread::from_stored` reads), the row keys `statev2.sqlite` does not
/// hold, and what its provider state cannot read from the database.
#[derive(Serialize, Deserialize)]
struct ThreadState<'a> {
    project_id: Cow<'a, str>,
    title: Cow<'a, str>,
    cwd: Cow<'a, str>,
    status: Cow<'a, str>,
    created_at: u64,
    archived: bool,
    settled: bool,
    snoozed_until: Option<Cow<'a, str>>,
    pinned: bool,
    unread: bool,
    tags: Cow<'a, [String]>,
    messages: Cow<'a, [ConversationMessage]>,
    runs: Cow<'a, [Run]>,
    #[serde(default)]
    checkpoints: Cow<'a, [CheckpointRecord]>,
    #[serde(default)]
    repository_checkpoints: Cow<'a, [RepositoryCheckpoint]>,
    #[serde(default)]
    link_requests: Cow<'a, [Value]>,
    #[serde(default)]
    context_transfers: Cow<'a, [Value]>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    row: Map<String, Value>,
    #[serde(default)]
    provider: ProviderPrivate,
}

impl<'a> ThreadState<'a> {
    fn of(thread: &'a Thread) -> Self {
        let row = match &thread.row {
            Value::Object(row) => row
                .iter()
                .filter(|(key, _)| {
                    !crate::thread_projection::APP_FIELDS.contains(&key.as_str())
                        && !PROJECTION_ROW_KEYS.contains(&key.as_str())
                })
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
            _ => Map::new(),
        };
        Self {
            project_id: Cow::Borrowed(&thread.project_id),
            title: Cow::Borrowed(&thread.title),
            cwd: Cow::Borrowed(&thread.cwd),
            status: Cow::Borrowed(&thread.status),
            created_at: thread.created_at,
            archived: thread.archived,
            settled: thread.settled,
            snoozed_until: thread.snoozed_until.as_deref().map(Cow::Borrowed),
            pinned: thread.pinned,
            unread: thread.unread,
            tags: Cow::Borrowed(&thread.tags),
            messages: Cow::Borrowed(&thread.messages),
            runs: Cow::Borrowed(&thread.runs),
            checkpoints: Cow::Borrowed(&thread.checkpoints),
            repository_checkpoints: Cow::Borrowed(&thread.repository_checkpoints),
            link_requests: Cow::Borrowed(&thread.link_requests),
            context_transfers: Cow::Borrowed(&thread.context_transfers),
            row,
            provider: ProviderPrivate::of(&thread.provider),
        }
    }

    fn json(thread: &Thread) -> serde_json::Result<String> {
        serde_json::to_string(&ThreadState::of(thread))
    }

    /// Whether this state agrees with `thread`, read from `statev2.sqlite`,
    /// on what both hold: the thread's own fields, its users' messages, and
    /// its runs with their status. A commit that changes any private
    /// state of note also changes one of those (a run starts, ends or is cut
    /// off; a message is sent); a provider turn's stream changes none, except
    /// for a turn's end, which settles its run's status.
    fn agrees_with(&self, thread: &Thread) -> bool {
        use crate::thread_projection::run_status;
        // Users' messages: the records show a notification only as a turn item.
        let sent = |messages: &[ConversationMessage]| -> Vec<String> {
            let mut ids: Vec<String> = messages
                .iter()
                .filter(|message| message.role == "user")
                .map(|message| message.id.clone())
                .collect();
            ids.sort_unstable();
            ids
        };
        let runs = |runs: &[Run]| -> std::collections::BTreeMap<Uuid, &'static str> {
            runs.iter()
                .map(|run| {
                    // A running run's records say it is still starting, or
                    // waiting on a request, while its typed status does not.
                    let status = match run_status(&run.status) {
                        "starting" | "waiting" => "running",
                        status => status,
                    };
                    (run.id, status)
                })
                .collect()
        };
        self.project_id == thread.project_id
            && self.title == thread.title
            && self.archived == thread.archived
            && self.settled == thread.settled
            && self.pinned == thread.pinned
            && runs(&self.runs) == runs(&thread.runs)
            && sent(&self.messages) == sent(&thread.messages)
    }

    /// Lays this state over `thread`, read from `statev2.sqlite`.
    fn install(self, thread: &mut Thread) {
        thread.project_id = self.project_id.into_owned();
        thread.title = self.title.into_owned();
        thread.cwd = self.cwd.into_owned();
        thread.status = self.status.into_owned();
        thread.created_at = self.created_at;
        thread.archived = self.archived;
        thread.settled = self.settled;
        thread.snoozed_until = self.snoozed_until.map(Cow::into_owned);
        thread.pinned = self.pinned;
        thread.unread = self.unread;
        thread.tags = self.tags.into_owned();
        thread.messages = self.messages.into_owned();
        thread.runs = self.runs.into_owned();
        thread.checkpoints = self.checkpoints.into_owned();
        thread.repository_checkpoints = self.repository_checkpoints.into_owned();
        thread.link_requests = self.link_requests.into_owned();
        thread.context_transfers = self.context_transfers.into_owned();
        if !self.row.is_empty() {
            if !thread.row.is_object() {
                thread.row = Value::Object(Map::new());
            }
            if let Some(row) = thread.row.as_object_mut() {
                row.extend(self.row);
            }
        }
        self.provider.install(&mut thread.provider);
    }
}

/// What a thread's provider state holds that its records in `statev2.sqlite`
/// do not tell (`thread_projection::stored_provider` reads the rest): a fresh
/// context's pending new session, the Claude session's title, the provider
/// threads of the instances the thread left, which a switch back resumes, and
/// the native thread the next turn resumes, which the records keep after a
/// turn's end broke it.
#[derive(Default, Serialize, Deserialize)]
struct ProviderPrivate {
    /// `None` when the row predates it; `Some(None)` when there is none.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    native_thread: Option<Option<NativeRef>>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    fresh_session: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    session_title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    session_title_run: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    other_threads: Vec<OtherThread>,
}

impl ProviderPrivate {
    fn of(provider: &crate::provider_state::ProviderState) -> Self {
        Self {
            native_thread: Some(provider.native_thread.as_ref().map(|native| NativeRef {
                driver: native.driver.clone(),
                id: native.id.clone(),
            })),
            fresh_session: provider.fresh_session,
            session_title: provider.session_title.clone(),
            session_title_run: provider.session_title_run,
            other_threads: provider.other_threads.iter().map(OtherThread::of).collect(),
        }
    }

    fn install(self, provider: &mut crate::provider_state::ProviderState) {
        // A turn's end that broke the native thread leaves the records'
        // strong reference to it: the private state's `None` wins. Otherwise
        // the records' reference, which a commit lost after this row cannot
        // make older, wins over this one.
        match self.native_thread {
            Some(None) => provider.native_thread = None,
            Some(Some(native)) if provider.native_thread.is_none() => {
                provider.native_thread = Some(crate::provider_state::NativeThread {
                    driver: native.driver,
                    id: native.id,
                });
            }
            _ => {}
        }
        provider.fresh_session = self.fresh_session;
        provider.session_title = self.session_title;
        provider.session_title_run = self.session_title_run;
        if provider.other_threads.is_empty() {
            provider.other_threads = self
                .other_threads
                .into_iter()
                .map(OtherThread::record)
                .collect();
        }
    }
}

/// A field present in the JSON, `null` included.
fn present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

#[derive(Serialize, Deserialize)]
struct NativeRef {
    driver: String,
    id: String,
}

/// A provider thread the thread left: what resuming it takes.
#[derive(Serialize, Deserialize)]
struct OtherThread {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    stored_id: Option<String>,
    driver: String,
    first_run: Uuid,
    created_at: u64,
    updated_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    native_id: Option<String>,
    status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    conversation_head: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    attachment_budget: Option<(u64, u64)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    delivered_instructions: Option<crate::workspace::provider::AcpInstructionDelivery>,
}

impl OtherThread {
    fn of(record: &ThreadRecord) -> Self {
        Self {
            stored_id: record.stored_id.clone(),
            driver: record.driver.clone(),
            first_run: record.first_run,
            created_at: record.created_at,
            updated_at: record.updated_at,
            native_id: record.native_id.clone(),
            status: record.status.to_owned(),
            conversation_head: record.conversation_head.clone(),
            attachment_budget: record.attachment_budget,
            delivered_instructions: record.delivered_instructions.clone(),
        }
    }

    fn record(self) -> ThreadRecord {
        ThreadRecord {
            stored_id: self.stored_id,
            driver: self.driver,
            first_run: self.first_run,
            created_at: self.created_at,
            updated_at: self.updated_at,
            native_id: self.native_id,
            status: match self.status.as_str() {
                "active" => "active",
                "idle" => "idle",
                "error" => "error",
                _ => "not_loaded",
            },
            conversation_head: self.conversation_head,
            background_tasks: Vec::new(),
            opencode2: None,
            native_title: None,
            attachment_budget: self.attachment_budget,
            delivered_instructions: self.delivered_instructions,
            native_updated_at: None,
            context_usage: None,
        }
    }
}

/// One change to the private store.
#[derive(Debug)]
enum Update {
    Thread {
        id: String,
        sequence: u64,
        change: ThreadChange,
    },
    Project {
        id: String,
        sequence: u64,
    },
}

#[derive(Debug)]
enum ThreadChange {
    /// Only the sequence moved: the commit changed nothing private.
    Sequence,
    State(String),
    Deleted,
}

/// Threads whose state the writer failed to write: their next commit
/// writes it again.
type Lost = Arc<Mutex<HashSet<String>>>;

/// Works out what each commit changes in the private store.
#[derive(Default)]
struct Recorder {
    /// The threads whose state this process wrote. A thread's first write
    /// carries its state whatever the commit, since the row may hold an
    /// older one or none.
    written: HashSet<String>,
    lost: Lost,
}

impl Recorder {
    fn updates(&mut self, record: &ServerEvent, store: &Store) -> Vec<Update> {
        let sequence = record.id;
        let project = |id: &str| Update::Project {
            id: id.to_owned(),
            sequence,
        };
        match &record.event {
            Event::ProjectCreated(created) => vec![project(&created.id)],
            Event::ProjectCommitted {
                project: committed,
                removed_threads,
                ..
            } => std::iter::once(project(&committed.id))
                .chain(removed_threads.iter().map(|id| self.deleted(id, sequence)))
                .collect(),
            Event::ThreadDeleted { thread_id } => vec![self.deleted(thread_id, sequence)],
            Event::Imported {
                thread_ids,
                project_ids,
            } => thread_ids
                .iter()
                .filter_map(|id| self.thread(store, id, sequence, true))
                .chain(project_ids.iter().map(|id| project(id)))
                .collect(),
            Event::RunOutput { thread_id, .. } => self
                .thread(store, thread_id, sequence, false)
                .into_iter()
                .collect(),
            event => event
                .thread_id()
                .and_then(|id| self.thread(store, id, sequence, Self::changes_state(event)))
                .into_iter()
                .collect(),
        }
    }

    /// Whether `event` may change a thread's private state. A provider
    /// turn's stream (its items, deltas, usage and requests) changes only
    /// its projection, which `statev2.sqlite` holds, and the provider records
    /// read from there. A turn's end can give up its native thread, and a
    /// dispatched command's record changes nothing.
    fn changes_state(event: &Event) -> bool {
        use crate::workspace::ProviderEvent;
        match event {
            Event::RunProvider { event, .. } => matches!(
                event,
                ProviderEvent::ProviderThread { .. }
                    | ProviderEvent::SteerUpdated { .. }
                    | ProviderEvent::TurnTerminal { .. }
            ),
            Event::CommandDispatched { .. } => false,
            _ => true,
        }
    }

    fn thread(&mut self, store: &Store, id: &str, sequence: u64, state: bool) -> Option<Update> {
        let thread = store.threads.get(id)?;
        let lost = self
            .lost
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id);
        let change = if state || lost || !self.written.contains(id) {
            match ThreadState::json(thread) {
                Ok(state) => {
                    self.written.insert(id.to_owned());
                    ThreadChange::State(state)
                }
                // The database holds the commit already. The row stays
                // behind it, and the thread's next commit tries again.
                Err(error) => {
                    tracing::error!(%error, thread_id = id, "could not serialize a thread's private state");
                    self.lost
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(id.to_owned());
                    return None;
                }
            }
        } else {
            ThreadChange::Sequence
        };
        Some(Update::Thread {
            id: id.to_owned(),
            sequence,
            change,
        })
    }

    fn deleted(&mut self, id: &str, sequence: u64) -> Update {
        self.written.remove(id);
        Update::Thread {
            id: id.to_owned(),
            sequence,
            change: ThreadChange::Deleted,
        }
    }

    /// Every thread and project this server committed to, as `store` holds
    /// them: what a migrated journal publishes.
    fn snapshot(&mut self, store: &Store) -> Vec<Update> {
        let mut updates: Vec<Update> = store
            .thread_sequences
            .iter()
            .filter_map(|(id, &sequence)| {
                if store.threads.contains_key(id) {
                    self.thread(store, id, sequence, true)
                } else {
                    store
                        .deleted_thread_ids
                        .contains(id)
                        .then(|| self.deleted(id, sequence))
                }
            })
            .collect();
        updates.extend(
            store
                .project_sequences
                .iter()
                .map(|(id, &sequence)| Update::Project {
                    id: id.clone(),
                    sequence,
                }),
        );
        updates
    }
}

/// The private store's SQLite file.
struct Database {
    conn: Connection,
}

impl Database {
    fn open(path: &Path) -> anyhow::Result<Self> {
        let conn = Connection::open(path)?;
        conn.busy_timeout(std::time::Duration::from_millis(5000))?;
        let _: String = conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
        // Every commit is durable: state lives on a network file system
        // whose local cache a lost machine takes with it.
        conn.execute_batch("PRAGMA synchronous = FULL;")?;
        let mut database = Self { conn };
        database.migrate(path)?;
        Ok(database)
    }

    fn migrate(&mut self, path: &Path) -> anyhow::Result<()> {
        let version: i64 = self
            .conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))?;
        if version > SCHEMA_VERSION {
            anyhow::bail!(
                "{} has schema version {version}, newer than this server's {SCHEMA_VERSION}. It was written by a newer Ferrum; use that build. The file was not changed.",
                path.display()
            );
        }
        if version < SCHEMA_VERSION {
            let transaction = self.conn.transaction()?;
            transaction.execute_batch(SCHEMA)?;
            transaction.execute_batch(&format!("PRAGMA user_version = {SCHEMA_VERSION}"))?;
            transaction.commit()?;
        }
        Ok(())
    }

    /// Writes `updates`, in order, in one transaction.
    fn write(&mut self, updates: &[Update]) -> rusqlite::Result<()> {
        let transaction = self.conn.transaction()?;
        for update in updates {
            match update {
                Update::Thread {
                    id,
                    sequence,
                    change: ThreadChange::Sequence,
                } => {
                    transaction
                        .prepare_cached(
                            "INSERT INTO private_threads (thread_id, sequence) VALUES (?1, ?2)
                             ON CONFLICT(thread_id) DO UPDATE SET sequence = excluded.sequence",
                        )?
                        .execute(params![id, *sequence as i64])?;
                }
                Update::Thread {
                    id,
                    sequence,
                    change,
                } => {
                    let (deleted, state) = match change {
                        ThreadChange::State(state) => (false, Some(state.as_str())),
                        _ => (true, None),
                    };
                    transaction
                        .prepare_cached(
                            "INSERT INTO private_threads (thread_id, sequence, deleted, state_json)
                             VALUES (?1, ?2, ?3, ?4)
                             ON CONFLICT(thread_id) DO UPDATE SET
                               sequence = excluded.sequence,
                               deleted = excluded.deleted,
                               state_json = excluded.state_json",
                        )?
                        .execute(params![id, *sequence as i64, deleted, state])?;
                }
                Update::Project { id, sequence } => {
                    transaction
                        .prepare_cached(
                            "INSERT INTO private_projects (project_id, sequence) VALUES (?1, ?2)
                             ON CONFLICT(project_id) DO UPDATE SET sequence = excluded.sequence",
                        )?
                        .execute(params![id, *sequence as i64])?;
                }
            }
        }
        transaction.commit()
    }
}

/// The native server's [`EventLog`]: it keeps each thread's private state
/// rather than a record of every commit. A commit works out what it changes
/// with the store held and hands it to a writer thread, which writes it, so
/// no disk I/O happens while the store is locked.
pub struct PrivateLog {
    recorder: Recorder,
    writer: Writer,
}

impl PrivateLog {
    fn open(path: &Path) -> anyhow::Result<Self> {
        let recorder = Recorder::default();
        let writer = Writer::spawn(Database::open(path)?, recorder.lost.clone())?;
        Ok(Self { recorder, writer })
    }
}

impl EventLog for PrivateLog {
    /// Nothing: the store is read from `statev2.sqlite` and the private
    /// state laid over it ([`PrivateStore::restore`]), not replayed.
    fn load(&mut self) -> anyhow::Result<Vec<ServerEvent>> {
        Ok(Vec::new())
    }

    /// Nothing before the store applies `record`: [`EventLog::applied`]
    /// writes what it changed.
    fn append(&mut self, _record: &ServerEvent) -> anyhow::Result<()> {
        Ok(())
    }

    fn applied(&mut self, record: &ServerEvent, store: &Store) {
        let updates = self.recorder.updates(record, store);
        if !updates.is_empty() {
            self.writer.send(updates);
        }
    }

    fn flush(&mut self) -> crate::event_log::FlushWait {
        let shared = self.writer.shared.clone();
        let sent = shared.lock().sent;
        Box::new(move || shared.wait_written(sent))
    }
}

/// What commits handed the writer thread and it has not written yet, kept
/// as one update per thread and project: however far the writer falls
/// behind, it holds a row per thread, not a state per commit.
#[derive(Default)]
struct Queue {
    pending: indexmap::IndexMap<(bool, String), Update>,
    /// How many batches commits handed over, and how many of those the
    /// writer wrote or failed to write.
    sent: u64,
    done: u64,
    /// The first write that failed since a flush last reported one.
    failure: Option<String>,
    closing: bool,
    /// The writer thread ended; nothing handed over since is written.
    stopped: bool,
}

impl Queue {
    /// Merges `update` into what is pending: the latest sequence, with the
    /// latest state or deletion.
    fn merge(&mut self, update: Update) {
        match update {
            Update::Thread {
                id,
                sequence,
                change,
            } => match self.pending.get_mut(&(true, id.clone())) {
                Some(Update::Thread {
                    sequence: last,
                    change: last_change,
                    ..
                }) => {
                    *last = sequence;
                    if !matches!(change, ThreadChange::Sequence) {
                        *last_change = change;
                    }
                }
                _ => {
                    self.pending.insert(
                        (true, id.clone()),
                        Update::Thread {
                            id,
                            sequence,
                            change,
                        },
                    );
                }
            },
            Update::Project { id, sequence } => {
                self.pending
                    .insert((false, id.clone()), Update::Project { id, sequence });
            }
        }
    }
}

/// The queue the commits and the writer thread share.
#[derive(Default)]
struct Shared {
    queue: Mutex<Queue>,
    /// Signalled when work is pending or the writer should stop.
    work: std::sync::Condvar,
    /// Signalled when the writer finished a batch or stopped.
    written: std::sync::Condvar,
}

impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Blocks until the writer has written the first `sent` batches, and
    /// reports a write that failed since the last report.
    fn wait_written(&self, sent: u64) -> anyhow::Result<()> {
        let mut queue = self.lock();
        while queue.done < sent && !queue.stopped {
            queue = self.written.wait(queue).unwrap_or_else(|e| e.into_inner());
        }
        if queue.done < sent {
            anyhow::bail!("the private store's writer stopped; recent commits are not kept beside the database");
        }
        match queue.failure.take() {
            Some(error) => anyhow::bail!("could not write commits to the private store: {error}"),
            None => Ok(()),
        }
    }
}

/// The private store's writer thread. Dropping it waits for what was sent.
struct Writer {
    shared: Arc<Shared>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Writer {
    fn spawn(database: Database, lost: Lost) -> anyhow::Result<Self> {
        let shared = Arc::new(Shared::default());
        let drain = Drain {
            database,
            lost,
            held: HashSet::new(),
        };
        let queue = shared.clone();
        let thread = std::thread::Builder::new()
            .name("private-store".into())
            .spawn(move || drain.run(&queue))?;
        Ok(Self {
            shared,
            thread: Some(thread),
        })
    }

    fn send(&self, updates: Vec<Update>) {
        let mut queue = self.shared.lock();
        // Counted even when the writer stopped, so the next flush reports
        // the batch unwritten; the stop itself was logged once.
        queue.sent += 1;
        if queue.stopped {
            return;
        }
        for update in updates {
            queue.merge(update);
        }
        self.shared.work.notify_one();
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        self.shared.lock().closing = true;
        self.shared.work.notify_one();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Marks the queue stopped when the writer thread ends, a panic included,
/// so flushes report it rather than wait for ever.
struct Stopped<'a>(&'a Shared);

impl Drop for Stopped<'_> {
    fn drop(&mut self) {
        let mut queue = self.0.lock();
        if std::thread::panicking() || !queue.pending.is_empty() {
            tracing::error!(
                "the private store's writer stopped; commits from now on are not kept beside the database, and a restart rebuilds the threads they changed from the database"
            );
        }
        queue.stopped = true;
        self.0.written.notify_all();
    }
}

/// The writer thread's side: it writes what commits sent, all that is
/// pending in one transaction, as fast as the disk allows.
struct Drain {
    database: Database,
    lost: Lost,
    /// Threads whose state failed to write: their row keeps its sequence
    /// until their state is written again, so the row stays behind the
    /// database and a restart compares it with the records.
    held: HashSet<String>,
}

impl Drain {
    fn run(mut self, shared: &Shared) {
        let _stopped = Stopped(shared);
        loop {
            let (updates, sent) = {
                let mut queue = shared.lock();
                while queue.pending.is_empty() && !queue.closing {
                    queue = shared.work.wait(queue).unwrap_or_else(|e| e.into_inner());
                }
                if queue.pending.is_empty() {
                    return;
                }
                (
                    std::mem::take(&mut queue.pending).into_values().collect(),
                    queue.sent,
                )
            };
            let result = self.write(updates);
            let mut queue = shared.lock();
            queue.done = sent;
            if let Err(error) = result {
                queue.failure.get_or_insert(error);
            }
            shared.written.notify_all();
        }
    }

    fn write(&mut self, updates: Vec<Update>) -> Result<(), String> {
        let updates: Vec<Update> = updates
            .into_iter()
            .filter(|update| match update {
                Update::Thread {
                    id,
                    change: ThreadChange::Sequence,
                    ..
                } => !self.held.contains(id),
                Update::Thread { id, .. } => {
                    self.held.remove(id);
                    true
                }
                Update::Project { .. } => true,
            })
            .collect();
        if updates.is_empty() {
            return Ok(());
        }
        // The database already holds these commits; a private store that
        // lags only compares the threads with it at the next start-up.
        self.database.write(&updates).map_err(|error| {
            tracing::error!(%error, "could not write commits to the private store");
            let mut lost = self.lost.lock().unwrap_or_else(|e| e.into_inner());
            for update in &updates {
                if let Update::Thread { id, .. } = update {
                    self.held.insert(id.clone());
                    lost.insert(id.clone());
                }
            }
            error.to_string()
        })
    }
}

/// What [`PrivateStore::restore`] laid over the threads read from
/// `statev2.sqlite`.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Restored {
    /// Threads whose private state was laid over their records.
    pub threads: usize,
    /// Threads the database changed after their private state was written
    /// (or a crash came between the two): their records alone are used.
    pub stale: usize,
    /// Threads with private state that the database does not hold.
    pub missing: usize,
}

/// The private store of one home at start-up.
pub struct PrivateStore {
    /// The state directory, where a home's journal (`events.jsonl`) is.
    dir: PathBuf,
    /// Where `ferrum-private.sqlite` is (`--database-dir`).
    database_dir: PathBuf,
    mode: Mode,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// The private store exists: start-up reads it, and commits go there.
    Ready,
    /// The home has only its journal: it is replayed this once, and the
    /// private store published from the result ([`PrivateStore::publish`]).
    Migrating,
    /// [`LEGACY_LOG_ENV`]: the journal is replayed and appended to, and no
    /// private store is published.
    Legacy,
}

impl PrivateStore {
    /// Opens the private store in `dir`. A home with neither it nor a
    /// journal gets an empty one; a home with only a journal migrates it.
    pub fn open(dir: &Path) -> anyhow::Result<Self> {
        Self::open_in(dir, dir)
    }

    /// [`PrivateStore::open`] with the database in `database_dir` and the journal in
    /// the state directory `dir`.
    pub fn open_in(dir: &Path, database_dir: &Path) -> anyhow::Result<Self> {
        let store = Self {
            dir: dir.to_path_buf(),
            database_dir: database_dir.to_path_buf(),
            mode: Mode::Ready,
        };
        store.sweep_staged();
        if store.path().exists() {
            Database::open(&store.path())?;
            // A migration published the store and stopped before renaming
            // the journal, or an older build wrote a journal since: the
            // store is what this server reads.
            if store.legacy().exists() {
                tracing::warn!(
                    journal = %store.legacy().display(),
                    "a journal sits beside the private store: a migration stopped before renaming it, or an older build ran on this home since. This server does not read it; it is kept, renamed, and threads that build changed are read from the shared database"
                );
            }
            store.retire_legacy()?;
            return Ok(store);
        }
        if std::env::var_os(LEGACY_LOG_ENV).is_some_and(|value| !value.is_empty()) {
            return Ok(Self {
                mode: Mode::Legacy,
                ..store
            });
        }
        if store.legacy().exists() {
            return Ok(Self {
                mode: Mode::Migrating,
                ..store
            });
        }
        store.create(&[])?;
        Ok(store)
    }

    fn path(&self) -> PathBuf {
        self.database_dir.join(FILE_NAME)
    }

    /// Removes what [`PrivateStore::create`] left staged when its process
    /// died before publishing, unless that process is still running.
    fn sweep_staged(&self) {
        let Ok(entries) = std::fs::read_dir(&self.database_dir) else {
            return;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(pid) = name
                .to_str()
                .and_then(|name| name.strip_prefix(STAGED_PREFIX))
                .and_then(|rest| rest.split('-').next())
                .and_then(|pid| pid.parse::<i64>().ok())
            else {
                continue;
            };
            if pid == i64::from(std::process::id()) || crate::server_runtime::is_process_alive(pid)
            {
                continue;
            }
            if let Err(error) = std::fs::remove_dir_all(entry.path()) {
                tracing::warn!(%error, path = %entry.path().display(), "could not remove a staged private store");
            }
        }
    }

    fn legacy(&self) -> PathBuf {
        self.dir.join(LEGACY_LOG)
    }

    /// The log commits go to from start-up on: the journal while it is
    /// migrated, else the private store.
    pub fn log(&self) -> anyhow::Result<Box<dyn EventLog + Send>> {
        Ok(if self.mode != Mode::Ready {
            Box::new(crate::event_log::NdjsonLog::open(self.legacy())?)
        } else {
            Box::new(PrivateLog::open(&self.path())?)
        })
    }

    /// Lays each thread's private state over the threads `statev2::load_into`
    /// read from `statev2`, and takes the command receipts from there. Does
    /// nothing while migrating: the store was replayed from the journal.
    pub fn restore(&self, statev2: &Connection, store: &mut Store) -> anyhow::Result<Restored> {
        let mut restored = Restored::default();
        if self.mode != Mode::Ready {
            return Ok(restored);
        }
        use crate::statev2::read;
        for receipt in read::command_receipts(statev2)? {
            match receipt.aggregate_kind.as_str() {
                "thread" => {
                    store
                        .command_receipts
                        .insert(receipt.command_id, (receipt.aggregate_id, receipt.sequence));
                }
                "project" => {
                    store.project_receipts.insert(
                        receipt.command_id,
                        (receipt.aggregate_id, receipt.command_type),
                    );
                }
                _ => {}
            }
        }
        let database = Database::open(&self.path())?;
        let mut statement = database
            .conn
            .prepare("SELECT project_id, sequence FROM private_projects")?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            let id: String = row.get(0)?;
            let sequence = row.get::<_, i64>(1)?.max(0) as u64;
            if store.project_rows.contains_key(&id)
                && read::project_sequence(statev2, &id)? <= sequence
            {
                // This server's own project: its settings fold into
                // `server.getSettings` (`Store::settings_project_rows`).
                store.stored_project_ids.remove(&id);
                store.project_sequences.insert(id, sequence);
            }
        }
        let mut statement = database
            .conn
            .prepare("SELECT thread_id, sequence, deleted, state_json FROM private_threads")?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            let id: String = row.get(0)?;
            let sequence = row.get::<_, i64>(1)?.max(0) as u64;
            if row.get::<_, bool>(2)? {
                if !store.threads.contains_key(&id) {
                    store.deleted_thread_ids.insert(id.clone());
                    store.thread_sequences.insert(id, sequence);
                }
                continue;
            }
            let Some(thread) = store.threads.get_mut(&id) else {
                restored.missing += 1;
                continue;
            };
            let Some(state) = row.get::<_, Option<String>>(3)? else {
                restored.stale += 1;
                continue;
            };
            let state = match serde_json::from_str::<ThreadState>(&state) {
                Ok(state) => state,
                Err(error) => {
                    tracing::warn!(%error, thread_id = id, "could not read a thread's private state; using its database records");
                    restored.stale += 1;
                    continue;
                }
            };
            // A row behind the database lost the sequence of commits the
            // writer had not written yet (a provider turn's stream, which
            // changes nothing private), or missed a commit that changed
            // the thread: the records tell the two apart.
            let database = read::thread_sequence(statev2, &id)?;
            if database > sequence && !state.agrees_with(thread) {
                restored.stale += 1;
                continue;
            }
            state.install(thread);
            store.thread_sequences.insert(id, sequence.max(database));
            restored.threads += 1;
        }
        Ok(restored)
    }

    /// Ends a migration: publishes a private store holding every thread and
    /// project `store` holds this server's state of, and gives the log
    /// later commits go to. `None` when there was nothing to migrate.
    pub fn publish(&mut self, store: &Store) -> anyhow::Result<Option<PrivateLog>> {
        if self.mode != Mode::Migrating {
            return Ok(None);
        }
        let updates = Recorder::default().snapshot(store);
        self.create(&updates)?;
        self.mode = Mode::Ready;
        Ok(Some(PrivateLog::open(&self.path())?))
    }

    /// Builds the private store holding `updates` beside its place and links
    /// it into place, so a crash never leaves a partial one: a migration
    /// that stops before this runs again from the journal.
    fn create(&self, updates: &[Update]) -> anyhow::Result<()> {
        let scratch = tempfile::Builder::new()
            .prefix(&format!("{STAGED_PREFIX}{}-", std::process::id()))
            .tempdir_in(&self.database_dir)?;
        let staged = scratch.path().join(FILE_NAME);
        {
            let mut database = Database::open(&staged)?;
            database.write(updates)?;
            // Fold the WAL into the file, so the link below publishes everything.
            database
                .conn
                .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
            database.conn.close().map_err(|(_, error)| error)?;
        }
        match std::fs::hard_link(&staged, self.path()) {
            Ok(()) => Ok(()),
            // Another process published one first; use that.
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// Renames the journal out of the way, once the private store holds what
    /// it did. An earlier name taken keeps it, and the journal takes the next
    /// free one; [`remove_retired_journals`] removes them later.
    pub fn retire_legacy(&self) -> anyhow::Result<()> {
        let legacy = self.legacy();
        if !legacy.exists() {
            return Ok(());
        }
        let mut target = self.dir.join(MIGRATED_LOG);
        let mut next = 1;
        while target.exists() {
            target = self.dir.join(format!("{MIGRATED_LOG}.{next}"));
            next += 1;
        }
        std::fs::rename(&legacy, &target)?;
        tracing::info!(
            from = %legacy.display(),
            to = %target.display(),
            "the private store holds the journal's state; renamed the journal"
        );
        Ok(())
    }
}

/// Removes the journals [`PrivateStore::retire_legacy`] renamed in the state directory `dir`,
/// once they were last written `grace` before `now` and the private store (in `database_dir`)
/// exists. Gives each removed file and its size.
pub fn remove_retired_journals(
    dir: &Path,
    database_dir: &Path,
    grace: std::time::Duration,
    now: std::time::SystemTime,
) -> Vec<(PathBuf, u64)> {
    let mut removed = Vec::new();
    if !database_dir.join(FILE_NAME).is_file() {
        return removed;
    }
    let Ok(entries) = std::fs::read_dir(dir) else {
        return removed;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let retired = name == MIGRATED_LOG
            || name
                .strip_prefix(MIGRATED_LOG)
                .and_then(|rest| rest.strip_prefix('.'))
                .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()));
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        let old = metadata
            .modified()
            .ok()
            .and_then(|at| now.duration_since(at).ok())
            .is_some_and(|age| age >= grace);
        if !retired || !metadata.is_file() || !old {
            continue;
        }
        match std::fs::remove_file(entry.path()) {
            Ok(()) => removed.push((entry.path(), metadata.len())),
            Err(error) => {
                tracing::warn!(%error, path = %entry.path().display(), "could not remove a retired journal")
            }
        }
    }
    removed
}

#[cfg(test)]
mod tests;

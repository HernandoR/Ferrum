//! The control plane's state: the event log and the store projected from it,
//! the change broadcast, auth, and the state documents (scheduled tasks and
//! webhook deliveries). It holds nothing that needs a local process, socket
//! or filesystem, so it builds for the workers target as well as natively.
//! The native server's `AppState` dereferences to it.
use crate::{
    auth_service::AuthService,
    event_log::EventLog,
    persistence::{DocumentStore, WriteMode},
    CommandReceipt, Event, ServerEvent, Store,
};
use indexmap::IndexMap;
use serde_json::Value;
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex as StdMutex},
    time::Instant,
};
use tokio::sync::{broadcast, Mutex, RwLock};

/// What a run a steering restart starts over runs next: its workspace and
/// the prompt the provider reads.
#[derive(Clone, Debug)]
pub(crate) struct SteeringRestart {
    pub cwd: String,
    pub text: String,
}

pub struct ControlState(Arc<ControlInner>);

impl std::ops::Deref for ControlState {
    type Target = ControlInner;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for ControlState {
    fn deref_mut(&mut self) -> &mut Self::Target {
        Arc::get_mut(&mut self.0).expect("configure control state before starting commits")
    }
}

#[derive(Default)]
pub(crate) struct CommitWriter {
    // If a second sink fails after SQLite committed, the next write must
    // not reuse the sequence or plan against an obsolete projection.
    needs_restart: bool,
    /// The turn item updates an idle provider CLI's events made, by thread, held for the
    /// thread's next provider event (the reference's provider commit batch keeps an idle
    /// stream's snapshots until the stream next reports).
    idle_snapshots: HashMap<String, Vec<Value>>,
}

pub struct ControlInner {
    pub(crate) commit_gate: Arc<Mutex<CommitWriter>>,
    pub auth: AuthService,
    pub store: RwLock<Store>,
    /// Serializes desktop launches while they provision a folder and record its thread.
    pub(crate) thread_launch: Mutex<()>,
    /// Serializes `t3_thread_import` check-apply-create critical sections per imported `thread_id`.
    thread_import_locks: StdMutex<HashMap<String, Arc<Mutex<()>>>>,
    /// Child results become visible before their checkpoint is captured. The next
    /// message to that child queues behind the checkpoint, as on the reference.
    pub(crate) checkpoint_pending: StdMutex<HashMap<String, Instant>>,
    /// Runs a steering restart is starting over in place, with what their
    /// next attempt runs: their turn's end starts it instead of ending the
    /// run.
    pub(crate) steering_restarts: Mutex<HashMap<uuid::Uuid, SteeringRestart>>,
    #[cfg(feature = "native")]
    pub(crate) thread_deleted: tokio::sync::Notify,
    /// The threads open `subscribeThread` streams watch, whose whole
    /// projections stay in memory (`projection_eviction`).
    pub(crate) thread_watchers: crate::projection_eviction::Watchers,
    pub events: broadcast::Sender<ServerEvent>,
    pub(crate) shell_events: broadcast::Sender<crate::shell_stream::Change>,
    pub log: Mutex<Box<dyn EventLog + Send>>,
    /// The orchestration database shared with the reference, when this host
    /// has one: each commit is written there first (docs/shared-store.md).
    pub(crate) shared: Mutex<Option<Box<dyn crate::shared_store::SharedStore + Send>>>,
    pub(crate) event_run: crate::event_log_run::EventLogRun,
    pub(crate) next_event_id: Mutex<u64>,
    pub(crate) pull_request_linked_refresh: Mutex<u64>,
    pub(crate) pull_request_linked_events: broadcast::Sender<u64>,
    /// Where state documents live.
    pub(crate) documents: Arc<dyn DocumentStore>,
    #[cfg(feature = "native")]
    pub(crate) scheduled_database: Option<Arc<Mutex<crate::statev2::scheduled_tasks::Database>>>,
    scheduled_tasks_path: PathBuf,
    pub(crate) scheduled_webhook_deliveries: Mutex<IndexMap<String, Value>>,
    pub(crate) scheduled_webhook_deliveries_path: PathBuf,
    pub(crate) scheduled_task_events: broadcast::Sender<()>,
    pub(crate) prompt_suggestion_events: broadcast::Sender<Value>,
    /// Runs that started, queued, changed or completed, and threads deleted:
    /// what background work reacts to without subscribing to [`Self::events`],
    /// whose subscribers make every commit work out its live events.
    pub(crate) run_signals: broadcast::Sender<RunSignal>,
}

/// A change to a thread's runs, sent after its commit applies.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum RunSignal {
    /// A run of the thread completed (`RunFinished` or `RunUpdated`).
    Completed(String),
    /// A run of the thread started or was queued.
    Started(String),
    /// A run of the thread changed state without completing: a failure,
    /// cancellation or steering restart. Watchers that hold or release host
    /// resources recompute their state on it.
    Changed(String),
    ThreadDeleted(String),
}

impl RunSignal {
    fn of(event: &Event) -> Vec<Self> {
        match event {
            Event::RunFinished {
                thread_id, status, ..
            } => vec![if status == "completed" {
                Self::Completed(thread_id.clone())
            } else {
                Self::Changed(thread_id.clone())
            }],
            Event::RunUpdated(run) => vec![if run.status == "completed" {
                Self::Completed(run.thread_id.clone())
            } else {
                Self::Changed(run.thread_id.clone())
            }],
            Event::RunStarted(run) | Event::RunQueued { run, .. } => {
                vec![Self::Started(run.thread_id.clone())]
            }
            Event::RunRestarted { thread_id, .. } => {
                vec![Self::Changed(thread_id.clone())]
            }
            Event::ThreadDeleted { thread_id } => {
                vec![Self::ThreadDeleted(thread_id.clone())]
            }
            Event::ProjectCommitted {
                removed_threads, ..
            } => removed_threads
                .iter()
                .cloned()
                .map(Self::ThreadDeleted)
                .collect(),
            Event::ProviderRuntimeReconciled {
                thread_id,
                cut,
                requeued,
                ..
            } if !cut.is_empty() || !requeued.is_empty() => {
                vec![Self::Changed(thread_id.clone())]
            }
            _ => Vec::new(),
        }
    }
}

impl ControlState {
    /// Rebuilds the store from `log` and reads the scheduled-task documents
    /// kept in `dir`.
    pub fn open(
        auth: AuthService,
        documents: Arc<dyn DocumentStore>,
        mut log: Box<dyn EventLog + Send>,
        dir: &std::path::Path,
    ) -> anyhow::Result<Self> {
        let mut store = Store::default();
        let mut next_event_id = 0;
        for record in log.load()? {
            next_event_id = next_event_id.max(record.id);
            store.apply_record(&record);
        }
        let scheduled_tasks_path = dir.join("scheduled-tasks.json");
        let scheduled_webhook_deliveries_path = dir.join("scheduled-webhook-deliveries.json");
        let scheduled_webhook_deliveries =
            read_by_id(&*documents, &scheduled_webhook_deliveries_path);
        Ok(Self(Arc::new(ControlInner {
            commit_gate: Default::default(),
            auth,
            store: RwLock::new(store),
            thread_launch: Mutex::new(()),
            thread_import_locks: StdMutex::new(HashMap::new()),
            checkpoint_pending: StdMutex::new(HashMap::new()),
            steering_restarts: Mutex::new(HashMap::new()),
            #[cfg(feature = "native")]
            thread_deleted: Default::default(),
            thread_watchers: Default::default(),
            events: broadcast::channel(512).0,
            shell_events: broadcast::channel(2048).0,
            log: Mutex::new(log),
            shared: Mutex::new(None),
            event_run: Default::default(),
            next_event_id: Mutex::new(next_event_id),
            pull_request_linked_refresh: Mutex::new(0),
            pull_request_linked_events: broadcast::channel(64).0,
            documents,
            scheduled_tasks_path,
            #[cfg(feature = "native")]
            scheduled_database: None,
            scheduled_webhook_deliveries: Mutex::new(scheduled_webhook_deliveries),
            scheduled_webhook_deliveries_path,
            scheduled_task_events: broadcast::channel(64).0,
            prompt_suggestion_events: broadcast::channel(64).0,
            run_signals: broadcast::channel(256).0,
        })))
    }

    /// Writes every later commit to `shared` first. `sequence` is the
    /// database's latest event sequence; commits continue after it.
    pub fn attach_shared_store(
        &mut self,
        shared: Box<dyn crate::shared_store::SharedStore + Send>,
        sequence: u64,
    ) {
        *self.shared.get_mut() = Some(shared);
        let next = self.next_event_id.get_mut();
        *next = (*next).max(sequence);
    }

    /// Per-thread lock serializing `t3_thread_import` check-apply-create
    /// (`ThreadImportService.imports`).
    pub(crate) fn thread_import_lock(&self, thread_id: &str) -> Arc<Mutex<()>> {
        self.thread_import_locks
            .lock()
            .expect("thread_import_locks lock")
            .entry(thread_id.to_owned())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    /// Takes over the restart continuations the shared outbox owes for
    /// threads this server holds: each source run is marked owed a
    /// continuation (unless it already is), which the startup continuation
    /// pass then sends, and the effect is settled so the other server never
    /// sends it too. Effects for threads this server does not hold stay
    /// pending.
    pub async fn adopt_continuations(&self) -> anyhow::Result<usize> {
        let pending = match self.shared.lock().await.as_mut() {
            Some(shared) => shared.pending_continuations()?,
            None => return Ok(0),
        };
        let mut adopted = 0;
        for effect in pending {
            let run_id = crate::Run::uuid_for(&effect.source_run_id);
            let owed = {
                let store = self.store.read().await;
                let Some(run) = store
                    .threads
                    .get(&effect.thread_id)
                    .and_then(|thread| thread.runs.iter().find(|run| run.id == run_id))
                else {
                    continue;
                };
                run.owed_continuation().is_some()
            };
            if !owed {
                self.commit(Event::ProviderRuntimeReconciled {
                    thread_id: effect.thread_id.clone(),
                    cut: vec![],
                    held: vec![],
                    requeued: vec![],
                    resent: vec![],
                    stale_items: vec![],
                    background: vec![],
                    continued: Some((run_id, effect.process_loss_count)),
                })
                .await?;
            }
            if let Some(shared) = self.shared.lock().await.as_mut() {
                shared.settle_effect(&effect.effect_id, "succeeded")?;
            }
            adopted += 1;
        }
        Ok(adopted)
    }

    /// The title effects the outbox still owes, for this server to run.
    pub async fn pending_title_effects(&self) -> Vec<crate::title_generation::TitleEffect> {
        match self.shared.lock().await.as_mut() {
            Some(shared) => shared.pending_title_effects().unwrap_or_else(|error| {
                tracing::warn!(%error, "could not read title effects from the outbox");
                Vec::new()
            }),
            None => Vec::new(),
        }
    }

    /// Settles an outbox effect this server carried out.
    pub async fn settle_effect(&self, effect_id: &str, status: &str) {
        if let Some(shared) = self.shared.lock().await.as_mut() {
            if let Err(error) = shared.settle_effect(effect_id, status) {
                tracing::warn!(%error, effect_id, "could not settle an outbox effect");
            }
        }
    }

    pub(crate) async fn scheduled_task_list(&self) -> anyhow::Result<Vec<Value>> {
        #[cfg(feature = "native")]
        if let Some(database) = &self.scheduled_database {
            return database.lock().await.list();
        }
        let mut tasks: Vec<Value> = self
            .documents
            .read_optional(&self.scheduled_tasks_path)?
            .map(|bytes| serde_json::from_slice(&bytes))
            .transpose()?
            .unwrap_or_default();
        tasks.sort_by(|a, b| {
            b["createdAt"]
                .as_str()
                .cmp(&a["createdAt"].as_str())
                .then_with(|| a["id"].as_str().cmp(&b["id"].as_str()))
        });
        Ok(tasks)
    }

    pub(crate) async fn scheduled_task_upsert(&self, task: Value) -> anyhow::Result<()> {
        #[cfg(feature = "native")]
        if let Some(database) = &self.scheduled_database {
            database.lock().await.save(&task)?;
            let _ = self.scheduled_task_events.send(());
            return Ok(());
        }
        let mut tasks = self.scheduled_task_list().await?;
        let id = task["id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("scheduled task has no id"))?;
        tasks.retain(|item| item["id"] != id);
        tasks.push(task);
        let bytes = serde_json::to_vec(&tasks)?;
        self.documents
            .write(&self.scheduled_tasks_path, &bytes, WriteMode::Replace)?;
        let _ = self.scheduled_task_events.send(());
        Ok(())
    }

    pub(crate) async fn scheduled_task_delete(&self, id: &str) -> anyhow::Result<bool> {
        #[cfg(feature = "native")]
        if let Some(database) = &self.scheduled_database {
            let existed = database.lock().await.get(id)?.is_some();
            if existed {
                database.lock().await.delete(id)?;
            }
            if existed {
                let _ = self.scheduled_task_events.send(());
            }
            return Ok(existed);
        }
        let mut tasks = self.scheduled_task_list().await?;
        let before = tasks.len();
        tasks.retain(|item| item["id"] != id);
        if tasks.len() != before {
            self.documents.write(
                &self.scheduled_tasks_path,
                &serde_json::to_vec(&tasks)?,
                WriteMode::Replace,
            )?;
            let _ = self.scheduled_task_events.send(());
            return Ok(true);
        }
        Ok(false)
    }

    pub(crate) async fn persist_scheduled_webhook_deliveries(&self) -> anyhow::Result<()> {
        let deliveries = self.scheduled_webhook_deliveries.lock().await;
        let bytes = serde_json::to_vec(&deliveries.values().collect::<Vec<_>>())?;
        drop(deliveries);
        self.documents.write(
            &self.scheduled_webhook_deliveries_path,
            &bytes,
            WriteMode::Replace,
        )?;
        Ok(())
    }

    /// `commit` for hosts that never hold this state's locks across an
    /// await, such as a host handling one message at a time: the
    /// locks are free, so the commit completes without suspending.
    pub fn commit_now(&self, event: Event) -> anyhow::Result<ServerEvent> {
        futures_util::FutureExt::now_or_never(async {
            let mut writer = self.commit_gate.lock().await;
            self.commit_one(&mut writer, event, None, &[], true).await
        })
        .ok_or_else(|| anyhow::anyhow!("the control state is busy"))?
    }

    /// The last committed event's id, for hosts as `commit_now` describes.
    pub fn sequence_now(&self) -> u64 {
        *self
            .next_event_id
            .try_lock()
            .expect("the control state is not locked between messages")
    }

    /// The store, for hosts as `commit_now` describes.
    pub fn store_now(&self) -> tokio::sync::RwLockReadGuard<'_, Store> {
        self.store
            .try_read()
            .expect("the control state is not locked between messages")
    }

    pub(crate) async fn commit(&self, event: Event) -> anyhow::Result<ServerEvent> {
        self.commit_receipted(event, None).await
    }

    /// What each of `events` would send live if they were committed in turn
    /// now: its provider snapshot events (`node.updated`, `message.updated`,
    /// `turn-item.updated`, `plan.updated`) as `type:id` keys in order, and
    /// how many live events it sends in all.
    pub(crate) async fn dry_run(&self, events: &[Event]) -> Vec<(Vec<String>, usize)> {
        let _dry = crate::commit_timing::phase("dry run");
        let phase = crate::commit_timing::phase("dry run: clone");
        let store = self.store.read().await;
        let mut scratch = Store::default();
        for event in events {
            if let Some(id) = event.thread_id() {
                if let (false, Some(thread)) =
                    (scratch.threads.contains_key(id), store.threads.get(id))
                {
                    scratch.threads.insert(id.to_owned(), thread.clone());
                }
            }
        }
        drop(store);
        drop(phase);
        for event in events {
            // As a commit does; a thread that cannot be read fails below.
            let _ = crate::shared_store::hydrate_touched(&scratch, event);
        }
        let at = crate::now();
        events
            .iter()
            .enumerate()
            .map(|(index, event)| {
                // Reports with native part times can refresh the text and
                // turn item while leaving the node identical. Give those
                // reports distinct commit times to predict the refreshed keys.
                let native_part = matches!(event, Event::RunProvider {
                    event: crate::workspace::ProviderEvent::TurnItem { item }, ..
                } if matches!(item.kind.as_str(), "assistant_message" | "reasoning")
                    && (item.fields.contains_key("startedAt") || item.fields.contains_key("completedAt")));
                let record = ServerEvent {
                    id: 0,
                    at: if native_part { at.saturating_add(index as u64) } else { at },
                    event: event.clone(),
                    receipt: None,
                    thread_events: None,
                };
                // A thread read from the shared database projects its stored
                // records, which a commit plans along with it.
                let phase = crate::commit_timing::phase("dry run: plan");
                let stored_after = if scratch
                    .threads
                    .values()
                    .any(|thread| thread.stored.is_some())
                {
                    shared_commit(&scratch, &record, 0).1
                } else {
                    Vec::new()
                };
                drop(phase);
                let phase = crate::commit_timing::phase("dry run: live events");
                let items = thread_events(&scratch, &record, &stored_after, &[])
                    .and_then(|events| events.items)
                    .unwrap_or_default();
                drop(phase);
                let _phase = crate::commit_timing::phase("dry run: apply");
                scratch.apply_record(&record);
                for (thread_id, stored) in stored_after {
                    if let Some(thread) = scratch.threads.get_mut(&thread_id) {
                        stored.install_layered(thread);
                    }
                }
                (items.iter().filter_map(snapshot_key).collect(), items.len())
            })
            .collect()
    }

    /// `commit` of what a provider CLI reported while no turn ran: its turn item updates stream
    /// with the thread's next provider event, as the reference's provider commit batch keeps an
    /// idle stream's snapshots until the stream next reports.
    pub(crate) async fn commit_idle(&self, event: Event) -> anyhow::Result<ServerEvent> {
        self.commit_with(event, None, &[HOLD_IDLE_SNAPSHOTS.to_owned()])
            .await
    }

    /// Writes one event to the shared database (when there is one), appends
    /// it to the log, applies it to the store and broadcasts it.
    pub(crate) async fn commit_receipted(
        &self,
        event: Event,
        receipt: Option<CommandReceipt>,
    ) -> anyhow::Result<ServerEvent> {
        self.commit_with(event, receipt, &[]).await
    }

    /// Records an idempotency receipt for a no-op command without appending an
    /// event or advancing `snapshotSequence`, persisting it when a shared store
    /// is attached.
    pub(crate) async fn record_noop_receipt(&self, receipt: CommandReceipt) -> anyhow::Result<u64> {
        // Use the same writer and lock order as commit_one. A no-op still
        // persists a receipt and must observe the published sequence.
        let writer = self.commit_gate.lock().await;
        writer.ensure_ready()?;
        let mut shared = self.shared.lock().await;
        let mut store = self.store.write().await;
        let next_event_id = self.next_event_id.lock().await;
        let sequence = *next_event_id;
        if let Some(db) = shared.as_mut() {
            let commit = crate::shared_store::SharedCommit {
                receipt: Some(crate::shared_store::ReceiptWrite {
                    command_id: receipt.command_id.clone(),
                    aggregate: "thread",
                    aggregate_id: receipt.thread_id.clone(),
                    command_type: receipt.command_type.clone(),
                }),
                sequence,
                occurred_at: crate::auth_service::iso(crate::now() as i64),
                ..Default::default()
            };
            db.write(&commit)?;
        }
        store
            .command_receipts
            .insert(receipt.command_id, (receipt.thread_id, sequence));
        Ok(sequence)
    }

    /// Reads whole, on a blocking thread and without holding the store, each
    /// of `thread_ids` whose slim records alone are loaded
    /// (`stored_projection`), so no lock is held for the seconds a long
    /// thread takes to read. Concurrent callers share one read. A thread that
    /// fails to read is left for the caller, which reads it again and reports it.
    pub(crate) async fn load_whole(&self, thread_ids: impl IntoIterator<Item = String>) {
        let pending: Vec<crate::stored_projection::Stored> = {
            let store = self.store.read().await;
            thread_ids
                .into_iter()
                .filter_map(|id| store.threads.get(&id)?.stored.clone())
                .filter(crate::stored_projection::Stored::needs_read)
                .collect()
        };
        for stored in pending {
            let _ = tokio::task::spawn_blocking(move || stored.try_get().map(|_| ())).await;
        }
    }

    /// A thread's projection as subscribers get it, read from the database for
    /// one answer and not kept, when only its slim records are in memory: a
    /// snapshot of a thread nobody writes to does not hold the whole thread
    /// (#305 reads it whole for writes only). With the thread's revision when
    /// it was read: a caller uses it only if the revision is still the same
    /// under the store lock it answers from, since a commit in between may
    /// have written rows the read saw before the store applied it.
    ///
    /// With `window`, the database chooses that window and only its records
    /// are read (`statev2::read::thread_window`), as the reference's
    /// `getThreadSnapshotWindow` reads them: the projection then holds only
    /// that window (`thread_history::bounded_snapshot_of_window` or
    /// `bounded_read_of_window` answer from it).
    pub(crate) async fn detached_projection(
        &self,
        thread_id: &str,
        window: Option<crate::thread_history::Window>,
    ) -> Option<(Value, u64)> {
        let (stored, revision) = {
            let store = self.store.read().await;
            let thread = store.threads.get(thread_id)?;
            (thread.stored.clone()?, thread.revision)
        };
        if !stored.needs_read() {
            return None;
        }
        let id = thread_id.to_owned();
        let read = tokio::task::spawn_blocking(move || {
            let phase = crate::commit_timing::phase("detached: database read");
            let projection = match window {
                Some(window) => {
                    let records = stored.read_detached_window(window).ok().flatten()?;
                    drop(phase);
                    let _phase = crate::commit_timing::phase("detached: wire projection");
                    crate::thread_projection::wire_window_of(&id, records)
                }
                None => {
                    let records = stored.read_detached().ok().flatten()?;
                    drop(phase);
                    let _phase = crate::commit_timing::phase("detached: wire projection");
                    crate::thread_projection::wire_projection_of(&id, records)
                }
            };
            // A writer hydrates this same lazy projection before touching
            // SQLite. If it raced the detached read, the database may be
            // ahead of the published revision. Use the in-memory copy.
            stored.needs_read().then_some(projection)
        })
        .await
        .ok()
        .flatten()?;
        crate::projection_eviction::freed_some();
        Some((read, revision))
    }

    async fn commit_with(
        &self,
        event: Event,
        receipt: Option<CommandReceipt>,
        suppress: &[String],
    ) -> anyhow::Result<ServerEvent> {
        Box::pin(self.submit(vec![(event, suppress.to_vec())], receipt))
            .await
            .pop()
            .expect("one commit")
    }

    /// No other writer can interleave with a provider batch. Stop at the
    /// first error, returning the durable prefix followed by that error.
    pub(crate) async fn commit_batch(
        &self,
        events: Vec<(Event, Vec<String>)>,
    ) -> Vec<anyhow::Result<ServerEvent>> {
        Box::pin(self.submit(events, None)).await
    }

    async fn submit(
        &self,
        events: Vec<(Event, Vec<String>)>,
        receipt: Option<CommandReceipt>,
    ) -> Vec<anyhow::Result<ServerEvent>> {
        // Queue on the runtime, so waiting writers consume no blocking threads.
        // Once started the job owns publication too: dropping the RPC future
        // must never leave a committed SQLite transaction unapplied.
        let mut writer = self.commit_gate.clone().lock_owned().await;
        #[cfg(feature = "native")]
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let state = ControlState(self.0.clone());
            let platform = crate::platform::current();
            return tokio::task::spawn_blocking(move || {
                crate::platform::scoped(platform, || {
                    runtime.block_on(state.commit_serial(&mut writer, events, receipt, false))
                })
            })
            .await
            .unwrap_or_else(|error| vec![Err(error.into())]);
        }
        self.commit_serial(&mut writer, events, receipt, true).await
    }

    async fn commit_serial(
        &self,
        writer: &mut CommitWriter,
        events: Vec<(Event, Vec<String>)>,
        mut receipt: Option<CommandReceipt>,
        inline: bool,
    ) -> Vec<anyhow::Result<ServerEvent>> {
        let mut results = Vec::with_capacity(events.len());
        for (event, suppress) in events {
            let result = self
                .commit_one(writer, event, receipt.take(), &suppress, inline)
                .await;
            let failed = result.is_err();
            results.push(result);
            if failed {
                break;
            }
        }
        results
    }

    async fn commit_one(
        &self,
        writer: &mut CommitWriter,
        event: Event,
        receipt: Option<CommandReceipt>,
        suppress: &[String],
        inline: bool,
    ) -> anyhow::Result<ServerEvent> {
        writer.ensure_ready()?;
        let _commit = crate::commit_timing::phase("commit");
        // Eviction takes the same gate, so these projections stay resident
        // from hydration through publication. No store guard spans the read.
        let pending: Vec<_> = {
            let store = self.store.read().await;
            crate::shared_store::touched_threads(&store, &event)
                .into_iter()
                .filter_map(|id| store.threads.get(&id)?.stored.clone())
                .filter(crate::stored_projection::Stored::needs_read)
                .collect()
        };
        for stored in pending {
            stored.try_get()?;
        }

        let mut shared = self.shared.lock().await;
        let mut log = self.log.lock().await;
        let has_shared = shared.is_some();
        let plan = |store: &Store, head| {
            self.plan_commit(store, head, has_shared, (event, receipt), suppress, writer)
        };
        // Synchronous hosts poll just once. Acquire their publication locks
        // up front so a busy store cannot suspend them after persistence.
        let (planned, locks) = if inline {
            let store = self.store.write().await;
            let head = self.next_event_id.lock().await;
            (plan(&store, *head)?, Some((store, head)))
        } else {
            let store = self.store.read().await;
            let head = *self.next_event_id.lock().await;
            (plan(&store, head)?, None)
        };
        let (mut pending, commit) = planned;
        writer.needs_restart = true;
        if let (Some(db), Some(commit)) = (shared.as_mut(), commit) {
            let _phase = crate::commit_timing::phase("database write");
            db.write(&commit).inspect_err(|error| {
                writer.needs_restart = false;
                tracing::error!(error = %format!("{error:#}"), "could not write a commit to the shared orchestration database");
            })?;
        }
        log.append(&pending.record).inspect_err(|_| {
            writer.needs_restart = shared.is_some();
        })?;
        drop(shared);
        let (mut store, mut next) = match locks {
            Some(locks) => locks,
            None => (self.store.write().await, self.next_event_id.lock().await),
        };
        if let Some((id, items)) = pending.idle.take() {
            if items.is_empty() {
                writer.idle_snapshots.remove(&id);
            } else {
                writer.idle_snapshots.insert(id, items);
            }
        }
        let record = self
            .commit_applied(&mut store, &mut next, pending, &mut **log)
            .await;
        writer.needs_restart = false;
        Ok(record)
    }

    fn plan_commit(
        &self,
        store: &Store,
        next_event_id: u64,
        shared: bool,
        (event, receipt): (Event, Option<CommandReceipt>),
        suppress: &[String],
        writer: &CommitWriter,
    ) -> anyhow::Result<(Pending, Option<crate::shared_store::SharedCommit>)> {
        // A thread whose slim records alone are loaded is read whole first:
        // the plan below diffs whole projections only.
        let phase = crate::commit_timing::phase("hydrate check");
        crate::shared_store::hydrate_touched(store, &event)?;
        drop(phase);
        let mut record = ServerEvent {
            id: next_event_id + 1,
            at: crate::now(),
            event,
            receipt,
            thread_events: None,
        };
        // What the shared database gets: projection rows and one stored
        // event per domain event, numbered from the next sequence.
        let mut stored_after = Vec::new();
        let mut commit = None;
        let shell_listening = self.shell_events.receiver_count() > 0;
        if shared || shell_listening {
            let _phase = crate::commit_timing::phase("plan (shared_commit)");
            let (planned_commit, stored) = shared_commit(store, &record, next_event_id);
            stored_after = stored;
            commit = Some(planned_commit);
        }
        let stored_events = commit.as_ref().map_or(0, |c| c.events.len()) as u64;
        // Live subscribers get what the commit changed in its thread as
        // domain events, one sequence number each.
        let mut idle = None;
        let mut live_events = 0;
        if self.events.receiver_count() > 0 {
            let _phase = crate::commit_timing::phase("live events (thread_events)");
            if let Some(mut events) = thread_events(store, &record, &stored_after, suppress) {
                if let Some(items) = events.items.as_mut() {
                    idle = writer.plan_idle_snapshots(
                        &events.thread_id,
                        &record.event,
                        suppress,
                        items,
                    );
                }
                live_events = events.items.as_ref().map_or(0, Vec::len) as u64;
                record.id = next_event_id + live_events.max(stored_events).max(1);
                if let Some(items) = events.items.take() {
                    events.items = Some(crate::thread_events::sequence(
                        &events.thread_id,
                        items,
                        record.id,
                    ));
                }
                record.thread_events = Some(Arc::new(events));
            }
        }
        record.id = next_event_id + live_events.max(stored_events).max(1);
        let shell_phase = crate::commit_timing::phase("shell changes");
        let shell_changes: Vec<_> = commit
            .iter()
            .filter(|_| shell_listening)
            .flat_map(|commit| &commit.events)
            .filter_map(|event| crate::shell_stream::Change::from_event(event, store))
            .collect();
        drop(shell_phase);
        if let Some(commit) = &mut commit {
            commit.sequence = record.id;
        }
        Ok((
            Pending {
                record,
                stored_after,
                shell_changes,
                idle,
            },
            commit,
        ))
    }

    /// Waits until the log holds every commit so far on disk, and reports
    /// a write that failed since the last flush.
    pub async fn flush_log(&self) -> anyhow::Result<()> {
        let _guard = self.commit_gate.lock().await;
        let wait = self.log.lock().await.flush();
        drop(_guard);
        #[cfg(feature = "native")]
        return tokio::task::spawn_blocking(wait).await?;
        #[cfg(not(feature = "native"))]
        wait()
    }

    /// The rest of a commit, with the store and the event counter held:
    /// applies the persisted record, and broadcasts it.
    async fn commit_applied(
        &self,
        store: &mut Store,
        next_event_id: &mut u64,
        pending: Pending,
        log: &mut (dyn EventLog + Send),
    ) -> ServerEvent {
        let Pending {
            record,
            stored_after,
            shell_changes,
            ..
        } = pending;
        *next_event_id = record.id;
        #[cfg(feature = "native")]
        let thread_count = store.threads.len();
        let apply_phase = crate::commit_timing::phase("apply");
        store.apply_record(&record);
        drop(apply_phase);
        #[cfg(feature = "native")]
        if store.threads.len() < thread_count {
            self.thread_deleted.notify_one();
        }
        for (thread_id, stored) in stored_after {
            if let Some(thread) = store.threads.get_mut(&thread_id) {
                stored.install(thread);
            }
        }
        log.applied(&record, store);

        if let Event::ThreadPatched { ref patch, .. } = record.event {
            if patch["row"].get("pullRequests").is_some() || patch["row"].get("issues").is_some() {
                let mut revision = self.pull_request_linked_refresh.lock().await;
                *revision = revision.saturating_add(1);
                let _ = self.pull_request_linked_events.send(*revision);
            }
        }
        for change in shell_changes {
            let _ = self.shell_events.send(change);
        }
        for signal in RunSignal::of(&record.event) {
            let _ = self.run_signals.send(signal);
        }
        let _ = self.events.send(record.clone());
        record
    }
}

/// A commit planned and written to the shared database, to append and apply.
struct Pending {
    idle: Option<(String, Vec<Value>)>,
    record: ServerEvent,
    stored_after: Vec<(String, crate::shared_store::StoredAfter)>,
    shell_changes: Vec<crate::shell_stream::Change>,
}

/// What `record` writes to the shared database, its events numbered after
/// `last`, and the stored records each thread read from the database ends
/// with.
fn shared_commit(
    store: &Store,
    record: &ServerEvent,
    last: u64,
) -> (
    crate::shared_store::SharedCommit,
    Vec<(String, crate::shared_store::StoredAfter)>,
) {
    use crate::shared_store::{project_event, thread_events, ProjectWrite, ReceiptWrite};
    let occurred_at = crate::thread_projection::iso(record.at);
    let planned = crate::shared_store::plan(store, record, &occurred_at);
    let command_id = record.receipt.as_ref().map(|r| r.command_id.as_str());
    let mut events = thread_events(&planned.events, command_id);
    let mut projects = Vec::new();
    let mut receipt = record.receipt.as_ref().map(|r| ReceiptWrite {
        command_id: r.command_id.clone(),
        aggregate: "thread",
        aggregate_id: r.thread_id.clone(),
        command_type: r.command_type.clone(),
    });
    let project_row = match &record.event {
        Event::ProjectCreated(project) => Some((crate::wire_project(project), None)),
        Event::ProjectCommitted {
            row,
            command_id,
            command_type,
            project,
            ..
        } => {
            receipt = Some(ReceiptWrite {
                command_id: command_id.clone(),
                aggregate: "project",
                aggregate_id: project.id.clone(),
                command_type: command_type.clone(),
            });
            Some((row.clone(), Some(command_id.clone())))
        }
        _ => None,
    };
    if let Event::Imported { project_ids, .. } = &record.event {
        for id in project_ids {
            if let Some(row) = store.project_rows.get(id) {
                events.push(project_event(None, row, None, &occurred_at));
                projects.push(ProjectWrite {
                    project_id: id.clone(),
                    row: row.clone(),
                });
            }
        }
    }
    if let Some((row, project_command)) = project_row {
        let id = row["id"].as_str().unwrap_or_default().to_owned();
        let previous = store.project_rows.get(&id);
        if previous != Some(&row) {
            events.push(project_event(
                previous,
                &row,
                project_command.as_deref(),
                &occurred_at,
            ));
            projects.push(ProjectWrite {
                project_id: id,
                row,
            });
        }
    }
    for (index, event) in events.iter_mut().enumerate() {
        event.sequence = last + 1 + index as u64;
    }
    let mut effects = crate::shared_store::continuation_effects(store, &record.event, &occurred_at);
    effects.extend(crate::shared_store::title_effects(&record.event));
    let commit = crate::shared_store::SharedCommit {
        threads: planned.threads,
        projects,
        events,
        receipt,
        effects,
        sequence: 0,
        occurred_at,
    };
    (commit, planned.stored)
}

/// What `record` changes in its thread's projection, worked out on a copy of
/// the thread so the store changes only once the record is logged. `None`
/// when the record touches no thread that exists before and after it.
/// A provider snapshot live event's `type:id` key.
fn snapshot_key(item: &Value) -> Option<String> {
    let event = if item["event"].is_object() {
        &item["event"]
    } else {
        item
    };
    let kind = event["type"].as_str()?;
    matches!(
        kind,
        "node.updated" | "message.updated" | "turn-item.updated" | "plan.updated"
    )
    .then(|| Some(format!("{kind}:{}", event["payload"]["id"].as_str()?)))
    .flatten()
}

/// The reference's `coalesce` (ProviderCommitBatch) over a batch's snapshot
/// keys, by commit: an earlier snapshot is dropped when a later one of the
/// same entity follows it with no first appearance of another entity in
/// between. Gives, per commit, the keys it leaves out.
pub(crate) fn coalesce(batch: &[Vec<String>]) -> Vec<Vec<String>> {
    let jobs: Vec<(usize, &String)> = batch
        .iter()
        .enumerate()
        .flat_map(|(commit, keys)| keys.iter().map(move |key| (commit, key)))
        .collect();
    let mut first_seen = HashMap::new();
    for (index, (_, key)) in jobs.iter().enumerate() {
        first_seen.entry(*key).or_insert(index);
    }
    let mut dropped = vec![Vec::new(); batch.len()];
    let mut next_of_key: HashMap<&String, usize> = HashMap::new();
    for index in (0..jobs.len()).rev() {
        let (commit, key) = jobs[index];
        let next = next_of_key.insert(key, index);
        let Some(next) = next else { continue };
        if (index + 1..next).all(|between| first_seen[jobs[between].1] <= index) {
            dropped[commit].push(key.clone());
        }
    }
    dropped
}

/// Marks a commit of what a provider CLI reported while no turn ran ([`ControlState::commit_idle`]).
const HOLD_IDLE_SNAPSHOTS: &str = "hold-idle-snapshots";

impl CommitWriter {
    fn ensure_ready(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.needs_restart,
            "commit interrupted after persistence began; restart required"
        );
        Ok(())
    }

    /// An idle provider event's turn item updates wait for the thread's next provider event,
    /// which streams them first.
    fn plan_idle_snapshots(
        &self,
        thread_id: &str,
        event: &Event,
        suppress: &[String],
        items: &mut Vec<Value>,
    ) -> Option<(String, Vec<Value>)> {
        let idle = suppress.iter().any(|key| key == HOLD_IDLE_SNAPSHOTS);
        let provider = matches!(event, Event::RunProvider { .. });
        if !(idle || provider && self.idle_snapshots.contains_key(thread_id)) {
            return None;
        }
        let mut held = self
            .idle_snapshots
            .get(thread_id)
            .cloned()
            .unwrap_or_default();
        hold_or_release(&mut held, idle, provider, items);
        Some((thread_id.to_owned(), held))
    }
}

/// An idle commit's turn item updates go to `held`; a later provider commit streams what is
/// held first.
fn hold_or_release(held: &mut Vec<Value>, idle: bool, provider: bool, items: &mut Vec<Value>) {
    if idle {
        let (snapshots, rest): (Vec<Value>, Vec<Value>) =
            std::mem::take(items).into_iter().partition(|item| {
                snapshot_key(item).is_some_and(|key| key.starts_with("turn-item.updated:"))
            });
        *items = rest;
        held.extend(snapshots);
    } else if provider {
        items.splice(0..0, std::mem::take(held));
    }
}

fn thread_events(
    store: &Store,
    record: &ServerEvent,
    stored_after: &[(String, crate::shared_store::StoredAfter)],
    suppress: &[String],
) -> Option<crate::thread_events::ThreadEvents> {
    let thread_id = record.event.thread_id()?.to_owned();
    let live_thread = store.threads.get(&thread_id)?;
    let revision = live_thread.revision;
    let at = crate::thread_projection::iso(record.at);
    let order = crate::thread_events::Order::of(&record.event);
    let command_type = record
        .receipt
        .as_ref()
        .map(|receipt| receipt.command_type.as_str());
    let diff =
        |before: &Value, after: &Value| match crate::shared_store::detach_reason(&record.event) {
            Some(reason) => {
                crate::thread_events::diff_detaching(&thread_id, before, after, &at, reason, order)
            }
            None => crate::thread_events::diff_for_command(
                &thread_id,
                before,
                after,
                &at,
                order,
                command_type,
            ),
        };
    // The thread's revision after this commit (`Store::apply_record`).
    let after = revision + u64::from(!matches!(record.event, Event::RunOutput { .. }));
    let finish = |items: Option<Vec<Value>>| {
        let items = items.map(|mut items| {
            if let Event::RunProvider {
                run_id,
                event: crate::workspace::ProviderEvent::TurnTerminal { .. },
                ..
            } = &record.event
            {
                if let Some(session) = live_thread.detached_claude_stop(run_id, &at) {
                    items.extend(crate::thread_events::session_stop_events(
                        &thread_id, &session, &at,
                    ));
                }
            }
            if !suppress.is_empty() {
                items.retain(|item| snapshot_key(item).is_none_or(|key| !suppress.contains(&key)));
            }
            items
        });
        crate::thread_events::ThreadEvents {
            before: crate::thread_events::token(revision),
            after: crate::thread_events::token(after),
            thread_id: thread_id.clone(),
            items,
        }
    };
    // A change planned from partial projections: the live events come from
    // them too, at the cost of the change.
    if let Some((_, crate::shared_store::StoredAfter::Patch(patch))) =
        stored_after.iter().find(|(id, _)| *id == thread_id)
    {
        let partial = &patch.partial;
        let _phase = crate::commit_timing::phase("  live: partial");
        let before = crate::thread_projection::wire_projection(&thread_id, &partial.before);
        let after = crate::thread_projection::wire_projection(&thread_id, &partial.after);
        let items = diff(&before, &after);
        #[cfg(debug_assertions)]
        assert_eq!(
            items,
            whole_thread_events(store, record, stored_after, &thread_id, &diff),
            "partial live events differ from the whole ones"
        );
        return Some(finish(items));
    }
    Some(finish(whole_thread_events(
        store,
        record,
        stored_after,
        &thread_id,
        &diff,
    )))
}

/// The live events of `record` from the thread's whole projections.
fn whole_thread_events(
    store: &Store,
    record: &ServerEvent,
    stored_after: &[(String, crate::shared_store::StoredAfter)],
    thread_id: &str,
    diff: &dyn Fn(&Value, &Value) -> Option<Vec<Value>>,
) -> Option<Vec<Value>> {
    let current = store.threads.get(thread_id)?;
    let mut scratch = Store::default();
    scratch
        .threads
        .insert(thread_id.to_owned(), current.clone());
    let phase = crate::commit_timing::phase("  live: before projection");
    let before = current.projection();
    drop(phase);
    scratch.apply_record(record);
    let thread = scratch.threads.get_mut(thread_id)?;
    if let Some((_, stored)) = stored_after.iter().find(|(id, _)| id == thread_id) {
        let whole = match current.stored.as_ref() {
            Some(current) => stored.whole(current.get()).into_owned(),
            None => stored.whole(&Value::Null).into_owned(),
        };
        thread.stored = Some(crate::stored_projection::Stored::whole(whole));
    }
    let phase = crate::commit_timing::phase("  live: after projection");
    let after = thread.projection();
    drop(phase);
    let _phase = crate::commit_timing::phase("  live: diff");
    diff(&before, &after)
}

/// A JSON array document as a map by each entry's `id`; empty when the
/// document is missing or unreadable.
fn read_by_id(documents: &dyn DocumentStore, path: &std::path::Path) -> IndexMap<String, Value> {
    documents
        .read(path)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Vec<Value>>(&bytes).ok())
        .map(|items| {
            items
                .into_iter()
                .filter_map(|item| Some((item["id"].as_str()?.to_owned(), item)))
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::{coalesce, hold_or_release, RunSignal};
    use serde_json::json;

    #[tokio::test]
    async fn noop_receipts_wait_for_publication_and_stop_after_an_interrupted_commit() {
        let documents = std::sync::Arc::new(crate::persistence::MemoryStore::new());
        let dir = std::path::Path::new("/state");
        let auth = crate::auth_service::AuthService::with_bootstrap("test")
            .open_in(documents.clone(), dir)
            .unwrap();
        let state = super::ControlState::open(
            auth,
            documents,
            Box::new(crate::event_log::MemoryLog::default()),
            dir,
        )
        .unwrap();
        let receipt = |id: &str| super::CommandReceipt {
            command_id: id.into(),
            thread_id: "thread".into(),
            command_type: "thread.group.set".into(),
        };
        let writer = state.commit_gate.lock().await;
        let pending = state.record_noop_receipt(receipt("one"));
        tokio::pin!(pending);
        tokio::select! {
            biased;
            _ = &mut pending => panic!("no-op bypassed the active writer"),
            _ = tokio::task::yield_now() => {}
        }
        // A waiting receipt must leave both resources available to the writer.
        assert!(state.store.try_write().is_ok());
        assert!(state.shared.try_lock().is_ok());
        *state.next_event_id.lock().await = 9;
        drop(writer);
        assert_eq!(pending.await.unwrap(), 9);
        state.commit_gate.lock().await.needs_restart = true;
        assert!(state.record_noop_receipt(receipt("two")).await.is_err());
        let store = state.store.read().await;
        assert_eq!(store.command_receipts["one"].1, 9);
        assert!(!store.command_receipts.contains_key("two"));
    }

    #[test]
    fn an_idle_turn_item_update_streams_with_the_threads_next_provider_event() {
        let item = |kind: &str, id: &str| json!({"type": kind, "payload": {"id": id}});
        let mut held = Vec::new();
        let mut idle = vec![
            item("subagent.updated", "s"),
            item("turn-item.updated", "i"),
        ];
        hold_or_release(&mut held, true, true, &mut idle);
        assert_eq!(idle, [item("subagent.updated", "s")]);
        // Another commit that is no provider event leaves it held.
        let mut other = vec![item("run.created", "r")];
        hold_or_release(&mut held, false, false, &mut other);
        assert_eq!(other.len(), 1);
        let mut next = vec![item("subagent.updated", "s")];
        hold_or_release(&mut held, false, true, &mut next);
        assert_eq!(
            next,
            [
                item("turn-item.updated", "i"),
                item("subagent.updated", "s")
            ]
        );
        assert!(held.is_empty());
    }

    fn keys(batch: &[&[&str]]) -> Vec<Vec<String>> {
        batch
            .iter()
            .map(|commit| commit.iter().map(|key| key.to_string()).collect())
            .collect()
    }

    #[test]
    fn a_later_snapshot_of_the_same_entity_replaces_an_earlier_one() {
        // A tool's running update, then its completion, in one batch: the
        // item's running snapshot goes. The node's stays, since the item
        // first appears after it (the reference's stream shows it so).
        let dropped = coalesce(&keys(&[
            &["node.updated:n", "turn-item.updated:i"],
            &["node.updated:n", "turn-item.updated:i"],
        ]));
        assert_eq!(dropped, keys(&[&["turn-item.updated:i"], &[]]));
    }

    #[test]
    fn another_entity_appearing_first_in_between_keeps_the_earlier_snapshot() {
        // b first appears between a's two snapshots, so a's first stays.
        let dropped = coalesce(&keys(&[&["a"], &["b"], &["a"]]));
        assert_eq!(dropped, keys(&[&[], &[], &[]]));
    }

    #[test]
    fn an_entity_seen_before_in_between_does_not_keep_it() {
        // b was seen before a's first snapshot, so a later b between a's
        // snapshots does not keep it; b's own earlier snapshot stays, as a
        // first appears after it.
        let dropped = coalesce(&keys(&[&["b", "a"], &["b", "a"]]));
        assert_eq!(dropped, keys(&[&["a"], &[]]));
    }

    #[test]
    fn a_lone_snapshot_is_kept() {
        assert_eq!(coalesce(&keys(&[&["a"]])), keys(&[&[]]));
        assert_eq!(coalesce(&keys(&[])), keys(&[]));
    }

    #[test]
    fn run_signals_keep_completed_for_compaction_and_report_other_changes() {
        let run: crate::Run = serde_json::from_value(json!({
            "id": "00000000-0000-0000-0000-000000000001",
            "thread_id": "t1", "provider": "codex", "status": "running",
            "started_at": 1, "finished_at": null, "error": null
        }))
        .unwrap();
        assert_eq!(
            RunSignal::of(&crate::Event::RunFinished {
                run_id: run.id,
                thread_id: "t1".into(),
                status: "completed".into(),
                error: None,
            }),
            vec![RunSignal::Completed("t1".into())]
        );
        assert_eq!(
            RunSignal::of(&crate::Event::RunFinished {
                run_id: run.id,
                thread_id: "t1".into(),
                status: "failed".into(),
                error: None,
            }),
            vec![RunSignal::Changed("t1".into())]
        );
        assert_eq!(
            RunSignal::of(&crate::Event::RunStarted(run.clone())),
            vec![RunSignal::Started("t1".into())]
        );
        let mut completed = run.clone();
        completed.status = "completed".into();
        assert_eq!(
            RunSignal::of(&crate::Event::RunUpdated(completed)),
            vec![RunSignal::Completed("t1".into())]
        );
        let mut failed = run.clone();
        failed.status = "failed".into();
        assert_eq!(
            RunSignal::of(&crate::Event::RunUpdated(failed)),
            vec![RunSignal::Changed("t1".into())]
        );
        assert_eq!(
            RunSignal::of(&crate::Event::RunRestarted {
                run_id: run.id,
                thread_id: "t1".into(),
                message_id: "m1".into(),
            }),
            vec![RunSignal::Changed("t1".into())]
        );
    }

    #[test]
    fn project_removed_threads_signal_thread_deletions() {
        let committed = |removed_threads: Vec<String>| crate::Event::ProjectCommitted {
            project: crate::Project {
                id: "p1".into(),
                name: "Project".into(),
                path: "/tmp/project".into(),
                created_at: 1,
            },
            row: json!({}),
            command_id: "c1".into(),
            command_type: "project.delete".into(),
            removed_threads,
        };
        assert_eq!(
            RunSignal::of(&committed(vec!["t1".into(), "t2".into()])),
            vec![
                RunSignal::ThreadDeleted("t1".into()),
                RunSignal::ThreadDeleted("t2".into())
            ]
        );
        assert!(RunSignal::of(&committed(Vec::new())).is_empty());
    }

    #[test]
    fn reconcile_cut_or_requeued_runs_signal_a_change() {
        let run_id = uuid::Uuid::new_v4();
        let reconciled = |cut: Vec<(uuid::Uuid, crate::RestartCut)>,
                          requeued: Vec<uuid::Uuid>,
                          held: Vec<uuid::Uuid>| {
            crate::Event::ProviderRuntimeReconciled {
                thread_id: "t1".into(),
                cut,
                held,
                requeued,
                resent: Vec::new(),
                stale_items: Vec::new(),
                background: Vec::new(),
                continued: None,
            }
        };
        let restart = crate::RestartCut {
            trigger: "startup".into(),
            at: 1,
            continuation: None,
        };
        assert_eq!(
            RunSignal::of(&reconciled(vec![(run_id, restart.clone())], vec![], vec![])),
            vec![RunSignal::Changed("t1".into())]
        );
        assert_eq!(
            RunSignal::of(&reconciled(vec![], vec![run_id], vec![])),
            vec![RunSignal::Changed("t1".into())]
        );
        assert!(
            RunSignal::of(&reconciled(vec![], vec![], vec![run_id])).is_empty(),
            "held runs alone do not change active-run status"
        );
    }
}

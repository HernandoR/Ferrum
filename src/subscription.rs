//! Live RPC streams over the control state, as plain records.
//!
//! A [`Subscription`] is the method, its parameters and a cursor (what the
//! stream last reported), all JSON, so it can be stored and resumed. The
//! stream holds no future: whoever learns of a change hands it to
//! [`Subscription::advance`] as a [`Signal`], and gets back the batches to
//! send. The native server feeds each stream from the broadcast channel it
//! listens on ([`Source`]). A host that keeps subscriptions in storage feeds
//! every stored subscription after each change instead.
//!
//! Streams over the workspace (terminals, VCS status, previews, devices) are
//! records too, but only the control plane keeps them that way (see
//! `crate::control_streams`); the native server serves them as tasks.
//! Streams over host-only services are not here.
use crate::{
    auth_service::{access::Change, Session},
    control_state::ControlState,
    rpc_protocol::Reply,
    Event, ServerEvent,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::{broadcast, mpsc};

/// The methods this module serves.
pub const METHODS: &[&str] = &[
    "orchestration.subscribeShell",
    "orchestration.subscribeThread",
    "orchestration.subscribePromptSuggestion",
    "pullRequests.subscribeLinkedThreadRefreshes",
    "scheduledTasks.subscribe",
    "subscribeAuthAccess",
];

pub fn serves(method: &str) -> bool {
    METHODS.contains(&method)
}

/// One open stream.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Subscription {
    pub method: String,
    pub params: Value,
    /// What the stream last reported, as the method tracks it.
    pub cursor: Value,
}

/// A change a subscription may need to report.
#[derive(Clone)]
pub enum Signal {
    /// An event was committed to the log.
    Committed(Box<ServerEvent>),
    /// Events may have been missed; recompute from the store.
    Resync,
    Shell(Vec<crate::shell_stream::Change>),
    ShellResync,
    ShellIdentities(Vec<String>),

    /// The linked pull requests or issues of some thread changed.
    LinkedRefresh(u64),
    ScheduledTasks,
    /// Client-redacted settings, without and with secret reference support.
    SettingsChanged(std::sync::Arc<(Value, Value)>),
    /// A prompt suggestion was generated (`threadId`, `runId`, `text`).
    PromptSuggestion(Value),
    AuthAccess(Change),
    /// A frame of one of the workspace's event streams.
    Workspace(Box<crate::workspace::BusFrame>),
    /// Time to read the workspace's polled state (VCS status and branch,
    /// local servers) again.
    Poll,
}

/// A newly opened stream: the record, its first batches, and (when asked
/// for) where its later signals come from.
pub struct Opened {
    pub subscription: Subscription,
    pub first: Vec<Value>,
    pub source: Option<Source>,
}

impl Subscription {
    /// Opens `method`. With `listen`, also subscribes to the channel its
    /// signals arrive on, before reading the first snapshot, so nothing
    /// committed in between is missed.
    pub(crate) async fn open(
        control: &ControlState,
        principal: &Session,
        method: &str,
        params: &Value,
        listen: bool,
    ) -> Result<Opened, Reply> {
        let mut subscription = Subscription {
            method: method.to_owned(),
            params: params.clone(),
            cursor: Value::Null,
        };
        let (source, first) = match method {
            "orchestration.subscribeShell" => {
                #[cfg(feature = "native")]
                let source = listen.then(|| Source::Shell(crate::shell_stream::Live::new(control)));
                #[cfg(not(feature = "native"))]
                let source = None;
                let first = crate::shell_stream::open(control, &mut subscription).await?;
                (source, first)
            }
            "orchestration.subscribeThread" => {
                let source = listen.then(|| {
                    Source::Thread(
                        control.events.subscribe(),
                        control
                            .thread_watchers
                            .watch(params["threadId"].as_str().unwrap_or_default()),
                    )
                });
                let Some((snapshot, cursor)) = thread_snapshot(control, params).await else {
                    return Err(Reply::Failure(
                        json!({"_tag":"Fail","error":thread_projection_error(&params["threadId"])}),
                    ));
                };
                subscription.cursor = cursor;
                let mut first = vec![snapshot];
                if params["requestCompletionMarker"] == true {
                    first.push(control.event_run.marker(params));
                }
                (source, vec![Value::Array(first)])
            }
            "orchestration.subscribePromptSuggestion" => (
                listen.then(|| Source::Suggestions(control.prompt_suggestion_events.subscribe())),
                vec![json!([null])],
            ),
            "pullRequests.subscribeLinkedThreadRefreshes" => {
                let source =
                    listen.then(|| Source::Linked(control.pull_request_linked_events.subscribe()));
                subscription.cursor = json!(*control.pull_request_linked_refresh.lock().await);
                (source, Vec::new())
            }
            "scheduledTasks.subscribe" => (
                listen.then(|| Source::ScheduledTasks(control.scheduled_task_events.subscribe())),
                vec![json!([scheduled_tasks_snapshot(control).await?])],
            ),
            "subscribeAuthAccess" => {
                let (snapshot, changes) = control.auth.subscribe_access();
                subscription.cursor = json!(0);
                let first = subscription
                    .advance(control, principal, Signal::AuthAccess(snapshot))
                    .await;
                (listen.then_some(Source::AuthAccess(changes)), first)
            }
            _ => return Err(Reply::defect(format!("Unknown stream: {method}"))),
        };
        Ok(Opened {
            subscription,
            first,
            source,
        })
    }

    /// The batches `signal` adds to this stream, moving its cursor past
    /// them. Signals the stream does not follow add nothing.
    pub async fn advance(
        &mut self,
        control: &ControlState,
        principal: &Session,
        signal: Signal,
    ) -> Vec<Value> {
        match (self.method.as_str(), signal) {
            ("orchestration.subscribeShell", Signal::Shell(changes)) => {
                let store = control.store.read().await;
                crate::shell_stream::project(
                    &store,
                    &mut self.cursor,
                    &changes,
                    crate::platform::now_ms(),
                )
            }
            ("orchestration.subscribeShell", Signal::ShellIdentities(roots)) => {
                crate::shell_stream::refresh(control, &mut self.cursor, &roots).await
            }
            ("orchestration.subscribeShell", Signal::ShellResync) => {
                crate::shell_stream::resync(control, &mut self.cursor).await
            }
            ("orchestration.subscribeThread", Signal::Committed(event))
                if matches!(event.event, Event::RunOutput { .. }) =>
            {
                // Provider output lines are not part of the projection.
                Vec::new()
            }
            ("orchestration.subscribeThread", Signal::Committed(event))
                if event.event.thread_id().is_some()
                    && event.event.thread_id() != self.params["threadId"].as_str() =>
            {
                // Another thread's change.
                Vec::new()
            }
            ("orchestration.subscribeThread", Signal::Committed(event))
                if self.cursor["sequence"]
                    .as_u64()
                    .is_some_and(|seen| event.id <= seen) =>
            {
                // Already in the snapshot this subscriber was last sent.
                Vec::new()
            }
            ("orchestration.subscribeThread", Signal::Committed(event))
                if event.thread_events.as_ref().is_some_and(|events| {
                    events.items.is_some() && self.cursor["projection"] == events.before.as_str()
                }) =>
            {
                // The subscriber has seen the projection this commit started
                // from: send what it changed as domain events.
                let events = event.thread_events.as_ref().expect("checked above");
                self.cursor["projection"] = json!(events.after);
                self.cursor["sequence"] = json!(event.id);
                match events.items.as_deref() {
                    Some(items) if !items.is_empty() => vec![Value::Array(
                        crate::thread_wire::encode(items, &mut self.cursor, &self.params),
                    )],
                    _ => Vec::new(),
                }
            }
            ("orchestration.subscribeThread", Signal::Committed(_) | Signal::Resync) => {
                // A change no event expresses, or one the subscriber is not
                // ready for: a fresh snapshot, which the client applies the
                // same way.
                let Some((next, cursor)) = thread_snapshot(control, &self.params).await else {
                    return Vec::new();
                };
                let unchanged = self.cursor["projection"] == cursor["projection"];
                self.cursor = cursor;
                if unchanged {
                    return Vec::new();
                }
                vec![json!([next])]
            }
            ("orchestration.subscribePromptSuggestion", Signal::PromptSuggestion(event))
                if event["threadId"] == self.params["threadId"]
                    && self.params["threadId"].is_string() =>
            {
                vec![json!([{"runId":event["runId"],"text":event["text"]}])]
            }
            ("pullRequests.subscribeLinkedThreadRefreshes", Signal::LinkedRefresh(revision)) => {
                self.cursor = json!(revision);
                vec![json!([revision])]
            }
            ("scheduledTasks.subscribe", Signal::ScheduledTasks) => {
                scheduled_tasks_snapshot(control)
                    .await
                    .into_iter()
                    .map(|snapshot| json!([snapshot]))
                    .collect()
            }
            ("subscribeAuthAccess", Signal::AuthAccess(change)) => {
                let revision = self.cursor.as_u64().unwrap_or(0) + 1;
                self.cursor = json!(revision);
                vec![json!([change.event(&principal.id, revision)])]
            }
            _ => Vec::new(),
        }
    }
}

/// Where a stream's signals arrive natively: the channel it subscribed to.
pub enum Source {
    Events(broadcast::Receiver<ServerEvent>),
    /// A thread's committed events, holding its whole projection in memory
    /// while the stream is open.
    Thread(
        broadcast::Receiver<ServerEvent>,
        crate::projection_eviction::Watch,
    ),
    #[cfg(feature = "native")]
    Shell(crate::shell_stream::Live),
    Suggestions(broadcast::Receiver<Value>),
    Linked(broadcast::Receiver<u64>),
    ScheduledTasks(broadcast::Receiver<()>),
    AuthAccess(mpsc::UnboundedReceiver<Change>),
}

impl Source {
    /// The next signal, or `None` once the channel has closed.
    pub async fn next(&mut self) -> Option<Signal> {
        use broadcast::error::RecvError::{Closed, Lagged};
        loop {
            return match self {
                #[cfg(feature = "native")]
                Source::Shell(events) => events.next().await,
                Source::Events(events) | Source::Thread(events, _) => match events.recv().await {
                    Ok(event) => Some(Signal::Committed(Box::new(event))),
                    Err(Lagged(_)) => Some(Signal::Resync),
                    Err(Closed) => None,
                },
                Source::Suggestions(events) => match events.recv().await {
                    Ok(event) => Some(Signal::PromptSuggestion(event)),
                    Err(Lagged(_)) => continue,
                    Err(Closed) => None,
                },
                Source::Linked(events) => match events.recv().await {
                    Ok(revision) => Some(Signal::LinkedRefresh(revision)),
                    Err(Lagged(_)) => continue,
                    Err(Closed) => None,
                },
                Source::ScheduledTasks(events) => match events.recv().await {
                    Ok(()) => Some(Signal::ScheduledTasks),
                    Err(Lagged(_)) => continue,
                    Err(Closed) => None,
                },
                Source::AuthAccess(changes) => changes.recv().await.map(Signal::AuthAccess),
            };
        }
    }
}

/// The thread's snapshot item and the stream cursor it leaves: the digest of
/// its projection, as commits name it (see [`crate::thread_events`]), and
/// the last commit it includes.
async fn thread_snapshot(control: &ControlState, params: &Value) -> Option<(Value, Value)> {
    let thread_id = params["threadId"].as_str()?;
    // A few at a time: each holds a copy of its thread's projection while it
    // builds, and a desktop opening many long threads at once would otherwise
    // hold one for every thread and window together.
    static BUILDING: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);
    let _building = BUILDING.acquire().await.ok()?;
    // A thread only its slim records hold is read for this snapshot alone,
    // outside the store lock, and not kept (`detached_projection`).
    // A bounded snapshot reads only its window's records.
    let window = (params["acceptBoundedSnapshot"] == true).then_some(
        if params["acceptDeferredWork"] == true {
            crate::thread_history::Window::Deferred
        } else {
            crate::thread_history::Window::Snapshot
        },
    );
    let detached = control.detached_projection(thread_id, window).await;
    // The store first: a commit holds it while it numbers itself, so the
    // sequence read under it is the snapshot's.
    let store = control.store.read().await;
    let sequence = *control.next_event_id.lock().await;
    let thread = store.threads.get(thread_id)?;
    let projection = detached.filter(|(_, revision)| *revision == thread.revision);
    // A long thread's snapshot takes a while to build, so on a runtime worker
    // its other tasks move to another worker meanwhile.
    let snapshot = crate::stored_projection::blocking(|| {
        // A detached projection read for a window holds only that window.
        let (projection, windowed) = match projection {
            Some((projection, _)) => (projection, window.is_some()),
            None => (thread.projection(), false),
        };
        let _phase = crate::commit_timing::phase("snapshot: window and free");
        thread.stream_snapshot_of(projection, windowed, sequence, params)
    });
    // What the subscriber has seen: the thread's revision, which every commit
    // that changes its projection moves on (`thread_events::token`).
    let mut cursor = json!({
        "projection": crate::thread_events::token(thread.revision),
        "sequence": sequence,
    });
    if params["acceptTextDeltas"] == true {
        cursor["text"] = crate::thread_wire::seed(&snapshot);
    }
    Some((snapshot, cursor))
}

/// The reference's error for a thread with no projection, from getThreadProjection and
/// subscribeThread alike.
pub(crate) fn thread_projection_error(thread_id: &Value) -> Value {
    let thread_id = thread_id.as_str().unwrap_or_default();
    json!({
        "_tag":"OrchestrationV2GetThreadProjectionError",
        "threadId":thread_id,
        "message":format!("Failed to load orchestration V2 thread {thread_id}"),
        "cause":{"name":"OrchestratorProjectionError",
            "message":format!("Failed to load orchestration projection for thread {thread_id}."),
            "cause":{"name":"ProjectionStoreThreadNotFoundError",
                "message":format!("No orchestration projection exists for thread {thread_id}.")}}
    })
}

pub(crate) async fn scheduled_tasks_snapshot(control: &ControlState) -> Result<Value, Reply> {
    let tasks = control
        .scheduled_task_list()
        .await
        .map_err(|_| Reply::Failure(json!({"_tag":"Fail","error":{"_tag":"ScheduledTaskError","message":"Could not list schedule tasks."}})))?
        .iter()
        .map(scheduled_public_task)
        .collect::<Vec<_>>();
    Ok(json!({"tasks":tasks,"timeZone":scheduled_task_time_zone()}))
}

#[cfg(feature = "native")]
pub(crate) fn scheduled_task_time_zone() -> String {
    crate::scheduled_tasks::server_time_zone().name().to_owned()
}

#[cfg(not(feature = "native"))]
pub(crate) fn scheduled_task_time_zone() -> String {
    std::env::var("TZ")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| {
            std::fs::read_to_string("/etc/timezone")
                .ok()
                .map(|value| value.trim().to_owned())
        })
        .unwrap_or_else(|| "UTC".into())
}

pub(crate) fn scheduled_public_task(task: &Value) -> Value {
    let mut task = task.clone();
    if let Some(object) = task.as_object_mut() {
        object.remove("_webhookToken");
        object.remove("_webhookSecret");
        if let Some(signature) = object
            .get_mut("schedule")
            .and_then(|schedule| schedule.get_mut("signature"))
            .and_then(Value::as_object_mut)
        {
            signature.remove("secret");
            signature.remove("secretRef");
        }
    }
    task
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{auth_service::AuthService, event_log::MemoryLog, persistence::MemoryStore};
    use std::sync::Arc;

    fn control() -> (ControlState, Session) {
        let documents = Arc::new(MemoryStore::new());
        let dir = std::path::Path::new("/state");
        let auth = AuthService::with_bootstrap("secret")
            .open_in(documents.clone(), dir)
            .unwrap();
        let (_, token) = auth.browser_session("secret", None).unwrap();
        let principal = auth.principal(&token).unwrap();
        let control =
            ControlState::open(auth, documents, Box::new(MemoryLog::default()), dir).unwrap();
        (control, principal)
    }

    fn thread(id: &str) -> Event {
        Event::ThreadCreated(
            serde_json::from_value(json!({
                "id": id, "project_id": "p1", "title": "One", "cwd": "/work",
                "status": "idle", "messages": [], "runs": [], "created_at": 1,
                "archived": false, "settled": false, "snoozed_until": null,
                "pinned": false, "unread": false, "tags": []
            }))
            .unwrap(),
        )
    }

    fn retitle(id: &str, title: &str) -> Event {
        Event::ThreadPatched {
            thread_id: id.into(),
            patch: json!({"title": title}),
        }
    }

    #[tokio::test]
    async fn a_thread_stream_resumes_from_its_stored_cursor() {
        let (control, principal) = control();
        let method = "orchestration.subscribeThread";
        let params = json!({"threadId":"t1","requestCompletionMarker":true});
        let missing = Subscription::open(&control, &principal, method, &params, false).await;
        assert!(matches!(missing, Err(Reply::Failure(_))));

        control.commit(thread("t1")).await.unwrap();
        let opened = Subscription::open(&control, &principal, method, &params, false)
            .await
            .unwrap();
        assert!(opened.source.is_none());
        assert_eq!(opened.first.len(), 1);
        assert_eq!(opened.first[0][0]["kind"], "snapshot");
        assert_eq!(
            opened.first[0][1],
            json!({"kind":"synchronized","eventLogId":control.event_run.id})
        );

        // Stored and read back, as a host that suspends between messages would.
        let stored = serde_json::to_string(&opened.subscription).unwrap();
        let mut resumed: Subscription = serde_json::from_str(&stored).unwrap();
        assert_eq!(resumed, opened.subscription);

        let event = control.commit(retitle("t1", "Two")).await.unwrap();
        let batches = resumed
            .advance(&control, &principal, Signal::Committed(Box::new(event)))
            .await;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0][0]["projection"]["thread"]["title"], "Two");
        // Nothing changed since, so a resync reports nothing.
        assert!(resumed
            .advance(&control, &principal, Signal::Resync)
            .await
            .is_empty());
        // A change to another thread reports nothing either.
        control.commit(thread("t2")).await.unwrap();
        let event = control.commit(retitle("t2", "Other")).await.unwrap();
        assert!(resumed
            .advance(&control, &principal, Signal::Committed(Box::new(event)))
            .await
            .is_empty());
    }

    #[tokio::test]
    async fn shell_batches_survive_hibernation_and_coalesce_in_sequence_order() {
        use crate::shell_stream::deliver;
        let (control, principal) = control();
        let mut sub = Subscription::open(
            &control,
            &principal,
            "orchestration.subscribeShell",
            &json!({}),
            false,
        )
        .await
        .unwrap()
        .subscription;
        let mut rx = control.shell_events.subscribe();
        control.commit(thread("a")).await.unwrap();
        control.commit(thread("b")).await.unwrap();
        control.commit(retitle("a", "Renamed")).await.unwrap();
        let mut changes = Vec::new();
        while let Ok(change) = rx.try_recv() {
            changes.push(change);
        }
        let last = changes.last().unwrap().sequence;
        let (early, deadline) = deliver(&control, &mut sub, &[Signal::Shell(changes)], 100).await;
        assert!(early.is_empty());
        assert_eq!(deadline, Some(150));
        let mut sub = serde_json::from_value(serde_json::to_value(sub).unwrap()).unwrap();
        assert!(deliver(&control, &mut sub, &[Signal::Poll], 149)
            .await
            .0
            .is_empty());
        let (batches, deadline) = deliver(&control, &mut sub, &[Signal::Poll], 150).await;
        assert_eq!(deadline, None);
        let items = batches[0].as_array().unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0]["thread"]["id"], "b");
        assert_eq!(items[1]["thread"]["title"], "Renamed");
        assert_eq!(items[1]["sequence"], last);
        let store = control.store.read().await;
        let invalidation = |sequence| crate::shell_stream::Change {
            id: "a".into(),
            project: false,
            deleted: false,
            sequence,
        };
        assert!(crate::shell_stream::project(
            &store,
            &mut sub.cursor,
            &[invalidation(last + 1)],
            5149
        )
        .is_empty());
        assert_eq!(
            crate::shell_stream::project(&store, &mut sub.cursor, &[invalidation(last + 2)], 5150)
                [0][0]["sequence"],
            last + 2
        );
    }

    #[tokio::test]
    async fn auth_access_numbers_each_change_from_its_cursor() {
        let (control, principal) = control();
        let opened = Subscription::open(
            &control,
            &principal,
            "subscribeAuthAccess",
            &json!({}),
            true,
        )
        .await
        .unwrap();
        assert_eq!(opened.first[0][0]["revision"], 1);
        let mut subscription = opened.subscription;
        let mut source = opened.source.unwrap();
        control.auth.socket_presence(&principal.id, true);
        let signal = source.next().await.unwrap();
        let batches = subscription.advance(&control, &principal, signal).await;
        assert_eq!(batches[0][0]["revision"], 2);
        assert_eq!(subscription.cursor, json!(2));
    }

    #[tokio::test]
    async fn prompt_suggestions_follow_their_thread_only() {
        let (control, principal) = control();
        let method = "orchestration.subscribePromptSuggestion";
        let opened = Subscription::open(
            &control,
            &principal,
            method,
            &json!({"threadId":"t1"}),
            false,
        )
        .await
        .unwrap();
        assert_eq!(opened.first, vec![json!([null])]);
        let mut subscription = opened.subscription;
        let other = json!({"threadId":"t2","runId":"r","text":"no"});
        assert!(subscription
            .advance(&control, &principal, Signal::PromptSuggestion(other))
            .await
            .is_empty());
        let mine = json!({"threadId":"t1","runId":"r","text":"yes"});
        assert_eq!(
            subscription
                .advance(&control, &principal, Signal::PromptSuggestion(mine))
                .await,
            vec![json!([{"runId":"r","text":"yes"}])]
        );
    }
}

#[cfg(test)]
mod release_after_last_watch_tests {

    async fn lazy_state(
        count: usize,
    ) -> (
        tempfile::TempDir,
        tempfile::TempDir,
        std::sync::Arc<crate::AppState>,
    ) {
        let (db, conn) = crate::statev2::seeded_for_tests(count);
        let data = tempfile::tempdir().unwrap();
        let state = crate::AppState::new(data.path(), Vec::new()).await.unwrap();
        crate::statev2::load_into(&conn, &mut *state.control.store.write().await).unwrap();
        (db, data, state)
    }

    fn slim(state: &crate::AppState, id: &str) -> bool {
        state.control.store.try_read().unwrap().threads[id]
            .stored
            .as_ref()
            .unwrap()
            .needs_read()
    }

    /// A thread whose last stream closed goes back to its slim records once
    /// nothing has used it for `AFTER_LAST_WATCH`, without waiting for the
    /// 10-minute sweep; one still watched stays whole.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_thread_is_released_soon_after_its_last_stream_closes() {
        let (_db, _data, state) = lazy_state(24).await;
        let settled: Vec<String> = {
            let store = state.control.store.read().await;
            let mut ids: Vec<String> = store
                .threads
                .values()
                .filter(|t| {
                    t.runs.iter().all(|run| {
                        matches!(
                            run.status.as_str(),
                            "completed" | "failed" | "cancelled" | "interrupted" | "rolled_back"
                        )
                    })
                })
                .map(|t| t.id.clone())
                .collect();
            ids.sort();
            ids
        };
        let (left, kept) = (&settled[0], &settled[1]);
        for id in [left, kept] {
            let _ = state.control.store.read().await.threads[id].projection();
        }
        let closed = state.control.thread_watchers.watch(left);
        let open = state.control.thread_watchers.watch(kept);
        drop(closed);
        let released = crate::projection_eviction::release_left_after(
            &state.control,
            std::time::Duration::ZERO,
        )
        .await;
        assert_eq!(released.read, 1);
        assert!(slim(&state, left));
        assert!(!slim(&state, kept), "still watched");
        drop(open);
    }
}

#[cfg(test)]
mod detached_snapshot_tests {
    use super::*;
    use crate::stored_projection::HYDRATIONS;

    async fn lazy_state(
        count: usize,
    ) -> (
        tempfile::TempDir,
        tempfile::TempDir,
        std::sync::Arc<crate::AppState>,
    ) {
        let (db, conn) = crate::statev2::seeded_for_tests(count);
        let data = tempfile::tempdir().unwrap();
        let state = crate::AppState::new(data.path(), Vec::new()).await.unwrap();
        crate::statev2::load_into(&conn, &mut *state.control.store.write().await).unwrap();
        (db, data, state)
    }

    fn slim(state: &crate::AppState, id: &str) -> bool {
        state.control.store.try_read().unwrap().threads[id]
            .stored
            .as_ref()
            .unwrap()
            .needs_read()
    }

    /// A snapshot of a thread only its slim records hold is read for that
    /// answer alone: the thread stays slim, and the snapshot (and its cursor)
    /// is the one the whole thread gives.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_snapshot_of_a_slim_thread_leaves_it_slim_and_matches_the_whole_one() {
        let (_db, _data, state) = lazy_state(12).await;
        let options = json!({"requestCompletionMarker": true, "acceptBoundedSnapshot": true,
            "acceptDeferredWork": true, "acceptCompactTurnItems": true, "acceptCompactIds": true,
            "acceptDedupedBodies": true});
        let ids: Vec<String> = {
            let store = state.control.store.read().await;
            let mut ids: Vec<String> = store.threads.keys().cloned().collect();
            ids.sort();
            ids
        };
        for id in &ids {
            let mut params = options.clone();
            params["threadId"] = json!(id);
            HYDRATIONS.with(|count| count.set(0));
            let (detached, cursor) = thread_snapshot(&state.control, &params).await.unwrap();
            assert!(slim(&state, id), "{id} stays slim");
            assert_eq!(HYDRATIONS.with(|count| count.get()), 0);
            // The same snapshot from the whole thread.
            let _ = state.control.store.read().await.threads[id].projection();
            assert!(!slim(&state, id));
            let (whole, whole_cursor) = thread_snapshot(&state.control, &params).await.unwrap();
            assert_eq!(detached, whole, "{id}");
            assert_eq!(cursor, whole_cursor, "{id}");
            // getThreadProjection's body, likewise.
            let store = state.control.store.read().await;
            let thread = &store.threads[id];
            let (read, _) = (thread.projection(), ());
            assert_eq!(
                thread.snapshot_projection_of(read),
                thread.snapshot_projection(),
                "{id}"
            );
        }
    }
}

/// Where opening long threads spends its time, on a copy of a real
/// database: `T3CODE_MEMORY_DIR=<state dir> T3CODE_OPEN_THREADS=<file of ids>
/// cargo test --release --lib open_cost_on_a_real_database -- --ignored --nocapture`.
#[cfg(test)]
mod open_cost {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore]
    async fn open_cost_on_a_real_database() {
        let (Ok(dir), Ok(list)) = (
            std::env::var("T3CODE_MEMORY_DIR"),
            std::env::var("T3CODE_OPEN_THREADS"),
        ) else {
            return;
        };
        let dir = std::path::Path::new(&dir);
        let data = tempfile::tempdir().unwrap();
        let state = crate::AppState::new(data.path(), Vec::new()).await.unwrap();
        let conn = crate::statev2::open(dir).unwrap();
        crate::statev2::load_into(&conn, &mut *state.control.store.write().await).unwrap();
        let ids = std::fs::read_to_string(list).unwrap();
        let options = json!({"requestCompletionMarker": true, "acceptBoundedSnapshot": true,
            "acceptDeferredWork": true, "acceptCompactTurnItems": true, "acceptCompactIds": true,
            "acceptDedupedBodies": true});
        crate::commit_timing::enable();
        let started = std::time::Instant::now();
        for id in ids.split_whitespace() {
            let mut params = options.clone();
            params["threadId"] = json!(id);
            let _ = thread_snapshot(&state.control, &params).await;
        }
        eprintln!(
            "{} snapshots in {:.1} s",
            ids.split_whitespace().count(),
            started.elapsed().as_secs_f64()
        );
        for (phase, (count, total)) in crate::commit_timing::totals() {
            eprintln!(
                "  {phase:32} {count:4} x  {:.1} ms",
                total.as_secs_f64() * 1000.0 / count as f64
            );
        }
    }
}

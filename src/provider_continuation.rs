//! Continuation runs for what a provider's CLI does on its own while no
//! turn of its thread runs, as the reference's `ProviderContinuationService`
//! opens them: a wake the workspace reports ([`ProviderWake`]) becomes an
//! agent message from the provider ("Background task completed.", shown
//! as a background-activity notification) queued after any active run. Its
//! run shows what the CLI buffered rather than sending the text
//! ([`crate::workspace::ProviderTurn::continuation`]).
//!
//! One thread's continuations are opened one at a time, in order, and
//! threads do not wait on each other (the reference's keyed runner). A
//! continuation that ends without starting (a queued run cancelled) retires
//! its wake, so the CLI drops what it would have shown and reports the next
//! one (`onRunEndedWithoutStarting`).
use crate::orchestration::{delegation::join_id, CommandHost};
use crate::workspace::provider::{ProviderIdleEvent, ProviderWake};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use tokio::sync::mpsc;

/// `CONTINUATION_MESSAGE_TEXT`: a continuation's message when its wake
/// names no detail.
pub(crate) const CONTINUATION_MESSAGE_TEXT: &str = "Background task completed.";

/// The notification a continuation shows when its wake reports none.
fn default_notification() -> Value {
    json!({
        "source": {"kind": "background_task"},
        "outcome": "updated",
        "summary": "Background activity updated",
    })
}

/// Continuations dispatched and not yet ended, by message id: their wake.
fn open() -> &'static Mutex<HashMap<String, ProviderWake>> {
    static OPEN: OnceLock<Mutex<HashMap<String, ProviderWake>>> = OnceLock::new();
    OPEN.get_or_init(Default::default)
}

/// Each thread's lock, so its continuations open one at a time.
fn thread_lock(thread_id: &str) -> Arc<tokio::sync::Mutex<()>> {
    static LOCKS: OnceLock<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> = OnceLock::new();
    LOCKS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .entry(thread_id.to_owned())
        .or_default()
        .clone()
}

/// Open a continuation for each wake the workspace reports, until it
/// reports no more.
///
/// Each wake's continuation runs as its own task, started with `spawn` (the host's runtime:
/// tokio on a native server, the Durable Object's on Workers).
pub(crate) async fn run<H: CommandHost + 'static>(
    state: Arc<H>,
    mut wakes: mpsc::UnboundedReceiver<ProviderWake>,
    spawn: impl Fn(crate::runtime::Task),
) {
    while let Some(wake) = wakes.recv().await {
        let state = state.clone();
        let lock = thread_lock(&wake.app_thread_id);
        spawn(Box::pin(async move {
            let _held = lock.lock().await;
            dispatch(state, wake).await;
        }));
    }
}

/// How long an idle stream's batch is busy after it commits (the reference's provider commit
/// batch window, as `turn.rs`'s).
const IDLE_BATCH_WINDOW_MS: u64 = 20;

/// Record what idle provider CLIs report on their threads' latest runs, as it arrives, as the
/// reference's adapter writes an idle session's events: a background subagent's child
/// answering updates the subagent of the run that started it, and its child thread.
pub(crate) async fn record_idle<H: CommandHost + 'static>(
    state: Arc<H>,
    mut events: mpsc::UnboundedReceiver<ProviderIdleEvent>,
) {
    // Each thread's idle stream, as the reference's provider commit batch takes it: an idle
    // batch commits what comes first at once and is busy for its window; what comes
    // meanwhile has its turn item updates held for the thread's next provider event.
    // Monotonic milliseconds (`platform::monotonic_ms`, which a wasm32 build also has).
    let mut busy_until: HashMap<String, u64> = HashMap::new();
    while let Some(idle) = events.recv().await {
        // In order with the thread's continuations.
        let lock = thread_lock(&idle.app_thread_id);
        let _held = lock.lock().await;
        let latest = {
            let store = state.store.read().await;
            store.threads.get(&idle.app_thread_id).and_then(|thread| {
                thread
                    .runs
                    .iter()
                    .max_by_key(|run| run.ordinal)
                    .map(|run| (run.id, run.driver.clone(), run.wire_id()))
            })
        };
        let Some((run_id, driver, wire_id)) = latest else {
            continue;
        };
        if let crate::workspace::ProviderEvent::PromptSuggestion {
            run_id: source,
            text,
        } = &idle.event
        {
            if source == &run_id.to_string()
                && state
                    .effective_settings()
                    .is_ok_and(|s| s["promptSuggestionsEnabled"] == true)
            {
                let _ = state.prompt_suggestion_events.send(serde_json::json!({
                    "threadId": idle.app_thread_id, "runId":wire_id, "text":text
                }));
            }
            continue;
        }
        if let crate::workspace::ProviderEvent::TurnItem { item } = &idle.event {
            crate::native_subagents::record_child(
                &state,
                &idle.app_thread_id,
                driver
                    .as_deref()
                    .unwrap_or(crate::workspace::provider::CLAUDE_AGENT),
                item,
            )
            .await;
        }
        let event = crate::store::Event::RunProvider {
            run_id,
            thread_id: idle.app_thread_id.clone(),
            event: idle.event,
            visible_text: None,
            position: None,
        };
        let now = crate::platform::monotonic_ms();
        let busy = busy_until
            .get(&idle.app_thread_id)
            .is_some_and(|until| now < *until);
        let committed = if busy {
            state.commit_idle(event).await
        } else {
            busy_until.insert(idle.app_thread_id.clone(), now + IDLE_BATCH_WINDOW_MS);
            state.commit(event).await
        };
        if let Err(error) = committed {
            tracing::warn!(%error, thread = %idle.app_thread_id, "failed to record an idle provider event");
        }
    }
}

/// `dispatchContinuation`: queue the wake's continuation run on its thread,
/// unless the thread is gone or archived, or its provider instance is
/// disabled, which retire the wake instead.
async fn dispatch<H: CommandHost>(state: Arc<H>, wake: ProviderWake) {
    // The reference numbers the message among the messages it read for
    // the request: none, so always the first.
    let ordinal = 1;
    {
        let store = state.store.read().await;
        let thread = store
            .threads
            .get(&wake.app_thread_id)
            .filter(|_| !store.deleted_thread_ids.contains(&wake.app_thread_id));
        match thread {
            Some(thread) if !thread.archived => {}
            _ => {
                tracing::info!(thread_id = %wake.app_thread_id, "a provider wake's thread is gone or archived");
                state.workspace().retire_provider_wake(&wake);
                return;
            }
        }
    }
    let message_id = join_id(
        "message",
        &[
            "thread",
            &wake.app_thread_id,
            "ordinal",
            &ordinal.to_string(),
            &uuid::Uuid::new_v4().to_string(),
        ],
    );
    // A Claude subagent's child thread, named by the thread's provider thread and the task.
    let mut notification = wake
        .notification
        .clone()
        .unwrap_or_else(default_notification);
    if let Some(task) = notification["source"]["childThreadId"]
        .as_str()
        .and_then(|id| id.strip_prefix("claude-task:"))
        .map(str::to_owned)
    {
        let store = state.store.read().await;
        let child = store
            .threads
            .get(&wake.app_thread_id)
            .and_then(|thread| thread.provider_thread_id())
            .map(|provider| {
                crate::native_subagents::driver_child_thread_id(
                    &wake.driver,
                    &format!("{provider}:{task}"),
                )
            });
        match child {
            Some(child) => notification["source"]["childThreadId"] = json!(child),
            None => {
                if let Some(source) = notification["source"].as_object_mut() {
                    source.remove("childThreadId");
                }
            }
        }
    }
    let command = json!({
        "type": "message.dispatch",
        "commandId": format!("provider-continuation:{message_id}"),
        "threadId": wake.app_thread_id,
        "messageId": message_id,
        "text": wake.detail.as_deref().unwrap_or(CONTINUATION_MESSAGE_TEXT),
        "notification": notification,
        "attachments": [],
        "dispatchMode": {"type": "queue_after_active"},
        "createdBy": "agent",
        // Only a buffered wake comes from the provider; one whose text is its
        // message (`message_text`) is the server's.
        "creationSource": if wake.delivery.as_deref() == Some("message_text") { "server" } else { "provider" },
    });
    lock_open().insert(message_id.clone(), wake.clone());
    if let Err(error) =
        crate::orchestration::dispatch_orchestration_command(state.clone(), command).await
    {
        tracing::info!(?error, thread_id = %wake.app_thread_id, "could not open a provider continuation");
        lock_open().remove(&message_id);
        state.workspace().retire_provider_wake(&wake);
    }
}

fn lock_open() -> std::sync::MutexGuard<'static, HashMap<String, ProviderWake>> {
    open().lock().unwrap_or_else(|e| e.into_inner())
}

/// A run of `thread_id` ended: a continuation whose run ended retires its
/// wake. One that started took the wake already, so retiring it is a no-op
/// (the token names the wake it was opened for).
pub(crate) async fn after_run<H: CommandHost>(state: &H, thread_id: &str) {
    let ended: Vec<String> = {
        let store = state.store.read().await;
        let Some(thread) = store.threads.get(thread_id) else {
            return;
        };
        let open = lock_open();
        thread
            .runs
            .iter()
            .filter(|run| run.finished_at.is_some() || run.status == "cancelled")
            .filter_map(|run| run.user_message_id.clone())
            .filter(|id| open.contains_key(id))
            .collect()
    };
    for message_id in ended {
        if let Some(wake) = lock_open().remove(&message_id) {
            state.workspace().retire_provider_wake(&wake);
        }
    }
}

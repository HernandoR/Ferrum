//! Compacting an idle Claude thread before its prompt cache expires (beta): the
//! reference's `IdleCompaction.ts` and `IdleCompactionService.ts`. When a run
//! completes on a Claude instance whose idle compaction is
//! `beforeCacheExpires`, the thread waits until shortly before the prompt
//! cache of Claude's last request expires, then sends `/compact` as the
//! server's turn (`createdBy: "agent"`, `creationSource: "server"`,
//! `idleCompaction: "beforeCacheExpires"`). Scheduled conversations can also
//! compact immediately in `onReturn` mode when every known continuation
//! would miss the warm cache.
//!
//! The reference keeps its timers in memory only, so a restart skips the
//! compactions still waiting. Here a start-up looks again at the threads whose
//! last run completed within the longest cache lifetime.
use crate::control_state::RunSignal;
use crate::orchestration::CommandHost;
use crate::projection_shell::millis;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::broadcast::error::RecvError;
use tokio::task::{AbortHandle, JoinSet};

/// `IDLE_COMPACTION_TEXT`.
const COMPACTION_TEXT: &str = "/compact";
/// Claude Code's own idle compaction defaults to 200K and won't go below
/// 100K (`COMPACTION_SUGGESTION_MIN_TOKENS`). Below that a cold re-read is
/// cheap, so compacting mostly loses context for little saving.
const MIN_CONTEXT_TOKENS: u64 = 200_000;
/// Start this long before the cache expires: enough for the session to
/// resume and send the compaction while the cache is still warm.
const LEAD_MS: i128 = 2 * 60_000;
/// Claude's longest prompt cache (1h on subscriptions). A start-up looks at
/// runs that completed within it.
const LONGEST_CACHE_MS: i128 = 60 * 60_000;

/// When an idle thread compacts: from `start_ms` until its cache expires at
/// `end_ms`, after the completed run `run_id`.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Window {
    pub(crate) run_id: String,
    pub(crate) start_ms: i128,
    pub(crate) end_ms: i128,
    scheduled_task_id: Option<String>,
}

/// `resolveIdleCompaction`: the instance's own mode, else the global one
/// (`idleCompaction`, else the legacy `compactIdleThreads`).
pub(crate) fn mode<'a>(settings: &'a Value, instance: &str) -> &'a str {
    match settings["providerInstances"][instance]["config"]["idleCompaction"].as_str() {
        Some(own @ ("onReturn" | "beforeCacheExpires" | "off")) => own,
        _ => settings["idleCompaction"]
            .as_str()
            .or_else(|| settings["compactIdleThreads"].as_str())
            .unwrap_or(if settings["compactIdleThreads"] == true {
                "beforeCacheExpires"
            } else {
                "onReturn"
            }),
    }
}

/// Whether the thread runs on a Claude instance that permits automatic compaction.
fn compacts(settings: &Value, thread: &Value) -> bool {
    let Some(instance) = thread["providerInstanceId"].as_str() else {
        return false;
    };
    let claude = match settings["providerInstances"].get(instance) {
        Some(config) => config["driver"] == "claudeAgent",
        None => instance == "claudeAgent",
    };
    claude
        && matches!(mode(settings, instance), "beforeCacheExpires" | "onReturn")
        && crate::orchestration::provider_instance_enabled(
            settings,
            thread["projectId"].as_str().unwrap_or_default(),
            instance,
        )
}

fn records<'a>(record: &'a Value, key: &str) -> &'a [Value] {
    record[key].as_array().map_or(&[], Vec::as_slice)
}

/// The latest run, by ordinal. A removed or steered queued message leaves a
/// cancelled run that never started, which does not count.
fn latest_run(runs: &[Value]) -> Option<&Value> {
    let ordinal = |run: &Value| run["ordinal"].as_i64().unwrap_or(0);
    runs.iter()
        .filter(|run| run["status"] != "cancelled" || !run["startedAt"].is_null())
        .fold(None, |latest, run| match latest {
            Some(latest) if ordinal(run) <= ordinal(latest) => Some(latest),
            _ => Some(run),
        })
}

/// Whether background work reports into the thread's next turn, which a
/// compaction would swallow: `derivePendingBackgroundWork` as the reference's
/// idle compaction calls it (no pull request watches). A delegated child's
/// result arrives later as its own message, so it does not count.
fn pending_background_work(projection: &Value, runs: &[Value], latest: &Value) -> bool {
    let live = |run: &Value| {
        matches!(
            run["status"].as_str(),
            Some("preparing" | "starting" | "running")
        )
    };
    if runs.iter().any(live)
        || records(latest, "restartCancelledBackgroundWork")
            .iter()
            .any(|work| {
                work["awaited"] == true
                    || !matches!(work["kind"].as_str(), Some("shell" | "monitor"))
            })
    {
        return true;
    }
    let active = &projection["thread"]["activeProviderThreadId"];
    let tasks = records(projection, "providerThreads")
        .iter()
        .filter(|thread| active.is_null() || thread["id"] == *active)
        .flat_map(|thread| records(thread, "pendingBackgroundTasks"))
        .any(|task| task["taskId"].as_str().is_some_and(|id| !id.is_empty()));
    let rolled_back: Vec<&Value> = runs
        .iter()
        .filter(|run| run["status"] == "rolled_back")
        .map(|run| &run["id"])
        .collect();
    tasks
        || records(projection, "turnItems").iter().any(|item| {
            matches!(
                item["type"].as_str(),
                Some("command_execution" | "dynamic_tool" | "subagent")
            ) && matches!(
                item["status"].as_str(),
                Some("pending" | "running" | "waiting")
            ) && !(item["type"] == "dynamic_tool" && item["input"]["persistent"] == true)
                && !(item["type"] == "subagent" && item["origin"] == "app_owned")
                && (item["runId"].is_null() || !rolled_back.contains(&&item["runId"]))
        })
}

/// `idleCompactionWindow`: when the idle Claude thread of `projection` (an
/// `OrchestrationV2ThreadProjection`) should compact, or `None` when it
/// should not. The window ends when the prompt cache of Claude's last
/// request expires (1h on subscriptions, 5m on API keys); compacting after
/// that pays a full uncached read.
pub(crate) fn window(projection: &Value, now_ms: i128) -> Option<Window> {
    let thread = &projection["thread"];
    if !thread["deletedAt"].is_null() || !thread["archivedAt"].is_null() {
        return None;
    }
    if !thread["settledAt"].is_null() || !thread["settledOverride"].is_null() {
        return None;
    }
    if millis(&thread["snoozedUntil"]).is_some_and(|until| until > now_ms) {
        return None;
    }
    // `isListedThreadLineage`.
    let lineage = &thread["lineage"];
    if lineage["relationshipToParent"] == "subagent"
        || lineage["sideChat"] == true
        || lineage["workflowStep"] == true
    {
        return None;
    }
    let runs = records(projection, "runs");
    let latest = latest_run(runs)?;
    // A fresh scheduled session does not own the thread's continuing conversation.
    if latest["status"] != "completed"
        || latest["completedAt"].is_null()
        || latest["freshContext"] == true
    {
        return None;
    }
    let message = records(projection, "messages")
        .iter()
        .find(|message| message["id"] == latest["userMessageId"])?;
    // Never compact a compaction, so one idle spell compacts at most once.
    if message["text"]
        .as_str()
        .unwrap_or_default()
        .trim()
        .to_lowercase()
        == COMPACTION_TEXT
    {
        return None;
    }
    if records(projection, "runtimeRequests")
        .iter()
        .any(|request| request["status"] == "pending")
        // A pending merge-back belongs to the user's next message.
        || records(projection, "contextTransfers").iter().any(|transfer| {
            transfer["type"] == "merge_back"
                && transfer["targetThreadId"] == thread["id"]
                && transfer["status"] == "pending"
        })
        || pending_background_work(projection, runs, latest)
    {
        return None;
    }
    let active = thread["activeProviderThreadId"].as_str()?;
    let provider_thread = records(projection, "providerThreads")
        .iter()
        .find(|candidate| candidate["id"] == active)?;
    // The thread's current selection receives the `/compact`, so it must
    // still be this Claude session.
    if provider_thread["driver"] != "claudeAgent"
        || latest["providerThreadId"] != active
        || provider_thread["providerInstanceId"] != thread["providerInstanceId"]
        || latest["providerInstanceId"] != thread["providerInstanceId"]
        // Prompt caches are model-specific. A changed or unknown selection may read cold.
        || latest["modelSelection"]["model"].as_str()? != thread["modelSelection"]["model"].as_str()?
    {
        return None;
    }
    // The latest usage; of several at the same time, the first recorded.
    let usage = records(projection, "providerTurns")
        .iter()
        .filter(|turn| turn["providerThreadId"] == active && turn["tokenUsage"].is_object())
        .map(|turn| &turn["tokenUsage"])
        .rev()
        .max_by_key(|usage| millis(&usage["updatedAt"]))?;
    if usage["usedTokens"].as_u64().unwrap_or(0) < MIN_CONTEXT_TOKENS {
        return None;
    }
    // A request served fully from cache creates no cache entry and reports
    // no TTL, but it still refreshes the cache. Treat it as unknown and skip.
    let end_ms = millis(&usage["promptCacheExpiresAt"])?;
    if now_ms >= end_ms {
        return None;
    }
    Some(Window {
        run_id: latest["id"].as_str()?.to_owned(),
        start_ms: end_ms - LEAD_MS,
        end_ms,
        scheduled_task_id: message["scheduledTaskId"].as_str().map(str::to_owned),
    })
}

/// The server's `/compact` for the idle thread `thread_id` after the
/// completed run `run_id`: one per completed run, even across duplicate
/// events, since its command id names the run.
pub(crate) fn compaction_command(thread_id: &str, run_id: &str) -> Value {
    json!({
        "type": "message.dispatch",
        "commandId": format!("server:idle-compact:{thread_id}:{run_id}"),
        "messageId": format!("idle-compact:{thread_id}:{run_id}"),
        "threadId": thread_id,
        "text": COMPACTION_TEXT,
        "attachments": [],
        "createdBy": "agent",
        "creationSource": "server",
        "idleCompaction": "beforeCacheExpires",
        "dispatchMode": {"type": "start_immediately"},
    })
}

/// The task that just ran must continue this conversation. A completed one-shot may
/// already have disappeared. At least one future continuation must actually exist.
fn scheduled_after_expiry(tasks: &[Value], task_id: &str, thread_id: &str, end_ms: i128) -> bool {
    let continues = |task: &Value| {
        task["enabled"] == true
            && task["threadId"] == thread_id
            && task["threadMode"].as_str().unwrap_or("continue") == "continue"
    };
    let mut has_next = false;
    for task in tasks {
        if !continues(task) {
            if task["id"] == task_id {
                return false;
            }
            continue;
        }
        if task["lastRunStatus"] == "running" {
            return false;
        }
        // An enabled webhook can reuse the cache at any time. Other missing or
        // malformed dates are also insufficient evidence for spending a turn.
        match millis(&task["nextRunAt"]) {
            Some(next) if next > end_ms && task["schedule"]["type"] != "webhook" => has_next = true,
            None if task["nextRunAt"].is_null() && task["schedule"]["type"] == "once" => {}
            _ => return false,
        }
    }
    has_next
}

/// The window of `thread_id` now, when its settings ask for one. Never hold a
/// projection lock while looking up tasks or waiting for a schedule update.
async fn due_window<H: CommandHost>(
    host: &H,
    thread_id: &str,
    mut now_ms: i128,
    may_wait: bool,
) -> Option<Window> {
    loop {
        let settings = host
            .effective_settings()
            .map_err(|error| {
                tracing::warn!(%thread_id, %error, "idle compaction skipped: no settings");
            })
            .ok()?;
        let (mut window, before_expiry) = {
            let store = host.store.read().await;
            let thread = store.threads.get(thread_id)?;
            let row = thread.stored_row();
            if !compacts(&settings, &row) {
                return None;
            }
            let before =
                mode(&settings, row["providerInstanceId"].as_str()?) == "beforeCacheExpires";
            // Most on-return threads have never had a scheduled message. Do not
            // materialize their history after every interactive turn.
            if !before
                && !thread
                    .messages
                    .iter()
                    .any(|m| m.scheduled_task_id.is_some())
            {
                return None;
            }
            if let Some(stored) = &thread.stored {
                stored.try_get().map_err(|error| {
                    tracing::warn!(%thread_id, error = %format!("{error:#}"), "idle compaction skipped");
                }).ok()?;
            }
            let projection = thread.full_projection();
            if host
                .checkpoint_pending
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .contains_key(thread_id)
                && latest_run(records(&projection, "runs"))?["checkpointId"].is_null()
            {
                return None;
            }
            (window(&projection, now_ms)?, before)
        };
        let Some(task_id) = window.scheduled_task_id.as_deref() else {
            return before_expiry.then_some(window);
        };
        // Subscribe before reading. A very short provider turn may finish before
        // the scheduler has committed its next occurrence.
        let mut changes = host.scheduled_task_events.subscribe();
        let tasks = host
            .scheduled_task_list()
            .await
            .map_err(|error| {
                tracing::warn!(%thread_id, %error, "idle compaction skipped: unavailable schedule");
            })
            .ok()?;
        if tasks
            .iter()
            .any(|task| task["id"] == task_id && task["lastRunStatus"] == "running")
        {
            if !may_wait {
                return None;
            }
            let remaining =
                u64::try_from(window.end_ms - i128::from(crate::platform::now_ms())).ok()?;
            match tokio::time::timeout(std::time::Duration::from_millis(remaining), changes.recv())
                .await
            {
                Ok(Ok(()) | Err(RecvError::Lagged(_))) => {
                    now_ms = i128::from(crate::platform::now_ms());
                    continue;
                }
                _ => return None,
            }
        }
        if scheduled_after_expiry(&tasks, task_id, thread_id, window.end_ms) {
            window.start_ms = now_ms;
            return Some(window);
        }
        return before_expiry.then_some(window);
    }
}

/// Revalidate a system compaction under the command mutation lock. A new user
/// message, snooze, model change or schedule edit can race the timer. Never wait
/// for a scheduled dispatch while holding that lock.
pub(crate) async fn still_due<H: CommandHost>(host: &H, thread_id: &str, command_id: &str) -> bool {
    let now_ms = i128::from(crate::platform::now_ms());
    let Some(window) = due_window(host, thread_id, now_ms, false).await else {
        return false;
    };
    let now_ms = i128::from(crate::platform::now_ms());
    window.start_ms <= now_ms
        && now_ms < window.end_ms
        && command_id == format!("server:idle-compact:{thread_id}:{}", window.run_id)
}

/// Waits until the window of `thread_id` opens, then sends its `/compact`.
/// Looks again after the wait: the thread may have moved on.
async fn compact_when_due<H: CommandHost + 'static>(host: Arc<H>, thread_id: String) {
    loop {
        let now_ms = i128::from(crate::platform::now_ms());
        let Some(window) = due_window(&*host, &thread_id, now_ms, true).await else {
            return;
        };
        if now_ms < window.start_ms {
            let wait = u64::try_from(window.start_ms - now_ms).unwrap_or(u64::MAX);
            tokio::time::sleep(std::time::Duration::from_millis(wait)).await;
            continue;
        }
        let command = compaction_command(&thread_id, &window.run_id);
        // A newer event for the thread aborts the wait, but never a dispatch
        // under way.
        let dispatch = tokio::spawn(crate::orchestration::dispatch_orchestration_command(
            host, command,
        ));
        if let Ok(Err(error)) = dispatch.await {
            tracing::warn!(%thread_id, %error, "idle compaction skipped");
        }
        return;
    }
}

/// The compactions waiting, by thread: a newer completed run replaces the
/// one waiting, and a run that starts cancels it.
struct Scheduler<H> {
    host: Arc<H>,
    waiting: HashMap<String, AbortHandle>,
    /// Dropping the scheduler aborts every wait.
    tasks: JoinSet<()>,
}

impl<H: CommandHost + 'static> Scheduler<H> {
    fn new(host: Arc<H>) -> Self {
        Self {
            host,
            waiting: HashMap::new(),
            tasks: JoinSet::new(),
        }
    }

    fn schedule(&mut self, thread_id: &str) {
        self.cancel(thread_id);
        while self.tasks.try_join_next().is_some() {}
        self.waiting.retain(|_, wait| !wait.is_finished());
        let wait = self
            .tasks
            .spawn(compact_when_due(self.host.clone(), thread_id.to_owned()));
        self.waiting.insert(thread_id.to_owned(), wait);
    }

    fn cancel(&mut self, thread_id: &str) {
        if let Some(wait) = self.waiting.remove(thread_id) {
            wait.abort();
        }
    }

    fn observe(&mut self, signal: &RunSignal) {
        match signal {
            RunSignal::Completed(thread_id) => self.schedule(thread_id),
            RunSignal::Started(thread_id) | RunSignal::ThreadDeleted(thread_id) => {
                self.cancel(thread_id)
            }
            RunSignal::Changed(_) => {}
        }
    }

    /// Schedules each eligible thread whose latest run completed within the
    /// longest cache lifetime: after a restart, or when events were missed.
    async fn rescan(&mut self) {
        let Ok(settings) = self.host.effective_settings() else {
            return;
        };
        let now_ms = i128::from(crate::platform::now_ms());
        let idle: Vec<String> = {
            let store = self.host.store.read().await;
            store
                .threads
                .iter()
                .filter(|(_, thread)| {
                    let row = thread.stored_row();
                    row["deletedAt"].is_null()
                        && row["archivedAt"].is_null()
                        && compacts(&settings, &row)
                        // Startup recovery preserves explicit before-expiry timers. An on-return
                        // scheduled compaction requires observing the actual completion.
                        && mode(&settings, row["providerInstanceId"].as_str().unwrap_or_default()) == "beforeCacheExpires"
                        && latest_run(&thread.run_records()).is_some_and(|run| {
                            run["status"] == "completed"
                                && millis(&run["completedAt"])
                                    .is_some_and(|at| now_ms - at < LONGEST_CACHE_MS)
                        })
                })
                .map(|(id, _)| id.clone())
                .collect()
        };
        for thread_id in idle {
            self.schedule(&thread_id);
        }
    }
}

/// Watches for completed runs and compacts their threads when due, until
/// the server stops (which aborts it). It listens to the run signals, not to
/// the committed events: a subscriber to those makes every commit work out
/// its live thread events, which only watching clients need.
pub(crate) async fn run<H: CommandHost + 'static>(host: Arc<H>) {
    let mut signals = host.run_signals.subscribe();
    let mut scheduler = Scheduler::new(host);
    scheduler.rescan().await;
    loop {
        match signals.recv().await {
            Ok(signal) => scheduler.observe(&signal),
            Err(RecvError::Lagged(_)) => scheduler.rescan().await,
            Err(RecvError::Closed) => return,
        }
    }
}

#[cfg(test)]
#[path = "idle_compaction_tests.rs"]
mod tests;

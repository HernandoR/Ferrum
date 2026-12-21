//! Compacting an idle Claude thread before its prompt cache expires (beta): the
//! reference's `IdleCompaction.ts` and `IdleCompactionService.ts`. When a run
//! completes on a Claude instance whose idle compaction is
//! `beforeCacheExpires`, the thread waits until shortly before the prompt
//! cache of Claude's last request expires, then sends `/compact` as the
//! server's turn (`createdBy: "agent"`, `creationSource: "server"`,
//! `idleCompaction: "beforeCacheExpires"`). A run sent by a scheduled task
//! that continues the thread compacts at once, in any mode but `off`, when
//! the task's next run would come after the cache expires.
//!
//! The waits live in memory, so a restart skips the compactions still waiting.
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

/// When an idle thread compacts: from `start_ms` until its cache expires at
/// `end_ms`, after the completed run `run_id`.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Window {
    pub(crate) run_id: String,
    pub(crate) start_ms: i128,
    pub(crate) end_ms: i128,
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

/// The idle compaction mode of the thread (its row `thread`), when it runs
/// on a Claude instance enabled in its project and the mode is not `off`.
fn compaction_mode<'a>(settings: &'a Value, thread: &Value) -> Option<&'a str> {
    let instance = thread["providerInstanceId"].as_str()?;
    let claude = match settings["providerInstances"].get(instance) {
        Some(config) => config["driver"] == "claudeAgent",
        None => instance == "claudeAgent",
    };
    let mode = mode(settings, instance);
    (claude
        && mode != "off"
        && crate::orchestration::provider_instance_enabled(
            settings,
            thread["projectId"].as_str().unwrap_or_default(),
            instance,
        ))
    .then_some(mode)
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
        || !matches!(
            latest["status"].as_str(),
            Some("cancelled" | "completed" | "failed" | "interrupted" | "waiting")
        )
    {
        return false;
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
    if !thread["settledAt"].is_null() || thread["settledOverride"] == "settled" {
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
    if latest["status"] != "completed" || latest["completedAt"].is_null() {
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

/// When the thread may compact: whether its mode compacts before the cache
/// expires, its window now, and the scheduled task that sent the window's
/// run, if any.
struct Due {
    before_expiry: bool,
    window: Window,
    scheduled_task: Option<String>,
}

/// What `thread_id`'s settings and history say now, when it may compact.
async fn due_window<H: CommandHost>(host: &H, thread_id: &str, now_ms: i128) -> Option<Due> {
    let settings = match host.effective_settings() {
        Ok(settings) => settings,
        Err(error) => {
            tracing::warn!(%thread_id, %error, "idle compaction skipped: no settings");
            return None;
        }
    };
    let row = host.store.read().await.threads.get(thread_id)?.stored_row();
    // Read before the whole history, which only an eligible thread needs.
    let before_expiry = compaction_mode(&settings, &row)? == "beforeCacheExpires";
    // In another mode only a scheduled run compacts, and only a task that
    // continues this thread sends one.
    if !before_expiry {
        let tasks = match host.scheduled_task_list().await {
            Ok(tasks) => tasks,
            Err(error) => {
                tracing::warn!(%thread_id, %error, "idle compaction skipped");
                return None;
            }
        };
        if !tasks.iter().any(|task| task["threadId"] == thread_id) {
            return None;
        }
    }
    let store = host.store.read().await;
    let thread = store.threads.get(thread_id)?;
    // The thread may have moved to another instance meanwhile.
    let before_expiry = compaction_mode(&settings, &thread.stored_row())? == "beforeCacheExpires";
    if let Some(stored) = &thread.stored {
        if let Err(error) = stored.try_get() {
            tracing::warn!(%thread_id, error = %format!("{error:#}"), "idle compaction skipped");
            return None;
        }
    }
    let projection = thread.full_projection();
    let window = window(&projection, now_ms)?;
    let scheduled_task = records(&projection, "runs")
        .iter()
        .find(|run| run["id"] == window.run_id)
        .and_then(|run| {
            records(&projection, "messages")
                .iter()
                .find(|message| message["id"] == run["userMessageId"])
        })
        .and_then(|message| message["scheduledTaskId"].as_str())
        .map(str::to_owned);
    Some(Due {
        before_expiry,
        window,
        scheduled_task,
    })
}

/// `nextScheduledRunMs`: when the scheduled task `task_id` fires again in
/// the same session of `thread_id`, or `None`. A run of the task under way
/// is waited for (`findSettled`), since it moves the next run.
async fn next_scheduled_run_ms<H: CommandHost>(
    host: &H,
    thread_id: &str,
    task_id: &str,
) -> anyhow::Result<Option<i128>> {
    // Subscribe before reading so a write between the read and the wait still wakes it.
    let mut changes = host.scheduled_task_events.subscribe();
    let task = loop {
        let task = host
            .scheduled_task_list()
            .await?
            .into_iter()
            .find(|task| task["id"] == task_id);
        match task {
            Some(task) if task["lastRunStatus"] == "running" => {}
            Some(task) => break task,
            None => return Ok(None),
        }
        if let Err(RecvError::Closed) = changes.recv().await {
            return Ok(None);
        }
    };
    // `scheduledTaskThreadMode`.
    let thread_mode = task["threadMode"]
        .as_str()
        .unwrap_or(if task["threadId"].is_null() {
            "new_thread"
        } else {
            "continue"
        });
    if task["enabled"] != true || task["threadId"] != thread_id || thread_mode != "continue" {
        return Ok(None);
    }
    Ok(millis(&task["nextRunAt"]))
}

/// Waits until the window of `thread_id` opens, then sends its `/compact`;
/// or sends it at once when the scheduled task that sent the run fires
/// again only after the cache expires. Looks again after the wait: the
/// thread may have moved on.
async fn compact_when_due<H: CommandHost + 'static>(host: Arc<H>, thread_id: String) {
    loop {
        let now_ms = i128::from(crate::platform::now_ms());
        let Some(due) = due_window(&*host, &thread_id, now_ms).await else {
            return;
        };
        let next_run_ms = match &due.scheduled_task {
            Some(task) => match next_scheduled_run_ms(&*host, &thread_id, task).await {
                Ok(next) => next,
                Err(error) => {
                    tracing::warn!(%thread_id, %error, "idle compaction skipped");
                    return;
                }
            },
            None => None,
        };
        let window = due.window;
        // The next scheduled run would miss the cache, so compact while it is warm.
        // (Its checkpoint is captured before the run completes, so no capture
        // can still be under way here.)
        let compact_now = next_run_ms.is_some_and(|next| next > window.end_ms);
        if !compact_now && !due.before_expiry {
            return;
        }
        if !compact_now && now_ms < window.start_ms {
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
    loop {
        match signals.recv().await {
            Ok(signal) => scheduler.observe(&signal),
            Err(RecvError::Lagged(_)) => {}
            Err(RecvError::Closed) => return,
        }
    }
}

#[cfg(test)]
#[path = "idle_compaction_tests.rs"]
mod tests;

//! Native scheduled-task dispatch.
//!
//! The task definitions are shared in statev2.sqlite.  This module is the
//! process-owned part of the service: it claims due rows, turns them into
//! orchestration commands, and records the dispatch result.

use crate::{auth_service, orchestration, platform, AppState};
use chrono::{DateTime, Datelike, TimeZone};
use chrono_tz::{GapInfo, Tz};
use futures_util::FutureExt;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use time::OffsetDateTime;

const POLL_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);
const MISSED_FIXED_TIME_GRACE_MS: i64 = 10 * 60 * 1_000;
const STEER_REQUEUE_GRACE: std::time::Duration = std::time::Duration::from_secs(30);

pub(crate) fn parse_iso(value: &str) -> Option<i64> {
    // The wire format also allows a one-time slot without seconds.
    let seconds;
    let value = if matches!(value.as_bytes().get(16), Some(b'Z' | b'+' | b'-')) {
        seconds = format!("{}:00{}", &value[..16], &value[16..]);
        &seconds
    } else {
        value
    };
    let at = OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339).ok()?;
    i64::try_from(at.unix_timestamp_nanos().div_euclid(1_000_000)).ok()
}

pub(crate) fn normalized_once(value: &str) -> Option<String> {
    let at = parse_iso(value)?;
    iso_if_representable(at)
}

fn iso_if_representable(at: i64) -> Option<String> {
    let date = OffsetDateTime::from_unix_timestamp_nanos(i128::from(at) * 1_000_000).ok()?;
    (0..=9999)
        .contains(&date.year())
        .then(|| auth_service::iso(at))
}

fn interval_ms(schedule: &Value) -> Option<i64> {
    schedule["everyMs"].as_i64().map(|every| every.max(60_000))
}

fn fixed_time_parts(schedule: &Value) -> Option<(chrono::NaiveTime, u8)> {
    let (hour, minute) = schedule["timeOfDay"].as_str()?.trim().split_once(':')?;
    let time = chrono::NaiveTime::from_hms_opt(hour.parse().ok()?, minute.parse().ok()?, 0)?;
    let mut weekdays = 0;
    for day in schedule["weekdays"].as_array().into_iter().flatten() {
        let number = day.as_u64().filter(|day| *day < 7)?;
        weekdays |= 1 << number;
    }
    Some((time, if weekdays == 0 { 0b111_1111 } else { weekdays }))
}

pub(crate) fn readable_schedule(schedule: &Value) -> bool {
    match schedule["type"].as_str() {
        Some("once") => schedule["runAt"].as_str().and_then(parse_iso).is_some(),
        Some("interval") => schedule["everyMs"].as_i64().is_some_and(|ms| ms > 0),
        Some("fixed_time") => {
            fixed_time_parts(schedule).is_some()
                && (schedule["weekdays"].is_null() || schedule["weekdays"].is_array())
        }
        Some("webhook") => true,
        _ => false,
    }
}

/// A title, prompt or equivalent schedule edit must not move a pending slot.
pub(crate) fn same_schedule(left: &Value, right: &Value) -> bool {
    if left["type"] != right["type"] {
        return false;
    }
    match left["type"].as_str() {
        Some("interval") => interval_ms(left) == interval_ms(right),
        Some("once") => {
            left["runAt"].as_str().and_then(parse_iso)
                == right["runAt"].as_str().and_then(parse_iso)
        }
        Some("fixed_time") => {
            fixed_time_parts(left).is_some_and(|time| Some(time) == fixed_time_parts(right))
        }
        Some("webhook") => true,
        _ => false,
    }
}

pub(crate) fn next_run_at(schedule: &Value, from_ms: i64) -> Option<String> {
    next_slot(schedule, from_ms, None)
}

fn next_slot(schedule: &Value, from_ms: i64, due_ms: Option<i64>) -> Option<String> {
    match schedule["type"].as_str()? {
        "interval" => {
            // Keep scheduled intervals on their original cadence. A slow gate
            // skips elapsed slots, and an early manual run starts a new interval.
            let every = interval_ms(schedule)?;
            let due = due_ms.unwrap_or(from_ms);
            let next = if from_ms < due {
                due
            } else {
                from_ms.checked_add(every - (from_ms - due) % every)?
            };
            iso_if_representable(next)
        }
        "once" => {
            let at = parse_iso(schedule["runAt"].as_str()?)?;
            if at <= from_ms {
                return None;
            }
            iso_if_representable(at)
        }
        "fixed_time" => fixed_time_next(schedule, from_ms, server_time_zone()),
        _ => None,
    }
}

/// Share one zone resolution rule with the task list. A server may override
/// the machine zone with TZ (for example when launched in a container).
pub(crate) fn server_time_zone() -> Tz {
    std::env::var("TZ")
        .ok()
        .and_then(|name| name.trim().trim_start_matches(':').parse().ok())
        .or_else(|| iana_time_zone::get_timezone().ok()?.parse().ok())
        .unwrap_or(chrono_tz::UTC)
}

fn fixed_time_next(schedule: &Value, from_ms: i64, zone: Tz) -> Option<String> {
    let (time, weekdays) = fixed_time_parts(schedule)?;
    let today = DateTime::from_timestamp_millis(from_ms)?
        .with_timezone(&zone)
        .date_naive();
    // A gap crossing midnight can move yesterday's slot into today. Choose
    // the weekday on the intended date, then resolve the wall time once.
    for offset in -1..=7 {
        let date = today.checked_add_signed(chrono::Duration::days(offset))?;
        if weekdays & (1 << date.weekday().num_days_from_sunday()) == 0 {
            continue;
        }
        let local = date.and_time(time);
        // Match the reference's compatible disambiguation. Fire only on the
        // first occurrence of a repeated hour and advance by the size of a
        // spring gap (which is not necessarily an hour).
        let candidate = zone.from_local_datetime(&local).earliest().or_else(|| {
            let gap = GapInfo::new(&local, &zone)?;
            gap.end?.checked_add_signed(local - gap.begin?.0)
        })?;
        if candidate.timestamp_millis() > from_ms {
            return iso_if_representable(candidate.timestamp_millis());
        }
    }
    None
}

/// Reinterpret an already saved occurrence after a zone change (including
/// slots written as UTC by older servers). Pick the nearest local slot as in
/// the reference. Never move it into the past or onto next week's weekday.
fn rezoned_slot(task: &Value, now_ms: i64, zone: Tz) -> Option<String> {
    if task["enabled"] != true
        || task["lastRunStatus"] == "running"
        || task["schedule"]["type"] != "fixed_time"
    {
        return None;
    }
    let saved = parse_iso(task["nextRunAt"].as_str()?)?;
    let next = fixed_time_next(&task["schedule"], saved - 12 * 3_600_000, zone)?;
    let next_ms = parse_iso(&next)?;
    // The widest possible transition between two zones is UTC-12 to UTC+14.
    (next_ms != saved && next_ms > now_ms && next_ms - saved <= 26 * 3_600_000).then_some(next)
}

async fn adjust_saved_slots(state: &AppState, now_ms: i64, zone: Tz) -> anyhow::Result<bool> {
    let database = state.scheduled_database.lock().await;
    let now = auth_service::iso(now_ms);
    let mut changed = false;
    for task in database.list()? {
        if let Some(next) = rezoned_slot(&task, now_ms, zone) {
            changed |= database.move_fixed_slot(&task, &now, &next)?;
        }
    }
    Ok(changed)
}

pub(crate) fn task_command_id(task_id: &str, started_at: &str) -> String {
    format!("scheduled-task:{task_id}:{started_at}")
}

fn task_message_id(task_id: &str, started_at: &str) -> String {
    format!("scheduled-task-message:{task_id}:{started_at}")
}

fn dispatch_error(error: &Value) -> String {
    error["message"]
        .as_str()
        .or_else(|| error["detail"].as_str())
        .map(str::to_owned)
        .unwrap_or_else(|| "Could not dispatch scheduled task.".into())
}

fn current_fixed_time_slot(schedule: &Value, now_ms: i64, zone: Tz) -> Option<i64> {
    if schedule["type"] != "fixed_time" {
        return None;
    }
    // Search starts strictly after `from`, so start just before the earliest slot still in grace.
    let slot = fixed_time_next(
        schedule,
        now_ms.saturating_sub(MISSED_FIXED_TIME_GRACE_MS + 1),
        zone,
    )?;
    let slot_ms = parse_iso(&slot)?;
    (slot_ms <= now_ms).then_some(slot_ms)
}

fn next_run_after_run(
    task: &Value,
    started_ms: i64,
    completed_ms: i64,
    keep_cadence: bool,
) -> Option<String> {
    let from = if task["schedule"]["type"] == "once" {
        started_ms
    } else {
        completed_ms.max(started_ms)
    };
    let due = task["nextRunAt"]
        .as_str()
        .and_then(parse_iso)
        .filter(|_| keep_cadence);
    task["enabled"]
        .as_bool()
        .filter(|enabled| *enabled)
        .and_then(|_| next_slot(&task["schedule"], from, due))
}

/// Return the next slot and whether it retries the interrupted occurrence.
/// A retry does not count as a second run. A manual run ahead of a due
/// slot is never replayed, even if its dispatch had no receipt.
pub(crate) fn recovery_slot(
    task: &Value,
    started_ms: i64,
    now_ms: i64,
    accepted: Option<&str>,
) -> (Option<String>, bool) {
    if task["enabled"] != true {
        return (None, false);
    }
    let schedule = &task["schedule"];
    let saved = task["nextRunAt"].as_str().and_then(parse_iso);
    let due_at_start = saved.is_some_and(|slot| slot <= started_ms);
    // A clock step backwards must not hide an already accepted slot.
    let at = now_ms.max(started_ms);
    if let Some(slot) = current_fixed_time_slot(schedule, at, server_time_zone()) {
        if started_ms < slot {
            // Today's slot fell after the interrupted run. An edit or a
            // manual run may already have saved tomorrow's occurrence.
            let later = next_run_at(schedule, slot).as_deref().and_then(parse_iso);
            if !saved
                .zip(later)
                .is_some_and(|(saved, later)| saved >= later)
            {
                return (Some(auth_service::iso(slot)), false);
            }
        } else if accepted.is_none() && saved.is_some_and(|saved| saved <= slot) {
            return (Some(auth_service::iso(slot)), true);
        }
    }
    if accepted.is_none() && due_at_start {
        match schedule["type"].as_str() {
            Some("interval") => return (saved.map(auth_service::iso), true),
            Some("once") if schedule["runAt"].as_str().and_then(parse_iso) == saved => {
                return (saved.map(auth_service::iso), true);
            }
            _ => {}
        }
    }
    // Ferrum's message id does not encode the trigger. A saved future
    // interval denotes an early manual run unless edited after the claim.
    let keep_cadence = task["updatedAt"] != task["lastRunAt"]
        || accepted.is_some_and(|id| {
            id.ends_with(":scheduled") || id.ends_with(":message") && due_at_start
        });
    (
        next_run_after_run(task, started_ms, at, keep_cadence),
        false,
    )
}

fn workspace_path(task: &Value, project_path: Option<&str>) -> Option<String> {
    match task["workspaceStrategy"]["type"].as_str() {
        Some("existing_worktree") => task["workspaceStrategy"]["worktreePath"]
            .as_str()
            .map(str::to_owned),
        Some("worktree") => task["workspaceStrategy"]["path"]
            .as_str()
            .map(str::to_owned),
        _ => project_path.map(str::to_owned),
    }
}

const HELD_OCCURRENCE_ERROR: &str = "A previous occurrence is held in the thread queue. Resume or remove it to run this task again.";

#[derive(Debug, PartialEq, Eq)]
enum UnfinishedOccurrence {
    Held,
    Queued(String),
    Awaiting,
}

/// Each scheduler owns its workers, including gates that have not yet
/// claimed their row. Polls and notifications can overlap a slow dispatch,
/// but the same task can have only one outstanding scheduled attempt.
#[derive(Default)]
struct Dispatches {
    running: HashMap<String, tokio::task::JoinHandle<()>>,
}

impl Drop for Dispatches {
    fn drop(&mut self) {
        for handle in self.running.values() {
            handle.abort();
        }
    }
}

impl Dispatches {
    async fn run_due_at(&mut self, state: &Arc<AppState>, now_ms: i64) {
        self.running.retain(|id, handle| {
            match handle.now_or_never() {
                None => return true,
                Some(Err(error)) => {
                    tracing::warn!(%error, task_id = %id, "scheduled task worker stopped")
                }
                Some(Ok(())) => {}
            }
            false
        });
        let started = std::time::Instant::now();
        let due = state
            .scheduled_database
            .lock()
            .await
            .due_ids(&auth_service::iso(now_ms));
        let ids = match due {
            Ok(ids) => ids,
            Err(error) => {
                tracing::warn!(%error, "could not list due scheduled tasks");
                return;
            }
        };
        for id in ids {
            self.running.entry(id.clone()).or_insert_with(|| {
                let state = state.clone();
                tokio::spawn(async move {
                    if let Err(error) = run_one_due(&state, &id, now_ms, started).await {
                        tracing::warn!(%error, task_id = %id, "could not run scheduled task");
                    }
                })
            });
        }
    }
}

async fn run_one_due(
    state: &Arc<AppState>,
    id: &str,
    now_ms: i64,
    started: std::time::Instant,
) -> anyhow::Result<()> {
    // Re-read before the gate, then guard the write against a pause, edit
    // or reschedule while the eligibility checks were awaiting.
    let Some(task) = state.scheduled_database.lock().await.get(id)? else {
        return Ok(());
    };
    let Some(slot) = task["nextRunAt"].as_str() else {
        return Ok(());
    };
    let Some(due) = parse_iso(slot) else {
        return Ok(());
    };
    let check_ms = now_ms.saturating_add(started.elapsed().as_millis() as i64);
    if due > check_ms || task["enabled"] != true || task["lastRunStatus"] == "running" {
        return Ok(());
    }
    let updated = task["updatedAt"].as_str().unwrap_or_default();
    let outcome = eligibility(state, &task, check_ms, due).await;
    let after_ms = now_ms.saturating_add(started.elapsed().as_millis() as i64);
    let now = auth_service::iso(after_ms);
    match outcome {
        GateOutcome::Passed => {
            let claimed = state
                .scheduled_database
                .lock()
                .await
                .claim_due_unchanged(id, &now, updated, slot)?;
            if let Some(claimed) = claimed {
                let _ = state.scheduled_task_events.send(());
                dispatch_claimed(state.clone(), claimed, after_ms, true).await;
            }
        }
        GateOutcome::Skipped | GateOutcome::Error(_) => {
            let next = next_slot(&task["schedule"], after_ms, Some(due));
            let mut database = state.scheduled_database.lock().await;
            let changed = if let GateOutcome::Error(error) = outcome {
                database.fail_gate(id, updated, slot, &now, next.as_deref(), &error)?
            } else {
                database.skip_gate(id, updated, slot, &now, next.as_deref())?
            };
            if changed {
                let _ = state.scheduled_task_events.send(());
            }
        }
    }
    Ok(())
}

async fn eligibility(state: &Arc<AppState>, task: &Value, now_ms: i64, due: i64) -> GateOutcome {
    if task["schedule"]["type"] == "fixed_time"
        && now_ms.saturating_sub(due) > MISSED_FIXED_TIME_GRACE_MS
        && current_fixed_time_slot(&task["schedule"], now_ms, server_time_zone()).is_none()
    {
        return GateOutcome::Error(
            "Missed a scheduled run because the server was not running at that time.".into(),
        );
    }
    if task["schedule"]["type"] != "once" {
        match unfinished_occurrence(state, task).await {
            Some(UnfinishedOccurrence::Held) => {
                return GateOutcome::Error(HELD_OCCURRENCE_ERROR.into())
            }
            Some(UnfinishedOccurrence::Queued(queued)) => {
                if task["sendMode"] == "auto" && task["threadMode"] == "continue" {
                    promote_queued(state, task, &queued, now_ms).await;
                }
                return GateOutcome::Skipped;
            }
            Some(UnfinishedOccurrence::Awaiting) => return GateOutcome::Skipped,
            None => {}
        }
    }
    match task["gateScript"].as_str() {
        Some(script) => check_gate(state, task, script).await,
        None => GateOutcome::Passed,
    }
}

async fn promote_queued(state: &Arc<AppState>, task: &Value, queued: &str, now_ms: i64) {
    let Some(thread_id) = task["threadId"].as_str() else {
        return;
    };
    let target = {
        let store = state.store.read().await;
        let Some(thread) = store.threads.get(thread_id) else {
            return;
        };
        let Some(run) = thread.runs.iter().find(|run| run.status == "running") else {
            return;
        };
        run.wire_id()
    };
    let id = task["id"].as_str().unwrap_or_default();
    let command = json!({
        "type":"queued-message.promote-to-steer",
        "commandId":format!("scheduled-task-steer-queued:{queued}:{now_ms}"),
        "threadId":thread_id, "queuedRunId":queued, "targetRunId":target, "unattended":true,
        "expectedTask":{"id":id, "updatedAt":task["updatedAt"], "nextRunAt":task["nextRunAt"]}
    });
    if let Err(reason) = orchestration::dispatch_orchestration_command(state.clone(), command).await
    {
        tracing::debug!(task_id=id, error=%dispatch_error(&reason), "scheduled message remains queued");
    }
}

async fn unfinished_occurrence(
    state: &Arc<AppState>,
    task: &Value,
) -> Option<UnfinishedOccurrence> {
    let thread_id = task["threadId"].as_str()?;
    let task_id = task["id"].as_str().unwrap_or_default();
    let fresh_session = task["threadMode"].as_str() == Some("fresh_session");
    let store = state.store.read().await;
    let thread = store.threads.get(thread_id)?;
    if task["sendMode"] == "auto"
        && task["threadMode"] == "continue"
        && task["lastRunInProgress"] == true
    {
        if let Some(started) = task["lastRunAt"].as_str() {
            let message_id = task_message_id(task_id, started);
            if unread_steer(thread, &message_id) {
                return Some(UnfinishedOccurrence::Awaiting);
            }
        }
    }
    let is_task_run = |run: &crate::store::Run| {
        run.user_message_id
            .as_deref()
            .and_then(|message_id| thread.messages.iter().find(|m| m.id == message_id))
            .is_some_and(|message| message.scheduled_task_id.as_deref() == Some(task_id))
    };
    let mut queued = None;
    for run in &thread.runs {
        if run.status == "queued" && is_task_run(run) {
            if run.queue_held {
                return Some(UnfinishedOccurrence::Held);
            }
            queued.get_or_insert_with(|| run.wire_id());
        }
    }
    if let Some(run_id) = queued {
        return Some(UnfinishedOccurrence::Queued(run_id));
    }
    if fresh_session {
        if let Some(provider_thread) = thread.provider.thread.as_ref() {
            let awaiting_run_ids: std::collections::HashSet<uuid::Uuid> = provider_thread
                .background_tasks
                .iter()
                .filter(|(bg, _)| {
                    bg["awaited"] == true
                        || matches!(bg["kind"].as_str(), Some("subagent" | "background_task"))
                })
                .map(|(_, run_id)| *run_id)
                .collect();
            if !awaiting_run_ids.is_empty()
                && thread
                    .runs
                    .iter()
                    .any(|run| awaiting_run_ids.contains(&run.id) && is_task_run(run))
            {
                return Some(UnfinishedOccurrence::Awaiting);
            }
        }
    }
    None
}

/// Runs an explicit task immediately. The caller has already applied its
/// access checks. It returns the current public task after the dispatch was
/// accepted or recorded as failed.
pub(crate) async fn run_now(state: Arc<AppState>, id: &str) -> Result<Value, Value> {
    let now_ms = platform::now_ms();
    let now = auth_service::iso(now_ms);
    let task = {
        let database = state.scheduled_database.lock().await;
        database
            .claim_manual(id, &now)
            .map_err(|_| json!({"message":"Could not run scheduled task."}))?
            .ok_or_else(|| json!({"message":"Schedule task is already running."}))?
    };
    let ran_on = dispatch_claimed(state.clone(), task, now_ms, false).await;
    let task = state
        .scheduled_database
        .lock()
        .await
        .get(id)
        .map_err(|_| json!({"message":"Could not read schedule task."}))?
        .ok_or_else(|| json!({"message":"Schedule task not found."}))?;
    let mut public = crate::subscription::scheduled_public_task(&task);
    // The thread the run went to: a task with no bound thread starts a new
    // one each run, which the answer names as the reference's does.
    if let Some(thread_id) = ran_on {
        public["threadId"] = json!(thread_id);
    }
    Ok(public)
}

/// Accepts a webhook delivery and starts the task asynchronously. The HTTP
/// route has already authenticated the URL and signature before calling this.
pub(crate) async fn run_webhook(state: Arc<AppState>, id: &str) {
    let now_ms = platform::now_ms();
    let now = auth_service::iso(now_ms);
    let task = {
        let database = state.scheduled_database.lock().await;
        match database.claim_manual(id, &now) {
            Ok(task) => task,
            Err(error) => {
                tracing::warn!(%error, task_id = %id, "could not claim webhook task");
                return;
            }
        }
    };
    if let Some(task) = task {
        let _ = dispatch_claimed(state, task, now_ms, false).await;
    }
}

/// Runs a claimed task; the thread it ran on, when it ran (`runTask`'s
/// `threadId`). All scheduled-trigger eligibility checks (missed fixed-time
/// grace, unfinished occurrences, and gate scripts) run before claiming so
/// skipped runs never clear `pending_outcome_*` or overwrite `last_run_at`.
async fn dispatch_claimed(
    state: Arc<AppState>,
    task: Value,
    started_ms: i64,
    scheduled: bool,
) -> Option<String> {
    let id = task["id"].as_str().unwrap_or_default().to_owned();
    let started_at = task["lastRunAt"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| auth_service::iso(started_ms));

    let outcome = dispatch_to_thread(state.clone(), &task, &started_at).await;
    let completed_ms = platform::now_ms();
    // Only a refusal caused by a completed move stops retries on this machine.
    // A different error can race a move, and a move in progress can still fail.
    let (error, thread_id, message_id, departed) = match outcome {
        Ok((thread_id, message_id)) => (None, Some(thread_id), Some(message_id), None),
        Err(error) => {
            let cause = &error["cause"];
            let departed = task["threadId"].as_str().filter(|bound| {
                cause["name"] == "OrchestratorThreadMovedError"
                    && cause["state"] == "departed"
                    && cause["threadId"] == *bound
            });
            (Some(dispatch_error(&error)), None, None, departed)
        }
    };
    let queued =
        if let Some((thread_id, message_id)) = thread_id.as_deref().zip(message_id.as_deref()) {
            state
                .store
                .read()
                .await
                .threads
                .get(thread_id)
                .is_some_and(|thread| {
                    thread.runs.iter().any(|run| {
                        run.status == "queued" && run.user_message_id.as_deref() == Some(message_id)
                    })
                })
        } else {
            false
        };
    let recorded = {
        let mut database = state.scheduled_database.lock().await;
        let result = database.complete(
            &id,
            crate::statev2::scheduled_tasks::Completion {
                started_at: &started_at,
                completed_at: &auth_service::iso(completed_ms),
                error: error.as_deref(),
                pending: thread_id.as_deref().zip(message_id.as_deref()),
                queued,
                departed,
            },
            |current| {
                let edited = !same_schedule(&task["schedule"], &current["schedule"])
                    || task["nextRunAt"] != current["nextRunAt"];
                next_run_after_run(current, started_ms, completed_ms, scheduled || edited)
            },
        );
        if let Err(error) = &result {
            tracing::warn!(%error, task_id = %id, "could not record scheduled task run");
        }
        let _ = state.scheduled_task_events.send(());
        result.unwrap_or(false)
    };
    if recorded {
        if let (Some(thread_id), Some(message_id)) = (thread_id.clone(), message_id) {
            tokio::spawn(record_provider_outcome(
                state, id, started_at, thread_id, message_id,
            ));
        }
    }
    thread_id
}

enum GateOutcome {
    Passed,
    Skipped,
    Error(String),
}

async fn check_gate(state: &Arc<AppState>, task: &Value, script: &str) -> GateOutcome {
    let thread_id = task["threadId"].as_str();
    let project_id = task["projectId"].as_str().unwrap_or_default();
    let (root, cwd) = {
        let store = state.store.read().await;
        let thread_info = if let Some(tid) = thread_id {
            match store.threads.get(tid) {
                Some(t) => Some((
                    t.project_id.clone(),
                    t.stored_row()["worktreePath"].as_str().map(str::to_owned),
                )),
                None => {
                    return GateOutcome::Error(
                        "Could not find the thread for the gate script.".into(),
                    )
                }
            }
        } else {
            None
        };
        let lookup_project_id = thread_info
            .as_ref()
            .map(|(pid, _)| pid.as_str())
            .unwrap_or(project_id);
        let root = store
            .projects
            .get(lookup_project_id)
            .map(|p| p.path.clone());
        let worktree_path = if let Some((_, wt)) = thread_info {
            wt
        } else if task["workspaceStrategy"]["type"] == "existing_worktree" {
            task["workspaceStrategy"]["worktreePath"]
                .as_str()
                .map(str::to_owned)
        } else {
            None
        };
        let cwd = worktree_path.or_else(|| root.clone());
        (root, cwd)
    };
    let Some(cwd) = cwd else {
        return GateOutcome::Error("Could not find the project folder for the gate script.".into());
    };
    let run_in = |folder: String| {
        let script = script.to_owned();
        async move {
            let mut cmd = if cfg!(windows) {
                let mut c = tokio::process::Command::new("cmd.exe");
                c.args(["/d", "/s", "/c", &script]);
                c
            } else {
                let mut c = tokio::process::Command::new("/bin/sh");
                c.args(["-c", &script]);
                c
            };
            cmd.current_dir(folder)
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .kill_on_drop(true);
            let mut child = match cmd.spawn() {
                Ok(child) => child,
                Err(err) => return Ok(Err(err)),
            };
            match tokio::time::timeout(std::time::Duration::from_secs(60), child.wait()).await {
                Ok(result) => Ok(result),
                Err(elapsed) => {
                    let _ = child.kill().await;
                    let _ = child.wait().await;
                    Err(elapsed)
                }
            }
        }
    };
    let res = match run_in(cwd.clone()).await {
        Ok(Err(_)) if thread_id.is_some() && root.as_deref().is_some_and(|r| r != cwd) => {
            run_in(root.expect("checked")).await
        }
        other => other,
    };
    match res {
        Err(_) => GateOutcome::Error("Gate script timed out after 60 seconds.".into()),
        Ok(Err(err)) => GateOutcome::Error(format!("Gate script could not run: {err}")),
        Ok(Ok(status)) if status.success() => GateOutcome::Passed,
        Ok(Ok(_)) => GateOutcome::Skipped,
    }
}

async fn dispatch_to_thread(
    state: Arc<AppState>,
    task: &Value,
    started_at: &str,
) -> Result<(String, String), Value> {
    let id = task["id"].as_str().unwrap_or_default();
    let command_id = task_command_id(id, started_at);
    let message_id = task_message_id(id, started_at);
    let project_id = task["projectId"].as_str().unwrap_or_default();
    let (project_path, active_thread) = {
        let store = state.store.read().await;
        let active_thread = task["threadId"].as_str().map(str::to_owned);
        let project_path = if active_thread.is_none() {
            Some(
                store
                    .projects
                    .get(project_id)
                    .map(|project| project.path.clone())
                    .ok_or_else(
                        || json!({"message":format!("Project {project_id} was not found.")}),
                    )?,
            )
        } else {
            None
        };
        (project_path, active_thread)
    };
    let thread_mode = task["threadMode"].as_str().unwrap_or("new_thread");
    let thread_id = if let Some(thread_id) = active_thread.as_ref() {
        thread_id.clone()
    } else {
        // A new thread of the task's project, named as the reference's id
        // allocator names one (`thread:project:<project>:<uuid>`).
        let thread_id = format!(
            "thread:project:{}:{}",
            crate::thread_projection::uri_component(task["projectId"].as_str().unwrap_or_default()),
            platform::uuid_v4()
        );
        let create = json!({
            "type":"thread.create", "commandId":command_id, "threadId":thread_id,
            "projectId":project_id, "title":task["title"],
            "modelSelection":task["modelSelection"], "runtimeMode":task["runtimeMode"],
            "interactionMode":task["interactionMode"], "branch":null,
            "worktreePath":workspace_path(task, project_path.as_deref()), "createdBy":task["createdBy"],
            "creationSource":task["creationSource"]
        });
        orchestration::dispatch_orchestration_command(state.clone(), create).await?;
        if thread_mode != "new_thread" {
            state
                .scheduled_database
                .lock()
                .await
                .bind_first_thread(task, &thread_id)
                .map_err(
                    |err| json!({"message":format!("Could not bind the scheduled thread: {err}")}),
                )?;
        }
        thread_id
    };
    // The orchestrator decides under its mutation lock whether to start now
    // or queue. Two simultaneous tasks can both have observed an idle thread.
    let mut dispatch = json!({
        "type":"message.dispatch", "commandId":format!("{command_id}:message"),
        "threadId":thread_id, "messageId":message_id, "text":task["prompt"],
        "attachments":[], "dispatchMode":{"type":"queue_after_active"},
        "createdBy":task["createdBy"], "creationSource":task["creationSource"],
        "scheduledTaskId":id
    });
    if active_thread.is_none() || thread_mode == "new_thread" {
        dispatch["modelSelection"] = task["modelSelection"].clone();
        dispatch["runtimeMode"] = task["runtimeMode"].clone();
        dispatch["interactionMode"] = task["interactionMode"].clone();
    } else if thread_mode == "fresh_session" {
        dispatch["freshContext"] = Value::Bool(true);
    }
    if thread_mode == "continue"
        && task["sendMode"] == "auto"
        && !task["prompt"]
            .as_str()
            .unwrap_or_default()
            .trim_start()
            .starts_with('/')
    {
        let running = state
            .store
            .read()
            .await
            .threads
            .get(&thread_id)
            .and_then(|thread| {
                thread
                    .runs
                    .iter()
                    .find(|run| run.status == "running")
                    .map(|run| run.wire_id())
            });
        if let Some(target) = running {
            // The target is only a hint until the command has the mutation lock.
            dispatch["dispatchMode"] = json!({"type":"steer_active","targetRunId":target});
        }
    }
    orchestration::dispatch_orchestration_command(state, dispatch).await?;
    Ok((thread_id, message_id))
}

fn unread_steer(thread: &crate::Thread, message_id: &str) -> bool {
    thread
        .messages
        .iter()
        .rev()
        .find(|message| message.id == message_id)
        .and_then(|message| message.steer.as_deref())
        .is_some_and(|steer| steer["status"] == "pending" || steer["untaken"] == true)
        && !thread.runs.iter().any(|run| {
            !run.cancelled_in_queue && run.user_message_id.as_deref() == Some(message_id)
        })
}

#[derive(Debug, PartialEq, Eq)]
enum Delivery {
    Active { queued: bool },
    Requeueing,
    Completed,
    Failed(String),
    Missing,
}

/// A steer shares the active turn until it is requeued as a separate run.
/// After a restart follow the continuation that owns the actual result.
fn delivery(state: &AppState, thread: &crate::Thread, message_id: &str) -> Delivery {
    if !thread.row["deletedAt"].is_null() {
        return Delivery::Missing;
    }
    let mut unread = false;
    let message = thread
        .messages
        .iter()
        .rev()
        .find(|message| message.id == message_id);
    let steer = message.and_then(|message| message.steer.as_deref());
    let direct = thread.runs.iter().rposition(|run| {
        (!run.cancelled_in_queue || steer.is_none())
            && run.user_message_id.as_deref() == Some(message_id)
    });
    let index = direct.or_else(|| {
        let steer = steer?;
        let target = steer["runId"].as_str()?;
        unread = steer["status"] == "pending" || steer["untaken"] == true;
        thread.runs.iter().rposition(|run| run.wire_id() == target)
    });
    let Some(index) = index else {
        return Delivery::Missing;
    };
    let mut run = &thread.runs[index];
    for next in &thread.runs[index + 1..] {
        if next.restart_continuation_of == Some(run.id) && !next.cancelled_in_queue {
            run = next;
        }
    }
    if run.resend_owed
        || ((run.owed_continuation().is_some()
            || run.restart_continuation_of.is_some() && run.status == "failed")
            && crate::runtime_recovery::any_run_continuation_pending(
                thread,
                &std::collections::HashSet::from([run.wire_id().as_str()]),
                &state.settings.internal().unwrap_or_default(),
                &auth_service::iso(platform::now_ms()),
            ))
    {
        return Delivery::Active { queued: false };
    }
    match run.status.as_str() {
        "completed" | "failed" if unread => Delivery::Requeueing,
        "completed" => Delivery::Completed,
        "failed" => {
            let reason = thread
                .provider
                .terminals
                .get(&run.id)
                .and_then(|end| end.failure.as_ref())
                .map(|failure| failure.message.as_str())
                .or(run.error.as_deref())
                .filter(|message| !message.trim().is_empty())
                .unwrap_or("The run failed.");
            Delivery::Failed(reason.to_owned())
        }
        "interrupted" => Delivery::Failed("The run was stopped.".into()),
        "cancelled" => Delivery::Failed("The run was cancelled.".into()),
        "rolled_back" => Delivery::Failed("The run was rolled back.".into()),
        status => Delivery::Active {
            queued: status == "queued",
        },
    }
}

async fn record_provider_outcome(
    state: Arc<AppState>,
    task_id: String,
    started_at: String,
    thread_id: String,
    message_id: String,
) {
    let mut changes = state.scheduled_task_events.subscribe();
    let mut signals = state.run_signals.subscribe();
    let mut last_queued = None;
    let mut requeueing = None;
    loop {
        if state.stopping.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        // An auto-steering task may send repeatedly into the same long turn.
        // Only its latest occurrence needs a watcher.
        let current = state
            .scheduled_database
            .lock()
            .await
            .is_pending(&task_id, &message_id);
        if matches!(current, Ok(false)) {
            return;
        }
        let delivery = state
            .store
            .read()
            .await
            .threads
            .get(&thread_id)
            .map(|thread| delivery(&state, thread, &message_id))
            .unwrap_or(Delivery::Missing);
        let result = {
            let mut database = state.scheduled_database.lock().await;
            match delivery {
                Delivery::Active { queued } => {
                    requeueing = None;
                    if last_queued != Some(queued) {
                        if let Ok(changed) = database.mark_queued(&task_id, &message_id, queued) {
                            last_queued = Some(queued);
                            if changed {
                                let _ = state.scheduled_task_events.send(());
                            }
                        }
                    }
                    None
                }
                Delivery::Requeueing
                    if requeueing
                        .get_or_insert_with(tokio::time::Instant::now)
                        .elapsed()
                        < STEER_REQUEUE_GRACE =>
                {
                    None
                }
                terminal => {
                    let outcome = match &terminal {
                        Delivery::Completed => Some(Ok(())),
                        Delivery::Failed(error) => Some(Err(error.as_str())),
                        Delivery::Requeueing => {
                            Some(Err("The turn ended without reading this prompt."))
                        }
                        Delivery::Missing => None,
                        Delivery::Active { .. } => unreachable!(),
                    };
                    Some(database.finish_outcome(
                        &task_id,
                        &started_at,
                        &message_id,
                        outcome,
                        HELD_OCCURRENCE_ERROR,
                    ))
                }
            }
        };
        match result {
            Some(Ok(changed)) => {
                if changed {
                    let _ = state.scheduled_task_events.send(());
                }
                return;
            }
            Some(Err(error)) => tracing::warn!(%error, %task_id, "could not settle scheduled task"),
            None => {}
        }
        // Run signals are cheap, unlike subscribing to full thread projections.
        // The timeout also sees changes from another server and failed turns.
        tokio::select! {
            _ = tokio::time::sleep(POLL_INTERVAL) => {},
            _ = changes.recv() => {},
            _ = signals.recv() => {},
        }
    }
}

/// Starts the process-owned scheduler. A change notification wakes it early,
/// while the one-second poll handles tasks written by the other server.
pub(crate) fn spawn(state: Arc<AppState>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut changes = state.scheduled_task_events.subscribe();
        let now_ms = platform::now_ms();
        match state
            .scheduled_database
            .lock()
            .await
            .recover_interrupted(now_ms)
        {
            Ok(0) => {}
            Ok(_) => {
                let _ = state.scheduled_task_events.send(());
            }
            Err(error) => tracing::warn!(%error, "could not recover scheduled tasks"),
        }
        let pending = {
            let database = state.scheduled_database.lock().await;
            database.pending_outcomes().unwrap_or_else(|error| {
                tracing::warn!(%error, "could not resume scheduled task outcome watches");
                Vec::new()
            })
        };
        for (task_id, started_at, thread_id, message_id) in pending {
            tokio::spawn(record_provider_outcome(
                state.clone(),
                task_id,
                started_at,
                thread_id,
                message_id,
            ));
        }
        let mut previous_zone = None;
        let mut dispatches = Dispatches::default();
        loop {
            if state.stopping.load(std::sync::atomic::Ordering::SeqCst) {
                break;
            }
            let zone = server_time_zone();
            let now_ms = platform::now_ms();
            if previous_zone != Some(zone) {
                match adjust_saved_slots(&state, now_ms, zone).await {
                    Ok(changed) => {
                        if changed || previous_zone.is_some() {
                            let _ = state.scheduled_task_events.send(());
                        }
                        previous_zone = Some(zone);
                    }
                    Err(error) => {
                        tracing::warn!(%error, "could not adjust scheduled task time zone")
                    }
                }
            }
            dispatches.run_due_at(&state, now_ms).await;
            tokio::select! {
                _ = tokio::time::sleep(POLL_INTERVAL) => {},
                _ = changes.recv() => {},
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn due_task(id: &str, project: &str, now: i64) -> Value {
        let at = auth_service::iso(now);
        json!({
            "id":id, "title":id, "prompt":"Test", "enabled":true, "schedule":{"type":"interval","everyMs":60_000},
            "projectId":project, "threadId":null, "threadMode":"new_thread", "workspaceStrategy":{"type":"root"},
            "modelSelection":{"instanceId":"codex","model":"fixture"}, "runtimeMode":"auto", "interactionMode":"default",
            "createdBy":"user", "creationSource":"web", "createdAt":at, "updatedAt":at, "nextRunAt":at,
            "lastRunAt":null, "lastRunStatus":"never", "lastRunError":null, "runCount":0
        })
    }

    async fn idle_thread(dir: &std::path::Path) -> Arc<AppState> {
        let state = AppState::new(dir, Vec::new()).await.unwrap();
        state
            .commit(crate::Event::ProjectCreated(crate::Project {
                id: "p".into(),
                name: "Test".into(),
                path: dir.to_string_lossy().into_owned(),
                created_at: crate::now(),
            }))
            .await
            .unwrap();
        orchestration::dispatch_orchestration_command(
            state.clone(),
            json!({"type":"thread.create","commandId":"create","threadId":"t","projectId":"p","title":"Test",
                "modelSelection":{"instanceId":"codex","model":"fixture"},"runtimeMode":"full-access",
                "interactionMode":"default","branch":null,"worktreePath":null,"createdBy":"user","creationSource":"web"}),
        )
        .await
        .unwrap();
        state
    }

    async fn busy_thread(dir: &std::path::Path) -> Arc<AppState> {
        let state = idle_thread(dir).await;
        // An active, deferred run makes the thread busy without launching a provider.
        orchestration::dispatch_orchestration_command(
            state.clone(),
            json!({"type":"message.dispatch","commandId":"prepare","threadId":"t","messageId":"initial",
                "text":"Prepare","attachments":[],"createdBy":"user","creationSource":"web","dispatchMode":{"type":"defer_start"}}),
        )
        .await
        .unwrap();
        state
    }

    #[tokio::test]
    async fn restart_delivers_exactly_one_message_across_the_dispatch_boundary() {
        for accepted in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let state = busy_thread(dir.path()).await;
            let now = platform::now_ms();
            let started = auth_service::iso(now - 1_000);
            let mut task = due_task("once", "p", now - 2_000);
            task["schedule"] = json!({"type":"once","runAt":task["nextRunAt"]});
            task["threadId"] = json!("t");
            task["threadMode"] = json!("continue");
            let claimed = {
                let mut db = state.scheduled_database.lock().await;
                db.save(&task).unwrap();
                db.claim_due("once", &started).unwrap().unwrap()
            };
            if accepted {
                // Use the real orchestrator, but simulate a crash before complete().
                dispatch_to_thread(state.clone(), &claimed, &started)
                    .await
                    .unwrap();
            }
            {
                let mut db =
                    crate::statev2::scheduled_tasks::Database::open(dir.path(), None).unwrap();
                assert_eq!(db.recover_interrupted(now).unwrap(), 1);
                assert_eq!(db.recover_interrupted(now).unwrap(), 0);
                let recovered = db.get("once").unwrap().unwrap();
                assert_eq!(recovered["runCount"], i64::from(accepted));
                assert_eq!(recovered["nextRunAt"].is_null(), accepted);
            }
            for _ in 0..2 {
                run_one_due(&state, "once", now, std::time::Instant::now())
                    .await
                    .unwrap();
            }
            let completed = state
                .scheduled_database
                .lock()
                .await
                .get("once")
                .unwrap()
                .unwrap();
            assert_eq!(completed["runCount"], 1);
            assert!(completed["nextRunAt"].is_null());
            let store = state.store.read().await;
            let runs = &store.threads["t"].runs;
            assert_eq!(runs.len(), 2);
            assert_eq!(runs[1].status, "queued");
            assert_eq!(
                runs[1].user_message_id.as_deref(),
                Some(task_message_id("once", completed["lastRunAt"].as_str().unwrap()).as_str())
            );
        }
    }

    #[test]
    fn restart_retries_only_an_unacknowledged_fixed_slot_still_in_grace() {
        let base = parse_iso("2026-09-08T00:00:00.000Z").unwrap();
        let mut task = due_task("fixed", "p", base);
        task["schedule"] = json!({"type":"fixed_time","timeOfDay":"09:00"});
        let today = next_run_at(&task["schedule"], base).unwrap();
        let slot = parse_iso(&today).unwrap();
        let tomorrow = next_run_at(&task["schedule"], slot).unwrap();
        task["nextRunAt"] = json!(today);
        let started = slot + 1_000;
        for now in [slot - 2_000, slot + MISSED_FIXED_TIME_GRACE_MS] {
            assert_eq!(
                recovery_slot(&task, started, now, None),
                (Some(today.clone()), true)
            );
            for receipt in ["id:scheduled", "id:manual", "id:message"] {
                assert_eq!(
                    recovery_slot(&task, started, now, Some(receipt)),
                    (Some(tomorrow.clone()), false)
                );
            }
        }
        assert_eq!(
            recovery_slot(&task, started, slot + MISSED_FIXED_TIME_GRACE_MS + 1, None),
            (Some(tomorrow.clone()), false)
        );
        // Neither a manual run nor an edit can re-fire a completed slot.
        task["nextRunAt"] = json!(tomorrow);
        for start in [slot - 1_000, slot + 1_000] {
            assert_eq!(
                recovery_slot(&task, start, slot + 60_000, None),
                (Some(tomorrow.clone()), false)
            );
        }
        // A slot from another zone on the same day is not tomorrow's slot.
        task["nextRunAt"] = json!(auth_service::iso(slot + 3_600_000));
        assert_eq!(
            recovery_slot(&task, slot - 1_000, slot + 60_000, None),
            (Some(today), false)
        );
    }

    async fn queued_auto_task(dir: &std::path::Path, now: i64) -> (Arc<AppState>, String) {
        let state = busy_thread(dir).await;
        let mut task = due_task("auto", "p", now);
        task["threadId"] = json!("t");
        task["threadMode"] = json!("continue");
        task["sendMode"] = json!("auto");
        state.scheduled_database.lock().await.save(&task).unwrap();
        run_one_due(&state, "auto", now, std::time::Instant::now())
            .await
            .unwrap();
        let message_id = {
            let mut store = state.store.write().await;
            let thread = store.threads.get_mut("t").unwrap();
            assert_eq!(thread.runs[1].status, "queued");
            thread.runs[0].status = "running".into();
            let active = thread.runs[0].id;
            for event in [
                json!({"type":"provider_thread.updated","driver":"codex","nativeThreadId":"fixture","resumed":false}),
                json!({"type":"provider_turn.updated","nativeTurnId":"turn","status":"running"}),
            ] {
                thread.provider.apply(
                    active,
                    &serde_json::from_value(event).unwrap(),
                    crate::now(),
                );
            }
            thread.runs[1].user_message_id.clone().unwrap()
        };
        (state, message_id)
    }

    #[tokio::test]
    async fn an_auto_task_promotes_only_when_the_running_turn_can_safely_accept_it() {
        let dir = tempfile::tempdir().unwrap();
        let now = platform::now_ms();
        let (state, message_id) = queued_auto_task(dir.path(), now).await;
        state.store.write().await.threads.get_mut("t").unwrap().row["runtimeRequests"] =
            json!([{"status":"pending"}]);
        run_one_due(&state, "auto", now + 60_000, std::time::Instant::now())
            .await
            .unwrap();
        {
            let mut store = state.store.write().await;
            let thread = store.threads.get_mut("t").unwrap();
            assert_eq!(thread.runs[0].status, "running");
            assert_eq!(thread.runs[1].status, "queued");
            thread.row["runtimeRequests"] = json!([]);
        }
        run_one_due(&state, "auto", now + 120_000, std::time::Instant::now())
            .await
            .unwrap();
        let saved = state
            .scheduled_database
            .lock()
            .await
            .get("auto")
            .unwrap()
            .unwrap();
        assert_eq!(saved["runCount"], 1);
        assert_eq!(saved["nextRunAt"], auth_service::iso(now + 180_000));
        {
            let store = state.store.read().await;
            let thread = &store.threads["t"];
            assert_eq!(thread.runs.len(), 2);
            assert_eq!(thread.runs[0].status, "running");
            assert!(thread.runs[1].cancelled_in_queue);
            assert_eq!(thread.messages.len(), 2);
            let item = thread.projection()["turnItems"]
                .as_array()
                .unwrap()
                .iter()
                .find(|item| item["messageId"] == message_id)
                .unwrap()
                .clone();
            assert_eq!(item["runId"], thread.runs[0].wire_id());
            assert_eq!(item["inputIntent"], "promoted_queued_to_steer");
            assert_eq!(item["scheduledTaskId"], "auto");
            // The fixture has no live CLI. A refused steer remains unread,
            // ready for the existing follow-up handler to requeue once.
            assert!(unread_steer(thread, &message_id));
            assert_eq!(
                delivery(&state, thread, &message_id),
                Delivery::Active { queued: false }
            );
        }
        assert_eq!(
            unfinished_occurrence(&state, &saved).await,
            Some(UnfinishedOccurrence::Awaiting)
        );
    }

    #[tokio::test]
    async fn a_task_edit_while_promotion_waits_keeps_the_existing_message_queued() {
        for edit in ["delete", "pause", "rebind", "manual", "reschedule"] {
            let dir = tempfile::tempdir().unwrap();
            let now = platform::now_ms();
            let (state, message_id) = queued_auto_task(dir.path(), now).await;
            let blocked = state.project_mutation_lock.lock().await;
            let attempt = run_one_due(&state, "auto", now + 60_000, std::time::Instant::now());
            tokio::pin!(attempt);
            assert!(attempt.as_mut().now_or_never().is_none());
            {
                let mut tasks = state.scheduled_database.lock().await;
                let mut task = tasks.get("auto").unwrap().unwrap();
                match edit {
                    "delete" => tasks.delete("auto").unwrap(),
                    _ => {
                        // Keep the same millisecond to exercise the binding
                        // and mode checks independently of updatedAt.
                        match edit {
                            "pause" => task["enabled"] = json!(false),
                            "rebind" => task["threadId"] = json!("other"),
                            "manual" => task["sendMode"] = json!("queue"),
                            "reschedule" => {
                                task["schedule"]["everyMs"] = json!(120_000);
                                task["nextRunAt"] = json!(auth_service::iso(now + 180_000));
                            }
                            _ => unreachable!(),
                        }
                        tasks.save(&task).unwrap();
                    }
                }
            }
            drop(blocked);
            attempt.await.unwrap();
            let store = state.store.read().await;
            let thread = &store.threads["t"];
            assert_eq!(thread.runs[1].status, "queued", "{edit}");
            assert_eq!(thread.messages[1].id, message_id);
            assert!(thread.messages[1].steer.is_none(), "{edit}");
        }
    }

    #[tokio::test]
    async fn a_stale_scheduled_steer_waits_behind_the_replacement_run() {
        for status in ["completed", "failed"] {
            let dir = tempfile::tempdir().unwrap();
            let state = busy_thread(dir.path()).await;
            let first = state.store.read().await.threads["t"].runs[0].clone();
            state
                .commit(crate::Event::RunFinished {
                    run_id: first.id,
                    thread_id: "t".into(),
                    status: status.into(),
                    error: None,
                })
                .await
                .unwrap();
            orchestration::dispatch_orchestration_command(
                state.clone(),
                json!({"type":"message.dispatch","commandId":"replacement","threadId":"t","messageId":"replacement",
                    "text":"Prepare","attachments":[],"createdBy":"user","creationSource":"web","dispatchMode":{"type":"defer_start"}}),
            ).await.unwrap();
            orchestration::dispatch_orchestration_command(
                state.clone(),
                json!({"type":"message.dispatch","commandId":"auto","threadId":"t","messageId":"scheduled",
                    "text":"Scheduled","scheduledTaskId":"a","attachments":[],"createdBy":"user","creationSource":"web",
                    "dispatchMode":{"type":"steer_active","targetRunId":first.wire_id()}}),
            ).await.unwrap();
            let store = state.store.read().await;
            let runs = &store.threads["t"].runs;
            assert_eq!(runs.len(), 3);
            assert_eq!(runs[1].status, "preparing");
            assert_eq!(runs[2].status, "queued", "{status}");
        }
    }

    #[tokio::test]
    async fn a_provider_setup_failure_wakes_the_queued_task_exactly_once() {
        let dir = tempfile::tempdir().unwrap();
        let state = busy_thread(dir.path()).await;
        let now = platform::now_ms();
        let mut task = due_task("a", "p", now);
        task["threadId"] = json!("t");
        task["threadMode"] = json!("continue");
        state.scheduled_database.lock().await.save(&task).unwrap();
        run_one_due(&state, "a", now, std::time::Instant::now())
            .await
            .unwrap();
        // Pi must install its extension before spawning any CLI. An existing
        // directory at that path fails both launches deterministically.
        use crate::local_services::provider_turns::pi;
        std::fs::create_dir(state.paths.caches.join(pi::EXTENSION_FILE)).unwrap();
        let (first, queued) = {
            let mut store = state.store.write().await;
            let thread = store.threads.get_mut("t").unwrap();
            thread.row["modelSelection"]["instanceId"] = json!("pi");
            thread.row["providerInstanceId"] = json!("pi");
            assert_eq!(thread.runs[1].status, "queued");
            (thread.runs[0].wire_id(), thread.runs[1].id)
        };
        let mut events = state.events.subscribe();
        let mut changes = state.scheduled_task_events.subscribe();
        orchestration::dispatch_orchestration_command(
            state.clone(),
            json!({"type":"prepared-run.release","commandId":"release","threadId":"t","runId":first}),
        ).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let mut starts = 0;
            loop {
                match events.recv().await.unwrap().event {
                    crate::Event::RunStarted(run) if run.id == queued => starts += 1,
                    crate::Event::RunFinished { run_id, status, .. } if run_id == queued => {
                        assert_eq!(status, "failed");
                        assert_eq!(starts, 1);
                        break;
                    }
                    _ => {}
                }
            }
            loop {
                let row = state
                    .scheduled_database
                    .lock()
                    .await
                    .get("a")
                    .unwrap()
                    .unwrap();
                if row["lastRunInProgress"] != true {
                    assert_eq!(row["lastRunStatus"], "failed");
                    assert_eq!(row["runCount"], 1);
                    assert_ne!(row["lastRunQueued"], true);
                    break;
                }
                changes.recv().await.unwrap();
            }
        })
        .await
        .unwrap();
        let store = state.store.read().await;
        let runs = &store.threads["t"].runs;
        assert_eq!(runs.len(), 2);
        assert!(runs
            .iter()
            .all(|run| run.status == "failed" && run.error.is_some()));
    }

    #[tokio::test]
    async fn a_busy_thread_keeps_one_fresh_occurrence_and_recovers_after_failure() {
        let dir = tempfile::tempdir().unwrap();
        let state = busy_thread(dir.path()).await;
        let now = platform::now_ms();
        let mut task = due_task("a", "p", now);
        task["threadId"] = json!("t");
        task["threadMode"] = json!("fresh_session");
        state.scheduled_database.lock().await.save(&task).unwrap();
        run_one_due(&state, "a", now, std::time::Instant::now())
            .await
            .unwrap();
        let first = state
            .scheduled_database
            .lock()
            .await
            .get("a")
            .unwrap()
            .unwrap();
        assert_eq!(first["lastRunQueued"], true);
        assert_eq!(first["lastRunInProgress"], true);
        let next = parse_iso(first["nextRunAt"].as_str().unwrap()).unwrap();
        run_one_due(&state, "a", next, std::time::Instant::now())
            .await
            .unwrap();
        let skipped = state
            .scheduled_database
            .lock()
            .await
            .get("a")
            .unwrap()
            .unwrap();
        assert_eq!(skipped["lastRunAt"], first["lastRunAt"]);
        assert_eq!(skipped["runCount"], 1);
        assert_eq!(skipped["nextRunAt"], auth_service::iso(now + 120_000));
        let prior = {
            let store = state.store.read().await;
            let thread = &store.threads["t"];
            assert_eq!(thread.runs.len(), 2);
            assert!(orchestration::next_queued_run(thread).is_none());
            thread.runs[0].id
        };
        state
            .commit(crate::Event::RunFinished {
                run_id: prior,
                thread_id: "t".into(),
                status: "failed".into(),
                error: Some("Previous run failed".into()),
            })
            .await
            .unwrap();
        let queued = {
            let store = state.store.read().await;
            let run = orchestration::next_queued_run(&store.threads["t"]).unwrap();
            assert!(run.fresh_context);
            run.id
        };
        let mut changes = state.scheduled_task_events.subscribe();
        state
            .commit(crate::Event::RunFinished {
                run_id: queued,
                thread_id: "t".into(),
                status: "failed".into(),
                error: Some("Provider unavailable".into()),
            })
            .await
            .unwrap();
        let failed = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let current = state
                    .scheduled_database
                    .lock()
                    .await
                    .get("a")
                    .unwrap()
                    .unwrap();
                if current["lastRunInProgress"] != true {
                    break current;
                }
                changes.recv().await.unwrap();
            }
        })
        .await
        .unwrap();
        assert_eq!(failed["lastRunStatus"], "failed");
        assert_eq!(failed["lastRunError"], "Provider unavailable");
        assert_ne!(failed["lastRunQueued"], true);
        assert_eq!(failed["nextRunAt"], skipped["nextRunAt"]);
        assert_eq!(unfinished_occurrence(&state, &failed).await, None);
    }

    #[tokio::test]
    async fn unread_steers_wait_for_delivery_and_follow_the_requeued_run() {
        let dir = tempfile::tempdir().unwrap();
        let state = busy_thread(dir.path()).await;
        let now = platform::now_ms();
        let mut task = due_task("a", "p", now);
        task["threadId"] = json!("t");
        task["threadMode"] = json!("continue");
        task["sendMode"] = json!("auto");
        task["lastRunAt"] = json!(auth_service::iso(now));
        task["lastRunInProgress"] = json!(true);
        let message_id = task_message_id("a", &auth_service::iso(now));
        {
            let mut store = state.store.write().await;
            let thread = store.threads.get_mut("t").unwrap();
            thread.messages.push(crate::ConversationMessage {
                id: message_id.clone(),
                role: "user".into(),
                content: "Test".into(),
                created_at: crate::now(),
                scheduled_task_id: Some("a".into()),
                steer: Some(Box::new(
                    json!({"runId":thread.runs[0].wire_id(),"status":"pending"}),
                )),
                ..Default::default()
            });
        }
        assert_eq!(
            unfinished_occurrence(&state, &task).await,
            Some(UnfinishedOccurrence::Awaiting)
        );
        let mut store = state.store.write().await;
        let thread = store.threads.get_mut("t").unwrap();
        thread.runs[0].status = "completed".into();
        assert_eq!(delivery(&state, thread, &message_id), Delivery::Requeueing);
        let steer = thread
            .messages
            .last_mut()
            .unwrap()
            .steer
            .as_deref_mut()
            .unwrap();
        steer["status"] = json!("completed");
        assert_eq!(delivery(&state, thread, &message_id), Delivery::Completed);
        thread
            .messages
            .last_mut()
            .unwrap()
            .steer
            .as_deref_mut()
            .unwrap()["untaken"] = json!(true);
        assert_eq!(delivery(&state, thread, &message_id), Delivery::Requeueing);
        let mut retry = thread.runs[0].clone();
        retry.id = uuid::Uuid::new_v4();
        retry.user_message_id = Some(message_id.clone());
        retry.status = "queued".into();
        thread.runs.push(retry.clone());
        assert!(!unread_steer(thread, &message_id));
        assert_eq!(
            delivery(&state, thread, &message_id),
            Delivery::Active { queued: true }
        );
        thread.runs[1].status = "cancelled".into();
        let mut continuation = retry;
        continuation.restart_continuation_of = Some(continuation.id);
        continuation.id = uuid::Uuid::new_v4();
        continuation.user_message_id = Some("restart".into());
        continuation.status = "completed".into();
        thread.runs.push(continuation);
        assert_eq!(delivery(&state, thread, &message_id), Delivery::Completed);
    }

    async fn handoff(state: &Arc<AppState>, expected: Option<&str>, phase: &str) {
        let mut destination = json!({
            "state":phase, "handoffId":"move", "environmentId":"env-remote", "label":"Work laptop"
        });
        if phase == "departed" {
            destination["threadId"] = json!("thread:import:remote");
        }
        orchestration::dispatch_orchestration_command(
            state.clone(),
            json!({
                "type":"thread.handoff.update", "commandId":platform::uuid_v4().to_string(),
                "threadId":"t", "expected":expected, "handoff":destination
            }),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn only_a_refusal_due_to_completed_handoff_disables_the_bound_task() {
        let dir = tempfile::tempdir().unwrap();
        let state = idle_thread(dir.path()).await;
        let now = platform::now_ms();
        let mut task = due_task("bound", "p", now);
        task["threadId"] = json!("t");
        task["threadMode"] = json!("continue");
        state.scheduled_database.lock().await.save(&task).unwrap();
        for (expected, phase, at, enabled, message) in [
            (
                None,
                "departing",
                now,
                true,
                "This thread is moving to Work laptop.",
            ),
            (
                Some("departing"),
                "departed",
                now + 60_000,
                false,
                "This thread moved to Work laptop. Continue it there.",
            ),
        ] {
            handoff(&state, expected, phase).await;
            run_one_due(&state, "bound", at, std::time::Instant::now())
                .await
                .unwrap();
            let stored = state
                .scheduled_database
                .lock()
                .await
                .get("bound")
                .unwrap()
                .unwrap();
            assert_eq!(stored["lastRunStatus"], "failed");
            assert_eq!(stored["lastRunError"], message);
            assert_eq!(stored["threadId"], "t");
            assert_eq!(stored["enabled"], enabled);
            assert_eq!(stored["nextRunAt"].is_string(), enabled);
        }
        assert!(state.store.read().await.threads["t"].runs.is_empty());
    }

    #[tokio::test]
    async fn a_claim_rejected_by_a_departed_thread_does_not_disable_a_new_binding() {
        let dir = tempfile::tempdir().unwrap();
        let state = idle_thread(dir.path()).await;
        let now = platform::now_ms();
        let mut task = due_task("bound", "p", now);
        task["threadId"] = json!("t");
        task["threadMode"] = json!("continue");
        let claimed = {
            let mut db = state.scheduled_database.lock().await;
            db.save(&task).unwrap();
            db.claim_manual("bound", &auth_service::iso(now))
                .unwrap()
                .unwrap()
        };
        handoff(&state, None, "departing").await;
        handoff(&state, Some("departing"), "departed").await;
        task["threadId"] = json!("replacement");
        state.scheduled_database.lock().await.save(&task).unwrap();
        dispatch_claimed(state.clone(), claimed, now, false).await;
        let saved = state
            .scheduled_database
            .lock()
            .await
            .get("bound")
            .unwrap()
            .unwrap();
        assert_eq!(saved["lastRunStatus"], "failed");
        assert_eq!(
            saved["lastRunError"],
            "This thread moved to Work laptop. Continue it there."
        );
        assert_eq!(saved["threadId"], "replacement");
        assert_eq!(saved["enabled"], true);
        assert!(saved["nextRunAt"].is_string());
    }

    #[tokio::test]
    async fn an_unrelated_failure_does_not_disable_a_task_even_after_a_move() {
        let dir = tempfile::tempdir().unwrap();
        let state = idle_thread(dir.path()).await;
        let mut task = due_task("bound", "p", platform::now_ms());
        task["threadId"] = json!("t");
        task["threadMode"] = json!("continue");
        state.scheduled_database.lock().await.save(&task).unwrap();
        handoff(&state, None, "departing").await;
        handoff(&state, Some("departing"), "departed").await;
        // Dispatch fails during policy resolution, before checking the handoff.
        state.store.write().await.projects.remove("p");
        let result = run_now(state, "bound").await.unwrap();
        assert_eq!(result["lastRunStatus"], "failed");
        assert_eq!(result["lastRunError"], "Project not found.");
        assert_eq!(result["enabled"], true);
        assert!(result["nextRunAt"].is_string());
    }

    #[tokio::test]
    async fn a_blocked_dispatch_does_not_block_peers_or_later_polls() {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(dir.path(), Vec::new()).await.unwrap();
        state
            .commit(crate::Event::ProjectCreated(crate::Project {
                id: "p".into(),
                name: "Test".into(),
                path: dir.path().to_string_lossy().into_owned(),
                created_at: crate::now(),
            }))
            .await
            .unwrap();
        let now = platform::now_ms();
        let mut jobs = Dispatches::default();
        // Block thread.create. The other tasks fail independently before they
        // need that lock, so the test never launches a provider or a shell.
        let _blocked = state.project_mutation_lock.lock().await;
        let mut changes = state.scheduled_task_events.subscribe();
        state
            .scheduled_database
            .lock()
            .await
            .save(&due_task("a", "p", now))
            .unwrap();
        for other in ["b", "c"] {
            state
                .scheduled_database
                .lock()
                .await
                .save(&due_task(other, "missing", now))
                .unwrap();
            jobs.run_due_at(&state, now).await;
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    changes.recv().await.unwrap();
                    let database = state.scheduled_database.lock().await;
                    if database.get("a").unwrap().unwrap()["lastRunStatus"] == "running"
                        && database.get(other).unwrap().unwrap()["lastRunStatus"] == "failed"
                    {
                        break;
                    }
                }
            })
            .await
            .unwrap();
            assert_eq!(
                state
                    .scheduled_database
                    .lock()
                    .await
                    .get(other)
                    .unwrap()
                    .unwrap()["runCount"],
                1
            );
        }
        jobs.run_due_at(&state, now).await;
        assert_eq!(jobs.running.len(), 1);
        let blocked = jobs.running.remove("a").unwrap();
        blocked.abort();
        assert!(blocked.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn a_second_poll_does_not_repeat_a_gate_or_fire_after_a_pause() {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(dir.path(), Vec::new()).await.unwrap();
        let now = platform::now_ms();
        let mut task = due_task("a", "p", now);
        task["threadId"] = json!("bound");
        task["threadMode"] = json!("continue");
        state.scheduled_database.lock().await.save(&task).unwrap();
        let mut jobs = Dispatches::default();
        // Hold the eligibility read so the task stays due during another poll.
        let store = state.store.write().await;
        jobs.run_due_at(&state, now).await;
        let worker = jobs.running["a"].id();
        tokio::task::yield_now().await;
        jobs.run_due_at(&state, now).await;
        assert_eq!(worker, jobs.running["a"].id());
        task["enabled"] = json!(false);
        task["nextRunAt"] = Value::Null;
        state.scheduled_database.lock().await.save(&task).unwrap();
        drop(store);
        jobs.running.remove("a").unwrap().await.unwrap();
        let row = state
            .scheduled_database
            .lock()
            .await
            .get("a")
            .unwrap()
            .unwrap();
        assert_eq!(row["lastRunStatus"], "never");
        assert!(row["nextRunAt"].is_null());
    }

    #[test]
    fn scheduled_intervals_skip_elapsed_slots_without_drifting() {
        let due = parse_iso("2026-01-01T00:00Z").unwrap();
        let task = due_task("interval", "p", due);
        let schedule = &task["schedule"];
        for (elapsed, next) in [
            (-1, 0),
            (0, 60_000),
            (1_234, 60_000),
            (60_000, 120_000),
            (602_000, 660_000),
        ] {
            assert_eq!(
                next_slot(schedule, due + elapsed, Some(due)),
                Some(auth_service::iso(due + next))
            );
        }
        // Manual runs reset the interval. A schedule edited in flight keeps
        // the new slot, including when the clock moves back during dispatch.
        assert_eq!(
            next_run_after_run(&task, due, due + 5_000, false),
            Some(auth_service::iso(due + 65_000))
        );
        assert_eq!(
            next_run_after_run(&task, due + 1_000, due - 1_000, true),
            Some(auth_service::iso(due + 60_000))
        );
        assert_eq!(
            next_run_at(&json!({"type":"interval","everyMs":i64::MAX}), due),
            None
        );
    }

    #[test]
    fn equivalent_schedule_edits_preserve_the_pending_occurrence() {
        assert!(same_schedule(
            &json!({"type":"once","runAt":"2400-01-01T12:00+09:00"}),
            &json!({"type":"once","runAt":"2400-01-01T03:00:00.000Z"}),
        ));
        assert!(same_schedule(
            &json!({"type":"fixed_time","timeOfDay":"8:30","weekdays":[2,1,1]}),
            &json!({"type":"fixed_time","timeOfDay":"08:30","weekdays":[1,2]}),
        ));
        assert!(same_schedule(
            &json!({"type":"fixed_time","timeOfDay":"08:30"}),
            &json!({"type":"fixed_time","timeOfDay":"08:30","weekdays":[0,1,2,3,4,5,6]}),
        ));
        assert!(!same_schedule(
            &json!({"type":"interval","everyMs":60_000}),
            &json!({"type":"interval","everyMs":120_000}),
        ));
        assert!(normalized_once("2027-02-29T03:00Z").is_none());
    }

    #[test]
    fn next_occurrence_supports_intervals_once_and_fixed_times() {
        let now = parse_iso("2026-11-22T10:00:00.000Z").unwrap();
        assert_eq!(
            next_run_at(&json!({"type":"interval","everyMs":60_000}), now),
            Some("2026-11-22T10:01:00.000Z".into())
        );
        assert_eq!(
            next_run_at(
                &json!({"type":"once","runAt":"2026-11-22T09:00:00.000Z"}),
                now,
            ),
            None
        );
        assert_eq!(
            fixed_time_next(
                &json!({"type":"fixed_time","timeOfDay":"10:30","weekdays":[0,1,2,3,4,5,6]}),
                now,
                chrono_tz::UTC,
            ),
            Some("2026-11-22T10:30:00.000Z".into())
        );
    }

    #[test]
    fn fixed_times_follow_local_weekdays_and_dst_transitions() {
        for (zone, time, days, from, expected) in [
            // Monday in Tokyo begins while it is still Sunday in UTC.
            (
                "Asia/Tokyo",
                "07:30",
                vec![1],
                "2026-12-13T22:00:00Z",
                "2026-12-13T22:30:00.000Z",
            ),
            // A missing 23:30 on Saturday must not hide the Saturday morning run.
            (
                "America/Nuuk",
                "09:00",
                vec![6],
                "2026-03-28T01:30:00Z",
                "2026-03-28T11:00:00.000Z",
            ),
            // The missing 02:30 advances to 03:30. Empty weekdays mean daily.
            (
                "America/New_York",
                "02:30",
                vec![],
                "2026-03-08T06:55:00Z",
                "2026-03-08T07:30:00.000Z",
            ),
            // The gap on Lord Howe is only half an hour.
            (
                "Australia/Lord_Howe",
                "02:15",
                vec![0],
                "2026-10-03T15:20:00Z",
                "2026-10-03T15:45:00.000Z",
            ),
            (
                "America/New_York",
                "01:30",
                vec![0],
                "2026-11-01T05:00:00Z",
                "2026-11-01T05:30:00.000Z",
            ),
            (
                "America/New_York",
                "01:30",
                vec![0],
                "2026-11-01T05:30:00Z",
                "2026-11-08T06:30:00.000Z",
            ),
            (
                "America/New_York",
                "01:30",
                vec![0],
                "2026-11-01T06:00:00Z",
                "2026-11-08T06:30:00.000Z",
            ),
        ] {
            let schedule = json!({"type":"fixed_time","timeOfDay":time,"weekdays":days});
            assert_eq!(
                fixed_time_next(&schedule, parse_iso(from).unwrap(), zone.parse().unwrap())
                    .as_deref(),
                Some(expected),
                "{zone} at {time} after {from}",
            );
        }
    }

    #[test]
    fn rezone_only_the_nearest_still_future_fixed_slot() {
        let mut task = json!({
            "enabled":true, "schedule":{"type":"fixed_time","timeOfDay":"07:30","weekdays":[1]},
            "nextRunAt":"2026-12-14T07:30:00.000Z"
        });
        let zone = chrono_tz::Asia::Tokyo;
        let before = parse_iso("2026-12-13T21:00:00Z").unwrap();
        assert_eq!(
            rezoned_slot(&task, before, zone).as_deref(),
            Some("2026-12-13T22:30:00.000Z")
        );
        let after = parse_iso("2026-12-13T23:00:00Z").unwrap();
        assert_eq!(rezoned_slot(&task, after, zone), None);
        task["nextRunAt"] = json!("2026-12-14T15:30:00.000Z");
        assert_eq!(rezoned_slot(&task, before, zone), None);
        task["nextRunAt"] = json!("2026-12-13T22:30:00.000Z");
        assert_eq!(rezoned_slot(&task, before, zone), None);
    }

    #[test]
    fn one_time_run_uses_its_start_when_computing_next_run() {
        let started = parse_iso("2026-11-22T10:00:00.000Z").unwrap();
        let completed = parse_iso("2026-11-22T10:01:00.000Z").unwrap();
        let task = json!({
            "enabled": true,
            "schedule": {"type":"once","runAt":"2026-11-22T10:00:30.000Z"}
        });
        assert_eq!(
            next_run_after_run(&task, started, completed, false),
            Some("2026-11-22T10:00:30.000Z".into())
        );
    }

    #[test]
    fn current_fixed_time_slot_recovers_in_grace_slot_after_missed_earlier_day() {
        let schedule = json!({
            "type": "fixed_time",
            "timeOfDay": "09:00",
            "weekdays": [0, 1, 2, 3, 4, 5, 6]
        });
        // Tuesday 09:05 UTC is within the 10-minute grace window for Tuesday 09:00 UTC.
        let tuesday_0905 = parse_iso("2026-11-24T09:05:00.000Z").unwrap();
        let tuesday_0900 = parse_iso("2026-11-24T09:00:00.000Z").unwrap();
        assert_eq!(
            current_fixed_time_slot(&schedule, tuesday_0905, chrono_tz::UTC),
            Some(tuesday_0900)
        );
        // Tuesday 09:15 UTC is past the 10-minute grace window.
        let tuesday_0915 = parse_iso("2026-11-24T09:15:00.000Z").unwrap();
        assert_eq!(
            current_fixed_time_slot(&schedule, tuesday_0915, chrono_tz::UTC),
            None
        );
    }
}

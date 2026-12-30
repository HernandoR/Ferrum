use super::*;
use crate::orchestration::dispatch_orchestration_command;
use crate::workspace::provider::{ProviderEvent, TokenUsage, TurnStatus};
use crate::Event;
use tokio::sync::broadcast::Receiver;
use tokio::sync::{oneshot, Mutex};
use uuid::Uuid;

const NOW_MS: i128 = 1_792_400_400_000;
const MINUTE_MS: i128 = 60_000;
const THREAD: &str = "thread:idle";

fn at(offset_ms: i128) -> Value {
    json!(crate::auth_service::iso((NOW_MS + offset_ms) as i64))
}

/// An idle Claude thread whose run completed now, its last request
/// `used_tokens` large and its cache expiring `cache_expires_in_ms` from now.
fn projection(used_tokens: u64, cache_expires_in_ms: Option<i128>) -> Value {
    let mut usage = json!({"usedTokens": used_tokens, "updatedAt": at(0)});
    if let Some(offset) = cache_expires_in_ms {
        usage["promptCacheExpiresAt"] = at(offset);
    }
    json!({
        "thread": {
            "id": THREAD, "projectId": "project", "providerInstanceId": "claudeAgent",
            "activeProviderThreadId": "provider-thread",
            "modelSelection": {"instanceId":"claudeAgent","model":"claude-opus-5-5"},
            "lineage": {"rootThreadId": THREAD, "parentThreadId": null, "relationshipToParent": null},
            "archivedAt": null, "deletedAt": null, "settledAt": null, "settledOverride": null,
            "snoozedUntil": null,
        },
        "runs": [{
            "id": "run-1", "ordinal": 1, "status": "completed", "providerInstanceId": "claudeAgent",
            "providerThreadId": "provider-thread", "userMessageId": "message-1",
            "modelSelection": {"instanceId":"claudeAgent","model":"claude-opus-5-5"},
            "startedAt": at(-MINUTE_MS), "completedAt": at(0),
        }],
        "messages": [{"id": "message-1", "role": "user", "text": "Explain this code", "attachments": []}],
        "providerThreads": [{
            "id": "provider-thread", "driver": "claudeAgent", "providerInstanceId": "claudeAgent",
            "pendingBackgroundTasks": [],
        }],
        "providerTurns": [{"providerThreadId": "provider-thread", "tokenUsage": usage}],
        "runtimeRequests": [],
        "turnItems": [],
        "contextTransfers": [],
    })
}

#[test]
fn the_window_closes_two_minutes_before_the_cache_expires() {
    assert_eq!(
        window(&projection(250_000, Some(60 * MINUTE_MS)), NOW_MS),
        Some(Window {
            run_id: "run-1".into(),
            start_ms: NOW_MS + 58 * MINUTE_MS,
            end_ms: NOW_MS + 60 * MINUTE_MS,
            scheduled_task_id: None,
        })
    );
    // The latest usage counts, not an older and larger one.
    let mut older = projection(250_000, Some(60 * MINUTE_MS));
    older["providerTurns"].as_array_mut().unwrap().insert(
        0,
        json!({"providerThreadId": "provider-thread",
            "tokenUsage": {"usedTokens": 50_000, "updatedAt": at(-MINUTE_MS),
                "promptCacheExpiresAt": at(59 * MINUTE_MS)}}),
    );
    assert_eq!(
        window(&older, NOW_MS).map(|w| w.end_ms),
        Some(NOW_MS + 60 * MINUTE_MS)
    );
}

#[test]
fn the_window_skips_threads_that_should_not_compact() {
    let cache = Some(60 * MINUTE_MS);
    let skipped = |change: &dyn Fn(&mut Value)| {
        let mut records = projection(250_000, cache);
        change(&mut records);
        window(&records, NOW_MS).is_none()
    };
    assert!(window(&projection(199_999, cache), NOW_MS).is_none());
    assert!(window(&projection(250_000, None), NOW_MS).is_none());
    assert!(
        window(&projection(250_000, cache), NOW_MS + 60 * MINUTE_MS).is_none(),
        "the cache expired"
    );
    assert!(skipped(
        &|p| p["providerThreads"][0]["driver"] = json!("codex")
    ));
    assert!(skipped(
        &|p| p["thread"]["providerInstanceId"] = json!("codex")
    ));
    assert!(skipped(&|p| p["messages"][0]["text"] = json!(" /COMPACT ")));
    assert!(skipped(
        &|p| p["thread"]["modelSelection"]["model"] = json!("other")
    ));
    assert!(skipped(&|p| p["runs"][0]["modelSelection"] = Value::Null));
    assert!(skipped(&|p| p["runs"][0]["freshContext"] = json!(true)));
    assert!(skipped(
        &|p| p["thread"]["settledOverride"] = json!("active")
    ));
    assert!(skipped(&|p| p["runs"][0]
        ["restartCancelledBackgroundWork"] =
        json!([{"kind":"shell", "awaited": true}])));
    assert!(skipped(&|p| p["runs"]
        .as_array_mut()
        .unwrap()
        .push(json!({"ordinal": 0, "status": "running"}))));
    assert!(skipped(&|p| p["thread"]["archivedAt"] = at(0)));
    assert!(skipped(
        &|p| p["thread"]["settledOverride"] = json!("settled")
    ));
    assert!(skipped(&|p| p["thread"]["snoozedUntil"] = at(MINUTE_MS)));
    assert!(!skipped(&|p| p["thread"]["snoozedUntil"] = at(-MINUTE_MS)));
    assert!(skipped(
        &|p| p["thread"]["lineage"]["sideChat"] = json!(true)
    ));
    assert!(skipped(&|p| p["thread"]["lineage"]
        ["relationshipToParent"] =
        json!("subagent")));
    assert!(skipped(
        &|p| p["runtimeRequests"] = json!([{"status": "pending"}])
    ));
    assert!(skipped(
        &|p| p["contextTransfers"] = json!([{"type": "merge_back",
        "targetThreadId": THREAD, "status": "pending"}])
    ));
    assert!(skipped(&|p| p["providerThreads"][0]
        ["pendingBackgroundTasks"] =
        json!([{"taskId": "bg-1", "kind": "command"}])));
    assert!(skipped(
        &|p| p["turnItems"] = json!([{"type": "command_execution",
        "status": "running", "runId": "run-1"}])
    ));
    // A delegated child reports as its own message, and a persistent tool
    // is no background work.
    assert!(!skipped(&|p| p["turnItems"] = json!([
        {"type": "subagent", "status": "running", "origin": "app_owned", "runId": "run-1"},
        {"type": "dynamic_tool", "status": "running", "input": {"persistent": true}},
    ])));
    // A run whose provider thread is no longer the thread's active one.
    assert!(skipped(
        &|p| p["thread"]["activeProviderThreadId"] = json!("other")
    ));
}

#[test]
fn the_window_follows_the_latest_run_that_started() {
    let cache = Some(60 * MINUTE_MS);
    let mut steered = projection(250_000, cache);
    // A queued message removed before it started leaves a cancelled run.
    steered["runs"].as_array_mut().unwrap().push(json!({
        "id": "run-2", "ordinal": 2, "status": "cancelled", "startedAt": null,
        "userMessageId": "message-2"}));
    assert_eq!(
        window(&steered, NOW_MS).map(|w| w.run_id),
        Some("run-1".into())
    );
    // A turn Claude itself reported as cancelled did run, so it stays latest.
    steered["runs"][1]["startedAt"] = at(0);
    assert!(window(&steered, NOW_MS).is_none());
    let mut queued = projection(250_000, cache);
    queued["runs"].as_array_mut().unwrap().push(json!({
        "id": "run-2", "ordinal": 2, "status": "queued", "startedAt": null,
        "userMessageId": "message-2"}));
    assert!(window(&queued, NOW_MS).is_none());
}

#[test]
fn an_instance_override_wins_over_the_global_mode() {
    let settings = json!({
        "idleCompaction": "onReturn",
        "providerInstances": {
            "claudeWork": {"driver": "claudeAgent", "config": {"idleCompaction": "beforeCacheExpires"}},
            "claudeHome": {"driver": "claudeAgent", "config": {"idleCompaction": "default"}},
        },
    });
    assert_eq!(mode(&settings, "claudeWork"), "beforeCacheExpires");
    assert_eq!(mode(&settings, "claudeHome"), "onReturn");
    assert_eq!(mode(&settings, "claudeAgent"), "onReturn");
    // The legacy switch means compacting before the cache expires.
    assert_eq!(
        mode(&json!({"compactIdleThreads": true}), "claudeAgent"),
        "beforeCacheExpires"
    );
    assert_eq!(mode(&json!({}), "claudeAgent"), "onReturn");
}

#[test]
fn only_an_enabled_claude_instance_set_to_compact_before_expiry_compacts() {
    let thread = |instance: &str| json!({"providerInstanceId": instance, "projectId": "project"});
    let before = json!({"idleCompaction": "beforeCacheExpires"});
    assert!(compacts(&before, &thread("claudeAgent")));
    assert!(!compacts(&before, &thread("codex")));
    assert!(!compacts(
        &json!({"idleCompaction": "off"}),
        &thread("claudeAgent")
    ));
    let mut disabled = before.clone();
    disabled["projectSettingsOverrides"] =
        json!({"project": {"providerInstances": {"claudeAgent": {"enabled": false}}}});
    assert!(!compacts(&disabled, &thread("claudeAgent")));
    let custom = json!({"idleCompaction": "beforeCacheExpires",
        "providerInstances": {"work": {"driver": "claudeAgent"}, "fast": {"driver": "codex"}}});
    assert!(compacts(&custom, &thread("work")));
    assert!(!compacts(&custom, &thread("fast")));
}

/// A command host whose runs are recorded by the test, with the settings it
/// is given.
struct Host {
    control: crate::control_state::ControlState,
    settings: Value,
    lock: Mutex<()>,
    cancellations: Mutex<HashMap<Uuid, oneshot::Sender<()>>>,
    workspace: crate::workspace::RemoteWorkspace,
}

impl std::ops::Deref for Host {
    type Target = crate::control_state::ControlState;
    fn deref(&self) -> &Self::Target {
        &self.control
    }
}

impl CommandHost for Host {
    fn mutation_lock(&self) -> &Mutex<()> {
        &self.lock
    }
    fn policy_summary(&self) -> Option<&Value> {
        None
    }
    fn runtime_denial(&self, _: &str) -> Option<String> {
        None
    }
    fn provider_denial(&self, _: &str) -> Option<String> {
        None
    }
    fn effective_settings(&self) -> anyhow::Result<Value> {
        Ok(self.settings.clone())
    }
    fn workspace(&self) -> &dyn crate::workspace::Workspace {
        &self.workspace
    }
    fn cancellations(&self) -> &Mutex<HashMap<Uuid, oneshot::Sender<()>>> {
        &self.cancellations
    }
    fn launch_run(self: Arc<Self>, _: crate::Run, _: String, _: String, _: oneshot::Receiver<()>) {}
    fn close_guest_thread(&self, _: &str) -> Result<(), String> {
        Ok(())
    }
    fn resolve_guest_message(&self, _: &str, _: &str, _: &str) -> Result<(), String> {
        Ok(())
    }
}

async fn host(mode: &str) -> Arc<Host> {
    let documents = Arc::new(crate::persistence::MemoryStore::new());
    let dir = std::path::Path::new("/state");
    let auth = crate::auth_service::AuthService::with_bootstrap("secret")
        .open_in(documents.clone(), dir)
        .unwrap();
    let control = crate::control_state::ControlState::open(
        auth,
        documents,
        Box::new(crate::event_log::MemoryLog::default()),
        dir,
    )
    .unwrap();
    let host = Arc::new(Host {
        control,
        settings: json!({"idleCompaction": mode}),
        lock: Default::default(),
        cancellations: Default::default(),
        workspace: Default::default(),
    });
    host.commit(Event::ProjectCreated(crate::store::Project {
        id: "project".into(),
        name: "Project".into(),
        path: std::env::temp_dir().display().to_string(),
        created_at: 1,
    }))
    .await
    .unwrap();
    dispatch(
        &host,
        json!({"type": "thread.create", "commandId": "c:create", "threadId": THREAD,
            "projectId": "project", "title": "Idle",
            "modelSelection": {"instanceId": "claudeAgent", "model": "claude-opus-5-5"},
            "runtimeMode": "full-access", "interactionMode": "default", "branch": null,
            "worktreePath": null, "createdBy": "user", "creationSource": "web"}),
    )
    .await;
    host
}

async fn dispatch(host: &Arc<Host>, command: Value) {
    if let Err(error) = dispatch_orchestration_command(host.clone(), command.clone()).await {
        panic!("{} failed: {error}", command["type"]);
    }
}

/// Sends `text` and completes its run, whose request used 250K tokens and
/// wrote a cache expiring `cache_expires_in_ms` from now.
async fn complete_turn(host: &Arc<Host>, text: &str, cache_expires_in_ms: i64) {
    complete_turn_for(host, text, cache_expires_in_ms, None).await;
}

async fn complete_turn_for(
    host: &Arc<Host>,
    text: &str,
    cache_expires_in_ms: i64,
    task_id: Option<&str>,
) {
    let id = format!("message:{}", host.store_now().threads[THREAD].runs.len());
    let mut command = json!({
        "type": "message.dispatch", "commandId": format!("c:{id}"), "threadId": THREAD,
        "messageId": id, "text": text, "attachments": [],
        "createdBy": "user", "creationSource": "web",
        "dispatchMode": {"type": "start_immediately"}
    });
    if let Some(task_id) = task_id {
        command["scheduledTaskId"] = json!(task_id);
        command["dispatchMode"]["type"] = json!("queue_after_active");
    }
    dispatch(host, command).await;
    let run = host.store_now().threads[THREAD].runs.last().unwrap().id;
    let provider = |event| Event::RunProvider {
        visible_text: None,
        run_id: run,
        thread_id: THREAD.into(),
        event,
        position: None,
    };
    let now = crate::platform::now_ms();
    for event in [
        ProviderEvent::ProviderThread {
            driver: "claudeAgent".into(),
            native_thread_id: "claude-session".into(),
            resumed: false,
            model: None,
            opencode2: None,
            native_title: None,
            native_updated_at: None,
            context_usage: None,
            session_started: None,
        },
        ProviderEvent::ProviderTurn {
            native_turn_id: None,
            native_turn_ref: None,
            conversation_head: None,
            status: TurnStatus::Running,
            model: None,
            session: None,
            history_injected: false,
        },
        ProviderEvent::Usage {
            usage: TokenUsage {
                used_tokens: 250_000,
                input_tokens: 249_000,
                output_tokens: 1_000,
                prompt_cache_ttl_ms: Some(60 * 60_000),
                prompt_cache_expires_at: Some(crate::auth_service::iso(now + cache_expires_in_ms)),
                ..Default::default()
            },
        },
    ] {
        host.commit(provider(event)).await.unwrap();
    }
    host.commit(Event::RunFinished {
        run_id: run,
        thread_id: THREAD.into(),
        status: "completed".into(),
        error: None,
    })
    .await
    .unwrap();
}

/// Hands the scheduler the run signals committed since `signals` subscribed.
fn observe_signals(scheduler: &mut Scheduler<Host>, signals: &mut Receiver<RunSignal>) {
    while let Ok(signal) = signals.try_recv() {
        scheduler.observe(&signal);
    }
}

/// Lets the scheduled waits that are due run to their end.
async fn settle(scheduler: &mut Scheduler<Host>) {
    let wait = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while scheduler.tasks.join_next().await.is_some() {}
    });
    wait.await.expect("the due compactions finished");
}

fn messages(host: &Host) -> Vec<Value> {
    host.store_now().threads[THREAD].full_projection()["messages"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

#[tokio::test]
async fn a_run_completing_near_cache_expiry_sends_one_idle_compaction() {
    let host = host("beforeCacheExpires").await;
    let mut scheduler = Scheduler::new(host.clone());
    let mut signals = host.run_signals.subscribe();
    // The cache expires within the lead, so the compaction is due now.
    complete_turn(&host, "Explain this code", 60_000).await;
    let projection = host.store_now().threads[THREAD].full_projection();
    let run_id = projection["runs"][0]["id"].as_str().unwrap().to_owned();
    assert!(window(&projection, i128::from(crate::platform::now_ms())).is_some());
    observe_signals(&mut scheduler, &mut signals);
    // The same completion reported twice still compacts once.
    scheduler.observe(&RunSignal::Completed(THREAD.into()));
    settle(&mut scheduler).await;
    let sent = messages(&host);
    let compaction = sent.last().unwrap();
    assert_eq!(
        compaction["id"],
        format!("idle-compact:{THREAD}:{run_id}"),
        "{sent:?}"
    );
    assert_eq!(compaction["text"], "/compact");
    assert_eq!(compaction["idleCompaction"], "beforeCacheExpires");
    assert_eq!(compaction["createdBy"], "agent");
    assert_eq!(compaction["creationSource"], "server");
    assert!(crate::projection_shell::idle_compaction(compaction));
    let item = host.store_now().threads[THREAD].full_projection()["turnItems"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "user_message" && item["messageId"] == compaction["id"])
        .cloned()
        .unwrap();
    assert_eq!(item["idleCompaction"], "beforeCacheExpires");
    assert_eq!(sent.len(), 2);

    // The compaction's own completion never compacts again.
    let compaction_run = host.store_now().threads[THREAD].runs.last().unwrap().id;
    host.commit(Event::RunFinished {
        run_id: compaction_run,
        thread_id: THREAD.into(),
        status: "completed".into(),
        error: None,
    })
    .await
    .unwrap();
    observe_signals(&mut scheduler, &mut signals);
    settle(&mut scheduler).await;
    assert_eq!(messages(&host).len(), 2);
}

#[tokio::test]
async fn other_modes_leave_the_thread_for_the_user_to_return_to() {
    for mode in ["onReturn", "off"] {
        let host = host(mode).await;
        let mut scheduler = Scheduler::new(host.clone());
        let mut signals = host.run_signals.subscribe();
        complete_turn(&host, "Explain this code", 60_000).await;
        observe_signals(&mut scheduler, &mut signals);
        settle(&mut scheduler).await;
        assert_eq!(messages(&host).len(), 1, "{mode}");
    }
}

#[tokio::test]
async fn a_new_message_cancels_the_waiting_compaction() {
    let host = host("beforeCacheExpires").await;
    let mut scheduler = Scheduler::new(host.clone());
    let mut signals = host.run_signals.subscribe();
    complete_turn(&host, "Explain this code", 30 * 60_000).await;
    let now_ms = i128::from(crate::platform::now_ms());
    let due = due_window(&*host, THREAD, now_ms, true).await.unwrap();
    assert!(due.start_ms > now_ms, "opens in about 28 minutes");
    observe_signals(&mut scheduler, &mut signals);
    tokio::task::yield_now().await;
    let wait = scheduler.waiting[THREAD].clone();
    assert!(!wait.is_finished(), "waits for the window to open");
    dispatch(
        &host,
        json!({"type": "message.dispatch", "commandId": "c:next", "threadId": THREAD,
            "messageId": "message:next", "text": "And this?", "attachments": [],
            "createdBy": "user", "creationSource": "web",
            "dispatchMode": {"type": "start_immediately"}}),
    )
    .await;
    observe_signals(&mut scheduler, &mut signals);
    settle(&mut scheduler).await;
    assert!(wait.is_finished());
    assert!(!scheduler.waiting.contains_key(THREAD));
    assert!(messages(&host)
        .iter()
        .all(|message| message["text"] != "/compact"));
}

#[tokio::test]
async fn a_restart_schedules_the_threads_still_due() {
    let host = host("beforeCacheExpires").await;
    complete_turn(&host, "Explain this code", 60_000).await;
    // No event reached the scheduler: it starts after the run completed.
    let mut scheduler = Scheduler::new(host.clone());
    scheduler.rescan().await;
    settle(&mut scheduler).await;
    assert_eq!(messages(&host).last().unwrap()["text"], "/compact");
}

/// A subscriber to the committed events makes every commit work out its live
/// thread events (`ControlState::commit_locked`), and changed what live
/// clients receive and in which order. The scheduler listens to the run
/// signals instead.
#[tokio::test]
async fn the_scheduler_leaves_the_committed_events_unwatched() {
    let host = host("beforeCacheExpires").await;
    let scheduler = tokio::spawn(run(host.clone()));
    tokio::task::yield_now().await;
    assert_eq!(host.run_signals.receiver_count(), 1);
    assert_eq!(host.events.receiver_count(), 0);
    scheduler.abort();
}

fn scheduled(id: &str, next_run_at: Value) -> Value {
    json!({
        "id": id, "enabled": true, "threadId": THREAD, "threadMode": "continue",
        "schedule": {"type": "interval", "everyMs": 7_200_000},
        "lastRunStatus": "succeeded", "nextRunAt": next_run_at,
    })
}

#[test]
fn early_compaction_requires_every_continuation_to_miss_the_warm_cache() {
    let after = |tasks: &[Value]| scheduled_after_expiry(tasks, "mine", THREAD, NOW_MS);
    let mine = scheduled("mine", at(1));
    let late = scheduled("other", at(1));
    assert!(after(std::slice::from_ref(&mine)));
    assert!(!after(&[scheduled("mine", at(0))]));
    assert!(!after(&[scheduled("mine", at(-1))]));
    assert!(!after(&[mine.clone(), scheduled("other", at(0))]));
    let mut legacy = mine.clone();
    legacy.as_object_mut().unwrap().remove("threadMode");
    assert!(after(&[legacy]));
    let mut irrelevant = scheduled("other", at(-1));
    irrelevant["threadId"] = json!("elsewhere");
    assert!(after(&[mine.clone(), irrelevant]));
    for (key, value) in [
        ("enabled", json!(false)),
        ("threadId", json!("elsewhere")),
        ("threadMode", json!("fresh_session")),
        ("threadMode", json!("new_thread")),
        ("nextRunAt", Value::Null),
        ("nextRunAt", json!("invalid")),
        ("lastRunStatus", json!("running")),
    ] {
        let mut changed = mine.clone();
        changed[key] = value;
        assert!(!after(&[changed, late.clone()]), "{key}");
    }
    let mut once = scheduled("mine", Value::Null);
    once["schedule"] = json!({"type":"once"});
    assert!(!after(std::slice::from_ref(&once)));
    assert!(!after(&[]));
    assert!(after(&[once, late.clone()]));
    assert!(after(std::slice::from_ref(&late)));
    let mut hook = scheduled("mine", Value::Null);
    hook["schedule"] = json!({"type":"webhook"});
    assert!(!after(&[hook.clone(), late]));
    hook["id"] = json!("other");
    assert!(!after(&[mine, hook]));
}

fn run_in(minutes: i64) -> Value {
    json!(crate::auth_service::iso(
        crate::platform::now_ms() + minutes * 60_000
    ))
}

#[tokio::test]
async fn only_a_scheduled_continuation_can_compact_early_on_return() {
    for (mode, minutes, count) in [("onReturn", 120, 2), ("onReturn", 15, 1), ("off", 120, 1)] {
        let host = host(mode).await;
        let mut scheduler = Scheduler::new(host.clone());
        let mut signals = host.run_signals.subscribe();
        host.scheduled_task_upsert(scheduled("mine", run_in(minutes)))
            .await
            .unwrap();
        complete_turn_for(&host, "Run report", 30 * 60_000, Some("mine")).await;
        observe_signals(&mut scheduler, &mut signals);
        settle(&mut scheduler).await;
        let rows = messages(&host);
        assert_eq!(rows.len(), count, "{mode} {minutes} minutes: {rows:?}");
        if count == 2 {
            assert_eq!(rows[1]["text"], "/compact");
            assert_eq!(rows[1]["idleCompaction"], "beforeCacheExpires");
        }
    }
}

#[tokio::test]
async fn waits_for_the_scheduler_to_record_the_next_occurrence() {
    let host = host("onReturn").await;
    let mut scheduler = Scheduler::new(host.clone());
    let mut signals = host.run_signals.subscribe();
    let mut running = scheduled("mine", run_in(-1));
    running["lastRunStatus"] = json!("running");
    host.scheduled_task_upsert(running).await.unwrap();
    complete_turn_for(&host, "Run report", 30 * 60_000, Some("mine")).await;
    observe_signals(&mut scheduler, &mut signals);
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while host.scheduled_task_events.receiver_count() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the short run waits for its settled schedule");
    assert_eq!(messages(&host).len(), 1);
    host.scheduled_task_upsert(scheduled("mine", run_in(120)))
        .await
        .unwrap();
    settle(&mut scheduler).await;
    assert_eq!(messages(&host).len(), 2);
}

#[tokio::test]
async fn rechecks_the_schedule_and_checkpoint_at_dispatch() {
    let host = host("onReturn").await;
    host.scheduled_task_upsert(scheduled("mine", run_in(120)))
        .await
        .unwrap();
    complete_turn_for(&host, "Run report", 30 * 60_000, Some("mine")).await;
    let now = i128::from(crate::platform::now_ms());
    let due = due_window(&*host, THREAD, now, true).await.unwrap();
    let command = compaction_command(THREAD, &due.run_id);
    host.checkpoint_pending
        .lock()
        .unwrap()
        .insert(THREAD.into(), std::time::Instant::now());
    assert!(
        dispatch_orchestration_command(host.clone(), command.clone())
            .await
            .is_err()
    );
    host.checkpoint_pending.lock().unwrap().clear();
    host.scheduled_task_upsert(scheduled("other", run_in(5)))
        .await
        .unwrap();
    assert!(
        dispatch_orchestration_command(host.clone(), command.clone())
            .await
            .is_err()
    );
    assert_eq!(messages(&host).len(), 1);
    host.scheduled_task_delete("other").await.unwrap();
    dispatch(&host, command.clone()).await;
    dispatch(&host, command).await;
    assert_eq!(messages(&host).len(), 2, "one command per completed run");
}

#[tokio::test]
async fn stale_timer_cannot_wake_a_snoozed_thread_or_compact_a_newer_run() {
    let host = host("beforeCacheExpires").await;
    complete_turn(&host, "Earlier turn", 60_000).await;
    let due = due_window(&*host, THREAD, i128::from(crate::platform::now_ms()), true)
        .await
        .unwrap();
    complete_turn(&host, "Newer turn", 60_000).await;
    assert!(
        dispatch_orchestration_command(host.clone(), compaction_command(THREAD, &due.run_id))
            .await
            .is_err()
    );
    let due = due_window(&*host, THREAD, i128::from(crate::platform::now_ms()), true)
        .await
        .unwrap();
    dispatch(&host, json!({"type": "thread.snooze","threadId": THREAD, "commandId":"snooze", "snoozedUntil": run_in(10)})).await;
    assert!(
        dispatch_orchestration_command(host.clone(), compaction_command(THREAD, &due.run_id))
            .await
            .is_err()
    );
    assert_eq!(messages(&host).len(), 2);
    assert!(host.store_now().threads[THREAD].stored_row()["snoozedUntil"].is_string());
}

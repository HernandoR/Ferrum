use super::*;
use serde_json::json;

const RUN: &str = "6f1c1a52-8c4a-4d3e-9a0e-2b8f3c1d7e01";
const FIRST_RUN: &str = "0b6e8f7a-3c1d-4e2f-8a9b-1c2d3e4f5a6b";

fn thread(id: &str, extra: Value) -> Thread {
    let mut value = json!({
        "id": id, "project_id": "p1", "title": "One", "cwd": "/tmp",
        "status": "idle", "messages": [], "runs": [], "created_at": 1,
        "archived": false, "settled": false, "snoozed_until": null,
        "pinned": false, "unread": false, "tags": []
    });
    if let (Some(value), Value::Object(extra)) = (value.as_object_mut(), extra) {
        value.extend(extra);
    }
    serde_json::from_value(value).unwrap()
}

fn record(id: u64, event: Value) -> ServerEvent {
    serde_json::from_value(json!({"id": id, "at": 1_700_000_000_000u64 + id, "event": event}))
        .unwrap()
}

/// A thread with every kind of private state this server keeps.
fn rich_thread() -> Thread {
    let mut thread = thread(
        "t1",
        json!({
            "status": "cancelled",
            "unread": true,
            "tags": ["a"],
            "row": {
                "id": "t1", "title": "One", "projectId": "p1",
                "runExtras": {RUN: {"workspacePreparation": {"type": "root"}}},
                "subagents": [{"id": "subagent:1", "origin": "app_owned", "completionWake": "settled_only"}],
                "nativeTurnItems": [{"id": "turn-item:1", "text": "projection"}],
                "nodes": [{"id": "node:1"}]
            },
            "messages": [
                {"id": "m1", "role": "user", "content": "hi", "created_at": 1_700_000_000_000u64,
                 "steer": {"runId": RUN, "status": "completed"}},
                {"id": "m2", "role": "notification", "content": "continue", "created_at": 1_700_000_000_500u64,
                 "notification": {"source": {"kind": "system"}, "outcome": "updated"}}
            ],
            "runs": [{
                "id": RUN, "thread_id": "t1", "provider": "default", "status": "cancelled",
                "started_at": 1_700_000_000_000u64, "finished_at": 1_700_000_001_000u64, "error": null,
                "user_message_id": "m1", "driver": "codex",
                "restart_cut": {"trigger": "shutdown", "at": 1_700_000_001_000u64, "continuation": 1},
                "resend_owed": true, "resends": 2, "steering_restarts": 1,
                "model_selection": {"instanceId": "codex", "model": "gpt"}
            }],
            "checkpoints": [{"turn_count": 1, "tree": "abc", "cwd": "/tmp", "captured_at": 1_700_000_001_000u64, "ready": true}],
            "link_requests": [{"id": "card:1", "type": "secret_request"}],
            "context_transfers": [{"id": "transfer:1"}],
            "inherited_items": [{"position": 0, "item": {"id": "inherited"}}]
        }),
    );
    thread.provider.fresh_session = true;
    thread.provider.session_title = Some("One".into());
    thread.provider.session_title_run = Some(RUN.parse().unwrap());
    thread.provider.other_threads.push(ThreadRecord {
        stored_id: None,
        driver: "claudeAgent".into(),
        first_run: FIRST_RUN.parse().unwrap(),
        created_at: 1,
        updated_at: 2,
        native_id: Some("native".into()),
        status: "idle",
        conversation_head: None,
        background_tasks: Vec::new(),
        opencode2: None,
        native_title: None,
        attachment_budget: Some((10, 1)),
        delivered_instructions: None,
        native_updated_at: None,
        context_usage: None,
    });
    thread
}

#[test]
fn a_threads_private_state_is_laid_back_over_its_database_records() {
    let original = rich_thread();
    let state = ThreadState::json(&original).unwrap();
    // What `Thread::from_stored` gives: the database's row and none of the
    // private state.
    let mut restored = thread(
        "t1",
        json!({"row": {"id": "t1", "title": "One", "projectId": "p1"}}),
    );
    serde_json::from_str::<ThreadState>(&state)
        .unwrap()
        .install(&mut restored);

    let typed = |thread: &Thread| {
        let mut value = serde_json::to_value(thread).unwrap();
        for key in [
            "row",
            "inherited_items",
            "handoff_items",
            "context_handoffs",
        ] {
            value.as_object_mut().unwrap().remove(key);
        }
        value
    };
    assert_eq!(typed(&restored), typed(&original));
    // Row keys the database does not hold come back; projection records do not.
    assert_eq!(restored.row["runExtras"], original.row["runExtras"]);
    assert_eq!(restored.row["subagents"], original.row["subagents"]);
    assert!(restored.row.get("nativeTurnItems").is_none());
    assert!(restored.row.get("nodes").is_none());
    assert!(restored.inherited_items.is_empty());
    let provider = &restored.provider;
    assert!(provider.fresh_session);
    assert_eq!(provider.session_title.as_deref(), Some("One"));
    assert_eq!(
        provider.session_title_run,
        original.provider.session_title_run
    );
    assert_eq!(provider.other_threads.len(), 1);
    let other = &provider.other_threads[0];
    assert_eq!(
        (
            other.driver.as_str(),
            other.native_id.as_deref(),
            other.status
        ),
        ("claudeAgent", Some("native"), "idle")
    );
    // Once a turn opened the fresh session, a switch back resumes the
    // instance it left.
    restored.provider.fresh_session = false;
    assert_eq!(
        restored.provider.resume_for("claudeAgent").as_deref(),
        Some("native")
    );
}

#[test]
fn a_provider_turns_stream_moves_only_the_threads_sequence() {
    let mut store = Store::default();
    let mut recorder = Recorder::default();
    let created = record(
        1,
        json!({"type": "ThreadCreated", "data": serde_json::to_value(thread("t1", json!({}))).unwrap()}),
    );
    store.apply_record(&created);
    let item = record(
        2,
        json!({"type": "RunProvider", "data": {"run_id": RUN, "thread_id": "t1",
            "event": {"type": "turn_item.delta", "itemId": "i1", "delta": "text"}}}),
    );
    let steer = record(
        3,
        json!({"type": "RunProvider", "data": {"run_id": RUN, "thread_id": "t1",
            "event": {"type": "steer.updated", "messageId": "m1", "status": "completed"}}}),
    );
    let kinds = |updates: Vec<Update>| -> Vec<&'static str> {
        updates
            .into_iter()
            .map(|update| match update {
                Update::Thread {
                    change: ThreadChange::Sequence,
                    ..
                } => "sequence",
                Update::Thread {
                    change: ThreadChange::State(_),
                    ..
                } => "state",
                Update::Thread {
                    change: ThreadChange::Deleted,
                    ..
                } => "deleted",
                Update::Project { .. } => "project",
            })
            .collect()
    };
    // The first write of a thread in a process carries its state, whatever
    // the commit.
    store.apply_record(&item);
    assert_eq!(kinds(recorder.updates(&item, &store)), ["state"]);
    assert_eq!(kinds(recorder.updates(&item, &store)), ["sequence"]);
    store.apply_record(&steer);
    assert_eq!(kinds(recorder.updates(&steer, &store)), ["state"]);
    let deleted = record(
        4,
        json!({"type": "ThreadDeleted", "data": {"thread_id": "t1"}}),
    );
    store.apply_record(&deleted);
    assert_eq!(kinds(recorder.updates(&deleted, &store)), ["deleted"]);
}

/// A native subagent's progress patches its child thread's row with the
/// child's whole turn items, messages and nodes each time
/// (`native_subagents`). The private store keeps none of them, so it does
/// not grow with the child's length.
#[test]
fn a_subagents_progress_does_not_grow_the_private_store() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(FILE_NAME);
    let mut database = Database::open(&path).unwrap();
    let mut store = Store::default();
    let mut recorder = Recorder::default();
    let child = "thread:subagent:child";
    let created = record(
        1,
        json!({"type": "ThreadCreated", "data": serde_json::to_value(thread(child, json!({}))).unwrap()}),
    );
    store.apply_record(&created);
    database.write(&recorder.updates(&created, &store)).unwrap();
    let stored_bytes = |database: &Database| -> i64 {
        database
            .conn
            .query_row(
                "SELECT SUM(LENGTH(state_json)) FROM private_threads",
                [],
                |row| row.get(0),
            )
            .unwrap()
    };
    let mut items = Vec::new();
    let mut sizes = Vec::new();
    let mut patched = 0;
    for n in 1..=200u64 {
        items.push(json!({"id": format!("turn-item:{n}"), "ordinal": n, "type": "assistant_message", "text": "x".repeat(1000)}));
        let messages: Vec<Value> = items
            .iter()
            .map(|item| json!({"id": item["id"], "text": item["text"]}))
            .collect();
        let patch = record(
            n + 1,
            json!({"type": "ThreadPatched", "data": {"thread_id": child, "patch": {"row": {
                "nativeTurnItems": items, "nativeMessages": messages,
                "nodes": [{"id": "node:root", "status": "running"}],
                "updatedAt": format!("2026-01-01T00:00:{:02}.000Z", n % 60)
            }}}}),
        );
        patched += serde_json::to_string(&patch).unwrap().len();
        store.apply_record(&patch);
        database.write(&recorder.updates(&patch, &store)).unwrap();
        if n == 10 || n == 200 {
            sizes.push(stored_bytes(&database));
        }
    }
    // The patches themselves add up to tens of megabytes (the old journal
    // kept them all); the private state is the same size after 10 as after 200.
    assert!(patched > 20_000_000, "{patched}");
    assert_eq!(sizes[0], sizes[1]);
    assert!(sizes[1] < 2_000, "{sizes:?}");
}

#[test]
fn a_store_from_a_newer_build_is_refused_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(FILE_NAME);
    Database::open(&path).unwrap();
    Connection::open(&path)
        .unwrap()
        .execute_batch(&format!("PRAGMA user_version = {}", SCHEMA_VERSION + 1))
        .unwrap();
    let error = PrivateStore::open(dir.path()).err().unwrap().to_string();
    assert!(error.contains("newer"), "{error}");
}

#[test]
fn a_journal_is_renamed_to_a_free_name_and_never_overwritten() {
    let dir = tempfile::tempdir().unwrap();
    let store = PrivateStore::open(dir.path()).unwrap();
    std::fs::write(dir.path().join(MIGRATED_LOG), "first").unwrap();
    std::fs::write(dir.path().join(LEGACY_LOG), "second").unwrap();
    store.retire_legacy().unwrap();
    assert!(!dir.path().join(LEGACY_LOG).exists());
    assert_eq!(
        std::fs::read_to_string(dir.path().join(MIGRATED_LOG)).unwrap(),
        "first"
    );
    assert_eq!(
        std::fs::read_to_string(dir.path().join(format!("{MIGRATED_LOG}.1"))).unwrap(),
        "second"
    );
}

#[test]
fn a_failed_write_holds_the_threads_sequence_until_its_state_is_written_again() {
    let dir = tempfile::tempdir().unwrap();
    let lost = Lost::default();
    let mut drain = Drain {
        database: Database::open(&dir.path().join(FILE_NAME)).unwrap(),
        lost: lost.clone(),
        held: HashSet::new(),
    };
    let mut recorder = Recorder {
        written: HashSet::new(),
        lost,
    };
    let mut store = Store::default();
    let row = |drain: &Drain| -> (i64, String) {
        drain
            .database
            .conn
            .query_row(
                "SELECT sequence, state_json FROM private_threads WHERE thread_id = 't1'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap()
    };
    let mut commit = |drain: &mut Drain, record: ServerEvent| {
        store.apply_record(&record);
        let _ = drain.write(recorder.updates(&record, &store));
    };
    commit(
        &mut drain,
        record(
            1,
            json!({"type": "ThreadCreated", "data": serde_json::to_value(thread("t1", json!({}))).unwrap()}),
        ),
    );
    // The disk refuses the rename's write.
    drain
        .database
        .conn
        .execute_batch("PRAGMA query_only = 1")
        .unwrap();
    commit(
        &mut drain,
        record(
            2,
            json!({"type": "ThreadPatched", "data": {"thread_id": "t1", "patch": {"title": "Two"}}}),
        ),
    );
    drain
        .database
        .conn
        .execute_batch("PRAGMA query_only = 0")
        .unwrap();
    // A stream commit sent before the next commit saw the failure: the row
    // keeps the sequence of the state it holds.
    drain
        .write(vec![Update::Thread {
            id: "t1".into(),
            sequence: 3,
            change: ThreadChange::Sequence,
        }])
        .unwrap();
    let (sequence, state) = row(&drain);
    assert_eq!(sequence, 1);
    assert!(state.contains("\"title\":\"One\""), "{state}");
    // The thread's next commit, a stream commit too, writes its state again.
    commit(
        &mut drain,
        record(
            4,
            json!({"type": "RunProvider", "data": {"run_id": RUN, "thread_id": "t1",
            "event": {"type": "turn_item.delta", "itemId": "i1", "delta": "text"}}}),
        ),
    );
    let (sequence, state) = row(&drain);
    assert_eq!(sequence, 4);
    assert!(state.contains("\"title\":\"Two\""), "{state}");
}

#[test]
fn a_batch_keeps_each_threads_latest_sequence_and_state() {
    let update = |id: &str, sequence: u64, change: ThreadChange| Update::Thread {
        id: id.into(),
        sequence,
        change,
    };
    let mut queue = Queue::default();
    for update in [
        update("a", 1, ThreadChange::State("a1".into())),
        update("b", 2, ThreadChange::Sequence),
        update("a", 3, ThreadChange::Sequence),
        Update::Project {
            id: "p".into(),
            sequence: 4,
        },
        update("b", 5, ThreadChange::Deleted),
        update("a", 6, ThreadChange::Sequence),
    ] {
        queue.merge(update);
    }
    let summary: Vec<String> = queue
        .pending
        .values()
        .map(|update| match update {
            Update::Thread {
                id,
                sequence,
                change,
            } => format!("{id}:{sequence}:{change:?}"),
            Update::Project { id, sequence } => format!("{id}:{sequence}"),
        })
        .collect();
    assert_eq!(summary, ["a:6:State(\"a1\")", "b:5:Deleted", "p:4"]);
}

#[test]
fn a_row_behind_the_database_agrees_only_with_records_that_match_it() {
    let mut ours = rich_thread();
    ours.runs[0].status = "running".into();
    let state = ThreadState::json(&ours).unwrap();
    let agrees = |records: &Thread| {
        serde_json::from_str::<ThreadState>(&state)
            .unwrap()
            .agrees_with(records)
    };
    // What `Thread::from_stored` reads of the same thread: its records say
    // the running run is still starting.
    let mut records = ours.clone();
    records.runs[0].status = "starting".into();
    records.runs[0].restart_cut = None;
    records
        .messages
        .iter_mut()
        .for_each(|m| m.notification = None);
    assert!(agrees(&records));

    let mut ended = records.clone();
    ended.runs[0].status = "completed".into();
    assert!(!agrees(&ended), "a turn's end settled the run");
    let mut sent = records.clone();
    sent.messages.push(ConversationMessage {
        id: "m3".into(),
        ..records.messages[0].clone()
    });
    assert!(!agrees(&sent), "a message was sent");
    let mut renamed = records.clone();
    renamed.title = "Two".into();
    assert!(!agrees(&renamed), "the thread was renamed");
}

#[test]
fn a_native_thread_a_turns_end_broke_is_not_resumed_after_a_restart() {
    let mut store = Store::default();
    let mut recorder = Recorder::default();
    let created = record(
        1,
        json!({"type": "ThreadCreated", "data": serde_json::to_value(thread("t1", json!({}))).unwrap()}),
    );
    store.apply_record(&created);
    recorder.updates(&created, &store);
    let native = crate::provider_state::NativeThread {
        driver: "codex".into(),
        id: "native-1".into(),
    };
    store.threads.get_mut("t1").unwrap().provider.native_thread = Some(native.clone());
    let terminal = record(
        2,
        json!({"type": "RunProvider", "data": {"run_id": RUN, "thread_id": "t1",
            "event": {"type": "turn.terminal", "status": "failed",
                "threadDisposition": "broken", "driver": "codex"}}}),
    );
    store.apply_record(&terminal);
    assert!(store.threads["t1"].provider.native_thread.is_none());
    let state = match &recorder.updates(&terminal, &store)[..] {
        [Update::Thread {
            change: ThreadChange::State(state),
            ..
        }] => state.clone(),
        other => panic!("{other:?}"),
    };
    // The provider records still hold the native thread's strong reference.
    let mut restored = thread("t1", json!({}));
    restored.provider.native_thread = Some(native);
    serde_json::from_str::<ThreadState>(&state)
        .unwrap()
        .install(&mut restored);
    assert_eq!(restored.provider.resume_for("codex"), None);
}

fn created(id: &str) -> Vec<Update> {
    vec![Update::Thread {
        id: id.into(),
        sequence: 1,
        change: ThreadChange::State(ThreadState::json(&thread(id, json!({}))).unwrap()),
    }]
}

#[test]
fn a_flush_reports_a_write_that_failed_and_then_the_writes_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let database = Database::open(&dir.path().join(FILE_NAME)).unwrap();
    database
        .conn
        .execute_batch("PRAGMA query_only = 1")
        .unwrap();
    let mut log = PrivateLog {
        recorder: Recorder::default(),
        writer: Writer::spawn(database, Lost::default()).unwrap(),
    };
    log.writer.send(created("t1"));
    let error = (log.flush())().unwrap_err().to_string();
    assert!(error.contains("could not write"), "{error}");
    // Reported once: a flush with nothing failed since is fine.
    (log.flush())().unwrap();
}

#[test]
fn a_flush_reports_a_writer_that_stopped() {
    let dir = tempfile::tempdir().unwrap();
    let mut log = PrivateLog::open(&dir.path().join(FILE_NAME)).unwrap();
    // As a panic on the writer thread leaves it.
    let thread = log.writer.thread.take().unwrap();
    log.writer.shared.lock().closing = true;
    log.writer.shared.work.notify_one();
    thread.join().unwrap();
    assert!(log.writer.shared.lock().stopped);
    log.writer.send(created("t1"));
    let error = (log.flush())().unwrap_err().to_string();
    assert!(error.contains("stopped"), "{error}");
}

#[test]
fn a_store_staged_by_a_process_that_died_is_removed() {
    let dir = tempfile::tempdir().unwrap();
    let staged = |pid: i64| dir.path().join(format!("{STAGED_PREFIX}{pid}-abc123"));
    // No process has a pid this large; this test's process is alive.
    let dead = staged(i64::from(i32::MAX));
    let alive = staged(i64::from(std::process::id()));
    for path in [&dead, &alive] {
        std::fs::create_dir_all(path).unwrap();
        std::fs::write(path.join(FILE_NAME), b"partial").unwrap();
    }
    PrivateStore::open(dir.path()).unwrap();
    assert!(!dead.exists());
    assert!(alive.exists());
}

#[test]
fn a_retired_journal_is_removed_a_week_after_its_last_write() {
    let dir = tempfile::tempdir().unwrap();
    let journal = |name: &str| {
        std::fs::write(dir.path().join(name), "{}\n").unwrap();
        dir.path().join(name)
    };
    let retired = [journal(MIGRATED_LOG), journal(&format!("{MIGRATED_LOG}.2"))];
    let other = journal(&format!("{MIGRATED_LOG}.bak"));
    let now = std::time::SystemTime::now();
    let week_later = now + RETIRED_JOURNAL_GRACE;
    // Without a private store the journals are all the home has.
    assert!(
        remove_retired_journals(dir.path(), dir.path(), RETIRED_JOURNAL_GRACE, week_later)
            .is_empty()
    );
    PrivateStore::open(dir.path()).unwrap();
    let day_later = now + std::time::Duration::from_secs(86_400);
    assert!(
        remove_retired_journals(dir.path(), dir.path(), RETIRED_JOURNAL_GRACE, day_later)
            .is_empty()
    );
    let mut removed =
        remove_retired_journals(dir.path(), dir.path(), RETIRED_JOURNAL_GRACE, week_later);
    removed.sort();
    assert_eq!(removed, retired.map(|path| (path, 3)));
    assert!(other.exists());
    assert!(dir.path().join(FILE_NAME).exists());
}

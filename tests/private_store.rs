//! `ferrum-private.sqlite`, the state this server keeps beside the shared
//! `statev2.sqlite` (docs/shared-store.md, 2.2): a fresh home, a restart that
//! keeps it, a database that moved on without it, and the one-time migration
//! of a home's `events.jsonl`.
mod support;

use rusqlite::Connection;
use serde_json::{json, Value};
use std::path::Path;
use t3code_server::{
    auth_service::AuthService,
    config::{RuntimeConfig, ServerPaths},
    AppState, Event,
};

const CUT: &str = "6f1c1a52-8c4a-4d3e-9a0e-2b8f3c1d7e01";
const OWED: &str = "7a2d2b63-9d5b-4e4f-8b1f-3c9f4d2e8f12";
const RESENT: &str = "8b3e3c74-ae6c-4f50-9c20-4da05e3f9023";

async fn open(paths: &ServerPaths) -> std::sync::Arc<AppState> {
    support::isolate_host();
    AppState::with_config(
        &paths.state_dir,
        Vec::new(),
        AuthService::new(),
        RuntimeConfig::default(),
    )
    .await
    .unwrap()
}

fn home() -> (tempfile::TempDir, ServerPaths) {
    let home = tempfile::tempdir().unwrap();
    let paths = ServerPaths::from_base(home.path());
    std::fs::create_dir_all(&paths.state_dir).unwrap();
    (home, paths)
}

fn event(kind: &str, data: Value) -> Event {
    serde_json::from_value(json!({"type": kind, "data": data})).unwrap()
}

fn thread(id: &str) -> Value {
    json!({
        "id": id, "project_id": "p1", "title": "One", "cwd": "/tmp",
        "status": "idle", "messages": [], "runs": [], "created_at": 1_700_000_000_000u64,
        "archived": false, "settled": false, "snoozed_until": null,
        "pinned": false, "unread": false, "tags": []
    })
}

fn run(id: &str, status: &str, message: &str) -> Value {
    json!({
        "id": id, "thread_id": "t1", "provider": "default", "status": status,
        "started_at": 1_700_000_001_000u64, "finished_at": null, "error": null,
        "user_message_id": message
    })
}

fn message(id: &str, role: &str, content: &str) -> Value {
    json!({"id": id, "role": role, "content": content, "created_at": 1_700_000_001_000u64})
}

/// A thread whose runs a shutdown cut off, owe a continuation and owe their
/// prompt again: state only this server keeps.
fn private_history() -> Vec<Event> {
    let mut notification = message("m4", "notification", "The server restarted.");
    notification["notification"] =
        json!({"source": {"kind": "system"}, "outcome": "updated", "summary": "restarted"});
    vec![
        event("ThreadCreated", thread("t1")),
        event(
            "MessageAdded",
            json!({"thread_id": "t1", "message": message("m1", "user", "first")}),
        ),
        event("RunStarted", run(OWED, "running", "m1")),
        event(
            "RunFinished",
            json!({"run_id": OWED, "thread_id": "t1", "status": "completed", "error": null}),
        ),
        event(
            "MessageAdded",
            json!({"thread_id": "t1", "message": message("m2", "user", "second")}),
        ),
        event("RunStarted", run(RESENT, "running", "m2")),
        event(
            "RunFinished",
            json!({"run_id": RESENT, "thread_id": "t1", "status": "interrupted", "error": null}),
        ),
        event(
            "MessageAdded",
            json!({"thread_id": "t1", "message": message("m3", "user", "third")}),
        ),
        event("RunStarted", run(CUT, "running", "m3")),
        event(
            "ProviderRuntimeReconciled",
            json!({
                "thread_id": "t1",
                "cut": [[CUT, {"trigger": "shutdown", "at": 1_700_000_002_000u64, "continuation": 1}]],
                "held": [], "resent": [RESENT], "continued": [OWED, 2]
            }),
        ),
        event(
            "MessageAdded",
            json!({"thread_id": "t1", "message": notification}),
        ),
    ]
}

fn assert_private_history(state: &AppState) {
    assert_private_runs(state);
    assert_eq!(state.store_now().threads["t1"].status, "cancelled");
}

/// The private state of [`private_history`]'s runs and messages.
fn assert_private_runs(state: &AppState) {
    let store = state.store_now();
    let thread = &store.threads["t1"];
    let run = |id: &str| {
        thread
            .runs
            .iter()
            .find(|run| run.id.to_string() == id)
            .unwrap()
    };
    let cut = run(CUT).restart_cut.as_ref().expect("the cut-off is kept");
    assert_eq!(
        (cut.trigger.as_str(), cut.continuation),
        ("shutdown", Some(1))
    );
    assert_eq!(run(CUT).status, "cancelled");
    assert_eq!(run(OWED).continuation, Some(2));
    assert!(run(RESENT).resend_owed);
    let notification = thread.messages.iter().find(|m| m.id == "m4").unwrap();
    assert_eq!(notification.role, "notification");
    assert_eq!(
        notification.notification.as_ref().unwrap()["summary"],
        "restarted"
    );
}

fn count(db: &Path, sql: &str) -> i64 {
    Connection::open(db)
        .unwrap()
        .query_row(sql, [], |row| row.get(0))
        .unwrap()
}

fn private(paths: &ServerPaths) -> std::path::PathBuf {
    paths.state_dir.join("ferrum-private.sqlite")
}

const CREATED: &str =
    "SELECT COUNT(*) FROM orchestration_events WHERE stream_id = 't1' AND event_type = 'thread.created'";

#[tokio::test]
async fn a_fresh_home_keeps_its_threads_private_state_across_a_restart() {
    let (_home, paths) = home();
    {
        let state = open(&paths).await;
        for event in private_history() {
            state.commit_now(event).unwrap();
        }
        state.flush_log().await.unwrap();
    }
    assert!(private(&paths).exists());
    assert!(!paths.state_dir.join("events.jsonl").exists());
    assert_eq!(
        count(
            &private(&paths),
            "SELECT COUNT(*) FROM private_threads WHERE thread_id = 't1' AND state_json IS NOT NULL"
        ),
        1
    );
    let state = open(&paths).await;
    assert_private_history(&state);
    drop(state);
    let db = paths.state_dir.join("statev2.sqlite");
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM orchestration_v2_projection_runs WHERE thread_id = 't1'"
        ),
        3
    );
    // And once more, from a store that was itself restored.
    let state = open(&paths).await;
    assert_private_history(&state);
}

fn private_row(paths: &ServerPaths) -> (i64, String) {
    Connection::open(private(paths))
        .unwrap()
        .query_row(
            "SELECT sequence, state_json FROM private_threads WHERE thread_id = 't1'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap()
}

fn set_private_row(paths: &ServerPaths, (sequence, state): &(i64, String)) {
    Connection::open(private(paths))
        .unwrap()
        .execute(
            "UPDATE private_threads SET sequence = ?1, state_json = ?2 WHERE thread_id = 't1'",
            rusqlite::params![sequence, state],
        )
        .unwrap();
}

fn database_sequence(paths: &ServerPaths) -> i64 {
    count(
        &paths.state_dir.join("statev2.sqlite"),
        "SELECT MAX(sequence) FROM orchestration_events WHERE stream_id = 't1'",
    )
}

const LIVE: &str = "9c4f4d85-bf7d-4a61-8d31-5eb16f4a0134";

#[tokio::test]
async fn a_crash_that_lost_a_streams_sequences_keeps_the_private_state() {
    let (_home, paths) = home();
    let before_stream;
    {
        let state = open(&paths).await;
        for event in private_history() {
            state.commit_now(event).unwrap();
        }
        state
            .commit_now(event(
                "MessageAdded",
                json!({"thread_id": "t1", "message": message("m5", "user", "fifth")}),
            ))
            .unwrap();
        state
            .commit_now(event("RunStarted", run(LIVE, "running", "m5")))
            .unwrap();
        state.flush_log().await.unwrap();
        before_stream = private_row(&paths);
        for n in 1..=3 {
            let item = json!({"id": format!("item-{n}"), "type": "command_execution",
                "status": "running", "title": format!("step {n}")});
            state
                .commit_now(event(
                    "RunProvider",
                    json!({"run_id": LIVE, "thread_id": "t1",
                        "event": {"type": "turn_item.updated", "item": item}}),
                ))
                .unwrap();
        }
        state.flush_log().await.unwrap();
    }
    // The stream's commits only moved the row's sequence; the process died
    // before the writer wrote them.
    let streamed = private_row(&paths);
    assert_eq!(streamed.1, before_stream.1);
    assert!(streamed.0 > before_stream.0);
    set_private_row(&paths, &before_stream);
    assert!(database_sequence(&paths) > before_stream.0);
    let state = open(&paths).await;
    assert_private_runs(&state);
}

#[tokio::test]
async fn a_thread_the_database_moved_on_is_read_from_its_records() {
    let (_home, paths) = home();
    let early;
    {
        let state = open(&paths).await;
        let history = private_history();
        let (first, rest) = history.split_at(5);
        for event in first {
            state.commit_now(event.clone()).unwrap();
        }
        state.flush_log().await.unwrap();
        early = private_row(&paths);
        for event in rest {
            state.commit_now(event.clone()).unwrap();
        }
        state.flush_log().await.unwrap();
    }
    // A crash lost the private store's later commits, or another server
    // committed to the thread: the private state is behind, and its runs
    // and messages are not the database's.
    set_private_row(&paths, &early);
    let state = open(&paths).await;
    let store = state.store_now();
    let thread = &store.threads["t1"];
    assert_eq!(thread.runs.len(), 3);
    // Only the database's records: none of the private state.
    assert!(thread.runs.iter().all(|run| run.restart_cut.is_none()));
    assert!(thread.runs.iter().all(|run| !run.resend_owed));
    assert!(!thread.messages.iter().any(|m| m.role == "notification"));
}

/// Writes `events` as an `events.jsonl` an older build kept, numbered from 1.
fn legacy_journal(paths: &ServerPaths, events: &[Event]) -> Vec<u8> {
    let mut text = String::new();
    for (index, event) in events.iter().enumerate() {
        let id = index as u64 + 1;
        let line = json!({"id": id, "at": 1_700_000_000_000u64 + id * 1000, "event": event});
        text.push_str(&line.to_string());
        text.push('\n');
    }
    // An older build's line this one cannot read is skipped, as before.
    text.push_str("{\"id\":99,\"at\":1,\"event\":{\"type\":\"Unknown\",\"data\":{}}}\n");
    std::fs::write(paths.state_dir.join("events.jsonl"), &text).unwrap();
    text.into_bytes()
}

#[tokio::test]
async fn a_homes_journal_is_migrated_once_and_kept() {
    let (_home, paths) = home();
    let journal = legacy_journal(&paths, &private_history());
    let db = paths.state_dir.join("statev2.sqlite");
    let migrated = paths.state_dir.join("events.jsonl.migrated");
    {
        let state = open(&paths).await;
        assert_private_history(&state);
        state.flush_log().await.unwrap();
    }
    assert!(private(&paths).exists());
    assert!(!paths.state_dir.join("events.jsonl").exists());
    // The journal is kept: what it held, then the import's line.
    let kept = std::fs::read(&migrated).unwrap();
    assert!(kept.starts_with(&journal));
    assert!(String::from_utf8_lossy(&kept[journal.len()..]).contains("\"Imported\""));
    assert_eq!(count(&db, CREATED), 1);

    // Restarts read the private store, and never import again.
    let state = open(&paths).await;
    assert_private_history(&state);
    drop(state);
    assert_eq!(count(&db, CREATED), 1);
    assert_eq!(std::fs::read(&migrated).unwrap(), kept);
}

#[tokio::test]
async fn a_migration_that_stopped_part_way_runs_again_or_finishes() {
    let (_home, paths) = home();
    legacy_journal(&paths, &private_history());
    let db = paths.state_dir.join("statev2.sqlite");
    let journal = paths.state_dir.join("events.jsonl");
    let migrated = paths.state_dir.join("events.jsonl.migrated");
    {
        let state = open(&paths).await;
        state.flush_log().await.unwrap();
    }
    let remove_private = || {
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", private(&paths).display()));
        }
    };

    // Stopped after the import, before the private store was published:
    // the journal (with the import's line) and the database, no private
    // store, and a staged one left half written.
    remove_private();
    std::fs::rename(&migrated, &journal).unwrap();
    let staged = paths.state_dir.join(".ferrum-private-create-1-crash");
    std::fs::create_dir_all(&staged).unwrap();
    std::fs::write(staged.join("ferrum-private.sqlite"), b"partial").unwrap();
    {
        let state = open(&paths).await;
        assert_private_history(&state);
        state.flush_log().await.unwrap();
    }
    assert_eq!(count(&db, CREATED), 1);
    assert!(private(&paths).exists());
    assert!(!journal.exists());
    assert!(migrated.exists());

    // Stopped after the private store was published, before the journal
    // was renamed: the private store is read and the journal set aside.
    std::fs::rename(&migrated, &journal).unwrap();
    let state = open(&paths).await;
    assert_private_history(&state);
    drop(state);
    assert!(!journal.exists());
    assert!(migrated.exists());
    assert_eq!(count(&db, CREATED), 1);
}

#[tokio::test]
async fn a_migration_the_database_refused_part_of_runs_again() {
    let (_home, paths) = home();
    let mut history = private_history();
    history.push(event("ThreadCreated", thread("t2")));
    legacy_journal(&paths, &history);
    let db = paths.state_dir.join("statev2.sqlite");
    let journal = paths.state_dir.join("events.jsonl");
    // The database refuses one thread's import.
    t3code_server::statev2::open(&paths.state_dir)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER refuse_t2 BEFORE INSERT ON orchestration_v2_projection_threads
             WHEN NEW.thread_id = 't2' BEGIN SELECT RAISE(ABORT, 'refused'); END;",
        )
        .unwrap();
    {
        let state = open(&paths).await;
        assert_private_history(&state);
        state.flush_log().await.unwrap();
    }
    assert_eq!(count(&db, CREATED), 1);
    assert!(journal.exists(), "the journal stays the home's journal");
    assert!(!private(&paths).exists());

    Connection::open(&db)
        .unwrap()
        .execute_batch("DROP TRIGGER refuse_t2")
        .unwrap();
    {
        let state = open(&paths).await;
        assert!(state.store_now().threads.contains_key("t2"));
        state.flush_log().await.unwrap();
    }
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM orchestration_events WHERE event_type = 'thread.created'"
        ),
        2
    );
    assert!(!journal.exists());
    assert!(private(&paths).exists());
    let state = open(&paths).await;
    assert_private_history(&state);
    assert!(state.store_now().threads.contains_key("t2"));
}

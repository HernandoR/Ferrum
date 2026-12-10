//! The one-time import of a Rust home's own threads into the shared
//! `statev2.sqlite` (docs/shared-store.md, 2.3), from the journal it kept
//! before the private store.
mod support;

use rusqlite::Connection;
use serde_json::json;
use t3code_server::{
    auth_service::AuthService,
    config::{RuntimeConfig, ServerPaths},
    AppState, Event,
};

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

fn count(db: &std::path::Path, sql: &str) -> i64 {
    Connection::open(db)
        .unwrap()
        .query_row(sql, [], |row| row.get(0))
        .unwrap()
}

#[tokio::test]
async fn a_home_with_only_its_own_log_is_imported_once_and_its_log_kept() {
    let home = tempfile::tempdir().unwrap();
    let paths = ServerPaths::from_base(home.path());
    std::fs::create_dir_all(&paths.state_dir).unwrap();
    // A home from before the shared store: its log, and no database.
    let thread = json!({
        "id": "thread:own", "project_id": "p1", "title": "Own", "cwd": "/tmp",
        "status": "idle", "messages": [], "runs": [], "created_at": 1,
        "archived": false, "settled": false, "snoozed_until": null,
        "pinned": false, "unread": false, "tags": []
    });
    let created: Event =
        serde_json::from_value(json!({"type": "ThreadCreated", "data": thread})).unwrap();
    let line = json!({"id": 1, "at": 1_700_000_000_000u64, "event": created});
    let before = format!("{line}\n").into_bytes();
    std::fs::write(paths.state_dir.join("events.jsonl"), &before).unwrap();
    let db = paths.state_dir.join("statev2.sqlite");

    let state = open(&paths).await;
    assert!(state.store_now().threads.contains_key("thread:own"));
    state.flush_log().await.unwrap();
    drop(state);
    let threads =
        "SELECT COUNT(*) FROM orchestration_v2_projection_threads WHERE thread_id = 'thread:own'";
    assert_eq!(count(&db, threads), 1);
    let created = "SELECT COUNT(*) FROM orchestration_events WHERE stream_id = 'thread:own' AND event_type = 'thread.created'";
    assert_eq!(count(&db, created), 1);
    // The log is kept, renamed once the private store holds its state: what
    // it held is unchanged, the import appended.
    let log = paths.state_dir.join("events.jsonl.migrated");
    let after = std::fs::read(&log).unwrap();
    assert!(after.starts_with(&before));
    assert!(String::from_utf8_lossy(&after[before.len()..]).contains("\"Imported\""));

    // Imported once: a restart does not import it again.
    let state = open(&paths).await;
    assert!(state.store_now().threads.contains_key("thread:own"));
    drop(state);
    assert_eq!(count(&db, created), 1);
    assert_eq!(std::fs::read(&log).unwrap().len(), after.len());
}

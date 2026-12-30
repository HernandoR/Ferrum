use super::*;
use crate::shared_store::SharedStore;
use serde_json::json;

const T0: time::OffsetDateTime = time::macros::datetime!(2026-12-01 00:00 UTC);

#[test]
fn reclaim_mode_follows_the_actual_sqlite_vacuum_policy() {
    for (mode, expected) in [(0, Some("next-start")), (1, None), (2, Some("online"))] {
        let conn = Connection::open_in_memory().unwrap();
        conn.pragma_update(None, "auto_vacuum", mode).unwrap();
        let info = storage(&conn).unwrap();
        assert_eq!(info.reclaim_mode(), expected);
        assert_eq!(info.incremental(), mode == 2);
    }
}

fn home() -> (tempfile::TempDir, Connection) {
    let home = tempfile::tempdir().unwrap();
    let conn = crate::statev2::open(home.path()).unwrap();
    (home, conn)
}

/// Appends an event to `stream`, as the writer numbers its stream versions.
fn event(conn: &Connection, sequence: i64, stream: &str, event_type: &str, payload: Value) {
    event_with_version(conn, sequence, stream, event_type, payload, 2);
}

fn event_with_version(
    conn: &Connection,
    sequence: i64,
    stream: &str,
    event_type: &str,
    payload: serde_json::Value,
    application_event_version: i64,
) {
    conn.execute(
        "INSERT INTO orchestration_events (
           sequence, event_id, aggregate_kind, stream_id, stream_version, event_type, occurred_at,
           command_id, causation_event_id, correlation_id, actor_kind, payload_json, metadata_json,
           application_event_version)
         VALUES (?1, 'event:' || ?1, 'thread', ?2,
           COALESCE((SELECT MAX(stream_version) + 1 FROM orchestration_events
                     WHERE aggregate_kind = 'thread' AND stream_id = ?2), 0),
           ?3, '2026-11-01T00:00:00.000Z', NULL, NULL, NULL, 'server', ?4, '{}', ?5)",
        rusqlite::params![
            sequence,
            stream,
            event_type,
            payload.to_string(),
            application_event_version
        ],
    )
    .unwrap();
    conn.execute(
        "UPDATE orchestration_v2_projection_metadata SET last_sequence = ?1
         WHERE projection_name = 'thread-projections'",
        [sequence],
    )
    .unwrap();
}

type Value = serde_json::Value;

fn sequences(conn: &Connection) -> Vec<i64> {
    let mut statement = conn
        .prepare("SELECT sequence FROM orchestration_events ORDER BY sequence")
        .unwrap();
    let rows = statement.query_map([], |row| row.get(0)).unwrap();
    rows.collect::<rusqlite::Result<_>>().unwrap()
}

fn mark(conn: &Connection, name: &str) -> Option<(i64, String)> {
    read_metadata(conn, name)
        .unwrap()
        .map(|m| (m.last_sequence, m.updated_at))
}

fn prune(conn: &mut Connection, at: time::OffsetDateTime) -> Pruned {
    prune_event_store(conn, at, &mut Pacer::unpaced()).unwrap()
}

#[test]
fn a_prune_keeps_what_the_reference_keeps_once_its_mark_is_a_day_old() {
    let (_home, mut conn) = home();
    event(
        &conn,
        1,
        "thread:a",
        "thread.created",
        json!({"title": "A"}),
    );
    event(
        &conn,
        2,
        "thread:a",
        "turn-item.updated",
        json!({"id": "i"}),
    );
    event(
        &conn,
        3,
        "thread:a",
        "run.updated",
        json!({"status": "running"}),
    );
    event(
        &conn,
        4,
        "thread:a",
        "run.updated",
        json!({"status": "completed"}),
    );
    event(&conn, 5, "thread:a", "message.updated", json!({"id": "m"}));
    // An anchor a later turn item borrows its prompt from.
    event(
        &conn,
        6,
        "thread:b",
        "turn-item.updated",
        json!({"prompt": "p"}),
    );
    event(&conn, 7, "thread:b", "message.updated", json!({"id": "m"}));
    event_with_version(&conn, 8, "thread:c", "thread.message-sent", json!({}), 1);
    // A stream whose head is at the boundary, borrowing from an anchor before it.
    event(
        &conn,
        9,
        "thread:d",
        "turn-item.updated",
        json!({"prompt": "q"}),
    );
    event(
        &conn,
        10,
        "thread:d",
        "turn-item.updated",
        json!({"promptSequence": 9}),
    );
    event(&conn, 11, "thread:d", "message.updated", json!({"id": "m"}));
    event(
        &conn,
        12,
        "thread:d",
        "turn-item.updated",
        json!({"promptSequence": 9}),
    );

    // The first pass only leaves its mark.
    assert_eq!(prune(&mut conn, T0).deleted_event_count, 0);
    assert_eq!(
        mark(&conn, EVENT_LOG_PRUNE_MARK),
        Some((12, "2026-12-01T00:00:00.000Z".into()))
    );
    assert_eq!(mark(&conn, EVENT_LOG_PRUNED_THROUGH), None);

    event(
        &conn,
        13,
        "thread:b",
        "turn-item.updated",
        json!({"promptSequence": 6}),
    );
    event(&conn, 14, "thread:a", "message.updated", json!({"id": "m"}));
    // Within the day nothing goes, and the mark stays.
    assert_eq!(
        prune(&mut conn, T0 + time::Duration::hours(23)).deleted_event_count,
        0
    );
    assert_eq!(mark(&conn, EVENT_LOG_PRUNE_MARK).unwrap().0, 12);
    assert_eq!(sequences(&conn).len(), 14);

    let day = T0 + time::Duration::days(1);
    let pruned = prune(&mut conn, day);
    // Deleted: superseded records (2, 5, 7, 11), a finished run's update (4), and a
    // borrower nothing borrows from (10). Kept: thread.created (1), a run's start (3),
    // anchors a later event (13) or a kept head (12) borrows (6, 9), v1 events (8), heads.
    assert_eq!(sequences(&conn), [1, 3, 6, 8, 9, 12, 13, 14]);
    assert_eq!(
        pruned,
        Pruned {
            deleted_event_count: 6,
            pruned_through: 12
        }
    );
    assert_eq!(
        mark(&conn, EVENT_LOG_PRUNED_THROUGH),
        Some((12, "2026-12-02T00:00:00.000Z".into()))
    );
    assert_eq!(
        mark(&conn, EVENT_LOG_PRUNE_MARK),
        Some((14, "2026-12-02T00:00:00.000Z".into()))
    );
    // Stream heads keep each stream's high water and next stream_version.
    assert_eq!(
        crate::statev2::read::thread_sequence(&conn, "thread:d").unwrap(),
        12
    );
    event(&conn, 15, "thread:d", "message.updated", json!({"id": "m"}));
    let version: i64 = conn
        .query_row(
            "SELECT stream_version FROM orchestration_events WHERE sequence = 15",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(version, 4);

    // A client resuming from before the boundary takes a snapshot; after it, a replay.
    let mut writer = crate::statev2::write::Writer::new(conn);
    let store = crate::Store::default();
    assert!(writer.shell_replay(11, 15, &store).unwrap().is_none());
    assert!(writer.shell_replay(12, 15, &store).unwrap().is_some());
}

#[test]
fn a_prune_stops_at_what_the_projections_hold() {
    let (_home, mut conn) = home();
    for sequence in 1..=6 {
        event(&conn, sequence, "thread:a", "message.updated", json!({}));
    }
    prune(&mut conn, T0);
    // The projections lag the events (another writer, say): prune only what they hold.
    conn.execute(
        "UPDATE orchestration_v2_projection_metadata SET last_sequence = 3
         WHERE projection_name = 'thread-projections'",
        [],
    )
    .unwrap();
    let pruned = prune(&mut conn, T0 + time::Duration::days(1));
    assert_eq!(pruned.pruned_through, 3);
    assert_eq!(sequences(&conn), [4, 5, 6]);
    // The marker never moves back.
    prune(&mut conn, T0 + time::Duration::days(2));
    assert_eq!(mark(&conn, EVENT_LOG_PRUNED_THROUGH).unwrap().0, 3);
}

#[test]
fn a_prune_takes_pages_of_events_and_stops_when_asked() {
    let (_home, mut conn) = home();
    for sequence in 1..=(3 * PAGE_SIZE as i64 + 7) {
        event(&conn, sequence, "thread:a", "message.updated", json!({}));
    }
    prune(&mut conn, T0);
    let stop = Arc::new(AtomicBool::new(true));
    let stopped = prune_event_store(
        &mut conn,
        T0 + time::Duration::days(1),
        &mut Pacer::background(stop),
    )
    .unwrap();
    assert_eq!(stopped.deleted_event_count, 0);
    // The boundary is published, so the next pass goes on from it.
    assert_eq!(stopped.pruned_through, 3 * PAGE_SIZE as u64 + 7);
    assert_eq!(
        mark(&conn, EVENT_LOG_PRUNE_MARK).unwrap().1,
        crate::statev2::iso(T0)
    );
    let pruned = prune(&mut conn, T0 + time::Duration::days(1));
    assert_eq!(pruned.deleted_event_count, 3 * PAGE_SIZE as u64 + 6);
    assert_eq!(sequences(&conn), [3 * PAGE_SIZE as i64 + 7]);
}

fn fill_and_free(conn: &Connection) {
    let text = "x".repeat(4000);
    for sequence in 1..=400 {
        event(
            conn,
            sequence,
            "thread:a",
            "message.updated",
            json!({ "text": text }),
        );
    }
    conn.execute("DELETE FROM orchestration_events WHERE sequence < 400", [])
        .unwrap();
}

#[test]
fn freed_pages_go_back_in_steps_when_auto_vacuum_is_incremental() {
    let (_home, conn) = home();
    assert!(storage(&conn).unwrap().incremental());
    fill_and_free(&conn);
    let before = storage(&conn).unwrap();
    assert!(before.reclaimable_bytes > 4 * VACUUM_PAGES_PER_STEP as u64 * 4096);
    let pages = reclaim_free_pages(&conn, &mut Pacer::unpaced()).unwrap();
    let after = storage(&conn).unwrap();
    assert_eq!(after.reclaimable_bytes, 0);
    assert_eq!(pages * 4096, before.database_bytes - after.database_bytes);
}

#[test]
fn prompt_reference_scan_handles_the_last_sequence_window() {
    let (_home, conn) = home();
    assert!(prompt_references(
        &conn,
        i64::MAX - 1,
        i64::MAX,
        &mut HashSet::new(),
        &mut Pacer::unpaced()
    )
    .unwrap());
}

#[test]
fn automatic_reclaim_has_a_hard_budget_but_settings_reclaims_the_rest() {
    let (_home, conn) = home();
    conn.execute_batch("CREATE TABLE waste (data BLOB); INSERT INTO waste VALUES (zeroblob(8388608)); DROP TABLE waste;").unwrap();
    let before = pragma(&conn, "freelist_count").unwrap();
    assert!(before > RECLAIM_PAGES_PER_PASS);
    let stop = Arc::new(AtomicBool::new(true));
    reclaim_free_pages(&conn, &mut Pacer::foreground(stop.clone())).unwrap();
    assert_eq!(pragma(&conn, "freelist_count").unwrap(), before);
    stop.store(false, Ordering::Relaxed);
    let mut background = Pacer::background(stop.clone());
    background.rest_factor = 0; // Avoid timers in this budget test.
    reclaim_free_pages(&conn, &mut background).unwrap();
    assert_eq!(
        before - pragma(&conn, "freelist_count").unwrap(),
        RECLAIM_PAGES_PER_PASS
    );
    reclaim_free_pages(&conn, &mut Pacer::foreground(stop)).unwrap();
    assert_eq!(pragma(&conn, "freelist_count").unwrap(), 0);
}

#[test]
fn a_requested_conversion_turns_on_incremental_auto_vacuum_before_serving() {
    let home = tempfile::tempdir().unwrap();
    drop(crate::statev2::open(home.path()).unwrap());
    let database = home.path().join(crate::statev2::FILE_NAME);
    {
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch("PRAGMA auto_vacuum = NONE; VACUUM;")
            .unwrap();
        fill_and_free(&conn);
        assert_eq!(storage(&conn).unwrap().auto_vacuum, 0);
        // Nothing frees pages without incremental auto_vacuum.
        assert_eq!(reclaim_free_pages(&conn, &mut Pacer::unpaced()).unwrap(), 0);
    }
    // Unasked, nothing changes.
    let mut conn = crate::statev2::open(home.path()).unwrap();
    convert_requested(&mut conn, &database);
    assert_eq!(storage(&conn).unwrap().auto_vacuum, 0);
    drop(conn);

    request_conversion(&database).unwrap();
    // Only the server's start-up converts, before serving.
    let mut conn = crate::statev2::open(home.path()).unwrap();
    assert_eq!(storage(&conn).unwrap().auto_vacuum, 0);
    convert_requested(&mut conn, &database);
    let after = storage(&conn).unwrap();
    assert!(after.incremental());
    assert_eq!(after.reclaimable_bytes, 0);
    assert!(!home.path().join(RECLAIM_REQUESTED).exists());
    assert_eq!(conversion_failure(&database), None);
    assert_eq!(sequences(&conn), [400]);
}

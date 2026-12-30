use super::*;
use crate::statev2::{open, open_with, reference_migrations, OlderDatabase, OpenError, FILE_NAME};
use serde_json::{json, Value};

const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/statev2_migration"
);

fn fixture(name: &str) -> String {
    std::fs::read_to_string(format!("{FIXTURE}/{name}")).unwrap()
}

/// A home at migration 119 as T3 Code v0.1.13 left it, with the fixture's rows, then migrated
/// by this module to `start`.
fn home_at(start: i64) -> tempfile::TempDir {
    let home = tempfile::tempdir().unwrap();
    let mut conn = Connection::open(home.path().join(FILE_NAME)).unwrap();
    conn.query_row("PRAGMA journal_mode = WAL", [], |_| Ok(()))
        .unwrap();
    for name in ["schema_119.sql", "seed.sql"] {
        let tx = conn.transaction().unwrap();
        tx.execute_batch(&fixture(name)).unwrap();
        tx.commit().unwrap();
    }
    run(&mut conn, OLDEST_MIGRATABLE, start).unwrap();
    home
}

fn migrate_on_open() -> OlderDatabase {
    OlderDatabase::Migrate { backup: None }
}

fn sql_value(value: rusqlite::types::ValueRef<'_>) -> Value {
    use rusqlite::types::ValueRef;
    match value {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(n) => json!(n),
        ValueRef::Real(n) => json!(n),
        ValueRef::Text(text) => json!(String::from_utf8_lossy(text)),
        ValueRef::Blob(bytes) => json!({ "blob": hex::encode(bytes) }),
    }
}

/// What `dump` in scripts/reference_statev2_migrate.mjs writes.
fn dump(conn: &Connection) -> Value {
    let schema: Vec<(String, String, String, String)> = conn
        .prepare(
            "SELECT type, name, tbl_name, sql FROM sqlite_schema
             WHERE name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY rowid",
        )
        .unwrap()
        .query_map([], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let mut rows = serde_json::Map::new();
    for (kind, name, _, sql) in &schema {
        if kind != "table" || sql.starts_with("CREATE VIRTUAL TABLE") {
            continue;
        }
        let columns: Vec<String> = if name == "effect_sql_migrations" {
            vec!["migration_id".into(), "name".into()]
        } else {
            conn.prepare(&format!("SELECT name FROM pragma_table_info('{name}')"))
                .unwrap()
                .query_map([], |row| row.get(0))
                .unwrap()
                .map(Result::unwrap)
                .collect()
        };
        let select = columns
            .iter()
            .map(|column| format!("\"{column}\""))
            .collect::<Vec<_>>()
            .join(", ");
        let order = (1..=columns.len())
            .map(|n| n.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let mut statement = conn
            .prepare(&format!("SELECT {select} FROM \"{name}\" ORDER BY {order}"))
            .unwrap();
        let table: Vec<Value> = statement
            .query_map([], |row| {
                Ok(Value::Array(
                    (0..columns.len())
                        .map(|i| sql_value(row.get_ref(i).unwrap()))
                        .collect(),
                ))
            })
            .unwrap()
            .map(Result::unwrap)
            .collect();
        rows.insert(name.clone(), Value::Array(table));
    }
    json!({ "schema": schema.iter().map(|(a, b, c, d)| json!([a, b, c, d])).collect::<Vec<_>>(), "rows": rows })
}

/// The first difference between two dumps, for a readable failure.
fn first_difference(path: &str, ours: &Value, reference: &Value) -> Option<String> {
    match (ours, reference) {
        (Value::Object(a), Value::Object(b)) => {
            for key in a.keys().chain(b.keys()) {
                let found = first_difference(
                    &format!("{path}.{key}"),
                    a.get(key).unwrap_or(&Value::Null),
                    b.get(key).unwrap_or(&Value::Null),
                );
                if found.is_some() {
                    return found;
                }
            }
            None
        }
        (Value::Array(a), Value::Array(b)) => {
            for i in 0..a.len().max(b.len()) {
                let found = first_difference(
                    &format!("{path}[{i}]"),
                    a.get(i).unwrap_or(&Value::Null),
                    b.get(i).unwrap_or(&Value::Null),
                );
                if found.is_some() {
                    return found;
                }
            }
            None
        }
        (a, b) if a == b => None,
        (a, b) => Some(format!("{path}: ours {a}, the reference's {b}")),
    }
}

fn ledger(conn: &Connection) -> Vec<(i64, String)> {
    conn.prepare("SELECT migration_id, name FROM effect_sql_migrations ORDER BY migration_id")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn backups(home: &Path) -> Vec<PathBuf> {
    let mut found: Vec<PathBuf> = std::fs::read_dir(home)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("statev2-before-migration-")
        })
        .collect();
    found.sort();
    found
}

fn checkpointed_bytes(home: &Path) -> Vec<u8> {
    let conn = Connection::open(home.join(FILE_NAME)).unwrap();
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
        .unwrap();
    drop(conn);
    std::fs::read(home.join(FILE_NAME)).unwrap()
}

#[test]
fn the_ported_migrations_are_the_reference_ledger_after_the_oldest_migratable() {
    let reference = reference_migrations();
    let after: Vec<(i64, String)> = reference
        .iter()
        .filter(|(id, _)| *id > OLDEST_MIGRATABLE)
        .cloned()
        .collect();
    let ported: Vec<(i64, String)> = MIGRATIONS
        .iter()
        .map(|migration| (migration.id, migration.name.to_string()))
        .collect();
    assert_eq!(
        ported, after,
        "port each migration the pinned reference adds, or Not3 homes are refused again"
    );
}

#[test]
fn released_homes_migrate_to_what_the_reference_leaves() {
    let expected: Value = serde_json::from_str(&fixture("expected.json")).unwrap();
    for start in [119, 120, 121, 133, 135, 164, 180, 184] {
        let home = home_at(start);
        let conn = open_with(home.path(), &migrate_on_open()).unwrap();
        let ours = dump(&conn);
        if let Some(difference) = first_difference("", &ours, &expected) {
            panic!("from {start}: {difference}");
        }
    }
}

#[test]
fn a_migrated_home_opens_without_migrating_again() {
    let home = home_at(121);
    drop(open_with(home.path(), &migrate_on_open()).unwrap());
    let before = checkpointed_bytes(home.path());
    let conn = open(home.path()).unwrap();
    assert_eq!(ledger(&conn), reference_migrations());
    drop(conn);
    assert_eq!(checkpointed_bytes(home.path()), before);
    assert_eq!(backups(home.path()).len(), 1);
}

#[test]
fn an_older_home_is_refused_unless_migration_is_asked_for() {
    let home = home_at(121);
    let before = checkpointed_bytes(home.path());
    let error = open(home.path()).unwrap_err();
    assert!(
        matches!(
            error,
            OpenError::Older {
                recorded: 121,
                migratable: true,
                ..
            }
        ),
        "{error}"
    );
    assert!(error.to_string().contains("--migrate-database"), "{error}");
    assert_eq!(checkpointed_bytes(home.path()), before);
    assert!(backups(home.path()).is_empty());
}

#[test]
fn a_ledger_that_is_not_a_prefix_of_the_reference_is_refused_unchanged() {
    for statement in [
        // Below the oldest migratable head.
        "DELETE FROM effect_sql_migrations WHERE migration_id = 119",
        // Another name at a migrated id, or before it.
        "UPDATE effect_sql_migrations SET name = 'Other' WHERE migration_id = 121",
        "UPDATE effect_sql_migrations SET name = 'Other' WHERE migration_id = 60",
        // A gap.
        "DELETE FROM effect_sql_migrations WHERE migration_id = 100",
        // An id the reference does not have.
        "INSERT INTO effect_sql_migrations (migration_id, name) VALUES (1000, 'Fork')",
    ] {
        let home = home_at(121);
        let conn = Connection::open(home.path().join(FILE_NAME)).unwrap();
        conn.execute_batch(statement).unwrap();
        drop(conn);
        let before = checkpointed_bytes(home.path());
        let error = open_with(home.path(), &migrate_on_open()).unwrap_err();
        assert!(
            matches!(
                error,
                OpenError::Older {
                    migratable: false,
                    ..
                } | OpenError::Newer { .. }
                    | OpenError::Divergent { .. }
            ),
            "{statement}: {error}"
        );
        assert!(error.to_string().contains("not changed"), "{error}");
        assert_eq!(checkpointed_bytes(home.path()), before, "{statement}");
        assert!(backups(home.path()).is_empty(), "{statement}");
    }
}

#[test]
fn a_backup_is_taken_first_and_holds_the_database_as_it_was() {
    let home = home_at(120);
    let before = dump(&Connection::open(home.path().join(FILE_NAME)).unwrap());
    drop(open_with(home.path(), &migrate_on_open()).unwrap());
    let taken = backups(home.path());
    assert_eq!(taken.len(), 1);
    let name = taken[0].file_name().unwrap().to_string_lossy().into_owned();
    assert!(
        name.starts_with("statev2-before-migration-120-to-185-") && name.ends_with(".sqlite"),
        "{name}"
    );
    assert_eq!(dump(&Connection::open(&taken[0]).unwrap()), before);
}

#[test]
fn a_caller_copy_must_exist_and_match_the_database() {
    let home = home_at(121);
    let caller = home.path().join("caller-backup.sqlite");
    let missing = OlderDatabase::Migrate {
        backup: Some(caller.clone()),
    };
    let before = checkpointed_bytes(home.path());
    let error = open_with(home.path(), &missing).unwrap_err();
    assert!(matches!(error, OpenError::BackupFailed { .. }), "{error}");
    assert_eq!(checkpointed_bytes(home.path()), before);

    std::fs::write(&caller, b"the caller's copy").unwrap();
    let error = open_with(home.path(), &missing).unwrap_err();
    assert!(matches!(error, OpenError::BackupFailed { .. }), "{error}");
    assert_eq!(checkpointed_bytes(home.path()), before);

    std::fs::copy(home.path().join(FILE_NAME), &caller).unwrap();
    let conn = open_with(home.path(), &missing).unwrap();
    assert_eq!(ledger(&conn), reference_migrations());
    assert!(backups(home.path()).is_empty());
}

#[test]
fn a_database_cannot_back_itself_up_even_through_a_hard_link() {
    let home = home_at(133);
    let path = home.path().join(FILE_NAME);
    let linked = home.path().join("linked.sqlite");
    std::fs::hard_link(&path, &linked).unwrap();
    let before = checkpointed_bytes(home.path());
    for copy in [&path, &linked] {
        let supplied = OlderDatabase::Migrate {
            backup: Some(copy.to_owned()),
        };
        let error = open_with(home.path(), &supplied).unwrap_err();
        assert!(matches!(error, OpenError::BackupFailed { .. }), "{error}");
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
}

#[test]
fn a_healthy_database_with_the_same_ledger_but_different_rows_is_not_a_backup() {
    let home = home_at(133);
    let path = home.path().join(FILE_NAME);
    let source = Connection::open(&path).unwrap();
    source
        .execute_batch(
            "PRAGMA journal_mode=DELETE;
         CREATE TABLE payload (k TEXT PRIMARY KEY, value BLOB) WITHOUT ROWID;
         INSERT INTO payload VALUES ('one', x'00FF');",
        )
        .unwrap();
    let caller = home.path().join("caller.sqlite");
    source.backup(rusqlite::MAIN_DB, &caller, None).unwrap();
    drop(source);
    Connection::open(&caller)
        .unwrap()
        .execute_batch("UPDATE payload SET value=x'00FE'")
        .unwrap();
    let before = std::fs::read(&path).unwrap();
    let error = open_with(
        home.path(),
        &OlderDatabase::Migrate {
            backup: Some(caller.clone()),
        },
    )
    .unwrap_err();
    assert!(matches!(error, OpenError::BackupFailed { .. }), "{error}");
    assert!(error.to_string().contains("payload"), "{error}");
    // No switch to WAL or write to the database before this validation.
    assert_eq!(std::fs::read(&path).unwrap(), before);
    let conn = Connection::open(&path).unwrap();
    let db = back_up(&conn, &path, home.path(), 133, 185).unwrap();
    std::fs::copy(&caller, &db).unwrap();
    let fresh = back_up(&conn, &path, home.path(), 133, 185).unwrap();
    assert_ne!(db, fresh);
    verify_copy(&conn, &path, &fresh).unwrap();
}

#[test]
fn a_remote_copy_needs_all_committed_wal_frames() {
    let home = home_at(133);
    let path = home.path().join(FILE_NAME);
    let copy = home.path().join("remote.sqlite");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "PRAGMA wal_checkpoint(TRUNCATE);
         PRAGMA wal_autocheckpoint=0;
         CREATE TABLE after_checkpoint (n INTEGER);
         INSERT INTO after_checkpoint VALUES (1);",
    )
    .unwrap();
    std::fs::copy(&path, &copy).unwrap();
    assert!(verify_copy(&conn, &path, &copy).is_err());
    // The remote launcher copies the database and both sidecars.
    for suffix in ["-wal", "-shm"] {
        std::fs::copy(
            home.path().join(format!("{FILE_NAME}{suffix}")),
            home.path().join(format!("remote.sqlite{suffix}")),
        )
        .unwrap();
    }
    verify_copy(&conn, &path, &copy).unwrap();
}

#[test]
fn a_133_home_can_move_and_migrate_with_the_launchers_original_copy() {
    let home = home_at(133);
    let path = home.path().join(FILE_NAME);
    let paths = crate::config::ServerPaths::from_state_dir(home.path())
        .with_database_dir(Some(home.path().join("separate")));
    let copy = home.path().join("original.sqlite");
    let older = OlderDatabase::Migrate {
        backup: Some(copy.clone()),
    };
    let before = checkpointed_bytes(home.path());
    assert!(crate::database_location::prepare_with(&paths, None, &older).is_err());
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert!(!paths.statev2_database().exists());
    let source = Connection::open(&path).unwrap();
    source.backup(rusqlite::MAIN_DB, &copy, None).unwrap();
    drop(source);
    crate::database_location::prepare_with(&paths, None, &older).unwrap();
    let conn = open_with(&paths.database_dir, &older).unwrap();
    assert_eq!(ledger(&conn), reference_migrations());
    assert_eq!(
        ledger(&Connection::open(&copy).unwrap()).last().unwrap().0,
        133
    );
    assert!(backups(&paths.database_dir).is_empty());
}

#[test]
fn a_failing_migration_keeps_the_ones_before_it_and_rolls_itself_back() {
    let home = home_at(121);
    // Migration 129 creates this table; a table already there makes it fail.
    let conn = Connection::open(home.path().join(FILE_NAME)).unwrap();
    conn.execute_batch("CREATE TABLE pending_settle_scripts (thread_id TEXT)")
        .unwrap();
    drop(conn);
    let error = open_with(home.path(), &migrate_on_open()).unwrap_err();
    let OpenError::MigrationFailed {
        at, head, backup, ..
    } = &error
    else {
        panic!("{error}");
    };
    assert_eq!((at.as_str(), *head), ("129_PendingSettleScripts", 128));
    assert!(backup.is_file());
    let conn = Connection::open(home.path().join(FILE_NAME)).unwrap();
    assert_eq!(ledger(&conn), reference_migrations()[..128].to_vec());
    // Nothing of 129 or later: the old search triggers are still there.
    let include: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'orchestration_v2_message_search_thread_include')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(!include);
    drop(conn);
    // The next start picks up from 128.
    let conn = Connection::open(home.path().join(FILE_NAME)).unwrap();
    conn.execute_batch("DROP TABLE pending_settle_scripts")
        .unwrap();
    drop(conn);
    let conn = open_with(home.path(), &migrate_on_open()).unwrap();
    assert_eq!(ledger(&conn), reference_migrations());
}

#[test]
fn a_database_changed_by_another_process_while_migrating_stops_the_run() {
    let home = home_at(121);
    let mut conn = Connection::open(home.path().join(FILE_NAME)).unwrap();
    let failed = run(&mut conn, 120, 133).unwrap_err();
    assert_eq!(
        (failed.at.as_str(), failed.head),
        ("121_AgentFeedbackErrorCode", 120)
    );
    assert_eq!(ledger(&conn).last().unwrap().0, 121);
}

/// Migrates the state directory `T3CODE_MIGRATE_PARITY_DIR` names (a copy of a real home's
/// `userdata`, or one T3 Code wrote), for comparing with the reference's result.
#[test]
#[ignore]
fn migrates_a_copy_of_a_real_home() {
    let Ok(dir) = std::env::var("T3CODE_MIGRATE_PARITY_DIR") else {
        return;
    };
    let started = std::time::Instant::now();
    let conn = open_with(Path::new(&dir), &migrate_on_open()).unwrap();
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
        .unwrap();
    eprintln!(
        "migrated {dir} to {} in {:?}",
        ledger(&conn).last().unwrap().0,
        started.elapsed()
    );
}

#[test]
fn a_copy_of_the_same_levels_is_reused_until_the_database_is_written() {
    let home = home_at(120);
    let path = home.path().join(FILE_NAME);
    let conn = Connection::open(&path).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(50));

    let first = back_up(&conn, &path, home.path(), 120, 133).unwrap();
    let again = back_up(&conn, &path, home.path(), 120, 133).unwrap();
    assert_eq!(first, again);
    assert_eq!(backups(home.path()), vec![first.clone()]);
    // Another level is another copy.
    let other = back_up(&conn, &path, home.path(), 121, 133).unwrap();
    assert_ne!(other, first);

    std::thread::sleep(std::time::Duration::from_millis(50));
    conn.execute_batch("CREATE TABLE written_since (id INTEGER)")
        .unwrap();
    let fresh = back_up(&conn, &path, home.path(), 120, 133).unwrap();
    assert_ne!(fresh, first);
    assert_eq!(backups(home.path()).len(), 3);
}

#[test]
fn a_migration_that_fails_at_every_start_leaves_one_copy() {
    let home = home_at(121);
    // Migration 129 fails on this table, as in the test of a failing migration.
    let conn = Connection::open(home.path().join(FILE_NAME)).unwrap();
    conn.execute_batch("CREATE TABLE pending_settle_scripts (thread_id TEXT)")
        .unwrap();
    drop(conn);
    std::thread::sleep(std::time::Duration::from_millis(50));

    // The first start migrates 122 to 128 and stops; the next two start from 128 and find the
    // copy they are to take is the copy of 128 once, then again.
    open_with(home.path(), &migrate_on_open()).unwrap_err();
    open_with(home.path(), &migrate_on_open()).unwrap_err();
    open_with(home.path(), &migrate_on_open()).unwrap_err();

    let names: Vec<String> = backups(home.path())
        .iter()
        .map(|path| path.file_name().unwrap().to_string_lossy().into_owned())
        .collect();
    assert_eq!(names.len(), 2, "{names:?}");
    assert!(names[0].starts_with("statev2-before-migration-121-to-185-"));
    assert!(names[1].starts_with("statev2-before-migration-128-to-185-"));
}

#[test]
fn a_stored_tool_output_that_is_not_utf8_is_left_alone_and_does_not_stop_migration_133() {
    let home = home_at(132);
    let path = home.path().join(FILE_NAME);
    let conn = Connection::open(&path).unwrap();
    let insert = |id: &str, payload: &str| {
        conn.execute(
            "INSERT INTO orchestration_v2_projection_turn_items
               (turn_item_id, thread_id, run_id, ordinal, type, status, updated_at, payload_json)
             VALUES (?1, 'thread-main', 'run-1', 50, 'dynamic_tool', 'completed', 'now',
                     CAST(?2 AS TEXT))",
            rusqlite::params![id, payload.as_bytes()],
        )
        .unwrap();
    };
    let mut broken = br#"{"id":"broken","type":"dynamic_tool","toolName":"Read","output":{"type":"image","data":"AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEB","note":""#.to_vec();
    broken.extend_from_slice(&[0xff, 0xfe]);
    broken.extend_from_slice(br#""}}"#);
    conn.execute(
        "INSERT INTO orchestration_v2_projection_turn_items
           (turn_item_id, thread_id, run_id, ordinal, type, status, updated_at, payload_json)
         VALUES ('broken', 'thread-main', 'run-1', 49, 'dynamic_tool', 'completed', 'now',
                 CAST(?1 AS TEXT))",
        [&broken],
    )
    .unwrap();
    insert(
        "whole",
        r#"{"id":"whole","type":"dynamic_tool","toolName":"Read","output":{"type":"image","data":"AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEB"}}"#,
    );
    drop(conn);

    let conn = open_with(home.path(), &migrate_on_open()).unwrap();

    assert_eq!(ledger(&conn), reference_migrations());
    let left: Vec<u8> = conn
        .query_row(
            "SELECT CAST(payload_json AS BLOB) FROM orchestration_v2_projection_turn_items WHERE turn_item_id = 'broken'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(left, broken);
    let whole: String = conn
        .query_row(
            "SELECT payload_json FROM orchestration_v2_projection_turn_items WHERE turn_item_id = 'whole'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(!whole.contains("AQEBAQEB"), "{whole}");
}

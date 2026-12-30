use super::*;
use crate::{
    auth_service::AuthService,
    config::{LiveBackupConfig, RuntimeConfig},
    AppState, Event,
};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use tempfile::TempDir;

/// A home whose state directory and database directory are apart, as on a devpod whose
/// home is on a network file system and whose databases are on local disk.
struct Home {
    _root: TempDir,
    state_dir: PathBuf,
    database_dir: PathBuf,
    /// The default live backup directory for a separate database dir.
    live: PathBuf,
}

fn home() -> Home {
    let root = tempfile::tempdir().unwrap();
    let base = root.path().canonicalize().unwrap();
    let state_dir = base.join("userdata");
    std::fs::create_dir_all(&state_dir).unwrap();
    Home {
        live: state_dir.join("backups").join("live"),
        database_dir: base.join("local").join("databases"),
        state_dir,
        _root: root,
    }
}

impl Home {
    async fn open(&self, database_dir: Option<&Path>) -> Arc<AppState> {
        AppState::with_config(
            &self.state_dir,
            Vec::new(),
            AuthService::new(),
            RuntimeConfig {
                database_dir: database_dir.map(Path::to_path_buf),
                live_backup: LiveBackupConfig::default(),
                ..Default::default()
            },
        )
        .await
        .unwrap()
    }

    async fn open_separate(&self) -> Arc<AppState> {
        self.open(Some(&self.database_dir)).await
    }

    /// Names in the state directory (not below it) that start with `prefix`.
    fn state_files(&self, prefix: &str) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(&self.state_dir)
            .unwrap()
            .flatten()
            .filter_map(|entry| entry.file_name().into_string().ok())
            .filter(|name| name.starts_with(prefix))
            .collect();
        names.sort();
        names
    }
}

fn thread(id: &str) -> Event {
    Event::ThreadCreated(
        serde_json::from_value(json!({
            "id": id, "project_id": "p1", "title": id, "cwd": "/tmp",
            "status": "idle", "messages": [], "runs": [], "created_at": 1,
            "archived": false, "settled": false, "snoozed_until": null,
            "pinned": false, "unread": false, "tags": []
        }))
        .unwrap(),
    )
}

fn is_database_file(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| DATABASES.iter().any(|database| name.starts_with(database)))
}

fn files_below(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            if entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                pending.push(entry.path());
            } else {
                found.push(entry.path());
            }
        }
    }
    found
}

#[tokio::test]
async fn every_database_file_is_in_the_database_dir() {
    let home = home();
    let state = home.open_separate().await;
    state.commit_now(thread("t1")).unwrap();
    crate::storage_cleanup::maintain_database_now(&state, false)
        .await
        .unwrap();
    let crate::rpc_protocol::Reply::Chunk(reply) =
        crate::rpc::dispatch(&state, "server.getDatabaseStorage", &json!({})).await
    else {
        panic!("server.getDatabaseStorage did not answer with a chunk");
    };
    assert_eq!(
        reply[0]["canReclaimIncremental"],
        reply[0]["incrementalVacuumEnabled"]
    );
    assert_eq!(reply[0]["canReclaim"], true);
    let mode = if reply[0]["incrementalVacuumEnabled"] == true {
        "online"
    } else {
        "next-start"
    };
    assert_eq!(reply[0]["reclaimMode"], mode);
    assert_eq!(
        reply[0]["databaseDir"],
        json!(home.database_dir.display().to_string())
    );
    assert_eq!(
        reply[0]["liveBackup"]["directory"],
        json!(home.live.display().to_string())
    );

    #[cfg(target_os = "linux")]
    {
        // Nothing this process holds open below the state directory is a database.
        let open: Vec<PathBuf> = std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .flatten()
            .filter_map(|fd| std::fs::read_link(fd.path()).ok())
            .collect();
        let open_in_state: Vec<_> = open
            .iter()
            .filter(|path| path.starts_with(&home.state_dir) && is_database_file(path))
            .collect();
        assert!(open_in_state.is_empty(), "{open_in_state:?}");
        assert!(open
            .iter()
            .any(|path| path == &home.database_dir.join(crate::statev2::FILE_NAME)));
    }
    // Check the files on disk on every supported platform.
    let in_state: Vec<_> = files_below(&home.state_dir)
        .into_iter()
        .filter(|path| is_database_file(path))
        .collect();
    assert!(in_state.is_empty(), "{in_state:?}");
    for name in DATABASES {
        assert!(home.database_dir.join(name).is_file(), "{name}");
    }
    #[cfg(unix)]
    {
        let mode = std::fs::metadata(&home.database_dir)
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o700);
    }
    drop(state);

    // The next start reads the thread back from there.
    let state = home.open_separate().await;
    assert!(state.store_now().threads.contains_key("t1"));
}

#[tokio::test]
async fn a_separate_database_dir_takes_the_state_dirs_databases() {
    let home = home();
    {
        let state = home.open(None).await;
        state.commit_now(thread("t1")).unwrap();
    }
    assert!(home.state_dir.join(crate::statev2::FILE_NAME).is_file());

    let state = home.open_separate().await;
    assert!(state.store_now().threads.contains_key("t1"));
    for name in DATABASES {
        assert!(home.database_dir.join(name).is_file(), "{name}");
        assert!(!home.state_dir.join(name).exists(), "{name}");
        let moved = home.state_files(&format!("{name}.moved-"));
        assert_eq!(moved.len(), 1, "{moved:?}");
    }
    assert!(home.state_files("statev2.sqlite-").is_empty());
}

#[test]
fn an_unsupported_database_is_never_moved_or_restored() {
    for location in ["source", "destination", "live"] {
        let home = home();
        let paths = ServerPaths::from_state_dir(&home.state_dir)
            .with_database_dir(Some(home.database_dir.clone()));
        let dir = match location {
            "source" => &home.state_dir,
            "destination" => &home.database_dir,
            _ => &home.live,
        };
        std::fs::create_dir_all(dir).unwrap();
        let database = dir.join(crate::statev2::FILE_NAME);
        let conn = crate::statev2::open(dir).unwrap();
        conn.execute_batch(
            "INSERT INTO effect_sql_migrations (migration_id, name) VALUES (999, 'Future')",
        )
        .unwrap();
        drop(conn);
        let before = std::fs::read(&database).unwrap();
        // An existing private store would previously have been moved even
        // when the rejected shared database was already at the destination.
        let private = home.state_dir.join(crate::private_store::FILE_NAME);
        drop(Connection::open(&private).unwrap());
        let error = prepare_with(
            &paths,
            Some(&home.live),
            &OlderDatabase::Migrate { backup: None },
        )
        .unwrap_err();
        assert!(error.to_string().contains("999"), "{location}: {error}");
        assert_eq!(std::fs::read(&database).unwrap(), before);
        assert!(private.is_file());
        assert!(!paths.private_database().exists());
        assert_eq!(paths.statev2_database().exists(), location == "destination");
        assert!(home.state_files("statev2.sqlite.moved-").is_empty());
    }
}

#[test]
fn a_v1_only_home_keeps_its_private_store_in_place() {
    let home = home();
    let paths = ServerPaths::from_state_dir(&home.state_dir)
        .with_database_dir(Some(home.database_dir.clone()));
    let v1 = home.state_dir.join("state.sqlite");
    std::fs::write(&v1, b"legacy database").unwrap();
    let private = home.state_dir.join(crate::private_store::FILE_NAME);
    Connection::open(&private)
        .unwrap()
        .execute_batch("CREATE TABLE saved (value TEXT); INSERT INTO saved VALUES ('keep');")
        .unwrap();
    let before = std::fs::read(&private).unwrap();
    for older in [
        OlderDatabase::Refuse,
        OlderDatabase::Migrate { backup: None },
    ] {
        let error = prepare_with(&paths, Some(&home.live), &older).unwrap_err();
        assert!(matches!(
            error.downcast_ref::<crate::statev2::OpenError>(),
            Some(crate::statev2::OpenError::UnimportedV1 { .. })
        ));
        assert_eq!(std::fs::read(&v1).unwrap(), b"legacy database");
        assert_eq!(std::fs::read(&private).unwrap(), before);
        assert!(!paths.private_database().exists());
        assert!(!paths.statev2_database().exists());
        assert!(home.state_files("ferrum-private.sqlite.moved-").is_empty());
    }
}

#[test]
fn aliases_cannot_retire_or_overwrite_the_database() {
    let home = home();
    drop(crate::statev2::open(&home.state_dir).unwrap());
    let alias = home.state_dir.join("..").join("userdata");
    let paths = ServerPaths::from_state_dir(&home.state_dir);
    let before = std::fs::read(paths.statev2_database()).unwrap();
    let aliased = paths.clone().with_database_dir(Some(alias.clone()));
    assert!(prepare(&aliased, None).is_err());
    assert!(prepare(&paths, Some(&alias)).is_err());
    let live = LiveBackup::new(home.state_dir.clone(), alias, Duration::from_secs(900));
    assert!(live.run_once().is_err());
    #[cfg(unix)]
    {
        let link = home.state_dir.with_file_name("alias");
        std::os::unix::fs::symlink(&home.state_dir, &link).unwrap();
        assert!(prepare(&paths.clone().with_database_dir(Some(link)), None).is_err());
    }
    assert_eq!(std::fs::read(paths.statev2_database()).unwrap(), before);
    assert!(home.state_files("statev2.sqlite.moved-").is_empty());
}

#[test]
fn an_interrupted_move_only_retires_matching_source_files() {
    let home = home();
    let paths = ServerPaths::from_state_dir(&home.state_dir)
        .with_database_dir(Some(home.database_dir.clone()));
    std::fs::create_dir_all(&home.database_dir).unwrap();
    let source = writable_database(&home.state_dir);
    copy_snapshot(&source, &paths.statev2_database()).unwrap();
    drop(source);
    let old = home.state_dir.join(crate::statev2::FILE_NAME);
    let target = paths.statev2_database();
    let conn = Connection::open(&target).unwrap();
    conn.execute_batch("UPDATE tally SET total=123").unwrap();
    drop(conn);
    assert!(prepare(&paths, None).is_err());
    assert!(old.is_file());
    let conn = Connection::open(&target).unwrap();
    conn.execute_batch("UPDATE tally SET total=0").unwrap();
    drop(conn);
    assert_eq!(prepare(&paths, None).unwrap(), Prepared::Existing);
    assert!(!old.exists());
    assert!(target.is_file());
    assert_eq!(home.state_files("statev2.sqlite.moved-").len(), 1);
}

#[tokio::test]
async fn a_lost_database_dir_is_restored_from_the_live_backup() {
    let home = home();
    {
        let state = home.open_separate().await;
        state.commit_now(thread("t1")).unwrap();
        let backup = state.live_backup.clone().unwrap();
        assert_eq!(backup.run_once().unwrap(), Ran::Written);
    }
    let manifest = Manifest::read(&home.live).unwrap();
    assert!(manifest.last_event_sequence > 0);
    assert!(manifest.migration_head > 0);
    // The pod was recreated: local disk is empty.
    std::fs::remove_dir_all(&home.database_dir).unwrap();

    let state = home.open_separate().await;
    assert!(state.store_now().threads.contains_key("t1"));
    for name in DATABASES {
        assert!(home.database_dir.join(name).is_file(), "{name}");
    }
}

#[tokio::test]
async fn a_damaged_live_backup_is_refused() {
    let home = home();
    {
        let state = home.open_separate().await;
        state.commit_now(thread("t1")).unwrap();
        state.live_backup.clone().unwrap().run_once().unwrap();
    }
    std::fs::remove_dir_all(&home.database_dir).unwrap();
    // Scribble over the copy's pages after the first, keeping its header.
    let copy = home.live.join(crate::statev2::FILE_NAME);
    let original = std::fs::read(&copy).unwrap();
    let mut bytes = original.clone();
    assert!(bytes.len() > 8 * 4096);
    for byte in &mut bytes[4096..8 * 4096] {
        *byte = 0x5a;
    }
    std::fs::write(&copy, &bytes).unwrap();
    assert!(verified(&copy).is_err());

    let paths = ServerPaths::from_state_dir(&home.state_dir)
        .with_database_dir(Some(home.database_dir.clone()));
    let cause = verified(&copy).unwrap_err().to_string();
    let error = prepare(&paths, Some(&home.live)).unwrap_err();
    assert!(format!("{error:#}").contains(&cause), "{error:#}");
    // A normal start must stop too: an empty database would overwrite the
    // user's only remaining backup on the first interval or clean shutdown.
    let error = AppState::with_config(
        &home.state_dir,
        Vec::new(),
        AuthService::new(),
        RuntimeConfig {
            database_dir: Some(home.database_dir.clone()),
            ..Default::default()
        },
    )
    .await
    .err()
    .expect("a corrupt backup must block startup");
    assert!(format!("{error:#}").contains(&cause), "{error:#}");
    for name in DATABASES {
        assert!(!home.database_dir.join(name).exists());
    }
    assert_eq!(std::fs::read(&copy).unwrap(), bytes);
    std::fs::write(&copy, original).unwrap();
    let state = home.open_separate().await;
    assert!(state.store_now().threads.contains_key("t1"));
    assert_eq!(
        state.live_backup.as_ref().unwrap().run_once().unwrap(),
        Ran::Written
    );
}

fn backed_up_home() -> (Home, ServerPaths) {
    let home = home();
    let paths = ServerPaths::from_state_dir(&home.state_dir)
        .with_database_dir(Some(home.database_dir.clone()));
    std::fs::create_dir_all(&home.database_dir).unwrap();
    drop(writable_database(&home.live));
    drop(crate::private_store::PrivateStore::open(&home.live).unwrap());
    Connection::open(home.live.join(DATABASES[1]))
        .unwrap()
        .execute(
            "INSERT INTO private_projects(project_id, sequence) VALUES ('keep', 47)",
            [],
        )
        .unwrap();
    (home, paths)
}

#[test]
fn restore_resumes_after_either_file_and_preserves_the_existing_half() {
    for name in DATABASES {
        let (home, paths) = backed_up_home();
        let existing = home.database_dir.join(name);
        copy_snapshot(&verified(&home.live.join(name)).unwrap(), &existing).unwrap();
        let original = identity(&existing).unwrap();
        assert!(matches!(
            prepare(&paths, Some(&home.live)).unwrap(),
            Prepared::Restored { .. }
        ));
        assert_eq!(identity(&existing).unwrap(), original);
        for file in DATABASES {
            let backup = home.live.join(file);
            crate::statev2::migrate::verify_copy(
                &verified(&backup).unwrap(),
                &backup,
                &home.database_dir.join(file),
            )
            .unwrap();
        }
        assert_eq!(
            prepare(&paths, Some(&home.live)).unwrap(),
            Prepared::Existing
        );
    }
}

#[test]
fn restoration_never_mixes_unrelated_existing_files() {
    for (index, name) in DATABASES.iter().enumerate() {
        let (home, paths) = backed_up_home();
        let existing = home.database_dir.join(name);
        copy_snapshot(&verified(&home.live.join(name)).unwrap(), &existing).unwrap();
        let change = [
            "UPDATE tally SET total=123",
            "UPDATE private_projects SET sequence=123",
        ][index];
        Connection::open(&existing)
            .unwrap()
            .execute(change, [])
            .unwrap();
        let before = std::fs::read(&existing).unwrap();
        let error = prepare(&paths, Some(&home.live)).unwrap_err();
        assert!(
            format!("{error:#}").contains("the copy differs"),
            "{error:#}"
        );
        assert_eq!(std::fs::read(&existing).unwrap(), before);
        assert!(!home.database_dir.join(DATABASES[1 - index]).exists());
    }
}

#[test]
fn a_damaged_private_backup_cannot_publish_a_shared_database() {
    let (home, paths) = backed_up_home();
    let private = home.live.join(DATABASES[1]);
    let original = std::fs::read(&private).unwrap();
    for broken in [b"bad sqlite file".as_slice(), b""] {
        std::fs::write(&private, broken).unwrap();
        for _ in 0..2 {
            let error = prepare(&paths, Some(&home.live)).unwrap_err();
            assert!(format!("{error:#}").contains(DATABASES[1]), "{error:#}");
            assert!(!paths.statev2_database().exists());
            assert!(!paths.private_database().exists());
            assert_eq!(std::fs::read(&private).unwrap(), broken);
        }
    }
    std::fs::write(&private, original).unwrap();
    assert!(matches!(
        prepare(&paths, Some(&home.live)).unwrap(),
        Prepared::Restored { .. }
    ));
}

#[test]
fn incomplete_restore_cannot_be_claimed_by_a_second_launch_or_a_blank_home() {
    let (home, paths) = backed_up_home();
    let lock = lock_preparation(&home.database_dir).unwrap();
    copy_snapshot(
        &verified(&home.live.join(DATABASES[1])).unwrap(),
        &paths.private_database(),
    )
    .unwrap();
    let error = prepare(&paths, Some(&home.live)).unwrap_err();
    assert!(error.to_string().contains("Cannot lock"));
    drop(lock);
    assert!(prepare(&paths, None).is_err());
    assert!(!paths.statev2_database().exists());
    assert!(matches!(
        prepare(&paths, Some(&home.live)).unwrap(),
        Prepared::Restored { .. }
    ));
}

#[test]
fn a_partial_live_backup_cannot_seed_an_empty_database() {
    let (home, paths) = backed_up_home();
    std::fs::remove_file(home.live.join(DATABASES[0])).unwrap();
    assert!(prepare(&paths, Some(&home.live)).is_err());
    // Even if all database files disappeared, live.json proves this was not a new home.
    std::fs::remove_file(home.live.join(DATABASES[1])).unwrap();
    Manifest::default().write(&home.live).unwrap();
    let error = prepare(&paths, Some(&home.live)).unwrap_err();
    assert!(error.to_string().contains("Incomplete live backup"));
    assert!(!paths.statev2_database().exists());
    assert!(!paths.private_database().exists());
}

#[cfg(unix)]
#[test]
fn unreadable_backup_paths_do_not_trigger_creation() {
    for name in [DATABASES[0], DATABASES[1], ""] {
        let (home, paths) = backed_up_home();
        let path = if name.is_empty() {
            home.live.clone()
        } else {
            home.live.join(name)
        };
        let saved = path.with_file_name("temporarily-offline");
        std::fs::rename(&path, &saved).unwrap();
        std::os::unix::fs::symlink("missing-mount", &path).unwrap();
        let error = prepare(&paths, Some(&home.live)).unwrap_err();
        assert!(
            error.downcast_ref::<std::io::Error>().is_some(),
            "{error:#}"
        );
        assert!(!paths.statev2_database().exists());
        assert!(!paths.private_database().exists());
        std::fs::remove_file(&path).unwrap();
        std::fs::rename(saved, path).unwrap();
        assert!(matches!(
            prepare(&paths, Some(&home.live)).unwrap(),
            Prepared::Restored { .. }
        ));
    }
}

#[test]
fn without_a_database_dir_a_missing_database_is_restored_when_a_backup_dir_is_named() {
    let home = home();
    let paths = ServerPaths::from_state_dir(&home.state_dir);
    drop(crate::statev2::open(&home.state_dir).unwrap());
    let backup = LiveBackup::new(
        home.state_dir.clone(),
        home.live.clone(),
        Duration::from_secs(900),
    );
    backup.run_once().unwrap();
    // Older manifests name both databases unconditionally, even in a shared-only home.
    let manifest: Value =
        serde_json::from_slice(&std::fs::read(home.live.join(LIVE_MANIFEST)).unwrap()).unwrap();
    assert_eq!(manifest["files"], json!(DATABASES));
    assert!(!home.live.join(DATABASES[1]).exists());
    std::fs::remove_file(home.state_dir.join(crate::statev2::FILE_NAME)).unwrap();
    for suffix in ["-wal", "-shm"] {
        let _ = std::fs::remove_file(home.state_dir.join(format!("statev2.sqlite{suffix}")));
    }
    assert!(matches!(
        prepare(&paths, Some(&home.live)).unwrap(),
        Prepared::Restored { .. }
    ));
    assert!(home.state_dir.join(crate::statev2::FILE_NAME).is_file());
    // A forgotten external location cannot silently fork the same environment.
    std::fs::remove_file(home.state_dir.join(crate::statev2::FILE_NAME)).unwrap();
    let error = prepare(&paths, None).unwrap_err();
    assert!(error.to_string().contains("--database-dir"));
    assert!(!paths.statev2_database().exists());
}

#[test]
fn an_empty_database_location_cannot_hide_an_old_one() {
    for marker in [
        "statev2.sqlite.moved-20261230T000000Z",
        "ferrum-private.sqlite.moved-20261230T000000Z",
        "backups/live/live.json",
        "backups/live/statev2.sqlite",
        "backups/live/ferrum-private.sqlite",
        "statev2.sqlite-wal",
        "ferrum-private.sqlite-journal",
    ] {
        let home = home();
        let paths = ServerPaths::from_state_dir(&home.state_dir);
        let marker = home.state_dir.join(marker);
        std::fs::create_dir_all(marker.parent().unwrap()).unwrap();
        std::fs::write(&marker, b"original").unwrap();
        assert!(prepare(&paths, None).is_err(), "{}", marker.display());
        assert!(!paths.statev2_database().exists());
        assert_eq!(std::fs::read(&marker).unwrap(), b"original");
        std::fs::remove_file(marker).unwrap();
        assert_eq!(prepare(&paths, None).unwrap(), Prepared::New);
    }
}

#[tokio::test]
async fn separate_database_ownership_precedes_relocation_and_outlives_preparation() {
    use crate::server_runtime::{ServerAlreadyRunningError, ServerOwnership, RUNTIME_STATE_FILE};

    let home = home();
    let runtime = home.database_dir.join(RUNTIME_STATE_FILE);
    let other = ServerOwnership::acquire(&runtime).unwrap();
    drop(crate::statev2::open(&home.state_dir).unwrap());
    let err = AppState::with_config(
        &home.state_dir,
        Vec::new(),
        AuthService::new(),
        RuntimeConfig {
            database_dir: Some(home.database_dir.clone()),
            ..Default::default()
        },
    )
    .await
    .err()
    .expect("another owner must prevent the move");
    assert!(err.is::<ServerAlreadyRunningError>(), "{err:#}");
    assert!(home.state_dir.join(DATABASES[0]).exists());
    assert!(!home.database_dir.join(DATABASES[0]).exists());
    drop(other);

    let state = home.open_separate().await;
    assert!(!runtime.exists());
    assert!(ServerOwnership::acquire(&runtime)
        .unwrap_err()
        .is::<ServerAlreadyRunningError>());
    drop(state);
    drop(ServerOwnership::acquire(&runtime).unwrap());
    let original = ServerPaths::from_state_dir(&home.state_dir);
    assert!(prepare(&original, None)
        .unwrap_err()
        .to_string()
        .contains("--database-dir"));
    assert!(!original.statev2_database().exists());
    drop(home.open_separate().await);
}

/// A database the test writes to on its own connection, in the database dir.
fn writable_database(dir: &Path) -> Connection {
    std::fs::create_dir_all(dir).unwrap();
    let conn = crate::statev2::open(dir).unwrap();
    conn.execute_batch(
        "CREATE TABLE ticks (n INTEGER PRIMARY KEY, pad BLOB);
         CREATE TABLE tally (total INTEGER NOT NULL);
         INSERT INTO tally VALUES (0);",
    )
    .unwrap();
    conn
}

fn tick(conn: &mut Connection) {
    let transaction = conn.transaction().unwrap();
    transaction
        .execute("INSERT INTO ticks (pad) VALUES (randomblob(1024))", [])
        .unwrap();
    transaction
        .execute("UPDATE tally SET total = total + 1", [])
        .unwrap();
    transaction.commit().unwrap();
}

#[test]
fn the_live_backup_copies_one_consistent_snapshot_while_writes_go_on() {
    let root = tempfile::tempdir().unwrap();
    let database_dir = root.path().join("db");
    let mut conn = writable_database(&database_dir);
    for _ in 0..3000 {
        tick(&mut conn);
    }
    let stop = Arc::new(AtomicBool::new(false));
    let written = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let writer = {
        let (stop, written) = (stop.clone(), written.clone());
        std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                tick(&mut conn);
                written.fetch_add(1, Ordering::Relaxed);
            }
        })
    };
    // Slow, small steps, so the copy spans many of the writer's commits.
    let backup = LiveBackup::new(
        database_dir.clone(),
        root.path().join("live"),
        Duration::from_secs(900),
    )
    .with_pace(Pace {
        pages_per_step: 8,
        pause: Duration::from_millis(5),
    });
    let before = written.load(Ordering::Relaxed);
    assert_eq!(backup.run_once().unwrap(), Ran::Written);
    let during = written.load(Ordering::Relaxed) - before;
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();
    // The writer went on committing while the copy read its snapshot: it was not held.
    assert!(during >= 5, "only {during} commits during the copy");

    let copy = verified(&root.path().join("live").join(crate::statev2::FILE_NAME)).unwrap();
    let (rows, total): (i64, i64) = copy
        .query_row(
            "SELECT (SELECT count(*) FROM ticks), (SELECT total FROM tally)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(rows, total);
    assert!(rows >= 3000);
    assert!(Manifest::read(&root.path().join("live")).is_some());
}

#[test]
fn the_live_backup_skips_an_interval_with_no_new_commit() {
    let root = tempfile::tempdir().unwrap();
    let database_dir = root.path().join("db");
    let mut conn = writable_database(&database_dir);
    drop(crate::private_store::PrivateStore::open(&database_dir).unwrap());
    let live = root.path().join("live");
    let backup = LiveBackup::new(database_dir.clone(), live.clone(), Duration::from_secs(900));

    assert_eq!(backup.run_once().unwrap(), Ran::Written);
    for name in DATABASES {
        assert!(live.join(name).is_file(), "{name}");
    }
    let first = Manifest::read(&live).unwrap();
    assert_eq!(backup.run_once().unwrap(), Ran::Unchanged);
    assert_eq!(Manifest::read(&live).unwrap(), first);
    assert_eq!(backup.status_json()["writtenAt"], json!(first.written_at));

    tick(&mut conn);
    assert_eq!(backup.run_once().unwrap(), Ran::Written);
    assert_eq!(backup.run_once().unwrap(), Ran::Unchanged);
    // A copy that went missing is written again, commits or not.
    std::fs::remove_file(live.join(crate::private_store::FILE_NAME)).unwrap();
    assert_eq!(backup.run_once().unwrap(), Ran::Written);
    assert!(live.join(crate::private_store::FILE_NAME).is_file());
}

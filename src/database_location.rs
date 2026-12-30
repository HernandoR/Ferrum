//! Fork addition: the databases in a directory of their own (`--database-dir`), and a live
//! backup of them (docs/shared-store.md 2.7).
//!
//! `statev2.sqlite` and `ferrum-private.sqlite` can live apart from the state directory, for
//! example on local disk while the home stays on a network file system, where one stalled
//! write delays later commits. At start-up, after checking the source ledger,
//! [`prepare`] fills a database directory that has no `statev2.sqlite`: it moves the
//! state directory's databases there, or restores the live backup's, or leaves it for a new
//! one. While the server runs, [`LiveBackup`] copies the databases to the live backup
//! directory at an interval and once more at a clean shutdown, so losing the database
//! directory loses at most one interval.
//!
//! Every copy uses SQLite's backup API from one read snapshot, so it is consistent while the
//! server goes on writing, and is written under a temporary name, synced, then renamed.

use crate::config::ServerPaths;
use crate::statev2::OlderDatabase;
use anyhow::Context;
use rusqlite::{backup::StepResult, Connection, OpenFlags};
use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

/// What the live backup writes beside its copies once they are complete.
pub const LIVE_MANIFEST: &str = "live.json";
/// Moves and live backups copy the shared database first. Restore publishes it last.
const DATABASES: [&str; 2] = [crate::statev2::FILE_NAME, crate::private_store::FILE_NAME];

/// A different spelling (or even a hard link) need not be a separate copy.
/// Resolve the object behind the path, following directory links and junctions.
#[cfg(unix)]
fn identity(path: &Path) -> std::io::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let meta = std::fs::metadata(path)?;
    Ok((meta.dev(), meta.ino()))
}

#[cfg(windows)]
fn identity(path: &Path) -> std::io::Result<(u32, u32, u32)> {
    use std::os::windows::{fs::OpenOptionsExt, io::AsRawHandle};
    use windows_sys::Win32::Storage::FileSystem::{
        GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION, FILE_FLAG_BACKUP_SEMANTICS,
    };
    let file = std::fs::OpenOptions::new()
        .access_mode(0)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)?;
    let mut info = std::mem::MaybeUninit::<BY_HANDLE_FILE_INFORMATION>::uninit();
    // SAFETY: the file owns the handle, and a successful call initializes info.
    let info = unsafe {
        if GetFileInformationByHandle(file.as_raw_handle(), info.as_mut_ptr()) == 0 {
            return Err(std::io::Error::last_os_error());
        }
        info.assume_init()
    };
    Ok((
        info.dwVolumeSerialNumber,
        info.nFileIndexHigh,
        info.nFileIndexLow,
    ))
}

#[cfg(not(any(unix, windows)))]
fn identity(path: &Path) -> std::io::Result<PathBuf> {
    path.canonicalize()
}

pub(crate) fn require_distinct(a: &Path, b: &Path) -> anyhow::Result<()> {
    anyhow::ensure!(
        identity(a)? != identity(b)?,
        "{} and {} refer to the same location. Choose separate paths.",
        a.display(),
        b.display()
    );
    Ok(())
}

/// The longest a clean shutdown waits for the last live backup. A launcher that restarts the
/// server gives it 10 s after SIGTERM; the periodic copy already holds all but the last
/// interval, so a slow final copy is skipped rather than waited for.
pub const SHUTDOWN_BACKUP_LIMIT: Duration = Duration::from_secs(5);

/// How a copy is spread out in time.
#[derive(Clone, Copy, Debug)]
pub struct Pace {
    /// Pages copied per step.
    pub pages_per_step: i32,
    /// The rest between steps.
    pub pause: Duration,
}

impl Pace {
    /// As fast as possible: nothing else is running yet (start-up).
    pub const UNPACED: Pace = Pace {
        pages_per_step: -1,
        pause: Duration::ZERO,
    };
    /// The live backup: 4 MiB a step at the default 4 KiB page, then a short rest, so the
    /// copy shares the disk and the CPU with the server. The server's writer never waits
    /// for it: the copy reads one WAL snapshot, and a reader does not block a writer.
    pub const LIVE: Pace = Pace {
        pages_per_step: 1024,
        pause: Duration::from_millis(25),
    };
}

/// One copy of a database with the backup API, from a read snapshot of `source`.
struct Copy<'a> {
    source: &'a Connection,
    pace: Pace,
    stop: Option<&'a AtomicBool>,
}

impl Copy<'_> {
    /// Copies the snapshot to `target` through `<target>.partial`: synced, then renamed into
    /// place and the directory synced. The copy is in rollback-journal mode, so it reads
    /// without a `-shm` beside it.
    fn to(&self, target: &Path) -> anyhow::Result<()> {
        let directory = target.parent().unwrap_or(Path::new("."));
        std::fs::create_dir_all(directory)?;
        let partial = sibling(target, ".partial");
        for leftover in [
            partial.clone(),
            sibling(&partial, "-journal"),
            sibling(&partial, "-wal"),
            sibling(&partial, "-shm"),
        ] {
            let _ = std::fs::remove_file(leftover);
        }
        let result = self.write(&partial);
        if result.is_err() {
            let _ = std::fs::remove_file(&partial);
            return result;
        }
        std::fs::File::open(&partial)?.sync_all()?;
        std::fs::rename(&partial, target)?;
        sync_dir(directory);
        Ok(())
    }

    fn write(&self, partial: &Path) -> anyhow::Result<()> {
        let mut target = Connection::open(partial)?;
        {
            let backup = rusqlite::backup::Backup::new(self.source, &mut target)?;
            loop {
                if self.stop.is_some_and(|stop| stop.load(Ordering::Relaxed)) {
                    anyhow::bail!("stopped before the copy finished");
                }
                match backup.step(self.pace.pages_per_step)? {
                    StepResult::Done => break,
                    StepResult::More => std::thread::sleep(self.pace.pause),
                    StepResult::Busy | StepResult::Locked => {
                        std::thread::sleep(self.pace.pause.max(Duration::from_millis(10)))
                    }
                    _ => std::thread::sleep(self.pace.pause.max(Duration::from_millis(10))),
                }
            }
        }
        let _: String = target.query_row("PRAGMA journal_mode = DELETE", [], |row| row.get(0))?;
        target.close().map_err(|(_, error)| error)?;
        Ok(())
    }
}

/// `path` with `suffix` added to its file name.
fn sibling(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

fn sync_dir(directory: &Path) {
    if let Ok(dir) = std::fs::File::open(directory) {
        let _ = dir.sync_all();
    }
}

/// Publish a standalone SQLite backup, including committed WAL frames, using
/// the same durable temporary-file protocol as a move or live backup.
pub(crate) fn copy_snapshot(source: &Connection, target: &Path) -> anyhow::Result<()> {
    let _snapshot = Snapshot::begin(source)?;
    Copy {
        source,
        pace: Pace::UNPACED,
        stop: None,
    }
    .to(target)
}

fn utc_stamp() -> String {
    time::OffsetDateTime::now_utc()
        .format(time::macros::format_description!(
            "[year][month][day]T[hour][minute][second]Z"
        ))
        .unwrap_or_else(|_| "unknown".into())
}

/// Holds `connection` on one read snapshot until dropped: a backup from it then copies that
/// snapshot, however much the server writes meanwhile, instead of restarting.
struct Snapshot<'a>(&'a Connection);

impl<'a> Snapshot<'a> {
    fn begin(connection: &'a Connection) -> rusqlite::Result<Self> {
        connection.execute_batch("BEGIN DEFERRED")?;
        let snapshot = Self(connection);
        let _: i64 =
            connection.query_row("SELECT count(*) FROM sqlite_schema", [], |row| row.get(0))?;
        Ok(snapshot)
    }
}

impl Drop for Snapshot<'_> {
    fn drop(&mut self) {
        let _ = self.0.execute_batch("COMMIT");
    }
}

/// Whether the database at `path` opens and passes `PRAGMA integrity_check`.
fn verified(path: &Path) -> anyhow::Result<Connection> {
    // SQLite accepts an empty file as a new database, including for integrity_check.
    anyhow::ensure!(path.metadata()?.len() > 0, "{} is empty", path.display());
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    let mut statement = conn.prepare("PRAGMA integrity_check")?;
    let problems: Vec<String> = statement
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    drop(statement);
    if problems != ["ok"] {
        anyhow::bail!(
            "integrity_check failed: {}",
            problems.into_iter().take(5).collect::<Vec<_>>().join("; ")
        );
    }
    Ok(conn)
}

/// A broken link or an inaccessible entry is not a missing backup. Check
/// the live directory itself too: its children all look absent if it dangles.
fn checked_metadata(path: &Path) -> anyhow::Result<Option<std::fs::Metadata>> {
    match path.symlink_metadata() {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).with_context(|| format!("Cannot inspect {}", path.display())),
        Ok(entry) if entry.is_symlink() => path
            .metadata()
            .map(Some)
            .with_context(|| format!("Cannot read {}", path.display())),
        Ok(entry) => Ok(Some(entry)),
    }
}

fn database_present(path: &Path) -> anyhow::Result<bool> {
    let Some(metadata) = checked_metadata(path)? else {
        return Ok(false);
    };
    anyhow::ensure!(metadata.is_file(), "{} is not a file", path.display());
    Ok(true)
}

/// Two homes can point at the same database directory. Take the same ownership
/// lock as a server using that directory as its home, before any move or replay.
/// No runtime descriptor is ever published at the second location.
pub(crate) fn claim_database_dir(
    paths: &ServerPaths,
) -> anyhow::Result<Option<crate::server_runtime::ServerOwnership>> {
    if !paths.database_dir_is_separate() {
        return Ok(None);
    }
    require_distinct(&paths.state_dir, &paths.database_dir)?;
    crate::server_runtime::ServerOwnership::acquire(
        paths
            .database_dir
            .join(crate::server_runtime::RUNTIME_STATE_FILE),
    )
    .map(Some)
}

/// Missing databases alone are insufficient evidence of a new installation.
/// Dropping an old --database-dir setting must not quietly fork the history.
fn check_fresh_destination(paths: &ServerPaths) -> anyhow::Result<()> {
    let live = paths.state_dir.join("backups").join("live");
    if let Some(meta) = checked_metadata(&live)? {
        anyhow::ensure!(
            meta.is_dir(),
            "{} is not a backup directory",
            live.display()
        );
        for name in [DATABASES[0], DATABASES[1], LIVE_MANIFEST] {
            anyhow::ensure!(
                checked_metadata(&live.join(name))?.is_none(),
                "Found a previous live backup in {}. Set --database-dir to the original database directory or explicitly configure --database-live-backup-dir to restore it.",
                live.display()
            );
        }
    }
    if paths.state_dir.try_exists()? {
        for entry in std::fs::read_dir(&paths.state_dir)? {
            let name = entry?.file_name();
            let name = name.to_string_lossy();
            anyhow::ensure!(
                !name.starts_with("statev2.sqlite.moved-") && !name.starts_with("ferrum-private.sqlite.moved-"),
                "Databases in {} were moved. Set --database-dir to the original database directory before starting.",
                paths.state_dir.display()
            );
        }
    }
    for db in DATABASES {
        for suffix in ["-wal", "-journal", "-shm"] {
            let file = paths.database_dir.join(format!("{db}{suffix}"));
            anyhow::ensure!(
                checked_metadata(&file)?.is_none(),
                "Database missing but {} is present. Recover the database and its sidecars together before starting.",
                file.display()
            );
        }
    }
    Ok(())
}

/// ServerOwnership serializes launches on the same home. Two homes can also
/// point at one separate database directory. Protect the check and both publishes.
fn lock_preparation(dir: &Path) -> anyhow::Result<std::fs::File> {
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join(".ferrum-prepare.lock"))?;
    lock.try_lock()
        .with_context(|| format!("Cannot lock {} for database preparation", dir.display()))?;
    Ok(lock)
}

/// How [`prepare`] found the database directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Prepared {
    /// It held `statev2.sqlite` already.
    Existing,
    /// The state directory's databases were moved there.
    Moved { took: Duration },
    /// The live backup's copies were restored there.
    Restored { from: PathBuf, took: Duration },
    /// Nothing to move or restore: the server creates a new database.
    New,
}

/// Start-up, before the database is opened: fills a database directory that has no
/// `statev2.sqlite` (module docs). Run while this process owns the home.
pub fn prepare(paths: &ServerPaths, live_backup: Option<&Path>) -> anyhow::Result<Prepared> {
    prepare_with(paths, live_backup, &OlderDatabase::Refuse)
}

pub(crate) fn prepare_with(
    paths: &ServerPaths,
    live_backup: Option<&Path>,
    older: &OlderDatabase,
) -> anyhow::Result<Prepared> {
    crate::config::create_private_dir(&paths.database_dir)?;
    if paths.database_dir_is_separate() && paths.state_dir.try_exists()? {
        require_distinct(&paths.state_dir, &paths.database_dir)?;
    }
    if let Some(live) = live_backup {
        if let Some(entry) = checked_metadata(live)? {
            anyhow::ensure!(
                entry.is_dir(),
                "{} is not a backup directory",
                live.display()
            );
            require_distinct(&paths.database_dir, live)?;
        }
    }
    let _lock = (paths.database_dir_is_separate() || live_backup.is_some())
        .then(|| lock_preparation(&paths.database_dir))
        .transpose()?;
    Preparation {
        paths,
        live_backup,
        stamp: utc_stamp(),
    }
    .run(older)
}

struct Preparation<'a> {
    paths: &'a ServerPaths,
    live_backup: Option<&'a Path>,
    stamp: String,
}

impl Preparation<'_> {
    fn run(&self, older: &OlderDatabase) -> anyhow::Result<Prepared> {
        let started = Instant::now();
        let separate = self.paths.database_dir_is_separate();
        let target = |name: &str| self.paths.database_dir.join(name);
        let old = |name: &str| self.paths.state_dir.join(name);
        let mut outcome = Prepared::Existing;
        let shared = DATABASES[0];
        let destination = target(shared);
        let original = old(shared);
        let has_destination = database_present(&destination)?;
        let has_original = separate && database_present(&original)?;
        // An interrupted move can leave two copies. Check both before taking
        // either one out of service, and never mix unrelated private stores.
        if has_destination {
            crate::statev2::migration_from(&destination, older)?;
        }
        if has_original {
            Self::check_source(&original, older)?;
        }
        let has_private = database_present(&self.paths.private_database())?;
        let old_private = old(DATABASES[1]);
        let has_old_private = separate && database_present(&old_private)?;
        if !has_original && (!has_destination || !has_private) {
            if let Some(from) =
                self.restore(older, has_destination, has_private, has_old_private)?
            {
                return Ok(Prepared::Restored {
                    from,
                    took: started.elapsed(),
                });
            }
        }
        if separate {
            for name in DATABASES {
                let (from, to) = (old(name), target(name));
                if database_present(&from)? && database_present(&to)? {
                    let source =
                        Connection::open_with_flags(&from, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
                    crate::statev2::migrate::verify_copy(&source, &from, &to).map_err(|error| {
                        anyhow::anyhow!(
                            "Cannot resume a move from {} to {}: {error:#}",
                            from.display(),
                            to.display()
                        )
                    })?;
                }
            }
        }
        if !has_destination {
            outcome = if has_original {
                anyhow::ensure!(
                    !has_private || has_old_private,
                    "Cannot move {} beside an unrelated private database in {}",
                    original.display(),
                    self.paths.database_dir.display()
                );
                self.move_in(DATABASES[0])?;
                Prepared::Moved {
                    took: Duration::ZERO,
                }
            } else {
                crate::statev2::check_new_database(&self.paths.state_dir)?;
                anyhow::ensure!(
                    !has_private && !has_old_private,
                    "Cannot create {} beside a private database without its shared database",
                    destination.display()
                );
                check_fresh_destination(self.paths)?;
                Prepared::New
            };
        }
        // The other databases go with it. A move that stopped between the copies left the
        // state directory's later ones behind: they are moved now.
        if has_old_private && !has_private {
            anyhow::ensure!(
                has_original,
                "Cannot move {} without its matching shared database",
                old_private.display()
            );
            self.move_in(DATABASES[1])?;
        }
        // Only now, with every copy in place, does the state directory give its files up.
        if separate {
            for name in DATABASES {
                if old(name).exists() && target(name).exists() {
                    self.retire(&old(name))?;
                }
            }
        }
        Ok(match outcome {
            Prepared::Moved { .. } => Prepared::Moved {
                took: started.elapsed(),
            },
            other => other,
        })
    }

    /// Validate any caller-supplied copy against the file that is actually
    /// about to move, while the original is still in its expected location.
    fn check_source(path: &Path, older: &OlderDatabase) -> anyhow::Result<()> {
        if let (Some(_), OlderDatabase::Migrate { backup: Some(copy) }) =
            (crate::statev2::migration_from(path, older)?, older)
        {
            let source = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            crate::statev2::migrate::check_backup(&source, path, copy)?;
        }
        Ok(())
    }

    /// Publish the shared database last. A retry can encounter just the private
    /// copy, or just the shared one left by an older server. Prove the existing
    /// half matches the backup before restoring its partner.
    fn restore(
        &self,
        older: &OlderDatabase,
        has_shared: bool,
        has_private: bool,
        has_old_private: bool,
    ) -> anyhow::Result<Option<PathBuf>> {
        let Some(dir) = self.live_backup else {
            return Ok(None);
        };
        let shared = dir.join(DATABASES[0]);
        let private = dir.join(DATABASES[1]);
        let backed_up_private = database_present(&private)?;
        if has_shared && !backed_up_private {
            return Ok(None);
        }
        if !database_present(&shared)? {
            anyhow::ensure!(
                !backed_up_private && !database_present(&dir.join(LIVE_MANIFEST))?,
                "Incomplete live backup: {} is missing",
                shared.display()
            );
            return Ok(None);
        }
        let read = |path: &Path| {
            verified(path).with_context(|| format!("Cannot restore live backup {}", path.display()))
        };
        let source = read(&shared)?;
        Self::check_source(&shared, older)?;
        anyhow::ensure!(
            !has_old_private,
            "Cannot pair {} with a private store left in {}",
            shared.display(),
            self.paths.state_dir.display()
        );
        if has_shared {
            crate::statev2::migrate::verify_copy(&source, &shared, &self.paths.statev2_database())
                .context(
                    "Cannot resume a restore: the shared database differs from the live backup",
                )?;
        }
        if backed_up_private {
            let private_source = read(&private)?;
            if has_private {
                crate::statev2::migrate::verify_copy(
                    &private_source,
                    &private,
                    &self.paths.private_database(),
                )
                .context(
                    "Cannot resume a restore: the private database differs from the live backup",
                )?;
            } else {
                self.restore_from(&private_source, dir, DATABASES[1])?;
            }
        } else {
            // A legacy shared-only snapshot has no private store to compare against.
            anyhow::ensure!(
                !has_private,
                "Cannot restore {} beside an unrelated private database",
                shared.display()
            );
        }
        if !has_shared {
            self.restore_from(&source, dir, DATABASES[0])?;
        }
        Ok(Some(dir.to_path_buf()))
    }

    /// Copies `source`, already checked, in as `name`.
    fn restore_from(&self, source: &Connection, from: &Path, name: &str) -> anyhow::Result<()> {
        let target = self.paths.database_dir.join(name);
        let staged = tempfile::Builder::new()
            .prefix(".ferrum-restore-")
            .tempfile_in(&self.paths.database_dir)?
            .into_temp_path();
        let _snapshot = Snapshot::begin(source)?;
        Copy {
            source,
            pace: Pace::UNPACED,
            stop: None,
        }
        .write(&staged)?;
        std::fs::File::open(&staged)?.sync_all()?;
        anyhow::ensure!(
            !database_present(&target)?,
            "{} already exists",
            target.display()
        );
        self.set_aside_stale_journals(name)?;
        staged
            .persist_noclobber(&target)
            .map_err(|error| error.error)?;
        sync_dir(&self.paths.database_dir);
        tracing::info!(
            from = %from.join(name).display(),
            to = %self.paths.database_dir.join(name).display(),
            "restored the database from its live backup"
        );
        Ok(())
    }

    fn move_in(&self, name: &str) -> anyhow::Result<()> {
        let from = self.paths.state_dir.join(name);
        let to = self.paths.database_dir.join(name);
        let source = Connection::open_with_flags(
            &from,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        source.busy_timeout(Duration::from_secs(5))?;
        // Fold the WAL in first: the copy reads less, and the file renamed later is whole.
        source.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
        self.set_aside_stale_journals(name)?;
        copy_snapshot(&source, &to)?;
        source.close().map_err(|(_, error)| error)?;
        tracing::info!(
            from = %from.display(),
            to = %to.display(),
            "moved the database to the database directory"
        );
        Ok(())
    }

    /// A `-wal` or `-shm` with no database beside it belongs to another file: SQLite would
    /// apply it to the copy put there. It is renamed out of the way.
    fn set_aside_stale_journals(&self, name: &str) -> anyhow::Result<()> {
        let database = self.paths.database_dir.join(name);
        for suffix in ["-wal", "-shm", "-journal"] {
            let journal = sibling(&database, suffix);
            if journal.exists() {
                let aside = sibling(&journal, &format!(".stale-{}", self.stamp));
                tracing::warn!(
                    journal = %journal.display(),
                    aside = %aside.display(),
                    "set aside a journal with no database beside it"
                );
                std::fs::rename(&journal, &aside)?;
            }
        }
        Ok(())
    }

    /// Renames the state directory's copy of a moved database to `*.moved-<UTC stamp>`, after
    /// folding its WAL in and closing it, so nothing opens it by mistake.
    fn retire(&self, old: &Path) -> anyhow::Result<()> {
        if let Ok(conn) = Connection::open_with_flags(
            old,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        ) {
            let _ = conn.busy_timeout(Duration::from_secs(5));
            let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
            let _ = conn.close();
        }
        let moved = format!(".moved-{}", self.stamp);
        std::fs::rename(old, sibling(old, &moved))?;
        for suffix in ["-wal", "-shm"] {
            let journal = sibling(old, suffix);
            if journal.exists() {
                std::fs::rename(&journal, sibling(&journal, &moved))?;
            }
        }
        tracing::info!(
            old = %old.display(),
            renamed = %sibling(old, &moved).display(),
            "renamed the state directory's copy of a moved database"
        );
        Ok(())
    }
}

/// What the last live backup wrote, as `live.json` holds it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Manifest {
    pub written_at: String,
    pub last_event_sequence: u64,
    pub migration_head: i64,
}

impl Manifest {
    fn to_json(&self) -> Value {
        json!({
            "writtenAt": self.written_at,
            "lastEventSequence": self.last_event_sequence,
            "migrationHead": self.migration_head,
            "files": DATABASES,
        })
    }

    /// The manifest in `dir`, when there is a readable one.
    pub fn read(dir: &Path) -> Option<Self> {
        let value: Value =
            serde_json::from_slice(&std::fs::read(dir.join(LIVE_MANIFEST)).ok()?).ok()?;
        Some(Self {
            written_at: value["writtenAt"].as_str()?.to_owned(),
            last_event_sequence: value["lastEventSequence"].as_u64().unwrap_or(0),
            migration_head: value["migrationHead"].as_i64().unwrap_or(0),
        })
    }

    fn write(&self, dir: &Path) -> anyhow::Result<()> {
        let target = dir.join(LIVE_MANIFEST);
        let partial = sibling(&target, ".partial");
        std::fs::write(&partial, serde_json::to_vec_pretty(&self.to_json())?)?;
        std::fs::File::open(&partial)?.sync_all()?;
        std::fs::rename(&partial, &target)?;
        sync_dir(dir);
        Ok(())
    }
}

/// What one [`LiveBackup::run_once`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ran {
    /// At least one database had commits since the last copy: copied, `live.json` written.
    Written,
    /// No database had a commit since the last copy.
    Unchanged,
}

/// One database's source connection, kept between runs: `PRAGMA data_version` on the same
/// connection changes exactly when another connection committed.
struct Source {
    conn: Connection,
    copied_version: Option<i64>,
}

#[derive(Default)]
struct Status {
    last: Option<Manifest>,
    last_error: Option<String>,
}

/// The live backup of one home's databases (module docs).
pub struct LiveBackup {
    database_dir: PathBuf,
    dir: PathBuf,
    interval: Duration,
    pace: Pace,
    sources: Mutex<Vec<Option<Source>>>,
    status: Mutex<Status>,
    stop: AtomicBool,
}

impl LiveBackup {
    /// The live backup of the databases in `database_dir` to `dir`, every `interval`
    /// (zero: only when asked). It reports the copy `dir` already holds until it writes one.
    pub fn new(database_dir: PathBuf, dir: PathBuf, interval: Duration) -> Self {
        let last = Manifest::read(&dir);
        Self {
            database_dir,
            dir,
            interval,
            pace: Pace::LIVE,
            sources: Mutex::new(DATABASES.iter().map(|_| None).collect()),
            status: Mutex::new(Status {
                last,
                last_error: None,
            }),
            stop: AtomicBool::new(false),
        }
    }

    pub fn with_pace(self, pace: Pace) -> Self {
        Self { pace, ..self }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// `server.getDatabaseStorage`'s `liveBackup`.
    pub fn status_json(&self) -> Value {
        let status = self.status.lock().unwrap();
        let last = status.last.as_ref();
        json!({
            "directory": self.dir.display().to_string(),
            "intervalSeconds": self.interval.as_secs(),
            "writtenAt": last.map(|last| last.written_at.clone()),
            "lastEventSequence": last.map(|last| last.last_event_sequence),
            "migrationHead": last.map(|last| last.migration_head),
            "lastError": status.last_error,
        })
    }

    /// Copies each database that had a commit since its last copy, then writes `live.json`.
    /// Blocking: run it on a blocking thread.
    pub fn run_once(&self) -> anyhow::Result<Ran> {
        self.run_once_paced(self.pace)
    }

    fn run_once_paced(&self, pace: Pace) -> anyhow::Result<Ran> {
        let result = self.copy_changed(pace);
        let mut status = self.status.lock().unwrap();
        match &result {
            Ok(Some(manifest)) => {
                status.last = Some(manifest.clone());
                status.last_error = None;
            }
            Ok(None) => status.last_error = None,
            Err(error) => status.last_error = Some(format!("{error:#}")),
        }
        result.map(|written| match written {
            Some(_) => Ran::Written,
            None => Ran::Unchanged,
        })
    }

    fn copy_changed(&self, pace: Pace) -> anyhow::Result<Option<Manifest>> {
        let mut sources = self.sources.lock().unwrap();
        crate::config::create_private_dir(&self.dir)?;
        require_distinct(&self.database_dir, &self.dir)?;
        let mut manifest = None::<Manifest>;
        for (name, slot) in DATABASES.iter().zip(sources.iter_mut()) {
            let path = self.database_dir.join(name);
            if !path.is_file() {
                continue;
            }
            if slot.is_none() {
                let conn = Connection::open_with_flags(
                    &path,
                    OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
                )?;
                conn.busy_timeout(Duration::from_secs(5))?;
                *slot = Some(Source {
                    conn,
                    copied_version: None,
                });
            }
            let source = slot.as_mut().expect("opened above");
            let version: i64 = source
                .conn
                .query_row("PRAGMA data_version", [], |row| row.get(0))?;
            let target = self.dir.join(name);
            if source.copied_version == Some(version) && target.is_file() {
                continue;
            }
            let snapshot = Snapshot::begin(&source.conn)?;
            if *name == crate::statev2::FILE_NAME {
                manifest = Some(Manifest {
                    written_at: String::new(),
                    last_event_sequence: crate::statev2::read::max_sequence(&source.conn)?,
                    migration_head: source.conn.query_row(
                        "SELECT COALESCE(MAX(migration_id), 0) FROM effect_sql_migrations",
                        [],
                        |row| row.get(0),
                    )?,
                });
            }
            Copy {
                source: &source.conn,
                pace,
                stop: Some(&self.stop),
            }
            .to(&target)?;
            drop(snapshot);
            source.copied_version = Some(version);
            // The statev2 numbers are kept from the last copy when only another database
            // changed.
            if manifest.is_none() {
                manifest = Some(self.status.lock().unwrap().last.clone().unwrap_or_default());
            }
        }
        let Some(mut manifest) = manifest else {
            return Ok(None);
        };
        manifest.written_at = crate::statev2::iso(time::OffsetDateTime::now_utc());
        manifest.write(&self.dir)?;
        Ok(Some(manifest))
    }

    /// Runs [`Self::run_once`] every interval until the task is aborted.
    pub async fn run(self: Arc<Self>) {
        if self.interval.is_zero() {
            return std::future::pending().await;
        }
        let mut ticks = tokio::time::interval(self.interval);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticks.tick().await;
        loop {
            ticks.tick().await;
            let backup = self.clone();
            match tokio::task::spawn_blocking(move || backup.run_once()).await {
                Ok(Ok(Ran::Written)) => tracing::debug!("wrote the live backup of the database"),
                Ok(Ok(Ran::Unchanged)) => {}
                Ok(Err(error)) => tracing::warn!(
                    error = %format!("{error:#}"),
                    "could not write the live backup of the database"
                ),
                Err(error) => tracing::warn!(%error, "the live backup stopped"),
            }
        }
    }

    /// The last copy at a clean shutdown, unpaced, given at most `limit`.
    pub async fn final_run(self: Arc<Self>, limit: Duration) {
        let backup = self.clone();
        let job = tokio::task::spawn_blocking(move || backup.run_once_paced(Pace::UNPACED));
        match tokio::time::timeout(limit, job).await {
            Ok(Ok(Ok(ran))) => tracing::info!(?ran, "live backup at shutdown"),
            Ok(Ok(Err(error))) => tracing::warn!(
                error = %format!("{error:#}"),
                "could not write the live backup at shutdown"
            ),
            Ok(Err(error)) => tracing::warn!(%error, "the live backup at shutdown stopped"),
            Err(_) => {
                self.stop.store(true, Ordering::Relaxed);
                tracing::warn!(
                    limit_seconds = limit.as_secs(),
                    "the live backup at shutdown did not finish in time; the previous copy stays"
                );
            }
        }
    }
}

#[cfg(test)]
#[path = "database_location_tests.rs"]
mod tests;

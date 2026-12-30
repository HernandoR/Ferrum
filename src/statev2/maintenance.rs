//! Keeps `statev2.sqlite` from growing without bound, as the reference's
//! `orchestration-v2/ProjectionMaintenance.ts` and `persistence/DatabaseStorage.ts` do.
//!
//! - [`prune_event_store`] deletes the events the projections already hold once they are
//!   older than a day, with the reference's rules for what stays, and the same
//!   `event-log-prune-mark` and `event-log-pruned-through` metadata rows, so both servers can
//!   share one database.
//! - [`reclaim_free_pages`] gives the pages a prune freed back to the file system, in small
//!   steps, when the database has incremental `auto_vacuum`.
//! - [`convert_requested`] switches a database without it to incremental `auto_vacuum`, at
//!   start-up, when Settings asked for it (`reclaim-requested`, the reference's protocol).
//!
//! Each step is a short transaction of its own on a connection of its own, so the server's
//! writer waits for one step at most, never for a whole pass.
use rusqlite::{params_from_iter, Connection, OpenFlags, OptionalExtension};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The sequence through which events may be missing. A client that resumes from an older
/// sequence takes a snapshot instead of a replay (`Writer::shell_replay` reads it).
pub const EVENT_LOG_PRUNED_THROUGH: &str = "event-log-pruned-through";
/// The event head one pass saw. The first pass a day later prunes through it.
pub const EVENT_LOG_PRUNE_MARK: &str = "event-log-prune-mark";
/// `RETAINED_EVENT_HISTORY`: reconnect replay and command-id retries read this tail.
const RETAINED_EVENT_HISTORY: time::Duration = time::Duration::days(1);
/// `PAGE_SIZE`: events read, and at most deleted, per step.
const PAGE_SIZE: usize = 50;
/// `REFERENCE_SCAN_WINDOW`: sequences read per step while collecting prompt anchors.
const REFERENCE_SCAN_WINDOW: i64 = 1000;
/// Pages freed per `incremental_vacuum` step (256 KiB at 4 KiB pages).
const VACUUM_PAGES_PER_STEP: i64 = 64;
/// Limit an automatic pass to 4 MiB at 4 KiB pages. Explicit requests drain the freelist.
const RECLAIM_PAGES_PER_PASS: i64 = 1024;
/// `ORCHESTRATION_V2_PROJECTION_SCHEMA_VERSION`, which the reference writes with its marks.
const PROJECTION_SCHEMA_VERSION: i64 = 2;
/// Written beside the database to ask for a conversion at the next start (Settings' Reclaim).
pub const RECLAIM_REQUESTED: &str = "reclaim-requested";
/// Why the last requested conversion failed, for Settings.
pub const RECLAIM_FAILED: &str = "reclaim-failed";

/// Rests between steps so background maintenance takes about a tenth of the
/// time, as the reference's `betweenPages` does, and stops when asked.
pub struct Pacer {
    slice_started: Instant,
    /// The rest after a slice, as a multiple of the slice's work.
    rest_factor: u32,
    reclaim_limit: i64,
    stop: Option<Arc<AtomicBool>>,
}

impl Pacer {
    /// Work slices of 25 ms or more are followed by nine times as much rest.
    pub fn background(stop: Arc<AtomicBool>) -> Self {
        Self {
            slice_started: Instant::now(),
            rest_factor: 9,
            reclaim_limit: RECLAIM_PAGES_PER_PASS,
            stop: Some(stop),
        }
    }

    /// Settings waits for the whole pass, but shutdown still interrupts it between steps.
    pub fn foreground(stop: Arc<AtomicBool>) -> Self {
        Self {
            stop: Some(stop),
            ..Self::unpaced()
        }
    }

    /// No rest, no stop: start-up, before serving, and tests.
    pub fn unpaced() -> Self {
        Self {
            slice_started: Instant::now(),
            rest_factor: 0,
            reclaim_limit: i64::MAX,
            stop: None,
        }
    }

    fn stopped(&self) -> bool {
        self.stop
            .as_ref()
            .is_some_and(|stop| stop.load(Ordering::Relaxed))
    }

    /// Rests if the current slice is long enough. False when the pass must stop.
    fn rest(&mut self) -> bool {
        if self.stopped() {
            return false;
        }
        if self.rest_factor == 0 {
            return true;
        }
        let elapsed = self.slice_started.elapsed();
        if elapsed < Duration::from_millis(25) {
            return true;
        }
        // A step that waited on the writer's lock does not earn a long rest.
        let rest = (elapsed * self.rest_factor).min(Duration::from_secs(5));
        let until = Instant::now() + rest;
        while Instant::now() < until {
            if self.stopped() {
                return false;
            }
            std::thread::sleep((until - Instant::now()).min(Duration::from_millis(100)));
        }
        self.slice_started = Instant::now();
        !self.stopped()
    }
}

/// Opens the existing database for maintenance: no creating, no migrating.
pub fn open(database_dir: &Path) -> rusqlite::Result<Option<Connection>> {
    let path = database_dir.join(super::FILE_NAME);
    if !path.exists() {
        return Ok(None);
    }
    let conn = Connection::open_with_flags(
        &path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(Duration::from_millis(5000))?;
    conn.execute_batch(
        "PRAGMA foreign_keys = ON;
         PRAGMA synchronous = NORMAL;
         PRAGMA temp_store = MEMORY;",
    )?;
    Ok(Some(conn))
}

/// What one pass of [`prune_event_store`] did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Pruned {
    pub deleted_event_count: u64,
    /// `event-log-pruned-through` after the pass.
    pub pruned_through: u64,
}

struct Metadata {
    last_sequence: i64,
    updated_at: String,
}

fn read_metadata(conn: &Connection, name: &str) -> rusqlite::Result<Option<Metadata>> {
    conn.query_row(
        "SELECT last_sequence, updated_at FROM orchestration_v2_projection_metadata
         WHERE projection_name = ?1",
        [name],
        |row| {
            Ok(Metadata {
                last_sequence: row.get(0)?,
                updated_at: row.get(1)?,
            })
        },
    )
    .optional()
}

fn write_metadata(conn: &Connection, name: &str, sequence: i64, at: &str) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO orchestration_v2_projection_metadata (
           projection_name, schema_version, last_sequence, updated_at)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(projection_name) DO UPDATE SET
           last_sequence = excluded.last_sequence,
           updated_at = excluded.updated_at",
        rusqlite::params![name, PROJECTION_SCHEMA_VERSION, sequence, at],
    )?;
    Ok(())
}

/// Deletes the events the projections already hold once they are a day old.
///
/// As `pruneEventStore`: a pass prunes through the mark the previous pass left once that mark
/// is a day old, so at least a day of events always remains, then leaves a new mark. The first
/// pass on a database only leaves the mark. Kept are every event of application version 1,
/// every `thread.created`, every `run.updated` that starts a run, the newest event of each
/// stream (its `stream_version` and high water), and every event a later
/// `turn-item.updated` or `subagent.updated` borrows its prompt from (`promptSequence`).
/// Command receipts stay, for idempotency.
pub fn prune_event_store(
    conn: &mut Connection,
    now: time::OffsetDateTime,
    pacer: &mut Pacer,
) -> rusqlite::Result<Pruned> {
    let at = super::iso(now);
    let projected = read_metadata(conn, super::THREAD_PROJECTIONS)?.map_or(0, |m| m.last_sequence);
    let mark = read_metadata(conn, EVENT_LOG_PRUNE_MARK)?;
    let pruned_through =
        read_metadata(conn, EVENT_LOG_PRUNED_THROUGH)?.map_or(0, |m| m.last_sequence);
    // Fixed bounds: commits during the pass wait for the next one.
    let head: i64 = conn.query_row(
        "SELECT COALESCE(MAX(sequence), 0) FROM orchestration_events",
        [],
        |row| row.get(0),
    )?;
    let due = mark.as_ref().is_some_and(|mark| {
        time::OffsetDateTime::parse(
            &mark.updated_at,
            &time::format_description::well_known::Rfc3339,
        )
        .is_ok_and(|marked| now - marked >= RETAINED_EVENT_HISTORY)
    });
    let mut pruned = Pruned {
        deleted_event_count: 0,
        pruned_through: pruned_through.max(0) as u64,
    };
    if let (Some(mark), true) = (&mark, due) {
        let through = mark.last_sequence.min(projected).max(pruned_through);
        if through > pruned_through {
            // Published first, so a resuming client takes a snapshot, never a partial replay.
            write_metadata(conn, EVENT_LOG_PRUNED_THROUGH, through, &at)?;
            pruned.pruned_through = through as u64;
        }
        pruned.deleted_event_count = prune_events(conn, through, head, pacer)?;
    }
    // An interrupted prune must still be due when the server restarts.
    if !pacer.stopped() && (mark.is_none() || due) {
        write_metadata(conn, EVENT_LOG_PRUNE_MARK, head, &at)?;
    }
    Ok(pruned)
}

/// The prompt anchors that events after `after`, through `through`, borrow.
fn prompt_references(
    conn: &Connection,
    after: i64,
    through: i64,
    referenced: &mut HashSet<i64>,
    pacer: &mut Pacer,
) -> rusqlite::Result<bool> {
    let mut statement = conn.prepare(
        "SELECT json_extract(payload_json, '$.promptSequence')
         FROM orchestration_events
         WHERE sequence > ?1 AND sequence <= ?2
           AND event_type IN ('subagent.updated', 'turn-item.updated')
           AND json_type(payload_json, '$.promptSequence') = 'integer'",
    )?;
    let mut cursor = after;
    while cursor < through {
        let window_end = cursor.saturating_add(REFERENCE_SCAN_WINDOW).min(through);
        for sequence in statement.query_map([cursor, window_end], |row| row.get::<_, i64>(0))? {
            referenced.insert(sequence?);
        }
        cursor = window_end;
        if !pacer.rest() {
            return Ok(false);
        }
    }
    Ok(true)
}

fn prune_events(
    conn: &mut Connection,
    through: i64,
    head: i64,
    pacer: &mut Pacer,
) -> rusqlite::Result<u64> {
    let mut referenced = HashSet::new();
    if !prompt_references(conn, through, head, &mut referenced, pacer)? {
        return Ok(0);
    }
    // Stream heads at or below the boundary are kept, so the anchors they borrow stay too.
    {
        let mut statement = conn.prepare(
            "SELECT json_extract(event.payload_json, '$.promptSequence')
             FROM (
               SELECT MAX(sequence) AS sequence FROM orchestration_events
               GROUP BY aggregate_kind, stream_id
             ) AS heads
             JOIN orchestration_events AS event ON event.sequence = heads.sequence
             WHERE heads.sequence <= ?1
               AND event.event_type IN ('subagent.updated', 'turn-item.updated')
               AND json_type(event.payload_json, '$.promptSequence') = 'integer'",
        )?;
        for sequence in statement.query_map([through], |row| row.get::<_, i64>(0))? {
            referenced.insert(sequence?);
        }
    }
    if !pacer.rest() {
        return Ok(0);
    }
    let mut references_through = head;
    let mut deleted = 0u64;
    let mut cursor = 0i64;
    while cursor < through {
        let rows: Vec<(i64, bool)> = {
            let mut statement = conn.prepare_cached(
                "SELECT
                   event.sequence,
                   CASE
                     WHEN event.application_event_version = 1 THEN 0
                     -- The legacy importer treats a thread without thread.created as not imported.
                     WHEN event.event_type = 'thread.created' THEN 0
                     -- Codex usage history reads the selection a run attempt started with.
                     WHEN event.event_type = 'run.updated'
                       AND json_extract(event.payload_json, '$.status') = 'running' THEN 0
                     -- The newest row keeps each stream's high water, stream_version, and
                     -- snapshot sequence.
                     WHEN event.sequence = (
                       SELECT MAX(newer.sequence) FROM orchestration_events AS newer
                       WHERE newer.aggregate_kind = event.aggregate_kind
                         AND newer.stream_id = event.stream_id
                     ) THEN 0
                     ELSE 1
                   END
                 FROM orchestration_events AS event
                 WHERE event.sequence > ?1 AND event.sequence <= ?2
                 ORDER BY event.sequence ASC
                 LIMIT ?3",
            )?;
            let rows = statement.query_map(
                rusqlite::params![cursor, through, PAGE_SIZE as i64],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            rows.collect::<rusqlite::Result<_>>()?
        };
        let candidates: Vec<i64> = rows
            .iter()
            .filter(|(_, prunable)| *prunable)
            .map(|(sequence, _)| *sequence)
            .collect();
        if !candidates.is_empty() {
            let transaction =
                conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            // Rows appended since the reference scan may borrow a prompt from a candidate.
            {
                let mut statement = transaction.prepare_cached(
                    "SELECT sequence,
                       CASE WHEN event_type IN ('subagent.updated', 'turn-item.updated')
                         AND json_type(payload_json, '$.promptSequence') = 'integer'
                       THEN json_extract(payload_json, '$.promptSequence') END
                     FROM orchestration_events WHERE sequence > ?1",
                )?;
                let appended = statement.query_map([references_through], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, Option<i64>>(1)?))
                })?;
                for row in appended {
                    let (sequence, prompt) = row?;
                    if let Some(prompt) = prompt {
                        referenced.insert(prompt);
                    }
                    references_through = references_through.max(sequence);
                }
            }
            let obsolete: Vec<i64> = candidates
                .into_iter()
                .filter(|sequence| !referenced.contains(sequence))
                .collect();
            if !obsolete.is_empty() {
                let placeholders = vec!["?"; obsolete.len()].join(",");
                deleted += transaction.execute(
                    &format!("DELETE FROM orchestration_events WHERE sequence IN ({placeholders})"),
                    params_from_iter(&obsolete),
                )? as u64;
            }
            transaction.commit()?;
        }
        if !pacer.rest() || rows.len() < PAGE_SIZE {
            break;
        }
        cursor = rows.last().map_or(through, |(sequence, _)| *sequence);
    }
    Ok(deleted)
}

/// The database's size, as Settings shows it.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Storage {
    pub database_bytes: u64,
    pub reclaimable_bytes: u64,
    /// `PRAGMA auto_vacuum`: 0 none, 1 full, 2 incremental.
    pub auto_vacuum: i64,
}

impl Storage {
    pub fn incremental(&self) -> bool {
        self.auto_vacuum == 2
    }

    /// How reclaimDatabaseSpace acts on the current file. Full auto-vacuum
    /// already runs on commit, so it needs no manual operation.
    pub(crate) fn reclaim_mode(&self) -> Option<&'static str> {
        match self.auto_vacuum {
            0 => Some("next-start"),
            2 => Some("online"),
            _ => None,
        }
    }
}

fn pragma(conn: &Connection, name: &str) -> rusqlite::Result<i64> {
    conn.query_row(&format!("PRAGMA {name}"), [], |row| row.get(0))
}

pub fn storage(conn: &Connection) -> rusqlite::Result<Storage> {
    let page_size = pragma(conn, "page_size")?.max(0) as u64;
    Ok(Storage {
        database_bytes: pragma(conn, "page_count")?.max(0) as u64 * page_size,
        reclaimable_bytes: pragma(conn, "freelist_count")?.max(0) as u64 * page_size,
        auto_vacuum: pragma(conn, "auto_vacuum")?,
    })
}

/// Returns free pages to the file system, a few at a time, when the database has incremental
/// `auto_vacuum`. Gives the number of pages freed.
pub fn reclaim_free_pages(conn: &Connection, pacer: &mut Pacer) -> rusqlite::Result<u64> {
    if pragma(conn, "auto_vacuum")? != 2 {
        return Ok(0);
    }
    let before = pragma(conn, "page_count")?;
    let mut remaining = pacer.reclaim_limit;
    while remaining > 0 && !pacer.stopped() {
        let free = pragma(conn, "freelist_count")?;
        if free == 0 {
            break;
        }
        // SQLite frees one page per step of this statement: step it to the end.
        let pages = free.min(VACUUM_PAGES_PER_STEP).min(remaining);
        remaining -= pages;
        let mut statement = conn.prepare_cached(&format!("PRAGMA incremental_vacuum({pages})"))?;
        let mut rows = statement.query([])?;
        while rows.next()?.is_some() {}
        if !pacer.rest() {
            break;
        }
    }
    Ok((before - pragma(conn, "page_count")?).max(0) as u64)
}

/// What a background pass did ([`run_pass`]).
#[derive(Debug, Default)]
pub struct Pass {
    pub pruned: Pruned,
    pub reclaimed_pages: u64,
}

/// One background pass: prune, then give the freed pages back.
pub fn run_pass(state_dir: &Path, pacer: &mut Pacer) -> rusqlite::Result<Pass> {
    if pacer.stopped() {
        return Ok(Pass::default());
    }
    let Some(mut conn) = open(state_dir)? else {
        return Ok(Pass::default());
    };
    let pruned = prune_event_store(&mut conn, time::OffsetDateTime::now_utc(), pacer)?;
    let reclaimed_pages = reclaim_free_pages(&conn, pacer)?;
    Ok(Pass {
        pruned,
        reclaimed_pages,
    })
}

fn reclaim_file(database: &Path, name: &str) -> PathBuf {
    database.with_file_name(name)
}

/// Asks for [`convert_requested`] at the next start, as the reference's Settings do.
pub fn request_conversion(database: &Path) -> std::io::Result<()> {
    let _ = std::fs::remove_file(reclaim_file(database, RECLAIM_FAILED));
    let requested_at = time::OffsetDateTime::now_utc().unix_timestamp() * 1000;
    std::fs::write(
        reclaim_file(database, RECLAIM_REQUESTED),
        requested_at.to_string(),
    )
}

/// Why the last requested conversion failed, if it did.
pub fn conversion_failure(database: &Path) -> Option<String> {
    std::fs::read_to_string(reclaim_file(database, RECLAIM_FAILED)).ok()
}

/// At start-up, before serving: when Settings asked for it ([`request_conversion`]), prunes,
/// then switches a database without incremental `auto_vacuum` to it with one `VACUUM`, as the
/// reference's `DatabaseMaintenance.compact` does. One attempt per request; a failure is kept
/// in `reclaim-failed` for Settings, and start-up goes on with the database as it was.
pub fn convert_requested(conn: &mut Connection, database: &Path) {
    let request = reclaim_file(database, RECLAIM_REQUESTED);
    if !request.exists() {
        return;
    }
    let _ = std::fs::remove_file(&request);
    let result = (|| -> rusqlite::Result<(Pruned, u64, u64)> {
        let pruned =
            prune_event_store(conn, time::OffsetDateTime::now_utc(), &mut Pacer::unpaced())?;
        let before = storage(conn)?.database_bytes;
        if pragma(conn, "auto_vacuum")? != 2 {
            // Only a VACUUM changes the mode of an existing database.
            conn.execute_batch("PRAGMA auto_vacuum = INCREMENTAL; VACUUM;")?;
        } else {
            reclaim_free_pages(conn, &mut Pacer::unpaced())?;
        }
        conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
        Ok((pruned, before, storage(conn)?.database_bytes))
    })();
    match result {
        Ok((pruned, before, after)) => {
            let _ = std::fs::remove_file(reclaim_file(database, RECLAIM_FAILED));
            tracing::info!(
                deleted_events = pruned.deleted_event_count,
                before_bytes = before,
                after_bytes = after,
                "reclaimed database space"
            );
        }
        Err(error) => {
            tracing::warn!(%error, "database space reclamation failed");
            let _ = std::fs::write(
                reclaim_file(database, RECLAIM_FAILED),
                format!("Database compaction failed: {error}. Check that no other process has the database open and enough disk space is available."),
            );
        }
    }
}

#[cfg(test)]
#[path = "maintenance_tests.rs"]
mod tests;

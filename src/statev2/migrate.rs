//! Fork addition (docs/shared-store.md 2.1.1): brings a database at an older migration ledger up
//! to the pinned reference's head, when the server is started with `--migrate-database`.
//!
//! Each migration is a port of the reference's own (`persistence/Migrations/<id>_<name>.ts`): the
//! same statements in the same order, recorded in `effect_sql_migrations` under the same id and
//! name, one transaction each, as the reference's `Migrator` runs them. A database it migrates is
//! the one the reference would have left (`tests/fixtures/statev2_migration`).
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior};
use std::path::{Path, PathBuf};

/// The oldest ledger head this server migrates from. Not3 Code releases pinned 119 and 121;
/// homes below this are refused as before.
pub const OLDEST_MIGRATABLE: i64 = 119;

struct Migration {
    id: i64,
    name: &'static str,
    apply: fn(&Transaction<'_>) -> rusqlite::Result<()>,
}

/// From [`OLDEST_MIGRATABLE`] + 1 to the pinned reference's head, in order.
const MIGRATIONS: [Migration; 14] = [
    Migration {
        id: 120,
        name: "PeerLinkReachabilityErrors",
        apply: |tx| {
            tx.execute_batch(
                "
    UPDATE peer_environment_links SET last_error = NULL
    WHERE last_error LIKE '% did not answer%'
      OR last_error LIKE 'Transport error (%'
      OR last_error LIKE 'Transport: %'
      OR last_error LIKE 'Operation timed out after %'
  ",
            )
        },
    },
    Migration {
        id: 121,
        name: "AgentFeedbackErrorCode",
        apply: |tx| {
            tx.execute_batch("ALTER TABLE agent_feedback ADD COLUMN error_code TEXT")?;
            tx.execute_batch(
                "CREATE INDEX agent_feedback_problem_idx ON agent_feedback(subject, created_at)",
            )
        },
    },
    Migration {
        id: 122,
        name: "WorkflowOpenedRunReceipts",
        apply: |tx| {
            tx.execute_batch(
                "
    CREATE TABLE workflow_opened_run_receipts (
      workflow TEXT NOT NULL,
      idempotency_key TEXT NOT NULL,
      PRIMARY KEY (workflow, idempotency_key)
    ) WITHOUT ROWID
  ",
            )
        },
    },
    Migration {
        id: 123,
        name: "WorkflowRunTagIndex",
        apply: |tx| {
            tx.execute_batch(
                "
    CREATE INDEX IF NOT EXISTS workflow_runs_status_tags
    ON workflow_runs (status, started_at, tags_json)
  ",
            )
        },
    },
    Migration {
        id: 124,
        name: "PullRequestThreadIndex",
        apply: |tx| {
            tx.execute_batch(
                "
    CREATE INDEX IF NOT EXISTS orchestration_v2_projection_threads_pull_requests_idx
    ON orchestration_v2_projection_threads(updated_at, thread_id, archived_at)
    WHERE deleted_at IS NULL
      AND (CASE WHEN json_valid(payload_json) THEN json_type(payload_json, '$.pullRequests[0]') END) IS NOT NULL
  ",
            )
        },
    },
    Migration {
        id: 125,
        name: "WorkflowRunReferenceLookup",
        apply: |tx| {
            tx.execute_batch(
                "
    CREATE INDEX IF NOT EXISTS workflow_run_references_key ON workflow_run_references (key)
  ",
            )?;
            tx.execute_batch(
                "
    CREATE INDEX IF NOT EXISTS workflow_run_references_url ON workflow_run_references (url)
    WHERE url IS NOT NULL
  ",
            )
        },
    },
    Migration {
        id: 126,
        name: "ScheduledTaskPendingOutcome",
        apply: |tx| {
            tx.execute_batch(
                "ALTER TABLE scheduled_tasks ADD COLUMN pending_outcome_thread_id TEXT",
            )?;
            tx.execute_batch(
                "ALTER TABLE scheduled_tasks ADD COLUMN pending_outcome_message_id TEXT",
            )
        },
    },
    Migration {
        id: 127,
        name: "ScheduledRunPromptIndex",
        apply: |tx| {
            tx.execute_batch(
                "
    CREATE INDEX orchestration_v2_projection_runs_scheduled_prompt_idx
    ON orchestration_v2_projection_runs(thread_id, json_extract(payload_json, '$.userMessageId'), ordinal)
    WHERE json_valid(payload_json)
      AND json_extract(payload_json, '$.userMessageId') GLOB 'scheduled-task-message:*'
  ",
            )
        },
    },
    Migration {
        id: 128,
        name: "RunRestartContinuationIndex",
        apply: |tx| {
            tx.execute_batch(
                "
    CREATE INDEX orchestration_v2_projection_runs_restart_continuation_idx
    ON orchestration_v2_projection_runs(
      thread_id, json_extract(payload_json, '$.restartContinuationOfRunId'), ordinal
    )
    WHERE json_valid(payload_json)
      AND json_extract(payload_json, '$.restartContinuationOfRunId') IS NOT NULL
  ",
            )
        },
    },
    Migration {
        id: 129,
        name: "PendingSettleScripts",
        apply: |tx| {
            tx.execute_batch(
                "
    CREATE TABLE pending_settle_scripts (
      thread_id TEXT PRIMARY KEY,
      settled_at TEXT NOT NULL
    )
  ",
            )
        },
    },
    Migration {
        id: 130,
        name: "CleanMessageSearchIndex",
        apply: clean_message_search_index,
    },
    Migration {
        id: 131,
        name: "WorkflowRunResultPreviews",
        apply: |tx| {
            tx.execute_batch(
                "
    CREATE TABLE workflow_run_result_previews (
      run_id TEXT PRIMARY KEY NOT NULL REFERENCES workflow_runs(run_id) ON DELETE CASCADE,
      preview_json TEXT NOT NULL
    ) WITHOUT ROWID
  ",
            )
        },
    },
    Migration {
        id: 132,
        name: "DropCommandReceiptSequenceIndex",
        apply: |tx| tx.execute_batch("DROP INDEX IF EXISTS idx_orch_command_receipts_sequence"),
    },
    Migration {
        id: 133,
        name: "StripStoredToolOutputImageBytes",
        apply: strip_stored_tool_output_image_bytes,
    },
];

const MESSAGE_SEARCH: &str = "orchestration_v2_message_search";

/// `createMessageSearchTriggers`' triggers, in the order it creates them.
const MESSAGE_SEARCH_TRIGGERS: [&str; 5] = [
    "orchestration_v2_message_search_insert",
    "orchestration_v2_message_search_update",
    "orchestration_v2_message_search_delete",
    "orchestration_v2_message_search_thread_exclude",
    "orchestration_v2_message_search_thread_include",
];

/// The thread filter of the include trigger's refill, which a whole-index rebuild leaves out.
const THREAD_FILTER: &str = "WHERE messages.thread_id = new.thread_id\n          AND ";

/// The reference's message search triggers, as the pinned reference's schema stores them, and
/// `rebuildMessageSearch`'s refill: the include trigger's refill over every thread.
fn message_search_statements() -> rusqlite::Result<(Vec<String>, String)> {
    let reference = Connection::open_in_memory()?;
    reference.execute_batch(super::REFERENCE_SCHEMA)?;
    let mut triggers = Vec::new();
    for name in MESSAGE_SEARCH_TRIGGERS {
        triggers.push(reference.query_row(
            "SELECT sql FROM sqlite_schema WHERE type = 'trigger' AND name = ?1",
            [name],
            |row| row.get::<_, String>(0),
        )?);
    }
    let include = &triggers[4];
    let refill = include
        .find("INSERT INTO orchestration_v2_message_search (rowid, text)")
        .zip(include.rfind(';'))
        .map(|(start, end)| include[start..end].replacen(THREAD_FILTER, "WHERE ", 1))
        .filter(|refill| !refill.contains("new."))
        .ok_or_else(|| {
            failure("the reference's message search include trigger has an unexpected shape".into())
        })?;
    Ok((triggers, refill))
}

fn failure(message: String) -> rusqlite::Error {
    rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
        Some(message),
    )
}

fn has_object(tx: &Transaction<'_>, name: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name = ?1)",
        [name],
        |row| row.get(0),
    )
}

/// Migration 130: `recreateMessageSearchTriggers`, then `rebuildMessageSearch`. A database without
/// the search index (an SQLite without FTS5 trigrams) has neither.
fn clean_message_search_index(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    if !has_object(tx, MESSAGE_SEARCH)? {
        return Ok(());
    }
    let (triggers, refill) = message_search_statements()?;
    for name in MESSAGE_SEARCH_TRIGGERS {
        tx.execute_batch(&format!("DROP TRIGGER IF EXISTS {name}"))?;
    }
    for trigger in &triggers {
        tx.execute_batch(trigger)?;
    }
    tx.execute_batch(&format!(
        "INSERT INTO {MESSAGE_SEARCH} ({MESSAGE_SEARCH}) VALUES ('delete-all')"
    ))?;
    tx.execute_batch(&refill)
}

/// Migration 133: strips the image bytes the reference no longer stores from earlier
/// `dynamic_tool` turn items and their `turn-item.updated` events. Rows are read one at a time:
/// old payloads can hold many MB of image data each.
fn strip_stored_tool_output_image_bytes(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    strip_rows(
        tx,
        "SELECT rowid FROM orchestration_v2_projection_turn_items
         WHERE type = 'dynamic_tool' AND instr(payload_json, 'image') > 0 AND json_valid(payload_json)
         ORDER BY rowid",
        "SELECT payload_json FROM orchestration_v2_projection_turn_items WHERE rowid = ?1",
        "UPDATE orchestration_v2_projection_turn_items SET payload_json = ?2 WHERE rowid = ?1",
    )?;
    strip_rows(
        tx,
        "SELECT sequence FROM orchestration_events
         WHERE application_event_version = 2 AND aggregate_kind = 'thread'
           AND event_type = 'turn-item.updated'
           AND instr(payload_json, 'image') > 0
           AND json_valid(payload_json)
           AND json_extract(payload_json, '$.type') = 'dynamic_tool'
         ORDER BY sequence",
        "SELECT payload_json FROM orchestration_events WHERE sequence = ?1",
        "UPDATE orchestration_events SET payload_json = ?2 WHERE sequence = ?1",
    )
}

fn strip_rows(tx: &Transaction<'_>, keys: &str, read: &str, write: &str) -> rusqlite::Result<()> {
    let keys: Vec<i64> = tx
        .prepare(keys)?
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    let mut read = tx.prepare(read)?;
    let mut write = tx.prepare(write)?;
    let mut unreadable = 0_usize;
    for key in keys {
        // As bytes: a TEXT value that is not UTF-8 would make `get::<String>` fail, and with it
        // this migration, at every start.
        let Some(payload) = read
            .query_row([key], |row| {
                row.get_ref(0)?
                    .as_bytes()
                    .map(<[u8]>::to_vec)
                    .map_err(|error| {
                        rusqlite::Error::FromSqlConversionFailure(
                            0,
                            rusqlite::types::Type::Text,
                            Box::new(error),
                        )
                    })
            })
            .optional()?
        else {
            continue;
        };
        let Ok(payload) = String::from_utf8(payload) else {
            unreadable += 1;
            continue;
        };
        if let Some(stripped) = stripped_payload(&payload) {
            write.execute(rusqlite::params![key, stripped])?;
        }
    }
    if unreadable > 0 {
        tracing::warn!(
            rows = unreadable,
            "left stored tool outputs as they were: their text is not valid UTF-8"
        );
    }
    Ok(())
}

/// `strippedPayloadJson`: the payload again as `JSON.stringify` writes it, or `None` when nothing
/// was stripped. A payload `serde_json` cannot read as `JSON.parse` does (a lone surrogate escape,
/// nesting deeper than 128) is left as it is.
fn stripped_payload(payload: &str) -> Option<String> {
    let mut item: serde_json::Value = match serde_json::from_str(payload) {
        Ok(item) => item,
        Err(error) => {
            tracing::warn!(%error, "left a stored tool output's image bytes: its JSON could not be read");
            return None;
        }
    };
    crate::tool_output_images::strip_unserved_turn_item(&mut item)
        .then(|| crate::wire_json::compact(&item))
}

/// Whether `recorded` is a ledger this module brings to the reference's head: exactly the
/// reference's, ids and names, up to a head from [`OLDEST_MIGRATABLE`] that is below the
/// reference's.
pub(super) fn can_migrate(recorded: &[(i64, String)], reference: &[(i64, String)]) -> bool {
    let head = recorded.last().map_or(0, |(id, _)| *id);
    head >= OLDEST_MIGRATABLE
        && recorded.len() < reference.len()
        && reference.starts_with(recorded)
        && reference[recorded.len()..]
            .iter()
            .map(|(id, name)| (*id, name.as_str()))
            .eq(MIGRATIONS
                .iter()
                .skip_while(|migration| migration.id <= head)
                .map(|migration| (migration.id, migration.name)))
}

/// Where the database was copied before the first migration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Backup {
    /// This server took the copy.
    Taken(PathBuf),
    /// The caller had taken one (`--database-backup`).
    Caller(PathBuf),
}

impl Backup {
    pub fn path(&self) -> &Path {
        match self {
            Backup::Taken(path) | Backup::Caller(path) => path,
        }
    }
}

/// Copies the database into `directory` (beside it, unless `--database-dir` moved it
/// away from the state directory) with SQLite's backup API, page for page, so the message
/// search index still matches the rowids it is keyed by. Written under a temporary name first.
///
/// A copy of the same `from` and `to` already beside the database is reused when it is newer
/// than the last write to the database and its `-wal`: a migration that fails is tried again at
/// every connect, and each try would otherwise copy the home once more.
pub(super) fn back_up(
    conn: &Connection,
    path: &Path,
    directory: &Path,
    from: i64,
    to: i64,
) -> std::io::Result<PathBuf> {
    std::fs::create_dir_all(directory)?;
    if let Some(existing) = reusable_backup(directory, path, from, to) {
        tracing::info!(
            backup = %existing.display(),
            "reusing the copy of the database made before an earlier attempt to migrate it"
        );
        return Ok(existing);
    }
    let stamp = time::OffsetDateTime::now_utc()
        .format(time::macros::format_description!(
            "[year][month][day]T[hour][minute][second]Z"
        ))
        .map_err(std::io::Error::other)?;
    let base = format!("statev2-before-migration-{from}-to-{to}-{stamp}");
    let target = (0..)
        .map(|n| match n {
            0 => directory.join(format!("{base}.sqlite")),
            n => directory.join(format!("{base}-{n}.sqlite")),
        })
        .find(|candidate| !candidate.exists())
        .expect("an unused name");
    let partial = target.with_extension("sqlite.partial");
    let _ = std::fs::remove_file(&partial);
    conn.backup(rusqlite::MAIN_DB, &partial, None)
        .map_err(std::io::Error::other)?;
    std::fs::rename(&partial, &target)?;
    Ok(target)
}

/// A WAL file with no frame is this long.
const WAL_HEADER_BYTES: u64 = 32;

fn modified(path: &Path) -> Option<std::time::SystemTime> {
    std::fs::metadata(path).ok()?.modified().ok()
}

/// The newest finished copy for `from` to `to` that no write to the database is newer than. The
/// modification time is the check because nothing cheaper persists: `PRAGMA data_version` is
/// per connection. The `-wal` counts only when it holds frames (it is longer than its 32-byte
/// header): opening the database creates it empty, and a migration that rolls back leaves it so.
fn reusable_backup(directory: &Path, path: &Path, from: i64, to: i64) -> Option<PathBuf> {
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    let wal = Path::new(&wal);
    let has_frames = std::fs::metadata(wal).is_ok_and(|meta| meta.len() > WAL_HEADER_BYTES);
    let last_write = std::iter::once(modified(path))
        .chain(has_frames.then(|| modified(wal)))
        .flatten()
        .max()?;
    let prefix = format!("statev2-before-migration-{from}-to-{to}-");
    std::fs::read_dir(directory)
        .ok()?
        .filter_map(|entry| Some(entry.ok()?.path()))
        .filter(|candidate| {
            let name = candidate
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_default();
            name.starts_with(&prefix) && name.ends_with(".sqlite")
        })
        .filter_map(|candidate| Some((modified(&candidate)?, candidate)))
        .filter(|(copied_at, _)| *copied_at > last_write)
        .max()
        .map(|(_, candidate)| candidate)
}

/// What a run did, for the log.
#[derive(Debug, PartialEq, Eq)]
pub struct Migrated {
    pub from: i64,
    pub to: i64,
    pub ran: Vec<String>,
}

/// Why a run stopped. Every migration before `at` is committed; `at` and later are not.
#[derive(Debug)]
pub struct Failed {
    pub at: String,
    pub head: i64,
    pub error: rusqlite::Error,
}

/// Runs each migration after `from` through `to` in its own `BEGIN IMMEDIATE` transaction that
/// also records it, as the reference's `runMigrations` does. A transaction that finds another
/// head than the one before it (another process migrated meanwhile) fails without changing
/// anything.
pub(super) fn run(conn: &mut Connection, from: i64, to: i64) -> Result<Migrated, Failed> {
    let mut head = from;
    let mut ran = Vec::new();
    for migration in MIGRATIONS
        .iter()
        .filter(|migration| migration.id > from && migration.id <= to)
    {
        let label = format!("{}_{}", migration.id, migration.name);
        let step = |conn: &mut Connection| -> rusqlite::Result<()> {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let recorded: i64 = tx.query_row(
                "SELECT COALESCE(MAX(migration_id), 0) FROM effect_sql_migrations",
                [],
                |row| row.get(0),
            )?;
            if recorded != head {
                return Err(failure(format!(
                    "the database moved from migration {head} to {recorded} while migrating"
                )));
            }
            tx.execute(
                "INSERT INTO effect_sql_migrations (migration_id, name) VALUES (?1, ?2)",
                rusqlite::params![migration.id, migration.name],
            )?;
            (migration.apply)(&tx)?;
            tx.commit()
        };
        if let Err(error) = step(conn) {
            return Err(Failed {
                at: label,
                head,
                error,
            });
        }
        tracing::info!(migration = %label, "migrated the T3 Code database");
        head = migration.id;
        ran.push(label);
    }
    Ok(Migrated {
        from,
        to: head,
        ran,
    })
}

#[cfg(test)]
#[path = "migrate_tests.rs"]
mod tests;

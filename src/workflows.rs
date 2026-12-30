//! The reference's workflow service as it answers with no workflow defined:
//! durable runs are user TypeScript the reference's engine replays, which this
//! server does not run, so it is the reference with an empty workflows folder.
//!
//! - With `workflowsEnabled` off (the default) every request is refused (`Workflows.off`).
//! - On, with no run in the shared database, nothing is there (`Workflows.disabled`).
//! - On, with runs kept from the reference, those runs are read, signalled, cancelled and kept
//!   in the store as the reference's engine with nothing registered does (`WorkflowEngine`
//!   over `WorkflowStore`, the same tables in `statev2.sqlite`): nothing starts or resumes,
//!   since no workflow is registered.
use crate::AppState;
use regex::Regex;
use rusqlite::{params, Connection, OptionalExtension, Row, TransactionBehavior};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use tokio::sync::{broadcast, watch};

mod definition_directory;
use definition_directory::DefinitionDirectory;

/// `Workflows.OFF`.
pub(crate) const OFF: &str = "Workflows are off on this server. Turn them on in its Settings → Labs → Workflows, or without a desktop, set \"workflowsEnabled\": true in userdata/settings.json in its T3 home (~/.t3 by default).";
const DISABLED: &str =
    "This server defines no workflows yet. Add a file to the workflows folder of its T3 home.";
/// `END_STEP`: the step a cancelled run's cleanup runs as.
const END_STEP: &str = "onEnd";
/// `DEFAULT_SIGNAL_TTL` and `SIGNAL_IDS_KEPT`: seven days.
const SEVEN_DAYS_MS: i64 = 7 * 24 * 60 * 60 * 1000;
const UNAVAILABLE: &str = "The operation could not be completed.";
/// `WORKFLOW_READ_ACTIONS`: the actions that change nothing.
pub(crate) const READ_ACTIONS: [&str; 4] = ["list", "read", "questions", "store"];
/// Matches a valid workflow definition file name (`WorkflowRuntime.DEFINITION_FILE`).
static DEFINITION_FILE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z0-9_][A-Za-z0-9_.-]*\.(ts|mts|js|mjs)$").unwrap());
/// Matches non-hidden code files in the workflows directory (`WorkflowRuntime` misnamed filter).
static MISNAMED_FILE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[^.].*\.(ts|mts|js|mjs)$").unwrap());
/// `WorkflowRuntime.NAMING`.
const NAMING: &str =
    "Name the file with letters, digits, dashes, underscores and dots, ending in .ts: for example release.ts.";
/// Matches `DEFAULT_WORKFLOW_SKIPPED_RUNS_KEPT` in `contracts/settings.json`.
const DEFAULT_WORKFLOW_SKIPPED_RUNS_KEPT: usize = 500;
/// Matches `MAX_WORKFLOW_SKIPPED_RUNS_KEPT` in `contracts/settings.json`.
const MAX_WORKFLOW_SKIPPED_RUNS_KEPT: i64 = 10_000;
/// Matches `SKIPPED_PRUNE_BATCH` in `WorkflowEngine.ts` so writer transactions stay short.
const SKIPPED_PRUNE_BATCH: usize = 500;
/// Matches `PRUNE_EVERY` in `WorkflowEngine.ts`.
const SKIPPED_PRUNE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60 * 60);
/// Detect source changes, including replacement by rename and creation of the folder.
const DEFINITION_POLL: std::time::Duration = std::time::Duration::from_millis(300);

#[derive(Default)]
pub(crate) struct DefinitionsState {
    // Serialize inspecting, editing and publishing the state of the same directory.
    tracker: Mutex<DefinitionTracker>,
    changes: watch::Sender<()>,
    #[cfg(test)]
    test_target: Mutex<Option<Option<String>>>,
}

#[derive(Default)]
struct DefinitionTracker {
    fingerprint: Option<String>,
    revision: u64,
    problem: Option<String>,
}

impl DefinitionsState {
    fn reset(&self) {
        let mut guard = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
        *guard = DefinitionTracker::default();
    }

    #[cfg(test)]
    pub(crate) fn set_test_target(&self, override_where: Option<&str>) {
        let mut guard = self.test_target.lock().unwrap_or_else(|e| e.into_inner());
        *guard = Some(override_where.map(str::to_owned));
    }
}

pub(crate) fn task_error(err: &(impl std::fmt::Display + ?Sized)) -> Value {
    json!({"_tag": "WorkflowRequestError", "message": format!("Workflow request failed: {err}")})
}

/// A failure as `t3_workflow` answers it: its code and message.
pub(crate) type Refused = (&'static str, String);

fn invalid(message: impl Into<String>) -> Refused {
    ("invalid_request", message.into())
}

fn unavailable(_: impl std::fmt::Debug) -> Refused {
    ("orchestration_error", UNAVAILABLE.to_owned())
}

fn not_found(run_id: &str) -> Refused {
    invalid(format!("Workflow run {run_id} was not found."))
}

fn not_registered(workflow: &str) -> Refused {
    invalid(format!("No workflow named {workflow} is registered."))
}

/// Which service answers: off, nothing defined, or history kept from before.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mode {
    Off,
    Disabled,
    History,
}

fn now() -> String {
    crate::auth_service::iso(crate::platform::now_ms())
}

fn later(millis: i64) -> String {
    crate::auth_service::iso(crate::platform::now_ms() + millis)
}

fn open(state: &AppState) -> rusqlite::Result<Connection> {
    let conn = Connection::open_with_flags(
        state.paths.statev2_database(),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
    )?;
    crate::statev2::configure(&conn, false)?;
    Ok(conn)
}

/// `WorkflowStore.changes`: a run this server wrote to, for the streams.
static CHANGES: LazyLock<broadcast::Sender<()>> = LazyLock::new(|| broadcast::channel(64).0);

fn changed() {
    let _ = CHANGES.send(());
}

/// The engine is built once, when it is first needed.
static BUILT: AtomicBool = AtomicBool::new(false);

/// `WorkflowRuntime`: off unless `workflowsEnabled`; then an engine only when
/// runs are kept (`SELECT 1 FROM workflow_runs LIMIT 1`, kept when it cannot
/// be read). Built, the engine keeps only its definitions' schedules
/// (`triggersKeep`), which here is none.
fn mode(state: &AppState, conn: &Connection) -> Mode {
    let settings = state.settings.internal().unwrap_or_default();
    if settings["workflowsEnabled"] != true {
        return Mode::Off;
    }
    let kept = conn
        .query_row("SELECT 1 FROM workflow_runs LIMIT 1", [], |_| Ok(()))
        .optional()
        .map_or(true, |row| row.is_some());
    if !kept {
        return Mode::Disabled;
    }
    if !BUILT.swap(true, Ordering::SeqCst) {
        let _ = conn.execute("DELETE FROM workflow_triggers", []);
    }
    Mode::History
}

/// A row as a JSON object, by column name.
fn row_object(row: &Row) -> rusqlite::Result<Map<String, Value>> {
    let mut object = Map::new();
    for (index, name) in row.as_ref().column_names().iter().enumerate() {
        let value = match row.get_ref(index)? {
            rusqlite::types::ValueRef::Null => Value::Null,
            rusqlite::types::ValueRef::Integer(n) => json!(n),
            rusqlite::types::ValueRef::Real(n) => json!(n),
            rusqlite::types::ValueRef::Text(text) => json!(String::from_utf8_lossy(text)),
            rusqlite::types::ValueRef::Blob(_) => Value::Null,
        };
        object.insert((*name).to_owned(), value);
    }
    Ok(object)
}

fn select(
    conn: &Connection,
    sql: &str,
    values: impl rusqlite::Params,
) -> rusqlite::Result<Vec<Map<String, Value>>> {
    let mut statement = conn.prepare(sql)?;
    let rows = statement.query_map(values, row_object)?;
    rows.collect()
}

/// `jsonValue`: a JSON column, or null.
fn json_column(row: &Map<String, Value>, column: &str) -> Value {
    row.get(column)
        .and_then(Value::as_str)
        .and_then(|text| serde_json::from_str(text).ok())
        .unwrap_or(Value::Null)
}

fn text(row: &Map<String, Value>, column: &str) -> String {
    row.get(column)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

fn field(row: &Map<String, Value>, column: &str) -> Value {
    row.get(column).cloned().unwrap_or(Value::Null)
}

/// `toRun`, with nothing registered: a run that has not ended is `retired`,
/// and none resumes by itself.
fn to_run(row: &Map<String, Value>) -> Value {
    let mut run = json!({
        "runId": field(row, "run_id"),
        "workflow": field(row, "workflow"),
        "version": field(row, "version"),
        "title": field(row, "title"),
        "status": field(row, "status"),
        "detail": field(row, "detail"),
        "result": json_column(row, "result_json"),
        "pauses": field(row, "pauses"),
        "retired": row.get("ended_at").is_none_or(Value::is_null),
        "resumesAt": null,
        "parentRunId": field(row, "parent_run_id"),
        "parentStep": field(row, "parent_wait"),
        "startedAt": field(row, "started_at"),
        "updatedAt": field(row, "updated_at"),
        "endedAt": field(row, "ended_at"),
    });
    if row
        .get("tags_json")
        .and_then(Value::as_str)
        .is_some_and(|tags| tags != "[]")
    {
        run["tags"] = json_column(row, "tags_json");
    }
    if row.get("subject_json").is_some_and(Value::is_string) {
        run["subject"] = json_column(row, "subject_json");
    }
    run
}

fn run_row(conn: &Connection, run_id: &str) -> rusqlite::Result<Option<Map<String, Value>>> {
    Ok(select(
        conn,
        "SELECT * FROM workflow_runs WHERE run_id = ?1",
        [run_id],
    )?
    .into_iter()
    .next())
}

fn require_run(conn: &Connection, run_id: &str) -> Result<Map<String, Value>, Refused> {
    run_row(conn, run_id)
        .map_err(unavailable)?
        .ok_or_else(|| not_found(run_id))
}

/// `WorkflowStore.runs` (`previewColumns` when `preview` is true): the newest 500, with
/// top-level skipped runs counted apart.
fn runs(conn: &Connection, status: Option<&str>, preview: bool) -> rusqlite::Result<Vec<Value>> {
    let cols = if preview {
        "run_id, workflow, idempotency_key, version, engine_tag, title, status, detail,
         parent_run_id, parent_wait, pauses, held, tags_json, subject_json, started_at, updated_at, ended_at,
         COALESCE((SELECT preview_json FROM workflow_run_result_previews WHERE run_id = workflow_runs.run_id), result_json) AS result_json"
    } else {
        "*"
    };
    let rows = match status {
        None => select(
            conn,
            &format!(
                "SELECT * FROM (
                   SELECT {cols} FROM workflow_runs
                   WHERE NOT (status = 'skipped' AND parent_run_id IS NULL)
                   ORDER BY started_at DESC, rowid DESC LIMIT 500
                 )
                 UNION ALL
                 SELECT * FROM (
                   SELECT {cols} FROM workflow_runs
                   WHERE status = 'skipped' AND parent_run_id IS NULL
                   ORDER BY started_at DESC, rowid DESC LIMIT 500
                 )
                 UNION
                 SELECT {cols} FROM workflow_runs WHERE status = 'paused' OR run_id IN (
                     SELECT run_id FROM workflow_waits WHERE request_json IS NOT NULL AND signalled_at IS NULL
                 )
                 ORDER BY started_at DESC"
            ),
            [],
        )?,
        Some(status) => select(
            conn,
            &format!(
                "SELECT {cols} FROM workflow_runs WHERE status = ?1 ORDER BY started_at DESC, rowid DESC LIMIT 500"
            ),
            [status],
        )?,
    };
    Ok(rows.iter().map(to_run).collect())
}

/// `WorkflowStore.progress`: each run's step progress (done, failed, current/latest step).
fn progress_by_run(
    conn: &Connection,
    run_ids: &[String],
) -> rusqlite::Result<std::collections::HashMap<String, Value>> {
    if run_ids.is_empty() {
        return Ok(std::collections::HashMap::new());
    }
    let rows = select(
        conn,
        "SELECT run_id, name, kind, status, started_at, done, failed FROM (
           SELECT run_id, name, kind, status, started_at,
             SUM(status = 'completed') OVER (PARTITION BY run_id) AS done,
             SUM(status = 'failed') OVER (PARTITION BY run_id) AS failed,
             ROW_NUMBER() OVER (
               PARTITION BY run_id ORDER BY status = 'running' DESC, started_at DESC, rowid DESC
             ) AS latest
           FROM workflow_steps
           WHERE run_id IN (SELECT value FROM json_each(?1))
             AND kind != 'queue'
         ) WHERE latest = 1",
        [json!(run_ids).to_string()],
    )?;
    let mut map = std::collections::HashMap::with_capacity(rows.len());
    for row in rows {
        let run_id = text(&row, "run_id");
        map.insert(
            run_id,
            json!({
                "done": field(&row, "done"),
                "failed": field(&row, "failed"),
                "step": {
                    "name": field(&row, "name"),
                    "kind": field(&row, "kind"),
                    "status": field(&row, "status"),
                    "startedAt": field(&row, "started_at"),
                },
            }),
        );
    }
    Ok(map)
}

/// `Workflows.get`: the run, its steps, its open questions and what it refers to.
fn get(conn: &Connection, run_id: &str) -> Result<Value, Refused> {
    let row = require_run(conn, run_id)?;
    let steps = select(
        conn,
        "SELECT name, kind, status, attempts, detail, thread_id, environment_id, result_json,
                said, started_at, ended_at
         FROM workflow_steps WHERE run_id = ?1 ORDER BY started_at, rowid",
        [run_id],
    )
    .map_err(unavailable)?;
    let references = select(
        conn,
        "SELECT kind, key, address_json, title, url, state, steps_json, origin
         FROM workflow_run_references WHERE run_id = ?1 ORDER BY rowid",
        [run_id],
    )
    .map_err(unavailable)?;
    let open_questions = questions_for(conn, Some(run_id)).map_err(unavailable)?;
    Ok(json!({
        "run": to_run(&row),
        "references": references.iter().map(|r| json!({
            "kind": field(r, "kind"),
            "key": field(r, "key"),
            "address": json_column(r, "address_json"),
            "title": field(r, "title"),
            "url": field(r, "url"),
            "state": field(r, "state"),
            "steps": json_column(r, "steps_json"),
            "origin": field(r, "origin"),
        })).collect::<Vec<_>>(),
        "steps": steps.iter().map(|s| json!({
            "name": field(s, "name"),
            "kind": field(s, "kind"),
            "status": field(s, "status"),
            "attempts": field(s, "attempts"),
            "detail": field(s, "detail"),
            "threadId": field(s, "thread_id"),
            "environmentId": field(s, "environment_id"),
            "result": json_column(s, "result_json"),
            "said": field(s, "said"),
            "startedAt": field(s, "started_at"),
            "endedAt": field(s, "ended_at"),
        })).collect::<Vec<_>>(),
        "questions": open_questions,
    }))
}

/// `questions`: what open waits ask a person, oldest first, with the thread
/// the run last worked in.
fn questions(conn: &Connection) -> rusqlite::Result<Vec<Value>> {
    questions_for(conn, None)
}

fn questions_for(conn: &Connection, run_id: Option<&str>) -> rusqlite::Result<Vec<Value>> {
    let waits = match run_id {
        None => select(
            conn,
            "SELECT run_id, name, request_json, opened_at FROM workflow_waits
             WHERE request_json IS NOT NULL AND signalled_at IS NULL ORDER BY opened_at",
            [],
        )?,
        Some(run_id) => select(
            conn,
            "SELECT run_id, name, request_json, opened_at FROM workflow_waits
             WHERE run_id = ?1 AND request_json IS NOT NULL AND signalled_at IS NULL ORDER BY opened_at",
            [run_id],
        )?,
    };
    waits
        .iter()
        .map(|wait| {
            let run_id = text(wait, "run_id");
            let thread = select(
                conn,
                "SELECT thread_id, environment_id FROM workflow_steps
                 WHERE run_id = ?1 AND thread_id IS NOT NULL
                 ORDER BY started_at DESC, rowid DESC LIMIT 1",
                [&run_id],
            )?
            .first()
            .map_or(Value::Null, |row| {
                json!({"threadId": field(row, "thread_id"), "environmentId": field(row, "environment_id")})
            });
            let request = json_column(wait, "request_json");
            let mut question = json!({
                "runId": run_id,
                "name": field(wait, "name"),
                "request": request,
                "askedAt": field(wait, "opened_at"),
                "thread": thread,
            });
            if let Some(kind) = request["kind"].as_str() {
                question["kind"] = json!(kind);
            }
            Ok(question)
        })
        .collect()
}

/// `KeyValues.list`: keys starting with `prefix`, in key order.
fn stored(conn: &Connection, prefix: &str) -> rusqlite::Result<Vec<Value>> {
    let after = format!("{prefix}\u{10FFFF}");
    Ok(select(
        conn,
        "SELECT key, value_json FROM workflow_store WHERE key >= ?1 AND key < ?2 ORDER BY key",
        params![prefix, after],
    )?
    .iter()
    .map(|row| json!({"key": field(row, "key"), "value": json_column(row, "value_json")}))
    .collect())
}

/// Where a signal goes: a run's wait, or the oldest open wait on a workflow's channel.
#[derive(Clone, Debug)]
pub(crate) enum Address {
    Run { run_id: String, wait: String },
    Channel { workflow: String, channel: String },
}

impl Address {
    /// `mailAddress`.
    fn mail(&self) -> String {
        match self {
            Address::Run { run_id, wait } => json!(["run", run_id, wait]).to_string(),
            Address::Channel { workflow, channel } => json!(["key", workflow, channel]).to_string(),
        }
    }
}

/// `waitAt`: the open wait at `address`.
fn wait_at(conn: &Connection, address: &Address) -> rusqlite::Result<Option<Map<String, Value>>> {
    let rows = match address {
        Address::Run { run_id, wait } => select(
            conn,
            "SELECT run_id, name, token, schema_json, request_json FROM workflow_waits
             WHERE run_id = ?1 AND name = ?2 AND signalled_at IS NULL",
            [run_id, wait],
        )?,
        Address::Channel { workflow, channel } => select(
            conn,
            "SELECT run_id, name, token, schema_json, request_json FROM workflow_waits
             WHERE workflow = ?1 AND key = ?2 AND signalled_at IS NULL
             ORDER BY opened_at LIMIT 1",
            [workflow, channel],
        )?,
    };
    Ok(rows.into_iter().next())
}

fn signal_seen(conn: &Connection, signal_id: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT 1 FROM workflow_signals WHERE signal_id = ?1",
        [signal_id],
        |_| Ok(()),
    )
    .optional()
    .map(|row| row.is_some())
}

/// `waitSignalled`: claims the wait for `woke`, once; a signal id that
/// already woke a wait claims nothing.
fn wait_signalled(
    conn: &mut Connection,
    run_id: &str,
    name: &str,
    woke: &Value,
    signal_id: Option<&str>,
) -> rusqlite::Result<bool> {
    let at = now();
    let transaction = conn.transaction()?;
    let taken = transaction
        .query_row(
            "UPDATE workflow_waits SET signalled_at = ?1, woke_json = ?2
             WHERE run_id = ?3 AND name = ?4 AND signalled_at IS NULL
             RETURNING name",
            params![at, woke.to_string(), run_id, name],
            |_| Ok(()),
        )
        .optional()?
        .is_some();
    if taken {
        if let Some(signal_id) = signal_id {
            let receipt = transaction
                .query_row(
                    "INSERT INTO workflow_signals (signal_id, kept_until)
                     VALUES (?1, MAX(?2, COALESCE(
                       (SELECT expires_at FROM workflow_mail WHERE signal_id = ?1), ''
                     )))
                     ON CONFLICT (signal_id) DO NOTHING
                     RETURNING signal_id",
                    params![signal_id, later(SEVEN_DAYS_MS)],
                    |_| Ok(()),
                )
                .optional()?;
            if receipt.is_none() {
                return Ok(false);
            }
        }
    }
    transaction.commit()?;
    if taken {
        changed();
    }
    Ok(taken)
}

/// `mailPut`: the signal kept for a wait that has not opened.
fn mail_put(
    conn: &mut Connection,
    signal_id: &str,
    address: &Address,
    value_json: &str,
    expires_at: &str,
    sender: &Value,
) -> rusqlite::Result<()> {
    let transaction = conn.transaction()?;
    transaction.execute(
        "INSERT INTO workflow_mail (signal_id, address, value_json, expires_at, sender_json)
         VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT (signal_id) DO NOTHING",
        params![
            signal_id,
            address.mail(),
            value_json,
            expires_at,
            sender.to_string()
        ],
    )?;
    transaction.execute(
        "UPDATE workflow_signals SET kept_until = ?2 WHERE signal_id = ?1 AND kept_until < ?2",
        params![signal_id, expires_at],
    )?;
    transaction.commit()
}

#[derive(PartialEq, Eq)]
enum MailOutcome {
    Delivered,
    Claimed,
    Gone,
}

/// `mailDeliver`: the kept signal handed to a wait that opened.
fn mail_deliver(
    conn: &mut Connection,
    signal_id: &str,
    run_id: &str,
    name: &str,
    woke: &Value,
) -> rusqlite::Result<MailOutcome> {
    let at = now();
    let transaction = conn.transaction()?;
    if signal_seen(&transaction, signal_id)? {
        transaction.execute(
            "DELETE FROM workflow_mail WHERE signal_id = ?1",
            [signal_id],
        )?;
        transaction.commit()?;
        return Ok(MailOutcome::Gone);
    }
    let claimed = transaction
        .query_row(
            "UPDATE workflow_waits SET signalled_at = ?1, woke_json = ?2
             WHERE run_id = ?3 AND name = ?4 AND signalled_at IS NULL
             RETURNING name",
            params![at, woke.to_string(), run_id, name],
            |_| Ok(()),
        )
        .optional()?;
    if claimed.is_none() {
        transaction.commit()?;
        return Ok(MailOutcome::Claimed);
    }
    let copy: Option<String> = transaction
        .query_row(
            "DELETE FROM workflow_mail WHERE signal_id = ?1 RETURNING expires_at",
            [signal_id],
            |row| row.get(0),
        )
        .optional()?;
    // Failing undoes the claim: the dropped transaction rolls back.
    let Some(expires_at) = copy else {
        return Ok(MailOutcome::Gone);
    };
    let keep = later(SEVEN_DAYS_MS);
    let receipt = transaction
        .query_row(
            "INSERT INTO workflow_signals (signal_id, kept_until) VALUES (?1, ?2)
             ON CONFLICT (signal_id) DO NOTHING RETURNING signal_id",
            params![signal_id, if expires_at > keep { expires_at } else { keep }],
            |_| Ok(()),
        )
        .optional()?;
    if receipt.is_none() {
        return Ok(MailOutcome::Gone);
    }
    transaction.commit()?;
    changed();
    Ok(MailOutcome::Delivered)
}

/// `Workflows.signal`: wakes the wait at `address` with `value`, or keeps it
/// for one that opens later. With nothing registered the wake reaches no
/// engine: the claim is what stays.
fn signal(
    conn: &mut Connection,
    address: &Address,
    value: &Value,
    signal_id: &str,
    label: Option<&str>,
    session: Option<&str>,
) -> Result<&'static str, Refused> {
    if signal_seen(conn, signal_id).map_err(unavailable)? {
        return Ok("already_delivered");
    }
    let value_json = value.to_string();
    let mut sender = json!({});
    if let Some(label) = label {
        sender["answeredBy"] = json!(label);
    }
    if let Some(session) = session {
        sender["answeredBySession"] = json!(session);
    }
    sender["answeredAt"] = json!(now());
    let kept_sender = |conn: &Connection| -> rusqlite::Result<Option<Value>> {
        let kept: Option<String> = conn.query_row(
            "SELECT sender_json FROM workflow_mail WHERE signal_id = ?1 AND sender_json IS NOT NULL",
            [signal_id], |row| row.get(0),
        ).optional()?;
        Ok(kept.and_then(|text| serde_json::from_str(&text).ok()))
    };
    let wake = |wait: &Map<String, Value>, sender: &Value| {
        let mut answer = value.clone();
        let schema = wait["schema_json"].as_str().unwrap_or_default();
        if let Some(fields) = answer
            .as_object_mut()
            .filter(|_| !wait["request_json"].is_null() && schema.contains("\"answeredAt\""))
        {
            for key in ["answeredBy", "answeredBySession", "answeredAt"] {
                fields.shift_remove(key);
                if let Some(field) = sender.get(key).filter(|_| {
                    key != "answeredBySession" || schema.contains("\"answeredBySession\"")
                }) {
                    fields.insert(key.to_owned(), field.clone());
                }
            }
        }
        json!({"expired": false, "value": answer})
    };
    if let Some(first) = kept_sender(conn).map_err(unavailable)? {
        sender = first;
    }
    while let Some(wait) = wait_at(conn, address).map_err(unavailable)? {
        let name = text(&wait, "name");
        let woke = wake(&wait, &sender);
        if let Err(rejection) = crate::run_output::check_output(
            &json_column(&wait, "schema_json"),
            &woke["value"].to_string(),
        ) {
            return Err(invalid(format!(
                "The value does not fit what {name} waits for. {rejection}"
            )));
        }
        let run_id = text(&wait, "run_id");
        if wait_signalled(conn, &run_id, &name, &woke, Some(signal_id)).map_err(unavailable)? {
            return Ok("delivered");
        }
        if signal_seen(conn, signal_id).map_err(unavailable)? {
            return Ok("already_delivered");
        }
    }
    let expires_at = later(SEVEN_DAYS_MS);
    if signal_seen(conn, signal_id).map_err(unavailable)? {
        return Ok("already_delivered");
    }
    mail_put(conn, signal_id, address, &value_json, &expires_at, &sender).map_err(unavailable)?;
    if let Some(first) = kept_sender(conn).map_err(unavailable)? {
        sender = first;
    }
    loop {
        let Some(late) = wait_at(conn, address).map_err(unavailable)? else {
            return Ok("buffered");
        };
        let woke = wake(&late, &sender);
        if crate::run_output::check_output(
            &json_column(&late, "schema_json"),
            &woke["value"].to_string(),
        )
        .is_err()
        {
            return Ok("buffered");
        }
        match mail_deliver(
            conn,
            signal_id,
            &text(&late, "run_id"),
            &text(&late, "name"),
            &woke,
        )
        .map_err(unavailable)?
        {
            MailOutcome::Delivered | MailOutcome::Gone => return Ok("delivered"),
            MailOutcome::Claimed => {}
        }
    }
}

/// `runEnded`: ends the run unless it ended first, closing its waits.
fn run_ended(
    conn: &mut Connection,
    run_id: &str,
    status: &str,
    detail: Option<&str>,
) -> rusqlite::Result<bool> {
    let at = now();
    let transaction = conn.transaction()?;
    let ended = transaction
        .query_row(
            "UPDATE workflow_runs
             SET status = ?1, detail = ?2, result_json = 'null', pauses = 0, updated_at = ?3,
                 ended_at = ?3
             WHERE run_id = ?4 AND ended_at IS NULL
             RETURNING run_id",
            params![status, detail, at, run_id],
            |_| Ok(()),
        )
        .optional()?
        .is_some();
    transaction.execute("DELETE FROM workflow_waits WHERE run_id = ?1", [run_id])?;
    if ended {
        transaction.execute(
            "DELETE FROM workflow_pool_places WHERE run_id = ?1",
            [run_id],
        )?;
    }
    transaction.commit()?;
    changed();
    Ok(ended)
}

/// `ended`: tells the run that invoked this one, if one did, how it ended.
fn ended(conn: &mut Connection, run_id: &str) {
    let Ok(Some(row)) = run_row(conn, run_id) else {
        return;
    };
    let (Some(parent), Some(wait)) = (
        row.get("parent_run_id").and_then(Value::as_str),
        row.get("parent_wait").and_then(Value::as_str),
    ) else {
        return;
    };
    if row.get("ended_at").is_none_or(Value::is_null) {
        return;
    }
    let mut value =
        json!({"outcome": field(&row, "status"), "value": json_column(&row, "result_json")});
    if let Some(detail) = row.get("detail").filter(|d| !d.is_null()) {
        value["reason"] = detail.clone();
    }
    let address = Address::Run {
        run_id: parent.to_owned(),
        wait: wait.to_owned(),
    };
    let _ = signal(
        conn,
        &address,
        &value,
        &format!("{run_id}/ended"),
        None,
        None,
    );
}

/// A step's thread still working for the run (`runningThreads`).
struct RunningThread {
    thread_id: String,
    environment_id: Option<String>,
    turn_id: Option<String>,
}

fn running_threads(conn: &Connection, run_id: &str) -> rusqlite::Result<Vec<RunningThread>> {
    Ok(select(
        conn,
        "SELECT thread_id, environment_id, turn_id FROM workflow_steps
         WHERE run_id = ?1 AND status = 'running' AND thread_id IS NOT NULL",
        [run_id],
    )?
    .iter()
    .map(|row| RunningThread {
        thread_id: text(row, "thread_id"),
        environment_id: row
            .get("environment_id")
            .and_then(Value::as_str)
            .map(str::to_owned),
        turn_id: row
            .get("turn_id")
            .and_then(Value::as_str)
            .map(str::to_owned),
    })
    .collect())
}

/// `WorkflowAgents.interrupt` for a thread here: its turn is stopped. A
/// thread in a linked environment is not reached yet.
async fn stop_thread(state: &Arc<AppState>, thread: &RunningThread) {
    if thread
        .environment_id
        .as_deref()
        .is_some_and(|id| id != crate::mcp_oauth::McpHost::environment_id(&**state))
    {
        return;
    }
    let known = state
        .control
        .store
        .read()
        .await
        .threads
        .contains_key(&thread.thread_id);
    if !known {
        return;
    }
    let command_id = format!(
        "workflow:interrupt:{}:{}:{}",
        thread.thread_id,
        thread.turn_id.as_deref().unwrap_or_default(),
        crate::platform::now_ms()
    );
    let command = match &thread.turn_id {
        Some(turn) => json!({"type": "run.interrupt", "commandId": command_id,
            "threadId": thread.thread_id, "runId": turn, "reason": "Its workflow run was cancelled"}),
        None => json!({"type": "thread.stop", "commandId": command_id,
            "threadId": thread.thread_id, "reason": "Its workflow run was cancelled"}),
    };
    let _ = crate::dispatch_orchestration_command(state.clone(), command).await;
}

/// `Workflows.cancel`: ends the run as cancelled, tells its parent, stops
/// what its steps were doing, and cancels what it invoked. With nothing
/// registered no cleanup (`onEnd`) runs.
fn cancel<'a>(
    state: &'a Arc<AppState>,
    conn: &'a mut Connection,
    run_id: &'a str,
    reason: Option<&'a str>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Refused>> + Send + 'a>> {
    Box::pin(async move {
        let row = require_run(conn, run_id)?;
        if !row.get("ended_at").is_none_or(Value::is_null) {
            return Ok(());
        }
        let threads = running_threads(conn, run_id).map_err(unavailable)?;
        if !run_ended(conn, run_id, "cancelled", reason).map_err(unavailable)? {
            return Ok(());
        }
        ended(conn, run_id);
        for thread in &threads {
            stop_thread(state, thread).await;
        }
        conn.execute(
            "UPDATE workflow_steps SET status = 'failed', detail = 'cancelled', ended_at = ?1
             WHERE run_id = ?2 AND status = 'running' AND name != ?3",
            params![now(), run_id, END_STEP],
        )
        .map_err(unavailable)?;
        changed();
        let children = select(
            conn,
            "SELECT run_id FROM workflow_runs WHERE parent_run_id = ?1 AND ended_at IS NULL",
            [run_id],
        )
        .map_err(unavailable)?;
        for child in children {
            let child = text(&child, "run_id");
            let _ = cancel(state, &mut *conn, &child, reason).await;
        }
        Ok(())
    })
}

fn store_set(conn: &Connection, key: &str, value: &Value) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO workflow_store (key, value_json, updated_at) VALUES (?1, ?2, ?3)
         ON CONFLICT (key) DO UPDATE
         SET value_json = excluded.value_json, updated_at = excluded.updated_at",
        params![key, value.to_string(), now()],
    )
    .map(|_| ())
}

/// The schema's refusal of a blank text, as effect words it.
fn blank(name: &str) -> Refused {
    (
        "invalid_arguments",
        format!("Expected a non-blank string\n  at [{}]", json!(name)),
    )
}

/// A text argument as the reference's `TrimmedNonEmptyString` decodes it.
fn trimmed(input: &Value, name: &str) -> Result<Option<String>, Refused> {
    match input.get(name) {
        None => Ok(None),
        Some(value) => match value.as_str().map(str::trim) {
            Some(text) if !text.is_empty() => Ok(Some(text.to_owned())),
            _ => Err(blank(name)),
        },
    }
}

/// A name argument as the reference's `ExactName` decodes it: kept as given, never blank.
fn exact(input: &Value, name: &str) -> Result<Option<String>, Refused> {
    match input.get(name) {
        None => Ok(None),
        Some(value) => match value.as_str() {
            Some(text) if !text.trim().is_empty() => Ok(Some(text.to_owned())),
            _ => Err(blank(name)),
        },
    }
}

fn required<T>(value: Option<T>, name: &str) -> Result<T, Refused> {
    value.ok_or_else(|| invalid(format!("This action needs `{name}`.")))
}

/// A run as the tool answers it: its output schema keeps the run and its
/// steps, not what it refers to.
fn answered(mut run: Value) -> Value {
    if let Some(fields) = run.as_object_mut() {
        fields.remove("references");
    }
    run
}

/// The refusal a service with no engine gives a change.
fn refusal(mode: Mode) -> Refused {
    invalid(if mode == Mode::Off { OFF } else { DISABLED })
}

/// `t3_workflow`, after its caller check: the handler's answer for `input`.
/// `Err(("invalid_arguments", problem))` is an argument its schema turns down.
pub(crate) async fn tool(
    state: &Arc<AppState>,
    input: &Value,
    client_label: &str,
) -> Result<Value, Refused> {
    let action = input["action"].as_str().unwrap_or_default();
    let workflow = trimmed(input, "workflow")?;
    let idempotency_key = trimmed(input, "idempotencyKey")?;
    let run_id = trimmed(input, "runId")?;
    let wait = exact(input, "wait")?;
    let key = exact(input, "key")?;
    let channel = trimmed(input, "channel")?;
    let signal_id = trimmed(input, "signalId")?;
    let reason = input.get("reason").and_then(Value::as_str);
    let status = input.get("status").and_then(Value::as_str);
    let mut conn = open(state).map_err(unavailable)?;
    let mode = mode(state, &conn);
    let off = || invalid(OFF);
    if READ_ACTIONS.contains(&action) {
        return match action {
            "questions" => match mode {
                Mode::Off => Err(off()),
                Mode::Disabled => Ok(json!({"questions": []})),
                Mode::History => {
                    let mut open = questions(&conn).map_err(unavailable)?;
                    if let Some(kind) = input["kind"].as_str() {
                        open.retain(|question| question["kind"] == kind);
                    }
                    Ok(json!({"questions": open}))
                }
            },
            "store" => match mode {
                Mode::Off => Err(off()),
                Mode::Disabled => Ok(json!({"entries": []})),
                Mode::History => Ok(
                    json!({"entries": stored(&conn, key.as_deref().unwrap_or_default()).map_err(unavailable)?}),
                ),
            },
            "list" => match mode {
                Mode::Off => Err(off()),
                Mode::Disabled => {
                    let paged = input.get("limit").is_some_and(|v| !v.is_null())
                        || input.get("before").is_some_and(|v| !v.is_null());
                    if paged {
                        Ok(json!({"runs": [], "more": false}))
                    } else {
                        Ok(json!({"runs": []}))
                    }
                }
                Mode::History => {
                    let limit_arg = input.get("limit").and_then(Value::as_i64);
                    let before_arg = input.get("before").and_then(Value::as_str);
                    let paged = limit_arg.is_some() || before_arg.is_some();
                    if let Some(before) = before_arg {
                        let exists: Option<i64> = conn
                            .query_row(
                                "SELECT 1 FROM workflow_runs WHERE run_id = ?1",
                                [before],
                                |row| row.get(0),
                            )
                            .optional()
                            .map_err(unavailable)?;
                        if exists.is_none() {
                            return Err(invalid(format!("No run {before} to list after.")));
                        }
                    }
                    let tag_arg = input["tag"].as_str();
                    let subject_arg = input["subject"].as_str();
                    if !paged && tag_arg.is_none() && subject_arg.is_none() {
                        let all = runs(&conn, status, true).map_err(unavailable)?;
                        return Ok(json!({"runs": all}));
                    }
                    if !paged && status.is_none() {
                        // Skipped top-level runs keep their own 500-row budget even when filtering
                        // by tag or subject, matching `WorkflowEngine.ts:1601-1611`.
                        let base_query = |skipped_clause: &str| {
                            format!(
                                "SELECT r.*,
                                   COALESCE((SELECT preview_json FROM workflow_run_result_previews WHERE run_id = r.run_id), r.result_json) AS result_json
                                 FROM workflow_runs AS r
                                 WHERE (?1 IS NULL OR EXISTS (SELECT 1 FROM json_each(r.tags_json) WHERE value = ?1))
                                   AND (?2 IS NULL OR subject_key = ?2 OR subject_url = ?2 OR run_id IN (
                                       SELECT run_id FROM workflow_run_references
                                       WHERE kind IN ('issue', 'pullRequest') AND (url = ?2 OR key = ?2)
                                   ))
                                   {skipped_clause}
                                 ORDER BY started_at DESC, rowid DESC LIMIT 500"
                            )
                        };
                        let normal = select(
                            &conn,
                            &base_query(
                                "AND NOT (r.status = 'skipped' AND r.parent_run_id IS NULL)",
                            ),
                            params![tag_arg, subject_arg],
                        )
                        .map_err(unavailable)?;
                        let skipped = select(
                            &conn,
                            &base_query("AND (r.status = 'skipped' AND r.parent_run_id IS NULL)"),
                            params![tag_arg, subject_arg],
                        )
                        .map_err(unavailable)?;
                        let mut seen = std::collections::HashSet::new();
                        let mut combined: Vec<Value> = normal
                            .iter()
                            .chain(skipped.iter())
                            .filter(|row| {
                                row["run_id"]
                                    .as_str()
                                    .is_some_and(|id| seen.insert(id.to_owned()))
                            })
                            .map(to_run)
                            .collect();
                        combined.sort_by(|a, b| {
                            b["startedAt"]
                                .as_str()
                                .unwrap_or("")
                                .cmp(a["startedAt"].as_str().unwrap_or(""))
                        });
                        return Ok(json!({"runs": combined}));
                    }
                    let limit = limit_arg.unwrap_or(500).clamp(1, 500);
                    let fetch_limit = if paged { limit + 1 } else { limit };
                    let skipped_clause = if status.is_none() && paged {
                        "AND NOT (r.status = 'skipped' AND r.parent_run_id IS NULL)"
                    } else {
                        ""
                    };
                    let before_clause = if before_arg.is_some() {
                        "AND (r.started_at, r.rowid) < (SELECT b.started_at, b.rowid FROM workflow_runs b WHERE b.run_id = ?4)"
                    } else {
                        ""
                    };
                    let query = format!(
                        "SELECT r.*,
                           COALESCE((SELECT preview_json FROM workflow_run_result_previews WHERE run_id = r.run_id), r.result_json) AS result_json
                         FROM workflow_runs AS r
                         WHERE (?1 IS NULL OR status = ?1)
                           AND (?2 IS NULL OR EXISTS (SELECT 1 FROM json_each(r.tags_json) WHERE value = ?2))
                           AND (?3 IS NULL OR subject_key = ?3 OR subject_url = ?3 OR run_id IN (
                               SELECT run_id FROM workflow_run_references
                               WHERE kind IN ('issue', 'pullRequest') AND (url = ?3 OR key = ?3)
                           ))
                           {skipped_clause}
                           {before_clause}
                         ORDER BY started_at DESC, rowid DESC LIMIT ?5"
                    );
                    let rows = select(
                        &conn,
                        &query,
                        params![status, tag_arg, subject_arg, before_arg, fetch_limit],
                    )
                    .map_err(unavailable)?;
                    let all: Vec<Value> = rows.iter().map(to_run).collect();
                    if paged {
                        let more = all.len() > limit as usize;
                        let page: Vec<Value> = all.into_iter().take(limit as usize).collect();
                        Ok(json!({"runs": page, "more": more}))
                    } else {
                        Ok(json!({"runs": all}))
                    }
                }
            },
            _ => {
                let run_id = required(run_id, "runId")?;
                match mode {
                    Mode::Off => Err(off()),
                    Mode::Disabled => Err(not_found(&run_id)),
                    Mode::History => get(&conn, &run_id).map(answered),
                }
            }
        };
    }
    match action {
        "hooks" => match mode {
            Mode::Off => Err(off()),
            _ => Ok(json!({"hooks": []})),
        },
        "start" => {
            let name = required(workflow, "workflow")?;
            required(idempotency_key, "idempotencyKey")?;
            match mode {
                Mode::History => Err(not_registered(&name)),
                _ => Err(refusal(mode)),
            }
        }
        "signal" => {
            let value = required(input.get("value"), "value")?;
            let by_run = run_id.is_some() || wait.is_some();
            let by_channel = workflow.is_some() || channel.is_some();
            if by_run && by_channel {
                return Err(invalid(
                    "Address a signal with `runId` and `wait`, or with `workflow` and `channel`, not both.",
                ));
            }
            let address =
                match (run_id, wait, workflow, channel) {
                    (Some(run_id), Some(wait), _, _) => Address::Run { run_id, wait },
                    (_, _, Some(workflow), Some(channel)) => Address::Channel { workflow, channel },
                    _ => return Err(invalid(
                        "Address a signal with `runId` and `wait`, or `workflow` and `channel`.",
                    )),
                };
            let id = signal_id.unwrap_or_else(|| crate::platform::uuid_v4().to_string());
            if mode != Mode::History {
                return Err(refusal(mode));
            }
            let delivery = signal(&mut conn, &address, value, &id, Some(client_label), None)?;
            if delivery == "already_delivered" {
                Ok(json!({"delivery": "delivered", "alreadyDelivered": true}))
            } else {
                Ok(json!({"delivery": delivery}))
            }
        }
        "withdraw" => {
            let run_id = required(run_id, "runId")?;
            let wait = required(wait, "wait")?;
            if mode != Mode::History {
                return Err(refusal(mode));
            }
            require_run(&conn, &run_id)?;
            let address = Address::Run {
                run_id: run_id.clone(),
                wait: wait.clone(),
            };
            let withdrawal = match wait_at(&conn, &address).map_err(unavailable)? {
                Some(row) if !row["request_json"].is_null() => {
                    let woke = json!({
                        "expired": true,
                        "value": null,
                        "withdrawn": { "by": client_label, "reason": reason },
                    });
                    if wait_signalled(&mut conn, &run_id, &wait, &woke, None)
                        .map_err(unavailable)?
                    {
                        "withdrawn"
                    } else {
                        "not_open"
                    }
                }
                _ => "not_open",
            };
            let mut reply = answered(get(&conn, &run_id)?);
            if let Some(fields) = reply.as_object_mut() {
                fields.insert("withdrawal".into(), json!(withdrawal));
            }
            Ok(reply)
        }
        "store_set" | "store_delete" => {
            let key = required(key, "key")?;
            let value = if action == "store_set" {
                Some(required(input.get("value"), "value")?)
            } else {
                None
            };
            if mode != Mode::History {
                return Err(refusal(mode));
            }
            match value {
                Some(value) => store_set(&conn, &key, value),
                None => conn
                    .execute("DELETE FROM workflow_store WHERE key = ?1", [&key])
                    .map(|_| ()),
            }
            .map_err(unavailable)?;
            Ok(json!({"entries": stored(&conn, &key).map_err(unavailable)?}))
        }
        _ => {
            let run_id = required(run_id, "runId")?;
            if mode != Mode::History {
                return Err(refusal(mode));
            }
            if action == "resume" {
                let row = require_run(&conn, &run_id)?;
                return Err(not_registered(&text(&row, "engine_tag")));
            }
            cancel(state, &mut conn, &run_id, reason).await?;
            get(&conn, &run_id).map(answered)
        }
    }
}

fn enabled(state: &AppState) -> bool {
    state.settings.internal().unwrap_or_default()["workflowsEnabled"] == true
}

/// What the definitions loader says of the workflows folder now. The snapshot
/// of a server with workflows on carries `{ revision, problem }`.
fn definition(state: &AppState) -> Value {
    let summary = state.workflow_definitions.current(state);
    json!({"revision": summary.revision, "problem": summary.problem})
}

/// `Workflows.watch`'s snapshot: the workflows registered (none), the recent
/// runs and the open questions; with workflows on, also the definitions' state.
fn snapshot(state: &AppState) -> Value {
    let empty = json!({"workflows": [], "runs": [], "questions": []});
    let Ok(conn) = open(state) else {
        return if enabled(state) {
            json!({"workflows": [], "runs": [], "questions": [], "definition": definition(state)})
        } else {
            state.workflow_definitions.reset();
            empty
        };
    };
    match mode(state, &conn) {
        Mode::Off => {
            state.workflow_definitions.reset();
            empty
        }
        Mode::Disabled => {
            json!({"workflows": [], "runs": [], "questions": [], "definition": definition(state)})
        }
        Mode::History => {
            let mut list = runs(&conn, None, true).unwrap_or_default();
            let run_ids: Vec<String> = list
                .iter()
                .filter_map(|r| r["runId"].as_str().map(str::to_owned))
                .collect();
            if let Ok(progress) = progress_by_run(&conn, &run_ids) {
                for run in &mut list {
                    if let Some(id) = run["runId"].as_str() {
                        if let Some(p) = progress.get(id) {
                            run["progress"] = p.clone();
                        }
                    }
                }
            }
            json!({
                "workflows": [],
                "runs": list,
                "questions": questions(&conn).unwrap_or_default(),
                "definition": definition(state),
            })
        }
    }
}

/// `WorkflowStore.counts`: what waits on a person, what has not ended, and every run.
fn counts(state: &AppState) -> Value {
    let none = json!({"needsYou": 0, "active": 0, "total": 0});
    let Ok(conn) = open(state) else {
        return none;
    };
    if mode(state, &conn) != Mode::History {
        return none;
    }
    conn.query_row(
        "SELECT
           (SELECT COUNT(*) FROM workflow_waits
             WHERE request_json IS NOT NULL AND signalled_at IS NULL),
           (SELECT COUNT(*) FROM workflow_runs WHERE status = 'paused'),
           (SELECT COUNT(*) FROM workflow_runs WHERE ended_at IS NULL),
           (SELECT COUNT(*) FROM workflow_runs)",
        [],
        |row| {
            let (questions, paused, active, total): (i64, i64, i64, i64) =
                (row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?);
            Ok(json!({"needsYou": questions + paused, "active": active, "total": total}))
        },
    )
    .unwrap_or(none)
}

/// How long a burst of writes settles before the streams look again (`WATCH_SETTLE`).
const SETTLE: std::time::Duration = std::time::Duration::from_millis(100);

/// `workflows.subscribe` (`counts` false) and `workflows.counts`: the value
/// now, and again once a burst of changes to runs settles. Counts that did
/// not move are not sent again. Turning workflows on or off starts over with
/// the other service's value. Never returns.
pub(crate) async fn stream<F, Fut>(state: &Arc<AppState>, counted: bool, send: F)
where
    F: Fn(Value) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let mut settings = state.settings.subscribe();
    let mut changes = CHANGES.subscribe();
    let mut definitions = (!counted).then(|| state.workflow_definitions.changes.subscribe());
    let mut on = enabled(state);
    let mut last: Option<Value> = None;
    loop {
        let read_state = state.clone();
        let Ok(value) = tokio::task::spawn_blocking(move || {
            if counted {
                counts(&read_state)
            } else {
                snapshot(&read_state)
            }
        })
        .await
        else {
            return;
        };
        if last.as_ref() != Some(&value) {
            send(json!([value.clone()])).await;
        }
        last = Some(value);
        // Listen whenever workflows are enabled so definition revisions stream even when
        // no runs exist yet (Mode::Disabled), as well as run updates in Mode::History.
        let live = on;
        loop {
            tokio::select! {
                change = changes.recv(), if live => {
                    if matches!(change, Err(broadcast::error::RecvError::Closed)) {
                        return std::future::pending().await;
                    }
                    while tokio::time::timeout(SETTLE, changes.recv()).await.is_ok() {}
                    break;
                }
                _ = async {
                    if let Some(definitions) = &mut definitions {
                        let _ = definitions.changed().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                }, if live => break,
                turned = settings.recv() => {
                    if matches!(turned, Err(broadcast::error::RecvError::Closed)) {
                        return std::future::pending().await;
                    }
                    if enabled(state) != on {
                        on = !on;
                        last = None;
                        break;
                    }
                }
            }
        }
    }
}

/// One poll services all connected snapshot subscribers. Keep filesystem I/O off the executor.
pub(crate) async fn watch_definitions(state: Arc<AppState>) {
    let mut interval = tokio::time::interval(DEFINITION_POLL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        if state.workflow_definitions.changes.receiver_count() == 0 {
            continue;
        }
        let state = state.clone();
        let _ = tokio::task::spawn_blocking(move || {
            state.workflow_definitions.current(&state);
        })
        .await;
    }
}

/// `WorkflowRequestError`.
fn request_error((_, message): Refused) -> Value {
    json!({"_tag": "WorkflowRequestError", "message": message})
}

/// The newest runs about an address or a typed issue or change request, and their open questions.
pub(crate) fn about(state: &AppState, input: &Value) -> Result<Value, Value> {
    let sql_error = |e| request_error(unavailable(e));
    let conn = open(state).map_err(sql_error)?;
    match mode(state, &conn) {
        Mode::Off => return Err(request_error(invalid(OFF))),
        Mode::Disabled => return Ok(json!({"runs":[],"questions":[]})),
        Mode::History => {}
    }
    let subject = input["subject"].as_str().unwrap_or_default();
    let identity = if let Some(issue) = input.get("issue") {
        Some((
            "issue",
            json!([
                issue["tracker"],
                issue["host"].as_str().unwrap_or(""),
                issue["scope"].as_str().unwrap_or("").to_lowercase(),
                issue["key"]
            ])
            .to_string(),
        ))
    } else {
        input.get("pullRequest").map(|pr| {
            let mut link = pr.clone();
            link["url"] = json!(subject);
            let host = crate::mcp_oauth::pull_request_host(&link);
            let repository = crate::repository_identity::canonical_repository_path(
                pr["repository"].as_str().unwrap_or("").trim(),
            )
            .to_lowercase();
            (
                "pullRequest",
                json!([host, repository, pr["number"]]).to_string(),
            )
        })
    };
    let (kind, key) = identity.unzip();
    // Equal timestamps keep the address hits ahead of additional identity hits. Reading
    // the table once deduplicates a run which matched both forms.
    let rows = select(
        &conn,
        "SELECT workflow_runs.*,
           COALESCE((SELECT preview_json FROM workflow_run_result_previews WHERE run_id = workflow_runs.run_id), result_json) AS result_json
         FROM workflow_runs
         WHERE subject_url = ?1 OR subject_key = ?1
            OR (subject_kind = ?2 AND subject_key = ?3)
            OR run_id IN (
                SELECT run_id FROM workflow_run_references
                WHERE kind IN ('issue', 'pullRequest')
                  AND (url = ?1 OR key = ?1 OR (kind = ?2 AND key = ?3))
            )
         ORDER BY started_at DESC, CASE WHEN subject_url = ?1 OR subject_key = ?1 THEN 0 ELSE 1 END,
                  rowid DESC LIMIT 500",
        params![subject, kind, key],
    )
    .map_err(sql_error)?;
    let runs: Vec<_> = rows.iter().map(to_run).collect();
    let ids: std::collections::HashSet<_> =
        runs.iter().filter_map(|r| r["runId"].as_str()).collect();
    let open: Vec<_> = questions(&conn)
        .map_err(sql_error)?
        .into_iter()
        .filter(|q| q["runId"].as_str().is_some_and(|id| ids.contains(id)))
        .collect();
    Ok(json!({"runs":runs,"questions":open}))
}

/// `workflows.get`: a run with its steps and what it refers to.
pub(crate) fn get_run(state: &AppState, run_id: &str) -> Result<Value, Value> {
    let conn = open(state).map_err(|e| request_error(unavailable(e)))?;
    match mode(state, &conn) {
        Mode::Off => Err(request_error(invalid(OFF))),
        Mode::Disabled => Err(request_error(not_found(run_id))),
        Mode::History => get(&conn, run_id).map_err(request_error),
    }
}

/// `workflows.answer` (`Workflows.answer`): a person's answer to the question
/// a run asks, as one signal per asking. A question answered already, or never
/// asked, takes nothing.
pub(crate) fn answer(
    state: &AppState,
    params: &Value,
    principal: &crate::auth_service::Session,
) -> Result<(), Value> {
    let mut conn = open(state).map_err(|e| request_error(unavailable(e)))?;
    let mode = mode(state, &conn);
    if mode != Mode::History {
        return Err(request_error(refusal(mode)));
    }
    let address = Address::Run {
        run_id: params["runId"].as_str().unwrap_or_default().to_owned(),
        wait: params["name"].as_str().unwrap_or_default().to_owned(),
    };
    let Some(wait) = wait_at(&conn, &address).map_err(|e| request_error(unavailable(e)))? else {
        return Ok(());
    };
    if wait.get("request_json").is_none_or(Value::is_null) {
        return Ok(());
    }
    let mut value = json!({"choice": params["choice"]});
    if let Some(reason) = params.get("reason") {
        value["reason"] = reason.clone();
    }
    let id = format!("answer:{}", text(&wait, "token"));
    signal(
        &mut conn,
        &address,
        &value,
        &id,
        Some(&crate::peer_thread_relay::client_label(
            principal.client_metadata(),
        )),
        Some(&principal.id),
    )
    .map(|_| ())
    .map_err(request_error)
}

/// `workflows.resume` (`Workflows.resume`): with nothing registered, a run
/// that is there answers that its workflow is not registered.
pub(crate) fn resume_run(state: &AppState, run_id: &str) -> Result<(), Value> {
    let conn = open(state).map_err(|e| request_error(unavailable(e)))?;
    let mode = mode(state, &conn);
    if mode != Mode::History {
        return Err(request_error(refusal(mode)));
    }
    let row = require_run(&conn, run_id).map_err(request_error)?;
    Err(request_error(not_registered(&text(&row, "engine_tag"))))
}

/// `workflows.cancel` (`Workflows.cancel`): ends the run as cancelled, with
/// what it invoked, as `t3_workflow`'s cancel does.
pub(crate) async fn cancel_run(
    state: &Arc<AppState>,
    run_id: &str,
    reason: Option<&str>,
) -> Result<(), Value> {
    let mut conn = open(state).map_err(|e| request_error(unavailable(e)))?;
    let mode = mode(state, &conn);
    if mode != Mode::History {
        return Err(request_error(refusal(mode)));
    }
    cancel(state, &mut conn, run_id, reason)
        .await
        .map_err(request_error)
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct WorkflowsTarget {
    target: PathBuf,
    directory: PathBuf,
    single: bool,
}

fn normalize_lexical(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(prefix) => out.push(prefix.as_os_str()),
            Component::RootDir => out.push(component.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => match out.components().next_back() {
                Some(Component::Normal(_)) => {
                    out.pop();
                }
                None | Some(Component::ParentDir) => out.push(".."),
                Some(Component::RootDir | Component::Prefix(_) | Component::CurDir) => {}
            },
            Component::Normal(part) => out.push(part),
        }
    }
    if out.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        out
    }
}

fn resolve_target_from(
    override_env: Option<&str>,
    base_dir: &Path,
    cwd: Option<&Path>,
) -> WorkflowsTarget {
    let raw = override_env
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| base_dir.join("workflows"));
    let absolute = if raw.is_absolute() {
        raw
    } else if let Some(cwd) = cwd {
        cwd.join(raw)
    } else {
        base_dir.join(raw)
    };
    let target = normalize_lexical(&absolute);
    let single = target
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| DEFINITION_FILE.is_match(name));
    let directory = if single {
        target
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(&target)
            .to_path_buf()
    } else {
        target.clone()
    };
    WorkflowsTarget {
        target,
        directory,
        single,
    }
}

fn workflows_target(state: &AppState) -> WorkflowsTarget {
    #[cfg(test)]
    if let Some(overridden) = state
        .workflow_definitions
        .test_target
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
    {
        let cwd = std::env::current_dir().ok();
        return resolve_target_from(overridden.as_deref(), &state.paths.base_dir, cwd.as_deref());
    }
    let env_value = std::env::var("T3CODE_WORKFLOWS").ok();
    let cwd = std::env::current_dir().ok();
    resolve_target_from(env_value.as_deref(), &state.paths.base_dir, cwd.as_deref())
}

#[derive(Clone, Debug)]
struct DefinitionSummary {
    revision: u64,
    problem: Option<String>,
}

struct DiskDefinitionFile {
    name: String,
    source: String,
    problem: Option<Value>,
}

struct DiskSnapshot {
    files: Vec<DiskDefinitionFile>,
    misnamed: Vec<Value>,
    extra_problems: Vec<Value>,
    fingerprint: String,
}

fn hash_disk_state(
    target: &WorkflowsTarget,
    files: &[DiskDefinitionFile],
    misnamed: &[Value],
    extra_problems: &[Value],
) -> String {
    let mut hasher = Sha256::new();
    let target_str = target.target.to_string_lossy();
    hasher.update((target_str.len() as u64).to_le_bytes());
    hasher.update(target_str.as_bytes());
    hasher.update([u8::from(target.single)]);

    hasher.update((files.len() as u64).to_le_bytes());
    for file in files {
        hasher.update((file.name.len() as u64).to_le_bytes());
        hasher.update(file.name.as_bytes());
        hasher.update((file.source.len() as u64).to_le_bytes());
        hasher.update(file.source.as_bytes());
        let problem = file
            .problem
            .as_ref()
            .map(Value::to_string)
            .unwrap_or_default();
        hasher.update((problem.len() as u64).to_le_bytes());
        hasher.update(problem.as_bytes());
    }

    hasher.update((misnamed.len() as u64).to_le_bytes());
    for entry in misnamed {
        let encoded = entry.to_string();
        hasher.update((encoded.len() as u64).to_le_bytes());
        hasher.update(encoded.as_bytes());
    }

    hasher.update((extra_problems.len() as u64).to_le_bytes());
    for entry in extra_problems {
        let encoded = entry.to_string();
        hasher.update((encoded.len() as u64).to_le_bytes());
        hasher.update(encoded.as_bytes());
    }

    hex::encode(hasher.finalize())
}

fn read_definition_file(source: std::io::Result<String>, name: &str) -> DiskDefinitionFile {
    // Ferrum does not compile or execute user TypeScript workflow definitions.
    // `workflows` stays empty and `problems` reflects disk readability only; the
    // Not3 UI uses `files` for editing/saving definition sources on disk.
    match source {
        Ok(source) => DiskDefinitionFile {
            name: name.to_owned(),
            source,
            problem: None,
        },
        Err(err) => DiskDefinitionFile {
            name: name.to_owned(),
            source: String::new(),
            problem: Some(json!({
                "message": format!("Could not read {name}: {err}"),
                "file": name,
            })),
        },
    }
}

fn inspect_disk(target: &WorkflowsTarget) -> DiskSnapshot {
    let mut files = Vec::new();
    let mut misnamed = Vec::new();
    let mut extra_problems = Vec::new();
    let inspected = (|| -> std::io::Result<()> {
        let directory = DefinitionDirectory::open(&target.directory)?;
        if target.single {
            if let Some(name) = target.target.file_name().and_then(|n| n.to_str()) {
                match directory.read(name) {
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                    source => files.push(read_definition_file(source, name)),
                }
            }
        } else {
            let mut names = directory.names()?;
            names.sort();
            for name in names {
                if DEFINITION_FILE.is_match(&name) {
                    files.push(read_definition_file(directory.read(&name), &name));
                } else if MISNAMED_FILE.is_match(&name) {
                    misnamed.push(json!({
                        "message": format!("It is not loaded. {NAMING}"),
                        "file": name,
                    }));
                }
            }
        }
        Ok(())
    })();
    match inspected {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            extra_problems.push(json!({
                "message": format!("{} could not be read: {err}", target.directory.display())
            }));
        }
    }
    let fingerprint = hash_disk_state(target, &files, &misnamed, &extra_problems);
    DiskSnapshot {
        files,
        misnamed,
        extra_problems,
        fingerprint,
    }
}

fn format_told(problem: &Value) -> Option<String> {
    let message = problem["message"].as_str()?;
    match problem["file"].as_str() {
        Some(file) => Some(format!("{file}: {message}")),
        None => Some(message.to_owned()),
    }
}

impl DefinitionsState {
    fn sync(&self, tracker: &mut DefinitionTracker, target: &WorkflowsTarget) -> DiskSnapshot {
        let disk = inspect_disk(target);
        let previous = tracker
            .fingerprint
            .get_or_insert_with(|| hash_disk_state(target, &[], &[], &[]));
        if *previous == disk.fingerprint {
            return disk;
        }
        let mut summary_lines = Vec::new();
        for file in &disk.files {
            if let Some(problem) = &file.problem {
                if let Some(text) = format_told(problem) {
                    summary_lines.push(text);
                }
            }
        }
        for problem in disk.misnamed.iter().chain(&disk.extra_problems) {
            if let Some(text) = format_told(problem) {
                summary_lines.push(text);
            }
        }
        *previous = disk.fingerprint.clone();
        tracker.revision += 1;
        tracker.problem = (!summary_lines.is_empty()).then(|| summary_lines.join("\n"));
        self.changes.send_replace(());
        disk
    }

    fn current(&self, state: &AppState) -> DefinitionSummary {
        let mut tracker = self.tracker.lock().unwrap_or_else(|e| e.into_inner());
        if enabled(state) {
            self.sync(&mut tracker, &workflows_target(state));
        } else {
            *tracker = DefinitionTracker::default();
        }
        DefinitionSummary {
            revision: tracker.revision,
            problem: tracker.problem.clone(),
        }
    }
}

fn single_refusal(target: &WorkflowsTarget) -> Value {
    json!({
        "message": format!("This server reads its workflows from {} alone.", target.target.display())
    })
}

/// `workflows.getDefinition` (`WorkflowDefinitions.read`): lists workflow definition
/// files and naming/read problems in the active workflows target.
pub(crate) fn get_definition(state: &AppState) -> Value {
    let target = workflows_target(state);
    let definitions = &state.workflow_definitions;
    let mut tracker = definitions
        .tracker
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if !enabled(state) {
        *tracker = DefinitionTracker::default();
        return json!({
            "directory": target.directory.to_string_lossy(),
            "single": target.single,
            "files": [],
            "problems": [{"message": OFF}],
            "revision": 0,
            "problem": Value::Null,
        });
    }
    let disk = definitions.sync(&mut tracker, &target);
    let files: Vec<Value> = disk
        .files
        .into_iter()
        .map(|file| {
            let problems = file.problem.into_iter().collect::<Vec<_>>();
            json!({
                "name": file.name,
                "source": file.source,
                "workflows": [],
                "problems": problems,
            })
        })
        .collect();
    let mut problems = disk.misnamed;
    problems.extend(disk.extra_problems);
    json!({
        "directory": target.directory.to_string_lossy(),
        "single": target.single,
        "files": files,
        "problems": problems,
        "revision": tracker.revision,
        "problem": tracker.problem,
    })
}

/// `workflows.saveDefinition` (`WorkflowDefinitions.save`): validates the definition file name,
/// writes atomically inside the workflows folder, increments revision, and notifies streams.
pub(crate) fn save_definition(state: &AppState, name: &str, source: &str) -> Value {
    let definitions = &state.workflow_definitions;
    let mut tracker = definitions
        .tracker
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if !enabled(state) {
        *tracker = DefinitionTracker::default();
        return json!({
            "changed": false,
            "problems": [{"message": OFF}],
        });
    }
    let target = workflows_target(state);
    if target.single && target.target.file_name().and_then(|n| n.to_str()) != Some(name) {
        return json!({
            "changed": false,
            "problems": [single_refusal(&target)],
        });
    }
    if !DEFINITION_FILE.is_match(name) {
        return json!({
            "changed": false,
            "problems": [{"message": NAMING}],
        });
    }
    if let Err(err) = std::fs::create_dir_all(&target.directory) {
        return json!({
            "changed": false,
            "problems": [{
                "message": format!("Could not write in {}: {err}", target.directory.display())
            }],
        });
    }
    let file_path = target.directory.join(name);
    if let Err(err) = DefinitionDirectory::open(&target.directory)
        .and_then(|directory| directory.save(name, source))
    {
        return json!({
            "changed": false,
            "problems": [{
                "message": format!("Could not write {}: {err}", file_path.display())
            }],
        });
    }
    definitions.sync(&mut tracker, &target);
    json!({
        "changed": true,
        "problems": [],
    })
}

/// `workflows.deleteDefinition` (`WorkflowDefinitions.remove`): deletes a workflow definition
/// file unless workflows are disabled, in single-file mode, or the file name is invalid.
pub(crate) fn delete_definition(state: &AppState, name: &str) -> Value {
    let definitions = &state.workflow_definitions;
    let mut tracker = definitions
        .tracker
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if !enabled(state) {
        *tracker = DefinitionTracker::default();
        return json!({
            "changed": false,
            "problems": [{"message": OFF}],
        });
    }
    let target = workflows_target(state);
    if target.single {
        return json!({
            "changed": false,
            "problems": [single_refusal(&target)],
        });
    }
    if !DEFINITION_FILE.is_match(name) {
        return json!({
            "changed": false,
            "problems": [{"message": NAMING}],
        });
    }
    if let Err(err) =
        DefinitionDirectory::open(&target.directory).and_then(|directory| directory.delete(name))
    {
        return json!({
            "changed": false,
            "problems": [{
                "message": format!("Could not delete {name}: {err}")
            }],
        });
    }
    definitions.sync(&mut tracker, &target);
    json!({
        "changed": true,
        "problems": [],
    })
}

fn skipped_runs_kept(settings: &Value) -> usize {
    match settings
        .get("workflowSkippedRunsKept")
        .and_then(Value::as_i64)
    {
        Some(value) => value.clamp(0, MAX_WORKFLOW_SKIPPED_RUNS_KEPT) as usize,
        None => settings
            .get("workflowSkippedRunsKept")
            .and_then(Value::as_f64)
            .filter(|value| value.is_finite())
            .map(|value| (value.trunc() as i64).clamp(0, MAX_WORKFLOW_SKIPPED_RUNS_KEPT) as usize)
            .unwrap_or(DEFAULT_WORKFLOW_SKIPPED_RUNS_KEPT),
    }
}

/// `WorkflowStore.pruneSkipped`: keeps each workflow's latest `kept` top-level skipped
/// runs and deletes up to `limit` older engine-pruned skipped runs that invoked no child,
/// recording their `(workflow, idempotency_key)` receipts so replays stay idempotent.
fn prune_skipped_once(
    conn: &mut Connection,
    kept: usize,
    limit: usize,
    should_stop: impl Fn() -> bool,
    before_commit: impl Fn(),
) -> rusqlite::Result<usize> {
    if limit == 0 || should_stop() {
        return Ok(0);
    }
    // Named, or SQLite picks the status index and reads every skipped run's row.
    let mut workflows_stmt = conn.prepare(
        "SELECT DISTINCT workflow FROM workflow_runs INDEXED BY workflow_runs_skipped
         WHERE status = 'skipped' AND parent_run_id IS NULL",
    )?;
    let workflows = workflows_stmt
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(workflows_stmt);

    let mut deleted = 0usize;
    for workflow in workflows {
        if should_stop() || deleted >= limit {
            break;
        }
        // Take the write lock before selecting the cutoff or candidates. A concurrent
        // writer must not change eligibility or attach a child between selection and delete.
        let transaction = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        // rowid breaks ties: a burst of runs can share one started_at across the boundary.
        let cutoff: Option<(String, i64)> = if kept == 0 {
            None
        } else {
            let offset = i64::try_from(kept - 1).unwrap_or(i64::MAX);
            let row = transaction
                .query_row(
                    "SELECT started_at, rowid FROM workflow_runs
                     INDEXED BY workflow_runs_skipped
                     WHERE workflow = ?1 AND status = 'skipped' AND parent_run_id IS NULL
                     ORDER BY started_at DESC, rowid DESC LIMIT 1 OFFSET ?2",
                    params![&workflow, offset],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
                )
                .optional()?;
            let Some(cutoff) = row else {
                continue;
            };
            Some(cutoff)
        };

        let remaining = i64::try_from(limit - deleted).unwrap_or(i64::MAX);
        let ids: Vec<String> = match cutoff {
            Some((started_at, rowid)) => {
                let mut stmt = transaction.prepare(
                    "SELECT run_id FROM workflow_runs r INDEXED BY workflow_runs_skipped
                     WHERE workflow = ?1 AND status = 'skipped' AND parent_run_id IS NULL
                       AND (started_at, rowid) < (?2, ?3)
                       AND ended_at IS NOT NULL AND engine_pruned_at IS NOT NULL
                       AND NOT EXISTS (SELECT 1 FROM workflow_runs c WHERE c.parent_run_id = r.run_id)
                     ORDER BY started_at, rowid LIMIT ?4",
                )?;
                let rows = stmt
                    .query_map(params![&workflow, &started_at, rowid, remaining], |row| {
                        row.get::<_, String>(0)
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                rows
            }
            None => {
                let mut stmt = transaction.prepare(
                    "SELECT run_id FROM workflow_runs r INDEXED BY workflow_runs_skipped
                     WHERE workflow = ?1 AND status = 'skipped' AND parent_run_id IS NULL
                       AND ended_at IS NOT NULL AND engine_pruned_at IS NOT NULL
                       AND NOT EXISTS (SELECT 1 FROM workflow_runs c WHERE c.parent_run_id = r.run_id)
                     ORDER BY started_at, rowid LIMIT ?2",
                )?;
                let rows = stmt
                    .query_map(params![&workflow, remaining], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                rows
            }
        };
        if ids.is_empty() {
            continue;
        }
        let placeholders = vec!["?"; ids.len()].join(", ");
        transaction.execute(
            &format!(
                "INSERT INTO workflow_opened_run_receipts (workflow, idempotency_key)
                 SELECT workflow, idempotency_key FROM workflow_runs
                 WHERE run_id IN ({placeholders})
                 ON CONFLICT DO NOTHING"
            ),
            rusqlite::params_from_iter(ids.iter()),
        )?;
        for table in [
            "workflow_steps",
            "workflow_marks",
            "workflow_run_references",
            "workflow_runs",
        ] {
            transaction.execute(
                &format!("DELETE FROM {table} WHERE run_id IN ({placeholders})"),
                rusqlite::params_from_iter(ids.iter()),
            )?;
        }
        before_commit();
        transaction.commit()?;
        deleted += ids.len();
        // A later workflow may fail; these deletions have already committed.
        changed();
    }
    Ok(deleted)
}

/// Test-only pause point before a prune transaction commits, so a lifecycle test can
/// hold a sweep in flight while the server shuts down.
#[cfg(test)]
type PruneTestHook = Arc<dyn Fn() + Send + Sync>;
#[cfg(test)]
static PRUNE_TEST_HOOK: Mutex<Option<(PathBuf, PruneTestHook)>> = Mutex::new(None);

#[cfg(test)]
struct PruneTestHookGuard;

#[cfg(test)]
impl Drop for PruneTestHookGuard {
    fn drop(&mut self) {
        *PRUNE_TEST_HOOK.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }
}

#[cfg(test)]
fn install_prune_test_hook(
    state_dir: &Path,
    hook: impl Fn() + Send + Sync + 'static,
) -> PruneTestHookGuard {
    let mut slot = PRUNE_TEST_HOOK.lock().unwrap_or_else(|e| e.into_inner());
    assert!(slot.is_none(), "a prune test hook is already installed");
    let hook: PruneTestHook = Arc::new(hook);
    *slot = Some((state_dir.to_path_buf(), hook));
    PruneTestHookGuard
}

#[cfg(test)]
fn run_prune_test_hook(state: &AppState) {
    let hook = {
        let slot = PRUNE_TEST_HOOK.lock().unwrap_or_else(|e| e.into_inner());
        match slot.as_ref() {
            Some((state_dir, hook)) if state_dir == &state.paths.state_dir => Some(hook.clone()),
            _ => None,
        }
    };
    if let Some(hook) = hook {
        hook();
    }
}

#[cfg(not(test))]
fn run_prune_test_hook(_state: &AppState) {}

/// Prunes excess skipped top-level workflow runs according to `workflowSkippedRunsKept`
/// when `workflowsEnabled` is true. Returns the number of deleted rows. `stop` ends a
/// sweep before another batch starts; its open transaction is committed first.
pub(crate) fn prune_skipped_runs(state: &AppState, stop: &watch::Receiver<bool>) -> usize {
    if !enabled(state) || *stop.borrow() {
        return 0;
    }
    let mut conn = match open(state) {
        Ok(conn) => conn,
        Err(err) => {
            tracing::debug!(error = %err, "skipped workflow run prune skipped; database unavailable");
            return 0;
        }
    };
    let mut total = 0usize;
    loop {
        // An older sweep must not keep pruning a backlog under a superseded policy.
        let settings = state.settings.internal().unwrap_or_default();
        if settings["workflowsEnabled"] != true || *stop.borrow() {
            break;
        }
        let kept = skipped_runs_kept(&settings);
        match prune_skipped_once(
            &mut conn,
            kept,
            SKIPPED_PRUNE_BATCH,
            || *stop.borrow(),
            || run_prune_test_hook(state),
        ) {
            Ok(0) => break,
            Ok(deleted) => {
                total += deleted;
                if deleted < SKIPPED_PRUNE_BATCH {
                    break;
                }
            }
            Err(err) => {
                tracing::warn!(error = %err, "could not prune skipped workflow runs");
                break;
            }
        }
    }
    total
}

/// Background loop that prunes older skipped workflow runs on startup, when workflows are
/// enabled or `workflowSkippedRunsKept` shrinks, and on the hourly sweep interval.
/// `stop` ends the loop between batches without scheduling another sweep.
pub(crate) async fn prune_loop(state: Arc<AppState>, mut stop: watch::Receiver<bool>) {
    if *stop.borrow() {
        return;
    }
    // Subscribe before starting the sweep so a settings change during it is not lost.
    let mut settings = state.settings.subscribe();
    let (mut was_enabled, mut last_kept) = {
        let current = state.settings.internal().unwrap_or_default();
        (
            current["workflowsEnabled"] == true,
            skipped_runs_kept(&current),
        )
    };
    let mut interval = tokio::time::interval(SKIPPED_PRUNE_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        if *stop.borrow() {
            return;
        }
        let should_prune = tokio::select! {
            biased;
            _ = stop.changed() => return,
            _ = interval.tick() => enabled(&state),
            recv = settings.recv() => match recv {
                Err(broadcast::error::RecvError::Closed) => return,
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {
                    let current = state.settings.internal().unwrap_or_default();
                    let now_enabled = current["workflowsEnabled"] == true;
                    let now_kept = skipped_runs_kept(&current);
                    let trigger = now_enabled && (!was_enabled || now_kept < last_kept);
                    was_enabled = now_enabled;
                    last_kept = now_kept;
                    trigger
                }
            }
        };
        if should_prune && !*stop.borrow() {
            let sweep = state.clone();
            let stop = stop.clone();
            let _ = tokio::task::spawn_blocking(move || prune_skipped_runs(&sweep, &stop)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{auth_service::AuthService, config::RuntimeConfig};
    use tempfile::TempDir;

    async fn test_state(enabled_flag: bool, skipped_kept: Option<i64>) -> (TempDir, Arc<AppState>) {
        let root = tempfile::tempdir().unwrap();
        let base = root.path().canonicalize().unwrap();
        let state_dir = base.join("userdata");
        std::fs::create_dir_all(&state_dir).unwrap();
        let state = AppState::with_config(
            &state_dir,
            Vec::new(),
            AuthService::new(),
            RuntimeConfig::default(),
        )
        .await
        .unwrap();
        state.workflow_definitions.set_test_target(None);
        let mut patch = serde_json::Map::new();
        patch.insert("workflowsEnabled".into(), Value::Bool(enabled_flag));
        if let Some(kept) = skipped_kept {
            patch.insert("workflowSkippedRunsKept".into(), json!(kept));
        }
        state
            .settings
            .update(&json!({ "patch": Value::Object(patch) }), false)
            .unwrap();
        (root, state)
    }

    fn insert_skipped_run(
        conn: &Connection,
        run_id: &str,
        workflow: &str,
        started_at: &str,
        ended_at: Option<&str>,
        engine_pruned_at: Option<&str>,
        parent_run_id: Option<&str>,
    ) {
        conn.execute(
            "INSERT INTO workflow_runs (
               run_id, workflow, version, engine_tag, idempotency_key, title, status,
               started_at, updated_at, ended_at, parent_run_id, engine_pruned_at
             ) VALUES (?1, ?2, 1, ?3, ?4, ?5, 'skipped', ?6, ?6, ?7, ?8, ?9)",
            params![
                run_id,
                workflow,
                format!("{workflow}@1"),
                format!("key-{run_id}"),
                run_id,
                started_at,
                ended_at,
                parent_run_id,
                engine_pruned_at,
            ],
        )
        .unwrap();
    }

    #[test]
    fn mail_addresses_are_tuples() {
        let run = Address::Run {
            run_id: "r".into(),
            wait: "go".into(),
        };
        assert_eq!(run.mail(), r#"["run","r","go"]"#);
        let channel = Address::Channel {
            workflow: "w".into(),
            channel: "c".into(),
        };
        assert_eq!(channel.mail(), r#"["key","w","c"]"#);
    }

    #[test]
    fn arguments_decode_as_the_reference_decodes_them() {
        let input = json!({"runId": "  r1 ", "wait": " go ", "key": ""});
        assert_eq!(trimmed(&input, "runId").unwrap().as_deref(), Some("r1"));
        assert_eq!(exact(&input, "wait").unwrap().as_deref(), Some(" go "));
        assert_eq!(
            exact(&input, "key").unwrap_err().1,
            "Expected a non-blank string\n  at [\"key\"]"
        );
        assert_eq!(trimmed(&input, "channel").unwrap(), None);
        assert_eq!(
            required::<String>(None, "runId").unwrap_err().1,
            "This action needs `runId`."
        );
    }

    #[test]
    fn resolves_target_from_env_and_default() {
        let base = Path::new("/t3-home");
        let cwd = Path::new("/work");

        let default_target = resolve_target_from(None, base, Some(cwd));
        assert_eq!(default_target.target, Path::new("/t3-home/workflows"));
        assert_eq!(default_target.directory, Path::new("/t3-home/workflows"));
        assert!(!default_target.single);

        let blank_override = resolve_target_from(Some("   "), base, Some(cwd));
        assert_eq!(blank_override, default_target);

        let relative_dir = resolve_target_from(Some(" ./custom/../wf/ "), base, Some(cwd));
        assert_eq!(relative_dir.target, Path::new("/work/wf"));
        assert_eq!(relative_dir.directory, Path::new("/work/wf"));
        assert!(!relative_dir.single);

        let single_file = resolve_target_from(Some("sub/release.mts"), base, Some(cwd));
        assert_eq!(single_file.target, Path::new("/work/sub/release.mts"));
        assert_eq!(single_file.directory, Path::new("/work/sub"));
        assert!(single_file.single);

        let dot_file = resolve_target_from(Some("/abs/.hidden.ts"), base, Some(cwd));
        assert_eq!(dot_file.target, Path::new("/abs/.hidden.ts"));
        assert_eq!(dot_file.directory, Path::new("/abs/.hidden.ts"));
        assert!(!dot_file.single);
    }

    #[tokio::test]
    async fn definitions_disabled_returns_off_errors() {
        let (_root, state) = test_state(false, None).await;
        let expected_dir = state.paths.base_dir.join("workflows");
        assert_eq!(
            get_definition(&state),
            json!({
                "directory": expected_dir.to_string_lossy(),
                "single": false,
                "files": [],
                "problems": [{"message": OFF}],
                "revision": 0,
                "problem": Value::Null,
            })
        );
        assert_eq!(
            save_definition(&state, "../bad", "code"),
            json!({
                "changed": false,
                "problems": [{"message": OFF}],
            })
        );
        assert_eq!(
            delete_definition(&state, "release.ts"),
            json!({
                "changed": false,
                "problems": [{"message": OFF}],
            })
        );
        assert!(!expected_dir.exists());
    }

    #[tokio::test]
    async fn definitions_folder_crud_sorting_misnamed_and_naming_validation() {
        let (_root, state) = test_state(true, None).await;
        let wf_dir = state.paths.base_dir.join("workflows");

        let empty = get_definition(&state);
        assert_eq!(empty["directory"], wf_dir.to_string_lossy().as_ref());
        assert_eq!(empty["single"], false);
        assert_eq!(empty["files"], json!([]));
        assert_eq!(empty["problems"], json!([]));
        assert_eq!(empty["revision"], 0);
        assert_eq!(empty["problem"], Value::Null);

        for invalid_name in [
            "",
            ".draft.ts",
            "bad name.ts",
            "../escape.ts",
            "sub/nested.ts",
            "notes.md",
        ] {
            let saved = save_definition(&state, invalid_name, "export const x = 1;");
            assert_eq!(
                saved,
                json!({
                    "changed": false,
                    "problems": [{"message": NAMING}],
                }),
                "invalid save {invalid_name}"
            );
            let deleted = delete_definition(&state, invalid_name);
            assert_eq!(
                deleted,
                json!({
                    "changed": false,
                    "problems": [{"message": NAMING}],
                }),
                "invalid delete {invalid_name}"
            );
        }

        assert_eq!(
            save_definition(&state, "zeta.mjs", "// z\n"),
            json!({"changed": true, "problems": []})
        );
        assert_eq!(
            save_definition(&state, "alpha.ts", "// a\n"),
            json!({"changed": true, "problems": []})
        );

        // Dotfiles, non-code files, and directories are ignored; bad-named code files are flagged.
        std::fs::write(wf_dir.join(".ignored.ts"), "// draft").unwrap();
        std::fs::write(wf_dir.join("README.md"), "# docs").unwrap();
        std::fs::create_dir_all(wf_dir.join("nested.ts")).unwrap();
        std::fs::write(wf_dir.join("bad name.ts"), "// oops").unwrap();

        let listed = get_definition(&state);
        assert_eq!(
            listed["files"],
            json!([
                {"name": "alpha.ts", "source": "// a\n", "workflows": [], "problems": []},
                {"name": "zeta.mjs", "source": "// z\n", "workflows": [], "problems": []},
            ])
        );
        let expected_misnamed = format!("It is not loaded. {NAMING}");
        assert_eq!(
            listed["problems"],
            json!([{"message": expected_misnamed, "file": "bad name.ts"}])
        );
        let rev_after_misnamed = listed["revision"].as_u64().unwrap();
        assert!(rev_after_misnamed >= 2);
        assert_eq!(
            listed["problem"],
            json!(format!("bad name.ts: {expected_misnamed}"))
        );

        // Idempotent save succeeds without bumping revision.
        assert_eq!(
            save_definition(&state, "alpha.ts", "// a\n"),
            json!({"changed": true, "problems": []})
        );
        assert_eq!(get_definition(&state)["revision"], rev_after_misnamed);

        // Updating source atomically updates content and bumps revision.
        assert_eq!(
            save_definition(&state, "alpha.ts", "// a2\n"),
            json!({"changed": true, "problems": []})
        );
        let updated = get_definition(&state);
        assert_eq!(updated["revision"], rev_after_misnamed + 1);
        assert_eq!(updated["files"][0]["source"], "// a2\n");

        // Deleting an existing file removes it and bumps revision; deleting again fails cleanly.
        assert_eq!(
            delete_definition(&state, "alpha.ts"),
            json!({"changed": true, "problems": []})
        );
        assert!(!wf_dir.join("alpha.ts").exists());
        let after_delete = get_definition(&state);
        assert_eq!(after_delete["revision"], rev_after_misnamed + 2);
        assert_eq!(
            after_delete["files"],
            json!([{"name": "zeta.mjs", "source": "// z\n", "workflows": [], "problems": []}])
        );

        let missing_delete = delete_definition(&state, "alpha.ts");
        assert_eq!(missing_delete["changed"], false);
        assert!(missing_delete["problems"][0]["message"]
            .as_str()
            .unwrap()
            .starts_with("Could not delete alpha.ts: "));
    }

    #[tokio::test]
    async fn definitions_single_file_mode_enforces_alone_rules() {
        let (_root, state) = test_state(true, None).await;
        let single_path = state.paths.base_dir.join("solo").join("only.ts");
        let single_str = single_path.to_string_lossy().into_owned();
        state
            .workflow_definitions
            .set_test_target(Some(&single_str));

        let initial = get_definition(&state);
        assert_eq!(initial["single"], true);
        assert_eq!(
            initial["directory"],
            single_path.parent().unwrap().to_string_lossy().as_ref()
        );
        assert_eq!(initial["files"], json!([]));
        assert_eq!(initial["revision"], 0);

        let alone = format!("This server reads its workflows from {single_str} alone.");
        assert_eq!(
            save_definition(&state, "other.ts", "export {};"),
            json!({"changed": false, "problems": [{"message": alone}]})
        );
        assert_eq!(
            save_definition(&state, "only.ts", "// solo\n"),
            json!({"changed": true, "problems": []})
        );
        // Deleting in single-file mode is always refused, even for the matching name.
        assert_eq!(
            delete_definition(&state, "only.ts"),
            json!({"changed": false, "problems": [{"message": alone}]})
        );

        // Unrelated files in the same directory are not flagged as misnamed in single-file mode.
        std::fs::write(
            single_path.parent().unwrap().join("bad sibling.ts"),
            "// ignored",
        )
        .unwrap();
        let after = get_definition(&state);
        assert_eq!(after["problems"], json!([]));
        assert_eq!(after["problem"], Value::Null);
        assert_eq!(
            after["files"],
            json!([{"name": "only.ts", "source": "// solo\n", "workflows": [], "problems": []}])
        );
    }

    #[tokio::test]
    async fn stream_emits_definition_revisions_with_no_runs() {
        let (_root, state) = test_state(true, None).await;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
        let stream_state = state.clone();
        let handle = tokio::spawn(async move {
            stream(&stream_state, false, |frame| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(frame);
                }
            })
            .await;
        });

        let first = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            first[0]["definition"],
            json!({"revision": 0, "problem": Value::Null})
        );

        assert_eq!(
            save_definition(&state, "release.ts", "// v1\n"),
            json!({"changed": true, "problems": []})
        );
        let second = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            second[0]["definition"],
            json!({"revision": 1, "problem": Value::Null})
        );

        assert_eq!(
            delete_definition(&state, "release.ts"),
            json!({"changed": true, "problems": []})
        );
        let third = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            third[0]["definition"],
            json!({"revision": 2, "problem": Value::Null})
        );

        handle.abort();
    }

    #[tokio::test]
    async fn external_edits_notify_without_a_definition_request() {
        let (_root, state) = test_state(true, None).await;
        let watcher = tokio::spawn(watch_definitions(state.clone()));
        let stream_state = state.clone();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
        let stream = tokio::spawn(async move {
            stream(&stream_state, false, |frame| {
                let _ = tx.send(frame);
                std::future::ready(())
            })
            .await;
        });
        let dir = state.paths.base_dir.join("workflows");
        let file = dir.join("release.ts");
        async fn next(rx: &mut tokio::sync::mpsc::UnboundedReceiver<Value>) -> Value {
            tokio::time::timeout(std::time::Duration::from_secs(3), rx.recv())
                .await
                .unwrap()
                .unwrap()
        }
        let frame = next(&mut rx).await;
        assert_eq!(frame[0]["definition"]["revision"], 0);

        std::fs::create_dir(&dir).unwrap();
        std::fs::write(&file, "// created").unwrap();
        assert_eq!(next(&mut rx).await[0]["definition"]["revision"], 1);
        let draft = dir.join(".draft.ts");
        std::fs::write(&draft, "// replaced").unwrap();
        std::fs::rename(&draft, &file).unwrap();
        assert_eq!(next(&mut rx).await[0]["definition"]["revision"], 2);
        std::fs::remove_file(&file).unwrap();
        assert_eq!(next(&mut rx).await[0]["definition"]["revision"], 3);
        stream.abort();
        watcher.abort();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn definitions_reject_links_and_special_files() {
        let (_root, state) = test_state(true, None).await;
        let dir = state.paths.base_dir.join("workflows");
        let outside = state.paths.base_dir.join("outside");
        std::fs::create_dir(&outside).unwrap();
        let untouched = outside.join("untouched.ts");
        std::fs::write(&untouched, "// outside").unwrap();
        std::os::unix::fs::symlink(&outside, &dir).unwrap();
        assert!(get_definition(&state)["files"]
            .as_array()
            .unwrap()
            .is_empty());
        assert_eq!(
            save_definition(&state, "new.ts", "// write")["changed"],
            false
        );
        assert_eq!(delete_definition(&state, "untouched.ts")["changed"], false);
        assert!(!outside.join("new.ts").exists());
        std::fs::remove_file(&dir).unwrap();

        std::fs::create_dir(&dir).unwrap();
        std::os::unix::fs::symlink(&untouched, dir.join("link.ts")).unwrap();
        std::fs::hard_link(&untouched, dir.join("hard.ts")).unwrap();
        let pipe =
            std::ffi::CString::new(dir.join("pipe.ts").as_os_str().as_encoded_bytes()).unwrap();
        // `pipe` is a NUL-terminated filesystem path that lives through this call.
        assert_eq!(unsafe { libc::mkfifo(pipe.as_ptr(), 0o600) }, 0);
        let result = get_definition(&state);
        assert_eq!(result["files"].as_array().unwrap().len(), 3);
        for file in result["files"].as_array().unwrap() {
            assert_eq!(file["source"], "");
            assert!(file["problems"][0]["message"].is_string());
            let name = file["name"].as_str().unwrap();
            assert_eq!(save_definition(&state, name, "// write")["changed"], false);
            assert_eq!(delete_definition(&state, name)["changed"], false);
        }
        assert_eq!(std::fs::read_to_string(&untouched).unwrap(), "// outside");
    }

    #[tokio::test]
    async fn concurrent_prunes_count_committed_deletions_with_a_tied_cutoff() {
        let (_root, state) = test_state(true, Some(2)).await;
        let conn = open(&state).unwrap();
        let at = "2026-01-01T00:00:00.000Z";
        for id in ["first", "second", "third", "fourth"] {
            insert_skipped_run(&conn, id, "intake", at, Some(at), Some(at), None);
        }
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let (_stop, stop) = watch::channel(false);
        let sweep = || {
            let barrier = barrier.clone();
            let state = state.clone();
            let stop = stop.clone();
            tokio::task::spawn_blocking(move || {
                barrier.wait();
                prune_skipped_runs(&state, &stop)
            })
        };
        let (a, b) = tokio::join!(sweep(), sweep());
        assert_eq!(a.unwrap() + b.unwrap(), 2);
        let kept: String = conn
            .query_row("SELECT group_concat(run_id) FROM (SELECT run_id FROM workflow_runs ORDER BY rowid)", [], |row| row.get(0))
            .unwrap();
        assert_eq!(kept, "third,fourth");
        let receipts: i64 = conn
            .query_row(
                "SELECT count(*) FROM workflow_opened_run_receipts",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(receipts, 2);
    }

    #[tokio::test]
    async fn prune_skipped_runs_matches_workflow_store_rules() {
        assert_eq!(
            skipped_runs_kept(&json!({})),
            DEFAULT_WORKFLOW_SKIPPED_RUNS_KEPT
        );
        assert_eq!(skipped_runs_kept(&json!({"workflowSkippedRunsKept": 0})), 0);
        assert_eq!(
            skipped_runs_kept(&json!({"workflowSkippedRunsKept": -5})),
            0
        );
        assert_eq!(
            skipped_runs_kept(&json!({"workflowSkippedRunsKept": 50000})),
            10_000
        );

        let (_root, state) = test_state(true, Some(2)).await;
        let mut conn = open(&state).unwrap();

        for n in 1..=4 {
            let run_id = format!("old{n}");
            let ts = format!("2026-01-01T00:00:0{n}.000Z");
            insert_skipped_run(&conn, &run_id, "intake", &ts, Some(&ts), Some(&ts), None);
            conn.execute(
                "INSERT INTO workflow_steps (run_id, name, kind, status, started_at)
                 VALUES (?1, 'look', 'step', 'completed', ?2)",
                params![&run_id, &ts],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO workflow_marks (run_id, name, count)
                 VALUES (?1, 'm', 1)",
                params![&run_id],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO workflow_run_references (run_id, kind, key, address_json, title, steps_json, origin, noted_at)
                 VALUES (?1, 'issue', 'k', '{}', 'l', '[]', 'step', ?2)",
                params![&run_id, &ts],
            )
            .unwrap();
        }
        // Kept: non-skipped run, journal still unpruned (`engine_pruned_at IS NULL`),
        // skipped parent with child, newest two skipped runs, and skipped run in `sweep`.
        conn.execute(
            "INSERT INTO workflow_runs (
               run_id, workflow, version, engine_tag, idempotency_key, title, status,
               started_at, updated_at, ended_at, engine_pruned_at
             ) VALUES ('done', 'intake', 1, 'intake@1', 'key-done', 'done', 'completed',
                       '2026-01-01T00:00:05.000Z', '2026-01-01T00:00:05.000Z',
                       '2026-01-01T00:00:05.000Z', '2026-01-01T00:00:05.000Z')",
            [],
        )
        .unwrap();
        insert_skipped_run(
            &conn,
            "journaled",
            "intake",
            "2026-01-01T00:00:06.000Z",
            Some("2026-01-01T00:00:06.000Z"),
            None,
            None,
        );
        insert_skipped_run(
            &conn,
            "parent",
            "intake",
            "2026-01-01T00:00:07.000Z",
            Some("2026-01-01T00:00:07.000Z"),
            Some("2026-01-01T00:00:07.000Z"),
            None,
        );
        insert_skipped_run(
            &conn,
            "invoked",
            "intake",
            "2026-01-01T00:00:08.000Z",
            Some("2026-01-01T00:00:08.000Z"),
            Some("2026-01-01T00:00:08.000Z"),
            Some("parent"),
        );
        insert_skipped_run(
            &conn,
            "new1",
            "intake",
            "2026-01-01T00:00:09.000Z",
            Some("2026-01-01T00:00:09.000Z"),
            Some("2026-01-01T00:00:09.000Z"),
            None,
        );
        insert_skipped_run(
            &conn,
            "new2",
            "intake",
            "2026-01-01T00:00:10.000Z",
            Some("2026-01-01T00:00:10.000Z"),
            Some("2026-01-01T00:00:10.000Z"),
            None,
        );
        insert_skipped_run(
            &conn,
            "other",
            "sweep",
            "2026-01-01T00:00:11.000Z",
            Some("2026-01-01T00:00:11.000Z"),
            Some("2026-01-01T00:00:11.000Z"),
            None,
        );

        // Batch limit splits cleanly across calls.
        assert_eq!(
            prune_skipped_once(&mut conn, 2, 3, || false, || {}).unwrap(),
            3
        );
        assert_eq!(
            prune_skipped_once(&mut conn, 2, 100, || false, || {}).unwrap(),
            1
        );
        assert_eq!(
            prune_skipped_once(&mut conn, 2, 100, || false, || {}).unwrap(),
            0
        );

        let mut remaining_stmt = conn
            .prepare("SELECT run_id FROM workflow_runs ORDER BY run_id")
            .unwrap();
        let remaining: Vec<String> = remaining_stmt
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            remaining,
            [
                "done",
                "invoked",
                "journaled",
                "new1",
                "new2",
                "other",
                "parent"
            ]
        );
        let child_rows: i64 = conn
            .query_row(
                "SELECT (SELECT COUNT(*) FROM workflow_steps WHERE run_id = 'old1')
                      + (SELECT COUNT(*) FROM workflow_marks WHERE run_id = 'old1')
                      + (SELECT COUNT(*) FROM workflow_run_references WHERE run_id = 'old1')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(child_rows, 0);
        let receipts: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM workflow_opened_run_receipts WHERE workflow = 'intake'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(receipts, 4);
        drop(remaining_stmt);
        drop(conn);

        // Updating workflowSkippedRunsKept to 0 honors 0 and prunes remaining prunable skipped runs.
        state
            .settings
            .update(&json!({"patch": {"workflowSkippedRunsKept": 0}}), false)
            .unwrap();
        let (_stop, stop) = watch::channel(false);
        assert_eq!(prune_skipped_runs(&state, &stop), 3);

        let conn = open(&state).unwrap();
        let mut after_zero_stmt = conn
            .prepare("SELECT run_id FROM workflow_runs ORDER BY run_id")
            .unwrap();
        let after_zero: Vec<String> = after_zero_stmt
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(after_zero, ["done", "invoked", "journaled", "parent"]);
        let sweep_receipts: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM workflow_opened_run_receipts WHERE workflow = 'sweep'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(sweep_receipts, 1);
    }

    #[tokio::test]
    async fn shutdown_drains_active_prune_before_final_backup_and_ownership_release() {
        fn run_ids(conn: &Connection) -> Vec<String> {
            let mut stmt = conn
                .prepare("SELECT run_id FROM workflow_runs ORDER BY started_at, rowid")
                .unwrap();
            stmt.query_map([], |row| row.get(0))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
        }

        let root = tempfile::tempdir().unwrap();
        let base = root.path().canonicalize().unwrap();
        let state_dir = base.join("userdata");
        std::fs::create_dir_all(&state_dir).unwrap();
        let database_dir = base.join("databases");
        let state = AppState::with_config(
            &state_dir,
            Vec::new(),
            AuthService::new(),
            RuntimeConfig {
                database_dir: Some(database_dir),
                ..RuntimeConfig::default()
            },
        )
        .await
        .unwrap();
        state.workflow_definitions.set_test_target(None);
        state
            .settings
            .update(
                &json!({"patch": {"workflowsEnabled": true, "workflowSkippedRunsKept": 1}}),
                false,
            )
            .unwrap();

        // One run is kept and more than one batch is prunable, so the sweep has a
        // second batch to schedule after the one held below.
        let mut conn = open(&state).unwrap();
        {
            let tx = conn.transaction().unwrap();
            for n in 0..SKIPPED_PRUNE_BATCH + 2 {
                let id = format!("run-{n:03}");
                let ts = format!("2026-01-01T00:{:02}:{:02}.000Z", n / 60, n % 60);
                insert_skipped_run(&tx, &id, "intake", &ts, Some(&ts), Some(&ts), None);
            }
            tx.commit().unwrap();
        }
        drop(conn);

        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let arrived_tx = Mutex::new(Some(arrived_tx));
        let release_rx = Mutex::new(release_rx);
        let hook_guard = install_prune_test_hook(&state.paths.state_dir, move || {
            if let Some(arrived) = arrived_tx.lock().unwrap_or_else(|e| e.into_inner()).take() {
                let _ = arrived.send(());
                let _ = release_rx.lock().unwrap_or_else(|e| e.into_inner()).recv();
            }
        });

        let ownership =
            crate::server_runtime::ServerOwnership::acquire(&state.paths.runtime_state).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let mut closing = state.closing.subscribe();
        let server = tokio::spawn(crate::serve_bound(
            state.clone(),
            listener,
            Some(ownership),
            async move {
                let _ = stop_rx.await;
            },
        ));
        tokio::task::spawn_blocking(move || {
            arrived_rx
                .recv_timeout(std::time::Duration::from_secs(15))
                .expect("the prune sweep never reached its commit")
        })
        .await
        .unwrap();

        stop_tx.send(()).unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(15),
            closing.wait_for(|closed| *closed),
        )
        .await
        .expect("the server did not begin shutting down")
        .unwrap();

        // Shutdown stops the sweep before `closing` is set. Releasing the pause
        // commits its open transaction; the sweep must not schedule another batch.
        release_tx.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(15), server)
            .await
            .expect("the server did not finish shutting down")
            .unwrap()
            .unwrap();
        drop(hook_guard);

        let conn = open(&state).unwrap();
        assert_eq!(run_ids(&conn), ["run-500", "run-501"]);
        let receipts: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM workflow_opened_run_receipts",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(receipts, SKIPPED_PRUNE_BATCH as i64);

        let backup_dir = state.live_backup.clone().unwrap().dir().to_path_buf();
        let backup = rusqlite::Connection::open_with_flags(
            backup_dir.join(crate::statev2::FILE_NAME),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        assert_eq!(run_ids(&backup), ["run-500", "run-501"]);

        assert!(!state.paths.runtime_state.exists());
        drop(crate::server_runtime::ServerOwnership::acquire(&state.paths.runtime_state).unwrap());
    }
}

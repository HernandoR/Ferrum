//! Reads the reference's projections out of `statev2.sqlite`: projects from
//! `projection_projects` and each thread's `OrchestrationV2ThreadProjection`
//! from the `orchestration_v2_projection_*` tables, in the order the
//! reference's `ProjectionStore.readCanonicalProjection` reads a whole thread
//! (no window, no filter), or, for a window of it, with only that window's
//! turn items and nodes read whole (`thread_window`).
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Map, Value};

/// A project row as the reference's `ProjectStore` reads it, in Rust's wire
/// shape (`wire_project`).
pub fn projects(conn: &Connection) -> rusqlite::Result<Vec<Value>> {
    let mut statement = conn.prepare(
        "SELECT project_id, title, has_custom_title, workspace_root, default_model_selection_json,
                default_thread_env_mode, auto_pull, favicon_path, project_icon_json, scripts_json,
                pinned_at, archived_at, created_at, updated_at, deleted_at, tracked_folders_json
         FROM projection_projects
         ORDER BY created_at ASC, project_id ASC",
    )?;
    let rows = statement.query_map([], |row| {
        let json_column = |index: usize| -> rusqlite::Result<Value> {
            Ok(row
                .get::<_, Option<String>>(index)?
                .and_then(|text| serde_json::from_str(&text).ok())
                .unwrap_or(Value::Null))
        };
        Ok(json!({
            "id": row.get::<_, String>(0)?,
            "title": row.get::<_, String>(1)?,
            "hasCustomTitle": row.get::<_, i64>(2)? != 0,
            "workspaceRoot": row.get::<_, String>(3)?,
            "repositoryIdentity": null,
            "faviconPath": row.get::<_, Option<String>>(7)?,
            "projectIcon": json_column(8)?,
            "defaultModelSelection": json_column(4)?,
            "defaultThreadEnvMode": row.get::<_, Option<String>>(5)?,
            "autoPull": row.get::<_, i64>(6)? != 0,
            "scripts": match json_column(9)? { Value::Null => json!([]), scripts => scripts },
            // A project's nested repositories (#35925).
            "trackedFolders": match json_column(15)? { folders @ Value::Array(_) => folders, _ => json!([]) },
            "pinnedAt": row.get::<_, Option<String>>(10)?,
            "archivedAt": row.get::<_, Option<String>>(11)?,
            "createdAt": row.get::<_, String>(12)?,
            "updatedAt": row.get::<_, String>(13)?,
            "deletedAt": row.get::<_, Option<String>>(14)?,
        }))
    })?;
    rows.collect()
}

/// Migration 116 snapshots the source runs at fork creation. A historical
/// fork has no snapshot and inherits a run rolled back at or after its creation.
pub(crate) fn fork_source_run_ids(
    conn: &Connection,
    fork_id: &str,
) -> rusqlite::Result<std::collections::HashSet<String>> {
    let ids: Option<String> = conn.query_row(
        "SELECT COALESCE(fork.fork_run_ids_json, (
           SELECT json_group_array(run.run_id)
           FROM orchestration_v2_projection_runs AS run
           WHERE run.thread_id = json_extract(fork.payload_json, '$.forkedFrom.threadId')
             AND run.ordinal <= (SELECT ordinal FROM orchestration_v2_projection_runs
                                 WHERE run_id = json_extract(fork.payload_json, '$.forkedFrom.runId'))
             AND NOT COALESCE(run.status = 'rolled_back' AND
                              julianday(run.completed_at) < julianday(fork.created_at), 0)
         )) FROM orchestration_v2_projection_threads AS fork WHERE fork.thread_id = ?1",
        [fork_id],
        |row| row.get(0),
    ).optional()?;
    serde_json::from_str(ids.as_deref().unwrap_or("[]")).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
    })
}

/// The ids of threads that are not deleted, oldest first.
pub fn thread_ids(conn: &Connection) -> rusqlite::Result<Vec<String>> {
    let mut statement = conn.prepare(
        "SELECT thread_id FROM orchestration_v2_projection_threads
         WHERE deleted_at IS NULL
         ORDER BY created_at ASC, thread_id ASC",
    )?;
    let rows = statement.query_map([], |row| row.get(0))?;
    rows.collect()
}

/// The ids of threads the database marks deleted.
pub fn deleted_thread_ids(conn: &Connection) -> rusqlite::Result<Vec<String>> {
    let mut statement = conn.prepare(
        "SELECT thread_id FROM orchestration_v2_projection_threads WHERE deleted_at IS NOT NULL",
    )?;
    let rows = statement.query_map([], |row| row.get(0))?;
    rows.collect()
}

/// The latest sequence of any V2 thread event, the shell's snapshot sequence.
pub fn latest_sequence(conn: &Connection) -> rusqlite::Result<u64> {
    conn.query_row(
        "SELECT COALESCE(MAX(sequence), 0) FROM orchestration_events
         WHERE application_event_version = 2",
        [],
        |row| row.get::<_, i64>(0),
    )
    .map(|sequence| sequence.max(0) as u64)
}

/// The latest sequence of any event.
pub fn max_sequence(conn: &Connection) -> rusqlite::Result<u64> {
    conn.query_row(
        "SELECT COALESCE(MAX(sequence), 0) FROM orchestration_events",
        [],
        |row| row.get::<_, i64>(0),
    )
    .map(|sequence| sequence.max(0) as u64)
}

/// A command receipt as `orchestration_command_receipts` keeps it: the
/// command, the kind and id of what it changed, its type, and the sequence
/// it committed at.
pub struct CommandReceipt {
    pub command_id: String,
    pub aggregate_kind: String,
    pub aggregate_id: String,
    pub command_type: String,
    pub sequence: u64,
}

/// Every receipt in `orchestration_command_receipts`, oldest first.
pub fn command_receipts(conn: &Connection) -> rusqlite::Result<Vec<CommandReceipt>> {
    let mut statement = conn.prepare(
        "SELECT command_id, aggregate_kind, aggregate_id, command_type, result_sequence
         FROM orchestration_command_receipts
         ORDER BY result_sequence ASC, command_id ASC",
    )?;
    let rows = statement.query_map([], |row| {
        Ok(CommandReceipt {
            command_id: row.get(0)?,
            aggregate_kind: row.get(1)?,
            aggregate_id: row.get(2)?,
            command_type: row.get(3)?,
            sequence: row.get::<_, i64>(4)?.max(0) as u64,
        })
    })?;
    rows.collect()
}

/// The latest event sequence of one project's stream.
pub fn project_sequence(conn: &Connection, project_id: &str) -> rusqlite::Result<u64> {
    conn.query_row(
        "SELECT COALESCE(MAX(sequence), 0) FROM orchestration_events
         WHERE application_event_version = 2 AND aggregate_kind = 'project' AND stream_id = ?1",
        [project_id],
        |row| row.get::<_, i64>(0),
    )
    .map(|sequence| sequence.max(0) as u64)
}

/// The latest event sequence of one thread's stream.
pub fn thread_sequence(conn: &Connection, thread_id: &str) -> rusqlite::Result<u64> {
    conn.query_row(
        "SELECT COALESCE(MAX(sequence), 0) FROM orchestration_events
         WHERE application_event_version = 2 AND aggregate_kind = 'thread' AND stream_id = ?1",
        [thread_id],
        |row| row.get::<_, i64>(0),
    )
    .map(|sequence| sequence.max(0) as u64)
}

fn payloads(conn: &Connection, sql: &str, thread_id: &str) -> rusqlite::Result<Vec<Value>> {
    let mut statement = conn.prepare_cached(sql)?;
    let rows = statement.query_map(params![thread_id], |row| row.get::<_, String>(0))?;
    let mut out = Vec::new();
    for text in rows {
        let text = text?;
        // The reference decodes every row strictly and fails the whole read
        // on a bad one; a row that is not JSON is unreadable here too.
        let value = serde_json::from_str(&text).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                0,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })?;
        out.push(value);
    }
    Ok(out)
}

/// A thread's collections and the statements that read them whole, in the order the reference's
/// `readCanonicalProjection` reads them.
const COLLECTIONS: [(&str, &str); 15] = [
    ("runs", "SELECT payload_json FROM orchestration_v2_projection_runs WHERE thread_id = ?1 ORDER BY ordinal ASC"),
    ("attempts", "SELECT payload_json FROM orchestration_v2_projection_run_attempts WHERE thread_id = ?1 ORDER BY run_id ASC, attempt_ordinal ASC"),
    ("nodes", "SELECT payload_json FROM orchestration_v2_projection_nodes WHERE thread_id = ?1 ORDER BY COALESCE(started_at, ''), node_id ASC"),
    ("subagents", "SELECT payload_json FROM orchestration_v2_projection_subagents WHERE thread_id = ?1 ORDER BY COALESCE(started_at, ''), subagent_id ASC"),
    ("providerSessions", "SELECT sessions.payload_json FROM orchestration_v2_projection_provider_sessions AS sessions
        INNER JOIN orchestration_v2_projection_provider_session_bindings AS bindings
          ON bindings.provider_session_id = sessions.provider_session_id
        WHERE bindings.thread_id = ?1
        ORDER BY sessions.updated_at ASC, sessions.provider_session_id ASC"),
    ("providerThreads", "SELECT payload_json FROM orchestration_v2_projection_provider_threads WHERE thread_id = ?1 ORDER BY COALESCE(first_run_ordinal, 0), provider_thread_id ASC"),
    ("providerTurns", "SELECT payload_json FROM orchestration_v2_projection_provider_turns WHERE thread_id = ?1 ORDER BY provider_thread_id ASC, ordinal ASC"),
    ("runtimeRequests", "SELECT payload_json FROM orchestration_v2_projection_runtime_requests WHERE thread_id = ?1 ORDER BY created_at ASC, runtime_request_id ASC"),
    ("messages", "SELECT payload_json FROM orchestration_v2_projection_messages WHERE thread_id = ?1 ORDER BY created_at ASC, message_id ASC"),
    ("plans", "SELECT payload_json FROM orchestration_v2_projection_plans WHERE thread_id = ?1 ORDER BY plan_id ASC"),
    ("turnItems", "SELECT payload_json FROM orchestration_v2_projection_turn_items WHERE thread_id = ?1 ORDER BY ordinal ASC, turn_item_id ASC"),
    ("checkpointScopes", "SELECT payload_json FROM orchestration_v2_projection_checkpoint_scopes WHERE thread_id = ?1 ORDER BY ordinal_within_parent ASC, scope_id ASC"),
    ("checkpoints", "SELECT payload_json FROM orchestration_v2_projection_checkpoints WHERE thread_id = ?1 ORDER BY scope_id ASC, ordinal_within_scope ASC"),
    ("contextHandoffs", "SELECT payload_json FROM orchestration_v2_projection_context_handoffs WHERE thread_id = ?1 ORDER BY rowid ASC"),
    ("contextTransfers", "SELECT payload_json FROM orchestration_v2_projection_context_transfers WHERE source_thread_id = ?1 OR target_thread_id = ?1 ORDER BY rowid ASC"),
];

/// Since 0.1.18 a timestamp-only update may leave the older timestamp in
/// payload_json. ProjectionStore reads the dedicated column for both views.
fn overlay_thread_updated_at(thread: &mut Value, column: &str) {
    if thread["updatedAt"] == column || !thread.is_object() {
        return;
    }
    if let Ok(at) =
        time::OffsetDateTime::parse(column, &time::format_description::well_known::Rfc3339)
    {
        thread["updatedAt"] = json!(crate::auth_service::iso(
            (at.unix_timestamp_nanos() / 1_000_000) as i64
        ));
    }
}

/// One thread's projection, `None` when the database has no row for it.
/// The collections are the stored records (`payload_json`), complete.
pub fn thread_projection(conn: &Connection, thread_id: &str) -> rusqlite::Result<Option<Value>> {
    read_projection(conn, thread_id, None)
}

/// How a window read reads a collection instead of whole, `None` for whole.
type Outline<'a> = &'a dyn Fn(&str) -> Option<rusqlite::Result<Vec<Value>>>;

/// [`thread_projection`], with the collections `outlines` names read as it says instead of whole.
fn read_projection(
    conn: &Connection,
    thread_id: &str,
    outlines: Option<Outline<'_>>,
) -> rusqlite::Result<Option<Value>> {
    let Some((thread, updated_at)) = conn
        .query_row(
            "SELECT payload_json, updated_at FROM orchestration_v2_projection_threads WHERE thread_id = ?1 LIMIT 1",
            [thread_id],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()?
    else {
        return Ok(None);
    };
    let mut thread = decode(&thread)?;
    overlay_thread_updated_at(&mut thread, &updated_at);
    let mut projection = Map::new();
    projection.insert("thread".into(), thread.clone());
    for (key, sql) in COLLECTIONS {
        let records = match outlines.and_then(|outline| outline(key)) {
            Some(records) => records?,
            None => payloads(conn, sql, thread_id)?,
        };
        projection.insert(key.into(), Value::Array(records));
    }
    projection.insert("updatedAt".into(), thread["updatedAt"].clone());
    Ok(Some(Value::Object(projection)))
}

/// A thread's timeline rows (`projection_shell::visible_turn_items`): its turn items but a rolled
/// back run's, input still waiting in a queued or cancelled run, and a superseded attempt's stop
/// result whose run has no stop request. Selects from `item`, the thread being `?1`.
const TIMELINE: &str = "FROM orchestration_v2_projection_turn_items AS item
    LEFT JOIN orchestration_v2_projection_runs AS run
      ON run.run_id = item.run_id AND run.thread_id = item.thread_id
    WHERE item.thread_id = ?1
      AND run.status IS NOT 'rolled_back'
      AND NOT (item.type = 'user_message' AND run.status IN ('queued', 'cancelled')
        AND json_extract(item.payload_json, '$.inputIntent') = 'queued_turn')
      AND NOT (item.type = 'run_interrupt_result'
        AND item.run_id IS NOT NULL AND item.node_id IS NOT NULL
        AND EXISTS (SELECT 1 FROM orchestration_v2_projection_run_attempts AS attempt
          WHERE attempt.thread_id = item.thread_id AND attempt.run_id = item.run_id
            AND attempt.root_node_id = item.node_id AND attempt.status = 'superseded')
        AND NOT EXISTS (SELECT 1 FROM orchestration_v2_projection_turn_items AS request
          WHERE request.thread_id = item.thread_id AND request.run_id = item.run_id
            AND request.type = 'run_interrupt_request'))";

fn id_list<'a>(ids: impl IntoIterator<Item = &'a str>) -> String {
    Value::from(ids.into_iter().collect::<Vec<_>>()).to_string()
}

/// The records `sql` selects (its one column, `payload_json`) for `args`.
fn records(
    conn: &Connection,
    sql: &str,
    args: impl rusqlite::Params,
) -> rusqlite::Result<Vec<Value>> {
    let mut statement = conn.prepare_cached(sql)?;
    let mut rows = statement.query(args)?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push(decode(&row.get::<_, String>(0)?)?);
    }
    Ok(out)
}

/// The key a timeline row sorts by.
fn row_key(item: &Value) -> (i64, String) {
    (
        item["ordinal"].as_i64().unwrap_or_default(),
        item["id"].as_str().unwrap_or_default().to_owned(),
    )
}

/// `isIdleCompactionMessage`: whether the message `alias` is an idle compaction's `/compact`.
fn idle_compaction(alias: &str) -> String {
    format!(
        "({alias}.role = 'user'
        AND lower(trim(json_extract({alias}.payload_json, '$.text'),
          char(9, 10, 11, 12, 13, 32, 160, 5760, 8192, 8193, 8194, 8195, 8196, 8197, 8198, 8199,
            8200, 8201, 8202, 8232, 8233, 8239, 8287, 12288, 65279))) = '/compact'
        AND coalesce(json_array_length({alias}.payload_json, '$.attachments'), 0) = 0
        AND (json_extract({alias}.payload_json, '$.idleCompaction') IS NOT NULL
          OR (json_extract({alias}.payload_json, '$.createdBy') = 'agent'
            AND json_extract({alias}.payload_json, '$.creationSource') = 'server')))"
    )
}

/// `isSilentShellRun`: whether the run `alias` was an idle compaction that did not fail.
fn silent_run(alias: &str) -> String {
    format!(
        "({alias}.status <> 'failed'
        AND EXISTS (SELECT 1 FROM orchestration_v2_projection_messages prompt
          WHERE prompt.message_id = json_extract({alias}.payload_json, '$.userMessageId')
            AND {})
        AND NOT EXISTS (SELECT 1 FROM orchestration_v2_projection_turn_items compaction
          WHERE compaction.thread_id = {alias}.thread_id AND compaction.run_id = {alias}.run_id
            AND compaction.type = 'compaction' AND compaction.status = 'failed'))",
        idle_compaction("prompt")
    )
}

/// What a window keeps besides its rows' cohort (`thread_history::Kept`), as the reference reads
/// it: the run the shell presents (`presentedShellRunId`) and the latest todo list
/// (`latestTodoList`).
fn window_kept(
    conn: &Connection,
    thread_id: &str,
) -> rusqlite::Result<crate::thread_history::Kept> {
    let presented = format!(
        "SELECT candidate.run_id FROM orchestration_v2_projection_runs candidate
        WHERE candidate.thread_id = ?1
          AND NOT (candidate.status = 'queued'
            AND json_extract(candidate.payload_json, '$.queueHeld') IS 1)
          AND NOT (candidate.status = 'cancelled'
            AND json_extract(candidate.payload_json, '$.startedAt') IS NULL
            AND candidate.completed_at IS NOT NULL
            AND EXISTS (SELECT 1 FROM orchestration_v2_projection_runs earlier
              WHERE earlier.thread_id = candidate.thread_id
                AND earlier.ordinal < candidate.ordinal
                AND earlier.status <> 'queued'
                AND NOT {}
                AND (earlier.completed_at IS NULL
                  OR julianday(earlier.completed_at) >= julianday(candidate.completed_at))))
          AND NOT {}
        ORDER BY candidate.ordinal DESC, candidate.run_id DESC
        LIMIT 1",
        silent_run("earlier"),
        silent_run("candidate")
    );
    let presented_run = conn
        .prepare_cached(&presented)?
        .query_row([thread_id], |row| row.get::<_, String>(0))
        .optional()?;
    let latest_todo = conn
        .prepare_cached(
            "WITH latest_owner AS MATERIALIZED (
              SELECT plan.plan_id, owner.run_id, owner.provider_thread_id
              FROM orchestration_v2_projection_plans AS plan
              INNER JOIN orchestration_v2_projection_runs AS owner
                ON owner.thread_id = plan.thread_id AND owner.run_id = plan.run_id
              WHERE plan.thread_id = ?1
                AND plan.kind = 'todo_list' AND plan.status <> 'superseded'
              ORDER BY owner.ordinal DESC, plan.plan_id DESC
              LIMIT 1
            )
            SELECT COALESCE(CASE WHEN EXISTS (
              SELECT 1 FROM orchestration_v2_projection_plans
              WHERE thread_id = ?1 AND run_id = owner.run_id
                AND kind = 'todo_list' AND status <> 'superseded'
                AND plan_id <> owner.plan_id
            ) THEN (
              SELECT plan.plan_id
              FROM orchestration_v2_projection_turn_items AS item
              CROSS JOIN orchestration_v2_projection_plans AS plan
                ON plan.plan_id = json_extract(item.payload_json, '$.planId')
              WHERE item.run_id = owner.run_id AND item.thread_id = ?1
                AND item.type = 'todo_list'
                AND plan.run_id = owner.run_id AND plan.thread_id = ?1
                AND plan.kind = 'todo_list' AND plan.status <> 'superseded'
              ORDER BY item.ordinal DESC
              LIMIT 1
            ) END, owner.plan_id) AS plan_id, owner.run_id, owner.provider_thread_id,
            (
              SELECT MAX(plan_id) FROM orchestration_v2_projection_plans
              WHERE thread_id = ?1 AND run_id = owner.run_id
            ) AS last_plan_id
            FROM latest_owner AS owner",
        )?
        .query_row([thread_id], |row| {
            Ok(crate::thread_history::LatestTodo {
                plan_id: row.get(0)?,
                run_id: row.get(1)?,
                provider_thread_id: row.get(2)?,
                last_plan_id: row.get(3)?,
            })
        })
        .optional()?;
    let newest_item = conn
        .prepare_cached(
            "SELECT payload_json FROM orchestration_v2_projection_turn_items
            WHERE thread_id = ?1 ORDER BY ordinal DESC, turn_item_id DESC LIMIT 1",
        )?
        .query_row([thread_id], |row| row.get::<_, String>(0))
        .optional()?
        .map(|text| decode(&text))
        .transpose()?;
    Ok(crate::thread_history::Kept {
        presented_run,
        latest_todo,
        newest_item,
    })
}

const TAIL_ROWS: i64 = 502;
const SNAPSHOT_ROWS: i64 = 77;
const MAX_TURN_ITEMS: i64 = 500;
const DEFERRED_TYPES: &str =
    "('command_execution', 'reasoning', 'file_change', 'file_search', 'web_search', 'dynamic_tool')";

/// `eligible`: the timeline's rows (`TIMELINE`) with what deferring reads of each: its run's
/// status, and its attempt (its run's newest whose root is the item's node's root) and status.
fn eligible() -> String {
    let from = TIMELINE.replacen(
        "WHERE item.thread_id = ?1",
        "LEFT JOIN orchestration_v2_projection_nodes AS node ON node.node_id = item.node_id
    LEFT JOIN orchestration_v2_projection_run_attempts AS attempt ON attempt.attempt_id = (
      SELECT attempt_id FROM orchestration_v2_projection_run_attempts
      WHERE run_id = item.run_id AND root_node_id = COALESCE(node.root_node_id, item.node_id)
      ORDER BY attempt_ordinal DESC LIMIT 1)
    WHERE item.thread_id = ?1",
        1,
    );
    format!(
        "WITH eligible AS NOT MATERIALIZED (
          SELECT item.ordinal, item.turn_item_id, item.run_id, item.type, item.status,
            item.inline_work_output, run.status AS run_status,
            attempt.attempt_id, attempt.status AS attempt_status
          {from})"
    )
}

/// `tailWorkStart`: where a deferred window's work starts (?1 thread, ?2 boundary ordinal, ?3
/// the newest user turn's ordinal, ?4 `tailRows`, ?5 the row limit, ?6 `maxTurnItems`), and
/// whether the newest user turn is longer than a window (`long_turn`).
fn tail_work_start() -> String {
    format!(
        "{}, live_run AS (
          SELECT live.run_id FROM orchestration_v2_projection_runs AS live
          WHERE live.thread_id = ?1
            AND live.status IN ('queued','preparing','starting','running','waiting')
            AND NOT EXISTS (
              SELECT 1 FROM orchestration_v2_projection_run_attempts
              WHERE run_id = live.run_id AND status = 'superseded')
          ORDER BY +live.ordinal ASC LIMIT 1
        ), visible_tail AS (
          SELECT ordinal FROM (
            SELECT ordinal FROM eligible
            WHERE ordinal >= ?2 AND type NOT IN {DEFERRED_TYPES}
            ORDER BY ordinal DESC LIMIT ?4)
          UNION
          SELECT ordinal FROM (
            SELECT live_item.ordinal FROM orchestration_v2_projection_turn_items AS live_item
            WHERE live_item.run_id = (SELECT run_id FROM live_run)
              AND +live_item.thread_id = ?1 AND live_item.ordinal >= ?2
            ORDER BY live_item.ordinal DESC LIMIT ?4)
          ORDER BY ordinal DESC LIMIT ?4
        ), turn AS (
          SELECT (SELECT COUNT(*) FROM visible_tail WHERE ordinal >= ?3) > ?6 AS long_turn
        ), tail AS (
          SELECT visible_tail.ordinal FROM visible_tail ORDER BY visible_tail.ordinal DESC
          LIMIT 1 OFFSET (SELECT MAX(CASE WHEN long_turn THEN ?5 ELSE ?4 END, 1) - 1 FROM turn)
        ), tail_runs AS (
          SELECT DISTINCT item.run_id FROM tail CROSS JOIN eligible AS item
          WHERE item.ordinal >= tail.ordinal AND item.run_id IS NOT NULL
        )
        SELECT MIN(MIN(CASE
          WHEN (SELECT status FROM orchestration_v2_projection_runs
            WHERE run_id = tail_runs.run_id) IS NOT 'completed'
            AND NOT EXISTS (SELECT 1 FROM orchestration_v2_projection_run_attempts
              WHERE run_id = tail_runs.run_id AND status = 'superseded') THEN tail.ordinal
          ELSE COALESCE(
            (SELECT start.ordinal FROM eligible AS start
              WHERE start.run_id = tail_runs.run_id AND start.type = 'user_message'
                AND start.ordinal <= tail.ordinal
              ORDER BY start.ordinal DESC LIMIT 1),
            (SELECT MIN(first.ordinal) FROM orchestration_v2_projection_turn_items AS first
              WHERE first.thread_id = ?1 AND first.run_id = tail_runs.run_id),
            tail.ordinal)
        END, tail.ordinal)) AS ordinal, (SELECT long_turn FROM turn) AS long_turn
        FROM tail LEFT JOIN tail_runs",
        eligible()
    )
}

/// The rows of a deferred window (?1 thread, ?2 where its work starts, ?3 the newest user turn's
/// ordinal, ?4 the boundary's, ?5 `long_turn`): finished work groups of more than
/// `THREAD_HISTORY_INLINE_WORK_ITEM_LIMIT` rows folded into their first row, then the newest rows
/// up to the row limit; a group's first row with its last row's ordinal and id and its size.
fn deferred_window() -> String {
    format!(
        "{}, blocked_runs AS MATERIALIZED (
          SELECT DISTINCT run_id FROM orchestration_v2_projection_turn_items
          WHERE thread_id = ?1 AND run_id IS NOT NULL
            AND run_id IN (
              SELECT run_id FROM eligible
              WHERE ordinal >= ?2 AND run_id IS NOT NULL
                AND (run_status = 'completed' OR attempt_status = 'superseded'))
            AND (type IN ('run_interrupt_request', 'run_interrupt_result')
              OR (type = 'error' AND status = 'failed' AND parent_item_id IS NULL))
        ), work_segments AS (
          SELECT ordinal, turn_item_id, run_id, type, attempt_id,
            MAX(CASE WHEN type = 'user_message' THEN ordinal ELSE 0 END)
              OVER (PARTITION BY run_id ORDER BY ordinal) AS segment,
            CASE WHEN status = 'completed'
              AND (run_status = 'completed' OR attempt_status = 'superseded')
              AND type IN {DEFERRED_TYPES}
              AND inline_work_output = 0
              AND run_id NOT IN (SELECT run_id FROM blocked_runs)
              THEN 1 ELSE 0 END AS can_defer
          FROM eligible WHERE ordinal >= ?2
        ), deferred_work AS (
          SELECT run_id, segment, attempt_id, MIN(ordinal) AS first_ordinal,
            MAX(ordinal) AS last_ordinal, COUNT(*) AS item_count
          FROM work_segments WHERE can_defer = 1
          GROUP BY run_id, segment, attempt_id HAVING COUNT(*) > {}
        ), window_items AS (
          SELECT item.ordinal, item.turn_item_id, item.run_id, item.type
          FROM work_segments item LEFT JOIN deferred_work deferred
            ON deferred.run_id = item.run_id AND deferred.segment = item.segment
            AND deferred.attempt_id IS item.attempt_id
          WHERE item.can_defer = 0 OR deferred.run_id IS NULL
            OR item.ordinal = deferred.first_ordinal
        ), latest_user_turn AS (
          SELECT COUNT(*) AS row_count FROM (
            SELECT 1 FROM window_items WHERE ordinal >= ?3 LIMIT {})
        ), selected AS (
          SELECT ordinal, turn_item_id, run_id, type FROM window_items
          WHERE ordinal >= ?4
          ORDER BY ordinal DESC, turn_item_id DESC
          LIMIT CASE
            WHEN ?5 THEN {SNAPSHOT_ROWS}
            WHEN (SELECT row_count FROM latest_user_turn) BETWEEN 1 AND {MAX_TURN_ITEMS}
              THEN {TAIL_ROWS}
            ELSE {SNAPSHOT_ROWS}
          END
        )
        SELECT selected.turn_item_id, selected.type, selected.run_id,
          deferred.last_ordinal, deferred.item_count,
          (SELECT turn_item_id FROM orchestration_v2_projection_turn_items
            WHERE thread_id = ?1 AND ordinal = deferred.last_ordinal
            ORDER BY turn_item_id DESC LIMIT 1)
        FROM selected LEFT JOIN deferred_work deferred
          ON deferred.run_id = selected.run_id AND deferred.first_ordinal = selected.ordinal",
        eligible(),
        crate::deferred_work::INLINE_WORK_ITEM_LIMIT,
        MAX_TURN_ITEMS + 1,
    )
}

/// One thread's `window` (`getThreadSnapshotWindow`), chosen here as the database's queries choose
/// it, `None` when the database has no row for the thread. Only the window's timeline rows are
/// read: the anchors that start turns choose where it starts, its rows are read newest first up to
/// its row limit, and the nodes are those its records can name, their ancestors and the live
/// ones. Every other collection is small and read whole.
pub(crate) fn thread_window(
    conn: &Connection,
    thread_id: &str,
    window: crate::thread_history::Window,
) -> rusqlite::Result<Option<crate::stored_projection::WindowRecords>> {
    use std::collections::{HashMap, HashSet};
    let later = |key: &str| matches!(key, "turnItems" | "nodes").then(|| Ok(Vec::new()));
    let Some(mut projection) = read_projection(conn, thread_id, Some(&later))? else {
        return Ok(None);
    };
    // Where the window starts, and how many rows the newest user turn has from there on.
    let mut start: Option<(i64, String)> = None;
    let mut newest_turn_rows = None;
    let mut prompt_key = None;
    let mut latest_ordinal: Option<i64> = None;
    if window != crate::thread_history::Window::Read {
        let sql = format!(
            "SELECT item.turn_item_id, item.ordinal, item.type, item.run_id,
                json_extract(item.payload_json, '$.inputIntent'),
                json_extract(item.payload_json, '$.createdBy')
            {TIMELINE} AND item.type IN ('user_message', 'notification')
            ORDER BY item.ordinal ASC, item.turn_item_id ASC"
        );
        let mut statement = conn.prepare_cached(&sql)?;
        let inputs = statement
            .query_map([thread_id], |row| {
                let mut input = Map::new();
                input.insert("id".into(), json!(row.get::<_, String>(0)?));
                input.insert("ordinal".into(), json!(row.get::<_, i64>(1)?));
                input.insert("type".into(), json!(row.get::<_, String>(2)?));
                for (index, key) in [(3, "runId"), (4, "inputIntent"), (5, "createdBy")] {
                    if let Some(text) = row.get::<_, Option<String>>(index)? {
                        input.insert(key.into(), json!(text));
                    }
                }
                Ok(Value::Object(input))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        prompt_key =
            crate::thread_history::last_prompt(&inputs.iter().collect::<Vec<_>>()).map(row_key);
        let (boundary, latest) = crate::thread_history::window_anchors(&inputs, window);
        start = boundary.map(row_key);
        latest_ordinal = latest.map(|latest| row_key(latest).0);
        if let Some(latest) = latest {
            let from = row_key(latest).max(start.clone().unwrap_or_default());
            let sql = format!(
                "SELECT COUNT(*) FROM (SELECT 1 {TIMELINE}
                    AND (item.ordinal, item.turn_item_id) >= (?2, ?3) LIMIT ?4)"
            );
            let count: i64 = conn.prepare_cached(&sql)?.query_row(
                params![
                    thread_id,
                    from.0,
                    from.1,
                    crate::thread_history::MAX_TURN_ROWS_COUNTED as i64
                ],
                |row| row.get(0),
            )?;
            newest_turn_rows = Some(count as usize);
        }
    }
    let row_limit = crate::thread_history::window_row_limit(newest_turn_rows);
    // The newest rows from the start on.
    let sql = format!(
        "SELECT item.turn_item_id, item.type, item.run_id {TIMELINE}
            AND (?2 IS NULL OR (item.ordinal, item.turn_item_id) >= (?2, ?3))
        ORDER BY item.ordinal DESC, item.turn_item_id DESC LIMIT ?4"
    );
    let (start_ordinal, start_id) = start.clone().unzip();
    let mut kept: HashSet<String> = HashSet::new();
    let mut stopped: HashSet<String> = HashSet::new();
    // Each folded group's first row's `deferredWork`.
    let mut anchors: HashMap<String, Value> = HashMap::new();
    let deferred = match latest_ordinal {
        Some(latest) if window == crate::thread_history::Window::Deferred => Some(latest),
        _ => None,
    };
    if let Some(latest) = deferred {
        let boundary = start_ordinal.unwrap_or(0);
        let (tail, long_turn): (Option<i64>, bool) =
            conn.prepare_cached(&tail_work_start())?.query_row(
                params![
                    thread_id,
                    boundary,
                    latest,
                    TAIL_ROWS,
                    SNAPSHOT_ROWS,
                    MAX_TURN_ITEMS
                ],
                |row| Ok((row.get(0)?, row.get::<_, Option<bool>>(1)?.unwrap_or(false))),
            )?;
        let work_start = boundary.max(tail.unwrap_or(0));
        let mut statement = conn.prepare_cached(&deferred_window())?;
        let mut rows =
            statement.query(params![thread_id, work_start, latest, boundary, long_turn])?;
        while let Some(row) = rows.next()? {
            let id: String = row.get(0)?;
            if row.get::<_, String>(1)? == "run_interrupt_result" {
                if let Some(run) = row.get::<_, Option<String>>(2)? {
                    stopped.insert(run);
                }
            }
            let (last, count, last_id) = (
                row.get::<_, Option<i64>>(3)?,
                row.get::<_, Option<i64>>(4)?,
                row.get::<_, Option<String>>(5)?,
            );
            if let (Some(last), Some(count), Some(last_id)) = (last, count, last_id) {
                anchors.insert(
                    id.clone(),
                    crate::deferred_work::deferred_work(thread_id, &last_id, last, count as usize),
                );
            }
            kept.insert(id);
        }
    } else {
        let mut statement = conn.prepare_cached(&sql)?;
        let mut rows = statement.query(params![
            thread_id,
            start_ordinal,
            start_id,
            row_limit as i64
        ])?;
        while let Some(row) = rows.next()? {
            kept.insert(row.get(0)?);
            if row.get::<_, String>(1)? == "run_interrupt_result" {
                if let Some(run) = row.get::<_, Option<String>>(2)? {
                    stopped.insert(run);
                }
            }
        }
    }
    // The stop requests of the stop results among them.
    if !stopped.is_empty() {
        let sql = format!(
            "SELECT item.turn_item_id {TIMELINE} AND item.type = 'run_interrupt_request'
                AND item.run_id IN (SELECT value FROM json_each(?2))"
        );
        let mut statement = conn.prepare_cached(&sql)?;
        let runs = id_list(stopped.iter().map(String::as_str));
        for id in statement.query_map(params![thread_id, runs], |row| row.get::<_, String>(0))? {
            kept.insert(id?);
        }
    }
    let mut items = records(
        conn,
        "SELECT payload_json FROM orchestration_v2_projection_turn_items
            WHERE turn_item_id IN (SELECT value FROM json_each(?1))
            ORDER BY ordinal ASC, turn_item_id ASC",
        [id_list(kept.iter().map(String::as_str))],
    )?;
    for item in &mut items {
        if let Some(work) = item["id"].as_str().and_then(|id| anchors.remove(id)) {
            item["deferredWork"] = work;
        }
    }
    // Pending requests' cards outside the window.
    let pending: Vec<&str> = projection["runtimeRequests"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|request| request["status"] == "pending")
        .filter_map(|request| request["id"].as_str())
        .collect();
    let cards = if pending.is_empty() {
        Vec::new()
    } else {
        let sql = format!(
            "SELECT item.payload_json {TIMELINE}
                AND item.type IN ('approval_request', 'user_input_request')
                AND json_extract(item.payload_json, '$.requestId') IN (SELECT value FROM json_each(?2))
            ORDER BY item.ordinal ASC, item.turn_item_id ASC"
        );
        records(conn, &sql, params![thread_id, id_list(pending)])?
            .into_iter()
            .filter(|card| card["id"].as_str().is_some_and(|id| !kept.contains(id)))
            .collect()
    };
    // Each message's first row, over the turn items a snapshot shows
    // (`sort_messages_by_turn_item_order`): not input still waiting in the queue.
    let mut message_ordinals: HashMap<String, i64> = HashMap::new();
    {
        let mut statement = conn.prepare_cached(
            "SELECT json_extract(payload_json, '$.messageId'), ordinal
            FROM orchestration_v2_projection_turn_items
            WHERE thread_id = ?1 AND type IN ('user_message', 'assistant_message')
              AND json_valid(payload_json)
              AND NOT (type = 'user_message'
                AND json_extract(payload_json, '$.inputIntent') = 'queued_turn'
                AND run_id IN (SELECT run_id FROM orchestration_v2_projection_runs
                               WHERE thread_id = ?1 AND status IN ('queued', 'cancelled')))",
        )?;
        let mut rows = statement.query([thread_id])?;
        while let Some(row) = rows.next()? {
            if let Some(message) = row.get::<_, Option<String>>(0)? {
                let ordinal: i64 = row.get(1)?;
                let entry = message_ordinals.entry(message).or_insert(ordinal);
                *entry = (*entry).min(ordinal);
            }
        }
    }
    let kept_too = window_kept(conn, thread_id)?;
    // The nodes the window's records can name, their ancestors, and the live ones.
    let mut named: HashSet<&str> = HashSet::new();
    for item in items.iter().chain(&cards).chain(&kept_too.newest_item) {
        named.extend(item["nodeId"].as_str());
    }
    for (key, field) in [
        ("attempts", "rootNodeId"),
        ("runs", "rootNodeId"),
        ("runtimeRequests", "nodeId"),
        ("subagents", "parentNodeId"),
        ("providerTurns", "nodeId"),
    ] {
        for record in projection[key].as_array().into_iter().flatten() {
            named.extend(record[field].as_str());
        }
    }
    let nodes = records(
        conn,
        "WITH RECURSIVE kept(id) AS (
            SELECT value FROM json_each(?2)
            UNION SELECT node_id FROM orchestration_v2_projection_nodes
              WHERE thread_id = ?1 AND status IN ('pending', 'starting', 'running', 'waiting')
            UNION SELECT node.parent_node_id FROM kept
              JOIN orchestration_v2_projection_nodes AS node ON node.node_id = kept.id
              WHERE node.thread_id = ?1 AND node.parent_node_id IS NOT NULL
        )
        SELECT node.payload_json FROM kept
          JOIN orchestration_v2_projection_nodes AS node ON node.node_id = kept.id
        WHERE node.thread_id = ?1
        ORDER BY COALESCE(node.started_at, ''), node.node_id ASC",
        params![thread_id, id_list(named)],
    )?;
    projection["nodes"] = Value::Array(nodes);
    let mut prompt = None;
    if let Some((ordinal, id)) = prompt_key.filter(|(ordinal, _)| {
        items
            .first()
            .is_some_and(|first| row_key(first).0 > *ordinal)
    }) {
        let sql = format!("SELECT EXISTS(SELECT 1 {TIMELINE} AND item.ordinal < ?2)");
        let earlier: bool = conn
            .prepare_cached(&sql)?
            .query_row(params![thread_id, ordinal], |row| row.get(0))?;
        let text: Option<String> = conn
            .query_row(
                "SELECT payload_json FROM orchestration_v2_projection_turn_items
            WHERE turn_item_id=?1 AND length(CAST(payload_json AS BLOB))<=?2",
                params![id, crate::thread_history::PROMPT_LIMIT as i64],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(text) = text {
            prompt = Some((decode(&text)?, earlier));
        }
    }
    projection["turnItems"] = Value::Array(items);
    Ok(Some(crate::stored_projection::WindowRecords {
        prompt,
        projection,
        cards,
        message_ordinals,
        kept: kept_too,
    }))
}

/// The turn items a shell row looks at (`projection_shell::shell` and its
/// visibility rule), by `(type, status)`, a `None` status meaning any:
/// failed compactions and errors, stop requests and their results, running or
/// waiting execution items, and waiting link and secret cards. Queued input
/// (`queued_turn` user messages) is read separately, by its own index.
const SHELL_ITEM_KINDS: &str = "VALUES ('compaction', 'failed'), ('error', 'failed'),
    ('run_interrupt_request', NULL), ('run_interrupt_result', NULL),
    ('command_execution', 'running'), ('command_execution', 'waiting'),
    ('file_change', 'running'), ('file_change', 'waiting'),
    ('file_search', 'running'), ('file_search', 'waiting'),
    ('web_search', 'running'), ('web_search', 'waiting'),
    ('dynamic_tool', 'running'), ('dynamic_tool', 'waiting'),
    ('mcp_tool_call', 'running'), ('mcp_tool_call', 'waiting'),
    ('subagent', 'running'), ('subagent', 'waiting'),
    ('link_request', 'waiting'), ('secret_request', 'waiting')";

fn decode(text: &str) -> rusqlite::Result<Value> {
    serde_json::from_str(text).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
    })
}

#[cfg(test)]
/// Every statement `slim_projections` ran (in any test).
pub(crate) static SLIM_STATEMENTS: std::sync::Mutex<Vec<String>> =
    std::sync::Mutex::new(Vec::new());

fn prepare_slim<'c>(conn: &'c Connection, sql: &str) -> rusqlite::Result<rusqlite::Statement<'c>> {
    #[cfg(test)]
    SLIM_STATEMENTS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push(sql.to_owned());
    conn.prepare(sql)
}

/// A row's columns, and its last column decoded when that is a `payload_json`.
type SlimRow = (Vec<rusqlite::types::Value>, Value);

fn slim_rows(conn: &Connection, sql: &str, ids: &str) -> rusqlite::Result<Vec<SlimRow>> {
    let mut statement = prepare_slim(conn, sql)?;
    let count = statement.column_count();
    let payload = count > 0 && statement.column_name(count - 1)? == "payload_json";
    let columns = if payload { count - 1 } else { count };
    let mut out = Vec::new();
    let mut rows = statement.query([ids])?;
    while let Some(row) = rows.next()? {
        let values = (0..columns)
            .map(|index| row.get::<_, rusqlite::types::Value>(index))
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let value = if payload {
            decode(&row.get::<_, String>(columns)?)?
        } else {
            Value::Null
        };
        out.push((values, value));
    }
    Ok(out)
}

/// A connection to the database file at `path`, for reading beside the
/// start-up connection.
fn reader_at(path: &str) -> rusqlite::Result<Connection> {
    let reader = Connection::open(path)?;
    reader.busy_timeout(std::time::Duration::from_millis(5000))?;
    Ok(reader)
}

/// A read `in_parallel` runs on a connection of its own.
type Job<'a, T> = Box<dyn FnOnce(&Connection) -> rusqlite::Result<T> + Send + 'a>;

/// Each of `jobs` on a connection of its own, all at once: start-up reads
/// many tables of a large file, and a cold page cache serves them much
/// faster together than one after another. Nothing writes the database while
/// start-up reads it (this process owns the home and has not committed yet).
fn in_parallel<T: Send>(conn: &Connection, jobs: Vec<Job<'_, T>>) -> rusqlite::Result<Vec<T>> {
    let Some(path) = conn.path().filter(|path| !path.is_empty()) else {
        return jobs.into_iter().map(|job| job(conn)).collect();
    };
    std::thread::scope(|scope| {
        let handles: Vec<_> = jobs
            .into_iter()
            .map(|job| scope.spawn(move || job(&reader_at(path)?)))
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().expect("a start-up reader panicked"))
            .collect()
    })
}

fn text(value: &rusqlite::types::Value) -> Option<&str> {
    match value {
        rusqlite::types::Value::Text(text) => Some(text),
        _ => None,
    }
}

/// The slim records of the threads `ids` names (`stored_projection::Slim`),
/// read with one query per table rather than one per thread, the tables at
/// once. Each collection holds what `thread_projection` gives, in its order,
/// except `nodes`, `subagents` and `contextTransfers` (empty: neither the
/// typed state nor the shell row reads them), `turnItems` (only what the
/// shell row looks at) and `messages` (only what those read). A thread the
/// database has no live row for is left out.
pub(crate) fn slim_projections(
    conn: &Connection,
    ids: &std::collections::HashSet<String>,
) -> rusqlite::Result<std::collections::HashMap<String, crate::stored_projection::Slim>> {
    use std::collections::{HashMap, HashSet};
    let mut out: HashMap<String, crate::stored_projection::Slim> = HashMap::new();
    if ids.is_empty() {
        return Ok(out);
    }
    // Each table's rows of these threads (`?1`, a JSON array of their ids),
    // ordered by thread and then as `thread_projection` orders one thread's
    // rows.
    let tables: Vec<(&str, String)> = vec![
        ("thread", "SELECT thread_id, updated_at, payload_json FROM orchestration_v2_projection_threads WHERE deleted_at IS NULL AND thread_id IN (SELECT value FROM json_each(?1))".into()),
        ("runs", "SELECT thread_id, payload_json FROM orchestration_v2_projection_runs WHERE thread_id IN (SELECT value FROM json_each(?1)) ORDER BY thread_id, ordinal ASC".into()),
        ("attempts", "SELECT thread_id, payload_json FROM orchestration_v2_projection_run_attempts WHERE thread_id IN (SELECT value FROM json_each(?1)) ORDER BY thread_id, run_id ASC, attempt_ordinal ASC".into()),
        ("providerSessions", "SELECT bindings.thread_id, sessions.payload_json FROM orchestration_v2_projection_provider_sessions AS sessions
            INNER JOIN orchestration_v2_projection_provider_session_bindings AS bindings
              ON bindings.provider_session_id = sessions.provider_session_id
            WHERE bindings.thread_id IN (SELECT value FROM json_each(?1))
            ORDER BY bindings.thread_id, sessions.updated_at ASC, sessions.provider_session_id ASC".into()),
        ("providerThreads", "SELECT thread_id, payload_json FROM orchestration_v2_projection_provider_threads WHERE thread_id IN (SELECT value FROM json_each(?1)) ORDER BY thread_id, COALESCE(first_run_ordinal, 0), provider_thread_id ASC".into()),
        ("providerTurns", "SELECT thread_id, payload_json FROM orchestration_v2_projection_provider_turns WHERE thread_id IN (SELECT value FROM json_each(?1)) ORDER BY thread_id, provider_thread_id ASC, ordinal ASC".into()),
        ("runtimeRequests", "SELECT thread_id, payload_json FROM orchestration_v2_projection_runtime_requests WHERE thread_id IN (SELECT value FROM json_each(?1)) ORDER BY thread_id, created_at ASC, runtime_request_id ASC".into()),
        ("plans", "SELECT thread_id, payload_json FROM orchestration_v2_projection_plans WHERE thread_id IN (SELECT value FROM json_each(?1)) ORDER BY thread_id, plan_id ASC".into()),
        ("checkpointScopes", "SELECT thread_id, payload_json FROM orchestration_v2_projection_checkpoint_scopes WHERE thread_id IN (SELECT value FROM json_each(?1)) ORDER BY thread_id, ordinal_within_parent ASC, scope_id ASC".into()),
        ("checkpoints", "SELECT thread_id, payload_json FROM orchestration_v2_projection_checkpoints WHERE thread_id IN (SELECT value FROM json_each(?1)) ORDER BY thread_id, scope_id ASC, ordinal_within_scope ASC".into()),
        ("contextHandoffs", "SELECT thread_id, payload_json FROM orchestration_v2_projection_context_handoffs WHERE thread_id IN (SELECT value FROM json_each(?1)) ORDER BY thread_id, rowid ASC".into()),
        // Users' messages, by the role column through the reference's
        // partial index on it, without reading the other messages.
        ("userMessages", "SELECT thread_id, created_at, message_id, payload_json
            FROM orchestration_v2_projection_messages
              INDEXED BY orchestration_v2_projection_messages_latest_user_idx
            WHERE role = 'user' AND thread_id IN (SELECT value FROM json_each(?1))".into()),
        // The turn items the shell looks at, through the indexes on
        // `(thread_id, type, status)` and on queued input.
        ("shellItems", format!(
            "WITH kinds(type, status) AS ({SHELL_ITEM_KINDS})
             SELECT i.thread_id, i.ordinal, i.turn_item_id, i.run_id, i.payload_json
             FROM orchestration_v2_projection_threads AS t
             CROSS JOIN kinds AS k
             CROSS JOIN orchestration_v2_projection_turn_items AS i
               ON i.thread_id = t.thread_id AND i.type = k.type
              AND (k.status IS NULL OR i.status = k.status)
             WHERE t.deleted_at IS NULL AND t.thread_id IN (SELECT value FROM json_each(?1))"
        )),
        ("queuedItems", "SELECT thread_id, ordinal, turn_item_id, run_id, payload_json
            FROM orchestration_v2_projection_turn_items
            WHERE type = 'user_message' AND json_valid(payload_json)
              AND json_extract(payload_json, '$.inputIntent') = 'queued_turn' AND thread_id IN (SELECT value FROM json_each(?1))".into()),
        // How many turn items each run holds: the reference's own count,
        // which its triggers keep with every turn item written or deleted
        // (`run_key` is '' for items of no run).
        ("counts", "SELECT thread_id, run_key, item_count FROM orchestration_v2_projection_turn_item_counts WHERE thread_id IN (SELECT value FROM json_each(?1))".into()),
    ];
    let ids_json = serde_json::to_string(&ids.iter().collect::<Vec<_>>()).expect("thread ids");
    let keys: Vec<&str> = tables.iter().map(|(key, _)| *key).collect();
    let jobs = tables
        .iter()
        .map(|(_, sql)| {
            let sql = sql.as_str();
            let ids = ids_json.as_str();
            Box::new(move |conn: &Connection| slim_rows(conn, sql, ids)) as Job<'_, Vec<SlimRow>>
        })
        .collect();
    let mut results: HashMap<&str, Vec<SlimRow>> =
        keys.into_iter().zip(in_parallel(conn, jobs)?).collect();
    let mut take = |key: &str| results.remove(key).unwrap_or_default();

    let mut collections: HashMap<String, Map<String, Value>> = HashMap::new();
    for (columns, mut thread) in take("thread") {
        if let Some(updated_at) = columns.get(1).and_then(text) {
            overlay_thread_updated_at(&mut thread, updated_at);
        }
        let Some(id) = columns
            .first()
            .and_then(text)
            .filter(|id| ids.contains(*id))
        else {
            continue;
        };
        let mut projection = Map::new();
        projection.insert("thread".into(), thread);
        for key in [
            "runs",
            "attempts",
            "nodes",
            "subagents",
            "providerSessions",
            "providerThreads",
            "providerTurns",
            "runtimeRequests",
            "messages",
            "plans",
            "turnItems",
            "checkpointScopes",
            "checkpoints",
            "contextHandoffs",
            "contextTransfers",
        ] {
            projection.insert(key.into(), Value::Array(Vec::new()));
        }
        collections.insert(id.to_owned(), projection);
    }
    for key in [
        "runs",
        "attempts",
        "providerSessions",
        "providerThreads",
        "providerTurns",
        "runtimeRequests",
        "plans",
        "checkpointScopes",
        "checkpoints",
        "contextHandoffs",
    ] {
        for (columns, value) in take(key) {
            let Some(projection) = columns
                .first()
                .and_then(text)
                .and_then(|id| collections.get_mut(id))
            else {
                continue;
            };
            if let Some(Value::Array(list)) = projection.get_mut(key) {
                list.push(value);
            }
        }
    }
    // Messages: users' messages, then runs' prompts, and the messages a user
    // created in a run whose prompt is a notification (what
    // `projection_shell::is_background_wake` looks for). In each thread's
    // `created_at, message_id` order, as `thread_projection` reads them.
    {
        type Found = (String, String, Value);
        let mut found: HashMap<String, Vec<Found>> = HashMap::new();
        let mut seen: HashSet<String> = HashSet::new();
        let mut keep = |found: &mut HashMap<String, Vec<Found>>,
                        columns: &[rusqlite::types::Value],
                        value: Value| {
            let (Some(thread), Some(created), Some(id)) = (
                columns.first().and_then(text),
                columns.get(1).and_then(text),
                columns.get(2).and_then(text),
            ) else {
                return;
            };
            if collections.contains_key(thread) && seen.insert(id.to_owned()) {
                found.entry(thread.to_owned()).or_default().push((
                    created.to_owned(),
                    id.to_owned(),
                    value,
                ));
            }
        };
        for (columns, value) in take("userMessages") {
            keep(&mut found, &columns, value);
        }
        let mut by_id = prepare_slim(
            conn,
            "SELECT thread_id, created_at, message_id, payload_json
             FROM orchestration_v2_projection_messages WHERE message_id = ?1 AND thread_id = ?2",
        )?;
        let mut by_run = prepare_slim(
            conn,
            "SELECT thread_id, created_at, message_id, payload_json
             FROM orchestration_v2_projection_messages WHERE run_id = ?1 AND thread_id = ?2
               AND json_valid(payload_json) AND json_extract(payload_json, '$.createdBy') = 'user'",
        )?;
        let row_of = |row: &rusqlite::Row<'_>| -> rusqlite::Result<SlimRow> {
            Ok((
                vec![row.get(0)?, row.get(1)?, row.get(2)?],
                decode(&row.get::<_, String>(3)?)?,
            ))
        };
        for (id, projection) in &collections {
            let runs = projection.get("runs").and_then(Value::as_array);
            for run in runs.into_iter().flatten() {
                let Some(prompt) = run["userMessageId"].as_str() else {
                    continue;
                };
                if found
                    .get(id)
                    .is_some_and(|list| list.iter().any(|(_, known, _)| known == prompt))
                {
                    continue;
                }
                let mut rows = by_id.query(params![prompt, id])?;
                while let Some(row) = rows.next()? {
                    let (columns, value) = row_of(row)?;
                    keep(&mut found, &columns, value);
                }
            }
            for run in runs.into_iter().flatten() {
                let notified = found.get(id).is_some_and(|messages| {
                    messages.iter().any(|(_, message, value)| {
                        run["userMessageId"].as_str() == Some(message.as_str())
                            && value["notification"].is_object()
                    })
                });
                let Some(run_id) = run["id"].as_str().filter(|_| notified) else {
                    continue;
                };
                let mut rows = by_run.query(params![run_id, id])?;
                while let Some(row) = rows.next()? {
                    let (columns, value) = row_of(row)?;
                    keep(&mut found, &columns, value);
                }
            }
        }
        for (id, mut list) in found {
            list.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
            if let Some(Value::Array(messages)) = collections
                .get_mut(&id)
                .and_then(|projection| projection.get_mut("messages"))
            {
                messages.extend(list.into_iter().map(|(_, _, value)| value));
            }
        }
    }
    // By thread: each shell item's ordinal, id, run id (columns) and record.
    type Item = (i64, String, Option<String>, Value);
    let mut items: HashMap<String, Vec<Item>> = HashMap::new();
    let mut item_ids: HashSet<String> = HashSet::new();
    for (columns, value) in take("shellItems").into_iter().chain(take("queuedItems")) {
        let (Some(id), Some(rusqlite::types::Value::Integer(ordinal)), Some(item_id)) = (
            columns.first().and_then(text),
            columns.get(1),
            columns.get(2).and_then(text),
        ) else {
            continue;
        };
        if !collections.contains_key(id) || !item_ids.insert(item_id.to_owned()) {
            continue;
        }
        let run = columns.get(3).and_then(text).map(str::to_owned);
        items
            .entry(id.to_owned())
            .or_default()
            .push((*ordinal, item_id.to_owned(), run, value));
    }
    let mut counts: HashMap<String, Vec<(Option<String>, u64)>> = HashMap::new();
    for (columns, _) in take("counts") {
        let (Some(id), Some(run), Some(rusqlite::types::Value::Integer(count))) = (
            columns.first().and_then(text),
            columns.get(1).and_then(text),
            columns.get(2),
        ) else {
            continue;
        };
        if collections.contains_key(id) {
            counts.entry(id.to_owned()).or_default().push((
                (!run.is_empty()).then(|| run.to_owned()),
                (*count).max(0) as u64,
            ));
        }
    }
    // The first turn item showing each message read, from the reference's
    // message-ordinal index (`sortMessagesByTurnItemOrder`), in a few
    // readers at once.
    let wanted: Vec<(String, String)> = collections
        .iter()
        .flat_map(|(id, projection)| {
            projection
                .get("messages")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(move |message| Some((id.clone(), message["id"].as_str()?.to_owned())))
        })
        .collect();
    let chunk = wanted.len().div_ceil(8).max(1);
    let jobs = wanted
        .chunks(chunk)
        .map(|part| {
            Box::new(move |conn: &Connection| -> rusqlite::Result<Vec<(String, String, i64)>> {
                let mut statement = prepare_slim(
                    conn,
                    "SELECT MIN(ordinal) FROM orchestration_v2_projection_turn_items
                       INDEXED BY orchestration_v2_projection_turn_items_message_ordinal_idx
                     WHERE thread_id = ?1 AND json_extract(payload_json, '$.messageId') = ?2
                       AND type IN ('user_message', 'assistant_message') AND json_valid(payload_json)",
                )?;
                let mut out = Vec::new();
                for (id, message) in part {
                    let first: Option<i64> =
                        statement.query_row(params![id, message], |row| row.get(0))?;
                    if let Some(first) = first {
                        out.push((id.clone(), message.clone(), first));
                    }
                }
                Ok(out)
            }) as Job<'_, Vec<(String, String, i64)>>
        })
        .collect();
    let mut ordinals: HashMap<String, HashMap<String, i64>> = HashMap::new();
    for (id, message, first) in in_parallel(conn, jobs)?.into_iter().flatten() {
        ordinals.entry(id).or_default().insert(message, first);
    }
    for (id, mut projection) in collections {
        let mut list = items.remove(&id).unwrap_or_default();
        list.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
        let mut loaded: HashMap<Option<String>, u64> = HashMap::new();
        for (_, _, run, _) in &list {
            *loaded.entry(run.clone()).or_default() += 1;
        }
        let unloaded_items = counts
            .remove(&id)
            .unwrap_or_default()
            .into_iter()
            .map(|(run, count)| {
                let loaded = loaded.get(&run).copied().unwrap_or(0);
                (run, count.saturating_sub(loaded))
            })
            .filter(|(_, count)| *count > 0)
            .collect();
        projection.insert(
            "turnItems".into(),
            Value::Array(list.into_iter().map(|(_, _, _, item)| item).collect()),
        );
        let updated_at = projection["thread"]["updatedAt"].clone();
        projection.insert("updatedAt".into(), updated_at);
        out.insert(
            id.clone(),
            crate::stored_projection::Slim {
                projection: Value::Object(projection),
                message_ordinals: ordinals.remove(&id).unwrap_or_default(),
                unloaded_items,
            },
        );
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_a_seeded_thread_in_the_reference_order() {
        let home = tempfile::tempdir().unwrap();
        let conn = crate::statev2::open(home.path()).unwrap();
        conn.execute_batch(
            r#"
            INSERT INTO projection_projects (project_id, title, workspace_root, scripts_json, created_at, updated_at, auto_pull, has_custom_title)
              VALUES ('project:a', 'A', '/tmp/a', '[]', '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z', 0, 1);
            INSERT INTO orchestration_v2_projection_threads (thread_id, project_id, title, default_provider, runtime_mode, interaction_mode, created_at, updated_at, payload_json, provider_instance_id)
              VALUES ('thread:a', 'project:a', 'T', 'codex', 'full-access', 'default', '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:01.000Z', '{"id":"thread:a","updatedAt":"2026-01-01T00:00:01.000Z"}', 'codex');
            INSERT INTO orchestration_v2_projection_threads (thread_id, project_id, title, default_provider, runtime_mode, interaction_mode, created_at, updated_at, deleted_at, payload_json)
              VALUES ('thread:gone', 'project:a', 'T', 'codex', 'full-access', 'default', '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z', '2026-01-02T00:00:00.000Z', '{}');
            INSERT INTO orchestration_v2_projection_runs (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
              VALUES ('run:2', 'thread:a', 2, 'codex', 'queued', 'x', '{"id":"run:2"}'),
                     ('run:1', 'thread:a', 1, 'codex', 'completed', 'x', '{"id":"run:1"}');
            "#,
        )
        .unwrap();
        let projects = projects(&conn).unwrap();
        assert_eq!(projects[0]["hasCustomTitle"], true);
        assert_eq!(projects[0]["scripts"], json!([]));
        assert_eq!(thread_ids(&conn).unwrap(), vec!["thread:a".to_string()]);
        assert_eq!(
            deleted_thread_ids(&conn).unwrap(),
            vec!["thread:gone".to_string()]
        );
        let projection = thread_projection(&conn, "thread:a").unwrap().unwrap();
        assert_eq!(projection["runs"][0]["id"], "run:1");
        assert_eq!(projection["runs"][1]["id"], "run:2");
        assert_eq!(projection["turnItems"], json!([]));
        assert_eq!(projection["updatedAt"], "2026-01-01T00:00:01.000Z");
        assert!(thread_projection(&conn, "thread:none").unwrap().is_none());
    }
}

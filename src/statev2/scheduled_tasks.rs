//! The scheduled_tasks table in the pinned reference database. Run bookkeeping
//! and webhook credentials share the task row. Only public task fields leave the server.
mod widgets;
use crate::asset_grant::encode_component;
use rusqlite::{params, Connection, Row, TransactionBehavior};
use serde_json::{json, Value};
use std::path::Path;

pub(crate) struct Database {
    conn: Connection,
    webhook_denial: Option<String>,
}

pub(crate) struct Completion<'a> {
    pub started_at: &'a str,
    pub completed_at: &'a str,
    pub error: Option<&'a str>,
    pub pending: Option<(&'a str, &'a str)>,
    pub queued: bool,
    pub departed: Option<&'a str>,
}

impl Database {
    pub fn open(dir: &Path, webhook_denial: Option<String>) -> anyhow::Result<Self> {
        let conn = Connection::open_with_flags(
            dir.join(super::FILE_NAME),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
        )?;
        super::configure(&conn, false)?;
        let mut db = Self {
            conn,
            webhook_denial,
        };
        db.import(dir)?;
        Ok(db)
    }

    // Rust used to write an array alongside SQLite. Retire it after the
    // transaction commits, so a later restart cannot resurrect a deleted task.
    fn import(&mut self, dir: &Path) -> anyhow::Result<()> {
        let path = dir.join("scheduled-tasks.json");
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        let tasks: Vec<Value> = serde_json::from_slice(&bytes)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        for task in tasks {
            let id = task["id"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("Scheduled task has no id"))?;
            if !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM scheduled_tasks WHERE task_id=?1)",
                [id],
                |r| r.get::<_, bool>(0),
            )? {
                write(&tx, &task)?;
            }
        }
        tx.commit()?;
        std::fs::rename(&path, dir.join("scheduled-tasks.imported.json"))?;
        Ok(())
    }

    pub fn list(&self) -> anyhow::Result<Vec<Value>> {
        let mut stmt = self
            .conn
            .prepare("SELECT * FROM scheduled_tasks ORDER BY created_at DESC, task_id ASC")?;
        let mut rows = stmt.query([])?;
        let mut tasks = Vec::new();
        while let Some(row) = rows.next()? {
            tasks.push(Self::decode(row, self.webhook_denial.as_deref())?);
        }
        Ok(tasks)
    }

    /// Poll only active schedules. Decode the task in its own worker so one
    /// malformed schedule cannot suppress the rest of the batch. Legacy
    /// one-time tasks can carry a non-UTC offset.
    pub fn due_ids(&self, now: &str) -> anyhow::Result<Vec<String>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT task_id FROM scheduled_tasks
             WHERE enabled=1 AND next_run_at IS NOT NULL
               AND julianday(next_run_at) <= julianday(?1) AND last_run_status <> 'running'
             ORDER BY next_run_at, task_id",
        )?;
        let ids = stmt
            .query_map([now], |row| row.get(0))?
            .collect::<Result<_, _>>()?;
        Ok(ids)
    }

    pub fn get(&self, id: &str) -> anyhow::Result<Option<Value>> {
        Self::read(&self.conn, id, self.webhook_denial.as_deref())
    }

    fn read(conn: &Connection, id: &str, denial: Option<&str>) -> anyhow::Result<Option<Value>> {
        let mut stmt = conn.prepare_cached("SELECT * FROM scheduled_tasks WHERE task_id=?1")?;
        let mut rows = stmt.query([id])?;
        rows.next()?
            .map(|row| Self::decode(row, denial))
            .transpose()
    }

    fn decode(row: &Row<'_>, denial: Option<&str>) -> anyhow::Result<Value> {
        let text = |key| row.get::<_, Option<String>>(key);
        let field = |key| -> anyhow::Result<Value> {
            Ok(serde_json::from_str(&row.get::<_, String>(key)?)?)
        };
        let id: String = row.get("task_id")?;
        let mut task = json!({
            "id":id, "title":text("title")?, "prompt":text("prompt")?, "enabled":row.get::<_,i64>("enabled")? == 1,
            "schedule":field("schedule_json")?, "projectId":text("project_id")?, "threadId":text("thread_id")?,
            "threadMode":text("thread_mode")?, "workspaceStrategy":field("workspace_strategy_json")?,
            "modelSelection":field("model_selection_json")?, "runtimeMode":text("runtime_mode")?,
            "interactionMode":text("interaction_mode")?, "createdBy":text("created_by")?, "creationSource":text("creation_source")?,
            "createdAt":text("created_at")?, "updatedAt":text("updated_at")?, "nextRunAt":text("next_run_at")?,
            "lastRunAt":text("last_run_at")?, "lastRunStatus":text("last_run_status")?, "lastRunError":text("last_run_error")?,
            "runCount":row.get::<_,i64>("run_count")?
        });
        task["sendMode"] = json!(text("send_mode")?);
        if let Some(reference) = text("created_from_json")? {
            task["createdFrom"] = serde_json::from_str(&reference)?;
        }
        if text("pending_outcome_message_id")?.is_some() {
            task["lastRunInProgress"] = json!(true);
        }
        if row.get::<_, bool>("last_run_queued")? {
            task["lastRunQueued"] = json!(true);
        }
        if let Some(gate_script) = text("gate_script")? {
            task["gateScript"] = json!(gate_script);
        }
        if task["schedule"]["type"] == "webhook" {
            if let Some(token) = text("webhook_token")? {
                let secret = text("webhook_secret")?;
                task["webhook"] = json!({"path":format!("/api/hooks/{}/{token}",encode_component(&id)), "url":null, "hasSecret":secret.is_some()});
                task["_webhookToken"] = token.into();
                task["_webhookSecret"] = json!(secret);
            }
            if let Some(message) = denial {
                task["blockedByPolicy"] = json!(message);
            }
        }
        Ok(task)
    }

    pub fn save(&mut self, task: &Value) -> anyhow::Result<()> {
        self.save_definition(task, false)?;
        Ok(())
    }

    /// Read and write under the same SQLite writer lock. A finishing run can
    /// have advanced the slot since an editor read it, even across processes.
    pub fn save_definition(
        &mut self,
        task: &Value,
        require_existing: bool,
    ) -> anyhow::Result<Option<Value>> {
        let id = task["id"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("Scheduled task has no id"))?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let denial = self.webhook_denial.as_deref();
        let mut task = task.clone();
        match Self::read(&tx, id, denial)? {
            Some(current)
                if current["enabled"] == task["enabled"]
                    && crate::scheduled_tasks::same_schedule(
                        &current["schedule"],
                        &task["schedule"],
                    ) =>
            {
                task["nextRunAt"] = current["nextRunAt"].clone();
            }
            None if require_existing => return Ok(None),
            _ => {}
        }
        write(&tx, &task)?;
        let saved = Self::read(&tx, id, denial)?;
        tx.commit()?;
        Ok(saved)
    }

    /// Only bind the launch that is still running, in its original project.
    /// A change of destination during thread creation wins.
    pub fn bind_first_thread(&self, task: &Value, thread_id: &str) -> anyhow::Result<()> {
        self.conn.execute(
            "UPDATE scheduled_tasks SET thread_id=?5
             WHERE task_id=?1 AND last_run_status='running' AND last_run_at=?2
               AND project_id=?3 AND thread_mode=?4 AND thread_id IS NULL",
            params![
                task["id"].as_str(),
                task["lastRunAt"].as_str(),
                task["projectId"].as_str(),
                task["threadMode"].as_str(),
                thread_id
            ],
        )?;
        Ok(())
    }

    /// A concurrent pause, edit, or dispatch takes priority over zone correction.
    pub fn move_fixed_slot(&self, task: &Value, now: &str, next: &str) -> anyhow::Result<bool> {
        Ok(self.conn.execute(
            "UPDATE scheduled_tasks SET next_run_at=?4, updated_at=?5
             WHERE task_id=?1 AND next_run_at=?2 AND updated_at=?3
               AND enabled=1 AND last_run_status <> 'running'",
            params![
                task["id"].as_str(),
                task["nextRunAt"].as_str(),
                task["updatedAt"].as_str(),
                next,
                now
            ],
        )? != 0)
    }

    /// Claims one scheduled occurrence. The conditional update is important
    /// because both the control-plane and a restarted server can observe the
    /// same due row before either has dispatched it.
    #[cfg(test)]
    pub fn claim_due(&mut self, id: &str, now: &str) -> anyhow::Result<Option<Value>> {
        let Some(task) = self.get(id)? else {
            return Ok(None);
        };
        let Some(slot) = task["nextRunAt"].as_str() else {
            return Ok(None);
        };
        self.claim_due_unchanged(
            id,
            now,
            task["updatedAt"].as_str().unwrap_or_default(),
            slot,
        )
    }

    /// Claims one scheduled occurrence only if its `updated_at` has not changed
    /// since the gate script started, preventing dispatch after a concurrent edit
    /// or disable while the gate ran.
    pub fn claim_due_unchanged(
        &self,
        id: &str,
        now: &str,
        expected_updated_at: &str,
        expected_slot: &str,
    ) -> anyhow::Result<Option<Value>> {
        let mut stmt = self.conn.prepare_cached(
            "UPDATE scheduled_tasks
             SET last_run_at=?2,last_run_status='running',last_run_error=NULL,last_run_queued=0,
                 pending_outcome_thread_id=NULL,pending_outcome_message_id=NULL,updated_at=?2
             WHERE task_id=?1 AND enabled=1 AND updated_at=?3 AND next_run_at=?4
               AND julianday(next_run_at) <= julianday(?2) AND last_run_status <> 'running'
             RETURNING *",
        )?;
        let mut rows = stmt.query(params![id, now, expected_updated_at, expected_slot])?;
        rows.next()?
            .map(|row| Self::decode(row, self.webhook_denial.as_deref()))
            .transpose()
    }

    /// Advances `next_run_at` after a gate script exited non-zero without
    /// altering `last_run_at`, `last_run_status`, `last_run_error`, or pending
    /// outcome fields.
    pub fn skip_gate(
        &mut self,
        id: &str,
        expected_updated_at: &str,
        expected_next_run_at: &str,
        updated_at: &str,
        next_run_at: Option<&str>,
    ) -> anyhow::Result<bool> {
        let changed = self.conn.execute(
            "UPDATE scheduled_tasks
             SET updated_at=?4,next_run_at=?5
             WHERE task_id=?1 AND enabled=1 AND updated_at=?2
               AND next_run_at=?3 AND last_run_status <> 'running'",
            params![
                id,
                expected_updated_at,
                expected_next_run_at,
                updated_at,
                next_run_at
            ],
        )?;
        Ok(changed != 0)
    }

    /// Records a gate script failure (`failed` + error message) and advances
    /// `next_run_at`, guarded by `expected_updated_at`.
    pub fn fail_gate(
        &mut self,
        id: &str,
        expected_updated_at: &str,
        expected_next_run_at: &str,
        updated_at: &str,
        next_run_at: Option<&str>,
        error: &str,
    ) -> anyhow::Result<bool> {
        let changed = self.conn.execute(
            "UPDATE scheduled_tasks
             SET updated_at=?4,next_run_at=?5,last_run_status='failed',last_run_queued=0,last_run_error=?6
             WHERE task_id=?1 AND enabled=1 AND updated_at=?2
               AND next_run_at=?3 AND last_run_status <> 'running'",
            params![
                id,
                expected_updated_at,
                expected_next_run_at,
                updated_at,
                next_run_at,
                error
            ],
        )?;
        Ok(changed != 0)
    }

    /// Claims an explicit manual run, even when the task is disabled. Webhook
    /// tasks are rejected by their callers before reaching this method.
    pub fn claim_manual(&self, id: &str, now: &str) -> anyhow::Result<Option<Value>> {
        let mut stmt = self.conn.prepare_cached(
            "UPDATE scheduled_tasks
             SET last_run_at=?2,last_run_status='running',last_run_error=NULL,last_run_queued=0,
                 pending_outcome_thread_id=NULL,pending_outcome_message_id=NULL,updated_at=?2
             WHERE task_id=?1 AND last_run_status <> 'running' RETURNING *",
        )?;
        let mut rows = stmt.query(params![id, now])?;
        rows.next()?
            .map(|row| Self::decode(row, self.webhook_denial.as_deref()))
            .transpose()
    }

    /// Compute the next slot from the live configuration. A schedule edited
    /// or paused during dispatch must not be replaced by the claimed snapshot.
    pub fn complete(
        &mut self,
        id: &str,
        run: Completion<'_>,
        next: impl FnOnce(&Value) -> Option<String>,
    ) -> anyhow::Result<bool> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let Some(current) = Self::read(&tx, id, self.webhook_denial.as_deref())? else {
            return Ok(false);
        };
        let disable = run
            .departed
            .is_some_and(|bound| current["threadId"] == bound);
        let next = if disable || current["enabled"] != true {
            None
        } else {
            next(&current)
        };
        let (pending_thread, pending_message) = run.pending.unzip();
        let status = if run.error.is_some() {
            "failed"
        } else {
            "succeeded"
        };
        let changed = tx.execute(
            "UPDATE scheduled_tasks
             SET updated_at=?3,next_run_at=?4,last_run_status=?5,last_run_error=?6,
                 pending_outcome_thread_id=?7,pending_outcome_message_id=?8,last_run_queued=?9,
                 run_count=run_count+1, enabled=CASE WHEN ?10 THEN 0 ELSE enabled END
             WHERE task_id=?1 AND last_run_status='running' AND last_run_at=?2",
            params![
                id,
                run.started_at,
                run.completed_at,
                next,
                status,
                run.error,
                pending_thread,
                pending_message,
                run.queued,
                disable
            ],
        )?;
        tx.commit()?;
        Ok(changed != 0)
    }

    pub fn mark_queued(
        &mut self,
        id: &str,
        message_id: &str,
        queued: bool,
    ) -> anyhow::Result<bool> {
        Ok(self.conn.execute(
            "UPDATE scheduled_tasks SET last_run_queued=?3
            WHERE task_id=?1 AND pending_outcome_message_id=?2 AND last_run_queued<>?3",
            params![id, message_id, queued],
        )? != 0)
    }

    pub fn is_pending(&self, id: &str, message_id: &str) -> anyhow::Result<bool> {
        let mut query = self.conn.prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM scheduled_tasks
             WHERE task_id=?1 AND pending_outcome_message_id=?2)",
        )?;
        Ok(query.query_row(params![id, message_id], |row| row.get(0))?)
    }

    pub fn pending_outcomes(&self) -> anyhow::Result<Vec<(String, String, String, String)>> {
        let mut stmt = self.conn.prepare(
            "SELECT task_id, last_run_at, pending_outcome_thread_id, pending_outcome_message_id
             FROM scheduled_tasks
             WHERE pending_outcome_message_id IS NOT NULL
               AND pending_outcome_thread_id IS NOT NULL
               AND last_run_at IS NOT NULL",
        )?;
        let rows = stmt
            .query_map([], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Settle exactly the dispatch we watched. Never overwrite an unrelated
    /// gate failure or clear a newer dispatch. A missing thread has no result.
    pub fn finish_outcome(
        &mut self,
        id: &str,
        started_at: &str,
        message_id: &str,
        outcome: Option<Result<(), &str>>,
        held_error: &str,
    ) -> anyhow::Result<bool> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (status, error) = match outcome {
            Some(Ok(())) => (Some("succeeded"), None),
            Some(Err(error)) => (Some("failed"), Some(error)),
            None => (None, None),
        };
        let changed = tx.execute(
            "UPDATE scheduled_tasks
             SET last_run_queued=0, pending_outcome_thread_id=NULL, pending_outcome_message_id=NULL,
                 last_run_status=CASE WHEN ?4 IS NOT NULL AND
                     (last_run_status='succeeded' OR last_run_error=?6) THEN ?4 ELSE last_run_status END,
                 last_run_error=CASE WHEN ?4 IS NOT NULL AND
                     (last_run_status='succeeded' OR last_run_error=?6) THEN ?5 ELSE last_run_error END
             WHERE task_id=?1 AND last_run_at=?2 AND pending_outcome_message_id=?3",
            params![id, started_at, message_id, status, error, held_error],
        )?;
        if changed != 0 && outcome == Some(Ok(())) {
            tx.execute(
                "DELETE FROM scheduled_tasks
                 WHERE task_id=?1 AND last_run_status='succeeded' AND last_run_at=?2
                   AND next_run_at IS NULL AND json_extract(schedule_json, '$.type')='once'
                   AND julianday(last_run_at) >= julianday(json_extract(schedule_json, '$.runAt'))",
                params![id, started_at],
            )?;
        }
        tx.commit()?;
        Ok(changed != 0)
    }

    pub fn delete(&mut self, id: &str) -> anyhow::Result<()> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "DELETE FROM scheduled_task_webhook_deliveries WHERE task_id=?1",
            [id],
        )?;
        tx.execute("DELETE FROM scheduled_tasks WHERE task_id=?1", [id])?;
        tx.commit()?;
        Ok(())
    }

    pub fn move_thread_tasks(
        &mut self,
        thread_ids: &[&str],
        project_id: &str,
    ) -> anyhow::Result<bool> {
        if thread_ids.is_empty() {
            return Ok(false);
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let updated_at = crate::auth_service::iso(crate::auth_service::now());
        let mut changed = 0;
        for thread_id in thread_ids {
            changed += tx.execute(
                "UPDATE scheduled_tasks SET project_id=?1, updated_at=?2 WHERE thread_id=?3 AND project_id<>?1",
                params![project_id, updated_at, thread_id],
            )?;
        }
        tx.commit()?;
        Ok(changed != 0)
    }
}

fn write(conn: &Connection, task: &Value) -> rusqlite::Result<()> {
    let text = |key: &str| task[key].as_str();
    let mode = text("threadMode").unwrap_or(if task["threadId"].is_null() {
        "new_thread"
    } else {
        "continue"
    });
    // The creator belongs to the first insert. An edit or a replay cannot
    // change it, even when another connection inserted the row first.
    let created_from = task
        .get("createdFrom")
        .filter(|value| value.is_object())
        .map(Value::to_string);
    conn.execute("INSERT INTO scheduled_tasks (
        task_id,title,prompt,enabled,schedule_json,project_id,thread_id,thread_mode,
        workspace_strategy_json,model_selection_json,runtime_mode,interaction_mode,created_by,creation_source,
        created_at,updated_at,next_run_at,last_run_at,last_run_status,last_run_error,run_count,gate_script,webhook_token,webhook_secret,send_mode,last_run_queued,created_from_json)
        VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,?25,?26,?27)
        ON CONFLICT(task_id) DO UPDATE SET
        title=excluded.title, prompt=excluded.prompt, enabled=excluded.enabled, schedule_json=excluded.schedule_json,
        project_id=excluded.project_id, thread_id=excluded.thread_id, thread_mode=excluded.thread_mode,
        workspace_strategy_json=excluded.workspace_strategy_json, model_selection_json=excluded.model_selection_json,
        runtime_mode=excluded.runtime_mode, interaction_mode=excluded.interaction_mode, creation_source=excluded.creation_source,
        updated_at=excluded.updated_at, next_run_at=excluded.next_run_at,
        send_mode=COALESCE(?28,scheduled_tasks.send_mode),gate_script=excluded.gate_script,webhook_token=excluded.webhook_token,webhook_secret=excluded.webhook_secret",
        params![text("id"),text("title"),text("prompt"),task["enabled"].as_bool(),task["schedule"].to_string(),
            text("projectId"),text("threadId"),mode,task["workspaceStrategy"].to_string(),task["modelSelection"].to_string(),
            text("runtimeMode"),text("interactionMode"),text("createdBy"),text("creationSource"),text("createdAt"),text("updatedAt"),
            text("nextRunAt"),text("lastRunAt"),text("lastRunStatus"),text("lastRunError"),task["runCount"].as_i64(),
            text("gateScript"),text("_webhookToken"),text("_webhookSecret"),text("sendMode").unwrap_or("queue"),task["lastRunQueued"]==true,created_from,text("sendMode")])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn task(id: &str, created: &str) -> Value {
        json!({"sendMode":"queue","id":id,"title":id,"prompt":"fixture","enabled":false,"schedule":{"type":"interval","everyMs":60000},
               "projectId":"p","threadId":null,"threadMode":"fresh_session","workspaceStrategy":{"type":"root"},
               "modelSelection":{"instanceId":"codex","model":"fixture"},"runtimeMode":"auto","interactionMode":"default",
               "createdBy":"user","creationSource":"web","createdAt":created,"updatedAt":created,
               "nextRunAt":null,"lastRunAt":null,"lastRunStatus":"never","lastRunError":null,"runCount":0})
    }

    #[test]
    fn legacy_import_keeps_sqlite_rows_and_does_not_resurrect_deleted_tasks() {
        let dir = tempfile::tempdir().unwrap();
        let older = "2026-01-01T01:00:00.000Z";
        let newer = "2026-01-02T01:00:00.000Z";
        let conn = super::super::open(dir.path()).unwrap();
        let original = task("a", older);
        write(&conn, &original).unwrap();
        let mut legacy = task("c", newer);
        legacy.as_object_mut().unwrap().remove("threadMode");
        legacy.as_object_mut().unwrap().remove("sendMode");
        legacy["threadId"] = json!("bound");
        let path = dir.path().join("scheduled-tasks.json");
        std::fs::write(
            &path,
            serde_json::to_vec(&[task("a", newer), legacy, task("b", newer)]).unwrap(),
        )
        .unwrap();
        let mut db = Database::open(dir.path(), None).unwrap();
        assert_eq!(db.get("a").unwrap().unwrap(), original);
        assert_eq!(db.get("c").unwrap().unwrap()["sendMode"], "queue");
        assert_eq!(db.get("c").unwrap().unwrap()["threadMode"], "continue");
        assert_eq!(
            db.list()
                .unwrap()
                .iter()
                .map(|t| t["id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["b", "c", "a"]
        );
        db.delete("c").unwrap();
        drop(db);
        assert!(Database::open(dir.path(), None)
            .unwrap()
            .get("c")
            .unwrap()
            .is_none());
        assert!(dir.path().join("scheduled-tasks.imported.json").exists());
    }

    #[test]
    fn due_claim_and_completion_are_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let _ = super::super::open(dir.path()).unwrap();
        let mut db = Database::open(dir.path(), None).unwrap();
        let mut task = task("due", "2026-01-01T00:00:00.000Z");
        task["enabled"] = json!(true);
        task["nextRunAt"] = json!("2026-01-01T00:01:00.000Z");
        db.save(&task).unwrap();
        let claimed = db
            .claim_due("due", "2026-01-01T00:02:00.000Z")
            .unwrap()
            .unwrap();
        assert_eq!(claimed["lastRunStatus"], "running");
        assert!(db
            .claim_due("due", "2026-01-01T00:02:00.000Z")
            .unwrap()
            .is_none());
        assert!(db
            .complete(
                "due",
                Completion {
                    started_at: "2026-01-01T00:02:00.000Z",
                    completed_at: "2026-01-01T00:02:01.000Z",
                    error: None,
                    pending: None,
                    queued: false,
                    departed: None,
                },
                |_| Some("2026-01-01T00:03:01.000Z".into()),
            )
            .unwrap());
        let stored = db.get("due").unwrap().unwrap();
        assert_eq!(stored["lastRunStatus"], "succeeded");
        assert_eq!(stored["runCount"], 1);
        assert_eq!(stored["nextRunAt"], "2026-01-01T00:03:01.000Z");
    }

    #[test]
    fn editing_a_task_cannot_rewind_its_run_or_resurrect_a_deleted_row() {
        let dir = tempfile::tempdir().unwrap();
        let _ = super::super::open(dir.path()).unwrap();
        let mut worker = Database::open(dir.path(), None).unwrap();
        let mut editor = Database::open(dir.path(), None).unwrap();
        let due = "2026-01-01T00:00:00.000Z";
        let next = "2026-01-01T00:01:00.000Z";
        let mut stale = task("editable", due);
        stale["enabled"] = json!(true);
        stale["nextRunAt"] = json!(due);
        worker.save(&stale).unwrap();
        worker.claim_manual("editable", due).unwrap().unwrap();
        let run = Completion {
            started_at: due,
            completed_at: "2026-01-01T00:00:02.000Z",
            error: None,
            pending: Some(("thread", "message")),
            queued: true,
            departed: None,
        };
        assert!(worker
            .complete("editable", run, |_| Some(next.into()))
            .unwrap());
        stale["title"] = json!("Edited title");
        let saved = editor.save_definition(&stale, true).unwrap().unwrap();
        assert_eq!(saved["title"], "Edited title");
        assert_eq!(saved["nextRunAt"], next);
        assert_eq!(saved["runCount"], 1);
        assert_eq!(saved["lastRunStatus"], "succeeded");
        assert_eq!(saved["lastRunInProgress"], true);
        assert_eq!(saved["lastRunQueued"], true);
        worker.delete("editable").unwrap();
        assert!(editor.save_definition(&stale, true).unwrap().is_none());
        assert!(worker.get("editable").unwrap().is_none());
    }

    #[test]
    fn completion_observes_a_pause_schedule_edit_or_rebinding_during_dispatch() {
        let dir = tempfile::tempdir().unwrap();
        let _ = super::super::open(dir.path()).unwrap();
        let mut worker = Database::open(dir.path(), None).unwrap();
        let mut editor = Database::open(dir.path(), None).unwrap();
        let due = "2026-01-01T00:00:00.000Z";
        let next = "2026-01-01T00:04:00.000Z";
        for (id, enabled, destination, should_run) in [
            ("paused", false, "original", false),
            ("moved", true, "original", false),
            ("rebound", true, "replacement", true),
        ] {
            let mut initial = task(id, due);
            initial["enabled"] = json!(true);
            initial["nextRunAt"] = json!(due);
            worker.save(&initial).unwrap();
            let claimed = worker.claim_manual(id, due).unwrap().unwrap();
            let mut edit = claimed.clone();
            edit["threadId"] = json!(destination);
            edit["enabled"] = json!(enabled);
            edit["schedule"]["everyMs"] = json!(240_000);
            edit["nextRunAt"] = if enabled { json!(next) } else { Value::Null };
            editor.save_definition(&edit, true).unwrap().unwrap();
            worker.bind_first_thread(&claimed, "late-creation").unwrap();
            let run = Completion {
                started_at: due,
                completed_at: "2026-01-01T00:00:02.000Z",
                error: Some("thread unavailable"),
                pending: None,
                queued: false,
                departed: enabled.then_some("original"),
            };
            assert!(worker
                .complete(id, run, |current| {
                    assert!(should_run);
                    assert_eq!(current["schedule"]["everyMs"], 240_000);
                    current["nextRunAt"].as_str().map(str::to_owned)
                })
                .unwrap());
            let saved = editor.get(id).unwrap().unwrap();
            assert_eq!(saved["threadId"], destination);
            assert_eq!(saved["enabled"], should_run);
            assert_eq!(saved["nextRunAt"].as_str(), should_run.then_some(next));
            assert_eq!(saved["runCount"], 1);
            assert_eq!(saved["lastRunStatus"], "failed");
        }
    }

    #[test]
    fn claim_matches_the_actual_occurrence_even_when_an_edit_shares_the_timestamp() {
        let dir = tempfile::tempdir().unwrap();
        let _ = super::super::open(dir.path()).unwrap();
        let mut db = Database::open(dir.path(), None).unwrap();
        let now = "2026-01-01T00:02:00.000Z";
        let updated = "2026-01-01T00:00:00.000Z";
        let slot = "2026-01-01T09:01:00.000+09:00";
        let mut saved = task("once", updated);
        saved["enabled"] = json!(true);
        saved["schedule"] = json!({"type":"once","runAt":slot});
        saved["nextRunAt"] = json!(slot);
        db.save(&saved).unwrap();
        assert!(db.due_ids(updated).unwrap().is_empty());
        assert_eq!(db.due_ids(now).unwrap(), ["once"]);
        assert!(db
            .claim_due_unchanged("once", now, updated, updated)
            .unwrap()
            .is_none());
        let claimed = db
            .claim_due_unchanged("once", now, updated, slot)
            .unwrap()
            .unwrap();
        assert_eq!(claimed["lastRunStatus"], "running");
        assert!(db.due_ids(now).unwrap().is_empty());
    }

    #[test]
    fn gate_skip_preserves_prior_status_and_post_gate_edit_blocks_claim() {
        let dir = tempfile::tempdir().unwrap();
        let _ = super::super::open(dir.path()).unwrap();
        let mut db = Database::open(dir.path(), None).unwrap();
        let mut gated = task("gated", "2026-01-01T00:00:00.000Z");
        gated["enabled"] = json!(true);
        gated["nextRunAt"] = json!("2026-01-01T00:01:00.000Z");
        gated["lastRunAt"] = json!("2026-01-01T00:00:30.000Z");
        gated["lastRunStatus"] = json!("failed");
        gated["lastRunError"] = json!("prior failure");
        db.save(&gated).unwrap();

        assert!(db
            .skip_gate(
                "gated",
                "2026-01-01T00:00:00.000Z",
                "2026-01-01T00:01:00.000Z",
                "2026-01-01T00:01:05.000Z",
                Some("2026-01-01T00:02:05.000Z"),
            )
            .unwrap());
        let after_skip = db.get("gated").unwrap().unwrap();
        assert_eq!(after_skip["lastRunAt"], "2026-01-01T00:00:30.000Z");
        assert_eq!(after_skip["lastRunStatus"], "failed");
        assert_eq!(after_skip["lastRunError"], "prior failure");
        assert_eq!(after_skip["nextRunAt"], "2026-01-01T00:02:05.000Z");

        // Concurrent edit changes updatedAt -> claim_due_unchanged aborts cleanly.
        assert!(db
            .claim_due_unchanged(
                "gated",
                "2026-01-01T00:03:00.000Z",
                "2026-01-01T00:00:00.000Z",
                "2026-01-01T00:02:05.000Z",
            )
            .unwrap()
            .is_none());
        // Gate error records failed status and error message.
        assert!(db
            .fail_gate(
                "gated",
                "2026-01-01T00:01:05.000Z",
                "2026-01-01T00:02:05.000Z",
                "2026-01-01T00:02:10.000Z",
                Some("2026-01-01T00:03:10.000Z"),
                "Gate script timed out after 60 seconds.",
            )
            .unwrap());
        let after_fail = db.get("gated").unwrap().unwrap();
        assert_eq!(after_fail["lastRunStatus"], "failed");
        assert_eq!(
            after_fail["lastRunError"],
            "Gate script timed out after 60 seconds."
        );

        // Pending outcome identifiers and lastRunAt survive skip_gate and held fail_gate,
        // and held warnings clear on completion or yield to actual run failures.
        let mut tracked = task("tracked", "2026-01-01T00:00:00.000Z");
        tracked["enabled"] = json!(true);
        tracked["nextRunAt"] = json!("2026-01-01T00:01:00.000Z");
        db.save(&tracked).unwrap();
        let _ = db
            .claim_due("tracked", "2026-01-01T00:01:00.000Z")
            .unwrap()
            .unwrap();
        assert!(db
            .complete(
                "tracked",
                Completion {
                    started_at: "2026-01-01T00:01:00.000Z",
                    completed_at: "2026-01-01T00:01:01.000Z",
                    error: None,
                    pending: Some(("thread:t1", "message:m1")),
                    queued: true,
                    departed: None,
                },
                |_| Some("2026-01-01T00:02:01.000Z".into()),
            )
            .unwrap());
        assert_eq!(
            db.get("tracked").unwrap().unwrap()["lastRunInProgress"],
            true
        );
        assert!(!db.mark_queued("tracked", "older", false).unwrap());
        assert_eq!(db.get("tracked").unwrap().unwrap()["lastRunQueued"], true);
        assert!(db.mark_queued("tracked", "message:m1", false).unwrap());
        assert!(db
            .get("tracked")
            .unwrap()
            .unwrap()
            .get("lastRunQueued")
            .is_none());
        let held_msg = "A previous occurrence is held in the thread queue. Resume or remove it to run this task again.";
        assert!(db
            .fail_gate(
                "tracked",
                "2026-01-01T00:01:01.000Z",
                "2026-01-01T00:02:01.000Z",
                "2026-01-01T00:02:05.000Z",
                Some("2026-01-01T00:03:05.000Z"),
                held_msg,
            )
            .unwrap());
        assert_eq!(
            db.pending_outcomes().unwrap(),
            vec![(
                "tracked".into(),
                "2026-01-01T00:01:00.000Z".into(),
                "thread:t1".into(),
                "message:m1".into()
            )]
        );
        assert_eq!(
            db.get("tracked").unwrap().unwrap()["lastRunAt"],
            "2026-01-01T00:01:00.000Z"
        );
        assert!(db
            .finish_outcome(
                "tracked",
                "2026-01-01T00:01:00.000Z",
                "message:m1",
                Some(Ok(())),
                held_msg
            )
            .unwrap());
        let cleared = db.get("tracked").unwrap().unwrap();
        assert_eq!(cleared["lastRunStatus"], "succeeded");
        assert!(cleared["lastRunError"].is_null());

        assert!(cleared.get("lastRunInProgress").is_none());
        // Held warning is also replaceable by a real failure. A stale
        // observer from the previous dispatch must have no effect.
        let second = "2026-01-01T00:03:05.000Z";
        db.claim_manual("tracked", second).unwrap().unwrap();
        let run = Completion {
            started_at: second,
            completed_at: second,
            error: None,
            pending: Some(("thread:t1", "message:m2")),
            queued: true,
            departed: None,
        };
        db.complete("tracked", run, |_| Some("2026-01-01T00:04:05.000Z".into()))
            .unwrap();
        assert!(!db
            .finish_outcome("tracked", second, "message:m1", Some(Ok(())), held_msg)
            .unwrap());
        assert!(db.is_pending("tracked", "message:m2").unwrap());
        assert!(db
            .fail_gate(
                "tracked",
                second,
                "2026-01-01T00:04:05.000Z",
                "2026-01-01T00:04:10.000Z",
                Some("2026-01-01T00:05:05.000Z"),
                held_msg,
            )
            .unwrap());
        assert!(db
            .finish_outcome(
                "tracked",
                second,
                "message:m2",
                Some(Err("The run failed.")),
                held_msg
            )
            .unwrap());
        assert!(!db.is_pending("tracked", "message:m2").unwrap());
        let failed = db.get("tracked").unwrap().unwrap();
        assert_eq!(failed["lastRunStatus"], "failed");
        assert_eq!(failed["lastRunError"], "The run failed.");
    }
}

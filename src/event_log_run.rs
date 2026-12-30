//! A sequence alone cannot distinguish a restored database from the history
//! it replaced. Persist the start of each run before its first write. An old
//! cursor is valid only through the next recorded start, inclusive.
use serde_json::{json, Value};
use std::collections::HashMap;

pub(crate) struct EventLogRun {
    pub id: String,
    prior_ends: HashMap<String, u64>,
}

impl Default for EventLogRun {
    fn default() -> Self {
        Self {
            id: hex::encode(crate::platform::random_bytes::<8>()),
            prior_ends: HashMap::new(),
        }
    }
}

impl EventLogRun {
    #[cfg(feature = "native")]
    pub fn start(db: &mut rusqlite::Connection) -> rusqlite::Result<Self> {
        const RETAINED: usize = 1_000;
        let tx = db.transaction()?;
        let mut run = Self::default();
        tx.execute(
            "INSERT INTO orchestration_v2_projection_metadata
             (projection_name, schema_version, last_sequence, updated_at)
             SELECT 'event-log-run:' || ?1, 1, COALESCE(MAX(sequence), 0), ?2 FROM orchestration_events",
            rusqlite::params![&run.id, crate::auth_service::iso(crate::platform::now_ms())],
        )?;
        let entries = tx
            .prepare(
                "SELECT substr(projection_name, length('event-log-run:') + 1), last_sequence
             FROM orchestration_v2_projection_metadata
             WHERE projection_name GLOB 'event-log-run:*' ORDER BY rowid DESC LIMIT ?1",
            )?
            .query_map([RETAINED as i64], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?.max(0) as u64))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for pair in entries.windows(2) {
            run.prior_ends.insert(pair[1].0.clone(), pair[0].1);
        }
        if entries.len() == RETAINED {
            tx.execute(
                "DELETE FROM orchestration_v2_projection_metadata
                        WHERE projection_name GLOB 'event-log-run:*' AND rowid <
                        (SELECT rowid FROM orchestration_v2_projection_metadata
                         WHERE projection_name = 'event-log-run:' || ?1)",
                [&entries[RETAINED - 1].0],
            )?;
        }
        tx.commit()?;
        Ok(run)
    }

    pub fn holds(&self, id: Option<&str>, sequence: u64) -> bool {
        // Clients before the run-id extension send a sequence only.
        id.is_none_or(|id| {
            id == self.id || self.prior_ends.get(id).is_some_and(|&end| sequence <= end)
        })
    }

    pub fn marker(&self, params: &Value) -> Value {
        let mut marker = json!({"kind":"synchronized"});
        if params["eventLogId"] != self.id {
            marker["eventLogId"] = json!(self.id);
        }
        marker
    }
}

#[cfg(all(test, feature = "native"))]
mod tests {
    use super::*;

    #[test]
    fn a_restored_database_never_replays_the_replaced_tail() {
        let mut db = rusqlite::Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE orchestration_events(sequence INTEGER PRIMARY KEY);
            CREATE TABLE orchestration_v2_projection_metadata(projection_name TEXT PRIMARY KEY,
                schema_version INTEGER, last_sequence INTEGER, updated_at TEXT);
            INSERT INTO orchestration_v2_projection_metadata VALUES ('thread-projections',1,7,'');
            INSERT INTO orchestration_events VALUES (7);",
        )
        .unwrap();
        let a = EventLogRun::start(&mut db).unwrap();
        db.execute("INSERT INTO orchestration_events VALUES (12)", [])
            .unwrap();
        let b = EventLogRun::start(&mut db).unwrap();
        assert_eq!(b.id.len(), 16);
        assert_ne!(a.id, b.id);
        assert!(b.holds(Some(&a.id), 12));
        assert!(!b.holds(Some(&a.id), 13));
        assert!(b.holds(Some(&b.id), 13));
        assert!(b.holds(None, 13));
        assert!(!b.holds(Some("unknown"), 0));
        assert_eq!(
            b.marker(&json!({"eventLogId":b.id})),
            json!({"kind":"synchronized"})
        );
        assert_eq!(b.marker(&json!({"eventLogId":a.id}))["eventLogId"], b.id);
        db.execute_batch(
            "DELETE FROM orchestration_events WHERE sequence > 7;
            DELETE FROM orchestration_v2_projection_metadata WHERE last_sequence > 7;",
        )
        .unwrap();
        let c = EventLogRun::start(&mut db).unwrap();
        assert!(!c.holds(Some(&b.id), 7));
        assert!(c.holds(Some(&a.id), 7));
        assert!(!c.holds(Some(&a.id), 8));
        db.execute_batch(
            "WITH RECURSIVE start(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM start WHERE n<1000)
            INSERT INTO orchestration_v2_projection_metadata
            SELECT 'event-log-run:' || n, 1, 7, '' FROM start;",
        )
        .unwrap();
        let d = EventLogRun::start(&mut db).unwrap();
        assert_eq!(d.prior_ends.len(), 999);
        assert!(!d.holds(Some(&c.id), 7));
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM orchestration_v2_projection_metadata",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            1001
        );
    }
}

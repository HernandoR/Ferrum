//! In-memory review-guide runs, as the reference's
//! `PullRequestReviewGuideService` keeps them: one `PullRequestReviewGuideRun`
//! per pull request in its server, with a claim token so a slow run cannot
//! replace a newer claim or write its guide after being superseded.
//!
//! Keep one [`Runs`] per `AppState`. Callers orchestrate detail reads,
//! checkout, generation and decoding; this module claims ownership, exposes
//! the wire `run` snapshots, persists a validated guide for the current owner,
//! and records failures.

use crate::repository_key::Key;
use rusqlite::{params, Connection, OpenFlags};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Mutex, MutexGuard};

const WRITE_FAILED: &str = "The review guide could not be written.";

type RunKey = (String, String, u64);

/// The opaque claim a started run owns. A run's result is applied only while
/// its token still matches the registry entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ClaimToken(u64);

/// What a claim did: either a run for the same head is still running, or this
/// caller owns a new run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Claim {
    AlreadyRunning { run: Value },
    Started { token: ClaimToken, run: Value },
}

/// The result of finishing a running claim with a validated guide.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Completion {
    Stored,
    Superseded,
    Failed { detail: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Run {
    Running {
        head_sha: String,
        started_at: String,
    },
    Failed {
        head_sha: String,
        failed_at: String,
        detail: String,
    },
}

impl Run {
    fn wire(&self) -> Value {
        match self {
            Run::Running {
                head_sha,
                started_at,
            } => json!({
                "_tag": "Running",
                "headSha": head_sha,
                "startedAt": started_at,
            }),
            Run::Failed {
                head_sha,
                failed_at,
                detail,
            } => json!({
                "_tag": "Failed",
                "headSha": head_sha,
                "failedAt": failed_at,
                "detail": detail,
            }),
        }
    }
}

#[derive(Debug)]
struct Entry {
    token: ClaimToken,
    run: Run,
}

#[derive(Debug, Default)]
struct Inner {
    entries: HashMap<RunKey, Entry>,
    next_token: u64,
}

/// The review-guide run registry for one `AppState`, as the reference's
/// `PullRequestReviewGuideService` keeps `runs`.
#[derive(Debug, Default)]
pub(crate) struct Runs {
    inner: Mutex<Inner>,
}

fn run_key(key: &Key) -> RunKey {
    (key.host.clone(), key.repository.clone(), key.number)
}

fn now_iso() -> String {
    crate::auth_service::iso(crate::auth_service::now())
}

fn failure_detail(detail: &str) -> String {
    let trimmed = crate::settings::schema::trim(detail);
    if trimmed.is_empty() {
        WRITE_FAILED.to_owned()
    } else {
        trimmed.to_owned()
    }
}

impl Runs {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Claims the pull request's run for `head_sha`, as the reference's
    /// `generate` does. A running run for the same head is returned as it is;
    /// a different head or a failed run is superseded by a fresh running
    /// snapshot.
    pub(crate) fn claim(&self, key: &Key, head_sha: &str) -> Claim {
        let mut inner = self.lock();
        let map_key = run_key(key);
        if let Some(entry) = inner.entries.get(&map_key) {
            if let Run::Running {
                head_sha: running, ..
            } = &entry.run
            {
                if running == head_sha {
                    return Claim::AlreadyRunning {
                        run: entry.run.wire(),
                    };
                }
            }
        }
        let token = ClaimToken(inner.next_token);
        inner.next_token = inner.next_token.wrapping_add(1);
        let run = Run::Running {
            head_sha: head_sha.to_owned(),
            started_at: now_iso(),
        };
        let snapshot = run.wire();
        inner.entries.insert(map_key, Entry { token, run });
        Claim::Started {
            token,
            run: snapshot,
        }
    }

    /// The pull request's current run snapshot, for
    /// `PullRequestReviewGuideResult.run`.
    pub(crate) fn run(&self, key: &Key) -> Option<Value> {
        let inner = self.lock();
        inner
            .entries
            .get(&run_key(key))
            .map(|entry| entry.run.wire())
    }

    /// Persists `validated_guide` for `key` when `token` is still the current
    /// running claim, then clears the run. A stale token writes nothing.
    ///
    /// The database write transaction is opened and its write lock taken before
    /// the registry lock, so waiting on SQLite's busy timeout never blocks the
    /// registry. Once the write lock is held the claim is checked again under
    /// the registry lock, and the upsert commits atomically before a newer
    /// claim can supersede this owner. A failed write leaves a failed run for
    /// the current owner.
    pub(crate) fn complete(
        &self,
        key: &Key,
        token: ClaimToken,
        database: &Path,
        validated_guide: &Value,
    ) -> Completion {
        let connection = match begin_write(database) {
            Ok(connection) => connection,
            Err(_) => return self.fail_current_write(key, token),
        };
        let guide_json = validated_guide.to_string();
        let mut inner = self.lock();
        let map_key = run_key(key);
        let head_sha = match inner.entries.get(&map_key) {
            Some(entry) if entry.token == token => match &entry.run {
                Run::Running { head_sha, .. } => head_sha.clone(),
                Run::Failed { .. } => {
                    let _ = connection.execute_batch("ROLLBACK");
                    return Completion::Superseded;
                }
            },
            _ => {
                let _ = connection.execute_batch("ROLLBACK");
                return Completion::Superseded;
            }
        };
        let result = write_guide(&connection, key, &guide_json)
            .and_then(|()| connection.execute_batch("COMMIT"));
        match result {
            Ok(()) => {
                inner.entries.remove(&map_key);
                Completion::Stored
            }
            Err(_) => {
                let _ = connection.execute_batch("ROLLBACK");
                let detail = WRITE_FAILED.to_owned();
                let run = Run::Failed {
                    head_sha,
                    failed_at: now_iso(),
                    detail: detail.clone(),
                };
                inner.entries.insert(map_key, Entry { token, run });
                Completion::Failed { detail }
            }
        }
    }

    fn fail_current_write(&self, key: &Key, token: ClaimToken) -> Completion {
        let mut inner = self.lock();
        let map_key = run_key(key);
        let head_sha = match inner.entries.get(&map_key) {
            Some(entry) if entry.token == token => match &entry.run {
                Run::Running { head_sha, .. } => head_sha.clone(),
                Run::Failed { .. } => return Completion::Superseded,
            },
            _ => return Completion::Superseded,
        };
        let detail = WRITE_FAILED.to_owned();
        let run = Run::Failed {
            head_sha,
            failed_at: now_iso(),
            detail: detail.clone(),
        };
        inner.entries.insert(map_key, Entry { token, run });
        Completion::Failed { detail }
    }

    /// Records a failed run for the current owner. `detail` is trimmed, and an
    /// empty one uses the write-failure fallback. A stale token changes
    /// nothing.
    pub(crate) fn fail(&self, key: &Key, token: ClaimToken, detail: &str) -> bool {
        let mut inner = self.lock();
        let map_key = run_key(key);
        let head_sha = match inner.entries.get(&map_key) {
            Some(entry) if entry.token == token => match &entry.run {
                Run::Running { head_sha, .. } => head_sha.clone(),
                Run::Failed { .. } => return false,
            },
            _ => return false,
        };
        let run = Run::Failed {
            head_sha,
            failed_at: now_iso(),
            detail: failure_detail(detail),
        };
        inner.entries.insert(map_key, Entry { token, run });
        true
    }

    /// Clears the run when `token` still owns it, for interrupted or cancelled
    /// work; unlike [`Self::fail`], no failed run is left behind.
    pub(crate) fn cancel(&self, key: &Key, token: ClaimToken) -> bool {
        let mut inner = self.lock();
        let map_key = run_key(key);
        let owned = inner
            .entries
            .get(&map_key)
            .is_some_and(|entry| entry.token == token && matches!(&entry.run, Run::Running { .. }));
        if owned {
            inner.entries.remove(&map_key);
        }
        owned
    }
}

/// Opens the write connection and takes SQLite's write lock before the run
/// registry lock. Waiting on another writer's busy timeout happens here, off
/// the registry.
fn begin_write(database: &Path) -> rusqlite::Result<Connection> {
    let connection = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    crate::statev2::configure(&connection, false)?;
    connection.execute_batch("BEGIN IMMEDIATE")?;
    Ok(connection)
}

/// `PullRequestReviewGuideRepository.put`: replaces the guide for the key in
/// the shared database's table, inside the open write transaction.
fn write_guide(connection: &Connection, key: &Key, guide_json: &str) -> rusqlite::Result<()> {
    connection.execute(
        "INSERT INTO pull_request_review_guides (host, repository, number, guide_json)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT (host, repository, number) DO UPDATE SET guide_json = excluded.guide_json",
        params![key.host, key.repository, key.number as i64, guide_json],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repository_key::Key;
    use rusqlite::OptionalExtension;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;

    const HEAD_A: &str = "0123456789abcdef0123456789abcdef01234567";
    const HEAD_B: &str = "0123456789abcdef0123456789abcdef01234568";
    const HEAD_C: &str = "0123456789abcdef0123456789abcdef01234569";

    fn repo_key(host: &str, repository: &str, number: u64) -> Key {
        Key {
            host: host.to_owned(),
            repository: repository.to_owned(),
            number,
        }
    }

    fn database() -> (tempfile::TempDir, PathBuf) {
        let home = tempfile::tempdir().unwrap();
        drop(crate::statev2::open(home.path()).unwrap());
        let database = home.path().join(crate::statev2::FILE_NAME);
        (home, database)
    }

    fn with_clock<R>(ms: i64, f: impl FnOnce() -> R) -> R {
        let platform = crate::platform::Platform {
            clock: Arc::new(crate::platform::ManualClock::at(ms)),
            random: Arc::new(crate::platform::SystemRandom),
        };
        crate::platform::scoped(platform, f)
    }

    fn started(claim: Claim) -> (ClaimToken, Value) {
        match claim {
            Claim::Started { token, run } => (token, run),
            other => panic!("expected a started claim, got {other:?}"),
        }
    }

    fn guide(head_sha: &str, title: &str) -> Value {
        json!({
            "headSha": head_sha,
            "generatedAt": "2026-01-01T00:00:00.000Z",
            "modelSelection": {"instanceId":"codex","model":"gpt-6-luna"},
            "stops": [{
                "title": title,
                "summary": "The parser reads one token ahead.",
                "attention": {"kind":"risk","note":"Buffered input can outlive the stream."},
                "excerpts": [{"path":"src/parser.rs","side":"new","start":12,"end":18,"caption":"The lookahead."}],
                "files": [{"path":"src/parser.rs","note":"Start here."}],
                "notes": [{"path":"src/parser.rs","line":14,"title":"Why lookahead","body":"Callers already need the next token."}],
                "questions": ["Does the lookahead drain on drop?"]
            }]
        })
    }

    fn stored(database: &Path, key: &Key) -> Option<String> {
        Connection::open(database)
            .unwrap()
            .query_row(
                "SELECT guide_json FROM pull_request_review_guides
                 WHERE host = ?1 AND repository = ?2 AND number = ?3",
                params![key.host, key.repository, key.number as i64],
                |row| row.get(0),
            )
            .optional()
            .unwrap()
    }

    #[test]
    fn claims_dedupe_the_same_head_and_supersede_another_head() {
        let runs = Runs::default();
        let key = repo_key("github.com", "acme/app", 7);
        let other = repo_key("github.com", "acme/app", 8);
        let started_at = 1_700_000_000_123;
        assert_eq!(runs.run(&key), None);
        let (token, run) = started(with_clock(started_at, || runs.claim(&key, HEAD_A)));
        assert_eq!(
            run,
            json!({
                "_tag":"Running",
                "headSha":HEAD_A,
                "startedAt":"2023-11-14T22:13:20.123Z"
            })
        );
        assert_eq!(runs.run(&key), Some(run.clone()));

        // The same head running does not start another run.
        let duplicate = with_clock(started_at + 1_000, || runs.claim(&key, HEAD_A));
        assert_eq!(duplicate, Claim::AlreadyRunning { run });

        // Another key keeps its own run.
        let (other_token, other_run) =
            started(with_clock(started_at, || runs.claim(&other, HEAD_A)));
        assert_ne!(token, other_token);
        assert_eq!(runs.run(&other), Some(other_run));

        // A newer head supersedes the old run and invalidates its token.
        let (new_token, new_run) =
            started(with_clock(started_at + 2_000, || runs.claim(&key, HEAD_B)));
        assert_ne!(token, new_token);
        assert_eq!(
            new_run,
            json!({
                "_tag":"Running",
                "headSha":HEAD_B,
                "startedAt":"2023-11-14T22:13:22.123Z"
            })
        );
        assert_eq!(runs.run(&key), Some(new_run));
    }

    #[test]
    fn complete_persists_only_for_the_current_owner_and_clears_the_run() {
        let (_home, database) = database();
        let runs = Runs::default();
        let key = repo_key("github.com", "acme/app", 7);
        let guide_a = guide(HEAD_A, "Read the parser");
        let guide_b = guide(HEAD_B, "Check the new head");
        let token = started(with_clock(1_700_000_000_123, || runs.claim(&key, HEAD_A))).0;
        assert_eq!(
            runs.complete(&key, token, &database, &guide_a),
            Completion::Stored
        );
        assert_eq!(stored(&database, &key), Some(guide_a.to_string()));
        assert_eq!(runs.run(&key), None);

        // The finished claim cannot write again.
        assert_eq!(
            runs.complete(&key, token, &database, &guide_b),
            Completion::Superseded
        );
        assert_eq!(stored(&database, &key), Some(guide_a.to_string()));

        let stale_token = started(with_clock(1_700_000_001_123, || runs.claim(&key, HEAD_B))).0;
        let current_token = started(with_clock(1_700_000_002_123, || runs.claim(&key, HEAD_C))).0;
        assert_eq!(
            runs.complete(&key, stale_token, &database, &guide_b),
            Completion::Superseded
        );
        assert_eq!(stored(&database, &key), Some(guide_a.to_string()));
        assert_eq!(
            runs.run(&key),
            Some(json!({
                "_tag":"Running",
                "headSha":HEAD_C,
                "startedAt":"2023-11-14T22:13:22.123Z"
            }))
        );

        assert_eq!(
            runs.complete(&key, current_token, &database, &guide_b),
            Completion::Stored
        );
        assert_eq!(stored(&database, &key), Some(guide_b.to_string()));
        assert_eq!(runs.run(&key), None);
    }

    #[test]
    fn failure_and_cancellation_only_touch_the_current_owner() {
        let (_home, database) = database();
        let runs = Runs::default();
        let key = repo_key("github.com", "acme/app", 7);
        let token = started(with_clock(1_700_000_000_123, || runs.claim(&key, HEAD_A))).0;
        assert!(with_clock(1_700_000_001_123, || runs.fail(
            &key,
            token,
            "  The provider refused.  "
        )));
        assert_eq!(
            runs.run(&key),
            Some(json!({
                "_tag":"Failed",
                "headSha":HEAD_A,
                "failedAt":"2023-11-14T22:13:21.123Z",
                "detail":"The provider refused."
            }))
        );
        assert_eq!(
            runs.complete(&key, token, &database, &guide(HEAD_A, "late")),
            Completion::Superseded
        );
        assert_eq!(stored(&database, &key), None);
        assert!(!with_clock(1_700_000_002_123, || runs.fail(&key, token, "again")));
        assert!(!runs.cancel(&key, token));

        // A new head replaces the failed snapshot; the old token is stale.
        let current = started(with_clock(1_700_000_003_123, || runs.claim(&key, HEAD_B))).0;
        assert!(!with_clock(1_700_000_004_123, || runs.fail(&key, token, "stale")));
        assert!(!runs.cancel(&key, token));
        assert_eq!(
            runs.run(&key),
            Some(json!({
                "_tag":"Running",
                "headSha":HEAD_B,
                "startedAt":"2023-11-14T22:13:23.123Z"
            }))
        );

        // Cancellation clears the current run without leaving a failure.
        assert!(runs.cancel(&key, current));
        assert_eq!(runs.run(&key), None);

        // A blank failure detail uses the write-failure fallback.
        let blank = started(with_clock(1_700_000_005_123, || runs.claim(&key, HEAD_C))).0;
        assert!(with_clock(1_700_000_006_123, || runs.fail(&key, blank, "   ")));
        assert_eq!(
            runs.run(&key),
            Some(json!({
                "_tag":"Failed",
                "headSha":HEAD_C,
                "failedAt":"2023-11-14T22:13:26.123Z",
                "detail":WRITE_FAILED
            }))
        );
    }

    #[test]
    fn complete_takes_the_database_lock_before_the_registry_lock() {
        let (_home, database) = database();
        let runs = Arc::new(Runs::default());
        let key = repo_key("github.com", "acme/app", 7);
        let token = started(with_clock(1_700_000_000_123, || runs.claim(&key, HEAD_A))).0;
        let blocker = Connection::open(&database).unwrap();
        crate::statev2::configure(&blocker, false).unwrap();
        blocker.execute_batch("BEGIN IMMEDIATE").unwrap();

        let complete_runs = Arc::clone(&runs);
        let complete_db = database.clone();
        let complete_key = key.clone();
        let guide_value = guide(HEAD_A, "Read");
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let complete = std::thread::spawn(move || {
            started_tx.send(()).unwrap();
            complete_runs.complete(&complete_key, token, &complete_db, &guide_value)
        });
        started_rx.recv().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(100));

        // The registry stays free while complete waits on SQLite's write lock.
        let (claim_tx, claim_rx) = std::sync::mpsc::channel();
        let claim_runs = Arc::clone(&runs);
        let claim_key = key.clone();
        let claim = std::thread::spawn(move || {
            let claimed = claim_runs.claim(&claim_key, HEAD_B);
            let _ = claim_tx.send(claimed);
        });
        let claimed = claim_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("the registry was blocked on SQLite's busy timeout");
        assert!(matches!(claimed, Claim::Started { .. }));

        blocker.execute_batch("ROLLBACK").unwrap();
        assert_eq!(complete.join().unwrap(), Completion::Superseded);
        claim.join().unwrap();
        assert_eq!(stored(&database, &key), None);
    }

    #[test]
    fn a_write_failure_leaves_a_failed_run_for_the_current_owner() {
        let root = tempfile::tempdir().unwrap();
        let missing = root.path().join("missing").join(crate::statev2::FILE_NAME);
        let runs = Runs::default();
        let key = repo_key("github.com", "acme/app", 7);
        let token = started(with_clock(1_700_000_000_123, || runs.claim(&key, HEAD_A))).0;
        let completion = with_clock(1_700_000_001_123, || {
            runs.complete(&key, token, &missing, &guide(HEAD_A, "Read"))
        });
        assert_eq!(
            completion,
            Completion::Failed {
                detail: WRITE_FAILED.to_owned()
            }
        );
        assert_eq!(
            runs.run(&key),
            Some(json!({
                "_tag":"Failed",
                "headSha":HEAD_A,
                "failedAt":"2023-11-14T22:13:21.123Z",
                "detail":WRITE_FAILED
            }))
        );
        assert_eq!(
            runs.complete(&key, token, &missing, &guide(HEAD_A, "Read")),
            Completion::Superseded
        );
        let (next_token, next_run) =
            started(with_clock(1_700_000_002_123, || runs.claim(&key, HEAD_A)));
        assert_ne!(next_token, token);
        assert_eq!(
            next_run,
            json!({
                "_tag":"Running",
                "headSha":HEAD_A,
                "startedAt":"2023-11-14T22:13:22.123Z"
            })
        );
    }
}

//! Keeps the snapshot on a thread's linked pull requests current.
//!
//! A link reads its pull request when it is made. After that, its snapshot is reread:
//!
//! - when a pull request's detail is read, for every link in each thread that links it;
//! - every [`period`] the background-activity settings choose, for every link in every
//!   unarchived thread.
//!
//! Merged pull requests are not reread; they cannot change. A pull request is read from its host
//! at most once per [`FRESH_FOR`]: a reread inside that window takes the answer already read, and
//! two rereads of one pull request at the same time share one read. Every read runs in the
//! background budget of [`crate::github_rate`]; a read the budget refuses leaves the link as it
//! is until the next trigger.

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

use serde_json::{json, Map, Value};

/// How long one read of a pull request is reused instead of asking the host again.
const FRESH_FOR: Duration = Duration::from_secs(30);
/// The first periodic pass waits this long, so it does not slow down startup.
const FIRST_PASS_DELAY: Duration = Duration::from_secs(30);
/// While the periodic reread is off, the settings are read again this often, for a change made
/// to the settings file and not through the server.
const OFF_RECHECK: Duration = Duration::from_secs(60);
/// The read cache is pruned when it holds more pull requests than this.
const CACHE_PRUNE_AT: usize = 1_024;

/// The snapshot fields a summary read gives a link.
const SNAPSHOT_FIELDS: [&str; 16] = [
    "state",
    "title",
    "headBranch",
    "baseBranch",
    "isDraft",
    "updatedAt",
    "closedAt",
    "mergedAt",
    "author",
    "additions",
    "deletions",
    "changedFiles",
    "reviewDecision",
    "checksState",
    "mergeability",
    "rebaseRequired",
];

fn parse_iso(value: &str) -> Option<i64> {
    time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339)
        .ok()
        .map(|time| (time.unix_timestamp_nanos() / 1_000_000) as i64)
}

fn visible(row: &Value) -> impl Iterator<Item = &Value> {
    row["pullRequests"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|link| link["source"] != "stack-dismissed")
}

/// True when `link` names the pull request the detail read was for. A read without a host is
/// for the project's own host, so only the repository and number must match then.
fn names(link: &Value, opened: &Value) -> bool {
    let field = |v: &Value, k: &str| v[k].as_str().unwrap_or("").trim().to_ascii_lowercase();
    link["number"] == opened["number"]
        && field(link, "repository") == field(opened, "repository")
        && (opened["host"].is_null() || field(link, "host") == field(opened, "host"))
}

/// True when the link's pull request can still change and its snapshot is older than one read
/// is reused for.
fn needs_refresh(link: &Value, now_ms: i64) -> bool {
    let snapshot = &link["snapshot"];
    if snapshot["state"] == "merged" {
        return false;
    }
    snapshot["syncedAt"]
        .as_str()
        .and_then(parse_iso)
        .is_none_or(|synced| now_ms.saturating_sub(synced) >= FRESH_FOR.as_millis() as i64)
}

type PullRequestKey = (String, String, u64);

fn key_of(target: &Value) -> Option<PullRequestKey> {
    Some((
        target["host"].as_str()?.trim().to_ascii_lowercase(),
        target["repository"].as_str()?.trim().to_ascii_lowercase(),
        target["number"].as_u64()?,
    ))
}

/// A pull request to reread, and the threads (with their project) whose links store the answer.
#[derive(Debug, PartialEq)]
struct Due {
    target: Value,
    project_id: String,
    thread_ids: Vec<String>,
}

/// Every link to reread in the unarchived threads `include` accepts, one entry per pull request.
fn due_links<'a>(
    threads: impl IntoIterator<Item = (&'a str, &'a str, bool, &'a Value)>,
    include: impl Fn(&str, &Value) -> bool,
    now_ms: i64,
) -> Vec<Due> {
    let mut due = BTreeMap::<PullRequestKey, Due>::new();
    for (thread_id, project_id, archived, row) in threads {
        if archived || !include(thread_id, row) {
            continue;
        }
        for link in visible(row).filter(|link| needs_refresh(link, now_ms)) {
            let Some(key) = key_of(link) else {
                continue;
            };
            let entry = due.entry(key.clone()).or_insert_with(|| Due {
                target: json!({"host": key.0, "repository": key.1, "number": key.2}),
                project_id: project_id.to_owned(),
                thread_ids: Vec::new(),
            });
            if !entry.thread_ids.iter().any(|id| id == thread_id) {
                entry.thread_ids.push(thread_id.to_owned());
            }
        }
    }
    due.into_values().collect()
}

/// Accepts the threads that link `opened`, whose links are reread after its detail is read.
fn linking(opened: &Value) -> impl Fn(&str, &Value) -> bool + '_ {
    move |_, row| visible(row).any(|link| names(link, opened))
}

/// A read of one pull request, kept for [`FRESH_FOR`].
struct Read {
    at: Instant,
    snapshot: Value,
    stack: Value,
}

type Slot = Arc<tokio::sync::Mutex<Option<Read>>>;

fn slots() -> &'static Mutex<HashMap<PullRequestKey, Slot>> {
    static SLOTS: OnceLock<Mutex<HashMap<PullRequestKey, Slot>>> = OnceLock::new();
    SLOTS.get_or_init(Mutex::default)
}

fn slot(key: PullRequestKey) -> Slot {
    let mut slots = slots().lock().unwrap_or_else(|e| e.into_inner());
    if slots.len() >= CACHE_PRUNE_AT {
        // Drop reads that are no longer reused and that no reread is holding.
        slots.retain(|_, slot| {
            slot.try_lock()
                .map(|read| read.as_ref().is_some_and(|r| r.at.elapsed() < FRESH_FOR))
                .unwrap_or(true)
        });
    }
    slots.entry(key).or_default().clone()
}

/// Reads one pull request from its host as a link snapshot and its stack.
async fn read_from_host(
    state: &crate::AppState,
    project_id: &str,
    target: &Value,
) -> Option<(Value, Value)> {
    let query = json!({
        "host": target["host"],
        "repository": target["repository"],
        "number": target["number"],
        "projectId": project_id,
        "allowStale": false,
    });
    let Some(Ok(summary)) =
        crate::provider_rpc::dispatch(state, "pullRequests.summary", &query).await
    else {
        return None;
    };
    let mut snapshot = Map::new();
    for key in SNAPSHOT_FIELDS {
        if let Some(value) = summary.get(key) {
            snapshot.insert(key.to_owned(), value.clone());
        }
    }
    snapshot.insert(
        "syncedAt".into(),
        json!(crate::auth_service::iso(crate::auth_service::now())),
    );
    Some((
        Value::Object(snapshot),
        summary.get("stack").cloned().unwrap_or(Value::Null),
    ))
}

/// The kept read, when it is still fresh at `now`.
fn reuse(kept: Option<&Read>, now: Instant) -> Option<(Value, Value)> {
    kept.filter(|r| now.saturating_duration_since(r.at) < FRESH_FOR)
        .map(|r| (r.snapshot.clone(), r.stack.clone()))
}

/// The pull request as a snapshot and stack: the kept read when it is fresh, else a new read.
/// Callers for the same pull request wait for each other, so only one of them asks the host.
async fn read(state: &crate::AppState, project_id: &str, target: &Value) -> Option<(Value, Value)> {
    let slot = slot(key_of(target)?);
    let mut kept = slot.lock().await;
    if let Some(reused) = reuse(kept.as_ref(), Instant::now()) {
        return Some(reused);
    }
    let (snapshot, stack) = read_from_host(state, project_id, target).await?;
    *kept = Some(Read {
        at: Instant::now(),
        snapshot: snapshot.clone(),
        stack: stack.clone(),
    });
    Some((snapshot, stack))
}

async fn store(
    state: Arc<crate::AppState>,
    thread_id: &str,
    target: &Value,
    snapshot: &Value,
    stack: &Value,
) {
    let command = json!({
        "type": "thread.pull-request-link.sync",
        "commandId": format!("server:pr-sync:{thread_id}:{}", crate::platform::uuid_v4()),
        "threadId": thread_id,
        "host": target["host"],
        "repository": target["repository"],
        "number": target["number"],
        "snapshot": snapshot,
        "stack": stack,
    });
    let _ = crate::dispatch_orchestration_command(state, command).await;
}

/// Reads a newly linked pull request and stores the result on the link.
pub(crate) async fn sync(state: Arc<crate::AppState>, thread_id: String, target: Value) {
    let project_id = {
        let store = state.store.read().await;
        let Some(thread) = store.threads.get(&thread_id) else {
            return;
        };
        thread.project_id.clone()
    };
    // Foreground: a person just linked it.
    if let Some((snapshot, stack)) = read(&state, &project_id, &target).await {
        store(state, &thread_id, &target, &snapshot, &stack).await;
    }
}

/// Rereads the links of the threads `include` accepts, one pull request at a time.
async fn refresh(state: Arc<crate::AppState>, include: impl Fn(&str, &Value) -> bool) {
    let due = {
        let store = state.store.read().await;
        due_links(
            store.threads.values().map(|thread| {
                (
                    thread.id.as_str(),
                    thread.project_id.as_str(),
                    thread.archived,
                    &thread.row,
                )
            }),
            include,
            crate::auth_service::now(),
        )
    };
    crate::github_rate::in_background(async {
        for item in due {
            // A failed or refused read leaves the link as it is until the next trigger.
            let Some((snapshot, stack)) = read(&state, &item.project_id, &item.target).await else {
                continue;
            };
            for thread_id in &item.thread_ids {
                store(state.clone(), thread_id, &item.target, &snapshot, &stack).await;
            }
        }
    })
    .await;
}

/// After a detail read of `opened` (the read's parameters), rereads the pull requests linked to
/// every thread that links it. Returns at once; the rereads run in the background.
pub(crate) fn refresh_after_detail(state: &Arc<crate::AppState>, opened: &Value) {
    let state = state.clone();
    let opened = opened.clone();
    tokio::spawn(async move {
        refresh(state, linking(&opened)).await;
    });
}

/// How often every linked pull request is reread: the background-activity settings'
/// `linkedPullRequestRefreshInterval` (a Not3 fork setting), or `None` when it turns the reread
/// off. A period inside [`FRESH_FOR`] would only take the answers already read.
fn period(settings: &Value) -> Option<Duration> {
    let ms = crate::settings::mutations::resolved_background_activity(settings)
        ["linkedPullRequestRefreshInterval"]
        .as_f64()?;
    (ms.is_finite() && ms > 0.0).then(|| Duration::from_millis(ms as u64).max(FRESH_FOR))
}

/// When the next periodic pass is due: [`FIRST_PASS_DELAY`] after `started` for the first pass,
/// one period after the `last` pass for the others, and never while the reread is off.
fn next_pass(
    started: tokio::time::Instant,
    last: Option<tokio::time::Instant>,
    period: Option<Duration>,
) -> Option<tokio::time::Instant> {
    let period = period?;
    Some(last.map_or(started + FIRST_PASS_DELAY, |last| last + period))
}

/// Rereads every linked pull request every [`period`] until the server stops. The period is read
/// from the settings again before each pass and whenever the server changes them, so a new
/// period counts from the last pass. A pass the host's power state pauses waits a period.
pub(crate) async fn run(state: Arc<crate::AppState>) {
    let mut changes = state.settings.subscribe();
    let started = tokio::time::Instant::now();
    let mut last = None;
    loop {
        let settings = state.settings.internal().unwrap_or(Value::Null);
        let now = tokio::time::Instant::now();
        let wake = match next_pass(started, last, period(&settings)) {
            Some(due) if due <= now => {
                if state.background.host_allows_work(&settings) {
                    refresh(state.clone(), |_, _| true).await;
                }
                last = Some(now);
                continue;
            }
            Some(due) => due,
            None => now + OFF_RECHECK,
        };
        tokio::select! {
            _ = tokio::time::sleep_until(wake) => {}
            changed = changes.recv() => {
                if matches!(changed, Err(tokio::sync::broadcast::error::RecvError::Closed)) {
                    tokio::time::sleep_until(wake).await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_765_000_000_000;
    const STALE_MS: i64 = 10 * FRESH_FOR.as_millis() as i64;

    fn link(number: u64, snapshot: Value) -> Value {
        json!({"host":"github.com","repository":"o/r","number":number,"source":"agent","snapshot":snapshot})
    }

    fn opened(number: u64) -> Value {
        json!({"host":"github.com","repository":"O/R","number":number,"projectId":"p"})
    }

    fn numbers(due: &[Due]) -> Vec<u64> {
        due.iter()
            .map(|d| d.target["number"].as_u64().unwrap())
            .collect()
    }

    #[test]
    fn opening_one_pull_request_rereads_every_link_in_its_thread() {
        let old = crate::auth_service::iso(NOW - STALE_MS);
        let row = json!({"pullRequests": [
            link(1, json!({"state":"open","syncedAt":old})),
            link(2, Value::Null),
            link(3, json!({"state":"closed","syncedAt":old})),
        ]});
        let due = due_links([("t1", "p", false, &row)], linking(&opened(1)), NOW);
        assert_eq!(numbers(&due), vec![1, 2, 3]);
        assert_eq!(due[0].thread_ids, vec!["t1".to_owned()]);
    }

    #[test]
    fn leaves_threads_that_do_not_link_the_opened_pull_request() {
        let row = json!({"pullRequests": [link(2, Value::Null)]});
        assert!(due_links([("t1", "p", false, &row)], linking(&opened(1)), NOW).is_empty());
    }

    #[test]
    fn skips_merged_links_and_links_read_within_the_fresh_window() {
        let recent = crate::auth_service::iso(NOW - 1_000);
        let old = crate::auth_service::iso(NOW - STALE_MS);
        let row = json!({"pullRequests": [
            link(1, json!({"state":"open","syncedAt":recent})),
            link(2, json!({"state":"merged","syncedAt":old})),
        ]});
        assert!(due_links([("t1", "p", false, &row)], |_, _| true, NOW).is_empty());
    }

    #[test]
    fn skips_dismissed_links_and_archived_threads() {
        let mut dismissed = link(2, Value::Null);
        dismissed["source"] = json!("stack-dismissed");
        let row = json!({"pullRequests": [link(1, Value::Null), dismissed]});
        assert_eq!(
            numbers(&due_links([("t1", "p", false, &row)], |_, _| true, NOW)),
            vec![1]
        );
        assert!(due_links([("t1", "p", true, &row)], |_, _| true, NOW).is_empty());
    }

    #[test]
    fn a_pull_request_linked_from_two_threads_is_read_once() {
        let row = json!({"pullRequests": [link(1, Value::Null)]});
        let due = due_links(
            [("t1", "p", false, &row), ("t2", "p", false, &row)],
            |_, _| true,
            NOW,
        );
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].thread_ids, vec!["t1".to_owned(), "t2".to_owned()]);
    }

    #[test]
    fn a_read_without_a_host_matches_on_repository_and_number() {
        let row = json!({"pullRequests": [link(1, Value::Null)]});
        let opened = json!({"host": null, "repository":"o/r","number":1});
        assert_eq!(
            due_links([("t1", "p", false, &row)], linking(&opened), NOW).len(),
            1
        );
    }

    fn background(activity: Value) -> Value {
        json!({ "backgroundActivity": activity })
    }

    #[test]
    fn the_period_is_the_profile_preset() {
        let minutes = |m: u64| Some(Duration::from_secs(m * 60));
        assert_eq!(period(&json!({})), minutes(5));
        for (profile, expected) in [
            ("performance", minutes(2)),
            ("balanced", minutes(5)),
            ("battery-saver", minutes(15)),
        ] {
            assert_eq!(period(&background(json!({"profile": profile}))), expected);
            let custom = json!({"profile": "custom", "baseProfile": profile, "overrides": {}});
            assert_eq!(period(&background(custom)), expected, "{profile}");
        }
    }

    #[test]
    fn a_custom_override_sets_the_period_and_zero_turns_it_off() {
        let custom = |ms: Value| {
            background(json!({"profile": "custom", "baseProfile": "battery-saver",
                              "overrides": {"linkedPullRequestRefreshInterval": ms}}))
        };
        assert_eq!(
            period(&custom(json!(60_000))),
            Some(Duration::from_secs(60))
        );
        assert_eq!(period(&custom(json!(0))), None);
        assert_eq!(period(&custom(json!("Infinity"))), None);
        assert_eq!(period(&custom(json!(1))), Some(FRESH_FOR));
        let preset = json!({"profile": "performance",
                            "overrides": {"linkedPullRequestRefreshInterval": 0}});
        assert_eq!(period(&background(preset)), Some(Duration::from_secs(120)));
    }

    #[test]
    fn passes_start_after_the_first_delay_then_follow_the_period() {
        let started = tokio::time::Instant::now();
        let five = Some(Duration::from_secs(300));
        assert_eq!(
            next_pass(started, None, five),
            Some(started + FIRST_PASS_DELAY)
        );
        let last = started + Duration::from_secs(100);
        assert_eq!(
            next_pass(started, Some(last), five),
            Some(last + Duration::from_secs(300))
        );
        assert_eq!(next_pass(started, Some(last), None), None);
    }

    #[test]
    fn a_read_is_reused_only_inside_the_fresh_window() {
        let at = Instant::now();
        let kept = Read {
            at,
            snapshot: json!({"state":"open"}),
            stack: Value::Null,
        };
        assert_eq!(
            reuse(Some(&kept), at + FRESH_FOR - Duration::from_millis(1)),
            Some((json!({"state":"open"}), Value::Null))
        );
        assert_eq!(reuse(Some(&kept), at + FRESH_FOR), None);
        assert_eq!(reuse(None, at), None);
    }
}

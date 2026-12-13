//! Refresh linked PRs with the owning project's credentials. One worker drains
//! coalesced requests and periodic reads. It never throttles interactive calls.
use crate::thread_projection::{pull_request_snapshot, SNAPSHOT_FIELDS};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::Notify;

const PERIOD: Duration = Duration::from_secs(60);
const QUIET: Duration = Duration::from_secs(5 * 60);
const SLOW: Duration = Duration::from_secs(15 * 60);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Key {
    project: String,
    host: String,
    repository: String,
    number: u64,
}

impl Key {
    fn new(project: &str, link: &Value) -> Option<Self> {
        Some(Self {
            project: project.to_owned(),
            host: link["host"].as_str()?.trim().to_ascii_lowercase(),
            repository: link["repository"].as_str()?.trim().to_ascii_lowercase(),
            number: link["number"].as_u64()?,
        })
    }

    fn query(&self) -> Value {
        json!({"host": self.host, "repository": self.repository, "number": self.number,
               "projectId": self.project, "allowStale": false})
    }
}

#[derive(Debug, Default)]
pub(crate) struct Refreshes {
    pending: Mutex<BTreeMap<Key, Option<Value>>>,
    reports: Mutex<indexmap::IndexMap<Key, (Value, Instant)>>,
    wake: Notify,
}

impl Refreshes {
    pub(crate) fn report(&self, params: &Value) {
        let reference = &params["reference"];
        let Some(project) = reference["projectId"].as_str() else {
            return;
        };
        let Some(key) = Key::new(project, reference) else {
            return;
        };
        let report = json!([params["state"], params["isDraft"]]);
        let mut reports = self.reports.lock().unwrap_or_else(|e| e.into_inner());
        if reports
            .get(&key)
            .is_some_and(|(prior, at)| *prior == report && at.elapsed() < QUIET)
        {
            return;
        }
        reports.shift_remove(&key);
        if reports.len() >= 2048 {
            reports.shift_remove_index(0);
        }
        reports.insert(key, (report, Instant::now()));
        drop(reports);
        self.request(reference, None);
    }

    pub(crate) fn request(&self, reference: &Value, detail: Option<&Value>) {
        let Some(project) = reference["projectId"].as_str() else {
            return;
        };
        let mut reference = reference.clone();
        if reference["host"].is_null() {
            reference["host"] = match detail.map(|d| &d["provider"]).and_then(Value::as_str) {
                Some("bitbucket") => json!("bitbucket.org"),
                _ => json!("github.com"),
            };
        }
        let Some(key) = Key::new(project, &reference) else {
            return;
        };
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if pending.len() >= 1024 && !pending.contains_key(&key) {
            return;
        }
        // Retain only snapshot fields, never the PR body or a routed client's report.
        pending.insert(key, detail.map(pull_request_snapshot));
        self.wake.notify_one();
    }
}

pub(crate) async fn sync(state: Arc<crate::AppState>, thread_id: String, mut target: Value) {
    let store = state.store.read().await;
    if let Some(thread) = store.threads.get(&thread_id) {
        target["projectId"] = json!(thread.project_id);
        state.pull_requests.links.request(&target, None);
    }
}

fn age(at: &Value, now: i64) -> i64 {
    at.as_str()
        .and_then(|s| {
            time::OffsetDateTime::parse(s, &time::format_description::well_known::Rfc3339).ok()
        })
        .map_or(0, |t| {
            now.saturating_sub((t.unix_timestamp_nanos() / 1_000_000) as i64)
        })
}

fn cadence(snapshot: &Value, now: i64) -> Option<Duration> {
    match snapshot["state"].as_str() {
        Some("merged") if snapshot["mergedAt"].is_string() => None,
        Some("closed") if age(&snapshot["closedAt"], now) >= 86_400_000 => None,
        Some("closed" | "merged") => Some(SLOW),
        Some("open") if age(&snapshot["updatedAt"], now) >= 1_800_000 => Some(QUIET),
        _ => Some(PERIOD),
    }
}

fn visible(row: &Value) -> impl Iterator<Item = &Value> {
    row["pullRequests"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|l| l["source"] != "stack-dismissed")
}

fn changed(
    link: &Value,
    mut snapshot: Value,
    stack: Option<&Value>,
    detail: bool,
) -> Option<(Value, Value)> {
    let old = &link["snapshot"];
    if detail {
        // Detail omits summary-only fields such as checksState.
        for key in SNAPSHOT_FIELDS {
            if snapshot.get(key).is_none() && old.get(key).is_some() {
                snapshot[key] = old[key].clone();
            }
        }
    }
    if link["host"] == "github.com"
        && snapshot["state"] == "open"
        && old["state"] == "open"
        && snapshot["mergeability"] == "unknown"
        && old["mergeability"].is_string()
        && snapshot["updatedAt"] == old["updatedAt"]
    {
        snapshot["mergeability"] = old["mergeability"].clone();
    }
    let stack = stack.unwrap_or(&link["stack"]);
    let same = SNAPSHOT_FIELDS.iter().all(|&k| old[k] == snapshot[k]);
    (!same || *stack != link["stack"]).then(|| (snapshot, stack.clone()))
}

async fn store(
    state: &Arc<crate::AppState>,
    key: &Key,
    id: &str,
    snapshot: &Value,
    stack: Option<&Value>,
    detail: bool,
) {
    // A thread can be moved, archived or unlinked during a host read.
    let patch = {
        let store = state.store.read().await;
        let Some(thread) = store.threads.get(id) else {
            return;
        };
        if thread.archived || thread.project_id != key.project {
            return;
        }
        let target = key.query();
        let link = visible(&thread.row)
            .find(|link| crate::thread_projection::same_link(link, &target, false));
        link.and_then(|link| changed(link, snapshot.clone(), stack, detail))
    };
    let Some((snapshot, stack)) = patch else {
        return;
    };
    let command = json!({
        "type":"thread.pull-request-link.sync",
        "commandId":format!("server:pr-sync:{id}:{}",crate::platform::uuid_v4()),
        "threadId":id, "host":key.host, "repository":key.repository,"number":key.number,
        "snapshot":snapshot,"stack":stack,
    });
    let _ = crate::dispatch_orchestration_command(state.clone(), command).await;
}

async fn read(state: &crate::AppState, key: &Key) -> Result<(Value, Option<Value>), Value> {
    let query = key.query();
    let fetch = |method| crate::provider_rpc::dispatch(state, method, &query);
    let summary = fetch("pullRequests.summary").await.ok_or(Value::Null)??;
    // A summary contains only a stack badge. The thread contract needs the full layers.
    let stack = match summary.get("stack") {
        None => None,
        Some(Value::Null) => Some(Value::Null),
        Some(_) => {
            let mut stack = fetch("pullRequests.stack").await.ok_or(Value::Null)??;
            if stack.is_object() {
                stack["kind"] = json!("native");
            }
            Some(stack)
        }
    };
    Ok((pull_request_snapshot(&summary), stack))
}

pub(crate) async fn run(state: Arc<crate::AppState>) {
    let refresh = &state.pull_requests.links;
    let mut last = HashMap::<Key, (Instant, Duration)>::new();
    let mut paused = HashMap::new();
    let mut timer = tokio::time::interval_at(tokio::time::Instant::now() + PERIOD, PERIOD);
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let periodic = tokio::select! {
            _ = timer.tick() => true,
            _ = refresh.wake.notified() => false,
        };
        let requests =
            std::mem::take(&mut *refresh.pending.lock().unwrap_or_else(|e| e.into_inner()));
        if requests.is_empty() && !periodic {
            continue;
        }
        let settings = periodic.then(|| state.settings.internal().ok()).flatten();
        let now = crate::auth_service::now();
        let mut groups = BTreeMap::<Key, Vec<String>>::new();
        last.retain(|_, (at, _)| at.elapsed() < SLOW);
        paused.retain(|_, until| *until > Instant::now());
        {
            let store = state.store.read().await;
            for thread in store.threads.values().filter(|t| !t.archived) {
                let row = &thread.row;
                if row["pullRequests"].as_array().is_none_or(Vec::is_empty) {
                    continue;
                }
                let active = row["settledAt"].is_null()
                    && row["settledOverride"] != "settled"
                    && settings.as_ref().is_some_and(|s| {
                        state
                            .background
                            .should_run_scope_work(&format!("thread:{}", thread.id), s)
                    });
                if !active && requests.is_empty() {
                    continue;
                }
                for link in visible(row) {
                    let Some(key) = Key::new(&thread.project_id, link) else {
                        continue;
                    };
                    if !requests.contains_key(&key) {
                        if !active {
                            continue;
                        }
                        let Some(interval) = cadence(&link["snapshot"], now) else {
                            continue;
                        };
                        if last
                            .get(&key)
                            .is_some_and(|(at, delay)| at.elapsed() < interval.max(*delay))
                        {
                            continue;
                        }
                    }
                    groups.entry(key).or_default().push(thread.id.clone());
                }
            }
        }
        for (key, ids) in groups {
            let scope = (key.project.clone(), key.host.clone());
            let detail = requests.get(&key).and_then(Option::as_ref);
            let (snapshot, stack) = if let Some(detail) = detail {
                (detail.clone(), None)
            } else {
                if paused.contains_key(&scope) {
                    continue;
                }
                match read(&state, &key).await {
                    Ok(result) => result,
                    Err(error) => {
                        if error["detail"]
                            .as_str()
                            .is_some_and(|s| s.contains("rate limit"))
                        {
                            paused.insert(scope, Instant::now() + PERIOD);
                        }
                        let delay = last
                            .get(&key)
                            .map_or(PERIOD, |(_, delay)| (*delay * 2).clamp(PERIOD, SLOW));
                        last.insert(key, (Instant::now(), delay));
                        continue;
                    }
                }
            };
            last.insert(key.clone(), (Instant::now(), Duration::ZERO));
            for id in ids {
                store(
                    &state,
                    &key,
                    &id,
                    &snapshot,
                    stack.as_ref(),
                    detail.is_some(),
                )
                .await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_coalesce_by_project_without_trusting_the_reported_state() {
        let refresh = Refreshes::default();
        for project in ["a", "a", "b"] {
            refresh.request(
                &json!({"projectId":project,"repository":"OWNER/Repo","number":1,"state":"merged"}),
                None,
            );
        }
        let requests = refresh.pending.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests.values().all(Option::is_none));
        assert!(requests.keys().all(|k| k.repository == "owner/repo"));
    }

    #[test]
    fn identical_routed_reports_do_not_trigger_repeated_reads() {
        let refresh = Refreshes::default();
        let mut report = json!({"reference":{"projectId":"p","host":"github.com","repository":"o/r","number":1},"state":"open"});
        refresh.report(&report);
        assert_eq!(refresh.pending.lock().unwrap().pop_first().unwrap().1, None);
        refresh.report(&report);
        assert!(refresh.pending.lock().unwrap().is_empty());
        report["state"] = json!("closed");
        refresh.report(&report);
        assert_eq!(refresh.pending.lock().unwrap().len(), 1);
    }

    #[test]
    fn terminal_and_quiet_links_follow_host_timestamps() {
        let now = 1_770_000_000_000;
        let old = crate::auth_service::iso(now - 86_400_000);
        assert_eq!(
            cadence(&json!({"state":"closed","closedAt":old}), now),
            None
        );
        assert_eq!(
            cadence(&json!({"state":"open","updatedAt":old}), now),
            Some(QUIET)
        );
        assert_eq!(
            cadence(&json!({"state":"merged","mergedAt":old}), now),
            None
        );
        assert_eq!(cadence(&json!({"state":"merged"}), now), Some(SLOW));
        assert_eq!(cadence(&Value::Null, now), Some(PERIOD));
    }

    #[test]
    fn no_event_for_a_timestamp_or_partial_detail_but_stack_changes_count() {
        let link = json!({"host":"github.com","stack":{"number":2},"snapshot":{
            "state":"open","syncedAt":"before","checksState":"pending","mergeability":"mergeable"}});
        let mut detail = pull_request_snapshot(&json!({"state":"open","mergeability":"unknown"}));
        assert!(changed(&link, detail.clone(), None, true).is_none());
        detail["state"] = json!("merged");
        let (next, stack) = changed(&link, detail, None, true).unwrap();
        assert_eq!(next["checksState"], "pending");
        assert_eq!(stack, link["stack"]);
        let summary = pull_request_snapshot(&link["snapshot"]);
        assert!(changed(&link, summary.clone(), Some(&link["stack"]), false).is_none());
        assert!(changed(&link, summary, Some(&Value::Null), false).is_some());
    }
}

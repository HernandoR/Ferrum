use crate::{
    provider_rpc::{github_remote, project, valid_repository, Failure, Github, Reply},
    AppState,
};
use serde_json::{json, Value};
use std::{path::Path, sync::Arc};

mod actions;
mod activity;
mod activity_cache;
pub(crate) mod bitbucket;
mod bitbucket_pr;
pub(crate) use bitbucket_pr::repository_json as bitbucket_repository_json;
mod detail;
mod diff_cache;
mod discussion;
mod files;
mod listing;
mod merge_rules;
mod rerun;
mod review;
pub(crate) mod review_guide;
pub(crate) mod viewed_files;
pub(crate) fn handles(method: &str) -> bool {
    let Some(op) = method.strip_prefix("pullRequests.") else {
        return false;
    };
    matches!(
        op,
        "detail"
            | "artifacts"
            | "runAction"
            | "filesViewed"
            | "setFilesViewed"
            | "changeBreakdown"
            | "stack"
            | "threadComments"
            | "checks"
            | "list"
            | "listStats"
            | "preview"
            | "summary"
            | "routing"
            | "routingIdentity"
            | "diffFileContents"
            | "activity"
            | "rerunChecks"
            | "checkLogs"
            | "reviewGuide"
    ) || review::handles(op)
}

type SummaryKey = (String, String, u64, String);
type HeldSummaries = indexmap::IndexMap<SummaryKey, (std::time::Instant, Value)>;
type DetailKey = (String, String, u64, u64);
type HeldDetails = indexmap::IndexMap<DetailKey, (std::time::Instant, Value)>;

/// How long a detail read is reused for, as the reference's `detailCache`.
const DETAIL_FRESH_FOR: std::time::Duration = std::time::Duration::from_secs(60);

/// `REPORTED_STATE_DEDUPE_MS`: the same state and draft flag reported within this window
/// is acted on once.
const REPORTED_STATE_DEDUPE_MS: i64 = 5 * 60 * 1_000;
/// `REF_EPOCH_CAPACITY`: how many pull requests keep a reported state.
const REPORTED_STATE_LIMIT: usize = 2_048;

type ReportedScope = (String, String, String, u64);

#[derive(Debug)]
struct ReportedState {
    state: String,
    is_draft: Option<bool>,
    at_ms: i64,
}

#[derive(Default, Debug)]
struct ReportedStates {
    entries: indexmap::IndexMap<ReportedScope, ReportedState>,
}

impl ReportedStates {
    /// False when this state and draft flag repeats a report acted on inside
    /// [`REPORTED_STATE_DEDUPE_MS`].
    fn note(
        &mut self,
        scope: ReportedScope,
        state: &str,
        is_draft: Option<bool>,
        now_ms: i64,
    ) -> bool {
        if self.entries.get(&scope).is_some_and(|reported| {
            reported.state == state
                && reported.is_draft == is_draft
                && now_ms.saturating_sub(reported.at_ms) < REPORTED_STATE_DEDUPE_MS
        }) {
            return false;
        }
        self.entries.shift_remove(&scope);
        if self.entries.len() >= REPORTED_STATE_LIMIT {
            self.entries.shift_remove_index(0);
        }
        self.entries.insert(
            scope,
            ReportedState {
                state: state.to_owned(),
                is_draft,
                at_ms: now_ms,
            },
        );
        true
    }
}

#[derive(Default, Debug)]
pub struct PullRequestService {
    summaries: tokio::sync::Mutex<HeldSummaries>,
    details: tokio::sync::Mutex<HeldDetails>,
    cache_generation: std::sync::atomic::AtomicU64,
    diffs: diff_cache::DiffCache,
    activity: activity_cache::ActivityCache,
    commit_reads: bitbucket_pr::CommitReads,
    node_ids: tokio::sync::Mutex<indexmap::IndexMap<(String, u64), String>>,
    reports: tokio::sync::Mutex<ReportedStates>,
    pub(crate) reported_syncs: crate::pull_request_links::ReportedSyncs,
    pub(crate) guide_runs: review_guide::runs::Runs,
    pub(crate) guide_claims: tokio::sync::Mutex<()>,
}
impl PullRequestService {
    /// Records the state a routed read saw; false when it repeats a report just acted on.
    async fn note_report(
        &self,
        scope: ReportedScope,
        state: &str,
        is_draft: Option<bool>,
        now_ms: i64,
    ) -> bool {
        self.reports
            .lock()
            .await
            .note(scope, state, is_draft, now_ms)
    }

    async fn clear(&self, project: &str, repository: &str, number: u64) {
        self.diffs.clear(project, repository, number).await;
        self.activity.clear(project, repository, number).await;
        // Lock summaries before details wherever both are held. Holding both
        // while the generation advances keeps both caches atomic to writers.
        let mut summaries = self.summaries.lock().await;
        let mut details = self.details.lock().await;
        self.cache_generation
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        summaries.retain(|(p, r, n, _), _| {
            p != project || !r.eq_ignore_ascii_case(repository) || *n != number
        });
        details.retain(|(p, r, n, _), _| {
            p != project || !r.eq_ignore_ascii_case(repository) || *n != number
        });
    }
    /// Forgets the summary and detail reads a reference names, or every read
    /// when no reference was given (as `pullRequests.invalidate` asks).
    pub(crate) async fn forget(&self, reference: Option<&Value>) {
        let project = reference.and_then(|r| r["projectId"].as_str());
        let repository = reference.and_then(|r| r["repository"].as_str());
        let number = reference.and_then(|r| r["number"].as_u64());
        let matches = |p: &str, r: &str, n: u64| {
            project.is_none_or(|value| value == p)
                && repository.is_none_or(|value| value.eq_ignore_ascii_case(r))
                && number.is_none_or(|value| value == n)
        };
        let mut summaries = self.summaries.lock().await;
        let mut details = self.details.lock().await;
        self.cache_generation
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        summaries.retain(|(p, r, n, _), _| !matches(p, r, *n));
        details.retain(|(p, r, n, _), _| !matches(p, r, *n));
    }
    fn read_generation(&self) -> u64 {
        self.cache_generation
            .load(std::sync::atomic::Ordering::SeqCst)
    }
    async fn detail(&self, key: &DetailKey) -> Option<Value> {
        self.details
            .lock()
            .await
            .get(key)
            .filter(|(at, _)| at.elapsed() < DETAIL_FRESH_FOR)
            .map(|(_, detail)| detail.clone())
    }
    async fn remember_detail(&self, key: DetailKey, detail: &Value, generation: u64) {
        let mut cache = self.details.lock().await;
        if self.read_generation() != generation {
            return;
        }
        if cache.len() >= 256 && !cache.contains_key(&key) {
            cache.shift_remove_index(0);
        }
        cache.insert(key, (std::time::Instant::now(), detail.clone()));
    }
    async fn remember(&self, key: SummaryKey, next: &Value, from_detail: bool, generation: u64) {
        let mut cache = self.summaries.lock().await;
        if self.read_generation() != generation {
            return;
        }
        if cache
            .get(&key)
            .is_some_and(|(_, last)| last["observedAt"].as_u64() > next["observedAt"].as_u64())
        {
            return;
        }
        let summary = if from_detail {
            let mut summary = json!({});
            let prior = cache.get(&key).map(|(_, value)| value);
            for field in [
                "provider",
                "projectId",
                "repository",
                "number",
                "title",
                "url",
                "state",
                "isDraft",
                "headBranch",
                "baseBranch",
                "closedAt",
                "mergedAt",
                "updatedAt",
                "observedAt",
                "author",
                "additions",
                "deletions",
                "changedFiles",
                "reviewDecision",
                "checksState",
                "mergeability",
                "rebaseRequired",
                "stack",
                "headSha",
                "autoMergeEnabled",
                "autoMergeMethod",
            ] {
                let value = if matches!(
                    field,
                    "stack"
                        | "headSha"
                        | "autoMergeEnabled"
                        | "autoMergeMethod"
                        | "checksState"
                        | "reviewDecision"
                ) {
                    prior.and_then(|s| s.get(field))
                } else {
                    next.get(field)
                };
                if let Some(v) = value {
                    summary[field] = v.clone()
                }
            }
            summary
        } else {
            next.clone()
        };
        if cache.len() >= 256 && !cache.contains_key(&key) {
            cache.shift_remove_index(0);
        }
        cache.insert(key, (std::time::Instant::now(), summary));
    }
}

fn error(op: &str, detail: &str) -> Value {
    json!({"_tag":"PullRequestOperationError","operation":op,"detail":detail})
}
fn schema_defect(message: &str) -> Value {
    json!({"_tag":"Die","defect":message})
}
const REFERENCE_PATH: &str = "[\"reference\"]";

fn field_path(prefix: &str, name: &str) -> String {
    format!("{prefix}[\"{name}\"]")
}
fn missing_key(path: &str) -> String {
    format!("Missing key\n  at {path}")
}
fn trimmed_string(value: &Value, path: &str) -> Result<String, String> {
    let Some(text) = value.as_str() else {
        return Err(format!("Expected string\n  at {path}"));
    };
    let trimmed = crate::settings::schema::trim(text);
    if trimmed.is_empty() {
        return Err(format!("Expected a non-blank string\n  at {path}"));
    }
    Ok(trimmed.to_owned())
}
fn required_reference_string(
    reference: &Value,
    prefix: &str,
    name: &str,
) -> Result<String, String> {
    let path = field_path(prefix, name);
    let Some(value) = reference.get(name) else {
        return Err(missing_key(&path));
    };
    trimmed_string(value, &path)
}
fn optional_reference_string(
    reference: &Value,
    prefix: &str,
    name: &str,
) -> Result<Option<String>, String> {
    let Some(value) = reference.get(name) else {
        return Ok(None);
    };
    trimmed_string(value, &field_path(prefix, name)).map(Some)
}
fn optional_reference_bool(
    reference: &Value,
    prefix: &str,
    name: &str,
) -> Result<Option<bool>, String> {
    let Some(value) = reference.get(name) else {
        return Ok(None);
    };
    value
        .as_bool()
        .map(Some)
        .ok_or_else(|| format!("Expected boolean\n  at {}", field_path(prefix, name)))
}
fn reference_number(reference: &Value, prefix: &str, name: &str) -> Result<u64, String> {
    let path = field_path(prefix, name);
    let Some(value) = reference.get(name) else {
        return Err(missing_key(&path));
    };
    let number = value
        .as_f64()
        .ok_or_else(|| format!("Expected number\n  at {path}"))?;
    if !number.is_finite() || number.fract() != 0.0 {
        return Err(format!("Expected an integer\n  at {path}"));
    }
    if !(1.0..=u64::MAX as f64).contains(&number) {
        return Err(format!(
            "Expected a value greater than or equal to 1\n  at {path}"
        ));
    }
    Ok(number as u64)
}

struct PullRequestRefFields {
    project_id: String,
    repository: String,
    host: Option<String>,
    number: u64,
    expected_account_id: Option<String>,
    allow_stale: Option<bool>,
}

fn decode_reference_fields(
    reference: &Value,
    prefix: &str,
) -> Result<PullRequestRefFields, String> {
    Ok(PullRequestRefFields {
        project_id: required_reference_string(reference, prefix, "projectId")?,
        repository: required_reference_string(reference, prefix, "repository")?,
        host: optional_reference_string(reference, prefix, "host")?,
        number: reference_number(reference, prefix, "number")?,
        expected_account_id: optional_reference_string(reference, prefix, "expectedAccountId")?,
        allow_stale: optional_reference_bool(reference, prefix, "allowStale")?,
    })
}

/// Validates a top-level `PullRequestRef` and returns it with decoded strings
/// trimmed, as the reference schema does before handlers use it.
pub(crate) fn normalized_pull_request_ref(input: &Value) -> Result<Value, String> {
    if !input.is_object() {
        return Err("Expected object".to_owned());
    }
    let reference = decode_reference_fields(input, "")?;
    let mut normalized = input.clone();
    if let Some(object) = normalized.as_object_mut() {
        object.insert("projectId".into(), json!(reference.project_id));
        object.insert("repository".into(), json!(reference.repository));
        object.insert("number".into(), json!(reference.number));
        if let Some(host) = reference.host {
            object.insert("host".into(), json!(host));
        }
        if let Some(expected_account_id) = reference.expected_account_id {
            object.insert("expectedAccountId".into(), json!(expected_account_id));
        }
        if let Some(allow_stale) = reference.allow_stale {
            object.insert("allowStale".into(), json!(allow_stale));
        }
    }
    Ok(normalized)
}
fn unavailable() -> Value {
    json!({"_tag":"PullRequestUnavailableError","reason":"provider-unsupported"})
}
fn failure(op: &str, f: Failure) -> Value {
    match f {
        Failure::Auth | Failure::Missing => {
            json!({"_tag":"PullRequestUnavailableError","reason":if f==Failure::Auth{"cli-unauthenticated"}else{"cli-missing"},"provider":"github","requirement":if f==Failure::Missing{"No GitHub credential on the server. Set GH_TOKEN, or install the GitHub CLI (https://cli.github.com/) and run `gh auth login`."}else{"GitHub has no working credential for this host. Run `gh auth login`, or check the account and hosts in Settings → Source control & issues."}})
        }
        Failure::NotFound => {
            json!({"_tag":"PullRequestOperationError","operation":op,"detail":"GitHub could not find the requested resource, or the credential cannot see it.","reason":"not-found"})
        }
        Failure::RateLimit => {
            json!({"_tag":"PullRequestOperationError","operation":op,"detail":"GitHub API rate limit exceeded."})
        }
        _ => error(op, "The GitHub pull request could not be read."),
    }
}

fn valid_sha(v: &str) -> bool {
    (7..=64).contains(&v.len()) && v.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Resolve the caller's reviewed revision to the full head reported by the host.
fn pinned_head<'a>(current: Option<&'a str>, expected: &str) -> Result<&'a str, Value> {
    let prefix = expected.len() >= 7 && expected.bytes().all(|b| b.is_ascii_hexdigit());
    current
        .filter(|head| {
            if prefix {
                head.get(..expected.len())
                    .is_some_and(|start| start.eq_ignore_ascii_case(expected))
            } else {
                *head == expected
            }
        })
        .ok_or_else(|| {
            error(
                "runAction",
                &format!(
                    "The head is now {}, not {expected}. Review the new commits first.",
                    current.unwrap_or("unknown")
                ),
            )
        })
}

/// Resolve a commit prefix only against this pull request's activity, before the diff cache.
async fn listed_commit(
    op: &str,
    input: &Value,
    activity: impl std::future::Future<Output = Reply>,
) -> Result<Option<Value>, Value> {
    let Some(prefix) = input["commit"]
        .as_str()
        .filter(|_| matches!(op, "diff" | "diffFileContents"))
    else {
        return Ok(None);
    };
    let missing = || json!({"_tag":"PullRequestOperationError","operation":op,"detail":"This commit is not part of the change request.","reason":"not-found"});
    let history = activity.await?;
    if !valid_sha(prefix) {
        return Err(missing());
    }
    let prefix = prefix.to_ascii_lowercase();
    let mut matching = history["commits"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|c| c["oid"].as_str())
        .filter(|oid| valid_sha(oid) && oid.to_ascii_lowercase().starts_with(&prefix));
    let oid = matching.next().ok_or_else(missing)?;
    if matching.next().is_some() {
        return Err(missing());
    }
    let mut resolved = input.clone();
    resolved["commit"] = json!(oid);
    Ok(Some(resolved))
}

/// True for the Bitbucket operations that read a pull request. A project's
/// same-host `origin` fork may be read, but writes stay tied to its primary
/// repository.
fn bitbucket_read_only(op: &str) -> bool {
    matches!(
        op,
        "detail"
            | "summary"
            | "preview"
            | "checks"
            | "activity"
            | "reviewerCandidates"
            | "diff"
            | "diffFileContents"
            | "changeBreakdown"
            | "stack"
            | "filesViewed"
    )
}

/// The canonical host and repository a Bitbucket read names: the project's
/// primary repository or, for a read, its same-host `origin` fork.
fn bitbucket_request_repository(
    identity: Option<&Value>,
    host: &str,
    own: &str,
    op: &str,
    input: &Value,
) -> Result<(String, String), Value> {
    let named = input["repository"].as_str().unwrap_or("").trim();
    let primary = crate::repository_key::repository_key(host, own);
    let requested = if let Some(requested_host) = input["host"].as_str() {
        let requested = crate::repository_key::repository_key(requested_host, named);
        if requested.host != primary.host {
            return Err(unavailable());
        }
        requested
    } else {
        crate::repository_key::reference_key(None, named, identity)
            .unwrap_or_else(|| crate::repository_key::repository_key(&primary.host, named))
    };
    let own_keys = crate::repository_key::own_repository_keys(identity);
    let Some(matched) = own_keys
        .iter()
        .find(|key| **key == requested)
        .or_else(|| (requested == primary).then_some(&primary))
    else {
        return Err(error(
            "resolveRepository",
            "The change request does not belong to the selected project.",
        ));
    };
    if *matched != primary && !bitbucket_read_only(op) {
        return Err(error(
            "resolveRepository",
            "The change request does not belong to the selected project.",
        ));
    }
    Ok((matched.host.clone(), matched.repository.clone()))
}

/// One pull request of a Bitbucket project (`bitbucket_pr`), its cached summaries cleared
/// after a write. Reads may name the project's same-host `origin` fork and use that
/// repository for the host request and caches; writes stay on the primary repository.
async fn bitbucket_read(
    state: &AppState,
    p: &crate::Project,
    host: &str,
    own: &str,
    op: &str,
    input: &Value,
) -> Reply {
    let identity = crate::repository_identity::resolve(&p.path);
    let (host, repository) = bitbucket_request_repository(identity.as_ref(), host, own, op, input)?;
    let host = host.as_str();
    let named = repository.as_str();
    let number = input["number"]
        .as_u64()
        .filter(|n| *n > 0)
        .ok_or_else(|| error(op, "A pull request number is required."))?;
    if op == "artifacts" {
        return Err(error(
            op,
            "This host does not support pull request artifacts.",
        ));
    }
    let repository = bitbucket_pr::Repository {
        service: &state.pull_requests,
        repository: named,
        host,
        project: p,
        database_dir: &state.paths.database_dir,
    };
    let activity = async {
        // The activity cache and commit lookup both hold the loader across awaits.
        // Keep the forge request off their inline futures on a default-size worker.
        let load = Box::pin(bitbucket_pr::run(repository, "activity", input, number));
        let Ok(credential) = crate::bitbucket_credential::current().await else {
            return load.await;
        };
        let scope = state.pull_requests.diffs.scope(&(
            bitbucket::base_url(),
            host,
            credential,
            input["expectedAccountId"].as_str(),
        ));
        state
            .pull_requests
            .activity
            .read(&p.id, named, number, scope, load)
            .await
    };
    if op == "activity" {
        return activity.await;
    }
    let resolved = listed_commit(op, input, activity).await?;
    let input = resolved.as_ref().unwrap_or(input);
    if op == "diff" {
        if let Ok(credential) = crate::bitbucket_credential::current().await {
            let scope = state
                .pull_requests
                .diffs
                .scope(&(bitbucket::base_url(), credential));
            return state
                .pull_requests
                .diffs
                .read(
                    &p.id,
                    named,
                    number,
                    scope,
                    input,
                    bitbucket_pr::run(repository, op, input, number),
                )
                .await;
        }
    }
    let result = bitbucket_pr::run(repository, op, input, number).await;
    // Ticking a file off says nothing about the change request.
    if !bitbucket_read_only(op) && op != "setFilesViewed" {
        state.pull_requests.clear(&p.id, named, number).await;
    }
    result
}

/// The canonical host and repository a reported reference names, or the error
/// the reference rejects it with.
fn reported_scope(
    host: Option<&str>,
    named: &str,
    bitbucket: Option<(&str, &str)>,
    identity: Option<&Value>,
) -> Result<(String, String), Value> {
    let not_own = || {
        error(
            "resolveRepository",
            "The change request does not belong to the selected project.",
        )
    };
    if let Some((bitbucket_host, own)) = bitbucket {
        let own_keys = crate::repository_key::own_repository_keys(identity);
        let bitbucket_key = crate::repository_key::repository_key(bitbucket_host, own);
        if let Some(requested) = host {
            let requested = crate::repository_key::repository_key(requested, named);
            if requested.host != bitbucket_key.host {
                return Err(unavailable());
            }
            if !own_keys.contains(&requested) {
                return Err(not_own());
            }
            return Ok((requested.host, requested.repository));
        }
        let key = crate::repository_key::reference_key(None, named, identity)
            .filter(|key| own_keys.contains(key))
            .ok_or_else(not_own)?;
        return Ok((key.host, key.repository));
    }
    if host.is_some_and(|host| !host.eq_ignore_ascii_case("github.com")) {
        return Err(unavailable());
    }
    if host.is_some() {
        if !valid_repository(named) {
            return Err(error(
                "reportState",
                "A repository was named that GitHub cannot address.",
            ));
        }
        let key = crate::repository_key::repository_key("github.com", named);
        return Ok((key.host, key.repository));
    }
    let own_keys = crate::repository_key::own_repository_keys(identity);
    if !own_keys.iter().any(|key| key.host == "github.com") {
        return Err(unavailable());
    }
    let key = crate::repository_key::reference_key(None, named, identity)
        .filter(|key| key.host == "github.com" && own_keys.contains(key))
        .ok_or_else(not_own)?;
    if !valid_repository(named) {
        return Err(error(
            "reportState",
            "A repository was named that GitHub cannot address.",
        ));
    }
    Ok((key.host, key.repository))
}

/// `pullRequests.reportState`: a routed read in another environment saw `state` (and
/// `isDraft`) for `reference`. The threads linked here recheck it, as the reference server's
/// state-change stream asks `PullRequestSyncReactor.requestSync`.
pub(crate) async fn report_state(state: &Arc<AppState>, input: &Value) -> Reply {
    let Some(reference) = input.get("reference") else {
        return Err(schema_defect("Missing key\n  at [\"reference\"]"));
    };
    if !reference.is_object() {
        return Err(schema_defect("Expected object\n  at [\"reference\"]"));
    }
    let reference = decode_reference_fields(reference, REFERENCE_PATH)
        .map_err(|defect| schema_defect(&defect))?;
    let project_id = reference.project_id;
    let named = reference.repository;
    let number = reference.number;
    let host = reference.host.map(|host| host.to_ascii_lowercase());
    // `PullRequestRef` fields the router strips; decode validated them too.
    let _ = (reference.expected_account_id, reference.allow_stale);
    let state_name = match input.get("state") {
        None => return Err(schema_defect("Missing key\n  at [\"state\"]")),
        Some(Value::String(value)) if matches!(value.as_str(), "open" | "closed" | "merged") => {
            value.as_str()
        }
        Some(_) => {
            return Err(schema_defect(
                "Expected \"open\" | \"closed\" | \"merged\"\n  at [\"state\"]",
            ))
        }
    };
    let is_draft = match input.get("isDraft") {
        None => None,
        Some(Value::Bool(value)) => Some(*value),
        Some(_) => return Err(schema_defect("Expected boolean\n  at [\"isDraft\"]")),
    };
    let project = state
        .store
        .read()
        .await
        .projects
        .get(&project_id)
        .cloned()
        .ok_or_else(unavailable)?;
    let identity = crate::repository_identity::resolve(&project.path);
    let bitbucket = listing::bitbucket_repository(&project);
    let (host, repository) = reported_scope(
        host.as_deref(),
        &named,
        bitbucket
            .as_ref()
            .map(|(host, own)| (host.as_str(), own.as_str())),
        identity.as_ref(),
    )?;
    let scope = (
        project.id.clone(),
        host.to_ascii_lowercase(),
        repository.to_ascii_lowercase(),
        number,
    );
    if !state
        .pull_requests
        .note_report(scope, state_name, is_draft, crate::auth_service::now())
        .await
    {
        return Ok(Value::Null);
    }
    crate::pull_request_links::refresh_after_report(
        state,
        &json!({"host": host, "repository": repository, "number": number}),
    );
    Ok(Value::Null)
}

pub(crate) async fn read(state: &AppState, cli: &Path, op: &str, input: &Value) -> Reply {
    if op == "list" {
        return listing::list(state, cli, input).await;
    }
    if op == "listStats" {
        return listing::stats(state, cli, input).await;
    }
    if op == "routingIdentity" {
        if !input["host"]
            .as_str()
            .is_some_and(|host| host.eq_ignore_ascii_case("github.com"))
        {
            return Err(unavailable());
        }
        let mut candidates = state
            .store
            .read()
            .await
            .projects
            .values()
            .cloned()
            .collect::<Vec<_>>();
        candidates.sort_by_key(|p| (p.created_at, p.id.clone()));
        for p in candidates {
            if github_remote(&p).await.is_some() {
                return identity(
                    &Github::new(cli, &p.path)
                        .routed(
                            Some(&state.settings),
                            input["repository"].as_str().unwrap_or_default(),
                        )
                        .await,
                )
                .await;
            }
        }
        return Err(unavailable());
    }
    if op == "reviewGuide" {
        return review_guide::read(state, cli, input).await;
    }
    let p = project(state, input).await.ok_or_else(unavailable)?;
    if let Some((host, own)) = listing::bitbucket_repository(&p) {
        return bitbucket_read(state, &p, &host, &own, op, input).await;
    }
    let named = input["repository"].as_str().unwrap_or("").trim();
    let remote = github_remote(&p).await;
    if input["host"]
        .as_str()
        .is_some_and(|h| !h.trim().eq_ignore_ascii_case("github.com"))
    {
        return Err(unavailable());
    }
    if input["host"].is_null() {
        let own = remote.ok_or_else(unavailable)?;
        if !named.eq_ignore_ascii_case(&own) {
            return Err(error(
                "resolveRepository",
                "The change request does not belong to the selected project.",
            ));
        }
    }
    if !valid_repository(named) {
        return Err(error(
            op,
            "A repository was named that GitHub cannot address.",
        ));
    }
    if matches!(op, "comment" | "updateComment" | "replyToThread")
        && input["body"].as_str().is_none_or(|s| s.trim().is_empty())
    {
        return Err(error(
            op,
            if op == "replyToThread" {
                "A reply cannot be empty."
            } else {
                "A comment cannot be empty."
            },
        ));
    }
    let mut gh = Github::new(cli, &p.path)
        .routed(Some(&state.settings), named)
        .await;
    if op == "routing" {
        let mut response = identity(&gh).await?;
        response["projectTitle"] = json!(p.name);
        response["workspaceRoot"] = json!(p.path);
        return Ok(response);
    }
    if let Some(account) = input["expectedAccountId"].as_str() {
        let rejected = || {
            error(
                "routeIdentity",
                "The signed-in account could not be verified before starting the operation.",
            )
        };
        if !input["host"]
            .as_str()
            .is_some_and(|h| h.eq_ignore_ascii_case("github.com"))
        {
            return Err(rejected());
        }
        gh.pin_credential().await.map_err(|_| rejected())?;
        if identity(&gh).await.map_err(|_| rejected())?["accountId"] != account {
            return Err(rejected());
        }
    }
    let commit = input["commit"].as_str();
    if !matches!(op, "diff" | "diffFileContents") && commit.is_some_and(|sha| !valid_sha(sha)) {
        return Err(error(op, "The named commit was not a commit sha."));
    }
    let number = input["number"]
        .as_u64()
        .filter(|n| *n > 0)
        .ok_or_else(|| error(op, "A pull request number is required."))?;
    if op == "artifacts" {
        return artifacts(&gh, named, number, input).await;
    }
    if op == "summary" && input["allowStale"] == false {
        return metadata(&gh, op, named, &p.id, number).await;
    }
    if matches!(op, "summary" | "detail") {
        // Detail reads are reused for a short time under the pinned credential,
        // keeping the cache per account after the validations above. A failed
        // pin falls back to an uncached read.
        let detail_key = if op == "detail" {
            if gh.pinned_token().is_none() {
                let _ = gh.pin_credential().await;
            }
            gh.pinned_token().map(|_| {
                let scope = state.pull_requests.diffs.scope(&(
                    gh.pinned_token(),
                    input["host"].as_str(),
                    input["expectedAccountId"].as_str(),
                ));
                (p.id.clone(), named.to_ascii_lowercase(), number, scope)
            })
        } else {
            None
        };
        if let Some(k) = &detail_key {
            if let Some(cached) = state.pull_requests.detail(k).await {
                return Ok(cached);
            }
        }
        let viewer = identity(&gh)
            .await
            .ok()
            .and_then(|v| v["accountId"].as_str().map(str::to_owned));
        let key = viewer.map(|v| (p.id.clone(), named.to_ascii_lowercase(), number, v));
        if op == "summary" && input["allowStale"] != false {
            if let Some(k) = &key {
                if let Some((when, cached)) = state.pull_requests.summaries.lock().await.get(k) {
                    if when.elapsed() < std::time::Duration::from_secs(15) {
                        return Ok(cached.clone());
                    }
                }
            }
        }
        let read_generation = state.pull_requests.read_generation();
        let result = if op == "detail" {
            detail::read(&gh, &p, op, named, number).await?
        } else {
            metadata(&gh, op, named, &p.id, number).await?
        };
        if let Some(k) = detail_key {
            state
                .pull_requests
                .remember_detail(k, &result, read_generation)
                .await;
        }
        if let Some(k) = key {
            state
                .pull_requests
                .remember(k, &result, op == "detail", read_generation)
                .await;
        }
        return Ok(result);
    }
    if op == "linkStack" {
        let found = gh
            .json(
                "GET",
                &format!("repos/{named}/stacks?pull_request={number}"),
                None,
            )
            .await
            .map_err(|f| failure(op, f))?;
        let Some(stack) = found.as_array().and_then(|v| v.first()) else {
            return Ok(Value::Null);
        };
        let n = stack["number"]
            .as_u64()
            .ok_or_else(|| failure(op, Failure::Invalid))?;
        let numbers = stack["pull_requests"]
            .as_array()
            .ok_or_else(|| failure(op, Failure::Invalid))?
            .iter()
            .map(|r| {
                r["number"]
                    .as_u64()
                    .ok_or_else(|| failure(op, Failure::Invalid))
            })
            .collect::<Result<Vec<_>, _>>()?;
        return Ok(
            json!({"number":n,"url":format!("https://github.com/{named}/stack/{n}"),"numbers":numbers}),
        );
    }
    if op == "stack" {
        return discussion::stack(&gh, named, number).await;
    }
    if op == "threadComments" {
        return discussion::comments(&gh, named, number, input).await;
    }
    if matches!(op, "filesViewed" | "setFilesViewed" | "changeBreakdown") {
        return files::run(&gh, named, number, op, input).await;
    }
    if op == "runAction" {
        state.pull_requests.clear(&p.id, named, number).await;
        let clean = if matches!(
            input["action"].as_str(),
            Some("merge" | "enable-auto-merge")
        ) {
            let settings = state
                .settings
                .internal()
                .map_err(|_| error(op, "Could not read merge settings."))?;
            crate::title_generation::project_setting(&settings, &p.id, "removeAgentCreditsOnMerge")
                == true
        } else {
            false
        };
        let result = actions::run(
            &state.pull_requests,
            &mut gh,
            &p.id,
            named,
            number,
            input,
            clean,
        )
        .await;
        state.pull_requests.clear(&p.id, named, number).await;
        return result;
    }
    if op == "checks" {
        return detail::read(&gh, &p, op, named, number).await;
    }
    if op == "rerunChecks" {
        return rerun::run(&state.pull_requests, &gh, &p, named, number, input).await;
    }
    if op == "checkLogs" {
        return detail::logs(&gh, named, number, input).await;
    }
    if review::handles(op) {
        let result = review::run(&state.pull_requests, &gh, op, named, number, input).await;
        if !matches!(op, "labelCandidates" | "reviewerCandidates") {
            state.pull_requests.clear(&p.id, named, number).await;
        }
        return result;
    }
    if op == "preview" {
        return metadata(&gh, op, named, &p.id.to_string(), number).await;
    }
    let activity = async {
        let pinned = gh.pinned_token().is_some() || gh.pin_credential().await.is_ok();
        let load = activity::read(&gh, named, number);
        if !pinned {
            return load.await;
        }
        let scope = state.pull_requests.diffs.scope(&(
            gh.pinned_token(),
            input["host"].as_str(),
            input["expectedAccountId"].as_str(),
        ));
        state
            .pull_requests
            .activity
            .read(&p.id, named, number, scope, load)
            .await
    };
    if op == "activity" {
        return activity.await;
    }
    let resolved = listed_commit(op, input, activity).await?;
    let input = resolved.as_ref().unwrap_or(input);
    if op == "diff" && (gh.pinned_token().is_some() || gh.pin_credential().await.is_ok()) {
        let scope = state.pull_requests.diffs.scope(&gh.pinned_token());
        return state
            .pull_requests
            .diffs
            .read(
                &p.id,
                named,
                number,
                scope,
                input,
                diff(&gh, named, number, op, input),
            )
            .await;
    }
    diff(&gh, named, number, op, input).await
}

async fn diff(gh: &Github<'_>, named: &str, number: u64, op: &str, input: &Value) -> Reply {
    let commit = input["commit"].as_str();
    let repo = format!("repos/{named}");
    let target = match commit {
        Some(sha) => format!("{repo}/commits/{sha}"),
        None => format!("{repo}/pulls/{number}"),
    };
    let files = if commit.is_some() {
        target.clone()
    } else {
        format!("{target}/files")
    };
    if op == "diffFileContents" {
        return contents(gh, input, &repo, &target, &files).await;
    }
    let page = |page, readable| files_page(gh, &files, page, commit.is_some(), readable);
    if let Some(path) = input["path"].as_str() {
        let data = gh
            .request("GET", &target, "application/vnd.github.diff", None)
            .await
            .map_err(|f| failure(op, f))?;
        if data.len() > 32 * 1024 * 1024 {
            return Err(error(
                op,
                &format!("The diff for {path} is too large to load."),
            ));
        }
        let patch = String::from_utf8_lossy(&data);
        let mut positions = patch
            .match_indices("diff --git ")
            .filter_map(|(i, _)| (i == 0 || patch.as_bytes()[i - 1] == b'\n').then_some(i))
            .collect::<Vec<_>>();
        positions.push(patch.len());
        for pair in positions.windows(2) {
            let section = &patch[pair[0]..pair[1]];
            let headers = section.split_once("\n@@").map(|p| p.0).unwrap_or(section);
            let name = quote_path(&format!("b/{path}"));
            let old = quote_path(&format!("a/{path}"));
            let new_line = format!("+++ {name}");
            let old_line = format!("--- {old}");
            let ren = format!("rename to {}", quote_path(path));
            if headers.lines().any(|line| line == new_line || line == ren)
                || (headers.lines().any(|l| l == "+++ /dev/null")
                    && headers.lines().any(|l| l == old_line))
                || headers.lines().next() == Some(&format!("diff --git {old} {name}"))
            {
                return Ok(json!({"patch":truncate(section),"truncated":false,"nextCursor":null}));
            }
        }
        return Err(error(
            op,
            &format!("GitHub's diff does not include {path}."),
        ));
    }
    if let Some(cursor) = input["cursor"].as_str() {
        let n = cursor
            .parse::<usize>()
            .ok()
            .filter(|p| *p > 0 && cursor.len() <= 7 && p.to_string() == cursor)
            .ok_or_else(|| {
                error(
                    op,
                    "The diff cursor was not one this pull request handed out.",
                )
            })?;
        return page(n, false).await;
    }
    if commit.is_some() {
        return page(1, true).await;
    }
    match gh
        .request("GET", &target, "application/vnd.github.diff", None)
        .await
    {
        Ok(raw) if raw.len() <= 8 * 1024 * 1024 => {
            Ok(json!({"patch":String::from_utf8_lossy(&raw),"truncated":false,"nextCursor":null}))
        }
        Ok(_) => page(1, true).await,
        Err(e @ Failure::Refused) => page(1, false).await.map_err(|_| failure(op, e)),
        Err(e) => Err(failure(op, e)),
    }
}

fn truncate(section: &str) -> String {
    let mut hunk = false;
    section
        .split('\n')
        .map(|line| {
            hunk |= line.starts_with("@@");
            if !hunk || line.len() <= 1001 {
                return line.to_owned();
            }
            let units = line.encode_utf16().collect::<Vec<_>>();
            if units.len() <= 1001 {
                return line.to_owned();
            }
            let digits = (units.len() - 1001).to_string();
            let mut number = String::new();
            for (i, c) in digits.chars().enumerate() {
                if i > 0 && (digits.len() - i) % 3 == 0 {
                    number.push(',')
                }
                number.push(c)
            }
            format!(
                "{} …[{number} more characters]",
                String::from_utf16_lossy(&units[..1001])
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}
fn quote_path(s: &str) -> String {
    let mut result = String::new();
    for c in s.chars() {
        match c {
            '"' => result.push_str("\\\""),
            '\\' => result.push_str("\\\\"),
            '\x07' => result.push_str("\\a"),
            '\x08' => result.push_str("\\b"),
            '\t' => result.push_str("\\t"),
            '\n' => result.push_str("\\n"),
            '\x0b' => result.push_str("\\v"),
            '\x0c' => result.push_str("\\f"),
            '\r' => result.push_str("\\r"),
            c if c < ' ' || c == '\x7f' => result.push_str(&format!("\\{:03o}", c as u32)),
            c => result.push(c),
        }
    }
    if result == s {
        result
    } else {
        format!("\"{result}\"")
    }
}

async fn file_rows(
    gh: &Github<'_>,
    url: &str,
    page: usize,
    commit: bool,
) -> Result<Vec<Value>, Failure> {
    let mut v = gh
        .json("GET", &format!("{url}?per_page=30&page={page}"), None)
        .await?;
    if commit {
        v = v["files"].take();
        if v.is_null() {
            return Ok(Vec::new());
        }
    }
    match v {
        Value::Array(rows) => Ok(rows),
        _ => Err(Failure::Invalid),
    }
}

async fn files_page(
    gh: &Github<'_>,
    url: &str,
    page: usize,
    commit: bool,
    readable: bool,
) -> Reply {
    let rows = file_rows(gh, url, page, commit)
        .await
        .map_err(|e| failure("diff", e))?;
    let mut patch = String::new();
    let mut omitted = Vec::new();
    for file in &rows {
        let Some(name) = file["filename"].as_str() else {
            continue;
        };
        let kind = file["status"].as_str().unwrap_or_default();
        let old = if kind == "renamed" {
            file["previous_filename"].as_str().unwrap_or(name)
        } else {
            name
        };
        let (old_path, new_path) = (
            quote_path(&format!("a/{old}")),
            quote_path(&format!("b/{name}")),
        );
        let hunks = file["patch"].as_str().unwrap_or("");
        let adds = file["additions"].as_u64().unwrap_or(0);
        let dels = file["deletions"].as_u64().unwrap_or(0);
        let changed = adds > 0 || dels > 0;
        if changed && hunks.is_empty() {
            omitted.push(json!({"path":name,"additions":adds,"deletions":dels}))
        }
        patch.push_str(&format!("diff --git {old_path} {new_path}\n"));
        match kind {
            "added" => patch.push_str("new file mode 100644\n"),
            "removed" => patch.push_str("deleted file mode 100644\n"),
            "renamed" => patch.push_str(&format!(
                "similarity index {}%\nrename from {}\nrename to {}\n",
                if changed || !hunks.is_empty() { 0 } else { 100 },
                quote_path(old),
                quote_path(name)
            )),
            _ => (),
        }
        patch.push_str(&format!(
            "--- {}\n+++ {}\n",
            if kind == "added" {
                "/dev/null"
            } else {
                &old_path
            },
            if kind == "removed" {
                "/dev/null"
            } else {
                &new_path
            }
        ));
        patch.push_str(hunks);
        if !hunks.is_empty() && !hunks.ends_with('\n') {
            patch.push('\n')
        }
    }
    let mut result = json!({"patch":patch,"truncated":!omitted.is_empty(),"nextCursor":(rows.len()>=30).then(||(page+1).to_string())});
    if !omitted.is_empty() {
        result["omittedFileStats"] = json!(omitted)
    }
    if readable {
        result["withheldFilesReadable"] = json!(true)
    }
    Ok(result)
}

async fn contents(gh: &Github<'_>, input: &Value, repo: &str, target: &str, files: &str) -> Reply {
    let op = "diffFileContents";
    let fail = |f| failure(op, f);
    let missing = || json!({"_tag":"PullRequestOperationError","operation":op,"detail":"This file is not part of the change request.","reason":"not-found"});
    let new = input["newPath"].as_str().ok_or_else(missing)?;
    let old = input["oldPath"].as_str().ok_or_else(missing)?;
    let kind = input["changeType"].as_str().ok_or_else(missing)?;
    let commit = input["commit"].as_str();
    let mut page = 1;
    loop {
        let rows = file_rows(gh, files, page, commit.is_some())
            .await
            .map_err(fail)?;
        if rows.iter().any(|r| {
            let name = r["filename"].as_str();
            match (kind, r["status"].as_str()) {
                ("new", Some("added")) => name == Some(new),
                ("deleted", Some("removed")) => name == Some(old),
                ("change", Some("modified" | "changed")) => name == Some(old) && name == Some(new),
                ("rename-pure" | "rename-changed", Some("renamed")) => {
                    name == Some(new) && r["previous_filename"].as_str() == Some(old)
                }
                _ => false,
            }
        }) {
            break;
        }
        if rows.len() < 30 || page >= 100 {
            return Err(missing());
        }
        page += 1;
    }
    let refs = gh.json("GET", target, None).await.map_err(fail)?;
    let mut base = if commit.is_none() {
        refs["base"]["sha"].as_str()
    } else {
        refs["parents"][0]["sha"].as_str()
    }
    .unwrap_or("")
    .to_owned();
    let head = if commit.is_none() {
        refs["head"]["sha"].as_str()
    } else {
        refs["sha"].as_str()
    }
    .unwrap_or("");
    if !valid_sha(head)
        || !(valid_sha(&base) || commit.is_some() && kind == "new" && base.is_empty())
    {
        let msg = match commit {
            Some(c) => format!("Commit {c} reported no usable revisions for this file."),
            None => format!(
                "Pull request #{} reported no usable base and head revisions.",
                input["number"]
            ),
        };
        return Err(error(op, &msg));
    }
    if commit.is_none() && kind != "new" {
        if let Ok(v) = gh
            .json(
                "GET",
                &format!("{repo}/compare/{base}...{head}?per_page=1&page=2"),
                None,
            )
            .await
        {
            if let Some(sha) = v["merge_base_commit"]["sha"]
                .as_str()
                .filter(|s| valid_sha(s))
            {
                base = sha.to_owned()
            }
        }
    }
    async fn read(gh: &Github<'_>, repo: &str, rev: &str, path: &str) -> Result<String, Value> {
        let op = "diffFileContents";
        if path.split('/').any(|p| matches!(p, "" | "." | "..")) {
            return Err(error(op, "Invalid file path."));
        }
        let mut encoded = String::new();
        for b in path.bytes() {
            if b.is_ascii_alphanumeric() || b"/-_.!~*'()".contains(&b) {
                encoded.push(b as char)
            } else {
                encoded.push_str(&format!("%{b:02X}"))
            }
        }
        let bytes = gh
            .request(
                "GET",
                &format!("{repo}/contents/{encoded}?ref={rev}"),
                "application/vnd.github.raw+json",
                None,
            )
            .await
            .map_err(|e| failure(op, e))?;
        if bytes.len() > 1024 * 1024 {
            return Err(error(
                op,
                &format!("The diff file '{path}' exceeds the 1 MB expansion limit."),
            ));
        }
        let binary = || error(op, &format!("The diff file '{path}' is binary."));
        if bytes.contains(&0) {
            return Err(binary());
        }
        String::from_utf8(bytes).map_err(|_| binary())
    }
    let before = if kind == "new" {
        String::new()
    } else {
        read(gh, repo, &base, old).await?
    };
    let after = if kind == "deleted" {
        String::new()
    } else {
        read(gh, repo, head, new).await?
    };
    Ok(json!({"oldContents":before,"newContents":after}))
}

async fn identity(gh: &Github<'_>) -> Reply {
    let value = gh.json("GET", "user", None).await.map_err(|e| {
        let mut err = failure("routeIdentity", e);
        if e == Failure::Auth {
            let host = gh.host();
            err["requirement"] = json!(format!(
                "No GitHub credential for {host}: run `gh auth login --hostname {host}`."
            ));
        }
        err
    })?;
    let invalid = || {
        error(
            "routeIdentity",
            "The signed-in account could not be verified.",
        )
    };
    let account = value["id"].as_u64().ok_or_else(invalid)?;
    let viewer = value["login"]
        .as_str()
        .filter(|v| !v.trim().is_empty())
        .ok_or_else(invalid)?;
    Ok(
        json!({"accountId":account.to_string(),"host":"github.com","provider":"github","viewer":viewer}),
    )
}

async fn metadata(gh: &Github<'_>, op: &str, repo: &str, project: &str, number: u64) -> Reply {
    let (owner, name) = repo.split_once('/').unwrap();
    let args = json!({"owner":owner,"name":name,"number":number});
    let summary = op == "summary";
    let time = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    let query = if summary {
        include_str!("pull_requests/PullRequestSummary.graphql")
    } else {
        include_str!("pull_requests/PullRequestPreview.graphql")
    };
    let raw = gh.graphql(query, args).await.map_err(|f| failure(op, f))?;
    let pr = &raw["repository"]["pullRequest"];
    if pr.is_null() {
        return Err(failure(op, Failure::NotFound));
    }
    let required = |key: &str| {
        pr[key]
            .as_str()
            .ok_or_else(|| failure(op, Failure::Invalid))
    };
    let title = required("title")?;
    let url = required("url")?;
    let state = match pr["state"].as_str() {
        _ if pr["mergedAt"].is_string() => "merged",
        Some("MERGED") => "merged",
        Some("CLOSED") => "closed",
        Some("OPEN") => "open",
        _ => return Err(failure(op, Failure::Invalid)),
    };
    let draft = pr["isDraft"]
        .as_bool()
        .ok_or_else(|| failure(op, Failure::Invalid))?;
    let raw_author = &pr["author"];
    let author = raw_author["login"].as_str().map(|login| {
        let mut a =
            json!({"login":login,"name":raw_author["name"],"avatarUrl":raw_author["avatarUrl"]});
        if summary
            && a["avatarUrl"].is_null()
            && login.len() <= 39
            && login
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphanumeric)
            && login
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-')
        {
            a["avatarUrl"] = json!(format!("https://github.com/{login}.png?size=80"))
        }
        if raw_author["__typename"] == "Bot" {
            a["isBot"] = json!(true)
        }
        a
    });
    if !summary {
        return Ok(
            json!({"projectId":project,"repository":repo,"number":number,"title":title,"url":url,"author":author,"state":state,"isDraft":draft,"createdAt":required("createdAt")?}),
        );
    }
    let decision = review_decision(pr);
    let checks = match pr["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["state"].as_str() {
        Some("SUCCESS") => Some("passing"),
        Some("FAILURE" | "ERROR") => Some("failing"),
        Some("PENDING" | "EXPECTED") => Some("pending"),
        _ => None,
    };
    let merge = match pr["mergeable"].as_str() {
        Some("MERGEABLE") => "mergeable",
        Some("CONFLICTING") => "conflicting",
        _ => "unknown",
    };
    let mut result = json!({"provider":"github","projectId":project,"repository":repo,"number":number,"title":title,"url":url,"state":state,"isDraft":draft,"headBranch":required("headRefName")?,"baseBranch":required("baseRefName")?,"closedAt":pr["closedAt"],"mergedAt":pr["mergedAt"],"updatedAt":required("updatedAt")?,"observedAt":time,"author":author,"additions":pr["additions"],"deletions":pr["deletions"],"changedFiles":pr["changedFiles"],"reviewDecision":decision,"checksState":checks,"mergeability":merge});
    if let Some(stack) = pr.get("stack") {
        result["stack"] = if !stack.is_null() && !pr["stackEntry"].is_null() {
            json!({"number":stack["number"],"position":pr["stackEntry"]["position"],"size":stack["size"],"base":stack["baseRefName"]})
        } else {
            Value::Null
        }
    }
    Ok(result)
}

fn review_decision(pr: &Value) -> Option<&'static str> {
    let mut decision = match pr["reviewDecision"].as_str() {
        Some("APPROVED") => Some("approved"),
        Some("CHANGES_REQUESTED") => Some("changes-requested"),
        Some("REVIEW_REQUIRED") => Some("review-required"),
        _ => None,
    };
    if !matches!(decision, Some("approved" | "changes-requested")) {
        // A later comment can replace a verdict in latestReviews, while
        // latestOpinionatedReviews omits reviewers without push access.
        let reviews = ["latestReviews", "latestOpinionatedReviews"]
            .into_iter()
            .filter_map(|field| pr[field]["nodes"].as_array())
            .flatten()
            .filter(|r| r["isMinimized"] != true)
            .filter_map(|r| r["state"].as_str())
            .collect::<Vec<_>>();
        if reviews.contains(&"CHANGES_REQUESTED") {
            decision = Some("changes-requested")
        } else if decision.is_none() && reviews.contains(&"APPROVED") {
            decision = Some("approved")
        }
    }
    decision
}

// The list carries a revision, never the HTML itself. A later request must
// still name the revision shown to the user before we send that document.
async fn artifacts(gh: &Github<'_>, repo: &str, number: u64, input: &Value) -> Reply {
    let page = input["page"]
        .as_u64()
        .filter(|p| *p > 0)
        .ok_or_else(|| error("artifacts", "A page number is required."))?;
    let mut path = format!("repos/{repo}/pulls/{number}/artifacts?per_page=5&page={page}");
    if let Some(sha) = input["headSha"].as_str() {
        path.push_str("&commit_oid=");
        path.extend(url::form_urlencoded::byte_serialize(sha.trim().as_bytes()));
    }
    let bytes = gh
        .request_options("GET", &path, "application/vnd.github+json", None, true)
        .await
        .map_err(|e| failure("artifacts", e.kind))?;
    let invalid = || failure("artifacts", Failure::Invalid);
    let text = std::str::from_utf8(&bytes).map_err(|_| invalid())?;
    let (headers, body) = text
        .split_once("\r\n\r\n")
        .or_else(|| text.split_once("\n\n"))
        .ok_or_else(invalid)?;
    if body.len() > 64 * 1024 * 1024 {
        return Err(invalid());
    }
    let next = headers.lines().any(|line| {
        line.split_once(':')
            .is_some_and(|(k, v)| k.eq_ignore_ascii_case("link") && v.contains("rel=\"next\""))
    });
    let rows: Vec<Value> = serde_json::from_str(body).map_err(|_| invalid())?;
    let mut out = json!({"items":[],"hasNextPage":next});
    if input.get("html").is_some() {
        out["html"] = Value::Null;
    }
    let mut items = Vec::new();
    for row in rows {
        let body = row["body"].as_str().ok_or_else(invalid)?;
        let number = row["number"]
            .as_u64()
            .filter(|n| *n > 0)
            .ok_or_else(invalid)?;
        let updated = row["updated_at"].as_str().ok_or_else(invalid)?;
        let name = row["name"].as_str().ok_or_else(invalid)?;
        let kind = row["type"].as_str().ok_or_else(invalid)?;
        let html = kind == "embedded_html" && body.len() <= 2 * 1024 * 1024;
        if let Some(request) = input.get("html") {
            if html && request["number"] == number && request["updatedAt"] == updated {
                out["html"] = json!(body);
            }
        } else {
            let markdown =
                (kind == "generic" && body.encode_utf16().count() <= 65536).then_some(body);
            let mut item = json!({"number":number,"name":name,"author":row["updated_by_actor"]["login"],"commitSha":row["commit_oid"],"markdown":markdown});
            item["htmlUpdatedAt"] = json!(html.then_some(updated));
            items.push(item);
        }
    }
    out["items"] = Value::Array(items);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW_MS: i64 = 1_765_000_000_000;

    fn scope(number: u64) -> ReportedScope {
        ("p1".into(), "github.com".into(), "acme/web".into(), number)
    }

    #[test]
    fn latest_comment_does_not_displace_a_verdict_and_hidden_reviews_do_not_count() {
        let mut pr = json!({"latestReviews": {"nodes": [{"state":"COMMENTED"}]},
            "latestOpinionatedReviews": {"nodes": [{"state":"CHANGES_REQUESTED"}]}});
        assert_eq!(review_decision(&pr), Some("changes-requested"));
        pr["reviewDecision"] = json!("APPROVED");
        assert_eq!(review_decision(&pr), Some("approved"));
        pr["reviewDecision"] = Value::Null;
        pr["latestOpinionatedReviews"]["nodes"][0]["isMinimized"] = json!(true);
        assert_eq!(review_decision(&pr), None);
    }

    #[test]
    fn reported_states_deduplicate_without_dropping_draft_changes() {
        let mut reports = ReportedStates::default();
        let mut acted = Vec::new();
        for is_draft in [
            Some(true),
            Some(true),
            Some(false),
            Some(false),
            Some(true),
            None,
            None,
        ] {
            acted.push(reports.note(scope(1), "open", is_draft, NOW_MS));
        }
        assert_eq!(acted, vec![true, false, true, false, true, true, false]);
        assert!(reports.note(scope(2), "open", None, NOW_MS));
        assert!(!reports.note(
            scope(1),
            "open",
            None,
            NOW_MS + REPORTED_STATE_DEDUPE_MS - 1
        ));
        assert!(reports.note(scope(1), "open", None, NOW_MS + REPORTED_STATE_DEDUPE_MS));
        assert!(reports.note(
            scope(1),
            "merged",
            None,
            NOW_MS + REPORTED_STATE_DEDUPE_MS + 1
        ));
    }

    #[test]
    fn reported_states_stay_bounded() {
        let mut reports = ReportedStates::default();
        for number in 1..=(REPORTED_STATE_LIMIT as u64 + 1) {
            assert!(reports.note(scope(number), "open", None, NOW_MS));
        }
        assert_eq!(reports.entries.len(), REPORTED_STATE_LIMIT);
        assert!(!reports.entries.contains_key(&scope(1)));
        assert!(reports
            .entries
            .contains_key(&scope(REPORTED_STATE_LIMIT as u64 + 1)));
    }

    #[tokio::test]
    async fn report_state_validates_the_payload_before_touching_a_project() {
        let root =
            std::env::temp_dir().join(format!("t3-report-state-{}", crate::platform::uuid_v4()));
        let state = AppState::new(&root, vec![]).await.unwrap();
        let reference = json!({"projectId":"missing", "repository":"acme/web", "number":1});
        let error = report_state(&state, &json!({"reference": reference, "state": "bogus"}))
            .await
            .unwrap_err();
        assert_eq!(error["_tag"], "Die", "{error}");
        assert!(error["defect"].as_str().unwrap().contains("[\"state\"]"));
        let error = report_state(&state, &json!({"state":"open"}))
            .await
            .unwrap_err();
        assert!(error["defect"]
            .as_str()
            .unwrap()
            .contains("[\"reference\"]"));
        let error = report_state(
            &state,
            &json!({"reference": {"projectId":"missing", "repository":"acme/web", "number":0}, "state": "open"}),
        )
        .await
        .unwrap_err();
        assert!(error["defect"]
            .as_str()
            .unwrap()
            .contains("[\"reference\"][\"number\"]"));
        for (reference, defect) in [
            (
                json!({"projectId":"missing","repository":"acme/web","number":1,"host":null}),
                "Expected string\n  at [\"reference\"][\"host\"]",
            ),
            (
                json!({"projectId":"missing","repository":"acme/web","number":1,"host":"  "}),
                "Expected a non-blank string\n  at [\"reference\"][\"host\"]",
            ),
            (
                json!({"projectId":"missing","repository":"acme/web","number":1,"expectedAccountId":null}),
                "Expected string\n  at [\"reference\"][\"expectedAccountId\"]",
            ),
            (
                json!({"projectId":"missing","repository":"acme/web","number":1,"expectedAccountId":" "} ),
                "Expected a non-blank string\n  at [\"reference\"][\"expectedAccountId\"]",
            ),
            (
                json!({"projectId":"missing","repository":"acme/web","number":1,"allowStale":null}),
                "Expected boolean\n  at [\"reference\"][\"allowStale\"]",
            ),
            (
                json!({"projectId":"missing","repository":"acme/web","number":1,"allowStale":"true"}),
                "Expected boolean\n  at [\"reference\"][\"allowStale\"]",
            ),
            (
                json!({"projectId":"missing","repository":"acme/web","number":1.5}),
                "Expected an integer\n  at [\"reference\"][\"number\"]",
            ),
            (
                json!({"projectId":"missing","repository":"acme/web","number":"1"}),
                "Expected number\n  at [\"reference\"][\"number\"]",
            ),
        ] {
            let error = report_state(&state, &json!({"reference": reference, "state": "open"}))
                .await
                .unwrap_err();
            assert_eq!(error["defect"], defect, "{error}");
        }
        let error = report_state(&state, &json!({"reference": reference, "state": "open"}))
            .await
            .unwrap_err();
        assert_eq!(error["_tag"], "PullRequestUnavailableError", "{error}");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn report_state_records_and_dedupes_unmatched_links() {
        let root =
            std::env::temp_dir().join(format!("t3-report-state-{}", crate::platform::uuid_v4()));
        let state = AppState::new(&root, vec![]).await.unwrap();
        let id = crate::platform::uuid_v4().to_string();
        state.store.write().await.projects.insert(
            id.clone(),
            crate::Project {
                id: id.clone(),
                name: "Example".into(),
                path: root.join("repo").to_string_lossy().into_owned(),
                created_at: 1,
            },
        );
        let input = json!({
            "reference": {"projectId":id,"host":"github.com","repository":"acme/web","number":7,
                "expectedAccountId":"101","allowStale":true},
            "state": "open",
            "isDraft": true
        });
        let reply = crate::rpc::dispatch(&state, "pullRequests.reportState", &input).await;
        assert!(
            matches!(&reply, crate::rpc_protocol::Reply::Success(value) if value.is_null()),
            "{reply:?}"
        );
        {
            let reports = state.pull_requests.reports.lock().await;
            assert_eq!(reports.entries.len(), 1);
            let entry = reports
                .entries
                .get(&(id.clone(), "github.com".into(), "acme/web".into(), 7))
                .unwrap();
            assert_eq!(entry.state, "open");
            assert_eq!(entry.is_draft, Some(true));
        }
        assert_eq!(report_state(&state, &input).await.unwrap(), Value::Null);
        let mut next = input.clone();
        next["isDraft"] = json!(false);
        assert_eq!(report_state(&state, &next).await.unwrap(), Value::Null);
        {
            let reports = state.pull_requests.reports.lock().await;
            assert_eq!(reports.entries.len(), 1);
            let entry = reports
                .entries
                .get(&(id.clone(), "github.com".into(), "acme/web".into(), 7))
                .unwrap();
            assert_eq!(entry.is_draft, Some(false));
        }
        let mut unsupported = input;
        unsupported["reference"]["host"] = json!("gitlab.com");
        let error = report_state(&state, &unsupported).await.unwrap_err();
        assert_eq!(error["_tag"], "PullRequestUnavailableError", "{error}");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn review_guide_reuses_a_short_lived_detail_read_until_invalidated() {
        use std::os::unix::fs::PermissionsExt;

        let root =
            std::env::temp_dir().join(format!("t3-guide-cache-{}", crate::platform::uuid_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let state = AppState::new(&root, vec![]).await.unwrap();
        let id = crate::platform::uuid_v4().to_string();
        state.store.write().await.projects.insert(
            id.clone(),
            crate::Project {
                id: id.clone(),
                name: "Example".into(),
                path: root.to_string_lossy().into_owned(),
                created_at: 1,
            },
        );
        let fake = root.join("gh");
        std::fs::write(
            &fake,
            r#"#!/bin/sh
set -eu
printf '%s\n' "$*" >> calls
if [ "$1" = auth ]; then printf fixture-token; exit 0; fi
test "$1" = api && test "$2" = --hostname && test "$3" = github.com
for endpoint do :; done
case "$endpoint" in
  user) printf '%s' '{"id":72,"login":"demo"}' ;;
  graphql)
    cat >/dev/null
    printf '%s' '{"data":{"repository":{"mergeCommitAllowed":true,"squashMergeAllowed":true,"rebaseMergeAllowed":true,"autoMergeAllowed":false,"viewerPermission":"WRITE","pullRequest":{"number":7,"title":"A pull request","url":"https://github.com/example/proj/pull/7","body":"","state":"CLOSED","isDraft":false,"mergeable":"MERGEABLE","reviewDecision":null,"additions":1,"deletions":0,"changedFiles":1,"createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-01-01T00:00:00Z","mergedAt":null,"closedAt":"2026-01-02T00:00:00Z","headRefName":"feature","baseRefName":"main","headRefOid":"0123456789abcdef0123456789abcdef01234567","isCrossRepository":false,"headRepositoryOwner":{"__typename":"User","login":"example"},"author":{"__typename":"User","login":"demo","avatarUrl":null},"baseRef":{"compare":null},"labels":{"nodes":[]},"reviewRequests":{"nodes":[]},"commits":{"nodes":[{"commit":{"statusCheckRollup":{"contexts":{"nodes":[],"pageInfo":{"hasNextPage":false,"endCursor":null}}}}}]},"latestReviews":{"nodes":[]}}}}}' ;;
  *) exit 1 ;;
esac
"#,
        )
        .unwrap();
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o700)).unwrap();
        state.issues.lock().await.gh = fake;
        let input = json!({
            "projectId": id,
            "host": "github.com",
            "repository": "example/proj",
            "number": 7
        });
        let api_calls = || {
            std::fs::read_to_string(root.join("calls"))
                .unwrap_or_default()
                .lines()
                .filter(|line| line.starts_with("api "))
                .count()
        };

        let first = crate::provider_rpc::dispatch(&state, "pullRequests.reviewGuide", &input)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first["guide"], Value::Null);
        assert_eq!(
            first["currentHeadSha"],
            "0123456789abcdef0123456789abcdef01234567"
        );
        let calls = api_calls();
        assert!(calls > 0);

        let again = crate::provider_rpc::dispatch(&state, "pullRequests.reviewGuide", &input)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(again, first);
        assert_eq!(api_calls(), calls);
        let detail = crate::provider_rpc::dispatch(&state, "pullRequests.detail", &input)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(detail["headSha"], first["currentHeadSha"]);
        assert_eq!(api_calls(), calls);

        // Validation still runs before a cached answer is served.
        let mut wrong_account = input.clone();
        wrong_account["expectedAccountId"] = json!("101");
        let error = crate::provider_rpc::dispatch(&state, "pullRequests.detail", &wrong_account)
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error["operation"], "routeIdentity");
        let mut wrong_host = input.clone();
        wrong_host["host"] = json!("gitlab.com");
        let error = crate::provider_rpc::dispatch(&state, "pullRequests.detail", &wrong_host)
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error["_tag"], "PullRequestUnavailableError");
        let mut missing = input.clone();
        missing["projectId"] = json!("missing");
        let error = crate::provider_rpc::dispatch(&state, "pullRequests.detail", &missing)
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error["_tag"], "PullRequestUnavailableError");

        let invalidated = crate::rpc::dispatch(
            &state,
            "pullRequests.invalidate",
            &json!({"reference": input}),
        )
        .await;
        assert!(
            matches!(invalidated, crate::rpc_protocol::Reply::Success(ref value) if value.is_null()),
            "{invalidated:?}"
        );
        let refreshed = crate::provider_rpc::dispatch(&state, "pullRequests.detail", &input)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(refreshed["headSha"], detail["headSha"]);
        assert!(api_calls() > calls);
        drop(state);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn an_in_flight_detail_read_does_not_repopulate_the_cache_after_invalidation() {
        use std::os::unix::fs::PermissionsExt;

        let root =
            std::env::temp_dir().join(format!("t3-detail-race-{}", crate::platform::uuid_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let state = AppState::new(&root, vec![]).await.unwrap();
        let id = crate::platform::uuid_v4().to_string();
        state.store.write().await.projects.insert(
            id.clone(),
            crate::Project {
                id: id.clone(),
                name: "Example".into(),
                path: root.to_string_lossy().into_owned(),
                created_at: 1,
            },
        );
        let response = |head: &str| {
            json!({"data":{"repository":{
                "mergeCommitAllowed":true,"squashMergeAllowed":true,"rebaseMergeAllowed":true,
                "autoMergeAllowed":false,"viewerPermission":"WRITE",
                "pullRequest":{
                    "number":7,"title":"A pull request",
                    "url":"https://github.com/example/proj/pull/7","body":"",
                    "state":"CLOSED","isDraft":false,"mergeable":"MERGEABLE","reviewDecision":null,
                    "additions":1,"deletions":0,"changedFiles":1,
                    "createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-01-01T00:00:00Z",
                    "mergedAt":null,"closedAt":"2026-01-02T00:00:00Z",
                    "headRefName":"feature","baseRefName":"main","headRefOid":head,
                    "isCrossRepository":false,"headRepositoryOwner":{"__typename":"User","login":"example"},
                    "author":{"__typename":"User","login":"demo","avatarUrl":null},
                    "baseRef":{"compare":null},"labels":{"nodes":[]},"reviewRequests":{"nodes":[]},
                    "commits":{"nodes":[{"commit":{"statusCheckRollup":{"contexts":{"nodes":[],"pageInfo":{"hasNextPage":false,"endCursor":null}}}}}]},
                    "latestReviews":{"nodes":[]}
                }
            }}})
        };
        let stale_file = root.join("stale.json");
        let fresh_file = root.join("fresh.json");
        std::fs::write(
            &stale_file,
            response("1111111111111111111111111111111111111111").to_string(),
        )
        .unwrap();
        std::fs::write(
            &fresh_file,
            response("2222222222222222222222222222222222222222").to_string(),
        )
        .unwrap();
        let fake = root.join("gh");
        std::fs::write(
            &fake,
            format!(
                "#!/bin/sh\nset -eu\nif [ \"$1\" = auth ]; then printf fixture-token; exit 0; fi\ntest \"$1\" = api && test \"$2\" = --hostname && test \"$3\" = github.com\nfor endpoint do :; done\ncase \"$endpoint\" in\n  user) printf '%s' '{{\"id\":72,\"login\":\"demo\"}}' ;;\n  graphql)\n    cat >/dev/null\n    n=1\n    if [ -f count ]; then n=$(( $(cat count) + 1 )); fi\n    printf '%s' \"$n\" > count\n    if [ -f hold ]; then while [ -f hold ]; do sleep 0.01; done; fi\n    if [ \"$n\" = 1 ]; then cat \"{}\"; else cat \"{}\"; fi ;;\n  *) exit 1 ;;\nesac\n",
                stale_file.display(),
                fresh_file.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o700)).unwrap();
        state.issues.lock().await.gh = fake;
        let input = json!({
            "projectId": id,
            "host": "github.com",
            "repository": "example/proj",
            "number": 7
        });
        let count = || {
            std::fs::read_to_string(root.join("count"))
                .ok()
                .and_then(|text| text.trim().parse::<usize>().ok())
                .unwrap_or(0)
        };
        let read = || {
            let state = state.clone();
            let input = input.clone();
            tokio::spawn(async move {
                crate::provider_rpc::dispatch(&state, "pullRequests.detail", &input)
                    .await
                    .unwrap()
                    .unwrap()
            })
        };
        let wait_for_read_started = |count: usize| {
            let root = root.clone();
            async move {
                let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
                loop {
                    let started = std::fs::read_to_string(root.join("count"))
                        .ok()
                        .and_then(|text| text.trim().parse::<usize>().ok())
                        .unwrap_or(0)
                        >= count;
                    if started {
                        break;
                    }
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "the detail read did not start"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            }
        };

        // clear() while a detail read is in flight: the stale answer reaches
        // the caller, but does not enter the cache.
        std::fs::write(root.join("hold"), b"").unwrap();
        let task = read();
        wait_for_read_started(1).await;
        state.pull_requests.clear(&id, "example/proj", 7).await;
        std::fs::remove_file(root.join("hold")).unwrap();
        let stale = task.await.unwrap();
        assert_eq!(stale["headSha"], "1111111111111111111111111111111111111111");
        assert!(state.pull_requests.details.lock().await.is_empty());
        assert!(state.pull_requests.summaries.lock().await.is_empty());

        let fresh = crate::provider_rpc::dispatch(&state, "pullRequests.detail", &input)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fresh["headSha"], "2222222222222222222222222222222222222222");
        assert_eq!(count(), 2);
        assert!(!state.pull_requests.summaries.lock().await.is_empty());
        assert_eq!(
            crate::provider_rpc::dispatch(&state, "pullRequests.detail", &input)
                .await
                .unwrap()
                .unwrap(),
            fresh
        );
        assert_eq!(count(), 2);

        // forget() while a detail read is in flight behaves the same way; a
        // read started after it is cached and reused.
        let reference = json!({"projectId":id,"repository":"example/proj","number":7});
        state.pull_requests.forget(Some(&reference)).await;
        std::fs::write(root.join("hold"), b"").unwrap();
        let task = read();
        wait_for_read_started(3).await;
        state.pull_requests.forget(Some(&reference)).await;
        std::fs::remove_file(root.join("hold")).unwrap();
        let stale = task.await.unwrap();
        assert_eq!(stale["headSha"], "2222222222222222222222222222222222222222");
        assert!(state.pull_requests.details.lock().await.is_empty());
        assert!(state.pull_requests.summaries.lock().await.is_empty());
        let fresh_again = crate::provider_rpc::dispatch(&state, "pullRequests.detail", &input)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fresh_again["headSha"], fresh["headSha"]);
        assert_eq!(count(), 4);
        assert_eq!(
            crate::provider_rpc::dispatch(&state, "pullRequests.detail", &input)
                .await
                .unwrap()
                .unwrap(),
            fresh_again
        );
        assert_eq!(count(), 4);

        // A summary-only read reuses the summary a detail read stored, and a
        // summary-only read in flight across clear() does not refill either cache.
        let summary = crate::provider_rpc::dispatch(&state, "pullRequests.summary", &input)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(summary["title"], "A pull request");
        assert_eq!(summary["state"], "closed");
        assert_eq!(count(), 4);
        state.pull_requests.clear(&id, "example/proj", 7).await;
        assert!(state.pull_requests.details.lock().await.is_empty());
        assert!(state.pull_requests.summaries.lock().await.is_empty());
        std::fs::write(root.join("hold"), b"").unwrap();
        let summary_state = state.clone();
        let summary_input = input.clone();
        let summary_task = tokio::spawn(async move {
            crate::provider_rpc::dispatch(&summary_state, "pullRequests.summary", &summary_input)
                .await
                .unwrap()
                .unwrap()
        });
        wait_for_read_started(5).await;
        state.pull_requests.clear(&id, "example/proj", 7).await;
        std::fs::remove_file(root.join("hold")).unwrap();
        let summary_stale = summary_task.await.unwrap();
        assert_eq!(summary_stale["title"], "A pull request");
        assert_eq!(summary_stale["state"], "closed");
        assert_eq!(count(), 5);
        assert!(state.pull_requests.details.lock().await.is_empty());
        assert!(state.pull_requests.summaries.lock().await.is_empty());
        let summary_fresh = crate::provider_rpc::dispatch(&state, "pullRequests.summary", &input)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(summary_fresh["title"], "A pull request");
        assert_eq!(summary_fresh["state"], "closed");
        assert_eq!(count(), 6);
        assert!(state.pull_requests.details.lock().await.is_empty());
        assert_eq!(
            crate::provider_rpc::dispatch(&state, "pullRequests.summary", &input)
                .await
                .unwrap()
                .unwrap(),
            summary_fresh
        );
        assert_eq!(count(), 6);
        drop(state);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn report_state_uses_the_projects_identity_for_a_hostless_github_reference() {
        let root =
            std::env::temp_dir().join(format!("t3-report-state-{}", crate::platform::uuid_v4()));
        let state = AppState::new(&root, vec![]).await.unwrap();
        let id = crate::platform::uuid_v4().to_string();
        let repo = root.join("repo");
        tokio::fs::create_dir_all(&repo).await.unwrap();
        for args in [
            vec!["-C", repo.to_str().unwrap(), "init", "--quiet"],
            vec![
                "-C",
                repo.to_str().unwrap(),
                "remote",
                "add",
                "origin",
                "git@github.com:me/fork.git",
            ],
            vec![
                "-C",
                repo.to_str().unwrap(),
                "remote",
                "add",
                "upstream",
                "git@github.com:org/project.git",
            ],
        ] {
            let output = tokio::process::Command::new("git")
                .args(args)
                .output()
                .await
                .unwrap();
            assert!(output.status.success(), "{output:?}");
        }
        state.store.write().await.projects.insert(
            id.clone(),
            crate::Project {
                id: id.clone(),
                name: "Example".into(),
                path: repo.to_string_lossy().into_owned(),
                created_at: 1,
            },
        );
        let report = |repository: &str, number: u64| {
            json!({
                "reference":{"projectId":id,"repository":repository,"number":number},
                "state":"open"
            })
        };
        // The project identity's primary remote (upstream) and same-host origin
        // fork are both the project's own repositories.
        assert_eq!(
            report_state(&state, &report("Org/Project", 7))
                .await
                .unwrap(),
            Value::Null
        );
        assert_eq!(
            report_state(&state, &report("me/fork", 8)).await.unwrap(),
            Value::Null
        );
        {
            let reports = state.pull_requests.reports.lock().await;
            assert!(reports.entries.contains_key(&(
                id.clone(),
                "github.com".into(),
                "org/project".into(),
                7
            )));
            assert!(reports.entries.contains_key(&(
                id.clone(),
                "github.com".into(),
                "me/fork".into(),
                8
            )));
        }
        let error = report_state(&state, &report("other/repo", 9))
            .await
            .unwrap_err();
        assert_eq!(error["operation"], "resolveRepository", "{error}");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn reported_scopes_use_the_projects_own_repositories() {
        let identity = json!({
            "canonicalKey":"github.com/Org/Project",
            "provider":"github",
            "displayName":"Org/Project",
            "origin":{
                "canonicalKey":"github.com/Me/Fork",
                "remoteUrl":"git@github.com:Me/Fork.git",
                "displayName":"Me/Fork"
            }
        });
        // Hostless references match the identity's primary (upstream) repository
        // and its same-host origin fork.
        assert_eq!(
            reported_scope(None, "Org/Project", None, Some(&identity)),
            Ok(("github.com".into(), "org/project".into()))
        );
        assert_eq!(
            reported_scope(None, "me/fork", None, Some(&identity)),
            Ok(("github.com".into(), "me/fork".into()))
        );
        let error = reported_scope(None, "other/repo", None, Some(&identity)).unwrap_err();
        assert_eq!(error["operation"], "resolveRepository", "{error}");
        let error = reported_scope(None, "Org/Project", None, None).unwrap_err();
        assert_eq!(error["_tag"], "PullRequestUnavailableError", "{error}");
        // An explicit GitHub host keeps its canonical spelling.
        assert_eq!(
            reported_scope(Some("GitHub.com"), "Acme/Web", None, None),
            Ok(("github.com".into(), "acme/web".into()))
        );

        let bitbucket = json!({
            "canonicalKey":"bitbucket.org/Example-Org/Example-Repo",
            "provider":"bitbucket",
            "displayName":"Example-Org/Example-Repo",
            "origin":{
                "canonicalKey":"altssh.bitbucket.org/me/fork",
                "remoteUrl":"git@altssh.bitbucket.org:me/fork.git"
            }
        });
        let own = Some(("bitbucket.org", "Example-Org/Example-Repo"));
        assert_eq!(
            reported_scope(None, "Example-Org/Example-Repo", own, Some(&bitbucket)),
            Ok(("bitbucket.org".into(), "example-org/example-repo".into()))
        );
        assert_eq!(
            reported_scope(None, "Me/Fork", own, Some(&bitbucket)),
            Ok(("bitbucket.org".into(), "me/fork".into()))
        );
        assert_eq!(
            reported_scope(
                Some("altssh.bitbucket.org"),
                "Example-Org/Example-Repo",
                own,
                Some(&bitbucket)
            ),
            Ok(("bitbucket.org".into(), "example-org/example-repo".into()))
        );
        let error = reported_scope(
            Some("github.com"),
            "Example-Org/Example-Repo",
            own,
            Some(&bitbucket),
        )
        .unwrap_err();
        assert_eq!(error["_tag"], "PullRequestUnavailableError", "{error}");
        let error =
            reported_scope(Some("bitbucket.org"), "other/repo", own, Some(&bitbucket)).unwrap_err();
        assert_eq!(error["operation"], "resolveRepository", "{error}");
    }

    #[test]
    fn bitbucket_reads_follow_the_matching_own_repository_but_writes_stay_primary() {
        let identity = json!({
            "canonicalKey":"bitbucket.org/Example-Org/Example-Repo",
            "provider":"bitbucket",
            "displayName":"Example-Org/Example-Repo",
            "origin":{
                "canonicalKey":"altssh.bitbucket.org/me/fork",
                "remoteUrl":"git@altssh.bitbucket.org:me/fork.git"
            }
        });
        let request = |op: &str, host: Option<&str>, repository: &str| {
            let mut input = json!({"repository":repository,"number":7});
            if let Some(host) = host {
                input["host"] = json!(host);
            }
            bitbucket_request_repository(
                Some(&identity),
                "bitbucket.org",
                "Example-Org/Example-Repo",
                op,
                &input,
            )
        };
        for op in ["detail", "activity", "stack"] {
            assert_eq!(
                request(op, Some("bitbucket.org"), "Me/Fork"),
                Ok(("bitbucket.org".into(), "me/fork".into())),
                "{op}"
            );
            assert_eq!(
                request(op, Some("altssh.bitbucket.org"), "Example-Org/Example-Repo"),
                Ok(("bitbucket.org".into(), "example-org/example-repo".into())),
                "{op}"
            );
            assert_eq!(
                request(op, None, "Me/Fork"),
                Ok(("bitbucket.org".into(), "me/fork".into())),
                "{op}"
            );
        }
        // Writes keep the primary repository restriction.
        for op in ["runAction", "comment", "setFilesViewed", "update"] {
            let error = request(op, Some("bitbucket.org"), "Me/Fork").unwrap_err();
            assert_eq!(error["operation"], "resolveRepository", "{op}: {error}");
            assert_eq!(
                request(op, Some("bitbucket.org"), "Example-Org/Example-Repo"),
                Ok(("bitbucket.org".into(), "example-org/example-repo".into())),
                "{op}"
            );
        }
        // Foreign repositories and other hosts stay refused.
        let error = request("detail", Some("bitbucket.org"), "other/repo").unwrap_err();
        assert_eq!(error["operation"], "resolveRepository", "{error}");
        let error = request("detail", None, "other/repo").unwrap_err();
        assert_eq!(error["operation"], "resolveRepository", "{error}");
        let error = request("detail", Some("github.com"), "Me/Fork").unwrap_err();
        assert_eq!(error["_tag"], "PullRequestUnavailableError", "{error}");
    }
}

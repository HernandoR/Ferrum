//! `PullRequestReviewGuideService.generate`: claim a pull request's run,
//! check out its head in the background, ask a provider for the guide, normalize
//! and validate it, then persist it only while the claim is still the current
//! owner. Checkout, prompt and model selection use the modules beside this one;
//! the run registry and its SQLite upsert live in [`super::runs`].

use super::checkout::{self, checkout_head, Checkout, CheckoutInput};
use super::normalize::{normalize_review_guide, ReviewGuideChange};
use super::runs::{Claim, ClaimToken, Completion};
use crate::provider_rpc::{Failure, Github};
use crate::pull_requests::read as read_pull_request;
use crate::repository_key::{own_repository_keys, sync_key, Key};
use crate::title_generation::review_guide::{
    generate_review_guide, instructions, ReviewGuidePromptInput, ReviewGuideStackLayer,
};
use crate::{provider_rpc, AppState};
use regex::Regex;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};

const GENERATE_OP: &str = "generateReviewGuide";
const WRITE_FAILED: &str = "The review guide could not be written.";
const SETTINGS_UNREADABLE: &str = "Could not read the server settings.";
const GUIDES_OFF: &str =
    "Review guides are off. Turn them on in Settings → Source control & issues.";
const OWN_REPOSITORY: &str =
    "Guides are written from this project's checkout, and this pull request is in another repository. Write it from a project that is a checkout of that repository.";
const HEAD_MISSING: &str = "This host did not report the pull request's head commit.";
const HEAD_CHANGED: &str = "The pull request changed while the guide was starting. Try again.";

struct Locator {
    provider: String,
    remote_name: String,
    remote_url: String,
}

fn reply_detail(error: &Value) -> String {
    error
        .get("detail")
        .and_then(Value::as_str)
        .or_else(|| error.get("requirement").and_then(Value::as_str))
        .or_else(|| error.get("message").and_then(Value::as_str))
        .unwrap_or(WRITE_FAILED)
        .to_owned()
}

/// The remote to fetch one of the project's own repositories from, as
/// `ownPullRequestRepositories` returns it: the primary remote, or `origin`
/// when the key names the fork on the same host.
fn own_locator(identity: Option<&Value>, key: &Key) -> Option<Locator> {
    let identity = identity.filter(|identity| identity.is_object())?;
    let own = own_repository_keys(Some(identity));
    let primary = own.first()?;
    let provider = identity["provider"]
        .as_str()
        .unwrap_or("unknown")
        .to_owned();
    if primary.host == key.host && primary.repository == key.repository {
        let locator = &identity["locator"];
        return Some(Locator {
            provider,
            remote_name: locator["remoteName"].as_str()?.to_owned(),
            remote_url: locator["remoteUrl"].as_str()?.to_owned(),
        });
    }
    let origin = own.get(1)?;
    if origin.host == key.host && origin.repository == key.repository {
        return Some(Locator {
            provider,
            remote_name: "origin".to_owned(),
            remote_url: identity["origin"]["remoteUrl"].as_str()?.to_owned(),
        });
    }
    None
}

fn head_sha(detail: &Value) -> Option<&str> {
    detail
        .get("headSha")
        .and_then(Value::as_str)
        .filter(|sha| !sha.is_empty())
}

/// `settledReviewSummary`: resolved and outdated review threads, as one-line
/// notes for the prompt.
fn settled_review_summary(activity: &Value) -> String {
    let mut lines = Vec::new();
    for thread in activity["reviewThreads"].as_array().into_iter().flatten() {
        let resolved = thread["isResolved"] == true;
        let outdated = thread["isOutdated"] == true;
        if !resolved && !outdated {
            continue;
        }
        let Some(opener) = thread["comments"]
            .as_array()
            .and_then(|comments| comments.first())
        else {
            continue;
        };
        let who = opener["author"]["login"]
            .as_str()
            .or_else(|| opener["author"].as_str())
            .unwrap_or("ghost");
        let state = if resolved { "resolved" } else { "outdated" };
        let path = thread["path"].as_str().unwrap_or_default();
        let body = opener["body"].as_str().unwrap_or_default();
        lines.push(format!(
            "- {path} ({state}, {who}): {}",
            one_line_remark(body)
        ));
    }
    lines.join("\n")
}

const SETTLED_REMARK_CHARS: usize = 200;

fn one_line_remark(text: &str) -> String {
    static COMMENTS: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?s)<!--.*?-->").expect("valid pattern"));
    static SPACE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\s+").expect("valid pattern"));
    let without_comments = COMMENTS.replace_all(text, "");
    let flat = SPACE.replace_all(&without_comments, " ");
    let flat = flat.trim();
    if flat.encode_utf16().count() <= SETTLED_REMARK_CHARS {
        return flat.to_owned();
    }
    let mut end = SETTLED_REMARK_CHARS;
    let units: Vec<u16> = flat.encode_utf16().collect();
    if end > 0
        && (0xD800..=0xDBFF).contains(&units[end - 1])
        && (0xDC00..=0xDFFF).contains(&units[end])
    {
        end -= 1;
    }
    format!("{}…", String::from_utf16_lossy(&units[..end]))
}

const SETTLED_THREADS_QUERY: &str = r#"
query PullRequestReviewGuideSettledThreads(
  $owner: String!
  $name: String!
  $number: Int!
  $after: String
) {
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) {
      reviewThreads(first: 100, after: $after) {
        pageInfo {
          hasNextPage
          endCursor
        }
        nodes {
          path
          isResolved
          isOutdated
          comments(first: 10) {
            nodes {
              body
              isMinimized
              author {
                login
              }
            }
          }
        }
      }
    }
  }
}
"#;

/// The reference's `REVIEW_THREAD_PAGES`.
const REVIEW_THREAD_PAGES: usize = 10;

/// Turn one page of review threads into the settled-thread shape
/// `settledReviewSummary` reads: minimized comments are hidden, a thread with
/// no visible comment is dropped, and only settled threads remain.
fn github_settled_threads(nodes: &[Value]) -> Vec<Value> {
    let mut threads = Vec::new();
    for thread in nodes {
        let resolved = thread["isResolved"] == true;
        let outdated = thread["isOutdated"] == true;
        if !resolved && !outdated {
            continue;
        }
        let Some(path) = thread["path"].as_str().filter(|path| !path.is_empty()) else {
            continue;
        };
        let opener = thread["comments"]["nodes"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|comment| comment["isMinimized"] != true);
        let Some(opener) = opener else {
            continue;
        };
        threads.push(json!({
            "path": path,
            "isResolved": resolved,
            "isOutdated": outdated,
            "comments": [{
                "author": opener.get("author").cloned().unwrap_or(Value::Null),
                "body": opener.get("body").cloned().unwrap_or(Value::Null),
            }],
        }));
    }
    threads
}

/// A narrow GitHub read of settled review thread openers, as
/// `pullRequests.activity` would give the reference service without reading
/// the rest of the activity: the account is pinned and checked when the
/// reference names one, and hidden (minimized) comments are skipped.
async fn github_settled_review(
    settings: &crate::settings::Settings,
    cli: &Path,
    workspace_root: &str,
    request: &Value,
) -> Result<String, Value> {
    let repository = request["repository"].as_str().unwrap_or_default();
    let (owner, name) = repository
        .split_once('/')
        .ok_or_else(|| super::super::failure("activity", Failure::Invalid))?;
    let number = request["number"]
        .as_u64()
        .filter(|number| *number > 0)
        .ok_or_else(|| super::super::failure("activity", Failure::Invalid))?;
    let mut gh = Github::new(cli, workspace_root)
        .routed(Some(settings), repository)
        .await;
    if let Some(account) = request["expectedAccountId"].as_str() {
        let rejected = || {
            super::error(
                "routeIdentity",
                "The signed-in account could not be verified before starting the operation.",
            )
        };
        if !request["host"]
            .as_str()
            .is_some_and(|host| host.eq_ignore_ascii_case("github.com"))
        {
            return Err(rejected());
        }
        gh.pin_credential().await.map_err(|_| rejected())?;
        if super::super::identity(&gh).await.map_err(|_| rejected())?["accountId"] != account {
            return Err(rejected());
        }
    } else {
        let _ = gh.pin_credential().await;
    }

    let mut threads = Vec::new();
    let mut after: Option<String> = None;
    let mut seen = HashSet::new();
    for _ in 0..REVIEW_THREAD_PAGES {
        let data = gh
            .graphql(
                SETTLED_THREADS_QUERY,
                json!({
                    "owner": owner,
                    "name": name,
                    "number": number,
                    "after": after.as_deref(),
                }),
            )
            .await
            .map_err(|failure| super::super::failure("activity", failure))?;
        let pull_request = &data["repository"]["pullRequest"];
        if pull_request.is_null() {
            return Err(super::super::failure("activity", Failure::NotFound));
        }
        let connection = &pull_request["reviewThreads"];
        if let Some(nodes) = connection["nodes"].as_array() {
            threads.extend(github_settled_threads(nodes));
        }
        if connection["pageInfo"]["hasNextPage"] != true {
            break;
        }
        let Some(cursor) = connection["pageInfo"]["endCursor"]
            .as_str()
            .filter(|cursor| !cursor.is_empty())
        else {
            break;
        };
        if !seen.insert(cursor.to_owned()) {
            break;
        }
        after = Some(cursor.to_owned());
    }
    Ok(settled_review_summary(&json!({"reviewThreads": threads})))
}

/// Each stack layer's branch, by layer number, for checkout's best-effort
/// resolution of the other layers' heads.
fn stack_branches(stack: &Value) -> HashMap<u64, String> {
    stack["layers"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|layer| {
            let number = layer["number"].as_u64()?;
            let branch = layer["headBranch"]
                .as_str()
                .filter(|branch| !branch.trim().is_empty())?;
            Some((number, branch.to_owned()))
        })
        .collect()
}

/// The stack layers a guide's prompt shows, bottom first. The current layer
/// always carries the run's head; another layer carries the head its host
/// reported, when any.
fn stack_layers(stack: &Value, number: u64, head_sha: &str) -> Vec<ReviewGuideStackLayer> {
    stack["layers"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|layer| {
            let layer_number = layer["number"].as_u64()?;
            let title = layer
                .get("title")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let state = layer["state"].as_str().unwrap_or("open").to_owned();
            let layer_head = if layer_number == number {
                Some(head_sha.to_owned())
            } else {
                layer
                    .get("headSha")
                    .and_then(Value::as_str)
                    .filter(|sha| !sha.trim().is_empty())
                    .map(str::to_owned)
            };
            Some(ReviewGuideStackLayer {
                number: layer_number,
                title,
                head_sha: layer_head,
                state,
            })
        })
        .collect()
}

struct Background {
    state: Arc<AppState>,
    cli: PathBuf,
    key: Key,
    project_id: String,
    workspace_root: String,
    worktrees: PathBuf,
    locator: Locator,
    detail: Value,
    request: Value,
    head_sha: String,
}

impl Background {
    async fn run(self) -> Result<Value, String> {
        let Background {
            state,
            cli,
            key,
            project_id,
            workspace_root,
            worktrees,
            locator,
            detail,
            request,
            head_sha,
        } = self;
        let settings = state
            .settings
            .internal()
            .map_err(|_| SETTINGS_UNREADABLE.to_owned())?;
        let github = locator.provider == "github";
        let settled = async {
            if github {
                github_settled_review(&state.settings, &cli, &workspace_root, &request).await
            } else {
                let activity =
                    read_pull_request(state.as_ref(), &cli, "activity", &request).await?;
                Ok::<String, Value>(settled_review_summary(&activity))
            }
        };
        let (settled_review, stack) = tokio::join!(
            settled,
            read_pull_request(state.as_ref(), &cli, "stack", &request),
        );
        let settled_review = settled_review.map_err(|error| reply_detail(&error))?;
        let stack = stack.unwrap_or(Value::Null);
        let instructions = instructions(&settings, &project_id);
        let number = detail["number"].as_u64().unwrap_or(key.number);
        let branches = stack_branches(&stack);
        let mut stack = stack_layers(&stack, number, &head_sha);

        let base_branch = detail["baseBranch"].as_str().unwrap_or_default().to_owned();
        let head_branch = detail["headBranch"].as_str().unwrap_or_default().to_owned();
        let checkout_sha = head_sha.clone();
        let run_id = crate::platform::uuid_v4().to_string();
        let (checkout, change, resolved_stack) = tokio::task::spawn_blocking(
            move || -> Result<(Checkout, ReviewGuideChange, Vec<ReviewGuideStackLayer>), String> {
                let input = CheckoutInput {
                    workspace_root: Path::new(&workspace_root),
                    worktrees_dir: Path::new(&worktrees),
                    remote_name: &locator.remote_name,
                    remote_url: &locator.remote_url,
                    provider: &locator.provider,
                    number,
                    base_branch: &base_branch,
                    head_branch: &head_branch,
                    head_sha: &checkout_sha,
                    run_id: &run_id,
                };
                let checkout = checkout_head(&input).map_err(|error| error.detail().to_owned())?;
                checkout::resolve_stack(&input, &mut stack, &branches);
                let change = checkout
                    .change()
                    .map_err(|error| error.detail().to_owned())?;
                Ok((checkout, change, stack))
            },
        )
        .await
        .map_err(|_| WRITE_FAILED.to_owned())??;
        let checkout = CheckoutHolder::new(checkout);
        let checkout_path = checkout.path().to_path_buf();
        let base_commit = checkout.base_commit().to_owned();
        let result = async {
            let prompt_input = ReviewGuidePromptInput {
                number,
                title: detail["title"].as_str().unwrap_or_default(),
                description: detail["body"].as_str().unwrap_or_default(),
                base_branch: detail["baseBranch"].as_str().unwrap_or_default(),
                base_commit: &base_commit,
                settled_review: &settled_review,
                instructions: (!instructions.is_empty()).then_some(instructions.as_str()),
                stack: &resolved_stack,
            };
            let (raw, selection) =
                generate_review_guide(state.as_ref(), &project_id, &checkout_path, &prompt_input)
                    .await?;
            let mut guide = match normalize_review_guide(&raw, &change) {
                Value::Object(map) => map,
                _ => return Err(WRITE_FAILED.to_owned()),
            };
            guide.insert("headSha".into(), json!(head_sha));
            guide.insert(
                "generatedAt".into(),
                json!(crate::auth_service::iso(crate::auth_service::now())),
            );
            guide.insert("modelSelection".into(), selection);
            let validated = super::decode_guide(&Value::Object(guide))
                .ok_or_else(|| WRITE_FAILED.to_owned())?;
            Ok(validated)
        }
        .await;
        checkout.close().await;
        result
    }
}

/// Keeps the temporary checkout alive for generation, but drops it on a
/// blocking thread because its guards run git. Normal and error returns close
/// it explicitly; an aborted task falls back to a plain thread.
struct CheckoutHolder {
    checkout: Option<Checkout>,
}

impl CheckoutHolder {
    fn new(checkout: Checkout) -> Self {
        Self {
            checkout: Some(checkout),
        }
    }

    fn path(&self) -> &Path {
        self.checkout.as_ref().expect("checkout is open").path()
    }

    fn base_commit(&self) -> &str {
        self.checkout
            .as_ref()
            .expect("checkout is open")
            .base_commit()
    }

    async fn close(mut self) {
        if let Some(checkout) = self.checkout.take() {
            let _ = tokio::task::spawn_blocking(move || drop(checkout)).await;
        }
    }
}

impl Drop for CheckoutHolder {
    fn drop(&mut self) {
        if let Some(checkout) = self.checkout.take() {
            std::thread::spawn(move || drop(checkout));
        }
    }
}

/// Removes the run if the background task is dropped before it records a result
/// (cancellation or runtime shutdown), without touching a newer claim.
struct RunGuard {
    state: Arc<AppState>,
    key: Key,
    token: ClaimToken,
}

impl Drop for RunGuard {
    fn drop(&mut self) {
        let _ = self
            .state
            .pull_requests
            .guide_runs
            .cancel(&self.key, self.token);
    }
}

/// `PullRequestReviewGuideService.generate`.
pub(crate) async fn generate(state: &Arc<AppState>, input: &Value) -> crate::provider_rpc::Reply {
    let settings = state
        .settings
        .internal()
        .map_err(|_| super::error(GENERATE_OP, SETTINGS_UNREADABLE))?;
    if settings["reviewGuidesEnabled"].as_bool() != Some(true) {
        return Err(super::error(GENERATE_OP, GUIDES_OFF));
    }
    let project = provider_rpc::project(state, input).await;
    let identity = project
        .as_ref()
        .and_then(|project| crate::repository_identity::resolve(&project.path));
    let Some(key) = project
        .as_ref()
        .and_then(|_| sync_key(input, identity.as_ref()))
    else {
        return Err(super::error(super::OP, super::HOST_UNKNOWN));
    };
    let Some(project) = project else {
        return Err(super::error(super::OP, super::HOST_UNKNOWN));
    };
    let Some(locator) = own_locator(identity.as_ref(), &key) else {
        return Err(super::error(GENERATE_OP, OWN_REPOSITORY));
    };
    let cli = state.issues.lock().await.gh.clone();
    let request = super::detail_request(input, &key);
    state
        .pull_requests
        .clear(&project.id, &key.repository, key.number)
        .await;
    let stored_database = state.paths.statev2_database();
    let stored_key = key.clone();
    let (detail, stored) = tokio::join!(
        read_pull_request(state.as_ref(), &cli, "detail", &request),
        tokio::task::spawn_blocking(move || super::stored(&stored_database, &stored_key)),
    );
    let detail = detail?;
    let stored = stored
        .map_err(|_| super::error(super::OP, super::READ_FAILED))?
        .map_err(|_| super::error(super::OP, super::READ_FAILED))?;
    let Some(current_head_sha) = head_sha(&detail).map(str::to_owned) else {
        return Err(super::error(GENERATE_OP, HEAD_MISSING));
    };

    // Serialize head refresh and claim as the reference's ownership semaphore
    // does; the guard is released before the background generation starts.
    let claim = {
        let _claim = state.pull_requests.guide_claims.lock().await;
        let latest = read_pull_request(state.as_ref(), &cli, "detail", &request).await?;
        if head_sha(&latest) != Some(current_head_sha.as_str()) {
            return Err(super::error(GENERATE_OP, HEAD_CHANGED));
        }
        state
            .pull_requests
            .guide_runs
            .claim(&key, &current_head_sha)
    };
    let (token, run) = match claim {
        Claim::AlreadyRunning { run } => {
            return Ok(json!({
                "guide": stored.unwrap_or(Value::Null),
                "run": run,
                "currentHeadSha": current_head_sha,
                "started": false,
            }));
        }
        Claim::Started { token, run } => (token, run),
    };

    let background = Background {
        state: Arc::clone(state),
        cli,
        key: key.clone(),
        project_id: project.id.clone(),
        workspace_root: project.path.clone(),
        worktrees: state.paths.worktrees.clone(),
        locator,
        detail,
        request,
        head_sha: current_head_sha.clone(),
    };
    let state_bg = Arc::clone(state);
    let key_bg = key;
    tokio::spawn(async move {
        let guard = RunGuard {
            state: Arc::clone(&state_bg),
            key: key_bg.clone(),
            token,
        };
        match background.run().await {
            Ok(guide) => {
                let database = state_bg.paths.statev2_database();
                let complete_state = Arc::clone(&state_bg);
                let complete_key = key_bg.clone();
                let completion = tokio::task::spawn_blocking(move || {
                    complete_state.pull_requests.guide_runs.complete(
                        &complete_key,
                        token,
                        &database,
                        &guide,
                    )
                })
                .await;
                match completion {
                    Ok(Completion::Stored | Completion::Superseded) => {}
                    Ok(Completion::Failed { detail }) => {
                        tracing::warn!(detail = %detail, "review guide write failed");
                    }
                    Err(_) => {
                        let detail = WRITE_FAILED;
                        tracing::warn!(detail, "review guide write task failed");
                        state_bg
                            .pull_requests
                            .guide_runs
                            .fail(&key_bg, token, detail);
                    }
                }
            }
            Err(detail) => {
                tracing::warn!(detail = %detail, "review guide generation failed");
                state_bg
                    .pull_requests
                    .guide_runs
                    .fail(&key_bg, token, &detail);
            }
        }
        drop(guard);
    });
    Ok(json!({
        "guide": stored.unwrap_or(Value::Null),
        "run": run,
        "currentHeadSha": current_head_sha,
        "started": true,
    }))
}

#[cfg(test)]
mod tests {
    use super::super::HOST_UNKNOWN;
    use super::*;
    use crate::repository_key::Key;
    #[cfg(unix)]
    use rusqlite::{params, Connection, OptionalExtension};
    use serde_json::json;
    #[cfg(unix)]
    use std::fs;
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;
    #[cfg(unix)]
    use std::process::Command;
    #[cfg(unix)]
    use std::time::{Duration, Instant};

    fn key(host: &str, repository: &str, number: u64) -> Key {
        Key {
            host: host.to_owned(),
            repository: repository.to_owned(),
            number,
        }
    }

    #[cfg(unix)]
    fn write_script(path: &Path, body: &str) {
        fs::write(path, body).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    }

    #[test]
    fn settled_review_summarizes_resolved_and_outdated_threads() {
        let long = format!("{}🎉", "a".repeat(199));
        let activity = json!({
            "reviewThreads": [
                {"path":"src/a.rs","isResolved":true,"isOutdated":false,"comments":[{"author":{"login":"alice"},"body":"  <!-- hidden -->\n keep   this  "}]},
                {"path":"src/b.rs","isResolved":false,"isOutdated":true,"comments":[{"author":null,"body":"old comment"}]},
                {"path":"src/c.rs","isResolved":false,"isOutdated":false,"comments":[{"author":{"login":"bob"},"body":"still open"}]},
                {"path":"src/d.rs","isResolved":true,"isOutdated":false,"comments":[{"author":{"login":"carol"},"body":long}]},
                {"path":"src/e.rs","isResolved":true,"isOutdated":false,"comments":[]}
            ]
        });
        assert_eq!(
            settled_review_summary(&activity),
            format!(
                "- src/a.rs (resolved, alice): keep this\n- src/b.rs (outdated, ghost): old comment\n- src/d.rs (resolved, carol): {}…",
                "a".repeat(199)
            )
        );
    }

    #[test]
    fn github_settled_threads_hides_minimized_and_unsettled_threads() {
        let nodes = json!([
            {"path":"src/a.rs","isResolved":true,"isOutdated":false,"comments":{"nodes":[
                {"body":"hidden","isMinimized":true,"author":{"login":"hidden"}},
                {"body":"visible","isMinimized":false,"author":{"login":"alice"}}
            ]}},
            {"path":"src/b.rs","isResolved":false,"isOutdated":false,"comments":{"nodes":[
                {"body":"open","isMinimized":false,"author":{"login":"bob"}}
            ]}},
            {"path":"src/c.rs","isResolved":true,"isOutdated":false,"comments":{"nodes":[
                {"body":"only hidden","isMinimized":true,"author":{"login":"carol"}}
            ]}},
            {"path":"src/d.rs","isResolved":false,"isOutdated":true,"comments":{"nodes":[
                {"body":"outdated","isMinimized":false,"author":{"login":"dave"}}
            ]}}
        ]);
        assert_eq!(
            github_settled_threads(nodes.as_array().unwrap()),
            vec![
                json!({"path":"src/a.rs","isResolved":true,"isOutdated":false,"comments":[{"author":{"login":"alice"},"body":"visible"}]}),
                json!({"path":"src/d.rs","isResolved":false,"isOutdated":true,"comments":[{"author":{"login":"dave"},"body":"outdated"}]}),
            ]
        );
    }

    #[test]
    fn stack_branches_name_only_layers_with_a_branch() {
        let stack = json!({"layers":[
            {"number":6,"headBranch":"lower"},
            {"number":7,"headBranch":"feature"},
            {"number":8,"headBranch":""},
            {"number":9}
        ]});
        assert_eq!(
            stack_branches(&stack),
            HashMap::from([(6, "lower".to_owned()), (7, "feature".to_owned())])
        );
        assert!(stack_branches(&Value::Null).is_empty());
    }

    #[test]
    fn stack_layers_keep_order_and_use_the_current_head() {
        let stack = json!({"layers":[
            {"number":6,"title":"Lower","state":"open","headSha":"1111111111111111111111111111111111111111"},
            {"number":7,"title":"Current","state":"open","headSha":"stale"},
            {"number":8,"title":"Upper","state":"merged"}
        ]});
        assert_eq!(
            stack_layers(&stack, 7, "head"),
            vec![
                ReviewGuideStackLayer {
                    number: 6,
                    title: Some("Lower".into()),
                    head_sha: Some("1111111111111111111111111111111111111111".into()),
                    state: "open".into()
                },
                ReviewGuideStackLayer {
                    number: 7,
                    title: Some("Current".into()),
                    head_sha: Some("head".into()),
                    state: "open".into()
                },
                ReviewGuideStackLayer {
                    number: 8,
                    title: Some("Upper".into()),
                    head_sha: None,
                    state: "merged".into()
                },
            ]
        );
        assert!(stack_layers(&Value::Null, 7, "head").is_empty());
    }

    #[test]
    fn own_locator_uses_the_fork_remote_only_for_its_own_key() {
        let identity = json!({
            "canonicalKey":"github.com/acme/app",
            "provider":"github",
            "locator":{"remoteName":"upstream","remoteUrl":"https://github.com/acme/app.git"},
            "origin":{"canonicalKey":"github.com/me/fork","remoteUrl":"git@github.com:me/fork.git"}
        });
        let primary = own_locator(Some(&identity), &key("github.com", "acme/app", 7)).unwrap();
        assert_eq!(primary.remote_name, "upstream");
        assert_eq!(primary.remote_url, "https://github.com/acme/app.git");
        assert_eq!(primary.provider, "github");
        let fork = own_locator(Some(&identity), &key("github.com", "me/fork", 7)).unwrap();
        assert_eq!(fork.remote_name, "origin");
        assert_eq!(fork.remote_url, "git@github.com:me/fork.git");
        assert!(own_locator(Some(&identity), &key("github.com", "other/repo", 7)).is_none());
    }

    #[cfg(unix)]
    fn stored_guide(database: &Path, key: &Key) -> Option<Value> {
        Connection::open(database)
            .unwrap()
            .query_row(
                "SELECT guide_json FROM pull_request_review_guides WHERE host=?1 AND repository=?2 AND number=?3",
                params![key.host, key.repository, key.number as i64],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .unwrap()
            .map(|text| serde_json::from_str(&text).unwrap())
    }

    #[cfg(unix)]
    fn git_in(cwd: &Path, args: &[&str]) -> std::process::Output {
        Command::new("git")
            .current_dir(cwd)
            .args(args)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .unwrap()
    }

    #[cfg(unix)]
    fn git_ok(cwd: &Path, args: &[&str]) -> String {
        let output = git_in(cwd, args);
        assert!(
            output.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).trim().to_owned()
    }

    #[cfg(unix)]
    fn commit_in(repo: &Path, path: &str, message: &str, contents: &str) -> String {
        fs::write(repo.join(path), contents).unwrap();
        git_ok(repo, &["add", path]);
        git_ok(repo, &["commit", "--quiet", "-m", message]);
        git_ok(repo, &["rev-parse", "HEAD"])
    }

    #[cfg(unix)]
    struct Repositories {
        _root: tempfile::TempDir,
        workspace: PathBuf,
        head_sha: String,
    }

    #[cfg(unix)]
    fn repositories() -> Repositories {
        let root = tempfile::tempdir().unwrap();
        let remote = root.path().join("remote");
        let workspace = root.path().join("workspace");
        fs::create_dir_all(&remote).unwrap();
        git_ok(&remote, &["init", "--quiet", "--initial-branch=main"]);
        git_ok(&remote, &["config", "user.email", "test@example.com"]);
        git_ok(&remote, &["config", "user.name", "Test"]);
        commit_in(&remote, "base.txt", "base", "base\n");
        git_ok(&remote, &["checkout", "--quiet", "-b", "feature"]);
        let feature = (1..=10)
            .map(|line| format!("line {line}"))
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        let head_sha = commit_in(&remote, "feature.txt", "the change", &feature);
        git_ok(&remote, &["checkout", "--quiet", "main"]);
        git_ok(
            root.path(),
            &[
                "clone",
                "--quiet",
                remote.to_str().unwrap(),
                workspace.to_str().unwrap(),
            ],
        );
        // A host-recognized remote fetched through the local repository. The
        // helper serves local objects only when git fetches, while identity
        // resolution still sees the GitHub URL.
        git_ok(
            &workspace,
            &[
                "remote",
                "set-url",
                "origin",
                "git@github.com:example/proj.git",
            ],
        );
        let ssh = root.path().join("ssh-upload");
        write_script(
            &ssh,
            &format!("#!/bin/sh\nexec git-upload-pack '{}'\n", remote.display()),
        );
        git_ok(
            &workspace,
            &["config", "core.sshCommand", ssh.to_str().unwrap()],
        );
        Repositories {
            _root: root,
            workspace,
            head_sha,
        }
    }

    #[cfg(unix)]
    const FAKE_GH: &str = r#"#!/bin/sh
set -eu
dir="$(dirname "$0")"
printf '%s\n' "$*" >> "$dir/gh.log"
if [ "$1" = auth ]; then printf fixture-token; exit 0; fi
test "$1" = api && test "$2" = --hostname && test "$3" = github.com
for endpoint do :; done
case "$endpoint" in
  user) printf '%s' '{"id":72,"login":"demo"}' ;;
  graphql)
    req="$dir/req.$$"
    trap 'rm -f "$req"' EXIT
    cat > "$req"
    head="$(cat "$dir/head")"
    if grep -q 'PullRequestCore' "$req"; then
      count="$(cat "$dir/core-count" 2>/dev/null || printf 0)"
      if [ "$count" -ge 1 ] && [ -f "$dir/next-head" ]; then
        head="$(cat "$dir/next-head")"
      fi
      printf '%s' "$((count + 1))" > "$dir/core-count"
    fi
    sed "s/__HEAD__/$head/g" "$dir/response.json" ;;
  repos/example/proj/actions/runs*) printf '%s' '{"workflow_runs":[]}' ;;
  "repos/example/proj/stacks?pull_request=7") printf '%s' '[{"number":9}]' ;;
  repos/example/proj/stacks/9) printf '%s' '{"number":9,"id":9,"base":"main","html_url":"https://github.com/example/proj/pull/7","pull_requests":[{"number":6,"title":"Lower layer","state":"open","head":{"sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","ref":"lower"},"draft":false},{"number":7,"title":"A pull request","state":"open","head":{"sha":"0123456789abcdef0123456789abcdef01234567","ref":"feature"},"draft":false}]}' ;;
  *) exit 1 ;;
esac
"#;

    #[cfg(unix)]
    fn github_graphql_response() -> String {
        json!({
            "data": {
                "repository": {
                    "mergeCommitAllowed": true,
                    "squashMergeAllowed": true,
                    "rebaseMergeAllowed": true,
                    "autoMergeAllowed": false,
                    "viewerPermission": "WRITE",
                    "pullRequests": {
                        "pageInfo": {"hasNextPage": false, "endCursor": null},
                        "nodes": [{
                            "number": 7,
                            "headRefOid": "__HEAD__",
                            "isCrossRepository": false,
                            "headRepositoryOwner": {"login": "example"}
                        }]
                    },
                    "pullRequest": {
                        "number": 7,
                        "title": "A pull request",
                        "body": "The change.",
                        "url": "https://github.com/example/proj/pull/7",
                        "state": "OPEN",
                        "isDraft": false,
                        "mergeable": "MERGEABLE",
                        "reviewDecision": null,
                        "additions": 1,
                        "deletions": 0,
                        "changedFiles": 1,
                        "createdAt": "2026-01-01T00:00:00Z",
                        "updatedAt": "2026-01-01T00:00:00Z",
                        "mergedAt": null,
                        "closedAt": null,
                        "headRefName": "feature",
                        "baseRefName": "main",
                        "headRefOid": "__HEAD__",
                        "isCrossRepository": false,
                        "headRepositoryOwner": {"__typename": "User", "login": "example"},
                        "author": {"__typename": "User", "login": "demo", "avatarUrl": null},
                        "baseRef": {"compare": null},
                        "labels": {"nodes": []},
                        "reviewRequests": {"nodes": []},
                        "commits": {"nodes": [{"commit": {"statusCheckRollup": {"contexts": {"nodes": [], "pageInfo": {"hasNextPage": false, "endCursor": null}}}}}]},
                        "latestReviews": {"nodes": []},
                        "reviewThreads": {
                            "pageInfo": {"hasNextPage": false, "endCursor": null},
                            "nodes": [
                                {"path": "src/a.rs", "isResolved": true, "isOutdated": false, "comments": {"nodes": [
                                    {"body": "Hidden resolved remark", "isMinimized": true, "author": {"login": "hidden"}},
                                    {"body": "Resolved remark from alice", "isMinimized": false, "author": {"login": "alice"}}
                                ]}},
                                {"path": "src/b.rs", "isResolved": false, "isOutdated": false, "comments": {"nodes": [
                                    {"body": "Open remark from bob", "isMinimized": false, "author": {"login": "bob"}}
                                ]}},
                                {"path": "src/c.rs", "isResolved": true, "isOutdated": false, "comments": {"nodes": [
                                    {"body": "Only minimized remark", "isMinimized": true, "author": {"login": "carol"}}
                                ]}},
                                {"path": "src/d.rs", "isResolved": false, "isOutdated": true, "comments": {"nodes": [
                                    {"body": "Outdated remark from dave", "isMinimized": false, "author": {"login": "dave"}}
                                ]}}
                            ]
                        }
                    }
                }
            }
        })
        .to_string()
    }

    #[cfg(unix)]
    const FAKE_CODEX: &str = r#"#!/bin/sh
set -eu
dir="$(dirname "$0")"
{
  printf 'CALL\n'
  for a in "$@"; do printf 'ARG:%s\n' "$a"; done
} >> "$dir/codex.log"
seen=0
for a in "$@"; do if [ "$a" = "mcp" ]; then seen=1; fi; done
if [ "$seen" = "1" ]; then printf '%s' "${FAKE_MCP_JSON:-[]}"; exit 0; fi
cat > "$dir/prompt.txt"
prev=""; out=""
for a in "$@"; do if [ "$prev" = "--output-last-message" ]; then out="$a"; fi; prev="$a"; done
if [ -n "$out" ]; then printf '%s' "$FAKE_CODEX_OUTPUT" > "$out"; fi
if [ "${FAKE_CODEX_SLEEP:-0}" != "0" ]; then sleep "$FAKE_CODEX_SLEEP"; fi
exit 0
"#;

    #[cfg(unix)]
    async fn app_state(
        root: &Path,
        repos: &Repositories,
        fake_gh: &Path,
        raw_guide: &Value,
        sleep: &str,
    ) -> Arc<AppState> {
        let state = AppState::new(root, vec![]).await.unwrap();
        state.store.write().await.projects.insert(
            "project-1".into(),
            crate::Project {
                id: "project-1".into(),
                path: repos.workspace.to_str().unwrap().into(),
                name: "Example".into(),
                created_at: 1,
            },
        );
        state.issues.lock().await.gh = fake_gh.to_path_buf();
        fs::write(root.join("head"), &repos.head_sha).unwrap();
        fs::write(root.join("response.json"), github_graphql_response()).unwrap();
        let bin = root.join("bin");
        fs::create_dir_all(&bin).unwrap();
        let codex = bin.join("codex");
        write_script(&codex, FAKE_CODEX);
        let codex_home = root.join("codex-home");
        fs::create_dir_all(&codex_home).unwrap();
        let environment = json!([
            {"name":"FAKE_CODEX_OUTPUT","value":raw_guide.to_string(),"sensitive":false},
            {"name":"FAKE_CODEX_SLEEP","value":sleep,"sensitive":false},
            {"name":"FAKE_MCP_JSON","value":"[]","sensitive":false}
        ]);
        state
            .settings
            .update(
                &json!({"patch": {
                    "reviewGuidesEnabled": true,
                    "reviewGuideModelSelection": {"instanceId":"codex","model":"gpt-6-luna"},
                    "providerInstances": {"codex": {
                        "driver":"codex",
                        "enabled":true,
                        "environment":environment,
                        "config":{"binaryPath":codex.display().to_string(),"homePath":codex_home.display().to_string()}
                    }}
                }}),
                false,
            )
            .unwrap();
        state
    }

    #[cfg(unix)]
    fn raw_guide() -> Value {
        json!({"stops":[{
            "title":"Read the feature",
            "summary":"Adds the feature.",
            "attention":null,
            "excerpts":[{"path":"feature.txt","side":"new","start":1,"end":3,"caption":"feature"}],
            "files":[],
            "notes":[],
            "questions":[]
        }]})
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn settled_review_uses_the_same_github_settings_as_the_other_reads() {
        let root = tempfile::tempdir().unwrap();
        let cli = root.path().join("gh");
        write_script(
            &cli,
            r#"#!/bin/sh
set -eu
test "$1" = api
test "$GH_TOKEN" = fixture-review
cat >/dev/null
printf '%s' '{"data":{"repository":{"pullRequest":{"reviewThreads":{"nodes":[]}}}}}'
"#,
        );
        let settings = crate::settings::Settings::open_plane(
            root.path(),
            std::sync::Arc::new(crate::persistence::MemoryStore::new()),
            None,
        )
        .unwrap();
        let request = json!({"repository":"acme/web","number":7});
        let cwd = root.path().to_str().unwrap();
        settings
            .update(
                &json!({"patch":{"sourceControlHosts":{
                    "github":{"tokens":{"github.com":"fixture-review"}}
                }}}),
                false,
            )
            .unwrap();
        github_settled_review(&settings, &cli, cwd, &request)
            .await
            .unwrap();
        settings
            .update(
                &json!({"patch":{"sourceControlHosts":{
                    "github":{"hosts":{"github.com":{"enabled":false}}}
                }}}),
                false,
            )
            .unwrap();
        assert!(github_settled_review(&settings, &cli, cwd, &request)
            .await
            .is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn generation_checks_settings_and_own_repository() {
        let root = tempfile::tempdir().unwrap();
        let state = AppState::new(root.path(), vec![]).await.unwrap();
        let input = json!({"projectId":"project-1","repository":"example/proj","number":7});
        let error = generate(&state, &input).await.unwrap_err();
        assert_eq!(error["operation"], "generateReviewGuide");
        assert_eq!(error["detail"], GUIDES_OFF);
        state
            .settings
            .update(&json!({"patch": {"reviewGuidesEnabled": true}}), false)
            .unwrap();
        let error = generate(&state, &input).await.unwrap_err();
        assert_eq!(error["operation"], "reviewGuide");
        assert_eq!(error["detail"], HOST_UNKNOWN);

        let repos = repositories();
        let other_root = tempfile::tempdir().unwrap();
        let state = AppState::new(other_root.path(), vec![]).await.unwrap();
        state.store.write().await.projects.insert(
            "project-1".into(),
            crate::Project {
                id: "project-1".into(),
                path: repos.workspace.to_str().unwrap().into(),
                name: "Example".into(),
                created_at: 1,
            },
        );
        state
            .settings
            .update(&json!({"patch": {"reviewGuidesEnabled": true}}), false)
            .unwrap();
        let mut other = input.clone();
        other["host"] = json!("github.com");
        other["repository"] = json!("example/other");
        let error = generate(&state, &other).await.unwrap_err();
        assert_eq!(error["operation"], "generateReviewGuide");
        assert_eq!(error["detail"], OWN_REPOSITORY);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn generation_reports_a_changed_head_without_claiming() {
        let repos = repositories();
        let root = tempfile::tempdir().unwrap();
        let fake_gh = root.path().join("gh");
        write_script(&fake_gh, FAKE_GH);
        let state = app_state(root.path(), &repos, &fake_gh, &raw_guide(), "0").await;
        let input = json!({"projectId":"project-1","repository":"Example/Proj","number":7});
        // Hold the claim semaphore so the first detail finishes and is cached
        // before the host moves the head and the cache is invalidated.
        let held = state.pull_requests.guide_claims.lock().await;
        let state_call = Arc::clone(&state);
        let input_call = input.clone();
        let task = tokio::spawn(async move { generate(&state_call, &input_call).await });
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if !state.pull_requests.details.lock().await.is_empty() {
                break;
            }
            assert!(Instant::now() < deadline, "initial detail was not cached");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        fs::write(
            root.path().join("next-head"),
            "2222222222222222222222222222222222222222",
        )
        .unwrap();
        state
            .pull_requests
            .clear("project-1", "example/proj", 7)
            .await;
        drop(held);
        let error = task.await.unwrap().unwrap_err();
        assert_eq!(error["operation"], "generateReviewGuide");
        assert_eq!(error["detail"], HEAD_CHANGED);
        assert_eq!(
            fs::read_to_string(root.path().join("core-count"))
                .unwrap()
                .trim(),
            "2"
        );
        assert_eq!(
            state
                .pull_requests
                .guide_runs
                .run(&key("github.com", "example/proj", 7)),
            None
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn generation_checks_out_generates_persists_and_cleans_up() {
        let repos = repositories();
        let root = tempfile::tempdir().unwrap();
        let fake_gh = root.path().join("gh");
        write_script(&fake_gh, FAKE_GH);
        let state = app_state(root.path(), &repos, &fake_gh, &raw_guide(), "0").await;
        let input = json!({"projectId":"project-1","repository":"Example/Proj","number":7});
        let response = generate(&state, &input).await.unwrap();
        assert_eq!(response["started"], true);
        assert_eq!(response["guide"], Value::Null);
        assert_eq!(response["currentHeadSha"], repos.head_sha);
        assert_eq!(response["run"]["_tag"], "Running");

        let key = key("github.com", "example/proj", 7);
        let database = state.paths.statev2_database();
        let deadline = Instant::now() + Duration::from_secs(20);
        let guide = loop {
            if let Some(guide) = stored_guide(&database, &key) {
                break guide;
            }
            assert!(
                Instant::now() < deadline,
                "run did not finish: {:?}",
                state.pull_requests.guide_runs.run(&key)
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        assert_eq!(guide["headSha"], repos.head_sha);
        assert_eq!(guide["modelSelection"]["instanceId"], "codex");
        assert_eq!(guide["stops"][0]["title"], "Read the feature");
        assert_eq!(guide["stops"][0]["excerpts"][0]["path"], "feature.txt");
        assert_eq!(state.pull_requests.guide_runs.run(&key), None);
        assert_eq!(
            fs::read_to_string(root.path().join("core-count"))
                .unwrap()
                .trim(),
            "1",
            "claim refresh reused the short-lived detail read"
        );
        let prompt = fs::read_to_string(root.path().join("bin").join("prompt.txt")).unwrap();
        assert!(prompt.contains(
            "<settled_review>\n- src/a.rs (resolved, alice): Resolved remark from alice\n- src/d.rs (outdated, dave): Outdated remark from dave\n</settled_review>"
        ));
        assert!(!prompt.contains("Hidden resolved remark"));
        assert!(!prompt.contains("Open remark from bob"));
        assert!(!prompt.contains("Only minimized remark"));
        assert!(prompt.contains("This change is one layer of a stack"));
        assert!(prompt.contains("#6"));
        assert!(prompt.contains("Lower layer"));
        let worktrees = fs::read_dir(&state.paths.worktrees)
            .map(|mut entries| entries.next().is_none())
            .unwrap_or(true);
        assert!(worktrees, "temporary worktree remains");
        drop(state);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn generation_dedupes_the_same_head_while_running() {
        let repos = repositories();
        let root = tempfile::tempdir().unwrap();
        let fake_gh = root.path().join("gh");
        write_script(&fake_gh, FAKE_GH);
        let state = app_state(root.path(), &repos, &fake_gh, &raw_guide(), "2").await;
        let input = json!({"projectId":"project-1","repository":"Example/Proj","number":7});
        let first = generate(&state, &input).await.unwrap();
        assert_eq!(first["started"], true);
        let second = generate(&state, &input).await.unwrap();
        assert_eq!(second["started"], false);
        assert_eq!(second["run"], first["run"]);
        assert_eq!(second["currentHeadSha"], first["currentHeadSha"]);
        let key = key("github.com", "example/proj", 7);
        let database = state.paths.statev2_database();
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if stored_guide(&database, &key).is_some() {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "deduped run did not finish: {:?}",
                state.pull_requests.guide_runs.run(&key)
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let log = fs::read_to_string(root.path().join("bin").join("codex.log")).unwrap();
        assert_eq!(log.matches("CALL").count(), 2, "{log}");
        drop(state);
    }
}

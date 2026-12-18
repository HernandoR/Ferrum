//! `PullRequestReviewGuideService.checkoutHead` and `readChange`: fetch a pull
//! request's base and head through the repository's matching remote, detach a
//! temporary worktree at the head, and read its change as the reference does.
//!
//! The worktree and the per-run base ref are removed by guards, so errors,
//! dropped values and unwinding all clean up. Git runs with repository hooks off,
//! external diff drivers and textconv disabled, user globals isolated from
//! credential-bearing argv, and errors that never quote stderr or remote URLs.
//! Every child is bounded by a timeout and output limit and runs in its own
//! process group on Unix; this module blocks and is meant for `spawn_blocking`.
use super::normalize::{parse_review_guide_change, ReviewGuideChange};
use crate::title_generation::review_guide::ReviewGuideStackLayer;
use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::fmt;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

#[derive(Clone, Copy)]
struct Limits {
    timeout: Duration,
    max_output_bytes: usize,
}

/// Upstream `GitVcsDriver` defaults: 30 s and 1,000,000 bytes.
const DEFAULT_LIMITS: Limits = Limits {
    timeout: Duration::from_secs(30),
    max_output_bytes: 1_000_000,
};
/// Upstream fetch and worktree-add timeout: five minutes.
const LONG_LIMITS: Limits = Limits {
    timeout: Duration::from_secs(5 * 60),
    max_output_bytes: 1_000_000,
};
/// Upstream `readChange`: one minute and 64 MiB.
const DIFF_LIMITS: Limits = Limits {
    timeout: Duration::from_secs(60),
    max_output_bytes: 64 * 1024 * 1024,
};
/// How long a command waits for its pipe-reader threads after the child or
/// its tree has ended; a stuck reader must not hold cleanup forever.
const READER_JOIN_GRACE: Duration = Duration::from_millis(500);

/// Clamp a command's limits to the one shared deadline for best-effort stack
/// resolution. `None` means the shared deadline has already passed.
fn limits_until(limits: Limits, deadline: Option<Instant>) -> Option<Limits> {
    let Some(deadline) = deadline else {
        return Some(limits);
    };
    let remaining = deadline.checked_duration_since(Instant::now())?;
    if remaining.is_zero() {
        return None;
    }
    Some(Limits {
        timeout: limits.timeout.min(remaining),
        max_output_bytes: limits.max_output_bytes,
    })
}

const NO_HOOKS_PATH: &str = "core.hooksPath=/dev/null";
const STATIC_CONFIG: [(&str, &str); 5] = [
    ("safe.bareRepository", "explicit"),
    ("maintenance.auto", "false"),
    ("gc.auto", "0"),
    ("core.fsmonitor", "false"),
    ("core.untrackedCache", "false"),
];
const REPOSITORY_SELECTORS: [&str; 8] = [
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_COMMON_DIR",
    "GIT_INDEX_FILE",
    "GIT_OBJECT_DIRECTORY",
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_NAMESPACE",
    "GIT_PREFIX",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CheckoutError {
    detail: String,
}

impl CheckoutError {
    fn new(detail: impl Into<String>) -> Self {
        Self {
            detail: detail.into(),
        }
    }

    pub(super) fn detail(&self) -> &str {
        &self.detail
    }
}

impl fmt::Display for CheckoutError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.detail)
    }
}

impl std::error::Error for CheckoutError {}

pub(super) struct CheckoutInput<'a> {
    pub(super) workspace_root: &'a Path,
    pub(super) worktrees_dir: &'a Path,
    pub(super) remote_name: &'a str,
    pub(super) remote_url: &'a str,
    pub(super) provider: &'a str,
    pub(super) number: u64,
    pub(super) base_branch: &'a str,
    pub(super) head_branch: &'a str,
    pub(super) head_sha: &'a str,
    pub(super) run_id: &'a str,
}

pub(super) struct Checkout {
    worktree: WorktreeGuard,
    _base_ref: BaseRefGuard,
    path: PathBuf,
    base_commit: String,
}

impl Checkout {
    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    /// The merge base of the fetched base tip and the checked-out head.
    pub(super) fn base_commit(&self) -> &str {
        &self.base_commit
    }

    pub(super) fn change(&self) -> Result<ReviewGuideChange, CheckoutError> {
        read_change(&self.worktree.git, &self.path, &self.base_commit)
    }
}

/// `checkoutHead`: fetch the base and head, check out the head in a temporary
/// worktree and return the guards that clean both up.
pub(super) fn checkout_head(input: &CheckoutInput<'_>) -> Result<Checkout, CheckoutError> {
    if !valid_run_id(input.run_id) {
        return Err(CheckoutError::new(
            "The review guide run identifier is not valid.",
        ));
    }
    let git = GitSafety::discover(input.workspace_root)?;
    let remote = matching_remote(&git, input)?;
    check_base_branch(&git, input.workspace_root, input.base_branch)?;
    let base_ref = format!("refs/t3/review-guide/{}/base", input.run_id);
    let base_ref_guard = BaseRefGuard {
        workspace_root: input.workspace_root.to_path_buf(),
        base_ref: base_ref.clone(),
        git: git.clone(),
    };
    let base_refspec = format!("+refs/heads/{}:{base_ref}", input.base_branch);
    fetch(&git, input.workspace_root, &remote, &base_refspec)?;
    let base_tip = resolve_commit(&git, input.workspace_root, &base_ref)?;
    let head_commit = resolve_head(&git, input, &remote)?;

    std::fs::create_dir_all(input.worktrees_dir).map_err(|_| {
        CheckoutError::new("Could not create a temporary checkout for the review guide.")
    })?;
    let temp_dir = tempfile::Builder::new()
        .prefix("review-guide-")
        .tempdir_in(input.worktrees_dir)
        .map_err(|_| {
            CheckoutError::new("Could not create a temporary checkout for the review guide.")
        })?;
    let worktree_path = temp_dir.path().join("checkout");
    let worktree_guard = WorktreeGuard {
        workspace_root: input.workspace_root.to_path_buf(),
        path: worktree_path.clone(),
        temp_dir: Some(temp_dir),
        git: git.clone(),
    };
    let add_args = [
        OsStr::new("worktree"),
        OsStr::new("add"),
        OsStr::new("--detach"),
        OsStr::new("--quiet"),
        worktree_path.as_os_str(),
        OsStr::new(&head_commit),
    ];
    git.checked(input.workspace_root, &add_args, LONG_LIMITS)?;
    if resolve_commit(&git, &worktree_path, "HEAD")? != head_commit {
        return Err(CheckoutError::new(
            "The temporary checkout was not left at the pull request's head.",
        ));
    }
    let base_commit = git
        .checked(
            &worktree_path,
            &["merge-base", base_tip.as_str(), "HEAD"],
            DEFAULT_LIMITS,
        )?
        .trim()
        .to_owned();
    Ok(Checkout {
        worktree: worktree_guard,
        _base_ref: base_ref_guard,
        path: worktree_path,
        base_commit,
    })
}

fn read_change(
    git: &GitSafety,
    cwd: &Path,
    base_commit: &str,
) -> Result<ReviewGuideChange, CheckoutError> {
    let range = format!("{base_commit}...HEAD");
    let diff = |args: &[&str]| -> Result<String, CheckoutError> {
        let mut argv = vec![
            "-c",
            "core.quotePath=false",
            "diff",
            "--src-prefix=a/",
            "--dst-prefix=b/",
        ];
        argv.extend_from_slice(args);
        argv.push(range.as_str());
        git.checked(cwd, &argv, DIFF_LIMITS)
    };
    let name_only = diff(&["--name-only", "-z", "--no-ext-diff", "--no-textconv"])?;
    let patch = diff(&[
        "--unified=0",
        "--no-color",
        "--no-ext-diff",
        "--no-textconv",
    ])?;
    Ok(parse_review_guide_change(&name_only, &patch))
}

struct WorktreeGuard {
    workspace_root: PathBuf,
    path: PathBuf,
    temp_dir: Option<tempfile::TempDir>,
    git: GitSafety,
}

fn remove_worktree(
    git: &GitSafety,
    workspace_root: &Path,
    path: &Path,
    force_count: usize,
) -> bool {
    let mut args: Vec<&OsStr> = vec![
        OsStr::new("-c"),
        OsStr::new("status.showUntrackedFiles=normal"),
        OsStr::new("worktree"),
        OsStr::new("remove"),
    ];
    for _ in 0..force_count {
        args.push(OsStr::new("--force"));
    }
    args.push(OsStr::new("--"));
    args.push(path.as_os_str());
    git.run(workspace_root, &args, LONG_LIMITS)
        .is_ok_and(|output| output.status.success())
}

impl Drop for WorktreeGuard {
    fn drop(&mut self) {
        if remove_worktree(&self.git, &self.workspace_root, &self.path, 1) {
            return;
        }
        // The worktree is ours, inside the temporary directory we created. Clean
        // that directory before asking Git to drop only this path's stale
        // registration; `worktree prune` would also prune unrelated worktrees.
        let _ = std::fs::remove_dir_all(&self.path);
        if let Some(temp_dir) = self.temp_dir.take() {
            let _ = temp_dir.close();
        }
        let _ = remove_worktree(&self.git, &self.workspace_root, &self.path, 2);
    }
}

struct BaseRefGuard {
    workspace_root: PathBuf,
    base_ref: String,
    git: GitSafety,
}

impl Drop for BaseRefGuard {
    fn drop(&mut self) {
        let args = [
            OsStr::new("update-ref"),
            OsStr::new("-d"),
            OsStr::new(self.base_ref.as_str()),
        ];
        let _ = self.git.run(&self.workspace_root, &args, DEFAULT_LIMITS);
    }
}

#[derive(Clone)]
struct GitSafety {
    config: Vec<(String, String)>,
    deadline: Option<Instant>,
}

impl GitSafety {
    fn discover(cwd: &Path) -> Result<Self, CheckoutError> {
        Self::discover_until(cwd, None)
    }

    fn discover_until(cwd: &Path, deadline: Option<Instant>) -> Result<Self, CheckoutError> {
        let static_config = static_config_entries();
        let mut command = base_command(cwd, true, &static_config);
        command.args([
            "config",
            "--null",
            "--get-regexp",
            r"^hook\..+\.(command|event|enabled)$",
        ]);
        let limits = limits_until(DEFAULT_LIMITS, deadline)
            .ok_or_else(|| CheckoutError::new("Git command timed out."))?;
        let output = run_command(command, limits)?;
        let mut hooks = BTreeSet::new();
        match output.status.code() {
            Some(0) => {
                if !parse_configured_hooks(&output.stdout, &mut hooks) {
                    return Err(CheckoutError::new(
                        "Could not read the hooks in Git's configuration.",
                    ));
                }
            }
            Some(1) if output.stdout.is_empty() => {}
            _ => {
                return Err(CheckoutError::new(
                    "Could not read the hooks in Git's configuration.",
                ))
            }
        }
        let mut config = static_config;
        for hook in hooks {
            config.push((format!("hook.{hook}.enabled"), "false".to_owned()));
        }
        Ok(Self { config, deadline })
    }

    fn command(&self, cwd: &Path) -> Command {
        let mut command = base_command(cwd, false, &self.config);
        command.args(["-c", NO_HOOKS_PATH]);
        command
    }

    fn run<S: AsRef<OsStr>>(
        &self,
        cwd: &Path,
        args: &[S],
        limits: Limits,
    ) -> Result<GitOutput, CheckoutError> {
        let mut command = self.command(cwd);
        command.args(args);
        let limits = limits_until(limits, self.deadline)
            .ok_or_else(|| CheckoutError::new("Git command timed out."))?;
        run_command(command, limits)
    }

    fn checked<S: AsRef<OsStr>>(
        &self,
        cwd: &Path,
        args: &[S],
        limits: Limits,
    ) -> Result<String, CheckoutError> {
        let output = self.run(cwd, args, limits)?;
        if output.status.success() {
            Ok(String::from_utf8_lossy(&output.stdout).into_owned())
        } else {
            Err(CheckoutError::new(git_failure_detail(&output.stderr)))
        }
    }
}

fn base_command(cwd: &Path, remove_git_config: bool, config: &[(String, String)]) -> Command {
    let mut command = crate::login_shell::command("git");
    for key in REPOSITORY_SELECTORS {
        command.env_remove(key);
    }
    command
        .current_dir(cwd)
        .env("LC_ALL", "C")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("GCM_INTERACTIVE", "never")
        .env("GIT_ASKPASS", "")
        .env("SSH_ASKPASS", "")
        .env("SSH_ASKPASS_REQUIRE", "never")
        .env_remove("GIT_EXTERNAL_DIFF");
    if remove_git_config {
        command.env_remove("GIT_CONFIG");
    }
    append_config_env(&mut command, config);
    command
}

fn append_config_env(command: &mut Command, config: &[(String, String)]) {
    if config.is_empty() {
        return;
    }
    let inherited = std::env::var("GIT_CONFIG_COUNT").ok();
    let base = inherited
        .as_deref()
        .and_then(parse_config_count)
        .unwrap_or(0);
    command.env(
        "GIT_CONFIG_COUNT",
        base.saturating_add(config.len()).to_string(),
    );
    for (index, (key, value)) in config.iter().enumerate() {
        let slot = base.saturating_add(index);
        command.env(format!("GIT_CONFIG_KEY_{slot}"), key);
        command.env(format!("GIT_CONFIG_VALUE_{slot}"), value);
    }
}

fn parse_config_count(value: &str) -> Option<usize> {
    let trimmed = value.trim_matches(|c: char| c.is_ascii_whitespace());
    if trimmed.is_empty() {
        return None;
    }
    let (negative, digits) = match trimmed.strip_prefix('+') {
        Some(digits) => (false, digits),
        None => match trimmed.strip_prefix('-') {
            Some(digits) => (true, digits),
            None => (false, trimmed),
        },
    };
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    if negative && digits.bytes().any(|byte| byte != b'0') {
        return None;
    }
    digits.parse::<usize>().ok()
}

fn static_config_entries() -> Vec<(String, String)> {
    STATIC_CONFIG
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect()
}

fn parse_configured_hooks(stdout: &[u8], hooks: &mut BTreeSet<String>) -> bool {
    for record in String::from_utf8_lossy(stdout).split('\0') {
        if record.is_empty() {
            continue;
        }
        let key = record.split_once('\n').map_or(record, |(key, _value)| key);
        let Some(rest) = key.strip_prefix("hook.") else {
            return false;
        };
        let Some((name, field)) = rest.rsplit_once('.') else {
            return false;
        };
        if name.is_empty() || !matches!(field, "command" | "event" | "enabled") {
            return false;
        }
        hooks.insert(name.to_owned());
    }
    true
}

fn matching_remote(git: &GitSafety, input: &CheckoutInput<'_>) -> Result<String, CheckoutError> {
    let output = git.run(input.workspace_root, &["remote"], DEFAULT_LIMITS)?;
    if !output.status.success() {
        return Err(CheckoutError::new(git_failure_detail(&output.stderr)));
    }
    let mut candidates = Vec::new();
    if !input.remote_name.is_empty() {
        candidates.push(input.remote_name.to_owned());
    }
    for name in String::from_utf8_lossy(&output.stdout).lines() {
        if !name.is_empty() && name != input.remote_name {
            candidates.push(name.to_owned());
        }
    }
    for name in candidates {
        if remote_url_matches(git, input.workspace_root, &name, input.remote_url) {
            return Ok(name);
        }
    }
    Err(CheckoutError::new(
        "This project's checkout no longer has a remote for the pull request's repository.",
    ))
}

fn remote_url_matches(git: &GitSafety, cwd: &Path, name: &str, expected: &str) -> bool {
    if let Ok(output) = git.run(cwd, &["remote", "get-url", "--", name], DEFAULT_LIMITS) {
        if output.status.success() && first_line_matches(&output.stdout, expected) {
            return true;
        }
    }
    let config_key = format!("remote.{name}.url");
    if let Ok(output) = git.run(
        cwd,
        &["config", "--get-all", config_key.as_str()],
        DEFAULT_LIMITS,
    ) {
        if output.status.success() && first_line_matches(&output.stdout, expected) {
            return true;
        }
    }
    false
}

fn first_line_matches(stdout: &[u8], expected: &str) -> bool {
    let first = String::from_utf8_lossy(stdout);
    let value = first.lines().next().unwrap_or_default().trim();
    without_remote_url_credentials(value) == without_remote_url_credentials(expected)
}

/// The reference's `withoutRemoteUrlCredentials`: drop a login from HTTP(S)
/// URLs, any other URL's password, and the query of URLs Git does not reach over
/// SSH. Git's `<helper>::<address>` form is cleaned inside its address.
fn without_remote_url_credentials(url: &str) -> String {
    let trimmed = url.trim_start();
    if let Some((prefix, rest)) = helper_prefix(trimmed) {
        return format!("{prefix}{}", without_remote_url_credentials(rest));
    }
    let Some((scheme, rest)) = url_scheme(trimmed) else {
        return trimmed.to_owned();
    };
    let (authority, path) = match rest.find('/') {
        Some(index) => (&rest[..index], &rest[index..]),
        None => (rest, ""),
    };
    let (login, host) = match authority.rfind('@') {
        Some(index) => (Some(&authority[..index]), &authority[index + 1..]),
        None => (None, authority),
    };
    let address = format!("{host}{path}");
    let ssh = matches!(scheme, "ssh://" | "git+ssh://" | "ssh+git://");
    if !ssh {
        return format!("{scheme}{}", strip_query(&address));
    }
    let user = login
        .map(|login| login.split_once(':').map_or(login, |(user, _)| user))
        .unwrap_or_default();
    if user.is_empty() {
        format!("{scheme}{address}")
    } else {
        format!("{scheme}{user}@{address}")
    }
}

fn helper_prefix(value: &str) -> Option<(&str, &str)> {
    let mut chars = value.char_indices();
    let (_, first) = chars.next()?;
    if !first.is_ascii_alphabetic() {
        return None;
    }
    let mut end = first.len_utf8();
    for (index, ch) in chars {
        if ch.is_ascii_alphanumeric() || matches!(ch, '+' | '.' | '-') {
            end = index + ch.len_utf8();
        } else {
            break;
        }
    }
    let rest = &value[end..];
    rest.strip_prefix("::")
        .map(|after| (&value[..end + 2], after))
}

fn url_scheme(value: &str) -> Option<(&str, &str)> {
    let mut chars = value.char_indices();
    let (_, first) = chars.next()?;
    if !first.is_ascii_alphabetic() {
        return None;
    }
    let mut end = first.len_utf8();
    for (index, ch) in chars {
        if ch.is_ascii_alphanumeric() || matches!(ch, '+' | '.' | '-') {
            end = index + ch.len_utf8();
        } else {
            break;
        }
    }
    value[end..]
        .strip_prefix("://")
        .map(|rest| (&value[..end + 3], rest))
}

fn strip_query(address: &str) -> String {
    let Some(question) = address.find('?') else {
        return address.to_owned();
    };
    let end = address[question..]
        .find('#')
        .map_or(address.len(), |hash| question + hash);
    let mut stripped = String::with_capacity(address.len());
    stripped.push_str(&address[..question]);
    stripped.push_str(&address[end..]);
    stripped
}

fn check_base_branch(git: &GitSafety, cwd: &Path, base_branch: &str) -> Result<(), CheckoutError> {
    let invalid =
        || CheckoutError::new("The pull request's base branch name is not one git can fetch.");
    if base_branch.is_empty()
        || base_branch.starts_with('+')
        || base_branch.starts_with('-')
        || base_branch.contains(':')
    {
        return Err(invalid());
    }
    git.checked(
        cwd,
        &["check-ref-format", "--branch", base_branch],
        DEFAULT_LIMITS,
    )
    .map(|_| ())
    .map_err(|_| invalid())
}

fn check_head_branch(git: &GitSafety, cwd: &Path, branch_ref: &str) -> Result<(), CheckoutError> {
    git.checked(cwd, &["check-ref-format", branch_ref], DEFAULT_LIMITS)
        .map(|_| ())
}

fn fetch(git: &GitSafety, cwd: &Path, remote: &str, refspec: &str) -> Result<(), CheckoutError> {
    git.checked(
        cwd,
        &["fetch", "--quiet", "--no-tags", "--", remote, refspec],
        LONG_LIMITS,
    )
    .map(|_| ())
}

fn resolve_commit(git: &GitSafety, cwd: &Path, revision: &str) -> Result<String, CheckoutError> {
    let revision = format!("{revision}^{{commit}}");
    git.checked(
        cwd,
        &["rev-parse", "--verify", revision.as_str()],
        DEFAULT_LIMITS,
    )
    .map(|stdout| stdout.trim().to_owned())
}

fn reported_head_sha(reported: &str, number: u64) -> Result<String, CheckoutError> {
    let sha = reported.to_ascii_lowercase();
    if !(7..=64).contains(&sha.len()) || !sha.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(CheckoutError::new(format!(
            "The host reported a head for #{number} that is not a commit hash."
        )));
    }
    Ok(sha)
}

fn resolve_reported_head(git: &GitSafety, cwd: &Path, sha: &str) -> Result<String, CheckoutError> {
    let commit = resolve_commit(git, cwd, sha)?;
    if !commit.starts_with(sha) {
        return Err(CheckoutError::new(format!(
            "{sha} names {commit} here, a branch or tag rather than the commit."
        )));
    }
    Ok(commit)
}

fn change_request_head_ref(provider: &str, number: u64) -> Option<String> {
    match provider {
        "github" | "forgejo" | "tanstack-source" => Some(format!("refs/pull/{number}/head")),
        "gitlab" => Some(format!("refs/merge-requests/{number}/head")),
        _ => None,
    }
}

/// Resolve a stack's layer heads best-effort, as `checkoutHead` describes them:
/// the current pull request keeps its reported head, missing heads stay absent,
/// and other layers' reported commits become the resolved commit or `None` when
/// unavailable. The whole phase shares one five-minute deadline so a large
/// stack cannot multiply it into an unbounded sequence of fetches.
pub(super) fn resolve_stack(
    input: &CheckoutInput<'_>,
    layers: &mut [ReviewGuideStackLayer],
    branches: &std::collections::HashMap<u64, String>,
) {
    resolve_stack_until(
        input,
        layers,
        branches,
        Instant::now() + LONG_LIMITS.timeout,
    );
}

fn resolve_stack_until(
    input: &CheckoutInput<'_>,
    layers: &mut [ReviewGuideStackLayer],
    branches: &std::collections::HashMap<u64, String>,
    deadline: Instant,
) {
    let safety = GitSafety::discover_until(input.workspace_root, Some(deadline)).ok();
    let remote = safety
        .as_ref()
        .and_then(|git| matching_remote(git, input).ok());
    for layer in layers {
        if layer.number == input.number {
            layer.head_sha = Some(input.head_sha.to_owned());
            continue;
        }
        let Some(sha) = layer.head_sha.take() else {
            continue;
        };
        if Instant::now() >= deadline {
            continue;
        }
        let Some((git, remote)) = safety.as_ref().zip(remote.as_deref()) else {
            continue;
        };
        // Use the layer's own branch from the stack metadata. Never fall back to
        // the current pull request's branch for another layer.
        let branch = branches
            .get(&layer.number)
            .map(String::as_str)
            .filter(|branch| !branch.is_empty() && *branch != input.head_branch);
        let layer_input = CheckoutInput {
            workspace_root: input.workspace_root,
            worktrees_dir: input.worktrees_dir,
            remote_name: input.remote_name,
            remote_url: input.remote_url,
            provider: input.provider,
            number: layer.number,
            base_branch: input.base_branch,
            head_branch: branch.unwrap_or(""),
            head_sha: &sha,
            run_id: input.run_id,
        };
        layer.head_sha = resolve_head_with_branch(git, &layer_input, remote, branch).ok();
    }
}

fn resolve_head(
    git: &GitSafety,
    input: &CheckoutInput<'_>,
    remote: &str,
) -> Result<String, CheckoutError> {
    resolve_head_with_branch(git, input, remote, Some(input.head_branch))
}

fn resolve_head_with_branch(
    git: &GitSafety,
    input: &CheckoutInput<'_>,
    remote: &str,
    branch: Option<&str>,
) -> Result<String, CheckoutError> {
    let sha = reported_head_sha(input.head_sha, input.number)?;
    let mut failures: Vec<String> = Vec::new();
    match resolve_reported_head(git, input.workspace_root, &sha) {
        Ok(commit) => return Ok(commit),
        Err(error) => failures.push(format!("local objects: {}", error.detail())),
    }
    if sha.len() == 40 || sha.len() == 64 {
        let outcome = fetch(git, input.workspace_root, remote, &sha)
            .and_then(|()| resolve_reported_head(git, input.workspace_root, &sha));
        match outcome {
            Ok(commit) => return Ok(commit),
            Err(error) => failures.push(format!("the commit: {}", error.detail())),
        }
    }
    if let Some(branch) = branch {
        let branch_ref = format!("refs/heads/{branch}");
        let branch_outcome = check_head_branch(git, input.workspace_root, &branch_ref)
            .and_then(|()| fetch(git, input.workspace_root, remote, &branch_ref))
            .and_then(|()| resolve_reported_head(git, input.workspace_root, &sha));
        match branch_outcome {
            Ok(commit) => return Ok(commit),
            Err(error) => failures.push(format!("branch {branch}: {}", error.detail())),
        }
    }
    if let Some(head_ref) = change_request_head_ref(input.provider, input.number) {
        let outcome = fetch(git, input.workspace_root, remote, &head_ref)
            .and_then(|()| resolve_reported_head(git, input.workspace_root, &sha));
        match outcome {
            Ok(commit) => return Ok(commit),
            Err(error) => failures.push(format!("{head_ref}: {}", error.detail())),
        }
    }
    Err(CheckoutError::new(format!(
        "Could not find head {sha} of #{}. {}",
        input.number,
        failures.join(" ")
    )))
}

fn valid_run_id(run_id: &str) -> bool {
    !run_id.is_empty()
        && run_id.len() <= 128
        && run_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

struct GitOutput {
    status: ExitStatus,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

#[derive(Clone, Copy)]
enum OutputChannel {
    Stdout,
    Stderr,
}

fn run_command(mut command: Command, limits: Limits) -> Result<GitOutput, CheckoutError> {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
    let mut child = command
        .spawn()
        .map_err(|_| CheckoutError::new("Git command could not start."))?;
    #[cfg(windows)]
    let mut tree = {
        use std::os::windows::io::AsRawHandle;
        crate::process_tree::ChildTree::attach_handle(Some(child.as_raw_handle()))
    };
    #[cfg(not(windows))]
    let mut tree = crate::process_tree::ChildTree::attach_pid(Some(child.id()));
    let (Some(stdout), Some(stderr)) = (child.stdout.take(), child.stderr.take()) else {
        terminate_child(&mut child, &mut tree);
        return Err(CheckoutError::new("Git command output could not be read."));
    };
    let capped = (limits.max_output_bytes as u64).saturating_add(1);
    let (sender, receiver) = mpsc::channel::<(OutputChannel, Result<Vec<u8>, ()>)>();
    let stdout_reader = match spawn_reader(stdout, capped, sender.clone(), OutputChannel::Stdout) {
        Ok(reader) => reader,
        Err(()) => {
            terminate_child(&mut child, &mut tree);
            return Err(CheckoutError::new("Git command output could not be read."));
        }
    };
    let stderr_reader = match spawn_reader(stderr, capped, sender, OutputChannel::Stderr) {
        Ok(reader) => reader,
        Err(()) => {
            terminate_child(&mut child, &mut tree);
            join_readers([stdout_reader]);
            return Err(CheckoutError::new("Git command output could not be read."));
        }
    };
    let deadline = Instant::now() + limits.timeout;
    let mut stdout: Option<Vec<u8>> = None;
    let mut stderr: Option<Vec<u8>> = None;
    let mut status: Option<ExitStatus> = None;
    loop {
        while let Ok((channel, result)) = receiver.try_recv() {
            match result {
                Err(()) => {
                    terminate_child(&mut child, &mut tree);
                    join_readers([stdout_reader, stderr_reader]);
                    return Err(CheckoutError::new("Git command output could not be read."));
                }
                Ok(bytes) if bytes.len() > limits.max_output_bytes => {
                    terminate_child(&mut child, &mut tree);
                    join_readers([stdout_reader, stderr_reader]);
                    return Err(CheckoutError::new(format!(
                        "Git output exceeded {} bytes and was truncated.",
                        limits.max_output_bytes
                    )));
                }
                Ok(bytes) => match channel {
                    OutputChannel::Stdout => stdout = Some(bytes),
                    OutputChannel::Stderr => stderr = Some(bytes),
                },
            }
        }
        if status.is_none() {
            match child.try_wait() {
                Ok(Some(exit)) => status = Some(exit),
                Ok(None) => {}
                Err(_) => {
                    terminate_child(&mut child, &mut tree);
                    join_readers([stdout_reader, stderr_reader]);
                    return Err(CheckoutError::new("Git command could not be waited for."));
                }
            }
        }
        if status.is_some() && stdout.is_some() && stderr.is_some() {
            break;
        }
        if Instant::now() >= deadline {
            terminate_child(&mut child, &mut tree);
            join_readers([stdout_reader, stderr_reader]);
            return Err(CheckoutError::new("Git command timed out."));
        }
        thread::sleep(Duration::from_millis(5));
    }
    tree.disarm();
    join_readers([stdout_reader, stderr_reader]);
    Ok(GitOutput {
        status: status.expect("exit status observed"),
        stdout: stdout.unwrap_or_default(),
        stderr: stderr.unwrap_or_default(),
    })
}

fn join_readers<const N: usize>(readers: [JoinHandle<()>; N]) {
    let deadline = Instant::now() + READER_JOIN_GRACE;
    let mut readers = readers.map(Some);
    loop {
        let mut pending = false;
        for slot in &mut readers {
            if let Some(reader) = slot.as_ref() {
                if reader.is_finished() {
                    let reader = slot.take().expect("reader exists");
                    let _ = reader.join();
                } else {
                    pending = true;
                }
            }
        }
        if !pending || Instant::now() >= deadline {
            break;
        }
        thread::sleep(Duration::from_millis(5));
    }
    // Any still-running reader is detached. Its pipe is closed once the child
    // tree is gone, and returning must not wait forever for a stuck reader.
}

fn spawn_reader<R: Read + Send + 'static>(
    stream: R,
    capped: u64,
    sender: mpsc::Sender<(OutputChannel, Result<Vec<u8>, ()>)>,
    channel: OutputChannel,
) -> Result<JoinHandle<()>, ()> {
    thread::Builder::new()
        .name(match channel {
            OutputChannel::Stdout => "git-stdout".into(),
            OutputChannel::Stderr => "git-stderr".into(),
        })
        .spawn(move || {
            let mut bytes = Vec::new();
            let result = stream
                .take(capped)
                .read_to_end(&mut bytes)
                .map(|_| bytes)
                .map_err(|_| ());
            let _ = sender.send((channel, result));
        })
        .map_err(|_| ())
}

fn terminate_child(child: &mut Child, tree: &mut crate::process_tree::ChildTree) {
    tree.terminate();
    let _ = child.kill();
    let _ = child.wait();
}

fn git_failure_detail(stderr: &[u8]) -> &'static str {
    let text = String::from_utf8_lossy(stderr).to_ascii_lowercase();
    if text.contains("authentication failed")
        || text.contains("could not read username")
        || text.contains("could not read password")
        || text.contains("permission denied (publickey")
        || text.contains("permission denied (password")
        || text.contains("permission denied (keyboard-interactive")
        || text.contains("permission denied, please try again")
    {
        "Git could not authenticate with the remote. Check Git credentials or SSH access on the server, then retry."
    } else if text.contains("could not resolve host")
        || text.contains("failed to connect")
        || text.contains("connection timed out")
        || text.contains("connection refused")
        || text.contains("network is unreachable")
    {
        "Git could not reach the remote. Check the server's network connection and remote host, then retry."
    } else if text.contains("repository not found")
        || text.contains("does not appear to be a git repository")
    {
        "Git could not access the remote repository. Check the remote URL and repository permissions on the server."
    } else {
        "Git command exited with a non-zero status."
    }
}

#[cfg(test)]
mod tests {
    use super::super::normalize::LineRange;
    use super::*;
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::process::Output;
    use tempfile::TempDir;

    fn git_in(cwd: &Path, args: &[&str]) -> Output {
        std::process::Command::new("git")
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

    fn git_ok(cwd: &Path, args: &[&str]) -> String {
        let output = git_in(cwd, args);
        assert!(
            output.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).trim().to_owned()
    }

    fn git_succeeds(cwd: &Path, args: &[&str]) -> bool {
        git_in(cwd, args).status.success()
    }

    fn commit_in(repo: &Path, path: &str, message: &str, contents: &str) -> String {
        fs::write(repo.join(path), contents).unwrap();
        git_ok(repo, &["add", path]);
        git_ok(repo, &["commit", "--quiet", "-m", message]);
        git_ok(repo, &["rev-parse", "HEAD"])
    }

    struct Repositories {
        root: TempDir,
        remote: PathBuf,
        workspace: PathBuf,
        worktrees: PathBuf,
        head_sha: String,
        lower_sha: String,
        upper_sha: String,
    }

    fn repositories() -> Repositories {
        let root = tempfile::tempdir().unwrap();
        let remote = root.path().join("remote");
        let workspace = root.path().join("workspace");
        fs::create_dir_all(&remote).unwrap();
        git_ok(&remote, &["init", "--quiet", "--initial-branch=main"]);
        git_ok(&remote, &["config", "user.email", "test@example.com"]);
        git_ok(&remote, &["config", "user.name", "Test"]);
        commit_in(&remote, "base.txt", "base", "base");
        git_ok(&remote, &["checkout", "--quiet", "-b", "stack-base"]);
        let lower_sha = commit_in(&remote, "lower.txt", "lower layer", "lower layer");
        git_ok(&remote, &["checkout", "--quiet", "-b", "feature"]);
        let feature = (1..=10)
            .map(|line| format!("line {line}"))
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        let head_sha = commit_in(&remote, "feature.txt", "the change", &feature);
        git_ok(&remote, &["checkout", "--quiet", "-b", "upper"]);
        let upper_sha = commit_in(&remote, "upper.txt", "upper layer", "upper layer");
        git_ok(&remote, &["checkout", "--quiet", "main"]);
        commit_in(&remote, "unrelated.txt", "main moved on", "main moved on");
        git_ok(
            root.path(),
            &[
                "clone",
                "--quiet",
                remote.to_str().unwrap(),
                workspace.to_str().unwrap(),
            ],
        );
        let worktrees = root.path().join("worktrees");
        Repositories {
            root,
            remote,
            workspace,
            worktrees,
            head_sha,
            lower_sha,
            upper_sha,
        }
    }

    fn input<'a>(
        repos: &'a Repositories,
        remote_url: &'a str,
        run_id: &'a str,
    ) -> CheckoutInput<'a> {
        CheckoutInput {
            workspace_root: &repos.workspace,
            worktrees_dir: &repos.worktrees,
            remote_name: "origin",
            remote_url,
            provider: "github",
            number: 7,
            base_branch: "stack-base",
            head_branch: "feature",
            head_sha: &repos.head_sha,
            run_id,
        }
    }

    fn ref_exists(cwd: &Path, name: &str) -> bool {
        git_succeeds(cwd, &["rev-parse", "--verify", "--quiet", name])
    }

    fn worktree_paths(cwd: &Path) -> Vec<PathBuf> {
        git_ok(cwd, &["worktree", "list", "--porcelain"])
            .lines()
            .filter_map(|line| line.strip_prefix("worktree "))
            .map(PathBuf::from)
            .collect()
    }

    fn assert_cleaned_up(repos: &Repositories, path: &Path, base_ref: &str) {
        assert!(!path.exists(), "worktree folder remains");
        assert!(!ref_exists(&repos.workspace, base_ref), "base ref remains");
        assert!(
            worktree_paths(&repos.workspace)
                .iter()
                .all(|candidate| candidate != path),
            "worktree remains registered"
        );
        assert!(
            fs::read_dir(&repos.worktrees)
                .map(|mut entries| entries.next().is_none())
                .unwrap_or(true),
            "temporary worktree directory remains"
        );
    }

    fn assert_no_leftovers(repos: &Repositories, base_ref: &str) {
        assert!(!ref_exists(&repos.workspace, base_ref), "base ref remains");
        assert!(
            worktree_paths(&repos.workspace)
                .iter()
                .all(|path| !path.to_string_lossy().contains("review-guide-")),
            "temporary worktree remains registered"
        );
        assert!(
            fs::read_dir(&repos.worktrees)
                .map(|mut entries| entries.next().is_none())
                .unwrap_or(true),
            "temporary worktree directory remains"
        );
    }

    #[test]
    fn reads_change_and_cleans_up_on_drop() {
        let repos = repositories();
        let remote_url = repos.remote.to_str().unwrap();
        let checkout = checkout_head(&input(&repos, remote_url, "run-1")).unwrap();
        let path = checkout.path().to_path_buf();
        assert!(path.exists());
        assert_eq!(git_ok(&path, &["rev-parse", "HEAD"]), repos.head_sha);
        assert_eq!(checkout.base_commit(), repos.lower_sha);
        let change = checkout.change().unwrap();
        assert_eq!(change.files, vec!["feature.txt"]);
        let hunks = change.hunks.get("feature.txt").unwrap();
        assert_eq!(hunks.new, vec![LineRange { start: 1, end: 10 }]);
        assert!(hunks.old.is_empty());
        let base_ref = "refs/t3/review-guide/run-1/base";
        assert!(ref_exists(&repos.workspace, base_ref));
        drop(checkout);
        assert_cleaned_up(&repos, &path, base_ref);
    }

    #[test]
    fn change_reads_the_diff_and_cleans_up() {
        let repos = repositories();
        let remote_url = repos.remote.to_str().unwrap();
        let checkout = checkout_head(&input(&repos, remote_url, "run-change")).unwrap();
        assert_eq!(checkout.change().unwrap().files, vec!["feature.txt"]);
        drop(checkout);
        assert_no_leftovers(&repos, "refs/t3/review-guide/run-change/base");
    }

    #[test]
    fn matches_a_renamed_remote_by_its_rewritten_or_configured_url() {
        for configured in [false, true] {
            let repos = repositories();
            let fork = repos.root.path().join("fork");
            git_ok(
                repos.root.path(),
                &[
                    "clone",
                    "--quiet",
                    repos.remote.to_str().unwrap(),
                    fork.to_str().unwrap(),
                ],
            );
            git_ok(&fork, &["branch", "stack-base", "main~1"]);
            git_ok(
                &repos.workspace,
                &["remote", "rename", "origin", "upstream"],
            );
            git_ok(
                &repos.workspace,
                &["remote", "add", "origin", fork.to_str().unwrap()],
            );
            let remote_url = repos.remote.to_str().unwrap();
            let rewrite_key = format!("url.{remote_url}.insteadOf");
            git_ok(
                &repos.workspace,
                &["config", &rewrite_key, "review-upstream:"],
            );
            git_ok(
                &repos.workspace,
                &["remote", "set-url", "upstream", "review-upstream:"],
            );
            let expected = if configured {
                "review-upstream:"
            } else {
                remote_url
            };
            let run_id = if configured {
                "run-configured"
            } else {
                "run-rewritten"
            };
            let checkout = checkout_head(&input(&repos, expected, run_id)).unwrap();
            let change = checkout.change().unwrap();
            assert_eq!(change.files, vec!["feature.txt"], "configured={configured}");
            drop(checkout);
            assert_no_leftovers(&repos, &format!("refs/t3/review-guide/{run_id}/base"));
        }
    }

    #[test]
    fn matches_a_remote_after_removing_url_credentials() {
        let repos = repositories();
        let credential_url = "https://user:secret@example.com/acme/app.git";
        let expected = "https://example.com/acme/app.git";
        git_ok(
            &repos.workspace,
            &["remote", "set-url", "origin", credential_url],
        );
        let rewrite_key = format!("url.file://{}.insteadOf", repos.remote.to_str().unwrap());
        git_ok(&repos.workspace, &["config", &rewrite_key, credential_url]);
        let checkout = checkout_head(&input(&repos, expected, "run-credential")).unwrap();
        assert_eq!(checkout.change().unwrap().files, vec!["feature.txt"]);
        drop(checkout);
        assert_no_leftovers(&repos, "refs/t3/review-guide/run-credential/base");

        // The raw locator is credential-bearing while the configured remote is not.
        git_ok(&repos.workspace, &["remote", "set-url", "origin", expected]);
        git_ok(
            &repos.workspace,
            &["config", "--add", &rewrite_key, expected],
        );
        let checkout = checkout_head(&input(&repos, credential_url, "run-raw-locator")).unwrap();
        assert_eq!(checkout.change().unwrap().files, vec!["feature.txt"]);
        drop(checkout);
        assert_no_leftovers(&repos, "refs/t3/review-guide/run-raw-locator/base");

        let error = checkout_head(&input(
            &repos,
            "https://other.example/acme/app.git",
            "run-missing",
        ))
        .err()
        .unwrap();
        assert_eq!(
            error.detail(),
            "This project's checkout no longer has a remote for the pull request's repository."
        );
        assert!(!error.detail().contains("secret"));
        assert!(!error.detail().contains("user"));
        assert!(!format!("{error:?}").contains("secret"));
    }

    #[cfg(unix)]
    #[test]
    fn disables_hooks_textconv_and_external_diff() {
        use std::os::unix::fs::PermissionsExt;

        fn make_executable(path: &Path) {
            let mut permissions = fs::metadata(path).unwrap().permissions();
            permissions.set_mode(0o755);
            fs::set_permissions(path, permissions).unwrap();
        }

        let repos = repositories();
        let script_dir = repos.root.path().join("scripts");
        let textconv_marker = repos.root.path().join("textconv-ran");
        let external_marker = repos.root.path().join("external-ran");
        let hook_marker = repos.root.path().join("hook-ran");
        fs::create_dir_all(&script_dir).unwrap();
        fs::create_dir_all(repos.workspace.join(".git/info")).unwrap();
        let textconv = script_dir.join("textconv.sh");
        fs::write(
            &textconv,
            format!(
                "#!/bin/sh\ntouch '{}'\ncat \"$1\"\n",
                textconv_marker.display()
            ),
        )
        .unwrap();
        make_executable(&textconv);
        let external = script_dir.join("external.sh");
        fs::write(
            &external,
            format!("#!/bin/sh\ntouch '{}'\nexit 0\n", external_marker.display()),
        )
        .unwrap();
        make_executable(&external);
        fs::write(
            repos.workspace.join(".git/info/attributes"),
            "feature.txt diff=blank\n",
        )
        .unwrap();
        git_ok(
            &repos.workspace,
            &["config", "diff.blank.textconv", textconv.to_str().unwrap()],
        );
        git_ok(
            &repos.workspace,
            &["config", "diff.external", external.to_str().unwrap()],
        );
        let hooks = repos.workspace.join(".git/hooks");
        fs::create_dir_all(&hooks).unwrap();
        for hook in ["post-checkout", "reference-transaction"] {
            let path = hooks.join(hook);
            fs::write(
                &path,
                format!("#!/bin/sh\ntouch '{}'\nexit 1\n", hook_marker.display()),
            )
            .unwrap();
            make_executable(&path);
        }
        let remote_url = repos.remote.to_str().unwrap();
        let checkout = checkout_head(&input(&repos, remote_url, "run-safety")).unwrap();
        let change = checkout.change().unwrap();
        assert_eq!(change.files, vec!["feature.txt"]);
        drop(checkout);
        assert_eq!(
            change.hunks.get("feature.txt").unwrap().new,
            vec![LineRange { start: 1, end: 10 }]
        );
        assert!(!hook_marker.exists(), "a git hook ran");
        assert!(!textconv_marker.exists(), "a textconv driver ran");
        assert!(!external_marker.exists(), "an external diff ran");
        assert_no_leftovers(&repos, "refs/t3/review-guide/run-safety/base");
    }

    #[test]
    fn head_branch_is_never_passed_as_an_option() {
        let repos = repositories();
        let new_head = commit_in(&repos.remote, "later.txt", "later", "later");
        let short = &new_head[..7];
        let injected = repos.root.path().join("injected");
        let head_branch = format!("--upload-pack=touch {}", injected.display());
        let mut input = input(&repos, repos.remote.to_str().unwrap(), "run-head-branch");
        input.head_sha = short;
        input.head_branch = &head_branch;
        input.provider = "bitbucket";
        let error = checkout_head(&input).err().unwrap();
        assert!(error.detail().contains("Could not find head"));
        assert!(!injected.exists());
        assert_no_leftovers(&repos, "refs/t3/review-guide/run-head-branch/base");
    }

    #[test]
    fn refuses_an_invalid_head_without_injection_or_leftovers() {
        let repos = repositories();
        let injected = repos.root.path().join("injected");
        let reported = format!("--upload-pack=touch {}", injected.display());
        let mut input = input(&repos, repos.remote.to_str().unwrap(), "run-refused");
        input.head_sha = &reported;
        let error = checkout_head(&input).err().unwrap();
        assert_eq!(
            error.detail(),
            "The host reported a head for #7 that is not a commit hash."
        );
        assert!(!error.detail().contains("refs/merge-requests/"));
        assert!(!injected.exists());
        assert_no_leftovers(&repos, "refs/t3/review-guide/run-refused/base");
    }

    #[test]
    fn refuses_an_invalid_base_branch_before_fetching() {
        let repos = repositories();
        for base_branch in ["stack-base:bad", "+stack-base"] {
            let mut input = input(&repos, repos.remote.to_str().unwrap(), "run-base");
            input.base_branch = base_branch;
            let error = checkout_head(&input).err().unwrap();
            assert_eq!(
                error.detail(),
                "The pull request's base branch name is not one git can fetch."
            );
            assert_no_leftovers(&repos, "refs/t3/review-guide/run-base/base");
        }
        let injected = repos.root.path().join("injected");
        let reported = format!("--upload-pack=touch {}", injected.display());
        let mut input = input(&repos, repos.remote.to_str().unwrap(), "run-base");
        input.base_branch = &reported;
        let error = checkout_head(&input).err().unwrap();
        assert_eq!(
            error.detail(),
            "The pull request's base branch name is not one git can fetch."
        );
        assert!(!injected.exists());
    }

    #[test]
    fn cleans_up_when_merge_base_fails() {
        let root = tempfile::tempdir().unwrap();
        let remote = root.path().join("remote");
        let workspace = root.path().join("workspace");
        let worktrees = root.path().join("worktrees");
        fs::create_dir_all(&remote).unwrap();
        git_ok(&remote, &["init", "--quiet", "--initial-branch=main"]);
        git_ok(&remote, &["config", "user.email", "test@example.com"]);
        git_ok(&remote, &["config", "user.name", "Test"]);
        commit_in(&remote, "base.txt", "base", "base");
        git_ok(&remote, &["checkout", "--quiet", "--orphan", "base"]);
        git_ok(&remote, &["rm", "-rf", "--quiet", "--ignore-unmatch", "."]);
        commit_in(&remote, "base-only.txt", "base only", "base only");
        git_ok(&remote, &["checkout", "--quiet", "--orphan", "head"]);
        git_ok(&remote, &["rm", "-rf", "--quiet", "--ignore-unmatch", "."]);
        let head_sha = commit_in(&remote, "head-only.txt", "head only", "head only");
        git_ok(
            root.path(),
            &[
                "clone",
                "--quiet",
                remote.to_str().unwrap(),
                workspace.to_str().unwrap(),
            ],
        );
        let input = CheckoutInput {
            workspace_root: &workspace,
            worktrees_dir: &worktrees,
            remote_name: "origin",
            remote_url: remote.to_str().unwrap(),
            provider: "github",
            number: 7,
            base_branch: "base",
            head_branch: "head",
            head_sha: &head_sha,
            run_id: "run-unrelated",
        };
        let error = checkout_head(&input).err().unwrap();
        assert_eq!(error.detail(), "Git command exited with a non-zero status.");
        assert!(!ref_exists(
            &workspace,
            "refs/t3/review-guide/run-unrelated/base"
        ));
        assert!(worktree_paths(&workspace)
            .iter()
            .all(|path| !path.to_string_lossy().contains("review-guide-")));
        assert!(fs::read_dir(&worktrees)
            .map(|mut entries| entries.next().is_none())
            .unwrap_or(true));
    }

    #[test]
    fn cleans_up_when_unwinding() {
        let repos = repositories();
        let remote_url = repos.remote.to_str().unwrap();
        let workspace = repos.workspace.clone();
        let worktrees = repos.worktrees.clone();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let checkout = checkout_head(&input(&repos, remote_url, "run-panic")).unwrap();
            assert!(checkout.path().exists());
            panic!("cancelled");
        }));
        assert!(result.is_err());
        assert!(!ref_exists(
            &workspace,
            "refs/t3/review-guide/run-panic/base"
        ));
        assert!(worktree_paths(&workspace)
            .iter()
            .all(|path| !path.to_string_lossy().contains("review-guide-")));
        assert!(fs::read_dir(&worktrees)
            .map(|mut entries| entries.next().is_none())
            .unwrap_or(true));
    }

    #[test]
    fn cleans_up_when_worktree_removal_fails_without_pruning_unrelated_worktrees() {
        let repos = repositories();
        let unrelated = repos.root.path().join("unrelated-worktree");
        git_ok(
            &repos.workspace,
            &[
                "worktree",
                "add",
                "--quiet",
                "--detach",
                unrelated.to_str().unwrap(),
                "HEAD",
            ],
        );
        fs::remove_dir_all(&unrelated).unwrap();
        let remote_url = repos.remote.to_str().unwrap();
        let checkout = checkout_head(&input(&repos, remote_url, "run-locked")).unwrap();
        let path = checkout.path().to_path_buf();
        git_ok(
            &repos.workspace,
            &["worktree", "lock", path.to_str().unwrap()],
        );
        drop(checkout);

        assert!(!path.exists());
        assert!(worktree_paths(&repos.workspace)
            .iter()
            .all(|candidate| candidate != &path));
        assert!(worktree_paths(&repos.workspace)
            .iter()
            .any(|candidate| candidate.to_string_lossy().contains("unrelated-worktree")));
        assert!(fs::read_dir(&repos.worktrees)
            .map(|mut entries| entries.next().is_none())
            .unwrap_or(true));
        assert!(!ref_exists(
            &repos.workspace,
            "refs/t3/review-guide/run-locked/base"
        ));
    }

    #[test]
    fn resolves_stack_heads_best_effort_like_upstream() {
        let repos = repositories();
        let remote_url = repos.remote.to_str().unwrap();
        let mut layers = vec![
            ReviewGuideStackLayer {
                number: 6,
                title: Some("Lower".into()),
                head_sha: Some(repos.lower_sha.clone()),
                state: "open".into(),
            },
            ReviewGuideStackLayer {
                number: 7,
                title: Some("Add the feature".into()),
                head_sha: None,
                state: "open".into(),
            },
            ReviewGuideStackLayer {
                number: 8,
                title: Some("Upper".into()),
                head_sha: Some(repos.upper_sha[..12].to_owned()),
                state: "open".into(),
            },
            ReviewGuideStackLayer {
                number: 9,
                title: Some("Unpushed".into()),
                head_sha: Some("f".repeat(40)),
                state: "open".into(),
            },
            ReviewGuideStackLayer {
                number: 10,
                title: Some("No head".into()),
                head_sha: None,
                state: "closed".into(),
            },
        ];
        let branches = std::collections::HashMap::from([(8, "upper".to_owned())]);
        resolve_stack(
            &input(&repos, remote_url, "run-stack"),
            &mut layers,
            &branches,
        );
        assert_eq!(
            layers[0].head_sha.as_deref(),
            Some(repos.lower_sha.as_str())
        );
        assert_eq!(layers[1].head_sha.as_deref(), Some(repos.head_sha.as_str()));
        assert_eq!(
            layers[2].head_sha.as_deref(),
            Some(repos.upper_sha.as_str())
        );
        assert_eq!(layers[3].head_sha, None);
        assert_eq!(layers[4].head_sha, None);
        assert_eq!(layers[0].title.as_deref(), Some("Lower"));
        assert_eq!(layers[4].state, "closed");
    }

    #[test]
    fn resolves_stack_with_each_layers_branch_without_fetching_the_current_branch() {
        let repos = repositories();
        git_ok(&repos.remote, &["checkout", "--quiet", "feature"]);
        let new_feature = commit_in(
            &repos.remote,
            "feature-late.txt",
            "late feature",
            "late feature",
        );
        git_ok(&repos.remote, &["checkout", "--quiet", "upper"]);
        let new_upper = commit_in(&repos.remote, "upper-late.txt", "late upper", "late upper");
        let mut layers = vec![
            ReviewGuideStackLayer {
                number: 7,
                title: Some("Add the feature".into()),
                head_sha: None,
                state: "open".into(),
            },
            ReviewGuideStackLayer {
                number: 8,
                title: Some("Upper".into()),
                head_sha: Some(new_upper[..12].to_owned()),
                state: "open".into(),
            },
            ReviewGuideStackLayer {
                number: 9,
                title: Some("Feature branch".into()),
                head_sha: Some(new_feature[..12].to_owned()),
                state: "open".into(),
            },
        ];
        let branches = std::collections::HashMap::from([(8, "upper".to_owned())]);
        resolve_stack(
            &input(&repos, repos.remote.to_str().unwrap(), "run-stack-branches"),
            &mut layers,
            &branches,
        );
        assert_eq!(layers[0].head_sha.as_deref(), Some(repos.head_sha.as_str()));
        assert_eq!(layers[1].head_sha.as_deref(), Some(new_upper.as_str()));
        assert_eq!(layers[2].head_sha, None);
    }

    #[test]
    fn stack_resolution_skips_other_layers_after_the_shared_deadline() {
        let repos = repositories();
        let mut layers = vec![
            ReviewGuideStackLayer {
                number: 7,
                title: Some("Add the feature".into()),
                head_sha: None,
                state: "open".into(),
            },
            ReviewGuideStackLayer {
                number: 6,
                title: Some("Lower".into()),
                head_sha: Some(repos.lower_sha.clone()),
                state: "open".into(),
            },
        ];
        let branches = std::collections::HashMap::from([(6, "stack-base".to_owned())]);
        resolve_stack_until(
            &input(&repos, repos.remote.to_str().unwrap(), "run-stack-deadline"),
            &mut layers,
            &branches,
            Instant::now() - Duration::from_secs(1),
        );
        assert_eq!(layers[0].head_sha.as_deref(), Some(repos.head_sha.as_str()));
        assert_eq!(layers[1].head_sha, None);
    }

    #[test]
    fn stack_resolution_shared_deadline_clamps_command_limits() {
        let deadline = Instant::now() + Duration::from_secs(30);
        let clamped = limits_until(LONG_LIMITS, Some(deadline)).unwrap();
        assert_eq!(clamped.max_output_bytes, LONG_LIMITS.max_output_bytes);
        assert!(clamped.timeout <= Duration::from_secs(30));
        assert!(clamped.timeout < LONG_LIMITS.timeout);
        assert!(limits_until(
            DEFAULT_LIMITS,
            Some(Instant::now() - Duration::from_secs(1))
        )
        .is_none());
    }

    #[cfg(unix)]
    #[test]
    fn stack_resolution_shared_deadline_bounds_a_git_command() {
        let deadline = Instant::now() + Duration::from_millis(150);
        let limits = limits_until(LONG_LIMITS, Some(deadline)).unwrap();
        let mut command = std::process::Command::new("sh");
        command.args(["-c", "sleep 5"]);
        let started = Instant::now();
        let error = run_command(command, limits).err().unwrap();
        assert_eq!(error.detail(), "Git command timed out.");
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn matches_upstream_timeouts_and_diff_cap() {
        assert_eq!(DEFAULT_LIMITS.timeout, Duration::from_secs(30));
        assert_eq!(DEFAULT_LIMITS.max_output_bytes, 1_000_000);
        assert_eq!(LONG_LIMITS.timeout, Duration::from_secs(5 * 60));
        assert_eq!(LONG_LIMITS.max_output_bytes, 1_000_000);
        assert_eq!(DIFF_LIMITS.timeout, Duration::from_secs(60));
        assert_eq!(DIFF_LIMITS.max_output_bytes, 64 * 1024 * 1024);
    }

    #[cfg(unix)]
    fn wait_until_gone(pid: i32) {
        for _ in 0..100 {
            // SAFETY: kill(2) with signal 0 only checks whether the pid exists.
            if unsafe { libc::kill(pid, 0) } != 0 {
                return;
            }
            thread::sleep(Duration::from_millis(20));
        }
        panic!("process {pid} survived");
    }

    #[cfg(unix)]
    #[test]
    fn times_out_and_kills_the_child_process_group() {
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("sleep.pid");
        let script = format!("sleep 30 & echo $! > '{}'; wait", pid_file.display());
        let mut command = std::process::Command::new("sh");
        command.args(["-c", &script]);
        let started = Instant::now();
        let error = run_command(
            command,
            Limits {
                timeout: Duration::from_millis(500),
                max_output_bytes: 1024,
            },
        )
        .err()
        .unwrap();
        assert_eq!(error.detail(), "Git command timed out.");
        assert!(started.elapsed() < Duration::from_secs(5));
        let pid: i32 = fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        wait_until_gone(pid);
    }

    #[test]
    fn waiting_for_stuck_pipe_readers_is_bounded() {
        let (sender, receiver) = mpsc::channel::<()>();
        let blocked = thread::spawn(move || {
            let _ = receiver.recv();
        });
        let finished = thread::spawn(|| {});
        let started = Instant::now();
        join_readers([blocked, finished]);
        assert!(started.elapsed() < Duration::from_secs(2));
        drop(sender);
    }

    #[cfg(unix)]
    #[test]
    fn stops_at_output_limit_on_either_stream() {
        for redirect in ["", " >&2"] {
            let dir = tempfile::tempdir().unwrap();
            let pid_file = dir.path().join("writer.pid");
            let script = format!(
                "trap '' PIPE; echo $$ > '{}'; yes x{redirect}",
                pid_file.display()
            );
            let mut command = std::process::Command::new("sh");
            command.args(["-c", &script]);
            let started = Instant::now();
            let error = run_command(
                command,
                Limits {
                    timeout: Duration::from_secs(10),
                    max_output_bytes: 1024,
                },
            )
            .err()
            .unwrap();
            assert_eq!(
                error.detail(),
                "Git output exceeded 1024 bytes and was truncated."
            );
            assert!(started.elapsed() < Duration::from_secs(5));
            let pid: i32 = fs::read_to_string(&pid_file)
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            wait_until_gone(pid);
        }
    }

    #[test]
    fn strips_remote_url_credentials_like_the_reference() {
        assert_eq!(
            without_remote_url_credentials("https://user:secret@example.com/acme/app.git"),
            "https://example.com/acme/app.git"
        );
        assert_eq!(
            without_remote_url_credentials(
                "https://user:secret@example.com/acme/app.git?token=x#frag"
            ),
            "https://example.com/acme/app.git#frag"
        );
        assert_eq!(
            without_remote_url_credentials("ssh://git@example.com/acme/app.git?x=1"),
            "ssh://git@example.com/acme/app.git?x=1"
        );
        assert_eq!(
            without_remote_url_credentials("ssh://user:secret@example.com/acme/app"),
            "ssh://user@example.com/acme/app"
        );
        assert_eq!(
            without_remote_url_credentials("ext::https://user:secret@example.com/acme/app?q#f"),
            "ext::https://example.com/acme/app#f"
        );
        assert_eq!(
            without_remote_url_credentials("git@example.com:acme/app.git"),
            "git@example.com:acme/app.git"
        );
        assert!(first_line_matches(
            b"https://example.com/acme/app.git\n",
            "https://user:secret@example.com/acme/app.git"
        ));
        assert!(first_line_matches(
            b"https://user:secret@example.com/acme/app.git\n",
            "https://example.com/acme/app.git"
        ));
    }
}

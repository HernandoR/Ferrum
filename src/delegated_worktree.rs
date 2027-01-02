//! The worktree of a delegated child with `isolation: "worktree"`, prepared as the reference's
//! `ThreadLaunchService.prepareRun` prepares a run that waits for its workspace
//! (`workspacePreparation`): a checkout of the parent's commit on a temporary `not3/<hex>` branch,
//! recorded on the child thread, renamed to a generated name, then the project's setup script and
//! the run's release. The progress shows in the thread's worktree setup
//! (`subscribeWorktreeSetup`). A failure fails the run (`prepared-run.fail`) and removes a
//! worktree it never recorded; a run cancelled before its release has its worktree removed.
use crate::mcp_oauth::McpHost;
use crate::title_generation::{branch, runner};
use crate::AppState;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

/// `BRANCH_NAME_TIMEOUT`: the agent waits for its branch name.
const BRANCH_NAME_TIMEOUT: Duration = Duration::from_secs(20);
const STAGES: [&str; 5] = ["fetch", "checkout", "submodules", "setup-script", "agent"];

/// What a preparing run asked for.
struct Preparation {
    project_id: String,
    root: String,
    base_ref: String,
    message: String,
    attachments: Vec<Value>,
    scripts: Vec<Value>,
    /// The branch the launch named, instead of a generated one.
    branch: Option<String>,
    /// Start from the base as its remote has it (`startFromOrigin`).
    start_from_origin: bool,
    /// The strategy as the launch gave it (its `repositories`, for a task folder).
    strategy: Value,
}

async fn load(state: &AppState, thread_id: &str, run_id: &str) -> Option<Preparation> {
    let store = state.store.read().await;
    let thread = store.threads.get(thread_id)?;
    let run = thread
        .runs
        .iter()
        .find(|run| run.wire_id() == run_id && run.status == "preparing")?;
    let row = thread.stored_row();
    let strategy = &row["runExtras"][run_id]["workspacePreparation"];
    if strategy["type"] != "worktree" {
        return None;
    }
    let project = store
        .project_rows
        .get(&thread.project_id)
        .filter(|row| row["deletedAt"].is_null())?;
    let message = run
        .user_message_id
        .as_ref()
        .and_then(|id| thread.messages.iter().find(|message| &message.id == id));
    Some(Preparation {
        project_id: thread.project_id.clone(),
        root: project["workspaceRoot"].as_str()?.to_owned(),
        base_ref: strategy["baseRef"].as_str()?.to_owned(),
        message: message.map(|m| m.content.clone()).unwrap_or_default(),
        attachments: message
            .and_then(|m| m.wire.as_deref())
            .and_then(|wire| wire["attachments"].as_array().cloned())
            .unwrap_or_default(),
        scripts: project["scripts"].as_array().cloned().unwrap_or_default(),
        branch: strategy["branch"]
            .as_str()
            .map(str::trim)
            .filter(|b| !b.is_empty())
            .map(str::to_owned),
        start_from_origin: strategy["startFromOrigin"] == true,
        strategy: strategy.clone(),
    })
}

/// Runs git in `cwd`: its trimmed output, when it succeeds.
async fn git(cwd: &str, args: &[&str]) -> Option<String> {
    let output = crate::login_shell::tokio_command("git")
        .args(args)
        .current_dir(cwd)
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true)
        .output()
        .await
        .ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

/// An omitted base belongs to this checkout, even when a peer requested it.
pub(crate) async fn default_base(root: &str) -> String {
    let remotes = git(root, &["remote"]).await.unwrap_or_default();
    let remote = remotes
        .lines()
        .find(|name| *name == "origin")
        .or_else(|| remotes.lines().next());
    if let Some(remote) = remote {
        if let Some(name) = git(
            root,
            &[
                "symbolic-ref",
                "--quiet",
                "--short",
                &format!("refs/remotes/{remote}/HEAD"),
            ],
        )
        .await
        {
            return name;
        }
    }
    git(root, &["symbolic-ref", "--quiet", "--short", "HEAD"])
        .await
        .unwrap_or_else(|| "HEAD".into())
}

/// `resolveWorktreeBaseRemote`: the remote the base branch tracks, else `origin`.
async fn base_remote(cwd: &str, base_ref: &str) -> Option<String> {
    if let Some((remote, _)) = base_ref.split_once('/') {
        if git(cwd, &["remote"])
            .await
            .is_some_and(|names| names.lines().any(|name| name == remote))
        {
            return Some(remote.to_owned());
        }
    }
    let tracked = git(
        cwd,
        &["config", "--get", &format!("branch.{base_ref}.remote")],
    )
    .await
    .filter(|remote| !remote.is_empty() && remote != ".");
    let remote = tracked.unwrap_or_else(|| "origin".to_owned());
    git(cwd, &["remote", "get-url", &remote])
        .await
        .map(|_| remote)
}

/// `fetchWorktreeBaseCommit`: the base's commit as `remote` has it now.
async fn fetch_base(cwd: &str, remote: &str, base_ref: &str) -> Option<String> {
    let branch = base_ref
        .strip_prefix(&format!("{remote}/"))
        .unwrap_or(base_ref);
    git(
        cwd,
        &["fetch", "--quiet", "--no-tags", "--", remote, branch],
    )
    .await?;
    git(
        cwd,
        &["rev-parse", "--verify", "--quiet", "FETCH_HEAD^{commit}"],
    )
    .await
}

/// `checkWorktreeBase`: refuses a worktree launch before any thread exists when
/// the project is no Git repository, its base resolves to no commit, or the
/// branch it names exists. The refusal is its message and the hint for it.
pub(crate) async fn check_base(
    root: &str,
    title: &str,
    strategy: &Value,
) -> Result<(), (String, String)> {
    let base_ref = strategy["baseRef"].as_str().unwrap_or_default();
    let start_from_origin = strategy["startFromOrigin"] == true;
    // A plain project folder holding repositories gets a task folder; its base and branch are
    // each repository's (`checkWorktreeBase` returns early for a planned non-repository).
    if !std::path::Path::new(root).join(".git").exists() {
        match crate::task_folders::plan(root, strategy).await {
            Ok(Some(_)) => return Ok(()),
            Ok(None) => {}
            Err(detail) => {
                return Err((
                    detail,
                    "Pass `repositories` paths of this project's repositories.".into(),
                ))
            }
        }
    }
    if git(root, &["rev-parse", "--show-toplevel"]).await.is_none() {
        return Err((
            format!("Project \"{title}\" ({root}) is not a Git repository."),
            "Use workspaceStrategy: {type: \"root\"}, or pass the projectId of a Git repository."
                .into(),
        ));
    }
    let has_commit = |name: String| async move {
        git(
            root,
            &[
                "rev-parse",
                "--verify",
                "--quiet",
                &format!("{name}^{{commit}}"),
            ],
        )
        .await
        .is_some()
    };
    let resolves = has_commit(base_ref.to_owned()).await
        || (start_from_origin
            && match base_remote(root, base_ref).await {
                Some(remote) => fetch_base(root, &remote, base_ref).await.is_some(),
                None => false,
            })
        // `git worktree add` takes a remote-tracking branch or tag of that name.
        || git(
            root,
            &[
                "for-each-ref",
                "--count=1",
                "--format=%(refname)",
                &format!("refs/remotes/*/{base_ref}"),
                &format!("refs/tags/{base_ref}"),
            ],
        )
        .await
        .is_some_and(|found| !found.is_empty())
        || !has_commit("HEAD".to_owned()).await;
    if !resolves {
        let hint = if start_from_origin {
            "Pass a branch, tag, or commit that exists there; no remote of the project has it either."
        } else {
            "Pass a branch, tag, or commit that exists there, or set startFromOrigin:true if it exists only on a remote."
        };
        return Err((
            format!("Base ref \"{base_ref}\" does not resolve to a commit in project \"{title}\" ({root})."),
            hint.into(),
        ));
    }
    if let Some(branch) = strategy["branch"].as_str().filter(|b| !b.trim().is_empty()) {
        if has_commit(format!("refs/heads/{branch}")).await {
            return Err((
                format!("Branch \"{branch}\" already exists in project \"{title}\"."),
                "Pass a branch name that does not exist yet, or omit branch to get a generated name."
                    .into(),
            ));
        }
    }
    Ok(())
}

/// Whether the run waits to start in the project's own checkout (`{type: "root"}`).
async fn waits_in_root(state: &AppState, thread_id: &str, run_id: &str) -> bool {
    let store = state.store.read().await;
    store.threads.get(thread_id).is_some_and(|thread| {
        thread
            .runs
            .iter()
            .any(|run| run.wire_id() == run_id && run.status == "preparing")
            && thread.stored_row()["runExtras"][run_id]["workspacePreparation"]["type"] == "root"
    })
}

fn message_of(error: &Value) -> String {
    error["detail"]
        .as_str()
        .or_else(|| error["message"].as_str())
        .unwrap_or("The workspace operation could not be completed.")
        .to_owned()
}

async fn vcs(state: &Arc<AppState>, method: &str, input: Value) -> Result<Value, String> {
    state
        .workspace_call(format!("vcs.{method}"), input)
        .await
        .map_err(|error| message_of(&error))
}

/// Whether `refName` names a commit in the repository at `cwd`.
async fn has_commit(state: &Arc<AppState>, cwd: &str, ref_name: &str) -> bool {
    vcs(
        state,
        "resolveCommit",
        json!({"cwd": cwd, "revision": ref_name}),
    )
    .await
    .is_ok()
}

async fn dispatch(state: &Arc<AppState>, command: Value) -> Result<u64, String> {
    McpHost::dispatch(state, command)
        .await
        .map_err(|error| message_of(&error))
}

/// The generated branch name for the child's task, as the model returned it.
async fn generate_branch_name(
    state: &Arc<AppState>,
    project_id: &str,
    cwd: &str,
    message: &str,
    attachments: &[Value],
) -> Result<(String, bool), String> {
    let settings = state.settings.internal().map_err(|e| e.to_string())?;
    let naming = branch::Naming::from_settings(&crate::title_generation::project_settings(
        &settings, project_id,
    ));
    let writer = &settings["sourceControlWriterModelSelection"];
    let selection = if writer.is_object() {
        writer.clone()
    } else {
        crate::title_generation::project_setting(
            &settings,
            project_id,
            "textGenerationModelSelection",
        )
    };
    let prompt = branch::build_branch_name_prompt(message, attachments, &naming);
    let generated = tokio::time::timeout(
        BRANCH_NAME_TIMEOUT,
        runner::generate_branch_name(
            state,
            &settings,
            runner::Request {
                cwd,
                prompt: &prompt,
                attachments,
                selection,
                project_id,
                output: runner::OutputKind::Branch,
            },
        ),
    )
    .await
    .map_err(|_| "Timed out after 20 seconds.".to_owned())??;
    Ok((
        branch::format_generated_branch_name(&generated, &naming),
        naming.mode == "custom",
    ))
}

/// Prepares `run_id` of `thread_id`, a delegated child's run that waits for its worktree.
pub(crate) async fn prepare(state: Arc<AppState>, command_id: &str, thread_id: &str, run_id: &str) {
    // A run in the project's own checkout has nothing to prepare: it starts.
    if waits_in_root(&state, thread_id, run_id).await {
        let released = dispatch(
            &state,
            json!({
                "type": "prepared-run.release",
                "commandId": format!("{command_id}:release"),
                "threadId": thread_id,
                "runId": run_id,
            }),
        )
        .await;
        if let Err(error) = released {
            tracing::warn!(%error, thread_id, "failed to start a run in its project's checkout");
        }
        return;
    }
    let Some(preparation) = load(&state, thread_id, run_id).await else {
        return;
    };
    let tracker = state.worktree_setup.clone();
    let (cancel, mut cancelled) = tokio::sync::oneshot::channel();
    tracker.begin(
        thread_id,
        None,
        Some(&preparation.base_ref),
        &STAGES,
        cancel,
    );
    let mut created: Option<(String, String)> = None;
    let outcome = run(
        &state,
        command_id,
        thread_id,
        run_id,
        &preparation,
        &mut created,
        &mut cancelled,
    )
    .await;
    match outcome {
        Ok(()) => {
            tracker.finish(thread_id, "done", None);
        }
        Err(Failure { detail, cancelled }) => {
            tracker.finish(
                thread_id,
                if cancelled { "cancelled" } else { "failed" },
                (!cancelled).then_some(detail.as_str()),
            );
            let task_folder = created
                .as_ref()
                .and_then(|(path, _)| {
                    crate::task_folders::find_containing(&state.local.data_dir, path)
                })
                .filter(|folder| {
                    created
                        .as_ref()
                        .is_some_and(|(path, _)| *path == folder.project_path)
                });
            if let (Some(folder), Some((_, branch))) = (&task_folder, &created) {
                let removal = crate::task_folders::remove(
                    folder,
                    true,
                    Some(branch),
                    Some(&state.local.data_dir),
                )
                .await;
                let kept = removal.kept;
                if kept.is_empty() {
                    let _ = dispatch(
                        &state,
                        json!({
                            "type": "thread.metadata.update",
                            "commandId": format!("{command_id}:cancel-workspace"),
                            "threadId": thread_id,
                            "worktreePath": null,
                            "branch": null,
                        }),
                    )
                    .await;
                } else {
                    tracing::warn!(?kept, "failed to remove an abandoned task folder");
                }
            } else if let Some((path, branch)) = created {
                let removed = vcs(
                    &state,
                    "removeWorktree",
                    json!({"cwd": preparation.root, "path": path, "force": true}),
                )
                .await;
                match removed {
                    Ok(_) => {
                        delete_local_branch(&preparation.root, &branch).await;
                        let _ = dispatch(
                            &state,
                            json!({
                                "type": "thread.metadata.update",
                                "commandId": format!("{command_id}:cancel-workspace"),
                                "threadId": thread_id,
                                "worktreePath": null,
                                "branch": null,
                            }),
                        )
                        .await;
                    }
                    Err(error) => tracing::warn!(
                        %error, path, "failed to remove an abandoned thread worktree"
                    ),
                }
            }
            let still_preparing = state
                .store
                .read()
                .await
                .threads
                .get(thread_id)
                .and_then(|thread| thread.runs.iter().find(|run| run.wire_id() == run_id))
                .is_some_and(|run| run.status == "preparing");
            if still_preparing {
                let message = if cancelled {
                    "Worktree setup cancelled.".to_owned()
                } else {
                    detail
                };
                let failed = dispatch(
                    &state,
                    json!({
                        "type": "prepared-run.fail",
                        "commandId": format!("{command_id}:fail"),
                        "threadId": thread_id,
                        "runId": run_id,
                        "failure": {
                            "class": "validation_error",
                            "message": message,
                            "retryable": false,
                        },
                    }),
                )
                .await;
                if let Err(error) = failed {
                    tracing::warn!(%error, thread_id, "failed to record a worktree preparation failure");
                }
            }
        }
    }
}

/// Deletes the abandoned worktree's branch, as `deleteLocalBranch` with `force`.
async fn delete_local_branch(root: &str, branch: &str) {
    let deleted = crate::login_shell::tokio_command("git")
        .args(["branch", "-D", "--", branch])
        .current_dir(root)
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true)
        .output()
        .await;
    if !deleted.is_ok_and(|output| output.status.success()) {
        tracing::warn!(branch, "could not delete an abandoned worktree branch");
    }
}

struct Failure {
    detail: String,
    cancelled: bool,
}

impl From<String> for Failure {
    fn from(detail: String) -> Self {
        Failure {
            detail,
            cancelled: false,
        }
    }
}

/// Whether the run still waits for its workspace: a cancelled task or stopped thread ends it.
async fn preparing(state: &AppState, thread_id: &str, run_id: &str) -> bool {
    state
        .store
        .read()
        .await
        .threads
        .get(thread_id)
        .and_then(|thread| thread.runs.iter().find(|run| run.wire_id() == run_id))
        .is_some_and(|run| run.status == "preparing")
}

async fn run(
    state: &Arc<AppState>,
    command_id: &str,
    thread_id: &str,
    run_id: &str,
    preparation: &Preparation,
    created: &mut Option<(String, String)>,
    cancelled: &mut tokio::sync::oneshot::Receiver<()>,
) -> Result<(), Failure> {
    let tracker = state.worktree_setup.clone();
    let root = preparation.root.as_str();
    let stop = |cancelled: &mut tokio::sync::oneshot::Receiver<()>| {
        let fired = !matches!(
            cancelled.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        );
        fired.then(|| Failure {
            detail: "Worktree setup cancelled.".into(),
            cancelled: true,
        })
    };
    // A temporary branch until the generated name arrives.
    let settings = state.settings.internal().unwrap_or_default();
    let naming = branch::Naming::from_settings(&crate::title_generation::project_settings(
        &settings,
        &preparation.project_id,
    ));
    let hex = crate::platform::uuid_v4().simple().to_string();
    let mut branch_name = branch::temporary_branch(&hex);
    if naming.mode == "static" {
        let token = &branch_name[branch_name.len() - 8..];
        let mut fixed = naming.clone();
        fixed.mode = "static".into();
        branch_name = branch::format_generated_branch_name(token, &fixed);
    }
    // A launch that named its branch uses it as it is.
    if let Some(named) = &preparation.branch {
        branch_name = named.clone();
    }
    // A project folder holding several repositories gets a task folder.
    let task_plan = crate::task_folders::plan(root, &preparation.strategy)
        .await
        .map_err(|detail| Failure {
            detail: format!("Workspace preparation failed during provision worktree: {detail}"),
            cancelled: false,
        })?;
    // A task folder's generated branch keeps its temporary name for now.
    let name_wanted = task_plan.is_none()
        && preparation.branch.is_none()
        && !preparation.message.is_empty()
        && (naming.mode == "static" || branch::is_temporary_branch(&branch_name));
    let name_generation = async {
        if name_wanted {
            Some(
                generate_branch_name(
                    state,
                    &preparation.project_id,
                    root,
                    &preparation.message,
                    &preparation.attachments,
                )
                .await,
            )
        } else {
            None
        }
    };
    let create = async {
        dispatch(
            state,
            json!({
                "type": "prepared-run.progress",
                "commandId": format!("{command_id}:progress:worktree"),
                "threadId": thread_id,
                "runId": run_id,
                "phase": "worktree",
            }),
        )
        .await?;
        // A base taken from its remote is fetched first (`fetchWorktreeBaseCommit`).
        let mut start_ref = preparation.base_ref.clone();
        let mut base_ref_name = preparation.base_ref.clone();
        let remote =
            if preparation.start_from_origin && std::path::Path::new(root).join(".git").exists() {
                base_remote(root, &preparation.base_ref).await
            } else {
                None
            };
        match &remote {
            Some(remote) => {
                tracker.stage_status(thread_id, "fetch", "running", None);
                if let Some(commit) = fetch_base(root, remote, &preparation.base_ref).await {
                    start_ref = commit;
                    base_ref_name = format!(
                        "{remote}/{}",
                        preparation
                            .base_ref
                            .strip_prefix(&format!("{remote}/"))
                            .unwrap_or(&preparation.base_ref)
                    );
                }
                tracker.stage_status(thread_id, "fetch", "done", None);
            }
            None => {
                tracker.stage_status(thread_id, "fetch", "skipped", None);
            }
        }
        if let Some(task_plan) = &task_plan {
            tracker.stage_status(thread_id, "checkout", "running", None);
            let settings = state.settings.internal().unwrap_or_default();
            let parent = crate::local_services::vcs::worktrees_parent(
                &state.local.data_dir,
                settings["worktreesDirectory"].as_str().unwrap_or_default(),
            );
            let (folder, branch) = crate::task_folders::create(
                task_plan,
                &preparation.project_id,
                &branch_name,
                preparation.branch.is_none(),
                &preparation.base_ref,
                preparation.start_from_origin,
                (&start_ref, &base_ref_name),
                &parent,
                crate::local_services::vcs::worktree::WorktreeSettings::of(&settings),
            )
            .await?;
            crate::task_folders::put(&state.local.data_dir, &folder)
                .map_err(|e| format!("Could not record the task folder: {e}"))?;
            return Ok::<_, String>((folder.project_path, branch));
        }
        let mut branch_name = branch_name.clone();
        // An existing branch at one of its parents blocks a nested name.
        let parts: Vec<&str> = branch_name.split('/').collect();
        for depth in 1..parts.len() {
            let parent = format!("refs/heads/{}", parts[..depth].join("/"));
            if has_commit(state, root, &parent).await {
                branch_name = branch_name.replace('/', "-");
                break;
            }
        }
        tracker.stage_status(thread_id, "checkout", "running", None);
        let worktree = vcs(
            state,
            "createWorktree",
            json!({
                "cwd": root,
                "refName": start_ref,
                "newRefName": branch_name,
                "baseRefName": base_ref_name,
                "path": null,
            }),
        )
        .await?;
        let path = worktree["worktree"]["path"]
            .as_str()
            .ok_or("The worktree was created without a path.")?
            .to_owned();
        let branch_name = worktree["worktree"]["refName"]
            .as_str()
            .unwrap_or(&branch_name)
            .to_owned();
        Ok::<_, String>((path, branch_name))
    };
    let (generated, worktree) = tokio::join!(name_generation, create);
    let (path, temporary) = worktree?;
    *created = Some((path.clone(), temporary.clone()));
    tracker.set_workspace(thread_id, &path, &temporary);
    tracker.skip_pending(thread_id, "submodules", "none");
    tracker.stage_status(thread_id, "checkout", "done", None);
    if let Some(failure) = stop(cancelled) {
        return Err(failure);
    }
    dispatch(
        state,
        json!({
            "type": "thread.metadata.update",
            "commandId": format!("{command_id}:workspace"),
            "threadId": thread_id,
            "branch": temporary,
            "worktreePath": path,
        }),
    )
    .await?;
    let mut current_branch = temporary.clone();
    match generated {
        Some(Ok((name, exact))) => {
            let renamed = vcs(
                state,
                "renameBranch",
                json!({"cwd": path, "oldBranch": temporary, "newBranch": name, "exactName": exact}),
            )
            .await;
            match renamed {
                Ok(renamed) => {
                    let new = renamed["branch"].as_str().unwrap_or(&name).to_owned();
                    current_branch = new.clone();
                    if let Some(created) = created.as_mut() {
                        created.1 = new.clone();
                    }
                    let updated = dispatch(
                        state,
                        json!({
                            "type": "thread.metadata.update",
                            "commandId": format!("{command_id}:branch-rename"),
                            "threadId": thread_id,
                            "branch": new,
                            "worktreePath": path,
                            "expectedBranch": temporary,
                            "expectedWorktreePath": path,
                        }),
                    )
                    .await;
                    if let Err(error) = updated {
                        tracing::warn!(%error, thread_id, "parent thread worktree branch update failed");
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, thread_id, "thread worktree branch rename failed")
                }
            }
        }
        Some(Err(error)) => {
            tracing::warn!(%error, thread_id, "thread worktree branch rename failed")
        }
        None => {}
    }
    tracker.set_workspace(thread_id, &path, &current_branch);
    dispatch(
        state,
        json!({
            "type": "prepared-run.progress",
            "commandId": format!("{command_id}:progress:setup"),
            "threadId": thread_id,
            "runId": run_id,
            "phase": "setup",
        }),
    )
    .await?;
    tracker.stage_status(thread_id, "setup-script", "running", None);
    let script = preparation
        .scripts
        .iter()
        .find(|script| script["runOnWorktreeCreate"] == true && script["command"].is_string());
    match script {
        None => {
            tracker.stage_status(thread_id, "setup-script", "skipped", None);
        }
        Some(script) => {
            // The script runs in a terminal of its own; the agent does not wait for it.
            let terminal_id = format!("setup-{}", crate::platform::uuid_v4());
            let command = script["command"].as_str().unwrap_or_default();
            let started = async {
                state
                    .workspace_call(
                        "terminal.open".into(),
                        json!({
                            "threadId": thread_id, "terminalId": terminal_id, "cwd": path,
                            "worktreePath": path, "cols": 120, "rows": 30,
                            "env": {"T3CODE_PROJECT_ROOT": root, "T3CODE_WORKTREE_PATH": path},
                        }),
                    )
                    .await?;
                state
                    .workspace_call(
                        "terminal.write".into(),
                        json!({"threadId": thread_id, "terminalId": terminal_id, "data": format!("{command}\n")}),
                    )
                    .await
            }
            .await;
            match started {
                Ok(_) => {
                    tracker.set_setup_script(
                        thread_id,
                        script["name"].as_str().unwrap_or_default(),
                        command,
                        &terminal_id,
                    );
                    tracker.stage_status(thread_id, "setup-script", "done", None);
                }
                Err(error) => {
                    return Err(
                        format!("Setup script failed to start: {}", message_of(&error)).into(),
                    )
                }
            }
        }
    }
    if let Some(failure) = stop(cancelled) {
        return Err(failure);
    }
    tracker.mark_uncancellable(thread_id);
    tracker.stage_status(thread_id, "agent", "running", None);
    if !preparing(state, thread_id, run_id).await {
        return Err(Failure {
            detail: "Worktree setup cancelled.".into(),
            cancelled: true,
        });
    }
    dispatch(
        state,
        json!({
            "type": "prepared-run.release",
            "commandId": format!("{command_id}:release"),
            "threadId": thread_id,
            "runId": run_id,
        }),
    )
    .await
    .map_err(|detail| {
        // A run that stopped meanwhile keeps no worktree.
        Failure {
            detail,
            cancelled: true,
        }
    })?;
    *created = None;
    tracker.stage_status(thread_id, "agent", "done", None);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn omitted_base_prefers_remote_head_then_current_branch() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().to_str().unwrap();
        git(cwd, &["init", "-q", "-b", "local"]).await.unwrap();
        git(
            cwd,
            &[
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=test@example.test",
                "commit",
                "-qm",
                "seed",
                "--allow-empty",
            ],
        )
        .await
        .unwrap();
        assert_eq!(default_base(cwd).await, "local");
        git(cwd, &["remote", "add", "upstream", cwd]).await.unwrap();
        git(cwd, &["branch", "trunk"]).await.unwrap();
        git(cwd, &["update-ref", "refs/remotes/upstream/trunk", "HEAD"])
            .await
            .unwrap();
        git(
            cwd,
            &[
                "symbolic-ref",
                "refs/remotes/upstream/HEAD",
                "refs/remotes/upstream/trunk",
            ],
        )
        .await
        .unwrap();
        let base = default_base(cwd).await;
        assert_eq!(base, "upstream/trunk");
        let remote = base_remote(cwd, &base).await.unwrap();
        assert_eq!(remote, "upstream");
        assert_eq!(
            fetch_base(cwd, &remote, &base).await.unwrap(),
            git(cwd, &["rev-parse", "HEAD"]).await.unwrap()
        );
    }
}

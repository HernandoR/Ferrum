//! The workspace on this machine (native): every operation runs in-process
//! over the local filesystem, git, PTYs and child processes.
use super::{GitTools, Reply, TurnEvent, TurnExit, TurnSpec, Workspace, WorkspaceFuture};
use crate::local_services::{
    discovery, files, git_workflow, review, DeviceService, PreviewService, TerminalService,
    VcsService,
};
use futures_util::FutureExt;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    sync::{broadcast, mpsc, oneshot},
};

pub struct LocalWorkspace {
    /// The server's state directory; host services keep their files under it.
    pub(crate) data_dir: PathBuf,
    vcs: VcsService,
    listings: files::ListingIndexes,
    settings: std::sync::Arc<crate::settings::Settings>,
    pub(crate) terminals: TerminalService,
    pub(crate) previews: std::sync::Arc<PreviewService>,
    pub(crate) devices: std::sync::Arc<DeviceService>,
    /// The provider processes kept across turns.
    providers: std::sync::Arc<crate::local_services::provider_turns::ProviderProcesses>,
    /// Clones that become projects (`clone.*`), for a server that reaches
    /// this workspace through `t3-agentd`.
    clones: std::sync::Arc<crate::project_clone::Tracker>,
}

impl LocalWorkspace {
    pub(crate) fn provider_pids(&self) -> crate::host_resources::ProviderPids {
        self.providers.provider_pids()
    }

    pub(crate) fn new(
        data_dir: PathBuf,
        settings: std::sync::Arc<crate::settings::Settings>,
        terminals: TerminalService,
        previews: PreviewService,
        devices: DeviceService,
    ) -> Self {
        // The provider processes' protocol frames go to per-thread logs under
        // this workspace's own state, on the host that runs them.
        let events = crate::local_services::provider_event_log::ProviderEventLog::open(
            &crate::config::ServerPaths::from_state_dir(&data_dir).provider_logs,
        );
        Self {
            data_dir,
            settings,
            vcs: VcsService::default(),
            listings: Default::default(),
            terminals,
            previews: std::sync::Arc::new(previews),
            devices: std::sync::Arc::new(devices),
            providers: std::sync::Arc::new(
                crate::local_services::provider_turns::ProviderProcesses::with_event_log(events),
            ),
            clones: Default::default(),
        }
    }
}

impl LocalWorkspace {
    pub(crate) fn installation_gate(
        &self,
        driver: &str,
    ) -> std::sync::Arc<tokio::sync::RwLock<()>> {
        self.providers.installation_gate(driver)
    }

    /// Run OpenCode turns on the managed servers the status checks keep.
    pub(crate) fn share_opencode_servers(&self, owners: crate::provider_status::opencode::Owners) {
        self.providers.share_opencode_servers(owners);
    }

    /// Managed workspaces leave command policy enforcement to the agent.
    pub(crate) fn share_gateway(&self, registry: crate::mcp_gateway::relay::Registry) {
        self.providers
            .share_gateway(registry, self.settings.policy.summary().is_some());
    }

    /// A workspace that keeps its state (settings, terminal logs, device
    /// state) under `state_dir`, for a process that runs only the workspace.
    pub fn open(state_dir: &Path) -> anyhow::Result<Self> {
        let paths = crate::config::ServerPaths::from_state_dir(state_dir);
        paths.ensure()?;
        let documents: std::sync::Arc<dyn crate::persistence::DocumentStore> =
            std::sync::Arc::new(crate::persistence::FsStore);
        let settings = std::sync::Arc::new(crate::settings::Settings::open_in(&paths, documents)?);
        Ok(Self::new(
            state_dir.to_path_buf(),
            settings.clone(),
            TerminalService::with_logs(state_dir.join("logs/terminals")),
            PreviewService::default(),
            DeviceService::new(settings, state_dir)?,
        ))
    }
}

impl Workspace for LocalWorkspace {
    fn list_entries<'a>(&'a self, input: &'a Value) -> WorkspaceFuture<'a, Option<Reply>> {
        self.listings.list_entries(input).boxed()
    }
    fn list_ignored_files<'a>(&'a self, input: &'a Value) -> WorkspaceFuture<'a, Option<Reply>> {
        files::list_ignored_files(input).boxed()
    }
    fn search_entries<'a>(&'a self, input: &'a Value) -> WorkspaceFuture<'a, Option<Reply>> {
        self.listings.search_entries(input).boxed()
    }
    fn search_contents<'a>(&'a self, input: &'a Value) -> WorkspaceFuture<'a, Option<Reply>> {
        self.listings.search_contents(input).boxed()
    }
    fn read_file<'a>(&'a self, input: &'a Value) -> WorkspaceFuture<'a, Option<Reply>> {
        files::read_file(input, &self.data_dir, self.settings.database_dir()).boxed()
    }
    fn write_file<'a>(&'a self, input: &'a Value) -> WorkspaceFuture<'a, Option<Reply>> {
        files::write_file(input, &self.data_dir, self.settings.database_dir()).boxed()
    }
    fn file_metadata<'a>(&'a self, input: &'a Value) -> WorkspaceFuture<'a, Option<Reply>> {
        files::metadata(input).boxed()
    }
    fn browse<'a>(&'a self, input: &'a Value) -> WorkspaceFuture<'a, Option<Reply>> {
        files::browse(input).boxed()
    }

    fn prepare_asset(&self, input: &Value) -> Result<crate::asset_grant::AssetGrant, Value> {
        crate::asset_http::grants::prepare(
            &crate::config::ServerPaths::from_state_dir(&self.data_dir),
            input,
        )
    }
    fn open_asset<'a>(
        &'a self,
        claims: &'a Value,
        name: &'a str,
        method: &'a axum::http::Method,
        headers: &'a axum::http::HeaderMap,
    ) -> WorkspaceFuture<'a, axum::response::Response> {
        async move {
            crate::asset_http::serve(
                &crate::config::ServerPaths::from_state_dir(&self.data_dir),
                claims,
                name,
                method,
                headers,
            )
            .await
        }
        .boxed()
    }

    fn vcs<'a>(
        &'a self,
        method: &'a str,
        input: &'a Value,
        fetch_upstream: bool,
    ) -> WorkspaceFuture<'a, Option<Reply>> {
        if method == "createWorktree" {
            let settings = self.settings.internal().unwrap_or_default();
            return async move {
                Some(
                    self.vcs
                        .create_worktree(
                            input,
                            &self.data_dir,
                            settings["worktreesDirectory"].as_str().unwrap_or_default(),
                            crate::local_services::vcs::worktree::WorktreeSettings::of(&settings),
                        )
                        .await,
                )
            }
            .boxed();
        }
        self.vcs
            .call_with(method, input, &self.data_dir, fetch_upstream)
            .boxed()
    }
    fn vcs_status<'a>(
        &'a self,
        input: &'a Value,
        fetch_upstream: bool,
        initial: bool,
    ) -> WorkspaceFuture<'a, Option<Reply>> {
        async move { Some(self.vcs.subscription(input, fetch_upstream, initial).await) }.boxed()
    }
    fn vcs_branch<'a>(&'a self, input: &'a Value) -> WorkspaceFuture<'a, Reply> {
        self.vcs.branch_status(input).boxed()
    }
    fn review<'a>(&'a self, method: &'a str, input: &'a Value) -> WorkspaceFuture<'a, Reply> {
        review::call(method, input, &self.data_dir).boxed()
    }
    fn capture_git_tree<'a>(&'a self, cwd: &'a str) -> WorkspaceFuture<'a, Option<String>> {
        capture_git_tree(cwd).boxed()
    }
    fn capture_git_tree_excluding<'a>(
        &'a self,
        cwd: &'a str,
        nested: &'a [String],
    ) -> WorkspaceFuture<'a, Option<String>> {
        async move {
            let excluded = nested_exclusions(cwd, nested).await;
            capture_git_tree_without(cwd, &excluded).await
        }
        .boxed()
    }
    fn save_git_index<'a>(
        &'a self,
        cwd: &'a str,
    ) -> WorkspaceFuture<'a, Result<Option<super::SavedIndex>, String>> {
        super::SavedIndex::save(cwd).boxed()
    }
    fn restore_git_tree<'a>(
        &'a self,
        cwd: &'a str,
        tree: &'a str,
        nested: &'a [String],
    ) -> WorkspaceFuture<'a, Result<(), String>> {
        restore_git_tree(cwd, tree, nested).boxed()
    }
    fn checkpoint_repositories<'a>(
        &'a self,
        project_root: &'a str,
        tracked: &'a [Value],
        worktree_path: Option<&'a str>,
    ) -> WorkspaceFuture<'a, Vec<crate::workspace::CheckpointRepository>> {
        crate::task_folders::thread_repositories(
            &self.data_dir,
            project_root,
            tracked,
            worktree_path,
        )
        .boxed()
    }
    fn tree_changes<'a>(
        &'a self,
        cwd: &'a str,
        from: &'a str,
        to: &'a str,
    ) -> WorkspaceFuture<'a, Vec<Value>> {
        tree_changes(cwd, from, to).boxed()
    }
    fn pull_request<'a>(
        &'a self,
        method: &'a str,
        input: &'a Value,
        tools: &'a GitTools,
    ) -> WorkspaceFuture<'a, Reply> {
        git_workflow::pull_request(self, tools, method, input).boxed()
    }
    fn stacked_action<'a>(
        &'a self,
        input: &'a Value,
        tools: &'a GitTools,
        progress: mpsc::Sender<Value>,
    ) -> WorkspaceFuture<'a, Reply> {
        git_workflow::stream(tools, input, progress).boxed()
    }

    fn terminal<'a>(
        &'a self,
        method: &'a str,
        input: &'a Value,
    ) -> WorkspaceFuture<'a, Option<Reply>> {
        self.terminals.call(method, input).boxed()
    }
    fn terminal_events(&self) -> broadcast::Receiver<Value> {
        self.terminals.subscribe()
    }
    fn terminal_metadata(&self) -> Value {
        self.terminals.metadata_snapshot()
    }
    fn terminal_metadata_events(&self) -> broadcast::Receiver<Value> {
        self.terminals.subscribe_metadata()
    }

    fn start_turn(
        &self,
        spec: TurnSpec,
        cancel: oneshot::Receiver<()>,
    ) -> WorkspaceFuture<'_, anyhow::Result<mpsc::UnboundedReceiver<TurnEvent>>> {
        async move {
            if spec.provider.is_some() {
                crate::local_services::provider_turns::start(spec, cancel, self.providers.clone())
            } else {
                start_turn(spec, cancel)
            }
        }
        .boxed()
    }
    fn respond_turn<'a>(
        &'a self,
        turn_id: &'a str,
        response: crate::workspace::provider::RuntimeResponse,
    ) -> WorkspaceFuture<'a, bool> {
        async move { crate::local_services::provider_turns::respond(turn_id, response) }.boxed()
    }
    fn invalidate_codex_login(&self, instance: &str) {
        self.providers.invalidate_codex_login(instance);
    }
    fn unload_provider_thread(&self, instance: &str, thread: &str) {
        self.providers.unload_thread(instance, thread);
    }
    fn provider_mcp_sign_in<'a>(
        &'a self,
        session: crate::workspace::ProviderLiveSession,
        action: crate::workspace::ProviderMcpSignIn,
    ) -> crate::workspace::WorkspaceFuture<'a, crate::workspace::ProviderMcpSignInOutcome> {
        async move {
            crate::local_services::provider_turns::mcp_sign_in(&self.providers, &session, &action)
                .await
        }
        .boxed()
    }
    fn provider_wakes(
        &self,
    ) -> Option<mpsc::UnboundedReceiver<crate::workspace::provider::ProviderWake>> {
        self.providers.take_wakes()
    }
    fn provider_idle_events(
        &self,
    ) -> Option<mpsc::UnboundedReceiver<crate::workspace::provider::ProviderIdleEvent>> {
        self.providers.take_idle_events()
    }
    fn retire_provider_wake(&self, wake: &crate::workspace::provider::ProviderWake) {
        self.providers.retire_wake(wake);
    }
    fn stop_providers(&self) -> WorkspaceFuture<'_, ()> {
        // Their turns end first (an interrupt takes up to its grace).
        self.providers
            .shutdown(std::time::Duration::from_secs(6))
            .boxed()
    }
    fn rollback_provider_thread<'a>(
        &'a self,
        spec: TurnSpec,
        rewind: crate::workspace::ProviderRewind,
    ) -> WorkspaceFuture<'a, Result<crate::workspace::ProviderRewound, String>> {
        crate::local_services::provider_turns::rollback(&self.providers, spec, rewind).boxed()
    }
    fn provider_models<'a>(
        &'a self,
        spec: TurnSpec,
    ) -> WorkspaceFuture<'a, anyhow::Result<Vec<Value>>> {
        crate::local_services::provider_turns::list_models(spec).boxed()
    }
    fn local_servers<'a>(&'a self, input: &'a Value) -> WorkspaceFuture<'a, Reply> {
        discovery::scan(&self.terminals, input).boxed()
    }
    fn watches_local_paths(&self) -> bool {
        true
    }
    fn stop_local_server<'a>(&'a self, input: &'a Value) -> WorkspaceFuture<'a, Reply> {
        discovery::stop(&self.terminals, input).boxed()
    }

    fn preview<'a>(
        &'a self,
        method: &'a str,
        input: &'a Value,
    ) -> WorkspaceFuture<'a, Option<Reply>> {
        if method == "claimRecording" {
            // The workspace keeps the attachments its browser recorded into.
            let attachments =
                crate::config::ServerPaths::from_state_dir(&self.data_dir).attachments;
            let reply = crate::local_services::claim_preview_recording(
                &attachments,
                input["threadId"].as_str().unwrap_or_default(),
                &input["artifact"],
            )
            .map_err(|message| {
                serde_json::json!({"_tag": crate::workspace::RECORDING_CLAIM_ERROR, "message": message})
            });
            return futures_util::future::ready(Some(reply)).boxed();
        }
        if method == "automation" {
            let previews = self.previews.clone();
            let dir = self.data_dir.clone();
            let input = input.clone();
            return async move { Some(previews.automate(input, dir).await) }.boxed();
        }
        let reply = self.previews.call(method, input);
        if (method == "resize" || (method == "adjust" && input.get("zoomFactor").is_some()))
            && reply.as_ref().is_some_and(Result::is_ok)
        {
            let previews = self.previews.clone();
            let input = input.clone();
            // The manager acknowledges the setting even while Chromium is busy.
            tokio::spawn(async move { previews.sync_viewport(&input).await });
        }
        futures_util::future::ready(reply).boxed()
    }
    fn preview_profile<'a>(
        &'a self,
        method: &'a str,
        input: &'a Value,
    ) -> WorkspaceFuture<'a, Reply> {
        futures_util::future::ready(self.previews.profile(method, input, &self.data_dir)).boxed()
    }
    fn close_preview_pages<'a>(
        &'a self,
        thread: Option<&'a str>,
        tab: Option<&'a str>,
        profile: Option<&'a str>,
    ) -> WorkspaceFuture<'a, ()> {
        self.previews.close_pages(thread, tab, profile).boxed()
    }
    fn preview_events(&self) -> broadcast::Receiver<Value> {
        self.previews.subscribe()
    }

    fn device<'a>(
        &'a self,
        method: &'a str,
        input: &'a Value,
    ) -> WorkspaceFuture<'a, Option<Reply>> {
        self.devices.call(method, input, &self.data_dir).boxed()
    }
    fn device_state(&self) -> Value {
        self.devices.snapshot(&self.data_dir)
    }
    fn device_events(&self) -> broadcast::Receiver<Value> {
        self.devices.subscribe()
    }

    fn create_dir_all<'a>(&'a self, path: &'a Path) -> WorkspaceFuture<'a, std::io::Result<()>> {
        tokio::fs::create_dir_all(path).boxed()
    }
    fn canonicalize<'a>(&'a self, path: &'a Path) -> WorkspaceFuture<'a, std::io::Result<PathBuf>> {
        tokio::fs::canonicalize(path).boxed()
    }
    fn create_named_project<'a>(
        &'a self,
        root: &'a Path,
        name: &'a str,
    ) -> WorkspaceFuture<'a, std::io::Result<super::NamedProject>> {
        crate::local_services::named_project::create(root, name).boxed()
    }
    fn clone_call<'a>(
        &'a self,
        method: &'a str,
        input: &'a Value,
    ) -> WorkspaceFuture<'a, Option<Reply>> {
        async move {
            let reply = self.clones.call(method, input).await?;
            // A malformed input is the defect the reference's schema reports.
            Some(
                reply.map_err(|error| match error.get("defect").and_then(Value::as_str) {
                    Some(defect) => json!({"_tag": "Die", "defect": defect}),
                    None => error,
                }),
            )
        }
        .boxed()
    }
    fn clone_snapshots(&self) -> Value {
        Value::Array(self.clones.snapshots())
    }
    fn clone_events(&self) -> broadcast::Receiver<Value> {
        self.clones.subscribe()
    }
    fn is_dir<'a>(&'a self, path: &'a Path) -> WorkspaceFuture<'a, bool> {
        async move { path.is_dir() }.boxed()
    }
}

/// Spawn the turn's process and forward its output lines, then its exit.
fn start_turn(
    spec: TurnSpec,
    mut cancel: oneshot::Receiver<()>,
) -> anyhow::Result<mpsc::UnboundedReceiver<TurnEvent>> {
    let mut command = spec.command;
    let executable = command.remove(0);
    let mut child_command = crate::login_shell::tokio_command(executable);
    for (k, _) in std::env::vars_os() {
        let name = k.to_string_lossy();
        if spec
            .env_remove
            .iter()
            .any(|removed| name.eq_ignore_ascii_case(removed))
        {
            child_command.env_remove(k);
        }
    }
    // The turn's process leads its own process group, so cancelling stops the
    // programs it started too; they would otherwise keep its output open.
    #[cfg(unix)]
    child_command.process_group(0);
    let mut child = child_command
        .args(command)
        .arg(spec.prompt)
        .current_dir(&spec.cwd)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()?;
    let (events, receiver) = mpsc::unbounded_channel();
    let mut output_tasks = Vec::new();
    for (reader, stdout) in [
        (
            child
                .stdout
                .take()
                .map(|r| BufReader::new(Box::new(r) as Box<_>)),
            true,
        ),
        (
            child
                .stderr
                .take()
                .map(|r| BufReader::new(Box::new(r) as Box<_>)),
            false,
        ),
    ] {
        let Some(mut reader): Option<BufReader<Box<dyn tokio::io::AsyncRead + Send + Unpin>>> =
            reader
        else {
            continue;
        };
        let events = events.clone();
        output_tasks.push(tokio::spawn(async move {
            let mut line = String::new();
            while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                let text = std::mem::take(&mut line);
                let _ = events.send(if stdout {
                    TurnEvent::Stdout(text)
                } else {
                    TurnEvent::Stderr(text)
                });
            }
        }));
    }
    tokio::spawn(async move {
        let exit = async {
            let (status, cancelled) = tokio::select! {
                result = child.wait() => (result?, false),
                _ = &mut cancel => {
                    #[cfg(unix)]
                    if let Some(pid) = child.id().and_then(|pid| i32::try_from(pid).ok()) {
                        // SAFETY: kill(2) with a negative pid signals that
                        // process group; it touches no memory of ours.
                        unsafe { libc::kill(-pid, libc::SIGKILL) };
                    }
                    child.kill().await?;
                    (child.wait().await?, true)
                }
            };
            for mut task in output_tasks {
                if cancelled {
                    // A program that left the group may still hold the
                    // output open; stop reading after a moment.
                    if tokio::time::timeout(std::time::Duration::from_secs(2), &mut task)
                        .await
                        .is_err()
                    {
                        task.abort();
                    }
                } else {
                    let _ = task.await;
                }
            }
            std::io::Result::Ok(TurnExit {
                success: status.success(),
                cancelled,
                status: status.to_string(),
            })
        };
        if let Ok(exit) = exit.await {
            let _ = events.send(TurnEvent::Exited(exit));
        }
    });
    Ok(receiver)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelling_a_turn_stops_the_programs_it_started() {
        let (cancel, cancelled) = oneshot::channel();
        let mut events = start_turn(
            TurnSpec {
                // Signal readiness from the child. A marker from the parent races
                // the fork on macOS and can cancel before the child exists.
                command: vec![
                    "sh".into(),
                    "-c".into(),
                    "sh -c 'echo started; exec sleep 30'; true".into(),
                ],
                prompt: String::new(),
                cwd: "/".into(),
                ..TurnSpec::default()
            },
            cancelled,
        )
        .unwrap();
        assert_eq!(
            events.recv().await,
            Some(TurnEvent::Stdout("started\n".into()))
        );
        cancel.send(()).unwrap();
        // Well inside the two seconds a cancel waits for output.
        let exit = tokio::time::timeout(std::time::Duration::from_secs(1), events.recv())
            .await
            .expect("the cancelled turn exited promptly");
        assert!(matches!(exit, Some(TurnEvent::Exited(exit)) if exit.cancelled));
    }
}

/// The relative paths (`/`-joined) of the `nested` repositories strictly inside `cwd`, less
/// those its `.gitmodules` lists (a submodule's commit is the outer repository's change) and
/// those Git ignores there (`git add` refuses a pathspec naming an ignored folder)
/// (`nestedScopePaths`, `filterIgnoredPaths`).
async fn nested_exclusions(cwd: &str, nested: &[String]) -> Vec<String> {
    let root = std::fs::canonicalize(cwd).unwrap_or_else(|_| PathBuf::from(cwd));
    let submodules = crate::task_folders::submodule_relative_paths(&root).await;
    let mut relative = Vec::new();
    for path in nested {
        let real = std::fs::canonicalize(path).unwrap_or_else(|_| PathBuf::from(path));
        let Ok(inside) = real.strip_prefix(&root) else {
            continue;
        };
        let text = inside
            .components()
            .map(|c| c.as_os_str().to_string_lossy())
            .collect::<Vec<_>>()
            .join("/");
        if !text.is_empty() && !submodules.contains(&text) && !relative.contains(&text) {
            relative.push(text);
        }
    }
    if relative.is_empty() {
        return relative;
    }
    let mut check = crate::login_shell::tokio_command("git");
    check
        .args(["-C", cwd, "check-ignore", "--no-index", "-z", "--stdin"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null());
    let ignored: Vec<String> = match check.spawn() {
        Ok(mut child) => {
            if let Some(mut stdin) = child.stdin.take() {
                use tokio::io::AsyncWriteExt;
                let input: String = relative.iter().map(|path| format!("./{path}\0")).collect();
                let _ = stdin.write_all(input.as_bytes()).await;
            }
            match child.wait_with_output().await {
                Ok(output) => String::from_utf8_lossy(&output.stdout)
                    .split('\0')
                    .filter(|path| !path.is_empty())
                    .map(|path| path.trim_start_matches("./").to_owned())
                    .collect(),
                Err(_) => Vec::new(),
            }
        }
        Err(_) => Vec::new(),
    };
    relative.retain(|path| !ignored.contains(path));
    relative
}

/// What Git reports when another Git process holds the index (`GIT_INDEX_LOCKED_DETAIL`).
pub(crate) const GIT_INDEX_LOCKED: &str =
    "Git's index is locked. Wait for other Git operations to finish, then try again.";

/// A Git command for a restore: its success, standard output and the detail of a failure.
async fn restore_git(cwd: &str, args: &[String]) -> Result<String, String> {
    let output = crate::login_shell::tokio_command("git")
        .args(["-C", cwd])
        .args(args)
        .env("LC_ALL", "C")
        .output()
        .await
        .map_err(|e| e.to_string())?;
    if output.status.success() {
        return Ok(String::from_utf8_lossy(&output.stdout).into_owned());
    }
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    if stderr.contains("index.lock") && stderr.contains("File exists") {
        return Err(GIT_INDEX_LOCKED.to_owned());
    }
    Err(stderr.trim().to_owned())
}

/// `restoreCheckpoint` against a tree: the checkpoint's tracked files back into the working
/// tree and the index, the files it lacks cleaned away, and the index put back to HEAD.
async fn apply_git_tree(cwd: &str, tree: &str, excluded: &[String]) -> Result<(), String> {
    let mut scope = vec![".".to_owned()];
    scope.extend(
        excluded
            .iter()
            .map(|path| format!(":(exclude,literal){path}")),
    );
    let with = |args: &[&str]| {
        let mut all: Vec<String> = args.iter().map(|a| (*a).to_owned()).collect();
        all.push("--".to_owned());
        all.extend(scope.iter().cloned());
        all
    };
    let reset = with(&["reset", "--quiet"]);
    let tracked = restore_git(
        cwd,
        &with(&["ls-files", "--cached", &format!("--with-tree={tree}"), "-z"]),
    )
    .await?;
    // An empty index and an empty checkpoint leave restore nothing to match.
    if !tracked.is_empty() {
        restore_git(
            cwd,
            &with(&[
                "restore",
                "--source",
                tree,
                "--worktree",
                "--staged",
                "--ignore-skip-worktree-bits",
            ]),
        )
        .await?;
    }
    // Restoring away the last tracked file can remove a nested folder.
    let _ = std::fs::create_dir_all(cwd);
    // Removing a new `.gitignore` shows the files it hid: clean until nothing more goes.
    for _ in 0..4 {
        match restore_git(cwd, &with(&["clean", "-fd"])).await {
            Ok(out) if out.lines().any(|line| line.starts_with("Removing ")) => continue,
            Ok(_) => break,
            Err(error) => {
                let _ = restore_git(cwd, &reset).await;
                return Err(error);
            }
        }
    }
    let left = restore_git(cwd, &with(&["clean", "-dn"]))
        .await
        .unwrap_or_default();
    if left.lines().any(|line| line.starts_with("Would remove")) {
        let _ = restore_git(cwd, &reset).await;
        return Err("Could not clean the checkpoint workspace: untracked files remain.".into());
    }
    restore_git(cwd, &reset).await.map(|_| ())
}

/// [`Workspace::restore_git_tree`](super::Workspace::restore_git_tree) here: checked first, so
/// nothing is written for a checkpoint that is gone, and undone from a snapshot taken just
/// before when it fails part way.
pub(crate) async fn restore_git_tree(
    cwd: &str,
    tree: &str,
    nested: &[String],
) -> Result<(), String> {
    let resolved = restore_git(
        cwd,
        &[
            "rev-parse".into(),
            "--verify".into(),
            "--quiet".into(),
            format!("{tree}^{{tree}}"),
        ],
    )
    .await
    .map(|out| out.trim().to_owned())
    .ok()
    .filter(|id| !id.is_empty())
    .ok_or_else(|| "Checkpoint ref is unavailable.".to_owned())?;
    let excluded = nested_exclusions(cwd, nested).await;
    let before = capture_git_tree_without(cwd, &excluded).await;
    let restored = apply_git_tree(cwd, &resolved, &excluded).await;
    if restored.is_err() {
        if let Some(before) = before {
            let _ = apply_git_tree(cwd, &before, &excluded).await;
        }
    }
    restored
}

/// `git diff --numstat` between two trees, as checkpoint file summaries.
async fn tree_changes(cwd: &str, from: &str, to: &str) -> Vec<Value> {
    let output = crate::login_shell::tokio_command("git")
        .args([
            "-C",
            cwd,
            "diff",
            "--numstat",
            "-z",
            "--no-renames",
            from,
            to,
        ])
        .output()
        .await;
    let Ok(output) = output else {
        return Vec::new();
    };
    if !output.status.success() {
        return Vec::new();
    }
    String::from_utf8_lossy(&output.stdout)
        .split('\0')
        .filter(|entry| !entry.is_empty())
        .filter_map(|entry| {
            let mut parts = entry.splitn(3, '\t');
            let additions = parts.next()?;
            let deletions = parts.next()?;
            let path = parts.next()?;
            Some(serde_json::json!({
                "path": path,
                "kind": "modified",
                "additions": additions.parse::<u64>().unwrap_or(0),
                "deletions": deletions.parse::<u64>().unwrap_or(0),
            }))
        })
        .collect()
}

/// Write the working copy into a scratch index and return its tree id.
pub(crate) async fn capture_git_tree(cwd: &str) -> Option<String> {
    capture_git_tree_without(cwd, &[]).await
}

/// [`capture_git_tree`] leaving out `excluded` (relative paths).
async fn capture_git_tree_without(cwd: &str, excluded: &[String]) -> Option<String> {
    let cwd = std::path::Path::new(cwd);
    if !cwd.is_dir() {
        return None;
    }
    let probe = crate::login_shell::tokio_command("git")
        .args(["-C", cwd.to_str()?, "rev-parse", "--show-toplevel"])
        .output()
        .await
        .ok()?;
    if !probe.status.success() {
        return None;
    }
    let index = tempfile::NamedTempFile::new().ok()?;
    let index_path = index.path().to_path_buf();
    drop(index);
    let _ = tokio::fs::remove_file(&index_path).await;
    let index_text = index_path.to_str()?.to_owned();
    if !seed_scratch_index(cwd.to_str()?, &index_path, excluded).await {
        let _ = tokio::fs::remove_file(&index_path).await;
        return None;
    }
    let mut add = crate::login_shell::tokio_command("git");
    add.args(["-C", cwd.to_str()?, "add", "-A", "--"])
        .arg(".")
        .args(
            excluded
                .iter()
                .map(|path| format!(":(exclude,literal){path}")),
        )
        .env("GIT_INDEX_FILE", &index_text);
    if !add.status().await.ok()?.success() {
        let _ = tokio::fs::remove_file(&index_path).await;
        return None;
    }
    let output = crate::login_shell::tokio_command("git")
        .args(["-C", cwd.to_str()?, "write-tree"])
        .env("GIT_INDEX_FILE", &index_text)
        .output()
        .await
        .ok()?;
    let _ = tokio::fs::remove_file(&index_path).await;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

/// Fills the scratch index at `index` with `HEAD`'s entries for `cwd`.
///
/// It starts from a copy of the checkout's own index when it can. That index
/// caches each file's stat data, so the `git add -A` that follows rereads only
/// files that changed. An index read from `HEAD` has no stat data, so `git add`
/// rereads and hashes every tracked file: about 20 s for 3,000 files and over
/// 200 s for 33,000 on a network filesystem such as Lustre, against 2 to 25 s
/// from the copy. The copy also keeps sparse-checkout `skip-worktree` entries,
/// so files left out of the checkout are not recorded as deleted. `excluded`
/// paths go back to `HEAD`, as they are in an index read from `HEAD`.
///
/// Anything that fails on the copy (no `HEAD` yet, no index, a split index)
/// falls back to `git read-tree HEAD`.
async fn seed_scratch_index(cwd: &str, index: &Path, excluded: &[String]) -> bool {
    if copy_checkout_index(cwd, index, excluded).await {
        return true;
    }
    let _ = tokio::fs::remove_file(index).await;
    crate::login_shell::tokio_command("git")
        .args(["-C", cwd, "read-tree", "HEAD"])
        .env("GIT_INDEX_FILE", index)
        .status()
        .await
        .is_ok_and(|status| status.success())
}

async fn copy_checkout_index(cwd: &str, index: &Path, excluded: &[String]) -> bool {
    // Without a commit there is nothing to read from `HEAD`, as before.
    let head = crate::login_shell::tokio_command("git")
        .args([
            "-C",
            cwd,
            "rev-parse",
            "--verify",
            "--quiet",
            "HEAD^{commit}",
        ])
        .env_remove("GIT_INDEX_FILE")
        .output()
        .await;
    if !head.is_ok_and(|output| output.status.success()) {
        return false;
    }
    let Ok(located) = crate::login_shell::tokio_command("git")
        .args(["-C", cwd, "rev-parse", "--git-path", "index"])
        .env_remove("GIT_INDEX_FILE")
        .output()
        .await
    else {
        return false;
    };
    let located = String::from_utf8_lossy(&located.stdout).trim().to_owned();
    if located.is_empty() {
        return false;
    }
    // `--git-path` answers relative to `cwd` unless the git dir is elsewhere.
    let own = Path::new(cwd).join(located);
    if tokio::fs::copy(&own, index).await.is_err() {
        return false;
    }
    if excluded.is_empty() {
        return true;
    }
    crate::login_shell::tokio_command("git")
        .args(["-C", cwd, "reset", "--quiet", "HEAD", "--"])
        .args(excluded.iter().map(|path| format!(":(literal){path}")))
        .env("GIT_INDEX_FILE", index)
        .status()
        .await
        .is_ok_and(|status| status.success())
}

#[cfg(test)]
mod nested_repository_tests {
    use super::*;

    fn git(dir: &Path, args: &[&str]) {
        let status = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(["-c", "user.email=t@example.test", "-c", "user.name=T"])
            .args(args)
            .status()
            .unwrap();
        assert!(status.success());
    }

    async fn entries(cwd: &str, tree: &str) -> String {
        let output = crate::login_shell::tokio_command("git")
            .args(["-C", cwd, "ls-tree", "-r", "--name-only", tree])
            .output()
            .await
            .unwrap();
        String::from_utf8_lossy(&output.stdout).into_owned()
    }

    #[tokio::test]
    async fn a_nested_clone_stays_out_of_the_outer_capture_but_a_submodule_path_does_not() {
        let root = std::env::temp_dir().join(format!("t3-nested-{}", crate::platform::uuid_v4()));
        let lib = root.join("vendor/lib");
        let sub = root.join("modules/sub");
        for repo in [&root, &lib, &sub] {
            std::fs::create_dir_all(repo).unwrap();
            git(repo, &["init", "-q"]);
            std::fs::write(repo.join("README.md"), "x\n").unwrap();
            git(repo, &["add", "README.md"]);
            git(repo, &["commit", "-qm", "init"]);
        }
        std::fs::write(
            root.join(".gitmodules"),
            "[submodule \"sub\"]\n\tpath = modules/sub\n\turl = ./modules/sub\n",
        )
        .unwrap();
        let cwd = root.display().to_string();
        let whole = capture_git_tree(&cwd).await.unwrap();
        assert!(entries(&cwd, &whole).await.contains("vendor/lib"));
        let nested = [lib.display().to_string(), sub.display().to_string()];
        let excluded = nested_exclusions(&cwd, &nested).await;
        assert_eq!(excluded, vec!["vendor/lib".to_owned()]);
        let tree = capture_git_tree_without(&cwd, &excluded).await.unwrap();
        let listed = entries(&cwd, &tree).await;
        assert!(!listed.contains("vendor/lib"), "{listed}");
        assert!(listed.contains("modules/sub"), "{listed}");
        std::fs::remove_dir_all(&root).ok();
    }

    /// The tree a scratch index read from `HEAD` gives, as captures were taken
    /// before they started from the checkout's own index.
    fn tree_from_head(dir: &Path, excluded: &[&str]) -> String {
        let index = dir.join(".git/reference-index");
        let run = |args: &[&str]| {
            let output = std::process::Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(args)
                .env("GIT_INDEX_FILE", &index)
                .output()
                .unwrap();
            assert!(output.status.success(), "git {args:?}");
            String::from_utf8_lossy(&output.stdout).trim().to_owned()
        };
        run(&["read-tree", "HEAD"]);
        let exclusions: Vec<String> = excluded
            .iter()
            .map(|path| format!(":(exclude,literal){path}"))
            .collect();
        let mut add = vec!["add", "-A", "--", "."];
        add.extend(exclusions.iter().map(String::as_str));
        run(&add);
        let tree = run(&["write-tree"]);
        std::fs::remove_file(&index).ok();
        tree
    }

    /// A repository whose working copy differs from `HEAD` in every way a
    /// capture records, with some of it staged in its own index.
    fn changed_repository() -> PathBuf {
        let root = std::env::temp_dir().join(format!("t3-capture-{}", crate::platform::uuid_v4()));
        std::fs::create_dir_all(root.join("dir")).unwrap();
        std::fs::create_dir_all(root.join("kept")).unwrap();
        git(&root, &["init", "-q"]);
        for (path, text) in [
            ("modified.txt", "a\n"),
            ("deleted.txt", "b\n"),
            ("staged.txt", "c\n"),
            ("dir/nested.txt", "d\n"),
            ("kept/left-out.txt", "e\n"),
            (".gitignore", "ignored.txt\n"),
        ] {
            std::fs::write(root.join(path), text).unwrap();
        }
        git(&root, &["add", "-A"]);
        git(&root, &["commit", "-qm", "init"]);
        std::fs::write(root.join("modified.txt"), "a2\n").unwrap();
        std::fs::remove_file(root.join("deleted.txt")).unwrap();
        std::fs::write(root.join("staged.txt"), "c2\n").unwrap();
        std::fs::write(root.join("added.txt"), "f\n").unwrap();
        git(&root, &["add", "staged.txt", "added.txt"]);
        // Staged, then changed again: the capture takes the working copy.
        std::fs::write(root.join("staged.txt"), "c3\n").unwrap();
        std::fs::write(root.join("dir/untracked.txt"), "g\n").unwrap();
        std::fs::write(root.join("ignored.txt"), "h\n").unwrap();
        std::fs::write(root.join("kept/left-out.txt"), "e2\n").unwrap();
        git(&root, &["add", "kept/left-out.txt"]);
        root
    }

    #[tokio::test]
    async fn a_capture_from_the_checkout_index_matches_one_read_from_head() {
        let root = changed_repository();
        let cwd = root.display().to_string();
        let own_index = std::fs::read(root.join(".git/index")).unwrap();

        let tree = capture_git_tree(&cwd).await.unwrap();
        assert_eq!(tree, tree_from_head(&root, &[]));
        let listed = entries(&cwd, &tree).await;
        assert!(listed.contains("added.txt"), "{listed}");
        assert!(listed.contains("dir/untracked.txt"), "{listed}");
        assert!(!listed.contains("deleted.txt"), "{listed}");
        assert!(!listed.contains("ignored.txt"), "{listed}");

        // A path left out keeps `HEAD`'s content, not what the checkout staged.
        let excluded = ["kept".to_owned()];
        let tree = capture_git_tree_without(&cwd, &excluded).await.unwrap();
        assert_eq!(tree, tree_from_head(&root, &["kept"]));

        // The checkout's own index is read, never written.
        assert_eq!(std::fs::read(root.join(".git/index")).unwrap(), own_index);
        std::fs::remove_dir_all(&root).ok();
    }

    #[tokio::test]
    async fn a_repository_without_a_commit_has_no_capture() {
        let root = std::env::temp_dir().join(format!("t3-unborn-{}", crate::platform::uuid_v4()));
        std::fs::create_dir_all(&root).unwrap();
        git(&root, &["init", "-q"]);
        std::fs::write(root.join("file.txt"), "x\n").unwrap();
        git(&root, &["add", "file.txt"]);
        assert_eq!(capture_git_tree(&root.display().to_string()).await, None);
        std::fs::remove_dir_all(&root).ok();
    }
}

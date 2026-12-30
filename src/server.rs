//! The native server: AppState, the axum router and the process-backed run
//! loop. Only built with the `native` feature.
use crate::*;
pub(crate) mod private;

use axum::{
    body::Bytes,
    extract::{FromRequest, Path, Request, State, WebSocketUpgrade},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{any, get, post},
    Json, Router,
};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use hmac::{Hmac, Mac};

use serde_json::{json, Value};
use sha2::Sha256;
use std::{
    collections::HashMap,
    path::{Path as FsPath, PathBuf},
    sync::Arc,
};
use tokio::sync::{oneshot, Mutex};
use tracing::info;
use uuid::Uuid;

pub struct AppState {
    /// The event log, store, auth and state documents; AppState dereferences
    /// to it.
    pub control: crate::control_state::ControlState,
    pub(crate) widget_changes: tokio::sync::watch::Sender<()>,
    pub(crate) scheduled_database: Arc<Mutex<crate::statev2::scheduled_tasks::Database>>,
    pub(crate) config_started_at: String,
    /// What `server.getConfig` looked up on the host (editors, remote open
    /// targets, whether the base directory is in a git work tree), kept as
    /// the reference keeps it.
    pub(crate) config_discovery: crate::config_rpc::Discovery,
    pub(crate) process_telemetry: crate::process_telemetry::Telemetry,
    pub(crate) host_resources: crate::host_resources::HostResources,
    /// What the startup's provider runtime recovery did, for the
    /// `server.startup` trace span ([`crate::startup_trace`]).
    pub(crate) startup_recovery: crate::startup_trace::RecoverySummary,
    pub(crate) environment_id: String,
    pub oauth: mcp_oauth::OAuth,
    pub(crate) mcp_gateway: crate::mcp_gateway::McpGatewayService,
    /// Per-provider-session gateway routes, shared with [`Self::oauth`] and
    /// served at `/mcp/up/<name>`.
    pub(crate) relay: crate::mcp_gateway::relay::Registry,
    /// Links from this environment to others.
    pub(crate) peer_links: crate::peer_links::PeerLinks,
    /// MCP sessions with linked environments.
    pub(crate) peer_mcp: crate::peer_mcp::PeerMcpClient,
    /// The link cards being answered now.
    pub(crate) link_answers: crate::peer_link_requests::Answering,
    /// In-flight thread handoff and workspace move coordination state.
    pub(crate) handoff: crate::thread_handoff::HandoffRuntime,
    /// Active HTML preview themes reported by viewing clients (`subscribeHtmlPreviewTheme`).
    pub(crate) preview_themes: Arc<crate::thread_handoff::PreviewThemes>,
    /// `http://<host>:<port>/mcp` once the server listens: where provider
    /// CLIs reach T3's tools.
    pub(crate) mcp_endpoint: std::sync::OnceLock<String>,
    pub(crate) connect: access_http::connect::Service,
    pub data_dir: PathBuf,
    pub paths: config::ServerPaths,
    pub(crate) attachment_sweep_ms: std::sync::atomic::AtomicI64,
    pub runtime_config: config::RuntimeConfig,
    pub settings: Arc<settings::Settings>,
    pub provider_command: Vec<String>,
    pub cancellations: Mutex<HashMap<Uuid, oneshot::Sender<()>>>,
    pub guest: guest_service::GuestService,
    pub voice: voice::VoiceService,
    pub pull_requests: pull_requests::PullRequestService,
    pub issues: tokio::sync::Mutex<issues::IssueService>,
    /// The workspace plane: files, git, terminals, processes and previews.
    pub(crate) workspace: Arc<dyn crate::workspace::Workspace>,
    /// The same workspace, for the native-only HTTP routes that reach into
    /// its services (media, browser pages).
    pub(crate) local: Arc<crate::workspace::LocalWorkspace>,
    /// `subscribeVcsStatus` and `subscribeVcsBranch`, shared per folder.
    pub(crate) vcs_hub: crate::vcs_broadcast::Hub,
    pub worktree_setup: worktree_setup::WorktreeSetupTracker,
    pub(crate) project_mutation_lock: Mutex<()>,
    pub(crate) find_cache: std::sync::Mutex<crate::thread_search::FindCache>,
    pub(crate) storage_cleanup: crate::storage_cleanup::Reports,
    /// Tracked workflow definition folder state and monotonically bumped revision.
    pub(crate) workflow_definitions: crate::workflows::DefinitionsState,
    /// Fork addition: the live backup of the databases, when one is configured.
    pub(crate) live_backup: Option<Arc<crate::database_location::LiveBackup>>,
    pub(crate) pull_request_refresh: Mutex<u64>,
    /// The Claude Code, Codex and Antigravity sign-in controllers
    /// (`provider.auth.*`).
    pub(crate) provider_auth: crate::provider_auth::ProviderAuth,
    /// The Claude Code vendor installation controller (`provider.install.*`).
    pub(crate) provider_install: crate::provider_install::ProviderInstall,
    pub(crate) project_clones: Arc<crate::project_clone::Tracker>,
    /// The provider CLIs' status checks.
    pub(crate) provider_status: crate::provider_status::ProviderStatus,
    /// Client activity leases and host power, which gate background work.
    pub(crate) background: crate::background_policy::BackgroundPolicy,
    /// Hold the host awake while agents work (disabled in tests).
    pub(crate) keep_awake: crate::keep_awake::KeepAwake,
    /// Background tasks, timers and the open sockets.
    pub(crate) runtime: Arc<crate::runtime::TokioRuntime>,
    /// Set once the server starts to stop; see [`crate::turn::TurnHost::stopping`].
    pub(crate) stopping: std::sync::atomic::AtomicBool,
    /// Set once the server stops serving its clients: their RPC sockets
    /// close.
    pub(crate) closing: tokio::sync::watch::Sender<bool>,
    // Drop this after the stores. A second home must not take over an active database.
    _database_owner: Option<std::sync::Mutex<server_runtime::ServerOwnership>>,
}
impl AppState {
    pub(crate) async fn widget_operation(
        &self,
        operation: &str,
        args: &serde_json::Value,
        thread: Option<&str>,
    ) -> Result<serde_json::Value, serde_json::Value> {
        let result = self
            .scheduled_database
            .lock()
            .await
            .widgets(operation, args, thread)?;
        if operation != "list" && result["applied"] != 0 {
            self.widget_changes.send_replace(());
        }
        Ok(result)
    }
}
impl AppState {
    /// Do not check the provider CLIs (`claude`, `codex`) on PATH, for a
    /// server in a test, which must never run the host's real CLIs. This is
    /// the default; see [`Self::enable_provider_status_checks`].
    pub fn disable_provider_status_checks(&self) {
        self.provider_status.disable();
    }

    /// Check the provider CLIs at start-up, on their refresh interval and
    /// when a client asks, as the reference does. Only the server binary
    /// turns this on: a server a test builds never runs the host's CLIs.
    pub fn enable_provider_status_checks(&self) {
        self.provider_status.enable();
    }

    /// Hold the host awake while agents work, as the server binary does. A
    /// server a test builds leaves this off and never starts a real sleep
    /// inhibitor.
    pub fn enable_keep_awake(&self) {
        self.keep_awake.enable();
    }

    /// The server is stopping: record how its running turns are cut off,
    /// then stop their CLIs, which do not outlive it.
    pub(crate) async fn stop_provider_runtime(&self) {
        self.stopping
            .store(true, std::sync::atomic::Ordering::SeqCst);
        // The reference stops serving before it reconciles, so no client
        // watches the reconciliation; one that reconnects reads its result.
        self.closing.send_replace(true);
        tokio::task::yield_now().await;
        {
            let _guard = self.project_mutation_lock.lock().await;
            reconcile_provider_runtime(&self.control, &self.settings, "shutdown").await;
        }
        // The cut-offs and continuations the next start-up reads.
        if let Err(error) = self.control.flush_log().await {
            tracing::warn!(%error, "could not write the private store before stopping");
        }
        for (_, cancel) in self.cancellations.lock().await.drain() {
            let _ = cancel.send(());
        }
        // The instances' shared Codex app-servers do not outlive the server.
        self.workspace.stop_providers().await;
    }

    /// Continue the turns a restart cut off or woke, as the reference's
    /// `provider-runtime.continue` effects do once the server is up, and
    /// schedule the retry of a continuation that failed to start.
    pub(crate) async fn continue_restarted_runs(self: Arc<Self>) {
        self.continue_restarted(None).await
    }

    /// [`Self::continue_restarted_runs`], for the continuation of `only`
    /// when given.
    fn continue_restarted(
        self: Arc<Self>,
        only: Option<Uuid>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        Box::pin(self.continue_restarted_now(only))
    }

    async fn continue_restarted_now(self: Arc<Self>, only: Option<Uuid>) {
        let settings = match self.settings.internal() {
            Ok(settings) => settings,
            Err(error) => {
                tracing::warn!(%error, "could not read settings to continue restarted turns");
                return;
            }
        };
        // A scheduled prompt its provider never took is sent again.
        let resends = if only.is_none() {
            crate::runtime_recovery::resends(&*self.store.read().await)
        } else {
            vec![]
        };
        for (thread_id, run_id) in resends {
            if let Err(error) =
                crate::orchestration::resend_run(self.clone(), &thread_id, run_id).await
            {
                tracing::info!(%thread_id, %run_id, %error, "orchestration-v2.restart-resend.not-sent");
            }
        }
        let commands = {
            let store = self.store.read().await;
            crate::runtime_recovery::continuations(
                &store,
                &settings,
                &auth_service::iso(auth_service::now()),
            )
        };
        let now = crate::now();
        // A child whose cut run still awaits its continuation is not settled yet.
        let awaiting: std::collections::HashSet<String> = {
            let store = self.store.read().await;
            commands
                .iter()
                .filter_map(|c| {
                    store
                        .threads
                        .values()
                        .flat_map(|t| t.runs.iter())
                        .find(|run| run.id == c.source)
                        .map(|run| run.wire_id())
                })
                .collect()
        };
        for continuation in commands {
            let crate::runtime_recovery::Continuation {
                source,
                command,
                due,
            } = continuation;
            if only.is_some_and(|only| only != source) {
                continue;
            }
            // A retry waits, then checks again that it is still owed.
            if due > now && only.is_none() {
                let state = self.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_millis(due - now)).await;
                    state.continue_restarted(Some(source)).await;
                });
                continue;
            }
            let thread_id = command["threadId"].as_str().unwrap_or_default().to_owned();
            if let Err(error) =
                crate::orchestration::dispatch_restart_continuation(self.clone(), command, source)
                    .await
            {
                tracing::info!(
                    %thread_id,
                    source_run_id = %source,
                    error = %error["message"],
                    "orchestration-v2.restart-continuation.not-sent"
                );
            }
        }
        if only.is_none() {
            crate::orchestration::recover_delegated_tasks(self.clone(), &awaiting).await;
            // Tasks in linked environments are followed again.
            crate::mcp_oauth::resume_remote_followers(&self).await;
        }
    }

    /// The settings workspace method `method` takes, as configured now. Only
    /// the fields that method reads are filled in; reading them costs a
    /// settings load or a lock.
    pub(crate) async fn workspace_settings(
        &self,
        method: &str,
    ) -> crate::dispatch::WorkspaceSettings {
        let mut settings = crate::dispatch::WorkspaceSettings {
            automatic_git_fetch: true,
            ..Default::default()
        };
        if method.starts_with("git.") {
            settings.git = crate::workspace::GitTools {
                gh: self.issues.lock().await.gh.clone(),
                text_generation: self.provider_command.clone(),
                generator: None,
            };
        }
        if matches!(method, "vcs.refreshStatus" | "subscribeVcsStatus") {
            // `VcsAutomaticFetchInterval`: a zero interval turns off the fetch a status read starts.
            settings.automatic_git_fetch = self.settings.internal().map_or(true, |settings| {
                settings["automaticGitFetchInterval"].as_f64() != Some(0.0)
            });
        }
        settings
    }

    pub async fn new(
        data_dir: impl Into<PathBuf>,
        provider_command: Vec<String>,
    ) -> anyhow::Result<Arc<Self>> {
        Self::with_auth(data_dir, provider_command, auth_service::AuthService::new()).await
    }

    pub async fn with_auth(
        data_dir: impl Into<PathBuf>,
        provider_command: Vec<String>,
        auth: auth_service::AuthService,
    ) -> anyhow::Result<Arc<Self>> {
        Self::with_config(
            data_dir,
            provider_command,
            auth,
            config::RuntimeConfig::load()?,
        )
        .await
    }

    pub async fn with_config(
        data_dir: impl Into<PathBuf>,
        provider_command: Vec<String>,
        auth: auth_service::AuthService,
        runtime_config: config::RuntimeConfig,
    ) -> anyhow::Result<Arc<Self>> {
        let dir = data_dir.into();
        if let Some(database_dir) = &runtime_config.database_dir {
            anyhow::ensure!(
                database_dir.is_absolute(),
                "--database-dir must be an absolute path, not {}",
                database_dir.display()
            );
        }
        let mut paths = config::ServerPaths::from_state_dir(dir.clone())
            .with_database_dir(runtime_config.database_dir.clone());
        paths.ensure()?;
        // Check the source ledger before moving either database or restoring a live copy.
        let live_backup_dir = runtime_config.live_backup.resolve_dir(&paths);
        paths.live_backup_dir = live_backup_dir.clone();
        let database_owner = {
            let (moving, live_backup_dir) = (paths.clone(), live_backup_dir.clone());
            let older = runtime_config.older_database.clone();
            let (prepared, owner) = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
                let owner = crate::database_location::claim_database_dir(&moving)?;
                let result = crate::database_location::prepare_with(
                    &moving,
                    live_backup_dir.as_deref(),
                    &older,
                )?;
                Ok((result, owner))
            })
            .await??;
            match prepared {
                crate::database_location::Prepared::Existing => {}
                prepared => tracing::info!(
                    ?prepared,
                    database_dir = %paths.database_dir.display(),
                    "prepared the database directory"
                ),
            }
            owner
        };
        let interval = runtime_config.live_backup.interval_seconds;
        let live_backup = live_backup_dir.filter(|_| interval > 0).map(|backup_dir| {
            Arc::new(crate::database_location::LiveBackup::new(
                paths.database_dir.clone(),
                backup_dir,
                std::time::Duration::from_secs(interval),
            ))
        });
        let documents: Arc<dyn persistence::DocumentStore> = Arc::new(persistence::FsStore);
        let settings = Arc::new(settings::Settings::open_in(&paths, documents.clone())?);
        let auth = auth
            .open_in(documents.clone(), &dir)?
            .with_external_pairing(paths.statev2_database());
        auth.revoke_disallowed(
            settings.policy.allows_client("remote"),
            settings.policy.allows_connect(),
        )?;
        let connect = access_http::connect::Service::open_with_secrets(&dir, &paths.secrets)?;
        let guest = guest_service::GuestService::open(&dir)?;
        if !settings.policy.allows_connect() {
            connect.clear_disabled_link()?;
            guest.set_tunnel_hostname(None);
        }
        // The orchestration database both servers share. An unsupported one
        // stops start-up here, unchanged (docs/shared-store.md).
        let backups = paths.database_backups();
        let mut shared_store = crate::statev2::open_in(
            &crate::statev2::Location {
                database_dir: &paths.database_dir,
                state_dir: &dir,
                backups: &backups,
            },
            &runtime_config.older_database,
        )?;
        // Settings' Reclaim on a database without incremental auto_vacuum: VACUUM it now,
        // before serving.
        crate::statev2::maintenance::convert_requested(
            &mut shared_store,
            &paths.statev2_database(),
        );
        let webhook_denial = settings
            .policy
            .summary()
            .filter(|summary| summary["limits"]["webhookTasks"] == false)
            .map(|_| settings.policy.denial("webhook tasks"));
        let scheduled_database =
            crate::statev2::scheduled_tasks::Database::open(&paths.database_dir, webhook_denial)?;
        // What this server keeps beside the shared database: each thread's
        // private state, or the journal a home kept before it, read once.
        let mut private_store =
            crate::private_store::PrivateStore::open_in(&dir, &paths.database_dir)?;
        let log = private_store.log()?;
        let relay = crate::mcp_gateway::relay::Registry::new();
        let oauth = mcp_oauth::OAuth::open(documents.clone(), &dir)?
            .with_reference_database(paths.statev2_database())
            .with_relay(relay.clone());
        let mcp_gateway =
            crate::mcp_gateway::McpGatewayService::new(paths.secrets.clone(), documents.clone());
        let mut control = crate::control_state::ControlState::open(auth, documents, log, &dir)?;
        let scheduled_database = Arc::new(Mutex::new(scheduled_database));
        control.scheduled_database = Some(scheduled_database.clone());
        // What the database refused of a migrating journal's import.
        let mut refused = Vec::new();
        {
            let database = paths.statev2_database();
            let read_error = |error: rusqlite::Error| {
                anyhow::anyhow!("Could not read {}: {error}", database.display())
            };
            let mut store = control.store.write().await;
            let loaded =
                crate::statev2::load_into(&shared_store, &mut store).map_err(read_error)?;
            if loaded != crate::statev2::Loaded::default() {
                tracing::info!(
                    projects = loaded.projects,
                    threads = loaded.threads,
                    replaced = loaded.replaced,
                    "read threads from the shared orchestration database"
                );
            }
            let restored = private_store.restore(&shared_store, &mut store)?;
            if restored != crate::private_store::Restored::default() {
                tracing::info!(
                    threads = restored.threads,
                    stale = restored.stale,
                    missing = restored.missing,
                    "laid the private store's state over the threads read from the database"
                );
            }
            drop(store);
            // Reading every thread's slim records leaves the parsed rows'
            // garbage in the allocator's arenas: hand it back.
            crate::projection_eviction::return_freed_memory();
            // What the previous process (either server) left in the outbox.
            let (requeued, cancelled) =
                crate::statev2::outbox::reconcile_after_process_loss(&shared_store)
                    .map_err(read_error)?;
            if requeued + cancelled > 0 {
                tracing::info!(
                    requeued,
                    cancelled,
                    "reconciled the effect outbox after a restart"
                );
            }
            let sequence = crate::statev2::read::max_sequence(&shared_store).map_err(read_error)?;
            let (threads, projects) = {
                let store = control.store.read().await;
                crate::statev2::missing_from_database(&shared_store, &store).map_err(read_error)?
            };
            control.event_run =
                crate::event_log_run::EventLogRun::start(&mut shared_store).map_err(read_error)?;
            // Every later commit is written to the shared database first.
            control.attach_shared_store(
                Box::new(crate::statev2::write::Writer::new(shared_store)),
                sequence,
            );
            // The one-time import of the threads a migrating journal holds
            // that the database does not: one commit that writes them whole.
            if !threads.is_empty() || !projects.is_empty() {
                tracing::info!(
                    threads = threads.len(),
                    projects = projects.len(),
                    "importing this server's threads into the shared orchestration database"
                );
                let all = Event::Imported {
                    thread_ids: threads.clone(),
                    project_ids: projects.clone(),
                };
                if let Err(error) = control.commit(all).await {
                    // One at a time, so a thread the database refuses keeps
                    // only that one in this server's log.
                    tracing::warn!(%error, "importing one thread or project at a time");
                    let one = |threads: Vec<String>, projects: Vec<String>| Event::Imported {
                        thread_ids: threads,
                        project_ids: projects,
                    };
                    for (kind, id) in projects
                        .into_iter()
                        .map(|id| ("project", id))
                        .chain(threads.into_iter().map(|id| ("thread", id)))
                    {
                        let event = match kind {
                            "project" => one(vec![], vec![id.clone()]),
                            _ => one(vec![id.clone()], vec![]),
                        };
                        if let Err(error) = control.commit(event).await {
                            tracing::error!(error = %format!("{error:#}"), kind, id, "could not import into the shared orchestration database");
                            refused.push(format!("{kind} {id}"));
                        }
                    }
                }
            }
        }
        // A migrated journal: the private store now holds its state, and
        // later commits go there. One the database refused part of stays
        // the home's journal, so the next start-up imports the rest; the
        // private store, which reads threads from the database, would drop
        // what it refused.
        let published = if refused.is_empty() {
            let store = control.store.read().await;
            private_store.publish(&store)?
        } else {
            tracing::error!(
                refused = refused.join(", "),
                journal = %dir.join(crate::private_store::LEGACY_LOG).display(),
                "the shared orchestration database refused part of this home's journal; it stays the home's journal, and the next start-up imports what is missing again"
            );
            None
        };
        if let Some(log) = published {
            drop(std::mem::replace(control.log.get_mut(), Box::new(log)));
            private_store.retire_legacy()?;
        }
        // Turns run as this process's children, so none survives a restart.
        let startup_recovery = reconcile_provider_runtime(&control, &settings, "startup").await;
        // Restart continuations the other server (or this one) left owed.
        if let Err(error) = control.adopt_continuations().await {
            tracing::warn!(%error, "could not take over restart continuations from the outbox");
        }
        crate::provider_rpc::install_settings(settings.clone());
        let local = Arc::new(crate::workspace::LocalWorkspace::new(
            paths.clone(),
            settings.clone(),
            local_services::TerminalService::with_logs(dir.join("logs/terminals")),
            local_services::PreviewService::default(),
            local_services::DeviceService::new(settings.clone(), &dir)?,
        ));
        let provider_status = crate::provider_status::ProviderStatus::new(&paths);
        local.share_opencode_servers(provider_status.opencode().clone());
        local.share_gateway(relay.clone());
        Ok(Arc::new(Self {
            control,
            widget_changes: tokio::sync::watch::Sender::new(()),
            scheduled_database,
            config_started_at: auth_service::iso(auth_service::now()),
            config_discovery: Default::default(),
            process_telemetry: Default::default(),
            host_resources: Default::default(),
            startup_recovery,
            environment_id: environment_http::identity(&dir)?,
            oauth,
            mcp_gateway,
            relay,
            peer_links: crate::peer_links::PeerLinks::new(&dir, &paths.secrets)
                .with_database_dir(&paths.database_dir),
            peer_mcp: Default::default(),
            link_answers: Default::default(),
            handoff: Default::default(),
            preview_themes: Arc::default(),
            mcp_endpoint: Default::default(),
            connect,
            data_dir: dir.clone(),
            paths: paths.clone(),
            runtime_config,
            settings: settings.clone(),
            provider_command,
            cancellations: Mutex::new(HashMap::new()),
            guest,
            voice: voice::VoiceService::new(settings.clone()),
            pull_requests: pull_requests::PullRequestService::default(),
            issues: tokio::sync::Mutex::new(issues::IssueService::new(dir.clone())),
            workspace: local.clone(),
            local,
            vcs_hub: Default::default(),
            worktree_setup: worktree_setup::WorktreeSetupTracker::default(),
            project_mutation_lock: Mutex::new(()),
            find_cache: Default::default(),
            storage_cleanup: Default::default(),
            workflow_definitions: Default::default(),
            live_backup,
            attachment_sweep_ms: Default::default(),
            pull_request_refresh: Mutex::new(0),
            provider_auth: Default::default(),
            provider_install: Default::default(),
            project_clones: Arc::default(),
            provider_status,
            background: Default::default(),
            keep_awake: Default::default(),
            runtime: Arc::default(),
            stopping: Default::default(),
            closing: tokio::sync::watch::Sender::new(false),
            _database_owner: database_owner.map(std::sync::Mutex::new),
        }))
    }
}

impl crate::orchestration::CommandHost for AppState {
    fn hooks_run_ends(&self) -> bool {
        true
    }
    fn generate_title(self: Arc<Self>, effect: crate::title_generation::TitleEffect) {
        tokio::spawn(crate::title_generation::execute(self, effect));
    }
    fn restore_checkpoint_files(self: Arc<Self>, effect: crate::orchestration::CheckpointRestore) {
        tokio::spawn(crate::checkpoint_rollback::execute(self, effect));
    }
    fn settle_handoff(self: Arc<Self>, thread_id: String) {
        tokio::spawn(crate::thread_handoff::settle(self, thread_id));
    }
    fn sync_pull_request_link(self: Arc<Self>, thread_id: String, target: serde_json::Value) {
        let state = self.clone();
        crate::runtime::Runtime::spawn(
            &*self.runtime,
            Box::pin(crate::pull_request_links::sync(state, thread_id, target)),
        );
    }
    fn mutation_lock(&self) -> &Mutex<()> {
        &self.project_mutation_lock
    }
    fn policy_summary(&self) -> Option<&serde_json::Value> {
        self.settings.policy.summary()
    }
    fn runtime_denial(&self, mode: &str) -> Option<String> {
        self.settings.policy.runtime_denial(mode)
    }
    fn provider_denial(&self, driver: &str) -> Option<String> {
        self.settings.policy.provider_denial(driver)
    }
    fn effective_settings(&self) -> anyhow::Result<serde_json::Value> {
        self.settings.internal()
    }
    fn workspace(&self) -> &dyn crate::workspace::Workspace {
        &*self.workspace
    }
    fn cancellations(&self) -> &Mutex<HashMap<Uuid, oneshot::Sender<()>>> {
        &self.cancellations
    }
    fn launch_run(
        self: Arc<Self>,
        run: Run,
        cwd: String,
        text: String,
        cancel: oneshot::Receiver<()>,
    ) {
        let env_remove = if self.settings.policy.summary().is_some() {
            vec!["T3CODE_CODEX_LAUNCH_ARGS".into()]
        } else {
            vec![]
        };
        let runtime = self.runtime.clone();
        crate::runtime::Runtime::spawn(
            &*runtime,
            Box::pin(async move {
                // Preparation can fail before launch. Run the same end hooks
                // exactly once so the next queued message is not stranded.
                let host = self.clone();
                let thread_id = run.thread_id.clone();
                let continuation = run.restart_continuation_of.is_some();
                let after_run = async move {
                    if host.stopping.load(std::sync::atomic::Ordering::SeqCst) {
                        return;
                    }
                    crate::provider_continuation::after_run(&*host, &thread_id).await;
                    crate::orchestration::after_run(host.clone(), &thread_id).await;
                    if continuation {
                        host.continue_restarted_runs().await;
                    }
                };
                // A thread whose provider instance runs Codex or Claude runs
                // that CLI, as the control plane does; any other runs the
                // configured command.
                let provider = match self.settings.internal() {
                    Ok(settings) => {
                        let tools = match self.settings.mcp_tools_settings() {
                            Ok(tools) => Some(tools),
                            Err(error) => {
                                tracing::warn!(%error, "could not read MCP tools for a turn");
                                None
                            }
                        };
                        let holds = |name: &str, transport: &Value| {
                            self.mcp_gateway.holds_token(name, transport)
                        };
                        let store = self.store.read().await;
                        crate::provider_state::thread_provider_turn_with_mcp(
                            &settings,
                            &crate::model_manifest::BUNDLED,
                            &store,
                            &run.thread_id,
                            &self.oauth,
                            self.mcp_endpoint.get().map(String::as_str),
                            tools
                                .as_ref()
                                .map(|tools| crate::provider_state::ProviderMcpRoute {
                                    tools,
                                    holds_token: &holds,
                                }),
                        )
                    }
                    Err(error) => {
                        tracing::warn!(%error, "could not read settings for a turn");
                        Ok(None)
                    }
                };
                // An ACP Registry agent from the registry is installed (or
                // its install reused) and launched as its distribution says.
                let mut provider = provider;
                if let Ok(Some((turn, env))) = provider.as_mut() {
                    turn.restart_continuation = run.restart_continuation_of.is_some();
                    if turn.driver == crate::workspace::provider::CODEX {
                        // Loading Claude's SDK for discovery sets its version in the
                        // environment inherited by subsequent Codex app-servers.
                        if self
                            .provider_status
                            .latest_row("claudeAgent")
                            .is_some_and(|r| r["installed"] == true)
                            && !env
                                .iter()
                                .any(|(name, _)| name == "CLAUDE_AGENT_SDK_VERSION")
                        {
                            env.push((
                                "CLAUDE_AGENT_SDK_VERSION".into(),
                                crate::provider_status::claude::SDK_VERSION.into(),
                            ));
                        }
                        let row = self.provider_status.latest_row(&turn.instance_id);
                        if let Some(model) = row
                            .as_ref()
                            .and_then(|r| r["models"].as_array())
                            .and_then(|models| models.iter().find(|m| m["slug"] == turn.model))
                        {
                            turn.supports_audio_input = model["supportsAudioInput"] == true;
                            if turn.reasoning_effort.is_none() {
                                turn.reasoning_effort = model["capabilities"]["optionDescriptors"]
                                    .as_array()
                                    .and_then(|options| {
                                        options.iter().find(|o| o["id"] == "reasoningEffort")
                                    })
                                    .and_then(|o| o["currentValue"].as_str())
                                    .map(str::to_owned);
                            }
                        }
                    }
                    if turn.driver == crate::workspace::provider::ACP_REGISTRY {
                        let roots = crate::acp_install::Roots {
                            caches: self.paths.caches.clone(),
                            tools: self.paths.base_dir.join("tools"),
                        };
                        let settings = self.settings.internal().unwrap_or_default();
                        if let Err(detail) =
                            crate::acp_registry::resolve_turn(&roots, &settings, turn, env).await
                        {
                            crate::turn::fail(&*self, &run, anyhow::anyhow!(detail)).await;
                            return after_run.await;
                        }
                    }
                    // A Pi turn loads the reference's extension (T3's tools,
                    // the runtime mode's approvals) from this server's caches,
                    // and is named after its provider thread and attempt
                    // until Pi names it.
                    if turn.driver == crate::workspace::provider::PI {
                        use crate::local_services::provider_turns::pi;
                        match pi::materialize_extension(&self.paths.caches) {
                            Ok(path) => env
                                .push((pi::EXTENSION_PATH_ENV.into(), path.display().to_string())),
                            Err(error) => {
                                crate::turn::fail(&*self, &run, error.into()).await;
                                return after_run.await;
                            }
                        }
                        let store = self.store.read().await;
                        if let Some(thread) = store.threads.get(&run.thread_id) {
                            let ids = thread
                                .runs
                                .iter()
                                .find(|known| known.id == run.id)
                                .and_then(|known| thread.starting_run_ids(known));
                            if let Some(ids) = ids {
                                turn.native_turn =
                                    format!("{}:attempt:{}", ids.provider_thread, ids.attempt);
                            }
                        }
                    }
                    // An OpenCode turn is named by its session and attempt
                    // (`<session>:attempt:<attempt>`) until OpenCode reports
                    // its user message; the runner knows the session.
                    if turn.driver == crate::workspace::provider::OPENCODE {
                        let store = self.store.read().await;
                        if let Some(thread) = store.threads.get(&run.thread_id) {
                            let ids = thread
                                .runs
                                .iter()
                                .find(|known| known.id == run.id)
                                .and_then(|known| thread.starting_run_ids(known));
                            if let Some(ids) = ids {
                                turn.native_turn = format!("attempt:{}", ids.attempt);
                            }
                        }
                    }
                }
                // A Kiro turn runs `kiro-cli` (`binaryPath` with `~`
                // expanded) and knows which model Kiro's "default" stands
                // for, from the instance's live status snapshot.
                if let Ok(Some((turn, _))) = provider.as_mut() {
                    if turn.driver == crate::workspace::provider::KIRO {
                        turn.binary_path = crate::provider_status::expand_home(&turn.binary_path);
                        let row = self.provider_status.latest_row(&turn.instance_id);
                        let kiro = turn.kiro.get_or_insert_with(Default::default);
                        kiro.default_model =
                            crate::provider_status::kiro::default_model_id(row.as_ref());
                    }
                }
                // An fx turn runs `fx` (`binaryPath` with `~` expanded).
                if let Ok(Some((turn, _))) = provider.as_mut() {
                    if turn.driver == crate::workspace::provider::FX {
                        turn.binary_path = crate::provider_status::expand_home(&turn.binary_path);
                    }
                }
                // A Muse turn runs `muse` (`binaryPath` with `~` expanded),
                // resolves "default" and its effort from the instance's live
                // status snapshot, and names its items under the provider
                // thread it runs on.
                if let Ok(Some((turn, _))) = provider.as_mut() {
                    if turn.driver == crate::workspace::provider::MUSE {
                        turn.binary_path = crate::provider_status::expand_home(&turn.binary_path);
                        let row = self.provider_status.latest_row(&turn.instance_id);
                        let (default_model, reasoning_effort) =
                            crate::provider_status::muse::turn_launch(
                                row.as_ref(),
                                &turn.model,
                                turn.reasoning_effort.as_deref(),
                            );
                        let store = self.store.read().await;
                        let provider_thread = store
                            .threads
                            .get(&run.thread_id)
                            .and_then(|thread| {
                                let known = thread.runs.iter().find(|known| known.id == run.id)?;
                                thread.starting_run_ids(known)
                            })
                            .map(|ids| ids.provider_thread)
                            .unwrap_or_default();
                        turn.muse = Some(crate::workspace::provider::MuseLaunch {
                            default_model,
                            reasoning_effort,
                            provider_thread,
                        });
                    }
                }
                // An Antigravity turn runs `agy acp` as the driver launches
                // it: the instance's sign-in settings checked, the executable
                // resolved, the private profile prepared, and the runtime's
                // whole environment (less the keys it must not inherit).
                let mut env_remove = env_remove;
                if let Ok(Some((turn, env))) = provider.as_mut() {
                    if turn.driver == crate::workspace::provider::ANTIGRAVITY {
                        let settings = self.settings.internal().unwrap_or_default();
                        let config = settings["providerInstances"][turn.instance_id.as_str()]
                            ["config"]
                            .clone();
                        let (base_dir, state_dir) = self.provider_status.directories();
                        let base = crate::provider_status::base_env(env);
                        let launched = crate::provider_status::antigravity_text::turn_launch(
                            base_dir,
                            state_dir,
                            &crate::model_manifest::BUNDLED,
                            &turn.instance_id,
                            &config,
                            &base,
                        )
                        .await;
                        match launched {
                            Ok(launch) => {
                                turn.binary_path = launch.program;
                                turn.launch_args = launch.args;
                                turn.auth_method = launch.auth_method;
                                turn.antigravity =
                                    Some(crate::workspace::provider::AntigravityLaunch {
                                        version: launch.version.unwrap_or_default(),
                                        run_temp_parent: launch
                                            .run_temp_parent
                                            .display()
                                            .to_string(),
                                        launch_error: String::new(),
                                    });
                                *env = launch.env.into_iter().collect();
                                env_remove.extend(
                                    crate::provider_status::antigravity_text::REMOVED_ENV
                                        .iter()
                                        .map(|key| (*key).to_owned()),
                                );
                            }
                            // The session fails to open with it, as the
                            // driver's does.
                            Err(detail) => {
                                turn.antigravity =
                                    Some(crate::workspace::provider::AntigravityLaunch {
                                        launch_error: detail,
                                        ..Default::default()
                                    });
                            }
                        }
                    }
                }
                let mut spec = crate::workspace::TurnSpec {
                    prompt: text,
                    cwd,
                    env_remove,
                    turn_id: run.id.to_string(),
                    ..Default::default()
                };
                match provider {
                    Ok(Some((mut provider, env))) => {
                        // Claude may read the thread's attachments, as the
                        // reference lets it.
                        provider.extra_dirs = vec![self.paths.attachments.display().to_string()];
                        // The run's message attachments, with their saved files.
                        provider.attachments = {
                            let store = self.store.read().await;
                            crate::attachment_claims::turn_attachments(
                                &self.paths.attachments,
                                &store,
                                &run,
                            )
                        };
                        // A provider's continuation run shows what its CLI did
                        // while idle rather than sending its text.
                        provider.continuation = {
                            let store = self.store.read().await;
                            run.user_message_id.as_deref().is_some_and(|id| {
                                store.threads.get(&run.thread_id).is_some_and(|thread| {
                                    thread.messages.iter().any(|m| {
                                        m.id == id
                                            && m.role == crate::thread_projection::NOTIFICATION_ROLE
                                            && m.creation_source.as_deref() == Some("provider")
                                    })
                                })
                            })
                        };
                        // A command its provider runs itself takes no output instructions.
                        let is_command = crate::run_output::is_provider_command(
                            &spec.prompt,
                            provider.attachments.len(),
                        );
                        // Who sent the run's message, when a person did not type
                        // it (`withMessageSenderNote`), ahead of its text.
                        let message = {
                            let store = self.store.read().await;
                            let message = store.run_message(&run);
                            if provider.driver == crate::workspace::provider::CODEX {
                                provider.turn_trigger =
                                    store.codex_turn_trigger(&run, message.as_ref());
                            }
                            message
                        };
                        if let Some(message) =
                            message.filter(|message| message["text"] == spec.prompt.as_str())
                        {
                            if provider.driver == crate::workspace::provider::CODEX {
                                if let Some(ids) =
                                    message["delegatedCompletion"]["taskIds"].as_array()
                                {
                                    spec.prompt =
                                        crate::orchestration::delegation::completion_text(ids);
                                }
                            }
                            spec.prompt = crate::thread_projection::with_message_sender_note(
                                &message,
                                &spec.prompt,
                            );
                        }
                        // A run asked for a result tells the agent how to hand it back,
                        // after the user's words (`outputInstructions`).
                        if let Some(schema) = run.output_schema.as_deref().filter(|_| !is_command) {
                            spec.prompt = format!(
                                "{}\n\n{}",
                                spec.prompt,
                                crate::run_output::instructions(schema)
                            );
                        }
                        spec.provider = Some(provider);
                        spec.env = env;
                    }
                    Err(error) => {
                        crate::turn::fail(&*self, &run, error.into()).await;
                        return after_run.await;
                    }
                    Ok(None) => {
                        spec.prompt =
                            crate::composer_context::for_run(&self, &run, spec.prompt).await;
                        spec.command = if self.provider_command.is_empty() {
                            crate::turn::echo_command()
                        } else {
                            self.provider_command.clone()
                        };
                    }
                }
                crate::turn::launch(self, run, spec, cancel).await;
                after_run.await;
            }),
        );
    }
    fn detach_turn(&self, run: Uuid) {
        crate::local_services::provider_turns::mark_detached(&run.to_string());
    }
    fn unload_provider_thread(&self, instance: &str, thread: &str) {
        self.workspace().unload_provider_thread(instance, thread);
    }
    fn queued_run_cancelled(self: Arc<Self>, thread_id: String) {
        tokio::spawn(async move {
            crate::provider_continuation::after_run(&*self, &thread_id).await;
        });
    }
    fn close_guest_thread(&self, thread_id: &str) -> Result<(), String> {
        self.guest.close_thread(thread_id).map_err(str::to_owned)
    }
    fn resolve_guest_message(
        &self,
        thread_id: &str,
        message_id: &str,
        outcome: &str,
    ) -> Result<(), String> {
        self.guest
            .resolve_message(thread_id, message_id, outcome)
            .map_err(|error| error.to_string())
    }
}

impl crate::turn::TurnHost for AppState {
    fn turn_settings(&self) -> anyhow::Result<serde_json::Value> {
        crate::orchestration::CommandHost::effective_settings(self)
    }
    fn workspace(&self) -> &dyn crate::workspace::Workspace {
        &*self.workspace
    }
    fn restart_turn(self: Arc<Self>, run: crate::Run, cwd: String, text: String) {
        let state = self.clone();
        crate::runtime::Runtime::spawn(
            &*self.runtime.clone(),
            Box::pin(async move {
                let (tx, rx) = tokio::sync::oneshot::channel();
                crate::orchestration::CommandHost::cancellations(&*state)
                    .lock()
                    .await
                    .insert(run.id, tx);
                crate::orchestration::CommandHost::launch_run(state, run, cwd, text, rx);
            }),
        );
    }
    fn turn_wait(&self, duration: std::time::Duration) -> crate::runtime::Wait {
        crate::runtime::Runtime::sleep(&*self.runtime, duration)
    }
    fn cancellations(&self) -> &Mutex<HashMap<Uuid, oneshot::Sender<()>>> {
        &self.cancellations
    }
    fn stopping(&self) -> bool {
        self.stopping.load(std::sync::atomic::Ordering::SeqCst)
    }
    fn resolve_attachments(&self, attachments: Vec<serde_json::Value>) -> Vec<serde_json::Value> {
        crate::attachment_claims::with_paths(&self.paths.attachments, attachments)
    }
    fn provider_session_started(self: Arc<Self>, run: &Run, started: serde_json::Value) {
        let _ = run;
        tokio::spawn(async move {
            if let Some(instance) = started["instanceId"].as_str() {
                crate::provider_status::session_started(&self, instance, &started).await;
            }
        });
    }
    fn provider_run_completed(self: Arc<Self>, run: &Run) -> Option<crate::runtime::Wait> {
        let thread_id = run.thread_id.clone();
        Some(Box::pin(async move {
            crate::orchestration::delegation::mark_checkpoint_pending(&self, &thread_id).await;
            crate::orchestration::delegation::settle_child_run(&self, &thread_id).await;
        }))
    }
    fn turn_stopped(
        self: Arc<Self>,
        run: &Run,
    ) -> Option<crate::orchestration::delegation::StopFuture<'static>> {
        Some(Box::pin(
            crate::orchestration::delegation::stop_children_after_interrupt(
                self,
                run.thread_id.clone(),
                run.wire_id(),
            ),
        ))
    }
}

/// Record a restart's reconciliation of every thread's provider runtime
/// ([`crate::runtime_recovery::reconcile`]), and count what it ended as the
/// reference's recovery summary does.
async fn reconcile_provider_runtime(
    control: &crate::control_state::ControlState,
    settings: &settings::Settings,
    trigger: &str,
) -> crate::startup_trace::RecoverySummary {
    let settings = settings.internal().unwrap_or_else(|error| {
        tracing::warn!(%error, "could not read settings to reconcile provider turns");
        serde_json::Value::Null
    });
    let mut summary = crate::startup_trace::RecoverySummary::default();
    let events = {
        let store = control.store.read().await;
        let events = crate::runtime_recovery::reconcile(
            &store,
            trigger,
            crate::now(),
            &auth_service::iso(auth_service::now()),
            &settings,
        );
        for event in &events {
            let Event::ProviderRuntimeReconciled { thread_id, cut, .. } = event else {
                continue;
            };
            summary.terminalized_runs += cut.len();
            let Some(thread) = store.threads.get(thread_id) else {
                continue;
            };
            summary.stopped_sessions += usize::from(thread.provider.session_live());
            summary.closed_requests += cut
                .iter()
                .filter_map(|(run, _)| thread.provider.runs.get(run))
                .flat_map(|record| &record.requests)
                .filter(|request| request.pending())
                .count();
        }
        events
    };
    for event in events {
        if let Err(error) = control.commit(event).await {
            tracing::error!(%error, trigger, "could not record a provider runtime reconciliation");
        }
    }
    summary
}

impl std::ops::Deref for AppState {
    type Target = crate::control_state::ControlState;
    fn deref(&self) -> &Self::Target {
        &self.control
    }
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .merge(provider_http::routes())
        .route("/api/preview/open", post(environment_http::preview_open))
        .route("/api/preview/tunnel", get(crate::preview_tunnel::handler))
        .route("/api/projects", get(projects::snapshot))
        .route("/api/projects/mutate", post(projects::mutate_http))
        .route("/api/observability/v1/traces", post(otlp_traces_proxy))
        .route(
            "/api/orchestration/shell",
            get(environment_http::shell_snapshot),
        )
        .route(
            "/api/orchestration/threads/:thread_id",
            get(environment_http::thread_snapshot),
        )
        .route(
            "/api/orchestration/threads/:thread_id/transcript",
            get(environment_http::thread_snapshot),
        )
        .route(
            "/api/orchestration/threads/:thread_id/bounded",
            get(environment_http::thread_snapshot),
        )
        .route(
            "/api/orchestration/threads/:thread_id/history",
            get(environment_http::thread_snapshot),
        )
        .route_layer(axum::middleware::from_fn_with_state(
            state.clone(),
            require_session,
        ))
        // Public voice callbacks and single-purpose audio stream tokens carry
        // their own proof and bypass environment session authentication.
        .merge(provider_http::public_routes())
        // Hook credentials are carried in the URL. The public webhook route
        // must bypass the environment session middleware above.
        .route("/api/hooks/:hook_id/:token", any(webhook_handler))
        .merge(asset_http::routes())
        .merge(mcp_oauth::routes::<AppState>())
        // Provider session credentials reach their gateway-routed upstreams here.
        .merge(crate::mcp_gateway::relay::routes())
        // A linked environment's own MCP session, not an environment session, signs in here.
        .merge(crate::peer_link_http::routes())
        .merge(access_http::routes())
        .merge(host_rpc::routes())
        .route(
            "/.well-known/t3/environment",
            get(environment_http::descriptor),
        )
        .route("/ws", get(websocket))
        .fallback(any(contract_fallback))
        // No HTTP request keeps more than a bounded number of threads it read
        // whole (`projection_eviction::bounded_reads`), as an RPC or an MCP call.
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            bounded_reads,
        ))
        .layer(axum::middleware::from_fn(access_http::contextualize))
        // Outermost, like the reference's global CORS middleware: preflights
        // never reach a route and every response, errors included, is tagged.
        .layer(axum::middleware::from_fn(cors::browser_api))
        .with_state(state)
}

pub(crate) async fn otlp_traces_proxy(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    body: Bytes,
) -> Response {
    let session = match access_http::principal(&state, &headers) {
        Ok(session) => session,
        Err(reason) => return auth_error(&headers, reason),
    };
    if !session.has("orchestration:operate") {
        return access_http::scope_error(&headers, "orchestration:operate");
    }
    if serde_json::from_slice::<serde_json::Value>(&body).is_err() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let exporter_disabled = std::env::var("OTEL_TRACES_EXPORTER")
        .ok()
        .map(|value| {
            value
                .split(',')
                .any(|item| item.trim().eq_ignore_ascii_case("none"))
        })
        .unwrap_or(false)
        && !std::env::var("OTEL_TRACES_EXPORTER")
            .ok()
            .map(|value| {
                value
                    .split(',')
                    .any(|item| item.trim().eq_ignore_ascii_case("otlp"))
            })
            .unwrap_or(false);
    let endpoint = if exporter_disabled {
        None
    } else {
        let explicit = std::env::var("T3CODE_OTLP_TRACES_URL")
            .ok()
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
            .or_else(|| {
                std::env::var("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
                    .ok()
                    .map(|value| value.trim().to_owned())
                    .filter(|value| !value.is_empty())
            })
            .or_else(|| {
                state
                    .settings
                    .internal()
                    .ok()
                    .and_then(|settings| {
                        settings["observability"]["otlpTracesUrl"]
                            .as_str()
                            .map(str::to_owned)
                    })
                    .filter(|value| !value.trim().is_empty())
            });
        let generic = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
            .ok()
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
            .and_then(|value| {
                let mut parsed = url::Url::parse(&value).ok()?;
                if !matches!(parsed.scheme(), "http" | "https") {
                    return None;
                }
                parsed.set_path(&format!(
                    "{}/v1/traces",
                    parsed.path().trim_end_matches('/')
                ));
                Some(parsed.to_string())
            });
        explicit.or(generic)
    };
    let Some(endpoint) = endpoint else {
        return StatusCode::NO_CONTENT.into_response();
    };
    let mut request = reqwest::Client::new()
        .post(endpoint)
        .header("content-type", "application/json");
    let headers_value = std::env::var("OTEL_EXPORTER_OTLP_TRACES_HEADERS")
        .ok()
        .or_else(|| std::env::var("OTEL_EXPORTER_OTLP_HEADERS").ok());
    if let Some(headers_value) = headers_value {
        for pair in headers_value.split(',') {
            let Some((name, value)) = pair.split_once('=') else {
                continue;
            };
            let Ok(value) = percent_encoding::percent_decode_str(value).decode_utf8() else {
                continue;
            };
            if let (Ok(name), Ok(value)) = (
                reqwest::header::HeaderName::from_bytes(name.trim().as_bytes()),
                reqwest::header::HeaderValue::from_str(value.trim()),
            ) {
                request = request.header(name, value);
            }
        }
    }
    let response = request.body(body).send().await;
    match response {
        Ok(response) if response.status().is_success() => StatusCode::NO_CONTENT.into_response(),
        _ => (StatusCode::BAD_GATEWAY, "Trace export failed.").into_response(),
    }
}

pub(crate) async fn webhook_handler(
    State(state): State<Arc<AppState>>,
    Path((hook_id, token)): Path<(String, String)>,
    request: Request,
) -> Response {
    let outcome = |status: StatusCode, body: serde_json::Value, name: &'static str| {
        let mut response = (status, Json(body)).into_response();
        response.headers_mut().insert(
            "x-t3-hook-outcome",
            axum::http::HeaderValue::from_static(name),
        );
        response
    };
    if request.method() == axum::http::Method::HEAD {
        let mut response = outcome(
            StatusCode::METHOD_NOT_ALLOWED,
            serde_json::json!({"error":"method_not_allowed"}),
            "method_not_allowed",
        );
        response.headers_mut().insert(
            axum::http::header::ALLOW,
            axum::http::HeaderValue::from_static("GET, POST, PUT, PATCH"),
        );
        return response;
    }
    let headers = request.headers().clone();
    let method = request.method().as_str().to_owned();
    let query = request.uri().query().map(str::to_owned).unwrap_or_default();
    let body = match axum::body::to_bytes(request.into_body(), 1024 * 1024 + 1).await {
        Ok(bytes) if bytes.len() <= 1024 * 1024 => bytes,
        _ => {
            return outcome(
                StatusCode::PAYLOAD_TOO_LARGE,
                serde_json::json!({"error":"body_too_large"}),
                "body_too_large",
            )
        }
    };
    let task = match state.scheduled_database.lock().await.get(&hook_id) {
        Ok(task) => task.filter(|task| {
            task["schedule"]["type"] == "webhook"
                && task["_webhookToken"].as_str() == Some(token.as_str())
        }),
        Err(_) => {
            return outcome(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"error":"internal_error"}),
                "error",
            )
        }
    };
    let Some(task) = task else {
        return outcome(
            StatusCode::NOT_FOUND,
            serde_json::json!({"error":"hook_not_found"}),
            "not_found",
        );
    };
    // The relay's delivery id and receive time count only with its signed
    // proof; the URL can also be called directly (`RelayDeliveryProof`).
    let header = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
    let relay = crate::cloud_link::relay_delivery(
        &state.paths.secrets,
        mcp_oauth::McpHost::environment_id(&*state),
        header("x-t3-relay-delivery"),
        header("x-t3-relay-delivery-id"),
        header("x-t3-relay-received-at"),
        &hook_id,
    );
    let delivery_id = match &relay {
        Some((relayed, _)) => format!("delivery:relay:{relayed}"),
        None => format!("delivery:{}", uuid::Uuid::new_v4()),
    };
    let headers_json = headers
        .iter()
        .filter_map(|(name, value)| {
            Some((
                name.as_str().to_ascii_lowercase(),
                json!(value.to_str().ok()?.to_owned()),
            ))
        })
        .collect::<serde_json::Map<_, _>>();
    let content_type = headers_json
        .get("content-type")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned);
    let record_delivery = |outcome_name: &str, signature_verified: bool, error: Option<String>| {
        let state = state.clone();
        let delivery_id = delivery_id.clone();
        let hook_id = hook_id.clone();
        let method = method.clone();
        let query = query.clone();
        let headers_json = headers_json.clone();
        let content_type = content_type.clone();
        let outcome_name = outcome_name.to_owned();
        let delivery_key = delivery_id.clone();
        let delivery = json!({
            "id":delivery_id,
            "taskId":hook_id,
            "receivedAt":crate::auth_service::iso(crate::auth_service::now()),
            "method":method,
            "query":query,
            "headers":headers_json,
            "body":String::from_utf8_lossy(&body),
            "bodyBytes":body.len(),
            "bodyTruncated":false,
            "outcome":outcome_name,
            "signatureVerified":signature_verified,
            "pendingWindow":false,
            "missingFields":[],
            "error":error,
            "renderedPrompt":null,
            "contentType":content_type
        });
        async move {
            state
                .scheduled_webhook_deliveries
                .lock()
                .await
                .insert(delivery_key, delivery);
            let _ = state.persist_scheduled_webhook_deliveries().await;
        }
    };
    if task["enabled"] != true {
        record_delivery("disabled", false, None).await;
        return outcome(
            StatusCode::CONFLICT,
            serde_json::json!({"error":"hook_disabled"}),
            "disabled",
        );
    }
    if let Some(signature) = task["schedule"]["signature"].as_object() {
        let valid =
            webhook_signature_valid(signature, task["_webhookSecret"].as_str(), &headers, &body);
        if !valid {
            record_delivery("rejected_signature", false, None).await;
            return outcome(
                StatusCode::UNAUTHORIZED,
                serde_json::json!({"error":"invalid_signature"}),
                "rejected_signature",
            );
        }
    }
    if let (Some(max_age), Some(received)) = (
        task["schedule"]["maxDeliveryAgeMinutes"].as_i64(),
        relay
            .as_ref()
            .map(|(_, received_at)| received_at.as_str())
            .and_then(|value| {
                time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339)
                    .ok()
            }),
    ) {
        let age_ms = crate::auth_service::now()
            .saturating_sub((received.unix_timestamp_nanos() / 1_000_000) as i64);
        if age_ms > max_age.saturating_mul(60_000) {
            record_delivery("expired", task["schedule"]["signature"].is_object(), None).await;
            return outcome(
                StatusCode::GONE,
                serde_json::json!({"error":"delivery_too_old"}),
                "expired",
            );
        }
    }
    record_delivery("accepted", task["schedule"]["signature"].is_object(), None).await;
    let task_id = hook_id.clone();
    tokio::spawn(async move {
        crate::scheduled_tasks::run_webhook(state, &task_id).await;
    });
    outcome(
        StatusCode::ACCEPTED,
        serde_json::json!({"deliveryId":delivery_id}),
        "accepted",
    )
}

pub(crate) fn webhook_signature_valid(
    signature: &serde_json::Map<String, serde_json::Value>,
    secret: Option<&str>,
    headers: &HeaderMap,
    body: &[u8],
) -> bool {
    let Some(secret) = secret else { return false };
    let Some(header) = signature["header"].as_str() else {
        return false;
    };
    let Some(received) = headers.get(header).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let prefix = signature["prefix"].as_str().unwrap_or_default();
    let value = received.trim();
    if value.len() < prefix.len() {
        return false;
    }
    let Some(head) = value.get(..prefix.len()) else {
        return false;
    };
    if !head.eq_ignore_ascii_case(prefix) {
        return false;
    }
    let candidate = &value[prefix.len()..];
    let decoded = match signature["encoding"].as_str().unwrap_or("base64") {
        "hex" => hex::decode(candidate.to_ascii_lowercase()).ok(),
        _ => BASE64.decode(candidate).ok(),
    };
    let Some(decoded) = decoded else { return false };
    let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(secret.as_bytes()) else {
        return false;
    };
    mac.update(body);
    mac.verify_slice(&decoded).is_ok()
}

pub(crate) async fn contract_fallback(
    State(state): State<Arc<AppState>>,
    request: Request,
) -> Response {
    let method = request.method().as_str();
    let path = request.uri().path();
    if HTTP_CONTRACTS
        .iter()
        .any(|c| c.environment_auth && c.method == method && contracts::path_matches(c.path, path))
    {
        if let Err(reason) = access_http::authenticate(&state, request.headers()).await {
            return auth_error(request.headers(), reason);
        }
    }
    let (status, code, message) = if HTTP_CONTRACTS
        .iter()
        .any(|c| !c.relay && c.method == method && contracts::path_matches(c.path, path))
    {
        (
            StatusCode::NOT_IMPLEMENTED,
            "contract_not_implemented",
            "This contract endpoint is registered but its provider integration is unavailable.",
        )
    } else {
        return static_http::client(
            state.runtime_config.static_dir.as_deref(),
            request.method(),
            path,
        )
        .await;
    };
    let body = serde_json::json!({ "code": code, "message": message });
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .header("access-control-allow-origin", "*")
        .body(body.to_string().into())
        .expect("valid response")
}
async fn bounded_reads(
    State(state): State<Arc<AppState>>,
    request: Request,
    next: axum::middleware::Next,
) -> Response {
    let path = request.uri().path().to_owned();
    crate::projection_eviction::bounded_reads(&state.control, &path, next.run(request)).await
}

pub(crate) async fn require_session(
    State(state): State<Arc<AppState>>,
    request: Request,
    next: axum::middleware::Next,
) -> Response {
    use auth_service::permissions::{http_scopes, project_scopes};
    let session = match access_http::principal(&state, request.headers()) {
        Ok(session) => session,
        Err(e) => return auth_error(request.headers(), e),
    };
    for scope in http_scopes(request.uri().path(), request.method().as_str()) {
        if !session.has(scope) {
            return access_http::scope_error(request.headers(), scope);
        }
    }
    if request.uri().path() == "/api/projects/mutate" {
        let (parts, body) = request.into_parts();
        let bytes = match axum::body::to_bytes(body, 2 * 1024 * 1024).await {
            Ok(bytes) => bytes,
            Err(_) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
        };
        if let Ok(body) = serde_json::from_slice(&bytes) {
            if let Some(scope) = project_scopes(&body)
                .into_iter()
                .find(|scope| !session.has(scope))
            {
                return access_http::scope_error(&parts.headers, scope);
            }
        }
        return next
            .run(Request::from_parts(parts, axum::body::Body::from(bytes)))
            .await;
    }
    if request.uri().path().starts_with("/api/voice/cloud/")
        && request.uri().path().ends_with("/key")
    {
        let (parts, body) = request.into_parts();
        let bytes = match axum::body::to_bytes(body, 64 * 1024).await {
            Ok(bytes) => bytes,
            Err(_) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
        };
        if let Ok(body) = serde_json::from_slice::<Value>(&bytes) {
            if body
                .get("key")
                .is_some_and(crate::settings::secrets::reference)
                && !session.has("providers:manage")
            {
                return access_http::scope_error(&parts.headers, "providers:manage");
            }
        }
        return next
            .run(Request::from_parts(parts, axum::body::Body::from(bytes)))
            .await;
    }
    next.run(request).await
}

pub async fn authorize_upgrade(
    state: &AppState,
    headers: &HeaderMap,
    uri: &axum::http::Uri,
    audience: &str,
) -> Result<auth_service::Session, &'static str> {
    let ticket = url::form_urlencoded::parse(uri.query().unwrap_or("").as_bytes())
        .filter(|(key, _)| key == "wsTicket")
        .last()
        .map(|(_, value)| value);
    if let Some(ticket) = ticket.filter(|v| !v.trim().is_empty()) {
        access_http::authenticate_ticket(state, headers, uri, &ticket, audience)
    } else {
        access_http::principal(state, headers)
    }
}

pub(crate) async fn websocket(State(state): State<Arc<AppState>>, request: Request) -> Response {
    let query = url::form_urlencoded::parse(request.uri().query().unwrap_or("").as_bytes());
    let references = query
        .clone()
        .find(|(k, _)| k == "clientCapabilities")
        .is_some_and(|(_, v)| v.split(',').any(|c| c == "settingsSecretReferences"));
    // The reference server checks only that the parameter is present.
    let frame_parts = query
        .clone()
        .any(|(key, _)| key == rpc::SOCKET_FRAME_PARTS_QUERY_PARAM);
    let ack_window = rpc::parse_socket_ack_window(
        query
            .clone()
            .find(|(key, _)| key == rpc::SOCKET_ACK_WINDOW_QUERY_PARAM)
            .map(|(_, value)| value)
            .as_deref(),
    );
    let compatible = query
        .clone()
        .find(|(key, _)| key == "orchestrationProtocol")
        .is_some_and(|(_, value)| value == "2");
    if !compatible {
        let body = serde_json::json!({
            "code": "orchestration_protocol_incompatible",
            "message": "Update this client to one that supports orchestration protocol 2.",
            "orchestrationProtocolVersion": 2
        });
        return Response::builder()
            .status(StatusCode::UPGRADE_REQUIRED)
            .header("content-type", "application/json")
            .header("vary", "Accept-Encoding")
            .header("access-control-allow-origin", "*")
            .body(body.to_string().into())
            .expect("valid response");
    }
    let peer_ip = request
        .extensions()
        .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
        .map(|ci| ci.0.ip());
    let direct_file_attachments = direct_file_attachments_capability(peer_ip, request.headers());
    let auth = authorize_upgrade(&state, request.headers(), request.uri(), "rpc").await;
    let principal = match auth {
        Ok(s) => s,
        Err(reason) => return auth_error(request.headers(), reason),
    };
    match WebSocketUpgrade::from_request(request, &state).await {
        Ok(upgrade) => upgrade
            .on_upgrade(move |socket| {
                rpc::session(
                    state,
                    socket,
                    principal,
                    references,
                    frame_parts,
                    ack_window,
                    direct_file_attachments,
                )
            })
            .into_response(),
        Err(rejection) => rejection.into_response(),
    }
}

fn is_tailscale_ip(ip: std::net::IpAddr) -> bool {
    match ip.to_canonical() {
        std::net::IpAddr::V4(v4) => {
            let [a, b, _, _] = v4.octets();
            a == 100 && (b & 0xc0) == 64
        }
        std::net::IpAddr::V6(v6) => {
            let [a, b, c, ..] = v6.segments();
            a == 0xfd7a && b == 0x115c && c == 0xa1e0
        }
    }
}

fn parse_forwarded_for_ip(raw: &str) -> Option<std::net::IpAddr> {
    let trimmed = raw.trim().trim_matches('"');
    if let Some(rest) = trimmed.strip_prefix('[') {
        let bracketed = rest.split(']').next()?;
        return bracketed.parse::<std::net::IpAddr>().ok();
    }
    if let Ok(ip) = trimmed.parse::<std::net::IpAddr>() {
        return Some(ip);
    }
    trimmed
        .parse::<std::net::SocketAddr>()
        .ok()
        .map(|sa| sa.ip())
}

fn resolve_client_ip(
    peer: Option<std::net::IpAddr>,
    headers: &HeaderMap,
) -> Option<std::net::IpAddr> {
    let peer = peer?.to_canonical();
    if !peer.is_loopback() && !peer.is_unspecified() {
        return Some(peer);
    }
    // A loopback peer is a local reverse proxy (e.g. Tailscale Serve); trust only the last entry it appended,
    // including across duplicate header lines (RFC 9110 §5.3).
    if let Some(header) = headers.get_all("x-forwarded-for").iter().next_back() {
        if let Ok(xff) = header.to_str() {
            if let Some(last) = xff.split(',').next_back().map(str::trim) {
                if let Some(ip) = parse_forwarded_for_ip(last) {
                    return Some(ip.to_canonical());
                }
            }
        }
    }
    for header in headers.get_all("forwarded").iter().rev() {
        if let Ok(fwd) = header.to_str() {
            for element in fwd.rsplit(',') {
                for param in element.split(';') {
                    let trimmed = param.trim();
                    if trimmed.len() >= 4 && trimmed[..4].eq_ignore_ascii_case("for=") {
                        if let Some(ip) = parse_forwarded_for_ip(&trimmed[4..]) {
                            return Some(ip.to_canonical());
                        }
                    }
                }
            }
        }
    }
    Some(peer)
}

pub(crate) fn is_direct_route_request(peer: Option<std::net::IpAddr>, headers: &HeaderMap) -> bool {
    if headers.contains_key("cf-ray") {
        return false;
    }
    let Some(resolved) = resolve_client_ip(peer, headers) else {
        return false;
    };
    // A local proxy can be carrying public traffic. Only a Tailscale peer, including the
    // last hop reported by a loopback Tailscale Serve proxy, may use the larger limit then.
    if headers.contains_key("x-forwarded-for") || headers.contains_key("forwarded") {
        return is_tailscale_ip(resolved);
    }
    resolved.is_loopback()
        || is_tailscale_ip(resolved)
        || match resolved {
            std::net::IpAddr::V4(ip) => ip.is_private() || ip.is_link_local(),
            std::net::IpAddr::V6(ip) => ip.is_unique_local() || ip.is_unicast_link_local(),
        }
}

fn direct_file_attachments_capability(
    peer: Option<std::net::IpAddr>,
    headers: &HeaderMap,
) -> Option<serde_json::Value> {
    if !is_direct_route_request(peer, headers) {
        return None;
    }
    let tailscale_peer = peer.is_some_and(is_tailscale_ip)
        && !headers.contains_key("x-forwarded-for")
        && !headers.contains_key("forwarded");
    if tailscale_peer {
        Some(serde_json::json!({
            "maxUploadBytes": crate::asset_http::grants::MAX_DIRECT_FILE_BYTES,
            "tailscalePeer": true
        }))
    } else {
        Some(serde_json::json!({
            "maxUploadBytes": crate::asset_http::grants::MAX_DIRECT_FILE_BYTES
        }))
    }
}
pub async fn run_server(state: Arc<AppState>, listen: std::net::SocketAddr) -> anyhow::Result<()> {
    run_server_owned(state, listen, None).await
}

/// [`run_server`] for a process that holds the state directory's ownership
/// lock: the runtime record is published once listening and cleared on
/// SIGINT/SIGTERM.
pub async fn run_server_owned(
    state: Arc<AppState>,
    listen: std::net::SocketAddr,
    ownership: Option<server_runtime::ServerOwnership>,
) -> anyhow::Result<()> {
    let policy = &state.settings.policy;
    let client = if !listen.ip().is_loopback() {
        "remote"
    } else if state.auth.desktop() {
        "desktop"
    } else {
        "local-browser"
    };
    if !policy.allows_client(client) {
        let action = match client {
            "remote" => "remote clients",
            "desktop" => "the desktop app",
            _ => "browsers on this machine",
        };
        let refusal = policy.denial(action);
        if client == "remote" {
            anyhow::bail!(
                "{}, so the server cannot listen on {}.",
                refusal.trim_end_matches('.'),
                listen.ip()
            );
        }
        anyhow::bail!(refusal);
    }
    if !policy.allows_client("remote") && state.runtime_config.tailscale_serve == Some(true) {
        anyhow::bail!(
            "{}, so Tailscale Serve cannot be turned on.",
            policy.denial("remote clients").trim_end_matches('.')
        );
    }
    if state.runtime_config.private_hosts.is_some() {
        anyhow::ensure!(
            listen.ip().is_loopback(),
            "private listeners require a loopback primary"
        );
    }
    if !state.auth.desktop() && state.runtime_config.private_hosts.is_none() {
        policy.close_tailscale_routes(listen).await?;
    }
    let listener = tokio::net::TcpListener::bind(listen).await?;
    serve_bound(
        state,
        listener,
        ownership,
        server_runtime::shutdown_signal(),
    )
    .await
}

/// How long a graceful shutdown waits for open connections before the
/// process exits anyway.
const SHUTDOWN_GRACE: std::time::Duration = std::time::Duration::from_secs(5);

/// Serve on an already bound listener until `shutdown` resolves. When this
/// process owns the state directory, the runtime record is published with
/// the listener's real port (so port 0 records the chosen one) and is
/// cleared again, if still ours, when serving stops.
pub async fn serve_bound<F>(
    state: Arc<AppState>,
    listener: tokio::net::TcpListener,
    ownership: Option<server_runtime::ServerOwnership>,
    shutdown: F,
) -> anyhow::Result<()>
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    use futures_util::FutureExt;
    use std::future::IntoFuture;
    let bound = listener.local_addr()?;
    if state.auth.desktop() || state.runtime_config.private_hosts.is_some() {
        state.settings.policy.check_desktop_routes(bound).await?;
    }
    let mut listeners = vec![(listener, bound.ip())];
    if let Some(hosts) = &state.runtime_config.private_hosts {
        private::validate(bound.ip(), hosts)?;
        if !hosts.is_empty() && !state.settings.policy.allows_client("remote") {
            anyhow::bail!(state.settings.policy.denial("remote clients"));
        }
        for &host in hosts {
            let extra = tokio::net::TcpListener::bind((host, bound.port())).await?;
            listeners.push((extra, host.into()));
        }
    }
    info!(listen = %bound, "t3code server listening");
    // As the reference: an unspecified address is reached on loopback.
    let host = match bound.ip() {
        ip if ip.is_unspecified() => "127.0.0.1".to_owned(),
        std::net::IpAddr::V6(ip) => format!("[{ip}]"),
        ip => ip.to_string(),
    };
    let _ = state
        .mcp_endpoint
        .set(format!("http://{host}:{}/mcp", bound.port()));
    if let Some(owner) = &ownership {
        let record = server_runtime::RuntimeRecord::new(
            state.runtime_config.requested_host,
            bound.port(),
            Some(state.settings.policy.loaded()),
        );
        if let Err(error) = owner.publish(record) {
            tracing::warn!(
                path = %owner.state_path().display(),
                %error,
                "failed to persist server runtime state"
            );
        }
    }
    let sampler = tokio::spawn(crate::process_telemetry::Telemetry::run(Arc::downgrade(
        &state,
    )));
    #[cfg(target_os = "linux")]
    let _terminal_browser = crate::terminal_browser::listen(&state).ok();
    let cleanup = tokio::spawn(crate::storage_cleanup::automatic_runs(state.clone()));
    let live_backup = state
        .live_backup
        .clone()
        .map(|backup| tokio::spawn(backup.run()));
    let eviction = tokio::spawn(crate::projection_eviction::run(state.clone()));
    let pull_request_links = tokio::spawn(crate::pull_request_links::run(state.clone()));
    let scheduled_tasks = crate::scheduled_tasks::spawn(state.clone());
    let idle_compaction = tokio::spawn(crate::idle_compaction::run(state.clone()));
    let settlement = tokio::spawn(crate::settlement::run(state.clone()));
    let keep_awake = tokio::spawn(crate::keep_awake::run(state.clone()));
    let secret_sweep = tokio::spawn(crate::secret_requests::sweep_hourly(
        state.paths.secrets.clone(),
    ));
    let relay_watch = tokio::spawn(crate::mcp_gateway::relay::watch_settings(state.clone()));
    let (workflow_prune_stop, workflow_prune_stop_rx) = tokio::sync::watch::channel(false);
    let (workflow_prune_done, workflow_prune_done_rx) = oneshot::channel::<()>();
    let workflow_prune = tokio::spawn({
        let state = state.clone();
        async move {
            crate::workflows::prune_loop(state, workflow_prune_stop_rx).await;
            let _ = workflow_prune_done.send(());
        }
    });
    let workflow_watch = tokio::spawn(crate::workflows::watch_definitions(state.clone()));
    // T3 Connect: run the stored managed tunnel's relay client while this server listens.
    let policy = &state.settings.policy;
    let endpoint = crate::managed_endpoint::ManagedEndpointRuntime::open(
        crate::managed_endpoint::RuntimeOptions::for_paths(
            &state.paths,
            policy.allows_connect() && policy.allows_client("remote"),
        ),
    )
    .await;
    // `server.ts`'s cloud link fiber: register (or provision) the tunnel with T3 Connect,
    // serve recovery requests, and release a CLI-provisioned tunnel on shutdown.
    let cloud_link = policy.allows_connect().then(|| {
        let descriptor_state = state.clone();
        Arc::new(crate::cloud_link::CloudLink::new(
            endpoint.clone(),
            crate::cloud_link::CloudLinkOptions {
                environment_id: state.environment_id.clone(),
                public: crate::cloud_link::PublicConfig::from_env(),
                descriptor: Arc::new(move || {
                    let state = descriptor_state.clone();
                    Box::pin(async move {
                        crate::environment_http::descriptor(axum::extract::State(state))
                            .await
                            .0
                    })
                }),
                timings: crate::cloud_link::Timings::default(),
            },
        ))
    });
    let endpoint_startup = cloud_link.clone().map(|cloud_link| {
        let origin = crate::managed_endpoint::LocalOrigin::for_address(bound);
        tokio::spawn(async move {
            let recoveries = cloud_link.serve_recovery_requests(origin.clone());
            let startup = cloud_link.run_startup(&origin);
            tokio::join!(recoveries, startup);
        })
    });
    // Continue what the last restart cut off, now that clients can watch it,
    // then end the startup span as the reference does once its recovery has
    // queued every continuation.
    let started = std::time::SystemTime::now();
    let startup = state.clone();
    tokio::spawn(async move {
        startup.clone().continue_restarted_runs().await;
        crate::thread_handoff::spawn_background_recovery(startup.clone());
        // Title requests the other server (or this one) left unanswered.
        for effect in startup.pending_title_effects().await {
            tokio::spawn(crate::title_generation::execute(startup.clone(), effect));
        }
        let span = crate::startup_trace::startup_span(
            &startup.runtime_config.mode,
            &bound.ip().to_string(),
            bound.port(),
            started,
            std::time::SystemTime::now(),
            startup.startup_recovery,
        );
        if let Err(error) = crate::startup_trace::append(&startup.paths.logs, &span) {
            tracing::warn!(%error, "could not write the startup span to the server trace");
        }
    });
    // Check the provider CLIs once clients can load, as the reference does.
    tokio::spawn(crate::provider_status::run(state.clone()));
    // The SSH device hosts in settings, kept in step with them.
    let devices = state.local.clone();
    tokio::spawn(async move { devices.devices.watch_hosts(&devices.data_dir).await });
    // What a provider's CLI does on its own between turns opens a
    // continuation run of its thread.
    if let Some(wakes) = state.workspace.provider_wakes() {
        tokio::spawn(crate::provider_continuation::run(
            state.clone(),
            wakes,
            |task| {
                tokio::spawn(task);
            },
        ));
    }
    // What it reports while no turn runs is recorded as it arrives.
    if let Some(events) = state.workspace.provider_idle_events() {
        tokio::spawn(crate::provider_continuation::record_idle(
            state.clone(),
            events,
        ));
    }
    let (stopping_tx, stopping_rx) = oneshot::channel::<()>();
    let stopping_endpoint = endpoint.clone();
    let stopping_state = state.clone();
    let stopping_prune_stop = workflow_prune_stop.clone();
    // The last live backup starts with the shutdown, beside the wait for open connections,
    // so the two together stay inside a launcher's 10 s after SIGTERM. It waits for
    // the workflow prune sweep in flight first, so the backup includes that commit.
    let (final_backup_tx, final_backup_rx) = oneshot::channel::<tokio::task::JoinHandle<()>>();
    let shutdown = async move {
        shutdown.await;
        info!("shutting down t3code server");
        // Stop scheduling skipped-run prune batches. A sweep already running finishes
        // its open transaction; the connection grace below starts without waiting
        // for that drain.
        stopping_prune_stop.send_replace(true);
        stopping_state.stop_provider_runtime().await;
        if let Some(task) = live_backup {
            task.abort();
        }
        if let Some(backup) = stopping_state.live_backup.clone() {
            let _ = final_backup_tx.send(tokio::spawn(async move {
                let _ = workflow_prune_done_rx.await;
                backup
                    .final_run(crate::database_location::SHUTDOWN_BACKUP_LIMIT)
                    .await;
            }));
        }
        stopping_endpoint.begin_shutdown();
        let _ = stopping_tx.send(());
    }
    .boxed()
    .shared();
    let app = router(state.clone());
    let server = futures_util::future::try_join_all(listeners.into_iter().map(|(listener, ip)| {
        let app = if state.runtime_config.private_hosts.is_some() {
            private::restrict(app.clone(), ip)
        } else {
            app.clone()
        };
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .with_graceful_shutdown(shutdown.clone())
        .into_future()
    }));
    drop(shutdown);
    let grace = async move {
        match stopping_rx.await {
            Ok(()) => tokio::time::sleep(SHUTDOWN_GRACE).await,
            Err(_) => std::future::pending().await,
        }
    };
    let result = tokio::select! {
        result = server => result.map(|_| ()).map_err(anyhow::Error::from),
        () = grace => {
            tracing::warn!("open connections did not close within the shutdown grace period");
            Ok(())
        }
    };
    // Stop scheduling new prune batches (also set by the shutdown future) and join
    // the loop, which drains an active blocking sweep, before the last backup and
    // releasing ownership.
    workflow_prune_stop.send_replace(true);
    sampler.abort();
    cleanup.abort();
    eviction.abort();
    pull_request_links.abort();
    scheduled_tasks.abort();
    idle_compaction.abort();
    settlement.abort();
    keep_awake.abort();
    let _ = keep_awake.await;
    state.storage_cleanup.shutdown().await;
    // Stop what this server started on SSH device hosts, as the reference's host scopes do.
    state
        .local
        .devices
        .stop_ssh_hosts(&state.local.data_dir)
        .await;
    secret_sweep.abort();
    relay_watch.abort();
    let _ = workflow_prune.await;
    workflow_watch.abort();
    if let Some(startup) = endpoint_startup {
        startup.abort();
    }
    if let Some(cloud_link) = &cloud_link {
        endpoint.begin_shutdown();
        cloud_link.release_on_shutdown_logged().await;
    }
    endpoint.shutdown().await;
    if let Err(error) = state.flush_log().await {
        tracing::warn!(%error, "could not write the private store before stopping");
    }
    if let Ok(final_backup) = final_backup_rx.await {
        let _ = final_backup.await;
    }
    drop(ownership);
    result
}
pub fn default_data_dir() -> PathBuf {
    std::env::var_os("T3CODE_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| config::default_base_dir().join("userdata"))
}
pub fn default_provider_command() -> Vec<String> {
    std::env::var("T3_PROVIDER_COMMAND")
        .ok()
        .map(|s| s.split_whitespace().map(str::to_owned).collect())
        .unwrap_or_else(crate::turn::echo_command)
}
pub fn ensure_path(path: &str) -> anyhow::Result<()> {
    let p = FsPath::new(path);
    if !p.exists() {
        anyhow::bail!("working directory does not exist: {path}");
    }
    Ok(())
}

impl mcp_oauth::McpHost for AppState {
    fn environment_machine(self: &Arc<Self>) -> mcp_oauth::HostFuture<Value> {
        let state = self.clone();
        Box::pin(async move { state.host_resources.read(&state).await.machine() })
    }

    fn syncs_linked_pull_requests(&self) -> bool {
        true
    }
    fn oauth(&self) -> &mcp_oauth::OAuth {
        &self.oauth
    }
    fn environment_id(&self) -> &str {
        &self.environment_id
    }
    fn linked_environments_enabled(&self) -> bool {
        self.settings.policy.allows_linked_environments()
    }
    fn linked_environments_denial(&self) -> Option<String> {
        self.settings.policy.linked_environments_denial()
    }
    fn thread_groups_enabled(&self) -> bool {
        self.settings
            .internal()
            .is_ok_and(|settings| settings["threadGroupsEnabled"] == true)
    }
    fn control_state(&self) -> &crate::control_state::ControlState {
        &self.control
    }
    fn secrets_dir(&self) -> Option<std::path::PathBuf> {
        Some(self.paths.secrets.clone())
    }
    fn attachment_store(
        self: &Arc<Self>,
        operation: &'static str,
        input: serde_json::Value,
    ) -> mcp_oauth::HostFuture<Result<serde_json::Value, (&'static str, String)>> {
        let state = self.clone();
        Box::pin(async move {
            let unavailable = || {
                (
                    "orchestration_error",
                    "The operation could not be completed.".to_owned(),
                )
            };
            match operation {
                "prepare" => match crate::asset_http::upload_url_agent(&state, &input) {
                    crate::rpc_protocol::Reply::Success(result) => Ok(result),
                    // The input the upload's schema refuses, as its decoder words it.
                    crate::rpc_protocol::Reply::Failure(failure)
                        if failure["_tag"] == "Die" && failure["defect"].is_string() =>
                    {
                        Err((
                            "invalid_arguments",
                            failure["defect"].as_str().unwrap_or_default().to_owned(),
                        ))
                    }
                    _ => Err(unavailable()),
                },
                "discard" => {
                    let id = input["attachmentId"].as_str().unwrap_or_default();
                    crate::asset_http::delete_pending(&state, id).await;
                    Ok(serde_json::json!({}))
                }
                "claim" => {
                    let attachments = input["attachments"].as_array().cloned().unwrap_or_default();
                    crate::attachment_claims::claim(
                        &state.paths.attachments,
                        input["threadId"].as_str().unwrap_or_default(),
                        &attachments,
                    )
                    .map(|claimed| {
                        serde_json::json!({
                            "attachments": claimed.attachments,
                            "paths": claimed.paths.iter().map(|p| p.to_string_lossy()).collect::<Vec<_>>(),
                        })
                    })
                    .map_err(|message| ("orchestration_error", message))
                }
                "release" => {
                    let paths: Vec<std::path::PathBuf> = input["paths"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|p| p.as_str().map(std::path::PathBuf::from))
                        .collect();
                    crate::attachment_claims::release(&paths);
                    Ok(serde_json::json!({}))
                }
                _ => Err(unavailable()),
            }
        })
    }
    fn feedback_submit(
        self: &Arc<Self>,
        input: serde_json::Value,
        thread_id: Option<String>,
    ) -> mcp_oauth::HostFuture<Result<serde_json::Value, (&'static str, String)>> {
        let state = self.clone();
        Box::pin(async move {
            let caller = crate::feedback::Caller {
                source: "mcp",
                thread_id,
            };
            crate::feedback::submit(&state, &input, caller).await
        })
    }
    fn home_widget(
        self: &Arc<Self>,
        op: String,
        args: serde_json::Value,
        thread: Option<String>,
    ) -> mcp_oauth::HostFuture<Result<serde_json::Value, String>> {
        let state = self.clone();
        Box::pin(async move {
            state
                .widget_operation(&op, &args, thread.as_deref())
                .await
                .map_err(|e| e["message"].as_str().unwrap_or_default().to_owned())
        })
    }
    fn workflow_tool(
        self: &Arc<Self>,
        input: serde_json::Value,
        client_label: String,
    ) -> mcp_oauth::HostFuture<Result<serde_json::Value, (&'static str, String)>> {
        let state = self.clone();
        Box::pin(async move { crate::workflows::tool(&state, &input, &client_label).await })
    }
    fn scheduled_task_save(
        self: &Arc<Self>,
        input: serde_json::Value,
    ) -> mcp_oauth::HostFuture<Result<serde_json::Value, String>> {
        let state = self.clone();
        Box::pin(async move {
            match crate::rpc::scheduled_task_upsert(&state, &input).await {
                crate::rpc_protocol::Reply::Success(saved) => Ok(saved["task"].clone()),
                crate::rpc_protocol::Reply::Failure(failure) => Err(failure["error"]["message"]
                    .as_str()
                    .unwrap_or("Could not save schedule task.")
                    .to_owned()),
                _ => Err("Could not save schedule task.".to_owned()),
            }
        })
    }
    fn html_page(
        self: &Arc<Self>,
        operation: &'static str,
        input: serde_json::Value,
    ) -> mcp_oauth::HostFuture<Result<serde_json::Value, (&'static str, String)>> {
        let state = self.clone();
        Box::pin(async move {
            let paths = crate::html_render::Paths {
                state_dir: state.paths.state_dir.clone(),
                secrets: state.paths.secrets.clone(),
                attachments: state.paths.attachments.clone(),
            };
            let source = match input["path"].as_str() {
                Some(path) => crate::html_render::Source::Path(path.to_owned()),
                None => crate::html_render::Source::Html(
                    input["html"].as_str().unwrap_or_default().to_owned(),
                ),
            };
            let result = if operation == "publish" {
                crate::html_render::publish(
                    &paths,
                    source,
                    input["threadId"].as_str().unwrap_or_default(),
                    input["title"].as_str().unwrap_or_default(),
                    input["height"].as_f64().unwrap_or_default(),
                )
                .await
            } else {
                let viewer_theme = input["threadId"]
                    .as_str()
                    .and_then(|tid| state.preview_themes.current(tid));
                crate::html_render::preview(
                    &paths,
                    source,
                    input["width"].as_f64(),
                    input["appearance"].as_str(),
                    viewer_theme.as_ref(),
                )
                .await
            };
            result.map_err(|error| {
                let code = if error.invalid_page() {
                    "invalid_request"
                } else {
                    "orchestration_error"
                };
                (code, error.message())
            })
        })
    }
    fn prepares_worktrees(&self) -> bool {
        true
    }
    fn prepare_delegated_run(
        self: &Arc<Self>,
        command_id: String,
        thread_id: String,
        run_id: String,
    ) {
        let state = self.clone();
        crate::runtime::Runtime::spawn(
            &*self.runtime.clone(),
            Box::pin(async move {
                crate::delegated_worktree::prepare(state, &command_id, &thread_id, &run_id).await;
            }),
        );
    }
    fn check_worktree_base(
        self: &Arc<Self>,
        root: String,
        title: String,
        strategy: serde_json::Value,
    ) -> crate::mcp_oauth::HostFuture<Result<(), (String, String)>> {
        Box::pin(
            async move { crate::delegated_worktree::check_base(&root, &title, &strategy).await },
        )
    }
    fn default_worktree_base(self: &Arc<Self>, root: String) -> mcp_oauth::HostFuture<String> {
        Box::pin(async move { crate::delegated_worktree::default_base(&root).await })
    }
    fn checkout_branch(self: &Arc<Self>, root: String) -> mcp_oauth::HostFuture<Option<String>> {
        Box::pin(async move { crate::local_services::vcs::branch(&root).await })
    }
    fn apply_scratch_handoff(
        self: &Arc<Self>,
        thread_id: String,
        title: String,
        attachment_id: String,
    ) -> mcp_oauth::HostFuture<Result<tempfile::TempDir, String>> {
        let state = self.clone();
        Box::pin(async move {
            crate::thread_handoff::apply_scratch(&state, thread_id, title, attachment_id).await
        })
    }
    fn apply_handoff_bundle(
        self: &Arc<Self>,
        repo_root: String,
        handoff_id: String,
        bundle: serde_json::Value,
    ) -> mcp_oauth::HostFuture<mcp_oauth::HandoffBundleResult> {
        let state = self.clone();
        Box::pin(async move {
            crate::thread_handoff::apply_bundle(&state, &repo_root, &handoff_id, &bundle).await
        })
    }
    fn undo_handoff_bundle(
        self: &Arc<Self>,
        applied: mcp_oauth::AppliedHandoffBundle,
    ) -> mcp_oauth::HostFuture<()> {
        let state = self.clone();
        Box::pin(async move {
            crate::thread_handoff::undo_bundle(&state, applied).await;
        })
    }
    fn validate_project_worktree(
        self: &Arc<Self>,
        workspace_root: String,
        worktree_path: String,
    ) -> mcp_oauth::HostFuture<Result<String, String>> {
        Box::pin(async move {
            crate::thread_handoff::validate_project_worktree(&workspace_root, &worktree_path).await
        })
    }
    fn clone_repository(
        self: &Arc<Self>,
        input: serde_json::Value,
    ) -> mcp_oauth::HostFuture<Result<serde_json::Value, String>> {
        let settings = self.settings.clone();
        Box::pin(async move {
            // Agents' MCP calls have their own long budget, and an aborted
            // call stops git, so the clone runs without a deadline.
            crate::source_control_clone::clone_json(&settings, &input, None)
                .await
                .map_err(|refusal| match refusal {
                    crate::source_control_clone::CloneRefusal::Defect(defect) => defect,
                    crate::source_control_clone::CloneRefusal::Failure(error) => {
                        error["detail"].as_str().unwrap_or_default().to_owned()
                    }
                })
        })
    }
    fn peer_links_listed(
        self: &Arc<Self>,
    ) -> mcp_oauth::HostFuture<Result<Vec<serde_json::Value>, String>> {
        let state = self.clone();
        Box::pin(async move {
            state
                .peer_links
                .list()
                .await
                .map(|links| {
                    links
                        .into_iter()
                        .map(|(link, status)| {
                            let mut row = link.to_json();
                            row["status"] = serde_json::json!(status);
                            row
                        })
                        .collect()
                })
                .map_err(|error| error.message)
        })
    }
    fn unlink_peer(&self, environment_id: &str) -> Result<bool, String> {
        self.peer_links
            .unlink(environment_id)
            .map_err(|error| error.message)
    }
    fn unlink_peer_ending(
        self: &Arc<Self>,
        environment_id: &str,
    ) -> mcp_oauth::HostFuture<Result<(bool, bool), String>> {
        let state = self.clone();
        let environment_id = environment_id.to_owned();
        Box::pin(async move {
            state
                .peer_links
                .unlink_ending(&environment_id)
                .await
                .map_err(|error| error.message)
        })
    }
    fn peer_link(&self, environment_id: &str) -> Option<mcp_oauth::PeerLinkInfo> {
        let link = self.peer_links.get(environment_id).ok().flatten()?;
        Some(mcp_oauth::PeerLinkInfo {
            expired: link.expired(crate::platform::now_ms()),
            label: link.label,
            access: link.access,
        })
    }
    fn forward_tool(
        self: &Arc<Self>,
        environment_id: String,
        tool: String,
        arguments: serde_json::Value,
        headers: crate::mcp_oauth::PeerHeaders,
    ) -> Option<mcp_oauth::HostFuture<Result<serde_json::Value, (&'static str, String)>>> {
        let state = self.clone();
        Some(Box::pin(async move {
            state
                .peer_mcp
                .call(
                    &state.peer_links,
                    &environment_id,
                    &tool,
                    arguments,
                    &headers,
                )
                .await
        }))
    }
    fn project_row(&self, row: &serde_json::Value) -> serde_json::Value {
        crate::repository_identity::with_identity(row)
    }
    fn descriptor(&self) -> serde_json::Value {
        environment_http::descriptor_value(self)
    }
    fn runtime_mode_ceiling(&self) -> Option<&str> {
        self.settings.policy.summary()?["limits"]["maxRuntimeMode"].as_str()
    }
    fn settings(&self) -> serde_json::Value {
        self.settings.internal().unwrap_or_default()
    }
    fn providers(&self) -> serde_json::Value {
        let settings = mcp_oauth::McpHost::settings(self);
        crate::server_config::providers::list(self, &settings, &serde_json::Value::Null)
    }
    fn dispatch(
        self: &Arc<Self>,
        command: serde_json::Value,
    ) -> mcp_oauth::HostFuture<Result<u64, serde_json::Value>> {
        Box::pin(crate::dispatch_orchestration_command(self.clone(), command))
    }
    fn force_stop_thread(
        self: &Arc<Self>,
        thread_id: String,
        run_id: Option<String>,
    ) -> mcp_oauth::HostFuture<Result<serde_json::Value, crate::orchestration::ForceStopError>>
    {
        let state = self.clone();
        Box::pin(async move {
            crate::orchestration::force_stop_thread(&state, &thread_id, run_id.as_deref()).await
        })
    }
    fn run_scheduled_task_now(
        self: &Arc<Self>,
        task_id: String,
    ) -> mcp_oauth::HostFuture<Result<serde_json::Value, serde_json::Value>> {
        let state = self.clone();
        Box::pin(async move { crate::scheduled_tasks::run_now(state, &task_id).await })
    }
    fn cancel_delegated_task(
        self: &Arc<Self>,
        parent_thread_id: String,
        task_id: String,
        stop: serde_json::Value,
    ) -> mcp_oauth::HostFuture<Result<(), serde_json::Value>> {
        let state = self.clone();
        Box::pin(async move {
            crate::orchestration::cancel_task(state, &parent_thread_id, &task_id, stop).await
        })
    }
    fn scan_workspace(
        self: &Arc<Self>,
        cwd: String,
        ids: Vec<String>,
        fresh: bool,
    ) -> mcp_oauth::HostFuture<()> {
        let state = self.clone();
        Box::pin(async move {
            let mut ids = ids.into_iter();
            // A fresh scan invalidates sibling snapshots. Do it once before
            // running the remaining scans so they cannot clear one another.
            if fresh {
                if let Some(first) = ids.next() {
                    crate::provider_status::refresh_workspace_snapshot(&state, &first, &cwd, true)
                        .await;
                }
            }
            let scans = ids.map(|id| {
                let state = state.clone();
                let cwd = cwd.clone();
                async move {
                    crate::provider_status::refresh_workspace_snapshot(&state, &id, &cwd, false)
                        .await
                }
            });
            futures_util::future::join_all(scans).await;
        })
    }
    fn remote_task_settled(
        self: &Arc<Self>,
        parent_thread_id: String,
        task_id: String,
    ) -> mcp_oauth::HostFuture<()> {
        let state = self.clone();
        Box::pin(async move {
            crate::orchestration::after_remote_complete(state, &parent_thread_id, &task_id).await
        })
    }
    fn provider_dispatch(
        self: &Arc<Self>,
        method: String,
        params: serde_json::Value,
    ) -> mcp_oauth::HostFuture<Option<crate::provider_rpc::Reply>> {
        let state = self.clone();
        Box::pin(async move {
            if method == "pullRequests.generateReviewGuide" {
                return Some(
                    crate::pull_requests::review_guide::generate_request(&state, &params).await,
                );
            }
            if matches!(
                method.as_str(),
                "pullRequests.diff" | "pullRequests.linkStack"
            ) {
                let cli = state.issues.lock().await.gh.clone();
                return Some(
                    crate::pull_requests::read(
                        &state,
                        &cli,
                        &method["pullRequests.".len()..],
                        &params,
                    )
                    .await,
                );
            }
            if method == "issues.projectScopes" {
                return Some(crate::issues::project_scopes(&state).await);
            }
            crate::provider_rpc::dispatch(&state, &method, &params).await
        })
    }
    fn mutate_project(
        self: &Arc<Self>,
        command: serde_json::Value,
    ) -> mcp_oauth::HostFuture<Result<serde_json::Value, serde_json::Value>> {
        let state = self.clone();
        Box::pin(async move { crate::projects::mutate(&state, &command).await })
    }
    fn create_named_project(
        self: &Arc<Self>,
        name: String,
    ) -> mcp_oauth::HostFuture<Result<serde_json::Value, serde_json::Value>> {
        let state = self.clone();
        Box::pin(async move { crate::rpc::create_new_project(&state, &name).await })
    }
    fn sleep(&self, duration: std::time::Duration) -> crate::runtime::Wait {
        crate::runtime::Runtime::sleep(&*self.runtime, duration)
    }
    fn spawn(&self, task: crate::runtime::Task) {
        crate::runtime::Runtime::spawn(&*self.runtime, task)
    }
    fn project_mutation(
        self: &Arc<Self>,
        command: serde_json::Value,
    ) -> mcp_oauth::HostFuture<Result<serde_json::Value, crate::mcp_oauth::ProjectRefusal>> {
        let state = self.clone();
        Box::pin(async move {
            crate::projects::mutate_checked(&state, &command)
                .await
                .map_err(|(_, refusal)| refusal)
        })
    }
    fn is_scratch_project(self: &Arc<Self>, project_id: &str) -> mcp_oauth::HostFuture<bool> {
        let state = self.clone();
        let project_id = project_id.to_owned();
        Box::pin(async move {
            let root = state.paths.base_dir.join("scratch");
            crate::scratch::is_project(&*state.workspace, &root, &state, &project_id).await
        })
    }
    fn ensure_scratch_project(self: &Arc<Self>) -> mcp_oauth::HostFuture<Result<String, String>> {
        let state = self.clone();
        Box::pin(async move {
            crate::rpc::ensure_scratch_project(&state)
                .await
                .map_err(|error| {
                    error["message"]
                        .as_str()
                        .unwrap_or("Failed to create scratch project.")
                        .to_owned()
                })
        })
    }
    fn scratch_thread_folder(
        self: &Arc<Self>,
        thread_id: &str,
        text: &str,
    ) -> mcp_oauth::HostFuture<Result<Option<String>, String>> {
        let state = self.clone();
        let thread_id = thread_id.to_owned();
        let text = text.to_owned();
        Box::pin(async move {
            let root = state.paths.base_dir.join("scratch");
            crate::scratch::folder_for_thread(&*state.workspace, &root, &thread_id, &text)
                .await
                .map(Some)
        })
    }
    fn update_settings(
        self: &Arc<Self>,
        patch: serde_json::Value,
    ) -> mcp_oauth::HostFuture<Result<(), ()>> {
        let state = self.clone();
        Box::pin(async move {
            state
                .settings
                .update(&serde_json::json!({ "patch": patch }), false)
                .map(|_| ())
                .map_err(|_| ())
        })
    }
    fn mcp_tools_settings(&self) -> anyhow::Result<serde_json::Value> {
        self.settings.mcp_tools_settings()
    }
    fn check_mcp_server_writable(
        &self,
        project_id: Option<&str>,
        name: &str,
    ) -> Result<(), (&'static str, String)> {
        self.settings
            .check_mcp_server_writable(project_id, name)
            .map_err(|err| {
                let code = if err["operation"] == "write-managed-setting" {
                    "capability_denied"
                } else {
                    "orchestration_error"
                };
                let msg = err["cause"]["message"]
                    .as_str()
                    .unwrap_or("The operation could not be completed.")
                    .to_owned();
                (code, msg)
            })
    }
    fn save_mcp_server(
        self: &Arc<Self>,
        thread_id: Option<String>,
        project_id: Option<String>,
        name: String,
        config: Option<serde_json::Value>,
    ) -> mcp_oauth::HostFuture<Result<serde_json::Value, (&'static str, String)>> {
        let state = self.clone();
        Box::pin(async move {
            if let Some(pid) = project_id {
                let saved = state
                    .settings
                    .update_mcp_server(Some(&pid), &name, config.as_ref())
                    .map_err(|err| {
                        let code = if err["operation"] == "write-managed-setting" {
                            "capability_denied"
                        } else {
                            "orchestration_error"
                        };
                        let msg = err["cause"]["message"]
                            .as_str()
                            .unwrap_or("The operation could not be completed.")
                            .to_owned();
                        (code, msg)
                    })?;
                let after = config.as_ref().and_then(|entry| entry.get("transport"));
                state
                    .mcp_gateway
                    .announce_requested_sign_in(&state, thread_id.as_deref(), &name, after)
                    .await;
                Ok(saved)
            } else {
                state
                    .mcp_gateway
                    .save_server(&state, thread_id.as_deref(), &name, config.as_ref())
                    .await
            }
        })
    }
    fn theme_read(
        self: &Arc<Self>,
        theme_id: Option<String>,
    ) -> mcp_oauth::HostFuture<Result<mcp_oauth::ThemesRead, mcp_oauth::ThemeRefusal>> {
        let dir = self.paths.themes.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let (themes, theme) = crate::environment_theme::read(&dir, theme_id.as_deref())?;
                Ok((themes, theme, dir.to_string_lossy().into_owned()))
            })
            .await
            .unwrap_or(Err(mcp_oauth::ThemeRefusal::NotSelected))
        })
    }
    fn theme_apply(
        self: &Arc<Self>,
        theme_id: Option<String>,
        theme: Option<serde_json::Value>,
        appearance: Option<String>,
        layout: Option<serde_json::Value>,
    ) -> mcp_oauth::HostFuture<Result<(), mcp_oauth::ThemeRefusal>> {
        let state = self.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                crate::environment_theme::apply(
                    &state.paths.themes,
                    theme_id.as_deref(),
                    theme.as_ref(),
                    appearance.as_deref(),
                    layout.as_ref(),
                    |patch| {
                        state
                            .settings
                            .update(&serde_json::json!({ "patch": patch }), false)
                            .map(|_| ())
                            .map_err(|_| ())
                    },
                )
            })
            .await
            .unwrap_or(Err(mcp_oauth::ThemeRefusal::NotSelected))
        })
    }
    fn list_refs(
        self: &Arc<Self>,
        input: serde_json::Value,
    ) -> mcp_oauth::HostFuture<Result<serde_json::Value, ()>> {
        let state = self.clone();
        Box::pin(async move {
            // Storage cleanup removes a worktree but keeps its path on the thread.
            let mut input = input;
            let worktree = input["worktreePath"].as_str().map(std::path::PathBuf::from);
            let live = match &worktree {
                Some(path) => state.workspace.is_dir(path).await,
                None => false,
            };
            let cwd = if live {
                input["worktreePath"].clone()
            } else {
                input["workspaceRoot"].clone()
            };
            if let Some(object) = input.as_object_mut() {
                object.remove("worktreePath");
                object.remove("workspaceRoot");
                object.insert("cwd".into(), cwd);
            }
            match state.workspace.vcs("listRefs", &input, false).await {
                Some(Ok(refs)) => Ok(refs),
                _ => Err(()),
            }
        })
    }
    fn device_tool(
        self: &Arc<Self>,
        operation: &'static str,
        input: serde_json::Value,
    ) -> mcp_oauth::HostFuture<Result<serde_json::Value, serde_json::Value>> {
        let state = self.clone();
        Box::pin(async move {
            let mut input = input;
            // A Simlock lease accepts installs only from the directory that opened it.
            if operation == "open" {
                let root = state
                    .control
                    .store
                    .read()
                    .await
                    .thread_workspace_root(input["threadId"].as_str().unwrap_or_default());
                if let Some(root) = root {
                    input["workspaceRoot"] = serde_json::json!(root);
                }
            }
            state
                .local
                .devices
                .tool_call(operation, &input, &state.data_dir)
                .await
        })
    }
    fn workspace_call(
        self: &Arc<Self>,
        method: String,
        input: serde_json::Value,
    ) -> mcp_oauth::HostFuture<Result<serde_json::Value, serde_json::Value>> {
        let state = self.clone();
        Box::pin(async move {
            let settings = state.workspace_settings(&method).await;
            match crate::dispatch::mcp_workspace(&*state.workspace, &settings, &method, &input)
                .await
            {
                Some(result) => result,
                None => Err(serde_json::json!({
                    "_tag": "Unavailable",
                    "message": format!("Workspace operation is unavailable: {method}"),
                })),
            }
        })
    }
    fn search_threads(
        &self,
        query: String,
        limit: usize,
        project: Option<String>,
    ) -> mcp_oauth::HostFuture<Result<Vec<serde_json::Value>, ()>> {
        let dir = self.paths.database_dir.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                crate::thread_search::search_agent_threads(&dir, &query, limit, project.as_deref())
            })
            .await
            .map_err(|_| ())?
            .map_err(|_| ())
        })
    }
}

impl access_http::AuthHost for AppState {
    fn auth(&self) -> &auth_service::AuthService {
        &self.auth
    }
    fn pairing_refusal(&self) -> Option<String> {
        self.settings.policy.pairing_refusal()
    }
}

#[cfg(test)]
mod direct_route_tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr};

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.insert(
                axum::http::header::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                v.parse().unwrap(),
            );
        }
        h
    }

    #[test]
    fn large_uploads_need_a_direct_socket_or_tailnet_peer() {
        let empty = HeaderMap::new();
        for address in [
            "127.0.0.1",
            "::1",
            "10.1.2.3",
            "172.31.1.2",
            "192.168.1.2",
            "::ffff:192.168.1.2",
            "169.254.1.2",
            "fd12::1",
            "fe80::2",
        ] {
            let peer = Some(address.parse().unwrap());
            let capability = direct_file_attachments_capability(peer, &empty).unwrap();
            assert_eq!(
                capability["maxUploadBytes"],
                crate::asset_http::grants::MAX_DIRECT_FILE_BYTES,
                "{address}"
            );
            assert!(capability.get("tailscalePeer").is_none(), "{address}");
            for proxy in [
                headers(&[("cf-ray", "test")]),
                headers(&[("x-forwarded-for", "192.168.1.1")]),
                headers(&[("forwarded", "for=127.0.0.1")]),
                headers(&[("x-forwarded-for", "unknown")]),
            ] {
                assert!(!is_direct_route_request(peer, &proxy), "{address}");
            }
        }
        for address in ["100.64.1.2", "fd7a:115c:a1e0::1"] {
            let peer = Some(address.parse().unwrap());
            let capability = direct_file_attachments_capability(peer, &empty).unwrap();
            assert_eq!(capability["tailscalePeer"], true);
        }
        for address in ["203.0.113.12", "2001:db8::1", "172.32.0.1", "100.128.0.1"] {
            let peer = Some(address.parse().unwrap());
            assert!(direct_file_attachments_capability(peer, &empty).is_none());
            let spoofed = headers(&[("x-forwarded-for", "100.64.0.1")]);
            assert!(!is_direct_route_request(peer, &spoofed));
        }
        assert!(!is_direct_route_request(None, &empty));
    }

    #[test]
    fn xff_trusts_last_entry_and_forwarded_parses_ipv6_case_insensitively() {
        let loopback = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
        // Spoofed leading loopback + public proxy-appended IP is NOT direct.
        assert!(!is_direct_route_request(
            loopback,
            &headers(&[("x-forwarded-for", "127.0.0.1, 203.0.113.9")])
        ));
        // Public leading entry + Tailscale CGNAT proxy-appended IP IS direct.
        assert!(is_direct_route_request(
            loopback,
            &headers(&[("x-forwarded-for", "203.0.113.9, 100.64.0.1")])
        ));
        // A reverse proxy forwarding a loopback address cannot authorize a direct upload.
        assert!(!is_direct_route_request(
            loopback,
            &headers(&[("forwarded", "For=\"[::1]:443\"")])
        ));
        assert!(is_direct_route_request(
            loopback,
            &headers(&[("forwarded", "For=\"[fd7a:115c:a1e0::1]\"")])
        ));
        assert!(!is_direct_route_request(
            loopback,
            &headers(&[("forwarded", "For=\"[2001:db8::1]:443\"")])
        ));
        // CF-Ray always fails direct-route check.
        assert!(!is_direct_route_request(
            loopback,
            &headers(&[("cf-ray", "12345-SJC")])
        ));
        // Duplicate X-Forwarded-For header lines must trust the last appended header.
        let mut dup = HeaderMap::new();
        dup.append("x-forwarded-for", "127.0.0.1".parse().unwrap());
        dup.append("x-forwarded-for", "203.0.113.9".parse().unwrap());
        assert!(!is_direct_route_request(loopback, &dup));
    }
}

//! An agent's own MCP sign-in against the live session that reported the
//! server needs one: the reference's `McpSignIn` without the gateway's route
//! (`provider.mcpSignIn.start` / `.complete`, and the reconnect after T3 signs
//! a server in for its gateway).
//!
//! T3 never starts a session for a sign-in. `start` and `complete` reach the
//! Claude Code CLI or Codex app-server the thread already keeps running, bound
//! to its own native thread or session; the adapters without a native sign-in
//! (the ACP agents, Pi, OpenCode, Cursor, fx, Kiro, Muse) answer
//! [`SignInFailure::Unsupported`].
use crate::server::AppState;
use crate::workspace::provider::{CLAUDE_AGENT, CODEX};
use crate::workspace::{
    ProviderLiveResume, ProviderLiveSession, ProviderMcpSignIn, ProviderMcpSignInOutcome,
};
use std::sync::Arc;

/// Where the agent path of a sign-in started.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SignInStart {
    /// The page to approve the sign-in on.
    AuthorizationUrl(String),
    /// The server is already connected: nothing to approve.
    AlreadySignedIn,
}

/// Why the agent's sign-in did not happen.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SignInFailure {
    /// The agent session has ended: the thread has no live provider session,
    /// or its provider thread has no native session.
    /// (`The agent session has ended. Send a message, then sign in again.`)
    Ended,
    /// This agent can't sign MCP servers in from T3 Code: its driver signs
    /// none in natively, or no live agent process holds the session.
    Unsupported,
    /// The adapter or the provider refused. `detail` is a line for the user,
    /// never a callback URL, code or token (the reference's
    /// `ProviderMcpSignInError.detail`).
    Refused(String),
}

/// Begin signing `server` in for the agent session of `(thread_id,
/// provider_thread_id)` (`mcpSignIn.start`).
pub(crate) async fn start(
    state: &Arc<AppState>,
    thread_id: &str,
    provider_thread_id: &str,
    server: &str,
) -> Result<SignInStart, SignInFailure> {
    let thread_id = crate::settings::schema::trim(thread_id);
    let provider_thread_id = crate::settings::schema::trim(provider_thread_id);
    let server = crate::settings::schema::trim(server);
    let session = resolve(state, thread_id, provider_thread_id).await?;
    let action = ProviderMcpSignIn::Start {
        server: server.to_owned(),
    };
    match signed_in(state, session, action).await? {
        SignedIn::Approved(authorization_url) => match authorization_url {
            Some(url) => Ok(SignInStart::AuthorizationUrl(url)),
            None => Ok(SignInStart::AlreadySignedIn),
        },
        SignedIn::Done => Ok(SignInStart::AlreadySignedIn),
    }
}

/// Finish the sign-in with the address the browser was sent to
/// (`mcpSignIn.complete`).
pub(crate) async fn complete(
    state: &Arc<AppState>,
    thread_id: &str,
    provider_thread_id: &str,
    server: &str,
    callback_url: &str,
) -> Result<(), SignInFailure> {
    let thread_id = crate::settings::schema::trim(thread_id);
    let provider_thread_id = crate::settings::schema::trim(provider_thread_id);
    let server = crate::settings::schema::trim(server);
    let callback_url = crate::settings::schema::trim(callback_url);
    let session = resolve(state, thread_id, provider_thread_id).await?;
    let action = ProviderMcpSignIn::Complete {
        server: server.to_owned(),
        callback_url: callback_url.to_owned(),
    };
    signed_in(state, session, action).await.map(|_| ())
}

/// Connect `server` again in the agent's live session after T3 signed it in
/// for its gateway (`mcpSignIn.reconnect`).
///
/// `Ok(true)`: it reconnected in the live session. `Ok(false)`: this agent has
/// no reconnect (or no live session to reconnect in): reopen the session
/// instead. `Err`: the provider refused, with a line for the user.
pub(crate) async fn reconnect(
    state: &Arc<AppState>,
    thread_id: &str,
    provider_thread_id: &str,
    server: &str,
) -> Result<bool, SignInFailure> {
    let thread_id = crate::settings::schema::trim(thread_id);
    let provider_thread_id = crate::settings::schema::trim(provider_thread_id);
    let server = crate::settings::schema::trim(server);
    // The reference reopens the session rather than failing when the live one
    // can't be reached at all.
    let Ok(session) = resolve(state, thread_id, provider_thread_id).await else {
        return Ok(false);
    };
    let action = ProviderMcpSignIn::Reconnect {
        server: server.to_owned(),
    };
    match signed_in(state, session, action).await {
        Ok(_) => Ok(true),
        Err(SignInFailure::Refused(detail)) => Err(SignInFailure::Refused(detail)),
        Err(_) => Ok(false),
    }
}

/// What an agent path step that worked left: the page to approve the sign-in
/// on (`start`), or done.
enum SignedIn {
    Approved(Option<String>),
    Done,
}

/// One step against the workspace's live session, mapping its outcome onto the
/// sign-in's.
async fn signed_in(
    state: &Arc<AppState>,
    session: ProviderLiveSession,
    action: ProviderMcpSignIn,
) -> Result<SignedIn, SignInFailure> {
    match state.workspace.provider_mcp_sign_in(session, action).await {
        ProviderMcpSignInOutcome::AuthorizationUrl { authorization_url } => {
            Ok(SignedIn::Approved(authorization_url))
        }
        ProviderMcpSignInOutcome::Done => Ok(SignedIn::Done),
        // A fixture's live projection with no agent process behind it keeps
        // the unsupported answer rather than the ended one.
        ProviderMcpSignInOutcome::Unsupported | ProviderMcpSignInOutcome::NotLive => {
            Err(SignInFailure::Unsupported)
        }
        ProviderMcpSignInOutcome::Refused { detail } => Err(SignInFailure::Refused(detail)),
    }
}

/// The live provider session of `(thread_id, provider_thread_id)`, as the
/// store's projection reports it. Ended when the thread or its provider
/// session is gone, Unsupported when its driver signs no MCP servers in
/// natively.
pub(crate) async fn resolve(
    state: &Arc<AppState>,
    thread_id: &str,
    provider_thread_id: &str,
) -> Result<ProviderLiveSession, SignInFailure> {
    state.load_whole([thread_id.to_owned()]).await;
    let store = state.store.read().await;
    // The same answer the gateway RPCs give for a live session.
    if !crate::mcp_gateway::thread_session_is_live(&store, thread_id, provider_thread_id) {
        return Err(SignInFailure::Ended);
    }
    let Some(thread) = store
        .threads
        .get(thread_id)
        .filter(|thread| thread.stored_row()["deletedAt"].is_null())
    else {
        return Err(SignInFailure::Ended);
    };
    let projection = thread.projection();
    let Some(provider_thread) = projection["providerThreads"]
        .as_array()
        .and_then(|entries| {
            entries.iter().find(|entry| {
                entry["id"].as_str() == Some(provider_thread_id)
                    && entry["appThreadId"]
                        .as_str()
                        .is_none_or(|app| app == thread_id)
            })
        })
    else {
        return Err(SignInFailure::Ended);
    };
    let driver = provider_thread["driver"].as_str().unwrap_or_default();
    // Only Claude Code and Codex sign their MCP servers in themselves
    // (`mcpSignIn` in the reference's adapters).
    if !matches!(driver, CLAUDE_AGENT | CODEX) {
        return Err(SignInFailure::Unsupported);
    }
    let Some(native_thread) = provider_thread["nativeThreadRef"]["nativeId"]
        .as_str()
        .filter(|native| !native.is_empty())
    else {
        return Err(SignInFailure::Ended);
    };
    let instance_id = provider_thread["providerInstanceId"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    // Codex loads a thread it has unloaded again only with the thread's own
    // launch parameters (`thread/resume`, the reference's `withLoadedThread`),
    // which come from the same place the thread's turns do: the launch a real
    // turn gets (`launch_run`), with the materialized MCP route configuration
    // (the thread's effective user servers, their gateway routes and the
    // route's fingerprint), not a launch without them. Composing that launch
    // also issues or touches the thread's provider credential and prepares its
    // relay route, so it runs only when the thread's launch is this exact
    // session: same instance, driver and native thread. A stale instance or
    // another native thread is never launched here, and its credential and
    // route are left alone.
    let thread_row = thread.stored_row();
    let settings = if driver == CODEX {
        state.settings.internal().ok()
    } else {
        None
    };
    let launches_this_session = driver == CODEX
        && crate::provider_state::provider_instance_id(&thread_row) == instance_id.as_str()
        && thread.provider.resume_for(driver).as_deref() == Some(native_thread)
        && settings.as_ref().is_some_and(|settings| {
            crate::provider_state::instance_driver(settings, instance_id.as_str()) == CODEX
        });
    let resume = if launches_this_session {
        let tools = match state.settings.mcp_tools_settings() {
            Ok(tools) => Some(tools),
            Err(error) => {
                tracing::warn!(%error, "could not read MCP tools for a provider sign-in");
                None
            }
        };
        settings
            .and_then(|settings| {
                let holds = |name: &str, transport: &serde_json::Value| {
                    state.mcp_gateway.holds_token(name, transport)
                };
                crate::provider_state::thread_provider_turn_with_mcp(
                    &settings,
                    &crate::model_manifest::BUNDLED,
                    &store,
                    thread_id,
                    &state.oauth,
                    state.mcp_endpoint.get().map(String::as_str),
                    tools
                        .as_ref()
                        .map(|tools| crate::provider_state::ProviderMcpRoute {
                            tools,
                            holds_token: &holds,
                        }),
                )
                .ok()
                .flatten()
            })
            .map(|(provider, _)| provider)
            .filter(|provider| {
                provider.driver == CODEX
                    && provider.instance_id == instance_id
                    && provider.resume.as_deref() == Some(native_thread)
            })
            .map(|provider| Box::new(ProviderLiveResume { provider }))
    } else {
        None
    };
    Ok(ProviderLiveSession {
        driver: driver.to_owned(),
        instance_id,
        native_thread: native_thread.to_owned(),
        app_thread: provider_thread["appThreadId"]
            .as_str()
            .unwrap_or(thread_id)
            .to_owned(),
        resume,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// A server with a project and one thread of `instance`'s, no provider turn
    /// yet.
    async fn state_with_thread(instance: &str) -> (tempfile::TempDir, Arc<AppState>) {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(dir.path(), Vec::new()).await.unwrap();
        state.disable_provider_status_checks();
        state
            .commit(crate::store::Event::ProjectCreated(crate::store::Project {
                id: "proj-signin".into(),
                name: "SignIn".into(),
                path: dir.path().display().to_string(),
                created_at: 1,
            }))
            .await
            .unwrap();
        crate::dispatch_orchestration_command(
            state.clone(),
            json!({
                "type": "thread.create",
                "commandId": "cmd-create-signin",
                "threadId": "t-signin",
                "projectId": "proj-signin",
                "title": "SignIn Thread",
                "modelSelection": { "instanceId": instance, "model": "m-1" },
                "runtimeMode": "full-access",
                "interactionMode": "default",
                "branch": null,
                "worktreePath": null,
                "createdBy": "user",
                "creationSource": "web"
            }),
        )
        .await
        .unwrap();
        (dir, state)
    }

    fn run_record(id: uuid::Uuid, driver: &str) -> crate::store::Run {
        crate::store::Run {
            id,
            thread_id: "t-signin".into(),
            provider: "default".into(),
            status: "running".into(),
            started_at: 1,
            finished_at: None,
            error: None,
            user_message_id: None,
            queue_held: false,
            restart_cut: None,
            restart_continuation_of: None,
            requeued_at: None,
            background_work: vec![],
            continuation: None,
            resend_owed: false,
            resends: 0,
            wire_id: None,
            driver: Some(driver.into()),
            model_selection: None,
            output_schema: None,
            fresh_context: false,
            ordinal: None,
            cancelled_in_queue: false,
            steering_restarts: 0,
        }
    }

    async fn provider_thread_id(state: &Arc<AppState>) -> String {
        let store = state.store.read().await;
        let proj = store.threads.get("t-signin").unwrap().projection();
        proj["providerThreads"][0]["id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    /// A server whose store holds one thread of `driver` (`instanceId`'s) with
    /// a provider thread that ran a turn, its session live unless `live` is
    /// false, as `provider.mcpSignIn`'s RPCs see it. No agent process runs: a
    /// test\u{2019}s fixture.
    async fn fixture(
        driver: &str,
        instance: &str,
        live: bool,
    ) -> (tempfile::TempDir, Arc<AppState>, String) {
        fixture_session(driver, instance, "native-signin-1", live).await
    }

    async fn fixture_session(
        driver: &str,
        instance: &str,
        native: &str,
        live: bool,
    ) -> (tempfile::TempDir, Arc<AppState>, String) {
        let (dir, state) = state_with_thread(instance).await;
        let run_id = uuid::Uuid::new_v4();
        state
            .commit(crate::store::Event::RunStarted(run_record(run_id, driver)))
            .await
            .unwrap();
        state
            .commit(crate::store::Event::RunProvider {
                visible_text: None,
                run_id,
                thread_id: "t-signin".into(),
                event: crate::workspace::ProviderEvent::ProviderThread {
                    driver: driver.into(),
                    native_thread_id: native.into(),
                    resumed: false,
                    model: None,
                    opencode2: None,
                    native_title: None,
                    native_updated_at: None,
                    context_usage: None,
                    session_started: None,
                },
                position: None,
            })
            .await
            .unwrap();
        state
            .commit(crate::store::Event::RunFinished {
                run_id,
                thread_id: "t-signin".into(),
                status: "completed".into(),
                error: None,
            })
            .await
            .unwrap();
        if !live {
            state
                .commit(crate::store::Event::ProviderSessionDetached {
                    thread_id: "t-signin".into(),
                    run_ids: vec![],
                    reason: "test-stop".into(),
                    fresh: false,
                })
                .await
                .unwrap();
        }
        let provider_thread_id = provider_thread_id(&state).await;
        (dir, state, provider_thread_id)
    }

    fn received(log: &std::path::Path) -> Vec<serde_json::Value> {
        std::fs::read_to_string(log)
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect()
    }

    async fn wait_for_received(
        log: &std::path::Path,
        matches: impl Fn(&serde_json::Value) -> bool,
    ) {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        while tokio::time::Instant::now() < deadline {
            if received(log).iter().any(&matches) {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        panic!(
            "the fake CLI never read the message; received: {:#?}",
            received(log)
        );
    }

    fn write_linear_settings(state: &AppState, url: &str) {
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&json!({
                "mcpGatewayEnabled": true,
                "mcpServers": {
                    "linear": {
                        "enabled": true,
                        "transport": { "type": "http", "url": url, "headers": [] }
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();
    }

    #[tokio::test]
    async fn a_missing_or_detached_session_has_ended() {
        let (_dir, state, pt_id) = fixture(CODEX, "codex", true).await;
        assert_eq!(
            start(&state, "missing-thread", &pt_id, "linear").await,
            Err(SignInFailure::Ended)
        );
        assert_eq!(
            complete(
                &state,
                "missing-thread",
                &pt_id,
                "linear",
                "http://127.0.0.1:4321/cb?code=1&state=2"
            )
            .await,
            Err(SignInFailure::Ended)
        );
        assert_eq!(
            start(&state, "t-signin", "missing-provider-thread", "linear").await,
            Err(SignInFailure::Ended)
        );
        assert_eq!(
            reconnect(&state, "missing-thread", &pt_id, "linear").await,
            Ok(false)
        );

        let (_dir, stopped, pt_id) = fixture(CODEX, "codex", false).await;
        assert_eq!(
            start(&stopped, "t-signin", &pt_id, "linear").await,
            Err(SignInFailure::Ended)
        );
    }

    #[tokio::test]
    async fn a_live_session_without_an_agent_process_is_unsupported_not_ended() {
        let (_dir, state, pt_id) = fixture(CODEX, "codex", true).await;
        // A fixture's live projection with no app-server behind it keeps the
        // unsupported answer.
        assert_eq!(
            start(&state, "t-signin", &pt_id, "linear").await,
            Err(SignInFailure::Unsupported)
        );
        assert_eq!(
            complete(
                &state,
                "t-signin",
                &pt_id,
                "linear",
                "http://127.0.0.1:4321/cb?code=1&state=2"
            )
            .await,
            Err(SignInFailure::Unsupported)
        );
        assert_eq!(
            reconnect(&state, "t-signin", &pt_id, "linear").await,
            Ok(false)
        );
    }

    #[tokio::test]
    async fn an_agent_without_a_native_sign_in_is_unsupported() {
        // Pi signs none of its MCP servers in from T3 Code.
        let (_dir, state, pt_id) = fixture(crate::workspace::provider::PI, "pi", true).await;
        assert_eq!(
            start(&state, "t-signin", &pt_id, "linear").await,
            Err(SignInFailure::Unsupported)
        );
    }

    #[tokio::test]
    async fn codex_sign_in_resume_carries_the_launch_s_materialized_mcp_route_configuration() {
        use crate::workspace::provider::ProviderTurn;
        use crate::workspace::{ProviderEvent, TurnEvent, TurnSpec};

        let (dir, state) = state_with_thread(CODEX).await;
        let endpoint = "http://127.0.0.1:9999/mcp";
        let linear_url = "http://127.0.0.1:9/mcp";
        write_linear_settings(&state, linear_url);
        let _ = state.mcp_endpoint.set(endpoint.into());

        // A real fake Codex app-server runs a turn of this thread's instance,
        // then unloads the native thread it opened.
        let fixtures =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/providers");
        let log = dir.path().join("in.jsonl");
        let spec = TurnSpec {
            prompt: "Say hello".into(),
            cwd: dir.path().display().to_string(),
            env: vec![
                (
                    "FAKE_PROVIDER_SCENARIO".into(),
                    fixtures
                        .join("codex_sign_in_resume.json")
                        .display()
                        .to_string(),
                ),
                ("FAKE_PROVIDER_LOG".into(), log.display().to_string()),
            ],
            provider: Some(ProviderTurn {
                driver: CODEX.into(),
                instance_id: CODEX.into(),
                binary_path: fixtures.join("fake_cli.py").display().to_string(),
                app_thread_id: "t-signin".into(),
                ..ProviderTurn::default()
            }),
            ..TurnSpec::default()
        };
        let (_cancel, cancelled) = tokio::sync::oneshot::channel();
        let mut events = state.workspace.start_turn(spec, cancelled).await.unwrap();
        let mut native_thread = None;
        loop {
            let event = tokio::time::timeout(std::time::Duration::from_secs(120), events.recv())
                .await
                .expect("the fake turn reports")
                .expect("the fake turn still runs");
            match event {
                TurnEvent::Provider(ProviderEvent::ProviderThread {
                    native_thread_id, ..
                }) => native_thread = Some(native_thread_id),
                TurnEvent::Exited(exit) => {
                    assert!(exit.success, "{exit:?}");
                    break;
                }
                _ => {}
            }
        }
        let native = native_thread.expect("the turn names its native thread");

        // The thread the store reports ran that turn on `native`.
        let run_id = uuid::Uuid::new_v4();
        state
            .commit(crate::store::Event::RunStarted(run_record(run_id, CODEX)))
            .await
            .unwrap();
        state
            .commit(crate::store::Event::RunProvider {
                visible_text: None,
                run_id,
                thread_id: "t-signin".into(),
                event: ProviderEvent::ProviderThread {
                    driver: CODEX.into(),
                    native_thread_id: native.clone(),
                    resumed: false,
                    model: None,
                    opencode2: None,
                    native_title: None,
                    native_updated_at: None,
                    context_usage: None,
                    session_started: None,
                },
                position: None,
            })
            .await
            .unwrap();
        state
            .commit(crate::store::Event::RunFinished {
                run_id,
                thread_id: "t-signin".into(),
                status: "completed".into(),
                error: None,
            })
            .await
            .unwrap();
        let pt_id = provider_thread_id(&state).await;
        state.workspace.unload_provider_thread(CODEX, &native);
        wait_for_received(&log, |message| message["method"] == "thread/unsubscribe").await;

        // The agent's own sign-in loads the unloaded thread again with the
        // thread's real launch: the materialized user MCP server and T3's
        // server are both in the resume's config.
        let started = start(&state, "t-signin", &pt_id, "linear").await;
        assert_eq!(
            started,
            Ok(SignInStart::AuthorizationUrl(
                "https://auth.example/oauth/authorize?response_type=code&client_id=t3\
                 &redirect_uri=http%3A%2F%2F127.0.0.1%3A4321%2Fcallback&state=state-1"
                    .into()
            ))
        );
        let sent = received(&log);
        let resume = sent
            .iter()
            .find(|message| message["method"] == "thread/resume")
            .expect("the unloaded thread is loaded again");
        assert_eq!(resume["params"]["threadId"], json!(native));
        assert_eq!(resume["params"]["excludeTurns"], json!(true));
        assert!(resume["params"].get("cwd").is_none(), "{resume:#?}");
        assert!(resume["params"].get("model").is_none(), "{resume:#?}");
        assert_eq!(
            resume["params"]["config"]["mcp_servers.linear"]["url"],
            json!(linear_url)
        );
        assert_eq!(
            resume["params"]["config"]["mcp_servers.t3-code"]["url"],
            json!(endpoint)
        );
        assert_eq!(
            resume["params"]["config"]["shell_environment_policy.set.T3CODE_THREAD_ID"],
            json!("t-signin")
        );

        // The resolved session's launch is the one a real turn gets: the same
        // materialized servers and fingerprint, and the same credential the
        // resume carried (nothing was replaced).
        let session = resolve(&state, "t-signin", &pt_id).await.unwrap();
        let provider = session.resume.expect("the launch is the thread's").provider;
        let resumed_authorization = resume["params"]["config"]["mcp_servers.t3-code"]
            ["http_headers"]["Authorization"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_eq!(provider.instance_id, CODEX);
        assert_eq!(provider.resume.as_deref(), Some(native.as_str()));
        assert_eq!(
            provider.mcp.as_ref().map(|mcp| mcp.authorization.as_str()),
            Some(resumed_authorization.as_str())
        );
        assert!(provider
            .mcp_servers
            .iter()
            .any(|server| server.name == "linear"));
        assert!(!provider.mcp_fingerprint.is_empty());
        let launch = {
            let settings = state.settings.internal().unwrap();
            let tools = state.settings.mcp_tools_settings().unwrap();
            let holds = |name: &str, transport: &serde_json::Value| {
                state.mcp_gateway.holds_token(name, transport)
            };
            let store = state.store.read().await;
            crate::provider_state::thread_provider_turn_with_mcp(
                &settings,
                &crate::model_manifest::BUNDLED,
                &store,
                "t-signin",
                &state.oauth,
                Some(endpoint),
                Some(crate::provider_state::ProviderMcpRoute {
                    tools: &tools,
                    holds_token: &holds,
                }),
            )
            .unwrap()
            .expect("the thread prepares a launch")
            .0
        };
        assert_eq!(launch.mcp_servers, provider.mcp_servers);
        assert_eq!(launch.mcp_fingerprint, provider.mcp_fingerprint);
        assert_eq!(launch.mcp, provider.mcp);
        state.workspace.stop_providers().await;
    }

    #[tokio::test]
    async fn a_stale_instance_launch_builds_no_resume_and_leaves_credentials_and_routes_alone() {
        let (_dir, state, _pt_id) = fixture(CODEX, "codex", true).await;
        write_linear_settings(&state, "http://127.0.0.1:9/mcp");
        let _ = state.mcp_endpoint.set("http://127.0.0.1:9999/mcp".into());
        let stale_pt_id = {
            let mut store = state.store.write().await;
            let thread = store.threads.get_mut("t-signin").unwrap();
            let mut old = thread.provider.thread.take().unwrap();
            old.status = "idle";
            let first_run = old.first_run;
            thread.provider.other_threads.push(old);
            // The thread now runs on claudeAgent; the old Codex provider thread
            // is still the live session a sign-in can name.
            thread.provider.thread = Some(crate::provider_state::ThreadRecord {
                stored_id: None,
                driver: CLAUDE_AGENT.into(),
                first_run,
                created_at: 1,
                updated_at: 1,
                native_id: Some("session-claude-1".into()),
                status: "idle",
                conversation_head: None,
                background_tasks: Vec::new(),
                opencode2: None,
                native_title: None,
                attachment_budget: None,
                delivered_instructions: None,
                native_updated_at: None,
                context_usage: None,
            });
            thread.provider.native_thread = Some(crate::provider_state::NativeThread {
                driver: CLAUDE_AGENT.into(),
                id: "session-claude-1".into(),
            });
            // The session row the thread reports keeps the old Codex session
            // id, so that provider thread is live.
            thread.provider.prior_session_id =
                Some(format!("provider-session:provider-instance:{CODEX}:shared"));
            thread.row["modelSelection"] = json!({"instanceId": CLAUDE_AGENT, "model": "m-1"});
            thread.row["providerInstanceId"] = json!(CLAUDE_AGENT);
            thread.projection()["providerThreads"]
                .as_array()
                .unwrap()
                .iter()
                .find(|entry| entry["driver"] == json!(CODEX))
                .and_then(|entry| entry["id"].as_str())
                .unwrap()
                .to_owned()
        };
        let session = resolve(&state, "t-signin", &stale_pt_id).await.unwrap();
        assert_eq!(session.instance_id, CODEX);
        assert_eq!(session.native_thread, "native-signin-1");
        assert!(session.resume.is_none());
        // A launch for that stale session would have issued the thread's
        // current claudeAgent credential and prepared its route, replacing the
        // unrelated live session's credential and route.
        assert!(state
            .oauth
            .provider_scope_for("t-signin", CLAUDE_AGENT)
            .is_none());
        assert!(state.oauth.relay().threads_offering("linear").is_empty());
    }

    #[tokio::test]
    async fn a_launch_that_would_not_resume_the_session_has_no_resume_and_no_side_effects() {
        let (_dir, state, pt_id) = fixture(CODEX, "codex", true).await;
        write_linear_settings(&state, "http://127.0.0.1:9/mcp");
        let _ = state.mcp_endpoint.set("http://127.0.0.1:9999/mcp".into());
        {
            let mut store = state.store.write().await;
            store
                .threads
                .get_mut("t-signin")
                .unwrap()
                .provider
                .fresh_session = true;
        }
        let session = resolve(&state, "t-signin", &pt_id).await.unwrap();
        assert!(session.resume.is_none());
        assert!(state.oauth.provider_scope_for("t-signin", CODEX).is_none());
        assert!(state.oauth.relay().threads_offering("linear").is_empty());
    }
}

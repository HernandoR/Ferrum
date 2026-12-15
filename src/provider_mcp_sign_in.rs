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
async fn resolve(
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
    // Codex loads a thread it has unloaded again only with the thread's own
    // launch parameters (`thread/resume`, the reference's `withLoadedThread`),
    // which come from the same place the thread's turns do. Nothing is guessed
    // here: a launch that names another driver or another native thread is no
    // launch for this session.
    let resume = if driver == CODEX {
        state
            .settings
            .internal()
            .ok()
            .and_then(|settings| {
                crate::provider_state::thread_provider_turn(
                    &settings,
                    &crate::model_manifest::BUNDLED,
                    &store,
                    thread_id,
                    &state.oauth,
                    state.mcp_endpoint.get().map(String::as_str),
                )
                .ok()
                .flatten()
            })
            .map(|(provider, _)| provider)
            .filter(|provider| {
                provider.driver == CODEX && provider.resume.as_deref() == Some(native_thread)
            })
            .map(|provider| {
                Box::new(ProviderLiveResume {
                    cwd: thread.cwd.clone(),
                    provider,
                })
            })
    } else {
        None
    };
    Ok(ProviderLiveSession {
        driver: driver.to_owned(),
        instance_id: provider_thread["providerInstanceId"]
            .as_str()
            .unwrap_or_default()
            .to_owned(),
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

    /// A server whose store holds one thread of `driver` (`instanceId`'s) with
    /// a provider thread that ran a turn, its session live unless `live` is
    /// false, as `provider.mcpSignIn`'s RPCs see it. No agent process runs: a
    /// test\u{2019}s fixture.
    async fn fixture(
        driver: &str,
        instance: &str,
        live: bool,
    ) -> (tempfile::TempDir, Arc<AppState>, String) {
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
        let run_id = uuid::Uuid::new_v4();
        let run = crate::store::Run {
            id: run_id,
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
        };
        state
            .commit(crate::store::Event::RunStarted(run))
            .await
            .unwrap();
        state
            .commit(crate::store::Event::RunProvider {
                visible_text: None,
                run_id,
                thread_id: "t-signin".into(),
                event: crate::workspace::ProviderEvent::ProviderThread {
                    driver: driver.into(),
                    native_thread_id: "native-signin-1".into(),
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
        let provider_thread_id = {
            let store = state.store.read().await;
            let proj = store.threads.get("t-signin").unwrap().projection();
            proj["providerThreads"][0]["id"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        (dir, state, provider_thread_id)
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
}

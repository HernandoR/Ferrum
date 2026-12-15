//! Provider-native MCP sign-in on a live provider session: the reference's
//! `ProviderAdapterV2McpSignIn` for the two adapters that define one, Claude
//! Code and Codex. T3 never starts a session for a sign-in; it asks the CLI
//! the thread already keeps running, bound to the native thread or session the
//! notice named.
//!
//! Adapters without `mcpSignIn` (the ACP agents, Pi, OpenCode, Cursor, fx,
//! Kiro, Muse) answer [`ProviderMcpSignInOutcome::Unsupported`], as the
//! reference's server says their users see "This agent can't sign MCP servers
//! in from T3 Code."
use super::claude_sessions::{self, ControlError, SignInOwner};
use crate::workspace::provider::{CLAUDE_AGENT, CODEX};
use crate::workspace::{ProviderLiveSession, ProviderMcpSignIn, ProviderMcpSignInOutcome};
use serde_json::{json, Value};
use std::sync::Arc;

/// Run one step of a provider-native MCP sign-in on `processes`' live session.
pub(crate) async fn run(
    processes: &super::ProviderProcesses,
    session: &ProviderLiveSession,
    action: &ProviderMcpSignIn,
) -> ProviderMcpSignInOutcome {
    match session.driver.as_str() {
        CLAUDE_AGENT => claude(&processes.claude, session, action).await,
        CODEX => super::codex_server::mcp_sign_in(&processes.codex, session, action).await,
        _ => ProviderMcpSignInOutcome::Unsupported,
    }
}

/// Claude Code's `mcpSignIn`: control requests to the CLI the thread keeps
/// (`mcp_authenticate`, `mcp_status`, `mcp_oauth_callback_url`,
/// `mcp_reconnect`). Every detail is the reference's.
///
/// A sign-in a CLI began is completed only in that same CLI: one that replaced
/// it for the session (`Sessions::sign_in_owner`) never receives its callback
/// address, which belongs to the CLI that holds its state.
async fn claude(
    sessions: &Arc<claude_sessions::Sessions>,
    session: &ProviderLiveSession,
    action: &ProviderMcpSignIn,
) -> ProviderMcpSignInOutcome {
    let native = session.native_thread.as_str();
    let control = |request: Value| sessions.control(native, request);
    match action {
        ProviderMcpSignIn::Start { server } => {
            let failed = || ProviderMcpSignInOutcome::Refused {
                detail: format!("Claude couldn't start the sign-in to {server}."),
            };
            let reply = match control(json!({"subtype": "mcp_authenticate",
                "serverName": server}))
            .await
            {
                Ok(reply) => reply,
                Err(ControlError::NotLive) => return ProviderMcpSignInOutcome::NotLive,
                Err(ControlError::Failed) => return failed(),
            };
            // `requiresUserAction: true` with an `authUrl`: the page to approve
            // on, which this CLI holds the state for. Otherwise the server
            // needs none any more.
            let url = (reply["requiresUserAction"] == true)
                .then(|| reply["authUrl"].as_str().map(str::to_owned))
                .flatten();
            if url.is_some() {
                sessions.began_sign_in(native, server);
            } else {
                sessions.forget_sign_in(native, server);
            }
            ProviderMcpSignInOutcome::AuthorizationUrl {
                authorization_url: url,
            }
        }
        ProviderMcpSignIn::Complete {
            server,
            callback_url,
        } => {
            // A CLI that replaced the one this sign-in began in does not get
            // its callback address: it never started the flow.
            if matches!(
                sessions.sign_in_owner(native, server),
                SignInOwner::Replaced
            ) {
                sessions.forget_sign_in(native, server);
                return ProviderMcpSignInOutcome::Refused {
                    detail: format!("Start the sign-in to {server} again."),
                };
            }
            // A browser on this machine may already have finished it on
            // Claude's own page.
            match control(json!({"subtype": "mcp_status"})).await {
                Ok(statuses) => {
                    let connected =
                        statuses["mcpServers"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .any(|status| {
                                status["name"].as_str() == Some(server.as_str())
                                    && status["status"] == "connected"
                            });
                    if connected {
                        sessions.forget_sign_in(native, server);
                        return ProviderMcpSignInOutcome::Done;
                    }
                }
                Err(ControlError::NotLive) => return ProviderMcpSignInOutcome::NotLive,
                Err(ControlError::Failed) => {
                    return ProviderMcpSignInOutcome::Refused {
                        detail: format!("Claude couldn't finish the sign-in to {server}."),
                    }
                }
            }
            let pasted = match pasted_url(callback_url, "http:") {
                Ok(url) => url.to_string(),
                Err(()) => {
                    return ProviderMcpSignInOutcome::Refused {
                        detail: "That isn't an address. Paste the whole address from your browser."
                            .into(),
                    }
                }
            };
            if let Err(error) = control(json!({"subtype": "mcp_oauth_callback_url",
                "serverName": server, "callbackUrl": pasted}))
            .await
            {
                return match error {
                    ControlError::NotLive => ProviderMcpSignInOutcome::NotLive,
                    ControlError::Failed => ProviderMcpSignInOutcome::Refused {
                        detail: "Claude didn't accept that address. Paste the address your browser went to after you approved, or start again."
                            .into(),
                    },
                };
            }
            // The CLI reconnects after its own callback page, but not after a
            // pasted address.
            match control(json!({"subtype": "mcp_reconnect", "serverName": server})).await {
                Ok(_) => {
                    sessions.forget_sign_in(native, server);
                    ProviderMcpSignInOutcome::Done
                }
                Err(ControlError::NotLive) => ProviderMcpSignInOutcome::NotLive,
                Err(ControlError::Failed) => ProviderMcpSignInOutcome::Refused {
                    detail: reconnect_failed(server),
                },
            }
        }
        ProviderMcpSignIn::Reconnect { server } => {
            match control(json!({"subtype": "mcp_reconnect", "serverName": server})).await {
                Ok(_) => ProviderMcpSignInOutcome::Done,
                Err(ControlError::NotLive) => ProviderMcpSignInOutcome::NotLive,
                Err(ControlError::Failed) => ProviderMcpSignInOutcome::Refused {
                    detail: reconnect_failed(server),
                },
            }
        }
    }
}

/// What both adapters say when a reconnect after a sign-in did not happen.
pub(super) fn reconnect_failed(server: &str) -> String {
    format!("Signed in, but {server} didn't reconnect. Restart the agent session to use it.")
}

/// `pastedUrl` in the reference's `oauthCallback`: a URL copied from an
/// address bar, which can hide its `http://`. Err when it isn't one.
pub(super) fn pasted_url(value: &str, protocol: &str) -> Result<url::Url, ()> {
    let pasted = value.trim();
    let has_scheme = pasted.find("://").is_some_and(|at| {
        let scheme = &pasted[..at];
        scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
    });
    let url = if has_scheme {
        pasted.to_owned()
    } else {
        format!("{protocol}//{pasted}")
    };
    url::Url::parse(&url).map_err(|_| ())
}

/// `oauthCallbackUrl` in the reference's `oauthCallback`: the address an OAuth
/// sign-in sent the browser back to, as the user pasted it, when it answers
/// this sign-in: the redirect's own address, its one `state`, and one `code`
/// or one `error`. Err otherwise.
pub(super) fn oauth_callback_url(
    value: &str,
    redirect_uri: &str,
    state: &str,
) -> Result<url::Url, ()> {
    let expected = url::Url::parse(redirect_uri).map_err(|_| ())?;
    let callback = pasted_url(value, &format!("{}:", expected.scheme()))?;
    let named = |key: &str| -> Vec<String> {
        callback
            .query_pairs()
            .filter(|(name, _)| name == key)
            .map(|(_, value)| value.into_owned())
            .collect()
    };
    let states = named("state");
    let codes = named("code");
    let errors = named("error");
    let accepted = (codes.len() == 1 && !codes[0].is_empty() && errors.is_empty())
        || (errors.len() == 1 && !errors[0].is_empty() && codes.is_empty());
    // JavaScript's `URL.hash` is empty for a bare `#`.
    let hash = callback
        .fragment()
        .is_some_and(|fragment| !fragment.is_empty());
    if value.encode_utf16().count() > 16_384
        || callback.origin() != expected.origin()
        || callback.path() != expected.path()
        || !callback.username().is_empty()
        || callback.password().is_some()
        || hash
        || states.len() != 1
        || states[0] != state
        || !accepted
    {
        return Err(());
    }
    Ok(callback)
}

/// Whether Codex takes a sign-in at `host` (`LOOPBACK_HOSTNAMES`): the machine
/// Codex runs on may not be the browser's.
pub(super) fn is_loopback_host(host: Option<&str>) -> bool {
    matches!(host, Some("127.0.0.1" | "localhost" | "[::1]" | "::1"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pasted_address_may_hide_its_scheme() {
        assert_eq!(
            pasted_url("127.0.0.1:4321/cb?code=1", "http:")
                .unwrap()
                .as_str(),
            "http://127.0.0.1:4321/cb?code=1"
        );
        assert_eq!(
            pasted_url("http://127.0.0.1:4321/cb", "https:")
                .unwrap()
                .as_str(),
            "http://127.0.0.1:4321/cb"
        );
        assert!(pasted_url("", "http:").is_err());
        assert!(pasted_url("not an address", "http:").is_err());
    }

    #[test]
    fn an_oauth_callback_answers_its_own_sign_in_only() {
        let redirect = "http://127.0.0.1:4321/callback";
        let good = oauth_callback_url(
            "http://127.0.0.1:4321/callback?code=abc&state=xyz",
            redirect,
            "xyz",
        )
        .unwrap();
        assert_eq!(good.path(), "/callback");
        // Another address, another state, no code, a code and an error, a
        // fragment, a password: none of them answers this sign-in.
        for pasted in [
            "http://127.0.0.1:4322/callback?code=abc&state=xyz",
            "http://localhost:4321/callback?code=abc&state=xyz",
            "http://127.0.0.1:4321/other?code=abc&state=xyz",
            "http://127.0.0.1:4321/callback?code=abc&state=other",
            "http://127.0.0.1:4321/callback?code=abc&state=xyz&state=xyz",
            "http://127.0.0.1:4321/callback?state=xyz",
            "http://127.0.0.1:4321/callback?code=&state=xyz",
            "http://127.0.0.1:4321/callback?code=abc&error=denied&state=xyz",
            "http://127.0.0.1:4321/callback?code=abc&state=xyz#frag",
            "http://user:pw@127.0.0.1:4321/callback?code=abc&state=xyz",
            "not an address",
        ] {
            assert!(
                oauth_callback_url(pasted, redirect, "xyz").is_err(),
                "{pasted} should not answer the sign-in"
            );
        }
        // An OAuth error answers it too.
        assert!(oauth_callback_url(
            "http://127.0.0.1:4321/callback?error=access_denied&state=xyz",
            redirect,
            "xyz"
        )
        .is_ok());
    }

    #[test]
    fn a_sign_in_is_only_delivered_to_a_loopback_address() {
        assert!(is_loopback_host(Some("127.0.0.1")));
        assert!(is_loopback_host(Some("localhost")));
        assert!(is_loopback_host(Some("[::1]")));
        assert!(!is_loopback_host(Some("10.0.0.5")));
        assert!(!is_loopback_host(None));
    }

    #[tokio::test]
    async fn a_sign_in_is_delivered_to_the_address_codex_listens_on() {
        // A listener answering as Codex's callback page does.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            use tokio::io::AsyncWriteExt;
            if let Ok((mut stream, _)) = listener.accept().await {
                let _ = stream
                    .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                    .await;
            }
            // The listener closes once a browser reached it.
        });
        let url = url::Url::parse(&format!("http://{addr}/callback?code=abc&state=s")).unwrap();
        assert!(super::super::codex_server::deliver_callback(&url).await);
        // No listener: the sign-in was not delivered.
        let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_addr = closed.local_addr().unwrap();
        drop(closed);
        let url = url::Url::parse(&format!("http://{closed_addr}/callback")).unwrap();
        assert!(!super::super::codex_server::deliver_callback(&url).await);
    }
}

//! Codex sign-in for an instance that uses the person's own Codex CLI login,
//! as the reference's `makeCodexCliAuth`
//! (`apps/server/src/provider/CodexCliAuth.ts`): each flow starts its own
//! short-lived `codex app-server` and drives `account/login/*`, so the CLI
//! keeps owning `auth.json`.
use super::flow::{Authenticator, Callback, Context, SetupError};
use super::OnChanged;
use crate::provider_status::codex::{sign_in_session, Session, SessionError};
use crate::provider_status::ProcessEnv;
use futures_util::future::BoxFuture;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

const LOGOUT_TIMEOUT: Duration = Duration::from_secs(30);
const CANCEL_TIMEOUT: Duration = Duration::from_secs(5);
/// Codex's text when the OpenAI auth server refuses device-code sign-in for
/// this account or server.
const DEVICE_CODE_DISABLED: &str =
    r"(?i)device code login is not enabled|device code request failed with status 40[34]";
const DEVICE_CODE_DISABLED_DETAIL: &str = "ChatGPT refused device code sign-in. Turn on device code sign-in for Codex in ChatGPT security settings, or use an API key.";

/// `METHODS`.
pub(crate) fn methods() -> Value {
    json!([
        {"id":"chatgpt","name":"ChatGPT account","description":null,"type":"agent"},
        {"id":"apiKey","name":"API key","description":null,"type":"credentials"},
    ])
}

#[derive(Clone)]
pub(crate) struct CodexAuth {
    pub(super) profiles: super::profiles::Profiles,
    pub config: Value,
    pub environment: ProcessEnv,
    /// Runs after Codex confirms a sign-in or sign-out.
    pub on_changed: OnChanged,
}

impl Authenticator for CodexAuth {
    fn authenticate(
        &self,
        method_id: String,
        context: Context,
    ) -> BoxFuture<'static, Result<(), SetupError>> {
        let this = self.clone();
        Box::pin(async move {
            let (session, notifications) = this.open("start").await?;
            let mut client = Client {
                session: Some(session),
                pending_login: None,
                context: context.clone(),
            };
            let result = if method_id == "apiKey" {
                this.sign_in_with_api_key(&mut client, &context).await
            } else {
                this.sign_in_with_chatgpt(&mut client, notifications, &context, &method_id)
                    .await
            };
            client.close().await;
            result
        })
    }

    fn logout(&self) -> BoxFuture<'static, Result<String, SetupError>> {
        let this = self.clone();
        Box::pin(async move {
            let deadline = tokio::time::Instant::now() + LOGOUT_TIMEOUT;
            let timed_out =
                || SetupError::new("logout", "Codex did not finish signing out in time.");
            let (mut session, _notifications) =
                match tokio::time::timeout_at(deadline, this.open("logout")).await {
                    Err(_) => return Err(timed_out()),
                    Ok(opened) => opened?,
                };
            let result =
                tokio::time::timeout_at(deadline, session.request("account/logout", Value::Null))
                    .await;
            // The scope closes with the server stopped, whatever the request did.
            session.terminate().await;
            match result {
                Err(_) => return Err(timed_out()),
                Ok(Err(_)) => {
                    return Err(SetupError::new(
                        "logout",
                        "Codex could not sign out. Try again.",
                    ))
                }
                Ok(Ok(_)) => {}
            }
            (this.on_changed)().await;
            Ok("Signed out of Codex.".to_owned())
        })
    }
}

/// The flow's `codex app-server`, stopped however the sign-in ends, as the
/// reference's scope: a ChatGPT login still pending is first cancelled with
/// `account/login/cancel` (5 s, its failure ignored), then the server stops.
/// Dropped with the sign-in (cancel, expiry, logout), it does this through
/// [`Context::defer`], so the flow waits for it.
struct Client {
    session: Option<Session>,
    /// The `loginId` of a started ChatGPT login not yet completed.
    pending_login: Option<Value>,
    context: Context,
}

impl Client {
    fn session(&mut self) -> &mut Session {
        self.session.as_mut().expect("open until closed")
    }

    async fn close(mut self) {
        if let Some(session) = self.session.take() {
            close(session, self.pending_login.take()).await;
        }
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        if let Some(session) = self.session.take() {
            self.context
                .defer(close(session, self.pending_login.take()));
        }
    }
}

async fn close(mut session: Session, pending_login: Option<Value>) {
    if let Some(login_id) = pending_login {
        let cancel = session.request("account/login/cancel", json!({"loginId": login_id}));
        let _ = tokio::time::timeout(CANCEL_TIMEOUT, cancel).await;
    }
    session.terminate().await;
}

fn login_failure(message: Option<&str>) -> SetupError {
    let disabled = regex::Regex::new(DEVICE_CODE_DISABLED).expect("valid pattern");
    if message.is_some_and(|message| disabled.is_match(message)) {
        SetupError::new("start", DEVICE_CODE_DISABLED_DETAIL)
    } else {
        SetupError::new(
            "start",
            "Codex could not finish ChatGPT sign-in. Start again.",
        )
    }
}

fn stopped() -> SetupError {
    SetupError::new(
        "start",
        "Codex stopped before sign-in finished. Start again.",
    )
}

fn is_sign_in_url(url: &str) -> bool {
    url.get(..8)
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("https://"))
        || url
            .get(..7)
            .is_some_and(|scheme| scheme.eq_ignore_ascii_case("http://"))
}

impl CodexAuth {
    async fn open(
        &self,
        operation: &'static str,
    ) -> Result<(Session, mpsc::UnboundedReceiver<Value>), SetupError> {
        let (tx, rx) = mpsc::unbounded_channel();
        match sign_in_session(&self.config, &self.environment, tx).await {
            Ok(session) => Ok((session, rx)),
            Err(SessionError::Spawn) => Err(SetupError::new(
                operation,
                "Codex is not installed. Install Codex, then sign in.",
            )),
            Err(_) => Err(SetupError::new(
                operation,
                "Could not start Codex. Try again.",
            )),
        }
    }

    async fn confirm(
        &self,
        client: &mut Client,
        context: &Context,
        expected: Option<&str>,
    ) -> Result<(), SetupError> {
        context.verifying();
        let read = client
            .session()
            .request("account/read", json!({"refreshToken": false}))
            .await
            .map_err(|_| {
                SetupError::new("verify", "Codex could not confirm the sign-in. Try again.")
            })?;
        if read["account"].is_null() || (expected.is_some() && read["account"]["type"] != "chatgpt")
        {
            return Err(SetupError::new(
                "verify",
                "Codex did not report a signed-in account. Start again.",
            ));
        }
        if read["account"]["type"] == "chatgpt" {
            let email = read["account"]["email"].as_str().unwrap_or_default().trim();
            if expected.is_some_and(|e| !e.eq_ignore_ascii_case(email)) {
                let _ = client
                    .session()
                    .request("account/logout", Value::Null)
                    .await;
                (self.on_changed)().await;
                return Err(SetupError::new(
                    "verify",
                    "Sign in with the selected ChatGPT account or choose a different account.",
                ));
            }
            let remember = self.config["setupMode"] == "managed"
                || context.callback_mode.as_deref() == Some("handoff");
            if remember && !email.is_empty() && self.profiles.remember(email).is_ok() {
                context.methods(self.profiles.methods());
            }
        }
        (self.on_changed)().await;
        Ok(())
    }

    async fn sign_in_with_chatgpt(
        &self,
        client: &mut Client,
        mut notifications: mpsc::UnboundedReceiver<Value>,
        context: &Context,
        method: &str,
    ) -> Result<(), SetupError> {
        let selected = self.profiles.selected(method)?;
        let relay = context.callback_mode.as_deref() == Some("handoff");
        let params = if relay || context.callback_mode.as_deref() == Some("server") {
            json!({"type": "chatgpt"})
        } else {
            json!({"type": "chatgptDeviceCode"})
        };
        let started = client
            .session()
            .request("account/login/start", params)
            .await
            .map_err(|error| match error {
                SessionError::Request { message, .. } => login_failure(Some(&message)),
                _ => login_failure(None),
            })?;
        let kind = started["type"].as_str().unwrap_or("");
        if (relay && kind != "chatgpt") || !matches!(kind, "chatgpt" | "chatgptDeviceCode") {
            return Err(SetupError::new(
                "start",
                "Codex returned an unexpected sign-in response.",
            ));
        }
        let login_id = started["loginId"].clone();
        client.pending_login = Some(login_id.clone());
        let session = client.session();
        let completed = async {
            let url = if kind == "chatgpt" {
                started["authUrl"].as_str()
            } else {
                started["verificationUrl"].as_str()
            }
            .unwrap_or("");
            if !is_sign_in_url(url) {
                return Err(SetupError::new(
                    "start",
                    "Codex returned an invalid sign-in link.",
                ));
            }
            if kind == "chatgpt" {
                let mut url=url::Url::parse(url).map_err(|_|login_failure(None))?;
                if let Some(email)=&selected{
                    url.query_pairs_mut().append_pair("login_hint",email);
                }
                let url=url.as_str();
                let callback=relay.then(||super::handoff::forward(url)).transpose()?;
                context.set_interaction(
                    json!({"type":"browser","id":"browser","url":url,"requiresConsent":false,"acceptsCallback":relay}),
                    None,
                    callback,
                );
            } else {
                let user_code = started["userCode"].as_str().unwrap_or("").trim();
                if user_code.is_empty() || user_code.len() > 256 {
                    return Err(SetupError::new(
                        "start",
                        "Codex returned an invalid device code.",
                    ));
                }
                context.set_interaction(
                    json!({"type":"deviceCode","id":"deviceCode","url":url,"userCode":user_code}),
                    None,
                    None,
                );
            }
            let completion = async {
                while let Some(message) = notifications.recv().await {
                    if message["method"] == "account/login/completed"
                        && message["params"]["loginId"] == login_id
                    {
                        return message["params"].clone();
                    }
                }
                std::future::pending().await
            };
            tokio::select! {
                completed = completion => Ok(completed),
                () = session.closed() => Err(stopped()),
            }
        }
        .await?;
        client.pending_login = None;
        if completed["success"] != true {
            return Err(login_failure(completed["error"].as_str()));
        }
        self.confirm(client, context, selected.as_deref()).await
    }

    async fn sign_in_with_api_key(
        &self,
        client: &mut Client,
        context: &Context,
    ) -> Result<(), SetupError> {
        let (submit, mut submitted) = mpsc::channel::<String>(1);
        let respond: Callback = Arc::new(move |response: Value| {
            let submit = submit.clone();
            Box::pin(async move {
                if response["type"] != "credentials" {
                    return Ok(());
                }
                let api_key = response["values"]["apiKey"].as_str().unwrap_or("").trim();
                if api_key.is_empty() {
                    return Err(SetupError::new("respond", "Enter an OpenAI API key."));
                }
                let _ = submit.try_send(api_key.to_owned());
                Ok(())
            })
        });
        context.set_interaction(
            json!({"type":"credentials","id":"apiKey","fields":[{"name":"apiKey","label":"OpenAI API key","secret":true}]}),
            Some(respond),
            None,
        );
        let api_key = tokio::select! {
            api_key = submitted.recv() => match api_key {
                Some(api_key) => api_key,
                None => return Err(stopped()),
            },
            () = client.session().closed() => return Err(stopped()),
        };
        // The key is in the request, so no Codex error is kept on this failure.
        client
            .session()
            .request(
                "account/login/start",
                json!({"type": "apiKey", "apiKey": api_key}),
            )
            .await
            .map_err(|_| SetupError::new("start", "Codex did not accept the API key."))?;
        self.confirm(client, context, None).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn device_code_refusals_get_their_own_advice() {
        for message in [
            "Device code login is not enabled for this workspace",
            "device code request failed with status 404",
            "Device code request failed with status 403 Forbidden",
        ] {
            assert_eq!(
                login_failure(Some(message)).detail,
                DEVICE_CODE_DISABLED_DETAIL
            );
        }
        for message in [Some("device code request failed with status 500"), None] {
            assert_eq!(
                login_failure(message).detail,
                "Codex could not finish ChatGPT sign-in. Start again."
            );
        }
    }

    #[test]
    fn sign_in_links_are_http_or_https() {
        assert!(is_sign_in_url("https://auth.openai.com/codex/device"));
        assert!(is_sign_in_url("HTTP://localhost:1455/auth"));
        assert!(!is_sign_in_url("javascript:alert(1)"));
        assert!(!is_sign_in_url("ftp://x"));
    }
}

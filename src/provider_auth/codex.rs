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
            let (mut session, notifications) = this.open("start").await?;
            let result = if method_id == "apiKey" {
                this.sign_in_with_api_key(&mut session, &context).await
            } else {
                this.sign_in_with_chatgpt(&mut session, notifications, &context)
                    .await
            };
            session.stop().await;
            result
        })
    }

    fn logout(&self) -> BoxFuture<'static, Result<String, SetupError>> {
        let this = self.clone();
        Box::pin(async move {
            let run = async {
                let (mut session, _notifications) = this.open("logout").await?;
                let result = session.request("account/logout", Value::Null).await;
                session.stop().await;
                result
                    .map(drop)
                    .map_err(|_| SetupError::new("logout", "Codex could not sign out. Try again."))
            };
            match tokio::time::timeout(LOGOUT_TIMEOUT, run).await {
                Err(_) => Err(SetupError::new(
                    "logout",
                    "Codex did not finish signing out in time.",
                )),
                Ok(Err(error)) => Err(error),
                Ok(Ok(())) => {
                    (this.on_changed)().await;
                    Ok("Signed out of Codex.".to_owned())
                }
            }
        })
    }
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

    async fn confirm(&self, session: &mut Session, context: &Context) -> Result<(), SetupError> {
        context.verifying();
        let read = session
            .request("account/read", json!({"refreshToken": false}))
            .await
            .map_err(|_| {
                SetupError::new("verify", "Codex could not confirm the sign-in. Try again.")
            })?;
        if read["account"].is_null() {
            return Err(SetupError::new(
                "verify",
                "Codex did not report a signed-in account. Start again.",
            ));
        }
        (self.on_changed)().await;
        Ok(())
    }

    async fn sign_in_with_chatgpt(
        &self,
        session: &mut Session,
        mut notifications: mpsc::UnboundedReceiver<Value>,
        context: &Context,
    ) -> Result<(), SetupError> {
        // Only a client on this machine (server mode) can reach the CLI's
        // localhost callback.
        let params = if context.callback_mode.as_deref() == Some("server") {
            json!({"type": "chatgpt"})
        } else {
            json!({"type": "chatgptDeviceCode"})
        };
        let started = session
            .request("account/login/start", params)
            .await
            .map_err(|error| match error {
                SessionError::Request { message, .. } => login_failure(Some(&message)),
                _ => login_failure(None),
            })?;
        let kind = started["type"].as_str().unwrap_or("");
        if !matches!(kind, "chatgpt" | "chatgptDeviceCode") {
            return Err(SetupError::new(
                "start",
                "Codex returned an unexpected sign-in response.",
            ));
        }
        let login_id = started["loginId"].clone();
        let result = async {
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
                // The callback is a localhost port on this machine, which the
                // client shares in server mode.
                context.set_interaction(
                    json!({"type":"browser","id":"browser","url":url,"requiresConsent":false,"acceptsCallback":false}),
                    None,
                    None,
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
        .await;
        let completed = match result {
            Ok(completed) => completed,
            Err(error) => {
                let cancel = session.request("account/login/cancel", json!({"loginId": login_id}));
                let _ = tokio::time::timeout(CANCEL_TIMEOUT, cancel).await;
                return Err(error);
            }
        };
        if completed["success"] != true {
            return Err(login_failure(completed["error"].as_str()));
        }
        self.confirm(session, context).await
    }

    async fn sign_in_with_api_key(
        &self,
        session: &mut Session,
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
            () = session.closed() => return Err(stopped()),
        };
        // The key is in the request, so no Codex error is kept on this failure.
        session
            .request(
                "account/login/start",
                json!({"type": "apiKey", "apiKey": api_key}),
            )
            .await
            .map_err(|_| SetupError::new("start", "Codex did not accept the API key."))?;
        self.confirm(session, context).await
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

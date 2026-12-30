//! Copilot owns credential storage. The server forwards a device code to
//! the sign-in owner and never reads or forwards an OAuth access token.
use super::flow::{Authenticator, Context, Controller, SetupError};
use super::OnChanged;
use crate::local_services::provider_turns::copilot::{Client, Failure};
use crate::provider_status::{copilot, ProcessEnv};
use futures_util::future::BoxFuture;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Clone)]
struct CopilotAuth {
    config: Value,
    environment: ProcessEnv,
    state: PathBuf,
    on_changed: OnChanged,
}

pub(super) fn controller(
    id: &str,
    config: Value,
    instance: &[(String, String)],
    state: PathBuf,
    on_changed: OnChanged,
) -> (Controller, String) {
    let environment = copilot::environment(instance);
    let (methods, default, key) = if copilot::has_token(&environment) {
        (json!([]), None, format!("copilot-token:{id}"))
    } else {
        // All CLI homes share the same system keychain.
        (
            json!([{"id":"github","name":"GitHub.com","description":null,"type":"agent"}]),
            Some("github"),
            "copilot-login".to_owned(),
        )
    };
    let auth = CopilotAuth {
        config,
        environment,
        state,
        on_changed,
    };
    (Controller::new(id, methods, default, Arc::new(auth)), key)
}

fn device_interaction(step: &Value) -> Option<Value> {
    let url = url::Url::parse(step["verificationUri"].as_str()?).ok()?;
    let code = step["userCode"].as_str()?.trim();
    if url.as_str().trim_end_matches('/') != "https://github.com/login/device"
        || !(1..=256).contains(&code.len())
        || !code.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
    {
        return None;
    }
    Some(json!({"type":"deviceCode","id":"deviceCode","url":url.as_str(),"userCode":code}))
}

/// Switching accounts requires a temporary session. Disable the CLI's
/// built-ins and discovered servers, hooks and extensions before opening it.
async fn select_account(client: &mut Client, account: &str) -> Result<(), Failure> {
    let discovery = client.call("mcp.discover", json!({})).await?;
    let mut disabled = vec!["github-mcp-server"];
    disabled.extend(
        discovery["servers"]
            .as_array()
            .ok_or(Failure::Closed)?
            .iter()
            .filter_map(|server| server["name"].as_str()),
    );
    let id = uuid::Uuid::new_v4().to_string();
    client.call("session.create", json!({
        "sessionId":id, "enableConfigDiscovery":false,
        "permissions":{"mode":"manual","request":true},
        "extensions":{"enabled":false,"requireRepositoryTrust":true},
        "tools":{"availableTools":[]}, "mcp":{"disabledServers":disabled},
        "skills":{"enabled":false},
        "hooks":{"enableHostHooks":false,"enableRepositoryHooks":false},
        "state":{"memory":{"enabled":false},"infiniteSessions":{"enabled":false},"skipEmbeddingRetrieval":true,"enableCrossSessionStore":false}
    })).await?;
    let params = json!({"sessionId":id});
    let selected = client
        .call(
            "session.account.setActive",
            json!({"sessionId":id,"accountId":account}),
        )
        .await;
    let _ = client.call("session.detach", params.clone()).await;
    let _ = client.call("session.delete", params).await;
    selected.map(|_| ())
}

impl CopilotAuth {
    async fn open(&self, op: &'static str) -> Result<Client, SetupError> {
        if copilot::has_token(&self.environment) {
            return Err(SetupError::new(
                op,
                "This GitHub Copilot instance uses its configured token.",
            ));
        }
        copilot::open(&self.config, &self.environment, &self.state)
            .await
            .map_err(|error| SetupError::new(op, error.message()))
    }

    async fn login(&self, context: Context) -> Result<(), SetupError> {
        let failed = || {
            SetupError::new("start","GitHub Copilot could not complete device sign-in. Try again or run copilot login on this environment.")
        };
        let mut client = self.open("start").await?;
        let status = client
            .call("auth.getStatus", json!({}))
            .await
            .map_err(|_| failed())?;
        let flow = client
            .call(
                "account.authenticate.begin",
                json!({"kind":"gitHub","method":"device-code"}),
            )
            .await
            .map_err(|_| failed())?;
        let id = flow["flowId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(failed)?;
        // The CLI discards a connection's active flow when the controller
        // times out or cancels and drops the client.
        for _ in 0..4 {
            let step = client.advance_login(id).await.map_err(|_| failed())?;
            match step["kind"].as_str() {
                Some("device-code") => context.set_interaction(
                    device_interaction(&step).ok_or_else(failed)?,
                    None,
                    None,
                ),
                Some("plaintext-consent-required") => {
                    return Err(SetupError::new("start","The system keychain is unavailable. Run copilot login on this environment to choose how to store credentials."));
                }
                Some("completed") => {
                    context.verifying();
                    if status["authType"] == "user" {
                        let account = step["account"]["accountId"]
                            .as_str()
                            .filter(|s| !s.is_empty())
                            .ok_or_else(failed)?;
                        select_account(&mut client, account)
                            .await
                            .map_err(|_| failed())?;
                    }
                    (self.on_changed)().await;
                    return Ok(());
                }
                _ => return Err(failed()),
            }
        }
        Err(failed())
    }
}

impl Authenticator for CopilotAuth {
    fn authenticate(
        &self,
        method_id: String,
        context: Context,
    ) -> BoxFuture<'static, Result<(), SetupError>> {
        let this = self.clone();
        Box::pin(async move {
            if method_id != "github" {
                return Err(SetupError::new(
                    "start",
                    "Unknown GitHub Copilot sign-in method.",
                ));
            }
            this.login(context).await
        })
    }

    fn logout(&self) -> BoxFuture<'static, Result<String, SetupError>> {
        let this = self.clone();
        Box::pin(async move {
            let failure = || SetupError::new("logout", "Could not sign out of GitHub Copilot.");
            let mut client = this.open("logout").await?;
            let status = client
                .call("auth.getStatus", json!({}))
                .await
                .map_err(|_| failure())?;
            if status["authType"] != "user" || status["isAuthenticated"] != true {
                return Err(SetupError::new(
                    "logout",
                    "GitHub Copilot does not own the active sign-in.",
                ));
            }
            client
                .call("account.logoutCurrent", json!({}))
                .await
                .map_err(|_| failure())?;
            (this.on_changed)().await;
            Ok("Signed out of GitHub Copilot.".into())
        })
    }
}

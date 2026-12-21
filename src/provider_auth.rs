//! In-app provider sign-in (`provider.auth.*`) for Claude Code, Codex and
//! Antigravity's personal Google account, as the reference's
//! `ProviderAuthService` (`apps/server/src/provider/ProviderAuthService.ts`):
//! each instance gets a sign-in controller ([`flow::Controller`]) built from
//! its settings, rebuilt when they change. Other drivers keep their own
//! answers in `crate::rpc`.
//!
//! Not ported: the reference also releases the instance's running provider
//! sessions when its sign-in changes (`stopSessions`). Here a provider CLI
//! reads its credentials when a turn starts it.
pub(crate) mod antigravity;
pub(crate) mod claude;
pub(crate) mod codex;
pub(crate) mod flow;

use crate::rpc_protocol::Reply;
use crate::server::AppState;
use flow::{Controller, SetupError};
use futures_util::future::BoxFuture;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Re-checks a provider after its sign-in changed.
pub(crate) type OnChanged = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

/// The drivers whose sign-in this module runs.
pub(crate) const DRIVERS: [&str; 3] = ["claudeAgent", "codex", "antigravity"];

struct Entry {
    /// What the controller was built from; other settings rebuild it.
    identity: Value,
    /// Instances with the same key share one sign-in (`credentialBinding`).
    credential_key: String,
    controller: Arc<Controller>,
}

/// The sign-in controllers of the server's instances.
#[derive(Default)]
pub(crate) struct ProviderAuth {
    entries: Mutex<HashMap<String, Entry>>,
    /// `credentialChanges`: one start, logout or method removal at a time.
    credential_changes: tokio::sync::Mutex<()>,
}

/// Why an instance has no controller here.
enum Missing {
    /// Removed from settings.
    Unavailable,
    /// Its driver is not one of [`DRIVERS`].
    Unsupported,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

impl ProviderAuth {
    /// The instance's controller, built or rebuilt from its current settings.
    fn controller(
        &self,
        state: &Arc<AppState>,
        instance_id: &str,
    ) -> Result<(Arc<Controller>, String), Missing> {
        let settings = state.settings.internal().unwrap_or_default();
        let entry = &settings["providerInstances"][instance_id];
        let driver = entry["driver"].as_str().unwrap_or(instance_id);
        let stock = crate::server_config::DEFAULTS["providers"]
            .get(driver)
            .is_some();
        if !DRIVERS.contains(&driver) {
            if let Some(old) = lock(&self.entries).remove(instance_id) {
                tokio::spawn(async move { old.controller.close().await });
            }
            return Err(if stock {
                Missing::Unsupported
            } else {
                Missing::Unavailable
            });
        }
        let config = entry["config"].clone();
        let identity = json!({"driver":driver,"config":config,"environment":entry["environment"]});
        let mut entries = lock(&self.entries);
        if let Some(current) = entries.get(instance_id) {
            if current.identity == identity {
                return Ok((current.controller.clone(), current.credential_key.clone()));
            }
        }
        let environment: Vec<(String, String)> = entry["environment"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|variable| {
                Some((
                    variable["name"].as_str()?.to_owned(),
                    variable["value"].as_str()?.to_owned(),
                ))
            })
            .collect();
        let env = crate::provider_status::base_env(&environment);
        let on_changed = on_changed(state, instance_id, driver);
        let (controller, credential_key) = if driver == "claudeAgent" {
            let authenticator = claude::ClaudeAuth {
                binary: crate::provider_status::cli_binary(&config, "claude"),
                environment: crate::provider_status::claude::auth_environment(&config, &env),
                on_changed,
            };
            (
                Controller::new(
                    instance_id,
                    claude::methods(),
                    Some("claudeai"),
                    Arc::new(authenticator),
                ),
                crate::server_config::providers::continuation(instance_id, driver, &config),
            )
        } else if driver == "antigravity" {
            (
                antigravity::controller(instance_id, state, on_changed),
                format!("antigravity:{instance_id}"),
            )
        } else {
            let key = format!(
                "codex:{}",
                crate::provider_status::codex::account_key(&config, &env)
            );
            let authenticator = codex::CodexAuth {
                config,
                environment: env,
                on_changed,
            };
            (
                Controller::new(
                    instance_id,
                    codex::methods(),
                    Some("chatgpt"),
                    Arc::new(authenticator),
                ),
                key,
            )
        };
        let controller = Arc::new(controller);
        let replaced = entries.insert(
            instance_id.to_owned(),
            Entry {
                identity,
                credential_key: credential_key.clone(),
                controller: controller.clone(),
            },
        );
        if let Some(old) = replaced {
            tokio::spawn(async move { old.controller.close().await });
        }
        Ok((controller, credential_key))
    }

    /// The other controllers that share `credential_key`.
    fn siblings(&self, instance_id: &str, credential_key: &str) -> Vec<Arc<Controller>> {
        lock(&self.entries)
            .iter()
            .filter(|(id, entry)| *id != instance_id && entry.credential_key == credential_key)
            .map(|(_, entry)| entry.controller.clone())
            .collect()
    }

    /// `checkSharedBinding`.
    fn check_shared_binding(
        &self,
        instance_id: &str,
        credential_key: &str,
        operation: &'static str,
    ) -> Result<(), SetupError> {
        if self
            .siblings(instance_id, credential_key)
            .iter()
            .any(|controller| controller.is_changing_credentials())
        {
            return Err(SetupError::new(
                operation,
                "Another provider instance is changing this shared sign-in. Finish or cancel it first.",
            ));
        }
        Ok(())
    }

    /// The part of `stopSessions` that tells the instances sharing this
    /// sign-in that it changed.
    async fn invalidate_siblings(&self, instance_id: &str, credential_key: &str) {
        for sibling in self.siblings(instance_id, credential_key) {
            sibling.invalidate().await;
        }
    }
}

/// Invalidate the instance's cached probe and check it again, as the
/// drivers' `onChanged` refresh their snapshot.
fn on_changed(state: &Arc<AppState>, instance_id: &str, driver: &str) -> OnChanged {
    let state = Arc::downgrade(state);
    let instance_id = instance_id.to_owned();
    let claude = driver == "claudeAgent";
    Arc::new(move || {
        let state = state.clone();
        let instance_id = instance_id.clone();
        Box::pin(async move {
            let Some(state) = state.upgrade() else {
                return;
            };
            if claude {
                crate::provider_status::claude::invalidate_capabilities(
                    &state.provider_status,
                    &instance_id,
                );
            }
            crate::provider_status::refresh(&state, Some(&instance_id)).await;
        })
    })
}

fn missing_reply(instance_id: &str, operation: &'static str, missing: &Missing) -> Reply {
    let detail = match missing {
        Missing::Unavailable => "This provider instance is no longer available.",
        Missing::Unsupported => "This provider does not support sign-in in T3 Code.",
    };
    Reply::Failure(SetupError::new(operation, detail).reply(instance_id))
}

fn text(params: &Value, key: &str) -> String {
    params[key].as_str().unwrap_or_default().to_owned()
}

/// Answer a `provider.auth.*` call for a Claude Code, Codex or Antigravity
/// instance, as the session `owner`; `None` for every other instance. `send`
/// streams a subscription's states.
pub(crate) async fn rpc<F, Fut>(
    state: &Arc<AppState>,
    owner: &str,
    method: &str,
    params: &Value,
    send: F,
) -> Option<Reply>
where
    F: Fn(Value) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let operation = method.strip_prefix("provider.auth.")?;
    let instance_id = params["instanceId"].as_str()?;
    let auth = &state.provider_auth;
    let (controller, credential_key) = auth.controller(state, instance_id).ok()?;
    let result = match operation {
        "subscribe" => return Some(subscribe(state, owner, instance_id, controller, send).await),
        "start" => {
            let _changing = auth.credential_changes.lock().await;
            match auth.check_shared_binding(instance_id, &credential_key, "start") {
                Err(error) => Err(error),
                Ok(()) => {
                    // `stopSessions`: runs in the flow, once its method is
                    // known, and not when the owner's flow is returned again.
                    let stop_sessions = {
                        let state = state.clone();
                        let instance_id = instance_id.to_owned();
                        let credential_key = credential_key.clone();
                        Box::pin(async move {
                            state
                                .provider_auth
                                .invalidate_siblings(&instance_id, &credential_key)
                                .await;
                        })
                    };
                    controller
                        .start(
                            owner,
                            stop_sessions,
                            params["methodId"].as_str().map(str::to_owned),
                            params["callbackMode"].as_str().map(str::to_owned),
                        )
                        .await
                }
            }
        }
        "respond" => {
            controller
                .respond(
                    owner,
                    &text(params, "flowId"),
                    &text(params, "interactionId"),
                    params["response"].clone(),
                )
                .await
        }
        "complete" => {
            controller
                .complete(owner, &text(params, "flowId"), &text(params, "callbackUrl"))
                .await
        }
        "cancel" => controller.cancel(owner, &text(params, "flowId")).await,
        "removeMethod" => {
            let _changing = auth.credential_changes.lock().await;
            auth.check_shared_binding(instance_id, &credential_key, "removeMethod")
                .and(Err(SetupError::new(
                    "removeMethod",
                    "This provider does not support removing saved sign-in methods.",
                )))
        }
        "logout" => {
            let _changing = auth.credential_changes.lock().await;
            match auth.check_shared_binding(instance_id, &credential_key, "logout") {
                Err(error) => Err(error),
                Ok(()) => {
                    let result = controller.logout().await;
                    auth.invalidate_siblings(instance_id, &credential_key).await;
                    result
                }
            }
        }
        _ => return None,
    };
    Some(match result {
        Ok(value) => Reply::Success(value),
        Err(error) => Reply::Failure(error.reply(instance_id)),
    })
}

/// `subscribe`: the instance's states as this session sees them, following
/// the controller its settings build. Fails once the instance is gone.
async fn subscribe<F, Fut>(
    state: &Arc<AppState>,
    owner: &str,
    instance_id: &str,
    mut controller: Arc<Controller>,
    send: F,
) -> Reply
where
    F: Fn(Value) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let mut settings = state.settings.subscribe();
    let mut watching_settings = true;
    loop {
        let flow::Watch {
            current,
            changes: mut states,
        } = controller.watch();
        send(json!([controller.view(owner, &current)])).await;
        loop {
            tokio::select! {
                changed = states.recv() => {
                    let next = match changed {
                        Ok(next) => next,
                        // Behind: the current state stands in for the ones missed.
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => controller.watch().current,
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                            return std::future::pending().await;
                        }
                    };
                    send(json!([controller.view(owner, &next)])).await;
                }
                received = settings.recv(), if watching_settings => {
                    if matches!(received, Err(tokio::sync::broadcast::error::RecvError::Closed)) {
                        watching_settings = false;
                        continue;
                    }
                    match state.provider_auth.controller(state, instance_id) {
                        Err(missing) => return missing_reply(instance_id, "subscribe", &missing),
                        Ok((next, _)) if !Arc::ptr_eq(&next, &controller) => {
                            controller = next;
                            break;
                        }
                        Ok(_) => {}
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;

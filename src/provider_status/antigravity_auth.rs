//! Antigravity sign-in helpers, as the reference's `AntigravityDriver` and
//! `AntigravityAuth` define them: personal Google code login, Gemini
//! Enterprise browser sign-in, credential checks for API-key and Agent
//! Platform methods, catalog publishing and sign-out. The auth controller owns
//! the process and UI; this module prepares its launch, runs the ACP sign-in
//! flow, verifies a finished sign-in through a fresh ACP session, and signs
//! out through ACP `logout`.
use super::acp::{AcpError, AcpSession, Requests};
use super::antigravity::{self, Session};
use super::antigravity_text::{self, CatalogFailure, TurnLaunch};
use crate::provider_auth::flow::{Callback, Context, SetupError};
use crate::server::AppState;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use url::Url;

const LOGOUT_TIMEOUT: Duration = Duration::from_secs(90);
const FORWARD_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_URL_LENGTH: usize = 16_384;
const AUTH_URL_LINE: &str = "Open the following link to authenticate the ACP server: ";
const AUTH_URL_MARKER: &str = "__T3_ANTIGRAVITY_AUTH_URL__";
const SETTINGS_UNREADABLE: &str = "Could not read the server settings.";
const INSTANCE_UNAVAILABLE: &str = "This provider instance is no longer available.";
const UNSUPPORTED_DRIVER: &str = "This provider does not support sign-in in T3 Code.";
const SIGN_IN_DISABLED: &str = "Enable Antigravity before signing in.";
const SIGN_OUT_DISABLED: &str = "Enable Antigravity before signing out.";
const SIGN_IN_FAILED: &str = "Google sign-in failed. Start sign-in again.";
const CREDENTIALS_FAILED: &str =
    "Antigravity could not authenticate with the configured credentials.";
const CREDENTIALS_REJECTED: &str =
    "Antigravity rejected the configured credentials. Check the provider settings.";
const SIGN_OUT_FAILED: &str = "Antigravity sign-out failed. Try again.";
const SIGN_OUT_TIMED_OUT: &str = "Antigravity sign-out timed out.";
const SIGN_OUT_UNSUPPORTED: &str =
    "This Antigravity version does not support sign-out. Update the provider.";
const SETTINGS_CHANGED: &str =
    "This Antigravity provider was changed while the operation was running. Try again.";
const INVALID_AUTHORIZATION_URL: &str = "Antigravity returned an invalid Google sign-in URL.";
const MORE_THAN_ONE: &str = "Antigravity started more than one Google sign-in request.";
const WAITING_BROWSER_MESSAGE: &str =
    "Open the Google sign-in link. If you are remote, paste the redirect URL here.";
const WAITING_GOOGLE_MESSAGE: &str = "Waiting for Google to finish sign-in.";
const ALREADY_SENT: &str = "The sign-in response was already sent. Wait for Google to finish.";
const CALLBACK_TOO_LONG: &str = "The sign-in response URL is too long.";
const CALLBACK_INVALID: &str = "Paste the complete redirect URL from the Google sign-in page.";
const CALLBACK_MISMATCH: &str = "This redirect URL does not belong to the current sign-in.";
const CALLBACK_RESPONSE: &str = "The redirect URL must contain one Google sign-in response.";
const CALLBACK_ISSUER: &str = "The redirect URL is not a Google sign-in response.";
const FORWARDING_FAILED: &str = "Could not deliver the sign-in response. Start sign-in again.";
const FORWARDING_TIMED_OUT: &str = "The sign-in response timed out. Start sign-in again.";
const SUBSCRIPTION_REQUIRED: &str =
    "Google requires an eligible Antigravity subscription for this account.";
const SIGN_IN_DENIED: &str = "Google sign-in was not approved. Start sign-in again.";

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

/// The configured instance, after checking what Antigravity sign-in requires:
/// an enabled Antigravity instance allowed by policy, with a usable method.
fn ready_instance(
    state: &Arc<AppState>,
    id: &str,
    signing_out: bool,
) -> Result<super::Instance, String> {
    let settings = state
        .settings
        .internal()
        .map_err(|_| SETTINGS_UNREADABLE.to_owned())?;
    let instance = super::instances(state, &settings)
        .into_iter()
        .find(|instance| instance.id == id)
        .ok_or_else(|| INSTANCE_UNAVAILABLE.to_owned())?;
    if instance.driver != "antigravity" {
        return Err(UNSUPPORTED_DRIVER.to_owned());
    }
    if let Some(denial) = state.settings.policy.provider_denial("antigravity") {
        return Err(denial);
    }
    if !instance.enabled {
        return Err(if signing_out {
            SIGN_OUT_DISABLED
        } else {
            SIGN_IN_DISABLED
        }
        .to_owned());
    }
    Ok(instance)
}

/// The same instance only if its settings, policy and enabled state did not
/// change while an asynchronous step ran.
fn unchanged_instance(
    state: &Arc<AppState>,
    instance: &super::Instance,
) -> Result<super::Instance, String> {
    let settings = state
        .settings
        .internal()
        .map_err(|_| SETTINGS_CHANGED.to_owned())?;
    let current = super::instances(state, &settings)
        .into_iter()
        .find(|current| current.id == instance.id)
        .ok_or_else(|| SETTINGS_CHANGED.to_owned())?;
    if current.fingerprint != instance.fingerprint
        || current.driver != instance.driver
        || !current.enabled
    {
        return Err(SETTINGS_CHANGED.to_owned());
    }
    Ok(current)
}

async fn apply_session(state: &Arc<AppState>, instance: &super::Instance, session: Session) {
    state
        .provider_status
        .antigravity
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(instance.id.clone(), session);
    super::check_instance(state, instance, super::Reason::Apply).await;
}

/// The launch for an Antigravity ACP sign-in or sign-out: the base ACP launch
/// of the configured method.
pub(crate) async fn launch(state: &Arc<AppState>, id: &str) -> Result<TurnLaunch, String> {
    let instance = ready_instance(state, id, false)?;
    let service = &state.provider_status;
    let manifest = crate::model_manifest::BUNDLED.clone();
    let env = super::base_env(&instance.environment);
    let launch = antigravity_text::turn_launch(
        &service.base_dir,
        &service.state_dir,
        &manifest,
        &instance.id,
        &instance.config,
        &env,
    )
    .await?;
    unchanged_instance(state, &instance)?;
    Ok(launch)
}

fn failure_message(uses_browser: bool, rejected: bool) -> &'static str {
    if uses_browser {
        SIGN_IN_FAILED
    } else if rejected {
        CREDENTIALS_REJECTED
    } else {
        CREDENTIALS_FAILED
    }
}

/// Verify a finished sign-in with a fresh ACP session/new and publish the
/// signed-in models and status.
pub(crate) async fn verify(state: &Arc<AppState>, id: &str) -> Result<(), String> {
    let instance = ready_instance(state, id, false)?;
    let auth = antigravity::Auth::of(&instance.config);
    let service = &state.provider_status;
    let manifest = crate::model_manifest::BUNDLED.clone();
    let env = super::base_env(&instance.environment);
    let refreshed = antigravity_text::refresh_catalog(
        &service.base_dir,
        &service.state_dir,
        &manifest,
        &instance.id,
        &instance.config,
        &env,
    )
    .await;
    let current = unchanged_instance(state, &instance)?;
    match refreshed {
        Ok(catalog) => {
            let mut session = Session {
                fingerprint: current.fingerprint.clone(),
                ..Default::default()
            };
            session.started(&catalog.initialized, &catalog.setup, false);
            for options in &catalog.updates {
                session.config_options_updated(options);
            }
            apply_session(state, &current, session).await;
            Ok(())
        }
        Err(failure) => {
            let rejected = matches!(failure, CatalogFailure::RejectedCredentials);
            let signed_out = matches!(
                failure,
                CatalogFailure::SignIn | CatalogFailure::RejectedCredentials
            );
            if signed_out {
                let mut session = Session {
                    fingerprint: current.fingerprint.clone(),
                    ..Default::default()
                };
                session.sign_in_required();
                apply_session(state, &current, session).await;
            }
            Err(failure_message(auth.uses_browser(), rejected).to_owned())
        }
    }
}

/// Sign out through a fresh ACP initialize and `logout` request, then clear
/// the published account and publish the signed-out status.
pub(crate) async fn logout(state: &Arc<AppState>, id: &str) -> Result<(), String> {
    let instance = ready_instance(state, id, true)?;
    let service = &state.provider_status;
    let manifest = crate::model_manifest::BUNDLED.clone();
    let env = super::base_env(&instance.environment);
    let launch = antigravity_text::turn_launch(
        &service.base_dir,
        &service.state_dir,
        &manifest,
        &instance.id,
        &instance.config,
        &env,
    )
    .await?;
    match tokio::time::timeout(LOGOUT_TIMEOUT, logout_session(&launch)).await {
        Err(_) => return Err(SIGN_OUT_TIMED_OUT.to_owned()),
        Ok(result) => result?,
    }
    let current = unchanged_instance(state, &instance)?;
    let mut session = Session {
        fingerprint: current.fingerprint.clone(),
        ..Default::default()
    };
    session.sign_in_required();
    apply_session(state, &current, session).await;
    Ok(())
}

async fn logout_session(launch: &TurnLaunch) -> Result<(), String> {
    let cwd = tempfile::Builder::new()
        .prefix("t3-antigravity-setup-")
        .rand_bytes(6)
        .tempdir()
        .map_err(|_| SIGN_OUT_FAILED.to_owned())?;
    let mut session = AcpSession::start_with(
        &launch.program,
        &launch.args,
        &launch.env,
        cwd.path(),
        Requests::Cancel,
    )
    .map_err(|_| SIGN_OUT_FAILED.to_owned())?;
    let client = antigravity_text::client_info();
    let initialized = session
        .request(
            "initialize",
            json!({
                "protocolVersion": 2,
                "clientCapabilities": {
                    "fs": {"readTextFile": false, "writeTextFile": false},
                    "terminal": false,
                    "session": {"notices": {}, "compaction": {}},
                },
                "capabilities": {},
                "clientInfo": client.clone(),
                "info": client,
            }),
        )
        .await
        .map_err(|_| SIGN_OUT_FAILED.to_owned())?;
    let logout = &initialized["agentCapabilities"]["auth"]["logout"];
    if !(logout.is_object() || logout.as_bool() == Some(true)) {
        return Err(SIGN_OUT_UNSUPPORTED.to_owned());
    }
    session
        .request("logout", json!({}))
        .await
        .map_err(|_| SIGN_OUT_FAILED.to_owned())?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Browser sign-in (Gemini Enterprise and other browser methods)

#[derive(Clone, Debug, PartialEq, Eq)]
struct BrowserAuthorization {
    authorization_url: String,
    redirect_uri: String,
    state: String,
}

fn utf16_len(value: &str) -> usize {
    value.encode_utf16().count()
}

fn has_whitespace(value: &str) -> bool {
    value.chars().any(char::is_whitespace)
}

fn single_query_value(url: &Url, key: &str) -> Option<String> {
    let mut values = url
        .query_pairs()
        .filter(|(name, _)| name.as_ref() == key)
        .map(|(_, value)| value.into_owned());
    let value = values.next()?;
    values.next().is_none().then_some(value)
}

fn is_loopback_redirect_uri(value: &str) -> bool {
    let Ok(url) = Url::parse(value) else {
        return false;
    };
    let Some(port) = url.port() else {
        return false;
    };
    url.scheme() == "http"
        && url.host_str() == Some("127.0.0.1")
        && port >= 1024
        && url.path() == "/"
        && url.query().is_none()
        && url.fragment().is_none()
        && url.username().is_empty()
        && url.password().is_none()
        && format!("http://127.0.0.1:{port}/") == value
}

/// `parseAntigravityAuthorizationUrl(url, "loopback")`: Google's browser
/// sign-in endpoint, with one non-empty state and a local loopback redirect.
fn parse_browser_authorization_url(
    authorization_url: &str,
) -> Result<BrowserAuthorization, SetupError> {
    let invalid = || SetupError::new("start", INVALID_AUTHORIZATION_URL);
    if utf16_len(authorization_url) > MAX_URL_LENGTH || has_whitespace(authorization_url) {
        return Err(invalid());
    }
    let url = Url::parse(authorization_url).map_err(|_| invalid())?;
    let Some(state) = single_query_value(&url, "state") else {
        return Err(invalid());
    };
    let Some(redirect_uri) = single_query_value(&url, "redirect_uri") else {
        return Err(invalid());
    };
    if url.origin().ascii_serialization() != "https://accounts.google.com"
        || url.path() != "/o/oauth2/v2/auth"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || single_query_value(&url, "response_type").as_deref() != Some("code")
        || state.is_empty()
        || utf16_len(&state) > 512
        || has_whitespace(&state)
        || !is_loopback_redirect_uri(&redirect_uri)
    {
        return Err(invalid());
    }
    Ok(BrowserAuthorization {
        authorization_url: authorization_url.to_owned(),
        redirect_uri,
        state,
    })
}

/// `validateAntigravityCallbackUrl`: only this sign-in's localhost redirect,
/// with one Google code or error response.
fn validate_browser_callback_url(
    pending: &BrowserAuthorization,
    callback_url: &str,
) -> Result<Url, SetupError> {
    let invalid = |detail: &'static str| SetupError::new("complete", detail);
    if utf16_len(callback_url) > MAX_URL_LENGTH {
        return Err(invalid(CALLBACK_TOO_LONG));
    }
    let callback = Url::parse(callback_url).map_err(|_| invalid(CALLBACK_INVALID))?;
    let expected = Url::parse(&pending.redirect_uri).map_err(|_| invalid(CALLBACK_INVALID))?;
    if callback.scheme() != "http"
        || callback.host_str() != Some("127.0.0.1")
        || callback.origin().ascii_serialization() != expected.origin().ascii_serialization()
        || callback.path() != expected.path()
        || !callback.username().is_empty()
        || callback.password().is_some()
        || callback.fragment().is_some()
    {
        return Err(invalid(CALLBACK_MISMATCH));
    }
    let mut states = Vec::new();
    let mut codes = Vec::new();
    let mut errors = Vec::new();
    let mut issuers = Vec::new();
    for (key, value) in callback.query_pairs() {
        match key.as_ref() {
            "state" => states.push(value.into_owned()),
            "code" => codes.push(value.into_owned()),
            "error" => errors.push(value.into_owned()),
            "iss" => issuers.push(value.into_owned()),
            _ => {}
        }
    }
    if states.len() != 1 || states[0] != pending.state {
        return Err(invalid(CALLBACK_MISMATCH));
    }
    if !((codes.len() == 1 && !codes[0].is_empty() && errors.is_empty())
        || (errors.len() == 1 && !errors[0].is_empty() && codes.is_empty()))
    {
        return Err(invalid(CALLBACK_RESPONSE));
    }
    if issuers.len() > 1 || (issuers.len() == 1 && issuers[0] != "https://accounts.google.com") {
        return Err(invalid(CALLBACK_ISSUER));
    }
    Ok(callback)
}

/// `forwardAntigravityCallback`: deliver the pasted redirect to the runtime's
/// local listener once, without a proxy.
async fn forward_browser_callback(callback: &Url) -> Result<(), SetupError> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(FORWARD_TIMEOUT)
        .build()
        .map_err(|_| SetupError::new("complete", FORWARDING_FAILED))?;
    let response = client
        .get(callback.as_str())
        .send()
        .await
        .map_err(|error| {
            let detail = if error.is_timeout() {
                FORWARDING_TIMED_OUT
            } else {
                FORWARDING_FAILED
            };
            SetupError::new("complete", detail)
        })?;
    if !response.status().is_success() {
        return Err(SetupError::new("complete", FORWARDING_FAILED));
    }
    Ok(())
}

fn browser_authorization_line(line: &str) -> Option<Result<String, SetupError>> {
    if let Some(rest) = line.strip_prefix(AUTH_URL_LINE) {
        return Some(Ok(rest.to_owned()));
    }
    if let Some(rest) = line.strip_prefix(AUTH_URL_MARKER) {
        return Some(
            serde_json::from_str::<String>(rest.trim())
                .map_err(|_| SetupError::new("start", INVALID_AUTHORIZATION_URL)),
        );
    }
    None
}

fn acp_auth_failure(error: &AcpError) -> SetupError {
    if let AcpError::Error(value) = error {
        let message = value["message"].as_str().unwrap_or_default();
        let lower = message.to_ascii_lowercase();
        if message.contains("SUBSCRIPTION_REQUIRED") {
            return SetupError::new("start", SUBSCRIPTION_REQUIRED);
        }
        if lower.contains("access_denied")
            || lower.contains("denied access")
            || lower.contains("cancelled")
        {
            return SetupError::new("start", SIGN_IN_DENIED);
        }
    }
    SetupError::new("start", SIGN_IN_FAILED)
}

/// `AntigravityAuth.runSignIn` for browser sign-in: authenticate with ACP,
/// expose the Google link and accept the loopback redirect through `complete`,
/// then verify the signed-in catalog.
pub(crate) async fn browser_sign_in(
    state: &Arc<AppState>,
    id: &str,
    context: &Context,
) -> Result<(), SetupError> {
    let started = |detail: String| SetupError::new("start", detail);
    let instance = ready_instance(state, id, false)
        .map_err(|detail| started(worker_detail(detail, SIGN_IN_FAILED)))?;
    let auth = antigravity::Auth::of(&instance.config);
    let service = &state.provider_status;
    let manifest = crate::model_manifest::BUNDLED.clone();
    let env = super::base_env(&instance.environment);
    let launch = antigravity_text::turn_launch(
        &service.base_dir,
        &service.state_dir,
        &manifest,
        &instance.id,
        &instance.config,
        &env,
    )
    .await
    .map_err(started)?;
    unchanged_instance(state, &instance).map_err(started)?;
    let cwd = tempfile::Builder::new()
        .prefix("t3-antigravity-setup-")
        .rand_bytes(6)
        .tempdir()
        .map_err(|_| started("Could not create an Antigravity setup workspace.".to_owned()))?;
    let mut session = AcpSession::start_with(
        &launch.program,
        &launch.args,
        &launch.env,
        cwd.path(),
        Requests::RefuseTools,
    )
    .map_err(|_| started(SIGN_IN_FAILED.to_owned()))?;
    let initialized = antigravity_text::initialize_session(&mut session)
        .await
        .map_err(|_| started(SIGN_IN_FAILED.to_owned()))?;
    if let Some(version) = initialized["agentInfo"]["version"].as_str() {
        if let Some(refusal) = antigravity_text::runtime_refusal(
            &manifest,
            version,
            launch.version.is_some(),
            std::path::Path::new(&launch.program),
        ) {
            return Err(started(refusal));
        }
    }
    let pending: Arc<Mutex<Option<BrowserAuthorization>>> = Arc::default();
    let callback_error: Arc<Mutex<Option<SetupError>>> = Arc::default();
    let submitted = Arc::new(AtomicBool::new(false));
    let events_pending = pending.clone();
    let events_error = callback_error.clone();
    let events_context = context.clone();
    let events_submitted = submitted.clone();
    let result = session
        .request_with_notifications(
            "authenticate",
            json!({"methodId": auth.method}),
            |method, params| {
                if method != "$output" {
                    return Ok(());
                }
                let line = params.as_str().unwrap_or_default();
                let Some(url) = browser_authorization_line(line) else {
                    return Ok(());
                };
                let url = match url {
                    Ok(url) => url,
                    Err(error) => {
                        *lock(&events_error) = Some(error);
                        return Err(());
                    }
                };
                let parsed = match parse_browser_authorization_url(&url) {
                    Ok(parsed) => parsed,
                    Err(error) => {
                        *lock(&events_error) = Some(error);
                        return Err(());
                    }
                };
                {
                    let mut current = lock(&events_pending);
                    if let Some(existing) = current.as_ref() {
                        if existing.authorization_url == parsed.authorization_url {
                            return Ok(());
                        }
                        *lock(&events_error) = Some(SetupError::new("start", MORE_THAN_ONE));
                        return Err(());
                    }
                    *current = Some(parsed.clone());
                }
                let complete: Callback = {
                    let context = events_context.clone();
                    let pending = events_pending.clone();
                    let submitted = events_submitted.clone();
                    Arc::new(move |response: Value| {
                        let context = context.clone();
                        let pending = pending.clone();
                        let submitted = submitted.clone();
                        Box::pin(async move {
                            if submitted.load(Ordering::SeqCst) {
                                return Err(SetupError::new("complete", ALREADY_SENT));
                            }
                            let pending = lock(&pending)
                                .clone()
                                .ok_or_else(|| SetupError::new("complete", CALLBACK_MISMATCH))?;
                            let callback = validate_browser_callback_url(
                                &pending,
                                response.as_str().unwrap_or_default(),
                            )?;
                            if submitted.swap(true, Ordering::SeqCst) {
                                return Err(SetupError::new("complete", ALREADY_SENT));
                            }
                            context.verifying_with_message(WAITING_GOOGLE_MESSAGE);
                            forward_browser_callback(&callback).await
                        })
                    })
                };
                events_context.set_interaction_with_url(
                    json!({
                        "type":"browser","id":events_context.flow_id,
                        "url":parsed.authorization_url,
                        "requiresConsent":false,"acceptsCallback":true
                    }),
                    json!(parsed.authorization_url),
                    WAITING_BROWSER_MESSAGE,
                    None,
                    Some(complete),
                );
                Ok(())
            },
        )
        .await;
    if let Some(error) = lock(&callback_error).take() {
        return Err(error);
    }
    if let Err(error) = result {
        return Err(acp_auth_failure(&error));
    }
    drop(session);
    verify(state, id)
        .await
        .map_err(|detail| SetupError::new("verify", detail))?;
    Ok(())
}

fn worker_detail(detail: String, fallback: &str) -> String {
    let detail = detail.trim();
    if detail.is_empty() {
        fallback.to_owned()
    } else {
        detail.to_owned()
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use serde_json::Value;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::time::Instant;

    const FAKE_NODE: &str = r#"#!/bin/sh
if [ "$1" = "-e" ]; then
  printf '__T3_ANTIGRAVITY_AUTH_URL__"%s"\n' "$4" >&2
  exit 0
fi
exit 0
"#;

    const FAKE_AGY: &str = r#"#!/usr/bin/env python3
import json, os, sys, time
mode = ""
try:
    with open(os.environ.get("FAKE_AGY_MODE_FILE", ""), "r") as f:
        mode = f.read().strip()
except OSError:
    pass
log = os.environ.get("FAKE_AGY_LOG")
def write_log(event):
    if log:
        with open(log, "a") as f:
            f.write(json.dumps(event) + "\n")
def send(message):
    sys.stdout.write(json.dumps(message) + "\n")
    sys.stdout.flush()
write_log({"event": "start", "pid": os.getpid(), "args": sys.argv[1:]})
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    message = json.loads(line)
    method = message.get("method")
    request_id = message.get("id")
    write_log({"event": "request", "method": method, "params": message.get("params")})
    if method == "initialize":
        caps = {"auth": {"logout": {}}} if mode in ("logout_ok", "logout_error") else {}
        send({"jsonrpc": "2.0", "id": request_id, "result": {
            "protocolVersion": 2,
            "agentInfo": {"version": "1.5.12"},
            "agentCapabilities": caps,
            "authMethods": [{"id": "oauth-personal", "name": "Log in with Google"}],
        }})
    elif method == "authenticate":
        if mode == "signin_required":
            send({"jsonrpc": "2.0", "id": request_id, "error": {"code": -32000, "message": "secret-auth-token"}})
        elif mode == "rejected_credentials":
            send({"jsonrpc": "2.0", "id": request_id, "error": {"code": -32602, "message": "secret-auth-token"}})
        else:
            send({"jsonrpc": "2.0", "id": request_id, "result": {}})
    elif method == "session/new":
        if mode == "session_error":
            send({"jsonrpc": "2.0", "id": request_id, "error": {"code": -32603, "message": "secret-session-token"}})
        else:
            if mode == "verify_slow":
                time.sleep(0.4)
            if mode == "hang_verify":
                time.sleep(30)
            send({"jsonrpc": "2.0", "id": request_id, "result": {
                "sessionId": "11111111-1111-4111-8111-111111111111",
                "configOptions": [{
                    "id": "model", "name": "Model", "category": "model",
                    "type": "select", "currentValue": "gemini-test",
                    "options": [
                        {"value": "gemini-test", "name": "Gemini Test"},
                        {"value": "gemini-pro", "name": "Gemini Pro"},
                    ],
                }],
            }})
    elif method == "logout":
        if mode == "logout_error":
            send({"jsonrpc": "2.0", "id": request_id, "error": {"code": -32603, "message": "secret-logout-token"}})
        else:
            send({"jsonrpc": "2.0", "id": request_id, "result": {}})
    else:
        send({"jsonrpc": "2.0", "id": request_id, "result": {}})
"#;

    fn write_executable(path: &Path, body: &str) {
        fs::write(path, body).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    struct Fixture {
        _root: tempfile::TempDir,
        bin: PathBuf,
        agy: PathBuf,
        mode: PathBuf,
        log: PathBuf,
        state: Arc<AppState>,
    }

    impl Fixture {
        async fn new(enabled: bool, auth_method: &str) -> Self {
            let root = tempfile::tempdir().unwrap();
            let bin = root.path().join("bin");
            fs::create_dir_all(&bin).unwrap();
            write_executable(&bin.join("node"), FAKE_NODE);
            let agy = root.path().join("agy");
            write_executable(&agy, FAKE_AGY);
            let mode = root.path().join("mode");
            let log = root.path().join("agy.log");
            let state = crate::server::AppState::new(root.path(), vec![])
                .await
                .unwrap();
            let path = format!(
                "{}:{}",
                bin.display(),
                std::env::var("PATH").unwrap_or_default()
            );
            let mut environment = vec![
                json!({"name":"PATH","value":path,"sensitive":false}),
                json!({"name":"FAKE_AGY_MODE_FILE","value":mode.display().to_string(),"sensitive":false}),
                json!({"name":"FAKE_AGY_LOG","value":log.display().to_string(),"sensitive":false}),
                json!({"name":"HOME","value":root.path().join("home").display().to_string(),"sensitive":false}),
            ];
            if auth_method != "oauth-personal" {
                environment.push(json!({"name":"FAKE_AGY_MODE","value":"","sensitive":false}));
            }
            state
                .settings
                .update(
                    &json!({"patch": {"providerInstances": {"antigravity": {
                        "driver": "antigravity",
                        "enabled": enabled,
                        "config": {
                            "binaryPath": agy.display().to_string(),
                            "authMethod": auth_method,
                            "apiKey": "test-key",
                            "gcpProject": "project",
                            "gcpLocation": "us-central1",
                        },
                        "environment": environment,
                    }}}}),
                    false,
                )
                .unwrap();
            fs::write(&mode, "verify").unwrap();
            Self {
                _root: root,
                bin,
                agy,
                mode,
                log,
                state,
            }
        }

        fn set_mode(&self, mode: &str) {
            fs::write(&self.mode, mode).unwrap();
        }

        fn log_entries(&self) -> Vec<Value> {
            fs::read_to_string(&self.log)
                .unwrap_or_default()
                .lines()
                .filter_map(|line| serde_json::from_str(line).ok())
                .collect()
        }

        fn requests(&self, method: &str) -> Vec<Value> {
            self.log_entries()
                .into_iter()
                .filter(|entry| entry["event"] == "request" && entry["method"] == method)
                .collect()
        }

        fn row(&self) -> Option<Value> {
            self.state.provider_status.latest_row("antigravity")
        }
    }

    #[tokio::test]
    async fn personal_launch_returns_the_base_acp_launch_without_login() {
        let fixture = Fixture::new(true, "oauth-personal").await;
        let launch = launch(&fixture.state, "antigravity").await.unwrap();
        assert_eq!(launch.program, fixture.agy.display().to_string());
        assert_eq!(launch.args[0], "acp");
        assert!(!launch.args.iter().any(|arg| arg == "--login"));
        assert_eq!(
            launch.args[3..6],
            ["--app-data-dir", "antigravity-acp", "--log-file"]
        );
        let log_path = std::path::Path::new(&launch.args[6]);
        assert!(log_path.parent().unwrap().ends_with("antigravity-acp/log"));
        assert!(log_path
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("acp-server-t3-"));
        assert!(launch.env.contains_key("SSH_CONNECTION"));
        assert!(launch.env.contains_key("GEMINI_HOME"));
        assert!(fixture.log_entries().is_empty());
    }

    fn launch_error(result: Result<TurnLaunch, String>) -> String {
        match result {
            Ok(_) => panic!("expected personal_launch to fail"),
            Err(error) => error,
        }
    }

    #[tokio::test]
    async fn helpers_reject_disabled_instances_and_allow_non_personal_methods() {
        let disabled = Fixture::new(false, "oauth-personal").await;
        assert_eq!(
            launch_error(launch(&disabled.state, "antigravity").await),
            SIGN_IN_DISABLED
        );
        assert_eq!(
            verify(&disabled.state, "antigravity").await.unwrap_err(),
            SIGN_IN_DISABLED
        );
        assert_eq!(
            logout(&disabled.state, "antigravity").await.unwrap_err(),
            SIGN_OUT_DISABLED
        );
        assert!(disabled.log_entries().is_empty());

        let business = Fixture::new(true, "oauth-business").await;
        let launch = launch(&business.state, "antigravity").await.unwrap();
        assert_eq!(launch.auth_method, "oauth-business");
        verify(&business.state, "antigravity").await.unwrap();
        assert_eq!(business.row().unwrap()["auth"]["type"], "oauth-business");
        business.set_mode("logout_ok");
        logout(&business.state, "antigravity").await.unwrap();
        assert_eq!(business.row().unwrap()["auth"]["status"], "unauthenticated");

        let api_key = Fixture::new(true, "gemini-api-key").await;
        verify(&api_key.state, "antigravity").await.unwrap();
        assert_eq!(api_key.row().unwrap()["auth"]["type"], "gemini-api-key");

        let rejected = Fixture::new(true, "gemini-api-key").await;
        rejected.set_mode("rejected_credentials");
        assert_eq!(
            verify(&rejected.state, "antigravity").await.unwrap_err(),
            CREDENTIALS_REJECTED
        );
        assert_ne!(rejected.row().unwrap()["auth"]["status"], "authenticated");
    }

    #[test]
    fn browser_url_and_callback_validation_matches_the_reference() {
        let pending = parse_browser_authorization_url(
            "https://accounts.google.com/o/oauth2/v2/auth?response_type=code&redirect_uri=http%3A%2F%2F127.0.0.1%3A51234%2F&state=test-state",
        )
        .unwrap();
        assert_eq!(pending.redirect_uri, "http://127.0.0.1:51234/");
        assert_eq!(pending.state, "test-state");
        for invalid in [
            "https://accounts.google.com/o/oauth2/auth?response_type=code&redirect_uri=http%3A%2F%2F127.0.0.1%3A51234%2F&state=test-state",
            "https://accounts.google.com/o/oauth2/v2/auth?response_type=code&redirect_uri=https%3A%2F%2Fantigravity.google%2Foauth-callback&state=test-state",
            "https://accounts.google.com/o/oauth2/v2/auth?response_type=code&redirect_uri=http%3A%2F%2Flocalhost%3A51234%2F&state=test-state",
            "https://accounts.google.com/o/oauth2/v2/auth?response_type=code&redirect_uri=http%3A%2F%2F127.0.0.1%3A80%2F&state=test-state",
            "https://accounts.google.com/o/oauth2/v2/auth?response_type=token&redirect_uri=http%3A%2F%2F127.0.0.1%3A51234%2F&state=test-state",
        ] {
            let error = parse_browser_authorization_url(invalid).err().unwrap();
            assert_eq!(error.operation, "start");
            assert_eq!(error.detail, INVALID_AUTHORIZATION_URL);
        }
        let callback = validate_browser_callback_url(
            &pending,
            "http://127.0.0.1:51234/?state=test-state&code=test-code&iss=https%3A%2F%2Faccounts.google.com",
        )
        .unwrap();
        assert_eq!(callback.path(), "/");
        for (url, detail) in [
            (
                "http://127.0.0.1:51234/?state=test-state&code=test-code&iss=https%3A%2F%2Fevil.example",
                CALLBACK_ISSUER,
            ),
            ("http://127.0.0.1:51234/?state=wrong&code=test-code", CALLBACK_MISMATCH),
            ("http://127.0.0.1:51234/?state=test-state", CALLBACK_RESPONSE),
            (
                "http://127.0.0.1:51234/?state=test-state&code=test-code&error=denied",
                CALLBACK_RESPONSE,
            ),
            ("http://127.0.0.1:99999/?state=test-state&code=test-code", CALLBACK_INVALID),
            ("http://127.0.0.1:51235/?state=test-state&code=test-code", CALLBACK_MISMATCH),
            (&format!("http://127.0.0.1:51234/?state=test-state&code={}", "x".repeat(17_000)), CALLBACK_TOO_LONG),
        ] {
            let error = validate_browser_callback_url(&pending, url).err().unwrap();
            assert_eq!(error.operation, "complete");
            assert_eq!(error.detail, detail);
        }
    }

    #[tokio::test]
    async fn verify_personal_publishes_signed_in_models_and_status() {
        let fixture = Fixture::new(true, "oauth-personal").await;
        verify(&fixture.state, "antigravity").await.unwrap();
        let row = fixture.row().unwrap();
        assert_eq!(row["auth"]["status"], "authenticated");
        assert_eq!(row["auth"]["type"], "oauth-personal");
        assert_eq!(row["status"], "ready");
        assert!(row["models"]
            .as_array()
            .unwrap()
            .iter()
            .any(|model| model["slug"] == "gemini-test"));
        assert!(!fixture.requests("initialize").is_empty());
        assert!(!fixture.requests("authenticate").is_empty());
        assert!(!fixture.requests("session/new").is_empty());
        assert!(fixture.requests("logout").is_empty());
    }

    #[tokio::test]
    async fn verify_personal_failures_are_fixed_and_do_not_leak_errors() {
        let fixture = Fixture::new(true, "oauth-personal").await;
        for mode in ["signin_required", "session_error"] {
            fixture.set_mode(mode);
            let error = verify(&fixture.state, "antigravity").await.unwrap_err();
            assert_eq!(error, SIGN_IN_FAILED);
            assert!(!error.contains("secret"));
        }
        let row = fixture.row().unwrap();
        assert_ne!(row["auth"]["status"], "authenticated");
        assert!(row["models"].as_array().unwrap().is_empty());
    }

    #[tokio::test]
    async fn logout_personal_clears_the_published_account() {
        let fixture = Fixture::new(true, "oauth-personal").await;
        verify(&fixture.state, "antigravity").await.unwrap();
        fixture.set_mode("logout_ok");
        logout(&fixture.state, "antigravity").await.unwrap();
        let row = fixture.row().unwrap();
        assert_eq!(row["auth"]["status"], "unauthenticated");
        assert_eq!(row["status"], "warning");
        assert!(row["models"].as_array().unwrap().is_empty());
        assert!(!fixture.requests("logout").is_empty());
        assert!(fixture
            .log_entries()
            .iter()
            .any(|entry| { entry["event"] == "request" && entry["method"] == "logout" }));
    }

    #[tokio::test]
    async fn logout_personal_checks_capability_and_hides_runtime_errors() {
        let fixture = Fixture::new(true, "oauth-personal").await;
        verify(&fixture.state, "antigravity").await.unwrap();
        fixture.set_mode("unsupported_logout");
        assert_eq!(
            logout(&fixture.state, "antigravity").await.unwrap_err(),
            SIGN_OUT_UNSUPPORTED
        );
        assert!(fixture.requests("logout").is_empty());
        assert_eq!(fixture.row().unwrap()["auth"]["status"], "authenticated");
        fixture.set_mode("logout_error");
        let error = logout(&fixture.state, "antigravity").await.unwrap_err();
        assert_eq!(error, SIGN_OUT_FAILED);
        assert!(!error.contains("secret"));
        assert_eq!(fixture.row().unwrap()["auth"]["status"], "authenticated");
    }

    #[tokio::test]
    async fn verify_personal_cancellation_stops_the_acp_process() {
        let fixture = Fixture::new(true, "oauth-personal").await;
        fixture.set_mode("hang_verify");
        let state = fixture.state.clone();
        let task = tokio::spawn(async move { verify(&state, "antigravity").await });
        let deadline = Instant::now() + Duration::from_secs(5);
        let pid = loop {
            if let Some(pid) = fixture
                .log_entries()
                .iter()
                .find_map(|entry| (entry["event"] == "start").then(|| entry["pid"].as_i64()))
                .flatten()
            {
                break pid;
            }
            assert!(Instant::now() < deadline, "fake agy did not start");
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        task.abort();
        let _ = task.await;
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            if unsafe { libc::kill(pid as i32, 0) } != 0 {
                break;
            }
            assert!(Instant::now() < deadline, "fake agy {pid} survived");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[tokio::test]
    async fn verify_personal_discards_a_result_when_settings_change() {
        let fixture = Fixture::new(true, "oauth-personal").await;
        fixture.set_mode("verify_slow");
        let state = fixture.state.clone();
        let task = tokio::spawn(async move { verify(&state, "antigravity").await });
        let deadline = Instant::now() + Duration::from_secs(5);
        while fixture.requests("session/new").is_empty() {
            assert!(Instant::now() < deadline, "fake ACP session did not start");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let name = "Changed";
        let path = format!(
            "{}:{}",
            fixture.bin.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        fixture
            .state
            .settings
            .update(
                &json!({"patch": {"providerInstances": {"antigravity": {
                    "displayName": name,
                    "driver": "antigravity",
                    "enabled": true,
                    "config": {
                        "binaryPath": fixture.agy.display().to_string(),
                        "authMethod": "oauth-personal",
                    },
                    "environment": [
                        {"name":"PATH","value":path,"sensitive":false},
                        {"name":"FAKE_AGY_MODE_FILE","value":fixture.mode.display().to_string(),"sensitive":false},
                        {"name":"FAKE_AGY_LOG","value":fixture.log.display().to_string(),"sensitive":false},
                    ],
                }}}}),
                false,
            )
            .unwrap();
        let error = task.await.unwrap().unwrap_err();
        assert_eq!(error, SETTINGS_CHANGED);
        assert!(fixture
            .row()
            .is_none_or(|row| row["auth"]["status"] != "authenticated"));
    }
}

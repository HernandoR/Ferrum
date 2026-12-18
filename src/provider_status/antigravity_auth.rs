//! Antigravity's personal Google sign-in helpers, as the reference's
//! `AntigravityDriver` code login, catalog publish and `AntigravityAuth`
//! logout define them. The auth controller owns the process and UI; this
//! module prepares its launch, verifies a finished sign-in through a fresh
//! ACP session, and signs out through ACP `logout`.
use super::acp::{AcpSession, Requests};
use super::antigravity::Session;
use super::antigravity_text::{self, CatalogFailure, TurnLaunch};
use crate::server::AppState;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

const LOGOUT_TIMEOUT: Duration = Duration::from_secs(90);
const SETTINGS_UNREADABLE: &str = "Could not read the server settings.";
const INSTANCE_UNAVAILABLE: &str = "This provider instance is no longer available.";
const UNSUPPORTED_DRIVER: &str = "This provider does not support sign-in in T3 Code.";
const SIGN_IN_DISABLED: &str = "Enable Antigravity before signing in.";
const SIGN_OUT_DISABLED: &str = "Enable Antigravity before signing out.";
const PERSONAL_ONLY: &str =
    "Google sign-in is only available when Antigravity uses your Google account.";
const SIGN_IN_FAILED: &str = "Google sign-in failed. Start sign-in again.";
const SIGN_OUT_FAILED: &str = "Antigravity sign-out failed. Try again.";
const SIGN_OUT_TIMED_OUT: &str = "Antigravity sign-out timed out.";
const SIGN_OUT_UNSUPPORTED: &str =
    "This Antigravity version does not support sign-out. Update the provider.";
const SETTINGS_CHANGED: &str =
    "This Antigravity provider was changed while the operation was running. Try again.";

/// The configured instance, after checking what personal Google sign-in
/// requires: an enabled Antigravity instance allowed by policy and using
/// `oauth-personal`.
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
    let method = instance.config["authMethod"]
        .as_str()
        .unwrap_or("oauth-personal");
    if method != "oauth-personal" {
        return Err(PERSONAL_ONLY.to_owned());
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

/// The launch for `agy acp --login`: the base ACP launch, which the caller
/// extends with `--login`.
pub(crate) async fn personal_launch(state: &Arc<AppState>, id: &str) -> Result<TurnLaunch, String> {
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

/// Verify a finished Google sign-in with a fresh ACP session/new and publish
/// the signed-in models and status.
pub(crate) async fn verify_personal(state: &Arc<AppState>, id: &str) -> Result<(), String> {
    let instance = ready_instance(state, id, false)?;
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
        Err(CatalogFailure::SignIn) => {
            let mut session = Session {
                fingerprint: current.fingerprint.clone(),
                ..Default::default()
            };
            session.sign_in_required();
            apply_session(state, &current, session).await;
            Err(SIGN_IN_FAILED.to_owned())
        }
        Err(CatalogFailure::Detail(_)) => Err(SIGN_IN_FAILED.to_owned()),
    }
}

/// Sign out through a fresh ACP initialize and `logout` request, then clear
/// the published account and publish the signed-out status.
pub(crate) async fn logout_personal(state: &Arc<AppState>, id: &str) -> Result<(), String> {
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
        let launch = personal_launch(&fixture.state, "antigravity")
            .await
            .unwrap();
        assert_eq!(launch.program, fixture.agy.display().to_string());
        assert_eq!(launch.args[0], "acp");
        assert!(!launch.args.iter().any(|arg| arg == "--login"));
        assert_eq!(launch.args[launch.args.len() - 1], "antigravity-acp");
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
    async fn personal_helpers_reject_disabled_and_non_personal_instances() {
        let disabled = Fixture::new(false, "oauth-personal").await;
        assert_eq!(
            launch_error(personal_launch(&disabled.state, "antigravity").await),
            SIGN_IN_DISABLED
        );
        assert_eq!(
            verify_personal(&disabled.state, "antigravity")
                .await
                .unwrap_err(),
            SIGN_IN_DISABLED
        );
        assert_eq!(
            logout_personal(&disabled.state, "antigravity")
                .await
                .unwrap_err(),
            SIGN_OUT_DISABLED
        );
        assert!(disabled.log_entries().is_empty());
        let business = Fixture::new(true, "oauth-business").await;
        for error in [
            launch_error(personal_launch(&business.state, "antigravity").await),
            verify_personal(&business.state, "antigravity")
                .await
                .unwrap_err(),
            logout_personal(&business.state, "antigravity")
                .await
                .unwrap_err(),
        ] {
            assert_eq!(error, PERSONAL_ONLY);
        }
        assert!(business.log_entries().is_empty());
    }

    #[tokio::test]
    async fn verify_personal_publishes_signed_in_models_and_status() {
        let fixture = Fixture::new(true, "oauth-personal").await;
        verify_personal(&fixture.state, "antigravity")
            .await
            .unwrap();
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
            let error = verify_personal(&fixture.state, "antigravity")
                .await
                .unwrap_err();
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
        verify_personal(&fixture.state, "antigravity")
            .await
            .unwrap();
        fixture.set_mode("logout_ok");
        logout_personal(&fixture.state, "antigravity")
            .await
            .unwrap();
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
        verify_personal(&fixture.state, "antigravity")
            .await
            .unwrap();
        fixture.set_mode("unsupported_logout");
        assert_eq!(
            logout_personal(&fixture.state, "antigravity")
                .await
                .unwrap_err(),
            SIGN_OUT_UNSUPPORTED
        );
        assert!(fixture.requests("logout").is_empty());
        assert_eq!(fixture.row().unwrap()["auth"]["status"], "authenticated");
        fixture.set_mode("logout_error");
        let error = logout_personal(&fixture.state, "antigravity")
            .await
            .unwrap_err();
        assert_eq!(error, SIGN_OUT_FAILED);
        assert!(!error.contains("secret"));
        assert_eq!(fixture.row().unwrap()["auth"]["status"], "authenticated");
    }

    #[tokio::test]
    async fn verify_personal_cancellation_stops_the_acp_process() {
        let fixture = Fixture::new(true, "oauth-personal").await;
        fixture.set_mode("hang_verify");
        let state = fixture.state.clone();
        let task = tokio::spawn(async move { verify_personal(&state, "antigravity").await });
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
        let task = tokio::spawn(async move { verify_personal(&state, "antigravity").await });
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

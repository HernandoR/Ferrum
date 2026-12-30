//! Provider CLI installation (`provider.install.*`), as the reference's
//! `VendorCliInstallation` and `ProviderInstallation` services
//! (`apps/server/src/provider/VendorCliInstallation.ts` and
//! `providerInstallation.ts`).
//!
//! Claude Code, Codex and Antigravity use their vendors'
//! install scripts here: one install may run per driver, shared by every
//! instance of it, and its state is published to subscribers as it moves
//! through verifying, downloading, verifying and a terminal phase. The fixed
//! scripts live in [`vendor`].

pub(crate) mod antigravity;
pub(crate) mod claude;
pub(crate) mod codex;
pub(crate) mod vendor;

use crate::provider_auth::flow::SetupError;
use crate::provider_status::ProcessEnv;
use crate::rpc_protocol::Reply;
use crate::server::AppState;
use futures_util::future::BoxFuture;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{broadcast, watch};

const CLAUDE: &str = "claudeAgent";
const CODEX: &str = "codex";
const ANTIGRAVITY: &str = "antigravity";
const CUSTOM_EXECUTABLE: &str =
    "This instance uses a custom executable. Clear its binary path to manage installation in T3 Code.";
const CANNOT_REMOVE: &str =
    "T3 Code did not install this CLI, so it cannot remove it. Use the vendor's uninstall steps.";

/// A `verifying` transition passed to the vendor installer.
type Verifying = Box<dyn FnOnce() + Send>;
/// Runs one Claude vendor install with an environment that already has the
/// vendor CLI folder on PATH.
type InstallFuture = BoxFuture<'static, Result<(String, String), String>>;
type Installer = Arc<dyn Fn(ProcessEnv, Verifying) -> InstallFuture + Send + Sync>;
#[cfg(test)]
type RefreshHook = Arc<dyn Fn(&Arc<AppState>) + Send + Sync>;

fn claude_installer() -> Installer {
    Arc::new(|env, verifying| Box::pin(async move { claude::install(&env, verifying).await }))
}

fn codex_installer() -> Installer {
    Arc::new(|env, verifying| Box::pin(async move { codex::install(&env, verifying).await }))
}

fn antigravity_installer() -> Installer {
    Arc::new(|env, verifying| Box::pin(async move { antigravity::install(&env, verifying).await }))
}

fn idle_state(driver: &str) -> Value {
    json!({
        "driver":driver,"operationId":null,"phase":"idle",
        "downloadedBytes":0,"totalBytes":null,"version":null,
        "installedVersion":null,"canRemove":false,"message":null
    })
}

fn is_terminal(state: &Value) -> bool {
    matches!(
        state["phase"].as_str(),
        Some("succeeded" | "failed" | "cancelled")
    )
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

fn merge(state: &mut Value, patch: Value) {
    if let (Some(state), Value::Object(patch)) = (state.as_object_mut(), patch) {
        for (key, value) in patch {
            state.insert(key, value);
        }
    }
}

struct Running {
    operation_id: String,
    env: ProcessEnv,
    cancel: watch::Sender<bool>,
    done: watch::Sender<bool>,
}

struct Inner {
    state: Value,
    changes: broadcast::Sender<Value>,
    running: Option<Running>,
}

struct Watch {
    current: Value,
    changes: broadcast::Receiver<Value>,
}

/// One driver's shared installation state and its running operation.
#[derive(Clone)]
struct DriverInstall {
    driver: &'static str,
    display: &'static str,
    inner: Arc<Mutex<Inner>>,
    gate: Arc<tokio::sync::Mutex<()>>,
    installer: Installer,
    #[cfg(test)]
    test_installer: Arc<Mutex<Option<Installer>>>,
    #[cfg(test)]
    refresh_hook: Arc<Mutex<Option<RefreshHook>>>,
}

impl DriverInstall {
    fn new(driver: &'static str, display: &'static str, installer: Installer) -> Self {
        let (changes, _) = broadcast::channel(64);
        Self {
            driver,
            display,
            inner: Arc::new(Mutex::new(Inner {
                state: idle_state(driver),
                changes,
                running: None,
            })),
            gate: Arc::default(),
            installer,
            #[cfg(test)]
            test_installer: Arc::default(),
            #[cfg(test)]
            refresh_hook: Arc::default(),
        }
    }

    fn active_installer(&self) -> Installer {
        #[cfg(test)]
        if let Some(installer) = lock(&self.test_installer).clone() {
            return installer;
        }
        self.installer.clone()
    }

    fn current(&self) -> Value {
        lock(&self.inner).state.clone()
    }

    fn watch(&self) -> Watch {
        let inner = lock(&self.inner);
        Watch {
            current: inner.state.clone(),
            changes: inner.changes.subscribe(),
        }
    }

    fn update(&self, operation_id: &str, patch: Value) -> bool {
        let mut inner = lock(&self.inner);
        if inner.state["operationId"].as_str() != Some(operation_id) {
            return false;
        }
        merge(&mut inner.state, patch);
        let _ = inner.changes.send(inner.state.clone());
        true
    }

    async fn start(&self, env: ProcessEnv, app: Weak<AppState>) -> Result<Value, SetupError> {
        let _permit = self.gate.lock().await;
        let operation_id = uuid::Uuid::new_v4().to_string();
        let (next, cancel, done) = {
            let mut inner = lock(&self.inner);
            if let Some(active) = &inner.running {
                // A published result frees the driver; the old task only has
                // bookkeeping left.
                if !is_terminal(&inner.state) {
                    if active.env != env {
                        return Err(SetupError::new(
                            "install",
                            format!(
                                "Another {} install is running on this computer. Try again when it finishes.",
                                self.display
                            ),
                        ));
                    }
                    return Ok(inner.state.clone());
                }
            }
            let mut next = idle_state(self.driver);
            next["operationId"] = json!(operation_id);
            next["phase"] = json!("verifying");
            next["message"] = json!(format!("Checking for {}.", self.display));
            inner.state = next.clone();
            let _ = inner.changes.send(next.clone());
            let (cancel_tx, cancel_rx) = watch::channel(false);
            let (done_tx, _) = watch::channel(false);
            inner.running = Some(Running {
                operation_id: operation_id.clone(),
                env: env.clone(),
                cancel: cancel_tx,
                done: done_tx.clone(),
            });
            (next, cancel_rx, done_tx)
        };
        let driver = self.clone();
        tokio::spawn(async move {
            driver
                .run_install(operation_id, env, app, cancel, done)
                .await;
        });
        Ok(next)
    }

    async fn run_install(
        &self,
        operation_id: String,
        env: ProcessEnv,
        app: Weak<AppState>,
        mut cancel: watch::Receiver<bool>,
        done: watch::Sender<bool>,
    ) {
        // The vendor installer checks for an existing CLI before running its
        // script; publish the installing state, then let its verifying callback
        // move to the post-script check.
        self.update(
            &operation_id,
            json!({"phase":"downloading","message":format!("Running the {} installer.", self.display)}),
        );
        let installer = self.active_installer();
        let driver = self.clone();
        let verifying_op = operation_id.clone();
        let display = self.display;
        let verifying: Verifying = Box::new(move || {
            driver.update(
                &verifying_op,
                json!({"phase":"verifying","message":format!("Checking the new {display} CLI.")}),
            );
        });
        let outcome = {
            // Keep vendor installs and in-place updates out of running turns.
            // Cancellation must also interrupt the wait for a driver lease.
            let install = async {
                let gate = app
                    .upgrade()
                    .map(|state| state.local.installation_gate(self.driver));
                let _exclusive = match gate {
                    Some(gate) => Some(gate.write_owned().await),
                    None => None,
                };
                installer(env, verifying).await
            };
            tokio::pin!(install);
            tokio::select! {
                biased;
                _ = wait_cancelled(&mut cancel) => Outcome::Cancelled,
                result = &mut install => match result {
                    Ok((executable_path, version)) => Outcome::Succeeded {
                        executable_path,
                        version,
                    },
                    Err(detail) => Outcome::Failed(detail),
                },
            }
        };
        let mut succeeded = false;
        match outcome {
            Outcome::Succeeded {
                executable_path,
                version,
            } => {
                let version = if version.is_empty() {
                    Value::Null
                } else {
                    json!(version)
                };
                succeeded = self.update(
                    &operation_id,
                    json!({
                        "phase":"succeeded","source":"local",
                        "executablePath":executable_path,
                        "installedVersion":version.clone(),"version":version,
                        "message":Value::Null
                    }),
                );
            }
            Outcome::Failed(detail) => {
                let message = if detail.is_empty() {
                    json!(format!("Could not install {}.", self.display))
                } else {
                    json!(detail)
                };
                self.update(&operation_id, json!({"phase":"failed","message":message}));
            }
            Outcome::Cancelled => {
                self.update(
                    &operation_id,
                    json!({"phase":"cancelled","message":"Installation cancelled."}),
                );
            }
        }
        {
            let mut inner = lock(&self.inner);
            if inner
                .running
                .as_ref()
                .is_some_and(|running| running.operation_id == operation_id)
            {
                inner.running = None;
            }
        }
        done.send_replace(true);
        if succeeded {
            self.refresh_after_install(&app).await;
        }
    }

    async fn refresh_after_install(&self, app: &Weak<AppState>) {
        let Some(state) = app.upgrade() else {
            return;
        };
        #[cfg(test)]
        {
            let hook = lock(&self.refresh_hook).clone();
            if let Some(hook) = hook {
                hook(&state);
                return;
            }
        }
        refresh_driver_instances(&state, self.driver).await;
    }

    async fn cancel(&self, operation_id: &str) -> Result<Value, SetupError> {
        let waiting = {
            let inner = lock(&self.inner);
            if let Some(active) = inner
                .running
                .as_ref()
                .filter(|running| running.operation_id == operation_id)
            {
                let done = active.done.subscribe();
                active.cancel.send_replace(true);
                Some(done)
            } else {
                if inner.state["operationId"].as_str() != Some(operation_id) {
                    return Err(SetupError::new(
                        "cancel",
                        "This installation is no longer current. Refresh its status before cancelling.",
                    ));
                }
                None
            }
        };
        if let Some(mut done) = waiting {
            loop {
                if *done.borrow() {
                    break;
                }
                if done.changed().await.is_err() {
                    break;
                }
            }
        }
        Ok(self.current())
    }
}

enum Outcome {
    Succeeded {
        executable_path: String,
        version: String,
    },
    Failed(String),
    Cancelled,
}

async fn wait_cancelled(cancel: &mut watch::Receiver<bool>) {
    if *cancel.borrow() {
        return;
    }
    loop {
        if cancel.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
        if *cancel.borrow() {
            return;
        }
    }
}

/// The server's vendor CLI installation controller (`provider.install.*`).
pub(crate) struct ProviderInstall {
    claude: DriverInstall,
    codex: DriverInstall,
    antigravity: DriverInstall,
}

impl Default for ProviderInstall {
    fn default() -> Self {
        Self {
            claude: DriverInstall::new(CLAUDE, "Claude Code", claude_installer()),
            codex: DriverInstall::new(CODEX, "Codex", codex_installer()),
            antigravity: DriverInstall::new(ANTIGRAVITY, "Antigravity", antigravity_installer()),
        }
    }
}

impl ProviderInstall {
    #[cfg(test)]
    pub(crate) fn set_test_installer(&self, installer: Installer) {
        *lock(&self.claude.test_installer) = Some(installer);
    }

    #[cfg(test)]
    pub(crate) fn set_test_refresh(&self, hook: RefreshHook) {
        *lock(&self.claude.refresh_hook) = Some(hook);
    }

    #[cfg(test)]
    pub(crate) fn set_test_codex_installer(&self, installer: Installer) {
        *lock(&self.codex.test_installer) = Some(installer);
    }

    #[cfg(test)]
    pub(crate) fn set_test_codex_refresh(&self, hook: RefreshHook) {
        *lock(&self.codex.refresh_hook) = Some(hook);
    }

    #[cfg(test)]
    pub(crate) fn set_test_antigravity_installer(&self, installer: Installer) {
        *lock(&self.antigravity.test_installer) = Some(installer);
    }

    #[cfg(test)]
    pub(crate) fn set_test_antigravity_refresh(&self, hook: RefreshHook) {
        *lock(&self.antigravity.refresh_hook) = Some(hook);
    }
}

/// The ids of all instances of `driver` in `settings`, including the default
/// instance when it has no settings entry.
fn driver_instance_ids(state: &AppState, driver: &str, settings: &Value) -> Vec<String> {
    let rows = crate::server_config::providers::list_with(
        &state.config_started_at,
        |driver| state.settings.policy.provider_denial(driver),
        |_| None,
        settings,
        &Value::Null,
        &crate::model_manifest::BUNDLED,
        |_, row| row,
    );
    rows.as_array()
        .into_iter()
        .flatten()
        .filter(|row| row["driver"] == driver)
        .filter_map(|row| row["instanceId"].as_str().map(str::to_owned))
        .collect()
}

/// The ids of all Claude Code instances in `settings`.
#[cfg(test)]
pub(crate) fn claude_instance_ids(state: &AppState, settings: &Value) -> Vec<String> {
    driver_instance_ids(state, CLAUDE, settings)
}

/// Refresh every instance of `driver` after a successful vendor install, as
/// the reference's install watcher does for its driver.
async fn refresh_driver_instances(state: &Arc<AppState>, driver: &str) {
    let Ok(settings) = state.settings.internal() else {
        return;
    };
    let ids = driver_instance_ids(state, driver, &settings);
    if driver == CLAUDE {
        for id in &ids {
            crate::provider_status::claude::invalidate_capabilities(&state.provider_status, id);
        }
    }
    for id in ids {
        crate::provider_status::refresh(state, Some(&id)).await;
    }
}

/// Answer a `provider.install.*` call for a Claude Code, Codex (existing CLI)
/// or Antigravity instance, as the reference's `ProviderInstallation` does.
/// `None` for every other driver, whose existing answers stay in `crate::rpc`.
/// `send` streams a subscription's states.
pub(crate) async fn rpc<F, Fut>(
    state: &Arc<AppState>,
    method: &str,
    params: &Value,
    send: F,
) -> Option<Reply>
where
    F: Fn(Value) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let operation = method.strip_prefix("provider.install.")?;
    let route_operation = match operation {
        "start" => "install",
        "cancel" => "cancel-install",
        "subscribe" => "observe-install",
        "remove" => "remove-install",
        _ => return None,
    };
    let instance_id = params["instanceId"].as_str()?;
    let Ok(settings) = state.settings.internal() else {
        return None;
    };
    let entry = settings["providerInstances"].get(instance_id);
    let driver = entry
        .and_then(|entry| entry["driver"].as_str())
        .unwrap_or(instance_id);
    let install = match driver {
        CLAUDE => &state.provider_install.claude,
        CODEX => &state.provider_install.codex,
        ANTIGRAVITY => &state.provider_install.antigravity,
        _ => return None,
    };
    let config = entry
        .map(|entry| entry["config"].clone())
        .filter(|config| !config.is_null())
        .unwrap_or_else(|| json!({}));
    let valid = match driver {
        CLAUDE => valid_claude_config(&config),
        CODEX => valid_codex_config(&config),
        ANTIGRAVITY => valid_antigravity_config(&config),
        _ => false,
    };
    if !valid {
        return Some(Reply::Failure(
            SetupError::new(
                route_operation,
                "The provider instance configuration is invalid.",
            )
            .reply(instance_id),
        ));
    }
    let binary_path = config["binaryPath"].as_str().unwrap_or("").trim();
    let custom = match driver {
        CLAUDE => !binary_path.is_empty() && binary_path != "claude",
        CODEX => !binary_path.is_empty() && binary_path != "codex",
        ANTIGRAVITY => !binary_path.is_empty(),
        _ => false,
    };
    if matches!(operation, "start" | "remove") && custom {
        return Some(Reply::Failure(
            SetupError::new(route_operation, CUSTOM_EXECUTABLE).reply(instance_id),
        ));
    }
    let reply = match operation {
        "subscribe" => subscribe(install, send).await,
        "start" => {
            let environment = instance_environment(entry);
            let env = vendor::with_vendor_paths(&crate::provider_status::base_env(&environment));
            match install.start(env, Arc::downgrade(state)).await {
                Ok(value) => Reply::Success(value),
                Err(error) => Reply::Failure(error.reply(instance_id)),
            }
        }
        "cancel" => {
            let operation_id = params["operationId"].as_str().unwrap_or_default();
            match install.cancel(operation_id).await {
                Ok(value) => Reply::Success(value),
                Err(error) => Reply::Failure(error.reply(instance_id)),
            }
        }
        "remove" => {
            Reply::Failure(SetupError::new("remove-install", CANNOT_REMOVE).reply(instance_id))
        }
        _ => return None,
    };
    Some(reply)
}

fn valid_claude_config(config: &Value) -> bool {
    valid_vendor_config(
        config,
        &[
            "binaryPath",
            "homePath",
            "launchArgs",
            "autoCompactWindow",
            "idleCompaction",
        ],
        &["enabled"],
        &["customModels"],
    )
}

fn valid_codex_config(config: &Value) -> bool {
    valid_vendor_config(
        config,
        &[
            "binaryPath",
            "homePath",
            "shadowHomePath",
            "launchArgs",
            "setupMode",
        ],
        &["enabled"],
        &["customModels"],
    )
}

fn valid_antigravity_config(config: &Value) -> bool {
    valid_vendor_config(
        config,
        &[
            "binaryPath",
            "authMethod",
            "apiKey",
            "gcpProject",
            "gcpLocation",
        ],
        &["enabled"],
        &[],
    )
}

fn valid_vendor_config(
    config: &Value,
    strings: &[&str],
    booleans: &[&str],
    arrays: &[&str],
) -> bool {
    let Value::Object(config) = config else {
        return false;
    };
    for key in strings {
        if config.get(*key).is_some_and(|value| !value.is_string()) {
            return false;
        }
    }
    for key in booleans {
        if config.get(*key).is_some_and(|value| !value.is_boolean()) {
            return false;
        }
    }
    for key in arrays {
        if config.get(*key).is_some_and(|value| !value.is_array()) {
            return false;
        }
    }
    true
}

fn instance_environment(entry: Option<&Value>) -> Vec<(String, String)> {
    entry
        .and_then(|entry| entry["environment"].as_array())
        .into_iter()
        .flatten()
        .filter_map(|variable| {
            Some((
                variable["name"].as_str()?.to_owned(),
                variable["value"].as_str()?.to_owned(),
            ))
        })
        .collect()
}

async fn subscribe<F, Fut>(driver: &DriverInstall, send: F) -> Reply
where
    F: Fn(Value) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let Watch {
        current,
        mut changes,
    } = driver.watch();
    send(json!([current])).await;
    loop {
        match changes.recv().await {
            Ok(next) => send(json!([next])).await,
            Err(broadcast::error::RecvError::Lagged(_)) => send(json!([driver.current()])).await,
            Err(broadcast::error::RecvError::Closed) => return std::future::pending().await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::mpsc;

    const IDLE: &str = "idle";

    async fn fixture() -> (tempfile::TempDir, Arc<AppState>) {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(&dir.path().join("home"), Vec::new())
            .await
            .unwrap();
        state
            .settings
            .update(
                &json!({"patch":{"providerInstances":{
                    "claudeAgent": {"driver":"claudeAgent","enabled":true,"config":{}},
                    "claudeSame": {"driver":"claudeAgent","enabled":true,"config":{}},
                    "claudeWork": {
                        "driver":"claudeAgent","enabled":true,"config":{},
                        "environment":[{"name":"CLAUDE_TEST_ENV","value":"work","sensitive":false}]
                    },
                    "claudeCustom": {
                        "driver":"claudeAgent","enabled":true,
                        "config":{"binaryPath":"/opt/claude/bin/claude"}
                    },
                    "claudeInvalid": {
                        "driver":"claudeAgent","enabled":true,
                        "config":{"binaryPath":123}
                    },
                    "codex": {"driver":"codex","enabled":true,"config":{}},
                    "codexManaged": {
                        "driver":"codex","enabled":true,
                        "config":{"setupMode":"managed"}
                    },
                    "codexCustom": {
                        "driver":"codex","enabled":true,
                        "config":{"binaryPath":"/opt/codex/bin/codex"}
                    },
                    "codexInvalid": {
                        "driver":"codex","enabled":true,
                        "config":{"binaryPath":123}
                    },
                    "antigravity": {"driver":"antigravity","enabled":true,"config":{}},
                    "antigravityCustom": {
                        "driver":"antigravity","enabled":true,
                        "config":{"binaryPath":"/opt/agy/bin/agy"}
                    },
                    "antigravityInvalid": {
                        "driver":"antigravity","enabled":true,
                        "config":{"binaryPath":123}
                    }
                }}}),
                false,
            )
            .unwrap();
        (dir, state)
    }

    fn installer(
        f: impl Fn(ProcessEnv, Verifying) -> InstallFuture + Send + Sync + 'static,
    ) -> Installer {
        Arc::new(f)
    }

    fn immediate_installer(
        result: Result<(String, String), String>,
        call_verifying: bool,
    ) -> Installer {
        let result = Arc::new(Mutex::new(Some(result)));
        installer(move |_env, verifying| {
            let result = result.clone();
            Box::pin(async move {
                let result = lock(&result).take().expect("installer runs once");
                if call_verifying {
                    verifying();
                }
                result
            })
        })
    }

    async fn call(state: &Arc<AppState>, method: &str, params: Value) -> Reply {
        rpc(state, method, &params, |_| async {})
            .await
            .expect("Claude install route")
    }

    fn assert_setup_error(reply: Reply, instance_id: &str, operation: &str, detail: &str) {
        let Reply::Failure(reason) = reply else {
            panic!("expected a ProviderSetupError failure, got {reply:?}");
        };
        assert_eq!(
            reason,
            json!({"_tag":"Fail","error":{
                "_tag":"ProviderSetupError","instanceId":instance_id,
                "operation":operation,"detail":detail
            }})
        );
    }

    fn success(reply: Reply) -> Value {
        match reply {
            Reply::Success(value) => value,
            Reply::Failure(reason) => panic!("expected success, got {reason}"),
            Reply::Chunk(values) => panic!("expected success, got chunk {values}"),
        }
    }

    async fn wait_state(state: &Arc<AppState>, phase: &str) -> Value {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let current = state.provider_install.claude.current();
            if current["phase"] == phase {
                return current;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for {phase}, last state {current}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn wait_until(mut ready: impl FnMut() -> bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !ready() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for condition"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn refresh_recorder() -> (Arc<Mutex<Vec<String>>>, RefreshHook) {
        refresh_recorder_for(CLAUDE)
    }

    fn refresh_recorder_for(driver: &'static str) -> (Arc<Mutex<Vec<String>>>, RefreshHook) {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let calls = seen.clone();
        (
            seen,
            Arc::new(move |state: &Arc<AppState>| {
                let settings = state.settings.internal().unwrap();
                *lock(&calls) = driver_instance_ids(state, driver, &settings);
            }),
        )
    }

    async fn wait_driver_state(state: &Arc<AppState>, driver: &str, phase: &str) -> Value {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let current = match driver {
                CLAUDE => state.provider_install.claude.current(),
                CODEX => state.provider_install.codex.current(),
                ANTIGRAVITY => state.provider_install.antigravity.current(),
                _ => panic!("unknown driver {driver}"),
            };
            if current["phase"] == phase {
                return current;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for {driver} {phase}, last state {current}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn start_publishes_live_states_and_refreshes_all_claude_instances() {
        let (_dir, state) = fixture().await;
        state
            .provider_install
            .set_test_installer(immediate_installer(
                Ok(("/home/user/.local/bin/claude".into(), "2.1.400".into())),
                true,
            ));
        let (refreshed, hook) = refresh_recorder();
        state.provider_install.set_test_refresh(hook);

        let (tx, mut rx) = mpsc::unbounded_channel();
        let sub_state = state.clone();
        let subscription = tokio::spawn(async move {
            let send = move |values: Value| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(values);
                }
            };
            crate::provider_install::rpc(
                &sub_state,
                "provider.install.subscribe",
                &json!({"instanceId":"claudeAgent"}),
                send,
            )
            .await
        });
        let first = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            first,
            json!([{
                "driver":"claudeAgent","operationId":null,"phase":IDLE,
                "downloadedBytes":0,"totalBytes":null,"version":null,
                "installedVersion":null,"canRemove":false,"message":null
            }])
        );

        let started = success(
            call(
                &state,
                "provider.install.start",
                json!({"instanceId":"claudeAgent"}),
            )
            .await,
        );
        let operation_id = started["operationId"].as_str().unwrap().to_owned();
        assert_eq!(started["phase"], "verifying");
        assert_eq!(started["message"], "Checking for Claude Code.");
        assert_eq!(started["driver"], "claudeAgent");

        let mut phases = vec![first[0]["phase"].as_str().unwrap().to_owned()];
        while phases.last().map(String::as_str) != Some("succeeded") {
            let next = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("state change")
                .expect("subscription open");
            let state_value = &next[0];
            assert_eq!(state_value["operationId"], json!(operation_id));
            phases.push(state_value["phase"].as_str().unwrap().to_owned());
            if state_value["phase"] == "succeeded" {
                assert_eq!(state_value["version"], "2.1.400");
                assert_eq!(state_value["installedVersion"], "2.1.400");
                assert_eq!(
                    state_value["executablePath"],
                    "/home/user/.local/bin/claude"
                );
                assert_eq!(state_value["source"], "local");
                assert_eq!(state_value["message"], Value::Null);
                assert_eq!(state_value["canRemove"], false);
            }
        }
        assert_eq!(
            phases,
            vec!["idle", "verifying", "downloading", "verifying", "succeeded"]
        );
        let done = wait_state(&state, "succeeded").await;
        assert_eq!(done["operationId"], json!(operation_id));

        wait_until(|| lock(&refreshed).len() >= 4).await;
        let ids = lock(&refreshed).clone();
        for id in ["claudeAgent", "claudeSame", "claudeWork", "claudeCustom"] {
            assert!(
                ids.contains(&id.to_owned()),
                "missing refresh for {id}: {ids:?}"
            );
        }
        assert!(
            !ids.contains(&"codex".to_owned()),
            "refreshed codex: {ids:?}"
        );
        subscription.abort();
    }

    #[tokio::test]
    async fn already_installed_cli_succeeds_without_verifying_callback_and_nulls_version() {
        let (_dir, state) = fixture().await;
        state
            .provider_install
            .set_test_installer(immediate_installer(
                Ok(("/usr/local/bin/claude".into(), String::new())),
                false,
            ));
        let reply = success(
            call(
                &state,
                "provider.install.start",
                json!({"instanceId":"claudeAgent"}),
            )
            .await,
        );
        let operation_id = reply["operationId"].as_str().unwrap().to_owned();
        let done = wait_state(&state, "succeeded").await;
        assert_eq!(done["operationId"], json!(operation_id));
        assert_eq!(done["version"], Value::Null);
        assert_eq!(done["installedVersion"], Value::Null);
        assert_eq!(done["executablePath"], "/usr/local/bin/claude");
        assert_eq!(done["source"], "local");
    }

    #[tokio::test]
    async fn install_failure_marks_failed_with_sanitized_detail() {
        let (_dir, state) = fixture().await;
        let detail = "The Claude Code installer failed (exit code 3).";
        state
            .provider_install
            .set_test_installer(immediate_installer(Err(detail.into()), false));
        let (refreshed, hook) = refresh_recorder();
        state.provider_install.set_test_refresh(hook);
        let started = success(
            call(
                &state,
                "provider.install.start",
                json!({"instanceId":"claudeAgent"}),
            )
            .await,
        );
        let operation_id = started["operationId"].as_str().unwrap().to_owned();
        let failed = wait_state(&state, "failed").await;
        assert_eq!(failed["operationId"], json!(operation_id));
        assert_eq!(failed["message"], detail);
        assert_eq!(failed["version"], Value::Null);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(lock(&refreshed).is_empty());
    }

    #[tokio::test]
    async fn cancel_stops_running_install_and_rejects_stale_operations() {
        let (_dir, state) = fixture().await;
        let started = Arc::new(tokio::sync::Notify::new());
        let dropped = Arc::new(AtomicBool::new(false));
        let started_for_installer = started.clone();
        let dropped_for_installer = dropped.clone();
        state
            .provider_install
            .set_test_installer(installer(move |_env, _verifying| {
                let started = started_for_installer.clone();
                let dropped = dropped_for_installer.clone();
                Box::pin(async move {
                    struct Guard(Arc<AtomicBool>);
                    impl Drop for Guard {
                        fn drop(&mut self) {
                            self.0.store(true, Ordering::SeqCst);
                        }
                    }
                    let _guard = Guard(dropped);
                    started.notify_one();
                    std::future::pending::<Result<(String, String), String>>().await
                })
            }));
        let reply = success(
            call(
                &state,
                "provider.install.start",
                json!({"instanceId":"claudeAgent"}),
            )
            .await,
        );
        let operation_id = reply["operationId"].as_str().unwrap().to_owned();
        tokio::time::timeout(Duration::from_secs(5), started.notified())
            .await
            .expect("install future polled");

        assert_setup_error(
            call(
                &state,
                "provider.install.cancel",
                json!({"instanceId":"claudeAgent","operationId":"other"}),
            )
            .await,
            "claudeAgent",
            "cancel",
            "This installation is no longer current. Refresh its status before cancelling.",
        );
        assert!(!dropped.load(Ordering::SeqCst));

        let cancelled = success(
            call(
                &state,
                "provider.install.cancel",
                json!({"instanceId":"claudeAgent","operationId":operation_id}),
            )
            .await,
        );
        assert_eq!(cancelled["operationId"], json!(operation_id));
        assert_eq!(cancelled["phase"], "cancelled");
        assert_eq!(cancelled["message"], "Installation cancelled.");
        assert!(dropped.load(Ordering::SeqCst));

        let again = success(
            call(
                &state,
                "provider.install.cancel",
                json!({"instanceId":"claudeAgent","operationId":operation_id}),
            )
            .await,
        );
        assert_eq!(again["phase"], "cancelled");
    }

    #[tokio::test]
    async fn same_environment_joins_and_other_environment_is_refused() {
        let (_dir, state) = fixture().await;
        let started = Arc::new(tokio::sync::Notify::new());
        let installs = Arc::new(AtomicUsize::new(0));
        let started_for_installer = started.clone();
        let installs_for_installer = installs.clone();
        state
            .provider_install
            .set_test_installer(installer(move |_env, _verifying| {
                installs_for_installer.fetch_add(1, Ordering::SeqCst);
                let started = started_for_installer.clone();
                Box::pin(async move {
                    started.notify_one();
                    std::future::pending::<Result<(String, String), String>>().await
                })
            }));
        let first = success(
            call(
                &state,
                "provider.install.start",
                json!({"instanceId":"claudeAgent"}),
            )
            .await,
        );
        let operation_id = first["operationId"].as_str().unwrap().to_owned();
        tokio::time::timeout(Duration::from_secs(5), started.notified())
            .await
            .expect("install future polled");

        let joined = success(
            call(
                &state,
                "provider.install.start",
                json!({"instanceId":"claudeSame"}),
            )
            .await,
        );
        assert_eq!(joined["operationId"], json!(operation_id));
        assert_eq!(installs.load(Ordering::SeqCst), 1);

        assert_setup_error(
            call(
                &state,
                "provider.install.start",
                json!({"instanceId":"claudeWork"}),
            )
            .await,
            "claudeWork",
            "install",
            "Another Claude Code install is running on this computer. Try again when it finishes.",
        );
        assert_eq!(installs.load(Ordering::SeqCst), 1);
        assert_eq!(
            state.provider_install.claude.current()["operationId"],
            json!(operation_id)
        );

        let cancelled = success(
            call(
                &state,
                "provider.install.cancel",
                json!({"instanceId":"claudeAgent","operationId":operation_id}),
            )
            .await,
        );
        assert_eq!(cancelled["phase"], "cancelled");
    }

    #[tokio::test]
    async fn custom_binary_and_invalid_config_are_refused_without_installing() {
        let (_dir, state) = fixture().await;
        let installs = Arc::new(AtomicUsize::new(0));
        let installs_for_installer = installs.clone();
        state
            .provider_install
            .set_test_installer(installer(move |_env, _verifying| {
                installs_for_installer.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Err("must not run".into()) })
            }));
        assert_eq!(state.provider_install.claude.current()["phase"], IDLE);
        assert_setup_error(
            call(
                &state,
                "provider.install.start",
                json!({"instanceId":"claudeCustom"}),
            )
            .await,
            "claudeCustom",
            "install",
            CUSTOM_EXECUTABLE,
        );
        assert_setup_error(
            call(
                &state,
                "provider.install.remove",
                json!({"instanceId":"claudeCustom"}),
            )
            .await,
            "claudeCustom",
            "remove-install",
            CUSTOM_EXECUTABLE,
        );
        assert_setup_error(
            call(
                &state,
                "provider.install.start",
                json!({"instanceId":"claudeInvalid"}),
            )
            .await,
            "claudeInvalid",
            "install",
            "The provider instance configuration is invalid.",
        );
        assert_eq!(installs.load(Ordering::SeqCst), 0);
        assert_eq!(state.provider_install.claude.current()["phase"], IDLE);
    }

    #[tokio::test]
    async fn remove_reports_the_vendor_route_cannot_remove() {
        let (_dir, state) = fixture().await;
        assert_setup_error(
            call(
                &state,
                "provider.install.remove",
                json!({"instanceId":"claudeAgent"}),
            )
            .await,
            "claudeAgent",
            "remove-install",
            CANNOT_REMOVE,
        );
        assert_eq!(state.provider_install.claude.current()["phase"], IDLE);
    }

    #[tokio::test]
    async fn unknown_instances_keep_their_existing_errors() {
        let (_dir, state) = fixture().await;
        for (method, operation) in [
            ("provider.install.start", "install"),
            ("provider.install.subscribe", "observe-install"),
            ("provider.install.cancel", "cancel-install"),
            ("provider.install.remove", "remove-install"),
        ] {
            let mut params = json!({"instanceId":"missing"});
            if method == "provider.install.cancel" {
                params["operationId"] = json!("op");
            }
            assert!(
                crate::provider_install::rpc(&state, method, &params, |_| async {})
                    .await
                    .is_none()
            );
            assert_setup_error(
                crate::rpc::dispatch(&state, method, &params).await,
                "missing",
                operation,
                "Installation is not available for this provider instance.",
            );
        }
    }

    #[tokio::test]
    async fn codex_existing_install_runs_the_vendor_path_and_refreshes_codex_only() {
        let (_dir, state) = fixture().await;
        state
            .provider_install
            .set_test_codex_installer(immediate_installer(
                Ok(("/home/user/.local/bin/codex".into(), "0.166.0".into())),
                true,
            ));
        let (refreshed, hook) = refresh_recorder_for(CODEX);
        state.provider_install.set_test_codex_refresh(hook);
        let started = success(
            call(
                &state,
                "provider.install.start",
                json!({"instanceId":"codex"}),
            )
            .await,
        );
        assert_eq!(started["phase"], "verifying");
        assert_eq!(started["message"], "Checking for Codex.");
        assert_eq!(started["driver"], "codex");
        let done = wait_driver_state(&state, CODEX, "succeeded").await;
        assert_eq!(done["executablePath"], "/home/user/.local/bin/codex");
        assert_eq!(done["version"], "0.166.0");
        assert_eq!(done["source"], "local");
        wait_until(|| lock(&refreshed).len() >= 2).await;
        let ids = lock(&refreshed).clone();
        for id in ["codex", "codexManaged", "codexCustom"] {
            assert!(
                ids.contains(&id.to_owned()),
                "missing refresh for {id}: {ids:?}"
            );
        }
        assert!(!ids.contains(&"claudeAgent".to_owned()));
    }

    #[tokio::test]
    async fn codex_managed_setup_uses_an_isolated_home_and_the_vendor_installer() {
        let (_dir, state) = fixture().await;
        state
            .settings
            .update(
                &json!({"patch":{"providerInstances":{
                    "codex":{"driver":"codex","enabled":true,"config":{}},
                    "codexManaged":{"driver":"codex","enabled":true,"config":{"setupMode":"managed"}},
                    "codexSecond":{"driver":"codex","enabled":true,"config":{"setupMode":"managed"},
                        "environment":[{"name":"CODEX_HOME","value":"/another-account","sensitive":false},
                            {"name":"KEEP","value":"1","sensitive":false}]}
                }}}),
                false,
            )
            .unwrap();
        let settings = state.settings.internal().unwrap();
        let rows = crate::server_config::providers::list_with(
            &state.config_started_at,
            |driver| state.settings.policy.provider_denial(driver),
            |_| None,
            &settings,
            &Value::Null,
            &crate::model_manifest::BUNDLED,
            |_, row| row,
        );
        let row = |id: &str| {
            rows.as_array()
                .unwrap()
                .iter()
                .find(|row| row["instanceId"] == id)
                .cloned()
                .unwrap()
        };
        assert_eq!(row("codex")["setup"]["canInstall"], json!(true));
        assert_eq!(row("codexManaged")["setup"]["canInstall"], json!(true));
        assert!(
            state.settings.client(false).unwrap()["providerInstances"]["codexManaged"]["config"]
                ["homePath"]
                .as_str()
                .unwrap_or_default()
                .is_empty()
        );
        let managed = &settings["providerInstances"]["codexManaged"]["config"];
        let home = managed["homePath"].as_str().unwrap();
        assert!(std::path::Path::new(home).starts_with(&state.data_dir));
        let other = settings["providerInstances"]["codexSecond"]["config"]["homePath"]
            .as_str()
            .unwrap();
        assert_ne!(home, other);
        let vars = settings["providerInstances"]["codexSecond"]["environment"]
            .as_array()
            .unwrap();
        assert_eq!(vars.len(), 1);
        assert_eq!(vars[0]["name"], "KEEP");
        assert_eq!(
            state.settings.client(false).unwrap()["providerInstances"]["codexSecond"]
                ["environment"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        assert_ne!(
            managed["homePath"],
            settings["providerInstances"]["codex"]["config"]["homePath"]
        );
        state
            .provider_install
            .set_test_codex_installer(immediate_installer(
                Ok(("/home/user/.local/bin/codex".into(), "0.166.0".into())),
                true,
            ));
        let (_, hook) = refresh_recorder_for(CODEX);
        state.provider_install.set_test_codex_refresh(hook);
        let started = success(
            call(
                &state,
                "provider.install.start",
                json!({"instanceId":"codexManaged"}),
            )
            .await,
        );
        assert_eq!(started["phase"], "verifying");
        wait_driver_state(&state, CODEX, "succeeded").await;
    }

    #[tokio::test]
    async fn antigravity_vendor_install_refreshes_antigravity_only() {
        let (_dir, state) = fixture().await;
        state
            .provider_install
            .set_test_antigravity_installer(immediate_installer(
                Ok(("/home/user/.local/bin/agy".into(), "1.5.22".into())),
                true,
            ));
        let (refreshed, hook) = refresh_recorder_for(ANTIGRAVITY);
        state.provider_install.set_test_antigravity_refresh(hook);
        let started = success(
            call(
                &state,
                "provider.install.start",
                json!({"instanceId":"antigravity"}),
            )
            .await,
        );
        assert_eq!(started["phase"], "verifying");
        assert_eq!(started["message"], "Checking for Antigravity.");
        assert_eq!(started["driver"], "antigravity");
        let done = wait_driver_state(&state, ANTIGRAVITY, "succeeded").await;
        assert_eq!(done["executablePath"], "/home/user/.local/bin/agy");
        assert_eq!(done["version"], "1.5.22");
        wait_until(|| lock(&refreshed).len() >= 2).await;
        let ids = lock(&refreshed).clone();
        for id in ["antigravity", "antigravityCustom"] {
            assert!(
                ids.contains(&id.to_owned()),
                "missing refresh for {id}: {ids:?}"
            );
        }
        assert!(!ids.contains(&"codex".to_owned()));
    }

    #[tokio::test]
    async fn codex_and_antigravity_custom_or_invalid_configs_are_refused() {
        let (_dir, state) = fixture().await;
        for (instance, operation, detail) in [
            ("codexCustom", "install", CUSTOM_EXECUTABLE),
            ("codexCustom", "remove-install", CUSTOM_EXECUTABLE),
            ("antigravityCustom", "install", CUSTOM_EXECUTABLE),
            ("antigravityCustom", "remove-install", CUSTOM_EXECUTABLE),
            (
                "codexInvalid",
                "install",
                "The provider instance configuration is invalid.",
            ),
            (
                "antigravityInvalid",
                "install",
                "The provider instance configuration is invalid.",
            ),
        ] {
            let method = if operation == "install" {
                "provider.install.start"
            } else {
                "provider.install.remove"
            };
            assert_setup_error(
                call(&state, method, json!({"instanceId":instance})).await,
                instance,
                operation,
                detail,
            );
        }
        assert_eq!(state.provider_install.codex.current()["phase"], json!(IDLE));
        assert_eq!(
            state.provider_install.antigravity.current()["phase"],
            json!(IDLE)
        );
    }

    #[tokio::test]
    async fn refresh_targets_include_the_default_claude_instance() {
        let (_dir, state) = fixture().await;
        let settings = state.settings.internal().unwrap();
        let ids = claude_instance_ids(&state, &settings);
        for id in ["claudeAgent", "claudeSame", "claudeWork", "claudeCustom"] {
            assert!(ids.contains(&id.to_owned()), "missing {id}: {ids:?}");
        }
        assert!(
            !ids.contains(&"codex".to_owned()),
            "unexpected codex: {ids:?}"
        );

        let dir = tempfile::tempdir().unwrap();
        let empty = AppState::new(&dir.path().join("home"), Vec::new())
            .await
            .unwrap();
        let settings = empty.settings.internal().unwrap();
        assert_eq!(claude_instance_ids(&empty, &settings), vec!["claudeAgent"]);
    }
}

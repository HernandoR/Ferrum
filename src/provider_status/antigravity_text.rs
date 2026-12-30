//! Antigravity's text generation (thread titles), as the reference's
//! `makeAntigravityTextGeneration` with the driver's runtime: a prepared
//! profile, the runtime in an empty temporary directory over ACP, a
//! session that may not use tools, the prompt, and the session's files
//! removed afterwards. See `docs/agent-tools.md`.
use super::acp::{AcpSession, Requests};
use super::antigravity::{resolve_executable, Auth, Executable};
use super::ProcessEnv;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// How long a text generation run may take (`ANTIGRAVITY_TIMEOUT_MS`).
const TIMEOUT: Duration = Duration::from_secs(180);
const MAX_OUTPUT_CHARS: usize = 128_000;
const DEFAULT_MODEL: &str = "antigravity-default";
const SIGN_IN_REQUIRED: &str = "Sign in to Antigravity in Settings before you continue.";
const AUTH_URL_MARKER: &str = "__T3_ANTIGRAVITY_AUTH_URL__";
const AUTH_URL_LINE: &str = "Open the following link to authenticate the ACP server: ";
const BROWSER_PREFLIGHT_URL: &str = "https://example.invalid/t3-antigravity-browser-preflight";
const PREAMBLE: &str = "Use only the input below. Do not use tools, read or write files, run commands, or ask questions.\nReturn only the requested JSON object.\n\n";
/// Keys the runtime must not inherit (`removedEnvironmentKeys`).
pub(crate) const REMOVED_ENV: [&str; 19] = [
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "GOOGLE_APPLICATION_CREDENTIALS",
    "GOOGLE_CLOUD_PROJECT",
    "GOOGLE_CLOUD_LOCATION",
    "GOOGLE_CLOUD_QUOTA_PROJECT",
    "GOOGLE_GENAI_USE_VERTEXAI",
    "GCLOUD_PROJECT",
    "CLOUDSDK_CORE_PROJECT",
    "AGY_ACP_CCPA_PROJECT",
    "AGY_ACP_ENABLE_OAUTH",
    "GEMINI_HOME",
    "AGY_ACP_FORCE_FILE_STORAGE",
    "AGY_CLI_FORCE_FILE_TOKEN_STORAGE",
    "AGY_CLI_DISABLE_AUTO_UPDATE",
    "BROWSER",
    "PYTHONUNBUFFERED",
    "ELECTRON_RUN_AS_NODE",
    "CHROME_CRASHPAD_PIPE_NAME",
];

/// Why a run failed: a message for the user, or a sign-in the runtime asked
/// for.
enum Failure {
    Detail(String),
    SignIn,
    Other,
}

impl Failure {
    fn detail(text: &str) -> Self {
        Self::Detail(text.to_owned())
    }
    fn message(self) -> String {
        match self {
            Self::Detail(detail) => detail,
            Self::SignIn => SIGN_IN_REQUIRED.into(),
            Self::Other => "Antigravity text generation failed.".into(),
        }
    }
}

/// `browserHelperSource`: Antigravity's browser, which only reports the URL
/// it was asked to open.
fn browser_helper_source() -> String {
    format!(
        "process.stderr.on(\"error\",()=>process.exit(0)).write(\"{AUTH_URL_MARKER}\"+JSON.stringify(process.argv[1])+\"\\n\",()=>process.exit(0))"
    )
}

/// `quoteBrowserArgument`.
fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\"'\"'"))
}

/// `resolveNodeExecutable` for a packaged server: `node` on PATH.
fn node_executable(env: &ProcessEnv) -> Result<PathBuf, Failure> {
    let unavailable = || {
        Failure::detail(
            "Antigravity sign-in requires Node.js. Install Node.js and make sure node is on PATH, then retry.",
        )
    };
    let found = super::maintenance::resolve_command_path("node", env).ok_or_else(unavailable)?;
    let path = std::env::current_dir().unwrap_or_default().join(found);
    let real = std::fs::canonicalize(&path).map_err(|_| unavailable())?;
    if std::env::current_exe()
        .ok()
        .and_then(|e| std::fs::canonicalize(e).ok())
        == Some(real)
    {
        return Err(unavailable());
    }
    Ok(path)
}

/// The profile `prepareAntigravityProfile` prepares.
struct Profile {
    gemini_home: PathBuf,
    #[allow(dead_code)]
    temp_directory: PathBuf,
    browser_command: String,
    ca_bundle: Option<String>,
}

/// `antigravityEnvironment`.
fn environment(profile: &Profile, base: &ProcessEnv, auth: &Auth) -> ProcessEnv {
    let mut env: ProcessEnv = base
        .iter()
        .filter(|(key, _)| !REMOVED_ENV.contains(&key.to_uppercase().as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    if !auth.api_key.is_empty() {
        match auth.method.as_str() {
            "gemini-api-key" => {
                env.insert("GEMINI_API_KEY".into(), auth.api_key.clone());
            }
            "agent-platform" => {
                env.insert("GOOGLE_API_KEY".into(), auth.api_key.clone());
            }
            _ => {}
        }
    }
    if let Some(bundle) = &profile.ca_bundle {
        if !base.contains_key("SSL_CERT_FILE") && !base.contains_key("SSL_CERT_DIR") {
            env.insert("SSL_CERT_FILE".into(), bundle.clone());
        }
    }
    // A personal Google sign-in is stored in files when agy sees a remote
    // session.
    if auth.method == "oauth-personal" {
        let ssh = base
            .get("SSH_CONNECTION")
            .filter(|value| !value.is_empty())
            .cloned()
            .unwrap_or_else(|| "127.0.0.1 0 127.0.0.1 0".into());
        env.insert("SSH_CONNECTION".into(), ssh);
        // Newer agy versions use the OS keychain unless this explicit switch
        // forces the token into this instance's GEMINI_HOME profile.
        env.insert("AGY_CLI_FORCE_FILE_TOKEN_STORAGE".into(), "1".into());
    }
    env.insert(
        "GEMINI_HOME".into(),
        profile.gemini_home.display().to_string(),
    );
    env.insert("AGY_ACP_FORCE_FILE_STORAGE".into(), "1".into());
    env.insert("AGY_CLI_DISABLE_AUTO_UPDATE".into(), "true".into());
    env.insert("BROWSER".into(), profile.browser_command.clone());
    env.insert("PYTHONUNBUFFERED".into(), "1".into());
    env.insert("ELECTRON_RUN_AS_NODE".into(), "1".into());
    env
}

/// `antigravityProfileSettings`.
fn profile_settings(auth: &Auth) -> String {
    let mut settings = serde_json::Map::new();
    settings.insert("auth".into(), json!({"type": auth.method}));
    let mut gcp = serde_json::Map::new();
    if !auth.gcp_project.is_empty() {
        gcp.insert("project".into(), json!(auth.gcp_project));
    }
    if !auth.gcp_location.is_empty() {
        gcp.insert("location".into(), json!(auth.gcp_location));
    }
    if !gcp.is_empty() {
        settings.insert("gcp".into(), Value::Object(gcp));
    }
    format!("{}\n", Value::Object(settings))
}

/// `linkAntigravityUserSkills`: the user's global skills, linked into the
/// private profile. A failure leaves them unlinked.
fn link_user_skills(gemini_home: &Path, user_home: &Path) {
    let user = user_home.join(".gemini");
    for relative in ["config/skills", "antigravity-cli/skills"] {
        let link = gemini_home.join(relative);
        let target = user.join(relative);
        let linked = (|| -> std::io::Result<()> {
            if !target.exists() {
                if std::fs::read_link(&link).is_ok() {
                    remove_symlink(&link)?;
                }
                return Ok(());
            }
            let existing = match std::fs::read_link(&link) {
                Ok(points) => Some(link.parent().unwrap_or(Path::new("/")).join(points)),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                Err(error) => match std::fs::remove_dir(&link) {
                    Ok(()) => None,
                    Err(_) => return Err(error),
                },
            };
            if existing.as_deref() == Some(target.as_path()) {
                return Ok(());
            }
            if existing.is_some() {
                remove_symlink(&link)?;
            }
            if let Some(parent) = link.parent() {
                std::fs::create_dir_all(parent)?;
            }
            symlink(&target, &link)
        })();
        if linked.is_err() {
            tracing::warn!("Antigravity user skills are not linked into the profile.");
        }
    }
}

fn remove_symlink(link: &Path) -> std::io::Result<()> {
    #[cfg(windows)]
    {
        if std::fs::symlink_metadata(link)?.is_dir() {
            return std::fs::remove_dir(link);
        }
    }
    std::fs::remove_file(link)
}

#[cfg(unix)]
fn symlink(target: &Path, link: &Path) -> std::io::Result<()> {
    std::os::unix::fs::symlink(target, link)
}

#[cfg(windows)]
fn symlink(target: &Path, link: &Path) -> std::io::Result<()> {
    if target.is_dir() {
        std::os::windows::fs::symlink_dir(target, link)
    } else {
        std::os::windows::fs::symlink_file(target, link)
    }
}

#[cfg(not(any(unix, windows)))]
fn symlink(_target: &Path, _link: &Path) -> std::io::Result<()> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "symlinks are not supported on this platform",
    ))
}

#[cfg(unix)]
fn make_private_dir(directory: &Path) -> Result<(), Failure> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(directory)
        .map_err(|_| Failure::detail("The Antigravity profile directory could not be created."))?;
    std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700)).map_err(|_| {
        Failure::detail("The Antigravity profile directory permissions could not be set.")
    })
}

/// Windows has no mode bits: the directory inherits its parent's ACL.
#[cfg(not(unix))]
fn make_private_dir(directory: &Path) -> Result<(), Failure> {
    std::fs::create_dir_all(directory)
        .map_err(|_| Failure::detail("The Antigravity profile directory could not be created."))
}

/// `prepareAntigravityProfile`: Antigravity's private home, its settings,
/// and a browser that only reports a sign-in URL (checked first).
async fn prepare_profile(
    gemini_home: &Path,
    temp_directory: &Path,
    base: &ProcessEnv,
    auth: &Auth,
) -> Result<Profile, Failure> {
    let node = node_executable(base)?;
    let helper = node.display().to_string();
    let source = browser_helper_source();
    let browser_command = [helper.as_str(), "-e", source.as_str(), "--", "%s"]
        .map(quote)
        .join(" ");
    if browser_command.contains(':') || helper.contains(['\r', '\n', '\0']) || helper.contains("%s")
    {
        return Err(Failure::detail(
            "The T3 runtime path cannot be used to suppress Antigravity browser launches.",
        ));
    }
    let ca_bundle = [
        base.get("NIX_SSL_CERT_FILE").cloned(),
        Some("/etc/ssl/certs/ca-bundle.crt".into()),
        Some("/etc/ssl/certs/ca-certificates.crt".into()),
        Some("/etc/pki/tls/certs/ca-bundle.crt".into()),
        Some("/etc/ssl/cert.pem".into()),
    ]
    .into_iter()
    .flatten()
    .find(|candidate| Path::new(candidate).is_absolute() && Path::new(candidate).exists());
    let profile = Profile {
        gemini_home: gemini_home.to_path_buf(),
        temp_directory: temp_directory.to_path_buf(),
        browser_command,
        ca_bundle,
    };
    let preflight_env = environment(&profile, base, auth);
    let unverified = || Failure::detail("Antigravity browser suppression could not be verified.");
    let mut command = tokio::process::Command::new(&node);
    command
        .args(["-e", &source, "--", BROWSER_PREFLIGHT_URL])
        .env_clear()
        .envs(&preflight_env)
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true);
    let output = match tokio::time::timeout(Duration::from_secs(30), command.output()).await {
        Err(_) => {
            return Err(Failure::detail(
                "Antigravity browser suppression verification timed out.",
            ))
        }
        Ok(output) => output.map_err(|_| unverified())?,
    };
    let expected = format!("{AUTH_URL_MARKER}\"{BROWSER_PREFLIGHT_URL}\"\n");
    if !output.status.success()
        || !output.stdout.is_empty()
        || output.stderr.len() > 4_096
        || output.stderr != expected.as_bytes()
    {
        return Err(unverified());
    }
    let acp = gemini_home.join("antigravity-acp");
    for directory in [gemini_home, acp.as_path(), temp_directory] {
        make_private_dir(directory)?;
    }
    std::fs::write(acp.join("settings.json"), profile_settings(auth))
        .map_err(|_| Failure::detail("The Antigravity profile settings could not be written."))?;
    let user_home = base
        .get("HOME")
        .filter(|home| !home.is_empty())
        .map(PathBuf::from)
        .or_else(dirs_home)
        .unwrap_or_default();
    link_user_skills(gemini_home, &user_home);
    Ok(profile)
}

fn dirs_home() -> Option<PathBuf> {
    std::env::var_os("HOME").map(PathBuf::from)
}

/// `removeAntigravitySessionFiles`: the session's conversation and brain,
/// once its runtime exited, if the session was this run's.
fn remove_session_files(gemini_home: &Path, session_id: &str, cwd: &Path) {
    if uuid::Uuid::parse_str(session_id).map_or(true, |id| id.get_version_num() != 4) {
        return;
    }
    let acp = gemini_home.join("antigravity-acp");
    let base = acp.join("conversations").join(session_id);
    let meta = PathBuf::from(format!("{}.meta", base.display()));
    let Ok(text) = std::fs::read_to_string(&meta) else {
        return;
    };
    let Ok(recorded) = serde_json::from_str::<Value>(&text) else {
        tracing::warn!("Could not remove temporary Antigravity session files.");
        return;
    };
    if recorded["cwd"].as_str() != Some(&cwd.display().to_string()) {
        return;
    }
    for suffix in [".db", ".db-wal", ".db-shm", ".db-journal", ".meta"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", base.display()));
    }
    let _ = std::fs::remove_dir_all(acp.join("brain").join(session_id));
}

/// `hasOnlyRuntimeDirectories`: the empty skill directories ACP creates, and
/// nothing else.
fn has_only_runtime_directories(cwd: &Path) -> bool {
    let Ok(root) = std::fs::canonicalize(cwd) else {
        return false;
    };
    let allowed = [
        root.join(".agents"),
        root.join(".agents").join("skills"),
        root.join(".gemini"),
        root.join(".gemini").join("skills"),
    ];
    let mut directories = vec![root];
    while let Some(directory) = directories.pop() {
        let Ok(entries) = std::fs::read_dir(&directory) else {
            return false;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let is_dir = std::fs::symlink_metadata(&path).is_ok_and(|m| m.file_type().is_dir());
            if !allowed.contains(&path) || !is_dir {
                return false;
            }
            directories.push(path);
        }
    }
    true
}

/// A sign-in the runtime asked for (`isAntigravitySignInRequiredError`).
fn sign_in_required(error: &Value) -> bool {
    error["code"] == -32000
        || (error["code"] == -32603
            && error["message"]
                .as_str()
                .is_some_and(|m| m.starts_with("No browser is available here")))
}

/// `applyAntigravityAcpModelSelection`: the session's `model` option set to
/// the selected model, when it is not already.
async fn select_model(
    session: &mut AcpSession,
    session_id: &str,
    options: &[Value],
    model: &str,
) -> Result<(), Failure> {
    let failed = || Failure::detail("Could not select the Antigravity model for text generation.");
    let option = options
        .iter()
        .find(|option| option["id"] == "model" && option["type"] == "select");
    let current = option
        .and_then(|o| o["currentValue"].as_str())
        .map(str::to_owned);
    let values: Vec<String> = option
        .and_then(|o| o["options"].as_array())
        .into_iter()
        .flatten()
        .flat_map(|entry| match entry["options"].as_array() {
            Some(group) => group.clone(),
            None => vec![entry.clone()],
        })
        .filter_map(|entry| entry["value"].as_str().map(str::to_owned))
        .collect();
    let explicit = !model.is_empty() && model != DEFAULT_MODEL;
    let resolved = if explicit {
        Some(model.to_owned())
    } else {
        current.clone()
    };
    let Some(resolved) = resolved else {
        return Ok(());
    };
    if !explicit && Some(&resolved) == current.as_ref() {
        return Ok(());
    }
    let listed = values.contains(&resolved);
    let legacy = values
        .iter()
        .filter(|family| resolved.starts_with(&format!("{family}-")))
        .max_by_key(|family| family.len());
    if !listed && legacy.is_none() {
        return Err(failed());
    }
    if Some(&resolved) == current.as_ref() {
        return Ok(());
    }
    let config_id = options
        .iter()
        .find(|o| o["category"] == "model" && o["type"] == "select")
        .and_then(|o| o["id"].as_str())
        .unwrap_or("model");
    session
        .request(
            "session/set_config_option",
            json!({"sessionId": session_id, "configId": if listed { config_id } else { "model" }, "value": resolved}),
        )
        .await
        .map(|_| ())
        .map_err(|_| failed())
}

/// `setMode("default")`: the session's mode, unless it already is.
async fn set_default_mode(
    session: &mut AcpSession,
    session_id: &str,
    setup: &Value,
) -> Result<(), Failure> {
    let options = setup["configOptions"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let mode_option = options
        .iter()
        .find(|o| o["category"] == "mode" && o["type"] == "select");
    let modes = &setup["modes"];
    let current = mode_option
        .and_then(|o| o["currentValue"].as_str())
        .or_else(|| modes["currentModeId"].as_str())
        .filter(|id| !id.is_empty());
    if current == Some("default") {
        return Ok(());
    }
    let result = if mode_option.is_none() && current.is_some() {
        session
            .request(
                "session/set_mode",
                json!({"sessionId": session_id, "modeId": "default"}),
            )
            .await
    } else {
        let id = mode_option.and_then(|o| o["id"].as_str()).unwrap_or("mode");
        session
            .request(
                "session/set_config_option",
                json!({"sessionId": session_id, "configId": id, "value": "default"}),
            )
            .await
    };
    result.map(|_| ()).map_err(|_| Failure::Other)
}

/// How a thread's Antigravity turns launch `agy acp` (`buildAntigravityAcpSpawnInput`):
/// the resolved executable, its arguments, the prepared profile's environment
/// (without `TMPDIR`: each process gets a `run-XXXXXX` folder of its own
/// under `run_temp_parent`), the keys it must not inherit, the installed
/// version and the sign-in method.
pub(crate) struct TurnLaunch {
    pub(crate) program: String,
    pub(crate) args: Vec<String>,
    pub(crate) env: ProcessEnv,
    pub(crate) run_temp_parent: PathBuf,
    pub(crate) version: Option<String>,
    pub(crate) auth_method: String,
}

/// Prepare a turn's launch: the instance's sign-in settings checked, the
/// executable resolved and the profile prepared, as the driver does before
/// it spawns the runtime.
pub(crate) async fn turn_launch(
    base_dir: &Path,
    state_dir: &Path,
    manifest: &Value,
    instance_id: &str,
    config: &Value,
    env: &ProcessEnv,
) -> Result<TurnLaunch, String> {
    let auth = Auth::of(config);
    if let Some(issue) = auth.config_issue() {
        return Err(issue.to_owned());
    }
    let key = hex::encode(Sha256::digest(instance_id.as_bytes()));
    let gemini_home = state_dir.join("providers").join("antigravity").join(&key);
    let executable = resolve_executable(
        base_dir,
        config["binaryPath"].as_str().unwrap_or(""),
        env,
        manifest,
    )
    .await?;
    let runtime_temp = state_dir.join("antigravity-tmp").join(&key[..12]);
    let profile = prepare_profile(&gemini_home, &runtime_temp, env, &auth)
        .await
        .map_err(Failure::message)?;
    let spawn_env = environment(&profile, env, &auth);
    Ok(TurnLaunch {
        program: executable.path.display().to_string(),
        args: vec![
            "acp".into(),
            "--gemini-dir".into(),
            profile.gemini_home.display().to_string(),
            "--app-data-dir".into(),
            "antigravity-acp".into(),
            "--log-file".into(),
            profile
                .gemini_home
                .join("antigravity-acp/log")
                .join(format!("acp-server-t3-{}.log", uuid::Uuid::new_v4()))
                .display()
                .to_string(),
        ],
        env: spawn_env,
        run_temp_parent: runtime_temp,
        version: executable.version,
        auth_method: auth.method,
    })
}

/// `makeAntigravityTextGeneration`'s run: Antigravity's reply to `prompt`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn generate_text(
    base_dir: &Path,
    state_dir: &Path,
    manifest: &Value,
    instance_id: &str,
    config: &Value,
    env: &ProcessEnv,
    prompt: &str,
    model: &str,
) -> Result<String, String> {
    match tokio::time::timeout(
        TIMEOUT,
        run(
            base_dir,
            state_dir,
            manifest,
            instance_id,
            config,
            env,
            prompt,
            model,
        ),
    )
    .await
    {
        Ok(result) => result.map_err(Failure::message),
        Err(_) => Err("Antigravity text generation timed out.".into()),
    }
}

#[allow(clippy::too_many_arguments)]
async fn run(
    base_dir: &Path,
    state_dir: &Path,
    manifest: &Value,
    instance_id: &str,
    config: &Value,
    env: &ProcessEnv,
    prompt: &str,
    model: &str,
) -> Result<String, Failure> {
    let auth = Auth::of(config);
    if let Some(issue) = auth.config_issue() {
        return Err(Failure::detail(issue));
    }
    let key = hex::encode(Sha256::digest(instance_id.as_bytes()));
    let gemini_home = state_dir.join("providers").join("antigravity").join(&key);
    if !super::antigravity::text_generation_available(&gemini_home) {
        return Err(Failure::detail(
            "Antigravity text generation is unavailable for profiles with global hooks or MCP configuration. Select another system model.",
        ));
    }
    let cwd = tempfile::Builder::new()
        .prefix("t3-antigravity-text-")
        .rand_bytes(6)
        .tempdir()
        .map_err(|_| Failure::Other)?;
    let executable: Executable = resolve_executable(
        base_dir,
        config["binaryPath"].as_str().unwrap_or(""),
        env,
        manifest,
    )
    .await
    .map_err(Failure::Detail)?;
    let runtime_temp = state_dir.join("antigravity-tmp").join(&key[..12]);
    let profile = prepare_profile(&gemini_home, &runtime_temp, env, &auth).await?;
    let spawn_env = environment(&profile, env, &auth);
    let args: Vec<String> = vec![
        "acp".into(),
        "--gemini-dir".into(),
        profile.gemini_home.display().to_string(),
        "--app-data-dir".into(),
        // The CLI joins this beneath gemini-dir, including when the value is absolute.
        "antigravity-acp".into(),
    ];
    let mut session_id = None;
    let result = prompt_session(
        manifest,
        &executable,
        &args,
        &spawn_env,
        cwd.path(),
        &auth,
        prompt,
        model,
        &mut session_id,
    )
    .await;
    // The runtime has exited (the session dropped it).
    if let Some(session_id) = &session_id {
        remove_session_files(&profile.gemini_home, session_id, cwd.path());
    }
    let text = result?;
    if !has_only_runtime_directories(cwd.path()) {
        return Err(Failure::detail(
            "Antigravity wrote files during text generation.",
        ));
    }
    if text.is_empty() {
        return Err(Failure::detail(
            "Antigravity returned empty text generation output.",
        ));
    }
    Ok(text)
}

/// Why a disposable session did not open.
enum OpenError {
    /// The runtime refused a request, or stopped.
    Acp(super::acp::AcpError),
    /// The manifest rates the runtime's version broken (#38970): why.
    Broken(String),
}

pub(crate) fn client_info() -> Value {
    json!({"name":"t3-code","title":"T3 Code","version":crate::server_runtime::SERVER_VERSION})
}

pub(crate) fn runtime_version(version: &str) -> Option<(u64, u64, u64)> {
    static VERSION: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"^(?:v|agy_acp_server_)?([0-9]+)\.([0-9]+)\.([0-9]+)").unwrap()
    });
    let parts = VERSION.captures(version.trim())?;
    Some((
        parts[1].parse().ok()?,
        parts[2].parse().ok()?,
        parts[3].parse().ok()?,
    ))
}

pub(crate) fn runtime_refusal(
    manifest: &Value,
    version: &str,
    managed: bool,
    path: &Path,
) -> Option<String> {
    let advisory = super::provider_compatibility(manifest, "antigravity", version);
    let (reason, target) =
        if let Some(advisory) = advisory.as_ref().filter(|a| a["status"] == "broken") {
            (
                "does not work with this T3 Code release",
                advisory["recommendedVersion"]
                    .as_str()
                    .or(advisory["recommendedRange"].as_str())
                    .unwrap_or("a newer version"),
            )
        } else if runtime_version(version).is_some_and(|v| v < (1, 5, 1)) {
            (
                "only serves allowlisted editors, not T3 Code",
                "1.5.1 or newer",
            )
        } else {
            return None;
        };
    let action = if managed {
        "Update it in Antigravity setup".to_owned()
    } else {
        format!("Update the Antigravity executable at {}", path.display())
    };
    Some(format!(
        "Antigravity {version} {reason}. {action} to {target}, then retry."
    ))
}

/// The ACP handshake the reference sends before authenticating.
pub(super) async fn initialize_session(
    session: &mut AcpSession,
) -> Result<Value, super::acp::AcpError> {
    let client = client_info();
    session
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
                "clientInfo": client,
                "info": client,
            }),
        )
        .await
}

/// Initialize and check the negotiated version before authenticating and opening
/// the session.
async fn open_session(
    manifest: &Value,
    executable: &Executable,
    session: &mut AcpSession,
    cwd: &Path,
    auth: &Auth,
) -> Result<(Value, Value), OpenError> {
    let initialized = initialize_session(session).await.map_err(OpenError::Acp)?;
    if let Some(refusal) = initialized["agentInfo"]["version"]
        .as_str()
        .and_then(|version| {
            runtime_refusal(
                manifest,
                version,
                executable.version.is_some(),
                &executable.path,
            )
        })
    {
        return Err(OpenError::Broken(refusal));
    }
    // Eagerly, with the configured method: Antigravity takes ones it does not list.
    session
        .request("authenticate", json!({"methodId": auth.method}))
        .await
        .map_err(OpenError::Acp)?;
    let new_session = json!({"cwd": cwd, "mcpServers": []});
    let setup = session
        .request("session/new", new_session)
        .await
        .map_err(OpenError::Acp)?;
    Ok((initialized, setup))
}

/// The ACP runtime's session: initialize, authenticate, open, mode, model,
/// prompt; the reply's text. The runtime is stopped on return.
#[allow(clippy::too_many_arguments)]
async fn prompt_session(
    manifest: &Value,
    executable: &Executable,
    args: &[String],
    env: &ProcessEnv,
    cwd: &Path,
    auth: &Auth,
    prompt: &str,
    model: &str,
    session_id_out: &mut Option<String>,
) -> Result<String, Failure> {
    let mut session = AcpSession::start_with(
        &executable.path.display().to_string(),
        args,
        env,
        cwd,
        Requests::RefuseTools,
    )
    .map_err(|_| Failure::Other)?;
    let fail = |error: super::acp::AcpError| match error {
        super::acp::AcpError::Error(error) if sign_in_required(&error) => Failure::SignIn,
        _ => Failure::Other,
    };
    // The broken runtime's refusal is a transport error, which text
    // generation reports as a plain failure.
    let (_, setup) = open_session(manifest, executable, &mut session, cwd, auth)
        .await
        .map_err(|error| match error {
            OpenError::Acp(error) => fail(error),
            OpenError::Broken(_) => Failure::Other,
        })?;
    let session_id = setup["sessionId"].as_str().unwrap_or_default().to_owned();
    *session_id_out = Some(session_id.clone());
    if uuid::Uuid::parse_str(&session_id).map_or(true, |id| id.get_version_num() != 4) {
        return Err(Failure::detail(
            "Antigravity returned an invalid text helper session ID.",
        ));
    }
    set_default_mode(&mut session, &session_id, &setup).await?;
    let options = setup["configOptions"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    select_model(&mut session, &session_id, &options, model).await?;
    let reply = session
        .request(
            "session/prompt",
            json!({"sessionId": session_id, "prompt": [{"type": "text", "text": format!("{PREAMBLE}{prompt}")}]}),
        )
        .await;
    // What streamed before the reply, and any refusal on the way.
    let mut output = String::new();
    let mut rejected: Option<Failure> = None;
    while let Ok((method, params)) = session.notifications.try_recv() {
        if rejected.is_some() {
            continue;
        }
        match method.as_str() {
            "$request" => {
                let requested = params.as_str().unwrap_or_default();
                rejected = Some(Failure::detail(
                    if requested == "session/request_permission" {
                        "Antigravity text generation requested a tool permission or user input."
                    } else if requested.contains("elicitation") {
                        "Antigravity text generation requested user input."
                    } else {
                        "Antigravity text generation requested a tool or user input."
                    },
                ));
            }
            "$output" => {
                let line = params.as_str().unwrap_or_default();
                if line.starts_with(AUTH_URL_LINE) || line.contains(AUTH_URL_MARKER) {
                    rejected = Some(Failure::SignIn);
                }
            }
            "session/update" => {
                let update = &params["update"];
                let kind = update["sessionUpdate"].as_str().unwrap_or_default();
                if kind == "tool_call" || kind == "tool_call_update" {
                    rejected = Some(Failure::detail(
                        "Antigravity attempted tool work during text generation.",
                    ));
                } else if params["sessionId"] == session_id.as_str()
                    && kind == "agent_message_chunk"
                    && update["content"]["type"] == "text"
                {
                    let text = update["content"]["text"].as_str().unwrap_or_default();
                    if output.chars().count() + text.chars().count() > MAX_OUTPUT_CHARS {
                        rejected = Some(Failure::detail(
                            "Antigravity text generation exceeded the output limit.",
                        ));
                    } else {
                        output.push_str(text);
                    }
                }
            }
            _ => {}
        }
    }
    if let Some(rejected) = rejected {
        return Err(rejected);
    }
    let reply = reply.map_err(fail)?;
    if reply["stopReason"] == "cancelled" {
        return Err(Failure::detail(
            "Antigravity text generation was cancelled.",
        ));
    }
    Ok(output.trim().to_owned())
}

// ---------------------------------------------------------------------------
// Model refresh

/// How long a model refresh may take (`AntigravityDriver.refreshModels`).
const REFRESH_TIMEOUT: Duration = Duration::from_secs(90);
pub(super) const REFRESH_FAILED: &str =
    "Could not refresh Antigravity models. The previous model list is unchanged.";
const PYTHON_SOCKS_REQUIRED: &str = "python-socks is required to use a SOCKS proxy";
const NODE_REQUIRED_PREFIX: &str = "Antigravity sign-in requires Node.js.";

/// What a model refresh's session reported (`publishCatalog`): its
/// `initialize` result, its setup, and each later set of its config options
/// (`ConfigOptionsUpdated`), in order.
pub(super) struct Catalog {
    pub(super) initialized: Value,
    pub(super) setup: Value,
    pub(super) updates: Vec<Vec<Value>>,
}

/// Why a model refresh failed.
pub(super) enum CatalogFailure {
    /// The runtime asked to sign in (`isAntigravitySignInRequiredError`).
    SignIn,
    /// The runtime rejected the configured credentials (`-32602`).
    RejectedCredentials,
    /// What the refresh reports.
    Detail(String),
}

/// `AntigravityDriver.refreshModels`: a disposable runtime in a temporary
/// folder, without T3's MCP server, opens a session; the session's models
/// are read, with each model selected once where models have thinking
/// levels of their own (and the current one selected again). Its session
/// files are removed afterwards.
pub(super) async fn refresh_catalog(
    base_dir: &Path,
    state_dir: &Path,
    manifest: &Value,
    instance_id: &str,
    config: &Value,
    env: &ProcessEnv,
) -> Result<Catalog, CatalogFailure> {
    tokio::time::timeout(
        REFRESH_TIMEOUT,
        catalog_run(base_dir, state_dir, manifest, instance_id, config, env),
    )
    .await
    .unwrap_or_else(|_| {
        Err(CatalogFailure::Detail(
            "Antigravity model refresh timed out. Try again or check Google sign-in.".into(),
        ))
    })
}

async fn catalog_run(
    base_dir: &Path,
    state_dir: &Path,
    manifest: &Value,
    instance_id: &str,
    config: &Value,
    env: &ProcessEnv,
) -> Result<Catalog, CatalogFailure> {
    let detail = |text: &str| CatalogFailure::Detail(text.to_owned());
    let cwd = tempfile::Builder::new()
        .prefix("t3-antigravity-setup-")
        .rand_bytes(6)
        .tempdir()
        .map_err(|_| detail("Could not create an Antigravity setup workspace."))?;
    let auth = Auth::of(config);
    if let Some(issue) = auth.config_issue() {
        return Err(detail(issue));
    }
    let key = hex::encode(Sha256::digest(instance_id.as_bytes()));
    let gemini_home = state_dir.join("providers").join("antigravity").join(&key);
    let executable = resolve_executable(
        base_dir,
        config["binaryPath"].as_str().unwrap_or(""),
        env,
        manifest,
    )
    .await
    .map_err(|_| detail(REFRESH_FAILED))?;
    let runtime_temp = state_dir.join("antigravity-tmp").join(&key[..12]);
    // Only a missing Node.js is reported; the profile's other failures are
    // a failed refresh.
    let profile = prepare_profile(&gemini_home, &runtime_temp, env, &auth)
        .await
        .map_err(|failure| match failure {
            Failure::Detail(text) if text.starts_with(NODE_REQUIRED_PREFIX) => {
                CatalogFailure::Detail(text)
            }
            _ => detail(REFRESH_FAILED),
        })?;
    let spawn_env = environment(&profile, env, &auth);
    let args: Vec<String> = vec![
        "acp".into(),
        "--gemini-dir".into(),
        profile.gemini_home.display().to_string(),
        "--app-data-dir".into(),
        "antigravity-acp".into(),
    ];
    let mut session_id = None;
    let result = catalog_session(
        manifest,
        &executable,
        &args,
        &spawn_env,
        cwd.path(),
        &auth,
        &mut session_id,
    )
    .await;
    if let Some(session_id) = &session_id {
        remove_session_files(&profile.gemini_home, session_id, cwd.path());
    }
    result
}

/// The refresh's session: opened, then each model selected where thinking
/// levels differ per model. The runtime is stopped on return.
async fn catalog_session(
    manifest: &Value,
    executable: &Executable,
    args: &[String],
    env: &ProcessEnv,
    cwd: &Path,
    auth: &Auth,
    session_id_out: &mut Option<String>,
) -> Result<Catalog, CatalogFailure> {
    let failed = || CatalogFailure::Detail(REFRESH_FAILED.into());
    let mut session = AcpSession::start_with(
        &executable.path.display().to_string(),
        args,
        env,
        cwd,
        Requests::RefuseTools,
    )
    .map_err(|_| failed())?;
    let (initialized, mut setup) = open_session(manifest, executable, &mut session, cwd, auth)
        .await
        .map_err(|error| match error {
            OpenError::Broken(detail) => CatalogFailure::Detail(detail),
            OpenError::Acp(super::acp::AcpError::Error(error)) if sign_in_required(&error) => {
                CatalogFailure::SignIn
            }
            OpenError::Acp(super::acp::AcpError::Error(error))
                if error["code"] == json!(-32602) =>
            {
                CatalogFailure::RejectedCredentials
            }
            OpenError::Acp(super::acp::AcpError::Error(error))
                if error["data"]["details"]
                    .as_str()
                    .is_some_and(|d| d.contains(PYTHON_SOCKS_REQUIRED)) =>
            {
                CatalogFailure::Detail(format!(
                    "{REFRESH_FAILED} Antigravity reported: {PYTHON_SOCKS_REQUIRED}"
                ))
            }
            OpenError::Acp(_) => failed(),
        })?;
    let session_id = setup["sessionId"].as_str().unwrap_or_default().to_owned();
    *session_id_out = Some(session_id.clone());
    // What the runtime said while it started: a sign-in link means it
    // waits for a sign-in; option changes are the session's setup.
    let mut updates: Vec<Vec<Value>> = Vec::new();
    let mut signed_out = false;
    let mut drain = |session: &mut AcpSession, updates: &mut Vec<Vec<Value>>| -> bool {
        let mut updated = false;
        while let Ok((method, params)) = session.notifications.try_recv() {
            match method.as_str() {
                "$output" => {
                    let line = params.as_str().unwrap_or_default();
                    if line.starts_with(AUTH_URL_LINE) || line.contains(AUTH_URL_MARKER) {
                        signed_out = true;
                    }
                }
                "session/update"
                    if params["update"]["sessionUpdate"] == "config_option_update"
                        && params["sessionId"] == session_id.as_str() =>
                {
                    if let Some(options) = params["update"]["configOptions"].as_array() {
                        updates.push(options.clone());
                        updated = true;
                    }
                }
                _ => {}
            }
        }
        updated
    };
    let mut startup = Vec::new();
    drain(&mut session, &mut startup);
    if let Some(options) = startup.pop() {
        setup["configOptions"] = Value::Array(options);
    }
    let mut tracked: Vec<Value> = setup["configOptions"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    // Thinking levels differ per model and are reported only for the
    // selected one.
    let current = tracked
        .iter()
        .find(|o| o["id"] == "model")
        .and_then(|o| o["currentValue"].as_str())
        .map(str::to_owned);
    let thinking = tracked
        .iter()
        .any(|o| o["category"] == "thought_level" && o["type"] == "select");
    if let (true, Some(current)) = (thinking, current) {
        let config_id = tracked
            .iter()
            .find(|o| {
                o["category"] == "model"
                    && o["type"] == "select"
                    && o["id"].as_str().is_some_and(|id| !id.trim().is_empty())
            })
            .and_then(|o| o["id"].as_str())
            .map(|id| id.trim().to_owned())
            .unwrap_or_else(|| "model".into());
        let mut values: Vec<String> = tracked
            .iter()
            .find(|o| o["id"] == "model" && o["type"] == "select")
            .map(|o| {
                super::antigravity::flatten_choices(o)
                    .into_iter()
                    .filter_map(|c| c["value"].as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        values.push(current);
        for value in values {
            let selected = tracked
                .iter()
                .find(|o| o["id"] == config_id.as_str())
                .and_then(|o| o["currentValue"].as_str())
                .is_some_and(|c| c.trim() == value.trim());
            if selected {
                continue;
            }
            let response = session
                .request(
                    "session/set_config_option",
                    json!({"sessionId": session_id, "configId": config_id, "value": value}),
                )
                .await;
            // An update the runtime pushed meanwhile is newer than the
            // reply.
            let pushed = drain(&mut session, &mut updates);
            if pushed {
                tracked = updates.last().cloned().unwrap_or_default();
            } else if let Ok(response) = response {
                tracked = response["configOptions"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                updates.push(tracked.clone());
            }
        }
    }
    drain(&mut session, &mut updates);
    if signed_out {
        return Err(CatalogFailure::SignIn);
    }
    Ok(Catalog {
        initialized,
        setup,
        updates,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn auth(method: &str, project: &str, location: &str) -> Auth {
        Auth::of(&json!({"authMethod": method, "gcpProject": project, "gcpLocation": location}))
    }

    #[test]
    fn profile_settings_are_written_as_the_reference_writes_them() {
        assert_eq!(
            profile_settings(&auth("oauth-personal", "", "")),
            "{\"auth\":{\"type\":\"oauth-personal\"}}\n"
        );
        assert_eq!(
            profile_settings(&auth("oauth-business", "p1", "us")),
            "{\"auth\":{\"type\":\"oauth-business\"},\"gcp\":{\"project\":\"p1\",\"location\":\"us\"}}\n"
        );
    }

    #[test]
    fn personal_auth_forces_profile_scoped_file_token_storage() {
        let profile = Profile {
            gemini_home: PathBuf::from("/profile/antigravity"),
            temp_directory: PathBuf::from("/tmp/antigravity"),
            browser_command: "node -e helper -- %s".into(),
            ca_bundle: None,
        };
        let mut base = ProcessEnv::new();
        base.insert("AGY_CLI_FORCE_FILE_TOKEN_STORAGE".into(), "0".into());
        base.insert("agy_cli_force_file_token_storage".into(), "0".into());
        base.insert("AGY_ACP_FORCE_FILE_STORAGE".into(), "0".into());
        base.insert("GEMINI_HOME".into(), "/shared-gemini-home".into());

        let personal = environment(&profile, &base, &auth("oauth-personal", "", ""));
        assert_eq!(personal["GEMINI_HOME"], "/profile/antigravity");
        assert_eq!(personal["AGY_ACP_FORCE_FILE_STORAGE"], "1");
        assert_eq!(personal["AGY_CLI_FORCE_FILE_TOKEN_STORAGE"], "1");

        let api_key = environment(&profile, &base, &auth("gemini-api-key", "", ""));
        assert!(!api_key.contains_key("AGY_CLI_FORCE_FILE_TOKEN_STORAGE"));
    }

    #[test]
    fn the_browser_command_quotes_each_argument_for_a_shell() {
        assert_eq!(quote("it's"), "'it'\"'\"'s'");
        assert!(browser_helper_source().contains("\"__T3_ANTIGRAVITY_AUTH_URL__\"+JSON.stringify"));
    }

    #[test]
    fn a_sign_in_is_recognised_as_the_reference_recognises_it() {
        assert!(sign_in_required(
            &json!({"code": -32000, "message": "auth"})
        ));
        assert!(sign_in_required(
            &json!({"code": -32603, "message": "No browser is available here to sign in"})
        ));
        assert!(!sign_in_required(
            &json!({"code": -32603, "message": "boom"})
        ));
    }

    #[test]
    fn only_this_run_s_session_files_are_removed() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        let session = "0b6a3c1e-5d2f-4a8b-9c7d-1e2f3a4b5c6d";
        let conversations = home.join("antigravity-acp/conversations");
        let brain = home.join("antigravity-acp/brain").join(session);
        std::fs::create_dir_all(&conversations).unwrap();
        std::fs::create_dir_all(&brain).unwrap();
        let base = conversations.join(session);
        let file = |suffix: &str| PathBuf::from(format!("{}{suffix}", base.display()));
        std::fs::write(file(".db"), "x").unwrap();
        std::fs::write(file(".meta"), json!({"cwd": "/elsewhere"}).to_string()).unwrap();
        remove_session_files(home, session, Path::new("/tmp/t3-antigravity-text-abc123"));
        assert!(file(".db").exists(), "another directory's session stays");
        std::fs::write(
            file(".meta"),
            json!({"cwd": "/tmp/t3-antigravity-text-abc123"}).to_string(),
        )
        .unwrap();
        remove_session_files(home, session, Path::new("/tmp/t3-antigravity-text-abc123"));
        assert!(!file(".db").exists() && !file(".meta").exists() && !brain.exists());
    }

    #[test]
    fn only_acp_s_empty_skill_directories_may_appear_in_the_run_directory() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join(".agents/skills")).unwrap();
        std::fs::create_dir_all(dir.path().join(".gemini/skills")).unwrap();
        assert!(has_only_runtime_directories(dir.path()));
        std::fs::write(dir.path().join(".gemini/skills/x.md"), "x").unwrap();
        assert!(!has_only_runtime_directories(dir.path()));
    }
}
